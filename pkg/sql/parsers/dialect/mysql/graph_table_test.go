// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func parseGraphTable(t *testing.T, sql string) (*tree.GraphTable, string) {
	t.Helper()
	stmt, err := ParseOne(context.Background(), sql, 1)
	require.NoError(t, err, sql)
	t.Cleanup(stmt.Free)
	aliased := firstAliasedTable(t, stmt)
	g, ok := aliased.Expr.(*tree.GraphTable)
	require.True(t, ok, "%T", aliased.Expr)
	return g, string(aliased.As.Alias)
}

// firstAliasedTable unwraps the join wrapper the grammar adds around a FROM item.
func firstAliasedTable(t *testing.T, stmt tree.Statement) *tree.AliasedTableExpr {
	t.Helper()
	from := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0]
	for {
		switch v := from.(type) {
		case *tree.JoinTableExpr:
			from = v.Left
		case *tree.AliasedTableExpr:
			return v
		default:
			t.Fatalf("unexpected FROM item %T", from)
		}
	}
}

func labelNames(labels []*tree.CStr) []string {
	names := make([]string, 0, len(labels))
	for _, l := range labels {
		names = append(names, l.Compare())
	}
	return names
}

func TestGraphTableChainSyntax(t *testing.T) {
	g, alias := parseGraphTable(t, `SELECT * FROM GRAPH_TABLE (org_graph
		MATCH (a IS person WHERE a.name = 'Alice')-[IS reports_to]->(m1 IS person)
		      <-[r IS manages|reports_to]-(m2)-[e IS peer]-(IS person)
		WHERE m1.name <> m2.name
		COLUMNS (m1.name AS first, m2.name AS second)) AS g`)
	require.Equal(t, "g", alias)
	require.Equal(t, "org_graph", g.Graph.Compare())
	require.Len(t, g.Paths, 1)
	path := g.Paths[0]
	require.Nil(t, path.Variable)
	require.Equal(t, "a", path.Source.Variable.Compare())
	require.Equal(t, []string{"person"}, labelNames(path.Source.Labels))
	require.NotNil(t, path.Source.Where)

	require.Len(t, path.Hops, 3)
	want := []struct {
		dir            tree.GraphDirection
		edgeVar        string
		edgeLabels     []string
		destVar        string
		destLabelCount int
	}{
		{tree.GraphOutgoing, "", []string{"reports_to"}, "m1", 1},
		{tree.GraphIncoming, "r", []string{"manages", "reports_to"}, "m2", 0},
		{tree.GraphEither, "e", []string{"peer"}, "", 1},
	}
	for i, w := range want {
		hop := path.Hops[i]
		require.Equal(t, w.dir, hop.Direction, "hop %d", i)
		require.False(t, hop.Abbreviated)
		require.Nil(t, hop.Quantifier)
		if w.edgeVar == "" {
			require.Nil(t, hop.Edge.Variable)
		} else {
			require.Equal(t, w.edgeVar, hop.Edge.Variable.Compare())
		}
		require.Equal(t, w.edgeLabels, labelNames(hop.Edge.Labels), "hop %d", i)
		if w.destVar == "" {
			require.Nil(t, hop.Destination.Variable)
		} else {
			require.Equal(t, w.destVar, hop.Destination.Variable.Compare())
		}
		require.Len(t, hop.Destination.Labels, w.destLabelCount)
	}
	require.NotNil(t, g.Where)
	require.Len(t, g.Columns, 2)
	require.Equal(t, "first", string(g.Columns[0].As.Origin()))

	// The formatted text parses back to the same text.
	text := tree.String(g, dialect.MYSQL)
	again, _ := parseGraphTable(t, "select * from "+text)
	require.Equal(t, text, tree.String(again, dialect.MYSQL))
}

// Unsupported forms reach the binder so it can reject each one by name.
func TestGraphTableKeepsUnsupportedShapes(t *testing.T) {
	q := func(match string) string {
		return "select * from graph_table(g match " + match + " columns (a.x as x))"
	}
	g, _ := parseGraphTable(t, q("(a)-[e IS l]->{2}(b)"))
	require.Equal(t, &tree.GraphQuantifier{Min: 2, Max: 2}, g.Paths[0].Hops[0].Quantifier)
	g, _ = parseGraphTable(t, q("(a)-[e IS l]-{1,3}(b)"))
	require.Equal(t, &tree.GraphQuantifier{Min: 1, Max: 3}, g.Paths[0].Hops[0].Quantifier)
	g, _ = parseGraphTable(t, q("(a)<-[e IS l]-*(b)"))
	require.Equal(t, "*", g.Paths[0].Hops[0].Quantifier.Text)
	g, _ = parseGraphTable(t, q("p = (a)-[IS l]->(b)"))
	require.Equal(t, "p", g.Paths[0].Variable.Compare())
	g, _ = parseGraphTable(t, q("(a)-[IS l]->(b), (b)-[IS l]->(c)"))
	require.Len(t, g.Paths, 2)
	g, _ = parseGraphTable(t, q("(a)->(b)<-(c)-(d)"))
	for i, dir := range []tree.GraphDirection{tree.GraphOutgoing, tree.GraphIncoming, tree.GraphEither} {
		require.True(t, g.Paths[0].Hops[i].Abbreviated)
		require.Equal(t, dir, g.Paths[0].Hops[i].Direction)
	}
	g, _ = parseGraphTable(t, q("()-[e]->()"))
	require.Nil(t, g.Paths[0].Source.Variable)
	require.Empty(t, g.Paths[0].Hops[0].Edge.Labels)
	for _, text := range []string{
		"(a)-[e IS l]->{2}(b)", "(a)-[e IS l]-{1,}(b)", "(a)-[e IS l]-{,3}(b)",
		"(a)<-[e IS l]-*(b)", "(a)-[e IS l]->+(b)", "p = (a)-[IS l]->(b)",
		"(a)-[IS l]->(b), (b)-[IS l]->(c)", "(a)->(b)<-(c)-(d)", "()-[e]->()",
	} {
		g, _ := parseGraphTable(t, q(text))
		formatted := tree.String(g, dialect.MYSQL)
		again, _ := parseGraphTable(t, "select * from "+formatted)
		require.Equal(t, formatted, tree.String(again, dialect.MYSQL), text)
	}
}

func TestCreatePropertyGraphSyntax(t *testing.T) {
	const sql = `CREATE PROPERTY GRAPH Org_Graph
	  VERTEX TABLES (
	    employee AS people KEY (id) LABEL person PROPERTIES (name, title AS role) LABEL staff NO PROPERTIES,
	    dept KEY (org, id)
	  )
	  EDGE TABLES (
	    employee AS reports KEY (id)
	      SOURCE KEY (id) REFERENCES people (id)
	      DESTINATION KEY (manager_id) REFERENCES people (id)
	      LABEL reports_to NO PROPERTIES
	  )`
	stmt, err := ParseOne(context.Background(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	g, ok := stmt.(*tree.CreatePropertyGraph)
	require.True(t, ok, "%T", stmt)
	require.Equal(t, tree.Identifier("org_graph"), g.Name)
	require.Len(t, g.Vertices, 2)
	people := g.Vertices[0]
	require.Equal(t, tree.Identifier("employee"), people.Table)
	require.Equal(t, tree.Identifier("people"), people.Alias)
	require.Equal(t, tree.IdentifierList{"id"}, people.Key)
	require.Len(t, people.Labels, 2)
	require.Equal(t, []tree.GraphProperty{{Column: "name"}, {Column: "title", Alias: "role"}}, people.Labels[0].Properties)
	require.Nil(t, people.Labels[1].Properties)
	dept := g.Vertices[1]
	require.Empty(t, dept.Alias)
	require.Equal(t, tree.IdentifierList{"org", "id"}, dept.Key)
	require.Empty(t, dept.Labels)
	require.Len(t, g.Edges, 1)
	edge := g.Edges[0]
	require.Equal(t, tree.IdentifierList{"id"}, edge.Source.Columns)
	require.Equal(t, tree.Identifier("people"), edge.Destination.Vertex)
	require.Equal(t, tree.IdentifierList{"manager_id"}, edge.Destination.Columns)
	require.Equal(t, tree.IdentifierList{"id"}, edge.Destination.ReferencedKey)

	formatted := tree.String(g, dialect.MYSQL)
	again, err := ParseOne(context.Background(), formatted, 1)
	require.NoError(t, err, formatted)
	defer again.Free()
	require.Equal(t, formatted, tree.String(again, dialect.MYSQL))
}

// The new words are non-reserved: existing names and the JSON arrow,
// full-text MATCH and table-function syntax keep their meaning.
func TestGraphKeywordsRemainIdentifiers(t *testing.T) {
	for _, sql := range []string{
		"create table graph (source int, destination int, label varchar(10), edge int, vertex int, property int, graph_table int)",
		"select source, destination, label, edge, vertex, property, graph, graph_table from graph as label",
		"select g.source from graph g join property p on g.edge = p.vertex where g.label = 'x'",
		"select graph_table(1)",
		"select * from graph_table",
		"select * from graph_table(1) as g",
		"select * from generate_series(1, 3) as source",
		"select a->'$.x', a->>'$.y' from t",
		"select * from t where match(a) against('x')",
		"select * from t where a - b > 0 and c <-1",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)
			stmt.Free()
		})
	}
	stmt, err := ParseOne(context.Background(), "select * from graph_table(1) as g", 1)
	require.NoError(t, err)
	defer stmt.Free()
	from := firstAliasedTable(t, stmt)
	_, isFunction := from.Expr.(*tree.TableFunction)
	require.True(t, isFunction, "%T", from.Expr)

	_, err = ParseOne(context.Background(), "select * from other_fn(g match (a) columns (a.x as x))", 1)
	require.ErrorContains(t, err, "expected GRAPH_TABLE before a graph pattern")
}

// Before CREATE PROPERTY GRAPH these words were bare identifiers. Positions
// that accept only ID-like names (function calls, role names and Iceberg
// refs) must still accept them, as must the ordinary identifier positions.
// The templates mirror a differential parse of main against this grammar.
func TestGraphKeywordsKeepBareIdentifierPositions(t *testing.T) {
	templates := []string{
		// ID-only positions: generic_function_name, role_name, iceberg_ref_name.
		"select {w}(1)",
		"select {w}(a, b) from t",
		"create role {w}",
		"drop role {w}",
		"grant select on table t to {w}",
		"grant {w} to u1",
		"revoke {w} from u1",
		"set role {w}",
		"alter role {w} rename to r2",
		"alter role {w} add rule \"select 1\" on table db.t",
		"show rules on role {w}",
		"select * from t for iceberg ref {w}",
		// Ordinary identifier positions.
		"select a {w} from t",
		"select * from t {w}",
		"select * from db.{w}",
		"with {w} as (select 1) select * from {w}",
		"select count({w}) from t group by {w} having {w} > 1 order by {w}",
		"insert into t ({w}) values (1)",
		"update t set {w} = 1 where {w} = 2",
		"alter table t rename column a to {w}",
		"create index {w} on t ({w})",
		"create user {w} identified by 'x'",
		"prepare {w} from 'select 1'",
		"create account {w} admin_name 'a' identified by 'b'",
	}
	for _, w := range []string{"graph", "property", "vertex", "edge", "label", "source", "destination"} {
		for _, tpl := range templates {
			sql := strings.ReplaceAll(tpl, "{w}", w)
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err, sql)
			stmt.Free()
		}
	}
}
