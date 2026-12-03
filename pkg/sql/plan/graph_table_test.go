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

package plan

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// newGraphTestCompiler returns a mock compiler whose default database "tpch"
// holds the given ordinary base tables.
func newGraphTestCompiler(t *testing.T, ddls ...string) *MockCompilerContext {
	t.Helper()
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, ddl := range ddls {
		p, err := runOneStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		def := p.GetDdl().GetCreateTable().GetTableDef()
		def.TableType = catalog.SystemOrdinaryRel // the engine reports the relkind on resolution
		mock.ctxt.tables[def.Name] = def
		mock.ctxt.objects[def.Name] = &ObjectRef{SchemaName: "tpch", ObjName: def.Name}
	}
	return &mock.ctxt
}

func registerGraph(t *testing.T, database, ddl string) {
	t.Helper()
	remove, err := RegisterGraphDeclaration(context.Background(), 0, database, ddl)
	require.NoError(t, err, ddl)
	t.Cleanup(remove)
}

func parseGraphStatement(t *testing.T, compiler CompilerContext, sql string) tree.Statement {
	t.Helper()
	stmt, err := mysql.ParseOne(compiler.GetContext(), sql, 1)
	require.NoError(t, err, sql)
	t.Cleanup(stmt.Free)
	return stmt
}

func buildGraphPlan(t *testing.T, compiler CompilerContext, sql string) (*Plan, error) {
	t.Helper()
	return BuildPlan(compiler, parseGraphStatement(t, compiler, sql), false, nil)
}

// reachableNodes returns the nodes reachable from the plan roots.
func reachableNodes(q *pb.Query) []*pb.Node {
	var out []*pb.Node
	var visit func(int32)
	visit = func(id int32) {
		node := q.Nodes[id]
		out = append(out, node)
		for _, child := range node.Children {
			visit(child)
		}
	}
	for _, step := range q.Steps {
		visit(step)
	}
	return out
}

func countNodes(q *pb.Query, typ pb.Node_NodeType) int {
	n := 0
	for _, node := range reachableNodes(q) {
		if node.NodeType == typ {
			n++
		}
	}
	return n
}

const (
	graphEmployeeDDL = "create table pgq_employee (id bigint primary key, name varchar(32), manager_id bigint)"
	graphReportsDDL  = "create table pgq_reports (id bigint primary key, src bigint, dst bigint)"
	graphPersonDDL   = "create table pgq_person (id bigint primary key, name varchar(32), salary int)"
	graphCompanyDDL  = "create table pgq_company (id bigint primary key, name varchar(32))"
	graphOwnsDDL     = "create table pgq_owns (id bigint primary key, owner bigint, owned bigint)"
	graphHoldsDDL    = "create table pgq_holds (id bigint primary key, parent bigint, child bigint)"

	// One table supplies both the vertices and the reporting edges.
	graphOrgDecl = `create property graph org_graph
		vertex tables (pgq_employee as people key (id) label person properties (name))
		edge tables (pgq_employee as reports key (id)
			source key (id) references people (id)
			destination key (manager_id) references people (id)
			label reports_to no properties)`
	// The same relationship stored in a separate edge table.
	graphSplitDecl = `create property graph split_graph
		vertex tables (pgq_employee as people key (id) label person properties (name))
		edge tables (pgq_reports as reports key (id)
			source key (src) references people (id)
			destination key (dst) references people (id)
			label reports_to no properties)`
	// One label on two vertex tables; owns connects person to company and
	// company to company through different edge tables.
	graphOwnershipDecl = `create property graph ownership
		vertex tables (
			pgq_person as person key (id) label party properties (name) label human properties (name)
				label payroll properties (salary),
			pgq_company as company key (id) label party properties (name))
		edge tables (
			pgq_owns as owns key (id) source key (owner) references person (id)
				destination key (owned) references company (id) label owns no properties,
			pgq_holds as holds key (id) source key (parent) references company (id)
				destination key (child) references company (id) label owns no properties)`
)

func TestGraphDeclarationRegistryScope(t *testing.T) {
	ctx := context.Background()
	remove, err := RegisterGraphDeclaration(ctx, 7, "Db1", graphOrgDecl)
	require.NoError(t, err)
	require.NotNil(t, lookupGraphDeclaration(7, "db1", "ORG_GRAPH"))
	require.Nil(t, lookupGraphDeclaration(8, "db1", "org_graph"), "another account")
	require.Nil(t, lookupGraphDeclaration(7, "db2", "org_graph"), "another database")
	_, err = RegisterGraphDeclaration(ctx, 7, "db1", graphOrgDecl)
	require.ErrorContains(t, err, "already exists")
	remove()
	require.Nil(t, lookupGraphDeclaration(7, "db1", "org_graph"))

	_, err = RegisterGraphDeclaration(ctx, 7, "db1", "select 1")
	require.ErrorContains(t, err, "expected CREATE PROPERTY GRAPH")
	_, err = RegisterGraphDeclaration(ctx, 7, "", graphOrgDecl)
	require.Error(t, err)
}

func TestCreatePropertyGraphStatementIsNotExecutable(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL)
	_, err := buildGraphPlan(t, compiler, graphOrgDecl)
	require.ErrorContains(t, err, "CREATE PROPERTY GRAPH")
	require.ErrorContains(t, err, "not supported")
}

func TestGraphDeclarationBinding(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL, graphPersonDDL, graphCompanyDDL,
		"create table pgq_dept (org bigint, id int, name varchar(20), primary key (org, id))",
		"create table pgq_member (id bigint primary key, dept_org bigint, dept_id bigint, joined date)",
		"create table pgq_float_key (id double primary key, name varchar(32))",
		"create table pgq_text (id bigint primary key, name text)")
	const query = "select * from graph_table(g match (v) columns (v.id as id))"
	for _, tc := range []struct {
		name, decl, err string
	}{
		{"valid self-referencing edge", `vertex tables (pgq_employee as people key (id) label person properties (id, name))
			edge tables (pgq_employee as reports key (id) source key (id) references people (id)
			destination key (manager_id) references people (id) label reports_to no properties)`, ""},
		{"composite keys and mixed integer widths", `vertex tables (pgq_dept as dept key (org, id) label dept properties (id))
			edge tables (pgq_member as member key (id) source key (dept_org, dept_id) references dept (org, id)
			destination key (dept_org, dept_id) references dept (org, id) label in_dept no properties)`, ""},
		{"implicit alias", `vertex tables (pgq_employee key (id) label person no properties)`, "explicit alias and KEY"},
		{"implicit key", `vertex tables (pgq_employee as people label person no properties)`, "explicit alias and KEY"},
		{"implicit label", `vertex tables (pgq_employee as people key (id))`, "explicit LABEL"},
		{"duplicate alias", `vertex tables (pgq_employee as v key (id) label a no properties, pgq_person as v key (id) label b no properties)`, "duplicate graph element alias"},
		{"unknown table", `vertex tables (pgq_absent as v key (id) label a no properties)`, "pgq_absent"},
		{"key is not the primary key", `vertex tables (pgq_employee as v key (manager_id) label a no properties)`, "primary key"},
		{"partial composite key", `vertex tables (pgq_dept as v key (org) label a no properties)`, "complete primary key"},
		{"composite key out of order", `vertex tables (pgq_dept as v key (id, org) label a no properties)`, "in order"},
		{"floating-point key", `vertex tables (pgq_float_key as v key (id) label a no properties)`, "does not distinguish stored keys"},
		{"unknown property column", `vertex tables (pgq_employee as v key (id) label a properties (salary))`, "unknown graph property column"},
		{"renamed property", `vertex tables (pgq_employee as v key (id) label a properties (name as full_name))`, "renamed graph property"},
		{"duplicate label on one element", `vertex tables (pgq_employee as v key (id) label a no properties label a no properties)`, "duplicate graph label"},
		{"shared label with different properties", `vertex tables (pgq_employee as e key (id) label a properties (name),
			pgq_company as c key (id) label a no properties)`, "different properties"},
		{"one property with two types", `vertex tables (pgq_employee as e key (id) label a properties (name),
			pgq_text as x key (id) label b properties (name))`, "inconsistent declared types"},
		{"endpoint references an edge", `vertex tables (pgq_employee as people key (id) label person no properties)
			edge tables (pgq_reports as r key (id) source key (src) references r (id)
			destination key (dst) references people (id) label l no properties)`, "unknown vertex element r"},
		{"endpoint arity", `vertex tables (pgq_dept as dept key (org, id) label dept no properties)
			edge tables (pgq_member as m key (id) source key (dept_id) references dept (id)
			destination key (dept_org, dept_id) references dept (org, id) label l no properties)`, "complete key"},
		{"endpoint key order", `vertex tables (pgq_dept as dept key (org, id) label dept no properties)
			edge tables (pgq_member as m key (id) source key (dept_id, dept_org) references dept (id, org)
			destination key (dept_org, dept_id) references dept (org, id) label l no properties)`, "declaration order"},
		{"incomparable endpoint", `vertex tables (pgq_employee as people key (id) label person no properties)
			edge tables (pgq_member as m key (id) source key (joined) references people (id)
			destination key (dept_id) references people (id) label l no properties)`, "incomparable graph endpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registerGraph(t, "tpch", "create property graph g "+tc.decl)
			_, err := buildGraphPlan(t, compiler, query)
			if tc.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestGraphTableOneHopPlan(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, "tpch", graphOrgDecl)
	registerGraph(t, "tpch", graphSplitDecl)
	const oneHop = `select * from graph_table(%s match (a is person where a.name = 'Alice')
		-[is reports_to]->(m is person) columns (m.name as manager_name))`

	p, err := buildGraphPlan(t, compiler, fmt.Sprintf(oneHop, "org_graph"))
	require.NoError(t, err)
	cols := GetResultColumnsFromPlan(p)
	require.Len(t, cols, 1)
	require.Equal(t, "manager_name", cols[0].Name)
	require.Equal(t, int32(types.T_varchar), cols[0].Typ.Id)
	require.Equal(t, int32(32), cols[0].Typ.Width)
	// The edge shares the scan of its source vertex: two scans, one join.
	require.Equal(t, 2, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN))
	require.Zero(t, countNodes(p.GetQuery(), pb.Node_UNION_ALL))

	// A separate edge table takes the general three-scan path.
	p, err = buildGraphPlan(t, compiler, fmt.Sprintf(oneHop, "split_graph"))
	require.NoError(t, err)
	require.Equal(t, 3, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN))
}

func TestGraphTableChainScanShapes(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, "tpch", graphOrgDecl)
	registerGraph(t, "tpch", graphSplitDecl)
	chain := func(graph string, hops int) string {
		q := "select * from graph_table(" + graph + " match (a is person)"
		for i := 1; i <= hops; i++ {
			q += fmt.Sprintf("-[is reports_to]->(m%d is person)", i)
		}
		return q + fmt.Sprintf(" columns (m%d.name as top))", hops)
	}
	for hops := 1; hops <= 3; hops++ {
		p, err := buildGraphPlan(t, compiler, chain("org_graph", hops))
		require.NoError(t, err)
		require.Equal(t, hops+1, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN), "shared scans, %d hops", hops)
		p, err = buildGraphPlan(t, compiler, chain("split_graph", hops))
		require.NoError(t, err)
		require.Equal(t, 2*hops+1, countNodes(p.GetQuery(), pb.Node_TABLE_SCAN), "general scans, %d hops", hops)
	}
}

func TestGraphTableLabelExpansion(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, "tpch", graphOwnershipDecl)
	for _, tc := range []struct {
		name, match string
		branches    int
	}{
		// person->company and company->company; no impossible combination.
		{"outgoing", "(a is party)-[is owns]->(b is party)", 2},
		// The reverse orientations add company<-person and company<-company.
		{"either direction", "(a is party)-[is owns]-(b is party)", 4},
		{"incoming", "(a is party)<-[is owns]-(b is party)", 2},
		// Only persons carry the human label.
		{"destination label narrows", "(a is party)-[is owns]->(b is human)", 0},
		{"source label narrows", "(a is human)-[is owns]->(b)", 1},
		{"repeated variable", "(a is party)-[is owns]->(b)-[is owns]->(a)", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildGraphPlan(t, compiler, "select * from graph_table(ownership match "+tc.match+" columns (a.name as a_name))")
			require.NoError(t, err)
			unions := countNodes(p.GetQuery(), pb.Node_UNION_ALL)
			if tc.branches == 0 {
				require.Zero(t, unions)
				return
			}
			require.Equal(t, tc.branches-1, unions)
		})
	}
}

func TestGraphTableTypedMissingProperty(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, "tpch", `create property graph staff vertex tables (
		pgq_person as person key (id) label worker properties (name) label payroll properties (salary),
		pgq_company as company key (id) label worker properties (name) label org properties (name))`)
	p, err := buildGraphPlan(t, compiler, "select * from graph_table(staff match (v is worker) columns (v.name as name, v.salary as pay))")
	require.NoError(t, err)
	cols := GetResultColumnsFromPlan(p)
	require.Equal(t, int32(types.T_int32), cols[1].Typ.Id, "the declared type of salary")
	require.Equal(t, 1, countNodes(p.GetQuery(), pb.Node_UNION_ALL))
	// No element table reachable through org exposes salary.
	_, err = buildGraphPlan(t, compiler, "select * from graph_table(staff match (v is org) columns (v.salary as pay))")
	require.ErrorContains(t, err, "unknown graph property v.salary")
}

func TestGraphTableDisconnectedPatternKeepsSchema(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, "tpch", graphOwnershipDecl)
	// owns never ends at a human, so no assignment connects the endpoints.
	const disconnected = "select * from graph_table(ownership match (a is party)-[is owns]->(b is human) where a.name = 'x' columns (b.name as b_name, b.salary as pay))"
	p, err := buildGraphPlan(t, compiler, disconnected)
	require.NoError(t, err)
	cols := GetResultColumnsFromPlan(p)
	require.Equal(t, []string{"b_name", "pay"}, []string{cols[0].Name, cols[1].Name})
	require.Equal(t, int32(types.T_varchar), cols[0].Typ.Id)
	require.Equal(t, int32(types.T_int32), cols[1].Typ.Id)
	// A misspelled property is still diagnosed on a disconnected path.
	_, err = buildGraphPlan(t, compiler, "select * from graph_table(ownership match (a is party)-[is owns]->(b is human) columns (b.nmae as b_name))")
	require.ErrorContains(t, err, "unknown graph property b.nmae")
}

func TestGraphTableRejectsInvalidPatterns(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, "tpch", graphOrgDecl)
	registerGraph(t, "tpch", graphOwnershipDecl)
	for _, tc := range []struct{ name, query, err string }{
		{"unknown graph", "select * from graph_table(no_graph match (a) columns (a.name as n))", "unknown property graph no_graph"},
		{"unknown vertex label", "select * from graph_table(org_graph match (a is absent) columns (a.name as n))", "unknown vertex label absent"},
		{"unknown edge label", "select * from graph_table(org_graph match (a)-[is absent]->(b) columns (a.name as n))", "unknown edge label absent"},
		{"unknown property", "select * from graph_table(org_graph match (a) columns (a.salary as n))", "unknown graph property a.salary"},
		{"unknown variable", "select * from graph_table(org_graph match (a) columns (z.name as n))", "unknown graph variable z"},
		{"vertex and edge variable", "select * from graph_table(org_graph match (a)-[a is reports_to]->(b) columns (b.name as n))", "both a vertex and an edge"},
		{"unqualified property", "select * from graph_table(org_graph match (a) where name = 'x' columns (a.name as n))", "must be qualified"},
		{"duplicate expression name", "select * from graph_table(org_graph match (a) columns (upper(a.name), upper(a.name)))", "Duplicate column name 'upper(a.name)'"},
		{"duplicate output name", "select * from graph_table(org_graph match (a)-[is reports_to]->(b) columns (a.name, b.NAME))", "Duplicate column name 'NAME'"},
		{"duplicate alias", "select * from graph_table(org_graph match (a) columns (a.name, upper(a.name) as Name))", "Duplicate column name 'Name'"},
		{"graph variable outside GRAPH_TABLE", "select a.name from graph_table(org_graph match (a) columns (a.name as n)) g", "missing FROM-clause entry for table 'a'"},
		{"non-local element predicate", "select * from graph_table(org_graph match (a)-[is reports_to]->(b is person where a.name = 'x') columns (b.name as n))", "another element's variable a"},
		{"MATCHNUM in a predicate", "select * from graph_table(org_graph match (a) where matchnum() > 1 columns (a.name))", "GRAPH_TABLE matchnum() outside COLUMNS"},
		{"MATCHNUM in an element predicate", "select * from graph_table(org_graph match (a where exists (select matchnum())) columns (a.name))", "outside COLUMNS"},
		{"MATCHNUM with arguments", "select * from graph_table(org_graph match (a) columns (matchnum(a.name) as m))", "MATCHNUM takes no arguments"},
		{"PROPERTY_EXISTS on a property reference", "select * from graph_table(org_graph match (a) columns (property_exists(a.name, name) as e))", "PROPERTY_EXISTS takes a graph variable and a property name"},
		{"PROPERTY_EXISTS on an unknown variable", "select * from graph_table(org_graph match (a) columns (property_exists(z, name) as e))", "unknown graph variable z"},
		{"PROPERTY_EXISTS on another element", "select * from graph_table(org_graph match (a)-[is reports_to]->(b where property_exists(a, name)) columns (b.name))", "another element's variable a"},
		{"unqualified name in COLUMNS", "select * from graph_table(org_graph match (a) columns (upper(name) as n))", "must be qualified"},
		{"unknown variable in subquery", "select * from graph_table(org_graph match (a) where a.name in (select z.name from pgq_employee e) columns (a.name as n))", "missing FROM-clause entry for table 'z'"},
		{"non-local reference in subquery", "select * from graph_table(org_graph match (a)-[is reports_to]->(b where exists (select 1 from pgq_employee e where e.name = a.name)) columns (b.name as n))", "another element's variable a"},
		{"unknown property in subquery", "select * from graph_table(org_graph match (a) where exists (select 1 from pgq_employee e where e.id = a.salary) columns (a.name as n))", "unknown graph property a.salary"},
		{"two path patterns", "select * from graph_table(org_graph match (a), (b) columns (a.name as n))", "more than one path pattern"},
		{"path variable", "select * from graph_table(org_graph match p = (a) columns (a.name as n))", "path variables"},
		{"quantified edge", "select * from graph_table(org_graph match (a)-[is reports_to]->{2}(b) columns (b.name as n))", "quantified edge patterns"},
		{"abbreviated edge", "select * from graph_table(org_graph match (a)->(b) columns (b.name as n))", "abbreviated edge patterns"},
		{"unlabeled edge", "select * from graph_table(org_graph match (a)-[e]->(b) columns (b.name as n))", "without a label expression"},
		{"all properties", "select * from graph_table(org_graph match (a) columns (a.*))", "all-properties"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildGraphPlan(t, compiler, tc.query)
			require.Error(t, err)
			t.Logf("%s: %v", tc.name, err)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestGraphTablePlanningBudgets(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphPersonDDL, graphCompanyDDL, graphOwnsDDL, graphHoldsDDL)
	registerGraph(t, "tpch", graphOwnershipDecl)
	// Exactly two complete assignments: person->company and company->company.
	stmt := parseGraphStatement(t, compiler,
		"select * from graph_table(ownership match (a is party)-[is owns]->(b is party) columns (a.name as n))")
	g := firstGraphTable(t, stmt)
	plan := func(budget graphPlanBudget) error {
		b := NewQueryBuilder(pb.Query_SELECT, compiler, false, true)
		b.graphBudget = &budget
		_, err := b.bindGraphTable(g, NewBindContext(b, nil))
		return err
	}
	require.NoError(t, plan(graphPlanBudget{extensions: 100, branches: 2, nodes: 100}))
	require.ErrorContains(t, plan(graphPlanBudget{extensions: 100, branches: 1, nodes: 100}), "completed assignment budget exceeded")
	require.ErrorContains(t, plan(graphPlanBudget{extensions: 1, branches: 2, nodes: 100}), "candidate inspection budget exceeded")
	require.ErrorContains(t, plan(graphPlanBudget{extensions: 100, branches: 2, nodes: 8}), "plan node budget exceeded")
	// The default budgets plan the same statement.
	_, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)

	// Cancellation is observed during enumeration.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	compiler.SetContext(cancelled)
	defer compiler.SetContext(context.Background())
	require.ErrorIs(t, plan(newGraphPlanBudget()), context.Canceled)
}

func firstGraphTable(t *testing.T, stmt tree.Statement) *tree.GraphTable {
	t.Helper()
	from := stmt.(*tree.Select).Select.(*tree.SelectClause).From.Tables[0]
	for {
		switch v := from.(type) {
		case *tree.JoinTableExpr:
			from = v.Left
		case *tree.AliasedTableExpr:
			g, ok := v.Expr.(*tree.GraphTable)
			require.True(t, ok, "%T", v.Expr)
			return g
		default:
			t.Fatalf("unexpected FROM item %T", from)
		}
	}
}
