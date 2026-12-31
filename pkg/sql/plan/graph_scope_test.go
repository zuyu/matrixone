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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestGraphRestrictionClone(t *testing.T) {
	name := graphColumn("a", "id")
	name.GraphRestriction = graphOtherElement
	cloned := cloneTreeExpr(name).(*tree.UnresolvedName)
	require.NotSame(t, name, cloned)
	require.Equal(t, name.GraphRestriction, cloned.GraphRestriction)
}

func TestGraphSubqueryBindings(t *testing.T) {
	c := newGraphTestCompiler(t, graphEmployeeDDL)
	registerGraph(t, c, "create property graph g vertex tables (pgq_employee as v key (id) label person properties (id, name))")

	// Each of these causes the binder to copy a restricted reference.
	for _, q := range []string{
		"select count(*) from pgq_employee b group by a.id",
		"select row_number() over (order by a.id) from pgq_employee b limit 1",
		"(select id from pgq_employee b limit 2) order by abs(id-a.id), id limit 1",
		"(select id from pgq_employee b limit 2) order by (select a.id), id limit 1",
	} {
		_, err := buildGraphPlan(t, c, "select * from graph_table(g match (s where s.id=("+q+")), (a) columns (s.id)) gt")
		require.ErrorContains(t, err, "another element's variable a", q)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), q)
	}

	// A local a wins even in a restricted position.
	_, err := buildGraphPlan(t, c, "select * from graph_table(g match (s where s.id=(select max(a.id) from pgq_employee a)), (a) columns (s.id)) gt")
	require.NoError(t, err)

	// A property used only inside a nested graph has no slot. Do not read
	// the same-named column from the outer employee.
	_, err = buildGraphPlan(t, c, "select a.id, (select max(n) from graph_table(g match (a) columns (a.id, "+
		"(select max(n) from graph_table(g match (b) columns ((select a.name) as n)) z) as n)) gt) from pgq_employee a")
	require.ErrorContains(t, err, "GRAPH_TABLE property a.name is not readable from a nested GRAPH_TABLE")
}

func TestGraphUnqualifiedProperty(t *testing.T) {
	c := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, c, "create property graph g vertex tables (pgq_employee as v key (id) label person properties (id, name))")
	const outer = "select o.id, (select max(n) from graph_table(g match (a) columns ((%s) as n)) gt) from pgq_employee o"

	// id is the vertex's, as it would be the column of a table a. The outer
	// employee must not supply it.
	for _, q := range []string{
		"select id + a.id",
		"select max(a.id) from (select a.id, row_number() over (order by a.id) as rn group by a.id with rollup having id = 2) a",
		"select max(d.x) from (select a.id + 0 as x, row_number() over (order by a.id) as rn group by a.id with rollup having id = 2) d",
	} {
		_, err := buildGraphPlan(t, c, fmt.Sprintf(outer, q))
		require.NoError(t, err, q)
		_, err = buildGraphPlan(t, c, "select * from graph_table(g match (a) columns (("+q+") as n)) gt")
		require.NoError(t, err, q)
	}
	// Nothing else reads the property, so no slot carries it.
	_, err := buildGraphPlan(t, c, fmt.Sprintf(outer, "select id"))
	require.ErrorContains(t, err, "unqualified column id in a GRAPH_TABLE subquery is a property of graph variable a; write a.id")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

	// Copies of an unqualified name keep the restriction too.
	registerGraph(t, c, "create property graph two vertex tables (pgq_employee as v key (id) label person properties (id), pgq_employee as w key (id) label other properties (name))")
	for _, q := range []string{
		"select count(*) from pgq_reports r group by name",
		"select row_number() over (order by name) from pgq_reports r limit 1",
		"(select id from pgq_reports r limit 2) order by length(name), id limit 1",
	} {
		_, err = buildGraphPlan(t, c, "select * from graph_table(two match (s is person where s.id=("+q+")), (a is other) columns (s.id, (select a.name) as n)) gt")
		require.ErrorContains(t, err, "another element's variable a", q)
	}
	_, err = buildGraphPlan(t, c, "select * from graph_table(two match (s is person where exists (select 1 from pgq_reports r where src = s.id and dst = id)), (a is other) columns (s.id, (select a.name) as n)) gt")
	require.NoError(t, err)
	_, err = buildGraphPlan(t, c, "select * from graph_table(two match (s is person), (a is other) columns (s.id, (select a.name) as n, (select sum(result) from generate_series(1, length(name)) x) as m)) gt")
	require.ErrorContains(t, err, "in the arguments of a table function")

	// name is no property of the nested graph, so its restrictions do not apply.
	registerGraph(t, c, "create property graph ids vertex tables (pgq_employee as v key (id) label person properties (id))")
	for _, inner := range []string{
		"(b where exists (select 1 from pgq_reports r where length(name) = src)) columns (b.id as i)",
		"(b) columns ((select sum(result) from generate_series(1, length(name)) x) as i)",
	} {
		_, err = buildGraphPlan(t, c, "select * from graph_table(two match (a is other) columns ((select a.name) as z, (select count(*) from graph_table(ids match "+inner+") y) as n)) gt")
		require.NoError(t, err, inner)
	}

	// A local column wins, and a column that is no property reads outward.
	for _, q := range []string{"select max(id) from pgq_employee b", "select manager_id"} {
		_, err := buildGraphPlan(t, c, fmt.Sprintf(outer, q))
		require.NoError(t, err, q)
	}
	_, err = buildGraphPlan(t, c, "select * from graph_table(g match (b), (a) columns ((select id) as n)) gt")
	require.ErrorContains(t, err, "ambiguous column reference 'id'")
}
