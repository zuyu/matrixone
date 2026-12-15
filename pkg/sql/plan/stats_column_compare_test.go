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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
)

func TestUniformLessProbability(t *testing.T) {
	for _, tc := range []struct {
		name               string
		xLo, xHi, yLo, yHi float64
		want               float64
	}{
		{"same range", 0, 10, 0, 10, 0.5},
		{"y shifted up", 0, 10, 5, 15, 0.875},
		{"y shifted down", 5, 15, 0, 10, 0.125},
		{"x below y", 0, 10, 20, 30, 1},
		{"x above y", 20, 30, 0, 10, 0},
		{"touching", 0, 10, 10, 20, 1},
		{"y inside x", 0, 10, 4, 6, 0.5},
		{"x point inside y", 5, 5, 0, 10, 0.5},
		{"y point inside x", 0, 10, 4, 4, 0.4},
		{"equal points", 3, 3, 3, 3, 0},
		{"lower point", 2, 2, 3, 3, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.InDelta(t, tc.want, uniformLessProbability(tc.xLo, tc.xHi, tc.yLo, tc.yHi), 1e-12)
		})
	}
}

// columnCompareTestBuilder binds a table at tag 0 whose statistics put
// commit dates in [1992-01-31, 1998-10-31] and receipt dates in
// [1992-01-04, 1998-12-31], as TPC-H's lineitem does.
func columnCompareTestBuilder(t *testing.T) (*QueryBuilder, *pb.StatsInfo) {
	statsCache := NewStatsCache()
	stats := NewStatsInfo()
	stats.TableCnt = 1000
	set := func(name string, typ types.T, lo, hi float64) {
		stats.DataTypeMap[name] = uint64(typ)
		stats.MinValMap[name] = lo
		stats.MaxValMap[name] = hi
	}
	date := func(y int32, m, d uint8) float64 { return float64(types.DateFromCalendar(y, m, d)) }
	set("commit", types.T_date, date(1992, 1, 31), date(1998, 10, 31))
	set("receipt", types.T_date, date(1992, 1, 4), date(1998, 12, 31))
	set("shipped", types.T_datetime, 0, 100)
	set("mode", types.T_varchar, 0, 100)
	set("later", types.T_date, date(2000, 1, 1), date(2001, 1, 1))
	set("label", types.T_varchar, 0, 100)
	statsCache.Set(1, stats)
	ctx := &statsCacheCompilerContext{
		MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
		statsCache:          statsCache,
	}
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	builder.tag2Table[0] = &planpb.TableDef{TblId: 1, Cols: []*planpb.ColDef{
		{Name: "commit", Typ: planpb.Type{Id: int32(types.T_date)}},
		{Name: "receipt", Typ: planpb.Type{Id: int32(types.T_date)}},
		{Name: "shipped", Typ: planpb.Type{Id: int32(types.T_datetime)}},
		{Name: "mode", Typ: planpb.Type{Id: int32(types.T_varchar)}},
		{Name: "later", Typ: planpb.Type{Id: int32(types.T_date)}},
		{Name: "label", Typ: planpb.Type{Id: int32(types.T_varchar)}},
	}}
	builder.tag2Table[1] = builder.tag2Table[0]
	return builder, stats
}

func columnCompareCol(builder *QueryBuilder, relPos, colPos int32) *planpb.Expr {
	def := builder.tag2Table[relPos].Cols[colPos]
	return &planpb.Expr{Typ: def.Typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
		RelPos: relPos, ColPos: colPos, Name: def.Name,
	}}}
}

func columnCompareFunc(t *testing.T, name string, args ...*planpb.Expr) *planpb.Expr {
	expr, err := BindFuncExprImplByPlanExpr(context.Background(), name, args)
	require.NoError(t, err)
	return expr
}

func TestColumnComparisonSelectivity(t *testing.T) {
	builder, stats := columnCompareTestBuilder(t)
	col := func(pos int32) *planpb.Expr { return columnCompareCol(builder, 0, pos) }
	estimate := func(expr *planpb.Expr) float64 {
		return estimateExprSelectivity(expr, builder, stats)
	}

	lessThan := estimate(columnCompareFunc(t, "<", col(0), col(1)))
	require.InDelta(t, 0.5, lessThan, 0.02, "overlapping date ranges")
	require.InDelta(t, lessThan, estimate(columnCompareFunc(t, ">", col(1), col(0))), 1e-12, "> swaps sides")
	require.InDelta(t, lessThan, estimate(columnCompareFunc(t, "<=", col(0), col(1))), 1e-12)
	require.InDelta(t, 1-lessThan, estimate(columnCompareFunc(t, ">=", col(0), col(1))), 1e-12)
	require.Equal(t, 1.0, estimate(columnCompareFunc(t, "<", col(0), col(4))), "disjoint ranges")
	require.Equal(t, 0.00000001, estimate(columnCompareFunc(t, ">", col(0), col(4))), "floor, never impossible")

	// NULLs never satisfy the comparison.
	stats.NullCntMap["receipt"] = 500
	require.InDelta(t, lessThan/2, estimate(columnCompareFunc(t, "<", col(0), col(1))), 1e-12)
	delete(stats.NullCntMap, "receipt")

	// Everything the uniform model cannot read keeps the default.
	for name, expr := range map[string]*planpb.Expr{
		"string":      columnCompareFunc(t, "<", col(3), col(5)),
		"other table": columnCompareFunc(t, "<", col(0), columnCompareCol(builder, 1, 1)),
		"expression": columnCompareFunc(t, "<", col(0), &planpb.Expr{Typ: col(1).Typ, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "date_add"}, Args: []*planpb.Expr{col(1)},
		}}}),
		"mixed types":   columnCompareFunc(t, "<", col(0), col(2)),
		"not a compare": columnCompareFunc(t, "<>", col(0), col(1)),
	} {
		got := estimate(expr)
		if name == "not a compare" {
			require.Equal(t, 0.9, got, name)
			continue
		}
		require.Equal(t, 0.1, got, name)
	}
	delete(stats.MaxValMap, "receipt")
	require.Equal(t, 0.1, estimate(columnCompareFunc(t, "<", col(0), col(1))), "missing statistic")
}

// TestColumnComparisonFilterOrder is TPC-H Q12's lineitem filter list: the
// one-year receipt range keeps about a seventh of the rows and the two
// column comparisons about half each, so the scan must test the range first.
func TestColumnComparisonFilterOrder(t *testing.T) {
	builder, stats := columnCompareTestBuilder(t)
	col := func(pos int32) *planpb.Expr { return columnCompareCol(builder, 0, pos) }
	date := func(y int32, m, d uint8) *planpb.Expr {
		return makePlan2DateConstExprWithType(int32(types.DateFromCalendar(y, m, d)))
	}
	commitBeforeReceipt := columnCompareFunc(t, "<", col(0), col(1))
	receiptBefore := columnCompareFunc(t, "<", col(1), date(1995, 1, 1))
	receiptFrom := columnCompareFunc(t, ">=", col(1), date(1994, 1, 1))
	filters := []*planpb.Expr{commitBeforeReceipt, receiptBefore, receiptFrom}
	for _, filter := range filters {
		estimateExprSelectivity(filter, builder, stats)
	}
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeType:   planpb.Node_TABLE_SCAN,
		ObjRef:     &planpb.ObjectRef{},
		FilterList: filters,
	})
	sortFilterListByStats(context.Background(), 0, builder)
	got := builder.qry.Nodes[0].FilterList
	require.Same(t, commitBeforeReceipt, got[len(got)-1], "column comparison goes after the range bounds")
}
