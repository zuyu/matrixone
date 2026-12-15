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
	"math"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// estimateColumnComparisonSelectivity estimates a range comparison between
// two columns of one table, such as l_commitdate < l_receiptdate, from the
// columns' min/max statistics. It assumes each column is uniform over its
// [min, max] and that the two are independent, and returns the probability
// that the comparison holds for a row whose columns are both non-NULL, times
// the fraction of such rows. ok is false when the comparison is of another
// shape or a statistic is missing; the caller keeps its default then.
//
// Equal ranges give 1/2 and disjoint ranges 0 or 1, where the fixed default
// gives 0.1 for every pair, so scans no longer evaluate a comparison that
// keeps half of the rows before a range predicate that keeps a sixth.
func estimateColumnComparisonSelectivity(expr *plan.Expr, funcName string, builder *QueryBuilder) (float64, bool) {
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 {
		return 0, false
	}
	left, right := fn.Args[0].GetCol(), fn.Args[1].GetCol()
	if left == nil || right == nil || left.RelPos != right.RelPos {
		return 0, false
	}
	switch funcName {
	case "<", "<=":
	case ">", ">=":
		left, right = right, left
	default:
		return 0, false
	}
	w := builder.getStatsInfoByCol(left)
	if w == nil || w.GetStats() == nil || builder.getStatsInfoByCol(right) == nil {
		return 0, false
	}
	s := w.GetStats()
	leftLo, leftHi, ok := comparableColumnRange(s.DataTypeMap, s.MinValMap, s.MaxValMap, left.Name)
	if !ok {
		return 0, false
	}
	rightLo, rightHi, ok := comparableColumnRange(s.DataTypeMap, s.MinValMap, s.MaxValMap, right.Name)
	if !ok || s.DataTypeMap[left.Name] != s.DataTypeMap[right.Name] {
		return 0, false
	}
	selectivity := uniformLessProbability(leftLo, leftHi, rightLo, rightHi)
	for _, name := range []string{left.Name, right.Name} {
		if nulls, has := s.NullCntMap[name]; has {
			selectivity *= 1 - safeRatio(float64(nulls), s.TableCnt, 0)
		}
	}
	// Keep the floor estimateIntervalSelectivity uses for an empty interval:
	// statistics may be stale, so a comparison is never treated as impossible.
	return math.Max(clampSelectivity(selectivity, 0.1), 0.00000001), true
}

// comparableColumnRange returns the [min, max] of a numeric or temporal
// column. Other types, strings among them, have min/max values that cannot be
// read as a uniform range.
func comparableColumnRange(typeMap map[string]uint64, minMap, maxMap map[string]float64, name string) (lo, hi float64, ok bool) {
	typeID, hasType := typeMap[name]
	lo, hasMin := minMap[name]
	hi, hasMax := maxMap[name]
	if !hasType || !hasMin || !hasMax || math.IsNaN(lo) || math.IsNaN(hi) || hi < lo {
		return 0, 0, false
	}
	typ := types.T(typeID)
	if !typ.IsInteger() && !typ.IsFloat() && !typ.IsDecimal() && !typ.IsDateRelate() {
		return 0, 0, false
	}
	return lo, hi, true
}

// uniformLessProbability returns P(X < Y) for independent X uniform over
// [xLo, xHi] and Y uniform over [yLo, yHi]. A zero-width range is a point.
// Ties have probability zero except between two points, where X < Y is false.
func uniformLessProbability(xLo, xHi, yLo, yHi float64) float64 {
	// above(x) = P(Y > x).
	above := func(x float64) float64 {
		switch {
		case x < yLo:
			return 1
		case x >= yHi:
			return 0
		default:
			return (yHi - x) / (yHi - yLo)
		}
	}
	if xHi == xLo {
		return above(xLo)
	}
	// Integrate above over [xLo, xHi]: 1 below yLo, linear across [yLo, yHi],
	// 0 above yHi.
	area := math.Max(0, math.Min(xHi, yLo)-xLo)
	if yHi > yLo {
		lo, hi := math.Max(xLo, yLo), math.Min(xHi, yHi)
		if lo < hi {
			area += ((yHi-lo)*(yHi-lo) - (yHi-hi)*(yHi-hi)) / (2 * (yHi - yLo))
		}
	}
	return area / (xHi - xLo)
}
