// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package aggexec

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// An executor's fill table outlives a BatchFill call, so a slot claimed in one
// call must not carry what it held in an earlier one. The first call claims
// every slot; the second reuses ten of them for other groups. Row-at-a-time
// Fill, which does not use the table, is the oracle.
func TestAggBatchFillReusesFillTableAcrossCalls(t *testing.T) {
	const unit, groupCount = 256, 1000 // >256 groups avoids the dense paths
	groups := make([]uint64, 2*unit)
	for row := range unit {
		groups[row] = uint64(row%fillSlots) + 1
		groups[unit+row] = uint64(300 + row%10)
	}
	value := func(row int) int64 { return int64(row%13-6) * 1000003 }

	for _, tc := range []struct {
		name string
		id   int64
		typ  types.Type
	}{
		{"count(*)", AggIdOfCountStar, types.T_int64.ToType()},
		{"count(col)", AggIdOfCountColumn, types.T_int64.ToType()},
		{"min(bigint)", AggIdOfMin, types.T_int64.ToType()},
		{"sum(bigint)", AggIdOfSum, types.T_int64.ToType()},
		{"avg(bigint)", AggIdOfAvg, types.T_int64.ToType()},
		{"sum(decimal64)", AggIdOfSum, types.New(types.T_decimal64, 15, 2)},
		{"avg(decimal64)", AggIdOfAvg, types.New(types.T_decimal64, 15, 2)},
		{"avg(decimal128) fast", AggIdOfAvg, types.New(types.T_decimal128, 25, 4)},
		{"sum(decimal128) to decimal256", AggIdOfSum, types.New(types.T_decimal128, 31, 4)},
		{"avg(decimal128) to decimal256", AggIdOfAvg, types.New(types.T_decimal128, 31, 4)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
			input := vector.NewVec(tc.typ, mp)
			t.Cleanup(func() { input.Free(mp) })
			for row := range groups {
				v := value(row)
				var err error
				switch tc.typ.Oid {
				case types.T_int64:
					err = vector.AppendFixed(input, v, false, mp)
				case types.T_decimal64:
					err = vector.AppendFixed(input, types.Decimal64(v), false, mp)
				default:
					err = vector.AppendFixed(input, types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}, false, mp)
				}
				require.NoError(t, err)
			}
			vectors := []*vector.Vector{input}
			newExec := func() AggFuncExec {
				exec, err := MakeAgg(mp, tc.id, false, tc.typ)
				require.NoError(t, err)
				t.Cleanup(exec.Free)
				require.NoError(t, exec.GroupGrow(groupCount))
				return exec
			}

			batched := newExec()
			require.NoError(t, batched.BatchFill(0, groups[:unit], vectors))
			require.NoError(t, batched.BatchFill(unit, groups[unit:], vectors))

			if tc.id == AggIdOfCountColumn {
				// Its Fill goes through BatchFill; count the rows instead.
				counts := make([]int64, groupCount)
				for _, group := range groups {
					counts[group-1]++
				}
				want := make([]string, groupCount)
				for group, count := range counts {
					want[group] = fmt.Sprint(count)
				}
				require.Equal(t, want, flushedCounts(t, batched, mp))
				return
			}
			reference := newExec()
			for row, group := range groups {
				require.NoError(t, reference.Fill(int(group-1), row, vectors))
			}
			require.Equal(t, flushedValues(t, reference, mp), flushedValues(t, batched, mp))
		})
	}
}

// flushedValues renders each group's result, NULL included.
func flushedValues(t *testing.T, exec AggFuncExec, mp *mpool.MPool) []string {
	t.Helper()
	results, err := exec.Flush()
	require.NoError(t, err)
	var out []string
	for _, result := range results {
		for row := range result.Length() {
			if result.IsNull(uint64(row)) {
				out = append(out, "NULL")
			} else {
				out = append(out, fmt.Sprintf("%x", result.GetRawBytesAt(row)))
			}
		}
		result.Free(mp)
	}
	return out
}

func flushedCounts(t *testing.T, exec AggFuncExec, mp *mpool.MPool) []string {
	t.Helper()
	results, err := exec.Flush()
	require.NoError(t, err)
	var out []string
	for _, result := range results {
		for _, count := range vector.MustFixedColNoTypeCheck[int64](result) {
			out = append(out, fmt.Sprint(count))
		}
		result.Free(mp)
	}
	return out
}
