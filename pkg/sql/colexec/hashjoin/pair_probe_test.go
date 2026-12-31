// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hashjoin

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

// The rows of a semi or anti join on two integers are the same with and without
// the retained build rows, in the same order, and all memory is given back.
func TestHashJoinPairProbe(t *testing.T) {
	typ := types.T_int64.ToType()
	const buildRows, probeRows = 60_000, 200_000
	run := func(t *testing.T, kind plan.Node_JoinType, pairs, buildNulls bool, rows int) (got []int64) {
		keys := func() []*plan.Expr { return []*plan.Expr{newExpr(0, typ), newExpr(1, typ)} }
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		tc := newTestCaseWithMPool(t, mp, []types.Type{typ, typ}, []colexec.ResultPos{{Rel: 0, Pos: 2}}, [][]*plan.Expr{keys(), keys()})
		tc.arg.JoinType, tc.arg.NonEqCond = kind, nil
		tc.arg.LeftTypes = []types.Type{typ, typ, typ}
		require.True(t, tc.arg.ProbesBuildPairs())
		tc.barg.NeedBatches, tc.barg.NeedAllocateSels, tc.barg.PairProbe = false, false, pairs
		build := batch.NewWithTypes(tc.arg.RightTypes, mp)
		probe := batch.NewWithTypes(tc.arg.LeftTypes, mp)
		var a, c, x, y, n []int64
		for i := range int64(rows) {
			a, c = append(a, i/12*5+i%12*3-9), append(c, i/12-50)
		}
		for i := range int64(probeRows) {
			group := i / 23 * 4051 % int64(rows/12+100)
			x, y, n = append(x, group*5+i%40-9), append(y, group-50), append(n, i)
		}
		for i, values := range [][]int64{a, c} {
			require.NoError(t, vector.AppendFixedList(build.Vecs[i], values, nil, mp))
		}
		for i, values := range [][]int64{x, y, n} {
			require.NoError(t, vector.AppendFixedList(probe.Vecs[i], values, nil, mp))
		}
		if buildNulls {
			for i := 7; i < rows; i += 1001 {
				build.Vecs[i&1].GetNulls().Add(uint64(i))
			}
		}
		build.SetRowCount(rows)
		probe.SetRowCount(probeRows)
		resetHashBuildChildrenWithBatch(tc.barg, build)
		resetChildrenWithBatch(tc.arg, probe)
		require.NoError(t, tc.arg.Prepare(tc.proc))
		require.NoError(t, tc.barg.Prepare(tc.proc))
		_, err := vm.Exec(tc.barg, tc.proc)
		require.NoError(t, err)
		for {
			res, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			if res.Batch == nil {
				break
			}
			if tc.arg.ctr.mp != nil {
				require.Equal(t, pairs && rows >= 1<<15, len(tc.arg.ctr.mp.GetBatches()) != 0)
			}
			got = append(got, vector.MustFixedColNoTypeCheck[int64](res.Batch.Vecs[0])...)
		}
		tc.arg.Reset(tc.proc, false, nil)
		tc.barg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		freeTestChildren(tc.arg)
		tc.barg.Free(tc.proc, false, nil)
		freeTestChildren(tc.barg)
		build.Clean(mp)
		probe.Clean(mp)
		tc.proc.GetMessageBoard().Reset()
		tc.proc.Free()
		tc.cancel()
		require.Zero(t, mp.CurrNB())
		return got
	}
	for _, kind := range []plan.Node_JoinType{plan.Node_SEMI, plan.Node_ANTI} {
		for _, buildNulls := range []bool{false, true} {
			for _, rows := range []int{600, buildRows} {
				want := run(t, kind, false, buildNulls, rows)
				require.NotEmpty(t, want)
				require.Less(t, len(want), probeRows)
				require.Equal(t, want, run(t, kind, true, buildNulls, rows))
			}
		}
	}
}

func TestProbesBuildPairsConditions(t *testing.T) {
	i64, u64, i32 := types.T_int64.ToType(), types.T_uint64.ToType(), types.T_int32.ToType()
	pair := func(first, second types.Type) []*plan.Expr {
		return []*plan.Expr{newExpr(0, first), newExpr(1, second)}
	}
	fits := func(change func(*HashJoin)) bool {
		join := &HashJoin{JoinType: plan.Node_ANTI, EqConds: [][]*plan.Expr{pair(i64, u64), pair(u64, i64)}}
		change(join)
		return join.ProbesBuildPairs()
	}
	require.True(t, fits(func(*HashJoin) {}))
	for name, change := range map[string]func(*HashJoin){
		"inner":     func(j *HashJoin) { j.JoinType = plan.Node_INNER },
		"one key":   func(j *HashJoin) { j.EqConds = [][]*plan.Expr{{newExpr(0, i64)}, {newExpr(0, i64)}} },
		"narrow":    func(j *HashJoin) { j.EqConds[1] = pair(i64, i32) },
		"residual":  func(j *HashJoin) { j.NonEqCond = newExpr(0, i64) },
		"null list": func(j *HashJoin) { j.NullAwareList = true },
		"computed":  func(j *HashJoin) { j.EqConds[1][0] = &plan.Expr{Typ: j.EqConds[1][0].Typ, Expr: &plan.Expr_F{}} },
	} {
		require.False(t, fits(change), name)
	}
}
