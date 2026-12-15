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
	"bytes"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestNarrowDenseDictMatchesFlat: a decimal SUM or AVG over a
// dictionary-coded column, as a scan of TPC-H Q1's l_quantity hands it over,
// leaves the state the same column in plain form does, on both executors and
// with or without the caller's row counts, and never expands the column.
func TestNarrowDenseDictMatchesFlat(t *testing.T) {
	param := types.New(types.T_decimal64, 15, 2)
	for _, groupCount := range []int{1, 4, 16} {
		for _, isSum := range []bool{true, false} {
			for _, fast := range []bool{true, false} {
				for _, counted := range []bool{false, true} {
					name := fmt.Sprintf("groups=%d/sum=%t/fast=%t/counted=%t", groupCount, isSum, fast, counted)
					t.Run(name, func(t *testing.T) {
						testNarrowDenseDict(t, param, groupCount, isSum, fast, counted)
					})
				}
			}
		}
	}
}

func testNarrowDenseDict(t *testing.T, param types.Type, groupCount int, isSum, fast, counted bool) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	const offset, rows = 3, 4000
	flat := vector.NewVec(param, mp)
	for row := 0; row < offset+rows; row++ {
		require.NoError(t, vector.AppendFixed(flat, types.Decimal64(100*(1+row*7%50)), false, mp))
	}
	t.Cleanup(func() { flat.Free(mp) })
	coded := vector.NewVec(param, mp)
	ok, err := vector.EncodeDict(coded, flat, mp)
	require.NoError(t, err)
	require.True(t, ok)
	t.Cleanup(func() { coded.Free(mp) })

	groups := make([]uint64, rows)
	for i := range groups {
		groups[i] = uint64((i*31)%groupCount + 1)
	}
	var counts [RowCountSlots]int64
	require.True(t, CountGroupRows(&counts, groups))
	id := AggIdOfAvg
	if isSum {
		id = AggIdOfSum
	}
	fill := func(vec *vector.Vector) []byte {
		exec := makeSumAvgExec(mp, isSum, id, false, param)
		t.Cleanup(exec.Free)
		require.NoError(t, exec.GroupGrow(groupCount))
		g := exec.(*groupAggExec)
		ae := &g.aggExec
		var taken bool
		var err error
		var c *[RowCountSlots]int64
		if counted {
			c = &counts
		}
		if fast {
			taken, err = (&sumDecimal64FastExec{aggExec: ae, isSum: isSum}).batchFillNarrowCounted(offset, groups, vec, c)
		} else {
			taken, err = (&sumAvgDecExec[types.Decimal64, types.Decimal256]{aggExec: ae, isSum: isSum}).batchFillNarrowCounted(offset, groups, vec, c)
		}
		require.NoError(t, err)
		require.True(t, taken)
		var out bytes.Buffer
		require.NoError(t, exec.SaveIntermediateResultOfChunk(0, &out))
		return out.Bytes()
	}
	require.Equal(t, fill(flat), fill(coded))
	require.True(t, coded.IsDict(), "the argument stays coded")
}
