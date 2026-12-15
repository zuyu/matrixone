// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package readutil

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// cachedColumn returns a memory-cache entry holding vec, as a block read
// pins it.
func cachedColumn(t *testing.T, vec *vector.Vector) fileservice.IOEntry {
	payload, err := vec.MarshalBinary()
	require.NoError(t, err)
	data := append([]byte(nil), objectio.EncodeIOEntryHeader(&objectio.IOEntryHeader{Type: objectio.IOET_ColData, Version: objectio.IOET_ColumnData_V2})...)
	cached := fileservice.NewBytes(append(data, payload...))
	t.Cleanup(cached.Release)
	return fileservice.IOEntry{CachedData: cached}
}

// TestFixedPKCachedSearch: an EQ or IN lookup on a fixed-width primary key
// runs on the cached column (CachedSearch) and finds exactly the rows the
// legacy kernels find on a copy, on sorted and unsorted blocks, for short and
// long key lists, and still after the filter's cleanup frees its key vector.
func TestFixedPKCachedSearch(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for _, keys := range []int{1, 3, 9, 100, 3000} {
		for _, sortedBlock := range []bool{true, false} {
			for _, op := range []int{function.EQUAL, function.IN} {
				if op == function.EQUAL && keys != 1 {
					continue
				}
				name := fmt.Sprintf("keys=%d/sortedBlock=%t/op=%d", keys, sortedBlock, op)
				t.Run(name, func(t *testing.T) {
					testFixedPKCachedSearch(t, rng, keys, sortedBlock, op)
				})
			}
		}
	}
}

func testFixedPKCachedSearch(t *testing.T, rng *rand.Rand, keys int, sortedBlock bool, op int) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	const rows = 8192
	values := make([]int64, rows)
	for i := range values {
		values[i] = 1<<40 + int64(i)*3 // LDBC-style ids with gaps
	}
	if !sortedBlock {
		rng.Shuffle(len(values), func(i, j int) { values[i], values[j] = values[j], values[i] })
	}
	block := vector.NewVec(types.T_int64.ToType(), mp)
	t.Cleanup(func() { block.Free(mp) })
	for _, v := range values {
		require.NoError(t, vector.AppendFixed(block, v, false, mp))
	}
	entry := cachedColumn(t, block)

	// Half the keys hit, half fall in the gaps.
	needles := make([]int64, keys)
	for i := range needles {
		needles[i] = 1<<40 + int64(rng.IntN(rows))*3 + int64(i%2)
	}
	slices.Sort(needles)
	base := BasePKFilter{Valid: true, Op: op, Oid: types.T_int64}
	keyVec := vector.NewVec(types.T_int64.ToType(), mp)
	if op == function.EQUAL {
		base.LB = types.EncodeInt64(&needles[0])
	} else {
		for _, v := range needles {
			require.NoError(t, vector.AppendFixed(keyVec, v, false, mp))
		}
		keyVec.SetSorted(true)
		base.Vec = keyVec
	}
	filter, err := ConstructBlockPKFilter(false, base, nil)
	require.NoError(t, err)
	require.NotNil(t, filter.CachedSearch, "a fixed-width key searches the cached column")

	legacy := filter.DecideSearchFunc(sortedBlock)
	require.NotNil(t, legacy)
	want := readSearchRows(legacy, []*vector.Vector{block})
	got, err := cachedSearchRows(entry, filter.CachedSearch, sortedBlock)
	require.NoError(t, err)
	require.Equal(t, want, got)
	var brute []int64
	for row, v := range values {
		if _, found := slices.BinarySearch(needles, v); found {
			brute = append(brute, int64(row))
		}
	}
	require.Equal(t, brute, got)

	if filter.Cleanup != nil {
		filter.Cleanup()
	}
	// Overwrite the list before freeing it: a descriptor still reading it
	// would now find other rows.
	clear(vector.MustFixedColNoTypeCheck[int64](keyVec))
	keyVec.Free(mp)
	got, err = cachedSearchRows(entry, filter.CachedSearch, sortedBlock)
	require.NoError(t, err)
	require.Equal(t, brute, got, "the descriptor owns its keys")
}

// TestFixedPKCachedSearchRefusals: types and lists the kernel search does not
// take keep the legacy path.
func TestFixedPKCachedSearchRefusals(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	f := 1.5
	floatEQ, err := ConstructBlockPKFilter(false, BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_float64, LB: types.EncodeFloat64(&f)}, nil)
	require.NoError(t, err)
	require.Nil(t, floatEQ.CachedSearch, "floats have no total order")

	withNull := vector.NewVec(types.T_int64.ToType(), mp)
	t.Cleanup(func() { withNull.Free(mp) })
	require.NoError(t, vector.AppendFixed(withNull, int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(withNull, int64(0), true, mp))
	nullIN, err := ConstructBlockPKFilter(false, BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_int64, Vec: withNull}, nil)
	require.NoError(t, err)
	require.Nil(t, nullIN.CachedSearch)

	one := int64(1)
	fake, err := ConstructBlockPKFilter(true, BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_int64, LB: types.EncodeInt64(&one)}, nil)
	require.NoError(t, err)
	require.Nil(t, fake.CachedSearch, "a fake primary key is not physically sorted")
}
