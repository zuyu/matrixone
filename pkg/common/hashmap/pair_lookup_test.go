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

package hashmap

import (
	"fmt"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

type pairKeys struct{ first, second []uint64 }

func (k *pairKeys) add(first, second uint64) {
	k.first, k.second = append(k.first, first), append(k.second, second)
}

func (k pairKeys) vectors(t testing.TB, mp *mpool.MPool, firstType, secondType types.T) []*vector.Vector {
	vecs := []*vector.Vector{vector.NewVec(firstType.ToType(), mp), vector.NewVec(secondType.ToType(), mp)}
	for i, keys := range [][]uint64{k.first, k.second} {
		if vecs[i].GetType().Oid == types.T_int64 {
			require.NoError(t, vector.AppendFixedList(vecs[i], types.DecodeSlice[int64](types.EncodeSlice(keys)), nil, mp))
		} else {
			require.NoError(t, vector.AppendFixedList(vecs[i], keys, nil, mp))
		}
	}
	return vecs
}

func newPairMap(t testing.TB, mp *mpool.MPool, build pairKeys, keep bool) *StrHashMap {
	m, err := NewStrHashMap(false, mp)
	require.NoError(t, err)
	vecs := build.vectors(t, mp, types.T_int64, types.T_int64)
	defer func() {
		for _, vec := range vecs {
			vec.Free(mp)
		}
	}()
	it := m.NewIterator()
	for i := 0; i < len(build.first); i += UnitLimit {
		_, _, err = it.Insert(i, min(UnitLimit, len(build.first)-i), vecs)
		require.NoError(t, err)
	}
	if keep {
		half := len(build.first) / 3
		m.KeepPairRows(len(build.first), func(visit func(first, second []uint64)) {
			visit(build.first[:half], build.second[:half])
			visit(build.first[half:], build.second[half:])
		})
	}
	return m
}

func pairBuild(groups int, spread func(uint64) uint64) pairKeys {
	var build pairKeys
	for c := range uint64(groups) {
		for a := range c%13 + 3 {
			build.add(spread(c*31+a*7), spread(c))
		}
		if c%5 == 0 { // a repeated key
			build.add(spread(c*31), spread(c))
		}
	}
	return build
}

func pairProbe(groups, rows, run int, hits uint64, spread func(uint64) uint64) pairKeys {
	var probe pairKeys
	for i := range uint64(rows) {
		c := i / uint64(run) * 4051 % uint64(groups+groups/8)
		a := c*31 + i%5*7 + 1
		if i%100 < hits {
			a = c*31 + i%3*7
		}
		probe.add(spread(a), spread(c))
	}
	return probe
}

func activePairFilter(it Iterator) *hashtable.PairFilter {
	if pairs := it.(*int64PairIterator).pairs; pairs != nil {
		return pairs.active
	}
	return nil
}

func TestPairLookupsFindWhatTheTableHas(t *testing.T) {
	const groups = 12_000
	plain := func(v uint64) uint64 { return v }
	for name, spread := range map[string]func(uint64) uint64{
		"small": plain,
		"signs": func(v uint64) uint64 { return ^v },
		"high":  func(v uint64) uint64 { return v << 40 },
		"mixed": func(v uint64) uint64 { return v * 0x9e3779b97f4a7c15 },
	} {
		for _, run := range []int{1, 3, 5, 20, 300} {
			for _, hits := range []uint64{0, 4, 60, 100} {
				t.Run(fmt.Sprintf("%s/run %d/hits %d", name, run, hits), func(t *testing.T) {
					mp := mpool.MustNewZero()
					defer mpool.DeleteMPool(mp)
					build := pairBuild(groups, spread)
					want, m := map[[2]uint64]bool{}, newPairMap(t, mp, build, true)
					for i := range build.first {
						want[[2]uint64{build.first[i], build.second[i]}] = true
					}
					// Few hits, many hits, few hits: the filter goes off and on again.
					probe := pairProbe(groups, 60_001, run, hits, spread)
					for _, part := range []pairKeys{
						pairProbe(groups, 30_001, 20, 100, spread), pairProbe(groups, 60_007, run, hits, spread),
					} {
						probe.first = append(probe.first, part.first...)
						probe.second = append(probe.second, part.second...)
					}
					vecs := probe.vectors(t, mp, types.T_int64, types.T_uint64)
					it := WithInt64PairLookup(m.NewIterator(), vecs)
					used := false
					for i := 0; i < len(probe.first); i += UnitLimit {
						n := min(UnitLimit, len(probe.first)-i)
						values, zvalues, err := it.Find(i, n, vecs)
						require.NoError(t, err)
						require.Len(t, values, n)
						used = used || activePairFilter(it) != nil
						for j := range values {
							if want[[2]uint64{probe.first[i+j], probe.second[i+j]}] != (values[j] != 0) || zvalues[j] != 1 {
								t.Fatalf("row %d: value %d, zvalue %d", i+j, values[j], zvalues[j])
							}
						}
					}
					if hits != 60 { // about half of the rows are found
						require.Equal(t, run >= 5 && hits < 50, used)
					}
					for _, vec := range vecs {
						vec.Free(mp)
					}
					m.Free()
					require.Zero(t, mp.CurrNB())
				})
			}
		}
	}
}

func TestPairLookupsNeedLargeFlatInput(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	plain := func(v uint64) uint64 { return v }
	small := newPairMap(t, mp, pairBuild(1000, plain), true)
	defer small.Free()
	probe := pairProbe(1000, 40_000, 20, 1, plain)
	vecs := probe.vectors(t, mp, types.T_int64, types.T_int64)
	it := WithInt64PairLookup(small.NewIterator(), vecs)
	for i := 0; i+UnitLimit <= len(probe.first); i += UnitLimit {
		_, _, err := it.Find(i, UnitLimit, vecs)
		require.NoError(t, err)
	}
	require.Nil(t, activePairFilter(it))

	// A NULL in a later batch takes the ordinary path for that batch.
	large := newPairMap(t, mp, pairBuild(12_000, plain), true)
	defer large.Free()
	it = WithInt64PairLookup(large.NewIterator(), vecs)
	for i := 0; i+UnitLimit <= len(probe.first); i += UnitLimit {
		_, _, err := it.Find(i, UnitLimit, vecs)
		require.NoError(t, err)
	}
	require.NotNil(t, activePairFilter(it))
	vecs[1].GetNulls().Add(3)
	_, zvalues, err := it.Find(0, UnitLimit, vecs)
	require.NoError(t, err)
	require.Zero(t, zvalues[3])
	require.Equal(t, int64(1), zvalues[4])
	for _, vec := range vecs {
		vec.Free(mp)
	}
}

// Readers of one map share the filter, and one of them builds it.
func TestPairLookupsShareOneFilter(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	plain := func(v uint64) uint64 { return v }
	m, plainMap := newPairMap(t, mp, pairBuild(12_000, plain), true), newPairMap(t, mp, pairBuild(12_000, plain), false)
	defer m.Free()
	defer plainMap.Free()
	probe := pairProbe(12_000, 200_000, 20, 4, plain)
	vecs := probe.vectors(t, mp, types.T_int64, types.T_int64)
	var wg sync.WaitGroup
	filters := make([]*hashtable.PairFilter, 8)
	for w := range filters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			it := WithInt64PairLookup(m.NewIterator(), vecs)
			other := plainMap.NewIterator()
			for i := 0; i < len(probe.first); i += UnitLimit {
				n := min(UnitLimit, len(probe.first)-i)
				got, _, err := it.Find(i, n, vecs)
				if err != nil {
					t.Error(err)
					return
				}
				want, _, err := other.Find(i, n, vecs)
				if err != nil {
					t.Error(err)
					return
				}
				for j := range want {
					if got[j] != want[j] {
						t.Errorf("row %d: %d, want %d", i+j, got[j], want[j])
						return
					}
				}
			}
			filters[w] = activePairFilter(it)
		}()
	}
	wg.Wait()
	for _, filter := range filters {
		require.NotNil(t, filter)
		require.Same(t, filters[0], filter)
	}
	for _, vec := range vecs {
		vec.Free(mp)
	}
}
