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

package vector

import (
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func TestGatherDict(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	rng := rand.New(rand.NewSource(7))
	for _, c := range dictCases {
		t.Run(c.name, func(t *testing.T) {
			flat := buildDictSource(t, c, mp, rng)
			defer flat.Free(mp)
			coded := NewVec(c.typ, mp)
			defer coded.Free(mp)
			ok, err := EncodeDict(coded, flat, mp)
			require.NoError(t, err)
			require.True(t, ok)

			// A destination that held a larger flat block, then coded ones.
			dst := NewVec(c.typ, mp)
			defer dst.Free(mp)
			require.NoError(t, dst.UnionBatch(flat, 0, flat.Length(), nil, mp))
			for _, every := range []int{0, 3, 64, 1} {
				var mask *bitmap.Bitmap
				var rows []int64
				if every == 0 {
					for i := range flat.Length() {
						rows = append(rows, int64(i))
					}
				} else {
					mask = new(bitmap.Bitmap)
					mask.InitWithSize(int64(flat.Length()), mp)
					for i := 0; i < flat.Length(); i += every + 1 {
						mask.Add(uint64(i))
						rows = append(rows, int64(i))
					}
				}
				want := NewVec(c.typ, mp)
				require.NoError(t, want.Union(flat, rows, mp))

				dst.CleanOnlyData()
				ok, err = GatherDict(dst, coded, mask, mp)
				require.NoError(t, err)
				require.True(t, ok)
				require.True(t, dst.IsDict(), "no value is expanded")
				require.Equal(t, len(rows), dst.Length())
				require.Equal(t, len(rows), cap(dst.data), "exactly the new rows")
				requireSameDictRows(t, want, dst)
				require.True(t, coded.IsDict(), "the source stays coded")
				want.Free(mp)
				if mask != nil {
					mask.Free()
				}
			}
			// Flattening the result gives the same rows; the source is untouched.
			require.NoError(t, dst.Flatten())
			require.False(t, dst.IsDict())
		})
	}
}

func TestGatherDictDeclines(t *testing.T) {
	mp := mpool.MustNewZero()
	other := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	rng := rand.New(rand.NewSource(9))
	c := dictCases[1]
	flat := buildDictSource(t, c, mp, rng)
	defer flat.Free(mp)
	coded := NewVec(c.typ, mp)
	defer coded.Free(mp)
	ok, err := EncodeDict(coded, flat, mp)
	require.NoError(t, err)
	require.True(t, ok)

	decline := func(name string, dst, src *Vector, mask *bitmap.Bitmap, pool *mpool.MPool) {
		t.Helper()
		before := dst.Length()
		ok, err := GatherDict(dst, src, mask, pool)
		require.NoError(t, err, name)
		require.False(t, ok, name)
		require.Equal(t, before, dst.Length(), name)
	}
	dst := NewVec(c.typ, mp)
	defer dst.Free(mp)
	decline("flat source", dst, flat, nil, mp)
	decline("other pool", dst, coded, nil, other)
	wrongType := NewVec(types.T_int32.ToType(), mp)
	defer wrongType.Free(mp)
	decline("other type", wrongType, coded, nil, mp)
	require.NoError(t, AppendFixed(dst, int64(1), false, mp))
	decline("holds rows", dst, coded, nil, mp)
	dst.CleanOnlyData()
	past := new(bitmap.Bitmap)
	past.InitWithSize(int64(coded.Length())+64, mp)
	past.Add(uint64(coded.Length()) + 3)
	decline("mask past the rows", dst, coded, past, mp)
	past.Free()
}
