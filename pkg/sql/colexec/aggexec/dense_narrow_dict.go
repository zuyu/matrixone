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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// dictDecimal64 returns the codes of rows offset to offset+n of a
// dictionary-coded DECIMAL64 vector without NULLs, and its dictionary, so a
// sum reads each row's value through its code instead of expanding the
// column. ok is false for any other vector.
func dictDecimal64(vec *vector.Vector, offset, n int) (codes []uint8, entries []types.Decimal64, ok bool) {
	if !vec.IsDict() || vec.GetType().Oid != types.T_decimal64 || vec.HasNull() {
		return nil, nil, false
	}
	var view vector.Vector
	vec.DictEntries(&view)
	return vec.DictCodes()[offset : offset+n], vector.MustFixedColNoTypeCheck[types.Decimal64](&view), true
}

// fillDecimal64Dict is fillDecimal64 for a dictionary-coded column: row i's
// value is entries[codes[i]].
func (d *narrowDense) fillDecimal64Dict(groups []uint64, codes []uint8, entries []types.Decimal64, counts *[RowCountSlots]int64) bool {
	if !d.sumDecimal64Dict(groups, codes, entries) {
		return false
	}
	if counts != nil {
		copy(d.cnt[0][:], counts[:])
		return true
	}
	for _, grp := range groups {
		d.cnt[0][grp&narrowDenseMask]++
	}
	return true
}

// sumDecimal64Dict is sumDecimal64 reading each value through its code.
func (d *narrowDense) sumDecimal64Dict(groups []uint64, codes []uint8, entries []types.Decimal64) bool {
	var ovf int64
	codes = codes[:len(groups)]
	m := len(groups) &^ 3
	for i := 0; i < m; i += 4 {
		g := groups[i : i+4 : i+4]
		c := codes[i : i+4 : i+4]
		g0, g1, g2, g3 := g[0]&narrowDenseMask, g[1]&narrowDenseMask, g[2]&narrowDenseMask, g[3]&narrowDenseMask
		v0, v1, v2, v3 := int64(entries[c[0]]), int64(entries[c[1]]), int64(entries[c[2]]), int64(entries[c[3]])
		s0, s1, s2, s3 := d.sum[0][g0], d.sum[1][g1], d.sum[2][g2], d.sum[3][g3]
		t0, t1, t2, t3 := s0+v0, s1+v1, s2+v2, s3+v3
		ovf |= (s0 ^ t0) & (v0 ^ t0)
		ovf |= (s1 ^ t1) & (v1 ^ t1)
		ovf |= (s2 ^ t2) & (v2 ^ t2)
		ovf |= (s3 ^ t3) & (v3 ^ t3)
		d.sum[0][g0], d.sum[1][g1], d.sum[2][g2], d.sum[3][g3] = t0, t1, t2, t3
	}
	for i := m; i < len(groups); i++ {
		g := groups[i] & narrowDenseMask
		v := int64(entries[codes[i]])
		s := d.sum[0][g]
		t := s + v
		ovf |= (s ^ t) & (v ^ t)
		d.sum[0][g] = t
	}
	return ovf >= 0
}
