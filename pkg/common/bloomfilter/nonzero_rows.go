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

package bloomfilter

import (
	"encoding/binary"
	"math/bits"
	"slices"
)

// AppendNonZeroRows appends to rows the index of every non-zero entry of mask.
// A per-row branch on the mask mispredicts whenever the filter's verdicts look
// random, so the mask is read eight rows at a time: a word that keeps nothing
// is skipped, and any other word turns into an 8-bit set whose kept row
// offsets come from a table. All eight slots are written unconditionally and
// the output advances by the number of kept rows.
func AppendNonZeroRows(rows []int64, mask []uint8) []int64 {
	return appendNonZeroRowsFrom(rows, mask, 0)
}

// appendNonZeroRowsFrom is AppendNonZeroRows for a mask whose first entry is
// row first.
func appendNonZeroRowsFrom(rows []int64, mask []uint8, first int64) []int64 {
	base := len(rows)
	rows = slices.Grow(rows, len(mask))[:base+len(mask)]
	out := rows[base:]
	n, i := 0, 0
	for ; i+8 <= len(mask); i += 8 {
		w := binary.LittleEndian.Uint64(mask[i : i+8])
		if w == 0 {
			continue
		}
		set := nonZeroByteSet(w)
		offsets := &nonZeroRowOffsets[set]
		// n <= i, so the word's at most eight outputs fit in out[n:n+8].
		o := (*[8]int64)(out[n : n+8])
		row := first + int64(i)
		o[0] = row + int64(offsets[0])
		o[1] = row + int64(offsets[1])
		o[2] = row + int64(offsets[2])
		o[3] = row + int64(offsets[3])
		o[4] = row + int64(offsets[4])
		o[5] = row + int64(offsets[5])
		o[6] = row + int64(offsets[6])
		o[7] = row + int64(offsets[7])
		n += bits.OnesCount8(set)
	}
	for ; i < len(mask); i++ {
		out[n] = first + int64(i)
		if mask[i] != 0 {
			n++
		}
	}
	return rows[:base+n]
}

// nonZeroByteSet returns a set whose bit j is 1 when byte j of w (little
// endian) is non-zero.
func nonZeroByteSet(w uint64) uint8 {
	const low7, high = 0x7f7f7f7f7f7f7f7f, 0x8080808080808080
	// The top bit of each byte is set iff the byte is non-zero.
	t := (((w & low7) + low7) | w) & high
	// Gather the eight top bits into one byte, byte j to bit j.
	return uint8(((t >> 7) * 0x0102040810204080) >> 56)
}

// nonZeroRowOffsets[set] lists the positions of set's 1 bits in increasing
// order; the unused tail repeats the last position (any value in 0..7 works).
var nonZeroRowOffsets = func() (t [256][8]uint8) {
	for set := range t {
		k := 0
		for j := range 8 {
			if set&(1<<j) != 0 {
				t[set][k] = uint8(j)
				k++
			}
		}
	}
	return t
}()
