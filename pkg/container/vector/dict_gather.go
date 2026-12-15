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
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// GatherDict makes the empty, owned dst a DICT vector of the rows of the DICT
// src that mask selects, or of every row for a nil mask: it gathers their
// codes and copies the dictionary, and expands no value. It reports false,
// changing nothing, when src is not DICT or dst cannot take the rows this way
// (it holds rows, belongs to another pool, or has another type); the caller
// then copies as before. dst keeps its own logical type, as a copy into it
// does. Like CopyDict, it holds exactly the new rows afterwards: capacity
// left from a larger block is returned, so it cannot take the next block's
// memory budget.
func GatherDict(dst, src *Vector, mask *bitmap.Bitmap, mp *mpool.MPool) (bool, error) {
	if src.class < DICT || dst.length != 0 || dst.class == CONSTANT || dst.typ.Oid != src.typ.Oid ||
		dst.mp != mp || mp == nil || dst.class == dictRef {
		return false, nil
	}
	if mask != nil && mask.Len() > int64(src.length) &&
		mask.CountRange(uint64(src.length), uint64(mask.Len())) != 0 {
		return false, nil
	}
	count := src.length
	if mask != nil {
		count = int(mask.Count())
	}
	var err error
	if dst.data, err = exactCopyBuffer(dst.data, count, mp); err != nil {
		return false, err
	}
	if dst.area, err = exactCopyBuffer(dst.area, len(src.area), mp); err != nil {
		return false, err
	}
	copy(dst.area, src.area)
	codes := dst.data[:count]
	srcCodes := src.data[:src.length]
	dst.nsp.Clear()
	if mask == nil {
		copy(codes, srcCodes)
		copyBitmapWithinLength(&dst.nsp, &src.nsp, count)
	} else {
		hasNull := !src.nsp.IsEmpty()
		k := 0
		words := (src.length + 63) / 64
		for w := 0; w < words; w++ {
			for word := mask.Word(w); word != 0; word &= word - 1 {
				code := srcCodes[w*64+bits.TrailingZeros64(word)]
				codes[k] = code
				if hasNull && code == DictNullCode {
					dst.nsp.Add(uint64(k))
				}
				k++
			}
		}
	}
	dst.class = DICT
	dst.length = count
	dst.sorted = mask == nil && src.sorted
	return true, nil
}
