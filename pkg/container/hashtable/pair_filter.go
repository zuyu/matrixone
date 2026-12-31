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

package hashtable

import (
	"math/bits"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

const (
	// PairFilterMinRows is the smallest build with a pair filter. The cells of a
	// smaller table are close enough.
	PairFilterMinRows = 32 << 10
	// PairFilterMaxRows bounds a filter to about 32 MiB.
	PairFilterMaxRows = missFilterMaxKeys

	pairFilterRangeRows = 8 // rows per range when the ranges are chosen
	pairFilterWordRows  = 4 // rows per word: 16 bits per row
	pairFilterMult      = 0x9e3779b97f4a7c15
)

// PairRows calls visit with the two key columns of every batch of rows. They
// hold at least the keys of the table; more keys do no harm.
type PairRows func(visit func(first, second []uint64))

// PairFilter is a miss filter for keys of two 8-byte words. The second word
// picks a range of the filter and the first one a word in it. So probe rows that
// follow each other with the same second word stay in a few cache lines, while
// each of them needs another line of a missFilter. The length of a range follows
// from its rows: a second word with many first words does not fill it up.
type PairFilter struct {
	starts []uint32 // words[starts[i]:starts[i+1]] is range i
	words  []uint64
	shift  uint
}

func pairFilterSlot(h, length uint64) (word, mask uint64) {
	return (h >> 32) * length >> 32, 1<<(h>>32&63) | 1<<(h>>38&63)
}

// PairFilterFor returns the filter the readers of ht share. The first reader
// that asks builds it from rows, while the others go on without. It is nil when
// it is not there yet or when there is no memory for it.
func (ht *StringHashMap) PairFilterFor(count int, rows PairRows) *PairFilter {
	filter := ht.pairFilter.Load()
	if filter == nil && ht.pairFilterTried.CompareAndSwap(false, true) {
		if filter = ht.buildPairFilter(count, rows); filter != nil {
			ht.pairFilter.Store(filter)
		}
	}
	return filter
}

func (ht *StringHashMap) buildPairFilter(count int, rows PairRows) *PairFilter {
	if count < PairFilterMinRows || count > PairFilterMaxRows {
		return nil
	}
	logRanges := bits.Len(uint((count - 1) / pairFilterRangeRows))
	starts, err := makeHashTableCellSlice[uint32](1<<logRanges+1, ht.mp, ht.account, ht.descriptorSite(), ht.hugePages)
	if err != nil {
		return nil // the filter only saves time
	}
	shift := uint(64 - logRanges)
	rows(func(_, second []uint64) {
		for _, key := range second {
			starts[key*pairFilterMult>>shift]++
		}
	})
	total := uint32(0)
	for i, n := range starts {
		starts[i] = total
		total += (n + pairFilterWordRows - 1) / pairFilterWordRows
	}
	words, err := makeHashTableCellSlice[uint64](int(total), ht.mp, ht.account, ht.descriptorSite(), ht.hugePages)
	if err != nil {
		freeHashTableCellSlice(ht.mp, starts, ht.hugePages)
		return nil
	}
	rows(func(first, second []uint64) {
		for i, key := range second {
			at := key * pairFilterMult >> shift
			span := words[starts[at]:starts[at+1]]
			word, mask := pairFilterSlot(first[i]*pairFilterMult, uint64(len(span)))
			span[word] |= mask
		}
	})
	return &PairFilter{starts: starts, words: words, shift: shift}
}

// Select writes the rows whose key may be in the table and returns how many
// there are. The two columns are of one length, at most 256.
func (f *PairFilter) Select(mp *mpool.MPool, first, second []uint64, rows *[256]uint16, addrs *[256]uintptr) int {
	if len(second) == 0 {
		return 0
	}
	first = first[:len(second)]
	starts, words, shift := f.starts, f.words, f.shift&63
	runs, last := 0, ^second[0]
	for _, key := range second {
		if key != last {
			last = key
			at := min(int(starts[key*pairFilterMult>>shift]), len(words)-1)
			addrs[runs&255] = uintptr(unsafe.Pointer(&words[at]))
			runs++
		}
	}
	mp.Prefetch(addrs[:runs])

	maybe := 0
	for i := 0; i < len(second); {
		key := second[i]
		at := key * pairFilterMult >> shift
		span := words[starts[at]:starts[at+1]]
		if len(span) == 0 {
			for i++; i < len(second) && second[i] == key; i++ {
			}
			continue
		}
		base, length := unsafe.Pointer(&span[0]), uint64(len(span))
		for ; i < len(second) && second[i] == key; i++ {
			// word < length for every hash.
			word, mask := pairFilterSlot(first[i]*pairFilterMult, length)
			rows[maybe&255] = uint16(i)
			if *(*uint64)(unsafe.Add(base, word*8))&mask == mask {
				maybe++
			}
		}
	}
	return maybe
}

// freePairFilter is for the owner of the table, when no reader is left.
func (ht *StringHashMap) freePairFilter() {
	if filter := ht.pairFilter.Swap(nil); filter != nil {
		freeHashTableCellSlice(ht.mp, filter.starts, ht.hugePages)
		freeHashTableCellSlice(ht.mp, filter.words, ht.hugePages)
	}
	ht.pairFilterTried.Store(false)
}
