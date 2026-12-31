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
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

const (
	// pairWindow is how many lookups decide about the next ones.
	pairWindow = 4096
	// pairMaxWait bounds the windows between two looks at rows without runs.
	pairMaxWait = 64
	// pairMinRun is the average number of neighbouring rows with the same second
	// key from which the pair filter is used.
	pairMinRun = 4
	// pairMinRows is the smallest lookup that decides.
	pairMinRows = 64
)

// pairLookups decides for one iterator whether its lookups use the pair filter:
// while most of them find nothing and neighbours share their second key.
type pairLookups struct {
	next    int // lookups until the next decision
	wait    int // windows to wait after the next refusal
	misses  int // since the iterator started
	maybe   int // rows of this window the filter let through
	active  *hashtable.PairFilter
	scratch *pairScratch
}

// pairScratch has the fixed size of one Find.
type pairScratch struct {
	rows   [UnitLimit]uint16
	addrs  [UnitLimit]uintptr
	values [UnitLimit]uint64
}

func (l *pairLookups) restart() {
	*l = pairLookups{scratch: l.scratch}
}

// filterFor returns the filter for the next lookups, of which second holds the
// second keys, or nil for an ordinary lookup.
func (l *pairLookups) filterFor(itr *strHashmapIterator, second []uint64) *hashtable.PairFilter {
	if l.next > 0 {
		l.next -= len(second)
		return l.active
	}
	return l.decide(itr, second)
}

func (l *pairLookups) decide(itr *strHashmapIterator, second []uint64) *hashtable.PairFilter {
	if len(second) < pairMinRows {
		return l.active // the end of a batch says little about the next ones
	}
	missing := itr.lookups.Missing()
	if l.active != nil {
		missing = 2*l.maybe < pairWindow
		l.maybe = 0
	}
	if !missing {
		l.active = nil
		l.next = pairWindow - len(second)
		return nil
	}
	l.misses += pairWindow
	runs := 1
	for i := 1; i < len(second); i++ {
		if second[i] != second[i-1] {
			runs++
		}
	}
	if runs*pairMinRun > len(second) {
		l.active = nil
		l.wait = min(max(1, 2*l.wait), pairMaxWait)
		l.next = l.wait*pairWindow - len(second)
		return nil
	}
	l.wait = 0
	l.next = pairWindow - len(second)
	// Building takes about as long as this many misses.
	if l.active == nil && 4*l.misses >= itr.mp.pairRowCount {
		l.active = itr.mp.hashMap.PairFilterFor(itr.mp.pairRowCount, itr.mp.pairRows)
		if l.active != nil && l.scratch == nil {
			l.scratch = new(pairScratch)
		}
	}
	return l.active
}

// findPairs looks up only the pairs the filter lets through.
func (itr *strHashmapIterator) findPairs(filter *hashtable.PairFilter, first, second []uint64) {
	scratch := itr.pairs.scratch
	copy(itr.zValues, OneInt64s)
	clear(itr.values)
	maybe := filter.Select(itr.mp.mp, first, second, &scratch.rows, &scratch.addrs)
	itr.pairs.maybe += maybe
	if maybe == 0 {
		return
	}
	itr.keyBuffer = itr.keyBuffer[:16*maybe]
	pairs := types.DecodeSlice[[2]uint64](itr.keyBuffer)
	rows := scratch.rows[:maybe]
	for i, row := range rows {
		pairs[i] = [2]uint64{first[row], second[row]}
		itr.keys[i] = types.EncodeSlice(pairs[i : i+1])
	}
	values := scratch.values[:maybe]
	itr.mp.hashMap.FindStringBatch(itr.strHashStates, itr.keys[:maybe], values)
	for i, row := range rows {
		itr.values[row] = values[i]
	}
}

// KeepPairRows lets the probes of a map with two 8-byte keys build a filter from
// its build rows. The rows must stay unchanged until the map is freed. They are
// all rows of the build: those with a NULL key or a repeated key do no harm.
func (m *StrHashMap) KeepPairRows(count int, rows hashtable.PairRows) {
	m.pairRowCount, m.pairRows = count, rows
}
