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

import "encoding/binary"

// fillSlots is how many groups one BatchFill call accumulates locally; rows
// of further groups update the groups' states directly.
const fillSlots = 255

// fillTable holds the partial results one BatchFill call accumulates per
// group before adding them to the groups' states. An executor keeps it
// between calls because Go zeroes a local array on every call: 4 to 12 KiB,
// depending on V, for each 256-row unit. A slot is written when it is
// claimed, before it is read, so the table needs no clearing. Executors index
// it through the one table pointer; separate pointers to its arrays cost the
// fill loops registers.
type fillTable[V any] struct {
	vals [fillSlots]V
	cnts [fillSlots]int64
	grps [fillSlots]uint64
}

// fillTableOf returns *table, allocating it on first use.
func fillTableOf[V any](table **fillTable[V]) *fillTable[V] {
	if *table == nil {
		*table = new(fillTable[V])
	}
	return *table
}

// clearSlotIndex marks every entry of a fill table's slot index empty (0xFF),
// eight entries at a time.
func clearSlotIndex(index *[256]uint8) {
	for i := 0; i < len(index); i += 8 {
		binary.LittleEndian.PutUint64(index[i:i+8], ^uint64(0))
	}
}
