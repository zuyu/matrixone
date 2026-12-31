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

package hashbuild

import (
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// keepPairRows gives the map the retained build rows if the probe can use them,
// and reports whether they must stay. They stay only if they are nothing but the
// two keys, 16 bytes per row. The batches keep their charge until the join map is
// freed with them.
func (hb *HashmapBuilder) keepPairRows(conditions []*plan.Expr) bool {
	rows := hb.InputBatchRowCount
	if hb.StrHashMap == nil || hb.StrHashMap.HasNull() || hb.IsDedup || len(conditions) != 2 ||
		rows < hashtable.PairFilterMinRows || rows > hashtable.PairFilterMaxRows {
		return false
	}
	first, second := conditions[0].GetCol(), conditions[1].GetCol()
	if first == nil || second == nil {
		return false
	}
	columns := make([][2][]uint64, len(hb.Batches.Buf))
	total := 0
	for i, bat := range hb.Batches.Buf {
		if len(bat.Vecs) != 2 {
			return false
		}
		for j, position := range [2]int32{first.ColPos, second.ColPos} {
			if position < 0 || position > 1 {
				return false
			}
			vec := bat.Vecs[position]
			if oid := vec.GetType().Oid; vec.IsConst() || vec.IsDict() || vec.Length() != bat.RowCount() ||
				oid != types.T_int64 && oid != types.T_uint64 {
				return false
			}
			columns[i][j] = vector.MustFixedColNoTypeCheck[uint64](vec)
		}
		total += bat.RowCount()
	}
	if total != rows {
		return false
	}
	hb.StrHashMap.KeepPairRows(rows, func(visit func(first, second []uint64)) {
		for _, column := range columns {
			visit(column[0], column[1])
		}
	})
	return true
}
