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
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// sum64Arg is an argument whose SUM is a 64-bit value of its kind: INT8,
// INT16 and YEAR sum in an int64, UINT8, UINT16 and UINT32 in a uint64, and
// FLOAT32 and FLOAT64 in a float64.
type sum64Arg interface {
	int8 | int16 | types.MoYear | uint8 | uint16 | uint32 | float32 | float64
}

type sum64Value interface {
	int64 | uint64 | float64
}

// sum64Exec is the SUM of a group operator over a sum64Arg. Its state is the
// sum of each group and nothing else: SUM needs no count. A group that has
// seen no value is NULL in the state, which is also its result.
//
// An integer sum that leaves its type is an error, as it is for the
// executor makeAgg builds; a float sum reaches an infinity instead. The
// loops below sum the rows of a group that follow each other in a register
// and check only adds to the state: a batch has fewer than 2^31 rows of at
// most 32 bits, which no 64-bit register sum leaves.
//
// UINT64 values may, so BIT, whose SUM is a uint64, stays with the executor
// makeAgg builds, as do sliding windows and DISTINCT.
type sum64Exec[A sum64Arg, T sum64Value] struct {
	aggExec
}

func (*sum64Exec[A, T]) sourcePreservingMerge() {}

// groupSum64 reports whether the group operator's SUM over param runs on
// sum64Exec.
func groupSum64(aggID int64, isDistinct bool, param []types.Type) bool {
	if aggID != AggIdOfSum || isDistinct || len(param) != 1 {
		return false
	}
	// typeswitch:partial the arguments of sum64Arg
	switch param[0].Oid {
	case types.T_int8, types.T_int16, types.T_year,
		types.T_uint8, types.T_uint16, types.T_uint32,
		types.T_float32, types.T_float64:
		return true
	}
	return false
}

// newGroupSum64Exec returns the sum64Exec for param, which groupSum64
// accepts.
func newGroupSum64Exec(mp *mpool.MPool, aggID int64, param types.Type) AggFuncExec {
	// typeswitch:partial the arguments of sum64Arg
	switch param.Oid {
	case types.T_int8:
		return newSum64Exec[int8, int64](mp, aggID, param)
	case types.T_int16:
		return newSum64Exec[int16, int64](mp, aggID, param)
	case types.T_year:
		return newSum64Exec[types.MoYear, int64](mp, aggID, param)
	case types.T_uint8:
		return newSum64Exec[uint8, uint64](mp, aggID, param)
	case types.T_uint16:
		return newSum64Exec[uint16, uint64](mp, aggID, param)
	case types.T_uint32:
		return newSum64Exec[uint32, uint64](mp, aggID, param)
	case types.T_float32:
		return newSum64Exec[float32, float64](mp, aggID, param)
	}
	return newSum64Exec[float64, float64](mp, aggID, param)
}

func newSum64Exec[A sum64Arg, T sum64Value](mp *mpool.MPool, aggID int64, param types.Type) *sum64Exec[A, T] {
	var exec sum64Exec[A, T]
	exec.mp = mp
	sumType := SumReturnType([]types.Type{param})
	exec.aggInfo = aggInfo{
		aggId:      aggID,
		argTypes:   []types.Type{param},
		retType:    sumType,
		stateTypes: []types.Type{sumType},
		emptyNull:  true,
	}
	return &exec
}

// addSum returns sum + v, and whether that leaves T. An integer sum leaves it
// when it moves against v: lower for a positive v, higher for a negative one,
// as a uint64 can only by a carry. A float sum never does: it reaches an
// infinity.
func addSum[T sum64Value](sum, v T) (T, bool) {
	s := sum + v
	if T(1)/2 != 0 {
		return s, false
	}
	return s, (s < sum) != (v < 0)
}

func sumOutOfRange[T sum64Value](sum, v T) error {
	name := "int64"
	if T(0)-1 > 0 {
		name = "uint64"
	}
	return moerr.NewOutOfRangeNoCtxf(name, "(%v + %v)", sum, v)
}

// add adds v to the sum of the zero-based group, which then has a value.
func (exec *sum64Exec[A, T]) add(group uint64, v T) error {
	state := exec.state[group>>aggBatchSizeShift].vecs[0]
	row := group & aggBatchSizeMask
	sums := chunkArr[T](state)
	s, out := addSum(sums[row], v)
	if out {
		return sumOutOfRange(sums[row], v)
	}
	sums[row] = s
	if state.IsNull(row) {
		state.UnsetNull(row)
	}
	return nil
}

func (exec *sum64Exec[A, T]) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if groupIndex < 0 || vec.IsNull(uint64(row)) {
		return nil
	}
	return exec.add(uint64(groupIndex), T(vector.GetFixedAtNoTypeCheck[A](vec, row)))
}

func (exec *sum64Exec[A, T]) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	return exec.bulkFillRange(groupIndex, 0, vectors[0].Length(), vectors)
}

// bulkFillRange adds the n rows of vectors[0] from offset to the zero-based
// group.
func (exec *sum64Exec[A, T]) bulkFillRange(groupIndex, offset, n int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if n == 0 || vec.IsConstNull() {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[A](vec)
	var sum T
	switch {
	case vec.IsConst():
		v := T(vals[0])
		for range n {
			sum += v
		}
	case !vec.HasNull():
		for _, v := range vals[offset : offset+n] {
			sum += T(v)
		}
	default:
		nulls := vec.GetNulls().GetBitmap()
		values := 0
		for i, v := range vals[offset : offset+n] {
			if !nulls.Contains(uint64(offset + i)) {
				sum += T(v)
				values++
			}
		}
		if values == 0 {
			return nil
		}
	}
	return exec.add(uint64(groupIndex), sum)
}

func (exec *sum64Exec[A, T]) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	if len(groups) == 0 || vec.IsConstNull() {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[A](vec)
	nulls := vec.GetNulls().GetBitmap()
	if len(exec.state) > 1 {
		return exec.sumChunks(offset, groups, vals, nulls)
	}
	state := exec.state[0].vecs[0]
	sums := chunkArr[T](state)
	var err error
	if vec.IsConst() || vec.HasNull() {
		err = sum64Each(sums, offset, groups, vals, nulls)
	} else {
		err = sum64Runs(sums, groups, vals[offset:offset+len(groups)])
	}
	if err != nil {
		return err
	}
	// As in sum128Exec: the groups of this batch that got a value are marked
	// while some group still has none.
	empty := state.GetNulls().GetBitmap()
	if live := uint64(exec.state[0].length); live > 64*uint64(len(groups)) || empty.CountRange(0, live) > 0 {
		for i, group := range groups {
			if group != GroupNotMatched && !nulls.Contains(uint64(offset+i)) && empty.Contains(group-1) {
				empty.Remove(group - 1)
			}
		}
	}
	return nil
}

// addTo adds v to sums[group-1] and reports whether that sum left T. The
// sum is then wrong and the query fails with outOfRange.
func addTo[T sum64Value](sums []T, group uint64, v T) bool {
	s, out := addSum(sums[group-1], v)
	sums[group-1] = s
	return out
}

// outOfRange is the error of an add of v to sums[group-1] that left T, from
// the sum it left: an integer add wraps, so it can be taken back.
func outOfRange[T sum64Value](sums []T, group uint64, v T) error {
	return sumOutOfRange(sums[group-1]-v, v)
}

// sum64Runs is sumRuns of sum128Exec for sum64Exec.
func sum64Runs[A sum64Arg, T sum64Value](sums []T, groups []uint64, vals []A) error {
	var runGroup uint64
	var run T
	i := 0
	for ; i+4 <= len(groups); i += 4 {
		a, b, c, d := groups[i], groups[i+1], groups[i+2], groups[i+3]
		if (a^b)|(a^c)|(a^d) == 0 {
			if a != runGroup {
				if runGroup != GroupNotMatched && addTo(sums, runGroup, run) {
					return outOfRange(sums, runGroup, run)
				}
				runGroup, run = a, 0
			}
			run += T(vals[i]) + T(vals[i+1]) + T(vals[i+2]) + T(vals[i+3])
			continue
		}
		if a != GroupNotMatched && addTo(sums, a, T(vals[i])) {
			return outOfRange(sums, a, T(vals[i]))
		}
		if b != GroupNotMatched && addTo(sums, b, T(vals[i+1])) {
			return outOfRange(sums, b, T(vals[i+1]))
		}
		if c != GroupNotMatched && addTo(sums, c, T(vals[i+2])) {
			return outOfRange(sums, c, T(vals[i+2]))
		}
		if d != GroupNotMatched && addTo(sums, d, T(vals[i+3])) {
			return outOfRange(sums, d, T(vals[i+3]))
		}
	}
	if runGroup != GroupNotMatched && addTo(sums, runGroup, run) {
		return outOfRange(sums, runGroup, run)
	}
	for ; i < len(groups); i++ {
		if group := groups[i]; group != GroupNotMatched && addTo(sums, group, T(vals[i])) {
			return outOfRange(sums, group, T(vals[i]))
		}
	}
	return nil
}

// sum64Each is sumEach of sum128Exec for sum64Exec.
func sum64Each[A sum64Arg, T sum64Value](sums []T, offset int, groups []uint64, vals []A, nulls *bitmap.Bitmap) error {
	constMask := -min(1, len(vals)-1)
	var runGroup uint64
	var run T
	for start := 0; start < len(groups); {
		row := offset + start
		bit := row & 63
		word := nulls.Word(row>>6) >> uint(bit)
		end := min(len(groups), start+64-bit)
		if word == 0 && constMask != 0 {
			if err := sum64Runs(sums, groups[start:end], vals[row:offset+end]); err != nil {
				return err
			}
			start = end
			continue
		}
		for i, group := range groups[start:end] {
			if group == GroupNotMatched || word>>uint(i)&1 != 0 {
				continue
			}
			v := T(vals[(row+i)&constMask])
			if group == runGroup {
				run += v
				continue
			}
			if runGroup != GroupNotMatched && addTo(sums, runGroup, run) {
				return outOfRange(sums, runGroup, run)
			}
			runGroup, run = group, v
		}
		start = end
	}
	if runGroup != GroupNotMatched && addTo(sums, runGroup, run) {
		return outOfRange(sums, runGroup, run)
	}
	return nil
}

// sumChunks is sum64Each for a state of several chunks.
func (exec *sum64Exec[A, T]) sumChunks(offset int, groups []uint64, vals []A, nulls *bitmap.Bitmap) error {
	constMask := -min(1, len(vals)-1)
	var runGroup uint64
	var run T
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || nulls.Contains(uint64(row)) {
			continue
		}
		v := T(vals[row&constMask])
		if group == runGroup {
			run += v
			continue
		}
		if runGroup != GroupNotMatched {
			if err := exec.add(runGroup-1, run); err != nil {
				return err
			}
		}
		runGroup, run = group, v
	}
	if runGroup != GroupNotMatched {
		return exec.add(runGroup-1, run)
	}
	return nil
}

func (exec *sum64Exec[A, T]) Merge(next AggFuncExec, groupIdx1, groupIdx2 int) error {
	return exec.BatchMerge(next, groupIdx2, []uint64{uint64(groupIdx1 + 1)})
}

func (exec *sum64Exec[A, T]) BatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	other := next.(*sum64Exec[A, T])
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		from := uint64(offset + i)
		state := other.state[from>>aggBatchSizeShift].vecs[0]
		if state.IsNull(from & aggBatchSizeMask) {
			continue
		}
		if err := exec.add(group-1, chunkRows[T](state)[from&aggBatchSizeMask]); err != nil {
			return err
		}
	}
	return nil
}

func (exec *sum64Exec[A, T]) SetExtraInformation(any, int) error {
	return nil
}

func (exec *sum64Exec[A, T]) Flush() ([]*vector.Vector, error) {
	vecs := make([]*vector.Vector, len(exec.state))
	for i := range vecs {
		vecs[i] = resultRows(exec.state[i].vecs[0])
		exec.state[i].vecs[0] = nil
		exec.state[i].length = 0
		exec.state[i].capacity = 0
	}
	return vecs, nil
}
