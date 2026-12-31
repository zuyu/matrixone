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

//go:build bloomreplay && goexperiment.simd

package table_scan

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	rf "github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
)

const replayRows = rf.LocalDomainBatchRows
const replayChunk = 64
const replayBlocks = 4 * replayChunk

type replayInput struct {
	keys  *vector.Vector
	dates [2]*vector.Vector
}

type replayTimes struct {
	full, selected, withResidual, withExact [replayBlocks]int64
	hits, outputs                           int
}

type replayWorker struct {
	inputs [replayBlocks]replayInput
	probe  *rf.LocalDomainProbe
	mask   [replayRows]byte
	buf    [replayRows]int64
	ref    [replayChunk][]int64
	states map[int]*objectio.ExactScanState
	times  replayTimes
	clocks [9][3]int64
}

// All worker data, including the selection mask and scratch, is private.
// The domain is immutable from the first launch through the last join.
func replayTogether(workers []*replayWorker, fn func(int, *replayWorker)) {
	var ready, done sync.WaitGroup
	ready.Add(len(workers))
	start := make(chan struct{})
	for i, w := range workers {
		done.Go(func() {
			ready.Done()
			<-start
			fn(i, w)
		})
	}
	ready.Wait()
	close(start)
	done.Wait()
}

func replayNewWorker(t *testing.T, id int, shares []int) *replayWorker {
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		if n := mp.CurrNB(); n != 0 {
			t.Errorf("worker %d leaked %d bytes", id, n)
		}
	})
	rng := rand.New(rand.NewPCG(20261231, uint64(id)))
	w := &replayWorker{states: make(map[int]*objectio.ExactScanState)}
	date := types.T_date.ToType()
	for _, share := range shares {
		n := share * replayRows / 100
		state := objectio.NewExactScanState(objectio.NewExactScanFilter([]objectio.ExactScanPredicate{
			{Column: 0, Type: date, Op: objectio.ExactScanGE, Value: 1},
			{Column: 0, Type: date, Op: objectio.ExactScanLE, Value: uint64(n)},
		}))
		if state == nil {
			t.Fatal("exact state")
		}
		t.Cleanup(state.Close)
		w.states[n] = state
	}
	for i := range w.ref {
		w.ref[i] = make([]int64, 0, replayRows)
	}
	zeros := make([]int64, replayRows)
	ds := make([]types.Date, replayRows)
	for i := range w.inputs {
		b := &w.inputs[i]
		b.keys = vector.NewVec(types.T_int64.ToType(), mp)
		t.Cleanup(func() { b.keys.Free(mp) })
		if err := vector.AppendFixedList(b.keys, zeros, nil, mp); err != nil {
			t.Fatal(err)
		}
		offset := rng.IntN(replayRows)
		for j := range ds {
			ds[j] = types.Date(1 + (j+offset)%replayRows)
		}
		for j := range b.dates {
			v := vector.NewVec(date, mp)
			t.Cleanup(func() { v.Free(mp) })
			if j == 0 {
				rng.Shuffle(len(ds), func(a, b int) { ds[a], ds[b] = ds[b], ds[a] })
			} else {
				for k := range ds {
					ds[k] = types.Date(1 + (k+offset)%replayRows)
				}
			}
			if err := vector.AppendFixedList(v, ds, nil, mp); err != nil {
				t.Fatal(err)
			}
			b.dates[j] = v
		}
	}
	return w
}

func replayFill(t *testing.T, f *bloomfilter.BlockedFilter, keys int) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	chunk := make([]int64, replayRows)
	for i := 0; i < keys; i += len(chunk) {
		for j := range chunk {
			chunk[j] = int64(i + j)
		}
		v.CleanOnlyData()
		if err := vector.AppendFixedList(v, chunk, nil, mp); err != nil {
			t.Fatal(err)
		}
		if !f.AddVector(v) {
			t.Fatal("add")
		}
	}
}

func (w *replayWorker) populate(id, members, run, hit int) {
	rng := rand.New(rand.NewPCG(uint64(id+1), uint64(1000*run+hit)))
	for _, b := range w.inputs {
		col := vector.MustFixedColNoTypeCheck[int64](b.keys)
		prev := int64(-1)
		for i := 0; i < len(col); i += run {
			key := prev
			for key == prev {
				key = int64(rng.Uint64()&((1<<52)-1)) + int64(members)
				if rng.IntN(100) < hit {
					key = rng.Int64N(int64(members))
				}
			}
			for j := range run {
				col[i+j] = key
			}
			prev = key
		}
	}
}

// Split the nested measurements at the boundaries of the actual probe work.
// The cheap scalar date check is a control for the cost of completing the
// intersection. The full reader does more work on its residual path.
func (w *replayWorker) full(b *replayInput, layout, n, i int) []int64 {
	start := time.Now()
	if w.probe.Test(context.Background(), b.keys, w.mask[:], 0, nil) != rf.LocalDomainTested {
		panic("full")
	}
	rows := appendNonZeroRows(w.buf[:0], w.mask[:])
	mid := time.Now()
	vals := vector.MustFixedColNoTypeCheck[types.Date](b.dates[layout])
	out := rows[:0]
	for _, row := range rows {
		if uint32(vals[row]-1) < uint32(n) {
			out = append(out, row)
		}
	}
	w.times.withResidual[i] = time.Since(start).Nanoseconds()
	w.times.full[i] = mid.Sub(start).Nanoseconds()
	w.times.hits += len(rows)
	w.times.outputs += len(out)
	return out
}

func (w *replayWorker) selected(b *replayInput, layout, n, i int) []int64 {
	state := w.states[n]
	start := time.Now()
	kept, count, ok := state.SelectRows([]*vector.Vector{b.dates[layout]}, replayRows)
	if !ok || count != n {
		panic("exact count")
	}
	mid := time.Now()
	rows := bitmap.AppendRows(kept, w.buf[:0])
	if !w.probe.TestSelected(b.keys, rows, w.mask[:]) {
		panic("selected")
	}
	out := rows[:0]
	for j, keep := range w.mask[:count] {
		if keep != 0 {
			out = append(out, rows[j])
		}
	}
	end := time.Now()
	w.times.selected[i] = end.Sub(mid).Nanoseconds()
	w.times.withExact[i] = end.Sub(start).Nanoseconds()
	return out
}

func replayCell(ws []*replayWorker, kb, run, hit, layout, share int) {
	n := share * replayRows / 100
	today := ws[0].probe.PreferSelected(ws[0].inputs[0].keys, n)
	for _, w := range ws {
		w.times = replayTimes{}
	}
	for group, reverse := range []bool{false, true, true, false} {
		for pass := range 2 {
			op := (*replayWorker).full
			if (pass == 1) != reverse {
				op = (*replayWorker).selected
			}
			replayTogether(ws, func(id int, w *replayWorker) {
				for j := range replayChunk {
					i := group*replayChunk + j
					b := &w.inputs[i]
					out := op(w, b, layout, n, i)
					if pass == 0 {
						w.ref[j] = append(w.ref[j][:0], out...)
					} else {
						if !slices.Equal(out, w.ref[j]) || today != w.probe.PreferSelected(b.keys, n) {
							panic(fmt.Sprintf("worker %d block %d: inconsistent rows or preference", id, i))
						}
					}
				}
			})
		}
	}
	var all [4][]int64
	hits, out := 0, 0
	for _, w := range ws {
		v := &w.times
		hits += v.hits
		out += v.outputs
		for i, a := range [][]int64{v.full[:], v.selected[:], v.withResidual[:], v.withExact[:]} {
			all[i] = append(all[i], a...)
		}
	}
	fmt.Printf("cell %d %d %d %d %d %d %d %t %d %d", len(ws), kb, run, hit, layout, share, n, today, hits, out)
	for _, a := range all {
		var sum int64
		for _, v := range a {
			sum += v
		}
		slices.Sort(a)
		fmt.Printf(" %d %d %d %.2f", a[len(a)*5/100], a[len(a)/2], a[len(a)*95/100], float64(sum)/float64(len(a)))
	}
	fmt.Println()
}

func replaySize(t *testing.T, ws []*replayWorker, kb int, shares, runs, hits []int) {
	keys := kb * 512
	f, ok := bloomfilter.NewBlockedFilter(int64(keys))
	if !ok {
		t.Fatal("bloom allocation")
	}
	defer f.Free()
	if f.Bytes() != uint64(kb)*1024 {
		t.Fatal("size", f.Bytes())
	}
	replayFill(t, f, keys)
	var domain rf.LocalDomain
	for _, w := range ws {
		w.probe = domain.NewProbe(f)
	}
	defer func() {
		for _, w := range ws {
			w.probe = nil
		}
	}()
	for _, run := range runs {
		for _, hit := range hits {
			replayTogether(ws, func(id int, w *replayWorker) {
				w.populate(id, keys, run, hit)
				// Exercise both routes before taking the first sample.
				for i := range 8 {
					b := &w.inputs[len(w.inputs)-1-i]
					w.full(b, 0, replayRows/4, i)
					w.selected(b, 0, replayRows/4, i)
				}
			})
			for layout := range 2 {
				for _, share := range shares {
					replayCell(ws, kb, run, hit, layout, share)
				}
			}
		}
	}
}

func replayClocks(ws []*replayWorker) {
	const calls = 200000
	replayTogether(ws, func(id int, w *replayWorker) {
		var sink int64
		for i := range w.clocks {
			start := time.Now()
			for j := range calls {
				sink += int64(j)
			}
			w.clocks[i][0] = time.Since(start).Nanoseconds()
			start = time.Now()
			for range calls {
				a := time.Now()
				sink += time.Since(a).Nanoseconds()
			}
			w.clocks[i][1] = time.Since(start).Nanoseconds()
			start = time.Now()
			for range calls {
				a := time.Now()
				sink += time.Now().Sub(a).Nanoseconds()
			}
			w.clocks[i][2] = time.Since(start).Nanoseconds()
		}
		runtime.KeepAlive(sink)
	})
	for id, w := range ws {
		for i, c := range w.clocks {
			fmt.Printf("clock %d %d %d %d %d %d %d\n", len(ws), id, i, calls, c[0], c[1], c[2])
		}
	}
}

func TestBloomOrderReplay(t *testing.T) {
	shares := []int{5, 10, 20, 25, 30, 33, 40, 50, 60, 75, 90}
	sizes := []int{64, 512, 1024, 2048, 8192, 32768, 65536}
	runs := []int{1, 2, 4, 16}
	hits := []int{2, 75}
	if os.Getenv("REPLAY_SMOKE") != "" {
		sizes = []int{64}
		shares = []int{25, 33}
		runs = []int{1, 16}
	}
	ws := make([]*replayWorker, runtime.GOMAXPROCS(0))
	if len(ws) > 10 {
		t.Fatal("set GOMAXPROCS to the number of workers, up to 10")
	}
	for i := range ws {
		ws[i] = replayNewWorker(t, i, shares)
	}
	runtime.GC()
	replayClocks(ws)
	for _, kb := range sizes {
		replaySize(t, ws, kb, shares, runs, hits)
	}
}
