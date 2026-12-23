// Benchmark only (tpch-next-batch-3, proposal B): the scan's exact predicate passes. No product code is changed.
// Run: ./zz_tpch_batch_3.sh, or ZZ_EXACT=1 [ZZ_ROWS=16777216 ZZ_ROUNDS=7 ZZ_THREADS=1] go test -run TestZZExactPasses -v ./pkg/objectio/

//go:build arm64 && go1.27 && goexperiment.simd

package objectio

import (
	"fmt"
	"math/bits"
	"math/rand"
	"os"
	"simd/archsimd"
	"slices"
	"sort"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
)

// zzRange keeps lo <= v < hi in one pass: one unsigned comparison per row.
func zzRange(values []int32, lo, hi int32, words []uint64) {
	span := uint32(hi - lo)
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(!(uint32(values[base+i]-lo) < span)) << uint(i)
			}
			words[w] = word
			continue
		}
		var m uint64
		if base+64 <= len(values) {
			for i, v := range (*[64]int32)(values[base : base+64]) {
				m |= b2u(uint32(v-lo) < span) << (uint(i) & 63)
			}
		} else {
			for i, v := range values[base:] {
				m |= b2u(uint32(v-lo) < span) << (uint(i) & 63)
			}
		}
		words[w] = word & m
	}
}

// zzRangeNEON is zzRange with four rows per comparison.
func zzRangeNEON(values []int32, lo, hi int32, words []uint64) {
	span := uint32(hi - lo)
	vlo := archsimd.BroadcastInt32x4(lo)
	vspan := archsimd.BroadcastUint32x4(span)
	weights := archsimd.LoadUint32x4([]uint32{1, 2, 4, 8})
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		if bits.OnesCount64(word) <= exactSparseBits || base+64 > len(values) {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(!(uint32(values[base+i]-lo) < span)) << uint(i)
			}
			words[w] = word
			continue
		}
		var m uint64
		rows := values[base : base+64]
		for i := 0; i < 64; i += 4 {
			d := archsimd.LoadInt32x4(rows[i : i+4]).Sub(vlo).ConvertToUint32()
			keep := weights.Masked(d.Less(vspan))
			m |= uint64(keep.ReduceSum()) << uint(i)
		}
		words[w] = word & m
	}
}

// zzColumnsLT is andExactColumns for x < y with the kernels' sparse path.
func zzColumnsLT(x, y []int32, words []uint64) {
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		if bits.OnesCount64(word) <= exactSparseBits {
			for m := word; m != 0; m &= m - 1 {
				i := bits.TrailingZeros64(m)
				word &^= b2u(!(x[base+i] < y[base+i])) << uint(i)
			}
			words[w] = word
			continue
		}
		xs := x[base:min(base+64, len(x))]
		ys := y[base : base+len(xs)]
		var m uint64
		for i := range xs {
			m |= b2u(xs[i] < ys[i]) << (uint(i) & 63)
		}
		words[w] = word & m
	}
}

func zzExactCPU() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func TestZZExactPasses(t *testing.T) {
	if os.Getenv("ZZ_EXACT") == "" {
		t.Skip("set ZZ_EXACT=1")
	}
	rows, rounds := 16<<20, 7
	if v, err := strconv.Atoi(os.Getenv("ZZ_ROWS")); err == nil {
		rows = v
	}
	if v, err := strconv.Atoi(os.Getenv("ZZ_ROUNDS")); err == nil {
		rounds = v
	}
	rng := rand.New(rand.NewSource(3))
	ship, commit, receipt := make([]int32, rows), make([]int32, rows), make([]int32, rows)
	mode := make([]uint64, rows/64) // l_shipmode in (two of seven), as a mask
	for i := range ship {
		order := int32(rng.Intn(2406)) // days since 1992-01-01
		ship[i] = order + 1 + int32(rng.Intn(121))
		commit[i] = order + 30 + int32(rng.Intn(61))
		receipt[i] = ship[i] + 1 + int32(rng.Intn(30))
		if rng.Intn(7) < 2 {
			mode[i/64] |= 1 << uint(i%64)
		}
	}
	threads := 1
	if v, err := strconv.Atoi(os.Getenv("ZZ_THREADS")); err == nil && v > 0 {
		threads = v
	}
	const block = 8192
	nb := rows / block
	type variant struct {
		name string
		fn   func(b int, words []uint64) int
	}
	all := func(words []uint64) {
		for i := range words {
			words[i] = ^uint64(0)
		}
	}
	count := func(words []uint64) int {
		n := 0
		for _, w := range words {
			n += bits.OnesCount64(w)
		}
		return n
	}
	rangeCase := func(name string, lo, hi int32) []variant {
		return []variant{
			{name + " main: >= then <", func(b int, words []uint64) int {
				all(words)
				v := ship[b*block : (b+1)*block]
				andExactGE[int32, int32](v, lo, words)
				andExactLT[int32, int32](v, hi, words)
				return count(words)
			}},
			{name + " one pass", func(b int, words []uint64) int {
				all(words)
				zzRange(ship[b*block:(b+1)*block], lo, hi, words)
				return count(words)
			}},
			{name + " one pass NEON", func(b int, words []uint64) int {
				all(words)
				zzRangeNEON(ship[b*block:(b+1)*block], lo, hi, words)
				return count(words)
			}},
		}
	}
	q12lo, q12hi := int32(731), int32(1096) // 1994
	q12 := []variant{
		{"Q12 main order: c<r, s<c, r<hi, r>=lo, mode", func(b int, words []uint64) int {
			all(words)
			s, c, r := ship[b*block:(b+1)*block], commit[b*block:(b+1)*block], receipt[b*block:(b+1)*block]
			andExactColumnsRaw(c, r, words)
			andExactColumnsRaw(s, c, words)
			andExactLT[int32, int32](r, q12hi, words)
			andExactGE[int32, int32](r, q12lo, words)
			for i := range words {
				words[i] &= mode[b*block/64+i]
			}
			return count(words)
		}},
		{"Q12 range one pass, mode, s<c, c<r sparse", func(b int, words []uint64) int {
			all(words)
			s, c, r := ship[b*block:(b+1)*block], commit[b*block:(b+1)*block], receipt[b*block:(b+1)*block]
			zzRange(r, q12lo, q12hi, words)
			for i := range words {
				words[i] &= mode[b*block/64+i]
			}
			zzColumnsLT(s, c, words)
			zzColumnsLT(c, r, words)
			return count(words)
		}},
		{"Q12 same, range NEON", func(b int, words []uint64) int {
			all(words)
			s, c, r := ship[b*block:(b+1)*block], commit[b*block:(b+1)*block], receipt[b*block:(b+1)*block]
			zzRangeNEON(r, q12lo, q12hi, words)
			for i := range words {
				words[i] &= mode[b*block/64+i]
			}
			zzColumnsLT(s, c, words)
			zzColumnsLT(c, r, words)
			return count(words)
		}},
	}
	groups := [][]variant{
		rangeCase("Q14 one month ", 1339, 1369),
		rangeCase("Q15 three months", 1461, 1552),
		rangeCase("Q6  one year  ", 731, 1096),
		q12,
	}
	med := func(x []float64) float64 { s := slices.Clone(x); sort.Float64s(s); return s[len(s)/2] }
	for _, g := range groups {
		kept := make([]int, len(g))
		cpu := make([][]float64, len(g))
		for round := 0; round < rounds; round++ {
			for _, vi := range rng.Perm(len(g)) {
				counts := make([]int, threads)
				var wg sync.WaitGroup
				c0 := zzExactCPU()
				for th := 0; th < threads; th++ {
					wg.Add(1)
					go func(th int) {
						defer wg.Done()
						words := make([]uint64, block/64)
						first := th * nb / threads
						for b := 0; b < nb; b++ {
							counts[th] += g[vi].fn((first+b)%nb, words)
						}
					}(th)
				}
				wg.Wait()
				cpu[vi] = append(cpu[vi], float64((zzExactCPU()-c0).Nanoseconds())/float64(threads*nb*block))
				kept[vi] = counts[0]
			}
		}
		for vi, v := range g {
			if kept[vi] != kept[0] {
				t.Fatalf("%s keeps %d rows, main %d", v.name, kept[vi], kept[0])
			}
			fmt.Printf("%-46s threads %d kept %5.2f%% cpu ns/row median %5.3f min %5.3f | vs main (median) %+6.1f%% (min) %+6.1f%%\n", v.name, threads,
				100*float64(kept[vi])/float64(nb*block), med(cpu[vi]), slices.Min(cpu[vi]), 100*(med(cpu[vi])/med(cpu[0])-1),
				100*(slices.Min(cpu[vi])/slices.Min(cpu[0])-1))
		}
	}
}

// andExactColumnsRaw is main's andExactColumns loop for x < y on plain slices.
func andExactColumnsRaw(x, y []int32, words []uint64) {
	n := len(x)
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		xs := x[base:min(base+64, n)]
		ys := y[base : base+len(xs)]
		var m uint64
		for i := range xs {
			m |= b2u(xs[i] < ys[i]) << (uint(i) & 63)
		}
		words[w] = word & m
	}
}
