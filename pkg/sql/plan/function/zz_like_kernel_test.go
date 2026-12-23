// Benchmark only (tpch-next-batch-3, proposal C): the LIKE '%a%b%' search kernel. No product code is changed.
// Run: ./zz_tpch_batch_3.sh, or ZZ_LIKE=/path/to/comments.txt [ZZ_ROUNDS=7 ZZ_THREADS=1 ZZ_PAT='special,requests'] go test -run TestZZLikeKernel -v ./pkg/sql/plan/function/
// The file holds one value per line (o_comment of TPC-H orders). Variants: main = isASCII + matchASCIISegments;
// onepass = the proposal C1 (Go only); neon = 16 starts per step; area = one sweep over all rows' bytes (ceiling of C3).

//go:build arm64 && go1.27 && goexperiment.simd

package function

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"math/rand"
	"os"
	"simd/archsimd"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// zzIndex is index with two changes: every word it reads is OR-ed into *hi, so
// that a search that fails has seen every byte of row and the caller needs no
// isASCII pass; and the last starts are tested as one overlapping word pair
// instead of one matchAt call per start.
func (s *asciiSegment) zzIndex(row []byte, hi *uint64) (at int, ok bool) {
	k, n := len(s.needle), len(row)
	if k == 0 {
		return 0, true
	}
	if k > 9 || n < k+7 {
		// The words of a long segment leave gaps, and a short row has no word.
		var acc uint64
		for _, b := range row {
			acc |= uint64(b)
		}
		*hi |= acc
		return s.index(row)
	}
	compared, i := 0, 0
	acc := *hi
	for ; i+k+7 <= n; i += 8 {
		a := binary.LittleEndian.Uint64(row[i:])
		b := binary.LittleEndian.Uint64(row[i+k-1:])
		acc |= a | b
		x := ((a | s.firstMask) ^ s.first) | ((b | s.lastMask) ^ s.last)
		for z := (x - asciiSearchOnes) &^ x & asciiSearchHighs; z != 0; z &= z - 1 {
			at := i + bits.TrailingZeros64(z)/8
			c, found := s.matchAt(row, at)
			if found {
				*hi = acc
				return at, true
			}
			if compared += c; compared > at+asciiVerifySlack {
				*hi = acc
				return -1, false
			}
		}
	}
	if i <= n-k {
		j := n - k - 7
		a := binary.LittleEndian.Uint64(row[j:])
		b := binary.LittleEndian.Uint64(row[j+k-1:])
		acc |= a | b
		x := ((a | s.firstMask) ^ s.first) | ((b | s.lastMask) ^ s.last)
		z := (x - asciiSearchOnes) &^ x & asciiSearchHighs
		z &= ^uint64(0) << (8 * uint(i-j)) // starts before i were tested above
		for ; z != 0; z &= z - 1 {
			at := j + bits.TrailingZeros64(z)/8
			c, found := s.matchAt(row, at)
			if found {
				*hi = acc
				return at, true
			}
			if compared += c; compared > at+asciiVerifySlack {
				*hi = acc
				return -1, false
			}
		}
	}
	*hi = acc
	return -1, true
}

// zzMatch is isASCII + matchASCIISegments in one pass over the row. A match
// found on the bytes is a match of the folded row too (it consists of ASCII
// bytes, which fold to themselves or their other case). A failed search is
// decided only when every byte it saw is ASCII.
func zzMatch(row []byte, segments []asciiSegment) (matched, decided bool) {
	var hi uint64
	for i := range segments {
		at, ok := segments[i].zzIndex(row, &hi)
		if !ok {
			return false, false
		}
		if at < 0 {
			return false, hi&asciiSearchHighs == 0
		}
		row = row[at+len(segments[i].needle):]
	}
	return true, true
}

// zzIndexNEON tests sixteen starts at a time.
func (s *asciiSegment) zzIndexNEON(row []byte, hi *archsimd.Uint8x16) (at int, ok bool) {
	k, n := len(s.needle), len(row)
	if k == 0 {
		return 0, true
	}
	if k > 17 || n < k+15 {
		var acc uint64
		for _, b := range row {
			acc |= uint64(b)
		}
		*hi = hi.Or(archsimd.BroadcastUint8x16(uint8(acc)))
		return s.index(row)
	}
	first, last := archsimd.BroadcastUint8x16(s.needle[0]), archsimd.BroadcastUint8x16(s.needle[k-1])
	fm, lm := archsimd.BroadcastUint8x16(s.mask[0]), archsimd.BroadcastUint8x16(s.mask[k-1])
	acc := *hi
	compared, i := 0, 0
	for ; i+k+15 <= n; i += 16 {
		a := archsimd.LoadUint8x16(row[i : i+16])
		b := archsimd.LoadUint8x16(row[i+k-1 : i+k+15])
		acc = acc.Or(a).Or(b)
		m := a.Or(fm).Equal(first).And(b.Or(lm).Equal(last)).ToInt8x16().ConvertToUint8()
		z := m.ReshapeToUint16s().ShiftAllRight(4).TruncToUint8().ReshapeToUint64s().GetElem(0)
		for ; z != 0; z &= z - 1 {
			at := i + bits.TrailingZeros64(z)/4
			z &^= 0xF << (uint(bits.TrailingZeros64(z)) &^ 3)
			c, found := s.matchAt(row, at)
			if found {
				*hi = acc
				return at, true
			}
			if compared += c; compared > at+asciiVerifySlack {
				*hi = acc
				return -1, false
			}
			if z == 0 {
				break
			}
		}
	}
	if i <= n-k {
		j := n - k - 15
		a := archsimd.LoadUint8x16(row[j : j+16])
		b := archsimd.LoadUint8x16(row[j+k-1 : j+k+15])
		acc = acc.Or(a).Or(b)
		m := a.Or(fm).Equal(first).And(b.Or(lm).Equal(last)).ToInt8x16().ConvertToUint8()
		z := m.ReshapeToUint16s().ShiftAllRight(4).TruncToUint8().ReshapeToUint64s().GetElem(0)
		z &= ^uint64(0) << (4 * uint(i-j))
		for z != 0 {
			t := uint(bits.TrailingZeros64(z)) &^ 3
			at := j + int(t/4)
			z &^= 0xF << t
			c, found := s.matchAt(row, at)
			if found {
				*hi = acc
				return at, true
			}
			if compared += c; compared > at+asciiVerifySlack {
				*hi = acc
				return -1, false
			}
		}
	}
	*hi = acc
	return -1, true
}

func zzMatchNEON(row []byte, segments []asciiSegment) (matched, decided bool) {
	var hi archsimd.Uint8x16
	for i := range segments {
		at, ok := segments[i].zzIndexNEON(row, &hi)
		if !ok {
			return false, false
		}
		if at < 0 {
			return false, hi.ReduceMax() < 0x80
		}
		row = row[at+len(segments[i].needle):]
	}
	return true, true
}

// zzAreaMatch searches the first segment over the bytes of all rows at once
// (rows are data[offs[2r]:offs[2r+1]], in order) and looks at a row only when
// the segment occurs in it. It returns false, with out unusable, when a byte
// is not ASCII.
func zzAreaMatch(data []byte, offs []int, segs []asciiSegment, out []bool) bool {
	s := &segs[0]
	k, n := len(s.needle), len(data)
	first, last := archsimd.BroadcastUint8x16(s.needle[0]), archsimd.BroadcastUint8x16(s.needle[k-1])
	fm, lm := archsimd.BroadcastUint8x16(s.mask[0]), archsimd.BroadcastUint8x16(s.mask[k-1])
	var acc archsimd.Uint8x16
	rows := len(offs) / 2
	r, done := 0, -1
	hit := func(at int) {
		for r < rows && offs[2*r+1] <= at {
			r++
		}
		if r == rows || r == done || at < offs[2*r] || at+k > offs[2*r+1] {
			return
		}
		if _, found := s.matchAt(data, at); !found {
			return
		}
		done = r
		rest := data[at+k : offs[2*r+1]]
		for j := 1; j < len(segs); j++ {
			p, _ := segs[j].index(rest)
			if p < 0 {
				return
			}
			rest = rest[p+len(segs[j].needle):]
		}
		out[r] = true
	}
	i := 0
	for ; i+k+15 <= n; i += 16 {
		a := archsimd.LoadUint8x16(data[i : i+16])
		b := archsimd.LoadUint8x16(data[i+k-1 : i+k+15])
		acc = acc.Or(a)
		m := a.Or(fm).Equal(first).And(b.Or(lm).Equal(last)).ToInt8x16().ConvertToUint8()
		z := m.ReshapeToUint16s().ShiftAllRight(4).TruncToUint8().ReshapeToUint64s().GetElem(0)
		for z != 0 {
			t := uint(bits.TrailingZeros64(z)) &^ 3
			z &^= 0xF << t
			hit(i + int(t/4))
		}
	}
	var tail uint8
	for ; i < n; i++ {
		tail |= data[i]
		if i+k <= n {
			hit(i)
		}
	}
	return acc.ReduceMax() < 0x80 && tail < 0x80
}

func zzLikeCPU() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func TestZZLikeKernel(t *testing.T) {
	path := os.Getenv("ZZ_LIKE")
	if path == "" {
		t.Skip("set ZZ_LIKE=<file with one value per line>")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	rounds := 7
	if v, err := strconv.Atoi(os.Getenv("ZZ_ROUNDS")); err == nil {
		rounds = v
	}
	pat := "special,requests"
	if v := os.Getenv("ZZ_PAT"); v != "" {
		pat = v
	}
	var subpats [][]byte
	for _, p := range strings.Split(pat, ",") {
		subpats = append(subpats, []byte(p))
	}
	segs, ok := asciiSegments(subpats, likeFoldGeneralCI)
	if !ok {
		t.Fatal("segments")
	}
	// rows as offsets into one area, like a varlena column
	var offs []int
	start := 0
	for i, b := range data {
		if b == '\n' {
			offs = append(offs, start, i)
			start = i + 1
		}
	}
	rows := len(offs) / 2
	if os.Getenv("ZZ_MIX") != "" {
		// make every 1000th row non-ASCII and upper-case some rows, for the check
		rng := rand.New(rand.NewSource(1))
		for r := 0; r < rows; r += 7 {
			s, e := offs[2*r], offs[2*r+1]
			if e-s < 4 {
				continue
			}
			switch rng.Intn(3) {
			case 0:
				copy(data[s:e], bytes.ToUpper(data[s:e]))
			case 1:
				p := s + rng.Intn(e-s-1)
				data[p], data[p+1] = 0xC3, 0xA9
			}
		}
	}

	type variant struct {
		name string
		fn   func(row []byte) (matched, decided bool)
	}
	variants := []variant{
		{"main", func(row []byte) (bool, bool) {
			if isASCII(row) {
				return matchASCIISegments(row, segs)
			}
			return false, false
		}},
		{"onepass", func(row []byte) (bool, bool) { return zzMatch(row, segs) }},
		{"neon", func(row []byte) (bool, bool) { return zzMatchNEON(row, segs) }},
	}
	// reference: folded row searched with bytes.Index
	want := make([]bool, rows)
	wantN := 0
	for r := 0; r < rows; r++ {
		v := bytes.ToLower(data[offs[2*r]:offs[2*r+1]])
		m := true
		for _, sp := range subpats {
			idx := bytes.Index(v, sp)
			if idx < 0 {
				m = false
				break
			}
			v = v[idx+len(sp):]
		}
		want[r] = m
		if m {
			wantN++
		}
	}
	for _, v := range variants {
		undecided := 0
		for r := 0; r < rows; r++ {
			row := data[offs[2*r]:offs[2*r+1]]
			m, d := v.fn(row)
			if !d {
				undecided++
				continue
			}
			if m != want[r] {
				t.Fatalf("%s: row %d %q: got %v want %v", v.name, r, row, m, want[r])
			}
		}
		fmt.Printf("%-8s decided %d of %d rows, all equal to the folded search (%d matches)\n", v.name, rows-undecided, rows, wantN)
	}
	threads := 1
	if v, err := strconv.Atoi(os.Getenv("ZZ_THREADS")); err == nil && v > 0 {
		threads = v
	}
	cpu := make([][]float64, len(variants))
	rng := rand.New(rand.NewSource(7))
	sinks := make([]int, threads)
	for round := 0; round < rounds; round++ {
		for _, vi := range rng.Perm(len(variants)) {
			v := variants[vi]
			var wg sync.WaitGroup
			c0 := zzLikeCPU()
			for th := 0; th < threads; th++ {
				wg.Add(1)
				go func(th int) {
					defer wg.Done()
					first, n := th*rows/threads, 0
					for i := 0; i < rows; i++ {
						r := (first + i) % rows
						if m, _ := v.fn(data[offs[2*r]:offs[2*r+1]]); m {
							n++
						}
					}
					sinks[th] += n
				}(th)
			}
			wg.Wait()
			cpu[vi] = append(cpu[vi], float64((zzLikeCPU()-c0).Nanoseconds())/float64(threads*rows))
		}
	}
	sink := sinks[0]
	out := make([]bool, rows)
	if !zzAreaMatch(data, offs, segs, out) {
		fmt.Println("area: not ASCII, no answer")
	} else if !slices.Equal(out, want) {
		t.Fatal("area: answers differ")
	}
	var areaCPU []float64
	outs := make([][]bool, threads)
	for th := range outs {
		outs[th] = make([]bool, rows)
	}
	for round := 0; round < rounds; round++ {
		var wg sync.WaitGroup
		c0 := zzLikeCPU()
		for th := 0; th < threads; th++ {
			wg.Add(1)
			go func(th int) {
				defer wg.Done()
				clear(outs[th])
				zzAreaMatch(data, offs, segs, outs[th])
			}(th)
		}
		wg.Wait()
		areaCPU = append(areaCPU, float64((zzLikeCPU()-c0).Nanoseconds())/float64(threads*rows))
	}
	med := func(x []float64) float64 { s := slices.Clone(x); sort.Float64s(s); return s[len(s)/2] }
	fmt.Printf("pattern %%%s%%, %d rows, %.1f bytes per row, %d rounds, threads %d (sink %d)\n", strings.Join(strings.Split(pat, ","), "%"), rows, float64(len(data))/float64(rows)-1, rounds, threads, sink)
	for vi, v := range variants {
		fmt.Printf("    %-8s cpu ns/row median %6.2f min %6.2f | vs main (median) %+6.1f%% (min) %+6.1f%%\n", v.name, med(cpu[vi]), slices.Min(cpu[vi]),
			100*(med(cpu[vi])/med(cpu[0])-1), 100*(slices.Min(cpu[vi])/slices.Min(cpu[0])-1))
	}
	fmt.Printf("    %-8s cpu ns/row median %6.2f min %6.2f | vs main (median) %+6.1f%% (min) %+6.1f%%\n", "area", med(areaCPU), slices.Min(areaCPU),
		100*(med(areaCPU)/med(cpu[0])-1), 100*(slices.Min(areaCPU)/slices.Min(cpu[0])-1))
}
