// Benchmark only (tpch-next-batch-3, proposal A): the join-key filter's test loop. No product code is changed.
// Run: ./zz_tpch_batch_3.sh, or ZZ_LOOP=1 [ZZ_ROWS=8388608 ZZ_ROUNDS=15 ZZ_THREADS=1 ZZ_CASES=q17,q4] go test -run TestZZFilterLoop -v ./pkg/common/bloomfilter/
// Variants: main = blockedFilterTest; early = the proposal (decide before the extra passes + one store per run);
// earlymain = only the decision moved; runs = only the store per run; onepass = upper limit for keys without runs, not proposed.

package bloomfilter

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// zzTestRuns is blockedFilterTest with another answer pass: the first pass
// records where each run starts instead of each row's run, and the last pass
// writes each run's answer as one 8-byte store instead of one load pair and
// one store per row.
func zzTestRuns[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	var hashes [blockedFilterProbeChunk]uint64
	var start [blockedFilterProbeChunk + 1]uint16
	var found [blockedFilterProbeChunk]uint8
	result = result[:len(keys)]
	for len(keys) > 0 {
		chunk := keys[:min(len(keys), blockedFilterProbeChunk)]
		out := result[:len(chunk)]
		n, prev := 0, ^chunk[0]
		for i, k := range chunk {
			hashes[n&(blockedFilterProbeChunk-1)] = uint64(int64(k))
			start[n&(blockedFilterProbeChunk-1)] = uint16(i)
			next := 0
			if k != prev {
				next = 1
			}
			n += next
			prev = k
		}
		start[n] = uint16(len(chunk))
		for i, k := range hashes[:n] {
			hashes[i] = blockedFilterHash(k)
		}
		blockedFilterTestHashes(blocks, hashes[:n], found[:n])
		zzSpread(out, start[:n+1], found[:n])
		keys, result = keys[len(chunk):], result[len(chunk):]
		if n*2 > len(chunk) {
			blockedFilterTestKeys(blocks, keys, result)
			return
		}
	}
}

// zzTestEarly is blockedFilterTest with main's decision taken one step sooner:
// when the first pass finds more than half of a chunk's keys distinct, the
// chunk itself is tested in one pass with the rest, instead of being hashed,
// tested and copied back first. With runs it is main's code plus zzSpread.
func zzTestEarly[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	var hashes [blockedFilterProbeChunk]uint64
	var start [blockedFilterProbeChunk + 1]uint16
	var found [blockedFilterProbeChunk]uint8
	result = result[:len(keys)]
	for len(keys) > 0 {
		chunk := keys[:min(len(keys), blockedFilterProbeChunk)]
		out := result[:len(chunk)]
		n, prev := 0, ^chunk[0]
		for i, k := range chunk {
			hashes[n&(blockedFilterProbeChunk-1)] = uint64(int64(k))
			start[n&(blockedFilterProbeChunk-1)] = uint16(i)
			next := 0
			if k != prev {
				next = 1
			}
			n += next
			prev = k
		}
		if n*2 > len(chunk) {
			blockedFilterTestKeys(blocks, keys, result)
			return
		}
		start[n] = uint16(len(chunk))
		for i, k := range hashes[:n] {
			hashes[i] = blockedFilterHash(k)
		}
		blockedFilterTestHashes(blocks, hashes[:n], found[:n])
		zzSpread(out, start[:n+1], found[:n])
		keys, result = keys[len(chunk):], result[len(chunk):]
	}
}

// zzTestEarlyMain is main's code with only the decision moved.
func zzTestEarlyMain[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	var hashes [blockedFilterProbeChunk]uint64
	var run [blockedFilterProbeChunk]uint16
	var found [blockedFilterProbeChunk]uint8
	result = result[:len(keys)]
	for len(keys) > 0 {
		chunk := keys[:min(len(keys), blockedFilterProbeChunk)]
		out := result[:len(chunk)]
		n, prev := 0, ^chunk[0]
		for i, k := range chunk {
			hashes[n] = uint64(int64(k))
			next := 0
			if k != prev {
				next = 1
			}
			n += next
			run[i] = uint16(n - 1)
			prev = k
		}
		if n*2 > len(chunk) {
			blockedFilterTestKeys(blocks, keys, result)
			return
		}
		for i, k := range hashes[:n] {
			hashes[i] = blockedFilterHash(k)
		}
		blockedFilterTestHashes(blocks, hashes[:n], found[:n])
		for i, r := range run[:len(chunk)] {
			out[i] = found[r]
		}
		keys, result = keys[len(chunk):], result[len(chunk):]
	}
}

// zzSpread writes found[j] to out[start[j]:start[j+1]] for every run j. A run
// of at most eight rows is one unaligned 8-byte store; the bytes it writes
// past its end belong to later runs, which are written after it.
func zzSpread(out []uint8, start []uint16, found []uint8) {
	limit := len(out) - 8
	for j, f := range found {
		s, e := int(start[j]), int(start[j+1])
		if e-s <= 8 && s <= limit {
			binary.LittleEndian.PutUint64(out[s:s+8], uint64(f)*0x0101010101010101)
			continue
		}
		for i := s; i < e; i++ {
			out[i] = f
		}
	}
}

type zzCase struct {
	name   string
	wide   bool  // int64 keys
	sorted bool  // runs of equal keys (1..7 rows), else every row random
	span   int64 // keys are drawn from [1, span]
	build  int   // keys in the filter
	note   string
}

var zzCases = []zzCase{
	{"q17", false, false, 20_000_000, 20_031, "l_partkey unsorted, 20K parts"},
	{"q8", false, false, 20_000_000, 134_258, "l_partkey unsorted, 134K parts"},
	{"q19", false, false, 20_000_000, 216_418, "l_partkey unsorted, 216K parts"},
	{"q22", false, false, 15_000_000, 1_900_000, "o_custkey unsorted, 1.9M customers"},
	{"q2", false, true, 20_000_000, 79_591, "ps_partkey sorted runs, 80K parts"},
	{"q4", true, true, 600_000_000, 5_733_776, "l_orderkey sorted runs, 5.7M orders"},
	{"q3", true, true, 600_000_000, 15_007_172, "l_orderkey sorted runs, 15M orders"},
	{"q21", true, true, 600_000_000, 73_000_000, "l_orderkey sorted runs, 73M orders"},
	{"q12", true, false, 600_000_000, 3_115_341, "o_orderkey unique ascending, 3.1M keys"},
}

func zzEnv(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

func zzCPU() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

type zzVariant[T blockedFilterInt] struct {
	name string
	fn   func(blocks [][8]uint32, keys []T, result []uint8)
}

func zzKeys[T blockedFilterInt](c zzCase, rows int, rng *rand.Rand) (probe []T, build []T) {
	probe = make([]T, rows)
	switch {
	case c.sorted:
		// ascending keys, each repeated 1..7 times (4 on average), as lineitem
		// repeats an order key and partsupp a part key
		k := int64(1)
		for i := 0; i < rows; {
			n := 1 + rng.Intn(7)
			for j := 0; j < n && i < rows; j++ {
				probe[i] = T(k)
				i++
			}
			k += 1 + int64(rng.Intn(7))
			if k > c.span {
				k = 1
			}
		}
	case c.name == "q12":
		k := int64(1)
		for i := range probe {
			probe[i] = T(k)
			k += 1 + int64(rng.Intn(7))
		}
	default:
		for i := range probe {
			probe[i] = T(1 + rng.Int63n(c.span))
		}
	}
	// build keys: for sorted probes, a share of the probe's own distinct keys,
	// so that the pass rate is build/distinct-in-span as in the query
	build = make([]T, 0, c.build)
	seen := make(map[int64]struct{}, c.build)
	for len(build) < c.build {
		k := 1 + rng.Int63n(c.span)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		build = append(build, T(k))
	}
	return probe, build
}

func zzRun[T blockedFilterInt](t *testing.T, c zzCase, rows, rounds, threads int) {
	rng := rand.New(rand.NewSource(42))
	probe, build := zzKeys[T](c, rows, rng)
	f, ok := NewBlockedFilter(int64(len(build)))
	if !ok {
		t.Fatal("filter")
	}
	defer f.Free()
	blockedFilterAdd(f.blocks, build, nil)

	variants := []zzVariant[T]{
		{"main", blockedFilterTest[T]},
		{"onepass", blockedFilterTestKeys[T]},
		{"runs", zzTestRuns[T]},
		{"earlymain", zzTestEarlyMain[T]},
		{"early", zzTestEarly[T]},
	}
	const block = 8192
	// every variant must give main's answers
	want := make([]uint8, rows)
	for i := 0; i+block <= rows; i += block {
		blockedFilterTest(f.blocks, probe[i:i+block], want[i:i+block])
	}
	pass := 0
	for _, w := range want {
		pass += int(w)
	}
	got := make([]uint8, rows)
	for _, v := range variants[1:] {
		for i := range got {
			got[i] = 0xAA
		}
		for i := 0; i+block <= rows; i += block {
			v.fn(f.blocks, probe[i:i+block], got[i:i+block])
		}
		if !slices.Equal(got[:rows/block*block], want[:rows/block*block]) {
			t.Fatalf("%s/%s: answers differ from main", c.name, v.name)
		}
	}
	distinct := 1
	for i := 1; i < rows; i++ {
		if probe[i] != probe[i-1] {
			distinct++
		}
	}
	wall := make([][]float64, len(variants))
	cpu := make([][]float64, len(variants))
	outs := make([][]uint8, threads)
	for i := range outs {
		outs[i] = make([]uint8, block)
	}
	blocks := rows / block
	for r := 0; r < rounds; r++ {
		order := rng.Perm(len(variants))
		for _, vi := range order {
			v := variants[vi]
			var wg sync.WaitGroup
			c0, t0 := zzCPU(), time.Now()
			for th := 0; th < threads; th++ {
				wg.Add(1)
				go func(th int) {
					defer wg.Done()
					out := outs[th]
					first := th * blocks / threads
					for b := 0; b < blocks; b++ {
						i := ((first + b) % blocks) * block
						v.fn(f.blocks, probe[i:i+block], out)
					}
				}(th)
			}
			wg.Wait()
			n := float64(threads * blocks * block)
			wall[vi] = append(wall[vi], float64(time.Since(t0).Nanoseconds())*float64(threads)/n)
			cpu[vi] = append(cpu[vi], float64((zzCPU()-c0).Nanoseconds())/n)
		}
	}
	med := func(x []float64) float64 { s := slices.Clone(x); sort.Float64s(s); return s[len(s)/2] }
	lo := func(x []float64) float64 { return slices.Min(x) }
	fmt.Printf("%-4s %-40s filter %6d KiB pass %5.2f%% rows/key %.2f threads %d\n", c.name, c.note, f.Bytes()>>10,
		100*float64(pass)/float64(rows), float64(rows)/float64(distinct), threads)
	for vi, v := range variants {
		fmt.Printf("    %-9s cpu ns/row median %5.2f min %5.2f | wall*threads median %5.2f min %5.2f | vs main (cpu median) %+6.1f%%\n",
			v.name, med(cpu[vi]), lo(cpu[vi]), med(wall[vi]), lo(wall[vi]), 100*(med(cpu[vi])/med(cpu[0])-1))
	}
}

func TestZZFilterLoop(t *testing.T) {
	if os.Getenv("ZZ_LOOP") == "" {
		t.Skip("set ZZ_LOOP=1")
	}
	rows, rounds, threads := zzEnv("ZZ_ROWS", 8<<20), zzEnv("ZZ_ROUNDS", 7), zzEnv("ZZ_THREADS", 1)
	only := os.Getenv("ZZ_CASES")
	for _, c := range zzCases {
		if only != "" && !slices.Contains(strings.Split(only, ","), c.name) {
			continue
		}
		if c.wide {
			zzRun[int64](t, c, rows, rounds, threads)
		} else {
			zzRun[int32](t, c, rows, rounds, threads)
		}
	}
}
