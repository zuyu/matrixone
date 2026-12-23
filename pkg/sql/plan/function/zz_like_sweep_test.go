// Design prototype (tpch-next-batch-3, C1 and C3): answers against main, and timings at the function's entry.
// Answers: go test -run TestZZLikeSweepAnswers ./pkg/sql/plan/function/
// Timings: ZZ_LIKE=<file, one value per line> [ZZ_ROUNDS=9] go test -run TestZZLikeSweepTimes -v ./pkg/sql/plan/function/

package function

import (
	"fmt"
	"math/rand"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type zzLikeFn func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error

var zzGeneralCI = types.NewWithCharset(types.T_varchar, 65535, 0, types.CharsetUTF8)

// zzLikeAnswers runs fn over values in the given mode and returns each row's
// answer: 0 false, 1 true, 2 NULL.
func zzLikeAnswers(t testing.TB, proc *process.Process, fn zzLikeFn, values *vector.Vector, pattern string, mode int32) []uint8 {
	rows := values.Length()
	patterns, err := vector.NewConstBytes(zzGeneralCI, []byte(pattern), rows, proc.Mp())
	require.NoError(t, err)
	defer patterns.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(rows))
	old := likeSweepMode
	likeSweepMode = mode
	defer func() { likeSweepMode = old }()
	require.NoError(t, fn([]*vector.Vector{values, patterns}, result, proc, rows))
	rv := result.GetResultVector()
	got := make([]uint8, rows)
	if rows == 0 {
		return got
	}
	vals := vector.MustFixedColNoTypeCheck[bool](rv)
	for i := range got {
		switch {
		case rv.GetNulls().Contains(uint64(i)):
			got[i] = 2
		case vals[i]:
			got[i] = 1
		}
	}
	return got
}

// zzLayouts returns vectors that hold rows in the layouts a LIKE can meet.
func zzLayouts(t testing.TB, proc *process.Process, rows []string, rng *rand.Rand) map[string]*vector.Vector {
	mp := proc.Mp()
	dense := func(nullEvery int) *vector.Vector {
		v := vector.NewVec(zzGeneralCI, mp)
		for i, r := range rows {
			require.NoError(t, vector.AppendBytes(v, []byte(r), nullEvery > 0 && i%nullEvery == nullEvery-1, mp))
		}
		return v
	}
	out := map[string]*vector.Vector{"dense": dense(0), "nulls": dense(5), "all null": dense(1)}
	// holes: every row that is not kept leaves its bytes in the area
	for name, keep := range map[string]func(i int) bool{
		"holes, every second row": func(i int) bool { return i%2 == 0 },
		"holes, one row of ten":   func(i int) bool { return i%10 == 3 },
		"holes, runs of rows":     func(i int) bool { return i%40 < 25 },
	} {
		v := dense(0)
		var sels []int64
		for i := range rows {
			if keep(i) {
				sels = append(sels, int64(i))
			}
		}
		require.NoError(t, v.ShrinkByRows(sels, mp))
		out[name] = v
	}
	// rows in another order than their bytes
	for _, name := range []string{"shuffled", "reversed", "blocks swapped", "repeated rows", "shuffled with nulls"} {
		v := dense(0)
		if name == "shuffled with nulls" {
			v.Free(mp)
			v = dense(7)
		}
		col, _ := vector.MustVarlenaRawData(v)
		switch name {
		case "shuffled", "shuffled with nulls":
			rng.Shuffle(len(col), func(i, j int) { col[i], col[j] = col[j], col[i] })
		case "reversed":
			slices.Reverse(col)
		case "blocks swapped":
			for i := 0; i+64 <= len(col); i += 64 {
				for j := 0; j < 32; j++ {
					col[i+j], col[i+32+j] = col[i+32+j], col[i+j]
				}
			}
		case "repeated rows":
			for i := 1; i < len(col); i++ {
				if rng.Intn(3) == 0 {
					col[i] = col[i-1]
				}
			}
		}
		out[name] = v
	}
	if len(rows) > 0 {
		c, err := vector.NewConstBytes(zzGeneralCI, []byte(rows[len(rows)/2]), len(rows), mp)
		require.NoError(t, err)
		out["constant"] = c
	}
	return out
}

func zzRandomRows(rng *rand.Rand, n int) []string {
	words := []string{"special", "requests", "SPECIAL", "Requests", "specia", "equests", "s", "l", "r", "furiously", "carefully final",
		"deposits", "pinto beans", ".", ",", "spécial", "ſpecial", "requêsts", "ß", "中文", "\xff", "sl", "sxxxxxl", "ssssss", "llllll", "e"}
	rows := make([]string, n)
	for i := range rows {
		var b strings.Builder
		for k := rng.Intn(12); k > 0; k-- {
			w := words[rng.Intn(len(words))]
			if strings.ContainsAny(w, "éſêß中\xff") && rng.Intn(6) != 0 {
				w = "x" // keep most rows ASCII
			}
			b.WriteString(w)
			if rng.Intn(4) != 0 {
				b.WriteByte(' ')
			}
		}
		rows[i] = b.String()
	}
	return rows
}

var zzPatterns = []string{
	"%special%requests%", "%special%", "%SPECIAL%", "%requests%special%", "%s%", "%e%", "%s%l%", "%special%%requests%",
	"%carefully final%", "%l r%", "%.%", "%sp%ec%ia%l%", "%ſpecial%", "%sxxxxxl%", "%ssssss%s%", "%" + strings.Repeat("s", 12) + "%",
	"%requests %", "% %", "%special requests%",
}

func TestZZLikeSweepAnswers(t *testing.T) {
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp()
	rng := rand.New(rand.NewSource(11))
	longRow := strings.Repeat("slyly final packages sleep. ", 2400)
	sets := map[string][]string{
		"random":      zzRandomRows(rng, 3000),
		"few rows":    zzRandomRows(rng, 17),
		"under limit": zzRandomRows(rng, 15),
		"one row":     {"carefully special pinto beans use furiously regular requests. quickly"},
		"no rows":     {},
		"short rows":  nil,
		"long rows": {longRow, longRow + "special", "special" + longRow + "requests", longRow + "spécial requests" + longRow,
			strings.Repeat("sxxxxxl ", 9000), longRow, strings.Repeat("s", 70000), longRow + "special requests", "x", longRow,
			longRow, "special", longRow, longRow, longRow + "requests special", longRow, longRow, longRow, longRow, longRow},
	}
	for i := 0; i < 400; i++ {
		sets["short rows"] = append(sets["short rows"], strings.Repeat("special requests ", 3)[:rng.Intn(31)])
	}
	if path := os.Getenv("ZZ_LIKE"); path != "" {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		sets["o_comment"] = strings.Split(string(data[:min(len(data), 1<<20)]), "\n")
	}
	before := likeSweepStats.sweptRows.Load()
	for setName, rows := range sets {
		for layout, values := range zzLayouts(t, proc, rows, rng) {
			for _, pattern := range zzPatterns {
				for fnName, fn := range map[string]zzLikeFn{"LIKE": op.likeFn, "ILIKE": op.iLikeFn} {
					want := zzLikeAnswers(t, proc, fn, values, pattern, 0)
					for mode := int32(1); mode <= 2; mode++ {
						got := zzLikeAnswers(t, proc, fn, values, pattern, mode)
						if !slices.Equal(got, want) {
							for i := range got {
								if got[i] != want[i] {
									t.Fatalf("%s, %s, %s %q, mode %d: row %d %q: got %d, main %d", setName, layout, fnName, pattern, mode, i,
										values.GetBytesAt(min(i, values.Length()-1)), got[i], want[i])
								}
							}
						}
					}
				}
			}
			values.Free(proc.Mp())
		}
	}
	require.Greater(t, likeSweepStats.sweptRows.Load(), before, "the sweep never ran")
	t.Logf("swept rows %d in %d runs, by row %d, inline %d, folded %d", likeSweepStats.sweptRows.Load(), likeSweepStats.runs.Load(),
		likeSweepStats.rowRows.Load(), likeSweepStats.inlineRows.Load(), likeSweepStats.foldedRows.Load())
}

func zzSweepCPU() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// TestZZLikeSweepTimes times the three modes through likeFn on batches of
// 8,192 rows, for the query's case and for the cases that could be bad.
func TestZZLikeSweepTimes(t *testing.T) {
	path := os.Getenv("ZZ_LIKE")
	if path == "" {
		t.Skip("set ZZ_LIKE=<file with one value per line>")
	}
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	comments := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	rounds := 9
	if v, err := strconv.Atoi(os.Getenv("ZZ_ROUNDS")); err == nil {
		rounds = v
	}
	only := os.Getenv("ZZ_CASES")
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp()
	mp := proc.Mp()
	rng := rand.New(rand.NewSource(5))
	const batch = 8192
	build := func(rows []string, size int, edit func(v *vector.Vector)) []*vector.Vector {
		var vs []*vector.Vector
		for i := 0; i+size <= len(rows); i += size {
			v := vector.NewVec(zzGeneralCI, mp)
			for _, r := range rows[i : i+size] {
				require.NoError(t, vector.AppendBytes(v, []byte(r), false, mp))
			}
			if edit != nil {
				edit(v)
			}
			vs = append(vs, v)
		}
		return vs
	}
	n := min(len(comments), 80*batch)
	real := comments[:n]
	mapRows := func(f func(i int, s string) string) []string {
		out := make([]string, len(real))
		for i, s := range real {
			out[i] = f(i, s)
		}
		return out
	}
	longRows := make([]string, 256)
	for i := range longRows {
		longRows[i] = strings.Join(real[i*200:i*200+200], " ")
	}
	type tcase struct {
		name, pattern string
		batches       []*vector.Vector
	}
	cases := []tcase{
		{"Q13: o_comment, %special%requests%", "%special%requests%", build(real, batch, nil)},
		{"Q9 shape: o_comment, %green%", "%green%", build(real, batch, nil)},
		{"many hits per row: %e%", "%e%", build(real, batch, nil)},
		{"many hits per row: %s%l%", "%s%l%", build(real, batch, nil)},
		{"many candidates: %sl%", "%sl%", build(real, batch, nil)},
		{"first part frequent, second absent: %the%zzz%", "%the%zzz%", build(real, batch, nil)},
		{"long rows (9.7 KB each)", "%special%requests%", build(longRows, 64, nil)},
		{"long rows, no match", "%specialx%", build(longRows, 64, nil)},
		{"short rows (0 to 30 bytes, most inline)", "%special%requests%", build(mapRows(func(i int, s string) string { return s[:min(len(s), i%31)] }), batch, nil)},
		{"empty rows", "%special%requests%", build(mapRows(func(int, string) string { return "" }), batch, nil)},
		{"one row per batch", "%special%requests%", build(real[:20000], 1, nil)},
		{"15 rows per batch (under the sweep's limit)", "%special%requests%", build(real[:60000], 15, nil)},
		{"16 rows per batch", "%special%requests%", build(real[:64000], 16, nil)},
		{"rows in another order than the area", "%special%requests%", build(real, batch, func(v *vector.Vector) {
			col, _ := vector.MustVarlenaRawData(v)
			rng.Shuffle(len(col), func(i, j int) { col[i], col[j] = col[j], col[i] })
		})},
		{"holes: every second row dropped", "%special%requests%", build(real, batch, func(v *vector.Vector) {
			sels := make([]int64, 0, batch/2)
			for i := 0; i < batch; i += 2 {
				sels = append(sels, int64(i))
			}
			require.NoError(t, v.ShrinkByRows(sels, mp))
		})},
		{"holes: one row of ten kept", "%special%requests%", build(real, batch, func(v *vector.Vector) {
			sels := make([]int64, 0, batch/10)
			for i := 3; i < batch; i += 10 {
				sels = append(sels, int64(i))
			}
			require.NoError(t, v.ShrinkByRows(sels, mp))
		})},
		{"every row has a non-ASCII character", "%special%requests%", build(mapRows(func(i int, s string) string {
			p := min(len(s), i%40)
			return s[:p] + "é" + s[p:]
		}), batch, nil)},
		{"all rows Chinese", "%special%requests%", build(mapRows(func(int, string) string {
			return "这是一个没有任何匹配的中文句子，用来测试非ASCII行的处理速度。"
		}), batch, nil)},
		{"one row in a hundred non-ASCII", "%special%requests%", build(mapRows(func(i int, s string) string {
			if i%100 == 50 {
				return s + "é"
			}
			return s
		}), batch, nil)},
		{"segment of repeated letters in rows of them", "%" + strings.Repeat("a", 30) + "b%", build(mapRows(func(i int, s string) string {
			return strings.Repeat("a", 60+i%20)
		}), batch, nil)},
	}
	med := func(x []float64) float64 { s := slices.Clone(x); sort.Float64s(s); return s[len(s)/2] }
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
	defer result.Free()
	run := func(c tcase, patterns map[int]*vector.Vector, mode int32) (trues int) {
		likeSweepMode = mode
		for _, v := range c.batches {
			rows := v.Length()
			if err := result.PreExtendAndReset(rows); err != nil {
				t.Fatal(err)
			}
			if err := op.likeFn([]*vector.Vector{v, patterns[rows]}, result, proc, rows); err != nil {
				t.Fatal(err)
			}
			for _, b := range vector.MustFixedColNoTypeCheck[bool](result.GetResultVector())[:rows] {
				if b {
					trues++
				}
			}
		}
		return trues
	}
	defer func() { likeSweepMode = 0 }()
	for _, c := range cases {
		if only != "" && !strings.Contains(c.name, only) {
			for _, v := range c.batches {
				v.Free(mp)
			}
			continue
		}
		patterns := map[int]*vector.Vector{}
		total, bytes := 0, 0
		for _, v := range c.batches {
			rows := v.Length()
			total += rows
			for i := 0; i < rows; i++ {
				bytes += len(v.GetBytesAt(i))
			}
			if patterns[rows] == nil {
				patterns[rows], err = vector.NewConstBytes(zzGeneralCI, []byte(c.pattern), rows, mp)
				require.NoError(t, err)
			}
		}
		want := run(c, patterns, 0)
		for mode := int32(1); mode <= 2; mode++ {
			if got := run(c, patterns, mode); got != want {
				t.Fatalf("%s: mode %d finds %d rows, main %d", c.name, mode, got, want)
			}
		}
		var cpu [3][]float64
		s0, r0, f0 := likeSweepStats.sweptRows.Load(), likeSweepStats.rowRows.Load()+likeSweepStats.inlineRows.Load(), likeSweepStats.foldedRows.Load()
		reps := max(1, 400000/total)
		for round := 0; round < rounds; round++ {
			for _, mode := range rng.Perm(3) {
				c0 := zzSweepCPU()
				for rep := 0; rep < reps; rep++ {
					run(c, patterns, int32(mode))
				}
				cpu[mode] = append(cpu[mode], float64((zzSweepCPU()-c0).Nanoseconds())/float64(total*reps))
			}
		}
		swept := float64(likeSweepStats.sweptRows.Load()-s0) / float64(rounds*reps*total)
		byRow := float64(likeSweepStats.rowRows.Load()+likeSweepStats.inlineRows.Load()-r0) / float64(rounds*reps*total)
		folded := float64(likeSweepStats.foldedRows.Load()-f0) / float64(rounds*reps*total)
		lo := func(m int) float64 { return slices.Min(cpu[m]) }
		fmt.Printf("%-52s %6.1f B/row, %5.2f%% match | ns/row main %7.2f  C1 %7.2f (%+5.1f%%)  C3 %7.2f (%+5.1f%% vs main, %+5.1f%% vs C1) | median %7.2f %7.2f %7.2f | C3 swept %3.0f%% by row %3.0f%% folded %3.0f%%\n",
			c.name, float64(bytes)/float64(total), 100*float64(want)/float64(total), lo(0), lo(1), 100*(lo(1)/lo(0)-1), lo(2), 100*(lo(2)/lo(0)-1),
			100*(lo(2)/lo(1)-1), med(cpu[0]), med(cpu[1]), med(cpu[2]), 100*swept, 100*byRow, 100*folded)
		for _, v := range c.batches {
			v.Free(mp)
		}
		for _, p := range patterns {
			p.Free(mp)
		}
	}
}

// TestZZLikeSweepCalls counts allocations and time per call of likeFn on small batches.
func TestZZLikeSweepCalls(t *testing.T) {
	if os.Getenv("ZZ_CALLS") == "" {
		t.Skip("set ZZ_CALLS=1")
	}
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp()
	mp := proc.Mp()
	defer func() { likeSweepMode = 0 }()
	for _, tc := range []struct {
		name string
		rows int
		row  string
	}{
		{"1 row", 1, "carefully special pinto beans use furiously regular requests. quickly"},
		{"1 row, Chinese", 1, "这是一个没有任何匹配的中文句子，用来测试非ASCII行的处理速度。"},
		{"64 rows, Chinese", 64, "这是一个没有任何匹配的中文句子，用来测试非ASCII行的处理速度。"},
		{"64 rows", 64, "carefully special pinto beans use furiously regular deposits. quickly"},
	} {
		values := vector.NewVec(zzGeneralCI, mp)
		for i := 0; i < tc.rows; i++ {
			require.NoError(t, vector.AppendBytes(values, []byte(tc.row), false, mp))
		}
		patterns, err := vector.NewConstBytes(zzGeneralCI, []byte("%special%requests%"), tc.rows, mp)
		require.NoError(t, err)
		result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
		call := func() {
			if err := result.PreExtendAndReset(tc.rows); err != nil {
				t.Fatal(err)
			}
			if err := op.likeFn([]*vector.Vector{values, patterns}, result, proc, tc.rows); err != nil {
				t.Fatal(err)
			}
		}
		var allocs [3]float64
		var best [3]float64
		for mode := int32(0); mode < 3; mode++ {
			likeSweepMode = mode
			allocs[mode] = testing.AllocsPerRun(2000, call)
			best[mode] = 1e18
		}
		rng := rand.New(rand.NewSource(9))
		const calls = 200000
		for round := 0; round < 15; round++ {
			for _, mode := range rng.Perm(3) {
				likeSweepMode = int32(mode)
				c0 := zzSweepCPU()
				for i := 0; i < calls/tc.rows; i++ {
					call()
				}
				best[mode] = min(best[mode], float64((zzSweepCPU()-c0).Nanoseconds())/float64(calls/tc.rows))
			}
		}
		fmt.Printf("%-18s allocations per call main %.0f C1 %.0f C3 %.0f | ns per call main %8.1f C1 %8.1f (%+5.1f%%) C3 %8.1f (%+5.1f%%)\n", tc.name,
			allocs[0], allocs[1], allocs[2], best[0], best[1], 100*(best[1]/best[0]-1), best[2], 100*(best[2]/best[0]-1))
		result.Free()
		patterns.Free(mp)
		values.Free(mp)
	}
}

// TestZZLikeSweepProfile loops one mode over 64 Chinese rows, for -cpuprofile.
func TestZZLikeSweepProfile(t *testing.T) {
	m, err := strconv.Atoi(os.Getenv("ZZ_PROFILE_MODE"))
	if err != nil {
		t.Skip("set ZZ_PROFILE_MODE=0|1|2")
	}
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp()
	mp := proc.Mp()
	row := "这是一个没有任何匹配的中文句子，用来测试非ASCII行的处理速度。"
	if v := os.Getenv("ZZ_PROFILE_ROW"); v != "" {
		row = v
	}
	values := vector.NewVec(zzGeneralCI, mp)
	for i := 0; i < 64; i++ {
		require.NoError(t, vector.AppendBytes(values, []byte(row), false, mp))
	}
	patterns, err := vector.NewConstBytes(zzGeneralCI, []byte("%special%requests%"), 64, mp)
	require.NoError(t, err)
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
	likeSweepMode = int32(m)
	defer func() { likeSweepMode = 0 }()
	for i := 0; i < 300000; i++ {
		require.NoError(t, result.PreExtendAndReset(64))
		require.NoError(t, op.likeFn([]*vector.Vector{values, patterns}, result, proc, 64))
	}
	result.Free()
	patterns.Free(mp)
	values.Free(mp)
}
