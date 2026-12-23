// Design prototype (tpch-next-batch-3, C1 and C3). Not a PR as it stands.

package function

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/bits"
	"os"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// likeSweepMode selects the search of LIKE '%seg%...%' with ASCII segments
// under a caseless fold: 0 main, 1 one pass per row (C1), 2 one sweep over the
// bytes of rows that lie next to each other in the vector's area (C3).
var likeSweepMode = func() int32 {
	switch os.Getenv("ZZ_LIKE_MODE") {
	case "1":
		return 1
	case "2":
		return 2
	}
	return 0
}()

// Counters of the prototype, for the layout question: how many rows the sweep
// answered, how many went row by row, and how many runs there were.
var likeSweepStats struct {
	sweptRows, rowRows, inlineRows, runs, shortRuns, sweptBytes, foldedRows, batches atomic.Int64
}

// likeSweepStatsLog prints the counters to stderr every 256 swept batches (ZZ_LIKE_STATS=1).
var likeSweepStatsLog = os.Getenv("ZZ_LIKE_STATS") != ""

const (
	// likeSweepMinRows is the smallest batch the sweep is tried on.
	likeSweepMinRows = 16
	// likeSweepMinRun is the smallest run of rows that is swept; a shorter
	// run costs less row by row, because the sweep answers its last row by
	// row anyway.
	likeSweepMinRun = 4
	// likeSweepMaxGap is how many area bytes between two rows still count as
	// one run. A larger hole starts a new run, so that holes are not searched.
	likeSweepMaxGap = 16
)

// indexASCII is index without the caller's isASCII pass: it gives up, with ok
// false, at the first word that holds a non-ASCII byte, so it reads no more
// of such a row than isASCII did. When it returns -1 with ok true, every byte
// of row was loaded and is ASCII: the first-byte words cover the row from its
// start and the last-byte words to its end, for segments of up to 9 bytes;
// longer segments and rows without a full word take the isASCII pass first.
// A start must fit the segment's first, middle and last byte; the last starts
// are tested as one overlapping set of words.
func (s *asciiSegment) indexASCII(row []byte) (at int, ok bool) {
	k, n := len(s.needle), len(row)
	if k == 0 {
		return 0, true
	}
	if k > 9 || n < k+7 {
		if !isASCII(row) {
			return -1, false
		}
		return s.index(row)
	}
	fm, lm, mm, fst, lst, mid, midAt := s.firstMask, s.lastMask, s.midMask, s.first, s.last, s.mid, s.midAt
	compared, i := 0, 0
	for ; i+k+7 <= n; i += 8 {
		a := binary.LittleEndian.Uint64(row[i:])
		b := binary.LittleEndian.Uint64(row[i+k-1:])
		if (a|b)&asciiSearchHighs != 0 {
			return -1, false
		}
		x := ((a | fm) ^ fst) | ((b | lm) ^ lst) | ((binary.LittleEndian.Uint64(row[i+midAt:]) | mm) ^ mid)
		for z := (x - asciiSearchOnes) &^ x & asciiSearchHighs; z != 0; z &= z - 1 {
			at := i + bits.TrailingZeros64(z)/8
			c, found := s.matchAt(row, at)
			if found {
				return at, true
			}
			if compared += c; compared > at+asciiVerifySlack {
				return -1, false
			}
		}
	}
	if i <= n-k {
		j := n - k - 7
		a := binary.LittleEndian.Uint64(row[j:])
		b := binary.LittleEndian.Uint64(row[j+k-1:])
		if (a|b)&asciiSearchHighs != 0 {
			return -1, false
		}
		x := ((a | fm) ^ fst) | ((b | lm) ^ lst) | ((binary.LittleEndian.Uint64(row[j+midAt:]) | mm) ^ mid)
		z := (x - asciiSearchOnes) &^ x & asciiSearchHighs
		z &= ^uint64(0) << (8 * uint(i-j)) // starts before i were tested above
		for ; z != 0; z &= z - 1 {
			at := j + bits.TrailingZeros64(z)/8
			c, found := s.matchAt(row, at)
			if found {
				return at, true
			}
			if compared += c; compared > at+asciiVerifySlack {
				return -1, false
			}
		}
	}
	return -1, true
}

// asciiPattern is LIKE '%seg0%seg1%...%' with ASCII segments under a caseless
// fold, and what the row searches need to know about it.
type asciiPattern struct {
	segs []asciiSegment
	// minLen is the bytes of all segments: a shorter row cannot match, also
	// not after folding, because each segment byte needs a character of its own.
	minLen int
	// long is set when a segment is too long for indexASCII's words; such a
	// pattern keeps main's isASCII pass.
	long bool
	// The folded search for the rows the ASCII search cannot decide: fold
	// the row, then find sub (one segment) or subs (several) in order.
	fold func([]byte) []byte
	sub  []byte
	subs [][]byte
}

func newASCIIPattern(segs []asciiSegment, fold func([]byte) []byte, sub []byte, subs [][]byte) asciiPattern {
	p := asciiPattern{segs: segs, fold: fold, sub: sub, subs: subs}
	for i := range segs {
		p.minLen += len(segs[i].needle)
		p.long = p.long || len(segs[i].needle) > 9
	}
	return p
}

// folded answers a row on its folded bytes, as main does.
func (p *asciiPattern) folded(row []byte) bool {
	v := p.fold(row)
	if p.subs == nil {
		return bytes.Contains(v, p.sub)
	}
	for _, sp := range p.subs {
		idx := bytes.Index(v, sp)
		if idx == -1 {
			return false
		}
		v = v[idx+len(sp):]
	}
	return true
}

// rest finds the segments from the given one on, in order, in row. A match
// it finds holds for the folded row too: the matched bytes are ASCII
// characters of the row, and both folds map an ASCII character to itself or
// its other case, one character at a time. decided is false when a search met
// a non-ASCII byte or gave up; the folded row is asked then.
func (p *asciiPattern) rest(row []byte, from int) (matched, decided bool) {
	for i := from; i < len(p.segs); i++ {
		at, ok := p.segs[i].indexASCII(row)
		if !ok {
			return false, false
		}
		if at < 0 {
			return false, true
		}
		row = row[at+len(p.segs[i].needle):]
	}
	return true, true
}

// match answers one row.
func (p *asciiPattern) match(row []byte) bool {
	if len(row) < p.minLen {
		return false
	}
	if p.long {
		if isASCII(row) {
			if matched, decided := matchASCIISegments(row, p.segs); decided {
				return matched
			}
		}
		return p.folded(row)
	}
	if matched, decided := p.rest(row, 0); decided {
		return matched
	}
	return p.folded(row)
}

// likeAreaSweep answers the pattern for the rows of a flat varlena vector.
// Rows whose bytes follow each other in the area form a run; the first
// segment is searched over a run's bytes in one sweep, and a row is looked at
// only when the segment occurs in it or a non-ASCII byte does.
type likeAreaSweep struct {
	pat  asciiPattern
	col  []types.Varlena
	area []byte
	nsp  *nulls.Nulls
	out  []bool

	// The sweep's place in the current run: row c with bytes area[cs:ce],
	// the last row a hit or a non-ASCII byte answered, the bytes the
	// candidate checks compared, and the run's first byte.
	c, cs, ce, done, compared, lo int
}

func (w *likeAreaSweep) areaRow(r int) bool {
	return !w.col[r].IsSmall() && (w.nsp == nil || !w.nsp.Contains(uint64(r)))
}

func (w *likeAreaSweep) extent(r int) (start, end int) {
	off, n := w.col[r].OffsetLen()
	return int(off), int(off) + int(n)
}

// rows answers rows [0, n). out must be all false; NULL rows are left to the
// caller.
func (w *likeAreaSweep) rows(ctx context.Context, n int) error {
	runRows, lo, hi, first, last := 0, 0, 0, 0, 0
	minLen, area, col := w.pat.minLen, w.area, w.col
	var inline, short, swept int64
	for r := 0; r < n; r++ {
		if likeBatchCanceled(ctx, uint64(r)) {
			return ctx.Err()
		}
		if w.nsp != nil && w.nsp.Contains(uint64(r)) {
			continue
		}
		v := &col[r]
		if v.IsSmall() {
			if int(v[0]) >= minLen {
				w.out[r] = w.pat.match(v.ByteSlice())
			}
			inline++
			continue
		}
		s, e := w.extent(r)
		if runRows > 0 && s >= hi && s-hi <= likeSweepMaxGap && e <= len(area) {
			hi, last = e, r
			runRows++
			continue
		}
		if runRows == 1 {
			w.out[first] = w.pat.match(area[lo:hi])
			short++
		} else if runRows > 0 {
			if w.run(lo, hi, first, last, runRows) {
				swept += int64(runRows)
			} else {
				short += int64(runRows)
			}
		}
		if e > len(area) {
			// Not a row of this area: let the row accessor report it as main does.
			w.out[r] = w.pat.match(v.GetByteSlice(area))
			runRows = 0
			continue
		}
		runRows, lo, hi, first, last = 1, s, e, r, r
	}
	if runRows == 1 {
		w.out[first] = w.pat.match(area[lo:hi])
		short++
	} else if runRows > 0 {
		if w.run(lo, hi, first, last, runRows) {
			swept += int64(runRows)
		} else {
			short += int64(runRows)
		}
	}
	likeSweepStats.inlineRows.Add(inline)
	likeSweepStats.rowRows.Add(short)
	likeSweepStats.sweptRows.Add(swept)
	return nil
}

// run answers the area rows of [first, last], a run of rows: by the sweep
// when it has enough rows, else row by row. It reports whether it swept.
func (w *likeAreaSweep) run(lo, hi, first, last, rows int) bool {
	if rows < likeSweepMinRun || w.pat.long || len(w.pat.segs[0].needle) == 0 {
		w.done = -1
		w.tail(first, last)
		return false
	}
	w.sweep(lo, hi, first, last)
	likeSweepStats.sweptBytes.Add(int64(hi - lo))
	likeSweepStats.runs.Add(1)
	return true
}

// sweep answers the area rows of [first, last], whose bytes are area[lo:hi] in
// row order, with holes of at most likeSweepMaxGap bytes between them.
func (w *likeAreaSweep) sweep(lo, hi, first, last int) {
	s0, area := &w.pat.segs[0], w.area
	k := len(s0.needle)
	fm, lm, mm, fst, lst, mid, midAt := s0.firstMask, s0.lastMask, s0.midMask, s0.first, s0.last, s0.mid, s0.midAt
	w.c, w.done, w.compared, w.lo = first, -1, 0, lo
	w.cs, w.ce = w.extent(first)
	i := lo
	// Sixteen starts at a time. A bit of ev is a start whose first, middle
	// and last byte fit, or a non-ASCII byte; a non-ASCII byte is never
	// marked as a start, so one bit per byte says which.
	for i+k+15 <= hi {
		a0 := binary.LittleEndian.Uint64(area[i:])
		a1 := binary.LittleEndian.Uint64(area[i+8:])
		x0 := ((a0 | fm) ^ fst) | ((binary.LittleEndian.Uint64(area[i+k-1:]) | lm) ^ lst) |
			((binary.LittleEndian.Uint64(area[i+midAt:]) | mm) ^ mid)
		x1 := ((a1 | fm) ^ fst) | ((binary.LittleEndian.Uint64(area[i+k+7:]) | lm) ^ lst) |
			((binary.LittleEndian.Uint64(area[i+midAt+8:]) | mm) ^ mid)
		ev0 := (x0-asciiSearchOnes)&^x0&asciiSearchHighs | a0&asciiSearchHighs
		ev1 := (x1-asciiSearchOnes)&^x1&asciiSearchHighs | a1&asciiSearchHighs
		if ev0|ev1 == 0 {
			i += 16
			continue
		}
		if ev0 == 0 {
			i, ev0, a0 = i+8, ev1, a1
		}
		step, ok := w.events(i, ev0, a0)
		if !ok {
			w.tail(w.c, last)
			return
		}
		i = step
	}
	for i+k+7 <= hi {
		a := binary.LittleEndian.Uint64(area[i:])
		x := ((a | fm) ^ fst) | ((binary.LittleEndian.Uint64(area[i+k-1:]) | lm) ^ lst) |
			((binary.LittleEndian.Uint64(area[i+midAt:]) | mm) ^ mid)
		ev := (x-asciiSearchOnes)&^x&asciiSearchHighs | a&asciiSearchHighs
		if ev == 0 {
			i += 8
			continue
		}
		step, ok := w.events(i, ev, a)
		if !ok {
			w.tail(w.c, last)
			return
		}
		i = step
	}
	// Starts from i on were not tested: rows that reach past i go row by row.
	for w.ce <= i && w.c < last {
		w.nextRow()
	}
	if w.ce > i {
		w.tail(w.c, last)
	}
}

// nextRow moves to the next area row of the run. The caller knows there is one.
func (w *likeAreaSweep) nextRow() {
	c := w.c + 1
	for !w.areaRow(c) {
		c++
	}
	w.c = c
	w.cs, w.ce = w.extent(c)
}

// events handles what ev marks in the word a at area[i:], in the order of the
// bytes, and returns where the sweep goes on: the next word, or the end of a
// row that is answered. ok is false when the candidate checks used up their
// budget; the rows from w.c on are then answered row by row.
func (w *likeAreaSweep) events(i int, ev, a uint64) (step int, ok bool) {
	s0, area := &w.pat.segs[0], w.area
	k := len(s0.needle)
	for ; ev != 0; ev &= ev - 1 {
		bit := uint(bits.TrailingZeros64(ev))
		p := i + int(bit>>3)
		for w.ce <= p {
			w.nextRow() // the run's last row ends past p
		}
		c := w.c
		if p < w.cs || c == w.done {
			continue // a hole, or a row that is answered
		}
		if a>>bit&1 != 0 {
			// The caseless search is only right on ASCII rows.
			w.out[c] = w.pat.folded(area[w.cs:w.ce])
			likeSweepStats.foldedRows.Add(1)
			w.done = c
			return w.ce, true
		}
		if p+k > w.ce {
			continue // the segment would cross the row's end
		}
		n, found := s0.matchAt(area, p)
		if !found {
			if w.compared += n; w.compared > p-w.lo+asciiVerifySlack {
				return 0, false
			}
			continue
		}
		// The first occurrence of the first segment in row c.
		matched, decided := w.pat.rest(area[p+k:w.ce], 1)
		if !decided {
			matched = w.pat.folded(area[w.cs:w.ce])
			likeSweepStats.foldedRows.Add(1)
		}
		w.out[c] = matched
		w.done = c
		return w.ce, true
	}
	return i + 8, true
}

// tail answers the area rows of [c, last] row by row, except the answered one.
func (w *likeAreaSweep) tail(c, last int) {
	for r := c; r <= last; r++ {
		if r != w.done && w.areaRow(r) {
			s, e := w.extent(r)
			w.out[r] = w.pat.match(w.area[s:e])
		}
	}
}

// likeASCIISegmentRows writes the answers of the pattern for length rows, in
// mode 1 or 2. fold, sub and subs are main's folded search.
func likeASCIISegmentRows(ctx context.Context, p1 vector.FunctionParameterWrapper[types.Varlena], rs *vector.FunctionResult[bool],
	length int, segs []asciiSegment, mode int32, fold func([]byte) []byte, sub []byte, subs [][]byte) error {
	src := p1.GetSourceVector()
	if mode == 2 && length >= likeSweepMinRows && src != nil && !src.IsConst() && !src.IsDict() {
		col, area := vector.MustVarlenaRawData(src)
		w := likeAreaSweep{pat: newASCIIPattern(segs, fold, sub, subs), col: col[:length], area: area, out: rs.MustValueSlots(length)}
		clear(w.out)
		if nsp := src.GetNulls(); !nsp.IsEmpty() {
			w.nsp = nsp
		}
		if err := w.rows(ctx, length); err != nil {
			return err
		}
		if likeSweepStatsLog && likeSweepStats.batches.Add(1)%256 == 0 {
			s := &likeSweepStats
			fmt.Fprintf(os.Stderr, "like sweep: batches %d, rows swept %d in %d runs (%d bytes), by row %d, inline %d, folded %d\n",
				s.batches.Load(), s.sweptRows.Load(), s.runs.Load(), s.sweptBytes.Load(), s.rowRows.Load(), s.inlineRows.Load(), s.foldedRows.Load())
		}
		if w.nsp != nil {
			for r := 0; r < length; r++ {
				if w.nsp.Contains(uint64(r)) {
					rs.AddNullAt(uint64(r))
				}
			}
		}
		return nil
	}
	pat := newASCIIPattern(segs, fold, sub, subs)
	for i := uint64(0); i < uint64(length); i++ {
		if likeBatchCanceled(ctx, i) {
			return ctx.Err()
		}
		v1, null1 := p1.GetStrValue(i)
		if null1 {
			rs.AppendMustNull()
			continue
		}
		rs.AppendMustValue(pat.match(v1))
	}
	return nil
}

// asciiSegmentsShort reports whether the one-pass searches take the pattern:
// every segment has at most 9 bytes, so that their words cover a row. Longer
// segments keep main's code.
func asciiSegmentsShort(segs []asciiSegment) bool {
	for i := range segs {
		if len(segs[i].needle) > 9 {
			return false
		}
	}
	return true
}
