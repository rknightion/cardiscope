// SPDX-License-Identifier: Apache-2.0

package history

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/klauspost/compress/s2"

	"github.com/rknightion/cardiscope/internal/pipeline"
)

// A per-spool block index lets a history query decode only the parts of a
// live or pending spool that hold its metrics (#110). The spool writer groups
// each batch's series by metric name, so a metric's frames from one batch are
// one contiguous run of the decoded stream, and it flushes an s2 chunk before
// a frame would carry the open chunk past spoolS2BlockSize, so every chunk
// starts on a frame boundary at a known compressed and decoded offset. The
// index records, per metric, its runs (decoded byte ranges) and a small bloom
// filter over the label names its series carry; per spool, the offsets where
// chunks start. A query whose matchers name metrics, or require a label only
// some metrics carry, reads just those runs; any other query, a query that
// selects more than half the spool, and a spool whose index outgrew its cap
// scan the whole spool as before. The spool file format and the seal output
// do not change: the seal still decodes the whole stream.

const (
	// spoolIndexBytesPerSeries scales the per-spool index cap with
	// -max-series (8 MiB at 1M); spoolIndexMinBytes is its floor.
	spoolIndexBytesPerSeries = 8
	spoolIndexMinBytes       = 1 << 20

	spoolRunBytes       = int64(unsafe.Sizeof(spoolRun{}))
	spoolBlockMarkBytes = int64(unsafe.Sizeof(spoolBlockMark{}))
	// spoolIndexMetricBytes estimates one metric's fixed cost: its map slot
	// (key header, pointer and bucket overhead) and its entry, before the
	// cloned name bytes and the runs.
	spoolIndexMetricBytes = int64(unsafe.Sizeof("")+unsafe.Sizeof((*spoolMetricIndex)(nil))+unsafe.Sizeof(spoolMetricIndex{})) + 16

	// spoolIndexFullScanShare: a plan that would read more than
	// 1/spoolIndexFullScanShare of the decoded spool scans it whole instead.
	spoolIndexFullScanShare = 2
)

// spoolIndexMaxBytes is the RAM one spool's index may account before it is
// dropped and queries over that spool fall back to a full scan.
func spoolIndexMaxBytes(maxSeries int) int64 {
	return max(spoolIndexMinBytes, spoolIndexBytesPerSeries*int64(max(maxSeries, 0)))
}

// spoolBlockMark is where one s2 chunk starts: its compressed file offset
// and the decoded stream offset of its first byte, always a frame boundary.
type spoolBlockMark struct {
	comp    int64
	decoded int64
}

// spoolRun is one contiguous decoded range [start, end) of whole frames that
// all belong to one metric's series.
type spoolRun struct {
	start uint32
	end   uint32
}

// spoolLabelBloom is a 256-bit, two-probe bloom filter over label names.
type spoolLabelBloom [4]uint64

// labelNameHash is 64-bit FNV-1a, so the probes do not depend on a process
// seed.
func labelNameHash(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func (b *spoolLabelBloom) add(name string) {
	h := labelNameHash(name)
	p1, p2 := h&255, (h>>32)&255
	b[p1>>6] |= 1 << (p1 & 63)
	b[p2>>6] |= 1 << (p2 & 63)
}

func (b *spoolLabelBloom) mayHave(name string) bool {
	h := labelNameHash(name)
	p1, p2 := h&255, (h>>32)&255
	return b[p1>>6]&(1<<(p1&63)) != 0 && b[p2>>6]&(1<<(p2&63)) != 0
}

func (b *spoolLabelBloom) or(o *spoolLabelBloom) {
	for i := range b {
		b[i] |= o[i]
	}
}

// spoolMetricIndex is one metric's runs, in ascending order, and the bloom
// filter of the label names its series carry.
type spoolMetricIndex struct {
	runs  []spoolRun
	names spoolLabelBloom
}

// spoolIndex is the index of one spool. The writer adds to it once per
// batch under mu, after the batch is flushed; queries read it under mu.RLock
// and use only the runs that start before their snapshot's decoded offset,
// cut at that offset.
type spoolIndex struct {
	limit int64
	bytes atomic.Int64

	mu      sync.RWMutex
	dropped bool
	blocks  []spoolBlockMark
	metrics map[string]*spoolMetricIndex
}

func newSpoolIndex(limit int64) *spoolIndex {
	idx := &spoolIndex{
		limit:   limit,
		blocks:  make([]spoolBlockMark, 1, 64),
		metrics: make(map[string]*spoolMetricIndex),
	}
	idx.bytes.Store(int64(cap(idx.blocks)) * spoolBlockMarkBytes)
	return idx
}

// ramBytes is the index's accounted RAM.
func (idx *spoolIndex) ramBytes() int64 {
	if idx == nil {
		return 0
	}
	return idx.bytes.Load()
}

// pendingSpoolRun is one run the writer has finished but not yet published.
type pendingSpoolRun struct {
	metric string
	start  int64
	end    int64
	names  spoolLabelBloom
}

// spoolIndexWriter collects one batch's runs and chunk marks on the writer
// side (under the store's metaMu) and publishes them to the index in one
// step once the batch is flushed.
type spoolIndexWriter struct {
	idx      *spoolIndex
	overflow bool

	inRun     bool
	runMetric string
	runStart  int64
	runNames  spoolLabelBloom

	lastMark int64
	runs     []pendingSpoolRun
	marks    []spoolBlockMark
}

// beginSeries starts metric's run at decoded offset at, ending any run of
// another metric there.
func (w *spoolIndexWriter) beginSeries(metric string, at int64) {
	if w.inRun && w.runMetric == metric {
		return
	}
	w.endRun(at)
	w.inRun = true
	w.runMetric = metric
	w.runStart = at
	w.runNames = spoolLabelBloom{}
}

// addSeriesLabels records the label names of a series the run defines.
func (w *spoolIndexWriter) addSeriesLabels(ls []pipeline.LabelPair) {
	for _, lp := range ls {
		w.runNames.add(lp.Name)
	}
}

// endRun closes the open run at decoded offset at.
func (w *spoolIndexWriter) endRun(at int64) {
	if !w.inRun {
		return
	}
	w.inRun = false
	if at <= w.runStart {
		return
	}
	if at > math.MaxUint32 {
		w.overflow = true
		return
	}
	w.runs = append(w.runs, pendingSpoolRun{metric: w.runMetric, start: w.runStart, end: at, names: w.runNames})
}

// mark records that an s2 chunk starts at (comp, decoded).
func (w *spoolIndexWriter) mark(comp, decoded int64) {
	if decoded <= w.lastMark {
		return
	}
	w.lastMark = decoded
	w.marks = append(w.marks, spoolBlockMark{comp: comp, decoded: decoded})
}

// discard drops what the current batch collected; nothing of it is
// published. It runs when a batch wrote no frame, or failed and broke the
// spool (which then takes no more writes).
func (w *spoolIndexWriter) discard() {
	w.inRun = false
	w.runMetric = ""
	clear(w.runs)
	w.runs = w.runs[:0]
	w.marks = w.marks[:0]
}

// publish adds the batch's runs and marks to the index. An index that would
// pass its cap, or whose offsets no longer fit uint32, is dropped: from then
// on every query scans this spool whole.
func (w *spoolIndexWriter) publish() {
	idx := w.idx
	if idx == nil {
		return
	}
	defer func() {
		clear(w.runs)
		w.runs = w.runs[:0]
		w.marks = w.marks[:0]
	}()

	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.dropped {
		return
	}
	if w.overflow {
		idx.dropLocked()
		return
	}
	bytes := idx.bytes.Load()
	if len(w.marks) > 0 {
		before := cap(idx.blocks)
		idx.blocks = append(idx.blocks, w.marks...)
		bytes += int64(cap(idx.blocks)-before) * spoolBlockMarkBytes
	}
	for i := range w.runs {
		r := &w.runs[i]
		e := idx.metrics[r.metric]
		if e == nil {
			e = &spoolMetricIndex{}
			idx.metrics[strings.Clone(r.metric)] = e
			bytes += spoolIndexMetricBytes + int64(len(r.metric))
		}
		e.names.or(&r.names)
		run := spoolRun{start: uint32(r.start), end: uint32(r.end)} //nolint:gosec // endRun bounds both by math.MaxUint32
		if n := len(e.runs); n > 0 && e.runs[n-1].end == run.start {
			e.runs[n-1].end = run.end
			continue
		}
		before := cap(e.runs)
		e.runs = append(e.runs, run)
		bytes += int64(cap(e.runs)-before) * spoolRunBytes
	}
	if bytes > idx.limit {
		idx.dropLocked()
		return
	}
	idx.bytes.Store(bytes)
}

func (idx *spoolIndex) dropLocked() {
	idx.dropped = true
	idx.blocks = nil
	idx.metrics = nil
	idx.bytes.Store(0)
}

// spoolReadPlan is the part of one spool a filtered scan reads: runs in
// ascending order (a copy charged to the scan) and the chunk marks to seek by
// (shared and read only: the writer only appends to them).
type spoolReadPlan struct {
	runs   []spoolRun
	blocks []spoolBlockMark
}

// plan returns the runs a scan with matchers cm must read from a spool
// published up to decoded offset decodedLimit, and false when the scan must
// read the whole spool instead.
func (idx *spoolIndex) plan(cm *compiledMatcherSet, decodedLimit int64, res *poolReservation) (spoolReadPlan, bool, error) {
	if idx == nil || cm == nil {
		return spoolReadPlan{}, false, nil
	}
	if !cm.hasExactMetric && len(cm.nameMatchers) == 0 && !cm.hasPositiveMatchers {
		// Nothing narrows the metrics: every run would be read.
		return spoolReadPlan{}, false, nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if idx.dropped {
		return spoolReadPlan{}, false, nil
	}

	mayMatch := func(e *spoolMetricIndex) bool {
		for _, m := range cm.positiveNonName {
			if !e.names.mayHave(m.name) {
				return false
			}
		}
		return true
	}
	// A query uses the runs that start before its snapshot's decoded
	// offset, the last one cut at that offset: the writer may have extended
	// it since (publish merges a run that continues the previous one), and
	// the offset is a batch end, so the cut falls on a frame boundary.
	published := func(e *spoolMetricIndex) []spoolRun {
		n := sort.Search(len(e.runs), func(i int) bool { return int64(e.runs[i].start) >= decodedLimit })
		return e.runs[:n]
	}
	runEnd := func(r spoolRun) uint32 {
		if int64(r.end) > decodedLimit {
			return uint32(decodedLimit) //nolint:gosec // decodedLimit > r.start, a uint32
		}
		return r.end
	}

	var picked [][]spoolRun
	if cm.hasExactMetric {
		if e := idx.metrics[cm.exactMetric]; e != nil && mayMatch(e) {
			picked = append(picked, published(e))
		}
	} else {
		for name, e := range idx.metrics {
			if cm.matchesMetricName(name) && mayMatch(e) {
				if err := res.reserve(int64(unsafe.Sizeof([]spoolRun(nil)))); err != nil {
					return spoolReadPlan{}, false, err
				}
				picked = append(picked, published(e))
			}
		}
	}

	var count, bytes int64
	for _, runs := range picked {
		count += int64(len(runs))
		for _, r := range runs {
			bytes += int64(runEnd(r) - r.start)
		}
	}
	if bytes*spoolIndexFullScanShare > decodedLimit {
		return spoolReadPlan{}, false, nil
	}
	if count == 0 {
		return spoolReadPlan{}, true, nil
	}
	if err := res.reserve(count * spoolRunBytes); err != nil {
		return spoolReadPlan{}, false, err
	}
	out := make([]spoolRun, 0, count)
	for _, runs := range picked {
		for _, r := range runs {
			out = append(out, spoolRun{start: r.start, end: runEnd(r)})
		}
	}
	if len(picked) > 1 {
		slices.SortFunc(out, func(a, b spoolRun) int { return cmp.Compare(a.start, b.start) })
	}
	return spoolReadPlan{runs: out, blocks: idx.blocks}, true, nil
}

// spoolRunSkipMax is the largest forward gap a run reader skips within its
// open s2 stream rather than seeking to the next run's chunk.
const spoolRunSkipMax = spoolS2BlockSize

// spoolRunReader yields the decoded bytes of plan's runs, in order, as one
// frame stream: each run holds whole frames, and every series a run's frames
// refer to is defined in that run or an earlier run of the same metric.
type spoolRunReader struct {
	f      io.ReaderAt
	limit  int64
	blocks []spoolBlockMark
	runs   []spoolRun
	next   int
	s2r    *s2.Reader
	at     int64
	open   bool
	left   int64
}

func newSpoolRunReader(f io.ReaderAt, publishedOffset int64, plan spoolReadPlan) *spoolRunReader {
	return &spoolRunReader{
		f:      f,
		limit:  publishedOffset,
		blocks: plan.blocks,
		runs:   plan.runs,
		s2r:    s2.NewReader(nil, s2.ReaderIgnoreStreamIdentifier(), s2.ReaderMaxBlockSize(spoolS2BlockSize)),
	}
}

func (r *spoolRunReader) seek(to int64) error {
	b := sort.Search(len(r.blocks), func(i int) bool { return r.blocks[i].decoded > to }) - 1
	if b < 0 || r.blocks[b].comp > r.limit {
		return fmt.Errorf("%w: spool run at %d has no chunk mark", errCorruptSpool, to)
	}
	m := r.blocks[b]
	r.s2r.Reset(io.NewSectionReader(r.f, m.comp, r.limit-m.comp))
	r.at = m.decoded
	r.open = true
	return nil
}

func (r *spoolRunReader) Read(p []byte) (int, error) {
	for r.left == 0 {
		if r.next >= len(r.runs) {
			return 0, io.EOF
		}
		run := r.runs[r.next]
		r.next++
		start := int64(run.start)
		if !r.open || start < r.at || start-r.at > spoolRunSkipMax {
			if err := r.seek(start); err != nil {
				return 0, err
			}
		}
		if gap := start - r.at; gap > 0 {
			if err := r.s2r.Skip(gap); err != nil {
				return 0, fmt.Errorf("%w: skip to spool run: %w", errCorruptSpool, err)
			}
			r.at = start
		}
		r.left = int64(run.end) - start
	}
	if int64(len(p)) > r.left {
		p = p[:r.left]
	}
	n, err := r.s2r.Read(p)
	r.at += int64(n)
	r.left -= int64(n)
	if err != nil {
		if errors.Is(err, io.EOF) {
			if r.left > 0 {
				return n, io.ErrUnexpectedEOF
			}
			return n, nil
		}
		return n, fmt.Errorf("%w: read spool run: %w", errCorruptSpool, err)
	}
	return n, nil
}
