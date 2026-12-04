// SPDX-License-Identifier: Apache-2.0

package query

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/limit"
)

const iterCtxCheckInterval = 64

// closableIterator is implemented by our chunkenc.Iterator types so Querier
// can deterministically release any still-held BytePool ChunkSlice leases on
// Close() or iterator reuse.
type closableIterator interface {
	chunkenc.Iterator
	close()
}

func countIntHistogramBuckets(h *histogram.Histogram) int64 {
	if h == nil {
		return 0
	}
	n := int64(len(h.PositiveBuckets) + len(h.NegativeBuckets))
	if h.UsesCustomBuckets() {
		if c := int64(len(h.CustomValues)); c > n {
			n = c
		}
		if n == 0 {
			n = 1
		}
		return n
	}
	return n + 1 // include zero bucket
}

func countFloatHistogramBuckets(h *histogram.FloatHistogram) int64 {
	if h == nil {
		return 0
	}
	n := int64(len(h.PositiveBuckets) + len(h.NegativeBuckets))
	if h.UsesCustomBuckets() {
		if c := int64(len(h.CustomValues)); c > n {
			n = c
		}
		if n == 0 {
			n = 1
		}
		return n
	}
	return n + 1 // include zero bucket
}

type chunkCursor struct {
	chunkIdx   int
	segmentSeq uint64
	it         chunkenc.Iterator

	valid bool
	vt    chunkenc.ValueType
	ts    int64
	st    int64
	f     float64
	h     *histogram.Histogram
	fh    *histogram.FloatHistogram
}

func (c *chunkCursor) loadCurrent(
	vt chunkenc.ValueType,
	maxt int64,
	bucketCount *atomic.Int64,
	maxBuckets int64,
) error {
	if vt == chunkenc.ValNone {
		c.valid = false
		if err := c.it.Err(); err != nil {
			return err
		}
		return nil
	}
	switch vt {
	case chunkenc.ValFloat:
		t, v := c.it.At()
		if t > maxt {
			c.valid = false
			return nil
		}
		c.valid = true
		c.vt = chunkenc.ValFloat
		c.ts = t
		c.st = c.it.AtST()
		c.f = v
		return nil

	case chunkenc.ValHistogram:
		t, h := c.it.AtHistogram(c.h)
		if t > maxt {
			c.valid = false
			return nil
		}
		if h == nil {
			c.valid = false
			return newError(ErrExecution, "query execution failed")
		}
		c.h = h
		if bucketCount != nil && maxBuckets > 0 {
			if bucketCount.Add(countIntHistogramBuckets(h)) > maxBuckets {
				c.valid = false
				return newError(ErrLimitExceeded, "query histogram bucket limit exceeded")
			}
		}
		c.valid = true
		c.vt = chunkenc.ValHistogram
		c.ts = t
		c.st = c.it.AtST()
		return nil

	case chunkenc.ValFloatHistogram:
		t, fh := c.it.AtFloatHistogram(c.fh)
		if t > maxt {
			c.valid = false
			return nil
		}
		if fh == nil {
			c.valid = false
			return newError(ErrExecution, "query execution failed")
		}
		c.fh = fh
		if bucketCount != nil && maxBuckets > 0 {
			if bucketCount.Add(countFloatHistogramBuckets(fh)) > maxBuckets {
				c.valid = false
				return newError(ErrLimitExceeded, "query histogram bucket limit exceeded")
			}
		}
		c.valid = true
		c.vt = chunkenc.ValFloatHistogram
		c.ts = t
		c.st = c.it.AtST()
		return nil

	default:
		c.valid = false
		return newError(ErrExecution, "query execution failed")
	}
}

func (c *chunkCursor) next(maxt int64, bucketCount *atomic.Int64, maxBuckets int64) error {
	return c.loadCurrent(c.it.Next(), maxt, bucketCount, maxBuckets)
}

func (c *chunkCursor) seek(t, maxt int64, bucketCount *atomic.Int64, maxBuckets int64) error {
	return c.loadCurrent(c.it.Seek(t), maxt, bucketCount, maxBuckets)
}

// chunkStreamIterator merges all ChunkSlices of one pre-rule series inside
// [mint, maxt] in strictly increasing timestamp order, resolving identical
// timestamps by highest SegmentSeq (last-write-wins across sealed segments and
// spools, including float-vs-histogram ties and StaleNaN), while enforcing
// context cancellation and the per-query native histogram bucket budget.
type chunkStreamIterator struct {
	ctx         context.Context
	snap        *history.ReadSnapshot
	ref         history.ChunkRef
	mem         *limit.BytePool
	sessionID   string
	mint        int64
	maxt        int64
	bucketCount *atomic.Int64
	maxBuckets  int64

	initialised bool
	started     bool
	exhausted   bool
	err         error
	steps       int

	chunksMu sync.Mutex
	chunks   []history.ChunkSlice

	overlapping    bool
	seqIdx         int
	seqCur         chunkCursor
	seqNeedAdvance bool
	cursors        []chunkCursor

	// Current yielded sample.
	curVT chunkenc.ValueType
	curT  int64
	curST int64
	curF  float64
	curH  *histogram.Histogram
	curFH *histogram.FloatHistogram
}

func newChunkStreamIterator(
	ctx context.Context,
	snap *history.ReadSnapshot,
	ref history.ChunkRef,
	mem *limit.BytePool,
	sessionID string,
	mint, maxt int64,
	bucketCount *atomic.Int64,
	maxBuckets int64,
) *chunkStreamIterator {
	return &chunkStreamIterator{
		ctx:         ctx,
		snap:        snap,
		ref:         ref,
		mem:         mem,
		sessionID:   sessionID,
		mint:        mint,
		maxt:        maxt,
		bucketCount: bucketCount,
		maxBuckets:  maxBuckets,
	}
}

func (it *chunkStreamIterator) close() {
	it.chunksMu.Lock()
	chunks := it.chunks
	it.chunks = nil
	it.chunksMu.Unlock()

	for i := range chunks {
		if chunks[i].Release != nil {
			chunks[i].Release()
			chunks[i].Release = nil
		}
	}
	it.cursors = nil
	it.seqCur.it = nil
	it.seqCur.valid = false
	it.exhausted = true
}

func (it *chunkStreamIterator) releaseChunkAt(idx int) {
	it.chunksMu.Lock()
	if idx >= 0 && idx < len(it.chunks) && it.chunks[idx].Release != nil {
		rel := it.chunks[idx].Release
		it.chunks[idx].Release = nil
		it.chunksMu.Unlock()
		rel()
		return
	}
	it.chunksMu.Unlock()
}

func (it *chunkStreamIterator) fail(err error) chunkenc.ValueType {
	it.err = err
	it.curVT = chunkenc.ValNone
	it.close()
	return chunkenc.ValNone
}

func (it *chunkStreamIterator) checkGuards() error {
	if it.steps%iterCtxCheckInterval == 0 {
		if err := it.ctx.Err(); err != nil {
			return err
		}
	}
	it.steps++
	if it.bucketCount != nil && it.maxBuckets > 0 && it.bucketCount.Load() > it.maxBuckets {
		return newError(ErrLimitExceeded, "query histogram bucket limit exceeded")
	}
	return nil
}

func (it *chunkStreamIterator) init(firstTarget int64) error {
	it.initialised = true
	if it.maxt < it.mint || firstTarget > it.maxt {
		it.exhausted = true
		return nil
	}
	if err := it.ctx.Err(); err != nil {
		return err
	}
	if it.bucketCount != nil && it.maxBuckets > 0 && it.bucketCount.Load() > it.maxBuckets {
		return newError(ErrLimitExceeded, "query histogram bucket limit exceeded")
	}

	rawChunks, err := it.snap.ReadChunks(it.ctx, it.ref, it.mem, it.sessionID)
	if err != nil {
		return err
	}
	it.chunksMu.Lock()
	it.chunks = rawChunks
	it.chunksMu.Unlock()

	if len(rawChunks) == 0 {
		it.exhausted = true
		return nil
	}

	it.overlapping = false
	for i := 1; i < len(rawChunks); i++ {
		if rawChunks[i].MinTS <= rawChunks[i-1].MaxTS {
			it.overlapping = true
			break
		}
	}

	if !it.overlapping {
		it.seqIdx = 0
		return it.openNextSeqChunk(firstTarget)
	}

	// Overlapping mode: open cursors for chunks overlapping [firstTarget, maxt].
	it.cursors = make([]chunkCursor, 0, len(rawChunks))
	for i := range rawChunks {
		cs := &rawChunks[i]
		if cs.MaxTS < firstTarget || cs.MinTS > it.maxt {
			it.releaseChunkAt(i)
			continue
		}
		chk, err := chunkenc.FromData(cs.Encoding, cs.Data)
		if err != nil {
			return newError(ErrExecution, "query execution failed")
		}
		cur := chunkCursor{
			chunkIdx:   i,
			segmentSeq: cs.SegmentSeq,
			it:         chk.Iterator(nil),
		}
		if err := cur.seek(firstTarget, it.maxt, it.bucketCount, it.maxBuckets); err != nil {
			return err
		}
		if cur.valid {
			it.cursors = append(it.cursors, cur)
		} else {
			it.releaseChunkAt(i)
		}
	}
	if len(it.cursors) == 0 {
		it.close()
	}
	return nil
}

func (it *chunkStreamIterator) openNextSeqChunk(target int64) error {
	for it.seqIdx < len(it.chunks) {
		cs := &it.chunks[it.seqIdx]
		if cs.MaxTS < target {
			it.releaseChunkAt(it.seqIdx)
			it.seqIdx++
			continue
		}
		if cs.MinTS > it.maxt {
			it.close()
			return nil
		}
		chk, err := chunkenc.FromData(cs.Encoding, cs.Data)
		if err != nil {
			return newError(ErrExecution, "query execution failed")
		}
		it.seqCur.chunkIdx = it.seqIdx
		it.seqCur.segmentSeq = cs.SegmentSeq
		it.seqCur.it = chk.Iterator(it.seqCur.it)
		if err := it.seqCur.seek(target, it.maxt, it.bucketCount, it.maxBuckets); err != nil {
			return err
		}
		if it.seqCur.valid {
			return nil
		}
		it.releaseChunkAt(it.seqIdx)
		it.seqIdx++
	}
	it.close()
	return nil
}

func (it *chunkStreamIterator) copyFromCursor(c *chunkCursor) {
	it.curVT = c.vt
	it.curT = c.ts
	it.curST = c.st
	switch c.vt {
	case chunkenc.ValFloat:
		it.curF = c.f
	case chunkenc.ValHistogram:
		if it.curH == nil {
			it.curH = c.h.Copy()
		} else {
			c.h.CopyTo(it.curH)
		}
	case chunkenc.ValFloatHistogram:
		if it.curFH == nil {
			it.curFH = c.fh.Copy()
		} else {
			c.fh.CopyTo(it.curFH)
		}
	}
}

func (it *chunkStreamIterator) Next() chunkenc.ValueType {
	if it.exhausted {
		return chunkenc.ValNone
	}
	if err := it.checkGuards(); err != nil {
		return it.fail(err)
	}
	if !it.initialised {
		if err := it.init(it.mint); err != nil {
			return it.fail(err)
		}
		if it.exhausted {
			return chunkenc.ValNone
		}
	}

	if !it.overlapping {
		if it.seqNeedAdvance {
			if err := it.seqCur.next(it.maxt, it.bucketCount, it.maxBuckets); err != nil {
				return it.fail(err)
			}
			if !it.seqCur.valid {
				it.releaseChunkAt(it.seqIdx)
				it.seqIdx++
				if err := it.openNextSeqChunk(it.mint); err != nil {
					return it.fail(err)
				}
			}
		}
		if !it.seqCur.valid {
			it.close()
			return chunkenc.ValNone
		}
		it.started = true
		it.seqNeedAdvance = true
		it.copyFromCursor(&it.seqCur)
		return it.curVT
	}

	return it.nextOverlap()
}

func (it *chunkStreamIterator) nextOverlap() chunkenc.ValueType {
	winIdx := -1
	var minTS int64
	var bestSeq uint64
	for i := range it.cursors {
		c := &it.cursors[i]
		if !c.valid {
			continue
		}
		if winIdx < 0 || c.ts < minTS || (c.ts == minTS && c.segmentSeq > bestSeq) {
			winIdx = i
			minTS = c.ts
			bestSeq = c.segmentSeq
		}
	}
	if winIdx < 0 {
		it.close()
		return chunkenc.ValNone
	}

	it.started = true
	it.copyFromCursor(&it.cursors[winIdx])

	// Advance every cursor positioned at minTS (deduplicating identical timestamps).
	live := 0
	for i := range it.cursors {
		c := &it.cursors[i]
		if c.valid && c.ts == minTS {
			if err := c.next(it.maxt, it.bucketCount, it.maxBuckets); err != nil {
				return it.fail(err)
			}
			if !c.valid {
				it.releaseChunkAt(c.chunkIdx)
				continue
			}
		}
		if c.valid {
			if live != i {
				it.cursors[live] = *c
			}
			live++
		}
	}
	it.cursors = it.cursors[:live]
	return it.curVT
}

// timestampMs aliases int64 for chunkenc.Iterator.Seek so go vet's stdmethods
// analyzer does not mistake Prometheus's Seek(int64) chunkenc.ValueType for
// io.Seeker.Seek(int64, int) (int64, error).
type timestampMs = int64

func (it *chunkStreamIterator) Seek(t timestampMs) chunkenc.ValueType {
	if it.exhausted {
		return chunkenc.ValNone
	}
	if t < it.mint {
		t = it.mint
	}
	if it.started && it.curVT != chunkenc.ValNone && it.curT >= t {
		return it.curVT
	}
	if err := it.checkGuards(); err != nil {
		return it.fail(err)
	}
	if !it.initialised {
		if err := it.init(t); err != nil {
			return it.fail(err)
		}
		if it.exhausted {
			return chunkenc.ValNone
		}
		it.seqNeedAdvance = false
		return it.Next()
	}

	if !it.overlapping {
		if it.seqCur.valid && it.seqCur.ts < t {
			if it.chunks[it.seqIdx].MaxTS < t {
				it.releaseChunkAt(it.seqIdx)
				it.seqIdx++
				if err := it.openNextSeqChunk(t); err != nil {
					return it.fail(err)
				}
			} else {
				if err := it.seqCur.seek(t, it.maxt, it.bucketCount, it.maxBuckets); err != nil {
					return it.fail(err)
				}
				if !it.seqCur.valid {
					it.releaseChunkAt(it.seqIdx)
					it.seqIdx++
					if err := it.openNextSeqChunk(t); err != nil {
						return it.fail(err)
					}
				}
			}
		}
		if it.exhausted {
			return chunkenc.ValNone
		}
		it.seqNeedAdvance = false
		return it.Next()
	}

	// Overlapping mode: seek any cursor currently below t.
	live := 0
	for i := range it.cursors {
		c := &it.cursors[i]
		if c.valid && c.ts < t {
			if err := c.seek(t, it.maxt, it.bucketCount, it.maxBuckets); err != nil {
				return it.fail(err)
			}
			if !c.valid {
				it.releaseChunkAt(c.chunkIdx)
				continue
			}
		}
		if c.valid {
			if live != i {
				it.cursors[live] = *c
			}
			live++
		}
	}
	it.cursors = it.cursors[:live]
	return it.nextOverlap()
}

func (it *chunkStreamIterator) At() (int64, float64) {
	return it.curT, it.curF
}

func (it *chunkStreamIterator) AtHistogram(dst *histogram.Histogram) (int64, *histogram.Histogram) {
	if it.curH == nil {
		return it.curT, nil
	}
	if dst == nil {
		return it.curT, it.curH.Copy()
	}
	it.curH.CopyTo(dst)
	return it.curT, dst
}

func (it *chunkStreamIterator) AtFloatHistogram(dst *histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	if it.curVT == chunkenc.ValHistogram {
		if it.curH == nil {
			return it.curT, nil
		}
		return it.curT, it.curH.ToFloat(dst)
	}
	if it.curFH == nil {
		return it.curT, nil
	}
	if dst == nil {
		return it.curT, it.curFH.Copy()
	}
	it.curFH.CopyTo(dst)
	return it.curT, dst
}

func (it *chunkStreamIterator) AtT() int64 {
	return it.curT
}

func (it *chunkStreamIterator) AtST() int64 {
	return it.curST
}

func (it *chunkStreamIterator) Err() error {
	return it.err
}

// --- Post-rule Collapse Merge Iterator ---

type collapseHeapItem struct {
	rank int
	it   *chunkStreamIterator
	vt   chunkenc.ValueType
	ts   int64
}

// collapseMergeIterator k-way merges K >= 2 collapsed pre-rule series sorted
// by ascending pre-rule canonical label string (rank 0 is lexicographically
// smallest and wins on identical timestamps).
type collapseMergeIterator struct {
	ctx   context.Context
	iters []*chunkStreamIterator
	heap  []collapseHeapItem

	initialised bool
	started     bool
	exhausted   bool
	err         error
	steps       int

	curVT chunkenc.ValueType
	curT  int64
	curST int64
	curF  float64
	curH  *histogram.Histogram
	curFH *histogram.FloatHistogram
}

func newCollapseMergeIterator(ctx context.Context, iters []*chunkStreamIterator) *collapseMergeIterator {
	return &collapseMergeIterator{
		ctx:   ctx,
		iters: iters,
	}
}

func (m *collapseMergeIterator) close() {
	for _, sub := range m.iters {
		if sub != nil {
			sub.close()
		}
	}
	m.heap = nil
	m.exhausted = true
}

func (m *collapseMergeIterator) fail(err error) chunkenc.ValueType {
	m.err = err
	m.curVT = chunkenc.ValNone
	m.close()
	return chunkenc.ValNone
}

func (m *collapseMergeIterator) heapLess(i, j int) bool {
	if m.heap[i].ts != m.heap[j].ts {
		return m.heap[i].ts < m.heap[j].ts
	}
	return m.heap[i].rank < m.heap[j].rank
}

func (m *collapseMergeIterator) heapPush(item collapseHeapItem) {
	m.heap = append(m.heap, item)
	m.siftUp(len(m.heap) - 1)
}

func (m *collapseMergeIterator) heapPop() collapseHeapItem {
	top := m.heap[0]
	last := len(m.heap) - 1
	m.heap[0] = m.heap[last]
	m.heap[last] = collapseHeapItem{}
	m.heap = m.heap[:last]
	if len(m.heap) > 0 {
		m.siftDown(0)
	}
	return top
}

func (m *collapseMergeIterator) siftUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !m.heapLess(i, p) {
			break
		}
		m.heap[i], m.heap[p] = m.heap[p], m.heap[i]
		i = p
	}
}

func (m *collapseMergeIterator) siftDown(i int) {
	n := len(m.heap)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		smallest := l
		if r := l + 1; r < n && m.heapLess(r, l) {
			smallest = r
		}
		if !m.heapLess(smallest, i) {
			break
		}
		m.heap[i], m.heap[smallest] = m.heap[smallest], m.heap[i]
		i = smallest
	}
}

func (m *collapseMergeIterator) init(firstTarget int64, useSeek bool) error {
	m.initialised = true
	m.heap = make([]collapseHeapItem, 0, len(m.iters))
	for rank, sub := range m.iters {
		if err := m.ctx.Err(); err != nil {
			return err
		}
		var vt chunkenc.ValueType
		if useSeek {
			vt = sub.Seek(firstTarget)
		} else {
			vt = sub.Next()
		}
		if vt == chunkenc.ValNone {
			if err := sub.Err(); err != nil {
				return err
			}
			sub.close()
			continue
		}
		m.heapPush(collapseHeapItem{
			rank: rank,
			it:   sub,
			vt:   vt,
			ts:   sub.AtT(),
		})
	}
	if len(m.heap) == 0 {
		m.close()
	}
	return nil
}

func (m *collapseMergeIterator) captureFromSub(sub *chunkStreamIterator, vt chunkenc.ValueType) {
	m.curVT = vt
	m.curT = sub.AtT()
	m.curST = sub.AtST()
	switch vt {
	case chunkenc.ValFloat:
		_, m.curF = sub.At()
	case chunkenc.ValHistogram:
		_, m.curH = sub.AtHistogram(m.curH)
	case chunkenc.ValFloatHistogram:
		_, m.curFH = sub.AtFloatHistogram(m.curFH)
	}
}

func (m *collapseMergeIterator) Next() chunkenc.ValueType {
	if m.exhausted {
		return chunkenc.ValNone
	}
	if m.steps%iterCtxCheckInterval == 0 {
		if err := m.ctx.Err(); err != nil {
			return m.fail(err)
		}
	}
	m.steps++

	if !m.initialised {
		if err := m.init(0, false); err != nil {
			return m.fail(err)
		}
		if m.exhausted {
			return chunkenc.ValNone
		}
	}
	if len(m.heap) == 0 {
		m.close()
		return chunkenc.ValNone
	}

	top := m.heapPop()
	minTS := top.ts
	m.started = true
	m.captureFromSub(top.it, top.vt)

	// Advance winner and every tied contributor at minTS.
	if vt := top.it.Next(); vt != chunkenc.ValNone {
		top.vt = vt
		top.ts = top.it.AtT()
		m.heapPush(top)
	} else if err := top.it.Err(); err != nil {
		return m.fail(err)
	} else {
		top.it.close()
	}

	for len(m.heap) > 0 && m.heap[0].ts == minTS {
		tied := m.heapPop()
		if vt := tied.it.Next(); vt != chunkenc.ValNone {
			tied.vt = vt
			tied.ts = tied.it.AtT()
			m.heapPush(tied)
		} else if err := tied.it.Err(); err != nil {
			return m.fail(err)
		} else {
			tied.it.close()
		}
	}

	return m.curVT
}

func (m *collapseMergeIterator) Seek(t timestampMs) chunkenc.ValueType {
	if m.exhausted {
		return chunkenc.ValNone
	}
	if m.started && m.curVT != chunkenc.ValNone && m.curT >= t {
		return m.curVT
	}
	if m.steps%iterCtxCheckInterval == 0 {
		if err := m.ctx.Err(); err != nil {
			return m.fail(err)
		}
	}
	m.steps++

	if !m.initialised {
		if err := m.init(t, true); err != nil {
			return m.fail(err)
		}
		if m.exhausted {
			return chunkenc.ValNone
		}
		return m.Next()
	}

	for len(m.heap) > 0 && m.heap[0].ts < t {
		item := m.heapPop()
		if vt := item.it.Seek(t); vt != chunkenc.ValNone {
			item.vt = vt
			item.ts = item.it.AtT()
			m.heapPush(item)
		} else if err := item.it.Err(); err != nil {
			return m.fail(err)
		} else {
			item.it.close()
		}
	}
	return m.Next()
}

func (m *collapseMergeIterator) At() (int64, float64) {
	return m.curT, m.curF
}

func (m *collapseMergeIterator) AtHistogram(dst *histogram.Histogram) (int64, *histogram.Histogram) {
	if m.curH == nil {
		return m.curT, nil
	}
	if dst == nil {
		return m.curT, m.curH.Copy()
	}
	m.curH.CopyTo(dst)
	return m.curT, dst
}

func (m *collapseMergeIterator) AtFloatHistogram(dst *histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	if m.curVT == chunkenc.ValHistogram {
		if m.curH == nil {
			return m.curT, nil
		}
		return m.curT, m.curH.ToFloat(dst)
	}
	if m.curFH == nil {
		return m.curT, nil
	}
	if dst == nil {
		return m.curT, m.curFH.Copy()
	}
	m.curFH.CopyTo(dst)
	return m.curT, dst
}

func (m *collapseMergeIterator) AtT() int64 {
	return m.curT
}

func (m *collapseMergeIterator) AtST() int64 {
	return m.curST
}

func (m *collapseMergeIterator) Err() error {
	return m.err
}
