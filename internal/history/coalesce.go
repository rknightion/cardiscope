// SPDX-License-Identifier: Apache-2.0

package history

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const (
	segmentLevelL0 uint8 = 0
	segmentLevelL1 uint8 = 1

	coalesceMinFanIn      = 2
	coalesceMaxFanIn      = 8
	coalesceEpochGraceMs  = 30_000 // 30s grace period after (E+1)*15m
	coalesceCtxCheckEvery = 256
)

// renameCoalescedSegmentFn allows tests to inject deterministic write/rename
// errors (such as ENOSPC or EIO) during L0 -> L1 coalescing.
var renameCoalescedSegmentFn = func(root *os.Root, oldPath, newPath string) error {
	return root.Rename(oldPath, newPath)
}

// sealedSegment holds the fixed O(1) resident RAM metadata envelope for a
// single immutable L0 or L1 .csg segment owned by the workspace Store.
//
// All fields except coalescing and deleted are immutable once constructed and
// published under Store.metaMu:
//   - coalescing is read and written strictly while holding Store.metaMu.
//   - deleted is written under Store.metaMu and uses atomic.Bool so
//     background workers holding a pinned *fileRef (e.g. coalesceSegments) can
//     safely observe concurrent deletion by Store.Purge or
//     Store.Close without holding metaMu.
type sealedSegment struct {
	relPath        string
	segmentSeq     uint64
	ingestEpochID  int64
	level          uint8
	envelope       csgEnvelope
	minTS          int64
	maxTS          int64
	wallSealedAtMs int64
	file           *fileRef
	coalescing     bool
	deleted        atomic.Bool
}

func (s *sealedSegment) isDeleted() bool {
	return s.deleted.Load()
}

func (s *sealedSegment) markDeleted() {
	s.deleted.Store(true)
}

func newSealedSegmentFromMeta(meta sealedSegmentMeta, level uint8) *sealedSegment {
	return &sealedSegment{
		relPath:        meta.RelPath,
		segmentSeq:     meta.SegmentSeq,
		ingestEpochID:  meta.IngestEpochID,
		level:          level,
		envelope:       meta.Envelope,
		minTS:          meta.Envelope.minTS,
		maxTS:          meta.Envelope.maxTS,
		wallSealedAtMs: meta.WallSealedAtMs,
		file:           meta.FileRef,
	}
}

// corruptInputError tags a corrupt input .csg segment encountered during
// L0 -> L1 coalescing with its caller-supplied index and segmentSeq so the
// caller can record ObserveDiskError("read") and quarantine or drop it without
// retrying endlessly.
type corruptInputError struct {
	inputIndex int
	segmentSeq uint64
	err        error
}

func (e *corruptInputError) Error() string {
	return fmt.Sprintf("history: corrupt coalesce input index %d (seq %d): %v", e.inputIndex, e.segmentSeq, e.err)
}

func (e *corruptInputError) Unwrap() error {
	return e.err
}

func wrapCoalesceInputErr(inputIndex int, segmentSeq uint64, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, errCorruptSegment) {
		return &corruptInputError{
			inputIndex: inputIndex,
			segmentSeq: segmentSeq,
			err:        err,
		}
	}
	return err
}

// epochCloseTimeMs returns the Unix millisecond timestamp at which wall-clock
// ingest epoch E closes for L0 -> L1 coalescing: (E+1)*15m + 30s.
func epochCloseTimeMs(epochID int64) int64 {
	spanMs := config.HistoryCoalesceSpan.Milliseconds()
	if epochID >= (math.MaxInt64-coalesceEpochGraceMs)/spanMs-1 {
		return math.MaxInt64
	}
	return (epochID+1)*spanMs + coalesceEpochGraceMs
}

// isEpochClosed reports whether ingest epoch E has passed its wall-clock close
// boundary and has no active or pending spool with ingestEpochID <= E.
func isEpochClosed(epochID int64, now time.Time, hasOpenEpoch func(int64) bool) bool {
	if now.UnixMilli() < epochCloseTimeMs(epochID) {
		return false
	}
	if hasOpenEpoch != nil && hasOpenEpoch(epochID) {
		return false
	}
	return true
}

// selectCoalesceRun scans non-deleted sealed segments in ascending segmentSeq
// order and picks the earliest contiguous run of 2..8 eligible L0 segments
// belonging to a single closed wall-clock ingest epoch.
//
// L1 segments, deleted segments, already-coalescing segments, and any open or
// pending spool whose segmentSeq lies strictly between run[0].segmentSeq and a
// candidate segment's segmentSeq (reported by hasOpenSpoolBetween) all break
// contiguity so assigning L1.segmentSeq = max(input.segmentSeq) always
// preserves exact cross-segment last-write-wins order.
func selectCoalesceRun(
	segments []*sealedSegment,
	now time.Time,
	hasOpenEpoch func(epochID int64) bool,
	hasOpenSpoolBetween func(minSeq, maxSeq uint64) bool,
) []*sealedSegment {
	if len(segments) < coalesceMinFanIn {
		return nil
	}

	ordered := make([]*sealedSegment, 0, len(segments))
	for _, seg := range segments {
		if seg == nil || seg.isDeleted() {
			continue
		}
		ordered = append(ordered, seg)
	}
	if len(ordered) < coalesceMinFanIn {
		return nil
	}

	slices.SortFunc(ordered, func(a, b *sealedSegment) int {
		if c := cmp.Compare(a.segmentSeq, b.segmentSeq); c != 0 {
			return c
		}
		return strings.Compare(a.relPath, b.relPath)
	})

	for i := 0; i < len(ordered); {
		first := ordered[i]
		if first.level != segmentLevelL0 || first.coalescing || !isEpochClosed(first.ingestEpochID, now, hasOpenEpoch) {
			i++
			continue
		}

		epoch := first.ingestEpochID
		minSeq := first.segmentSeq
		j := i + 1
		for j < len(ordered) && j-i < coalesceMaxFanIn {
			cur := ordered[j]
			if cur.level != segmentLevelL0 || cur.coalescing || cur.ingestEpochID != epoch {
				break
			}
			if hasOpenSpoolBetween != nil && hasOpenSpoolBetween(minSeq, cur.segmentSeq) {
				break
			}
			j++
		}

		if j-i >= coalesceMinFanIn {
			run := make([]*sealedSegment, j-i)
			copy(run, ordered[i:j])
			return run
		}
		i = j
	}
	return nil
}

// coalesceOptions configures a single-pass streaming L0 -> L1 epoch merge.
type coalesceOptions struct {
	Root             *os.Root
	Inputs           []*sealedSegment
	DiskBudget       *diskBudget
	Evictor          *diskEvictor
	LiveRefs         *atomic.Int64
	OnZeroLive       func()
	ZstdPool         *zstdCodecPool
	MaxSegmentSeries int
	Now              func() time.Time

	// Optional csgWriter tuning overrides (zero values select defaults).
	SubBlockMaxSeries int
	SubBlockMaxBytes  int
	TOCWriteCap       int
	PostingsWriteCap  int
	FaultHooks        *StorageFaultHooks
}

type coalesceInput struct {
	origIndex int
	seg       *sealedSegment
	src       csgSegmentSource
	toc       *csgTOC
	relTOC    func()
	metricIdx int
}

// coalesceSegments performs one streaming k-way merge of 2..8 L0 .csg segments
// from the same closed ingest epoch into zero or more non-overlapping immutable
// L1 .csg segments carrying Flags=csgFlagL1 and SegmentSeq=max(input.segmentSeq).
//
// When all input L0 segments contain zero series, coalesceSegments returns
// (nil, nil); callers must treat err == nil (including len(results) == 0) as
// cleanly superseding the input run rather than leaving empty inputs in place.
//
// At most 8 input file descriptors (via segmentReader) and at most 8
// decompressed sub-indexes are resident simultaneously. On any error, all
// temporary and partial L1 outputs are aborted and unlinked via fileRef while
// all source L0 segments remain completely untouched.
func coalesceSegments(ctx context.Context, opts coalesceOptions) ([]*sealedSegment, error) {
	if opts.Root == nil {
		return nil, errors.New("history: nil os.Root for coalescing")
	}
	if len(opts.Inputs) < coalesceMinFanIn || len(opts.Inputs) > coalesceMaxFanIn {
		return nil, fmt.Errorf("history: coalesce requires %d..%d inputs, got %d", coalesceMinFanIn, coalesceMaxFanIn, len(opts.Inputs))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	zstdPool := opts.ZstdPool
	if zstdPool == nil {
		zstdPool = defaultZstdPool
	}
	maxSegSeries := opts.MaxSegmentSeries
	if maxSegSeries <= 0 {
		maxSegSeries = 2 * config.DefaultMaxSeries
	}

	inputs := make([]coalesceInput, len(opts.Inputs))
	var (
		epochID         int64
		outDir          string
		maxWallSealedMs int64
	)
	for i, seg := range opts.Inputs {
		if seg == nil || seg.relPath == "" {
			return nil, fmt.Errorf("history: invalid coalesce input at index %d", i)
		}
		if seg.isDeleted() {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("history: invalid coalesce input at index %d", i)
		}
		if seg.level != segmentLevelL0 {
			return nil, fmt.Errorf("history: coalesce input %d (seq %d) is level %d, must be L0", i, seg.segmentSeq, seg.level)
		}
		dir := sealOutputDir(seg.relPath)
		if i == 0 {
			epochID = seg.ingestEpochID
			outDir = dir
		} else {
			if seg.ingestEpochID != epochID {
				return nil, fmt.Errorf("history: coalesce inputs span multiple epochs (%d and %d)", epochID, seg.ingestEpochID)
			}
			if dir != outDir {
				return nil, fmt.Errorf("history: coalesce inputs span multiple directories")
			}
		}
		if seg.wallSealedAtMs > maxWallSealedMs {
			maxWallSealedMs = seg.wallSealedAtMs
		}
		inputs[i] = coalesceInput{
			origIndex: i,
			seg:       seg,
		}
	}

	// Sort inputs by ascending segmentSeq so LWW tie-breaking is deterministic
	// and max(input.segmentSeq) is inputs[len-1].seg.segmentSeq.
	slices.SortFunc(inputs, func(a, b coalesceInput) int {
		if c := cmp.Compare(a.seg.segmentSeq, b.seg.segmentSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.origIndex, b.origIndex)
	})
	for i := 1; i < len(inputs); i++ {
		if inputs[i].seg.segmentSeq == inputs[i-1].seg.segmentSeq {
			return nil, fmt.Errorf("history: duplicate coalesce input segmentSeq %d", inputs[i].seg.segmentSeq)
		}
	}

	l1Seq := inputs[len(inputs)-1].seg.segmentSeq

	// Bound wallSealedAtMs by the newest input's original seal wall-clock time
	// (capped by now) so coalescing delay can never advance a future-skewed
	// segment's eviction watermark past when the data was actually sealed.
	nowMs := nowFn().UnixMilli()
	wallSealedMs := nowMs
	if maxWallSealedMs > 0 && maxWallSealedMs < wallSealedMs {
		wallSealedMs = maxWallSealedMs
	}

	sr := newSegmentReader(coalesceMaxFanIn, zstdPool, nil)
	defer func() { _ = sr.Close() }()

	defer func() {
		for i := range inputs {
			if inputs[i].relTOC != nil {
				inputs[i].relTOC()
				inputs[i].relTOC = nil
			}
		}
	}()

	for i := range inputs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		seg := inputs[i].seg
		src := csgSegmentSource{
			id:      uint64(i + 1),
			root:    opts.Root,
			relPath: seg.relPath,
			env:     seg.envelope,
		}
		if src.env.tocLen == 0 || src.env.fileSize == 0 {
			env, err := sr.readEnvelope(src)
			if err != nil {
				return nil, wrapCoalesceInputErr(inputs[i].origIndex, seg.segmentSeq, err)
			}
			src.env = env
		}
		toc, relTOC, err := sr.readTOC(src)
		if err != nil {
			return nil, wrapCoalesceInputErr(inputs[i].origIndex, seg.segmentSeq, err)
		}
		inputs[i].src = src
		inputs[i].toc = toc
		inputs[i].relTOC = relTOC
	}

	emitter := &l1SegmentEmitter{
		opts:             opts,
		outDir:           outDir,
		l1Seq:            l1Seq,
		ingestEpochID:    epochID,
		wallSealedAtMs:   wallSealedMs,
		maxSegmentSeries: maxSegSeries,
		zstdPool:         zstdPool,
	}

	active := make([]*coalesceInput, 0, len(inputs))
	activeMetrics := make([]csgTOCMetric, 0, len(inputs))
	for {
		if err := ctx.Err(); err != nil {
			emitter.abortAll()
			return nil, err
		}

		var (
			minName string
			hasMin  bool
		)
		for i := range inputs {
			if inputs[i].metricIdx >= len(inputs[i].toc.metrics) {
				continue
			}
			name := inputs[i].toc.metrics[inputs[i].metricIdx].name
			if !hasMin || name < minName {
				minName = name
				hasMin = true
			}
		}
		if !hasMin {
			break
		}

		active = active[:0]
		activeMetrics = activeMetrics[:0]
		for i := range inputs {
			if inputs[i].metricIdx >= len(inputs[i].toc.metrics) {
				continue
			}
			m := inputs[i].toc.metrics[inputs[i].metricIdx]
			if m.name == minName {
				active = append(active, &inputs[i])
				activeMetrics = append(activeMetrics, m)
				inputs[i].metricIdx++
			}
		}

		if err := coalesceMetric(ctx, sr, active, activeMetrics, emitter); err != nil {
			emitter.abortAll()
			return nil, err
		}
	}

	if err := ctx.Err(); err != nil {
		emitter.abortAll()
		return nil, err
	}
	if err := emitter.finishCur(ctx); err != nil {
		emitter.abortAll()
		return nil, err
	}
	return emitter.results, nil
}

func cloneLabelPairs(in []pipeline.LabelPair) []pipeline.LabelPair {
	if len(in) == 0 {
		return nil
	}
	out := make([]pipeline.LabelPair, len(in))
	for i, lp := range in {
		out[i] = pipeline.LabelPair{
			Name:  strings.Clone(lp.Name),
			Value: strings.Clone(lp.Value),
		}
	}
	return out
}

type subBlockSeriesCursor struct {
	origIndex          int
	segmentSeq         uint64
	src                csgSegmentSource
	subBlocks          []csgSubBlockRef
	nextSubBlk         int
	curSubBlk          csgSubBlockRef
	curSubIdx          *csgSubIndex
	curRelease         func()
	seriesIdx          int
	curLabels          []pipeline.LabelPair
	prevBoundaryLabels []pipeline.LabelPair
	valid              bool
}

func (c *subBlockSeriesCursor) close() {
	if c.curRelease != nil {
		c.curRelease()
		c.curRelease = nil
	}
	c.curSubIdx = nil
	c.curLabels = nil
	c.prevBoundaryLabels = nil
	c.valid = false
}

func (c *subBlockSeriesCursor) advance(sr *segmentReader) error {
	if c.valid {
		c.seriesIdx++
		if c.curSubIdx != nil && c.seriesIdx < len(c.curSubIdx.series) {
			nextLabels := c.curSubIdx.seriesLabels(c.seriesIdx)
			if compareLabelPairs(c.curLabels, nextLabels) >= 0 {
				return wrapCoalesceInputErr(c.origIndex, c.segmentSeq,
					fmt.Errorf("%w: unsorted series in sub-block", errCorruptSegment))
			}
			c.curLabels = nextLabels
			return nil
		}
		// Crossing a sub-block boundary: clone only the final label set so
		// releasing curSubIdx lets its symSlab be garbage-collected immediately.
		c.prevBoundaryLabels = cloneLabelPairs(c.curLabels)
	}

	// Release current sub-index before reading the next sub-block so at most
	// one sub-index per input segment is resident in RAM at a time.
	if c.curRelease != nil {
		c.curRelease()
		c.curRelease = nil
	}
	c.curSubIdx = nil
	c.curLabels = nil
	c.valid = false

	for c.nextSubBlk < len(c.subBlocks) {
		ref := c.subBlocks[c.nextSubBlk]
		c.nextSubBlk++
		subIdx, rel, err := sr.readSubIndex(c.src, ref)
		if err != nil {
			c.prevBoundaryLabels = nil
			return wrapCoalesceInputErr(c.origIndex, c.segmentSeq, err)
		}
		if len(subIdx.series) == 0 {
			rel()
			continue
		}
		firstLabels := subIdx.seriesLabels(0)
		if c.prevBoundaryLabels != nil {
			cmpBoundary := compareLabelPairs(c.prevBoundaryLabels, firstLabels)
			c.prevBoundaryLabels = nil
			if cmpBoundary >= 0 {
				rel()
				return wrapCoalesceInputErr(c.origIndex, c.segmentSeq,
					fmt.Errorf("%w: unsorted series across sub-blocks", errCorruptSegment))
			}
		}
		c.curSubBlk = ref
		c.curSubIdx = subIdx
		c.curRelease = rel
		c.seriesIdx = 0
		c.curLabels = firstLabels
		c.valid = true
		return nil
	}
	c.prevBoundaryLabels = nil
	return nil
}

type taggedObservation struct {
	obs        csgObservation
	segmentSeq uint64
}

func decodeOneCSGChunk(
	sr *segmentReader,
	c *subBlockSeriesCursor,
	cd csgChunkDesc,
	dst []taggedObservation,
	hasPrevTS *bool,
	prevTS *int64,
) ([]taggedObservation, error) {
	raw, relChunk, err := sr.readChunkBytes(c.src, c.curSubBlk, cd)
	if err != nil {
		return nil, wrapCoalesceInputErr(c.origIndex, c.segmentSeq, err)
	}
	// chunkenc.FromData wraps raw without copying; keep raw retained until
	// iteration finishes on both success and error paths.
	defer relChunk()

	chk, err := decodeCSGChunk(cd.enc, raw)
	if err != nil {
		return nil, wrapCoalesceInputErr(c.origIndex, c.segmentSeq, err)
	}

	it := chk.Iterator(nil)
	for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
		var obs csgObservation
		switch vt {
		case chunkenc.ValFloat:
			ts, v := it.At()
			obs = csgObservation{
				Kind:             csgObsFloat,
				TimestampMs:      ts,
				StartTimestampMs: it.AtST(),
				Value:            v,
			}
		case chunkenc.ValHistogram:
			ts, h := it.AtHistogram(nil)
			if h == nil {
				return nil, wrapCoalesceInputErr(c.origIndex, c.segmentSeq,
					fmt.Errorf("%w: nil integer histogram in chunk", errCorruptSegment))
			}
			obs = csgObservation{
				Kind:             csgObsHistogram,
				TimestampMs:      ts,
				StartTimestampMs: it.AtST(),
				Histogram:        h.Copy(),
			}
		case chunkenc.ValFloatHistogram:
			ts, fh := it.AtFloatHistogram(nil)
			if fh == nil {
				return nil, wrapCoalesceInputErr(c.origIndex, c.segmentSeq,
					fmt.Errorf("%w: nil float histogram in chunk", errCorruptSegment))
			}
			obs = csgObservation{
				Kind:             csgObsFloatHistogram,
				TimestampMs:      ts,
				StartTimestampMs: it.AtST(),
				FloatHistogram:   fh.Copy(),
			}
		default:
			return nil, wrapCoalesceInputErr(c.origIndex, c.segmentSeq,
				fmt.Errorf("%w: unsupported chunk value type %v", errCorruptSegment, vt))
		}

		if *hasPrevTS && obs.TimestampMs <= *prevTS {
			return nil, wrapCoalesceInputErr(c.origIndex, c.segmentSeq,
				fmt.Errorf("%w: non-increasing sample timestamp in single segment", errCorruptSegment))
		}
		*hasPrevTS = true
		*prevTS = obs.TimestampMs
		dst = append(dst, taggedObservation{
			obs:        obs,
			segmentSeq: c.segmentSeq,
		})
	}
	if err := it.Err(); err != nil {
		return nil, wrapCoalesceInputErr(c.origIndex, c.segmentSeq,
			fmt.Errorf("%w: chunk iterator: %w", errCorruptSegment, err))
	}
	return dst, nil
}

func decodeSeriesChunks(
	sr *segmentReader,
	c *subBlockSeriesCursor,
	dst []taggedObservation,
) ([]taggedObservation, error) {
	chunks := c.curSubIdx.seriesChunks(c.seriesIdx)
	var (
		hasPrevTS bool
		prevTS    int64
	)
	for _, cd := range chunks {
		var err error
		dst, err = decodeOneCSGChunk(sr, c, cd, dst, &hasPrevTS, &prevTS)
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func mergeTaggedObservations(tagged []taggedObservation, multiInput bool, out []csgObservation) []csgObservation {
	clear(out)
	out = out[:0]
	if len(tagged) == 0 {
		return out
	}
	if !multiInput {
		for i := range tagged {
			out = append(out, tagged[i].obs)
		}
		return out
	}

	// Sort by (TimestampMs asc, segmentSeq asc) so identical timestamps
	// (including mixed float-vs-histogram ties) resolve deterministically via
	// last-write-wins keeping the highest segmentSeq.
	slices.SortFunc(tagged, func(a, b taggedObservation) int {
		if c := cmp.Compare(a.obs.TimestampMs, b.obs.TimestampMs); c != 0 {
			return c
		}
		return cmp.Compare(a.segmentSeq, b.segmentSeq)
	})

	for i := range tagged {
		if i+1 < len(tagged) && tagged[i+1].obs.TimestampMs == tagged[i].obs.TimestampMs {
			continue
		}
		out = append(out, tagged[i].obs)
	}
	return out
}

func coalesceMetric(
	ctx context.Context,
	sr *segmentReader,
	inputs []*coalesceInput,
	metrics []csgTOCMetric,
	emitter *l1SegmentEmitter,
) error {
	cursors := make([]subBlockSeriesCursor, len(inputs))
	defer func() {
		for i := range cursors {
			cursors[i].close()
		}
	}()

	for i, inp := range inputs {
		cursors[i] = subBlockSeriesCursor{
			origIndex:  inp.origIndex,
			segmentSeq: inp.seg.segmentSeq,
			src:        inp.src,
			subBlocks:  metrics[i].subBlocks,
		}
		if err := cursors[i].advance(sr); err != nil {
			return err
		}
	}

	matching := make([]int, 0, len(cursors))
	var (
		taggedBuf   []taggedObservation
		mergedBuf   []csgObservation
		seriesCount int
	)

	for {
		if seriesCount%coalesceCtxCheckEvery == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}

		matching = matching[:0]
		var minLabels []pipeline.LabelPair
		for i := range cursors {
			if !cursors[i].valid {
				continue
			}
			if len(matching) == 0 {
				minLabels = cursors[i].curLabels
				matching = append(matching, i)
				continue
			}
			c := compareLabelPairs(cursors[i].curLabels, minLabels)
			if c < 0 {
				minLabels = cursors[i].curLabels
				matching = matching[:0]
				matching = append(matching, i)
			} else if c == 0 {
				matching = append(matching, i)
			}
		}
		if len(matching) == 0 {
			return nil
		}

		clear(taggedBuf)
		taggedBuf = taggedBuf[:0]
		var (
			bestEx    *csgExemplar
			bestExSeq uint64
		)
		for _, idx := range matching {
			cur := &cursors[idx]
			var err error
			taggedBuf, err = decodeSeriesChunks(sr, cur, taggedBuf)
			if err != nil {
				clear(taggedBuf)
				return err
			}
			if ex, ok := cur.curSubIdx.seriesExemplar(cur.seriesIdx); ok {
				if bestEx == nil ||
					ex.TimestampMs > bestEx.TimestampMs ||
					(ex.TimestampMs == bestEx.TimestampMs && cur.segmentSeq >= bestExSeq) {
					exCopy := ex
					bestEx = &exCopy
					bestExSeq = cur.segmentSeq
				}
			}
		}

		mergedBuf = mergeTaggedObservations(taggedBuf, len(matching) > 1, mergedBuf)
		if len(mergedBuf) > 0 || bestEx != nil {
			// Clone label strings out of input sub-index symSlabs so csgWriter's
			// TOC, postings, and lastLabels never pin entire input sub-blocks in RAM.
			var clonedEx *csgExemplar
			if bestEx != nil {
				exCopy := *bestEx
				exCopy.Labels = cloneLabelPairs(bestEx.Labels)
				clonedEx = &exCopy
			}
			err := emitter.addSeries(ctx, csgSeriesInput{
				Labels:       cloneLabelPairs(minLabels),
				Observations: mergedBuf,
				Exemplar:     clonedEx,
			})
			clear(taggedBuf)
			taggedBuf = taggedBuf[:0]
			clear(mergedBuf)
			mergedBuf = mergedBuf[:0]
			if err != nil {
				return err
			}
			seriesCount++
		} else {
			clear(taggedBuf)
			taggedBuf = taggedBuf[:0]
			clear(mergedBuf)
			mergedBuf = mergedBuf[:0]
		}

		for _, idx := range matching {
			if err := cursors[idx].advance(sr); err != nil {
				return err
			}
		}
	}
}

// --- L1 Segment Emitter ---

type l1SegmentEmitter struct {
	opts             coalesceOptions
	outDir           string
	l1Seq            uint64
	ingestEpochID    int64
	wallSealedAtMs   int64
	maxSegmentSeries int
	zstdPool         *zstdCodecPool

	part         int
	curTmpPath   string
	curFinalPath string
	curTmpRef    *fileRef
	curAccounted int64
	cw           *csgWriter
	results      []*sealedSegment
}

func (e *l1SegmentEmitter) openNext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tmpName := fmt.Sprintf("seg-%d-l1-%d.csg.tmp", e.l1Seq, e.part)
	if attempt := e.opts.Evictor.nextTmpAttempt(); attempt > 0 {
		tmpName = fmt.Sprintf("seg-%d-l1-%d-t%d.csg.tmp", e.l1Seq, e.part, attempt)
	}
	tmpPath := sealRelPath(e.outDir, tmpName)
	finalPath := sealRelPath(e.outDir, fmt.Sprintf("seg-%d-l1-%d.csg", e.l1Seq, e.part))

	cw, err := newCSGWriterInRoot(e.opts.Root, tmpPath, csgWriterOptions{
		segmentSeq:        e.l1Seq,
		isL1:              true,
		zstdPool:          e.zstdPool,
		subBlockMaxSeries: e.opts.SubBlockMaxSeries,
		subBlockMaxBytes:  e.opts.SubBlockMaxBytes,
		tocWriteCap:       e.opts.TOCWriteCap,
		postingsWriteCap:  e.opts.PostingsWriteCap,
		faultHooks:        e.opts.FaultHooks,
		faultOp:           "coalesce",
		relPath:           tmpPath,
	})
	if err != nil {
		return err
	}

	tmpRef := newFileRefWithHooks(e.opts.Root, tmpPath, e.opts.DiskBudget, e.opts.LiveRefs, e.opts.OnZeroLive, e.opts.FaultHooks)
	if cw.written > 0 {
		tmpRef.Reconcile(0, cw.written)
	}

	e.curTmpPath = tmpPath
	e.curFinalPath = finalPath
	e.curTmpRef = tmpRef
	e.curAccounted = cw.written
	e.cw = cw
	return nil
}

func (e *l1SegmentEmitter) reconcileCur() {
	if e.cw == nil || e.curTmpRef == nil {
		return
	}
	delta := e.cw.written - e.curAccounted
	if delta != 0 {
		e.curTmpRef.Reconcile(0, delta)
		e.curAccounted = e.cw.written
	}
}

func (e *l1SegmentEmitter) finishCur(ctx context.Context) error {
	if e.cw == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// csgWriter.finish() flushes the buffer and closes the file descriptor
	// strictly before Rename for Windows compatibility.
	env, err := e.cw.finish()
	e.cw = nil
	if err != nil {
		e.discardTmpRef()
		return err
	}

	fi, statErr := e.opts.Root.Stat(e.curTmpPath)
	if statErr != nil {
		e.discardTmpRef()
		return fmt.Errorf("history: stat coalesced l1 segment: %w", statErr)
	}
	actualSize := fi.Size()
	env.fileSize = actualSize

	if e.curTmpRef != nil {
		if delta := actualSize - e.curAccounted; delta != 0 {
			e.curTmpRef.Reconcile(0, delta)
			e.curAccounted = actualSize
		}
	}

	if err := ctx.Err(); err != nil {
		e.discardTmpRef()
		return err
	}

	if err := e.opts.FaultHooks.beforeRename("coalesce_rename", e.curTmpPath, e.curFinalPath); err != nil {
		e.discardTmpRef()
		return fmt.Errorf("history: rename coalesced l1 segment: %w", err)
	}
	if err := renameCoalescedSegmentFn(e.opts.Root, e.curTmpPath, e.curFinalPath); err != nil {
		e.discardTmpRef()
		return fmt.Errorf("history: rename coalesced l1 segment: %w", err)
	}

	finalRef := newFileRefWithHooks(e.opts.Root, e.curFinalPath, e.opts.DiskBudget, e.opts.LiveRefs, e.opts.OnZeroLive, e.opts.FaultHooks)
	if fi, statErr := e.opts.Root.Lstat(e.curFinalPath); statErr == nil {
		finalRef.origFI = fi
	}
	finalRef.Reconcile(0, actualSize)

	// curTmpPath has already been renamed to curFinalPath, so MarkDeleted +
	// Release observes ErrNotExist and deducts curTmpRef's accounting cleanly
	// while finalRef already holds liveRefs >= 1.
	e.discardTmpRef()

	e.results = append(e.results, &sealedSegment{
		relPath:        e.curFinalPath,
		segmentSeq:     e.l1Seq,
		ingestEpochID:  e.ingestEpochID,
		level:          segmentLevelL1,
		envelope:       env,
		minTS:          env.minTS,
		maxTS:          env.maxTS,
		wallSealedAtMs: e.wallSealedAtMs,
		file:           finalRef,
	})
	e.part++
	return nil
}

func (e *l1SegmentEmitter) discardTmpRef() {
	if e.curTmpRef != nil {
		deleteAndReleaseFileRef(e.curTmpRef, e.opts.Evictor)
		e.curTmpRef = nil
	}
	e.curAccounted = 0
}

func (e *l1SegmentEmitter) addSeries(ctx context.Context, s csgSeriesInput) error {
	if e.cw == nil {
		if err := e.openNext(ctx); err != nil {
			return err
		}
	}
	if int(e.cw.totalSeries) >= e.maxSegmentSeries {
		if err := e.finishCur(ctx); err != nil {
			return err
		}
		if err := e.openNext(ctx); err != nil {
			return err
		}
	}

	err := e.cw.addSeries(s)
	if errors.Is(err, errTOCLimitExceeded) {
		if e.cw.totalSeries == 0 {
			return err
		}
		if finErr := e.finishCur(ctx); finErr != nil {
			return finErr
		}
		if openErr := e.openNext(ctx); openErr != nil {
			return openErr
		}
		err = e.cw.addSeries(s)
	}
	if err != nil {
		return err
	}

	if e.cw.written-e.curAccounted >= 64<<10 {
		e.reconcileCur()
	}
	return nil
}

func (e *l1SegmentEmitter) abortAll() {
	if e.cw != nil {
		_ = e.cw.abort()
		e.cw = nil
	}
	e.discardTmpRef()
	for _, seg := range e.results {
		if seg != nil {
			deleteAndReleaseFileRef(seg.file, e.opts.Evictor)
		}
	}
	e.results = nil
}
