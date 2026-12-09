// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/klauspost/compress/s2"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const (
	defaultSealPartitionThreshold = 8_192
	defaultSealMaxPartitions      = 64
	// sealSharedSlotMaxPartitions is the most partitions a seal may plan while
	// holding one history_max_concurrent_seals slot; a larger seal holds both.
	sealSharedSlotMaxPartitions = 8
	// sealSkewedReservoirEntries bounds the canonical label sets one seal keeps
	// to pick split points inside metrics above the partition threshold
	// (<= ~2 MiB), shared across those metrics by their cut counts with at
	// least sealSkewedMinReservoir each.
	sealSkewedReservoirEntries = 4_096
	sealSkewedMinReservoir     = 64
	sealPartWriteBufBytes      = 32 << 10 // 32 KiB per partition writer (<= 64 files => <= 2 MiB bufio)
	sealLocalPartSliceCap      = 1 << 20
	// defaultSealDecodeBudget caps the bytes one scan of the spool or of a
	// partition temp file may decode, as scanSpool accounts them. A range
	// that needs more (one dense with native histograms) is split by its
	// estimated decoded bytes into smaller partitions before it is decoded.
	defaultSealDecodeBudget = 8 << 20
	// sealMaxSplitDepth bounds how many times one range is split again.
	sealMaxSplitDepth = 4
)

// sealOptions configures sealing a closed ActiveSpool into one or more
// immutable L0 .csg v1 segments.
type sealOptions struct {
	Root               *os.Root
	SpoolRelPath       string
	PublishedOffset    int64
	SegmentSeq         uint64
	IngestEpochID      int64
	MetricCounts       map[string]uint32
	DiskBudget         *diskBudget
	Evictor            *diskEvictor
	LiveRefs           *atomic.Int64
	OnZeroLive         func()
	ZstdPool           *zstdCodecPool
	MaxSegmentSeries   int
	PartitionThreshold int
	MaxPartitions      int
	AllocSeq           func() uint64
	Now                func() time.Time
	// DecodeBudget overrides defaultSealDecodeBudget (zero selects it).
	DecodeBudget int64
	// OnScan, when set, observes each spool or partition file the seal
	// decodes and whether that decode stayed within DecodeBudget.
	OnScan func(relPath string, bounded bool)

	// Optional csgWriter tuning overrides (zero values select defaults).
	SubBlockMaxSeries int
	SubBlockMaxBytes  int
	TOCWriteCap       int
	PostingsWriteCap  int
	FaultHooks        *StorageFaultHooks
}

// sealedSegmentMeta describes one immutable L0 .csg segment produced by sealSpool.
type sealedSegmentMeta struct {
	SegmentSeq     uint64
	IngestEpochID  int64
	RelPath        string
	FileRef        *fileRef
	Envelope       csgEnvelope
	WallSealedAtMs int64
}

// sealSpool transforms a closed ActiveSpool into one or more immutable L0 .csg
// segments ordered strictly by (__name__ asc, labels.Compare asc).
//
// Spools with <= PartitionThreshold (default 8,192) series seal directly in
// memory in a single pass. Larger spools stream into
// min(MaxPartitions, ceil(series / PartitionThreshold)) contiguous ascending
// range-partition temp files (MaxPartitions defaults to and is capped at 64;
// any metric exceeding the threshold is split at reservoir-sampled canonical
// label keys) and process partitions one at a time to bound peak transient RAM.
// No single scan decodes more than DecodeBudget (default 8 MiB): a spool or
// partition that would is first split again by estimated decoded bytes, which
// changes neither the series order nor the segment bytes.
func sealSpool(ctx context.Context, opts sealOptions) ([]sealedSegmentMeta, error) {
	if opts.PublishedOffset <= 0 {
		return nil, nil
	}
	if opts.Root == nil || opts.SpoolRelPath == "" {
		return nil, errors.New("history: invalid seal spool options")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	threshold := opts.PartitionThreshold
	if threshold <= 0 {
		threshold = defaultSealPartitionThreshold
	}
	maxParts := opts.MaxPartitions
	if maxParts <= 0 || maxParts > defaultSealMaxPartitions {
		maxParts = defaultSealMaxPartitions
	}
	if maxParts < 2 {
		maxParts = 2
	}
	maxSegSeries := opts.MaxSegmentSeries
	if maxSegSeries <= 0 {
		maxSegSeries = 2 * config.DefaultMaxSeries
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	var totalSeries int
	for _, cnt := range opts.MetricCounts {
		totalSeries += int(cnt)
	}

	emitter := &sealedSegmentEmitter{
		opts:             opts,
		outDir:           sealOutputDir(opts.SpoolRelPath),
		maxSegmentSeries: maxSegSeries,
		nowFn:            nowFn,
	}

	budget := opts.DecodeBudget
	if budget <= 0 {
		budget = defaultSealDecodeBudget
	}
	d := &sealDecoder{
		opts:     opts,
		maxParts: maxParts,
		budget:   budget,
		mem:      limit.NewBytePool(budget),
		emitter:  emitter,
	}
	childPrefix := fmt.Sprintf("seal-%d-p", opts.SegmentSeq)
	if attempt := opts.Evictor.nextTmpAttempt(); attempt > 0 {
		childPrefix = fmt.Sprintf("seal-%d-t%d-p", opts.SegmentSeq, attempt)
	}
	spoolRange := sealRangeFile{
		relPath:     opts.SpoolRelPath,
		offset:      opts.PublishedOffset,
		childPrefix: childPrefix,
	}

	var sealErr error
	if totalSeries <= threshold {
		sealErr = d.sealRange(ctx, spoolRange, 0)
	} else {
		sealErr = d.sealPartitioned(ctx, spoolRange, totalSeries, threshold)
	}
	if sealErr != nil {
		emitter.abortAll()
		return nil, sealErr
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

// sealDecoder decodes a spool's ranges in output order, at most budget
// bytes (as scanSpool accounts them) at a time, and feeds the emitter.
type sealDecoder struct {
	opts     sealOptions
	maxParts int
	budget   int64
	mem      *limit.BytePool
	emitter  *sealedSegmentEmitter
}

// sealRangeFile is one file a seal decodes: the spool itself, or a range
// partition temp file (part), which the seal unlinks once it is read.
type sealRangeFile struct {
	relPath     string
	offset      int64
	childPrefix string
	part        *sealPartitionFile
}

func partitionRange(pf *sealPartitionFile) sealRangeFile {
	return sealRangeFile{
		relPath:     pf.relPath,
		offset:      pf.writtenOffset,
		childPrefix: pf.name + ".",
		part:        pf,
	}
}

func (d *sealDecoder) sealPartitioned(ctx context.Context, spool sealRangeFile, totalSeries, threshold int) error {
	plan, err := buildPartitionPlan(ctx, d.opts, totalSeries, threshold, d.maxParts)
	if err != nil {
		return err
	}
	if len(plan.boundaries) == 0 {
		return d.sealRange(ctx, spool, 0)
	}
	return d.sealParts(ctx, d.opts, nil, plan, spool.childPrefix, 0)
}

// sealParts routes src's frames into the plan's range partition temp files,
// unlinks src when it is itself a partition temp file (parent), then seals
// the partitions in ascending order.
func (d *sealDecoder) sealParts(
	ctx context.Context,
	src sealOptions,
	parent *sealPartitionFile,
	plan *partitionPlan,
	prefix string,
	depth int,
) error {
	parts, err := splitSpoolIntoPartitions(ctx, src, plan, prefix)
	if err != nil {
		return err
	}
	defer cleanupPartitionFiles(parts, d.opts.Evictor)
	if parent != nil {
		cleanupOnePartitionFile(parent, d.opts.Evictor)
	}

	for k, pf := range parts {
		if pf == nil || pf.writtenOffset <= 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := d.sealRange(ctx, partitionRange(pf), depth); err != nil {
			return err
		}
		parts[k] = nil
	}
	return nil
}

// sealRange decodes one file within the decode budget and emits its series.
// A file that needs more than the budget is split by estimated decoded bytes
// into smaller ranges, each sealed in turn; one that cannot be split further
// (a single series, or sealMaxSplitDepth splits deep) is decoded whole.
func (d *sealDecoder) sealRange(ctx context.Context, r sealRangeFile, depth int) error {
	bounded := true
	series, release, err := d.scan(ctx, r, d.mem)
	if errors.Is(err, limit.ErrPoolExhausted) || errors.Is(err, limit.ErrPoolLimitExceeded) {
		split, splitErr := d.splitRange(ctx, r, depth)
		if splitErr != nil || split {
			return splitErr
		}
		bounded = false
		series, release, err = d.scan(ctx, r, nil)
	}
	if err != nil {
		return err
	}
	defer release()
	if d.opts.OnScan != nil {
		d.opts.OnScan(r.relPath, bounded)
	}

	// A partition temp file has been completely scanned; unlink it and deduct
	// its disk budget immediately before emitting.
	if r.part != nil {
		cleanupOnePartitionFile(r.part, d.opts.Evictor)
	}

	for i := range series {
		if i%spoolCtxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if err := d.emitter.addSeries(ctx, series[i]); err != nil {
			return err
		}
	}
	return nil
}

func (d *sealDecoder) scan(ctx context.Context, r sealRangeFile, mem *limit.BytePool) ([]csgSeriesInput, func(), error) {
	return scanSpool(ctx, scanSpoolOptions{
		Root:            d.opts.Root,
		RelPath:         r.relPath,
		PublishedOffset: r.offset,
		Mem:             mem,
	})
}

// splitRange splits r into contiguous ascending ranges of at most the decode
// budget by estimated decoded bytes and seals them. It reports false, having
// written nothing, when r cannot be split.
func (d *sealDecoder) splitRange(ctx context.Context, r sealRangeFile, depth int) (bool, error) {
	if depth >= sealMaxSplitDepth {
		return false, nil
	}
	src := d.opts
	src.SpoolRelPath = r.relPath
	src.PublishedOffset = r.offset

	metrics, total, err := measureSpoolDecodeBytes(ctx, src)
	if err != nil {
		return false, err
	}
	// Each range's scan also holds its reader buffers.
	target := int(max(d.budget-scanReaderScratchBytes, 1))
	plan, err := planPartitions(ctx, src, metrics, total, target, d.maxParts)
	if err != nil {
		return false, err
	}
	if len(plan.boundaries) == 0 {
		return false, nil
	}
	return true, d.sealParts(ctx, src, r.part, plan, r.childPrefix, depth+1)
}

// --- Sealed Segment Emitter ---

func sealOutputDir(spoolRelPath string) string {
	dir := path.Dir(filepath.ToSlash(spoolRelPath))
	if dir == "." || dir == "/" || dir == "" {
		return ""
	}
	return dir
}

func sealRelPath(dir, name string) string {
	if dir == "" {
		return name
	}
	return path.Join(dir, name)
}

type sealedSegmentEmitter struct {
	opts             sealOptions
	outDir           string
	maxSegmentSeries int
	nowFn            func() time.Time

	usedInitial  bool
	curSeq       uint64
	curTmpPath   string
	curFinalPath string
	curTmpRef    *fileRef
	curAccounted int64
	cw           *csgWriter
	results      []sealedSegmentMeta
}

func (e *sealedSegmentEmitter) openNext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var seq uint64
	if !e.usedInitial {
		seq = e.opts.SegmentSeq
		e.usedInitial = true
	} else {
		if e.opts.AllocSeq == nil {
			return errors.New("history: cannot spill sealed segment without sequence allocator")
		}
		seq = e.opts.AllocSeq()
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	tmpName := fmt.Sprintf("seg-%d.csg.tmp", seq)
	if attempt := e.opts.Evictor.nextTmpAttempt(); attempt > 0 {
		tmpName = fmt.Sprintf("seg-%d-t%d.csg.tmp", seq, attempt)
	}
	tmpPath := sealRelPath(e.outDir, tmpName)
	finalPath := sealRelPath(e.outDir, fmt.Sprintf("seg-%d.csg", seq))

	cw, err := newCSGWriterInRoot(e.opts.Root, tmpPath, csgWriterOptions{
		segmentSeq:        seq,
		isL1:              false,
		zstdPool:          e.opts.ZstdPool,
		subBlockMaxSeries: e.opts.SubBlockMaxSeries,
		subBlockMaxBytes:  e.opts.SubBlockMaxBytes,
		tocWriteCap:       e.opts.TOCWriteCap,
		postingsWriteCap:  e.opts.PostingsWriteCap,
		faultHooks:        e.opts.FaultHooks,
		faultOp:           "seal",
		relPath:           tmpPath,
	})
	if err != nil {
		return err
	}

	tmpRef := newFileRefWithHooks(e.opts.Root, tmpPath, e.opts.DiskBudget, e.opts.LiveRefs, e.opts.OnZeroLive, e.opts.FaultHooks)
	if cw.written > 0 {
		tmpRef.Reconcile(0, cw.written)
	}

	e.curSeq = seq
	e.curTmpPath = tmpPath
	e.curFinalPath = finalPath
	e.curTmpRef = tmpRef
	e.curAccounted = cw.written
	e.cw = cw
	return nil
}

func (e *sealedSegmentEmitter) reconcileCur() {
	if e.cw == nil || e.curTmpRef == nil {
		return
	}
	delta := e.cw.written - e.curAccounted
	if delta != 0 {
		e.curTmpRef.Reconcile(0, delta)
		e.curAccounted = e.cw.written
	}
}

func (e *sealedSegmentEmitter) discardTmpRef() {
	if e.curTmpRef != nil {
		deleteAndReleaseFileRef(e.curTmpRef, e.opts.Evictor)
		e.curTmpRef = nil
	}
	e.curAccounted = 0
}

func (e *sealedSegmentEmitter) finishCur(ctx context.Context) error {
	if e.cw == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	env, err := e.cw.finish()
	e.cw = nil
	if err != nil {
		e.discardTmpRef()
		return err
	}

	if e.curTmpRef != nil {
		if delta := env.fileSize - e.curAccounted; delta != 0 {
			e.curTmpRef.Reconcile(0, delta)
			e.curAccounted = env.fileSize
		}
	}

	if err := ctx.Err(); err != nil {
		e.discardTmpRef()
		return err
	}

	if err := e.opts.FaultHooks.beforeRename("seal_rename", e.curTmpPath, e.curFinalPath); err != nil {
		e.discardTmpRef()
		return fmt.Errorf("history: rename sealed csg segment: %w", err)
	}
	if err := e.opts.Root.Rename(e.curTmpPath, e.curFinalPath); err != nil {
		e.discardTmpRef()
		return fmt.Errorf("history: rename sealed csg segment: %w", err)
	}

	finalRef := newFileRefWithHooks(e.opts.Root, e.curFinalPath, e.opts.DiskBudget, e.opts.LiveRefs, e.opts.OnZeroLive, e.opts.FaultHooks)
	if fi, statErr := e.opts.Root.Lstat(e.curFinalPath); statErr == nil {
		finalRef.origFI = fi
	}
	finalRef.Reconcile(0, env.fileSize)

	// tmpPath has already been renamed to finalPath, so MarkDeleted+Release
	// observes ErrNotExist and deducts curTmpRef's accounting cleanly while
	// finalRef already holds liveRefs >= 1.
	e.discardTmpRef()

	e.results = append(e.results, sealedSegmentMeta{
		SegmentSeq:     e.curSeq,
		IngestEpochID:  e.opts.IngestEpochID,
		RelPath:        e.curFinalPath,
		FileRef:        finalRef,
		Envelope:       env,
		WallSealedAtMs: e.nowFn().UnixMilli(),
	})
	return nil
}

func (e *sealedSegmentEmitter) addSeries(ctx context.Context, s csgSeriesInput) error {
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

func (e *sealedSegmentEmitter) abortAll() {
	if e.cw != nil {
		_ = e.cw.abort()
		e.cw = nil
	}
	e.discardTmpRef()
	for _, r := range e.results {
		deleteAndReleaseFileRef(r.FileRef, e.opts.Evictor)
	}
	e.results = nil
}

// --- Contiguous Ascending Range-Partition Planner ---

// metricCountEntry weights one metric for partition planning: its series
// count, or the bytes scanSpool would account to decode its series.
type metricCountEntry struct {
	name  string
	count int
}

// partitionBoundary represents an ascending cut point in canonical
// (__name__ asc, labels.Compare asc) order. When labels is nil, the boundary
// lies immediately before all series of metricName. When labels is non-nil,
// series strictly less than (metricName, labels) route left and >= route right.
type partitionBoundary struct {
	metricName string
	labels     []pipeline.LabelPair
}

type partitionPlan struct {
	boundaries []partitionBoundary
}

func compareBoundaries(a, b partitionBoundary) int {
	if c := strings.Compare(a.metricName, b.metricName); c != 0 {
		return c
	}
	if len(a.labels) == 0 && len(b.labels) == 0 {
		return 0
	}
	if len(a.labels) == 0 {
		return -1
	}
	if len(b.labels) == 0 {
		return 1
	}
	return compareLabelPairs(a.labels, b.labels)
}

func compareSeriesToBoundary(metricName string, ls []pipeline.LabelPair, b partitionBoundary) int {
	if c := strings.Compare(metricName, b.metricName); c != 0 {
		return c
	}
	if len(b.labels) == 0 {
		// Every series of b.metricName is >= the start-of-metric boundary.
		return 1
	}
	return compareLabelPairs(ls, b.labels)
}

func (p *partitionPlan) partitionFor(metricName string, ls []pipeline.LabelPair) int {
	for i, b := range p.boundaries {
		if compareSeriesToBoundary(metricName, ls, b) < 0 {
			return i
		}
	}
	return len(p.boundaries)
}

func (p *partitionPlan) numPartitions() int {
	return len(p.boundaries) + 1
}

// sealPartitionCount returns min(defaultSealMaxPartitions,
// ceil(totalSeries / threshold)): the partitions a spool of totalSeries plans
// at the given threshold (1 seals directly in memory).
func sealPartitionCount(totalSeries, threshold int) int {
	if threshold <= 0 {
		threshold = defaultSealPartitionThreshold
	}
	if totalSeries <= threshold {
		return 1
	}
	return min(defaultSealMaxPartitions, (totalSeries+threshold-1)/threshold)
}

func buildPartitionPlan(
	ctx context.Context,
	opts sealOptions,
	totalSeries int,
	threshold int,
	maxParts int,
) (*partitionPlan, error) {
	metrics := make([]metricCountEntry, 0, len(opts.MetricCounts))
	for name, cnt := range opts.MetricCounts {
		metrics = append(metrics, metricCountEntry{name: name, count: int(cnt)})
	}
	return planPartitions(ctx, opts, metrics, totalSeries, threshold, maxParts)
}

// planPartitions cuts metrics, weighted by count (series, or estimated
// decoded bytes), into min(maxParts, max(2, ceil(total / threshold)))
// contiguous ascending ranges of near-equal weight, splitting a metric
// heavier than threshold at label sets sampled from opts.SpoolRelPath.
func planPartitions(
	ctx context.Context,
	opts sealOptions,
	weighted []metricCountEntry,
	total int,
	threshold int,
	maxParts int,
) (*partitionPlan, error) {
	if maxParts <= 0 || maxParts > defaultSealMaxPartitions {
		maxParts = defaultSealMaxPartitions
	}
	if maxParts < 2 {
		maxParts = 2
	}
	metrics := make([]metricCountEntry, 0, len(weighted))
	hasSkewed := false
	for _, m := range weighted {
		if m.count <= 0 {
			continue
		}
		if m.count > threshold {
			hasSkewed = true
		}
		metrics = append(metrics, m)
	}
	if len(metrics) == 0 {
		return &partitionPlan{}, nil
	}
	slices.SortFunc(metrics, func(a, b metricCountEntry) int {
		return strings.Compare(a.name, b.name)
	})

	numParts := min(maxParts, max(2, (total+threshold-1)/threshold))
	targetPerPart := max(1, (total+numParts-1)/numParts)

	// Fast path: when no individual metric exceeds threshold, try balanced
	// greedy metric-run packing first (then threshold-capped fallback) so
	// multi-metric spools need zero sampling pass.
	if !hasSkewed {
		for _, binCap := range []int{targetPerPart, threshold} {
			var greedy []partitionBoundary
			cur := 0
			for _, m := range metrics {
				if cur > 0 && cur+m.count > binCap {
					greedy = append(greedy, partitionBoundary{metricName: m.name})
					cur = 0
				}
				cur += m.count
			}
			if len(greedy) >= 1 && len(greedy)+1 <= maxParts {
				return &partitionPlan{boundaries: greedy}, nil
			}
		}
	}

	var boundaries []partitionBoundary
	skewedCuts := make(map[string][]float64)

	for p := 1; p < numParts; p++ {
		cut := (p * total) / numParts
		cum := 0
		for i, m := range metrics {
			start := cum
			end := cum + m.count
			cum = end
			if cut < start || cut >= end {
				continue
			}

			if cut == start {
				boundaries = append(boundaries, partitionBoundary{metricName: m.name})
				break
			}

			// Cut falls strictly inside metric m. Split m internally if it
			// exceeds threshold, exceeds 1.5x target, or is the sole metric.
			needInternalSplit := len(metrics) == 1 ||
				m.count > threshold ||
				m.count*2 > targetPerPart*3
			if needInternalSplit {
				q := float64(cut-start) / float64(m.count)
				skewedCuts[m.name] = append(skewedCuts[m.name], q)
				break
			}

			// Otherwise snap to the nearer valid metric boundary.
			if start == 0 {
				if i+1 < len(metrics) {
					boundaries = append(boundaries, partitionBoundary{metricName: metrics[i+1].name})
				}
			} else if end == total {
				boundaries = append(boundaries, partitionBoundary{metricName: m.name})
			} else if cut-start <= end-cut {
				boundaries = append(boundaries, partitionBoundary{metricName: m.name})
			} else {
				boundaries = append(boundaries, partitionBoundary{metricName: metrics[i+1].name})
			}
			break
		}
	}

	if len(skewedCuts) > 0 {
		splitters, err := sampleSkewedMetricSplitters(ctx, opts, skewedCuts)
		if err != nil {
			return nil, err
		}
		boundaries = append(boundaries, splitters...)
	}

	if len(boundaries) == 0 {
		return &partitionPlan{}, nil
	}

	slices.SortFunc(boundaries, compareBoundaries)
	dedup := boundaries[:0]
	for _, b := range boundaries {
		if len(dedup) > 0 && compareBoundaries(dedup[len(dedup)-1], b) == 0 {
			continue
		}
		dedup = append(dedup, b)
	}
	if len(dedup) > maxParts-1 {
		dedup = dedup[:maxParts-1]
	}
	return &partitionPlan{boundaries: dedup}, nil
}

// measureSpoolDecodeBytes reads opts.SpoolRelPath once and returns, per
// metric, the bytes scanSpool would account to decode that metric's series
// in the file, and their total. It holds one small entry per series.
func measureSpoolDecodeBytes(ctx context.Context, opts sealOptions) ([]metricCountEntry, int, error) {
	rf, err := opts.Root.Open(opts.SpoolRelPath)
	if err != nil {
		return nil, 0, fmt.Errorf("history: open spool for decode estimate: %w", err)
	}
	defer func() { _ = rf.Close() }()

	sr := io.NewSectionReader(rf, 0, opts.PublishedOffset)
	s2r := s2.NewReader(sr)
	br := bufio.NewReaderSize(s2r, spoolReadBufBytes)

	type localSeries struct {
		metric int
		obs    uint32
	}
	var (
		metrics    []metricCountEntry
		metricIdx  = make(map[string]int)
		locals     = make(map[uint32]localSeries)
		scratch    []byte
		frameCount int
	)
	for {
		if frameCount%spoolCtxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
		}
		frameCount++

		frame, ok, err := readSpoolFrame(br, &scratch, nil, nil)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			break
		}
		if frame.tag == spoolTagSeriesDef {
			name := metricNameFromLabels(frame.labels)
			idx, seen := metricIdx[name]
			if !seen {
				idx = len(metrics)
				metricIdx[name] = idx
				metrics = append(metrics, metricCountEntry{name: name})
			}
			metrics[idx].count += int(scanSeriesDecodeBytes(frame.labels))
			ls := locals[frame.localID]
			ls.metric = idx
			locals[frame.localID] = ls
			continue
		}
		ls, found := locals[frame.localID]
		if !found {
			return nil, 0, fmt.Errorf("%w: frame references unknown localID %d", errCorruptSpool, frame.localID)
		}
		switch frame.tag {
		case spoolTagFloat, spoolTagFloatST, spoolTagHist:
			ls.obs++
			locals[frame.localID] = ls
			metrics[ls.metric].count += int(obsPayloadHeapBytes(frame.obs))
		case spoolTagExemplar:
			metrics[ls.metric].count += int(int64(unsafe.Sizeof(csgExemplar{})) + labelsHeapBytes(frame.exemplar.Labels))
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	for _, ls := range locals {
		metrics[ls.metric].count += int(scanObsSlabBytes(ls.obs))
	}
	total := 0
	for _, m := range metrics {
		total += m.count
	}
	return metrics, total, nil
}

// deterministicPRNG is a tiny splitmix64 generator for reproducible reservoir
// sampling of skewed-metric label splitters without external RNG state.
type deterministicPRNG struct {
	state uint64
}

func (r *deterministicPRNG) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func discardExact(br *bufio.Reader, n int64) error {
	for n > 0 {
		chunk := min(n, int64(math.MaxInt32))
		skipped, err := br.Discard(int(chunk))
		n -= int64(skipped)
		if err != nil {
			return fmt.Errorf("%w: %w", errCorruptSpool, err)
		}
	}
	return nil
}

// skipSpoolFramePayload discards the payload of a non-SERIES_DEF frame. buf
// is the caller's scratch: a local array would escape through io.Reader and
// cost one heap allocation per skipped frame (#102).
func skipSpoolFramePayload(br *bufio.Reader, tag uint8, buf *[8]byte) error {
	switch tag {
	case spoolTagFloat:
		return discardExact(br, 16)
	case spoolTagFloatST:
		return discardExact(br, 24)
	case spoolTagHist:
		if err := discardExact(br, 53); err != nil {
			return err
		}
		posSpanN, err := readStreamUint32(br, buf)
		if err != nil {
			return err
		}
		if posSpanN > config.MaxHistogramSpansPerSide {
			return fmt.Errorf("%w: histogram span count %d exceeds cap %d", errCorruptSpool, posSpanN, config.MaxHistogramSpansPerSide)
		}
		if err := discardExact(br, int64(posSpanN)*8); err != nil {
			return err
		}
		negSpanN, err := readStreamUint32(br, buf)
		if err != nil {
			return err
		}
		if negSpanN > config.MaxHistogramSpansPerSide {
			return fmt.Errorf("%w: histogram span count %d exceeds cap %d", errCorruptSpool, negSpanN, config.MaxHistogramSpansPerSide)
		}
		if err := discardExact(br, int64(negSpanN)*8); err != nil {
			return err
		}
		posBktN, err := readStreamUint32(br, buf)
		if err != nil {
			return err
		}
		if posBktN > config.MaxHistogramBucketsPerSample {
			return fmt.Errorf("%w: histogram bucket count %d exceeds cap %d", errCorruptSpool, posBktN, config.MaxHistogramBucketsPerSample)
		}
		if err := discardExact(br, int64(posBktN)*8); err != nil {
			return err
		}
		negBktN, err := readStreamUint32(br, buf)
		if err != nil {
			return err
		}
		if negBktN > config.MaxHistogramBucketsPerSample || uint64(posBktN)+uint64(negBktN) > config.MaxHistogramBucketsPerSample {
			return fmt.Errorf("%w: histogram bucket count (%d+%d) exceeds cap %d", errCorruptSpool, posBktN, negBktN, config.MaxHistogramBucketsPerSample)
		}
		if err := discardExact(br, int64(negBktN)*8); err != nil {
			return err
		}
		customN, err := readStreamUint32(br, buf)
		if err != nil {
			return err
		}
		if customN > config.MaxCustomValuesPerSample {
			return fmt.Errorf("%w: histogram custom value count %d exceeds cap %d", errCorruptSpool, customN, config.MaxCustomValuesPerSample)
		}
		return discardExact(br, int64(customN)*8)

	case spoolTagExemplar:
		if err := discardExact(br, 16); err != nil {
			return err
		}
		count, err := readStreamUint16(br, buf)
		if err != nil {
			return err
		}
		if int(count) > config.MaxExemplarLabels {
			return fmt.Errorf("%w: exemplar label count %d exceeds cap %d", errCorruptSpool, count, config.MaxExemplarLabels)
		}
		for range count {
			nLen, err := readStreamUint32(br, buf)
			if err != nil {
				return err
			}
			if nLen > spoolMaxStringBytes {
				return fmt.Errorf("%w: string length %d exceeds cap", errCorruptSpool, nLen)
			}
			if err := discardExact(br, int64(nLen)); err != nil {
				return err
			}
			vLen, err := readStreamUint32(br, buf)
			if err != nil {
				return err
			}
			if vLen > spoolMaxStringBytes {
				return fmt.Errorf("%w: string length %d exceeds cap", errCorruptSpool, vLen)
			}
			if err := discardExact(br, int64(vLen)); err != nil {
				return err
			}
		}
		return nil

	default:
		return fmt.Errorf("%w: unknown spool frame tag %d", errCorruptSpool, tag)
	}
}

// sampleSkewedMetricSplitters makes one lightweight streaming pass over the
// spool's SERIES_DEF frames (skipping all sample/histogram/exemplar payloads),
// retaining a reservoir sample of each skewed metric's canonical label keys
// (sealSkewedReservoirEntries shared across the metrics by cut count, at least
// sealSkewedMinReservoir each) and picking exact ascending labels.Compare
// splitter boundaries for each requested quantile.
func sampleSkewedMetricSplitters(
	ctx context.Context,
	opts sealOptions,
	skewedCuts map[string][]float64,
) ([]partitionBoundary, error) {
	rf, err := opts.Root.Open(opts.SpoolRelPath)
	if err != nil {
		return nil, fmt.Errorf("history: open spool for skewed-metric sampling: %w", err)
	}
	defer func() { _ = rf.Close() }()

	sr := io.NewSectionReader(rf, 0, opts.PublishedOffset)
	s2r := s2.NewReader(sr)
	br := bufio.NewReaderSize(s2r, spoolReadBufBytes)

	type reservoir struct {
		seen     uint64
		capacity uint64
		keys     [][]pipeline.LabelPair
	}
	totalCuts := 0
	for _, quantiles := range skewedCuts {
		totalCuts += len(quantiles)
	}
	reservoirs := make(map[string]*reservoir, len(skewedCuts))
	for name, quantiles := range skewedCuts {
		capacity := max(sealSkewedMinReservoir, sealSkewedReservoirEntries*len(quantiles)/max(1, totalCuts))
		reservoirs[name] = &reservoir{
			capacity: uint64(capacity), //nolint:gosec // capacity > 0
			keys:     make([][]pipeline.LabelPair, 0, min(capacity, 1024)),
		}
	}

	rng := deterministicPRNG{state: 0x636172646973636f}
	var (
		buf        [8]byte
		scratch    []byte
		frameCount int
	)

	for {
		if frameCount%spoolCtxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		frameCount++

		tag, err := br.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("%w: read frame tag: %w", errCorruptSpool, err)
		}
		// Skip localID (4 B).
		if err := discardExact(br, 4); err != nil {
			return nil, err
		}

		if tag != spoolTagSeriesDef {
			if err := skipSpoolFramePayload(br, tag, &buf); err != nil {
				return nil, err
			}
			continue
		}

		count, err := readStreamUint16(br, &buf)
		if err != nil {
			return nil, err
		}
		if count == 0 || int(count) > config.MaxLabelsPerSeries {
			return nil, fmt.Errorf("%w: series label count %d outside [1, %d]", errCorruptSpool, count, config.MaxLabelsPerSeries)
		}
		ls, err := readStreamLabels(br, count, config.MaxLabelsPerSeries, &buf, &scratch, nil, nil)
		if err != nil {
			return nil, err
		}
		metricName, err := validateCanonicalLabels(ls)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
		}
		res, wanted := reservoirs[metricName]
		if !wanted {
			continue
		}

		res.seen++
		if uint64(len(res.keys)) < res.capacity {
			res.keys = append(res.keys, ls)
		} else {
			slot := rng.next() % res.seen
			if slot < res.capacity {
				res.keys[slot] = ls
			}
		}
	}

	var out []partitionBoundary
	for metricName, quantiles := range skewedCuts {
		res := reservoirs[metricName]
		if len(res.keys) < 2 {
			continue
		}
		slices.SortFunc(res.keys, compareLabelPairs)
		// Deduplicate sampled keys in case of identical labels.
		uniq := res.keys[:0]
		for _, k := range res.keys {
			if len(uniq) > 0 && compareLabelPairs(uniq[len(uniq)-1], k) == 0 {
				continue
			}
			uniq = append(uniq, k)
		}
		if len(uniq) < 2 {
			continue
		}
		for _, q := range quantiles {
			idx := int(math.Round(q * float64(len(uniq)-1)))
			if idx < 1 {
				idx = 1
			}
			if idx >= len(uniq) {
				idx = len(uniq) - 1
			}
			out = append(out, partitionBoundary{
				metricName: metricName,
				labels:     uniq[idx],
			})
		}
	}
	return out, nil
}

// --- Streaming Partition Temp Files ---

type sealPartitionFile struct {
	name          string // relPath's base name without ".tmp"
	relPath       string
	fileRef       *fileRef
	file          *os.File
	cfw           *countingFileWriter
	bw            *bufio.Writer
	s2w           *s2.Writer
	writtenOffset int64
	accountedUsed int64
	closed        bool
}

func openSealPartitionFile(opts sealOptions, outDir, name string) (*sealPartitionFile, error) {
	relPath := sealRelPath(outDir, name+".tmp")
	if err := opts.FaultHooks.beforeOpen("seal_part_open", relPath); err != nil {
		return nil, fmt.Errorf("history: create seal partition temp file: %w", err)
	}
	f, err := opts.Root.OpenFile(relPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("history: create seal partition temp file: %w", err)
	}
	cfw := &countingFileWriter{
		f:       f,
		hooks:   opts.FaultHooks,
		op:      "seal_part_write",
		relPath: relPath,
	}
	bw := bufio.NewWriterSize(cfw, sealPartWriteBufBytes)
	s2w := s2.NewWriter(bw,
		s2.WriterBlockSize(spoolS2BlockSize),
		s2.WriterConcurrency(1),
	)
	fref := newFileRefWithHooks(opts.Root, relPath, opts.DiskBudget, opts.LiveRefs, opts.OnZeroLive, opts.FaultHooks)
	return &sealPartitionFile{
		name:    name,
		relPath: relPath,
		fileRef: fref,
		file:    f,
		cfw:     cfw,
		bw:      bw,
		s2w:     s2w,
	}, nil
}

func (pf *sealPartitionFile) reconcile() {
	if pf == nil || pf.cfw == nil || pf.fileRef == nil {
		return
	}
	if delta := pf.cfw.written - pf.accountedUsed; delta != 0 {
		pf.fileRef.Reconcile(0, delta)
		pf.accountedUsed = pf.cfw.written
	}
}

func (pf *sealPartitionFile) closeWriter() error {
	if pf == nil || pf.closed {
		return nil
	}
	pf.closed = true
	var firstErr error
	if pf.s2w != nil {
		if err := pf.s2w.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		pf.s2w = nil
	}
	if pf.bw != nil {
		if err := pf.bw.Flush(); err != nil && firstErr == nil {
			firstErr = err
		}
		pf.bw = nil
	}
	if pf.file != nil {
		if err := pf.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		pf.file = nil
	}
	if pf.cfw != nil {
		pf.writtenOffset = pf.cfw.written
		pf.reconcile()
		pf.cfw = nil
	}
	return firstErr
}

func cleanupOnePartitionFile(pf *sealPartitionFile, evictor *diskEvictor) {
	if pf == nil {
		return
	}
	// Close handle strictly before unlinking (Windows sharing safety).
	_ = pf.closeWriter()
	if pf.fileRef != nil {
		deleteAndReleaseFileRef(pf.fileRef, evictor)
		pf.fileRef = nil
	}
}

func cleanupPartitionFiles(parts []*sealPartitionFile, evictor *diskEvictor) {
	for i, pf := range parts {
		if pf != nil {
			cleanupOnePartitionFile(pf, evictor)
			parts[i] = nil
		}
	}
}

// splitSpoolIntoPartitions routes the frames of opts.SpoolRelPath into one
// temp file per plan partition, named prefix plus the partition index.
func splitSpoolIntoPartitions(
	ctx context.Context,
	opts sealOptions,
	plan *partitionPlan,
	prefix string,
) ([]*sealPartitionFile, error) {
	rf, err := opts.Root.Open(opts.SpoolRelPath)
	if err != nil {
		return nil, fmt.Errorf("history: open spool for range partition: %w", err)
	}
	defer func() { _ = rf.Close() }()

	sr := io.NewSectionReader(rf, 0, opts.PublishedOffset)
	s2r := s2.NewReader(sr)
	br := bufio.NewReaderSize(s2r, spoolReadBufBytes)

	parts := make([]*sealPartitionFile, plan.numPartitions())
	success := false
	defer func() {
		if !success {
			cleanupPartitionFiles(parts, opts.Evictor)
		}
	}()

	outDir := sealOutputDir(opts.SpoolRelPath)
	getPart := func(idx int) (*sealPartitionFile, error) {
		if parts[idx] != nil {
			return parts[idx], nil
		}
		pf, err := openSealPartitionFile(opts, outDir, fmt.Sprintf("%s%d", prefix, idx))
		if err != nil {
			return nil, err
		}
		parts[idx] = pf
		return pf, nil
	}

	var (
		localToPart         []uint8
		localToPartOverflow map[uint32]uint8
		readScratch         []byte
		writeScratch        []byte
		frameCount          int
	)

	setLocalPart := func(localID uint32, partIdx int) {
		val := uint8(partIdx + 1) //nolint:gosec // partIdx < maxParts <= 8
		if localID < sealLocalPartSliceCap {
			if int(localID) >= len(localToPart) {
				nextLen := max(int(localID)+1, len(localToPart)*2)
				if nextLen > sealLocalPartSliceCap {
					nextLen = sealLocalPartSliceCap
				}
				grown := make([]uint8, nextLen)
				copy(grown, localToPart)
				localToPart = grown
			}
			localToPart[localID] = val
			return
		}
		if localToPartOverflow == nil {
			localToPartOverflow = make(map[uint32]uint8)
		}
		localToPartOverflow[localID] = val
	}

	lookupLocalPart := func(localID uint32) (int, bool) {
		var val uint8
		if localID < sealLocalPartSliceCap {
			if int(localID) < len(localToPart) {
				val = localToPart[localID]
			}
		} else if localToPartOverflow != nil {
			val = localToPartOverflow[localID]
		}
		if val == 0 {
			return 0, false
		}
		return int(val - 1), true
	}

	for {
		if frameCount%spoolCtxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			for _, pf := range parts {
				if pf != nil {
					pf.reconcile()
				}
			}
		}
		frameCount++

		frame, ok, err := readSpoolFrame(br, &readScratch, nil, nil)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}

		var partIdx int
		switch frame.tag {
		case spoolTagSeriesDef:
			metricName := metricNameFromLabels(frame.labels)
			partIdx = plan.partitionFor(metricName, frame.labels)
			setLocalPart(frame.localID, partIdx)
			writeScratch, err = appendSeriesDefFrame(writeScratch[:0], frame.localID, frame.labels)
			if err != nil {
				return nil, err
			}

		case spoolTagFloat, spoolTagFloatST:
			var found bool
			partIdx, found = lookupLocalPart(frame.localID)
			if !found {
				return nil, fmt.Errorf("%w: float references unknown localID %d", errCorruptSpool, frame.localID)
			}
			writeScratch = appendFloatFrame(writeScratch[:0], frame.localID, pipeline.FloatSample{
				TimestampMs:      frame.obs.TimestampMs,
				StartTimestampMs: frame.obs.StartTimestampMs,
				Value:            frame.obs.Value,
			})

		case spoolTagHist:
			var found bool
			partIdx, found = lookupLocalPart(frame.localID)
			if !found {
				return nil, fmt.Errorf("%w: histogram references unknown localID %d", errCorruptSpool, frame.localID)
			}
			writeScratch, err = appendHistFrame(writeScratch[:0], frame.localID, pipeline.HistogramSample{
				TimestampMs:      frame.obs.TimestampMs,
				StartTimestampMs: frame.obs.StartTimestampMs,
				Int:              frame.obs.Histogram,
				Float:            frame.obs.FloatHistogram,
			})
			if err != nil {
				return nil, err
			}

		case spoolTagExemplar:
			var found bool
			partIdx, found = lookupLocalPart(frame.localID)
			if !found {
				return nil, fmt.Errorf("%w: exemplar references unknown localID %d", errCorruptSpool, frame.localID)
			}
			writeScratch, err = appendExemplarFrame(writeScratch[:0], frame.localID, spoolExemplarInput{
				TimestampMs: frame.exemplar.TimestampMs,
				Value:       frame.exemplar.Value,
				Labels:      frame.exemplar.Labels,
			})
			if err != nil {
				return nil, err
			}

		default:
			return nil, fmt.Errorf("%w: unknown spool frame tag %d", errCorruptSpool, frame.tag)
		}

		pf, err := getPart(partIdx)
		if err != nil {
			return nil, err
		}
		if _, err := pf.s2w.Write(writeScratch); err != nil {
			return nil, fmt.Errorf("history: write seal partition frame: %w", err)
		}
		if pf.cfw.written-pf.accountedUsed >= spoolWriteBufBytes {
			pf.reconcile()
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	for _, pf := range parts {
		if pf == nil {
			continue
		}
		if err := pf.closeWriter(); err != nil {
			return nil, fmt.Errorf("history: close seal partition temp file: %w", err)
		}
	}

	success = true
	return parts, nil
}
