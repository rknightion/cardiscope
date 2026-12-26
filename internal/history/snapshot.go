// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/klauspost/compress/s2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

const corruptSegmentWarning = "corrupt history segment skipped"

// MatchType identifies a Prometheus label matching operator.
type MatchType uint8

const (
	MatchEqual     MatchType = iota // =
	MatchNotEqual                   // !=
	MatchRegexp                     // =~
	MatchNotRegexp                  // !~
)

// Matcher filters series by one label name and value or anchored RE2 pattern.
// Construct regexp matchers with NewMatcher to pre-compile the pattern once;
// struct literals with MatchRegexp or MatchNotRegexp are compiled on demand.
type Matcher struct {
	Type  MatchType
	Name  string
	Value string

	re *regexp.Regexp
}

// NewMatcher constructs a validated Matcher, compiling anchored RE2 patterns
// ("^(?s:" + value + ")$") for MatchRegexp and MatchNotRegexp.
func NewMatcher(t MatchType, name, value string) (Matcher, error) {
	switch t {
	case MatchEqual, MatchNotEqual:
		return Matcher{Type: t, Name: name, Value: value}, nil
	case MatchRegexp, MatchNotRegexp:
		re, err := regexp.Compile("^(?s:" + value + ")$")
		if err != nil {
			return Matcher{}, fmt.Errorf("history: invalid matcher regexp: %w", err)
		}
		return Matcher{Type: t, Name: name, Value: value, re: re}, nil
	default:
		return Matcher{}, fmt.Errorf("history: unknown matcher type %d", t)
	}
}

// Matches reports whether label value s satisfies m.
func (m Matcher) Matches(s string) bool {
	switch m.Type {
	case MatchEqual:
		return s == m.Value
	case MatchNotEqual:
		return s != m.Value
	case MatchRegexp:
		re := m.re
		if re == nil {
			var err error
			re, err = regexp.Compile("^(?s:" + m.Value + ")$")
			if err != nil {
				return false
			}
		}
		return re.MatchString(s)
	case MatchNotRegexp:
		re := m.re
		if re == nil {
			var err error
			re, err = regexp.Compile("^(?s:" + m.Value + ")$")
			if err != nil {
				return false
			}
		}
		return !re.MatchString(s)
	default:
		return false
	}
}

// Exemplar is a self-contained exemplar observation with owned label pairs.
type Exemplar struct {
	TimestampMs int64
	Value       float64
	Labels      []pipeline.LabelPair
}

func cloneExemplar(ex *Exemplar) *Exemplar {
	if ex == nil {
		return nil
	}
	return &Exemplar{
		TimestampMs: ex.TimestampMs,
		Value:       ex.Value,
		Labels:      cloneLabelPairs(ex.Labels),
	}
}

func exemplarFromCSG(ex csgExemplar) *Exemplar {
	return &Exemplar{
		TimestampMs: ex.TimestampMs,
		Value:       ex.Value,
		Labels:      cloneLabelPairs(ex.Labels),
	}
}

// ScanRequest configures a streaming ReadSnapshot.ScanSeries traversal.
type ScanRequest struct {
	Metric   string
	Matchers []Matcher
	Mem      *limit.BytePool
}

// SeriesHeader carries canonical labels and time-window metadata for one merged
// logical series emitted by ReadSnapshot.ScanSeries. All strings are cloned and
// owned by the caller with zero sub-index symSlab pinning.
type SeriesHeader struct {
	Metric          string
	Labels          []pipeline.LabelPair
	LastTimestampMs int64
	LatestExemplar  *Exemplar
}

type chunkRefCSGSource struct {
	segIdx     int
	segmentSeq uint64
	subBlock   csgSubBlockRef
	chunks     []csgChunkDesc
}

type chunkRefSpoolSource struct {
	segmentSeq uint64
	obs        []csgObservation
}

type taggedExemplar struct {
	ex         *Exemplar
	segmentSeq uint64
}

// ChunkRef is an opaque reference to one merged series's contributing sealed
// segment sub-block chunks and pinned spool observations inside a ReadSnapshot.
type ChunkRef struct {
	csgSources   []chunkRefCSGSource
	spoolSources []chunkRefSpoolSource
	exemplars    []taggedExemplar
}

// RetainedBytes returns the Go heap footprint retained by r across its sealed
// chunk descriptors, copied spool observations (including native histogram
// payloads), and tagged exemplars, accounting for slice backing capacities.
func (r ChunkRef) RetainedBytes() int64 {
	var total int64
	if cap(r.csgSources) > 0 {
		total += int64(cap(r.csgSources)) * int64(unsafe.Sizeof(chunkRefCSGSource{}))
		for i := range r.csgSources {
			total += int64(cap(r.csgSources[i].chunks)) * int64(unsafe.Sizeof(csgChunkDesc{}))
		}
	}
	if cap(r.spoolSources) > 0 {
		total += int64(cap(r.spoolSources)) * int64(unsafe.Sizeof(chunkRefSpoolSource{}))
		for i := range r.spoolSources {
			obs := r.spoolSources[i].obs
			total += int64(cap(obs)) * int64(unsafe.Sizeof(csgObservation{}))
			for j := range obs {
				total += obsPayloadHeapBytes(obs[j])
			}
		}
	}
	if cap(r.exemplars) > 0 {
		total += int64(cap(r.exemplars)) * int64(unsafe.Sizeof(taggedExemplar{}))
		for i := range r.exemplars {
			if ex := r.exemplars[i].ex; ex != nil {
				total += int64(unsafe.Sizeof(Exemplar{})) + labelsHeapBytes(ex.Labels)
			}
		}
	}
	return total
}

// ChunkSlice holds one encoded Prometheus chunkenc payload overlapping a
// ReadSnapshot's [mint, maxt] range, tagged with SegmentSeq for deterministic
// cross-segment last-write-wins deduplication. Callers must invoke Release when
// finished with Data.
type ChunkSlice struct {
	Encoding   chunkenc.Encoding
	Data       []byte
	MinTS      int64
	MaxTS      int64
	SegmentSeq uint64
	Release    func()
}

// LatestPayload holds the decoded latest float or native histogram sample and
// latest exemplar inside [mint, maxt] for one series, used by lazy per-page
// hydration in POST /history/series.
type LatestPayload struct {
	HasValue       bool
	TimestampMs    int64
	IsHistogram    bool
	FloatValue     float64
	Histogram      *histogram.Histogram
	FloatHistogram *histogram.FloatHistogram
	LatestExemplar *Exemplar
}

type snapshotSegment struct {
	src        csgSegmentSource
	segmentSeq uint64
	minTS      int64
	maxTS      int64
	hasTS      bool
}

type snapshotSpool struct {
	root            *os.Root
	relPath         string
	publishedOffset int64
	index           *spoolIndex
	decodedOffset   int64
	segmentSeq      uint64
	minTS           int64
	maxTS           int64
	hasTS           bool
}

// ReadSnapshot is an immutable, ref-counted view of all sealed segments,
// pending closed spools, and the current ActiveSpool (up to its atomic
// publishedOffset) overlapping a clipped [mint, maxt] window.
//
// Callers must invoke Release() when done so open file descriptors and pinned
// scratch files are released deterministically.
type ReadSnapshot struct {
	mgr            *Manager
	obs            selfobs.HistoryObserver
	logger         *slog.Logger
	mint           int64
	maxt           int64
	effRetentionMs *int64

	sr       *segmentReader
	segments []snapshotSegment
	spools   []snapshotSpool

	releaseMu  sync.Mutex
	released   bool
	pinnedRefs []*fileRef

	warningsMu      sync.Mutex
	warnings        []string
	warningSet      map[string]struct{}
	corruptSegments map[int]struct{}
}

func newEmptySnapshot(mint, maxt int64, effRetentionMs *int64, obs selfobs.HistoryObserver, logger *slog.Logger) *ReadSnapshot {
	if obs == nil {
		obs = selfobs.NopHistoryObserver{}
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &ReadSnapshot{
		obs:             obs,
		logger:          logger,
		mint:            mint,
		maxt:            maxt,
		effRetentionMs:  effRetentionMs,
		corruptSegments: make(map[int]struct{}),
	}
}

// Release closes the query-scoped SegmentReader file descriptors strictly
// before releasing all pinned scratch file references. Release is idempotent.
func (s *ReadSnapshot) Release() {
	if s == nil {
		return
	}
	s.releaseMu.Lock()
	if s.released {
		s.releaseMu.Unlock()
		return
	}
	s.released = true
	sr := s.sr
	refs := s.pinnedRefs
	s.pinnedRefs = nil
	s.releaseMu.Unlock()

	if sr != nil {
		_ = sr.Close()
	}
	if s.mgr != nil {
		s.mgr.releaseFileRefs(refs...)
	} else {
		for _, f := range refs {
			if f != nil {
				_ = f.Release()
			}
		}
	}
}

func (s *ReadSnapshot) isReleased() bool {
	if s == nil {
		return true
	}
	s.releaseMu.Lock()
	r := s.released
	s.releaseMu.Unlock()
	return r
}

// EffectiveRetentionStartMs returns the store's effective retention start
// timestamp in Unix milliseconds at the moment the snapshot was taken, or nil
// when history is disabled or the store has zero retained samples.
func (s *ReadSnapshot) EffectiveRetentionStartMs() *int64 {
	if s == nil || s.effRetentionMs == nil {
		return nil
	}
	v := *s.effRetentionMs
	return &v
}

// Warnings returns a copy of deduplicated static warnings accumulated during
// snapshot reads (for example when a corrupt scratch segment is skipped).
func (s *ReadSnapshot) Warnings() []string {
	if s == nil {
		return nil
	}
	s.warningsMu.Lock()
	defer s.warningsMu.Unlock()
	if len(s.warnings) == 0 {
		return nil
	}
	out := make([]string, len(s.warnings))
	copy(out, s.warnings)
	return out
}

func (s *ReadSnapshot) addWarningLocked(w string) {
	if s.warningSet == nil {
		s.warningSet = make(map[string]struct{})
	}
	if _, exists := s.warningSet[w]; exists {
		return
	}
	s.warningSet[w] = struct{}{}
	s.warnings = append(s.warnings, w)
}

func (s *ReadSnapshot) isSegmentCorrupt(segIdx int) bool {
	s.warningsMu.Lock()
	_, ok := s.corruptSegments[segIdx]
	s.warningsMu.Unlock()
	return ok
}

func (s *ReadSnapshot) recordCorruptSegment(segIdx int) {
	s.warningsMu.Lock()
	if s.corruptSegments == nil {
		s.corruptSegments = make(map[int]struct{})
	}
	_, already := s.corruptSegments[segIdx]
	s.corruptSegments[segIdx] = struct{}{}
	s.addWarningLocked(corruptSegmentWarning)
	s.warningsMu.Unlock()

	if !already {
		if s.obs != nil {
			s.obs.ObserveDiskError("read")
		}
		if s.logger != nil {
			s.logger.Warn("skipping corrupt history segment during query")
		}
	}
}

func (s *ReadSnapshot) recordCorruptSpool() {
	s.warningsMu.Lock()
	s.addWarningLocked(corruptSegmentWarning)
	s.warningsMu.Unlock()

	if s.obs != nil {
		s.obs.ObserveDiskError("read")
	}
	if s.logger != nil {
		s.logger.Warn("skipping corrupt history spool during query")
	}
}

// --- Compiled Matchers & Tier-1 Postings Pruning ---

type compiledMatcher struct {
	typ          MatchType
	name         string
	value        string
	re           *regexp.Regexp
	matchesEmpty bool
}

func (m compiledMatcher) matches(v string) bool {
	switch m.typ {
	case MatchEqual:
		return v == m.value
	case MatchNotEqual:
		return v != m.value
	case MatchRegexp:
		return m.re.MatchString(v)
	case MatchNotRegexp:
		return !m.re.MatchString(v)
	default:
		return false
	}
}

type compiledMatcherSet struct {
	impossible          bool
	exactMetric         string
	hasExactMetric      bool
	nameMatchers        []compiledMatcher
	nonNameMatchers     []compiledMatcher
	positiveNonName     []compiledMatcher
	hasNonNameMatchers  bool
	hasPositiveMatchers bool
}

func compileMatcherSet(metric string, matchers []Matcher) (compiledMatcherSet, error) {
	var set compiledMatcherSet
	if metric != "" {
		set.exactMetric = metric
		set.hasExactMetric = true
		set.nameMatchers = append(set.nameMatchers, compiledMatcher{
			typ:          MatchEqual,
			name:         csgMetricNameLabel,
			value:        metric,
			matchesEmpty: false,
		})
	}

	for _, m := range matchers {
		cm := compiledMatcher{
			typ:   m.Type,
			name:  m.Name,
			value: m.Value,
		}
		switch m.Type {
		case MatchEqual:
			cm.matchesEmpty = m.Value == ""
		case MatchNotEqual:
			cm.matchesEmpty = m.Value != ""
		case MatchRegexp:
			re := m.re
			if re == nil {
				var err error
				re, err = regexp.Compile("^(?s:" + m.Value + ")$")
				if err != nil {
					return compiledMatcherSet{}, fmt.Errorf("history: invalid matcher regexp: %w", err)
				}
			}
			cm.re = re
			cm.matchesEmpty = re.MatchString("")
		case MatchNotRegexp:
			re := m.re
			if re == nil {
				var err error
				re, err = regexp.Compile("^(?s:" + m.Value + ")$")
				if err != nil {
					return compiledMatcherSet{}, fmt.Errorf("history: invalid matcher regexp: %w", err)
				}
			}
			cm.re = re
			cm.matchesEmpty = !re.MatchString("")
		default:
			return compiledMatcherSet{}, fmt.Errorf("history: unknown matcher type %d", m.Type)
		}

		if cm.name == csgMetricNameLabel {
			if cm.typ == MatchEqual {
				if cm.value == "" {
					set.impossible = true
				} else if set.hasExactMetric && set.exactMetric != cm.value {
					set.impossible = true
				} else {
					set.exactMetric = cm.value
					set.hasExactMetric = true
				}
			}
			set.nameMatchers = append(set.nameMatchers, cm)
		} else {
			set.nonNameMatchers = append(set.nonNameMatchers, cm)
			set.hasNonNameMatchers = true
			if !cm.matchesEmpty {
				set.positiveNonName = append(set.positiveNonName, cm)
				set.hasPositiveMatchers = true
			}
		}
	}

	if set.hasExactMetric && !set.matchesMetricName(set.exactMetric) {
		set.impossible = true
	}
	return set, nil
}

func (s *compiledMatcherSet) matchesMetricName(name string) bool {
	if s.impossible {
		return false
	}
	for _, m := range s.nameMatchers {
		if !m.matches(name) {
			return false
		}
	}
	return true
}

func (s *compiledMatcherSet) matchesLabels(ls []pipeline.LabelPair) bool {
	if s.impossible {
		return false
	}
	if len(s.nameMatchers) > 0 {
		if !s.matchesMetricName(metricNameFromLabels(ls)) {
			return false
		}
	}
	for _, m := range s.nonNameMatchers {
		val := lookupCanonicalLabel(ls, m.name)
		if !m.matches(val) {
			return false
		}
	}
	return true
}

func (s *compiledMatcherSet) matchesNonNameLabels(ls []pipeline.LabelPair) bool {
	for _, m := range s.nonNameMatchers {
		val := lookupCanonicalLabel(ls, m.name)
		if !m.matches(val) {
			return false
		}
	}
	return true
}

func lookupCanonicalLabel(ls []pipeline.LabelPair, name string) string {
	idx, ok := slices.BinarySearchFunc(ls, name, func(lp pipeline.LabelPair, target string) int {
		return strings.Compare(lp.Name, target)
	})
	if !ok {
		return ""
	}
	return ls[idx].Value
}

func intersectSortedUint32(a, b []uint32) []uint32 {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	out := make([]uint32, 0, min(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

func (s *ReadSnapshot) selectSegmentCandidateOrds(
	src csgSegmentSource,
	toc *csgTOC,
	cm *compiledMatcherSet,
	mem *limit.BytePool,
) ([]uint32, error) {
	if toc == nil || len(toc.metrics) == 0 {
		return nil, nil
	}

	var cands []uint32
	if cm.hasExactMetric {
		ord, tm, ok := toc.findMetric(cm.exactMetric)
		if !ok || tm.maxTS < s.mint || tm.minTS > s.maxt {
			return nil, nil
		}
		cands = []uint32{ord}
	} else {
		for i := range toc.metrics {
			tm := &toc.metrics[i]
			if tm.maxTS < s.mint || tm.minTS > s.maxt {
				continue
			}
			if !cm.matchesMetricName(tm.name) {
				continue
			}
			ord, err := checkedUint32(i)
			if err != nil {
				return nil, errCorruptSegment
			}
			cands = append(cands, ord)
		}
	}

	if len(cands) == 0 || !cm.hasPositiveMatchers {
		return cands, nil
	}

	postings, relPost, err := s.sr.readPostingsWithMem(src, len(toc.metrics), mem)
	if err != nil {
		return nil, err
	}
	defer relPost()

	for _, m := range cm.positiveNonName {
		if m.typ == MatchEqual && m.value != "" {
			ords, _, allMetrics, found := postings.metricsForLabelValue(m.name, m.value)
			if !found {
				return nil, nil
			}
			if allMetrics {
				continue
			}
			cands = intersectSortedUint32(cands, ords)
		} else {
			ords, allMetrics, found := postings.metricsForLabel(m.name)
			if !found {
				return nil, nil
			}
			if allMetrics {
				continue
			}
			cands = intersectSortedUint32(cands, ords)
		}
		if len(cands) == 0 {
			return nil, nil
		}
	}

	return cands, nil
}

// --- MetricNames ---

// MetricNames returns the sorted unique __name__ values matching matchers with
// at least one sample or exemplar overlapping the snapshot's clipped [mint, maxt]
// window across sealed .csg segments, pending spools, and the ActiveSpool.
func (s *ReadSnapshot) MetricNames(
	ctx context.Context,
	matchers []Matcher,
	mem *limit.BytePool,
) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.isReleased() {
		return nil, os.ErrClosed
	}

	cm, err := compileMatcherSet("", matchers)
	if err != nil {
		return nil, err
	}
	if cm.impossible || s.maxt < s.mint {
		return nil, nil
	}

	// As in ScanSeries: optional chunk read-ahead gives its pool bytes back
	// before this call charges the pool.
	if s.sr != nil {
		s.sr.dropChunkWindows()
	}

	res := &poolReservation{pool: mem}
	defer res.release()

	nameSet := make(map[string]struct{})
	addName := func(name string) error {
		if _, exists := nameSet[name]; exists {
			return nil
		}
		if err := res.reserve(int64(len(name)) + int64(unsafe.Sizeof(""))); err != nil {
			return err
		}
		nameSet[strings.Clone(name)] = struct{}{}
		return nil
	}

	for segIdx := range s.segments {
		if s.sr == nil {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.isSegmentCorrupt(segIdx) {
			continue
		}
		seg := s.segments[segIdx]
		if !seg.hasTS || seg.maxTS < s.mint || seg.minTS > s.maxt {
			continue
		}
		src := seg.src
		if src.env.tocLen == 0 || src.env.fileSize == 0 {
			env, envErr := s.sr.readEnvelope(src)
			if envErr != nil {
				if errors.Is(envErr, errCorruptSegment) {
					s.recordCorruptSegment(segIdx)
					continue
				}
				return nil, envErr
			}
			src.env = env
		}

		toc, relTOC, tocErr := s.sr.readTOCWithMem(src, mem)
		if tocErr != nil {
			if errors.Is(tocErr, errCorruptSegment) {
				s.recordCorruptSegment(segIdx)
				continue
			}
			return nil, tocErr
		}

		cands, candErr := s.selectSegmentCandidateOrds(src, toc, &cm, mem)
		if candErr != nil {
			relTOC()
			if errors.Is(candErr, errCorruptSegment) {
				s.recordCorruptSegment(segIdx)
				continue
			}
			return nil, candErr
		}

		segCorrupt := false
		for _, ord := range cands {
			if err := ctx.Err(); err != nil {
				relTOC()
				return nil, err
			}
			tm := &toc.metrics[ord]
			if _, exists := nameSet[tm.name]; exists {
				continue
			}
			if !cm.hasNonNameMatchers && s.mint <= tm.minTS && tm.maxTS <= s.maxt {
				if err := addName(tm.name); err != nil {
					relTOC()
					return nil, err
				}
				continue
			}

			matched, subErr := s.metricHasMatchInSegment(ctx, src, tm.subBlocks, &cm, mem)
			if subErr != nil {
				if errors.Is(subErr, errCorruptSegment) {
					s.recordCorruptSegment(segIdx)
					segCorrupt = true
					break
				}
				relTOC()
				return nil, subErr
			}
			if matched {
				if err := addName(tm.name); err != nil {
					relTOC()
					return nil, err
				}
			}
		}
		relTOC()
		if segCorrupt {
			continue
		}
	}

	for _, sp := range s.spools {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if sp.publishedOffset <= 0 || !sp.hasTS || sp.maxTS < s.mint || sp.minTS > s.maxt {
			continue
		}
		series, relSpool, spErr := scanSpoolFiltered(ctx, scanSpoolOptions{
			Root:            sp.root,
			RelPath:         sp.relPath,
			PublishedOffset: sp.publishedOffset,
			Mem:             mem,
			Index:           sp.index,
			DecodedOffset:   sp.decodedOffset,
		}, &cm, s.mint, s.maxt, false)
		if spErr != nil {
			if errors.Is(spErr, errCorruptSpool) {
				s.recordCorruptSpool()
				continue
			}
			return nil, spErr
		}
		for i := range series {
			if err := addName(metricNameFromLabels(series[i].Labels)); err != nil {
				relSpool()
				return nil, err
			}
		}
		relSpool()
	}

	if len(nameSet) == 0 {
		return nil, nil
	}
	countU32, err := checkedUint32(len(nameSet))
	if err != nil {
		return nil, limit.ErrPoolLimitExceeded
	}
	if err := res.reserveSlice(countU32, unsafe.Sizeof("")); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(nameSet))
	for name := range nameSet {
		out = append(out, name)
	}
	slices.Sort(out)
	return out, nil
}

func (s *ReadSnapshot) metricHasMatchInSegment(
	ctx context.Context,
	src csgSegmentSource,
	subBlocks []csgSubBlockRef,
	cm *compiledMatcherSet,
	mem *limit.BytePool,
) (bool, error) {
	for _, sb := range subBlocks {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		subIdx, relSub, err := s.sr.readSubIndexWithMem(src, sb, mem)
		if err != nil {
			return false, err
		}
		found := false
		for i := range subIdx.series {
			if !s.seriesOverlapsWindow(subIdx, i) {
				continue
			}
			if cm.hasNonNameMatchers {
				ls := subIdx.seriesLabels(i)
				if !cm.matchesNonNameLabels(ls) {
					continue
				}
			}
			found = true
			break
		}
		relSub()
		if found {
			return true, nil
		}
	}
	return false, nil
}

func (s *ReadSnapshot) seriesOverlapsWindow(subIdx *csgSubIndex, idx int) bool {
	for _, cd := range subIdx.seriesChunks(idx) {
		if cd.maxTS >= s.mint && cd.minTS <= s.maxt {
			return true
		}
	}
	desc := subIdx.series[idx]
	if desc.exemplarIdx >= 0 {
		ex := subIdx.exemplars[desc.exemplarIdx]
		if ex.timestampMs >= s.mint && ex.timestampMs <= s.maxt {
			return true
		}
	}
	return false
}

// --- ScanSeries ---

type scanSegmentPlan struct {
	segIdx     int
	segmentSeq uint64
	src        csgSegmentSource
	metrics    []csgTOCMetric
	metricPos  int
}

type scanSpoolPlan struct {
	segmentSeq uint64
	series     []csgSeriesInput
	release    func()
	pos        int
}

// scanCursorBudgetBytes caps the decoded sub-index bytes one ScanSeries metric
// merge keeps pinned across all of its segment cursors: a fixed 4 MiB, whatever
// the segment count and whatever the query pool size. Each cursor
// gets an equal share; a sub-index larger than its share is held as a compact
// window of consecutive series that is refilled from disk as the merge moves
// on, instead of pinning the whole sub-index for every one of 96 segments.
const scanCursorBudgetBytes = 4 << 20

type snapshotSubBlockCursor struct {
	snap       *ReadSnapshot
	segIdx     int
	segmentSeq uint64
	src        csgSegmentSource
	subBlocks  []csgSubBlockRef
	cm         *compiledMatcherSet
	mem        *limit.BytePool
	// budget is this cursor's share of scanCursorBudgetBytes; <= 0 pins
	// whole sub-indexes.
	budget int64

	nextSubBlk int
	curSubBlk  csgSubBlockRef
	curSubIdx  *csgSubIndex
	curRelease func()
	seriesIdx  int
	curLabels  []pipeline.LabelPair
	valid      bool

	// windowed reports that curSubIdx is a compact window over source series
	// [windowEnd-len(curSubIdx.series), windowEnd) of a sub-block holding
	// subTotal series.
	windowed  bool
	windowEnd int
	subTotal  int
}

func (c *snapshotSubBlockCursor) close() {
	if c.curRelease != nil {
		c.curRelease()
		c.curRelease = nil
	}
	c.curSubIdx = nil
	c.curLabels = nil
	c.valid = false
}

func (c *snapshotSubBlockCursor) advance(ctx context.Context) error {
	if c.valid {
		c.seriesIdx++
	}
	for {
		if c.curSubIdx != nil {
			for c.seriesIdx < len(c.curSubIdx.series) {
				if c.seriesIdx%spoolCtxCheckInterval == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if !c.snap.seriesOverlapsWindow(c.curSubIdx, c.seriesIdx) {
					c.seriesIdx++
					continue
				}
				ls := c.curSubIdx.seriesLabels(c.seriesIdx)
				if c.cm.hasNonNameMatchers && !c.cm.matchesNonNameLabels(ls) {
					c.seriesIdx++
					continue
				}
				c.curLabels = ls
				c.valid = true
				return nil
			}
			// Release finished sub-index before loading next sub-block.
			if c.curRelease != nil {
				c.curRelease()
				c.curRelease = nil
			}
			c.curSubIdx = nil
			c.curLabels = nil
			c.valid = false

			if c.windowed && c.windowEnd < c.subTotal {
				// Refill the next window of the same sub-block.
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := c.load(c.curSubBlk, c.windowEnd); err != nil {
					return err
				}
				continue
			}
		}

		if c.nextSubBlk >= len(c.subBlocks) {
			c.valid = false
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		ref := c.subBlocks[c.nextSubBlk]
		c.nextSubBlk++
		if err := c.load(ref, 0); err != nil {
			return err
		}
	}
}

// load decodes sub-block ref and makes series from onward current. A
// sub-index within the cursor's budget is pinned whole; a larger one is copied
// into a compact window of as many consecutive series as fit the budget (at
// least one) and the full decode is released straight away. A corrupt segment
// is recorded and ends the cursor.
func (c *snapshotSubBlockCursor) load(ref csgSubBlockRef, from int) error {
	c.windowed = false
	subIdx, rel, err := c.snap.sr.readSubIndexWithMem(c.src, ref, c.mem)
	if err != nil {
		if errors.Is(err, errCorruptSegment) {
			c.snap.recordCorruptSegment(c.segIdx)
			c.nextSubBlk = len(c.subBlocks)
			c.valid = false
			return nil
		}
		return err
	}
	c.curSubBlk = ref
	c.seriesIdx = 0
	if from == 0 && (c.budget <= 0 || subIndexRetainedBytes(subIdx) <= c.budget) {
		c.curSubIdx = subIdx
		c.curRelease = rel
		return nil
	}
	total := len(subIdx.series)
	if from >= total {
		rel()
		return nil
	}
	res := poolReservation{pool: c.mem}
	win, end, err := compactSubIndexWindow(subIdx, from, c.budget, &res)
	rel()
	if err != nil {
		res.release()
		return err
	}
	c.curSubIdx = win
	c.curRelease = res.releaseFunc()
	c.windowed = true
	c.windowEnd = end
	c.subTotal = total
	return nil
}

// subIndexBytes is the pool charge parseSubIndex makes for a sub-index with
// the given element counts and symbol slab length.
func subIndexBytes(syms, slab, series, labelSyms, chunks, exemplars, exemplarLabels int) int64 {
	return int64(unsafe.Sizeof(csgSubIndex{})) +
		int64(syms)*int64(unsafe.Sizeof(csgSymbolSpan{})) +
		int64(slab) +
		int64(series)*int64(unsafe.Sizeof(csgSeriesDesc{})) +
		int64(labelSyms+exemplarLabels)*int64(unsafe.Sizeof(csgLabelSym{})) +
		int64(chunks)*int64(unsafe.Sizeof(csgChunkDesc{})) +
		int64(exemplars)*int64(unsafe.Sizeof(csgExemplarDesc{}))
}

func subIndexRetainedBytes(s *csgSubIndex) int64 {
	return subIndexBytes(len(s.symSpans), len(s.symSlab), len(s.series), len(s.labelSyms),
		len(s.chunks), len(s.exemplars), len(s.exemplarLabels))
}

// compactSubIndexWindow copies source series [from, end) of src into a
// standalone sub-index carrying only the symbols those series reference, in
// their original ascending order. end is the largest bound whose retained
// bytes fit budget, always taking at least one series. The window's bytes are
// charged to res before allocation; a transient symbol remap is charged and
// released inside the call.
func compactSubIndexWindow(src *csgSubIndex, from int, budget int64, res *poolReservation) (*csgSubIndex, int, error) {
	symCount, err := checkedUint32(len(src.symSpans))
	if err != nil {
		return nil, 0, limit.ErrPoolLimitExceeded
	}
	scratch := poolReservation{pool: res.pool}
	defer scratch.release()
	if err := scratch.reserveSlice(symCount, unsafe.Sizeof(uint32(0))); err != nil {
		return nil, 0, err
	}
	// remap[id] is 0 for an unused source symbol, else 1 while sizing and
	// newID+1 once assigned.
	remap := make([]uint32, len(src.symSpans))
	var added []uint32

	var syms, slab, labelSyms, chunks, exemplars, exLabels int
	markSyms := func(pairs []csgLabelSym) {
		for _, p := range pairs {
			for _, id := range [2]uint32{p.nameSym, p.valSym} {
				if remap[id] == 0 {
					remap[id] = 1
					added = append(added, id)
					syms++
					slab += int(src.symSpans[id].len)
				}
			}
		}
	}

	end := from
	for end < len(src.series) {
		desc := src.series[end]
		added = added[:0]
		prev := [6]int{syms, slab, labelSyms, chunks, exemplars, exLabels}
		lsyms := src.labelSyms[desc.labelOff : desc.labelOff+desc.labelLen]
		markSyms(lsyms)
		labelSyms += len(lsyms)
		chunks += int(desc.chunkLen)
		if desc.exemplarIdx >= 0 {
			ex := src.exemplars[desc.exemplarIdx]
			exSyms := src.exemplarLabels[ex.labelOff : ex.labelOff+ex.labelLen]
			markSyms(exSyms)
			exemplars++
			exLabels += len(exSyms)
		}
		if end > from && subIndexBytes(syms, slab, end+1-from, labelSyms, chunks, exemplars, exLabels) > budget {
			for _, id := range added {
				remap[id] = 0
			}
			syms, slab, labelSyms, chunks, exemplars, exLabels = prev[0], prev[1], prev[2], prev[3], prev[4], prev[5]
			break
		}
		end++
	}

	if err := res.reserve(subIndexBytes(syms, slab, end-from, labelSyms, chunks, exemplars, exLabels)); err != nil {
		return nil, 0, err
	}

	out := &csgSubIndex{
		symSpans:       make([]csgSymbolSpan, 0, syms),
		series:         make([]csgSeriesDesc, 0, end-from),
		labelSyms:      make([]csgLabelSym, 0, labelSyms),
		chunks:         make([]csgChunkDesc, 0, chunks),
		exemplars:      make([]csgExemplarDesc, 0, exemplars),
		exemplarLabels: make([]csgLabelSym, 0, exLabels),
	}
	var sb strings.Builder
	sb.Grow(slab)
	for id := range remap {
		if remap[id] == 0 {
			continue
		}
		sym := src.symbol(uint32(id)) //nolint:gosec // id < len(symSpans) fits uint32 (checked above)
		out.symSpans = append(out.symSpans, csgSymbolSpan{
			off: uint32(sb.Len()), //nolint:gosec // slab <= len(src.symSlab) fits uint32
			len: uint32(len(sym)), //nolint:gosec // symbol length came from a uint32 span
		})
		sb.WriteString(sym)
		remap[id] = uint32(len(out.symSpans)) //nolint:gosec // <= symCount
	}
	out.symSlab = sb.String()

	mapPairs := func(dst []csgLabelSym, pairs []csgLabelSym) []csgLabelSym {
		for _, p := range pairs {
			dst = append(dst, csgLabelSym{nameSym: remap[p.nameSym] - 1, valSym: remap[p.valSym] - 1})
		}
		return dst
	}
	for i := from; i < end; i++ {
		desc := src.series[i]
		nd := desc
		nd.labelOff = uint32(len(out.labelSyms)) //nolint:gosec // bounded by the source sub-index counts
		out.labelSyms = mapPairs(out.labelSyms, src.labelSyms[desc.labelOff:desc.labelOff+desc.labelLen])
		nd.chunkOff = uint32(len(out.chunks)) //nolint:gosec // bounded by the source sub-index counts
		out.chunks = append(out.chunks, src.chunks[desc.chunkOff:desc.chunkOff+desc.chunkLen]...)
		if desc.exemplarIdx >= 0 {
			ex := src.exemplars[desc.exemplarIdx]
			nex := ex
			nex.labelOff = uint32(len(out.exemplarLabels)) //nolint:gosec // bounded by the source sub-index counts
			out.exemplarLabels = mapPairs(out.exemplarLabels, src.exemplarLabels[ex.labelOff:ex.labelOff+ex.labelLen])
			nd.exemplarIdx = int32(len(out.exemplars)) //nolint:gosec // bounded by the source exemplar count
			out.exemplars = append(out.exemplars, nex)
		}
		out.series = append(out.series, nd)
	}
	return out, end, nil
}

type snapshotSpoolMetricCursor struct {
	segmentSeq uint64
	series     []csgSeriesInput
	idx        int
}

func (c *snapshotSpoolMetricCursor) valid() bool {
	return c.idx < len(c.series)
}

func (c *snapshotSpoolMetricCursor) curLabels() []pipeline.LabelPair {
	return c.series[c.idx].Labels
}

// ScanSeries streams logical series overlapping the snapshot's [mint, maxt]
// window in canonical (__name__ asc, labels.Compare asc) order across all
// sealed .csg segments, pending closed spools, and the live ActiveSpool, with
// zero chunk payload I/O during scanning.
func (s *ReadSnapshot) ScanSeries(
	ctx context.Context,
	req ScanRequest,
	onSeries func(SeriesHeader, ChunkRef) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.isReleased() {
		return os.ErrClosed
	}
	if onSeries == nil {
		return errors.New("history: nil ScanSeries callback")
	}

	cm, err := compileMatcherSet(req.Metric, req.Matchers)
	if err != nil {
		return err
	}
	if cm.impossible || s.maxt < s.mint {
		return nil
	}

	// Chunk read-ahead windows from earlier ReadChunks calls give their pool
	// bytes back before this scan and its caller charge the pool again.
	if s.sr != nil {
		s.sr.dropChunkWindows()
	}

	metaRes := &poolReservation{pool: req.Mem}
	defer metaRes.release()

	var segPlans []scanSegmentPlan
	for segIdx := range s.segments {
		if s.sr == nil {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.isSegmentCorrupt(segIdx) {
			continue
		}
		seg := s.segments[segIdx]
		if !seg.hasTS || seg.maxTS < s.mint || seg.minTS > s.maxt {
			continue
		}
		src := seg.src
		if src.env.tocLen == 0 || src.env.fileSize == 0 {
			env, envErr := s.sr.readEnvelope(src)
			if envErr != nil {
				if errors.Is(envErr, errCorruptSegment) {
					s.recordCorruptSegment(segIdx)
					continue
				}
				return envErr
			}
			src.env = env
		}

		toc, relTOC, tocErr := s.sr.readTOCWithMem(src, req.Mem)
		if tocErr != nil {
			if errors.Is(tocErr, errCorruptSegment) {
				s.recordCorruptSegment(segIdx)
				continue
			}
			return tocErr
		}

		cands, candErr := s.selectSegmentCandidateOrds(src, toc, &cm, req.Mem)
		if candErr != nil {
			relTOC()
			if errors.Is(candErr, errCorruptSegment) {
				s.recordCorruptSegment(segIdx)
				continue
			}
			return candErr
		}

		if len(cands) == 0 {
			relTOC()
			continue
		}

		// Copy only matched TOC metric entries so full TOCs are released
		// immediately (keeping peak TOC RAM bounded to 1 TOC across 96 segments).
		candCountU32, err := checkedUint32(len(cands))
		if err != nil {
			relTOC()
			return limit.ErrPoolLimitExceeded
		}
		if err := metaRes.reserveSlice(candCountU32, unsafe.Sizeof(csgTOCMetric{})); err != nil {
			relTOC()
			return err
		}
		matchedMetrics := make([]csgTOCMetric, 0, len(cands))
		for _, ord := range cands {
			tm := toc.metrics[ord]
			if err := metaRes.reserve(int64(len(tm.name))); err != nil {
				relTOC()
				return err
			}
			sbCountU32, err := checkedUint32(len(tm.subBlocks))
			if err != nil {
				relTOC()
				return limit.ErrPoolLimitExceeded
			}
			if err := metaRes.reserveSlice(sbCountU32, unsafe.Sizeof(csgSubBlockRef{})); err != nil {
				relTOC()
				return err
			}
			sbs := make([]csgSubBlockRef, len(tm.subBlocks))
			copy(sbs, tm.subBlocks)
			matchedMetrics = append(matchedMetrics, csgTOCMetric{
				name:        strings.Clone(tm.name),
				minTS:       tm.minTS,
				maxTS:       tm.maxTS,
				seriesCount: tm.seriesCount,
				subBlocks:   sbs,
			})
		}
		relTOC()

		segPlans = append(segPlans, scanSegmentPlan{
			segIdx:     segIdx,
			segmentSeq: seg.segmentSeq,
			src:        src,
			metrics:    matchedMetrics,
		})
	}

	var spoolPlans []scanSpoolPlan
	defer func() {
		for i := range spoolPlans {
			if spoolPlans[i].release != nil {
				spoolPlans[i].release()
				spoolPlans[i].release = nil
			}
		}
	}()

	for _, sp := range s.spools {
		if err := ctx.Err(); err != nil {
			return err
		}
		if sp.publishedOffset <= 0 || !sp.hasTS || sp.maxTS < s.mint || sp.minTS > s.maxt {
			continue
		}
		series, relSpool, spErr := scanSpoolFiltered(ctx, scanSpoolOptions{
			Root:            sp.root,
			RelPath:         sp.relPath,
			PublishedOffset: sp.publishedOffset,
			Mem:             req.Mem,
			Index:           sp.index,
			DecodedOffset:   sp.decodedOffset,
		}, &cm, s.mint, s.maxt, true)
		if spErr != nil {
			if errors.Is(spErr, errCorruptSpool) {
				s.recordCorruptSpool()
				continue
			}
			return spErr
		}
		if len(series) == 0 {
			relSpool()
			continue
		}
		spoolPlans = append(spoolPlans, scanSpoolPlan{
			segmentSeq: sp.segmentSeq,
			series:     series,
			release:    relSpool,
		})
	}

	// Metric-by-metric streaming merge in ascending __name__ order.
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		var (
			minMetric string
			hasMin    bool
		)
		for i := range segPlans {
			p := &segPlans[i]
			if p.metricPos >= len(p.metrics) || s.isSegmentCorrupt(p.segIdx) {
				continue
			}
			name := p.metrics[p.metricPos].name
			if !hasMin || name < minMetric {
				minMetric = name
				hasMin = true
			}
		}
		for i := range spoolPlans {
			p := &spoolPlans[i]
			if p.pos >= len(p.series) {
				continue
			}
			name := metricNameFromLabels(p.series[p.pos].Labels)
			if !hasMin || name < minMetric {
				minMetric = name
				hasMin = true
			}
		}
		if !hasMin {
			return nil
		}

		var segCursors []snapshotSubBlockCursor
		for i := range segPlans {
			p := &segPlans[i]
			if p.metricPos >= len(p.metrics) || s.isSegmentCorrupt(p.segIdx) {
				continue
			}
			if p.metrics[p.metricPos].name != minMetric {
				continue
			}
			tm := p.metrics[p.metricPos]
			p.metricPos++
			segCursors = append(segCursors, snapshotSubBlockCursor{
				snap:       s,
				segIdx:     p.segIdx,
				segmentSeq: p.segmentSeq,
				src:        p.src,
				subBlocks:  tm.subBlocks,
				cm:         &cm,
				mem:        req.Mem,
			})
		}

		var spoolCursors []snapshotSpoolMetricCursor
		for i := range spoolPlans {
			p := &spoolPlans[i]
			if p.pos >= len(p.series) {
				continue
			}
			if metricNameFromLabels(p.series[p.pos].Labels) != minMetric {
				continue
			}
			start := p.pos
			end := start + 1
			for end < len(p.series) && metricNameFromLabels(p.series[end].Labels) == minMetric {
				end++
			}
			p.pos = end
			spoolCursors = append(spoolCursors, snapshotSpoolMetricCursor{
				segmentSeq: p.segmentSeq,
				series:     p.series[start:end],
			})
		}

		if err := s.mergeMetricSeries(ctx, minMetric, segCursors, spoolCursors, onSeries); err != nil {
			return err
		}
	}
}

func (s *ReadSnapshot) mergeMetricSeries(
	ctx context.Context,
	metricName string,
	segCursors []snapshotSubBlockCursor,
	spoolCursors []snapshotSpoolMetricCursor,
	onSeries func(SeriesHeader, ChunkRef) error,
) error {
	defer func() {
		for i := range segCursors {
			segCursors[i].close()
		}
	}()

	if n := int64(len(segCursors)); n > 0 {
		perCursor := scanCursorBudgetBytes / n
		for i := range segCursors {
			segCursors[i].budget = perCursor
		}
	}
	for i := range segCursors {
		if err := segCursors[i].advance(ctx); err != nil {
			return err
		}
	}

	matchSeg := make([]int, 0, len(segCursors))
	matchSpool := make([]int, 0, len(spoolCursors))
	clonedMetric := strings.Clone(metricName)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		matchSeg = matchSeg[:0]
		matchSpool = matchSpool[:0]
		var minLabels []pipeline.LabelPair

		for i := range segCursors {
			if !segCursors[i].valid {
				continue
			}
			if minLabels == nil {
				minLabels = segCursors[i].curLabels
				matchSeg = append(matchSeg, i)
				continue
			}
			c := compareLabelPairs(segCursors[i].curLabels, minLabels)
			if c < 0 {
				minLabels = segCursors[i].curLabels
				matchSeg = matchSeg[:0]
				matchSeg = append(matchSeg, i)
			} else if c == 0 {
				matchSeg = append(matchSeg, i)
			}
		}

		for i := range spoolCursors {
			if !spoolCursors[i].valid() {
				continue
			}
			ls := spoolCursors[i].curLabels()
			if minLabels == nil {
				minLabels = ls
				matchSpool = append(matchSpool, i)
				continue
			}
			c := compareLabelPairs(ls, minLabels)
			if c < 0 {
				minLabels = ls
				matchSeg = matchSeg[:0]
				matchSpool = matchSpool[:0]
				matchSpool = append(matchSpool, i)
			} else if c == 0 {
				matchSpool = append(matchSpool, i)
			}
		}

		if minLabels == nil {
			return nil
		}

		var (
			ref          ChunkRef
			lastTS       int64
			hasLastTS    bool
			bestEx       *Exemplar
			bestExSeq    uint64
			updateLastTS = func(ts int64) {
				if !hasLastTS || ts > lastTS {
					hasLastTS = true
					lastTS = ts
				}
			}
			considerEx = func(ex *Exemplar, seq uint64) {
				if ex == nil || ex.TimestampMs < s.mint || ex.TimestampMs > s.maxt {
					return
				}
				updateLastTS(ex.TimestampMs)
				ref.exemplars = append(ref.exemplars, taggedExemplar{ex: ex, segmentSeq: seq})
				if bestEx == nil ||
					ex.TimestampMs > bestEx.TimestampMs ||
					(ex.TimestampMs == bestEx.TimestampMs && seq >= bestExSeq) {
					bestEx = ex
					bestExSeq = seq
				}
			}
		)

		for _, idx := range matchSeg {
			cur := &segCursors[idx]
			rawChunks := cur.curSubIdx.seriesChunks(cur.seriesIdx)
			var overlapping []csgChunkDesc
			for _, cd := range rawChunks {
				if cd.maxTS >= s.mint && cd.minTS <= s.maxt {
					overlapping = append(overlapping, cd)
					ts := min(cd.maxTS, s.maxt)
					updateLastTS(ts)
				}
			}
			if len(overlapping) > 0 {
				ref.csgSources = append(ref.csgSources, chunkRefCSGSource{
					segIdx:     cur.segIdx,
					segmentSeq: cur.segmentSeq,
					subBlock:   cur.curSubBlk,
					chunks:     overlapping,
				})
			}
			if ex, ok := cur.curSubIdx.seriesExemplar(cur.seriesIdx); ok {
				if ex.TimestampMs >= s.mint && ex.TimestampMs <= s.maxt {
					considerEx(exemplarFromCSG(ex), cur.segmentSeq)
				}
			}
		}

		for _, idx := range matchSpool {
			cur := &spoolCursors[idx]
			ser := cur.series[cur.idx]
			if len(ser.Observations) > 0 {
				obsCopy := make([]csgObservation, len(ser.Observations))
				copy(obsCopy, ser.Observations)
				ref.spoolSources = append(ref.spoolSources, chunkRefSpoolSource{
					segmentSeq: cur.segmentSeq,
					obs:        obsCopy,
				})
				updateLastTS(obsCopy[len(obsCopy)-1].TimestampMs)
			}
			if ser.Exemplar != nil {
				if ser.Exemplar.TimestampMs >= s.mint && ser.Exemplar.TimestampMs <= s.maxt {
					considerEx(exemplarFromCSG(*ser.Exemplar), cur.segmentSeq)
				}
			}
		}

		hdr := SeriesHeader{
			Metric:          clonedMetric,
			Labels:          cloneLabelPairs(minLabels),
			LastTimestampMs: lastTS,
			LatestExemplar:  cloneExemplar(bestEx),
		}

		if err := onSeries(hdr, ref); err != nil {
			return err
		}

		for _, idx := range matchSeg {
			if err := segCursors[idx].advance(ctx); err != nil {
				return err
			}
		}
		for _, idx := range matchSpool {
			spoolCursors[idx].idx++
		}
	}
}

// --- ReadChunks ---

// ReadChunks reads overlapping raw chunkenc payloads from .csg sub-blocks and
// encodes overlapping pinned spool observations into uniform chunkenc payloads,
// charging mem BEFORE allocations and returning slices sorted by
// (MinTS asc, SegmentSeq asc). On error, all partially acquired BytePool bytes
// are released cleanly.
func (s *ReadSnapshot) ReadChunks(
	ctx context.Context,
	ref ChunkRef,
	mem *limit.BytePool,
) ([]ChunkSlice, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.isReleased() {
		return nil, os.ErrClosed
	}

	var out []ChunkSlice
	releaseAll := func() {
		for i := range out {
			if out[i].Release != nil {
				out[i].Release()
			}
		}
		clear(out)
		out = nil
	}

	for _, csgSrc := range ref.csgSources {
		if s.sr == nil || s.isSegmentCorrupt(csgSrc.segIdx) || csgSrc.segIdx < 0 || csgSrc.segIdx >= len(s.segments) {
			continue
		}
		src := s.segments[csgSrc.segIdx].src
		for _, desc := range csgSrc.chunks {
			if err := ctx.Err(); err != nil {
				releaseAll()
				return nil, err
			}
			if desc.maxTS < s.mint || desc.minTS > s.maxt {
				continue
			}
			raw, rel, err := s.sr.readChunkBytesWithMem(src, csgSrc.subBlock, desc, mem)
			if err != nil {
				if errors.Is(err, errCorruptSegment) {
					s.recordCorruptSegment(csgSrc.segIdx)
					break
				}
				releaseAll()
				return nil, err
			}
			if _, hdrErr := decodeCSGChunk(desc.enc, raw); hdrErr != nil {
				rel()
				s.recordCorruptSegment(csgSrc.segIdx)
				break
			}
			out = append(out, ChunkSlice{
				Encoding:   desc.enc,
				Data:       raw,
				MinTS:      desc.minTS,
				MaxTS:      desc.maxTS,
				SegmentSeq: csgSrc.segmentSeq,
				Release:    rel,
			})
		}
	}

	for _, spSrc := range ref.spoolSources {
		if err := ctx.Err(); err != nil {
			releaseAll()
			return nil, err
		}
		if len(spSrc.obs) == 0 {
			continue
		}

		// Charge an upfront working estimate (including native histogram
		// payloads copied/encoded inside chunkenc) before allocating encoded
		// chunks, acquire exact cap(ec.data) for every retained ChunkSlice,
		// and release estWork strictly after retained bytes are accounted.
		estWork := int64(len(spSrc.obs)) * 32
		for i := range spSrc.obs {
			estWork += obsPayloadHeapBytes(spSrc.obs[i])
		}
		if estWork < 256 {
			estWork = 256
		}
		if mem != nil {
			if err := s.acquireEvictingReadAhead(mem, estWork); err != nil {
				releaseAll()
				return nil, err
			}
		}
		encoded, _, _, encErr := encodeSeriesObservations(spSrc.obs)
		if encErr != nil {
			if mem != nil {
				mem.Release(estWork)
			}
			releaseAll()
			return nil, encErr
		}

		for _, ec := range encoded {
			if ec.maxTS < s.mint || ec.minTS > s.maxt {
				continue
			}
			nBytes := int64(cap(ec.data))
			if mem != nil {
				if err := s.acquireEvictingReadAhead(mem, nBytes); err != nil {
					mem.Release(estWork)
					releaseAll()
					return nil, err
				}
			}
			out = append(out, ChunkSlice{
				Encoding:   ec.enc,
				Data:       ec.data,
				MinTS:      ec.minTS,
				MaxTS:      ec.maxTS,
				SegmentSeq: spSrc.segmentSeq,
				Release:    makeMemRelease(mem, nBytes),
			})
		}
		if mem != nil {
			mem.Release(estWork)
		}
	}

	slices.SortFunc(out, func(a, b ChunkSlice) int {
		if c := cmp.Compare(a.MinTS, b.MinTS); c != 0 {
			return c
		}
		return cmp.Compare(a.SegmentSeq, b.SegmentSeq)
	})

	return out, nil
}

// acquireEvictingReadAhead charges n bytes to mem. When the pool is short it
// drops the snapshot's optional chunk read-ahead windows and retries once, so
// read-ahead never fails a read the pool could satisfy without it.
func (s *ReadSnapshot) acquireEvictingReadAhead(mem *limit.BytePool, n int64) error {
	err := mem.TryAcquire(n)
	if err == nil || s.sr == nil || !s.sr.dropChunkWindows() {
		return err
	}
	return mem.TryAcquire(n)
}

// --- ReadLatestPayload ---

type latestChunkCandidate struct {
	segIdx       int
	segmentSeq   uint64
	subBlock     csgSubBlockRef
	desc         csgChunkDesc
	upperBoundTS int64
}

// ReadLatestPayload lazily decodes only the latest overlapping chunk(s) inside
// [mint, maxt] (clipped to the snapshot's bounds) to return the exact latest
// float or native histogram value and latest exemplar for POST /history/series.
func (s *ReadSnapshot) ReadLatestPayload(
	ctx context.Context,
	ref ChunkRef,
	mint, maxt int64,
) (LatestPayload, error) {
	if err := ctx.Err(); err != nil {
		return LatestPayload{}, err
	}
	if s.isReleased() {
		return LatestPayload{}, os.ErrClosed
	}

	effMint := max(mint, s.mint)
	effMaxt := min(maxt, s.maxt)
	if effMaxt < effMint {
		return LatestPayload{}, nil
	}

	var (
		bestHas bool
		bestTS  int64
		bestSeq uint64
		bestObs csgObservation
	)

	// Check pinned spool observations first via upper-bound binary search
	// (avoids effMaxt+1 overflow when maxt == math.MaxInt64).
	for _, spSrc := range ref.spoolSources {
		if len(spSrc.obs) == 0 {
			continue
		}
		idx, _ := slices.BinarySearchFunc(spSrc.obs, effMaxt, func(o csgObservation, target int64) int {
			if o.TimestampMs <= target {
				return -1
			}
			return 1
		})
		if idx == 0 {
			continue
		}
		cand := spSrc.obs[idx-1]
		if cand.TimestampMs < effMint {
			continue
		}
		if !bestHas || cand.TimestampMs > bestTS || (cand.TimestampMs == bestTS && spSrc.segmentSeq > bestSeq) {
			bestHas = true
			bestTS = cand.TimestampMs
			bestSeq = spSrc.segmentSeq
			bestObs = cand
		}
	}

	// Gather overlapping .csg chunk descriptors and sort by descending
	// (upperBoundTS, segmentSeq) so we decode only the latest chunk(s).
	var cands []latestChunkCandidate
	for _, csgSrc := range ref.csgSources {
		if s.sr == nil || s.isSegmentCorrupt(csgSrc.segIdx) || csgSrc.segIdx < 0 || csgSrc.segIdx >= len(s.segments) {
			continue
		}
		for _, desc := range csgSrc.chunks {
			if desc.maxTS < effMint || desc.minTS > effMaxt {
				continue
			}
			cands = append(cands, latestChunkCandidate{
				segIdx:       csgSrc.segIdx,
				segmentSeq:   csgSrc.segmentSeq,
				subBlock:     csgSrc.subBlock,
				desc:         desc,
				upperBoundTS: min(desc.maxTS, effMaxt),
			})
		}
	}

	slices.SortFunc(cands, func(a, b latestChunkCandidate) int {
		if c := cmp.Compare(b.upperBoundTS, a.upperBoundTS); c != 0 {
			return c
		}
		return cmp.Compare(b.segmentSeq, a.segmentSeq)
	})

	for _, cand := range cands {
		if bestHas && (cand.upperBoundTS < bestTS || (cand.upperBoundTS == bestTS && cand.segmentSeq < bestSeq)) {
			break
		}
		if err := ctx.Err(); err != nil {
			return LatestPayload{}, err
		}
		if s.isSegmentCorrupt(cand.segIdx) {
			continue
		}

		src := s.segments[cand.segIdx].src
		raw, rel, err := s.sr.readChunkBytesWithMem(src, cand.subBlock, cand.desc, nil)
		if err != nil {
			if errors.Is(err, errCorruptSegment) {
				s.recordCorruptSegment(cand.segIdx)
				continue
			}
			return LatestPayload{}, err
		}

		obs, ok, decErr := latestSampleInChunk(cand.desc.enc, raw, effMint, effMaxt)
		rel()
		if decErr != nil {
			if errors.Is(decErr, errCorruptSegment) {
				s.recordCorruptSegment(cand.segIdx)
				continue
			}
			return LatestPayload{}, decErr
		}
		if ok && (!bestHas || obs.TimestampMs > bestTS || (obs.TimestampMs == bestTS && cand.segmentSeq > bestSeq)) {
			bestHas = true
			bestTS = obs.TimestampMs
			bestSeq = cand.segmentSeq
			bestObs = obs
		}
	}

	var (
		bestEx    *Exemplar
		bestExSeq uint64
	)
	for _, te := range ref.exemplars {
		if te.ex == nil || te.ex.TimestampMs < effMint || te.ex.TimestampMs > effMaxt {
			continue
		}
		if bestEx == nil ||
			te.ex.TimestampMs > bestEx.TimestampMs ||
			(te.ex.TimestampMs == bestEx.TimestampMs && te.segmentSeq >= bestExSeq) {
			bestEx = te.ex
			bestExSeq = te.segmentSeq
		}
	}

	out := LatestPayload{
		LatestExemplar: cloneExemplar(bestEx),
	}
	if bestHas {
		out.HasValue = true
		out.TimestampMs = bestTS
		switch bestObs.Kind {
		case csgObsFloat:
			out.FloatValue = bestObs.Value
		case csgObsHistogram:
			out.IsHistogram = true
			if bestObs.Histogram != nil {
				out.Histogram = bestObs.Histogram.Copy()
			}
		case csgObsFloatHistogram:
			out.IsHistogram = true
			if bestObs.FloatHistogram != nil {
				out.FloatHistogram = bestObs.FloatHistogram.Copy()
			}
		}
	}
	return out, nil
}

func latestSampleInChunk(enc chunkenc.Encoding, raw []byte, mint, maxt int64) (csgObservation, bool, error) {
	chk, err := decodeCSGChunk(enc, raw)
	if err != nil {
		return csgObservation{}, false, err
	}

	var (
		found bool
		best  csgObservation
	)
	it := chk.Iterator(nil)
	for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
		switch vt {
		case chunkenc.ValFloat:
			ts, v := it.At()
			if ts > maxt {
				return best, found, it.Err()
			}
			if ts >= mint {
				found = true
				best = csgObservation{
					Kind:             csgObsFloat,
					TimestampMs:      ts,
					StartTimestampMs: it.AtST(),
					Value:            v,
				}
			}
		case chunkenc.ValHistogram:
			ts, h := it.AtHistogram(nil)
			if ts > maxt {
				return best, found, it.Err()
			}
			if ts >= mint {
				if h == nil {
					return csgObservation{}, false, fmt.Errorf("%w: nil integer histogram in chunk", errCorruptSegment)
				}
				found = true
				best = csgObservation{
					Kind:             csgObsHistogram,
					TimestampMs:      ts,
					StartTimestampMs: it.AtST(),
					Histogram:        h.Copy(),
				}
			}
		case chunkenc.ValFloatHistogram:
			ts, fh := it.AtFloatHistogram(nil)
			if ts > maxt {
				return best, found, it.Err()
			}
			if ts >= mint {
				if fh == nil {
					return csgObservation{}, false, fmt.Errorf("%w: nil float histogram in chunk", errCorruptSegment)
				}
				found = true
				best = csgObservation{
					Kind:             csgObsFloatHistogram,
					TimestampMs:      ts,
					StartTimestampMs: it.AtST(),
					FloatHistogram:   fh.Copy(),
				}
			}
		default:
			return csgObservation{}, false, fmt.Errorf("%w: unsupported chunk value type %v", errCorruptSegment, vt)
		}
	}
	if err := it.Err(); err != nil {
		return csgObservation{}, false, fmt.Errorf("%w: chunk iterator: %w", errCorruptSegment, err)
	}
	return best, found, nil
}

// --- Filtered Lock-Free Spool Scanner for ReadSnapshot ---

const (
	// localSlotFiltered marks a localID whose SERIES_DEF the scan's matchers
	// rejected; its frames are skipped. 0 marks a localID with no SERIES_DEF
	// yet, and k > 0 the k-th matched accumulator.
	localSlotFiltered = int32(-1)
	localSlotBytes    = int64(unsafe.Sizeof(int32(0)))
	// maxSpoolLocalIDs bounds a spool's localIDs: the spool series budget
	// admits at most 2 * max_series series across all spools, so a larger
	// localID can only come from a corrupt frame.
	maxSpoolLocalIDs = 2 * config.MaxMaxSeries
)

// localIDSlots maps a spool's dense localIDs to scan slots in fixed pages,
// charging each page to the scan's transient reservation before allocating
// it. Pages never move, so growth never holds two copies, and the charge
// stays within one page of 4 B a series. Only pages that hold a defined
// localID are allocated, so an indexed scan that reads a few metrics' runs
// pays for the pages those series fall in, not every page below them.
type localIDSlots struct {
	pages    [][]int32
	reserved int64
}

const localSlotPageLen = 1 << 14 // 16,384 slots, 64 KiB a page

// grow makes id addressable.
func (l *localIDSlots) grow(id uint32, res *poolReservation) error {
	if id >= maxSpoolLocalIDs {
		return fmt.Errorf("%w: series localID %d exceeds %d", errCorruptSpool, id, maxSpoolLocalIDs)
	}
	page := int(id / localSlotPageLen)
	if len(l.pages) <= page {
		l.pages = append(l.pages, make([][]int32, page+1-len(l.pages))...)
	}
	if l.pages[page] == nil {
		const pageBytes = localSlotPageLen * localSlotBytes
		if err := res.reserve(pageBytes); err != nil {
			return err
		}
		l.reserved += pageBytes
		l.pages[page] = make([]int32, localSlotPageLen)
	}
	return nil
}

func (l *localIDSlots) set(id uint32, slot int32) {
	l.pages[id/localSlotPageLen][id%localSlotPageLen] = slot
}

// get returns the slot of id, and false when id has no SERIES_DEF yet.
func (l *localIDSlots) get(id uint32) (int32, bool) {
	page := int(id / localSlotPageLen)
	if page >= len(l.pages) || l.pages[page] == nil {
		return 0, false
	}
	slot := l.pages[page][id%localSlotPageLen]
	return slot, slot != 0
}

// spoolScanDecodeHook, when set by a test, receives each filtered spool
// scan's root and relative path and the decoded spool bytes its frame loop
// read.
var spoolScanDecodeHook atomic.Pointer[func(root *os.Root, relPath string, decoded int64)]

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// scanSpoolFiltered streams an active or pending spool strictly up to
// PublishedOffset, pruning non-matching series on SERIES_DEF via cm (skipping
// their subsequent observation/exemplar payloads without allocating) and
// filtering observations and exemplars to [mint, maxt]. When includeObs is
// false, only series presence (for MetricNames) is tracked without retaining
// observations in opts.Mem.
func scanSpoolFiltered(
	ctx context.Context,
	opts scanSpoolOptions,
	cm *compiledMatcherSet,
	mint, maxt int64,
	includeObs bool,
) ([]csgSeriesInput, func(), error) {
	if opts.PublishedOffset <= 0 {
		return nil, func() {}, nil
	}
	if opts.Root == nil || opts.RelPath == "" {
		return nil, nil, errors.New("history: invalid spool scan target")
	}

	const (
		readerScratchBytes    = int64(spoolReadBufBytes + spoolS2BlockSize)
		byCanonicalEntryBytes = int64(unsafe.Sizeof("") + unsafe.Sizeof((*scannedSeriesAcc)(nil)) + unsafe.Sizeof(scannedSeriesAcc{}))
	)

	transient := &poolReservation{pool: opts.Mem}
	retained := &poolReservation{pool: opts.Mem}
	committed := false
	defer func() {
		transient.release()
		if !committed {
			retained.release()
		}
	}()

	if err := transient.reserve(readerScratchBytes); err != nil {
		return nil, nil, err
	}

	// With a block index, read only the runs of the metrics cm can match.
	var (
		plan    spoolReadPlan
		indexed bool
	)
	if opts.Index != nil && opts.DecodedOffset > 0 {
		p, ok, err := opts.Index.plan(cm, opts.DecodedOffset, transient)
		if err != nil {
			return nil, nil, err
		}
		if ok && len(p.runs) == 0 {
			return nil, func() {}, nil
		}
		plan, indexed = p, ok
	}

	rf, err := opts.Root.Open(opts.RelPath)
	if err != nil {
		return nil, nil, fmt.Errorf("history: open spool for filtered scan: %w", err)
	}
	defer func() { _ = rf.Close() }()

	var frames io.Reader
	if indexed {
		frames = newSpoolRunReader(rf, opts.PublishedOffset, plan)
	} else {
		frames = s2.NewReader(io.NewSectionReader(rf, 0, opts.PublishedOffset))
	}
	if hook := spoolScanDecodeHook.Load(); hook != nil {
		cr := &countingReader{r: frames}
		frames = cr
		defer func() { (*hook)(opts.Root, opts.RelPath, cr.n) }()
	}
	br := bufio.NewReaderSize(frames, spoolReadBufBytes)

	type filteredAcc struct {
		labels      []pipeline.LabelPair
		obs         []orderedSpoolObs
		exemplar    *csgExemplar
		hasInWindow bool
		slot        int32 // 1-based index in accs, stored in localSlots
	}

	// The spool writer gives each series the next dense localID, so a slice
	// indexed by localID replaces a map: 4 B a series instead of a map entry,
	// and a lookup is an index rather than a hash probe. At 1M series a scan
	// visits every SERIES_DEF and every frame, so the map was both the largest
	// transient charge and the hottest code (#110).
	var localSlots localIDSlots
	byCanonical := make(map[string]*filteredAcc)
	var accs []*filteredAcc

	var (
		buf        [8]byte
		scratch    []byte
		defView    spoolLabelView
		appendOrd  uint64
		frameCount int
	)

	for {
		if frameCount%spoolCtxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
		}
		frameCount++

		tag, err := br.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, nil, fmt.Errorf("%w: read frame tag: %w", errCorruptSpool, err)
		}

		localID, err := readStreamUint32(br, &buf)
		if err != nil {
			return nil, nil, err
		}

		if tag == spoolTagSeriesDef {
			count, err := readStreamUint16(br, &buf)
			if err != nil {
				return nil, nil, err
			}
			if count == 0 || int(count) > config.MaxLabelsPerSeries {
				return nil, nil, fmt.Errorf("%w: series label count %d outside [1, %d]", errCorruptSpool, count, config.MaxLabelsPerSeries)
			}
			// view aliases defView's buffers: validate and match it in
			// place, and copy it into retained memory only on a match.
			if err := defView.read(br, count, &buf, transient); err != nil {
				return nil, nil, err
			}
			view := defView.labels
			if _, err := validateCanonicalLabels(view); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
			}

			if err := localSlots.grow(localID, transient); err != nil {
				return nil, nil, err
			}

			if cm != nil && !cm.matchesLabels(view) {
				localSlots.set(localID, localSlotFiltered)
				continue
			}

			keyLen := canonicalLabelsKeyLen(view)
			if err := transient.reserve(keyLen); err != nil {
				return nil, nil, err
			}
			key := canonicalLabelsKey(view)
			acc, exists := byCanonical[key]
			if !exists {
				ls, err := defView.clone(retained)
				if err != nil {
					return nil, nil, err
				}
				if err := transient.reserve(byCanonicalEntryBytes); err != nil {
					return nil, nil, err
				}
				acc = &filteredAcc{labels: ls, slot: int32(len(accs)) + 1} //nolint:gosec // len(accs) <= len(localSlots) <= maxSpoolLocalIDs
				accs = append(accs, acc)
				byCanonical[key] = acc
			} else {
				transient.releasePartial(keyLen)
			}
			localSlots.set(localID, acc.slot)
			continue
		}

		slot, exists := localSlots.get(localID)
		if !exists {
			return nil, nil, fmt.Errorf("%w: frame references unknown localID %d", errCorruptSpool, localID)
		}
		if slot == localSlotFiltered {
			if err := skipSpoolFramePayload(br, tag, &buf); err != nil {
				return nil, nil, err
			}
			continue
		}
		acc := accs[slot-1]

		// Re-inject tag + localID? Better: decode payload directly for matching
		// series using a tiny helper without allocating for skipped series.
		switch tag {
		case spoolTagFloat:
			var payload [spoolFloatFrameBytes - 5]byte
			if _, err := io.ReadFull(br, payload[:]); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
			}
			ts := int64(binary.LittleEndian.Uint64(payload[0:8])) //nolint:gosec // int64 timestamp bit pattern
			if ts < mint || ts > maxt {
				continue
			}
			acc.hasInWindow = true
			if !includeObs {
				continue
			}
			obs := csgObservation{
				Kind:        csgObsFloat,
				TimestampMs: ts,
				Value:       math.Float64frombits(binary.LittleEndian.Uint64(payload[8:16])),
			}
			if err := appendFilteredObs(&acc.obs, obs, &appendOrd, transient); err != nil {
				return nil, nil, err
			}

		case spoolTagFloatST:
			var payload [spoolFloatSTFrameBytes - 5]byte
			if _, err := io.ReadFull(br, payload[:]); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
			}
			ts := int64(binary.LittleEndian.Uint64(payload[0:8])) //nolint:gosec // int64 timestamp bit pattern
			if ts < mint || ts > maxt {
				continue
			}
			acc.hasInWindow = true
			if !includeObs {
				continue
			}
			obs := csgObservation{
				Kind:             csgObsFloat,
				TimestampMs:      ts,
				StartTimestampMs: int64(binary.LittleEndian.Uint64(payload[8:16])), //nolint:gosec // int64 timestamp bit pattern
				Value:            math.Float64frombits(binary.LittleEndian.Uint64(payload[16:24])),
			}
			if err := appendFilteredObs(&acc.obs, obs, &appendOrd, transient); err != nil {
				return nil, nil, err
			}

		case spoolTagHist:
			obs, err := readHistPayload(br, &buf, retained, includeObs, mint, maxt)
			if err != nil {
				return nil, nil, err
			}
			if obs.Kind == 0 {
				continue
			}
			acc.hasInWindow = true
			if !includeObs {
				continue
			}
			if err := appendFilteredObs(&acc.obs, obs, &appendOrd, transient); err != nil {
				return nil, nil, err
			}

		case spoolTagExemplar:
			var fixed [18]byte
			if _, err := io.ReadFull(br, fixed[:]); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
			}
			ts := int64(binary.LittleEndian.Uint64(fixed[0:8])) //nolint:gosec // int64 timestamp bit pattern
			val := math.Float64frombits(binary.LittleEndian.Uint64(fixed[8:16]))
			count := binary.LittleEndian.Uint16(fixed[16:18])
			if int(count) > config.MaxExemplarLabels {
				return nil, nil, fmt.Errorf("%w: exemplar label count %d exceeds cap %d", errCorruptSpool, count, config.MaxExemplarLabels)
			}
			if ts < mint || ts > maxt || !includeObs {
				if ts >= mint && ts <= maxt {
					acc.hasInWindow = true
				}
				for range count {
					nLen, err := readStreamUint32(br, &buf)
					if err != nil {
						return nil, nil, err
					}
					if nLen > spoolMaxStringBytes {
						return nil, nil, fmt.Errorf("%w: string length %d exceeds cap", errCorruptSpool, nLen)
					}
					if err := discardExact(br, int64(nLen)); err != nil {
						return nil, nil, err
					}
					vLen, err := readStreamUint32(br, &buf)
					if err != nil {
						return nil, nil, err
					}
					if vLen > spoolMaxStringBytes {
						return nil, nil, fmt.Errorf("%w: string length %d exceeds cap", errCorruptSpool, vLen)
					}
					if err := discardExact(br, int64(vLen)); err != nil {
						return nil, nil, err
					}
				}
				continue
			}
			ls, err := readStreamLabels(br, count, config.MaxExemplarLabels, &buf, &scratch, transient, retained)
			if err != nil {
				return nil, nil, err
			}
			acc.hasInWindow = true
			ex := csgExemplar{
				TimestampMs: ts,
				Value:       val,
				Labels:      ls,
			}
			switch {
			case acc.exemplar == nil:
				if err := retained.reserve(int64(unsafe.Sizeof(csgExemplar{}))); err != nil {
					return nil, nil, err
				}
				acc.exemplar = &ex
			case ex.TimestampMs >= acc.exemplar.TimestampMs:
				oldLabelBytes := labelsHeapBytes(acc.exemplar.Labels)
				*acc.exemplar = ex
				retained.releasePartial(oldLabelBytes)
			default:
				retained.releasePartial(labelsHeapBytes(ex.Labels))
			}

		default:
			return nil, nil, fmt.Errorf("%w: unknown spool frame tag %d", errCorruptSpool, tag)
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	transient.releasePartial(readerScratchBytes + int64(cap(scratch)) + localSlots.reserved + defView.reserved)
	scratch = nil
	defView = spoolLabelView{}
	localSlots = localIDSlots{}

	nonEmptyCount := 0
	for _, acc := range byCanonical {
		if !acc.hasInWindow {
			retained.releasePartial(labelsHeapBytes(acc.labels))
			continue
		}
		nonEmptyCount++
	}
	if nonEmptyCount == 0 {
		transient.release()
		committed = true
		return nil, retained.releaseFunc(), nil
	}

	outCountU32, err := checkedUint32(nonEmptyCount)
	if err != nil {
		return nil, nil, limit.ErrPoolLimitExceeded
	}
	if err := retained.reserveSlice(outCountU32, unsafe.Sizeof(csgSeriesInput{})); err != nil {
		return nil, nil, err
	}
	out := make([]csgSeriesInput, 0, nonEmptyCount)

	for _, acc := range byCanonical {
		if !acc.hasInWindow {
			continue
		}
		var deduped []csgObservation
		if includeObs {
			obsCap := cap(acc.obs)
			deduped, err = sortAndDedupObservations(acc.obs, retained)
			if err != nil {
				return nil, nil, err
			}
			acc.obs = nil
			if obsCap > 0 {
				transient.releasePartial(int64(obsCap) * int64(unsafe.Sizeof(orderedSpoolObs{})))
			}
		}
		out = append(out, csgSeriesInput{
			Labels:       acc.labels,
			Observations: deduped,
			Exemplar:     acc.exemplar,
		})
	}
	sortSeriesInputs(out)
	transient.release()
	committed = true
	return out, retained.releaseFunc(), nil
}

func appendFilteredObs(dst *[]orderedSpoolObs, obs csgObservation, appendOrd *uint64, transient *poolReservation) error {
	if len(*dst) == cap(*dst) {
		oldCap := cap(*dst)
		newCap := max(oldCap*2, 4)
		newCapU32, err := checkedUint32(newCap)
		if err != nil {
			return limit.ErrPoolLimitExceeded
		}
		if err := transient.reserveSlice(newCapU32, unsafe.Sizeof(orderedSpoolObs{})); err != nil {
			return err
		}
		next := make([]orderedSpoolObs, len(*dst), newCap)
		copy(next, *dst)
		*dst = next
		if oldCap > 0 {
			transient.releasePartial(int64(oldCap) * int64(unsafe.Sizeof(orderedSpoolObs{})))
		}
	}
	*appendOrd++
	*dst = append(*dst, orderedSpoolObs{
		obs:   obs,
		order: *appendOrd,
	})
	return nil
}

// readHistPayload decodes one HIST frame payload after tag+localID. If ts falls
// outside [mint, maxt] or !includeObs, variable-length arrays are skipped
// without allocating. It returns a timestamp-only csgObsHistogram when
// !includeObs and ts is in range, or Kind == 0 when out of range.
func readHistPayload(
	br *bufio.Reader,
	buf *[8]byte,
	dstRes *poolReservation,
	includeObs bool,
	mint, maxt int64,
) (csgObservation, error) {
	var fixed [spoolHistFixedBytes]byte
	if _, err := io.ReadFull(br, fixed[:]); err != nil {
		return csgObservation{}, fmt.Errorf("%w: %w", errCorruptSpool, err)
	}
	ts := int64(binary.LittleEndian.Uint64(fixed[0:8])) //nolint:gosec // int64 timestamp bit pattern
	inRange := ts >= mint && ts <= maxt

	if !inRange || !includeObs {
		posSpanN, err := readStreamUint32(br, buf)
		if err != nil {
			return csgObservation{}, err
		}
		if posSpanN > config.MaxHistogramSpansPerSide {
			return csgObservation{}, fmt.Errorf("%w: histogram span count %d exceeds cap %d", errCorruptSpool, posSpanN, config.MaxHistogramSpansPerSide)
		}
		if err := discardExact(br, int64(posSpanN)*8); err != nil {
			return csgObservation{}, err
		}
		negSpanN, err := readStreamUint32(br, buf)
		if err != nil {
			return csgObservation{}, err
		}
		if negSpanN > config.MaxHistogramSpansPerSide {
			return csgObservation{}, fmt.Errorf("%w: histogram span count %d exceeds cap %d", errCorruptSpool, negSpanN, config.MaxHistogramSpansPerSide)
		}
		if err := discardExact(br, int64(negSpanN)*8); err != nil {
			return csgObservation{}, err
		}
		posBktN, err := readStreamUint32(br, buf)
		if err != nil {
			return csgObservation{}, err
		}
		if posBktN > config.MaxHistogramBucketsPerSample {
			return csgObservation{}, fmt.Errorf("%w: histogram bucket count %d exceeds cap %d", errCorruptSpool, posBktN, config.MaxHistogramBucketsPerSample)
		}
		if err := discardExact(br, int64(posBktN)*8); err != nil {
			return csgObservation{}, err
		}
		negBktN, err := readStreamUint32(br, buf)
		if err != nil {
			return csgObservation{}, err
		}
		if negBktN > config.MaxHistogramBucketsPerSample || uint64(posBktN)+uint64(negBktN) > config.MaxHistogramBucketsPerSample {
			return csgObservation{}, fmt.Errorf("%w: histogram bucket count (%d+%d) exceeds cap %d", errCorruptSpool, posBktN, negBktN, config.MaxHistogramBucketsPerSample)
		}
		if err := discardExact(br, int64(negBktN)*8); err != nil {
			return csgObservation{}, err
		}
		customN, err := readStreamUint32(br, buf)
		if err != nil {
			return csgObservation{}, err
		}
		if customN > config.MaxCustomValuesPerSample {
			return csgObservation{}, fmt.Errorf("%w: histogram custom value count %d exceeds cap %d", errCorruptSpool, customN, config.MaxCustomValuesPerSample)
		}
		if err := discardExact(br, int64(customN)*8); err != nil {
			return csgObservation{}, err
		}
		if !inRange {
			return csgObservation{}, nil
		}
		return csgObservation{Kind: csgObsHistogram, TimestampMs: ts}, nil
	}

	return decodeSpoolHistogram(br, buf, dstRes, &fixed, ts)
}

// decodeSpoolHistogram decodes the full observation from the fixed header and
// the remaining arrays in br, reserving retained bytes before allocation.
func decodeSpoolHistogram(br *bufio.Reader, buf *[8]byte, dstRes *poolReservation, fixed *[spoolHistFixedBytes]byte, ts int64) (csgObservation, error) {
	startTS := int64(binary.LittleEndian.Uint64(fixed[8:16])) //nolint:gosec // int64 timestamp bit pattern
	flags := fixed[16]
	isFloat := flags&spoolHistFlagFloat != 0
	resetHint := histogram.CounterResetHint((flags >> spoolHistResetShift) & spoolHistResetMask)
	schema := int32(binary.LittleEndian.Uint32(fixed[17:21])) //nolint:gosec // int32 schema bit pattern
	zeroThresh := math.Float64frombits(binary.LittleEndian.Uint64(fixed[21:29]))
	zeroCountBits := binary.LittleEndian.Uint64(fixed[29:37])
	countBits := binary.LittleEndian.Uint64(fixed[37:45])
	sumVal := math.Float64frombits(binary.LittleEndian.Uint64(fixed[45:53]))

	posSpanN, err := readStreamUint32(br, buf)
	if err != nil {
		return csgObservation{}, err
	}
	posSpans, err := readStreamSpans(br, posSpanN, buf, dstRes)
	if err != nil {
		return csgObservation{}, err
	}
	negSpanN, err := readStreamUint32(br, buf)
	if err != nil {
		return csgObservation{}, err
	}
	negSpans, err := readStreamSpans(br, negSpanN, buf, dstRes)
	if err != nil {
		return csgObservation{}, err
	}

	posBktN, err := readStreamUint32(br, buf)
	if err != nil {
		return csgObservation{}, err
	}
	if posBktN > config.MaxHistogramBucketsPerSample {
		return csgObservation{}, fmt.Errorf("%w: histogram positive bucket count %d exceeds cap %d", errCorruptSpool, posBktN, config.MaxHistogramBucketsPerSample)
	}
	var (
		posInt []int64
		posFlt []float64
	)
	if isFloat {
		if posBktN > 0 {
			if err := dstRes.reserveSlice(posBktN, unsafe.Sizeof(float64(0))); err != nil {
				return csgObservation{}, err
			}
			posFlt = make([]float64, posBktN)
			for i := range posBktN {
				v, err := readStreamUint64(br, buf)
				if err != nil {
					return csgObservation{}, err
				}
				posFlt[i] = math.Float64frombits(v)
			}
		}
	} else if posBktN > 0 {
		if err := dstRes.reserveSlice(posBktN, unsafe.Sizeof(int64(0))); err != nil {
			return csgObservation{}, err
		}
		posInt = make([]int64, posBktN)
		for i := range posBktN {
			v, err := readStreamUint64(br, buf)
			if err != nil {
				return csgObservation{}, err
			}
			posInt[i] = int64(v) //nolint:gosec // int64 bucket delta bit pattern
		}
	}

	negBktN, err := readStreamUint32(br, buf)
	if err != nil {
		return csgObservation{}, err
	}
	if negBktN > config.MaxHistogramBucketsPerSample || uint64(posBktN)+uint64(negBktN) > config.MaxHistogramBucketsPerSample {
		return csgObservation{}, fmt.Errorf("%w: histogram bucket count (%d+%d) exceeds cap %d", errCorruptSpool, posBktN, negBktN, config.MaxHistogramBucketsPerSample)
	}
	var (
		negInt []int64
		negFlt []float64
	)
	if isFloat {
		if negBktN > 0 {
			if err := dstRes.reserveSlice(negBktN, unsafe.Sizeof(float64(0))); err != nil {
				return csgObservation{}, err
			}
			negFlt = make([]float64, negBktN)
			for i := range negBktN {
				v, err := readStreamUint64(br, buf)
				if err != nil {
					return csgObservation{}, err
				}
				negFlt[i] = math.Float64frombits(v)
			}
		}
	} else if negBktN > 0 {
		if err := dstRes.reserveSlice(negBktN, unsafe.Sizeof(int64(0))); err != nil {
			return csgObservation{}, err
		}
		negInt = make([]int64, negBktN)
		for i := range negBktN {
			v, err := readStreamUint64(br, buf)
			if err != nil {
				return csgObservation{}, err
			}
			negInt[i] = int64(v) //nolint:gosec // int64 bucket delta bit pattern
		}
	}

	customN, err := readStreamUint32(br, buf)
	if err != nil {
		return csgObservation{}, err
	}
	if customN > config.MaxCustomValuesPerSample {
		return csgObservation{}, fmt.Errorf("%w: histogram custom value count %d exceeds cap %d", errCorruptSpool, customN, config.MaxCustomValuesPerSample)
	}
	var customVals []float64
	if customN > 0 {
		if err := dstRes.reserveSlice(customN, unsafe.Sizeof(float64(0))); err != nil {
			return csgObservation{}, err
		}
		customVals = make([]float64, customN)
		for i := range customN {
			v, err := readStreamUint64(br, buf)
			if err != nil {
				return csgObservation{}, err
			}
			customVals[i] = math.Float64frombits(v)
		}
	}

	if isFloat {
		if err := dstRes.reserve(int64(unsafe.Sizeof(histogram.FloatHistogram{}))); err != nil {
			return csgObservation{}, err
		}
		return csgObservation{
			Kind:             csgObsFloatHistogram,
			TimestampMs:      ts,
			StartTimestampMs: startTS,
			FloatHistogram: &histogram.FloatHistogram{
				CounterResetHint: resetHint,
				Schema:           schema,
				ZeroThreshold:    zeroThresh,
				ZeroCount:        math.Float64frombits(zeroCountBits),
				Count:            math.Float64frombits(countBits),
				Sum:              sumVal,
				PositiveSpans:    posSpans,
				NegativeSpans:    negSpans,
				PositiveBuckets:  posFlt,
				NegativeBuckets:  negFlt,
				CustomValues:     customVals,
			},
		}, nil
	}

	if err := dstRes.reserve(int64(unsafe.Sizeof(histogram.Histogram{}))); err != nil {
		return csgObservation{}, err
	}
	return csgObservation{
		Kind:             csgObsHistogram,
		TimestampMs:      ts,
		StartTimestampMs: startTS,
		Histogram: &histogram.Histogram{
			CounterResetHint: resetHint,
			Schema:           schema,
			ZeroThreshold:    zeroThresh,
			ZeroCount:        zeroCountBits,
			Count:            countBits,
			Sum:              sumVal,
			PositiveSpans:    posSpans,
			NegativeSpans:    negSpans,
			PositiveBuckets:  posInt,
			NegativeBuckets:  negInt,
			CustomValues:     customVals,
		},
	}, nil
}
