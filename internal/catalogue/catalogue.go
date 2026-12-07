// SPDX-License-Identifier: Apache-2.0

// Package catalogue implements cardiscope's bounded sharded cardinality engine,
// reference-counted label-value interner, and decaying HyperLogLog overflow ring.
package catalogue

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"hash/maphash"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// ErrClosed is returned by Record when called on a closed Catalogue.
var ErrClosed = errors.New("catalogue: closed")

const (
	// MaxLabelDetailMetrics is the maximum number of affected metric names
	// returned by LabelDetail.
	MaxLabelDetailMetrics = 100

	numSeriesShards = 16

	dpmBucketCount = 30
	dpmBucketSpan  = 10 * time.Second
	dpmMinWindow   = 10 * time.Second
	dpmMaxWindow   = 5 * time.Minute

	capReasonSeriesLimit    = "series_limit"
	capReasonLabelPairLimit = "label_pair_limit"
	capReasonLabelNameLimit = "label_name_limit"
	capReasonStringMemory   = "string_memory"
	capReasonMetricLimit    = "metric_limit"
	// capReasonMetricSeriesLimit refuses a series of a metric at its
	// per-metric cap (#19). It is not a workspace limit.
	capReasonMetricSeriesLimit = "metric_series_limit"
)

var canonicalMetadataSuffixes = [...]string{
	"_total",
	"_bucket",
	"_sum",
	"_count",
	"_created",
	"_info",
}

// BudgetConfig defines the catalogue's hard caps. The label-pair cap is not
// set on its own: it is config.LabelPairsPerSeries * MaxSeriesGlobal.
type BudgetConfig struct {
	MaxSeriesGlobal         int
	MaxMetricsGlobal        int
	MaxLabelNamesGlobal     int
	MaxFamilyMetadataGlobal int
	MaxStringBytesGlobal    int64
}

// DefaultBudgetConfig returns a BudgetConfig populated from internal/config
// defaults and fixed internal safety constants.
func DefaultBudgetConfig() BudgetConfig {
	return BudgetConfig{
		MaxSeriesGlobal:         config.DefaultMaxSeries,
		MaxMetricsGlobal:        config.MaxMetricsGlobal,
		MaxLabelNamesGlobal:     config.MaxLabelNamesGlobal,
		MaxFamilyMetadataGlobal: config.MaxFamilyMetadataGlobal,
		MaxStringBytesGlobal:    config.MaxStringBytesGlobal,
	}
}

func sanitiseBudgetConfig(cfg BudgetConfig) BudgetConfig {
	def := DefaultBudgetConfig()
	if cfg.MaxSeriesGlobal <= 0 {
		cfg.MaxSeriesGlobal = def.MaxSeriesGlobal
	}
	if cfg.MaxMetricsGlobal <= 0 {
		cfg.MaxMetricsGlobal = def.MaxMetricsGlobal
	}
	if cfg.MaxLabelNamesGlobal <= 0 {
		cfg.MaxLabelNamesGlobal = def.MaxLabelNamesGlobal
	}
	if cfg.MaxFamilyMetadataGlobal <= 0 {
		cfg.MaxFamilyMetadataGlobal = def.MaxFamilyMetadataGlobal
	}
	if cfg.MaxStringBytesGlobal <= 0 {
		cfg.MaxStringBytesGlobal = def.MaxStringBytesGlobal
	}
	return cfg
}

// BudgetStats reports live usage of each GlobalBudget cap.
type BudgetStats struct {
	SeriesUsed         int64
	LabelPairsUsed     int64
	StringBytesUsed    int64
	MetricsUsed        int64
	LabelNamesUsed     int64
	FamilyMetadataUsed int64
}

// capCounter is one hard cap with a lock-free usage counter.
type capCounter struct {
	limit int64
	used  atomic.Int64
	// acquires counts successful tryAcquire calls when countAcquires is set
	// (the series cap only). Tests read it to prove that a series refused by
	// its metric cap never takes series quota, even briefly (#19).
	countAcquires bool
	acquires      atomic.Uint64
}

func (c *capCounter) tryAcquire(n int64) bool {
	if n <= 0 {
		return true
	}
	for {
		cur := c.used.Load()
		if cur+n > c.limit {
			return false
		}
		if c.used.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

// release returns n units, never taking usage below zero.
func (c *capCounter) release(n int64) {
	if n <= 0 {
		return
	}
	for {
		cur := c.used.Load()
		next := max(int64(0), cur-n)
		if c.used.CompareAndSwap(cur, next) {
			return
		}
	}
}

// GlobalBudget holds the catalogue's single caps (#117): series, string
// bytes, metrics, label names, label pairs, and family metadata, each a plain
// atomic counter. A GlobalBudget backs one open Catalogue at a time.
type GlobalBudget struct {
	cfg        BudgetConfig
	series     capCounter
	strings    capCounter
	metrics    capCounter
	labelNames capCounter
	labelPairs capCounter
	familyMeta capCounter
	attached   atomic.Bool
}

// NewGlobalBudget constructs a GlobalBudget from cfg. Any zero or negative
// field falls back to DefaultBudgetConfig.
func NewGlobalBudget(cfg BudgetConfig) *GlobalBudget {
	cfg = sanitiseBudgetConfig(cfg)
	b := &GlobalBudget{cfg: cfg}
	b.series.limit = int64(cfg.MaxSeriesGlobal)
	b.strings.limit = cfg.MaxStringBytesGlobal
	b.metrics.limit = int64(cfg.MaxMetricsGlobal)
	b.labelNames.limit = int64(cfg.MaxLabelNamesGlobal)
	b.labelPairs.limit = config.LabelPairsPerSeries * int64(cfg.MaxSeriesGlobal)
	b.familyMeta.limit = int64(cfg.MaxFamilyMetadataGlobal)
	return b
}

// reset zeroes every counter. The caller holds the attached Catalogue's
// purgeMu write lock, so no acquire or release runs concurrently.
func (b *GlobalBudget) reset() {
	b.series.used.Store(0)
	b.strings.used.Store(0)
	b.metrics.used.Store(0)
	b.labelNames.used.Store(0)
	b.labelPairs.used.Store(0)
	b.familyMeta.used.Store(0)
}

// Stats returns a point-in-time snapshot of the live counters.
func (b *GlobalBudget) Stats() BudgetStats {
	return BudgetStats{
		SeriesUsed:         b.series.used.Load(),
		LabelPairsUsed:     b.labelPairs.used.Load(),
		StringBytesUsed:    b.strings.used.Load(),
		MetricsUsed:        b.metrics.used.Load(),
		LabelNamesUsed:     b.labelNames.used.Load(),
		FamilyMetadataUsed: b.familyMeta.used.Load(),
	}
}

// Options configures a Catalogue instance.
type Options struct {
	ActiveWindow time.Duration
	// MaxSeries is the series cap of the budget New creates when Budget is
	// nil. With Budget set it must be 0 or equal Budget's MaxSeriesGlobal.
	MaxSeries int
	Budget    *GlobalBudget
	// MaxSeriesPerMetricPercent caps the captured series of any one metric at
	// max(1, floor(series cap * percent / 100)) (#19). 0 or 100 turns the
	// per-metric cap off.
	MaxSeriesPerMetricPercent int
}

// SummarySnapshot holds workspace-level ingest and cardinality summary fields.
type SummarySnapshot struct {
	ActiveWindow              time.Duration
	CapReached                bool
	CapReason                 string
	CapturedSeries            int64
	OverflowEstimatedSeries   int64
	MetricCount               int
	EstimatedDPM              *float64
	OutOfOrderSamples         uint64
	DuplicateTimestampSamples uint64
	DownstreamRejectedBatches uint64
	Overflow                  OverflowSnapshot
}

// OverflowSnapshot reports which limits are refusing series and which
// metrics overflowed (#19).
type OverflowSnapshot struct {
	// MetricsOverflowing counts metrics with a refused series within
	// 3 * (ActiveWindow / 4).
	MetricsOverflowing int
	// MetricsEstimated counts the overflowing metrics that hold a sketch slot.
	MetricsEstimated int
	// CapOverflowing reports whether a workspace limit refused a series within
	// 3 * (ActiveWindow / 4). CapReached, by contrast, stays true until reset.
	CapOverflowing bool
	// CapOverflowReason is the reason of the latest workspace-limit refusal,
	// "" when none since the last reset.
	CapOverflowReason string
	// MaxSeriesPerMetric is the effective per-metric cap in series; it equals
	// the series cap when the per-metric cap is off.
	MaxSeriesPerMetric int64
	// Top lists at most config.OverflowTopMetrics overflowing metrics: those
	// with an estimate by estimate descending, then the rest by overflow rank.
	// It is never nil.
	Top []OverflowMetricSnapshot
}

// OverflowMetricSnapshot describes one overflowing metric.
type OverflowMetricSnapshot struct {
	MetricID       uint32
	Name           string
	CapturedSeries int64
	// EstimatedSeries estimates the distinct series refused within the active
	// window; nil when the metric holds no sketch slot, or holds one that has
	// not yet received a refused series.
	EstimatedSeries *int64
	// EstimatePartial marks EstimatedSeries as a lower bound (or not yet
	// available): the metric overflowed before its slot was assigned.
	EstimatePartial bool
	// Reason is the reason of the metric's latest refused series.
	Reason string
}

// MetricSnapshot holds point-in-time summary fields for one metric.
type MetricSnapshot struct {
	MetricID                  uint32
	Name                      string
	Type                      pipeline.MetricType
	Help                      string
	Unit                      string
	ActiveSeries              int64
	EstimatedDPM              *float64
	HasNativeHistogram        bool
	OutOfOrderSamples         uint64
	DuplicateTimestampSamples uint64
	OverflowSamples           uint64
	// Overflowing reports a refused series within 3 * (ActiveWindow / 4).
	Overflowing bool
	// OverflowEstimatedSeries, OverflowEstimatePartial: as EstimatedSeries
	// and EstimatePartial in OverflowMetricSnapshot.
	OverflowEstimatedSeries *int64
	OverflowEstimatePartial bool
	// OverflowReason is the reason of the latest refused series, "" when the
	// metric is not overflowing.
	OverflowReason string
}

// ValueCount pairs an interned label value with its active series count.
type ValueCount struct {
	Value       string
	SeriesCount int64
}

// LabelValueStat summarises per-label cardinality and top-K values within a
// single metric.
type LabelValueStat struct {
	LabelID        uint32
	Name           string
	DistinctValues int
	TopValues      []ValueCount
}

// MetricDetailSnapshot holds metric summary metadata plus lazy exact per-label
// statistics (excluding __name__).
type MetricDetailSnapshot struct {
	Metric MetricSnapshot
	Labels []LabelValueStat
}

// LabelSummary summarises a single label across all active series.
type LabelSummary struct {
	LabelID        uint32
	Name           string
	DistinctValues int
	MetricCount    int
}

// LabelDetailSnapshot holds label cardinality summary, top-K values, and up to
// MaxLabelDetailMetrics sorted affected metric names.
type LabelDetailSnapshot struct {
	Label     LabelSummary
	TopValues []ValueCount
	Metrics   []string
}

// labelPairID is the compact 8-byte label reference stored inside seriesEntry.
type labelPairID struct {
	labelID uint32
	valueID uint32
}

type seriesEntry struct {
	hash          uint64
	metric        *metricEntry
	labels        []labelPairID // sorted lexicographically by label Name, including __name__
	firstSeenNano int64
	shardIdx      int        // dense index in seriesShard.entries; guarded by seriesShard.mu
	mu            sync.Mutex // guards lastSeenNano, lastSampleTS, hasTimestamp
	lastSeenNano  int64
	lastSampleTS  int64
	hasTimestamp  bool
}

type seriesBucket struct {
	first *seriesEntry
	extra []*seriesEntry
}

type seriesShard struct {
	mu      sync.RWMutex
	buckets map[uint64]seriesBucket
	entries []*seriesEntry // dense slice of active entries for cache-friendly VisitSeries scans
	count   int
}

type dpmRing struct {
	buckets     [dpmBucketCount]uint64
	latestSlot  int64
	initialised bool
}

func dpmSlotFor(t time.Time) int64 {
	sec := t.Unix()
	q := sec / 10
	if sec%10 < 0 {
		q--
	}
	return q
}

func dpmBucketIdx(slot int64) int {
	idx := int(slot % dpmBucketCount)
	if idx < 0 {
		idx += dpmBucketCount
	}
	return idx
}

func (r *dpmRing) add(at time.Time, count uint64) {
	if count == 0 {
		return
	}
	slot := dpmSlotFor(at)
	if !r.initialised {
		r.initialised = true
		r.latestSlot = slot
		r.buckets[dpmBucketIdx(slot)] = count
		return
	}
	if slot > r.latestSlot {
		advance := slot - r.latestSlot
		if advance >= dpmBucketCount {
			r.buckets = [dpmBucketCount]uint64{}
		} else {
			for s := r.latestSlot + 1; s <= slot; s++ {
				r.buckets[dpmBucketIdx(s)] = 0
			}
		}
		r.latestSlot = slot
		r.buckets[dpmBucketIdx(slot)] += count
		return
	}
	if r.latestSlot-slot < dpmBucketCount {
		r.buckets[dpmBucketIdx(slot)] += count
	}
}

func (r *dpmRing) prune(now time.Time) {
	if !r.initialised {
		return
	}
	slot := dpmSlotFor(now)
	if slot <= r.latestSlot {
		return
	}
	advance := slot - r.latestSlot
	if advance >= dpmBucketCount {
		r.buckets = [dpmBucketCount]uint64{}
	} else {
		for s := r.latestSlot + 1; s <= slot; s++ {
			r.buckets[dpmBucketIdx(s)] = 0
		}
	}
	r.latestSlot = slot
}

func (r *dpmRing) sum(now time.Time) uint64 {
	if !r.initialised {
		return 0
	}
	refSlot := max(r.latestSlot, dpmSlotFor(now))
	minSlot := refSlot - (dpmBucketCount - 1)
	if r.latestSlot < minSlot {
		return 0
	}
	var total uint64
	for s := minSlot; s <= r.latestSlot; s++ {
		total += r.buckets[dpmBucketIdx(s)]
	}
	return total
}

func (r *dpmRing) allZero() bool {
	if !r.initialised {
		return true
	}
	for _, v := range r.buckets {
		if v != 0 {
			return false
		}
	}
	return true
}

type metricEntry struct {
	id   uint32 // immutable, monotonic, never reused
	name string // immutable

	activeSeriesCount atomic.Int64
	oooSamples        atomic.Uint64
	dupSamples        atomic.Uint64
	overflowSamples   atomic.Uint64

	mu                 sync.Mutex // guards metadata, native histogram flag, DPM ring, overflow time, evicted
	mtype              pipeline.MetricType
	help               string
	unit               string
	hasNativeHistogram bool
	dpm                dpmRing
	lastOverflowAt     time.Time
	evicted            bool
}

type labelEntry struct {
	id       uint32 // immutable, monotonic, never reused
	name     string // immutable
	refCount uint32 // guarded by Catalogue.metaMu
}

type familyMetaEntry struct {
	familyName string
	mtype      pipeline.MetricType
	help       string
	unit       string
	lastSeenAt time.Time
}

// Catalogue is a bounded, concurrency-safe cardinality engine for the workspace.
//
// Strict acyclic lock hierarchy:
//
//	purgeMu -> labelListMu -> seriesShard[i].mu -> metaMu -> {seriesEntry.mu | metricEntry.mu | valueShard[0].mu -> ... -> valueShard[15].mu | hllRing.mu} -> stateMu
//
// GlobalBudget counters are lock-free atomics outside this hierarchy.
//
// Two seriesShard locks are never held simultaneously. Multiple valueShard
// locks are acquired only in strict ascending index order via valueTable.rlockAll
// (never nested with metaMu), and no leaf lock ever acquires an outer lock.
type Catalogue struct {
	activeWindow time.Duration
	budget       *GlobalBudget
	seed         maphash.Seed

	purgeMu sync.RWMutex
	closed  bool

	shards [numSeriesShards]seriesShard
	values *valueTable
	hll    *hllRing

	metaMu        sync.RWMutex
	nextMetricID  uint32
	metricsByName map[string]*metricEntry
	metricsByID   map[uint32]*metricEntry
	nextLabelID   uint32
	labelsByName  map[string]*labelEntry
	labelsByID    map[uint32]*labelEntry
	familyMeta    map[string]*familyMetaEntry

	stateMu         sync.Mutex
	hasIngest       bool
	hasStreamIngest bool
	firstIngestAt   time.Time
	lastIngestAt    time.Time
	capReached      bool
	capReason       string

	capturedSeries            atomic.Int64
	seriesSetGen              atomic.Uint64
	totalOOOSamples           atomic.Uint64
	totalDupSamples           atomic.Uint64
	downstreamRejectedBatches atomic.Uint64

	labelListMu    sync.Mutex
	labelListGen   uint64
	labelListAt    time.Time
	labelListValid bool
	labelListCache []LabelSummary

	// testHookAfterPreCheck, when set by a test, runs after an unseen series
	// passes the refusal pre-checks and before the locked admission check.
	testHookAfterPreCheck func()
}

// overflowSlot is one per-metric overflow sketch slot.
type overflowSlot struct {
	metricID     uint32 // 0 when free
	hashed       bool   // the ring received a hash since assignment
	ring         *hllRing
	assignedAt   time.Time
	partialUntil time.Time
}

// overflowSlotOwners returns the metric ID of each sketch slot in slot order,
// 0 for a free slot.
func (c *Catalogue) overflowSlotOwners() []uint32 {
	return nil
}

// OverflowRecordsByReason returns, for every overflow reason, how many
// series records were refused since the Catalogue was created. Reset does not
// clear them.
func (c *Catalogue) OverflowRecordsByReason() map[string]uint64 {
	return nil
}

var _ pipeline.Recorder = (*Catalogue)(nil)

// New constructs a new Catalogue configured by opts.
func New(opts Options) *Catalogue {
	activeWindow := opts.ActiveWindow
	if activeWindow <= 0 {
		activeWindow = config.DefaultActiveWindow
	}

	budget := opts.Budget
	if budget == nil {
		cfg := DefaultBudgetConfig()
		if opts.MaxSeries > 0 {
			cfg.MaxSeriesGlobal = opts.MaxSeries
		}
		budget = NewGlobalBudget(cfg)
	} else if opts.MaxSeries > 0 && opts.MaxSeries != budget.cfg.MaxSeriesGlobal {
		panic("catalogue: Options.MaxSeries differs from Budget.MaxSeriesGlobal")
	}
	if !budget.attached.CompareAndSwap(false, true) {
		panic("catalogue: GlobalBudget already backs an open Catalogue")
	}

	seed := maphash.MakeSeed()
	c := &Catalogue{
		activeWindow:  activeWindow,
		budget:        budget,
		seed:          seed,
		values:        newValueTable(seed, &budget.strings),
		hll:           newHLLRing(activeWindow),
		nextMetricID:  1,
		metricsByName: make(map[string]*metricEntry),
		metricsByID:   make(map[uint32]*metricEntry),
		nextLabelID:   1,
		labelsByName:  make(map[string]*labelEntry),
		labelsByID:    make(map[uint32]*labelEntry),
		familyMeta:    make(map[string]*familyMetaEntry),
	}
	for i := range c.shards {
		c.shards[i].buckets = make(map[uint64]seriesBucket)
	}
	return c
}

// Record ingests an evaluated pipeline batch into the catalogue, honouring
// ForwardResult semantics, read-first fast-path lookup, synchronous StaleNaN
// deletion, bounded caps with HLL overflow routing, and PRW 1.0 family
// metadata backfill.
func (c *Catalogue) Record(ctx context.Context, eval pipeline.EvaluatedBatch, fwd pipeline.ForwardResult) (pipeline.RecordResult, error) {
	res, _, err := c.record(ctx, eval, fwd, false)
	return res, err
}

// RecordWithAdmissions executes the exact Record path and returns an
// additional admitted slice parallel to eval.Input.Series (nil when
// eval.Input is nil, empty, or an error is returned). All Catalogue locks are
// released before returning.
//
// admitted[i] is true when series i is captured (inserted or updated) in the
// catalogue, when an existing captured series receives a StaleNaN deletion, or
// when an unseen short-lived [sample, StaleNaN] series (HasNonStale &&
// LastIsStale) is recorded while the catalogue is not at cap_reached.
// admitted[i] is false when label normalisation fails, when the series routes
// to HLL overflow, or when an unseen stale-only (!HasNonStale && LastIsStale)
// series arrives.
func (c *Catalogue) RecordWithAdmissions(
	ctx context.Context,
	eval pipeline.EvaluatedBatch,
	fwd pipeline.ForwardResult,
) (pipeline.RecordResult, []bool, error) {
	return c.record(ctx, eval, fwd, true)
}

func (c *Catalogue) record(
	ctx context.Context,
	eval pipeline.EvaluatedBatch,
	fwd pipeline.ForwardResult,
	trackAdmissions bool,
) (pipeline.RecordResult, []bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return pipeline.RecordResult{}, nil, ctx.Err()
	}

	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return pipeline.RecordResult{}, nil, ErrClosed
	}

	batch := eval.Input
	if batch == nil {
		return pipeline.RecordResult{}, nil, nil
	}

	now := batch.ReceivedAt
	if now.IsZero() {
		now = time.Now()
	}

	if !fwd.Accepted {
		c.downstreamRejectedBatches.Add(1)
	}

	// Process batch-level metadata (PRW 1.0 WriteRequest.metadata and exposition
	// # TYPE / # HELP / # UNIT) before series so newly created metrics in this
	// batch inherit family metadata immediately.
	if len(batch.Metadata) > 0 {
		c.recordBatchMetadata(batch.Metadata, now)
	}

	var (
		res             pipeline.RecordResult
		admitted        []bool
		commitDPM       = fwd.Accepted
		commitAnomalies = fwd.Accepted || !fwd.Retryable
		recordedAnyData bool
	)
	if trackAdmissions && len(batch.Series) > 0 {
		admitted = make([]bool, len(batch.Series))
	}

	for i := range batch.Series {
		rec := &batch.Series[i]
		res.SamplesRecorded += uint64(rec.SampleCount)
		res.HistogramsRecorded += uint64(rec.HistogramCount)
		res.ExemplarsRecorded += uint64(rec.ExemplarCount)

		labels, metricName, ok := normaliseLabels(rec.Labels)
		if !ok {
			continue
		}

		overflowed, touched, seriesAdmitted := c.recordSeries(rec, labels, metricName, now, commitDPM, commitAnomalies)
		if overflowed {
			res.SeriesOverflowed++
		}
		if touched {
			recordedAnyData = true
		}
		if admitted != nil {
			admitted[i] = seriesAdmitted
		}
	}

	if commitDPM && recordedAnyData {
		c.noteIngestTime(now, batch.Protocol)
	}

	return res, admitted, nil
}

// HasSeries reports whether a series with the exact label set is currently
// active in the catalogue. Input labels are normalised identically to Record
// (sorted and deduplicated by label name, requiring a non-empty __name__).
func (c *Catalogue) HasSeries(labels []pipeline.LabelPair) bool {
	if c == nil {
		return false
	}
	norm, _, ok := normaliseLabels(labels)
	if !ok {
		return false
	}

	c.purgeMu.RLock()
	if c.closed {
		c.purgeMu.RUnlock()
		return false
	}

	hash := hashLabels(c.seed, norm)
	shard := &c.shards[hash>>60]
	shard.mu.RLock()
	found := c.findInShardLocked(shard, hash, norm) != nil
	shard.mu.RUnlock()
	c.purgeMu.RUnlock()
	return found
}

func (c *Catalogue) noteIngestTime(at time.Time, proto pipeline.Protocol) {
	c.stateMu.Lock()
	if !c.hasIngest {
		c.hasIngest = true
		c.firstIngestAt = at
		c.lastIngestAt = at
	} else {
		if at.Before(c.firstIngestAt) {
			c.firstIngestAt = at
		}
		if at.After(c.lastIngestAt) {
			c.lastIngestAt = at
		}
	}
	if proto == pipeline.ProtocolPRW2 || proto == pipeline.ProtocolPRW1 {
		c.hasStreamIngest = true
	}
	c.stateMu.Unlock()
}

func (c *Catalogue) noteCapReached(reason string) {
	c.stateMu.Lock()
	c.capReached = true
	c.capReason = reason
	c.stateMu.Unlock()
}

func (c *Catalogue) isCapReached() bool {
	c.stateMu.Lock()
	reached := c.capReached
	c.stateMu.Unlock()
	return reached
}

func normaliseLabels(in []pipeline.LabelPair) ([]pipeline.LabelPair, string, bool) {
	if len(in) == 0 {
		return nil, "", false
	}
	sorted := true
	var metricName string
	for i, lp := range in {
		if lp.Name == "__name__" {
			metricName = lp.Value
		}
		if i > 0 && in[i-1].Name >= lp.Name {
			sorted = false
		}
	}
	if sorted {
		if metricName == "" {
			return nil, "", false
		}
		return in, metricName, true
	}

	cp := make([]pipeline.LabelPair, len(in))
	copy(cp, in)
	slices.SortFunc(cp, func(a, b pipeline.LabelPair) int {
		return cmp.Compare(a.Name, b.Name)
	})
	// Deduplicate by keeping the last occurrence of any repeated label name.
	out := cp[:0]
	for _, lp := range cp {
		if len(out) > 0 && out[len(out)-1].Name == lp.Name {
			out[len(out)-1] = lp
		} else {
			out = append(out, lp)
		}
	}
	metricName = ""
	for _, lp := range out {
		if lp.Name == "__name__" {
			metricName = lp.Value
			break
		}
	}
	if metricName == "" {
		return nil, "", false
	}
	return out, metricName, true
}

func hashLabels(seed maphash.Seed, labels []pipeline.LabelPair) uint64 {
	var h maphash.Hash
	h.SetSeed(seed)
	var lenBuf [8]byte
	for _, lp := range labels {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(lp.Name)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.WriteString(lp.Name)
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(lp.Value)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.WriteString(lp.Value)
	}
	return h.Sum64()
}

func (c *Catalogue) recordSeries(
	rec *pipeline.SeriesRecord,
	labels []pipeline.LabelPair,
	metricName string,
	now time.Time,
	commitDPM bool,
	commitAnomalies bool,
) (overflowed bool, touched bool, admitted bool) {
	hash := hashLabels(c.seed, labels)
	nowNano := now.UnixNano()
	dpCount := uint64(rec.SampleCount) + uint64(rec.HistogramCount)

	// Read-first fast path: probe seriesShard.RLock() -> valueTable.RLock() so
	// steady-state updates avoid shard and valueTable write locks.
	if !rec.LastIsStale {
		shard := &c.shards[hash>>60]
		shard.mu.RLock()
		if entry := c.findInShardLocked(shard, hash, labels); entry != nil {
			c.updateExistingSeries(entry, rec, now, nowNano, dpCount, commitDPM, commitAnomalies)
			shard.mu.RUnlock()
			return false, true, true
		}
		shard.mu.RUnlock()
	}

	// Slow path: acquire the shard write lock for unseen series or StaleNaN.
	shard := &c.shards[hash>>60]
	shard.mu.Lock()

	if existing := c.findInShardLocked(shard, hash, labels); existing != nil {
		if rec.LastIsStale {
			c.updateExistingSeries(existing, rec, now, nowNano, dpCount, commitDPM, commitAnomalies)
			c.removeFromShardLocked(shard, existing)
			c.cleanupRemovedSeries(existing, now)
			c.seriesSetGen.Add(1)
			shard.mu.Unlock()
			return false, true, true
		}
		c.updateExistingSeries(existing, rec, now, nowNano, dpCount, commitDPM, commitAnomalies)
		shard.mu.Unlock()
		return false, true, true
	}

	// Unseen series whose final observation is StaleNaN: never insert a series.
	// Stale-only unseen series (!HasNonStale) are a complete no-op; mixed unseen
	// batches (HasNonStale && LastIsStale) still record metric metadata, DPM,
	// and intra-batch anomalies without retaining an active seriesEntry.
	if rec.LastIsStale {
		shard.mu.Unlock()
		if !rec.HasNonStale {
			return false, false, false
		}
		wasCapReached := c.isCapReached()
		overflowed, touched = c.recordMixedUnseenStale(hash, metricName, rec, now, dpCount, commitDPM, commitAnomalies)
		return overflowed, touched, !overflowed && !wasCapReached
	}

	// Check series cap BEFORE mutating valueTable or structural maps.
	if !c.budget.series.tryAcquire(1) {
		shard.mu.Unlock()
		c.handleOverflow(hash, metricName, rec, now, capReasonSeriesLimit, true, commitAnomalies)
		return true, true, false
	}

	pairCount := int64(len(labels))
	if !c.budget.labelPairs.tryAcquire(pairCount) {
		c.budget.series.release(1)
		shard.mu.Unlock()
		c.handleOverflow(hash, metricName, rec, now, capReasonLabelPairLimit, false, commitAnomalies)
		return true, true, false
	}

	// Reserve metric and label-name entries atomically before interning values.
	metric, labelIDs, createdMetric, capReason := c.acquireStructuralForSeries(metricName, labels, rec.Metadata, now)
	if capReason != "" {
		c.budget.labelPairs.release(pairCount)
		c.budget.series.release(1)
		shard.mu.Unlock()
		c.handleOverflow(hash, metricName, rec, now, capReason, false, commitAnomalies)
		return true, true, false
	}

	// Intern label values into the leaf-locked 16-shard valueTable.
	pairs := make([]labelPairID, len(labels))
	for i, lp := range labels {
		vid, ok := c.values.intern(lp.Value)
		if !ok {
			for j := range i {
				c.values.release(pairs[j].valueID)
			}
			c.rollbackStructuralForSeries(metric, labelIDs, createdMetric, now)
			c.budget.labelPairs.release(pairCount)
			c.budget.series.release(1)
			shard.mu.Unlock()
			c.handleOverflow(hash, metricName, rec, now, capReasonStringMemory, false, commitAnomalies)
			return true, true, false
		}
		pairs[i] = labelPairID{labelID: labelIDs[i], valueID: vid}
	}

	entry := &seriesEntry{
		hash:          hash,
		metric:        metric,
		labels:        pairs,
		firstSeenNano: nowNano,
		lastSeenNano:  nowNano,
	}
	if commitAnomalies && rec.HasTimestamp {
		entry.hasTimestamp = true
		entry.lastSampleTS = rec.MaxTimestampMs
	}

	insertIntoShardLocked(shard, entry)
	// Update DPM and native histogram flag while holding shard.mu (above
	// metricEntry.mu in the lock hierarchy) so concurrent StaleNaN/Sweep or
	// post-generation readers cannot observe the new series before its DPM
	// protects the metric from eviction.
	if (commitDPM && dpCount > 0) || rec.HistogramCount > 0 {
		metric.mu.Lock()
		if commitDPM && dpCount > 0 {
			metric.dpm.add(now, dpCount)
		}
		if rec.HistogramCount > 0 {
			metric.hasNativeHistogram = true
		}
		metric.mu.Unlock()
	}
	c.capturedSeries.Add(1)
	c.seriesSetGen.Add(1)
	shard.mu.Unlock()

	if commitAnomalies && rec.HasTimestamp {
		if rec.OutOfOrderCount > 0 {
			ooo := uint64(rec.OutOfOrderCount)
			metric.oooSamples.Add(ooo)
			c.totalOOOSamples.Add(ooo)
		}
		if rec.DuplicateTimestampCount > 0 {
			dup := uint64(rec.DuplicateTimestampCount)
			metric.dupSamples.Add(dup)
			c.totalDupSamples.Add(dup)
		}
	}

	return false, true, true
}

func (c *Catalogue) updateExistingSeries(
	entry *seriesEntry,
	rec *pipeline.SeriesRecord,
	now time.Time,
	nowNano int64,
	dpCount uint64,
	commitDPM bool,
	commitAnomalies bool,
) {
	var ooo, dup uint64

	entry.mu.Lock()
	if nowNano > entry.lastSeenNano {
		entry.lastSeenNano = nowNano
	}
	if commitAnomalies && rec.HasTimestamp {
		if entry.hasTimestamp {
			switch {
			case rec.MinTimestampMs < entry.lastSampleTS:
				ooo++
			case rec.MinTimestampMs == entry.lastSampleTS:
				dup++
			}
			if rec.MaxTimestampMs > entry.lastSampleTS {
				entry.lastSampleTS = rec.MaxTimestampMs
			}
		} else {
			entry.hasTimestamp = true
			entry.lastSampleTS = rec.MaxTimestampMs
		}
		ooo += uint64(rec.OutOfOrderCount)
		dup += uint64(rec.DuplicateTimestampCount)
	}
	entry.mu.Unlock()

	if ooo > 0 {
		entry.metric.oooSamples.Add(ooo)
		c.totalOOOSamples.Add(ooo)
	}
	if dup > 0 {
		entry.metric.dupSamples.Add(dup)
		c.totalDupSamples.Add(dup)
	}
	if commitDPM && dpCount > 0 {
		entry.metric.mu.Lock()
		entry.metric.dpm.add(now, dpCount)
		entry.metric.mu.Unlock()
	}
	if rec.HistogramCount > 0 {
		entry.metric.mu.Lock()
		entry.metric.hasNativeHistogram = true
		entry.metric.mu.Unlock()
	}
	if rec.Metadata != nil {
		c.maybeApplySeriesMetadata(entry.metric, rec.Metadata)
	}
}

// recordMixedUnseenStale records metric metadata, DPM, and intra-batch anomaly
// observations for an unseen series that carried non-stale observations before
// a trailing StaleNaN marker in the same batch, without inserting an active
// seriesEntry or mutating valueTable/label maps.
func (c *Catalogue) recordMixedUnseenStale(
	hash uint64,
	metricName string,
	rec *pipeline.SeriesRecord,
	now time.Time,
	dpCount uint64,
	commitDPM bool,
	commitAnomalies bool,
) (overflowed bool, touched bool) {
	applyObs := func(m *metricEntry) {
		if commitAnomalies && rec.HasTimestamp {
			if rec.OutOfOrderCount > 0 {
				ooo := uint64(rec.OutOfOrderCount)
				m.oooSamples.Add(ooo)
				c.totalOOOSamples.Add(ooo)
			}
			if rec.DuplicateTimestampCount > 0 {
				dup := uint64(rec.DuplicateTimestampCount)
				m.dupSamples.Add(dup)
				c.totalDupSamples.Add(dup)
			}
		}
		if (commitDPM && dpCount > 0) || rec.HistogramCount > 0 {
			m.mu.Lock()
			if commitDPM && dpCount > 0 {
				m.dpm.add(now, dpCount)
			}
			if rec.HistogramCount > 0 {
				m.hasNativeHistogram = true
			}
			m.mu.Unlock()
		}
		if rec.Metadata != nil {
			c.maybeApplySeriesMetadata(m, rec.Metadata)
		}
	}

	c.metaMu.RLock()
	if m := c.metricsByName[metricName]; m != nil {
		applyObs(m)
		c.metaMu.RUnlock()
		return false, true
	}
	c.metaMu.RUnlock()

	c.metaMu.Lock()
	if existing := c.metricsByName[metricName]; existing != nil {
		applyObs(existing)
		c.metaMu.Unlock()
		return false, true
	}

	if !c.budget.metrics.tryAcquire(1) {
		c.metaMu.Unlock()
		c.handleOverflow(hash, metricName, rec, now, capReasonMetricLimit, false, commitAnomalies)
		return true, true
	}
	if !c.budget.strings.tryAcquire(int64(len(metricName))) {
		c.budget.metrics.release(1)
		c.metaMu.Unlock()
		c.handleOverflow(hash, metricName, rec, now, capReasonStringMemory, false, commitAnomalies)
		return true, true
	}

	m := &metricEntry{
		id:   c.nextMetricID,
		name: metricName,
	}
	c.nextMetricID++
	c.metricsByName[metricName] = m
	c.metricsByID[m.id] = m

	if fm := c.lookupFamilyMetaLocked(metricName); fm != nil {
		c.applyMetadataStringsToMetric(m, fm.mtype, fm.help, fm.unit)
	}
	applyObs(m)
	c.metaMu.Unlock()
	return false, true
}

func (c *Catalogue) handleOverflow(
	hash uint64,
	metricName string,
	rec *pipeline.SeriesRecord,
	now time.Time,
	reason string,
	registerUnseenMetric bool,
	countOverflowSamples bool,
) {
	c.hll.add(hash, now)
	c.noteCapReached(reason)

	overflowDelta := uint64(rec.SampleCount) + uint64(rec.HistogramCount)
	if overflowDelta == 0 && rec.ExemplarCount > 0 {
		overflowDelta = 1
	}

	recordOverflowOnMetric := func(m *metricEntry) {
		m.mu.Lock()
		if now.After(m.lastOverflowAt) {
			m.lastOverflowAt = now
		}
		if rec.HistogramCount > 0 {
			m.hasNativeHistogram = true
		}
		m.mu.Unlock()
		if countOverflowSamples && overflowDelta > 0 {
			m.overflowSamples.Add(overflowDelta)
		}
	}

	// Fast lookup under metaMu.RLock so Sweep cannot evict m between lookup
	// and recording overflowSamples/lastOverflowAt.
	c.metaMu.RLock()
	if m := c.metricsByName[metricName]; m != nil {
		recordOverflowOnMetric(m)
		c.metaMu.RUnlock()
		if rec.Metadata != nil {
			c.maybeApplySeriesMetadata(m, rec.Metadata)
		}
		return
	}
	c.metaMu.RUnlock()

	if !registerUnseenMetric {
		return
	}

	// Register unseen metric during series_limit overflow up to metric and
	// string-byte caps, recording overflowSamples before releasing metaMu.Lock.
	c.metaMu.Lock()
	if existing := c.metricsByName[metricName]; existing != nil {
		recordOverflowOnMetric(existing)
		c.metaMu.Unlock()
		if rec.Metadata != nil {
			c.maybeApplySeriesMetadata(existing, rec.Metadata)
		}
		return
	}

	if !c.budget.metrics.tryAcquire(1) {
		c.metaMu.Unlock()
		return
	}
	if !c.budget.strings.tryAcquire(int64(len(metricName))) {
		c.budget.metrics.release(1)
		c.metaMu.Unlock()
		return
	}

	m := &metricEntry{
		id:             c.nextMetricID,
		name:           metricName,
		lastOverflowAt: now,
	}
	c.nextMetricID++
	c.metricsByName[metricName] = m
	c.metricsByID[m.id] = m

	if fm := c.lookupFamilyMetaLocked(metricName); fm != nil {
		c.applyMetadataStringsToMetric(m, fm.mtype, fm.help, fm.unit)
	}
	recordOverflowOnMetric(m)
	c.metaMu.Unlock()

	if rec.Metadata != nil {
		c.maybeApplySeriesMetadata(m, rec.Metadata)
	}
}

func (c *Catalogue) acquireStructuralForSeries(
	metricName string,
	labels []pipeline.LabelPair,
	meta *pipeline.MetricMetadata,
	_ time.Time,
) (metric *metricEntry, labelIDs []uint32, createdMetric bool, capReason string) {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()

	existingMetric := c.metricsByName[metricName]
	var unseenMetricBytes int64
	if existingMetric == nil {
		if !c.budget.metrics.tryAcquire(1) {
			return nil, nil, false, capReasonMetricLimit
		}
		unseenMetricBytes = int64(len(metricName))
	}

	var (
		unseenLabels      int64
		unseenLabelBytes  int64
		resolvedLabelPtrs = make([]*labelEntry, len(labels))
	)
	for i, lp := range labels {
		if le := c.labelsByName[lp.Name]; le != nil {
			resolvedLabelPtrs[i] = le
		} else {
			unseenLabels++
			unseenLabelBytes += int64(len(lp.Name))
		}
	}

	if unseenLabels > 0 && !c.budget.labelNames.tryAcquire(unseenLabels) {
		if existingMetric == nil {
			c.budget.metrics.release(1)
		}
		return nil, nil, false, capReasonLabelNameLimit
	}

	totalNameBytes := unseenMetricBytes + unseenLabelBytes
	if totalNameBytes > 0 && !c.budget.strings.tryAcquire(totalNameBytes) {
		if unseenLabels > 0 {
			c.budget.labelNames.release(unseenLabels)
		}
		if existingMetric == nil {
			c.budget.metrics.release(1)
		}
		return nil, nil, false, capReasonStringMemory
	}

	if existingMetric == nil {
		existingMetric = &metricEntry{
			id:   c.nextMetricID,
			name: metricName,
		}
		c.nextMetricID++
		c.metricsByName[metricName] = existingMetric
		c.metricsByID[existingMetric.id] = existingMetric
		createdMetric = true

		if fm := c.lookupFamilyMetaLocked(metricName); fm != nil {
			c.applyMetadataStringsToMetric(existingMetric, fm.mtype, fm.help, fm.unit)
		}
	}
	existingMetric.activeSeriesCount.Add(1)

	labelIDs = make([]uint32, len(labels))
	for i, lp := range labels {
		le := resolvedLabelPtrs[i]
		if le == nil {
			le = &labelEntry{
				id:   c.nextLabelID,
				name: lp.Name,
			}
			c.nextLabelID++
			c.labelsByName[lp.Name] = le
			c.labelsByID[le.id] = le
		}
		le.refCount++
		labelIDs[i] = le.id
	}

	if meta != nil {
		c.maybeApplySeriesMetadata(existingMetric, meta)
	}

	return existingMetric, labelIDs, createdMetric, ""
}

func (c *Catalogue) rollbackStructuralForSeries(metric *metricEntry, labelIDs []uint32, createdMetric bool, now time.Time) {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()

	for _, id := range labelIDs {
		if le := c.labelsByID[id]; le != nil && le.refCount > 0 {
			le.refCount--
			if le.refCount == 0 {
				delete(c.labelsByID, id)
				delete(c.labelsByName, le.name)
				c.budget.labelNames.release(1)
				c.budget.strings.release(int64(len(le.name)))
			}
		}
	}

	remaining := metric.activeSeriesCount.Add(-1)
	if createdMetric && remaining == 0 {
		c.deleteMetricIfDrainedLocked(metric, now)
	}
}

func (c *Catalogue) cleanupRemovedSeries(entry *seriesEntry, now time.Time) {
	for _, pair := range entry.labels {
		c.values.release(pair.valueID)
	}

	pairCount := int64(len(entry.labels))
	c.capturedSeries.Add(-1)
	c.budget.labelPairs.release(pairCount)
	c.budget.series.release(1)

	c.metaMu.Lock()
	for _, pair := range entry.labels {
		if le := c.labelsByID[pair.labelID]; le != nil && le.refCount > 0 {
			le.refCount--
			if le.refCount == 0 {
				delete(c.labelsByID, pair.labelID)
				delete(c.labelsByName, le.name)
				c.budget.labelNames.release(1)
				c.budget.strings.release(int64(len(le.name)))
			}
		}
	}
	if entry.metric.activeSeriesCount.Add(-1) == 0 {
		c.deleteMetricIfDrainedLocked(entry.metric, now)
	}
	c.metaMu.Unlock()
}

// deleteMetricIfDrainedLocked removes m when it has zero active series, zero
// active DPM buckets, and no active overflow window. Caller must hold metaMu.Lock().
func (c *Catalogue) deleteMetricIfDrainedLocked(m *metricEntry, now time.Time) bool {
	if m.activeSeriesCount.Load() != 0 {
		return false
	}
	if existing, ok := c.metricsByID[m.id]; !ok || existing != m {
		return false
	}
	m.mu.Lock()
	if m.evicted {
		m.mu.Unlock()
		return false
	}
	m.dpm.prune(now)
	if !m.dpm.allZero() {
		m.mu.Unlock()
		return false
	}
	if !m.lastOverflowAt.IsZero() && now.Sub(m.lastOverflowAt) <= c.activeWindow {
		m.mu.Unlock()
		return false
	}
	// Mark evicted before releasing m.mu so concurrent metadata updates cannot
	// charge string bytes to a detached metricEntry after strBytes is computed.
	m.evicted = true
	strBytes := int64(len(m.name) + len(m.help) + len(m.unit))
	m.mu.Unlock()

	delete(c.metricsByID, m.id)
	delete(c.metricsByName, m.name)
	c.budget.metrics.release(1)
	c.budget.strings.release(strBytes)
	return true
}

func (c *Catalogue) findInShardLocked(shard *seriesShard, hash uint64, labels []pipeline.LabelPair) *seriesEntry {
	b, ok := shard.buckets[hash]
	if !ok || b.first == nil {
		return nil
	}
	if c.entryMatchesLabels(b.first, labels) {
		return b.first
	}
	for _, entry := range b.extra {
		if c.entryMatchesLabels(entry, labels) {
			return entry
		}
	}
	return nil
}

// entryMatchesLabels verifies exact equality against entry while the caller
// holds shard.mu (RLock or Lock). Acquires valueTable RLocks and metaMu.RLock
// sequentially (never nested) in strict hierarchy order.
func (c *Catalogue) entryMatchesLabels(entry *seriesEntry, labels []pipeline.LabelPair) bool {
	if len(entry.labels) != len(labels) {
		return false
	}
	for i, pair := range entry.labels {
		if !c.values.lookupEqual(pair.valueID, labels[i].Value) {
			return false
		}
	}
	c.metaMu.RLock()
	for i, pair := range entry.labels {
		le := c.labelsByID[pair.labelID]
		if le == nil || le.name != labels[i].Name {
			c.metaMu.RUnlock()
			return false
		}
	}
	c.metaMu.RUnlock()
	return true
}

func insertIntoShardLocked(shard *seriesShard, entry *seriesEntry) {
	b := shard.buckets[entry.hash]
	if b.first == nil {
		b.first = entry
	} else {
		b.extra = append(b.extra, entry)
	}
	shard.buckets[entry.hash] = b
	entry.shardIdx = len(shard.entries)
	shard.entries = append(shard.entries, entry)
	shard.count++
}

func detachFromShardEntriesLocked(shard *seriesShard, target *seriesEntry) {
	idx := target.shardIdx
	lastIdx := len(shard.entries) - 1
	if idx < 0 || idx > lastIdx || shard.entries[idx] != target {
		return
	}
	if idx != lastIdx {
		moved := shard.entries[lastIdx]
		shard.entries[idx] = moved
		moved.shardIdx = idx
	}
	shard.entries[lastIdx] = nil
	shard.entries = shard.entries[:lastIdx]
	target.shardIdx = -1
}

func (c *Catalogue) removeFromShardLocked(shard *seriesShard, target *seriesEntry) bool {
	b, ok := shard.buckets[target.hash]
	if !ok || b.first == nil {
		return false
	}
	if b.first == target {
		if len(b.extra) == 0 {
			delete(shard.buckets, target.hash)
		} else {
			last := len(b.extra) - 1
			b.first = b.extra[last]
			b.extra[last] = nil
			b.extra = b.extra[:last]
			shard.buckets[target.hash] = b
		}
		detachFromShardEntriesLocked(shard, target)
		shard.count--
		return true
	}
	for i, e := range b.extra {
		if e == target {
			last := len(b.extra) - 1
			b.extra[i] = b.extra[last]
			b.extra[last] = nil
			b.extra = b.extra[:last]
			shard.buckets[target.hash] = b
			detachFromShardEntriesLocked(shard, target)
			shard.count--
			return true
		}
	}
	return false
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	i := maxBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

// maybeApplySeriesMetadata applies PRW 2.0 per-series metadata to m under a
// single m.mu lock acquisition, enforcing UTF-8-safe byte truncation and
// ignoring metrics already marked evicted.
func (c *Catalogue) maybeApplySeriesMetadata(m *metricEntry, meta *pipeline.MetricMetadata) {
	help := truncateUTF8(meta.Help, config.MaxHelpBytes)
	unit := truncateUTF8(meta.Unit, config.MaxUnitBytes)
	c.applyMetadataStringsToMetric(m, meta.Type, help, unit)
}

func (c *Catalogue) applyMetadataStringsToMetric(m *metricEntry, mtype pipeline.MetricType, help, unit string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.evicted {
		return
	}

	if mtype != pipeline.MetricTypeUnknown {
		m.mtype = mtype
	}
	if help != "" && help != m.help {
		delta := int64(len(help)) - int64(len(m.help))
		switch {
		case delta > 0:
			if c.budget.strings.tryAcquire(delta) {
				m.help = help
			} else {
				c.noteCapReached(capReasonStringMemory)
			}
		case delta < 0:
			m.help = help
			c.budget.strings.release(-delta)
		default:
			m.help = help
		}
	}
	if unit != "" && unit != m.unit {
		delta := int64(len(unit)) - int64(len(m.unit))
		switch {
		case delta > 0:
			if c.budget.strings.tryAcquire(delta) {
				m.unit = unit
			} else {
				c.noteCapReached(capReasonStringMemory)
			}
		case delta < 0:
			m.unit = unit
			c.budget.strings.release(-delta)
		default:
			m.unit = unit
		}
	}
}

func (c *Catalogue) recordBatchMetadata(items []pipeline.MetricMetadata, now time.Time) {
	for i := range items {
		item := &items[i]
		if item.FamilyName == "" {
			continue
		}
		help := truncateUTF8(item.Help, config.MaxHelpBytes)
		unit := truncateUTF8(item.Unit, config.MaxUnitBytes)

		c.metaMu.Lock()
		c.upsertFamilyMetaLocked(item.FamilyName, item.Type, help, unit, now)
		c.applyFamilyMetaRetroactivelyLocked(item.FamilyName, item.Type, help, unit)
		c.metaMu.Unlock()
	}
}

func (c *Catalogue) upsertFamilyMetaLocked(familyName string, mtype pipeline.MetricType, help, unit string, now time.Time) {
	if fm, ok := c.familyMeta[familyName]; ok {
		fm.lastSeenAt = now
		if mtype != pipeline.MetricTypeUnknown {
			fm.mtype = mtype
		}
		if help != "" && help != fm.help {
			delta := int64(len(help)) - int64(len(fm.help))
			switch {
			case delta > 0:
				if c.budget.strings.tryAcquire(delta) {
					fm.help = help
				} else {
					c.noteCapReached(capReasonStringMemory)
				}
			case delta < 0:
				fm.help = help
				c.budget.strings.release(-delta)
			default:
				fm.help = help
			}
		}
		if unit != "" && unit != fm.unit {
			delta := int64(len(unit)) - int64(len(fm.unit))
			switch {
			case delta > 0:
				if c.budget.strings.tryAcquire(delta) {
					fm.unit = unit
				} else {
					c.noteCapReached(capReasonStringMemory)
				}
			case delta < 0:
				fm.unit = unit
				c.budget.strings.release(-delta)
			default:
				fm.unit = unit
			}
		}
		return
	}

	if !c.budget.familyMeta.tryAcquire(1) {
		return
	}
	bytesNeeded := int64(len(familyName) + len(help) + len(unit))
	if !c.budget.strings.tryAcquire(bytesNeeded) {
		c.budget.familyMeta.release(1)
		c.noteCapReached(capReasonStringMemory)
		return
	}
	c.familyMeta[familyName] = &familyMetaEntry{
		familyName: familyName,
		mtype:      mtype,
		help:       help,
		unit:       unit,
		lastSeenAt: now,
	}
}

func (c *Catalogue) applyFamilyMetaRetroactivelyLocked(familyName string, mtype pipeline.MetricType, help, unit string) {
	if m := c.metricsByName[familyName]; m != nil {
		c.applyMetadataStringsToMetric(m, mtype, help, unit)
	}
	for _, suffix := range canonicalMetadataSuffixes {
		suffixed := familyName + suffix
		m := c.metricsByName[suffixed]
		if m == nil {
			continue
		}
		if _, hasExact := c.familyMeta[suffixed]; hasExact {
			continue
		}
		c.applyMetadataStringsToMetric(m, mtype, help, unit)
	}
}

func (c *Catalogue) lookupFamilyMetaLocked(metricName string) *familyMetaEntry {
	if fm, ok := c.familyMeta[metricName]; ok {
		return fm
	}
	for _, suffix := range canonicalMetadataSuffixes {
		if len(metricName) > len(suffix) && strings.HasSuffix(metricName, suffix) {
			base := metricName[:len(metricName)-len(suffix)]
			if fm, ok := c.familyMeta[base]; ok {
				return fm
			}
		}
	}
	return nil
}

func (c *Catalogue) hasMatchingMetricLocked(familyName string) bool {
	if _, ok := c.metricsByName[familyName]; ok {
		return true
	}
	for _, suffix := range canonicalMetadataSuffixes {
		if _, ok := c.metricsByName[familyName+suffix]; ok {
			return true
		}
	}
	return false
}

// Generation returns the monotonic generation counter incremented whenever the
// active series set changes.
func (c *Catalogue) Generation() uint64 {
	return c.seriesSetGen.Load()
}

func (c *Catalogue) dpmWindow(now time.Time) (elapsedMinutes float64, available bool) {
	c.stateMu.Lock()
	hasIngest := c.hasIngest
	hasStream := c.hasStreamIngest
	first := c.firstIngestAt
	last := c.lastIngestAt
	c.stateMu.Unlock()

	if !hasIngest {
		return 0, false
	}
	if !hasStream && first.Equal(last) {
		return 0, false
	}
	elapsed := now.Sub(first)
	if elapsed < dpmMinWindow {
		elapsed = dpmMinWindow
	} else if elapsed > dpmMaxWindow {
		elapsed = dpmMaxWindow
	}
	return elapsed.Minutes(), true
}

// IngestDPM returns the captured series count and total estimated DPM across
// all live metrics. estimatedDPM is nil when no ingest has occurred or when
// only a single exposition scrape has arrived (firstIngestAt == lastIngestAt).
func (c *Catalogue) IngestDPM(now time.Time) (int64, *float64) {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return 0, nil
	}

	captured := c.capturedSeries.Load()
	elapsedMin, ok := c.dpmWindow(now)
	if !ok {
		return captured, nil
	}

	var total float64
	c.metaMu.RLock()
	for _, m := range c.metricsByID {
		m.mu.Lock()
		ringSum := m.dpm.sum(now)
		m.mu.Unlock()
		total += float64(ringSum) / elapsedMin
	}
	c.metaMu.RUnlock()

	return captured, &total
}

const (
	maxFlatVisitLabelID    = 65536
	maxPooledVisitBatchCap = 65536
	maxPooledVisitPairsCap = 512_000
)

type seriesVisitItem struct {
	metricID   uint32
	metricName string
	start      int
	length     int
}

type visitSeriesScratch struct {
	batch    []seriesVisitItem
	pairsBuf []pipeline.LabelPair
	idsBuf   []uint32
}

var visitScratchPool = sync.Pool{
	New: func() any {
		return &visitSeriesScratch{}
	},
}

// visitLabelNames caches immutable label names by label ID for one visit.
// Label IDs are monotonic and never reused while the catalogue holds them, so
// a name synced once stays valid for the rest of the visit.
type visitLabelNames struct {
	flat   []string
	sparse map[uint32]string
	synced uint32
}

// syncLocked refreshes the cache from c.labelsByID. The caller holds
// c.metaMu for reading.
func (n *visitLabelNames) syncLocked(c *Catalogue) {
	if c.nextLabelID == n.synced {
		return
	}
	needFlat := maxFlatVisitLabelID
	if c.nextLabelID < maxFlatVisitLabelID {
		needFlat = int(c.nextLabelID)
	}
	if needFlat > len(n.flat) {
		next := make([]string, needFlat)
		copy(next, n.flat)
		n.flat = next
	}
	for id, le := range c.labelsByID {
		if id < uint32(len(n.flat)) { //nolint:gosec // len(n.flat) <= maxFlatVisitLabelID
			n.flat[id] = le.name
		} else {
			if n.sparse == nil {
				n.sparse = make(map[uint32]string)
			}
			n.sparse[id] = le.name
		}
	}
	n.synced = c.nextLabelID
}

func getVisitScratch() *visitSeriesScratch {
	scratch, _ := visitScratchPool.Get().(*visitSeriesScratch)
	if scratch == nil {
		scratch = &visitSeriesScratch{}
	}
	return scratch
}

func putVisitScratch(s *visitSeriesScratch) {
	// Zero string-bearing buffers before returning to sync.Pool so
	// evicted or purged strings are never retained across calls.
	clear(s.batch[:cap(s.batch)])
	clear(s.pairsBuf[:cap(s.pairsBuf)])
	if cap(s.batch) <= maxPooledVisitBatchCap && cap(s.pairsBuf) <= maxPooledVisitPairsCap {
		s.batch = s.batch[:0]
		s.pairsBuf = s.pairsBuf[:0]
		s.idsBuf = s.idsBuf[:0]
		visitScratchPool.Put(s)
	}
}

// copyShard copies shard i's active series (metric IDs, immutable metric
// names, sorted label pairs including __name__, and label IDs) into s under
// purgeMu, shard, and valueTable read locks, releasing every lock before it
// returns. It reports false when the catalogue is closed.
func (c *Catalogue) copyShard(i int, s *visitSeriesScratch, names *visitLabelNames) bool {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return false
	}

	shard := &c.shards[i]
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	batch := s.batch[:0]
	pairsBuf := s.pairsBuf[:0]
	idsBuf := s.idsBuf[:0]

	entries := shard.entries
	if len(entries) > 0 {
		// Sync immutable label names under metaMu.RLock() BEFORE acquiring
		// valueTable locks so lock ordering stays strictly acyclic
		// (seriesShard -> metaMu, then seriesShard -> valueShard[0..15]).
		c.metaMu.RLock()
		names.syncLocked(c)
		c.metaMu.RUnlock()

		// Pre-size reusable shard buffers once with modest shard-skew headroom.
		targetSeriesCap := len(entries) + len(entries)/16
		if cap(batch) < len(entries) {
			batch = make([]seriesVisitItem, 0, targetSeriesCap)
		}
		if cap(pairsBuf) == 0 {
			labelHint := max(len(entries[0].labels), 8)
			initPairsCap := targetSeriesCap * labelHint
			pairsBuf = make([]pipeline.LabelPair, 0, initPairsCap)
			idsBuf = make([]uint32, 0, initPairsCap)
		}

		labelNamesFlat := names.flat
		labelNamesMap := names.sparse
		flatLen := uint32(len(labelNamesFlat)) //nolint:gosec // len(labelNamesFlat) <= maxFlatVisitLabelID

		// Acquire all 16 value shard read locks once in ascending index order
		// instead of locking/unlocking per label pair.
		vt := c.values
		vt.rlockAll()
		for _, entry := range entries {
			lbls := entry.labels
			n := len(lbls)
			start := len(pairsBuf)
			end := start + n
			if end > cap(pairsBuf) {
				newCap := max(cap(pairsBuf)*2, end)
				nextPairs := make([]pipeline.LabelPair, end, newCap)
				copy(nextPairs, pairsBuf)
				pairsBuf = nextPairs
				nextIDs := make([]uint32, end, newCap)
				copy(nextIDs, idsBuf)
				idsBuf = nextIDs
			} else {
				pairsBuf = pairsBuf[:end]
				idsBuf = idsBuf[:end]
			}
			dstPairs := pairsBuf[start:end]
			dstIDs := idsBuf[start:end]
			for j, lp := range lbls {
				var name string
				if lp.labelID < flatLen {
					name = labelNamesFlat[lp.labelID]
				} else if labelNamesMap != nil {
					name = labelNamesMap[lp.labelID]
				}
				dstPairs[j] = pipeline.LabelPair{
					Name:  name,
					Value: vt.getLocked(lp.valueID),
				}
				dstIDs[j] = lp.labelID
			}
			batch = append(batch, seriesVisitItem{
				metricID:   entry.metric.id,
				metricName: entry.metric.name,
				start:      start,
				length:     n,
			})
		}
		vt.runlockAll()
	}

	s.batch = batch
	s.pairsBuf = pairsBuf
	s.idsBuf = idsBuf
	return true
}

// emitShard invokes fn for every series copied into s, in shard entry order,
// and reports false when fn stopped the iteration.
func emitShard(s *visitSeriesScratch, fn func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool) bool {
	for _, item := range s.batch {
		end := item.start + item.length
		if !fn(item.metricID, item.metricName, s.pairsBuf[item.start:end:end], s.idsBuf[item.start:end:end]) {
			return false
		}
	}
	return true
}

// NumShards returns the number of series shards; VisitShard accepts shard
// indexes 0 to NumShards()-1.
func (c *Catalogue) NumShards() int {
	return numSeriesShards
}

// VisitSeries iterates every active series across all 16 shards, copying
// immutable metric names, sorted label pairs (including __name__), and label
// IDs under purgeMu, shard, and valueTable read locks before releasing ALL
// locks (including purgeMu) and invoking fn. Iteration stops early if fn
// returns false.
//
// Shards are visited in index order and each shard's series in its entry
// order, so VisitSeries visits series in the same order as calling VisitShard
// for shards 0 to NumShards()-1 in turn.
//
// The labels and labelIDs slices passed to fn are backed by reusable per-shard
// buffers and are valid only until fn returns; callers that need to retain them
// must copy them.
func (c *Catalogue) VisitSeries(fn func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool) {
	if fn == nil {
		return
	}

	scratch := getVisitScratch()
	defer putVisitScratch(scratch)

	var names visitLabelNames
	for i := range c.shards {
		if !c.copyShard(i, scratch, &names) {
			return
		}
		if !emitShard(scratch, fn) {
			return
		}
	}
}

// VisitShards visits whole shards for one worker goroutine: it calls next
// for a shard index until next reports false, and visits each shard exactly
// as VisitSeries does for that shard (copied under read locks that are all
// released before fn runs, series in shard entry order), passing the shard
// index to fn. One copy buffer is reused across the shards of one call, so a
// worker that takes several shards allocates it once. Different goroutines
// may call VisitShards at once for different shards. Indexes outside 0 to
// NumShards()-1 visit nothing. Iteration stops early if fn returns false.
func (c *Catalogue) VisitShards(next func() (int, bool), fn func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool) {
	if next == nil || fn == nil {
		return
	}

	scratch := getVisitScratch()
	defer putVisitScratch(scratch)

	var names visitLabelNames
	for {
		shard, ok := next()
		if !ok {
			return
		}
		if shard < 0 || shard >= numSeriesShards {
			continue
		}
		if !c.copyShard(shard, scratch, &names) {
			return
		}
		if !emitShard(scratch, func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
			return fn(shard, metricID, metricName, labels, labelIDs)
		}) {
			return
		}
	}
}

type metricVisitItem struct {
	id           uint32
	name         string
	mtype        pipeline.MetricType
	activeSeries int64
	estimatedDPM *float64
}

// VisitMetrics iterates every live metric in deterministic metric-ID order,
// releasing all locks (including purgeMu and metaMu) before invoking fn.
// Iteration stops early if fn returns false.
func (c *Catalogue) VisitMetrics(now time.Time, fn func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool) {
	if fn == nil {
		return
	}

	c.purgeMu.RLock()
	if c.closed {
		c.purgeMu.RUnlock()
		return
	}

	elapsedMin, dpmOK := c.dpmWindow(now)

	c.metaMu.RLock()
	items := make([]metricVisitItem, 0, len(c.metricsByID))
	for _, m := range c.metricsByID {
		m.mu.Lock()
		mtype := m.mtype
		var dpmPtr *float64
		if dpmOK {
			v := float64(m.dpm.sum(now)) / elapsedMin
			dpmPtr = &v
		}
		m.mu.Unlock()
		items = append(items, metricVisitItem{
			id:           m.id,
			name:         m.name,
			mtype:        mtype,
			activeSeries: m.activeSeriesCount.Load(),
			estimatedDPM: dpmPtr,
		})
	}
	c.metaMu.RUnlock()
	c.purgeMu.RUnlock()

	slices.SortFunc(items, func(a, b metricVisitItem) int {
		return cmp.Compare(a.id, b.id)
	})
	for _, it := range items {
		if !fn(it.id, it.name, it.mtype, it.activeSeries, it.estimatedDPM) {
			return
		}
	}
}

// Summary returns a point-in-time workspace ingest and cardinality summary.
func (c *Catalogue) Summary(now time.Time) SummarySnapshot {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return SummarySnapshot{ActiveWindow: c.activeWindow}
	}

	c.stateMu.Lock()
	capReached := c.capReached
	capReason := c.capReason
	c.stateMu.Unlock()

	elapsedMin, dpmOK := c.dpmWindow(now)

	var (
		metricCount int
		totalDPM    float64
	)
	c.metaMu.RLock()
	metricCount = len(c.metricsByID)
	if dpmOK {
		for _, m := range c.metricsByID {
			m.mu.Lock()
			ringSum := m.dpm.sum(now)
			m.mu.Unlock()
			totalDPM += float64(ringSum) / elapsedMin
		}
	}
	c.metaMu.RUnlock()

	var dpmPtr *float64
	if dpmOK {
		dpmPtr = &totalDPM
	}

	return SummarySnapshot{
		ActiveWindow:              c.activeWindow,
		CapReached:                capReached,
		CapReason:                 capReason,
		CapturedSeries:            c.capturedSeries.Load(),
		OverflowEstimatedSeries:   c.hll.estimate(now),
		MetricCount:               metricCount,
		EstimatedDPM:              dpmPtr,
		OutOfOrderSamples:         c.totalOOOSamples.Load(),
		DuplicateTimestampSamples: c.totalDupSamples.Load(),
		DownstreamRejectedBatches: c.downstreamRejectedBatches.Load(),
	}
}

func snapshotMetricEntry(m *metricEntry, now time.Time, elapsedMin float64, dpmOK bool) MetricSnapshot {
	m.mu.Lock()
	mtype := m.mtype
	help := m.help
	unit := m.unit
	hasNative := m.hasNativeHistogram
	var dpmPtr *float64
	if dpmOK {
		v := float64(m.dpm.sum(now)) / elapsedMin
		dpmPtr = &v
	}
	m.mu.Unlock()

	return MetricSnapshot{
		MetricID:                  m.id,
		Name:                      m.name,
		Type:                      mtype,
		Help:                      help,
		Unit:                      unit,
		ActiveSeries:              m.activeSeriesCount.Load(),
		EstimatedDPM:              dpmPtr,
		HasNativeHistogram:        hasNative,
		OutOfOrderSamples:         m.oooSamples.Load(),
		DuplicateTimestampSamples: m.dupSamples.Load(),
		OverflowSamples:           m.overflowSamples.Load(),
	}
}

// Metrics returns point-in-time snapshots of all live metrics sorted by
// MetricID ascending.
func (c *Catalogue) Metrics(now time.Time) []MetricSnapshot {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return nil
	}

	elapsedMin, dpmOK := c.dpmWindow(now)

	c.metaMu.RLock()
	out := make([]MetricSnapshot, 0, len(c.metricsByID))
	for _, m := range c.metricsByID {
		out = append(out, snapshotMetricEntry(m, now, elapsedMin, dpmOK))
	}
	c.metaMu.RUnlock()

	slices.SortFunc(out, func(a, b MetricSnapshot) int {
		return cmp.Compare(a.MetricID, b.MetricID)
	})
	return out
}

// MetricDetail computes lazy exact per-label distinct counts and top-K values
// for metricID, excluding __name__.
func (c *Catalogue) MetricDetail(metricID uint32, topK int, now time.Time) (MetricDetailSnapshot, bool) {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return MetricDetailSnapshot{}, false
	}

	elapsedMin, dpmOK := c.dpmWindow(now)

	c.metaMu.RLock()
	m := c.metricsByID[metricID]
	if m == nil {
		c.metaMu.RUnlock()
		return MetricDetailSnapshot{}, false
	}
	metricSnap := snapshotMetricEntry(m, now, elapsedMin, dpmOK)
	c.metaMu.RUnlock()

	labelNames := make(map[uint32]string)
	byLabel := make(map[uint32]map[string]int64)

	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.RLock()
		processEntry := func(entry *seriesEntry) {
			if entry.metric.id != metricID {
				return
			}
			for _, lp := range entry.labels {
				name, ok := labelNames[lp.labelID]
				if !ok {
					c.metaMu.RLock()
					if le := c.labelsByID[lp.labelID]; le != nil {
						name = le.name
					}
					c.metaMu.RUnlock()
					labelNames[lp.labelID] = name
				}
				if name == "" || name == "__name__" {
					continue
				}
				val := c.values.get(lp.valueID)
				vals := byLabel[lp.labelID]
				if vals == nil {
					vals = make(map[string]int64)
					byLabel[lp.labelID] = vals
				}
				vals[val]++
			}
		}
		for _, b := range shard.buckets {
			if b.first != nil {
				processEntry(b.first)
			}
			for _, e := range b.extra {
				processEntry(e)
			}
		}
		shard.mu.RUnlock()
	}

	stats := make([]LabelValueStat, 0, len(byLabel))
	for labelID, vals := range byLabel {
		top := rankTopValues(vals, topK)
		stats = append(stats, LabelValueStat{
			LabelID:        labelID,
			Name:           labelNames[labelID],
			DistinctValues: len(vals),
			TopValues:      top,
		})
	}
	slices.SortFunc(stats, func(a, b LabelValueStat) int {
		if c := cmp.Compare(b.DistinctValues, a.DistinctValues); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})

	return MetricDetailSnapshot{
		Metric: metricSnap,
		Labels: stats,
	}, true
}

func rankTopValues(vals map[string]int64, topK int) []ValueCount {
	if topK <= 0 || len(vals) == 0 {
		return nil
	}
	all := make([]ValueCount, 0, len(vals))
	for val, count := range vals {
		all = append(all, ValueCount{
			Value:       val,
			SeriesCount: count,
		})
	}
	slices.SortFunc(all, func(a, b ValueCount) int {
		if c := cmp.Compare(b.SeriesCount, a.SeriesCount); c != 0 {
			return c
		}
		return cmp.Compare(a.Value, b.Value)
	})
	if len(all) > topK {
		all = all[:topK]
	}
	return all
}

// LabelList returns the memoised aggregate label summary slice excluding
// __name__. Each call returns a fresh slice copy so callers may sort or filter
// without mutating the cache.
//
// The cache is keyed by the series-set generation. A change in the generation
// alone recomputes only when the cached result is at least
// config.PredictionChurnInterval older than now, so polling under steady
// series churn does not rescan every active series on each call; a now before
// the cached time also recomputes. Purge and Close always invalidate the cache.
func (c *Catalogue) LabelList(now time.Time) []LabelSummary {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return nil
	}

	c.labelListMu.Lock()
	defer c.labelListMu.Unlock()

	gen := c.seriesSetGen.Load()
	if c.labelListValid {
		age := now.Sub(c.labelListAt)
		if c.labelListGen == gen || (age >= 0 && age < config.PredictionChurnInterval) {
			return append([]LabelSummary(nil), c.labelListCache...)
		}
	}

	type labelAcc struct {
		name    string
		values  map[string]struct{}
		metrics map[uint32]struct{}
	}
	labelNames := make(map[uint32]string)
	accByID := make(map[uint32]*labelAcc)

	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.RLock()
		processEntry := func(entry *seriesEntry) {
			mid := entry.metric.id
			for _, lp := range entry.labels {
				name, ok := labelNames[lp.labelID]
				if !ok {
					c.metaMu.RLock()
					if le := c.labelsByID[lp.labelID]; le != nil {
						name = le.name
					}
					c.metaMu.RUnlock()
					labelNames[lp.labelID] = name
				}
				if name == "" || name == "__name__" {
					continue
				}
				val := c.values.get(lp.valueID)
				acc := accByID[lp.labelID]
				if acc == nil {
					acc = &labelAcc{
						name:    name,
						values:  make(map[string]struct{}),
						metrics: make(map[uint32]struct{}),
					}
					accByID[lp.labelID] = acc
				}
				acc.values[val] = struct{}{}
				acc.metrics[mid] = struct{}{}
			}
		}
		for _, b := range shard.buckets {
			if b.first != nil {
				processEntry(b.first)
			}
			for _, e := range b.extra {
				processEntry(e)
			}
		}
		shard.mu.RUnlock()
	}

	out := make([]LabelSummary, 0, len(accByID))
	for id, acc := range accByID {
		out = append(out, LabelSummary{
			LabelID:        id,
			Name:           acc.name,
			DistinctValues: len(acc.values),
			MetricCount:    len(acc.metrics),
		})
	}
	slices.SortFunc(out, func(a, b LabelSummary) int {
		if c := cmp.Compare(b.DistinctValues, a.DistinctValues); c != 0 {
			return c
		}
		if c := cmp.Compare(b.MetricCount, a.MetricCount); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})

	c.labelListCache = out
	c.labelListGen = gen
	c.labelListAt = now
	c.labelListValid = true
	return append([]LabelSummary(nil), out...)
}

// LabelDetail computes lazy exact top-K values and up to
// MaxLabelDetailMetrics sorted affected metric names for labelID.
func (c *Catalogue) LabelDetail(labelID uint32, topK int) (LabelDetailSnapshot, bool) {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return LabelDetailSnapshot{}, false
	}

	c.metaMu.RLock()
	le := c.labelsByID[labelID]
	if le == nil || le.name == "__name__" {
		c.metaMu.RUnlock()
		return LabelDetailSnapshot{}, false
	}
	labelName := le.name
	c.metaMu.RUnlock()

	vals := make(map[string]int64)
	metricSet := make(map[string]struct{})

	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.RLock()
		processEntry := func(entry *seriesEntry) {
			for _, lp := range entry.labels {
				if lp.labelID != labelID {
					continue
				}
				val := c.values.get(lp.valueID)
				vals[val]++
				metricSet[entry.metric.name] = struct{}{}
				break
			}
		}
		for _, b := range shard.buckets {
			if b.first != nil {
				processEntry(b.first)
			}
			for _, e := range b.extra {
				processEntry(e)
			}
		}
		shard.mu.RUnlock()
	}

	metrics := make([]string, 0, len(metricSet))
	for name := range metricSet {
		metrics = append(metrics, name)
	}
	slices.Sort(metrics)
	if len(metrics) > MaxLabelDetailMetrics {
		metrics = metrics[:MaxLabelDetailMetrics]
	}

	return LabelDetailSnapshot{
		Label: LabelSummary{
			LabelID:        labelID,
			Name:           labelName,
			DistinctValues: len(vals),
			MetricCount:    len(metricSet),
		},
		TopValues: rankTopValues(vals, topK),
		Metrics:   metrics,
	}, true
}

// Sweep evicts series whose lastSeenAt is older than activeWindow, rotates
// expired HLL overflow buckets, evicts drained metrics and zero-refcount
// labels, and reaps stale unmatched PRW 1.0 familyMetadata entries.
func (c *Catalogue) Sweep(now time.Time) {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return
	}

	var evictedAny bool
	nowNano := now.UnixNano()
	windowNano := c.activeWindow.Nanoseconds()

	isExpired := func(entry *seriesEntry) bool {
		entry.mu.Lock()
		lastSeen := entry.lastSeenNano
		entry.mu.Unlock()
		return nowNano > lastSeen && nowNano-lastSeen > windowNano
	}

	for i := range c.shards {
		shard := &c.shards[i]
		var expired []*seriesEntry

		shard.mu.Lock()
		for hash, b := range shard.buckets {
			if len(b.extra) == 0 {
				// Fast non-collision path: zero allocations when entry is still active.
				if b.first != nil && isExpired(b.first) {
					expired = append(expired, b.first)
					delete(shard.buckets, hash)
				}
				continue
			}

			var kept []*seriesEntry
			if b.first != nil {
				if isExpired(b.first) {
					expired = append(expired, b.first)
				} else {
					kept = append(kept, b.first)
				}
			}
			for _, e := range b.extra {
				if isExpired(e) {
					expired = append(expired, e)
				} else {
					kept = append(kept, e)
				}
			}
			switch len(kept) {
			case 0:
				delete(shard.buckets, hash)
			case 1:
				shard.buckets[hash] = seriesBucket{first: kept[0]}
			default:
				shard.buckets[hash] = seriesBucket{first: kept[0], extra: kept[1:]}
			}
		}
		if len(expired) > 0 {
			shard.count -= len(expired)
			for _, entry := range expired {
				detachFromShardEntriesLocked(shard, entry)
				c.cleanupRemovedSeries(entry, now)
			}
			evictedAny = true
		}
		shard.mu.Unlock()
	}

	if evictedAny {
		c.seriesSetGen.Add(1)
	}

	c.hll.rotate(now)

	c.metaMu.Lock()
	for _, m := range c.metricsByID {
		c.deleteMetricIfDrainedLocked(m, now)
	}
	for id, le := range c.labelsByID {
		if le.refCount == 0 {
			delete(c.labelsByID, id)
			delete(c.labelsByName, le.name)
			c.budget.labelNames.release(1)
			c.budget.strings.release(int64(len(le.name)))
		}
	}
	for name, fm := range c.familyMeta {
		if now.Sub(fm.lastSeenAt) > c.activeWindow && !c.hasMatchingMetricLocked(name) {
			delete(c.familyMeta, name)
			c.budget.familyMeta.release(1)
			c.budget.strings.release(int64(len(fm.familyName) + len(fm.help) + len(fm.unit)))
		}
	}
	c.metaMu.Unlock()
}

func (c *Catalogue) clearContentsLocked() {
	for i := range c.shards {
		c.shards[i].buckets = make(map[uint64]seriesBucket)
		c.shards[i].entries = nil
		c.shards[i].count = 0
	}
	c.values.clear()
	c.hll.clear()

	c.metricsByName = make(map[string]*metricEntry)
	c.metricsByID = make(map[uint32]*metricEntry)
	c.labelsByName = make(map[string]*labelEntry)
	c.labelsByID = make(map[uint32]*labelEntry)
	c.familyMeta = make(map[string]*familyMetaEntry)

	c.hasIngest = false
	c.hasStreamIngest = false
	c.firstIngestAt = time.Time{}
	c.lastIngestAt = time.Time{}
	c.capReached = false
	c.capReason = ""

	c.capturedSeries.Store(0)
	c.totalOOOSamples.Store(0)
	c.totalDupSamples.Store(0)
	c.downstreamRejectedBatches.Store(0)
	c.seriesSetGen.Add(1)

	c.labelListCache = nil
	c.labelListValid = false
	c.labelListGen = 0
	c.labelListAt = time.Time{}

	c.budget.reset()
}

// Purge clears all catalogue state and zeroes the GlobalBudget counters,
// keeping the catalogue open.
func (c *Catalogue) Purge() {
	c.purgeMu.Lock()
	defer c.purgeMu.Unlock()
	if c.closed {
		return
	}

	c.clearContentsLocked()
}

// Close permanently closes the catalogue (idempotent), draining in-flight
// operations, clearing all state, zeroing the GlobalBudget counters, and
// freeing the budget for another Catalogue.
func (c *Catalogue) Close() {
	c.purgeMu.Lock()
	defer c.purgeMu.Unlock()
	if c.closed {
		return
	}

	c.clearContentsLocked()
	c.closed = true
	c.budget.attached.Store(false)
}
