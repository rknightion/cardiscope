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
	"math"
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

// ErrFrozen is returned by Record, RecordWithAdmissions, and LoadMetric on a
// frozen Catalogue (#18).
var ErrFrozen = errors.New("catalogue: frozen")

// ErrInvalidMetricRecord is returned by LoadMetric for an empty metric name,
// help over config.MaxHelpBytes, or a unit over config.MaxUnitBytes.
var ErrInvalidMetricRecord = errors.New("catalogue: invalid metric record")

// CapError reports the cap that refused a LoadMetric call. Reason is a
// cap_reason ("metric_limit" or "string_memory").
type CapError struct {
	Reason string
}

func (e *CapError) Error() string {
	return "catalogue: " + e.Reason + " reached"
}

// MetricRecord is one metric's metadata as LoadMetric applies it (#18).
type MetricRecord struct {
	Name string
	Type pipeline.MetricType
	Help string
	Unit string
}

// FrozenMetric is one metric's state as its source captured it (#18).
type FrozenMetric struct {
	Name string
	// EstimatedDPM is the metric's DPM at capture; ignored unless
	// FrozenState.DPMKnown.
	EstimatedDPM              float64
	HasNativeHistogram        bool
	OutOfOrderSamples         uint64
	DuplicateTimestampSamples uint64
	OverflowSamples           uint64
}

// FrozenState is the workspace-level and per-metric state Freeze installs
// (#18).
type FrozenState struct {
	ActiveWindow time.Duration
	// DPMKnown is false for a source fed by one exposition scrape: every DPM
	// is then reported as nil.
	DPMKnown                  bool
	CapReached                bool
	CapReason                 string
	OverflowEstimatedSeries   int64
	OutOfOrderSamples         uint64
	DuplicateTimestampSamples uint64
	// Metrics lists every metric in source order (ascending source metric
	// ID).
	Metrics []FrozenMetric
}

const (
	// MaxLabelDetailMetrics is the maximum number of affected metric names
	// returned by LabelDetail.
	MaxLabelDetailMetrics = 100

	numSeriesShards = 16

	// sweepDeleteBatch bounds how many expired candidates Sweep revalidates
	// and detaches under a single shard.mu.Lock() hold so mass expiry cannot
	// stall concurrent ingest on that shard.
	sweepDeleteBatch = 256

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
			if c.countAcquires {
				c.acquires.Add(1)
			}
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
	b.series.countAcquires = true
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
// MaxLabelDetailMetrics sorted affected metric names with their corresponding IDs.
type LabelDetailSnapshot struct {
	Label     LabelSummary
	TopValues []ValueCount
	Metrics   []string
	MetricIDs []uint32 // indexed in the same order as Metrics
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
	// overflowRecords counts refused series records since the last Sweep,
	// which moves it into rank (#19).
	overflowRecords atomic.Uint64
	// rank holds overflowRecords of the last OverflowRankSweeps sweeps.
	// Written by Sweep under metaMu.Lock(), read under metaMu.RLock().
	rank [config.OverflowRankSweeps]uint32

	mu                 sync.Mutex // guards metadata, native histogram flag, DPM ring, overflow time and reason, evicted
	mtype              pipeline.MetricType
	help               string
	unit               string
	hasNativeHistogram bool
	dpm                dpmRing
	lastOverflowAt     time.Time
	evicted            bool
	lastOverflowReason uint8 // index into overflowReasons

	slot int32 // overflow sketch slot, -1 when untracked; guarded by overflowTable.mu
}

func newMetricEntry(id uint32, name string) *metricEntry {
	return &metricEntry{id: id, name: name, slot: -1}
}

// rankSum is the metric's overflow records over the last
// OverflowRankSweeps sweeps. The caller holds metaMu.
func (m *metricEntry) rankSum() uint64 {
	var sum uint64
	for _, r := range m.rank {
		sum += uint64(r)
	}
	return sum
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
//	purgeMu -> labelListMu -> seriesShard[i].mu -> metaMu -> {seriesEntry.mu | metricEntry.mu | valueShard[0].mu -> ... -> valueShard[15].mu | overflowTable.mu} -> stateMu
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

	shards   [numSeriesShards]seriesShard
	values   *valueTable
	overflow *overflowTable

	// metricCap is the per-metric series cap (#19), 0 when off.
	metricCap int64
	// cappedMetrics maps the name of every metric at metricCap to its
	// *metricEntry, and cappedCount counts them. Both change only under
	// metaMu.Lock() with activeSeriesCount, and let the refusal pre-check
	// find a capped metric without taking metaMu for admitted series.
	cappedMetrics sync.Map
	cappedCount   atomic.Int64
	// overflowLive is 3 * (activeWindow / 4): a metric is overflowing, and
	// cap_overflowing is set, while the last refusal is younger than this.
	overflowLive time.Duration
	// overflowRecords counts refused series records per overflowReasons
	// index. Reset never clears them.
	overflowRecords [len(overflowReasons)]atomic.Uint64

	metaMu        sync.RWMutex
	nextMetricID  uint32
	metricsByName map[string]*metricEntry
	metricsByID   map[uint32]*metricEntry
	nextLabelID   uint32
	labelsByName  map[string]*labelEntry
	labelsByID    map[uint32]*labelEntry
	familyMeta    map[string]*familyMetaEntry
	// sweepSeq picks the rank window Sweep writes; guarded by metaMu.
	sweepSeq uint64
	// overflowScratch is reused by Sweep's overflow ranking; guarded by metaMu.
	overflowScratch []rankedMetric
	// overflowMetricsAtSweep is the count of overflowing metrics at the last
	// Sweep, for self-telemetry; reset stores 0.
	overflowMetricsAtSweep atomic.Int64

	stateMu         sync.Mutex
	hasIngest       bool
	hasStreamIngest bool
	firstIngestAt   time.Time
	lastIngestAt    time.Time
	capReached      bool
	capReason       string
	// lastCapOverflowAt and lastCapOverflowReason record the latest series
	// refused by a workspace limit, for the live cap_overflowing state.
	lastCapOverflowAt     time.Time
	lastCapOverflowReason string

	capturedSeries            atomic.Int64
	seriesSetGen              atomic.Uint64
	totalOOOSamples           atomic.Uint64
	totalDupSamples           atomic.Uint64
	downstreamRejectedBatches atomic.Uint64

	// frozen is set by Freeze and cleared by Purge (#18). It is written under
	// purgeMu.Lock() and read under purgeMu.RLock(); nil while live.
	frozen *frozenView

	labelListMu    sync.Mutex
	labelListGen   uint64
	labelListAt    time.Time
	labelListValid bool
	labelListCache []LabelSummary

	// testHookAfterPreCheck, when set by a test, runs after an unseen series
	// passes the refusal pre-checks and before the locked admission check.
	testHookAfterPreCheck func()
	// testHookAfterSweepScan, when set by a test, runs after Sweep collects
	// expired candidates for a shard and before it acquires shard.mu.Lock to
	// revalidate and delete them.
	testHookAfterSweepScan func()
}

// frozenView is the state a frozen Catalogue reports (#18). It never changes
// after Freeze builds it.
type frozenView struct {
	state FrozenState
	// order lists every metric in source order: those named in
	// state.Metrics, then any others by metric ID. No metric is created or
	// deleted while frozen, so the entries stay current.
	order []*metricEntry
	// byID maps a metric ID to its FrozenMetric; absent for a metric that
	// state.Metrics does not name.
	byID map[uint32]*FrozenMetric
	// totalDPM is the frozen per-metric DPM added in source order.
	totalDPM float64
}

// dpm returns the frozen DPM of metric id, nil when the DPM is unknown.
func (v *frozenView) dpm(id uint32) *float64 {
	if !v.state.DPMKnown {
		return nil
	}
	var d float64
	if fm := v.byID[id]; fm != nil {
		d = fm.EstimatedDPM
	}
	return &d
}

// dpmTerm is one metric's DPM, kept with its ID so totals add in ID order.
type dpmTerm struct {
	id  uint32
	dpm float64
}

// sumDPMTerms adds terms in ascending metric ID order. Floating-point
// addition is not associative, so a fixed order makes the total the same on
// every call and lets a snapshot that keeps the source's metric order
// reproduce it bit for bit (#18).
func sumDPMTerms(terms []dpmTerm) float64 {
	slices.SortFunc(terms, func(a, b dpmTerm) int { return cmp.Compare(a.id, b.id) })
	var total float64
	for _, t := range terms {
		total += t.dpm
	}
	return total
}

// overflowReasons lists every overflow reason; metricEntry.lastOverflowReason
// and Catalogue.overflowRecords index into it.
var overflowReasons = [...]string{
	capReasonSeriesLimit,
	capReasonMetricSeriesLimit,
	capReasonLabelPairLimit,
	capReasonLabelNameLimit,
	capReasonStringMemory,
	capReasonMetricLimit,
}

func overflowReasonIndex(reason string) uint8 {
	for i, r := range overflowReasons {
		if r == reason {
			return uint8(i) //nolint:gosec // len(overflowReasons) is 6
		}
	}
	panic("catalogue: unknown overflow reason " + reason)
}

// overflowSlot is one per-metric overflow sketch slot (#19).
type overflowSlot struct {
	metricID     uint32   // owner; 0 when free (metric IDs start at 1)
	hashed       bool     // the ring received a hash since assignment
	ring         *hllRing // allocated on first use and kept
	assignedAt   time.Time
	partialUntil time.Time // before it, the estimate is a lower bound
}

// overflowTable holds the workspace overflow ring and the per-metric sketch
// slots. mu sits below metaMu in the lock hierarchy and serialises every
// access to the rings, which have no lock of their own, so an overflow event
// waits on one lock. A slot changes owner only in add (a free slot, first-come, with
// metaMu held for reading) and in Sweep (with metaMu held for writing).
type overflowTable struct {
	mu           sync.Mutex
	activeWindow time.Duration
	workspace    *hllRing
	inUse        int
	slots        [config.OverflowSketchSlots]overflowSlot
}

func newOverflowTable(activeWindow time.Duration) *overflowTable {
	return &overflowTable{activeWindow: activeWindow, workspace: newHLLRing(activeWindow)}
}

// add records one refused series in the workspace ring and, when m is not
// nil, in m's slot, taking a free slot first-come when m holds none.
// priorOverflow says m already overflowed within the active window, so a slot
// taken now starts with a partial estimate. The caller holds metaMu when m is
// not nil, so m cannot be deleted meanwhile.
func (t *overflowTable) add(m *metricEntry, hash uint64, now time.Time, priorOverflow bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.workspace.add(hash, now)
	if m == nil {
		return
	}
	idx := int(m.slot)
	if idx < 0 || t.slots[idx].metricID != m.id {
		if t.inUse == len(t.slots) {
			return
		}
		idx = slices.IndexFunc(t.slots[:], func(s overflowSlot) bool { return s.metricID == 0 })
		t.assignLocked(idx, m, now, priorOverflow)
	}
	s := &t.slots[idx]
	s.ring.add(hash, now)
	s.hashed = true
}

func (t *overflowTable) assignLocked(idx int, m *metricEntry, now time.Time, partial bool) {
	s := &t.slots[idx]
	if s.ring == nil {
		s.ring = newHLLRing(t.activeWindow)
	} else {
		s.ring.clear()
	}
	s.metricID = m.id
	s.hashed = false
	s.assignedAt = now
	s.partialUntil = time.Time{}
	if partial {
		s.partialUntil = now.Add(t.activeWindow)
	}
	m.slot = int32(idx) //nolint:gosec // idx < OverflowSketchSlots
	t.inUse++
}

// releaseLocked frees slot idx; m is its owner, or nil when deleted.
func (t *overflowTable) releaseLocked(idx int, m *metricEntry) {
	s := &t.slots[idx]
	s.metricID = 0
	s.hashed = false
	s.assignedAt = time.Time{}
	s.partialUntil = time.Time{}
	if m != nil && int(m.slot) == idx {
		m.slot = -1
	}
	t.inUse--
}

// estimateFor returns m's estimate of refused series within the active
// window: tracked reports whether m holds a slot, est is nil when it holds
// none or its slot has not received a hash since assignment, and partial
// marks a lower bound. It holds mu for one ring merge at most.
func (t *overflowTable) estimateFor(m *metricEntry, now time.Time) (est *int64, partial, tracked bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	idx := int(m.slot)
	if idx < 0 || t.slots[idx].metricID != m.id {
		return nil, false, false
	}
	s := &t.slots[idx]
	if !s.hashed {
		return nil, true, true
	}
	v := s.ring.estimate(now)
	return &v, now.Before(s.partialUntil), true
}

// workspaceEstimate estimates the distinct refused series of the workspace
// within the active window.
func (t *overflowTable) workspaceEstimate(now time.Time) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.workspace.estimate(now)
}

// rotate clears expired buckets of the workspace ring and every slot ring.
func (t *overflowTable) rotate(now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.workspace.rotate(now)
	for i := range t.slots {
		if t.slots[i].metricID != 0 {
			t.slots[i].ring.rotate(now)
		}
	}
}

// reset frees every slot and zeroes every ring, keeping the allocations.
func (t *overflowTable) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.workspace.clear()
	for i := range t.slots {
		s := &t.slots[i]
		if s.ring != nil {
			s.ring.clear()
		}
		s.metricID = 0
		s.hashed = false
		s.assignedAt = time.Time{}
		s.partialUntil = time.Time{}
	}
	t.inUse = 0
}

// overflowSlotOwners returns the metric ID of each sketch slot in slot order,
// 0 for a free slot.
func (c *Catalogue) overflowSlotOwners() []uint32 {
	t := c.overflow
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]uint32, len(t.slots))
	for i := range t.slots {
		out[i] = t.slots[i].metricID
	}
	return out
}

// OverflowRecordsByReason returns, for every overflow reason, how many
// series records were refused since the Catalogue was created. Reset does not
// clear them, so they suit monotonic counters.
func (c *Catalogue) OverflowRecordsByReason() map[string]uint64 {
	out := make(map[string]uint64, len(overflowReasons))
	for i, reason := range overflowReasons {
		out[reason] = c.overflowRecords[i].Load()
	}
	return out
}

// OverflowMetricsAtSweep returns how many metrics were overflowing at the
// last Sweep, 0 after a reset until the next Sweep.
func (c *Catalogue) OverflowMetricsAtSweep() int {
	return int(c.overflowMetricsAtSweep.Load())
}

// OverflowSketchesInUse returns how many overflow sketch slots are in use.
func (c *Catalogue) OverflowSketchesInUse() int {
	t := c.overflow
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.inUse
}

// isOverflowing reports whether a series refused at last is recent enough
// that its bucket is still in every overflow ring: within 3 * (activeWindow /
// 4), the window of the overflowing flags.
func (c *Catalogue) isOverflowing(last, now time.Time) bool {
	return !last.IsZero() && now.Sub(last) < c.overflowLive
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

	span := activeWindow / hllRingBuckets
	if span <= 0 {
		span = time.Nanosecond
	}
	var metricCap int64
	if pct := opts.MaxSeriesPerMetricPercent; pct > 0 && pct < 100 {
		metricCap = max(1, int64(budget.cfg.MaxSeriesGlobal)*int64(pct)/100)
	}

	seed := maphash.MakeSeed()
	c := &Catalogue{
		activeWindow:  activeWindow,
		budget:        budget,
		seed:          seed,
		values:        newValueTable(seed, &budget.strings),
		overflow:      newOverflowTable(activeWindow),
		metricCap:     metricCap,
		overflowLive:  3 * span,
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
// LastIsStale) is recorded while the catalogue is not at cap_reached and its
// metric is under its per-metric cap.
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
	if c.frozen != nil {
		return pipeline.RecordResult{}, nil, ErrFrozen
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
		admittedSeries  int
		firstMetrics    [8]string
		nFirstMetrics   int
		extraMetrics    map[string]struct{}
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
		if seriesAdmitted {
			admittedSeries++
			if extraMetrics != nil {
				extraMetrics[metricName] = struct{}{}
			} else if !slices.Contains(firstMetrics[:nFirstMetrics], metricName) {
				if nFirstMetrics < len(firstMetrics) {
					firstMetrics[nFirstMetrics] = metricName
					nFirstMetrics++
				} else {
					extraMetrics = make(map[string]struct{}, 16)
					for _, name := range firstMetrics[:nFirstMetrics] {
						extraMetrics[name] = struct{}{}
					}
					extraMetrics[metricName] = struct{}{}
				}
			}
		}
	}

	if len(batch.Series) > 0 {
		res.HasAdmissions = true
		res.SeriesAdmitted = admittedSeries
		if extraMetrics != nil {
			res.MetricsUpdated = len(extraMetrics)
		} else {
			res.MetricsUpdated = nFirstMetrics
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

// noteRefusal counts one refused series record and, for a workspace limit
// (every reason but metric_series_limit), sets the sticky cap_reached and the
// live cap_overflowing state.
func (c *Catalogue) noteRefusal(reason string, now time.Time) {
	c.overflowRecords[overflowReasonIndex(reason)].Add(1)
	if reason == capReasonMetricSeriesLimit {
		return
	}
	c.stateMu.Lock()
	c.capReached = true
	c.capReason = reason
	if now.After(c.lastCapOverflowAt) {
		c.lastCapOverflowAt = now
	}
	c.lastCapOverflowReason = reason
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

	// Refusal pre-checks (#19). They only refuse, never admit, and take no
	// metaMu write lock, so a flood of refused series costs what the
	// cap-reached path always did.
	if c.budget.series.used.Load() >= c.budget.series.limit {
		shard.mu.Unlock()
		c.handleOverflow(hash, metricName, rec, now, capReasonSeriesLimit, true, commitAnomalies)
		return true, true, false
	}
	if c.metricCap > 0 && c.cappedCount.Load() > 0 {
		if _, capped := c.cappedMetrics.Load(metricName); capped {
			// The metaMu read lock is the one the overflow path takes anyway;
			// an admitted series of an uncapped metric never takes it here.
			c.metaMu.RLock()
			if m := c.metricsByName[metricName]; m != nil && m.activeSeriesCount.Load() >= c.metricCap {
				shard.mu.Unlock()
				c.recordMetricOverflowLocked(m, hash, rec, now, capReasonMetricSeriesLimit, commitAnomalies)
				c.metaMu.RUnlock()
				if rec.Metadata != nil {
					c.maybeApplySeriesMetadata(m, rec.Metadata)
				}
				return true, true, false
			}
			c.metaMu.RUnlock()
		}
	}
	if hook := c.testHookAfterPreCheck; hook != nil {
		hook()
	}

	// The exact check and every quota, under metaMu.Lock(), before mutating
	// valueTable.
	metric, labelIDs, createdMetric, capReason := c.acquireStructuralForSeries(metricName, labels, rec.Metadata, now)
	if capReason != "" {
		shard.mu.Unlock()
		c.handleOverflow(hash, metricName, rec, now, capReason, capReason == capReasonSeriesLimit, commitAnomalies)
		return true, true, false
	}
	pairCount := int64(len(labels))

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

	// A metric at its cap refuses the series (#19), so history never holds
	// a series of a capped metric that the catalogue refused.
	atCap := func(m *metricEntry) bool {
		if c.metricCap == 0 || m.activeSeriesCount.Load() < c.metricCap {
			return false
		}
		c.recordMetricOverflowLocked(m, hash, rec, now, capReasonMetricSeriesLimit, commitAnomalies)
		return true
	}

	c.metaMu.RLock()
	if m := c.metricsByName[metricName]; m != nil {
		capped := atCap(m)
		if !capped {
			applyObs(m)
		}
		c.metaMu.RUnlock()
		if capped && rec.Metadata != nil {
			c.maybeApplySeriesMetadata(m, rec.Metadata)
		}
		return capped, true
	}
	c.metaMu.RUnlock()

	c.metaMu.Lock()
	if existing := c.metricsByName[metricName]; existing != nil {
		capped := atCap(existing)
		if !capped {
			applyObs(existing)
		}
		c.metaMu.Unlock()
		if capped && rec.Metadata != nil {
			c.maybeApplySeriesMetadata(existing, rec.Metadata)
		}
		return capped, true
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

	m := newMetricEntry(c.nextMetricID, metricName)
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

// handleOverflow routes one refused series: it counts the refusal, feeds the
// workspace overflow ring, and records it on the series' metric (registering
// an unseen metric for series_limit, up to the metric and string caps).
func (c *Catalogue) handleOverflow(
	hash uint64,
	metricName string,
	rec *pipeline.SeriesRecord,
	now time.Time,
	reason string,
	registerUnseenMetric bool,
	countOverflowSamples bool,
) {
	// Fast lookup under metaMu.RLock so Sweep cannot evict m between lookup
	// and recording the overflow.
	c.metaMu.RLock()
	if m := c.metricsByName[metricName]; m != nil {
		c.recordMetricOverflowLocked(m, hash, rec, now, reason, countOverflowSamples)
		c.metaMu.RUnlock()
		if rec.Metadata != nil {
			c.maybeApplySeriesMetadata(m, rec.Metadata)
		}
		return
	}
	c.metaMu.RUnlock()

	if !registerUnseenMetric {
		c.noteRefusal(reason, now)
		c.overflow.add(nil, hash, now, false)
		return
	}

	// Register unseen metric during series_limit overflow up to metric and
	// string-byte caps, recording the overflow before releasing metaMu.Lock.
	c.metaMu.Lock()
	if existing := c.metricsByName[metricName]; existing != nil {
		c.recordMetricOverflowLocked(existing, hash, rec, now, reason, countOverflowSamples)
		c.metaMu.Unlock()
		if rec.Metadata != nil {
			c.maybeApplySeriesMetadata(existing, rec.Metadata)
		}
		return
	}

	if !c.budget.metrics.tryAcquire(1) {
		c.metaMu.Unlock()
		c.noteRefusal(reason, now)
		c.overflow.add(nil, hash, now, false)
		return
	}
	if !c.budget.strings.tryAcquire(int64(len(metricName))) {
		c.budget.metrics.release(1)
		c.metaMu.Unlock()
		c.noteRefusal(reason, now)
		c.overflow.add(nil, hash, now, false)
		return
	}

	m := newMetricEntry(c.nextMetricID, metricName)
	c.nextMetricID++
	c.metricsByName[metricName] = m
	c.metricsByID[m.id] = m

	if fm := c.lookupFamilyMetaLocked(metricName); fm != nil {
		c.applyMetadataStringsToMetric(m, fm.mtype, fm.help, fm.unit)
	}
	c.recordMetricOverflowLocked(m, hash, rec, now, reason, countOverflowSamples)
	c.metaMu.Unlock()

	if rec.Metadata != nil {
		c.maybeApplySeriesMetadata(m, rec.Metadata)
	}
}

// recordMetricOverflowLocked records one series of m refused for reason: the
// refusal counters and cap state, m's overflow time, reason, samples and
// records, and the hash in the workspace ring and m's sketch slot. The caller
// holds metaMu (read or write).
func (c *Catalogue) recordMetricOverflowLocked(
	m *metricEntry,
	hash uint64,
	rec *pipeline.SeriesRecord,
	now time.Time,
	reason string,
	countOverflowSamples bool,
) {
	c.noteRefusal(reason, now)

	overflowDelta := uint64(rec.SampleCount) + uint64(rec.HistogramCount)
	if overflowDelta == 0 && rec.ExemplarCount > 0 {
		overflowDelta = 1
	}

	m.mu.Lock()
	priorOverflow := !m.lastOverflowAt.IsZero() && now.Sub(m.lastOverflowAt) < c.activeWindow
	if now.After(m.lastOverflowAt) {
		m.lastOverflowAt = now
	}
	m.lastOverflowReason = overflowReasonIndex(reason)
	if rec.HistogramCount > 0 {
		m.hasNativeHistogram = true
	}
	m.mu.Unlock()
	if countOverflowSamples && overflowDelta > 0 {
		m.overflowSamples.Add(overflowDelta)
	}
	m.overflowRecords.Add(1)
	c.overflow.add(m, hash, now, priorOverflow)
}

func (c *Catalogue) acquireStructuralForSeries(
	metricName string,
	labels []pipeline.LabelPair,
	meta *pipeline.MetricMetadata,
	_ time.Time,
) (metric *metricEntry, labelIDs []uint32, createdMetric bool, capReason string) {
	// Allocate before taking metaMu.Lock(), which every unseen series
	// serialises on.
	resolvedLabelPtrs := make([]*labelEntry, len(labels))
	ids := make([]uint32, len(labels))

	c.metaMu.Lock()
	defer c.metaMu.Unlock()

	existingMetric := c.metricsByName[metricName]
	// The metric cap is checked before any quota is taken, so a series it
	// refuses never holds series or label-pair quota, even briefly (#19).
	// activeSeriesCount changes only under metaMu.Lock(), so check and
	// increment below are one step and the cap is exact.
	if c.metricCap > 0 && existingMetric != nil && existingMetric.activeSeriesCount.Load() >= c.metricCap {
		return nil, nil, false, capReasonMetricSeriesLimit
	}
	if !c.budget.series.tryAcquire(1) {
		return nil, nil, false, capReasonSeriesLimit
	}
	pairCount := int64(len(labels))
	if !c.budget.labelPairs.tryAcquire(pairCount) {
		c.budget.series.release(1)
		return nil, nil, false, capReasonLabelPairLimit
	}
	releaseSeries := func() {
		c.budget.labelPairs.release(pairCount)
		c.budget.series.release(1)
	}

	var unseenMetricBytes int64
	if existingMetric == nil {
		if !c.budget.metrics.tryAcquire(1) {
			releaseSeries()
			return nil, nil, false, capReasonMetricLimit
		}
		unseenMetricBytes = int64(len(metricName))
	}

	var (
		unseenLabels     int64
		unseenLabelBytes int64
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
		releaseSeries()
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
		releaseSeries()
		return nil, nil, false, capReasonStringMemory
	}

	if existingMetric == nil {
		existingMetric = newMetricEntry(c.nextMetricID, metricName)
		c.nextMetricID++
		c.metricsByName[metricName] = existingMetric
		c.metricsByID[existingMetric.id] = existingMetric
		createdMetric = true

		if fm := c.lookupFamilyMetaLocked(metricName); fm != nil {
			c.applyMetadataStringsToMetric(existingMetric, fm.mtype, fm.help, fm.unit)
		}
	}
	c.noteActiveSeriesLocked(existingMetric, existingMetric.activeSeriesCount.Add(1))

	labelIDs = ids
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
	c.noteActiveSeriesLocked(metric, remaining)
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
	remaining := entry.metric.activeSeriesCount.Add(-1)
	c.noteActiveSeriesLocked(entry.metric, remaining)
	if remaining == 0 {
		c.deleteMetricIfDrainedLocked(entry.metric, now)
	}
	c.metaMu.Unlock()
}

// noteActiveSeriesLocked keeps cappedMetrics in step after m's
// activeSeriesCount moved by one to count. The caller holds metaMu.Lock().
func (c *Catalogue) noteActiveSeriesLocked(m *metricEntry, count int64) {
	switch {
	case c.metricCap == 0:
	case count == c.metricCap:
		if _, loaded := c.cappedMetrics.LoadOrStore(m.name, m); !loaded {
			c.cappedCount.Add(1)
		}
	case count == c.metricCap-1:
		if _, loaded := c.cappedMetrics.LoadAndDelete(m.name); loaded {
			c.cappedCount.Add(-1)
		}
	}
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

// CapturedSeries returns the number of captured series without the per-metric
// pass IngestDPM and Summary make. The snapshot loader reads it after each
// admission batch to catch a repeated series (#18).
func (c *Catalogue) CapturedSeries() int64 {
	return c.capturedSeries.Load()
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
// all live metrics, added in metric ID order. estimatedDPM is nil when no
// ingest has occurred or when only a single exposition scrape has arrived
// (firstIngestAt == lastIngestAt). A frozen Catalogue returns its frozen total
// whatever now is.
func (c *Catalogue) IngestDPM(now time.Time) (int64, *float64) {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return 0, nil
	}

	captured := c.capturedSeries.Load()
	if v := c.frozen; v != nil {
		if !v.state.DPMKnown {
			return captured, nil
		}
		total := v.totalDPM
		return captured, &total
	}
	elapsedMin, ok := c.dpmWindow(now)
	if !ok {
		return captured, nil
	}

	c.metaMu.RLock()
	terms := make([]dpmTerm, 0, len(c.metricsByID))
	for _, m := range c.metricsByID {
		m.mu.Lock()
		ringSum := m.dpm.sum(now)
		m.mu.Unlock()
		terms = append(terms, dpmTerm{id: m.id, dpm: float64(ringSum) / elapsedMin})
	}
	c.metaMu.RUnlock()

	total := sumDPMTerms(terms)
	return captured, &total
}

const (
	maxFlatVisitLabelID    = 65536
	maxPooledVisitBatchCap = 65536
	maxPooledVisitPairsCap = 512_000
	// maxPooledVisitEntriesCap keeps a 1M-series shard snapshot (about
	// 62,500 entry pointers) poolable.
	maxPooledVisitEntriesCap = 1 << 17

	// visitChunkSeries is how many series a visit copies per lock hold. Each
	// shard is snapshotted as entry pointers and copied a chunk at a time, so
	// a visit's label-pair scratch stays near visitChunkSeries times the label
	// count however large a shard grows.
	visitChunkSeries = 1024
)

type seriesVisitItem struct {
	metricID   uint32
	metricName string
	start      int
	length     int
}

type visitSeriesScratch struct {
	entries  []*seriesEntry // one shard's entry pointers, in entry order
	live     []*seriesEntry // the chunk's entries still in the shard
	touch    uint32         // sink for copyChunk's prefetch loads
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
	clear(s.entries[:cap(s.entries)])
	clear(s.live[:cap(s.live)])
	clear(s.batch[:cap(s.batch)])
	clear(s.pairsBuf[:cap(s.pairsBuf)])
	if cap(s.batch) <= maxPooledVisitBatchCap && cap(s.pairsBuf) <= maxPooledVisitPairsCap && cap(s.entries) <= maxPooledVisitEntriesCap {
		s.entries = s.entries[:0]
		s.live = s.live[:0]
		s.batch = s.batch[:0]
		s.pairsBuf = s.pairsBuf[:0]
		s.idsBuf = s.idsBuf[:0]
		visitScratchPool.Put(s)
	}
}

// snapshotShard copies the entry pointers of shard i, in entry order, into
// s.entries under purgeMu and the shard read lock, and syncs names for their
// label IDs. A nonzero onlyMetricID selects a single metric. It reports false
// when the catalogue is closed.
func (c *Catalogue) snapshotShard(i int, s *visitSeriesScratch, names *visitLabelNames, onlyMetricID uint32) bool {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return false
	}

	shard := &c.shards[i]
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	s.entries = s.entries[:0]
	if onlyMetricID == 0 {
		s.entries = append(s.entries, shard.entries...)
	} else {
		for _, entry := range shard.entries {
			if entry.metric.id == onlyMetricID {
				s.entries = append(s.entries, entry)
			}
		}
	}
	if len(s.entries) > 0 {
		// Lock order: seriesShard -> metaMu, as in recordSeries.
		c.metaMu.RLock()
		names.syncLocked(c)
		c.metaMu.RUnlock()
	}
	return true
}

// copyChunk copies the series of entries (a chunk of shard i's snapshot) that
// are still in shard i into s: metric IDs, immutable metric names, sorted
// label pairs including __name__, and label IDs. When skipFlat or skipSparse is
// non-empty, entries whose metric ID is marked skipped are omitted before
// copying label pairs out of the value table. It holds purgeMu, the shard
// read lock, and every valueTable read lock only for this chunk, so ingest
// waits for one chunk rather than a whole shard. An entry removed since the
// snapshot is skipped: its value IDs may already be released and reused, and
// a live entry's are not, because the shard read lock keeps it in the shard.
// It reports false when the catalogue is closed.
func (c *Catalogue) copyChunk(
	i int,
	entries []*seriesEntry,
	s *visitSeriesScratch,
	names *visitLabelNames,
	skipFlat []bool,
	skipSparse map[uint32]struct{},
) bool {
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
	if len(entries) == 0 {
		s.batch = batch
		return true
	}

	// Keep the entries still in the shard (and not skipped by metric ID),
	// loading each entry and the start of its label array in a short loop of
	// independent loads first: the entries are scattered over the heap, and
	// this lets their cache misses overlap instead of stalling the copy below
	// one series at a time.
	inShard := shard.entries
	live := s.live[:0]
	var touch uint32
	if len(skipFlat) == 0 && len(skipSparse) == 0 {
		for _, entry := range entries {
			if idx := entry.shardIdx; idx < 0 || idx >= len(inShard) || inShard[idx] != entry {
				continue
			}
			live = append(live, entry)
			if n := len(entry.labels); n > 0 {
				touch += entry.labels[0].valueID + entry.labels[n-1].valueID
			}
		}
	} else {
		skipFlatLen := uint32(len(skipFlat)) //nolint:gosec // bounded by maxFlatMetricPlanID
		for _, entry := range entries {
			if idx := entry.shardIdx; idx < 0 || idx >= len(inShard) || inShard[idx] != entry {
				continue
			}
			id := entry.metric.id
			if id < skipFlatLen {
				if skipFlat[id] {
					continue
				}
			} else if skipSparse != nil {
				if _, skipped := skipSparse[id]; skipped {
					continue
				}
			}
			live = append(live, entry)
			if n := len(entry.labels); n > 0 {
				touch += entry.labels[0].valueID + entry.labels[n-1].valueID
			}
		}
	}
	s.live = live
	s.touch = touch

	if len(live) == 0 {
		s.batch = batch
		return true
	}

	if cap(batch) < len(live) {
		batch = make([]seriesVisitItem, 0, len(live))
	}
	if cap(pairsBuf) == 0 {
		initPairsCap := len(live) * max(len(live[0].labels), 8)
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
	for _, entry := range live {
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

	s.batch = batch
	s.pairsBuf = pairsBuf
	s.idsBuf = idsBuf
	return true
}

// visitShard visits shard i: it snapshots the shard's entry pointers, then
// copies and emits them visitChunkSeries at a time, with every lock released
// before fn runs. It reports false when the catalogue is closed or fn stopped
// the iteration.
func (c *Catalogue) visitShard(
	i int,
	s *visitSeriesScratch,
	names *visitLabelNames,
	onlyMetricID uint32,
	skipFlat []bool,
	skipSparse map[uint32]struct{},
	fn func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool,
) bool {
	if !c.snapshotShard(i, s, names, onlyMetricID) {
		return false
	}
	snap := s.entries
	defer clear(snap)
	for start := 0; start < len(snap); start += visitChunkSeries {
		end := min(start+visitChunkSeries, len(snap))
		if !c.copyChunk(i, snap[start:end], s, names, skipFlat, skipSparse) {
			return false
		}
		if len(s.batch) == 0 {
			continue
		}
		if !emitShard(s, fn) {
			return false
		}
	}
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
// Each shard is snapshotted as entry pointers and copied in chunks of
// visitChunkSeries series, each chunk under its own lock hold, so ingest never
// waits for a whole shard copy and the copy buffers stay chunk-sized. A visit
// is weakly consistent, as it already was across shards: every series present
// for the whole visit is visited exactly once, a series removed from its shard
// before its chunk is copied is skipped, and a series admitted to a shard after
// that shard's snapshot is not visited.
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
		if !c.visitShard(i, scratch, &names, 0, nil, nil, fn) {
			return
		}
	}
}

// VisitMetricSeries visits only captured series of metricID, without copying
// labels from other metrics. Like VisitSeries, it calls fn with no locks held.
// The labels and labelIDs slices are valid only until fn returns.
func (c *Catalogue) VisitMetricSeries(metricID uint32, fn func(labels []pipeline.LabelPair, labelIDs []uint32) bool) {
	if metricID == 0 || fn == nil {
		return
	}
	scratch := getVisitScratch()
	defer putVisitScratch(scratch)
	var names visitLabelNames
	for i := range c.shards {
		if !c.visitShard(i, scratch, &names, metricID, nil, nil, func(_ uint32, _ string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
			return fn(labels, labelIDs)
		}) {
			return
		}
	}
}

// VisitShards visits whole shards for one worker goroutine: it calls next
// for a shard index until next reports false, and visits each shard exactly
// as VisitSeries does for that shard (snapshotted, then copied a chunk at a
// time under read locks that are all released before fn runs, series in shard
// entry order), passing the shard index to fn. One set of copy buffers is
// reused across the shards of one call. Different goroutines
// may call VisitShards at once for different shards. Indexes outside 0 to
// NumShards()-1 visit nothing. Iteration stops early if fn returns false.
func (c *Catalogue) VisitShards(next func() (int, bool), fn func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool) {
	c.VisitShardsFiltered(next, nil, nil, fn)
}

// VisitShardsFiltered is VisitShards with a read-only metric-ID exclusion set:
// any series whose metric ID is marked true in skipFlat (for IDs below
// len(skipFlat)) or present in skipSparse is omitted before its labels are
// copied from the value table. Callers must not mutate skipFlat or skipSparse
// while any VisitShardsFiltered call using them is running.
func (c *Catalogue) VisitShardsFiltered(
	next func() (int, bool),
	skipFlat []bool,
	skipSparse map[uint32]struct{},
	fn func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool,
) {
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
		if !c.visitShard(shard, scratch, &names, 0, skipFlat, skipSparse, func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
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
// Iteration stops early if fn returns false. A frozen Catalogue visits in the
// source order Freeze recorded, with the frozen DPM.
func (c *Catalogue) VisitMetrics(now time.Time, fn func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool) {
	if fn == nil {
		return
	}

	c.purgeMu.RLock()
	if c.closed {
		c.purgeMu.RUnlock()
		return
	}
	if v := c.frozen; v != nil {
		items := make([]metricVisitItem, 0, len(v.order))
		for _, m := range v.order {
			m.mu.Lock()
			mtype := m.mtype
			m.mu.Unlock()
			items = append(items, metricVisitItem{
				id:           m.id,
				name:         m.name,
				mtype:        mtype,
				activeSeries: m.activeSeriesCount.Load(),
				estimatedDPM: v.dpm(m.id),
			})
		}
		c.purgeMu.RUnlock()
		for _, it := range items {
			if !fn(it.id, it.name, it.mtype, it.activeSeries, it.estimatedDPM) {
				return
			}
		}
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
// EstimatedDPM is added in metric ID order, as IngestDPM adds it.
func (c *Catalogue) Summary(now time.Time) SummarySnapshot {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return SummarySnapshot{ActiveWindow: c.activeWindow}
	}
	if v := c.frozen; v != nil {
		return c.frozenSummary(v)
	}

	c.stateMu.Lock()
	capReached := c.capReached
	capReason := c.capReason
	lastCapOverflowAt := c.lastCapOverflowAt
	lastCapOverflowReason := c.lastCapOverflowReason
	c.stateMu.Unlock()

	elapsedMin, dpmOK := c.dpmWindow(now)

	var (
		metricCount int
		dpmTerms    []dpmTerm
		overflowing []overflowEntry
	)
	c.metaMu.RLock()
	metricCount = len(c.metricsByID)
	if dpmOK {
		dpmTerms = make([]dpmTerm, 0, metricCount)
	}
	for _, m := range c.metricsByID {
		m.mu.Lock()
		var ringSum uint64
		if dpmOK {
			ringSum = m.dpm.sum(now)
		}
		lastOverflow := m.lastOverflowAt
		reason := m.lastOverflowReason
		m.mu.Unlock()
		if dpmOK {
			dpmTerms = append(dpmTerms, dpmTerm{id: m.id, dpm: float64(ringSum) / elapsedMin})
		}
		if c.isOverflowing(lastOverflow, now) {
			overflowing = append(overflowing, overflowEntry{m: m, reason: reason})
		}
	}
	for i := range overflowing {
		e := &overflowing[i]
		e.est, e.partial, e.tracked = c.overflow.estimateFor(e.m, now)
		e.rank = e.m.rankSum()
		e.captured = e.m.activeSeriesCount.Load()
	}
	c.metaMu.RUnlock()

	var dpmPtr *float64
	if dpmOK {
		totalDPM := sumDPMTerms(dpmTerms)
		dpmPtr = &totalDPM
	}

	ov := OverflowSnapshot{
		MetricsOverflowing: len(overflowing),
		CapOverflowing:     c.isOverflowing(lastCapOverflowAt, now),
		CapOverflowReason:  lastCapOverflowReason,
		MaxSeriesPerMetric: c.maxSeriesPerMetric(),
	}
	for _, e := range overflowing {
		if e.tracked {
			ov.MetricsEstimated++
		}
	}
	// Metrics with an estimate first, by estimate; then the rest by rank.
	slices.SortFunc(overflowing, func(a, b overflowEntry) int {
		if (a.est != nil) != (b.est != nil) {
			if a.est != nil {
				return -1
			}
			return 1
		}
		if a.est != nil && *a.est != *b.est {
			return cmp.Compare(*b.est, *a.est)
		}
		if a.est == nil && a.rank != b.rank {
			return cmp.Compare(b.rank, a.rank)
		}
		return cmp.Compare(a.m.id, b.m.id)
	})
	ov.Top = make([]OverflowMetricSnapshot, 0, min(len(overflowing), config.OverflowTopMetrics))
	for _, e := range overflowing[:min(len(overflowing), config.OverflowTopMetrics)] {
		ov.Top = append(ov.Top, OverflowMetricSnapshot{
			MetricID:        e.m.id,
			Name:            e.m.name,
			CapturedSeries:  e.captured,
			EstimatedSeries: e.est,
			EstimatePartial: e.partial,
			Reason:          overflowReasons[e.reason],
		})
	}

	return SummarySnapshot{
		ActiveWindow:              c.activeWindow,
		CapReached:                capReached,
		CapReason:                 capReason,
		CapturedSeries:            c.capturedSeries.Load(),
		OverflowEstimatedSeries:   c.overflow.workspaceEstimate(now),
		MetricCount:               metricCount,
		EstimatedDPM:              dpmPtr,
		OutOfOrderSamples:         c.totalOOOSamples.Load(),
		DuplicateTimestampSamples: c.totalDupSamples.Load(),
		DownstreamRejectedBatches: c.downstreamRejectedBatches.Load(),
		Overflow:                  ov,
	}
}

// maxSeriesPerMetric is the effective per-metric cap: the series cap when
// the per-metric cap is off.
func (c *Catalogue) maxSeriesPerMetric() int64 {
	if c.metricCap == 0 {
		return c.budget.series.limit
	}
	return c.metricCap
}

// frozenSummary is Summary on a frozen Catalogue: the frozen active window,
// cap state, overflow estimate, anomaly totals, and DPM, with the live series
// and metric counts. The #19 overflow flags and sketches are live,
// time-windowed state that a frozen catalogue does not have, so Overflow
// reports none. The caller holds purgeMu for reading.
func (c *Catalogue) frozenSummary(v *frozenView) SummarySnapshot {
	activeWindow := v.state.ActiveWindow
	if activeWindow <= 0 {
		activeWindow = c.activeWindow
	}
	var dpmPtr *float64
	if v.state.DPMKnown {
		total := v.totalDPM
		dpmPtr = &total
	}
	c.metaMu.RLock()
	metricCount := len(c.metricsByID)
	c.metaMu.RUnlock()
	return SummarySnapshot{
		ActiveWindow:              activeWindow,
		CapReached:                v.state.CapReached,
		CapReason:                 v.state.CapReason,
		CapturedSeries:            c.capturedSeries.Load(),
		OverflowEstimatedSeries:   v.state.OverflowEstimatedSeries,
		MetricCount:               metricCount,
		EstimatedDPM:              dpmPtr,
		OutOfOrderSamples:         v.state.OutOfOrderSamples,
		DuplicateTimestampSamples: v.state.DuplicateTimestampSamples,
		DownstreamRejectedBatches: c.downstreamRejectedBatches.Load(),
		Overflow: OverflowSnapshot{
			MaxSeriesPerMetric: c.maxSeriesPerMetric(),
			Top:                []OverflowMetricSnapshot{},
		},
	}
}

// overflowEntry is one overflowing metric while Summary builds its overflow
// list.
type overflowEntry struct {
	m        *metricEntry
	reason   uint8
	est      *int64
	partial  bool
	tracked  bool
	rank     uint64
	captured int64
}

// snapshotMetricEntry snapshots m. The caller holds purgeMu and metaMu for
// reading. On a frozen Catalogue the DPM, native histogram flag, and anomaly
// counters are the frozen ones and no live overflow is reported, so Metrics
// and MetricDetail agree.
func (c *Catalogue) snapshotMetricEntry(m *metricEntry, now time.Time, elapsedMin float64, dpmOK bool) MetricSnapshot {
	if v := c.frozen; v != nil {
		return c.frozenMetricSnapshot(v, m)
	}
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
	lastOverflow := m.lastOverflowAt
	reason := m.lastOverflowReason
	m.mu.Unlock()

	var (
		est     *int64
		partial bool
		reasonS string
	)
	overflowing := c.isOverflowing(lastOverflow, now)
	if overflowing {
		reasonS = overflowReasons[reason]
	}
	if !lastOverflow.IsZero() {
		est, partial, _ = c.overflow.estimateFor(m, now)
	}

	return MetricSnapshot{
		Overflowing:               overflowing,
		OverflowEstimatedSeries:   est,
		OverflowEstimatePartial:   partial,
		OverflowReason:            reasonS,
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

// frozenMetricSnapshot snapshots m on a frozen Catalogue. Type, help, unit,
// and active series are m's own; the rest come from its FrozenMetric (zero
// when Freeze was not given one). The caller holds purgeMu and metaMu for
// reading.
func (c *Catalogue) frozenMetricSnapshot(v *frozenView, m *metricEntry) MetricSnapshot {
	m.mu.Lock()
	snap := MetricSnapshot{
		MetricID:     m.id,
		Name:         m.name,
		Type:         m.mtype,
		Help:         m.help,
		Unit:         m.unit,
		ActiveSeries: m.activeSeriesCount.Load(),
		EstimatedDPM: v.dpm(m.id),
	}
	m.mu.Unlock()
	if fm := v.byID[m.id]; fm != nil {
		snap.HasNativeHistogram = fm.HasNativeHistogram
		snap.OutOfOrderSamples = fm.OutOfOrderSamples
		snap.DuplicateTimestampSamples = fm.DuplicateTimestampSamples
		snap.OverflowSamples = fm.OverflowSamples
	}
	return snap
}

// Metrics returns point-in-time snapshots of all live metrics sorted by
// MetricID ascending, or in the source order Freeze recorded on a frozen
// Catalogue.
func (c *Catalogue) Metrics(now time.Time) []MetricSnapshot {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return nil
	}
	if v := c.frozen; v != nil {
		c.metaMu.RLock()
		out := make([]MetricSnapshot, 0, len(v.order))
		for _, m := range v.order {
			out = append(out, c.frozenMetricSnapshot(v, m))
		}
		c.metaMu.RUnlock()
		return out
	}

	elapsedMin, dpmOK := c.dpmWindow(now)

	c.metaMu.RLock()
	out := make([]MetricSnapshot, 0, len(c.metricsByID))
	for _, m := range c.metricsByID {
		out = append(out, c.snapshotMetricEntry(m, now, elapsedMin, dpmOK))
	}
	c.metaMu.RUnlock()

	slices.SortFunc(out, func(a, b MetricSnapshot) int {
		return cmp.Compare(a.MetricID, b.MetricID)
	})
	return out
}

// scanLabelEntries scans live entries with their value slots pinned by the
// series shard read lock. Read the value table in chunks to limit how long
// writers to other series shards wait for its locks.
func (c *Catalogue) scanLabelEntries(names *visitLabelNames, fn func(*seriesEntry, uint32)) {
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.RLock()
		var metricNameID uint32
		if names != nil && len(shard.entries) > 0 {
			c.metaMu.RLock()
			names.syncLocked(c)
			if le := c.labelsByName["__name__"]; le != nil {
				metricNameID = le.id
			}
			c.metaMu.RUnlock()
		}
		for chunk := range slices.Chunk(shard.entries, visitChunkSeries) {
			c.values.rlockAll()
			for _, entry := range chunk {
				fn(entry, metricNameID)
			}
			c.values.runlockAll()
		}
		shard.mu.RUnlock()
	}
}

func (n *visitLabelNames) name(id uint32) string {
	if int(id) < len(n.flat) {
		return n.flat[id]
	}
	return n.sparse[id]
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
	metricSnap := c.snapshotMetricEntry(m, now, elapsedMin, dpmOK)
	c.metaMu.RUnlock()

	var labelNames visitLabelNames
	byLabel := make(map[uint32]map[string]int64)
	c.scanLabelEntries(&labelNames, func(entry *seriesEntry, metricNameID uint32) {
		if entry.metric.id != metricID {
			return
		}
		for _, lp := range entry.labels {
			if lp.labelID == metricNameID {
				continue
			}
			vals := byLabel[lp.labelID]
			if vals == nil {
				vals = make(map[string]int64)
				byLabel[lp.labelID] = vals
			}
			vals[c.values.getLocked(lp.valueID)]++
		}
	})

	stats := make([]LabelValueStat, 0, len(byLabel))
	for labelID, vals := range byLabel {
		if name := labelNames.name(labelID); name != "" {
			stats = append(stats, LabelValueStat{
				LabelID:        labelID,
				Name:           name,
				DistinctValues: len(vals),
				TopValues:      rankTopValues(vals, topK),
			})
		}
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
	compare := func(a, b ValueCount) int {
		if c := cmp.Compare(b.SeriesCount, a.SeriesCount); c != 0 {
			return c
		}
		return cmp.Compare(a.Value, b.Value)
	}
	top := make([]ValueCount, 0, min(len(vals), topK))
	for val, count := range vals {
		item := ValueCount{Value: val, SeriesCount: count}
		if len(top) < topK {
			top = append(top, item)
			if len(top) == topK && len(vals) > topK {
				// Worst first is a valid heap and gives an O(1) cutoff.
				slices.SortFunc(top, func(a, b ValueCount) int { return compare(b, a) })
			}
		} else if compare(item, top[0]) < 0 {
			i := 0
			for child := 1; child < len(top); child = 2*i + 1 {
				if right := child + 1; right < len(top) && compare(top[right], top[child]) > 0 {
					child = right
				}
				if compare(item, top[child]) >= 0 {
					break
				}
				top[i] = top[child]
				i = child
			}
			top[i] = item
		}
	}
	slices.SortFunc(top, compare)
	return top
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
		values  map[string]struct{}
		metrics map[uint32]struct{}
	}
	var labelNames visitLabelNames
	accByID := make(map[uint32]*labelAcc)
	c.scanLabelEntries(&labelNames, func(entry *seriesEntry, metricNameID uint32) {
		for _, lp := range entry.labels {
			if lp.labelID == metricNameID {
				continue
			}
			acc := accByID[lp.labelID]
			if acc == nil {
				acc = &labelAcc{
					values:  make(map[string]struct{}),
					metrics: make(map[uint32]struct{}),
				}
				accByID[lp.labelID] = acc
			}
			acc.values[c.values.getLocked(lp.valueID)] = struct{}{}
			acc.metrics[entry.metric.id] = struct{}{}
		}
	})

	out := make([]LabelSummary, 0, len(accByID))
	for id, acc := range accByID {
		if name := labelNames.name(id); name != "" {
			out = append(out, LabelSummary{
				LabelID:        id,
				Name:           name,
				DistinctValues: len(acc.values),
				MetricCount:    len(acc.metrics),
			})
		}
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
// MaxLabelDetailMetrics sorted affected metric names and IDs for labelID.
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
	metricIDsByName := make(map[string]uint32)

	c.scanLabelEntries(nil, func(entry *seriesEntry, _ uint32) {
		for _, lp := range entry.labels {
			if lp.labelID == labelID {
				vals[c.values.getLocked(lp.valueID)]++
				metricIDsByName[entry.metric.name] = entry.metric.id
				break
			}
		}
	})

	metrics := make([]string, 0, len(metricIDsByName))
	for name := range metricIDsByName {
		metrics = append(metrics, name)
	}
	slices.Sort(metrics)
	if len(metrics) > MaxLabelDetailMetrics {
		metrics = metrics[:MaxLabelDetailMetrics]
	}
	metricIDs := make([]uint32, len(metrics))
	for i, name := range metrics {
		metricIDs[i] = metricIDsByName[name]
	}

	return LabelDetailSnapshot{
		Label: LabelSummary{
			LabelID:        labelID,
			Name:           labelName,
			DistinctValues: len(vals),
			MetricCount:    len(metricIDsByName),
		},
		TopValues: rankTopValues(vals, topK),
		Metrics:   metrics,
		MetricIDs: metricIDs,
	}, true
}

// Sweep evicts series whose lastSeenAt is older than activeWindow, rotates
// expired HLL overflow buckets, evicts drained metrics and zero-refcount
// labels, and reaps stale unmatched PRW 1.0 familyMetadata entries. It does
// nothing on a frozen Catalogue, so frozen series never age out.
func (c *Catalogue) Sweep(now time.Time) {
	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed || c.frozen != nil {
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

	// Pre-size the per-shard entry snapshot outside any shard lock so the RLock
	// hold is a single contiguous pointer copy with no heap allocation.
	var snap []*seriesEntry
	if approx := int(c.capturedSeries.Load() / numSeriesShards); approx > 0 {
		snap = make([]*seriesEntry, 0, approx+approx/16+64)
	}
	var candidates []*seriesEntry
	var removed []*seriesEntry

	for i := range c.shards {
		shard := &c.shards[i]

		// Phase 1: snapshot the shard's dense entry slice under a brief RLock,
		// then scan for expired candidates without holding shard.mu so neither
		// fast-path updates nor new-series admits stall behind the full scan.
		for {
			shard.mu.RLock()
			n := len(shard.entries)
			if cap(snap) >= n {
				snap = snap[:n]
				copy(snap, shard.entries)
				shard.mu.RUnlock()
				break
			}
			shard.mu.RUnlock()
			snap = make([]*seriesEntry, 0, n+n/8+64)
		}

		candidates = candidates[:0]
		for _, entry := range snap {
			if isExpired(entry) {
				candidates = append(candidates, entry)
			}
		}
		clear(snap)
		snap = snap[:0]

		if len(candidates) == 0 {
			continue
		}

		if hook := c.testHookAfterSweepScan; hook != nil {
			hook()
		}

		// Phase 2: revalidate and detach candidates in bounded batches under
		// shard.mu.Lock(), then run valueTable and metadata cleanup outside
		// shard.mu so neither mass expiry nor metaMu contention stalls the
		// shard. Every candidate must still belong to this shard and still be
		// expired against the sweep cutoff (it may have been refreshed or
		// already removed via StaleNaN or a concurrent Sweep since Phase 1).
		if need := min(len(candidates), sweepDeleteBatch); cap(removed) < need {
			removed = make([]*seriesEntry, 0, need)
		}
		for start := 0; start < len(candidates); start += sweepDeleteBatch {
			end := min(start+sweepDeleteBatch, len(candidates))
			batch := candidates[start:end]

			removed = removed[:0]
			shard.mu.Lock()
			for _, entry := range batch {
				if idx := entry.shardIdx; idx < 0 || idx >= len(shard.entries) || shard.entries[idx] != entry {
					continue
				}
				if !isExpired(entry) {
					continue
				}
				if c.removeFromShardLocked(shard, entry) {
					removed = append(removed, entry)
				}
			}
			shard.mu.Unlock()

			if len(removed) > 0 {
				evictedAny = true
				for _, entry := range removed {
					c.cleanupRemovedSeries(entry, now)
				}
				clear(removed)
			}
		}
		clear(candidates)
		candidates = candidates[:0]
	}

	if evictedAny {
		c.seriesSetGen.Add(1)
	}

	c.overflow.rotate(now)

	c.metaMu.Lock()
	for _, m := range c.metricsByID {
		c.deleteMetricIfDrainedLocked(m, now)
	}
	c.rankOverflowLocked(now)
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

// rankedMetric is an overflowing metric with its rank, while Sweep ranks
// overflow sketch slots.
type rankedMetric struct {
	m    *metricEntry
	rank uint64
}

// rankOverflowLocked moves each metric's overflow records into its rank
// window, releases the sketch slots of metrics that are no longer
// overflowing or were deleted, gives free slots to the highest-ranked
// untracked overflowing metrics, and then lets an untracked metric replace
// the lowest-ranked tracked one only when its rank is more than
// OverflowReplaceRatio times higher, at most OverflowMaxSwapsPerSweep times.
// Ties go to the lower metric ID. The caller holds metaMu.Lock(), so no
// overflow hot path (which holds metaMu for reading) runs meanwhile.
func (c *Catalogue) rankOverflowLocked(now time.Time) {
	window := int(c.sweepSeq % config.OverflowRankSweeps)
	c.sweepSeq++

	ranked := c.overflowScratch[:0]
	for _, m := range c.metricsByID {
		m.rank[window] = uint32(min(m.overflowRecords.Swap(0), math.MaxUint32))
		m.mu.Lock()
		lastOverflow := m.lastOverflowAt
		m.mu.Unlock()
		if c.isOverflowing(lastOverflow, now) {
			ranked = append(ranked, rankedMetric{m: m, rank: m.rankSum()})
		}
	}
	c.overflowMetricsAtSweep.Store(int64(len(ranked)))
	defer func() {
		clear(ranked)
		c.overflowScratch = ranked[:0]
	}()

	t := c.overflow
	t.mu.Lock()
	defer t.mu.Unlock()

	var keep [config.OverflowSketchSlots]bool
	var candidates, tracked []rankedMetric
	for _, r := range ranked {
		if idx := int(r.m.slot); idx >= 0 && t.slots[idx].metricID == r.m.id {
			keep[idx] = true
			continue
		}
		if r.rank > 0 {
			candidates = append(candidates, r)
		}
	}
	for i := range t.slots {
		if id := t.slots[i].metricID; id != 0 && !keep[i] {
			t.releaseLocked(i, c.metricsByID[id])
		}
	}
	if len(candidates) == 0 {
		return
	}
	slices.SortFunc(candidates, func(a, b rankedMetric) int {
		if a.rank != b.rank {
			return cmp.Compare(b.rank, a.rank)
		}
		return cmp.Compare(a.m.id, b.m.id)
	})

	// An overflowing metric assigned here already overflowed untracked inside
	// the active window, so its estimate starts partial.
	next := 0
	for i := range t.slots {
		if next == len(candidates) {
			return
		}
		if t.slots[i].metricID == 0 {
			t.assignLocked(i, candidates[next].m, now, true)
			next++
		}
	}

	for _, r := range ranked {
		if idx := int(r.m.slot); idx >= 0 && t.slots[idx].metricID == r.m.id {
			tracked = append(tracked, r)
		}
	}
	slices.SortFunc(tracked, func(a, b rankedMetric) int {
		if a.rank != b.rank {
			return cmp.Compare(a.rank, b.rank)
		}
		return cmp.Compare(b.m.id, a.m.id)
	})
	for swaps := 0; swaps < config.OverflowMaxSwapsPerSweep && next < len(candidates) && swaps < len(tracked); swaps++ {
		candidate, victim := candidates[next], tracked[swaps]
		if float64(candidate.rank) <= config.OverflowReplaceRatio*float64(victim.rank) {
			return
		}
		idx := int(victim.m.slot)
		t.releaseLocked(idx, victim.m)
		t.assignLocked(idx, candidate.m, now, true)
		next++
	}
}

func (c *Catalogue) clearContentsLocked() {
	for i := range c.shards {
		c.shards[i].buckets = make(map[uint64]seriesBucket)
		c.shards[i].entries = nil
		c.shards[i].count = 0
	}
	c.values.clear()
	c.overflow.reset()
	c.overflowMetricsAtSweep.Store(0)
	c.cappedMetrics.Clear()
	c.cappedCount.Store(0)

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
	c.lastCapOverflowAt = time.Time{}
	c.lastCapOverflowReason = ""

	c.capturedSeries.Store(0)
	c.totalOOOSamples.Store(0)
	c.totalDupSamples.Store(0)
	c.downstreamRejectedBatches.Store(0)
	c.seriesSetGen.Add(1)

	c.labelListCache = nil
	c.labelListValid = false
	c.labelListGen = 0
	c.labelListAt = time.Time{}

	c.frozen = nil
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

// LoadMetric applies one snapshot metric record (#18). When the metric does
// not exist it creates it with no series, charging max_metrics and its name,
// help, and unit to the string cap; otherwise it replaces the metric's type,
// help, and unit, charging or releasing the difference in help and unit
// bytes. It never touches family metadata: a base family's metadata is not
// copied onto suffixed metrics and no family entry is created, unlike the
// ingest metadata path.
//
// It returns ErrInvalidMetricRecord for an empty name or over-long help or
// unit, a *CapError naming metric_limit or string_memory when a cap refuses
// the record (charging nothing and leaving cap_reached unchanged), ErrFrozen
// on a frozen Catalogue, and ErrClosed on a closed one.
//
// A metric created with no series is drained by the next live Sweep, so the
// importer stops sweeping until Freeze.
func (c *Catalogue) LoadMetric(rec MetricRecord) error {
	if rec.Name == "" || len(rec.Help) > config.MaxHelpBytes || len(rec.Unit) > config.MaxUnitBytes {
		return ErrInvalidMetricRecord
	}

	c.purgeMu.RLock()
	defer c.purgeMu.RUnlock()
	if c.closed {
		return ErrClosed
	}
	if c.frozen != nil {
		return ErrFrozen
	}

	c.metaMu.Lock()
	defer c.metaMu.Unlock()

	m := c.metricsByName[rec.Name]
	if m == nil {
		if !c.budget.metrics.tryAcquire(1) {
			return &CapError{Reason: capReasonMetricLimit}
		}
		if !c.budget.strings.tryAcquire(int64(len(rec.Name) + len(rec.Help) + len(rec.Unit))) {
			c.budget.metrics.release(1)
			return &CapError{Reason: capReasonStringMemory}
		}
		m = newMetricEntry(c.nextMetricID, rec.Name)
		c.nextMetricID++
		m.mtype, m.help, m.unit = rec.Type, rec.Help, rec.Unit
		c.metricsByName[m.name] = m
		c.metricsByID[m.id] = m
		return nil
	}

	// A metric in the maps is never evicted: eviction removes it from the
	// maps under metaMu.Lock(), which is held here.
	m.mu.Lock()
	defer m.mu.Unlock()
	delta := int64(len(rec.Help)+len(rec.Unit)) - int64(len(m.help)+len(m.unit))
	switch {
	case delta > 0:
		if !c.budget.strings.tryAcquire(delta) {
			return &CapError{Reason: capReasonStringMemory}
		}
	case delta < 0:
		c.budget.strings.release(-delta)
	}
	m.mtype, m.help, m.unit = rec.Type, rec.Help, rec.Unit
	return nil
}

// Freeze makes the Catalogue read-only with st as its reported state (#18).
// Until Purge, a frozen Catalogue:
//
//   - returns ErrFrozen from Record, RecordWithAdmissions, and LoadMetric;
//   - does nothing in Sweep, so series never age out and metrics never drain;
//   - reports st's DPM (total and per metric), active window, cap state,
//     overflow estimate, and anomaly counters from IngestDPM, VisitMetrics,
//     Metrics, MetricDetail, and Summary whatever now is passed;
//   - visits metrics in VisitMetrics and Metrics in st.Metrics order, then any
//     metric st does not name by metric ID;
//   - reports no live #19 overflow: no overflowing flag, sketch estimate, or
//     overflow reason per metric, and an empty Summary.Overflow apart from
//     the configured per-metric cap. st's cap state and workspace overflow
//     estimate, and each FrozenMetric's OverflowSamples, carry what the
//     source saw;
//   - keeps Generation constant (Freeze itself advances it once).
//
// Freeze creates and charges nothing, so it cannot fail. A FrozenMetric
// naming a metric the Catalogue does not hold, or repeating a name, is
// ignored; a metric st does not name reports zero DPM and counters. Callers
// check names first. A second Freeze replaces the state.
func (c *Catalogue) Freeze(st FrozenState) {
	c.purgeMu.Lock()
	defer c.purgeMu.Unlock()
	if c.closed {
		return
	}

	st.Metrics = slices.Clone(st.Metrics)
	v := &frozenView{
		state: st,
		byID:  make(map[uint32]*FrozenMetric, len(st.Metrics)),
	}
	c.metaMu.RLock()
	v.order = make([]*metricEntry, 0, len(c.metricsByID))
	for i := range st.Metrics {
		m := c.metricsByName[st.Metrics[i].Name]
		if m == nil || v.byID[m.id] != nil {
			continue
		}
		v.byID[m.id] = &st.Metrics[i]
		v.order = append(v.order, m)
	}
	listed := len(v.order)
	for _, m := range c.metricsByID {
		if v.byID[m.id] == nil {
			v.order = append(v.order, m)
		}
	}
	c.metaMu.RUnlock()
	slices.SortFunc(v.order[listed:], func(a, b *metricEntry) int { return cmp.Compare(a.id, b.id) })

	for _, m := range v.order[:listed] {
		v.totalDPM += v.byID[m.id].EstimatedDPM
	}
	c.frozen = v
	c.seriesSetGen.Add(1)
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
