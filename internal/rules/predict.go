// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"cmp"
	"encoding/binary"
	"hash/maphash"
	"maps"
	"math"
	"math/bits"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

// MaxCollisionWarnings caps the number of content-free collision warnings
// included in a Prediction.
const MaxCollisionWarnings = 20

// Canonical per-metric rule outcomes (exact 3-way partition) and per-rule
// affecting actions.
const (
	RuleOutcomeKept      = "kept"
	RuleOutcomeCollapsed = "collapsed"
	RuleOutcomeDropped   = "dropped"

	AffectingActionDropped   = "dropped"
	AffectingActionCollapsed = "collapsed"
	AffectingActionMutated   = "mutated"
)

// AffectingRuleRef identifies an enabled rule that dropped, collapsed, or
// mutated at least one active series of a metric.
type AffectingRuleRef struct {
	ID     string `json:"id"`
	Order  int    `json:"order"`
	Kind   string `json:"kind"`
	Action string `json:"action"`
}

// CatalogueReader is the read-only interface consumed by Predict and
// PredictionCache. *catalogue.Catalogue implements it directly with zero
// adapter.
type CatalogueReader interface {
	Generation() uint64
	IngestDPM(now time.Time) (totalSeries int64, estimatedDPM *float64)
	VisitSeries(fn func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool)
	VisitMetrics(now time.Time, fn func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool)
}

// ShardedCatalogueReader is a CatalogueReader whose series can also be visited
// shard by shard, so Predict can evaluate shards in parallel. VisitShards
// calls next for shard indexes until it reports false and visits each shard's
// series, passing the shard index to fn. Visiting shards 0 to NumShards()-1 in
// turn must visit the same series in the same order as VisitSeries, and
// VisitShards must be safe to call from several goroutines at once for
// different shards. *catalogue.Catalogue implements it directly.
type ShardedCatalogueReader interface {
	CatalogueReader
	NumShards() int
	VisitShards(next func() (int, bool), fn func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool)
}

// CollisionWarning reports a content-free summary of post-rule series identity
// collisions (metric name, dropped label names, and collapsed series count
// only; never label values).
type CollisionWarning struct {
	Metric        string   `json:"metric"`
	DroppedLabels []string `json:"dropped_labels"`
	SeriesCount   int64    `json:"series_count"`
}

// MetricPrediction summarises per-metric pre- and post-rule cardinality and
// proportional Alloy DPM projection so internal/api can populate MetricRow.
type MetricPrediction struct {
	MetricID             uint32             `json:"metric_id"`
	MetricName           string             `json:"metric_name"`
	ActiveSeries         int64              `json:"active_series"`
	DroppedSeries        int64              `json:"dropped_series"`
	SurvivingPreCollapse int64              `json:"surviving_pre_collapse"`
	AfterSeries          int64              `json:"after_series"`
	RuleOutcome          string             `json:"rule_outcome"`
	AffectingRules       []AffectingRuleRef `json:"affecting_rules"`
	EstimatedDPM         *float64           `json:"estimated_dpm"`
	AlloyProjectedDPM    *float64           `json:"alloy_projected_dpm"`
}

// Prediction holds the deterministic rule-prediction result for a catalogue
// snapshot.
type Prediction struct {
	RulesRevision        uint64                      `json:"rules_revision"`
	BeforeSeries         int64                       `json:"before_series"`
	DroppedSeries        int64                       `json:"dropped_series"`
	CollapsedSeries      int64                       `json:"collapsed_series"`
	AfterSeries          int64                       `json:"after_series"`
	ReductionPercent     float64                     `json:"reduction_percent"`
	BeforeBillableEquiv  float64                     `json:"before_billable_series_equiv"`
	AlloyProjectedDPM    *float64                    `json:"alloy_projected_dpm"`
	AlloyBillableEquiv   float64                     `json:"alloy_billable_series_equiv"`
	DroppedByRule        map[string]int64            `json:"dropped_by_rule"`
	CollapsedByRule      map[string]int64            `json:"collapsed_by_rule"`
	MutatedByRule        map[string]int64            `json:"mutated_by_rule"`
	CollisionWarnings    []CollisionWarning          `json:"collision_warnings"`
	CollisionMetricCount int                         `json:"-"`
	RenamedSeries        int64                       `json:"-"`
	ClearedNameWarnings  int64                       `json:"cleared_name_warnings,omitempty"`
	ClearedNameByRule    map[string]int64            `json:"cleared_name_by_rule,omitempty"`
	Metrics              map[uint32]MetricPrediction `json:"-"`
}

// Predict validates and compiles rs, then executes a single deterministic pass
// over cat.
func Predict(cat CatalogueReader, rs RuleSet, includedDPM float64, now time.Time, obs selfobs.Observer) (Prediction, error) {
	compiled, err := Compile(rs)
	if err != nil {
		return Prediction{}, err
	}
	return PredictCompiled(cat, compiled, 0, includedDPM, now, obs), nil
}

const (
	maxPredictSeenPrealloc = 1 << 20
	minSeenTableSlots      = 64
	minPooledSeenSlots     = 2048
	maxPooledSeenSlots     = 1 << 20 // 1M slots (16 MiB cap for sync.Pool)
)

// seenSeriesEntry is a compact 8-byte pointer-free record stored in the
// per-pass deduplication table so GC never scans per-series buckets.
type seenSeriesEntry struct {
	lastMutatingStep uint32 // 0 = none (or empty RuleID), otherwise stepIdx+1 into steps
	droppedSetID     uint32 // 0 = none, otherwise index+1 into droppedSetInterner.sets
}

type seenSlot struct {
	fp    uint64
	entry seenSeriesEntry
}

// seenTable is an insert-only open-addressed hash table keyed by 64-bit
// maphash fingerprints. It holds zero pointers, performs single-probe
// lookup-or-insert, and can be reused across passes via seenTablePool.
type seenTable struct {
	slots     []seenSlot
	mask      uint64
	count     int
	maxLoad   int
	hasZero   bool
	zeroEntry seenSeriesEntry
	sink      uint64 // sink for prefetch loads
}

var seenTablePool sync.Pool

func acquireSeenTable(hint int) *seenTable {
	wantCap := minSeenTableSlots
	if hint > 0 {
		// Target <= 75% load factor at hint entries.
		target := hint + hint/3 + 1
		for wantCap < target && wantCap < (maxPredictSeenPrealloc<<1) {
			wantCap <<= 1
		}
	}

	if wantCap >= minPooledSeenSlots {
		if raw := seenTablePool.Get(); raw != nil {
			t := raw.(*seenTable)
			if len(t.slots) >= wantCap && len(t.slots) <= max(wantCap*4, minPooledSeenSlots) {
				clear(t.slots)
				t.count = 0
				t.hasZero = false
				t.zeroEntry = seenSeriesEntry{}
				return t
			}
		}
	}

	slots := make([]seenSlot, wantCap)
	return &seenTable{
		slots:   slots,
		mask:    uint64(wantCap - 1), //nolint:gosec // wantCap >= minSeenTableSlots > 0
		maxLoad: wantCap * 3 / 4,
	}
}

func releaseSeenTable(t *seenTable) {
	if t == nil {
		return
	}
	if len(t.slots) >= minPooledSeenSlots && len(t.slots) <= maxPooledSeenSlots {
		seenTablePool.Put(t)
	}
}

func (t *seenTable) grow() {
	old := t.slots
	newCap := max(len(old)*2, minSeenTableSlots)
	next := make([]seenSlot, newCap)
	mask := uint64(newCap - 1) //nolint:gosec // newCap >= minSeenTableSlots > 0
	for _, s := range old {
		if s.fp == 0 {
			continue
		}
		idx := s.fp & mask
		for next[idx].fp != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = s
	}
	t.slots = next
	t.mask = mask
	t.maxLoad = newCap * 3 / 4
}

// seenPrefetchBlock is how many records the fold looks ahead in the seen
// table at a time.
const seenPrefetchBlock = 64

// prefetch loads the home slot of every kept record in recs in a short loop of
// independent loads. At 1M series the table is tens of MiB, so each lookup is
// a cache miss; touching a block of slots first lets those misses overlap
// instead of stalling the fold one record at a time. It changes no state.
func (t *seenTable) prefetch(recs []predictRecord) {
	slots := t.slots
	mask := t.mask
	var sink uint64
	for i := range recs {
		if recs[i].flags&recordKeep != 0 {
			sink += slots[recs[i].fp&mask].fp
		}
	}
	t.sink = sink
}

func (t *seenTable) lookupOrInsert(fp uint64, entry seenSeriesEntry) (*seenSeriesEntry, bool) {
	if fp == 0 {
		if t.hasZero {
			return &t.zeroEntry, true
		}
		t.hasZero = true
		t.zeroEntry = entry
		return nil, false
	}
	if t.count >= t.maxLoad {
		t.grow()
	}
	slots := t.slots
	mask := t.mask
	idx := fp & mask
	for {
		s := &slots[idx]
		if s.fp == 0 {
			s.fp = fp
			s.entry = entry
			t.count++
			return nil, false
		}
		if s.fp == fp {
			return &s.entry, true
		}
		idx = (idx + 1) & mask
	}
}

type droppedSetInterner struct {
	sets           [][]string
	singleByName   map[string]uint32
	lastSingleName string
	lastSingleID   uint32
	multiByKey     map[string]uint32
	lastMulti      []string
	lastMultiID    uint32
	keyBuf         []byte
}

func (d *droppedSetInterner) internSingle(name string) uint32 {
	if name == d.lastSingleName && d.lastSingleID != 0 {
		return d.lastSingleID
	}
	if id, ok := d.singleByName[name]; ok {
		d.lastSingleName = name
		d.lastSingleID = id
		return id
	}
	if d.singleByName == nil {
		d.singleByName = make(map[string]uint32, 8)
	}
	d.sets = append(d.sets, []string{name})
	id := uint32(len(d.sets)) //nolint:gosec // bounded by distinct dropped-label combinations
	d.singleByName[name] = id
	d.lastSingleName = name
	d.lastSingleID = id
	return id
}

func (d *droppedSetInterner) internSlice(names []string) uint32 {
	if len(names) == 0 {
		return 0
	}
	if len(names) == 1 {
		return d.internSingle(names[0])
	}
	if d.lastMultiID != 0 && slices.Equal(names, d.lastMulti) {
		return d.lastMultiID
	}
	d.keyBuf = d.keyBuf[:0]
	for _, name := range names {
		d.keyBuf = binary.LittleEndian.AppendUint64(d.keyBuf, uint64(len(name)))
		d.keyBuf = append(d.keyBuf, name...)
	}
	if id, ok := d.multiByKey[string(d.keyBuf)]; ok {
		d.lastMulti = d.sets[id-1]
		d.lastMultiID = id
		return id
	}
	if d.multiByKey == nil {
		d.multiByKey = make(map[string]uint32, 8)
	}
	cp := make([]string, len(names))
	copy(cp, names)
	d.sets = append(d.sets, cp)
	id := uint32(len(d.sets)) //nolint:gosec // bounded by distinct dropped-label combinations
	d.multiByKey[string(d.keyBuf)] = id
	d.lastMulti = cp
	d.lastMultiID = id
	return id
}

func (d *droppedSetInterner) get(id uint32) []string {
	if id == 0 {
		return nil
	}
	return d.sets[id-1]
}

type collisionAccum struct {
	metric        string
	seriesCount   int64
	droppedLabels map[string]struct{}
}

type metricAccum struct {
	pred           MetricPrediction
	droppedSteps   [stepBitsetWords]uint64
	collapsedSteps [stepBitsetWords]uint64
	mutatedSteps   [stepBitsetWords]uint64
}

func classifyRuleOutcome(activeSeries, survivingPreCollapse, afterSeries int64) string {
	switch {
	case activeSeries > 0 && survivingPreCollapse == 0:
		return RuleOutcomeDropped
	case activeSeries > 0 && survivingPreCollapse > 0 && afterSeries < activeSeries:
		return RuleOutcomeCollapsed
	default:
		return RuleOutcomeKept
	}
}

func materialiseAffectingRules(steps []CompiledStep, dropped, collapsed, mutated [stepBitsetWords]uint64) []AffectingRuleRef {
	var union [stepBitsetWords]uint64
	total := 0
	for w := range union {
		union[w] = dropped[w] | collapsed[w] | mutated[w]
		total += bits.OnesCount64(union[w])
	}
	if total == 0 {
		return []AffectingRuleRef{}
	}
	refs := make([]AffectingRuleRef, 0, total)
	for w := range union {
		for m := union[w]; m != 0; m &= m - 1 {
			bit := bits.TrailingZeros64(m)
			stepIdx := w*64 + bit
			if stepIdx >= len(steps) {
				break
			}
			mask := uint64(1) << bit
			var action string
			switch {
			case dropped[w]&mask != 0:
				action = AffectingActionDropped
			case collapsed[w]&mask != 0:
				action = AffectingActionCollapsed
			default:
				action = AffectingActionMutated
			}
			step := &steps[stepIdx]
			refs = append(refs, AffectingRuleRef{
				ID:     step.RuleID,
				Order:  step.RuleOrder,
				Kind:   step.RuleKind,
				Action: action,
			})
		}
	}
	return refs
}

// PredictCompiled executes one deterministic pass over cat against an
// already-compiled rule chain, applying per-pass interned-ID predicate
// memoisation and recording duration on obs when non-nil.
//
// The pass runs in two phases (#117). Phase 1 evaluates the rule chain for
// every series: when cat is a ShardedCatalogueReader, shards are evaluated in
// parallel on up to config.PredictMaxWorkers goroutines (bounded by
// GOMAXPROCS), one shard per task, each worker with its own pass memo and eval
// workspace; any other reader is evaluated as one task over VisitSeries. Each
// task writes one compact record per series, with its own tables of local IDs.
// Phase 2 folds the records on the calling goroutine in shard order through
// the serial accounting, so the result equals that of a serial pass over
// VisitSeries. The fold takes each shard as soon as its worker finishes it
// (#110), overlapping phase 1, and hands the shard's record buffer back for a
// later shard.
func PredictCompiled(
	cat CatalogueReader,
	compiled *CompiledRuleSet,
	rulesRevision uint64,
	includedDPM float64,
	now time.Time,
	obs selfobs.Observer,
) Prediction {
	start := time.Now()
	if now.IsZero() {
		now = start
	}

	pred := Prediction{
		RulesRevision:     rulesRevision,
		DroppedByRule:     make(map[string]int64),
		CollapsedByRule:   make(map[string]int64),
		MutatedByRule:     make(map[string]int64),
		CollisionWarnings: []CollisionWarning{},
	}

	if cat == nil {
		pred.Metrics = make(map[uint32]MetricPrediction)
		if obs != nil {
			obs.ObservePredict(time.Since(start))
		}
		return pred
	}

	var steps []CompiledStep
	if compiled != nil {
		steps = compiled.steps
	}

	totalSeriesHint, _ := cat.IngestDPM(now)
	seenCap := 0
	if totalSeriesHint > 0 {
		seenCap = int(min(totalSeriesHint, maxPredictSeenPrealloc))
	}

	hashSeed := maphash.MakeSeed()
	tasks, waitTasks := startPredictTasks(cat, steps, hashSeed, totalSeriesHint)
	defer waitTasks()

	seen := acquireSeenTable(seenCap)
	defer releaseSeenTable(seen)

	var (
		collisions     = make(map[string]*collisionAccum)
		droppedIntern  droppedSetInterner
		metricFlat     []metricAccum
		metricFlatIDs  []uint32
		metricOverflow map[uint32]*metricAccum
	)

	// Phase 2: fold the per-shard records in shard order, and each shard's
	// records in visit order, on this goroutine, starting on each shard as
	// soon as its worker has finished it. The fold sees the series in the
	// order a serial VisitSeries pass would, so the order-dependent collapse
	// accounting below gives the serial result.
	for ti := range tasks {
		task := &tasks[ti]
		<-task.done
		tab := task.tab
		if tab == nil {
			continue // The catalogue closed before this shard was visited.
		}
		mutatedCounts := make([]int64, len(tab.mutSets))
		for ri := range task.records {
			if ri%seenPrefetchBlock == 0 {
				seen.prefetch(task.records[ri:min(ri+seenPrefetchBlock, len(task.records))])
			}
			rec := &task.records[ri]
			metricID := rec.metricID
			pred.BeforeSeries++

			var acc *metricAccum
			if metricID < maxFlatMemoID {
				idx := int(metricID)
				if idx >= len(metricFlat) {
					newLen := min(max(len(metricFlat)*2, idx+1, 256), maxFlatMemoID)
					next := make([]metricAccum, newLen)
					copy(next, metricFlat)
					metricFlat = next
				}
				acc = &metricFlat[idx]
				if acc.pred.ActiveSeries == 0 {
					acc.pred.MetricID = metricID
					acc.pred.MetricName = tab.metricNames[metricID]
					metricFlatIDs = append(metricFlatIDs, metricID)
				}
			} else {
				if metricOverflow == nil {
					metricOverflow = make(map[uint32]*metricAccum)
				}
				acc = metricOverflow[metricID]
				if acc == nil {
					acc = &metricAccum{
						pred: MetricPrediction{
							MetricID:   metricID,
							MetricName: tab.metricNames[metricID],
						},
					}
					metricOverflow[metricID] = acc
				}
			}
			mp := &acc.pred
			mp.ActiveSeries++

			if rec.flags&recordKeep == 0 {
				pred.DroppedSeries++
				mp.DroppedSeries++
				var droppedByRuleID string
				if rec.step != 0 {
					stepIdx := int(rec.step - 1)
					setStepBit(&acc.droppedSteps, stepIdx)
					droppedByRuleID = steps[stepIdx].RuleID
				}
				if droppedByRuleID != "" {
					pred.DroppedByRule[droppedByRuleID]++
				}
				if rec.flags&recordClearedName != 0 {
					pred.ClearedNameWarnings++
					if pred.ClearedNameByRule == nil {
						pred.ClearedNameByRule = make(map[string]int64)
					}
					if droppedByRuleID != "" {
						pred.ClearedNameByRule[droppedByRuleID]++
					}
				}
				continue
			}

			mp.SurvivingPreCollapse++
			if rec.postName != 0 {
				pred.RenamedSeries++
			}
			if rec.mutSet != 0 {
				mutatedCounts[rec.mutSet-1]++
				ms := &tab.mutSets[rec.mutSet-1]
				acc.mutatedSteps[0] |= ms[0]
				acc.mutatedSteps[1] |= ms[1]
				acc.mutatedSteps[2] |= ms[2]
				acc.mutatedSteps[3] |= ms[3]
			}

			droppedSetID := tab.globalDroppedSet(&droppedIntern, rec.droppedSet)
			if existing, collided := seen.lookupOrInsert(rec.fp, seenSeriesEntry{
				lastMutatingStep: rec.step,
				droppedSetID:     droppedSetID,
			}); collided {
				pred.CollapsedSeries++

				// Attribute collapse to the colliding series' lastMutatingStep,
				// falling back to the existing entry's lastMutatingStep when the
				// colliding series was unmutated.
				attrStep := rec.step
				if attrStep == 0 {
					attrStep = existing.lastMutatingStep
				} else if existing.lastMutatingStep == 0 {
					// Backfill existing entry in place so a third unmutated series
					// also attributes consistently regardless of visit order.
					existing.lastMutatingStep = attrStep
				}
				if attrStep != 0 {
					stepIdx := int(attrStep - 1)
					setStepBit(&acc.collapsedSteps, stepIdx)
					if rid := steps[stepIdx].RuleID; rid != "" {
						pred.CollapsedByRule[rid]++
					}
				}

				postMetric := mp.MetricName
				if rec.postName != 0 {
					postMetric = tab.postNames[rec.postName-1]
				}
				cAcc := collisions[postMetric]
				if cAcc == nil {
					cAcc = &collisionAccum{
						metric:        postMetric,
						droppedLabels: make(map[string]struct{}),
					}
					collisions[postMetric] = cAcc
				}
				cAcc.seriesCount++
				for _, ln := range droppedIntern.get(existing.droppedSetID) {
					cAcc.droppedLabels[ln] = struct{}{}
				}
				for _, ln := range droppedIntern.get(droppedSetID) {
					cAcc.droppedLabels[ln] = struct{}{}
				}
			} else {
				pred.AfterSeries++
				mp.AfterSeries++
			}
		}
		// Attribute each surviving series once per mutating rule. Fold by
		// interned bitset so repeated combinations only visit the bits once.
		for i, count := range mutatedCounts {
			for w, word := range tab.mutSets[i] {
				for m := word; m != 0; m &= m - 1 {
					if id := steps[w*64+bits.TrailingZeros64(m)].RuleID; id != "" {
						pred.MutatedByRule[id] += count
					}
				}
			}
		}
		// Hand each shard's records back for a later shard as soon as they
		// are folded.
		task.recycle(task.records)
		task.records = nil
	}

	pred.Metrics = make(map[uint32]MetricPrediction, len(metricFlatIDs)+len(metricOverflow))
	for _, id := range metricFlatIDs {
		acc := &metricFlat[id]
		acc.pred.RuleOutcome = classifyRuleOutcome(acc.pred.ActiveSeries, acc.pred.SurvivingPreCollapse, acc.pred.AfterSeries)
		acc.pred.AffectingRules = materialiseAffectingRules(steps, acc.droppedSteps, acc.collapsedSteps, acc.mutatedSteps)
		pred.Metrics[id] = acc.pred
	}
	for id, acc := range metricOverflow {
		acc.pred.RuleOutcome = classifyRuleOutcome(acc.pred.ActiveSeries, acc.pred.SurvivingPreCollapse, acc.pred.AfterSeries)
		acc.pred.AffectingRules = materialiseAffectingRules(steps, acc.droppedSteps, acc.collapsedSteps, acc.mutatedSteps)
		pred.Metrics[id] = acc.pred
	}

	if pred.BeforeSeries > 0 {
		pred.ReductionPercent = float64(pred.BeforeSeries-pred.AfterSeries) / float64(pred.BeforeSeries) * 100.0
	}

	pred.CollisionWarnings = buildCollisionWarnings(collisions)
	pred.CollisionMetricCount = len(collisions)
	recomputeDPM(&pred, cat, includedDPM, now)

	if obs != nil {
		obs.ObservePredict(time.Since(start))
	}
	return pred
}

func normaliseIncludedDPM(includedDPM float64) float64 {
	if includedDPM <= 0 || math.IsNaN(includedDPM) || math.IsInf(includedDPM, 0) {
		return config.DefaultIncludedDPM
	}
	return includedDPM
}

func recomputeDPM(pred *Prediction, cat CatalogueReader, includedDPM float64, now time.Time) {
	inc := normaliseIncludedDPM(includedDPM)

	_, catEstDPM := cat.IngestDPM(now)

	var (
		hasAnyDPM      = catEstDPM != nil
		sumMetricDPM   float64
		totalAlloyDPM  float64
		visitedMetrics = make(map[uint32]struct{}, len(pred.Metrics))
	)

	cat.VisitMetrics(now, func(metricID uint32, name string, _ pipeline.MetricType, _ int64, estimatedDPM *float64) bool {
		visitedMetrics[metricID] = struct{}{}
		mp, ok := pred.Metrics[metricID]
		if !ok {
			mp = MetricPrediction{
				MetricID:       metricID,
				MetricName:     name,
				RuleOutcome:    RuleOutcomeKept,
				AffectingRules: []AffectingRuleRef{},
			}
		}

		if estimatedDPM != nil {
			hasAnyDPM = true
			est := *estimatedDPM
			sumMetricDPM += est
			mp.EstimatedDPM = &est

			var survivingDPM float64
			if mp.ActiveSeries > 0 {
				survivingDPM = est * (float64(mp.SurvivingPreCollapse) / float64(mp.ActiveSeries))
			}
			totalAlloyDPM += survivingDPM
			mp.AlloyProjectedDPM = &survivingDPM
		} else {
			mp.EstimatedDPM = nil
			mp.AlloyProjectedDPM = nil
		}

		pred.Metrics[metricID] = mp
		return true
	})

	// Clear stale DPM pointers for any metric no longer reported by VisitMetrics.
	for id, mp := range pred.Metrics {
		if _, ok := visitedMetrics[id]; !ok {
			mp.EstimatedDPM = nil
			mp.AlloyProjectedDPM = nil
			pred.Metrics[id] = mp
		}
	}

	if !hasAnyDPM {
		pred.AlloyProjectedDPM = nil
		pred.BeforeBillableEquiv = float64(pred.BeforeSeries)
		pred.AlloyBillableEquiv = float64(pred.AfterSeries)
		return
	}

	beforeDPM := sumMetricDPM
	if catEstDPM != nil {
		beforeDPM = *catEstDPM
	}
	alloyDPM := totalAlloyDPM
	pred.AlloyProjectedDPM = &alloyDPM
	pred.BeforeBillableEquiv = math.Max(float64(pred.BeforeSeries), beforeDPM/inc)
	pred.AlloyBillableEquiv = math.Max(float64(pred.AfterSeries), alloyDPM/inc)
}

func fingerprintWorkLabels(seed maphash.Seed, labels []workLabel, buf []byte) (uint64, []byte) {
	buf = buf[:0]
	for i := range labels {
		wl := &labels[i]
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(wl.name))) //nolint:gosec // Prometheus label lengths fit in uint32
		buf = append(buf, wl.name...)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(wl.value))) //nolint:gosec // Prometheus label lengths fit in uint32
		buf = append(buf, wl.value...)
	}
	return maphash.Bytes(seed, buf), buf
}

// diffDroppedLabels returns the sorted names of labels present in orig that are
// absent from after. orig and after are expected to be sorted by label name; if
// orig is unsorted, it falls back to binary search on after.
func diffDroppedLabels(orig []pipeline.LabelPair, after []workLabel, dst []string) []string {
	i, j := 0, 0
	for i < len(orig) {
		name := orig[i].Name
		// Guard against unsorted input from custom mock readers.
		if i > 0 && name < orig[i-1].Name {
			return diffDroppedLabelsFallback(orig, after, dst[:0])
		}
		for j < len(after) && after[j].name < name {
			j++
		}
		if j < len(after) && after[j].name == name {
			j++
		} else if orig[i].Value != "" {
			dst = append(dst, name)
		}
		i++
	}
	return dst
}

func diffDroppedLabelsFallback(orig []pipeline.LabelPair, after []workLabel, dst []string) []string {
	for _, lp := range orig {
		if lp.Value == "" {
			continue
		}
		_, found := slices.BinarySearchFunc(after, lp.Name, func(wl workLabel, target string) int {
			return cmp.Compare(wl.name, target)
		})
		if !found {
			dst = append(dst, lp.Name)
		}
	}
	slices.Sort(dst)
	return slices.Compact(dst)
}

func buildCollisionWarnings(collisions map[string]*collisionAccum) []CollisionWarning {
	if len(collisions) == 0 {
		return []CollisionWarning{}
	}
	out := make([]CollisionWarning, 0, len(collisions))
	for _, acc := range collisions {
		dropped := make([]string, 0, len(acc.droppedLabels))
		for ln := range acc.droppedLabels {
			dropped = append(dropped, ln)
		}
		slices.Sort(dropped)
		out = append(out, CollisionWarning{
			Metric:        acc.metric,
			DroppedLabels: dropped,
			SeriesCount:   acc.seriesCount,
		})
	}
	slices.SortFunc(out, func(a, b CollisionWarning) int {
		if c := cmp.Compare(b.SeriesCount, a.SeriesCount); c != 0 {
			return c
		}
		return cmp.Compare(a.Metric, b.Metric)
	})
	if len(out) > MaxCollisionWarnings {
		out = out[:MaxCollisionWarnings]
	}
	return out
}

// PredictionCache memoises per-metric rule topology keyed by
// (rulesRevision, seriesSetGeneration) behind a single-flight mutex. Steady-
// state sample updates that do not change seriesSetGeneration reuse the cached
// topology and recompute DPM and billable equivalents in O(metrics).
//
// A change in seriesSetGeneration alone recomputes only when the cached
// prediction is at least config.PredictionChurnInterval old (#117): under
// steady series churn at 1M series the generation moves on almost every poll,
// and without the interval each poll would pay a full pass. A new
// rulesRevision always recomputes, and Invalidate (workspace reset) always
// forces the next Get to recompute.
type PredictionCache struct {
	mu         sync.Mutex
	observer   selfobs.Observer
	valid      bool
	rulesRev   uint64
	gen        uint64
	computedAt time.Time
	cached     Prediction
}

// NewPredictionCache constructs an empty PredictionCache reporting full-pass
// latency to obs when non-nil.
func NewPredictionCache(obs selfobs.Observer) *PredictionCache {
	return &PredictionCache{observer: obs}
}

// Invalidate clears the cached prediction so the next Get runs a full pass.
func (c *PredictionCache) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.valid = false
	c.cached = Prediction{}
}

// Get returns a defensive copy of the Prediction for (rulesRevision, cat).
// Rule edits (changed rulesRevision) trigger an immediate fresh pass. A
// series-set mutation alone (changed cat.Generation()) triggers a fresh pass
// once the cached prediction is config.PredictionChurnInterval old by now;
// until then the cached topology is served with live DPM. A now before the
// cached pass's time also recomputes.
func (c *PredictionCache) Get(
	cat CatalogueReader,
	compiled *CompiledRuleSet,
	rulesRevision uint64,
	includedDPM float64,
	now time.Time,
) Prediction {
	c.mu.Lock()
	defer c.mu.Unlock()

	if now.IsZero() {
		now = time.Now()
	}

	if cat == nil {
		return PredictCompiled(nil, compiled, rulesRevision, includedDPM, now, c.observer)
	}

	// Capture generation BEFORE any full pass so concurrent series additions
	// during VisitSeries are never cached under a newer generation.
	gen := cat.Generation()
	if c.valid && c.rulesRev == rulesRevision {
		age := now.Sub(c.computedAt)
		if c.gen == gen || (age >= 0 && age < config.PredictionChurnInterval) {
			recomputeDPM(&c.cached, cat, includedDPM, now)
			return clonePrediction(c.cached)
		}
	}

	pred := PredictCompiled(cat, compiled, rulesRevision, includedDPM, now, c.observer)
	c.cached = pred
	c.rulesRev = rulesRevision
	c.gen = gen
	c.computedAt = now
	c.valid = true
	return clonePrediction(pred)
}

func clonePrediction(in Prediction) Prediction {
	out := in
	if in.AlloyProjectedDPM != nil {
		v := *in.AlloyProjectedDPM
		out.AlloyProjectedDPM = &v
	}

	out.DroppedByRule = make(map[string]int64, len(in.DroppedByRule))
	for k, v := range in.DroppedByRule {
		out.DroppedByRule[k] = v
	}

	out.CollapsedByRule = make(map[string]int64, len(in.CollapsedByRule))
	for k, v := range in.CollapsedByRule {
		out.CollapsedByRule[k] = v
	}

	out.MutatedByRule = maps.Clone(in.MutatedByRule)

	if len(in.ClearedNameByRule) > 0 {
		out.ClearedNameByRule = make(map[string]int64, len(in.ClearedNameByRule))
		for k, v := range in.ClearedNameByRule {
			out.ClearedNameByRule[k] = v
		}
	}

	out.CollisionWarnings = make([]CollisionWarning, len(in.CollisionWarnings))
	for i, cw := range in.CollisionWarnings {
		dl := make([]string, len(cw.DroppedLabels))
		copy(dl, cw.DroppedLabels)
		out.CollisionWarnings[i] = CollisionWarning{
			Metric:        cw.Metric,
			DroppedLabels: dl,
			SeriesCount:   cw.SeriesCount,
		}
	}

	out.Metrics = make(map[uint32]MetricPrediction, len(in.Metrics))
	for id, mp := range in.Metrics {
		if mp.EstimatedDPM != nil {
			v := *mp.EstimatedDPM
			mp.EstimatedDPM = &v
		}
		if mp.AlloyProjectedDPM != nil {
			v := *mp.AlloyProjectedDPM
			mp.AlloyProjectedDPM = &v
		}
		if len(mp.AffectingRules) > 0 {
			refs := make([]AffectingRuleRef, len(mp.AffectingRules))
			copy(refs, mp.AffectingRules)
			mp.AffectingRules = refs
		} else {
			mp.AffectingRules = []AffectingRuleRef{}
		}
		out.Metrics[id] = mp
	}
	return out
}

// Phase 1 of a Predict pass: per-series rule evaluation, shard by shard.

const (
	recordKeep uint8 = 1 << iota
	recordClearedName
)

// predictRecord is the compact phase-1 result for one series. It holds no
// strings or pointers: names are worker-local IDs resolved during the fold.
type predictRecord struct {
	fp         uint64 // kept: post-rule label fingerprint
	metricID   uint32
	step       uint32 // kept: lastMutatingStep; dropped: droppedStep (stepIdx+1, 0 = none)
	droppedSet uint32 // kept: worker-local dropped-label set ID (0 = none)
	mutSet     uint32 // kept: worker-local mutated-step bitset ID (0 = none)
	postName   uint32 // kept: worker-local post-rule __name__ ID (0 = the metric's own name)
	flags      uint8
}

// predictTask holds one shard's records, in visit order, and the tables whose
// local IDs they use. done is closed once records and tab are complete; the
// fold reads neither before that.
type predictTask struct {
	records []predictRecord
	tab     *predictTables
	done    chan struct{}
	free    chan []predictRecord
}

// recycle offers a folded shard's record buffer to workers for a later shard.
func (t *predictTask) recycle(records []predictRecord) {
	if t.free == nil || cap(records) == 0 {
		return
	}
	select {
	case t.free <- records[:0]:
	default:
	}
}

// predictTables holds one shard's local IDs: the metric names, mutated-step
// sets, post-rule names and dropped-label sets its records refer to. A worker
// starts fresh tables for every shard it takes, so the fold can read a
// finished shard's tables while the worker evaluates its next shard.
type predictTables struct {
	dropped   droppedSetInterner
	globalIDs []uint32 // dropped-set local ID -> fold-global ID; used by the fold only

	mutSets   [][stepBitsetWords]uint64
	mutByBits map[[stepBitsetWords]uint64]uint32
	lastMut   [stepBitsetWords]uint64
	lastMutID uint32

	postNames  []string
	postByName map[string]uint32
	lastPost   string
	lastPostID uint32

	metricNames map[uint32]string
	metricSeen  []bool // metric IDs below maxFlatMemoID already in metricNames
}

func newPredictTables() *predictTables {
	return &predictTables{metricNames: make(map[uint32]string)}
}

// predictWorker is one phase-1 goroutine's state. Each worker owns its pass
// memo and eval workspace for the whole pass, and writes the IDs of the shard
// it is evaluating into that shard's tables.
type predictWorker struct {
	steps   []CompiledStep
	seed    maphash.Seed
	memo    *passMemo
	ws      evalWorkspace
	hashBuf []byte
	diff    []string
	tab     *predictTables
}

func newPredictWorker(steps []CompiledStep, seed maphash.Seed) *predictWorker {
	return &predictWorker{
		steps:   steps,
		seed:    seed,
		memo:    newPassMemo(steps),
		hashBuf: make([]byte, 0, 256),
	}
}

func (t *predictTables) noteMetric(metricID uint32, metricName string) {
	if metricID < maxFlatMemoID {
		idx := int(metricID)
		if idx < len(t.metricSeen) && t.metricSeen[idx] {
			return
		}
		if idx >= len(t.metricSeen) {
			newLen := min(max(len(t.metricSeen)*2, idx+1, 256), maxFlatMemoID)
			next := make([]bool, newLen)
			copy(next, t.metricSeen)
			t.metricSeen = next
		}
		t.metricSeen[idx] = true
		t.metricNames[metricID] = metricName
		return
	}
	if _, ok := t.metricNames[metricID]; !ok {
		t.metricNames[metricID] = metricName
	}
}

func (t *predictTables) internMutated(steps [stepBitsetWords]uint64) uint32 {
	if t.lastMutID != 0 && steps == t.lastMut {
		return t.lastMutID
	}
	id, ok := t.mutByBits[steps]
	if !ok {
		if t.mutByBits == nil {
			t.mutByBits = make(map[[stepBitsetWords]uint64]uint32, 8)
		}
		t.mutSets = append(t.mutSets, steps)
		id = uint32(len(t.mutSets)) //nolint:gosec // bounded by distinct mutated-step combinations
		t.mutByBits[steps] = id
	}
	t.lastMut = steps
	t.lastMutID = id
	return id
}

func (t *predictTables) internPostName(name string) uint32 {
	if t.lastPostID != 0 && name == t.lastPost {
		return t.lastPostID
	}
	id, ok := t.postByName[name]
	if !ok {
		if t.postByName == nil {
			t.postByName = make(map[string]uint32, 8)
		}
		t.postNames = append(t.postNames, name)
		id = uint32(len(t.postNames)) //nolint:gosec // bounded by distinct post-rule metric names
		t.postByName[name] = id
	}
	t.lastPost = name
	t.lastPostID = id
	return id
}

// globalDroppedSet maps a shard-local dropped-label set ID to its ID in the
// fold's interner, interning the set on first use.
func (t *predictTables) globalDroppedSet(global *droppedSetInterner, local uint32) uint32 {
	if local == 0 {
		return 0
	}
	idx := int(local)
	if idx < len(t.globalIDs) {
		if id := t.globalIDs[idx]; id != 0 {
			return id
		}
	} else {
		next := make([]uint32, max(idx+1, len(t.dropped.sets)+1))
		copy(next, t.globalIDs)
		t.globalIDs = next
	}
	id := global.internSlice(t.dropped.get(local))
	t.globalIDs[idx] = id
	return id
}

// record evaluates one series through the rule chain and returns its compact
// phase-1 record, writing local IDs into pw.tab.
func (pw *predictWorker) record(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) predictRecord {
	tab := pw.tab
	tab.noteMetric(metricID, metricName)
	ws := &pw.ws
	outcome := ws.eval(labels, labelIDs, metricID, metricName, true, pw.steps, pw.memo)
	rec := predictRecord{metricID: metricID}
	if !outcome.keep {
		rec.step = uint32(outcome.droppedStep)
		if outcome.clearedMetricName {
			rec.flags = recordClearedName
		}
		return rec
	}

	rec.flags = recordKeep
	rec.step = outcome.lastMutatingStep
	if outcome.mutated {
		rec.mutSet = tab.internMutated(outcome.mutatedSteps)
	}

	if outcome.droppedFallback {
		pw.diff = diffDroppedLabels(labels, ws.work, pw.diff[:0])
		rec.droppedSet = tab.dropped.internSlice(pw.diff)
	} else if mask := outcome.droppedMask; mask != 0 {
		if mask&(mask-1) == 0 {
			rec.droppedSet = tab.dropped.internSingle(labels[bits.TrailingZeros64(mask)].Name)
		} else {
			pw.diff = pw.diff[:0]
			for m := mask; m != 0; m &= m - 1 {
				pw.diff = append(pw.diff, labels[bits.TrailingZeros64(m)].Name)
			}
			rec.droppedSet = tab.dropped.internSlice(pw.diff)
		}
	}

	rec.fp, pw.hashBuf = fingerprintWorkLabels(pw.seed, ws.work, pw.hashBuf)
	if name := ws.getLabel(MetricNameLabel); name != "" && name != metricName {
		rec.postName = tab.internPostName(name)
	}
	return rec
}

// startPredictTasks starts phase 1 and returns one task per shard in shard
// order (one task in total for a reader that is not sharded), with a function
// that waits for every phase-1 goroutine to exit. Each task's done channel is
// closed once its records are complete, so the fold can start on shard 0
// while later shards are still being evaluated. A shard no worker took (the
// catalogue closed mid-pass) is closed empty once every worker has exited.
func startPredictTasks(cat CatalogueReader, steps []CompiledStep, seed maphash.Seed, totalSeriesHint int64) ([]predictTask, func()) {
	sharded, ok := cat.(ShardedCatalogueReader)
	if !ok || sharded.NumShards() <= 1 {
		pw := newPredictWorker(steps, seed)
		pw.tab = newPredictTables()
		records := make([]predictRecord, 0, recordCapHint(totalSeriesHint, 1))
		cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
			records = append(records, pw.record(metricID, metricName, labels, labelIDs))
			return true
		})
		done := make(chan struct{})
		close(done)
		return []predictTask{{records: records, tab: pw.tab, done: done}}, func() {}
	}

	nShards := sharded.NumShards()
	tasks := make([]predictTask, nShards)
	free := make(chan []predictRecord, nShards)
	for i := range tasks {
		tasks[i].done = make(chan struct{})
		tasks[i].free = free
	}
	perShardHint := recordCapHint(totalSeriesHint, nShards)
	var next atomic.Int64
	runWorker := func() {
		pw := newPredictWorker(steps, seed)
		current := -1
		finish := func() {
			if current >= 0 {
				tasks[current].tab = pw.tab
				close(tasks[current].done)
				current = -1
			}
		}
		defer finish()
		// Each shard index is handed out once, so this worker is the only
		// writer of tasks[shard] for the shards it takes. VisitShards asks for
		// the next shard only after the current one is fully visited.
		nextShard := func() (int, bool) {
			finish()
			shard := int(next.Add(1) - 1)
			if shard >= nShards {
				return 0, false
			}
			current = shard
			pw.tab = newPredictTables()
			var records []predictRecord
			select {
			case records = <-free:
			default:
				records = make([]predictRecord, 0, perShardHint)
			}
			tasks[shard].records = records
			return shard, true
		}
		sharded.VisitShards(nextShard, func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
			task := &tasks[shard]
			task.records = append(task.records, pw.record(metricID, metricName, labels, labelIDs))
			return true
		})
	}

	workers := min(config.PredictMaxWorkers, runtime.GOMAXPROCS(0), nShards)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(runWorker)
	}
	exited := make(chan struct{})
	go func() {
		wg.Wait()
		// Shards from the first one never handed out were not taken: the
		// visit ended early. Close them so the fold does not wait on them.
		for shard := int(min(next.Load(), int64(nShards))); shard < nShards; shard++ {
			close(tasks[shard].done)
		}
		close(exited)
	}()
	return tasks, func() { <-exited }
}

// recordCapHint sizes one task's record slice from the catalogue's series
// count with a little headroom for shard skew and concurrent admissions.
func recordCapHint(totalSeries int64, tasks int) int {
	if totalSeries <= 0 || tasks <= 0 {
		return 0
	}
	per := min(totalSeries, maxPredictSeenPrealloc) / int64(tasks)
	return int(per + per/8 + 16)
}
