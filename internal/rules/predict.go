// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"cmp"
	"encoding/binary"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"
	"sync"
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
	RulesRevision       uint64                      `json:"rules_revision"`
	BeforeSeries        int64                       `json:"before_series"`
	DroppedSeries       int64                       `json:"dropped_series"`
	CollapsedSeries     int64                       `json:"collapsed_series"`
	AfterSeries         int64                       `json:"after_series"`
	ReductionPercent    float64                     `json:"reduction_percent"`
	BeforeBillableEquiv float64                     `json:"before_billable_series_equiv"`
	AlloyProjectedDPM   *float64                    `json:"alloy_projected_dpm"`
	AlloyBillableEquiv  float64                     `json:"alloy_billable_series_equiv"`
	DroppedByRule       map[string]int64            `json:"dropped_by_rule"`
	CollapsedByRule     map[string]int64            `json:"collapsed_by_rule"`
	CollisionWarnings   []CollisionWarning          `json:"collision_warnings"`
	ClearedNameWarnings int64                       `json:"cleared_name_warnings,omitempty"`
	ClearedNameByRule   map[string]int64            `json:"cleared_name_by_rule,omitempty"`
	Metrics             map[uint32]MetricPrediction `json:"-"`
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

// PredictCompiled executes a single deterministic pass over cat against an
// already-compiled rule chain, applying per-pass interned-ID predicate
// memoisation and recording duration on obs when non-nil.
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

	seen := acquireSeenTable(seenCap)
	defer releaseSeenTable(seen)

	var (
		memo           = newPassMemo(steps)
		ws             evalWorkspace
		hashSeed       = maphash.MakeSeed()
		hashBuf        = make([]byte, 0, 256)
		collisions     = make(map[string]*collisionAccum)
		droppedIntern  droppedSetInterner
		diffScratch    []string
		metricFlat     []metricAccum
		metricFlatIDs  []uint32
		metricOverflow map[uint32]*metricAccum
	)

	cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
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
				acc.pred.MetricName = metricName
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
						MetricName: metricName,
					},
				}
				metricOverflow[metricID] = acc
			}
		}
		mp := &acc.pred
		mp.ActiveSeries++

		outcome := ws.eval(labels, labelIDs, metricID, metricName, true, steps, memo)
		if !outcome.keep {
			pred.DroppedSeries++
			mp.DroppedSeries++
			if outcome.droppedStep != 0 {
				setStepBit(&acc.droppedSteps, int(outcome.droppedStep-1))
			}
			if outcome.droppedByRuleID != "" {
				pred.DroppedByRule[outcome.droppedByRuleID]++
			}
			if outcome.clearedMetricName {
				pred.ClearedNameWarnings++
				if pred.ClearedNameByRule == nil {
					pred.ClearedNameByRule = make(map[string]int64)
				}
				if outcome.droppedByRuleID != "" {
					pred.ClearedNameByRule[outcome.droppedByRuleID]++
				}
			}
			return true
		}

		mp.SurvivingPreCollapse++
		if outcome.mutated {
			acc.mutatedSteps[0] |= outcome.mutatedSteps[0]
			acc.mutatedSteps[1] |= outcome.mutatedSteps[1]
			acc.mutatedSteps[2] |= outcome.mutatedSteps[2]
			acc.mutatedSteps[3] |= outcome.mutatedSteps[3]
		}

		var droppedSetID uint32
		if outcome.droppedFallback {
			diffScratch = diffDroppedLabels(labels, ws.work, diffScratch[:0])
			droppedSetID = droppedIntern.internSlice(diffScratch)
		} else if mask := outcome.droppedMask; mask != 0 {
			if mask&(mask-1) == 0 {
				droppedSetID = droppedIntern.internSingle(labels[bits.TrailingZeros64(mask)].Name)
			} else {
				diffScratch = diffScratch[:0]
				for m := mask; m != 0; m &= m - 1 {
					diffScratch = append(diffScratch, labels[bits.TrailingZeros64(m)].Name)
				}
				droppedSetID = droppedIntern.internSlice(diffScratch)
			}
		}

		var fp uint64
		fp, hashBuf = fingerprintWorkLabels(hashSeed, ws.work, hashBuf)
		if existing, collided := seen.lookupOrInsert(fp, seenSeriesEntry{
			lastMutatingStep: outcome.lastMutatingStep,
			droppedSetID:     droppedSetID,
		}); collided {
			pred.CollapsedSeries++

			// Attribute collapse to the colliding series' lastMutatingStep,
			// falling back to the existing entry's lastMutatingStep when the
			// colliding series was unmutated.
			attrStep := outcome.lastMutatingStep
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

			postMetric := ws.getLabel(MetricNameLabel)
			if postMetric == "" {
				postMetric = metricName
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

		return true
	})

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
type PredictionCache struct {
	mu       sync.Mutex
	observer selfobs.Observer
	valid    bool
	rulesRev uint64
	gen      uint64
	cached   Prediction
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
// Rule edits (changed rulesRevision) and series-set mutations (changed
// cat.Generation()) trigger an immediate fresh pass with zero debounce.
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
	if c.valid && c.rulesRev == rulesRevision && c.gen == gen {
		recomputeDPM(&c.cached, cat, includedDPM, now)
		return clonePrediction(c.cached)
	}

	pred := PredictCompiled(cat, compiled, rulesRevision, includedDPM, now, c.observer)
	c.cached = pred
	c.rulesRev = rulesRevision
	c.gen = gen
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
