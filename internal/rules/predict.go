// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"cmp"
	"encoding/binary"
	"hash/maphash"
	"math"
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
	MetricID             uint32   `json:"metric_id"`
	MetricName           string   `json:"metric_name"`
	ActiveSeries         int64    `json:"active_series"`
	DroppedSeries        int64    `json:"dropped_series"`
	SurvivingPreCollapse int64    `json:"surviving_pre_collapse"`
	AfterSeries          int64    `json:"after_series"`
	EstimatedDPM         *float64 `json:"estimated_dpm"`
	AlloyProjectedDPM    *float64 `json:"alloy_projected_dpm"`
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

type seenSeriesEntry struct {
	lastMutatingRuleID string
	droppedLabels      []string
}

type collisionAccum struct {
	metric        string
	seriesCount   int64
	droppedLabels map[string]struct{}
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
		Metrics:           make(map[uint32]MetricPrediction),
	}

	if cat == nil {
		if obs != nil {
			obs.ObservePredict(time.Since(start))
		}
		return pred
	}

	var steps []CompiledStep
	if compiled != nil {
		steps = compiled.steps
	}

	var (
		memo        = newPassMemo(steps)
		ws          evalWorkspace
		hashSeed    = maphash.MakeSeed()
		seen        = make(map[uint64]seenSeriesEntry)
		collisions  = make(map[string]*collisionAccum)
		diffScratch []string
		lastDropped []string
	)

	cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
		pred.BeforeSeries++

		mp := pred.Metrics[metricID]
		if mp.MetricID == 0 && mp.MetricName == "" {
			mp.MetricID = metricID
			mp.MetricName = metricName
		}
		mp.ActiveSeries++

		outcome := ws.eval(labels, labelIDs, metricID, metricName, true, steps, memo)
		if !outcome.keep {
			pred.DroppedSeries++
			mp.DroppedSeries++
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
			pred.Metrics[metricID] = mp
			return true
		}

		mp.SurvivingPreCollapse++

		var dropped []string
		if outcome.mutated {
			diffScratch = diffDroppedLabels(labels, ws.work, diffScratch[:0])
			if len(diffScratch) > 0 {
				if slices.Equal(diffScratch, lastDropped) {
					dropped = lastDropped
				} else {
					cp := make([]string, len(diffScratch))
					copy(cp, diffScratch)
					lastDropped = cp
					dropped = cp
				}
			}
		}

		fp := fingerprintWorkLabels(hashSeed, ws.work)
		if existing, collided := seen[fp]; collided {
			pred.CollapsedSeries++

			// Attribute collapse to the colliding series' lastMutatingRuleID,
			// falling back to the existing entry's lastMutatingRuleID when the
			// colliding series was unmutated.
			attrRuleID := outcome.lastMutatingRuleID
			if attrRuleID == "" {
				attrRuleID = existing.lastMutatingRuleID
			} else if existing.lastMutatingRuleID == "" {
				// Backfill existing entry so a third unmutated series also
				// attributes consistently regardless of visit order.
				existing.lastMutatingRuleID = attrRuleID
				seen[fp] = existing
			}
			if attrRuleID != "" {
				pred.CollapsedByRule[attrRuleID]++
			}

			postMetric := ws.getLabel(MetricNameLabel)
			if postMetric == "" {
				postMetric = metricName
			}
			acc := collisions[postMetric]
			if acc == nil {
				acc = &collisionAccum{
					metric:        postMetric,
					droppedLabels: make(map[string]struct{}),
				}
				collisions[postMetric] = acc
			}
			acc.seriesCount++
			for _, ln := range existing.droppedLabels {
				acc.droppedLabels[ln] = struct{}{}
			}
			for _, ln := range dropped {
				acc.droppedLabels[ln] = struct{}{}
			}
		} else {
			seen[fp] = seenSeriesEntry{
				lastMutatingRuleID: outcome.lastMutatingRuleID,
				droppedLabels:      dropped,
			}
			pred.AfterSeries++
			mp.AfterSeries++
		}

		pred.Metrics[metricID] = mp
		return true
	})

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
				MetricID:   metricID,
				MetricName: name,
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

func fingerprintWorkLabels(seed maphash.Seed, labels []workLabel) uint64 {
	var (
		h      maphash.Hash
		lenBuf [8]byte
	)
	h.SetSeed(seed)
	for _, wl := range labels {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(wl.name)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.WriteString(wl.name)
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(wl.value)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.WriteString(wl.value)
	}
	return h.Sum64()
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
		out.Metrics[id] = mp
	}
	return out
}
