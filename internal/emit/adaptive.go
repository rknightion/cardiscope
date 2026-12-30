// SPDX-License-Identifier: Apache-2.0

package emit

import (
	"cmp"
	"encoding/binary"
	"hash/maphash"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

// AggregationRule represents one Grafana Cloud Adaptive Metrics aggregation
// rule in the JSON format accepted by Adaptive Metrics APIs.
type AggregationRule struct {
	Metric       string   `json:"metric"`
	MatchType    string   `json:"match_type,omitempty"`
	Drop         bool     `json:"drop,omitempty"`
	DropLabels   []string `json:"drop_labels,omitempty"`
	Aggregations []string `json:"aggregations,omitempty"`
}

// RuleExpressibility describes how faithfully an IR rule translates to Grafana
// Cloud Adaptive Metrics.
type RuleExpressibility struct {
	RuleID   string `json:"rule_id"`
	Status   string `json:"status"`
	Reason   string `json:"reason"`
	Guidance string `json:"guidance,omitempty"`
}

// ExpressibilityReport summarises per-rule Adaptive Metrics translation status.
type ExpressibilityReport struct {
	Items []RuleExpressibility `json:"items"`
}

// AMBaseline splits an AMProjection, from the same metric snapshot, into the
// metrics no emitted rule changes (their stored series and DPM are their live
// figures) and the fixed DPM of the metrics the emitted rules drop or
// aggregate. A cache can then refresh the projection's DPM from live
// per-metric DPM without a full pass.
type AMBaseline struct {
	UnchangedIDs map[uint32]struct{}
	MatchedDPM   float64
}

// AMProjection holds the neutral cost-shape projection for Adaptive Metrics.
type AMProjection struct {
	ProjectedSeries int64    `json:"projected_series"`
	ProjectedDPM    *float64 `json:"projected_dpm"`
	BillableEquiv   float64  `json:"billable_series_equiv"`
}

type amRuleKey struct {
	metric    string
	matchType string
}

type amRuleGroup struct {
	key          amRuleKey
	hasDrop      bool
	dropIndices  []int
	dmlIndices   []int
	dropLabels   []string
	explicitAggs []string
	aggError     string
	emittedIdx   int
	hasEmitted   bool
}

type observedMetric struct {
	id               uint32
	name             string
	mtype            pipeline.MetricType
	activeSeries     int64
	estimatedDPM     *float64
	hasQuantileLabel bool
	fromSeriesOnly   bool
}

type ruleDiag struct {
	status   string
	reasons  []string
	guidance []string
}

func (d *ruleDiag) addReason(status, reason, guide string) {
	if status != "" {
		switch d.status {
		case "", "exact":
			d.status = status
		case "warning":
			if status == "needs_aggregation_choice" || status == "unsupported" {
				d.status = status
			}
		}
	}
	if reason != "" && !slices.Contains(d.reasons, reason) {
		d.reasons = append(d.reasons, reason)
	}
	if guide != "" && !slices.Contains(d.guidance, guide) {
		d.guidance = append(d.guidance, guide)
	}
}

// EmitAdaptiveMetrics translates enabled IR rules in rs into Grafana Cloud
// Adaptive Metrics AggregationRules, produces a per-rule ExpressibilityReport,
// and computes the AM cost-shape projection over cat without retaining series
// label slices in memory.
func EmitAdaptiveMetrics(
	rs rules.RuleSet,
	cat rules.CatalogueReader,
	includedDPM float64,
	now time.Time,
) ([]AggregationRule, ExpressibilityReport, AMProjection) {
	amRules, report, proj, _ := EmitAdaptiveMetricsWithBaseline(rs, cat, includedDPM, now)
	return amRules, report, proj
}

// EmitAdaptiveMetricsWithBaseline is EmitAdaptiveMetrics that also returns the
// projection's AMBaseline, taken from the same metric snapshot as the
// projection.
func EmitAdaptiveMetricsWithBaseline(
	rs rules.RuleSet,
	cat rules.CatalogueReader,
	includedDPM float64,
	now time.Time,
) ([]AggregationRule, ExpressibilityReport, AMProjection, AMBaseline) {
	if now.IsZero() {
		now = time.Now()
	}

	metrics, metricByID, hasAnyDPM := snapshotMetrics(cat, now)

	diags := make([]ruleDiag, len(rs.Rules))
	groups := make(map[amRuleKey]*amRuleGroup)
	var groupOrder []amRuleKey

	priorOrderHazard := false
	for i := range rs.Rules {
		r := &rs.Rules[i]
		if !r.Enabled {
			continue
		}

		switch r.Kind {
		case rules.KindDropMetric:
			if r.MatchType != rules.MatchExact && r.MatchType != rules.MatchPrefix && r.MatchType != rules.MatchSuffix {
				diags[i].addReason(
					"unsupported",
					"unsupported_rule_kind",
					"Regex drop_metric rules cannot be expressed in Adaptive Metrics; use exact, prefix, or suffix matching.",
				)
				continue
			}
			key := amRuleKey{metric: r.Metric, matchType: r.MatchType}
			g := ensureGroup(groups, &groupOrder, key)
			g.hasDrop = true
			g.dropIndices = append(g.dropIndices, i)
			if priorOrderHazard {
				diags[i].addReason(
					"warning",
					"order_dependent",
					"Preceded by keep_metrics, keep_series, or __name__-mutating replace; Adaptive Metrics evaluates rules by metric specificity rather than top-to-bottom order.",
				)
			}

		case rules.KindDropMetricLabel:
			if r.MatchType != rules.MatchExact && r.MatchType != rules.MatchPrefix && r.MatchType != rules.MatchSuffix {
				diags[i].addReason(
					"unsupported",
					"unsupported_rule_kind",
					"Only exact, prefix, and suffix match_type values are supported in Adaptive Metrics.",
				)
				continue
			}
			key := amRuleKey{metric: r.Metric, matchType: r.MatchType}
			g := ensureGroup(groups, &groupOrder, key)
			g.dmlIndices = append(g.dmlIndices, i)
			if priorOrderHazard {
				diags[i].addReason(
					"warning",
					"order_dependent",
					"Preceded by keep_metrics, keep_series, or __name__-mutating replace; Adaptive Metrics evaluates rules by metric specificity rather than top-to-bottom order.",
				)
			}

		case rules.KindKeepMetrics, rules.KindKeepSeries:
			priorOrderHazard = true
			diags[i].addReason(
				"unsupported",
				"unsupported_rule_kind",
				"Allowlist and label-predicate rules cannot be expressed in Adaptive Metrics.",
			)

		case rules.KindReplace:
			if target, static := rules.ParseStaticTemplate(r.TargetLabel); !static || target == rules.MetricNameLabel {
				priorOrderHazard = true
			}
			diags[i].addReason(
				"unsupported",
				"unsupported_rule_kind",
				"Relabel replace rules cannot be expressed in Adaptive Metrics.",
			)

		default:
			diags[i].addReason(
				"unsupported",
				"unsupported_rule_kind",
				"This relabel rule kind has no Adaptive Metrics equivalent.",
			)
		}
	}

	var activeDMLGroups []*amRuleGroup
	for _, key := range groupOrder {
		g := groups[key]
		if g.hasDrop || len(g.dmlIndices) == 0 {
			continue
		}
		g.dropLabels = collectSortedDropLabels(g.dmlIndices, rs.Rules)
		g.explicitAggs, g.aggError = resolveExplicitAggregations(g.dmlIndices, rs.Rules)
		if g.aggError == "" {
			activeDMLGroups = append(activeDMLGroups, g)
		}
	}

	var collapsedByMetric map[uint32]map[*amRuleGroup]int64
	if cat != nil && len(activeDMLGroups) > 0 {
		collapsedByMetric = streamSeriesForDMLGroups(cat, activeDMLGroups, &metrics, metricByID)
	}

	emitted := make([]AggregationRule, 0, len(groupOrder))
	emittedGroups := make([]*amRuleGroup, 0, len(groupOrder))

	for _, key := range groupOrder {
		g := groups[key]
		if g.hasDrop {
			g.emittedIdx = len(emitted)
			g.hasEmitted = true
			emitted = append(emitted, AggregationRule{
				Metric:    key.metric,
				MatchType: wireMatchType(key.matchType),
				Drop:      true,
			})
			emittedGroups = append(emittedGroups, g)

			for _, idx := range g.dmlIndices {
				diags[idx].addReason(
					"warning",
					"shadowed_by_drop",
					"Shadowed by a drop_metric rule with the same metric and match_type; drop: true takes precedence.",
				)
			}
			continue
		}

		emitDMLGroup(g, rs.Rules, metrics, diags, &emitted, &emittedGroups)
	}

	// Cross-specificity overlap detection across emitted AM rules.
	if len(emitted) > 1 && len(metrics) > 0 {
		overlappingEmitted := make([]bool, len(emitted))
		for mIdx := range metrics {
			name := metrics[mIdx].name
			var matched []int
			for eIdx := range emitted {
				if matchMetricName(name, emitted[eIdx].Metric, emitted[eIdx].MatchType) {
					matched = append(matched, eIdx)
				}
			}
			if len(matched) >= 2 {
				for _, eIdx := range matched {
					overlappingEmitted[eIdx] = true
				}
			}
		}
		for eIdx, overlaps := range overlappingEmitted {
			if !overlaps {
				continue
			}
			g := emittedGroups[eIdx]
			const msg = "Multiple Adaptive Metrics rules match the same observed metric; Alloy applies rules sequentially whereas Grafana Cloud applies only the highest-specificity rule (exact before prefix/suffix)."
			for _, idx := range g.dropIndices {
				diags[idx].addReason("warning", "specificity_overlap", msg)
			}
			for _, idx := range g.dmlIndices {
				diags[idx].addReason("warning", "specificity_overlap", msg)
			}
		}
	}

	items := make([]RuleExpressibility, 0, len(rs.Rules))
	for i := range rs.Rules {
		r := &rs.Rules[i]
		if !r.Enabled {
			continue
		}
		d := &diags[i]
		status := d.status
		if status == "" {
			status = "exact"
		}
		reason := strings.Join(d.reasons, ",")
		if reason == "" {
			reason = status
		}
		items = append(items, RuleExpressibility{
			RuleID:   r.ID,
			Status:   status,
			Reason:   reason,
			Guidance: strings.Join(d.guidance, " "),
		})
	}

	proj, baseline := computeAMProjection(metrics, hasAnyDPM, emitted, emittedGroups, collapsedByMetric, includedDPM)
	return emitted, ExpressibilityReport{Items: items}, proj, baseline
}

func snapshotMetrics(cat rules.CatalogueReader, now time.Time) ([]observedMetric, map[uint32]int, bool) {
	if cat == nil {
		return nil, nil, false
	}

	_, catEstDPM := cat.IngestDPM(now)
	hasAnyDPM := catEstDPM != nil

	var metrics []observedMetric
	byID := make(map[uint32]int)

	cat.VisitMetrics(now, func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool {
		var dpmCopy *float64
		if estimatedDPM != nil {
			hasAnyDPM = true
			v := *estimatedDPM
			dpmCopy = &v
		}
		byID[metricID] = len(metrics)
		metrics = append(metrics, observedMetric{
			id:           metricID,
			name:         name,
			mtype:        mtype,
			activeSeries: activeSeries,
			estimatedDPM: dpmCopy,
		})
		return true
	})

	return metrics, byID, hasAnyDPM
}

const (
	maxFlatMetricPlanID = 65536
	minDMLFPSetSlots    = 16
)

type filteredShardedCatalogueReader interface {
	rules.ShardedCatalogueReader
	VisitShardsFiltered(
		next func() (int, bool),
		skipFlat []bool,
		skipSparse map[uint32]struct{},
		fn func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool,
	)
}

// dmlFPSet is an insert-only, pointer-free open-addressed uint64 set used to
// count distinct post-drop series fingerprints without GC pointer scanning.
type dmlFPSet struct {
	slots   []uint64
	mask    uint64
	count   int
	maxLoad int
	hasZero bool
}

func (s *dmlFPSet) len() int {
	if s.hasZero {
		return s.count + 1
	}
	return s.count
}

func (s *dmlFPSet) insert(fp uint64) {
	if fp == 0 {
		s.hasZero = true
		return
	}
	if len(s.slots) == 0 {
		s.slots = make([]uint64, minDMLFPSetSlots)
		s.mask = minDMLFPSetSlots - 1
		s.maxLoad = minDMLFPSetSlots * 3 / 4
	} else if s.count >= s.maxLoad {
		s.grow()
	}
	slots := s.slots
	mask := s.mask
	idx := fp & mask
	for {
		cur := slots[idx]
		if cur == 0 {
			slots[idx] = fp
			s.count++
			return
		}
		if cur == fp {
			return
		}
		idx = (idx + 1) & mask
	}
}

func (s *dmlFPSet) grow() {
	old := s.slots
	newCap := max(len(old)*2, minDMLFPSetSlots)
	next := make([]uint64, newCap)
	mask := uint64(newCap - 1) //nolint:gosec // newCap >= minDMLFPSetSlots > 0
	for _, fp := range old {
		if fp == 0 {
			continue
		}
		idx := fp & mask
		for next[idx] != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = fp
	}
	s.slots = next
	s.mask = mask
	s.maxLoad = newCap * 3 / 4
}

func (s *dmlFPSet) mergeFrom(other *dmlFPSet) {
	if other.hasZero {
		s.hasZero = true
	}
	for _, fp := range other.slots {
		if fp != 0 {
			s.insert(fp)
		}
	}
}

type dmlGroupSpec struct {
	group         *amRuleGroup
	wireMatchType string
	dropLabels    []string
}

type dmlSlotTarget struct {
	slot       int
	dropLabels []string
}

type dmlSlotMeta struct {
	metricID uint32
	group    *amRuleGroup
}

type dmlMetricPlan struct {
	known         bool
	checkQuantile bool
	metricIdx     int
	targets       []dmlSlotTarget
}

type dmlUnknownMetric struct {
	id           uint32
	name         string
	activeSeries int64
}

type dmlPassPlan struct {
	seed              maphash.Seed
	groups            []dmlGroupSpec
	flat              []dmlMetricPlan
	flatLen           uint32
	sparse            map[uint32]dmlMetricPlan
	skipFlat          []bool
	skipSparse        map[uint32]struct{}
	slots             []dmlSlotMeta
	metricCount       int
	anySummaryMatched bool
}

func buildDMLPassPlan(activeDMLGroups []*amRuleGroup, metrics []observedMetric, metricByID map[uint32]int) dmlPassPlan {
	groupSpecs := make([]dmlGroupSpec, len(activeDMLGroups))
	for i, g := range activeDMLGroups {
		groupSpecs[i] = dmlGroupSpec{
			group:         g,
			wireMatchType: wireMatchType(g.key.matchType),
			dropLabels:    g.dropLabels,
		}
	}

	var maxFlatID uint32
	hasFlat := false
	for mIdx := range metrics {
		id := metrics[mIdx].id
		if id < maxFlatMetricPlanID && (!hasFlat || id > maxFlatID) {
			maxFlatID = id
			hasFlat = true
		}
	}

	var flat []dmlMetricPlan
	var flatLen uint32
	if hasFlat {
		flat = make([]dmlMetricPlan, maxFlatID+1)
		flatLen = maxFlatID + 1
	}
	var (
		sparse            map[uint32]dmlMetricPlan
		skipFlat          []bool
		skipSparse        map[uint32]struct{}
		slots             []dmlSlotMeta
		anySummaryMatched bool
	)

	for mIdx := range metrics {
		m := &metrics[mIdx]
		if curIdx, ok := metricByID[m.id]; ok && curIdx != mIdx {
			continue
		}

		var targets []dmlSlotTarget
		for i := range groupSpecs {
			gs := &groupSpecs[i]
			if matchMetricName(m.name, gs.group.key.metric, gs.wireMatchType) {
				slot := len(slots)
				slots = append(slots, dmlSlotMeta{metricID: m.id, group: gs.group})
				targets = append(targets, dmlSlotTarget{slot: slot, dropLabels: gs.dropLabels})
			}
		}

		checkQuantile := m.mtype == pipeline.MetricTypeSummary && len(targets) > 0 && !m.hasQuantileLabel
		if checkQuantile {
			anySummaryMatched = true
		}

		plan := dmlMetricPlan{
			known:         true,
			checkQuantile: checkQuantile,
			metricIdx:     mIdx,
			targets:       targets,
		}
		if m.id < flatLen {
			flat[m.id] = plan
			if len(targets) == 0 {
				if skipFlat == nil {
					skipFlat = make([]bool, len(flat))
				}
				skipFlat[m.id] = true
			}
		} else {
			if sparse == nil {
				sparse = make(map[uint32]dmlMetricPlan)
			}
			sparse[m.id] = plan
			if len(targets) == 0 {
				if skipSparse == nil {
					skipSparse = make(map[uint32]struct{})
				}
				skipSparse[m.id] = struct{}{}
			}
		}
	}

	return dmlPassPlan{
		seed:              maphash.MakeSeed(),
		groups:            groupSpecs,
		flat:              flat,
		flatLen:           flatLen,
		sparse:            sparse,
		skipFlat:          skipFlat,
		skipSparse:        skipSparse,
		slots:             slots,
		metricCount:       len(metrics),
		anySummaryMatched: anySummaryMatched,
	}
}

func (p *dmlPassPlan) lookup(metricID uint32) (dmlMetricPlan, bool) {
	if metricID < p.flatLen {
		plan := p.flat[metricID]
		return plan, plan.known
	}
	if p.sparse != nil {
		plan, ok := p.sparse[metricID]
		return plan, ok
	}
	return dmlMetricPlan{}, false
}

type dmlWorkerState struct {
	sets             []dmlFPSet
	hasQuantile      []bool
	unknownCollapsed map[uint32]map[int]*dmlFPSet
	hashBuf          []byte
	scratch          []pipeline.LabelPair

	// Per-shard state for fromSeriesOnly metrics (only allocated if encountered).
	curShard     int
	curUnknownID map[uint32]int
}

func newDMLWorkerState(plan *dmlPassPlan) dmlWorkerState {
	w := dmlWorkerState{
		sets:     make([]dmlFPSet, len(plan.slots)),
		hashBuf:  make([]byte, 0, 256),
		curShard: -1,
	}
	if plan.anySummaryMatched {
		w.hasQuantile = make([]bool, plan.metricCount)
	}
	return w
}

func (w *dmlWorkerState) processSeries(
	plan *dmlPassPlan,
	shard int,
	shardUnknown [][]dmlUnknownMetric,
	metricID uint32,
	metricName string,
	labels []pipeline.LabelPair,
) {
	mp, known := plan.lookup(metricID)
	if known {
		if len(mp.targets) == 0 {
			return
		}
		if mp.checkQuantile && !w.hasQuantile[mp.metricIdx] {
			for i := range labels {
				if labels[i].Name == "quantile" {
					w.hasQuantile[mp.metricIdx] = true
					break
				}
			}
		}
		for i := range mp.targets {
			t := &mp.targets[i]
			var fp uint64
			fp, w.hashBuf, w.scratch = hashSeriesWithoutLabels(plan.seed, labels, t.dropLabels, w.hashBuf, w.scratch)
			w.sets[t.slot].insert(fp)
		}
		return
	}

	// Rare path: metric absent from VisitMetrics snapshot (fromSeriesOnly).
	if w.curShard != shard {
		w.curShard = shard
		w.curUnknownID = nil
	}
	if w.curUnknownID == nil {
		w.curUnknownID = make(map[uint32]int)
	}
	if idx, ok := w.curUnknownID[metricID]; ok {
		shardUnknown[shard][idx].activeSeries++
	} else {
		w.curUnknownID[metricID] = len(shardUnknown[shard])
		shardUnknown[shard] = append(shardUnknown[shard], dmlUnknownMetric{
			id:           metricID,
			name:         metricName,
			activeSeries: 1,
		})
	}

	for gIdx := range plan.groups {
		gs := &plan.groups[gIdx]
		if !matchMetricName(metricName, gs.group.key.metric, gs.wireMatchType) {
			continue
		}
		if w.unknownCollapsed == nil {
			w.unknownCollapsed = make(map[uint32]map[int]*dmlFPSet)
		}
		perGroup := w.unknownCollapsed[metricID]
		if perGroup == nil {
			perGroup = make(map[int]*dmlFPSet)
			w.unknownCollapsed[metricID] = perGroup
		}
		set := perGroup[gIdx]
		if set == nil {
			set = &dmlFPSet{}
			perGroup[gIdx] = set
		}
		var fp uint64
		fp, w.hashBuf, w.scratch = hashSeriesWithoutLabels(plan.seed, labels, gs.dropLabels, w.hashBuf, w.scratch)
		set.insert(fp)
	}
}

func mergeSlotSets(workers []dmlWorkerState, slot int) int64 {
	bestIdx := -1
	bestLen := 0
	nonEmpty := 0
	for i := range workers {
		n := workers[i].sets[slot].len()
		if n == 0 {
			continue
		}
		nonEmpty++
		if n > bestLen {
			bestLen = n
			bestIdx = i
		}
	}
	if bestIdx < 0 {
		return 0
	}
	if nonEmpty == 1 {
		return int64(bestLen)
	}
	dst := &workers[bestIdx].sets[slot]
	for i := range workers {
		if i == bestIdx {
			continue
		}
		if workers[i].sets[slot].len() > 0 {
			dst.mergeFrom(&workers[i].sets[slot])
		}
	}
	return int64(dst.len())
}

func streamSeriesForDMLGroups(
	cat rules.CatalogueReader,
	activeDMLGroups []*amRuleGroup,
	metrics *[]observedMetric,
	metricByID map[uint32]int,
) map[uint32]map[*amRuleGroup]int64 {
	if metricByID == nil {
		metricByID = make(map[uint32]int)
	}

	plan := buildDMLPassPlan(activeDMLGroups, *metrics, metricByID)

	sharded, isSharded := cat.(rules.ShardedCatalogueReader)
	filtered, isFiltered := cat.(filteredShardedCatalogueReader)
	hasSkip := len(plan.skipFlat) > 0 || len(plan.skipSparse) > 0

	nShards := 1
	numWorkers := 1
	useShards := isSharded && sharded.NumShards() > 1
	useFiltered := isFiltered && sharded.NumShards() > 0 && hasSkip
	if useShards || useFiltered {
		nShards = sharded.NumShards()
	}
	if useShards {
		numWorkers = min(config.PredictMaxWorkers, runtime.GOMAXPROCS(0), nShards)
		if numWorkers < 1 {
			numWorkers = 1
		}
	}

	workerStates := make([]dmlWorkerState, numWorkers)
	for i := range workerStates {
		workerStates[i] = newDMLWorkerState(&plan)
	}
	shardUnknown := make([][]dmlUnknownMetric, nShards)

	visitWorker := func(w *dmlWorkerState, nextShard func() (int, bool)) {
		cb := func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, _ []uint32) bool {
			w.processSeries(&plan, shard, shardUnknown, metricID, metricName, labels)
			return true
		}
		if useFiltered {
			filtered.VisitShardsFiltered(nextShard, plan.skipFlat, plan.skipSparse, cb)
		} else {
			sharded.VisitShards(nextShard, cb)
		}
	}

	switch {
	case !useShards && !useFiltered:
		w := &workerStates[0]
		cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, _ []uint32) bool {
			w.processSeries(&plan, 0, shardUnknown, metricID, metricName, labels)
			return true
		})
	case numWorkers == 1:
		nextIdx := 0
		nextShard := func() (int, bool) {
			if nextIdx >= nShards {
				return 0, false
			}
			s := nextIdx
			nextIdx++
			return s, true
		}
		visitWorker(&workerStates[0], nextShard)
	default:
		var next atomic.Int64
		var wg sync.WaitGroup
		for wi := range workerStates {
			w := &workerStates[wi]
			wg.Go(func() {
				nextShard := func() (int, bool) {
					shard := int(next.Add(1) - 1)
					if shard >= nShards {
						return 0, false
					}
					return shard, true
				}
				visitWorker(w, nextShard)
			})
		}
		wg.Wait()
	}

	// Merge summary quantile flags.
	if plan.anySummaryMatched {
		for wi := range workerStates {
			for mIdx, hasQ := range workerStates[wi].hasQuantile {
				if hasQ {
					(*metrics)[mIdx].hasQuantileLabel = true
				}
			}
		}
	}

	// Merge fromSeriesOnly metrics in exact shard order (0..nShards-1) and
	// per-shard visit order so *metrics matches the serial VisitSeries pass.
	for shard := range shardUnknown {
		for _, u := range shardUnknown[shard] {
			idx, ok := metricByID[u.id]
			if !ok {
				idx = len(*metrics)
				metricByID[u.id] = idx
				*metrics = append(*metrics, observedMetric{
					id:             u.id,
					name:           u.name,
					mtype:          pipeline.MetricTypeUnknown,
					activeSeries:   u.activeSeries,
					fromSeriesOnly: true,
				})
			} else if (*metrics)[idx].fromSeriesOnly {
				(*metrics)[idx].activeSeries += u.activeSeries
			}
		}
	}

	// Merge per-slot fingerprint sets across workers.
	slotCounts := make([]int64, len(plan.slots))
	if numWorkers > 1 && len(plan.slots) > 1 {
		var nextSlot atomic.Int64
		var mergeWG sync.WaitGroup
		mergeWorkers := min(numWorkers, len(plan.slots))
		for range mergeWorkers {
			mergeWG.Go(func() {
				for {
					s := int(nextSlot.Add(1) - 1)
					if s >= len(plan.slots) {
						return
					}
					slotCounts[s] = mergeSlotSets(workerStates, s)
				}
			})
		}
		mergeWG.Wait()
	} else {
		for s := range plan.slots {
			slotCounts[s] = mergeSlotSets(workerStates, s)
		}
	}

	collapsed := make(map[uint32]map[*amRuleGroup]int64, len(plan.slots))
	for s, count := range slotCounts {
		if count == 0 {
			continue
		}
		meta := plan.slots[s]
		perGroup := collapsed[meta.metricID]
		if perGroup == nil {
			perGroup = make(map[*amRuleGroup]int64)
			collapsed[meta.metricID] = perGroup
		}
		perGroup[meta.group] = count
	}

	// Merge rare fromSeriesOnly collapsed sets across workers.
	var mergedUnknown map[uint32]map[int]*dmlFPSet
	for wi := range workerStates {
		for metricID, perGroup := range workerStates[wi].unknownCollapsed {
			if mergedUnknown == nil {
				mergedUnknown = make(map[uint32]map[int]*dmlFPSet)
			}
			dstGroups := mergedUnknown[metricID]
			if dstGroups == nil {
				dstGroups = make(map[int]*dmlFPSet, len(perGroup))
				mergedUnknown[metricID] = dstGroups
			}
			for gIdx, set := range perGroup {
				dst := dstGroups[gIdx]
				if dst == nil {
					dstGroups[gIdx] = set
					continue
				}
				if set.len() > dst.len() {
					dst, set = set, dst
					dstGroups[gIdx] = dst
				}
				dst.mergeFrom(set)
			}
		}
	}
	for metricID, perGroup := range mergedUnknown {
		dstGroups := collapsed[metricID]
		if dstGroups == nil {
			dstGroups = make(map[*amRuleGroup]int64, len(perGroup))
			collapsed[metricID] = dstGroups
		}
		for gIdx, set := range perGroup {
			dstGroups[activeDMLGroups[gIdx]] = int64(set.len())
		}
	}

	return collapsed
}

func ensureGroup(groups map[amRuleKey]*amRuleGroup, order *[]amRuleKey, key amRuleKey) *amRuleGroup {
	if g, ok := groups[key]; ok {
		return g
	}
	g := &amRuleGroup{key: key}
	groups[key] = g
	*order = append(*order, key)
	return g
}

func collectSortedDropLabels(indices []int, allRules []rules.Rule) []string {
	dropLabels := make([]string, 0, len(indices))
	for _, idx := range indices {
		dropLabels = append(dropLabels, allRules[idx].Label)
	}
	slices.Sort(dropLabels)
	return slices.Compact(dropLabels)
}

func emitDMLGroup(
	g *amRuleGroup,
	allRules []rules.Rule,
	metrics []observedMetric,
	diags []ruleDiag,
	emitted *[]AggregationRule,
	emittedGroups *[]*amRuleGroup,
) {
	if g.aggError != "" {
		guide := "Rules sharing the same metric and match_type specify conflicting aggregations; align their aggregations or select one function list."
		if g.aggError == "invalid_aggregation" {
			guide = "Aggregations must be chosen from sum:counter, sum, min, max, or count."
		}
		for _, idx := range g.dmlIndices {
			diags[idx].addReason("needs_aggregation_choice", g.aggError, guide)
		}
		return
	}

	var hasObservedHistogram bool
	for mIdx := range metrics {
		m := &metrics[mIdx]
		if matchMetricName(m.name, g.key.metric, wireMatchType(g.key.matchType)) &&
			(m.mtype == pipeline.MetricTypeHistogram || m.mtype == pipeline.MetricTypeGaugeHistogram) {
			hasObservedHistogram = true
			break
		}
	}

	aggs := g.explicitAggs
	if len(aggs) == 0 {
		inferred, reason, guide := inferDefaultAggregations(g.key, metrics)
		if reason != "" {
			for _, idx := range g.dmlIndices {
				diags[idx].addReason("needs_aggregation_choice", reason, guide)
			}
			return
		}
		aggs = inferred
	}

	g.emittedIdx = len(*emitted)
	g.hasEmitted = true
	*emitted = append(*emitted, AggregationRule{
		Metric:       g.key.metric,
		MatchType:    wireMatchType(g.key.matchType),
		DropLabels:   g.dropLabels,
		Aggregations: aggs,
	})
	*emittedGroups = append(*emittedGroups, g)

	for _, idx := range g.dmlIndices {
		if hasObservedHistogram && allRules[idx].Label == "le" {
			diags[idx].addReason(
				"warning",
				"le_dropped_on_histogram",
				"Dropping the le bucket label on a histogram breaks histogram_quantile() queries.",
			)
		}
	}
}

func resolveExplicitAggregations(indices []int, allRules []rules.Rule) ([]string, string) {
	var first []string
	var firstCanon string
	for _, idx := range indices {
		raw := allRules[idx].Aggregations
		if len(raw) == 0 {
			continue
		}
		dedup := make([]string, 0, len(raw))
		for _, a := range raw {
			if !rules.IsValidAggregation(a) {
				return nil, "invalid_aggregation"
			}
			if !slices.Contains(dedup, a) {
				dedup = append(dedup, a)
			}
		}
		canonSlice := slices.Clone(dedup)
		slices.Sort(canonSlice)
		canon := strings.Join(canonSlice, ",")
		if first == nil {
			first = dedup
			firstCanon = canon
		} else if canon != firstCanon {
			return nil, "conflicting_aggregations"
		}
	}
	return first, ""
}

func inferDefaultAggregations(key amRuleKey, metrics []observedMetric) (aggs []string, reason string, guide string) {
	wireMT := wireMatchType(key.matchType)
	var matched []*observedMetric
	for i := range metrics {
		if matchMetricName(metrics[i].name, key.metric, wireMT) {
			matched = append(matched, &metrics[i])
		}
	}
	if len(matched) == 0 {
		return nil, "unknown_metric_type", "No observed metric matches this rule yet; select explicit aggregations to emit an Adaptive Metrics rule."
	}

	firstType := matched[0].mtype
	for _, m := range matched {
		if m.mtype != firstType {
			return nil, "mixed_metric_types", "This prefix or suffix rule matches metrics of different types; select explicit aggregations to emit an Adaptive Metrics rule."
		}
	}

	switch firstType {
	case pipeline.MetricTypeCounter:
		return []string{"sum:counter"}, "", ""
	case pipeline.MetricTypeGauge:
		return []string{"sum", "count"}, "", ""
	case pipeline.MetricTypeHistogram:
		return []string{"sum:counter"}, "", ""
	case pipeline.MetricTypeGaugeHistogram:
		return []string{"sum"}, "", ""
	case pipeline.MetricTypeSummary:
		for _, m := range matched {
			if m.hasQuantileLabel || (!strings.HasSuffix(m.name, "_sum") && !strings.HasSuffix(m.name, "_count")) {
				return nil, "summary_quantile_series", "Summary quantile series require explicit aggregation selection; _sum and _count series default to sum:counter."
			}
		}
		return []string{"sum:counter"}, "", ""
	default:
		return nil, "unsupported_metric_type", "Metrics of type info, stateset, or unknown require explicit aggregation selection."
	}
}

func wireMatchType(irMatchType string) string {
	switch irMatchType {
	case rules.MatchPrefix, rules.MatchSuffix:
		return irMatchType
	default:
		return ""
	}
}

func matchMetricName(name, pattern, wireMatchType string) bool {
	switch wireMatchType {
	case "":
		return name == pattern
	case rules.MatchPrefix:
		return strings.HasPrefix(name, pattern)
	case rules.MatchSuffix:
		return strings.HasSuffix(name, pattern)
	default:
		return false
	}
}

func computeAMProjection(
	metrics []observedMetric,
	hasAnyDPM bool,
	emitted []AggregationRule,
	emittedGroups []*amRuleGroup,
	collapsedByMetric map[uint32]map[*amRuleGroup]int64,
	includedDPM float64,
) (AMProjection, AMBaseline) {
	baseline := AMBaseline{UnchangedIDs: make(map[uint32]struct{})}
	if len(metrics) == 0 {
		return AMProjection{}, baseline
	}

	var totalSeries int64
	var totalDPM float64

	for i := range metrics {
		m := &metrics[i]
		eIdx := matchSpecificityRuleIndex(m.name, emitted)

		var storedSeries int64
		var storedDPM float64

		switch {
		case eIdx >= 0 && emitted[eIdx].Drop:
			storedSeries = 0
			storedDPM = 0.0
		case eIdx >= 0 && len(emitted[eIdx].DropLabels) > 0:
			groups := collapsedByMetric[m.id][emittedGroups[eIdx]]
			storedSeries = groups * int64(len(emitted[eIdx].Aggregations))
			storedDPM = float64(storedSeries) * 1.0
		default:
			storedSeries = m.activeSeries
			if m.estimatedDPM != nil {
				storedDPM = *m.estimatedDPM
			}
			baseline.UnchangedIDs[m.id] = struct{}{}
		}
		if _, unchanged := baseline.UnchangedIDs[m.id]; !unchanged {
			baseline.MatchedDPM += storedDPM
		}

		totalSeries += storedSeries
		totalDPM += storedDPM
	}

	if !hasAnyDPM {
		return AMProjection{
			ProjectedSeries: totalSeries,
			ProjectedDPM:    nil,
			BillableEquiv:   float64(totalSeries),
		}, baseline
	}

	inc := normaliseIncludedDPM(includedDPM)
	dpmOut := totalDPM
	return AMProjection{
		ProjectedSeries: totalSeries,
		ProjectedDPM:    &dpmOut,
		BillableEquiv:   math.Max(float64(totalSeries), dpmOut/inc),
	}, baseline
}

// AdaptiveProjectionRisk explains why a metric should not count towards a
// combined estimate, even when an explicit aggregation renders successfully.
// Dropping a whole metric does not require interpreting its sample type.
func AdaptiveProjectionRisk(name string, mtype pipeline.MetricType, nativeHistogram bool, emitted []AggregationRule) string {
	i := matchSpecificityRuleIndex(name, emitted)
	if i < 0 || emitted[i].Drop || len(emitted[i].DropLabels) == 0 {
		return ""
	}
	if nativeHistogram {
		return "native_histogram_aggregation"
	}
	switch mtype {
	case pipeline.MetricTypeUnknown, pipeline.MetricTypeInfo, pipeline.MetricTypeStateset:
		return "ambiguous_metric_type"
	case pipeline.MetricTypeHistogram, pipeline.MetricTypeGaugeHistogram:
		if slices.Contains(emitted[i].DropLabels, "le") {
			return "histogram_bucket_label_removed"
		}
	case pipeline.MetricTypeSummary:
		if slices.Contains(emitted[i].DropLabels, "quantile") {
			return "summary_quantile_label_removed"
		}
	}
	return ""
}

func matchSpecificityRuleIndex(metricName string, emitted []AggregationRule) int {
	for i := range emitted {
		if emitted[i].MatchType == "" && emitted[i].Metric == metricName {
			return i
		}
	}
	for i := range emitted {
		if emitted[i].MatchType != "" && matchMetricName(metricName, emitted[i].Metric, emitted[i].MatchType) {
			return i
		}
	}
	return -1
}

func hashSeriesWithoutLabels(
	seed maphash.Seed,
	lbls []pipeline.LabelPair,
	dropLabels []string,
	buf []byte,
	scratch []pipeline.LabelPair,
) (uint64, []byte, []pipeline.LabelPair) {
	buf = buf[:0]
	sorted := true
	var prevName string
	hasPrev := false

	if len(dropLabels) == 1 {
		drop0 := dropLabels[0]
		for i := range lbls {
			lp := lbls[i]
			if lp.Name == drop0 {
				continue
			}
			if hasPrev && lp.Name < prevName {
				sorted = false
				break
			}
			prevName = lp.Name
			hasPrev = true
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(lp.Name))) //nolint:gosec // Prometheus label lengths fit in uint32
			buf = append(buf, lp.Name...)
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(lp.Value))) //nolint:gosec // Prometheus label lengths fit in uint32
			buf = append(buf, lp.Value...)
		}
	} else {
		for i := range lbls {
			lp := lbls[i]
			if slices.Contains(dropLabels, lp.Name) {
				continue
			}
			if hasPrev && lp.Name < prevName {
				sorted = false
				break
			}
			prevName = lp.Name
			hasPrev = true
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(lp.Name))) //nolint:gosec // Prometheus label lengths fit in uint32
			buf = append(buf, lp.Name...)
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(lp.Value))) //nolint:gosec // Prometheus label lengths fit in uint32
			buf = append(buf, lp.Value...)
		}
	}

	if !sorted {
		s := scratch[:0]
		for _, lp := range lbls {
			if slices.Contains(dropLabels, lp.Name) {
				continue
			}
			s = append(s, lp)
		}
		slices.SortFunc(s, func(a, b pipeline.LabelPair) int {
			return cmp.Compare(a.Name, b.Name)
		})
		scratch = s
		buf = buf[:0]
		for _, lp := range s {
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(lp.Name))) //nolint:gosec // Prometheus label lengths fit in uint32
			buf = append(buf, lp.Name...)
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(lp.Value))) //nolint:gosec // Prometheus label lengths fit in uint32
			buf = append(buf, lp.Value...)
		}
	}

	return maphash.Bytes(seed, buf), buf, scratch
}

func normaliseIncludedDPM(v float64) float64 {
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return config.DefaultIncludedDPM
	}
	return v
}
