// SPDX-License-Identifier: Apache-2.0

package emit

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/maphash"
	"math"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

// The serial reference below is the single-goroutine pass EmitAdaptiveMetricsWithBaseline
// ran before #142, kept verbatim as the oracle the sharded + filtered pass must match
// byte-for-byte.

func emitAdaptiveMetricsSerialReference(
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
		collapsedSets := streamSeriesForDMLGroupsSerialRef(cat, activeDMLGroups, &metrics, metricByID)
		collapsedByMetric = make(map[uint32]map[*amRuleGroup]int64, len(collapsedSets))
		for mid, perGroup := range collapsedSets {
			counts := make(map[*amRuleGroup]int64, len(perGroup))
			for g, set := range perGroup {
				counts[g] = int64(len(set))
			}
			collapsedByMetric[mid] = counts
		}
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

func streamSeriesForDMLGroupsSerialRef(
	cat rules.CatalogueReader,
	activeDMLGroups []*amRuleGroup,
	metrics *[]observedMetric,
	metricByID map[uint32]int,
) map[uint32]map[*amRuleGroup]map[uint64]struct{} {
	if metricByID == nil {
		metricByID = make(map[uint32]int)
	}
	seed := maphash.MakeSeed()
	collapsed := make(map[uint32]map[*amRuleGroup]map[uint64]struct{})
	var (
		h       maphash.Hash
		scratch []pipeline.LabelPair
		matched []*amRuleGroup
	)

	cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, _ []uint32) bool {
		idx, ok := metricByID[metricID]
		if !ok {
			idx = len(*metrics)
			metricByID[metricID] = idx
			*metrics = append(*metrics, observedMetric{
				id:             metricID,
				name:           metricName,
				mtype:          pipeline.MetricTypeUnknown,
				fromSeriesOnly: true,
			})
		}
		m := &(*metrics)[idx]
		if m.fromSeriesOnly {
			m.activeSeries++
		}

		matched = matched[:0]
		for _, g := range activeDMLGroups {
			if matchMetricName(m.name, g.key.metric, wireMatchType(g.key.matchType)) {
				matched = append(matched, g)
			}
		}
		if len(matched) == 0 {
			return true
		}

		if m.mtype == pipeline.MetricTypeSummary && !m.hasQuantileLabel {
			for _, lp := range labels {
				if lp.Name == "quantile" {
					m.hasQuantileLabel = true
					break
				}
			}
		}

		perGroup := collapsed[metricID]
		if perGroup == nil {
			perGroup = make(map[*amRuleGroup]map[uint64]struct{}, len(matched))
			collapsed[metricID] = perGroup
		}
		for _, g := range matched {
			set := perGroup[g]
			if set == nil {
				set = make(map[uint64]struct{})
				perGroup[g] = set
			}
			fp := hashSeriesWithoutLabelsSerialRef(&h, seed, labels, g.dropLabels, &scratch)
			set[fp] = struct{}{}
		}
		return true
	})

	return collapsed
}

func hashSeriesWithoutLabelsSerialRef(
	h *maphash.Hash,
	seed maphash.Seed,
	lbls []pipeline.LabelPair,
	dropLabels []string,
	scratch *[]pipeline.LabelPair,
) uint64 {
	s := (*scratch)[:0]
	sorted := true
	for _, lp := range lbls {
		if slices.Contains(dropLabels, lp.Name) {
			continue
		}
		if len(s) > 0 && lp.Name < s[len(s)-1].Name {
			sorted = false
		}
		s = append(s, lp)
	}
	if !sorted {
		slices.SortFunc(s, func(a, b pipeline.LabelPair) int {
			return cmp.Compare(a.Name, b.Name)
		})
	}
	*scratch = s

	var lenBuf [8]byte
	h.Reset()
	h.SetSeed(seed)
	for _, lp := range s {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(lp.Name)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.WriteString(lp.Name)
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(lp.Value)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.WriteString(lp.Value)
	}
	return h.Sum64()
}

type dmlShardSeries struct {
	metricID   uint32
	metricName string
	labels     []pipeline.LabelPair
}

type dmlFakeMetric struct {
	id           uint32
	name         string
	mtype        pipeline.MetricType
	activeSeries int64
	dpm          *float64
}

type shardedDMLFakeCatalogue struct {
	shards  [][]dmlShardSeries
	metrics []dmlFakeMetric
}

func (f *shardedDMLFakeCatalogue) Generation() uint64 { return 1 }

func (f *shardedDMLFakeCatalogue) IngestDPM(time.Time) (int64, *float64) {
	var n int64
	var dpm float64
	hasDPM := false
	for _, m := range f.metrics {
		n += m.activeSeries
		if m.dpm != nil {
			hasDPM = true
			dpm += *m.dpm
		}
	}
	if !hasDPM {
		return n, nil
	}
	return n, &dpm
}

func (f *shardedDMLFakeCatalogue) VisitSeries(fn func(uint32, string, []pipeline.LabelPair, []uint32) bool) {
	for _, sh := range f.shards {
		for _, s := range sh {
			if !fn(s.metricID, s.metricName, s.labels, nil) {
				return
			}
		}
	}
}

func (f *shardedDMLFakeCatalogue) VisitMetrics(_ time.Time, fn func(uint32, string, pipeline.MetricType, int64, *float64) bool) {
	for _, m := range f.metrics {
		if !fn(m.id, m.name, m.mtype, m.activeSeries, m.dpm) {
			return
		}
	}
}

func (f *shardedDMLFakeCatalogue) NumShards() int { return len(f.shards) }

func (f *shardedDMLFakeCatalogue) VisitShards(next func() (int, bool), fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool) {
	for {
		shard, ok := next()
		if !ok {
			return
		}
		for _, s := range f.shards[shard] {
			if !fn(shard, s.metricID, s.metricName, s.labels, nil) {
				return
			}
		}
	}
}

// filteredShardedDMLFakeCatalogue wraps shardedDMLFakeCatalogue and also
// implements filteredShardedCatalogueReader so randomised tests cover both
// the unfiltered VisitShards path and the VisitShardsFiltered skip path.
type filteredShardedDMLFakeCatalogue struct {
	*shardedDMLFakeCatalogue
}

func (f *filteredShardedDMLFakeCatalogue) VisitShardsFiltered(
	next func() (int, bool),
	skipFlat []bool,
	skipSparse map[uint32]struct{},
	fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool,
) {
	skipFlatLen := uint32(len(skipFlat)) //nolint:gosec // bounded by test metric IDs
	for {
		shard, ok := next()
		if !ok {
			return
		}
		for _, s := range f.shards[shard] {
			if s.metricID < skipFlatLen {
				if skipFlat[s.metricID] {
					continue
				}
			} else if skipSparse != nil {
				if _, skipped := skipSparse[s.metricID]; skipped {
					continue
				}
			}
			if !fn(shard, s.metricID, s.metricName, s.labels, nil) {
				return
			}
		}
	}
}

var (
	dmlTestMetricSpecs = []struct {
		id             uint32
		name           string
		mtype          pipeline.MetricType
		fromSeriesOnly bool
	}{
		{1, "svc_http_requests_total", pipeline.MetricTypeCounter, false},
		{2, "svc_grpc_requests_total", pipeline.MetricTypeCounter, false},
		{3, "svc_queue_depth", pipeline.MetricTypeGauge, false},
		{4, "svc_latency_bucket", pipeline.MetricTypeHistogram, false},
		{5, "svc_summary_sum", pipeline.MetricTypeSummary, false},
		{6, "svc_summary_quant", pipeline.MetricTypeSummary, false},
		{7, "debug_events_total", pipeline.MetricTypeCounter, false},
		{8, "build_info", pipeline.MetricTypeInfo, false},
		{70_000, "sparse_metric_total", pipeline.MetricTypeCounter, false},
		{70_001, "sparse_unmatched_gauge", pipeline.MetricTypeGauge, false},
		{99, "svc_series_only_total", pipeline.MetricTypeUnknown, true},
		{70_002, "orphan_series_only", pipeline.MetricTypeUnknown, true},
	}
	dmlTestLabels = []string{"a", "b", "c", "pod"}
	dmlTestValues = []string{"v1", "v2", "v3"}
)

func randomShardedDMLCatalogue(rng *rand.Rand, maxSeries int) *shardedDMLFakeCatalogue {
	f := &shardedDMLFakeCatalogue{shards: make([][]dmlShardSeries, 16)}
	counts := make(map[uint32]int64)
	seen := make(map[string]bool)

	n := 1 + rng.IntN(maxSeries)
	for range n {
		spec := dmlTestMetricSpecs[rng.IntN(len(dmlTestMetricSpecs))]
		lbls := []pipeline.LabelPair{{Name: "__name__", Value: spec.name}}
		for _, ln := range dmlTestLabels {
			if rng.IntN(3) != 0 {
				lbls = append(lbls, pipeline.LabelPair{Name: ln, Value: dmlTestValues[rng.IntN(len(dmlTestValues))]})
			}
		}
		if spec.name == "svc_summary_quant" && rng.IntN(4) == 0 {
			lbls = append(lbls, pipeline.LabelPair{Name: "quantile", Value: "0.99"})
		}
		if spec.mtype == pipeline.MetricTypeHistogram {
			lbls = append(lbls, pipeline.LabelPair{Name: "le", Value: dmlTestValues[rng.IntN(len(dmlTestValues))]})
		}

		// Canonical dedup key before optionally shuffling label order.
		canon := slices.Clone(lbls)
		slices.SortFunc(canon, func(a, b pipeline.LabelPair) int { return cmp.Compare(a.Name, b.Name) })
		var key strings.Builder
		for _, lp := range canon {
			key.WriteString(lp.Name + "=" + lp.Value + ";")
		}
		if seen[key.String()] {
			continue
		}
		seen[key.String()] = true

		// Shuffle some series' label order to exercise the unsorted hashing fallback.
		if rng.IntN(5) == 0 {
			rng.Shuffle(len(lbls), func(i, j int) { lbls[i], lbls[j] = lbls[j], lbls[i] })
		} else {
			lbls = canon
		}

		shard := rng.IntN(len(f.shards))
		f.shards[shard] = append(f.shards[shard], dmlShardSeries{
			metricID:   spec.id,
			metricName: spec.name,
			labels:     lbls,
		})
		counts[spec.id]++
	}

	withDPM := rng.IntN(4) != 0
	for _, spec := range dmlTestMetricSpecs {
		if spec.fromSeriesOnly {
			continue
		}
		c := counts[spec.id]
		if c == 0 && rng.IntN(2) == 0 {
			continue
		}
		var dpm *float64
		if withDPM {
			v := float64(c)*2.5 + float64(spec.id%5)*0.1
			dpm = &v
		}
		f.metrics = append(f.metrics, dmlFakeMetric{
			id:           spec.id,
			name:         spec.name,
			mtype:        spec.mtype,
			activeSeries: c,
			dpm:          dpm,
		})
	}
	return f
}

func randomDMLRuleSet(rng *rand.Rand) rules.RuleSet {
	templates := []rules.Rule{
		{Kind: rules.KindDropMetricLabel, Metric: "svc_http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
		{Kind: rules.KindDropMetricLabel, Metric: "svc_http_requests_total", MatchType: rules.MatchExact, Label: "a"},
		{Kind: rules.KindDropMetricLabel, Metric: "svc_", MatchType: rules.MatchPrefix, Label: "pod"},
		{Kind: rules.KindDropMetricLabel, Metric: "svc_", MatchType: rules.MatchPrefix, Label: "b", Aggregations: []string{"sum", "count"}},
		{Kind: rules.KindDropMetricLabel, Metric: "_total", MatchType: rules.MatchSuffix, Label: "c"},
		{Kind: rules.KindDropMetricLabel, Metric: "svc_latency_bucket", MatchType: rules.MatchExact, Label: "le"},
		{Kind: rules.KindDropMetricLabel, Metric: "svc_summary_sum", MatchType: rules.MatchExact, Label: "pod"},
		{Kind: rules.KindDropMetricLabel, Metric: "svc_summary_quant", MatchType: rules.MatchExact, Label: "pod"},
		{Kind: rules.KindDropMetricLabel, Metric: "sparse_metric_total", MatchType: rules.MatchExact, Label: "a"},
		{Kind: rules.KindDropMetricLabel, Metric: "svc_series_only_total", MatchType: rules.MatchExact, Label: "pod", Aggregations: []string{"sum"}},
		{Kind: rules.KindDropMetric, Metric: "debug_", MatchType: rules.MatchPrefix},
		{Kind: rules.KindDropMetric, Metric: "svc_grpc_requests_total", MatchType: rules.MatchExact},
		{Kind: rules.KindKeepMetrics, Metrics: []string{"svc_http_requests_total"}},
		{Kind: rules.KindDropLabel, Regex: "b"},
	}

	rs := rules.RuleSet{SchemaVersion: rules.SchemaVersion}
	count := 1 + rng.IntN(7)
	hasDML := false
	for i := range count {
		r := templates[rng.IntN(len(templates))]
		r.ID = fmt.Sprintf("r%d", i)
		r.Enabled = rng.IntN(5) != 0
		if r.Kind == rules.KindDropMetricLabel && r.Enabled {
			hasDML = true
		}
		rs.Rules = append(rs.Rules, r)
	}
	if !hasDML {
		r := templates[rng.IntN(10)]
		r.ID = "r-forced-dml"
		r.Enabled = true
		rs.Rules = append(rs.Rules, r)
	}
	return rs
}

type amComparableOutput struct {
	Rules          []AggregationRule    `json:"rules"`
	Expressibility ExpressibilityReport `json:"expressibility"`
	Projection     AMProjection         `json:"projection"`
}

func assertAMOutputsByteIdentical(
	t *testing.T,
	label string,
	gotRules []AggregationRule, gotRep ExpressibilityReport, gotProj AMProjection, gotBase AMBaseline,
	wantRules []AggregationRule, wantRep ExpressibilityReport, wantProj AMProjection, wantBase AMBaseline,
) {
	t.Helper()

	gotJSON, err := json.Marshal(amComparableOutput{Rules: gotRules, Expressibility: gotRep, Projection: gotProj})
	if err != nil {
		t.Fatalf("%s: marshal got: %v", label, err)
	}
	wantJSON, err := json.Marshal(amComparableOutput{Rules: wantRules, Expressibility: wantRep, Projection: wantProj})
	if err != nil {
		t.Fatalf("%s: marshal want: %v", label, err)
	}
	if string(gotJSON) != string(wantJSON) {
		t.Fatalf("%s: JSON output differs from serial reference\ngot:  %s\nwant: %s", label, gotJSON, wantJSON)
	}

	if !reflect.DeepEqual(gotBase.UnchangedIDs, wantBase.UnchangedIDs) {
		t.Fatalf("%s: baseline UnchangedIDs differs: got=%v want=%v", label, gotBase.UnchangedIDs, wantBase.UnchangedIDs)
	}
	if math.Float64bits(gotBase.MatchedDPM) != math.Float64bits(wantBase.MatchedDPM) {
		t.Fatalf("%s: baseline MatchedDPM differs: got=%g want=%g", label, gotBase.MatchedDPM, wantBase.MatchedDPM)
	}

	gotTF, err := EmitTerraform(gotRules, TerraformOptions{})
	if err != nil {
		t.Fatalf("%s: EmitTerraform got: %v", label, err)
	}
	wantTF, err := EmitTerraform(wantRules, TerraformOptions{})
	if err != nil {
		t.Fatalf("%s: EmitTerraform want: %v", label, err)
	}
	if gotTF != wantTF {
		t.Fatalf("%s: Terraform output differs:\ngot:\n%s\nwant:\n%s", label, gotTF, wantTF)
	}
}

// TestEmitAdaptiveMetricsParallelEqualsSerialRandomised verifies that both the
// sharded VisitShards path and the filtered VisitShardsFiltered path produce
// byte-identical JSON, Terraform HCL, AMProjection, and AMBaseline to the
// pre-#142 serial pass across randomised catalogues (including cross-shard
// collapses, sparse metric IDs > 65536, summary quantile detection, unsorted
// labels, and fromSeriesOnly metrics).
func TestEmitAdaptiveMetricsParallelEqualsSerialRandomised(t *testing.T) {
	prev := runtime.GOMAXPROCS(config.PredictMaxWorkers)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	rng := rand.New(rand.NewPCG(142, 1))
	const cases = 300

	var (
		withCollapsed     int
		withFromSeries    int
		withSummaryQuant  int
		withSparseMetrics int
	)

	for c := range cases {
		cat := randomShardedDMLCatalogue(rng, 400)
		rs := randomDMLRuleSet(rng)
		incDPM := 1.0
		if c%3 == 0 {
			incDPM = 0.5
		}

		wantRules, wantRep, wantProj, wantBase := emitAdaptiveMetricsSerialReference(rs, cat, incDPM, now)

		// 1. Sharded (VisitShards) path.
		gotRules, gotRep, gotProj, gotBase := EmitAdaptiveMetricsWithBaseline(rs, cat, incDPM, now)
		assertAMOutputsByteIdentical(t, fmt.Sprintf("case %d (sharded)", c),
			gotRules, gotRep, gotProj, gotBase,
			wantRules, wantRep, wantProj, wantBase,
		)

		// 2. Filtered sharded (VisitShardsFiltered) path.
		fcat := &filteredShardedDMLFakeCatalogue{shardedDMLFakeCatalogue: cat}
		gotFRules, gotFRep, gotFProj, gotFBase := EmitAdaptiveMetricsWithBaseline(rs, fcat, incDPM, now)
		assertAMOutputsByteIdentical(t, fmt.Sprintf("case %d (filtered)", c),
			gotFRules, gotFRep, gotFProj, gotFBase,
			wantRules, wantRep, wantProj, wantBase,
		)

		for _, r := range wantRules {
			if len(r.DropLabels) > 0 {
				withCollapsed++
				break
			}
		}
		for _, item := range wantRep.Items {
			if strings.Contains(item.Reason, "summary_quantile_series") {
				withSummaryQuant++
				break
			}
		}
		for _, m := range cat.metrics {
			if m.id >= maxFlatMetricPlanID {
				withSparseMetrics++
				break
			}
		}
		for _, sh := range cat.shards {
			found := false
			for _, s := range sh {
				if s.metricID == 99 || s.metricID == 70_002 {
					found = true
					break
				}
			}
			if found {
				withFromSeries++
				break
			}
		}
	}

	t.Logf("cases=%d collapsed=%d fromSeriesOnly=%d summaryQuantile=%d sparseID=%d",
		cases, withCollapsed, withFromSeries, withSummaryQuant, withSparseMetrics)
	if withCollapsed < cases/2 || withFromSeries == 0 || withSummaryQuant == 0 || withSparseMetrics == 0 {
		t.Fatalf("corpus too weak: collapsed=%d fromSeriesOnly=%d summaryQuantile=%d sparseID=%d",
			withCollapsed, withFromSeries, withSummaryQuant, withSparseMetrics)
	}
}

// TestEmitAdaptiveMetricsParallelEqualsSerialOnCatalogue checks byte-for-byte
// equivalence against the serial reference on real *catalogue.Catalogue
// instances (exercising Catalogue.VisitShardsFiltered under -race across all
// 16 shards and multiple metric types).
func TestEmitAdaptiveMetricsParallelEqualsSerialOnCatalogue(t *testing.T) {
	prev := runtime.GOMAXPROCS(config.PredictMaxWorkers)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	rng := rand.New(rand.NewPCG(142, 2))

	for c := range 20 {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: 10_000})
		src := randomShardedDMLCatalogue(rng, 500)

		typeByName := make(map[string]pipeline.MetricType, len(dmlTestMetricSpecs))
		for _, sp := range dmlTestMetricSpecs {
			if !sp.fromSeriesOnly {
				typeByName[sp.name] = sp.mtype
			}
		}

		var series []pipeline.SeriesRecord
		metaSent := make(map[string]bool)
		for _, sh := range src.shards {
			for _, s := range sh {
				rec := pipeline.SeriesRecord{
					Labels:         s.labels,
					SampleCount:    1,
					MinTimestampMs: now.UnixMilli(),
					MaxTimestampMs: now.UnixMilli(),
					HasTimestamp:   true,
					HasNonStale:    true,
				}
				if !metaSent[s.metricName] {
					metaSent[s.metricName] = true
					if mt := typeByName[s.metricName]; mt != pipeline.MetricTypeUnknown {
						rec.Metadata = &pipeline.MetricMetadata{FamilyName: s.metricName, Type: mt}
					}
				}
				series = append(series, rec)
			}
		}
		if len(series) > 0 {
			batch := pipeline.EvaluatedBatch{Input: &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now, Series: series}}
			if _, err := cat.Record(context.Background(), batch, pipeline.ForwardResult{Accepted: true}); err != nil {
				t.Fatalf("case %d: Record: %v", c, err)
			}
		}

		for r := range 5 {
			rs := randomDMLRuleSet(rng)
			wantRules, wantRep, wantProj, wantBase := emitAdaptiveMetricsSerialReference(rs, cat, 1.0, now)
			gotRules, gotRep, gotProj, gotBase := EmitAdaptiveMetricsWithBaseline(rs, cat, 1.0, now)
			assertAMOutputsByteIdentical(t, fmt.Sprintf("catalogue case %d/%d", c, r),
				gotRules, gotRep, gotProj, gotBase,
				wantRules, wantRep, wantProj, wantBase,
			)
		}
		cat.Close()
	}
}

type closingShardedDMLCatalogue struct {
	*shardedDMLFakeCatalogue
}

func (f closingShardedDMLCatalogue) VisitShards(next func() (int, bool), fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool) {
	shard, ok := next()
	if !ok {
		return
	}
	for _, s := range f.shards[shard] {
		if !fn(shard, s.metricID, s.metricName, s.labels, nil) {
			return
		}
	}
}

// TestEmitAdaptiveMetricsReturnsWhenVisitEndsEarly checks that a pass whose
// sharded visit stops before every shard was taken (e.g. catalogue closed
// mid-pass) still returns promptly without deadlocking.
func TestEmitAdaptiveMetricsReturnsWhenVisitEndsEarly(t *testing.T) {
	prev := runtime.GOMAXPROCS(config.PredictMaxWorkers)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	src := randomShardedDMLCatalogue(rand.New(rand.NewPCG(142, 3)), 300)
	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{ID: "r1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "svc_", MatchType: rules.MatchPrefix, Label: "pod", Aggregations: []string{"sum"}},
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		EmitAdaptiveMetrics(rs, closingShardedDMLCatalogue{src}, 1.0, now)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("EmitAdaptiveMetrics did not return after sharded visit ended early")
	}
}

// TestDMLFPSetZeroAndGrowth exercises the sentinel fingerprint value 0,
// duplicates, table growth across several doublings, and merging across sets.
func TestDMLFPSetZeroAndGrowth(t *testing.T) {
	var a, b dmlFPSet
	if a.len() != 0 {
		t.Fatalf("empty len = %d, want 0", a.len())
	}

	a.insert(0)
	a.insert(0)
	if a.len() != 1 {
		t.Fatalf("after inserting 0 twice: len = %d, want 1", a.len())
	}

	for i := uint64(1); i <= 200; i++ {
		a.insert(i * 0x9e3779b97f4a7c15)
		a.insert(i * 0x9e3779b97f4a7c15) // duplicate
	}
	if a.len() != 201 {
		t.Fatalf("after 200 non-zero + 0: len = %d, want 201", a.len())
	}

	b.insert(0)
	for i := uint64(101); i <= 300; i++ {
		b.insert(i * 0x9e3779b97f4a7c15)
	}
	a.mergeFrom(&b)
	if a.len() != 301 {
		t.Fatalf("after merge: len = %d, want 301", a.len())
	}

	// Merge a set containing only 0 into an empty set.
	var onlyZero, dst dmlFPSet
	onlyZero.insert(0)
	dst.mergeFrom(&onlyZero)
	if dst.len() != 1 {
		t.Fatalf("merge of zero-only set: len = %d, want 1", dst.len())
	}
}
