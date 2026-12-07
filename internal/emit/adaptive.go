// SPDX-License-Identifier: Apache-2.0

package emit

import (
	"cmp"
	"encoding/binary"
	"hash/maphash"
	"math"
	"slices"
	"strings"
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
			if r.TargetLabel == rules.MetricNameLabel || strings.Contains(r.TargetLabel, "$") {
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

	var collapsedByMetric map[uint32]map[*amRuleGroup]map[uint64]struct{}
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

func streamSeriesForDMLGroups(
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
			fp := hashSeriesWithoutLabels(&h, seed, labels, g.dropLabels, &scratch)
			set[fp] = struct{}{}
		}
		return true
	})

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
	collapsedByMetric map[uint32]map[*amRuleGroup]map[uint64]struct{},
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
			groups := int64(len(collapsedByMetric[m.id][emittedGroups[eIdx]]))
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

func normaliseIncludedDPM(v float64) float64 {
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return config.DefaultIncludedDPM
	}
	return v
}
