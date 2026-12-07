// SPDX-License-Identifier: Apache-2.0

package snapshot_test

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/snapshot"
)

// eqNow is the fixed clock every prediction in this file runs at: 70 s after
// the first ingest, so every per-metric DPM (samples / 7/6 minutes) is
// inexact and the totals depend on the order of their terms.
var eqNow = t0.Add(70 * time.Second)

const eqIncludedDPM = 1.0

// richSource builds the source catalogue for the prediction-equivalence test:
// drops, keep and series filters, a replace with captures, label drops that
// collapse series, a name cleared by a dynamic replace, native histograms, a
// summary with quantiles, a base family with metadata beside a _total metric
// without any, a metric whose last series went stale while its DPM ring is
// non-zero, and a cap_reached overflow with a metric that has only overflow
// samples. Its series cap is exactly the series it records before the
// overflow, so the overflow batch is refused; it returns that cap.
//
// The http_requests_total series are not the full product of their label
// values (POST never returns 500, and p2 never serves /b), so a load that
// keeps only per-label marginals cannot rebuild them.
func richSource(tb testing.TB) (*catalogue.Catalogue, int) {
	tb.Helper()
	prw2 := pipeline.ProtocolPRW2

	var http []pipeline.SeriesRecord
	for _, inst := range []string{"192.0.2.10:9100", "192.0.2.11:9100"} {
		for _, method := range []string{"GET", "POST"} {
			for _, path := range []string{"/a", "/b"} {
				for _, pod := range []string{"p1", "p2"} {
					for _, status := range []string{"200", "500"} {
						if (method == "POST" && status == "500") || (pod == "p2" && path == "/b") {
							continue
						}
						r := ser("http_requests_total", "instance", inst, "job", "api", "method", method, "path", path, "pod", pod, "status", status)
						http = append(http, meta(r, pipeline.MetricTypeCounter, "Total requests.", ""))
					}
				}
			}
		}
	}
	batch1 := slices.Clone(http)
	for _, q := range []string{"q1", "q2", "q3"} {
		batch1 = append(batch1, meta(ser("jobs", "job", "worker", "queue", q), pipeline.MetricTypeGauge, "x", ""))
	}
	for _, q := range []string{"q1", "q2"} {
		batch1 = append(batch1, ser("jobs_total", "job", "worker", "queue", q)) // no metadata
	}
	for _, inst := range []string{"192.0.2.10:9100", "192.0.2.11:9100"} {
		for s := range 5 {
			batch1 = append(batch1, meta(ser("debug_cache_entries", "instance", inst, "shard", fmt.Sprintf("s%d", s)), pipeline.MetricTypeGauge, "Cache entries.", ""))
		}
		batch1 = append(batch1, ser("debug_tmp_bytes", "instance", inst))
		h := meta(ser("request_latency_seconds", "instance", inst, "job", "api"), pipeline.MetricTypeHistogram, "Latency.", "seconds")
		h.SampleCount, h.HistogramCount = 0, 1
		batch1 = append(batch1, h)
		for _, q := range []string{"0.5", "0.9", "0.99"} {
			batch1 = append(batch1, meta(ser("rpc_duration_seconds", "instance", inst, "quantile", q), pipeline.MetricTypeSummary, "RPC latency.", "seconds"))
		}
		batch1 = append(batch1, ser("rpc_duration_seconds_sum", "instance", inst), ser("rpc_duration_seconds_count", "instance", inst))
	}
	batch1 = append(batch1, ser("stale_metric", "instance", "198.51.100.7:9100"))
	seriesCap := len(batch1)
	cat := newCat(tb, catOpts{maxSeries: seriesCap})
	recordAt(tb, cat, prw2, t0, batch1...)

	// Later batches give the metrics different DPM.
	var again []pipeline.SeriesRecord
	for i, r := range http {
		if i%3 == 0 {
			r.SampleCount = uint32(i%7 + 2) //nolint:gosec // < 9
			again = append(again, r)
		}
	}
	recordAt(tb, cat, prw2, t0.Add(20*time.Second), again...)
	j := ser("jobs", "job", "worker", "queue", "q2")
	j.SampleCount = 7
	recordAt(tb, cat, prw2, t0.Add(40*time.Second), j)

	// At the cap: a metric whose series all overflow, and one more series of
	// a captured metric.
	recordAt(tb, cat, prw2, t0.Add(45*time.Second),
		ser("overflow_only_total", "instance", "203.0.113.5:9100", "id", "1"),
		ser("overflow_only_total", "instance", "203.0.113.5:9100", "id", "2"),
		meta(ser("http_requests_total", "instance", "192.0.2.12:9100", "job", "api", "method", "GET", "path", "/a", "pod", "p3", "status", "200"),
			pipeline.MetricTypeCounter, "Total requests.", ""),
	)

	// The last series of stale_metric receives a staleness marker: the metric
	// keeps its DPM ring, so it stays in the table with no series.
	st := ser("stale_metric", "instance", "198.51.100.7:9100")
	st.LastIsStale = true
	recordAt(tb, cat, prw2, t0.Add(50*time.Second), st)

	sum := cat.Summary(eqNow)
	if !sum.CapReached || sum.CapturedSeries != int64(seriesCap-1) {
		tb.Fatalf("fixture: cap reached %v, captured %d, want true and %d", sum.CapReached, sum.CapturedSeries, seriesCap-1)
	}
	found := map[string]int64{}
	for _, m := range cat.Metrics(eqNow) {
		found[m.Name] = m.ActiveSeries
	}
	for _, name := range []string{"stale_metric", "overflow_only_total"} {
		if n, ok := found[name]; !ok || n != 0 {
			tb.Fatalf("fixture: %s has %d series (present %v), want a metric with none", name, n, ok)
		}
	}
	return cat, seriesCap
}

// scrapeSource is a workspace fed by one exposition scrape: DPM is unknown.
func scrapeSource(tb testing.TB) *catalogue.Catalogue {
	tb.Helper()
	cat := newCat(tb, catOpts{})
	eval := pipeline.Batch{
		Protocol:   pipeline.ProtocolExposition,
		ReceivedAt: t0,
		Series: []pipeline.SeriesRecord{
			ser("up", "instance", "192.0.2.20:9100", "job", "node"),
			ser("up", "instance", "192.0.2.21:9100", "job", "node"),
			ser("node_cpu_seconds_total", "cpu", "0", "instance", "192.0.2.20:9100", "mode", "idle"),
			ser("node_cpu_seconds_total", "cpu", "0", "instance", "192.0.2.20:9100", "mode", "user"),
			ser("node_cpu_seconds_total", "cpu", "1", "instance", "192.0.2.20:9100", "mode", "idle"),
		},
		Metadata: []pipeline.MetricMetadata{
			{FamilyName: "up", Type: pipeline.MetricTypeGauge, Help: "Target up."},
			{FamilyName: "node_cpu_seconds", Type: pipeline.MetricTypeCounter, Help: "CPU seconds.", Unit: "seconds"},
		},
	}
	recordAt(tb, cat, pipeline.ProtocolExposition, t0, eval.Series...)
	if _, dpm := cat.IngestDPM(eqNow); dpm != nil {
		tb.Fatalf("fixture: single scrape has DPM %v, want nil", *dpm)
	}
	return cat
}

func strp(s string) *string { return &s }

// ruleCase is one rule set of the battery. orderSafe is false for rule sets
// that move series between source metrics or collapse series mutated by
// different rules, where Predict's per-metric attribution follows visit order
// (docs/design.md Section 15).
type ruleCase struct {
	name      string
	orderSafe bool
	rs        rules.RuleSet
}

func rs(rr ...rules.Rule) rules.RuleSet {
	return rules.RuleSet{SchemaVersion: rules.SchemaVersion, Rules: append([]rules.Rule{}, rr...)}
}

func battery() []ruleCase {
	dropLabelPod := rules.Rule{ID: "drop-pod", Kind: rules.KindDropLabel, Enabled: true, Regex: "pod"}
	return []ruleCase{
		{"none", true, rs()},
		{"drop_metric", true, rs(
			rules.Rule{ID: "drop-tmp", Kind: rules.KindDropMetric, Enabled: true, MatchType: rules.MatchExact, Metric: "debug_tmp_bytes"},
			rules.Rule{ID: "drop-debug", Kind: rules.KindDropMetric, Enabled: true, MatchType: rules.MatchPrefix, Metric: "debug_"},
			rules.Rule{ID: "drop-rpc-parts", Kind: rules.KindDropMetric, Enabled: true, MatchType: rules.MatchRegex, Metric: "rpc_duration_seconds_(sum|count)"},
		)},
		{"keep_metrics", true, rs(
			rules.Rule{ID: "keep", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"http_requests_total", "jobs", "request_latency_seconds", "up"}},
		)},
		{"series_filters", true, rs(
			rules.Rule{ID: "drop-5xx", Kind: rules.KindDropSeries, Enabled: true, Label: "status", Regex: "5.."},
			rules.Rule{ID: "keep-jobs", Kind: rules.KindKeepSeries, Enabled: true, Label: "job", Regex: "api|worker|node"},
		)},
		{"drop_label_collapse", true, rs(dropLabelPod)},
		{"keep_labels_collapse", true, rs(
			rules.Rule{ID: "keep-few", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|job|status|quantile"},
		)},
		{"replace_capture", true, rs(
			rules.Rule{ID: "host", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"instance"}, Regex: "(.*):.*", TargetLabel: "host", Replacement: strp("$1")},
		)},
		{"cleared_name", true, rs(
			rules.Rule{ID: "clear-cache", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "debug_cache_entries(_x)?", TargetLabel: "__name__", Replacement: strp("$1")},
		)},
		{"drop_metric_label", true, rs(
			rules.Rule{ID: "dml-pod", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "http_requests_total", MatchType: rules.MatchExact, Label: "pod", Aggregations: []string{"sum:counter"}},
		)},
		{"merge_metrics", false, rs(
			rules.Rule{ID: "merge-jobs", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "jobs(_total)?", TargetLabel: "__name__", Replacement: strp("jobs_all")},
		)},
		{"two_rule_collapse", false, rs(
			dropLabelPod,
			rules.Rule{ID: "flatten-path", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"path"}, Regex: ".*", TargetLabel: "path", Replacement: strp("x")},
		)},
		{"combined", false, rs(
			rules.Rule{ID: "drop-debug", Kind: rules.KindDropMetric, Enabled: true, MatchType: rules.MatchPrefix, Metric: "debug_"},
			rules.Rule{ID: "drop-5xx", Kind: rules.KindDropSeries, Enabled: true, Label: "status", Regex: "5.."},
			dropLabelPod,
			rules.Rule{ID: "host", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"instance"}, Regex: "(.*):.*", TargetLabel: "host", Replacement: strp("$1")},
			rules.Rule{ID: "dml-instance", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "rpc_duration_seconds", MatchType: rules.MatchPrefix, Label: "instance"},
			rules.Rule{ID: "merge-jobs", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "jobs(_total)?", TargetLabel: "__name__", Replacement: strp("jobs_all")},
		)},
	}
}

// sideView is everything a reviewer sees for one catalogue and rule set.
type sideView struct {
	pred     rules.Prediction
	byName   map[string]rules.MetricPrediction
	alloy    string
	otel     string
	tf       string
	am       []emit.AggregationRule
	report   emit.ExpressibilityReport
	proj     emit.AMProjection
	markdown string
}

func computeSide(tb testing.TB, cat *catalogue.Catalogue, set rules.RuleSet, includedDPM float64) sideView {
	tb.Helper()
	pred, err := rules.Predict(cat, set, includedDPM, eqNow, nil)
	if err != nil {
		tb.Fatalf("Predict: %v", err)
	}
	v := sideView{pred: pred, byName: map[string]rules.MetricPrediction{}}
	for _, mp := range pred.Metrics {
		v.byName[mp.MetricName] = mp
	}
	if v.alloy, err = emit.EmitAlloy(set, emit.AlloyOptions{}); err != nil {
		tb.Fatalf("EmitAlloy: %v", err)
	}
	otel, err := emit.EmitOTel(set, emit.OTelOptions{})
	if err != nil {
		tb.Fatalf("EmitOTel: %v", err)
	}
	v.otel = otel.Content + "\n" + strings.Join(otel.ProcessorNames, ",") + "\n" + fmt.Sprint(otel.Expressibility)
	v.am, v.report, v.proj = emit.EmitAdaptiveMetrics(set, cat, includedDPM, eqNow)
	if v.tf, err = emit.EmitTerraform(v.am, emit.TerraformOptions{}); err != nil {
		tb.Fatalf("EmitTerraform: %v", err)
	}
	v.markdown = summaryMarkdown(cat, pred, set, v, includedDPM)
	return v
}

// summaryMarkdown renders the Markdown change summary as the summary route
// does, without the live #19 overflow list, which a frozen catalogue does
// not report by design (compared separately).
func summaryMarkdown(cat *catalogue.Catalogue, pred rules.Prediction, set rules.RuleSet, v sideView, includedDPM float64) string {
	s := cat.Summary(eqNow)
	snaps := cat.Metrics(eqNow)
	var total int64
	for _, m := range snaps {
		total += m.ActiveSeries
	}
	rows := make([]emit.SummaryMetricRow, 0, len(snaps))
	for _, m := range snaps {
		var pct float64
		if total > 0 {
			pct = float64(m.ActiveSeries) / float64(total) * 100
		}
		rows = append(rows, emit.SummaryMetricRow{
			Name: m.Name, Type: m.Type.String(), ActiveSeries: m.ActiveSeries,
			AfterSeries: pred.Metrics[m.MetricID].AfterSeries, PercentOfTotal: pct, EstimatedDPM: m.EstimatedDPM,
		})
	}
	slices.SortFunc(rows, func(a, b emit.SummaryMetricRow) int {
		if c := cmp.Compare(b.ActiveSeries, a.ActiveSeries); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	if len(rows) > 20 {
		rows = rows[:20]
	}
	return emit.EmitSummary(emit.SummaryInput{
		GeneratedAt:             eqNow,
		ActiveWindow:            s.ActiveWindow,
		IncludedDPM:             includedDPM,
		CapturedSeries:          s.CapturedSeries,
		OverflowEstimatedSeries: s.OverflowEstimatedSeries,
		CapReached:              s.CapReached,
		CapReason:               s.CapReason,
		MetricCount:             s.MetricCount,
		BaselineSeries:          pred.BeforeSeries,
		BaselineDPM:             s.EstimatedDPM,
		BaselineBillableEquiv:   pred.BeforeBillableEquiv,
		AlloyAfterSeries:        pred.AfterSeries,
		AlloyReductionPercent:   pred.ReductionPercent,
		AlloyProjectedDPM:       pred.AlloyProjectedDPM,
		AlloyBillableEquiv:      pred.AlloyBillableEquiv,
		AMProjection:            v.proj,
		TopMetrics:              rows,
		CollisionWarnings:       pred.CollisionWarnings,
		Expressibility:          v.report,
	}, set, v.alloy, v.am)
}

func sameF(a, b float64) bool { return math.Float64bits(a) == math.Float64bits(b) }

func sameFP(a, b *float64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return sameF(*a, *b)
}

func fp(p *float64) string {
	if p == nil {
		return "nil"
	}
	return fmt.Sprint(*p)
}

// diffSides lists every difference between the source and the import that
// Section 15 says must not differ: exact fields on every rule set, and the
// order-dependent ones exactly when orderSafe, by their totals otherwise.
func diffSides(src, imp sideView, orderSafe bool) []string {
	var d []string
	add := func(format string, args ...any) { d = append(d, fmt.Sprintf(format, args...)) }
	a, b := src.pred, imp.pred
	if a.BeforeSeries != b.BeforeSeries {
		add("before_series %d != %d", a.BeforeSeries, b.BeforeSeries)
	}
	if a.DroppedSeries != b.DroppedSeries {
		add("dropped_series %d != %d", a.DroppedSeries, b.DroppedSeries)
	}
	if a.CollapsedSeries != b.CollapsedSeries {
		add("collapsed_series %d != %d", a.CollapsedSeries, b.CollapsedSeries)
	}
	if a.AfterSeries != b.AfterSeries {
		add("after_series %d != %d", a.AfterSeries, b.AfterSeries)
	}
	if !sameF(a.ReductionPercent, b.ReductionPercent) {
		add("reduction_percent %v != %v", a.ReductionPercent, b.ReductionPercent)
	}
	if !sameF(a.BeforeBillableEquiv, b.BeforeBillableEquiv) {
		add("before_billable_series_equiv %v != %v", a.BeforeBillableEquiv, b.BeforeBillableEquiv)
	}
	if !sameFP(a.AlloyProjectedDPM, b.AlloyProjectedDPM) {
		add("alloy_projected_dpm %s != %s", fp(a.AlloyProjectedDPM), fp(b.AlloyProjectedDPM))
	}
	if !sameF(a.AlloyBillableEquiv, b.AlloyBillableEquiv) {
		add("alloy_billable_series_equiv %v != %v", a.AlloyBillableEquiv, b.AlloyBillableEquiv)
	}
	if !maps.Equal(a.DroppedByRule, b.DroppedByRule) {
		add("dropped_by_rule %v != %v", a.DroppedByRule, b.DroppedByRule)
	}
	if a.ClearedNameWarnings != b.ClearedNameWarnings || !maps.Equal(a.ClearedNameByRule, b.ClearedNameByRule) {
		add("cleared_name %d %v != %d %v", a.ClearedNameWarnings, a.ClearedNameByRule, b.ClearedNameWarnings, b.ClearedNameByRule)
	}
	if !reflect.DeepEqual(a.CollisionWarnings, b.CollisionWarnings) {
		add("collision_warnings %v != %v", a.CollisionWarnings, b.CollisionWarnings)
	}
	names := slices.Sorted(maps.Keys(src.byName))
	if got := slices.Sorted(maps.Keys(imp.byName)); !slices.Equal(names, got) {
		add("predicted metrics %v != %v", names, got)
	}
	var srcAfter, impAfter int64
	for _, n := range names {
		x, y := src.byName[n], imp.byName[n]
		srcAfter += x.AfterSeries
		impAfter += y.AfterSeries
		if x.ActiveSeries != y.ActiveSeries || x.DroppedSeries != y.DroppedSeries || x.SurvivingPreCollapse != y.SurvivingPreCollapse {
			add("metric %s active/dropped/surviving %d/%d/%d != %d/%d/%d", n,
				x.ActiveSeries, x.DroppedSeries, x.SurvivingPreCollapse, y.ActiveSeries, y.DroppedSeries, y.SurvivingPreCollapse)
		}
		if !sameFP(x.EstimatedDPM, y.EstimatedDPM) || !sameFP(x.AlloyProjectedDPM, y.AlloyProjectedDPM) {
			add("metric %s dpm %s/%s != %s/%s", n, fp(x.EstimatedDPM), fp(x.AlloyProjectedDPM), fp(y.EstimatedDPM), fp(y.AlloyProjectedDPM))
		}
		if orderSafe {
			if x.AfterSeries != y.AfterSeries || x.RuleOutcome != y.RuleOutcome {
				add("metric %s after/outcome %d/%s != %d/%s", n, x.AfterSeries, x.RuleOutcome, y.AfterSeries, y.RuleOutcome)
			}
			if !reflect.DeepEqual(x.AffectingRules, y.AffectingRules) {
				add("metric %s affecting_rules %v != %v", n, x.AffectingRules, y.AffectingRules)
			}
		}
	}
	if srcAfter != impAfter {
		add("per-metric after_series total %d != %d", srcAfter, impAfter)
	}
	if orderSafe {
		if !maps.Equal(a.CollapsedByRule, b.CollapsedByRule) {
			add("collapsed_by_rule %v != %v", a.CollapsedByRule, b.CollapsedByRule)
		}
		if src.markdown != imp.markdown {
			add("markdown summary differs")
		}
	} else {
		var x, y int64
		for _, v := range a.CollapsedByRule {
			x += v
		}
		for _, v := range b.CollapsedByRule {
			y += v
		}
		if x != y {
			add("collapsed_by_rule total %d != %d", x, y)
		}
	}
	if src.alloy != imp.alloy {
		add("alloy output differs")
	}
	if src.otel != imp.otel {
		add("otel output differs")
	}
	if src.tf != imp.tf {
		add("terraform output differs")
	}
	if !reflect.DeepEqual(src.am, imp.am) {
		add("adaptive metrics rules %v != %v", src.am, imp.am)
	}
	if !reflect.DeepEqual(src.report, imp.report) {
		add("adaptive metrics expressibility %v != %v", src.report, imp.report)
	}
	if src.proj.ProjectedSeries != imp.proj.ProjectedSeries || !sameFP(src.proj.ProjectedDPM, imp.proj.ProjectedDPM) ||
		!sameF(src.proj.BillableEquiv, imp.proj.BillableEquiv) {
		add("adaptive metrics projection %d/%s/%v != %d/%s/%v", src.proj.ProjectedSeries, fp(src.proj.ProjectedDPM), src.proj.BillableEquiv,
			imp.proj.ProjectedSeries, fp(imp.proj.ProjectedDPM), imp.proj.BillableEquiv)
	}
	return d
}

// diffCatalogues lists differences in the state a frozen import reports for
// itself: totals, cap state, and the metric table in source order.
func diffCatalogues(src, imp *catalogue.Catalogue) []string {
	var d []string
	add := func(format string, args ...any) { d = append(d, fmt.Sprintf(format, args...)) }
	ns, dpmS := src.IngestDPM(eqNow)
	ni, dpmI := imp.IngestDPM(eqNow.Add(48 * time.Hour))
	if ns != ni || !sameFP(dpmS, dpmI) {
		add("IngestDPM (%d, %s) != (%d, %s)", ns, fp(dpmS), ni, fp(dpmI))
	}
	s, i := src.Summary(eqNow), imp.Summary(eqNow.Add(48*time.Hour))
	if s.ActiveWindow != i.ActiveWindow || s.CapReached != i.CapReached || s.CapReason != i.CapReason ||
		s.CapturedSeries != i.CapturedSeries || s.OverflowEstimatedSeries != i.OverflowEstimatedSeries ||
		s.MetricCount != i.MetricCount || !sameFP(s.EstimatedDPM, i.EstimatedDPM) ||
		s.OutOfOrderSamples != i.OutOfOrderSamples || s.DuplicateTimestampSamples != i.DuplicateTimestampSamples {
		add("Summary %+v != %+v", s, i)
	}
	if len(i.Overflow.Top) != 0 || i.Overflow.MetricsOverflowing != 0 || i.Overflow.CapOverflowing {
		add("import reports live overflow %+v", i.Overflow)
	}
	ms, mi := src.Metrics(eqNow), imp.Metrics(eqNow.Add(48*time.Hour))
	if len(ms) != len(mi) {
		add("metric count %d != %d", len(ms), len(mi))
		return d
	}
	for k := range ms {
		x, y := ms[k], mi[k]
		if x.Name != y.Name || x.Type != y.Type || x.Help != y.Help || x.Unit != y.Unit || x.ActiveSeries != y.ActiveSeries ||
			!sameFP(x.EstimatedDPM, y.EstimatedDPM) || x.HasNativeHistogram != y.HasNativeHistogram ||
			x.OutOfOrderSamples != y.OutOfOrderSamples || x.DuplicateTimestampSamples != y.DuplicateTimestampSamples ||
			x.OverflowSamples != y.OverflowSamples {
			add("metric #%d %s %+v (dpm %s) != %s %+v (dpm %s)", k, x.Name, x, fp(x.EstimatedDPM), y.Name, y, fp(y.EstimatedDPM))
		}
	}
	return d
}

// importer turns a snapshot file into a frozen catalogue.
type importer func(tb testing.TB, data []byte, o catOpts) *catalogue.Catalogue

func exactImport(tb testing.TB, data []byte, o catOpts) *catalogue.Catalogue {
	cat, _ := importFrozen(tb, data, o)
	return cat
}

// equivalenceDiffs exports each source, imports it with imp, and returns every
// difference over the battery.
func equivalenceDiffs(tb testing.TB, imp importer) []string {
	tb.Helper()
	rich, richCap := richSource(tb)
	sources := []struct {
		name string
		cat  *catalogue.Catalogue
		o    catOpts
	}{
		{"rich", rich, catOpts{maxSeries: richCap}},
		{"single_scrape", scrapeSource(tb), catOpts{}},
	}
	var diffs []string
	for _, src := range sources {
		data := export(tb, src.cat, snapshot.WriteOptions{Now: eqNow, Rules: battery()[len(battery())-1].rs, IncludedDPM: eqIncludedDPM})
		cat := imp(tb, data, src.o)
		for _, d := range diffCatalogues(src.cat, cat) {
			diffs = append(diffs, src.name+": "+d)
		}
		for _, rc := range battery() {
			a := computeSide(tb, src.cat, rc.rs, eqIncludedDPM)
			b := computeSide(tb, cat, rc.rs, eqIncludedDPM)
			for _, d := range diffSides(a, b, rc.orderSafe) {
				diffs = append(diffs, src.name+"/"+rc.name+": "+d)
			}
		}
	}
	return diffs
}

// TestPredictionEquivalence is the #18 acceptance test: a snapshot loaded
// into a fresh catalogue and frozen gives the source's predictions, cost
// projections, and emitted text exactly (floating-point fields bit for bit),
// with the order-dependent per-metric fields compared exactly only on rule
// sets where Predict's visit order cannot change them.
func TestPredictionEquivalence(t *testing.T) {
	if diffs := equivalenceDiffs(t, exactImport); len(diffs) > 0 {
		t.Fatalf("import differs from source in %d places:\n%s", len(diffs), strings.Join(diffs, "\n"))
	}
}

// TestPredictionEquivalenceCarriesRulesAndHeader: the rules record, included
// DPM, and provenance travel exactly.
func TestPredictionEquivalenceCarriesRulesAndHeader(t *testing.T) {
	src, richCap := richSource(t)
	want := battery()[len(battery())-1].rs
	captured := t0.Add(-24 * time.Hour)
	data := export(t, src, snapshot.WriteOptions{Now: eqNow, Rules: want, IncludedDPM: 2.5, CapturedAt: captured, SourceVersion: "v1.1.0"})
	cat, res := importFrozen(t, data, catOpts{maxSeries: richCap})
	if !reflect.DeepEqual(res.Rules, want) {
		t.Fatalf("rules = %+v, want %+v", res.Rules, want)
	}
	h := res.Header
	if h.IncludedDPM != 2.5 || !h.CapturedAt.Equal(captured) || !h.ExportedAt.Equal(eqNow) || h.CardiscopeVersion != "v1.1.0" ||
		h.Series != int64(richCap-1) || !h.DPMKnown || h.ActiveWindowSeconds != 1200 || !h.Ingest.CapReached || h.Ingest.CapReason != "series_limit" {
		t.Fatalf("header = %+v", h)
	}
	// Re-exporting the import keeps captured_at and reproduces the file's
	// records apart from exported_at.
	again := export(t, cat, snapshot.WriteOptions{Now: eqNow, Rules: res.Rules, IncludedDPM: h.IncludedDPM, CapturedAt: h.CapturedAt, SourceVersion: "v1.1.0"})
	a, b := gunzipLines(t, data), gunzipLines(t, again)
	slices.Sort(a)
	slices.Sort(b)
	if !slices.Equal(a, b) {
		t.Fatalf("re-export differs:\n%s\n---\n%s", strings.Join(a, "\n"), strings.Join(b, "\n"))
	}
}
