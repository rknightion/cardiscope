// SPDX-License-Identifier: Apache-2.0

package catalogue_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// ovfSeries returns a one-sample series of metric name with label id=id.
func ovfSeries(name, id string) pipeline.SeriesRecord {
	return makeSeries(name, 1000, pipeline.LabelPair{Name: "id", Value: id})
}

// ovfRecord records recs at at and returns the admitted flags.
func ovfRecord(t *testing.T, cat *catalogue.Catalogue, at time.Time, recs ...pipeline.SeriesRecord) []bool {
	t.Helper()
	_, admitted, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, at, recs), acceptedFwd())
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	return admitted
}

// ovfFlood records n distinct series of metric name, ids prefix-0 to
// prefix-(n-1), and returns how many were admitted.
func ovfFlood(t *testing.T, cat *catalogue.Catalogue, at time.Time, name, prefix string, n int) int {
	t.Helper()
	recs := make([]pipeline.SeriesRecord, n)
	for i := range n {
		recs[i] = ovfSeries(name, fmt.Sprintf("%s-%d", prefix, i))
	}
	admitted := 0
	for _, ok := range ovfRecord(t, cat, at, recs...) {
		if ok {
			admitted++
		}
	}
	return admitted
}

func ovfMetric(t *testing.T, cat *catalogue.Catalogue, now time.Time, name string) catalogue.MetricSnapshot {
	t.Helper()
	for _, m := range cat.Metrics(now) {
		if m.Name == name {
			return m
		}
	}
	t.Fatalf("metric %q not in the catalogue", name)
	return catalogue.MetricSnapshot{}
}

func ovfEstimate(p *int64) string {
	if p == nil {
		return "null"
	}
	return fmt.Sprint(*p)
}

// TestPerMetricCapPreservesSmallMetricDiscovery is the #19 red-first check:
// one flooding metric can no longer take the whole workspace, so series of a
// metric that arrives later are still captured.
func TestPerMetricCapPreservesSmallMetricDiscovery(t *testing.T) {
	cat := catalogue.New(catalogue.Options{MaxSeries: 1_000, MaxSeriesPerMetricPercent: 50})
	defer cat.Close()

	ovfFlood(t, cat, baseTime, "flood_total", "f", 5_000)
	if got := ovfFlood(t, cat, baseTime, "small_total", "s", 100); got != 100 {
		t.Fatalf("captured %d of 100 series of a second metric after a flood, want all 100", got)
	}
	if got := ovfMetric(t, cat, baseTime, "flood_total").ActiveSeries; got != 500 {
		t.Fatalf("flooding metric holds %d series, want its cap of 500", got)
	}
}

// TestPerMetricCapFormula checks metric_cap = max(1, floor(max_series * pct /
// 100)), with 0 and 100 turning the cap off, both as reported and as enforced.
func TestPerMetricCapFormula(t *testing.T) {
	cases := []struct {
		maxSeries, pct int
		want           int64
	}{
		{1_000, 50, 500},
		{150, 50, 75},
		{1_000, 99, 990},
		{1_000, 100, 1_000},
		{1_000, 0, 1_000},
		{100, 1, 1},
		{50, 1, 1},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%d_%d", tc.maxSeries, tc.pct), func(t *testing.T) {
			cat := catalogue.New(catalogue.Options{MaxSeries: tc.maxSeries, MaxSeriesPerMetricPercent: tc.pct})
			defer cat.Close()
			if got := cat.Summary(baseTime).Overflow.MaxSeriesPerMetric; got != tc.want {
				t.Fatalf("MaxSeriesPerMetric = %d, want %d", got, tc.want)
			}
			if got := ovfFlood(t, cat, baseTime, "formula_total", "x", tc.maxSeries+10); int64(got) != tc.want {
				t.Fatalf("one metric captured %d series, want %d", got, tc.want)
			}
		})
	}
}

// TestMetricSeriesLimitLeavesWorkspaceCapFlags checks that a per-metric
// refusal is reported on the metric and never as a workspace limit, and that
// a mixed unseen [sample, StaleNaN] series of a capped metric is not admitted.
func TestMetricSeriesLimitLeavesWorkspaceCapFlags(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: 100, MaxSeriesPerMetricPercent: 10})
	defer cat.Close()

	if got := ovfFlood(t, cat, baseTime, "capped_total", "c", 20); got != 10 {
		t.Fatalf("admitted %d of 20 series of one metric, want its cap of 10", got)
	}
	sum := cat.Summary(baseTime)
	if sum.CapReached || sum.CapReason != "" || sum.Overflow.CapOverflowing || sum.Overflow.CapOverflowReason != "" {
		t.Fatalf("workspace cap state after metric_series_limit = reached %v %q, overflowing %v %q; want all clear",
			sum.CapReached, sum.CapReason, sum.Overflow.CapOverflowing, sum.Overflow.CapOverflowReason)
	}
	m := ovfMetric(t, cat, baseTime, "capped_total")
	if !m.Overflowing || m.OverflowReason != "metric_series_limit" || m.OverflowSamples != 10 {
		t.Fatalf("capped metric overflowing=%v reason=%q overflow_samples=%d, want true metric_series_limit 10",
			m.Overflowing, m.OverflowReason, m.OverflowSamples)
	}
	if got := cat.OverflowRecordsByReason()["metric_series_limit"]; got != 10 {
		t.Fatalf("metric_series_limit records = %d, want 10", got)
	}

	mixed := func(name, id string) pipeline.SeriesRecord {
		rec := ovfSeries(name, id)
		rec.SampleCount = 2
		rec.LastIsStale = true
		return rec
	}
	admitted := ovfRecord(t, cat, baseTime, mixed("capped_total", "short-lived"), mixed("open_total", "short-lived"))
	if admitted[0] {
		t.Fatal("mixed unseen [sample, StaleNaN] series of a metric at its cap admitted; want false")
	}
	if !admitted[1] {
		t.Fatal("mixed unseen [sample, StaleNaN] series of a metric under its cap not admitted; want true")
	}
	if got := cat.OverflowRecordsByReason()["metric_series_limit"]; got != 11 {
		t.Fatalf("metric_series_limit records = %d after the mixed series, want 11", got)
	}
	if cat.Summary(baseTime).CapReached {
		t.Fatal("cap_reached set by a per-metric refusal")
	}
}

// TestSeriesLimitTakesPrecedenceWhenWorkspaceFull checks the reason when a
// series of a metric at its cap arrives at a full workspace: raising the
// per-metric share alone would admit nothing, so it is series_limit.
func TestSeriesLimitTakesPrecedenceWhenWorkspaceFull(t *testing.T) {
	cat := catalogue.New(catalogue.Options{MaxSeries: 10, MaxSeriesPerMetricPercent: 50})
	defer cat.Close()

	if a, b := ovfFlood(t, cat, baseTime, "a_total", "a", 5), ovfFlood(t, cat, baseTime, "b_total", "b", 5); a != 5 || b != 5 {
		t.Fatalf("setup admitted %d and %d, want 5 and 5", a, b)
	}
	if admitted := ovfRecord(t, cat, baseTime, ovfSeries("a_total", "late")); admitted[0] {
		t.Fatal("series admitted past a full workspace")
	}
	sum := cat.Summary(baseTime)
	if !sum.CapReached || sum.CapReason != "series_limit" || sum.Overflow.CapOverflowReason != "series_limit" {
		t.Fatalf("cap = %v %q, cap_overflow_reason %q; want true series_limit series_limit",
			sum.CapReached, sum.CapReason, sum.Overflow.CapOverflowReason)
	}
	if got := ovfMetric(t, cat, baseTime, "a_total").OverflowReason; got != "series_limit" {
		t.Fatalf("metric overflow reason = %q, want series_limit", got)
	}
	recs := cat.OverflowRecordsByReason()
	if recs["series_limit"] != 1 || recs["metric_series_limit"] != 0 {
		t.Fatalf("records = %v, want series_limit 1 and metric_series_limit 0", recs)
	}
}

// TestCapOverflowingIsLiveAndCapReachedIsSticky checks, on a fake clock, that
// cap_overflowing says a workspace limit is refusing series now while
// cap_reached says one did since the last reset, and that neither blocks
// admission once room frees up.
func TestCapOverflowingIsLiveAndCapReachedIsSticky(t *testing.T) {
	const window = 20 * time.Minute
	const span = window / 4
	cat := catalogue.New(catalogue.Options{ActiveWindow: window, MaxSeries: 10})
	defer cat.Close()

	t0 := baseTime
	if got := ovfFlood(t, cat, t0, "fill_total", "f", 11); got != 10 {
		t.Fatalf("admitted %d of 11, want 10", got)
	}
	sum := cat.Summary(t0)
	if !sum.CapReached || !sum.Overflow.CapOverflowing || sum.Overflow.CapOverflowReason != "series_limit" {
		t.Fatalf("after a series_limit refusal: cap_reached %v cap_overflowing %v %q; want true true series_limit",
			sum.CapReached, sum.Overflow.CapOverflowing, sum.Overflow.CapOverflowReason)
	}
	if !cat.Summary(t0.Add(3*span - time.Nanosecond)).Overflow.CapOverflowing {
		t.Fatal("cap_overflowing false 1ns before 3 spans after the refusal")
	}
	sum = cat.Summary(t0.Add(3 * span))
	if sum.Overflow.CapOverflowing || !sum.CapReached {
		t.Fatalf("3 spans after the refusal: cap_overflowing %v cap_reached %v; want false true",
			sum.Overflow.CapOverflowing, sum.CapReached)
	}

	t1 := t0.Add(window + time.Minute)
	cat.Sweep(t1)
	if got := cat.Summary(t1).CapturedSeries; got != 0 {
		t.Fatalf("captured %d after expiry, want 0", got)
	}
	if admitted := ovfRecord(t, cat, t1, ovfSeries("other_total", "first")); !admitted[0] {
		t.Fatal("series refused after room freed up while cap_reached is set")
	}
	sum = cat.Summary(t1)
	if !sum.CapReached || sum.Overflow.CapOverflowing {
		t.Fatalf("after expiry and a new admission: cap_reached %v cap_overflowing %v; want true false",
			sum.CapReached, sum.Overflow.CapOverflowing)
	}

	if got := ovfFlood(t, cat, t1, "other_total", "more", 10); got != 9 {
		t.Fatalf("admitted %d of 10, want 9", got)
	}
	if !cat.Summary(t1).Overflow.CapOverflowing {
		t.Fatal("a new series_limit refusal did not set cap_overflowing again")
	}
}

// TestStringMemoryRefusalDoesNotStopSeriesNeedingNoNewStrings checks that a
// string_memory refusal is live state for that resource only.
func TestStringMemoryRefusalDoesNotStopSeriesNeedingNoNewStrings(t *testing.T) {
	seed := []pipeline.SeriesRecord{
		makeSeries("str_total", 1000, pipeline.LabelPair{Name: "a", Value: "x"}, pipeline.LabelPair{Name: "b", Value: "y"}),
		makeSeries("str_total", 1000, pipeline.LabelPair{Name: "a", Value: "y"}, pipeline.LabelPair{Name: "b", Value: "x"}),
	}
	probeBudget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
	probe := catalogue.New(catalogue.Options{Budget: probeBudget})
	ovfRecord(t, probe, baseTime, seed...)
	used := probeBudget.Stats().StringBytesUsed
	probe.Close()

	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxStringBytesGlobal = used
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, Budget: catalogue.NewGlobalBudget(cfg)})
	defer cat.Close()
	if admitted := ovfRecord(t, cat, baseTime, seed...); !admitted[0] || !admitted[1] {
		t.Fatalf("seed admitted %v, want both", admitted)
	}
	refused := makeSeries("str_total", 1000, pipeline.LabelPair{Name: "a", Value: "a-new-value"}, pipeline.LabelPair{Name: "b", Value: "x"})
	if admitted := ovfRecord(t, cat, baseTime, refused); admitted[0] {
		t.Fatal("series needing new string bytes admitted past the string budget")
	}
	sum := cat.Summary(baseTime)
	if !sum.CapReached || sum.CapReason != "string_memory" || !sum.Overflow.CapOverflowing || sum.Overflow.CapOverflowReason != "string_memory" {
		t.Fatalf("after string_memory: cap %v %q overflowing %v %q; want true string_memory true string_memory",
			sum.CapReached, sum.CapReason, sum.Overflow.CapOverflowing, sum.Overflow.CapOverflowReason)
	}
	reuse := makeSeries("str_total", 1000, pipeline.LabelPair{Name: "a", Value: "x"}, pipeline.LabelPair{Name: "b", Value: "x"})
	if admitted := ovfRecord(t, cat, baseTime, reuse); !admitted[0] {
		t.Fatal("series needing no new strings refused after a string_memory refusal")
	}
}

// TestPerMetricOverflowEstimateDecays checks the overflowing flag, the slot
// release and the estimate decay on a fake clock: the estimate stays positive
// while the metric is overflowing (3 spans) and reaches 0 at 4 spans.
func TestPerMetricOverflowEstimateDecays(t *testing.T) {
	const window = 20 * time.Minute
	const span = window / 4
	last := baseTime
	setup := func(t *testing.T) *catalogue.Catalogue {
		t.Helper()
		cat := catalogue.New(catalogue.Options{ActiveWindow: window, MaxSeries: 10, MaxSeriesPerMetricPercent: 50})
		t.Cleanup(cat.Close)
		if got := ovfFlood(t, cat, last, "decay_total", "d", 505); got != 5 {
			t.Fatalf("admitted %d, want 5", got)
		}
		return cat
	}

	t.Run("sweep_releases_slot", func(t *testing.T) {
		cat := setup(t)
		m := ovfMetric(t, cat, last.Add(3*span-time.Nanosecond), "decay_total")
		if !m.Overflowing || m.OverflowEstimatedSeries == nil || *m.OverflowEstimatedSeries < 450 || *m.OverflowEstimatedSeries > 550 {
			t.Fatalf("1ns before 3 spans: overflowing %v estimate %s; want true and about 500",
				m.Overflowing, ovfEstimate(m.OverflowEstimatedSeries))
		}
		if m.OverflowEstimatePartial {
			t.Fatal("estimate of a slot taken at the first overflow marked partial")
		}
		at3 := last.Add(3 * span)
		if m := ovfMetric(t, cat, at3, "decay_total"); m.Overflowing || m.OverflowReason != "" {
			t.Fatalf("at 3 spans: overflowing %v reason %q; want false and empty", m.Overflowing, m.OverflowReason)
		}
		cat.Sweep(at3)
		if m := ovfMetric(t, cat, at3, "decay_total"); m.OverflowEstimatedSeries != nil {
			t.Fatalf("after Sweep at 3 spans the metric still holds a slot (estimate %s)", ovfEstimate(m.OverflowEstimatedSeries))
		}
		if ov := cat.Summary(at3).Overflow; ov.MetricsOverflowing != 0 || ov.MetricsEstimated != 0 || len(ov.Top) != 0 {
			t.Fatalf("summary after release = %+v, want nothing overflowing", ov)
		}
		if got := cat.Summary(last.Add(4*span - time.Nanosecond)).OverflowEstimatedSeries; got <= 0 {
			t.Fatalf("workspace estimate 1ns before 4 spans = %d, want positive", got)
		}
		if got := cat.Summary(last.Add(4 * span)).OverflowEstimatedSeries; got != 0 {
			t.Fatalf("workspace estimate at 4 spans = %d, want 0", got)
		}
	})

	t.Run("estimate_reaches_zero", func(t *testing.T) {
		cat := setup(t)
		m := ovfMetric(t, cat, last.Add(4*span), "decay_total")
		if m.OverflowEstimatedSeries == nil || *m.OverflowEstimatedSeries != 0 {
			t.Fatalf("tracked estimate at 4 spans = %s, want 0", ovfEstimate(m.OverflowEstimatedSeries))
		}
	})
}

// TestSweepAssignedSlotReportsNullUntilItsFirstOverflow checks a metric that
// overflows once a minute while every slot is taken: Sweep gives it a slot,
// which reports no estimate (partial) until the metric's next overflow, and
// the metric keeps the slot across the sweeps in between.
func TestSweepAssignedSlotReportsNullUntilItsFirstOverflow(t *testing.T) {
	const hogs = config.OverflowSketchSlots
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: hogs + 1})
	defer cat.Close()

	t0 := baseTime
	seed := make([]pipeline.SeriesRecord, 0, hogs+1)
	late := make([]pipeline.SeriesRecord, 0, hogs+1)
	for i := range hogs {
		name := fmt.Sprintf("hog_%02d_total", i)
		seed = append(seed, ovfSeries(name, "seed"))
		late = append(late, ovfSeries(name, "late"))
	}
	seed = append(seed, ovfSeries("target_total", "seed"))
	late = append(late, ovfSeries("target_total", "late-0"))
	ovfRecord(t, cat, t0, seed...)
	// Every hog overflows once and takes a slot first-come; the target's
	// overflow then finds none free.
	ovfRecord(t, cat, t0, late...)
	if m := ovfMetric(t, cat, t0, "target_total"); !m.Overflowing || m.OverflowEstimatedSeries != nil || m.OverflowEstimatePartial {
		t.Fatalf("target before Sweep: overflowing %v estimate %s partial %v; want untracked (true, null, false)",
			m.Overflowing, ovfEstimate(m.OverflowEstimatedSeries), m.OverflowEstimatePartial)
	}

	assigned := -1
	var overflowSinceAssigned, sawNull, sawPositive bool
	for tick := 0; tick <= 10; tick++ {
		now := t0.Add(time.Duration(tick) * 30 * time.Second)
		if tick > 0 && tick%2 == 0 {
			ovfRecord(t, cat, now, ovfSeries("target_total", fmt.Sprintf("late-%d", tick)))
			if assigned >= 0 {
				overflowSinceAssigned = true
			}
		}
		cat.Sweep(now)
		m := ovfMetric(t, cat, now, "target_total")
		if assigned < 0 {
			if m.OverflowEstimatePartial {
				assigned = tick
				if m.OverflowEstimatedSeries != nil {
					t.Fatalf("tick %d: Sweep-assigned slot reports estimate %d before its first overflow, want null", tick, *m.OverflowEstimatedSeries)
				}
				sawNull = true
			}
			continue
		}
		if !m.OverflowEstimatePartial {
			t.Fatalf("tick %d: target lost its slot or its partial flag (estimate %s)", tick, ovfEstimate(m.OverflowEstimatedSeries))
		}
		if overflowSinceAssigned {
			if m.OverflowEstimatedSeries == nil || *m.OverflowEstimatedSeries <= 0 {
				t.Fatalf("tick %d: estimate %s after an overflow on the assigned slot, want positive", tick, ovfEstimate(m.OverflowEstimatedSeries))
			}
			sawPositive = true
		} else {
			if m.OverflowEstimatedSeries != nil {
				t.Fatalf("tick %d: estimate %d before the first overflow since assignment, want null", tick, *m.OverflowEstimatedSeries)
			}
			sawNull = true
		}
	}
	if assigned < 0 || !sawNull || !sawPositive {
		t.Fatalf("assigned at tick %d, saw null %v, saw positive %v; want a Sweep assignment and both phases", assigned, sawNull, sawPositive)
	}
}

// TestResetClearsOverflowSlotsAndKeepsRecordCounters checks that reset
// clears per-metric overflow state and slots, while the per-reason record
// counters stay monotonic.
func TestResetClearsOverflowSlotsAndKeepsRecordCounters(t *testing.T) {
	cat := catalogue.New(catalogue.Options{MaxSeries: 10, MaxSeriesPerMetricPercent: 50})
	defer cat.Close()

	ovfFlood(t, cat, baseTime, "reset_total", "r", 25)
	before := cat.OverflowRecordsByReason()
	if before["metric_series_limit"] != 20 {
		t.Fatalf("metric_series_limit records = %d, want 20", before["metric_series_limit"])
	}
	cat.Purge()
	ov := cat.Summary(baseTime).Overflow
	if ov.MetricsOverflowing != 0 || ov.MetricsEstimated != 0 || ov.Top == nil || len(ov.Top) != 0 || ov.CapOverflowReason != "" {
		t.Fatalf("overflow summary after reset = %+v, want empty with a non-nil Top", ov)
	}
	for reason, n := range before {
		if got := cat.OverflowRecordsByReason()[reason]; got != n {
			t.Fatalf("%s records = %d after reset, want %d", reason, got, n)
		}
	}

	ovfFlood(t, cat, baseTime, "reset_total", "again", 25)
	if got := cat.OverflowRecordsByReason()["metric_series_limit"]; got != 40 {
		t.Fatalf("metric_series_limit records = %d, want 40", got)
	}
	m := ovfMetric(t, cat, baseTime, "reset_total")
	if m.OverflowEstimatedSeries == nil || *m.OverflowEstimatedSeries < 18 || *m.OverflowEstimatedSeries > 22 {
		t.Fatalf("estimate after reset = %s, want about 20 (only refusals since reset)", ovfEstimate(m.OverflowEstimatedSeries))
	}
}

// TestOverflowSummaryTopOrdersByEstimate checks the summary counts and that
// Top lists the widest overflowing metrics first, at most OverflowTopMetrics.
func TestOverflowSummaryTopOrdersByEstimate(t *testing.T) {
	cat := catalogue.New(catalogue.Options{MaxSeries: 1_000, MaxSeriesPerMetricPercent: 1})
	defer cat.Close()

	if top := cat.Summary(baseTime).Overflow.Top; top == nil || len(top) != 0 {
		t.Fatalf("Top with no overflow = %#v, want an empty non-nil slice", top)
	}
	const metrics = 7
	for i := range metrics {
		ovfFlood(t, cat, baseTime, fmt.Sprintf("top_%d_total", i), "x", 10+(i+1)*100)
	}
	ov := cat.Summary(baseTime).Overflow
	if ov.MetricsOverflowing != metrics || ov.MetricsEstimated != metrics || len(ov.Top) != config.OverflowTopMetrics {
		t.Fatalf("overflowing %d estimated %d top %d, want %d %d %d",
			ov.MetricsOverflowing, ov.MetricsEstimated, len(ov.Top), metrics, metrics, config.OverflowTopMetrics)
	}
	for j, e := range ov.Top {
		want := fmt.Sprintf("top_%d_total", metrics-1-j)
		if e.Name != want || e.CapturedSeries != 10 || e.EstimatedSeries == nil || e.EstimatePartial || e.Reason != "metric_series_limit" {
			t.Fatalf("Top[%d] = {%s captured %d estimate %s partial %v reason %q}, want {%s 10 positive false metric_series_limit}",
				j, e.Name, e.CapturedSeries, ovfEstimate(e.EstimatedSeries), e.EstimatePartial, e.Reason, want)
		}
		if j > 0 && *e.EstimatedSeries >= *ov.Top[j-1].EstimatedSeries {
			t.Fatalf("Top not in estimate order at %d: %d after %d", j, *e.EstimatedSeries, *ov.Top[j-1].EstimatedSeries)
		}
	}
}

// TestOverflowGaugesFollowSweepAndPurge covers the values behind the
// cardiscope_catalogue_overflow_metrics gauge (metrics overflowing, refreshed
// on Sweep) and cardiscope_catalogue_overflow_sketches (slots in use).
func TestOverflowGaugesFollowSweepAndPurge(t *testing.T) {
	const window = 20 * time.Minute
	const span = window / 4
	cat := catalogue.New(catalogue.Options{ActiveWindow: window, MaxSeries: 10, MaxSeriesPerMetricPercent: 50})
	defer cat.Close()

	t0 := baseTime
	if got := ovfFlood(t, cat, t0, "a_total", "a", 8); got != 5 {
		t.Fatalf("a_total admitted %d of 8, want 5", got)
	}
	if got := ovfFlood(t, cat, t0, "b_total", "b", 7); got != 5 {
		t.Fatalf("b_total admitted %d of 7, want 5", got)
	}
	if got := cat.OverflowSketchesInUse(); got != 2 {
		t.Errorf("sketches in use after two metrics overflowed = %d, want 2", got)
	}
	if got := cat.OverflowMetricsAtSweep(); got != 0 {
		t.Errorf("metrics overflowing before any Sweep = %d, want 0", got)
	}

	cat.Sweep(t0)
	if got := cat.OverflowMetricsAtSweep(); got != 2 {
		t.Errorf("metrics overflowing after Sweep = %d, want 2", got)
	}

	// 3 spans after the last refusal neither metric is overflowing, and the
	// Sweep releases both slots.
	t1 := t0.Add(3 * span)
	cat.Sweep(t1)
	if got, sk := cat.OverflowMetricsAtSweep(), cat.OverflowSketchesInUse(); got != 0 || sk != 0 {
		t.Errorf("3 spans after the last refusal: metrics overflowing %d, sketches %d; want 0, 0", got, sk)
	}

	if got := ovfFlood(t, cat, t1, "a_total", "again", 3); got != 0 {
		t.Fatalf("a_total admitted %d more at its cap, want 0", got)
	}
	cat.Sweep(t1)
	if got, sk := cat.OverflowMetricsAtSweep(), cat.OverflowSketchesInUse(); got != 1 || sk != 1 {
		t.Errorf("after a new refusal and Sweep: metrics overflowing %d, sketches %d; want 1, 1", got, sk)
	}

	cat.Purge()
	if got, sk := cat.OverflowMetricsAtSweep(), cat.OverflowSketchesInUse(); got != 0 || sk != 0 {
		t.Errorf("after Purge: metrics overflowing %d, sketches %d; want 0, 0", got, sk)
	}
}
