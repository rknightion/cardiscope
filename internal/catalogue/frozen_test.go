// SPDX-License-Identifier: Apache-2.0

package catalogue_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// frzRecord records recs at at as one PRW 2.0 batch.
func frzRecord(t *testing.T, cat *catalogue.Catalogue, at time.Time, recs ...pipeline.SeriesRecord) {
	t.Helper()
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, at, recs), acceptedFwd()); err != nil {
		t.Fatalf("Record: %v", err)
	}
}

// frzVisit returns the metric names, active series and DPM VisitMetrics
// reports at now, in visit order.
func frzVisit(cat *catalogue.Catalogue, now time.Time) (names []string, active []int64, dpm []*float64) {
	cat.VisitMetrics(now, func(_ uint32, name string, _ pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool {
		names = append(names, name)
		active = append(active, activeSeries)
		dpm = append(dpm, estimatedDPM)
		return true
	})
	return names, active, dpm
}

// frzMetricIDs maps each metric name to its ID.
func frzMetricIDs(cat *catalogue.Catalogue, now time.Time) map[string]uint32 {
	out := make(map[string]uint32)
	for _, m := range cat.Metrics(now) {
		out[m.Name] = m.MetricID
	}
	return out
}

// frzSum adds terms left to right, the order the catalogue must use.
func frzSum(terms ...float64) float64 {
	var total float64
	for _, v := range terms {
		total += v
	}
	return total
}

func frzSameFloat(p *float64, want float64) bool {
	return p != nil && math.Float64bits(*p) == math.Float64bits(want)
}

func frzFloat(p *float64) string {
	if p == nil {
		return "nil"
	}
	return fmt.Sprint(*p)
}

// TestIngestDPMSumsInMetricIDOrder: the total DPM is the per-metric DPM
// added in metric ID order on every call, bit for bit, so a snapshot that
// keeps the source's metric order reproduces it exactly (#18).
func TestIngestDPMSumsInMetricIDOrder(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})
	defer cat.Close()

	// One metric with a large DPM, created first, then many with smaller,
	// scattered ones. Each addition rounds differently, so the total depends
	// on the order of the terms (most permutations of these give a different
	// total in the last bits).
	big := makeSeries("dpm_big", 1000)
	big.SampleCount = math.MaxUint32
	recs := []pipeline.SeriesRecord{big}
	for i := range 64 {
		r := makeSeries(fmt.Sprintf("dpm_small_%02d", i), 1000)
		r.SampleCount = uint32((i*i*7919)%100003 + 1) //nolint:gosec // <= 100003
		recs = append(recs, r)
	}
	frzRecord(t, cat, baseTime, recs...)
	now := baseTime.Add(70 * time.Second) // 7/6 minutes, so every term is inexact

	var (
		terms  []float64
		lastID uint32
	)
	cat.VisitMetrics(now, func(id uint32, _ string, _ pipeline.MetricType, _ int64, dpm *float64) bool {
		if id <= lastID {
			t.Fatalf("VisitMetrics visited ID %d after %d on a live catalogue", id, lastID)
		}
		lastID = id
		if dpm == nil {
			t.Fatalf("metric %d has nil DPM", id)
		}
		terms = append(terms, *dpm)
		return true
	})
	if len(terms) != len(recs) {
		t.Fatalf("VisitMetrics visited %d metrics, want %d", len(terms), len(recs))
	}
	want := frzSum(terms...)
	reversed := slices.Clone(terms)
	slices.Reverse(reversed)
	if math.Float64bits(frzSum(reversed...)) == math.Float64bits(want) {
		t.Fatal("fixture is not order-sensitive: the reversed sum equals the ID-ordered sum")
	}

	for call := range 200 {
		series, got := cat.IngestDPM(now)
		if series != int64(len(recs)) {
			t.Fatalf("call %d: IngestDPM series = %d, want %d", call, series, len(recs))
		}
		if !frzSameFloat(got, want) {
			t.Fatalf("call %d: IngestDPM = %s, want the ID-ordered sum %v", call, frzFloat(got), want)
		}
		if s := cat.Summary(now); !frzSameFloat(s.EstimatedDPM, want) {
			t.Fatalf("call %d: Summary.EstimatedDPM = %s, want the ID-ordered sum %v", call, frzFloat(s.EstimatedDPM), want)
		}
	}
}

// TestFreezeReportsFrozenStateWhateverTheTime: after Freeze, Sweep keeps
// every series, writes return ErrFrozen, and DPM, Generation, cap state,
// counters, and the source metric order stay constant whatever now is (#18).
func TestFreezeReportsFrozenStateWhateverTheTime(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: time.Minute})
	defer cat.Close()
	frzRecord(t, cat, baseTime,
		makeSeries("alpha", 1000, pipeline.LabelPair{Name: "id", Value: "1"}),
		makeSeries("alpha", 1000, pipeline.LabelPair{Name: "id", Value: "2"}),
		makeSeries("beta", 1000),
	)
	ids := frzMetricIDs(cat, baseTime)
	if ids["alpha"] >= ids["beta"] {
		t.Fatalf("fixture: alpha ID %d not below beta ID %d", ids["alpha"], ids["beta"])
	}

	// The source order, beta then alpha, is the reverse of the ID order.
	cat.Freeze(catalogue.FrozenState{
		ActiveWindow:              20 * time.Minute,
		DPMKnown:                  true,
		CapReached:                true,
		CapReason:                 "series_limit",
		OverflowEstimatedSeries:   42,
		OutOfOrderSamples:         5,
		DuplicateTimestampSamples: 6,
		Metrics: []catalogue.FrozenMetric{
			{Name: "beta", EstimatedDPM: 0.1, HasNativeHistogram: true, OutOfOrderSamples: 1, DuplicateTimestampSamples: 2, OverflowSamples: 3},
			{Name: "alpha", EstimatedDPM: 0.2},
		},
	})
	wantTotal := frzSum(0.1, 0.2)
	gen := cat.Generation()

	for _, d := range []time.Duration{0, 30 * time.Second, 2 * time.Minute, time.Hour, 24 * time.Hour} {
		now := baseTime.Add(d)
		cat.Sweep(now)

		if got := cat.Generation(); got != gen {
			t.Fatalf("+%v: Generation = %d, want %d", d, got, gen)
		}
		if series, dpm := cat.IngestDPM(now); series != 3 || !frzSameFloat(dpm, wantTotal) {
			t.Fatalf("+%v: IngestDPM = (%d, %s), want (3, %v)", d, series, frzFloat(dpm), wantTotal)
		}
		names, active, dpm := frzVisit(cat, now)
		if !slices.Equal(names, []string{"beta", "alpha"}) || !slices.Equal(active, []int64{1, 2}) {
			t.Fatalf("+%v: VisitMetrics = %v series %v, want [beta alpha] series [1 2]", d, names, active)
		}
		if !frzSameFloat(dpm[0], 0.1) || !frzSameFloat(dpm[1], 0.2) {
			t.Fatalf("+%v: VisitMetrics DPM = [%s %s], want [0.1 0.2]", d, frzFloat(dpm[0]), frzFloat(dpm[1]))
		}

		ms := cat.Metrics(now)
		if len(ms) != 2 || ms[0].Name != "beta" || ms[1].Name != "alpha" {
			t.Fatalf("+%v: Metrics = %+v, want beta then alpha", d, ms)
		}
		b := ms[0]
		if b.MetricID != ids["beta"] || !b.HasNativeHistogram || b.OutOfOrderSamples != 1 || b.DuplicateTimestampSamples != 2 ||
			b.OverflowSamples != 3 || !frzSameFloat(b.EstimatedDPM, 0.1) || b.ActiveSeries != 1 {
			t.Fatalf("+%v: frozen beta = %+v", d, b)
		}
		if b.Overflowing || b.OverflowEstimatedSeries != nil || b.OverflowReason != "" {
			t.Fatalf("+%v: frozen beta reports live overflow: %+v", d, b)
		}
		if a := ms[1]; a.HasNativeHistogram || a.OverflowSamples != 0 || !frzSameFloat(a.EstimatedDPM, 0.2) || a.ActiveSeries != 2 {
			t.Fatalf("+%v: frozen alpha = %+v", d, a)
		}

		detail, ok := cat.MetricDetail(ids["alpha"], 10, now)
		if !ok || !frzSameFloat(detail.Metric.EstimatedDPM, 0.2) || len(detail.Labels) != 1 || detail.Labels[0].DistinctValues != 2 {
			t.Fatalf("+%v: MetricDetail(alpha) = %+v, %v", d, detail, ok)
		}

		s := cat.Summary(now)
		if s.ActiveWindow != 20*time.Minute || !s.CapReached || s.CapReason != "series_limit" || s.CapturedSeries != 3 ||
			s.OverflowEstimatedSeries != 42 || s.OutOfOrderSamples != 5 || s.DuplicateTimestampSamples != 6 || s.MetricCount != 2 ||
			!frzSameFloat(s.EstimatedDPM, wantTotal) {
			t.Fatalf("+%v: Summary = %+v (DPM %s)", d, s, frzFloat(s.EstimatedDPM))
		}
		if s.Overflow.MetricsOverflowing != 0 || s.Overflow.CapOverflowing || s.Overflow.Top == nil || len(s.Overflow.Top) != 0 {
			t.Fatalf("+%v: frozen Summary reports live overflow: %+v", d, s.Overflow)
		}
	}

	later := baseTime.Add(time.Hour)
	stale := makeSeries("beta", 2000)
	stale.LastIsStale = true
	for _, recs := range [][]pipeline.SeriesRecord{{makeSeries("gamma", 2000)}, {stale}} {
		batch := makeBatch(pipeline.ProtocolPRW2, later, recs)
		if _, err := cat.Record(context.Background(), batch, acceptedFwd()); !errors.Is(err, catalogue.ErrFrozen) {
			t.Fatalf("Record on a frozen catalogue: err = %v, want ErrFrozen", err)
		}
		if _, admitted, err := cat.RecordWithAdmissions(context.Background(), batch, acceptedFwd()); !errors.Is(err, catalogue.ErrFrozen) || admitted != nil {
			t.Fatalf("RecordWithAdmissions on a frozen catalogue: admitted %v, err = %v, want ErrFrozen", admitted, err)
		}
	}
	if err := cat.LoadMetric(catalogue.MetricRecord{Name: "gamma"}); !errors.Is(err, catalogue.ErrFrozen) {
		t.Fatalf("LoadMetric on a frozen catalogue: err = %v, want ErrFrozen", err)
	}
	if series, _ := cat.IngestDPM(later); series != 3 || cat.Generation() != gen {
		t.Fatalf("after refused writes: series %d gen %d, want 3 and %d", series, cat.Generation(), gen)
	}
}

// TestFreezeWithUnknownDPMReportsNil: a snapshot of a workspace fed by one
// exposition scrape has no DPM, and the frozen catalogue reports none (#18).
func TestFreezeWithUnknownDPMReportsNil(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})
	defer cat.Close()
	frzRecord(t, cat, baseTime, makeSeries("alpha", 1000))
	now := baseTime.Add(time.Minute)
	if _, dpm := cat.IngestDPM(now); dpm == nil {
		t.Fatal("fixture: the live catalogue has no DPM")
	}

	cat.Freeze(catalogue.FrozenState{Metrics: []catalogue.FrozenMetric{{Name: "alpha", EstimatedDPM: 9}}})
	if _, dpm := cat.IngestDPM(now); dpm != nil {
		t.Fatalf("IngestDPM = %v, want nil", *dpm)
	}
	if _, _, dpm := frzVisit(cat, now); len(dpm) != 1 || dpm[0] != nil {
		t.Fatalf("VisitMetrics DPM = %v, want [nil]", dpm)
	}
	if m := cat.Metrics(now); len(m) != 1 || m[0].EstimatedDPM != nil {
		t.Fatalf("Metrics = %+v, want one metric with nil DPM", m)
	}
	if s := cat.Summary(now); s.EstimatedDPM != nil {
		t.Fatalf("Summary.EstimatedDPM = %v, want nil", *s.EstimatedDPM)
	}
}

// TestLoadMetricSetsPerMetricMetadataOnly: LoadMetric sets type, help, and
// unit on the named metric only, charging help and unit once. It never
// creates a family entry or copies a base family's metadata onto a suffixed
// metric, as the ingest metadata path does (#18).
func TestLoadMetricSetsPerMetricMetadataOnly(t *testing.T) {
	budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, Budget: budget})
	defer cat.Close()
	frzRecord(t, cat, baseTime, makeSeries("jobs", 1000), makeSeries("jobs_total", 1000), makeSeries("latency_seconds", 1000))
	before := budget.Stats()

	steps := []struct {
		rec   catalogue.MetricRecord
		bytes int64
	}{
		{catalogue.MetricRecord{Name: "jobs", Type: pipeline.MetricTypeGauge, Help: "x"}, 1},
		{catalogue.MetricRecord{Name: "jobs_total"}, 0},
		{catalogue.MetricRecord{Name: "latency_seconds", Type: pipeline.MetricTypeHistogram, Help: "hh", Unit: "seconds"}, 9},
	}
	for _, st := range steps {
		prev := budget.Stats().StringBytesUsed
		if err := cat.LoadMetric(st.rec); err != nil {
			t.Fatalf("LoadMetric(%s): %v", st.rec.Name, err)
		}
		if got := budget.Stats().StringBytesUsed - prev; got != st.bytes {
			t.Fatalf("LoadMetric(%s) charged %d string bytes, want %d", st.rec.Name, got, st.bytes)
		}
	}

	after := budget.Stats()
	if after.FamilyMetadataUsed != 0 {
		t.Fatalf("FamilyMetadataUsed = %d, want 0: LoadMetric created a family entry", after.FamilyMetadataUsed)
	}
	if after.MetricsUsed != before.MetricsUsed {
		t.Fatalf("MetricsUsed = %d, want %d", after.MetricsUsed, before.MetricsUsed)
	}
	want := map[string]catalogue.MetricRecord{
		"jobs":            {Name: "jobs", Type: pipeline.MetricTypeGauge, Help: "x"},
		"jobs_total":      {Name: "jobs_total", Type: pipeline.MetricTypeUnknown},
		"latency_seconds": {Name: "latency_seconds", Type: pipeline.MetricTypeHistogram, Help: "hh", Unit: "seconds"},
	}
	checkMeta := func(when string) {
		t.Helper()
		for _, m := range cat.Metrics(baseTime) {
			got := catalogue.MetricRecord{Name: m.Name, Type: m.Type, Help: m.Help, Unit: m.Unit}
			if got != want[m.Name] {
				t.Fatalf("%s: %s metadata = %+v, want %+v", when, m.Name, got, want[m.Name])
			}
		}
	}
	checkMeta("after LoadMetric")

	for _, rec := range []catalogue.MetricRecord{
		{},
		{Name: "jobs", Help: strings.Repeat("h", config.MaxHelpBytes+1)},
		{Name: "jobs", Unit: strings.Repeat("u", config.MaxUnitBytes+1)},
		{Name: "unseen_metric", Help: strings.Repeat("h", config.MaxHelpBytes+1)},
	} {
		if err := cat.LoadMetric(rec); !errors.Is(err, catalogue.ErrInvalidMetricRecord) {
			t.Fatalf("LoadMetric(%q, help %d bytes, unit %d bytes): err = %v, want ErrInvalidMetricRecord",
				rec.Name, len(rec.Help), len(rec.Unit), err)
		}
	}
	if got := budget.Stats(); got != after {
		t.Fatalf("refused records changed the budget: %+v, want %+v", got, after)
	}
	checkMeta("after refused records")
}

// TestLoadMetricZeroSeriesMetricsAreChargedAndFrozenInSourceOrder: a metric
// with no series is created by LoadMetric against max_metrics and the string
// cap, refused with the cap named when it is full, and after Freeze keeps its
// source position and counts in IngestDPM (#18).
func TestLoadMetricZeroSeriesMetricsAreChargedAndFrozenInSourceOrder(t *testing.T) {
	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxMetricsGlobal = 3
	budget := catalogue.NewGlobalBudget(cfg)
	cat := catalogue.New(catalogue.Options{ActiveWindow: time.Minute, Budget: budget})
	defer cat.Close()
	frzRecord(t, cat, baseTime, makeSeries("live_metric", 1000))
	before := budget.Stats()

	if err := cat.LoadMetric(catalogue.MetricRecord{Name: "orphan_one", Type: pipeline.MetricTypeCounter, Help: "h"}); err != nil {
		t.Fatalf("LoadMetric(orphan_one): %v", err)
	}
	s := budget.Stats()
	if s.MetricsUsed != before.MetricsUsed+1 || s.StringBytesUsed != before.StringBytesUsed+int64(len("orphan_one")+len("h")) {
		t.Fatalf("orphan_one charged metrics %d strings %d, want 1 and %d",
			s.MetricsUsed-before.MetricsUsed, s.StringBytesUsed-before.StringBytesUsed, len("orphan_one")+len("h"))
	}
	if m := ovfMetric(t, cat, baseTime, "orphan_one"); m.ActiveSeries != 0 || m.Type != pipeline.MetricTypeCounter || m.Help != "h" {
		t.Fatalf("orphan_one = %+v", m)
	}
	if err := cat.LoadMetric(catalogue.MetricRecord{Name: "orphan_two"}); err != nil {
		t.Fatalf("LoadMetric(orphan_two): %v", err)
	}

	full := budget.Stats()
	err := cat.LoadMetric(catalogue.MetricRecord{Name: "orphan_three", Help: "h"})
	var capErr *catalogue.CapError
	if !errors.As(err, &capErr) || capErr.Reason != "metric_limit" || !strings.Contains(err.Error(), "metric_limit") {
		t.Fatalf("LoadMetric past max_metrics: err = %v, want a CapError naming metric_limit", err)
	}
	if got := budget.Stats(); got != full {
		t.Fatalf("refused metric changed the budget: %+v, want %+v", got, full)
	}
	if len(cat.Metrics(baseTime)) != 3 {
		t.Fatalf("refused metric was created: %+v", cat.Metrics(baseTime))
	}

	// IDs follow creation (live_metric, orphan_one, orphan_two); the source
	// order puts orphan_two first. The two orders give different totals.
	cat.Freeze(catalogue.FrozenState{
		ActiveWindow: time.Minute,
		DPMKnown:     true,
		Metrics: []catalogue.FrozenMetric{
			{Name: "orphan_two", EstimatedDPM: 0.1},
			{Name: "live_metric", EstimatedDPM: 0.2},
			{Name: "orphan_one", EstimatedDPM: 0.3},
		},
	})
	wantTotal := frzSum(0.1, 0.2, 0.3)
	if math.Float64bits(frzSum(0.2, 0.3, 0.1)) == math.Float64bits(wantTotal) {
		t.Fatal("fixture: the ID-ordered total equals the source-ordered total")
	}

	now := baseTime.Add(time.Hour)
	cat.Sweep(now)
	names, active, dpm := frzVisit(cat, now)
	if !slices.Equal(names, []string{"orphan_two", "live_metric", "orphan_one"}) || !slices.Equal(active, []int64{0, 1, 0}) {
		t.Fatalf("VisitMetrics = %v series %v, want [orphan_two live_metric orphan_one] series [0 1 0]", names, active)
	}
	if !frzSameFloat(dpm[0], 0.1) || !frzSameFloat(dpm[2], 0.3) {
		t.Fatalf("zero-series metrics DPM = [%s %s], want [0.1 0.3]", frzFloat(dpm[0]), frzFloat(dpm[2]))
	}
	if series, got := cat.IngestDPM(now); series != 1 || !frzSameFloat(got, wantTotal) {
		t.Fatalf("IngestDPM = (%d, %s), want (1, %v)", series, frzFloat(got), wantTotal)
	}
	if mc := cat.Summary(now).MetricCount; mc != 3 {
		t.Fatalf("Summary.MetricCount = %d, want 3", mc)
	}
}

// TestLoadMetricRefusesAtTheStringCap: LoadMetric returns a CapError naming
// string_memory, and charges nothing, when a new metric's name and metadata
// or an existing metric's metadata would pass the string cap (#18).
func TestLoadMetricRefusesAtTheStringCap(t *testing.T) {
	probeBudget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
	probe := catalogue.New(catalogue.Options{Budget: probeBudget})
	frzRecord(t, probe, baseTime, makeSeries("live_metric", 1000))
	used := probeBudget.Stats().StringBytesUsed
	probe.Close()

	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxStringBytesGlobal = used + 9
	budget := catalogue.NewGlobalBudget(cfg)
	cat := catalogue.New(catalogue.Options{Budget: budget})
	defer cat.Close()
	frzRecord(t, cat, baseTime, makeSeries("live_metric", 1000))
	before := budget.Stats()
	if before.StringBytesUsed != used {
		t.Fatalf("fixture: %d string bytes used, want %d", before.StringBytesUsed, used)
	}

	for _, rec := range []catalogue.MetricRecord{
		{Name: "orphan", Help: "help"},            // 10 bytes, 9 left
		{Name: "live_metric", Help: "0123456789"}, // 10 bytes on an existing metric
	} {
		err := cat.LoadMetric(rec)
		var capErr *catalogue.CapError
		if !errors.As(err, &capErr) || capErr.Reason != "string_memory" || !strings.Contains(err.Error(), "string_memory") {
			t.Fatalf("LoadMetric(%s, %d help bytes): err = %v, want a CapError naming string_memory", rec.Name, len(rec.Help), err)
		}
		if got := budget.Stats(); got != before {
			t.Fatalf("refused LoadMetric(%s) changed the budget: %+v, want %+v", rec.Name, got, before)
		}
	}
	if m := ovfMetric(t, cat, baseTime, "live_metric"); m.Help != "" {
		t.Fatalf("refused help was stored: %q", m.Help)
	}
	if len(cat.Metrics(baseTime)) != 1 {
		t.Fatalf("refused metric was created: %+v", cat.Metrics(baseTime))
	}

	if err := cat.LoadMetric(catalogue.MetricRecord{Name: "orph", Help: "hint"}); err != nil {
		t.Fatalf("LoadMetric(orph) within the cap: %v", err)
	}
	if got := budget.Stats(); got.StringBytesUsed != before.StringBytesUsed+8 || got.MetricsUsed != before.MetricsUsed+1 {
		t.Fatalf("orph charged %+v, want 8 string bytes and 1 metric over %+v", got, before)
	}
}

// TestPurgeAfterFreezeReturnsALiveCatalogue: Purge clears the frozen state,
// zeroes the budget, and the catalogue records and evicts again (#18).
func TestPurgeAfterFreezeReturnsALiveCatalogue(t *testing.T) {
	budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
	cat := catalogue.New(catalogue.Options{ActiveWindow: time.Minute, Budget: budget})
	defer cat.Close()
	frzRecord(t, cat, baseTime, makeSeries("alpha", 1000))
	if err := cat.LoadMetric(catalogue.MetricRecord{Name: "orphan", Help: "h"}); err != nil {
		t.Fatal(err)
	}
	cat.Freeze(catalogue.FrozenState{
		DPMKnown: true, CapReached: true, CapReason: "series_limit",
		Metrics: []catalogue.FrozenMetric{{Name: "alpha", EstimatedDPM: 1}, {Name: "orphan", EstimatedDPM: 2}},
	})
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, nil), acceptedFwd()); !errors.Is(err, catalogue.ErrFrozen) {
		t.Fatalf("precondition: Record before Purge: err = %v, want ErrFrozen", err)
	}

	cat.Purge()
	if s := budget.Stats(); s != (catalogue.BudgetStats{}) {
		t.Fatalf("GlobalBudget.Stats() after Purge = %+v, want zero", s)
	}
	if s := cat.Summary(baseTime); s.CapReached || s.CapReason != "" || s.MetricCount != 0 || s.CapturedSeries != 0 ||
		s.EstimatedDPM != nil || s.ActiveWindow != time.Minute {
		t.Fatalf("Summary after Purge = %+v", s)
	}

	at := baseTime.Add(time.Second)
	frzRecord(t, cat, at, makeSeries("after_reset", 1000))
	if series, dpm := cat.IngestDPM(at.Add(30 * time.Second)); series != 1 || !frzSameFloat(dpm, 2) {
		t.Fatalf("IngestDPM after Purge = (%d, %s), want the live (1, 2)", series, frzFloat(dpm))
	}
	cat.Sweep(at.Add(time.Hour))
	if s := cat.Summary(at.Add(time.Hour)); s.CapturedSeries != 0 || s.MetricCount != 0 {
		t.Fatalf("Sweep after Purge kept %d series and %d metrics, want none", s.CapturedSeries, s.MetricCount)
	}
}

// TestFreezeReportsNoLiveOverflowAndPurgeRestoresIt: the #19 per-metric
// overflow flags and sketches are live, time-windowed state, so a frozen
// catalogue reports none (only the frozen counters and cap state); after
// Purge the per-metric cap and its overflow reporting work again (#18).
func TestFreezeReportsNoLiveOverflowAndPurgeRestoresIt(t *testing.T) {
	cat := catalogue.New(catalogue.Options{MaxSeries: 10, MaxSeriesPerMetricPercent: 50})
	defer cat.Close()
	if n := ovfFlood(t, cat, baseTime, "flood", "a", 8); n != 5 {
		t.Fatalf("fixture: admitted %d, want 5", n)
	}
	if m := ovfMetric(t, cat, baseTime, "flood"); !m.Overflowing {
		t.Fatalf("fixture: flood not overflowing: %+v", m)
	}

	cat.Freeze(catalogue.FrozenState{DPMKnown: true, Metrics: []catalogue.FrozenMetric{{Name: "flood", EstimatedDPM: 3, OverflowSamples: 3}}})
	m := ovfMetric(t, cat, baseTime, "flood")
	if m.Overflowing || m.OverflowEstimatedSeries != nil || m.OverflowEstimatePartial || m.OverflowReason != "" || m.OverflowSamples != 3 {
		t.Fatalf("frozen flood = %+v, want no live overflow and 3 frozen overflow samples", m)
	}
	ov := cat.Summary(baseTime).Overflow
	if ov.MetricsOverflowing != 0 || ov.MetricsEstimated != 0 || ov.CapOverflowing || ov.Top == nil || len(ov.Top) != 0 || ov.MaxSeriesPerMetric != 5 {
		t.Fatalf("frozen Summary.Overflow = %+v", ov)
	}

	cat.Purge()
	at := baseTime.Add(time.Second)
	if n := ovfFlood(t, cat, at, "flood", "b", 8); n != 5 {
		t.Fatalf("after Purge: admitted %d, want 5", n)
	}
	if m := ovfMetric(t, cat, at, "flood"); !m.Overflowing || m.OverflowReason != "metric_series_limit" {
		t.Fatalf("after Purge: flood = %+v, want overflowing on metric_series_limit", m)
	}
}

// TestFreezeWithConcurrentReaders runs every reader during Freeze, under
// -race: each read sees either the live or the frozen state, never a mix,
// and every read after Freeze sees the frozen state (#18).
func TestFreezeWithConcurrentReaders(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})
	defer cat.Close()
	const metrics, perMetric = 32, 4
	var recs []pipeline.SeriesRecord
	for i := range metrics {
		for j := range perMetric {
			recs = append(recs, makeSeries(fmt.Sprintf("rd_%02d", i), 1000, pipeline.LabelPair{Name: "id", Value: fmt.Sprint(j)}))
		}
	}
	frzRecord(t, cat, baseTime, recs...)
	now := baseTime.Add(70 * time.Second)
	_, live := cat.IngestDPM(now)
	if live == nil {
		t.Fatal("fixture: no live DPM")
	}
	liveTotal := *live
	ids := frzMetricIDs(cat, now)

	st := catalogue.FrozenState{ActiveWindow: 20 * time.Minute, DPMKnown: true, CapReached: true, CapReason: "series_limit"}
	var frozenTerms []float64
	for i := metrics - 1; i >= 0; i-- {
		v := 1000 + float64(i)/3
		st.Metrics = append(st.Metrics, catalogue.FrozenMetric{Name: fmt.Sprintf("rd_%02d", i), EstimatedDPM: v})
		frozenTerms = append(frozenTerms, v)
	}
	frozenTotal := frzSum(frozenTerms...)
	isTotal := func(p *float64) bool { return frzSameFloat(p, liveTotal) || frzSameFloat(p, frozenTotal) }

	readers := []func() error{
		func() error {
			if _, d := cat.IngestDPM(now); !isTotal(d) {
				return fmt.Errorf("IngestDPM = %s, want %v or %v", frzFloat(d), liveTotal, frozenTotal)
			}
			return nil
		},
		func() error {
			s := cat.Summary(now)
			want := liveTotal
			if s.CapReached {
				want = frozenTotal
			}
			if !frzSameFloat(s.EstimatedDPM, want) {
				return fmt.Errorf("Summary mixes states: cap_reached %v, DPM %s", s.CapReached, frzFloat(s.EstimatedDPM))
			}
			return nil
		},
		func() error {
			_, _, dpm := frzVisit(cat, now)
			var total float64
			for _, d := range dpm {
				total += *d
			}
			if !isTotal(&total) {
				return fmt.Errorf("VisitMetrics DPM sums to %v, want %v or %v", total, liveTotal, frozenTotal)
			}
			return nil
		},
		func() error {
			ms := cat.Metrics(now)
			frozen := 0
			for _, m := range ms {
				if *m.EstimatedDPM >= 1000 {
					frozen++
				}
			}
			if len(ms) != metrics || (frozen != 0 && frozen != metrics) {
				return fmt.Errorf("Metrics returned %d metrics, %d frozen", len(ms), frozen)
			}
			return nil
		},
		func() error {
			if d, ok := cat.MetricDetail(ids["rd_07"], 5, now); !ok || d.Metric.ActiveSeries != perMetric {
				return fmt.Errorf("MetricDetail = %+v, %v", d.Metric, ok)
			}
			return nil
		},
		func() error {
			n := 0
			cat.VisitSeries(func(uint32, string, []pipeline.LabelPair, []uint32) bool { n++; return true })
			if n != metrics*perMetric {
				return fmt.Errorf("VisitSeries visited %d series", n)
			}
			_ = cat.Generation()
			return nil
		},
	}

	var (
		stop  atomic.Bool
		wg    sync.WaitGroup
		iters = make([]atomic.Int64, len(readers))
		errMu sync.Mutex
		first error
	)
	for i, read := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				if err := read(); err != nil {
					errMu.Lock()
					if first == nil {
						first = err
					}
					errMu.Unlock()
					return
				}
				iters[i].Add(1)
			}
		}()
	}
	waitIters := func(min []int64) {
		deadline := time.Now().Add(30 * time.Second)
		for i := range iters {
			for iters[i].Load() < min[i]+10 {
				errMu.Lock()
				failed := first != nil
				errMu.Unlock()
				if failed {
					return
				}
				if time.Now().After(deadline) {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("reader %d made no progress", i)
				}
				runtime.Gosched()
			}
		}
	}
	waitIters(make([]int64, len(readers)))
	cat.Freeze(st)
	at := make([]int64, len(readers))
	for i := range iters {
		at[i] = iters[i].Load()
	}
	waitIters(at)
	stop.Store(true)
	wg.Wait()
	if first != nil {
		t.Fatal(first)
	}

	if _, d := cat.IngestDPM(now); !frzSameFloat(d, frozenTotal) {
		t.Fatalf("IngestDPM after Freeze = %s, want %v", frzFloat(d), frozenTotal)
	}
	if s := cat.Summary(now); !s.CapReached {
		t.Fatalf("Summary after Freeze = %+v, want the frozen cap state", s)
	}
}
