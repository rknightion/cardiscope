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
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

var baseTime = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

func acceptedFwd() pipeline.ForwardResult {
	return pipeline.ForwardResult{Accepted: true}
}

func makeBatch(proto pipeline.Protocol, at time.Time, series []pipeline.SeriesRecord, meta ...pipeline.MetricMetadata) pipeline.EvaluatedBatch {
	return pipeline.EvaluatedBatch{
		Input: &pipeline.Batch{
			Protocol:   proto,
			ReceivedAt: at,
			Series:     series,
			Metadata:   meta,
		},
	}
}

func makeSeries(name string, tsMs int64, extra ...pipeline.LabelPair) pipeline.SeriesRecord {
	labels := make([]pipeline.LabelPair, 0, 1+len(extra))
	labels = append(labels, pipeline.LabelPair{Name: "__name__", Value: name})
	labels = append(labels, extra...)
	return pipeline.SeriesRecord{
		Labels:         labels,
		SampleCount:    1,
		MinTimestampMs: tsMs,
		MaxTimestampMs: tsMs,
		HasTimestamp:   true,
		HasNonStale:    true,
	}
}

func TestRecordFastPathAndReadAPI(t *testing.T) {
	budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 20 * time.Minute,
		Budget:       budget,
	})
	defer cat.Close()

	// First batch: two counter series (one with long UTF-8 help/unit), one native histogram, one exemplar-only.
	sPrimary := makeSeries("http_requests_total", 1000,
		pipeline.LabelPair{Name: "env", Value: "staging"},
		pipeline.LabelPair{Name: "method", Value: "GET"},
	)
	sPrimary.Metadata = &pipeline.MetricMetadata{
		FamilyName: "http_requests_total",
		Type:       pipeline.MetricTypeCounter,
		Help:       "Count of requests " + strings.Repeat("é", 600), // > 1024 bytes, multi-byte UTF-8
		Unit:       "req_" + strings.Repeat("€", 50),                // > 128 bytes, multi-byte UTF-8
	}

	sRawVal := makeSeries("http_requests_total", 1000,
		pipeline.LabelPair{Name: "env", Value: "staging"},
		pipeline.LabelPair{Name: "instance", Value: "192.0.2.10:8080"},
	)

	sHist := pipeline.SeriesRecord{
		Labels: []pipeline.LabelPair{
			{Name: "__name__", Value: "request_duration_seconds"},
			{Name: "route", Value: "/items"},
		},
		Metadata: &pipeline.MetricMetadata{
			FamilyName: "request_duration_seconds",
			Type:       pipeline.MetricTypeHistogram,
		},
		HistogramCount: 2,
		MinTimestampMs: 1000,
		MaxTimestampMs: 1010,
		HasTimestamp:   true,
		HasNonStale:    true,
	}

	sExemplarOnly := pipeline.SeriesRecord{
		Labels: []pipeline.LabelPair{
			{Name: "__name__", Value: "exemplar_only_metric"},
			{Name: "env", Value: "staging"},
		},
		ExemplarCount: 3,
		HasNonStale:   true,
	}

	res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
		sPrimary, sRawVal, sHist, sExemplarOnly,
	}), acceptedFwd())
	if err != nil {
		t.Fatalf("first Record failed: %v", err)
	}
	if res.SamplesRecorded != 2 || res.HistogramsRecorded != 2 || res.ExemplarsRecorded != 3 || res.SeriesOverflowed != 0 {
		t.Fatalf("unexpected RecordResult: %+v", res)
	}

	gen1 := cat.Generation()
	if gen1 == 0 {
		t.Fatal("expected Generation > 0 after inserts")
	}

	// Verify UTF-8-safe truncation on Help and Unit.
	metrics := cat.Metrics(baseTime.Add(10 * time.Second))
	if len(metrics) != 3 {
		t.Fatalf("expected 3 metrics, got %d", len(metrics))
	}
	byName := make(map[string]catalogue.MetricSnapshot, len(metrics))
	for _, m := range metrics {
		byName[m.Name] = m
	}

	httpM := byName["http_requests_total"]
	if httpM.Type != pipeline.MetricTypeCounter {
		t.Fatalf("expected counter type, got %v", httpM.Type)
	}
	if len(httpM.Help) > config.MaxHelpBytes || !utf8.ValidString(httpM.Help) {
		t.Fatalf("Help invalid UTF-8 or exceeded MaxHelpBytes: len=%d valid=%v", len(httpM.Help), utf8.ValidString(httpM.Help))
	}
	if len(httpM.Unit) > config.MaxUnitBytes || !utf8.ValidString(httpM.Unit) {
		t.Fatalf("Unit invalid UTF-8 or exceeded MaxUnitBytes: len=%d valid=%v", len(httpM.Unit), utf8.ValidString(httpM.Unit))
	}

	histM := byName["request_duration_seconds"]
	if !histM.HasNativeHistogram {
		t.Fatal("expected HasNativeHistogram == true for histogram metric")
	}
	exM := byName["exemplar_only_metric"]
	if exM.EstimatedDPM == nil || *exM.EstimatedDPM != 0 {
		t.Fatalf("expected 0 DPM for exemplar-only metric, got %v", exM.EstimatedDPM)
	}

	// Steady-state repeat series hits the read-first fast path without bumping Generation or duplicating series.
	sPrimaryRepeat := makeSeries("http_requests_total", 2000,
		pipeline.LabelPair{Name: "env", Value: "staging"},
		pipeline.LabelPair{Name: "method", Value: "GET"},
	)
	_, err = cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(15*time.Second), []pipeline.SeriesRecord{sPrimaryRepeat}), acceptedFwd())
	if err != nil {
		t.Fatalf("repeat Record failed: %v", err)
	}
	if cat.Generation() != gen1 {
		t.Fatalf("repeat existing series must not bump Generation: got %d, want %d", cat.Generation(), gen1)
	}
	if cat.Summary(baseTime.Add(15*time.Second)).CapturedSeries != 4 {
		t.Fatalf("repeat duplicated series: got %d, want 4", cat.Summary(baseTime.Add(15*time.Second)).CapturedSeries)
	}

	// Verify MetricDetail stores received values verbatim and excludes __name__.
	detail, ok := cat.MetricDetail(httpM.MetricID, 10, baseTime.Add(15*time.Second))
	if !ok {
		t.Fatal("MetricDetail returned ok=false for live metric")
	}
	var sawInstanceLabel bool
	for _, lbl := range detail.Labels {
		if lbl.Name == "__name__" {
			t.Fatal("MetricDetail.Labels must exclude __name__")
		}
		if lbl.Name == "instance" {
			sawInstanceLabel = true
			if lbl.DistinctValues != 1 || len(lbl.TopValues) != 1 {
				t.Fatalf("unexpected instance label stats: %+v", lbl)
			}
			if lbl.TopValues[0].Value != "192.0.2.10:8080" || lbl.TopValues[0].SeriesCount != 1 {
				t.Fatalf("unexpected label value: %+v", lbl.TopValues[0])
			}
		}
	}
	if !sawInstanceLabel {
		t.Fatal("missing instance label in MetricDetail")
	}

	// Verify VisitSeries copies sorted labels including __name__ and allows early termination.
	var visited int
	cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
		visited++
		if metricID == 0 || metricName == "" {
			t.Errorf("invalid metric in VisitSeries: id=%d name=%q", metricID, metricName)
		}
		if len(labels) != len(labelIDs) {
			t.Errorf("labels/labelIDs length mismatch: %d vs %d", len(labels), len(labelIDs))
		}
		var hasName bool
		for i := range labels {
			if i > 0 && labels[i-1].Name >= labels[i].Name {
				t.Errorf("VisitSeries labels not strictly sorted: %+v", labels)
			}
			if labels[i].Name == "__name__" {
				hasName = true
			}
			if labelIDs[i] == 0 {
				t.Errorf("zero labelID in VisitSeries for %q", labels[i].Name)
			}
		}
		if !hasName {
			t.Errorf("VisitSeries labels missing __name__: %+v", labels)
		}
		return visited < 2 // stop early after 2
	})
	if visited != 2 {
		t.Fatalf("VisitSeries early stop failed: visited=%d, want 2", visited)
	}

	// Verify VisitMetricSeries visits only the requested metric's series with matching labelIDs.
	targetMetric := metrics[0]
	var metricVisited int
	seenLabelIDs := make(map[string]uint32)
	cat.VisitMetricSeries(targetMetric.MetricID, func(labels []pipeline.LabelPair, labelIDs []uint32) bool {
		metricVisited++
		if len(labels) != len(labelIDs) {
			t.Errorf("VisitMetricSeries labels/labelIDs length mismatch: %d vs %d", len(labels), len(labelIDs))
		}
		var name string
		for i, lp := range labels {
			if labelIDs[i] == 0 {
				t.Errorf("zero labelID in VisitMetricSeries for %q", lp.Name)
			}
			if prev, ok := seenLabelIDs[lp.Name]; ok && prev != labelIDs[i] {
				t.Errorf("label %q ID changed across VisitMetricSeries: %d -> %d", lp.Name, prev, labelIDs[i])
			} else {
				seenLabelIDs[lp.Name] = labelIDs[i]
			}
			if lp.Name == "__name__" {
				name = lp.Value
			}
		}
		if name != targetMetric.Name {
			t.Errorf("VisitMetricSeries yielded metric %q, want %q", name, targetMetric.Name)
		}
		return true
	})
	if int64(metricVisited) != targetMetric.ActiveSeries {
		t.Fatalf("VisitMetricSeries visited %d series, want %d", metricVisited, targetMetric.ActiveSeries)
	}
	var stoppedAt int
	cat.VisitMetricSeries(targetMetric.MetricID, func([]pipeline.LabelPair, []uint32) bool {
		stoppedAt++
		return false
	})
	if stoppedAt != 1 {
		t.Fatalf("VisitMetricSeries early stop visited %d series, want 1", stoppedAt)
	}
}

func TestImmediateZeroRefcountReclamationAndStaleNaN(t *testing.T) {
	budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 20 * time.Minute,
		Budget:       budget,
	})
	defer cat.Close()

	// Stale-only unseen series must be a complete catalogue no-op while RecordResult still counts samples.
	unseenStale := pipeline.SeriesRecord{
		Labels: []pipeline.LabelPair{
			{Name: "__name__", Value: "never_seen_metric"},
			{Name: "instance", Value: "192.0.2.1:9100"},
		},
		SampleCount:    1,
		MinTimestampMs: 1000,
		MaxTimestampMs: 1000,
		HasTimestamp:   true,
		HasNonStale:    false,
		LastIsStale:    true,
	}
	res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{unseenStale}), acceptedFwd())
	if err != nil {
		t.Fatalf("stale-only Record failed: %v", err)
	}
	if res.SamplesRecorded != 1 || res.SeriesOverflowed != 0 {
		t.Fatalf("unexpected RecordResult for stale-only unseen: %+v", res)
	}
	if st := budget.Stats(); st.SeriesUsed != 0 || st.StringBytesUsed != 0 || st.MetricsUsed != 0 || st.LabelNamesUsed != 0 || st.LabelPairsUsed != 0 {
		t.Fatalf("unseen stale-only mutated budget: %+v", st)
	}
	if cat.Generation() != 0 {
		t.Fatalf("unseen stale-only bumped generation to %d", cat.Generation())
	}

	// Insert two series: one with a unique large label value and a unique label name.
	uniqueVal := strings.Repeat("v", 512)
	s1 := makeSeries("reclaim_metric", 1000,
		pipeline.LabelPair{Name: "shared", Value: "keep"},
		pipeline.LabelPair{Name: "ephemeral_key", Value: uniqueVal},
	)
	s2 := makeSeries("reclaim_metric", 1000,
		pipeline.LabelPair{Name: "shared", Value: "keep"},
		pipeline.LabelPair{Name: "other", Value: "stay"},
	)
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s1, s2}), acceptedFwd()); err != nil {
		t.Fatalf("insert failed: %v", err)
	}

	bytesBeforeStale := budget.Stats().StringBytesUsed
	if budget.Stats().SeriesUsed != 2 {
		t.Fatalf("expected 2 series, got %d", budget.Stats().SeriesUsed)
	}
	var ephLabelID uint32
	for _, l := range cat.LabelList(baseTime) {
		if l.Name == "ephemeral_key" {
			ephLabelID = l.LabelID
		}
	}
	if ephLabelID == 0 {
		t.Fatal("expected ephemeral_key in LabelList")
	}

	// Send StaleNaN for s1: must synchronously delete s1, reclaim uniqueVal and ephemeral_key immediately.
	s1Stale := s1
	s1Stale.MinTimestampMs = 2000
	s1Stale.MaxTimestampMs = 2000
	s1Stale.HasNonStale = false
	s1Stale.LastIsStale = true
	genBeforeStale := cat.Generation()
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(10*time.Second), []pipeline.SeriesRecord{s1Stale}), acceptedFwd()); err != nil {
		t.Fatalf("stale delete failed: %v", err)
	}

	if cat.Generation() <= genBeforeStale {
		t.Fatal("StaleNaN delete must increment Generation")
	}
	if st := budget.Stats(); st.SeriesUsed != 1 || st.LabelPairsUsed != 3 {
		t.Fatalf("unexpected counts after StaleNaN delete: %+v", st)
	}
	bytesAfterStale := budget.Stats().StringBytesUsed
	wantReclaimed := int64(len(uniqueVal) + len("ephemeral_key"))
	if bytesBeforeStale-bytesAfterStale != wantReclaimed {
		t.Fatalf("expected immediate reclamation of %d bytes, got %d (before=%d after=%d)",
			wantReclaimed, bytesBeforeStale-bytesAfterStale, bytesBeforeStale, bytesAfterStale)
	}
	if _, ok := cat.LabelDetail(ephLabelID, 10); ok {
		t.Fatal("evicted zero-refcount label ID should return ok=false")
	}

	// Reinsert s1: must work cleanly without double-decrement and assign a strictly newer monotonic label_id.
	s1Reinsert := s1
	s1Reinsert.MinTimestampMs = 3000
	s1Reinsert.MaxTimestampMs = 3000
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(20*time.Second), []pipeline.SeriesRecord{s1Reinsert}), acceptedFwd()); err != nil {
		t.Fatalf("reinsert failed: %v", err)
	}
	if st := budget.Stats(); st.SeriesUsed != 2 || st.StringBytesUsed != bytesBeforeStale {
		t.Fatalf("unexpected counts after reinsert: %+v (want bytes=%d)", st, bytesBeforeStale)
	}
	var newEphLabelID uint32
	for _, l := range cat.LabelList(baseTime.Add(20 * time.Second)) {
		if l.Name == "ephemeral_key" {
			newEphLabelID = l.LabelID
		}
	}
	if newEphLabelID <= ephLabelID {
		t.Fatalf("expected never-reused monotonic label ID > %d, got %d", ephLabelID, newEphLabelID)
	}

	// Evict everything via Sweep after activeWindow + DPM drain; verify full metric/label/value reclamation and monotonic metric_id.
	oldMetricID := cat.Metrics(baseTime.Add(20 * time.Second))[0].MetricID
	cat.Sweep(baseTime.Add(21 * time.Minute))
	if st := budget.Stats(); st.SeriesUsed != 0 || st.LabelPairsUsed != 0 || st.StringBytesUsed != 0 || st.MetricsUsed != 0 || st.LabelNamesUsed != 0 {
		t.Fatalf("expected zero live budget after full Sweep drain, got %+v", st)
	}
	if _, ok := cat.MetricDetail(oldMetricID, 10, baseTime.Add(21*time.Minute)); ok {
		t.Fatal("drained evicted metric ID should return ok=false")
	}

	// Re-insert metric after eviction: must get a new strictly higher metric_id.
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(22*time.Minute), []pipeline.SeriesRecord{s2}), acceptedFwd()); err != nil {
		t.Fatalf("reinsert after full drain failed: %v", err)
	}
	newMetricID := cat.Metrics(baseTime.Add(22 * time.Minute))[0].MetricID
	if newMetricID <= oldMetricID {
		t.Fatalf("expected never-reused monotonic metric ID > %d, got %d", oldMetricID, newMetricID)
	}
}

func TestCapEnforcementAllFiveReasons(t *testing.T) {
	t.Run("series_limit_registers_unseen_metric_and_overflow_samples", func(t *testing.T) {
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxSeriesGlobal = 2
		budget := catalogue.NewGlobalBudget(cfg)
		cat := catalogue.New(catalogue.Options{Budget: budget})
		defer cat.Close()

		batch := makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("m_one", 1000, pipeline.LabelPair{Name: "k", Value: "v1"}),
			makeSeries("m_one", 1000, pipeline.LabelPair{Name: "k", Value: "v2"}),
			// 3rd series hits series_limit on an unseen metric m_overflow with a brand-new label value "never_interned".
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "m_overflow"},
					{Name: "unused_lbl", Value: "never_interned_big_value_" + strings.Repeat("x", 100)},
				},
				SampleCount:    5,
				MinTimestampMs: 1000,
				MaxTimestampMs: 1000,
				HasTimestamp:   true,
				HasNonStale:    true,
			},
		})
		bytesBeforeOverflow := int64(0)
		// First record 2 series to measure exact string bytes before overflow.
		_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, batch.Input.Series[:2]), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		bytesBeforeOverflow = budget.Stats().StringBytesUsed

		res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, batch.Input.Series[2:]), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		if res.SeriesOverflowed != 1 || res.SamplesRecorded != 5 {
			t.Fatalf("unexpected result: %+v", res)
		}
		sum := cat.Summary(baseTime)
		if !sum.CapReached || sum.CapReason != "series_limit" {
			t.Fatalf("expected series_limit, got %+v", sum)
		}
		// Unseen metric m_overflow must be registered with OverflowSamples == 5, while valueTable/labelNames were NOT mutated for unused_lbl!
		bytesDelta := budget.Stats().StringBytesUsed - bytesBeforeOverflow
		if bytesDelta != int64(len("m_overflow")) {
			t.Fatalf("expected only metric name bytes (%d) added on series_limit overflow, got delta=%d", len("m_overflow"), bytesDelta)
		}
		var foundOverflowMetric bool
		for _, m := range cat.Metrics(baseTime) {
			if m.Name == "m_overflow" {
				foundOverflowMetric = true
				if m.ActiveSeries != 0 || m.OverflowSamples != 5 {
					t.Fatalf("unexpected m_overflow snapshot: %+v", m)
				}
			}
		}
		if !foundOverflowMetric {
			t.Fatal("expected unseen metric m_overflow to register during series_limit")
		}
	})

	t.Run("label_pair_limit", func(t *testing.T) {
		// max_series=2 gives a 32-pair cap (16 * 2). Series 1 has 17 label
		// pairs (fits). Series 2 has 17 label pairs (total 34 > 32 -> capped)
		// while the series cap still has room.
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxSeriesGlobal = 2
		budget := catalogue.NewGlobalBudget(cfg)
		cat := catalogue.New(catalogue.Options{Budget: budget})
		defer cat.Close()

		s1 := wideSeries("wide_m", 1, 16)
		s2 := wideSeries("wide_m", 2, 16)
		_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s1}), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		bytesAfterS1 := budget.Stats().StringBytesUsed

		res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s2}), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		if res.SeriesOverflowed != 1 {
			t.Fatalf("expected 1 overflowed series, got %d", res.SeriesOverflowed)
		}
		sum := cat.Summary(baseTime)
		if !sum.CapReached || sum.CapReason != "label_pair_limit" || sum.CapturedSeries != 1 {
			t.Fatalf("unexpected summary: %+v", sum)
		}
		if budget.Stats().StringBytesUsed != bytesAfterS1 {
			t.Fatalf("valueTable mutated on label_pair_limit: before=%d after=%d", bytesAfterS1, budget.Stats().StringBytesUsed)
		}
	})

	t.Run("metric_limit", func(t *testing.T) {
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxMetricsGlobal = 2
		budget := catalogue.NewGlobalBudget(cfg)
		cat := catalogue.New(catalogue.Options{Budget: budget})
		defer cat.Close()

		_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("m1", 1000),
			makeSeries("m2", 1000),
			makeSeries("m3", 1000, pipeline.LabelPair{Name: "x", Value: "should_not_intern"}),
		}), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		sum := cat.Summary(baseTime)
		if !sum.CapReached || sum.CapReason != "metric_limit" || sum.MetricCount != 2 || sum.CapturedSeries != 2 {
			t.Fatalf("unexpected summary on metric_limit: %+v", sum)
		}
		if budget.Stats().LabelNamesUsed != 1 { // only __name__
			t.Fatalf("expected only __name__ label registered, got %d", budget.Stats().LabelNamesUsed)
		}
	})

	t.Run("label_name_limit", func(t *testing.T) {
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxLabelNamesGlobal = 2
		budget := catalogue.NewGlobalBudget(cfg)
		cat := catalogue.New(catalogue.Options{Budget: budget})
		defer cat.Close()

		_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("m1", 1000, pipeline.LabelPair{Name: "env", Value: "prod"}),
		}), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		bytesBefore := budget.Stats().StringBytesUsed
		res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("m1", 1000, pipeline.LabelPair{Name: "extra_label", Value: "val"}),
		}), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		if res.SeriesOverflowed != 1 {
			t.Fatalf("expected overflow on label_name_limit, got %+v", res)
		}
		sum := cat.Summary(baseTime)
		if !sum.CapReached || sum.CapReason != "label_name_limit" || sum.CapturedSeries != 1 {
			t.Fatalf("unexpected summary: %+v", sum)
		}
		if budget.Stats().StringBytesUsed != bytesBefore {
			t.Fatalf("string bytes leaked on label_name_limit: before=%d after=%d", bytesBefore, budget.Stats().StringBytesUsed)
		}
	})

	t.Run("string_memory_with_mid_series_rollback", func(t *testing.T) {
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxStringBytesGlobal = 120
		budget := catalogue.NewGlobalBudget(cfg)
		cat := catalogue.New(catalogue.Options{Budget: budget})
		defer cat.Close()

		_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("m1", 1000, pipeline.LabelPair{Name: "a", Value: "small"}),
		}), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		stBefore := budget.Stats()

		// Second series fits label "a"="ok_val_1" (8 bytes) but blows budget on label "b" (200 bytes) -> must roll back "ok_val_1" and label "b" cleanly!
		res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("m1", 1000,
				pipeline.LabelPair{Name: "a", Value: "ok_val_1"},
				pipeline.LabelPair{Name: "b", Value: strings.Repeat("z", 200)},
			),
		}), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		if res.SeriesOverflowed != 1 {
			t.Fatalf("expected 1 overflowed series, got %+v", res)
		}
		sum := cat.Summary(baseTime)
		if !sum.CapReached || sum.CapReason != "string_memory" || sum.CapturedSeries != 1 {
			t.Fatalf("unexpected summary: %+v", sum)
		}
		stAfter := budget.Stats()
		if stAfter != stBefore {
			t.Fatalf("mid-series string_memory rollback leaked state: before=%+v after=%+v", stBefore, stAfter)
		}
	})
}

func TestHLLOverflowDecayCustomActiveWindow(t *testing.T) {
	// Custom -active-window = 4m -> 4 buckets of 1m each.
	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxSeriesGlobal = 1
	budget := catalogue.NewGlobalBudget(cfg)
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 4 * time.Minute,
		Budget:       budget,
	})
	defer cat.Close()

	// Fill the 1 captured slot.
	_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
		makeSeries("cap_m", 1000, pipeline.LabelPair{Name: "id", Value: "kept"}),
	}), acceptedFwd())
	if err != nil {
		t.Fatal(err)
	}

	// Wave 1 at T0: 2000 distinct overflow series -> bucket 0.
	wave1 := make([]pipeline.SeriesRecord, 2000)
	for i := range wave1 {
		wave1[i] = makeSeries("cap_m", 1000, pipeline.LabelPair{Name: "id", Value: fmt.Sprintf("w1-%d", i)})
	}
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, wave1), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	est1 := cat.Summary(baseTime).OverflowEstimatedSeries
	if est1 < 1700 || est1 > 2300 {
		t.Fatalf("wave 1 HLL estimate out of expected band [1700, 2300]: got %d", est1)
	}

	// Wave 2 at T0 + 2m: 2000 more distinct overflow series -> bucket 2 (total active ~4000).
	wave2 := make([]pipeline.SeriesRecord, 2000)
	for i := range wave2 {
		wave2[i] = makeSeries("cap_m", 2000, pipeline.LabelPair{Name: "id", Value: fmt.Sprintf("w2-%d", i)})
	}
	t2 := baseTime.Add(2 * time.Minute)
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, t2, wave2), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	est2 := cat.Summary(t2).OverflowEstimatedSeries
	if est2 < 3400 || est2 > 4600 {
		t.Fatalf("wave 1+2 HLL estimate out of expected band [3400, 4600]: got %d", est2)
	}

	// At T0 + 4m: Sweep expires bucket 0 (wave 1), leaving bucket 2 (wave 2 ~2000).
	t4 := baseTime.Add(4 * time.Minute)
	cat.Sweep(t4)
	estAfterHalfDecay := cat.Summary(t4).OverflowEstimatedSeries
	if estAfterHalfDecay < 1700 || estAfterHalfDecay > 2300 {
		t.Fatalf("after bucket 0 expiry expected ~2000 [1700, 2300], got %d", estAfterHalfDecay)
	}

	// At T0 + 6m: Sweep expires bucket 2 as well -> estimate must decay cleanly to 0.
	t6 := baseTime.Add(6 * time.Minute)
	cat.Sweep(t6)
	if estFinal := cat.Summary(t6).OverflowEstimatedSeries; estFinal != 0 {
		t.Fatalf("expected 0 overflow estimate after full activeWindow decay, got %d", estFinal)
	}
}

func TestTimestampsAnomaliesAndForwardResultSemantics(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})
	defer cat.Close()

	// Batch 1 (accepted): multi-sample series with 1 intra-batch OOO and 1 intra-batch dup, range [1000, 3000].
	s1 := pipeline.SeriesRecord{
		Labels: []pipeline.LabelPair{
			{Name: "__name__", Value: "ts_metric"},
			{Name: "env", Value: "test"},
		},
		SampleCount:             4,
		MinTimestampMs:          1000,
		MaxTimestampMs:          3000,
		HasTimestamp:            true,
		HasNonStale:             true,
		OutOfOrderCount:         1,
		DuplicateTimestampCount: 1,
	}
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s1}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	sum := cat.Summary(baseTime)
	if sum.OutOfOrderSamples != 1 || sum.DuplicateTimestampSamples != 1 {
		t.Fatalf("batch 1 anomalies: got ooo=%d dup=%d, want 1, 1", sum.OutOfOrderSamples, sum.DuplicateTimestampSamples)
	}

	// Batch 2 (accepted): cross-batch OOO (MinTimestampMs 2500 < last 3000) + 2 intra-batch OOO, MaxTimestampMs 4000.
	s2 := s1
	s2.SampleCount = 3
	s2.MinTimestampMs = 2500
	s2.MaxTimestampMs = 4000
	s2.OutOfOrderCount = 2
	s2.DuplicateTimestampCount = 0
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(10*time.Second), []pipeline.SeriesRecord{s2}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	sum = cat.Summary(baseTime.Add(10 * time.Second))
	if sum.OutOfOrderSamples != 4 || sum.DuplicateTimestampSamples != 1 {
		t.Fatalf("batch 2 anomalies: got ooo=%d dup=%d, want 4, 1", sum.OutOfOrderSamples, sum.DuplicateTimestampSamples)
	}

	// Batch 3 (accepted): cross-batch duplicate (MinTimestampMs 4000 == last 4000).
	s3 := s1
	s3.SampleCount = 1
	s3.MinTimestampMs = 4000
	s3.MaxTimestampMs = 4000
	s3.OutOfOrderCount = 0
	s3.DuplicateTimestampCount = 0
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(20*time.Second), []pipeline.SeriesRecord{s3}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	sum = cat.Summary(baseTime.Add(20 * time.Second))
	if sum.OutOfOrderSamples != 4 || sum.DuplicateTimestampSamples != 2 {
		t.Fatalf("batch 3 anomalies: got ooo=%d dup=%d, want 4, 2", sum.OutOfOrderSamples, sum.DuplicateTimestampSamples)
	}

	// Batch 4 (!Accepted && Retryable = 503): indexes unseen series, increments DownstreamRejectedBatches,
	// skips DPM & anomaly increments & lastSampleTimestampMs update so a subsequent retry does not double-count.
	dpmBeforeRetry := *cat.Summary(baseTime.Add(20 * time.Second)).EstimatedDPM
	sRetryExisting := s1
	sRetryExisting.SampleCount = 10
	sRetryExisting.MinTimestampMs = 5000
	sRetryExisting.MaxTimestampMs = 5000
	sRetryExisting.OutOfOrderCount = 0
	sRetryExisting.DuplicateTimestampCount = 0
	sRetryUnseen := makeSeries("ts_metric", 5000, pipeline.LabelPair{Name: "env", Value: "retry_new"})

	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(20*time.Second), []pipeline.SeriesRecord{sRetryExisting, sRetryUnseen}), pipeline.ForwardResult{Accepted: false, Retryable: true}); err != nil {
		t.Fatal(err)
	}
	sumAfterRetryFail := cat.Summary(baseTime.Add(20 * time.Second))
	if sumAfterRetryFail.CapturedSeries != 2 {
		t.Fatalf("retryable failure should still index unseen series: got %d, want 2", sumAfterRetryFail.CapturedSeries)
	}
	if sumAfterRetryFail.DownstreamRejectedBatches != 1 {
		t.Fatalf("expected DownstreamRejectedBatches=1, got %d", sumAfterRetryFail.DownstreamRejectedBatches)
	}
	if math.Abs(*sumAfterRetryFail.EstimatedDPM-dpmBeforeRetry) > 1e-9 {
		t.Fatalf("retryable failure must not increment DPM: before=%v after=%v", dpmBeforeRetry, *sumAfterRetryFail.EstimatedDPM)
	}

	// Retry of Batch 4 now succeeds (Accepted=true): must NOT trigger a false duplicate timestamp on ts=5000!
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(20*time.Second), []pipeline.SeriesRecord{sRetryExisting, sRetryUnseen}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	sumAfterRetryOK := cat.Summary(baseTime.Add(20 * time.Second))
	if sumAfterRetryOK.DuplicateTimestampSamples != 2 {
		t.Fatalf("retry after retryable failure falsely counted duplicate: got %d, want 2", sumAfterRetryOK.DuplicateTimestampSamples)
	}

	// Batch 5 (!Accepted && !Retryable = 400): commits anomalies (OOO) without incrementing DPM.
	dpmBefore400 := *cat.Summary(baseTime.Add(20 * time.Second)).EstimatedDPM
	s400 := s1
	s400.SampleCount = 5
	s400.MinTimestampMs = 1500 // < 5000 -> cross-batch OOO
	s400.MaxTimestampMs = 1500
	s400.OutOfOrderCount = 0
	s400.DuplicateTimestampCount = 0
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(20*time.Second), []pipeline.SeriesRecord{s400}), pipeline.ForwardResult{Accepted: false, Retryable: false}); err != nil {
		t.Fatal(err)
	}
	sumAfter400 := cat.Summary(baseTime.Add(20 * time.Second))
	if sumAfter400.OutOfOrderSamples != 5 {
		t.Fatalf("non-retryable 400 must record OOO anomaly: got %d, want 5", sumAfter400.OutOfOrderSamples)
	}
	if sumAfter400.DownstreamRejectedBatches != 2 {
		t.Fatalf("expected DownstreamRejectedBatches=2, got %d", sumAfter400.DownstreamRejectedBatches)
	}
	if math.Abs(*sumAfter400.EstimatedDPM-dpmBefore400) > 1e-9 {
		t.Fatalf("non-retryable 400 must not increment DPM: before=%v after=%v", dpmBefore400, *sumAfter400.EstimatedDPM)
	}
}

func TestPRW1FamilyMetadataSuffixBackfillAndReaping(t *testing.T) {
	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxFamilyMetadataGlobal = 3
	budget := catalogue.NewGlobalBudget(cfg)
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 10 * time.Minute,
		Budget:       budget,
	})
	defer cat.Close()

	// Step 1: Ingest PRW 1.0 series BEFORE metadata arrives (all 6 canonical suffixes + exact).
	_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW1, baseTime, []pipeline.SeriesRecord{
		makeSeries("jobs_total", 1000),
		makeSeries("latency_bucket", 1000, pipeline.LabelPair{Name: "le", Value: "0.5"}),
		makeSeries("latency_sum", 1000),
		makeSeries("latency_count", 1000),
		makeSeries("jobs_created", 1000),
		makeSeries("build_info", 1000),
		makeSeries("exact_gauge", 1000),
	}), acceptedFwd())
	if err != nil {
		t.Fatal(err)
	}

	// Step 2: Send PRW 1.0 metadata-only batch (0 series!) — must retroactively hydrate existing metrics and NOT start DPM clock.
	_, err = cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW1, baseTime.Add(5*time.Second), nil,
		pipeline.MetricMetadata{FamilyName: "jobs", Type: pipeline.MetricTypeCounter, Help: "Processed jobs", Unit: "jobs"},
		pipeline.MetricMetadata{FamilyName: "latency", Type: pipeline.MetricTypeHistogram, Help: "Job latency", Unit: "seconds"},
		pipeline.MetricMetadata{FamilyName: "build", Type: pipeline.MetricTypeInfo, Help: "Build metadata"},
	), acceptedFwd())
	if err != nil {
		t.Fatal(err)
	}
	// 4th family hits MaxFamilyMetadataGlobal=3 (should not exceed cap, but exact_gauge already exists so can still be updated).
	_, err = cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW1, baseTime.Add(5*time.Second), nil,
		pipeline.MetricMetadata{FamilyName: "exact_gauge", Type: pipeline.MetricTypeGauge, Help: "Exact match"},
	), acceptedFwd())
	if err != nil {
		t.Fatal(err)
	}
	if budget.Stats().FamilyMetadataUsed != 3 {
		t.Fatalf("expected FamilyMetadataUsed capped at 3, got %d", budget.Stats().FamilyMetadataUsed)
	}

	byName := make(map[string]catalogue.MetricSnapshot)
	for _, m := range cat.Metrics(baseTime.Add(10 * time.Second)) {
		byName[m.Name] = m
	}
	checks := map[string]struct {
		typ  pipeline.MetricType
		help string
	}{
		"jobs_total":     {pipeline.MetricTypeCounter, "Processed jobs"},
		"jobs_created":   {pipeline.MetricTypeCounter, "Processed jobs"},
		"latency_bucket": {pipeline.MetricTypeHistogram, "Job latency"},
		"latency_sum":    {pipeline.MetricTypeHistogram, "Job latency"},
		"latency_count":  {pipeline.MetricTypeHistogram, "Job latency"},
		"build_info":     {pipeline.MetricTypeInfo, "Build metadata"},
		"exact_gauge":    {pipeline.MetricTypeGauge, "Exact match"},
	}
	for name, want := range checks {
		got, ok := byName[name]
		if !ok {
			t.Fatalf("missing metric %q", name)
		}
		if got.Type != want.typ || got.Help != want.help {
			t.Fatalf("metric %q: got type=%v help=%q, want type=%v help=%q", name, got.Type, got.Help, want.typ, want.help)
		}
	}

	// Step 3: Future metric arriving later with _total suffix is hydrated automatically from familyMetadata.
	_, err = cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW1, baseTime.Add(1*time.Minute), []pipeline.SeriesRecord{
		makeSeries("latency_created", 2000),
	}), acceptedFwd())
	if err != nil {
		t.Fatal(err)
	}
	var foundFuture bool
	for _, m := range cat.Metrics(baseTime.Add(1 * time.Minute)) {
		if m.Name == "latency_created" {
			foundFuture = true
			if m.Type != pipeline.MetricTypeHistogram || m.Help != "Job latency" || m.Unit != "seconds" {
				t.Fatalf("future metric not hydrated from familyMetadata: %+v", m)
			}
		}
	}
	if !foundFuture {
		t.Fatal("missing latency_created metric")
	}

	// Step 4: Sweep past activeWindow -> evicts all series, metrics, and stale unmatched familyMetadata.
	cat.Sweep(baseTime.Add(12 * time.Minute))
	if st := budget.Stats(); st.FamilyMetadataUsed != 0 || st.StringBytesUsed != 0 || st.MetricsUsed != 0 {
		t.Fatalf("expected unused familyMetadata reaped after activeWindow, got %+v", st)
	}
}

func TestClampedDPMWarmupAndSingleExpositionScrape(t *testing.T) {
	// 1. Streaming PRW 2.0 warm-up clamping: [10s, 5m].
	streamCat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})
	defer streamCat.Close()

	if _, dpm := streamCat.IngestDPM(baseTime); dpm != nil {
		t.Fatalf("expected nil DPM before any ingest, got %v", *dpm)
	}

	// Record 60 samples at T0 via PRW 2.0.
	rec := makeSeries("stream_counter", 1000)
	rec.SampleCount = 60
	if _, err := streamCat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}

	// At T0 + 2s (< 10s): clamped to 10s (1/6 min) -> 60 / (1/6) = 360 DPM.
	_, dpm2s := streamCat.IngestDPM(baseTime.Add(2 * time.Second))
	if dpm2s == nil || math.Abs(*dpm2s-360.0) > 1e-6 {
		t.Fatalf("at +2s expected clamped 360.0 DPM, got %v", dpm2s)
	}

	// At T0 + 30s (0.5 min): 60 / 0.5 = 120 DPM.
	_, dpm30s := streamCat.IngestDPM(baseTime.Add(30 * time.Second))
	if dpm30s == nil || math.Abs(*dpm30s-120.0) > 1e-6 {
		t.Fatalf("at +30s expected 120.0 DPM, got %v", dpm30s)
	}

	// At T0 + 4m50s (within 5m ring): elapsed = 4m50s = 290/60 min -> 60 / (290/60) = 3600/290.
	_, dpm4m50 := streamCat.IngestDPM(baseTime.Add(290 * time.Second))
	want4m50 := 60.0 / (290.0 / 60.0)
	if dpm4m50 == nil || math.Abs(*dpm4m50-want4m50) > 1e-6 {
		t.Fatalf("at +4m50s expected %v DPM, got %v", want4m50, dpm4m50)
	}

	// Add 300 more samples at T0 + 6m; at T0 + 6m elapsed is clamped to 5m, old T0 samples expired -> 300 / 5 = 60 DPM.
	rec2 := makeSeries("stream_counter", 2000)
	rec2.SampleCount = 300
	if _, err := streamCat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(6*time.Minute), []pipeline.SeriesRecord{rec2}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	_, dpm6m := streamCat.IngestDPM(baseTime.Add(6 * time.Minute))
	if dpm6m == nil || math.Abs(*dpm6m-60.0) > 1e-6 {
		t.Fatalf("at +6m expected clamped 5m window = 60.0 DPM, got %v", dpm6m)
	}

	// 2. Single-upload exposition returns nil DPM until a second scrape at a different timestamp arrives.
	expoCat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})
	defer expoCat.Close()

	if _, err := expoCat.Record(context.Background(), makeBatch(pipeline.ProtocolExposition, baseTime, []pipeline.SeriesRecord{
		makeSeries("expo_metric", 1000),
	}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	if _, dpm := expoCat.IngestDPM(baseTime.Add(1 * time.Minute)); dpm != nil {
		t.Fatalf("single exposition scrape must return nil DPM, got %v", *dpm)
	}
	if m := expoCat.Metrics(baseTime.Add(1 * time.Minute))[0]; m.EstimatedDPM != nil {
		t.Fatalf("single exposition scrape MetricSnapshot.EstimatedDPM must be nil, got %v", *m.EstimatedDPM)
	}

	// Second exposition upload at T0 + 1m produces non-nil DPM (2 samples / 1 min = 2.0 DPM).
	if _, err := expoCat.Record(context.Background(), makeBatch(pipeline.ProtocolExposition, baseTime.Add(1*time.Minute), []pipeline.SeriesRecord{
		makeSeries("expo_metric", 2000),
	}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	_, expoDPM := expoCat.IngestDPM(baseTime.Add(1 * time.Minute))
	if expoDPM == nil || math.Abs(*expoDPM-2.0) > 1e-6 {
		t.Fatalf("two exposition scrapes expected 2.0 DPM, got %v", expoDPM)
	}
}

func TestLazyExactPerLabelTopKAfterEvictionAndMemoisedLabelList(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 5 * time.Minute})
	defer cat.Close()

	// Insert 3 series at T0 with env="old" and 2 series at T0+3m with env="fresh".
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
		makeSeries("app_metric", 1000, pipeline.LabelPair{Name: "env", Value: "old"}, pipeline.LabelPair{Name: "id", Value: "1"}),
		makeSeries("app_metric", 1000, pipeline.LabelPair{Name: "env", Value: "old"}, pipeline.LabelPair{Name: "id", Value: "2"}),
		makeSeries("app_metric", 1000, pipeline.LabelPair{Name: "env", Value: "old"}, pipeline.LabelPair{Name: "id", Value: "3"}),
	}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	t3 := baseTime.Add(3 * time.Minute)
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, t3, []pipeline.SeriesRecord{
		makeSeries("app_metric", 2000, pipeline.LabelPair{Name: "env", Value: "fresh"}, pipeline.LabelPair{Name: "id", Value: "4"}),
		makeSeries("app_metric", 2000, pipeline.LabelPair{Name: "env", Value: "fresh"}, pipeline.LabelPair{Name: "id", Value: "5"}),
	}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}

	// Verify LabelList excludes __name__ and returns an isolated copy (mutating returned slice does not corrupt cache).
	labels1 := cat.LabelList(t3)
	if len(labels1) != 2 {
		t.Fatalf("expected 2 labels (env, id), got %+v", labels1)
	}
	var envLabelID, idLabelID uint32
	for _, l := range labels1 {
		if l.Name == "id" {
			idLabelID = l.LabelID
		}
		if l.Name == "__name__" {
			t.Fatal("LabelList must exclude __name__")
		}
		if l.Name == "env" {
			envLabelID = l.LabelID
			if l.DistinctValues != 2 || l.MetricCount != 1 {
				t.Fatalf("unexpected env LabelSummary before eviction: %+v", l)
			}
		}
	}
	labels1[0].Name = "mutated_by_caller"
	labels2 := cat.LabelList(t3)
	if labels2[0].Name == "mutated_by_caller" {
		t.Fatal("LabelList cache corrupted by caller slice mutation")
	}

	// Before eviction: top value for env is "old" (3), then "fresh" (2).
	ldBefore, ok := cat.LabelDetail(envLabelID, 1)
	if !ok || len(ldBefore.TopValues) != 1 || ldBefore.TopValues[0].Value != "old" || ldBefore.TopValues[0].SeriesCount != 3 {
		t.Fatalf("unexpected LabelDetail before eviction: ok=%v %+v", ok, ldBefore)
	}

	// All id values tie. Both detail reads must keep the first two values
	// lexically, including the tie at the cutoff.
	wantTop := []catalogue.ValueCount{{Value: "1", SeriesCount: 1}, {Value: "2", SeriesCount: 1}}
	ldID, ok := cat.LabelDetail(idLabelID, 2)
	if !ok || ldID.Label.DistinctValues != 5 || !slices.Equal(ldID.TopValues, wantTop) {
		t.Fatalf("LabelDetail(id) = %+v, %v; want 5 distinct and top %+v", ldID, ok, wantTop)
	}
	metric, ok := cat.MetricDetail(cat.Metrics(t3)[0].MetricID, 2, t3)
	if !ok || len(metric.Labels) != 2 || metric.Labels[0].Name != "id" ||
		metric.Labels[0].DistinctValues != 5 || !slices.Equal(metric.Labels[0].TopValues, wantTop) {
		t.Fatalf("MetricDetail = %+v, %v; want id first with 5 distinct and top %+v", metric, ok, wantTop)
	}

	// Sweep at T0 + 6m: evicts all 3 "old" series, keeps 2 "fresh" series.
	t6 := baseTime.Add(6 * time.Minute)
	cat.Sweep(t6)

	// After eviction: lazy exact LabelDetail and MetricDetail must immediately show ONLY "fresh" (2), DistinctValues == 1!
	ldAfter, ok := cat.LabelDetail(envLabelID, 10)
	if !ok {
		t.Fatal("expected env label still alive after partial eviction")
	}
	if ldAfter.Label.DistinctValues != 1 || len(ldAfter.TopValues) != 1 || ldAfter.TopValues[0].Value != "fresh" || ldAfter.TopValues[0].SeriesCount != 2 {
		t.Fatalf("lazy exact LabelDetail failed after eviction: %+v", ldAfter)
	}

	metricID := cat.Metrics(t6)[0].MetricID
	mdAfter, ok := cat.MetricDetail(metricID, 10, t6)
	if !ok {
		t.Fatal("expected MetricDetail ok=true")
	}
	for _, lbl := range mdAfter.Labels {
		if lbl.Name == "env" {
			if lbl.DistinctValues != 1 || len(lbl.TopValues) != 1 || lbl.TopValues[0].Value != "fresh" || lbl.TopValues[0].SeriesCount != 2 {
				t.Fatalf("lazy exact MetricDetail failed after eviction: %+v", lbl)
			}
		}
	}

	// LabelDetail.Metrics must cap at 100 sorted metric names.
	many := make([]pipeline.SeriesRecord, 120)
	for i := range many {
		many[i] = makeSeries(fmt.Sprintf("cap_metric_%03d", i), 3000, pipeline.LabelPair{Name: "env", Value: "fresh"})
	}
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, t6, many), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	ldMany, ok := cat.LabelDetail(envLabelID, 5)
	if !ok {
		t.Fatal("expected env LabelDetail ok=true")
	}
	if ldMany.Label.MetricCount != 121 {
		t.Fatalf("expected MetricCount=121, got %d", ldMany.Label.MetricCount)
	}
	if len(ldMany.Metrics) != catalogue.MaxLabelDetailMetrics {
		t.Fatalf("expected Metrics capped at %d, got %d", catalogue.MaxLabelDetailMetrics, len(ldMany.Metrics))
	}
	for i := 1; i < len(ldMany.Metrics); i++ {
		if ldMany.Metrics[i-1] >= ldMany.Metrics[i] {
			t.Fatalf("LabelDetail.Metrics not sorted at index %d: %q >= %q", i, ldMany.Metrics[i-1], ldMany.Metrics[i])
		}
	}
}

func TestConcurrentShardedAccessPurgeAndCloseRace(t *testing.T) {
	budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 10 * time.Minute,
		Budget:       budget,
	})

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// 8 concurrent writer goroutines exercising both fast path, slow path, and StaleNaN.
	for w := range 8 {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for step := range 80 {
				select {
				case <-stop:
					return
				default:
				}
				rec := makeSeries(
					fmt.Sprintf("conc_metric_%d", workerID%4),
					int64(1000+step*10),
					pipeline.LabelPair{Name: "worker", Value: fmt.Sprintf("w%d", workerID)},
					pipeline.LabelPair{Name: "slot", Value: fmt.Sprintf("s%d", step%12)},
				)
				if step%15 == 14 {
					rec.HasNonStale = false
					rec.LastIsStale = true
				}
				_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(time.Duration(step)*time.Second), []pipeline.SeriesRecord{rec}), acceptedFwd())
				if err != nil && !errors.Is(err, catalogue.ErrClosed) {
					t.Errorf("unexpected Record error: %v", err)
					return
				}
			}
		}(w)
	}

	// 4 concurrent reader goroutines exercising every read method + VisitSeries + Sweep.
	for r := range 4 {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			for i := range 60 {
				now := baseTime.Add(time.Duration(i) * time.Second)
				_ = cat.Summary(now)
				_ = cat.Generation()
				_, _ = cat.IngestDPM(now)
				metrics := cat.Metrics(now)
				if len(metrics) > 0 {
					_, _ = cat.MetricDetail(metrics[0].MetricID, 5, now)
				}
				labels := cat.LabelList(now)
				if len(labels) > 0 {
					_, _ = cat.LabelDetail(labels[0].LabelID, 5)
				}
				cat.VisitSeries(func(_ uint32, _ string, _ []pipeline.LabelPair, _ []uint32) bool {
					return true
				})
				shardIdx := 0
				cat.VisitShards(func() (int, bool) {
					shardIdx++
					return shardIdx - 1, shardIdx <= cat.NumShards()
				}, func(_ int, _ uint32, _ string, _ []pipeline.LabelPair, _ []uint32) bool {
					return true
				})
				cat.VisitMetrics(now, func(_ uint32, _ string, _ pipeline.MetricType, _ int64, _ *float64) bool {
					return true
				})
				if readerID == 0 && i%10 == 5 {
					cat.Sweep(now)
				}
			}
		}(r)
	}

	// Concurrent Purge() barrier calls mid-flight.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 5 {
			time.Sleep(2 * time.Millisecond)
			cat.Purge()
		}
	}()

	wg.Wait()
	close(stop)

	// Concurrent idempotent Close() calls alongside late Record attempts.
	var closeWG sync.WaitGroup
	for range 4 {
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			cat.Close()
		}()
	}
	closeWG.Wait()

	// Post-Close Record must return ErrClosed.
	_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
		makeSeries("after_close", 1000),
	}), acceptedFwd())
	if !errors.Is(err, catalogue.ErrClosed) {
		t.Fatalf("expected ErrClosed after Close(), got %v", err)
	}

	// GlobalBudget must have zero leaked counters.
	if st := budget.Stats(); st != (catalogue.BudgetStats{}) {
		t.Fatalf("leaked global budget after concurrent Purge/Close: %+v", st)
	}
}

func TestVisitCallbacksDoNotHoldShardOrMetaLocksAndSupportEarlyStop(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})
	defer cat.Close()

	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
		makeSeries("m_a", 1000, pipeline.LabelPair{Name: "k", Value: "1"}),
		makeSeries("m_b", 1000, pipeline.LabelPair{Name: "k", Value: "2"}),
		makeSeries("m_c", 1000, pipeline.LabelPair{Name: "k", Value: "3"}),
	}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}

	// Calling Record inside VisitSeries callback would immediately deadlock if shard/meta/value locks were held.
	var reentrantRecorded bool
	cat.VisitSeries(func(_ uint32, _ string, _ []pipeline.LabelPair, _ []uint32) bool {
		if !reentrantRecorded {
			reentrantRecorded = true
			if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(5*time.Second), []pipeline.SeriesRecord{
				makeSeries("m_a", 2000, pipeline.LabelPair{Name: "k", Value: "new_during_visit"}),
			}), acceptedFwd()); err != nil {
				t.Errorf("Record during VisitSeries callback failed: %v", err)
			}
		}
		return true
	})
	if !reentrantRecorded {
		t.Fatal("VisitSeries visited 0 series")
	}

	// VisitMetrics early stop and callback freedom from metaMu.
	var visitedMetrics []string
	cat.VisitMetrics(baseTime.Add(10*time.Second), func(_ uint32, name string, _ pipeline.MetricType, _ int64, _ *float64) bool {
		visitedMetrics = append(visitedMetrics, name)
		return len(visitedMetrics) < 2
	})
	if len(visitedMetrics) != 2 {
		t.Fatalf("VisitMetrics early stop failed: got %v, want 2 items", visitedMetrics)
	}
}

func TestDrainedMetricWaitForDPMOverflowLifetimeAndExemplarKeepalive(t *testing.T) {
	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxSeriesGlobal = 2
	budget := catalogue.NewGlobalBudget(cfg)
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 10 * time.Minute,
		Budget:       budget,
	})
	defer cat.Close()

	// Insert s1 (normal) and s2 (normal), plus s3 (overflow on unseen metric m_over).
	s1 := makeSeries("m_stale_dpm", 1000, pipeline.LabelPair{Name: "k", Value: "1"})
	s2 := makeSeries("m_keepalive", 1000, pipeline.LabelPair{Name: "k", Value: "2"})
	s3 := makeSeries("m_over", 1000, pipeline.LabelPair{Name: "k", Value: "3"})
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s1, s2, s3}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}

	// Delete s1 via StaleNaN at T0+1m: m_stale_dpm has activeSeries=0, but non-zero DPM ring so stays alive until +5m10s.
	s1Stale := s1
	s1Stale.MinTimestampMs = 2000
	s1Stale.MaxTimestampMs = 2000
	s1Stale.HasNonStale = false
	s1Stale.LastIsStale = true
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(1*time.Minute), []pipeline.SeriesRecord{s1Stale}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}

	// Sweep at T0+2m: m_stale_dpm (DPM still live) and m_over (overflow within 10m window) must BOTH remain visible.
	cat.Sweep(baseTime.Add(2 * time.Minute))
	if got := len(cat.Metrics(baseTime.Add(2 * time.Minute))); got != 3 {
		t.Fatalf("at +2m expected 3 metrics alive (m_stale_dpm, m_keepalive, m_over), got %d", got)
	}

	// Keep s2 alive at T0+6m via an exemplar-only PRW 2.0 update (0 DPs, updates lastSeenAt).
	s2Ex := pipeline.SeriesRecord{
		Labels:        s2.Labels,
		ExemplarCount: 2,
		HasNonStale:   true,
	}
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(6*time.Minute), []pipeline.SeriesRecord{s2Ex}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}

	// Sweep at T0+6m10s: m_stale_dpm's 5m DPM ring has drained -> evicted; m_keepalive & m_over still alive.
	cat.Sweep(baseTime.Add(6*time.Minute + 10*time.Second))
	names := make(map[string]catalogue.MetricSnapshot)
	for _, m := range cat.Metrics(baseTime.Add(6*time.Minute + 10*time.Second)) {
		names[m.Name] = m
	}
	if _, stillPresent := names["m_stale_dpm"]; stillPresent {
		t.Fatal("expected m_stale_dpm evicted once 5m DPM ring drained")
	}
	if _, ok := names["m_over"]; !ok {
		t.Fatal("expected m_over still visible within activeWindow")
	}
	if m, ok := names["m_keepalive"]; !ok || m.ActiveSeries != 1 {
		t.Fatalf("expected m_keepalive alive via exemplar-only touch, got ok=%v %+v", ok, m)
	}

	// Sweep at T0+11m: m_over's overflow window (> 10m since T0) expired -> evicted; m_keepalive (touched at +6m) STILL alive with 0 DPM!
	cat.Sweep(baseTime.Add(11 * time.Minute))
	remaining := cat.Metrics(baseTime.Add(11 * time.Minute))
	if len(remaining) != 1 || remaining[0].Name != "m_keepalive" || remaining[0].ActiveSeries != 1 {
		t.Fatalf("at +11m expected only m_keepalive active, got %+v", remaining)
	}
	if remaining[0].EstimatedDPM == nil || *remaining[0].EstimatedDPM != 0 {
		t.Fatalf("expected 0 DPM on exemplar-only kept-alive metric, got %v", remaining[0].EstimatedDPM)
	}
}

func TestUTF8TruncationBoundariesAndExactFamilyWins(t *testing.T) {
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 10 * time.Minute,
	})
	defer cat.Close()

	// Multi-byte UTF-8 runes straddle both the 1024-byte Help limit and 128-byte Unit limit.
	helpStraddle := strings.Repeat("h", config.MaxHelpBytes-1) + "€€"
	unitStraddle := strings.Repeat("u", config.MaxUnitBytes-1) + "€€"

	rec := makeSeries("jobs_total", 1000)
	rec.Metadata = &pipeline.MetricMetadata{
		FamilyName: "jobs_total",
		Type:       pipeline.MetricTypeCounter,
		Help:       helpStraddle,
		Unit:       unitStraddle,
	}
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}

	m := cat.Metrics(baseTime)[0]
	if len(m.Help) != config.MaxHelpBytes-1 || !utf8.ValidString(m.Help) {
		t.Fatalf("expected UTF-8-safe truncated Help of %d bytes, got len=%d valid=%v", config.MaxHelpBytes-1, len(m.Help), utf8.ValidString(m.Help))
	}
	if len(m.Unit) != config.MaxUnitBytes-1 || !utf8.ValidString(m.Unit) {
		t.Fatalf("expected UTF-8-safe truncated Unit of %d bytes, got len=%d valid=%v", config.MaxUnitBytes-1, len(m.Unit), utf8.ValidString(m.Unit))
	}

	// PRW 1.0 exact family match must win over canonical suffix match even when family metadata refreshes later.
	_, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW1, baseTime.Add(time.Second), nil,
		pipeline.MetricMetadata{FamilyName: "jobs_total", Type: pipeline.MetricTypeGauge, Help: "Exact override"},
		pipeline.MetricMetadata{FamilyName: "jobs", Type: pipeline.MetricTypeCounter, Help: "Family generic"},
	), acceptedFwd())
	if err != nil {
		t.Fatal(err)
	}
	m2 := cat.Metrics(baseTime.Add(time.Second))[0]
	if m2.Type != pipeline.MetricTypeGauge || m2.Help != "Exact override" {
		t.Fatalf("exact familyMetadata should take precedence over suffix match: got %+v", m2)
	}
}

func TestOverflowMetadataEvictionDoesNotLeakStringBytes(t *testing.T) {
	t.Run("retryable_overflow_survives_immediate_sweep_and_reclaims_on_expiry", func(t *testing.T) {
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxSeriesGlobal = 1
		budget := catalogue.NewGlobalBudget(cfg)

		cat := catalogue.New(catalogue.Options{
			ActiveWindow: 5 * time.Minute,
			Budget:       budget,
		})
		defer cat.Close()

		// Fill the single series slot so subsequent unseen series overflow.
		if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("cap_filler", 1000, pipeline.LabelPair{Name: "k", Value: "1"}),
		}), acceptedFwd()); err != nil {
			t.Fatal(err)
		}

		rec := makeSeries("retry_overflow_metric", 2000, pipeline.LabelPair{Name: "k", Value: "o1"})
		rec.Metadata = &pipeline.MetricMetadata{
			FamilyName: "retry_overflow_metric",
			Type:       pipeline.MetricTypeCounter,
			Help:       "retry help " + strings.Repeat("h", 200),
			Unit:       "requests_" + strings.Repeat("u", 40),
		}
		if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), pipeline.ForwardResult{Accepted: false, Retryable: true}); err != nil {
			t.Fatal(err)
		}

		// Immediate sweep within activeWindow must retain the overflow metric and its metadata.
		cat.Sweep(baseTime)
		var found bool
		for _, m := range cat.Metrics(baseTime) {
			if m.Name == "retry_overflow_metric" {
				found = true
				if m.Help != rec.Metadata.Help || m.Unit != rec.Metadata.Unit || m.OverflowSamples != 0 {
					t.Fatalf("unexpected retry overflow metric snapshot: %+v", m)
				}
			}
		}
		if !found {
			t.Fatal("expected retry_overflow_metric to survive immediate Sweep within activeWindow")
		}

		// Sweep past activeWindow + DPM drain must evict everything with exact zero budget usage.
		cat.Sweep(baseTime.Add(20 * time.Minute))
		if st := budget.Stats(); st.StringBytesUsed != 0 || st.MetricsUsed != 0 || st.SeriesUsed != 0 || st.LabelNamesUsed != 0 || st.LabelPairsUsed != 0 {
			t.Fatalf("budget leaked after retryable overflow metric expiry: %+v", st)
		}
	})

	t.Run("concurrent_overflow_metadata_and_sweep_zero_leak", func(t *testing.T) {
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxSeriesGlobal = 1
		budget := catalogue.NewGlobalBudget(cfg)

		cat := catalogue.New(catalogue.Options{
			ActiveWindow: 5 * time.Minute,
			Budget:       budget,
		})
		defer cat.Close()

		if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("cap_filler", 1000, pipeline.LabelPair{Name: "k", Value: "1"}),
		}), acceptedFwd()); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		for w := range 4 {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for i := range 60 {
					name := fmt.Sprintf("conc_overflow_%d_%d", workerID, i%10)
					rec := makeSeries(name, int64(2000+i), pipeline.LabelPair{Name: "k", Value: fmt.Sprintf("v%d", i)})
					rec.Metadata = &pipeline.MetricMetadata{
						FamilyName: name,
						Type:       pipeline.MetricTypeCounter,
						Help:       fmt.Sprintf("help-%d-%d-%s", workerID, i, strings.Repeat("h", 120)),
						Unit:       fmt.Sprintf("unit-%d-%s", i, strings.Repeat("u", 20)),
					}
					fwd := acceptedFwd()
					if i%2 == 0 {
						fwd = pipeline.ForwardResult{Accepted: false, Retryable: true}
					}
					if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), fwd); err != nil {
						t.Errorf("overflow Record failed: %v", err)
						return
					}
				}
			}(w)
		}

		// Interleave immediate and expired sweeps concurrently with overflow metadata updates.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 80 {
				if i%2 == 0 {
					cat.Sweep(baseTime)
				} else {
					cat.Sweep(baseTime.Add(6 * time.Minute))
				}
			}
		}()

		wg.Wait()

		// Final sweep past activeWindow + DPM drain must leave zero live strings, metrics, or series.
		cat.Sweep(baseTime.Add(20 * time.Minute))
		if st := budget.Stats(); st.StringBytesUsed != 0 || st.MetricsUsed != 0 || st.SeriesUsed != 0 || st.LabelNamesUsed != 0 || st.LabelPairsUsed != 0 {
			t.Fatalf("leaked budget after concurrent overflow metadata and Sweep: %+v", st)
		}
	})
}

func TestMixedUnseenHasNonStaleAndLastIsStalePreservesMetricAndObservations(t *testing.T) {
	t.Run("mixed_unseen_preserves_metric_dpm_anomalies_without_active_series", func(t *testing.T) {
		budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
		cat := catalogue.New(catalogue.Options{
			ActiveWindow: 10 * time.Minute,
			Budget:       budget,
		})
		defer cat.Close()

		rec := pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "transient_job_total"},
				{Name: "job", Value: "batch-worker"},
				{Name: "instance", Value: "192.0.2.5:9090"},
			},
			Metadata: &pipeline.MetricMetadata{
				FamilyName: "transient_job_total",
				Type:       pipeline.MetricTypeCounter,
				Help:       "Transient batch job counter",
				Unit:       "jobs",
			},
			SampleCount:             3,
			MinTimestampMs:          1000,
			MaxTimestampMs:          2000,
			HasTimestamp:            true,
			HasNonStale:             true,
			LastIsStale:             true,
			OutOfOrderCount:         1,
			DuplicateTimestampCount: 2,
		}

		res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), acceptedFwd())
		if err != nil {
			t.Fatalf("mixed unseen stale Record failed: %v", err)
		}
		if res.SamplesRecorded != 3 || res.SeriesOverflowed != 0 {
			t.Fatalf("unexpected RecordResult: %+v", res)
		}

		// No active series, label names, label pairs, or interned label values should remain.
		st := budget.Stats()
		wantMetricBytes := int64(len("transient_job_total") + len("Transient batch job counter") + len("jobs"))
		if st.SeriesUsed != 0 || st.LabelPairsUsed != 0 || st.LabelNamesUsed != 0 {
			t.Fatalf("mixed unseen stale must not retain active series/labels: %+v", st)
		}
		if st.MetricsUsed != 1 || st.StringBytesUsed != wantMetricBytes {
			t.Fatalf("expected 1 metric using %d string bytes, got %+v", wantMetricBytes, st)
		}

		t10 := baseTime.Add(10 * time.Second)
		sum := cat.Summary(t10)
		if sum.CapturedSeries != 0 || sum.MetricCount != 1 || sum.OutOfOrderSamples != 1 || sum.DuplicateTimestampSamples != 2 {
			t.Fatalf("unexpected Summary for mixed unseen stale: %+v", sum)
		}
		if sum.EstimatedDPM == nil || math.Abs(*sum.EstimatedDPM-18.0) > 1e-6 {
			t.Fatalf("expected 18.0 DPM (3 samples / 10s), got %v", sum.EstimatedDPM)
		}

		metrics := cat.Metrics(t10)
		if len(metrics) != 1 {
			t.Fatalf("expected 1 metric, got %d", len(metrics))
		}
		m := metrics[0]
		if m.Name != "transient_job_total" || m.Type != pipeline.MetricTypeCounter || m.Help != "Transient batch job counter" || m.Unit != "jobs" ||
			m.ActiveSeries != 0 || m.OutOfOrderSamples != 1 || m.DuplicateTimestampSamples != 2 || m.EstimatedDPM == nil || math.Abs(*m.EstimatedDPM-18.0) > 1e-6 {
			t.Fatalf("unexpected metric snapshot for mixed unseen stale: %+v", m)
		}

		// Once 5m DPM ring drains, Sweep must evict the metric and reclaim all bytes.
		cat.Sweep(baseTime.Add(6 * time.Minute))
		if stAfter := budget.Stats(); stAfter.MetricsUsed != 0 || stAfter.StringBytesUsed != 0 {
			t.Fatalf("expected drained mixed-unseen metric evicted after DPM drain, got %+v", stAfter)
		}
	})

	t.Run("mixed_unseen_respects_metric_cap", func(t *testing.T) {
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxMetricsGlobal = 1
		budget := catalogue.NewGlobalBudget(cfg)
		cat := catalogue.New(catalogue.Options{Budget: budget})
		defer cat.Close()

		if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("existing_metric", 1000),
		}), acceptedFwd()); err != nil {
			t.Fatal(err)
		}

		rec := makeSeries("capped_transient_metric", 1000)
		rec.SampleCount = 2
		rec.HasNonStale = true
		rec.LastIsStale = true
		res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		sum := cat.Summary(baseTime)
		if res.SeriesOverflowed != 1 || !sum.CapReached || sum.CapReason != "metric_limit" || sum.MetricCount != 1 {
			t.Fatalf("expected metric_limit overflow on capped mixed unseen stale, got res=%+v summary=%+v", res, sum)
		}
	})

	t.Run("stale_only_unseen_remains_complete_noop", func(t *testing.T) {
		budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
		cat := catalogue.New(catalogue.Options{Budget: budget})
		defer cat.Close()

		rec := makeSeries("stale_only_unseen", 1000)
		rec.HasNonStale = false
		rec.LastIsStale = true
		res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), acceptedFwd())
		if err != nil {
			t.Fatal(err)
		}
		if res.SamplesRecorded != 1 || res.SeriesOverflowed != 0 {
			t.Fatalf("unexpected RecordResult: %+v", res)
		}
		if st := budget.Stats(); st.SeriesUsed != 0 || st.MetricsUsed != 0 || st.StringBytesUsed != 0 || st.LabelNamesUsed != 0 || st.LabelPairsUsed != 0 {
			t.Fatalf("stale-only unseen must remain complete no-op: %+v", st)
		}
		if _, dpm := cat.IngestDPM(baseTime.Add(10 * time.Second)); dpm != nil {
			t.Fatalf("stale-only unseen must not start DPM clock: got %v", *dpm)
		}
	})
}

func TestVisitCallbacksWithConcurrentPurgeDoNotDeadlock(t *testing.T) {
	t.Run("VisitSeries_callback_Record_with_concurrent_Purge", func(t *testing.T) {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})

		if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("visit_deadlock_m1", 1000, pipeline.LabelPair{Name: "k", Value: "1"}),
			makeSeries("visit_deadlock_m2", 1000, pipeline.LabelPair{Name: "k", Value: "2"}),
		}), acceptedFwd()); err != nil {
			t.Fatal(err)
		}

		inCallback := make(chan struct{})
		purgeReady := make(chan struct{})
		visitDone := make(chan struct{})
		purgeDone := make(chan struct{})

		go func() {
			defer close(visitDone)
			var once sync.Once
			cat.VisitSeries(func(_ uint32, _ string, _ []pipeline.LabelPair, _ []uint32) bool {
				once.Do(func() {
					close(inCallback)
					<-purgeReady
					if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(time.Second), []pipeline.SeriesRecord{
						makeSeries("visit_deadlock_m1", 2000, pipeline.LabelPair{Name: "k", Value: "reentrant"}),
					}), acceptedFwd()); err != nil {
						t.Errorf("Record inside VisitSeries failed: %v", err)
					}
				})
				return true
			})
		}()

		<-inCallback
		go func() {
			defer close(purgeDone)
			cat.Purge()
		}()
		// Allow Purge goroutine time to queue on purgeMu.Lock() if VisitSeries is still holding purgeMu.RLock().
		time.Sleep(25 * time.Millisecond)
		close(purgeReady)

		select {
		case <-visitDone:
		case <-time.After(1 * time.Second):
			t.Fatal("deadlock: VisitSeries held purgeMu.RLock across callback while Purge waited for purgeMu.Lock")
		}
		select {
		case <-purgeDone:
		case <-time.After(1 * time.Second):
			t.Fatal("deadlock: Purge did not complete after VisitSeries returned")
		}
		cat.Close()
	})

	t.Run("VisitMetrics_callback_Record_with_concurrent_Purge", func(t *testing.T) {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})

		if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("visit_metrics_m1", 1000, pipeline.LabelPair{Name: "k", Value: "1"}),
			makeSeries("visit_metrics_m2", 1000, pipeline.LabelPair{Name: "k", Value: "2"}),
		}), acceptedFwd()); err != nil {
			t.Fatal(err)
		}

		inCallback := make(chan struct{})
		purgeReady := make(chan struct{})
		visitDone := make(chan struct{})
		purgeDone := make(chan struct{})

		go func() {
			defer close(visitDone)
			var once sync.Once
			cat.VisitMetrics(baseTime, func(_ uint32, _ string, _ pipeline.MetricType, _ int64, _ *float64) bool {
				once.Do(func() {
					close(inCallback)
					<-purgeReady
					if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(time.Second), []pipeline.SeriesRecord{
						makeSeries("visit_metrics_m1", 2000, pipeline.LabelPair{Name: "k", Value: "reentrant"}),
					}), acceptedFwd()); err != nil {
						t.Errorf("Record inside VisitMetrics failed: %v", err)
					}
				})
				return true
			})
		}()

		<-inCallback
		go func() {
			defer close(purgeDone)
			cat.Purge()
		}()
		time.Sleep(25 * time.Millisecond)
		close(purgeReady)

		select {
		case <-visitDone:
		case <-time.After(1 * time.Second):
			t.Fatal("deadlock: VisitMetrics held purgeMu.RLock across callback while Purge waited for purgeMu.Lock")
		}
		select {
		case <-purgeDone:
		case <-time.After(1 * time.Second):
			t.Fatal("deadlock: Purge did not complete after VisitMetrics returned")
		}
		cat.Close()
	})
}

func TestVisitSeriesConsistencyAcrossDeletesSweepAndPurge(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 5 * time.Minute})
	defer cat.Close()

	ctx := context.Background()
	t0 := baseTime
	t1 := baseTime.Add(3 * time.Minute)
	t2 := baseTime.Add(6 * time.Minute)

	// Ingest 64 series at t0 across multiple metrics.
	var initial []pipeline.SeriesRecord
	for i := range 64 {
		initial = append(initial, makeSeries(
			fmt.Sprintf("visit_cons_%02d", i%4),
			t0.UnixMilli(),
			pipeline.LabelPair{Name: "env", Value: "prod"},
			pipeline.LabelPair{Name: "id", Value: fmt.Sprintf("s-%03d", i)},
		))
	}
	if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t0, initial), acceptedFwd()); err != nil {
		t.Fatalf("initial Record failed: %v", err)
	}

	// Delete 16 series via StaleNaN, refresh 24 series at t1, leave 24 series to expire on Sweep(t2).
	var staleBatch []pipeline.SeriesRecord
	for i := range 16 {
		rec := makeSeries(
			fmt.Sprintf("visit_cons_%02d", i%4),
			t1.UnixMilli(),
			pipeline.LabelPair{Name: "env", Value: "prod"},
			pipeline.LabelPair{Name: "id", Value: fmt.Sprintf("s-%03d", i)},
		)
		rec.LastIsStale = true
		rec.HasNonStale = false
		staleBatch = append(staleBatch, rec)
	}
	if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t1, staleBatch), acceptedFwd()); err != nil {
		t.Fatalf("stale Record failed: %v", err)
	}

	var refreshBatch []pipeline.SeriesRecord
	for i := 16; i < 40; i++ {
		refreshBatch = append(refreshBatch, makeSeries(
			fmt.Sprintf("visit_cons_%02d", i%4),
			t1.UnixMilli(),
			pipeline.LabelPair{Name: "env", Value: "prod"},
			pipeline.LabelPair{Name: "id", Value: fmt.Sprintf("s-%03d", i)},
		))
	}
	if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t1, refreshBatch), acceptedFwd()); err != nil {
		t.Fatalf("refresh Record failed: %v", err)
	}

	// Sweep at t2 evicts series 40..63 (last seen at t0 > 5m ago).
	cat.Sweep(t2)

	seenIDs := make(map[string]int)
	cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
		if metricID == 0 || metricName == "" {
			t.Errorf("invalid metric: id=%d name=%q", metricID, metricName)
		}
		if len(labels) != 3 || len(labelIDs) != 3 {
			t.Errorf("unexpected label count: labels=%v ids=%v", labels, labelIDs)
			return true
		}
		for i := range labels {
			if i > 0 && labels[i-1].Name >= labels[i].Name {
				t.Errorf("labels not strictly sorted: %v", labels)
			}
			if labelIDs[i] == 0 {
				t.Errorf("zero labelID for %q", labels[i].Name)
			}
		}
		seenIDs[labels[2].Value]++
		return true
	})

	if len(seenIDs) != 24 {
		t.Fatalf("VisitSeries saw %d unique series, want 24", len(seenIDs))
	}
	for i := 16; i < 40; i++ {
		want := fmt.Sprintf("s-%03d", i)
		if seenIDs[want] != 1 {
			t.Fatalf("series %q visit count = %d, want 1", want, seenIDs[want])
		}
	}

	// Concurrent Record introducing new label names while VisitSeries iterates.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 30 {
			rec := makeSeries(
				"visit_dynamic_lbl",
				t2.Add(time.Duration(i)*time.Millisecond).UnixMilli(),
				pipeline.LabelPair{Name: fmt.Sprintf("dyn_%02d", i), Value: fmt.Sprintf("v-%02d", i)},
			)
			if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t2, []pipeline.SeriesRecord{rec}), acceptedFwd()); err != nil {
				t.Errorf("concurrent Record failed: %v", err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 30 {
			cat.VisitSeries(func(_ uint32, _ string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
				for i, lp := range labels {
					if lp.Name == "" || lp.Value == "" || labelIDs[i] == 0 {
						t.Errorf("incomplete label pair in concurrent VisitSeries: %+v id=%d", lp, labelIDs[i])
					}
				}
				return true
			})
		}
	}()
	wg.Wait()

	// Purge clears all shard slices cleanly and re-ingest works from scratch.
	cat.Purge()
	visitedAfterPurge := 0
	cat.VisitSeries(func(_ uint32, _ string, _ []pipeline.LabelPair, _ []uint32) bool {
		visitedAfterPurge++
		return true
	})
	if visitedAfterPurge != 0 {
		t.Fatalf("VisitSeries after Purge visited %d series, want 0", visitedAfterPurge)
	}
}

func TestVisitSeriesAllocationsBounded(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: 4_000})
	defer cat.Close()

	ctx := context.Background()
	const seriesCount = 2_000
	batch := make([]pipeline.SeriesRecord, 0, seriesCount)
	for i := range seriesCount {
		batch = append(batch, makeSeries(
			fmt.Sprintf("alloc_metric_%02d", i%20),
			baseTime.UnixMilli(),
			pipeline.LabelPair{Name: "cluster", Value: "eu-west-1"},
			pipeline.LabelPair{Name: "env", Value: "prod"},
			pipeline.LabelPair{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:8080", (i%200)+1)},
			pipeline.LabelPair{Name: "job", Value: fmt.Sprintf("svc-%02d", i%10)},
			pipeline.LabelPair{Name: "pod", Value: fmt.Sprintf("pod-%04d", i)},
		))
	}
	if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, baseTime, batch), acceptedFwd()); err != nil {
		t.Fatalf("Record failed: %v", err)
	}

	var visited int
	allocs := testing.AllocsPerRun(5, func() {
		visited = 0
		cat.VisitSeries(func(_ uint32, _ string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
			if len(labels) != 6 || len(labelIDs) != 6 {
				t.Fatalf("unexpected label count: %d / %d", len(labels), len(labelIDs))
			}
			visited++
			return true
		})
	})
	if visited != seriesCount {
		t.Fatalf("visited = %d, want %d", visited, seriesCount)
	}
	// Flat reusable shard buffers keep allocations O(1) instead of O(series).
	if allocs >= 100 {
		t.Fatalf("VisitSeries(%d series) allocs/run = %.1f, want < 100", seriesCount, allocs)
	}
}

func TestNewSeriesDPMAndHistogramBeforeShardUnlock(t *testing.T) {
	t.Run("generation_visible_implies_dpm_and_histogram_committed", func(t *testing.T) {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 5 * time.Minute})
		defer cat.Close()

		ctx := context.Background()
		const iterations = 1000
		for i := range iterations {
			cat.Purge()
			seed := makeSeries("race_seed", baseTime.UnixMilli())
			if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{seed}), acceptedFwd()); err != nil {
				t.Fatalf("seed Record failed: %v", err)
			}

			rec := makeSeries("race_obs", baseTime.UnixMilli(), pipeline.LabelPair{Name: "id", Value: fmt.Sprintf("%d", i)})
			rec.HistogramCount = 1 // dpCount = 2

			genBefore := cat.Generation()
			start := make(chan struct{})
			var insertDone atomic.Bool
			var wg sync.WaitGroup
			wg.Add(2)

			var snap *catalogue.MetricSnapshot
			go func() {
				defer wg.Done()
				defer insertDone.Store(true)
				<-start
				if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), acceptedFwd()); err != nil {
					t.Errorf("insert Record failed: %v", err)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				for cat.Generation() == genBefore && !insertDone.Load() {
				}
				for _, m := range cat.Metrics(baseTime) {
					if m.Name == "race_obs" {
						mCopy := m
						snap = &mCopy
						break
					}
				}
			}()

			close(start)
			wg.Wait()

			if snap == nil {
				t.Fatalf("iteration %d: race_obs missing after Generation() incremented", i)
			}
			if snap.EstimatedDPM == nil || math.Abs(*snap.EstimatedDPM-12.0) > 1e-9 {
				t.Fatalf("iteration %d: EstimatedDPM = %v after Generation() incremented, want 12.0", i, snap.EstimatedDPM)
			}
			if !snap.HasNativeHistogram {
				t.Fatalf("iteration %d: HasNativeHistogram = false after Generation() incremented, want true", i)
			}
		}
	})

	t.Run("accepted_insert_vs_immediate_stalenaN", func(t *testing.T) {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 5 * time.Minute})
		defer cat.Close()

		ctx := context.Background()
		seed := makeSeries("race_seed_stale", baseTime.UnixMilli())
		if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{seed}), acceptedFwd()); err != nil {
			t.Fatalf("seed Record failed: %v", err)
		}

		const iterations = 250
		for i := range iterations {
			metricName := fmt.Sprintf("race_stale_%d", i)
			rec := makeSeries(metricName, baseTime.UnixMilli(), pipeline.LabelPair{Name: "id", Value: "1"})
			rec.HistogramCount = 1 // dpCount = 2

			staleRec := rec
			staleRec.SampleCount = 0
			staleRec.HistogramCount = 0
			staleRec.HasNonStale = false
			staleRec.LastIsStale = true

			genBefore := cat.Generation()
			start := make(chan struct{})
			var insertDone atomic.Bool
			var wg sync.WaitGroup
			wg.Add(2)

			go func() {
				defer wg.Done()
				defer insertDone.Store(true)
				<-start
				if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), acceptedFwd()); err != nil {
					t.Errorf("insert Record failed: %v", err)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				for cat.Generation() == genBefore && !insertDone.Load() {
					runtime.Gosched()
				}
				if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{staleRec}), acceptedFwd()); err != nil {
					t.Errorf("stale Record failed: %v", err)
				}
			}()

			close(start)
			wg.Wait()

			var found *catalogue.MetricSnapshot
			for _, m := range cat.Metrics(baseTime) {
				if m.Name == metricName {
					mCopy := m
					found = &mCopy
					break
				}
			}
			if found == nil {
				t.Fatalf("iteration %d: metric %q was prematurely evicted before DPM was committed", i, metricName)
			}
			if found.ActiveSeries != 0 {
				t.Fatalf("iteration %d: ActiveSeries = %d, want 0", i, found.ActiveSeries)
			}
			if found.EstimatedDPM == nil || math.Abs(*found.EstimatedDPM-12.0) > 1e-9 {
				t.Fatalf("iteration %d: EstimatedDPM = %v, want 12.0", i, found.EstimatedDPM)
			}
			if !found.HasNativeHistogram {
				t.Fatalf("iteration %d: HasNativeHistogram = false, want true", i)
			}
		}
	})

	t.Run("accepted_insert_vs_immediate_sweep", func(t *testing.T) {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 10 * time.Millisecond})
		defer cat.Close()

		ctx := context.Background()
		t0 := baseTime
		sweepAt := t0.Add(50 * time.Millisecond)

		seed := makeSeries("race_seed_sweep", t0.UnixMilli())
		if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t0, []pipeline.SeriesRecord{seed}), acceptedFwd()); err != nil {
			t.Fatalf("seed Record failed: %v", err)
		}

		const iterations = 250
		for i := range iterations {
			metricName := fmt.Sprintf("race_sweep_%d", i)
			rec := makeSeries(metricName, t0.UnixMilli(), pipeline.LabelPair{Name: "id", Value: "1"})
			rec.HistogramCount = 1 // dpCount = 2

			genBefore := cat.Generation()
			start := make(chan struct{})
			var insertDone atomic.Bool
			var wg sync.WaitGroup
			wg.Add(2)

			go func() {
				defer wg.Done()
				defer insertDone.Store(true)
				<-start
				if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t0, []pipeline.SeriesRecord{rec}), acceptedFwd()); err != nil {
					t.Errorf("insert Record failed: %v", err)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				for cat.Generation() == genBefore && !insertDone.Load() {
					runtime.Gosched()
				}
				cat.Sweep(sweepAt)
			}()

			close(start)
			wg.Wait()

			var found *catalogue.MetricSnapshot
			for _, m := range cat.Metrics(sweepAt) {
				if m.Name == metricName {
					mCopy := m
					found = &mCopy
					break
				}
			}
			if found == nil {
				t.Fatalf("iteration %d: metric %q was evicted by Sweep before DPM was committed", i, metricName)
			}
			if found.ActiveSeries != 0 {
				t.Fatalf("iteration %d: ActiveSeries = %d, want 0", i, found.ActiveSeries)
			}
			if found.EstimatedDPM == nil || math.Abs(*found.EstimatedDPM-12.0) > 1e-9 {
				t.Fatalf("iteration %d: EstimatedDPM = %v, want 12.0", i, found.EstimatedDPM)
			}
			if !found.HasNativeHistogram {
				t.Fatalf("iteration %d: HasNativeHistogram = false, want true", i)
			}
		}
	})

	t.Run("rejected_insert_vs_immediate_stalenaN_and_sweep", func(t *testing.T) {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 10 * time.Millisecond})
		defer cat.Close()

		ctx := context.Background()
		t0 := baseTime
		if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t0, []pipeline.SeriesRecord{
			makeSeries("race_seed_rejected", t0.UnixMilli()),
		}), acceptedFwd()); err != nil {
			t.Fatalf("seed Record failed: %v", err)
		}

		rejectedFwd := pipeline.ForwardResult{Accepted: false, Retryable: true}

		// A rejected insert without deletion preserves the metric with 0 DPM and HasNativeHistogram=true.
		rejKeep := makeSeries("race_rejected_keep", t0.UnixMilli(), pipeline.LabelPair{Name: "id", Value: "keep"})
		rejKeep.HistogramCount = 1
		if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t0, []pipeline.SeriesRecord{rejKeep}), rejectedFwd); err != nil {
			t.Fatalf("rejected keep Record failed: %v", err)
		}
		var keepSnap *catalogue.MetricSnapshot
		for _, m := range cat.Metrics(t0) {
			if m.Name == "race_rejected_keep" {
				mCopy := m
				keepSnap = &mCopy
				break
			}
		}
		if keepSnap == nil {
			t.Fatal("expected race_rejected_keep to be present")
		}
		if keepSnap.EstimatedDPM == nil || *keepSnap.EstimatedDPM != 0 {
			t.Fatalf("race_rejected_keep EstimatedDPM = %v, want 0", keepSnap.EstimatedDPM)
		}
		if !keepSnap.HasNativeHistogram {
			t.Fatal("race_rejected_keep HasNativeHistogram = false, want true")
		}

		// Rejected inserts followed immediately by StaleNaN or Sweep drain cleanly with zero races.
		for i := range 100 {
			metricName := fmt.Sprintf("race_rejected_%d", i)
			rec := makeSeries(metricName, t0.UnixMilli(), pipeline.LabelPair{Name: "id", Value: "1"})
			rec.HistogramCount = 1

			staleRec := rec
			staleRec.SampleCount = 0
			staleRec.HistogramCount = 0
			staleRec.HasNonStale = false
			staleRec.LastIsStale = true

			genBefore := cat.Generation()
			start := make(chan struct{})
			var insertDone atomic.Bool
			var wg sync.WaitGroup
			wg.Add(2)

			go func() {
				defer wg.Done()
				defer insertDone.Store(true)
				<-start
				if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t0, []pipeline.SeriesRecord{rec}), rejectedFwd); err != nil {
					t.Errorf("rejected insert failed: %v", err)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				for cat.Generation() == genBefore && !insertDone.Load() {
					runtime.Gosched()
				}
				if i%2 == 0 {
					if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t0, []pipeline.SeriesRecord{staleRec}), rejectedFwd); err != nil {
						t.Errorf("stale Record failed: %v", err)
					}
				} else {
					cat.Sweep(t0.Add(50 * time.Millisecond))
				}
			}()

			close(start)
			wg.Wait()

			for _, m := range cat.Metrics(t0.Add(50 * time.Millisecond)) {
				if m.Name == metricName {
					t.Fatalf("iteration %d: rejected metric %q should be drained after removal (0 DPM)", i, metricName)
				}
			}
		}
	})

	t.Run("concurrent_shared_metric_inserts_and_stalenaN", func(t *testing.T) {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 5 * time.Minute})
		defer cat.Close()

		ctx := context.Background()
		const workers = 6
		const perWorker = 40
		var wg sync.WaitGroup

		for w := range workers {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for i := range perWorker {
					rec := makeSeries(
						"race_shared_hist",
						baseTime.UnixMilli(),
						pipeline.LabelPair{Name: "worker", Value: fmt.Sprintf("w%d", workerID)},
						pipeline.LabelPair{Name: "seq", Value: fmt.Sprintf("s%d", i)},
					)
					if i%2 == 0 {
						rec.HistogramCount = 1 // dpCount = 2
					}
					if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{rec}), acceptedFwd()); err != nil {
						t.Errorf("insert Record failed: %v", err)
						return
					}
					if i%4 == 0 {
						stale := rec
						stale.SampleCount = 0
						stale.HistogramCount = 0
						stale.HasNonStale = false
						stale.LastIsStale = true
						if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{stale}), acceptedFwd()); err != nil {
							t.Errorf("stale Record failed: %v", err)
							return
						}
					}
				}
			}(w)
		}
		wg.Wait()

		// Each worker inserts 40 series: 20 with dpCount=2, 20 with dpCount=1 -> 60 DPs per worker = 360 DPs total.
		// Over dpmMinWindow (10s = 1/6 min), expected DPM = 360 * 6 = 2160.
		var found *catalogue.MetricSnapshot
		for _, m := range cat.Metrics(baseTime) {
			if m.Name == "race_shared_hist" {
				mCopy := m
				found = &mCopy
				break
			}
		}
		if found == nil {
			t.Fatal("expected race_shared_hist to be present")
		}
		wantSeries := int64(workers * (perWorker - perWorker/4))
		if found.ActiveSeries != wantSeries {
			t.Fatalf("ActiveSeries = %d, want %d", found.ActiveSeries, wantSeries)
		}
		if found.EstimatedDPM == nil || math.Abs(*found.EstimatedDPM-2160.0) > 1e-9 {
			t.Fatalf("EstimatedDPM = %v, want 2160.0", found.EstimatedDPM)
		}
		if !found.HasNativeHistogram {
			t.Fatal("HasNativeHistogram = false, want true")
		}
	})
}

func TestRecordWithAdmissions(t *testing.T) {
	t.Run("nil_empty_cancelled_and_closed", func(t *testing.T) {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})
		defer cat.Close()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		res, admitted, err := cat.RecordWithAdmissions(ctx, makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("cancelled_metric", 1000),
		}), acceptedFwd())
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got err=%v", err)
		}
		if res != (pipeline.RecordResult{}) || admitted != nil {
			t.Fatalf("expected zero result and nil admitted on error, got res=%+v admitted=%v", res, admitted)
		}

		res, admitted, err = cat.RecordWithAdmissions(context.Background(), pipeline.EvaluatedBatch{}, acceptedFwd())
		if err != nil || res != (pipeline.RecordResult{}) || admitted != nil {
			t.Fatalf("expected zero/nil on nil Input, got res=%+v admitted=%v err=%v", res, admitted, err)
		}

		res, admitted, err = cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, nil, pipeline.MetricMetadata{
			FamilyName: "meta_only_family",
			Type:       pipeline.MetricTypeCounter,
			Help:       "Metadata-only batch",
		}), acceptedFwd())
		if err != nil || res != (pipeline.RecordResult{}) || admitted != nil {
			t.Fatalf("expected nil admitted on empty Series batch, got res=%+v admitted=%v err=%v", res, admitted, err)
		}

		cat.Close()
		res, admitted, err = cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			makeSeries("after_close_metric", 1000),
		}), acceptedFwd())
		if !errors.Is(err, catalogue.ErrClosed) {
			t.Fatalf("expected ErrClosed, got err=%v", err)
		}
		if res != (pipeline.RecordResult{}) || admitted != nil {
			t.Fatalf("expected zero result and nil admitted after Close, got res=%+v admitted=%v", res, admitted)
		}
	})

	t.Run("mixed_batch_normal_invalid_stale_and_short_lived", func(t *testing.T) {
		budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
		cat := catalogue.New(catalogue.Options{
			ActiveWindow: 20 * time.Minute,
			Budget:       budget,
		})
		defer cat.Close()

		existingLive := makeSeries("existing_live", 1000, pipeline.LabelPair{Name: "env", Value: "prod"})
		existingDel := makeSeries("existing_del", 1000, pipeline.LabelPair{Name: "env", Value: "prod"})
		_, seedAdmitted, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			existingLive, existingDel,
		}), acceptedFwd())
		if err != nil {
			t.Fatalf("seed RecordWithAdmissions failed: %v", err)
		}
		if !slices.Equal(seedAdmitted, []bool{true, true}) {
			t.Fatalf("seed admitted = %v, want [true true]", seedAdmitted)
		}

		sFresh := makeSeries("fresh_metric", 2000, pipeline.LabelPair{Name: "env", Value: "prod"})
		sUpdate := makeSeries("existing_live", 2000, pipeline.LabelPair{Name: "env", Value: "prod"})
		sMissingName := pipeline.SeriesRecord{
			Labels:      []pipeline.LabelPair{{Name: "env", Value: "prod"}},
			SampleCount: 1,
			HasNonStale: true,
		}
		sEmptyLabels := pipeline.SeriesRecord{
			SampleCount: 1,
			HasNonStale: true,
		}
		sEmptyName := pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: ""},
				{Name: "env", Value: "prod"},
			},
			SampleCount: 1,
			HasNonStale: true,
		}
		sUnseenStaleOnly := makeSeries("unseen_stale_only", 2000, pipeline.LabelPair{Name: "env", Value: "prod"})
		sUnseenStaleOnly.HasNonStale = false
		sUnseenStaleOnly.LastIsStale = true

		sDeleteExisting := makeSeries("existing_del", 2000, pipeline.LabelPair{Name: "env", Value: "prod"})
		sDeleteExisting.HasNonStale = false
		sDeleteExisting.LastIsStale = true

		// Second StaleNaN for existing_del in the same batch arrives after deletion, so it is now unseen stale-only.
		sDeleteExistingAgain := sDeleteExisting

		sShortLived := makeSeries("short_lived_job", 2000, pipeline.LabelPair{Name: "job", Value: "cron"})
		sShortLived.SampleCount = 2
		sShortLived.HasNonStale = true
		sShortLived.LastIsStale = true

		sExemplarOnly := pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "exemplar_metric"},
				{Name: "env", Value: "prod"},
			},
			ExemplarCount: 2,
			HasNonStale:   true,
		}

		batch := makeBatch(pipeline.ProtocolPRW2, baseTime.Add(10*time.Second), []pipeline.SeriesRecord{
			sFresh,               // 0: new normal -> true
			sUpdate,              // 1: existing update -> true
			sMissingName,         // 2: missing __name__ -> false
			sEmptyLabels,         // 3: empty labels -> false
			sEmptyName,           // 4: empty __name__ -> false
			sUnseenStaleOnly,     // 5: unseen stale-only -> false
			sDeleteExisting,      // 6: existing StaleNaN delete -> true
			sDeleteExistingAgain, // 7: repeated StaleNaN (now unseen stale-only) -> false
			sShortLived,          // 8: short-lived unseen [sample, StaleNaN] when not at cap_reached -> true
			sExemplarOnly,        // 9: exemplar-only normal -> true
		})

		res, admitted, err := cat.RecordWithAdmissions(context.Background(), batch, acceptedFwd())
		if err != nil {
			t.Fatalf("mixed RecordWithAdmissions failed: %v", err)
		}
		want := []bool{true, true, false, false, false, false, true, false, true, true}
		if !slices.Equal(admitted, want) {
			t.Fatalf("admitted = %v, want %v", admitted, want)
		}
		if res.SeriesOverflowed != 0 || res.SamplesRecorded != 10 || res.ExemplarsRecorded != 2 {
			t.Fatalf("unexpected RecordResult: %+v", res)
		}

		// Verify Catalogue state matches admissions.
		if !cat.HasSeries(sFresh.Labels) || !cat.HasSeries(sUpdate.Labels) || !cat.HasSeries(sExemplarOnly.Labels) {
			t.Fatal("expected captured series to be present in HasSeries")
		}
		if cat.HasSeries(sDeleteExisting.Labels) {
			t.Fatal("expected StaleNaN-deleted series to be absent from HasSeries")
		}
		if cat.HasSeries(sShortLived.Labels) {
			t.Fatal("expected short-lived [sample, StaleNaN] series to be absent from active Catalogue")
		}
		if cat.HasSeries(sUnseenStaleOnly.Labels) {
			t.Fatal("expected unseen stale-only series to be absent from Catalogue")
		}
		if sum := cat.Summary(baseTime.Add(10 * time.Second)); sum.CapturedSeries != 3 {
			t.Fatalf("CapturedSeries = %d, want 3", sum.CapturedSeries)
		}

		// Verify all locks were released before RecordWithAdmissions returned by invoking Purge immediately.
		cat.Purge()
		if cat.HasSeries(sFresh.Labels) {
			t.Fatal("expected Purge to clear series without deadlock")
		}
	})

	t.Run("overflow_caps_and_short_lived_at_cap_reached", func(t *testing.T) {
		t.Run("series_limit", func(t *testing.T) {
			cfg := catalogue.DefaultBudgetConfig()
			cfg.MaxSeriesGlobal = 1
			budget := catalogue.NewGlobalBudget(cfg)
			cat := catalogue.New(catalogue.Options{
				ActiveWindow: 20 * time.Minute,
				MaxSeries:    1,
				Budget:       budget,
			})
			defer cat.Close()

			s1 := makeSeries("cap_series_m", 1000, pipeline.LabelPair{Name: "id", Value: "1"})
			s2 := makeSeries("cap_series_m", 1000, pipeline.LabelPair{Name: "id", Value: "2"})
			sShort := makeSeries("cap_series_m", 1000, pipeline.LabelPair{Name: "id", Value: "3"})
			sShort.SampleCount = 2
			sShort.HasNonStale = true
			sShort.LastIsStale = true

			s1Del := makeSeries("cap_series_m", 2000, pipeline.LabelPair{Name: "id", Value: "1"})
			s1Del.HasNonStale = false
			s1Del.LastIsStale = true

			_, adm0, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s1}), acceptedFwd())
			if err != nil {
				t.Fatalf("seed failed: %v", err)
			}
			if !slices.Equal(adm0, []bool{true}) {
				t.Fatalf("seed admitted = %v, want [true]", adm0)
			}

			// In one batch: update existing s1 (true), overflow s2 (false, sets cap_reached),
			// unseen short-lived [sample, StaleNaN] after cap_reached (false),
			// delete existing s1 via StaleNaN even while cap_reached is true (true).
			res, adm1, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(10*time.Second), []pipeline.SeriesRecord{
				s1, s2, sShort, s1Del,
			}), acceptedFwd())
			if err != nil {
				t.Fatalf("mixed cap batch failed: %v", err)
			}
			want := []bool{true, false, false, true}
			if !slices.Equal(adm1, want) {
				t.Fatalf("series_limit admitted = %v, want %v", adm1, want)
			}
			if res.SeriesOverflowed != 1 {
				t.Fatalf("SeriesOverflowed = %d, want 1", res.SeriesOverflowed)
			}
			sum := cat.Summary(baseTime.Add(10 * time.Second))
			if !sum.CapReached || sum.CapReason != "series_limit" {
				t.Fatalf("expected cap_reached series_limit, got %+v", sum)
			}
			if cat.HasSeries(s1.Labels) || cat.HasSeries(s2.Labels) {
				t.Fatal("expected s1 deleted and s2 never stored")
			}

			// After Purge resets cap_reached, unseen short-lived [sample, StaleNaN] is admitted again.
			cat.Purge()
			_, admAfterPurge, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(20*time.Second), []pipeline.SeriesRecord{sShort}), acceptedFwd())
			if err != nil {
				t.Fatalf("post-purge RecordWithAdmissions failed: %v", err)
			}
			if !slices.Equal(admAfterPurge, []bool{true}) {
				t.Fatalf("post-purge short-lived admitted = %v, want [true]", admAfterPurge)
			}
		})

		t.Run("label_pair_limit", func(t *testing.T) {
			// max_series=3 gives a 48-pair cap (16 * 3). s1 has 25 label pairs
			// (fits); s2 takes the total to 50 > 48 and is capped while the
			// series cap still has room.
			cfg := catalogue.DefaultBudgetConfig()
			cfg.MaxSeriesGlobal = 3
			budget := catalogue.NewGlobalBudget(cfg)
			cat := catalogue.New(catalogue.Options{Budget: budget})
			defer cat.Close()

			s1 := wideSeries("pair_m", 1, 24)
			s2 := wideSeries("pair_m", 2, 24)
			sShort := wideSeries("pair_m", 3, 24)
			sShort.HasNonStale = true
			sShort.LastIsStale = true

			if _, _, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s1}), acceptedFwd()); err != nil {
				t.Fatal(err)
			}
			res, adm, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(10*time.Second), []pipeline.SeriesRecord{
				s1, s2, sShort,
			}), acceptedFwd())
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(adm, []bool{true, false, false}) || res.SeriesOverflowed != 1 {
				t.Fatalf("label_pair_limit: adm=%v res=%+v", adm, res)
			}
			if sum := cat.Summary(baseTime); !sum.CapReached || sum.CapReason != "label_pair_limit" {
				t.Fatalf("expected label_pair_limit, got %+v", sum)
			}
		})

		t.Run("metric_limit", func(t *testing.T) {
			cfg := catalogue.DefaultBudgetConfig()
			cfg.MaxMetricsGlobal = 1
			budget := catalogue.NewGlobalBudget(cfg)
			cat := catalogue.New(catalogue.Options{Budget: budget})
			defer cat.Close()

			s1 := makeSeries("m_one", 1000, pipeline.LabelPair{Name: "a", Value: "1"})
			s2 := makeSeries("m_two", 1000, pipeline.LabelPair{Name: "a", Value: "1"})
			sShortNewMetric := makeSeries("m_three", 1000, pipeline.LabelPair{Name: "a", Value: "1"})
			sShortNewMetric.HasNonStale = true
			sShortNewMetric.LastIsStale = true

			if _, _, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s1}), acceptedFwd()); err != nil {
				t.Fatal(err)
			}
			// First test direct metric_limit hit via short-lived unseen [sample, StaleNaN] before cap_reached is set.
			res0, adm0, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(5*time.Second), []pipeline.SeriesRecord{
				sShortNewMetric,
			}), acceptedFwd())
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(adm0, []bool{false}) || res0.SeriesOverflowed != 1 {
				t.Fatalf("direct metric_limit short-lived: adm=%v res=%+v", adm0, res0)
			}
			// Existing series update still admitted while unseen metric overflows.
			res1, adm1, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(10*time.Second), []pipeline.SeriesRecord{
				s1, s2,
			}), acceptedFwd())
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(adm1, []bool{true, false}) || res1.SeriesOverflowed != 1 {
				t.Fatalf("metric_limit: adm=%v res=%+v", adm1, res1)
			}
			if sum := cat.Summary(baseTime); !sum.CapReached || sum.CapReason != "metric_limit" {
				t.Fatalf("expected metric_limit, got %+v", sum)
			}
		})

		t.Run("label_name_limit", func(t *testing.T) {
			cfg := catalogue.DefaultBudgetConfig()
			cfg.MaxLabelNamesGlobal = 2
			budget := catalogue.NewGlobalBudget(cfg)
			cat := catalogue.New(catalogue.Options{Budget: budget})
			defer cat.Close()

			s1 := makeSeries("ln_m", 1000, pipeline.LabelPair{Name: "a", Value: "1"}) // __name__, a = 2 label names
			s2 := makeSeries("ln_m", 1000, pipeline.LabelPair{Name: "a", Value: "1"}, pipeline.LabelPair{Name: "b", Value: "2"})

			if _, _, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s1}), acceptedFwd()); err != nil {
				t.Fatal(err)
			}
			res, adm, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(10*time.Second), []pipeline.SeriesRecord{
				s1, s2,
			}), acceptedFwd())
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(adm, []bool{true, false}) || res.SeriesOverflowed != 1 {
				t.Fatalf("label_name_limit: adm=%v res=%+v", adm, res)
			}
			if sum := cat.Summary(baseTime); !sum.CapReached || sum.CapReason != "label_name_limit" {
				t.Fatalf("expected label_name_limit, got %+v", sum)
			}
		})

		t.Run("string_memory", func(t *testing.T) {
			cfg := catalogue.DefaultBudgetConfig()
			cfg.MaxStringBytesGlobal = 64
			budget := catalogue.NewGlobalBudget(cfg)
			cat := catalogue.New(catalogue.Options{Budget: budget})
			defer cat.Close()

			s1 := makeSeries("str_m", 1000, pipeline.LabelPair{Name: "a", Value: "x"})
			s2 := makeSeries("str_m", 1000, pipeline.LabelPair{Name: "a", Value: strings.Repeat("z", 128)})

			if _, _, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{s1}), acceptedFwd()); err != nil {
				t.Fatal(err)
			}
			res, adm, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(10*time.Second), []pipeline.SeriesRecord{
				s1, s2,
			}), acceptedFwd())
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(adm, []bool{true, false}) || res.SeriesOverflowed != 1 {
				t.Fatalf("string_memory: adm=%v res=%+v", adm, res)
			}
			if sum := cat.Summary(baseTime); !sum.CapReached || sum.CapReason != "string_memory" {
				t.Fatalf("expected string_memory, got %+v", sum)
			}
		})
	})

	t.Run("forward_rejected_retryable_and_non_retryable", func(t *testing.T) {
		cfg := catalogue.DefaultBudgetConfig()
		cfg.MaxSeriesGlobal = 1
		budget := catalogue.NewGlobalBudget(cfg)
		cat := catalogue.New(catalogue.Options{MaxSeries: 1, Budget: budget})
		defer cat.Close()

		s1 := makeSeries("fwd_metric", 1000, pipeline.LabelPair{Name: "id", Value: "1"})
		sOverflow := makeSeries("fwd_metric", 1000, pipeline.LabelPair{Name: "id", Value: "2"})
		sUnseenStale := makeSeries("fwd_stale", 1000)
		sUnseenStale.HasNonStale = false
		sUnseenStale.LastIsStale = true
		sInvalid := pipeline.SeriesRecord{
			Labels:      []pipeline.LabelPair{{Name: "id", Value: "bad"}},
			SampleCount: 1,
			HasNonStale: true,
		}

		retryableFwd := pipeline.ForwardResult{Accepted: false, Retryable: true}
		res, adm, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
			s1, sOverflow, sUnseenStale, sInvalid,
		}), retryableFwd)
		if err != nil {
			t.Fatalf("retryable rejected batch failed: %v", err)
		}
		if !slices.Equal(adm, []bool{true, false, false, false}) {
			t.Fatalf("retryable rejected admitted = %v, want [true false false false]", adm)
		}
		if res.SeriesOverflowed != 1 {
			t.Fatalf("SeriesOverflowed = %d, want 1", res.SeriesOverflowed)
		}
		if !cat.HasSeries(s1.Labels) {
			t.Fatal("expected retryable rejected batch to still index s1 in Catalogue")
		}
		if sum := cat.Summary(baseTime); sum.DownstreamRejectedBatches != 1 {
			t.Fatalf("DownstreamRejectedBatches = %d, want 1", sum.DownstreamRejectedBatches)
		}

		// Non-retryable downstream rejection (400) on existing series still admits true.
		nonRetryableFwd := pipeline.ForwardResult{Accepted: false, Retryable: false}
		_, adm2, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(5*time.Second), []pipeline.SeriesRecord{
			s1,
		}), nonRetryableFwd)
		if err != nil {
			t.Fatalf("non-retryable rejected batch failed: %v", err)
		}
		if !slices.Equal(adm2, []bool{true}) {
			t.Fatalf("non-retryable rejected admitted = %v, want [true]", adm2)
		}
	})
}

func TestHasSeries(t *testing.T) {
	var nilCat *catalogue.Catalogue
	if nilCat.HasSeries([]pipeline.LabelPair{{Name: "__name__", Value: "m"}}) {
		t.Fatal("nil *Catalogue.HasSeries must return false")
	}

	budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 5 * time.Minute,
		Budget:       budget,
	})
	defer cat.Close()

	// Invalid inputs on empty catalogue.
	if cat.HasSeries(nil) || cat.HasSeries([]pipeline.LabelPair{}) {
		t.Fatal("empty labels must return false")
	}
	if cat.HasSeries([]pipeline.LabelPair{{Name: "env", Value: "prod"}}) {
		t.Fatal("missing __name__ must return false")
	}
	if cat.HasSeries([]pipeline.LabelPair{{Name: "__name__", Value: ""}, {Name: "env", Value: "prod"}}) {
		t.Fatal("empty __name__ must return false")
	}

	// Record series with label sorting before '_' (Zone, 0_rank), UTF-8 names/values, and empty value.
	sZone := makeSeries("http_requests_total", 1000,
		pipeline.LabelPair{Name: "Zone", Value: "eu-west-1"},
		pipeline.LabelPair{Name: "0_rank", Value: "primary"},
		pipeline.LabelPair{Name: "env", Value: "prod"},
	)
	sUTF8 := makeSeries("http.requests/sec", 1000,
		pipeline.LabelPair{Name: "région", Value: "eu-ouest-1"},
		pipeline.LabelPair{Name: "日本語", Value: "値"},
	)
	sEmptyVal := makeSeries("empty_val_metric", 1000,
		pipeline.LabelPair{Name: "optional", Value: ""},
	)
	sShortLived := makeSeries("transient_only", 1000, pipeline.LabelPair{Name: "k", Value: "v"})
	sShortLived.HasNonStale = true
	sShortLived.LastIsStale = true

	if _, _, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
		sZone, sUTF8, sEmptyVal, sShortLived,
	}), acceptedFwd()); err != nil {
		t.Fatalf("RecordWithAdmissions failed: %v", err)
	}

	// Sorted input.
	if !cat.HasSeries([]pipeline.LabelPair{
		{Name: "0_rank", Value: "primary"},
		{Name: "Zone", Value: "eu-west-1"},
		{Name: "__name__", Value: "http_requests_total"},
		{Name: "env", Value: "prod"},
	}) {
		t.Fatal("expected sorted labels to match")
	}

	// Unsorted input must match and must not mutate the caller's slice.
	unsorted := []pipeline.LabelPair{
		{Name: "env", Value: "prod"},
		{Name: "__name__", Value: "http_requests_total"},
		{Name: "Zone", Value: "eu-west-1"},
		{Name: "0_rank", Value: "primary"},
	}
	unsortedOrig := slices.Clone(unsorted)
	if !cat.HasSeries(unsorted) {
		t.Fatal("expected unsorted labels to match")
	}
	if !slices.Equal(unsorted, unsortedOrig) {
		t.Fatalf("HasSeries mutated caller slice: got %+v, want %+v", unsorted, unsortedOrig)
	}

	// Duplicate label names follow normaliseLabels (last wins).
	if !cat.HasSeries([]pipeline.LabelPair{
		{Name: "__name__", Value: "http_requests_total"},
		{Name: "0_rank", Value: "stale-first"},
		{Name: "0_rank", Value: "primary"},
		{Name: "Zone", Value: "eu-west-1"},
		{Name: "env", Value: "prod"},
	}) {
		t.Fatal("expected duplicate label (last wins) to match")
	}

	// UTF-8 labels and values.
	if !cat.HasSeries([]pipeline.LabelPair{
		{Name: "日本語", Value: "値"},
		{Name: "__name__", Value: "http.requests/sec"},
		{Name: "région", Value: "eu-ouest-1"},
	}) {
		t.Fatal("expected UTF-8 series to match")
	}

	// Empty non-__name__ label value handled consistently with Record.
	if !cat.HasSeries([]pipeline.LabelPair{
		{Name: "__name__", Value: "empty_val_metric"},
		{Name: "optional", Value: ""},
	}) {
		t.Fatal("expected empty label value series to match")
	}
	if cat.HasSeries([]pipeline.LabelPair{
		{Name: "__name__", Value: "empty_val_metric"},
	}) {
		t.Fatal("missing empty-valued label must not match series that has optional=\"\"")
	}

	// Absent variations: different value, different label name, extra label, missing label, short-lived unseen.
	absentCases := []struct {
		name   string
		labels []pipeline.LabelPair
	}{
		{
			name: "different_value",
			labels: []pipeline.LabelPair{
				{Name: "0_rank", Value: "primary"},
				{Name: "Zone", Value: "us-east-1"},
				{Name: "__name__", Value: "http_requests_total"},
				{Name: "env", Value: "prod"},
			},
		},
		{
			name: "different_label_name",
			labels: []pipeline.LabelPair{
				{Name: "0_rank", Value: "primary"},
				{Name: "region", Value: "eu-west-1"},
				{Name: "__name__", Value: "http_requests_total"},
				{Name: "env", Value: "prod"},
			},
		},
		{
			name: "extra_label",
			labels: []pipeline.LabelPair{
				{Name: "0_rank", Value: "primary"},
				{Name: "Zone", Value: "eu-west-1"},
				{Name: "__name__", Value: "http_requests_total"},
				{Name: "env", Value: "prod"},
				{Name: "extra", Value: "1"},
			},
		},
		{
			name: "missing_label",
			labels: []pipeline.LabelPair{
				{Name: "Zone", Value: "eu-west-1"},
				{Name: "__name__", Value: "http_requests_total"},
				{Name: "env", Value: "prod"},
			},
		},
		{
			name:   "short_lived_unseen_stale",
			labels: sShortLived.Labels,
		},
	}
	for _, tc := range absentCases {
		if cat.HasSeries(tc.labels) {
			t.Fatalf("absent case %s unexpectedly returned true", tc.name)
		}
	}

	// StaleNaN deletion removes series from HasSeries.
	sZoneStale := sZone
	sZoneStale.HasNonStale = false
	sZoneStale.LastIsStale = true
	if _, _, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(10*time.Second), []pipeline.SeriesRecord{
		sZoneStale,
	}), acceptedFwd()); err != nil {
		t.Fatalf("StaleNaN RecordWithAdmissions failed: %v", err)
	}
	if cat.HasSeries(sZone.Labels) {
		t.Fatal("expected HasSeries == false after StaleNaN deletion")
	}

	// Sweep before active window keeps sUTF8; Sweep after active window removes it.
	cat.Sweep(baseTime.Add(4 * time.Minute))
	if !cat.HasSeries(sUTF8.Labels) {
		t.Fatal("expected HasSeries == true before activeWindow expiry")
	}
	cat.Sweep(baseTime.Add(6 * time.Minute))
	if cat.HasSeries(sUTF8.Labels) {
		t.Fatal("expected HasSeries == false after Sweep expiry")
	}

	// Re-insert, then Purge removes it.
	if _, _, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(7*time.Minute), []pipeline.SeriesRecord{
		sZone,
	}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	if !cat.HasSeries(sZone.Labels) {
		t.Fatal("expected re-inserted series to match")
	}
	cat.Purge()
	if cat.HasSeries(sZone.Labels) {
		t.Fatal("expected HasSeries == false after Purge")
	}

	// Re-insert, then Close removes it.
	if _, _, err := cat.RecordWithAdmissions(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime.Add(8*time.Minute), []pipeline.SeriesRecord{
		sZone,
	}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	if !cat.HasSeries(sZone.Labels) {
		t.Fatal("expected post-purge series to match")
	}
	cat.Close()
	if cat.HasSeries(sZone.Labels) {
		t.Fatal("expected HasSeries == false after Close")
	}
}

func TestRecordWithAdmissionsAndHasSeriesConcurrentRace(t *testing.T) {
	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxSeriesGlobal = 64
	budget := catalogue.NewGlobalBudget(cfg)
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 20 * time.Second,
		MaxSeries:    64,
		Budget:       budget,
	})
	defer cat.Close()

	ctx := context.Background()
	var wg sync.WaitGroup

	// 4 writers calling RecordWithAdmissions with mixed batches (inserts, updates, StaleNaN,
	// unseen stale-only, short-lived [sample, StaleNaN], invalid labels, and overflowing series).
	for w := range 4 {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for step := range 150 {
				at := baseTime.Add(time.Duration(step) * time.Second)
				sMain := makeSeries(
					"race_adm_metric",
					at.UnixMilli(),
					pipeline.LabelPair{Name: "Zone", Value: fmt.Sprintf("z%d", workerID)},
					pipeline.LabelPair{Name: "slot", Value: fmt.Sprintf("s%d", step%25)},
				)
				sStale := sMain
				sStale.HasNonStale = false
				sStale.LastIsStale = true

				sUnseenStale := makeSeries(
					"race_never_inserted",
					at.UnixMilli(),
					pipeline.LabelPair{Name: "id", Value: fmt.Sprintf("w%d-%d", workerID, step)},
				)
				sUnseenStale.HasNonStale = false
				sUnseenStale.LastIsStale = true

				sShort := makeSeries(
					"race_short_lived",
					at.UnixMilli(),
					pipeline.LabelPair{Name: "id", Value: fmt.Sprintf("w%d-%d", workerID, step)},
				)
				sShort.HasNonStale = true
				sShort.LastIsStale = true

				sInvalid := pipeline.SeriesRecord{
					Labels:      []pipeline.LabelPair{{Name: "Zone", Value: "invalid"}},
					SampleCount: 1,
					HasNonStale: true,
				}

				series := []pipeline.SeriesRecord{sMain, sUnseenStale, sShort, sInvalid}
				if step%5 == 4 {
					series = append(series, sStale)
				}

				_, adm, err := cat.RecordWithAdmissions(ctx, makeBatch(pipeline.ProtocolPRW2, at, series), acceptedFwd())
				if err != nil {
					t.Errorf("worker %d step %d: RecordWithAdmissions error: %v", workerID, step, err)
					return
				}
				if len(adm) != len(series) {
					t.Errorf("worker %d step %d: len(admitted)=%d, want %d", workerID, step, len(adm), len(series))
					return
				}
				if adm[1] {
					t.Errorf("worker %d step %d: unseen stale-only unexpectedly admitted", workerID, step)
					return
				}
				if adm[3] {
					t.Errorf("worker %d step %d: invalid labels unexpectedly admitted", workerID, step)
					return
				}
			}
		}(w)
	}

	// 4 readers calling HasSeries with sorted, unsorted, and absent label sets.
	for r := range 4 {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			for step := range 300 {
				_ = cat.HasSeries([]pipeline.LabelPair{
					{Name: "slot", Value: fmt.Sprintf("s%d", step%25)},
					{Name: "__name__", Value: "race_adm_metric"},
					{Name: "Zone", Value: fmt.Sprintf("z%d", readerID%4)},
				})
				if cat.HasSeries([]pipeline.LabelPair{
					{Name: "__name__", Value: "race_never_inserted"},
					{Name: "id", Value: fmt.Sprintf("w%d-%d", readerID, step)},
				}) {
					t.Errorf("reader %d step %d: unseen stale-only appeared in HasSeries", readerID, step)
					return
				}
			}
		}(r)
	}

	// Sweeper goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for step := range 100 {
			cat.Sweep(baseTime.Add(time.Duration(step*2) * time.Second))
		}
	}()

	// Purger goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 15 {
			runtime.Gosched()
			cat.Purge()
		}
	}()

	wg.Wait()
}

// wideSeries returns a series of metric name with __name__ plus extra labels,
// so it carries 1+extra label pairs.
func wideSeries(name string, id, extra int) pipeline.SeriesRecord {
	labels := make([]pipeline.LabelPair, 0, extra)
	labels = append(labels, pipeline.LabelPair{Name: "id", Value: fmt.Sprint(id)})
	for j := 1; j < extra; j++ {
		labels = append(labels, pipeline.LabelPair{Name: fmt.Sprintf("l%02d", j), Value: "v"})
	}
	return makeSeries(name, 1000, labels...)
}

// TestSeriesAdmissionStopsAtExactlyMaxSeries checks the single series cap:
// with -max-series N the catalogue admits exactly N series and routes the
// rest to overflow with cap_reason series_limit (#117-B).
func TestSeriesAdmissionStopsAtExactlyMaxSeries(t *testing.T) {
	for _, maxSeries := range []int{100, 1_000} {
		t.Run(fmt.Sprint(maxSeries), func(t *testing.T) {
			cat := catalogue.New(catalogue.Options{MaxSeries: maxSeries})
			defer cat.Close()

			recs := make([]pipeline.SeriesRecord, 0, maxSeries+50)
			for i := range maxSeries + 50 {
				recs = append(recs, makeSeries("adm_total", 1000, pipeline.LabelPair{Name: "id", Value: fmt.Sprint(i)}))
			}
			res, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, recs), acceptedFwd())
			if err != nil {
				t.Fatal(err)
			}
			sum := cat.Summary(baseTime)
			if sum.CapturedSeries != int64(maxSeries) || res.SeriesOverflowed != 50 {
				t.Fatalf("captured=%d overflowed=%d, want %d and 50", sum.CapturedSeries, res.SeriesOverflowed, maxSeries)
			}
			if !sum.CapReached || sum.CapReason != "series_limit" {
				t.Fatalf("cap = %v %q, want true series_limit", sum.CapReached, sum.CapReason)
			}
		})
	}
}

// TestLabelPairCapFollowsMaxSeries checks max_label_pairs = 16 * max_series
// (#117-B): series of 33 label pairs exhaust the pair budget at
// floor(16 * N / 33) series, before the series cap N is reached.
func TestLabelPairCapFollowsMaxSeries(t *testing.T) {
	const pairsPerSeries = 33
	for _, maxSeries := range []int{100, 1_000} {
		t.Run(fmt.Sprint(maxSeries), func(t *testing.T) {
			cat := catalogue.New(catalogue.Options{MaxSeries: maxSeries})
			defer cat.Close()

			recs := make([]pipeline.SeriesRecord, 0, maxSeries)
			for i := range maxSeries {
				recs = append(recs, wideSeries("pairs_total", i, pairsPerSeries-1))
			}
			if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, recs), acceptedFwd()); err != nil {
				t.Fatal(err)
			}
			want := int64(16 * maxSeries / pairsPerSeries)
			sum := cat.Summary(baseTime)
			if sum.CapturedSeries != want || !sum.CapReached || sum.CapReason != "label_pair_limit" {
				t.Fatalf("captured=%d cap=%v %q, want %d true label_pair_limit", sum.CapturedSeries, sum.CapReached, sum.CapReason, want)
			}
		})
	}
}

// TestGlobalBudgetBacksOneCatalogueAtATime checks that the single-cap budget
// cannot be shared by two open catalogues (Purge zeroes its counters) and is
// free again after Close (#117-B).
func TestGlobalBudgetBacksOneCatalogueAtATime(t *testing.T) {
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s: expected panic", name)
			}
		}()
		fn()
	}

	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxSeriesGlobal = 10
	budget := catalogue.NewGlobalBudget(cfg)
	first := catalogue.New(catalogue.Options{Budget: budget})
	mustPanic("second open catalogue", func() { catalogue.New(catalogue.Options{Budget: budget}) })
	mustPanic("MaxSeries differs from the budget", func() {
		catalogue.New(catalogue.Options{MaxSeries: 20, Budget: catalogue.NewGlobalBudget(cfg)})
	})

	if _, err := first.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, []pipeline.SeriesRecord{
		makeSeries("one_total", 1000, pipeline.LabelPair{Name: "a", Value: "1"}),
	}), acceptedFwd()); err != nil {
		t.Fatal(err)
	}
	if st := budget.Stats(); st.SeriesUsed != 1 || st.LabelPairsUsed != 2 || st.MetricsUsed != 1 {
		t.Fatalf("stats after one series = %+v", st)
	}
	first.Purge()
	if st := budget.Stats(); st != (catalogue.BudgetStats{}) {
		t.Fatalf("stats after Purge = %+v, want zero", st)
	}
	first.Close()

	second := catalogue.New(catalogue.Options{MaxSeries: 10, Budget: budget})
	defer second.Close()
	if st := budget.Stats(); st != (catalogue.BudgetStats{}) {
		t.Fatalf("stats after reopen = %+v, want zero", st)
	}
}

func visitedSeriesKey(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d/%s", metricID, metricName)
	for i, lp := range labels {
		fmt.Fprintf(&b, "|%d:%s=%s", labelIDs[i], lp.Name, lp.Value)
	}
	return b.String()
}

// TestVisitShardsMatchesVisitSeries checks the #117 shard visitor: visiting
// shards 0 to NumShards()-1, whether by one caller or by several goroutines at
// once, sees exactly the series VisitSeries sees, in the same order once the
// shards are put in index order. Out-of-range shards visit nothing, and fn
// returning false stops the visit.
func TestVisitShardsMatchesVisitSeries(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: 10_000})
	defer cat.Close()

	var series []pipeline.SeriesRecord
	for i := range 3_000 {
		series = append(series, makeSeries(fmt.Sprintf("shard_metric_%02d", i%23), 1000,
			pipeline.LabelPair{Name: "env", Value: fmt.Sprintf("e%d", i%3)},
			pipeline.LabelPair{Name: "pod", Value: fmt.Sprintf("p%04d", i)},
		))
	}
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, series), acceptedFwd()); err != nil {
		t.Fatalf("Record: %v", err)
	}

	var want []string
	cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
		want = append(want, visitedSeriesKey(metricID, metricName, labels, labelIDs))
		return true
	})
	if len(want) != len(series) {
		t.Fatalf("VisitSeries visited %d series, want %d", len(want), len(series))
	}

	nShards := cat.NumShards()
	if nShards != 16 {
		t.Fatalf("NumShards() = %d, want 16", nShards)
	}

	// One caller, shards in index order, with out-of-range indexes mixed in.
	order := []int{-1}
	for s := range nShards {
		order = append(order, s)
	}
	order = append(order, nShards)
	var (
		got       []string
		lastShard = -1
		nonEmpty  int
	)
	pos := 0
	cat.VisitShards(func() (int, bool) {
		if pos == len(order) {
			return 0, false
		}
		pos++
		return order[pos-1], true
	}, func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
		if shard < lastShard {
			t.Fatalf("shard %d visited after shard %d", shard, lastShard)
		}
		if shard != lastShard {
			nonEmpty++
		}
		lastShard = shard
		got = append(got, visitedSeriesKey(metricID, metricName, labels, labelIDs))
		return true
	})
	if !slices.Equal(got, want) {
		t.Fatalf("VisitShards in index order differs from VisitSeries (%d vs %d series)", len(got), len(want))
	}
	if nonEmpty < 2 {
		t.Fatalf("series landed in %d shards, want several", nonEmpty)
	}

	// Four goroutines taking shards from a shared counter.
	perShard := make([][]string, nShards)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			cat.VisitShards(func() (int, bool) {
				s := int(next.Add(1) - 1)
				return s, s < nShards
			}, func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
				perShard[shard] = append(perShard[shard], visitedSeriesKey(metricID, metricName, labels, labelIDs))
				return true
			})
		})
	}
	wg.Wait()
	if concat := slices.Concat(perShard...); !slices.Equal(concat, want) {
		t.Fatalf("concurrent VisitShards in shard order differs from VisitSeries (%d vs %d series)", len(concat), len(want))
	}

	// fn returning false stops the visit, including across shards.
	calls := 0
	s := 0
	cat.VisitShards(func() (int, bool) {
		s++
		return s - 1, s <= nShards
	}, func(int, uint32, string, []pipeline.LabelPair, []uint32) bool {
		calls++
		return false
	})
	if calls != 1 {
		t.Fatalf("VisitShards called fn %d times after it returned false, want 1", calls)
	}
}

// TestVisitSeriesScratchBoundedByChunk checks that a visit copies each shard in
// bounded chunks rather than whole (#110): the scratch one VisitSeries pass
// allocates must not grow with the shard's series count. A whole-shard copy at
// 1M series is about 22 MiB of label pairs per visiting goroutine, which a
// Predict pass allocated four times over and the garbage collector then had to
// scan under load.
func TestVisitSeriesScratchBoundedByChunk(t *testing.T) {
	const total = 128_000
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: total})
	defer cat.Close()

	batch := make([]pipeline.SeriesRecord, 0, 1_000)
	for i := range total {
		batch = append(batch, makeSeries(fmt.Sprintf("chunk_metric_%02d", i%40), 1000,
			pipeline.LabelPair{Name: "a", Value: fmt.Sprintf("a%d", i%3)},
			pipeline.LabelPair{Name: "b", Value: fmt.Sprintf("b%d", i%5)},
			pipeline.LabelPair{Name: "c", Value: fmt.Sprintf("c%d", i%7)},
			pipeline.LabelPair{Name: "d", Value: fmt.Sprintf("d%d", i%11)},
			pipeline.LabelPair{Name: "e", Value: fmt.Sprintf("e%d", i%13)},
			pipeline.LabelPair{Name: "f", Value: fmt.Sprintf("f%d", i%17)},
			pipeline.LabelPair{Name: "g", Value: fmt.Sprintf("g%d", i%19)},
			pipeline.LabelPair{Name: "h", Value: fmt.Sprintf("h%d", i%23)},
			pipeline.LabelPair{Name: "pod", Value: fmt.Sprintf("p%06d", i)},
		))
		if len(batch) == cap(batch) {
			if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, batch), acceptedFwd()); err != nil {
				t.Fatalf("Record: %v", err)
			}
			batch = batch[:0]
		}
	}

	// Two collections empty the visit scratch pool, so the visit below pays
	// for every buffer it needs.
	runtime.GC()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	visited := 0
	cat.VisitSeries(func(uint32, string, []pipeline.LabelPair, []uint32) bool {
		visited++
		return true
	})
	runtime.ReadMemStats(&after)

	if visited != total {
		t.Fatalf("VisitSeries visited %d series, want %d", visited, total)
	}
	// A whole-shard copy of 8,000 ten-label series costs about 27 bytes per
	// visited series; a chunked copy costs the chunk buffers plus one pointer
	// per series of the shard snapshot, about 5.
	perSeries := float64(after.TotalAlloc-before.TotalAlloc) / float64(visited)
	if perSeries > 12 {
		t.Fatalf("VisitSeries allocated %.1f bytes per visited series, want at most 12 (scratch bounded by the chunk, not the shard)", perSeries)
	}
}

// TestLabelListChurnInterval checks the #117 churn interval on LabelList: a
// series-set change alone is served from the cache until the cached result is
// config.PredictionChurnInterval old, a clock before the cached time
// recomputes, and Purge invalidates at once.
func TestLabelListChurnInterval(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute})
	defer cat.Close()

	names := func(ls []catalogue.LabelSummary) []string {
		out := make([]string, 0, len(ls))
		for _, l := range ls {
			out = append(out, l.Name)
		}
		slices.Sort(out)
		return out
	}
	record := func(at time.Time, extra pipeline.LabelPair) {
		t.Helper()
		if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, at, []pipeline.SeriesRecord{
			makeSeries("churn_metric", at.UnixMilli(), extra),
		}), acceptedFwd()); err != nil {
			t.Fatalf("Record: %v", err)
		}
	}

	record(baseTime, pipeline.LabelPair{Name: "env", Value: "prod"})
	if got := names(cat.LabelList(baseTime)); !slices.Equal(got, []string{"env"}) {
		t.Fatalf("LabelList = %v, want [env]", got)
	}

	genBefore := cat.Generation()
	record(baseTime.Add(time.Second), pipeline.LabelPair{Name: "zone", Value: "a"})
	if cat.Generation() == genBefore {
		t.Fatal("a new series must move the generation")
	}
	if got := names(cat.LabelList(baseTime.Add(config.PredictionChurnInterval - time.Nanosecond))); !slices.Equal(got, []string{"env"}) {
		t.Fatalf("LabelList inside the churn interval = %v, want the cached [env]", got)
	}
	if got := names(cat.LabelList(baseTime.Add(config.PredictionChurnInterval))); !slices.Equal(got, []string{"env", "zone"}) {
		t.Fatalf("LabelList at the churn interval = %v, want [env zone]", got)
	}

	cachedAt := baseTime.Add(config.PredictionChurnInterval)
	record(cachedAt.Add(time.Second), pipeline.LabelPair{Name: "rack", Value: "r1"})
	if got := names(cat.LabelList(cachedAt.Add(-time.Second))); !slices.Equal(got, []string{"env", "rack", "zone"}) {
		t.Fatalf("LabelList with the clock before the cached time = %v, want a recompute [env rack zone]", got)
	}

	cat.Purge()
	if got := cat.LabelList(cachedAt); len(got) != 0 {
		t.Fatalf("LabelList right after Purge = %v, want empty", names(got))
	}
}

// TestVisitShardsFilteredMatchesVisitSeries checks that VisitShardsFiltered
// omits exactly the metrics marked in skipFlat and skipSparse while visiting
// all remaining metrics in the exact same shard/entry order as VisitSeries,
// including from multiple concurrent goroutines and when every entry in a chunk
// is skipped.
func TestVisitShardsFilteredMatchesVisitSeries(t *testing.T) {
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: 10_000})
	defer cat.Close()

	var series []pipeline.SeriesRecord
	for i := range 3_000 {
		series = append(series, makeSeries(fmt.Sprintf("filt_metric_%02d", i%23), 1000,
			pipeline.LabelPair{Name: "env", Value: fmt.Sprintf("e%d", i%3)},
			pipeline.LabelPair{Name: "pod", Value: fmt.Sprintf("p%04d", i)},
		))
	}
	if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, baseTime, series), acceptedFwd()); err != nil {
		t.Fatalf("Record: %v", err)
	}

	// Skip most metrics using both skipFlat (IDs < 12) and skipSparse (IDs >= 12),
	// leaving metric IDs 1, 7, and 19 unskipped.
	skipFlat := make([]bool, 12)
	skipSparse := make(map[uint32]struct{})
	cat.VisitMetrics(baseTime, func(metricID uint32, _ string, _ pipeline.MetricType, _ int64, _ *float64) bool {
		if metricID == 1 || metricID == 7 || metricID == 19 {
			return true
		}
		if int(metricID) < len(skipFlat) {
			skipFlat[metricID] = true
		} else {
			skipSparse[metricID] = struct{}{}
		}
		return true
	})

	isSkipped := func(id uint32) bool {
		if int(id) < len(skipFlat) {
			return skipFlat[id]
		}
		_, ok := skipSparse[id]
		return ok
	}

	var want []string
	cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
		if !isSkipped(metricID) {
			want = append(want, visitedSeriesKey(metricID, metricName, labels, labelIDs))
		}
		return true
	})
	if len(want) == 0 || len(want) >= len(series) {
		t.Fatalf("expected non-trivial filtered subset, got %d of %d", len(want), len(series))
	}

	nShards := cat.NumShards()
	perShard := make([][]string, nShards)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			cat.VisitShardsFiltered(func() (int, bool) {
				s := int(next.Add(1) - 1)
				return s, s < nShards
			}, skipFlat, skipSparse, func(shard int, metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
				perShard[shard] = append(perShard[shard], visitedSeriesKey(metricID, metricName, labels, labelIDs))
				return true
			})
		})
	}
	wg.Wait()

	if got := slices.Concat(perShard...); !slices.Equal(got, want) {
		t.Fatalf("concurrent VisitShardsFiltered differs from filtered VisitSeries (%d vs %d series)", len(got), len(want))
	}

	// Skipping every metric must visit zero series cleanly.
	skipAll := make([]bool, 32)
	for i := range skipAll {
		skipAll[i] = true
	}
	visited := 0
	pos := 0
	cat.VisitShardsFiltered(func() (int, bool) {
		if pos >= nShards {
			return 0, false
		}
		s := pos
		pos++
		return s, true
	}, skipAll, nil, func(int, uint32, string, []pipeline.LabelPair, []uint32) bool {
		visited++
		return true
	})
	if visited != 0 {
		t.Fatalf("VisitShardsFiltered with all metrics skipped visited %d series, want 0", visited)
	}
}
