// SPDX-License-Identifier: Apache-2.0

package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

type spyQueryObserver struct {
	mu      sync.Mutex
	records []obsRecord
}

type obsRecord struct {
	endpoint string
	outcome  string
	dur      time.Duration
}

func (s *spyQueryObserver) ObserveQuery(endpoint, outcome string, dur time.Duration) {
	s.mu.Lock()
	s.records = append(s.records, obsRecord{endpoint: endpoint, outcome: outcome, dur: dur})
	s.mu.Unlock()
}

func (s *spyQueryObserver) last() obsRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.records) == 0 {
		return obsRecord{}
	}
	return s.records[len(s.records)-1]
}

func newTestHistoryStore(t *testing.T, now time.Time) (*history.Manager, *history.Store) {
	t.Helper()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour

	return openTestHistoryStore(t, history.ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
}

func openTestHistoryStore(t *testing.T, opts history.ManagerOptions) (*history.Manager, *history.Store) {
	t.Helper()
	mgr, err := history.NewManager(opts)
	if err != nil {
		t.Fatalf("history.NewManager: %v", err)
	}
	store, err := mgr.Open()
	if err != nil {
		_ = mgr.Close()
		t.Fatalf("mgr.Open: %v", err)
	}
	t.Cleanup(func() {
		store.Close()
		_ = mgr.Close()
	})
	return mgr, store
}

func recordFloatSeries(
	store *history.Store,
	now time.Time,
	lbls []pipeline.LabelPair,
	samples []pipeline.FloatSample,
	exemplars ...struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	},
) {
	var exSlice []pipeline.Exemplar
	var exLabels []pipeline.LabelPair
	for _, ex := range exemplars {
		off := uint32(len(exLabels))
		exLabels = append(exLabels, ex.labels...)
		exSlice = append(exSlice, pipeline.Exemplar{
			TimestampMs: ex.ts,
			Value:       ex.val,
			LabelsOff:   off,
			LabelsLen:   uint32(len(ex.labels)),
		})
	}
	batch := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series: []pipeline.SeriesRecord{
			{
				Labels:        lbls,
				SampleCount:   uint32(len(samples)),
				SamplesOff:    0,
				SamplesLen:    uint32(len(samples)),
				ExemplarCount: uint32(len(exSlice)),
				ExemplarsOff:  0,
				ExemplarsLen:  uint32(len(exSlice)),
			},
		},
		FloatSamples:   samples,
		Exemplars:      exSlice,
		ExemplarLabels: exLabels,
	}
	store.Record(context.Background(), pipeline.EvaluatedBatch{Input: batch}, pipeline.ForwardResult{Accepted: true}, nil)
}

func recordHistSeries(
	store *history.Store,
	now time.Time,
	lbls []pipeline.LabelPair,
	hists []pipeline.HistogramSample,
) {
	batch := &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series: []pipeline.SeriesRecord{
			{
				Labels:         lbls,
				HistogramCount: uint32(len(hists)),
				HistogramsOff:  0,
				HistogramsLen:  uint32(len(hists)),
			},
		},
		Histograms: hists,
	}
	store.Record(context.Background(), pipeline.EvaluatedBatch{Input: batch}, pipeline.ForwardResult{Accepted: true}, nil)
}

func makeTestIntHistogram(buckets int, scale float64) *histogram.Histogram {
	deltas := make([]int64, buckets)
	var total uint64
	for i := range buckets {
		if i == 0 {
			deltas[i] = int64(scale)
		} else {
			deltas[i] = 0
		}
		total += uint64(scale)
	}
	return &histogram.Histogram{
		Schema:          2,
		ZeroThreshold:   0.001,
		ZeroCount:       uint64(scale),
		Count:           total + uint64(scale),
		Sum:             float64(total) * 1.5,
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: uint32(buckets)}},
		PositiveBuckets: deltas,
	}
}

func mustCompileRules(t *testing.T, rs rules.RuleSet) *rules.CompiledRuleSet {
	t.Helper()
	rs.SchemaVersion = rules.SchemaVersion
	if err := rules.EnsureIDs(&rs); err != nil {
		t.Fatalf("EnsureIDs: %v", err)
	}
	compiled, err := rules.Compile(rs)
	if err != nil {
		t.Fatalf("rules.Compile: %v", err)
	}
	return compiled
}

func strPtr(s string) *string { return &s }
func intPtr(i int) *int       { return &i }
func i64Ptr(i int64) *int64   { return &i }

func TestParseDurationAndTimestamp(t *testing.T) {
	t.Parallel()

	durCases := []struct {
		in   string
		want time.Duration
	}{
		{"15s", 15 * time.Second},
		{"1m", time.Minute},
		{"500ms", 500 * time.Millisecond},
		{"1h30m", 90 * time.Minute},
		{"2d", 48 * time.Hour},
		{"15", 15 * time.Second},
		{"0.5", 500 * time.Millisecond},
		{"1.001", 1001 * time.Millisecond},
		{"250us", 250 * time.Microsecond},
	}
	for _, tc := range durCases {
		got, err := ParseDuration(tc.in)
		if err != nil {
			t.Fatalf("ParseDuration(%q) unexpected error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("ParseDuration(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}

	for _, bad := range []string{"", "NaN", "Inf", "-Inf", "1e30", "bogus"} {
		if _, err := ParseDuration(bad); !errors.Is(err, ErrBadData) {
			t.Errorf("ParseDuration(%q) err = %v, want ErrBadData", bad, err)
		}
	}

	ts, err := ParseTimestamp("1700000000.25")
	if err != nil {
		t.Fatalf("ParseTimestamp float error: %v", err)
	}
	if ts.UnixMilli() != 1700000000250 {
		t.Errorf("ParseTimestamp float ms = %d, want 1700000000250", ts.UnixMilli())
	}

	ts2, err := ParseTimestamp("2026-12-04T12:00:00.5Z")
	if err != nil {
		t.Fatalf("ParseTimestamp RFC3339 error: %v", err)
	}
	if ts2.UnixMilli() != time.Date(2026, 12, 4, 12, 0, 0, 500_000_000, time.UTC).UnixMilli() {
		t.Errorf("ParseTimestamp RFC3339 = %v", ts2)
	}

	for _, bad := range []string{"", "NaN", "Inf", "1e20", "not-a-time"} {
		if _, err := ParseTimestamp(bad); !errors.Is(err, ErrBadData) {
			t.Errorf("ParseTimestamp(%q) err = %v, want ErrBadData", bad, err)
		}
	}
}

func TestJSONFloatAndPromTimestamp(t *testing.T) {
	t.Parallel()

	cases := []struct {
		v    float64
		want string
	}{
		{0, `"0"`},
		{12.34, `"12.34"`},
		{math.NaN(), `"NaN"`},
		{math.Inf(1), `"+Inf"`},
		{math.Inf(-1), `"-Inf"`},
	}
	for _, tc := range cases {
		b, err := json.Marshal(JSONFloat(tc.v))
		if err != nil {
			t.Fatalf("Marshal JSONFloat(%v): %v", tc.v, err)
		}
		if string(b) != tc.want {
			t.Errorf("JSONFloat(%v) = %s, want %s", tc.v, b, tc.want)
		}
	}

	tsCases := []struct {
		ms   int64
		want string
	}{
		{1700000000000, "1700000000"},
		{1700000000123, "1700000000.123"},
		{1700000000005, "1700000000.005"},
		{1700000000050, "1700000000.050"},
		{-1500, "-1.500"},
	}
	for _, tc := range tsCases {
		b, err := json.Marshal(PromTimestamp(tc.ms))
		if err != nil {
			t.Fatalf("Marshal PromTimestamp(%d): %v", tc.ms, err)
		}
		if string(b) != tc.want {
			t.Errorf("PromTimestamp(%d) = %s, want %s", tc.ms, b, tc.want)
		}
	}
}

func TestContentFreeErrorsAndDisabledHistory(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	baseMs := now.Add(-2 * time.Minute).UnixMilli()

	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "app_requests_total"},
		{Name: "env", Value: "prod"},
		{Name: "secret_lbl", Value: "top_secret_val_999"},
	}, []pipeline.FloatSample{{TimestampMs: baseMs, Value: 42}})
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "app_requests_total"},
		{Name: "env", Value: "prod"},
		{Name: "secret_lbl", Value: "other_secret_val_888"},
	}, []pipeline.FloatSample{{TimestampMs: baseMs, Value: 84}})

	obs := &spyQueryObserver{}
	eng := NewEngine(obs)
	defer func() { _ = eng.Close() }()

	// Nil store -> ErrHistoryDisabled on all 7 methods.
	if _, err := eng.InstantQuery(context.Background(), InstantQueryRequest{Query: "up"}); !errors.Is(err, ErrHistoryDisabled) {
		t.Errorf("InstantQuery nil store = %v, want ErrHistoryDisabled", err)
	}
	if _, err := eng.RangeQuery(context.Background(), RangeQueryRequest{Query: "up", Start: now.Add(-time.Minute), End: now, Step: time.Second}); !errors.Is(err, ErrHistoryDisabled) {
		t.Errorf("RangeQuery nil store = %v, want ErrHistoryDisabled", err)
	}
	if _, err := eng.Series(context.Background(), SeriesRequest{Match: []string{"up"}}); !errors.Is(err, ErrHistoryDisabled) {
		t.Errorf("Series nil store = %v, want ErrHistoryDisabled", err)
	}
	if _, err := eng.LabelNames(context.Background(), LabelNamesRequest{}); !errors.Is(err, ErrHistoryDisabled) {
		t.Errorf("LabelNames nil store = %v, want ErrHistoryDisabled", err)
	}
	if _, err := eng.LabelValues(context.Background(), LabelValuesRequest{Name: "__name__"}); !errors.Is(err, ErrHistoryDisabled) {
		t.Errorf("LabelValues nil store = %v, want ErrHistoryDisabled", err)
	}
	if _, err := eng.Exemplars(context.Background(), ExemplarsRequest{Query: "up"}); !errors.Is(err, ErrHistoryDisabled) {
		t.Errorf("Exemplars nil store = %v, want ErrHistoryDisabled", err)
	}
	if _, err := eng.HistorySeries(context.Background(), HistorySeriesRequest{}); !errors.Is(err, ErrHistoryDisabled) {
		t.Errorf("HistorySeries nil store = %v, want ErrHistoryDisabled", err)
	}

	// Many-to-many, duplicate labelset, invalid regex, bad syntax: NEVER leak raw values!
	errorQueries := []struct {
		name  string
		query string
		want  error
	}{
		{"many_to_many", `app_requests_total / on(env) app_requests_total`, ErrExecution},
		{"duplicate_labelset", `label_replace(app_requests_total, "secret_lbl", "same", "secret_lbl", ".*")`, ErrExecution},
		{"invalid_regex", `app_requests_total{secret_lbl=~"[unclosed_secret_val_999"}`, ErrBadData},
		{"bad_syntax", `sum(app_requests_total{secret_lbl="top_secret_val_999"`, ErrBadData},
	}
	for _, tc := range errorQueries {
		t.Run(tc.name, func(t *testing.T) {
			_, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
				Store: store,
				Query: tc.query,
				Time:  time.UnixMilli(baseMs),
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.want)
			}
			for _, leak := range []string{"top_secret_val_999", "other_secret_val_888", "secret_lbl", "app_requests_total", "unclosed"} {
				if strings.Contains(err.Error(), leak) {
					t.Errorf("%s: error message leaked %q: %q", tc.name, leak, err.Error())
				}
			}
		})
	}

	// RangeQuery validation: step <= 0, start > end, steps > QueryMaxSteps.
	if _, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: "app_requests_total",
		Start: now.Add(-time.Minute), End: now, Step: 0,
	}); !errors.Is(err, ErrBadData) {
		t.Errorf("step=0 err = %v, want ErrBadData", err)
	}
	if _, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: "app_requests_total",
		Start: now, End: now.Add(-time.Minute), Step: time.Second,
	}); !errors.Is(err, ErrBadData) {
		t.Errorf("start>end err = %v, want ErrBadData", err)
	}
	if _, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: "app_requests_total",
		Start: now.Add(-1200 * time.Second), End: now, Step: time.Second, // 1201 steps > 1200
	}); !errors.Is(err, ErrBadData) {
		t.Errorf("1201 steps err = %v, want ErrBadData", err)
	}

	if eng.mem.GlobalUsed() != 0 {
		t.Errorf("BytePool leaked %d bytes", eng.mem.GlobalUsed())
	}
}

func TestConcurrencyTimeoutCancelAndMemPool(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	baseMs := now.Add(-time.Minute).UnixMilli()
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "metric_a"},
		{Name: "env", Value: "prod"},
	}, []pipeline.FloatSample{{TimestampMs: baseMs, Value: 7}})

	obs := &spyQueryObserver{}
	eng := NewEngine(obs)
	defer func() { _ = eng.Close() }()

	// Occupy all config.MaxConcurrentQueries (4) slots.
	started := make(chan struct{}, config.MaxConcurrentQueries)
	release := make(chan struct{})
	var wg sync.WaitGroup
	for range config.MaxConcurrentQueries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = eng.RunAdmitted(context.Background(), "metadata", time.Second, func(_ context.Context) error {
				started <- struct{}{}
				<-release
				return nil
			})
		}()
	}
	for range config.MaxConcurrentQueries {
		<-started
	}
	if got := eng.Inflight(); got != config.MaxConcurrentQueries {
		t.Fatalf("Inflight() = %d, want %d", got, config.MaxConcurrentQueries)
	}

	// 5th concurrent query must fail immediately with ErrTooManyConcurrent.
	if _, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store,
		Query: "metric_a",
		Time:  time.UnixMilli(baseMs),
	}); !errors.Is(err, ErrTooManyConcurrent) {
		t.Fatalf("5th concurrent query err = %v, want ErrTooManyConcurrent", err)
	}
	if rec := obs.last(); rec.endpoint != "query" || rec.outcome != "limit" {
		t.Errorf("observer last = %+v, want endpoint=query outcome=limit", rec)
	}

	close(release)
	wg.Wait()
	if got := eng.Inflight(); got != 0 {
		t.Fatalf("Inflight() after release = %d, want 0", got)
	}

	// Cancelled context -> ErrCanceled.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := eng.InstantQuery(cctx, InstantQueryRequest{
		Store: store, Query: "metric_a", Time: time.UnixMilli(baseMs),
	}); !errors.Is(err, ErrCanceled) {
		t.Errorf("cancelled ctx err = %v, want ErrCanceled", err)
	}
	if rec := obs.last(); rec.outcome != "canceled" {
		t.Errorf("observer outcome = %q, want canceled", rec.outcome)
	}

	// Timeout -> ErrTimeout.
	err := eng.RunAdmitted(context.Background(), "query", 10*time.Millisecond, func(qctx context.Context) error {
		<-qctx.Done()
		return qctx.Err()
	})
	if !errors.Is(err, ErrTimeout) {
		t.Errorf("timeout err = %v, want ErrTimeout", err)
	}
	if rec := obs.last(); rec.outcome != "timeout" {
		t.Errorf("observer outcome = %q, want timeout", rec.outcome)
	}

	// Tight BytePool -> ErrLimitExceeded with zero leak.
	tightEng := NewEngine(nil)
	defer func() { _ = tightEng.Close() }()
	tightEng.mem = limit.NewBytePool(16)
	if _, err := tightEng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "metric_a", Time: time.UnixMilli(baseMs),
	}); !errors.Is(err, ErrLimitExceeded) {
		t.Errorf("tight BytePool err = %v, want ErrLimitExceeded", err)
	}
	if tightEng.mem.GlobalUsed() != 0 {
		t.Errorf("tight BytePool leaked: used=%d", tightEng.mem.GlobalUsed())
	}
}

func TestHistogramBucketGuardAndRawResponseGuardrails(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	baseMs := now.Add(-10 * time.Minute).UnixMilli()

	// Ingest 12 native histogram series, each with 20 positive buckets (+ 1 zero = 21 buckets/sample).
	for i := range 12 {
		recordHistSeries(store, now, []pipeline.LabelPair{
			{Name: "__name__", Value: "http_dur"},
			{Name: "route", Value: fmt.Sprintf("r%02d", i)},
		}, []pipeline.HistogramSample{
			{TimestampMs: baseMs, Int: makeTestIntHistogram(20, float64(i+1))},
			{TimestampMs: baseMs + 60_000, Int: makeTestIntHistogram(20, float64(i+2))},
		})
	}
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	// 1. Default limit (0 -> 50) on 12 raw histogram series exceeds 10-series cap.
	_, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "http_dur", Time: time.UnixMilli(baseMs + 60_000),
	})
	if !errors.Is(err, ErrLimitExceeded) || !strings.Contains(err.Error(), "histogram_quantile()") {
		t.Fatalf("12 raw hist series err = %v, want ErrLimitExceeded with histogram_quantile() guidance", err)
	}

	// 2. Explicit limit=11 still fails.
	_, err = eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "http_dur", Time: time.UnixMilli(baseMs + 60_000), Limit: 11,
	})
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("limit=11 raw hist err = %v, want ErrLimitExceeded", err)
	}

	// 3. Explicit limit=5 (<= 10) applied FIRST -> succeeds with truncation warning!
	res, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "http_dur", Time: time.UnixMilli(baseMs + 60_000), Limit: 5,
	})
	if err != nil {
		t.Fatalf("limit=5 raw hist failed: %v", err)
	}
	if len(res.Vector) != 5 || res.Vector[0].Histogram == nil {
		t.Fatalf("limit=5 got %d items, want 5 histograms", len(res.Vector))
	}
	if !slices.Contains(res.Warnings, "result truncated to limit; total matched series: 12") {
		t.Errorf("missing truncation warning: %v", res.Warnings)
	}

	// 4. Scalar histogram_quantile() on all 12 series succeeds with Limit=0.
	qRes, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "histogram_quantile(0.95, http_dur)", Time: time.UnixMilli(baseMs + 60_000),
	})
	if err != nil {
		t.Fatalf("histogram_quantile on 12 series failed: %v", err)
	}
	if len(qRes.Vector) != 12 || qRes.Vector[0].Float == nil {
		t.Fatalf("histogram_quantile got %d float samples, want 12", len(qRes.Vector))
	}

	// 5. RangeQuery raw histogram step guardrail: 121 steps -> ErrLimitExceeded; 120 steps -> OK; float 200 steps -> OK.
	_, err = eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: `http_dur{route="r00"}`,
		Start: time.UnixMilli(baseMs), End: time.UnixMilli(baseMs + 120*1000), Step: time.Second, // 121 steps
	})
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("121-step raw histogram range err = %v, want ErrLimitExceeded", err)
	}
	rRes, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: `http_dur{route="r00"}`,
		Start: time.UnixMilli(baseMs), End: time.UnixMilli(baseMs + 119*1000), Step: time.Second, // 120 steps
	})
	if err != nil {
		t.Fatalf("120-step raw histogram range failed: %v", err)
	}
	if len(rRes.Matrix) != 1 || len(rRes.Matrix[0].Histograms) == 0 {
		t.Fatalf("120-step raw histogram range empty: %+v", rRes)
	}
	fRange, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: `histogram_sum(http_dur{route="r00"})`,
		Start: time.UnixMilli(baseMs), End: time.UnixMilli(baseMs + 199*1000), Step: time.Second, // 200 steps
	})
	if err != nil || len(fRange.Matrix) != 1 {
		t.Fatalf("200-step float histogram_sum failed: err=%v len=%d", err, len(fRange.Matrix))
	}

	// 6. Per-query decoded bucket counter: cap = 15 (< 21 buckets in a SINGLE sample) must abort even on 1-sample instant query!
	bktEng := NewEngine(nil)
	defer func() { _ = bktEng.Close() }()
	bktEng.maxHistogramBuckets = 15
	_, err = bktEng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: `http_dur{route="r00"}`, Time: time.UnixMilli(baseMs),
	})
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("single-sample bucket cap err = %v, want ErrLimitExceeded", err)
	}
	if bktEng.mem.GlobalUsed() != 0 {
		t.Errorf("bktEng leaked %d bytes", bktEng.mem.GlobalUsed())
	}

	// 7. Streaming JSON response byte cap for raw histograms.
	sizeEng := NewEngine(nil)
	defer func() { _ = sizeEng.Close() }()
	sizeEng.maxHistogramRespBytes = 128
	_, err = sizeEng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: `http_dur{route="r00"}`, Time: time.UnixMilli(baseMs),
	})
	if !errors.Is(err, ErrLimitExceeded) || !strings.Contains(err.Error(), "histogram_quantile()") {
		t.Fatalf("tight JSON size cap err = %v, want ErrLimitExceeded", err)
	}
}

func TestMultiMetricOrderingTopKAndRetentionClipping(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	baseMs := now.Add(-5 * time.Minute).UnixMilli()

	// Pre-'_' label name `Zone` causes (__name__ asc, labels.Compare asc) to differ from pure labels.Compare!
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "alpha_metric"},
		{Name: "env", Value: "prod"},
	}, []pipeline.FloatSample{{TimestampMs: baseMs, Value: 10}})
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "Zone", Value: "eu"},
		{Name: "__name__", Value: "zeta_metric"},
	}, []pipeline.FloatSample{{TimestampMs: baseMs, Value: 50}})
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "A_first", Value: "1"},
		{Name: "__name__", Value: "mid_metric"},
	}, []pipeline.FloatSample{{TimestampMs: baseMs, Value: 30}})

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	// Default order must be strict labels.Compare: {A_first="1", __name__="mid_metric"} < {Zone="eu", __name__="zeta_metric"} < {__name__="alpha_metric", env="prod"}
	res, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: `{__name__=~".+_metric"}`, Time: time.UnixMilli(baseMs),
	})
	if err != nil {
		t.Fatalf("multi-metric query: %v", err)
	}
	if len(res.Vector) != 3 {
		t.Fatalf("got %d series, want 3", len(res.Vector))
	}
	gotNames := []string{
		metricNameOfPairs(res.Vector[0].Metric),
		metricNameOfPairs(res.Vector[1].Metric),
		metricNameOfPairs(res.Vector[2].Metric),
	}
	wantNames := []string{"mid_metric", "zeta_metric", "alpha_metric"}
	if !slices.Equal(gotNames, wantNames) {
		t.Errorf("labels.Compare order = %v, want %v", gotNames, wantNames)
	}

	// topk() must preserve value order (50, 30) rather than re-sorting by labels.Compare!
	topRes, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: `topk(2, {__name__=~".+_metric"})`, Time: time.UnixMilli(baseMs),
	})
	if err != nil {
		t.Fatalf("topk query: %v", err)
	}
	if len(topRes.Vector) != 2 || topRes.Vector[0].Float.Value != 50 || topRes.Vector[1].Float.Value != 30 {
		t.Errorf("topk order broken: %+v", topRes.Vector)
	}

	// RangeQuery with end < effective_retention_start_ms returns empty matrix.
	emptyRange, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: "alpha_metric",
		Start: now.Add(-30 * time.Minute), End: now.Add(-20 * time.Minute), Step: time.Minute,
	})
	if err != nil {
		t.Fatalf("out-of-retention range query: %v", err)
	}
	if len(emptyRange.Matrix) != 0 {
		t.Errorf("expected empty matrix before retention, got %d series", len(emptyRange.Matrix))
	}
}

func TestRuleOverlayPushdownCollapseAndDiscovery(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	t1 := now.Add(-4 * time.Minute).UnixMilli()
	t2 := now.Add(-3 * time.Minute).UnixMilli()

	// Series 1 & 2 collide when pod is dropped: pod="a" is lexicographically smaller than pod="b"!
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "http_reqs"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "b"},
	}, []pipeline.FloatSample{
		{TimestampMs: t1, Value: 200},
		{TimestampMs: t2, Value: 250},
	}, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: t2, val: 2.5, labels: []pipeline.LabelPair{{Name: "pod", Value: "keep_ex_pod"}, {Name: "trace_id", Value: "trace-new"}}})

	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "http_reqs"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "a"},
	}, []pipeline.FloatSample{
		{TimestampMs: t1, Value: 100},
	}, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: t1, val: 1.0, labels: []pipeline.LabelPair{{Name: "trace_id", Value: "trace-old"}}})

	// Series 3 will be dropped by drop_metric.
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "debug_junk"},
		{Name: "env", Value: "prod"},
	}, []pipeline.FloatSample{{TimestampMs: t1, Value: 999}})

	compiled := mustCompileRules(t, rules.RuleSet{
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_junk", MatchType: rules.MatchExact},
			{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "http_reqs", MatchType: rules.MatchExact, Label: "pod"},
		},
	})

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	// InstantQuery at t1 under rule_mode=after:
	// - debug_junk dropped
	// - pod dropped -> 2 series collapse to 1
	// - at t1, pod="a" (value 100) wins over pod="b" (value 200) because `{__name__="http_reqs", env="prod", pod="a"}` < `{...pod="b"}`!
	// - negative matcher pod="" matches post-rule series even though pre-rule series had pod="a"/"b"!
	res, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, RuleMode: RuleModeAfter, CompiledRules: compiled,
		Query: `http_reqs{pod=""}`, Time: time.UnixMilli(t1),
	})
	if err != nil {
		t.Fatalf("after InstantQuery: %v", err)
	}
	if len(res.Vector) != 1 || res.Vector[0].Float == nil || res.Vector[0].Float.Value != 100 {
		t.Fatalf("collapsed value at t1 = %+v, want 100 (pod=a wins)", res.Vector)
	}
	wantWarn := "1 surviving series collapsed after relabelling; counter rates may show collision artefacts"
	if !slices.Contains(res.Warnings, wantWarn) {
		t.Errorf("warnings = %v, want %q", res.Warnings, wantWarn)
	}

	// RangeQuery [t1, t2] merges t1 (100 from pod="a") and t2 (250 from pod="b").
	rRes, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, RuleMode: RuleModeAfter, CompiledRules: compiled,
		Query: `http_reqs{pod!="b"}`, Start: time.UnixMilli(t1), End: time.UnixMilli(t2), Step: time.Minute,
	})
	if err != nil {
		t.Fatalf("after RangeQuery: %v", err)
	}
	if len(rRes.Matrix) != 1 || len(rRes.Matrix[0].Floats) != 2 {
		t.Fatalf("after RangeQuery = %+v, want 1 series with 2 points", rRes.Matrix)
	}
	if rRes.Matrix[0].Floats[0].Value != 100 || rRes.Matrix[0].Floats[1].Value != 250 {
		t.Errorf("merged points = %+v, want [100, 250]", rRes.Matrix[0].Floats)
	}

	// Enforce QueryMaxCollapseFanIn = 1 on sample queries, while discovery endpoints remain EXEMPT!
	fanEng := NewEngine(nil)
	defer func() { _ = fanEng.Close() }()
	fanEng.maxCollapseFanIn = 1

	if _, err := fanEng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, RuleMode: RuleModeAfter, CompiledRules: compiled,
		Query: "http_reqs", Time: time.UnixMilli(t1),
	}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("collapse fan-in exceeded err = %v, want ErrLimitExceeded", err)
	}

	// Series, LabelNames, LabelValues, Exemplars, HistorySeries are EXEMPT from QueryMaxCollapseFanIn!
	serRes, err := fanEng.Series(context.Background(), SeriesRequest{
		Store: store, RuleMode: RuleModeAfter, CompiledRules: compiled,
		Match: []string{`{env="prod"}`},
	})
	if err != nil || len(serRes.Series) != 1 || serRes.Series[0]["pod"] != "" {
		t.Fatalf("Series after collapse = %+v, err=%v", serRes, err)
	}

	lnRes, err := fanEng.LabelNames(context.Background(), LabelNamesRequest{
		Store: store, RuleMode: RuleModeAfter, CompiledRules: compiled,
	})
	if err != nil || !slices.Equal(lnRes.Names, []string{"__name__", "env"}) {
		t.Fatalf("LabelNames after = %+v, err=%v, want [__name__ env]", lnRes, err)
	}

	lvRes, err := fanEng.LabelValues(context.Background(), LabelValuesRequest{
		Store: store, RuleMode: RuleModeAfter, CompiledRules: compiled,
		Name: "pod",
	})
	if err != nil || len(lvRes.Values) != 0 {
		t.Fatalf("LabelValues(pod) after = %+v, err=%v, want empty", lvRes, err)
	}

	// Exemplars: highest TimestampMs (t2, trace-new) wins on collapse, and exemplar label "pod" is NOT dropped!
	exRes, err := fanEng.Exemplars(context.Background(), ExemplarsRequest{
		Store: store, RuleMode: RuleModeAfter, CompiledRules: compiled,
		Query: "rate(http_reqs[5m])",
	})
	if err != nil || len(exRes.Series) != 1 || len(exRes.Series[0].Exemplars) != 1 {
		t.Fatalf("Exemplars after = %+v, err=%v", exRes, err)
	}
	if exRes.Series[0].SeriesLabels["pod"] != "" {
		t.Errorf("seriesLabels still has dropped pod: %+v", exRes.Series[0].SeriesLabels)
	}
	if exRes.Series[0].Exemplars[0].Labels["trace_id"] != "trace-new" || exRes.Series[0].Exemplars[0].Labels["pod"] != "keep_ex_pod" {
		t.Errorf("exemplar labels modified or wrong winner: %+v", exRes.Series[0].Exemplars[0])
	}

	// Dynamic $1 TargetLabel (MutatesAllLabels() == true): verify sound evaluation without pushdown!
	dynRules := mustCompileRules(t, rules.RuleSet{
		Rules: []rules.Rule{
			{
				Kind:         rules.KindReplace,
				Enabled:      true,
				SourceLabels: []string{"env"},
				Regex:        "(prod)",
				TargetLabel:  "dyn_$1",
				Replacement:  strPtr("yes"),
			},
		},
	})
	if !dynRules.MutatesAllLabels() {
		t.Fatalf("expected MutatesAllLabels() == true")
	}
	dynRes, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, RuleMode: RuleModeAfter, CompiledRules: dynRules,
		Query: `http_reqs{dyn_prod="yes"}`, Time: time.UnixMilli(t1),
	})
	if err != nil || len(dynRes.Vector) != 2 {
		t.Fatalf("dynamic TargetLabel query = %+v, err=%v, want 2 series", dynRes, err)
	}
}

func TestExemplarsAfterCollapsePoolBalance(t *testing.T) {
	t.Parallel()

	const metric, groups, poolBytes = "exemplar_pool_gauge", 128, 112 << 10
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	old := now.Add(-3 * time.Minute)
	large := now.Add(-2 * time.Minute)
	newest := now.Add(-time.Minute)
	// Canonical series order is group, then pod. Each group's winner grows and
	// then shrinks before the next group, so only one large winner is needed at once.
	winners := []struct {
		pod, trace string
		stamp      time.Time
	}{
		{"a", "old", old},
		{"b" + strings.Repeat("x", 1024), strings.Repeat("x", 120), large},
		{"c", "new", newest},
	}
	for i := range groups {
		for _, winner := range winners {
			recordFloatSeries(store, now, []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "group", Value: fmt.Sprintf("g-%03d", i)},
				{Name: "pod", Value: winner.pod},
			}, nil, struct {
				ts     int64
				val    float64
				labels []pipeline.LabelPair
			}{ts: winner.stamp.UnixMilli(), labels: []pipeline.LabelPair{{Name: "trace_id", Value: winner.trace}}})
		}
	}
	if err := store.ForceSeal(t.Context()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}
	compiled := mustCompileRules(t, rules.RuleSet{Rules: []rules.Rule{
		{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: metric, MatchType: rules.MatchExact, Label: "pod"},
	}})
	eng := NewEngine(nil)
	t.Cleanup(func() { _ = eng.Close() })
	eng.mem = limit.NewBytePool(poolBytes)

	for _, tc := range []struct {
		name, trace string
		end         time.Time
		wantErr     error
	}{
		{name: "initial", trace: "old", end: old},
		{name: "growth", end: large, wantErr: ErrLimitExceeded},
		{name: "shrink", trace: "new", end: newest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := eng.Exemplars(t.Context(), ExemplarsRequest{
				Store: store, RuleMode: RuleModeAfter, CompiledRules: compiled,
				Query: metric, Start: &old, End: &tc.end, Limit: groups,
			})
			if balance := eng.mem.GlobalUsed(); balance != 0 {
				t.Errorf("query pool balance after Exemplars = %d, want 0", balance)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Exemplars under constrained pool: got %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				return
			}
			if len(res.Series) != groups {
				t.Fatalf("got %d exemplar series, want %d", len(res.Series), groups)
			}
			for i, ser := range res.Series {
				group := fmt.Sprintf("g-%03d", i)
				if len(ser.SeriesLabels) != 2 || ser.SeriesLabels["__name__"] != metric || ser.SeriesLabels["group"] != group ||
					len(ser.Exemplars) != 1 || ser.Exemplars[0].Labels["trace_id"] != tc.trace || ser.Exemplars[0].TimestampMs != tc.end.UnixMilli() {
					t.Fatalf("group %s: got %+v, want one exemplar with trace %q at %d", group, ser, tc.trace, tc.end.UnixMilli())
				}
			}
		})
	}
}

func TestHistorySeriesPaginationAndBucketBudget(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	// Empty session with StartMs == nil -> Total 0, Items [].
	emptyRes, err := eng.HistorySeries(context.Background(), HistorySeriesRequest{
		Store: store, RulesRevision: 7,
	})
	if err != nil || emptyRes.Total != 0 || len(emptyRes.Items) != 0 || emptyRes.RulesRevision != 7 {
		t.Fatalf("empty HistorySeries = %+v, err=%v", emptyRes, err)
	}

	t1 := now.Add(-3 * time.Minute).UnixMilli()
	t2 := now.Add(-2 * time.Minute).UnixMilli()

	// Record 3 float series (including NaN/+Inf) and 3 histogram series (21 buckets each).
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "a_gauge"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "p1"},
	}, []pipeline.FloatSample{{TimestampMs: t1, Value: math.NaN()}})
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "a_gauge"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "p2"},
	}, []pipeline.FloatSample{{TimestampMs: t2, Value: math.Inf(1)}})
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "b_drop"},
		{Name: "env", Value: "prod"},
	}, []pipeline.FloatSample{{TimestampMs: t1, Value: 1}})

	for i := range 3 {
		recordHistSeries(store, now, []pipeline.LabelPair{
			{Name: "__name__", Value: "c_hist"},
			{Name: "idx", Value: fmt.Sprintf("%d", i)},
		}, []pipeline.HistogramSample{{TimestampMs: t2, Int: makeTestIntHistogram(20, 1)}})
	}

	compiled := mustCompileRules(t, rules.RuleSet{
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetric, Enabled: true, Metric: "b_drop", MatchType: rules.MatchExact},
			{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "a_gauge", MatchType: rules.MatchExact, Label: "pod"},
		},
	})

	// Only p2 is active in Catalogue!
	hasSeries := func(ls []pipeline.LabelPair) bool {
		return lookupLabelPair(ls, "pod") == "p2"
	}

	// rule_mode="before", page 1, limit 3: sees a_gauge(p1), a_gauge(p2), b_drop with outcomes mutated, mutated, dropped.
	p1, err := eng.HistorySeries(context.Background(), HistorySeriesRequest{
		Store: store, CompiledRules: compiled, RulesRevision: 3, HasSeries: hasSeries,
		RuleMode: RuleModeBefore, Page: intPtr(1), Limit: intPtr(3),
	})
	if err != nil {
		t.Fatalf("HistorySeries before: %v", err)
	}
	if p1.Total != 6 || len(p1.Items) != 3 {
		t.Fatalf("before total=%d len=%d, want 6 and 3", p1.Total, len(p1.Items))
	}
	if p1.Items[0].RuleOutcome != "mutated" || p1.Items[0].ActiveInCatalogue {
		t.Errorf("item 0 = %+v, want mutated active=false", p1.Items[0])
	}
	if p1.Items[1].RuleOutcome != "mutated" || !p1.Items[1].ActiveInCatalogue {
		t.Errorf("item 1 = %+v, want mutated active=true", p1.Items[1])
	}
	if p1.Items[2].RuleOutcome != "dropped" {
		t.Errorf("item 2 = %+v, want dropped", p1.Items[2])
	}
	// Verify JSON marshalling succeeds even with NaN and +Inf LatestValue.
	if _, err := json.Marshal(p1.Items); err != nil {
		t.Fatalf("json.Marshal HistorySeriesItem with NaN/+Inf failed: %v", err)
	}

	// rule_mode="after": b_drop omitted, a_gauge p1+p2 collapse to 1 with CollapsedSeriesCount=1 and ActiveInCatalogue=true (because p2 is active)!
	afterRes, err := eng.HistorySeries(context.Background(), HistorySeriesRequest{
		Store: store, CompiledRules: compiled, RulesRevision: 3, HasSeries: hasSeries,
		RuleMode: RuleModeAfter,
	})
	if err != nil {
		t.Fatalf("HistorySeries after: %v", err)
	}
	if afterRes.Total != 4 || afterRes.CollapsedSeriesCount != 1 {
		t.Fatalf("after total=%d collapsed=%d, want 4 and 1", afterRes.Total, afterRes.CollapsedSeriesCount)
	}
	if !afterRes.Items[0].ActiveInCatalogue || afterRes.Items[0].RuleOutcome != "mutated" {
		t.Errorf("collapsed after item 0 = %+v, want active=true mutated", afterRes.Items[0])
	}
	// Latest value on collapsed a_gauge should come from p2 (t2 > t1, +Inf).
	if afterRes.Items[0].LastTimestampMs != t2 || afterRes.Items[0].LatestValue == nil || !math.IsInf(float64(*afterRes.Items[0].LatestValue), 1) {
		t.Errorf("collapsed latest payload = %+v, want ts=%d +Inf", afterRes.Items[0], t2)
	}

	// Per-page histogram bucket budget (tight cap = 30 -> item 0 uses 21 buckets, item 1 & 2 exceed 30 and set BucketsTruncated=true).
	bktEng := NewEngine(nil)
	defer func() { _ = bktEng.Close() }()
	bktEng.historySeriesMaxPageBuckets = 30

	hPage, err := bktEng.HistorySeries(context.Background(), HistorySeriesRequest{
		Store: store, Metric: "c_hist", Matchers: []string{`idx=~"[0-2]"`},
		StartMs: i64Ptr(t1), EndMs: i64Ptr(t2),
	})
	if err != nil {
		t.Fatalf("HistorySeries bucket budget: %v", err)
	}
	if len(hPage.Items) != 3 {
		t.Fatalf("got %d hist items, want 3", len(hPage.Items))
	}
	if hPage.Items[0].BucketsTruncated || hPage.Items[0].LatestHistogram == nil || len(hPage.Items[0].LatestHistogram.Buckets) != 21 {
		t.Errorf("hist item 0 = %+v, want 21 buckets not truncated", hPage.Items[0])
	}
	for _, idx := range []int{1, 2} {
		if !hPage.Items[idx].BucketsTruncated || hPage.Items[idx].LatestHistogram == nil || len(hPage.Items[idx].LatestHistogram.Buckets) != 0 {
			t.Errorf("hist item %d = %+v, want truncated with omitted buckets", idx, hPage.Items[idx])
		}
	}
}

func TestOverlappingCrossSegmentLWWAndStaleNaN(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	t1 := now.Add(-3 * time.Minute).UnixMilli()
	t2 := now.Add(-2 * time.Minute).UnixMilli()
	lbls := []pipeline.LabelPair{
		{Name: "__name__", Value: "overlap_metric"},
		{Name: "env", Value: "prod"},
	}

	// Segment 1 (sealed .csg): t1=10, t2=20
	recordFloatSeries(store, now, lbls, []pipeline.FloatSample{
		{TimestampMs: t1, Value: 10},
		{TimestampMs: t2, Value: 20},
	})
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}

	// ActiveSpool (higher SegmentSeq): overwrite t1 with 99, overwrite t2 with StaleNaN!
	recordFloatSeries(store, now, lbls, []pipeline.FloatSample{
		{TimestampMs: t1, Value: 99},
		{TimestampMs: t2, Value: math.Float64frombits(value.StaleNaN)},
	})

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	r1, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "overlap_metric", Time: time.UnixMilli(t1),
	})
	if err != nil || len(r1.Vector) != 1 || r1.Vector[0].Float.Value != 99 {
		t.Fatalf("LWW at t1 = %+v, err=%v, want 99", r1, err)
	}

	// At t2, StaleNaN from newer segment overrides 20 from older segment -> series is stale (empty vector)!
	r2, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "overlap_metric", Time: time.UnixMilli(t2),
	})
	if err != nil || len(r2.Vector) != 0 {
		t.Fatalf("StaleNaN LWW at t2 = %+v, err=%v, want empty vector", r2, err)
	}
}

func TestConcurrentQueriesAndIngestRace(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	baseMs := now.Add(-5 * time.Minute).UnixMilli()

	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "race_metric"},
		{Name: "env", Value: "prod"},
	}, []pipeline.FloatSample{{TimestampMs: baseMs, Value: 1}})

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	var wg sync.WaitGroup
	// Writer goroutine ingesting and sealing.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 20 {
			recordFloatSeries(store, now, []pipeline.LabelPair{
				{Name: "__name__", Value: "race_metric"},
				{Name: "env", Value: "prod"},
			}, []pipeline.FloatSample{{TimestampMs: baseMs + int64(i+1)*1000, Value: float64(i + 2)}})
			if i == 10 {
				_ = store.ForceSeal(context.Background())
			}
		}
	}()

	// Concurrent readers across all endpoints.
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				_, _ = eng.InstantQuery(context.Background(), InstantQueryRequest{
					Store: store, Query: "race_metric", Time: time.UnixMilli(baseMs + 20_000),
				})
				_, _ = eng.RangeQuery(context.Background(), RangeQueryRequest{
					Store: store, Query: "rate(race_metric[1m])",
					Start: time.UnixMilli(baseMs), End: time.UnixMilli(baseMs + 20_000), Step: 5 * time.Second,
				})
				_, _ = eng.Series(context.Background(), SeriesRequest{
					Store: store, Match: []string{"race_metric"},
				})
				_, _ = eng.LabelNames(context.Background(), LabelNamesRequest{
					Store: store,
				})
				_, _ = eng.LabelValues(context.Background(), LabelValuesRequest{
					Store: store, Name: "env",
				})
				_, _ = eng.HistorySeries(context.Background(), HistorySeriesRequest{
					Store: store,
				})
			}
		}()
	}
	wg.Wait()

	if eng.Inflight() != 0 {
		t.Errorf("Inflight() = %d, want 0", eng.Inflight())
	}
	if eng.mem.GlobalUsed() != 0 {
		t.Errorf("BytePool leaked %d bytes after concurrent run", eng.mem.GlobalUsed())
	}
}

func TestPrometheusDataJSONFormats(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	t1 := now.Add(-2 * time.Minute).UnixMilli()

	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "f_metric"},
	}, []pipeline.FloatSample{{TimestampMs: t1, Value: math.Inf(1)}})
	recordHistSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "h_metric"},
	}, []pipeline.HistogramSample{{TimestampMs: t1, Int: makeTestIntHistogram(3, 2)}})

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	// Scalar DataJSON
	scRes, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "1 + 2", Time: time.UnixMilli(t1),
	})
	if err != nil {
		t.Fatalf("scalar query: %v", err)
	}
	var scObj map[string]any
	if err := json.Unmarshal(scRes.DataJSON, &scObj); err != nil {
		t.Fatalf("unmarshal scalar DataJSON: %v", err)
	}
	if scObj["resultType"] != "scalar" {
		t.Errorf("scalar resultType = %v", scObj["resultType"])
	}

	// Vector with +Inf float -> "value": [ts, "+Inf"]
	fRes, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "f_metric", Time: time.UnixMilli(t1),
	})
	if err != nil {
		t.Fatalf("float query: %v", err)
	}
	if !strings.Contains(string(fRes.DataJSON), `"+Inf"`) || !strings.Contains(string(fRes.DataJSON), `"value"`) {
		t.Errorf("unexpected float vector DataJSON: %s", fRes.DataJSON)
	}

	// Vector with native histogram -> "histogram": [ts, {"count":..., "sum":..., "buckets":[[...]]}]
	hRes, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "h_metric", Time: time.UnixMilli(t1),
	})
	if err != nil {
		t.Fatalf("hist query: %v", err)
	}
	var hEnv struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric    map[string]string  `json:"metric"`
			Histogram [2]json.RawMessage `json:"histogram"`
		} `json:"result"`
	}
	if err := json.Unmarshal(hRes.DataJSON, &hEnv); err != nil {
		t.Fatalf("unmarshal hist DataJSON: %v (%s)", err, hRes.DataJSON)
	}
	if hEnv.ResultType != "vector" || len(hEnv.Result) != 1 {
		t.Fatalf("unexpected hist envelope: %+v", hEnv)
	}
	var hPayload struct {
		Count   string   `json:"count"`
		Sum     string   `json:"sum"`
		Buckets [][4]any `json:"buckets"`
	}
	if err := json.Unmarshal(hEnv.Result[0].Histogram[1], &hPayload); err != nil {
		t.Fatalf("unmarshal hist payload: %v", err)
	}
	if hPayload.Count == "" || hPayload.Sum == "" || len(hPayload.Buckets) != 4 {
		t.Errorf("unexpected hist payload: %+v", hPayload)
	}
}

func TestMultiMatchDiscoveryRespectsQueryMemPool(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, bigStore := newTestHistoryStore(t, now)
	baseMs := now.Add(-2 * time.Minute).UnixMilli()

	// Create 8 disjoint metrics (each sealed into its own .csg segment so single-metric
	// TOC/sub-index stays tiny), each contributing ~8 KiB of distinct label names and
	// values so any single selector fits in a 48 KiB BytePool while the 8-selector union
	// (~64 KiB retained) MUST exceed the pool!
	for m := range 8 {
		for k := range 32 {
			recordFloatSeries(bigStore, now, []pipeline.LabelPair{
				{Name: "__name__", Value: fmt.Sprintf("um_%d", m)},
				{Name: fmt.Sprintf("k_%d_%02d_%s", m, k, strings.Repeat("a", 220)), Value: "1"},
				{Name: "shared_tag", Value: fmt.Sprintf("v_%d_%02d_%s", m, k, strings.Repeat("b", 220))},
			}, []pipeline.FloatSample{{TimestampMs: baseMs, Value: 1}})
		}
		if err := bigStore.ForceSeal(context.Background()); err != nil {
			t.Fatalf("ForceSeal bigStore m=%d: %v", m, err)
		}
	}

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()
	eng.mem = limit.NewBytePool(48 << 10)

	allMatches := []string{"um_0", "um_1", "um_2", "um_3", "um_4", "um_5", "um_6", "um_7"}

	if _, err := eng.LabelNames(context.Background(), LabelNamesRequest{
		Store: bigStore, Match: []string{"um_0"},
	}); err != nil {
		t.Fatalf("single-match LabelNames unexpectedly failed: %v", err)
	}
	if _, err := eng.LabelNames(context.Background(), LabelNamesRequest{
		Store: bigStore, Match: allMatches,
	}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("multi-match LabelNames err = %v, want ErrLimitExceeded", err)
	}
	if eng.mem.GlobalUsed() != 0 {
		t.Errorf("LabelNames BytePool leaked: used=%d", eng.mem.GlobalUsed())
	}

	if _, err := eng.LabelValues(context.Background(), LabelValuesRequest{
		Store: bigStore, Name: "shared_tag", Match: []string{"um_0"},
	}); err != nil {
		t.Fatalf("single-match LabelValues unexpectedly failed: %v", err)
	}
	if _, err := eng.LabelValues(context.Background(), LabelValuesRequest{
		Store: bigStore, Name: "shared_tag", Match: allMatches,
	}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("multi-match LabelValues err = %v, want ErrLimitExceeded", err)
	}
	if eng.mem.GlobalUsed() != 0 {
		t.Errorf("LabelValues BytePool leaked: used=%d", eng.mem.GlobalUsed())
	}
}

func TestComputeRangeStepsOverflowAndSubMillisecondBoundaries(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	// 1. Extreme wide timestamps (±5e15s) where signed int64 (endMs - startMs) overflows!
	wideStart := time.Unix(-5e15, 0).UTC()
	wideEnd := time.Unix(5e15, 0).UTC()
	if _, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: "up",
		Start: wideStart, End: wideEnd, Step: time.Second,
	}); !errors.Is(err, ErrBadData) {
		t.Fatalf("extreme wide range (±5e15s) err = %v, want ErrBadData", err)
	}

	// 2. Sub-millisecond boundary truncation: start=...0009s (0ms), end=1200.0001s (1200000ms)
	// has nanosecond diff 1199.9992s (1200 steps in ns) but Prometheus truncates to ms -> 1201 steps > 1200!
	subStart := time.Unix(1700000000, 900_000).UTC() // 1700000000000 ms
	subEnd := time.Unix(1700001200, 100_000).UTC()   // 1700001200000 ms -> 1201 steps at 1s
	if _, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: "up",
		Start: subStart, End: subEnd, Step: time.Second,
	}); !errors.Is(err, ErrBadData) {
		t.Fatalf("sub-ms 1201-step boundary err = %v, want ErrBadData", err)
	}

	// Exactly 1200 steps on ms grid (1199s span) must NOT fail step validation.
	okEnd := time.Unix(1700001199, 100_000).UTC()
	if _, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: "up",
		Start: subStart, End: okEnd, Step: time.Second,
	}); err != nil {
		t.Fatalf("1200-step ms grid unexpectedly failed: %v", err)
	}

	// 3. Sub-millisecond step (500µs) must be rejected with ErrBadData.
	if _, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
		Store: store, Query: "up",
		Start: now.Add(-time.Second), End: now, Step: 500 * time.Microsecond,
	}); !errors.Is(err, ErrBadData) {
		t.Fatalf("500us step err = %v, want ErrBadData", err)
	}
}

func TestHistorySeriesAfterCollapseExemplarOnlyWinnerPreservesSample(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	t1 := now.Add(-3 * time.Minute).UnixMilli()
	t2 := now.Add(-2 * time.Minute).UnixMilli()

	// Series A has a real float sample at t1 (value 42.5), no exemplar.
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "ex_collapse_metric"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "a"},
	}, []pipeline.FloatSample{{TimestampMs: t1, Value: 42.5}})

	// Series B is exemplar-only at t2 (> t1) with NO float/histogram samples.
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "ex_collapse_metric"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "b"},
	}, nil, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: t2, val: 9.9, labels: []pipeline.LabelPair{{Name: "trace_id", Value: "tr-newer"}}})

	compiled := mustCompileRules(t, rules.RuleSet{
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "ex_collapse_metric", MatchType: rules.MatchExact, Label: "pod"},
		},
	})

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	res, err := eng.HistorySeries(context.Background(), HistorySeriesRequest{
		Store: store, CompiledRules: compiled, RuleMode: RuleModeAfter,
	})
	if err != nil {
		t.Fatalf("HistorySeries after: %v", err)
	}
	if res.Total != 1 || len(res.Items) != 1 || res.CollapsedSeriesCount != 1 {
		t.Fatalf("unexpected collapse summary: total=%d len=%d collapsed=%d", res.Total, len(res.Items), res.CollapsedSeriesCount)
	}
	item := res.Items[0]
	if item.LatestValue == nil || float64(*item.LatestValue) != 42.5 {
		t.Errorf("LatestValue = %v, want 42.5 preserved from sample contributor", item.LatestValue)
	}
	if item.LatestExemplar == nil || item.LatestExemplar.Labels["trace_id"] != "tr-newer" || item.LatestExemplar.TimestampMs != t2 {
		t.Errorf("LatestExemplar = %+v, want tr-newer at %d", item.LatestExemplar, t2)
	}
	if item.LastTimestampMs != t2 {
		t.Errorf("LastTimestampMs = %d, want %d", item.LastTimestampMs, t2)
	}

	// Subcase B: sample contributor ALSO has an exemplar at the exact same timestamp t1
	// (making guaranteedSample=false), while a second contributor is exemplar-only at t2 > t1.
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "ex_collapse_ambig"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "a"},
	}, []pipeline.FloatSample{{TimestampMs: t1, Value: 77.5}}, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: t1, val: 1.1, labels: []pipeline.LabelPair{{Name: "trace_id", Value: "tr-older"}}})
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "ex_collapse_ambig"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "b"},
	}, nil, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: t2, val: 2.2, labels: []pipeline.LabelPair{{Name: "trace_id", Value: "tr-newest"}}})

	compiledB := mustCompileRules(t, rules.RuleSet{
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "ex_collapse_ambig", MatchType: rules.MatchExact, Label: "pod"},
		},
	})
	resB, err := eng.HistorySeries(context.Background(), HistorySeriesRequest{
		Store: store, Metric: "ex_collapse_ambig", CompiledRules: compiledB, RuleMode: RuleModeAfter,
	})
	if err != nil {
		t.Fatalf("HistorySeries after (ambiguous): %v", err)
	}
	if len(resB.Items) != 1 || resB.Items[0].LatestValue == nil || float64(*resB.Items[0].LatestValue) != 77.5 {
		t.Fatalf("ambiguous collapse LatestValue = %+v, want 77.5", resB.Items)
	}
	if resB.Items[0].LatestExemplar == nil || resB.Items[0].LatestExemplar.Labels["trace_id"] != "tr-newest" {
		t.Errorf("ambiguous collapse LatestExemplar = %+v, want tr-newest", resB.Items[0].LatestExemplar)
	}
}

func TestHistorySeriesAfterCollapseExemplarPoolBalance(t *testing.T) {
	t.Parallel()

	const metric = "exemplar_balance_gauge"
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	stamp := now.Add(-time.Minute).UnixMilli()
	large := strings.Repeat("x", 120)
	for i, row := range []struct{ pod, trace string }{
		{"a", "old"}, {"b", large}, {"c", "new"}, {"d", ""},
	} {
		series := []pipeline.LabelPair{{Name: "__name__", Value: metric}, {Name: "pod", Value: row.pod}}
		// The tied sample timestamps keep the same ChunkRef throughout the collapse.
		samples := []pipeline.FloatSample{{TimestampMs: stamp, Value: float64(i)}}
		if row.trace == "" {
			recordFloatSeries(store, now, series, samples)
			continue
		}
		recordFloatSeries(store, now, series, samples, struct {
			ts     int64
			val    float64
			labels []pipeline.LabelPair
		}{ts: stamp - 10 + int64(i), labels: []pipeline.LabelPair{{Name: "trace_id", Value: row.trace}}})
	}
	if err := store.ForceSeal(t.Context()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}

	compiled := mustCompileRules(t, rules.RuleSet{Rules: []rules.Rule{
		{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: metric, MatchType: rules.MatchExact, Label: "pod"},
	}})
	eng := NewEngine(nil)
	t.Cleanup(func() { _ = eng.Close() })
	eng.mem = limit.NewBytePool(64 << 10)
	used := make(map[string]int64)
	res, err := eng.HistorySeries(t.Context(), HistorySeriesRequest{
		Store: store, Metric: metric, CompiledRules: compiled, RuleMode: RuleModeAfter, EndMs: i64Ptr(now.UnixMilli()),
		HasSeries: func(ls []pipeline.LabelPair) bool {
			// Observe the previous row's reservation before this row is processed.
			used[ls[1].Value] = eng.mem.GlobalUsed()
			return true
		},
	})
	if balance := eng.mem.GlobalUsed(); balance != 0 {
		t.Errorf("query pool balance after HistorySeries = %d, want 0", balance)
	}
	if err != nil {
		t.Fatalf("HistorySeries under constrained pool: %v", err)
	}
	if len(used) != 4 || res.Total != 1 || len(res.Items) != 1 || res.CollapsedSeriesCount != 3 {
		t.Fatalf("unexpected collapse: visited=%d total=%d items=%d collapsed=%d", len(used), res.Total, len(res.Items), res.CollapsedSeriesCount)
	}
	if ex := res.Items[0].LatestExemplar; ex == nil || ex.Labels["trace_id"] != "new" || ex.TimestampMs != stamp-8 {
		t.Errorf("LatestExemplar = %+v, want new at %d", ex, stamp-8)
	}
	if growth := used["c"] - used["b"]; growth != int64(len(large)-len("old")) {
		t.Errorf("large exemplar increased query pool usage by %d bytes, want %d", growth, len(large)-len("old"))
	}
	if excess := used["d"] - used["b"]; excess != 0 {
		t.Errorf("smaller exemplar left %d excess bytes in the query pool, want 0", excess)
	}
}

func TestHistorySeriesAfterCollapseMidChunkEndMsPicksTrueLatestSample(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	base := now.Add(-5 * time.Minute).UnixMilli()
	t10 := base + 10_000
	t20 := base + 20_000
	t25 := base + 25_000
	t30 := base + 30_000

	// Series A has samples at 10s and 30s in a single sealed chunk; with end_ms=25s,
	// its chunk header bound is min(30s, 25s) = 25s even though its true latest
	// sample in-window is at 10s.
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "mid_chunk_metric"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "a"},
	}, []pipeline.FloatSample{
		{TimestampMs: t10, Value: 11},
		{TimestampMs: t30, Value: 33},
	})
	// Series B has a sample at 20s (chunk header bound 20s < 25s, but true latest 20s > 10s!).
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "mid_chunk_metric"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "b"},
	}, []pipeline.FloatSample{
		{TimestampMs: t20, Value: 22},
	})
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}

	compiled := mustCompileRules(t, rules.RuleSet{
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "mid_chunk_metric", MatchType: rules.MatchExact, Label: "pod"},
		},
	})

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	res, err := eng.HistorySeries(context.Background(), HistorySeriesRequest{
		Store:         store,
		CompiledRules: compiled,
		RuleMode:      RuleModeAfter,
		StartMs:       i64Ptr(base),
		EndMs:         i64Ptr(t25),
	})
	if err != nil {
		t.Fatalf("HistorySeries after mid-chunk end_ms: %v", err)
	}
	if res.Total != 1 || len(res.Items) != 1 || res.CollapsedSeriesCount != 1 {
		t.Fatalf("unexpected collapse summary: total=%d len=%d collapsed=%d", res.Total, len(res.Items), res.CollapsedSeriesCount)
	}
	item := res.Items[0]
	if item.LatestValue == nil || float64(*item.LatestValue) != 22 {
		t.Fatalf("LatestValue = %v (ts=%d), want 22 (ts=%d from contributor B, not stale 10s sample from A)", item.LatestValue, item.LastTimestampMs, t20)
	}
	if item.LastTimestampMs != t20 {
		t.Errorf("LastTimestampMs = %d, want %d", item.LastTimestampMs, t20)
	}
}

type spoolScanObserver struct {
	selfobs.NopHistoryObserver
	reads int
}

func (o *spoolScanObserver) ObserveDiskError(op string) {
	if op == "read" {
		o.reads++
	}
}

func TestHistorySeriesAfterCollapseScanPassesDoNotGrowWithLimit(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	base := now.Add(-time.Minute).UnixMilli()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	obs := &spoolScanObserver{}
	var spoolPath string
	_, store := openTestHistoryStore(t, history.ManagerOptions{
		Config:   cfg,
		Now:      func() time.Time { return now },
		Observer: obs,
		FaultHooks: &history.StorageFaultHooks{
			ManualWorkers: true,
			BeforeOpen: func(op, relPath string) error {
				if op == "spool_open" {
					spoolPath = filepath.Join(cfg.DataDir, relPath)
				}
				return nil
			},
		},
	})

	const metric = "mid_chunk_metric"
	zones := []string{"east", "west"}
	latestValues := []float64{22, 44}
	latestTS, endMs := base+20_000, base+25_000
	for i, zone := range zones {
		// In each row the first pod has the higher chunk bound, but its
		// latest sample in the window is older than the second pod's.
		for _, pod := range []string{"a", "b", "c"} {
			samples := []pipeline.FloatSample{{TimestampMs: latestTS, Value: latestValues[i]}}
			switch pod {
			case "a":
				samples = []pipeline.FloatSample{
					{TimestampMs: base + 10_000, Value: -1},
					{TimestampMs: base + 30_000, Value: -2},
				}
			case "c":
				samples[0].Value = -3 // Loses the timestamp tie to pod b.
			}
			recordFloatSeries(store, now, []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "pod", Value: pod},
				{Name: "zone", Value: zone},
			}, samples)
		}
	}
	if err := store.ForceSeal(ctx); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}

	// A single overlapping corrupt spool reports one read error per scan
	// without contributing rows or requiring hooks in the query engine.
	spoolPath = ""
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: metric},
	}, []pipeline.FloatSample{{TimestampMs: latestTS, Value: 0}})
	spoolData, err := os.ReadFile(spoolPath)
	if err != nil {
		t.Fatalf("read test spool: %v", err)
	}
	clear(spoolData)
	if err := os.WriteFile(spoolPath, spoolData, 0o600); err != nil {
		t.Fatalf("corrupt test spool: %v", err)
	}

	compiled := mustCompileRules(t, rules.RuleSet{Rules: []rules.Rule{
		{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: metric, MatchType: rules.MatchExact, Label: "pod"},
	}})
	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	queryPage := func(page, limit int) int {
		t.Helper()
		obs.reads = 0
		res, err := eng.HistorySeries(ctx, HistorySeriesRequest{
			Store: store, CompiledRules: compiled, RuleMode: RuleModeAfter,
			StartMs: &base, EndMs: &endMs, Page: &page, Limit: &limit,
		})
		if err != nil {
			t.Fatalf("HistorySeries page %d limit %d: %v", page, limit, err)
		}
		if res.Total != len(zones) || len(res.Items) != limit || res.CollapsedSeriesCount != 4 {
			t.Fatalf("page %d limit %d: total=%d items=%d collapsed=%d", page, limit, res.Total, len(res.Items), res.CollapsedSeriesCount)
		}
		for i, item := range res.Items {
			want := (page-1)*limit + i
			if item.Labels["zone"] != zones[want] || item.LastTimestampMs != latestTS || item.LatestValue == nil || float64(*item.LatestValue) != latestValues[want] {
				t.Errorf("page %d limit %d row %d: got %+v, want zone %q value %v at %d", page, limit, i, item, zones[want], latestValues[want], latestTS)
			}
		}
		return obs.reads
	}

	small, wide, next := queryPage(1, 1), queryPage(1, 2), queryPage(2, 1)
	if small < 1 || small > 2 || wide != small || next != small {
		t.Fatalf("history scan passes: limit 1 = %d, limit 2 = %d, next page = %d; want the same count within 1..2", small, wide, next)
	}
}

func TestNulByteLabelValuesDoNotCollide(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	t1 := now.Add(-2 * time.Minute).UnixMilli()
	t2 := now.Add(-1 * time.Minute).UnixMilli()

	// Valid UTF-8 label value containing NUL bytes that collides with a 2-label
	// series under naive \x00 delimiter encoding:
	//   {__name__="nul_m", a="x\x00b\x00y"} vs {__name__="nul_m", a="x", b="y"}
	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "nul_m"},
		{Name: "a", Value: "x\x00b\x00y"},
		{Name: "extra", Value: "dropme"},
	}, []pipeline.FloatSample{
		{TimestampMs: t1, Value: 100},
		{TimestampMs: t2, Value: 110},
	}, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: t2, val: 1.0, labels: []pipeline.LabelPair{{Name: "trace_id", Value: "tr-nul"}}})

	recordFloatSeries(store, now, []pipeline.LabelPair{
		{Name: "__name__", Value: "nul_m"},
		{Name: "a", Value: "x"},
		{Name: "b", Value: "y"},
		{Name: "extra", Value: "dropme"},
	}, []pipeline.FloatSample{
		{TimestampMs: t1, Value: 200},
		{TimestampMs: t2, Value: 220},
	}, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: t2, val: 2.0, labels: []pipeline.LabelPair{{Name: "trace_id", Value: "tr-two"}}})

	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}

	// Mutating rule drops `extra`, forcing post-rule key deduplication across
	// RuleOverlayQueryable, Series, Exemplars, and HistorySeries.
	compiled := mustCompileRules(t, rules.RuleSet{
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "nul_m", MatchType: rules.MatchExact, Label: "extra"},
		},
	})

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	for _, mode := range []string{RuleModeBefore, RuleModeAfter} {
		// 1. Series must keep both series distinct.
		serRes, err := eng.Series(context.Background(), SeriesRequest{
			Store: store, RuleMode: mode, CompiledRules: compiled,
			Match: []string{"nul_m"},
		})
		if err != nil {
			t.Fatalf("[%s] Series: %v", mode, err)
		}
		if len(serRes.Series) != 2 {
			t.Fatalf("[%s] Series len = %d, want 2 (NUL-byte collision dropped a series): %+v", mode, len(serRes.Series), serRes.Series)
		}

		// 2. InstantQuery must return both series with distinct values and zero collapse warnings.
		iqRes, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
			Store: store, RuleMode: mode, CompiledRules: compiled,
			Query: "nul_m", Time: time.UnixMilli(t2),
		})
		if err != nil {
			t.Fatalf("[%s] InstantQuery: %v", mode, err)
		}
		if len(iqRes.Vector) != 2 {
			t.Fatalf("[%s] InstantQuery len = %d, want 2: %+v", mode, len(iqRes.Vector), iqRes.Vector)
		}
		if len(iqRes.Warnings) != 0 {
			t.Errorf("[%s] InstantQuery unexpected warnings (spurious collapse?): %v", mode, iqRes.Warnings)
		}

		// 3. RangeQuery must return both series.
		rqRes, err := eng.RangeQuery(context.Background(), RangeQueryRequest{
			Store: store, RuleMode: mode, CompiledRules: compiled,
			Query: "nul_m", Start: time.UnixMilli(t1), End: time.UnixMilli(t2), Step: time.Minute,
		})
		if err != nil {
			t.Fatalf("[%s] RangeQuery: %v", mode, err)
		}
		if len(rqRes.Matrix) != 2 {
			t.Fatalf("[%s] RangeQuery len = %d, want 2: %+v", mode, len(rqRes.Matrix), rqRes.Matrix)
		}

		// 4. Exemplars must keep both series distinct.
		exRes, err := eng.Exemplars(context.Background(), ExemplarsRequest{
			Store: store, RuleMode: mode, CompiledRules: compiled,
			Query: "nul_m",
		})
		if err != nil {
			t.Fatalf("[%s] Exemplars: %v", mode, err)
		}
		if len(exRes.Series) != 2 {
			t.Fatalf("[%s] Exemplars len = %d, want 2: %+v", mode, len(exRes.Series), exRes.Series)
		}

		// 5. HistorySeries must keep both series distinct with CollapsedSeriesCount == 0.
		hsRes, err := eng.HistorySeries(context.Background(), HistorySeriesRequest{
			Store: store, RuleMode: mode, CompiledRules: compiled,
			Metric: "nul_m",
		})
		if err != nil {
			t.Fatalf("[%s] HistorySeries: %v", mode, err)
		}
		if hsRes.Total != 2 || len(hsRes.Items) != 2 || hsRes.CollapsedSeriesCount != 0 {
			t.Fatalf("[%s] HistorySeries total=%d len=%d collapsed=%d, want 2, 2, 0", mode, hsRes.Total, len(hsRes.Items), hsRes.CollapsedSeriesCount)
		}
	}
}

func TestRetainedSpoolChunkRefPayloadsChargedToQueryMemPool(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	base := now.Add(-5 * time.Minute).UnixMilli()

	// Ingest 3 disjoint metrics into the LIVE (unsealed) ActiveSpool, each carrying
	// 2 series x 32 samples of 512-bucket native histograms (~260 KiB of decoded
	// histogram observations per metric inside ChunkRef.spoolSources).
	metrics := []string{"spool_hist_a", "spool_hist_b", "spool_hist_c"}
	for _, metric := range metrics {
		for idx := range 2 {
			hists := make([]pipeline.HistogramSample, 32)
			for s := range 32 {
				hists[s] = pipeline.HistogramSample{
					TimestampMs: base + int64(s)*1000,
					Int:         makeTestIntHistogram(512, float64(s+1)),
				}
			}
			recordHistSeries(store, now, []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "idx", Value: fmt.Sprintf("%d", idx)},
				{Name: "extra", Value: "v"},
			}, hists)
		}
	}

	// 1. Direct Querier check: while Querier holds live-spool ChunkRefs from Select,
	// QueryMemPool MUST reflect the retained decoded histogram payloads (> 200 KiB),
	// and release back to exact 0 on Close().
	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()

	qable := &ruleOverlayQueryable{
		store:            store,
		ruleMode:         RuleModeBefore,
		mem:              eng.mem,
		maxCollapseFanIn: config.QueryMaxCollapseFanIn,
	}
	qr, err := qable.Querier(base, base+60_000)
	if err != nil {
		t.Fatalf("Querier: %v", err)
	}
	mA, err := labels.NewMatcher(labels.MatchEqual, rules.MetricNameLabel, "spool_hist_a")
	if err != nil {
		_ = qr.Close()
		t.Fatalf("matcher: %v", err)
	}
	ss := qr.Select(context.Background(), false, nil, mA)
	if ss.Err() != nil {
		_ = qr.Close()
		t.Fatalf("Select: %v", ss.Err())
	}
	heldWhileOpen := eng.mem.GlobalUsed()
	if heldWhileOpen < 200<<10 {
		_ = qr.Close()
		t.Fatalf("QueryMemPool held %d bytes while retaining ~260 KiB live-spool ChunkRefs, want >= 200 KiB", heldWhileOpen)
	}
	if err := qr.Close(); err != nil {
		t.Fatalf("Querier.Close: %v", err)
	}
	if eng.mem.GlobalUsed() != 0 {
		t.Fatalf("QueryMemPool leaked after Querier.Close: used=%d", eng.mem.GlobalUsed())
	}

	// 2. Multi-selector InstantQuery under a BytePool that fits one selector's
	// scan + retained ChunkRefs (~580 KiB peak) but cannot hold 3 selectors'
	// retained spool payloads simultaneously (~1,088 KiB peak > 960 KiB cap ->
	// single selector passes, 3-selector query MUST fail with ErrLimitExceeded
	// and leak 0 bytes).
	tightEng := NewEngine(nil)
	defer func() { _ = tightEng.Close() }()
	tightEng.mem = limit.NewBytePool(960 << 10)

	if _, err := tightEng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "histogram_sum(spool_hist_a)",
		Time: time.UnixMilli(base + 31_000),
	}); err != nil {
		t.Fatalf("single-selector live-spool query unexpectedly failed: %v", err)
	}
	if tightEng.mem.GlobalUsed() != 0 {
		t.Fatalf("single-selector query leaked %d bytes", tightEng.mem.GlobalUsed())
	}

	if _, err := tightEng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store,
		Query: "histogram_sum(spool_hist_a) + on(idx) histogram_sum(spool_hist_b) + on(idx) histogram_sum(spool_hist_c)",
		Time:  time.UnixMilli(base + 31_000),
	}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("3-selector live-spool query err = %v, want ErrLimitExceeded", err)
	}
	if tightEng.mem.GlobalUsed() != 0 {
		t.Fatalf("3-selector query leaked BytePool: used=%d", tightEng.mem.GlobalUsed())
	}

	// 3. HistorySeries (rule_mode=before & rule_mode=after) must also charge
	// retained ChunkRefs against QueryMemPool and leak 0 bytes on failure.
	compiled := mustCompileRules(t, rules.RuleSet{
		Rules: []rules.Rule{
			{Kind: rules.KindDropLabel, Enabled: true, Regex: "extra"},
		},
	})
	// All 3 metrics together hold ~780 KiB in spool scan + ~780 KiB in retained
	// pageSlice/allPost ChunkRefs (> 1.1 MiB cap) -> must fail with ErrLimitExceeded!
	for _, mode := range []string{RuleModeBefore, RuleModeAfter} {
		if _, err := tightEng.HistorySeries(context.Background(), HistorySeriesRequest{
			Store:         store,
			CompiledRules: compiled,
			RuleMode:      mode,
		}); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("[%s] HistorySeries over live-spool histograms err = %v, want ErrLimitExceeded", mode, err)
		}
		if tightEng.mem.GlobalUsed() != 0 {
			t.Fatalf("[%s] HistorySeries leaked BytePool: used=%d", mode, tightEng.mem.GlobalUsed())
		}
	}
}
