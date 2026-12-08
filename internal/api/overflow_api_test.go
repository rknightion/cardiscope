// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/workspace"
)

// The wire types below mirror the #19 overflow JSON contract (docs/design.md
// Section 14) independently of the production structs, so these tests read
// what a client reads.

type overflowLimitWire struct {
	Flag     string `json:"flag"`
	Env      string `json:"env"`
	Value    int64  `json:"value"`
	Max      int64  `json:"max"`
	Raisable bool   `json:"raisable"`
}

type overflowMetricWire struct {
	MetricID        uint64 `json:"metric_id"`
	Name            string `json:"name"`
	CapturedSeries  int64  `json:"captured_series"`
	EstimatedSeries *int64 `json:"estimated_series"`
	EstimatePartial bool   `json:"estimate_partial"`
	Reason          string `json:"reason"`
}

type overflowSummaryWire struct {
	MetricsOverflowing int                          `json:"metrics_overflowing"`
	MetricsEstimated   int                          `json:"metrics_estimated"`
	CapOverflowing     bool                         `json:"cap_overflowing"`
	CapOverflowReason  string                       `json:"cap_overflow_reason"`
	MaxSeriesPerMetric int64                        `json:"max_series_per_metric"`
	Top                []overflowMetricWire         `json:"top"`
	Limits             map[string]overflowLimitWire `json:"limits"`
}

type overflowSummaryResp struct {
	Ingest struct {
		CapReached              bool                 `json:"cap_reached"`
		CapReason               string               `json:"cap_reason"`
		CapturedSeries          int64                `json:"captured_series"`
		OverflowEstimatedSeries int64                `json:"overflow_estimated_series"`
		Overflow                *overflowSummaryWire `json:"overflow"`
	} `json:"ingest"`
}

type overflowMetricRowWire struct {
	MetricID                uint64  `json:"metric_id"`
	Name                    string  `json:"name"`
	ActiveSeries            int64   `json:"active_series"`
	OverflowSamples         uint64  `json:"overflow_samples"`
	Overflowing             *bool   `json:"overflowing"`
	OverflowEstimatedSeries *int64  `json:"overflow_estimated_series"`
	OverflowEstimatePartial bool    `json:"overflow_estimate_partial"`
	OverflowReason          *string `json:"overflow_reason"`
}

type overflowMetricsResp struct {
	Total int                     `json:"total"`
	Items []overflowMetricRowWire `json:"items"`
}

const (
	floodMetric = "example_flood_requests_total"
	smallMetric = "example_small_requests_total"
)

// newOverflowTestAPI builds a workspace with the given -max-series and the
// per-metric cap off (-max-series-per-metric-percent=100), so a flood reaches
// the workspace series cap, and the API over it, as cmd/cardiscope wires them.
func newOverflowTestAPI(t *testing.T, now time.Time, maxSeries int) (*workspace.Workspace, http.Handler) {
	t.Helper()
	cfg := config.Defaults()
	cfg.MaxSeriesGlobal = maxSeries
	cfg.MaxSeriesPerMetricPercent = 100
	store := workspace.New(workspace.Options{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	t.Cleanup(store.Close)
	h := workspace.CSRF(NewHandler(Options{
		Workspace: store,
		Now:       func() time.Time { return now },
		MaxSeries: cfg.MaxSeriesGlobal,
	}))
	return store, h
}

// seriesOf returns n distinct one-sample series of metric, numbered from first.
func seriesOf(metric string, first, n int, samples uint32) []pipeline.SeriesRecord {
	out := make([]pipeline.SeriesRecord, 0, n)
	for i := first; i < first+n; i++ {
		out = append(out, pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:9100", i%250)},
				{Name: "series", Value: fmt.Sprintf("s%05d", i)},
			},
			SampleCount: samples,
			HasNonStale: true,
		})
	}
	return out
}

// floodWorkspace fills a -max-series 100 workspace: 10 series of smallMetric,
// then 140 of floodMetric, so 90 flood series are captured and 50 refused by
// the workspace series cap.
func floodWorkspace(t *testing.T, store *workspace.Workspace, now time.Time) {
	t.Helper()
	seedBatch(t, store, pipeline.ProtocolPRW2, now, seriesOf(smallMetric, 0, 10, 1))
	seedBatch(t, store, pipeline.ProtocolPRW2, now, seriesOf(floodMetric, 0, 140, 1))
}

func getJSON(t *testing.T, h http.Handler, path string, dst any) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200 (%s)", path, rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), dst); err != nil {
		t.Fatalf("decode GET %s: %v (%s)", path, err, rec.Body.String())
	}
}

func within(v, want, tol int64) bool { return v >= want-tol && v <= want+tol }

// Red first for #19 PR 2: when the workspace cap is hit, /summary names the
// flooding metric and estimates the series it lost.
func TestSummaryOverflowNamesFloodingMetric(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store, h := newOverflowTestAPI(t, now, 100)
	floodWorkspace(t, store, now)

	var sum overflowSummaryResp
	getJSON(t, h, "/api/v1/summary", &sum)
	ov := sum.Ingest.Overflow
	if ov == nil {
		t.Fatal("ingest.overflow is absent from /api/v1/summary")
	}
	if len(ov.Top) == 0 {
		t.Fatalf("overflow.top is empty, want the flooding metric first: %+v", ov)
	}
	top := ov.Top[0]
	if top.Name != floodMetric {
		t.Fatalf("overflow.top[0].name = %q, want %q", top.Name, floodMetric)
	}
	if top.EstimatedSeries == nil || !within(*top.EstimatedSeries, 50, 3) {
		t.Fatalf("overflow.top[0].estimated_series = %v, want about 50", top.EstimatedSeries)
	}
	if top.CapturedSeries != 90 || top.Reason != "series_limit" || top.EstimatePartial || top.MetricID == 0 {
		t.Errorf("overflow.top[0] = %+v, want 90 captured, reason series_limit, not partial, a metric id", top)
	}
	if len(ov.Top) != 1 {
		t.Errorf("overflow.top has %d entries, want only the flooding metric: %+v", len(ov.Top), ov.Top)
	}
	if !ov.CapOverflowing || ov.CapOverflowReason != "series_limit" {
		t.Errorf("cap_overflowing = %v, cap_overflow_reason = %q; want true, series_limit", ov.CapOverflowing, ov.CapOverflowReason)
	}
	if ov.MetricsOverflowing != 1 || ov.MetricsEstimated != 1 {
		t.Errorf("metrics_overflowing = %d, metrics_estimated = %d; want 1, 1", ov.MetricsOverflowing, ov.MetricsEstimated)
	}
	// The per-metric cap is off, so the effective cap is the workspace cap.
	if ov.MaxSeriesPerMetric != 100 {
		t.Errorf("max_series_per_metric = %d, want 100", ov.MaxSeriesPerMetric)
	}
	if !sum.Ingest.CapReached || sum.Ingest.CapReason != "series_limit" || sum.Ingest.CapturedSeries != 100 {
		t.Errorf("ingest cap fields = %+v", sum.Ingest)
	}
}

func TestSummaryOverflowQuietWorkspace(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store, h := newOverflowTestAPI(t, now, 100)
	seedBatch(t, store, pipeline.ProtocolPRW2, now, seriesOf(smallMetric, 0, 10, 1))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil))
	// top is always an array, never null.
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"top":[]`)) {
		t.Errorf("summary body lacks \"top\":[] for a workspace with no overflow: %s", rec.Body.String())
	}
	var sum overflowSummaryResp
	if err := json.Unmarshal(rec.Body.Bytes(), &sum); err != nil {
		t.Fatalf("decode: %v", err)
	}
	ov := sum.Ingest.Overflow
	if ov == nil {
		t.Fatal("ingest.overflow is absent")
	}
	if ov.CapOverflowing || ov.CapOverflowReason != "" || ov.MetricsOverflowing != 0 || ov.MetricsEstimated != 0 {
		t.Errorf("quiet workspace overflow = %+v, want no overflow", ov)
	}
}

// At -max-series=1000000 (the default and the maximum) with the per-metric
// cap off, series and per-metric caps cannot be raised while -snapshot-max-bytes
// stays at its 2 GiB default (raisable up to 16 GiB).
func TestSummaryOverflowLimitsAtDefaults(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	_, h := newOverflowTestAPI(t, now, 1_000_000)

	var sum overflowSummaryResp
	getJSON(t, h, "/api/v1/summary", &sum)
	if sum.Ingest.Overflow == nil {
		t.Fatal("ingest.overflow is absent")
	}
	want := map[string]overflowLimitWire{
		"metric_series_limit": {Flag: "-max-series-per-metric-percent", Env: "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT", Value: 100, Max: 100, Raisable: false},
		"series_limit":        {Flag: "-max-series", Env: "CARDISCOPE_MAX_SERIES", Value: 1_000_000, Max: 1_000_000, Raisable: false},
		"label_pair_limit":    {Flag: "-max-series", Env: "CARDISCOPE_MAX_SERIES", Value: 1_000_000, Max: 1_000_000, Raisable: false},
		"label_name_limit":    {},
		"string_memory":       {},
		"metric_limit":        {},
		"snapshot_max_bytes":  {Flag: "-snapshot-max-bytes", Env: "CARDISCOPE_SNAPSHOT_MAX_BYTES", Value: 2 << 30, Max: 16 << 30, Raisable: true},
	}
	got := sum.Ingest.Overflow.Limits
	if len(got) != len(want) {
		t.Errorf("limits has %d entries, want %d: %+v", len(got), len(want), got)
	}
	for reason, w := range want {
		g, ok := got[reason]
		if !ok {
			t.Errorf("limits lacks %q", reason)
			continue
		}
		if g != w {
			t.Errorf("limits[%q] = %+v, want %+v", reason, g, w)
		}
	}
	if sum.Ingest.Overflow.MaxSeriesPerMetric != 1_000_000 {
		t.Errorf("max_series_per_metric = %d, want 1000000", sum.Ingest.Overflow.MaxSeriesPerMetric)
	}
}

func TestMetricsOverflowRowFieldsAndFilter(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store, h := newOverflowTestAPI(t, now, 100)
	floodWorkspace(t, store, now)

	var all overflowMetricsResp
	getJSON(t, h, "/api/v1/metrics?limit=200", &all)
	if all.Total != 2 {
		t.Fatalf("total = %d, want 2", all.Total)
	}
	rows := map[string]overflowMetricRowWire{}
	for _, r := range all.Items {
		rows[r.Name] = r
	}
	flood, small := rows[floodMetric], rows[smallMetric]
	if flood.Overflowing == nil || !*flood.Overflowing {
		t.Errorf("%s overflowing = %v, want true", floodMetric, flood.Overflowing)
	}
	if flood.OverflowEstimatedSeries == nil || !within(*flood.OverflowEstimatedSeries, 50, 3) {
		t.Errorf("%s overflow_estimated_series = %v, want about 50", floodMetric, flood.OverflowEstimatedSeries)
	}
	if flood.OverflowReason == nil || *flood.OverflowReason != "series_limit" || flood.OverflowEstimatePartial {
		t.Errorf("%s overflow_reason = %v, partial = %v; want series_limit, false", floodMetric, flood.OverflowReason, flood.OverflowEstimatePartial)
	}
	if small.Overflowing == nil || *small.Overflowing || small.OverflowEstimatedSeries != nil ||
		small.OverflowReason == nil || *small.OverflowReason != "" {
		t.Errorf("%s overflow fields = %+v, want overflowing false, estimate null, reason \"\"", smallMetric, small)
	}

	var only overflowMetricsResp
	getJSON(t, h, "/api/v1/metrics?overflow=only&limit=200", &only)
	if only.Total != 1 || len(only.Items) != 1 || only.Items[0].Name != floodMetric {
		t.Errorf("overflow=only = %+v, want only %s", only, floodMetric)
	}

	var explicitAll overflowMetricsResp
	getJSON(t, h, "/api/v1/metrics?overflow=all&limit=200", &explicitAll)
	if explicitAll.Total != 2 {
		t.Errorf("overflow=all total = %d, want 2", explicitAll.Total)
	}

	// The detail row carries the same fields.
	var detail struct {
		Metric overflowMetricRowWire `json:"metric"`
	}
	getJSON(t, h, fmt.Sprintf("/api/v1/metrics/%d", flood.MetricID), &detail)
	if detail.Metric.Overflowing == nil || !*detail.Metric.Overflowing || detail.Metric.OverflowEstimatedSeries == nil {
		t.Errorf("metric detail overflow fields = %+v, want overflowing with an estimate", detail.Metric)
	}
}

// sort=overflow_desc orders by estimate (null last), then overflow_samples,
// then name.
func TestMetricsSortOverflowDesc(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store, h := newOverflowTestAPI(t, now, 100)
	// Fill the workspace with one metric that never overflows.
	seedBatch(t, store, pipeline.ProtocolPRW2, now, seriesOf("example_aaa_fill", 0, 100, 1))
	// The flood overflows first, so it takes the first sketch slot.
	seedBatch(t, store, pipeline.ProtocolPRW2, now, seriesOf(floodMetric, 0, 30, 1))
	// 66 more metrics overflow by one series each: 63 take the remaining slots,
	// the last three are untracked (estimate null).
	for i := range 66 {
		samples := uint32(1)
		if i == 64 {
			samples = 5 // more overflow samples than its untracked peers
		}
		seedBatch(t, store, pipeline.ProtocolPRW2, now, seriesOf(fmt.Sprintf("example_m%02d", i), 0, 1, samples))
	}

	var resp overflowMetricsResp
	getJSON(t, h, "/api/v1/metrics?sort=overflow_desc&limit=200", &resp)
	if resp.Total != 68 || len(resp.Items) != 68 {
		t.Fatalf("total = %d, items = %d; want 68", resp.Total, len(resp.Items))
	}
	var got []string
	for _, r := range resp.Items {
		got = append(got, r.Name)
	}
	want := []string{floodMetric}
	for i := range 63 {
		want = append(want, fmt.Sprintf("example_m%02d", i))
	}
	// Untracked: m64 has the most overflow samples, then m63 and m65 by name,
	// then the metric that never overflowed.
	want = append(want, "example_m64", "example_m63", "example_m65", "example_aaa_fill")
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("overflow_desc order =\n%v\nwant\n%v", got, want)
	}
	for _, r := range resp.Items[64:67] {
		if r.OverflowEstimatedSeries != nil || r.Overflowing == nil || !*r.Overflowing {
			t.Errorf("%s = %+v, want an overflowing metric with a null estimate", r.Name, r)
		}
	}
}

func TestMetricsOverflowParamsRejectUnknownValues(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	_, h := newTestAPI(t, now)
	for _, q := range []string{"overflow=yes", "overflow=ONLY", "overflow=", "sort=overflow_asc"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/metrics?"+q, nil))
		if q == "overflow=" {
			// An empty value is the default, all.
			if rec.Code != http.StatusOK {
				t.Errorf("GET /metrics?%s status = %d, want 200", q, rec.Code)
			}
			continue
		}
		if rec.Code != http.StatusBadRequest {
			t.Errorf("GET /metrics?%s status = %d, want 400", q, rec.Code)
			continue
		}
		var er ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &er); err != nil || er.Error.Code != "invalid_request" {
			t.Errorf("GET /metrics?%s error = %s, want invalid_request", q, rec.Body.String())
		}
	}
}

// The Markdown summary lists the overflowing metrics with reason and estimate.
func TestEmitSummaryListsOverflowingMetrics(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	store, h := newOverflowTestAPI(t, now, 100)
	floodWorkspace(t, store, now)

	var resp SummaryEmitResponse
	getJSON(t, h, "/api/v1/emit/summary", &resp)
	md := resp.Markdown
	_, section, ok := strings.Cut(md, "## Overflowing Metrics\n")
	if !ok {
		t.Fatalf("summary has no Overflowing Metrics section:\n%s", md)
	}
	if next := strings.Index(section, "\n## "); next >= 0 {
		section = section[:next]
	}
	var floodLine string
	for line := range strings.SplitSeq(section, "\n") {
		if strings.Contains(line, "`"+floodMetric+"`") {
			floodLine = line
		}
	}
	if floodLine == "" {
		t.Fatalf("Overflowing Metrics section does not list %s:\n%s", floodMetric, section)
	}
	if !strings.Contains(floodLine, "`series_limit`") || !strings.Contains(floodLine, "about ") || !strings.Contains(floodLine, "| 90 |") {
		t.Errorf("flood line = %q, want reason series_limit, an estimate and 90 captured", floodLine)
	}
	if strings.Contains(section, smallMetric) {
		t.Errorf("Overflowing Metrics section lists %s, which never overflowed:\n%s", smallMetric, section)
	}
}

// POST /history/series reports how many metrics are overflowing, so the
// Series table can warn when per-metric overflow leaves history incomplete.
func TestHistorySeriesReportsMetricsOverflowing(t *testing.T) {
	f := newPromTestFixture(t, func(cfg *config.Config) {
		cfg.MaxSeriesGlobal = 100
		cfg.MaxSeriesPerMetricPercent = 100 // per-metric cap off, so the flood fills the workspace
	})
	ts := f.now.UnixMilli()
	entries := make([]testFloatEntry, 0, 140)
	for i := range 140 {
		entries = append(entries, testFloatEntry{
			metric: floodMetric,
			extra:  map[string]string{"series": fmt.Sprintf("s%05d", i)},
			tsMs:   ts,
			val:    1,
		})
	}
	f.recordFloats(f.store, entries)

	body := strings.NewReader(`{"metric":"` + floodMetric + `","limit":10}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/history/series", body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Cardiscope-CSRF", "1")
	rec := httptest.NewRecorder()
	f.csrfWrap.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /history/series status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var resp struct {
		Total              int  `json:"total"`
		CapReached         bool `json:"cap_reached"`
		MetricsOverflowing *int `json:"metrics_overflowing"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.MetricsOverflowing == nil || *resp.MetricsOverflowing != 1 {
		t.Errorf("metrics_overflowing = %v, want 1", resp.MetricsOverflowing)
	}
	if !resp.CapReached || resp.Total != 100 {
		t.Errorf("cap_reached = %v, total = %d; want true, 100", resp.CapReached, resp.Total)
	}
}

// The limits table follows the settings the workspace was started with:
// raisable while a flag is below its maximum, never for fixed limits.
func TestSummaryOverflowLimitsFollowSettings(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name              string
		maxSeries, pct    int
		wantMetric        overflowLimitWire
		wantSeriesValue   int64
		wantSeriesRaisble bool
	}{
		{"per-metric cap at 50 of 100 series", 100, 50,
			overflowLimitWire{Flag: "-max-series-per-metric-percent", Env: "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT", Value: 50, Max: 100, Raisable: true},
			100, true},
		{"unset per-metric cap defaults to 50", 100, 0,
			overflowLimitWire{Flag: "-max-series-per-metric-percent", Env: "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT", Value: 50, Max: 100, Raisable: true},
			100, true},
		{"per-metric cap off at 100", 100, 100,
			overflowLimitWire{Flag: "-max-series-per-metric-percent", Env: "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT", Value: 100, Max: 100, Raisable: false},
			100, true},
		{"maximum series", 1_000_000, 99,
			overflowLimitWire{Flag: "-max-series-per-metric-percent", Env: "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT", Value: 99, Max: 100, Raisable: true},
			1_000_000, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Defaults()
			cfg.MaxSeriesGlobal = tc.maxSeries
			cfg.MaxSeriesPerMetricPercent = tc.pct
			store := workspace.New(workspace.Options{Config: cfg, Now: func() time.Time { return now }})
			t.Cleanup(store.Close)
			h := NewHandler(Options{
				Workspace: store,
				Now:       func() time.Time { return now },
				MaxSeries: tc.maxSeries,
			})
			var sum overflowSummaryResp
			getJSON(t, h, "/api/v1/summary", &sum)
			limits := sum.Ingest.Overflow.Limits
			if got := limits["metric_series_limit"]; got != tc.wantMetric {
				t.Errorf("metric_series_limit = %+v, want %+v", got, tc.wantMetric)
			}
			for _, reason := range []string{"series_limit", "label_pair_limit"} {
				want := overflowLimitWire{Flag: "-max-series", Env: "CARDISCOPE_MAX_SERIES", Value: tc.wantSeriesValue, Max: 1_000_000, Raisable: tc.wantSeriesRaisble}
				if got := limits[reason]; got != want {
					t.Errorf("%s = %+v, want %+v", reason, got, want)
				}
			}
			for _, reason := range []string{"label_name_limit", "string_memory", "metric_limit"} {
				if got := limits[reason]; got != (overflowLimitWire{}) {
					t.Errorf("%s = %+v, want a fixed limit (no flag, not raisable)", reason, got)
				}
			}
		})
	}
}

func TestSummaryOverflowLimitsSnapshotMaxBytes(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name         string
		maxBytes     int64
		wantValue    int64
		wantRaisable bool
	}{
		{"default when zero", 0, config.DefaultSnapshotMaxBytes, true},
		{"minimum 1 MiB", config.MinSnapshotMaxBytes, config.MinSnapshotMaxBytes, true},
		{"custom 4 GiB", 4 << 30, 4 << 30, true},
		{"ceiling 16 GiB not raisable", config.MaxSnapshotMaxBytes, config.MaxSnapshotMaxBytes, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Defaults()
			if tc.maxBytes > 0 {
				cfg.SnapshotMaxBytes = tc.maxBytes
			}
			store := workspace.New(workspace.Options{Config: cfg, Now: func() time.Time { return now }})
			t.Cleanup(store.Close)
			h := NewHandler(Options{
				Workspace:        store,
				Now:              func() time.Time { return now },
				SnapshotMaxBytes: tc.maxBytes,
			})
			var sum overflowSummaryResp
			getJSON(t, h, "/api/v1/summary", &sum)
			got := sum.Ingest.Overflow.Limits["snapshot_max_bytes"]
			want := overflowLimitWire{
				Flag:     "-snapshot-max-bytes",
				Env:      "CARDISCOPE_SNAPSHOT_MAX_BYTES",
				Value:    tc.wantValue,
				Max:      config.MaxSnapshotMaxBytes,
				Raisable: tc.wantRaisable,
			}
			if got != want {
				t.Errorf("limits[snapshot_max_bytes] = %+v, want %+v", got, want)
			}
		})
	}
}
