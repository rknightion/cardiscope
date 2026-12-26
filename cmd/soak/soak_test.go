// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/histogram"

	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/prw2"
	"github.com/rknightion/cardiscope/internal/rules"
)

func TestEdgeLoaderPRW2RoundTripThroughIngestDecoder(t *testing.T) {
	t.Parallel()

	plan := buildShapePlan("110", 200)
	stats := &loaderStats{}
	loader := newEdgeLoader(nil, plan, 15*time.Second, stats)

	// Test multiple ticks including:
	// - tick 0: schema 3 exponential + -53 custom + exemplars + OOO + anchors
	// - tick 4: StaleNaN churn retirement + replacement generation
	// - tick 6: schema flip (3 -> 2) and shifted bucket offset
	var sawSchema3, sawSchema2, sawCustom53, sawStaleNaN, sawExemplar, sawOOO, sawSampleStartTS, sawHistStartTS bool
	baseNowMs := time.Now().UnixMilli()

	for _, tick := range []int{0, 4, 6} {
		nowMs := baseNowMs + int64(tick)*15_000
		series := loader.buildTickSeries(tick, nowMs)
		if len(series) == 0 {
			t.Fatalf("tick %d: built 0 series", tick)
		}

		// Encode in batches matching production loaderBatchSize and decode via real cardiscope ingest.
		for start := 0; start < len(series); start += loaderBatchSize {
			end := min(len(series), start+loaderBatchSize)
			compressed := prw2.EncodeSnappy(series[start:end])
			raw, err := snappy.Decode(nil, compressed)
			if err != nil {
				t.Fatalf("tick %d: snappy decode failed: %v", tick, err)
			}
			res, err := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeNone, ingest.DecodeOptions{
				RetainSamples: true,
			})
			if err != nil {
				t.Fatalf("tick %d: DecodePRW2 failed: %v", tick, err)
			}
			if res.InvalidSeries != 0 {
				t.Fatalf("tick %d: InvalidSeries = %d (first reason: %s)", tick, res.InvalidSeries, res.FirstInvalidReason)
			}

			for i := range res.Batch.Histograms {
				hs := res.Batch.Histograms[i]
				if hs.StartTimestampMs != loader.startMs {
					t.Fatalf("tick %d: histogram StartTimestampMs = %d, want %d", tick, hs.StartTimestampMs, loader.startMs)
				}
				sawHistStartTS = true
				h := hs.Int
				if h == nil {
					continue
				}
				switch h.Schema {
				case 3:
					sawSchema3 = true
					if len(h.PositiveBuckets) != 20 {
						t.Fatalf("tick %d: schema 3 buckets = %d, want 20", tick, len(h.PositiveBuckets))
					}
				case 2:
					sawSchema2 = true
					if len(h.PositiveBuckets) != 20 {
						t.Fatalf("tick %d: schema 2 buckets = %d, want 20", tick, len(h.PositiveBuckets))
					}
				case histogram.CustomBucketsSchema:
					sawCustom53 = true
					if !slices.Equal(h.CustomValues, customHistogramBounds) {
						t.Fatalf("tick %d: -53 custom values = %v, want %v", tick, h.CustomValues, customHistogramBounds)
					}
				}
			}
			for _, rec := range res.Batch.Series {
				if rec.Metadata == nil {
					continue
				}
				if rec.Metadata.FamilyName != "soak_requests_total" && rec.Metadata.FamilyName != "soak_errors_total" {
					continue
				}
				for _, smp := range res.Batch.FloatSamples[rec.SamplesOff : rec.SamplesOff+rec.SamplesLen] {
					if smp.StartTimestampMs != loader.startMs {
						t.Fatalf("tick %d: %s sample StartTimestampMs = %d, want %d",
							tick, rec.Metadata.FamilyName, smp.StartTimestampMs, loader.startMs)
					}
					sawSampleStartTS = true
				}
			}
			for i := range res.Batch.FloatSamples {
				smp := res.Batch.FloatSamples[i]
				if math.Float64bits(smp.Value) == ingest.StaleNaNBits {
					sawStaleNaN = true
				}
				if nowMs-smp.TimestampMs >= 5*60*1000 && nowMs-smp.TimestampMs <= 26*60*1000 {
					sawOOO = true
				}
			}
			if len(res.Batch.Exemplars) > 0 {
				sawExemplar = true
			}
		}
	}

	if !sawSchema3 || !sawSchema2 || !sawCustom53 || !sawStaleNaN || !sawExemplar || !sawOOO || !sawSampleStartTS || !sawHistStartTS {
		t.Fatalf("missing edge shape coverage: schema3=%v schema2=%v custom53=%v staleNaN=%v exemplar=%v ooo=%v sampleStartTS=%v histStartTS=%v",
			sawSchema3, sawSchema2, sawCustom53, sawStaleNaN, sawExemplar, sawOOO, sawSampleStartTS, sawHistStartTS)
	}
}

// TestMainSoakShapesSumTo1M proves the main soak drives the 1,000,000-series
// default (#117) as four senders of 440k/280k/220k/60k, and that the 10%
// smoke scale drives 100,000.
func TestMainSoakShapesSumTo1M(t *testing.T) {
	t.Parallel()

	shapes, total := mainSoakShapes(1.0)
	if total != 1_000_000 || len(shapes) != 4 {
		t.Fatalf("full scale: %d shapes totalling %d, want 4 totalling 1000000", len(shapes), total)
	}
	for i, want := range []int{440_000, 280_000, 220_000, 60_000} {
		if shapes[i].target != want {
			t.Errorf("shape %d target = %d, want %d", i, shapes[i].target, want)
		}
	}
	if got := mainSoakMaxSeries(total); got != 1_000_000 {
		t.Errorf("max series at full scale = %d, want 1000000", got)
	}
	if _, smoke := mainSoakShapes(0.10); smoke != 100_000 {
		t.Errorf("smoke scale total = %d, want 100000", smoke)
	}
}

// TestHasTmpfsWarnNeedsOneTmpfsWARNLine proves the fault #2 check needs one
// WARN line about tmpfs: a WARN about something else (the GOMEMLIMIT sizing
// warning a 512 MiB container logs at the 1M default) beside a non-WARN line
// that mentions tmpfs must not pass it.
func TestHasTmpfsWarnNeedsOneTmpfsWARNLine(t *testing.T) {
	t.Parallel()

	unrelated := `{"level":"WARN","msg":"GOMEMLIMIT is below the memory the -max-series cap is sized for"}
{"level":"INFO","msg":"history scratch on tmpfs-backed filesystem","cap_bytes":52428800}
`
	if hasTmpfsWarn(unrelated) {
		t.Error("a non-tmpfs WARN beside an INFO tmpfs line passed the tmpfs WARN check")
	}
	if !hasTmpfsWarn(`{"level":"INFO","msg":"listening"}
{"level":"WARN","msg":"history scratch directory is on tmpfs; clamping the disk cap"}
`) {
		t.Error("a tmpfs WARN line failed the tmpfs WARN check")
	}
}

func TestSizeSynthkitBlueprintCalibration(t *testing.T) {
	t.Parallel()

	// The 1M soak's four shapes (440k/280k/220k/60k, ~80% from synthkit) and
	// the 10% smoke scale.
	targets := []int{352_000, 224_000, 176_000, 48_000, 35_200, 22_400, 17_600, 4_800}
	for _, target := range targets {
		sz := sizeSynthkitBlueprint(target)
		diff := sz.EstimatedCount - target
		if diff < 0 {
			diff = -diff
		}
		if diff > 100 {
			t.Errorf("target=%d: got estimated=%d (nodes=%d replicas=%d), drift=%d > 100",
				target, sz.EstimatedCount, sz.Nodes, sz.Replicas, diff)
		}
	}

	// Minimum clamp for tiny smoke targets.
	tiny := sizeSynthkitBlueprint(500)
	if tiny.Nodes < 2 || tiny.Replicas < 2 {
		t.Fatalf("tiny target produced invalid cluster size: %+v", tiny)
	}
}

func TestParseMetricsAndQuantile(t *testing.T) {
	t.Parallel()

	sample := `# HELP go_memstats_heap_inuse_bytes Number of heap bytes that are in use.
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 1572864000
# HELP go_gc_heap_live_bytes Heap memory occupied by live objects that were marked by the previous GC.
# TYPE go_gc_heap_live_bytes gauge
go_gc_heap_live_bytes 209715200
cardiscope_active_series 249500
cardiscope_history_disk_used_bytes 419430400
cardiscope_history_disk_cap_bytes 536870912
cardiscope_ingest_requests_total{protocol="prw2",status="204"} 1234
cardiscope_ingest_requests_total{protocol="prw2",status="503"} 2
cardiscope_history_segments_sealed_total{reason="coalesce"} 12
cardiscope_history_evictions_total{reason="disk_cap"} 18
cardiscope_history_query_duration_seconds_bucket{le="0.05"} 10
cardiscope_history_query_duration_seconds_bucket{le="0.1"} 50
cardiscope_history_query_duration_seconds_bucket{le="0.25"} 95
cardiscope_history_query_duration_seconds_bucket{le="0.5"} 99
cardiscope_history_query_duration_seconds_bucket{le="+Inf"} 100
cardiscope_history_query_duration_seconds_sum 12.5
cardiscope_history_query_duration_seconds_count 100
`
	snap, err := parseMetricsText(sample)
	if err != nil {
		t.Fatalf("parseMetricsText: %v", err)
	}
	if snap.HeapInuseBytes != 1572864000 || snap.HeapLiveBytes != 209715200 || snap.ActiveSeries != 249500 {
		t.Fatalf("unexpected gauges: %+v", snap)
	}
	if snap.Ingest2xxTotal != 1234 || snap.Ingest5xxTotal != 2 {
		t.Fatalf("unexpected ingest totals: 2xx=%d 5xx=%d", snap.Ingest2xxTotal, snap.Ingest5xxTotal)
	}
	if snap.SegmentsSealed["coalesce"] != 12 || snap.Evictions["disk_cap"] != 18 {
		t.Fatalf("unexpected history counters: sealed=%v evict=%v", snap.SegmentsSealed, snap.Evictions)
	}
	p95, ok := snap.QueryDuration.quantile(0.95)
	if !ok || math.Abs(p95-0.25) > 1e-6 {
		t.Fatalf("query p95 = (%v, %v), want (0.25, true)", p95, ok)
	}
}

// mainSoakWarmupMeasurements has valid warm-up gauges and enough evidence to
// satisfy every non-coverage criterion, including query latency.
func mainSoakWarmupMeasurements() soakMeasurements {
	m := soakMeasurements{
		BinaryChecked:            true,
		BinaryBytes:              18 * mib,
		MaxHeapLiveBytes:         1100 * mib,
		Ingest2xxTotal:           500,
		Proxy2xxTotal:            400,
		Loader2xxTotal:           200,
		PredictCountClient:       20,
		PredictP95Client:         400 * time.Millisecond,
		PredictCountMetrics:      20,
		PredictP95Metrics:        450 * time.Millisecond,
		QueryCountMetrics:        100,
		QueryP95Metrics:          180 * time.Millisecond,
		QueryStatusCounts:        map[int]uint64{200: 100},
		MaxOpenFDs:               64,
		FDSource:                 "procfs",
		RequireEvictions:         true,
		Workspace:                &workspaceTracker{MaxCapturedSeries: 1_000_000},
		FinalHistoryDrops:        map[string]uint64{"seal_backpressure": 0, "disk_degraded": 0},
		RequireActiveSeriesFloor: 950_000,
		WarmupPolls:              phasePolls{Scheduled: 1},
		QueryPolls:               phasePolls{Scheduled: 10},
	}
	m.observePoll(&m.WarmupPolls,
		memSample{AnonKernelBytes: 1700 * mib, HasAnonKernel: true, KernelSource: "kernel", CurrentBytes: 2100 * mib, Source: "cgroupv2"},
		metricsSnapshot{ActiveSeries: 1_000_000, HasActiveSeries: true})
	seconds := int64(3600)
	m.Workspace.observe(summaryResp{History: summaryHistory{
		DiskCapEvictionsTotal: 5, TruncatedByDiskCap: true, EffectiveRetentionSeconds: &seconds,
	}})
	return m
}

func TestMainSoakQueryCoverage(t *testing.T) {
	t.Parallel()

	t.Run("warm-up only", func(t *testing.T) {
		m := mainSoakWarmupMeasurements()
		if _, ok := evaluateMainSoak(m); ok {
			t.Fatal("main soak passed with warm-up gauges but no query-phase samples")
		}
	})

	cases := []struct {
		name       string
		attempts   int
		memoryMiss int
		seriesMiss int
		lowWater   int
		pass       bool
		wantReport string
	}{
		{"misses in different slots", 10, 2, 4, 0, false, "memory_ok=9 memory_missed=1 active_ok=9 active_missed=1 paired_ok=8 coverage=80.0% active_low_water=0"},
		{"misses in the same slot", 10, 2, 2, 975_000, true, "memory_ok=9 memory_missed=1 active_ok=9 active_missed=1 paired_ok=9 coverage=90.0% active_low_water=975000"},
		{"two slots skipped", 8, -1, -1, 975_000, false, "memory_ok=8 memory_missed=2 active_ok=8 active_missed=2 paired_ok=8 coverage=80.0% active_low_water=975000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := mainSoakWarmupMeasurements()
			for i := range tc.attempts {
				ms := memSample{HasAnonKernel: true, AnonKernelBytes: 1600 * mib}
				if i == tc.memoryMiss {
					ms = memSample{Source: "docker-stats", CurrentBytes: 2000 * mib}
				}
				raw := "cardiscope_active_series 1000000\n"
				switch i {
				case tc.seriesMiss:
					raw = "go_gc_heap_live_bytes 1048576000\n" // Valid scrape, missing gauge.
				case 1:
					raw = fmt.Sprintf("cardiscope_active_series %d\n", tc.lowWater)
				}
				snap, err := parseMetricsText(raw)
				if err != nil {
					t.Fatalf("parse query poll: %v", err)
				}
				m.observePoll(&m.QueryPolls, ms, snap)
			}
			checks, pass := evaluateMainSoak(m)
			if pass != tc.pass {
				t.Errorf("main soak pass = %v, want %v", pass, tc.pass)
			}
			for _, c := range checks {
				if strings.HasPrefix(c.Name, "Query-phase") {
					if c.Passed != tc.pass || !strings.Contains(c.Detail, tc.wantReport) {
						t.Errorf("query coverage criterion = %+v, want pass=%v and %s", c, tc.pass, tc.wantReport)
					}
					return
				}
			}
			t.Fatal("missing query-phase coverage criterion")
		})
	}
}

func passingMainSoakMeasurements() soakMeasurements {
	m := mainSoakWarmupMeasurements()
	for range 10 {
		m.observePoll(&m.QueryPolls, memSample{HasAnonKernel: true, AnonKernelBytes: 1600 * mib},
			metricsSnapshot{HasActiveSeries: true, ActiveSeries: 1_000_000})
	}
	return m
}

func TestMainSoakHistorySafeguards(t *testing.T) {
	t.Parallel()

	t.Run("retention recovers after falling below the floor", func(t *testing.T) {
		m := passingMainSoakMeasurements()
		for _, seconds := range []int{1799, 1800} {
			var sum summaryResp
			raw := fmt.Sprintf(`{"history":{"disk_cap_evictions_total":5,"truncated_by_disk_cap":true,"effective_retention_seconds":%d}}`, seconds)
			if err := json.Unmarshal([]byte(raw), &sum); err != nil {
				t.Fatal(err)
			}
			m.Workspace.observe(sum)
		}
		if _, ok := evaluateMainSoak(m); ok {
			t.Fatal("main soak passed after post-eviction retention fell below 1800s")
		}
	})

	check := func(t *testing.T, m soakMeasurements, name, detail string, wantPass bool) {
		t.Helper()
		checks, pass := evaluateMainSoak(m)
		if pass != wantPass {
			t.Errorf("main soak pass = %v, want %v: %+v", pass, wantPass, checks)
		}
		for _, c := range checks {
			if strings.HasPrefix(c.Name, name) {
				if c.Passed != wantPass || c.Detail != detail {
					t.Errorf("criterion = %+v, want pass=%v with %q", c, wantPass, detail)
				}
				return
			}
		}
		t.Fatalf("missing %s criterion", name)
	}

	const seal = `cardiscope_history_samples_dropped_total{reason="seal_backpressure"} `
	const disk = `cardiscope_history_samples_dropped_total{reason="disk_degraded"} `
	for _, tc := range []struct {
		name, metrics, detail string
		pass                  bool
	}{
		{"measured zero counters", seal + "0\n" + disk + "0\n" + `cardiscope_history_samples_dropped_total{reason="out_of_window"} 2`, "seal_backpressure=0 disk_degraded=0", true},
		{"seal backpressure drops", seal + "1\n" + disk + "0\n", "seal_backpressure=1 disk_degraded=0", false},
		{"disk degradation drops", seal + "0\n" + disk + "1\n", "seal_backpressure=0 disk_degraded=1", false},
		{"missing drop counter", seal + "0\n", "seal_backpressure=0 disk_degraded=unmeasured", false},
		{"invalid drop counter", seal + "0\n" + disk + "-1\n", "seal_backpressure=0 disk_degraded=unmeasured", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := passingMainSoakMeasurements()
			snap, err := parseMetricsText(tc.metrics)
			if err != nil {
				t.Fatal(err)
			}
			m.FinalHistoryDrops = snap.SamplesDropped
			check(t, m, "Zero history drops", tc.detail, tc.pass)
		})
	}

	for _, tc := range []struct {
		name, summary, detail string
		pass                  bool
	}{
		{"retention at the floor", `,"effective_retention_seconds":1800`, "min_seconds=1800 missing=0", true},
		{"measured zero retention", `,"effective_retention_seconds":0`, "min_seconds=0 missing=0", false},
		{"missing retention", "", "min_seconds=unmeasured missing=1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := passingMainSoakMeasurements()
			m.RequireEvictions = false
			m.Workspace = &workspaceTracker{}
			// Zero during warm-up is valid evidence, but precedes any eviction.
			zero := int64(0)
			m.observeSummary(summaryResp{History: summaryHistory{EffectiveRetentionSeconds: &zero}}, nil)
			var sum summaryResp
			raw := `{"history":{"disk_cap_evictions_total":1,"truncated_by_disk_cap":true` + tc.summary + `}}`
			if err := json.Unmarshal([]byte(raw), &sum); err != nil {
				t.Fatal(err)
			}
			m.observeSummary(sum, nil)
			check(t, m, "Post-eviction effective retention", tc.detail, tc.pass)
		})
	}

	t.Run("summary unavailable after evictions", func(t *testing.T) {
		m := passingMainSoakMeasurements()
		m.observeSummary(summaryResp{}, errors.New("unavailable"))
		check(t, m, "Post-eviction effective retention", "min_seconds=3600 missing=1", false)
	})
}

func TestEvaluateMainSoakRejectsEveryFailureMode(t *testing.T) {
	t.Parallel()

	good := passingMainSoakMeasurements
	if _, ok := evaluateMainSoak(good()); !ok {
		t.Fatal("baseline good measurement must pass")
	}

	cases := []struct {
		name   string
		mutate func(*soakMeasurements)
	}{
		{"binary over 25 MiB", func(m *soakMeasurements) { m.BinaryBytes = 25*mib + 1 }},
		{"oom killed", func(m *soakMeasurements) { m.OOMKilled = true }},
		{"anon+kernel over 2 GiB", func(m *soakMeasurements) { m.Mem.MaxAnonKernelBytes = 2048*mib + 1 }},
		{"anon+kernel not measured", func(m *soakMeasurements) { m.Mem.MaxAnonKernelBytes = 0 }},
		{"live heap at 1280 MiB", func(m *soakMeasurements) { m.MaxHeapLiveBytes = 1280 * mib }},
		{"live heap not measured", func(m *soakMeasurements) { m.MaxHeapLiveBytes = 0 }},
		{"server 5xx", func(m *soakMeasurements) { m.Ingest5xxTotal = 1 }},
		{"proxy 4xx rejection", func(m *soakMeasurements) { m.Proxy4xxTotal = 1 }},
		{"proxy 5xx", func(m *soakMeasurements) { m.Proxy5xxTotal = 1 }},
		{"proxy transport error", func(m *soakMeasurements) { m.ProxyErrorsTotal = 1 }},
		{"edge loader 0 accepted writes", func(m *soakMeasurements) { m.Loader2xxTotal = 0 }},
		{"edge loader 4xx rejection", func(m *soakMeasurements) { m.Loader4xxTotal = 1 }},
		{"edge loader transport error", func(m *soakMeasurements) { m.LoaderErrsTotal = 1 }},
		{"predict p95 >= 500ms", func(m *soakMeasurements) { m.PredictP95Client = 500 * time.Millisecond }},
		{"predict metrics p95 >= 500ms", func(m *soakMeasurements) { m.PredictP95Metrics = 500 * time.Millisecond }},
		{"query p95 >= 500ms", func(m *soakMeasurements) { m.QueryP95Metrics = 500 * time.Millisecond }},
		{"query client error (422)", func(m *soakMeasurements) { m.QueryClientErrors = 1 }},
		{"open FDs > 256", func(m *soakMeasurements) { m.MaxOpenFDs = 257 }},
		{"workspace not truncated", func(m *soakMeasurements) { m.Workspace.FinalTruncated = false }},
		{"workspace without evictions", func(m *soakMeasurements) { m.Workspace.MaxEvictions = 0 }},
		{"non-monotonic watermark", func(m *soakMeasurements) { m.Workspace.RetentionStartNonMonotonic = true }},
		{"leaked canary in stderr", func(m *soakMeasurements) { m.LeakedInStderr = []string{leakCanaryLabelValue} }},
		{"leaked canary in metrics", func(m *soakMeasurements) { m.LeakedInMetrics = []string{leakCanaryLabelValue} }},
		{"active series below 95% floor", func(m *soakMeasurements) { m.MaxGlobalSeries = 949_999 }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := good()
			tc.mutate(&m)
			if _, ok := evaluateMainSoak(m); ok {
				t.Fatalf("evaluateMainSoak passed despite fault %q", tc.name)
			}
		})
	}
}

func TestSynthkitProxyForwardsPromAndDiscardsLokiOTLP(t *testing.T) {
	t.Parallel()

	var gotPath, gotUser, gotPass, gotCT string
	var gotBody []byte
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotUser, gotPass, _ = r.BasicAuth()
		gotCT = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		w.Header().Set("X-Prometheus-Remote-Write-Samples-Written", "1")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer backend.Close()

	proxy, err := startSynthkitProxy(backend.URL, t.TempDir())
	if err != nil {
		t.Fatalf("startSynthkitProxy: %v", err)
	}
	defer proxy.close()

	caPEM, err := os.ReadFile(proxy.certPath)
	if err != nil {
		t.Fatalf("read proxy CA: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("failed to parse proxy CA PEM")
	}
	hc := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool},
		},
	}

	// 1. /api/prom/push forwards to /api/v1/write with Basic Auth intact.
	req, err := http.NewRequest(http.MethodPost, proxy.baseURL+"/api/prom/push", bytes.NewReader([]byte("snappy-payload")))
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("110", "secret-ingest-tok")
	req.Header.Set("Content-Type", prw2.ContentType)
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("POST /api/prom/push: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", resp.StatusCode)
	}
	if gotPath != "/api/v1/write" || gotUser != "110" || gotPass != "secret-ingest-tok" || gotCT != prw2.ContentType || string(gotBody) != "snappy-payload" {
		t.Fatalf("forwarded request mismatch: path=%q user=%q pass=%q ct=%q body=%q", gotPath, gotUser, gotPass, gotCT, string(gotBody))
	}
	if proxy.prom2xx.Load() != 1 || proxy.prom5xx.Load() != 0 {
		t.Fatalf("unexpected proxy counters: 2xx=%d 5xx=%d", proxy.prom2xx.Load(), proxy.prom5xx.Load())
	}

	// 2. /loki/api/v1/push and /otlp/v1/traces are cleanly discarded.
	for _, path := range []string{"/loki/api/v1/push", "/otlp/v1/traces"} {
		r, _ := http.NewRequest(http.MethodPost, proxy.baseURL+path, strings.NewReader("{}"))
		res, err := hc.Do(r)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		_ = res.Body.Close()
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			t.Fatalf("POST %s status = %d, want 2xx", path, res.StatusCode)
		}
	}
}

func TestDefaultSoakRuleSetValidatesAgainstCardiscopeIR(t *testing.T) {
	t.Parallel()

	raw, err := json.Marshal(defaultSoakRuleSet())
	if err != nil {
		t.Fatalf("marshal defaultSoakRuleSet: %v", err)
	}
	rs, err := rules.DecodeRuleSetJSON(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("DecodeRuleSetJSON: %v", err)
	}
	if errs := rules.Validate(rs); len(errs) > 0 {
		t.Fatalf("rules.Validate(defaultSoakRuleSet) failed: %+v", errs)
	}
}

func TestBuildFaninSeriesTemplatesDistribution(t *testing.T) {
	t.Parallel()

	series := buildFaninSeriesTemplates(100_000)
	if len(series) != 100_000 {
		t.Fatalf("len = %d, want 100000", len(series))
	}
	perMetric := make(map[string]int)
	var m0ReqSvc0, m0ErrSvc0, groupG0 int
	g0Metrics := make(map[string]struct{})
	for _, s := range series {
		var name, svc, grp string
		for _, lp := range s.Labels {
			switch lp.Name {
			case "__name__":
				name = lp.Value
			case "service":
				svc = lp.Value
			case "soak_fanin_group":
				grp = lp.Value
			}
		}
		perMetric[name]++
		if name == "soak_fanin_m000_requests_total" && svc == "svc-0" {
			m0ReqSvc0++
		}
		if name == "soak_fanin_m000_errors_total" && svc == "svc-0" {
			m0ErrSvc0++
		}
		if grp == "g0" {
			groupG0++
			g0Metrics[name] = struct{}{}
		}
	}
	if len(perMetric) != 500 {
		t.Fatalf("metric count = %d, want 500", len(perMetric))
	}
	for name, n := range perMetric {
		if n > 200 {
			t.Fatalf("metric %q has %d series (> 200; must stay within one 512-series sub-block)", name, n)
		}
	}
	if m0ReqSvc0 != 20 || m0ErrSvc0 != 20 {
		t.Fatalf("m000 svc-0 counts = (%d, %d), want (20, 20)", m0ReqSvc0, m0ErrSvc0)
	}
	if groupG0 != 40 || len(g0Metrics) != 2 {
		t.Fatalf("group g0 = %d series across %d metrics, want 40 across 2", groupG0, len(g0Metrics))
	}
}

func TestSynthkitProxyCapturesDistinctNon2xxSamples(t *testing.T) {
	t.Parallel()

	responses := []struct {
		code int
		body string
	}{
		{http.StatusBadRequest, "invalid series: 1 skipped (empty_label)"},
		{http.StatusBadRequest, "invalid series: 1 skipped (empty_label)"},
		{http.StatusTooManyRequests, "rate limit exceeded"},
		{http.StatusNoContent, ""},
	}
	idx := 0
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		cur := responses[idx%len(responses)]
		idx++
		w.WriteHeader(cur.code)
		if cur.body != "" {
			_, _ = io.WriteString(w, cur.body)
		}
	}))
	defer backend.Close()

	proxy, err := startSynthkitProxy(backend.URL, t.TempDir())
	if err != nil {
		t.Fatalf("startSynthkitProxy: %v", err)
	}
	defer proxy.close()

	caPEM, err := os.ReadFile(proxy.certPath)
	if err != nil {
		t.Fatalf("read proxy CA: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}}}

	for i, want := range responses {
		req, _ := http.NewRequest(http.MethodPost, proxy.baseURL+"/api/prom/push", strings.NewReader("payload"))
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("req %d: %v", i, err)
		}
		gotBody, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != want.code || string(gotBody) != want.body {
			t.Fatalf("req %d: got (%d, %q), want (%d, %q)", i, resp.StatusCode, string(gotBody), want.code, want.body)
		}
	}

	counts, samples := proxy.snapshotStatus()
	if proxy.prom2xx.Load() != 1 || proxy.prom4xx.Load() != 3 || proxy.prom5xx.Load() != 0 {
		t.Fatalf("unexpected totals: 2xx=%d 4xx=%d 5xx=%d", proxy.prom2xx.Load(), proxy.prom4xx.Load(), proxy.prom5xx.Load())
	}
	if counts[400] != 2 || counts[429] != 1 || counts[204] != 1 {
		t.Fatalf("unexpected per-status counts: %v", counts)
	}
	if len(samples) != 2 {
		t.Fatalf("expected 2 distinct non-2xx samples, got %d: %v", len(samples), samples)
	}
}

func TestRenderSynthkitBlueprintSetsChartAndAlloyVersions(t *testing.T) {
	t.Parallel()

	bp := renderSynthkitBlueprint("soak-s110", "soak-cluster-a", sizeSynthkitBlueprint(85_000), 15*time.Second, 0)
	if !strings.Contains(bp, `chart_version: "4.1.4"`) {
		t.Fatalf("blueprint missing chart_version (causes empty version label on grafana_kubernetes_monitoring_build_info):\n%s", bp)
	}
	if !strings.Contains(bp, `alloy_version: "1.16.3"`) {
		t.Fatalf("blueprint missing alloy_version:\n%s", bp)
	}
	if strings.Contains(bp, "series_churn_per_minute") {
		t.Fatalf("blueprint unexpectedly set series_churn_per_minute when churnPodsPerMin=0:\n%s", bp)
	}
}

func TestClassifyShutdownQueryOutcome(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		res           queryRangeResult
		err           error
		allowEmpty200 bool
		want          shutdownQueryOutcome
	}{
		{"ok 200 non-empty", queryRangeResult{StatusCode: 200, StatusField: "success", ResultCount: 10}, nil, false, outcomeOK200},
		{"empty 200 rejected during sigterm", queryRangeResult{StatusCode: 200, StatusField: "success", ResultCount: 0}, nil, false, outcomeUnexpected},
		{"empty 200 allowed after reset", queryRangeResult{StatusCode: 200, StatusField: "success", ResultCount: 0}, nil, true, outcomeOK200},
		{"422 execution limit is unexpected", queryRangeResult{StatusCode: 422, ErrorType: "execution"}, nil, true, outcomeUnexpected},
		{"400 bad data is unexpected", queryRangeResult{StatusCode: 400, ErrorType: "bad_data"}, nil, true, outcomeUnexpected},
		{"500 internal error is unexpected", queryRangeResult{StatusCode: 500, ErrorType: "execution"}, nil, true, outcomeUnexpected},
		{"504 timeout is unexpected", queryRangeResult{StatusCode: 504, ErrorType: "timeout"}, nil, true, outcomeUnexpected},
		{"503 canceled", queryRangeResult{StatusCode: 503, ErrorType: "canceled"}, nil, false, outcomeCancelled}, //nolint:misspell // Prometheus HTTP API v1 wire contract
		{"503 unavailable", queryRangeResult{StatusCode: 503, ErrorType: "unavailable"}, nil, false, outcomeCancelled},
		{"transport EOF", queryRangeResult{}, errors.New("EOF"), false, outcomeCancelled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := classifyShutdownQueryOutcome(tc.res, tc.err, tc.allowEmpty200); got != tc.want {
				t.Fatalf("classifyShutdownQueryOutcome(%+v, %v, %v) = %v, want %v", tc.res, tc.err, tc.allowEmpty200, got, tc.want)
			}
		})
	}
}

func TestTrackedQueryBatchObservesInFlightBeforeTrigger(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-release
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"status":"error","errorType":"canceled","error":"query cancelled"}`) //nolint:misspell // Prometheus HTTP API v1 wire contract
	}))
	defer srv.Close()

	client := newAPIClient(srv.URL, "")
	now := time.Now()
	batch := startTrackedQueries(context.Background(), client, "up", now.Add(-5*time.Minute), now, "10s", 4, false)
	inFlight := batch.waitInFlight(2, 2*time.Second)
	if inFlight < 2 {
		close(release)
		t.Fatalf("expected >= 2 in-flight requests before trigger, got %d", inFlight)
	}
	triggerAt := time.Now()
	close(release)
	sum := batch.waitDone(triggerAt)
	if sum.total != 4 || sum.cancelled != 4 || sum.unexpected != 0 {
		t.Fatalf("unexpected batch summary: %+v", sum)
	}
}

func TestEdgeLoaderIgnoresContextCanceledShutdownErrors(t *testing.T) {
	t.Parallel()

	// 1. Mid-flight context cancellation during shutdown must not count as a writeError.
	started := make(chan struct{})
	release := make(chan struct{})
	blockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
		case <-release:
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer func() {
		close(release)
		blockSrv.CloseClientConnections()
		blockSrv.Close()
	}()

	plan := buildShapePlan("110", 200)
	stats := &loaderStats{}
	loader := newEdgeLoader(newAPIClient(blockSrv.URL, ""), plan, 15*time.Second, stats)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		loader.sendBatched(ctx, []prw2.Series{{
			Type:    prw2.MetricTypeCounter,
			Labels:  []prw2.LabelPair{{Name: "__name__", Value: "soak_cancel_test_total"}},
			Samples: []prw2.FloatSample{{Value: 1, TimestampMs: time.Now().UnixMilli()}},
		}})
	}()
	<-started
	cancel()
	<-done
	if got := stats.writeErrors.Load(); got != 0 {
		t.Fatalf("context cancellation incremented writeErrors to %d, want 0", got)
	}

	// 2. Real transport error while context is live must increment writeErrors.
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	errStats := &loaderStats{}
	errLoader := newEdgeLoader(newAPIClient(closedURL, ""), plan, 15*time.Second, errStats)
	errLoader.sendBatched(context.Background(), []prw2.Series{{
		Type:    prw2.MetricTypeCounter,
		Labels:  []prw2.LabelPair{{Name: "__name__", Value: "soak_err_test_total"}},
		Samples: []prw2.FloatSample{{Value: 1, TimestampMs: time.Now().UnixMilli()}},
	}})
	if got := errStats.writeErrors.Load(); got == 0 {
		t.Fatal("real transport error with live context must increment writeErrors")
	}
}

func TestResolveSynthkitReturnsAbsolutePathForRelativeBinary(t *testing.T) {
	binDir := t.TempDir()
	fakeBin := filepath.Join(binDir, "fake-synthkit")
	if err := os.WriteFile(fakeBin, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatalf("write fake binary: %v", err)
	}
	t.Chdir(binDir)

	res, err := resolveSynthkit(context.Background(), "./fake-synthkit", "", "", t.TempDir())
	if err != nil {
		t.Fatalf("resolveSynthkit: %v", err)
	}
	if !filepath.IsAbs(res.binPath) {
		t.Fatalf("resolveSynthkit returned relative path %q, want absolute path", res.binPath)
	}
	// Verify execution succeeds from a different working directory (mirroring cmd.Dir = instDir).
	cmd := exec.Command(res.binPath)
	cmd.Dir = t.TempDir()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("exec %q from different cmd.Dir failed: %v: %s", res.binPath, err, string(out))
	}
}

func TestParseMemoryStat(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		raw     string
		want    int64
		wantSrc string
		wantErr bool
	}{
		{
			name:    "kernel field present is used and components ignored",
			raw:     "anon 1000\nfile 99999\nkernel 300\nkernel_stack 7\nslab 9\nshmem 5\n",
			want:    1300,
			wantSrc: "kernel",
		},
		{
			name:    "kernel absent sums components and excludes file cache",
			raw:     "anon 1000\nfile 99999\nkernel_stack 1\npagetables 2\npercpu 3\nsock 4\nslab 5\nvmalloc 6\nshmem 77\n",
			want:    1021,
			wantSrc: "sum",
		},
		{
			name:    "kernel absent and no components is anon alone",
			raw:     "anon 42\nfile 10\n",
			want:    42,
			wantSrc: "sum",
		},
		{
			name:    "kernel zero is still the kernel field",
			raw:     "anon 10\nkernel 0\nslab 500\n",
			want:    10,
			wantSrc: "kernel",
		},
		{name: "missing anon is an error", raw: "file 1\nkernel 2\n", wantErr: true},
		{name: "empty is an error", raw: "", wantErr: true},
	}
	for _, tc := range cases {
		got, src, err := parseMemoryStat(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Errorf("%s: want error, got %d", tc.name, got)
			}
			continue
		}
		if err != nil || got != tc.want || src != tc.wantSrc {
			t.Errorf("%s: got (%d, %q, %v), want (%d, %q, nil)", tc.name, got, src, err, tc.want, tc.wantSrc)
		}
	}
}

func TestMemTrackerCriterionUsesAnonKernelNotMemoryCurrent(t *testing.T) {
	t.Parallel()

	var tr memTracker
	// memory.current at the limit (page cache) must not fail the run.
	tr.observe(memSample{CurrentBytes: 2048*mib + 300_000, PeakBytes: 2049 * mib, AnonKernelBytes: 1500 * mib, HasAnonKernel: true, KernelSource: "kernel", Source: "cgroupv2"})
	tr.observe(memSample{CurrentBytes: 1600 * mib, AnonKernelBytes: 1560 * mib, HasAnonKernel: true, KernelSource: "kernel", Source: "cgroupv2"})
	c := tr.criterion()
	if !c.Passed {
		t.Fatalf("anon+kernel 1560 MiB with memory.current 2049 MiB must pass: %s", c.Detail)
	}
	if tr.MaxAnonKernelBytes != 1560*mib || tr.MaxCurrentBytes != 2049*mib {
		t.Fatalf("tracker maxima = %d/%d", tr.MaxAnonKernelBytes, tr.MaxCurrentBytes)
	}
	if !strings.Contains(c.Detail, "memory.current_max=2049.00 MiB") {
		t.Fatalf("detail must report memory.current informationally: %s", c.Detail)
	}

	tr.observe(memSample{CurrentBytes: 100 * mib, AnonKernelBytes: 2048*mib + 1, HasAnonKernel: true, KernelSource: "sum", Source: "cgroupv2"})
	if tr.criterion().Passed {
		t.Fatal("anon+kernel over 2 GiB must fail")
	}

	// A sample without memory.stat (docker stats fallback) can never pass.
	var fb memTracker
	fb.observe(memSample{CurrentBytes: 100 * mib, Source: "docker-stats"})
	if fb.criterion().Passed {
		t.Fatal("unmeasured anon+kernel must not pass")
	}
}

func TestIsShutdownCancel(t *testing.T) {
	t.Parallel()

	wrapped := fmt.Errorf("proxy: %w", context.Canceled)
	cases := []struct {
		name     string
		err      error
		draining bool
		want     bool
	}{
		{"canceled during teardown", context.Canceled, true, true},
		{"wrapped canceled during teardown", wrapped, true, true},
		{"canceled before teardown is a real error", context.Canceled, false, false},
		{"deadline during teardown is a real error", context.DeadlineExceeded, true, false},
		{"transport error during teardown is a real error", errors.New("dial tcp: connection refused"), true, false},
	}
	for _, tc := range cases {
		if got := isShutdownCancel(tc.err, tc.draining); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestProxyCountsShutdownCancelSeparately(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	started := make(chan struct{}, 4)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer backend.Close()
	defer close(release)

	proxy, err := startSynthkitProxy(backend.URL, t.TempDir())
	if err != nil {
		t.Fatalf("startSynthkitProxy: %v", err)
	}
	defer proxy.close()

	caPEM, err := os.ReadFile(proxy.certPath)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}}}

	post := func(ctx context.Context) {
		req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, proxy.baseURL+"/api/prom/push", bytes.NewReader([]byte("x")))
		if rerr != nil {
			t.Error(rerr)
			return
		}
		resp, derr := hc.Do(req)
		if derr == nil {
			_ = resp.Body.Close()
		}
	}

	// In-flight write cancelled by the client after teardown began.
	proxy.beginShutdown()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { post(ctx); close(done) }()
	<-started
	cancel()
	<-done

	deadline := time.Now().Add(5 * time.Second)
	for proxy.promShutdownCancels.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := proxy.promShutdownCancels.Load(); got != 1 {
		t.Fatalf("shutdown cancels = %d, want 1", got)
	}
	if got := proxy.promErrors.Load(); got != 0 {
		t.Fatalf("promErrors = %d, want 0 for a shutdown-induced cancellation", got)
	}
}

func TestCleanupScratchDir(t *testing.T) {
	t.Parallel()

	denied := errors.New("permission denied")
	t.Run("plain removal needs no helper", func(t *testing.T) {
		helperCalls := 0
		err := cleanupScratchDir("/x", func(string) error { return nil }, func(string) error { helperCalls++; return nil })
		if err != nil || helperCalls != 0 {
			t.Fatalf("err=%v helperCalls=%d", err, helperCalls)
		}
	})
	t.Run("helper empties container-owned files then removal succeeds", func(t *testing.T) {
		removed := 0
		helperCalls := 0
		err := cleanupScratchDir("/x", func(string) error {
			removed++
			if removed == 1 {
				return denied
			}
			return nil
		}, func(string) error { helperCalls++; return nil })
		if err != nil || helperCalls != 1 || removed != 2 {
			t.Fatalf("err=%v helperCalls=%d removed=%d", err, helperCalls, removed)
		}
	})
	t.Run("helper failure is reported", func(t *testing.T) {
		herr := errors.New("docker unavailable")
		err := cleanupScratchDir("/x", func(string) error { return denied }, func(string) error { return herr })
		if err == nil || !errors.Is(err, denied) || !errors.Is(err, herr) {
			t.Fatalf("err=%v, want both errors reported", err)
		}
	})
	t.Run("removal failing after helper is reported", func(t *testing.T) {
		err := cleanupScratchDir("/x", func(string) error { return denied }, func(string) error { return nil })
		if err == nil || !errors.Is(err, denied) {
			t.Fatalf("err=%v, want leftover removal error reported", err)
		}
	})
}

func TestAPIClientUsesWorkspacePathsAndSharedBearerToken(t *testing.T) {
	t.Parallel()

	const token = "0123456789abcdef0123456789abcdef0123456789abcdef"
	type seen struct{ method, path, auth string }
	var mu sync.Mutex
	var got []seen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, seen{r.Method, r.URL.Path, r.Header.Get("Authorization")})
		mu.Unlock()
		switch r.URL.Path {
		case "/api/v1/write":
			w.WriteHeader(http.StatusNoContent)
		case "/api/v1/summary":
			_, _ = io.WriteString(w, `{"ingest":{"captured_series":7},"history":{"segment_count":2}}`)
		case "/api/v1/rules":
			if r.Method == http.MethodGet {
				w.Header().Set("ETag", `"0"`)
				_, _ = io.WriteString(w, `{"ruleset":{"schema_version":1,"rules":[]},"revision":0}`)
			} else {
				if r.Header.Get("If-Match") != `"0"` {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				w.Header().Set("ETag", `"1"`)
				_, _ = io.WriteString(w, `{}`)
			}
		case "/api/v1/prom/api/v1/query_range":
			_, _ = io.WriteString(w, `{"status":"success","data":{"result":[]}}`)
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	c := newAPIClient(srv.URL, token)
	if status, err := c.writePRW2(ctx, []byte("x")); err != nil || status != http.StatusNoContent {
		t.Fatalf("writePRW2 = (%d, %v), want (204, nil)", status, err)
	}
	sum, _, err := c.getSummary(ctx)
	if err != nil || sum.Ingest.CapturedSeries != 7 || sum.History.SegmentCount != 2 {
		t.Fatalf("getSummary = (%+v, %v)", sum, err)
	}
	if err := c.putRules(ctx, defaultSoakRuleSet()); err != nil {
		t.Fatalf("putRules: %v", err)
	}
	if _, err := c.validateRules(ctx, defaultSoakRuleSet()); err != nil {
		t.Fatalf("validateRules: %v", err)
	}
	now := time.Now()
	if _, err := c.queryRange(ctx, "up", now.Add(-time.Minute), now, "10s", "before", "15s"); err != nil {
		t.Fatalf("queryRange: %v", err)
	}
	if err := c.resetWorkspace(ctx); err != nil {
		t.Fatalf("resetWorkspace: %v", err)
	}

	want := []seen{
		{"POST", "/api/v1/write", "Bearer " + token},
		{"GET", "/api/v1/summary", "Bearer " + token},
		{"GET", "/api/v1/rules", "Bearer " + token},
		{"PUT", "/api/v1/rules", "Bearer " + token},
		{"POST", "/api/v1/rules/validate", "Bearer " + token},
		{"POST", "/api/v1/prom/api/v1/query_range", "Bearer " + token},
		{"POST", "/api/v1/workspace/reset", "Bearer " + token},
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != len(want) {
		t.Fatalf("requests = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("request %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// The heap gate reads the live heap after GC, never the raw heap_inuse
// samples that include garbage (owner ruling 2026-12-07).
func TestObserveHeapUsesLiveSeries(t *testing.T) {
	t.Parallel()

	var m soakMeasurements
	// heap_inuse is far over the limit, the live heap is well under it.
	m.observeHeap(metricsSnapshot{HeapInuseBytes: 1500 * mib, HeapLiveBytes: 300 * mib})
	m.observeHeap(metricsSnapshot{HeapInuseBytes: 1700 * mib, HeapLiveBytes: 340 * mib})
	m.observeHeap(metricsSnapshot{HeapInuseBytes: 400 * mib, HeapLiveBytes: 310 * mib})
	if m.MaxHeapLiveBytes != 340*mib {
		t.Fatalf("MaxHeapLiveBytes = %d MiB, want 340", m.MaxHeapLiveBytes/mib)
	}

	m.observeHeap(metricsSnapshot{HeapInuseBytes: 100 * mib, HeapLiveBytes: 1281 * mib})
	if m.MaxHeapLiveBytes != 1281*mib {
		t.Fatalf("MaxHeapLiveBytes = %d MiB, want 1281", m.MaxHeapLiveBytes/mib)
	}
}

func TestHeapCriterionNamesLiveHeap(t *testing.T) {
	t.Parallel()

	m := soakMeasurements{MaxHeapLiveBytes: 1100 * mib}
	var found bool
	checks, _ := evaluateMainSoak(m)
	for _, c := range checks {
		if strings.Contains(c.Name, "heap") {
			found = true
			if !strings.Contains(c.Name, "live heap") || strings.Contains(c.Name, "inuse") {
				t.Fatalf("heap criterion name %q must say live heap", c.Name)
			}
		}
	}
	if !found {
		t.Fatal("no heap criterion in the main soak checks")
	}
}

func TestFormatQueryErrorKinds(t *testing.T) {
	t.Parallel()

	if got := formatQueryErrorKinds(nil); got != "none" {
		t.Fatalf("empty = %q, want none", got)
	}
	kinds := map[int]map[string]uint64{
		503: {"unavailable": 2},
		422: {"timeout": 3, "execution": 1, "": 4},
	}
	want := "422:{(none)=4,execution=1,timeout=3} 503:{unavailable=2}"
	if got := formatQueryErrorKinds(kinds); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestRecordQueryErrorKindSkipsSuccess(t *testing.T) {
	t.Parallel()

	kinds := map[int]map[string]uint64{}
	recordQueryErrorKind(kinds, queryRangeResult{StatusCode: 200, ErrorType: "x"})
	recordQueryErrorKind(kinds, queryRangeResult{StatusCode: 204})
	if len(kinds) != 0 {
		t.Fatalf("2xx recorded: %v", kinds)
	}
	recordQueryErrorKind(kinds, queryRangeResult{StatusCode: 422, ErrorType: "timeout"})
	recordQueryErrorKind(kinds, queryRangeResult{StatusCode: 422, ErrorType: "timeout"})
	if kinds[422]["timeout"] != 2 {
		t.Fatalf("kinds = %v", kinds)
	}
}

func TestWorkspaceTrackerObserveOOOFloor(t *testing.T) {
	t.Parallel()

	mkSummary := func(retSec int64, start, now time.Time) summaryResp {
		startMs := start.UnixMilli()
		effSec := max(int64(0), int64(now.Sub(start)/time.Second))
		return summaryResp{
			History: summaryHistory{
				Enabled:                    true,
				StorageMode:                "disk",
				ConfiguredRetentionSeconds: retSec,
				EffectiveRetentionStartMs:  &startMs,
				EffectiveRetentionSeconds:  &effSec,
				DiskCapEvictionsTotal:      1,
				TruncatedByDiskCap:         true,
				SegmentCount:               1,
			},
		}
	}

	baseNow := time.Date(2026, 12, 8, 12, 35, 0, 0, time.UTC)

	t.Run("legal in-window OOO after eviction and idle gap stays valid", func(t *testing.T) {
		t.Parallel()
		var tr workspaceTracker
		// Eviction burst/idle gap leaves oldest retained at 12:30:00 while diskEvictedUntilMs <= 12:10:00.
		tr.observe(mkSummary(3600, baseNow.Add(-5*time.Minute), baseNow))
		// 5s later, an in-window OOO sample arrives at 12:15:00 (20m05s old <= 30m OOO window).
		t2 := baseNow.Add(5 * time.Second)
		tr.observe(mkSummary(3600, baseNow.Add(-20*time.Minute), t2))
		// 20m later, no new samples move start earlier; it stays steady at 12:15:00 (now 40m05s old).
		t3 := t2.Add(20 * time.Minute)
		tr.observe(mkSummary(3600, baseNow.Add(-20*time.Minute), t3))
		if tr.RetentionStartNonMonotonic {
			t.Fatalf("RetentionStartNonMonotonic = true for legal in-window OOO sample; tracker=%+v", tr)
		}
	})

	t.Run("second legal in-window OOO sample within 30m stays valid", func(t *testing.T) {
		t.Parallel()
		var tr workspaceTracker
		tr.observe(mkSummary(3600, baseNow.Add(-5*time.Minute), baseNow))
		t2 := baseNow.Add(5 * time.Second)
		tr.observe(mkSummary(3600, baseNow.Add(-15*time.Minute), t2))
		t3 := t2.Add(30 * time.Second)
		tr.observe(mkSummary(3600, baseNow.Add(-28*time.Minute), t3))
		if tr.RetentionStartNonMonotonic {
			t.Fatalf("RetentionStartNonMonotonic = true for second legal in-window OOO sample; tracker=%+v", tr)
		}
	})

	t.Run("drop past 30m OOO floor is flagged non-monotonic", func(t *testing.T) {
		t.Parallel()
		var tr workspaceTracker
		tr.observe(mkSummary(3600, baseNow.Add(-5*time.Minute), baseNow))
		t2 := baseNow.Add(5 * time.Second)
		// 12:04:00 at now=12:35:05 is 31m05s old (> 30m OOO window).
		tr.observe(mkSummary(3600, baseNow.Add(-31*time.Minute), t2))
		if !tr.RetentionStartNonMonotonic {
			t.Fatalf("RetentionStartNonMonotonic = false for drop past 30m OOO floor; tracker=%+v", tr)
		}
	})

	t.Run("drop past shorter configured retention OOO window is flagged", func(t *testing.T) {
		t.Parallel()
		var tr workspaceTracker
		// 15m configured retention caps OOO window to 15m (< 30m).
		tr.observe(mkSummary(900, baseNow.Add(-3*time.Minute), baseNow))
		t2 := baseNow.Add(5 * time.Second)
		// 16m05s old is inside 30m but outside 15m retention.
		tr.observe(mkSummary(900, baseNow.Add(-16*time.Minute), t2))
		if !tr.RetentionStartNonMonotonic {
			t.Fatalf("RetentionStartNonMonotonic = false for drop past 15m retention window; tracker=%+v", tr)
		}
	})

	t.Run("drop past 30m below prior start without EffectiveRetentionSeconds is flagged", func(t *testing.T) {
		t.Parallel()
		var tr workspaceTracker
		s1Ms := baseNow.Add(-5 * time.Minute).UnixMilli()
		s2Ms := baseNow.Add(-36 * time.Minute).UnixMilli()
		tr.observe(summaryResp{History: summaryHistory{TruncatedByDiskCap: true, EffectiveRetentionStartMs: &s1Ms}})
		tr.observe(summaryResp{History: summaryHistory{TruncatedByDiskCap: true, EffectiveRetentionStartMs: &s2Ms}})
		if !tr.RetentionStartNonMonotonic {
			t.Fatalf("RetentionStartNonMonotonic = false for >30m drop when EffectiveRetentionSeconds is omitted; tracker=%+v", tr)
		}
	})
}
