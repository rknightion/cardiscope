// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const (
	// 11 deterministic target series + 5 standard Alloy prometheus.scrape
	// target-health series (up, scrape_duration_seconds,
	// scrape_samples_scraped, scrape_samples_post_metric_relabeling,
	// scrape_series_added).
	expectedBaselineSeriesCount = 16
)

type apiSummaryResponse struct {
	Ingest struct {
		CapturedSeries int64 `json:"captured_series"`
		MetricCount    int   `json:"metric_count"`
	} `json:"ingest"`
	Prediction struct {
		BeforeSeries    int64 `json:"before_series"`
		DroppedSeries   int64 `json:"dropped_series"`
		CollapsedSeries int64 `json:"collapsed_series"`
		AfterSeries     int64 `json:"after_series"`
	} `json:"prediction"`
}

type apiMetricsResponse struct {
	Total int `json:"total"`
	Items []struct {
		Name         string `json:"name"`
		ActiveSeries int64  `json:"active_series"`
		AfterSeries  int64  `json:"after_series"`
	} `json:"items"`
}

type apiAlloyEmitResponse struct {
	Content string `json:"content"`
}

type apiLabelsResponse struct {
	Total int `json:"total"`
	Items []struct {
		Name string `json:"name"`
	} `json:"items"`
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func requireAlloyBinary(t *testing.T) string {
	t.Helper()
	bin, err := exec.LookPath("alloy")
	if err == nil {
		return bin
	}
	if os.Getenv("CI") == "true" || os.Getenv("CARDISCOPE_REQUIRE_ALLOY") == "1" {
		t.Fatalf("alloy binary is required (CI=%q CARDISCOPE_REQUIRE_ALLOY=%q) but not found on PATH: %v",
			os.Getenv("CI"), os.Getenv("CARDISCOPE_REQUIRE_ALLOY"), err)
	}
	t.Skipf("skipping live alloy E2E test: alloy binary not found on PATH (%v)", err)
	return ""
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate ephemeral loopback port: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close ephemeral listener: %v", err)
	}
	return addr
}

func repoRootDir(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func buildCardiscopeBinary(t *testing.T, repoRoot string) string {
	t.Helper()
	binPath := filepath.Join(t.TempDir(), "cardiscope")
	cmd := exec.Command("go", "build", "-o", binPath, "./cmd/cardiscope")
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build cardiscope binary: %v\noutput:\n%s", err, string(out))
	}
	return binPath
}

func startManagedProcess(t *testing.T, name string, cmd *exec.Cmd) *syncBuffer {
	t.Helper()
	logs := &syncBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}

	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	t.Cleanup(func() {
		if cmd.Process == nil {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGINT)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	})

	return logs
}

func waitHTTP200(t *testing.T, url string, timeout time.Duration, onTimeout func() string) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
		} else {
			lastErr = err
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for 200 OK from %s (last=%v)\nlogs:\n%s", url, lastErr, onTimeout())
}

func assertAlloyFmtZeroDiff(t *testing.T, alloyBin, cfg string) {
	t.Helper()
	fmtCmd := exec.Command(alloyBin, "fmt", "-")
	fmtCmd.Stdin = strings.NewReader(cfg)
	var fmtOut, fmtErr bytes.Buffer
	fmtCmd.Stdout = &fmtOut
	fmtCmd.Stderr = &fmtErr
	if err := fmtCmd.Run(); err != nil {
		t.Fatalf("alloy fmt failed: %v\nstderr:\n%s\ninput:\n%s", err, fmtErr.String(), cfg)
	}
	if fmtOut.String() != cfg {
		t.Fatalf("alloy fmt output differed:\n--- got ---\n%s\n--- formatted ---\n%s", cfg, fmtOut.String())
	}
}

func assertAlloyValidate(t *testing.T, alloyBin, cfg string, extraFlags ...string) {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "validate.alloy")
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatalf("write validate config: %v", err)
	}
	args := append([]string{"validate"}, extraFlags...)
	args = append(args, cfgPath)
	cmd := exec.Command(alloyBin, args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("alloy validate failed: %v\noutput:\n%s\nconfig:\n%s", err, string(out), cfg)
	}
}

func renderAlloyConfig(scrapeAddr, cardiscopeAddr, protobufMsg, relabelBlock string) string {
	forwardTo := "prometheus.remote_write.target.receiver"
	if relabelBlock != "" {
		forwardTo = "prometheus.relabel.cardiscope_preview.receiver"
	}

	var b strings.Builder
	fmt.Fprintf(&b, `prometheus.scrape "e2e_target" {
	targets = [{
		__address__ = %q,
		job         = "cardiscope_e2e",
	}]
	scrape_interval = "1s"
	scrape_timeout  = "900ms"
	forward_to      = [%s]
}

`, scrapeAddr, forwardTo)

	if relabelBlock != "" {
		b.WriteString(relabelBlock)
		if !strings.HasSuffix(relabelBlock, "\n") {
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}

	fmt.Fprintf(&b, `prometheus.remote_write "target" {
	endpoint {
		url              = "http://%s/api/v1/write"
		protobuf_message = %q

		queue_config {
			max_shards          = 1
			batch_send_deadline = "200ms"
			min_backoff         = "100ms"
			max_backoff         = "500ms"
		}
	}
}
`, cardiscopeAddr, protobufMsg)

	return b.String()
}

func deterministicExpositionPayload(counterTick uint64) string {
	// Strictly synthetic RFC 5737 / example.com / invented metric names.
	// Total: 11 distinct series across 4 metrics.
	return fmt.Sprintf(`# HELP svc_debug_trace_total Synthetic debug trace counter
# TYPE svc_debug_trace_total counter
svc_debug_trace_total{env="prod",host="192.0.2.10:8080"} %d
svc_debug_trace_total{env="staging",host="192.0.2.11:8080"} %d
# HELP svc_requests_total Synthetic HTTP request counter
# TYPE svc_requests_total counter
svc_requests_total{env="prod",method="GET",pod="pod-1"} %d
svc_requests_total{env="prod",method="GET",pod="pod-2"} %d
svc_requests_total{env="prod",method="POST",pod="pod-1"} %d
svc_requests_total{env="staging",method="POST",pod="pod-2"} %d
# HELP svc_latency_seconds_sum Synthetic latency gauge
# TYPE svc_latency_seconds_sum gauge
svc_latency_seconds_sum{region="eu-west",tier="edge",tmp_id="a"} 12.5
svc_latency_seconds_sum{region="eu-west",tier="edge",tmp_id="b"} 14.5
svc_latency_seconds_sum{region="us-east",tier="core",tmp_id="c"} 8.0
# HELP svc_up Synthetic service availability gauge
# TYPE svc_up gauge
svc_up{env="prod",host="app.example.com"} 1
svc_up{env="prod",host="db.example.com"} 1
`,
		counterTick+1, counterTick+2,
		counterTick+10, counterTick+20, counterTick+30, counterTick+40,
	)
}

func mustDoJSON(t *testing.T, client *http.Client, method, url string, body any, dst any) {
	t.Helper()
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request JSON for %s %s: %v", method, url, err)
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reqBody)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if method != http.MethodGet && method != http.MethodHead {
		req.Header.Set("X-Cardiscope-CSRF", "1")
	}

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s %s failed: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, url, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.Fatalf("HTTP %s %s returned status %d: %s", method, url, resp.StatusCode, string(respBytes))
	}
	if dst != nil {
		if err := json.Unmarshal(respBytes, dst); err != nil {
			t.Fatalf("decode response JSON from %s %s: %v\nbody:\n%s", method, url, err, string(respBytes))
		}
	}
}

func mustPutRules(t *testing.T, client *http.Client, baseURL string, body any) {
	t.Helper()
	getResp, err := client.Get(baseURL + "/api/v1/rules")
	if err != nil {
		t.Fatalf("GET %s/api/v1/rules failed: %v", baseURL, err)
	}
	_, _ = io.Copy(io.Discard, getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s/api/v1/rules returned status %d", baseURL, getResp.StatusCode)
	}
	etag := getResp.Header.Get("ETag")
	if etag == "" {
		t.Fatalf("GET %s/api/v1/rules missing ETag header", baseURL)
	}

	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal request JSON for PUT %s/api/v1/rules: %v", baseURL, err)
	}
	req, err := http.NewRequest(http.MethodPut, baseURL+"/api/v1/rules", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("new request PUT %s/api/v1/rules: %v", baseURL, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Cardiscope-CSRF", "1")
	req.Header.Set("If-Match", etag)

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTP PUT %s/api/v1/rules failed: %v", baseURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response PUT %s/api/v1/rules: %v", baseURL, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP PUT %s/api/v1/rules returned status %d: %s", baseURL, resp.StatusCode, string(respBytes))
	}
}

func e2eRulesPayload() map[string]any {
	return map[string]any{
		"schema_version": 1,
		"rules": []map[string]any{
			{
				"id":         "r-drop-debug",
				"kind":       "drop_metric",
				"enabled":    true,
				"comment":    "Drop debug metrics",
				"metric":     "svc_debug_",
				"match_type": "prefix",
			},
			{
				"id":      "r-drop-staging-series",
				"kind":    "drop_series",
				"enabled": true,
				"comment": "Drop staging environment series",
				"label":   "env",
				"regex":   "staging",
			},
			{
				"id":         "r-drop-pod-on-requests",
				"kind":       "drop_metric_label",
				"enabled":    true,
				"comment":    "Drop pod label on request counter",
				"metric":     "svc_requests_total",
				"match_type": "exact",
				"label":      "pod",
			},
			{
				"id":      "r-drop-tmp-labels",
				"kind":    "drop_label",
				"enabled": true,
				"comment": "Drop temporary labels",
				"regex":   "tmp_.*",
			},
			{
				"id":            "r-replace-region-tier",
				"kind":          "replace",
				"enabled":       true,
				"comment":       "Combine region and tier",
				"source_labels": []string{"region", "tier"},
				"separator":     "/",
				"regex":         "(.+)/(.+)",
				"target_label":  "region_tier",
				"replacement":   "$1-$2",
			},
		},
	}
}

func fetchMetricsMap(t *testing.T, client *http.Client, baseURL string) (map[string]int64, map[string]int64) {
	t.Helper()
	var resp apiMetricsResponse
	mustDoJSON(t, client, http.MethodGet, baseURL+"/api/v1/metrics?limit=200", nil, &resp)
	active := make(map[string]int64, len(resp.Items))
	after := make(map[string]int64, len(resp.Items))
	for _, it := range resp.Items {
		active[it.Name] = it.ActiveSeries
		after[it.Name] = it.AfterSeries
	}
	return active, after
}

func fetchLabelsSet(t *testing.T, client *http.Client, baseURL string) map[string]struct{} {
	t.Helper()
	var resp apiLabelsResponse
	mustDoJSON(t, client, http.MethodGet, baseURL+"/api/v1/labels?limit=200", nil, &resp)
	out := make(map[string]struct{}, len(resp.Items))
	for _, it := range resp.Items {
		out[it.Name] = struct{}{}
	}
	return out
}

func fetchMetricsText(t *testing.T, client *http.Client, baseURL string) string {
	t.Helper()
	resp, err := client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d: %s", resp.StatusCode, string(raw))
	}
	return string(raw)
}

func assertIngestMetricPositive(t *testing.T, metricsText, protoLabel string) {
	t.Helper()
	prefix := fmt.Sprintf("cardiscope_ingest_requests_total{protocol=%q,status=\"204\"} ", protoLabel)
	for line := range strings.SplitSeq(metricsText, "\n") {
		if after, ok := strings.CutPrefix(line, prefix); ok {
			var count uint64
			if _, err := fmt.Sscanf(strings.TrimSpace(after), "%d", &count); err == nil && count > 0 {
				return
			}
		}
	}
	t.Fatalf("expected positive %s in /metrics output:\n%s", prefix, metricsText)
}

func waitUntilCondition(t *testing.T, timeout time.Duration, desc string, check func() (bool, string), onTimeout func() string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastDetail string
	for time.Now().Before(deadline) {
		ok, detail := check()
		if ok {
			return
		}
		lastDetail = detail
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s (last=%s)\n%s", desc, lastDetail, onTimeout())
}

func runAlloyProtocolE2E(t *testing.T, alloyBin, cardiscopeBin, protobufMsg, expectedProtoLabel string, alloyExtraFlags []string) {
	t.Helper()

	var scrapeCount atomic.Uint64
	scrapeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		tick := scrapeCount.Add(1)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, deterministicExpositionPayload(tick))
	}))
	// Registered before startManagedProcess so LIFO t.Cleanup stops Alloy
	// before closing the scrape target.
	t.Cleanup(scrapeSrv.Close)
	scrapeAddr := strings.TrimPrefix(scrapeSrv.URL, "http://")

	cardiscopeAddr := freeLoopbackAddr(t)
	cardiscopeURL := "http://" + cardiscopeAddr
	cardiscopeCmd := exec.Command(cardiscopeBin, "-listen", cardiscopeAddr, "-log-level", "warn")
	cardiscopeLogs := startManagedProcess(t, "cardiscope", cardiscopeCmd)

	dumpLogs := func() string {
		return fmt.Sprintf("=== cardiscope logs ===\n%s", cardiscopeLogs.String())
	}

	waitHTTP200(t, cardiscopeURL+"/healthz", 10*time.Second, dumpLogs)

	alloyAddr := freeLoopbackAddr(t)
	alloyURL := "http://" + alloyAddr
	workDir := t.TempDir()
	cfgPath := filepath.Join(workDir, "config.alloy")
	storageDir := filepath.Join(workDir, "alloy-data")

	initialCfg := renderAlloyConfig(scrapeAddr, cardiscopeAddr, protobufMsg, "")
	if err := os.WriteFile(cfgPath, []byte(initialCfg), 0o600); err != nil {
		t.Fatalf("write initial alloy config: %v", err)
	}

	alloyArgs := append([]string{"run"}, alloyExtraFlags...)
	alloyArgs = append(alloyArgs,
		"--disable-reporting",
		"--server.http.listen-addr="+alloyAddr,
		"--server.http.memory-addr=alloy.internal:0",
		"--storage.path="+storageDir,
		cfgPath,
	)
	alloyCmd := exec.Command(alloyBin, alloyArgs...)
	alloyLogs := startManagedProcess(t, "alloy", alloyCmd)

	dumpAllLogs := func() string {
		return fmt.Sprintf("=== cardiscope logs ===\n%s\n=== alloy logs ===\n%s", cardiscopeLogs.String(), alloyLogs.String())
	}

	waitHTTP200(t, alloyURL+"/-/ready", 15*time.Second, dumpAllLogs)

	client := &http.Client{Timeout: 5 * time.Second}

	// Wait for all 16 deterministic baseline series (11 target + 5 scrape health).
	waitUntilCondition(t, 25*time.Second, "baseline series capture", func() (bool, string) {
		var sum apiSummaryResponse
		mustDoJSON(t, client, http.MethodGet, cardiscopeURL+"/api/v1/summary", nil, &sum)
		return sum.Ingest.CapturedSeries == expectedBaselineSeriesCount && sum.Ingest.MetricCount == 9,
			fmt.Sprintf("captured=%d metrics=%d", sum.Ingest.CapturedSeries, sum.Ingest.MetricCount)
	}, dumpAllLogs)

	// Configure multi-kind ruleset covering drop_metric, drop_series, drop_metric_label, drop_label, replace.
	mustPutRules(t, client, cardiscopeURL, e2eRulesPayload())

	var preReloadSummary apiSummaryResponse
	mustDoJSON(t, client, http.MethodGet, cardiscopeURL+"/api/v1/summary", nil, &preReloadSummary)
	if preReloadSummary.Prediction.BeforeSeries != expectedBaselineSeriesCount {
		t.Fatalf("prediction before_series = %d, want %d", preReloadSummary.Prediction.BeforeSeries, expectedBaselineSeriesCount)
	}
	if preReloadSummary.Prediction.DroppedSeries != 3 || preReloadSummary.Prediction.CollapsedSeries != 2 || preReloadSummary.Prediction.AfterSeries != 11 {
		t.Fatalf("unexpected prediction totals: %+v", preReloadSummary.Prediction)
	}

	_, predictedAfterByMetric := fetchMetricsMap(t, client, cardiscopeURL)
	if predictedAfterByMetric["svc_debug_trace_total"] != 0 {
		t.Fatalf("expected svc_debug_trace_total predicted after_series=0, got %d", predictedAfterByMetric["svc_debug_trace_total"])
	}
	if predictedAfterByMetric["svc_requests_total"] != 2 {
		t.Fatalf("expected svc_requests_total predicted after_series=2, got %d", predictedAfterByMetric["svc_requests_total"])
	}
	if predictedAfterByMetric["svc_latency_seconds_sum"] != 2 {
		t.Fatalf("expected svc_latency_seconds_sum predicted after_series=2, got %d", predictedAfterByMetric["svc_latency_seconds_sum"])
	}
	if predictedAfterByMetric["svc_up"] != 2 {
		t.Fatalf("expected svc_up predicted after_series=2, got %d", predictedAfterByMetric["svc_up"])
	}

	// Emit Alloy relabel block via API and validate with alloy fmt + alloy validate.
	var emitResp apiAlloyEmitResponse
	emitURL := cardiscopeURL + "/api/v1/emit/alloy?forward_to=prometheus.remote_write.target.receiver&component_label=cardiscope_preview"
	mustDoJSON(t, client, http.MethodGet, emitURL, nil, &emitResp)
	assertAlloyFmtZeroDiff(t, alloyBin, emitResp.Content)

	reloadedCfg := renderAlloyConfig(scrapeAddr, cardiscopeAddr, protobufMsg, emitResp.Content)
	assertAlloyValidate(t, alloyBin, reloadedCfg, alloyExtraFlags...)
	if err := os.WriteFile(cfgPath, []byte(reloadedCfg), 0o600); err != nil {
		t.Fatalf("write reloaded alloy config: %v", err)
	}

	// Reload Alloy, capture scrape count AFTER reload completes, and wait until
	// at least one post-reload scrape finishes AND the reload-only label
	// region_tier (from r-replace-region-tier) appears in cardiscope. Because
	// max_shards = 1 drains Alloy's WAL FIFO, observing region_tier proves all
	// pre-reload WAL batches have already flushed before purging.
	reloadReq, err := http.NewRequest(http.MethodPost, alloyURL+"/-/reload", nil)
	if err != nil {
		t.Fatalf("build reload request: %v", err)
	}
	reloadResp, err := client.Do(reloadReq)
	if err != nil {
		t.Fatalf("POST /-/reload failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, reloadResp.Body)
	_ = reloadResp.Body.Close()
	if reloadResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /-/reload status = %d, want 200\n%s", reloadResp.StatusCode, dumpAllLogs())
	}

	scrapesAtReload := scrapeCount.Load()
	waitUntilCondition(t, 20*time.Second, "post-reload WAL flush marked by region_tier label", func() (bool, string) {
		cur := scrapeCount.Load()
		if cur < scrapesAtReload+1 {
			return false, fmt.Sprintf("scrapes=%d target=%d", cur, scrapesAtReload+1)
		}
		labels := fetchLabelsSet(t, client, cardiscopeURL)
		_, hasRegionTier := labels["region_tier"]
		return hasRegionTier, fmt.Sprintf("scrapes=%d has_region_tier=%v", cur, hasRegionTier)
	}, dumpAllLogs)

	// Clear rules and reset the cardiscope workspace, then verify post-reload relabelled scrapes match predictions.
	emptyRules := map[string]any{"schema_version": 1, "rules": []any{}}
	mustPutRules(t, client, cardiscopeURL, emptyRules)
	mustDoJSON(t, client, http.MethodPost, cardiscopeURL+"/api/v1/workspace/reset", nil, nil)

	scrapesAtPurge := scrapeCount.Load()
	verifyPostReloadMatch := func() (bool, string) {
		cur := scrapeCount.Load()
		if cur < scrapesAtPurge+2 {
			return false, fmt.Sprintf("scrapes=%d target=%d", cur, scrapesAtPurge+2)
		}
		var sum apiSummaryResponse
		mustDoJSON(t, client, http.MethodGet, cardiscopeURL+"/api/v1/summary", nil, &sum)
		if sum.Ingest.CapturedSeries != preReloadSummary.Prediction.AfterSeries {
			return false, fmt.Sprintf("captured=%d want=%d", sum.Ingest.CapturedSeries, preReloadSummary.Prediction.AfterSeries)
		}
		actualActiveByMetric, _ := fetchMetricsMap(t, client, cardiscopeURL)
		if _, exists := actualActiveByMetric["svc_debug_trace_total"]; exists {
			return false, "svc_debug_trace_total unexpectedly present"
		}
		for name, wantAfter := range predictedAfterByMetric {
			if wantAfter == 0 {
				if got := actualActiveByMetric[name]; got != 0 {
					return false, fmt.Sprintf("metric %s active=%d want 0", name, got)
				}
				continue
			}
			if got := actualActiveByMetric[name]; got != wantAfter {
				return false, fmt.Sprintf("metric %s active=%d want %d", name, got, wantAfter)
			}
		}
		labels := fetchLabelsSet(t, client, cardiscopeURL)
		if _, ok := labels["region_tier"]; !ok {
			return false, "missing region_tier label"
		}
		if _, ok := labels["pod"]; ok {
			return false, "dropped label pod unexpectedly present"
		}
		if _, ok := labels["tmp_id"]; ok {
			return false, "dropped label tmp_id unexpectedly present"
		}
		return true, "matched"
	}

	waitUntilCondition(t, 25*time.Second, "post-reload series, metrics, and labels match predictions", verifyPostReloadMatch, dumpAllLogs)

	// Confirm stability across a subsequent scrape interval with bounded polling.
	scrapesAfterMatch := scrapeCount.Load()
	waitUntilCondition(t, 10*time.Second, "post-reload stability across subsequent scrape", func() (bool, string) {
		cur := scrapeCount.Load()
		if cur < scrapesAfterMatch+1 {
			return false, fmt.Sprintf("waiting for scrape %d (cur=%d)", scrapesAfterMatch+1, cur)
		}
		return verifyPostReloadMatch()
	}, dumpAllLogs)

	// Verify expected wire protocol was negotiated end-to-end on /metrics.
	metricsText := fetchMetricsText(t, client, cardiscopeURL)
	assertIngestMetricPositive(t, metricsText, expectedProtoLabel)
}

func TestAlloyE2E(t *testing.T) {
	alloyBin := requireAlloyBinary(t)
	root := repoRootDir(t)
	cardiscopeBin := buildCardiscopeBinary(t, root)

	t.Run("examples_fmt_and_validate", func(t *testing.T) {
		matches, err := filepath.Glob(filepath.Join(root, "examples", "*.alloy"))
		if err != nil {
			t.Fatalf("glob examples: %v", err)
		}
		if len(matches) != 3 {
			t.Fatalf("expected 3 example .alloy files, found %d: %v", len(matches), matches)
		}
		for _, path := range matches {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			assertAlloyFmtZeroDiff(t, alloyBin, string(raw))
			valCmd := exec.Command(alloyBin, "validate", path)
			if out, err := valCmd.CombinedOutput(); err != nil {
				t.Fatalf("alloy validate %s failed: %v\noutput:\n%s", path, err, string(out))
			}
		}
	})

	t.Run("PRW_2_0", func(t *testing.T) {
		runAlloyProtocolE2E(t, alloyBin, cardiscopeBin, "io.prometheus.write.v2.Request", "prw2", []string{"--stability.level=experimental"})
	})

	t.Run("PRW_1_0", func(t *testing.T) {
		runAlloyProtocolE2E(t, alloyBin, cardiscopeBin, "prometheus.WriteRequest", "prw1", nil)
	})
}

func appendProtoString(b []byte, num protowire.Number, s string) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendString(b, s)
}

func appendProtoBytes(b []byte, num protowire.Number, msg []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, msg)
}

func appendProtoVarint(b []byte, num protowire.Number, v uint64) []byte {
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

func appendProtoZigZag(b []byte, num protowire.Number, v int64) []byte {
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, protowire.EncodeZigZag(v))
}

func appendProtoDouble(b []byte, num protowire.Number, v float64) []byte {
	b = protowire.AppendTag(b, num, protowire.Fixed64Type)
	return protowire.AppendFixed64(b, math.Float64bits(v))
}

func encodeProtoTimestamp(t time.Time) []byte {
	var b []byte
	b = appendProtoVarint(b, 1, uint64(t.Unix())) //nolint:gosec // Unix timestamp after 1970 is non-negative
	if nanos := t.Nanosecond(); nanos != 0 {
		b = appendProtoVarint(b, 2, uint64(nanos)) //nolint:gosec // Nanosecond() is in [0, 999999999]
	}
	return b
}

func encodeProtoLabelPair(name, value string) []byte {
	var b []byte
	b = appendProtoString(b, 1, name)
	b = appendProtoString(b, 2, value)
	return b
}

func encodeProtoExemplar(labels [][2]string, value float64, ts time.Time) []byte {
	var b []byte
	for _, lp := range labels {
		b = appendProtoBytes(b, 1, encodeProtoLabelPair(lp[0], lp[1]))
	}
	b = appendProtoDouble(b, 2, value)
	b = appendProtoBytes(b, 3, encodeProtoTimestamp(ts))
	return b
}

func encodeProtoBucketSpan(offset int32, length uint32) []byte {
	var b []byte
	b = appendProtoZigZag(b, 1, int64(offset))
	b = appendProtoVarint(b, 2, uint64(length))
	return b
}

func encodeProtoNativeHistogram(tick uint64, exLabel, exTraceID string, exValue float64, exTs, createdAt time.Time) []byte {
	// Schema 0 spans [-2, 0] -> buckets (0.125, 0.25], (0.25, 0.5], (0.5, 1.0].
	// Counts increase cleanly each scrape: zero=2*tick, b[-2]=10*tick, b[-1]=20*tick, b[0]=5*tick.
	b0 := int64(10 * tick) //nolint:gosec // bounded small E2E tick
	b1 := int64(20 * tick) //nolint:gosec // bounded small E2E tick
	b2 := int64(5 * tick)  //nolint:gosec // bounded small E2E tick
	zeroCount := 2 * tick
	sampleCount := zeroCount + 35*tick
	sampleSum := 13.0 * float64(tick)

	var b []byte
	b = appendProtoVarint(b, 1, sampleCount)
	b = appendProtoDouble(b, 2, sampleSum)
	b = appendProtoZigZag(b, 5, 0) // schema 0
	b = appendProtoDouble(b, 6, 0.001)
	b = appendProtoVarint(b, 7, zeroCount)
	b = appendProtoBytes(b, 12, encodeProtoBucketSpan(-2, 3))
	b = appendProtoZigZag(b, 13, b0)
	b = appendProtoZigZag(b, 13, b1-b0)
	b = appendProtoZigZag(b, 13, b2-b1)
	b = appendProtoBytes(b, 15, encodeProtoTimestamp(createdAt))
	b = appendProtoBytes(b, 16, encodeProtoExemplar([][2]string{{exLabel, exTraceID}}, exValue, exTs))
	return b
}

func encodeProtoCounterMetric(labels [][2]string, value float64, ex *[2]string, exVal float64, exTs, createdAt time.Time) []byte {
	var counter []byte
	counter = appendProtoDouble(counter, 1, value)
	if ex != nil {
		counter = appendProtoBytes(counter, 2, encodeProtoExemplar([][2]string{{ex[0], ex[1]}}, exVal, exTs))
	}
	counter = appendProtoBytes(counter, 3, encodeProtoTimestamp(createdAt))

	var m []byte
	for _, lp := range labels {
		m = appendProtoBytes(m, 1, encodeProtoLabelPair(lp[0], lp[1]))
	}
	m = appendProtoBytes(m, 3, counter)
	return m
}

func encodeProtoHistogramMetric(labels [][2]string, hist []byte) []byte {
	var m []byte
	for _, lp := range labels {
		m = appendProtoBytes(m, 1, encodeProtoLabelPair(lp[0], lp[1]))
	}
	m = appendProtoBytes(m, 7, hist)
	return m
}

func encodeProtoMetricFamily(name, help string, metricType uint64, metrics ...[]byte) []byte {
	var b []byte
	b = appendProtoString(b, 1, name)
	b = appendProtoString(b, 2, help)
	b = appendProtoVarint(b, 3, metricType)
	for _, m := range metrics {
		b = appendProtoBytes(b, 4, m)
	}
	return b
}

func appendDelimitedMessage(dst, msg []byte) []byte {
	dst = protowire.AppendVarint(dst, uint64(len(msg)))
	return append(dst, msg...)
}

func deterministicPrometheusProtoPayload(tick uint64, createdAt, now time.Time) []byte {
	exTs := now.Add(-50 * time.Millisecond)

	histFamily := encodeProtoMetricFamily(
		"cardiscope_e2e_request_duration_seconds",
		"Synthetic E2E native histogram request duration",
		4, // HISTOGRAM
		encodeProtoHistogramMetric(
			[][2]string{{"env", "prod"}, {"method", "GET"}, {"route", "/items"}, {"debug_shard", "a"}},
			encodeProtoNativeHistogram(tick, "trace_id", "e2e-trace-1", 0.82, exTs, createdAt),
		),
		encodeProtoHistogramMetric(
			[][2]string{{"env", "prod"}, {"method", "POST"}, {"route", "/items"}, {"debug_shard", "b"}},
			encodeProtoNativeHistogram(tick, "trace_id", "e2e-trace-2", 0.41, exTs, createdAt),
		),
	)

	exRef := [2]string{"trace_id", "e2e-counter-1"}
	counterFamily := encodeProtoMetricFamily(
		"cardiscope_e2e_requests_total",
		"Synthetic E2E request counter with exemplar",
		0, // COUNTER
		encodeProtoCounterMetric(
			[][2]string{{"env", "prod"}, {"method", "GET"}, {"route", "/items"}},
			float64(10*tick),
			&exRef,
			1.0,
			exTs,
			createdAt,
		),
	)

	debugFamily := encodeProtoMetricFamily(
		"cardiscope_e2e_debug_counter_total",
		"Synthetic E2E debug counter dropped by rules",
		0, // COUNTER
		encodeProtoCounterMetric(
			[][2]string{{"env", "prod"}},
			float64(tick),
			nil,
			0,
			exTs,
			createdAt,
		),
	)

	var out []byte
	out = appendDelimitedMessage(out, histFamily)
	out = appendDelimitedMessage(out, counterFamily)
	out = appendDelimitedMessage(out, debugFamily)
	return out
}

func renderAlloyNativeHistogramConfig(scrapeAddr, cardiscopeAddr string) string {
	return fmt.Sprintf(`prometheus.scrape "nh_target" {
	targets = [{
		__address__ = %q,
		job         = "cardiscope_e2e_nh",
	}]
	scrape_interval          = "1s"
	scrape_timeout           = "900ms"
	scrape_protocols         = ["PrometheusProto"]
	scrape_native_histograms = true
	forward_to               = [prometheus.remote_write.target.receiver]
}

prometheus.remote_write "target" {
	endpoint {
		url                    = "http://%s/api/v1/write"
		protobuf_message       = "io.prometheus.write.v2.Request"
		send_native_histograms = true
		send_exemplars         = true

		queue_config {
			max_shards          = 1
			batch_send_deadline = "200ms"
			min_backoff         = "100ms"
			max_backoff         = "500ms"
		}
	}
}
`, scrapeAddr, cardiscopeAddr)
}

func mustDoPromForm(t *testing.T, client *http.Client, endpoint string, form url.Values, dst any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatalf("new prom form request %s: %v", endpoint, err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Cardiscope-CSRF", "1")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s failed: %v", endpoint, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s: %v", endpoint, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.Fatalf("POST %s returned status %d: %s", endpoint, resp.StatusCode, string(raw))
	}
	if dst != nil {
		if err := json.Unmarshal(raw, dst); err != nil {
			t.Fatalf("decode JSON from %s: %v\nbody:\n%s", endpoint, err, string(raw))
		}
	}
}

type promMatrixEnvelope struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric     map[string]string `json:"metric"`
			Values     [][]any           `json:"values"`
			Histograms [][]any           `json:"histograms"`
		} `json:"result"`
	} `json:"data"`
}

type promVectorEnvelope struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

type promExemplarsEnvelope struct {
	Status string `json:"status"`
	Data   []struct {
		SeriesLabels map[string]string `json:"seriesLabels"`
		Exemplars    []struct {
			Labels    map[string]string `json:"labels"`
			Value     string            `json:"value"`
			Timestamp float64           `json:"timestamp"`
		} `json:"exemplars"`
	} `json:"data"`
}

type historySeriesEnvelope struct {
	Total int `json:"total"`
	Items []struct {
		Labels            map[string]string `json:"labels"`
		ActiveInCatalogue bool              `json:"active_in_catalogue"`
		RuleOutcome       string            `json:"rule_outcome"`
		LatestHistogram   *struct {
			TimestampMs int64    `json:"timestamp_ms"`
			Schema      int32    `json:"schema"`
			Count       string   `json:"count"`
			Sum         string   `json:"sum"`
			Buckets     [][4]any `json:"buckets"`
		} `json:"latest_histogram"`
		LatestExemplar *struct {
			Labels      map[string]string `json:"labels"`
			Value       string            `json:"value"`
			TimestampMs int64             `json:"timestamp_ms"`
		} `json:"latest_exemplar"`
	} `json:"items"`
}

func TestAlloyNativeHistogramsAndExemplarsE2E(t *testing.T) {
	alloyBin := requireAlloyBinary(t)
	root := repoRootDir(t)
	cardiscopeBin := buildCardiscopeBinary(t, root)

	createdAt := time.Now().Add(-10 * time.Second)
	var scrapeCount atomic.Uint64
	scrapeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tick := scrapeCount.Add(1)
		w.Header().Set("Content-Type", "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited")
		_, _ = w.Write(deterministicPrometheusProtoPayload(tick, createdAt, time.Now()))
	}))
	t.Cleanup(scrapeSrv.Close)
	scrapeAddr := strings.TrimPrefix(scrapeSrv.URL, "http://")

	scratchParent := t.TempDir()
	cardiscopeAddr := freeLoopbackAddr(t)
	cardiscopeURL := "http://" + cardiscopeAddr
	cardiscopeCmd := exec.Command(cardiscopeBin, "-listen", cardiscopeAddr, "-log-level", "warn")
	cardiscopeCmd.Env = append(os.Environ(), "TMPDIR="+scratchParent)
	cardiscopeLogs := &syncBuffer{}
	cardiscopeCmd.Stdout = cardiscopeLogs
	cardiscopeCmd.Stderr = cardiscopeLogs
	if err := cardiscopeCmd.Start(); err != nil {
		t.Fatalf("start cardiscope: %v", err)
	}
	cardiscopeDone := make(chan error, 1)
	go func() {
		cardiscopeDone <- cardiscopeCmd.Wait()
	}()
	var cardiscopeStopped atomic.Bool
	t.Cleanup(func() {
		if cardiscopeStopped.Load() || cardiscopeCmd.Process == nil {
			return
		}
		_ = cardiscopeCmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-cardiscopeDone:
		case <-time.After(5 * time.Second):
			_ = cardiscopeCmd.Process.Kill()
			<-cardiscopeDone
		}
	})

	dumpLogs := func() string {
		return fmt.Sprintf("=== cardiscope logs ===\n%s", cardiscopeLogs.String())
	}
	waitHTTP200(t, cardiscopeURL+"/healthz", 10*time.Second, dumpLogs)

	alloyAddr := freeLoopbackAddr(t)
	alloyURL := "http://" + alloyAddr
	workDir := t.TempDir()
	cfgPath := filepath.Join(workDir, "nh.alloy")
	storageDir := filepath.Join(workDir, "alloy-data")
	alloyCfg := renderAlloyNativeHistogramConfig(scrapeAddr, cardiscopeAddr)
	assertAlloyFmtZeroDiff(t, alloyBin, alloyCfg)
	assertAlloyValidate(t, alloyBin, alloyCfg, "--stability.level=experimental")
	if err := os.WriteFile(cfgPath, []byte(alloyCfg), 0o600); err != nil {
		t.Fatalf("write alloy config: %v", err)
	}

	alloyCmd := exec.Command(alloyBin,
		"run",
		"--stability.level=experimental",
		"--disable-reporting",
		"--server.http.listen-addr="+alloyAddr,
		"--server.http.memory-addr=alloy.internal:0",
		"--storage.path="+storageDir,
		cfgPath,
	)
	alloyLogs := &syncBuffer{}
	alloyCmd.Stdout = alloyLogs
	alloyCmd.Stderr = alloyLogs
	if err := alloyCmd.Start(); err != nil {
		t.Fatalf("start alloy: %v", err)
	}
	alloyDone := make(chan error, 1)
	go func() {
		alloyDone <- alloyCmd.Wait()
	}()
	var alloyStopped atomic.Bool
	stopAlloy := func() {
		if alloyStopped.Swap(true) || alloyCmd.Process == nil {
			return
		}
		_ = alloyCmd.Process.Signal(syscall.SIGINT)
		select {
		case <-alloyDone:
		case <-time.After(5 * time.Second):
			_ = alloyCmd.Process.Kill()
			<-alloyDone
		}
	}
	t.Cleanup(stopAlloy)

	dumpAllLogs := func() string {
		return fmt.Sprintf("=== cardiscope logs ===\n%s\n=== alloy logs ===\n%s", cardiscopeLogs.String(), alloyLogs.String())
	}
	waitHTTP200(t, alloyURL+"/-/ready", 15*time.Second, dumpAllLogs)

	client := &http.Client{Timeout: 5 * time.Second}

	// Wait deterministically for >= 2 scrapes and both native histogram rate/quantile
	// evaluation and exemplar round-trip into cardiscope.
	waitUntilCondition(t, 25*time.Second, "native histograms and exemplars ingested from Alloy", func() (bool, string) {
		if sc := scrapeCount.Load(); sc < 3 {
			return false, fmt.Sprintf("scrapes=%d", sc)
		}
		now := time.Now().UTC()
		var qResp promVectorEnvelope
		form := url.Values{
			"query": {"histogram_quantile(0.95, rate(cardiscope_e2e_request_duration_seconds[5m]))"},
			"time":  {strconv.FormatInt(now.Unix(), 10)},
		}
		req, err := http.NewRequest(http.MethodPost, cardiscopeURL+"/api/v1/prom/api/v1/query", strings.NewReader(form.Encode()))
		if err != nil {
			return false, err.Error()
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp, err := client.Do(req)
		if err != nil {
			return false, err.Error()
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &qResp) != nil {
			return false, fmt.Sprintf("query status=%d body=%s", resp.StatusCode, string(raw))
		}
		if len(qResp.Data.Result) != 2 {
			return false, fmt.Sprintf("quantile result len=%d", len(qResp.Data.Result))
		}

		var exResp promExemplarsEnvelope
		exForm := url.Values{
			"query": {`{__name__=~"cardiscope_e2e_request_duration_seconds|cardiscope_e2e_requests_total"}`},
			"start": {strconv.FormatInt(now.Add(-5*time.Minute).Unix(), 10)},
			"end":   {strconv.FormatInt(now.Add(5*time.Second).Unix(), 10)},
		}
		exReq, _ := http.NewRequest(http.MethodPost, cardiscopeURL+"/api/v1/prom/api/v1/query_exemplars", strings.NewReader(exForm.Encode()))
		exReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		exHTTP, err := client.Do(exReq)
		if err != nil {
			return false, err.Error()
		}
		exRaw, _ := io.ReadAll(exHTTP.Body)
		_ = exHTTP.Body.Close()
		if exHTTP.StatusCode != http.StatusOK || json.Unmarshal(exRaw, &exResp) != nil {
			return false, fmt.Sprintf("exemplars status=%d", exHTTP.StatusCode)
		}
		var foundHistEx, foundCounterEx bool
		for _, s := range exResp.Data {
			for _, ex := range s.Exemplars {
				switch ex.Labels["trace_id"] {
				case "e2e-trace-1":
					foundHistEx = true
				case "e2e-counter-1":
					foundCounterEx = true
				}
			}
		}
		if foundHistEx && foundCounterEx {
			return true, "ok"
		}
		return false, fmt.Sprintf("waiting for exemplars (series=%d hist=%v counter=%v)", len(exResp.Data), foundHistEx, foundCounterEx)
	}, dumpAllLogs)

	// Configure relabel rules via PUT /rules to exercise rule_mode=before vs rule_mode=after.
	rulesPayload := map[string]any{
		"schema_version": 1,
		"rules": []map[string]any{
			{
				"id":         "r-drop-nh-debug-shard",
				"kind":       "drop_metric_label",
				"enabled":    true,
				"comment":    "Drop debug_shard label on native histogram",
				"metric":     "cardiscope_e2e_request_duration_seconds",
				"match_type": "exact",
				"label":      "debug_shard",
			},
			{
				"id":         "r-drop-debug-counter",
				"kind":       "drop_metric",
				"enabled":    true,
				"comment":    "Drop debug counter",
				"metric":     "cardiscope_e2e_debug_counter_total",
				"match_type": "exact",
			},
		},
	}
	mustPutRules(t, client, cardiscopeURL, rulesPayload)

	queryNow := time.Now().UTC()
	startParam := strconv.FormatInt(queryNow.Add(-2*time.Minute).Unix(), 10)
	endParam := strconv.FormatInt(queryNow.Add(5*time.Second).Unix(), 10)

	// 1. POST /prom/api/v1/query_range with rule_mode=before and rule_mode=after.
	for _, tc := range []struct {
		mode           string
		wantDebugShard bool
		wantDebugCount int
	}{
		{mode: "before", wantDebugShard: true, wantDebugCount: 1},
		{mode: "after", wantDebugShard: false, wantDebugCount: 0},
	} {
		var nhMat promMatrixEnvelope
		mustDoPromForm(t, client, cardiscopeURL+"/api/v1/prom/api/v1/query_range", url.Values{
			"query":     {"cardiscope_e2e_request_duration_seconds"},
			"start":     {startParam},
			"end":       {endParam},
			"step":      {"5s"},
			"rule_mode": {tc.mode},
		}, &nhMat)
		if nhMat.Status != "success" || nhMat.Data.ResultType != "matrix" {
			t.Fatalf("query_range(%s) header = %s/%s", tc.mode, nhMat.Status, nhMat.Data.ResultType)
		}
		if len(nhMat.Data.Result) != 2 {
			t.Fatalf("query_range(%s) histogram result len = %d, want 2", tc.mode, len(nhMat.Data.Result))
		}
		for _, s := range nhMat.Data.Result {
			_, hasShard := s.Metric["debug_shard"]
			if hasShard != tc.wantDebugShard {
				t.Fatalf("query_range(%s) debug_shard present=%v want=%v (metric=%v)", tc.mode, hasShard, tc.wantDebugShard, s.Metric)
			}
			if len(s.Histograms) == 0 {
				t.Fatalf("query_range(%s) expected native histogram points, got 0 (metric=%v)", tc.mode, s.Metric)
			}
		}

		var dbgMat promMatrixEnvelope
		mustDoPromForm(t, client, cardiscopeURL+"/api/v1/prom/api/v1/query_range", url.Values{
			"query":     {"cardiscope_e2e_debug_counter_total"},
			"start":     {startParam},
			"end":       {endParam},
			"step":      {"5s"},
			"rule_mode": {tc.mode},
		}, &dbgMat)
		if len(dbgMat.Data.Result) != tc.wantDebugCount {
			t.Fatalf("query_range(%s) debug counter series len = %d, want %d", tc.mode, len(dbgMat.Data.Result), tc.wantDebugCount)
		}
	}

	// 2. histogram_quantile(0.95, rate(...[5m])) on both /query and /query_range.
	for _, tc := range []struct {
		mode           string
		wantDebugShard bool
	}{
		{mode: "before", wantDebugShard: true},
		{mode: "after", wantDebugShard: false},
	} {
		var qVec promVectorEnvelope
		mustDoPromForm(t, client, cardiscopeURL+"/api/v1/prom/api/v1/query", url.Values{
			"query":     {"histogram_quantile(0.95, rate(cardiscope_e2e_request_duration_seconds[5m]))"},
			"time":      {strconv.FormatInt(queryNow.Unix(), 10)},
			"rule_mode": {tc.mode},
		}, &qVec)
		if qVec.Status != "success" || qVec.Data.ResultType != "vector" || len(qVec.Data.Result) != 2 {
			t.Fatalf("histogram_quantile query(%s) unexpected: status=%s type=%s len=%d", tc.mode, qVec.Status, qVec.Data.ResultType, len(qVec.Data.Result))
		}
		for _, item := range qVec.Data.Result {
			_, hasShard := item.Metric["debug_shard"]
			if hasShard != tc.wantDebugShard {
				t.Fatalf("histogram_quantile query(%s) debug_shard present=%v want=%v (metric=%v)", tc.mode, hasShard, tc.wantDebugShard, item.Metric)
			}
			if len(item.Value) != 2 {
				t.Fatalf("histogram_quantile(%s) value len=%d, want 2", tc.mode, len(item.Value))
			}
			valStr, ok := item.Value[1].(string)
			if !ok {
				t.Fatalf("histogram_quantile(%s) value[1] not string: %T", tc.mode, item.Value[1])
			}
			val, err := strconv.ParseFloat(valStr, 64)
			if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val < 0.5 || val > 1.0 {
				t.Fatalf("histogram_quantile(%s) = %q (parsed=%v err=%v), want finite in [0.5, 1.0]", tc.mode, valStr, val, err)
			}
		}

		var qMat promMatrixEnvelope
		mustDoPromForm(t, client, cardiscopeURL+"/api/v1/prom/api/v1/query_range", url.Values{
			"query":     {"histogram_quantile(0.95, rate(cardiscope_e2e_request_duration_seconds[5m]))"},
			"start":     {startParam},
			"end":       {endParam},
			"step":      {"5s"},
			"rule_mode": {tc.mode},
		}, &qMat)
		if qMat.Status != "success" || qMat.Data.ResultType != "matrix" || len(qMat.Data.Result) != 2 {
			t.Fatalf("histogram_quantile query_range(%s) unexpected: status=%s type=%s len=%d", tc.mode, qMat.Status, qMat.Data.ResultType, len(qMat.Data.Result))
		}
		for _, s := range qMat.Data.Result {
			if len(s.Values) == 0 {
				t.Fatalf("histogram_quantile query_range(%s) expected float samples, got 0", tc.mode)
			}
		}
	}

	// 3. POST /prom/api/v1/query_exemplars verifies trace_id="e2e-trace-1" and counter exemplar.
	for _, tc := range []struct {
		mode           string
		wantDebugShard bool
	}{
		{mode: "before", wantDebugShard: true},
		{mode: "after", wantDebugShard: false},
	} {
		var exResp promExemplarsEnvelope
		mustDoPromForm(t, client, cardiscopeURL+"/api/v1/prom/api/v1/query_exemplars", url.Values{
			"query":     {"cardiscope_e2e_request_duration_seconds"},
			"start":     {startParam},
			"end":       {endParam},
			"rule_mode": {tc.mode},
		}, &exResp)
		foundTrace1 := false
		for _, s := range exResp.Data {
			_, hasShard := s.SeriesLabels["debug_shard"]
			if hasShard != tc.wantDebugShard {
				t.Fatalf("query_exemplars(%s) debug_shard present=%v want=%v (labels=%v)", tc.mode, hasShard, tc.wantDebugShard, s.SeriesLabels)
			}
			for _, ex := range s.Exemplars {
				if ex.Labels["trace_id"] == "e2e-trace-1" {
					foundTrace1 = true
				}
			}
		}
		if !foundTrace1 {
			t.Fatalf("query_exemplars(%s) missing trace_id=e2e-trace-1 in %+v", tc.mode, exResp.Data)
		}
	}

	var ctrExResp promExemplarsEnvelope
	mustDoPromForm(t, client, cardiscopeURL+"/api/v1/prom/api/v1/query_exemplars", url.Values{
		"query": {"cardiscope_e2e_requests_total"},
		"start": {startParam},
		"end":   {endParam},
	}, &ctrExResp)
	foundCounterEx := false
	for _, s := range ctrExResp.Data {
		for _, ex := range s.Exemplars {
			if ex.Labels["trace_id"] == "e2e-counter-1" {
				foundCounterEx = true
			}
		}
	}
	if !foundCounterEx {
		t.Fatalf("query_exemplars missing counter exemplar trace_id=e2e-counter-1 in %+v", ctrExResp.Data)
	}

	// 4. POST /api/v1/history/series verifies latest_histogram, latest_exemplar, active_in_catalogue.
	for _, tc := range []struct {
		mode           string
		wantDebugShard bool
	}{
		{mode: "before", wantDebugShard: true},
		{mode: "after", wantDebugShard: false},
	} {
		var hsResp historySeriesEnvelope
		mustDoJSON(t, client, http.MethodPost, cardiscopeURL+"/api/v1/history/series", map[string]any{
			"metric":    "cardiscope_e2e_request_duration_seconds",
			"rule_mode": tc.mode,
			"page":      1,
			"limit":     50,
		}, &hsResp)
		if hsResp.Total != 2 || len(hsResp.Items) != 2 {
			t.Fatalf("history/series(%s) total=%d items=%d, want 2/2", tc.mode, hsResp.Total, len(hsResp.Items))
		}
		foundHistExemplar := false
		for _, item := range hsResp.Items {
			_, hasShard := item.Labels["debug_shard"]
			if hasShard != tc.wantDebugShard {
				t.Fatalf("history/series(%s) debug_shard present=%v want=%v (labels=%v)", tc.mode, hasShard, tc.wantDebugShard, item.Labels)
			}
			if !item.ActiveInCatalogue {
				t.Fatalf("history/series(%s) expected active_in_catalogue=true, got false for %v", tc.mode, item.Labels)
			}
			if item.RuleOutcome != "mutated" {
				t.Fatalf("history/series(%s) expected rule_outcome=mutated, got %q for %v", tc.mode, item.RuleOutcome, item.Labels)
			}
			if item.LatestHistogram == nil || item.LatestHistogram.Schema != 0 || len(item.LatestHistogram.Buckets) == 0 {
				t.Fatalf("history/series(%s) expected populated latest_histogram with schema=0 and buckets, got %+v", tc.mode, item.LatestHistogram)
			}
			// Upstream Prometheus ProtobufParser (v0.316.0, vendored by Alloy v1.22.0)
			// resets exemplarPos at MetricFamily boundaries, so the first native
			// histogram series in the family (method="GET") carries the scraped exemplar.
			if item.Labels["method"] == "GET" {
				if item.LatestExemplar == nil || item.LatestExemplar.Labels["trace_id"] != "e2e-trace-1" {
					t.Fatalf("history/series(%s) expected latest_exemplar trace_id=e2e-trace-1 on GET series, got %+v", tc.mode, item.LatestExemplar)
				}
				foundHistExemplar = true
			}
		}
		if !foundHistExemplar {
			t.Fatalf("history/series(%s) missing GET series with latest_exemplar", tc.mode)
		}
	}

	var ctrHS historySeriesEnvelope
	mustDoJSON(t, client, http.MethodPost, cardiscopeURL+"/api/v1/history/series", map[string]any{
		"metric":    "cardiscope_e2e_requests_total",
		"rule_mode": "before",
		"page":      1,
		"limit":     50,
	}, &ctrHS)
	if ctrHS.Total != 1 || len(ctrHS.Items) != 1 || ctrHS.Items[0].LatestExemplar == nil || ctrHS.Items[0].LatestExemplar.Labels["trace_id"] != "e2e-counter-1" {
		t.Fatalf("history/series counter expected latest_exemplar trace_id=e2e-counter-1, got %+v", ctrHS.Items)
	}

	// Confirm scratch run-* directory exists while cardiscope is running.
	uidDir := filepath.Join(scratchParent, fmt.Sprintf("cardiscope-uid-%d", os.Geteuid()))
	entriesBefore, err := os.ReadDir(uidDir)
	if err != nil {
		t.Fatalf("read scratch dir %s while running: %v", uidDir, err)
	}
	runDirCountBefore := 0
	for _, e := range entriesBefore {
		if strings.HasPrefix(e.Name(), "run-") {
			runDirCountBefore++
		}
	}
	if runDirCountBefore == 0 {
		t.Fatalf("expected at least one run-* scratch directory in %s while running, found %v", uidDir, entriesBefore)
	}

	// Stop Alloy cleanly before shutting down cardiscope with SIGTERM.
	stopAlloy()

	if err := cardiscopeCmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM to cardiscope: %v", err)
	}
	select {
	case waitErr := <-cardiscopeDone:
		cardiscopeStopped.Store(true)
		if waitErr != nil {
			t.Fatalf("cardiscope clean SIGTERM exit failed: %v\n%s", waitErr, dumpLogs())
		}
	case <-time.After(10 * time.Second):
		_ = cardiscopeCmd.Process.Kill()
		<-cardiscopeDone
		cardiscopeStopped.Store(true)
		t.Fatalf("timed out waiting for cardiscope SIGTERM shutdown\n%s", dumpLogs())
	}

	// Verify clean SIGTERM shutdown wiped all run-* scratch directories.
	entriesAfter, err := os.ReadDir(uidDir)
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("read scratch dir %s after SIGTERM: %v", uidDir, err)
	}
	for _, e := range entriesAfter {
		if strings.HasPrefix(e.Name(), "run-") {
			t.Fatalf("expected scratch run-* directory to be wiped on SIGTERM, still found %s in %s", e.Name(), uidDir)
		}
	}
}

func TestAlloyForwardEnforceE2E(t *testing.T) {
	alloyBin := requireAlloyBinary(t)
	repoRoot := repoRootDir(t)
	cardiscopeBin := buildCardiscopeBinary(t, repoRoot)

	// Synthetic target exporter emitting one kept metric (with a label to drop)
	// and one metric to drop completely.
	var scrapeCount atomic.Int64
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := scrapeCount.Add(1)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = fmt.Fprintf(w, "# TYPE e2e_keep_total counter\n")
		_, _ = fmt.Fprintf(w, "e2e_keep_total{env=\"prod\",noisy_pod=\"pod-%d\"} %d\n", n%3, n)
		_, _ = fmt.Fprintf(w, "# TYPE e2e_drop_total counter\n")
		_, _ = fmt.Fprintf(w, "e2e_drop_total{env=\"prod\"} %d\n", n)
	}))
	defer targetSrv.Close()

	// Mock downstream PRW 2.0 receiver with injectable transient 503 failure.
	var (
		dsMu            sync.Mutex
		dsFailRemaining atomic.Int32
		dsTotalReqs     atomic.Int32
		dsKeptSeen      bool
		dsDropSeen      bool
		dsNoisyLblSeen  bool
		dsPostFailOK    atomic.Int32
		dsInFailPhase   atomic.Bool
	)
	downstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dsTotalReqs.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if dsFailRemaining.Add(-1) >= 0 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		raw, err := snappy.Decode(nil, body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		dec, err := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeNone, ingest.DecodeOptions{RetainSamples: true})
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		dsMu.Lock()
		for _, s := range dec.Batch.Series {
			var name string
			for _, lp := range s.Labels {
				if lp.Name == "__name__" {
					name = lp.Value
				}
				if lp.Name == "noisy_pod" {
					dsNoisyLblSeen = true
				}
			}
			if name == "e2e_keep_total" {
				dsKeptSeen = true
			}
			if name == "e2e_drop_total" {
				dsDropSeen = true
			}
		}
		dsMu.Unlock()

		if dsInFailPhase.Load() {
			dsPostFailOK.Add(1)
		}
		w.Header().Set(pipeline.HeaderSamplesWritten, strconv.Itoa(len(dec.Batch.FloatSamples)))
		w.Header().Set(pipeline.HeaderHistogramsWritten, strconv.Itoa(len(dec.Batch.Histograms)))
		w.Header().Set(pipeline.HeaderExemplarsWritten, strconv.Itoa(len(dec.Batch.Exemplars)))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer downstreamSrv.Close()

	cardiscopeAddr := freeLoopbackAddr(t)
	cardiscopeURL := "http://" + cardiscopeAddr
	cardiscopeCmd := exec.Command(cardiscopeBin,
		"-listen", cardiscopeAddr,
		"-history-retention", "0s",
		"-forward-url", downstreamSrv.URL,
	)
	cardiscopeLogs := startManagedProcess(t, "cardiscope", cardiscopeCmd)
	waitHTTP200(t, cardiscopeURL+"/readyz", 10*time.Second, cardiscopeLogs.String)

	targetParsed, err := url.Parse(targetSrv.URL)
	if err != nil {
		t.Fatalf("parse target URL: %v", err)
	}
	alloyDir := t.TempDir()
	alloyCfgPath := filepath.Join(alloyDir, "config.alloy")
	alloyCfg := fmt.Sprintf(`prometheus.scrape "target" {
  targets = [
    {"__address__" = %q},
  ]
  scrape_interval = "1s"
  scrape_timeout  = "500ms"
  forward_to      = [prometheus.remote_write.cardiscope.receiver]
}

prometheus.remote_write "cardiscope" {
  endpoint {
    url              = %q
    protobuf_message = "io.prometheus.write.v2.Request"
    queue_config {
      max_backoff = "500ms"
      min_backoff = "100ms"
    }
  }
}
`, targetParsed.Host, cardiscopeURL+"/api/v1/write")
	if err := os.WriteFile(alloyCfgPath, []byte(alloyCfg), 0o600); err != nil {
		t.Fatalf("write alloy config: %v", err)
	}

	alloyAddr := freeLoopbackAddr(t)
	alloyCmd := exec.Command(alloyBin, "run",
		"--stability.level=experimental",
		"--server.http.listen-addr", alloyAddr,
		"--storage.path", filepath.Join(alloyDir, "data"),
		"--disable-reporting",
		alloyCfgPath,
	)
	alloyLogs := startManagedProcess(t, "alloy", alloyCmd)

	client := &http.Client{Timeout: 5 * time.Second}

	// Phase A: default enforce_forwarding=false captures metrics in cardiscope with ZERO egress.
	deadline := time.Now().Add(20 * time.Second)
	capturedMetrics := 0
	for time.Now().Before(deadline) {
		resp, reqErr := client.Get(cardiscopeURL + "/api/v1/summary")
		if reqErr == nil {
			var sum struct {
				Ingest struct {
					MetricCount int `json:"metric_count"`
				} `json:"ingest"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&sum)
			resp.Body.Close()
			capturedMetrics = sum.Ingest.MetricCount
			if capturedMetrics >= 2 {
				break
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	if capturedMetrics < 2 {
		t.Fatalf("cardiscope captured %d metrics, want >= 2\ncardiscope logs:\n%s\nalloy logs:\n%s",
			capturedMetrics, cardiscopeLogs.String(), alloyLogs.String())
	}
	if dsTotalReqs.Load() != 0 {
		t.Fatalf("expected 0 downstream requests while enforce_forwarding=false, got %d", dsTotalReqs.Load())
	}

	// Phase B: install drop_metric (e2e_drop_total) + drop_label (noisy_pod) and enable enforce_forwarding.
	rulePayload := `{"schema_version":1,"rules":[` +
		`{"id":"r-drop","kind":"drop_metric","enabled":true,"metric":"e2e_drop_total","match_type":"exact"},` +
		`{"id":"r-lbl","kind":"drop_label","enabled":true,"regex":"noisy_pod"}` +
		`]}`
	mustPutRules(t, client, cardiscopeURL, json.RawMessage(rulePayload))

	reqPatch, _ := http.NewRequest(http.MethodPatch, cardiscopeURL+"/api/v1/workspace", strings.NewReader(`{"enforce_forwarding":true}`))
	reqPatch.Header.Set("Content-Type", "application/json")
	reqPatch.Header.Set("X-Cardiscope-CSRF", "1")
	respPatch, err := client.Do(reqPatch)
	if err != nil || respPatch.StatusCode != http.StatusOK {
		t.Fatalf("PATCH enforce_forwarding failed: resp=%v err=%v", respPatch, err)
	}
	respPatch.Body.Close()

	// Wait until downstream receives filtered e2e_keep_total without e2e_drop_total or noisy_pod.
	deadline = time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		dsMu.Lock()
		seen := dsKeptSeen
		dsMu.Unlock()
		if seen {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	dsMu.Lock()
	kept, dropped, noisy := dsKeptSeen, dsDropSeen, dsNoisyLblSeen
	dsMu.Unlock()
	if !kept {
		t.Fatalf("downstream never received e2e_keep_total\ncardiscope logs:\n%s\nalloy logs:\n%s", cardiscopeLogs.String(), alloyLogs.String())
	}
	if dropped {
		t.Fatal("downstream received e2e_drop_total which should have been dropped in flight")
	}
	if noisy {
		t.Fatal("downstream received noisy_pod label which should have been stripped in flight")
	}

	// Phase C: inject transient 503 downstream failure and verify Alloy WAL retries & recovery.
	dsFailRemaining.Store(2)
	dsInFailPhase.Store(true)
	deadline = time.Now().Add(20 * time.Second)
	var rejectedBatches uint64
	for time.Now().Before(deadline) {
		resp, reqErr := client.Get(cardiscopeURL + "/api/v1/summary")
		if reqErr == nil {
			var sum struct {
				Ingest struct {
					DownstreamRejectedBatches uint64 `json:"downstream_rejected_batches"`
				} `json:"ingest"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&sum)
			resp.Body.Close()
			rejectedBatches = sum.Ingest.DownstreamRejectedBatches
		}
		if rejectedBatches >= 1 && dsPostFailOK.Load() >= 1 {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if rejectedBatches < 1 || dsPostFailOK.Load() < 1 {
		t.Fatalf("transient 503 recovery failed: rejectedBatches=%d postFailOK=%d\ncardiscope logs:\n%s",
			rejectedBatches, dsPostFailOK.Load(), cardiscopeLogs.String())
	}
}
