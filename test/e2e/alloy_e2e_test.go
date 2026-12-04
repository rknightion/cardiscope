// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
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
	mustDoJSON(t, client, http.MethodGet, baseURL+"/api/v1/sessions/default/metrics?limit=200", nil, &resp)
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
	mustDoJSON(t, client, http.MethodGet, baseURL+"/api/v1/sessions/default/labels?limit=200", nil, &resp)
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
		mustDoJSON(t, client, http.MethodGet, cardiscopeURL+"/api/v1/sessions/default/summary", nil, &sum)
		return sum.Ingest.CapturedSeries == expectedBaselineSeriesCount && sum.Ingest.MetricCount == 9,
			fmt.Sprintf("captured=%d metrics=%d", sum.Ingest.CapturedSeries, sum.Ingest.MetricCount)
	}, dumpAllLogs)

	// Configure multi-kind ruleset covering drop_metric, drop_series, drop_metric_label, drop_label, replace.
	mustDoJSON(t, client, http.MethodPut, cardiscopeURL+"/api/v1/sessions/default/rules", e2eRulesPayload(), nil)

	var preReloadSummary apiSummaryResponse
	mustDoJSON(t, client, http.MethodGet, cardiscopeURL+"/api/v1/sessions/default/summary", nil, &preReloadSummary)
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
	emitURL := cardiscopeURL + "/api/v1/sessions/default/emit/alloy?forward_to=prometheus.remote_write.target.receiver&component_label=cardiscope_preview"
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

	// Clear rules and purge cardiscope, then verify post-reload relabelled scrapes match predictions.
	emptyRules := map[string]any{"schema_version": 1, "rules": []any{}}
	mustDoJSON(t, client, http.MethodPut, cardiscopeURL+"/api/v1/sessions/default/rules", emptyRules, nil)
	mustDoJSON(t, client, http.MethodPost, cardiscopeURL+"/api/v1/sessions/default/purge", nil, nil)

	scrapesAtPurge := scrapeCount.Load()
	verifyPostReloadMatch := func() (bool, string) {
		cur := scrapeCount.Load()
		if cur < scrapesAtPurge+2 {
			return false, fmt.Sprintf("scrapes=%d target=%d", cur, scrapesAtPurge+2)
		}
		var sum apiSummaryResponse
		mustDoJSON(t, client, http.MethodGet, cardiscopeURL+"/api/v1/sessions/default/summary", nil, &sum)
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
