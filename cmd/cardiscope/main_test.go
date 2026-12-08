// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/api"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/web"
	"github.com/rknightion/cardiscope/internal/workspace"
)

func envMap(m map[string]string) func(string) string {
	return func(k string) string {
		return m[k]
	}
}

func makeMinimalPRW2Snappy() []byte {
	var raw []byte
	for _, sym := range []string{"", "__name__", "demo_e2e_total"} {
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, sym)
	}
	var packed []byte
	packed = protowire.AppendVarint(packed, 1)
	packed = protowire.AppendVarint(packed, 2)

	var sb []byte
	sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
	sb = protowire.AppendFixed64(sb, math.Float64bits(42))
	sb = protowire.AppendTag(sb, 2, protowire.VarintType)
	sb = protowire.AppendVarint(sb, 1700000000000)

	var tsb []byte
	tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, packed)
	tsb = protowire.AppendTag(tsb, 2, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, sb)

	raw = protowire.AppendTag(raw, 5, protowire.BytesType)
	raw = protowire.AppendBytes(raw, tsb)
	return snappy.Encode(nil, raw)
}

func TestRunVersionFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), []string{"-version"}, envMap(nil), &stdout, &stderr); err != nil {
		t.Fatalf("run(-version) error = %v", err)
	}
	if strings.TrimSpace(stdout.String()) == "" {
		t.Error("expected version output on stdout")
	}
}

func TestRunFailClosedStartup(t *testing.T) {
	validToken := strings.Repeat("z", config.MinAuthTokenBytes)
	shortToken := strings.Repeat("s", config.MinAuthTokenBytes-1)
	tokFile := filepath.Join(t.TempDir(), "admin.tok")
	if err := os.WriteFile(tokFile, []byte(validToken+"\n"), 0o600); err != nil {
		t.Fatalf("write temp token file: %v", err)
	}

	cases := []struct {
		name   string
		args   []string
		env    map[string]string
		noEcho string
	}{
		{"non-loopback 0.0.0.0 without opt-in or auth", []string{"-listen", "0.0.0.0:0"}, nil, ""},
		{"empty host wildcard without opt-in or auth", []string{"-listen", ":0"}, nil, ""},
		{"short CARDISCOPE_AUTH_TOKEN rejected", []string{"-listen", "127.0.0.1:0"}, map[string]string{"CARDISCOPE_AUTH_TOKEN": shortToken}, shortToken},
		{"missing auth-token-file rejected", []string{"-listen", "127.0.0.1:0", "-auth-token-file", filepath.Join(t.TempDir(), "missing")}, nil, ""},
		{"conflict file and env auth token", []string{"-listen", "127.0.0.1:0", "-auth-token-file", tokFile}, map[string]string{"CARDISCOPE_AUTH_TOKEN": validToken}, validToken},
		{"conflict allow-unauthenticated and env auth token", []string{"-listen", "127.0.0.1:0", "-allow-unauthenticated"}, map[string]string{"CARDISCOPE_AUTH_TOKEN": validToken}, validToken},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run(context.Background(), tc.args, envMap(tc.env), &stdout, &stderr)
			if err == nil {
				t.Fatalf("run(%v) succeeded, want fail-closed error", tc.args)
			}
			if tc.noEcho != "" && strings.Contains(err.Error(), tc.noEcho) {
				t.Errorf("error echoed token: %v", err)
			}
		})
	}
}

func TestRunLoopbackBannerHostGuardIngestAndDrain503(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr bytes.Buffer

	go func() {
		errCh <- runServer(
			ctx,
			[]string{"-listen", "127.0.0.1:0", "-shutdown-drain-delay", "300ms"},
			envMap(nil),
			&stdout,
			&stderr,
			func(addr string) { addrCh <- addr },
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("server exited early: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server to bind")
	}

	client := &http.Client{Timeout: 2 * time.Second}
	baseURL := "http://" + boundAddr

	// 1. Disallowed Host on / and /api/v1/write returns 403 WITH security headers.
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/"},
		{http.MethodPost, "/api/v1/write"},
	} {
		req, err := http.NewRequestWithContext(context.Background(), tc.method, baseURL+tc.path, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Host = "evil.example.com:8080"
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s error = %v", tc.method, tc.path, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("%s %s disallowed Host status = %d, want 403", tc.method, tc.path, resp.StatusCode)
		}
		if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
			t.Errorf("%s %s missing X-Content-Type-Options header, got %q", tc.method, tc.path, got)
		}
		if got := resp.Header.Get("X-Frame-Options"); got != "DENY" {
			t.Errorf("%s %s missing X-Frame-Options header, got %q", tc.method, tc.path, got)
		}
	}

	// 2. /healthz and /readyz are exempt from HostGuard and carry security headers.
	for _, tc := range []struct {
		path   string
		status string
	}{
		{"/healthz", "ok"},
		{"/readyz", "ready"},
	} {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+tc.path, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Host = "probe.example.com:8080"
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET %s error = %v", tc.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", tc.path, resp.StatusCode)
		}
		if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
			t.Errorf("GET %s missing X-Content-Type-Options, got %q", tc.path, got)
		}
		var payload map[string]string
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatalf("decode %s JSON: %v", tc.path, err)
		}
		if payload["status"] != tc.status {
			t.Errorf("GET %s status field = %q, want %q", tc.path, payload["status"], tc.status)
		}
	}

	// 3. Valid PRW 2.0 write on loopback Host succeeds with 204 and Written headers.
	writeReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makeMinimalPRW2Snappy()))
	if err != nil {
		t.Fatalf("new write request: %v", err)
	}
	writeReq.Header.Set("Content-Type", ingest.ContentTypePRW2)
	writeReq.Header.Set("Content-Encoding", "snappy")
	writeResp, err := client.Do(writeReq)
	if err != nil {
		t.Fatalf("POST /api/v1/write error = %v", err)
	}
	_, _ = io.Copy(io.Discard, writeResp.Body)
	writeResp.Body.Close()

	if writeResp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST /api/v1/write status = %d, want 204", writeResp.StatusCode)
	}
	if got := writeResp.Header.Get(ingest.HeaderSamplesWritten); got != "1" {
		t.Errorf("Samples-Written = %q, want 1", got)
	}

	// 4. Trigger shutdown signal and confirm /readyz and /api/v1/write immediately return 503 during drain.
	cancel()

	var readyzDraining, writeDraining bool
	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) && (!readyzDraining || !writeDraining) {
		if !readyzDraining {
			resp, err := client.Get(baseURL + "/readyz")
			if err == nil {
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(string(body), `"draining"`) {
					readyzDraining = true
				}
			}
		}
		if !writeDraining {
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makeMinimalPRW2Snappy()))
			req.Header.Set("Content-Type", ingest.ContentTypePRW2)
			req.Header.Set("Content-Encoding", "snappy")
			resp, err := client.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusServiceUnavailable && resp.Header.Get("Retry-After") == "5" && resp.Header.Get(ingest.HeaderSamplesWritten) == "" {
					writeDraining = true
				}
			}
		}
		if !readyzDraining || !writeDraining {
			time.Sleep(10 * time.Millisecond)
		}
	}

	if !readyzDraining {
		t.Error("/readyz did not transition to 503 draining during -shutdown-drain-delay")
	}
	if !writeDraining {
		t.Error("/api/v1/write did not transition to 503 with Retry-After: 5 during -shutdown-drain-delay")
	}

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("server shutdown error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server graceful shutdown")
	}

	// 5. Verify loopback startup banner on stdout and JSON log on stderr.
	banner := stdout.String()
	if !strings.Contains(banner, "http://"+boundAddr) {
		t.Errorf("stdout banner missing bound URL %q: %q", boundAddr, banner)
	}
	if !strings.Contains(banner, "prometheus.remote_write") || !strings.Contains(banner, "io.prometheus.write.v2.Request") {
		t.Errorf("stdout banner missing Alloy snippet: %q", banner)
	}
	if !strings.Contains(stderr.String(), "cardiscope listening") {
		t.Errorf("stderr missing startup log: %q", stderr.String())
	}
}

func makeMultiSeriesPRW2Snappy() []byte {
	// Symbols: 0="", 1="__name__", 2="app_requests_total", 3="pod", 4="web-1",
	// 5="web-2", 6="http/slash?a#b%c", 7="instance", 8="192.0.2.42:9100"
	syms := []string{
		"",
		"__name__",
		"app_requests_total",
		"pod",
		"web-1",
		"web-2",
		"http/slash?a#b%c",
		"instance",
		"192.0.2.42:9100",
	}
	var raw []byte
	for _, sym := range syms {
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, sym)
	}

	appendTS := func(refs []uint64, ts int64) {
		var packed []byte
		for _, r := range refs {
			packed = protowire.AppendVarint(packed, r)
		}
		var sb []byte
		sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
		sb = protowire.AppendFixed64(sb, math.Float64bits(10))
		sb = protowire.AppendTag(sb, 2, protowire.VarintType)
		sb = protowire.AppendVarint(sb, uint64(ts))

		var tsb []byte
		tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, packed)
		tsb = protowire.AppendTag(tsb, 2, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, sb)

		raw = protowire.AppendTag(raw, 5, protowire.BytesType)
		raw = protowire.AppendBytes(raw, tsb)
	}

	appendTS([]uint64{1, 2, 3, 4}, 1700000000000)
	appendTS([]uint64{1, 2, 3, 5}, 1700000000000)
	appendTS([]uint64{1, 6, 7, 8}, 1700000000000)
	return snappy.Encode(nil, raw)
}

func TestRunEndToEndPRWCatalogueRulesAlloyAndWebUI(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr bytes.Buffer

	go func() {
		errCh <- runServer(
			ctx,
			[]string{"-listen", "127.0.0.1:0"},
			envMap(nil),
			&stdout,
			&stderr,
			func(addr string) { addrCh <- addr },
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("server exited early: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server to bind")
	}

	client := &http.Client{Timeout: 3 * time.Second}
	baseURL := "http://" + boundAddr

	// 1. Web UI & static assets with strict CSP.
	uiResp, err := client.Get(baseURL + "/")
	if err != nil {
		t.Fatalf("GET / error = %v", err)
	}
	_, _ = io.Copy(io.Discard, uiResp.Body)
	uiResp.Body.Close()
	if uiResp.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", uiResp.StatusCode)
	}
	if got := uiResp.Header.Get("Content-Security-Policy"); got != web.ContentSecurityPolicy {
		t.Errorf("GET / CSP = %q, want %q", got, web.ContentSecurityPolicy)
	}

	for _, asset := range []string{"/assets/app.css", "/assets/app.js"} {
		resp, err := client.Get(baseURL + asset)
		if err != nil {
			t.Fatalf("GET %s error = %v", asset, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s status = %d, want 200", asset, resp.StatusCode)
		}
	}

	// 2. Ingest PRW 2.0 batch into live session store catalogue.
	writeReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makeMultiSeriesPRW2Snappy()))
	writeReq.Header.Set("Content-Type", ingest.ContentTypePRW2)
	writeReq.Header.Set("Content-Encoding", "snappy")
	writeResp, err := client.Do(writeReq)
	if err != nil {
		t.Fatalf("POST /api/v1/write error = %v", err)
	}
	_, _ = io.Copy(io.Discard, writeResp.Body)
	writeResp.Body.Close()
	if writeResp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST /api/v1/write status = %d, want 204", writeResp.StatusCode)
	}
	if got := writeResp.Header.Get(ingest.HeaderSamplesWritten); got != "3" {
		t.Errorf("Samples-Written = %q, want 3", got)
	}

	// 3. Query summary & opaque UTF-8 metric detail showing raw label value.
	sumResp, err := client.Get(baseURL + "/api/v1/summary")
	if err != nil {
		t.Fatalf("GET /summary error = %v", err)
	}
	var sum api.SummaryResponse
	if err := json.NewDecoder(sumResp.Body).Decode(&sum); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	sumResp.Body.Close()
	if sum.Ingest.CapturedSeries != 3 || sum.Ingest.MetricCount != 2 {
		t.Fatalf("summary ingest = %+v, want 3 series / 2 metrics", sum.Ingest)
	}

	metricsResp, err := client.Get(baseURL + "/api/v1/metrics")
	if err != nil {
		t.Fatalf("GET /metrics error = %v", err)
	}
	var mList api.MetricsResponse
	if err := json.NewDecoder(metricsResp.Body).Decode(&mList); err != nil {
		t.Fatalf("decode metrics: %v", err)
	}
	metricsResp.Body.Close()

	var slashID uint64
	for _, m := range mList.Items {
		if m.Name == "http/slash?a#b%c" {
			slashID = m.MetricID
		}
	}
	if slashID == 0 {
		t.Fatalf("UTF-8 slash metric not found in %+v", mList.Items)
	}

	detailResp, err := client.Get(fmt.Sprintf("%s/api/v1/metrics/%d", baseURL, slashID))
	if err != nil {
		t.Fatalf("GET /metrics/%d error = %v", slashID, err)
	}
	var mDetail api.MetricDetailResponse
	if err := json.NewDecoder(detailResp.Body).Decode(&mDetail); err != nil {
		t.Fatalf("decode metric detail: %v", err)
	}
	detailResp.Body.Close()
	if len(mDetail.Labels) != 1 || mDetail.Labels[0].Name != "instance" || mDetail.Labels[0].TopValues[0].Value != "192.0.2.42:9100" {
		t.Errorf("metric detail labels = %+v, want raw instance=192.0.2.42:9100", mDetail.Labels)
	}

	// 4. CSRF & Basic Auth guards on management API, then PUT rules -> prediction -> Alloy emit.
	rsBody, _ := json.Marshal(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetric, Enabled: true, Metric: "http/slash?a#b%c", MatchType: rules.MatchExact},
			{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_requests_total", MatchType: rules.MatchExact, Label: "pod"},
		},
	})

	reqNoCSRF, _ := http.NewRequestWithContext(context.Background(), http.MethodPut, baseURL+"/api/v1/rules", bytes.NewReader(rsBody))
	reqNoCSRF.Header.Set("Content-Type", "application/json")
	respNoCSRF, err := client.Do(reqNoCSRF)
	if err != nil {
		t.Fatalf("PUT /rules without CSRF error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respNoCSRF.Body)
	respNoCSRF.Body.Close()
	if respNoCSRF.StatusCode != http.StatusForbidden {
		t.Errorf("PUT /rules without CSRF status = %d, want 403", respNoCSRF.StatusCode)
	}

	reqBasic, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/summary", nil)
	reqBasic.SetBasicAuth("default", "synthetic-token")
	respBasic, err := client.Do(reqBasic)
	if err != nil {
		t.Fatalf("GET /summary with Basic Auth error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respBasic.Body)
	respBasic.Body.Close()
	if respBasic.StatusCode != http.StatusUnauthorized {
		t.Errorf("GET /summary with Basic Auth status = %d, want 401", respBasic.StatusCode)
	}

	respGetRules, err := client.Get(baseURL + "/api/v1/rules")
	if err != nil {
		t.Fatalf("GET /rules error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respGetRules.Body)
	respGetRules.Body.Close()
	rulesETag := respGetRules.Header.Get("ETag")
	if rulesETag == "" {
		t.Fatalf("GET /rules missing ETag header")
	}

	reqPut, _ := http.NewRequestWithContext(context.Background(), http.MethodPut, baseURL+"/api/v1/rules", bytes.NewReader(rsBody))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set(workspace.HeaderCSRF, "1")
	reqPut.Header.Set("If-Match", rulesETag)
	respPut, err := client.Do(reqPut)
	if err != nil {
		t.Fatalf("PUT /rules error = %v", err)
	}
	var putOut api.RulesPutResponse
	if err := json.NewDecoder(respPut.Body).Decode(&putOut); err != nil {
		t.Fatalf("decode PUT /rules: %v", err)
	}
	respPut.Body.Close()
	if respPut.StatusCode != http.StatusOK || respPut.Header.Get("ETag") != `"1"` || putOut.Prediction.DroppedSeries != 1 || putOut.Prediction.CollapsedSeries != 1 || putOut.Prediction.AfterSeries != 1 {
		t.Fatalf("PUT /rules status=%d etag=%q resp=%+v", respPut.StatusCode, respPut.Header.Get("ETag"), putOut)
	}

	alloyResp, err := client.Get(baseURL + "/api/v1/emit/alloy?download=true")
	if err != nil {
		t.Fatalf("GET /emit/alloy error = %v", err)
	}
	alloyBytes, _ := io.ReadAll(alloyResp.Body)
	alloyResp.Body.Close()
	if alloyResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /emit/alloy status = %d", alloyResp.StatusCode)
	}
	if !strings.Contains(string(alloyBytes), `prometheus.relabel "cardiscope_drop"`) || !strings.Contains(string(alloyBytes), `target_label  = "pod"`) {
		t.Errorf("unexpected emitted Alloy config:\n%s", string(alloyBytes))
	}

	// 4b. M6 endpoints: /ingest/exposition, /emit/adaptive-metrics, /emit/summary, and /summary AM fields.
	expPayload := "# TYPE exp_jobs_total counter\nexp_jobs_total{pod=\"j1\"} 5\n"
	reqExp, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/ingest/exposition", strings.NewReader(expPayload))
	reqExp.Header.Set("Content-Type", "text/plain; version=0.0.4")
	reqExp.Header.Set(workspace.HeaderCSRF, "1")
	respExp, err := client.Do(reqExp)
	if err != nil {
		t.Fatalf("POST /ingest/exposition error = %v", err)
	}
	var expOut api.ExpositionIngestResponse
	if err := json.NewDecoder(respExp.Body).Decode(&expOut); err != nil {
		t.Fatalf("decode exposition response: %v", err)
	}
	respExp.Body.Close()
	if respExp.StatusCode != http.StatusOK || expOut.SeriesIngested != 1 || expOut.MetricsUpdated != 1 {
		t.Fatalf("POST /ingest/exposition status=%d out=%+v", respExp.StatusCode, expOut)
	}

	amResp, err := client.Get(baseURL + "/api/v1/emit/adaptive-metrics?download=true")
	if err != nil {
		t.Fatalf("GET /emit/adaptive-metrics error = %v", err)
	}
	var amRules []emit.AggregationRule
	if err := json.NewDecoder(amResp.Body).Decode(&amRules); err != nil {
		t.Fatalf("decode AM rules: %v", err)
	}
	amResp.Body.Close()
	if amResp.StatusCode != http.StatusOK || len(amRules) != 1 || !amRules[0].Drop || amRules[0].Metric != "http/slash?a#b%c" {
		t.Fatalf("GET /emit/adaptive-metrics status=%d rules=%+v", amResp.StatusCode, amRules)
	}

	amWrappedResp, err := client.Get(baseURL + "/api/v1/emit/adaptive-metrics")
	if err != nil {
		t.Fatalf("GET /emit/adaptive-metrics wrapped error = %v", err)
	}
	var amWrapped api.AdaptiveMetricsEmitResponse
	if err := json.NewDecoder(amWrappedResp.Body).Decode(&amWrapped); err != nil {
		t.Fatalf("decode wrapped AM response: %v", err)
	}
	amWrappedResp.Body.Close()
	if len(amWrapped.Expressibility.Items) != 2 || amWrapped.Expressibility.Items[1].Status != "needs_aggregation_choice" {
		t.Fatalf("expected second rule needs_aggregation_choice for untyped PRW2 metric, got %+v", amWrapped.Expressibility.Items)
	}

	mdResp, err := client.Get(baseURL + "/api/v1/emit/summary?download=true")
	if err != nil {
		t.Fatalf("GET /emit/summary error = %v", err)
	}
	mdBytes, _ := io.ReadAll(mdResp.Body)
	mdResp.Body.Close()
	if mdResp.StatusCode != http.StatusOK || !strings.Contains(string(mdBytes), "# cardiscope Change Summary") {
		t.Fatalf("GET /emit/summary status=%d body=%s", mdResp.StatusCode, string(mdBytes))
	}

	// 5. Purge clears catalogue while leaving server healthy; unauthenticated /metrics works when auth is disabled.
	metricsRespLoop, err := client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics error = %v", err)
	}
	metricsBytesLoop, _ := io.ReadAll(metricsRespLoop.Body)
	metricsRespLoop.Body.Close()
	if metricsRespLoop.StatusCode != http.StatusOK {
		t.Fatalf("loopback GET /metrics status = %d, want 200", metricsRespLoop.StatusCode)
	}
	if !strings.Contains(string(metricsBytesLoop), "cardiscope_active_series 4\n") ||
		strings.Contains(string(metricsBytesLoop), "cardiscope_active_sessions") {
		t.Errorf("loopback /metrics unexpected live gauges:\n%s", string(metricsBytesLoop))
	}
	if strings.Contains(string(metricsBytesLoop), "\ncardiscope_tls_cert_expiry_timestamp_seconds ") {
		t.Errorf("plaintext /metrics must omit cardiscope_tls_cert_expiry_timestamp_seconds sample line:\n%s", string(metricsBytesLoop))
	}

	reqPurge, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/workspace/reset", nil)
	reqPurge.Header.Set(workspace.HeaderCSRF, "1")
	respPurge, err := client.Do(reqPurge)
	if err != nil {
		t.Fatalf("POST /workspace/reset error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respPurge.Body)
	respPurge.Body.Close()
	if respPurge.StatusCode != http.StatusOK {
		t.Errorf("POST /workspace/reset status = %d, want 200", respPurge.StatusCode)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("server shutdown error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server shutdown")
	}
}

func TestRunEndToEndAuthSharedTokenCookieReloadAndMetrics(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	authToken := strings.Repeat("p", config.MinAuthTokenBytes)
	tokFile := filepath.Join(t.TempDir(), "cardiscope-token")
	if err := os.WriteFile(tokFile, []byte(authToken+"\r\n"), 0o600); err != nil {
		t.Fatalf("write auth token file: %v", err)
	}

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr bytes.Buffer

	go func() {
		errCh <- runServer(
			ctx,
			[]string{"-listen", "127.0.0.1:0", "-auth-token-file", tokFile},
			envMap(nil),
			&stdout,
			&stderr,
			func(addr string) { addrCh <- addr },
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("auth server exited early: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for auth server to bind")
	}

	client := &http.Client{Timeout: 3 * time.Second}
	baseURL := "http://" + boundAddr

	// 1. Unauthenticated GET / with non-loopback Host succeeds (HostGuard inactive in auth mode)
	// and serves login.html.tmpl with zero workspace data under strict CSP, while /assets/* stay loadable.
	reqRoot, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/", nil)
	reqRoot.Host = "staging.example.com:8080"
	respRoot, err := client.Do(reqRoot)
	if err != nil {
		t.Fatalf("GET / error = %v", err)
	}
	rootBytes, _ := io.ReadAll(respRoot.Body)
	respRoot.Body.Close()
	if respRoot.StatusCode != http.StatusOK {
		t.Fatalf("unauthenticated GET / status = %d, want 200", respRoot.StatusCode)
	}
	if got := respRoot.Header.Get("Content-Security-Policy"); got != web.ContentSecurityPolicy {
		t.Errorf("login CSP = %q, want %q", got, web.ContentSecurityPolicy)
	}
	if !strings.Contains(string(rootBytes), `id="login-form"`) || strings.Contains(string(rootBytes), `id="metrics-tbody"`) {
		t.Fatalf("unauthenticated GET / did not serve login.html.tmpl")
	}

	for _, asset := range []string{"/assets/app.css", "/assets/app.js"} {
		resp, err := client.Get(baseURL + asset)
		if err != nil {
			t.Fatalf("GET %s error = %v", asset, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Security-Policy") != web.ContentSecurityPolicy {
			t.Errorf("GET %s status=%d csp=%q", asset, resp.StatusCode, resp.Header.Get("Content-Security-Policy"))
		}
	}

	// Unauthenticated GET /api/v1/auth/me -> 401.
	respMe0, err := client.Get(baseURL + "/api/v1/auth/me")
	if err != nil {
		t.Fatalf("GET /auth/me error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respMe0.Body)
	respMe0.Body.Close()
	if respMe0.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /auth/me status = %d, want 401", respMe0.StatusCode)
	}

	// 2. The token holder logs in via POST /api/v1/auth/login and receives HttpOnly SameSite=Strict cookie.
	loginAs := func(tok string) (*http.Response, *http.Cookie) {
		body, _ := json.Marshal(api.LoginRequest{Token: tok})
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/auth/login", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST /auth/login error = %v", err)
		}
		var sid *http.Cookie
		for _, c := range resp.Cookies() {
			if c.Name == workspace.CookieName {
				sid = c
			}
		}
		return resp, sid
	}

	respLogin, loginCookie := loginAs(authToken)
	_, _ = io.Copy(io.Discard, respLogin.Body)
	respLogin.Body.Close()
	if respLogin.StatusCode != http.StatusOK || loginCookie == nil || !loginCookie.HttpOnly || loginCookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("login status=%d cookie=%+v", respLogin.StatusCode, loginCookie)
	}

	// 3. Unauthenticated POST /api/v1/write is rejected with 401 and no Written headers,
	// while Basic Auth with the token as password (any username, as Alloy basic_auth sends) succeeds with 204.
	reqWriteUnauth, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makeMultiSeriesPRW2Snappy()))
	reqWriteUnauth.Header.Set("Content-Type", ingest.ContentTypePRW2)
	reqWriteUnauth.Header.Set("Content-Encoding", "snappy")
	respWriteUnauth, err := client.Do(reqWriteUnauth)
	if err != nil {
		t.Fatalf("unauthenticated POST /api/v1/write error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respWriteUnauth.Body)
	respWriteUnauth.Body.Close()
	if respWriteUnauth.StatusCode != http.StatusUnauthorized || respWriteUnauth.Header.Get(ingest.HeaderSamplesWritten) != "" {
		t.Fatalf("unauthenticated /api/v1/write status=%d written=%q, want 401/empty", respWriteUnauth.StatusCode, respWriteUnauth.Header.Get(ingest.HeaderSamplesWritten))
	}

	reqWrite, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makeMultiSeriesPRW2Snappy()))
	reqWrite.SetBasicAuth("alloy", authToken)
	reqWrite.Header.Set("Content-Type", ingest.ContentTypePRW2)
	reqWrite.Header.Set("Content-Encoding", "snappy")
	respWrite, err := client.Do(reqWrite)
	if err != nil {
		t.Fatalf("POST /api/v1/write error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respWrite.Body)
	respWrite.Body.Close()
	if respWrite.StatusCode != http.StatusNoContent || respWrite.Header.Get(ingest.HeaderSamplesWritten) != "3" {
		t.Fatalf("PRW2 Basic write status=%d written=%q", respWrite.StatusCode, respWrite.Header.Get(ingest.HeaderSamplesWritten))
	}

	// 4. The login cookie reloads GET /, restores the workbench via GET /auth/me,
	// and reads the summary (3 series).
	reqReload, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/", nil)
	reqReload.AddCookie(loginCookie)
	respReload, err := client.Do(reqReload)
	if err != nil {
		t.Fatalf("authenticated GET / error = %v", err)
	}
	reloadBytes, _ := io.ReadAll(respReload.Body)
	respReload.Body.Close()
	if respReload.StatusCode != http.StatusOK || !strings.Contains(string(reloadBytes), `id="metrics-tbody"`) {
		t.Fatalf("reload GET / with HttpOnly cookie did not serve workbench shell")
	}

	reqMeReload, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/auth/me", nil)
	reqMeReload.AddCookie(loginCookie)
	respMeReload, err := client.Do(reqMeReload)
	if err != nil {
		t.Fatalf("GET /auth/me with alpha cookie error = %v", err)
	}
	var me api.AuthMeResponse
	_ = json.NewDecoder(respMeReload.Body).Decode(&me)
	respMeReload.Body.Close()
	if respMeReload.StatusCode != http.StatusOK || !me.AuthEnabled {
		t.Fatalf("alpha reload /auth/me = %d %+v", respMeReload.StatusCode, me)
	}

	reqSum, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/summary", nil)
	reqSum.AddCookie(loginCookie)
	respSum, err := client.Do(reqSum)
	if err != nil {
		t.Fatalf("GET alpha summary error = %v", err)
	}
	var sum api.SummaryResponse
	_ = json.NewDecoder(respSum.Body).Decode(&sum)
	respSum.Body.Close()
	if respSum.StatusCode != http.StatusOK || sum.Ingest.CapturedSeries != 3 {
		t.Fatalf("alpha summary = %d %+v, want 3 captured series", respSum.StatusCode, sum.Ingest)
	}

	// 5. GET /metrics requires the token as a Bearer header ONLY (rejects unauthenticated, the login cookie, Basic, and a wrong Bearer).
	metricsAuthCases := []struct {
		name  string
		setup func(*http.Request)
		want  int
	}{
		{"unauthenticated", nil, http.StatusUnauthorized},
		{"login cookie rejected", func(r *http.Request) { r.AddCookie(loginCookie) }, http.StatusUnauthorized},
		{"basic with token rejected", func(r *http.Request) { r.SetBasicAuth("any", authToken) }, http.StatusUnauthorized},
		{"wrong bearer rejected", func(r *http.Request) { r.Header.Set("Authorization", "Bearer wrong-token") }, http.StatusUnauthorized},
	}
	for _, tc := range metricsAuthCases {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/metrics", nil)
		if tc.setup != nil {
			tc.setup(req)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("/metrics %s error = %v", tc.name, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("/metrics %s status = %d, want %d", tc.name, resp.StatusCode, tc.want)
		}
	}

	reqMetrics, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/metrics", nil)
	reqMetrics.Header.Set("Authorization", "Bearer "+authToken)
	respMetrics, err := client.Do(reqMetrics)
	if err != nil {
		t.Fatalf("Bearer GET /metrics error = %v", err)
	}
	metricsBytes, _ := io.ReadAll(respMetrics.Body)
	respMetrics.Body.Close()
	if respMetrics.StatusCode != http.StatusOK {
		t.Fatalf("Bearer GET /metrics status = %d, want 200", respMetrics.StatusCode)
	}
	metricsText := string(metricsBytes)

	// Parse /metrics through our own Prometheus 0.0.4 exposition parser to prove syntax validity.
	if _, err := ingest.ParseExposition(metricsBytes, respMetrics.Header.Get("Content-Type"), time.Now()); err != nil {
		t.Fatalf("/metrics output failed Prometheus 0.0.4 parse: %v\n%s", err, metricsText)
	}

	for _, want := range []string{
		"go_memstats_heap_inuse_bytes",
		"go_memstats_alloc_bytes",
		"go_goroutines",
		`cardiscope_ingest_requests_total{protocol="prw2",status="204"} 1`,
		`cardiscope_ingest_requests_total{protocol="unknown",status="401"} 1`,
		`cardiscope_ingest_samples_total{protocol="prw2"} 3`,
		`cardiscope_ingest_histograms_total{protocol="prw2"} 0`,
		`cardiscope_ingest_duration_seconds_count 2`,
		"cardiscope_active_series 3\n",
		"cardiscope_predict_duration_seconds_count 1\n",
	} {
		if !strings.Contains(metricsText, want) {
			t.Errorf("/metrics missing %q:\n%s", want, metricsText)
		}
	}
	if strings.Contains(metricsText, "cardiscope_active_sessions") {
		t.Error("/metrics still exposes cardiscope_active_sessions")
	}
	// Self-telemetry must NEVER carry incoming label values or credentials.
	for _, secret := range []string{"192.0.2.42:9100", authToken} {
		if strings.Contains(metricsText, secret) {
			t.Errorf("/metrics leaked %q", secret)
		}
	}

	// 6. Logout immediately revokes the cookie on both / and /api/v1/auth/me.
	reqDel, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/auth/logout", nil)
	reqDel.Header.Set(workspace.HeaderCSRF, "1")
	reqDel.AddCookie(loginCookie)
	respDel, err := client.Do(reqDel)
	if err != nil {
		t.Fatalf("POST /auth/logout error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respDel.Body)
	respDel.Body.Close()
	if respDel.StatusCode != http.StatusNoContent {
		t.Fatalf("POST /auth/logout status = %d, want 204", respDel.StatusCode)
	}

	reqMeAfter, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/auth/me", nil)
	reqMeAfter.AddCookie(loginCookie)
	respMeAfter, err := client.Do(reqMeAfter)
	if err != nil {
		t.Fatalf("GET /auth/me after logout error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respMeAfter.Body)
	respMeAfter.Body.Close()
	if respMeAfter.StatusCode != http.StatusUnauthorized {
		t.Errorf("GET /auth/me after logout status = %d, want 401", respMeAfter.StatusCode)
	}

	reqAfterDelRoot, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/", nil)
	reqAfterDelRoot.AddCookie(loginCookie)
	respAfterDelRoot, err := client.Do(reqAfterDelRoot)
	if err != nil {
		t.Fatalf("GET / after logout error = %v", err)
	}
	afterDelBytes, _ := io.ReadAll(respAfterDelRoot.Body)
	respAfterDelRoot.Body.Close()
	if !strings.Contains(string(afterDelBytes), `id="login-form"`) {
		t.Error("logged-out cookie was not redirected back to login.html.tmpl on GET /")
	}

	// Startup logs never echo the token.
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("auth server shutdown error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for auth server shutdown")
	}
	if strings.Contains(stdout.String(), authToken) || strings.Contains(stderr.String(), authToken) {
		t.Error("stdout or stderr echoed the token")
	}
}

func makePRW2SnappyAt(metricName string, tsMs int64, val float64) []byte {
	var raw []byte
	for _, sym := range []string{"", "__name__", metricName} {
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, sym)
	}
	var packed []byte
	packed = protowire.AppendVarint(packed, 1)
	packed = protowire.AppendVarint(packed, 2)

	var sb []byte
	sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
	sb = protowire.AppendFixed64(sb, math.Float64bits(val))
	sb = protowire.AppendTag(sb, 2, protowire.VarintType)
	sb = protowire.AppendVarint(sb, uint64(tsMs))

	var tsb []byte
	tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, packed)
	tsb = protowire.AppendTag(tsb, 2, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, sb)

	raw = protowire.AppendTag(raw, 5, protowire.BytesType)
	raw = protowire.AppendBytes(raw, tsb)
	return snappy.Encode(nil, raw)
}

func TestRunHistoryDisabledCreatesNoScratch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	scratchPath := filepath.Join(t.TempDir(), "should-not-exist")
	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr bytes.Buffer

	go func() {
		errCh <- runServer(
			ctx,
			[]string{"-listen", "127.0.0.1:0", "-history-retention", "0s", "-data-dir", scratchPath},
			envMap(nil),
			&stdout,
			&stderr,
			func(addr string) { addrCh <- addr },
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("server exited early: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server to bind")
	}

	client := &http.Client{Timeout: 3 * time.Second}
	baseURL := "http://" + boundAddr

	nowMs := time.Now().UTC().UnixMilli()
	reqWrite, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makePRW2SnappyAt("disabled_hist_total", nowMs, 1)))
	reqWrite.Header.Set("Content-Type", ingest.ContentTypePRW2)
	reqWrite.Header.Set("Content-Encoding", "snappy")
	respWrite, err := client.Do(reqWrite)
	if err != nil {
		t.Fatalf("POST /api/v1/write error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respWrite.Body)
	respWrite.Body.Close()
	if respWrite.StatusCode != http.StatusNoContent {
		t.Fatalf("POST /api/v1/write status = %d, want 204", respWrite.StatusCode)
	}

	sumResp, err := client.Get(baseURL + "/api/v1/summary")
	if err != nil {
		t.Fatalf("GET /summary error = %v", err)
	}
	var sum api.SummaryResponse
	if err := json.NewDecoder(sumResp.Body).Decode(&sum); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	sumResp.Body.Close()
	if sum.History.Enabled || sum.History.StorageMode != "disabled" || sum.History.DiskUsedBytes != 0 || sum.History.EffectiveRetentionStartMs != nil {
		t.Errorf("default disabled history status = %+v, want disabled/0/nil", sum.History)
	}

	if _, statErr := os.Stat(scratchPath); !os.IsNotExist(statErr) {
		t.Errorf("disabled history created scratch path %q: err=%v", scratchPath, statErr)
	}

	// Both /prom/api/v1/query and POST /history/series return 503 when history is disabled.
	respPromDis, err := client.Get(baseURL + "/api/v1/prom/api/v1/query?query=disabled_hist_total")
	if err != nil {
		t.Fatalf("GET disabled /prom/api/v1/query error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respPromDis.Body)
	respPromDis.Body.Close()
	if respPromDis.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("disabled /prom/api/v1/query status = %d, want 503", respPromDis.StatusCode)
	}

	reqHistDis, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/history/series", strings.NewReader(`{}`))
	reqHistDis.Header.Set("Content-Type", "application/json")
	reqHistDis.Header.Set(workspace.HeaderCSRF, "1")
	respHistDis, err := client.Do(reqHistDis)
	if err != nil {
		t.Fatalf("POST disabled /history/series error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respHistDis.Body)
	respHistDis.Body.Close()
	if respHistDis.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("disabled /history/series status = %d, want 503", respHistDis.StatusCode)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("server shutdown error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server shutdown")
	}
}

func TestRunHistoryEnabledIngestMetricsAndShutdownWipe(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dataDir := t.TempDir()
	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr bytes.Buffer

	// Omit -history-retention to prove default startup now has 1h rolling history enabled.
	go func() {
		errCh <- runServer(
			ctx,
			[]string{"-listen", "127.0.0.1:0", "-data-dir", dataDir},
			envMap(nil),
			&stdout,
			&stderr,
			func(addr string) { addrCh <- addr },
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("server exited early: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server to bind")
	}

	client := &http.Client{Timeout: 3 * time.Second}
	baseURL := "http://" + boundAddr

	// 1. Ingest a real PRW 2.0 sample with current timestamp.
	now := time.Now().UTC()
	nowMs := now.UnixMilli()
	reqWrite, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makePRW2SnappyAt("enabled_prw2_total", nowMs, 99)))
	reqWrite.Header.Set("Content-Type", ingest.ContentTypePRW2)
	reqWrite.Header.Set("Content-Encoding", "snappy")
	respWrite, err := client.Do(reqWrite)
	if err != nil {
		t.Fatalf("POST /api/v1/write error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respWrite.Body)
	respWrite.Body.Close()
	if respWrite.StatusCode != http.StatusNoContent || respWrite.Header.Get(ingest.HeaderSamplesWritten) != "1" {
		t.Fatalf("POST /api/v1/write status=%d written=%q", respWrite.StatusCode, respWrite.Header.Get(ingest.HeaderSamplesWritten))
	}

	// 2. Ingest exposition payload with one fresh sample and one out-of-window sample (2h old).
	oowMs := now.Add(-2 * time.Hour).UnixMilli()
	expPayload := fmt.Sprintf("# TYPE enabled_exp_total counter\nenabled_exp_total{pod=\"fresh\"} 12 %d\nenabled_exp_total{pod=\"stale\"} 3 %d\n", nowMs, oowMs)
	reqExp, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/ingest/exposition", strings.NewReader(expPayload))
	reqExp.Header.Set("Content-Type", "text/plain; version=0.0.4")
	reqExp.Header.Set(workspace.HeaderCSRF, "1")
	respExp, err := client.Do(reqExp)
	if err != nil {
		t.Fatalf("POST /ingest/exposition error = %v", err)
	}
	var expOut api.ExpositionIngestResponse
	if err := json.NewDecoder(respExp.Body).Decode(&expOut); err != nil {
		t.Fatalf("decode exposition response: %v", err)
	}
	respExp.Body.Close()
	if respExp.StatusCode != http.StatusOK || expOut.SeriesIngested != 2 || expOut.HistorySamplesDroppedOutOfWindow != 1 {
		t.Fatalf("POST /ingest/exposition status=%d out=%+v, want 200/{2 1 1}", respExp.StatusCode, expOut)
	}

	// 3. Summary reports active scratch history with non-zero disk usage and effective retention start.
	sumResp, err := client.Get(baseURL + "/api/v1/summary")
	if err != nil {
		t.Fatalf("GET /summary error = %v", err)
	}
	var sum api.SummaryResponse
	if err := json.NewDecoder(sumResp.Body).Decode(&sum); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	sumResp.Body.Close()
	if !sum.History.Enabled || sum.History.StorageMode != "disk" || sum.History.ConfiguredRetentionSeconds != 3600 {
		t.Fatalf("unexpected summary history status: %+v", sum.History)
	}
	if sum.History.DiskUsedBytes <= 0 || sum.History.DiskCapBytes <= 0 || sum.History.EffectiveRetentionStartMs == nil {
		t.Fatalf("expected disk_used_bytes > 0, disk_cap_bytes > 0, and effective_retention_start_ms != nil, got %+v", sum.History)
	}

	// 3b. Query ingested samples back via POST /prom/api/v1/query and POST /history/series.
	reqPromQ, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/prom/api/v1/query", strings.NewReader("query=enabled_prw2_total"))
	reqPromQ.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	respPromQ, err := client.Do(reqPromQ)
	if err != nil {
		t.Fatalf("POST /prom/api/v1/query error = %v", err)
	}
	promQBody, _ := io.ReadAll(respPromQ.Body)
	respPromQ.Body.Close()
	if respPromQ.StatusCode != http.StatusOK || !strings.Contains(string(promQBody), `"enabled_prw2_total"`) || !strings.Contains(string(promQBody), `"99"`) {
		t.Fatalf("POST /prom/api/v1/query status=%d body=%s", respPromQ.StatusCode, string(promQBody))
	}

	reqHistS, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/history/series", strings.NewReader(`{"metric":"enabled_prw2_total"}`))
	reqHistS.Header.Set("Content-Type", "application/json")
	reqHistS.Header.Set(workspace.HeaderCSRF, "1")
	respHistS, err := client.Do(reqHistS)
	if err != nil {
		t.Fatalf("POST /history/series error = %v", err)
	}
	histSBody, _ := io.ReadAll(respHistS.Body)
	respHistS.Body.Close()
	if respHistS.StatusCode != http.StatusOK || !strings.Contains(string(histSBody), `"enabled_prw2_total"`) || !strings.Contains(string(histSBody), `"99"`) {
		t.Fatalf("POST /history/series status=%d body=%s", respHistS.StatusCode, string(histSBody))
	}

	// 4. /metrics exposes cardiscope_history_* gauges, counters, and query metrics and parses as Prometheus 0.0.4.
	metricsResp, err := client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics error = %v", err)
	}
	metricsBytes, _ := io.ReadAll(metricsResp.Body)
	metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", metricsResp.StatusCode)
	}
	if _, err := ingest.ParseExposition(metricsBytes, metricsResp.Header.Get("Content-Type"), time.Now()); err != nil {
		t.Fatalf("/metrics failed Prometheus 0.0.4 parse: %v\n%s", err, string(metricsBytes))
	}
	metricsText := string(metricsBytes)
	for _, want := range []string{
		fmt.Sprintf("cardiscope_history_disk_used_bytes %d\n", sum.History.DiskUsedBytes),
		fmt.Sprintf("cardiscope_history_disk_cap_bytes %d\n", sum.History.DiskCapBytes),
		"cardiscope_history_active_buffer_bytes ",
		`cardiscope_history_samples_dropped_total{reason="out_of_window"} 1` + "\n",
		`cardiscope_history_queries_total{endpoint="query",outcome="ok"} 1` + "\n",
		`cardiscope_history_queries_total{endpoint="history_series",outcome="ok"} 1` + "\n",
		"cardiscope_history_query_duration_seconds_count 2\n",
		"cardiscope_history_queries_inflight 0\n",
	} {
		if !strings.Contains(metricsText, want) {
			t.Errorf("/metrics missing %q:\n%s", want, metricsText)
		}
	}

	// 5. Graceful shutdown wipes <dataDir>/workspace/ completely.
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("server shutdown error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server shutdown")
	}

	sessionsPath := filepath.Join(dataDir, "workspace")
	if entries, readErr := os.ReadDir(sessionsPath); readErr == nil && len(entries) > 0 {
		t.Errorf("expected %s to be wiped on graceful shutdown, found %d entries", sessionsPath, len(entries))
	} else if readErr != nil && !os.IsNotExist(readErr) {
		t.Errorf("unexpected error inspecting %s after shutdown: %v", sessionsPath, readErr)
	}
}

func TestRunForeignDataDirFailsClosedBeforeBindingSocket(t *testing.T) {
	foreignDir := t.TempDir()
	decoyPath := filepath.Join(foreignDir, "decoy.txt")
	if err := os.WriteFile(decoyPath, []byte("keep-me"), 0o600); err != nil {
		t.Fatalf("write decoy file: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var stdout, stderr bytes.Buffer
	listened := false
	err := runServer(
		ctx,
		[]string{"-listen", "127.0.0.1:0", "-data-dir", foreignDir},
		envMap(nil),
		&stdout,
		&stderr,
		func(string) {
			listened = true
			cancel()
		},
	)
	if err == nil {
		t.Fatal("runServer with foreign non-empty -data-dir succeeded, want fail-closed error")
	}
	if listened {
		t.Error("onListening was called despite invalid foreign -data-dir; must fail closed before binding sockets")
	}
	gotDecoy, readErr := os.ReadFile(decoyPath)
	if readErr != nil || string(gotDecoy) != "keep-me" {
		t.Errorf("decoy file damaged or removed: content=%q err=%v", string(gotDecoy), readErr)
	}
}

func TestRunHistoryDegradedStartupAndRuntime(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("permission-bit unwritable directory checks require non-root Unix")
	}

	t.Run("unwritable default temp dir degrades gracefully over HTTP", func(t *testing.T) {
		roTmp := t.TempDir()
		if err := os.Chmod(roTmp, 0o500); err != nil {
			t.Fatalf("chmod roTmp 0500: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(roTmp, 0o700) })
		t.Setenv("TMPDIR", roTmp)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		addrCh := make(chan string, 1)
		errCh := make(chan error, 1)
		var stdout, stderr bytes.Buffer

		// Omit -data-dir and -history-retention so default 1h retention hits unwritable TMPDIR.
		go func() {
			errCh <- runServer(
				ctx,
				[]string{"-listen", "127.0.0.1:0"},
				envMap(nil),
				&stdout,
				&stderr,
				func(addr string) { addrCh <- addr },
			)
		}()

		var boundAddr string
		select {
		case boundAddr = <-addrCh:
		case err := <-errCh:
			t.Fatalf("server exited early instead of degrading gracefully: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for server to bind")
		}

		client := &http.Client{Timeout: 3 * time.Second}
		baseURL := "http://" + boundAddr

		// 1. GET /readyz remains 200 OK.
		readyResp, err := client.Get(baseURL + "/readyz")
		if err != nil {
			t.Fatalf("GET /readyz error = %v", err)
		}
		readyBody, _ := io.ReadAll(readyResp.Body)
		readyResp.Body.Close()
		if readyResp.StatusCode != http.StatusOK || !strings.Contains(string(readyBody), `"ready"`) {
			t.Fatalf("GET /readyz = %d %s, want 200 ready", readyResp.StatusCode, string(readyBody))
		}

		// 2. POST /api/v1/write with valid PRW 2.0 batch returns 204 No Content.
		nowMs := time.Now().UTC().UnixMilli()
		reqWrite, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makePRW2SnappyAt("degraded_default_total", nowMs, 7)))
		reqWrite.Header.Set("Content-Type", ingest.ContentTypePRW2)
		reqWrite.Header.Set("Content-Encoding", "snappy")
		respWrite, err := client.Do(reqWrite)
		if err != nil {
			t.Fatalf("POST /api/v1/write error = %v", err)
		}
		_, _ = io.Copy(io.Discard, respWrite.Body)
		respWrite.Body.Close()
		if respWrite.StatusCode != http.StatusNoContent || respWrite.Header.Get(ingest.HeaderSamplesWritten) != "1" {
			t.Fatalf("POST /api/v1/write status=%d written=%q, want 204/1", respWrite.StatusCode, respWrite.Header.Get(ingest.HeaderSamplesWritten))
		}

		// 3. GET /summary reports catalogue active while history is disabled with dir_unwritable.
		sumResp, err := client.Get(baseURL + "/api/v1/summary")
		if err != nil {
			t.Fatalf("GET /summary error = %v", err)
		}
		var sum api.SummaryResponse
		if err := json.NewDecoder(sumResp.Body).Decode(&sum); err != nil {
			t.Fatalf("decode summary: %v", err)
		}
		sumResp.Body.Close()
		if sum.Ingest.CapturedSeries != 1 {
			t.Errorf("CapturedSeries = %d, want 1", sum.Ingest.CapturedSeries)
		}
		if sum.History.Enabled || sum.History.StorageMode != "disabled" || sum.History.DegradedDiskError != "dir_unwritable" {
			t.Errorf("summary history = %+v, want enabled=false storage_mode=disabled degraded_disk_error=dir_unwritable", sum.History)
		}

		// 4. POST /prom/api/v1/query returns 503 unavailable.
		reqProm, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/prom/api/v1/query", strings.NewReader("query=degraded_default_total"))
		reqProm.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		respProm, err := client.Do(reqProm)
		if err != nil {
			t.Fatalf("POST /prom/api/v1/query error = %v", err)
		}
		promBody, _ := io.ReadAll(respProm.Body)
		respProm.Body.Close()
		if respProm.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(promBody), `"unavailable"`) {
			t.Errorf("POST /prom/api/v1/query = %d %s, want 503 unavailable", respProm.StatusCode, string(promBody))
		}

		// 5. GET /metrics records the init disk error without leaking raw temp path.
		metricsResp, err := client.Get(baseURL + "/metrics")
		if err != nil {
			t.Fatalf("GET /metrics error = %v", err)
		}
		metricsBytes, _ := io.ReadAll(metricsResp.Body)
		metricsResp.Body.Close()
		if !strings.Contains(string(metricsBytes), `cardiscope_history_disk_errors_total{op="init"} 1`+"\n") {
			t.Errorf("/metrics missing init disk error:\n%s", string(metricsBytes))
		}
		if strings.Contains(string(metricsBytes), roTmp) || strings.Contains(stderr.String(), roTmp) {
			t.Errorf("degraded startup leaked raw filesystem path %q", roTmp)
		}

		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("server shutdown error = %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for server shutdown")
		}
	})

	t.Run("runtime spool disk error keeps ingest 204 and readyz 200", func(t *testing.T) {
		dataDir := t.TempDir()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		addrCh := make(chan string, 1)
		errCh := make(chan error, 1)
		var stdout, stderr bytes.Buffer

		go func() {
			errCh <- runServer(
				ctx,
				[]string{"-listen", "127.0.0.1:0", "-data-dir", dataDir},
				envMap(nil),
				&stdout,
				&stderr,
				func(addr string) { addrCh <- addr },
			)
		}()

		var boundAddr string
		select {
		case boundAddr = <-addrCh:
		case err := <-errCh:
			t.Fatalf("server exited early: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for server to bind")
		}

		// Make the workspace scratch directory read-only before the first spool
		// file is created so Record hits a runtime disk error.
		sessSubdir := filepath.Join(dataDir, "workspace")
		if entries, err := os.ReadDir(sessSubdir); err != nil || len(entries) != 0 {
			t.Fatalf("expected an empty workspace dir at %s, got %d entries (err=%v)", sessSubdir, len(entries), err)
		}
		if err := os.Chmod(sessSubdir, 0o500); err != nil {
			t.Fatalf("chmod workspace dir 0500: %v", err)
		}
		restorePerms := func() { _ = os.Chmod(sessSubdir, 0o700) }
		t.Cleanup(restorePerms)

		client := &http.Client{Timeout: 3 * time.Second}
		baseURL := "http://" + boundAddr

		// 1. POST /api/v1/write still returns 204 No Content despite runtime spool write error.
		nowMs := time.Now().UTC().UnixMilli()
		reqWrite, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makePRW2SnappyAt("degraded_runtime_total", nowMs, 13)))
		reqWrite.Header.Set("Content-Type", ingest.ContentTypePRW2)
		reqWrite.Header.Set("Content-Encoding", "snappy")
		respWrite, err := client.Do(reqWrite)
		if err != nil {
			t.Fatalf("POST /api/v1/write error = %v", err)
		}
		_, _ = io.Copy(io.Discard, respWrite.Body)
		respWrite.Body.Close()
		if respWrite.StatusCode != http.StatusNoContent || respWrite.Header.Get(ingest.HeaderSamplesWritten) != "1" {
			t.Fatalf("POST /api/v1/write status=%d written=%q, want 204/1", respWrite.StatusCode, respWrite.Header.Get(ingest.HeaderSamplesWritten))
		}

		// 2. GET /readyz remains 200 OK.
		readyResp, err := client.Get(baseURL + "/readyz")
		if err != nil {
			t.Fatalf("GET /readyz error = %v", err)
		}
		readyBody, _ := io.ReadAll(readyResp.Body)
		readyResp.Body.Close()
		if readyResp.StatusCode != http.StatusOK || !strings.Contains(string(readyBody), `"ready"`) {
			t.Fatalf("GET /readyz = %d %s, want 200 ready", readyResp.StatusCode, string(readyBody))
		}

		// 3. Live catalogue captured the series while /metrics records the runtime disk error and dropped sample.
		sumResp, err := client.Get(baseURL + "/api/v1/summary")
		if err != nil {
			t.Fatalf("GET /summary error = %v", err)
		}
		var sum api.SummaryResponse
		if err := json.NewDecoder(sumResp.Body).Decode(&sum); err != nil {
			t.Fatalf("decode summary: %v", err)
		}
		sumResp.Body.Close()
		if sum.Ingest.CapturedSeries != 1 {
			t.Errorf("CapturedSeries = %d, want 1", sum.Ingest.CapturedSeries)
		}

		metricsResp, err := client.Get(baseURL + "/metrics")
		if err != nil {
			t.Fatalf("GET /metrics error = %v", err)
		}
		metricsBytes, _ := io.ReadAll(metricsResp.Body)
		metricsResp.Body.Close()
		metricsText := string(metricsBytes)
		if !strings.Contains(metricsText, `cardiscope_history_disk_errors_total{op="seal"} 1`+"\n") {
			t.Errorf("/metrics missing runtime seal disk error:\n%s", metricsText)
		}
		if !strings.Contains(metricsText, `cardiscope_history_samples_dropped_total{reason="disk_degraded"} 1`+"\n") {
			t.Errorf("/metrics missing disk_degraded dropped sample count:\n%s", metricsText)
		}

		// Restore directory permissions before graceful shutdown so scratch wipe succeeds cleanly.
		restorePerms()
		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("server shutdown error = %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for server shutdown")
		}
	})
}

func TestRunNativeTLSFailClosedBeforeStorageOrBind(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "should-not-be-created")

	var stdout, stderr bytes.Buffer
	err := run(
		context.Background(),
		[]string{
			"-listen", "127.0.0.1:0",
			"-data-dir", dataDir,
			"-tls-cert", filepath.Join(dir, "missing-cert.pem"),
			"-tls-key", filepath.Join(dir, "missing-key.pem"),
		},
		envMap(nil),
		&stdout,
		&stderr,
	)
	if err == nil {
		t.Fatal("run with missing TLS cert/key succeeded, want fail-closed error")
	}
	if !strings.Contains(err.Error(), "invalid -tls-cert") {
		t.Errorf("error = %q, want invalid -tls-cert", err.Error())
	}
	if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
		t.Errorf("-data-dir %q should not be created when TLS startup fails; statErr=%v", dataDir, statErr)
	}
}

func TestRunNativeTLSProtocolsHTTP2RotationOriginAndDrain(t *testing.T) {
	now := time.Now().UTC()
	cert1 := generateTestCert(t, 1001, now.Add(-time.Hour), now.Add(24*time.Hour), []string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1")})
	cert2 := generateTestCert(t, 1002, now.Add(-time.Hour), now.Add(48*time.Hour), []string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1")})

	certDir := t.TempDir()
	certPath, keyPath := writeCertPair(t, certDir, "srv", cert1, 0o600)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr bytes.Buffer

	go func() {
		errCh <- runServerWithOptions(
			ctx,
			[]string{
				"-listen", "127.0.0.1:0",
				"-tls-cert", certPath,
				"-tls-key", keyPath,
				"-shutdown-drain-delay", "300ms",
			},
			envMap(nil),
			&stdout,
			&stderr,
			serverOptions{
				onListening:       func(addr string) { addrCh <- addr },
				tlsReloadInterval: 20 * time.Millisecond,
			},
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("TLS server exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for TLS server to bind")
	}

	rootPool := x509.NewCertPool()
	rootPool.AppendCertsFromPEM(cert1.certPEM)
	rootPool.AppendCertsFromPEM(cert2.certPEM)

	newHTTPSClient := func(tlsCfg *tls.Config, h2 bool) *http.Client {
		return &http.Client{
			Timeout: 3 * time.Second,
			Transport: &http.Transport{
				ForceAttemptHTTP2: h2,
				TLSClientConfig:   tlsCfg,
			},
		}
	}

	h2Client := newHTTPSClient(&tls.Config{
		RootCAs:    rootPool,
		MinVersion: tls.VersionTLS13,
	}, true)
	baseURL := "https://" + boundAddr

	// 1. HTTP/2 over TLS 1.3 succeeds, serves /healthz and /readyz, and omits HSTS on /.
	respReady, err := h2Client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("HTTPS GET /readyz error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respReady.Body)
	respReady.Body.Close()
	if respReady.StatusCode != http.StatusOK {
		t.Fatalf("HTTPS GET /readyz status = %d, want 200", respReady.StatusCode)
	}
	if respReady.Proto != "HTTP/2.0" {
		t.Errorf("HTTPS GET /readyz Proto = %q, want HTTP/2.0", respReady.Proto)
	}
	if respReady.TLS == nil || respReady.TLS.Version != tls.VersionTLS13 {
		t.Errorf("HTTPS GET /readyz TLS version = %#v, want TLS 1.3", respReady.TLS)
	}

	respUI, err := h2Client.Get(baseURL + "/")
	if err != nil {
		t.Fatalf("HTTPS GET / error = %v", err)
	}
	uiBody, _ := io.ReadAll(respUI.Body)
	respUI.Body.Close()
	if respUI.StatusCode != http.StatusOK {
		t.Fatalf("HTTPS GET / status = %d, want 200", respUI.StatusCode)
	}
	if hsts := respUI.Header.Get("Strict-Transport-Security"); hsts != "" {
		t.Errorf("HTTPS GET / Strict-Transport-Security = %q, want empty", hsts)
	}
	if got := respUI.Header.Get("Content-Security-Policy"); got != web.ContentSecurityPolicy {
		t.Errorf("HTTPS GET / CSP = %q, want %q", got, web.ContentSecurityPolicy)
	}
	if !strings.Contains(string(uiBody), `url              = "https://`+boundAddr+`/api/v1/write"`) {
		t.Errorf("HTTPS GET / missing https:// Alloy snippet URL")
	}

	// 2. TLS 1.2 AEAD succeeds, while TLS 1.2 CBC-SHA1-only and TLS 1.1 fail handshake.
	tls12AEADClient := newHTTPSClient(&tls.Config{
		RootCAs:      rootPool,
		MinVersion:   tls.VersionTLS12,
		MaxVersion:   tls.VersionTLS12,
		CipherSuites: []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256},
	}, false)
	resp12, err := tls12AEADClient.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("TLS 1.2 AEAD GET /healthz error = %v", err)
	}
	_, _ = io.Copy(io.Discard, resp12.Body)
	resp12.Body.Close()
	if resp12.StatusCode != http.StatusOK || resp12.TLS == nil || resp12.TLS.Version != tls.VersionTLS12 {
		t.Errorf("TLS 1.2 AEAD status=%d tls=%#v", resp12.StatusCode, resp12.TLS)
	}

	cbcConn, err := tls.Dial("tcp", boundAddr, &tls.Config{
		RootCAs:      rootPool,
		MinVersion:   tls.VersionTLS12,
		MaxVersion:   tls.VersionTLS12,
		CipherSuites: []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA},
	})
	if err == nil {
		_ = cbcConn.Close()
		t.Error("TLS 1.2 CBC-SHA1-only handshake succeeded, want rejection")
	}

	tls11Conn, err := tls.Dial("tcp", boundAddr, &tls.Config{
		RootCAs:    rootPool,
		MinVersion: tls.VersionTLS10,
		MaxVersion: tls.VersionTLS11,
	})
	if err == nil {
		_ = tls11Conn.Close()
		t.Error("TLS 1.1 handshake succeeded, want rejection")
	}

	// 3. Non-SNI IP-literal TLS handshake succeeds.
	noSNIConn, err := tls.Dial("tcp", boundAddr, &tls.Config{
		RootCAs:    rootPool,
		ServerName: "",
		MinVersion: tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("non-SNI IP-literal tls.Dial error = %v", err)
	}
	_ = noSNIConn.Close()

	// 4. Plaintext HTTP request to TLS listener receives 400 Bad Request.
	plainClient := &http.Client{Timeout: 2 * time.Second}
	plainResp, err := plainClient.Get("http://" + boundAddr + "/healthz")
	if err != nil {
		t.Fatalf("plaintext GET to TLS port error = %v", err)
	}
	_, _ = io.Copy(io.Discard, plainResp.Body)
	plainResp.Body.Close()
	if plainResp.StatusCode != http.StatusBadRequest {
		t.Errorf("plaintext GET to TLS port status = %d, want 400", plainResp.StatusCode)
	}

	// 5. PRW 2.0 ingest over HTTPS succeeds, and /prom/ rejects cross-scheme http:// Origin with 403.
	writeReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makeMinimalPRW2Snappy()))
	writeReq.Header.Set("Content-Type", ingest.ContentTypePRW2)
	writeReq.Header.Set("Content-Encoding", "snappy")
	writeResp, err := h2Client.Do(writeReq)
	if err != nil {
		t.Fatalf("HTTPS POST /api/v1/write error = %v", err)
	}
	_, _ = io.Copy(io.Discard, writeResp.Body)
	writeResp.Body.Close()
	if writeResp.StatusCode != http.StatusNoContent || writeResp.Header.Get(ingest.HeaderSamplesWritten) != "1" {
		t.Fatalf("HTTPS POST /api/v1/write status=%d written=%q, want 204/1", writeResp.StatusCode, writeResp.Header.Get(ingest.HeaderSamplesWritten))
	}

	promBadReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/prom/api/v1/query?query=demo_e2e_total", nil)
	promBadReq.Header.Set("Origin", "http://"+boundAddr)
	promBadResp, err := h2Client.Do(promBadReq)
	if err != nil {
		t.Fatalf("HTTPS GET /prom/ cross-scheme error = %v", err)
	}
	promBadBody, _ := io.ReadAll(promBadResp.Body)
	promBadResp.Body.Close()
	if promBadResp.StatusCode != http.StatusForbidden || !strings.Contains(string(promBadBody), `"forbidden"`) {
		t.Errorf("HTTPS /prom/ cross-scheme Origin status=%d body=%s, want 403 forbidden", promBadResp.StatusCode, string(promBadBody))
	}

	promGoodReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/prom/api/v1/query?query=demo_e2e_total", nil)
	promGoodReq.Header.Set("Origin", "https://"+boundAddr)
	promGoodResp, err := h2Client.Do(promGoodReq)
	if err != nil {
		t.Fatalf("HTTPS GET /prom/ same-scheme error = %v", err)
	}
	_, _ = io.Copy(io.Discard, promGoodResp.Body)
	promGoodResp.Body.Close()
	if promGoodResp.StatusCode != http.StatusOK {
		t.Errorf("HTTPS /prom/ same-scheme Origin status=%d, want 200", promGoodResp.StatusCode)
	}

	// 6. Live certificate rotation via periodic poll: replace files and wait for new leaf serial.
	if err := os.WriteFile(certPath, cert2.certPEM, 0o600); err != nil {
		t.Fatalf("overwrite cert2: %v", err)
	}
	if err := os.WriteFile(keyPath, cert2.keyPEM, 0o600); err != nil {
		t.Fatalf("overwrite key2: %v", err)
	}

	var rotated bool
	rotateDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(rotateDeadline) {
		conn, dialErr := tls.Dial("tcp", boundAddr, &tls.Config{
			RootCAs:    rootPool,
			MinVersion: tls.VersionTLS12,
		})
		if dialErr == nil {
			state := conn.ConnectionState()
			_ = conn.Close()
			if len(state.PeerCertificates) > 0 && state.PeerCertificates[0].SerialNumber.Cmp(cert2.serial) == 0 {
				rotated = true
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !rotated {
		t.Fatal("timed out waiting for live TLS certificate rotation to serve cert2")
	}

	// Verify /metrics reports updated expiry and reload count == 1.
	metricsResp, err := h2Client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("HTTPS GET /metrics error = %v", err)
	}
	metricsBodyBytes, _ := io.ReadAll(metricsResp.Body)
	metricsResp.Body.Close()
	metricsText := string(metricsBodyBytes)
	wantExpiry := "cardiscope_tls_cert_expiry_timestamp_seconds " + strconv.FormatInt(cert2.leaf.NotAfter.UTC().Unix(), 10) + "\n"
	if !strings.Contains(metricsText, wantExpiry) {
		t.Errorf("HTTPS /metrics missing updated expiry %q:\n%s", wantExpiry, metricsText)
	}
	if !strings.Contains(metricsText, `cardiscope_tls_cert_reloads_total{result="ok"} 1`+"\n") {
		t.Errorf("HTTPS /metrics missing reload ok count 1:\n%s", metricsText)
	}

	// 7. Graceful drain returns 503 on /readyz and /api/v1/write over HTTPS.
	cancel()
	var readyz503, write503 bool
	drainDeadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(drainDeadline) && (!readyz503 || !write503) {
		if !readyz503 {
			resp, err := h2Client.Get(baseURL + "/readyz")
			if err == nil {
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(string(body), `"draining"`) {
					readyz503 = true
				}
			}
		}
		if !write503 {
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makeMinimalPRW2Snappy()))
			req.Header.Set("Content-Type", ingest.ContentTypePRW2)
			req.Header.Set("Content-Encoding", "snappy")
			resp, err := h2Client.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusServiceUnavailable {
					write503 = true
				}
			}
		}
		if !readyz503 || !write503 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !readyz503 || !write503 {
		t.Errorf("HTTPS drain 503: readyz=%v write=%v, want true/true", readyz503, write503)
	}

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("TLS server shutdown error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for TLS server graceful shutdown")
	}

	// 8. Verify https:// loopback banner and JSON stderr logs (including valid JSON ErrorLog lines).
	banner := stdout.String()
	if !strings.Contains(banner, "https://"+boundAddr) || !strings.Contains(banner, `url              = "https://`+boundAddr+`/api/v1/write"`) {
		t.Errorf("TLS loopback banner missing https:// URLs:\n%s", banner)
	}
	var sawListening bool
	for _, line := range strings.Split(strings.TrimSpace(stderr.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Errorf("stderr emitted non-JSON line %q: %v", line, err)
			continue
		}
		if obj["msg"] == "cardiscope listening" && obj["scheme"] == "https" && obj["tls_enabled"] == true {
			sawListening = true
		}
	}
	if !sawListening {
		t.Errorf("stderr missing JSON listening log with scheme=https and tls_enabled=true:\n%s", stderr.String())
	}
}

func TestRunNativeTLSAuthSecureCookieAndAdminMetrics(t *testing.T) {
	now := time.Now().UTC()
	cert := generateTestCert(t, 2001, now.Add(-time.Hour), now.Add(24*time.Hour), []string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1")})
	certPath, keyPath := writeCertPair(t, t.TempDir(), "auth-srv", cert, 0o600)

	adminToken := strings.Repeat("t", config.MinAuthTokenBytes)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr bytes.Buffer

	go func() {
		errCh <- runServer(
			ctx,
			[]string{
				"-listen", "127.0.0.1:0",
				"-tls-cert", certPath,
				"-tls-key", keyPath,
				"-cookie-secure=false",
			},
			envMap(map[string]string{
				"CARDISCOPE_AUTH_TOKEN": adminToken,
			}),
			&stdout,
			&stderr,
			func(addr string) { addrCh <- addr },
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("auth TLS server exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for auth TLS server to bind")
	}

	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			ForceAttemptHTTP2: true,
			TLSClientConfig: &tls.Config{
				RootCAs:    cert.pool,
				MinVersion: tls.VersionTLS12,
			},
		},
	}
	baseURL := "https://" + boundAddr

	// 1. Login over native TLS sets Secure=true even though -cookie-secure=false.
	loginBody, _ := json.Marshal(api.LoginRequest{Token: adminToken})
	reqLogin, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/auth/login", bytes.NewReader(loginBody))
	reqLogin.Header.Set("Content-Type", "application/json")
	reqLogin.Header.Set(workspace.HeaderCSRF, "1")
	respLogin, err := client.Do(reqLogin)
	if err != nil {
		t.Fatalf("HTTPS POST /auth/login error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respLogin.Body)
	respLogin.Body.Close()
	if respLogin.StatusCode != http.StatusOK {
		t.Fatalf("HTTPS POST /auth/login status = %d, want 200", respLogin.StatusCode)
	}
	var sid *http.Cookie
	for _, c := range respLogin.Cookies() {
		if c.Name == workspace.CookieName {
			sid = c
		}
	}
	if sid == nil || !sid.Secure || !sid.HttpOnly || sid.SameSite != http.SameSiteStrictMode {
		t.Fatalf("native TLS login cookie = %+v, want Secure=true HttpOnly=true SameSite=Strict", sid)
	}

	// 2. Logout over native TLS also sets Secure=true on the clearing cookie.
	reqLogout, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/auth/logout", nil)
	reqLogout.Header.Set(workspace.HeaderCSRF, "1")
	reqLogout.AddCookie(sid)
	respLogout, err := client.Do(reqLogout)
	if err != nil {
		t.Fatalf("HTTPS POST /auth/logout error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respLogout.Body)
	respLogout.Body.Close()
	var clearSid *http.Cookie
	for _, c := range respLogout.Cookies() {
		if c.Name == workspace.CookieName {
			clearSid = c
		}
	}
	if clearSid == nil || !clearSid.Secure {
		t.Fatalf("native TLS logout cookie = %+v, want Secure=true", clearSid)
	}

	// 3. GET /metrics with Admin Bearer over HTTPS exposes TLS expiry gauge.
	reqMetrics, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/metrics", nil)
	reqMetrics.Header.Set("Authorization", "Bearer "+adminToken)
	respMetrics, err := client.Do(reqMetrics)
	if err != nil {
		t.Fatalf("HTTPS GET /metrics error = %v", err)
	}
	mBytes, _ := io.ReadAll(respMetrics.Body)
	respMetrics.Body.Close()
	if respMetrics.StatusCode != http.StatusOK {
		t.Fatalf("HTTPS GET /metrics status = %d, want 200", respMetrics.StatusCode)
	}
	wantExpiry := "cardiscope_tls_cert_expiry_timestamp_seconds " + strconv.FormatInt(cert.leaf.NotAfter.UTC().Unix(), 10) + "\n"
	if !strings.Contains(string(mBytes), wantExpiry) {
		t.Errorf("auth HTTPS /metrics missing %q:\n%s", wantExpiry, string(mBytes))
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("auth TLS server shutdown error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for auth TLS server shutdown")
	}
}

func TestMainDisklessForwardingOptInSecretZeroingAndShutdown(t *testing.T) {
	var (
		dsMu       sync.Mutex
		dsReceived [][]byte
		dsAuth     string
	)
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		dsMu.Lock()
		dsReceived = append(dsReceived, body)
		dsAuth = r.Header.Get("Authorization")
		dsMu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer downstream.Close()

	// Add a sensitive query string to verify startup logs strip it.
	targetURL := downstream.URL + "/api/v1/write?token=super-secret-query-param"
	bearerVal := "super-secret-forward-bearer"

	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- runServer(
			ctx,
			[]string{
				"-listen", "127.0.0.1:0",
				"-history-retention", "0s",
				"-forward-url", targetURL,
			},
			func(k string) string {
				if k == "CARDISCOPE_FORWARD_BEARER_TOKEN" {
					return bearerVal
				}
				return ""
			},
			&stdout,
			&stderr,
			func(addr string) { addrCh <- addr },
		)
	}()

	var addr string
	select {
	case addr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("runServer exited early: %v\nstderr:\n%s", err, stderr.String())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server startup")
	}

	baseURL := "http://" + addr
	client := &http.Client{Timeout: 5 * time.Second}

	// Build a minimal PRW 2.0 batch with 2 series (keep_me + drop_me).
	makeWriteBody := func() []byte {
		syms := []string{"", "__name__", "keep_me", "drop_me", "job", "demo"}
		var raw []byte
		for _, s := range syms {
			raw = protowire.AppendTag(raw, 4, protowire.BytesType)
			raw = protowire.AppendString(raw, s)
		}
		appendTS := func(nameIdx uint64, val float64) {
			var labelsPacked []byte
			labelsPacked = protowire.AppendVarint(labelsPacked, 1)
			labelsPacked = protowire.AppendVarint(labelsPacked, nameIdx)
			labelsPacked = protowire.AppendVarint(labelsPacked, 4)
			labelsPacked = protowire.AppendVarint(labelsPacked, 5)
			var sample []byte
			sample = protowire.AppendTag(sample, 1, protowire.Fixed64Type)
			sample = protowire.AppendFixed64(sample, math.Float64bits(val))
			sample = protowire.AppendTag(sample, 2, protowire.VarintType)
			sample = protowire.AppendVarint(sample, uint64(1_700_000_000_000))
			var ts []byte
			ts = protowire.AppendTag(ts, 1, protowire.BytesType)
			ts = protowire.AppendBytes(ts, labelsPacked)
			ts = protowire.AppendTag(ts, 2, protowire.BytesType)
			ts = protowire.AppendBytes(ts, sample)
			raw = protowire.AppendTag(raw, 5, protowire.BytesType)
			raw = protowire.AppendBytes(raw, ts)
		}
		appendTS(2, 1.0)
		appendTS(3, 2.0)
		return snappy.Encode(nil, raw)
	}

	postWrite := func() int {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makeWriteBody()))
		req.Header.Set("Content-Type", pipeline.ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST /api/v1/write: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}

	// 1. Default session starts with enforce_forwarding: false -> zero egress to downstream.
	if code := postWrite(); code != http.StatusNoContent {
		t.Fatalf("write while preview-only status = %d, want 204", code)
	}
	dsMu.Lock()
	got0 := len(dsReceived)
	dsMu.Unlock()
	if got0 != 0 {
		t.Fatalf("expected 0 forwarded requests while enforce_forwarding=false, got %d", got0)
	}

	// 2. Install drop rule for drop_me and enable enforce_forwarding on the workspace.
	ruleJSON := `{"schema_version":1,"rules":[{"id":"r-drop","kind":"drop_metric","enabled":true,"metric":"drop_me","match_type":"exact"}]}`
	reqRules, _ := http.NewRequestWithContext(context.Background(), http.MethodPut, baseURL+"/api/v1/rules", strings.NewReader(ruleJSON))
	reqRules.Header.Set("Content-Type", "application/json")
	reqRules.Header.Set(workspace.HeaderCSRF, "1")
	reqRules.Header.Set("If-Match", `"0"`)
	respRules, err := client.Do(reqRules)
	if err != nil || respRules.StatusCode != http.StatusOK {
		t.Fatalf("PUT /rules failed: resp=%v err=%v", respRules, err)
	}
	respRules.Body.Close()

	reqPatch, _ := http.NewRequestWithContext(context.Background(), http.MethodPatch, baseURL+"/api/v1/workspace", strings.NewReader(`{"enforce_forwarding":true}`))
	reqPatch.Header.Set("Content-Type", "application/json")
	reqPatch.Header.Set(workspace.HeaderCSRF, "1")
	respPatch, err := client.Do(reqPatch)
	if err != nil || respPatch.StatusCode != http.StatusOK {
		t.Fatalf("PATCH enforce_forwarding failed: resp=%v err=%v", respPatch, err)
	}
	respPatch.Body.Close()

	// 3. Exposition paste must NEVER forward even when enforce_forwarding=true.
	reqExp, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/ingest/exposition", strings.NewReader("expo_only_metric 1\n"))
	reqExp.Header.Set("Content-Type", "text/plain")
	reqExp.Header.Set(workspace.HeaderCSRF, "1")
	respExp, err := client.Do(reqExp)
	if err != nil || respExp.StatusCode != http.StatusOK {
		t.Fatalf("POST exposition failed: resp=%v err=%v", respExp, err)
	}
	respExp.Body.Close()
	dsMu.Lock()
	gotAfterExpo := len(dsReceived)
	dsMu.Unlock()
	if gotAfterExpo != 0 {
		t.Fatalf("exposition paste forwarded %d requests, want 0", gotAfterExpo)
	}

	// 4. Remote-write with enforce_forwarding=true forwards ONLY keep_me (diskless -history-retention=0s!).
	if code := postWrite(); code != http.StatusNoContent {
		t.Fatalf("write while enforce=true status = %d, want 204", code)
	}
	dsMu.Lock()
	got1 := len(dsReceived)
	lastBody := dsReceived[len(dsReceived)-1]
	gotAuth := dsAuth
	dsMu.Unlock()
	if got1 != 1 {
		t.Fatalf("expected 1 forwarded request, got %d", got1)
	}
	if gotAuth != "Bearer "+bearerVal {
		t.Errorf("downstream Authorization = %q, want Bearer", gotAuth)
	}
	decWire, err := snappy.Decode(nil, lastBody)
	if err != nil {
		t.Fatalf("snappy.Decode forwarded payload: %v", err)
	}
	decRes, err := ingest.DecodePRW2WithOptions(decWire, ingest.PRW2ModeNone, ingest.DecodeOptions{RetainSamples: true})
	if err != nil {
		t.Fatalf("DecodePRW2 forwarded payload: %v", err)
	}
	if len(decRes.Batch.Series) != 1 || decRes.Batch.Series[0].Labels[0].Value != "keep_me" || len(decRes.Batch.FloatSamples) != 1 {
		t.Fatalf("unexpected forwarded series: %+v samples=%+v", decRes.Batch.Series, decRes.Batch.FloatSamples)
	}

	// 5. /metrics exposes forwarding counters and startup logs strip query & bearer secret.
	mResp, err := client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	mBytes, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	mText := string(mBytes)
	if !strings.Contains(mText, `cardiscope_forward_requests_total{protocol="prw2",outcome="ok"} 1`) ||
		!strings.Contains(mText, `cardiscope_forward_series_total{outcome="dropped"} 1`) ||
		!strings.Contains(mText, `cardiscope_forward_series_total{outcome="forwarded_unchanged"} 1`) {
		t.Errorf("/metrics missing forwarding counters:\n%s", mText)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("shutdown error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server shutdown")
	}

	logOut := stderr.String()
	if strings.Contains(logOut, "super-secret-query-param") || strings.Contains(logOut, bearerVal) {
		t.Fatalf("startup/runtime logs leaked secret or query param:\n%s", logOut)
	}
	if !strings.Contains(logOut, `"forward_enabled":true`) || !strings.Contains(logOut, `"forward_protocol":"auto"`) {
		t.Errorf("startup logs missing sanitised forwarding metadata:\n%s", logOut)
	}
}

// TestRunServerShutdownClosesUnusedNewConnections covers a client that opens
// a connection and sends nothing, as an HTTP client pool's spare dial or a
// browser preconnect does. net/http's Shutdown treats such a StateNew
// connection as busy until it is about five seconds old, which matched
// config.ShutdownTimeout, so graceful shutdown failed with a deadline error.
func TestRunServerShutdownClosesUnusedNewConnections(t *testing.T) {
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- runServer(ctx, []string{"-listen", "127.0.0.1:0", "-history-retention", "0s"},
			envMap(nil), &stdout, &stderr, func(addr string) { addrCh <- addr })
	}()

	var addr string
	select {
	case addr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("runServer exited early: %v\nstderr:\n%s", err, stderr.String())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server startup")
	}

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	// Make sure the server has accepted the connection before shutting down.
	waitForConnAccepted(t, addr)

	start := time.Now()
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("shutdown error = %v after %v", err, time.Since(start))
		}
	case <-time.After(config.ShutdownTimeout + 2*time.Second):
		t.Fatal("timed out waiting for server shutdown")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("shutdown took %v with one unused connection open, want under 2s", elapsed)
	}

	// The server must have closed the unused connection.
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("unused connection still open after shutdown")
	}
}

// waitForConnAccepted completes one request on a separate connection, which
// the server accepts after any connection dialled before it.
func waitForConnAccepted(t *testing.T, addr string) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

func TestRunScrapeStartupRefusalsAndGracefulShutdown(t *testing.T) {
	t.Run("startup refusals before binding sockets or creating scratch dirs", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
		}{
			{"bare wildcard allowlist", []string{"-listen", "127.0.0.1:0", "-scrape-enabled", "-scrape-allow-hosts", "*"}},
			{"tier 1 IMDS IP", []string{"-listen", "127.0.0.1:0", "-scrape-enabled", "-scrape-allow-private", "-scrape-allow-hosts", "169.254.169.254"}},
			{"tier 2 loopback without allow-private", []string{"-listen", "127.0.0.1:0", "-scrape-enabled", "-scrape-allow-hosts", "127.0.0.1:9100"}},
			{"loopback wildcard allowed-hosts conflict", []string{"-listen", "127.0.0.1:0", "-allowed-hosts", "*", "-scrape-enabled", "-scrape-allow-hosts", "exporter.example.com"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := filepath.Join(t.TempDir(), "should-not-be-created")
				args := append(append([]string{}, tc.args...), "-data-dir", dataDir)
				var stdout, stderr bytes.Buffer
				if err := run(context.Background(), args, envMap(nil), &stdout, &stderr); err == nil {
					t.Fatalf("run(%v) succeeded, want fail-closed error", args)
				}
				if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
					t.Errorf("data-dir %s was created before scrape policy validation failed", dataDir)
				}
			})
		}
	})

	t.Run("active interval scraper ingests into catalogue and history and shuts down cleanly", func(t *testing.T) {
		exporter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			_, _ = io.WriteString(w, "# TYPE scraped_e2e_total counter\nscraped_e2e_total{env=\"staging\"} 12\n")
		}))
		defer exporter.Close()

		_, expPort, err := net.SplitHostPort(strings.TrimPrefix(exporter.URL, "http://"))
		if err != nil {
			t.Fatalf("split exporter addr: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		addrCh := make(chan string, 1)
		errCh := make(chan error, 1)
		var stdout, stderr bytes.Buffer

		go func() {
			errCh <- runServer(
				ctx,
				[]string{
					"-listen", "127.0.0.1:0",
					"-data-dir", t.TempDir(),
					"-scrape-enabled",
					"-scrape-allow-private",
					"-scrape-allow-hosts", "127.0.0.1:" + expPort,
				},
				envMap(nil),
				&stdout,
				&stderr,
				func(addr string) { addrCh <- addr },
			)
		}()

		var boundAddr string
		select {
		case boundAddr = <-addrCh:
		case runErr := <-errCh:
			t.Fatalf("server exited early: %v", runErr)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for server bind")
		}

		client := &http.Client{Timeout: 3 * time.Second}
		baseURL := "http://" + boundAddr

		// 1. Create an interval scrape target.
		createBody := fmt.Sprintf(`{"url":%q,"interval_seconds":5}`, exporter.URL+"/metrics")
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/scrape/targets", strings.NewReader(createBody))
		if err != nil {
			t.Fatalf("new create target req: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(workspace.HeaderCSRF, "1")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST /scrape/targets error = %v", err)
		}
		respBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("POST /scrape/targets status = %d body = %s, want 201", resp.StatusCode, string(respBody))
		}

		// 2. Wait for immediate first scrape to populate catalogue and /metrics.
		deadline := time.Now().Add(3 * time.Second)
		var captured int64
		for time.Now().Before(deadline) {
			sumResp, err := client.Get(baseURL + "/api/v1/summary")
			if err == nil {
				var sum api.SummaryResponse
				if json.NewDecoder(sumResp.Body).Decode(&sum) == nil {
					captured = sum.Ingest.CapturedSeries
				}
				sumResp.Body.Close()
				if captured >= 1 {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		if captured < 1 {
			t.Fatalf("CapturedSeries = %d after interval scrape, want >= 1", captured)
		}

		// 3. /metrics exposes scrape gauges and counters without leaking target URL.
		mResp, err := client.Get(baseURL + "/metrics")
		if err != nil {
			t.Fatalf("GET /metrics error = %v", err)
		}
		mBodyBytes, _ := io.ReadAll(mResp.Body)
		mResp.Body.Close()
		mBody := string(mBodyBytes)
		if !strings.Contains(mBody, "cardiscope_scrape_targets_active 1\n") {
			t.Errorf("/metrics missing cardiscope_scrape_targets_active 1:\n%s", mBody)
		}
		if !strings.Contains(mBody, `cardiscope_scrape_requests_total{mode="interval",outcome="ok"} `) {
			t.Errorf("/metrics missing interval ok counter:\n%s", mBody)
		}
		if strings.Contains(mBody, exporter.URL) || strings.Contains(mBody, "scraped_e2e_total") {
			t.Errorf("/metrics leaked target URL or scraped metric name:\n%s", mBody)
		}

		// 4. Graceful shutdown cancels active interval scraper cleanly.
		cancel()
		select {
		case runErr := <-errCh:
			if runErr != nil {
				t.Fatalf("graceful shutdown error = %v", runErr)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for graceful shutdown with active interval target")
		}
		if !strings.Contains(stderr.String(), `"scrape_enabled":true`) {
			t.Errorf("startup log missing scrape_enabled=true: %s", stderr.String())
		}
	})
}

func TestRunScrapeNeverForwardsEvenWhenEnforceForwardingEnabled(t *testing.T) {
	var downstreamHits atomic.Int64
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamHits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer downstream.Close()

	exporter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "# TYPE scraped_no_fwd_total counter\nscraped_no_fwd_total{job=\"local\"} 7\n")
	}))
	defer exporter.Close()

	_, expPort, err := net.SplitHostPort(strings.TrimPrefix(exporter.URL, "http://"))
	if err != nil {
		t.Fatalf("split exporter addr: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr bytes.Buffer

	go func() {
		errCh <- runServer(
			ctx,
			[]string{
				"-listen", "127.0.0.1:0",
				"-data-dir", t.TempDir(),
				"-forward-url", downstream.URL + "/api/v1/write",
				"-scrape-enabled",
				"-scrape-allow-private",
				"-scrape-allow-hosts", "127.0.0.1:" + expPort,
			},
			envMap(nil),
			&stdout,
			&stderr,
			func(addr string) { addrCh <- addr },
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case runErr := <-errCh:
		t.Fatalf("server exited early: %v", runErr)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server bind")
	}

	client := &http.Client{Timeout: 3 * time.Second}
	baseURL := "http://" + boundAddr

	// 1. Enable enforce_forwarding on the workspace.
	patchReq, err := http.NewRequestWithContext(context.Background(), http.MethodPatch, baseURL+"/api/v1/workspace", strings.NewReader(`{"enforce_forwarding":true}`))
	if err != nil {
		t.Fatalf("new patch req: %v", err)
	}
	patchReq.Header.Set("Content-Type", "application/json")
	patchReq.Header.Set(workspace.HeaderCSRF, "1")
	patchResp, err := client.Do(patchReq)
	if err != nil {
		t.Fatalf("PATCH /workspace error = %v", err)
	}
	_, _ = io.Copy(io.Discard, patchResp.Body)
	patchResp.Body.Close()
	if patchResp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH /workspace status = %d, want 200", patchResp.StatusCode)
	}

	// 2. Prove forwarding IS active on this session via POST /api/v1/write.
	writeReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(makePRW2SnappyAt("forwarded_prw2_total", time.Now().UTC().UnixMilli(), 1)))
	if err != nil {
		t.Fatalf("new write req: %v", err)
	}
	writeReq.Header.Set("Content-Type", ingest.ContentTypePRW2)
	writeReq.Header.Set("Content-Encoding", "snappy")
	writeResp, err := client.Do(writeReq)
	if err != nil {
		t.Fatalf("POST /api/v1/write error = %v", err)
	}
	_, _ = io.Copy(io.Discard, writeResp.Body)
	writeResp.Body.Close()
	if writeResp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST /api/v1/write status = %d, want 204", writeResp.StatusCode)
	}
	if got := downstreamHits.Load(); got != 1 {
		t.Fatalf("downstream hits after PRW2 write = %d, want 1", got)
	}

	// 3. One-shot scrape MUST ingest into catalogue without forwarding downstream.
	onceReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/scrape", strings.NewReader(fmt.Sprintf(`{"url":%q}`, exporter.URL+"/metrics")))
	if err != nil {
		t.Fatalf("new scrape-once req: %v", err)
	}
	onceReq.Header.Set("Content-Type", "application/json")
	onceReq.Header.Set(workspace.HeaderCSRF, "1")
	onceResp, err := client.Do(onceReq)
	if err != nil {
		t.Fatalf("POST /scrape error = %v", err)
	}
	onceBody, _ := io.ReadAll(onceResp.Body)
	onceResp.Body.Close()
	if onceResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /scrape status = %d body = %s, want 200", onceResp.StatusCode, string(onceBody))
	}

	// 4. Interval scrape MUST also ingest without forwarding downstream.
	targetReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/scrape/targets", strings.NewReader(fmt.Sprintf(`{"url":%q,"interval_seconds":5}`, exporter.URL+"/metrics")))
	if err != nil {
		t.Fatalf("new create target req: %v", err)
	}
	targetReq.Header.Set("Content-Type", "application/json")
	targetReq.Header.Set(workspace.HeaderCSRF, "1")
	targetResp, err := client.Do(targetReq)
	if err != nil {
		t.Fatalf("POST /scrape/targets error = %v", err)
	}
	targetBody, _ := io.ReadAll(targetResp.Body)
	targetResp.Body.Close()
	if targetResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /scrape/targets status = %d body = %s, want 201", targetResp.StatusCode, string(targetBody))
	}

	// Wait for the immediate first interval scrape to complete.
	deadline := time.Now().Add(3 * time.Second)
	var intervalOK bool
	for time.Now().Before(deadline) {
		mResp, mErr := client.Get(baseURL + "/metrics")
		if mErr == nil {
			mBytes, _ := io.ReadAll(mResp.Body)
			mResp.Body.Close()
			if strings.Contains(string(mBytes), `cardiscope_scrape_requests_total{mode="interval",outcome="ok"} `) {
				intervalOK = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !intervalOK {
		t.Fatal("timed out waiting for immediate interval scrape to succeed")
	}

	// Verify both scraped series and PRW2 series are in the catalogue while downstream saw ONLY the PRW2 write.
	sumResp, err := client.Get(baseURL + "/api/v1/summary")
	if err != nil {
		t.Fatalf("GET /summary error = %v", err)
	}
	var sum api.SummaryResponse
	if err := json.NewDecoder(sumResp.Body).Decode(&sum); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	sumResp.Body.Close()
	if sum.Ingest.CapturedSeries < 2 {
		t.Fatalf("CapturedSeries = %d, want >= 2 (PRW2 + scraped)", sum.Ingest.CapturedSeries)
	}
	if got := downstreamHits.Load(); got != 1 {
		t.Fatalf("downstream hits after one-shot and interval scrapes = %d, want 1 (scrapes must never forward)", got)
	}

	cancel()
	select {
	case runErr := <-errCh:
		if runErr != nil {
			t.Fatalf("shutdown error = %v", runErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for shutdown")
	}
}

// TestMemoryLimitWarningThreshold pins the GOMEMLIMIT startup warning to
// 1600 MiB per 1,000,000 series (#117): 1600 MiB at the 1M default and
// 400 MiB at 250,000; an unset limit never warns.
func TestMemoryLimitWarningThreshold(t *testing.T) {
	const mib = int64(1) << 20
	cases := []struct {
		name          string
		limit         int64
		maxSeries     int
		wantSuggested int64
		wantWarn      bool
	}{
		{"1M default at 1600MiB", 1600 * mib, 1_000_000, 1600 * mib, false},
		{"1M default at 400MiB", 400 * mib, 1_000_000, 1600 * mib, true},
		{"1M default one byte short", 1600*mib - 1, 1_000_000, 1600 * mib, true},
		{"250k at 400MiB", 400 * mib, 250_000, 400 * mib, false},
		{"250k at 300MiB", 300 * mib, 250_000, 400 * mib, true},
		{"unset", math.MaxInt64, 1_000_000, 1600 * mib, false},
	}
	for _, tc := range cases {
		suggested, warn := memoryLimitWarning(tc.limit, tc.maxSeries)
		if suggested != tc.wantSuggested || warn != tc.wantWarn {
			t.Errorf("%s: memoryLimitWarning(%d, %d) = (%d, %v), want (%d, %v)",
				tc.name, tc.limit, tc.maxSeries, suggested, warn, tc.wantSuggested, tc.wantWarn)
		}
	}
}

// TestStartupWarnsWhenGOMEMLIMITBelowSeriesCap proves startup logs one WARN
// naming both values when the runtime memory limit is below the size the
// -max-series cap needs, and none when the cap fits the limit.
func TestStartupWarnsWhenGOMEMLIMITBelowSeriesCap(t *testing.T) {
	const limit = int64(400) << 20
	prev := debug.SetMemoryLimit(limit)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })

	start := func(args []string) string {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		var stdout, stderr bytes.Buffer
		ready := make(chan struct{})
		errCh := make(chan error, 1)
		go func() {
			errCh <- runServer(ctx, args, envMap(nil), &stdout, &stderr, func(string) { close(ready) })
		}()
		select {
		case <-ready:
		case err := <-errCh:
			cancel()
			t.Fatalf("server exited early: %v", err)
		case <-time.After(10 * time.Second):
			cancel()
			t.Fatal("timed out waiting for server to bind")
		}
		cancel()
		select {
		case <-errCh:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for server shutdown")
		}
		return stderr.String()
	}

	logs := start([]string{"-listen", "127.0.0.1:0", "-history-retention", "0s"})
	var warns []map[string]any
	for line := range strings.Lines(logs) {
		if !strings.Contains(line, "GOMEMLIMIT") {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line is not JSON: %v", err)
		}
		warns = append(warns, rec)
	}
	if len(warns) != 1 {
		t.Fatalf("GOMEMLIMIT warnings = %d, want 1; logs:\n%s", len(warns), logs)
	}
	w := warns[0]
	if w["level"] != "WARN" {
		t.Errorf("level = %v, want WARN", w["level"])
	}
	if got, _ := w["gomemlimit_bytes"].(float64); int64(got) != limit {
		t.Errorf("gomemlimit_bytes = %v, want %d", w["gomemlimit_bytes"], limit)
	}
	if got, _ := w["suggested_bytes"].(float64); int64(got) != int64(1600)<<20 {
		t.Errorf("suggested_bytes = %v, want %d", w["suggested_bytes"], int64(1600)<<20)
	}
	if got, _ := w["max_series"].(float64); int(got) != 1_000_000 {
		t.Errorf("max_series = %v, want 1000000", w["max_series"])
	}

	if logs := start([]string{"-listen", "127.0.0.1:0", "-history-retention", "0s", "-max-series", "250000"}); strings.Contains(logs, "GOMEMLIMIT") {
		t.Errorf("-max-series 250000 under GOMEMLIMIT=400MiB warned; logs:\n%s", logs)
	}
}
