// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/api"
	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/session"
	"github.com/rknightion/cardiscope/internal/web"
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
	const fakeToken = "synthetic-admin-token-0123456789abcdef"

	cases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"non-loopback 0.0.0.0 without opt-in", []string{"-listen", "0.0.0.0:0"}, nil},
		{"empty host wildcard without opt-in", []string{"-listen", ":0"}, nil},
		{"admin-token-file rejected in M1", []string{"-listen", "127.0.0.1:0", "-admin-token-file", "/tmp/token"}, nil},
		{"CARDISCOPE_ADMIN_TOKEN rejected in M1", []string{"-listen", "127.0.0.1:0"}, map[string]string{"CARDISCOPE_ADMIN_TOKEN": fakeToken}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run(context.Background(), tc.args, envMap(tc.env), &stdout, &stderr)
			if err == nil {
				t.Fatalf("run(%v) succeeded, want fail-closed error", tc.args)
			}
			if strings.Contains(err.Error(), fakeToken) {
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
	sumResp, err := client.Get(baseURL + "/api/v1/sessions/default/summary")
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

	metricsResp, err := client.Get(baseURL + "/api/v1/sessions/default/metrics")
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

	detailResp, err := client.Get(fmt.Sprintf("%s/api/v1/sessions/default/metrics/%d", baseURL, slashID))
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

	reqNoCSRF, _ := http.NewRequestWithContext(context.Background(), http.MethodPut, baseURL+"/api/v1/sessions/default/rules", bytes.NewReader(rsBody))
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

	reqBasic, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/sessions/default/summary", nil)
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

	reqPut, _ := http.NewRequestWithContext(context.Background(), http.MethodPut, baseURL+"/api/v1/sessions/default/rules", bytes.NewReader(rsBody))
	reqPut.Header.Set("Content-Type", "application/json")
	reqPut.Header.Set(session.HeaderCSRF, "1")
	respPut, err := client.Do(reqPut)
	if err != nil {
		t.Fatalf("PUT /rules error = %v", err)
	}
	var putOut api.RulesPutResponse
	if err := json.NewDecoder(respPut.Body).Decode(&putOut); err != nil {
		t.Fatalf("decode PUT /rules: %v", err)
	}
	respPut.Body.Close()
	if respPut.StatusCode != http.StatusOK || putOut.Prediction.DroppedSeries != 1 || putOut.Prediction.CollapsedSeries != 1 || putOut.Prediction.AfterSeries != 1 {
		t.Fatalf("PUT /rules status=%d resp=%+v", respPut.StatusCode, putOut)
	}

	alloyResp, err := client.Get(baseURL + "/api/v1/sessions/default/emit/alloy?download=true")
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
	reqExp, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/sessions/default/ingest/exposition", strings.NewReader(expPayload))
	reqExp.Header.Set("Content-Type", "text/plain; version=0.0.4")
	reqExp.Header.Set(session.HeaderCSRF, "1")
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

	amResp, err := client.Get(baseURL + "/api/v1/sessions/default/emit/adaptive-metrics?download=true")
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

	amWrappedResp, err := client.Get(baseURL + "/api/v1/sessions/default/emit/adaptive-metrics")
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

	mdResp, err := client.Get(baseURL + "/api/v1/sessions/default/emit/summary?download=true")
	if err != nil {
		t.Fatalf("GET /emit/summary error = %v", err)
	}
	mdBytes, _ := io.ReadAll(mdResp.Body)
	mdResp.Body.Close()
	if mdResp.StatusCode != http.StatusOK || !strings.Contains(string(mdBytes), "# cardiscope Change Summary") {
		t.Fatalf("GET /emit/summary status=%d body=%s", mdResp.StatusCode, string(mdBytes))
	}

	// 5. Purge clears catalogue while leaving server healthy.
	reqPurge, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/sessions/default/purge", nil)
	reqPurge.Header.Set(session.HeaderCSRF, "1")
	respPurge, err := client.Do(reqPurge)
	if err != nil {
		t.Fatalf("POST /purge error = %v", err)
	}
	_, _ = io.Copy(io.Discard, respPurge.Body)
	respPurge.Body.Close()
	if respPurge.StatusCode != http.StatusOK {
		t.Errorf("POST /purge status = %d, want 200", respPurge.StatusCode)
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
