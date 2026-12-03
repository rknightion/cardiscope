// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/ingest"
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
