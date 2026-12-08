// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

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

func (b *syncBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func TestRunAuthTokenFileReloadWithoutRestart(t *testing.T) {
	sources := []struct {
		name string
		args func(tokFile string) []string
		env  func(tokFile string) map[string]string
	}{
		{
			name: "-auth-token-file",
			args: func(tokFile string) []string {
				return []string{"-listen", "127.0.0.1:0", "-auth-token-file", tokFile}
			},
			env: func(string) map[string]string { return nil },
		},
		{
			name: "CARDISCOPE_AUTH_TOKEN_FILE",
			args: func(string) []string {
				return []string{"-listen", "127.0.0.1:0"}
			},
			env: func(tokFile string) map[string]string {
				return map[string]string{"CARDISCOPE_AUTH_TOKEN_FILE": tokFile}
			},
		},
	}

	for _, src := range sources {
		t.Run(src.name, func(t *testing.T) {
			dir := t.TempDir()
			tokFile := filepath.Join(dir, "auth-token")
			tok1 := "token-one-synthetic-0123456789abcdef"
			tok2 := "token-two-synthetic-fedcba9876543210"
			if err := os.WriteFile(tokFile, []byte(tok1+"\n"), 0o600); err != nil {
				t.Fatalf("write initial token file: %v", err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			addrCh := make(chan string, 1)
			errCh := make(chan error, 1)
			var stdout, stderr syncBuffer

			go func() {
				errCh <- runServerWithOptions(
					ctx,
					src.args(tokFile),
					envMap(src.env(tokFile)),
					&stdout,
					&stderr,
					serverOptions{
						onListening:             func(addr string) { addrCh <- addr },
						authTokenReloadInterval: 20 * time.Millisecond,
					},
				)
			}()

			var boundAddr string
			select {
			case boundAddr = <-addrCh:
			case err := <-errCh:
				t.Fatalf("server exited early: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for server to bind")
			}

			client := &http.Client{Timeout: 3 * time.Second}
			baseURL := "http://" + boundAddr

			doBearer := func(method, path, tok string) int {
				t.Helper()
				req, err := http.NewRequestWithContext(context.Background(), method, baseURL+path, nil)
				if err != nil {
					t.Fatalf("new request: %v", err)
				}
				req.Header.Set("Authorization", "Bearer "+tok)
				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("%s %s: %v", method, path, err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				return resp.StatusCode
			}

			doWrite := func(authSetup func(*http.Request)) int {
				t.Helper()
				body := makeMinimalPRW2Snappy()
				req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(body))
				if err != nil {
					t.Fatalf("new write request: %v", err)
				}
				req.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")
				req.Header.Set("Content-Encoding", "snappy")
				authSetup(req)
				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("POST /api/v1/write: %v", err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				return resp.StatusCode
			}

			doLogin := func(tok string) (int, *http.Cookie) {
				t.Helper()
				payload, _ := json.Marshal(map[string]string{"token": tok})
				req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/auth/login", bytes.NewReader(payload))
				if err != nil {
					t.Fatalf("new login request: %v", err)
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Cardiscope-CSRF", "1")
				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("POST /api/v1/auth/login: %v", err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				var sid *http.Cookie
				for _, c := range resp.Cookies() {
					if c.Name == "cardiscope_sid" {
						sid = c
					}
				}
				return resp.StatusCode, sid
			}

			// Verify initial token across API, /metrics, /api/v1/write (Bearer & Basic), and cookie login.
			if got := doBearer(http.MethodGet, "/api/v1/auth/me", tok1); got != http.StatusOK {
				t.Fatalf("initial tok1 /api/v1/auth/me = %d, want 200", got)
			}
			if got := doBearer(http.MethodGet, "/metrics", tok1); got != http.StatusOK {
				t.Fatalf("initial tok1 /metrics = %d, want 200", got)
			}
			if got := doWrite(func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+tok1) }); got != http.StatusNoContent {
				t.Fatalf("initial tok1 Bearer /api/v1/write = %d, want 204", got)
			}
			if got := doWrite(func(r *http.Request) { r.SetBasicAuth("alloy", tok1) }); got != http.StatusNoContent {
				t.Fatalf("initial tok1 Basic /api/v1/write = %d, want 204", got)
			}
			loginStatus1, oldCookie := doLogin(tok1)
			if loginStatus1 != http.StatusOK || oldCookie == nil {
				t.Fatalf("initial tok1 login = (%d, %v), want (200, cookie)", loginStatus1, oldCookie)
			}
			if got := doBearer(http.MethodGet, "/api/v1/auth/me", tok2); got != http.StatusUnauthorized {
				t.Fatalf("initial tok2 /api/v1/auth/me = %d, want 401", got)
			}

			// Rotate the token file atomically in place without restarting the server.
			tmpFile := filepath.Join(dir, "auth-token.tmp")
			if err := os.WriteFile(tmpFile, []byte(tok2+"\r\n"), 0o600); err != nil {
				t.Fatalf("write rotated tmp token file: %v", err)
			}
			if err := os.Rename(tmpFile, tokFile); err != nil {
				t.Fatalf("rename rotated token file: %v", err)
			}

			deadline := time.Now().Add(2 * time.Second)
			var gotOld, gotNew int
			for time.Now().Before(deadline) {
				gotOld = doBearer(http.MethodGet, "/api/v1/auth/me", tok1)
				gotNew = doBearer(http.MethodGet, "/api/v1/auth/me", tok2)
				if gotOld == http.StatusUnauthorized && gotNew == http.StatusOK {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			if gotOld != http.StatusUnauthorized || gotNew != http.StatusOK {
				t.Fatalf("after token rotation without restart: old token status = %d (want 401), new token status = %d (want 200)", gotOld, gotNew)
			}

			// Old token must be refused on every authenticated route, and old cookie must be revoked.
			if got := doBearer(http.MethodGet, "/metrics", tok1); got != http.StatusUnauthorized {
				t.Errorf("post-rotation tok1 /metrics = %d, want 401", got)
			}
			if got := doWrite(func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+tok1) }); got != http.StatusUnauthorized {
				t.Errorf("post-rotation tok1 Bearer /api/v1/write = %d, want 401", got)
			}
			if got := doWrite(func(r *http.Request) { r.SetBasicAuth("alloy", tok1) }); got != http.StatusUnauthorized {
				t.Errorf("post-rotation tok1 Basic /api/v1/write = %d, want 401", got)
			}
			if st, _ := doLogin(tok1); st != http.StatusUnauthorized {
				t.Errorf("post-rotation tok1 login = %d, want 401", st)
			}

			cookieReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/auth/me", nil)
			cookieReq.AddCookie(oldCookie)
			cookieResp, err := client.Do(cookieReq)
			if err != nil {
				t.Fatalf("GET /api/v1/auth/me with old cookie: %v", err)
			}
			_, _ = io.Copy(io.Discard, cookieResp.Body)
			cookieResp.Body.Close()
			if cookieResp.StatusCode != http.StatusUnauthorized {
				t.Errorf("post-rotation old login cookie status = %d, want 401", cookieResp.StatusCode)
			}

			// New token must be accepted on every authenticated route.
			if got := doBearer(http.MethodGet, "/metrics", tok2); got != http.StatusOK {
				t.Errorf("post-rotation tok2 /metrics = %d, want 200", got)
			}
			if got := doWrite(func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+tok2) }); got != http.StatusNoContent {
				t.Errorf("post-rotation tok2 Bearer /api/v1/write = %d, want 204", got)
			}
			if got := doWrite(func(r *http.Request) { r.SetBasicAuth("alloy", tok2) }); got != http.StatusNoContent {
				t.Errorf("post-rotation tok2 Basic /api/v1/write = %d, want 204", got)
			}
			if st, newCookie := doLogin(tok2); st != http.StatusOK || newCookie == nil {
				t.Errorf("post-rotation tok2 login = (%d, %v), want (200, cookie)", st, newCookie)
			}

			// Verify captured in-memory catalogue survived rotation without restart.
			sumReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/summary", nil)
			sumReq.Header.Set("Authorization", "Bearer "+tok2)
			sumResp, err := client.Do(sumReq)
			if err != nil {
				t.Fatalf("GET /api/v1/summary: %v", err)
			}
			sumBody, _ := io.ReadAll(sumResp.Body)
			sumResp.Body.Close()
			if sumResp.StatusCode != http.StatusOK {
				t.Fatalf("GET /api/v1/summary = %d, want 200", sumResp.StatusCode)
			}
			var summary struct {
				Ingest struct {
					CapturedSeries int64 `json:"captured_series"`
				} `json:"ingest"`
			}
			if err := json.Unmarshal(sumBody, &summary); err != nil {
				t.Fatalf("decode summary: %v", err)
			}
			if summary.Ingest.CapturedSeries < 1 {
				t.Errorf("ingest.captured_series = %d, want >= 1 (catalogue must survive rotation)", summary.Ingest.CapturedSeries)
			}

			cancel()
			select {
			case err := <-errCh:
				if err != nil {
					t.Fatalf("server shutdown error = %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for server shutdown")
			}

			logs := stderr.String()
			if !strings.Contains(logs, "reloaded auth token from -auth-token-file") {
				t.Errorf("logs missing reload info message:\n%s", logs)
			}
			if strings.Contains(logs, tok1) || strings.Contains(logs, tok2) {
				t.Errorf("server logs leaked a token value:\n%s", logs)
			}
		})
	}
}

func TestRunAuthTokenFileInvalidReloadKeepsCurrentTokenAndLogsSafely(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "auth-token")
	tok1 := "initial-valid-token-0123456789abcdef"
	tok2 := "recovered-valid-token-fedcba98765432"
	if err := os.WriteFile(tokFile, []byte(tok1+"\n"), 0o600); err != nil {
		t.Fatalf("write initial token file: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr syncBuffer

	go func() {
		errCh <- runServerWithOptions(
			ctx,
			[]string{"-listen", "127.0.0.1:0", "-auth-token-file", tokFile},
			envMap(nil),
			&stdout,
			&stderr,
			serverOptions{
				onListening:             func(addr string) { addrCh <- addr },
				authTokenReloadInterval: 15 * time.Millisecond,
			},
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("server exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server to bind")
	}

	client := &http.Client{Timeout: 2 * time.Second}
	baseURL := "http://" + boundAddr

	checkAuthMe := func(tb testing.TB, tok string) int {
		tb.Helper()
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/auth/me", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := client.Do(req)
		if err != nil {
			tb.Fatalf("GET /api/v1/auth/me: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}

	checkLogin := func(tb testing.TB, tok string) int {
		tb.Helper()
		body, _ := json.Marshal(map[string]string{"token": tok})
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/auth/login", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Cardiscope-CSRF", "1")
		resp, err := client.Do(req)
		if err != nil {
			tb.Fatalf("POST /api/v1/auth/login: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}

	// Mint a login cookie under tok1; failed reloads must keep it valid.
	payload, _ := json.Marshal(map[string]string{"token": tok1})
	loginReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, baseURL+"/api/v1/auth/login", bytes.NewReader(payload))
	loginReq.Header.Set("Content-Type", "application/json")
	loginReq.Header.Set("X-Cardiscope-CSRF", "1")
	loginResp, err := client.Do(loginReq)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	_, _ = io.Copy(io.Discard, loginResp.Body)
	loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK {
		t.Fatalf("initial login status = %d, want 200", loginResp.StatusCode)
	}
	var cookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		if c.Name == "cardiscope_sid" {
			cookie = c
		}
	}
	if cookie == nil {
		t.Fatal("initial login did not set cardiscope_sid cookie")
	}

	shortSecret := "too-short-secret-value-123456"
	multilineSecret := "first-line-0123456789abcdefghijkl\nsecond-line-secret-value"
	oversizedSecret := strings.Repeat("O", (64<<10)+1)

	cases := []struct {
		name        string
		mutate      func(t *testing.T)
		wantReason  string
		forbidden   string
		candidateOK string
	}{
		{
			name: "empty file",
			mutate: func(t *testing.T) {
				if err := os.WriteFile(tokFile, nil, 0o600); err != nil {
					t.Fatalf("write empty file: %v", err)
				}
			},
			wantReason: `"reason":"empty"`,
		},
		{
			name: "too short token",
			mutate: func(t *testing.T) {
				if err := os.WriteFile(tokFile, []byte(shortSecret+"\n"), 0o600); err != nil {
					t.Fatalf("write short file: %v", err)
				}
			},
			wantReason:  `"reason":"too_short"`,
			forbidden:   shortSecret,
			candidateOK: shortSecret,
		},
		{
			name: "embedded newline",
			mutate: func(t *testing.T) {
				if err := os.WriteFile(tokFile, []byte(multilineSecret), 0o600); err != nil {
					t.Fatalf("write multiline file: %v", err)
				}
			},
			wantReason:  `"reason":"invalid_characters"`,
			forbidden:   "second-line-secret-value",
			candidateOK: multilineSecret,
		},
		{
			name: "oversized file",
			mutate: func(t *testing.T) {
				if err := os.WriteFile(tokFile, []byte(oversizedSecret), 0o600); err != nil {
					t.Fatalf("write oversized file: %v", err)
				}
			},
			wantReason: `"reason":"too_large"`,
			forbidden:  strings.Repeat("O", 64),
		},
		{
			name: "missing file",
			mutate: func(t *testing.T) {
				if err := os.Remove(tokFile); err != nil {
					t.Fatalf("remove token file: %v", err)
				}
			},
			wantReason: `"reason":"unreadable"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stderr.Reset()
			tc.mutate(t)

			deadline := time.Now().Add(2 * time.Second)
			var logs string
			for time.Now().Before(deadline) {
				logs = stderr.String()
				if strings.Contains(logs, "-auth-token-file") && strings.Contains(logs, tc.wantReason) {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			if !strings.Contains(logs, `"level":"WARN"`) || !strings.Contains(logs, "-auth-token-file") || !strings.Contains(logs, tc.wantReason) {
				t.Fatalf("expected WARN naming -auth-token-file with %s, got logs:\n%s", tc.wantReason, logs)
			}
			if strings.Contains(logs, tok1) {
				t.Errorf("logs leaked current token:\n%s", logs)
			}
			if tc.forbidden != "" && strings.Contains(logs, tc.forbidden) {
				t.Errorf("logs leaked invalid candidate token:\n%s", logs)
			}

			// Current token and existing cookie must still work.
			if got := checkAuthMe(t, tok1); got != http.StatusOK {
				t.Errorf("current token after %s = %d, want 200", tc.name, got)
			}
			if tc.candidateOK != "" {
				if got := checkLogin(t, tc.candidateOK); got != http.StatusUnauthorized {
					t.Errorf("invalid candidate token login after %s = %d, want 401", tc.name, got)
				}
			}
			cReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/auth/me", nil)
			cReq.AddCookie(cookie)
			cResp, err := client.Do(cReq)
			if err != nil {
				t.Fatalf("cookie request after %s: %v", tc.name, err)
			}
			_, _ = io.Copy(io.Discard, cResp.Body)
			cResp.Body.Close()
			if cResp.StatusCode != http.StatusOK {
				t.Errorf("existing cookie after %s = %d, want 200", tc.name, cResp.StatusCode)
			}
		})
	}

	// Recovery: writing a valid replacement token rotates cleanly.
	stderr.Reset()
	if err := os.WriteFile(tokFile, []byte(tok2+"\n"), 0o600); err != nil {
		t.Fatalf("write recovered token: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if checkAuthMe(t, tok2) == http.StatusOK && checkAuthMe(t, tok1) == http.StatusUnauthorized {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := checkAuthMe(t, tok2); got != http.StatusOK {
		t.Fatalf("recovered tok2 = %d, want 200", got)
	}
	if got := checkAuthMe(t, tok1); got != http.StatusUnauthorized {
		t.Fatalf("old tok1 after recovery = %d, want 401", got)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("server shutdown error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server shutdown")
	}

	finalLogs := stderr.String()
	if strings.Contains(finalLogs, tok1) || strings.Contains(finalLogs, tok2) {
		t.Errorf("recovery logs leaked token value:\n%s", finalLogs)
	}
}

func TestRunStaticAuthTokenStaysStatic(t *testing.T) {
	staticTok := "static-token-synthetic-0123456789abc"
	otherTok := "other-token-synthetic-fedcba98765432"

	cases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{
			name: "-auth-token",
			args: []string{"-listen", "127.0.0.1:0", "-auth-token", staticTok},
		},
		{
			name: "CARDISCOPE_AUTH_TOKEN",
			args: []string{"-listen", "127.0.0.1:0"},
			env:  map[string]string{"CARDISCOPE_AUTH_TOKEN": staticTok},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			addrCh := make(chan string, 1)
			errCh := make(chan error, 1)
			var stdout, stderr syncBuffer

			go func() {
				errCh <- runServerWithOptions(
					ctx,
					tc.args,
					envMap(tc.env),
					&stdout,
					&stderr,
					serverOptions{
						onListening:             func(addr string) { addrCh <- addr },
						authTokenReloadInterval: 10 * time.Millisecond,
					},
				)
			}()

			var boundAddr string
			select {
			case boundAddr = <-addrCh:
			case err := <-errCh:
				t.Fatalf("server exited early: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for server to bind")
			}

			client := &http.Client{Timeout: 2 * time.Second}
			baseURL := "http://" + boundAddr

			// Wait across several reload intervals to verify no background reload logs or failures occur.
			time.Sleep(50 * time.Millisecond)

			for _, check := range []struct {
				tok  string
				want int
			}{
				{staticTok, http.StatusOK},
				{otherTok, http.StatusUnauthorized},
			} {
				req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/auth/me", nil)
				req.Header.Set("Authorization", "Bearer "+check.tok)
				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("GET /api/v1/auth/me: %v", err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != check.want {
					t.Errorf("status = %d, want %d", resp.StatusCode, check.want)
				}
			}

			cancel()
			select {
			case err := <-errCh:
				if err != nil {
					t.Fatalf("server shutdown error = %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for server shutdown")
			}

			logs := stderr.String()
			if strings.Contains(logs, "-auth-token-file") {
				t.Errorf("static token mode unexpectedly logged -auth-token-file activity:\n%s", logs)
			}
			if strings.Contains(logs, staticTok) {
				t.Errorf("logs leaked static token:\n%s", logs)
			}
		})
	}
}

func TestRunAuthTokenFileConcurrentRequestsDuringRotations(t *testing.T) {
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "auth-token")
	tokens := []string{
		strings.Repeat("a", config.MinAuthTokenBytes),
		strings.Repeat("b", config.MinAuthTokenBytes),
		strings.Repeat("c", config.MinAuthTokenBytes),
		strings.Repeat("d", config.MinAuthTokenBytes),
		strings.Repeat("e", config.MinAuthTokenBytes),
	}
	if err := os.WriteFile(tokFile, []byte(tokens[0]+"\n"), 0o600); err != nil {
		t.Fatalf("write initial token: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	var stdout, stderr syncBuffer

	go func() {
		errCh <- runServerWithOptions(
			ctx,
			[]string{"-listen", "127.0.0.1:0", "-auth-token-file", tokFile},
			envMap(nil),
			&stdout,
			&stderr,
			serverOptions{
				onListening:             func(addr string) { addrCh <- addr },
				authTokenReloadInterval: 10 * time.Millisecond,
			},
		)
	}()

	var boundAddr string
	select {
	case boundAddr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("server exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server to bind")
	}

	baseURL := "http://" + boundAddr
	client := &http.Client{Timeout: 3 * time.Second}

	workCtx, stopWork := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	errReports := make(chan string, 16)

	for worker := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			i := id
			for workCtx.Err() == nil {
				tok := tokens[i%len(tokens)]
				i++
				path := "/api/v1/auth/me"
				if i%2 == 0 {
					path = "/metrics"
				}
				req, err := http.NewRequestWithContext(workCtx, http.MethodGet, baseURL+path, nil)
				if err != nil {
					return
				}
				req.Header.Set("Authorization", "Bearer "+tok)
				resp, err := client.Do(req)
				if err != nil {
					if workCtx.Err() != nil {
						return
					}
					select {
					case errReports <- err.Error():
					default:
					}
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusUnauthorized {
					select {
					case errReports <- "unexpected status " + resp.Status:
					default:
					}
					return
				}
			}
		}(worker)
	}

	// Repeatedly rotate the token file while HTTP requests are in flight.
	for _, tok := range tokens[1:] {
		tmp := filepath.Join(dir, "auth-token.next")
		if err := os.WriteFile(tmp, []byte(tok+"\n"), 0o600); err != nil {
			t.Fatalf("write next token: %v", err)
		}
		if err := os.Rename(tmp, tokFile); err != nil {
			t.Fatalf("rename next token: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}

	stopWork()
	wg.Wait()
	close(errReports)
	for msg := range errReports {
		t.Fatalf("concurrent request failed during rotation: %s", msg)
	}

	// Once settled on the final token, only tokens[len(tokens)-1] is accepted.
	finalTok := tokens[len(tokens)-1]
	checkAuthMe := func(tok string) int {
		t.Helper()
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/api/v1/auth/me", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET /api/v1/auth/me: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if checkAuthMe(finalTok) == http.StatusOK {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := checkAuthMe(finalTok); got != http.StatusOK {
		t.Fatalf("final token status = %d, want 200", got)
	}
	for i, prev := range tokens[:len(tokens)-1] {
		if got := checkAuthMe(prev); got != http.StatusUnauthorized {
			t.Errorf("previous token[%d] status = %d, want 401", i, got)
		}
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("server shutdown error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server shutdown")
	}

	logs := stderr.String()
	for i, tok := range tokens {
		if strings.Contains(logs, tok) {
			t.Errorf("logs leaked token[%d]:\n%s", i, logs)
		}
	}
}
