// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package main

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRunAuthTokenFileUnixSymlinkSwapFIFOAndPermissions(t *testing.T) {
	t.Run("container-style symlink swap with identical mtime rotates without restart", func(t *testing.T) {
		dir := t.TempDir()
		v1Dir := filepath.Join(dir, "..data_v1")
		v2Dir := filepath.Join(dir, "..data_v2")
		if err := os.Mkdir(v1Dir, 0o700); err != nil {
			t.Fatalf("mkdir v1: %v", err)
		}
		if err := os.Mkdir(v2Dir, 0o700); err != nil {
			t.Fatalf("mkdir v2: %v", err)
		}

		tok1 := "symlink-token-one-synthetic-01234567"
		tok2 := "symlink-token-two-synthetic-89abcdef"
		fixedTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

		v1Tok := filepath.Join(v1Dir, "token")
		v2Tok := filepath.Join(v2Dir, "token")
		if err := os.WriteFile(v1Tok, []byte(tok1+"\n"), 0o600); err != nil {
			t.Fatalf("write v1 token: %v", err)
		}
		if err := os.WriteFile(v2Tok, []byte(tok2+"\n"), 0o600); err != nil {
			t.Fatalf("write v2 token: %v", err)
		}
		if err := os.Chtimes(v1Tok, fixedTime, fixedTime); err != nil {
			t.Fatalf("chtimes v1: %v", err)
		}
		if err := os.Chtimes(v2Tok, fixedTime, fixedTime); err != nil {
			t.Fatalf("chtimes v2: %v", err)
		}

		dataLink := filepath.Join(dir, "..data")
		if err := os.Symlink(v1Dir, dataLink); err != nil {
			t.Fatalf("symlink ..data: %v", err)
		}
		tokLink := filepath.Join(dir, "token")
		if err := os.Symlink(filepath.Join("..data", "token"), tokLink); err != nil {
			t.Fatalf("symlink token: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		addrCh := make(chan string, 1)
		errCh := make(chan error, 1)
		var stdout, stderr syncBuffer

		go func() {
			errCh <- runServerWithOptions(
				ctx,
				[]string{"-listen", "127.0.0.1:0", "-auth-token-file", tokLink},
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

		if got := checkAuthMe(tok1); got != http.StatusOK {
			t.Fatalf("initial tok1 = %d, want 200", got)
		}

		// Atomically swap ..data -> ..data_v2 (target file has identical mtime).
		tmpLink := filepath.Join(dir, "..data_tmp")
		if err := os.Symlink(v2Dir, tmpLink); err != nil {
			t.Fatalf("symlink tmp: %v", err)
		}
		if err := os.Rename(tmpLink, dataLink); err != nil {
			t.Fatalf("atomic rename symlink: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if checkAuthMe(tok2) == http.StatusOK && checkAuthMe(tok1) == http.StatusUnauthorized {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if got := checkAuthMe(tok2); got != http.StatusOK {
			t.Fatalf("post-swap tok2 = %d, want 200", got)
		}
		if got := checkAuthMe(tok1); got != http.StatusUnauthorized {
			t.Fatalf("post-swap tok1 = %d, want 401", got)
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
		if strings.Contains(logs, tok1) || strings.Contains(logs, tok2) {
			t.Errorf("logs leaked symlink token:\n%s", logs)
		}
	})

	t.Run("FIFO replacement is rejected without blocking and keeps current token", func(t *testing.T) {
		dir := t.TempDir()
		tokFile := filepath.Join(dir, "auth-token")
		tok1 := "fifo-test-valid-token-0123456789abcd"
		if err := os.WriteFile(tokFile, []byte(tok1+"\n"), 0o600); err != nil {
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

		// Replace token file with a FIFO; reloader must reject non-regular without blocking.
		fifoPath := filepath.Join(dir, "auth-token.fifo")
		if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
			t.Fatalf("mkfifo: %v", err)
		}
		if err := os.Rename(fifoPath, tokFile); err != nil {
			t.Fatalf("rename fifo over token file: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if strings.Contains(stderr.String(), `"reason":"non_regular"`) {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		logs := stderr.String()
		if !strings.Contains(logs, "-auth-token-file") || !strings.Contains(logs, `"reason":"non_regular"`) {
			t.Fatalf("expected non_regular warning naming -auth-token-file, got:\n%s", logs)
		}

		client := &http.Client{Timeout: 2 * time.Second}
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+boundAddr+"/api/v1/auth/me", nil)
		req.Header.Set("Authorization", "Bearer "+tok1)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET /api/v1/auth/me: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("current token after FIFO replacement = %d, want 200", resp.StatusCode)
		}

		// Clean shutdown proves the reloader goroutine did not block on the FIFO.
		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("server shutdown error = %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("server shutdown timed out (reloader may have blocked on FIFO)")
		}
	})

	t.Run("unreadable chmod 0000 file keeps current token and recovers", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root bypasses chmod 0000 read denial")
		}

		dir := t.TempDir()
		tokFile := filepath.Join(dir, "auth-token")
		tok1 := "chmod-test-token-one-0123456789abcde"
		tok2 := "chmod-test-token-two-fedcba987654321"
		if err := os.WriteFile(tokFile, []byte(tok1+"\n"), 0o600); err != nil {
			t.Fatalf("write initial token: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(tokFile, 0o600) })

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

		if err := os.Chmod(tokFile, 0o000); err != nil {
			t.Fatalf("chmod 0000: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if strings.Contains(stderr.String(), `"reason":"unreadable"`) {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !strings.Contains(stderr.String(), "-auth-token-file") || !strings.Contains(stderr.String(), `"reason":"unreadable"`) {
			t.Fatalf("expected unreadable warning naming -auth-token-file, got:\n%s", stderr.String())
		}

		client := &http.Client{Timeout: 2 * time.Second}
		checkAuthMe := func(tok string) int {
			t.Helper()
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+boundAddr+"/api/v1/auth/me", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("GET /api/v1/auth/me: %v", err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			return resp.StatusCode
		}
		if got := checkAuthMe(tok1); got != http.StatusOK {
			t.Fatalf("tok1 while unreadable = %d, want 200", got)
		}

		// Restore permissions and rotate to tok2.
		if err := os.Chmod(tokFile, 0o600); err != nil {
			t.Fatalf("chmod 0600: %v", err)
		}
		if err := os.WriteFile(tokFile, []byte(tok2+"\n"), 0o600); err != nil {
			t.Fatalf("write tok2: %v", err)
		}

		deadline = time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if checkAuthMe(tok2) == http.StatusOK && checkAuthMe(tok1) == http.StatusUnauthorized {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if got := checkAuthMe(tok2); got != http.StatusOK {
			t.Fatalf("recovered tok2 = %d, want 200", got)
		}
		if got := checkAuthMe(tok1); got != http.StatusUnauthorized {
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
	})
}
