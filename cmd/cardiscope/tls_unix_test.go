// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package main

import (
	"bytes"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestTLSReloaderUnixFIFOSymlinkSwapAndKeyPermissions(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	cert1 := generateTestCert(t, 301, now.Add(-time.Hour), now.Add(24*time.Hour), []string{"unix.example.com"}, []net.IP{net.ParseIP("127.0.0.1")})
	cert2 := generateTestCert(t, 302, now.Add(-time.Hour), now.Add(48*time.Hour), []string{"unix.example.com"}, []net.IP{net.ParseIP("127.0.0.1")})

	t.Run("FIFO path is rejected without blocking", func(t *testing.T) {
		dir := t.TempDir()
		fifoPath := filepath.Join(dir, "cert.fifo")
		if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
			t.Fatalf("mkfifo: %v", err)
		}
		_, goodKey := writeCertPair(t, dir, "fifo-ref", cert1, 0o600)

		done := make(chan error, 1)
		go func() {
			_, err := newTLSReloaderWithOptions(fifoPath, goodKey, time.Hour, nil, nil, nowFn)
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("expected FIFO cert path to be rejected")
			}
			if !strings.Contains(err.Error(), "invalid -tls-cert") {
				t.Errorf("error = %q, want invalid -tls-cert", err.Error())
			}
		case <-time.After(2 * time.Second):
			t.Fatal("newTLSReloaderWithOptions blocked on FIFO path")
		}
	})

	t.Run("container-style symlink swap rotates certificate reliably", func(t *testing.T) {
		dir := t.TempDir()
		v1Dir := filepath.Join(dir, "..data_v1")
		v2Dir := filepath.Join(dir, "..data_v2")
		if err := os.Mkdir(v1Dir, 0o700); err != nil {
			t.Fatalf("mkdir v1: %v", err)
		}
		if err := os.Mkdir(v2Dir, 0o700); err != nil {
			t.Fatalf("mkdir v2: %v", err)
		}
		if err := os.WriteFile(filepath.Join(v1Dir, "tls.crt"), cert1.certPEM, 0o600); err != nil {
			t.Fatalf("write v1 crt: %v", err)
		}
		if err := os.WriteFile(filepath.Join(v1Dir, "tls.key"), cert1.keyPEM, 0o600); err != nil {
			t.Fatalf("write v1 key: %v", err)
		}
		if err := os.WriteFile(filepath.Join(v2Dir, "tls.crt"), cert2.certPEM, 0o600); err != nil {
			t.Fatalf("write v2 crt: %v", err)
		}
		if err := os.WriteFile(filepath.Join(v2Dir, "tls.key"), cert2.keyPEM, 0o600); err != nil {
			t.Fatalf("write v2 key: %v", err)
		}

		dataLink := filepath.Join(dir, "..data")
		if err := os.Symlink(v1Dir, dataLink); err != nil {
			t.Fatalf("symlink ..data -> v1: %v", err)
		}
		certLink := filepath.Join(dir, "tls.crt")
		keyLink := filepath.Join(dir, "tls.key")
		if err := os.Symlink(filepath.Join("..data", "tls.crt"), certLink); err != nil {
			t.Fatalf("symlink tls.crt: %v", err)
		}
		if err := os.Symlink(filepath.Join("..data", "tls.key"), keyLink); err != nil {
			t.Fatalf("symlink tls.key: %v", err)
		}

		rel, err := newTLSReloaderWithOptions(certLink, keyLink, time.Hour, nil, nil, nowFn)
		if err != nil {
			t.Fatalf("newTLSReloaderWithOptions(symlink): %v", err)
		}
		defer rel.Close()

		c1, _ := rel.GetCertificate(nil)
		if c1.Leaf.SerialNumber.Cmp(cert1.serial) != 0 {
			t.Fatalf("initial serial = %v, want %v", c1.Leaf.SerialNumber, cert1.serial)
		}

		// Atomically swap ..data -> ..data_v2 via rename.
		tmpLink := filepath.Join(dir, "..data_tmp")
		if err := os.Symlink(v2Dir, tmpLink); err != nil {
			t.Fatalf("symlink tmp: %v", err)
		}
		if err := os.Rename(tmpLink, dataLink); err != nil {
			t.Fatalf("atomic rename symlink: %v", err)
		}

		if err := rel.Reload(); err != nil {
			t.Fatalf("Reload after symlink swap error = %v", err)
		}
		c2, _ := rel.GetCertificate(nil)
		if c2.Leaf.SerialNumber.Cmp(cert2.serial) != 0 {
			t.Fatalf("post-swap serial = %v, want %v", c2.Leaf.SerialNumber, cert2.serial)
		}
	})

	t.Run("unreadable key file fails closed on startup", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("running as root bypasses chmod 0000 read denial")
		}
		dir := t.TempDir()
		certPath, keyPath := writeCertPair(t, dir, "unreadable", cert1, 0o600)
		if err := os.Chmod(keyPath, 0o000); err != nil {
			t.Fatalf("chmod 0000: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(keyPath, 0o600) })

		_, err := newTLSReloaderWithOptions(certPath, keyPath, time.Hour, nil, nil, nowFn)
		if err == nil {
			t.Fatal("expected unreadable key file to fail startup")
		}
		if !strings.Contains(err.Error(), "invalid -tls-key") {
			t.Errorf("error = %q, want invalid -tls-key", err.Error())
		}
	})

	t.Run("world-readable key logs advisory warning once on startup and on rotation; 0440 and 0600 do not warn", func(t *testing.T) {
		dir := t.TempDir()
		certPath, keyPath := writeCertPair(t, dir, "perm", cert1, 0o600)
		// Explicitly chmod to defeat any process umask.
		if err := os.Chmod(keyPath, 0o644); err != nil {
			t.Fatalf("chmod 0644: %v", err)
		}

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		rel, err := newTLSReloaderWithOptions(certPath, keyPath, time.Hour, nil, logger, nowFn)
		if err != nil {
			t.Fatalf("newTLSReloaderWithOptions(0644): %v", err)
		}
		defer rel.Close()

		if count := strings.Count(logBuf.String(), "world permissions"); count != 1 {
			t.Errorf("startup world-permission warning count = %d, want 1; logs:\n%s", count, logBuf.String())
		}

		// Unchanged Reload() must NOT re-warn.
		if err := rel.Reload(); err != nil {
			t.Fatalf("unchanged Reload: %v", err)
		}
		if count := strings.Count(logBuf.String(), "world permissions"); count != 1 {
			t.Errorf("after unchanged Reload warning count = %d, want 1", count)
		}

		// Hash-changed rotation with 0644 key warns once more.
		if err := os.WriteFile(certPath, cert2.certPEM, 0o600); err != nil {
			t.Fatalf("write cert2: %v", err)
		}
		if err := os.WriteFile(keyPath, cert2.keyPEM, 0o600); err != nil {
			t.Fatalf("write key2: %v", err)
		}
		if err := os.Chmod(keyPath, 0o644); err != nil {
			t.Fatalf("chmod key2 0644: %v", err)
		}
		if err := rel.Reload(); err != nil {
			t.Fatalf("rotated Reload: %v", err)
		}
		if count := strings.Count(logBuf.String(), "world permissions"); count != 2 {
			t.Errorf("after rotated 0644 Reload warning count = %d, want 2; logs:\n%s", count, logBuf.String())
		}

		// Group-readable 0440 and owner-only 0600 produce zero warnings.
		for _, mode := range []os.FileMode{0o440, 0o600} {
			var cleanLogs bytes.Buffer
			cPath, kPath := writeCertPair(t, dir, "clean-"+mode.String(), cert1, 0o600)
			if err := os.Chmod(kPath, mode); err != nil {
				t.Fatalf("chmod %04o: %v", mode, err)
			}
			r2, err := newTLSReloaderWithOptions(cPath, kPath, time.Hour, nil, slog.New(slog.NewJSONHandler(&cleanLogs, nil)), nowFn)
			if err != nil {
				t.Fatalf("mode %04o failed: %v", mode, err)
			}
			r2.Close()
			if strings.Contains(cleanLogs.String(), "world permissions") {
				t.Errorf("mode %04o unexpectedly logged world permissions warning: %s", mode, cleanLogs.String())
			}
		}
	})
}
