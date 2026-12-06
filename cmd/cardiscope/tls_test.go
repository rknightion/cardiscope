// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

type ephemeralCertMaterial struct {
	certPEM []byte
	keyPEM  []byte
	serial  *big.Int
	leaf    *x509.Certificate
	pool    *x509.CertPool
}

func generateTestCert(t *testing.T, serial int64, notBefore, notAfter time.Time, dnsNames []string, ips []net.IP) ephemeralCertMaterial {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ecdsa key: %v", err)
	}
	ser := big.NewInt(serial)
	tmpl := &x509.Certificate{
		SerialNumber: ser,
		Subject: pkix.Name{
			CommonName: "cardiscope-test.example.com",
		},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              dnsNames,
		IPAddresses:           ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal private key: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("failed to append generated cert to CertPool")
	}
	return ephemeralCertMaterial{
		certPEM: certPEM,
		keyPEM:  keyPEM,
		serial:  ser,
		leaf:    leaf,
		pool:    pool,
	}
}

func writeCertPair(t *testing.T, dir, prefix string, m ephemeralCertMaterial, keyMode os.FileMode) (string, string) {
	t.Helper()
	certPath := filepath.Join(dir, prefix+"-cert.pem")
	keyPath := filepath.Join(dir, prefix+"-key.pem")
	if err := os.WriteFile(certPath, m.certPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, m.keyPEM, keyMode); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}

func TestTLSReloaderStartupValidationAndZeroLeakage(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	sensitiveSAN := "internal-secret-san.example.com"

	valid1 := generateTestCert(t, 101, now.Add(-time.Hour), now.Add(24*time.Hour), []string{sensitiveSAN}, []net.IP{net.ParseIP("127.0.0.1")})
	valid2 := generateTestCert(t, 102, now.Add(-time.Hour), now.Add(48*time.Hour), []string{sensitiveSAN}, []net.IP{net.ParseIP("127.0.0.1")})
	dir := t.TempDir()

	t.Run("valid separate files load without incrementing reload counters", func(t *testing.T) {
		certPath, keyPath := writeCertPair(t, dir, "valid", valid1, 0o600)
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

		var reloadCalls atomic.Int32
		rel, err := newTLSReloaderWithOptions(certPath, keyPath, time.Hour, func(string) {
			reloadCalls.Add(1)
		}, logger, nowFn)
		if err != nil {
			t.Fatalf("newTLSReloaderWithOptions error = %v", err)
		}
		defer rel.Close()

		if got := reloadCalls.Load(); got != 0 {
			t.Errorf("startup reload callback count = %d, want 0", got)
		}
		if got := rel.ExpiryUnixSeconds(); got != valid1.leaf.NotAfter.UTC().Unix() {
			t.Errorf("ExpiryUnixSeconds() = %d, want %d", got, valid1.leaf.NotAfter.UTC().Unix())
		}
		cert, err := rel.GetCertificate(nil)
		if err != nil || cert == nil || cert.Leaf == nil || cert.Leaf.SerialNumber.Cmp(valid1.serial) != 0 {
			t.Fatalf("GetCertificate(nil) = (%v, %v), want serial %v", cert, err, valid1.serial)
		}

		// Verify TLSConfig enforces TLS 1.2 min and explicit 6 AEAD suites without CBC-SHA1.
		tc := rel.TLSConfig()
		if tc.MinVersion != tls.VersionTLS12 {
			t.Errorf("MinVersion = %#x, want TLS 1.2 (%#x)", tc.MinVersion, tls.VersionTLS12)
		}
		if len(tc.Certificates) != 0 || tc.GetCertificate == nil {
			t.Errorf("Certificates=%d GetCertificate=%v, want empty/non-nil", len(tc.Certificates), tc.GetCertificate != nil)
		}
		if len(tc.CipherSuites) != 6 {
			t.Errorf("len(CipherSuites) = %d, want 6", len(tc.CipherSuites))
		}
		for _, id := range tc.CipherSuites {
			if id == tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA ||
				id == tls.TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA ||
				id == tls.TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA ||
				id == tls.TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA {
				t.Errorf("CipherSuites must not include CBC-SHA1 suite %#x", id)
			}
		}
		if strings.Contains(logBuf.String(), sensitiveSAN) || strings.Contains(logBuf.String(), "PRIVATE KEY") {
			t.Errorf("startup logs leaked SAN or key material: %s", logBuf.String())
		}
	})

	t.Run("combined single-file PEM bundle is accepted", func(t *testing.T) {
		bundlePath := filepath.Join(dir, "bundle.pem")
		combined := append(append([]byte{}, valid1.certPEM...), valid1.keyPEM...)
		if err := os.WriteFile(bundlePath, combined, 0o600); err != nil {
			t.Fatalf("write bundle: %v", err)
		}
		rel, err := newTLSReloaderWithOptions(bundlePath, bundlePath, time.Hour, nil, nil, nowFn)
		if err != nil {
			t.Fatalf("combined PEM bundle failed: %v", err)
		}
		defer rel.Close()
		cert, err := rel.GetCertificate(&tls.ClientHelloInfo{})
		if err != nil || cert.Leaf.SerialNumber.Cmp(valid1.serial) != 0 {
			t.Fatalf("GetCertificate() = (%v, %v), want serial %v", cert, err, valid1.serial)
		}
	})

	t.Run("already-expired or not-yet-valid leaf warns on startup without aborting", func(t *testing.T) {
		expired := generateTestCert(t, 201, now.Add(-48*time.Hour), now.Add(-time.Hour), []string{sensitiveSAN}, nil)
		expCert, expKey := writeCertPair(t, dir, "expired", expired, 0o600)
		var expLogs bytes.Buffer
		relExp, err := newTLSReloaderWithOptions(expCert, expKey, time.Hour, nil, slog.New(slog.NewJSONHandler(&expLogs, nil)), nowFn)
		if err != nil {
			t.Fatalf("expired startup cert should warn rather than abort, got error: %v", err)
		}
		relExp.Close()
		if !strings.Contains(expLogs.String(), "expired") || strings.Contains(expLogs.String(), sensitiveSAN) {
			t.Errorf("expired startup logs unexpected: %s", expLogs.String())
		}

		future := generateTestCert(t, 202, now.Add(time.Hour), now.Add(48*time.Hour), []string{sensitiveSAN}, nil)
		futCert, futKey := writeCertPair(t, dir, "future", future, 0o600)
		var futLogs bytes.Buffer
		relFut, err := newTLSReloaderWithOptions(futCert, futKey, time.Hour, nil, slog.New(slog.NewJSONHandler(&futLogs, nil)), nowFn)
		if err != nil {
			t.Fatalf("not-yet-valid startup cert should warn rather than abort, got error: %v", err)
		}
		relFut.Close()
		if !strings.Contains(futLogs.String(), "not_before") || strings.Contains(futLogs.String(), sensitiveSAN) {
			t.Errorf("future startup logs unexpected: %s", futLogs.String())
		}
	})

	t.Run("invalid startup inputs fail closed with sanitised errors", func(t *testing.T) {
		goodCert, goodKey := writeCertPair(t, dir, "good-ref", valid1, 0o600)
		_, otherKey := writeCertPair(t, dir, "other-ref", valid2, 0o600)

		subDir := filepath.Join(dir, "a-dir")
		if err := os.Mkdir(subDir, 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		emptyFile := filepath.Join(dir, "empty.pem")
		if err := os.WriteFile(emptyFile, nil, 0o600); err != nil {
			t.Fatalf("write empty: %v", err)
		}
		corruptFile := filepath.Join(dir, "corrupt.pem")
		corruptPEM := pem.EncodeToMemory(&pem.Block{
			Type:  "PRIVATE KEY",
			Bytes: []byte("SECRETKEYBYTES"),
		})
		if err := os.WriteFile(corruptFile, corruptPEM, 0o600); err != nil {
			t.Fatalf("write corrupt: %v", err)
		}
		encryptedKeyFile := filepath.Join(dir, "encrypted-key.pem")
		encBlock := pem.EncodeToMemory(&pem.Block{
			Type:    "ENCRYPTED PRIVATE KEY",
			Headers: map[string]string{"Proc-Type": "4,ENCRYPTED", "DEK-Info": "AES-256-CBC,0123456789ABCDEF"},
			Bytes:   []byte("encrypted-key-material-sentinel"),
		})
		if err := os.WriteFile(encryptedKeyFile, encBlock, 0o600); err != nil {
			t.Fatalf("write encrypted key: %v", err)
		}
		oversizedFile := filepath.Join(dir, "oversized.pem")
		if err := os.WriteFile(oversizedFile, bytes.Repeat([]byte("A"), config.MaxTLSPEMBytes+1), 0o600); err != nil {
			t.Fatalf("write oversized: %v", err)
		}

		cases := []struct {
			name     string
			certPath string
			keyPath  string
			wantSub  string
		}{
			{"missing cert", filepath.Join(dir, "no-such-cert.pem"), goodKey, "invalid -tls-cert"},
			{"missing key", goodCert, filepath.Join(dir, "no-such-key.pem"), "invalid -tls-key"},
			{"directory cert", subDir, goodKey, "invalid -tls-cert"},
			{"directory key", goodCert, subDir, "invalid -tls-key"},
			{"oversized cert", oversizedFile, goodKey, "invalid -tls-cert"},
			{"oversized key", goodCert, oversizedFile, "invalid -tls-key"},
			{"empty cert", emptyFile, goodKey, "invalid TLS keypair"},
			{"corrupt key", goodCert, corruptFile, "invalid TLS keypair"},
			{"encrypted private key", goodCert, encryptedKeyFile, "invalid TLS keypair"},
			{"mismatched cert and key", goodCert, otherKey, "invalid TLS keypair"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var logBuf bytes.Buffer
				_, err := newTLSReloaderWithOptions(tc.certPath, tc.keyPath, time.Hour, nil, slog.New(slog.NewJSONHandler(&logBuf, nil)), nowFn)
				if err == nil {
					t.Fatalf("expected startup error for %s", tc.name)
				}
				if !strings.Contains(err.Error(), tc.wantSub) {
					t.Errorf("error = %q, want substring %q", err.Error(), tc.wantSub)
				}
				for _, secret := range []string{"BEGIN", "SECRETKEYBYTES", "encrypted-key-material-sentinel", sensitiveSAN} {
					if strings.Contains(err.Error(), secret) || strings.Contains(logBuf.String(), secret) {
						t.Errorf("leaked sensitive content %q in err=%q logs=%q", secret, err.Error(), logBuf.String())
					}
				}
			})
		}
	})
}

func TestTLSReloaderRotationFailureRetentionAndConcurrency(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	sensitiveSAN := "rotate-secret-san.example.com"

	cert1 := generateTestCert(t, 1, now.Add(-time.Hour), now.Add(24*time.Hour), []string{sensitiveSAN}, []net.IP{net.ParseIP("127.0.0.1")})
	cert2 := generateTestCert(t, 2, now.Add(-time.Hour), now.Add(48*time.Hour), []string{sensitiveSAN}, []net.IP{net.ParseIP("127.0.0.1")})
	expired := generateTestCert(t, 3, now.Add(-48*time.Hour), now.Add(-time.Minute), []string{sensitiveSAN}, []net.IP{net.ParseIP("127.0.0.1")})

	dir := t.TempDir()
	certPath, keyPath := writeCertPair(t, dir, "live", cert1, 0o600)

	var (
		logMu   sync.Mutex
		logBuf  bytes.Buffer
		okCount atomic.Int32
		errCnt  atomic.Int32
	)
	syncWriter := &lockedBuffer{mu: &logMu, buf: &logBuf}
	logger := slog.New(slog.NewJSONHandler(syncWriter, &slog.HandlerOptions{Level: slog.LevelDebug}))

	rel, err := newTLSReloaderWithOptions(certPath, keyPath, 15*time.Millisecond, func(res string) {
		switch res {
		case "ok":
			okCount.Add(1)
		case "error":
			errCnt.Add(1)
		}
	}, logger, nowFn)
	if err != nil {
		t.Fatalf("newTLSReloaderWithOptions: %v", err)
	}
	defer rel.Close()

	// 1. Unchanged files on Reload() are a strict no-op (no parse, no log, no counter increment).
	if err := rel.Reload(); err != nil {
		t.Fatalf("unchanged Reload() error = %v", err)
	}
	if okCount.Load() != 0 || errCnt.Load() != 0 {
		t.Errorf("unchanged Reload() incremented counters: ok=%d err=%d", okCount.Load(), errCnt.Load())
	}

	// 2. Corrupt key during reload retains cert1, increments error counter, and logs fixed reason without leaks.
	corruptReloadKey := pem.EncodeToMemory(&pem.Block{
		Type:  "EC PRIVATE KEY",
		Bytes: []byte("CORRUPTKEY"),
	})
	if err := os.WriteFile(keyPath, corruptReloadKey, 0o600); err != nil {
		t.Fatalf("write corrupt key: %v", err)
	}
	if err := rel.Reload(); err == nil {
		t.Fatal("Reload(corrupt key) succeeded, want error")
	}
	if errCnt.Load() != 1 || okCount.Load() != 0 {
		t.Errorf("after corrupt reload counters: ok=%d err=%d, want 0/1", okCount.Load(), errCnt.Load())
	}
	gotCert, err := rel.GetCertificate(nil)
	if err != nil || gotCert.Leaf.SerialNumber.Cmp(cert1.serial) != 0 {
		t.Fatalf("active cert after corrupt reload = %v, want serial %v", gotCert, cert1.serial)
	}

	// 3. Oversized cert during reload retains cert1 and logs cert_too_large.
	if err := os.WriteFile(certPath, bytes.Repeat([]byte("X"), config.MaxTLSPEMBytes+1), 0o600); err != nil {
		t.Fatalf("write oversized cert: %v", err)
	}
	if err := rel.Reload(); err == nil {
		t.Fatal("Reload(oversized cert) succeeded, want error")
	}
	if errCnt.Load() != 2 {
		t.Errorf("errCnt = %d, want 2", errCnt.Load())
	}

	// 4. Already-expired leaf during reload is rejected with reason="expired_leaf" and retains cert1.
	if err := os.WriteFile(certPath, expired.certPEM, 0o600); err != nil {
		t.Fatalf("write expired cert: %v", err)
	}
	if err := os.WriteFile(keyPath, expired.keyPEM, 0o600); err != nil {
		t.Fatalf("write expired key: %v", err)
	}
	if err := rel.Reload(); err == nil {
		t.Fatal("Reload(expired leaf) succeeded, want error")
	}
	if errCnt.Load() != 3 {
		t.Errorf("errCnt = %d, want 3", errCnt.Load())
	}
	gotCert, _ = rel.GetCertificate(nil)
	if gotCert.Leaf.SerialNumber.Cmp(cert1.serial) != 0 {
		t.Fatalf("active cert after expired_leaf reload = %v, want serial %v", gotCert.Leaf.SerialNumber, cert1.serial)
	}

	// 5. Writing valid cert2 recovers on next Reload(), swaps atomically, and updates expiry.
	if err := os.WriteFile(certPath, cert2.certPEM, 0o600); err != nil {
		t.Fatalf("write cert2: %v", err)
	}
	if err := os.WriteFile(keyPath, cert2.keyPEM, 0o600); err != nil {
		t.Fatalf("write key2: %v", err)
	}
	if err := rel.Reload(); err != nil {
		t.Fatalf("Reload(valid cert2) error = %v", err)
	}
	if okCount.Load() != 1 {
		t.Errorf("okCount = %d, want 1", okCount.Load())
	}
	gotCert, _ = rel.GetCertificate(nil)
	if gotCert.Leaf.SerialNumber.Cmp(cert2.serial) != 0 {
		t.Fatalf("active cert after valid reload = %v, want serial %v", gotCert.Leaf.SerialNumber, cert2.serial)
	}
	if got := rel.ExpiryUnixSeconds(); got != cert2.leaf.NotAfter.UTC().Unix() {
		t.Errorf("ExpiryUnixSeconds() = %d, want %d", got, cert2.leaf.NotAfter.UTC().Unix())
	}

	// 6. Logs contain expected fixed reasons and zero PEM/key/SAN leakage.
	logMu.Lock()
	logs := logBuf.String()
	logMu.Unlock()
	for _, want := range []string{`"reason":"invalid_keypair"`, `"reason":"cert_too_large"`, `"reason":"expired_leaf"`, `"tls certificate reloaded"`} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs missing %q:\n%s", want, logs)
		}
	}
	for _, secret := range []string{sensitiveSAN, "CORRUPTKEY", "PRIVATE KEY", "BEGIN CERTIFICATE"} {
		if strings.Contains(logs, secret) {
			t.Errorf("logs leaked %q:\n%s", secret, logs)
		}
	}

	// 7. Concurrent GetCertificate + Reload + Start/Close under -race.
	ctx, cancel := context.WithCancel(context.Background())
	rel.Start(ctx)
	rel.Start(ctx) // idempotent second Start

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range 200 {
			c, err := rel.GetCertificate(&tls.ClientHelloInfo{})
			if err != nil || c == nil {
				t.Errorf("concurrent GetCertificate error = %v", err)
				return
			}
			_ = rel.ExpiryUnixSeconds()
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			_ = rel.Reload()
		}
	}()
	go func() {
		defer wg.Done()
		time.Sleep(40 * time.Millisecond)
		cancel()
		rel.Close()
		rel.Close() // idempotent second Close
	}()
	wg.Wait()
}

type lockedBuffer struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}
