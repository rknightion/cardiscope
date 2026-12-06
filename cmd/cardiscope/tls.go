// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

type pemReadErrKind int

const (
	pemReadOK pemReadErrKind = iota
	pemReadIO
	pemReadNonRegular
	pemReadTooLarge
)

// tlsReloader holds the active TLS server certificate in an atomic pointer for
// lock-free handshake delivery and polls the configured certificate and key
// files for SHA-256 content changes so rotated PEM files take effect without
// restarting the server.
type tlsReloader struct {
	certFile string
	keyFile  string
	interval time.Duration
	onReload func(result string)
	logger   *slog.Logger
	now      func() time.Time

	active     atomic.Pointer[tls.Certificate]
	expiryUnix atomic.Int64

	reloadMu sync.Mutex
	certHash [32]byte
	keyHash  [32]byte

	lifeMu  sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func newTLSReloader(certFile, keyFile string, onReload func(result string), logger *slog.Logger) (*tlsReloader, error) {
	return newTLSReloaderWithOptions(certFile, keyFile, config.TLSReloadInterval, onReload, logger, nil)
}

func newTLSReloaderWithOptions(
	certFile, keyFile string,
	interval time.Duration,
	onReload func(result string),
	logger *slog.Logger,
	now func() time.Time,
) (*tlsReloader, error) {
	if interval <= 0 {
		interval = config.TLSReloadInterval
	}
	if now == nil {
		now = time.Now
	}

	certPEM, _, certKind := readBoundedPEMFile(certFile)
	if certKind != pemReadOK {
		return nil, startupCertError(certKind)
	}
	keyPEM, keyMode, keyKind := readBoundedPEMFile(keyFile)
	if keyKind != pemReadOK {
		return nil, startupKeyError(keyKind)
	}

	pair, leaf, reason := parseKeyPairAndLeaf(certPEM, keyPEM)
	if reason != "" {
		if reason == "invalid_leaf" {
			return nil, errors.New("invalid -tls-cert: leaf certificate cannot be parsed")
		}
		return nil, errors.New("invalid TLS keypair: certificate and private key must be valid unencrypted PEM and match")
	}

	current := now().UTC()
	if logger != nil {
		if current.After(leaf.NotAfter) {
			logger.Warn("tls server certificate is already expired",
				"not_after", leaf.NotAfter.UTC().Format(time.RFC3339))
		}
		if current.Before(leaf.NotBefore) {
			logger.Warn("tls server certificate is not yet valid",
				"not_before", leaf.NotBefore.UTC().Format(time.RFC3339))
		}
	}
	warnIfWorldReadableKey(logger, keyMode)

	r := &tlsReloader{
		certFile: certFile,
		keyFile:  keyFile,
		interval: interval,
		onReload: onReload,
		logger:   logger,
		now:      now,
		certHash: sha256.Sum256(certPEM),
		keyHash:  sha256.Sum256(keyPEM),
	}
	r.active.Store(&pair)
	r.expiryUnix.Store(leaf.NotAfter.UTC().Unix())
	return r, nil
}

// TLSConfig returns the server TLS configuration enforcing TLS 1.2 minimum,
// explicit TLS 1.2 ECDHE AEAD cipher suites (with TLS 1.3 enabled by Go
// defaults), and lock-free dynamic certificate lookup via GetCertificate.
func (r *tlsReloader) TLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		CipherSuites: []uint16{
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
			tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
		},
		GetCertificate: r.GetCertificate,
	}
}

// GetCertificate returns the currently active certificate using a single
// lock-free atomic load so TLS handshakes never touch disk or contend with
// background reload polls.
func (r *tlsReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	if r == nil {
		return nil, errors.New("tls certificate unavailable")
	}
	cert := r.active.Load()
	if cert == nil {
		return nil, errors.New("tls certificate unavailable")
	}
	return cert, nil
}

// ExpiryUnixSeconds returns the leaf certificate's NotAfter Unix timestamp in
// seconds, or 0 if unavailable.
func (r *tlsReloader) ExpiryUnixSeconds() int64 {
	if r == nil {
		return 0
	}
	return r.expiryUnix.Load()
}

// Reload checks the configured certificate and key files for SHA-256 content
// changes and atomically swaps the active certificate when a valid non-expired
// replacement is present. On any failure, the previously active certificate
// and hashes are preserved.
func (r *tlsReloader) Reload() error {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	certPEM, _, certKind := readBoundedPEMFile(r.certFile)
	if certKind != pemReadOK {
		return r.recordReloadFailure(certReloadReason(certKind))
	}
	keyPEM, keyMode, keyKind := readBoundedPEMFile(r.keyFile)
	if keyKind != pemReadOK {
		return r.recordReloadFailure(keyReloadReason(keyKind))
	}

	newCertHash := sha256.Sum256(certPEM)
	newKeyHash := sha256.Sum256(keyPEM)
	if newCertHash == r.certHash && newKeyHash == r.keyHash {
		return nil
	}

	pair, leaf, reason := parseKeyPairAndLeaf(certPEM, keyPEM)
	if reason != "" {
		return r.recordReloadFailure(reason)
	}

	current := r.now().UTC()
	if current.After(leaf.NotAfter) {
		return r.recordReloadFailure("expired_leaf")
	}
	if r.logger != nil && current.Before(leaf.NotBefore) {
		r.logger.Warn("tls server certificate is not yet valid",
			"not_before", leaf.NotBefore.UTC().Format(time.RFC3339))
	}

	r.active.Store(&pair)
	r.expiryUnix.Store(leaf.NotAfter.UTC().Unix())
	r.certHash = newCertHash
	r.keyHash = newKeyHash

	warnIfWorldReadableKey(r.logger, keyMode)
	r.emitReload("ok")
	if r.logger != nil {
		r.logger.Info("tls certificate reloaded",
			"not_after", leaf.NotAfter.UTC().Format(time.RFC3339))
	}
	return nil
}

// Start launches the background certificate-rotation poller. Calling Start more
// than once or after Close is a no-op.
func (r *tlsReloader) Start(ctx context.Context) {
	if r == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	r.lifeMu.Lock()
	if r.closed || r.started {
		r.lifeMu.Unlock()
		return
	}
	pollCtx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	r.started = true
	r.wg.Add(1)
	r.lifeMu.Unlock()

	go func() {
		defer r.wg.Done()
		ticker := time.NewTicker(r.interval)
		defer ticker.Stop()

		for {
			select {
			case <-pollCtx.Done():
				return
			case <-ticker.C:
				_ = r.Reload()
			}
		}
	}()
}

// Close stops the background poller and waits for it to exit. Close is
// idempotent and safe to call before Start.
func (r *tlsReloader) Close() {
	if r == nil {
		return
	}
	r.lifeMu.Lock()
	r.closed = true
	cancel := r.cancel
	r.cancel = nil
	r.started = false
	r.lifeMu.Unlock()

	if cancel != nil {
		cancel()
	}
	r.wg.Wait()
}

func (r *tlsReloader) recordReloadFailure(reason string) error {
	r.emitReload("error")
	if r.logger != nil {
		r.logger.Warn("tls certificate reload failed; keeping active certificate", "reason", reason)
	}
	return fmt.Errorf("tls certificate reload failed: %s", reason)
}

func (r *tlsReloader) emitReload(result string) {
	if r.onReload != nil {
		r.onReload(result)
	}
}

func readBoundedPEMFile(path string) ([]byte, os.FileMode, pemReadErrKind) {
	// Stat first (following symlinks) so a FIFO or named pipe cannot block os.Open.
	info, err := os.Stat(path)
	if err != nil {
		return nil, 0, pemReadIO
	}
	if !info.Mode().IsRegular() {
		return nil, 0, pemReadNonRegular
	}

	// #nosec G304 -- path is explicitly configured by the operator via -tls-cert or -tls-key.
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, pemReadIO
	}
	defer func() { _ = f.Close() }()

	// Re-verify on the opened file descriptor to close the stat/open TOCTOU window.
	fInfo, err := f.Stat()
	if err != nil {
		return nil, 0, pemReadIO
	}
	if !fInfo.Mode().IsRegular() {
		return nil, 0, pemReadNonRegular
	}

	raw, err := io.ReadAll(io.LimitReader(f, config.MaxTLSPEMBytes+1))
	if err != nil {
		return nil, 0, pemReadIO
	}
	if len(raw) > config.MaxTLSPEMBytes {
		return nil, 0, pemReadTooLarge
	}
	return raw, fInfo.Mode(), pemReadOK
}

func parseKeyPairAndLeaf(certPEM, keyPEM []byte) (tls.Certificate, *x509.Certificate, string) {
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, nil, "invalid_keypair"
	}
	leaf := pair.Leaf
	if leaf == nil {
		if len(pair.Certificate) == 0 {
			return tls.Certificate{}, nil, "invalid_leaf"
		}
		parsed, err := x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			return tls.Certificate{}, nil, "invalid_leaf"
		}
		leaf = parsed
		pair.Leaf = leaf
	}
	return pair, leaf, ""
}

func warnIfWorldReadableKey(logger *slog.Logger, mode os.FileMode) {
	if logger == nil || runtime.GOOS == "windows" {
		return
	}
	if mode.Perm()&0o007 != 0 {
		logger.Warn("tls private key file has world permissions; recommend mode 0600 or 0400",
			"mode", fmt.Sprintf("%04o", mode.Perm()))
	}
}

func startupCertError(kind pemReadErrKind) error {
	switch kind {
	case pemReadNonRegular:
		return errors.New("invalid -tls-cert: must be a regular file")
	case pemReadTooLarge:
		return errors.New("invalid -tls-cert: file exceeds 1 MiB limit")
	default:
		return errors.New("invalid -tls-cert: file cannot be read")
	}
}

func startupKeyError(kind pemReadErrKind) error {
	switch kind {
	case pemReadNonRegular:
		return errors.New("invalid -tls-key: must be a regular file")
	case pemReadTooLarge:
		return errors.New("invalid -tls-key: file exceeds 1 MiB limit")
	default:
		return errors.New("invalid -tls-key: file cannot be read")
	}
}

func certReloadReason(kind pemReadErrKind) string {
	switch kind {
	case pemReadNonRegular:
		return "non_regular_cert"
	case pemReadTooLarge:
		return "cert_too_large"
	default:
		return "read_cert"
	}
}

func keyReloadReason(kind pemReadErrKind) string {
	switch kind {
	case pemReadNonRegular:
		return "non_regular_key"
	case pemReadTooLarge:
		return "key_too_large"
	default:
		return "read_key"
	}
}
