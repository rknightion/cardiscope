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
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxProxyNon2xxSamples = 5

// synthkitProxy bridges synthkit's mandatory HTTPS endpoints (/api/prom/push,
// /loki/api/v1/push, /otlp/*) to cardiscope's HTTP /api/v1/write endpoint.
// Non-metric telemetry (/loki/*, /otlp/*) is cleanly discarded with 204.
type synthkitProxy struct {
	server     *http.Server
	listener   net.Listener
	certPath   string
	baseURL    string
	prom2xx    atomic.Uint64
	prom4xx    atomic.Uint64
	prom5xx    atomic.Uint64
	promErrors atomic.Uint64
	// promShutdownCancels counts upstream cancellations that arrived after
	// teardown began (see beginShutdown); they are not transport errors.
	promShutdownCancels atomic.Uint64
	draining            atomic.Bool
	statusMu            sync.Mutex
	statusCounts        map[int]uint64
	non2xxSamples       []string
}

type readCloser struct {
	io.Reader
	io.Closer
}

func startSynthkitProxy(targetBaseURL, scratchDir string) (*synthkitProxy, error) {
	target, err := url.Parse(targetBaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse target URL: %w", err)
	}

	tlsCert, certPEM, err := generateLocalCert()
	if err != nil {
		return nil, fmt.Errorf("generate proxy TLS cert: %w", err)
	}
	certPath := filepath.Join(scratchDir, "soak-proxy-ca.pem")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		return nil, fmt.Errorf("write proxy CA cert: %w", err)
	}

	p := &synthkitProxy{
		certPath:     certPath,
		statusCounts: make(map[int]uint64),
	}

	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.URL.Path = "/api/v1/write"
			pr.Out.URL.RawPath = ""
		},
		Transport: &http.Transport{
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     60 * time.Second,
		},
		ModifyResponse: func(resp *http.Response) error {
			switch {
			case resp.StatusCode >= 200 && resp.StatusCode < 300:
				p.prom2xx.Add(1)
			case resp.StatusCode >= 400 && resp.StatusCode < 500:
				p.prom4xx.Add(1)
			case resp.StatusCode >= 500:
				p.prom5xx.Add(1)
			}

			var sample string
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
				resp.Body = readCloser{
					Reader: io.MultiReader(bytes.NewReader(raw), resp.Body),
					Closer: resp.Body,
				}
				sample = fmt.Sprintf("status=%d body=%q", resp.StatusCode, strings.TrimSpace(string(raw)))
			}

			p.statusMu.Lock()
			p.statusCounts[resp.StatusCode]++
			if sample != "" && len(p.non2xxSamples) < maxProxyNon2xxSamples {
				dup := false
				for _, existing := range p.non2xxSamples {
					if existing == sample {
						dup = true
						break
					}
				}
				if !dup {
					p.non2xxSamples = append(p.non2xxSamples, sample)
				}
			}
			p.statusMu.Unlock()
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			if isShutdownCancel(err, p.draining.Load()) {
				p.promShutdownCancels.Add(1)
			} else {
				p.promErrors.Add(1)
			}
			w.WriteHeader(http.StatusBadGateway)
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/prom/push", func(w http.ResponseWriter, r *http.Request) {
		rp.ServeHTTP(w, r)
	})
	mux.HandleFunc("/loki/api/v1/push", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/otlp/", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		if strings.HasPrefix(r.URL.Path, "/otlp") {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	})

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen proxy: %w", err)
	}
	tlsLn := tls.NewListener(rawLn, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{tlsCert},
	})

	p.listener = tlsLn
	p.baseURL = "https://" + rawLn.Addr().String()
	p.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		_ = p.server.Serve(tlsLn)
	}()
	return p, nil
}

// isShutdownCancel reports whether err is a request cancellation caused by
// teardown rather than a genuine transport failure. When the load generators
// are stopped mid-request, the client aborts and ReverseProxy surfaces
// context.Canceled. Only that error, and only once teardown has begun, is
// excused; timeouts, resets, refused connections and any cancellation before
// teardown still count.
func isShutdownCancel(err error, draining bool) bool {
	return draining && errors.Is(err, context.Canceled)
}

// beginShutdown marks teardown as started. Call it before cancelling the load
// generators and stopping synthkit so in-flight cancellations are classified
// as shutdown, not errors.
func (p *synthkitProxy) beginShutdown() {
	if p != nil {
		p.draining.Store(true)
	}
}

func (p *synthkitProxy) close() {
	if p == nil || p.server == nil {
		return
	}
	p.beginShutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = p.server.Shutdown(ctx)
}

func (p *synthkitProxy) snapshotStatus() (map[int]uint64, []string) {
	p.statusMu.Lock()
	defer p.statusMu.Unlock()
	counts := make(map[int]uint64, len(p.statusCounts))
	for k, v := range p.statusCounts {
		counts[k] = v
	}
	samples := append([]string(nil), p.non2xxSamples...)
	return counts, samples
}

func formatStatusCounts(counts map[int]uint64) string {
	if len(counts) == 0 {
		return "{}"
	}
	codes := make([]int, 0, len(counts))
	for k := range counts {
		codes = append(codes, k)
	}
	sort.Ints(codes)
	parts := make([]string, 0, len(codes))
	for _, code := range codes {
		parts = append(parts, fmt.Sprintf("%d:%d", code, counts[code]))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func generateLocalCert() (tls.Certificate, []byte, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName: "cardiscope-soak-proxy",
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(48 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	return cert, certPEM, nil
}
