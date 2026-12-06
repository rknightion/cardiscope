// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// synthkitProxy bridges synthkit's mandatory HTTPS endpoints (/api/prom/push,
// /loki/api/v1/push, /otlp/*) to cardiscope's HTTP /api/v1/write endpoint.
// Non-metric telemetry (/loki/*, /otlp/*) is cleanly discarded with 204.
type synthkitProxy struct {
	server        *http.Server
	listener      net.Listener
	certPath      string
	baseURL       string
	prom2xx       atomic.Uint64
	prom4xx       atomic.Uint64
	prom5xx       atomic.Uint64
	promErrors    atomic.Uint64
	first4xxMu    sync.Mutex
	first4xxBrief string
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

	p := &synthkitProxy{certPath: certPath}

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
				p.first4xxMu.Lock()
				if p.first4xxBrief == "" {
					raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
					resp.Body = io.NopCloser(strings.NewReader(string(raw)))
					p.first4xxBrief = fmt.Sprintf("status=%d body=%q", resp.StatusCode, strings.TrimSpace(string(raw)))
				}
				p.first4xxMu.Unlock()
			case resp.StatusCode >= 500:
				p.prom5xx.Add(1)
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			p.promErrors.Add(1)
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

func (p *synthkitProxy) close() {
	if p == nil || p.server == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = p.server.Shutdown(ctx)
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
