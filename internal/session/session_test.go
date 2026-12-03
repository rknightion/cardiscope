// SPDX-License-Identifier: Apache-2.0

package session

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rknightion/cardiscope/internal/web"
)

func TestHostGuardLoopbackAndRejections(t *testing.T) {
	var called bool
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	})
	h := web.SecurityHeaders(HostGuard(nil, inner))

	allowed := []string{
		"localhost",
		"localhost:8080",
		"LOCALHOST:9090",
		"127.0.0.1",
		"127.0.0.1:8080",
		"[::1]",
		"[::1]:8080",
	}
	for _, host := range allowed {
		called = false
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req.Host = host
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !called {
			t.Errorf("Host %q: status=%d called=%v, want 200/true", host, rec.Code, called)
		}
	}

	disallowed := []string{
		"",
		"evil.example.com",
		"evil.example.com:8080",
		"localhost.evil.example.com",
		"127.0.0.1.evil.example.com",
		"192.0.2.5:8080",
		"[2001:db8::1]:8080",
		"localhost:notaport",
		"localhost:8080:9090",
		"localhost@evil.example.com",
		"[localhost]",
		"localhost.",
	}
	for _, host := range disallowed {
		called = false
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Host = host
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || called {
			t.Errorf("Host %q: status=%d called=%v, want 403/false", host, rec.Code, called)
		}
		if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
			t.Errorf("Host %q: missing security header X-Content-Type-Options, got %q", host, got)
		}
		if got := rec.Header().Get("X-Frame-Options"); got != "DENY" {
			t.Errorf("Host %q: missing security header X-Frame-Options, got %q", host, got)
		}
		if host != "" && strings.Contains(rec.Body.String(), host) {
			t.Errorf("Host %q: 403 body echoed raw Host header: %q", host, rec.Body.String())
		}
	}
}

func TestHostGuardProbeExemptions(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	h := HostGuard(nil, inner)

	tests := []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodGet, "/healthz", http.StatusOK},
		{http.MethodGet, "/readyz", http.StatusOK},
		{http.MethodPost, "/healthz", http.StatusForbidden},
		{http.MethodPost, "/readyz", http.StatusForbidden},
		{http.MethodGet, "/healthz/", http.StatusForbidden},
		{http.MethodGet, "/readyz/sub", http.StatusForbidden},
		{http.MethodPost, "/api/v1/write", http.StatusForbidden},
		{http.MethodGet, "/", http.StatusForbidden},
	}

	for _, tc := range tests {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Host = "probe.example.com:8080"
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("%s %s with non-loopback Host: status = %d, want %d", tc.method, tc.path, rec.Code, tc.want)
		}
	}
}

func TestHostGuardAllowedHostsAndWildcard(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	t.Run("explicit hosts and host:port", func(t *testing.T) {
		h := HostGuard([]string{"metrics.example.com", "scoped.example.com:8443", "2001:db8::1"}, inner)
		cases := []struct {
			host string
			want int
		}{
			{"metrics.example.com", http.StatusOK},
			{"METRICS.EXAMPLE.COM:8080", http.StatusOK},
			{"scoped.example.com:8443", http.StatusOK},
			{"scoped.example.com:9090", http.StatusForbidden},
			{"scoped.example.com", http.StatusForbidden},
			{"[2001:db8::1]:8080", http.StatusOK},
			{"[2001:db8::1]", http.StatusOK},
			{"other.example.com:8080", http.StatusForbidden},
		}
		for _, tc := range cases {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Host = tc.host
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("Host %q: status = %d, want %d", tc.host, rec.Code, tc.want)
			}
		}
	})

	t.Run("wildcard allows valid hosts but still rejects empty or malformed", func(t *testing.T) {
		h := HostGuard([]string{"*"}, inner)
		cases := []struct {
			host string
			want int
		}{
			{"any.example.com:8080", http.StatusOK},
			{"198.51.100.20:8080", http.StatusOK},
			{"", http.StatusForbidden},
			{"bad host", http.StatusForbidden},
			{"bad.example.com:notaport", http.StatusForbidden},
		}
		for _, tc := range cases {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Host = tc.host
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("wildcard Host %q: status = %d, want %d", tc.host, rec.Code, tc.want)
			}
		}
	})
}
