// SPDX-License-Identifier: Apache-2.0

// Package workspace holds the one in-memory workspace a cardiscope process
// serves (catalogue, rolling history, rules, and settings) together with
// shared-token authentication, login cookies, CSRF protection, decoupled rate
// limiting, and loopback DNS-rebinding Host validation.
package workspace

import (
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"

	"github.com/rknightion/cardiscope/internal/config"
)

// HostGuard returns middleware that rejects requests carrying a Host header
// outside the loopback set (localhost, 127.0.0.1, ::1) or allowedHosts.
// Only GET /healthz and GET /readyz are exempt. Wrap HostGuard inside
// web.SecurityHeaders so 403 Forbidden responses carry security headers.
func HostGuard(allowedHosts []string, next http.Handler) http.Handler {
	var (
		allowAll         bool
		allowedNames     map[string]struct{}
		allowedHostPorts map[string]struct{}
	)

	for _, raw := range allowedHosts {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		if entry == "*" {
			allowAll = true
			continue
		}
		if host, port, ok := parseAllowedEntry(entry); ok {
			if port != "" {
				if allowedHostPorts == nil {
					allowedHostPorts = make(map[string]struct{})
				}
				allowedHostPorts[net.JoinHostPort(strings.ToLower(host), port)] = struct{}{}
			} else {
				if allowedNames == nil {
					allowedNames = make(map[string]struct{})
				}
				allowedNames[strings.ToLower(host)] = struct{}{}
			}
		}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isProbeRoute(r) {
			next.ServeHTTP(w, r)
			return
		}

		host, port, ok := ParseRequestHost(r.Host)
		if !ok {
			writeForbiddenHost(w)
			return
		}

		if allowAll || config.IsLoopbackHost(host) {
			next.ServeHTTP(w, r)
			return
		}

		lowerHost := strings.ToLower(host)
		if _, found := allowedNames[lowerHost]; found {
			next.ServeHTTP(w, r)
			return
		}
		if port != "" {
			if _, found := allowedHostPorts[net.JoinHostPort(lowerHost, port)]; found {
				next.ServeHTTP(w, r)
				return
			}
		}

		writeForbiddenHost(w)
	})
}

func isProbeRoute(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	return r.URL.Path == "/healthz" || r.URL.Path == "/readyz"
}

func writeForbiddenHost(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusForbidden)
	_, _ = w.Write([]byte("forbidden: disallowed Host header\n"))
}

// ParseRequestHost validates an RFC 9110 Host header (host [ ":" port ]) and
// returns its host (without IPv6 brackets) and optional port.
func ParseRequestHost(raw string) (host, port string, ok bool) {
	if raw == "" || hasInvalidHostChars(raw) {
		return "", "", false
	}
	if strings.HasPrefix(raw, "[") {
		closeIdx := strings.IndexByte(raw, ']')
		if closeIdx <= 1 {
			return "", "", false
		}
		inner := raw[1:closeIdx]
		addr, err := netip.ParseAddr(inner)
		if err != nil || !addr.Is6() {
			return "", "", false
		}
		rest := raw[closeIdx+1:]
		if rest == "" {
			return inner, "", true
		}
		if !strings.HasPrefix(rest, ":") {
			return "", "", false
		}
		portStr := rest[1:]
		if !isValidPort(portStr) {
			return "", "", false
		}
		return inner, portStr, true
	}

	if strings.Contains(raw, ":") {
		h, p, err := net.SplitHostPort(raw)
		if err != nil || h == "" || !isValidPort(p) {
			return "", "", false
		}
		return h, p, true
	}

	return raw, "", true
}

// parseAllowedEntry parses an operator-supplied -allowed-hosts item, accepting
// bare IPv6 literals (such as 2001:db8::1) in addition to RFC 9110 Host values.
func parseAllowedEntry(raw string) (host, port string, ok bool) {
	if h, p, valid := ParseRequestHost(raw); valid {
		return h, p, true
	}
	if addr, err := netip.ParseAddr(raw); err == nil && addr.Is6() {
		return raw, "", true
	}
	return "", "", false
}

func hasInvalidHostChars(s string) bool {
	for i := range len(s) {
		b := s[i]
		if b <= 0x20 || b >= 0x7f || b == '/' || b == '\\' || b == '@' || b == '?' || b == '#' {
			return true
		}
	}
	return false
}

func isValidPort(p string) bool {
	if p == "" {
		return false
	}
	for i := range len(p) {
		if p[i] < '0' || p[i] > '9' {
			return false
		}
	}
	n, err := strconv.Atoi(p)
	return err == nil && n >= 1 && n <= 65535
}
