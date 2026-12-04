// SPDX-License-Identifier: Apache-2.0

package session

import (
	"net/http"
	"strings"
)

const (
	// HeaderCSRF is the required custom header for browser-originated mutating
	// /api/v1/ requests that do not authenticate with a Bearer token.
	HeaderCSRF = "X-Cardiscope-CSRF"

	errBasicAuthJSON = `{"error":{"code":"unauthenticated","message":"basic auth is only permitted on /api/v1/write"}}`
	errCSRFJSON      = `{"error":{"code":"forbidden","message":"missing CSRF header or bearer token"}}`
)

// CSRF enforces management-API authentication hygiene and cross-site request
// forgery protection across /api/v1/ routes (excluding /api/v1/write):
//
//   - Any Authorization: Basic header is rejected with 401 unauthenticated so
//     cached browser Basic credentials can never bypass CSRF controls.
//   - Mutating methods (POST, PUT, PATCH, DELETE) must present either a
//     non-empty Authorization: Bearer token or the exact header
//     X-Cardiscope-CSRF: 1; otherwise 403 forbidden is returned.
//
// Content-Type validation is deliberately left to individual handlers so
// text/plain exposition endpoints (M6) pass through cleanly.
func CSRF(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/write" {
			next.ServeHTTP(w, r)
			return
		}

		if hasBasicAuth(r.Header) {
			writeJSONError(w, http.StatusUnauthorized, errBasicAuthJSON)
			return
		}

		if isMutatingMethod(r.Method) {
			if !hasNonEmptyBearer(r.Header) && !hasValidCSRFHeader(r.Header) {
				writeJSONError(w, http.StatusForbidden, errCSRFJSON)
				return
			}
		}

		next.ServeHTTP(w, r)
	})
}

func isMutatingMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func hasBasicAuth(h http.Header) bool {
	for _, raw := range h.Values("Authorization") {
		trimmed := strings.TrimSpace(raw)
		if len(trimmed) < 5 {
			continue
		}
		if strings.EqualFold(trimmed[:5], "basic") && (len(trimmed) == 5 || trimmed[5] == ' ' || trimmed[5] == '\t') {
			return true
		}
	}
	return false
}

func hasNonEmptyBearer(h http.Header) bool {
	for _, raw := range h.Values("Authorization") {
		trimmed := strings.TrimSpace(raw)
		if len(trimmed) > 7 && strings.EqualFold(trimmed[:7], "bearer ") {
			if strings.TrimSpace(trimmed[7:]) != "" {
				return true
			}
		}
	}
	return false
}

func hasValidCSRFHeader(h http.Header) bool {
	vals := h.Values(HeaderCSRF)
	return len(vals) == 1 && vals[0] == "1"
}

func writeJSONError(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}
