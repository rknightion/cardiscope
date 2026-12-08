// SPDX-License-Identifier: Apache-2.0

package workspace

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

// CookieName is the HttpOnly SameSite=Strict login cookie name.
const CookieName = "cardiscope_sid"

// Principal describes a verified request. There is one principal: a request
// either carries the shared token (or auth is disabled) or it is rejected.
// ViaCookie records whether the login cookie was the credential, which the
// /prom/ and scrape same-origin guards need.
type Principal struct {
	ViaCookie bool
	CookieID  string
}

var (
	// ErrAuthDisabled is returned by Login when authentication is not configured.
	ErrAuthDisabled = errors.New("workspace: authentication is disabled")
	// ErrInvalidCredentials reports an unrecognised or expired credential.
	ErrInvalidCredentials = errors.New("workspace: invalid credentials")
)

// tokenBucket implements a standard-library mutex-guarded token bucket without
// per-IP map allocations.
type tokenBucket struct {
	mu       sync.Mutex
	rate     float64
	burst    float64
	tokens   float64
	lastTime time.Time
	now      func() time.Time
}

func newTokenBucket(rate, burst float64, now func() time.Time) *tokenBucket {
	if now == nil {
		now = time.Now
	}
	return &tokenBucket{
		rate:   rate,
		burst:  burst,
		tokens: burst,
		now:    now,
	}
}

func (b *tokenBucket) allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.now()
	if b.lastTime.IsZero() {
		b.lastTime = now
		b.tokens = b.burst
	} else if elapsed := now.Sub(b.lastTime).Seconds(); elapsed > 0 {
		b.tokens = min(b.burst, b.tokens+elapsed*b.rate)
		b.lastTime = now
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

type authCookie struct {
	id        string
	expiresAt time.Time
	seq       uint64
}

// cookieStore maps opaque login cookie IDs to their expiry. It holds at most
// maxTotal entries and evicts the oldest on overflow.
type cookieStore struct {
	mu       sync.RWMutex
	entries  map[string]authCookie
	seq      uint64
	maxTotal int
}

func newCookieStore(maxTotal int) *cookieStore {
	if maxTotal <= 0 {
		maxTotal = config.MaxAuthCookies
	}
	return &cookieStore{
		entries:  make(map[string]authCookie),
		maxTotal: maxTotal,
	}
}

func (cs *cookieStore) insert(now, expiresAt time.Time) (string, error) {
	id, err := generateRandomToken(32)
	if err != nil {
		return "", err
	}

	cs.mu.Lock()
	defer cs.mu.Unlock()

	// Reclaim already-expired cookies before applying the eviction bound.
	for k, c := range cs.entries {
		if !now.Before(c.expiresAt) {
			delete(cs.entries, k)
		}
	}
	for len(cs.entries) >= cs.maxTotal {
		if !cs.evictOldestLocked() {
			break
		}
	}

	cs.seq++
	cs.entries[id] = authCookie{id: id, expiresAt: expiresAt, seq: cs.seq}
	return id, nil
}

func (cs *cookieStore) evictOldestLocked() bool {
	var (
		oldestKey string
		oldestSeq uint64
		found     bool
	)
	for k, c := range cs.entries {
		if !found || c.seq < oldestSeq {
			oldestKey = k
			oldestSeq = c.seq
			found = true
		}
	}
	if !found {
		return false
	}
	delete(cs.entries, oldestKey)
	return true
}

func (cs *cookieStore) lookup(id string) (authCookie, bool) {
	cs.mu.RLock()
	c, ok := cs.entries[id]
	cs.mu.RUnlock()
	return c, ok
}

func (cs *cookieStore) delete(id string) {
	if id == "" {
		return
	}
	cs.mu.Lock()
	delete(cs.entries, id)
	cs.mu.Unlock()
}

func (cs *cookieStore) len() int {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return len(cs.entries)
}

func (cs *cookieStore) sweep(now time.Time) {
	cs.mu.Lock()
	for k, c := range cs.entries {
		if !now.Before(c.expiresAt) {
			delete(cs.entries, k)
		}
	}
	cs.mu.Unlock()
}

func (cs *cookieStore) clear() {
	cs.mu.Lock()
	cs.entries = make(map[string]authCookie)
	cs.mu.Unlock()
}

func generateRandomToken(numBytes int) (string, error) {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func matchDigest(sum, expected [32]byte) bool {
	return subtle.ConstantTimeCompare(sum[:], expected[:]) == 1
}

func extractBearerToken(h http.Header) (token string, hasAuthHeader bool, isBearer bool) {
	vals := h.Values("Authorization")
	if len(vals) == 0 {
		return "", false, false
	}
	if len(vals) > 1 {
		return "", true, false
	}
	trimmed := strings.TrimSpace(vals[0])
	if len(trimmed) > 7 && strings.EqualFold(trimmed[:7], "bearer ") {
		tok := strings.TrimSpace(trimmed[7:])
		if tok != "" {
			return tok, true, true
		}
	}
	return "", true, false
}

// matchToken compares raw against the active shared token digest in constant
// time. It always hashes raw, so a request takes the same time whether or not
// auth is configured with a token.
func (w *Workspace) matchToken(raw string) bool {
	_, ok := w.matchTokenVersion(raw)
	return ok
}

func (w *Workspace) matchTokenVersion(raw string) (*[32]byte, bool) {
	if raw == "" {
		return nil, false
	}
	sum := sha256.Sum256([]byte(raw))
	expected := w.tokenHash.Load()
	if expected == nil {
		return nil, false
	}
	if !matchDigest(sum, *expected) {
		return nil, false
	}
	return expected, true
}

// ReloadAuthToken re-reads the configured auth token file (-auth-token-file or
// CARDISCOPE_AUTH_TOKEN_FILE) and atomically swaps the active SHA-256 digest
// when the token changes, revoking login cookies minted under the previous
// token. It is a no-op when authentication is disabled or configured from a
// static token (-auth-token or CARDISCOPE_AUTH_TOKEN). On any read or
// validation failure, the current token and cookies remain active and a
// warning naming -auth-token-file (never the token value) is logged.
func (w *Workspace) ReloadAuthToken() error {
	if w.authTokenFile == "" {
		return nil
	}

	w.authReloadMu.Lock()
	defer w.authReloadMu.Unlock()

	tok, err := config.ReadAuthTokenFile(w.authTokenFile)
	if err != nil {
		reason := authTokenReloadReason(err)
		w.logger.Warn("failed to reload -auth-token-file; keeping current token", "reason", reason)
		return fmt.Errorf("reload -auth-token-file failed: %s", reason)
	}

	newHash := sha256.Sum256([]byte(tok))
	cur := w.tokenHash.Load()
	if cur != nil && matchDigest(newHash, *cur) {
		return nil
	}

	w.tokenHash.Store(&newHash)
	w.cookies.clear()
	w.logger.Info("reloaded auth token from -auth-token-file")
	return nil
}

func authTokenReloadReason(err error) string {
	switch {
	case errors.Is(err, config.ErrAuthTokenFileNonRegular):
		return "non_regular"
	case errors.Is(err, config.ErrAuthTokenFileTooLarge):
		return "too_large"
	case errors.Is(err, config.ErrAuthTokenEmpty):
		return "empty"
	case errors.Is(err, config.ErrAuthTokenTooShort):
		return "too_short"
	case errors.Is(err, config.ErrAuthTokenInvalidChars):
		return "invalid_characters"
	default:
		return "unreadable"
	}
}

// AllowLogin consumes one token from the dedicated global login rate limiter
// (20 req/s, burst 40), decoupled from the failed-write-auth limiter.
func (w *Workspace) AllowLogin() bool {
	return w.loginLimiter.allow()
}

// Login verifies rawToken against the shared token in constant time, creates
// an opaque HttpOnly SameSite=Strict login cookie, and returns its Principal
// and Set-Cookie value.
func (w *Workspace) Login(rawToken string) (Principal, *http.Cookie, error) {
	if !w.authEnabled {
		return Principal{}, nil, ErrAuthDisabled
	}
	expected, ok := w.matchTokenVersion(rawToken)
	if !ok {
		return Principal{}, nil, ErrInvalidCredentials
	}

	now := w.now().UTC()
	ttl := config.AuthCookieTTL
	expiresAt := now.Add(ttl)
	cookieID, err := w.cookies.insert(now, expiresAt)
	if err != nil {
		return Principal{}, nil, err
	}
	if w.tokenHash.Load() != expected {
		w.cookies.delete(cookieID)
		return Principal{}, nil, ErrInvalidCredentials
	}

	// #nosec G124 -- HttpOnly=true and SameSite=Strict are enforced; Secure is explicitly governed by EffectiveCookieSecure (-cookie-secure or native TLS, never X-Forwarded-Proto).
	cookie := &http.Cookie{
		Name:     CookieName,
		Value:    cookieID,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
		Secure:   w.cookieSecure,
		MaxAge:   int(ttl.Seconds()),
		Expires:  expiresAt,
	}
	return Principal{ViaCookie: true, CookieID: cookieID}, cookie, nil
}

// Logout revokes any login cookie presented on r and returns a clearing
// Set-Cookie header (Max-Age=0).
func (w *Workspace) Logout(r *http.Request) *http.Cookie {
	if r != nil {
		if c, err := r.Cookie(CookieName); err == nil && c.Value != "" {
			w.cookies.delete(c.Value)
		}
	}
	return w.ClearAuthCookie()
}

// ClearAuthCookie returns an expired HttpOnly SameSite=Strict Set-Cookie
// instructing browsers to delete the login cookie immediately (Max-Age=0).
func (w *Workspace) ClearAuthCookie() *http.Cookie {
	// #nosec G124 -- HttpOnly=true and SameSite=Strict are enforced; Secure is explicitly governed by EffectiveCookieSecure (-cookie-secure or native TLS, never X-Forwarded-Proto).
	return &http.Cookie{
		Name:     CookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
		Secure:   w.cookieSecure,
		MaxAge:   -1,
		Expires:  time.Unix(0, 0).UTC(),
	}
}

// AuthenticateRequest verifies a Bearer token or cardiscope_sid login cookie
// on r. When authentication is disabled every request is authenticated (the
// Host guard still applies). If an Authorization header is present it is
// evaluated exclusively, without falling back to the cookie, and only Bearer
// is accepted: HTTP Basic is accepted on POST /api/v1/write alone, through
// ResolveIngest.
func (w *Workspace) AuthenticateRequest(r *http.Request) (Principal, bool) {
	if !w.authEnabled {
		return Principal{}, true
	}

	tok, hasAuth, isBearer := extractBearerToken(r.Header)
	if hasAuth {
		if !isBearer || !w.matchToken(tok) {
			return Principal{}, false
		}
		return Principal{}, true
	}

	c, err := r.Cookie(CookieName)
	if err != nil || c.Value == "" {
		return Principal{}, false
	}
	entry, ok := w.cookies.lookup(c.Value)
	if !ok {
		return Principal{}, false
	}
	if !w.now().UTC().Before(entry.expiresAt) {
		w.cookies.delete(entry.id)
		return Principal{}, false
	}
	return Principal{ViaCookie: true, CookieID: entry.id}, true
}

// IsUIAuthenticated reports whether r may load the embedded web workbench
// (auth disabled, or a valid Bearer token or login cookie).
func (w *Workspace) IsUIAuthenticated(r *http.Request) bool {
	_, ok := w.AuthenticateRequest(r)
	return ok
}

// MetricsGuard wraps GET /metrics so that when authentication is enabled only
// the shared token as a Bearer header is accepted (never a cookie or Basic).
// When authentication is disabled, requests pass through.
func (w *Workspace) MetricsGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if !w.authEnabled {
			next.ServeHTTP(rw, r)
			return
		}
		tok, _, isBearer := extractBearerToken(r.Header)
		if !isBearer || !w.matchToken(tok) {
			rw.Header().Set("WWW-Authenticate", `Bearer realm="cardiscope"`)
			rw.Header().Set("Content-Type", "text/plain; charset=utf-8")
			rw.WriteHeader(http.StatusUnauthorized)
			_, _ = rw.Write([]byte("unauthenticated\n"))
			return
		}
		next.ServeHTTP(rw, r)
	})
}
