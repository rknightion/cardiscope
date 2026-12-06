// SPDX-License-Identifier: Apache-2.0

package session

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

// CookieName is the HttpOnly SameSite=Strict login cookie name.
const CookieName = "cardiscope_sid"

// AuthScope identifies the capability level of an authenticated caller.
type AuthScope string

const (
	// ScopeLoopback applies when authentication is disabled.
	ScopeLoopback AuthScope = "loopback"
	// ScopeAdmin grants full multi-session management and /metrics Bearer access.
	ScopeAdmin AuthScope = "admin"
	// ScopeSession grants workbench access restricted to one SessionID.
	ScopeSession AuthScope = "session"
	// ScopeIngest grants write-only ingest access to one SessionID.
	ScopeIngest AuthScope = "ingest"
)

// Principal describes the verified identity and capability scope of a request.
type Principal struct {
	Scope      AuthScope
	SessionID  string
	SessionUID string
	ViaCookie  bool
	CookieID   string
}

var (
	// ErrAuthDisabled is returned by Login when authentication is not configured.
	ErrAuthDisabled = errors.New("session: authentication is disabled")
	// ErrInvalidCredentials reports an unrecognised, expired, or wrong-scope token.
	ErrInvalidCredentials = errors.New("session: invalid credentials")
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
	id         string
	scope      AuthScope
	sessionID  string
	sessionUID string
	expiresAt  time.Time
	seq        uint64
}

type cookieStore struct {
	mu            sync.RWMutex
	entries       map[string]authCookie
	seq           uint64
	maxTotal      int
	reservedAdmin int
}

func newCookieStore(maxTotal, reservedAdmin int) *cookieStore {
	if maxTotal <= 0 {
		maxTotal = config.MaxAuthCookies
	}
	if reservedAdmin < 0 {
		reservedAdmin = 0
	}
	if reservedAdmin > maxTotal {
		reservedAdmin = maxTotal
	}
	return &cookieStore{
		entries:       make(map[string]authCookie),
		maxTotal:      maxTotal,
		reservedAdmin: reservedAdmin,
	}
}

func (cs *cookieStore) insert(scope AuthScope, sessionID, sessionUID string, now, expiresAt time.Time) (string, error) {
	id, err := generateRandomToken(32)
	if err != nil {
		return "", err
	}

	cs.mu.Lock()
	defer cs.mu.Unlock()

	// Reclaim already-expired cookies before applying eviction bounds.
	for k, c := range cs.entries {
		if !now.Before(c.expiresAt) {
			delete(cs.entries, k)
		}
	}

	maxSessionSlots := cs.maxTotal - cs.reservedAdmin
	if scope == ScopeSession {
		for cs.countScopeLocked(ScopeSession) >= maxSessionSlots || len(cs.entries) >= cs.maxTotal {
			if !cs.evictOldestLocked(ScopeSession) {
				if cs.countScopeLocked(ScopeAdmin) > cs.reservedAdmin {
					if cs.evictOldestLocked(ScopeAdmin) {
						continue
					}
				}
				break
			}
		}
	} else {
		for len(cs.entries) >= cs.maxTotal {
			if !cs.evictOldestLocked(ScopeSession) {
				if !cs.evictOldestLocked(ScopeAdmin) {
					break
				}
			}
		}
	}

	cs.seq++
	cs.entries[id] = authCookie{
		id:         id,
		scope:      scope,
		sessionID:  sessionID,
		sessionUID: sessionUID,
		expiresAt:  expiresAt,
		seq:        cs.seq,
	}
	return id, nil
}

func (cs *cookieStore) countScopeLocked(scope AuthScope) int {
	n := 0
	for _, c := range cs.entries {
		if c.scope == scope {
			n++
		}
	}
	return n
}

func (cs *cookieStore) evictOldestLocked(scope AuthScope) bool {
	var (
		oldestKey string
		oldestSeq uint64
		found     bool
	)
	for k, c := range cs.entries {
		if c.scope != scope {
			continue
		}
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

func (cs *cookieStore) revokeSession(sessionUID string) {
	if sessionUID == "" {
		return
	}
	cs.mu.Lock()
	for k, c := range cs.entries {
		if c.sessionUID == sessionUID {
			delete(cs.entries, k)
		}
	}
	cs.mu.Unlock()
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

// AllowLogin consumes one token from the dedicated global login rate limiter
// (20 req/s, burst 40), completely decoupled from the write-auth-fail limiter.
func (s *Store) AllowLogin() bool {
	return s.loginLimiter.allow()
}

// Login verifies rawToken as Admin or live Session Access (never Session
// Ingest), creates an HttpOnly SameSite=Strict opaque cookie bound to the
// principal's sessionUID, and returns the Principal and Set-Cookie value.
func (s *Store) Login(rawToken string) (Principal, *http.Cookie, error) {
	if !s.authEnabled {
		return Principal{}, nil, ErrAuthDisabled
	}
	if rawToken == "" {
		return Principal{}, nil, ErrInvalidCredentials
	}

	now := s.now().UTC()
	p, ok := s.matchToken(rawToken, now)
	if !ok || (p.Scope != ScopeAdmin && p.Scope != ScopeSession) {
		return Principal{}, nil, ErrInvalidCredentials
	}

	var ttl time.Duration
	if p.Scope == ScopeAdmin {
		ttl = config.AdminCookieTTL
	} else {
		sess, exists := s.Get(p.SessionID)
		if !exists || sess.UID != p.SessionUID {
			return Principal{}, nil, ErrInvalidCredentials
		}
		if sess.ExpiresAt != nil {
			remaining := sess.ExpiresAt.Sub(now)
			if remaining <= 0 {
				s.evictExpired(now)
				return Principal{}, nil, ErrInvalidCredentials
			}
			ttl = min(config.AdminCookieTTL, remaining)
		} else {
			ttl = config.AdminCookieTTL
		}
	}

	expiresAt := now.Add(ttl)
	cookieID, err := s.cookies.insert(p.Scope, p.SessionID, p.SessionUID, now, expiresAt)
	if err != nil {
		return Principal{}, nil, err
	}

	maxAge := int(ttl.Seconds())
	if maxAge < 1 {
		maxAge = 1
	}
	// #nosec G124 -- HttpOnly=true and SameSite=Strict are enforced; Secure is explicitly governed by EffectiveCookieSecure (-cookie-secure or native TLS, never X-Forwarded-Proto).
	cookie := &http.Cookie{
		Name:     CookieName,
		Value:    cookieID,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
		Secure:   s.cfg.EffectiveCookieSecure(),
		MaxAge:   maxAge,
		Expires:  expiresAt,
	}
	p.ViaCookie = true
	p.CookieID = cookieID
	return p, cookie, nil
}

// Logout revokes any login cookie presented on r and returns a clearing
// Set-Cookie header (Max-Age=0).
func (s *Store) Logout(r *http.Request) *http.Cookie {
	if r != nil {
		if c, err := r.Cookie(CookieName); err == nil && c.Value != "" {
			s.cookies.delete(c.Value)
		}
	}
	return s.ClearAuthCookie()
}

// ClearAuthCookie returns an expired HttpOnly SameSite=Strict Set-Cookie
// instructing browsers to delete the login cookie immediately (Max-Age=0).
func (s *Store) ClearAuthCookie() *http.Cookie {
	// #nosec G124 -- HttpOnly=true and SameSite=Strict are enforced; Secure is explicitly governed by EffectiveCookieSecure (-cookie-secure or native TLS, never X-Forwarded-Proto).
	return &http.Cookie{
		Name:     CookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
		Secure:   s.cfg.EffectiveCookieSecure(),
		MaxAge:   -1,
		Expires:  time.Unix(0, 0).UTC(),
	}
}

// AuthenticateRequest verifies Bearer or cardiscope_sid cookie credentials on r.
// When authentication is disabled it returns ScopeLoopback. If an Authorization
// header is present it is evaluated exclusively without falling back to cookies.
func (s *Store) AuthenticateRequest(r *http.Request) (Principal, bool) {
	if !s.authEnabled {
		return Principal{
			Scope:     ScopeLoopback,
			SessionID: config.DefaultSessionID,
		}, true
	}

	now := s.now().UTC()
	tok, hasAuth, isBearer := extractBearerToken(r.Header)
	if hasAuth {
		if !isBearer {
			return Principal{}, false
		}
		return s.matchToken(tok, now)
	}

	c, err := r.Cookie(CookieName)
	if err != nil || c.Value == "" {
		return Principal{}, false
	}

	entry, ok := s.cookies.lookup(c.Value)
	if !ok {
		return Principal{}, false
	}
	if !now.Before(entry.expiresAt) {
		s.cookies.delete(entry.id)
		return Principal{}, false
	}

	switch entry.scope {
	case ScopeAdmin:
		return Principal{
			Scope:     ScopeAdmin,
			ViaCookie: true,
			CookieID:  entry.id,
		}, true
	case ScopeSession:
		sess, exists := s.Get(entry.sessionID)
		if !exists || entry.sessionUID == "" || sess.UID != entry.sessionUID || sess.IsExpired(now) {
			s.cookies.delete(entry.id)
			return Principal{}, false
		}
		return Principal{
			Scope:      ScopeSession,
			SessionID:  sess.ID,
			SessionUID: sess.UID,
			ViaCookie:  true,
			CookieID:   entry.id,
		}, true
	default:
		s.cookies.delete(entry.id)
		return Principal{}, false
	}
}

// IsUIAuthenticated reports whether r carries valid Admin or Session Access
// credentials for rendering the embedded web workbench (or auth is disabled).
func (s *Store) IsUIAuthenticated(r *http.Request) bool {
	if !s.authEnabled {
		return true
	}
	p, ok := s.AuthenticateRequest(r)
	return ok && (p.Scope == ScopeAdmin || p.Scope == ScopeSession)
}

// MetricsGuard wraps GET /metrics so that when authentication is enabled, only
// an Admin Bearer token is permitted (rejecting cookies, Basic Auth, and
// non-admin tokens). When authentication is disabled, requests pass through.
func (s *Store) MetricsGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.authEnabled {
			next.ServeHTTP(w, r)
			return
		}

		tok, _, isBearer := extractBearerToken(r.Header)
		if !isBearer {
			w.Header().Set("WWW-Authenticate", `Bearer realm="cardiscope"`)
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("unauthenticated\n"))
			return
		}

		p, ok := s.matchToken(tok, s.now().UTC())
		if !ok {
			w.Header().Set("WWW-Authenticate", `Bearer realm="cardiscope"`)
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("unauthenticated\n"))
			return
		}
		if p.Scope != ScopeAdmin {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("forbidden\n"))
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (s *Store) matchToken(raw string, now time.Time) (Principal, bool) {
	if raw == "" {
		return Principal{}, false
	}
	sum := sha256.Sum256([]byte(raw))

	if s.hasAdminToken && matchDigest(sum, s.adminTokenHash) {
		return Principal{Scope: ScopeAdmin}, true
	}

	var (
		matched    Principal
		found      bool
		sawExpired bool
	)

	s.mu.RLock()
	if !s.closed {
		for _, sess := range s.sessions {
			if sess.IsExpired(now) {
				sawExpired = true
				continue
			}
			if sess.hasAccessToken && matchDigest(sum, sess.accessTokenHash) && !found {
				matched = Principal{
					Scope:      ScopeSession,
					SessionID:  sess.ID,
					SessionUID: sess.UID,
				}
				found = true
			}
			if sess.hasIngestToken && matchDigest(sum, sess.ingestTokenHash) && !found {
				matched = Principal{
					Scope:      ScopeIngest,
					SessionID:  sess.ID,
					SessionUID: sess.UID,
				}
				found = true
			}
		}
	}
	s.mu.RUnlock()

	if sawExpired {
		s.evictExpired(now)
	}
	return matched, found
}
