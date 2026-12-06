// SPDX-License-Identifier: Apache-2.0

package scrape

import (
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/version"
)

const scrapeAcceptHeader = "application/openmetrics-text;version=1.0.0;q=0.5, text/plain;version=0.0.4;q=0.4"

// Sentinel errors returned by internal/scrape and mapped to coalesced static
// HTTP/JSON error codes in internal/api.
var (
	ErrDisabled             = errors.New("scrape: active scraping is disabled")
	ErrInvalidURL           = errors.New("scrape: url is required")
	ErrInvalidInterval      = errors.New("scrape: invalid interval")
	ErrTargetBlocked        = errors.New("scrape: target blocked by policy")
	ErrRedirectBlocked      = errors.New("scrape: redirects are not allowed")
	ErrTimeout              = errors.New("scrape: target timed out")
	ErrBodyTooLarge         = errors.New("scrape: response body too large")
	ErrUnsupportedMediaType = errors.New("scrape: unsupported media type")
	ErrParseFailed          = errors.New("scrape: exposition parse failed")
	ErrFetchFailed          = errors.New("scrape: fetch failed")
	ErrRateLimited          = errors.New("scrape: rate limited")
	ErrTargetLimitExceeded  = errors.New("scrape: target limit exceeded")
	ErrDuplicateTarget      = errors.New("scrape: target already exists")
	ErrTargetNotFound       = errors.New("scrape: target not found")
	ErrSessionClosed        = errors.New("scrape: session closed")
	ErrDraining             = errors.New("scrape: server draining")
	ErrCanceled             = errors.New("scrape: cancelled")
)

// ErrorCode returns the exact cardiscope API wire error code for err.
func ErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrInvalidURL):
		return "invalid_request"
	case errors.Is(err, ErrDisabled):
		return "scrape_disabled"
	case errors.Is(err, ErrTargetBlocked):
		return "scrape_target_blocked"
	case errors.Is(err, ErrTargetNotFound), errors.Is(err, ErrSessionClosed):
		return "not_found"
	case errors.Is(err, ErrDuplicateTarget):
		return "conflict"
	case errors.Is(err, ErrBodyTooLarge):
		return "scrape_body_too_large"
	case errors.Is(err, ErrUnsupportedMediaType):
		return "scrape_unsupported_media_type"
	case errors.Is(err, ErrInvalidInterval):
		return "validation_failed"
	case errors.Is(err, ErrRedirectBlocked):
		return "scrape_redirect_blocked"
	case errors.Is(err, ErrParseFailed):
		return "scrape_parse_failed"
	case errors.Is(err, ErrRateLimited):
		return "rate_limited"
	case errors.Is(err, ErrTargetLimitExceeded):
		return "limit_exceeded"
	case errors.Is(err, ErrCanceled):
		return "scrape_canceled" //nolint:misspell // cardiscope API wire contract
	case errors.Is(err, ErrDraining):
		return "draining"
	case errors.Is(err, ErrTimeout):
		return "scrape_timeout"
	default:
		return "scrape_fetch_failed"
	}
}

func scrapeOutcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrTargetBlocked):
		return "blocked"
	case errors.Is(err, ErrRedirectBlocked):
		return "redirect_blocked"
	case errors.Is(err, ErrTimeout):
		return "timeout"
	case errors.Is(err, ErrBodyTooLarge):
		return "body_too_large"
	case errors.Is(err, ErrUnsupportedMediaType):
		return "unsupported_media_type"
	case errors.Is(err, ErrParseFailed):
		return "parse_failed"
	case errors.Is(err, ErrRateLimited):
		return "rate_limited"
	case errors.Is(err, ErrCanceled):
		return "canceled" //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
	default:
		return "fetch_failed"
	}
}

// Resolver abstracts DNS lookup for deterministic SSRF and DNS-rebinding tests.
type Resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// ClientOptions configures a DNS-TOCTOU-safe scrape Client.
type ClientOptions struct {
	Policy        *Policy
	Limiter       *ingest.Limiter
	ScrapePoolA   *limit.BytePool
	Resolver      Resolver
	UserAgent     string
	Now           func() time.Time
	RetainSamples bool
}

type allowLoopbackCtxKey struct{}

// Client executes SSRF-hardened, bounded single-scrape HTTP fetches and parses
// exposition responses into pipeline.Batch using disjoint ScrapePoolA and
// shared ingest.Limiter.PoolB.
type Client struct {
	policy        *Policy
	limiter       *ingest.Limiter
	scrapePoolA   *limit.BytePool
	resolver      Resolver
	userAgent     string
	now           func() time.Time
	retainSamples bool

	dialTimeout           time.Duration
	dialAddrTimeout       time.Duration
	tlsHandshakeTimeout   time.Duration
	responseHeaderTimeout time.Duration
	totalTimeout          time.Duration

	rawDialer  *net.Dialer
	dialRaw    func(ctx context.Context, network, addr string) (net.Conn, error)
	transport  *http.Transport
	httpClient *http.Client
}

// NewClient constructs a hardened scrape Client with Proxy: nil,
// DisableCompression: true, DisableKeepAlives: true, HTTP/2 disabled, TLS 1.2+,
// single-resolution DialContext + net.Dialer.Control, and redirects blocked.
func NewClient(opts ClientOptions) *Client {
	return newClientWithOverrides(opts, clientTestOverrides{})
}

type clientTestOverrides struct {
	dialTimeout           time.Duration
	dialAddrTimeout       time.Duration
	tlsHandshakeTimeout   time.Duration
	responseHeaderTimeout time.Duration
	totalTimeout          time.Duration
	rootCAs               *x509.CertPool
}

func newClientWithOverrides(opts ClientOptions, ov clientTestOverrides) *Client {
	limiter := opts.Limiter
	if limiter == nil {
		limiter = ingest.NewLimiter()
	}
	scrapePoolA := opts.ScrapePoolA
	if scrapePoolA == nil {
		scrapePoolA = limit.NewBytePool(config.ScrapePoolABytes, config.ScrapePoolABytes)
	}
	resolver := opts.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	ua := strings.TrimSpace(opts.UserAgent)
	if ua == "" {
		ua = "cardiscope/" + version.Version
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	dialTimeout := ov.dialTimeout
	if dialTimeout <= 0 {
		dialTimeout = config.ScrapeDialTimeout
	}
	dialAddrTimeout := ov.dialAddrTimeout
	if dialAddrTimeout <= 0 {
		dialAddrTimeout = config.ScrapeDialAddrTimeout
	}
	tlsHandshakeTimeout := ov.tlsHandshakeTimeout
	if tlsHandshakeTimeout <= 0 {
		tlsHandshakeTimeout = config.ScrapeTLSHandshakeTimeout
	}
	respHeaderTimeout := ov.responseHeaderTimeout
	if respHeaderTimeout <= 0 {
		respHeaderTimeout = config.ScrapeResponseHeaderTimeout
	}
	totalTimeout := ov.totalTimeout
	if totalTimeout <= 0 {
		totalTimeout = config.ScrapeTotalTimeout
	}

	c := &Client{
		policy:                opts.Policy,
		limiter:               limiter,
		scrapePoolA:           scrapePoolA,
		resolver:              resolver,
		userAgent:             ua,
		now:                   nowFn,
		retainSamples:         opts.RetainSamples,
		dialTimeout:           dialTimeout,
		dialAddrTimeout:       dialAddrTimeout,
		tlsHandshakeTimeout:   tlsHandshakeTimeout,
		responseHeaderTimeout: respHeaderTimeout,
		totalTimeout:          totalTimeout,
	}

	c.rawDialer = &net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: -1,
		Control: func(_, address string, _ syscall.RawConn) error {
			ap, err := netip.ParseAddrPort(address)
			if err != nil {
				return ErrTargetBlocked
			}
			return c.policy.CheckIP(ap.Addr(), c.policy.HasLoopbackRule())
		},
	}
	c.dialRaw = c.rawDialer.DialContext

	c.transport = &http.Transport{
		Proxy:                  nil,
		DialContext:            c.dialContext,
		DisableCompression:     true,
		DisableKeepAlives:      true,
		MaxResponseHeaderBytes: config.ScrapeMaxResponseHeaderBytes,
		TLSHandshakeTimeout:    tlsHandshakeTimeout,
		ResponseHeaderTimeout:  respHeaderTimeout,
		TLSNextProto:           make(map[string]func(string, *tls.Conn) http.RoundTripper),
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    ov.rootCAs,
		},
	}

	c.httpClient = &http.Client{
		Transport: c.transport,
		Jar:       nil,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return ErrRedirectBlocked
		},
	}

	return c
}

// CloseIdleConnections closes any idle transport connections.
func (c *Client) CloseIdleConnections() {
	if c != nil && c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}

func (c *Client) dialContext(ctx context.Context, _ string, addr string) (net.Conn, error) {
	if c.policy == nil {
		return nil, ErrTargetBlocked
	}

	dialCtx, cancel := context.WithTimeout(ctx, c.dialTimeout)
	defer cancel()

	host, portStr, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return nil, ErrTargetBlocked
	}
	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum < 1 || portNum > 65535 {
		return nil, ErrTargetBlocked
	}
	port := uint16(portNum)

	allowLoopback, _ := ctx.Value(allowLoopbackCtxKey{}).(bool)

	var addrs []netip.Addr
	if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
		addrs = []netip.Addr{ip}
	} else {
		resolved, lookupErr := c.resolver.LookupNetIP(dialCtx, "ip", host)
		if lookupErr != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil, ErrCanceled
			}
			if errors.Is(lookupErr, context.DeadlineExceeded) || errors.Is(dialCtx.Err(), context.DeadlineExceeded) || isTimeoutErr(lookupErr) {
				return nil, ErrTimeout
			}
			return nil, ErrFetchFailed
		}
		if len(resolved) == 0 {
			return nil, ErrFetchFailed
		}
		if len(resolved) > config.ScrapeMaxDNSAddrs {
			return nil, ErrTargetBlocked
		}
		addrs = resolved
	}

	// Validate every resolved IP before opening any TCP connection.
	for _, a := range addrs {
		if err := c.policy.CheckIP(a, allowLoopback); err != nil {
			return nil, ErrTargetBlocked
		}
	}

	var lastErr error
	for _, a := range addrs {
		if ctx.Err() != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, ErrTimeout
			}
			return nil, ErrCanceled
		}
		if dialCtx.Err() != nil {
			return nil, ErrTimeout
		}

		unmapped := a.Unmap()
		dialNet := "tcp4"
		if unmapped.Is6() {
			dialNet = "tcp6"
		}
		literalAddr := netip.AddrPortFrom(unmapped, port).String()

		attemptCtx := dialCtx
		var attemptCancel context.CancelFunc
		if len(addrs) > 1 {
			attemptCtx, attemptCancel = context.WithTimeout(dialCtx, c.dialAddrTimeout)
		}

		conn, dialErr := c.dialRaw(attemptCtx, dialNet, literalAddr)
		if attemptCancel != nil {
			attemptCancel()
		}
		if dialErr == nil {
			return conn, nil
		}
		if errors.Is(dialErr, ErrTargetBlocked) {
			return nil, ErrTargetBlocked
		}
		lastErr = dialErr
	}

	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, ErrCanceled
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(dialCtx.Err(), context.DeadlineExceeded) || isTimeoutErr(lastErr) {
		return nil, ErrTimeout
	}
	return nil, ErrFetchFailed
}

// FetchAndParse executes one SSRF-checked GET request for target, reads the
// bounded wire/decompressed body under disjoint ScrapePoolA, parses exposition
// under shared PoolB, and returns the resulting Batch plus PoolB bytes held.
// The caller must release poolBHeld from Limiter.PoolB after Stage 5 finishes.
func (c *Client) FetchAndParse(ctx context.Context, sessionID string, target ValidatedURL) (*pipeline.Batch, int64, error) {
	if c == nil || c.policy == nil {
		return nil, 0, ErrTargetBlocked
	}

	reqCtx, cancel := context.WithTimeout(ctx, c.totalTimeout)
	defer cancel()
	reqCtx = context.WithValue(reqCtx, allowLoopbackCtxKey{}, target.AllowLoopback)

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, target.Canonical, nil)
	if err != nil {
		return nil, 0, ErrTargetBlocked
	}
	req.Header.Set("Accept", scrapeAcceptHeader)
	req.Header.Set("Accept-Encoding", "gzip")
	req.Header.Set("User-Agent", c.userAgent)

	// #nosec G107 -- target.Canonical is validated by Policy.ValidateURL and dialled via DNS-TOCTOU-safe DialContext + Control.
	resp, err := c.httpClient.Do(req)
	if resp != nil && resp.Body != nil {
		defer func() { _ = resp.Body.Close() }()
	}
	if err != nil {
		return nil, 0, classifyDoError(ctx, reqCtx, err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, 0, ErrFetchFailed
	}

	ct := resp.Header.Get("Content-Type")
	if _, ok := ingest.NegotiateExpositionMediaType(ct); !ok {
		return nil, 0, ErrUnsupportedMediaType
	}

	isGzip, encOK := parseScrapeContentEncoding(resp.Header)
	if !encOK {
		return nil, 0, ErrFetchFailed
	}

	if resp.ContentLength > config.ScrapeMaxCompressedBytes {
		return nil, 0, ErrBodyTooLarge
	}

	wireLimit := &wireLimitReader{
		r:     resp.Body,
		limit: config.ScrapeMaxCompressedBytes,
	}

	var bodyReader io.Reader = wireLimit
	if isGzip {
		gz, gzErr := gzip.NewReader(wireLimit)
		if gzErr != nil {
			if wireLimit.exceeded {
				return nil, 0, ErrBodyTooLarge
			}
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil, 0, ErrCanceled
			}
			if errors.Is(reqCtx.Err(), context.DeadlineExceeded) || isTimeoutErr(gzErr) {
				return nil, 0, ErrTimeout
			}
			return nil, 0, ErrFetchFailed
		}
		defer func() { _ = gz.Close() }()
		bodyReader = gz
	}

	batch, poolBHeld, parseErr := ingest.ReadAndParseExposition(
		reqCtx,
		bodyReader,
		ct,
		c.scrapePoolA,
		c.limiter.PoolB,
		c.limiter.WaitTimeout,
		sessionID,
		config.ScrapeMaxDecompressedBytes,
		c.now().UTC(),
		ingest.DecodeOptions{
			RetainSamples: c.retainSamples,
			MaxBatchBytes: config.MaxBatchBytes,
		},
	)
	if parseErr != nil {
		return nil, 0, classifyParseError(ctx, reqCtx, wireLimit.exceeded, parseErr)
	}

	batch.SessionID = sessionID
	batch.ReceivedAt = c.now().UTC()
	return batch, poolBHeld, nil
}

func parseScrapeContentEncoding(h http.Header) (isGzip bool, ok bool) {
	vals := h.Values("Content-Encoding")
	if len(vals) == 0 {
		return false, true
	}
	if len(vals) > 1 {
		return false, false
	}
	enc := strings.TrimSpace(vals[0])
	switch {
	case enc == "":
		return false, true
	case strings.EqualFold(enc, "gzip"):
		return true, true
	default:
		return false, false
	}
}

func classifyDoError(parentCtx, reqCtx context.Context, err error) error {
	switch {
	case errors.Is(err, ErrRedirectBlocked):
		return ErrRedirectBlocked
	case errors.Is(err, ErrTargetBlocked):
		return ErrTargetBlocked
	case errors.Is(err, ErrTimeout):
		return ErrTimeout
	case errors.Is(err, ErrCanceled):
		return ErrCanceled
	case errors.Is(parentCtx.Err(), context.Canceled):
		return ErrCanceled
	case errors.Is(parentCtx.Err(), context.DeadlineExceeded), errors.Is(reqCtx.Err(), context.DeadlineExceeded), isTimeoutErr(err):
		return ErrTimeout
	default:
		return ErrFetchFailed
	}
}

func classifyParseError(parentCtx, reqCtx context.Context, wireExceeded bool, err error) error {
	if wireExceeded || errors.Is(err, ErrBodyTooLarge) || errors.Is(err, ingest.ErrBodyTooLarge) || errors.Is(err, ingest.ErrBatchTooLarge) {
		return ErrBodyTooLarge
	}
	if errors.Is(err, ingest.ErrUnsupportedMediaType) {
		return ErrUnsupportedMediaType
	}
	if errors.Is(err, limit.ErrPoolExhausted) || errors.Is(err, limit.ErrPoolLimitExceeded) {
		return ErrRateLimited
	}
	if errors.Is(parentCtx.Err(), context.Canceled) {
		return ErrCanceled
	}
	if errors.Is(parentCtx.Err(), context.DeadlineExceeded) || errors.Is(reqCtx.Err(), context.DeadlineExceeded) || isTimeoutErr(err) {
		return ErrTimeout
	}
	if errors.Is(err, ingest.ErrBodyReadFailed) {
		return ErrFetchFailed
	}
	var expErr *ingest.ExpositionParseError
	if errors.As(err, &expErr) {
		return ErrParseFailed
	}
	return ErrFetchFailed
}

func isTimeoutErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

type wireLimitReader struct {
	r        io.Reader
	limit    int64
	read     int64
	exceeded bool
}

func (w *wireLimitReader) Read(p []byte) (int, error) {
	if w.exceeded {
		return 0, ErrBodyTooLarge
	}
	rem := w.limit - w.read
	if rem <= 0 {
		var probe [1]byte
		n, err := w.r.Read(probe[:])
		if n > 0 {
			w.exceeded = true
			return 0, ErrBodyTooLarge
		}
		return 0, err
	}
	if int64(len(p)) > rem+1 {
		p = p[:rem+1]
	}
	n, err := w.r.Read(p)
	if int64(n) > rem {
		w.exceeded = true
		return 0, ErrBodyTooLarge
	}
	w.read += int64(n)
	return n, err
}
