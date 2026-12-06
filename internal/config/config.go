// SPDX-License-Identifier: Apache-2.0

// Package config parses, validates, and holds runtime configuration and fixed
// internal safety bounds for cardiscope.
package config

import (
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Fixed internal safety caps compiled into v1 rather than exposed as CLI flags.
const (
	// Ingest byte and wire caps.
	MaxRequestBytes               = 8 << 20  // 8 MiB compressed HTTP request body cap
	MaxDecodedBytes               = 32 << 20 // 32 MiB Snappy-decompressed payload cap
	MaxInflightWrites             = 64       // global concurrent remote-write request cap
	CompressedPoolGlobal          = 16 << 20 // 16 MiB Pool A global byte budget
	CompressedPoolPerSession      = 8 << 20  // 8 MiB Pool A per-session byte budget
	DecodedPoolGlobal             = 48 << 20 // 48 MiB Pool B global byte budget
	DecodedPoolPerSession         = 32 << 20 // 32 MiB Pool B per-session byte budget
	MaxTimeSeriesPerRequest       = 20_000
	MaxLabelPairsPerRequest       = 320_000
	MaxLabelsPerSeries            = 128
	MaxSymbols                    = 200_000
	MaxSymbolBytes                = 4 << 10 // 4 KiB
	MaxSamplesPerRequest          = 100_000
	MaxHistogramsPerRequest       = 20_000
	MaxExemplarsPerRequest        = 20_000
	MaxMetadataPerRequest         = 20_000
	MaxLabelNameBytes             = 1 << 10 // 1 KiB
	MaxLabelValueBytes            = 4 << 10 // 4 KiB
	MaxHelpBytes                  = 1024
	MaxUnitBytes                  = 128
	MaxBatchBytes                 = 32 << 20 // 32 MiB
	MaxHistogramBucketsPerRequest = 200_000
	MaxHistogramSpansPerRequest   = 50_000
	MaxCustomValuesPerRequest     = 50_000
	MaxHistogramBucketsPerSample  = 1_024
	MaxHistogramSpansPerSide      = 256
	MaxCustomValuesPerSample      = 1_024
	MaxExemplarLabels             = 32
	MaxExemplarLabelBytes         = 512
	MaxExemplarBytesPerRequest    = 1 << 20 // 1 MiB

	// Ingest runtime mechanics.
	IngestReadChunkBytes = 64 << 10
	SemaphoreWaitTimeout = 100 * time.Millisecond
	ShutdownTimeout      = 5 * time.Second
	DefaultSessionID     = "default"

	// Catalogue memory caps.
	MaxMetricsPerSession    = 10_000
	MaxMetricsGlobal        = 25_000
	MaxLabelNamesPerSession = 10_000
	MaxLabelNamesGlobal     = 25_000
	MaxFamilyMetadataGlobal = 25_000
	MaxLabelPairsGlobal     = 4_000_000
	MaxSessionStringBytes   = 32 << 20 // 32 MiB
	MaxStringBytesGlobal    = 96 << 20 // 96 MiB

	// Rule and API caps.
	MaxRulesPerSession    = 200
	MaxRegexLength        = 1024
	MaxRuleFieldBytes     = 4 << 10 // 4 KiB
	MaxRuleSourceLabels   = 16
	MaxKeepMetricsEntries = 500
	MaxLoginBodyBytes     = 4 << 10  // 4 KiB
	MaxSessionBodyBytes   = 64 << 10 // 64 KiB
	MaxRulesBodyBytes     = 1 << 20  // 1 MiB
	DefaultIncludedDPM    = 1.0

	// Auth and rate-limit caps.
	MinAdminTokenBytes     = 32
	maxAdminTokenFileBytes = 64 << 10 // 64 KiB cap on -admin-token-file reads
	MaxAuthCookies         = 1024
	ReservedAdminCookies   = 64
	AdminCookieTTL         = 8 * time.Hour
	SessionRateLimit       = 100
	SessionRateBurst       = 200
	LoginRateLimit         = 20
	LoginRateBurst         = 40
	WriteAuthFailRateLimit = 20
	WriteAuthFailRateBurst = 40

	// Native TLS safety caps and certificate reload cadence.
	MaxTLSPEMBytes    = 1 << 20 // 1 MiB per-file read cap for -tls-cert and -tls-key
	TLSReloadInterval = 60 * time.Second

	// History storage, spool, and eviction mechanics.
	HistorySpoolInterval              = 2 * time.Minute
	HistorySpoolMaxBytes        int64 = 16 << 20 // 16 MiB
	HistoryMaxPendingSpools           = 2
	HistoryCoalesceSpan               = 15 * time.Minute
	HistorySubBlockMaxSeries          = 512
	HistorySubBlockMaxBytes           = 128 << 10 // 128 KiB
	HistoryChunkMaxSamples            = 120
	HistoryTier1MaxLabelValues        = 256
	HistoryTmpfsDefaultCapBytes int64 = 64 << 20 // 64 MiB
	HistoryMaxConcurrentSeals         = 2
	HistoryMaxOOOWindow               = 30 * time.Minute
	HistoryMaxFutureSkew              = 10 * time.Minute
	HistoryENOSPCBackoff              = 30 * time.Second

	// M10 query safety caps.
	MaxQueryBodyBytes                    = 64 << 10 // 64 KiB
	MaxQueryGetBytes                     = 16 << 10 // 16 KiB
	MaxConcurrentQueries                 = 4
	QueryMemPoolGlobalBytes        int64 = 32 << 20 // 32 MiB
	QueryMemPoolSessionBytes       int64 = 24 << 20 // 24 MiB
	QueryMaxOpenFDs                      = 8
	QueryTimeout                         = 15 * time.Second
	QueryLookbackDelta                   = 5 * time.Minute
	QueryMaxSamples                      = 1_000_000
	QueryMaxHistogramBuckets             = 2_000_000
	QueryMaxSteps                        = 1_200
	QueryDefaultSeriesLimit              = 50
	QueryDefaultExemplarsLimit           = 100
	QueryMaxSeriesLimit                  = 500
	QueryMaxCollapseFanIn                = 1_000
	QueryMaxHistogramSeries              = 10
	QueryMaxHistogramSteps               = 120
	QueryMaxHistogramResponseBytes       = 8 << 20 // 8 MiB
	HistorySeriesMaxPageBuckets          = 2_048

	// Forwarding runtime mechanics and safety caps (#14, #98).
	ForwardTimeout                       = 10 * time.Second
	MaxInflightForwards                  = 32
	MaxInflightForwardsPerSession        = 16
	MaxConcurrentForwardEncodes          = 4
	ForwardVerdictPoolGlobalBytes  int64 = 48 << 20 // 48 MiB global Stage 3 verdict budget
	ForwardVerdictPoolSessionBytes int64 = 32 << 20 // 32 MiB per-session Stage 3 verdict budget
	ForwardEncodePoolBytes         int64 = 72 << 20 // 72 MiB post-rule protobuf + Snappy budget
	ForwardWirePoolGlobalBytes     int64 = 16 << 20 // 16 MiB compressed wire body global budget
	ForwardWirePoolSessionBytes    int64 = 8 << 20  // 8 MiB compressed wire body per-session budget
	MaxForwardDecodedBytes               = MaxDecodedBytes
	MaxForwardBodyBytes                  = MaxRequestBytes
	ForwardSnappySlackBytes              = 64 << 10 // 64 KiB slack threshold for Snappy tight copy
	MaxForwardCAFileBytes                = 1 << 20  // 1 MiB cap on -forward-ca-file
	MaxForwardResponseDrainBytes         = 4 << 10  // 4 KiB max downstream response drain
	DefaultForwardProtocol               = "auto"
	MaxForwardRetryAfter                 = 60 * time.Second

	// Active /metrics URL scraper safety caps (#16).
	ScrapeDialTimeout                  = 5 * time.Second
	ScrapeDialAddrTimeout              = 2 * time.Second
	ScrapeTLSHandshakeTimeout          = 5 * time.Second
	ScrapeResponseHeaderTimeout        = 5 * time.Second
	ScrapeTotalTimeout                 = 10 * time.Second
	ScrapeMaxResponseHeaderBytes       = 64 << 10        // 64 KiB
	ScrapeMaxCompressedBytes           = MaxRequestBytes // 8 MiB
	ScrapeMaxDecompressedBytes         = MaxRequestBytes // 8 MiB
	ScrapePoolABytes             int64 = 8 << 20         // 8 MiB global / 8 MiB per-session disjoint ScrapePoolA
	ScrapeMinInterval                  = 5 * time.Second
	ScrapeMaxInterval                  = 1 * time.Hour
	ScrapeDefaultInterval              = 15 * time.Second
	ScrapeMaxBackoff                   = 5 * time.Minute
	ScrapeMaxTargetsPerSession         = 8
	ScrapeMaxTargetsGlobal             = 64
	ScrapeMaxConcurrentOnce            = 4
	ScrapeMaxConcurrentInterval        = 4
	ScrapeMaxURLBytes                  = 2048
	ScrapeMaxAllowHosts                = 256
	ScrapeMaxDNSAddrs                  = 16
	ScrapeRequestBodyBytes             = 16 << 10 // 16 KiB
)

// Validation bounds for configurable settings.
const (
	DefaultListen              = "127.0.0.1:8080"
	DefaultLogLevel            = "info"
	DefaultMaxSeriesPerSession = 100_000
	DefaultMaxSeriesGlobal     = 250_000
	DefaultActiveWindow        = 20 * time.Minute
	DefaultMaxSessions         = 32
	DefaultSessionTTL          = 4 * time.Hour

	MinShutdownDrainDelay = 0 * time.Second
	MaxShutdownDrainDelay = 60 * time.Second
	MinSeriesPerSession   = 100
	MaxSeriesPerSession   = 500_000
	MaxSeriesGlobalCap    = 1_000_000
	MinActiveWindow       = 1 * time.Minute
	MaxActiveWindow       = 2 * time.Hour
	MinSessions           = 1
	MaxSessionsCap        = 128
	MinSessionTTL         = 15 * time.Minute
	MaxSessionTTL         = 24 * time.Hour

	DefaultHistoryRetention          = time.Hour
	MinHistoryRetention              = 5 * time.Minute
	MaxHistoryRetention              = 24 * time.Hour
	DefaultHistoryMaxDiskBytes int64 = 10 << 30  // 10 GiB
	MinHistoryMaxDiskBytes     int64 = 64 << 20  // 64 MiB
	MaxHistoryMaxDiskBytes     int64 = 100 << 30 // 100 GiB
)

// Config holds the parsed and validated runtime configuration for cardiscope.
type Config struct {
	ShowVersion                  bool
	Listen                       string
	AllowUnauthenticated         bool
	AllowedHosts                 []string
	ShutdownDrainDelay           time.Duration
	LogLevel                     string
	MaxSeriesPerSession          int
	MaxSeriesGlobal              int
	ActiveWindow                 time.Duration
	MaxSessions                  int
	DefaultSessionTTL            time.Duration
	AdminTokenFile               string
	AdminToken                   string
	ResolvedAdminToken           string
	CookieSecure                 bool
	TLSCertFile                  string
	TLSKeyFile                   string
	DataDir                      string
	HistoryRetention             time.Duration
	HistoryMaxDiskBytes          int64
	HistoryMaxDiskSet            bool
	ForwardURL                   string
	ForwardProtocol              string
	ForwardProtocolSet           bool
	ForwardCAFile                string
	ResolvedForwardCAPEM         []byte
	ForwardAllowInsecureHTTP     bool
	ForwardBearerTokenFile       string
	ForwardBearerToken           string
	ResolvedForwardBearerToken   string
	ForwardBasicAuthUser         string
	ForwardBasicAuthPasswordFile string
	ForwardBasicAuthPassword     string
	ResolvedForwardBasicAuthPass string
	ScrapeEnabled                bool
	ScrapeAllowHosts             []string
	ScrapeAllowPrivate           bool
}

// Defaults returns a Config populated with built-in default values.
func Defaults() Config {
	return Config{
		Listen:              DefaultListen,
		LogLevel:            DefaultLogLevel,
		MaxSeriesPerSession: DefaultMaxSeriesPerSession,
		MaxSeriesGlobal:     DefaultMaxSeriesGlobal,
		ActiveWindow:        DefaultActiveWindow,
		MaxSessions:         DefaultMaxSessions,
		DefaultSessionTTL:   DefaultSessionTTL,
		HistoryRetention:    DefaultHistoryRetention,
		HistoryMaxDiskBytes: DefaultHistoryMaxDiskBytes,
		ForwardProtocol:     DefaultForwardProtocol,
	}
}

func newFlagSet(cfg *Config, allowedHostsRaw, scrapeAllowHostsRaw *string) *flag.FlagSet {
	fs := flag.NewFlagSet("cardiscope", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	fs.BoolVar(&cfg.ShowVersion, "version", false, "Print version information and exit")
	fs.StringVar(&cfg.Listen, "listen", DefaultListen, "HTTP listen address (host:port)")
	fs.BoolVar(&cfg.AllowUnauthenticated, "allow-unauthenticated", false, "Allow unauthenticated non-loopback bind")
	fs.StringVar(allowedHostsRaw, "allowed-hosts", "", "Comma-separated extra allowed Host values (or *) when auth is disabled")
	fs.DurationVar(&cfg.ShutdownDrainDelay, "shutdown-drain-delay", 0, "Duration to return 503 during graceful shutdown (0s-60s)")
	fs.StringVar(&cfg.LogLevel, "log-level", DefaultLogLevel, "Log level: debug, info, warn, or error")
	fs.IntVar(&cfg.MaxSeriesPerSession, "max-series-per-session", DefaultMaxSeriesPerSession, "Maximum active series per session (100-500000)")
	fs.IntVar(&cfg.MaxSeriesGlobal, "max-series-global", DefaultMaxSeriesGlobal, "Maximum active series across all sessions (max-series-per-session..1000000)")
	fs.DurationVar(&cfg.ActiveWindow, "active-window", DefaultActiveWindow, "Rolling active series window (1m-2h)")
	fs.IntVar(&cfg.MaxSessions, "max-sessions", DefaultMaxSessions, "Maximum concurrent sessions (1-128)")
	fs.DurationVar(&cfg.DefaultSessionTTL, "default-session-ttl", DefaultSessionTTL, "Default TTL for created sessions (15m-24h)")
	fs.StringVar(&cfg.AdminTokenFile, "admin-token-file", "", "Path to file containing the admin token (>= 32 bytes)")
	fs.BoolVar(&cfg.CookieSecure, "cookie-secure", false, "Set Secure attribute on login cookies")
	fs.StringVar(&cfg.TLSCertFile, "tls-cert", "", "Path to PEM-encoded TLS server certificate (must be paired with -tls-key)")
	fs.StringVar(&cfg.TLSKeyFile, "tls-key", "", "Path to unencrypted PEM-encoded TLS private key (must be paired with -tls-cert)")
	fs.StringVar(&cfg.DataDir, "data-dir", "", "Scratch directory for rolling metric sample history (default: OS temp directory)")
	fs.DurationVar(&cfg.HistoryRetention, "history-retention", DefaultHistoryRetention, "Rolling metric sample history retention: 0s (disabled) or 5m-24h")
	fs.Int64Var(&cfg.HistoryMaxDiskBytes, "history-max-disk-bytes", DefaultHistoryMaxDiskBytes, "Maximum scratch disk budget in bytes for sample history (64 MiB-100 GiB)")
	fs.StringVar(&cfg.ForwardURL, "forward-url", "", "Downstream Prometheus remote-write URL (empty disables forwarding)")
	fs.StringVar(&cfg.ForwardProtocol, "forward-protocol", DefaultForwardProtocol, "Downstream remote-write wire protocol: auto or prw1")
	fs.StringVar(&cfg.ForwardCAFile, "forward-ca-file", "", "Optional PEM CA certificate bundle for downstream TLS verification")
	fs.BoolVar(&cfg.ForwardAllowInsecureHTTP, "forward-allow-insecure-http", false, "Allow non-loopback plaintext http:// downstream forwarding")
	fs.StringVar(&cfg.ForwardBearerTokenFile, "forward-bearer-token-file", "", "Path to file containing downstream Bearer token")
	fs.StringVar(&cfg.ForwardBasicAuthUser, "forward-basic-auth-user", "", "Downstream HTTP Basic Auth username")
	fs.StringVar(&cfg.ForwardBasicAuthPasswordFile, "forward-basic-auth-password-file", "", "Path to file containing downstream HTTP Basic Auth password")
	fs.BoolVar(&cfg.ScrapeEnabled, "scrape-enabled", false, "Enable SSRF-hardened active /metrics URL scraping (requires -scrape-allow-hosts)")
	fs.StringVar(scrapeAllowHostsRaw, "scrape-allow-hosts", "", "Comma-separated target allowlist (host[:port], *.suffix[:port], ip[:port], CIDR) when -scrape-enabled is set")
	fs.BoolVar(&cfg.ScrapeAllowPrivate, "scrape-allow-private", false, "Allow RFC 1918/ULA private IPs (and explicit literal loopback rules) for active scraping")
	return fs
}

// WriteUsage writes CLI flag usage documentation to w.
func WriteUsage(w io.Writer) {
	cfg := Defaults()
	var allowedRaw, scrapeAllowRaw string
	fs := newFlagSet(&cfg, &allowedRaw, &scrapeAllowRaw)
	fs.SetOutput(w)
	fs.Usage()
}

// Parse resolves configuration with precedence CLI flags > CARDISCOPE_*
// environment variables > built-in defaults, then validates the result.
// When -version is supplied, runtime startup checks are skipped.
func Parse(args []string, getenv func(string) string) (Config, error) {
	cfg := Defaults()
	var allowedHostsRaw, scrapeAllowHostsRaw string
	fs := newFlagSet(&cfg, &allowedHostsRaw, &scrapeAllowHostsRaw)

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}
	if cfg.ShowVersion {
		return cfg, nil
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		setFlags[f.Name] = true
	})
	if setFlags["history-max-disk-bytes"] {
		cfg.HistoryMaxDiskSet = true
	}
	if setFlags["forward-protocol"] {
		cfg.ForwardProtocolSet = true
	}

	if getenv != nil {
		if err := applyEnv(&cfg, &allowedHostsRaw, &scrapeAllowHostsRaw, setFlags, getenv); err != nil {
			return Config{}, err
		}
	}

	cfg.AllowedHosts = parseAllowedHosts(allowedHostsRaw)
	cfg.ScrapeAllowHosts = parseAllowedHosts(scrapeAllowHostsRaw)
	cfg.LogLevel = strings.ToLower(strings.TrimSpace(cfg.LogLevel))

	if err := cfg.validateAndResolve(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func applyEnv(cfg *Config, allowedHostsRaw, scrapeAllowHostsRaw *string, setFlags map[string]bool, getenv func(string) string) error {
	if !setFlags["listen"] {
		if v := getenv("CARDISCOPE_LISTEN"); v != "" {
			cfg.Listen = v
		}
	}
	if !setFlags["allow-unauthenticated"] {
		if err := envBool(getenv, "CARDISCOPE_ALLOW_UNAUTHENTICATED", &cfg.AllowUnauthenticated); err != nil {
			return err
		}
	}
	if !setFlags["allowed-hosts"] {
		if v := getenv("CARDISCOPE_ALLOWED_HOSTS"); v != "" {
			*allowedHostsRaw = v
		}
	}
	if !setFlags["shutdown-drain-delay"] {
		if err := envDuration(getenv, "CARDISCOPE_SHUTDOWN_DRAIN_DELAY", &cfg.ShutdownDrainDelay); err != nil {
			return err
		}
	}
	if !setFlags["log-level"] {
		if v := getenv("CARDISCOPE_LOG_LEVEL"); v != "" {
			cfg.LogLevel = v
		}
	}
	if !setFlags["max-series-per-session"] {
		if err := envInt(getenv, "CARDISCOPE_MAX_SERIES_PER_SESSION", &cfg.MaxSeriesPerSession); err != nil {
			return err
		}
	}
	if !setFlags["max-series-global"] {
		if err := envInt(getenv, "CARDISCOPE_MAX_SERIES_GLOBAL", &cfg.MaxSeriesGlobal); err != nil {
			return err
		}
	}
	if !setFlags["active-window"] {
		if err := envDuration(getenv, "CARDISCOPE_ACTIVE_WINDOW", &cfg.ActiveWindow); err != nil {
			return err
		}
	}
	if !setFlags["max-sessions"] {
		if err := envInt(getenv, "CARDISCOPE_MAX_SESSIONS", &cfg.MaxSessions); err != nil {
			return err
		}
	}
	if !setFlags["default-session-ttl"] {
		if err := envDuration(getenv, "CARDISCOPE_DEFAULT_SESSION_TTL", &cfg.DefaultSessionTTL); err != nil {
			return err
		}
	}
	if !setFlags["admin-token-file"] {
		if v := getenv("CARDISCOPE_ADMIN_TOKEN_FILE"); v != "" {
			cfg.AdminTokenFile = v
		}
	}
	if v := getenv("CARDISCOPE_ADMIN_TOKEN"); v != "" {
		cfg.AdminToken = v
	}
	if !setFlags["cookie-secure"] {
		if err := envBool(getenv, "CARDISCOPE_COOKIE_SECURE", &cfg.CookieSecure); err != nil {
			return err
		}
	}
	if !setFlags["tls-cert"] {
		if v := getenv("CARDISCOPE_TLS_CERT"); v != "" {
			cfg.TLSCertFile = v
		}
	}
	if !setFlags["tls-key"] {
		if v := getenv("CARDISCOPE_TLS_KEY"); v != "" {
			cfg.TLSKeyFile = v
		}
	}
	if !setFlags["data-dir"] {
		if v := getenv("CARDISCOPE_DATA_DIR"); v != "" {
			cfg.DataDir = v
		}
	}
	if !setFlags["history-retention"] {
		if err := envDuration(getenv, "CARDISCOPE_HISTORY_RETENTION", &cfg.HistoryRetention); err != nil {
			return err
		}
	}
	if !setFlags["history-max-disk-bytes"] {
		set, err := envInt64(getenv, "CARDISCOPE_HISTORY_MAX_DISK_BYTES", &cfg.HistoryMaxDiskBytes)
		if err != nil {
			return err
		}
		if set {
			cfg.HistoryMaxDiskSet = true
		}
	}
	if !setFlags["forward-url"] {
		if v := getenv("CARDISCOPE_FORWARD_URL"); v != "" {
			cfg.ForwardURL = v
		}
	}
	if !setFlags["forward-protocol"] {
		if v := getenv("CARDISCOPE_FORWARD_PROTOCOL"); v != "" {
			cfg.ForwardProtocol = v
			cfg.ForwardProtocolSet = true
		}
	}
	if !setFlags["forward-ca-file"] {
		if v := getenv("CARDISCOPE_FORWARD_CA_FILE"); v != "" {
			cfg.ForwardCAFile = v
		}
	}
	if !setFlags["forward-allow-insecure-http"] {
		if err := envBool(getenv, "CARDISCOPE_FORWARD_ALLOW_INSECURE_HTTP", &cfg.ForwardAllowInsecureHTTP); err != nil {
			return err
		}
	}
	if !setFlags["forward-bearer-token-file"] {
		if v := getenv("CARDISCOPE_FORWARD_BEARER_TOKEN_FILE"); v != "" {
			cfg.ForwardBearerTokenFile = v
		}
	}
	if v := getenv("CARDISCOPE_FORWARD_BEARER_TOKEN"); v != "" {
		cfg.ForwardBearerToken = v
	}
	if !setFlags["forward-basic-auth-user"] {
		if v := getenv("CARDISCOPE_FORWARD_BASIC_AUTH_USER"); v != "" {
			cfg.ForwardBasicAuthUser = v
		}
	}
	if !setFlags["forward-basic-auth-password-file"] {
		if v := getenv("CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD_FILE"); v != "" {
			cfg.ForwardBasicAuthPasswordFile = v
		}
	}
	if v := getenv("CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD"); v != "" {
		cfg.ForwardBasicAuthPassword = v
	}
	if !setFlags["scrape-enabled"] {
		if err := envBool(getenv, "CARDISCOPE_SCRAPE_ENABLED", &cfg.ScrapeEnabled); err != nil {
			return err
		}
	}
	if !setFlags["scrape-allow-hosts"] {
		if v := getenv("CARDISCOPE_SCRAPE_ALLOW_HOSTS"); v != "" {
			*scrapeAllowHostsRaw = v
		}
	}
	if !setFlags["scrape-allow-private"] {
		if err := envBool(getenv, "CARDISCOPE_SCRAPE_ALLOW_PRIVATE", &cfg.ScrapeAllowPrivate); err != nil {
			return err
		}
	}
	return nil
}

func envBool(getenv func(string) string, key string, dst *bool) error {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return fmt.Errorf("invalid %s: must be a boolean", key)
	}
	*dst = v
	return nil
}

func envInt(getenv func(string) string, key string, dst *int) error {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fmt.Errorf("invalid %s: must be an integer", key)
	}
	*dst = v
	return nil
}

func envInt64(getenv func(string) string, key string, dst *int64) (bool, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return false, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return false, fmt.Errorf("invalid %s: must be a 64-bit integer", key)
	}
	*dst = v
	return true, nil
}

func envDuration(getenv func(string) string, key string, dst *time.Duration) error {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid %s: must be a Go duration", key)
	}
	*dst = v
	return nil
}

func parseAllowedHosts(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		h := strings.TrimSpace(p)
		if h != "" {
			out = append(out, h)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Validate checks every field range and enforces fail-closed startup and
// admin-token rules.
func (c Config) Validate() error {
	return c.validateAndResolve()
}

func (c *Config) validateAndResolve() error {
	host, portStr, err := net.SplitHostPort(c.Listen)
	if err != nil {
		return fmt.Errorf("invalid -listen address %q: must be host:port", c.Listen)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("invalid -listen port %q: must be 0-65535", portStr)
	}

	resolved, err := c.ResolveAdminToken()
	if err != nil {
		return err
	}
	c.ResolvedAdminToken = resolved

	if !IsLoopbackHost(host) && !c.AllowUnauthenticated && !c.AuthEnabled() {
		return fmt.Errorf("refusing to bind non-loopback address %q without authentication: bind to 127.0.0.1, ::1, or localhost, configure -admin-token-file / -e CARDISCOPE_ADMIN_TOKEN=..., or pass -allow-unauthenticated (CARDISCOPE_ALLOW_UNAUTHENTICATED=true)", c.Listen)
	}

	if (c.TLSCertFile != "") != (c.TLSKeyFile != "") {
		return errors.New("configuration conflict: -tls-cert (CARDISCOPE_TLS_CERT) and -tls-key (CARDISCOPE_TLS_KEY) must both be set together")
	}

	if c.ShutdownDrainDelay < MinShutdownDrainDelay || c.ShutdownDrainDelay > MaxShutdownDrainDelay {
		return fmt.Errorf("invalid -shutdown-drain-delay %v: must be between %v and %v", c.ShutdownDrainDelay, MinShutdownDrainDelay, MaxShutdownDrainDelay)
	}

	switch strings.ToLower(strings.TrimSpace(c.LogLevel)) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("invalid -log-level %q: must be one of debug, info, warn, error", c.LogLevel)
	}

	if c.MaxSeriesPerSession < MinSeriesPerSession || c.MaxSeriesPerSession > MaxSeriesPerSession {
		return fmt.Errorf("invalid -max-series-per-session %d: must be between %d and %d", c.MaxSeriesPerSession, MinSeriesPerSession, MaxSeriesPerSession)
	}
	if c.MaxSeriesGlobal < c.MaxSeriesPerSession || c.MaxSeriesGlobal > MaxSeriesGlobalCap {
		return fmt.Errorf("invalid -max-series-global %d: must be between %d and %d", c.MaxSeriesGlobal, c.MaxSeriesPerSession, MaxSeriesGlobalCap)
	}
	if c.ActiveWindow < MinActiveWindow || c.ActiveWindow > MaxActiveWindow {
		return fmt.Errorf("invalid -active-window %v: must be between %v and %v", c.ActiveWindow, MinActiveWindow, MaxActiveWindow)
	}
	if c.MaxSessions < MinSessions || c.MaxSessions > MaxSessionsCap {
		return fmt.Errorf("invalid -max-sessions %d: must be between %d and %d", c.MaxSessions, MinSessions, MaxSessionsCap)
	}
	if c.DefaultSessionTTL < MinSessionTTL || c.DefaultSessionTTL > MaxSessionTTL {
		return fmt.Errorf("invalid -default-session-ttl %v: must be between %v and %v", c.DefaultSessionTTL, MinSessionTTL, MaxSessionTTL)
	}
	if c.HistoryRetention != 0 && (c.HistoryRetention < MinHistoryRetention || c.HistoryRetention > MaxHistoryRetention) {
		return fmt.Errorf("invalid -history-retention %v: must be 0 or between %v and %v", c.HistoryRetention, MinHistoryRetention, MaxHistoryRetention)
	}
	if c.HistoryMaxDiskBytes < MinHistoryMaxDiskBytes || c.HistoryMaxDiskBytes > MaxHistoryMaxDiskBytes {
		return fmt.Errorf("invalid -history-max-disk-bytes %d: must be between %d and %d", c.HistoryMaxDiskBytes, MinHistoryMaxDiskBytes, MaxHistoryMaxDiskBytes)
	}
	if c.ScrapeEnabled {
		if len(c.ScrapeAllowHosts) == 0 {
			return errors.New("invalid -scrape-allow-hosts: at least one allowlist entry is required when -scrape-enabled is true")
		}
		if len(c.ScrapeAllowHosts) > ScrapeMaxAllowHosts {
			return fmt.Errorf("invalid -scrape-allow-hosts: at most %d entries permitted", ScrapeMaxAllowHosts)
		}
		if !IsLoopbackHost(host) && !c.AuthEnabled() {
			return errors.New("configuration conflict: -scrape-enabled cannot be combined with -allow-unauthenticated on a non-loopback -listen address; configure -admin-token-file or CARDISCOPE_ADMIN_TOKEN")
		}
		if !c.AuthEnabled() {
			for _, raw := range c.AllowedHosts {
				entry := strings.TrimSpace(raw)
				if entry == "" {
					continue
				}
				if entry == "*" || !isLoopbackAllowedHostEntry(entry) {
					return errors.New("configuration conflict: -scrape-enabled without authentication cannot be combined with wildcard or non-loopback -allowed-hosts entries")
				}
			}
		}
	}
	return c.validateAndResolveForward()
}

func readSecretFile(path, flagName string, maxBytes int64) (string, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("invalid %s: %w", flagName, err)
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("invalid %s: must be a regular file", flagName)
	}
	// #nosec G304 -- path is explicitly configured by the operator via startup flag.
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("invalid %s: %w", flagName, err)
	}
	defer func() { _ = f.Close() }()

	if openInfo, statErr := f.Stat(); statErr != nil {
		return "", fmt.Errorf("invalid %s: %w", flagName, statErr)
	} else if !openInfo.Mode().IsRegular() {
		return "", fmt.Errorf("invalid %s: must be a regular file", flagName)
	}

	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return "", fmt.Errorf("invalid %s: %w", flagName, err)
	}
	if int64(len(raw)) > maxBytes {
		return "", fmt.Errorf("invalid %s: file exceeds %d bytes", flagName, maxBytes)
	}
	return strings.TrimRight(string(raw), "\r\n"), nil
}

func readCAFile(path string) ([]byte, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("invalid -forward-ca-file: %w", err)
	}
	if !fi.Mode().IsRegular() {
		return nil, errors.New("invalid -forward-ca-file: must be a regular file")
	}
	// #nosec G304 -- path is explicitly configured by the operator via -forward-ca-file.
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("invalid -forward-ca-file: %w", err)
	}
	defer func() { _ = f.Close() }()

	if openInfo, statErr := f.Stat(); statErr != nil {
		return nil, fmt.Errorf("invalid -forward-ca-file: %w", statErr)
	} else if !openInfo.Mode().IsRegular() {
		return nil, errors.New("invalid -forward-ca-file: must be a regular file")
	}

	raw, err := io.ReadAll(io.LimitReader(f, MaxForwardCAFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("invalid -forward-ca-file: %w", err)
	}
	if len(raw) > MaxForwardCAFileBytes {
		return nil, fmt.Errorf("invalid -forward-ca-file: file exceeds %d bytes", MaxForwardCAFileBytes)
	}
	if len(raw) == 0 || !x509.NewCertPool().AppendCertsFromPEM(raw) {
		return nil, errors.New("invalid -forward-ca-file: no valid PEM certificates found")
	}
	return raw, nil
}

func (c *Config) validateAndResolveForward() error {
	c.ForwardURL = strings.TrimSpace(c.ForwardURL)
	proto := strings.ToLower(strings.TrimSpace(c.ForwardProtocol))
	if proto == "" && !c.ForwardProtocolSet {
		proto = DefaultForwardProtocol
	}
	c.ForwardProtocol = proto

	if c.ForwardURL == "" {
		if c.ForwardProtocolSet ||
			(c.ForwardProtocol != "" && c.ForwardProtocol != DefaultForwardProtocol) ||
			c.ForwardCAFile != "" ||
			len(c.ResolvedForwardCAPEM) > 0 ||
			c.ForwardAllowInsecureHTTP ||
			c.ForwardBearerTokenFile != "" ||
			c.ForwardBearerToken != "" ||
			c.ResolvedForwardBearerToken != "" ||
			c.ForwardBasicAuthUser != "" ||
			c.ForwardBasicAuthPasswordFile != "" ||
			c.ForwardBasicAuthPassword != "" ||
			c.ResolvedForwardBasicAuthPass != "" {
			return errors.New("forwarding options require -forward-url (CARDISCOPE_FORWARD_URL)")
		}
		return nil
	}

	if strings.Contains(c.ForwardURL, "#") {
		return errors.New("invalid -forward-url: URL fragments are not allowed")
	}
	u, err := url.Parse(c.ForwardURL)
	if err != nil {
		return errors.New("invalid -forward-url: must be a valid http:// or https:// URL")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return errors.New("invalid -forward-url: scheme must be http or https")
	}
	if u.Host == "" || u.Hostname() == "" {
		return errors.New("invalid -forward-url: host is required")
	}
	if u.User != nil {
		return errors.New("invalid -forward-url: URL userinfo is not allowed; use -forward-basic-auth-user and password file or env")
	}
	if scheme == "http" && !IsLoopbackHost(u.Hostname()) && !c.ForwardAllowInsecureHTTP {
		return errors.New("invalid -forward-url: refusing non-loopback http:// target without -forward-allow-insecure-http")
	}

	switch c.ForwardProtocol {
	case "auto", "prw1":
	default:
		return fmt.Errorf("invalid -forward-protocol %q: must be auto or prw1", c.ForwardProtocol)
	}

	if c.ForwardCAFile != "" {
		pemBytes, caErr := readCAFile(c.ForwardCAFile)
		if caErr != nil {
			return caErr
		}
		c.ResolvedForwardCAPEM = pemBytes
	} else if len(c.ResolvedForwardCAPEM) > 0 {
		if len(c.ResolvedForwardCAPEM) > MaxForwardCAFileBytes {
			return fmt.Errorf("invalid -forward-ca-file: bundle exceeds %d bytes", MaxForwardCAFileBytes)
		}
		if !x509.NewCertPool().AppendCertsFromPEM(c.ResolvedForwardCAPEM) {
			return errors.New("invalid -forward-ca-file: no valid PEM certificates found")
		}
	}

	hasBearer := c.ForwardBearerTokenFile != "" || c.ForwardBearerToken != "" || c.ResolvedForwardBearerToken != ""
	hasBasic := c.ForwardBasicAuthUser != "" || c.ForwardBasicAuthPasswordFile != "" || c.ForwardBasicAuthPassword != "" || c.ResolvedForwardBasicAuthPass != ""
	if hasBearer && hasBasic {
		return errors.New("configuration conflict: cannot combine downstream Bearer token and HTTP Basic Auth")
	}

	if hasBearer {
		if c.ForwardBearerTokenFile != "" && c.ForwardBearerToken != "" {
			return errors.New("configuration conflict: cannot set both -forward-bearer-token-file and CARDISCOPE_FORWARD_BEARER_TOKEN")
		}
		var tok string
		switch {
		case c.ForwardBearerTokenFile != "":
			var readErr error
			tok, readErr = readSecretFile(c.ForwardBearerTokenFile, "-forward-bearer-token-file", maxAdminTokenFileBytes)
			if readErr != nil {
				return readErr
			}
		case c.ForwardBearerToken != "":
			tok = strings.TrimRight(c.ForwardBearerToken, "\r\n")
		default:
			tok = strings.TrimRight(c.ResolvedForwardBearerToken, "\r\n")
		}
		if tok == "" {
			return errors.New("invalid downstream Bearer token: must not be empty")
		}
		if strings.ContainsAny(tok, "\r\n") {
			return errors.New("invalid downstream Bearer token: must not contain CR or LF characters")
		}
		c.ResolvedForwardBearerToken = tok
	}

	if hasBasic {
		if c.ForwardBasicAuthUser == "" {
			return errors.New("invalid -forward-basic-auth-user: username is required when Basic Auth password is set")
		}
		if strings.ContainsAny(c.ForwardBasicAuthUser, ":\r\n") {
			return errors.New("invalid -forward-basic-auth-user: must not contain ':', CR, or LF characters")
		}
		if c.ForwardBasicAuthPasswordFile != "" && c.ForwardBasicAuthPassword != "" {
			return errors.New("configuration conflict: cannot set both -forward-basic-auth-password-file and CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD")
		}
		var pass string
		switch {
		case c.ForwardBasicAuthPasswordFile != "":
			var readErr error
			pass, readErr = readSecretFile(c.ForwardBasicAuthPasswordFile, "-forward-basic-auth-password-file", maxAdminTokenFileBytes)
			if readErr != nil {
				return readErr
			}
		case c.ForwardBasicAuthPassword != "":
			pass = strings.TrimRight(c.ForwardBasicAuthPassword, "\r\n")
		case c.ResolvedForwardBasicAuthPass != "":
			pass = strings.TrimRight(c.ResolvedForwardBasicAuthPass, "\r\n")
		default:
			return errors.New("invalid downstream Basic Auth: password file or CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD is required")
		}
		if pass == "" {
			return errors.New("invalid downstream Basic Auth password: must not be empty")
		}
		if strings.ContainsAny(pass, "\r\n") {
			return errors.New("invalid downstream Basic Auth password: must not contain CR or LF characters")
		}
		c.ResolvedForwardBasicAuthPass = pass
	}

	return nil
}

func isLoopbackAllowedHostEntry(entry string) bool {
	if h, _, err := net.SplitHostPort(entry); err == nil {
		return IsLoopbackHost(h)
	}
	return IsLoopbackHost(entry)
}

// ResolveAdminToken validates mutual-exclusion constraints and returns the
// configured admin token trimmed of trailing \r\n characters. It returns an
// empty string and nil error when authentication is disabled. Error messages
// never echo token contents.
func (c Config) ResolveAdminToken() (string, error) {
	if c.AdminTokenFile != "" && c.AdminToken != "" {
		return "", errors.New("configuration conflict: cannot set both -admin-token-file (CARDISCOPE_ADMIN_TOKEN_FILE) and CARDISCOPE_ADMIN_TOKEN")
	}
	if c.AllowUnauthenticated && (c.AdminTokenFile != "" || c.AdminToken != "" || c.ResolvedAdminToken != "") {
		return "", errors.New("configuration conflict: cannot combine -allow-unauthenticated with -admin-token-file or CARDISCOPE_ADMIN_TOKEN")
	}

	if c.AdminTokenFile != "" {
		trimmed, err := readSecretFile(c.AdminTokenFile, "-admin-token-file", maxAdminTokenFileBytes)
		if err != nil {
			return "", err
		}
		if len(trimmed) < MinAdminTokenBytes {
			return "", fmt.Errorf("invalid -admin-token-file: admin token must be at least %d bytes", MinAdminTokenBytes)
		}
		return trimmed, nil
	}

	if c.AdminToken != "" {
		trimmed := strings.TrimRight(c.AdminToken, "\r\n")
		if len(trimmed) < MinAdminTokenBytes {
			return "", fmt.Errorf("invalid CARDISCOPE_ADMIN_TOKEN: admin token must be at least %d bytes", MinAdminTokenBytes)
		}
		return trimmed, nil
	}

	if c.ResolvedAdminToken != "" {
		trimmed := strings.TrimRight(c.ResolvedAdminToken, "\r\n")
		if len(trimmed) < MinAdminTokenBytes {
			return "", fmt.Errorf("invalid admin token: must be at least %d bytes", MinAdminTokenBytes)
		}
		return trimmed, nil
	}

	return "", nil
}

// EffectiveAdminToken returns the resolved admin token trimmed of trailing
// \r\n characters, falling back to AdminToken when Config was constructed
// directly without Parse.
func (c Config) EffectiveAdminToken() string {
	if c.ResolvedAdminToken != "" {
		return c.ResolvedAdminToken
	}
	if c.AdminToken != "" {
		return strings.TrimRight(c.AdminToken, "\r\n")
	}
	if c.AdminTokenFile != "" {
		tok, err := c.ResolveAdminToken()
		if err == nil {
			return tok
		}
	}
	return ""
}

// SlogLevel maps the validated LogLevel string to its slog.Level equivalent.
func (c Config) SlogLevel() slog.Level {
	switch strings.ToLower(strings.TrimSpace(c.LogLevel)) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// AuthEnabled reports whether token authentication is active.
func (c Config) AuthEnabled() bool {
	return c.ResolvedAdminToken != "" || c.AdminToken != "" || c.AdminTokenFile != ""
}

// TLSEnabled reports whether native TLS termination is configured.
func (c Config) TLSEnabled() bool {
	return c.TLSCertFile != "" && c.TLSKeyFile != ""
}

// EffectiveCookieSecure reports whether login cookies must carry the Secure
// attribute, either via explicit -cookie-secure or automatically when native
// TLS is enabled.
func (c Config) EffectiveCookieSecure() bool {
	return c.CookieSecure || c.TLSEnabled()
}

// ForwardEnabled reports whether a downstream remote-write target is configured.
func (c Config) ForwardEnabled() bool {
	return strings.TrimSpace(c.ForwardURL) != ""
}

// SanitisedForwardURL returns scheme://host/path for ForwardURL with any query
// string, fragment, or userinfo stripped, safe for operator startup logs.
func (c Config) SanitisedForwardURL() string {
	raw := strings.TrimSpace(c.ForwardURL)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	clean := url.URL{
		Scheme: strings.ToLower(u.Scheme),
		Host:   u.Host,
		Path:   u.Path,
	}
	return clean.String()
}

// ZeroForwardSecrets clears all downstream forwarding credential fields and
// resolved CA PEM bytes from c so downstream subsystems cannot retain copies.
func (c *Config) ZeroForwardSecrets() {
	if c == nil {
		return
	}
	c.ForwardBearerToken = ""
	c.ResolvedForwardBearerToken = ""
	c.ForwardBasicAuthUser = ""
	c.ForwardBasicAuthPassword = ""
	c.ResolvedForwardBasicAuthPass = ""
	clear(c.ResolvedForwardCAPEM)
	c.ResolvedForwardCAPEM = nil
}

// IsLoopbackHost reports whether host is strictly one of the local loopback
// identifiers: 127.0.0.1, ::1, or localhost (case-insensitive). Empty hosts
// and wildcard addresses return false.
func IsLoopbackHost(host string) bool {
	h := strings.TrimSpace(host)
	if len(h) >= 2 && h[0] == '[' && h[len(h)-1] == ']' {
		h = h[1 : len(h)-1]
	}
	return h == "127.0.0.1" || h == "::1" || strings.EqualFold(h, "localhost")
}
