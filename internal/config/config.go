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
	CompressedPoolGlobal          = 16 << 20 // 16 MiB Pool A byte budget
	DecodedPoolGlobal             = 48 << 20 // 48 MiB Pool B byte budget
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

	// Catalogue memory caps.
	MaxMetricsGlobal        = 25_000
	MaxLabelNamesGlobal     = 25_000
	MaxFamilyMetadataGlobal = 25_000
	MaxStringBytesGlobal    = 128 << 20 // 128 MiB
	// LabelPairsPerSeries sizes the catalogue label-pair cap at
	// LabelPairsPerSeries * -max-series.
	LabelPairsPerSeries = 16

	// Per-metric overflow sampling (#19). These bound memory and churn, not
	// admission, so they are fixed: OverflowSketchSlots metrics at most hold a
	// 16 KiB overflow sketch each; Sweep ranks metrics by the overflow records of
	// their last OverflowRankSweeps sweeps, gives a slot to an untracked metric
	// only when its rank is more than OverflowReplaceRatio times the lowest
	// tracked rank, and moves at most OverflowMaxSwapsPerSweep slots per sweep.
	// OverflowTopMetrics bounds the overflowing metrics a summary lists.
	OverflowSketchSlots      = 64
	OverflowRankSweeps       = 4
	OverflowReplaceRatio     = 1.25
	OverflowMaxSwapsPerSweep = 8
	OverflowTopMetrics       = 5

	// Rule and API caps.
	MaxRules              = 200
	MaxRegexLength        = 1024
	MaxRuleFieldBytes     = 4 << 10 // 4 KiB
	MaxRuleSourceLabels   = 16
	MaxKeepMetricsEntries = 500
	MaxLoginBodyBytes     = 4 << 10  // 4 KiB
	MaxWorkspaceBodyBytes = 64 << 10 // 64 KiB
	MaxRulesBodyBytes     = 1 << 20  // 1 MiB
	DefaultIncludedDPM    = 1.0

	// Prediction at 1M series (#117). PredictMaxWorkers bounds the goroutines
	// one Predict pass evaluates catalogue shards on. PredictionChurnInterval
	// is how long a cached prediction, Adaptive Metrics projection, or label
	// list may be served after a series-set change alone (rule edits and
	// resets always recompute). MaxConcurrentDryRuns bounds concurrent
	// POST /api/v1/rules/validate passes; further requests wait for a slot.
	PredictMaxWorkers       = 4
	PredictionChurnInterval = 15 * time.Second
	MaxConcurrentDryRuns    = 2

	// Auth and rate-limit caps.
	MinAuthTokenBytes       = 32
	maxAuthTokenFileBytes   = 64 << 10 // 64 KiB cap on -auth-token-file reads
	AuthTokenReloadInterval = 30 * time.Second
	MaxAuthCookies          = 1024
	AuthCookieTTL           = 8 * time.Hour
	LoginRateLimit          = 20
	LoginRateBurst          = 40
	WriteAuthFailRateLimit  = 20
	WriteAuthFailRateBurst  = 40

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
	ForwardTimeout                      = 10 * time.Second
	MaxInflightForwards                 = 32
	MaxConcurrentForwardEncodes         = 4
	ForwardVerdictPoolGlobalBytes int64 = 48 << 20 // 48 MiB global Stage 3 verdict budget
	ForwardEncodePoolBytes        int64 = 72 << 20 // 72 MiB post-rule protobuf + Snappy budget
	ForwardWirePoolGlobalBytes    int64 = 16 << 20 // 16 MiB compressed wire body global budget
	MaxForwardDecodedBytes              = MaxDecodedBytes
	MaxForwardBodyBytes                 = MaxRequestBytes
	ForwardSnappySlackBytes             = 64 << 10 // 64 KiB slack threshold for Snappy tight copy
	MaxForwardCAFileBytes               = 1 << 20  // 1 MiB cap on -forward-ca-file
	MaxForwardResponseDrainBytes        = 4 << 10  // 4 KiB max downstream response drain
	DefaultForwardProtocol              = "auto"
	MaxForwardRetryAfter                = 60 * time.Second

	// Active /metrics URL scraper safety caps (#16).
	ScrapeDialTimeout                  = 5 * time.Second
	ScrapeDialAddrTimeout              = 2 * time.Second
	ScrapeTLSHandshakeTimeout          = 5 * time.Second
	ScrapeResponseHeaderTimeout        = 5 * time.Second
	ScrapeTotalTimeout                 = 10 * time.Second
	ScrapeMaxResponseHeaderBytes       = 64 << 10        // 64 KiB
	ScrapeMaxCompressedBytes           = MaxRequestBytes // 8 MiB
	ScrapeMaxDecompressedBytes         = MaxRequestBytes // 8 MiB
	ScrapePoolABytes             int64 = 8 << 20         // 8 MiB ScrapePoolA, disjoint from ingest Pool A
	ScrapeMinInterval                  = 5 * time.Second
	ScrapeMaxInterval                  = 1 * time.Hour
	ScrapeDefaultInterval              = 15 * time.Second
	ScrapeMaxBackoff                   = 5 * time.Minute
	ScrapeMaxTargets                   = 64
	ScrapeMaxConcurrentOnce            = 4
	ScrapeMaxConcurrentInterval        = 4
	ScrapeMaxURLBytes                  = 2048
	ScrapeMaxAllowHosts                = 256
	ScrapeMaxDNSAddrs                  = 16
	ScrapeRequestBodyBytes             = 16 << 10 // 16 KiB
)

// Validation bounds for configurable settings.
const (
	DefaultListen       = "127.0.0.1:8080"
	DefaultLogLevel     = "info"
	DefaultMaxSeries    = 1_000_000
	DefaultActiveWindow = 20 * time.Minute

	MinShutdownDrainDelay = 0 * time.Second
	MaxShutdownDrainDelay = 60 * time.Second
	MinMaxSeries          = 100
	MaxMaxSeries          = 1_000_000
	MinActiveWindow       = 1 * time.Minute

	// -max-series-per-metric-percent (#19): no metric holds more than this
	// share of -max-series; MaxMaxSeriesPerMetricPercent turns the cap off.
	DefaultMaxSeriesPerMetricPercent = 50
	MinMaxSeriesPerMetricPercent     = 1
	MaxMaxSeriesPerMetricPercent     = 100

	MaxActiveWindow = 2 * time.Hour

	DefaultHistoryRetention          = time.Hour
	MinHistoryRetention              = 5 * time.Minute
	MaxHistoryRetention              = 24 * time.Hour
	DefaultHistoryMaxDiskBytes int64 = 10 << 30  // 10 GiB
	MinHistoryMaxDiskBytes     int64 = 64 << 20  // 64 MiB
	MaxHistoryMaxDiskBytes     int64 = 100 << 30 // 100 GiB

	DefaultSnapshotMaxBytes int64 = 2 << 30  // 2 GiB
	MinSnapshotMaxBytes     int64 = 1 << 20  // 1 MiB
	MaxSnapshotMaxBytes     int64 = 16 << 30 // 16 GiB
)

// Config holds the parsed and validated runtime configuration for cardiscope.
type Config struct {
	ShowVersion          bool
	Listen               string
	AllowUnauthenticated bool
	AllowedHosts         []string
	ShutdownDrainDelay   time.Duration
	LogLevel             string
	// MaxSeriesGlobal is -max-series: the workspace's active series budget.
	MaxSeriesGlobal int
	ActiveWindow    time.Duration
	// MaxSeriesPerMetricPercent is -max-series-per-metric-percent (#19): no
	// metric holds more than this share of -max-series; 100 turns it off.
	MaxSeriesPerMetricPercent int
	// The four mutually exclusive shared-token sources.
	AuthToken                    string // -auth-token
	AuthTokenFile                string // -auth-token-file
	AuthTokenEnv                 string // CARDISCOPE_AUTH_TOKEN
	AuthTokenFileEnv             string // CARDISCOPE_AUTH_TOKEN_FILE
	ResolvedAuthToken            string
	CookieSecure                 bool
	TLSCertFile                  string
	TLSKeyFile                   string
	DataDir                      string
	HistoryRetention             time.Duration
	HistoryMaxDiskBytes          int64
	HistoryMaxDiskSet            bool
	SnapshotMaxBytes             int64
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
		Listen:          DefaultListen,
		LogLevel:        DefaultLogLevel,
		MaxSeriesGlobal: DefaultMaxSeries,
		ActiveWindow:    DefaultActiveWindow,

		MaxSeriesPerMetricPercent: DefaultMaxSeriesPerMetricPercent,

		HistoryRetention:    DefaultHistoryRetention,
		HistoryMaxDiskBytes: DefaultHistoryMaxDiskBytes,
		SnapshotMaxBytes:    DefaultSnapshotMaxBytes,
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
	fs.IntVar(&cfg.MaxSeriesGlobal, "max-series", DefaultMaxSeries, "Maximum active series in the workspace (100-1000000)")
	fs.IntVar(&cfg.MaxSeriesPerMetricPercent, "max-series-per-metric-percent", DefaultMaxSeriesPerMetricPercent, "Maximum share of -max-series any one metric may hold, in percent (1-100; 100 turns the per-metric cap off)")
	fs.DurationVar(&cfg.ActiveWindow, "active-window", DefaultActiveWindow, "Rolling active series window (1m-2h)")
	fs.StringVar(&cfg.AuthTokenFile, "auth-token-file", "", "Path to file containing the shared auth token (>= 32 bytes; polled every 30s for rotation)")
	fs.StringVar(&cfg.AuthToken, "auth-token", "", "Shared auth token (>= 32 bytes; visible in ps, prefer -auth-token-file or CARDISCOPE_AUTH_TOKEN)")
	fs.BoolVar(&cfg.CookieSecure, "cookie-secure", false, "Set Secure attribute on login cookies")
	fs.StringVar(&cfg.TLSCertFile, "tls-cert", "", "Path to PEM-encoded TLS server certificate (must be paired with -tls-key)")
	fs.StringVar(&cfg.TLSKeyFile, "tls-key", "", "Path to unencrypted PEM-encoded TLS private key (must be paired with -tls-cert)")
	fs.StringVar(&cfg.DataDir, "data-dir", "", "Scratch directory for rolling metric sample history (default: OS temp directory)")
	fs.DurationVar(&cfg.HistoryRetention, "history-retention", DefaultHistoryRetention, "Rolling metric sample history retention: 0s (disabled) or 5m-24h")
	fs.Int64Var(&cfg.HistoryMaxDiskBytes, "history-max-disk-bytes", DefaultHistoryMaxDiskBytes, "Maximum scratch disk budget in bytes for sample history (64 MiB-100 GiB)")
	fs.Int64Var(&cfg.SnapshotMaxBytes, "snapshot-max-bytes", DefaultSnapshotMaxBytes, "Maximum decompressed snapshot size in bytes for export and import (1 MiB-16 GiB)")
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
	for _, name := range []string{"auth-token", "auth-token-file"} {
		if setFlags[name] && fs.Lookup(name).Value.String() == "" {
			return Config{}, fmt.Errorf("invalid -%s: must not be empty", name)
		}
	}

	if getenv != nil {
		if err := refuseRemovedEnv(getenv); err != nil {
			return Config{}, err
		}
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
	if !setFlags["max-series"] {
		if err := envInt(getenv, "CARDISCOPE_MAX_SERIES", &cfg.MaxSeriesGlobal); err != nil {
			return err
		}
	}
	if !setFlags["max-series-per-metric-percent"] {
		if err := envInt(getenv, "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT", &cfg.MaxSeriesPerMetricPercent); err != nil {
			return err
		}
	}
	if !setFlags["active-window"] {
		if err := envDuration(getenv, "CARDISCOPE_ACTIVE_WINDOW", &cfg.ActiveWindow); err != nil {
			return err
		}
	}
	// The token sources are mutually exclusive, so the environment never
	// yields to a flag here: ResolveAuthToken refuses any two that are set.
	cfg.AuthTokenFileEnv = getenv("CARDISCOPE_AUTH_TOKEN_FILE")
	cfg.AuthTokenEnv = getenv("CARDISCOPE_AUTH_TOKEN")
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
	if !setFlags["snapshot-max-bytes"] {
		if _, err := envInt64(getenv, "CARDISCOPE_SNAPSHOT_MAX_BYTES", &cfg.SnapshotMaxBytes); err != nil {
			return err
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

// removedEnv lists the CARDISCOPE_* variables removed by #117 with the
// replacement an operator should use instead ("" when there is none).
var removedEnv = []struct{ name, replacement string }{
	{"CARDISCOPE_ADMIN_TOKEN", "CARDISCOPE_AUTH_TOKEN"},
	{"CARDISCOPE_ADMIN_TOKEN_FILE", "CARDISCOPE_AUTH_TOKEN_FILE"},
	{"CARDISCOPE_MAX_SERIES_GLOBAL", "CARDISCOPE_MAX_SERIES"},
	{"CARDISCOPE_MAX_SERIES_PER_SESSION", "CARDISCOPE_MAX_SERIES"},
	{"CARDISCOPE_MAX_SESSIONS", ""},
	{"CARDISCOPE_DEFAULT_SESSION_TTL", ""},
}

// refuseRemovedEnv fails startup when a removed session-era variable is set,
// so an operator who set CARDISCOPE_ADMIN_TOKEN on loopback is told rather
// than silently running without auth. It never echoes the variable's value.
func refuseRemovedEnv(getenv func(string) string) error {
	for _, e := range removedEnv {
		if getenv(e.name) == "" {
			continue
		}
		if e.replacement != "" {
			return fmt.Errorf("%s was removed with sessions (#117); use %s instead", e.name, e.replacement)
		}
		return fmt.Errorf("%s was removed with sessions (#117); unset it", e.name)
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

	resolved, err := c.ResolveAuthToken()
	if err != nil {
		return err
	}
	c.ResolvedAuthToken = resolved

	if !IsLoopbackHost(host) && !c.AllowUnauthenticated && !c.AuthEnabled() {
		return fmt.Errorf("refusing to bind non-loopback address %q without authentication: bind to 127.0.0.1, ::1, or localhost, configure -auth-token-file, -auth-token, or -e CARDISCOPE_AUTH_TOKEN=..., or pass -allow-unauthenticated (CARDISCOPE_ALLOW_UNAUTHENTICATED=true)", c.Listen)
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

	if c.MaxSeriesGlobal < MinMaxSeries || c.MaxSeriesGlobal > MaxMaxSeries {
		return fmt.Errorf("invalid -max-series %d: must be between %d and %d", c.MaxSeriesGlobal, MinMaxSeries, MaxMaxSeries)
	}
	if c.MaxSeriesPerMetricPercent < MinMaxSeriesPerMetricPercent || c.MaxSeriesPerMetricPercent > MaxMaxSeriesPerMetricPercent {
		return fmt.Errorf("invalid -max-series-per-metric-percent %d: must be between %d and %d (%d turns the per-metric cap off)", c.MaxSeriesPerMetricPercent, MinMaxSeriesPerMetricPercent, MaxMaxSeriesPerMetricPercent, MaxMaxSeriesPerMetricPercent)
	}
	if c.ActiveWindow < MinActiveWindow || c.ActiveWindow > MaxActiveWindow {
		return fmt.Errorf("invalid -active-window %v: must be between %v and %v", c.ActiveWindow, MinActiveWindow, MaxActiveWindow)
	}
	if c.HistoryRetention != 0 && (c.HistoryRetention < MinHistoryRetention || c.HistoryRetention > MaxHistoryRetention) {
		return fmt.Errorf("invalid -history-retention %v: must be 0 or between %v and %v", c.HistoryRetention, MinHistoryRetention, MaxHistoryRetention)
	}
	if c.HistoryMaxDiskBytes < MinHistoryMaxDiskBytes || c.HistoryMaxDiskBytes > MaxHistoryMaxDiskBytes {
		return fmt.Errorf("invalid -history-max-disk-bytes %d: must be between %d and %d", c.HistoryMaxDiskBytes, MinHistoryMaxDiskBytes, MaxHistoryMaxDiskBytes)
	}
	if c.SnapshotMaxBytes < MinSnapshotMaxBytes || c.SnapshotMaxBytes > MaxSnapshotMaxBytes {
		return fmt.Errorf("invalid -snapshot-max-bytes %d: must be between %d and %d", c.SnapshotMaxBytes, MinSnapshotMaxBytes, MaxSnapshotMaxBytes)
	}
	if c.ScrapeEnabled {
		if len(c.ScrapeAllowHosts) == 0 {
			return errors.New("invalid -scrape-allow-hosts: at least one allowlist entry is required when -scrape-enabled is true")
		}
		if len(c.ScrapeAllowHosts) > ScrapeMaxAllowHosts {
			return fmt.Errorf("invalid -scrape-allow-hosts: at most %d entries permitted", ScrapeMaxAllowHosts)
		}
		if !IsLoopbackHost(host) && !c.AuthEnabled() {
			return errors.New("configuration conflict: -scrape-enabled cannot be combined with -allow-unauthenticated on a non-loopback -listen address; configure -auth-token-file or CARDISCOPE_AUTH_TOKEN")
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

// Auth token file read and validation error categories. Returned error strings
// never include token bytes or file contents.
var (
	ErrAuthTokenFileUnreadable = errors.New("file cannot be read")
	ErrAuthTokenFileNonRegular = errors.New("must be a regular file")
	ErrAuthTokenFileTooLarge   = fmt.Errorf("file exceeds %d bytes", maxAuthTokenFileBytes)
	ErrAuthTokenEmpty          = errors.New("auth token must not be empty")
	ErrAuthTokenTooShort       = fmt.Errorf("auth token must be at least %d bytes", MinAuthTokenBytes)
	ErrAuthTokenInvalidChars   = errors.New("auth token must not contain CR or LF characters")

	errSecretFileUnreadable = errors.New("file cannot be read")
	errSecretFileNonRegular = errors.New("must be a regular file")
	errSecretFileTooLarge   = errors.New("file exceeds size limit")
)

func readBoundedRegularFile(path string, maxBytes int64) (string, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errSecretFileUnreadable, err)
	}
	if !fi.Mode().IsRegular() {
		return "", errSecretFileNonRegular
	}
	// #nosec G304 -- path is explicitly configured by the operator via startup flag or environment variable.
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errSecretFileUnreadable, err)
	}
	defer func() { _ = f.Close() }()

	if openInfo, statErr := f.Stat(); statErr != nil {
		return "", fmt.Errorf("%w: %w", errSecretFileUnreadable, statErr)
	} else if !openInfo.Mode().IsRegular() {
		return "", errSecretFileNonRegular
	}

	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return "", fmt.Errorf("%w: %w", errSecretFileUnreadable, err)
	}
	if int64(len(raw)) > maxBytes {
		return "", errSecretFileTooLarge
	}
	return strings.TrimRight(string(raw), "\r\n"), nil
}

func readSecretFile(path, flagName string, maxBytes int64) (string, error) {
	tok, err := readBoundedRegularFile(path, maxBytes)
	if err != nil {
		switch {
		case errors.Is(err, errSecretFileNonRegular):
			return "", fmt.Errorf("invalid %s: must be a regular file", flagName)
		case errors.Is(err, errSecretFileTooLarge):
			return "", fmt.Errorf("invalid %s: file exceeds %d bytes", flagName, maxBytes)
		default:
			return "", fmt.Errorf("invalid %s: %w", flagName, err)
		}
	}
	return tok, nil
}

func readAuthTokenFile(path, label string) (string, error) {
	tok, err := readBoundedRegularFile(path, maxAuthTokenFileBytes)
	if err != nil {
		switch {
		case errors.Is(err, errSecretFileNonRegular):
			return "", fmt.Errorf("invalid %s: %w", label, ErrAuthTokenFileNonRegular)
		case errors.Is(err, errSecretFileTooLarge):
			return "", fmt.Errorf("invalid %s: %w", label, ErrAuthTokenFileTooLarge)
		default:
			return "", fmt.Errorf("invalid %s: %w: %w", label, ErrAuthTokenFileUnreadable, err)
		}
	}
	if err := validateAuthToken(tok, label); err != nil {
		return "", err
	}
	return tok, nil
}

func validateAuthToken(tok, label string) error {
	if strings.ContainsAny(tok, "\r\n") {
		return fmt.Errorf("invalid %s: %w", label, ErrAuthTokenInvalidChars)
	}
	if len(tok) == 0 {
		return fmt.Errorf("invalid %s: %w", label, ErrAuthTokenEmpty)
	}
	if len(tok) < MinAuthTokenBytes {
		return fmt.Errorf("invalid %s: %w", label, ErrAuthTokenTooShort)
	}
	return nil
}

// ReadAuthTokenFile reads and validates the shared auth token from path using
// the same regular-file, 64 KiB cap, trailing \r\n trimming, and minimum-length
// rules enforced at startup. Returned errors never include file contents or the
// token value.
func ReadAuthTokenFile(path string) (string, error) {
	return readAuthTokenFile(path, "-auth-token-file")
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
			tok, readErr = readSecretFile(c.ForwardBearerTokenFile, "-forward-bearer-token-file", maxAuthTokenFileBytes)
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
			pass, readErr = readSecretFile(c.ForwardBasicAuthPasswordFile, "-forward-basic-auth-password-file", maxAuthTokenFileBytes)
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

// tokenSource is one configured shared-token source.
type tokenSource struct {
	label  string // the flag or environment variable name
	value  string // the token, or the path for a file source
	isFile bool
}

func (c Config) tokenSources() []tokenSource {
	all := []tokenSource{
		{label: "-auth-token", value: c.AuthToken},
		{label: "-auth-token-file", value: c.AuthTokenFile, isFile: true},
		{label: "CARDISCOPE_AUTH_TOKEN_FILE", value: c.AuthTokenFileEnv, isFile: true},
		{label: "CARDISCOPE_AUTH_TOKEN", value: c.AuthTokenEnv},
	}
	set := all[:0]
	for _, s := range all {
		if s.value != "" {
			set = append(set, s)
		}
	}
	return set
}

// ResolveAuthToken returns the shared token from the one configured source.
// It returns "" and nil when no source is set. Setting more than one source,
// or a source together with -allow-unauthenticated, is a configuration
// conflict that names the sources found; there is no precedence order. A
// file token is trimmed of trailing \r\n; a flag or environment token is
// used as given. Error messages never echo token contents.
func (c Config) ResolveAuthToken() (string, error) {
	sources := c.tokenSources()
	if len(sources) > 1 {
		labels := make([]string, len(sources))
		for i, s := range sources {
			labels[i] = s.label
		}
		return "", fmt.Errorf("configuration conflict: set only one auth token source, found %s", strings.Join(labels, ", "))
	}
	if len(sources) == 0 {
		if c.ResolvedAuthToken != "" {
			if c.AllowUnauthenticated {
				return "", errors.New("configuration conflict: cannot combine -allow-unauthenticated with an auth token")
			}
			if len(c.ResolvedAuthToken) < MinAuthTokenBytes {
				return "", fmt.Errorf("invalid auth token: must be at least %d bytes", MinAuthTokenBytes)
			}
			return c.ResolvedAuthToken, nil
		}
		return "", nil
	}
	src := sources[0]
	if c.AllowUnauthenticated {
		return "", fmt.Errorf("configuration conflict: cannot combine -allow-unauthenticated (CARDISCOPE_ALLOW_UNAUTHENTICATED) with %s", src.label)
	}
	if src.isFile {
		return readAuthTokenFile(src.value, src.label)
	}
	if err := validateAuthToken(src.value, src.label); err != nil {
		return "", err
	}
	return src.value, nil
}

// AuthTokenFilePath returns the configured token file path when authentication
// was configured from -auth-token-file or CARDISCOPE_AUTH_TOKEN_FILE, or ""
// when auth is disabled or configured from a static token value.
func (c Config) AuthTokenFilePath() string {
	sources := c.tokenSources()
	if len(sources) == 1 && sources[0].isFile {
		return sources[0].value
	}
	return ""
}

// EffectiveAuthToken returns the resolved shared token, resolving the
// configured source when Config was constructed directly without Parse. It
// returns "" when no valid token is configured.
func (c Config) EffectiveAuthToken() string {
	if c.ResolvedAuthToken != "" {
		return c.ResolvedAuthToken
	}
	tok, err := c.ResolveAuthToken()
	if err != nil {
		return ""
	}
	return tok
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

// AuthEnabled reports whether shared-token authentication is active.
func (c Config) AuthEnabled() bool {
	return c.ResolvedAuthToken != "" || len(c.tokenSources()) > 0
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
