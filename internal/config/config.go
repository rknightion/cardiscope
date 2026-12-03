// SPDX-License-Identifier: Apache-2.0

// Package config parses, validates, and holds runtime configuration and fixed
// internal safety bounds for cardiscope.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"
)

// Fixed internal safety caps compiled into v1 rather than exposed as CLI flags.
const (
	// Ingest byte and wire caps.
	MaxRequestBytes          = 8 << 20  // 8 MiB compressed HTTP request body cap
	MaxDecodedBytes          = 32 << 20 // 32 MiB Snappy-decompressed payload cap
	MaxInflightWrites        = 64       // global concurrent remote-write request cap
	CompressedPoolGlobal     = 16 << 20 // 16 MiB Pool A global byte budget
	CompressedPoolPerSession = 8 << 20  // 8 MiB Pool A per-session byte budget
	DecodedPoolGlobal        = 48 << 20 // 48 MiB Pool B global byte budget
	DecodedPoolPerSession    = 32 << 20 // 32 MiB Pool B per-session byte budget
	MaxTimeSeriesPerRequest  = 20_000
	MaxLabelPairsPerRequest  = 320_000
	MaxLabelsPerSeries       = 128
	MaxSymbols               = 200_000
	MaxSymbolBytes           = 4 << 10 // 4 KiB
	MaxSamplesPerRequest     = 100_000
	MaxHistogramsPerRequest  = 20_000
	MaxExemplarsPerRequest   = 20_000
	MaxMetadataPerRequest    = 20_000
	MaxLabelNameBytes        = 1 << 10 // 1 KiB
	MaxLabelValueBytes       = 4 << 10 // 4 KiB
	MaxHelpBytes             = 1024
	MaxUnitBytes             = 128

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
	MaxAuthCookies         = 1024
	ReservedAdminCookies   = 64
	AdminCookieTTL         = 8 * time.Hour
	SessionRateLimit       = 100
	SessionRateBurst       = 200
	LoginRateLimit         = 20
	LoginRateBurst         = 40
	WriteAuthFailRateLimit = 20
	WriteAuthFailRateBurst = 40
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
)

// Config holds the parsed and validated runtime configuration for cardiscope.
type Config struct {
	ShowVersion          bool
	Listen               string
	AllowUnauthenticated bool
	AllowedHosts         []string
	ShutdownDrainDelay   time.Duration
	LogLevel             string
	MaxSeriesPerSession  int
	MaxSeriesGlobal      int
	ActiveWindow         time.Duration
	LockRedaction        bool
	MaxSessions          int
	DefaultSessionTTL    time.Duration
	AdminTokenFile       string
	AdminToken           string
	CookieSecure         bool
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
	}
}

func newFlagSet(cfg *Config, allowedHostsRaw *string) *flag.FlagSet {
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
	fs.BoolVar(&cfg.LockRedaction, "lock-redaction", false, "Disable raw-mode toggle process-wide")
	fs.IntVar(&cfg.MaxSessions, "max-sessions", DefaultMaxSessions, "Maximum concurrent sessions (1-128)")
	fs.DurationVar(&cfg.DefaultSessionTTL, "default-session-ttl", DefaultSessionTTL, "Default TTL for created sessions (15m-24h)")
	fs.StringVar(&cfg.AdminTokenFile, "admin-token-file", "", "Path to file containing the admin token (not yet enabled in M1)")
	fs.BoolVar(&cfg.CookieSecure, "cookie-secure", false, "Set Secure attribute on login cookies")
	return fs
}

// WriteUsage writes CLI flag usage documentation to w.
func WriteUsage(w io.Writer) {
	cfg := Defaults()
	var allowedRaw string
	fs := newFlagSet(&cfg, &allowedRaw)
	fs.SetOutput(w)
	fs.Usage()
}

// Parse resolves configuration with precedence CLI flags > CARDISCOPE_*
// environment variables > built-in defaults, then validates the result.
// When -version is supplied, runtime startup checks are skipped.
func Parse(args []string, getenv func(string) string) (Config, error) {
	cfg := Defaults()
	var allowedHostsRaw string
	fs := newFlagSet(&cfg, &allowedHostsRaw)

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

	if getenv != nil {
		if err := applyEnv(&cfg, &allowedHostsRaw, setFlags, getenv); err != nil {
			return Config{}, err
		}
	}

	cfg.AllowedHosts = parseAllowedHosts(allowedHostsRaw)
	cfg.LogLevel = strings.ToLower(strings.TrimSpace(cfg.LogLevel))

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func applyEnv(cfg *Config, allowedHostsRaw *string, setFlags map[string]bool, getenv func(string) string) error {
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
	if !setFlags["lock-redaction"] {
		if err := envBool(getenv, "CARDISCOPE_LOCK_REDACTION", &cfg.LockRedaction); err != nil {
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

// Validate checks every field range and enforces M1 fail-closed startup rules.
func (c Config) Validate() error {
	host, portStr, err := net.SplitHostPort(c.Listen)
	if err != nil {
		return fmt.Errorf("invalid -listen address %q: must be host:port", c.Listen)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("invalid -listen port %q: must be 0-65535", portStr)
	}

	// Fail closed in M1-M6 whenever an admin token setting is supplied:
	// authentication is not yet active, so accepting a configured token would
	// mislead operators into thinking the listener is protected.
	if c.AdminTokenFile != "" || c.AdminToken != "" {
		return errors.New("admin authentication (-admin-token-file / CARDISCOPE_ADMIN_TOKEN) is not yet enabled; refusing to start unauthenticated with an admin token configured")
	}

	if !IsLoopbackHost(host) && !c.AllowUnauthenticated {
		return fmt.Errorf("refusing to bind non-loopback address %q without authentication: bind to 127.0.0.1, ::1, or localhost, or pass -allow-unauthenticated (CARDISCOPE_ALLOW_UNAUTHENTICATED=true)", c.Listen)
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
	return nil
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
// It always returns false until M7 enables authentication.
func (c Config) AuthEnabled() bool {
	return false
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
