// SPDX-License-Identifier: Apache-2.0

package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func envMap(m map[string]string) func(string) string {
	return func(k string) string {
		return m[k]
	}
}

func TestParseDefaults(t *testing.T) {
	cfg, err := Parse(nil, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(defaults) error = %v", err)
	}
	if cfg.ShowVersion {
		t.Error("ShowVersion = true, want false")
	}
	if cfg.Listen != "127.0.0.1:8080" {
		t.Errorf("Listen = %q, want 127.0.0.1:8080", cfg.Listen)
	}
	if cfg.AllowUnauthenticated {
		t.Error("AllowUnauthenticated = true, want false")
	}
	if len(cfg.AllowedHosts) != 0 {
		t.Errorf("AllowedHosts = %v, want empty", cfg.AllowedHosts)
	}
	if cfg.ShutdownDrainDelay != 0 {
		t.Errorf("ShutdownDrainDelay = %v, want 0s", cfg.ShutdownDrainDelay)
	}
	if cfg.LogLevel != "info" || cfg.SlogLevel() != slog.LevelInfo {
		t.Errorf("LogLevel = %q (%v), want info", cfg.LogLevel, cfg.SlogLevel())
	}
	if cfg.MaxSeriesPerSession != 100_000 {
		t.Errorf("MaxSeriesPerSession = %d, want 100000", cfg.MaxSeriesPerSession)
	}
	if cfg.MaxSeriesGlobal != 250_000 {
		t.Errorf("MaxSeriesGlobal = %d, want 250000", cfg.MaxSeriesGlobal)
	}
	if cfg.ActiveWindow != 20*time.Minute {
		t.Errorf("ActiveWindow = %v, want 20m", cfg.ActiveWindow)
	}
	if cfg.LockRedaction {
		t.Error("LockRedaction = true, want false")
	}
	if cfg.MaxSessions != 32 {
		t.Errorf("MaxSessions = %d, want 32", cfg.MaxSessions)
	}
	if cfg.DefaultSessionTTL != 4*time.Hour {
		t.Errorf("DefaultSessionTTL = %v, want 4h", cfg.DefaultSessionTTL)
	}
	if cfg.AdminTokenFile != "" || cfg.AdminToken != "" {
		t.Errorf("AdminTokenFile=%q AdminToken=%q, want both empty", cfg.AdminTokenFile, cfg.AdminToken)
	}
	if cfg.CookieSecure {
		t.Error("CookieSecure = true, want false")
	}
	if cfg.AuthEnabled() {
		t.Error("AuthEnabled() = true, want false in M1")
	}
}

func TestParsePrecedenceFlagOverEnvOverDefault(t *testing.T) {
	env := envMap(map[string]string{
		"CARDISCOPE_LISTEN":                 "0.0.0.0:9090",
		"CARDISCOPE_ALLOW_UNAUTHENTICATED":  "true",
		"CARDISCOPE_ALLOWED_HOSTS":          "env.example.com, extra.example.com",
		"CARDISCOPE_SHUTDOWN_DRAIN_DELAY":   "5s",
		"CARDISCOPE_LOG_LEVEL":              "warn",
		"CARDISCOPE_MAX_SERIES_PER_SESSION": "5000",
		"CARDISCOPE_MAX_SERIES_GLOBAL":      "10000",
		"CARDISCOPE_ACTIVE_WINDOW":          "10m",
		"CARDISCOPE_LOCK_REDACTION":         "true",
		"CARDISCOPE_MAX_SESSIONS":           "8",
		"CARDISCOPE_DEFAULT_SESSION_TTL":    "2h",
		"CARDISCOPE_COOKIE_SECURE":          "true",
	})

	// Env wins over defaults when flags are omitted.
	fromEnv, err := Parse(nil, env)
	if err != nil {
		t.Fatalf("Parse(env) error = %v", err)
	}
	if fromEnv.Listen != "0.0.0.0:9090" || !fromEnv.AllowUnauthenticated {
		t.Errorf("env listen/allow = %q/%v, want 0.0.0.0:9090/true", fromEnv.Listen, fromEnv.AllowUnauthenticated)
	}
	if len(fromEnv.AllowedHosts) != 2 || fromEnv.AllowedHosts[0] != "env.example.com" || fromEnv.AllowedHosts[1] != "extra.example.com" {
		t.Errorf("env AllowedHosts = %v, want [env.example.com extra.example.com]", fromEnv.AllowedHosts)
	}
	if fromEnv.ShutdownDrainDelay != 5*time.Second || fromEnv.LogLevel != "warn" || fromEnv.SlogLevel() != slog.LevelWarn {
		t.Errorf("env drain/log = %v/%q", fromEnv.ShutdownDrainDelay, fromEnv.LogLevel)
	}
	if fromEnv.MaxSeriesPerSession != 5000 || fromEnv.MaxSeriesGlobal != 10000 {
		t.Errorf("env series caps = %d/%d", fromEnv.MaxSeriesPerSession, fromEnv.MaxSeriesGlobal)
	}
	if fromEnv.ActiveWindow != 10*time.Minute || !fromEnv.LockRedaction || fromEnv.MaxSessions != 8 || fromEnv.DefaultSessionTTL != 2*time.Hour || !fromEnv.CookieSecure {
		t.Errorf("unexpected env fields: %+v", fromEnv)
	}

	// Explicit CLI flags override env even when resetting back to built-in defaults.
	args := []string{
		"-listen", "127.0.0.1:8080",
		"-allow-unauthenticated=false",
		"-allowed-hosts", "",
		"-shutdown-drain-delay", "0s",
		"-log-level", "DEBUG",
		"-max-series-per-session", "200",
		"-max-series-global", "400",
		"-active-window", "30m",
		"-lock-redaction=false",
		"-max-sessions", "4",
		"-default-session-ttl", "1h",
		"-cookie-secure=false",
	}
	fromFlags, err := Parse(args, env)
	if err != nil {
		t.Fatalf("Parse(flags over env) error = %v", err)
	}
	if fromFlags.Listen != "127.0.0.1:8080" || fromFlags.AllowUnauthenticated {
		t.Errorf("flags did not override listen/allow: %q/%v", fromFlags.Listen, fromFlags.AllowUnauthenticated)
	}
	if len(fromFlags.AllowedHosts) != 0 {
		t.Errorf("flags did not clear AllowedHosts: %v", fromFlags.AllowedHosts)
	}
	if fromFlags.ShutdownDrainDelay != 0 || fromFlags.LogLevel != "debug" || fromFlags.SlogLevel() != slog.LevelDebug {
		t.Errorf("flags did not override drain/log: %v/%q", fromFlags.ShutdownDrainDelay, fromFlags.LogLevel)
	}
	if fromFlags.MaxSeriesPerSession != 200 || fromFlags.MaxSeriesGlobal != 400 || fromFlags.ActiveWindow != 30*time.Minute {
		t.Errorf("flags did not override series/window: %+v", fromFlags)
	}
	if fromFlags.LockRedaction || fromFlags.MaxSessions != 4 || fromFlags.DefaultSessionTTL != time.Hour || fromFlags.CookieSecure {
		t.Errorf("flags did not override remaining fields: %+v", fromFlags)
	}
}

func TestIsLoopbackHost(t *testing.T) {
	tests := []struct {
		host string
		want bool
	}{
		{"127.0.0.1", true},
		{"::1", true},
		{"[::1]", true},
		{"localhost", true},
		{"LOCALHOST", true},
		{"", false},
		{"0.0.0.0", false},
		{"::", false},
		{"[::]", false},
		{"127.0.0.2", false},
		{"192.0.2.1", false},
		{"198.51.100.10", false},
		{"example.com", false},
		{"localhost.example.com", false},
		{"localhost.", false},
	}
	for _, tc := range tests {
		if got := IsLoopbackHost(tc.host); got != tc.want {
			t.Errorf("IsLoopbackHost(%q) = %v, want %v", tc.host, got, tc.want)
		}
	}
}

func TestFailClosedStartup(t *testing.T) {
	t.Run("non-loopback rejected without opt-in", func(t *testing.T) {
		for _, addr := range []string{":8080", "0.0.0.0:8080", "[::]:8080", "198.51.100.10:8080", "metrics.example.com:8080"} {
			if _, err := Parse([]string{"-listen", addr}, envMap(nil)); err == nil {
				t.Errorf("Parse(-listen %s) succeeded, want fail-closed error", addr)
			}
		}
	})

	t.Run("loopback accepted without opt-in", func(t *testing.T) {
		for _, addr := range []string{"127.0.0.1:8080", "127.0.0.1:0", "[::1]:8080", "localhost:8080"} {
			if _, err := Parse([]string{"-listen", addr}, envMap(nil)); err != nil {
				t.Errorf("Parse(-listen %s) error = %v, want nil", addr, err)
			}
		}
	})

	t.Run("non-loopback accepted with allow-unauthenticated", func(t *testing.T) {
		if _, err := Parse([]string{"-listen", "0.0.0.0:8080", "-allow-unauthenticated"}, envMap(nil)); err != nil {
			t.Errorf("Parse(non-loopback + -allow-unauthenticated) error = %v", err)
		}
	})

	t.Run("admin token settings fail closed in M1 without echoing token", func(t *testing.T) {
		const fakeToken = "synthetic-admin-token-0123456789abcdef"

		cases := []struct {
			name string
			args []string
			env  map[string]string
		}{
			{"cli admin-token-file", []string{"-admin-token-file", "/tmp/nonexistent-token"}, nil},
			{"env admin-token-file", nil, map[string]string{"CARDISCOPE_ADMIN_TOKEN_FILE": "/tmp/nonexistent-token"}},
			{"env admin-token", nil, map[string]string{"CARDISCOPE_ADMIN_TOKEN": fakeToken}},
			{"env admin-token with allow-unauthenticated", []string{"-allow-unauthenticated"}, map[string]string{"CARDISCOPE_ADMIN_TOKEN": fakeToken}},
		}
		for _, tc := range cases {
			_, err := Parse(tc.args, envMap(tc.env))
			if err == nil {
				t.Errorf("%s: Parse succeeded, want fail-closed error in M1", tc.name)
				continue
			}
			if strings.Contains(err.Error(), fakeToken) {
				t.Errorf("%s: error echoed token value: %v", tc.name, err)
			}
		}
	})

	t.Run("version bypasses runtime startup checks", func(t *testing.T) {
		cfg, err := Parse([]string{"-version"}, envMap(map[string]string{
			"CARDISCOPE_LISTEN":      "0.0.0.0:8080",
			"CARDISCOPE_ADMIN_TOKEN": "synthetic-admin-token-0123456789abcdef",
		}))
		if err != nil {
			t.Fatalf("Parse(-version) error = %v", err)
		}
		if !cfg.ShowVersion {
			t.Error("ShowVersion = false, want true")
		}
	})
}

func TestParseValidationErrors(t *testing.T) {
	tests := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"invalid listen no port", []string{"-listen", "127.0.0.1"}, nil},
		{"invalid listen bad port", []string{"-listen", "127.0.0.1:70000"}, nil},
		{"invalid listen alpha port", []string{"-listen", "127.0.0.1:http"}, nil},
		{"negative drain delay", []string{"-shutdown-drain-delay", "-1s"}, nil},
		{"excessive drain delay", []string{"-shutdown-drain-delay", "61s"}, nil},
		{"invalid log level", []string{"-log-level", "trace"}, nil},
		{"max-series-per-session too low", []string{"-max-series-per-session", "99"}, nil},
		{"max-series-per-session too high", []string{"-max-series-per-session", "500001"}, nil},
		{"max-series-global below per-session", []string{"-max-series-per-session", "5000", "-max-series-global", "4999"}, nil},
		{"max-series-global too high", []string{"-max-series-global", "1000001"}, nil},
		{"active-window too short", []string{"-active-window", "59s"}, nil},
		{"active-window too long", []string{"-active-window", "2h1s"}, nil},
		{"max-sessions too low", []string{"-max-sessions", "0"}, nil},
		{"max-sessions too high", []string{"-max-sessions", "129"}, nil},
		{"default-session-ttl too short", []string{"-default-session-ttl", "14m"}, nil},
		{"default-session-ttl too long", []string{"-default-session-ttl", "25h"}, nil},
		{"bad env bool", nil, map[string]string{"CARDISCOPE_LOCK_REDACTION": "maybe"}},
		{"bad env int", nil, map[string]string{"CARDISCOPE_MAX_SESSIONS": "twelve"}},
		{"bad env duration", nil, map[string]string{"CARDISCOPE_ACTIVE_WINDOW": "soon"}},
		{"positional argument", []string{"extra-arg"}, nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(tc.args, envMap(tc.env)); err == nil {
				t.Errorf("Parse(%v, %v) succeeded, want error", tc.args, tc.env)
			}
		})
	}
}
