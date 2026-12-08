// SPDX-License-Identifier: Apache-2.0

package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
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
	if cfg.MaxSeriesGlobal != 1_000_000 {
		t.Errorf("MaxSeriesGlobal = %d, want 1000000", cfg.MaxSeriesGlobal)
	}
	if cfg.ActiveWindow != 20*time.Minute {
		t.Errorf("ActiveWindow = %v, want 20m", cfg.ActiveWindow)
	}
	if cfg.AuthTokenFile != "" || cfg.AuthToken != "" || cfg.AuthTokenEnv != "" || cfg.AuthTokenFileEnv != "" {
		t.Errorf("auth token sources = %q/%q/%q/%q, want all empty", cfg.AuthTokenFile, cfg.AuthToken, cfg.AuthTokenEnv, cfg.AuthTokenFileEnv)
	}
	if cfg.CookieSecure {
		t.Error("CookieSecure = true, want false")
	}
	if cfg.DataDir != "" {
		t.Errorf("DataDir = %q, want empty", cfg.DataDir)
	}
	if cfg.HistoryRetention != DefaultHistoryRetention {
		t.Errorf("HistoryRetention = %v, want %v", cfg.HistoryRetention, DefaultHistoryRetention)
	}
	if cfg.HistoryMaxDiskBytes != 10<<30 {
		t.Errorf("HistoryMaxDiskBytes = %d, want %d", cfg.HistoryMaxDiskBytes, int64(10<<30))
	}
	if cfg.HistoryMaxDiskSet {
		t.Error("HistoryMaxDiskSet = true, want false")
	}
	if cfg.SnapshotMaxBytes != 2<<30 {
		t.Errorf("SnapshotMaxBytes = %d, want %d", cfg.SnapshotMaxBytes, int64(2<<30))
	}
	if cfg.AuthEnabled() {
		t.Error("AuthEnabled() = true, want false when no auth token is configured")
	}
}

func TestParsePrecedenceFlagOverEnvOverDefault(t *testing.T) {
	env := envMap(map[string]string{
		"CARDISCOPE_LISTEN":                "0.0.0.0:9090",
		"CARDISCOPE_ALLOW_UNAUTHENTICATED": "true",
		"CARDISCOPE_ALLOWED_HOSTS":         "env.example.com, extra.example.com",
		"CARDISCOPE_SHUTDOWN_DRAIN_DELAY":  "5s",
		"CARDISCOPE_LOG_LEVEL":             "warn",
		"CARDISCOPE_MAX_SERIES":            "10000",
		"CARDISCOPE_ACTIVE_WINDOW":         "10m",
		"CARDISCOPE_COOKIE_SECURE":         "true",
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
	if fromEnv.MaxSeriesGlobal != 10000 {
		t.Errorf("env series cap = %d", fromEnv.MaxSeriesGlobal)
	}
	if fromEnv.ActiveWindow != 10*time.Minute || !fromEnv.CookieSecure {
		t.Errorf("unexpected env fields: %+v", fromEnv)
	}

	// Explicit CLI flags override env even when resetting back to built-in defaults.
	args := []string{
		"-listen", "127.0.0.1:8080",
		"-allow-unauthenticated=false",
		"-allowed-hosts", "",
		"-shutdown-drain-delay", "0s",
		"-log-level", "DEBUG",
		"-max-series", "400",
		"-active-window", "30m",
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
	if fromFlags.MaxSeriesGlobal != 400 || fromFlags.ActiveWindow != 30*time.Minute {
		t.Errorf("flags did not override series/window: %+v", fromFlags)
	}
	if fromFlags.CookieSecure {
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
	t.Run("non-loopback rejected without opt-in and error names both CARDISCOPE_AUTH_TOKEN and -allow-unauthenticated", func(t *testing.T) {
		for _, addr := range []string{":8080", "0.0.0.0:8080", "[::]:8080", "198.51.100.10:8080", "metrics.example.com:8080"} {
			_, err := Parse([]string{"-listen", addr}, envMap(nil))
			if err == nil {
				t.Errorf("Parse(-listen %s) succeeded, want fail-closed error", addr)
				continue
			}
			if !strings.Contains(err.Error(), "CARDISCOPE_AUTH_TOKEN") || !strings.Contains(err.Error(), "-allow-unauthenticated") {
				t.Errorf("Parse(-listen %s) error = %q, want both CARDISCOPE_AUTH_TOKEN and -allow-unauthenticated", addr, err.Error())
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
		cfg, err := Parse([]string{"-listen", "0.0.0.0:8080", "-allow-unauthenticated"}, envMap(nil))
		if err != nil {
			t.Errorf("Parse(non-loopback + -allow-unauthenticated) error = %v", err)
		}
		if cfg.AuthEnabled() {
			t.Error("AuthEnabled() = true, want false")
		}
	})

	t.Run("auth token loading, trimming, length check, and mutual-exclusion conflicts", func(t *testing.T) {
		validToken := strings.Repeat("a", 32)
		shortToken := strings.Repeat("b", 31)

		tokenFile := filepath.Join(t.TempDir(), "auth-token")
		if err := os.WriteFile(tokenFile, []byte(validToken+"\r\n\n"), 0o600); err != nil {
			t.Fatalf("write valid token file: %v", err)
		}
		shortFile := filepath.Join(t.TempDir(), "short-token")
		if err := os.WriteFile(shortFile, []byte(shortToken+"\r\n"), 0o600); err != nil {
			t.Fatalf("write short token file: %v", err)
		}
		missingFile := filepath.Join(t.TempDir(), "missing-token")

		// Valid CARDISCOPE_AUTH_TOKEN enables auth and permits non-loopback listen.
		cfgEnv, err := Parse([]string{"-listen", "0.0.0.0:8080"}, envMap(map[string]string{
			"CARDISCOPE_AUTH_TOKEN": validToken,
		}))
		if err != nil {
			t.Fatalf("Parse(CARDISCOPE_AUTH_TOKEN) error = %v", err)
		}
		if !cfgEnv.AuthEnabled() {
			t.Error("AuthEnabled() = false, want true for CARDISCOPE_AUTH_TOKEN")
		}
		if got := cfgEnv.EffectiveAuthToken(); got != validToken {
			t.Errorf("EffectiveAuthToken() = %q, want %q", got, validToken)
		}

		// Valid -auth-token-file enables auth, trims trailing \r\n, and permits non-loopback listen.
		cfgFile, err := Parse([]string{"-listen", "0.0.0.0:8080", "-auth-token-file", tokenFile}, envMap(nil))
		if err != nil {
			t.Fatalf("Parse(-auth-token-file) error = %v", err)
		}
		if !cfgFile.AuthEnabled() {
			t.Error("AuthEnabled() = false, want true for -auth-token-file")
		}
		if got := cfgFile.EffectiveAuthToken(); got != validToken {
			t.Errorf("EffectiveAuthToken() = %q, want trimmed %q", got, validToken)
		}

		// Env CARDISCOPE_AUTH_TOKEN_FILE works when CLI flag is omitted.
		cfgEnvFile, err := Parse([]string{"-listen", "0.0.0.0:8080"}, envMap(map[string]string{
			"CARDISCOPE_AUTH_TOKEN_FILE": tokenFile,
		}))
		if err != nil {
			t.Fatalf("Parse(CARDISCOPE_AUTH_TOKEN_FILE) error = %v", err)
		}
		if got := cfgEnvFile.EffectiveAuthToken(); got != validToken {
			t.Errorf("EffectiveAuthToken() = %q, want %q", got, validToken)
		}

		// A file token is trimmed of trailing \r\n; a flag or environment token
		// is used as given and must not carry CR or LF. Every refusal keeps the
		// token out of the error.
		rejectCases := []struct {
			name   string
			args   []string
			env    map[string]string
			noEcho string
		}{
			{"short env token", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN": shortToken}, shortToken},
			{"env token with trailing CRLF", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN": validToken + "\r\n"}, validToken},
			{"only newlines env token", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN": "\r\n"}, ""},
			{"flag token with LF", []string{"-auth-token", validToken + "\n"}, nil, validToken},
			{"empty flag token", []string{"-auth-token", ""}, nil, ""},
			{"empty token file flag", []string{"-auth-token-file", ""}, nil, ""},
			{"short file token", []string{"-auth-token-file", shortFile}, nil, shortToken},
			{"missing file", []string{"-auth-token-file", missingFile}, nil, ""},
			{"both file and env token", []string{"-auth-token-file", tokenFile}, map[string]string{"CARDISCOPE_AUTH_TOKEN": validToken}, validToken},
			{"both env file and env token", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN_FILE": tokenFile, "CARDISCOPE_AUTH_TOKEN": validToken}, validToken},
			{"allow-unauthenticated with env token", []string{"-allow-unauthenticated"}, map[string]string{"CARDISCOPE_AUTH_TOKEN": validToken}, validToken},
			{"allow-unauthenticated with token file", []string{"-allow-unauthenticated", "-auth-token-file", tokenFile}, nil, validToken},
		}
		for _, tc := range rejectCases {
			_, err := Parse(tc.args, envMap(tc.env))
			if err == nil {
				t.Errorf("%s: Parse succeeded, want error", tc.name)
				continue
			}
			if tc.noEcho != "" && strings.Contains(err.Error(), tc.noEcho) {
				t.Errorf("%s: error echoed token value: %v", tc.name, err)
			}
		}
	})

	t.Run("version bypasses runtime startup checks", func(t *testing.T) {
		cfg, err := Parse([]string{"-version"}, envMap(map[string]string{
			"CARDISCOPE_LISTEN":     "0.0.0.0:8080",
			"CARDISCOPE_AUTH_TOKEN": "synthetic-auth-token-0123456789abcdef",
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
		{"max-series too low", []string{"-max-series", "99"}, nil},
		{"max-series too high", []string{"-max-series", "1000001"}, nil},
		{"active-window too short", []string{"-active-window", "59s"}, nil},
		{"active-window too long", []string{"-active-window", "2h1s"}, nil},
		{"bad env bool", nil, map[string]string{"CARDISCOPE_COOKIE_SECURE": "maybe"}},
		{"bad env int", nil, map[string]string{"CARDISCOPE_MAX_SERIES": "twelve"}},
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

func TestValidateHistoryConfig(t *testing.T) {
	t.Run("history retention boundaries", func(t *testing.T) {
		tests := []struct {
			name      string
			withDir   bool
			retention time.Duration
			wantErr   bool
		}{
			{"negative rejected", false, -1 * time.Second, true},
			{"zero allowed without data dir", false, 0, false},
			{"zero allowed with data dir", true, 0, false},
			{"below minimum rejected", false, 4*time.Minute + 59*time.Second, true},
			{"minimum accepted", false, 5 * time.Minute, false},
			{"default history retention constant accepted", false, DefaultHistoryRetention, false},
			{"maximum accepted", false, 24 * time.Hour, false},
			{"above maximum rejected", false, 24*time.Hour + time.Second, true},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				cfg := Defaults()
				if tc.withDir {
					cfg.DataDir = t.TempDir()
				}
				cfg.HistoryRetention = tc.retention
				err := cfg.Validate()
				if tc.wantErr {
					if err == nil {
						t.Fatalf("Validate() with HistoryRetention=%v succeeded, want error", tc.retention)
					}
					if !strings.Contains(err.Error(), "-history-retention") {
						t.Errorf("error = %q, want it to name -history-retention", err.Error())
					}
					return
				}
				if err != nil {
					t.Fatalf("Validate() with HistoryRetention=%v error = %v, want nil", tc.retention, err)
				}
			})
		}
	})

	t.Run("history max disk bytes boundaries", func(t *testing.T) {
		tests := []struct {
			name    string
			bytes   int64
			wantErr bool
		}{
			{"zero rejected", 0, true},
			{"negative rejected", -1, true},
			{"below minimum rejected", (64 << 20) - 1, true},
			{"minimum 64 MiB accepted", 64 << 20, false},
			{"default 10 GiB accepted", 10 << 30, false},
			{"maximum 100 GiB accepted", 100 << 30, false},
			{"above maximum rejected", (100 << 30) + 1, true},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				cfg := Defaults()
				cfg.HistoryMaxDiskBytes = tc.bytes
				err := cfg.Validate()
				if tc.wantErr {
					if err == nil {
						t.Fatalf("Validate() with HistoryMaxDiskBytes=%d succeeded, want error", tc.bytes)
					}
					if !strings.Contains(err.Error(), "-history-max-disk-bytes") {
						t.Errorf("error = %q, want it to name -history-max-disk-bytes", err.Error())
					}
					return
				}
				if err != nil {
					t.Fatalf("Validate() with HistoryMaxDiskBytes=%d error = %v, want nil", tc.bytes, err)
				}
			})
		}
	})
}

func TestParseHistoryFlagsAndEnvPrecedence(t *testing.T) {
	envDir := filepath.Join(t.TempDir(), "env-scratch")
	cliDir := filepath.Join(t.TempDir(), "cli-scratch")

	// 1. Unset defaults enable HistoryRetention == 1h and keep HistoryMaxDiskSet == false.
	defCfg, err := Parse(nil, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(nil) error = %v", err)
	}
	if defCfg.DataDir != "" || defCfg.HistoryRetention != DefaultHistoryRetention || defCfg.HistoryMaxDiskBytes != DefaultHistoryMaxDiskBytes || defCfg.HistoryMaxDiskSet {
		t.Fatalf("unexpected history defaults: %+v", defCfg)
	}

	// 2. Environment variables populate all 3 fields and set HistoryMaxDiskSet = true.
	env := envMap(map[string]string{
		"CARDISCOPE_DATA_DIR":               envDir,
		"CARDISCOPE_HISTORY_RETENTION":      "2h",
		"CARDISCOPE_HISTORY_MAX_DISK_BYTES": "268435456", // 256 MiB
	})
	fromEnv, err := Parse(nil, env)
	if err != nil {
		t.Fatalf("Parse(env) error = %v", err)
	}
	if fromEnv.DataDir != envDir {
		t.Errorf("env DataDir = %q, want %q", fromEnv.DataDir, envDir)
	}
	if fromEnv.HistoryRetention != 2*time.Hour {
		t.Errorf("env HistoryRetention = %v, want 2h", fromEnv.HistoryRetention)
	}
	if fromEnv.HistoryMaxDiskBytes != 256<<20 {
		t.Errorf("env HistoryMaxDiskBytes = %d, want %d", fromEnv.HistoryMaxDiskBytes, int64(256<<20))
	}
	if !fromEnv.HistoryMaxDiskSet {
		t.Error("env HistoryMaxDiskSet = false, want true")
	}

	// 3. Explicit CLI flags override env, including resetting -history-retention=0s and -data-dir="".
	fromCLI, err := Parse([]string{
		"-data-dir", cliDir,
		"-history-retention", "0s",
		"-history-max-disk-bytes", "536870912", // 512 MiB
	}, env)
	if err != nil {
		t.Fatalf("Parse(cli over env) error = %v", err)
	}
	if fromCLI.DataDir != cliDir {
		t.Errorf("cli DataDir = %q, want %q", fromCLI.DataDir, cliDir)
	}
	if fromCLI.HistoryRetention != 0 {
		t.Errorf("cli HistoryRetention = %v, want 0s", fromCLI.HistoryRetention)
	}
	if fromCLI.HistoryMaxDiskBytes != 512<<20 || !fromCLI.HistoryMaxDiskSet {
		t.Errorf("cli HistoryMaxDiskBytes=%d set=%v, want %d/true", fromCLI.HistoryMaxDiskBytes, fromCLI.HistoryMaxDiskSet, int64(512<<20))
	}

	// 4. Setting -history-max-disk-bytes explicitly to the default value still marks HistoryMaxDiskSet = true.
	explicitDefault, err := Parse([]string{"-history-max-disk-bytes", "10737418240"}, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(explicit default disk cap) error = %v", err)
	}
	if !explicitDefault.HistoryMaxDiskSet || explicitDefault.HistoryMaxDiskBytes != DefaultHistoryMaxDiskBytes {
		t.Errorf("explicit default disk cap: bytes=%d set=%v, want %d/true", explicitDefault.HistoryMaxDiskBytes, explicitDefault.HistoryMaxDiskSet, DefaultHistoryMaxDiskBytes)
	}

	// 5. Explicit -data-dir="" overrides CARDISCOPE_DATA_DIR.
	clearedDir, err := Parse([]string{"-data-dir", ""}, env)
	if err != nil {
		t.Fatalf("Parse(-data-dir '') error = %v", err)
	}
	if clearedDir.DataDir != "" {
		t.Errorf("cleared DataDir = %q, want empty", clearedDir.DataDir)
	}

	// 6. Blank/whitespace CARDISCOPE_HISTORY_MAX_DISK_BYTES leaves HistoryMaxDiskSet = false.
	blankEnv, err := Parse(nil, envMap(map[string]string{
		"CARDISCOPE_HISTORY_MAX_DISK_BYTES": "   ",
	}))
	if err != nil {
		t.Fatalf("Parse(blank env disk cap) error = %v", err)
	}
	if blankEnv.HistoryMaxDiskSet || blankEnv.HistoryMaxDiskBytes != DefaultHistoryMaxDiskBytes {
		t.Errorf("blank env disk cap: bytes=%d set=%v, want default/false", blankEnv.HistoryMaxDiskBytes, blankEnv.HistoryMaxDiskSet)
	}

	// 7. Invalid CLI and env values are rejected.
	invalidCases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"negative retention CLI", []string{"-history-retention", "-5m"}, nil},
		{"too short retention CLI", []string{"-history-retention", "1m"}, nil},
		{"too long retention CLI", []string{"-history-retention", "25h"}, nil},
		{"too small max disk CLI (32 MiB)", []string{"-history-max-disk-bytes", "33554432"}, nil},
		{"too large max disk CLI (200 GiB)", []string{"-history-max-disk-bytes", "214748364800"}, nil},
		{"bad retention env", nil, map[string]string{"CARDISCOPE_HISTORY_RETENTION": "forever"}},
		{"too short retention env", nil, map[string]string{"CARDISCOPE_HISTORY_RETENTION": "1m"}},
		{"too long retention env", nil, map[string]string{"CARDISCOPE_HISTORY_RETENTION": "25h"}},
		{"bad max disk env", nil, map[string]string{"CARDISCOPE_HISTORY_MAX_DISK_BYTES": "10GiB"}},
		{"too small max disk env", nil, map[string]string{"CARDISCOPE_HISTORY_MAX_DISK_BYTES": "33554432"}},
		{"too large max disk env", nil, map[string]string{"CARDISCOPE_HISTORY_MAX_DISK_BYTES": "214748364800"}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(tc.args, envMap(tc.env)); err == nil {
				t.Errorf("Parse(%v, %v) succeeded, want error", tc.args, tc.env)
			}
		})
	}
}

func TestParseTLSConfigPrecedenceAndValidation(t *testing.T) {
	t.Run("defaults have TLS disabled and EffectiveCookieSecure false", func(t *testing.T) {
		cfg, err := Parse(nil, envMap(nil))
		if err != nil {
			t.Fatalf("Parse(nil) error = %v", err)
		}
		if cfg.TLSCertFile != "" || cfg.TLSKeyFile != "" {
			t.Errorf("TLS paths = (%q, %q), want both empty", cfg.TLSCertFile, cfg.TLSKeyFile)
		}
		if cfg.TLSEnabled() {
			t.Error("TLSEnabled() = true, want false")
		}
		if cfg.EffectiveCookieSecure() {
			t.Error("EffectiveCookieSecure() = true, want false")
		}
		if MaxTLSPEMBytes != 1<<20 {
			t.Errorf("MaxTLSPEMBytes = %d, want %d", MaxTLSPEMBytes, 1<<20)
		}
		if TLSReloadInterval != 60*time.Second {
			t.Errorf("TLSReloadInterval = %v, want 60s", TLSReloadInterval)
		}
	})

	t.Run("partial TLS configuration fails closed naming both flags and env vars", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
			env  map[string]string
		}{
			{"only -tls-cert flag", []string{"-tls-cert", "/tmp/cert.pem"}, nil},
			{"only -tls-key flag", []string{"-tls-key", "/tmp/key.pem"}, nil},
			{"only CARDISCOPE_TLS_CERT env", nil, map[string]string{"CARDISCOPE_TLS_CERT": "/tmp/cert.pem"}},
			{"only CARDISCOPE_TLS_KEY env", nil, map[string]string{"CARDISCOPE_TLS_KEY": "/tmp/key.pem"}},
			{"CLI clears cert while env keeps key", []string{"-tls-cert", ""}, map[string]string{"CARDISCOPE_TLS_CERT": "/tmp/cert.pem", "CARDISCOPE_TLS_KEY": "/tmp/key.pem"}},
			{"CLI clears key while env keeps cert", []string{"-tls-key", ""}, map[string]string{"CARDISCOPE_TLS_CERT": "/tmp/cert.pem", "CARDISCOPE_TLS_KEY": "/tmp/key.pem"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := Parse(tc.args, envMap(tc.env))
				if err == nil {
					t.Fatalf("Parse(%v, %v) succeeded, want partial-pair conflict error", tc.args, tc.env)
				}
				for _, want := range []string{"-tls-cert", "CARDISCOPE_TLS_CERT", "-tls-key", "CARDISCOPE_TLS_KEY"} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error = %q, want substring %q", err.Error(), want)
					}
				}
			})
		}
	})

	t.Run("env populates TLS paths and CLI flags override env", func(t *testing.T) {
		env := envMap(map[string]string{
			"CARDISCOPE_TLS_CERT": "/env/cert.pem",
			"CARDISCOPE_TLS_KEY":  "/env/key.pem",
		})
		fromEnv, err := Parse(nil, env)
		if err != nil {
			t.Fatalf("Parse(env) error = %v", err)
		}
		if fromEnv.TLSCertFile != "/env/cert.pem" || fromEnv.TLSKeyFile != "/env/key.pem" {
			t.Errorf("env TLS paths = (%q, %q), want (/env/cert.pem, /env/key.pem)", fromEnv.TLSCertFile, fromEnv.TLSKeyFile)
		}
		if !fromEnv.TLSEnabled() || !fromEnv.EffectiveCookieSecure() {
			t.Errorf("TLSEnabled=%v EffectiveCookieSecure=%v, want true/true", fromEnv.TLSEnabled(), fromEnv.EffectiveCookieSecure())
		}

		fromFlags, err := Parse([]string{"-tls-cert", "/cli/bundle.pem", "-tls-key", "/cli/bundle.pem"}, env)
		if err != nil {
			t.Fatalf("Parse(cli over env) error = %v", err)
		}
		if fromFlags.TLSCertFile != "/cli/bundle.pem" || fromFlags.TLSKeyFile != "/cli/bundle.pem" {
			t.Errorf("cli TLS paths = (%q, %q), want combined /cli/bundle.pem", fromFlags.TLSCertFile, fromFlags.TLSKeyFile)
		}

		// Explicitly clearing both flags disables TLS even when env vars are set.
		cleared, err := Parse([]string{"-tls-cert", "", "-tls-key", ""}, env)
		if err != nil {
			t.Fatalf("Parse(clear both) error = %v", err)
		}
		if cleared.TLSEnabled() || cleared.EffectiveCookieSecure() {
			t.Errorf("cleared TLS: enabled=%v cookieSecure=%v, want false/false", cleared.TLSEnabled(), cleared.EffectiveCookieSecure())
		}
	})

	t.Run("TLS does not bypass non-loopback auth guard", func(t *testing.T) {
		_, err := Parse([]string{
			"-listen", "0.0.0.0:8443",
			"-tls-cert", "/tmp/cert.pem",
			"-tls-key", "/tmp/key.pem",
		}, envMap(nil))
		if err == nil {
			t.Fatal("Parse(0.0.0.0:8443 + TLS without auth) succeeded, want fail-closed error")
		}
		if !strings.Contains(err.Error(), "CARDISCOPE_AUTH_TOKEN") {
			t.Errorf("error = %q, want non-loopback auth guard error", err.Error())
		}

		// With admin token, non-loopback TLS succeeds.
		cfgAuth, err := Parse([]string{
			"-listen", "0.0.0.0:8443",
			"-tls-cert", "/tmp/cert.pem",
			"-tls-key", "/tmp/key.pem",
		}, envMap(map[string]string{
			"CARDISCOPE_AUTH_TOKEN": strings.Repeat("k", MinAuthTokenBytes),
		}))
		if err != nil {
			t.Fatalf("Parse(0.0.0.0:8443 + TLS + auth) error = %v", err)
		}
		if !cfgAuth.TLSEnabled() || !cfgAuth.AuthEnabled() || !cfgAuth.EffectiveCookieSecure() {
			t.Errorf("unexpected flags: tls=%v auth=%v cookieSecure=%v", cfgAuth.TLSEnabled(), cfgAuth.AuthEnabled(), cfgAuth.EffectiveCookieSecure())
		}
	})

	t.Run("TLSEnabled and EffectiveCookieSecure truth table", func(t *testing.T) {
		cases := []struct {
			cert       string
			key        string
			cookieSec  bool
			wantTLS    bool
			wantCookie bool
		}{
			{"", "", false, false, false},
			{"", "", true, false, true},
			{"/c.pem", "", false, false, false},
			{"", "/k.pem", false, false, false},
			{"/c.pem", "/k.pem", false, true, true},
			{"/c.pem", "/k.pem", true, true, true},
		}
		for _, tc := range cases {
			c := Config{TLSCertFile: tc.cert, TLSKeyFile: tc.key, CookieSecure: tc.cookieSec}
			if got := c.TLSEnabled(); got != tc.wantTLS {
				t.Errorf("Config{cert:%q,key:%q}.TLSEnabled() = %v, want %v", tc.cert, tc.key, got, tc.wantTLS)
			}
			if got := c.EffectiveCookieSecure(); got != tc.wantCookie {
				t.Errorf("Config{cert:%q,key:%q,cookie:%v}.EffectiveCookieSecure() = %v, want %v", tc.cert, tc.key, tc.cookieSec, got, tc.wantCookie)
			}
		}
	})
}

func writeTestSelfSignedCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cardiscope-test-ca.example.com"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatalf("write CA PEM: %v", err)
	}
	return path
}

func TestParseForwardFlagsEnvAndValidation(t *testing.T) {
	caPath := writeTestSelfSignedCA(t)
	tokPath := filepath.Join(t.TempDir(), "bearer.txt")
	if err := os.WriteFile(tokPath, []byte("synthetic-forward-bearer-token\r\n"), 0o600); err != nil {
		t.Fatalf("write bearer file: %v", err)
	}
	passPath := filepath.Join(t.TempDir(), "pass.txt")
	if err := os.WriteFile(passPath, []byte("synthetic-basic-pass\n"), 0o600); err != nil {
		t.Fatalf("write pass file: %v", err)
	}
	badCAPath := filepath.Join(t.TempDir(), "bad-ca.pem")
	if err := os.WriteFile(badCAPath, []byte("not-a-certificate"), 0o600); err != nil {
		t.Fatalf("write bad CA file: %v", err)
	}
	emptySecretPath := filepath.Join(t.TempDir(), "empty.txt")
	if err := os.WriteFile(emptySecretPath, []byte("\r\n"), 0o600); err != nil {
		t.Fatalf("write empty secret file: %v", err)
	}
	multilineSecretPath := filepath.Join(t.TempDir(), "multiline.txt")
	if err := os.WriteFile(multilineSecretPath, []byte("line1\nline2\n"), 0o600); err != nil {
		t.Fatalf("write multiline secret file: %v", err)
	}

	// 1. Default disables forwarding cleanly.
	def, err := Parse(nil, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(defaults) error = %v", err)
	}
	if def.ForwardEnabled() || def.ForwardProtocol != "auto" || def.ForwardProtocolSet || def.SanitisedForwardURL() != "" {
		t.Fatalf("unexpected forwarding defaults: enabled=%v proto=%q set=%v sanitised=%q",
			def.ForwardEnabled(), def.ForwardProtocol, def.ForwardProtocolSet, def.SanitisedForwardURL())
	}

	// 2. Valid HTTPS target via env + Bearer file + CA file, and SanitisedForwardURL strips query.
	cfgEnv, err := Parse(nil, envMap(map[string]string{
		"CARDISCOPE_FORWARD_URL":               "https://prom.example.com:9090/api/v1/write?secret=1",
		"CARDISCOPE_FORWARD_PROTOCOL":          "prw1",
		"CARDISCOPE_FORWARD_CA_FILE":           caPath,
		"CARDISCOPE_FORWARD_BEARER_TOKEN_FILE": tokPath,
	}))
	if err != nil {
		t.Fatalf("Parse(env forward) error = %v", err)
	}
	if !cfgEnv.ForwardEnabled() || cfgEnv.ForwardProtocol != "prw1" || !cfgEnv.ForwardProtocolSet {
		t.Fatalf("env forward fields mismatch: %+v", cfgEnv)
	}
	if cfgEnv.ResolvedForwardBearerToken != "synthetic-forward-bearer-token" {
		t.Errorf("ResolvedForwardBearerToken = %q", cfgEnv.ResolvedForwardBearerToken)
	}
	if len(cfgEnv.ResolvedForwardCAPEM) == 0 {
		t.Error("expected ResolvedForwardCAPEM to be populated")
	}
	if got := cfgEnv.SanitisedForwardURL(); got != "https://prom.example.com:9090/api/v1/write" {
		t.Errorf("SanitisedForwardURL() = %q, want query stripped", got)
	}

	// ZeroForwardSecrets clears credentials and CA bytes while leaving ForwardEnabled/Protocol intact.
	cfgEnv.ZeroForwardSecrets()
	if cfgEnv.ResolvedForwardBearerToken != "" || cfgEnv.ForwardBearerToken != "" || len(cfgEnv.ResolvedForwardCAPEM) != 0 {
		t.Errorf("ZeroForwardSecrets did not clear secrets")
	}
	if !cfgEnv.ForwardEnabled() || cfgEnv.ForwardProtocol != "prw1" {
		t.Errorf("ZeroForwardSecrets should preserve ForwardEnabled/ForwardProtocol")
	}

	// 3. CLI flag overrides env, including Basic Auth and loopback http:// allowed without flag.
	cfgCLI, err := Parse([]string{
		"-forward-url", "http://127.0.0.1:9090/api/v1/write",
		"-forward-protocol", "auto",
		"-forward-basic-auth-user", "writer",
		"-forward-basic-auth-password-file", passPath,
	}, envMap(map[string]string{
		"CARDISCOPE_FORWARD_URL":      "https://prom.example.com/api/v1/write",
		"CARDISCOPE_FORWARD_PROTOCOL": "prw1",
	}))
	if err != nil {
		t.Fatalf("Parse(CLI forward) error = %v", err)
	}
	if cfgCLI.ForwardURL != "http://127.0.0.1:9090/api/v1/write" || cfgCLI.ForwardProtocol != "auto" || !cfgCLI.ForwardProtocolSet {
		t.Errorf("CLI override mismatch: url=%q proto=%q set=%v", cfgCLI.ForwardURL, cfgCLI.ForwardProtocol, cfgCLI.ForwardProtocolSet)
	}
	if cfgCLI.ForwardBasicAuthUser != "writer" || cfgCLI.ResolvedForwardBasicAuthPass != "synthetic-basic-pass" {
		t.Errorf("Basic auth resolution mismatch")
	}

	// 4. Non-loopback http:// succeeds only with -forward-allow-insecure-http.
	if _, err := Parse([]string{
		"-forward-url", "http://198.51.100.10:9090/api/v1/write",
		"-forward-allow-insecure-http",
	}, envMap(nil)); err != nil {
		t.Fatalf("expected non-loopback http with explicit opt-in to succeed: %v", err)
	}

	// 5. Env-only secrets work cleanly without CLI flags.
	cfgEnvBearer, err := Parse([]string{"-forward-url", "https://prom.example.com/api/v1/write"}, envMap(map[string]string{
		"CARDISCOPE_FORWARD_BEARER_TOKEN": "env-only-token\n",
	}))
	if err != nil || cfgEnvBearer.ResolvedForwardBearerToken != "env-only-token" {
		t.Fatalf("env bearer token failed: cfg=%q err=%v", cfgEnvBearer.ResolvedForwardBearerToken, err)
	}
	cfgEnvBasic, err := Parse([]string{
		"-forward-url", "https://prom.example.com/api/v1/write",
		"-forward-basic-auth-user", "u",
	}, envMap(map[string]string{
		"CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD": "env-only-pass\r\n",
	}))
	if err != nil || cfgEnvBasic.ResolvedForwardBasicAuthPass != "env-only-pass" {
		t.Fatalf("env basic pass failed: cfg=%q err=%v", cfgEnvBasic.ResolvedForwardBasicAuthPass, err)
	}

	// 6. Fail-closed invalid cases (and verify secret values never appear in errors).
	invalidCases := []struct {
		name      string
		args      []string
		env       map[string]string
		secretRef string
	}{
		{"orphan forward-protocol CLI", []string{"-forward-protocol", "auto"}, nil, ""},
		{"orphan forward-protocol env", nil, map[string]string{"CARDISCOPE_FORWARD_PROTOCOL": "auto"}, ""},
		{"orphan forward-ca-file", []string{"-forward-ca-file", caPath}, nil, ""},
		{"orphan forward-allow-insecure-http", []string{"-forward-allow-insecure-http"}, nil, ""},
		{"orphan bearer file", []string{"-forward-bearer-token-file", tokPath}, nil, ""},
		{"orphan bearer env", nil, map[string]string{"CARDISCOPE_FORWARD_BEARER_TOKEN": "secret-tok-xyz"}, "secret-tok-xyz"},
		{"orphan basic user", []string{"-forward-basic-auth-user", "u"}, nil, ""},
		{"orphan basic pass env", nil, map[string]string{"CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD": "secret-pass-xyz"}, "secret-pass-xyz"},
		{"bad scheme", []string{"-forward-url", "ftp://prom.example.com/write"}, nil, ""},
		{"missing host", []string{"-forward-url", "https:///api/v1/write"}, nil, ""},
		{"userinfo in URL", []string{"-forward-url", "https://" + "demo-user" + ":" + "demo-val" + "@prom.example.com/api/v1/write"}, nil, "demo-val"},
		{"fragment in URL", []string{"-forward-url", "https://prom.example.com/api/v1/write#frag"}, nil, ""},
		{"trailing empty fragment", []string{"-forward-url", "https://prom.example.com/api/v1/write#"}, nil, ""},
		{"non-loopback http without opt-in", []string{"-forward-url", "http://198.51.100.10:9090/api/v1/write"}, nil, ""},
		{"invalid protocol", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-protocol", "prw2"}, nil, ""},
		{"invalid CA PEM", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-ca-file", badCAPath}, nil, ""},
		{"missing CA file", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-ca-file", filepath.Join(t.TempDir(), "missing.pem")}, nil, ""},
		{"bearer and basic conflict", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-bearer-token-file", tokPath, "-forward-basic-auth-user", "u", "-forward-basic-auth-password-file", passPath}, nil, ""},
		{"bearer file and env conflict", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-bearer-token-file", tokPath}, map[string]string{"CARDISCOPE_FORWARD_BEARER_TOKEN": "tok-env-secret"}, "tok-env-secret"},
		{"empty bearer file", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-bearer-token-file", emptySecretPath}, nil, ""},
		{"multiline bearer file", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-bearer-token-file", multilineSecretPath}, nil, "line1"},
		{"basic user without password", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-basic-auth-user", "u"}, nil, ""},
		{"basic password without user", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-basic-auth-password-file", passPath}, nil, ""},
		{"basic user with colon", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-basic-auth-user", "bad:user", "-forward-basic-auth-password-file", passPath}, nil, ""},
		{"basic user with newline", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-basic-auth-user", "bad\nuser", "-forward-basic-auth-password-file", passPath}, nil, ""},
		{"basic file and env conflict", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-basic-auth-user", "u", "-forward-basic-auth-password-file", passPath}, map[string]string{"CARDISCOPE_FORWARD_BASIC_AUTH_PASSWORD": "pass-env-secret"}, "pass-env-secret"},
		{"multiline basic pass", []string{"-forward-url", "https://prom.example.com/api/v1/write", "-forward-basic-auth-user", "u", "-forward-basic-auth-password-file", multilineSecretPath}, nil, "line1"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.args, envMap(tc.env))
			if err == nil {
				t.Fatalf("Parse(%v, %v) succeeded, want error", tc.args, tc.env)
			}
			if tc.secretRef != "" && strings.Contains(err.Error(), tc.secretRef) {
				t.Errorf("error leaked secret %q: %v", tc.secretRef, err)
			}
		})
	}
}

func TestScrapeConfigFlagsEnvAndValidation(t *testing.T) {
	// 1. Defaults: scraping disabled, allowlist empty, allow-private false.
	def, err := Parse(nil, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(defaults) error = %v", err)
	}
	if def.ScrapeEnabled || def.ScrapeAllowPrivate || len(def.ScrapeAllowHosts) != 0 {
		t.Fatalf("scrape defaults = enabled:%v private:%v hosts:%v, want false/false/empty",
			def.ScrapeEnabled, def.ScrapeAllowPrivate, def.ScrapeAllowHosts)
	}

	// 2. Single-flag kill switch: stale allowlist/private env vars are ignored when disabled.
	killSwitch, err := Parse([]string{"-scrape-enabled=false"}, envMap(map[string]string{
		"CARDISCOPE_SCRAPE_ENABLED":        "true",
		"CARDISCOPE_SCRAPE_ALLOW_HOSTS":    "exporter.example.com:9100",
		"CARDISCOPE_SCRAPE_ALLOW_PRIVATE":  "true",
		"CARDISCOPE_LISTEN":                "0.0.0.0:8080",
		"CARDISCOPE_ALLOW_UNAUTHENTICATED": "true",
	}))
	if err != nil {
		t.Fatalf("Parse(kill switch) error = %v", err)
	}
	if killSwitch.ScrapeEnabled {
		t.Fatal("ScrapeEnabled = true, want false when CLI disables it")
	}

	// 3. Env vars apply when flags omitted, and CLI flags win over env vars.
	env := envMap(map[string]string{
		"CARDISCOPE_SCRAPE_ENABLED":       "true",
		"CARDISCOPE_SCRAPE_ALLOW_HOSTS":   "a.example.com:9100, b.example.com",
		"CARDISCOPE_SCRAPE_ALLOW_PRIVATE": "true",
	})
	fromEnv, err := Parse(nil, env)
	if err != nil {
		t.Fatalf("Parse(scrape env) error = %v", err)
	}
	if !fromEnv.ScrapeEnabled || !fromEnv.ScrapeAllowPrivate || len(fromEnv.ScrapeAllowHosts) != 2 ||
		fromEnv.ScrapeAllowHosts[0] != "a.example.com:9100" || fromEnv.ScrapeAllowHosts[1] != "b.example.com" {
		t.Fatalf("scrape env parsed = %+v", fromEnv)
	}

	fromCLI, err := Parse([]string{
		"-scrape-allow-hosts", "cli.example.com:9200",
		"-scrape-allow-private=false",
	}, env)
	if err != nil {
		t.Fatalf("Parse(scrape CLI over env) error = %v", err)
	}
	if !fromCLI.ScrapeEnabled || fromCLI.ScrapeAllowPrivate || len(fromCLI.ScrapeAllowHosts) != 1 || fromCLI.ScrapeAllowHosts[0] != "cli.example.com:9200" {
		t.Fatalf("scrape CLI override = %+v", fromCLI)
	}

	// 4. Valid authenticated non-loopback + scraping enabled, and unauthenticated loopback with loopback -allowed-hosts.
	validToken := strings.Repeat("k", 32)
	if _, err := Parse([]string{
		"-listen", "0.0.0.0:8080",
		"-scrape-enabled",
		"-scrape-allow-hosts", "exporter.example.com:9100",
	}, envMap(map[string]string{"CARDISCOPE_AUTH_TOKEN": validToken})); err != nil {
		t.Fatalf("Parse(auth non-loopback + scrape) error = %v", err)
	}
	if _, err := Parse([]string{
		"-listen", "127.0.0.1:8080",
		"-allowed-hosts", "localhost:8080,127.0.0.1:8080,[::1]:8080,::1",
		"-scrape-enabled",
		"-scrape-allow-hosts", "exporter.example.com:9100",
	}, envMap(nil)); err != nil {
		t.Fatalf("Parse(loopback + loopback allowed-hosts + scrape) error = %v", err)
	}

	// 5. Validation failures.
	tooManyHosts := make([]string, ScrapeMaxAllowHosts+1)
	for i := range tooManyHosts {
		tooManyHosts[i] = "exporter.example.com"
	}
	invalidCases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{
			name: "enabled without allowlist",
			args: []string{"-scrape-enabled"},
		},
		{
			name: "enabled with whitespace/commas only allowlist",
			args: []string{"-scrape-enabled", "-scrape-allow-hosts", " , , "},
		},
		{
			name: "allowlist exceeds 256 cap",
			args: []string{"-scrape-enabled", "-scrape-allow-hosts", strings.Join(tooManyHosts, ",")},
		},
		{
			name: "non-loopback allow-unauthenticated conflict",
			args: []string{"-listen", "0.0.0.0:8080", "-allow-unauthenticated", "-scrape-enabled", "-scrape-allow-hosts", "exporter.example.com"},
		},
		{
			name: "unauthenticated loopback with wildcard allowed-hosts",
			args: []string{"-listen", "127.0.0.1:8080", "-allowed-hosts", "*", "-scrape-enabled", "-scrape-allow-hosts", "exporter.example.com"},
		},
		{
			name: "unauthenticated loopback with non-loopback allowed-hosts",
			args: []string{"-listen", "127.0.0.1:8080", "-allowed-hosts", "cardiscope.example.com:8080", "-scrape-enabled", "-scrape-allow-hosts", "exporter.example.com"},
		},
		{
			name: "invalid bool CARDISCOPE_SCRAPE_ENABLED",
			env:  map[string]string{"CARDISCOPE_SCRAPE_ENABLED": "definitely"},
		},
		{
			name: "invalid bool CARDISCOPE_SCRAPE_ALLOW_PRIVATE",
			env:  map[string]string{"CARDISCOPE_SCRAPE_ALLOW_PRIVATE": "definitely"},
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(tc.args, envMap(tc.env)); err == nil {
				t.Errorf("Parse(%v, %v) succeeded, want error", tc.args, tc.env)
			}
		})
	}
}

// TestMaxSeriesPerMetricPercentFlag covers -max-series-per-metric-percent and
// CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT (#19): default 50, the flag wins
// over the variable, 1 to 100 are accepted (100 turns the per-metric cap off),
// and 0 and 101 are refused naming the flag.
func TestMaxSeriesPerMetricPercentFlag(t *testing.T) {
	const (
		flagName = "-max-series-per-metric-percent"
		envName  = "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT"
	)
	accepted := []struct {
		name string
		args []string
		env  map[string]string
		want int
	}{
		{"default", nil, nil, 50},
		{"flag", []string{flagName, "60"}, nil, 60},
		{"flag lower bound", []string{flagName, "1"}, nil, 1},
		{"flag 100 turns the cap off", []string{flagName, "100"}, nil, 100},
		{"variable", nil, map[string]string{envName: "70"}, 70},
		{"flag over variable", []string{flagName, "80"}, map[string]string{envName: "70"}, 80},
		{"flag over an out-of-range variable", []string{flagName, "80"}, map[string]string{envName: "101"}, 80},
	}
	for _, tc := range accepted {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse(tc.args, envMap(tc.env))
			if err != nil {
				t.Fatalf("Parse(%v, %v) error = %v", tc.args, tc.env, err)
			}
			if cfg.MaxSeriesPerMetricPercent != tc.want {
				t.Errorf("MaxSeriesPerMetricPercent = %d, want %d", cfg.MaxSeriesPerMetricPercent, tc.want)
			}
		})
	}

	refused := []struct {
		name    string
		args    []string
		env     map[string]string
		wantErr string
	}{
		{"flag 0", []string{flagName, "0"}, nil, flagName},
		{"flag 101", []string{flagName, "101"}, nil, flagName},
		{"flag negative", []string{flagName, "-1"}, nil, flagName},
		{"variable 0", nil, map[string]string{envName: "0"}, flagName},
		{"variable 101", nil, map[string]string{envName: "101"}, flagName},
		{"variable not an integer", nil, map[string]string{envName: "half"}, envName},
	}
	for _, tc := range refused {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.args, envMap(tc.env))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Parse(%v, %v) error = %v, want an error naming %s", tc.args, tc.env, err, tc.wantErr)
			}
		})
	}
}

// TestSnapshotMaxBytesFlag covers -snapshot-max-bytes and
// CARDISCOPE_SNAPSHOT_MAX_BYTES: default 2 GiB, CLI flag over env, bounds
// [1 MiB, 16 GiB], and out-of-range refusal naming -snapshot-max-bytes.
func TestSnapshotMaxBytesFlag(t *testing.T) {
	const (
		flagName = "-snapshot-max-bytes"
		envName  = "CARDISCOPE_SNAPSHOT_MAX_BYTES"
	)
	accepted := []struct {
		name string
		args []string
		env  map[string]string
		want int64
	}{
		{"default 2 GiB", nil, nil, 2 << 30},
		{"flag lower bound 1 MiB", []string{flagName, "1048576"}, nil, 1 << 20},
		{"flag upper bound 16 GiB", []string{flagName, "17179869184"}, nil, 16 << 30},
		{"env", nil, map[string]string{envName: "4194304"}, 4 << 20},
		{"blank env uses default", nil, map[string]string{envName: "   "}, 2 << 30},
		{"flag over env", []string{flagName, "8388608"}, map[string]string{envName: "4194304"}, 8 << 20},
		{"flag over out-of-range env", []string{flagName, "8388608"}, map[string]string{envName: "100"}, 8 << 20},
		{"flag over non-integer env", []string{flagName, "8388608"}, map[string]string{envName: "2GiB"}, 8 << 20},
	}
	for _, tc := range accepted {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Parse(tc.args, envMap(tc.env))
			if err != nil {
				t.Fatalf("Parse(%v, %v) error = %v", tc.args, tc.env, err)
			}
			if cfg.SnapshotMaxBytes != tc.want {
				t.Errorf("SnapshotMaxBytes = %d, want %d", cfg.SnapshotMaxBytes, tc.want)
			}
		})
	}

	refused := []struct {
		name    string
		args    []string
		env     map[string]string
		wantErr string
	}{
		{"flag zero", []string{flagName, "0"}, nil, flagName},
		{"flag negative", []string{flagName, "-1"}, nil, flagName},
		{"flag below 1 MiB", []string{flagName, "1048575"}, nil, flagName},
		{"flag above 16 GiB", []string{flagName, "17179869185"}, nil, flagName},
		{"flag non-integer", []string{flagName, "2GiB"}, nil, flagName},
		{"env zero", nil, map[string]string{envName: "0"}, flagName},
		{"env negative", nil, map[string]string{envName: "-1"}, flagName},
		{"env below 1 MiB", nil, map[string]string{envName: "1048575"}, flagName},
		{"env above 16 GiB", nil, map[string]string{envName: "17179869185"}, flagName},
		{"env non-integer", nil, map[string]string{envName: "2GiB"}, envName},
	}
	for _, tc := range refused {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.args, envMap(tc.env))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Parse(%v, %v) error = %v, want an error naming %s", tc.args, tc.env, err, tc.wantErr)
			}
		})
	}
}

func TestReadAuthTokenFileAndFilePath(t *testing.T) {
	if AuthTokenReloadInterval != 30*time.Second {
		t.Errorf("AuthTokenReloadInterval = %v, want 30s", AuthTokenReloadInterval)
	}

	dir := t.TempDir()
	validTok := "config-read-auth-token-0123456789abc"
	validFile := filepath.Join(dir, "valid")
	if err := os.WriteFile(validFile, []byte(validTok+"\r\n"), 0o600); err != nil {
		t.Fatalf("write valid file: %v", err)
	}

	got, err := ReadAuthTokenFile(validFile)
	if err != nil {
		t.Fatalf("ReadAuthTokenFile(valid) error = %v", err)
	}
	if got != validTok {
		t.Errorf("ReadAuthTokenFile(valid) = %q, want %q", got, validTok)
	}

	shortTok := "short-secret-token-value-1234"
	shortFile := filepath.Join(dir, "short")
	if err := os.WriteFile(shortFile, []byte(shortTok+"\n"), 0o600); err != nil {
		t.Fatalf("write short file: %v", err)
	}
	emptyFile := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyFile, []byte("\r\n"), 0o600); err != nil {
		t.Fatalf("write empty file: %v", err)
	}
	multilineTok := "line-one-0123456789abcdefghijkl\nline-two-secret"
	multilineFile := filepath.Join(dir, "multiline")
	if err := os.WriteFile(multilineFile, []byte(multilineTok), 0o600); err != nil {
		t.Fatalf("write multiline file: %v", err)
	}
	oversizedFile := filepath.Join(dir, "oversized")
	if err := os.WriteFile(oversizedFile, []byte(strings.Repeat("x", maxAuthTokenFileBytes+1)), 0o600); err != nil {
		t.Fatalf("write oversized file: %v", err)
	}

	errCases := []struct {
		name    string
		path    string
		wantErr error
		noEcho  string
	}{
		{"missing", filepath.Join(dir, "missing"), ErrAuthTokenFileUnreadable, ""},
		{"directory", dir, ErrAuthTokenFileNonRegular, ""},
		{"empty CRLF", emptyFile, ErrAuthTokenEmpty, ""},
		{"too short", shortFile, ErrAuthTokenTooShort, shortTok},
		{"embedded LF", multilineFile, ErrAuthTokenInvalidChars, "line-two-secret"},
		{"oversized", oversizedFile, ErrAuthTokenFileTooLarge, "xxxxxxxx"},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadAuthTokenFile(tc.path)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ReadAuthTokenFile(%s) error = %v, want errors.Is(_, %v)", tc.name, err, tc.wantErr)
			}
			if !strings.Contains(err.Error(), "-auth-token-file") {
				t.Errorf("ReadAuthTokenFile(%s) error = %q, want -auth-token-file", tc.name, err.Error())
			}
			if tc.noEcho != "" && strings.Contains(err.Error(), tc.noEcho) {
				t.Errorf("ReadAuthTokenFile(%s) error echoed token bytes: %q", tc.name, err.Error())
			}
		})
	}

	// AuthTokenFilePath returns a path only for file-backed token sources.
	cfgFlagFile, err := Parse([]string{"-auth-token-file", validFile}, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(-auth-token-file): %v", err)
	}
	if p := cfgFlagFile.AuthTokenFilePath(); p != validFile {
		t.Errorf("AuthTokenFilePath(-auth-token-file) = %q, want %q", p, validFile)
	}

	cfgEnvFile, err := Parse(nil, envMap(map[string]string{"CARDISCOPE_AUTH_TOKEN_FILE": validFile}))
	if err != nil {
		t.Fatalf("Parse(CARDISCOPE_AUTH_TOKEN_FILE): %v", err)
	}
	if p := cfgEnvFile.AuthTokenFilePath(); p != validFile {
		t.Errorf("AuthTokenFilePath(CARDISCOPE_AUTH_TOKEN_FILE) = %q, want %q", p, validFile)
	}

	cfgFlagStatic, err := Parse([]string{"-auth-token", validTok}, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(-auth-token): %v", err)
	}
	if p := cfgFlagStatic.AuthTokenFilePath(); p != "" {
		t.Errorf("AuthTokenFilePath(-auth-token) = %q, want empty", p)
	}

	cfgEnvStatic, err := Parse(nil, envMap(map[string]string{"CARDISCOPE_AUTH_TOKEN": validTok}))
	if err != nil {
		t.Fatalf("Parse(CARDISCOPE_AUTH_TOKEN): %v", err)
	}
	if p := cfgEnvStatic.AuthTokenFilePath(); p != "" {
		t.Errorf("AuthTokenFilePath(CARDISCOPE_AUTH_TOKEN) = %q, want empty", p)
	}

	cfgNoAuth, err := Parse(nil, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(default): %v", err)
	}
	if p := cfgNoAuth.AuthTokenFilePath(); p != "" {
		t.Errorf("AuthTokenFilePath(no auth) = %q, want empty", p)
	}
}
