// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Tests for the single-workspace configuration surface (#117). They only use
// Parse and the kept Config fields, so they also run against older revisions.

const wsToken = "workspace-config-token-0123456789abcdef"

func writeWSTokenFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "auth.tok")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	return p
}

func TestWorkspaceTokenSourcesEachEnableAuth(t *testing.T) {
	file := writeWSTokenFile(t, wsToken+"\r\n")
	cases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"-auth-token", []string{"-auth-token", wsToken}, nil},
		{"-auth-token-file", []string{"-auth-token-file", file}, nil},
		{"CARDISCOPE_AUTH_TOKEN_FILE", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN_FILE": file}},
		{"CARDISCOPE_AUTH_TOKEN", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN": wsToken}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// A non-loopback listener proves auth is really on: it is refused without it.
			args := append([]string{"-listen", "0.0.0.0:8080"}, tc.args...)
			cfg, err := Parse(args, envMap(tc.env))
			if err != nil {
				t.Fatalf("Parse(%v) error = %v", tc.args, err)
			}
			if !cfg.AuthEnabled() {
				t.Fatalf("%s did not enable auth", tc.name)
			}
		})
	}
}

func TestWorkspaceTokenSourcesAreMutuallyExclusive(t *testing.T) {
	file := writeWSTokenFile(t, wsToken+"\n")
	sources := []struct {
		label string
		args  []string
		env   map[string]string
	}{
		{"-auth-token", []string{"-auth-token", wsToken}, nil},
		{"-auth-token-file", []string{"-auth-token-file", file}, nil},
		{"CARDISCOPE_AUTH_TOKEN_FILE", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN_FILE": file}},
		{"CARDISCOPE_AUTH_TOKEN", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN": wsToken}},
	}
	for i := range sources {
		for j := i + 1; j < len(sources); j++ {
			a, b := sources[i], sources[j]
			t.Run(a.label+"+"+b.label, func(t *testing.T) {
				args := append(append([]string{}, a.args...), b.args...)
				env := map[string]string{}
				for k, v := range a.env {
					env[k] = v
				}
				for k, v := range b.env {
					env[k] = v
				}
				_, err := Parse(args, envMap(env))
				if err == nil {
					t.Fatalf("Parse with %s and %s succeeded, want a configuration conflict", a.label, b.label)
				}
				msg := err.Error()
				if !strings.Contains(msg, "configuration conflict") || !strings.Contains(msg, a.label) || !strings.Contains(msg, b.label) {
					t.Errorf("error %q does not name the conflict between %s and %s", msg, a.label, b.label)
				}
				if strings.Contains(msg, wsToken) {
					t.Errorf("error echoes the token: %q", msg)
				}
			})
		}
	}
}

func TestWorkspaceTokenRefusals(t *testing.T) {
	short := strings.Repeat("s", 31)
	shortFile := writeWSTokenFile(t, short+"\n")
	file := writeWSTokenFile(t, wsToken)
	cases := []struct {
		name    string
		args    []string
		env     map[string]string
		wantErr []string
	}{
		{"short -auth-token", []string{"-auth-token", short}, nil, []string{"-auth-token", "at least 32 bytes"}},
		{"short -auth-token-file", []string{"-auth-token-file", shortFile}, nil, []string{"-auth-token-file", "at least 32 bytes"}},
		{"short CARDISCOPE_AUTH_TOKEN_FILE", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN_FILE": shortFile}, []string{"at least 32 bytes"}},
		{"short CARDISCOPE_AUTH_TOKEN", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN": short}, []string{"CARDISCOPE_AUTH_TOKEN", "at least 32 bytes"}},
		{"token with -allow-unauthenticated", []string{"-allow-unauthenticated", "-auth-token-file", file}, nil, []string{"configuration conflict", "-allow-unauthenticated", "-auth-token-file"}},
		{"env token with CARDISCOPE_ALLOW_UNAUTHENTICATED", nil, map[string]string{"CARDISCOPE_AUTH_TOKEN": wsToken, "CARDISCOPE_ALLOW_UNAUTHENTICATED": "true"}, []string{"configuration conflict", "CARDISCOPE_AUTH_TOKEN"}},
		{"non-loopback without token", []string{"-listen", "0.0.0.0:8080"}, nil, []string{"-auth-token-file", "-auth-token", "CARDISCOPE_AUTH_TOKEN", "-allow-unauthenticated"}},
		{"empty host without token", []string{"-listen", ":8080"}, nil, []string{"-auth-token-file", "-allow-unauthenticated"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.args, envMap(tc.env))
			if err == nil {
				t.Fatalf("Parse(%v, %v) succeeded, want a refusal", tc.args, tc.env)
			}
			for _, want := range tc.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %q", err, want)
				}
			}
			if strings.Contains(err.Error(), short) || strings.Contains(err.Error(), wsToken) {
				t.Errorf("error echoes a token: %q", err)
			}
		})
	}
}

func TestWorkspaceRefusesRemovedEnvironmentVariables(t *testing.T) {
	cases := map[string]string{
		"CARDISCOPE_ADMIN_TOKEN":            "CARDISCOPE_AUTH_TOKEN",
		"CARDISCOPE_ADMIN_TOKEN_FILE":       "CARDISCOPE_AUTH_TOKEN_FILE",
		"CARDISCOPE_MAX_SERIES_GLOBAL":      "CARDISCOPE_MAX_SERIES",
		"CARDISCOPE_MAX_SERIES_PER_SESSION": "CARDISCOPE_MAX_SERIES",
		"CARDISCOPE_MAX_SESSIONS":           "",
		"CARDISCOPE_DEFAULT_SESSION_TTL":    "",
	}
	values := map[string]string{
		"CARDISCOPE_ADMIN_TOKEN":            wsToken,
		"CARDISCOPE_ADMIN_TOKEN_FILE":       writeWSTokenFile(t, wsToken),
		"CARDISCOPE_MAX_SERIES_GLOBAL":      "250000",
		"CARDISCOPE_MAX_SERIES_PER_SESSION": "100000",
		"CARDISCOPE_MAX_SESSIONS":           "4",
		"CARDISCOPE_DEFAULT_SESSION_TTL":    "1h",
	}
	for name, replacement := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(nil, envMap(map[string]string{name: values[name]}))
			if err == nil {
				t.Fatalf("Parse with removed %s succeeded, want a refusal", name)
			}
			if !strings.Contains(err.Error(), name) {
				t.Errorf("error %q does not name %s", err, name)
			}
			if replacement != "" && !strings.Contains(err.Error(), replacement) {
				t.Errorf("error %q does not name the replacement %s", err, replacement)
			}
			if strings.Contains(err.Error(), wsToken) {
				t.Errorf("error echoes the token: %q", err)
			}
		})
	}
}

func TestWorkspaceRemovedFlagsFailAsUnknown(t *testing.T) {
	for _, args := range [][]string{
		{"-max-series-global", "250000"},
		{"-max-series-per-session", "100000"},
		{"-max-sessions", "4"},
		{"-default-session-ttl", "1h"},
		{"-admin-token-file", "/dev/null"},
		{"-tls-cert", "/tmp/cert.pem"},
		{"-tls-key", "/tmp/key.pem"},
	} {
		_, err := Parse(args, envMap(nil))
		if err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
			t.Errorf("Parse(%v) error = %v, want an unknown-flag error", args, err)
		}
	}
}

func TestRefusesRemovedNativeTLSEnv(t *testing.T) {
	for _, name := range []string{"CARDISCOPE_TLS_CERT", "CARDISCOPE_TLS_KEY"} {
		t.Run(name, func(t *testing.T) {
			secretPath := "/secret/path/that/must/not/echo.pem"
			_, err := Parse(nil, envMap(map[string]string{name: secretPath}))
			if err == nil {
				t.Fatalf("Parse with %s set succeeded, want refusal", name)
			}
			msg := err.Error()
			for _, want := range []string{name, "native TLS was removed", "reverse proxy", "-cookie-secure"} {
				if !strings.Contains(msg, want) {
					t.Errorf("error %q missing %q", msg, want)
				}
			}
			if strings.Contains(msg, secretPath) {
				t.Errorf("error %q echoed the environment variable value", msg)
			}
		})
	}
}

func TestWorkspaceMaxSeriesFlag(t *testing.T) {
	cfg, err := Parse(nil, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(defaults) error = %v", err)
	}
	if cfg.MaxSeriesGlobal != 1_000_000 {
		t.Errorf("defaults MaxSeriesGlobal=%d, want 1000000", cfg.MaxSeriesGlobal)
	}

	cfg, err = Parse([]string{"-max-series", "250000"}, envMap(nil))
	if err != nil {
		t.Fatalf("Parse(-max-series 250000) error = %v", err)
	}
	if cfg.MaxSeriesGlobal != 250_000 {
		t.Errorf("-max-series 250000 gave MaxSeriesGlobal=%d", cfg.MaxSeriesGlobal)
	}

	cfg, err = Parse(nil, envMap(map[string]string{"CARDISCOPE_MAX_SERIES": "500"}))
	if err != nil || cfg.MaxSeriesGlobal != 500 {
		t.Errorf("CARDISCOPE_MAX_SERIES=500 gave %d, %v", cfg.MaxSeriesGlobal, err)
	}

	for _, bad := range []string{"99", "1000001"} {
		if _, err := Parse([]string{"-max-series", bad}, envMap(nil)); err == nil || !strings.Contains(err.Error(), "-max-series") {
			t.Errorf("Parse(-max-series %s) error = %v, want a range error", bad, err)
		}
	}
}

// TestWorkspaceCatalogueCapsAt1M pins the catalogue caps sized for the 1M
// default (#117): label pairs follow -max-series at 16 per series, and the
// string table is a fixed 128 MiB (raised from 96 MiB).
func TestWorkspaceCatalogueCapsAt1M(t *testing.T) {
	if MaxStringBytesGlobal != 128<<20 {
		t.Errorf("MaxStringBytesGlobal = %d, want %d (128 MiB)", MaxStringBytesGlobal, 128<<20)
	}
	if got := LabelPairsPerSeries * DefaultMaxSeries; got != 16_000_000 {
		t.Errorf("label-pair cap at the default -max-series = %d, want 16000000", got)
	}
}
