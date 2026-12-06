// SPDX-License-Identifier: Apache-2.0

package emit_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/rules"
)

func strPtr(s string) *string { return &s }

func requireAlloyBinary(t *testing.T) string {
	t.Helper()
	bin, err := exec.LookPath("alloy")
	if err == nil {
		return bin
	}
	if os.Getenv("CI") == "true" || os.Getenv("CARDISCOPE_REQUIRE_ALLOY") == "1" {
		t.Fatalf("alloy binary is required (CI=%q CARDISCOPE_REQUIRE_ALLOY=%q) but not found on PATH: %v",
			os.Getenv("CI"), os.Getenv("CARDISCOPE_REQUIRE_ALLOY"), err)
	}
	t.Skipf("skipping alloy CLI check: alloy binary not found on PATH (%v)", err)
	return ""
}

func assertAlloyFmtAndValidate(t *testing.T, emitted string, remoteWriteLabel string) {
	t.Helper()
	alloyBin := requireAlloyBinary(t)

	// 1. alloy fmt zero-diff check against stdin.
	fmtCmd := exec.Command(alloyBin, "fmt", "-")
	fmtCmd.Stdin = strings.NewReader(emitted)
	var fmtOut, fmtErr bytes.Buffer
	fmtCmd.Stdout = &fmtOut
	fmtCmd.Stderr = &fmtErr
	if err := fmtCmd.Run(); err != nil {
		t.Fatalf("alloy fmt failed: %v\nstderr:\n%s\ninput:\n%s", err, fmtErr.String(), emitted)
	}
	if fmtOut.String() != emitted {
		t.Fatalf("emitted Alloy output differs from `alloy fmt` output:\n--- got ---\n%s\n--- alloy fmt ---\n%s",
			emitted, fmtOut.String())
	}

	// 2. alloy validate paired with a stub target component matching ForwardTo.
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.alloy")
	full := "prometheus.remote_write \"" + remoteWriteLabel + "\" {\n\tendpoint {\n\t\turl = \"http://127.0.0.1:9090/api/v1/write\"\n\t}\n}\n\n" + emitted
	if err := os.WriteFile(cfgPath, []byte(full), 0o600); err != nil {
		t.Fatalf("write temp alloy config: %v", err)
	}
	valCmd := exec.Command(alloyBin, "validate", cfgPath)
	if out, err := valCmd.CombinedOutput(); err != nil {
		t.Fatalf("alloy validate failed: %v\noutput:\n%s\nconfig:\n%s", err, string(out), full)
	}
}

func readGolden(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read golden %s: %v", name, err)
	}
	return string(b)
}

func TestEmitAlloyGoldensAndCLI(t *testing.T) {
	t.Run("basic", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Comment: "Drop noisy debug metrics", Metric: "debug_", MatchType: rules.MatchPrefix},
				{ID: "r2", Kind: rules.KindDropMetric, Enabled: false, Comment: "Disabled rule should be omitted", Metric: "should_not_appear", MatchType: rules.MatchExact},
				{ID: "r3", Kind: rules.KindDropMetricLabel, Enabled: true, Comment: "Drop pod label on request counter", Metric: "app_http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "r4", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
				{ID: "r5", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|job|instance|env"},
				{ID: "r6", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dev|sandbox"},
				{ID: "r7", Kind: rules.KindKeepSeries, Enabled: true, Label: "cluster", Regex: "eu-.*"},
				{ID: "r8", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"service", "tier"}, Separator: strPtr("/"), Regex: "(.*)/(.*)", TargetLabel: "service_tier", Replacement: strPtr("$1-$2")},
				{ID: "r9", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"a", "b"}, Separator: strPtr(""), Regex: "(.*)", TargetLabel: "ab"},
			},
		}
		got, err := emit.EmitAlloy(rs, emit.AlloyOptions{})
		if err != nil {
			t.Fatalf("EmitAlloy failed: %v", err)
		}
		want := readGolden(t, "alloy_basic.golden")
		if got != want {
			t.Fatalf("basic golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", got, want)
		}
		assertAlloyFmtAndValidate(t, got, "default")
	})

	t.Run("fleet", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r1", Kind: rules.KindKeepMetrics, Enabled: true, Comment: "Allowlist core metrics", Metrics: []string{"http_requests_total", "up", "http_requests_total"}},
				{ID: "r2", Kind: rules.KindDropMetric, Enabled: true, Comment: "Drop debug\r\n suffix\x00\x07", Metric: "_debug", MatchType: rules.MatchSuffix},
			},
		}
		got, err := emit.EmitAlloy(rs, emit.AlloyOptions{
			ComponentLabel: "prod_ingest_filter",
			ForwardTo:      "prometheus.remote_write.metrics_prod.receiver",
			FleetPipeline:  true,
			PipelineName:   "cardiscope-onboarding",
			Matchers:       []string{`collector.os="linux"`, `env="staging"`},
		})
		if err != nil {
			t.Fatalf("EmitAlloy failed: %v", err)
		}
		want := readGolden(t, "alloy_fleet.golden")
		if got != want {
			t.Fatalf("fleet golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", got, want)
		}
		assertAlloyFmtAndValidate(t, got, "metrics_prod")
	})

	t.Run("utf8", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "u1", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"métrique.café+1", "http.server.duration.seconds"}},
				{ID: "u2", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "http.server.duration.seconds", MatchType: rules.MatchExact, Label: "k8s.pod.$name/日本語"},
				{ID: "u3", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"service.name"}, Regex: "([^/]+)/(.*)", TargetLabel: "service.$1", Replacement: strPtr("$2")},
			},
		}
		got, err := emit.EmitAlloy(rs, emit.AlloyOptions{})
		if err != nil {
			t.Fatalf("EmitAlloy failed: %v", err)
		}
		want := readGolden(t, "alloy_utf8.golden")
		if got != want {
			t.Fatalf("utf8 golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", got, want)
		}
		assertAlloyFmtAndValidate(t, got, "default")
	})

	t.Run("empty ruleset emits valid empty block", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "disabled", Kind: rules.KindDropMetric, Enabled: false, Metric: "m", MatchType: rules.MatchExact},
			},
		}
		got, err := emit.EmitAlloy(rs, emit.AlloyOptions{})
		if err != nil {
			t.Fatalf("EmitAlloy failed: %v", err)
		}
		want := "prometheus.relabel \"cardiscope_drop\" {\n\tforward_to = [prometheus.remote_write.default.receiver]\n}\n"
		if got != want {
			t.Fatalf("empty ruleset mismatch:\ngot:\n%q\nwant:\n%q", got, want)
		}
		assertAlloyFmtAndValidate(t, got, "default")
	})

	t.Run("fleet defaults apply when FleetPipeline is true with empty PipelineName and Matchers", func(t *testing.T) {
		got, err := emit.EmitAlloy(rules.RuleSet{SchemaVersion: 1}, emit.AlloyOptions{FleetPipeline: true})
		if err != nil {
			t.Fatalf("EmitAlloy failed: %v", err)
		}
		if !strings.Contains(got, "// Fleet Management pipeline: cardiscope-onboarding\n") {
			t.Fatalf("missing default PipelineName header:\n%s", got)
		}
		if !strings.Contains(got, "// Matchers: collector.os=\"linux\"\n") {
			t.Fatalf("missing default Matchers header:\n%s", got)
		}
		assertAlloyFmtAndValidate(t, got, "default")
	})

	t.Run("control-only comment emits no blank comment line", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "c1", Kind: rules.KindDropLabel, Enabled: true, Comment: "\r\n\t\x00\x7f\u0085\u2028\u2029   ", Regex: "tmp_.*"},
			},
		}
		got, err := emit.EmitAlloy(rs, emit.AlloyOptions{})
		if err != nil {
			t.Fatalf("EmitAlloy failed: %v", err)
		}
		if strings.Contains(got, "//") {
			t.Fatalf("expected no comment line for control-only comment, got:\n%s", got)
		}
		assertAlloyFmtAndValidate(t, got, "default")
	})
}

func TestEmitAlloyOptionAndInjectionValidation(t *testing.T) {
	validRS := rules.RuleSet{SchemaVersion: 1}

	t.Run("ForwardTo injection and malformed targets rejected", func(t *testing.T) {
		badTargets := []string{
			"prometheus.remote_write.default.receiver]\n}\nlocal.file \"pwn\" {",
			"prometheus.remote_write.default.receiver, evil.sink.x.receiver",
			"prometheus.remote_write.default.receiver\n",
			"prometheus.remote_write.default.export",
			"prometheus.remote_write.default",
			"default.receiver",
			"Prometheus.remote_write.default.receiver",
			"prometheus.remote-write.default.receiver",
			"prometheus.remote_write.1bad.receiver",
			"prometheus.remote_write.\"default\".receiver",
		}
		for _, ft := range badTargets {
			_, err := emit.EmitAlloy(validRS, emit.AlloyOptions{ForwardTo: ft})
			if !errors.Is(err, emit.ErrInvalidOptions) {
				t.Fatalf("ForwardTo %q: expected ErrInvalidOptions, got %v", ft, err)
			}
		}

		// Valid nested component receiver paths accepted.
		for _, ft := range []string{
			"prometheus.remote_write.default.receiver",
			"prometheus.relabel.stage_2.receiver",
			"otelcol.receiver.prometheus.Main_1.receiver",
		} {
			if _, err := emit.EmitAlloy(validRS, emit.AlloyOptions{ForwardTo: ft}); err != nil {
				t.Fatalf("valid ForwardTo %q rejected: %v", ft, err)
			}
		}
	})

	t.Run("ComponentLabel injection rejected", func(t *testing.T) {
		badLabels := []string{
			"1starts_with_digit",
			"has-hyphen",
			"has.dot",
			"has space",
			"ok\" {\n}\nlocal.file \"x",
			"bad\nlabel",
		}
		for _, lbl := range badLabels {
			_, err := emit.EmitAlloy(validRS, emit.AlloyOptions{ComponentLabel: lbl})
			if !errors.Is(err, emit.ErrInvalidOptions) {
				t.Fatalf("ComponentLabel %q: expected ErrInvalidOptions, got %v", lbl, err)
			}
		}
	})

	t.Run("PipelineName and Matchers control chars and unclosed quotes rejected", func(t *testing.T) {
		badNames := []string{
			"pipe\nline",
			"pipe\rline",
			"pipe\tline",
			"pipe\x00line",
			"pipe\x7fline",
			string([]byte{0xff, 0xfe}),
		}
		for _, pn := range badNames {
			_, err := emit.EmitAlloy(validRS, emit.AlloyOptions{FleetPipeline: true, PipelineName: pn})
			if !errors.Is(err, emit.ErrInvalidOptions) {
				t.Fatalf("PipelineName %q: expected ErrInvalidOptions, got %v", pn, err)
			}
		}

		badMatchers := [][]string{
			{""},
			{`collector.os="linux`},
			{`collector.os="linux\"`},
			{`collector.os='linux`},
			{"collector.os=`linux"},
			{"collector.os=\"linux\"\n// injected"},
			{"collector.os=\"linux\"\r"},
			{"collector.os=\"linux\"\x00"},
			{"collector.os=\"linux\"\x1f"},
			{string([]byte{0xff, 0xfe})},
		}
		for _, ms := range badMatchers {
			_, err := emit.EmitAlloy(validRS, emit.AlloyOptions{FleetPipeline: true, Matchers: ms})
			if !errors.Is(err, emit.ErrInvalidOptions) {
				t.Fatalf("Matchers %q: expected ErrInvalidOptions, got %v", ms, err)
			}
		}
	})

	t.Run("invalid RuleSet returns rules.ValidationError", func(t *testing.T) {
		_, err := emit.EmitAlloy(rules.RuleSet{SchemaVersion: 99}, emit.AlloyOptions{})
		var valErr *rules.ValidationError
		if !errors.As(err, &valErr) {
			t.Fatalf("expected *rules.ValidationError, got %T: %v", err, err)
		}
	})
}
