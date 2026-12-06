// SPDX-License-Identifier: Apache-2.0

package emit_test

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

type tfValidator struct {
	tfBin     string
	env       []string
	sharedDir string
}

func requireTerraformTooling(t *testing.T) (tfBin, mirrorDir string) {
	t.Helper()

	if envBin := strings.TrimSpace(os.Getenv("CARDISCOPE_TERRAFORM_BIN")); envBin != "" {
		if info, err := os.Stat(envBin); err == nil && !info.IsDir() {
			tfBin = envBin
		} else {
			t.Fatalf("CARDISCOPE_TERRAFORM_BIN=%q does not exist or is a directory", envBin)
		}
	} else {
		localBin := filepath.Join("..", "..", ".tools", "terraform")
		if info, err := os.Stat(localBin); err == nil && !info.IsDir() {
			tfBin = localBin
		} else if found, err := exec.LookPath("terraform"); err == nil {
			tfBin = found
		}
	}

	if envMirror := strings.TrimSpace(os.Getenv("CARDISCOPE_TF_MIRROR_DIR")); envMirror != "" {
		if info, err := os.Stat(envMirror); err == nil && info.IsDir() {
			mirrorDir = envMirror
		} else {
			t.Fatalf("CARDISCOPE_TF_MIRROR_DIR=%q does not exist or is not a directory", envMirror)
		}
	} else {
		localMirror := filepath.Join("..", "..", ".tools", "tf-mirror")
		if info, err := os.Stat(localMirror); err == nil && info.IsDir() {
			mirrorDir = localMirror
		}
	}

	if tfBin != "" && mirrorDir != "" {
		absMirror, err := filepath.Abs(mirrorDir)
		if err != nil {
			t.Fatalf("resolve mirror dir: %v", err)
		}
		return tfBin, absMirror
	}

	if os.Getenv("CI") == "true" || os.Getenv("CARDISCOPE_REQUIRE_TERRAFORM") == "1" {
		t.Fatalf("terraform binary (%q) and provider mirror (%q) are required (CI=%q CARDISCOPE_REQUIRE_TERRAFORM=%q)",
			tfBin, mirrorDir, os.Getenv("CI"), os.Getenv("CARDISCOPE_REQUIRE_TERRAFORM"))
	}
	t.Skipf("skipping offline terraform validation: terraform=%q mirror=%q", tfBin, mirrorDir)
	return "", ""
}

func newOfflineTFValidator(t *testing.T) *tfValidator {
	t.Helper()
	tfBin, mirrorDir := requireTerraformTooling(t)

	root := t.TempDir()
	tfrcPath := filepath.Join(root, "cli.tfrc")
	tfrc := "provider_installation {\n" +
		"  filesystem_mirror {\n" +
		"    path    = " + quotedTFPath(mirrorDir) + "\n" +
		"    include = [\"registry.terraform.io/grafana/grafana-adaptive-metrics\"]\n" +
		"  }\n" +
		"  direct {\n" +
		"    exclude = [\"*/*\"]\n" +
		"  }\n" +
		"}\n"
	if err := os.WriteFile(tfrcPath, []byte(tfrc), 0o600); err != nil {
		t.Fatalf("write cli.tfrc: %v", err)
	}

	env := append(os.Environ(),
		"TF_CLI_CONFIG_FILE="+tfrcPath,
		"CHECKPOINT_DISABLE=1",
		"TF_IN_AUTOMATION=1",
	)

	sharedDir := filepath.Join(root, "shared")
	if err := os.MkdirAll(sharedDir, 0o700); err != nil {
		t.Fatalf("mkdir shared workspace: %v", err)
	}
	providersTF := `terraform {
  required_version = ">= 1.0"

  required_providers {
    grafana-adaptive-metrics = {
      source  = "grafana/grafana-adaptive-metrics"
      version = ">= 0.4.0"
    }
  }
}
`
	if err := os.WriteFile(filepath.Join(sharedDir, "providers.tf"), []byte(providersTF), 0o600); err != nil {
		t.Fatalf("write providers.tf: %v", err)
	}

	v := &tfValidator{
		tfBin:     tfBin,
		env:       env,
		sharedDir: sharedDir,
	}
	v.runInit(t, sharedDir)
	return v
}

func quotedTFPath(p string) string {
	return `"` + strings.ReplaceAll(filepath.ToSlash(p), `"`, `\"`) + `"`
}

const tfNoColorFlag = "-no-color" //nolint:misspell // Terraform CLI flag

func (v *tfValidator) runInit(t *testing.T, dir string) {
	t.Helper()
	cmd := exec.Command(v.tfBin, "-chdir="+dir, "init", "-backend=false", "-input=false", tfNoColorFlag)
	cmd.Env = v.env
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("terraform init failed in %s: %v\noutput:\n%s", dir, err, string(out))
	}
}

func (v *tfValidator) assertFmtAndValidate(t *testing.T, hcl string, standalone bool) {
	t.Helper()

	// 1. terraform fmt -check -diff on stdin.
	fmtCmd := exec.Command(v.tfBin, "fmt", "-check", "-diff", tfNoColorFlag, "-")
	fmtCmd.Env = v.env
	fmtCmd.Stdin = strings.NewReader(hcl)
	if out, err := fmtCmd.CombinedOutput(); err != nil {
		t.Fatalf("terraform fmt -check failed: %v\ndiff:\n%s\nhcl:\n%s", err, string(out), hcl)
	}

	// 2. terraform validate -json against the offline provider mirror.
	workDir := v.sharedDir
	if standalone {
		workDir = filepath.Join(t.TempDir(), "standalone")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatalf("mkdir standalone workspace: %v", err)
		}
	}
	rulesPath := filepath.Join(workDir, "rules.tf")
	if err := os.WriteFile(rulesPath, []byte(hcl), 0o600); err != nil {
		t.Fatalf("write rules.tf: %v", err)
	}
	if standalone {
		v.runInit(t, workDir)
	}

	valCmd := exec.Command(v.tfBin, "-chdir="+workDir, "validate", "-json", tfNoColorFlag)
	valCmd.Env = v.env
	out, err := valCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("terraform validate failed: %v\noutput:\n%s\nhcl:\n%s", err, string(out), hcl)
	}
	var parsed struct {
		Valid      bool `json:"valid"`
		ErrorCount int  `json:"error_count"`
	}
	if jErr := json.Unmarshal(out, &parsed); jErr != nil {
		t.Fatalf("decode terraform validate JSON: %v\nraw:\n%s", jErr, string(out))
	}
	if !parsed.Valid || parsed.ErrorCount != 0 {
		t.Fatalf("terraform validate reported invalid configuration: %s\nhcl:\n%s", string(out), hcl)
	}
}

var tfResourceHeaderRe = regexp.MustCompile(`(?m)^resource "grafana-adaptive-metrics_rule" "([^"]+)" \{$`)
var tfIdentRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

func extractTFIdentifiers(hcl string) []string {
	matches := tfResourceHeaderRe.FindAllStringSubmatch(hcl, -1)
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		out = append(out, m[1])
	}
	return out
}

func TestEmitTerraformGoldensAndOfflineCLI(t *testing.T) {
	tf := newOfflineTFValidator(t)

	t.Run("rules", func(t *testing.T) {
		amRules := []emit.AggregationRule{
			{Metric: "debug_", MatchType: rules.MatchPrefix, Drop: true, DropLabels: []string{"ignored"}, Aggregations: []string{"sum"}},
			{Metric: "app_http_requests_total", DropLabels: []string{"pod"}, Aggregations: []string{"sum:counter"}},
			{Metric: "_tmp", MatchType: rules.MatchSuffix, DropLabels: []string{"instance", "pod"}, Aggregations: []string{"sum", "count"}},
		}
		got, err := emit.EmitTerraform(amRules, emit.TerraformOptions{Segment: "payments-prod"})
		if err != nil {
			t.Fatalf("EmitTerraform failed: %v", err)
		}
		want := readGolden(t, "terraform_rules.golden")
		if got != want {
			t.Fatalf("terraform_rules.golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", got, want)
		}
		tf.assertFmtAndValidate(t, got, false)
	})

	t.Run("utf8", func(t *testing.T) {
		amRules := []emit.AggregationRule{
			{Metric: "http.requests", DropLabels: []string{"pod"}, Aggregations: []string{"sum:counter"}},
			{Metric: "http_requests", DropLabels: []string{"instance"}, Aggregations: []string{"sum:counter"}},
			{Metric: "métrique.café+1", Drop: true},
			{Metric: "日本語", Drop: true},
			{Metric: "中文", Drop: true},
			{Metric: "123_leading_digit", Drop: true},
		}
		got, err := emit.EmitTerraform(amRules, emit.TerraformOptions{})
		if err != nil {
			t.Fatalf("EmitTerraform failed: %v", err)
		}
		want := readGolden(t, "terraform_utf8.golden")
		if got != want {
			t.Fatalf("terraform_utf8.golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", got, want)
		}
		tf.assertFmtAndValidate(t, got, false)
	})

	t.Run("provider", func(t *testing.T) {
		amRules := []emit.AggregationRule{
			{Metric: "app_http_requests_total", DropLabels: []string{"pod"}, Aggregations: []string{"sum:counter"}},
		}
		got, err := emit.EmitTerraform(amRules, emit.TerraformOptions{IncludeProvider: true})
		if err != nil {
			t.Fatalf("EmitTerraform failed: %v", err)
		}
		want := readGolden(t, "terraform_provider.golden")
		if got != want {
			t.Fatalf("terraform_provider.golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", got, want)
		}
		tf.assertFmtAndValidate(t, got, true)
	})

	t.Run("empty ruleset valid with and without provider", func(t *testing.T) {
		gotEmpty, err := emit.EmitTerraform(nil, emit.TerraformOptions{})
		if err != nil {
			t.Fatalf("EmitTerraform empty failed: %v", err)
		}
		if strings.Contains(gotEmpty, "resource ") {
			t.Fatalf("expected no resource blocks on empty slice:\n%s", gotEmpty)
		}
		tf.assertFmtAndValidate(t, gotEmpty, false)

		gotProv, err := emit.EmitTerraform([]emit.AggregationRule{}, emit.TerraformOptions{IncludeProvider: true})
		if err != nil {
			t.Fatalf("EmitTerraform empty+provider failed: %v", err)
		}
		tf.assertFmtAndValidate(t, gotProv, true)
	})

	t.Run("consistent with EmitAdaptiveMetrics pipeline", func(t *testing.T) {
		now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
		cat := buildFakeCatalogue([]struct {
			name   string
			mtype  pipeline.MetricType
			series [][]pipeline.LabelPair
			dpm    *float64
		}{
			{
				name:  "app_requests_total",
				mtype: pipeline.MetricTypeCounter,
				series: [][]pipeline.LabelPair{
					{{Name: "pod", Value: "p1"}, {Name: "route", Value: "/a"}},
					{{Name: "pod", Value: "p2"}, {Name: "route", Value: "/a"}},
				},
				dpm: floatPtr(4.0),
			},
		})
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_requests_total", MatchType: rules.MatchExact, Label: "pod"},
			},
		}
		amRules, _, _ := emit.EmitAdaptiveMetrics(rs, cat, 1.0, now)
		got, err := emit.EmitTerraform(amRules, emit.TerraformOptions{})
		if err != nil {
			t.Fatalf("EmitTerraform failed: %v", err)
		}
		tf.assertFmtAndValidate(t, got, false)
	})
}

func TestEmitTerraformIdentifiersAndValidation(t *testing.T) {
	t.Run("two-pass identifier sanitisation is order-invariant and <= 64 bytes", func(t *testing.T) {
		longPrefix := strings.Repeat("a", 62)
		forward := []emit.AggregationRule{
			{Metric: "http.requests", Drop: true},
			{Metric: "http_requests", Drop: true},
			{Metric: longPrefix + "_one", Drop: true},
			{Metric: longPrefix + "_two", Drop: true},
			{Metric: "日本語", Drop: true},
			{Metric: "中文", Drop: true},
		}
		reversed := slices.Clone(forward)
		slices.Reverse(reversed)

		hclFwd, err := emit.EmitTerraform(forward, emit.TerraformOptions{})
		if err != nil {
			t.Fatalf("EmitTerraform forward failed: %v", err)
		}
		hclRev, err := emit.EmitTerraform(reversed, emit.TerraformOptions{})
		if err != nil {
			t.Fatalf("EmitTerraform reversed failed: %v", err)
		}

		idsFwd := extractTFIdentifiers(hclFwd)
		idsRev := extractTFIdentifiers(hclRev)
		if len(idsFwd) != len(forward) || len(idsRev) != len(reversed) {
			t.Fatalf("unexpected identifier counts: fwd=%v rev=%v", idsFwd, idsRev)
		}
		slices.Reverse(idsRev)
		if !slices.Equal(idsFwd, idsRev) {
			t.Fatalf("identifiers are not order-invariant:\nfwd=%v\nrev=%v", idsFwd, idsRev)
		}
		for _, id := range idsFwd {
			if len(id) > 64 || !tfIdentRe.MatchString(id) {
				t.Errorf("invalid identifier %q (len=%d)", id, len(id))
			}
		}
	})

	t.Run("duplicate identical rules fall back deterministically to _2", func(t *testing.T) {
		dup := []emit.AggregationRule{
			{Metric: "up", Drop: true},
			{Metric: "up", Drop: true},
		}
		hcl, err := emit.EmitTerraform(dup, emit.TerraformOptions{})
		if err != nil {
			t.Fatalf("EmitTerraform dup failed: %v", err)
		}
		ids := extractTFIdentifiers(hcl)
		if len(ids) != 2 || ids[0] == ids[1] {
			t.Fatalf("expected two distinct identifiers, got %v", ids)
		}
		if !strings.HasSuffix(ids[1], "_2") {
			t.Errorf("expected _2 suffix on duplicate rule, got %v", ids)
		}
	})

	t.Run("adversarial HCL2 escaping validated offline", func(t *testing.T) {
		tf := newOfflineTFValidator(t)
		amRules := []emit.AggregationRule{
			{
				Metric:       `metric.${var.x}.$${var.y}.%{if true}a%{endif}.C:\'"`,
				DropLabels:   []string{`lbl_${var.secret}`, `lbl_%{for x in [1]}${x}%{endfor}`},
				Aggregations: []string{"sum:counter"},
			},
		}
		hcl, err := emit.EmitTerraform(amRules, emit.TerraformOptions{Segment: `seg_${var.env}_%{if true}1%{endif}`})
		if err != nil {
			t.Fatalf("EmitTerraform adversarial failed: %v", err)
		}
		if !strings.Contains(hcl, `$${var.x}`) || !strings.Contains(hcl, `$$${var.y}`) || !strings.Contains(hcl, `%%{if true}`) {
			t.Fatalf("expected escaped HCL2 sequences in:\n%s", hcl)
		}
		tf.assertFmtAndValidate(t, hcl, false)
	})

	t.Run("Unicode line breaks rejected in Segment and escaped in HCL strings", func(t *testing.T) {
		tf := newOfflineTFValidator(t)
		for _, badSeg := range []string{"seg\u0085x", "seg\u2028x", "seg\u2029x"} {
			if _, err := emit.ValidateTerraformOptions(emit.TerraformOptions{Segment: badSeg}); !errors.Is(err, emit.ErrInvalidOptions) {
				t.Errorf("ValidateTerraformOptions(%q): expected ErrInvalidOptions, got %v", badSeg, err)
			}
		}
		hcl, err := emit.EmitTerraform([]emit.AggregationRule{
			{
				Metric:       "m\u0085a\u2028b\u2029c",
				DropLabels:   []string{"l\u0085a\u2028b\u2029c"},
				Aggregations: []string{"sum:counter"},
			},
		}, emit.TerraformOptions{})
		if err != nil {
			t.Fatalf("EmitTerraform failed: %v", err)
		}
		for _, r := range hcl {
			if r != '\n' && (unicode.IsControl(r) || r == '\u0085' || r == '\u2028' || r == '\u2029') {
				t.Fatalf("HCL output contains raw control/line-break rune U+%04X:\n%q", r, hcl)
			}
		}
		tf.assertFmtAndValidate(t, hcl, false)
	})

	t.Run("invalid TerraformOptions and malformed AggregationRules return ErrInvalidOptions", func(t *testing.T) {
		badOpts := []emit.TerraformOptions{
			{Segment: "   "},
			{Segment: "\t"},
			{Segment: "seg\nnewline"},
			{Segment: "seg\rreturn"},
			{Segment: "seg\x00nul"},
			{Segment: "seg\x7fdel"},
			{Segment: string([]byte{0xff, 0xfe})},
			{Segment: strings.Repeat("s", 257)},
		}
		for _, opts := range badOpts {
			if _, err := emit.ValidateTerraformOptions(opts); !errors.Is(err, emit.ErrInvalidOptions) {
				t.Errorf("ValidateTerraformOptions(%q): expected ErrInvalidOptions, got %v", opts.Segment, err)
			}
			if _, err := emit.EmitTerraform(nil, opts); !errors.Is(err, emit.ErrInvalidOptions) {
				t.Errorf("EmitTerraform(%q): expected ErrInvalidOptions, got %v", opts.Segment, err)
			}
		}

		badRules := [][]emit.AggregationRule{
			{{Metric: "", Drop: true}},
			{{Metric: "m", MatchType: "regex", Drop: true}},
			{{Metric: string([]byte{0xff}), Drop: true}},
			{{Metric: "m", DropLabels: []string{""}, Aggregations: []string{"sum"}}},
			{{Metric: "m", DropLabels: []string{"pod"}, Aggregations: []string{""}}},
		}
		for _, r := range badRules {
			if _, err := emit.EmitTerraform(r, emit.TerraformOptions{}); !errors.Is(err, emit.ErrInvalidOptions) {
				t.Errorf("EmitTerraform(%+v): expected ErrInvalidOptions, got %v", r, err)
			}
		}
	})
}

func FuzzEmitTerraform(f *testing.F) {
	f.Add("http_requests_total", "exact", "pod", "default")
	f.Add(`${var.x}.$${var.y}`, "prefix", `%{if true}a%{endif}`, "seg-1")
	f.Add("métrique.café+1/日本語", "suffix", `C:\"'`, "prod")

	f.Fuzz(func(t *testing.T, metric, matchType, label, segment string) {
		amRules := []emit.AggregationRule{
			{
				Metric:       metric,
				MatchType:    matchType,
				DropLabels:   []string{label},
				Aggregations: []string{"sum:counter"},
			},
		}
		hcl, err := emit.EmitTerraform(amRules, emit.TerraformOptions{Segment: segment, IncludeProvider: true})
		if err != nil {
			return
		}
		for _, r := range hcl {
			if r != '\n' && (unicode.IsControl(r) || r == '\u0085' || r == '\u2028' || r == '\u2029') {
				t.Fatalf("raw control/line-break rune U+%04X in HCL output", r)
			}
		}
		for _, id := range extractTFIdentifiers(hcl) {
			if len(id) > 64 || !tfIdentRe.MatchString(id) {
				t.Fatalf("invalid TF identifier %q", id)
			}
		}
	})
}
