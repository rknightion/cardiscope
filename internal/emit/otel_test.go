// SPDX-License-Identifier: Apache-2.0

package emit_test

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/rules"
)

func requireOTelColBinary(t *testing.T) string {
	t.Helper()
	if envBin := strings.TrimSpace(os.Getenv("CARDISCOPE_OTELCOL_BIN")); envBin != "" {
		if info, err := os.Stat(envBin); err == nil && !info.IsDir() {
			return envBin
		}
		t.Fatalf("CARDISCOPE_OTELCOL_BIN=%q does not exist or is a directory", envBin)
	}

	localBin := filepath.Join("..", "..", ".tools", "otelcol-contrib")
	if info, err := os.Stat(localBin); err == nil && !info.IsDir() {
		return localBin
	}

	if bin, err := exec.LookPath("otelcol-contrib"); err == nil {
		return bin
	}

	if os.Getenv("CI") == "true" || os.Getenv("CARDISCOPE_REQUIRE_OTELCOL") == "1" {
		t.Fatalf("otelcol-contrib binary is required (CI=%q CARDISCOPE_REQUIRE_OTELCOL=%q) but not found in .tools/ or PATH",
			os.Getenv("CI"), os.Getenv("CARDISCOPE_REQUIRE_OTELCOL"))
	}
	t.Skip("skipping otelcol-contrib validate: binary not found in .tools/ or PATH")
	return ""
}

func assertOTelValidate(t *testing.T, res emit.OTelResult) {
	t.Helper()
	bin := requireOTelColBinary(t)

	var cfg strings.Builder
	cfg.WriteString("receivers:\n  otlp:\n    protocols:\n      grpc:\n        endpoint: 127.0.0.1:4317\n\n")
	cfg.WriteString(res.Content)
	if !strings.HasSuffix(res.Content, "\n") {
		cfg.WriteByte('\n')
	}
	cfg.WriteString("\nexporters:\n  nop: {}\n\nservice:\n  pipelines:\n    metrics:\n      receivers: [otlp]\n      processors:\n")
	for _, p := range res.ProcessorNames {
		cfg.WriteString("        - ")
		cfg.WriteString(p)
		cfg.WriteByte('\n')
	}
	cfg.WriteString("      exporters: [nop]\n")

	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(cfg.String()), 0o600); err != nil {
		t.Fatalf("write temp otel config: %v", err)
	}

	cmd := exec.Command(bin, "validate", "--config=file:"+cfgPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("otelcol-contrib validate failed: %v\noutput:\n%s\nconfig:\n%s", err, string(out), cfg.String())
	}
}

func assertNoUnescapedDollar(t *testing.T, content string) {
	t.Helper()
	for lineNum, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		for i := 0; i < len(line); i++ {
			if line[i] != '$' {
				continue
			}
			if i+1 >= len(line) || line[i+1] != '$' {
				t.Fatalf("line %d contains unescaped single '$' in non-comment YAML: %q", lineNum+1, line)
			}
			i++
		}
	}
}

func TestEmitOTelGoldensAndValidate(t *testing.T) {
	t.Run("basic", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Comment: "Drop noisy debug metrics", Metric: "debug_", MatchType: rules.MatchPrefix},
				{ID: "r2", Kind: rules.KindDropMetric, Enabled: false, Comment: "Disabled rule should be omitted", Metric: "should_not_appear", MatchType: rules.MatchExact},
				{ID: "r3", Kind: rules.KindDropMetricLabel, Enabled: true, Comment: "Drop pod label on request counter", Metric: "app_http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "r4", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
				{ID: "r5", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|job|instance|env|service|cluster"},
				{ID: "r6", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dev|sandbox"},
				{ID: "r7", Kind: rules.KindKeepSeries, Enabled: true, Label: "cluster", Regex: "eu-.*"},
				{ID: "r8", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"service"}, Regex: "legacy-(.*)", TargetLabel: "service", Replacement: strPtr("v2-$1")},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		wantProcs := []string{"filter/cardiscope", "transform/cardiscope"}
		if !slices.Equal(res.ProcessorNames, wantProcs) {
			t.Fatalf("ProcessorNames = %v, want %v", res.ProcessorNames, wantProcs)
		}
		want := readGolden(t, "otel_basic.golden")
		if res.Content != want {
			t.Fatalf("otel_basic.golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", res.Content, want)
		}
		assertNoUnescapedDollar(t, res.Content)
		assertOTelValidate(t, res)
	})

	t.Run("interleaved", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r1", Kind: rules.KindReplace, Enabled: true, Comment: "Normalise env label", SourceLabels: []string{"raw_env"}, Regex: "production", TargetLabel: "env", Replacement: strPtr("prod")},
				{ID: "r2", Kind: rules.KindDropSeries, Enabled: true, Comment: "Drop after env normalisation", Label: "env", Regex: "prod"},
				{ID: "r3", Kind: rules.KindReplace, Enabled: true, Comment: "Multi-source replace unsupported in OTTL", SourceLabels: []string{"service", "tier"}, Separator: strPtr("/"), Regex: "(.*)/(.*)", TargetLabel: "service_tier", Replacement: strPtr("$1-$2")},
				{ID: "r4", Kind: rules.KindDropSeries, Enabled: true, Comment: "Depends on omitted service_tier", Label: "service_tier", Regex: "legacy-.*"},
				{ID: "r5", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{ProcessorName: "edge_metrics"})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		wantProcs := []string{"transform/edge_metrics_1", "filter/edge_metrics_2", "transform/edge_metrics_3"}
		if !slices.Equal(res.ProcessorNames, wantProcs) {
			t.Fatalf("ProcessorNames = %v, want %v", res.ProcessorNames, wantProcs)
		}
		want := readGolden(t, "otel_interleaved.golden")
		if res.Content != want {
			t.Fatalf("otel_interleaved.golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", res.Content, want)
		}
		byID := map[string]emit.RuleExpressibility{}
		for _, it := range res.Expressibility.Items {
			byID[it.RuleID] = it
		}
		if byID["r3"].Status != "unsupported" || byID["r3"].Reason != "multi_source_replace" {
			t.Errorf("r3 expressibility = %+v, want unsupported/multi_source_replace", byID["r3"])
		}
		if byID["r4"].Status != "warning" || !strings.Contains(byID["r4"].Reason, "depends_on_omitted_rule") {
			t.Errorf("r4 expressibility = %+v, want warning/depends_on_omitted_rule", byID["r4"])
		}
		assertNoUnescapedDollar(t, res.Content)
		assertOTelValidate(t, res)
	})

	t.Run("utf8", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "u1", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"métrique.café+1", "http.server.duration.seconds"}},
				{ID: "u2", Kind: rules.KindDropMetricLabel, Enabled: true, Comment: "Drop UTF-8 $ label with 'quotes'", Metric: "http.server.duration.seconds", MatchType: rules.MatchExact, Label: "k8s.pod.$name/日本語"},
				{ID: "u3", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"service.name"}, Regex: "([^/]+)/(.*)", TargetLabel: "service.$1", Replacement: strPtr("$2")},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		want := readGolden(t, "otel_utf8.golden")
		if res.Content != want {
			t.Fatalf("otel_utf8.golden mismatch:\n--- got ---\n%s\n--- want ---\n%s", res.Content, want)
		}
		byID := map[string]emit.RuleExpressibility{}
		for _, it := range res.Expressibility.Items {
			byID[it.RuleID] = it
		}
		if byID["u3"].Status != "unsupported" || byID["u3"].Reason != "dynamic_target_label" {
			t.Errorf("u3 expressibility = %+v, want unsupported/dynamic_target_label", byID["u3"])
		}
		assertNoUnescapedDollar(t, res.Content)
		assertOTelValidate(t, res)
	})
}

func TestEmitOTelAllKindsSemanticsAndDiagnostics(t *testing.T) {
	t.Run("all 8 kinds, nil guards, __name__ non-nullable, and replace sub-cases A-F", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "dm-exact", Kind: rules.KindDropMetric, Enabled: true, Metric: "exact_metric", MatchType: rules.MatchExact},
				{ID: "dm-suffix", Kind: rules.KindDropMetric, Enabled: true, Metric: "_debug", MatchType: rules.MatchSuffix},
				{ID: "dm-regex", Kind: rules.KindDropMetric, Enabled: true, Metric: "temp_[0-9]+", MatchType: rules.MatchRegex},
				{ID: "km-single", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"up", "up"}},
				{ID: "ds-name", Kind: rules.KindDropSeries, Enabled: true, Label: "__name__", Regex: ".*"},
				{ID: "ks-name", Kind: rules.KindKeepSeries, Enabled: true, Label: "__name__", Regex: ".*"},
				{ID: "ds-empty", Kind: rules.KindDropSeries, Enabled: true, Label: "opt", Regex: "|none"},
				{ID: "ks-nonempty", Kind: rules.KindKeepSeries, Enabled: true, Label: "region", Regex: "eu-.*"},
				{ID: "ks-empty", Kind: rules.KindKeepSeries, Enabled: true, Label: "tenant", Regex: "|acme"},
				{ID: "rep-a", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"job"}, Regex: "(.*)", TargetLabel: "dyn_$1", Replacement: strPtr("v")},
				{ID: "rep-b", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, Regex: "(.*)", TargetLabel: "__name__", Replacement: strPtr("renamed_$1")},
				{ID: "rep-c", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"job", "env"}, Regex: "(.*)", TargetLabel: "combined", Replacement: strPtr("$1")},
				{ID: "rep-d", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, Regex: "|dev", TargetLabel: "debug", Replacement: strPtr("")},
				{ID: "rep-e-metric", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "old_metric", TargetLabel: "__name__", Replacement: strPtr("new_metric")},
				{ID: "rep-e-attr", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "app_.*", TargetLabel: "family", Replacement: strPtr("app")},
				{ID: "rep-f-metric", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "legacy_(.*)", TargetLabel: "__name__", Replacement: strPtr("v2_$1")},
				{ID: "rep-f-name-to-attr", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "app_([^_]+)_.*", TargetLabel: "component", Replacement: strPtr("$1")},
				{ID: "rep-f-same-attr-empty", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"tier"}, Regex: "(.*)", TargetLabel: "tier", Replacement: strPtr("t_$1")},
				{ID: "rep-f-diff-attr", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"raw_svc"}, Regex: "svc-(.+)", TargetLabel: "service", Replacement: strPtr("$1")},
			},
		}

		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}

		// metric.name is non-nullable: must NEVER emit nil comparisons on metric.name.
		if strings.Contains(res.Content, "metric.name == nil") || strings.Contains(res.Content, "metric.name != nil") {
			t.Fatalf("emitted forbidden nil check on metric.name:\n%s", res.Content)
		}
		// Single-entry keep_metrics simplifies to metric.name != "up".
		if !strings.Contains(res.Content, `metric.name != "up"`) {
			t.Errorf("expected single keep_metrics simplification metric.name != \"up\" in:\n%s", res.Content)
		}
		// drop_series matching "" must include == nil or IsMatch.
		if !strings.Contains(res.Content, `datapoint.attributes["opt"] == nil or IsMatch(datapoint.attributes["opt"], "^(?s:|none)$$")`) {
			t.Errorf("missing nil guard on drop_series matching empty string:\n%s", res.Content)
		}
		// keep_series NOT matching "" must include == nil or not IsMatch.
		if !strings.Contains(res.Content, `datapoint.attributes["region"] == nil or not IsMatch(datapoint.attributes["region"], "^(?s:eu-.*)$$")`) {
			t.Errorf("missing nil guard on keep_series not matching empty string:\n%s", res.Content)
		}
		// keep_series matching "" must include != nil and not IsMatch.
		if !strings.Contains(res.Content, `datapoint.attributes["tenant"] != nil and not IsMatch(datapoint.attributes["tenant"], "^(?s:|acme)$$")`) {
			t.Errorf("missing != nil guard on keep_series matching empty string:\n%s", res.Content)
		}
		// Sub-case F: src == "__name__" -> attribute dst uses 3-statement sequence.
		if !strings.Contains(res.Content, `set(datapoint.attributes["component"], metric.name) where IsMatch(metric.name, "^(?s:app_([^_]+)_.*)$$")`) {
			t.Errorf("missing Sub-case F src==__name__ -> attr dst set statement:\n%s", res.Content)
		}

		byID := map[string]emit.RuleExpressibility{}
		for _, it := range res.Expressibility.Items {
			byID[it.RuleID] = it
		}
		if len(byID) != len(rs.Rules) {
			t.Fatalf("expected %d expressibility items, got %d", len(rs.Rules), len(byID))
		}
		// Sub-cases A, B, C must stay unsupported even when referencing job.
		if byID["rep-a"].Status != "unsupported" || byID["rep-a"].Reason != "dynamic_target_label" {
			t.Errorf("rep-a = %+v, want unsupported/dynamic_target_label", byID["rep-a"])
		}
		if byID["rep-b"].Status != "unsupported" || byID["rep-b"].Reason != "datapoint_to_metric_name_replace" {
			t.Errorf("rep-b = %+v, want unsupported/datapoint_to_metric_name_replace", byID["rep-b"])
		}
		if byID["rep-c"].Status != "unsupported" || byID["rep-c"].Reason != "multi_source_replace" {
			t.Errorf("rep-c = %+v, want unsupported/multi_source_replace", byID["rep-c"])
		}
		if byID["rep-f-metric"].Status != "warning" || !strings.Contains(byID["rep-f-metric"].Reason, "replace_empty_value_semantics") {
			t.Errorf("rep-f-metric = %+v, want warning/replace_empty_value_semantics", byID["rep-f-metric"])
		}
		if byID["rep-f-same-attr-empty"].Status != "warning" || !strings.Contains(byID["rep-f-same-attr-empty"].Reason, "missing_attribute_replace") {
			t.Errorf("rep-f-same-attr-empty = %+v, want warning/missing_attribute_replace", byID["rep-f-same-attr-empty"])
		}
		// Subsequent translatable rules after dynamic-target rep-a must receive depends_on_omitted_rule.
		if !strings.Contains(byID["rep-f-diff-attr"].Reason, "depends_on_omitted_rule") {
			t.Errorf("rep-f-diff-attr = %+v, expected depends_on_omitted_rule due to upstream dynamic target rep-a", byID["rep-f-diff-attr"])
		}

		assertNoUnescapedDollar(t, res.Content)
		assertOTelValidate(t, res)
	})

	t.Run("prometheus_resource_label warnings on job and instance", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "ds-job", Kind: rules.KindDropSeries, Enabled: true, Label: "job", Regex: "debug"},
				{ID: "dml-inst", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "up", MatchType: rules.MatchExact, Label: "instance"},
				{ID: "dl-job", Kind: rules.KindDropLabel, Enabled: true, Regex: "job|tmp_.*"},
				{ID: "kl-miss-inst", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|job|env"},
				{ID: "kl-keep-both", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|job|instance"},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		byID := map[string]emit.RuleExpressibility{}
		for _, it := range res.Expressibility.Items {
			byID[it.RuleID] = it
		}
		for _, id := range []string{"ds-job", "dml-inst", "dl-job", "kl-miss-inst"} {
			if byID[id].Status != "warning" || byID[id].Reason != "prometheus_resource_label" {
				t.Errorf("%s = %+v, want warning/prometheus_resource_label", id, byID[id])
			}
		}
		if byID["kl-keep-both"].Status != "exact" || byID["kl-keep-both"].Reason != "exact" {
			t.Errorf("kl-keep-both = %+v, want exact/exact", byID["kl-keep-both"])
		}
		assertOTelValidate(t, res)
	})

	t.Run("empty and disabled rulesets emit valid no-op filter processor", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "off", Kind: rules.KindDropMetric, Enabled: false, Metric: "m", MatchType: rules.MatchExact},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		if !slices.Equal(res.ProcessorNames, []string{"filter/cardiscope"}) {
			t.Fatalf("ProcessorNames = %v, want [filter/cardiscope]", res.ProcessorNames)
		}
		if res.Expressibility.Items == nil || len(res.Expressibility.Items) != 0 {
			t.Fatalf("Expressibility.Items = %#v, want non-nil empty slice", res.Expressibility.Items)
		}
		if !strings.Contains(res.Content, "metric_conditions: []\n") {
			t.Fatalf("expected metric_conditions: [], got:\n%s", res.Content)
		}
		assertOTelValidate(t, res)
	})

	t.Run("500-entry keep_metrics compiles and validates in otelcol-contrib", func(t *testing.T) {
		names := make([]string, 500)
		for i := range names {
			names[i] = fmt.Sprintf("app_service_metric_%03d_total", i)
		}
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "km-500", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: names},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel 500 keep_metrics failed: %v", err)
		}
		assertOTelValidate(t, res)
	})

	t.Run("hoisting barrier prevents hoisting filter across omitted rule mutating same label", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "t1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "up", MatchType: rules.MatchExact, Label: "pod"},
				{ID: "o1", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"a", "b"}, Regex: "(.*)", TargetLabel: "env", Replacement: strPtr("$1")},
				{ID: "f1", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dev"},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		// f1 must NOT be hoisted before t1 because o1 mutates env.
		wantProcs := []string{"transform/cardiscope", "filter/cardiscope"}
		if !slices.Equal(res.ProcessorNames, wantProcs) {
			t.Fatalf("ProcessorNames = %v, want %v (hoisting barrier violated)\n%s", res.ProcessorNames, wantProcs, res.Content)
		}
		if !strings.Contains(res.Content, "# WARNING: depends on omitted rule 2\n") {
			t.Errorf("expected inline warning for omitted rule 2:\n%s", res.Content)
		}
		assertOTelValidate(t, res)
	})
}

func TestEmitOTelAdversarialEscapingAndValidation(t *testing.T) {
	t.Run("adversarial escaping passes otelcol-contrib validate without confmap expansion", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "adv1", Kind: rules.KindDropMetric, Enabled: true, Comment: "Line1\r\nLine2\x00\x7f 'quoted'", Metric: `metric.${env:SECRET}.${file:/etc/passwd}.C:\'\"`, MatchType: rules.MatchExact},
				{ID: "adv2", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: `app_${env:TOKEN}`, MatchType: rules.MatchPrefix, Label: `lbl_${file:/etc/passwd}_$$1_'`},
				{ID: "adv3", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{`src_${env:SECRET}`}, Regex: `C:\\([^']+)`, TargetLabel: `dst_${env:OTHER}`, Replacement: strPtr(`$$1-${env:SECRET}`)},
				{ID: "adv4", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"path"}, Regex: `(.*)`, TargetLabel: "escaped_lit", Replacement: strPtr(`$$1`)},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		assertNoUnescapedDollar(t, res.Content)
		for i := 0; i < len(res.Content); i++ {
			c := res.Content[i]
			if c != '\n' && (c < 0x20 || c == 0x7f) {
				t.Fatalf("emitted YAML contains raw control byte 0x%02x at offset %d", c, i)
			}
		}
		assertOTelValidate(t, res)
	})

	t.Run("Unicode line breaks in comments cannot break out of YAML comments", func(t *testing.T) {
		// U+0085 (NEL), U+2028 (Line Separator), and U+2029 (Paragraph Separator)
		// are treated as line breaks by YAML. Injecting invalid OTTL after them
		// proves otelcol-contrib validate fails if any line break survives, and
		// passes once they stay inside the single comment line.
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:        "uc1",
					Kind:      rules.KindDropMetric,
					Enabled:   true,
					Comment:   "safe\u0085          - 'not_valid_ottl((('\u2028          - 'bad2((('\u2029          - 'bad3((('",
					Metric:    "debug_metric",
					MatchType: rules.MatchExact,
				},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		for _, r := range res.Content {
			if r != '\n' && (unicode.IsControl(r) || r == '\u0085' || r == '\u2028' || r == '\u2029') {
				t.Fatalf("emitted YAML contains forbidden control/line-break rune U+%04X:\n%q", r, res.Content)
			}
		}
		assertNoUnescapedDollar(t, res.Content)
		assertOTelValidate(t, res)
	})

	t.Run("invalid OTelOptions return ErrInvalidOptions", func(t *testing.T) {
		validRS := rules.RuleSet{SchemaVersion: 1}
		badNames := []string{
			"1starts_with_digit",
			"_leading_underscore",
			"has space",
			"has/slash",
			"has:colon",
			"has\nnewline",
			strings.Repeat("a", 65),
		}
		for _, name := range badNames {
			_, err := emit.EmitOTel(validRS, emit.OTelOptions{ProcessorName: name})
			if !errors.Is(err, emit.ErrInvalidOptions) {
				t.Errorf("ProcessorName %q: expected ErrInvalidOptions, got %v", name, err)
			}
		}
	})

	t.Run("invalid RuleSet returns rules.ValidationError", func(t *testing.T) {
		_, err := emit.EmitOTel(rules.RuleSet{SchemaVersion: 99}, emit.OTelOptions{})
		var valErr *rules.ValidationError
		if !errors.As(err, &valErr) {
			t.Fatalf("expected *rules.ValidationError, got %T: %v", err, err)
		}
	})
}

func TestEmitOTelJoinedDropSeriesOmitted(t *testing.T) {
	sep := ";"

	t.Run("alone", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:           "ds-joined",
					Kind:         rules.KindDropSeries,
					Enabled:      true,
					Comment:      "Drop series across joined source labels",
					SourceLabels: []string{"__name__", "env"},
					Separator:    &sep,
					Regex:        "http_requests_total;dev",
				},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		if !slices.Equal(res.ProcessorNames, []string{"filter/cardiscope"}) {
			t.Errorf("ProcessorNames = %v, want [filter/cardiscope]", res.ProcessorNames)
		}
		if !strings.Contains(res.Content, "metric_conditions: []\n") {
			t.Errorf("expected no-op filter processor with metric_conditions: [], got:\n%s", res.Content)
		}
		if strings.Contains(res.Content, "metric_statements:") {
			t.Errorf("joined drop_series must not emit metric_statements:\n%s", res.Content)
		}
		if len(res.Expressibility.Items) != 1 {
			t.Fatalf("Expressibility.Items len = %d, want 1", len(res.Expressibility.Items))
		}
		if got := res.Expressibility.Items[0]; got.RuleID != "ds-joined" || got.Status != "unsupported" || got.Reason != "multi_source_filter" {
			t.Errorf("ds-joined expressibility = %+v, want unsupported/multi_source_filter", got)
		}
		assertNoUnescapedDollar(t, res.Content)
		assertOTelValidate(t, res)
	})

	t.Run("mixed_with_transform", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:           "ds-joined",
					Kind:         rules.KindDropSeries,
					Enabled:      true,
					Comment:      "Drop series across joined source labels",
					SourceLabels: []string{"__name__", "env"},
					Separator:    &sep,
					Regex:        "http_requests_total;dev",
				},
				{
					ID:           "rep-env",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"env"},
					Regex:        "staging-(.*)",
					TargetLabel:  "env",
					Replacement:  strPtr("$1"),
				},
				{
					ID:        "dml-pod",
					Kind:      rules.KindDropMetricLabel,
					Enabled:   true,
					Metric:    "http_requests_total",
					MatchType: rules.MatchExact,
					Label:     "pod",
				},
			},
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed: %v", err)
		}
		wantProcs := []string{"transform/cardiscope"}
		if !slices.Equal(res.ProcessorNames, wantProcs) {
			t.Errorf("ProcessorNames = %v, want %v\n%s", res.ProcessorNames, wantProcs, res.Content)
		}
		if strings.Contains(res.Content, "filter/") {
			t.Errorf("joined drop_series must be omitted from processors:\n%s", res.Content)
		}
		if strings.Contains(res.Content, "WARNING: depends on omitted rule") {
			t.Errorf("omitted joined drop_series must not emit dependency warnings on later rules:\n%s", res.Content)
		}
		byID := make(map[string]emit.RuleExpressibility, len(res.Expressibility.Items))
		for _, it := range res.Expressibility.Items {
			byID[it.RuleID] = it
		}
		if got := byID["ds-joined"]; got.Status != "unsupported" || got.Reason != "multi_source_filter" {
			t.Errorf("ds-joined = %+v, want unsupported/multi_source_filter", got)
		}
		for _, id := range []string{"rep-env", "dml-pod"} {
			if got := byID[id]; got.Status != "exact" || got.Reason != "exact" {
				t.Errorf("%s = %+v, want exact/exact (no false dependency warning)", id, got)
			}
		}
		assertNoUnescapedDollar(t, res.Content)
		assertOTelValidate(t, res)
	})
}

func FuzzEmitOTel(f *testing.F) {
	f.Add("metric_a", "label_a", "val_.*", "$1", "comment line")
	f.Add(`${env:SECRET}`, `${file:/etc/passwd}`, `C:\\.*`, `$$1`, "bad\r\n\x00comment")
	f.Add("métrique.café+1", "k8s.pod.$name/日本語", "a'b\"c", "'\"$1$$", "quote'test")

	f.Fuzz(func(t *testing.T, metric, label, regex, repl, comment string) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "f1", Kind: rules.KindDropMetric, Enabled: true, Comment: comment, Metric: metric, MatchType: rules.MatchExact},
				{ID: "f2", Kind: rules.KindDropMetricLabel, Enabled: true, Comment: comment, Metric: metric, MatchType: rules.MatchPrefix, Label: label},
				{ID: "f3", Kind: rules.KindReplace, Enabled: true, Comment: comment, SourceLabels: []string{label}, Regex: regex, TargetLabel: label, Replacement: strPtr(repl)},
			},
		}
		if errs := rules.Validate(rs); len(errs) > 0 {
			return
		}
		res, err := emit.EmitOTel(rs, emit.OTelOptions{})
		if err != nil {
			t.Fatalf("EmitOTel failed on validated RuleSet: %v", err)
		}
		for _, r := range res.Content {
			if r != '\n' && (unicode.IsControl(r) || r == '\u0085' || r == '\u2028' || r == '\u2029') {
				t.Fatalf("raw control/line-break rune U+%04X in OTel YAML output", r)
			}
		}
		assertNoUnescapedDollar(t, res.Content)
	})
}
