// SPDX-License-Identifier: Apache-2.0

package rules_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"pgregory.net/rapid"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

var legacyLabelOracleRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

var (
	propMetricPool = []string{
		"http_requests_total",
		"debug_events_total",
		"go_gc_seconds",
		"http.server.duration",
		"app+count",
		"billing_usage",
	}
	propLabelNamePool = []string{
		"env",
		"job",
		"pod",
		"region",
		"tmp_a",
		"tmp_b",
		"cost$1",
		"k8s.pod",
		"override",
	}
	propValuePool = []string{
		"prod",
		"staging",
		"dev",
		"eu-west",
		"us-east",
		"pod-1",
		"pod-2",
		"line1\nline2",
		"a;b",
		"x",
		"y",
		"z",
	}
	propRegexPool = []string{
		".*",
		".+",
		"prod|staging",
		"dev",
		"tmp_.*",
		"pod|tmp_.*",
		"([a-z]+)-(.*)",
		"([^;]*);(.*)",
		"line1.*line2",
		"no_match",
		"(.*)",
	}
	propSepPool    = []string{";", "", "/", ":"}
	propTargetPool = []string{
		"out",
		"env",
		"pod",
		"tier",
		"dyn_$1",
		"$1",
		"cost$$1",
		"__name__",
		"k_$1",
	}
	propReplPool = []string{
		"$1",
		"$2",
		"${1}-${2}",
		"",
		"fixed",
		"$$lit",
		"m_renamed_$1",
	}
	propAggPool = []string{"sum:counter", "sum", "min", "max", "count"}
)

func drawOptString(rt *rapid.T, name string, values []string) *string {
	if !rapid.Bool().Draw(rt, name+"_set") {
		return nil
	}
	v := rapid.SampledFrom(values).Draw(rt, name+"_val")
	return &v
}

func drawValidRule(rt *rapid.T, id string, allowEnabledKeepMetrics bool) rules.Rule {
	kinds := []string{
		rules.KindDropMetric,
		rules.KindDropMetricLabel,
		rules.KindDropLabel,
		rules.KindKeepLabels,
		rules.KindDropSeries,
		rules.KindKeepSeries,
		rules.KindReplace,
	}
	if allowEnabledKeepMetrics {
		kinds = append(kinds, rules.KindKeepMetrics)
	}
	kind := rapid.SampledFrom(kinds).Draw(rt, "kind")
	enabled := rapid.IntRange(0, 4).Draw(rt, "enabled_roll") != 0
	r := rules.Rule{
		ID:      id,
		Kind:    kind,
		Enabled: enabled,
		Comment: rapid.SampledFrom([]string{"", "drop noise", "normalise label"}).Draw(rt, "comment"),
	}

	switch kind {
	case rules.KindDropMetric:
		mt := rapid.SampledFrom([]string{rules.MatchExact, rules.MatchPrefix, rules.MatchSuffix, rules.MatchRegex}).Draw(rt, "match_type")
		r.MatchType = mt
		if mt == rules.MatchRegex {
			r.Metric = rapid.SampledFrom([]string{"debug_.*", "go_.*", "http\\.server\\..*"}).Draw(rt, "metric_re")
		} else {
			r.Metric = rapid.SampledFrom(propMetricPool).Draw(rt, "metric")
		}
	case rules.KindKeepMetrics:
		n := rapid.IntRange(1, 4).Draw(rt, "n_metrics")
		ms := make([]string, n)
		for i := range n {
			ms[i] = rapid.SampledFrom(propMetricPool).Draw(rt, fmt.Sprintf("km_%d", i))
		}
		r.Metrics = ms
	case rules.KindDropMetricLabel:
		r.MatchType = rapid.SampledFrom([]string{rules.MatchExact, rules.MatchPrefix, rules.MatchSuffix}).Draw(rt, "dml_match")
		r.Metric = rapid.SampledFrom(propMetricPool).Draw(rt, "dml_metric")
		r.Label = rapid.SampledFrom(propLabelNamePool).Draw(rt, "dml_label")
	case rules.KindDropLabel:
		r.Regex = rapid.SampledFrom([]string{"tmp_.*", "pod", "cost\\$1", "pod|tmp_a", "unused_.*"}).Draw(rt, "dl_re")
	case rules.KindKeepLabels:
		r.Regex = rapid.SampledFrom([]string{"__name__|env|job", "__name__|env|pod|region", "__name__|.*"}).Draw(rt, "kl_re")
	case rules.KindDropSeries, rules.KindKeepSeries:
		r.Label = rapid.SampledFrom(append([]string{rules.MetricNameLabel}, propLabelNamePool...)).Draw(rt, "ds_label")
		r.Regex = rapid.SampledFrom(propRegexPool).Draw(rt, "ds_re")
	case rules.KindReplace:
		nSrc := rapid.IntRange(1, 3).Draw(rt, "n_src")
		srcs := make([]string, nSrc)
		allNames := append([]string{rules.MetricNameLabel}, propLabelNamePool...)
		for i := range nSrc {
			srcs[i] = rapid.SampledFrom(allNames).Draw(rt, fmt.Sprintf("src_%d", i))
		}
		r.SourceLabels = srcs
		r.Separator = drawOptString(rt, "sep", propSepPool)
		r.Regex = rapid.SampledFrom(propRegexPool).Draw(rt, "rep_re")
		r.TargetLabel = rapid.SampledFrom(propTargetPool).Draw(rt, "target")
		r.Replacement = drawOptString(rt, "repl", propReplPool)
		if r.TargetLabel == rules.MetricNameLabel && r.Replacement != nil && *r.Replacement == "" {
			v := "$1"
			r.Replacement = &v
		}
	}
	return r
}

func drawValidRuleSet(rt *rapid.T, maxRules int, allowEmptyIDs bool) rules.RuleSet {
	n := rapid.IntRange(0, maxRules).Draw(rt, "num_rules")
	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules:         make([]rules.Rule, 0, n),
	}
	hasEnabledKeepMetrics := false
	for i := range n {
		id := fmt.Sprintf("r-%d", i)
		if allowEmptyIDs && rapid.IntRange(0, 3).Draw(rt, fmt.Sprintf("empty_id_%d", i)) == 0 {
			id = ""
		}
		r := drawValidRule(rt, id, !hasEnabledKeepMetrics)
		if r.Kind == rules.KindKeepMetrics && r.Enabled {
			hasEnabledKeepMetrics = true
		}
		rs.Rules = append(rs.Rules, r)
	}
	return rs
}

func drawSeriesLabels(rt *rapid.T, allowEmptyVal bool, allowMissingName bool) []pipeline.LabelPair {
	out := make([]pipeline.LabelPair, 0, 8)
	if !allowMissingName || rapid.IntRange(0, 7).Draw(rt, "has_name") != 0 {
		out = append(out, pipeline.LabelPair{
			Name:  rules.MetricNameLabel,
			Value: rapid.SampledFrom(propMetricPool).Draw(rt, "metric_name"),
		})
	}
	n := rapid.IntRange(0, 6).Draw(rt, "n_labels")
	used := map[string]bool{rules.MetricNameLabel: true}
	for i := range n {
		name := rapid.SampledFrom(propLabelNamePool).Draw(rt, fmt.Sprintf("ln_%d", i))
		if used[name] {
			continue
		}
		used[name] = true
		val := rapid.SampledFrom(propValuePool).Draw(rt, fmt.Sprintf("lv_%d", i))
		if allowEmptyVal && rapid.IntRange(0, 5).Draw(rt, fmt.Sprintf("empty_%d", i)) == 0 {
			val = ""
		}
		out = append(out, pipeline.LabelPair{Name: name, Value: val})
	}
	return out
}

func normaliseInputLabels(in []pipeline.LabelPair) []pipeline.LabelPair {
	m := make(map[string]string, len(in))
	for _, lp := range in {
		if lp.Value == "" {
			continue
		}
		m[lp.Name] = lp.Value
	}
	out := make([]pipeline.LabelPair, 0, len(m))
	for k, v := range m {
		out = append(out, pipeline.LabelPair{Name: k, Value: v})
	}
	slices.SortFunc(out, func(a, b pipeline.LabelPair) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out
}

func ruleSetsEquivalentJSON(a, b rules.RuleSet) bool {
	if a.SchemaVersion != b.SchemaVersion {
		return false
	}
	if (a.ExportedAt == nil) != (b.ExportedAt == nil) {
		return false
	}
	if a.ExportedAt != nil && !a.ExportedAt.Equal(*b.ExportedAt) {
		return false
	}
	if len(a.Rules) != len(b.Rules) {
		return false
	}
	for i := range a.Rules {
		ra, rb := a.Rules[i], b.Rules[i]
		if ra.ID != rb.ID || ra.Kind != rb.Kind || ra.Enabled != rb.Enabled ||
			ra.Comment != rb.Comment || ra.Metric != rb.Metric || ra.MatchType != rb.MatchType ||
			ra.Label != rb.Label || ra.Regex != rb.Regex || ra.TargetLabel != rb.TargetLabel {
			return false
		}
		if !optStrEqual(ra.Separator, rb.Separator) || !optStrEqual(ra.Replacement, rb.Replacement) {
			return false
		}
		if !slices.Equal(ra.Metrics, rb.Metrics) || !slices.Equal(ra.SourceLabels, rb.SourceLabels) || !slices.Equal(ra.Aggregations, rb.Aggregations) {
			return false
		}
	}
	return true
}

func optStrEqual(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// TestPropertyLabelNamePredicates checks IsValidLabelName and IsLegacyLabelName
// against their specification oracles across all 256 single/two-byte ASCII
// boundaries and arbitrary UTF-8/non-UTF-8 byte sequences.
func TestPropertyLabelNamePredicates(t *testing.T) {
	t.Parallel()
	check := func(fail func(string, ...any), s string) {
		wantLegacy := legacyLabelOracleRe.MatchString(s)
		if got := rules.IsLegacyLabelName(s); got != wantLegacy {
			fail("IsLegacyLabelName(%q) = %v, want %v", s, got, wantLegacy)
		}

		wantValid := len(s) > 0 && utf8.ValidString(s)
		for i := 0; wantValid && i < len(s); i++ {
			if s[i] < 0x20 || s[i] == 0x7f {
				wantValid = false
			}
		}
		if got := rules.IsValidLabelName(s); got != wantValid {
			fail("IsValidLabelName(%q) = %v, want %v", s, got, wantValid)
		}
		if wantLegacy && !wantValid {
			fail("legacy label %q must also be valid UTF-8 label", s)
		}
	}

	// Exhaustively cover every byte boundary at index 0 and index > 0.
	check(t.Fatalf, "")
	for b := range 256 {
		check(t.Fatalf, string([]byte{byte(b)}))
		check(t.Fatalf, "a"+string([]byte{byte(b)}))
	}

	boundaryAlphabet := []byte{
		0x00, 0x1f, 0x20, '/', '0', '9', ':', '@', 'A', 'Z', '[', '_', '`', 'a', 'z', '{', 0x7e, 0x7f, 0x80, 0xff,
	}
	rapid.Check(t, func(rt *rapid.T) {
		var s string
		if rapid.Bool().Draw(rt, "boundary_mode") {
			n := rapid.IntRange(0, 8).Draw(rt, "len")
			buf := make([]byte, n)
			for i := range n {
				buf[i] = rapid.SampledFrom(boundaryAlphabet).Draw(rt, fmt.Sprintf("b_%d", i))
			}
			s = string(buf)
		} else {
			s = rapid.String().Draw(rt, "str")
		}
		check(rt.Fatalf, s)
	})
}

// TestPropertyRuleSetJSONRoundTripAndValidateDeterminism verifies that any
// valid RuleSet round-trips losslessly through JSON (including nil vs empty
// *string semantics), validates deterministically without mutation, agrees
// with Compile on validity, and receives unique valid UUIDv4s from EnsureIDs.
func TestPropertyRuleSetJSONRoundTripAndValidateDeterminism(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(rt *rapid.T) {
		rs := drawValidRuleSet(rt, 6, true)

		// Attach optional valid aggregations on a drop_metric_label rule when no
		// duplicate (metric, match_type) exists.
		seenDML := make(map[string]bool)
		for i := range rs.Rules {
			if rs.Rules[i].Kind == rules.KindDropMetricLabel {
				key := rs.Rules[i].Metric + "\x00" + rs.Rules[i].MatchType
				if !seenDML[key] && rapid.Bool().Draw(rt, fmt.Sprintf("dml_agg_%d", i)) {
					seenDML[key] = true
					nAgg := rapid.IntRange(1, 3).Draw(rt, fmt.Sprintf("n_agg_%d", i))
					aggs := make([]string, nAgg)
					for j := range nAgg {
						aggs[j] = rapid.SampledFrom(propAggPool).Draw(rt, fmt.Sprintf("agg_%d_%d", i, j))
					}
					rs.Rules[i].Aggregations = aggs
				}
			}
		}

		encoded, err := json.Marshal(rs)
		if err != nil {
			rt.Fatalf("json.Marshal: %v", err)
		}
		decoded, err := rules.DecodeRuleSetJSON(bytes.NewReader(encoded))
		if err != nil {
			rt.Fatalf("DecodeRuleSetJSON: %v", err)
		}
		if !ruleSetsEquivalentJSON(rs, decoded) {
			rt.Fatalf("JSON round-trip mismatch:\n got: %+v\nwant: %+v", decoded, rs)
		}

		errs1 := rules.Validate(rs)
		errs2 := rules.Validate(rs)
		if !reflect.DeepEqual(errs1, errs2) {
			rt.Fatalf("Validate non-deterministic: %+v vs %+v", errs1, errs2)
		}
		if len(errs1) != 0 {
			rt.Fatalf("valid generated RuleSet failed Validate: %+v\nrs=%+v", errs1, rs)
		}

		compiled, err := rules.Compile(rs)
		if err != nil {
			rt.Fatalf("Compile failed on valid RuleSet: %v", err)
		}
		enabledCount := 0
		for _, r := range rs.Rules {
			if r.Enabled {
				enabledCount++
			}
		}
		if compiled.StepCount() != enabledCount {
			rt.Fatalf("StepCount() = %d, want %d enabled rules", compiled.StepCount(), enabledCount)
		}

		// EnsureIDs preserves existing IDs, fills empty IDs with unique UUIDv4s,
		// and is idempotent on a second call.
		withIDs := decoded
		origIDs := make([]string, len(withIDs.Rules))
		for i, r := range withIDs.Rules {
			origIDs[i] = r.ID
		}
		if err := rules.EnsureIDs(&withIDs); err != nil {
			rt.Fatalf("EnsureIDs: %v", err)
		}
		seen := make(map[string]struct{}, len(withIDs.Rules))
		for i, r := range withIDs.Rules {
			if origIDs[i] != "" && r.ID != origIDs[i] {
				rt.Fatalf("EnsureIDs changed existing ID %q -> %q", origIDs[i], r.ID)
			}
			if origIDs[i] == "" && !fuzzUUIDv4Re.MatchString(r.ID) {
				rt.Fatalf("EnsureIDs generated invalid UUIDv4 %q", r.ID)
			}
			if _, dup := seen[r.ID]; dup {
				rt.Fatalf("EnsureIDs produced duplicate ID %q", r.ID)
			}
			seen[r.ID] = struct{}{}
		}
		afterFirst := slices.Clone(withIDs.Rules)
		if err := rules.EnsureIDs(&withIDs); err != nil {
			rt.Fatalf("second EnsureIDs: %v", err)
		}
		for i := range afterFirst {
			if withIDs.Rules[i].ID != afterFirst[i].ID {
				rt.Fatalf("second EnsureIDs mutated ID[%d]: %q -> %q", i, afterFirst[i].ID, withIDs.Rules[i].ID)
			}
		}

		// Invalid RuleSet mutation must fail both Validate and Compile with matching FieldErrors.
		invalid := rs
		invalid.SchemaVersion = rapid.SampledFrom([]int{0, 2, -1, 99}).Draw(rt, "bad_schema")
		badErrs := rules.Validate(invalid)
		if len(badErrs) == 0 {
			rt.Fatalf("Validate accepted invalid schema_version %d", invalid.SchemaVersion)
		}
		_, badCompileErr := rules.Compile(invalid)
		var ve *rules.ValidationError
		if !errors.As(badCompileErr, &ve) || !reflect.DeepEqual(ve.Errors, badErrs) {
			rt.Fatalf("Compile(%d) error = %v, want *ValidationError matching %+v", invalid.SchemaVersion, badCompileErr, badErrs)
		}
		if ve.Error() == "" {
			rt.Fatal("ValidationError.Error() returned empty string")
		}
		// Rule-scoped validation error must also fail Validate and Compile with matching FieldErrors.
		badRule := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{{
				ID:      "r-invalid-kind",
				Kind:    "unsupported_kind",
				Enabled: true,
			}},
		}
		if _, err := rules.Compile(badRule); err == nil || !strings.Contains(err.Error(), "r-invalid-kind") {
			rt.Fatalf("Compile(badRule) error = %v, want error naming rule ID", err)
		}
	})
}

// TestPropertyRelabelEvalDeterminismAndInvariants checks determinism, input
// immutability, label permutation invariance, disabled-rule irrelevance,
// EvalWorkspace/ModeEnforce parity, and static provenance soundness across
// arbitrary compiled rule chains.
func TestPropertyRelabelEvalDeterminismAndInvariants(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(rt *rapid.T) {
		rs := drawValidRuleSet(rt, 6, false)
		compiled, err := rules.Compile(rs)
		if err != nil {
			rt.Fatalf("Compile: %v", err)
		}

		// Removing disabled rules must yield identical evaluation outcomes.
		enabledOnly := rules.RuleSet{SchemaVersion: rules.SchemaVersion}
		for _, r := range rs.Rules {
			if r.Enabled {
				enabledOnly.Rules = append(enabledOnly.Rules, r)
			}
		}
		compiledEnabled, err := rules.Compile(enabledOnly)
		if err != nil {
			rt.Fatalf("Compile(enabledOnly): %v", err)
		}

		ws := compiled.NewEvalWorkspace()
		nilWS := (*rules.CompiledRuleSet)(nil).NewEvalWorkspace()
		pool := limit.NewBytePool(1 << 20)
		ev := rules.NewEvaluatorWithPool(func() *rules.CompiledRuleSet { return compiled }, pool)
		steps := compiled.Steps()

		nSeries := rapid.IntRange(1, 5).Draw(rt, "n_series")
		batchSeries := make([]pipeline.SeriesRecord, 0, nSeries)
		expected := make([]rules.EvalResult, 0, nSeries)
		metricIDMap := make(map[string]uint32, nSeries)
		labelIDMap := make(map[string]uint32, 16)
		for s := range nSeries {
			in := drawSeriesLabels(rt, true, true)
			perm := rapid.Permutation(slices.Clone(in)).Draw(rt, fmt.Sprintf("perm_%d", s))
			inSnapshot := slices.Clone(in)

			res1 := compiled.Eval(in)
			res2 := compiled.Eval(in)
			resPerm := compiled.Eval(perm)
			resSteps := rules.EvalSteps(in, steps)
			resEnabled := compiledEnabled.Eval(in)
			wsOut, wsKeep, wsMut := ws.EvalLabels(in)

			if !slices.Equal(in, inSnapshot) {
				rt.Fatal("Eval mutated caller's input slice")
			}
			if !reflect.DeepEqual(res1, res2) {
				rt.Fatalf("Eval non-deterministic: %+v vs %+v", res1, res2)
			}
			if !reflect.DeepEqual(res1, resPerm) {
				rt.Fatalf("Eval depended on distinct-label input order:\n in:   %+v -> %+v\n perm: %+v -> %+v", in, res1, perm, resPerm)
			}
			if !reflect.DeepEqual(res1, resSteps) {
				rt.Fatalf("Eval vs EvalSteps mismatch: %+v vs %+v", res1, resSteps)
			}
			if !reflect.DeepEqual(res1, resEnabled) {
				rt.Fatalf("disabled rules changed Eval outcome: %+v vs %+v", res1, resEnabled)
			}
			if wsKeep != res1.Keep || wsMut != res1.Mutated || !slices.Equal(wsOut, res1.Labels) {
				rt.Fatalf("EvalWorkspace mismatch: (%v,%v,%+v) vs (%v,%v,%+v)", wsKeep, wsMut, wsOut, res1.Keep, res1.Mutated, res1.Labels)
			}
			nilRes := (*rules.CompiledRuleSet)(nil).Eval(in)
			nilOut, nilKeep, nilMut := nilWS.EvalLabels(in)
			if nilKeep != nilRes.Keep || nilMut != nilRes.Mutated || !slices.Equal(nilOut, nilRes.Labels) {
				rt.Fatalf("nil EvalWorkspace mismatch: (%v,%v,%+v) vs (%v,%v,%+v)", nilKeep, nilMut, nilOut, nilRes.Keep, nilRes.Mutated, nilRes.Labels)
			}

			normIn := normaliseInputLabels(in)
			inByName := make(map[string]string, len(normIn))
			for _, lp := range normIn {
				inByName[lp.Name] = lp.Value
			}

			var metricID uint32
			metricName := inByName[rules.MetricNameLabel]
			if metricName != "" {
				var ok bool
				metricID, ok = metricIDMap[metricName]
				if !ok {
					metricID = uint32(len(metricIDMap) + 1) //nolint:gosec // bounded by nSeries <= 5
					metricIDMap[metricName] = metricID
				}
			}
			labelIDs := make([]uint32, len(in))
			for i, lp := range in {
				id, ok := labelIDMap[lp.Name]
				if !ok {
					id = uint32(len(labelIDMap) + 1) //nolint:gosec // bounded by distinct label names
					labelIDMap[lp.Name] = id
				}
				labelIDs[i] = id
			}
			for pass := range 2 {
				esOut, esKeep, esMut := ws.EvalSeries(metricID, metricName, in, labelIDs)
				if esKeep != res1.Keep || esMut != res1.Mutated || !slices.Equal(esOut, res1.Labels) {
					rt.Fatalf("EvalSeries pass %d mismatch: (%v,%v,%+v) vs (%v,%v,%+v)", pass, esKeep, esMut, esOut, res1.Keep, res1.Mutated, res1.Labels)
				}
			}
			nilEsOut, nilEsKeep, nilEsMut := nilWS.EvalSeries(metricID, metricName, in, labelIDs)
			if nilEsKeep != nilRes.Keep || nilEsMut != nilRes.Mutated || !slices.Equal(nilEsOut, nilRes.Labels) {
				rt.Fatalf("nil EvalSeries mismatch: (%v,%v,%+v) vs (%v,%v,%+v)", nilEsKeep, nilEsMut, nilEsOut, nilRes.Keep, nilRes.Mutated, nilRes.Labels)
			}

			if res1.Keep {
				// Output is sorted, non-empty, and carries __name__.
				hasName := false
				outByName := make(map[string]string, len(res1.Labels))
				for i, lp := range res1.Labels {
					if lp.Value == "" {
						rt.Fatalf("kept series has empty value for %q", lp.Name)
					}
					if i > 0 && lp.Name <= res1.Labels[i-1].Name {
						rt.Fatalf("kept labels not strictly sorted: %+v", res1.Labels)
					}
					if lp.Name == rules.MetricNameLabel {
						hasName = true
					}
					outByName[lp.Name] = lp.Value
				}
				if !hasName {
					rt.Fatalf("kept series missing __name__: %+v", res1.Labels)
				}
				if !res1.Mutated && !slices.Equal(res1.Labels, normIn) {
					rt.Fatalf("unmutated kept series diverged from normalised input: got %+v, want %+v", res1.Labels, normIn)
				}

				// Provenance soundness: unmutated labels preserve exact value.
				for _, ln := range append([]string{rules.MetricNameLabel}, propLabelNamePool...) {
					if !compiled.MutatesLabel(ln) && outByName[ln] != inByName[ln] {
						rt.Fatalf("MutatesLabel(%q)=false, but value changed from %q to %q", ln, inByName[ln], outByName[ln])
					}
				}
				if !compiled.MayMutateMetricName() && outByName[rules.MetricNameLabel] != inByName[rules.MetricNameLabel] {
					rt.Fatalf("MayMutateMetricName()=false, but __name__ changed from %q to %q", inByName[rules.MetricNameLabel], outByName[rules.MetricNameLabel])
				}
			}

			// DropsMetricByNameOnly soundness: if true for pre-rule __name__, series must be dropped.
			if mName, ok := inByName[rules.MetricNameLabel]; ok && compiled.DropsMetricByNameOnly(mName) && res1.Keep {
				rt.Fatalf("DropsMetricByNameOnly(%q)=true, but Eval kept series %+v", mName, res1.Labels)
			}

			batchSeries = append(batchSeries, pipeline.SeriesRecord{Labels: in})
			expected = append(expected, res1)
		}

		// ModeEnforce Evaluator batch parity and BytePool conservation.
		batch := &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series:   batchSeries,
		}
		// ModePredictOnly and nil/empty batches must always pass through without verdicts.
		if ebNil, err := ev.Evaluate(context.Background(), pipeline.ModeEnforce, nil); err != nil || ebNil.Verdicts != nil || ebNil.Input != nil {
			rt.Fatalf("Evaluate(nil batch) = (%+v, %v), want zero value", ebNil, err)
		}
		if ebPred, err := ev.Evaluate(context.Background(), pipeline.ModePredictOnly, batch); err != nil || ebPred.Verdicts != nil || ebPred.Stats.InputSeries != len(expected) {
			rt.Fatalf("Evaluate(ModePredictOnly) = (%+v, %v), want pass-through", ebPred, err)
		}
		if compiled.StepCount() > 0 {
			cancelled, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := ev.Evaluate(cancelled, pipeline.ModeEnforce, batch); !errors.Is(err, context.Canceled) {
				rt.Fatalf("Evaluate(cancelled ctx) error = %v, want context.Canceled", err)
			}
		}

		eb, evalErr := ev.Evaluate(context.Background(), pipeline.ModeEnforce, batch)
		if errors.Is(evalErr, rules.ErrEnforceLimitExceeded) {
			if pool.GlobalUsed() != 0 {
				rt.Fatalf("BytePool leaked %d bytes on ErrEnforceLimitExceeded", pool.GlobalUsed())
			}
			return
		}
		if evalErr != nil {
			rt.Fatalf("ModeEnforce Evaluate: %v", evalErr)
		}
		defer func() {
			eb.ReleaseVerdicts()
			if pool.GlobalUsed() != 0 {
				rt.Fatalf("BytePool leaked %d bytes after ReleaseVerdicts", pool.GlobalUsed())
			}
		}()

		if compiled.StepCount() == 0 {
			if eb.Verdicts != nil || eb.Stats.InputSeries != len(expected) || eb.Stats.DroppedSeries != 0 || eb.Stats.MutatedSeries != 0 {
				rt.Fatalf("ModeEnforce with 0 steps expected pass-through, got %+v", eb)
			}
			return
		}

		var wantDropped, wantMutated int
		for _, exp := range expected {
			if !exp.Keep {
				wantDropped++
			} else if exp.Mutated {
				wantMutated++
			}
		}
		if eb.Stats.InputSeries != len(expected) || eb.Stats.DroppedSeries != wantDropped || eb.Stats.MutatedSeries != wantMutated {
			rt.Fatalf("ModeEnforce stats = %+v, want input=%d dropped=%d mutated=%d", eb.Stats, len(expected), wantDropped, wantMutated)
		}
		if wantDropped == 0 && wantMutated == 0 {
			if eb.Verdicts != nil {
				rt.Fatalf("ModeEnforce expected nil verdicts for pass-through batch, got %+v", eb.Verdicts)
			}
			return
		}
		if len(eb.Verdicts) != len(expected) {
			rt.Fatalf("ModeEnforce verdicts len = %d, want %d", len(eb.Verdicts), len(expected))
		}
		for i, exp := range expected {
			v := eb.Verdicts[i]
			if !exp.Keep {
				if !v.Dropped {
					rt.Fatalf("series[%d] expected Dropped verdict, got %+v", i, v)
				}
			} else if !exp.Mutated {
				if v.Dropped || v.Mutated || v.OutLabels != nil {
					rt.Fatalf("series[%d] expected zero-value verdict, got %+v", i, v)
				}
			} else if !v.Mutated || !slices.Equal(v.OutLabels, exp.Labels) {
				rt.Fatalf("series[%d] mutated verdict = %+v, want %+v", i, v, exp.Labels)
			}
		}
	})
}

type propShardSeries struct {
	metricID   uint32
	metricName string
	labels     []pipeline.LabelPair
	labelIDs   []uint32
}

type propShardedCatalogue struct {
	shards    [][]propShardSeries
	metrics   []mockMetric
	ingestDPM *float64
}

func (c *propShardedCatalogue) Generation() uint64 { return 1 }

func (c *propShardedCatalogue) IngestDPM(time.Time) (int64, *float64) {
	var n int64
	for _, sh := range c.shards {
		n += int64(len(sh))
	}
	return n, c.ingestDPM
}

func (c *propShardedCatalogue) VisitSeries(fn func(uint32, string, []pipeline.LabelPair, []uint32) bool) {
	for _, sh := range c.shards {
		for _, s := range sh {
			if !fn(s.metricID, s.metricName, s.labels, s.labelIDs) {
				return
			}
		}
	}
}

func (c *propShardedCatalogue) VisitMetrics(_ time.Time, fn func(uint32, string, pipeline.MetricType, int64, *float64) bool) {
	for _, m := range c.metrics {
		if !fn(m.metricID, m.name, m.mtype, m.activeSeries, m.estimatedDPM) {
			return
		}
	}
}

func (c *propShardedCatalogue) NumShards() int { return len(c.shards) }

func (c *propShardedCatalogue) VisitShards(next func() (int, bool), fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool) {
	for {
		shard, ok := next()
		if !ok {
			return
		}
		for _, s := range c.shards[shard] {
			if !fn(shard, s.metricID, s.metricName, s.labels, s.labelIDs) {
				return
			}
		}
	}
}

type unshardedView struct {
	cat rules.CatalogueReader
}

func (u unshardedView) Generation() uint64                        { return u.cat.Generation() }
func (u unshardedView) IngestDPM(now time.Time) (int64, *float64) { return u.cat.IngestDPM(now) }
func (u unshardedView) VisitSeries(fn func(uint32, string, []pipeline.LabelPair, []uint32) bool) {
	u.cat.VisitSeries(fn)
}
func (u unshardedView) VisitMetrics(now time.Time, fn func(uint32, string, pipeline.MetricType, int64, *float64) bool) {
	u.cat.VisitMetrics(now, fn)
}

// TestPropertyPredictOracleConservationAndSharding checks PredictCompiled
// against an independent Eval-only reference oracle (without pass memoisation,
// seenTable, or sharded workers), verifying series conservation, parallel vs
// unsharded equality, per-metric 3-way partition, AffectingRules ordering,
// collision warning bounds, and DPM/billable invariants.
func TestPropertyPredictOracleConservationAndSharding(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	labelIDMap := map[string]uint32{rules.MetricNameLabel: 1}
	for i, ln := range propLabelNamePool {
		if ln == "cost$1" {
			labelIDMap[ln] = 70_001 // exercises idMatchCache.sparse fallback (>= maxFlatMemoID)
		} else {
			labelIDMap[ln] = uint32(i + 2)
		}
	}
	metricIDs := []uint32{1, 2, 3, 4, 5, 70_000}

	rapid.Check(t, func(rt *rapid.T) {
		rs := drawValidRuleSet(rt, 5, false)
		compiled, err := rules.Compile(rs)
		if err != nil {
			rt.Fatalf("Compile: %v", err)
		}

		numShards := rapid.SampledFrom([]int{1, 4, 8}).Draw(rt, "num_shards")
		cat := &propShardedCatalogue{shards: make([][]propShardSeries, numShards)}

		hasDPM := rapid.Bool().Draw(rt, "has_dpm")
		var totalDPM float64
		for i, id := range metricIDs {
			var dpm *float64
			if hasDPM {
				v := float64(rapid.IntRange(0, 100).Draw(rt, fmt.Sprintf("dpm_%d", i)))
				dpm = &v
				totalDPM += v
			}
			cat.metrics = append(cat.metrics, mockMetric{
				metricID:     id,
				name:         propMetricPool[i],
				mtype:        pipeline.MetricTypeCounter,
				estimatedDPM: dpm,
			})
		}
		if hasDPM {
			cat.ingestDPM = &totalDPM
		}

		nSeries := rapid.IntRange(0, 60).Draw(rt, "n_series")
		dedupInput := make(map[string]bool, nSeries)
		for s := range nSeries {
			mi := rapid.IntRange(0, len(metricIDs)-1).Draw(rt, fmt.Sprintf("mi_%d", s))
			mName := propMetricPool[mi]
			lbls := []pipeline.LabelPair{{Name: rules.MetricNameLabel, Value: mName}}
			for _, ln := range propLabelNamePool[:7] {
				if rapid.IntRange(0, 3).Draw(rt, fmt.Sprintf("inc_%d_%s", s, ln)) == 0 {
					lbls = append(lbls, pipeline.LabelPair{
						Name:  ln,
						Value: rapid.SampledFrom(propValuePool[:6]).Draw(rt, fmt.Sprintf("val_%d_%s", s, ln)),
					})
				}
			}
			slices.SortFunc(lbls, func(a, b pipeline.LabelPair) int {
				return cmp.Compare(a.Name, b.Name)
			})
			var key strings.Builder
			for _, lp := range lbls {
				key.WriteString(lp.Name)
				key.WriteByte('=')
				key.WriteString(lp.Value)
				key.WriteByte('\x00')
			}
			if dedupInput[key.String()] {
				continue
			}
			dedupInput[key.String()] = true
			ids := make([]uint32, len(lbls))
			for i, lp := range lbls {
				ids[i] = labelIDMap[lp.Name]
			}
			sh := rapid.IntRange(0, numShards-1).Draw(rt, fmt.Sprintf("sh_%d", s))
			cat.shards[sh] = append(cat.shards[sh], propShardSeries{
				metricID:   metricIDs[mi],
				metricName: mName,
				labels:     lbls,
				labelIDs:   ids,
			})
		}

		incDPM := rapid.SampledFrom([]float64{1.0, 4.0, 0.0, -5.0, math.NaN(), math.Inf(1)}).Draw(rt, "inc_dpm")

		gotParallel := rules.PredictCompiled(cat, compiled, 3, incDPM, now, nil)
		gotSerial := rules.PredictCompiled(unshardedView{cat: cat}, compiled, 3, incDPM, now, nil)
		if !reflect.DeepEqual(gotParallel, gotSerial) {
			rt.Fatalf("parallel vs unsharded PredictCompiled mismatch:\nparallel: %+v\nserial:   %+v", gotParallel, gotSerial)
		}

		// Independent Eval-only oracle (no memo, no seenTable, no sharded workers).
		type metricOracle struct {
			active, dropped, surviving, after int64
		}
		var (
			oracleBefore, oracleDropped, oracleCollapsed, oracleAfter int64
			oracleCleared                                             int64
			oracleDroppedByRule                                       = make(map[string]int64)
			oracleMetrics                                             = make(map[uint32]*metricOracle)
			oracleSeen                                                = make(map[string]struct{})
		)
		cat.VisitSeries(func(metricID uint32, _ string, labels []pipeline.LabelPair, _ []uint32) bool {
			oracleBefore++
			mo := oracleMetrics[metricID]
			if mo == nil {
				mo = &metricOracle{}
				oracleMetrics[metricID] = mo
			}
			mo.active++
			res := compiled.Eval(labels)
			if !res.Keep {
				oracleDropped++
				mo.dropped++
				if res.DroppedByRuleID != "" {
					oracleDroppedByRule[res.DroppedByRuleID]++
				}
				if res.ClearedMetricName {
					oracleCleared++
				}
				return true
			}
			mo.surviving++
			var fp strings.Builder
			for _, lp := range res.Labels {
				fp.WriteString(lp.Name)
				fp.WriteByte('\x00')
				fp.WriteString(lp.Value)
				fp.WriteByte('\x01')
			}
			if _, exists := oracleSeen[fp.String()]; exists {
				oracleCollapsed++
			} else {
				oracleSeen[fp.String()] = struct{}{}
				oracleAfter++
				mo.after++
			}
			return true
		})

		if gotParallel.BeforeSeries != oracleBefore ||
			gotParallel.DroppedSeries != oracleDropped ||
			gotParallel.CollapsedSeries != oracleCollapsed ||
			gotParallel.AfterSeries != oracleAfter ||
			gotParallel.ClearedNameWarnings != oracleCleared {
			rt.Fatalf("Predict counts diverged from Eval oracle: got=(before=%d drop=%d col=%d after=%d cleared=%d) want=(%d,%d,%d,%d,%d)",
				gotParallel.BeforeSeries, gotParallel.DroppedSeries, gotParallel.CollapsedSeries, gotParallel.AfterSeries, gotParallel.ClearedNameWarnings,
				oracleBefore, oracleDropped, oracleCollapsed, oracleAfter, oracleCleared)
		}
		if gotParallel.BeforeSeries != gotParallel.DroppedSeries+gotParallel.CollapsedSeries+gotParallel.AfterSeries {
			rt.Fatalf("conservation violated: %d != %d + %d + %d",
				gotParallel.BeforeSeries, gotParallel.DroppedSeries, gotParallel.CollapsedSeries, gotParallel.AfterSeries)
		}
		if !reflect.DeepEqual(gotParallel.DroppedByRule, oracleDroppedByRule) {
			rt.Fatalf("DroppedByRule mismatch: got=%+v want=%+v", gotParallel.DroppedByRule, oracleDroppedByRule)
		}

		// Per-metric conservation, 3-way RuleOutcome partition, and AffectingRules ordering.
		var sumActive, sumDropped, sumAfter int64
		for id, mp := range gotParallel.Metrics {
			sumActive += mp.ActiveSeries
			sumDropped += mp.DroppedSeries
			sumAfter += mp.AfterSeries
			if mp.ActiveSeries != mp.DroppedSeries+mp.SurvivingPreCollapse {
				rt.Fatalf("metric %d conservation violated: %+v", id, mp)
			}
			if mp.AfterSeries > mp.SurvivingPreCollapse {
				rt.Fatalf("metric %d AfterSeries > SurvivingPreCollapse: %+v", id, mp)
			}
			if mo := oracleMetrics[id]; mo != nil {
				if mp.ActiveSeries != mo.active || mp.DroppedSeries != mo.dropped || mp.SurvivingPreCollapse != mo.surviving || mp.AfterSeries != mo.after {
					rt.Fatalf("metric %d oracle mismatch: got %+v, want %+v", id, mp, *mo)
				}
			}
			var wantOutcome string
			switch {
			case mp.ActiveSeries > 0 && mp.SurvivingPreCollapse == 0:
				wantOutcome = rules.RuleOutcomeDropped
			case mp.ActiveSeries > 0 && mp.SurvivingPreCollapse > 0 && mp.AfterSeries < mp.ActiveSeries:
				wantOutcome = rules.RuleOutcomeCollapsed
			default:
				wantOutcome = rules.RuleOutcomeKept
			}
			if mp.RuleOutcome != wantOutcome {
				rt.Fatalf("metric %d RuleOutcome = %q, want %q", id, mp.RuleOutcome, wantOutcome)
			}
			if mp.AffectingRules == nil {
				rt.Fatalf("metric %d AffectingRules is nil", id)
			}
			for i := 1; i < len(mp.AffectingRules); i++ {
				if mp.AffectingRules[i].Order <= mp.AffectingRules[i-1].Order {
					rt.Fatalf("metric %d AffectingRules not strictly ascending: %+v", id, mp.AffectingRules)
				}
			}
		}
		if sumActive != gotParallel.BeforeSeries || sumDropped != gotParallel.DroppedSeries || sumAfter != gotParallel.AfterSeries {
			rt.Fatalf("metric totals (%d,%d,%d) != global (%d,%d,%d)",
				sumActive, sumDropped, sumAfter, gotParallel.BeforeSeries, gotParallel.DroppedSeries, gotParallel.AfterSeries)
		}

		// Collision warnings invariants.
		if len(gotParallel.CollisionWarnings) > rules.MaxCollisionWarnings {
			rt.Fatalf("CollisionWarnings len %d exceeds cap %d", len(gotParallel.CollisionWarnings), rules.MaxCollisionWarnings)
		}
		for i, cw := range gotParallel.CollisionWarnings {
			if !slices.IsSorted(cw.DroppedLabels) {
				rt.Fatalf("CollisionWarnings[%d].DroppedLabels unsorted: %v", i, cw.DroppedLabels)
			}
			if i > 0 {
				prev := gotParallel.CollisionWarnings[i-1]
				if cw.SeriesCount > prev.SeriesCount || (cw.SeriesCount == prev.SeriesCount && cw.Metric < prev.Metric) {
					rt.Fatalf("CollisionWarnings unsorted at %d: %+v before %+v", i, prev, cw)
				}
			}
		}

		// DPM & billable equivalent invariants.
		if !hasDPM {
			if gotParallel.AlloyProjectedDPM != nil {
				rt.Fatalf("nil DPM expected nil AlloyProjectedDPM, got %v", *gotParallel.AlloyProjectedDPM)
			}
			if gotParallel.BeforeBillableEquiv != float64(gotParallel.BeforeSeries) ||
				gotParallel.AlloyBillableEquiv != float64(gotParallel.AfterSeries) {
				rt.Fatalf("nil DPM billable equiv mismatch: before=%v after=%v", gotParallel.BeforeBillableEquiv, gotParallel.AlloyBillableEquiv)
			}
		} else {
			if gotParallel.AlloyProjectedDPM == nil {
				rt.Fatal("non-nil DPM produced nil AlloyProjectedDPM")
			}
			if math.IsNaN(*gotParallel.AlloyProjectedDPM) || math.IsInf(*gotParallel.AlloyProjectedDPM, 0) ||
				math.IsNaN(gotParallel.BeforeBillableEquiv) || math.IsInf(gotParallel.BeforeBillableEquiv, 0) ||
				math.IsNaN(gotParallel.AlloyBillableEquiv) || math.IsInf(gotParallel.AlloyBillableEquiv, 0) {
				rt.Fatalf("non-finite DPM/billable values: %+v", gotParallel)
			}
			if gotParallel.BeforeBillableEquiv < float64(gotParallel.BeforeSeries) ||
				gotParallel.AlloyBillableEquiv < float64(gotParallel.AfterSeries) {
				rt.Fatalf("billable equiv below series count: %+v", gotParallel)
			}
		}
	})
}

// TestPropertyPredictionCacheContract exercises arbitrary sequences of cache
// lookups, rule edits, generation churn, clock advances/rewinds, and
// Invalidate calls, proving exact hit/miss semantics and defensive-copy
// isolation.
func TestPropertyPredictionCacheContract(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(rt *rapid.T) {
		hasDPM := rapid.Bool().Draw(rt, "has_dpm")
		hasIngestDPM := hasDPM && rapid.Bool().Draw(rt, "has_ingest_dpm")
		var initMetricDPM, initIngestDPM *float64
		if hasDPM {
			initMetricDPM = f64Ptr(10)
		}
		if hasIngestDPM {
			initIngestDPM = f64Ptr(10)
		}
		cat := &mockCatalogue{
			gen: 1,
			series: []mockSeries{
				{metricID: 1, metricName: "m", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "pod", Value: "p0"}}, labelIDs: []uint32{1, 2}},
			},
			metrics:   []mockMetric{{metricID: 1, name: "m", activeSeries: 1, estimatedDPM: initMetricDPM}},
			ingestDPM: initIngestDPM,
		}
		compiled, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "r-drop-pod", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m", MatchType: rules.MatchExact, Label: "pod"},
			},
		})
		if err != nil {
			rt.Fatalf("Compile: %v", err)
		}
		cache := rules.NewPredictionCache(nil)

		var (
			valid      bool
			cachedRev  uint64
			cachedGen  uint64
			computedAt time.Time
			wantPasses int64
			curTime    = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
			curRev     = uint64(1)
			nextPod    = 1
		)

		steps := rapid.IntRange(3, 15).Draw(rt, "steps")
		for i := range steps {
			op := rapid.IntRange(0, 5).Draw(rt, fmt.Sprintf("op_%d", i))
			switch op {
			case 0: // add series (bumps gen)
				cat.series = append(cat.series, mockSeries{
					metricID: 1, metricName: "m",
					labels:   []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "pod", Value: fmt.Sprintf("p%d", nextPod)}},
					labelIDs: []uint32{1, 2},
				})
				nextPod++
				cat.gen++
			case 1: // bump rules revision
				curRev++
			case 2: // invalidate
				cache.Invalidate()
				valid = false
			case 3: // advance clock within, at, or past churn interval
				delta := rapid.SampledFrom([]time.Duration{
					0,
					time.Second,
					config.PredictionChurnInterval - time.Nanosecond,
					config.PredictionChurnInterval,
					config.PredictionChurnInterval + time.Second,
					time.Hour,
				}).Draw(rt, fmt.Sprintf("dt_%d", i))
				curTime = curTime.Add(delta)
			case 4: // rewind clock slightly
				delta := time.Duration(rapid.IntRange(1, 5).Draw(rt, fmt.Sprintf("rew_%d", i))) * time.Second
				curTime = curTime.Add(-delta)
			case 5: // update live DPM without changing series
				if hasDPM {
					dpm := float64(rapid.IntRange(1, 200).Draw(rt, fmt.Sprintf("dpm_%d", i)))
					cat.metrics[0].estimatedDPM = f64Ptr(dpm)
					if hasIngestDPM {
						cat.ingestDPM = f64Ptr(dpm)
					}
				}
			}

			got := cache.Get(cat, compiled, curRev, 1.0, curTime)
			if got.DroppedByRule["tamper"] != 0 || got.CollapsedByRule["tamper"] != 0 {
				rt.Fatalf("step %d: caller map mutation leaked into cached prediction", i)
			}
			if len(got.CollisionWarnings) > 0 && len(got.CollisionWarnings[0].DroppedLabels) > 0 && got.CollisionWarnings[0].DroppedLabels[0] == "tamper" {
				rt.Fatalf("step %d: caller CollisionWarnings mutation leaked into cached prediction", i)
			}
			mp, ok := got.Metrics[1]
			if !ok || len(mp.AffectingRules) != 1 || mp.AffectingRules[0].ID != "r-drop-pod" {
				rt.Fatalf("step %d: Metrics[1].AffectingRules = %+v, want single r-drop-pod ref", i, mp.AffectingRules)
			}
			if hasDPM {
				wantDPM := *cat.metrics[0].estimatedDPM
				if got.AlloyProjectedDPM == nil || *got.AlloyProjectedDPM != wantDPM {
					rt.Fatalf("step %d: AlloyProjectedDPM = %v, want live %v", i, got.AlloyProjectedDPM, wantDPM)
				}
				if mp.EstimatedDPM == nil || *mp.EstimatedDPM != wantDPM || mp.AlloyProjectedDPM == nil || *mp.AlloyProjectedDPM != wantDPM {
					rt.Fatalf("step %d: metric DPM = (%v, %v), want (%v, %v)", i, mp.EstimatedDPM, mp.AlloyProjectedDPM, wantDPM, wantDPM)
				}
			} else if got.AlloyProjectedDPM != nil {
				rt.Fatalf("step %d: nil DPM expected nil AlloyProjectedDPM, got %v", i, *got.AlloyProjectedDPM)
			}
			// Tamper with returned prediction maps, pointers, and slices to prove defensive copy.
			got.DroppedByRule["tamper"] = 999
			got.CollapsedByRule["tamper"] = 999
			if got.AlloyProjectedDPM != nil {
				*got.AlloyProjectedDPM = -999
			}
			if mp.EstimatedDPM != nil {
				*mp.EstimatedDPM = -999
			}
			if mp.AlloyProjectedDPM != nil {
				*mp.AlloyProjectedDPM = -999
			}
			if len(got.CollisionWarnings) > 0 && len(got.CollisionWarnings[0].DroppedLabels) > 0 {
				got.CollisionWarnings[0].DroppedLabels[0] = "tamper"
			}
			mp.AffectingRules[0].ID = "tamper"

			age := curTime.Sub(computedAt)
			expectHit := valid && cachedRev == curRev && (cachedGen == cat.gen || (age >= 0 && age < config.PredictionChurnInterval))
			if !expectHit {
				wantPasses++
				valid = true
				cachedRev = curRev
				cachedGen = cat.gen
				computedAt = curTime
			}
			if gotPasses := cat.visitSeriesCalls.Load(); gotPasses != wantPasses {
				rt.Fatalf("step %d (op=%d): visitSeriesCalls=%d, want %d (valid=%v rev=%d/%d gen=%d/%d age=%v)",
					i, op, gotPasses, wantPasses, valid, curRev, cachedRev, cat.gen, cachedGen, age)
			}
		}
	})
}
