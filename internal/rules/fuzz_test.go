// SPDX-License-Identifier: Apache-2.0

package rules_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"regexp"
	"slices"
	"testing"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

var fuzzUUIDv4Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func assertWellFormedKeptLabels(t *testing.T, labels []pipeline.LabelPair) {
	t.Helper()
	hasName := false
	for i, lp := range labels {
		if lp.Value == "" {
			t.Fatalf("kept series contains empty label value at index %d: %+v", i, lp)
		}
		if i > 0 && lp.Name <= labels[i-1].Name {
			t.Fatalf("kept series labels not strictly sorted at index %d: %q <= %q", i, lp.Name, labels[i-1].Name)
		}
		if lp.Name == rules.MetricNameLabel {
			hasName = true
		}
	}
	if !hasName {
		t.Fatalf("kept series missing %s: %+v", rules.MetricNameLabel, labels)
	}
}

// FuzzDecodeAndValidateRuleSet feeds arbitrary bytes into DecodeRuleSetJSON,
// Validate, EnsureIDs, Compile, Eval, and EvalWorkspace. It must never panic,
// must round-trip valid JSON faithfully (preserving nil vs empty *string
// fields), must validate deterministically without mutating the input, and
// must produce consistent Compile and Eval outcomes.
// The seed corpus runs in just test; just fuzz runs the target.
func FuzzDecodeAndValidateRuleSet(f *testing.F) {
	seeds := []string{
		`{"schema_version":1,"rules":[]}`,
		`{"schema_version":1,"rules":null}`,
		`{"schema_version":1,"rules":[{"id":"r1","kind":"drop_metric","enabled":true,"metric":"debug_","match_type":"prefix"}]}`,
		`{"schema_version":1,"rules":[{"id":"r2","kind":"keep_metrics","enabled":true,"metrics":["http_requests_total","go.gc+count"]}]}`,
		`{"schema_version":1,"rules":[{"id":"","kind":"drop_metric_label","enabled":true,"metric":"m","match_type":"exact","label":"cost$1","aggregations":["sum","count"]}]}`,
		`{"schema_version":1,"rules":[{"id":"r4","kind":"drop_label","enabled":true,"regex":"tmp_.*"}]}`,
		`{"schema_version":1,"rules":[{"id":"r5","kind":"keep_labels","enabled":true,"regex":"__name__|env|job"}]}`,
		`{"schema_version":1,"rules":[{"id":"r6","kind":"drop_series","enabled":true,"label":"env","regex":"dev"}]}`,
		`{"schema_version":1,"rules":[{"id":"r7","kind":"keep_series","enabled":true,"label":"env","regex":"prod|staging"}]}`,
		`{"schema_version":1,"rules":[{"id":"r8","kind":"replace","enabled":true,"source_labels":["a","b"],"separator":"","regex":"(.*)","target_label":"c","replacement":""}]}`,
		`{"schema_version":1,"rules":[{"id":"r9","kind":"replace","enabled":true,"source_labels":["raw"],"regex":"([a-z]+):([0-9]+)","target_label":"k_$1","replacement":"v_$2"}]}`,
		`{"schema_version":2,"rules":[]}`,
		`{"schema_version":1,"rules":[],"unknown":true}`,
		`{"schema_version":1,"rules":[]} {"trailing":1}`,
		`{"schema_version":1,"rules":[{"id":"bad","kind":"drop_label","enabled":true,"regex":"__name__"}]}`,
		`not json at all`,
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}

	probeSeries := [][]pipeline.LabelPair{
		{
			{Name: "__name__", Value: "http_requests_total"},
			{Name: "a", Value: "foo"},
			{Name: "b", Value: "bar"},
			{Name: "env", Value: "prod"},
			{Name: "job", Value: "api"},
			{Name: "raw", Value: "tier:42"},
			{Name: "tmp_x", Value: "1"},
		},
		{
			{Name: "__name__", Value: "debug_events"},
			{Name: "cost$1", Value: "100"},
			{Name: "env", Value: "dev"},
		},
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > config.MaxRulesBodyBytes {
			return
		}
		rs, err := rules.DecodeRuleSetJSON(bytes.NewReader(data))
		if err != nil {
			return
		}
		if rs.Rules == nil {
			t.Fatal("DecodeRuleSetJSON returned nil Rules slice on success")
		}

		// JSON round-trip preserves structure including *string nil vs empty.
		encoded, err := json.Marshal(rs)
		if err != nil {
			t.Fatalf("json.Marshal decoded RuleSet: %v", err)
		}
		rsRoundTrip, err := rules.DecodeRuleSetJSON(bytes.NewReader(encoded))
		if err != nil {
			t.Fatalf("DecodeRuleSetJSON round-trip: %v", err)
		}
		if !ruleSetsEquivalentJSON(rsRoundTrip, rs) {
			t.Fatalf("RuleSet JSON round-trip diverged:\n got: %+v\nwant: %+v", rsRoundTrip, rs)
		}

		// Validate is deterministic and pure.
		errs1 := rules.Validate(rs)
		errs2 := rules.Validate(rs)
		if !reflect.DeepEqual(errs1, errs2) {
			t.Fatalf("Validate non-deterministic:\nfirst:  %+v\nsecond: %+v", errs1, errs2)
		}

		compiled, compileErr := rules.Compile(rs)
		if len(errs1) > 0 {
			var ve *rules.ValidationError
			if !errors.As(compileErr, &ve) || !reflect.DeepEqual(ve.Errors, errs1) {
				t.Fatalf("Compile error = %v, want *ValidationError matching Validate (%+v)", compileErr, errs1)
			}
			return
		}
		if compileErr != nil {
			t.Fatalf("Compile failed on validated RuleSet: %v", compileErr)
		}

		// EnsureIDs fills empty IDs with unique RFC 9562 UUIDv4s and preserves existing IDs.
		rsIDs := rsRoundTrip
		origIDs := make([]string, len(rsIDs.Rules))
		for i, r := range rsIDs.Rules {
			origIDs[i] = r.ID
		}
		if err := rules.EnsureIDs(&rsIDs); err != nil {
			t.Fatalf("EnsureIDs: %v", err)
		}
		seenIDs := make(map[string]struct{}, len(rsIDs.Rules))
		for i, r := range rsIDs.Rules {
			if origIDs[i] != "" {
				if r.ID != origIDs[i] {
					t.Fatalf("EnsureIDs overwrote rule %d ID %q with %q", i, origIDs[i], r.ID)
				}
			} else if !fuzzUUIDv4Re.MatchString(r.ID) {
				t.Fatalf("EnsureIDs generated non-UUIDv4 ID %q", r.ID)
			}
			if _, dup := seenIDs[r.ID]; dup {
				t.Fatalf("EnsureIDs produced duplicate ID %q", r.ID)
			}
			seenIDs[r.ID] = struct{}{}
		}
		if errsAfter := rules.Validate(rsIDs); len(errsAfter) > 0 {
			t.Fatalf("RuleSet invalid after EnsureIDs: %+v", errsAfter)
		}

		// Compiled evaluation matches EvalWorkspace and EvalSteps and preserves input.
		ws := compiled.NewEvalWorkspace()
		steps := compiled.Steps()
		for _, in := range probeSeries {
			inCopy := slices.Clone(in)
			r1 := compiled.Eval(in)
			r2 := rules.EvalSteps(in, steps)
			outWS, keepWS, mutWS := ws.EvalLabels(in)
			if !slices.Equal(in, inCopy) {
				t.Fatal("Eval mutated input labels")
			}
			if !reflect.DeepEqual(r1, r2) {
				t.Fatalf("Eval vs EvalSteps mismatch: %+v vs %+v", r1, r2)
			}
			if keepWS != r1.Keep || mutWS != r1.Mutated || !slices.Equal(outWS, r1.Labels) {
				t.Fatalf("EvalWorkspace mismatch: (%v, %v, %+v) vs (%v, %v, %+v)",
					keepWS, mutWS, outWS, r1.Keep, r1.Mutated, r1.Labels)
			}
			if r1.Keep {
				assertWellFormedKeptLabels(t, r1.Labels)
			}
		}
	})
}

// FuzzEvalRelabel feeds arbitrary regex expressions, separators, targets,
// replacements, and label names/values into rule compilation and relabel
// evaluation. It verifies determinism, input immutability, output label
// invariants, and parity across Eval, EvalWorkspace, and ModeEnforce Evaluator.
func FuzzEvalRelabel(f *testing.F) {
	f.Add("http_requests_total", "env", "prod", "prod|staging", ";", "tier", "$1")
	f.Add("billing_usage", "cost$1", "42", "([0-9]+)", "/", "usd_$1", "val_$$1_$1")
	f.Add("app_logs", "msg", "line1\nline2", "line1.*line2", "", "__name__", "$1")
	f.Add("m", "k", "v", "(.*)", "::", "${1}", "")
	f.Add("m", "bad\x00lbl", "v", "[unclosed", ";", "out", "$1")

	f.Fuzz(func(t *testing.T, metricName, labelName, labelVal, regexExpr, sep, target, repl string) {
		if rules.IsLegacyLabelName(labelName) && !rules.IsValidLabelName(labelName) {
			t.Fatalf("IsLegacyLabelName(%q) is true but IsValidLabelName is false", labelName)
		}

		// CompileRelabelRegexp must never panic and must compile deterministically.
		re1, err1 := rules.CompileRelabelRegexp(regexExpr)
		re2, err2 := rules.CompileRelabelRegexp(regexExpr)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("CompileRelabelRegexp(%q) non-deterministic error: %v vs %v", regexExpr, err1, err2)
		}
		if err1 == nil && re1.MatchString(labelVal) != re2.MatchString(labelVal) {
			t.Fatalf("CompileRelabelRegexp(%q) non-deterministic match on %q", regexExpr, labelVal)
		}

		sepCopy := sep
		replCopy := repl
		rs := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{
					ID:           "fuzz-replace",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{rules.MetricNameLabel, labelName},
					Separator:    &sepCopy,
					Regex:        regexExpr,
					TargetLabel:  target,
					Replacement:  &replCopy,
				},
			},
		}
		compiled, err := rules.Compile(rs)
		if err != nil {
			var ve *rules.ValidationError
			if !errors.As(err, &ve) || len(ve.Errors) == 0 {
				t.Fatalf("Compile returned non-ValidationError: %T %v", err, err)
			}
			return
		}

		in := []pipeline.LabelPair{
			{Name: rules.MetricNameLabel, Value: metricName},
			{Name: labelName, Value: labelVal},
		}
		inCopy := slices.Clone(in)

		res1 := compiled.Eval(in)
		res2 := compiled.Eval(in)
		if !slices.Equal(in, inCopy) {
			t.Fatal("Eval mutated input slice")
		}
		if !reflect.DeepEqual(res1, res2) {
			t.Fatalf("Eval non-deterministic:\nfirst:  %+v\nsecond: %+v", res1, res2)
		}
		if res1.Keep {
			assertWellFormedKeptLabels(t, res1.Labels)
		}

		ws := compiled.NewEvalWorkspace()
		wsOut, wsKeep, wsMut := ws.EvalLabels(in)
		if wsKeep != res1.Keep || wsMut != res1.Mutated || !slices.Equal(wsOut, res1.Labels) {
			t.Fatalf("EvalWorkspace mismatch: (%v, %v, %+v) vs (%v, %v, %+v)",
				wsKeep, wsMut, wsOut, res1.Keep, res1.Mutated, res1.Labels)
		}
		if metricName != "" && labelName != rules.MetricNameLabel {
			labelIDs := []uint32{1, 2}
			for pass := range 2 {
				esOut, esKeep, esMut := ws.EvalSeries(1, metricName, in, labelIDs)
				if esKeep != res1.Keep || esMut != res1.Mutated || !slices.Equal(esOut, res1.Labels) {
					t.Fatalf("EvalSeries pass %d mismatch: (%v, %v, %+v) vs (%v, %v, %+v)",
						pass, esKeep, esMut, esOut, res1.Keep, res1.Mutated, res1.Labels)
				}
			}
		}

		ev := rules.NewEvaluator(func() *rules.CompiledRuleSet { return compiled })
		batch := &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series:   []pipeline.SeriesRecord{{Labels: in}},
		}
		eb, evalErr := ev.Evaluate(context.Background(), pipeline.ModeEnforce, batch)
		if errors.Is(evalErr, rules.ErrEnforceLimitExceeded) {
			return
		}
		if evalErr != nil {
			t.Fatalf("ModeEnforce Evaluate unexpected error: %v", evalErr)
		}
		if !res1.Keep {
			if eb.Stats.DroppedSeries != 1 || len(eb.Verdicts) != 1 || !eb.Verdicts[0].Dropped {
				t.Fatalf("ModeEnforce did not drop series: stats=%+v verdicts=%+v", eb.Stats, eb.Verdicts)
			}
		} else if !res1.Mutated {
			if eb.Stats.DroppedSeries != 0 || eb.Stats.MutatedSeries != 0 || eb.Verdicts != nil {
				t.Fatalf("ModeEnforce expected pass-through for unmutated kept series: stats=%+v verdicts=%+v", eb.Stats, eb.Verdicts)
			}
		} else {
			if eb.Stats.MutatedSeries != 1 || len(eb.Verdicts) != 1 || !eb.Verdicts[0].Mutated || !slices.Equal(eb.Verdicts[0].OutLabels, res1.Labels) {
				t.Fatalf("ModeEnforce mutated verdict mismatch: stats=%+v verdicts=%+v want=%+v", eb.Stats, eb.Verdicts, res1.Labels)
			}
		}
	})
}
