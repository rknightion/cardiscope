// SPDX-License-Identifier: Apache-2.0

package relabeldiff_test

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"
	"github.com/prometheus/prometheus/prompb"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"

	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

func strPtr(s string) *string { return &s }

func toUpstreamConfigs(t *testing.T, steps []rules.CompiledStep) []*relabel.Config {
	t.Helper()
	cfgs := make([]*relabel.Config, len(steps))
	for i, s := range steps {
		re, err := relabel.NewRegexp(s.RawRegex)
		if err != nil {
			t.Fatalf("upstream relabel.NewRegexp(%q) failed: %v", s.RawRegex, err)
		}
		var sl model.LabelNames
		if len(s.SourceLabels) > 0 {
			sl = make(model.LabelNames, len(s.SourceLabels))
			for j, n := range s.SourceLabels {
				sl[j] = model.LabelName(n)
			}
		}
		cfgs[i] = &relabel.Config{
			SourceLabels:         sl,
			Separator:            s.Separator,
			Regex:                re,
			TargetLabel:          s.TargetLabel,
			Replacement:          s.Replacement,
			Action:               relabel.Action(s.Action),
			NameValidationScheme: model.UTF8Validation,
		}
	}
	return cfgs
}

func runUpstream(in []pipeline.LabelPair, cfgs []*relabel.Config) (bool, []pipeline.LabelPair) {
	var sb labels.ScratchBuilder
	for _, lp := range in {
		if lp.Value != "" {
			sb.Add(lp.Name, lp.Value)
		}
	}
	sb.Sort()
	lb := labels.NewBuilder(sb.Labels())
	keep := relabel.ProcessBuilder(lb, cfgs...)
	if !keep {
		return false, nil
	}
	res := lb.Labels()
	out := make([]pipeline.LabelPair, 0, res.Len())
	res.Range(func(l labels.Label) {
		out = append(out, pipeline.LabelPair{Name: l.Name, Value: l.Value})
	})
	return true, out
}

func assertParity(t *testing.T, caseDesc string, in []pipeline.LabelPair, steps []rules.CompiledStep) {
	t.Helper()
	cfgs := toUpstreamConfigs(t, steps)

	upKeep, upLabels := runUpstream(in, cfgs)
	got := rules.EvalSteps(in, steps)

	if !upKeep {
		if got.Keep {
			t.Fatalf("%s: upstream dropped series, but cardiscope kept it: %+v", caseDesc, got.Labels)
		}
		if got.ClearedMetricName {
			t.Fatalf("%s: upstream dropped via drop/keep, but cardiscope flagged ClearedMetricName", caseDesc)
		}
		return
	}

	// Check whether upstream ProcessBuilder left __name__ empty/absent.
	hasUpName := false
	for _, lp := range upLabels {
		if lp.Name == "__name__" && lp.Value != "" {
			hasUpName = true
			break
		}
	}
	if !hasUpName {
		if got.Keep || !got.ClearedMetricName {
			t.Fatalf("%s: upstream left __name__ empty (%+v); expected cardiscope Keep=false ClearedMetricName=true, got Keep=%v ClearedMetricName=%v",
				caseDesc, upLabels, got.Keep, got.ClearedMetricName)
		}
		return
	}

	if !got.Keep {
		t.Fatalf("%s: upstream kept series %+v, but cardiscope dropped it (rule=%q clearedName=%v)",
			caseDesc, upLabels, got.DroppedByRuleID, got.ClearedMetricName)
	}
	if !slices.Equal(got.Labels, upLabels) {
		t.Fatalf("%s: output label mismatch:\n  got:      %+v\n  upstream: %+v", caseDesc, got.Labels, upLabels)
	}
}

func mustStep(t *testing.T, s rules.CompiledStep) rules.CompiledStep {
	t.Helper()
	re, err := rules.CompileRelabelRegexp(s.RawRegex)
	if err != nil {
		t.Fatalf("CompileRelabelRegexp(%q): %v", s.RawRegex, err)
	}
	s.Regex = re
	return s
}

func TestRelabelDifferentialCurated(t *testing.T) {
	t.Run("multiline dot-all, UTF-8 names, capture groups, empty separator and replacement", func(t *testing.T) {
		cases := []struct {
			name  string
			in    []pipeline.LabelPair
			steps []rules.CompiledStep
		}{
			{
				name: "multiline value matched by dot-all",
				in: []pipeline.LabelPair{
					{Name: "__name__", Value: "app_errors"},
					{Name: "msg", Value: "first line\nsecond line\nthird"},
				},
				steps: []rules.CompiledStep{
					mustStep(t, rules.CompiledStep{
						RuleID: "m1", Action: rules.ActionDrop, SourceLabels: []string{"msg"}, Separator: ";", RawRegex: "first.*third",
					}),
				},
			},
			{
				name: "multiline value not matched when (?-s:...) disables dot-all",
				in: []pipeline.LabelPair{
					{Name: "__name__", Value: "app_errors"},
					{Name: "msg", Value: "first\nsecond"},
				},
				steps: []rules.CompiledStep{
					mustStep(t, rules.CompiledStep{
						RuleID: "m2", Action: rules.ActionDrop, SourceLabels: []string{"msg"}, Separator: ";", RawRegex: "(?-s:first.*second)",
					}),
				},
			},
			{
				name: "UTF-8 label names and dollar-escaped drop_metric_label",
				in: []pipeline.LabelPair{
					{Name: "__name__", Value: "http.server.duration"},
					{Name: "cost$1_usd", Value: "42"},
					{Name: "k8s.pod/日本語", Value: "api-1"},
				},
				steps: []rules.CompiledStep{
					mustStep(t, rules.CompiledStep{
						RuleID: "u1", Action: rules.ActionReplace, SourceLabels: []string{"__name__"}, Separator: ";",
						RawRegex: `http\.server\.duration`, TargetLabel: "cost$$1_usd", Replacement: "",
					}),
					mustStep(t, rules.CompiledStep{
						RuleID: "u2", Action: rules.ActionReplace, SourceLabels: []string{"k8s.pod/日本語"}, Separator: ";",
						RawRegex: `([a-z]+)-([0-9]+)`, TargetLabel: "svc.$1", Replacement: "num_${2}_$$literal",
					}),
				},
			},
			{
				name: "named capture group and out-of-range capture",
				in: []pipeline.LabelPair{
					{Name: "__name__", Value: "req_total"},
					{Name: "path", Value: "/v2/users"},
				},
				steps: []rules.CompiledStep{
					mustStep(t, rules.CompiledStep{
						RuleID: "nc1", Action: rules.ActionReplace, SourceLabels: []string{"path"}, Separator: ";",
						RawRegex: `/(?P<ver>v[0-9]+)/(?P<res>.+)`, TargetLabel: "api_${ver}", Replacement: "${res}:$9",
					}),
				},
			},
			{
				name: "dynamic target_label expanding to empty string is a no-op",
				in: []pipeline.LabelPair{
					{Name: "__name__", Value: "req_total"},
					{Name: "opt", Value: "val"},
				},
				steps: []rules.CompiledStep{
					mustStep(t, rules.CompiledStep{
						RuleID: "dt1", Action: rules.ActionReplace, SourceLabels: []string{"missing"}, Separator: ";",
						RawRegex: `(.*)`, TargetLabel: "$1", Replacement: "should_not_set",
					}),
				},
			},
			{
				name: "empty separator with missing source label",
				in: []pipeline.LabelPair{
					{Name: "__name__", Value: "m"},
					{Name: "a", Value: "foo"},
					{Name: "c", Value: "bar"},
				},
				steps: []rules.CompiledStep{
					mustStep(t, rules.CompiledStep{
						RuleID: "es1", Action: rules.ActionReplace, SourceLabels: []string{"a", "b", "c"}, Separator: "",
						RawRegex: `(.*)`, TargetLabel: "joined_empty", Replacement: "$1",
					}),
					mustStep(t, rules.CompiledStep{
						RuleID: "es2", Action: rules.ActionReplace, SourceLabels: []string{"a", "b", "c"}, Separator: ";",
						RawRegex: `(.*)`, TargetLabel: "joined_semi", Replacement: "$1",
					}),
				},
			},
			{
				name: "dynamic replace clears __name__ then drops",
				in: []pipeline.LabelPair{
					{Name: "__name__", Value: "m"},
					{Name: "job", Value: "api"},
				},
				steps: []rules.CompiledStep{
					mustStep(t, rules.CompiledStep{
						RuleID: "cn1", Action: rules.ActionReplace, SourceLabels: []string{"absent"}, Separator: ";",
						RawRegex: `(.*)`, TargetLabel: "__name__", Replacement: "$1",
					}),
				},
			},
			{
				name: "clear __name__ in step 1 then restore in step 2 survives",
				in: []pipeline.LabelPair{
					{Name: "__name__", Value: "m"},
					{Name: "fallback", Value: "restored_metric"},
				},
				steps: []rules.CompiledStep{
					mustStep(t, rules.CompiledStep{
						RuleID: "cn2a", Action: rules.ActionReplace, SourceLabels: []string{"absent"}, Separator: ";",
						RawRegex: `(.*)`, TargetLabel: "__name__", Replacement: "$1",
					}),
					mustStep(t, rules.CompiledStep{
						RuleID: "cn2b", Action: rules.ActionReplace, SourceLabels: []string{"fallback"}, Separator: ";",
						RawRegex: `(.+)`, TargetLabel: "__name__", Replacement: "$1",
					}),
				},
			},
			{
				name: "labeldrop and labelkeep anchoring checks",
				in: []pipeline.LabelPair{
					{Name: "__name__", Value: "m"},
					{Name: "env", Value: "prod"},
					{Name: "my_env_2", Value: "x"},
					{Name: "tmp_a", Value: "1"},
				},
				steps: []rules.CompiledStep{
					mustStep(t, rules.CompiledStep{RuleID: "ld1", Action: rules.ActionLabelDrop, Separator: ";", RawRegex: "env"}),
					mustStep(t, rules.CompiledStep{RuleID: "lk1", Action: rules.ActionLabelKeep, Separator: ";", RawRegex: "__name__|my_.*"}),
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				assertParity(t, tc.name, tc.in, tc.steps)
			})
		}
	})
}

func TestRelabelDifferential10k(t *testing.T) {
	rng := rand.New(rand.NewPCG(0xC4AD15C0DE, 0x20261203))

	labelNamePool := []string{
		"job", "instance", "env", "pod", "namespace", "method", "status",
		"k8s.pod.name", "http.route", "cost$1", "café/日本語", "tmp_x", "tmp_y",
	}
	metricPool := []string{
		"http_requests_total", "debug_events_total", "go_gc_seconds",
		"http.server.duration", "métrique.café+1", "app$metric",
	}
	valuePool := []string{
		"prod", "staging", "dev", "GET", "POST", "200", "500",
		"line1\nline2", "a;b;c", "foo/bar/baz", "val$1", "日本語",
		"pod-123", "svc:alpha:42", "x", "y",
	}
	separators := []string{";", "", "/", "::", "\n", "|"}
	regexPool := []string{
		".*", ".+", "^$", "prod|staging", "([a-z]+)[;/:](.*)", "line1.*line2",
		"([0-9]+)", "debug_.*", "tmp_.*", ".*_total", "([a-zA-Z0-9._$]+)",
		"no_match_ever", "(.*)", "([^;]*);(.*)", "(?P<k>[a-z]+).*",
	}
	replPool := []string{
		"$1", "$2", "${1}", "${1}-${2}", "", "static", "$0", "$$1", "pre_${k}", "$9", "a\nb",
	}
	targetPool := []string{
		"out", "env", "pod", "k8s.out", "dyn_$1", "cost$$1", "${1}", "__name__", "café.out",
	}

	genSeries := func() []pipeline.LabelPair {
		n := 1 + rng.IntN(7)
		chosen := map[string]string{
			"__name__": metricPool[rng.IntN(len(metricPool))],
		}
		for i := 0; i < n; i++ {
			ln := labelNamePool[rng.IntN(len(labelNamePool))]
			chosen[ln] = valuePool[rng.IntN(len(valuePool))]
		}
		out := make([]pipeline.LabelPair, 0, len(chosen))
		for k, v := range chosen {
			out = append(out, pipeline.LabelPair{Name: k, Value: v})
		}
		slices.SortFunc(out, func(a, b pipeline.LabelPair) int {
			return strings.Compare(a.Name, b.Name)
		})
		return out
	}

	// Part A: 10,000 deterministic raw 5-action differential cases.
	const rawCases = 10_000
	actions := []rules.Action{
		rules.ActionDrop,
		rules.ActionKeep,
		rules.ActionReplace,
		rules.ActionLabelDrop,
		rules.ActionLabelKeep,
	}

	for c := 0; c < rawCases; c++ {
		in := genSeries()
		stepCount := 1 + rng.IntN(5)
		steps := make([]rules.CompiledStep, stepCount)

		for s := 0; s < stepCount; s++ {
			act := actions[rng.IntN(len(actions))]
			rawRe := regexPool[rng.IntN(len(regexPool))]
			re, err := rules.CompileRelabelRegexp(rawRe)
			if err != nil {
				t.Fatalf("case %d step %d: bad regex %q: %v", c, s, rawRe, err)
			}

			step := rules.CompiledStep{
				RuleID:    fmt.Sprintf("c%d-s%d", c, s),
				Action:    act,
				Separator: rules.DefaultSeparator,
				RawRegex:  rawRe,
				Regex:     re,
			}

			switch act {
			case rules.ActionDrop, rules.ActionKeep:
				slCount := 1 + rng.IntN(3)
				sl := make([]string, slCount)
				for k := 0; k < slCount; k++ {
					if rng.IntN(4) == 0 {
						sl[k] = "__name__"
					} else {
						sl[k] = labelNamePool[rng.IntN(len(labelNamePool))]
					}
				}
				step.SourceLabels = sl
				step.Separator = separators[rng.IntN(len(separators))]

			case rules.ActionReplace:
				slCount := rng.IntN(4) // includes 0 source_labels!
				if slCount > 0 {
					sl := make([]string, slCount)
					for k := 0; k < slCount; k++ {
						if rng.IntN(5) == 0 {
							sl[k] = "__name__"
						} else {
							sl[k] = labelNamePool[rng.IntN(len(labelNamePool))]
						}
					}
					step.SourceLabels = sl
				}
				step.Separator = separators[rng.IntN(len(separators))]
				step.TargetLabel = targetPool[rng.IntN(len(targetPool))]
				step.Replacement = replPool[rng.IntN(len(replPool))]

			case rules.ActionLabelDrop:
				// Avoid matching __name__ in most cases, allow occasionally to test __name__ clear parity.
				if rng.IntN(10) != 0 {
					rawRe = "tmp_.*|pod|cost\\$1"
					step.RawRegex = rawRe
					step.Regex, _ = rules.CompileRelabelRegexp(rawRe)
				}

			case rules.ActionLabelKeep:
				if rng.IntN(10) != 0 {
					rawRe = "__name__|job|env|k8s\\..*"
					step.RawRegex = rawRe
					step.Regex, _ = rules.CompileRelabelRegexp(rawRe)
				}
			}

			steps[s] = step
		}

		assertParity(t, fmt.Sprintf("raw-case-%d", c), in, steps)
	}

	// Part B: 2,000 deterministic compiled 8-kind IR RuleSet differential cases.
	const irCases = 2_000
	matchTypes3 := []string{rules.MatchExact, rules.MatchPrefix, rules.MatchSuffix}
	matchTypes4 := []string{rules.MatchExact, rules.MatchPrefix, rules.MatchSuffix, rules.MatchRegex}
	kinds := []string{
		rules.KindDropMetric,
		rules.KindKeepMetrics,
		rules.KindDropMetricLabel,
		rules.KindDropLabel,
		rules.KindKeepLabels,
		rules.KindDropSeries,
		rules.KindKeepSeries,
		rules.KindReplace,
	}

	for c := 0; c < irCases; c++ {
		in := genSeries()
		numRules := 1 + rng.IntN(5)
		rs := rules.RuleSet{SchemaVersion: rules.SchemaVersion, Rules: make([]rules.Rule, 0, numRules)}
		hasEnabledKeepMetrics := false

		for rIdx := 0; rIdx < numRules; rIdx++ {
			kind := kinds[rng.IntN(len(kinds))]
			enabled := rng.IntN(5) != 0
			if kind == rules.KindKeepMetrics && enabled && hasEnabledKeepMetrics {
				enabled = false
			}
			r := rules.Rule{
				ID:      fmt.Sprintf("ir-%d-%d", c, rIdx),
				Kind:    kind,
				Enabled: enabled,
			}

			switch kind {
			case rules.KindDropMetric:
				mt := matchTypes4[rng.IntN(len(matchTypes4))]
				r.MatchType = mt
				if mt == rules.MatchRegex {
					r.Metric = "debug_.*|app\\$metric"
				} else {
					r.Metric = metricPool[rng.IntN(len(metricPool))]
				}
			case rules.KindKeepMetrics:
				kCount := 1 + rng.IntN(4)
				ms := make([]string, kCount)
				for k := range ms {
					ms[k] = metricPool[rng.IntN(len(metricPool))]
				}
				r.Metrics = ms
				if enabled {
					hasEnabledKeepMetrics = true
				}
			case rules.KindDropMetricLabel:
				r.Metric = metricPool[rng.IntN(len(metricPool))]
				r.MatchType = matchTypes3[rng.IntN(len(matchTypes3))]
				r.Label = labelNamePool[rng.IntN(len(labelNamePool))]
			case rules.KindDropLabel:
				r.Regex = "tmp_.*|pod|cost\\$1"
			case rules.KindKeepLabels:
				r.Regex = "__name__|job|env|http\\..*|café/.*"
			case rules.KindDropSeries:
				r.Label = labelNamePool[rng.IntN(len(labelNamePool))]
				r.Regex = regexPool[rng.IntN(len(regexPool))]
			case rules.KindKeepSeries:
				r.Label = labelNamePool[rng.IntN(len(labelNamePool))]
				r.Regex = regexPool[rng.IntN(len(regexPool))]
			case rules.KindReplace:
				slCount := 1 + rng.IntN(3)
				r.SourceLabels = make([]string, slCount)
				for k := range r.SourceLabels {
					r.SourceLabels[k] = labelNamePool[rng.IntN(len(labelNamePool))]
				}
				if rng.IntN(2) == 0 {
					r.Separator = strPtr(separators[rng.IntN(len(separators))])
				}
				r.Regex = regexPool[rng.IntN(len(regexPool))]
				tgt := targetPool[rng.IntN(len(targetPool))]
				r.TargetLabel = tgt
				if rng.IntN(2) == 0 {
					repl := replPool[rng.IntN(len(replPool))]
					if tgt == "__name__" && repl == "" {
						repl = "$1"
					}
					r.Replacement = strPtr(repl)
				}
			}

			rs.Rules = append(rs.Rules, r)
		}

		compiled, err := rules.Compile(rs)
		if err != nil {
			t.Fatalf("IR case %d failed Compile: %v (ruleset=%+v)", c, err, rs)
		}
		assertParity(t, fmt.Sprintf("ir-case-%d", c), in, compiled.Steps())
	}
}

type diffCatalogue struct {
	series  []diffSeries
	metrics []diffMetric
}

type diffSeries struct {
	metricID   uint32
	metricName string
	labels     []pipeline.LabelPair
	labelIDs   []uint32
}

type diffMetric struct {
	metricID     uint32
	name         string
	activeSeries int64
}

func (d *diffCatalogue) Generation() uint64                      { return 1 }
func (d *diffCatalogue) IngestDPM(_ time.Time) (int64, *float64) { return int64(len(d.series)), nil }
func (d *diffCatalogue) VisitSeries(fn func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool) {
	for _, s := range d.series {
		if !fn(s.metricID, s.metricName, s.labels, s.labelIDs) {
			return
		}
	}
}
func (d *diffCatalogue) VisitMetrics(_ time.Time, fn func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool) {
	for _, m := range d.metrics {
		if !fn(m.metricID, m.name, pipeline.MetricTypeCounter, m.activeSeries, nil) {
			return
		}
	}
}

func TestPredictMemoisationParityAgainstUpstream(t *testing.T) {
	// Exercise memoisation across shared metricIDs and labelIDs with both
	// pre-rename and post-rename __name__ rules plus dynamically added labels.
	cat := &diffCatalogue{}
	labelIntern := map[string]uint32{}
	intern := func(name string) uint32 {
		if id, ok := labelIntern[name]; ok {
			return id
		}
		id := uint32(len(labelIntern) + 1)
		labelIntern[name] = id
		return id
	}

	metrics := []string{"http_requests_total", "debug_events", "worker_jobs_total"}
	for mIdx, mName := range metrics {
		mid := uint32(mIdx + 1)
		count := int64(0)
		for _, env := range []string{"prod", "dev"} {
			for _, pod := range []string{"p1", "p2", "p3"} {
				lbls := []pipeline.LabelPair{
					{Name: "__name__", Value: mName},
					{Name: "env", Value: env},
					{Name: "pod", Value: pod},
					{Name: "tmp_drop", Value: "v"},
				}
				lids := make([]uint32, len(lbls))
				for i, lp := range lbls {
					lids[i] = intern(lp.Name)
				}
				cat.series = append(cat.series, diffSeries{
					metricID: mid, metricName: mName, labels: lbls, labelIDs: lids,
				})
				count++
			}
		}
		cat.metrics = append(cat.metrics, diffMetric{metricID: mid, name: mName, activeSeries: count})
	}

	rs := rules.RuleSet{
		SchemaVersion: 1,
		Rules: []rules.Rule{
			{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_", MatchType: rules.MatchPrefix},
			{ID: "r2", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__", "env"}, Separator: strPtr("_"), Regex: "worker_jobs_total_(dev)", TargetLabel: "__name__", Replacement: strPtr("drop_after_rename")},
			{ID: "r3", Kind: rules.KindDropMetric, Enabled: true, Metric: "drop_after_rename", MatchType: rules.MatchExact},
			{ID: "r4", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"pod"}, Regex: "(.*)", TargetLabel: "tmp_dynamic", Replacement: strPtr("$1")},
			{ID: "r5", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
			{ID: "r6", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
		},
	}

	compiled, err := rules.Compile(rs)
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	pred := rules.PredictCompiled(cat, compiled, 1, 1.0, time.Now(), nil)

	// Independent ground truth via upstream relabel.ProcessBuilder.
	cfgs := toUpstreamConfigs(t, compiled.Steps())
	seen := make(map[string]struct{})
	var wantDropped, wantCollapsed, wantAfter int64
	for _, s := range cat.series {
		keep, out := runUpstream(s.labels, cfgs)
		hasName := false
		for _, lp := range out {
			if lp.Name == "__name__" && lp.Value != "" {
				hasName = true
				break
			}
		}
		if !keep || !hasName {
			wantDropped++
			continue
		}
		var key strings.Builder
		for _, lp := range out {
			key.WriteString(lp.Name)
			key.WriteByte(0)
			key.WriteString(lp.Value)
			key.WriteByte(0)
		}
		if _, dup := seen[key.String()]; dup {
			wantCollapsed++
		} else {
			seen[key.String()] = struct{}{}
			wantAfter++
		}
	}

	if pred.DroppedSeries != wantDropped || pred.CollapsedSeries != wantCollapsed || pred.AfterSeries != wantAfter {
		t.Fatalf("Predict memoisation diverged from upstream relabel: got dropped=%d collapsed=%d after=%d, want %d/%d/%d",
			pred.DroppedSeries, pred.CollapsedSeries, pred.AfterSeries, wantDropped, wantCollapsed, wantAfter)
	}
}

func TestPRW2DecodeParityAgainstUpstreamPrompb(t *testing.T) {
	staleVal := math.Float64frombits(ingest.StaleNaNBits)

	sym := writev2.NewSymbolTable()
	symLabels := func(pairs ...string) []uint32 {
		lbls := labels.FromStrings(pairs...)
		return sym.SymbolizeLabels(lbls, nil)
	}

	symbolise := sym.Symbolize //nolint:misspell // Prometheus uses this spelling in its API.
	help1 := symbolise("Total HTTP requests")
	unit1 := symbolise("requests")
	help2 := symbolise("Native request duration histogram")
	unit2 := symbolise("seconds")
	help3 := symbolise("Service info")
	exLabels := symLabels("trace_id", "abc123def456")

	req := &writev2.Request{
		Timeseries: []writev2.TimeSeries{
			{
				// Counter with multiple samples: in-order, out-of-order, duplicate, start_timestamp set, plus exemplar.
				LabelsRefs: symLabels("__name__", "http.requests.total", "env", "prod", "k8s.pod/日本語", "api-1"),
				Samples: []writev2.Sample{
					{Value: 10.5, Timestamp: 2000, StartTimestamp: 1000},
					{Value: 11.0, Timestamp: 1500, StartTimestamp: 1000}, // out of order
					{Value: 12.0, Timestamp: 2000, StartTimestamp: 1000}, // duplicate max ts
					{Value: 13.0, Timestamp: 3000, StartTimestamp: 1000},
				},
				Exemplars: []writev2.Exemplar{
					{LabelsRefs: exLabels, Value: 1.0, Timestamp: 3000},
				},
				Metadata: writev2.Metadata{
					Type:    writev2.Metadata_METRIC_TYPE_COUNTER,
					HelpRef: help1,
					UnitRef: unit1,
				},
			},
			{
				// Native histogram with custom buckets (-53) and StaleNaN final sample.
				LabelsRefs: symLabels("__name__", "http_duration_seconds", "job", "gateway"),
				Histograms: []writev2.Histogram{
					{
						Count:          &writev2.Histogram_CountInt{CountInt: 15},
						Sum:            4.25,
						Schema:         -53,
						PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 2}},
						PositiveDeltas: []int64{5, 5},
						CustomValues:   []float64{0.1, 0.5},
						Timestamp:      4000,
						StartTimestamp: 1000,
					},
					{
						Count:          &writev2.Histogram_CountFloat{CountFloat: 0},
						Sum:            staleVal,
						Schema:         0,
						Timestamp:      5000,
						StartTimestamp: 1000,
					},
				},
				Metadata: writev2.Metadata{
					Type:    writev2.Metadata_METRIC_TYPE_HISTOGRAM,
					HelpRef: help2,
					UnitRef: unit2,
				},
			},
			{
				// Stale-only float gauge series.
				LabelsRefs: symLabels("__name__", "ephemeral_gauge", "instance", "node-1"),
				Samples: []writev2.Sample{
					{Value: staleVal, Timestamp: 6000},
				},
				Metadata: writev2.Metadata{
					Type: writev2.Metadata_METRIC_TYPE_GAUGE,
				},
			},
			{
				// Info metric with explicit metadata and help.
				LabelsRefs: symLabels("__name__", "build_info", "version", "1.0"),
				Samples:    []writev2.Sample{{Value: 1, Timestamp: 7000}},
				Metadata: writev2.Metadata{
					Type:    writev2.Metadata_METRIC_TYPE_INFO,
					HelpRef: help3,
				},
			},
		},
	}
	req.Symbols = sym.Symbols()

	wireStd, err := req.Marshal()
	if err != nil {
		t.Fatalf("writev2.Request.Marshal failed: %v", err)
	}
	wireOpt, err := req.OptimizedMarshal(nil)
	if err != nil {
		t.Fatalf("writev2.Request.OptimizedMarshal failed: %v", err)
	}

	for _, wireCase := range []struct {
		name string
		data []byte
	}{
		{"Marshal", wireStd},
		{"OptimizedMarshal", wireOpt},
	} {
		t.Run(wireCase.name, func(t *testing.T) {
			res, err := ingest.DecodePRW2(wireCase.data, ingest.PRW2ModeStatelessST)
			if err != nil {
				t.Fatalf("DecodePRW2 failed: %v", err)
			}
			if res.InvalidSeries != 0 {
				t.Fatalf("unexpected InvalidSeries=%d (%s)", res.InvalidSeries, res.FirstInvalidReason)
			}
			if len(res.Batch.Series) != 4 {
				t.Fatalf("got %d series, want 4", len(res.Batch.Series))
			}

			// Series 0: counter with UTF-8 labels, OOO, dup, exemplar, metadata.
			s0 := res.Batch.Series[0]
			wantL0 := []pipeline.LabelPair{
				{Name: "__name__", Value: "http.requests.total"},
				{Name: "env", Value: "prod"},
				{Name: "k8s.pod/日本語", Value: "api-1"},
			}
			if !slices.Equal(s0.Labels, wantL0) {
				t.Fatalf("s0 labels = %+v, want %+v", s0.Labels, wantL0)
			}
			if s0.SampleCount != 4 || s0.HistogramCount != 0 || s0.ExemplarCount != 1 {
				t.Fatalf("s0 counts mismatch: samples=%d hist=%d ex=%d", s0.SampleCount, s0.HistogramCount, s0.ExemplarCount)
			}
			if s0.MinTimestampMs != 1500 || s0.MaxTimestampMs != 3000 || s0.OutOfOrderCount != 1 || s0.DuplicateTimestampCount != 1 {
				t.Fatalf("s0 timestamps mismatch: min=%d max=%d ooo=%d dup=%d",
					s0.MinTimestampMs, s0.MaxTimestampMs, s0.OutOfOrderCount, s0.DuplicateTimestampCount)
			}
			if !s0.HasNonStale || s0.LastIsStale {
				t.Fatalf("s0 stale flags mismatch: hasNonStale=%v lastIsStale=%v", s0.HasNonStale, s0.LastIsStale)
			}
			if s0.Metadata == nil || s0.Metadata.Type != pipeline.MetricTypeCounter ||
				s0.Metadata.Help != "Total HTTP requests" || s0.Metadata.Unit != "requests" {
				t.Fatalf("s0 metadata mismatch: %+v", s0.Metadata)
			}

			// Series 1: native histogram with custom buckets and trailing StaleNaN.
			s1 := res.Batch.Series[1]
			if s1.HistogramCount != 2 || s1.SampleCount != 0 || s1.MinTimestampMs != 4000 || s1.MaxTimestampMs != 5000 {
				t.Fatalf("s1 histogram counts/ts mismatch: %+v", s1)
			}
			if !s1.HasNonStale || !s1.LastIsStale {
				t.Fatalf("s1 stale flags mismatch: hasNonStale=%v lastIsStale=%v", s1.HasNonStale, s1.LastIsStale)
			}
			if s1.Metadata == nil || s1.Metadata.Type != pipeline.MetricTypeHistogram ||
				s1.Metadata.Help != "Native request duration histogram" || s1.Metadata.Unit != "seconds" {
				t.Fatalf("s1 metadata mismatch: %+v", s1.Metadata)
			}

			// Series 2: stale-only gauge.
			s2 := res.Batch.Series[2]
			if s2.HasNonStale || !s2.LastIsStale || s2.Metadata == nil || s2.Metadata.Type != pipeline.MetricTypeGauge {
				t.Fatalf("s2 mismatch: %+v", s2)
			}

			// Series 3: info metric.
			s3 := res.Batch.Series[3]
			if s3.Metadata == nil || s3.Metadata.Type != pipeline.MetricTypeInfo || s3.Metadata.Help != "Service info" {
				t.Fatalf("s3 mismatch: %+v", s3)
			}
		})
	}

	// Verify all 8 PRW 2.0 MetricType enum mappings and StatelessST missing start_timestamp rejection.
	t.Run("all 8 MetricTypes and StatelessST validation", func(t *testing.T) {
		allTypes := []struct {
			protoType writev2.Metadata_MetricType
			wantType  pipeline.MetricType
			useHist   bool
		}{
			{writev2.Metadata_METRIC_TYPE_UNSPECIFIED, pipeline.MetricTypeUnknown, false},
			{writev2.Metadata_METRIC_TYPE_COUNTER, pipeline.MetricTypeCounter, false},
			{writev2.Metadata_METRIC_TYPE_GAUGE, pipeline.MetricTypeGauge, false},
			{writev2.Metadata_METRIC_TYPE_HISTOGRAM, pipeline.MetricTypeHistogram, true},
			{writev2.Metadata_METRIC_TYPE_GAUGEHISTOGRAM, pipeline.MetricTypeGaugeHistogram, true},
			{writev2.Metadata_METRIC_TYPE_SUMMARY, pipeline.MetricTypeSummary, false},
			{writev2.Metadata_METRIC_TYPE_INFO, pipeline.MetricTypeInfo, false},
			{writev2.Metadata_METRIC_TYPE_STATESET, pipeline.MetricTypeStateset, false},
		}

		st := writev2.NewSymbolTable()
		var tsList []writev2.TimeSeries
		for i, mt := range allTypes {
			name := fmt.Sprintf("metric_type_%d", i)
			lbls := labels.FromStrings("__name__", name)
			ts := writev2.TimeSeries{
				LabelsRefs: st.SymbolizeLabels(lbls, nil),
				Metadata:   writev2.Metadata{Type: mt.protoType},
			}
			if mt.useHist {
				ts.Histograms = []writev2.Histogram{{Sum: 1.0, Timestamp: 1000, StartTimestamp: 500}}
			} else {
				ts.Samples = []writev2.Sample{{Value: 1.0, Timestamp: 1000, StartTimestamp: 500}}
			}
			tsList = append(tsList, ts)
		}
		allReq := &writev2.Request{Symbols: st.Symbols(), Timeseries: tsList}
		raw, err := allReq.Marshal()
		if err != nil {
			t.Fatalf("Marshal allTypes failed: %v", err)
		}
		decoded, err := ingest.DecodePRW2(raw, ingest.PRW2ModeNone)
		if err != nil {
			t.Fatalf("DecodePRW2 allTypes failed: %v", err)
		}
		if len(decoded.Batch.Series) != len(allTypes) {
			t.Fatalf("got %d series, want %d", len(decoded.Batch.Series), len(allTypes))
		}
		for i, mt := range allTypes {
			gotType := pipeline.MetricTypeUnknown
			if decoded.Batch.Series[i].Metadata != nil {
				gotType = decoded.Batch.Series[i].Metadata.Type
			}
			if gotType != mt.wantType {
				t.Fatalf("series[%d] type = %s, want %s", i, gotType, mt.wantType)
			}
		}

		// Counter without StartTimestamp rejected under PRW2ModeStatelessST.
		st2 := writev2.NewSymbolTable()
		noSTReq := &writev2.Request{
			Timeseries: []writev2.TimeSeries{{
				LabelsRefs: st2.SymbolizeLabels(labels.FromStrings("__name__", "c_total"), nil),
				Samples:    []writev2.Sample{{Value: 5, Timestamp: 2000, StartTimestamp: 0}},
				Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_COUNTER},
			}},
		}
		noSTReq.Symbols = st2.Symbols()
		rawNoST, err := noSTReq.Marshal()
		if err != nil {
			t.Fatalf("Marshal noST failed: %v", err)
		}
		decNoST, err := ingest.DecodePRW2(rawNoST, ingest.PRW2ModeStatelessST)
		if err != nil {
			t.Fatalf("DecodePRW2 noST unexpected hard error: %v", err)
		}
		if decNoST.InvalidSeries != 1 || decNoST.FirstInvalidReason != "missing_start_timestamp" {
			t.Fatalf("expected missing_start_timestamp, got invalid=%d reason=%q", decNoST.InvalidSeries, decNoST.FirstInvalidReason)
		}

		// Classic float histogram rejected under Stateless, exemplar-only allowed under None but rejected under Stateless,
		// and summary _sum requires start_timestamp while summary quantile does not.
		st3 := writev2.NewSymbolTable()
		modeReq := &writev2.Request{
			Timeseries: []writev2.TimeSeries{
				{
					LabelsRefs: st3.SymbolizeLabels(labels.FromStrings("__name__", "classic_hist_bucket", "le", "0.5"), nil),
					Samples:    []writev2.Sample{{Value: 1, Timestamp: 2000, StartTimestamp: 1000}},
					Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_HISTOGRAM},
				},
				{
					LabelsRefs: st3.SymbolizeLabels(labels.FromStrings("__name__", "ex_only_metric"), nil),
					Exemplars:  []writev2.Exemplar{{LabelsRefs: st3.SymbolizeLabels(labels.FromStrings("trace_id", "t1"), nil), Value: 1, Timestamp: 2000}},
					Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_GAUGE},
				},
				{
					LabelsRefs: st3.SymbolizeLabels(labels.FromStrings("__name__", "req_summary_sum"), nil),
					Samples:    []writev2.Sample{{Value: 42, Timestamp: 2000}},
					Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_SUMMARY},
				},
				{
					LabelsRefs: st3.SymbolizeLabels(labels.FromStrings("__name__", "req_summary", "quantile", "0.99"), nil),
					Samples:    []writev2.Sample{{Value: 0.42, Timestamp: 2000}},
					Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_SUMMARY},
				},
			},
		}
		modeReq.Symbols = st3.Symbols()
		rawMode, err := modeReq.Marshal()
		if err != nil {
			t.Fatalf("Marshal modeReq failed: %v", err)
		}
		decNone, err := ingest.DecodePRW2(rawMode, ingest.PRW2ModeNone)
		if err != nil {
			t.Fatalf("DecodePRW2 PRW2ModeNone failed: %v", err)
		}
		if decNone.InvalidSeries != 0 || len(decNone.Batch.Series) != 4 {
			t.Fatalf("PRW2ModeNone expected 4 valid series, got %d valid, %d invalid (%s)",
				len(decNone.Batch.Series), decNone.InvalidSeries, decNone.FirstInvalidReason)
		}
		decST, err := ingest.DecodePRW2(rawMode, ingest.PRW2ModeStatelessST)
		if err != nil {
			t.Fatalf("DecodePRW2 PRW2ModeStatelessST failed: %v", err)
		}
		// Only req_summary{quantile="0.99"} survives StatelessST; the other 3 are rejected.
		if len(decST.Batch.Series) != 1 || decST.InvalidSeries != 3 {
			t.Fatalf("PRW2ModeStatelessST expected 1 valid & 3 invalid, got %d valid, %d invalid (%s)",
				len(decST.Batch.Series), decST.InvalidSeries, decST.FirstInvalidReason)
		}
	})
}

func TestPRW1DecodeParityAgainstUpstreamPrompb(t *testing.T) {
	staleVal := math.Float64frombits(ingest.StaleNaNBits)

	req := &prompb.WriteRequest{
		Timeseries: []prompb.TimeSeries{
			{
				Labels: []prompb.Label{
					{Name: "__name__", Value: "http.requests.total"},
					{Name: "env", Value: "prod"},
					{Name: "k8s.pod/日本語", Value: "web-0"},
				},
				Samples: []prompb.Sample{
					{Value: 100, Timestamp: 2000},
					{Value: 99, Timestamp: 1500},  // out of order
					{Value: 100, Timestamp: 2000}, // duplicate
					{Value: 105, Timestamp: 3000},
				},
				Exemplars: []prompb.Exemplar{
					{
						Labels:    []prompb.Label{{Name: "trace_id", Value: "deadbeef"}},
						Value:     0.25,
						Timestamp: 3000,
					},
				},
			},
			{
				Labels: []prompb.Label{
					{Name: "__name__", Value: "rpc_duration_seconds"},
					{Name: "service", Value: "auth"},
				},
				Histograms: []prompb.Histogram{
					{
						Count:          &prompb.Histogram_CountInt{CountInt: 10},
						Sum:            2.5,
						Schema:         0,
						PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 1}},
						PositiveDeltas: []int64{10},
						Timestamp:      4000,
					},
					{
						Count:     &prompb.Histogram_CountFloat{CountFloat: 0},
						Sum:       staleVal,
						Timestamp: 5000,
					},
				},
			},
		},
		Metadata: []prompb.MetricMetadata{
			{Type: prompb.MetricMetadata_UNKNOWN, MetricFamilyName: "m_unknown", Help: "u", Unit: ""},
			{Type: prompb.MetricMetadata_COUNTER, MetricFamilyName: "http.requests.total", Help: "Total requests", Unit: "requests"},
			{Type: prompb.MetricMetadata_GAUGE, MetricFamilyName: "m_gauge", Help: "g", Unit: "bytes"},
			{Type: prompb.MetricMetadata_HISTOGRAM, MetricFamilyName: "rpc_duration_seconds", Help: "RPC duration", Unit: "seconds"},
			{Type: prompb.MetricMetadata_GAUGEHISTOGRAM, MetricFamilyName: "m_gh", Help: "gh", Unit: ""},
			{Type: prompb.MetricMetadata_SUMMARY, MetricFamilyName: "m_sum", Help: "s", Unit: ""},
			{Type: prompb.MetricMetadata_INFO, MetricFamilyName: "m_info", Help: "i", Unit: ""},
			{Type: prompb.MetricMetadata_STATESET, MetricFamilyName: "m_state", Help: "st", Unit: ""},
		},
	}

	raw, err := req.Marshal()
	if err != nil {
		t.Fatalf("prompb.WriteRequest.Marshal failed: %v", err)
	}

	res, err := ingest.DecodePRW1(raw)
	if err != nil {
		t.Fatalf("DecodePRW1 failed: %v", err)
	}
	if res.InvalidSeries != 0 {
		t.Fatalf("unexpected InvalidSeries=%d (%s)", res.InvalidSeries, res.FirstInvalidReason)
	}
	if len(res.Batch.Series) != 2 {
		t.Fatalf("got %d series, want 2", len(res.Batch.Series))
	}

	s0 := res.Batch.Series[0]
	wantL0 := []pipeline.LabelPair{
		{Name: "__name__", Value: "http.requests.total"},
		{Name: "env", Value: "prod"},
		{Name: "k8s.pod/日本語", Value: "web-0"},
	}
	if !slices.Equal(s0.Labels, wantL0) {
		t.Fatalf("PRW1 s0 labels = %+v, want %+v", s0.Labels, wantL0)
	}
	if s0.SampleCount != 4 || s0.ExemplarCount != 1 || s0.HistogramCount != 0 {
		t.Fatalf("PRW1 s0 counts mismatch: %+v", s0)
	}
	if s0.MinTimestampMs != 1500 || s0.MaxTimestampMs != 3000 || s0.OutOfOrderCount != 1 || s0.DuplicateTimestampCount != 1 {
		t.Fatalf("PRW1 s0 timestamps mismatch: %+v", s0)
	}

	s1 := res.Batch.Series[1]
	if s1.HistogramCount != 2 || s1.SampleCount != 0 || s1.ExemplarCount != 0 {
		t.Fatalf("PRW1 s1 counts mismatch: %+v", s1)
	}
	if s1.MinTimestampMs != 4000 || s1.MaxTimestampMs != 5000 || !s1.HasNonStale || !s1.LastIsStale {
		t.Fatalf("PRW1 s1 ts/stale mismatch: %+v", s1)
	}

	// Verify all 8 PRW 1.0 MetricMetadata items decoded with exact field numbers (1=type, 2=family, 4=help, 5=unit).
	wantTypes := []pipeline.MetricType{
		pipeline.MetricTypeUnknown,
		pipeline.MetricTypeCounter,
		pipeline.MetricTypeGauge,
		pipeline.MetricTypeHistogram,
		pipeline.MetricTypeGaugeHistogram,
		pipeline.MetricTypeSummary,
		pipeline.MetricTypeInfo,
		pipeline.MetricTypeStateset,
	}
	if len(res.Batch.Metadata) != len(wantTypes) {
		t.Fatalf("got %d metadata items, want %d", len(res.Batch.Metadata), len(wantTypes))
	}
	for i, wt := range wantTypes {
		got := res.Batch.Metadata[i]
		src := req.Metadata[i]
		if got.Type != wt || got.FamilyName != src.MetricFamilyName || got.Help != src.Help || got.Unit != src.Unit {
			t.Fatalf("metadata[%d] = %+v, want type=%s family=%q help=%q unit=%q",
				i, got, wt, src.MetricFamilyName, src.Help, src.Unit)
		}
	}

	// Metadata-only WriteRequest decodes cleanly with zero series.
	metaOnly := &prompb.WriteRequest{
		Metadata: []prompb.MetricMetadata{
			{Type: prompb.MetricMetadata_COUNTER, MetricFamilyName: "only_meta_total", Help: "Meta only", Unit: "items"},
		},
	}
	rawMetaOnly, err := metaOnly.Marshal()
	if err != nil {
		t.Fatalf("Marshal metaOnly failed: %v", err)
	}
	decMeta, err := ingest.DecodePRW1(rawMetaOnly)
	if err != nil {
		t.Fatalf("DecodePRW1 metaOnly failed: %v", err)
	}
	if len(decMeta.Batch.Series) != 0 || len(decMeta.Batch.Metadata) != 1 || decMeta.Batch.Metadata[0].FamilyName != "only_meta_total" {
		t.Fatalf("metaOnly mismatch: series=%d metadata=%+v", len(decMeta.Batch.Series), decMeta.Batch.Metadata)
	}
}
