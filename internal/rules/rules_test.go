// SPDX-License-Identifier: Apache-2.0

package rules_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

func strPtr(s string) *string { return &s }
func f64Ptr(v float64) *float64 {
	x := v
	return &x
}

// mockCatalogue is a thread-safe test implementation of rules.CatalogueReader
// with invocation counters to prove PredictionCache O(metrics) steady-state hits.
type mockCatalogue struct {
	mu               sync.RWMutex
	gen              uint64
	series           []mockSeries
	metrics          []mockMetric
	ingestDPM        *float64
	visitSeriesCalls atomic.Int64
	visitMetricCalls atomic.Int64
}

type mockSeries struct {
	metricID   uint32
	metricName string
	labels     []pipeline.LabelPair
	labelIDs   []uint32
}

type mockMetric struct {
	metricID     uint32
	name         string
	mtype        pipeline.MetricType
	activeSeries int64
	estimatedDPM *float64
}

func (m *mockCatalogue) Generation() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.gen
}

func (m *mockCatalogue) IngestDPM(_ time.Time) (int64, *float64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var dpm *float64
	if m.ingestDPM != nil {
		v := *m.ingestDPM
		dpm = &v
	}
	return int64(len(m.series)), dpm
}

func (m *mockCatalogue) VisitSeries(fn func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool) {
	m.visitSeriesCalls.Add(1)
	m.mu.RLock()
	snapshot := make([]mockSeries, len(m.series))
	copy(snapshot, m.series)
	m.mu.RUnlock()
	for _, s := range snapshot {
		if !fn(s.metricID, s.metricName, s.labels, s.labelIDs) {
			return
		}
	}
}

func (m *mockCatalogue) VisitMetrics(_ time.Time, fn func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, estimatedDPM *float64) bool) {
	m.visitMetricCalls.Add(1)
	m.mu.RLock()
	snapshot := make([]mockMetric, len(m.metrics))
	copy(snapshot, m.metrics)
	m.mu.RUnlock()
	for _, mt := range snapshot {
		var dpm *float64
		if mt.estimatedDPM != nil {
			v := *mt.estimatedDPM
			dpm = &v
		}
		if !fn(mt.metricID, mt.name, mt.mtype, mt.activeSeries, dpm) {
			return
		}
	}
}

type recordingObserver struct {
	selfobs.NopObserver
	predictCalls atomic.Int64
	lastDur      atomic.Int64
}

func (o *recordingObserver) ObservePredict(d time.Duration) {
	o.predictCalls.Add(1)
	o.lastDur.Store(int64(d))
}

func hasFieldError(errs []rules.FieldError, field, substr string) bool {
	for _, e := range errs {
		if (field == "" || e.Field == field) && (substr == "" || strings.Contains(strings.ToLower(e.Message), strings.ToLower(substr))) {
			return true
		}
	}
	return false
}

func TestJSONRoundTripStarStringAndUnknownFields(t *testing.T) {
	t.Run("distinguishes omitted, empty, and non-empty separator and replacement", func(t *testing.T) {
		raw := `{
			"schema_version": 1,
			"rules": [
				{
					"id": "r-nil",
					"kind": "replace",
					"enabled": true,
					"source_labels": ["a"],
					"regex": "(.*)",
					"target_label": "b"
				},
				{
					"id": "r-empty",
					"kind": "replace",
					"enabled": true,
					"source_labels": ["a", "b"],
					"separator": "",
					"regex": "(.*)",
					"target_label": "c",
					"replacement": ""
				},
				{
					"id": "r-custom",
					"kind": "replace",
					"enabled": true,
					"source_labels": ["a", "b"],
					"separator": "/",
					"regex": "(.*)/(.*)",
					"target_label": "c",
					"replacement": "$2-$1"
				}
			]
		}`

		rs, err := rules.DecodeRuleSetJSON(strings.NewReader(raw))
		if err != nil {
			t.Fatalf("DecodeRuleSetJSON unexpected error: %v", err)
		}
		if len(rs.Rules) != 3 {
			t.Fatalf("got %d rules, want 3", len(rs.Rules))
		}
		if rs.Rules[0].Separator != nil || rs.Rules[0].Replacement != nil {
			t.Fatalf("r-nil: expected nil Separator and Replacement, got sep=%v repl=%v", rs.Rules[0].Separator, rs.Rules[0].Replacement)
		}
		if rs.Rules[1].Separator == nil || *rs.Rules[1].Separator != "" {
			t.Fatalf("r-empty: expected empty non-nil Separator, got %v", rs.Rules[1].Separator)
		}
		if rs.Rules[1].Replacement == nil || *rs.Rules[1].Replacement != "" {
			t.Fatalf("r-empty: expected empty non-nil Replacement, got %v", rs.Rules[1].Replacement)
		}
		if rs.Rules[2].Separator == nil || *rs.Rules[2].Separator != "/" {
			t.Fatalf("r-custom: expected Separator '/', got %v", rs.Rules[2].Separator)
		}
		if rs.Rules[2].Replacement == nil || *rs.Rules[2].Replacement != "$2-$1" {
			t.Fatalf("r-custom: expected Replacement '$2-$1', got %v", rs.Rules[2].Replacement)
		}

		// Round-trip through json.Marshal and DecodeRuleSetJSON.
		encoded, err := json.Marshal(rs)
		if err != nil {
			t.Fatalf("json.Marshal failed: %v", err)
		}
		rs2, err := rules.DecodeRuleSetJSON(strings.NewReader(string(encoded)))
		if err != nil {
			t.Fatalf("round-trip DecodeRuleSetJSON failed: %v", err)
		}
		if rs2.Rules[0].Separator != nil || rs2.Rules[0].Replacement != nil {
			t.Fatalf("round-trip r-nil lost nil pointers")
		}
		if rs2.Rules[1].Separator == nil || *rs2.Rules[1].Separator != "" || rs2.Rules[1].Replacement == nil || *rs2.Rules[1].Replacement != "" {
			t.Fatalf("round-trip r-empty lost empty string pointers")
		}
	})

	t.Run("rejects unknown JSON fields and trailing data", func(t *testing.T) {
		unknown := `{"schema_version": 1, "rules": [], "surprise": true}`
		if _, err := rules.DecodeRuleSetJSON(strings.NewReader(unknown)); err == nil {
			t.Fatal("expected error for unknown top-level field, got nil")
		}
		unknownRule := `{"schema_version": 1, "rules": [{"id":"1","kind":"drop_label","regex":"tmp_.*","extra":1}]}`
		if _, err := rules.DecodeRuleSetJSON(strings.NewReader(unknownRule)); err == nil {
			t.Fatal("expected error for unknown rule field, got nil")
		}
		trailing := `{"schema_version": 1, "rules": []} {"extra": 1}`
		if _, err := rules.DecodeRuleSetJSON(strings.NewReader(trailing)); err == nil {
			t.Fatal("expected error for trailing JSON data, got nil")
		}
	})
}

func TestValidateInvariants(t *testing.T) {
	t.Run("schema version and max rules cap", func(t *testing.T) {
		errs := rules.Validate(rules.RuleSet{SchemaVersion: 2})
		if !hasFieldError(errs, "schema_version", "") {
			t.Fatalf("expected schema_version error, got %+v", errs)
		}

		tooMany := make([]rules.Rule, config.MaxRules+1)
		for i := range tooMany {
			tooMany[i] = rules.Rule{
				ID:        fmt.Sprintf("r-%d", i),
				Kind:      rules.KindDropMetric,
				Enabled:   true,
				Metric:    fmt.Sprintf("m_%d", i),
				MatchType: rules.MatchExact,
			}
		}
		errs = rules.Validate(rules.RuleSet{SchemaVersion: 1, Rules: tooMany})
		if !hasFieldError(errs, "rules", "") {
			t.Fatalf("expected rules cap error, got %+v", errs)
		}
	})

	t.Run("duplicate IDs rejected and EnsureIDs generates RFC 9562 UUIDv4", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "dup-1", Kind: rules.KindDropMetric, Enabled: true, Metric: "a", MatchType: rules.MatchExact},
				{ID: "dup-1", Kind: rules.KindDropMetric, Enabled: true, Metric: "b", MatchType: rules.MatchExact},
			},
		}
		errs := rules.Validate(rs)
		if !hasFieldError(errs, "id", "duplicate") {
			t.Fatalf("expected duplicate id error, got %+v", errs)
		}

		rsEmpty := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "", Kind: rules.KindDropMetric, Enabled: true, Metric: "a", MatchType: rules.MatchExact},
				{ID: "kept", Kind: rules.KindDropMetric, Enabled: true, Metric: "b", MatchType: rules.MatchExact},
				{ID: "", Kind: rules.KindDropMetric, Enabled: true, Metric: "c", MatchType: rules.MatchExact},
			},
		}
		// Empty IDs are permitted during dry-run Validate.
		if errs := rules.Validate(rsEmpty); len(errs) != 0 {
			t.Fatalf("expected empty IDs to pass Validate, got %+v", errs)
		}
		if err := rules.EnsureIDs(&rsEmpty); err != nil {
			t.Fatalf("EnsureIDs failed: %v", err)
		}
		uuidV4Re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
		if !uuidV4Re.MatchString(rsEmpty.Rules[0].ID) {
			t.Fatalf("generated ID %q is not RFC 9562 UUIDv4", rsEmpty.Rules[0].ID)
		}
		if rsEmpty.Rules[1].ID != "kept" {
			t.Fatalf("EnsureIDs overwrote existing ID: got %q", rsEmpty.Rules[1].ID)
		}
		if !uuidV4Re.MatchString(rsEmpty.Rules[2].ID) || rsEmpty.Rules[2].ID == rsEmpty.Rules[0].ID {
			t.Fatalf("generated IDs not distinct valid UUIDv4: %q, %q", rsEmpty.Rules[0].ID, rsEmpty.Rules[2].ID)
		}
	})

	t.Run("__name__ safety across all relevant kinds", func(t *testing.T) {
		cases := []struct {
			name  string
			rule  rules.Rule
			field string
		}{
			{
				name:  "drop_metric_label targeting __name__",
				rule:  rules.Rule{ID: "1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m", MatchType: rules.MatchExact, Label: "__name__"},
				field: "label",
			},
			{
				name:  "drop_label matching __name__ directly",
				rule:  rules.Rule{ID: "2", Kind: rules.KindDropLabel, Enabled: true, Regex: "__name__"},
				field: "regex",
			},
			{
				name:  "drop_label matching __name__ via wildcard",
				rule:  rules.Rule{ID: "3", Kind: rules.KindDropLabel, Enabled: true, Regex: "__.*"},
				field: "regex",
			},
			{
				name:  "keep_labels excluding __name__",
				rule:  rules.Rule{ID: "4", Kind: rules.KindKeepLabels, Enabled: true, Regex: "job|instance"},
				field: "regex",
			},
			{
				name:  "replace clearing __name__ statically",
				rule:  rules.Rule{ID: "5", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "(.*)", TargetLabel: "__name__", Replacement: strPtr("")},
				field: "replacement",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				errs := rules.Validate(rules.RuleSet{SchemaVersion: 1, Rules: []rules.Rule{tc.rule}})
				if !hasFieldError(errs, tc.field, "__name__") {
					t.Fatalf("expected __name__ safety error on field %q, got %+v", tc.field, errs)
				}
			})
		}

		// Valid keep_labels including __name__ and replace renaming __name__ with non-empty replacement.
		validRS := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "k1", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|job"},
				{ID: "r1", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "old_(.*)", TargetLabel: "__name__", Replacement: strPtr("new_$1")},
			},
		}
		if errs := rules.Validate(validRS); len(errs) != 0 {
			t.Fatalf("expected valid __name__ rules, got %+v", errs)
		}
	})

	t.Run("keep_metrics single enabled cap and 500-entry bound", func(t *testing.T) {
		twoEnabled := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "km1", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"a"}},
				{ID: "km2", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"b"}},
			},
		}
		if errs := rules.Validate(twoEnabled); !hasFieldError(errs, "kind", "keep_metrics") {
			t.Fatalf("expected single enabled keep_metrics error, got %+v", errs)
		}

		// One enabled + one disabled is permitted.
		oneEnabledOneDisabled := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "km1", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"a"}},
				{ID: "km2", Kind: rules.KindKeepMetrics, Enabled: false, Metrics: []string{"b"}},
			},
		}
		if errs := rules.Validate(oneEnabledOneDisabled); len(errs) != 0 {
			t.Fatalf("expected 1 enabled + 1 disabled keep_metrics to be valid, got %+v", errs)
		}

		// Exactly 500 entries allowed; 501 rejected; 0 rejected.
		m500 := make([]string, config.MaxKeepMetricsEntries)
		for i := range m500 {
			m500[i] = fmt.Sprintf("metric_%03d", i)
		}
		if errs := rules.Validate(rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "km500", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: m500}},
		}); len(errs) != 0 {
			t.Fatalf("expected 500 keep_metrics entries to pass, got %+v", errs)
		}

		m501 := append(append([]string(nil), m500...), "metric_500")
		if errs := rules.Validate(rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "km501", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: m501}},
		}); !hasFieldError(errs, "metrics", "") {
			t.Fatalf("expected 501 keep_metrics error, got %+v", errs)
		}

		if errs := rules.Validate(rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "km0", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: nil}},
		}); !hasFieldError(errs, "metrics", "") {
			t.Fatalf("expected empty keep_metrics error, got %+v", errs)
		}
	})

	t.Run("aggregations validation and conflict detection", func(t *testing.T) {
		// All 5 verified AM aggregations pass on drop_metric_label.
		valid := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:           "a1",
					Kind:         rules.KindDropMetricLabel,
					Enabled:      true,
					Metric:       "app_requests_total",
					MatchType:    rules.MatchExact,
					Label:        "pod",
					Aggregations: []string{"sum:counter", "sum", "min", "max", "count"},
				},
				{
					// Same (metric, match_type) and equivalent aggregation set in different order.
					ID:           "a2",
					Kind:         rules.KindDropMetricLabel,
					Enabled:      true,
					Metric:       "app_requests_total",
					MatchType:    rules.MatchExact,
					Label:        "instance",
					Aggregations: []string{"count", "max", "min", "sum", "sum:counter"},
				},
			},
		}
		if errs := rules.Validate(valid); len(errs) != 0 {
			t.Fatalf("expected valid aggregations, got %+v", errs)
		}

		// Invalid aggregation name rejected.
		badName := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{{
				ID:           "bad",
				Kind:         rules.KindDropMetricLabel,
				Enabled:      true,
				Metric:       "m",
				MatchType:    rules.MatchExact,
				Label:        "pod",
				Aggregations: []string{"avg"},
			}},
		}
		if errs := rules.Validate(badName); !hasFieldError(errs, "aggregations", "") {
			t.Fatalf("expected invalid aggregation name error, got %+v", errs)
		}

		// Aggregations on non-drop_metric_label rejected.
		wrongKind := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{{
				ID:           "wk",
				Kind:         rules.KindDropMetric,
				Enabled:      true,
				Metric:       "m",
				MatchType:    rules.MatchExact,
				Aggregations: []string{"sum"},
			}},
		}
		if errs := rules.Validate(wrongKind); !hasFieldError(errs, "aggregations", "") {
			t.Fatalf("expected aggregations disallowed on drop_metric, got %+v", errs)
		}

		// Differing non-empty aggregations on same (metric, match_type) rejected.
		conflict := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "c1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m", MatchType: rules.MatchPrefix, Label: "pod", Aggregations: []string{"sum"}},
				{ID: "c2", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m", MatchType: rules.MatchPrefix, Label: "node", Aggregations: []string{"sum", "count"}},
			},
		}
		if errs := rules.Validate(conflict); !hasFieldError(errs, "aggregations", "conflict") {
			t.Fatalf("expected conflicting aggregations error, got %+v", errs)
		}

		// Disabled conflicting rule does not conflict.
		conflict.Rules[1].Enabled = false
		if errs := rules.Validate(conflict); len(errs) != 0 {
			t.Fatalf("expected disabled rule not to trigger aggregation conflict, got %+v", errs)
		}
	})

	t.Run("field size caps, regex caps, source_labels cap, match_type, and UTF-8 labels", func(t *testing.T) {
		over4k := strings.Repeat("a", config.MaxRuleFieldBytes+1)
		over1k := strings.Repeat("a", config.MaxRegexLength+1)

		// Oversized comment
		if errs := rules.Validate(rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "1", Kind: rules.KindDropMetric, Enabled: true, Metric: "m", MatchType: rules.MatchExact, Comment: over4k}},
		}); !hasFieldError(errs, "comment", "") {
			t.Fatalf("expected comment cap error, got %+v", errs)
		}

		// Oversized user regex (>1024)
		if errs := rules.Validate(rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "1", Kind: rules.KindDropLabel, Enabled: true, Regex: over1k}},
		}); !hasFieldError(errs, "regex", "") {
			t.Fatalf("expected regex cap error, got %+v", errs)
		}

		// Oversized drop_metric regex (>1024)
		if errs := rules.Validate(rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "1", Kind: rules.KindDropMetric, Enabled: true, Metric: over1k, MatchType: rules.MatchRegex}},
		}); !hasFieldError(errs, "metric", "") {
			t.Fatalf("expected drop_metric regex cap error, got %+v", errs)
		}

		// Invalid RE2 syntax
		if errs := rules.Validate(rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "1", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "[unclosed"}},
		}); !hasFieldError(errs, "regex", "") {
			t.Fatalf("expected invalid regex error, got %+v", errs)
		}

		// drop_metric_label rejects match_type=regex
		if errs := rules.Validate(rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m.*", MatchType: rules.MatchRegex, Label: "pod"}},
		}); !hasFieldError(errs, "match_type", "") {
			t.Fatalf("expected drop_metric_label match_type regex rejection, got %+v", errs)
		}

		// SourceLabels > 16 rejected
		sl17 := make([]string, config.MaxRuleSourceLabels+1)
		for i := range sl17 {
			sl17[i] = fmt.Sprintf("l%d", i)
		}
		if errs := rules.Validate(rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "1", Kind: rules.KindReplace, Enabled: true, SourceLabels: sl17, Regex: "(.*)", TargetLabel: "out"}},
		}); !hasFieldError(errs, "source_labels", "") {
			t.Fatalf("expected source_labels cap error, got %+v", errs)
		}

		// UTF-8 valid labels accepted; control chars and invalid UTF-8 rejected.
		if !rules.IsValidLabelName("k8s.pod.name/日本語$1") {
			t.Fatal("expected UTF-8 label name to be valid")
		}
		if rules.IsLegacyLabelName("k8s.pod.name") {
			t.Fatal("expected dotted label name to be non-legacy")
		}
		if !rules.IsLegacyLabelName("http_requests_total") {
			t.Fatal("expected classic ASCII label name to be legacy")
		}
		for _, bad := range []string{"", "bad\nlabel", "bad\x00label", "bad\x7flabel", string([]byte{0xff, 0xfe})} {
			if rules.IsValidLabelName(bad) {
				t.Fatalf("expected %q to be invalid label name", bad)
			}
		}
	})
}

func TestCompileAndRelabelSemantics(t *testing.T) {
	t.Run("keep_metrics merges, deduplicates, sorts, and escapes metacharacters", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:      "km",
					Kind:    rules.KindKeepMetrics,
					Enabled: true,
					Metrics: []string{"http.requests.total", "go_gc_seconds", "http.requests.total", "app+count"},
				},
			},
		}
		compiled, err := rules.Compile(rs)
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		steps := compiled.Steps()
		if len(steps) != 1 {
			t.Fatalf("got %d steps, want 1", len(steps))
		}
		wantRegex := `app\+count|go_gc_seconds|http\.requests\.total`
		if steps[0].RawRegex != wantRegex {
			t.Fatalf("got keep_metrics RawRegex %q, want %q", steps[0].RawRegex, wantRegex)
		}

		// Exact matches kept; regex-metacharacter lookalikes dropped.
		kept := compiled.Eval([]pipeline.LabelPair{{Name: "__name__", Value: "http.requests.total"}})
		if !kept.Keep {
			t.Fatal("expected exact http.requests.total to be kept")
		}
		dropped := compiled.Eval([]pipeline.LabelPair{{Name: "__name__", Value: "httpXrequestsXtotal"}})
		if dropped.Keep {
			t.Fatal("expected unescaped dot lookalike httpXrequestsXtotal to be dropped")
		}
	})

	t.Run("dollar escaping strictly on drop_metric_label and not replace", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:        "dml-dollar",
					Kind:      rules.KindDropMetricLabel,
					Enabled:   true,
					Metric:    "billing_usage",
					MatchType: rules.MatchExact,
					Label:     "cost$1_usd",
				},
				{
					ID:           "rep-capture",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"raw"},
					Regex:        "([a-z]+):([0-9]+)",
					TargetLabel:  "k_$1",
					Replacement:  strPtr("v_$2"),
				},
			},
		}
		compiled, err := rules.Compile(rs)
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		steps := compiled.Steps()
		if steps[0].TargetLabel != "cost$$1_usd" {
			t.Fatalf("drop_metric_label TargetLabel = %q, want %q", steps[0].TargetLabel, "cost$$1_usd")
		}
		if steps[1].TargetLabel != "k_$1" || steps[1].Replacement != "v_$2" {
			t.Fatalf("replace unexpectedly escaped $: target=%q repl=%q", steps[1].TargetLabel, steps[1].Replacement)
		}

		res := compiled.Eval([]pipeline.LabelPair{
			{Name: "__name__", Value: "billing_usage"},
			{Name: "cost$1_usd", Value: "100"},
			{Name: "raw", Value: "tier:42"},
		})
		if !res.Keep {
			t.Fatal("expected series to be kept")
		}
		want := []pipeline.LabelPair{
			{Name: "__name__", Value: "billing_usage"},
			{Name: "k_tier", Value: "v_42"},
			{Name: "raw", Value: "tier:42"},
		}
		if len(res.Labels) != len(want) {
			t.Fatalf("got labels %+v, want %+v", res.Labels, want)
		}
		for i := range want {
			if res.Labels[i] != want[i] {
				t.Fatalf("label[%d] = %+v, want %+v", i, res.Labels[i], want[i])
			}
		}
	})

	t.Run("dot-all multiline matching (?s:...)", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:      "drop-multiline",
					Kind:    rules.KindDropSeries,
					Enabled: true,
					Label:   "msg",
					Regex:   "error:.*",
				},
			},
		}
		compiled, err := rules.Compile(rs)
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		res := compiled.Eval([]pipeline.LabelPair{
			{Name: "__name__", Value: "app_logs"},
			{Name: "msg", Value: "error: line1\nline2\nline3"},
		})
		if res.Keep {
			t.Fatal("expected (?s:...) dot-all regex to match multiline label value and drop series")
		}
		if res.DroppedByRuleID != "drop-multiline" {
			t.Fatalf("DroppedByRuleID = %q, want drop-multiline", res.DroppedByRuleID)
		}
	})

	t.Run("dynamic replace clearing __name__ drops series with warning flag", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:           "dyn-clear",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"override"},
					Regex:        "(.*)",
					TargetLabel:  "__name__",
					Replacement:  strPtr("$1"),
				},
			},
		}
		compiled, err := rules.Compile(rs)
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		// override label is absent -> val == "" -> $1 == "" -> __name__ deleted -> dropped!
		res := compiled.Eval([]pipeline.LabelPair{
			{Name: "__name__", Value: "orig_metric"},
			{Name: "job", Value: "api"},
		})
		if res.Keep {
			t.Fatal("expected series whose __name__ became empty to be dropped")
		}
		if !res.ClearedMetricName {
			t.Fatal("expected ClearedMetricName == true")
		}
		if res.DroppedByRuleID != "dyn-clear" {
			t.Fatalf("DroppedByRuleID = %q, want dyn-clear", res.DroppedByRuleID)
		}
	})

	t.Run("Compile returns ValidationError on invalid RuleSet", func(t *testing.T) {
		_, err := rules.Compile(rules.RuleSet{SchemaVersion: 99})
		var valErr *rules.ValidationError
		if !errors.As(err, &valErr) || len(valErr.Errors) == 0 {
			t.Fatalf("expected *rules.ValidationError, got %T: %v", err, err)
		}
	})

	t.Run("replace explicit empty separator and empty replacement vs defaults", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID:           "default-sep-repl",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"a", "b"},
					Regex:        "(.*)",
					TargetLabel:  "joined_default",
				},
				{
					ID:           "empty-sep",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"a", "b"},
					Separator:    strPtr(""),
					Regex:        "(.*)",
					TargetLabel:  "joined_empty",
				},
				{
					ID:           "empty-repl-deletes",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"b"},
					Regex:        "two",
					TargetLabel:  "b",
					Replacement:  strPtr(""),
				},
			},
		}
		compiled, err := rules.Compile(rs)
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		res := compiled.Eval([]pipeline.LabelPair{
			{Name: "__name__", Value: "m"},
			{Name: "a", Value: "one"},
			{Name: "b", Value: "two"},
		})
		if !res.Keep {
			t.Fatal("expected series kept")
		}
		want := []pipeline.LabelPair{
			{Name: "__name__", Value: "m"},
			{Name: "a", Value: "one"},
			{Name: "joined_default", Value: "one;two"},
			{Name: "joined_empty", Value: "onetwo"},
		}
		if len(res.Labels) != len(want) {
			t.Fatalf("got %+v, want %+v", res.Labels, want)
		}
		for i := range want {
			if res.Labels[i] != want[i] {
				t.Fatalf("label[%d] = %+v, want %+v", i, res.Labels[i], want[i])
			}
		}
	})
}

func TestPredictCostShapeAndCollisions(t *testing.T) {
	t.Run("design doc 4200-series Alloy cost-shape and collision example", func(t *testing.T) {
		cat := &mockCatalogue{gen: 1}
		// 1) app_http_requests_total: 2,000 series (500 endpoints x 4 pods), 4 DPM/series = 8,000 DPM.
		var id uint32 = 1
		for e := 0; e < 500; e++ {
			for p := 0; p < 4; p++ {
				cat.series = append(cat.series, mockSeries{
					metricID:   id,
					metricName: "app_http_requests_total",
					labels: []pipeline.LabelPair{
						{Name: "__name__", Value: "app_http_requests_total"},
						{Name: "endpoint", Value: fmt.Sprintf("/v1/item/%d", e)},
						{Name: "pod", Value: fmt.Sprintf("pod-%d", p)},
					},
					labelIDs: []uint32{1, 2, 3},
				})
			}
		}
		cat.metrics = append(cat.metrics, mockMetric{
			metricID:     id,
			name:         "app_http_requests_total",
			mtype:        pipeline.MetricTypeCounter,
			activeSeries: 2000,
			estimatedDPM: f64Ptr(8000.0),
		})

		// 2) debug_trace_events: 1,800 series, 4 DPM/series = 7,200 DPM.
		id = 2
		for i := 0; i < 1800; i++ {
			cat.series = append(cat.series, mockSeries{
				metricID:   id,
				metricName: "debug_trace_events",
				labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "debug_trace_events"},
					{Name: "span", Value: fmt.Sprintf("s-%d", i)},
				},
				labelIDs: []uint32{1, 4},
			})
		}
		cat.metrics = append(cat.metrics, mockMetric{
			metricID:     id,
			name:         "debug_trace_events",
			mtype:        pipeline.MetricTypeCounter,
			activeSeries: 1800,
			estimatedDPM: f64Ptr(7200.0),
		})

		// 3) 36 unchanged metrics totaling 400 series, 4 DPM/series = 1,600 DPM.
		remaining := 400
		for mIdx := 0; mIdx < 36; mIdx++ {
			id = uint32(3 + mIdx)
			n := 11
			if mIdx == 35 {
				n = remaining
			}
			remaining -= n
			name := fmt.Sprintf("stable_metric_%02d", mIdx)
			for i := 0; i < n; i++ {
				cat.series = append(cat.series, mockSeries{
					metricID:   id,
					metricName: name,
					labels: []pipeline.LabelPair{
						{Name: "__name__", Value: name},
						{Name: "instance", Value: fmt.Sprintf("node-%d", i)},
					},
					labelIDs: []uint32{1, 5},
				})
			}
			cat.metrics = append(cat.metrics, mockMetric{
				metricID:     id,
				name:         name,
				mtype:        pipeline.MetricTypeGauge,
				activeSeries: int64(n),
				estimatedDPM: f64Ptr(float64(n * 4)),
			})
		}
		cat.ingestDPM = f64Ptr(16800.0)

		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r-drop", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_", MatchType: rules.MatchPrefix},
				{ID: "r-pod", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_http_requests_total", MatchType: rules.MatchExact, Label: "pod"},
			},
		}

		obs := &recordingObserver{}
		pred, err := rules.Predict(cat, rs, 1.0, time.Now(), obs)
		if err != nil {
			t.Fatalf("Predict failed: %v", err)
		}
		if obs.predictCalls.Load() != 1 {
			t.Fatalf("ObservePredict calls = %d, want 1", obs.predictCalls.Load())
		}
		if pred.BeforeSeries != 4200 || pred.DroppedSeries != 1800 || pred.CollapsedSeries != 1500 || pred.AfterSeries != 900 {
			t.Fatalf("counts mismatch: before=%d dropped=%d collapsed=%d after=%d",
				pred.BeforeSeries, pred.DroppedSeries, pred.CollapsedSeries, pred.AfterSeries)
		}
		if math.Abs(pred.BeforeBillableEquiv-16800.0) > 1e-6 {
			t.Fatalf("BeforeBillableEquiv = %v, want 16800", pred.BeforeBillableEquiv)
		}
		if pred.AlloyProjectedDPM == nil || math.Abs(*pred.AlloyProjectedDPM-9600.0) > 1e-6 {
			t.Fatalf("AlloyProjectedDPM = %v, want 9600", pred.AlloyProjectedDPM)
		}
		if math.Abs(pred.AlloyBillableEquiv-9600.0) > 1e-6 {
			t.Fatalf("AlloyBillableEquiv = %v, want 9600", pred.AlloyBillableEquiv)
		}
		if pred.DroppedByRule["r-drop"] != 1800 {
			t.Fatalf("DroppedByRule[r-drop] = %d, want 1800", pred.DroppedByRule["r-drop"])
		}
		if pred.CollapsedByRule["r-pod"] != 1500 {
			t.Fatalf("CollapsedByRule[r-pod] = %d, want 1500", pred.CollapsedByRule["r-pod"])
		}
		if len(pred.CollisionWarnings) != 1 {
			t.Fatalf("got %d collision warnings, want 1: %+v", len(pred.CollisionWarnings), pred.CollisionWarnings)
		}
		cw := pred.CollisionWarnings[0]
		if cw.Metric != "app_http_requests_total" || cw.SeriesCount != 1500 || len(cw.DroppedLabels) != 1 || cw.DroppedLabels[0] != "pod" {
			t.Fatalf("unexpected collision warning: %+v", cw)
		}
		// Verify per-metric MetricPrediction for M5 MetricRow.AfterSeries.
		mp1 := pred.Metrics[1]
		if mp1.ActiveSeries != 2000 || mp1.DroppedSeries != 0 || mp1.SurvivingPreCollapse != 2000 || mp1.AfterSeries != 500 {
			t.Fatalf("metric 1 prediction mismatch: %+v", mp1)
		}
		if mp1.AlloyProjectedDPM == nil || math.Abs(*mp1.AlloyProjectedDPM-8000.0) > 1e-6 {
			t.Fatalf("metric 1 AlloyProjectedDPM = %v, want 8000", mp1.AlloyProjectedDPM)
		}
		mp2 := pred.Metrics[2]
		if mp2.ActiveSeries != 1800 || mp2.DroppedSeries != 1800 || mp2.SurvivingPreCollapse != 0 || mp2.AfterSeries != 0 {
			t.Fatalf("metric 2 prediction mismatch: %+v", mp2)
		}
	})

	t.Run("nil DPM (single exposition scrape) leaves AlloyProjectedDPM nil", func(t *testing.T) {
		cat := &mockCatalogue{
			gen: 1,
			series: []mockSeries{
				{metricID: 1, metricName: "m", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "a", Value: "1"}}, labelIDs: []uint32{1, 2}},
				{metricID: 1, metricName: "m", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "a", Value: "2"}}, labelIDs: []uint32{1, 2}},
			},
			metrics: []mockMetric{
				{metricID: 1, name: "m", mtype: pipeline.MetricTypeGauge, activeSeries: 2, estimatedDPM: nil},
			},
			ingestDPM: nil,
		}
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m", MatchType: rules.MatchExact, Label: "a"},
			},
		}
		pred, err := rules.Predict(cat, rs, 1.0, time.Now(), nil)
		if err != nil {
			t.Fatalf("Predict failed: %v", err)
		}
		if pred.AlloyProjectedDPM != nil {
			t.Fatalf("expected nil AlloyProjectedDPM, got %v", *pred.AlloyProjectedDPM)
		}
		if pred.BeforeBillableEquiv != 2 || pred.AlloyBillableEquiv != 1 {
			t.Fatalf("expected before=2 after=1 billable equiv, got %v, %v", pred.BeforeBillableEquiv, pred.AlloyBillableEquiv)
		}
	})

	t.Run("collision attribution fallback when unmutated series collides with mutated entry", func(t *testing.T) {
		// Series 1 has pod="p1" (mutated by r-pod -> {__name__="m", env="prod"}).
		// Series 2 already lacks pod (unmutated -> {__name__="m", env="prod"}).
		// Test BOTH visit orders!
		sMutated := mockSeries{
			metricID: 1, metricName: "m",
			labels:   []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "env", Value: "prod"}, {Name: "pod", Value: "secret-pod-1"}},
			labelIDs: []uint32{1, 2, 3},
		}
		sUnmutated := mockSeries{
			metricID: 1, metricName: "m",
			labels:   []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "env", Value: "prod"}},
			labelIDs: []uint32{1, 2},
		}
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r-pod", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m", MatchType: rules.MatchExact, Label: "pod"},
			},
		}

		for _, tc := range []struct {
			name   string
			series []mockSeries
		}{
			{"mutated-first", []mockSeries{sMutated, sUnmutated}},
			{"unmutated-first", []mockSeries{sUnmutated, sMutated}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cat := &mockCatalogue{
					gen:     1,
					series:  tc.series,
					metrics: []mockMetric{{metricID: 1, name: "m", activeSeries: 2}},
				}
				pred, err := rules.Predict(cat, rs, 1.0, time.Now(), nil)
				if err != nil {
					t.Fatalf("Predict failed: %v", err)
				}
				if pred.CollapsedSeries != 1 {
					t.Fatalf("CollapsedSeries = %d, want 1", pred.CollapsedSeries)
				}
				if pred.CollapsedByRule["r-pod"] != 1 {
					t.Fatalf("CollapsedByRule[r-pod] = %d, want 1", pred.CollapsedByRule["r-pod"])
				}
				// Ensure collision warning is content-free (no label value "secret-pod-1").
				raw, _ := json.Marshal(pred.CollisionWarnings)
				if strings.Contains(string(raw), "secret-pod-1") {
					t.Fatalf("collision warning leaked label value: %s", string(raw))
				}
				if len(pred.CollisionWarnings) != 1 || len(pred.CollisionWarnings[0].DroppedLabels) != 1 || pred.CollisionWarnings[0].DroppedLabels[0] != "pod" {
					t.Fatalf("unexpected collision warning: %+v", pred.CollisionWarnings)
				}
			})
		}
	})

	t.Run("collision warnings capped at 20 content-free entries", func(t *testing.T) {
		cat := &mockCatalogue{gen: 1}
		for i := 1; i <= 30; i++ {
			name := fmt.Sprintf("metric_%02d", i)
			for p := 0; p < 2; p++ {
				cat.series = append(cat.series, mockSeries{
					metricID:   uint32(i),
					metricName: name,
					labels: []pipeline.LabelPair{
						{Name: "__name__", Value: name},
						{Name: "pod", Value: fmt.Sprintf("pod-%d", p)},
					},
					labelIDs: []uint32{1, 2},
				})
			}
			cat.metrics = append(cat.metrics, mockMetric{metricID: uint32(i), name: name, activeSeries: 2})
		}
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "ld", Kind: rules.KindDropLabel, Enabled: true, Regex: "pod"}},
		}
		pred, err := rules.Predict(cat, rs, 1.0, time.Now(), nil)
		if err != nil {
			t.Fatalf("Predict failed: %v", err)
		}
		if len(pred.CollisionWarnings) != rules.MaxCollisionWarnings {
			t.Fatalf("got %d collision warnings, want cap %d", len(pred.CollisionWarnings), rules.MaxCollisionWarnings)
		}
	})

	t.Run("memoisation stays exact after __name__-mutating replace and newly added labels", func(t *testing.T) {
		// Two series share metricID=1 ("m"), one has route="dropme", one has route="keepme".
		// Step 1: replace rewrites __name__ based on route.
		// Step 2: drop_metric drops __name__ == "m_dropme".
		// Step 3: replace adds dynamic label tmp_dyn="x".
		// Step 4: labeldrop drops tmp_.*.
		cat := &mockCatalogue{
			gen: 1,
			series: []mockSeries{
				{
					metricID: 1, metricName: "m",
					labels:   []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "route", Value: "dropme"}},
					labelIDs: []uint32{1, 2},
				},
				{
					metricID: 1, metricName: "m",
					labels:   []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "route", Value: "keepme"}},
					labelIDs: []uint32{1, 2},
				},
			},
			metrics: []mockMetric{{metricID: 1, name: "m", activeSeries: 2}},
		}
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{
					ID: "rename", Kind: rules.KindReplace, Enabled: true,
					SourceLabels: []string{"__name__", "route"}, Separator: strPtr("_"),
					Regex: "(.*)", TargetLabel: "__name__", Replacement: strPtr("$1"),
				},
				{
					ID: "drop-renamed", Kind: rules.KindDropMetric, Enabled: true,
					Metric: "m_dropme", MatchType: rules.MatchExact,
				},
				{
					ID: "add-tmp", Kind: rules.KindReplace, Enabled: true,
					SourceLabels: []string{"route"}, Regex: "(.*)", TargetLabel: "tmp_dyn", Replacement: strPtr("$1"),
				},
				{
					ID: "drop-tmp", Kind: rules.KindDropLabel, Enabled: true,
					Regex: "tmp_.*",
				},
			},
		}
		pred, err := rules.Predict(cat, rs, 1.0, time.Now(), nil)
		if err != nil {
			t.Fatalf("Predict failed: %v", err)
		}
		if pred.DroppedSeries != 1 || pred.AfterSeries != 1 || pred.DroppedByRule["drop-renamed"] != 1 {
			t.Fatalf("unexpected memoisation result: dropped=%d after=%d byRule=%+v", pred.DroppedSeries, pred.AfterSeries, pred.DroppedByRule)
		}
	})

	t.Run("dynamic replace clearing __name__ records drop, warning, and reduces Alloy DPM", func(t *testing.T) {
		cat := &mockCatalogue{
			gen: 1,
			series: []mockSeries{
				{metricID: 1, metricName: "m", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "override", Value: "renamed"}}, labelIDs: []uint32{1, 2}},
				{metricID: 1, metricName: "m", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m"}}, labelIDs: []uint32{1}},
			},
			metrics:   []mockMetric{{metricID: 1, name: "m", activeSeries: 2, estimatedDPM: f64Ptr(10.0)}},
			ingestDPM: f64Ptr(10.0),
		}
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{{
				ID: "dyn-name", Kind: rules.KindReplace, Enabled: true,
				SourceLabels: []string{"override"}, Regex: "(.*)", TargetLabel: "__name__",
			}},
		}
		pred, err := rules.Predict(cat, rs, 1.0, time.Now(), nil)
		if err != nil {
			t.Fatalf("Predict failed: %v", err)
		}
		if pred.DroppedSeries != 1 || pred.AfterSeries != 1 {
			t.Fatalf("got dropped=%d after=%d, want 1 and 1", pred.DroppedSeries, pred.AfterSeries)
		}
		if pred.ClearedNameWarnings != 1 || pred.ClearedNameByRule["dyn-name"] != 1 || pred.DroppedByRule["dyn-name"] != 1 {
			t.Fatalf("unexpected cleared name tracking: warnings=%d byRule=%+v dropped=%+v",
				pred.ClearedNameWarnings, pred.ClearedNameByRule, pred.DroppedByRule)
		}
		if pred.AlloyProjectedDPM == nil || math.Abs(*pred.AlloyProjectedDPM-5.0) > 1e-6 {
			t.Fatalf("AlloyProjectedDPM = %v, want 5.0", pred.AlloyProjectedDPM)
		}
	})
}

func TestPredictionCacheLifecycleAndConcurrency(t *testing.T) {
	cat := &mockCatalogue{
		gen: 10,
		series: []mockSeries{
			{metricID: 1, metricName: "req", labels: []pipeline.LabelPair{{Name: "__name__", Value: "req"}, {Name: "pod", Value: "a"}}, labelIDs: []uint32{1, 2}},
			{metricID: 1, metricName: "req", labels: []pipeline.LabelPair{{Name: "__name__", Value: "req"}, {Name: "pod", Value: "b"}}, labelIDs: []uint32{1, 2}},
			{metricID: 2, metricName: "dbg", labels: []pipeline.LabelPair{{Name: "__name__", Value: "dbg"}}, labelIDs: []uint32{1}},
		},
		metrics: []mockMetric{
			{metricID: 1, name: "req", activeSeries: 2, estimatedDPM: f64Ptr(10.0)},
			{metricID: 2, name: "dbg", activeSeries: 1, estimatedDPM: f64Ptr(20.0)},
		},
		ingestDPM: f64Ptr(30.0),
	}

	rs1 := rules.RuleSet{
		SchemaVersion: 1,
		Rules:         []rules.Rule{{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Metric: "dbg", MatchType: rules.MatchExact}},
	}
	c1, err := rules.Compile(rs1)
	if err != nil {
		t.Fatalf("Compile rs1 failed: %v", err)
	}

	obs := &recordingObserver{}
	cache := rules.NewPredictionCache(obs)
	now := time.Now()

	// 1. Cold miss: runs full VisitSeries pass.
	p1 := cache.Get(cat, c1, 1, 1.0, now)
	if cat.visitSeriesCalls.Load() != 1 {
		t.Fatalf("visitSeriesCalls = %d, want 1", cat.visitSeriesCalls.Load())
	}
	if p1.AfterSeries != 2 || p1.AlloyProjectedDPM == nil || *p1.AlloyProjectedDPM != 10.0 {
		t.Fatalf("p1 mismatch: after=%d dpm=%v", p1.AfterSeries, p1.AlloyProjectedDPM)
	}

	// 2. Steady-state DPM update with unchanged generation & rulesRevision:
	// MUST NOT call VisitSeries again; MUST recompute DPM & billable in O(metrics)!
	cat.mu.Lock()
	cat.metrics[0].estimatedDPM = f64Ptr(50.0)
	cat.metrics[1].estimatedDPM = f64Ptr(100.0)
	cat.ingestDPM = f64Ptr(150.0)
	cat.mu.Unlock()

	p2 := cache.Get(cat, c1, 1, 2.0, now.Add(time.Second))
	if cat.visitSeriesCalls.Load() != 1 {
		t.Fatalf("expected cache hit without VisitSeries, got %d calls", cat.visitSeriesCalls.Load())
	}
	if p2.AlloyProjectedDPM == nil || math.Abs(*p2.AlloyProjectedDPM-50.0) > 1e-6 {
		t.Fatalf("p2 AlloyProjectedDPM = %v, want 50.0", p2.AlloyProjectedDPM)
	}
	if math.Abs(p2.AlloyBillableEquiv-25.0) > 1e-6 { // max(2, 50/2) = 25
		t.Fatalf("p2 AlloyBillableEquiv = %v, want 25.0", p2.AlloyBillableEquiv)
	}
	if math.Abs(p2.BeforeBillableEquiv-75.0) > 1e-6 { // max(3, 150/2) = 75
		t.Fatalf("p2 BeforeBillableEquiv = %v, want 75.0", p2.BeforeBillableEquiv)
	}

	// Mutating returned prediction maps must not affect subsequent cached reads.
	p2.DroppedByRule["r1"] = 9999
	p2Check := cache.Get(cat, c1, 1, 2.0, now.Add(2*time.Second))
	if p2Check.DroppedByRule["r1"] != 1 {
		t.Fatalf("cached map mutated by caller: got %d, want 1", p2Check.DroppedByRule["r1"])
	}

	// 3. Rule edit bumps rulesRevision -> immediate fresh pass (no debounce).
	rs2 := rules.RuleSet{SchemaVersion: 1, Rules: nil}
	c2, err := rules.Compile(rs2)
	if err != nil {
		t.Fatalf("Compile rs2 failed: %v", err)
	}
	p3 := cache.Get(cat, c2, 2, 1.0, now.Add(3*time.Second))
	if cat.visitSeriesCalls.Load() != 2 {
		t.Fatalf("expected immediate cache refresh on rule edit, visitSeriesCalls=%d", cat.visitSeriesCalls.Load())
	}
	if p3.AfterSeries != 3 || p3.DroppedSeries != 0 {
		t.Fatalf("p3 mismatch after clearing rules: after=%d dropped=%d", p3.AfterSeries, p3.DroppedSeries)
	}

	// 4. Generation change alone -> cached topology until the pass at +3s is
	// PredictionChurnInterval old, then a fresh pass (#117).
	cat.mu.Lock()
	cat.gen = 11
	cat.mu.Unlock()
	_ = cache.Get(cat, c2, 2, 1.0, now.Add(4*time.Second))
	if cat.visitSeriesCalls.Load() != 2 {
		t.Fatalf("expected cached topology within the churn interval, visitSeriesCalls=%d", cat.visitSeriesCalls.Load())
	}
	_ = cache.Get(cat, c2, 2, 1.0, now.Add(3*time.Second+config.PredictionChurnInterval))
	if cat.visitSeriesCalls.Load() != 3 {
		t.Fatalf("expected cache refresh on generation bump after the churn interval, visitSeriesCalls=%d", cat.visitSeriesCalls.Load())
	}

	// 5. Concurrent access under -race.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				rev := uint64(2 + (i+j)%2)
				compiled := c2
				if rev == 3 {
					compiled = c1
				}
				res := cache.Get(cat, compiled, rev, 1.0, now)
				res.DroppedByRule["mut"] = 1
			}
		}(g)
	}
	wg.Wait()
}

// TestPredictionCacheChurnInterval checks the #117 churn interval: a change in
// the series-set generation alone is served from the cache (with live DPM)
// until the cached pass is config.PredictionChurnInterval old, while a rule
// edit, Invalidate (workspace reset), and a clock that moved backwards always
// recompute.
func TestPredictionCacheChurnInterval(t *testing.T) {
	series := func(pod string) mockSeries {
		return mockSeries{metricID: 1, metricName: "req", labels: []pipeline.LabelPair{{Name: "__name__", Value: "req"}, {Name: "pod", Value: pod}}, labelIDs: []uint32{1, 2}}
	}
	cat := &mockCatalogue{
		gen:     1,
		series:  []mockSeries{series("a")},
		metrics: []mockMetric{{metricID: 1, name: "req", activeSeries: 1, estimatedDPM: f64Ptr(10.0)}},
	}
	compiled, err := rules.Compile(rules.RuleSet{SchemaVersion: 1})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	cache := rules.NewPredictionCache(nil)
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

	addSeries := func(pod string) {
		cat.mu.Lock()
		cat.series = append(cat.series, series(pod))
		cat.gen++
		cat.mu.Unlock()
	}
	expect := func(step string, p rules.Prediction, wantBefore int64, wantPasses int64) {
		t.Helper()
		if got := cat.visitSeriesCalls.Load(); got != wantPasses {
			t.Fatalf("%s: full passes = %d, want %d", step, got, wantPasses)
		}
		if p.BeforeSeries != wantBefore {
			t.Fatalf("%s: BeforeSeries = %d, want %d", step, p.BeforeSeries, wantBefore)
		}
	}

	expect("cold", cache.Get(cat, compiled, 1, 1.0, t0), 1, 1)

	// Series churn inside the interval serves the cached topology with live DPM.
	addSeries("b")
	cat.mu.Lock()
	cat.metrics[0].estimatedDPM = f64Ptr(40.0)
	cat.mu.Unlock()
	p := cache.Get(cat, compiled, 1, 1.0, t0.Add(config.PredictionChurnInterval-time.Nanosecond))
	expect("churn inside interval", p, 1, 1)
	if p.AlloyProjectedDPM == nil || *p.AlloyProjectedDPM != 40.0 {
		t.Fatalf("churn inside interval: AlloyProjectedDPM = %v, want live 40", p.AlloyProjectedDPM)
	}

	// Once the cached pass is PredictionChurnInterval old, churn recomputes.
	tRecompute := t0.Add(config.PredictionChurnInterval)
	expect("churn at interval", cache.Get(cat, compiled, 1, 1.0, tRecompute), 2, 2)

	// A rule edit recomputes at once, even inside the interval.
	addSeries("c")
	expect("rule edit", cache.Get(cat, compiled, 2, 1.0, tRecompute.Add(time.Second)), 3, 3)

	// Invalidate (workspace reset) recomputes at once, even inside the interval.
	addSeries("d")
	cache.Invalidate()
	expect("invalidate", cache.Get(cat, compiled, 2, 1.0, tRecompute.Add(2*time.Second)), 4, 4)

	// Without churn the cache is served however old it is.
	expect("no churn", cache.Get(cat, compiled, 2, 1.0, tRecompute.Add(time.Hour)), 4, 4)

	// A clock before the cached pass recomputes rather than serving churn.
	addSeries("e")
	expect("clock moved back", cache.Get(cat, compiled, 2, 1.0, t0), 5, 5)
}

func TestPredictDroppedLabelTrackingAndAdaptiveMemoEdgeCases(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

	t.Run("drop then re-add clears dropped label attribution, re-drop restores it", func(t *testing.T) {
		cat := &mockCatalogue{
			gen: 1,
			series: []mockSeries{
				{
					metricID: 1, metricName: "m",
					labels:   []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "env", Value: "prod"}, {Name: "pod", Value: "p1"}},
					labelIDs: []uint32{1, 2, 3},
				},
				{
					metricID: 1, metricName: "m",
					labels:   []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "env", Value: "prod"}, {Name: "pod", Value: "p2"}},
					labelIDs: []uint32{1, 2, 3},
				},
			},
			metrics: []mockMetric{{metricID: 1, name: "m", activeSeries: 2}},
		}

		// Step 1 drops pod; Step 2 re-adds pod="fixed" (causing collision without pod being absent).
		rsReadd := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r-drop-pod", Kind: rules.KindDropLabel, Enabled: true, Regex: "pod"},
				{ID: "r-set-pod", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, Regex: "(.*)", TargetLabel: "pod", Replacement: strPtr("fixed")},
			},
		}
		predReadd, err := rules.Predict(cat, rsReadd, 1.0, now, nil)
		if err != nil {
			t.Fatalf("Predict re-add failed: %v", err)
		}
		if predReadd.CollapsedSeries != 1 || len(predReadd.CollisionWarnings) != 1 {
			t.Fatalf("expected 1 collision warning, got collapsed=%d warnings=%+v", predReadd.CollapsedSeries, predReadd.CollisionWarnings)
		}
		if len(predReadd.CollisionWarnings[0].DroppedLabels) != 0 {
			t.Fatalf("re-added label should not appear in DroppedLabels: got %v", predReadd.CollisionWarnings[0].DroppedLabels)
		}

		// Step 3 drops pod again -> pod MUST appear in DroppedLabels.
		rsRedrop := rules.RuleSet{
			SchemaVersion: 1,
			Rules: append(rsReadd.Rules,
				rules.Rule{ID: "r-drop-pod-again", Kind: rules.KindDropLabel, Enabled: true, Regex: "pod"},
			),
		}
		predRedrop, err := rules.Predict(cat, rsRedrop, 1.0, now, nil)
		if err != nil {
			t.Fatalf("Predict re-drop failed: %v", err)
		}
		if len(predRedrop.CollisionWarnings) != 1 || len(predRedrop.CollisionWarnings[0].DroppedLabels) != 1 || predRedrop.CollisionWarnings[0].DroppedLabels[0] != "pod" {
			t.Fatalf("expected DroppedLabels=[pod], got %+v", predRedrop.CollisionWarnings)
		}
	})

	t.Run("more than 64 labels and unsorted input fall back to exact diff", func(t *testing.T) {
		buildWide := func(pod string) ([]pipeline.LabelPair, []uint32) {
			pairs := make([]pipeline.LabelPair, 0, 70)
			ids := make([]uint32, 0, 70)
			pairs = append(pairs, pipeline.LabelPair{Name: "__name__", Value: "wide_m"})
			ids = append(ids, 1)
			for i := 1; i <= 68; i++ {
				pairs = append(pairs, pipeline.LabelPair{Name: fmt.Sprintf("l%02d", i), Value: "same"})
				ids = append(ids, uint32(i+1))
			}
			pairs = append(pairs, pipeline.LabelPair{Name: "z_pod", Value: pod})
			ids = append(ids, 70)
			return pairs, ids
		}
		p1, id1 := buildWide("pod-1")
		p2, id2 := buildWide("pod-2")

		catWide := &mockCatalogue{
			gen: 1,
			series: []mockSeries{
				{metricID: 1, metricName: "wide_m", labels: p1, labelIDs: id1},
				{metricID: 1, metricName: "wide_m", labels: p2, labelIDs: id2},
			},
			metrics: []mockMetric{{metricID: 1, name: "wide_m", activeSeries: 2}},
		}
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules:         []rules.Rule{{ID: "r-drop-zpod", Kind: rules.KindDropLabel, Enabled: true, Regex: "z_pod"}},
		}
		pred, err := rules.Predict(catWide, rs, 1.0, now, nil)
		if err != nil {
			t.Fatalf("Predict >64 labels failed: %v", err)
		}
		if pred.CollapsedSeries != 1 || len(pred.CollisionWarnings) != 1 ||
			len(pred.CollisionWarnings[0].DroppedLabels) != 1 || pred.CollisionWarnings[0].DroppedLabels[0] != "z_pod" {
			t.Fatalf("unexpected >64-label collision result: collapsed=%d warnings=%+v", pred.CollapsedSeries, pred.CollisionWarnings)
		}

		// Unsorted labels with a duplicate name.
		catUnsorted := &mockCatalogue{
			gen: 1,
			series: []mockSeries{
				{
					metricID: 1, metricName: "u",
					labels: []pipeline.LabelPair{
						{Name: "z_pod", Value: "p1"},
						{Name: "__name__", Value: "u"},
						{Name: "env", Value: "old"},
						{Name: "env", Value: "prod"},
					},
				},
				{
					metricID: 1, metricName: "u",
					labels: []pipeline.LabelPair{
						{Name: "z_pod", Value: "p2"},
						{Name: "env", Value: "prod"},
						{Name: "__name__", Value: "u"},
					},
				},
			},
			metrics: []mockMetric{{metricID: 1, name: "u", activeSeries: 2}},
		}
		predU, err := rules.Predict(catUnsorted, rs, 1.0, now, nil)
		if err != nil {
			t.Fatalf("Predict unsorted failed: %v", err)
		}
		if predU.CollapsedSeries != 1 || len(predU.CollisionWarnings) != 1 ||
			len(predU.CollisionWarnings[0].DroppedLabels) != 1 || predU.CollisionWarnings[0].DroppedLabels[0] != "z_pod" {
			t.Fatalf("unexpected unsorted collision result: collapsed=%d warnings=%+v", predU.CollapsedSeries, predU.CollisionWarnings)
		}
	})

	t.Run("drop_metric_label with dollar in UTF-8 label name and empty dry-run rule ID", func(t *testing.T) {
		cat := &mockCatalogue{
			gen: 1,
			series: []mockSeries{
				{
					metricID: 1, metricName: "m_dollar",
					labels:   []pipeline.LabelPair{{Name: "__name__", Value: "m_dollar"}, {Name: "cost$1", Value: "a"}},
					labelIDs: []uint32{1, 2},
				},
				{
					metricID: 1, metricName: "m_dollar",
					labels:   []pipeline.LabelPair{{Name: "__name__", Value: "m_dollar"}, {Name: "cost$1", Value: "b"}},
					labelIDs: []uint32{1, 2},
				},
			},
			metrics: []mockMetric{{metricID: 1, name: "m_dollar", activeSeries: 2}},
		}
		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m_dollar", MatchType: rules.MatchExact, Label: "cost$1"},
			},
		}
		pred, err := rules.Predict(cat, rs, 1.0, now, nil)
		if err != nil {
			t.Fatalf("Predict dollar label failed: %v", err)
		}
		if pred.CollapsedSeries != 1 || len(pred.CollapsedByRule) != 0 {
			t.Fatalf("unexpected dollar label collapse: collapsed=%d byRule=%v", pred.CollapsedSeries, pred.CollapsedByRule)
		}
		if len(pred.CollisionWarnings) != 1 || len(pred.CollisionWarnings[0].DroppedLabels) != 1 || pred.CollisionWarnings[0].DroppedLabels[0] != "cost$1" {
			t.Fatalf("unexpected collision warnings: %+v", pred.CollisionWarnings)
		}
	})

	t.Run("high-cardinality replace and drop_series remain exact past adaptive memo threshold and seenTable growth", func(t *testing.T) {
		const n = 600 // exceeds valMemoProbeWindow (256) and triggers multiple seenTable.grow() calls
		cat := &mockCatalogue{gen: 1}
		for i := range n {
			cat.series = append(cat.series, mockSeries{
				metricID:   1,
				metricName: "hc_metric",
				labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "hc_metric"},
					{Name: "id", Value: fmt.Sprintf("item-%04d", i)},
				},
				labelIDs: []uint32{1, 2},
			})
		}
		cat.metrics = []mockMetric{{metricID: 1, name: "hc_metric", activeSeries: n}}

		// Zero hint from IngestDPM forces seenTable to grow from its minimum size.
		zeroHintCat := &zeroHintCatalogue{mockCatalogue: cat}

		rs := rules.RuleSet{
			SchemaVersion: 1,
			Rules: []rules.Rule{
				{ID: "r-drop-even-hundreds", Kind: rules.KindDropSeries, Enabled: true, Label: "id", Regex: "item-0[024].*"},
				{ID: "r-copy-id", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"id"}, Regex: "item-(.*)", TargetLabel: "num", Replacement: strPtr("$1")},
			},
		}
		pred, err := rules.Predict(zeroHintCat, rs, 1.0, now, nil)
		if err != nil {
			t.Fatalf("high-card Predict failed: %v", err)
		}
		// 0000..0099 (100), 0200..0299 (100), 0400..0499 (100) dropped => 300 dropped, 300 surviving.
		if pred.DroppedSeries != 300 || pred.AfterSeries != 300 || pred.CollapsedSeries != 0 {
			t.Fatalf("high-card counts mismatch: dropped=%d after=%d collapsed=%d", pred.DroppedSeries, pred.AfterSeries, pred.CollapsedSeries)
		}
	})
}

type zeroHintCatalogue struct {
	*mockCatalogue
}

func (z *zeroHintCatalogue) IngestDPM(now time.Time) (int64, *float64) {
	_, dpm := z.mockCatalogue.IngestDPM(now)
	return 0, dpm
}

func TestPredictCompiledAllocationsBounded(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	const seriesCount = 2_000
	regions := [...]string{"eu-west", "us-east", "ap-south"}
	envs := [...]string{"prod", "staging", "dev"}

	cat := &mockCatalogue{gen: 1}
	for i := range seriesCount {
		mIdx := i % 20
		mName := fmt.Sprintf("svc_metric_%02d_total", mIdx)
		if mIdx < 2 {
			mName = fmt.Sprintf("debug_metric_%02d_total", mIdx)
		}
		cat.series = append(cat.series, mockSeries{
			metricID:   uint32(mIdx + 1),
			metricName: mName,
			labels: []pipeline.LabelPair{
				{Name: "__name__", Value: mName},
				{Name: "env", Value: envs[i%len(envs)]},
				{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:8080", (i%200)+1)},
				{Name: "pod", Value: fmt.Sprintf("pod-%04d", i)},
				{Name: "region", Value: regions[i%len(regions)]},
			},
			labelIDs: []uint32{1, 2, 3, 4, 5},
		})
	}
	for m := range 20 {
		mName := fmt.Sprintf("svc_metric_%02d_total", m)
		if m < 2 {
			mName = fmt.Sprintf("debug_metric_%02d_total", m)
		}
		cat.metrics = append(cat.metrics, mockMetric{metricID: uint32(m + 1), name: mName, activeSeries: seriesCount / 20})
	}

	sep := "/"
	repl := "$1-$2"
	compiled, err := rules.Compile(rules.RuleSet{
		SchemaVersion: 1,
		Rules: []rules.Rule{
			{ID: "r-drop-dbg", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_metric_", MatchType: rules.MatchPrefix},
			{ID: "r-drop-pod", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "svc_metric_02_total", MatchType: rules.MatchExact, Label: "pod"},
			{ID: "r-drop-inst", Kind: rules.KindDropLabel, Enabled: true, Regex: "instance"},
			{ID: "r-zone", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"region", "env"}, Separator: &sep, Regex: "(.*)/(.*)", TargetLabel: "zone_env", Replacement: &repl},
		},
	})
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}

	var last rules.Prediction
	allocs := testing.AllocsPerRun(5, func() {
		last = rules.PredictCompiled(cat, compiled, 1, config.DefaultIncludedDPM, now, nil)
	})
	if last.BeforeSeries != seriesCount || last.DroppedSeries != 200 || last.CollapsedSeries == 0 {
		t.Fatalf("unexpected prediction counts: before=%d dropped=%d collapsed=%d", last.BeforeSeries, last.DroppedSeries, last.CollapsedSeries)
	}
	// Pre-sized pooled seen table, static/memoised relabel evaluation, and zero-alloc
	// source joining keep allocations O(metrics + rules) instead of O(series).
	if allocs >= 500 {
		t.Fatalf("PredictCompiled(%d series) allocs/run = %.1f, want < 500", seriesCount, allocs)
	}
}

func TestValidateErrorsAreContentFree(t *testing.T) {
	const (
		regexSentinel = "SENTINEL_VALUE_42"
		kindSentinel  = "kind_SENTINEL_42"
		aggSentinel   = "agg_SENTINEL_42"
		ctrlSentinel  = "SENTINEL_CTRL_ID"
		bigSentinel   = "SENTINEL_BIG_ID"
	)

	ctrlID := "bad\x00_" + ctrlSentinel
	bigID := strings.Repeat("a", config.MaxRuleFieldBytes) + "_" + bigSentinel

	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{
				ID:      "r-bad-regex",
				Kind:    rules.KindDropSeries,
				Enabled: true,
				Label:   "env",
				Regex:   "[unclosed_" + regexSentinel,
			},
			{
				ID:      "r-bad-kind",
				Kind:    kindSentinel,
				Enabled: true,
			},
			{
				ID:           "r-bad-agg",
				Kind:         rules.KindDropMetricLabel,
				Enabled:      true,
				Metric:       "demo_requests_total",
				MatchType:    rules.MatchExact,
				Label:        "pod",
				Aggregations: []string{aggSentinel},
			},
			{
				ID:        ctrlID,
				Kind:      rules.KindDropMetric,
				Enabled:   true,
				MatchType: rules.MatchExact,
				Metric:    "", // also triggers per-kind helper error
			},
			{
				ID:        ctrlID, // duplicate invalid control-char ID
				Kind:      rules.KindDropMetric,
				Enabled:   true,
				MatchType: rules.MatchExact,
				Metric:    "demo_ok_total",
			},
			{
				ID:        bigID,
				Kind:      rules.KindDropMetricLabel,
				Enabled:   true,
				Metric:    "demo_requests_total",
				MatchType: rules.MatchExact,
				Label:     rules.MetricNameLabel, // also triggers per-kind helper error
			},
		},
	}

	errs := rules.Validate(rs)
	if !hasFieldError(errs, "regex", "missing closing ]") {
		t.Errorf("expected regex syntax category 'missing closing ]', got %+v", errs)
	}
	if !hasFieldError(errs, "kind", "unsupported rule kind") {
		t.Errorf("expected unsupported rule kind error, got %+v", errs)
	}
	if !hasFieldError(errs, "aggregations", "unsupported aggregation") {
		t.Errorf("expected unsupported aggregation error, got %+v", errs)
	}
	if !hasFieldError(errs, "id", "control characters") {
		t.Errorf("expected control-character id error, got %+v", errs)
	}
	if !hasFieldError(errs, "id", "exceeds") {
		t.Errorf("expected oversized id error, got %+v", errs)
	}
	if !hasFieldError(errs, "id", "duplicate") {
		t.Errorf("expected duplicate id error, got %+v", errs)
	}

	sentinels := []string{regexSentinel, kindSentinel, aggSentinel, ctrlSentinel, bigSentinel}
	for _, fe := range errs {
		for _, s := range sentinels {
			if strings.Contains(fe.Message, s) {
				t.Errorf("FieldError.Message leaked sentinel %q: %+v", s, fe)
			}
			if strings.Contains(fe.RuleID, s) {
				t.Errorf("FieldError.RuleID leaked sentinel %q: %+v", s, fe)
			}
		}
	}
}

func TestCompiledRuleSetProvenance(t *testing.T) {
	t.Run("nil and empty rule sets", func(t *testing.T) {
		empty, err := rules.Compile(rules.RuleSet{SchemaVersion: rules.SchemaVersion})
		if err != nil {
			t.Fatalf("Compile empty failed: %v", err)
		}
		for _, tc := range []struct {
			name     string
			compiled *rules.CompiledRuleSet
		}{
			{"nil", nil},
			{"empty", empty},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if tc.compiled.MutatesAllLabels() {
					t.Error("MutatesAllLabels() = true, want false")
				}
				if tc.compiled.MayMutateMetricName() {
					t.Error("MayMutateMetricName() = true, want false")
				}
				if tc.compiled.MutatesLabel(rules.MetricNameLabel) {
					t.Error("MutatesLabel(__name__) = true, want false")
				}
				if tc.compiled.MutatesLabel("env") {
					t.Error("MutatesLabel(env) = true, want false")
				}
				if tc.compiled.DropsMetricByNameOnly("http_requests_total") {
					t.Error("DropsMetricByNameOnly(http_requests_total) = true, want false")
				}
			})
		}
	})

	t.Run("disabled rules are ignored", func(t *testing.T) {
		compiled, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "d1", Kind: rules.KindDropMetric, Enabled: false, Metric: "drop_me", MatchType: rules.MatchExact},
				{ID: "d2", Kind: rules.KindReplace, Enabled: false, SourceLabels: []string{"a"}, Regex: "(.*)", TargetLabel: "${1}", Replacement: strPtr("v")},
				{ID: "d3", Kind: rules.KindReplace, Enabled: false, SourceLabels: []string{"__name__"}, Regex: "(.*)", TargetLabel: "__name__", Replacement: strPtr("new_$1")},
				{ID: "d4", Kind: rules.KindDropLabel, Enabled: false, Regex: "pod"},
			},
		})
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		if compiled.MutatesAllLabels() || compiled.MayMutateMetricName() || compiled.MutatesLabel("pod") || compiled.DropsMetricByNameOnly("drop_me") {
			t.Fatalf("expected all provenance helpers false for disabled rules")
		}
	})

	t.Run("drop_metric match types and keep_metrics", func(t *testing.T) {
		dropRS, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "exact", Kind: rules.KindDropMetric, Enabled: true, Metric: "exact_metric", MatchType: rules.MatchExact},
				{ID: "prefix", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_", MatchType: rules.MatchPrefix},
				{ID: "suffix", Kind: rules.KindDropMetric, Enabled: true, Metric: "_tmp", MatchType: rules.MatchSuffix},
				{ID: "regex", Kind: rules.KindDropMetric, Enabled: true, Metric: "ephemeral_[0-9]+", MatchType: rules.MatchRegex},
			},
		})
		if err != nil {
			t.Fatalf("Compile dropRS failed: %v", err)
		}
		if dropRS.MutatesAllLabels() || dropRS.MayMutateMetricName() || dropRS.MutatesLabel(rules.MetricNameLabel) {
			t.Fatalf("drop_metric should not mutate labels or metric name")
		}
		for _, wantDrop := range []string{"exact_metric", "debug_foo", "debug_", "bar_tmp", "_tmp", "ephemeral_42"} {
			if !dropRS.DropsMetricByNameOnly(wantDrop) {
				t.Errorf("DropsMetricByNameOnly(%q) = false, want true", wantDrop)
			}
		}
		for _, wantKeep := range []string{"exact_metric_2", "xdebug_foo", "bar_tmp_2", "ephemeral_abc", "http_requests_total"} {
			if dropRS.DropsMetricByNameOnly(wantKeep) {
				t.Errorf("DropsMetricByNameOnly(%q) = true, want false", wantKeep)
			}
		}

		keepRS, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "km", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"allowed_a", "allowed.b"}},
			},
		})
		if err != nil {
			t.Fatalf("Compile keepRS failed: %v", err)
		}
		if keepRS.MutatesAllLabels() || keepRS.MayMutateMetricName() || keepRS.MutatesLabel(rules.MetricNameLabel) {
			t.Fatalf("keep_metrics should not mutate labels or metric name")
		}
		if keepRS.DropsMetricByNameOnly("allowed_a") || keepRS.DropsMetricByNameOnly("allowed.b") {
			t.Error("keep_metrics reported kept metric as dropped")
		}
		if !keepRS.DropsMetricByNameOnly("allowedXb") || !keepRS.DropsMetricByNameOnly("other_metric") {
			t.Error("keep_metrics failed to report unlisted metric as dropped")
		}
	})

	t.Run("drop_metric after drop_metric_label on dollar-bearing label and drop_series", func(t *testing.T) {
		compiled, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "ds", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dev"},
				{ID: "ks", Kind: rules.KindKeepSeries, Enabled: true, Label: "region", Regex: "eu-.*"},
				{ID: "dml-dollar", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "billing_usage", MatchType: rules.MatchExact, Label: "foo$bar"},
				{ID: "dml-cost", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "billing_usage", MatchType: rules.MatchExact, Label: "cost$usd"},
				{ID: "dm", Kind: rules.KindDropMetric, Enabled: true, Metric: "dropped_metric", MatchType: rules.MatchExact},
			},
		})
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		if compiled.MutatesAllLabels() {
			t.Error("MutatesAllLabels() = true, want false for $$-escaped drop_metric_label")
		}
		if compiled.MayMutateMetricName() {
			t.Error("MayMutateMetricName() = true, want false for $$-escaped drop_metric_label")
		}
		if !compiled.DropsMetricByNameOnly("dropped_metric") {
			t.Error("DropsMetricByNameOnly(dropped_metric) = false, want true after non-name-mutating steps")
		}
		if compiled.DropsMetricByNameOnly("billing_usage") {
			t.Error("DropsMetricByNameOnly(billing_usage) = true, want false")
		}
		if !compiled.MutatesLabel("foo$bar") || !compiled.MutatesLabel("cost$usd") {
			t.Error("MutatesLabel should return true for literal $-bearing label targeted by drop_metric_label")
		}
		if compiled.MutatesLabel("foo$$bar") || compiled.MutatesLabel("cost$$usd") {
			t.Error("MutatesLabel should return false for escaped $$ form")
		}
		if compiled.MutatesLabel("env") || compiled.MutatesLabel("region") || compiled.MutatesLabel("other") || compiled.MutatesLabel(rules.MetricNameLabel) {
			t.Error("MutatesLabel returned true for unmutated label")
		}
	})

	t.Run("drop_metric before vs after __name__-mutating replace", func(t *testing.T) {
		compiled, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "dm-before", Kind: rules.KindDropMetric, Enabled: true, Metric: "dropped_before", MatchType: rules.MatchExact},
				{
					ID:           "rename",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"__name__"},
					Regex:        "old_(.*)",
					TargetLabel:  "__name__",
					Replacement:  strPtr("new_$1"),
				},
				{ID: "dm-after", Kind: rules.KindDropMetric, Enabled: true, Metric: "dropped_after", MatchType: rules.MatchExact},
			},
		})
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		if compiled.MutatesAllLabels() {
			t.Error("MutatesAllLabels() = true, want false for static __name__ target")
		}
		if !compiled.MayMutateMetricName() {
			t.Error("MayMutateMetricName() = false, want true")
		}
		if !compiled.MutatesLabel(rules.MetricNameLabel) {
			t.Error("MutatesLabel(__name__) = false, want true")
		}
		if compiled.MutatesLabel("env") {
			t.Error("MutatesLabel(env) = true, want false")
		}
		if !compiled.DropsMetricByNameOnly("dropped_before") {
			t.Error("DropsMetricByNameOnly(dropped_before) = false, want true before __name__ mutation")
		}
		if compiled.DropsMetricByNameOnly("dropped_after") {
			t.Error("DropsMetricByNameOnly(dropped_after) = true, want false after __name__ mutation")
		}
	})

	t.Run("replace dynamic target vs literal $$ target", func(t *testing.T) {
		dyn, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{
					ID:           "dyn-target",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"raw"},
					Regex:        "(.*)",
					TargetLabel:  "${1}",
					Replacement:  strPtr("v"),
				},
				{ID: "dm-after-dyn", Kind: rules.KindDropMetric, Enabled: true, Metric: "after_dyn", MatchType: rules.MatchExact},
			},
		})
		if err != nil {
			t.Fatalf("Compile dyn failed: %v", err)
		}
		if !dyn.MutatesAllLabels() {
			t.Error("MutatesAllLabels() = false, want true for ${1} target")
		}
		if !dyn.MayMutateMetricName() {
			t.Error("MayMutateMetricName() = false, want true for ${1} target")
		}
		if !dyn.MutatesLabel("anything") || !dyn.MutatesLabel(rules.MetricNameLabel) {
			t.Error("MutatesLabel should return true for any label when target is dynamic")
		}
		if dyn.DropsMetricByNameOnly("after_dyn") {
			t.Error("DropsMetricByNameOnly(after_dyn) = true, want false after dynamic target replace")
		}

		lit, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{
					ID:           "lit-dollar",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"env"},
					Regex:        "(.*)",
					TargetLabel:  "a$$b",
					Replacement:  strPtr("$1"),
				},
			},
		})
		if err != nil {
			t.Fatalf("Compile lit failed: %v", err)
		}
		if lit.MutatesAllLabels() {
			t.Error("MutatesAllLabels() = true, want false for literal a$$b target")
		}
		if lit.MayMutateMetricName() {
			t.Error("MayMutateMetricName() = true, want false for literal a$$b target")
		}
		if !lit.MutatesLabel("a$b") {
			t.Error("MutatesLabel(a$b) = false, want true")
		}
		if lit.MutatesLabel("a$$b") {
			t.Error("MutatesLabel(a$$b) = true, want false")
		}
		if lit.MutatesLabel("other") {
			t.Error("MutatesLabel(other) = true, want false")
		}
	})

	t.Run("drop_label and keep_labels", func(t *testing.T) {
		ld, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "ld", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*|pod"},
			},
		})
		if err != nil {
			t.Fatalf("Compile drop_label failed: %v", err)
		}
		if ld.MutatesAllLabels() || ld.MayMutateMetricName() {
			t.Fatal("drop_label should not report MutatesAllLabels or MayMutateMetricName")
		}
		if !ld.MutatesLabel("tmp_1") || !ld.MutatesLabel("pod") {
			t.Error("drop_label should report MutatesLabel true for matching labels")
		}
		if ld.MutatesLabel("env") || ld.MutatesLabel(rules.MetricNameLabel) {
			t.Error("drop_label should report MutatesLabel false for non-matching labels")
		}

		lk, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "lk", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|env|job"},
			},
		})
		if err != nil {
			t.Fatalf("Compile keep_labels failed: %v", err)
		}
		if lk.MutatesAllLabels() || lk.MayMutateMetricName() {
			t.Fatal("keep_labels should not report MutatesAllLabels or MayMutateMetricName")
		}
		if lk.MutatesLabel(rules.MetricNameLabel) || lk.MutatesLabel("env") || lk.MutatesLabel("job") {
			t.Error("keep_labels should report MutatesLabel false for kept labels")
		}
		if !lk.MutatesLabel("pod") || !lk.MutatesLabel("instance") {
			t.Error("keep_labels should report MutatesLabel true for non-kept labels")
		}
	})
}

func TestEvalWorkspace(t *testing.T) {
	t.Run("equivalence with CompiledRuleSet.Eval across all 8 IR kinds and edge cases", func(t *testing.T) {
		compileMust := func(rs rules.RuleSet) *rules.CompiledRuleSet {
			t.Helper()
			c, err := rules.Compile(rs)
			if err != nil {
				t.Fatalf("Compile failed: %v", err)
			}
			return c
		}

		ruleSets := []struct {
			name     string
			compiled *rules.CompiledRuleSet
		}{
			{
				name:     "nil ruleset",
				compiled: nil,
			},
			{
				name: "drop_metric, drop_metric_label with $, drop_label, drop_series, replace",
				compiled: compileMust(rules.RuleSet{
					SchemaVersion: rules.SchemaVersion,
					Rules: []rules.Rule{
						{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_", MatchType: rules.MatchPrefix},
						{ID: "r2", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "billing_usage", MatchType: rules.MatchExact, Label: "cost$1"},
						{ID: "r3", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
						{ID: "r4", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dropme"},
						{ID: "r5", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"region", "env"}, Separator: strPtr("/"), Regex: "(.+)/(.+)", TargetLabel: "zone", Replacement: strPtr("$1-$2")},
						{ID: "r6", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"dyn"}, Regex: "([a-z]+):([0-9]+)", TargetLabel: "k_$1", Replacement: strPtr("v_$2")},
					},
				}),
			},
			{
				name: "keep_metrics, keep_labels, keep_series",
				compiled: compileMust(rules.RuleSet{
					SchemaVersion: rules.SchemaVersion,
					Rules: []rules.Rule{
						{ID: "k1", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"app_requests_total", "billing_usage"}},
						{ID: "k2", Kind: rules.KindKeepSeries, Enabled: true, Label: "env", Regex: "prod|staging"},
						{ID: "k3", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|env|job"},
					},
				}),
			},
			{
				name: "dynamic replace clearing __name__",
				compiled: compileMust(rules.RuleSet{
					SchemaVersion: rules.SchemaVersion,
					Rules: []rules.Rule{
						{ID: "c1", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"override"}, Regex: "(.*)", TargetLabel: "__name__", Replacement: strPtr("$1")},
					},
				}),
			},
		}

		inputs := [][]pipeline.LabelPair{
			// Sorted normal series
			{
				{Name: "__name__", Value: "app_requests_total"},
				{Name: "env", Value: "prod"},
				{Name: "job", Value: "api"},
				{Name: "region", Value: "eu-west"},
				{Name: "tmp_id", Value: "123"},
			},
			// Unsorted with duplicates and empty values
			{
				{Name: "tmp_a", Value: "x"},
				{Name: "env", Value: "old"},
				{Name: "empty_lbl", Value: ""},
				{Name: "__name__", Value: "billing_usage"},
				{Name: "cost$1", Value: "99"},
				{Name: "dyn", Value: "tier:7"},
				{Name: "env", Value: "prod"},
			},
			// Dropped by drop_metric
			{
				{Name: "__name__", Value: "debug_events_total"},
				{Name: "env", Value: "prod"},
			},
			// Mutated by drop_label then dropped by drop_series
			{
				{Name: "__name__", Value: "app_requests_total"},
				{Name: "env", Value: "dropme"},
				{Name: "tmp_noise", Value: "1"},
			},
			// Missing __name__
			{
				{Name: "env", Value: "prod"},
			},
			// Empty __name__
			{
				{Name: "__name__", Value: ""},
				{Name: "env", Value: "prod"},
			},
			// Series with override for dynamic __name__ replace
			{
				{Name: "__name__", Value: "orig_metric"},
				{Name: "env", Value: "prod"},
				{Name: "override", Value: "renamed_metric"},
			},
			// Empty input
			nil,
		}

		for _, rsCase := range ruleSets {
			t.Run(rsCase.name, func(t *testing.T) {
				ws := rsCase.compiled.NewEvalWorkspace()
				for i, in := range inputs {
					origCopy := slices.Clone(in)
					want := rsCase.compiled.Eval(in)
					gotOut, gotKeep, gotMutated := ws.EvalLabels(in)

					if !slices.Equal(in, origCopy) {
						t.Fatalf("input[%d] was mutated by EvalLabels", i)
					}
					if gotKeep != want.Keep {
						t.Fatalf("input[%d]: keep = %v, want %v", i, gotKeep, want.Keep)
					}
					if gotMutated != want.Mutated {
						t.Fatalf("input[%d]: mutated = %v, want %v", i, gotMutated, want.Mutated)
					}
					if (gotOut == nil) != (want.Labels == nil) {
						t.Fatalf("input[%d]: out nil=%v, want nil=%v", i, gotOut == nil, want.Labels == nil)
					}
					if !slices.Equal(gotOut, want.Labels) {
						t.Fatalf("input[%d]: out = %+v, want %+v", i, gotOut, want.Labels)
					}
				}
			})
		}
	})

	t.Run("nil EvalWorkspace receiver fails closed", func(t *testing.T) {
		var nilWS *rules.EvalWorkspace
		out, keep, mutated := nilWS.EvalLabels([]pipeline.LabelPair{{Name: "__name__", Value: "m"}})
		if out != nil || keep || mutated {
			t.Fatalf("nil EvalWorkspace returned (%+v, %v, %v), want (nil, false, false)", out, keep, mutated)
		}
	})

	t.Run("reuse across varying lengths and drops without leakage", func(t *testing.T) {
		compiled, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "drop-dbg", Kind: rules.KindDropMetric, Enabled: true, Metric: "dbg_", MatchType: rules.MatchPrefix},
				{ID: "drop-tmp", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
			},
		})
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		ws := compiled.NewEvalWorkspace()

		// 1. Long kept series (10 labels, 2 dropped -> 8 kept).
		longIn := []pipeline.LabelPair{
			{Name: "__name__", Value: "long_metric"},
			{Name: "a", Value: "1"},
			{Name: "b", Value: "2"},
			{Name: "c", Value: "3"},
			{Name: "d", Value: "4"},
			{Name: "e", Value: "5"},
			{Name: "f", Value: "6"},
			{Name: "g", Value: "7"},
			{Name: "tmp_1", Value: "x"},
			{Name: "tmp_2", Value: "y"},
		}
		out1, keep1, mut1 := ws.EvalLabels(longIn)
		if !keep1 || !mut1 || len(out1) != 8 {
			t.Fatalf("call 1: keep=%v mut=%v len=%d, want true, true, 8", keep1, mut1, len(out1))
		}
		saved1 := slices.Clone(out1)

		// 2. Dropped series in between.
		out2, keep2, mut2 := ws.EvalLabels([]pipeline.LabelPair{{Name: "__name__", Value: "dbg_hidden"}, {Name: "a", Value: "1"}})
		if keep2 || mut2 || out2 != nil {
			t.Fatalf("call 2: got (%+v, %v, %v), want (nil, false, false)", out2, keep2, mut2)
		}

		// 3. Shorter series (2 labels) must not retain any labels from call 1.
		shortA := []pipeline.LabelPair{
			{Name: "__name__", Value: "short_a"},
			{Name: "env", Value: "prod"},
		}
		out3, keep3, mut3 := ws.EvalLabels(shortA)
		if !keep3 || mut3 || !slices.Equal(out3, shortA) {
			t.Fatalf("call 3: got (%+v, %v, %v), want (%+v, true, false)", out3, keep3, mut3, shortA)
		}

		// 4. Subsequent 2-label series reuses the same backing slice (aliasing contract).
		shortB := []pipeline.LabelPair{
			{Name: "__name__", Value: "short_b"},
			{Name: "env", Value: "staging"},
		}
		out4, keep4, mut4 := ws.EvalLabels(shortB)
		if !keep4 || mut4 || !slices.Equal(out4, shortB) {
			t.Fatalf("call 4: got (%+v, %v, %v), want (%+v, true, false)", out4, keep4, mut4, shortB)
		}
		if &out3[0] != &out4[0] {
			t.Fatalf("expected EvalLabels to reuse backing scratch slice across calls")
		}
		// Copy taken after call 1 remains unaffected.
		if saved1[0].Value != "long_metric" || len(saved1) != 8 {
			t.Fatalf("cloned slice unexpectedly changed: %+v", saved1)
		}
	})

	t.Run("reuses scratch slices without per-series label allocations", func(t *testing.T) {
		// 1. With no regex steps, EvalLabels must allocate 0 times per call even under -race,
		// proving both ws.work and w.out are reused without reallocation.
		empty, err := rules.Compile(rules.RuleSet{SchemaVersion: rules.SchemaVersion})
		if err != nil {
			t.Fatalf("Compile empty failed: %v", err)
		}
		emptyWS := empty.NewEvalWorkspace()
		baseIn := []pipeline.LabelPair{
			{Name: "__name__", Value: "svc_requests_total"},
			{Name: "cost$usd", Value: "12"},
			{Name: "env", Value: "prod"},
			{Name: "tmp_req", Value: "abc"},
		}
		out, keep, mut := emptyWS.EvalLabels(baseIn)
		if !keep || mut || len(out) != len(baseIn) {
			t.Fatalf("warmup empty unexpected: keep=%v mut=%v out=%+v", keep, mut, out)
		}
		allocsEmpty := testing.AllocsPerRun(100, func() {
			out, keep, mut = emptyWS.EvalLabels(baseIn)
		})
		if !keep || mut || len(out) != len(baseIn) {
			t.Fatalf("steady empty unexpected: keep=%v mut=%v out=%+v", keep, mut, out)
		}
		if allocsEmpty != 0 {
			t.Fatalf("warmed-up empty EvalLabels allocs/run = %.1f, want 0", allocsEmpty)
		}

		// 2. With mutating and dropping rules, EvalLabels reuses w.out backing storage and
		// avoids the per-call work/output slice allocations of CompiledRuleSet.Eval.
		// (Under -race, Go's stdlib regexp sync.Pool randomly drops bitState objects, so
		// we assert backing-slice reuse directly and compare against CompiledRuleSet.Eval.)
		compiled, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_", MatchType: rules.MatchPrefix},
				{ID: "r2", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "svc_requests_total", MatchType: rules.MatchExact, Label: "cost$usd"},
				{ID: "r3", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
				{ID: "r4", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, Regex: "prod", TargetLabel: "tier", Replacement: strPtr("gold")},
			},
		})
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		ws := compiled.NewEvalWorkspace()

		droppedIn := []pipeline.LabelPair{
			{Name: "__name__", Value: "debug_trace"},
			{Name: "env", Value: "prod"},
		}

		// Warm up scratch buffers.
		out, keep, mut = ws.EvalLabels(baseIn)
		if !keep || !mut || len(out) != 3 {
			t.Fatalf("warmup kept unexpected: keep=%v mut=%v out=%+v", keep, mut, out)
		}
		backingPtr := &out[0]
		if _, keep, _ := ws.EvalLabels(droppedIn); keep {
			t.Fatal("warmup dropped unexpectedly kept")
		}

		wsAllocs := testing.AllocsPerRun(100, func() {
			out, keep, mut = ws.EvalLabels(baseIn)
		})
		if !keep || !mut || len(out) != 3 {
			t.Fatalf("steady kept unexpected: keep=%v mut=%v out=%+v", keep, mut, out)
		}
		if &out[0] != backingPtr {
			t.Fatal("EvalLabels reallocated w.out backing slice on warmed-up workspace")
		}

		var evalRes rules.EvalResult
		evalAllocs := testing.AllocsPerRun(100, func() {
			evalRes = compiled.Eval(baseIn)
		})
		if !evalRes.Keep || !evalRes.Mutated || len(evalRes.Labels) != 3 {
			t.Fatalf("CompiledRuleSet.Eval unexpected: %+v", evalRes)
		}
		if wsAllocs >= evalAllocs {
			t.Fatalf("EvalLabels allocs/run (%.1f) should be strictly less than Eval (%.1f)", wsAllocs, evalAllocs)
		}
	})
}

func TestRuleOutcomeAndAffectingRules(t *testing.T) {
	now := time.Date(2026, 12, 4, 22, 0, 0, 0, time.UTC)

	t.Run("exact 3-way partition, rule orders with disabled leading rules, and JSON non-nil slice", func(t *testing.T) {
		cat := &mockCatalogue{
			series: []mockSeries{
				// 1. Dropped by drop_metric (2 series)
				{metricID: 1, metricName: "m_drop_metric", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_drop_metric"}, {Name: "job", Value: "a"}}},
				{metricID: 1, metricName: "m_drop_metric", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_drop_metric"}, {Name: "job", Value: "b"}}},
				// 2. Fully dropped by drop_series (2 series)
				{metricID: 2, metricName: "m_drop_series_all", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_drop_series_all"}, {Name: "env", Value: "dev"}, {Name: "job", Value: "a"}}},
				{metricID: 2, metricName: "m_drop_series_all", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_drop_series_all"}, {Name: "env", Value: "dev"}, {Name: "job", Value: "b"}}},
				// 3. Partially dropped by drop_series -> collapsed (2 -> 1)
				{metricID: 3, metricName: "m_partial_drop_series", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_partial_drop_series"}, {Name: "env", Value: "dev"}}},
				{metricID: 3, metricName: "m_partial_drop_series", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_partial_drop_series"}, {Name: "env", Value: "prod"}}},
				// 4. Collapsed by drop_metric_label (3 -> 1)
				{metricID: 4, metricName: "m_dml_collapse", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_dml_collapse"}, {Name: "pod", Value: "p1"}}},
				{metricID: 4, metricName: "m_dml_collapse", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_dml_collapse"}, {Name: "pod", Value: "p2"}}},
				{metricID: 4, metricName: "m_dml_collapse", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_dml_collapse"}, {Name: "pod", Value: "p3"}}},
				// 5. Collapsed by drop_label (2 -> 1)
				{metricID: 5, metricName: "m_dl_collapse", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_dl_collapse"}, {Name: "tmp_id", Value: "1"}}},
				{metricID: 5, metricName: "m_dl_collapse", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_dl_collapse"}, {Name: "tmp_id", Value: "2"}}},
				// 6. Kept with 1-to-1 replace mutation (2 -> 2)
				{metricID: 6, metricName: "m_replace_1to1", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_replace_1to1"}, {Name: "env", Value: "prod"}, {Name: "job", Value: "a"}}},
				{metricID: 6, metricName: "m_replace_1to1", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_replace_1to1"}, {Name: "env", Value: "prod"}, {Name: "job", Value: "b"}}},
				// 7. Collapsed by replace mutation (2 -> 1)
				{metricID: 7, metricName: "m_replace_collapse", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_replace_collapse"}, {Name: "region", Value: "eu"}}},
				{metricID: 7, metricName: "m_replace_collapse", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_replace_collapse"}, {Name: "region", Value: "us"}}},
				// 8. Kept untouched (2 -> 2)
				{metricID: 8, metricName: "m_untouched", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_untouched"}, {Name: "job", Value: "a"}}},
				{metricID: 8, metricName: "m_untouched", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_untouched"}, {Name: "job", Value: "b"}}},
			},
			metrics: []mockMetric{
				{metricID: 1, name: "m_drop_metric", activeSeries: 2},
				{metricID: 2, name: "m_drop_series_all", activeSeries: 2},
				{metricID: 3, name: "m_partial_drop_series", activeSeries: 2},
				{metricID: 4, name: "m_dml_collapse", activeSeries: 3},
				{metricID: 5, name: "m_dl_collapse", activeSeries: 2},
				{metricID: 6, name: "m_replace_1to1", activeSeries: 2},
				{metricID: 7, name: "m_replace_collapse", activeSeries: 2},
				{metricID: 8, name: "m_untouched", activeSeries: 2},
				// 9. Zero-series metric present only in VisitMetrics -> kept with []
				{metricID: 9, name: "m_zero_series", activeSeries: 0},
			},
		}

		rs := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				// Order 1 (disabled)
				{ID: "r-disabled-1", Kind: rules.KindDropMetric, Enabled: false, Metric: "m_untouched", MatchType: rules.MatchExact},
				// Order 2 (disabled)
				{ID: "r-disabled-2", Kind: rules.KindDropLabel, Enabled: false, Regex: "job"},
				// Order 3 (enabled)
				{ID: "r-drop-m", Kind: rules.KindDropMetric, Enabled: true, Metric: "m_drop_metric", MatchType: rules.MatchExact},
				// Order 4 (enabled)
				{ID: "r-drop-dev", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dev"},
				// Order 5 (disabled)
				{ID: "r-disabled-3", Kind: rules.KindDropMetric, Enabled: false, Metric: "m_dml_collapse", MatchType: rules.MatchExact},
				// Order 6 (enabled)
				{ID: "r-dml-pod", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m_dml_collapse", MatchType: rules.MatchExact, Label: "pod"},
				// Order 7 (enabled)
				{ID: "r-dl-tmp", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
				// Order 8 (enabled) - 1-to-1 replace on m_replace_1to1 only
				{
					ID:           "r-repl-1to1",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"__name__", "env"},
					Regex:        "m_replace_1to1;prod",
					TargetLabel:  "tier",
					Replacement:  strPtr("gold"),
				},
				// Order 9 (enabled) - collapsing replace on m_replace_collapse
				{
					ID:           "r-repl-collapse",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"__name__", "region"},
					Regex:        "m_replace_collapse;.*",
					TargetLabel:  "region",
					Replacement:  strPtr("global"),
				},
			},
		}

		compiled, err := rules.Compile(rs)
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		steps := compiled.Steps()
		wantOrders := []int{3, 4, 6, 7, 8, 9}
		if len(steps) != len(wantOrders) {
			t.Fatalf("len(Steps) = %d, want %d", len(steps), len(wantOrders))
		}
		for i, wantOrder := range wantOrders {
			if steps[i].RuleOrder != wantOrder {
				t.Errorf("steps[%d].RuleOrder = %d, want %d", i, steps[i].RuleOrder, wantOrder)
			}
		}

		pred := rules.PredictCompiled(cat, compiled, 1, config.DefaultIncludedDPM, now, nil)

		want := map[uint32]struct {
			outcome string
			refs    []rules.AffectingRuleRef
		}{
			1: {outcome: "dropped", refs: []rules.AffectingRuleRef{{ID: "r-drop-m", Order: 3, Kind: rules.KindDropMetric, Action: "dropped"}}},
			2: {outcome: "dropped", refs: []rules.AffectingRuleRef{{ID: "r-drop-dev", Order: 4, Kind: rules.KindDropSeries, Action: "dropped"}}},
			3: {outcome: "collapsed", refs: []rules.AffectingRuleRef{{ID: "r-drop-dev", Order: 4, Kind: rules.KindDropSeries, Action: "dropped"}}},
			4: {outcome: "collapsed", refs: []rules.AffectingRuleRef{{ID: "r-dml-pod", Order: 6, Kind: rules.KindDropMetricLabel, Action: "collapsed"}}},
			5: {outcome: "collapsed", refs: []rules.AffectingRuleRef{{ID: "r-dl-tmp", Order: 7, Kind: rules.KindDropLabel, Action: "collapsed"}}},
			6: {outcome: "kept", refs: []rules.AffectingRuleRef{{ID: "r-repl-1to1", Order: 8, Kind: rules.KindReplace, Action: "mutated"}}},
			7: {outcome: "collapsed", refs: []rules.AffectingRuleRef{{ID: "r-repl-collapse", Order: 9, Kind: rules.KindReplace, Action: "collapsed"}}},
			8: {outcome: "kept", refs: []rules.AffectingRuleRef{}},
			9: {outcome: "kept", refs: []rules.AffectingRuleRef{}},
		}

		var keptCount, collapsedCount, droppedCount int
		for id, exp := range want {
			mp, ok := pred.Metrics[id]
			if !ok {
				t.Fatalf("metric %d missing from pred.Metrics", id)
			}
			if mp.RuleOutcome != exp.outcome {
				t.Errorf("metric %d (%s) RuleOutcome = %q, want %q", id, mp.MetricName, mp.RuleOutcome, exp.outcome)
			}
			if mp.AffectingRules == nil {
				t.Errorf("metric %d (%s) AffectingRules is nil, want non-nil slice", id, mp.MetricName)
			}
			if !slices.Equal(mp.AffectingRules, exp.refs) {
				t.Errorf("metric %d (%s) AffectingRules = %+v, want %+v", id, mp.MetricName, mp.AffectingRules, exp.refs)
			}
			switch mp.RuleOutcome {
			case "kept":
				keptCount++
			case "collapsed":
				collapsedCount++
			case "dropped":
				droppedCount++
			default:
				t.Errorf("metric %d unexpected RuleOutcome %q", id, mp.RuleOutcome)
			}
		}
		if keptCount+collapsedCount+droppedCount != len(pred.Metrics) {
			t.Fatalf("partition sum %d+%d+%d != total %d", keptCount, collapsedCount, droppedCount, len(pred.Metrics))
		}
		if keptCount != 3 || collapsedCount != 4 || droppedCount != 2 {
			t.Errorf("partition counts = (kept=%d, collapsed=%d, dropped=%d), want (3, 4, 2)", keptCount, collapsedCount, droppedCount)
		}

		// Empty AffectingRules must marshal as [] (never null).
		rawUntouched, err := json.Marshal(pred.Metrics[8])
		if err != nil {
			t.Fatalf("marshal MetricPrediction: %v", err)
		}
		if !strings.Contains(string(rawUntouched), `"affecting_rules":[]`) {
			t.Errorf("untouched MetricPrediction JSON = %s, want \"affecting_rules\":[]", rawUntouched)
		}
	})

	t.Run("keep_metrics omits allowed metrics and attributes dropped metrics", func(t *testing.T) {
		cat := &mockCatalogue{
			series: []mockSeries{
				{metricID: 1, metricName: "m_allowed", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_allowed"}, {Name: "job", Value: "a"}}},
				{metricID: 2, metricName: "m_blocked", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_blocked"}, {Name: "job", Value: "a"}}},
			},
			metrics: []mockMetric{
				{metricID: 1, name: "m_allowed", activeSeries: 1},
				{metricID: 2, name: "m_blocked", activeSeries: 1},
			},
		}
		rs := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "r-disabled", Kind: rules.KindDropMetric, Enabled: false, Metric: "m_allowed", MatchType: rules.MatchExact},
				{ID: "r-keep-m", Kind: rules.KindKeepMetrics, Enabled: true, Metrics: []string{"m_allowed"}},
			},
		}
		pred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			t.Fatalf("Predict failed: %v", err)
		}
		if mp := pred.Metrics[1]; mp.RuleOutcome != "kept" || len(mp.AffectingRules) != 0 {
			t.Errorf("m_allowed = (%q, %+v), want (kept, [])", mp.RuleOutcome, mp.AffectingRules)
		}
		wantBlocked := []rules.AffectingRuleRef{{ID: "r-keep-m", Order: 2, Kind: rules.KindKeepMetrics, Action: "dropped"}}
		if mp := pred.Metrics[2]; mp.RuleOutcome != "dropped" || !slices.Equal(mp.AffectingRules, wantBlocked) {
			t.Errorf("m_blocked = (%q, %+v), want (dropped, %+v)", mp.RuleOutcome, mp.AffectingRules, wantBlocked)
		}
	})

	t.Run("dropped series do not attribute prior mutating rules", func(t *testing.T) {
		cat := &mockCatalogue{
			series: []mockSeries{
				{metricID: 1, metricName: "m_discarded", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_discarded"}, {Name: "env", Value: "dev"}, {Name: "tmp_x", Value: "1"}}},
				{metricID: 1, metricName: "m_discarded", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_discarded"}, {Name: "env", Value: "dev"}, {Name: "tmp_x", Value: "2"}}},
			},
			metrics: []mockMetric{{metricID: 1, name: "m_discarded", activeSeries: 2}},
		}
		rs := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "r-mut", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
				{ID: "r-drop", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "dev"},
			},
		}
		pred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			t.Fatalf("Predict failed: %v", err)
		}
		wantRefs := []rules.AffectingRuleRef{{ID: "r-drop", Order: 2, Kind: rules.KindDropSeries, Action: "dropped"}}
		if mp := pred.Metrics[1]; mp.RuleOutcome != "dropped" || !slices.Equal(mp.AffectingRules, wantRefs) {
			t.Errorf("m_discarded = (%q, %+v), want (dropped, %+v)", mp.RuleOutcome, mp.AffectingRules, wantRefs)
		}
	})

	t.Run("precedence dropped > collapsed > mutated and ascending order", func(t *testing.T) {
		// Rule 1 (dynamic __name__ replace):
		//  - series with target="" clears __name__ -> dropped by Rule 1
		//  - series with target="m_new" survives and is mutated by Rule 1
		//  - two surviving series with target="m_new" and same remaining labels collapse on Rule 1
		// Rule 2 (replace): sets tier="v1" (1-to-1 mutation)
		// Rule 3 (drop_label): drops pod (collapses surviving series)
		cat := &mockCatalogue{
			series: []mockSeries{
				{metricID: 1, metricName: "m_mixed", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_mixed"}, {Name: "pod", Value: "p1"}, {Name: "target", Value: ""}}},
				{metricID: 1, metricName: "m_mixed", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_mixed"}, {Name: "pod", Value: "p1"}, {Name: "target", Value: "m_new"}}},
				{metricID: 1, metricName: "m_mixed", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_mixed"}, {Name: "pod", Value: "p2"}, {Name: "target", Value: "m_new"}}},
			},
			metrics: []mockMetric{{metricID: 1, name: "m_mixed", activeSeries: 3}},
		}
		rs := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{
					ID:           "r-dyn-name",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"__name__", "target"},
					Regex:        "m_mixed;(.*)",
					TargetLabel:  "__name__",
					Replacement:  strPtr("$1"),
				},
				{
					ID:           "r-add-tier",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"__name__"},
					Regex:        "m_new",
					TargetLabel:  "tier",
					Replacement:  strPtr("v1"),
				},
				{
					ID:      "r-drop-pod",
					Kind:    rules.KindDropLabel,
					Enabled: true,
					Regex:   "pod",
				},
			},
		}
		pred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			t.Fatalf("Predict failed: %v", err)
		}
		// Series 1 dropped by r-dyn-name (cleared __name__); Series 2 & 3 mutated by r-dyn-name and r-add-tier,
		// then collapsed by r-drop-pod. r-dyn-name has both dropped and mutated -> precedence "dropped".
		wantRefs := []rules.AffectingRuleRef{
			{ID: "r-dyn-name", Order: 1, Kind: rules.KindReplace, Action: "dropped"},
			{ID: "r-add-tier", Order: 2, Kind: rules.KindReplace, Action: "mutated"},
			{ID: "r-drop-pod", Order: 3, Kind: rules.KindDropLabel, Action: "collapsed"},
		}
		mp := pred.Metrics[1]
		if mp.RuleOutcome != "collapsed" || mp.ActiveSeries != 3 || mp.DroppedSeries != 1 || mp.AfterSeries != 1 {
			t.Errorf("m_mixed counts/outcome = (%+v), want outcome=collapsed active=3 dropped=1 after=1", mp)
		}
		if !slices.Equal(mp.AffectingRules, wantRefs) {
			t.Errorf("m_mixed AffectingRules = %+v, want %+v", mp.AffectingRules, wantRefs)
		}

		// Single rule simultaneously setting droppedSteps, collapsedSteps, and mutatedSteps on the same metric
		// (metricID 70000 also exercises the metricOverflow path >= maxFlatMemoID):
		//  - m_target{k="m_target"} survives untouched (inserted first into seenTable)
		//  - m_tri{k=""} clears __name__ -> dropped by r-tri
		//  - m_tri{k="m_target"} renames to m_target{k="m_target"} -> collides -> collapsed by r-tri
		//  - m_tri{k="m_other"} renames to m_other{k="m_other"} -> survives -> mutated by r-tri
		triCat := &mockCatalogue{
			series: []mockSeries{
				{metricID: 10, metricName: "m_target", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_target"}, {Name: "k", Value: "m_target"}}},
				{metricID: 70000, metricName: "m_tri", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_tri"}, {Name: "k", Value: ""}}},
				{metricID: 70000, metricName: "m_tri", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_tri"}, {Name: "k", Value: "m_target"}}},
				{metricID: 70000, metricName: "m_tri", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_tri"}, {Name: "k", Value: "m_other"}}},
			},
			metrics: []mockMetric{
				{metricID: 10, name: "m_target", activeSeries: 1},
				{metricID: 70000, name: "m_tri", activeSeries: 3},
			},
		}
		triRS := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{
					ID:           "r-tri",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"__name__", "k"},
					Regex:        "m_tri;(.*)",
					TargetLabel:  "__name__",
					Replacement:  strPtr("$1"),
				},
			},
		}
		triPred, err := rules.Predict(triCat, triRS, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			t.Fatalf("Predict triRS failed: %v", err)
		}
		wantTri := []rules.AffectingRuleRef{{ID: "r-tri", Order: 1, Kind: rules.KindReplace, Action: "dropped"}}
		if mp := triPred.Metrics[70000]; mp.RuleOutcome != "collapsed" || mp.ActiveSeries != 3 || mp.DroppedSeries != 1 || mp.AfterSeries != 1 || !slices.Equal(mp.AffectingRules, wantTri) {
			t.Errorf("m_tri (overflow metricID 70000) = %+v, want outcome=collapsed active=3 dropped=1 after=1 refs=%+v", mp, wantTri)
		}
	})

	t.Run("collapse attribution is visit-order independent when one colliding series is unmutated", func(t *testing.T) {
		sUnmutated := mockSeries{metricID: 1, metricName: "m_ord", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_ord"}, {Name: "env", Value: "prod"}}}
		sMutated := mockSeries{metricID: 1, metricName: "m_ord", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_ord"}, {Name: "env", Value: "prod"}, {Name: "pod", Value: "p1"}}}
		rs := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "r-drop-pod", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m_ord", MatchType: rules.MatchExact, Label: "pod"},
			},
		}
		wantRefs := []rules.AffectingRuleRef{{ID: "r-drop-pod", Order: 1, Kind: rules.KindDropMetricLabel, Action: "collapsed"}}
		for _, order := range [][]mockSeries{{sUnmutated, sMutated}, {sMutated, sUnmutated}} {
			cat := &mockCatalogue{
				series:  order,
				metrics: []mockMetric{{metricID: 1, name: "m_ord", activeSeries: 2}},
			}
			pred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
			if err != nil {
				t.Fatalf("Predict failed: %v", err)
			}
			if mp := pred.Metrics[1]; mp.RuleOutcome != "collapsed" || mp.AfterSeries != 1 || !slices.Equal(mp.AffectingRules, wantRefs) {
				t.Errorf("order-dependent result: got %+v, want collapsed after=1 refs=%+v", mp, wantRefs)
			}
		}
	})

	t.Run("high rule indices across all 4 bitset words up to max_rules_per_session", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules:         make([]rules.Rule, config.MaxRules),
		}
		for i := range rs.Rules {
			rs.Rules[i] = rules.Rule{
				ID:        fmt.Sprintf("r-noop-%03d", i+1),
				Kind:      rules.KindDropMetric,
				Enabled:   true,
				Metric:    fmt.Sprintf("nonexistent_metric_%03d", i+1),
				MatchType: rules.MatchExact,
			}
		}
		// Word 1 (stepIdx=65, Order=66): 1-to-1 mutation
		rs.Rules[65] = rules.Rule{
			ID:           "r-word1-mut",
			Kind:         rules.KindReplace,
			Enabled:      true,
			SourceLabels: []string{"__name__"},
			Regex:        "m_hi_collapse",
			TargetLabel:  "tier",
			Replacement:  strPtr("w1"),
		}
		// Word 2 (stepIdx=130, Order=131): collapse pod
		rs.Rules[130] = rules.Rule{
			ID:        "r-word2-col",
			Kind:      rules.KindDropMetricLabel,
			Enabled:   true,
			Metric:    "m_hi_collapse",
			MatchType: rules.MatchExact,
			Label:     "pod",
		}
		// Word 3 (stepIdx=199, Order=200): drop metric
		rs.Rules[199] = rules.Rule{
			ID:        "r-word3-drop",
			Kind:      rules.KindDropMetric,
			Enabled:   true,
			Metric:    "m_hi_drop",
			MatchType: rules.MatchExact,
		}

		cat := &mockCatalogue{
			series: []mockSeries{
				{metricID: 1, metricName: "m_hi_collapse", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_hi_collapse"}, {Name: "pod", Value: "p1"}}},
				{metricID: 1, metricName: "m_hi_collapse", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_hi_collapse"}, {Name: "pod", Value: "p2"}}},
				{metricID: 2, metricName: "m_hi_drop", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_hi_drop"}}},
			},
			metrics: []mockMetric{
				{metricID: 1, name: "m_hi_collapse", activeSeries: 2},
				{metricID: 2, name: "m_hi_drop", activeSeries: 1},
			},
		}

		pred, err := rules.Predict(cat, rs, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			t.Fatalf("Predict 200-rule set failed: %v", err)
		}
		wantCollapse := []rules.AffectingRuleRef{
			{ID: "r-word1-mut", Order: 66, Kind: rules.KindReplace, Action: "mutated"},
			{ID: "r-word2-col", Order: 131, Kind: rules.KindDropMetricLabel, Action: "collapsed"},
		}
		if mp := pred.Metrics[1]; mp.RuleOutcome != "collapsed" || !slices.Equal(mp.AffectingRules, wantCollapse) {
			t.Errorf("m_hi_collapse = (%q, %+v), want (collapsed, %+v)", mp.RuleOutcome, mp.AffectingRules, wantCollapse)
		}
		wantDrop := []rules.AffectingRuleRef{
			{ID: "r-word3-drop", Order: 200, Kind: rules.KindDropMetric, Action: "dropped"},
		}
		if mp := pred.Metrics[2]; mp.RuleOutcome != "dropped" || !slices.Equal(mp.AffectingRules, wantDrop) {
			t.Errorf("m_hi_drop = (%q, %+v), want (dropped, %+v)", mp.RuleOutcome, mp.AffectingRules, wantDrop)
		}
	})

	t.Run("PredictionCache clonePrediction deep-copies AffectingRules", func(t *testing.T) {
		cat := &mockCatalogue{
			gen: 1,
			series: []mockSeries{
				{metricID: 1, metricName: "m_cached", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_cached"}, {Name: "pod", Value: "p1"}}},
				{metricID: 1, metricName: "m_cached", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_cached"}, {Name: "pod", Value: "p2"}}},
			},
			metrics: []mockMetric{{metricID: 1, name: "m_cached", activeSeries: 2}},
		}
		compiled, err := rules.Compile(rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{ID: "r-cache-1", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "m_cached", MatchType: rules.MatchExact, Label: "pod"},
			},
		})
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}

		cache := rules.NewPredictionCache(nil)
		pred1 := cache.Get(cat, compiled, 1, config.DefaultIncludedDPM, now)
		if len(pred1.Metrics[1].AffectingRules) != 1 {
			t.Fatalf("pred1 AffectingRules = %+v, want 1 entry", pred1.Metrics[1].AffectingRules)
		}
		// Mutate caller's returned slice in place.
		pred1.Metrics[1].AffectingRules[0].ID = "tampered"
		pred1.Metrics[1].AffectingRules[0].Action = "tampered"

		pred2 := cache.Get(cat, compiled, 1, config.DefaultIncludedDPM, now)
		if cat.visitSeriesCalls.Load() != 1 {
			t.Fatalf("expected cache hit with visitSeriesCalls=1, got %d", cat.visitSeriesCalls.Load())
		}
		want := []rules.AffectingRuleRef{{ID: "r-cache-1", Order: 1, Kind: rules.KindDropMetricLabel, Action: "collapsed"}}
		if !slices.Equal(pred2.Metrics[1].AffectingRules, want) {
			t.Fatalf("cached AffectingRules mutated by caller: got %+v, want %+v", pred2.Metrics[1].AffectingRules, want)
		}
	})

	t.Run("cross-metric __name__ plain rename vs rename-merge full collision", func(t *testing.T) {
		// a. Plain __name__ rename (no collision) -> kept + action "mutated".
		plainCat := &mockCatalogue{
			series: []mockSeries{
				{metricID: 1, metricName: "m_plain_old", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_plain_old"}, {Name: "job", Value: "a"}}},
				{metricID: 1, metricName: "m_plain_old", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_plain_old"}, {Name: "job", Value: "b"}}},
			},
			metrics: []mockMetric{{metricID: 1, name: "m_plain_old", activeSeries: 2}},
		}
		plainRS := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{
					ID:           "r-plain-rename",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"__name__"},
					Regex:        "m_plain_old",
					TargetLabel:  "__name__",
					Replacement:  strPtr("m_plain_new"),
				},
			},
		}
		plainPred, err := rules.Predict(plainCat, plainRS, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			t.Fatalf("Predict plainRS failed: %v", err)
		}
		wantPlainRefs := []rules.AffectingRuleRef{{ID: "r-plain-rename", Order: 1, Kind: rules.KindReplace, Action: "mutated"}}
		if mp := plainPred.Metrics[1]; mp.RuleOutcome != rules.RuleOutcomeKept || mp.ActiveSeries != 2 || mp.SurvivingPreCollapse != 2 || mp.AfterSeries != 2 || !slices.Equal(mp.AffectingRules, wantPlainRefs) {
			t.Errorf("plain rename = %+v, want outcome=kept active=2 surviving=2 after=2 refs=%+v", mp, wantPlainRefs)
		}

		// b. Cross-metric __name__ rename-merge where every series of metric B
		// collides with metric A: the metric losing all post-rule slots has
		// SurvivingPreCollapse > 0 and AfterSeries == 0, so it MUST be classified
		// as "collapsed" (never "dropped") with action "collapsed" in both visit orders.
		seriesA := []mockSeries{
			{metricID: 1, metricName: "m_a", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_a"}, {Name: "job", Value: "web"}}},
			{metricID: 1, metricName: "m_a", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_a"}, {Name: "job", Value: "api"}}},
		}
		seriesB := []mockSeries{
			{metricID: 2, metricName: "m_b", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_b"}, {Name: "job", Value: "web"}}},
			{metricID: 2, metricName: "m_b", labels: []pipeline.LabelPair{{Name: "__name__", Value: "m_b"}, {Name: "job", Value: "api"}}},
		}
		mergeRS := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{
					ID:           "r-rename-merge",
					Kind:         rules.KindReplace,
					Enabled:      true,
					SourceLabels: []string{"__name__"},
					Regex:        "m_b",
					TargetLabel:  "__name__",
					Replacement:  strPtr("m_a"),
				},
			},
		}
		wantCollapsedRefs := []rules.AffectingRuleRef{{ID: "r-rename-merge", Order: 1, Kind: rules.KindReplace, Action: "collapsed"}}
		wantMutatedRefs := []rules.AffectingRuleRef{{ID: "r-rename-merge", Order: 1, Kind: rules.KindReplace, Action: "mutated"}}

		// Order 1: A first, then B -> B loses all post-rule slots to collision.
		catAB := &mockCatalogue{
			series: append(append([]mockSeries(nil), seriesA...), seriesB...),
			metrics: []mockMetric{
				{metricID: 1, name: "m_a", activeSeries: 2},
				{metricID: 2, name: "m_b", activeSeries: 2},
			},
		}
		predAB, err := rules.Predict(catAB, mergeRS, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			t.Fatalf("Predict AB failed: %v", err)
		}
		if mpA := predAB.Metrics[1]; mpA.RuleOutcome != rules.RuleOutcomeKept || mpA.AfterSeries != 2 || len(mpA.AffectingRules) != 0 {
			t.Errorf("order A-then-B m_a = %+v, want kept after=2 refs=[]", mpA)
		}
		if mpB := predAB.Metrics[2]; mpB.RuleOutcome != rules.RuleOutcomeCollapsed || mpB.DroppedSeries != 0 || mpB.SurvivingPreCollapse != 2 || mpB.AfterSeries != 0 || !slices.Equal(mpB.AffectingRules, wantCollapsedRefs) {
			t.Errorf("order A-then-B m_b = %+v, want collapsed dropped=0 surviving=2 after=0 refs=%+v", mpB, wantCollapsedRefs)
		}

		// Order 2: B first, then A -> A loses all post-rule slots to collision.
		catBA := &mockCatalogue{
			series: append(append([]mockSeries(nil), seriesB...), seriesA...),
			metrics: []mockMetric{
				{metricID: 1, name: "m_a", activeSeries: 2},
				{metricID: 2, name: "m_b", activeSeries: 2},
			},
		}
		predBA, err := rules.Predict(catBA, mergeRS, config.DefaultIncludedDPM, now, nil)
		if err != nil {
			t.Fatalf("Predict BA failed: %v", err)
		}
		if mpB := predBA.Metrics[2]; mpB.RuleOutcome != rules.RuleOutcomeKept || mpB.AfterSeries != 2 || !slices.Equal(mpB.AffectingRules, wantMutatedRefs) {
			t.Errorf("order B-then-A m_b = %+v, want kept after=2 refs=%+v", mpB, wantMutatedRefs)
		}
		if mpA := predBA.Metrics[1]; mpA.RuleOutcome != rules.RuleOutcomeCollapsed || mpA.DroppedSeries != 0 || mpA.SurvivingPreCollapse != 2 || mpA.AfterSeries != 0 || !slices.Equal(mpA.AffectingRules, wantCollapsedRefs) {
			t.Errorf("order B-then-A m_a = %+v, want collapsed dropped=0 surviving=2 after=0 refs=%+v", mpA, wantCollapsedRefs)
		}
	})
}

func TestCompiledStepAccessors(t *testing.T) {
	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{ID: "dm", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_", MatchType: rules.MatchPrefix},
			{ID: "dml-dollar", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "http_requests_total", MatchType: rules.MatchExact, Label: "k8s.pod.$name"},
			{ID: "dl", Kind: rules.KindDropLabel, Enabled: true, Regex: "tmp_.*"},
			{ID: "kl", Kind: rules.KindKeepLabels, Enabled: true, Regex: "__name__|env|job"},
			{ID: "rep-static-escaped", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, Regex: "prod", TargetLabel: "tier$$1", Replacement: strPtr("$$cost")},
			{ID: "rep-static-empty", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, Regex: "dev", TargetLabel: "debug_flag", Replacement: strPtr("")},
			{ID: "rep-dynamic-target", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"src"}, Regex: "([^/]+)/(.*)", TargetLabel: "lbl_$1", Replacement: strPtr("$2")},
			{ID: "rep-default-repl", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"env"}, Regex: "(.*)", TargetLabel: "env_copy"},
		},
	}

	compiled, err := rules.Compile(rs)
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	steps := compiled.Steps()
	if len(steps) != len(rs.Rules) {
		t.Fatalf("got %d steps, want %d", len(steps), len(rs.Rules))
	}

	// 0: drop_metric -> non-replace, mutates nothing.
	if tgt, ok := steps[0].StaticTarget(); ok || tgt != "" {
		t.Errorf("drop_metric StaticTarget() = (%q, %v), want (\"\", false)", tgt, ok)
	}
	if repl, ok := steps[0].StaticReplacement(); ok || repl != "" {
		t.Errorf("drop_metric StaticReplacement() = (%q, %v), want (\"\", false)", repl, ok)
	}
	if steps[0].MutatesLabel("__name__") || steps[0].MutatesLabel("env") {
		t.Errorf("drop_metric should not mutate labels")
	}

	// 1: drop_metric_label with $ in label -> StaticTarget unescapes $$ -> $, StaticReplacement is "".
	if tgt, ok := steps[1].StaticTarget(); !ok || tgt != "k8s.pod.$name" {
		t.Errorf("drop_metric_label StaticTarget() = (%q, %v), want (\"k8s.pod.$name\", true)", tgt, ok)
	}
	if repl, ok := steps[1].StaticReplacement(); !ok || repl != "" {
		t.Errorf("drop_metric_label StaticReplacement() = (%q, %v), want (\"\", true)", repl, ok)
	}
	if !steps[1].MutatesLabel("k8s.pod.$name") || steps[1].MutatesLabel("other") || steps[1].MutatesLabel("__name__") {
		t.Errorf("drop_metric_label MutatesLabel mismatch")
	}

	// 2: drop_label -> non-replace, mutates matching labels only.
	if _, ok := steps[2].StaticTarget(); ok {
		t.Errorf("drop_label StaticTarget() should be false")
	}
	if !steps[2].MutatesLabel("tmp_foo") || steps[2].MutatesLabel("env") {
		t.Errorf("drop_label MutatesLabel mismatch")
	}

	// 3: keep_labels -> mutates labels NOT matching regex.
	if steps[3].MutatesLabel("__name__") || steps[3].MutatesLabel("env") || !steps[3].MutatesLabel("pod") {
		t.Errorf("keep_labels MutatesLabel mismatch")
	}

	// 4: replace with $$ escaped static target and replacement.
	if tgt, ok := steps[4].StaticTarget(); !ok || tgt != "tier$1" {
		t.Errorf("rep-static-escaped StaticTarget() = (%q, %v), want (\"tier$1\", true)", tgt, ok)
	}
	if repl, ok := steps[4].StaticReplacement(); !ok || repl != "$cost" {
		t.Errorf("rep-static-escaped StaticReplacement() = (%q, %v), want (\"$cost\", true)", repl, ok)
	}
	if !steps[4].MutatesLabel("tier$1") || steps[4].MutatesLabel("tier$$1") || steps[4].MutatesLabel("env") {
		t.Errorf("rep-static-escaped MutatesLabel mismatch")
	}

	// 5: replace with static target and empty replacement.
	if tgt, ok := steps[5].StaticTarget(); !ok || tgt != "debug_flag" {
		t.Errorf("rep-static-empty StaticTarget() = (%q, %v), want (\"debug_flag\", true)", tgt, ok)
	}
	if repl, ok := steps[5].StaticReplacement(); !ok || repl != "" {
		t.Errorf("rep-static-empty StaticReplacement() = (%q, %v), want (\"\", true)", repl, ok)
	}

	// 6: replace with dynamic target and capture replacement -> mutates any label.
	if tgt, ok := steps[6].StaticTarget(); ok || tgt != "" {
		t.Errorf("rep-dynamic-target StaticTarget() = (%q, %v), want (\"\", false)", tgt, ok)
	}
	if repl, ok := steps[6].StaticReplacement(); ok || repl != "" {
		t.Errorf("rep-dynamic-target StaticReplacement() = (%q, %v), want (\"\", false)", repl, ok)
	}
	if !steps[6].MutatesLabel("anything") || !steps[6].MutatesLabel("__name__") {
		t.Errorf("rep-dynamic-target should mutate arbitrary labels")
	}

	// 7: replace with static target and default $1 replacement.
	if tgt, ok := steps[7].StaticTarget(); !ok || tgt != "env_copy" {
		t.Errorf("rep-default-repl StaticTarget() = (%q, %v), want (\"env_copy\", true)", tgt, ok)
	}
	if repl, ok := steps[7].StaticReplacement(); ok || repl != "" {
		t.Errorf("rep-default-repl StaticReplacement() = (%q, %v), want (\"\", false)", repl, ok)
	}
	if !steps[7].MutatesLabel("env_copy") || steps[7].MutatesLabel("env") {
		t.Errorf("rep-default-repl MutatesLabel mismatch")
	}
}

func TestModeEnforceEvaluatorAllKindsAndBounds(t *testing.T) {
	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{ID: "r1", Kind: rules.KindDropMetric, Enabled: true, Metric: "drop_me", MatchType: rules.MatchExact},
			{ID: "r2", Kind: rules.KindDropLabel, Enabled: true, Regex: "pod_uid"},
			{ID: "r3", Kind: rules.KindDropSeries, Enabled: true, Label: "env", Regex: "debug"},
			{ID: "r4", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"__name__"}, Regex: "old_(.*)", TargetLabel: "__name__", Replacement: strPtr("new_$1")},
			{ID: "r5", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"override_name"}, Regex: "(.*)", TargetLabel: "__name__", Replacement: strPtr("$1")},
		},
	}
	compiled, err := rules.Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	eval := rules.NewEvaluator(func() *rules.CompiledRuleSet { return compiled })

	batch := &pipeline.Batch{
		Protocol: pipeline.ProtocolPRW2,
		Series: []pipeline.SeriesRecord{
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "drop_me"}, {Name: "job", Value: "api"}, {Name: "override_name", Value: "drop_me"}}},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "keep_exact"}, {Name: "job", Value: "api"}, {Name: "override_name", Value: "keep_exact"}}},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "keep_mutated"}, {Name: "job", Value: "api"}, {Name: "override_name", Value: "keep_mutated"}, {Name: "pod_uid", Value: "uid-1"}}},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "keep_mutated"}, {Name: "env", Value: "debug"}, {Name: "override_name", Value: "keep_mutated"}}},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "old_counter"}, {Name: "job", Value: "api"}, {Name: "override_name", Value: "new_counter"}}},
			{Labels: []pipeline.LabelPair{{Name: "__name__", Value: "cleared_metric"}}},
		},
	}

	// Predict-only returns nil Verdicts and zero allocations.
	predEval, err := eval.Evaluate(context.Background(), pipeline.ModePredictOnly, batch)
	if err != nil {
		t.Fatalf("Evaluate(ModePredictOnly) error = %v", err)
	}
	if predEval.Verdicts != nil || predEval.Stats.InputSeries != len(batch.Series) {
		t.Fatalf("ModePredictOnly = %+v, want nil verdicts", predEval)
	}

	// ModeEnforce evaluates all series non-destructively.
	got, err := eval.Evaluate(context.Background(), pipeline.ModeEnforce, batch)
	if err != nil {
		t.Fatalf("Evaluate(ModeEnforce) error = %v", err)
	}
	if got.Stats.InputSeries != 6 || got.Stats.DroppedSeries != 3 || got.Stats.MutatedSeries != 2 {
		t.Fatalf("Stats = %+v, want input=6 dropped=3 mutated=2", got.Stats)
	}
	if !got.Verdicts[0].Dropped {
		t.Errorf("series 0 should be dropped")
	}
	// Series 1 is unmutated surviving -> zero-valued verdict (zero copy).
	if got.Verdicts[1].Dropped || got.Verdicts[1].Mutated || got.Verdicts[1].OutLabels != nil {
		t.Errorf("series 1 verdict = %+v, want zero-valued unmutated verdict", got.Verdicts[1])
	}
	// Series 2 had pod_uid dropped.
	wantS2 := []pipeline.LabelPair{{Name: "__name__", Value: "keep_mutated"}, {Name: "job", Value: "api"}, {Name: "override_name", Value: "keep_mutated"}}
	if !got.Verdicts[2].Mutated || !slices.Equal(got.Verdicts[2].OutLabels, wantS2) {
		t.Errorf("series 2 verdict = %+v, want %+v", got.Verdicts[2], wantS2)
	}
	// Series 3 dropped by env=debug.
	if !got.Verdicts[3].Dropped {
		t.Errorf("series 3 should be dropped")
	}
	// Series 4 renamed __name__ -> new_counter.
	wantS4 := []pipeline.LabelPair{{Name: "__name__", Value: "new_counter"}, {Name: "job", Value: "api"}, {Name: "override_name", Value: "new_counter"}}
	if !got.Verdicts[4].Mutated || !slices.Equal(got.Verdicts[4].OutLabels, wantS4) {
		t.Errorf("series 4 verdict = %+v, want %+v", got.Verdicts[4], wantS4)
	}
	// Series 5 had __name__ cleared dynamically -> dropped.
	if !got.Verdicts[5].Dropped {
		t.Errorf("series 5 with cleared __name__ should be dropped")
	}
	// Input batch remains untouched.
	if len(batch.Series[2].Labels) != 4 || batch.Series[4].Labels[0].Value != "old_counter" {
		t.Fatalf("Evaluate mutated input batch labels")
	}
}

func TestModeEnforceExpansionLimits(t *testing.T) {
	t.Run("replace expanding label value past MaxLabelValueBytes returns ErrEnforceLimitExceeded", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{
					ID: "expand1", Kind: rules.KindReplace, Enabled: true,
					SourceLabels: []string{"seed"}, Regex: "(.+)", TargetLabel: "expanded",
					Replacement: strPtr("$1$1$1$1$1"),
				},
			},
		}
		compiled, err := rules.Compile(rs)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		eval := rules.NewEvaluator(func() *rules.CompiledRuleSet { return compiled })
		batch := &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series: []pipeline.SeriesRecord{{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "m"},
					{Name: "seed", Value: strings.Repeat("a", 1024)}, // 5*1024 > 4096
				},
			}},
		}
		if _, err := eval.Evaluate(context.Background(), pipeline.ModeEnforce, batch); !errors.Is(err, rules.ErrEnforceLimitExceeded) {
			t.Fatalf("Evaluate error = %v, want ErrEnforceLimitExceeded", err)
		}
	})

	t.Run("replace adding labels past MaxLabelsPerSeries returns ErrEnforceLimitExceeded", func(t *testing.T) {
		rs := rules.RuleSet{
			SchemaVersion: rules.SchemaVersion,
			Rules: []rules.Rule{
				{
					ID: "add1", Kind: rules.KindReplace, Enabled: true,
					SourceLabels: []string{"__name__"}, Regex: "(.+)", TargetLabel: "extra_label",
					Replacement: strPtr("v"),
				},
			},
		}
		compiled, err := rules.Compile(rs)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		eval := rules.NewEvaluator(func() *rules.CompiledRuleSet { return compiled })
		lbls := make([]pipeline.LabelPair, 0, config.MaxLabelsPerSeries)
		lbls = append(lbls, pipeline.LabelPair{Name: "__name__", Value: "m"})
		for i := 1; i < config.MaxLabelsPerSeries; i++ {
			lbls = append(lbls, pipeline.LabelPair{Name: fmt.Sprintf("k%03d", i), Value: "v"})
		}
		batch := &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series:   []pipeline.SeriesRecord{{Labels: lbls}},
		}
		if _, err := eval.Evaluate(context.Background(), pipeline.ModeEnforce, batch); !errors.Is(err, rules.ErrEnforceLimitExceeded) {
			t.Fatalf("Evaluate error = %v, want ErrEnforceLimitExceeded", err)
		}
	})
}

func TestModeEnforceVerdictMemoryBudgetConcurrentStress(t *testing.T) {
	// Issue #98: small incoming batches expanded by replace rules must stay
	// bounded by the process-wide ForwardVerdictPool under concurrent load,
	// fail closed cleanly with ErrVerdictPoolExhausted when exhausted, and
	// release all reserved bytes on ReleaseVerdicts() or error.
	rs := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{
				ID: "expand", Kind: rules.KindReplace, Enabled: true,
				SourceLabels: []string{"seed"}, Regex: "(.+)", TargetLabel: "blob1",
				Replacement: strPtr("$1$1$1$1"),
			},
			{
				ID: "expand2", Kind: rules.KindReplace, Enabled: true,
				SourceLabels: []string{"seed"}, Regex: "(.+)", TargetLabel: "blob2",
				Replacement: strPtr("$1$1$1$1"),
			},
		},
	}
	compiled, err := rules.Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	// Each batch has 40 series * ~8 KiB expanded labels = ~320 KiB verdicts.
	// Configure a 1 MiB global / 1 MiB per-session pool so at most ~3 concurrent
	// batches can hold expanded verdicts simultaneously while 16 goroutines contend.
	const poolLimit int64 = 1 << 20
	pool := limit.NewBytePool(poolLimit)
	eval := rules.NewEvaluatorWithPool(func() *rules.CompiledRuleSet { return compiled }, pool)

	makeSmallBatch := func(sessionID string) *pipeline.Batch {
		series := make([]pipeline.SeriesRecord, 40)
		seed := strings.Repeat("x", 1000)
		for i := range series {
			series[i] = pipeline.SeriesRecord{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "tiny_metric"},
					{Name: "seed", Value: seed},
					{Name: "idx", Value: fmt.Sprintf("%d", i)},
				},
			}
		}
		return &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series:   series,
		}
	}

	// Barrier ensures all admitted batches hold their verdicts simultaneously
	// before releasing, simulating Stage 4 queueing before network I/O.
	const workers = 16
	var (
		wg        sync.WaitGroup
		admitted  atomic.Int64
		exhausted atomic.Int64
		otherErrs atomic.Int64
		maxUsed   atomic.Int64
		releaseCh = make(chan struct{})
		readyWG   sync.WaitGroup
	)
	readyWG.Add(workers)
	for g := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sessionID := fmt.Sprintf("sess-%d", id%4)
			eb, evalErr := eval.Evaluate(context.Background(), pipeline.ModeEnforce, makeSmallBatch(sessionID))
			used := pool.GlobalUsed()
			for {
				prev := maxUsed.Load()
				if used <= prev || maxUsed.CompareAndSwap(prev, used) {
					break
				}
			}
			if evalErr != nil {
				readyWG.Done()
				if errors.Is(evalErr, rules.ErrVerdictPoolExhausted) && errors.Is(evalErr, limit.ErrPoolExhausted) {
					exhausted.Add(1)
				} else {
					otherErrs.Add(1)
				}
				return
			}
			admitted.Add(1)
			readyWG.Done()
			<-releaseCh
			eb.ReleaseVerdicts()
		}(g)
	}

	readyWG.Wait()
	if gotMax := maxUsed.Load(); gotMax > poolLimit {
		t.Errorf("peak ForwardVerdictPool usage %d exceeded pool limit %d", gotMax, poolLimit)
	}
	close(releaseCh)
	wg.Wait()

	if otherErrs.Load() != 0 {
		t.Fatalf("unexpected non-exhaustion errors: %d", otherErrs.Load())
	}
	if admitted.Load() == 0 {
		t.Fatalf("expected at least 1 batch admitted, got 0")
	}
	if exhausted.Load() == 0 {
		t.Fatalf("expected concurrent expanded batches to trip ForwardVerdictPool exhaustion, got 0 exhausted (admitted=%d)", admitted.Load())
	}
	if usedAfter := pool.GlobalUsed(); usedAfter != 0 {
		t.Fatalf("ForwardVerdictPool leaked %d bytes after ReleaseVerdicts()", usedAfter)
	}
}
