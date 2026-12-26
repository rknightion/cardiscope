// SPDX-License-Identifier: Apache-2.0

// Package rules implements the cardiscope JSON Rule IR, validation, pure
// compilation, Prometheus-compatible relabelling, and single-pass cardinality
// prediction.
package rules

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/config"
)

const (
	// SchemaVersion is the only supported RuleSet schema_version in v1.
	SchemaVersion = 1

	// DefaultSeparator is Prometheus's default relabel source-label separator.
	DefaultSeparator = ";"

	// DefaultReplacement is Prometheus's default relabel replacement template.
	DefaultReplacement = "$1"

	// MetricNameLabel is the reserved Prometheus metric name label.
	MetricNameLabel = "__name__"

	KindDropMetric      = "drop_metric"
	KindKeepMetrics     = "keep_metrics"
	KindDropMetricLabel = "drop_metric_label"
	KindDropLabel       = "drop_label"
	KindKeepLabels      = "keep_labels"
	KindDropSeries      = "drop_series"
	KindKeepSeries      = "keep_series"
	KindReplace         = "replace"

	MatchExact  = "exact"
	MatchPrefix = "prefix"
	MatchSuffix = "suffix"
	MatchRegex  = "regex"
)

// RuleSet is the ordered JSON Rule IR (schema_version: 1) driving prediction,
// Alloy emission, Adaptive Metrics emission, and rule export/import.
type RuleSet struct {
	SchemaVersion int        `json:"schema_version"`
	ExportedAt    *time.Time `json:"exported_at,omitempty"`
	Rules         []Rule     `json:"rules"`
}

// Rule describes a single rule in a RuleSet.
type Rule struct {
	ID           string   `json:"id"`
	Kind         string   `json:"kind"`
	Enabled      bool     `json:"enabled"`
	Comment      string   `json:"comment,omitempty"`
	Metric       string   `json:"metric,omitempty"`
	MatchType    string   `json:"match_type,omitempty"`
	Metrics      []string `json:"metrics,omitempty"`
	Label        string   `json:"label,omitempty"`
	Regex        string   `json:"regex,omitempty"`
	SourceLabels []string `json:"source_labels,omitempty"`
	Separator    *string  `json:"separator,omitempty"`
	TargetLabel  string   `json:"target_label,omitempty"`
	Replacement  *string  `json:"replacement,omitempty"`
	Aggregations []string `json:"aggregations,omitempty"`
}

// FieldError describes one structured validation error on a RuleSet or Rule.
type FieldError struct {
	RuleID  string `json:"rule_id,omitempty"`
	Field   string `json:"field"`
	Message string `json:"message"`
}

// ValidationError is returned by Compile when Validate reports one or more
// FieldErrors.
type ValidationError struct {
	Errors []FieldError
}

// Error implements error with a summary of the first field error.
func (e *ValidationError) Error() string {
	if e == nil || len(e.Errors) == 0 {
		return "validation failed"
	}
	first := e.Errors[0]
	if first.RuleID != "" {
		return fmt.Sprintf("validation failed (%d errors): rule %s field %s: %s", len(e.Errors), first.RuleID, first.Field, first.Message)
	}
	return fmt.Sprintf("validation failed (%d errors): field %s: %s", len(e.Errors), first.Field, first.Message)
}

// Action identifies one of the five Prometheus relabel actions emitted by the IR.
type Action string

const (
	ActionDrop      Action = "drop"
	ActionKeep      Action = "keep"
	ActionReplace   Action = "replace"
	ActionLabelDrop Action = "labeldrop"
	ActionLabelKeep Action = "labelkeep"
)

// CompiledStep is a validated, compiled Prometheus relabel step ready for
// evaluation or Alloy emission.
type CompiledStep struct {
	RuleID         string
	RuleOrder      int
	RuleKind       string
	Comment        string
	Action         Action
	SourceLabels   []string
	Separator      string
	SeparatorSet   bool
	RawRegex       string
	Regex          *regexp.Regexp
	TargetLabel    string
	Replacement    string
	ReplacementSet bool

	canMemoByMetric      bool
	staticTarget         bool
	staticTargetVal      string
	staticTargetValid    bool
	staticReplacement    bool
	staticReplacementVal string
	targetBytes          []byte
	replacementBytes     []byte
}

// StaticTarget reports whether the step has a capture-free target label
// template and returns its expanded literal name (with $$ unescaped to $).
// Returns ("", false) for non-replace actions or dynamic templates containing
// capture references.
func (s CompiledStep) StaticTarget() (string, bool) {
	if s.Action != ActionReplace || !s.staticTarget {
		return "", false
	}
	return s.staticTargetVal, true
}

// StaticReplacement reports whether the step has a capture-free replacement
// template and returns its expanded literal value (with $$ unescaped to $).
// Returns ("", false) for non-replace actions or dynamic templates containing
// capture references.
func (s CompiledStep) StaticReplacement() (string, bool) {
	if s.Action != ActionReplace || !s.staticReplacement {
		return "", false
	}
	return s.staticReplacementVal, true
}

// MutatesLabel reports whether this compiled step can add, modify, or delete
// the given label name.
func (s CompiledStep) MutatesLabel(name string) bool {
	return stepMutatesLabel(&s, name)
}

// CompiledRuleSet holds the ordered relabel steps compiled from the enabled
// rules of a validated RuleSet.
type CompiledRuleSet struct {
	steps []CompiledStep
}

// Steps returns a defensive copy of the compiled relabel steps.
func (c *CompiledRuleSet) Steps() []CompiledStep {
	if c == nil || len(c.steps) == 0 {
		return nil
	}
	out := make([]CompiledStep, len(c.steps))
	for i, s := range c.steps {
		if len(s.SourceLabels) > 0 {
			sl := make([]string, len(s.SourceLabels))
			copy(sl, s.SourceLabels)
			s.SourceLabels = sl
		}
		out[i] = s
	}
	return out
}

// StepCount returns the number of enabled compiled steps.
func (c *CompiledRuleSet) StepCount() int {
	if c == nil {
		return 0
	}
	return len(c.steps)
}

// MutatesAllLabels reports whether any compiled step can target an arbitrary
// label name dynamically (an ActionReplace step with a non-static TargetLabel).
func (c *CompiledRuleSet) MutatesAllLabels() bool {
	if c == nil {
		return false
	}
	for i := range c.steps {
		step := &c.steps[i]
		if step.Action == ActionReplace && !step.staticTarget {
			return true
		}
	}
	return false
}

// MayMutateMetricName reports whether any compiled step can add, modify, or
// delete __name__.
func (c *CompiledRuleSet) MayMutateMetricName() bool {
	if c == nil {
		return false
	}
	for i := range c.steps {
		if stepMayMutateName(&c.steps[i]) {
			return true
		}
	}
	return false
}

// MutatesLabel reports whether any compiled step can add, modify, or delete the
// given label name.
func (c *CompiledRuleSet) MutatesLabel(name string) bool {
	if c == nil {
		return false
	}
	for i := range c.steps {
		if stepMutatesLabel(&c.steps[i], name) {
			return true
		}
	}
	return false
}

// DropsMetricByNameOnly reports whether a series with pre-rule __name__ equal
// to name is guaranteed to be dropped by a __name__-only drop or keep step
// before any step that may mutate __name__.
func (c *CompiledRuleSet) DropsMetricByNameOnly(name string) bool {
	if c == nil {
		return false
	}
	for i := range c.steps {
		step := &c.steps[i]
		if stepMayMutateName(step) {
			return false
		}
		if len(step.SourceLabels) == 1 && step.SourceLabels[0] == MetricNameLabel {
			switch step.Action {
			case ActionDrop:
				if step.Regex != nil && step.Regex.MatchString(name) {
					return true
				}
			case ActionKeep:
				if step.Regex != nil && !step.Regex.MatchString(name) {
					return true
				}
			}
		}
	}
	return false
}

// NewRuleID generates a random RFC 9562 UUIDv4 string using crypto/rand.
func NewRuleID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate rule uuid: %w", err)
	}
	// RFC 9562 Section 5.4: version 4 (0100) and variant (10xx).
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// EnsureIDs populates any empty Rule.ID in rs with a freshly generated RFC 9562
// UUIDv4 while preserving all existing non-empty IDs.
func EnsureIDs(rs *RuleSet) error {
	if rs == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(rs.Rules))
	for i := range rs.Rules {
		if rs.Rules[i].ID != "" {
			seen[rs.Rules[i].ID] = struct{}{}
		}
	}
	for i := range rs.Rules {
		if rs.Rules[i].ID != "" {
			continue
		}
		for {
			id, err := NewRuleID()
			if err != nil {
				return err
			}
			if _, dup := seen[id]; dup {
				continue
			}
			rs.Rules[i].ID = id
			seen[id] = struct{}{}
			break
		}
	}
	return nil
}

// IsValidLabelName reports whether name is valid in Prometheus 3.x UTF-8 mode:
// non-empty valid UTF-8 containing no ASCII control characters (< 0x20 or 0x7f).
func IsValidLabelName(name string) bool {
	if len(name) == 0 || !utf8.ValidString(name) {
		return false
	}
	for i := 0; i < len(name); i++ {
		if name[i] < 0x20 || name[i] == 0x7f {
			return false
		}
	}
	return true
}

// IsLegacyLabelName reports whether name conforms to the pre-3.0 Prometheus
// legacy label grammar ^[a-zA-Z_][a-zA-Z0-9_]*$.
func IsLegacyLabelName(name string) bool {
	if len(name) == 0 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if i == 0 {
			if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && c != '_' {
				return false
			}
			continue
		}
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

// IsValidAggregation reports whether agg is one of the five verified Grafana
// Cloud Adaptive Metrics aggregation functions.
func IsValidAggregation(agg string) bool {
	switch agg {
	case "sum:counter", "sum", "min", "max", "count":
		return true
	default:
		return false
	}
}

// DecodeRuleSetJSON decodes a single RuleSet JSON document strictly, rejecting
// unknown fields and trailing tokens.
func DecodeRuleSetJSON(r io.Reader) (RuleSet, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()

	var rs RuleSet
	if err := dec.Decode(&rs); err != nil {
		return RuleSet{}, fmt.Errorf("decode ruleset json: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return RuleSet{}, errors.New("decode ruleset json: unexpected trailing data")
		}
		return RuleSet{}, fmt.Errorf("decode ruleset json: trailing data: %w", err)
	}
	if rs.Rules == nil {
		rs.Rules = []Rule{}
	}
	return rs, nil
}

type dmlKey struct {
	metric    string
	matchType string
}

// Validate checks every RuleSet and Rule invariant without mutating rs.
// Empty Rule.ID values are permitted here so dry-run validation succeeds before
// PUT auto-generates missing IDs via EnsureIDs.
func Validate(rs RuleSet) []FieldError {
	var errs []FieldError
	addErr := func(ruleID, field, msg string) {
		errs = append(errs, FieldError{RuleID: ruleID, Field: field, Message: msg})
	}

	if rs.SchemaVersion != SchemaVersion {
		addErr("", "schema_version", fmt.Sprintf("schema_version must be %d", SchemaVersion))
	}
	if len(rs.Rules) > config.MaxRules {
		addErr("", "rules", fmt.Sprintf("rules count %d exceeds maximum %d", len(rs.Rules), config.MaxRules))
	}

	seenIDs := make(map[string]struct{}, len(rs.Rules))
	enabledKeepMetrics := 0
	enabledDMLAggs := make(map[dmlKey]string)

	for i := range rs.Rules {
		r := &rs.Rules[i]
		rid := r.ID
		joinedDrop := r.Kind == KindDropSeries && r.Label == ""

		// Validate ID if provided.
		if rid != "" {
			idInvalid := false
			if len(rid) > config.MaxRuleFieldBytes {
				addErr("", "id", fmt.Sprintf("id exceeds %d bytes", config.MaxRuleFieldBytes))
				idInvalid = true
			} else if !IsValidLabelName(rid) {
				addErr("", "id", "id must be valid UTF-8 with no ASCII control characters")
				idInvalid = true
			}
			if _, dup := seenIDs[rid]; dup {
				errID := rid
				if idInvalid {
					errID = ""
				}
				addErr(errID, "id", "duplicate rule id")
			}
			seenIDs[rid] = struct{}{}
			if idInvalid {
				rid = ""
			}
		}

		// Universal non-regex 4 KiB and UTF-8 field caps.
		if len(r.Comment) > config.MaxRuleFieldBytes {
			addErr(rid, "comment", fmt.Sprintf("comment exceeds %d bytes", config.MaxRuleFieldBytes))
		} else if !utf8.ValidString(r.Comment) {
			addErr(rid, "comment", "comment must be valid UTF-8")
		}
		if r.Separator != nil {
			if len(*r.Separator) > config.MaxRuleFieldBytes {
				addErr(rid, "separator", fmt.Sprintf("separator exceeds %d bytes", config.MaxRuleFieldBytes))
			} else if !utf8.ValidString(*r.Separator) {
				addErr(rid, "separator", "separator must be valid UTF-8")
			}
		}
		if r.Replacement != nil {
			if len(*r.Replacement) > config.MaxRuleFieldBytes {
				addErr(rid, "replacement", fmt.Sprintf("replacement exceeds %d bytes", config.MaxRuleFieldBytes))
			} else if !utf8.ValidString(*r.Replacement) {
				addErr(rid, "replacement", "replacement must be valid UTF-8")
			}
		}
		if r.Kind != KindDropMetric || r.MatchType != MatchRegex {
			if len(r.Metric) > config.MaxRuleFieldBytes {
				addErr(rid, "metric", fmt.Sprintf("metric exceeds %d bytes", config.MaxRuleFieldBytes))
			} else if r.Metric != "" && !utf8.ValidString(r.Metric) {
				addErr(rid, "metric", "metric must be valid UTF-8")
			}
		}
		if len(r.Label) > config.MaxRuleFieldBytes {
			addErr(rid, "label", fmt.Sprintf("label exceeds %d bytes", config.MaxRuleFieldBytes))
		} else if r.Label != "" && !utf8.ValidString(r.Label) {
			addErr(rid, "label", "label must be valid UTF-8")
		}
		if len(r.TargetLabel) > config.MaxRuleFieldBytes {
			addErr(rid, "target_label", fmt.Sprintf("target_label exceeds %d bytes", config.MaxRuleFieldBytes))
		} else if r.TargetLabel != "" && !utf8.ValidString(r.TargetLabel) {
			addErr(rid, "target_label", "target_label must be valid UTF-8")
		}
		if r.Kind != KindDropMetricLabel && len(r.Aggregations) > 0 {
			addErr(rid, "aggregations", "aggregations is permitted only on drop_metric_label rules")
		}
		if r.Kind != KindKeepMetrics && len(r.Metrics) > 0 {
			if len(r.Metrics) > config.MaxKeepMetricsEntries {
				addErr(rid, "metrics", fmt.Sprintf("metrics count %d exceeds maximum %d", len(r.Metrics), config.MaxKeepMetricsEntries))
			} else {
				for idx, m := range r.Metrics {
					if len(m) > config.MaxRuleFieldBytes {
						addErr(rid, "metrics", fmt.Sprintf("metrics[%d] exceeds %d bytes", idx, config.MaxRuleFieldBytes))
					} else if !utf8.ValidString(m) {
						addErr(rid, "metrics", fmt.Sprintf("metrics[%d] must be valid UTF-8", idx))
					}
				}
			}
		}
		if r.Kind != KindReplace && !joinedDrop && len(r.SourceLabels) > 0 {
			if len(r.SourceLabels) > config.MaxRuleSourceLabels {
				addErr(rid, "source_labels", fmt.Sprintf("source_labels count %d exceeds maximum %d", len(r.SourceLabels), config.MaxRuleSourceLabels))
			} else {
				for idx, sl := range r.SourceLabels {
					if len(sl) > config.MaxRuleFieldBytes {
						addErr(rid, "source_labels", fmt.Sprintf("source_labels[%d] exceeds %d bytes", idx, config.MaxRuleFieldBytes))
					} else if !utf8.ValidString(sl) {
						addErr(rid, "source_labels", fmt.Sprintf("source_labels[%d] must be valid UTF-8", idx))
					}
				}
			}
		}
		if r.Kind != KindDropLabel && r.Kind != KindKeepLabels && r.Kind != KindDropSeries && r.Kind != KindKeepSeries && r.Kind != KindReplace && r.Regex != "" {
			if len(r.Regex) > config.MaxRegexLength {
				addErr(rid, "regex", fmt.Sprintf("regex length %d exceeds maximum %d bytes", len(r.Regex), config.MaxRegexLength))
			} else if !utf8.ValidString(r.Regex) {
				addErr(rid, "regex", "regex must be valid UTF-8")
			}
		}

		// Per-kind field validation.
		switch r.Kind {
		case KindDropMetric:
			validateDropMetric(r, rid, addErr)

		case KindKeepMetrics:
			if r.Enabled {
				enabledKeepMetrics++
				if enabledKeepMetrics > 1 {
					addErr(rid, "kind", "only one enabled keep_metrics rule is allowed per rule set")
				}
			}
			validateKeepMetrics(r, rid, addErr)

		case KindDropMetricLabel:
			validateDropMetricLabel(r, rid, enabledDMLAggs, addErr)

		case KindDropLabel:
			re := validateUserRegex(r.Regex, rid, "regex", addErr)
			if re != nil && re.MatchString(MetricNameLabel) {
				addErr(rid, "regex", "drop_label regex must not match __name__")
			}

		case KindKeepLabels:
			re := validateUserRegex(r.Regex, rid, "regex", addErr)
			if re != nil && !re.MatchString(MetricNameLabel) {
				addErr(rid, "regex", "keep_labels regex must match __name__")
			}

		case KindDropSeries, KindKeepSeries:
			if joinedDrop && len(r.SourceLabels) > 0 {
				validateSourceLabels(r, rid, addErr)
			} else {
				validateRequiredLabel(r.Label, rid, "label", addErr)
			}
			validateUserRegex(r.Regex, rid, "regex", addErr)

		case KindReplace:
			validateReplace(r, rid, addErr)

		default:
			addErr(rid, "kind", "unsupported rule kind")
		}
	}

	return errs
}

func validateDropMetric(r *Rule, rid string, addErr func(ruleID, field, msg string)) {
	switch r.MatchType {
	case MatchExact, MatchPrefix, MatchSuffix:
		validateRequiredLabel(r.Metric, rid, "metric", addErr)
	case MatchRegex:
		validateUserRegex(r.Metric, rid, "metric", addErr)
	default:
		addErr(rid, "match_type", "drop_metric match_type must be one of exact, prefix, suffix, or regex")
	}
}

func validateKeepMetrics(r *Rule, rid string, addErr func(ruleID, field, msg string)) {
	if len(r.Metrics) == 0 {
		addErr(rid, "metrics", "keep_metrics requires at least one metric name")
		return
	}
	if len(r.Metrics) > config.MaxKeepMetricsEntries {
		addErr(rid, "metrics", fmt.Sprintf("keep_metrics count %d exceeds maximum %d", len(r.Metrics), config.MaxKeepMetricsEntries))
		return
	}
	for idx, m := range r.Metrics {
		if len(m) > config.MaxRuleFieldBytes {
			addErr(rid, "metrics", fmt.Sprintf("metrics[%d] exceeds %d bytes", idx, config.MaxRuleFieldBytes))
			continue
		}
		if !IsValidLabelName(m) {
			addErr(rid, "metrics", fmt.Sprintf("metrics[%d] must be a non-empty valid UTF-8 metric name with no ASCII control characters", idx))
		}
	}
}

func validateDropMetricLabel(r *Rule, rid string, enabledAggs map[dmlKey]string, addErr func(ruleID, field, msg string)) {
	validateRequiredLabel(r.Metric, rid, "metric", addErr)
	switch r.MatchType {
	case MatchExact, MatchPrefix, MatchSuffix:
	default:
		addErr(rid, "match_type", "drop_metric_label match_type must be one of exact, prefix, or suffix")
	}
	validateRequiredLabel(r.Label, rid, "label", addErr)
	if r.Label == MetricNameLabel {
		addErr(rid, "label", "drop_metric_label cannot target __name__")
	}

	if len(r.Aggregations) > 0 {
		validAggs := true
		for _, agg := range r.Aggregations {
			if !IsValidAggregation(agg) {
				addErr(rid, "aggregations", "unsupported aggregation; must be one of sum:counter, sum, min, max, count")
				validAggs = false
			}
		}
		if validAggs && r.Enabled && r.Metric != "" && (r.MatchType == MatchExact || r.MatchType == MatchPrefix || r.MatchType == MatchSuffix) {
			canon := canonicalAggregationsKey(r.Aggregations)
			key := dmlKey{metric: r.Metric, matchType: r.MatchType}
			if prev, exists := enabledAggs[key]; exists && prev != canon {
				addErr(rid, "aggregations", "conflicting non-empty aggregations on enabled drop_metric_label rules sharing the same metric and match_type")
			} else {
				enabledAggs[key] = canon
			}
		}
	}
}

func validateSourceLabels(r *Rule, rid string, addErr func(ruleID, field, msg string)) {
	if len(r.SourceLabels) > config.MaxRuleSourceLabels {
		addErr(rid, "source_labels", fmt.Sprintf("source_labels count %d exceeds maximum %d", len(r.SourceLabels), config.MaxRuleSourceLabels))
	} else {
		for idx, sl := range r.SourceLabels {
			if len(sl) > config.MaxRuleFieldBytes {
				addErr(rid, "source_labels", fmt.Sprintf("source_labels[%d] exceeds %d bytes", idx, config.MaxRuleFieldBytes))
				continue
			}
			if !IsValidLabelName(sl) {
				addErr(rid, "source_labels", fmt.Sprintf("source_labels[%d] must be a valid UTF-8 label name with no ASCII control characters", idx))
			}
		}
	}
}

func validateReplace(r *Rule, rid string, addErr func(ruleID, field, msg string)) {
	if len(r.SourceLabels) == 0 {
		addErr(rid, "source_labels", "replace requires at least one source label")
	} else {
		validateSourceLabels(r, rid, addErr)
	}
	validateUserRegex(r.Regex, rid, "regex", addErr)
	validateRequiredLabel(r.TargetLabel, rid, "target_label", addErr)

	if r.TargetLabel == MetricNameLabel && r.Replacement != nil && *r.Replacement == "" {
		addErr(rid, "replacement", "replace cannot clear __name__ with an empty replacement")
	}
}

func validateRequiredLabel(val, ruleID, field string, addErr func(ruleID, field, msg string)) {
	if val == "" {
		addErr(ruleID, field, fmt.Sprintf("%s is required", field))
		return
	}
	if len(val) > config.MaxRuleFieldBytes {
		// Already reported by universal cap check; avoid duplicating.
		return
	}
	if !IsValidLabelName(val) {
		addErr(ruleID, field, fmt.Sprintf("%s must be valid UTF-8 with no ASCII control characters", field))
	}
}

func validateUserRegex(expr, ruleID, field string, addErr func(ruleID, field, msg string)) *regexp.Regexp {
	if expr == "" {
		addErr(ruleID, field, fmt.Sprintf("%s is required", field))
		return nil
	}
	if len(expr) > config.MaxRegexLength {
		addErr(ruleID, field, fmt.Sprintf("%s length %d exceeds maximum %d bytes", field, len(expr), config.MaxRegexLength))
		return nil
	}
	if !utf8.ValidString(expr) {
		addErr(ruleID, field, fmt.Sprintf("%s must be valid UTF-8", field))
		return nil
	}
	re, err := CompileRelabelRegexp(expr)
	if err != nil {
		var synErr *syntax.Error
		if errors.As(err, &synErr) {
			addErr(ruleID, field, "invalid regular expression: "+synErr.Code.String())
		} else {
			addErr(ruleID, field, "invalid regular expression")
		}
		return nil
	}
	return re
}

func canonicalAggregationsKey(aggs []string) string {
	cp := make([]string, len(aggs))
	copy(cp, aggs)
	slices.Sort(cp)
	cp = slices.Compact(cp)
	return strings.Join(cp, ",")
}

// Compile validates rs and compiles all enabled rules in order into a pure
// CompiledRuleSet with zero dependency on live catalogue state.
func Compile(rs RuleSet) (*CompiledRuleSet, error) {
	if errs := Validate(rs); len(errs) > 0 {
		return nil, &ValidationError{Errors: errs}
	}

	steps := make([]CompiledStep, 0, len(rs.Rules))
	priorMayMutateName := false

	for i := range rs.Rules {
		r := &rs.Rules[i]
		if !r.Enabled {
			continue
		}

		step, err := compileRule(r)
		if err != nil {
			return nil, err
		}
		step.RuleOrder = i + 1

		if step.Action == ActionReplace {
			if lit, ok := parseStaticTemplate(step.TargetLabel); ok {
				step.staticTarget = true
				step.staticTargetVal = lit
				step.staticTargetValid = len(lit) > 0 && utf8.ValidString(lit)
			} else {
				step.targetBytes = []byte(step.TargetLabel)
			}
			if lit, ok := parseStaticTemplate(step.Replacement); ok {
				step.staticReplacement = true
				step.staticReplacementVal = lit
			} else {
				step.replacementBytes = []byte(step.Replacement)
			}
		}

		// A __name__-only drop/keep step, or a __name__-only replace step with
		// constant target and replacement templates (such as drop_metric_label),
		// before any __name__-mutating step can safely memoise RE2 outcomes
		// per (stepIdx, metricID).
		if len(step.SourceLabels) == 1 && step.SourceLabels[0] == MetricNameLabel && !priorMayMutateName {
			switch step.Action {
			case ActionDrop, ActionKeep:
				step.canMemoByMetric = true
			case ActionReplace:
				if step.staticTarget && step.staticReplacement {
					step.canMemoByMetric = true
				}
			}
		}

		if stepMayMutateName(&step) {
			priorMayMutateName = true
		}

		steps = append(steps, step)
	}

	return &CompiledRuleSet{steps: steps}, nil
}

// parseStaticTemplate reports whether tmpl contains no regexp capture
// references (only literal bytes and $$ escapes) and returns its expanded
// literal string. Any $ not followed by $ returns ("", false) so regexp.Expand
// handles capture and malformed-$ semantics verbatim.
func parseStaticTemplate(tmpl string) (string, bool) {
	if !strings.Contains(tmpl, "$") {
		return tmpl, true
	}
	var b strings.Builder
	b.Grow(len(tmpl))
	for i := 0; i < len(tmpl); i++ {
		if tmpl[i] != '$' {
			b.WriteByte(tmpl[i])
			continue
		}
		if i+1 >= len(tmpl) || tmpl[i+1] != '$' {
			return "", false
		}
		b.WriteByte('$')
		i++
	}
	return b.String(), true
}

func compileRule(r *Rule) (CompiledStep, error) {
	base := CompiledStep{
		RuleID:    r.ID,
		RuleKind:  r.Kind,
		Comment:   r.Comment,
		Separator: DefaultSeparator,
	}

	switch r.Kind {
	case KindDropMetric:
		raw := metricMatchRegex(r.Metric, r.MatchType)
		re, err := CompileRelabelRegexp(raw)
		if err != nil {
			return CompiledStep{}, err
		}
		base.Action = ActionDrop
		base.SourceLabels = []string{MetricNameLabel}
		base.RawRegex = raw
		base.Regex = re
		return base, nil

	case KindKeepMetrics:
		sorted := make([]string, len(r.Metrics))
		copy(sorted, r.Metrics)
		slices.Sort(sorted)
		sorted = slices.Compact(sorted)

		escaped := make([]string, len(sorted))
		for i, m := range sorted {
			escaped[i] = regexp.QuoteMeta(m)
		}
		raw := strings.Join(escaped, "|")
		re, err := CompileRelabelRegexp(raw)
		if err != nil {
			return CompiledStep{}, err
		}
		base.Action = ActionKeep
		base.SourceLabels = []string{MetricNameLabel}
		base.RawRegex = raw
		base.Regex = re
		return base, nil

	case KindDropMetricLabel:
		raw := metricMatchRegex(r.Metric, r.MatchType)
		re, err := CompileRelabelRegexp(raw)
		if err != nil {
			return CompiledStep{}, err
		}
		base.Action = ActionReplace
		base.SourceLabels = []string{MetricNameLabel}
		base.RawRegex = raw
		base.Regex = re
		// Escape $ -> $$ strictly on drop_metric_label.label so UTF-8 label
		// names containing $ do not trigger regex capture expansion.
		base.TargetLabel = strings.ReplaceAll(r.Label, "$", "$$")
		base.Replacement = ""
		base.ReplacementSet = true
		return base, nil

	case KindDropLabel:
		re, err := CompileRelabelRegexp(r.Regex)
		if err != nil {
			return CompiledStep{}, err
		}
		base.Action = ActionLabelDrop
		base.RawRegex = r.Regex
		base.Regex = re
		return base, nil

	case KindKeepLabels:
		re, err := CompileRelabelRegexp(r.Regex)
		if err != nil {
			return CompiledStep{}, err
		}
		base.Action = ActionLabelKeep
		base.RawRegex = r.Regex
		base.Regex = re
		return base, nil

	case KindDropSeries:
		re, err := CompileRelabelRegexp(r.Regex)
		if err != nil {
			return CompiledStep{}, err
		}
		base.Action = ActionDrop
		if r.Label != "" {
			base.SourceLabels = []string{r.Label}
		} else {
			base.SourceLabels = slices.Clone(r.SourceLabels)
			if r.Separator != nil {
				base.Separator = *r.Separator
				base.SeparatorSet = true
			}
		}
		base.RawRegex = r.Regex
		base.Regex = re
		return base, nil

	case KindKeepSeries:
		re, err := CompileRelabelRegexp(r.Regex)
		if err != nil {
			return CompiledStep{}, err
		}
		base.Action = ActionKeep
		base.SourceLabels = []string{r.Label}
		base.RawRegex = r.Regex
		base.Regex = re
		return base, nil

	case KindReplace:
		re, err := CompileRelabelRegexp(r.Regex)
		if err != nil {
			return CompiledStep{}, err
		}
		sl := make([]string, len(r.SourceLabels))
		copy(sl, r.SourceLabels)
		base.Action = ActionReplace
		base.SourceLabels = sl
		if r.Separator != nil {
			base.Separator = *r.Separator
			base.SeparatorSet = true
		}
		base.RawRegex = r.Regex
		base.Regex = re
		// User-authored replace TargetLabel and Replacement are NOT escaped so
		// capture references ($1, ${1}) work per Prometheus semantics.
		base.TargetLabel = r.TargetLabel
		if r.Replacement != nil {
			base.Replacement = *r.Replacement
			base.ReplacementSet = true
		} else {
			base.Replacement = DefaultReplacement
		}
		return base, nil

	default:
		return CompiledStep{}, errors.New("unsupported rule kind")
	}
}

func metricMatchRegex(metric, matchType string) string {
	switch matchType {
	case MatchExact:
		return regexp.QuoteMeta(metric)
	case MatchPrefix:
		return regexp.QuoteMeta(metric) + ".*"
	case MatchSuffix:
		return ".*" + regexp.QuoteMeta(metric)
	case MatchRegex:
		return metric
	default:
		return regexp.QuoteMeta(metric)
	}
}

func stepMutatesLabel(step *CompiledStep, name string) bool {
	switch step.Action {
	case ActionReplace:
		return !step.staticTarget || step.staticTargetVal == name
	case ActionLabelDrop:
		return step.Regex != nil && step.Regex.MatchString(name)
	case ActionLabelKeep:
		return step.Regex != nil && !step.Regex.MatchString(name)
	default:
		return false
	}
}

func stepMayMutateName(step *CompiledStep) bool {
	return stepMutatesLabel(step, MetricNameLabel)
}
