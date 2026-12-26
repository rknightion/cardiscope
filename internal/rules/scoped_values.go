// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/config"
)

// ValidateValueScope checks the exact metric names and the label that a value
// selection can read. Metric names may not contain the filter's separator.
func ValidateValueScope(metrics []string, label string) []FieldError {
	if len(metrics) == 0 || len(metrics) > config.MaxKeepMetricsEntries {
		return []FieldError{{Field: "metrics", Message: "select between 1 and 500 metric names"}}
	}
	for _, metric := range metrics {
		if !IsValidLabelName(metric) || len(metric) > config.MaxRuleFieldBytes {
			return []FieldError{{Field: "metrics", Message: "invalid metric name"}}
		}
	}
	if label == MetricNameLabel || !IsValidLabelName(label) || len(label) > config.MaxRuleFieldBytes {
		return []FieldError{{Field: "label", Message: "select a valid label other than __name__"}}
	}
	return nil
}

// ScopedValueRules makes a contiguous relabel block that only drops series of
// the selected metrics. Missing labels match the same literal as empty ones.
func ScopedValueRules(metrics []string, label, mode string, values []string) (RuleSet, []FieldError) {
	if errs := ValidateValueScope(metrics, label); len(errs) != 0 {
		return RuleSet{}, errs
	}
	if mode != "include" && mode != "exclude" {
		return RuleSet{}, []FieldError{{Field: "mode", Message: "mode must be include or exclude"}}
	}
	tooLarge := []FieldError{{Field: "values", Message: "selection is too large for one relabel expression"}}
	if len(values) > config.MaxKeepMetricsEntries {
		return RuleSet{}, tooLarge
	}
	rs := RuleSet{SchemaVersion: SchemaVersion, Rules: []Rule{}}
	if mode == "exclude" && len(values) == 0 {
		return rs, nil
	}

	names := sortedUnique(metrics)
	values = sortedUnique(values)
	// Bound the work of building the literal trie and checking the resulting
	// expression, before expanding any names or values into regex syntax.
	total := 0
	for _, group := range [][]string{names, values} {
		for _, s := range group {
			if !utf8.ValidString(s) {
				return RuleSet{}, []FieldError{{Field: "values", Message: "values must be valid UTF-8"}}
			}
			total += len(s) + 1
		}
	}
	if total > config.MaxRegexLength {
		return RuleSet{}, tooLarge
	}
	var expr string
	if mode == "include" {
		var root literalNode
		for _, value := range values {
			root.add(value)
		}
		expr = root.otherValues()
	} else {
		expr = literalAlternation(values)
	}

	// The separator can occur in a raw metric name outside this scope. Hide
	// those names by starting them with the separator, which no scoped name
	// starts with. Restore them after the drop. No scratch label is required.
	separator := "\n"
	protect, restore := "\n$1", "$1"
	rs.Rules = append(rs.Rules,
		Rule{Kind: KindReplace, Enabled: true, SourceLabels: []string{MetricNameLabel}, TargetLabel: MetricNameLabel, Regex: `(.*\n.*)`, Replacement: &protect},
		Rule{Kind: KindDropSeries, Enabled: true, SourceLabels: []string{MetricNameLabel, label}, Separator: &separator, Regex: literalAlternation(names) + `\n` + expr},
		Rule{Kind: KindReplace, Enabled: true, SourceLabels: []string{MetricNameLabel}, TargetLabel: MetricNameLabel, Regex: `\n(.*)`, Replacement: &restore},
	)
	if len(rs.Rules[1].Regex) > config.MaxRegexLength {
		return RuleSet{}, tooLarge
	}
	return rs, Validate(rs)
}

func sortedUnique(in []string) []string {
	out := slices.Clone(in)
	slices.Sort(out)
	return slices.Compact(out)
}

func literalAlternation(in []string) string {
	quoted := make([]string, len(in))
	for i, s := range in {
		quoted[i] = regexp.QuoteMeta(s)
	}
	return "(?:" + strings.Join(quoted, "|") + ")"
}

type literalNode struct {
	end      bool
	children map[rune]*literalNode
}

func (n *literalNode) add(s string) {
	for _, r := range s {
		if n.children == nil {
			n.children = make(map[rune]*literalNode)
		}
		if n.children[r] == nil {
			n.children[r] = &literalNode{}
		}
		n = n.children[r]
	}
	n.end = true
}

// otherValues matches any string except the terminal words in this trie.
// RE2 has no lookaround; take a missing edge, stop at a non-terminal prefix,
// or extend a terminal leaf instead.
func (n *literalNode) otherValues() string {
	if len(n.children) == 0 {
		if n.end {
			return ".+"
		}
		return ".*"
	}
	chars := make([]rune, 0, len(n.children))
	for r := range n.children {
		chars = append(chars, r)
	}
	slices.Sort(chars)
	var b strings.Builder
	b.WriteString("(?:")
	if !n.end {
		b.WriteByte('|')
	}
	b.WriteString("[^")
	for _, r := range chars {
		fmt.Fprintf(&b, `\x{%x}`, r)
	}
	b.WriteString("].*")
	for _, r := range chars {
		b.WriteByte('|')
		b.WriteString(regexp.QuoteMeta(string(r)))
		b.WriteString(n.children[r].otherValues())
	}
	b.WriteByte(')')
	return b.String()
}
