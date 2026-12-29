// SPDX-License-Identifier: Apache-2.0

// Package emit renders validated RuleSets into copy-ready Grafana Alloy
// prometheus.relabel blocks, Prometheus relabel config YAML, OpenTelemetry
// Collector filter/transform processor YAML, Grafana Cloud Adaptive Metrics
// JSON and Terraform HCL, and Markdown change summaries.
package emit

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/rules"
)

const (
	// DefaultComponentLabel is the default prometheus.relabel component label.
	DefaultComponentLabel = "cardiscope_drop"

	// DefaultForwardTo is the default receiver reference for emitted blocks.
	DefaultForwardTo = "prometheus.remote_write.default.receiver"

	// DefaultPipelineName is the default Fleet Management pipeline name.
	DefaultPipelineName = "cardiscope-onboarding"

	// DefaultMatcher is the default Fleet Management collector selector.
	DefaultMatcher = `collector.os="linux"`
)

// ErrInvalidOptions indicates an invalid emitter options parameter (HTTP 400).
var ErrInvalidOptions = errors.New("invalid emit options")

var (
	componentLabelRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
	forwardToRe      = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*\.[a-zA-Z_][a-zA-Z0-9_]*\.receiver$`)
)

// AlloyOptions configures Grafana Alloy prometheus.relabel code emission.
type AlloyOptions struct {
	ComponentLabel string
	ForwardTo      string
	FleetPipeline  bool
	PipelineName   string
	Matchers       []string
}

// ValidateAlloyOptions fills default option values and validates every field
// against strict Alloy syntax and injection guards.
func ValidateAlloyOptions(opts AlloyOptions) (AlloyOptions, error) {
	resolved := opts
	if resolved.ComponentLabel == "" {
		resolved.ComponentLabel = DefaultComponentLabel
	}
	if resolved.ForwardTo == "" {
		resolved.ForwardTo = DefaultForwardTo
	}
	if len(resolved.ComponentLabel) > config.MaxRuleFieldBytes || !componentLabelRe.MatchString(resolved.ComponentLabel) {
		return AlloyOptions{}, fmt.Errorf("%w: invalid component_label %q", ErrInvalidOptions, resolved.ComponentLabel)
	}
	if len(resolved.ForwardTo) > config.MaxRuleFieldBytes || !forwardToRe.MatchString(resolved.ForwardTo) {
		return AlloyOptions{}, fmt.Errorf("%w: invalid forward_to %q", ErrInvalidOptions, resolved.ForwardTo)
	}

	if resolved.FleetPipeline {
		if resolved.PipelineName == "" {
			resolved.PipelineName = DefaultPipelineName
		}
		if len(resolved.Matchers) == 0 {
			resolved.Matchers = []string{DefaultMatcher}
		}
	}

	if resolved.PipelineName != "" {
		if len(resolved.PipelineName) > config.MaxRuleFieldBytes || !isSafeHeaderText(resolved.PipelineName) || strings.TrimSpace(resolved.PipelineName) == "" {
			return AlloyOptions{}, fmt.Errorf("%w: pipeline_name must be valid UTF-8 with no control characters", ErrInvalidOptions)
		}
	}

	if len(resolved.Matchers) > 0 {
		matchers := make([]string, len(resolved.Matchers))
		for i, m := range resolved.Matchers {
			if len(m) > config.MaxRuleFieldBytes || strings.TrimSpace(m) == "" || !isSafeHeaderText(m) {
				return AlloyOptions{}, fmt.Errorf("%w: matchers[%d] must be non-empty valid UTF-8 with no control characters", ErrInvalidOptions, i)
			}
			if !hasBalancedQuotes(m) {
				return AlloyOptions{}, fmt.Errorf("%w: matchers[%d] contains unclosed quotes", ErrInvalidOptions, i)
			}
			matchers[i] = m
		}
		resolved.Matchers = matchers
	}

	return resolved, nil
}

// EmitAlloy validates opts and rs, then renders enabled rules in order as
// tab-formatted Grafana Alloy River syntax matching `alloy fmt` byte-for-byte.
func EmitAlloy(rs rules.RuleSet, opts AlloyOptions) (string, error) {
	resolved, err := ValidateAlloyOptions(opts)
	if err != nil {
		return "", err
	}

	compiled, err := rules.Compile(rs)
	if err != nil {
		return "", err
	}

	var b strings.Builder
	if resolved.FleetPipeline {
		b.WriteString("// Fleet Management pipeline: ")
		b.WriteString(resolved.PipelineName)
		b.WriteByte('\n')
		b.WriteString("// Matchers: ")
		b.WriteString(strings.Join(resolved.Matchers, ", "))
		b.WriteString("\n\n")
	}

	b.WriteString("prometheus.relabel ")
	b.WriteString(strconv.Quote(resolved.ComponentLabel))
	b.WriteString(" {\n")
	b.WriteString("\tforward_to = [")
	b.WriteString(resolved.ForwardTo)
	b.WriteString("]\n")

	for _, step := range compiled.Steps() {
		b.WriteByte('\n')
		if comment := sanitiseComment(step.Comment); comment != "" {
			b.WriteString("\t// ")
			b.WriteString(comment)
			b.WriteByte('\n')
		}
		writeRuleBlock(&b, step)
	}

	b.WriteString("}\n")
	return b.String(), nil
}

type alloyAttr struct {
	key string
	val string
}

func writeRuleBlock(b *strings.Builder, step rules.CompiledStep) {
	attrs := make([]alloyAttr, 0, 6)

	switch step.Action {
	case rules.ActionDrop, rules.ActionKeep:
		attrs = append(attrs, alloyAttr{key: "source_labels", val: formatStringArray(step.SourceLabels)})
		if step.SeparatorSet && step.Separator != rules.DefaultSeparator {
			attrs = append(attrs, alloyAttr{key: "separator", val: strconv.Quote(step.Separator)})
		}
		attrs = append(attrs,
			alloyAttr{key: "regex", val: strconv.Quote(step.RawRegex)},
			alloyAttr{key: "action", val: strconv.Quote(string(step.Action))},
		)
	case rules.ActionLabelDrop, rules.ActionLabelKeep:
		attrs = append(attrs,
			alloyAttr{key: "regex", val: strconv.Quote(step.RawRegex)},
			alloyAttr{key: "action", val: strconv.Quote(string(step.Action))},
		)
	case rules.ActionReplace:
		attrs = append(attrs, alloyAttr{key: "source_labels", val: formatStringArray(step.SourceLabels)})
		if step.SeparatorSet && step.Separator != rules.DefaultSeparator {
			attrs = append(attrs, alloyAttr{key: "separator", val: strconv.Quote(step.Separator)})
		}
		attrs = append(attrs,
			alloyAttr{key: "regex", val: strconv.Quote(step.RawRegex)},
			alloyAttr{key: "target_label", val: strconv.Quote(step.TargetLabel)},
		)
		if step.Replacement != rules.DefaultReplacement {
			attrs = append(attrs, alloyAttr{key: "replacement", val: strconv.Quote(step.Replacement)})
		}
		attrs = append(attrs, alloyAttr{key: "action", val: strconv.Quote(string(step.Action))})
	}

	maxKeyLen := 0
	for _, a := range attrs {
		if len(a.key) > maxKeyLen {
			maxKeyLen = len(a.key)
		}
	}

	b.WriteString("\trule {\n")
	for _, a := range attrs {
		b.WriteString("\t\t")
		b.WriteString(a.key)
		for pad := maxKeyLen - len(a.key); pad > 0; pad-- {
			b.WriteByte(' ')
		}
		b.WriteString(" = ")
		b.WriteString(a.val)
		b.WriteByte('\n')
	}
	b.WriteString("\t}\n")
}

func formatStringArray(items []string) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, s := range items {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Quote(s))
	}
	b.WriteByte(']')
	return b.String()
}

func isForbiddenLineOrControlRune(r rune) bool {
	return unicode.IsControl(r) || r == '\u0085' || r == '\u2028' || r == '\u2029'
}

func isSafeHeaderText(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if isForbiddenLineOrControlRune(r) {
			return false
		}
	}
	return true
}

func hasBalancedQuotes(s string) bool {
	var quote byte
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote == 0 {
			if c == '"' || c == '\'' || c == '`' {
				quote = c
			}
			continue
		}
		if quote == '`' {
			if c == '`' {
				quote = 0
			}
			continue
		}
		if escaped {
			escaped = false
			continue
		}
		if c == '\\' {
			escaped = true
			continue
		}
		if c == quote {
			quote = 0
		}
	}
	return quote == 0 && !escaped
}

// sanitiseComment strips all Unicode control characters (including CR, LF,
// NUL, DEL, and U+0085 NEL) as well as Unicode line/paragraph separators
// (U+2028, U+2029) and trims surrounding whitespace so a comment always
// renders on one line across River, YAML, and HCL.
func sanitiseComment(s string) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if isForbiddenLineOrControlRune(r) {
			continue
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}
