// SPDX-License-Identifier: Apache-2.0

package emit

import (
	"fmt"
	"strings"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/relabel"

	"github.com/rknightion/cardiscope/internal/rules"
)

// EmitRelabelYAML renders the enabled rules as a Prometheus relabel config list.
// Rules that Prometheus rejects are omitted with a warning in the YAML.
func EmitRelabelYAML(rs rules.RuleSet) (string, error) {
	compiled, err := rules.Compile(rs)
	if err != nil {
		return "", err
	}

	var b strings.Builder
	wroteStep := false
	for _, step := range compiled.Steps() {
		switch step.Action {
		case rules.ActionDrop, rules.ActionKeep, rules.ActionLabelDrop, rules.ActionLabelKeep:
		case rules.ActionReplace:
			// The shared compiler checks the regex. Prometheus additionally
			// validates the replacement fields (for example, for __type__).
			cfg := relabel.Config{Action: relabel.Replace, TargetLabel: step.TargetLabel, Replacement: step.Replacement}
			if err := cfg.Validate(model.UTF8Validation); err != nil {
				fmt.Fprintf(&b, "# WARNING: Rule %d omitted: %s\n", step.RuleOrder, sanitiseComment(err.Error()))
				continue
			}
		default:
			fmt.Fprintf(&b, "# WARNING: Rule %d omitted: unsupported action %q\n", step.RuleOrder, step.Action)
			continue
		}
		if comment := sanitiseComment(step.Comment); comment != "" {
			fmt.Fprintf(&b, "# %s\n", comment)
		}
		writeRelabelYAMLStep(&b, step)
		wroteStep = true
	}
	if !wroteStep {
		b.WriteString("[]\n")
	}
	return b.String(), nil
}

func writeRelabelYAMLStep(b *strings.Builder, step rules.CompiledStep) {
	// Go's double-quoted string escapes are also valid in YAML.
	fmt.Fprintf(b, "- action: %q\n", step.Action)
	if len(step.SourceLabels) > 0 {
		fmt.Fprintf(b, "  source_labels: %s\n", formatStringArray(step.SourceLabels))
	}
	if step.SeparatorSet && step.Separator != rules.DefaultSeparator {
		fmt.Fprintf(b, "  separator: %q\n", step.Separator)
	}
	fmt.Fprintf(b, "  regex: %q\n", step.RawRegex)
	if step.Action == rules.ActionReplace {
		fmt.Fprintf(b, "  target_label: %q\n", step.TargetLabel)
		if step.Replacement != rules.DefaultReplacement {
			fmt.Fprintf(b, "  replacement: %q\n", step.Replacement)
		}
	}
}
