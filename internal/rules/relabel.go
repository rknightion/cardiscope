// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"cmp"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/pipeline"
)

// EvalResult reports the outcome of evaluating a relabel step chain on a single
// series.
type EvalResult struct {
	Keep               bool
	Labels             []pipeline.LabelPair
	Mutated            bool
	DroppedByRuleID    string
	LastMutatingRuleID string
	ClearedMetricName  bool
}

// CompileRelabelRegexp compiles expr using Prometheus's anchored dot-all
// semantics: ^(?s:<expr>)$.
func CompileRelabelRegexp(expr string) (*regexp.Regexp, error) {
	return regexp.Compile("^(?s:" + expr + ")$")
}

// Eval evaluates the compiled rule chain against in without mutating in.
func (c *CompiledRuleSet) Eval(in []pipeline.LabelPair) EvalResult {
	if c == nil {
		return EvalSteps(in, nil)
	}
	return EvalSteps(in, c.steps)
}

// EvalSteps evaluates an arbitrary slice of CompiledSteps against in using the
// five Prometheus relabel actions (drop, keep, replace, labeldrop, labelkeep).
// The input slice in is never modified.
func EvalSteps(in []pipeline.LabelPair, steps []CompiledStep) EvalResult {
	var ws evalWorkspace
	outcome := ws.eval(in, nil, 0, "", false, steps, nil)
	res := EvalResult{
		Keep:               outcome.keep,
		Mutated:            outcome.mutated,
		DroppedByRuleID:    outcome.droppedByRuleID,
		LastMutatingRuleID: outcome.lastMutatingRuleID,
		ClearedMetricName:  outcome.clearedMetricName,
	}
	if outcome.keep {
		out := make([]pipeline.LabelPair, len(ws.work))
		for i, wl := range ws.work {
			out[i] = pipeline.LabelPair{Name: wl.name, Value: wl.value}
		}
		res.Labels = out
	}
	return res
}

type workLabel struct {
	name  string
	value string
	id    uint32
	hasID bool
}

type evalOutcome struct {
	keep               bool
	mutated            bool
	droppedByRuleID    string
	lastMutatingRuleID string
	clearedMetricName  bool
}

type passMemo struct {
	metricMatches []map[uint32]bool
	labelMatches  []map[uint32]bool
}

func newPassMemo(steps []CompiledStep) *passMemo {
	pm := &passMemo{
		metricMatches: make([]map[uint32]bool, len(steps)),
		labelMatches:  make([]map[uint32]bool, len(steps)),
	}
	for i := range steps {
		if steps[i].canMemoByMetric {
			pm.metricMatches[i] = make(map[uint32]bool)
		}
		if steps[i].Action == ActionLabelDrop || steps[i].Action == ActionLabelKeep {
			pm.labelMatches[i] = make(map[uint32]bool)
		}
	}
	return pm
}

type evalWorkspace struct {
	work      []workLabel
	joinBuf   strings.Builder
	expandBuf []byte
}

func (ws *evalWorkspace) load(in []pipeline.LabelPair, labelIDs []uint32) {
	ws.work = ws.work[:0]
	useIDs := len(labelIDs) == len(in)
	sorted := true
	prevName := ""
	hasPrev := false

	for i, lp := range in {
		if lp.Value == "" {
			continue
		}
		if hasPrev && lp.Name <= prevName {
			sorted = false
		}
		prevName = lp.Name
		hasPrev = true

		wl := workLabel{name: lp.Name, value: lp.Value}
		if useIDs {
			wl.id = labelIDs[i]
			wl.hasID = true
		}
		ws.work = append(ws.work, wl)
	}

	if !sorted {
		slices.SortStableFunc(ws.work, func(a, b workLabel) int {
			return cmp.Compare(a.name, b.name)
		})
		// Deduplicate keeping the last value for any duplicate label name,
		// matching Prometheus labels.Builder.Set overwrite order.
		n := 0
		for i := 0; i < len(ws.work); i++ {
			if i+1 < len(ws.work) && ws.work[i].name == ws.work[i+1].name {
				continue
			}
			ws.work[n] = ws.work[i]
			n++
		}
		ws.work = ws.work[:n]
	}
}

func (ws *evalWorkspace) eval(
	in []pipeline.LabelPair,
	labelIDs []uint32,
	metricID uint32,
	metricName string,
	hasMetricID bool,
	steps []CompiledStep,
	memo *passMemo,
) evalOutcome {
	ws.load(in, labelIDs)

	var (
		mutated               bool
		lastMutatingRuleID    string
		lastClearedNameRuleID string
	)

	for stepIdx := range steps {
		step := &steps[stepIdx]

		switch step.Action {
		case ActionDrop, ActionKeep:
			var matched bool
			if memo != nil && step.canMemoByMetric && hasMetricID {
				mm := memo.metricMatches[stepIdx]
				var ok bool
				matched, ok = mm[metricID]
				if !ok {
					matched = step.Regex.MatchString(metricName)
					mm[metricID] = matched
				}
			} else {
				val := ws.concatSourceLabels(step.SourceLabels, step.Separator)
				matched = step.Regex.MatchString(val)
			}

			if (step.Action == ActionDrop && matched) || (step.Action == ActionKeep && !matched) {
				return evalOutcome{
					keep:               false,
					mutated:            mutated,
					droppedByRuleID:    step.RuleID,
					lastMutatingRuleID: lastMutatingRuleID,
				}
			}

		case ActionLabelDrop, ActionLabelKeep:
			isDrop := step.Action == ActionLabelDrop
			var lm map[uint32]bool
			if memo != nil {
				lm = memo.labelMatches[stepIdx]
			}
			n := 0
			removed := false
			for _, wl := range ws.work {
				var matched bool
				if lm != nil && wl.hasID {
					var ok bool
					matched, ok = lm[wl.id]
					if !ok {
						matched = step.Regex.MatchString(wl.name)
						lm[wl.id] = matched
					}
				} else {
					matched = step.Regex.MatchString(wl.name)
				}
				if (isDrop && matched) || (!isDrop && !matched) {
					removed = true
					if wl.name == MetricNameLabel {
						lastClearedNameRuleID = step.RuleID
					}
					continue
				}
				ws.work[n] = wl
				n++
			}
			ws.work = ws.work[:n]
			if removed {
				mutated = true
				lastMutatingRuleID = step.RuleID
			}

		case ActionReplace:
			val := ws.concatSourceLabels(step.SourceLabels, step.Separator)
			indexes := step.Regex.FindStringSubmatchIndex(val)
			if indexes == nil {
				continue
			}

			ws.expandBuf = step.Regex.ExpandString(ws.expandBuf[:0], step.TargetLabel, val, indexes)
			target := string(ws.expandBuf)
			// Match upstream model.UTF8Validation.IsValidLabelName(target).
			if len(target) == 0 || !utf8.ValidString(target) {
				continue
			}

			ws.expandBuf = step.Regex.ExpandString(ws.expandBuf[:0], step.Replacement, val, indexes)
			if len(ws.expandBuf) == 0 {
				if ws.delLabel(target) {
					mutated = true
					lastMutatingRuleID = step.RuleID
					if target == MetricNameLabel {
						lastClearedNameRuleID = step.RuleID
					}
				}
				continue
			}

			newVal := string(ws.expandBuf)
			if ws.setLabel(target, newVal) {
				mutated = true
				lastMutatingRuleID = step.RuleID
				if target == MetricNameLabel {
					lastClearedNameRuleID = ""
				}
			}
		}
	}

	// Post-relabel invariant: a series whose __name__ was cleared (or absent) is
	// dropped, matching Prometheus remote-write and Alloy prometheus.relabel.
	if idx := ws.findLabel(MetricNameLabel); idx < 0 {
		dropRuleID := lastClearedNameRuleID
		if dropRuleID == "" {
			dropRuleID = lastMutatingRuleID
		}
		return evalOutcome{
			keep:               false,
			mutated:            mutated,
			droppedByRuleID:    dropRuleID,
			lastMutatingRuleID: lastMutatingRuleID,
			clearedMetricName:  true,
		}
	}

	return evalOutcome{
		keep:               true,
		mutated:            mutated,
		lastMutatingRuleID: lastMutatingRuleID,
	}
}

func (ws *evalWorkspace) concatSourceLabels(sourceLabels []string, separator string) string {
	switch len(sourceLabels) {
	case 0:
		return ""
	case 1:
		return ws.getLabel(sourceLabels[0])
	default:
		ws.joinBuf.Reset()
		for i, name := range sourceLabels {
			if i > 0 {
				ws.joinBuf.WriteString(separator)
			}
			ws.joinBuf.WriteString(ws.getLabel(name))
		}
		return ws.joinBuf.String()
	}
}

func (ws *evalWorkspace) findLabel(name string) int {
	lo, hi := 0, len(ws.work)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if ws.work[mid].name < name {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(ws.work) && ws.work[lo].name == name {
		return lo
	}
	return -1
}

func (ws *evalWorkspace) getLabel(name string) string {
	if idx := ws.findLabel(name); idx >= 0 {
		return ws.work[idx].value
	}
	return ""
}

func (ws *evalWorkspace) delLabel(name string) bool {
	idx := ws.findLabel(name)
	if idx < 0 {
		return false
	}
	copy(ws.work[idx:], ws.work[idx+1:])
	ws.work = ws.work[:len(ws.work)-1]
	return true
}

func (ws *evalWorkspace) setLabel(name, value string) bool {
	lo, hi := 0, len(ws.work)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if ws.work[mid].name < name {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(ws.work) && ws.work[lo].name == name {
		if ws.work[lo].value == value {
			return false
		}
		ws.work[lo].value = value
		return true
	}
	ws.work = append(ws.work, workLabel{})
	copy(ws.work[lo+1:], ws.work[lo:])
	ws.work[lo] = workLabel{name: name, value: value, hasID: false}
	return true
}
