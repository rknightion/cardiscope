// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"cmp"
	"math"
	"math/bits"
	"regexp"
	"slices"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const (
	maxFlatMemoID      = 65536
	maxValMemoEntries  = 4096
	valMemoProbeWindow = 256
	valMemoMinHits     = 16
	stepBitsetWords    = 4
	stepBitsetBits     = stepBitsetWords * 64
	maxTraceLabelBytes = 1 << 20 // cumulative label content, before JSON escaping
)

// Compile-time guarantee that [stepBitsetWords]uint64 covers config.MaxRules.
var _ [stepBitsetBits - config.MaxRules]struct{}

func setStepBit(bs *[stepBitsetWords]uint64, stepIdx int) {
	if stepIdx < 0 || stepIdx >= stepBitsetBits {
		return
	}
	bs[stepIdx/64] |= uint64(1) << (stepIdx % 64)
}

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

// RelabelTrace describes one series before any cross-series collapse.
// A dropped series has no output labels, even if some steps changed its labels.
type RelabelTrace struct {
	Outcome           string             `json:"outcome"`
	Steps             []RelabelTraceStep `json:"steps"`
	Labels            map[string]string  `json:"labels"`
	ClearedMetricName bool               `json:"cleared_metric_name,omitempty"`
}

// RelabelTraceStep shows a matching step or a keep gate that rejected the series.
type RelabelTraceStep struct {
	RuleID  string            `json:"rule_id"`
	Order   int               `json:"order"`
	Kind    string            `json:"kind"`
	Matched bool              `json:"matched"`
	Dropped bool              `json:"dropped"`
	Before  map[string]string `json:"before"`
	After   map[string]string `json:"after"`
}

// Trace evaluates one captured label set and records the steps that apply.
// It returns false instead of a partial trace when the trace exceeds its bounds.
func (c *CompiledRuleSet) Trace(in []pipeline.LabelPair) (RelabelTrace, bool) {
	var steps []CompiledStep
	if c != nil {
		steps = c.steps
	}
	trace := &traceRecorder{steps: []RelabelTraceStep{}}
	ws := evalWorkspace{trace: trace, enforceLimits: true}
	result := ws.eval(in, nil, 0, "", false, steps, nil)
	if result.limitExceeded || trace.exceeded {
		return RelabelTrace{}, false
	}
	out := RelabelTrace{
		Outcome:           RuleOutcomeKept,
		Steps:             trace.steps,
		Labels:            trace.previous,
		ClearedMetricName: result.clearedMetricName,
	}
	switch {
	case !result.keep:
		out.Outcome = RuleOutcomeDropped
		out.Labels = map[string]string{}
	case result.mutated:
		out.Outcome = AffectingActionMutated
	}
	return out, true
}

type traceRecorder struct {
	steps    []RelabelTraceStep
	previous map[string]string
	used     int
	exceeded bool
}

func (t *traceRecorder) snapshot(work []workLabel) map[string]string {
	for _, label := range work {
		// Each snapshot can be returned twice (as After and as the next
		// Before or the final output), so reserve both copies up front.
		t.used += 2 * (len(label.name) + len(label.value) + 8)
	}
	if t.used > maxTraceLabelBytes {
		t.exceeded = true
		return nil
	}
	out := make(map[string]string, len(work))
	for _, label := range work {
		out[label.name] = label.value
	}
	return out
}

func (t *traceRecorder) step(step *CompiledStep, work []workLabel, matched, dropped bool) {
	after := t.snapshot(work)
	if t.exceeded {
		return
	}
	t.steps = append(t.steps, RelabelTraceStep{
		RuleID: step.RuleID, Order: step.RuleOrder, Kind: step.RuleKind,
		Matched: matched, Dropped: dropped, Before: t.previous, After: after,
	})
	t.previous = after
}

// EvalWorkspace is a per-query reusable scratch workspace for evaluating a
// CompiledRuleSet over many series without allocating per-series label slices.
// An EvalWorkspace is not safe for concurrent use by multiple goroutines.
type EvalWorkspace struct {
	steps []CompiledStep
	ws    evalWorkspace
	out   []pipeline.LabelPair
	memo  *passMemo
}

// NewEvalWorkspace constructs a reusable scratch workspace bound to c for
// evaluating many series without allocating per-series label slices. A nil c
// produces a workspace with no rules, matching (*CompiledRuleSet)(nil).Eval.
func (c *CompiledRuleSet) NewEvalWorkspace() *EvalWorkspace {
	var steps []CompiledStep
	if c != nil {
		steps = c.steps
	}
	return &EvalWorkspace{steps: steps}
}

// EvalLabels evaluates the bound rule chain against in without mutating in.
//
// When keep is true, out holds the normalised post-rule labels sorted by name
// and aliases workspace scratch memory until the next EvalLabels or EvalSeries
// call; callers that retain the labels across calls must copy them. When keep is
// false, out is nil. Calling EvalLabels on a nil receiver returns (nil, false,
// false).
func (w *EvalWorkspace) EvalLabels(in []pipeline.LabelPair) (out []pipeline.LabelPair, keep bool, mutated bool) {
	return w.eval(in, nil, 0, "", false)
}

// EvalSeries evaluates the bound rule chain against in without mutating in,
// using metricID, metricName, and labelIDs for per-workspace regex memoisation.
// When metricID is non-zero, metricName must match in's __name__ label; when
// labelIDs is non-nil, its length must match in and each entry must uniquely
// identify the corresponding label name.
//
// The aliasing and return contracts match EvalLabels. Calling EvalSeries on a
// nil receiver returns (nil, false, false).
func (w *EvalWorkspace) EvalSeries(metricID uint32, metricName string, in []pipeline.LabelPair, labelIDs []uint32) (out []pipeline.LabelPair, keep bool, mutated bool) {
	return w.eval(in, labelIDs, metricID, metricName, metricID != 0 && metricName != "")
}

func (w *EvalWorkspace) eval(in []pipeline.LabelPair, labelIDs []uint32, metricID uint32, metricName string, hasMetricID bool) (out []pipeline.LabelPair, keep bool, mutated bool) {
	if w == nil {
		return nil, false, false
	}
	if len(w.steps) > 0 && w.memo == nil {
		w.memo = newPassMemo(w.steps)
	}
	outcome := w.ws.eval(in, labelIDs, metricID, metricName, hasMetricID, w.steps, w.memo)
	if !outcome.keep {
		return nil, false, outcome.mutated
	}
	n := len(w.ws.work)
	if cap(w.out) < n {
		w.out = make([]pipeline.LabelPair, n)
	} else {
		w.out = w.out[:n]
	}
	for i := range w.ws.work {
		w.out[i] = pipeline.LabelPair{
			Name:  w.ws.work[i].name,
			Value: w.ws.work[i].value,
		}
	}
	return w.out, true, outcome.mutated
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
	name    string
	value   string
	id      uint32
	hasID   bool
	origIdx uint8 // 0 = untracked, 1..64 = index+1 in original sorted input
}

type evalOutcome struct {
	keep               bool
	mutated            bool
	droppedMask        uint64
	droppedFallback    bool
	droppedByRuleID    string
	droppedStep        uint16 // 0 = none, otherwise stepIdx+1
	lastMutatingRuleID string
	lastMutatingStep   uint32 // 0 = none, otherwise stepIdx+1
	mutatedSteps       [stepBitsetWords]uint64
	clearedMetricName  bool
	limitExceeded      bool
}

// idMatchCache caches boolean regex match outcomes keyed by monotonic uint32
// metric or label IDs in a dense L1-friendly byte slice (falling back to a map
// only if IDs exceed maxFlatMemoID).
type idMatchCache struct {
	flat   []uint8 // 0 = unset, 1 = false, 2 = true
	sparse map[uint32]bool
}

func (c *idMatchCache) get(id uint32) (matched, ok bool) {
	if id < uint32(len(c.flat)) { //nolint:gosec // len(c.flat) <= maxFlatMemoID
		if v := c.flat[id]; v != 0 {
			return v == 2, true
		}
		return false, false
	}
	if c.sparse != nil {
		matched, ok = c.sparse[id]
		return matched, ok
	}
	return false, false
}

func (c *idMatchCache) set(id uint32, matched bool) {
	if id < maxFlatMemoID {
		idx := int(id)
		if idx >= len(c.flat) {
			newLen := min(max(len(c.flat)*2, idx+1, 64), maxFlatMemoID)
			next := make([]uint8, newLen)
			copy(next, c.flat)
			c.flat = next
		}
		if matched {
			c.flat[idx] = 2
		} else {
			c.flat[idx] = 1
		}
		return
	}
	if c.sparse == nil {
		c.sparse = make(map[uint32]bool)
	}
	c.sparse[id] = matched
}

type boolValCache struct {
	entries  map[string]bool
	hits     uint32
	misses   uint32
	disabled bool
}

type replaceMemoOutcome struct {
	apply       bool
	target      string
	replacement string
}

type replaceValCache struct {
	entries  map[string]replaceMemoOutcome
	hits     uint32
	misses   uint32
	disabled bool
}

type passMemo struct {
	metricMatches []idMatchCache
	labelMatches  []idMatchCache
	boolVals      []boolValCache
	replaceVals   []replaceValCache
}

func newPassMemo(steps []CompiledStep) *passMemo {
	return &passMemo{
		metricMatches: make([]idMatchCache, len(steps)),
		labelMatches:  make([]idMatchCache, len(steps)),
		boolVals:      make([]boolValCache, len(steps)),
		replaceVals:   make([]replaceValCache, len(steps)),
	}
}

type evalWorkspace struct {
	work          []workLabel
	trace         *traceRecorder
	joinBytes     []byte
	expandBuf     []byte
	trackOrigBits bool
	enforceLimits bool
	limitExceeded bool
}

func (ws *evalWorkspace) load(in []pipeline.LabelPair, labelIDs []uint32) {
	if cap(ws.work) < len(in) {
		ws.work = make([]workLabel, len(in))
	} else {
		ws.work = ws.work[:len(in)]
	}
	work := ws.work

	useIDs := len(labelIDs) == len(in)
	canTrackBits := len(in) <= 64
	sorted := true
	n := 0

	if useIDs && canTrackBits && len(in) > 0 {
		_ = labelIDs[len(in)-1]
		for i := range in {
			lp := &in[i]
			if lp.Value == "" {
				continue
			}
			if n > 0 && lp.Name <= work[n-1].name {
				sorted = false
			}
			work[n] = workLabel{
				name:    lp.Name,
				value:   lp.Value,
				id:      labelIDs[i],
				hasID:   true,
				origIdx: uint8(i + 1), //nolint:gosec // i < len(in) <= 64
			}
			n++
		}
	} else {
		for i := range in {
			lp := &in[i]
			if lp.Value == "" {
				continue
			}
			if n > 0 && lp.Name <= work[n-1].name {
				sorted = false
			}
			wl := workLabel{name: lp.Name, value: lp.Value}
			if useIDs {
				wl.id = labelIDs[i]
				wl.hasID = true
			}
			if canTrackBits {
				wl.origIdx = uint8(i + 1) //nolint:gosec // i < len(in) <= 64
			}
			work[n] = wl
			n++
		}
	}
	ws.work = work[:n]

	if !sorted {
		slices.SortStableFunc(ws.work, func(a, b workLabel) int {
			return cmp.Compare(a.name, b.name)
		})
		// Deduplicate keeping the last value for any duplicate label name,
		// matching Prometheus labels.Builder.Set overwrite order.
		out := 0
		for i := 0; i < len(ws.work); i++ {
			if i+1 < len(ws.work) && ws.work[i].name == ws.work[i+1].name {
				continue
			}
			ws.work[out] = ws.work[i]
			out++
		}
		ws.work = ws.work[:out]
		ws.trackOrigBits = false
		return
	}

	ws.trackOrigBits = canTrackBits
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
	// Fast path: evaluate leading metric-ID-memoisable drop/keep steps before
	// loading label slices into ws.work so dropped metrics avoid label copy work.
	startStep := 0
	if memo != nil && hasMetricID {
		for startStep < len(steps) {
			step := &steps[startStep]
			if (step.Action != ActionDrop && step.Action != ActionKeep) || !step.canMemoByMetric {
				break
			}
			mm := &memo.metricMatches[startStep]
			matched, ok := mm.get(metricID)
			if !ok {
				matched = step.Regex.MatchString(metricName)
				mm.set(metricID, matched)
			}
			if (step.Action == ActionDrop && matched) || (step.Action == ActionKeep && !matched) {
				var dropStep uint16
				if startStep < math.MaxUint16 {
					dropStep = uint16(startStep + 1) //nolint:gosec // startStep < math.MaxUint16
				}
				return evalOutcome{
					keep:            false,
					droppedByRuleID: step.RuleID,
					droppedStep:     dropStep,
				}
			}
			startStep++
		}
	}

	ws.limitExceeded = false
	ws.load(in, labelIDs)
	if ws.trace != nil {
		ws.trace.previous = ws.trace.snapshot(ws.work)
	}

	var (
		mutated               bool
		droppedMask           uint64
		droppedFallback       bool
		lastMutatingRuleID    string
		lastMutatingStep      uint32
		mutatedSteps          [stepBitsetWords]uint64
		lastClearedNameRuleID string
		lastClearedNameStep   uint16
	)

	recordMutate := func(stepIdx int, ruleID string) {
		mutated = true
		lastMutatingRuleID = ruleID
		lastMutatingStep = uint32(stepIdx + 1) //nolint:gosec // stepIdx bounded by len(steps)
		setStepBit(&mutatedSteps, stepIdx)
	}

	for stepIdx := startStep; stepIdx < len(steps); stepIdx++ {
		if ws.trace != nil && ws.trace.exceeded {
			return evalOutcome{limitExceeded: true}
		}
		step := &steps[stepIdx]

		switch step.Action {
		case ActionDrop, ActionKeep:
			var matched bool
			if memo != nil && step.canMemoByMetric && hasMetricID {
				mm := &memo.metricMatches[stepIdx]
				var ok bool
				matched, ok = mm.get(metricID)
				if !ok {
					matched = step.Regex.MatchString(metricName)
					mm.set(metricID, matched)
				}
			} else {
				valStr, useStr := ws.concatSourceLabels(step.SourceLabels, step.Separator)
				if memo != nil {
					bc := &memo.boolVals[stepIdx]
					if !bc.disabled {
						var ok bool
						if useStr {
							matched, ok = bc.entries[valStr]
						} else {
							matched, ok = bc.entries[string(ws.joinBytes)]
						}
						if ok {
							bc.hits++
						} else {
							bc.misses++
							if useStr {
								matched = step.Regex.MatchString(valStr)
							} else {
								matched = step.Regex.Match(ws.joinBytes)
							}
							if bc.misses == valMemoProbeWindow && bc.hits < valMemoMinHits {
								bc.disabled = true
								bc.entries = nil
							} else if len(bc.entries) < maxValMemoEntries {
								if bc.entries == nil {
									bc.entries = make(map[string]bool, 64)
								}
								if useStr {
									bc.entries[valStr] = matched
								} else {
									bc.entries[string(ws.joinBytes)] = matched
								}
							}
						}
					} else {
						if useStr {
							matched = step.Regex.MatchString(valStr)
						} else {
							matched = step.Regex.Match(ws.joinBytes)
						}
					}
				} else {
					if useStr {
						matched = step.Regex.MatchString(valStr)
					} else {
						matched = step.Regex.Match(ws.joinBytes)
					}
				}
			}

			dropped := (step.Action == ActionDrop && matched) || (step.Action == ActionKeep && !matched)
			if ws.trace != nil && (matched || dropped) {
				work := ws.work
				if dropped {
					work = nil
				}
				ws.trace.step(step, work, matched, dropped)
			}
			if dropped {
				var dropStep uint16
				if stepIdx < math.MaxUint16 {
					dropStep = uint16(stepIdx + 1) //nolint:gosec // stepIdx < math.MaxUint16
				}
				return evalOutcome{
					keep:               false,
					mutated:            mutated,
					droppedMask:        droppedMask,
					droppedFallback:    droppedFallback,
					droppedByRuleID:    step.RuleID,
					droppedStep:        dropStep,
					lastMutatingRuleID: lastMutatingRuleID,
					lastMutatingStep:   lastMutatingStep,
					mutatedSteps:       mutatedSteps,
				}
			}

		case ActionLabelDrop, ActionLabelKeep:
			isDrop := step.Action == ActionLabelDrop
			var lm *idMatchCache
			var flat []uint8
			var flatLen uint32
			if memo != nil {
				lm = &memo.labelMatches[stepIdx]
				flat = lm.flat
				flatLen = uint32(len(flat)) //nolint:gosec // len(flat) <= maxFlatMemoID
			}
			n := 0
			removed := false
			work := ws.work
			for i := range work {
				wl := &work[i]
				var matched bool
				if lm != nil && wl.hasID {
					if wl.id < flatLen {
						if v := flat[wl.id]; v != 0 {
							matched = v == 2
						} else {
							matched = step.Regex.MatchString(wl.name)
							lm.set(wl.id, matched)
							flat = lm.flat
							flatLen = uint32(len(flat)) //nolint:gosec // len(flat) <= maxFlatMemoID
						}
					} else {
						var ok bool
						matched, ok = lm.get(wl.id)
						if !ok {
							matched = step.Regex.MatchString(wl.name)
							lm.set(wl.id, matched)
							flat = lm.flat
							flatLen = uint32(len(flat)) //nolint:gosec // len(flat) <= maxFlatMemoID
						}
					}
				} else {
					matched = step.Regex.MatchString(wl.name)
				}
				if (isDrop && matched) || (!isDrop && !matched) {
					removed = true
					if ws.trackOrigBits && wl.origIdx > 0 {
						droppedMask |= uint64(1) << (wl.origIdx - 1)
					} else if !ws.trackOrigBits {
						droppedFallback = true
					}
					if wl.name == MetricNameLabel {
						lastClearedNameRuleID = step.RuleID
						if stepIdx < math.MaxUint16 {
							lastClearedNameStep = uint16(stepIdx + 1) //nolint:gosec // stepIdx < math.MaxUint16
						}
					}
					continue
				}
				if removed {
					work[n] = *wl
				}
				n++
			}
			if removed {
				ws.work = work[:n]
				recordMutate(stepIdx, step.RuleID)
			}
			if ws.trace != nil && (removed || (!isDrop && n > 0)) {
				ws.trace.step(step, ws.work, true, false)
			}

		case ActionReplace:
			var out replaceMemoOutcome
			if memo != nil && step.canMemoByMetric && hasMetricID {
				if !step.staticTargetValid {
					continue
				}
				mm := &memo.metricMatches[stepIdx]
				matched, ok := mm.get(metricID)
				if !ok {
					matched = step.Regex.MatchString(metricName)
					mm.set(metricID, matched)
				}
				if !matched {
					continue
				}
				out = replaceMemoOutcome{
					apply:       true,
					target:      step.staticTargetVal,
					replacement: step.staticReplacementVal,
				}
			} else {
				valStr, useStr := ws.concatSourceLabels(step.SourceLabels, step.Separator)
				if memo != nil {
					rc := &memo.replaceVals[stepIdx]
					if !rc.disabled {
						var ok bool
						if useStr {
							out, ok = rc.entries[valStr]
						} else {
							out, ok = rc.entries[string(ws.joinBytes)]
						}
						if ok {
							rc.hits++
						} else {
							rc.misses++
							out = ws.evalReplace(step, valStr, useStr)
							if rc.misses == valMemoProbeWindow && rc.hits < valMemoMinHits {
								rc.disabled = true
								rc.entries = nil
							} else if len(rc.entries) < maxValMemoEntries {
								if rc.entries == nil {
									rc.entries = make(map[string]replaceMemoOutcome, 64)
								}
								if useStr {
									rc.entries[valStr] = out
								} else {
									rc.entries[string(ws.joinBytes)] = out
								}
							}
						}
					} else {
						out = ws.evalReplace(step, valStr, useStr)
					}
				} else {
					out = ws.evalReplace(step, valStr, useStr)
				}
				if !out.apply {
					if ws.limitExceeded {
						return evalOutcome{limitExceeded: true}
					}
					continue
				}
			}

			if ws.enforceLimits {
				if len(out.target) > config.MaxLabelNameBytes || len(out.replacement) > config.MaxLabelValueBytes {
					ws.limitExceeded = true
					return evalOutcome{limitExceeded: true}
				}
			}

			if len(out.replacement) == 0 {
				if removed, origIdx := ws.delLabel(out.target); removed {
					recordMutate(stepIdx, step.RuleID)
					if ws.trackOrigBits && origIdx > 0 {
						droppedMask |= uint64(1) << (origIdx - 1)
					} else if !ws.trackOrigBits {
						droppedFallback = true
					}
					if out.target == MetricNameLabel {
						lastClearedNameRuleID = step.RuleID
						if stepIdx < math.MaxUint16 {
							lastClearedNameStep = uint16(stepIdx + 1) //nolint:gosec // stepIdx < math.MaxUint16
						}
					}
				}
				if ws.trace != nil {
					ws.trace.step(step, ws.work, true, false)
				}
				continue
			}

			if ws.setLabel(out.target, out.replacement, in, &droppedMask) {
				recordMutate(stepIdx, step.RuleID)
				if out.target == MetricNameLabel {
					lastClearedNameRuleID = ""
					lastClearedNameStep = 0
				}
			} else if ws.limitExceeded {
				return evalOutcome{limitExceeded: true}
			}
			if ws.trace != nil {
				ws.trace.step(step, ws.work, true, false)
			}
		}
	}

	// Post-relabel invariant: a series whose __name__ was cleared (or absent) is
	// dropped, matching Prometheus remote-write and Alloy prometheus.relabel.
	if idx := ws.findLabel(MetricNameLabel); idx < 0 {
		dropRuleID := lastClearedNameRuleID
		dropStep := lastClearedNameStep
		if dropStep == 0 {
			dropRuleID = lastMutatingRuleID
			if lastMutatingStep > 0 && lastMutatingStep <= math.MaxUint16 {
				dropStep = uint16(lastMutatingStep) //nolint:gosec // bounded by math.MaxUint16
			}
		}
		return evalOutcome{
			keep:               false,
			mutated:            mutated,
			droppedMask:        droppedMask,
			droppedFallback:    droppedFallback,
			droppedByRuleID:    dropRuleID,
			droppedStep:        dropStep,
			lastMutatingRuleID: lastMutatingRuleID,
			lastMutatingStep:   lastMutatingStep,
			mutatedSteps:       mutatedSteps,
			clearedMetricName:  true,
		}
	}

	return evalOutcome{
		keep:               true,
		mutated:            mutated,
		droppedMask:        droppedMask,
		droppedFallback:    droppedFallback,
		lastMutatingRuleID: lastMutatingRuleID,
		lastMutatingStep:   lastMutatingStep,
		mutatedSteps:       mutatedSteps,
	}
}

func (ws *evalWorkspace) evalReplace(step *CompiledStep, valStr string, useStr bool) replaceMemoOutcome {
	if step.staticTarget && step.staticReplacement {
		if !step.staticTargetValid {
			return replaceMemoOutcome{}
		}
		var matched bool
		if useStr {
			matched = step.Regex.MatchString(valStr)
		} else {
			matched = step.Regex.Match(ws.joinBytes)
		}
		if !matched {
			return replaceMemoOutcome{}
		}
		return replaceMemoOutcome{
			apply:       true,
			target:      step.staticTargetVal,
			replacement: step.staticReplacementVal,
		}
	}

	var indexes []int
	if useStr {
		indexes = step.Regex.FindStringSubmatchIndex(valStr)
	} else {
		indexes = step.Regex.FindSubmatchIndex(ws.joinBytes)
	}
	if indexes == nil {
		return replaceMemoOutcome{}
	}

	var target string
	if step.staticTarget {
		if !step.staticTargetValid {
			return replaceMemoOutcome{}
		}
		target = step.staticTargetVal
	} else {
		ws.expandBuf = expandStepTemplate(step.Regex, ws.expandBuf[:0], step.TargetLabel, step.targetBytes, valStr, ws.joinBytes, useStr, indexes)
		if ws.enforceLimits && len(ws.expandBuf) > config.MaxLabelNameBytes {
			ws.limitExceeded = true
			return replaceMemoOutcome{}
		}
		// Match upstream model.UTF8Validation.IsValidLabelName(target).
		if len(ws.expandBuf) == 0 || !utf8.Valid(ws.expandBuf) {
			return replaceMemoOutcome{}
		}
		target = string(ws.expandBuf)
	}

	var repl string
	if step.staticReplacement {
		repl = step.staticReplacementVal
	} else {
		ws.expandBuf = expandStepTemplate(step.Regex, ws.expandBuf[:0], step.Replacement, step.replacementBytes, valStr, ws.joinBytes, useStr, indexes)
		if ws.enforceLimits && len(ws.expandBuf) > config.MaxLabelValueBytes {
			ws.limitExceeded = true
			return replaceMemoOutcome{}
		}
		if len(ws.expandBuf) > 0 {
			repl = string(ws.expandBuf)
		}
	}

	return replaceMemoOutcome{
		apply:       true,
		target:      target,
		replacement: repl,
	}
}

func expandStepTemplate(
	re *regexp.Regexp,
	dst []byte,
	tmpl string,
	tmplBytes []byte,
	valStr string,
	valBytes []byte,
	useStr bool,
	indexes []int,
) []byte {
	if useStr {
		return re.ExpandString(dst, tmpl, valStr, indexes)
	}
	if tmplBytes == nil && len(tmpl) > 0 {
		tmplBytes = []byte(tmpl)
	}
	return re.Expand(dst, tmplBytes, valBytes, indexes)
}

func (ws *evalWorkspace) concatSourceLabels(sourceLabels []string, separator string) (valStr string, useStr bool) {
	switch len(sourceLabels) {
	case 0:
		return "", true
	case 1:
		return ws.getLabel(sourceLabels[0]), true
	default:
		ws.joinBytes = ws.joinBytes[:0]
		for i, name := range sourceLabels {
			if i > 0 {
				ws.joinBytes = append(ws.joinBytes, separator...)
			}
			ws.joinBytes = append(ws.joinBytes, ws.getLabel(name)...)
		}
		return "", false
	}
}

func (ws *evalWorkspace) findLabel(name string) int {
	if len(ws.work) > 0 && ws.work[0].name == name {
		return 0
	}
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

func (ws *evalWorkspace) delLabel(name string) (removed bool, origIdx uint8) {
	idx := ws.findLabel(name)
	if idx < 0 {
		return false, 0
	}
	origIdx = ws.work[idx].origIdx
	copy(ws.work[idx:], ws.work[idx+1:])
	ws.work = ws.work[:len(ws.work)-1]
	return true, origIdx
}

func (ws *evalWorkspace) setLabel(name, value string, orig []pipeline.LabelPair, droppedMask *uint64) bool {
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

	var restoredOrigIdx uint8
	if ws.trackOrigBits && *droppedMask != 0 {
		for m := *droppedMask; m != 0; m &= m - 1 {
			bit := bits.TrailingZeros64(m)
			if orig[bit].Name == name {
				*droppedMask &^= uint64(1) << bit
				restoredOrigIdx = uint8(bit + 1) //nolint:gosec // bit < 64
				break
			}
		}
	}

	if ws.enforceLimits && len(ws.work) >= config.MaxLabelsPerSeries {
		ws.limitExceeded = true
		return false
	}

	ws.work = append(ws.work, workLabel{})
	copy(ws.work[lo+1:], ws.work[lo:])
	ws.work[lo] = workLabel{name: name, value: value, hasID: false, origIdx: restoredOrigIdx}
	return true
}
