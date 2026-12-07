// SPDX-License-Identifier: Apache-2.0

package query

import (
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/rules"
)

const (
	// RuleModeBefore queries raw pre-rule ingress history (default).
	RuleModeBefore = "before"
	// RuleModeAfter projects history through the workspace's compiled relabel rules.
	RuleModeAfter = "after"

	maxUnixSecondsAbs = 1e13 // safely within int64 Unix seconds and beyond year 9999
)

// ParseDuration parses a Prometheus HTTP API v1 duration parameter, accepting
// plain floating-point seconds (e.g. "15", "0.5"), Prometheus durations
// (e.g. "15s", "1m", "500ms", "1h30m", "2d"), and Go time.ParseDuration forms.
func ParseDuration(s string) (time.Duration, error) {
	if s == "" {
		return 0, newError(ErrBadData, "invalid duration")
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, newError(ErrBadData, "invalid duration")
		}
		ns := math.Round(f * float64(time.Second))
		if math.IsNaN(ns) || ns >= float64(math.MaxInt64) || ns < float64(math.MinInt64) {
			return 0, newError(ErrBadData, "duration out of range")
		}
		return time.Duration(ns), nil
	}
	if d, err := model.ParseDuration(s); err == nil {
		return time.Duration(d), nil
	}
	if d, err := time.ParseDuration(s); err == nil {
		return d, nil
	}
	return 0, newError(ErrBadData, "invalid duration")
}

// ParseTimestamp parses a Prometheus HTTP API v1 timestamp parameter, accepting
// floating-point Unix seconds (e.g. "1700000000.25") or RFC3339/RFC3339Nano
// formatted timestamps.
func ParseTimestamp(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, newError(ErrBadData, "invalid timestamp")
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Abs(f) > maxUnixSecondsAbs {
			return time.Time{}, newError(ErrBadData, "invalid timestamp")
		}
		sec, frac := math.Modf(f)
		// Match Prometheus API millisecond rounding for float Unix timestamps.
		msFrac := math.Round(frac*1000) / 1000
		return time.Unix(int64(sec), int64(msFrac*float64(time.Second))).UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), nil
	}
	return time.Time{}, newError(ErrBadData, "invalid timestamp")
}

// ParseExemplarSelectors parses a PromQL expression using the upstream PromQL
// parser and extracts its metric selectors as history.Matcher sets without
// exposing prometheus/* types to callers.
func ParseExemplarSelectors(expr string) ([][]history.Matcher, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, newError(ErrBadData, "query parameter is required")
	}
	p := parser.NewParser(parser.Options{})
	parsed, err := p.ParseExpr(expr)
	if err != nil {
		return nil, newError(ErrBadData, "invalid query expression")
	}
	raw := parser.ExtractSelectors(parsed)
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([][]history.Matcher, len(raw))
	for i, ms := range raw {
		hms, err := labelsMatchersToHistory(ms)
		if err != nil {
			return nil, err
		}
		out[i] = hms
	}
	return out, nil
}

func normaliseRuleMode(mode string) (string, error) {
	switch mode {
	case "", RuleModeBefore:
		return RuleModeBefore, nil
	case RuleModeAfter:
		return RuleModeAfter, nil
	default:
		return "", newError(ErrBadData, "invalid rule_mode parameter")
	}
}

func resolvePromLimit(reqLimit, defaultLimit, maxLimit int) (int, error) {
	if reqLimit < 0 || reqLimit > maxLimit {
		return 0, newError(ErrBadData, "invalid limit parameter")
	}
	if reqLimit == 0 {
		return defaultLimit, nil
	}
	return reqLimit, nil
}

func normaliseLabelName(name string) (string, error) {
	if strings.HasPrefix(name, "U__") {
		name = model.UnescapeName(name, model.ValueEncodingEscaping)
	}
	if !rules.IsValidLabelName(name) {
		return "", newError(ErrBadData, "invalid label name")
	}
	return name, nil
}

func parsePromSelectors(p parser.Parser, raw []string) ([][]*labels.Matcher, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	matcherSets, err := p.ParseMetricSelectors(raw)
	if err != nil {
		return nil, newError(ErrBadData, "invalid match[] selector")
	}
	for _, ms := range matcherSets {
		hasNonEmpty := false
		for _, m := range ms {
			if m != nil && !m.Matches("") {
				hasNonEmpty = true
				break
			}
		}
		if !hasNonEmpty {
			return nil, newError(ErrBadData, "match[] selector must contain at least one non-empty matcher")
		}
	}
	return matcherSets, nil
}

// parseHistoryMatchers parses POST /history/series Matchers strings (such as
// `status=~"5.."` or `{status=~"5.."}`) into Prometheus label matchers.
func parseHistoryMatchers(p parser.Parser, raw []string) ([]*labels.Matcher, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]*labels.Matcher, 0, len(raw))
	for _, item := range raw {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			return nil, newError(ErrBadData, "invalid matcher syntax")
		}
		selector := trimmed
		if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
			selector = "{" + trimmed + "}"
		}
		ms, err := p.ParseMetricSelector(selector)
		if err != nil || len(ms) == 0 {
			return nil, newError(ErrBadData, "invalid matcher syntax")
		}
		out = append(out, ms...)
	}
	return out, nil
}

func labelsMatcherToHistory(m *labels.Matcher) (history.Matcher, error) {
	if m == nil {
		return history.Matcher{}, newError(ErrBadData, "invalid label matcher")
	}
	var mt history.MatchType
	switch m.Type {
	case labels.MatchEqual:
		mt = history.MatchEqual
	case labels.MatchNotEqual:
		mt = history.MatchNotEqual
	case labels.MatchRegexp:
		mt = history.MatchRegexp
	case labels.MatchNotRegexp:
		mt = history.MatchNotRegexp
	default:
		return history.Matcher{}, newError(ErrBadData, "invalid label matcher")
	}
	hm, err := history.NewMatcher(mt, m.Name, m.Value)
	if err != nil {
		return history.Matcher{}, newError(ErrBadData, "invalid matcher regular expression")
	}
	return hm, nil
}

func labelsMatchersToHistory(ms []*labels.Matcher) ([]history.Matcher, error) {
	if len(ms) == 0 {
		return nil, nil
	}
	out := make([]history.Matcher, 0, len(ms))
	for _, m := range ms {
		hm, err := labelsMatcherToHistory(m)
		if err != nil {
			return nil, err
		}
		out = append(out, hm)
	}
	return out, nil
}

func resolveOptionalTimeBounds(start, end *time.Time) (int64, int64, error) {
	mint := int64(math.MinInt64)
	maxt := int64(math.MaxInt64)
	if start != nil {
		mint = start.UnixMilli()
	}
	if end != nil {
		maxt = end.UnixMilli()
	}
	if start != nil && end != nil && mint > maxt {
		return 0, 0, newError(ErrBadData, "end timestamp must not be before start timestamp")
	}
	return mint, maxt, nil
}
