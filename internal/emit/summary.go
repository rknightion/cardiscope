// SPDX-License-Identifier: Apache-2.0

package emit

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/rknightion/cardiscope/internal/rules"
)

const maxSummaryMetricRows = 20

// SummaryMetricRow describes one metric row in the Markdown change summary.
type SummaryMetricRow struct {
	Name           string
	Type           string
	ActiveSeries   int64
	AfterSeries    int64
	PercentOfTotal float64
	EstimatedDPM   *float64
}

// SummaryOverflowMetric describes one overflowing metric in the Markdown
// change summary (#19).
type SummaryOverflowMetric struct {
	Name           string
	Reason         string
	CapturedSeries int64
	// EstimatedSeries estimates the series not captured; nil when not
	// estimated.
	EstimatedSeries *int64
	// EstimatePartial marks EstimatedSeries as a lower bound.
	EstimatePartial bool
}

// SummaryInput provides pre-computed workspace, ingest, projection, and
// expressibility data to EmitSummary with zero dependency on internal/api.
type SummaryInput struct {
	GeneratedAt             time.Time
	ActiveWindow            time.Duration
	IncludedDPM             float64
	CapturedSeries          int64
	OverflowEstimatedSeries int64
	CapReached              bool
	CapReason               string
	MetricCount             int
	BaselineSeries          int64
	BaselineDPM             *float64
	BaselineBillableEquiv   float64
	AlloyAfterSeries        int64
	AlloyReductionPercent   float64
	AlloyProjectedDPM       *float64
	AlloyBillableEquiv      float64
	AMProjection            AMProjection
	TopMetrics              []SummaryMetricRow
	// OverflowMetrics lists at most five overflowing metrics, as
	// OverflowSummary.Top orders them; MetricsOverflowing counts them all.
	OverflowMetrics    []SummaryOverflowMetric
	MetricsOverflowing int
	CollisionWarnings  []rules.CollisionWarning
	Expressibility     ExpressibilityReport
}

// EmitSummary renders a deterministic Markdown report combining overview
// statistics, top metrics, active rules with Adaptive Metrics expressibility,
// collision warnings, the Alloy prometheus.relabel block, and the Adaptive
// Metrics JSON ruleset.
func EmitSummary(in SummaryInput, rs rules.RuleSet, alloy string, am []AggregationRule) string {
	var b strings.Builder

	b.WriteString("# cardiscope Change Summary\n\n")
	writeOverview(&b, in)
	writeProjectionTable(&b, in)
	writeTopMetrics(&b, in.TopMetrics)
	writeOverflowMetrics(&b, in)
	writeCollisions(&b, in.CollisionWarnings)
	writeActiveRules(&b, rs, in.Expressibility)
	writeAlloyBlock(&b, alloy)
	writeAMBlock(&b, am)

	return b.String()
}

func writeOverview(b *strings.Builder, in SummaryInput) {
	b.WriteString("## Overview\n\n")
	if !in.GeneratedAt.IsZero() {
		fmt.Fprintf(b, "- **Generated:** `%s`\n", in.GeneratedAt.UTC().Format(time.RFC3339))
	}
	if in.ActiveWindow > 0 {
		fmt.Fprintf(b, "- **Active window:** `%s`\n", in.ActiveWindow.String())
	}
	inc := normaliseIncludedDPM(in.IncludedDPM)
	fmt.Fprintf(b, "- **Included DPM per active series:** `%.2f`\n", inc)
	fmt.Fprintf(b, "- **Captured series:** `%d` across `%d` metrics\n", in.CapturedSeries, in.MetricCount)
	if in.CapReached || in.OverflowEstimatedSeries > 0 {
		fmt.Fprintf(b, "- **Overflow estimated series:** `%d`", in.OverflowEstimatedSeries)
		if in.CapReached {
			reason := in.CapReason
			if reason == "" {
				reason = "cap_reached"
			}
			fmt.Fprintf(b, " (workspace limit %s reached since the last reset)", formatInlineCode(reason, false))
		}
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
}

// writeOverflowMetrics lists the metrics that had series refused recently,
// with the reason and an estimate of the series not captured.
func writeOverflowMetrics(b *strings.Builder, in SummaryInput) {
	if len(in.OverflowMetrics) == 0 {
		return
	}
	b.WriteString("## Overflowing Metrics\n\n")
	live := 3 * (in.ActiveWindow / 4)
	if live > 0 {
		fmt.Fprintf(b, "These metrics had new series refused within the last `%s`. ", live.String())
	}
	b.WriteString("Predictions, exports and history cover captured series only.\n\n")
	b.WriteString("| Metric | Reason | Series Not Captured | Captured Series |\n")
	b.WriteString("| :--- | :--- | ---: | ---: |\n")
	for _, m := range in.OverflowMetrics {
		fmt.Fprintf(b, "| %s | %s | %s | %d |\n",
			formatInlineCode(m.Name, true), formatInlineCode(m.Reason, true),
			formatOverflowEstimate(m.EstimatedSeries, m.EstimatePartial), m.CapturedSeries)
	}
	if more := in.MetricsOverflowing - len(in.OverflowMetrics); more > 0 {
		noun := "metrics are"
		if more == 1 {
			noun = "metric is"
		}
		fmt.Fprintf(b, "\n_%d more overflowing %s not listed._\n", more, noun)
	}
	b.WriteByte('\n')
}

func formatOverflowEstimate(est *int64, partial bool) string {
	switch {
	case est == nil:
		return "not estimated"
	case partial:
		return fmt.Sprintf("at least %d", *est)
	default:
		return fmt.Sprintf("about %d", *est)
	}
}

func writeProjectionTable(b *strings.Builder, in SummaryInput) {
	amReduction := 0.0
	if in.BaselineSeries > 0 {
		amReduction = float64(in.BaselineSeries-in.AMProjection.ProjectedSeries) / float64(in.BaselineSeries) * 100.0
	}

	b.WriteString("## Cost-Shape Projections\n\n")
	b.WriteString("| Mode | Active Series | Reduction | Estimated / Projected DPM | Billable Series Equiv |\n")
	b.WriteString("| :--- | ---: | ---: | ---: | ---: |\n")
	fmt.Fprintf(b, "| Baseline | %d | 0.0%% | %s | %.1f |\n",
		in.BaselineSeries, formatDPM(in.BaselineDPM), in.BaselineBillableEquiv)
	fmt.Fprintf(b, "| Alloy `prometheus.relabel` | %d | %.1f%% | %s | %.1f |\n",
		in.AlloyAfterSeries, in.AlloyReductionPercent, formatDPM(in.AlloyProjectedDPM), in.AlloyBillableEquiv)
	fmt.Fprintf(b, "| Grafana Cloud Adaptive Metrics | %d | %.1f%% | %s | %.1f |\n\n",
		in.AMProjection.ProjectedSeries, amReduction, formatDPM(in.AMProjection.ProjectedDPM), in.AMProjection.BillableEquiv)
}

func writeTopMetrics(b *strings.Builder, rows []SummaryMetricRow) {
	b.WriteString("## Top Metrics\n\n")
	if len(rows) == 0 {
		b.WriteString("_No active metrics captured._\n\n")
		return
	}

	limit := min(len(rows), maxSummaryMetricRows)
	b.WriteString("| Metric | Type | Active Series | After Series | Share | Estimated DPM |\n")
	b.WriteString("| :--- | :--- | ---: | ---: | ---: | ---: |\n")
	for i := 0; i < limit; i++ {
		r := rows[i]
		mtype := r.Type
		if mtype == "" {
			mtype = "unknown"
		}
		fmt.Fprintf(b, "| %s | %s | %d | %d | %.1f%% | %s |\n",
			formatInlineCode(r.Name, true), escapeTableCell(mtype),
			r.ActiveSeries, r.AfterSeries, r.PercentOfTotal, formatDPM(r.EstimatedDPM))
	}
	b.WriteByte('\n')
}

func writeCollisions(b *strings.Builder, warnings []rules.CollisionWarning) {
	if len(warnings) == 0 {
		return
	}
	b.WriteString("## Series Identity Collisions\n\n")
	b.WriteString("| Metric | Dropped Labels | Collapsed Series |\n")
	b.WriteString("| :--- | :--- | ---: |\n")
	for _, w := range warnings {
		fmt.Fprintf(b, "| %s | %s | %d |\n",
			formatInlineCode(w.Metric, true),
			formatInlineCode(strings.Join(w.DroppedLabels, ", "), true),
			w.SeriesCount)
	}
	b.WriteByte('\n')
}

func writeActiveRules(b *strings.Builder, rs rules.RuleSet, report ExpressibilityReport) {
	b.WriteString("## Active Rules\n\n")

	expByID := make(map[string]RuleExpressibility, len(report.Items))
	for _, item := range report.Items {
		expByID[item.RuleID] = item
	}

	var enabled []rules.Rule
	for _, r := range rs.Rules {
		if r.Enabled {
			enabled = append(enabled, r)
		}
	}

	if len(enabled) == 0 {
		b.WriteString("_No enabled rules configured._\n\n")
		return
	}

	b.WriteString("| Rule ID | Kind | Target | Adaptive Metrics Status |\n")
	b.WriteString("| :--- | :--- | :--- | :--- |\n")
	for _, r := range enabled {
		statusText := "exact"
		if exp, ok := expByID[r.ID]; ok {
			if exp.Reason != "" && exp.Reason != exp.Status {
				statusText = fmt.Sprintf("%s (%s)", exp.Status, exp.Reason)
			} else {
				statusText = exp.Status
			}
		}
		fmt.Fprintf(b, "| %s | %s | %s | %s |\n",
			formatInlineCode(r.ID, true),
			formatInlineCode(r.Kind, true),
			formatInlineCode(describeRuleTarget(r), true),
			escapeTableCell(statusText))
	}
	b.WriteByte('\n')
}

func writeAlloyBlock(b *strings.Builder, alloy string) {
	b.WriteString("## Alloy `prometheus.relabel`\n\n")
	trimmed := strings.TrimRight(alloy, "\n")
	fence := markdownCodeFence(trimmed)
	fmt.Fprintf(b, "%salloy\n", fence)
	if trimmed != "" {
		b.WriteString(trimmed)
		b.WriteByte('\n')
	}
	fmt.Fprintf(b, "%s\n\n", fence)
}

func writeAMBlock(b *strings.Builder, am []AggregationRule) {
	b.WriteString("## Adaptive Metrics Rules (JSON)\n\n")
	rulesOut := am
	if rulesOut == nil {
		rulesOut = []AggregationRule{}
	}
	raw, err := json.MarshalIndent(rulesOut, "", "  ")
	if err != nil {
		raw = []byte("[]")
	}
	body := string(raw)
	fence := markdownCodeFence(body)
	fmt.Fprintf(b, "%sjson\n%s\n%s\n", fence, body, fence)
}

func describeRuleTarget(r rules.Rule) string {
	switch r.Kind {
	case rules.KindDropMetric:
		return fmt.Sprintf("%s:%s", r.MatchType, r.Metric)
	case rules.KindDropMetricLabel:
		return fmt.Sprintf("%s:%s label=%s", r.MatchType, r.Metric, r.Label)
	case rules.KindKeepMetrics:
		return fmt.Sprintf("%d metrics", len(r.Metrics))
	case rules.KindDropLabel, rules.KindKeepLabels:
		return r.Regex
	case rules.KindDropSeries:
		label := r.Label
		if label == "" {
			label = strings.Join(r.SourceLabels, ",")
		}
		return fmt.Sprintf("%s~%s", label, r.Regex)
	case rules.KindKeepSeries:
		return fmt.Sprintf("%s~%s", r.Label, r.Regex)
	case rules.KindReplace:
		return fmt.Sprintf("%s -> %s", strings.Join(r.SourceLabels, ","), r.TargetLabel)
	default:
		return r.Kind
	}
}

func formatDPM(v *float64) string {
	if v == nil {
		return "N/A"
	}
	return fmt.Sprintf("%.1f", *v)
}

func sanitiseInline(s string) string {
	s = strings.ReplaceAll(s, "\r", "")
	return strings.ReplaceAll(s, "\n", " ")
}

func escapeTableCell(s string) string {
	s = sanitiseInline(s)
	return strings.ReplaceAll(s, "|", "\\|")
}

func maxBacktickRun(s string) int {
	maxRun := 0
	cur := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '`' {
			cur++
			if cur > maxRun {
				maxRun = cur
			}
		} else {
			cur = 0
		}
	}
	return maxRun
}

func formatInlineCode(s string, inTable bool) string {
	if inTable {
		s = escapeTableCell(s)
	} else {
		s = sanitiseInline(s)
	}
	if s == "" {
		return "``"
	}
	maxRun := maxBacktickRun(s)
	fence := strings.Repeat("`", maxRun+1)
	if maxRun > 0 || s[0] == '`' || s[len(s)-1] == '`' || s[0] == ' ' || s[len(s)-1] == ' ' {
		return fence + " " + s + " " + fence
	}
	return fence + s + fence
}

func markdownCodeFence(body string) string {
	return strings.Repeat("`", max(3, maxBacktickRun(body)+1))
}
