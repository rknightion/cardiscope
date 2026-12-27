// SPDX-License-Identifier: Apache-2.0

package api

import (
	"slices"
	"time"

	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

type draftStageTotals struct {
	Series       int64    `json:"series"`
	EstimatedDPM *float64 `json:"estimated_dpm"`
}

type draftPipelinePreview struct {
	Observed         draftStageTotals       `json:"observed"`
	Sent             draftStageTotals       `json:"sent"`
	PostAggregation  *emit.AMProjection     `json:"post_aggregation"`
	Filters          rules.RuleSet          `json:"filters"`
	AggregationRules []emit.AggregationRule `json:"aggregation_rules"`
	WithheldReasons  []string               `json:"withheld_reasons"`
}

// adaptive projects an explicit second stage on the series that the first
// stage sends. With no second stage the two draft projections remain
// independent, just like the saved workbench outputs.
func (run draftRun) adaptive(pred rules.Prediction) ([]emit.AggregationRule, emit.ExpressibilityReport, *emit.AMProjection, *draftPipelinePreview) {
	if run.req.AggregationRuleSet == nil {
		amRules, report, am := emit.EmitAdaptiveMetrics(run.req.RuleSet, run.capture, run.capture.included, run.now)
		return amRules, report, &am, nil
	}

	sent := draftStageTotals{Series: pred.BeforeSeries - pred.DroppedSeries, EstimatedDPM: pred.AlloyProjectedDPM}
	stage := &draftPipelinePreview{
		Observed: draftStageTotals{Series: pred.BeforeSeries, EstimatedDPM: run.capture.coverage.EstimatedDPM},
		Sent:     sent, Filters: run.req.RuleSet, WithheldReasons: []string{},
	}
	if run.capture.coverage.Truncated {
		stage.WithheldReasons = append(stage.WithheldReasons, "capture_truncated")
	}
	if pred.CollapsedSeries > 0 {
		stage.WithheldReasons = append(stage.WithheldReasons, "collector_identity_collisions")
	}
	if pred.ClearedNameWarnings > 0 {
		stage.WithheldReasons = append(stage.WithheldReasons, "collector_cleared_metric_name")
	}

	var backend rules.CatalogueReader
	if pred.RenamedSeries > 0 {
		// Metric IDs and type metadata describe the input names, not new names
		// that may combine inputs with different types. Emit only operations
		// that do not need metadata rather than inferring from the wrong names.
		stage.WithheldReasons = append(stage.WithheldReasons, "collector_renamed_metric")
	} else {
		backend = filteredDraftCapture{draftCapture: run.capture, compiled: run.compiled, pred: pred, sent: sent}
	}

	amRules, report, am := emit.EmitAdaptiveMetrics(*run.req.AggregationRuleSet, backend, run.capture.included, run.now)
	stage.AggregationRules = amRules
	if partialAdaptive(report) {
		stage.WithheldReasons = append(stage.WithheldReasons, "aggregation_not_exact")
	}
	for _, m := range run.capture.metrics {
		if pred.Metrics[m.MetricID].SurvivingPreCollapse == 0 {
			continue
		}
		if risk := emit.AdaptiveProjectionRisk(m.Name, m.Type, m.HasNativeHistogram, amRules); risk != "" && !slices.Contains(stage.WithheldReasons, risk) {
			stage.WithheldReasons = append(stage.WithheldReasons, risk)
		}
		if (m.Type == pipeline.MetricTypeHistogram || m.Type == pipeline.MetricTypeGaugeHistogram) && run.compiled.MutatesLabel("le") && !slices.Contains(stage.WithheldReasons, "collector_may_mutate_bucket_label") {
			stage.WithheldReasons = append(stage.WithheldReasons, "collector_may_mutate_bucket_label")
		}
		if m.Type == pipeline.MetricTypeSummary && run.compiled.MutatesLabel("quantile") && !slices.Contains(stage.WithheldReasons, "collector_may_mutate_quantile_label") {
			stage.WithheldReasons = append(stage.WithheldReasons, "collector_may_mutate_quantile_label")
		}
	}
	if len(stage.WithheldReasons) == 0 {
		// If known DPM was all removed at the edge, the empty AM input really
		// is zero, not an unknown sample rate.
		if sent.Series == 0 && sent.EstimatedDPM != nil {
			am.ProjectedDPM = new(0.0)
		}
		stage.PostAggregation = &am
	}
	return amRules, report, stage.PostAggregation, stage
}

// filteredDraftCapture uses the predictor's surviving counts and proportional
// DPM, but streams actual relabelled labels for grouping. It retains neither
// rejected nor surviving series. The adapter is only used when output names
// still agree with the input metric IDs and their metadata.
type filteredDraftCapture struct {
	draftCapture
	compiled *rules.CompiledRuleSet
	pred     rules.Prediction
	sent     draftStageTotals
}

func (c filteredDraftCapture) IngestDPM(time.Time) (int64, *float64) {
	return c.sent.Series, c.sent.EstimatedDPM
}

func (c filteredDraftCapture) VisitMetrics(now time.Time, fn func(uint32, string, pipeline.MetricType, int64, *float64) bool) {
	c.draftCapture.VisitMetrics(now, func(id uint32, name string, typ pipeline.MetricType, _ int64, _ *float64) bool {
		m := c.pred.Metrics[id]
		return m.SurvivingPreCollapse == 0 || fn(id, name, typ, m.SurvivingPreCollapse, m.AlloyProjectedDPM)
	})
}

func (c filteredDraftCapture) VisitSeries(fn func(uint32, string, []pipeline.LabelPair, []uint32) bool) {
	eval := c.compiled.NewEvalWorkspace()
	c.draftCapture.VisitSeries(func(id uint32, name string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
		out, keep, _ := eval.EvalSeries(id, name, labels, labelIDs)
		return !keep || fn(id, name, out, nil)
	})
}

func (c filteredDraftCapture) VisitShards(next func() (int, bool), fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool) {
	c.VisitShardsFiltered(next, nil, nil, fn)
}

func (c filteredDraftCapture) VisitShardsFiltered(next func() (int, bool), skipFlat []bool, skipSparse map[uint32]struct{}, fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool) {
	eval := c.compiled.NewEvalWorkspace()
	c.draftCapture.VisitShardsFiltered(next, skipFlat, skipSparse, func(shard int, id uint32, name string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
		out, keep, _ := eval.EvalSeries(id, name, labels, labelIDs)
		return !keep || fn(shard, id, name, out, nil)
	})
}
