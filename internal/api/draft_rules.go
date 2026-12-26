// SPDX-License-Identifier: Apache-2.0

package api

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/workspace"
)

type draftRequest struct {
	RuleSet            rules.RuleSet  `json:"ruleset"`
	AggregationRuleSet *rules.RuleSet `json:"aggregation_ruleset,omitempty"`
}

type draftCoverage struct {
	Frozen         bool     `json:"frozen"`
	Truncated      bool     `json:"truncated"`
	CapReason      string   `json:"cap_reason,omitempty"`
	CapturedSeries int64    `json:"captured_series"`
	EstimatedDPM   *float64 `json:"estimated_dpm"`
	WindowSeconds  float64  `json:"active_window_seconds"`
}

type draftPreviewResponse struct {
	PreviewID                  string                    `json:"preview_id"`
	Coverage                   draftCoverage             `json:"coverage"`
	Prediction                 PredictionSummary         `json:"prediction"`
	Expressibility             emit.ExpressibilityReport `json:"expressibility"`
	Pipeline                   *draftPipelinePreview     `json:"pipeline,omitempty"`
	Partial                    bool                      `json:"partial"`
	ClearedNameWarnings        int64                     `json:"cleared_name_warnings"`
	CollisionWarningsTruncated bool                      `json:"collision_warnings_truncated"`
	Metrics                    []rules.MetricPrediction  `json:"metrics"`
	Page                       int                       `json:"page"`
	Limit                      int                       `json:"limit"`
	Total                      int                       `json:"total"`
}

type draftEmitResponse struct {
	PreviewID       string                     `json:"preview_id"`
	Coverage        draftCoverage              `json:"coverage"`
	Partial         bool                       `json:"partial"`
	Content         *string                    `json:"content,omitempty"`
	Rules           *[]emit.AggregationRule    `json:"rules,omitempty"`
	Expressibility  *emit.ExpressibilityReport `json:"expressibility,omitempty"`
	WithheldReasons []string                   `json:"withheld_reasons,omitempty"`
}

func newDraftKey() []byte {
	key := make([]byte, 32)
	rand.Read(key)
	return key
}

// Drafts keep a metric summary for this request only, not a copy of the
// series. The caller checks the capture again after visiting the series.
type draftCapture struct {
	*catalogue.Catalogue
	ctx        context.Context
	generation uint64
	metrics    []draftMetric
	coverage   draftCoverage
	included   float64
}

type draftMetric struct {
	MetricID           uint32
	Name               string
	Type               pipeline.MetricType
	ActiveSeries       int64
	EstimatedDPM       *float64
	HasNativeHistogram bool
}

func readDraftCapture(ctx context.Context, ws *workspace.Workspace, now time.Time) draftCapture {
	cat := ws.Catalogue
	gen := cat.Generation()
	s := cat.Summary(now)
	metrics := cat.Metrics(now)
	view := make([]draftMetric, 0, len(metrics))
	for _, m := range metrics {
		view = append(view, draftMetric{m.MetricID, m.Name, m.Type, m.ActiveSeries, m.EstimatedDPM, m.HasNativeHistogram})
	}
	return draftCapture{
		Catalogue:  cat,
		ctx:        ctx,
		generation: gen,
		metrics:    view,
		coverage:   draftCoverageFor(ws.State(), s),
		included:   ws.IncludedDPM(),
	}
}

func draftCoverageFor(state workspace.State, s catalogue.SummarySnapshot) draftCoverage {
	return draftCoverage{
		Frozen:    state == workspace.StateSnapshot,
		Truncated: s.CapReached || s.Overflow.MetricsOverflowing > 0 || s.OverflowEstimatedSeries > 0,
		CapReason: s.CapReason, CapturedSeries: s.CapturedSeries,
		EstimatedDPM: s.EstimatedDPM, WindowSeconds: s.ActiveWindow.Seconds(),
	}
}

func (c draftCapture) IngestDPM(time.Time) (int64, *float64) {
	return c.coverage.CapturedSeries, c.coverage.EstimatedDPM
}

func (c draftCapture) VisitMetrics(_ time.Time, fn func(uint32, string, pipeline.MetricType, int64, *float64) bool) {
	for _, m := range c.metrics {
		if c.ctx.Err() != nil || !fn(m.MetricID, m.Name, m.Type, m.ActiveSeries, m.EstimatedDPM) {
			return
		}
	}
}

func (c draftCapture) VisitSeries(fn func(uint32, string, []pipeline.LabelPair, []uint32) bool) {
	c.Catalogue.VisitSeries(func(id uint32, name string, labels []pipeline.LabelPair, ids []uint32) bool {
		return c.ctx.Err() == nil && fn(id, name, labels, ids)
	})
}

func (c draftCapture) VisitShards(next func() (int, bool), fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool) {
	c.VisitShardsFiltered(next, nil, nil, fn)
}

func (c draftCapture) VisitShardsFiltered(next func() (int, bool), skipFlat []bool, skipSparse map[uint32]struct{}, fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool) {
	c.Catalogue.VisitShardsFiltered(next, skipFlat, skipSparse, func(shard int, id uint32, name string, labels []pipeline.LabelPair, ids []uint32) bool {
		return c.ctx.Err() == nil && fn(shard, id, name, labels, ids)
	})
}

func (h *Handler) draftID(c draftCapture, req draftRequest, stamp string) (string, error) {
	mac := hmac.New(sha256.New, h.draftKey)
	// Use the same clock instant for later pages and exports. The MAC covers
	// all metric inputs, including type and DPM changes without a series-set
	// change. A restart invalidates IDs rather than reusing a generation.
	enc := json.NewEncoder(mac)
	if err := enc.Encode(struct {
		Stamp      string
		Generation uint64
		Coverage   draftCoverage
		Included   float64
		Request    draftRequest
	}{stamp, c.generation, c.coverage, c.included, req}); err != nil {
		return "", err
	}
	// Stream metric rows into the MAC rather than encoding the whole metric
	// catalogue into a single temporary JSON buffer.
	for i := range c.metrics {
		if err := enc.Encode(&c.metrics[i]); err != nil {
			return "", err
		}
	}
	return stamp + "." + hex.EncodeToString(mac.Sum(nil)), nil
}

func draftEnded(w http.ResponseWriter, ctx context.Context) bool {
	if ctx.Err() == nil {
		return false
	}
	writeError(w, http.StatusServiceUnavailable, "unavailable", "request ended before the draft could be returned")
	return true
}

func writeStaleDraft(w http.ResponseWriter) {
	writeError(w, http.StatusConflict, "stale_preview", "draft or capture no longer matches; preview again")
}

type draftRun struct {
	ws       *workspace.Workspace
	req      draftRequest
	capture  draftCapture
	compiled *rules.CompiledRuleSet
	now      time.Time
	stamp    string
	id       string
}

func (h *Handler) startDraft(w http.ResponseWriter, r *http.Request, requireID bool) (draftRun, func(), bool) {
	ws, ok := h.authenticate(w, r)
	if !ok || !requireJSONContentType(w, r) || draftEnded(w, r.Context()) {
		return draftRun{}, nil, false
	}

	var req draftRequest
	if !decodeStrictJSON(w, http.MaxBytesReader(w, r.Body, config.MaxRulesBodyBytes), &req) {
		return draftRun{}, nil, false
	}
	compiled, err := rules.Compile(req.RuleSet)
	if err != nil {
		var valErr *rules.ValidationError
		if errors.As(err, &valErr) {
			writeValidationError(w, convertFieldErrors(valErr.Errors))
		} else {
			writeError(w, http.StatusBadRequest, "invalid_request", "could not compile draft rules")
		}
		return draftRun{}, nil, false
	}

	if req.AggregationRuleSet != nil {
		if errs := rules.Validate(*req.AggregationRuleSet); len(errs) != 0 {
			fields := convertFieldErrors(errs)
			for i := range fields {
				fields[i].Field = "aggregation_ruleset." + fields[i].Field
			}
			writeValidationError(w, fields)
			return draftRun{}, nil, false
		}
	}

	provided := r.URL.Query().Get("preview_id")
	now := h.now()
	stamp := strconv.FormatInt(now.UnixNano(), 10)
	if required := provided != "" || requireID; required {
		t, digest, found := strings.Cut(provided, ".")
		ns, err := strconv.ParseInt(t, 10, 64)
		if !found || err != nil || len(digest) != sha256.Size*2 {
			writeStaleDraft(w)
			return draftRun{}, nil, false
		}
		now, stamp = time.Unix(0, ns), t
	}

	release, err := ws.AcquireDryRun(r.Context())
	if err != nil {
		draftEnded(w, r.Context())
		return draftRun{}, nil, false
	}
	if draftEnded(w, r.Context()) {
		release()
		return draftRun{}, nil, false
	}
	if ws.State() == workspace.StateImporting {
		writeStaleDraft(w)
		release()
		return draftRun{}, nil, false
	}
	capture := readDraftCapture(r.Context(), ws, now)
	id, err := h.draftID(capture, req, stamp)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "could not identify draft")
		release()
		return draftRun{}, nil, false
	}
	if (provided != "" && !hmac.Equal([]byte(id), []byte(provided))) || capture.Generation() != capture.generation {
		writeStaleDraft(w)
		release()
		return draftRun{}, nil, false
	}
	return draftRun{ws: ws, req: req, capture: capture, compiled: compiled, now: now, stamp: stamp, id: id}, release, true
}

func (h *Handler) finishDraft(w http.ResponseWriter, run draftRun) bool {
	ctx := run.capture.ctx
	if draftEnded(w, ctx) {
		return false
	}
	check := readDraftCapture(ctx, run.ws, run.now)
	id, err := h.draftID(check, run.req, run.stamp)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "could not identify draft")
		return false
	}
	if id != run.id || check.Generation() != check.generation || run.ws.State() == workspace.StateImporting {
		writeStaleDraft(w)
		return false
	}
	return !draftEnded(w, ctx)
}

func (h *Handler) draftPrediction(w http.ResponseWriter, run draftRun) (rules.Prediction, bool) {
	pred := rules.PredictCompiled(run.capture, run.compiled, 0, run.capture.included, run.now, h.observer)
	if draftEnded(w, run.capture.ctx) {
		return rules.Prediction{}, false
	}
	if pred.BeforeSeries != run.capture.coverage.CapturedSeries || run.capture.Generation() != run.capture.generation {
		writeStaleDraft(w)
		return rules.Prediction{}, false
	}
	return pred, true
}

func (h *Handler) routeRulesPreview(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	page, limit, ok := parsePagination(w, r.URL.Query())
	if !ok {
		return
	}
	run, release, ok := h.startDraft(w, r, page > 1)
	if !ok {
		return
	}
	defer release()

	pred, ok := h.draftPrediction(w, run)
	if !ok {
		return
	}
	_, report, am, stages := run.adaptive(pred)
	if !h.finishDraft(w, run) {
		return
	}

	rows := make([]rules.MetricPrediction, 0, len(pred.Metrics))
	for _, m := range pred.Metrics {
		rows = append(rows, m)
	}
	slices.SortFunc(rows, func(a, b rules.MetricPrediction) int {
		if c := cmp.Compare(a.MetricName, b.MetricName); c != 0 {
			return c
		}
		return cmp.Compare(a.MetricID, b.MetricID)
	})
	writeJSON(w, http.StatusOK, draftPreviewResponse{
		PreviewID: run.id, Coverage: run.capture.coverage,
		Prediction: toPredictionSummary(pred, am), Expressibility: report, Pipeline: stages,
		Partial:                    run.capture.coverage.Truncated || partialAdaptive(report) || stages != nil && stages.PostAggregation == nil,
		ClearedNameWarnings:        pred.ClearedNameWarnings,
		CollisionWarningsTruncated: pred.CollisionMetricCount > len(pred.CollisionWarnings),
		Metrics:                    paginateSlice(rows, page, limit), Page: page, Limit: limit, Total: len(rows),
	})
}

func partialAdaptive(report emit.ExpressibilityReport) bool {
	return slices.ContainsFunc(report.Items, func(item emit.RuleExpressibility) bool { return item.Status != "exact" })
}

func (h *Handler) routeDraftEmit(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	target := r.PathValue("target")
	if target != "alloy" && target != "adaptive-metrics" && target != "terraform" {
		h.routeNotFound(w, r)
		return
	}
	run, release, ok := h.startDraft(w, r, true)
	if !ok {
		return
	}
	defer release()

	resp := draftEmitResponse{PreviewID: run.id, Coverage: run.capture.coverage}
	q := r.URL.Query()
	var err error
	switch target {
	case "alloy":
		fleet, ok := parseOptionalBool(w, q, "fleet_pipeline")
		if !ok {
			return
		}
		content, emitErr := emit.EmitAlloy(run.req.RuleSet, emit.AlloyOptions{
			ComponentLabel: q.Get("component_label"), ForwardTo: q.Get("forward_to"),
			FleetPipeline: fleet, PipelineName: q.Get("pipeline_name"), Matchers: q["matcher"],
		})
		resp.Content, err = &content, emitErr
	case "adaptive-metrics", "terraform":
		var opts emit.TerraformOptions
		if target == "terraform" {
			provider, ok := parseOptionalBool(w, q, "include_provider")
			if !ok {
				return
			}
			opts, err = emit.ValidateTerraformOptions(emit.TerraformOptions{Segment: q.Get("segment"), IncludeProvider: provider})
			if err != nil {
				writeError(w, http.StatusBadRequest, "invalid_request", "invalid terraform emit options")
				return
			}
		}
		var pred rules.Prediction
		if run.req.AggregationRuleSet != nil {
			pred, ok = h.draftPrediction(w, run)
			if !ok {
				return
			}
		}
		amRules, report, _, stages := run.adaptive(pred)
		resp.Expressibility = &report
		resp.Partial = run.capture.coverage.Truncated || partialAdaptive(report)
		if stages != nil {
			resp.WithheldReasons = stages.WithheldReasons
			resp.Partial = resp.Partial || stages.PostAggregation == nil
		}
		if target == "terraform" {
			content, emitErr := emit.EmitTerraform(amRules, opts)
			resp.Content, err = &content, emitErr
		} else {
			resp.Rules = &amRules
		}
	}
	if err != nil {
		if errors.Is(err, emit.ErrInvalidOptions) {
			writeError(w, http.StatusBadRequest, "invalid_request", "invalid emit options")
		} else {
			writeError(w, http.StatusInternalServerError, "internal_error", "could not emit draft")
		}
		return
	}
	if h.finishDraft(w, run) {
		writeJSON(w, http.StatusOK, resp)
	}
}
