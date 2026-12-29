// SPDX-License-Identifier: Apache-2.0

// Package api implements cardiscope's versioned /api/v1/ management JSON HTTP
// endpoints, request limits, and download envelopes.
package api

import (
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"math"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/query"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/scrape"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/workspace"
)

const (
	defaultPage  = 1
	defaultLimit = 50
	maxLimit     = 200
	defaultTopK  = 20
	maxTopK      = 100
)

// ErrorBody carries a fixed machine-readable error code and concise
// content-free human message.
type ErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ErrorResponse is the standard JSON envelope for non-2xx /api/v1/ responses.
type ErrorResponse struct {
	Error ErrorBody `json:"error"`
}

// FieldError describes one field-level validation failure.
type FieldError struct {
	RuleID  string `json:"rule_id,omitempty"`
	Field   string `json:"field"`
	Message string `json:"message"`
}

// ValidationErrorResponse is returned with HTTP 422 on validation failures.
type ValidationErrorResponse struct {
	Error       ErrorBody    `json:"error"`
	FieldErrors []FieldError `json:"field_errors"`
}

// LoginRequest carries the capability token submitted to POST /api/v1/auth/login.
type LoginRequest struct {
	Token string `json:"token"`
}

// AuthMeResponse reports whether auth is enabled and whether the caller may
// use the active scraper.
type AuthMeResponse struct {
	AuthEnabled   bool `json:"auth_enabled"`
	ScrapeEnabled bool `json:"scrape_enabled"`
}

// WorkspaceSummary describes the one workspace's settings and lifecycle.
// Importing and Snapshot are omitted while the workspace is live (#18).
type WorkspaceSummary struct {
	IncludedDPM       float64    `json:"included_dpm"`
	EnforceForwarding bool       `json:"enforce_forwarding"`
	StartedAt         time.Time  `json:"started_at"`
	LastResetAt       *time.Time `json:"last_reset_at"`
	// Importing is true while a snapshot import loads the catalogue.
	Importing bool `json:"importing,omitempty"`
	// Snapshot describes the imported snapshot while the workspace is
	// read-only.
	Snapshot *SnapshotInfo `json:"snapshot,omitempty"`
}

// PatchWorkspaceRequest carries mutable workspace settings for PATCH /api/v1/workspace.
type PatchWorkspaceRequest struct {
	IncludedDPM       *float64 `json:"included_dpm,omitempty"`
	EnforceForwarding *bool    `json:"enforce_forwarding,omitempty"`
}

// ResetResponse confirms POST /api/v1/workspace/reset.
type ResetResponse struct {
	Reset bool `json:"reset"`
}

// ForwardingStatus reports content-free forwarding configuration and workspace
// enforcement status (never exposing target URLs, hostnames, or credentials).
type ForwardingStatus struct {
	Configured bool   `json:"configured"` // true when -forward-url is set on the instance
	Active     bool   `json:"active"`     // true when Configured && workspace enforce_forwarding
	Mode       string `json:"mode"`       // "preview" | "enforce"
	Protocol   string `json:"protocol"`   // "" when !Configured; "auto" | "prw1"
}

// IngestSummary holds workspace ingest and cardinality metrics.
type IngestSummary struct {
	ActiveWindowSeconds       int      `json:"active_window_seconds"`
	CapReached                bool     `json:"cap_reached"`
	CapReason                 string   `json:"cap_reason"`
	CapturedSeries            int64    `json:"captured_series"`
	OverflowEstimatedSeries   int64    `json:"overflow_estimated_series"`
	MetricCount               int      `json:"metric_count"`
	EstimatedDPM              *float64 `json:"estimated_dpm"`
	OutOfOrderSamples         uint64   `json:"out_of_order_samples"`
	DuplicateTimestampSamples uint64   `json:"duplicate_timestamp_samples"`
	DownstreamRejectedBatches uint64   `json:"downstream_rejected_batches"`
	// Overflow says which limits are refusing series and which metrics
	// overflowed (#19). OverflowEstimatedSeries above counts every series not
	// captured, whatever the reason.
	Overflow OverflowSummary `json:"overflow"`
}

// OverflowSummary reports overflow loudly enough for the UI to name the
// metrics that lost series, roughly how many, and the flag that raises the
// limit (#19, docs/design.md Section 14).
type OverflowSummary struct {
	// MetricsOverflowing counts metrics with a series refused within
	// 3 * (active window / 4).
	MetricsOverflowing int `json:"metrics_overflowing"`
	// MetricsEstimated counts the overflowing metrics that hold a sketch slot.
	MetricsEstimated int `json:"metrics_estimated"`
	// CapOverflowing reports whether a workspace limit refused a series within
	// 3 * (active window / 4): it is refusing series now. cap_reached only says
	// one did at some point since the last reset.
	CapOverflowing bool `json:"cap_overflowing"`
	// CapOverflowReason is the reason of the latest workspace-limit refusal,
	// "" when none since the last reset.
	CapOverflowReason string `json:"cap_overflow_reason"`
	// MaxSeriesPerMetric is the effective per-metric cap in series; it equals
	// -max-series when the per-metric cap is off.
	MaxSeriesPerMetric int64 `json:"max_series_per_metric"`
	// Top lists at most five overflowing metrics, estimated ones first by
	// estimate; never null.
	Top []OverflowMetric `json:"top"`
	// Limits has one entry for every overflow reason.
	Limits map[string]OverflowLimit `json:"limits"`
}

// OverflowMetric is one overflowing metric in OverflowSummary.Top.
type OverflowMetric struct {
	MetricID       uint64 `json:"metric_id"`
	Name           string `json:"name"`
	CapturedSeries int64  `json:"captured_series"`
	// EstimatedSeries estimates the series not captured within the active
	// window; null when the metric holds no sketch slot or its slot has not
	// seen a refused series yet.
	EstimatedSeries *int64 `json:"estimated_series"`
	// EstimatePartial marks EstimatedSeries as a lower bound (or not yet
	// available): the metric overflowed before it got its slot.
	EstimatePartial bool `json:"estimate_partial"`
	// Reason is the reason of the metric's latest refused series.
	Reason string `json:"reason"`
}

// OverflowLimit names the setting behind one overflow reason, so the UI can
// say which flag to raise or that the limit cannot be raised.
type OverflowLimit struct {
	Flag     string `json:"flag"`     // "" for fixed internal limits
	Env      string `json:"env"`      // "" for fixed internal limits
	Value    int64  `json:"value"`    // current setting (percent or series); 0 for fixed limits
	Max      int64  `json:"max"`      // the flag's upper bound; 0 for fixed limits
	Raisable bool   `json:"raisable"` // Flag != "" and Value < Max
}

// SummaryResponse is returned by GET /api/v1/summary.
type SummaryResponse struct {
	Workspace  WorkspaceSummary  `json:"workspace"`
	Ingest     IngestSummary     `json:"ingest"`
	Prediction PredictionSummary `json:"prediction"`
	History    history.Status    `json:"history"`
	Forwarding ForwardingStatus  `json:"forwarding"`
}

// MetricRow represents one metric in the paginated catalogue table.
type MetricRow struct {
	MetricID                  uint64                   `json:"metric_id"`
	Name                      string                   `json:"name"`
	Type                      string                   `json:"type"`
	Help                      string                   `json:"help"`
	Unit                      string                   `json:"unit"`
	ActiveSeries              int64                    `json:"active_series"`
	PercentOfTotal            float64                  `json:"percent_of_total"`
	EstimatedDPM              *float64                 `json:"estimated_dpm"`
	AfterSeries               int64                    `json:"after_series"`
	RuleOutcome               string                   `json:"rule_outcome"`
	AffectingRules            []rules.AffectingRuleRef `json:"affecting_rules"`
	HasNativeHistogram        bool                     `json:"has_native_histogram"`
	OutOfOrderSamples         uint64                   `json:"out_of_order_samples"`
	DuplicateTimestampSamples uint64                   `json:"duplicate_timestamp_samples"`
	OverflowSamples           uint64                   `json:"overflow_samples"`
	// Overflowing reports a series of this metric refused within
	// 3 * (active window / 4).
	Overflowing bool `json:"overflowing"`
	// OverflowEstimatedSeries estimates the series not captured; null when
	// the metric holds no sketch slot.
	OverflowEstimatedSeries *int64 `json:"overflow_estimated_series"`
	OverflowEstimatePartial bool   `json:"overflow_estimate_partial"`
	// OverflowReason is the latest refusal's reason; "" when not overflowing.
	OverflowReason string `json:"overflow_reason"`
}

// MetricsResponse is returned by GET /api/v1/metrics.
type MetricsResponse struct {
	Total int         `json:"total"`
	Page  int         `json:"page"`
	Limit int         `json:"limit"`
	Items []MetricRow `json:"items"`
}

// TopValue pairs a raw label value with its active series count.
type TopValue struct {
	Value       string `json:"value"`
	SeriesCount int64  `json:"series_count"`
}

// MetricLabelStat reports a metric label's distinct cardinality, top-K values,
// and remaining captured series of that metric after appending a drop for it.
type MetricLabelStat struct {
	LabelID         uint64     `json:"label_id"`
	Name            string     `json:"name"`
	DistinctValues  int        `json:"distinct_values"`
	TopValues       []TopValue `json:"top_values"`
	SeriesAfterDrop int64      `json:"series_after_drop"`
}

// MetricDetailResponse is returned by GET /api/v1/metrics/{metric_id}.
type MetricDetailResponse struct {
	Metric MetricRow         `json:"metric"`
	Labels []MetricLabelStat `json:"labels"`
}

// LabelRow summarises one cross-metric label in GET /api/v1/labels.
type LabelRow struct {
	LabelID        uint64 `json:"label_id"`
	Name           string `json:"name"`
	DistinctValues int    `json:"distinct_values"`
	MetricCount    int    `json:"metric_count"`
}

// LabelsResponse is returned by GET /api/v1/labels.
type LabelsResponse struct {
	Total int        `json:"total"`
	Page  int        `json:"page"`
	Limit int        `json:"limit"`
	Items []LabelRow `json:"items"`
}

// LabelDetailResponse is returned by GET /api/v1/labels/{label_id}.
type LabelDetailResponse struct {
	Label     LabelRow   `json:"label"`
	TopValues []TopValue `json:"top_values"`
	Metrics   []string   `json:"metrics"`
	MetricIDs []uint64   `json:"metric_ids"` // indexed in the same order as Metrics
}

// CollisionWarning reports a content-free post-rule series collapse warning.
type CollisionWarning struct {
	Metric        string   `json:"metric"`
	DroppedLabels []string `json:"dropped_labels"`
	SeriesCount   int64    `json:"series_count"`
}

// PredictionSummary carries rule-prediction totals and cost-shape projections.
type PredictionSummary struct {
	RulesRevision       uint64             `json:"rules_revision"`
	BeforeSeries        int64              `json:"before_series"`
	DroppedSeries       int64              `json:"dropped_series"`
	CollapsedSeries     int64              `json:"collapsed_series"`
	AfterSeries         int64              `json:"after_series"`
	ReductionPercent    float64            `json:"reduction_percent"`
	BeforeBillableEquiv float64            `json:"before_billable_series_equiv"`
	AlloyProjectedDPM   *float64           `json:"alloy_projected_dpm"`
	AlloyBillableEquiv  float64            `json:"alloy_billable_series_equiv"`
	AMProjectedSeries   *int64             `json:"am_projected_series"`
	AMProjectedDPM      *float64           `json:"am_projected_dpm"`
	AMBillableEquiv     *float64           `json:"am_billable_series_equiv"`
	DroppedByRule       map[string]int64   `json:"dropped_by_rule"`
	CollapsedByRule     map[string]int64   `json:"collapsed_by_rule"`
	MutatedByRule       map[string]int64   `json:"mutated_by_rule"`
	CollisionWarnings   []CollisionWarning `json:"collision_warnings"`
}

// RulesResponse is returned by GET /api/v1/rules.
type RulesResponse struct {
	RuleSet  rules.RuleSet `json:"ruleset"`
	Revision uint64        `json:"revision"`
}

// RulesPutResponse is returned by PUT /api/v1/rules.
type RulesPutResponse struct {
	RuleSet    rules.RuleSet     `json:"ruleset"`
	Revision   uint64            `json:"revision"`
	Prediction PredictionSummary `json:"prediction"`
}

// RulesValidateResponse is returned by POST /api/v1/rules/validate.
type RulesValidateResponse struct {
	Valid       bool               `json:"valid"`
	FieldErrors []FieldError       `json:"field_errors"`
	Prediction  *PredictionSummary `json:"prediction,omitempty"`
}

// AlloyEmitResponse wraps formatted Alloy configuration returned by GET .../emit/alloy.
type AlloyEmitResponse struct {
	Content string `json:"content"`
}

// RelabelYAMLEmitResponse wraps the Prometheus relabel YAML returned by GET /api/v1/emit/relabel-yaml.
type RelabelYAMLEmitResponse struct {
	Content string `json:"content"`
}

// OTelEmitResponse is returned by GET /api/v1/emit/otel.
type OTelEmitResponse struct {
	Content        string                    `json:"content"`
	ProcessorNames []string                  `json:"processor_names"`
	Expressibility emit.ExpressibilityReport `json:"expressibility"`
}

// TerraformEmitResponse is returned by GET /api/v1/emit/terraform.
type TerraformEmitResponse struct {
	Content        string                    `json:"content"`
	Expressibility emit.ExpressibilityReport `json:"expressibility"`
}

// ExpositionIngestResponse is returned by POST /api/v1/ingest/exposition.
type ExpositionIngestResponse struct {
	SeriesIngested                   int    `json:"series_ingested"`
	MetricsUpdated                   int    `json:"metrics_updated"`
	HistorySamplesDroppedOutOfWindow uint64 `json:"history_samples_dropped_out_of_window"`
}

// AdaptiveMetricsEmitResponse is returned by GET /api/v1/emit/adaptive-metrics.
type AdaptiveMetricsEmitResponse struct {
	Rules          []emit.AggregationRule    `json:"rules"`
	Expressibility emit.ExpressibilityReport `json:"expressibility"`
}

// SummaryEmitResponse is returned by GET /api/v1/emit/summary.
type SummaryEmitResponse struct {
	Markdown string `json:"markdown"`
}

// Options configures the management JSON API Handler.
type Options struct {
	Workspace     *workspace.Workspace
	History       *history.Manager
	Query         *query.Engine
	Scraper       *scrape.Manager
	Limiter       *ingest.Limiter
	Pipeline      *pipeline.Pipeline
	Readiness     *selfobs.Readiness
	Observer      selfobs.Observer
	Logger        *slog.Logger
	Now           func() time.Time
	RetainSamples bool
	Forwarding    ForwardingStatus
	// MaxSeries is the -max-series value the workspace was started with. The
	// overflow limits table reports it so the UI can name the flag to raise;
	// 0 means config.DefaultMaxSeries.
	MaxSeries int
	// SnapshotMaxBytes is the -snapshot-max-bytes value the workspace was
	// started with. 0 falls back to Workspace.SnapshotMaxBytes() or
	// config.DefaultSnapshotMaxBytes.
	SnapshotMaxBytes int64
}

// Handler serves all /api/v1/ management JSON endpoints (excluding /api/v1/write).
type Handler struct {
	ws            *workspace.Workspace
	history       *history.Manager
	query         *query.Engine
	scraper       *scrape.Manager
	limiter       *ingest.Limiter
	pipeline      *pipeline.Pipeline
	readiness     *selfobs.Readiness
	observer      selfobs.Observer
	logger        *slog.Logger
	now           func() time.Time
	retainSamples bool
	forwarding    ForwardingStatus
	maxBatchBytes int64
	limits        map[string]OverflowLimit
	mux           *http.ServeMux
	draftKey      []byte

	snapshotObserver selfobs.SnapshotObserver
	snapshotSem      *limit.CountSemaphore
	snap             snapshotLimits
}

// NewHandler constructs a Handler for the /api/v1/ management API.
func NewHandler(opts Options) *Handler {
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	limiter := opts.Limiter
	if limiter == nil {
		limiter = ingest.NewLimiter()
	}
	pipe := opts.Pipeline
	if pipe == nil {
		pipe = &pipeline.Pipeline{
			Mode:      pipeline.ModePredictOnly,
			Evaluator: pipeline.NopEvaluator{},
			Forwarder: pipeline.NopForwarder{},
		}
	}
	readiness := opts.Readiness
	if readiness == nil {
		readiness = selfobs.NewReadiness()
	}
	observer := opts.Observer
	if observer == nil {
		observer = selfobs.NopObserver{}
	}
	queryEng := opts.Query
	if queryEng == nil {
		var qObs selfobs.QueryObserver
		if qo, ok := observer.(selfobs.QueryObserver); ok {
			qObs = qo
		}
		queryEng = query.NewEngine(qObs)
	}

	snapObs, ok := observer.(selfobs.SnapshotObserver)
	if !ok {
		snapObs = selfobs.NopSnapshotObserver{}
	}

	fwdCfg := opts.Forwarding
	if !fwdCfg.Configured {
		fwdCfg = ForwardingStatus{
			Configured: false,
			Active:     false,
			Mode:       "preview",
			Protocol:   "",
		}
	} else {
		if fwdCfg.Protocol == "" {
			fwdCfg.Protocol = config.DefaultForwardProtocol
		}
		if fwdCfg.Mode == "" {
			fwdCfg.Mode = "preview"
		}
	}

	perMetricPercent := 0
	if opts.Workspace != nil {
		perMetricPercent = opts.Workspace.MaxSeriesPerMetricPercent()
	}

	snapshotMaxBytes := opts.SnapshotMaxBytes
	if snapshotMaxBytes <= 0 && opts.Workspace != nil {
		snapshotMaxBytes = opts.Workspace.SnapshotMaxBytes()
	}
	if snapshotMaxBytes <= 0 {
		snapshotMaxBytes = config.DefaultSnapshotMaxBytes
	}
	snapLimits := defaultSnapshotLimits()
	snapLimits.maxDecompressed = snapshotMaxBytes

	h := &Handler{
		ws:            opts.Workspace,
		history:       opts.History,
		query:         queryEng,
		scraper:       opts.Scraper,
		limiter:       limiter,
		pipeline:      pipe,
		readiness:     readiness,
		observer:      observer,
		logger:        logger,
		now:           nowFn,
		retainSamples: opts.RetainSamples,
		forwarding:    fwdCfg,
		maxBatchBytes: config.MaxBatchBytes,
		limits:        overflowLimits(opts.MaxSeries, perMetricPercent, snapshotMaxBytes),
		mux:           http.NewServeMux(),
		draftKey:      newDraftKey(),

		snapshotObserver: snapObs,
		snapshotSem:      newSnapshotSemaphore(),
		snap:             snapLimits,
	}

	h.mux.HandleFunc("/api/v1/auth/me", h.routeAuthMe)
	h.mux.HandleFunc("/api/v1/auth/login", h.routeAuthLogin)
	h.mux.HandleFunc("/api/v1/auth/logout", h.routeAuthLogout)
	h.mux.HandleFunc("/api/v1/workspace", h.routeWorkspace)
	h.mux.HandleFunc("/api/v1/workspace/reset", h.routeReset)
	h.mux.HandleFunc(routeSnapshotExport, h.routeSnapshotExport)
	h.mux.HandleFunc(routeSnapshotImport, h.routeSnapshotImport)
	h.mux.HandleFunc("/api/v1/ingest/exposition", h.routeIngestExposition)
	h.mux.HandleFunc("/api/v1/scrape", h.routeScrapeOnce)
	h.mux.HandleFunc("/api/v1/scrape/targets", h.routeScrapeTargets)
	h.mux.HandleFunc("/api/v1/scrape/targets/{target_id}", h.routeScrapeTargetByID)
	h.mux.HandleFunc("/api/v1/summary", h.routeSummary)
	h.mux.HandleFunc("/api/v1/metrics", h.routeMetrics)
	h.mux.HandleFunc("/api/v1/metrics/{metric_id}", h.routeMetricDetail)
	h.mux.HandleFunc("/api/v1/labels", h.routeLabels)
	h.mux.HandleFunc("/api/v1/labels/values", h.routeScopedValues)
	h.mux.HandleFunc("/api/v1/labels/{label_id}", h.routeLabelDetail)
	h.mux.HandleFunc("/api/v1/rules", h.routeRules)
	h.mux.HandleFunc("/api/v1/rules/validate", h.routeRulesValidate)
	h.mux.HandleFunc("/api/v1/rules/trace", h.routeRulesTrace)
	h.mux.HandleFunc("/api/v1/rules/scoped-values", h.routeScopedValueRules)
	h.mux.HandleFunc("/api/v1/rules/preview", h.routeRulesPreview)
	h.mux.HandleFunc("/api/v1/rules/preview/emit/{target}", h.routeDraftEmit)
	h.mux.HandleFunc("/api/v1/emit/alloy", h.routeEmitAlloy)
	h.mux.HandleFunc("/api/v1/emit/relabel-yaml", h.routeEmitRelabelYAML)
	h.mux.HandleFunc("/api/v1/emit/otel", h.routeEmitOTel)
	h.mux.HandleFunc("/api/v1/emit/adaptive-metrics", h.routeEmitAdaptiveMetrics)
	h.mux.HandleFunc("/api/v1/emit/terraform", h.routeEmitTerraform)
	h.mux.HandleFunc("/api/v1/emit/summary", h.routeEmitSummary)
	h.mux.HandleFunc("/api/v1/history/series", h.routeHistorySeries)
	h.mux.HandleFunc("/api/v1/prom/api/v1/query", h.routePromQuery)
	h.mux.HandleFunc("/api/v1/prom/api/v1/query_range", h.routePromQueryRange)
	h.mux.HandleFunc("/api/v1/prom/api/v1/series", h.routePromSeries)
	h.mux.HandleFunc("/api/v1/prom/api/v1/labels", h.routePromLabels)
	h.mux.HandleFunc("/api/v1/prom/api/v1/label/{name}/values", h.routePromLabelValues)
	h.mux.HandleFunc("/api/v1/prom/api/v1/query_exemplars", h.routePromQueryExemplars)
	h.mux.HandleFunc("/api/v1/prom/api/v1/metadata", h.routePromMetadata)
	h.mux.HandleFunc("/api/v1/prom", h.routePromNotFound)
	h.mux.HandleFunc("/api/v1/prom/", h.routePromNotFound)
	h.mux.HandleFunc("/", h.routeNotFound)

	return h
}

// ServeHTTP dispatches /api/v1/ management API requests with Cache-Control:
// no-store so one-time tokens, login cookies, and authenticated reads are never
// cached by browsers or intermediate proxies.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) routeNotFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "not_found", "endpoint not found")
}

func (h *Handler) routeAuthMe(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	if h.ws == nil || !h.ws.AuthEnabled() {
		writeJSON(w, http.StatusOK, AuthMeResponse{
			AuthEnabled:   false,
			ScrapeEnabled: h.scraper != nil,
		})
		return
	}
	if _, ok := h.ws.AuthenticateRequest(r); !ok {
		writeError(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
		return
	}
	writeJSON(w, http.StatusOK, AuthMeResponse{
		AuthEnabled:   true,
		ScrapeEnabled: h.scraper != nil,
	})
}

func (h *Handler) routeAuthLogin(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if h.ws == nil || !h.ws.AuthEnabled() {
		writeError(w, http.StatusBadRequest, "invalid_request", "authentication is disabled")
		return
	}
	if !h.ws.AllowLogin() {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "rate_limited", "too many login attempts")
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.MaxLoginBodyBytes)
	var req LoginRequest
	if !decodeStrictJSON(w, r.Body, &req) {
		return
	}

	_, cookie, err := h.ws.Login(req.Token)
	if err != nil {
		switch {
		case errors.Is(err, workspace.ErrAuthDisabled):
			writeError(w, http.StatusBadRequest, "invalid_request", "authentication is disabled")
		case errors.Is(err, workspace.ErrInvalidCredentials):
			writeError(w, http.StatusUnauthorized, "unauthenticated", "invalid token")
		default:
			h.logger.Error("login failed")
			writeError(w, http.StatusInternalServerError, "internal_error", "authentication failed")
		}
		return
	}

	http.SetCookie(w, cookie)
	writeJSON(w, http.StatusOK, AuthMeResponse{
		AuthEnabled:   true,
		ScrapeEnabled: h.scraper != nil,
	})
}

func (h *Handler) routeAuthLogout(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if h.ws != nil && h.ws.AuthEnabled() {
		if _, ok := h.ws.AuthenticateRequest(r); !ok {
			writeError(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
			return
		}
	}
	if h.ws != nil {
		http.SetCookie(w, h.ws.Logout(r))
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) routeWorkspace(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPatch) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.MaxWorkspaceBodyBytes)
	var req PatchWorkspaceRequest
	if !decodeStrictJSON(w, r.Body, &req) {
		return
	}

	// Validate every field before applying any mutation so a failing PATCH
	// never partially updates workspace settings.
	if req.EnforceForwarding != nil && *req.EnforceForwarding && !h.forwarding.Configured {
		writeValidationError(w, []FieldError{{
			Field:   "enforce_forwarding",
			Message: "forwarding is not configured on this instance",
		}})
		return
	}
	apply := func() error {
		if req.IncludedDPM != nil {
			if err := ws.SetIncludedDPM(*req.IncludedDPM); err != nil {
				return err
			}
		}
		if req.EnforceForwarding != nil {
			ws.SetEnforceForwarding(*req.EnforceForwarding)
		}
		return nil
	}
	var err error
	if req.EnforceForwarding != nil && *req.EnforceForwarding {
		// Forwarding cannot be turned on while the workspace is importing or
		// holds a snapshot (#18); WhileLive applies the change only while live.
		err = ws.WhileLive(apply)
	} else {
		err = apply()
	}
	if err != nil {
		switch {
		case errors.Is(err, workspace.ErrReadOnly):
			writeError(w, http.StatusConflict, "conflict", msgReadOnly)
		case errors.Is(err, workspace.ErrInvalidIncludedDPM):
			writeValidationError(w, []FieldError{{
				Field:   "included_dpm",
				Message: workspace.ErrInvalidIncludedDPM.Error(),
			}})
		default:
			h.logger.Error("failed to update workspace included_dpm")
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to update workspace")
		}
		return
	}

	writeJSON(w, http.StatusOK, buildWorkspaceSummary(ws))
}

func (h *Handler) routeReset(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	if err := ws.Reset(); err != nil {
		// The only refusal: an import owns the catalogue (#18).
		writeError(w, http.StatusConflict, "conflict", msgImporting)
		return
	}
	writeJSON(w, http.StatusOK, ResetResponse{Reset: true})
}

func (h *Handler) routeSummary(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	now := h.now()
	catSnap := ws.Catalogue.Summary(now)
	pred := ws.Predict(now)
	_, _, amProj := ws.AdaptiveMetrics(now)

	fwdStatus := ForwardingStatus{
		Configured: h.forwarding.Configured,
		Protocol:   h.forwarding.Protocol,
		Mode:       "preview",
	}
	if fwdStatus.Configured && ws.EnforceForwarding() {
		fwdStatus.Active = true
		fwdStatus.Mode = "enforce"
	}

	writeJSON(w, http.StatusOK, SummaryResponse{
		Workspace: buildWorkspaceSummary(ws),
		Ingest: IngestSummary{
			ActiveWindowSeconds:       int(catSnap.ActiveWindow / time.Second),
			CapReached:                catSnap.CapReached,
			CapReason:                 catSnap.CapReason,
			CapturedSeries:            catSnap.CapturedSeries,
			OverflowEstimatedSeries:   catSnap.OverflowEstimatedSeries,
			MetricCount:               catSnap.MetricCount,
			EstimatedDPM:              catSnap.EstimatedDPM,
			OutOfOrderSamples:         catSnap.OutOfOrderSamples,
			DuplicateTimestampSamples: catSnap.DuplicateTimestampSamples,
			DownstreamRejectedBatches: catSnap.DownstreamRejectedBatches,
			Overflow:                  h.buildOverflowSummary(catSnap.Overflow),
		},
		Prediction: toPredictionSummary(pred, &amProj),
		History:    h.history.Status(now),
		Forwarding: fwdStatus,
	})
}

func (h *Handler) routeMetrics(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	q := r.URL.Query()
	querySubstr := strings.ToLower(q.Get("q"))
	typeFilter := q.Get("type")
	if typeFilter != "" && !isValidMetricTypeFilter(typeFilter) {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid type filter")
		return
	}

	outcomeFilter := q.Get("outcome")
	switch outcomeFilter {
	case "", "all":
		outcomeFilter = ""
	case rules.RuleOutcomeKept, rules.RuleOutcomeCollapsed, rules.RuleOutcomeDropped:
	default:
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid outcome filter")
		return
	}

	var overflowOnly bool
	switch q.Get("overflow") {
	case "", "all":
	case "only":
		overflowOnly = true
	default:
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid overflow filter")
		return
	}

	sortBy := q.Get("sort")
	if sortBy == "" {
		sortBy = "series_desc"
	}
	switch sortBy {
	case "series_desc", "series_asc", "name_asc", "dpm_desc", "overflow_desc":
	default:
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid sort parameter")
		return
	}

	page, limit, ok := parsePagination(w, q)
	if !ok {
		return
	}

	now := h.now()
	// Snapshot metrics before Predict so Predict's catalogue generation is at
	// least as recent as the metrics snapshot.
	snaps := ws.Catalogue.Metrics(now)
	pred := ws.Predict(now)

	var totalSeries int64
	for i := range snaps {
		totalSeries += snaps[i].ActiveSeries
	}

	filtered := make([]MetricRow, 0, len(snaps))
	for i := range snaps {
		m := &snaps[i]
		mType := m.Type.String()
		if typeFilter != "" && mType != typeFilter {
			continue
		}
		if querySubstr != "" && !strings.Contains(strings.ToLower(m.Name), querySubstr) {
			continue
		}
		mp, hasPred := pred.Metrics[m.MetricID]
		row := buildMetricRow(*m, totalSeries, mp, hasPred)
		if outcomeFilter != "" && row.RuleOutcome != outcomeFilter {
			continue
		}
		if overflowOnly && !row.Overflowing {
			continue
		}
		filtered = append(filtered, row)
	}

	sortMetricRows(filtered, sortBy)

	total := len(filtered)
	items := paginateSlice(filtered, page, limit)
	writeJSON(w, http.StatusOK, MetricsResponse{
		Total: total,
		Page:  page,
		Limit: limit,
		Items: items,
	})
}

func (h *Handler) routeMetricDetail(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	metricID, status, errCode, errMsg := parseOpaqueID(r.PathValue("metric_id"), "metric_id")
	if status != 0 {
		writeError(w, status, errCode, errMsg)
		return
	}

	topK, ok := parseTopK(w, r.URL.Query())
	if !ok {
		return
	}

	// MetricDetail scans series label values and previewMetricLabelDrops builds
	// per-series label-drop projections; share the workspace's
	// max_concurrent_dry_runs slots so concurrent detail scans bound peak heap
	// and wait or exit on context cancellation.
	ctx := r.Context()
	release, err := ws.AcquireDryRun(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "unavailable", "request ended while waiting for a dry-run slot")
		return
	}
	defer release()
	if ctx.Err() != nil {
		writeError(w, http.StatusServiceUnavailable, "unavailable", "request ended before metric detail could be returned")
		return
	}

	now := h.now()
	detail, found := ws.Catalogue.MetricDetail(metricID, topK, now)
	if !found {
		writeError(w, http.StatusNotFound, "not_found", "metric not found")
		return
	}

	catSnap := ws.Catalogue.Summary(now)
	pred := ws.Predict(now)
	compiled, revision := ws.CompiledRules()
	if pred.RulesRevision != revision {
		// A concurrent save landed between snapshots. Use one rule revision
		// for both the metric row and the per-label preview.
		pred = rules.PredictCompiled(ws.Catalogue, compiled, revision, ws.IncludedDPM(), now, nil)
	}
	denom := max(catSnap.CapturedSeries, detail.Metric.ActiveSeries)

	labels := make([]MetricLabelStat, 0, len(detail.Labels))
	for _, ls := range detail.Labels {
		labels = append(labels, MetricLabelStat{
			LabelID:        uint64(ls.LabelID),
			Name:           ls.Name,
			DistinctValues: ls.DistinctValues,
			TopValues:      convertTopValues(ls.TopValues),
		})
	}
	previewMetricLabelDrops(ctx, ws.Catalogue, compiled, detail.Metric, labels)
	if ctx.Err() != nil {
		writeError(w, http.StatusServiceUnavailable, "unavailable", "request ended before metric detail could be returned")
		return
	}

	mp, hasPred := pred.Metrics[detail.Metric.MetricID]
	writeJSON(w, http.StatusOK, MetricDetailResponse{
		Metric: buildMetricRow(detail.Metric, denom, mp, hasPred),
		Labels: labels,
	})
}

func (h *Handler) routeLabels(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	q := r.URL.Query()
	querySubstr := strings.ToLower(q.Get("q"))
	sortBy := q.Get("sort")
	if sortBy == "" {
		sortBy = "values_desc"
	}
	switch sortBy {
	case "values_desc", "metrics_desc", "name_asc":
	default:
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid sort parameter")
		return
	}

	page, limit, ok := parsePagination(w, q)
	if !ok {
		return
	}

	all := ws.Catalogue.LabelList(h.now())
	filtered := make([]LabelRow, 0, len(all))
	for _, ls := range all {
		if querySubstr != "" && !strings.Contains(strings.ToLower(ls.Name), querySubstr) {
			continue
		}
		filtered = append(filtered, LabelRow{
			LabelID:        uint64(ls.LabelID),
			Name:           ls.Name,
			DistinctValues: ls.DistinctValues,
			MetricCount:    ls.MetricCount,
		})
	}

	sortLabelRows(filtered, sortBy)

	total := len(filtered)
	items := paginateSlice(filtered, page, limit)
	writeJSON(w, http.StatusOK, LabelsResponse{
		Total: total,
		Page:  page,
		Limit: limit,
		Items: items,
	})
}

func (h *Handler) routeLabelDetail(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	labelID, status, errCode, errMsg := parseOpaqueID(r.PathValue("label_id"), "label_id")
	if status != 0 {
		writeError(w, status, errCode, errMsg)
		return
	}

	topK, ok := parseTopK(w, r.URL.Query())
	if !ok {
		return
	}

	detail, found := ws.Catalogue.LabelDetail(labelID, topK)
	if !found {
		writeError(w, http.StatusNotFound, "not_found", "label not found")
		return
	}

	metricIDs := make([]uint64, len(detail.MetricIDs))
	for i, id := range detail.MetricIDs {
		metricIDs[i] = uint64(id)
	}

	writeJSON(w, http.StatusOK, LabelDetailResponse{
		Label: LabelRow{
			LabelID:        uint64(detail.Label.LabelID),
			Name:           detail.Label.Name,
			DistinctValues: detail.Label.DistinctValues,
			MetricCount:    detail.Label.MetricCount,
		},
		TopValues: convertTopValues(detail.TopValues),
		Metrics:   detail.Metrics,
		MetricIDs: metricIDs,
	})
}

func (h *Handler) routeRules(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.handleGetRules(w, r)
	case http.MethodPut:
		h.handlePutRules(w, r)
	default:
		w.Header().Set("Allow", http.MethodGet+", "+http.MethodPut)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (h *Handler) handleGetRules(w http.ResponseWriter, r *http.Request) {
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	download, ok := parseOptionalBool(w, r.URL.Query(), "download")
	if !ok {
		return
	}

	rs, rev := ws.Rules()
	if rs.Rules == nil {
		rs.Rules = []rules.Rule{}
	}
	w.Header().Set("ETag", formatRulesETag(rev))

	if download {
		ts := h.now().UTC()
		rs.ExportedAt = &ts
		data, err := json.MarshalIndent(rs, "", "  ")
		if err != nil {
			h.logger.Error("failed to marshal rules download")
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to encode rules")
			return
		}
		data = append(data, '\n')
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="cardiscope-rules.v1.json"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}

	writeJSON(w, http.StatusOK, RulesResponse{
		RuleSet:  rs,
		Revision: rev,
	})
}

func (h *Handler) handlePutRules(w http.ResponseWriter, r *http.Request) {
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	expectedRevs, missing, validSyntax := parseIfMatchRevisions(r.Header.Values("If-Match"))
	if missing {
		writeError(w, http.StatusPreconditionRequired, "precondition_required", "If-Match header is required")
		return
	}
	if !validSyntax || !slices.Contains(expectedRevs, ws.RulesRevision()) {
		writeError(w, http.StatusPreconditionFailed, "precondition_failed", "rules revision does not match If-Match")
		return
	}

	if !requireJSONContentType(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.MaxRulesBodyBytes)
	rs, err := rules.DecodeRuleSetJSON(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds size limit")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid ruleset JSON")
		return
	}

	now := h.now()
	stored, rev, pred, err := ws.SetRulesIfMatch(rs, expectedRevs, now)
	if err != nil {
		if errors.Is(err, workspace.ErrRulesPreconditionFailed) {
			writeError(w, http.StatusPreconditionFailed, "precondition_failed", "rules revision does not match If-Match")
			return
		}
		var valErr *rules.ValidationError
		if errors.As(err, &valErr) {
			writeValidationError(w, convertFieldErrors(valErr.Errors))
			return
		}
		h.logger.Error("failed to save workspace rules")
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to store ruleset")
		return
	}

	_, _, amProj := ws.AdaptiveMetrics(now)
	w.Header().Set("ETag", formatRulesETag(rev))
	writeJSON(w, http.StatusOK, RulesPutResponse{
		RuleSet:    stored,
		Revision:   rev,
		Prediction: toPredictionSummary(pred, &amProj),
	})
}

func formatRulesETag(rev uint64) string {
	return `"` + strconv.FormatUint(rev, 10) + `"`
}

// parseIfMatchRevisions parses RFC 9110 If-Match entity-tags using strong
// comparison against uint64 rule revisions. Missing or blank headers report
// missing=true (428); wildcard "*", malformed headers, and weak ETags are
// rejected or yield no matching revision (412) so every PUT proves it holds an
// exact revision ETag.
func parseIfMatchRevisions(values []string) (revs []uint64, missing, validSyntax bool) {
	hasNonEmpty := false
	for _, raw := range values {
		if strings.TrimSpace(raw) != "" {
			hasNonEmpty = true
			break
		}
	}
	if !hasNonEmpty {
		return nil, true, false
	}

	for _, raw := range values {
		if strings.TrimSpace(raw) == "" {
			return nil, false, false
		}
		items, ok := splitIfMatchItems(raw)
		if !ok || len(items) == 0 {
			return nil, false, false
		}
		for _, item := range items {
			if item == "*" {
				return nil, false, false
			}
			weak := false
			tag := item
			if strings.HasPrefix(tag, "W/") {
				weak = true
				tag = tag[2:]
			}
			if len(tag) < 2 || tag[0] != '"' || tag[len(tag)-1] != '"' {
				return nil, false, false
			}
			opaque := tag[1 : len(tag)-1]
			for i := 0; i < len(opaque); i++ {
				b := opaque[i]
				if b != 0x21 && (b < 0x23 || b > 0x7E) && b < 0x80 {
					return nil, false, false
				}
			}
			if weak {
				continue
			}
			rev, err := strconv.ParseUint(opaque, 10, 64)
			if err == nil && strconv.FormatUint(rev, 10) == opaque {
				revs = append(revs, rev)
			}
		}
	}
	return revs, false, true
}

func splitIfMatchItems(raw string) ([]string, bool) {
	var items []string
	start := 0
	inQuote := false
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case '"':
			inQuote = !inQuote
		case ',':
			if !inQuote {
				part := strings.TrimSpace(raw[start:i])
				if part == "" {
					return nil, false
				}
				items = append(items, part)
				start = i + 1
			}
		}
	}
	if inQuote {
		return nil, false
	}
	last := strings.TrimSpace(raw[start:])
	if last == "" {
		return nil, false
	}
	items = append(items, last)
	return items, true
}

func (h *Handler) routeRulesValidate(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.MaxRulesBodyBytes)
	rs, err := rules.DecodeRuleSetJSON(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds size limit")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid ruleset JSON")
		return
	}

	// Each dry run is a full prediction pass plus an Adaptive Metrics pass;
	// at most config.MaxConcurrentDryRuns run at once and the rest wait.
	release, err := ws.AcquireDryRun(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "unavailable", "request ended while waiting for a dry-run slot")
		return
	}
	defer release()

	now := h.now()
	fieldErrs, pred := ws.ValidateRules(rs, now)
	if len(fieldErrs) > 0 {
		writeJSON(w, http.StatusOK, RulesValidateResponse{
			Valid:       false,
			FieldErrors: convertFieldErrors(fieldErrs),
		})
		return
	}

	_, _, amProj := emit.EmitAdaptiveMetrics(rs, ws.Catalogue, ws.IncludedDPM(), now)
	ps := toPredictionSummary(*pred, &amProj)
	writeJSON(w, http.StatusOK, RulesValidateResponse{
		Valid:       true,
		FieldErrors: []FieldError{},
		Prediction:  &ps,
	})
}

func (h *Handler) routeRulesTrace(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok || !requireJSONContentType(w, r) {
		return
	}
	var req struct {
		Labels map[string]string `json:"labels"`
	}
	if !decodeStrictJSON(w, http.MaxBytesReader(w, r.Body, config.MaxRulesBodyBytes), &req) {
		return
	}
	if req.Labels[rules.MetricNameLabel] == "" || len(req.Labels) > config.MaxLabelsPerSeries {
		writeError(w, http.StatusBadRequest, "invalid_request", "expected one original series label set with a metric name")
		return
	}
	labels := make([]pipeline.LabelPair, 0, len(req.Labels))
	for name, value := range req.Labels {
		if name == "" || len(name) > config.MaxLabelNameBytes || len(value) > config.MaxLabelValueBytes {
			writeError(w, http.StatusBadRequest, "invalid_request", "label name or value does not meet the series limits")
			return
		}
		labels = append(labels, pipeline.LabelPair{Name: name, Value: value})
	}
	if !ws.Catalogue.HasSeries(labels) {
		writeError(w, http.StatusNotFound, "not_found", "original series not found in the active catalogue")
		return
	}
	compiled, revision := ws.CompiledRules()
	trace, ok := compiled.Trace(labels)
	if !ok {
		writeError(w, http.StatusUnprocessableEntity, "trace_limit_exceeded", "series trace exceeds the size limit")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, struct {
		RulesRevision uint64 `json:"rules_revision"`
		rules.RelabelTrace
	}{RulesRevision: revision, RelabelTrace: trace})
}

func (h *Handler) routeEmitAlloy(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	q := r.URL.Query()
	fleetPipeline, ok := parseOptionalBool(w, q, "fleet_pipeline")
	if !ok {
		return
	}
	download, ok := parseOptionalBool(w, q, "download")
	if !ok {
		return
	}

	opts := emit.AlloyOptions{
		ComponentLabel: q.Get("component_label"),
		ForwardTo:      q.Get("forward_to"),
		FleetPipeline:  fleetPipeline,
		PipelineName:   q.Get("pipeline_name"),
	}
	if q.Has("matcher") {
		opts.Matchers = q["matcher"]
	}

	rs, _ := ws.Rules()
	content, err := emit.EmitAlloy(rs, opts)
	if err != nil {
		if errors.Is(err, emit.ErrInvalidOptions) {
			writeError(w, http.StatusBadRequest, "invalid_request", "invalid alloy emit options")
			return
		}
		h.logger.Error("failed to emit alloy configuration")
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to emit alloy configuration")
		return
	}

	if download {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="relabel.alloy"`)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		http.ServeContent(w, r, "relabel.alloy", time.Time{}, strings.NewReader(content))
		return
	}

	writeJSON(w, http.StatusOK, AlloyEmitResponse{Content: content})
}

func (h *Handler) routeEmitRelabelYAML(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	download, ok := parseOptionalBool(w, r.URL.Query(), "download")
	if !ok {
		return
	}

	rs, _ := ws.Rules()
	content, err := emit.EmitRelabelYAML(rs)
	if err != nil {
		h.logger.Error("failed to emit relabel YAML")
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to emit relabel YAML")
		return
	}

	if download {
		const filename = "relabel-configs.yaml"
		w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		http.ServeContent(w, r, filename, time.Time{}, strings.NewReader(content))
		return
	}

	writeJSON(w, http.StatusOK, RelabelYAMLEmitResponse{Content: content})
}

func (h *Handler) routeEmitOTel(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	q := r.URL.Query()
	download, ok := parseOptionalBool(w, q, "download")
	if !ok {
		return
	}

	opts := emit.OTelOptions{
		ProcessorName: q.Get("processor_name"),
	}
	rs, _ := ws.Rules()
	res, err := emit.EmitOTel(rs, opts)
	if err != nil {
		if errors.Is(err, emit.ErrInvalidOptions) {
			writeError(w, http.StatusBadRequest, "invalid_request", "invalid otel emit options")
			return
		}
		h.logger.Error("failed to emit otel configuration")
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to emit otel configuration")
		return
	}
	if res.ProcessorNames == nil {
		res.ProcessorNames = []string{}
	}
	if res.Expressibility.Items == nil {
		res.Expressibility.Items = []emit.RuleExpressibility{}
	}

	if download {
		w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="otel-collector-processors.yaml"`)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		http.ServeContent(w, r, "otel-collector-processors.yaml", time.Time{}, strings.NewReader(res.Content))
		return
	}

	writeJSON(w, http.StatusOK, OTelEmitResponse{
		Content:        res.Content,
		ProcessorNames: res.ProcessorNames,
		Expressibility: res.Expressibility,
	})
}

func (h *Handler) routeEmitTerraform(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}

	q := r.URL.Query()
	includeProvider, ok := parseOptionalBool(w, q, "include_provider")
	if !ok {
		return
	}
	download, ok := parseOptionalBool(w, q, "download")
	if !ok {
		return
	}

	opts, err := emit.ValidateTerraformOptions(emit.TerraformOptions{
		Segment:         q.Get("segment"),
		IncludeProvider: includeProvider,
	})
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid terraform emit options")
		return
	}

	amRules, report, _ := ws.AdaptiveMetrics(h.now())
	content, err := emit.EmitTerraform(amRules, opts)
	if err != nil {
		if errors.Is(err, emit.ErrInvalidOptions) {
			writeError(w, http.StatusBadRequest, "invalid_request", "invalid terraform emit options")
			return
		}
		h.logger.Error("failed to emit terraform configuration")
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to emit terraform configuration")
		return
	}
	if report.Items == nil {
		report.Items = []emit.RuleExpressibility{}
	}

	if download {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="adaptive-metrics.tf"`)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		http.ServeContent(w, r, "adaptive-metrics.tf", time.Time{}, strings.NewReader(content))
		return
	}

	writeJSON(w, http.StatusOK, TerraformEmitResponse{
		Content:        content,
		Expressibility: report,
	})
}

func (h *Handler) routeIngestExposition(w http.ResponseWriter, r *http.Request) {
	start := h.now()
	observe := func(status int) {
		h.observer.ObserveIngestRequest("exposition", status, h.now().Sub(start))
	}

	if !requireMethod(w, r, http.MethodPost) {
		observe(http.StatusMethodNotAllowed)
		return
	}
	if h.readiness.IsDraining() {
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, "draining", "service unavailable: shutting down")
		observe(http.StatusServiceUnavailable)
		return
	}

	ws, ok := h.authenticate(w, r)
	if !ok {
		observe(http.StatusUnauthorized)
		return
	}
	// An early answer with no decode work; the recorder checks again (#18).
	if ws.State() != workspace.StateLive {
		writeError(w, http.StatusConflict, "conflict", msgReadOnly)
		observe(http.StatusConflict)
		return
	}

	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	if ct == "" {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be text/plain or application/openmetrics-text")
		observe(http.StatusUnsupportedMediaType)
		return
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil || (mediaType != "text/plain" && mediaType != "application/openmetrics-text") {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be text/plain or application/openmetrics-text")
		observe(http.StatusUnsupportedMediaType)
		return
	}

	if r.ContentLength > config.MaxRequestBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds size limit")
		observe(http.StatusRequestEntityTooLarge)
		return
	}

	if err := h.limiter.Inflight.Acquire(r.Context(), h.limiter.WaitTimeout); err != nil {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "rate_limited", "too many requests")
		observe(http.StatusTooManyRequests)
		return
	}
	defer h.limiter.Inflight.Release()

	var poolBHeld int64
	defer func() {
		if poolBHeld > 0 {
			h.limiter.PoolB.Release(poolBHeld)
		}
	}()

	now := h.now()
	batch, status, errCode, errMsg := h.parseExpositionRequest(r, ct, now, &poolBHeld)
	if status != 0 {
		if status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		writeError(w, status, errCode, errMsg)
		observe(status)
		return
	}

	batch.ReceivedAt = now.UTC()

	recRes, procErr := h.pipeline.ProcessWithRecorder(r.Context(), batch, ws.Recorder())
	if errors.Is(procErr, workspace.ErrReadOnly) {
		writeError(w, http.StatusConflict, "conflict", msgReadOnly)
		observe(http.StatusConflict)
		return
	}
	if procErr != nil {
		h.logger.Error("exposition pipeline processing failed")
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to record exposition batch")
		observe(http.StatusInternalServerError)
		return
	}
	h.observer.ObserveIngestCounts("exposition", recRes.SamplesRecorded, recRes.HistogramsRecorded)
	observe(http.StatusOK)

	seriesIngested := len(batch.Series)
	metricsUpdated := countDistinctBatchMetrics(batch)
	if recRes.HasAdmissions {
		seriesIngested = recRes.SeriesAdmitted
		metricsUpdated = recRes.MetricsUpdated
	}

	writeJSON(w, http.StatusOK, ExpositionIngestResponse{
		SeriesIngested:                   seriesIngested,
		MetricsUpdated:                   metricsUpdated,
		HistorySamplesDroppedOutOfWindow: recRes.HistorySamplesDroppedOutOfWindow,
	})
}

func (h *Handler) parseExpositionRequest(
	r *http.Request,
	contentType string,
	now time.Time,
	poolBHeld *int64,
) (*pipeline.Batch, int, string, string) {
	batch, heldB, err := ingest.ReadAndParseExposition(
		r.Context(),
		r.Body,
		contentType,
		h.limiter.PoolA,
		h.limiter.PoolB,
		h.limiter.WaitTimeout,
		config.MaxRequestBytes,
		now,
		ingest.DecodeOptions{
			RetainSamples: h.retainSamples,
			MaxBatchBytes: h.maxBatchBytes,
		},
	)
	if err != nil {
		switch {
		case errors.Is(err, ingest.ErrUnsupportedMediaType):
			return nil, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be text/plain or application/openmetrics-text"
		case errors.Is(err, ingest.ErrBodyTooLarge):
			return nil, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds size limit"
		case errors.Is(err, ingest.ErrBatchTooLarge):
			return nil, http.StatusRequestEntityTooLarge, "payload_too_large", "decoded batch exceeds size limit"
		case errors.Is(err, ingest.ErrBodyReadFailed):
			return nil, http.StatusBadRequest, "invalid_request", "failed to read request body"
		case errors.Is(err, limit.ErrPoolExhausted), errors.Is(err, limit.ErrPoolLimitExceeded):
			return nil, http.StatusTooManyRequests, "rate_limited", "too many requests"
		default:
			var expErr *ingest.ExpositionParseError
			if errors.As(err, &expErr) {
				return nil, http.StatusBadRequest, "invalid_request", expErr.Error()
			}
			return nil, http.StatusTooManyRequests, "rate_limited", "too many requests"
		}
	}
	*poolBHeld = heldB
	return batch, 0, "", ""
}

func countDistinctBatchMetrics(batch *pipeline.Batch) int {
	if batch == nil {
		return 0
	}
	seen := make(map[string]struct{})
	for i := range batch.Series {
		for _, lp := range batch.Series[i].Labels {
			if lp.Name == "__name__" && lp.Value != "" {
				seen[lp.Value] = struct{}{}
				break
			}
		}
	}
	if len(seen) == 0 {
		for i := range batch.Metadata {
			if batch.Metadata[i].FamilyName != "" {
				seen[batch.Metadata[i].FamilyName] = struct{}{}
			}
		}
	}
	return len(seen)
}

func (h *Handler) routeEmitAdaptiveMetrics(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	download, ok := parseOptionalBool(w, r.URL.Query(), "download")
	if !ok {
		return
	}

	amRules, report, _ := ws.AdaptiveMetrics(h.now())
	if amRules == nil {
		amRules = []emit.AggregationRule{}
	}
	if report.Items == nil {
		report.Items = []emit.RuleExpressibility{}
	}

	if download {
		data, err := json.MarshalIndent(amRules, "", "  ")
		if err != nil {
			h.logger.Error("failed to marshal adaptive metrics download")
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to encode adaptive metrics rules")
			return
		}
		data = append(data, '\n')
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="adaptive-metrics-rules.json"`)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}

	writeJSON(w, http.StatusOK, AdaptiveMetricsEmitResponse{
		Rules:          amRules,
		Expressibility: report,
	})
}

func (h *Handler) routeEmitSummary(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	download, ok := parseOptionalBool(w, r.URL.Query(), "download")
	if !ok {
		return
	}

	now := h.now()
	catSnap := ws.Catalogue.Summary(now)
	snaps := ws.Catalogue.Metrics(now)
	pred := ws.Predict(now)
	amRules, report, amProj := ws.AdaptiveMetrics(now)
	rs, _ := ws.Rules()

	alloy, err := emit.EmitAlloy(rs, emit.AlloyOptions{})
	if err != nil {
		h.logger.Error("failed to emit alloy for summary")
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to render summary")
		return
	}

	var totalSeries int64
	for i := range snaps {
		totalSeries += snaps[i].ActiveSeries
	}
	rows := make([]MetricRow, 0, len(snaps))
	for i := range snaps {
		mp, hasPred := pred.Metrics[snaps[i].MetricID]
		rows = append(rows, buildMetricRow(snaps[i], totalSeries, mp, hasPred))
	}
	sortMetricRows(rows, "series_desc")
	if len(rows) > 20 {
		rows = rows[:20]
	}

	topRows := make([]emit.SummaryMetricRow, 0, len(rows))
	for i := range rows {
		topRows = append(topRows, emit.SummaryMetricRow{
			Name:           rows[i].Name,
			Type:           rows[i].Type,
			ActiveSeries:   rows[i].ActiveSeries,
			AfterSeries:    rows[i].AfterSeries,
			PercentOfTotal: rows[i].PercentOfTotal,
			EstimatedDPM:   rows[i].EstimatedDPM,
		})
	}

	md := emit.EmitSummary(emit.SummaryInput{
		GeneratedAt:             now.UTC(),
		ActiveWindow:            catSnap.ActiveWindow,
		IncludedDPM:             ws.IncludedDPM(),
		CapturedSeries:          catSnap.CapturedSeries,
		OverflowEstimatedSeries: catSnap.OverflowEstimatedSeries,
		CapReached:              catSnap.CapReached,
		CapReason:               catSnap.CapReason,
		MetricCount:             catSnap.MetricCount,
		BaselineSeries:          pred.BeforeSeries,
		BaselineDPM:             catSnap.EstimatedDPM,
		BaselineBillableEquiv:   pred.BeforeBillableEquiv,
		AlloyAfterSeries:        pred.AfterSeries,
		AlloyReductionPercent:   pred.ReductionPercent,
		AlloyProjectedDPM:       pred.AlloyProjectedDPM,
		AlloyBillableEquiv:      pred.AlloyBillableEquiv,
		AMProjection:            amProj,
		TopMetrics:              topRows,
		OverflowMetrics:         summaryOverflowMetrics(catSnap.Overflow.Top),
		MetricsOverflowing:      catSnap.Overflow.MetricsOverflowing,
		CollisionWarnings:       pred.CollisionWarnings,
		Expressibility:          report,
	}, rs, alloy, amRules)

	if download {
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="cardiscope-summary.md"`)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		http.ServeContent(w, r, "cardiscope-summary.md", time.Time{}, strings.NewReader(md))
		return
	}

	writeJSON(w, http.StatusOK, SummaryEmitResponse{Markdown: md})
}

func summaryOverflowMetrics(top []catalogue.OverflowMetricSnapshot) []emit.SummaryOverflowMetric {
	out := make([]emit.SummaryOverflowMetric, 0, len(top))
	for _, m := range top {
		out = append(out, emit.SummaryOverflowMetric{
			Name:            m.Name,
			Reason:          m.Reason,
			CapturedSeries:  m.CapturedSeries,
			EstimatedSeries: m.EstimatedSeries,
			EstimatePartial: m.EstimatePartial,
		})
	}
	return out
}

// authenticate returns the workspace when r is authenticated (or auth is
// disabled) and writes 401 otherwise. Every authenticated caller can do
// everything the API offers.
func (h *Handler) authenticate(w http.ResponseWriter, r *http.Request) (*workspace.Workspace, bool) {
	ws, _, ok := h.authenticatePrincipal(w, r)
	return ws, ok
}

func (h *Handler) authenticatePrincipal(w http.ResponseWriter, r *http.Request) (*workspace.Workspace, workspace.Principal, bool) {
	if h.ws == nil {
		writeError(w, http.StatusNotFound, "not_found", "workspace unavailable")
		return nil, workspace.Principal{}, false
	}
	p, ok := h.ws.AuthenticateRequest(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
		return nil, workspace.Principal{}, false
	}
	return h.ws, p, true
}

func requireMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method != method {
		w.Header().Set("Allow", method)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return false
	}
	return true
}

func requireJSONContentType(w http.ResponseWriter, r *http.Request) bool {
	raw := strings.TrimSpace(r.Header.Get("Content-Type"))
	if raw == "" {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return false
	}
	mediaType, _, err := mime.ParseMediaType(raw)
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return false
	}
	return true
}

func decodeStrictJSON(w http.ResponseWriter, body io.Reader, dst any) bool {
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds size limit")
			return false
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid JSON request body")
		return false
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds size limit")
			return false
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid JSON request body")
		return false
	}
	return true
}

func parseOpaqueID(raw, name string) (uint32, int, string, string) {
	id64, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || id64 == 0 {
		return 0, http.StatusBadRequest, "invalid_request", "invalid " + name
	}
	if id64 > math.MaxUint32 {
		return 0, http.StatusNotFound, "not_found", name + " not found"
	}
	return uint32(id64), 0, "", ""
}

func parsePagination(w http.ResponseWriter, q map[string][]string) (int, int, bool) {
	page := defaultPage
	if vals := q["page"]; len(vals) > 0 && vals[0] != "" {
		p, err := strconv.Atoi(vals[0])
		if err != nil || p < 1 {
			writeError(w, http.StatusBadRequest, "invalid_request", "page must be an integer >= 1")
			return 0, 0, false
		}
		page = p
	}

	limit := defaultLimit
	if vals := q["limit"]; len(vals) > 0 && vals[0] != "" {
		l, err := strconv.Atoi(vals[0])
		if err != nil || l < 1 || l > maxLimit {
			writeError(w, http.StatusBadRequest, "invalid_request", "limit must be an integer between 1 and 200")
			return 0, 0, false
		}
		limit = l
	}
	return page, limit, true
}

func parseTopK(w http.ResponseWriter, q map[string][]string) (int, bool) {
	topK := defaultTopK
	if vals := q["top_k"]; len(vals) > 0 && vals[0] != "" {
		k, err := strconv.Atoi(vals[0])
		if err != nil || k < 1 || k > maxTopK {
			writeError(w, http.StatusBadRequest, "invalid_request", "top_k must be an integer between 1 and 100")
			return 0, false
		}
		topK = k
	}
	return topK, true
}

func parseOptionalBool(w http.ResponseWriter, q map[string][]string, name string) (bool, bool) {
	vals := q[name]
	if len(vals) == 0 || vals[0] == "" {
		return false, true
	}
	v, err := strconv.ParseBool(vals[0])
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid "+name+" parameter")
		return false, false
	}
	return v, true
}

func isValidMetricTypeFilter(t string) bool {
	switch t {
	case "unknown", "counter", "gauge", "histogram", "gauge_histogram", "summary", "info", "stateset":
		return true
	default:
		return false
	}
}

func buildWorkspaceSummary(ws *workspace.Workspace) WorkspaceSummary {
	sum := WorkspaceSummary{
		IncludedDPM:       ws.IncludedDPM(),
		EnforceForwarding: ws.EnforceForwarding(),
		StartedAt:         ws.StartedAt,
		LastResetAt:       ws.LastResetAt(),
		Importing:         ws.State() == workspace.StateImporting,
	}
	if info := ws.Snapshot(); info != nil {
		sum.Snapshot = &SnapshotInfo{
			CapturedAt:    info.CapturedAt,
			ExportedAt:    info.ExportedAt,
			ImportedAt:    info.ImportedAt,
			SourceVersion: info.SourceVersion,
			FormatVersion: info.FormatVersion,
		}
	}
	return sum
}

func buildMetricRow(m catalogue.MetricSnapshot, totalSeries int64, mp rules.MetricPrediction, hasPred bool) MetricRow {
	var pct float64
	if totalSeries > 0 {
		pct = float64(m.ActiveSeries) / float64(totalSeries) * 100.0
	}
	var afterSeries int64
	ruleOutcome := rules.RuleOutcomeKept
	affectingRules := []rules.AffectingRuleRef{}
	if hasPred {
		afterSeries = mp.AfterSeries
		if mp.RuleOutcome != "" {
			ruleOutcome = mp.RuleOutcome
		}
		if len(mp.AffectingRules) > 0 {
			affectingRules = mp.AffectingRules
		}
	}
	return MetricRow{
		MetricID:                  uint64(m.MetricID),
		Name:                      m.Name,
		Type:                      m.Type.String(),
		Help:                      m.Help,
		Unit:                      m.Unit,
		ActiveSeries:              m.ActiveSeries,
		PercentOfTotal:            pct,
		EstimatedDPM:              m.EstimatedDPM,
		AfterSeries:               afterSeries,
		RuleOutcome:               ruleOutcome,
		AffectingRules:            affectingRules,
		HasNativeHistogram:        m.HasNativeHistogram,
		OutOfOrderSamples:         m.OutOfOrderSamples,
		DuplicateTimestampSamples: m.DuplicateTimestampSamples,
		OverflowSamples:           m.OverflowSamples,
		Overflowing:               m.Overflowing,
		OverflowEstimatedSeries:   m.OverflowEstimatedSeries,
		OverflowEstimatePartial:   m.OverflowEstimatePartial,
		OverflowReason:            m.OverflowReason,
	}
}

// maxSeriesPerMetricPercent is the upper bound of
// -max-series-per-metric-percent; 100 turns the per-metric cap off.
const maxSeriesPerMetricPercent = config.MaxMaxSeriesPerMetricPercent

// overflowLimits is the fixed table that maps each overflow reason and
// configurable size limit to the setting that raises it (docs/design.md
// Section 14, API).
func overflowLimits(maxSeries, perMetricPercent int, snapshotMaxBytes int64) map[string]OverflowLimit {
	if maxSeries <= 0 {
		maxSeries = config.DefaultMaxSeries
	}
	if perMetricPercent <= 0 || perMetricPercent > maxSeriesPerMetricPercent {
		perMetricPercent = maxSeriesPerMetricPercent
	}
	if snapshotMaxBytes <= 0 {
		snapshotMaxBytes = config.DefaultSnapshotMaxBytes
	}
	series := OverflowLimit{
		Flag:     "-max-series",
		Env:      "CARDISCOPE_MAX_SERIES",
		Value:    int64(maxSeries),
		Max:      config.MaxMaxSeries,
		Raisable: maxSeries < config.MaxMaxSeries,
	}
	return map[string]OverflowLimit{
		"metric_series_limit": {
			Flag:     "-max-series-per-metric-percent",
			Env:      "CARDISCOPE_MAX_SERIES_PER_METRIC_PERCENT",
			Value:    int64(perMetricPercent),
			Max:      maxSeriesPerMetricPercent,
			Raisable: perMetricPercent < maxSeriesPerMetricPercent,
		},
		"series_limit":     series,
		"label_pair_limit": series, // the label-pair cap is 16 * -max-series
		"label_name_limit": {},
		"string_memory":    {},
		"metric_limit":     {},
		"snapshot_max_bytes": {
			Flag:     "-snapshot-max-bytes",
			Env:      "CARDISCOPE_SNAPSHOT_MAX_BYTES",
			Value:    snapshotMaxBytes,
			Max:      config.MaxSnapshotMaxBytes,
			Raisable: snapshotMaxBytes < config.MaxSnapshotMaxBytes,
		},
	}
}

// buildOverflowSummary converts the catalogue's overflow snapshot and adds
// the limits table.
func (h *Handler) buildOverflowSummary(ov catalogue.OverflowSnapshot) OverflowSummary {
	top := make([]OverflowMetric, 0, len(ov.Top))
	for _, m := range ov.Top {
		top = append(top, OverflowMetric{
			MetricID:        uint64(m.MetricID),
			Name:            m.Name,
			CapturedSeries:  m.CapturedSeries,
			EstimatedSeries: m.EstimatedSeries,
			EstimatePartial: m.EstimatePartial,
			Reason:          m.Reason,
		})
	}
	return OverflowSummary{
		MetricsOverflowing: ov.MetricsOverflowing,
		MetricsEstimated:   ov.MetricsEstimated,
		CapOverflowing:     ov.CapOverflowing,
		CapOverflowReason:  ov.CapOverflowReason,
		MaxSeriesPerMetric: ov.MaxSeriesPerMetric,
		Top:                top,
		Limits:             maps.Clone(h.limits),
	}
}

func sortMetricRows(rows []MetricRow, sortBy string) {
	slices.SortFunc(rows, func(a, b MetricRow) int {
		switch sortBy {
		case "series_asc":
			if c := cmp.Compare(a.ActiveSeries, b.ActiveSeries); c != 0 {
				return c
			}
			return cmp.Compare(a.Name, b.Name)
		case "name_asc":
			if c := cmp.Compare(a.Name, b.Name); c != 0 {
				return c
			}
			return cmp.Compare(a.MetricID, b.MetricID)
		case "overflow_desc":
			if (a.OverflowEstimatedSeries != nil) != (b.OverflowEstimatedSeries != nil) {
				if a.OverflowEstimatedSeries != nil {
					return -1
				}
				return 1
			}
			if a.OverflowEstimatedSeries != nil {
				if c := cmp.Compare(*b.OverflowEstimatedSeries, *a.OverflowEstimatedSeries); c != 0 {
					return c
				}
			}
			if c := cmp.Compare(b.OverflowSamples, a.OverflowSamples); c != 0 {
				return c
			}
			if c := cmp.Compare(a.Name, b.Name); c != 0 {
				return c
			}
			return cmp.Compare(a.MetricID, b.MetricID)
		case "dpm_desc":
			if a.EstimatedDPM != nil && b.EstimatedDPM == nil {
				return -1
			}
			if a.EstimatedDPM == nil && b.EstimatedDPM != nil {
				return 1
			}
			if a.EstimatedDPM != nil && b.EstimatedDPM != nil {
				if c := cmp.Compare(*b.EstimatedDPM, *a.EstimatedDPM); c != 0 {
					return c
				}
			}
			if c := cmp.Compare(b.ActiveSeries, a.ActiveSeries); c != 0 {
				return c
			}
			return cmp.Compare(a.Name, b.Name)
		default: // series_desc
			if c := cmp.Compare(b.ActiveSeries, a.ActiveSeries); c != 0 {
				return c
			}
			return cmp.Compare(a.Name, b.Name)
		}
	})
}

func sortLabelRows(rows []LabelRow, sortBy string) {
	slices.SortFunc(rows, func(a, b LabelRow) int {
		switch sortBy {
		case "metrics_desc":
			if c := cmp.Compare(b.MetricCount, a.MetricCount); c != 0 {
				return c
			}
			if c := cmp.Compare(b.DistinctValues, a.DistinctValues); c != 0 {
				return c
			}
			return cmp.Compare(a.Name, b.Name)
		case "name_asc":
			if c := cmp.Compare(a.Name, b.Name); c != 0 {
				return c
			}
			return cmp.Compare(a.LabelID, b.LabelID)
		default: // values_desc
			if c := cmp.Compare(b.DistinctValues, a.DistinctValues); c != 0 {
				return c
			}
			if c := cmp.Compare(b.MetricCount, a.MetricCount); c != 0 {
				return c
			}
			return cmp.Compare(a.Name, b.Name)
		}
	})
}

func paginateSlice[T any](items []T, page, limit int) []T {
	if len(items) == 0 || page < 1 || limit < 1 {
		return []T{}
	}
	// Guard (page-1)*limit against signed integer overflow before slicing.
	if page-1 > (len(items)-1)/limit {
		return []T{}
	}
	start := (page - 1) * limit
	end := start + min(limit, len(items)-start)
	return items[start:end]
}

func convertTopValues(in []catalogue.ValueCount) []TopValue {
	out := make([]TopValue, 0, len(in))
	for _, vc := range in {
		out = append(out, TopValue{
			Value:       vc.Value,
			SeriesCount: vc.SeriesCount,
		})
	}
	return out
}

func convertFieldErrors(in []rules.FieldError) []FieldError {
	out := make([]FieldError, 0, len(in))
	for _, fe := range in {
		out = append(out, FieldError{
			RuleID:  fe.RuleID,
			Field:   fe.Field,
			Message: fe.Message,
		})
	}
	return out
}

func toPredictionSummary(pred rules.Prediction, amProj *emit.AMProjection) PredictionSummary {
	droppedByRule := pred.DroppedByRule
	if droppedByRule == nil {
		droppedByRule = map[string]int64{}
	}
	collapsedByRule := pred.CollapsedByRule
	if collapsedByRule == nil {
		collapsedByRule = map[string]int64{}
	}
	mutatedByRule := pred.MutatedByRule
	if mutatedByRule == nil {
		mutatedByRule = map[string]int64{}
	}
	warnings := make([]CollisionWarning, 0, len(pred.CollisionWarnings))
	for _, cw := range pred.CollisionWarnings {
		dl := cw.DroppedLabels
		if dl == nil {
			dl = []string{}
		}
		warnings = append(warnings, CollisionWarning{
			Metric:        cw.Metric,
			DroppedLabels: dl,
			SeriesCount:   cw.SeriesCount,
		})
	}

	var (
		amSeries   *int64
		amDPM      *float64
		amBillable *float64
	)
	if amProj != nil {
		s := amProj.ProjectedSeries
		amSeries = &s
		if amProj.ProjectedDPM != nil {
			d := *amProj.ProjectedDPM
			amDPM = &d
		}
		b := amProj.BillableEquiv
		amBillable = &b
	}

	return PredictionSummary{
		RulesRevision:       pred.RulesRevision,
		BeforeSeries:        pred.BeforeSeries,
		DroppedSeries:       pred.DroppedSeries,
		CollapsedSeries:     pred.CollapsedSeries,
		AfterSeries:         pred.AfterSeries,
		ReductionPercent:    pred.ReductionPercent,
		BeforeBillableEquiv: pred.BeforeBillableEquiv,
		AlloyProjectedDPM:   pred.AlloyProjectedDPM,
		AlloyBillableEquiv:  pred.AlloyBillableEquiv,
		AMProjectedSeries:   amSeries,
		AMProjectedDPM:      amDPM,
		AMBillableEquiv:     amBillable,
		DroppedByRule:       droppedByRule,
		CollapsedByRule:     collapsedByRule,
		MutatedByRule:       mutatedByRule,
		CollisionWarnings:   warnings,
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"code":"internal_error","message":"internal encode error"}}`))
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, ErrorResponse{
		Error: ErrorBody{
			Code:    code,
			Message: message,
		},
	})
}

func writeValidationError(w http.ResponseWriter, fieldErrs []FieldError) {
	if fieldErrs == nil {
		fieldErrs = []FieldError{}
	}
	writeJSON(w, http.StatusUnprocessableEntity, ValidationErrorResponse{
		Error: ErrorBody{
			Code:    "validation_failed",
			Message: "validation failed",
		},
		FieldErrors: fieldErrs,
	})
}
