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
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/session"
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

// AuthMeResponse reports the caller's active authentication scope and session.
type AuthMeResponse struct {
	AuthEnabled bool   `json:"auth_enabled"`
	Scope       string `json:"scope"`
	SessionID   string `json:"session_id,omitempty"`
}

// SessionSummary describes a single in-memory session.
type SessionSummary struct {
	ID                string     `json:"id"`
	IncludedDPM       float64    `json:"included_dpm"`
	EnforceForwarding bool       `json:"enforce_forwarding"`
	CreatedAt         time.Time  `json:"created_at"`
	ExpiresAt         *time.Time `json:"expires_at"`
	CapturedSeries    int64      `json:"captured_series"`
	MetricCount       int        `json:"metric_count"`
}

// SessionsResponse wraps the list returned by GET /api/v1/sessions.
type SessionsResponse struct {
	Sessions []SessionSummary `json:"sessions"`
}

// CreateSessionRequest carries inputs for POST /api/v1/sessions.
type CreateSessionRequest struct {
	ID          string   `json:"id"`
	TTLSeconds  *int     `json:"ttl_seconds,omitempty"`
	IncludedDPM *float64 `json:"included_dpm,omitempty"`
}

// CreateSessionResponse returns the created session and its one-time tokens.
type CreateSessionResponse struct {
	Session      SessionSummary `json:"session"`
	IngestToken  string         `json:"ingest_token"`
	SessionToken string         `json:"session_token,omitempty"`
}

// PatchSessionRequest carries mutable session settings for PATCH /api/v1/sessions/{id}.
type PatchSessionRequest struct {
	IncludedDPM       *float64 `json:"included_dpm,omitempty"`
	EnforceForwarding *bool    `json:"enforce_forwarding,omitempty"`
}

// PurgeResponse confirms catalogue purge on POST /api/v1/sessions/{id}/purge.
type PurgeResponse struct {
	Purged bool `json:"purged"`
}

// ForwardingStatus reports content-free forwarding configuration and per-session
// enforcement status (never exposing target URLs, hostnames, or credentials).
type ForwardingStatus struct {
	Configured bool   `json:"configured"` // true when -forward-url is set on the instance
	Active     bool   `json:"active"`     // true when Configured && session enforce_forwarding
	Mode       string `json:"mode"`       // "preview" | "enforce"
	Protocol   string `json:"protocol"`   // "" when !Configured; "auto" | "prw1"
}

// IngestSummary holds session-level ingest and cardinality metrics.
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
}

// SummaryResponse is returned by GET /api/v1/sessions/{id}/summary.
type SummaryResponse struct {
	Session    SessionSummary    `json:"session"`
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
}

// MetricsResponse is returned by GET /api/v1/sessions/{id}/metrics.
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

// MetricLabelStat reports per-label distinct cardinality and top-K values for a metric.
type MetricLabelStat struct {
	LabelID        uint64     `json:"label_id"`
	Name           string     `json:"name"`
	DistinctValues int        `json:"distinct_values"`
	TopValues      []TopValue `json:"top_values"`
}

// MetricDetailResponse is returned by GET /api/v1/sessions/{id}/metrics/{metric_id}.
type MetricDetailResponse struct {
	Metric MetricRow         `json:"metric"`
	Labels []MetricLabelStat `json:"labels"`
}

// LabelRow summarises one cross-metric label in GET /api/v1/sessions/{id}/labels.
type LabelRow struct {
	LabelID        uint64 `json:"label_id"`
	Name           string `json:"name"`
	DistinctValues int    `json:"distinct_values"`
	MetricCount    int    `json:"metric_count"`
}

// LabelsResponse is returned by GET /api/v1/sessions/{id}/labels.
type LabelsResponse struct {
	Total int        `json:"total"`
	Page  int        `json:"page"`
	Limit int        `json:"limit"`
	Items []LabelRow `json:"items"`
}

// LabelDetailResponse is returned by GET /api/v1/sessions/{id}/labels/{label_id}.
type LabelDetailResponse struct {
	Label     LabelRow   `json:"label"`
	TopValues []TopValue `json:"top_values"`
	Metrics   []string   `json:"metrics"`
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
	CollisionWarnings   []CollisionWarning `json:"collision_warnings"`
}

// RulesResponse is returned by GET /api/v1/sessions/{id}/rules.
type RulesResponse struct {
	RuleSet  rules.RuleSet `json:"ruleset"`
	Revision uint64        `json:"revision"`
}

// RulesPutResponse is returned by PUT /api/v1/sessions/{id}/rules.
type RulesPutResponse struct {
	RuleSet    rules.RuleSet     `json:"ruleset"`
	Revision   uint64            `json:"revision"`
	Prediction PredictionSummary `json:"prediction"`
}

// RulesValidateResponse is returned by POST /api/v1/sessions/{id}/rules/validate.
type RulesValidateResponse struct {
	Valid       bool               `json:"valid"`
	FieldErrors []FieldError       `json:"field_errors"`
	Prediction  *PredictionSummary `json:"prediction,omitempty"`
}

// AlloyEmitResponse wraps formatted Alloy configuration returned by GET .../emit/alloy.
type AlloyEmitResponse struct {
	Content string `json:"content"`
}

// OTelEmitResponse is returned by GET /api/v1/sessions/{id}/emit/otel.
type OTelEmitResponse struct {
	Content        string                    `json:"content"`
	ProcessorNames []string                  `json:"processor_names"`
	Expressibility emit.ExpressibilityReport `json:"expressibility"`
}

// TerraformEmitResponse is returned by GET /api/v1/sessions/{id}/emit/terraform.
type TerraformEmitResponse struct {
	Content        string                    `json:"content"`
	Expressibility emit.ExpressibilityReport `json:"expressibility"`
}

// ExpositionIngestResponse is returned by POST /api/v1/sessions/{id}/ingest/exposition.
type ExpositionIngestResponse struct {
	SeriesIngested                   int    `json:"series_ingested"`
	MetricsUpdated                   int    `json:"metrics_updated"`
	HistorySamplesDroppedOutOfWindow uint64 `json:"history_samples_dropped_out_of_window"`
}

// AdaptiveMetricsEmitResponse is returned by GET /api/v1/sessions/{id}/emit/adaptive-metrics.
type AdaptiveMetricsEmitResponse struct {
	Rules          []emit.AggregationRule    `json:"rules"`
	Expressibility emit.ExpressibilityReport `json:"expressibility"`
}

// SummaryEmitResponse is returned by GET /api/v1/sessions/{id}/emit/summary.
type SummaryEmitResponse struct {
	Markdown string `json:"markdown"`
}

// Options configures the management JSON API Handler.
type Options struct {
	Store         *session.Store
	History       *history.Manager
	Query         *query.Engine
	Limiter       *ingest.Limiter
	Pipeline      *pipeline.Pipeline
	Readiness     *selfobs.Readiness
	Observer      selfobs.Observer
	Logger        *slog.Logger
	Now           func() time.Time
	RetainSamples bool
	Forwarding    ForwardingStatus
}

// Handler serves all /api/v1/ management JSON endpoints (excluding /api/v1/write).
type Handler struct {
	store         *session.Store
	history       *history.Manager
	query         *query.Engine
	limiter       *ingest.Limiter
	pipeline      *pipeline.Pipeline
	readiness     *selfobs.Readiness
	observer      selfobs.Observer
	logger        *slog.Logger
	now           func() time.Time
	retainSamples bool
	forwarding    ForwardingStatus
	maxBatchBytes int64
	mux           *http.ServeMux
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

	h := &Handler{
		store:         opts.Store,
		history:       opts.History,
		query:         queryEng,
		limiter:       limiter,
		pipeline:      pipe,
		readiness:     readiness,
		observer:      observer,
		logger:        logger,
		now:           nowFn,
		retainSamples: opts.RetainSamples,
		forwarding:    fwdCfg,
		maxBatchBytes: config.MaxBatchBytes,
		mux:           http.NewServeMux(),
	}

	h.mux.HandleFunc("/api/v1/auth/me", h.routeAuthMe)
	h.mux.HandleFunc("/api/v1/auth/login", h.routeAuthLogin)
	h.mux.HandleFunc("/api/v1/auth/logout", h.routeAuthLogout)
	h.mux.HandleFunc("/api/v1/sessions", h.routeSessions)
	h.mux.HandleFunc("/api/v1/sessions/{id}", h.routeSessionByID)
	h.mux.HandleFunc("/api/v1/sessions/{id}/ingest/exposition", h.routeIngestExposition)
	h.mux.HandleFunc("/api/v1/sessions/{id}/purge", h.routePurge)
	h.mux.HandleFunc("/api/v1/sessions/{id}/summary", h.routeSummary)
	h.mux.HandleFunc("/api/v1/sessions/{id}/metrics", h.routeMetrics)
	h.mux.HandleFunc("/api/v1/sessions/{id}/metrics/{metric_id}", h.routeMetricDetail)
	h.mux.HandleFunc("/api/v1/sessions/{id}/labels", h.routeLabels)
	h.mux.HandleFunc("/api/v1/sessions/{id}/labels/{label_id}", h.routeLabelDetail)
	h.mux.HandleFunc("/api/v1/sessions/{id}/rules", h.routeRules)
	h.mux.HandleFunc("/api/v1/sessions/{id}/rules/validate", h.routeRulesValidate)
	h.mux.HandleFunc("/api/v1/sessions/{id}/emit/alloy", h.routeEmitAlloy)
	h.mux.HandleFunc("/api/v1/sessions/{id}/emit/otel", h.routeEmitOTel)
	h.mux.HandleFunc("/api/v1/sessions/{id}/emit/adaptive-metrics", h.routeEmitAdaptiveMetrics)
	h.mux.HandleFunc("/api/v1/sessions/{id}/emit/terraform", h.routeEmitTerraform)
	h.mux.HandleFunc("/api/v1/sessions/{id}/emit/summary", h.routeEmitSummary)
	h.mux.HandleFunc("/api/v1/sessions/{id}/history/series", h.routeHistorySeries)
	h.mux.HandleFunc("/api/v1/sessions/{id}/prom/api/v1/query", h.routePromQuery)
	h.mux.HandleFunc("/api/v1/sessions/{id}/prom/api/v1/query_range", h.routePromQueryRange)
	h.mux.HandleFunc("/api/v1/sessions/{id}/prom/api/v1/series", h.routePromSeries)
	h.mux.HandleFunc("/api/v1/sessions/{id}/prom/api/v1/labels", h.routePromLabels)
	h.mux.HandleFunc("/api/v1/sessions/{id}/prom/api/v1/label/{name}/values", h.routePromLabelValues)
	h.mux.HandleFunc("/api/v1/sessions/{id}/prom/api/v1/query_exemplars", h.routePromQueryExemplars)
	h.mux.HandleFunc("/api/v1/sessions/{id}/prom/api/v1/metadata", h.routePromMetadata)
	h.mux.HandleFunc("/api/v1/sessions/{id}/prom", h.routePromNotFound)
	h.mux.HandleFunc("/api/v1/sessions/{id}/prom/", h.routePromNotFound)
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
	if h.store == nil || !h.store.AuthEnabled() {
		writeJSON(w, http.StatusOK, AuthMeResponse{
			AuthEnabled: false,
			Scope:       string(session.ScopeLoopback),
			SessionID:   config.DefaultSessionID,
		})
		return
	}
	p, ok := h.store.AuthenticateRequest(r)
	if !ok || (p.Scope != session.ScopeAdmin && p.Scope != session.ScopeSession) {
		writeError(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
		return
	}
	writeJSON(w, http.StatusOK, AuthMeResponse{
		AuthEnabled: true,
		Scope:       string(p.Scope),
		SessionID:   p.SessionID,
	})
}

func (h *Handler) routeAuthLogin(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if h.store == nil || !h.store.AuthEnabled() {
		writeError(w, http.StatusBadRequest, "invalid_request", "authentication is disabled")
		return
	}
	if !h.store.AllowLogin() {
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

	p, cookie, err := h.store.Login(req.Token)
	if err != nil {
		switch {
		case errors.Is(err, session.ErrAuthDisabled):
			writeError(w, http.StatusBadRequest, "invalid_request", "authentication is disabled")
		case errors.Is(err, session.ErrInvalidCredentials):
			writeError(w, http.StatusUnauthorized, "unauthenticated", "invalid token")
		default:
			h.logger.Error("login failed")
			writeError(w, http.StatusInternalServerError, "internal_error", "authentication failed")
		}
		return
	}

	http.SetCookie(w, cookie)
	writeJSON(w, http.StatusOK, AuthMeResponse{
		AuthEnabled: true,
		Scope:       string(p.Scope),
		SessionID:   p.SessionID,
	})
}

func (h *Handler) routeAuthLogout(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if h.store != nil && h.store.AuthEnabled() {
		p, ok := h.store.AuthenticateRequest(r)
		if !ok {
			writeError(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
			return
		}
		if p.Scope != session.ScopeAdmin && p.Scope != session.ScopeSession {
			writeError(w, http.StatusForbidden, "forbidden", "ingest tokens cannot access management routes")
			return
		}
	}
	if h.store != nil {
		http.SetCookie(w, h.store.Logout(r))
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) routeSessions(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.handleListSessions(w, r)
	case http.MethodPost:
		h.handleCreateSession(w, r)
	default:
		w.Header().Set("Allow", http.MethodGet+", "+http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (h *Handler) handleListSessions(w http.ResponseWriter, r *http.Request) {
	if !h.requireAdmin(w, r) {
		return
	}
	now := h.now()
	list := h.store.List()
	out := make([]SessionSummary, 0, len(list))
	for _, sess := range list {
		snap := sess.Catalogue.Summary(now)
		out = append(out, buildSessionSummary(sess, snap.CapturedSeries, snap.MetricCount))
	}
	writeJSON(w, http.StatusOK, SessionsResponse{Sessions: out})
}

func (h *Handler) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	if !h.requireAdmin(w, r) {
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.MaxSessionBodyBytes)
	var req CreateSessionRequest
	if !decodeStrictJSON(w, r.Body, &req) {
		return
	}

	params := session.CreateSessionParams{
		ID:          req.ID,
		IncludedDPM: req.IncludedDPM,
	}
	if req.TTLSeconds != nil {
		sec := *req.TTLSeconds
		var ttl time.Duration
		minSec := int(config.MinSessionTTL / time.Second)
		maxSec := int(config.MaxSessionTTL / time.Second)
		switch {
		case sec < minSec:
			ttl = 0
		case sec > maxSec:
			ttl = config.MaxSessionTTL + time.Second
		default:
			ttl = time.Duration(sec) * time.Second
		}
		params.TTL = &ttl
	}

	created, err := h.store.Create(params)
	if err != nil {
		var valErr *session.ValidationError
		switch {
		case errors.As(err, &valErr):
			writeValidationError(w, convertSessionFieldErrors(valErr.Errors))
		case errors.Is(err, session.ErrSessionExists):
			writeError(w, http.StatusConflict, "conflict", "session already exists")
		case errors.Is(err, session.ErrSessionLimitExceeded):
			writeError(w, http.StatusTooManyRequests, "limit_exceeded", "maximum number of active sessions reached")
		default:
			h.logger.Error("failed to create session")
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to create session")
		}
		return
	}

	writeJSON(w, http.StatusCreated, CreateSessionResponse{
		Session:      buildSessionSummary(created.Session, 0, 0),
		IngestToken:  created.IngestToken,
		SessionToken: created.SessionToken,
	})
}

func (h *Handler) routeSessionByID(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPatch:
		h.handlePatchSession(w, r)
	case http.MethodDelete:
		h.handleDeleteSession(w, r)
	default:
		w.Header().Set("Allow", http.MethodPatch+", "+http.MethodDelete)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (h *Handler) handlePatchSession(w http.ResponseWriter, r *http.Request) {
	sess, scope, ok := h.lookupSessionWithScope(w, r)
	if !ok {
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.MaxSessionBodyBytes)
	var req PatchSessionRequest
	if !decodeStrictJSON(w, r.Body, &req) {
		return
	}

	// Authorise and validate all fields before applying mutations so a failing
	// PATCH never partially updates session settings.
	if req.EnforceForwarding != nil {
		if h.store.AuthEnabled() && scope != session.ScopeAdmin {
			writeError(w, http.StatusForbidden, "forbidden", "admin privileges required to change enforce_forwarding")
			return
		}
		if *req.EnforceForwarding && !h.forwarding.Configured {
			writeValidationError(w, []FieldError{{
				Field:   "enforce_forwarding",
				Message: "forwarding is not configured on this instance",
			}})
			return
		}
	}

	if req.IncludedDPM != nil {
		if err := sess.SetIncludedDPM(*req.IncludedDPM); err != nil {
			if errors.Is(err, session.ErrInvalidIncludedDPM) {
				writeValidationError(w, []FieldError{{
					Field:   "included_dpm",
					Message: session.ErrInvalidIncludedDPM.Error(),
				}})
				return
			}
			h.logger.Error("failed to update session included_dpm", "session_id", sess.ID)
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to update session")
			return
		}
	}
	if req.EnforceForwarding != nil {
		sess.SetEnforceForwarding(*req.EnforceForwarding)
	}

	snap := sess.Catalogue.Summary(h.now())
	writeJSON(w, http.StatusOK, buildSessionSummary(sess, snap.CapturedSeries, snap.MetricCount))
}

func (h *Handler) handleDeleteSession(w http.ResponseWriter, r *http.Request) {
	if !h.requireAdmin(w, r) {
		return
	}
	id := r.PathValue("id")
	if err := h.store.Delete(id); err != nil {
		switch {
		case errors.Is(err, session.ErrCannotDeleteDefault):
			writeError(w, http.StatusConflict, "conflict", "cannot delete default session")
		case errors.Is(err, session.ErrSessionNotFound):
			writeError(w, http.StatusNotFound, "not_found", "session not found")
		default:
			h.logger.Error("failed to delete session", "session_id", id)
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to delete session")
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) routePurge(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	sess, ok := h.lookupSession(w, r)
	if !ok {
		return
	}
	sess.Purge()
	writeJSON(w, http.StatusOK, PurgeResponse{Purged: true})
}

func (h *Handler) routeSummary(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	sess, ok := h.lookupSession(w, r)
	if !ok {
		return
	}
	now := h.now()
	catSnap := sess.Catalogue.Summary(now)
	pred := sess.Predict(now)
	_, _, amProj := sess.AdaptiveMetrics(now)

	fwdStatus := ForwardingStatus{
		Configured: h.forwarding.Configured,
		Protocol:   h.forwarding.Protocol,
		Mode:       "preview",
	}
	if fwdStatus.Configured && sess.EnforceForwarding() {
		fwdStatus.Active = true
		fwdStatus.Mode = "enforce"
	}

	writeJSON(w, http.StatusOK, SummaryResponse{
		Session: buildSessionSummary(sess, catSnap.CapturedSeries, catSnap.MetricCount),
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
		},
		Prediction: toPredictionSummary(pred, &amProj),
		History:    h.history.SessionStatus(sess.History, now),
		Forwarding: fwdStatus,
	})
}

func (h *Handler) routeMetrics(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	sess, ok := h.lookupSession(w, r)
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

	sortBy := q.Get("sort")
	if sortBy == "" {
		sortBy = "series_desc"
	}
	switch sortBy {
	case "series_desc", "series_asc", "name_asc", "dpm_desc":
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
	snaps := sess.Catalogue.Metrics(now)
	pred := sess.Predict(now)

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
	sess, ok := h.lookupSession(w, r)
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

	now := h.now()
	detail, found := sess.Catalogue.MetricDetail(metricID, topK, now)
	if !found {
		writeError(w, http.StatusNotFound, "not_found", "metric not found")
		return
	}

	catSnap := sess.Catalogue.Summary(now)
	pred := sess.Predict(now)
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
	sess, ok := h.lookupSession(w, r)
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

	all := sess.Catalogue.LabelList()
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
	sess, ok := h.lookupSession(w, r)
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

	detail, found := sess.Catalogue.LabelDetail(labelID, topK)
	if !found {
		writeError(w, http.StatusNotFound, "not_found", "label not found")
		return
	}

	metrics := detail.Metrics
	if metrics == nil {
		metrics = []string{}
	}

	writeJSON(w, http.StatusOK, LabelDetailResponse{
		Label: LabelRow{
			LabelID:        uint64(detail.Label.LabelID),
			Name:           detail.Label.Name,
			DistinctValues: detail.Label.DistinctValues,
			MetricCount:    detail.Label.MetricCount,
		},
		TopValues: convertTopValues(detail.TopValues),
		Metrics:   metrics,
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
	sess, ok := h.lookupSession(w, r)
	if !ok {
		return
	}

	download, ok := parseOptionalBool(w, r.URL.Query(), "download")
	if !ok {
		return
	}

	rs, rev := sess.Rules()
	if rs.Rules == nil {
		rs.Rules = []rules.Rule{}
	}

	if download {
		ts := h.now().UTC()
		rs.ExportedAt = &ts
		data, err := json.MarshalIndent(rs, "", "  ")
		if err != nil {
			h.logger.Error("failed to marshal rules download", "session_id", sess.ID)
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
	sess, ok := h.lookupSession(w, r)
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

	now := h.now()
	stored, rev, pred, err := sess.SetRules(rs, now)
	if err != nil {
		var valErr *rules.ValidationError
		if errors.As(err, &valErr) {
			writeValidationError(w, convertFieldErrors(valErr.Errors))
			return
		}
		h.logger.Error("failed to save session rules", "session_id", sess.ID)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to store ruleset")
		return
	}

	_, _, amProj := sess.AdaptiveMetrics(now)
	writeJSON(w, http.StatusOK, RulesPutResponse{
		RuleSet:    stored,
		Revision:   rev,
		Prediction: toPredictionSummary(pred, &amProj),
	})
}

func (h *Handler) routeRulesValidate(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	sess, ok := h.lookupSession(w, r)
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

	now := h.now()
	fieldErrs, pred := sess.ValidateRules(rs, now)
	if len(fieldErrs) > 0 {
		writeJSON(w, http.StatusOK, RulesValidateResponse{
			Valid:       false,
			FieldErrors: convertFieldErrors(fieldErrs),
		})
		return
	}

	_, _, amProj := emit.EmitAdaptiveMetrics(rs, sess.Catalogue, sess.IncludedDPM(), now)
	ps := toPredictionSummary(*pred, &amProj)
	writeJSON(w, http.StatusOK, RulesValidateResponse{
		Valid:       true,
		FieldErrors: []FieldError{},
		Prediction:  &ps,
	})
}

func (h *Handler) routeEmitAlloy(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	sess, ok := h.lookupSession(w, r)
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

	rs, _ := sess.Rules()
	content, err := emit.EmitAlloy(rs, opts)
	if err != nil {
		if errors.Is(err, emit.ErrInvalidOptions) {
			writeError(w, http.StatusBadRequest, "invalid_request", "invalid alloy emit options")
			return
		}
		h.logger.Error("failed to emit alloy configuration", "session_id", sess.ID)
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

func (h *Handler) routeEmitOTel(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	sess, ok := h.lookupSession(w, r)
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
	rs, _ := sess.Rules()
	res, err := emit.EmitOTel(rs, opts)
	if err != nil {
		if errors.Is(err, emit.ErrInvalidOptions) {
			writeError(w, http.StatusBadRequest, "invalid_request", "invalid otel emit options")
			return
		}
		h.logger.Error("failed to emit otel configuration", "session_id", sess.ID)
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
	sess, ok := h.lookupSession(w, r)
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

	amRules, report, _ := sess.AdaptiveMetrics(h.now())
	content, err := emit.EmitTerraform(amRules, opts)
	if err != nil {
		if errors.Is(err, emit.ErrInvalidOptions) {
			writeError(w, http.StatusBadRequest, "invalid_request", "invalid terraform emit options")
			return
		}
		h.logger.Error("failed to emit terraform configuration", "session_id", sess.ID)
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

	sess, authStatus := h.lookupSessionForExposition(w, r)
	if authStatus != 0 {
		observe(authStatus)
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
			h.limiter.PoolB.Release(sess.ID, poolBHeld)
		}
	}()

	now := h.now()
	batch, status, errCode, errMsg := h.parseExpositionRequest(r, sess.ID, ct, now, &poolBHeld)
	if status != 0 {
		if status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		writeError(w, status, errCode, errMsg)
		observe(status)
		return
	}

	batch.SessionID = sess.ID
	batch.ReceivedAt = now.UTC()

	recRes, procErr := h.pipeline.ProcessWithRecorder(r.Context(), batch, sess.Recorder())
	if procErr != nil {
		h.logger.Error("exposition pipeline processing failed", "session_id", sess.ID)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to record exposition batch")
		observe(http.StatusInternalServerError)
		return
	}
	h.observer.ObserveIngestCounts("exposition", recRes.SamplesRecorded, recRes.HistogramsRecorded)
	observe(http.StatusOK)

	writeJSON(w, http.StatusOK, ExpositionIngestResponse{
		SeriesIngested:                   len(batch.Series),
		MetricsUpdated:                   countDistinctBatchMetrics(batch),
		HistorySamplesDroppedOutOfWindow: recRes.HistorySamplesDroppedOutOfWindow,
	})
}

func (h *Handler) parseExpositionRequest(
	r *http.Request,
	sessionID string,
	contentType string,
	now time.Time,
	poolBHeld *int64,
) (*pipeline.Batch, int, string, string) {
	rawBody, poolAHeld, status, errCode, errMsg := h.readExpositionBody(r, sessionID)
	if status != 0 {
		return nil, status, errCode, errMsg
	}
	if poolAHeld > 0 {
		defer h.limiter.PoolA.Release(sessionID, poolAHeld)
	}
	if len(rawBody) > 0 {
		if acqErr := h.limiter.PoolB.Acquire(r.Context(), sessionID, int64(len(rawBody)), h.limiter.WaitTimeout); acqErr != nil {
			return nil, http.StatusTooManyRequests, "rate_limited", "too many requests"
		}
		*poolBHeld = int64(len(rawBody))
	}

	decodeOpts := ingest.DecodeOptions{
		RetainSamples: h.retainSamples,
		MaxBatchBytes: h.maxBatchBytes,
		ReserveExtra: func(delta int64) error {
			if err := h.limiter.PoolB.TryAcquire(sessionID, delta); err != nil {
				return err
			}
			*poolBHeld += delta
			return nil
		},
	}
	batch, estBatchBytes, parseErr := ingest.ParseExpositionWithOptions(rawBody, contentType, now, decodeOpts)
	if parseErr != nil {
		switch {
		case errors.Is(parseErr, ingest.ErrUnsupportedMediaType):
			return nil, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be text/plain or application/openmetrics-text"
		case errors.Is(parseErr, ingest.ErrBatchTooLarge):
			return nil, http.StatusRequestEntityTooLarge, "payload_too_large", "decoded batch exceeds size limit"
		case errors.Is(parseErr, limit.ErrPoolExhausted), errors.Is(parseErr, limit.ErrPoolLimitExceeded):
			return nil, http.StatusTooManyRequests, "rate_limited", "too many requests"
		default:
			return nil, http.StatusBadRequest, "invalid_request", parseErr.Error()
		}
	}

	// rawBody is no longer referenced once parsing completes; shrink Pool B
	// down to the estimated Go-heap footprint retained on Batch during Stage 3-5.
	targetHeld := max(estBatchBytes, 0)
	if targetHeld < *poolBHeld {
		h.limiter.PoolB.ReleasePartial(sessionID, *poolBHeld-targetHeld)
		*poolBHeld = targetHeld
	}
	return batch, 0, "", ""
}

func (h *Handler) readExpositionBody(r *http.Request, sessionID string) ([]byte, int64, int, string, string) {
	if r.Body == nil {
		return nil, 0, 0, "", ""
	}

	var (
		raw       []byte
		poolAHeld int64
	)
	if r.ContentLength > 0 && r.ContentLength <= config.MaxRequestBytes {
		raw = make([]byte, 0, min(int(r.ContentLength), config.IngestReadChunkBytes))
	}
	releaseOnErr := func() {
		if poolAHeld > 0 {
			h.limiter.PoolA.Release(sessionID, poolAHeld)
			poolAHeld = 0
		}
	}

	chunk := make([]byte, config.IngestReadChunkBytes)
	for {
		remaining := config.MaxRequestBytes - len(raw)
		if remaining == 0 {
			var probe [1]byte
			n, err := r.Body.Read(probe[:])
			if n > 0 {
				releaseOnErr()
				return nil, 0, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds size limit"
			}
			if err == nil {
				continue
			}
			if errors.Is(err, io.EOF) {
				return raw, poolAHeld, 0, "", ""
			}
			releaseOnErr()
			return nil, 0, http.StatusBadRequest, "invalid_request", "failed to read request body"
		}

		readBuf := chunk
		if remaining < len(readBuf) {
			readBuf = chunk[:remaining]
		}
		n, err := r.Body.Read(readBuf)
		if n > 0 {
			if acqErr := h.limiter.PoolA.Acquire(r.Context(), sessionID, int64(n), h.limiter.WaitTimeout); acqErr != nil {
				releaseOnErr()
				return nil, 0, http.StatusTooManyRequests, "rate_limited", "too many requests"
			}
			poolAHeld += int64(n)
			raw = append(raw, readBuf[:n]...)
		}
		if errors.Is(err, io.EOF) {
			return raw, poolAHeld, 0, "", ""
		}
		if err != nil {
			releaseOnErr()
			return nil, 0, http.StatusBadRequest, "invalid_request", "failed to read request body"
		}
	}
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
	sess, ok := h.lookupSession(w, r)
	if !ok {
		return
	}
	download, ok := parseOptionalBool(w, r.URL.Query(), "download")
	if !ok {
		return
	}

	amRules, report, _ := sess.AdaptiveMetrics(h.now())
	if amRules == nil {
		amRules = []emit.AggregationRule{}
	}
	if report.Items == nil {
		report.Items = []emit.RuleExpressibility{}
	}

	if download {
		data, err := json.MarshalIndent(amRules, "", "  ")
		if err != nil {
			h.logger.Error("failed to marshal adaptive metrics download", "session_id", sess.ID)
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
	sess, ok := h.lookupSession(w, r)
	if !ok {
		return
	}
	download, ok := parseOptionalBool(w, r.URL.Query(), "download")
	if !ok {
		return
	}

	now := h.now()
	catSnap := sess.Catalogue.Summary(now)
	snaps := sess.Catalogue.Metrics(now)
	pred := sess.Predict(now)
	amRules, report, amProj := sess.AdaptiveMetrics(now)
	rs, _ := sess.Rules()

	alloy, err := emit.EmitAlloy(rs, emit.AlloyOptions{})
	if err != nil {
		h.logger.Error("failed to emit alloy for summary", "session_id", sess.ID)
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
		SessionID:               sess.ID,
		GeneratedAt:             now.UTC(),
		ActiveWindow:            catSnap.ActiveWindow,
		IncludedDPM:             sess.IncludedDPM(),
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

func (h *Handler) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	if h.store == nil {
		writeError(w, http.StatusNotFound, "not_found", "session store unavailable")
		return false
	}
	if !h.store.AuthEnabled() {
		return true
	}
	p, ok := h.store.AuthenticateRequest(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
		return false
	}
	if p.Scope != session.ScopeAdmin {
		writeError(w, http.StatusForbidden, "forbidden", "admin privileges required")
		return false
	}
	return true
}

func (h *Handler) decideSessionForPrincipal(id string, p session.Principal, allowIngest bool) (sess *session.Session, status int, code, msg string) {
	if !allowIngest && p.Scope == session.ScopeIngest {
		return nil, http.StatusForbidden, "forbidden", "ingest tokens are write-only"
	}
	if (p.Scope == session.ScopeSession || p.Scope == session.ScopeIngest) && p.SessionID != id {
		return nil, http.StatusForbidden, "forbidden", "session access denied"
	}
	if p.Scope != session.ScopeAdmin && p.Scope != session.ScopeSession && p.Scope != session.ScopeIngest {
		return nil, http.StatusUnauthorized, "unauthenticated", "authentication required"
	}
	sess, ok := h.store.Get(id)
	if p.Scope == session.ScopeSession || p.Scope == session.ScopeIngest {
		// Bind session-scoped and ingest credentials to the exact session
		// incarnation UID so a deleted-and-recreated slug cannot inherit
		// access from an earlier incarnation.
		if !ok || p.SessionUID == "" || sess.UID != p.SessionUID {
			return nil, http.StatusUnauthorized, "unauthenticated", "authentication required"
		}
		return sess, 0, "", ""
	}
	if !ok {
		return nil, http.StatusNotFound, "not_found", "session not found"
	}
	return sess, 0, "", ""
}

func (h *Handler) resolveSessionForPrincipal(w http.ResponseWriter, id string, p session.Principal, allowIngest bool) (*session.Session, int) {
	sess, status, code, msg := h.decideSessionForPrincipal(id, p, allowIngest)
	if status != 0 {
		writeError(w, status, code, msg)
		return nil, status
	}
	return sess, 0
}

func (h *Handler) lookupSession(w http.ResponseWriter, r *http.Request) (*session.Session, bool) {
	sess, _, ok := h.lookupSessionWithScope(w, r)
	return sess, ok
}

func (h *Handler) lookupSessionWithScope(w http.ResponseWriter, r *http.Request) (*session.Session, session.AuthScope, bool) {
	if h.store == nil {
		writeError(w, http.StatusNotFound, "not_found", "session not found")
		return nil, "", false
	}
	id := r.PathValue("id")
	if h.store.AuthEnabled() {
		p, ok := h.store.AuthenticateRequest(r)
		if !ok {
			writeError(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
			return nil, "", false
		}
		sess, status := h.resolveSessionForPrincipal(w, id, p, false)
		return sess, p.Scope, status == 0
	}
	sess, ok := h.store.Get(id)
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", "session not found")
		return nil, "", false
	}
	return sess, session.ScopeLoopback, true
}

func (h *Handler) lookupSessionForExposition(w http.ResponseWriter, r *http.Request) (*session.Session, int) {
	if h.store == nil {
		writeError(w, http.StatusNotFound, "not_found", "session not found")
		return nil, http.StatusNotFound
	}
	id := r.PathValue("id")
	var sess *session.Session
	if h.store.AuthEnabled() {
		p, ok := h.store.AuthenticateRequest(r)
		if !ok {
			writeError(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
			return nil, http.StatusUnauthorized
		}
		var status int
		sess, status = h.resolveSessionForPrincipal(w, id, p, true)
		if status != 0 {
			return nil, status
		}
	} else {
		var ok bool
		sess, ok = h.store.Get(id)
		if !ok {
			writeError(w, http.StatusNotFound, "not_found", "session not found")
			return nil, http.StatusNotFound
		}
	}
	if !sess.AllowIngest() {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "rate_limited", "too many requests")
		return nil, http.StatusTooManyRequests
	}
	return sess, 0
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

func buildSessionSummary(sess *session.Session, capturedSeries int64, metricCount int) SessionSummary {
	return SessionSummary{
		ID:                sess.ID,
		IncludedDPM:       sess.IncludedDPM(),
		EnforceForwarding: sess.EnforceForwarding(),
		CreatedAt:         sess.CreatedAt,
		ExpiresAt:         sess.ExpiresAt,
		CapturedSeries:    capturedSeries,
		MetricCount:       metricCount,
	}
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

func convertSessionFieldErrors(in []session.FieldError) []FieldError {
	out := make([]FieldError, 0, len(in))
	for _, fe := range in {
		out = append(out, FieldError{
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
