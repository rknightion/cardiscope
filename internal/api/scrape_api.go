// SPDX-License-Identifier: Apache-2.0

package api

import (
	"errors"
	"net/http"
	"regexp"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/scrape"
	"github.com/rknightion/cardiscope/internal/workspace"
)

var scrapeTargetUUIDv4Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// ScrapeOnceRequest carries the JSON body for POST /api/v1/scrape.
type ScrapeOnceRequest struct {
	URL string `json:"url"`
}

// ScrapeOnceResponse is returned by POST /api/v1/scrape.
type ScrapeOnceResponse struct {
	SeriesIngested                   int    `json:"series_ingested"`
	MetricsUpdated                   int    `json:"metrics_updated"`
	HistorySamplesDroppedOutOfWindow uint64 `json:"history_samples_dropped_out_of_window"`
	DurationMs                       int64  `json:"duration_ms"`
}

// CreateScrapeTargetRequest carries inputs for POST /api/v1/scrape/targets.
type CreateScrapeTargetRequest struct {
	URL             string `json:"url"`
	IntervalSeconds *int   `json:"interval_seconds,omitempty"`
}

// ScrapeTargetView describes one active interval scrape target.
type ScrapeTargetView struct {
	ID                 string     `json:"id"`
	URL                string     `json:"url"`
	IntervalSeconds    int        `json:"interval_seconds"`
	CreatedAt          time.Time  `json:"created_at"`
	LastScrapeAt       *time.Time `json:"last_scrape_at"`
	LastStatus         string     `json:"last_status"`
	LastErrorCode      string     `json:"last_error_code,omitempty"`
	LastDurationMs     *int64     `json:"last_duration_ms"`
	LastSeriesIngested int        `json:"last_series_ingested"`
	ScrapesTotal       uint64     `json:"scrapes_total"`
	ErrorsTotal        uint64     `json:"errors_total"`
}

// ScrapeTargetResponse wraps a single created interval target.
type ScrapeTargetResponse struct {
	Target ScrapeTargetView `json:"target"`
}

// ScrapeTargetsResponse wraps the list returned by GET /api/v1/scrape/targets.
type ScrapeTargetsResponse struct {
	Targets []ScrapeTargetView `json:"targets"`
}

func (h *Handler) routeScrapeOnce(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	sess, ok := h.guardScrapeWorkspace(w, r, true)
	if !ok {
		return
	}
	// The recorder refuses too; this answers before any fetch (#18).
	if sess.State() != workspace.StateLive {
		writeError(w, http.StatusConflict, "conflict", msgReadOnly)
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.ScrapeRequestBodyBytes)
	var req ScrapeOnceRequest
	if !decodeStrictJSON(w, r.Body, &req) {
		return
	}

	res, err := h.scraper.ScrapeOnce(r.Context(), scrape.TargetSink{Recorder: sess.Recorder()}, req.URL)
	if err != nil {
		h.writeScrapeError(w, r, err)
		return
	}

	writeJSON(w, http.StatusOK, ScrapeOnceResponse{
		SeriesIngested:                   res.SeriesIngested,
		MetricsUpdated:                   res.MetricsUpdated,
		HistorySamplesDroppedOutOfWindow: res.HistorySamplesDroppedOutOfWindow,
		DurationMs:                       res.Duration.Milliseconds(),
	})
}

func (h *Handler) routeScrapeTargets(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.handleListScrapeTargets(w, r)
	case http.MethodPost:
		h.handleCreateScrapeTarget(w, r)
	default:
		w.Header().Set("Allow", http.MethodGet+", "+http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (h *Handler) handleListScrapeTargets(w http.ResponseWriter, r *http.Request) {
	if _, ok := h.guardScrapeWorkspace(w, r, false); !ok {
		return
	}
	statuses := h.scraper.ListTargets()
	views := make([]ScrapeTargetView, 0, len(statuses))
	for _, st := range statuses {
		views = append(views, toScrapeTargetView(st))
	}
	writeJSON(w, http.StatusOK, ScrapeTargetsResponse{Targets: views})
}

func (h *Handler) handleCreateScrapeTarget(w http.ResponseWriter, r *http.Request) {
	sess, ok := h.guardScrapeWorkspace(w, r, true)
	if !ok {
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.ScrapeRequestBodyBytes)
	var req CreateScrapeTargetRequest
	if !decodeStrictJSON(w, r.Body, &req) {
		return
	}

	interval := config.ScrapeDefaultInterval
	if req.IntervalSeconds != nil {
		minSec := int(config.ScrapeMinInterval / time.Second)
		maxSec := int(config.ScrapeMaxInterval / time.Second)
		if *req.IntervalSeconds < minSec || *req.IntervalSeconds > maxSec {
			writeValidationError(w, []FieldError{{
				Field:   "interval_seconds",
				Message: "interval_seconds must be between 5 and 3600",
			}})
			return
		}
		interval = time.Duration(*req.IntervalSeconds) * time.Second
	}

	// WhileLive adds the target only while the workspace is live, and an
	// import cannot pass its interval-target check meanwhile (#18).
	var status scrape.TargetStatus
	err := sess.WhileLive(func() error {
		var addErr error
		status, addErr = h.scraper.AddTarget(scrape.TargetSink{Recorder: sess.Recorder()}, req.URL, interval)
		return addErr
	})
	if errors.Is(err, workspace.ErrReadOnly) {
		writeError(w, http.StatusConflict, "conflict", msgReadOnly)
		return
	}
	if err != nil {
		h.writeScrapeError(w, r, err)
		return
	}

	writeJSON(w, http.StatusCreated, ScrapeTargetResponse{
		Target: toScrapeTargetView(status),
	})
}

func (h *Handler) routeScrapeTargetByID(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodDelete) {
		return
	}
	if _, ok := h.guardScrapeWorkspace(w, r, false); !ok {
		return
	}
	targetID := r.PathValue("target_id")
	if !scrapeTargetUUIDv4Re.MatchString(targetID) {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid target_id")
		return
	}

	if err := h.scraper.DeleteTarget(r.Context(), targetID); err != nil {
		h.writeScrapeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// guardScrapeWorkspace authenticates a scrape route, applies the same-origin
// check to cookie (or unauthenticated loopback) callers, and refuses when the
// scraper is disabled or (for mutating routes) the server is draining.
func (h *Handler) guardScrapeWorkspace(w http.ResponseWriter, r *http.Request, checkDraining bool) (*workspace.Workspace, bool) {
	ws, p, ok := h.authenticatePrincipal(w, r)
	if !ok {
		return nil, false
	}
	if p.ViaCookie || !ws.AuthEnabled() {
		if !checkPromSameOrigin(r) {
			writeError(w, http.StatusForbidden, "forbidden", "cross-origin scrape request rejected")
			return nil, false
		}
	}
	if h.scraper == nil {
		writeError(w, http.StatusForbidden, "scrape_disabled", "active scraping is disabled")
		return nil, false
	}
	if checkDraining && h.readiness.IsDraining() {
		writeError(w, http.StatusServiceUnavailable, "draining", "server is shutting down")
		return nil, false
	}
	return ws, true
}

func (h *Handler) writeScrapeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, scrape.ErrInvalidURL):
		writeError(w, http.StatusBadRequest, "invalid_request", "scrape url is required")
	case errors.Is(err, scrape.ErrDisabled):
		writeError(w, http.StatusForbidden, "scrape_disabled", "active scraping is disabled")
	case errors.Is(err, scrape.ErrTargetBlocked):
		writeError(w, http.StatusForbidden, "scrape_target_blocked", "scrape target blocked by policy")
	case errors.Is(err, scrape.ErrTargetNotFound):
		writeError(w, http.StatusNotFound, "not_found", "scrape target not found")
	case errors.Is(err, scrape.ErrDuplicateTarget):
		writeError(w, http.StatusConflict, "conflict", "scrape target already exists")
	case errors.Is(err, scrape.ErrBodyTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "scrape_body_too_large", "scrape response exceeds size limit")
	case errors.Is(err, scrape.ErrUnsupportedMediaType):
		writeError(w, http.StatusUnsupportedMediaType, "scrape_unsupported_media_type", "target Content-Type must be text/plain or application/openmetrics-text")
	case errors.Is(err, scrape.ErrInvalidInterval):
		writeValidationError(w, []FieldError{{
			Field:   "interval_seconds",
			Message: "interval_seconds must be between 5 and 3600",
		}})
	case errors.Is(err, scrape.ErrRedirectBlocked):
		writeError(w, http.StatusUnprocessableEntity, "scrape_redirect_blocked", "scrape target redirects are not allowed")
	case errors.Is(err, scrape.ErrParseFailed):
		writeError(w, http.StatusUnprocessableEntity, "scrape_parse_failed", "target response is not valid Prometheus or OpenMetrics exposition")
	case errors.Is(err, scrape.ErrRateLimited):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "rate_limited", "too many concurrent scrapes")
	case errors.Is(err, scrape.ErrTargetLimitExceeded):
		writeError(w, http.StatusTooManyRequests, "limit_exceeded", "maximum scrape targets reached")
	case errors.Is(err, scrape.ErrCanceled):
		if h.readiness.IsDraining() || r.Context().Err() == nil {
			writeError(w, http.StatusServiceUnavailable, "scrape_canceled", "scrape cancelled") //nolint:misspell // cardiscope API wire contract
			return
		}
		writeError(w, statusClientClosedRequest, "scrape_canceled", "scrape cancelled") //nolint:misspell // cardiscope API wire contract
	case errors.Is(err, scrape.ErrDraining), errors.Is(err, scrape.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, "draining", "server is shutting down")
	case errors.Is(err, scrape.ErrTimeout):
		writeError(w, http.StatusGatewayTimeout, "scrape_timeout", "scrape target timed out")
	default:
		writeError(w, http.StatusBadGateway, "scrape_fetch_failed", "failed to fetch scrape target")
	}
}

func toScrapeTargetView(st scrape.TargetStatus) ScrapeTargetView {
	view := ScrapeTargetView{
		ID:                 st.ID,
		URL:                st.URL,
		IntervalSeconds:    int(st.Interval / time.Second),
		CreatedAt:          st.CreatedAt,
		LastScrapeAt:       st.LastScrapeAt,
		LastStatus:         st.LastStatus,
		LastErrorCode:      st.LastErrorCode,
		LastSeriesIngested: st.LastSeriesIngested,
		ScrapesTotal:       st.ScrapesTotal,
		ErrorsTotal:        st.ErrorsTotal,
	}
	if st.LastDuration != nil {
		ms := st.LastDuration.Milliseconds()
		view.LastDurationMs = &ms
	}
	return view
}
