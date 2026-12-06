// SPDX-License-Identifier: Apache-2.0

package api

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/query"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/session"
)

const (
	// statusClientClosedRequest is HTTP 499, returned when a client disconnects
	// before query completion (distinct from 503 server-initiated cancellation).
	statusClientClosedRequest = 499

	// promErrTypeUnauthorized is the Prometheus HTTP API v1 errorType wire string.
	promErrTypeUnauthorized = "unauthorized" //nolint:misspell // Prometheus HTTP API v1 wire contract
)

// HistorySeriesRequest carries the JSON body for POST /api/v1/sessions/{id}/history/series.
type HistorySeriesRequest struct {
	Metric   string   `json:"metric,omitempty"`
	Matchers []string `json:"matchers,omitempty"`
	StartMs  *int64   `json:"start_ms,omitempty"`
	EndMs    *int64   `json:"end_ms,omitempty"`
	RuleMode string   `json:"rule_mode,omitempty"`
	Page     *int     `json:"page,omitempty"`
	Limit    *int     `json:"limit,omitempty"`
}

// HistorySeriesResponse is returned by POST /api/v1/sessions/{id}/history/series.
type HistorySeriesResponse struct {
	Total                   int                       `json:"total"`
	Page                    int                       `json:"page"`
	Limit                   int                       `json:"limit"`
	RulesRevision           uint64                    `json:"rules_revision"`
	CollapsedSeriesCount    int                       `json:"collapsed_series_count,omitempty"`
	CapReached              bool                      `json:"cap_reached"`
	OverflowEstimatedSeries int64                     `json:"overflow_estimated_series"`
	History                 history.Status            `json:"history"`
	Items                   []query.HistorySeriesItem `json:"items"`
}

type promSuccessEnvelope struct {
	Status   string   `json:"status"`
	Data     any      `json:"data"`
	Warnings []string `json:"warnings,omitempty"`
}

type promSuccessRawEnvelope struct {
	Status   string          `json:"status"`
	Data     json.RawMessage `json:"data"`
	Warnings []string        `json:"warnings,omitempty"`
}

type promErrorEnvelope struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

type promMetadataEntry struct {
	Type string `json:"type"`
	Help string `json:"help"`
	Unit string `json:"unit"`
}

func (h *Handler) routeHistorySeries(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	sess, ok := h.lookupSession(w, r)
	if !ok {
		return
	}
	if h.readiness.IsDraining() {
		writeError(w, http.StatusServiceUnavailable, "draining", "server is shutting down")
		return
	}
	if !requireJSONContentType(w, r) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.MaxQueryBodyBytes)
	var req HistorySeriesRequest
	if !decodeStrictJSON(w, r.Body, &req) {
		return
	}

	compiled, rulesRev := sess.CompiledRules()
	res, err := h.query.HistorySeries(r.Context(), query.HistorySeriesRequest{
		SessionID:     sess.ID,
		Store:         sess.History,
		CompiledRules: compiled,
		RulesRevision: rulesRev,
		HasSeries:     sess.Catalogue.HasSeries,
		Metric:        req.Metric,
		Matchers:      req.Matchers,
		StartMs:       req.StartMs,
		EndMs:         req.EndMs,
		RuleMode:      req.RuleMode,
		Page:          req.Page,
		Limit:         req.Limit,
	})
	if err != nil {
		h.writeHistorySeriesError(w, r, err)
		return
	}

	now := h.now()
	catSnap := sess.Catalogue.Summary(now)
	items := res.Items
	if items == nil {
		items = []query.HistorySeriesItem{}
	}
	writeJSON(w, http.StatusOK, HistorySeriesResponse{
		Total:                   res.Total,
		Page:                    res.Page,
		Limit:                   res.Limit,
		RulesRevision:           res.RulesRevision,
		CollapsedSeriesCount:    res.CollapsedSeriesCount,
		CapReached:              catSnap.CapReached,
		OverflowEstimatedSeries: catSnap.OverflowEstimatedSeries,
		History:                 h.history.SessionStatus(sess.History, now),
		Items:                   items,
	})
}

func (h *Handler) routePromNotFound(w http.ResponseWriter, r *http.Request) {
	if _, ok := h.lookupSessionForProm(w, r); !ok {
		return
	}
	writePromError(w, http.StatusNotFound, "not_found", "prometheus api endpoint not found")
}

func (h *Handler) routePromQuery(w http.ResponseWriter, r *http.Request) {
	sess, ok := h.lookupSessionForProm(w, r)
	if !ok {
		return
	}
	if !requirePromMethods(w, r, http.MethodGet, http.MethodPost) {
		return
	}
	if h.readiness.IsDraining() {
		writePromError(w, http.StatusServiceUnavailable, "unavailable", "server is shutting down")
		return
	}

	vals, ok := parsePromParams(w, r)
	if !ok {
		return
	}

	evalTime := h.now()
	if rawTime := vals.Get("time"); rawTime != "" {
		parsed, err := query.ParseTimestamp(rawTime)
		if err != nil {
			writePromError(w, http.StatusBadRequest, "bad_data", "invalid time parameter")
			return
		}
		evalTime = parsed
	}
	timeout, ok := parsePromTimeout(w, vals)
	if !ok {
		return
	}
	lim, ok := parsePromLimit(w, vals)
	if !ok {
		return
	}

	ruleMode := vals.Get("rule_mode")
	compiled, rulesRev := snapshotRulesForMode(sess, ruleMode)

	res, err := h.query.InstantQuery(r.Context(), query.InstantQueryRequest{
		SessionID:     sess.ID,
		Store:         sess.History,
		RuleMode:      ruleMode,
		CompiledRules: compiled,
		RulesRevision: rulesRev,
		Query:         vals.Get("query"),
		Time:          evalTime,
		Timeout:       timeout,
		Limit:         lim,
	})
	if err != nil {
		h.writePromQueryError(w, r, err)
		return
	}

	writePromSuccessRaw(w, res.DataJSON, res.Warnings)
}

func (h *Handler) routePromQueryRange(w http.ResponseWriter, r *http.Request) {
	sess, ok := h.lookupSessionForProm(w, r)
	if !ok {
		return
	}
	if !requirePromMethods(w, r, http.MethodGet, http.MethodPost) {
		return
	}
	if h.readiness.IsDraining() {
		writePromError(w, http.StatusServiceUnavailable, "unavailable", "server is shutting down")
		return
	}

	vals, ok := parsePromParams(w, r)
	if !ok {
		return
	}

	startVal, err := query.ParseTimestamp(vals.Get("start"))
	if err != nil {
		writePromError(w, http.StatusBadRequest, "bad_data", "invalid or missing start parameter")
		return
	}
	endVal, err := query.ParseTimestamp(vals.Get("end"))
	if err != nil {
		writePromError(w, http.StatusBadRequest, "bad_data", "invalid or missing end parameter")
		return
	}
	stepVal, err := query.ParseDuration(vals.Get("step"))
	if err != nil {
		writePromError(w, http.StatusBadRequest, "bad_data", "invalid or missing step parameter")
		return
	}
	timeout, ok := parsePromTimeout(w, vals)
	if !ok {
		return
	}
	lim, ok := parsePromLimit(w, vals)
	if !ok {
		return
	}

	ruleMode := vals.Get("rule_mode")
	compiled, rulesRev := snapshotRulesForMode(sess, ruleMode)

	res, err := h.query.RangeQuery(r.Context(), query.RangeQueryRequest{
		SessionID:     sess.ID,
		Store:         sess.History,
		RuleMode:      ruleMode,
		CompiledRules: compiled,
		RulesRevision: rulesRev,
		Query:         vals.Get("query"),
		Start:         startVal,
		End:           endVal,
		Step:          stepVal,
		Timeout:       timeout,
		Limit:         lim,
	})
	if err != nil {
		h.writePromQueryError(w, r, err)
		return
	}

	writePromSuccessRaw(w, res.DataJSON, res.Warnings)
}

func (h *Handler) routePromSeries(w http.ResponseWriter, r *http.Request) {
	sess, ok := h.lookupSessionForProm(w, r)
	if !ok {
		return
	}
	if !requirePromMethods(w, r, http.MethodGet, http.MethodPost) {
		return
	}
	if h.readiness.IsDraining() {
		writePromError(w, http.StatusServiceUnavailable, "unavailable", "server is shutting down")
		return
	}

	vals, ok := parsePromParams(w, r)
	if !ok {
		return
	}

	startPtr, endPtr, ok := h.parsePromOptionalBounds(w, sess, vals)
	if !ok {
		return
	}
	timeout, ok := parsePromTimeout(w, vals)
	if !ok {
		return
	}
	lim, ok := parsePromLimit(w, vals)
	if !ok {
		return
	}

	ruleMode := vals.Get("rule_mode")
	compiled, rulesRev := snapshotRulesForMode(sess, ruleMode)

	res, err := h.query.Series(r.Context(), query.SeriesRequest{
		SessionID:     sess.ID,
		Store:         sess.History,
		RuleMode:      ruleMode,
		CompiledRules: compiled,
		RulesRevision: rulesRev,
		Match:         vals["match[]"],
		Start:         startPtr,
		End:           endPtr,
		Timeout:       timeout,
		Limit:         lim,
	})
	if err != nil {
		h.writePromQueryError(w, r, err)
		return
	}

	series := res.Series
	if series == nil {
		series = []map[string]string{}
	}
	writePromSuccess(w, series, res.Warnings)
}

func (h *Handler) routePromLabels(w http.ResponseWriter, r *http.Request) {
	sess, ok := h.lookupSessionForProm(w, r)
	if !ok {
		return
	}
	if !requirePromMethods(w, r, http.MethodGet, http.MethodPost) {
		return
	}
	if h.readiness.IsDraining() {
		writePromError(w, http.StatusServiceUnavailable, "unavailable", "server is shutting down")
		return
	}

	vals, ok := parsePromParams(w, r)
	if !ok {
		return
	}

	startPtr, endPtr, ok := h.parsePromOptionalBounds(w, sess, vals)
	if !ok {
		return
	}
	timeout, ok := parsePromTimeout(w, vals)
	if !ok {
		return
	}
	lim, ok := parsePromLimit(w, vals)
	if !ok {
		return
	}

	ruleMode := vals.Get("rule_mode")
	compiled, rulesRev := snapshotRulesForMode(sess, ruleMode)

	res, err := h.query.LabelNames(r.Context(), query.LabelNamesRequest{
		SessionID:     sess.ID,
		Store:         sess.History,
		RuleMode:      ruleMode,
		CompiledRules: compiled,
		RulesRevision: rulesRev,
		Match:         vals["match[]"],
		Start:         startPtr,
		End:           endPtr,
		Timeout:       timeout,
		Limit:         lim,
	})
	if err != nil {
		h.writePromQueryError(w, r, err)
		return
	}

	names := res.Names
	if names == nil {
		names = []string{}
	}
	writePromSuccess(w, names, res.Warnings)
}

func (h *Handler) routePromLabelValues(w http.ResponseWriter, r *http.Request) {
	sess, ok := h.lookupSessionForProm(w, r)
	if !ok {
		return
	}
	if !requirePromMethods(w, r, http.MethodGet) {
		return
	}
	if h.readiness.IsDraining() {
		writePromError(w, http.StatusServiceUnavailable, "unavailable", "server is shutting down")
		return
	}

	vals, ok := parsePromParams(w, r)
	if !ok {
		return
	}

	startPtr, endPtr, ok := h.parsePromOptionalBounds(w, sess, vals)
	if !ok {
		return
	}
	timeout, ok := parsePromTimeout(w, vals)
	if !ok {
		return
	}
	lim, ok := parsePromLimit(w, vals)
	if !ok {
		return
	}

	ruleMode := vals.Get("rule_mode")
	compiled, rulesRev := snapshotRulesForMode(sess, ruleMode)

	res, err := h.query.LabelValues(r.Context(), query.LabelValuesRequest{
		SessionID:     sess.ID,
		Store:         sess.History,
		RuleMode:      ruleMode,
		CompiledRules: compiled,
		RulesRevision: rulesRev,
		Name:          r.PathValue("name"),
		Match:         vals["match[]"],
		Start:         startPtr,
		End:           endPtr,
		Timeout:       timeout,
		Limit:         lim,
	})
	if err != nil {
		h.writePromQueryError(w, r, err)
		return
	}

	values := res.Values
	if values == nil {
		values = []string{}
	}
	writePromSuccess(w, values, res.Warnings)
}

func (h *Handler) routePromQueryExemplars(w http.ResponseWriter, r *http.Request) {
	sess, ok := h.lookupSessionForProm(w, r)
	if !ok {
		return
	}
	if !requirePromMethods(w, r, http.MethodGet, http.MethodPost) {
		return
	}
	if h.readiness.IsDraining() {
		writePromError(w, http.StatusServiceUnavailable, "unavailable", "server is shutting down")
		return
	}

	vals, ok := parsePromParams(w, r)
	if !ok {
		return
	}

	startPtr, endPtr, ok := h.parsePromOptionalBounds(w, sess, vals)
	if !ok {
		return
	}
	timeout, ok := parsePromTimeout(w, vals)
	if !ok {
		return
	}
	lim, ok := parsePromLimit(w, vals)
	if !ok {
		return
	}

	ruleMode := vals.Get("rule_mode")
	compiled, rulesRev := snapshotRulesForMode(sess, ruleMode)

	res, err := h.query.Exemplars(r.Context(), query.ExemplarsRequest{
		SessionID:     sess.ID,
		Store:         sess.History,
		RuleMode:      ruleMode,
		CompiledRules: compiled,
		RulesRevision: rulesRev,
		Query:         vals.Get("query"),
		Start:         startPtr,
		End:           endPtr,
		Timeout:       timeout,
		Limit:         lim,
	})
	if err != nil {
		h.writePromQueryError(w, r, err)
		return
	}

	series := res.Series
	if series == nil {
		series = []query.ExemplarSeries{}
	}
	writePromSuccess(w, series, res.Warnings)
}

func (h *Handler) routePromMetadata(w http.ResponseWriter, r *http.Request) {
	sess, ok := h.lookupSessionForProm(w, r)
	if !ok {
		return
	}
	if !requirePromMethods(w, r, http.MethodGet) {
		return
	}
	if h.readiness.IsDraining() {
		writePromError(w, http.StatusServiceUnavailable, "unavailable", "server is shutting down")
		return
	}

	vals, ok := parsePromParams(w, r)
	if !ok {
		return
	}

	timeout, ok := parsePromTimeout(w, vals)
	if !ok {
		return
	}
	lim, ok := parsePromLimit(w, vals)
	if !ok {
		return
	}
	effLimit := lim
	if effLimit == 0 {
		effLimit = config.QueryMaxSeriesLimit
	}
	metricFilter := vals.Get("metric")

	data := make(map[string][]promMetadataEntry)
	err := h.query.RunAdmitted(r.Context(), "metadata", timeout, func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		snaps := sess.Catalogue.Metrics(h.now())
		slices.SortFunc(snaps, func(a, b catalogue.MetricSnapshot) int {
			return cmp.Compare(a.Name, b.Name)
		})
		for i := range snaps {
			if err := ctx.Err(); err != nil {
				return err
			}
			m := &snaps[i]
			if metricFilter != "" && m.Name != metricFilter {
				continue
			}
			if len(data) >= effLimit {
				break
			}
			data[m.Name] = []promMetadataEntry{{
				Type: m.Type.String(),
				Help: m.Help,
				Unit: m.Unit,
			}}
		}
		return ctx.Err()
	})
	if err != nil {
		h.writePromQueryError(w, r, err)
		return
	}

	writePromSuccess(w, data, nil)
}

// lookupSessionForProm enforces the cohesive /prom/ auth, CSRF, origin, and
// three-scope session guard and formats all rejections as Prometheus JSON
// envelopes.
func (h *Handler) lookupSessionForProm(w http.ResponseWriter, r *http.Request) (*session.Session, bool) {
	if h.store == nil {
		writePromError(w, http.StatusNotFound, "not_found", "session not found")
		return nil, false
	}

	authEnabled := h.store.AuthEnabled()
	hasCookie := hasLoginCookie(r)

	if authEnabled {
		p, ok := h.store.AuthenticateRequest(r)
		if !ok {
			writePromError(w, http.StatusUnauthorized, promErrTypeUnauthorized, "authentication required")
			return nil, false
		}
		if p.ViaCookie {
			if isPromMutatingMethod(r.Method) && !hasValidCSRFHeader(r.Header) {
				writePromError(w, http.StatusForbidden, "forbidden", "missing CSRF header or bearer token")
				return nil, false
			}
			if !checkPromSameOrigin(r) {
				writePromError(w, http.StatusForbidden, "forbidden", "cross-origin browser request rejected")
				return nil, false
			}
		}
		sess, status, _, msg := h.decideSessionForPrincipal(r.PathValue("id"), p, false)
		if status != 0 {
			writePromError(w, status, promErrorTypeForHTTPStatus(status), msg)
			return nil, false
		}
		return sess, true
	}

	if isPromMutatingMethod(r.Method) && hasCookie {
		if !hasNonEmptyBearer(r.Header) && !hasValidCSRFHeader(r.Header) {
			writePromError(w, http.StatusForbidden, "forbidden", "missing CSRF header or bearer token")
			return nil, false
		}
	}
	if !checkPromSameOrigin(r) {
		writePromError(w, http.StatusForbidden, "forbidden", "cross-origin browser request rejected")
		return nil, false
	}

	sess, ok := h.store.Get(r.PathValue("id"))
	if !ok {
		writePromError(w, http.StatusNotFound, "not_found", "session not found")
		return nil, false
	}
	return sess, true
}

func isPromMutatingMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func hasLoginCookie(r *http.Request) bool {
	c, err := r.Cookie(session.CookieName)
	return err == nil && c.Value != ""
}

func hasNonEmptyBearer(h http.Header) bool {
	for _, raw := range h.Values("Authorization") {
		trimmed := strings.TrimSpace(raw)
		if len(trimmed) > 7 && strings.EqualFold(trimmed[:7], "bearer ") {
			if strings.TrimSpace(trimmed[7:]) != "" {
				return true
			}
		}
	}
	return false
}

func hasValidCSRFHeader(h http.Header) bool {
	vals := h.Values(session.HeaderCSRF)
	return len(vals) == 1 && vals[0] == "1"
}

func checkPromSameOrigin(r *http.Request) bool {
	if sfsVals := r.Header.Values("Sec-Fetch-Site"); len(sfsVals) > 0 {
		if len(sfsVals) > 1 {
			return false
		}
		switch sfsVals[0] {
		case "", "same-origin", "none":
		default:
			return false
		}
	}

	if originVals := r.Header.Values("Origin"); len(originVals) > 0 {
		if len(originVals) > 1 {
			return false
		}
		if !isSameOriginHeader(originVals[0], r.Host, r.TLS != nil) {
			return false
		}
	}
	return true
}

func isSameOriginHeader(originHeader, reqHost string, isTLS bool) bool {
	if originHeader == "" || strings.EqualFold(originHeader, "null") {
		return false
	}
	u, err := url.Parse(originHeader)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if isTLS {
		if scheme != "https" {
			return false
		}
	} else if scheme != "http" && scheme != "https" {
		return false
	}
	if u.User != nil || u.Host == "" || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsAny(originHeader, "?#") {
		return false
	}
	origHost, origPort, ok := session.ParseRequestHost(u.Host)
	if !ok {
		return false
	}
	rHost, rPort, ok := session.ParseRequestHost(reqHost)
	if !ok {
		return false
	}
	if !strings.EqualFold(origHost, rHost) {
		return false
	}
	defaultPort := "80"
	if scheme == "https" {
		defaultPort = "443"
	}
	if origPort == "" {
		origPort = defaultPort
	}
	if rPort == "" {
		rPort = defaultPort
	}
	return origPort == rPort
}

func promErrorTypeForHTTPStatus(status int) string {
	switch status {
	case http.StatusUnauthorized:
		return promErrTypeUnauthorized
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	default:
		return "bad_data"
	}
}

func requirePromMethods(w http.ResponseWriter, r *http.Request, allowed ...string) bool {
	if slices.Contains(allowed, r.Method) {
		return true
	}
	w.Header().Set("Allow", strings.Join(allowed, ", "))
	writePromError(w, http.StatusMethodNotAllowed, "bad_data", "method not allowed")
	return false
}

func parsePromParams(w http.ResponseWriter, r *http.Request) (url.Values, bool) {
	if len(r.URL.RawQuery) > config.MaxQueryGetBytes {
		writePromError(w, http.StatusBadRequest, "bad_data", "query string exceeds size limit")
		return nil, false
	}
	queryVals, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writePromError(w, http.StatusBadRequest, "bad_data", "invalid query string")
		return nil, false
	}

	if r.Method == http.MethodGet {
		if promGetQueryParamBytes(queryVals) > config.MaxQueryGetBytes {
			writePromError(w, http.StatusBadRequest, "bad_data", "query parameters exceed size limit")
			return nil, false
		}
		return queryVals, true
	}

	rawCT := strings.TrimSpace(r.Header.Get("Content-Type"))
	if rawCT == "" {
		writePromError(w, http.StatusUnsupportedMediaType, "bad_data", "Content-Type must be application/x-www-form-urlencoded")
		return nil, false
	}
	mediaType, _, err := mime.ParseMediaType(rawCT)
	if err != nil || mediaType != "application/x-www-form-urlencoded" {
		writePromError(w, http.StatusUnsupportedMediaType, "bad_data", "Content-Type must be application/x-www-form-urlencoded")
		return nil, false
	}

	r.Body = http.MaxBytesReader(w, r.Body, config.MaxQueryBodyBytes)
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writePromError(w, http.StatusRequestEntityTooLarge, "bad_data", "request body exceeds size limit")
			return nil, false
		}
		writePromError(w, http.StatusBadRequest, "bad_data", "failed to read request body")
		return nil, false
	}

	formVals, err := url.ParseQuery(string(bodyBytes))
	if err != nil {
		writePromError(w, http.StatusBadRequest, "bad_data", "invalid form request body")
		return nil, false
	}
	for k, vs := range queryVals {
		if k == "match[]" {
			formVals[k] = append(formVals[k], vs...)
			continue
		}
		if _, exists := formVals[k]; !exists {
			formVals[k] = vs
		}
	}
	return formVals, true
}

func promGetQueryParamBytes(vals url.Values) int {
	total := len(vals.Get("query"))
	for _, m := range vals["match[]"] {
		total += len(m)
	}
	return total
}

func parsePromTimeout(w http.ResponseWriter, vals url.Values) (time.Duration, bool) {
	raw := vals.Get("timeout")
	if raw == "" {
		return 0, true
	}
	d, err := query.ParseDuration(raw)
	if err != nil || d <= 0 {
		writePromError(w, http.StatusBadRequest, "bad_data", "invalid timeout parameter")
		return 0, false
	}
	return d, true
}

func parsePromLimit(w http.ResponseWriter, vals url.Values) (int, bool) {
	raw := vals.Get("limit")
	if raw == "" {
		return 0, true
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 || v > config.QueryMaxSeriesLimit {
		writePromError(w, http.StatusBadRequest, "bad_data", "invalid limit parameter")
		return 0, false
	}
	return v, true
}

func (h *Handler) parsePromOptionalBounds(w http.ResponseWriter, sess *session.Session, vals url.Values) (*time.Time, *time.Time, bool) {
	var (
		startVal time.Time
		endVal   time.Time
		hasStart bool
		hasEnd   bool
	)
	if raw := vals.Get("start"); raw != "" {
		t, err := query.ParseTimestamp(raw)
		if err != nil {
			writePromError(w, http.StatusBadRequest, "bad_data", "invalid start parameter")
			return nil, nil, false
		}
		startVal = t
		hasStart = true
	}
	if raw := vals.Get("end"); raw != "" {
		t, err := query.ParseTimestamp(raw)
		if err != nil {
			writePromError(w, http.StatusBadRequest, "bad_data", "invalid end parameter")
			return nil, nil, false
		}
		endVal = t
		hasEnd = true
	}

	now := h.now().UTC()
	if !hasEnd {
		endVal = now
	}
	if !hasStart {
		startVal = endVal.Add(-time.Hour)
		if h.history != nil && sess.History != nil {
			if st := h.history.SessionStatus(sess.History, now); st.EffectiveRetentionStartMs != nil {
				effStart := time.UnixMilli(*st.EffectiveRetentionStartMs).UTC()
				if effStart.After(startVal) && !effStart.After(endVal) {
					startVal = effStart
				}
			}
		}
	}
	return &startVal, &endVal, true
}

func snapshotRulesForMode(sess *session.Session, ruleMode string) (*rules.CompiledRuleSet, uint64) {
	if ruleMode != query.RuleModeAfter {
		return nil, 0
	}
	return sess.CompiledRules()
}

func staticQueryErrorMsg(err error, fallback string) string {
	var qe *query.Error
	if errors.As(err, &qe) && qe.Message != "" {
		return qe.Message
	}
	return fallback
}

func (h *Handler) writePromQueryError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, query.ErrHistoryDisabled):
		writePromError(w, http.StatusServiceUnavailable, "unavailable", "metric history is disabled")
	case errors.Is(err, query.ErrBadData):
		writePromError(w, http.StatusBadRequest, "bad_data", staticQueryErrorMsg(err, "invalid query request"))
	case errors.Is(err, query.ErrLimitExceeded):
		writePromError(w, http.StatusUnprocessableEntity, "execution", staticQueryErrorMsg(err, "query limit exceeded"))
	case errors.Is(err, query.ErrExecution):
		writePromError(w, http.StatusUnprocessableEntity, "execution", staticQueryErrorMsg(err, "query execution failed"))
	case errors.Is(err, query.ErrTooManyConcurrent):
		w.Header().Set("Retry-After", "1")
		writePromError(w, http.StatusTooManyRequests, "unavailable", "too many concurrent queries")
	case errors.Is(err, query.ErrTimeout):
		writePromError(w, http.StatusGatewayTimeout, "timeout", "query timed out")
	case errors.Is(err, query.ErrCanceled):
		if h.readiness.IsDraining() || r.Context().Err() == nil {
			writePromError(w, http.StatusServiceUnavailable, "canceled", "query cancelled") //nolint:misspell // Prometheus HTTP API v1 wire contract
			return
		}
		writePromError(w, statusClientClosedRequest, "canceled", "query cancelled") //nolint:misspell // Prometheus HTTP API v1 wire contract
	default:
		writePromError(w, http.StatusInternalServerError, "execution", "query execution failed")
	}
}

func (h *Handler) writeHistorySeriesError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, query.ErrHistoryDisabled):
		writeError(w, http.StatusServiceUnavailable, "history_disabled", "metric history is disabled")
	case errors.Is(err, query.ErrBadData):
		writeError(w, http.StatusBadRequest, "invalid_request", staticQueryErrorMsg(err, "invalid query request"))
	case errors.Is(err, query.ErrLimitExceeded), errors.Is(err, query.ErrExecution):
		writeError(w, http.StatusUnprocessableEntity, "query_limit_exceeded", staticQueryErrorMsg(err, "query limit exceeded"))
	case errors.Is(err, query.ErrTooManyConcurrent):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "limit_exceeded", "too many concurrent queries")
	case errors.Is(err, query.ErrTimeout):
		writeError(w, http.StatusGatewayTimeout, "query_timeout", "query timed out")
	case errors.Is(err, query.ErrCanceled):
		if h.readiness.IsDraining() || r.Context().Err() == nil {
			writeError(w, http.StatusServiceUnavailable, "query_canceled", "query cancelled") //nolint:misspell // cardiscope API wire contract
			return
		}
		writeError(w, statusClientClosedRequest, "query_canceled", "query cancelled") //nolint:misspell // cardiscope API wire contract
	default:
		writeError(w, http.StatusInternalServerError, "internal_error", "query execution failed")
	}
}

func writePromSuccess(w http.ResponseWriter, data any, warnings []string) {
	writeJSON(w, http.StatusOK, promSuccessEnvelope{
		Status:   "success",
		Data:     data,
		Warnings: warnings,
	})
}

func writePromSuccessRaw(w http.ResponseWriter, data json.RawMessage, warnings []string) {
	writeJSON(w, http.StatusOK, promSuccessRawEnvelope{
		Status:   "success",
		Data:     data,
		Warnings: warnings,
	})
}

func writePromError(w http.ResponseWriter, status int, errType, message string) {
	writeJSON(w, status, promErrorEnvelope{
		Status:    "error",
		ErrorType: errType,
		Error:     message,
	})
}
