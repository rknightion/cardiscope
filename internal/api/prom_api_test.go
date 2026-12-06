// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/query"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/session"
)

type promAPIErrorBody struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

type promAPISuccessBody struct {
	Status   string          `json:"status"`
	Data     json.RawMessage `json:"data"`
	Warnings []string        `json:"warnings"`
}

type historySeriesWireItem struct {
	Labels            map[string]string `json:"labels"`
	ActiveInCatalogue bool              `json:"active_in_catalogue"`
	RuleOutcome       string            `json:"rule_outcome"`
	LastTimestampMs   int64             `json:"last_timestamp_ms"`
	LatestValue       *string           `json:"latest_value,omitempty"`
}

type historySeriesWireResp struct {
	Total                   int                     `json:"total"`
	Page                    int                     `json:"page"`
	Limit                   int                     `json:"limit"`
	RulesRevision           uint64                  `json:"rules_revision"`
	CollapsedSeriesCount    int                     `json:"collapsed_series_count"`
	CapReached              bool                    `json:"cap_reached"`
	OverflowEstimatedSeries int64                   `json:"overflow_estimated_series"`
	History                 history.Status          `json:"history"`
	Items                   []historySeriesWireItem `json:"items"`
}

type promTestFixture struct {
	t         *testing.T
	cfg       config.Config
	histMgr   *history.Manager
	store     *session.Store
	readiness *selfobs.Readiness
	metrics   *selfobs.Metrics
	queryEng  *query.Engine
	handler   *Handler
	csrfWrap  http.Handler
	logBuf    *bytes.Buffer
	now       time.Time
}

func newPromTestFixture(t *testing.T, configure func(*config.Config)) *promTestFixture {
	t.Helper()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	if configure != nil {
		configure(&cfg)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	var (
		store    *session.Store
		histMgr  *history.Manager
		queryEng *query.Engine
	)
	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{
		ActiveSeries: func() int64 {
			if store == nil {
				return 0
			}
			return store.ActiveSeries()
		},
		ActiveSessions: func() int {
			if store == nil {
				return 0
			}
			return store.ActiveSessions()
		},
		HistoryDiskUsedBytes: func() int64 {
			if histMgr == nil {
				return 0
			}
			return histMgr.Stats().DiskUsedBytes
		},
		HistoryDiskCapBytes: func() int64 {
			if histMgr == nil {
				return 0
			}
			return histMgr.Stats().DiskCapBytes
		},
		HistoryActiveBufferBytes: func() int64 {
			if histMgr == nil {
				return 0
			}
			return histMgr.Stats().ActiveBufferBytes
		},
		HistoryQueriesInflight: func() int {
			if queryEng == nil {
				return 0
			}
			return queryEng.Inflight()
		},
	})

	var err error
	histMgr, err = history.NewManager(history.ManagerOptions{
		Config:   cfg,
		Observer: metrics,
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("history.NewManager: %v", err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	store = session.NewStore(session.StoreOptions{
		Config:   cfg,
		History:  histMgr,
		Observer: metrics,
		Logger:   logger,
		Now:      func() time.Time { return now },
	})
	queryEng = query.NewEngine(metrics)
	readiness := selfobs.NewReadiness()

	handler := NewHandler(Options{
		Store:         store,
		History:       histMgr,
		Query:         queryEng,
		Readiness:     readiness,
		Observer:      metrics,
		Logger:        logger,
		Now:           func() time.Time { return now },
		RetainSamples: histMgr.Enabled(),
	})

	t.Cleanup(func() {
		_ = queryEng.Close()
		store.Close()
		_ = histMgr.Close()
	})

	return &promTestFixture{
		t:         t,
		cfg:       cfg,
		histMgr:   histMgr,
		store:     store,
		readiness: readiness,
		metrics:   metrics,
		queryEng:  queryEng,
		handler:   handler,
		csrfWrap:  session.CSRF(handler),
		logBuf:    &logBuf,
		now:       now,
	}
}

type testFloatEntry struct {
	metric string
	extra  map[string]string
	tsMs   int64
	val    float64
	ex     map[string]string
	exVal  float64
	meta   *pipeline.MetricMetadata
}

func (f *promTestFixture) recordFloats(sess *session.Session, entries []testFloatEntry) {
	f.t.Helper()
	batch := &pipeline.Batch{
		SessionID:  sess.ID,
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: f.now,
	}
	for _, e := range entries {
		lbls := make([]pipeline.LabelPair, 0, len(e.extra)+1)
		lbls = append(lbls, pipeline.LabelPair{Name: "__name__", Value: e.metric})
		for k, v := range e.extra {
			lbls = append(lbls, pipeline.LabelPair{Name: k, Value: v})
		}
		sampleOff := uint32(len(batch.FloatSamples))
		batch.FloatSamples = append(batch.FloatSamples, pipeline.FloatSample{
			TimestampMs: e.tsMs,
			Value:       e.val,
		})
		sr := pipeline.SeriesRecord{
			Labels:         lbls,
			Metadata:       e.meta,
			SampleCount:    1,
			MinTimestampMs: e.tsMs,
			MaxTimestampMs: e.tsMs,
			HasTimestamp:   true,
			HasNonStale:    true,
			SamplesOff:     sampleOff,
			SamplesLen:     1,
		}
		if len(e.ex) > 0 {
			exLblOff := uint32(len(batch.ExemplarLabels))
			for k, v := range e.ex {
				batch.ExemplarLabels = append(batch.ExemplarLabels, pipeline.LabelPair{Name: k, Value: v})
			}
			exOff := uint32(len(batch.Exemplars))
			batch.Exemplars = append(batch.Exemplars, pipeline.Exemplar{
				TimestampMs: e.tsMs,
				Value:       e.exVal,
				LabelsOff:   exLblOff,
				LabelsLen:   uint32(len(e.ex)),
			})
			sr.ExemplarCount = 1
			sr.ExemplarsOff = exOff
			sr.ExemplarsLen = 1
		}
		batch.Series = append(batch.Series, sr)
	}
	pipe := &pipeline.Pipeline{
		Mode:      pipeline.ModePredictOnly,
		Evaluator: pipeline.NopEvaluator{},
		Forwarder: pipeline.NopForwarder{},
	}
	if _, err := pipe.ProcessWithRecorder(context.Background(), batch, sess.Recorder()); err != nil {
		f.t.Fatalf("recordFloats: %v", err)
	}
}

type testHistEntry struct {
	metric string
	extra  map[string]string
	tsMs   int64
	sum    float64
	count  uint64
}

func (f *promTestFixture) recordHistograms(sess *session.Session, entries []testHistEntry) {
	f.t.Helper()
	// Build a real PRW 2.0 wire payload and decode via ingest.DecodePRW2WithOptions
	// so internal/api tests stay completely free of prometheus/* imports.
	symIndex := map[string]uint64{"": 0}
	syms := []string{""}
	intern := func(s string) uint64 {
		if idx, ok := symIndex[s]; ok {
			return idx
		}
		idx := uint64(len(syms))
		syms = append(syms, s)
		symIndex[s] = idx
		return idx
	}

	var tsBlocks [][]byte
	for _, e := range entries {
		var packed []byte
		packed = protowire.AppendVarint(packed, intern("__name__"))
		packed = protowire.AppendVarint(packed, intern(e.metric))
		for k, v := range e.extra {
			packed = protowire.AppendVarint(packed, intern(k))
			packed = protowire.AppendVarint(packed, intern(v))
		}

		// PRW 2.0 Histogram: 1=count_int, 3=sum, 4=schema, 5=zero_threshold,
		// 11=positive_spans (1=offset sint32, 2=length uint32), 12=positive_deltas (packed sint64),
		// 15=timestamp.
		var span []byte
		span = protowire.AppendTag(span, 1, protowire.VarintType)
		span = protowire.AppendVarint(span, protowire.EncodeZigZag(0))
		span = protowire.AppendTag(span, 2, protowire.VarintType)
		span = protowire.AppendVarint(span, 2)

		firstBkt := int64(e.count / 2)
		secondDelta := int64(e.count) - firstBkt - firstBkt
		var deltas []byte
		deltas = protowire.AppendVarint(deltas, protowire.EncodeZigZag(firstBkt))
		deltas = protowire.AppendVarint(deltas, protowire.EncodeZigZag(secondDelta))

		var hb []byte
		hb = protowire.AppendTag(hb, 1, protowire.VarintType)
		hb = protowire.AppendVarint(hb, e.count)
		hb = protowire.AppendTag(hb, 3, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(e.sum))
		hb = protowire.AppendTag(hb, 4, protowire.VarintType)
		hb = protowire.AppendVarint(hb, protowire.EncodeZigZag(1))
		hb = protowire.AppendTag(hb, 5, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(0.001))
		hb = protowire.AppendTag(hb, 11, protowire.BytesType)
		hb = protowire.AppendBytes(hb, span)
		hb = protowire.AppendTag(hb, 12, protowire.BytesType)
		hb = protowire.AppendBytes(hb, deltas)
		hb = protowire.AppendTag(hb, 15, protowire.VarintType)
		hb = protowire.AppendVarint(hb, uint64(e.tsMs))

		// Metadata: 1=type(HISTOGRAM=3), 3=help_ref, 4=unit_ref
		var mb []byte
		mb = protowire.AppendTag(mb, 1, protowire.VarintType)
		mb = protowire.AppendVarint(mb, 3)
		mb = protowire.AppendTag(mb, 3, protowire.VarintType)
		mb = protowire.AppendVarint(mb, intern("request latency"))
		mb = protowire.AppendTag(mb, 4, protowire.VarintType)
		mb = protowire.AppendVarint(mb, intern("seconds"))

		var tsb []byte
		tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, packed)
		tsb = protowire.AppendTag(tsb, 3, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, hb)
		tsb = protowire.AppendTag(tsb, 5, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, mb)
		tsBlocks = append(tsBlocks, tsb)
	}

	var raw []byte
	for _, s := range syms {
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, s)
	}
	for _, tsb := range tsBlocks {
		raw = protowire.AppendTag(raw, 5, protowire.BytesType)
		raw = protowire.AppendBytes(raw, tsb)
	}

	decRes, err := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeNone, ingest.DecodeOptions{
		RetainSamples: true,
		MaxBatchBytes: config.MaxBatchBytes,
	})
	if err != nil {
		f.t.Fatalf("DecodePRW2WithOptions: %v", err)
	}
	if len(decRes.Batch.Series) != len(entries) || len(decRes.Batch.Histograms) != len(entries) {
		f.t.Fatalf("DecodePRW2WithOptions decoded %d series / %d histograms, want %d", len(decRes.Batch.Series), len(decRes.Batch.Histograms), len(entries))
	}
	decRes.Batch.SessionID = sess.ID
	decRes.Batch.ReceivedAt = f.now
	pipe := &pipeline.Pipeline{
		Mode:      pipeline.ModePredictOnly,
		Evaluator: pipeline.NopEvaluator{},
		Forwarder: pipeline.NopForwarder{},
	}
	if _, err := pipe.ProcessWithRecorder(context.Background(), decRes.Batch, sess.Recorder()); err != nil {
		f.t.Fatalf("recordHistograms: %v", err)
	}
}

func assertPromError(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantErrType string) promAPIErrorBody {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, wantStatus, rec.Body.String())
	}
	var body promAPIErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode prom error body %q: %v", rec.Body.String(), err)
	}
	if body.Status != "error" || body.ErrorType != wantErrType || body.Error == "" {
		t.Fatalf("prom error body = %+v, want status=error errorType=%q non-empty error", body, wantErrType)
	}
	return body
}

func assertPromSuccess(t *testing.T, rec *httptest.ResponseRecorder) promAPISuccessBody {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var body promAPISuccessBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode prom success body %q: %v", rec.Body.String(), err)
	}
	if body.Status != "success" {
		t.Fatalf("prom success status = %q, want success (body=%s)", body.Status, rec.Body.String())
	}
	return body
}

func TestPromAPIThreeScopeAuthAndUnmatchedFallback(t *testing.T) {
	adminToken := strings.Repeat("a", config.MinAdminTokenBytes)
	fix := newPromTestFixture(t, func(cfg *config.Config) {
		cfg.AdminToken = adminToken
		cfg.ResolvedAdminToken = adminToken
	})

	alpha, err := fix.store.Create(session.CreateSessionParams{ID: "team-alpha"})
	if err != nil {
		t.Fatalf("create team-alpha: %v", err)
	}
	beta, err := fix.store.Create(session.CreateSessionParams{ID: "team-beta"})
	if err != nil {
		t.Fatalf("create team-beta: %v", err)
	}

	tsMs := fix.now.UnixMilli()
	fix.recordFloats(alpha.Session, []testFloatEntry{
		{metric: "alpha_requests_total", extra: map[string]string{"env": "prod"}, tsMs: tsMs, val: 11},
	})
	fix.recordFloats(beta.Session, []testFloatEntry{
		{metric: "beta_requests_total", extra: map[string]string{"env": "staging"}, tsMs: tsMs, val: 22},
	})

	_, alphaCookie, err := fix.store.Login(alpha.SessionToken)
	if err != nil {
		t.Fatalf("login alpha: %v", err)
	}

	promPaths := []string{
		"/api/v1/sessions/team-alpha/prom/api/v1/query?query=alpha_requests_total",
		"/api/v1/sessions/team-alpha/prom/api/v1/metadata",
		"/api/v1/sessions/team-alpha/prom/api/v1/doesnotexist",
		"/api/v1/sessions/team-alpha/prom",
	}

	// 1. Unauthenticated -> 401 Prometheus JSON on all /prom/ paths including unmatched 404 fallback.
	for _, p := range promPaths {
		req := httptest.NewRequest(http.MethodGet, p, nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusUnauthorized, promErrTypeUnauthorized)
	}

	// 2. Session Ingest Bearer -> 403 Prometheus JSON on all /prom/ paths and 403 Cardiscope JSON on /history/series.
	for _, p := range promPaths {
		req := httptest.NewRequest(http.MethodGet, p, nil)
		req.Header.Set("Authorization", "Bearer "+alpha.IngestToken)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusForbidden, "forbidden")
	}
	{
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-alpha/history/series", strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+alpha.IngestToken)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("ingest token on /history/series status = %d, want 403", rec.Code)
		}
	}

	// 3. Cross-session Session Access (Bearer and cookie) -> 403 Prometheus JSON (including unmatched subpath!).
	for _, p := range []string{
		"/api/v1/sessions/team-beta/prom/api/v1/query?query=beta_requests_total",
		"/api/v1/sessions/team-beta/prom/api/v1/doesnotexist",
	} {
		reqB := httptest.NewRequest(http.MethodGet, p, nil)
		reqB.Header.Set("Authorization", "Bearer "+alpha.SessionToken)
		recB := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recB, reqB)
		assertPromError(t, recB, http.StatusForbidden, "forbidden")

		reqC := httptest.NewRequest(http.MethodGet, p, nil)
		reqC.AddCookie(alphaCookie)
		recC := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recC, reqC)
		assertPromError(t, recC, http.StatusForbidden, "forbidden")
	}

	// 4. Unknown session ID as Admin -> 404 Prometheus JSON.
	{
		req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/no-such-session/prom/api/v1/query?query=up", nil)
		req.Header.Set("Authorization", "Bearer "+adminToken)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusNotFound, "not_found")
	}

	// 5. Valid Admin & Session Access Bearer on unmatched /prom/ subpath -> 404 Prometheus JSON.
	for _, tok := range []string{adminToken, alpha.SessionToken} {
		for _, p := range []string{
			"/api/v1/sessions/team-alpha/prom/api/v1/doesnotexist",
			"/api/v1/sessions/team-alpha/prom",
		} {
			req := httptest.NewRequest(http.MethodGet, p, nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			fix.csrfWrap.ServeHTTP(rec, req)
			assertPromError(t, rec, http.StatusNotFound, "not_found")
		}
	}

	// 6. Session-scoped disk_used_bytes in POST /history/series: team-alpha and team-beta report independent usage.
	reqAlphaHist := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/team-alpha/history/series", strings.NewReader(`{}`))
	reqAlphaHist.Header.Set("Content-Type", "application/json")
	reqAlphaHist.Header.Set("Authorization", "Bearer "+alpha.SessionToken)
	recAlphaHist := httptest.NewRecorder()
	fix.csrfWrap.ServeHTTP(recAlphaHist, reqAlphaHist)
	if recAlphaHist.Code != http.StatusOK {
		t.Fatalf("alpha /history/series status = %d body=%s", recAlphaHist.Code, recAlphaHist.Body.String())
	}
	var alphaResp historySeriesWireResp
	if err := json.Unmarshal(recAlphaHist.Body.Bytes(), &alphaResp); err != nil {
		t.Fatalf("decode alpha /history/series: %v", err)
	}
	if alphaResp.Total != 1 || alphaResp.Items[0].Labels["__name__"] != "alpha_requests_total" || alphaResp.Items[0].LatestValue == nil || *alphaResp.Items[0].LatestValue != "11" {
		t.Fatalf("alpha /history/series = %+v, want only alpha_requests_total=11", alphaResp)
	}
	if alphaResp.History.DiskUsedBytes <= 0 || alphaResp.History.DiskCapEvictionsTotal != 0 {
		t.Fatalf("alpha history status = %+v, want DiskUsedBytes>0 and evictions=0", alphaResp.History)
	}
}

func TestPromAPIGuardOriginAndCSRFMatrix(t *testing.T) {
	badBrowserHeaders := []struct {
		name   string
		header map[string]string
	}{
		{"cross-site Sec-Fetch-Site", map[string]string{"Sec-Fetch-Site": "cross-site"}},
		{"same-site sibling-port Sec-Fetch-Site", map[string]string{"Sec-Fetch-Site": "same-site"}},
		{"unknown Sec-Fetch-Site", map[string]string{"Sec-Fetch-Site": "evil"}},
		{"Origin null", map[string]string{"Origin": "null"}},
		{"malformed Origin", map[string]string{"Origin": "not-a-valid-url"}},
		{"non-http Origin scheme", map[string]string{"Origin": "ftp://127.0.0.1:8080"}},
		{"Origin with path", map[string]string{"Origin": "http://127.0.0.1:8080/evil"}},
		{"Origin with bare trailing query", map[string]string{"Origin": "http://127.0.0.1:8080?"}},
		{"Origin with bare trailing fragment", map[string]string{"Origin": "http://127.0.0.1:8080#"}},
		{"Origin with bare query and fragment", map[string]string{"Origin": "http://127.0.0.1:8080?#"}},
		{"Origin sibling port mismatch", map[string]string{"Origin": "http://127.0.0.1:9090"}},
		{"Origin foreign host", map[string]string{"Origin": "http://evil.example.com:8080"}},
	}

	runGuardSuite := func(t *testing.T, mode string, configure func(*config.Config), authEnabled bool) {
		t.Helper()
		adminToken := strings.Repeat("b", config.MinAdminTokenBytes)
		fix := newPromTestFixture(t, func(cfg *config.Config) {
			if authEnabled {
				cfg.AdminToken = adminToken
				cfg.ResolvedAdminToken = adminToken
			}
			if configure != nil {
				configure(cfg)
			}
		})

		var (
			sessID      = config.DefaultSessionID
			bearerToken string
			cookie      *http.Cookie
		)
		if authEnabled {
			created, err := fix.store.Create(session.CreateSessionParams{ID: "team-guard"})
			if err != nil {
				t.Fatalf("create team-guard: %v", err)
			}
			sessID = created.Session.ID
			bearerToken = created.SessionToken
			_, cookie, err = fix.store.Login(created.SessionToken)
			if err != nil {
				t.Fatalf("login team-guard: %v", err)
			}
			fix.recordFloats(created.Session, []testFloatEntry{
				{metric: "guard_up", tsMs: fix.now.UnixMilli(), val: 1},
			})
		} else {
			sess, _ := fix.store.Get(config.DefaultSessionID)
			fix.recordFloats(sess, []testFloatEntry{
				{metric: "guard_up", tsMs: fix.now.UnixMilli(), val: 1},
			})
		}

		makeReq := func(method string) *http.Request {
			target := fmt.Sprintf("http://127.0.0.1:8080/api/v1/sessions/%s/prom/api/v1/query", sessID)
			if method == http.MethodGet {
				req := httptest.NewRequest(http.MethodGet, target+"?query=guard_up", nil)
				req.Host = "127.0.0.1:8080"
				return req
			}
			req := httptest.NewRequest(http.MethodPost, target, strings.NewReader("query=guard_up"))
			req.Host = "127.0.0.1:8080"
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			return req
		}

		// 1. Browser cross-site / sibling-port / Origin: null / malformed requests rejected on BOTH GET and POST.
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			for _, tc := range badBrowserHeaders {
				req := makeReq(method)
				if authEnabled {
					req.AddCookie(cookie)
					if method == http.MethodPost {
						req.Header.Set(session.HeaderCSRF, "1")
					}
				}
				for k, v := range tc.header {
					req.Header.Set(k, v)
				}
				rec := httptest.NewRecorder()
				fix.csrfWrap.ServeHTTP(rec, req)
				assertPromError(t, rec, http.StatusForbidden, "forbidden")
			}
		}

		// 2. Same-origin browser requests succeed (with X-Cardiscope-CSRF: 1 on POST in auth mode).
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			req := makeReq(method)
			req.Header.Set("Sec-Fetch-Site", "same-origin")
			req.Header.Set("Origin", "http://127.0.0.1:8080")
			if authEnabled {
				req.AddCookie(cookie)
				if method == http.MethodPost {
					req.Header.Set(session.HeaderCSRF, "1")
				}
			}
			rec := httptest.NewRecorder()
			fix.csrfWrap.ServeHTTP(rec, req)
			assertPromSuccess(t, rec)
		}

		// 3. POST with cardiscope_sid cookie present and NO X-Cardiscope-CSRF: 1 -> 403 in ALL modes!
		{
			req := makeReq(http.MethodPost)
			if cookie != nil {
				req.AddCookie(cookie)
			} else {
				req.AddCookie(&http.Cookie{Name: session.CookieName, Value: "synthetic-cookie"})
			}
			rec := httptest.NewRecorder()
			fix.csrfWrap.ServeHTTP(rec, req)
			assertPromError(t, rec, http.StatusForbidden, "forbidden")
		}

		// 4. Non-browser CLI/Grafana requests (no Origin, no Sec-Fetch-Site, no CSRF header) succeed on GET and POST!
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			req := makeReq(method)
			if authEnabled {
				req.Header.Set("Authorization", "Bearer "+bearerToken)
			}
			rec := httptest.NewRecorder()
			fix.csrfWrap.ServeHTTP(rec, req)
			assertPromSuccess(t, rec)
		}

		// 5. POST /history/series ALWAYS requires X-Cardiscope-CSRF: 1 (or Bearer) via session.CSRF.
		{
			target := fmt.Sprintf("http://127.0.0.1:8080/api/v1/sessions/%s/history/series", sessID)
			reqNoCSRF := httptest.NewRequest(http.MethodPost, target, strings.NewReader(`{}`))
			reqNoCSRF.Host = "127.0.0.1:8080"
			reqNoCSRF.Header.Set("Content-Type", "application/json")
			if authEnabled {
				reqNoCSRF.AddCookie(cookie)
			}
			recNoCSRF := httptest.NewRecorder()
			fix.csrfWrap.ServeHTTP(recNoCSRF, reqNoCSRF)
			if recNoCSRF.Code != http.StatusForbidden {
				t.Errorf("%s: POST /history/series without CSRF status = %d, want 403", mode, recNoCSRF.Code)
			}

			reqWithCSRF := httptest.NewRequest(http.MethodPost, target, strings.NewReader(`{}`))
			reqWithCSRF.Host = "127.0.0.1:8080"
			reqWithCSRF.Header.Set("Content-Type", "application/json")
			reqWithCSRF.Header.Set(session.HeaderCSRF, "1")
			if authEnabled {
				reqWithCSRF.AddCookie(cookie)
			}
			recWithCSRF := httptest.NewRecorder()
			fix.csrfWrap.ServeHTTP(recWithCSRF, reqWithCSRF)
			if recWithCSRF.Code != http.StatusOK {
				t.Errorf("%s: POST /history/series with CSRF status = %d, want 200 (body=%s)", mode, recWithCSRF.Code, recWithCSRF.Body.String())
			}
		}
	}

	t.Run("auth-enabled-cookie-and-bearer", func(t *testing.T) {
		runGuardSuite(t, "auth-enabled", nil, true)
	})
	t.Run("auth-disabled-loopback", func(t *testing.T) {
		runGuardSuite(t, "loopback", nil, false)
	})
	t.Run("auth-disabled-allow-unauthenticated", func(t *testing.T) {
		runGuardSuite(t, "allow-unauthenticated", func(cfg *config.Config) {
			cfg.Listen = "0.0.0.0:8080"
			cfg.AllowUnauthenticated = true
		}, false)
	})
}

func TestPromAPIAllEndpointsRuleModeAfterAndMetadata(t *testing.T) {
	fix := newPromTestFixture(t, nil)
	sess, _ := fix.store.Get(config.DefaultSessionID)

	t0 := fix.now.Add(-2 * time.Minute).UnixMilli()
	t1 := fix.now.Add(-1 * time.Minute).UnixMilli()
	t2 := fix.now.UnixMilli()

	// Seed 3 metrics:
	// - app_requests_total with 2 pods (collapses under rule_mode=after when pod is dropped, plus dynamic replace)
	// - debug_drop_total (dropped under rule_mode=after)
	// - http_latency_seconds (native histogram + exemplar + metadata)
	// - special_floats_gauge (NaN/+Inf/-Inf)
	reqMeta := &pipeline.MetricMetadata{
		FamilyName: "app_requests_total",
		Type:       pipeline.MetricTypeCounter,
		Help:       "Total application requests",
		Unit:       "requests",
	}
	dropMeta := &pipeline.MetricMetadata{
		FamilyName: "debug_drop_total",
		Type:       pipeline.MetricTypeGauge,
		Help:       "Debug gauge",
		Unit:       "",
	}
	for _, ts := range []int64{t0, t1, t2} {
		val := float64((ts - t0) / 1000)
		var ex map[string]string
		if ts == t2 {
			ex = map[string]string{"trace_id": "trace-abc-123"}
		}
		fix.recordFloats(sess, []testFloatEntry{
			{metric: "app_requests_total", extra: map[string]string{"env": "prod", "pod": "web-1", "http/method": "GET"}, tsMs: ts, val: 10 + val, ex: ex, exVal: 0.42, meta: reqMeta},
			{metric: "app_requests_total", extra: map[string]string{"env": "prod", "pod": "web-2", "http/method": "GET"}, tsMs: ts, val: 20 + val, meta: reqMeta},
			{metric: "debug_drop_total", extra: map[string]string{"env": "prod"}, tsMs: ts, val: 5, meta: dropMeta},
		})
		fix.recordHistograms(sess, []testHistEntry{
			{metric: "http_latency_seconds", extra: map[string]string{"env": "prod"}, tsMs: ts, sum: 12.5, count: 10},
		})
	}
	fix.recordFloats(sess, []testFloatEntry{
		{metric: "special_floats_gauge", extra: map[string]string{"kind": "nan"}, tsMs: t2, val: math.NaN()},
		{metric: "special_floats_gauge", extra: map[string]string{"kind": "pinf"}, tsMs: t2, val: math.Inf(1)},
		{metric: "special_floats_gauge", extra: map[string]string{"kind": "ninf"}, tsMs: t2, val: math.Inf(-1)},
	})

	// Configure rules: drop debug_drop_total, drop pod on app_requests_total,
	// multi-label replace, and dynamic $1 target_label replace (MutatesAllLabels() == true).
	rep := "env_$1"
	dynVal := "yes"
	_, rev, _, err := sess.SetRules(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_drop_total", MatchType: rules.MatchExact},
			{Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "app_requests_total", MatchType: rules.MatchExact, Label: "pod"},
			{
				Kind:         rules.KindReplace,
				Enabled:      true,
				SourceLabels: []string{"env", "http/method"},
				Regex:        "([^;]+);GET",
				TargetLabel:  "env_copy",
				Replacement:  &rep,
			},
			{
				Kind:         rules.KindReplace,
				Enabled:      true,
				SourceLabels: []string{"env"},
				Regex:        "(prod)",
				TargetLabel:  "dyn_$1",
				Replacement:  &dynVal,
			},
		},
	}, fix.now)
	if err != nil {
		t.Fatalf("SetRules: %v", err)
	}

	// 1. Instant /query (GET & POST): before vs after (with collapse warning).
	{
		form := url.Values{
			"query":     {"app_requests_total"},
			"time":      {fmt.Sprintf("%d", t2/1000)},
			"rule_mode": {"before"},
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/prom/api/v1/query", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		body := assertPromSuccess(t, rec)
		if !strings.Contains(string(body.Data), `"web-1"`) || !strings.Contains(string(body.Data), `"web-2"`) {
			t.Fatalf("before /query data = %s, want web-1 and web-2", string(body.Data))
		}
	}
	{
		q := url.Values{
			"query":     {"app_requests_total{env_copy=\"env_prod\",dyn_prod=\"yes\",env!=\"dev\"}"},
			"time":      {fmt.Sprintf("%d", t2/1000)},
			"rule_mode": {"after"},
		}
		req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query?"+q.Encode(), nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		body := assertPromSuccess(t, rec)
		if strings.Contains(string(body.Data), `"pod"`) || !strings.Contains(string(body.Data), `"env_prod"`) || !strings.Contains(string(body.Data), `"dyn_prod"`) {
			t.Fatalf("after /query data = %s, want pod dropped and env_copy=env_prod, dyn_prod=yes", string(body.Data))
		}
		if len(body.Warnings) == 0 {
			t.Errorf("expected collapse collision warning on rule_mode=after /query, got none")
		}
	}

	// 2. Range /query_range (POST).
	{
		form := url.Values{
			"query":     {"app_requests_total"},
			"start":     {fmt.Sprintf("%d", t0/1000)},
			"end":       {fmt.Sprintf("%d", t2/1000)},
			"step":      {"60s"},
			"rule_mode": {"after"},
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/prom/api/v1/query_range", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		body := assertPromSuccess(t, rec)
		if !strings.Contains(string(body.Data), `"resultType":"matrix"`) {
			t.Fatalf("/query_range data = %s, want matrix", string(body.Data))
		}
	}

	// 3. Discovery /series, /labels, /label/{name}/values (percent-encoded UTF-8 label name).
	{
		form := url.Values{"match[]": {"{__name__=~\".+\"}"}, "rule_mode": {"after"}}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/prom/api/v1/series", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		body := assertPromSuccess(t, rec)
		if strings.Contains(string(body.Data), "debug_drop_total") {
			t.Errorf("rule_mode=after /series still contained dropped debug_drop_total: %s", string(body.Data))
		}
	}
	{
		req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/labels?rule_mode=after", nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		body := assertPromSuccess(t, rec)
		if !strings.Contains(string(body.Data), `"env_copy"`) {
			t.Errorf("rule_mode=after /labels missing env_copy: %s", string(body.Data))
		}
	}
	{
		req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/label/http%2Fmethod/values", nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		body := assertPromSuccess(t, rec)
		if string(body.Data) != `["GET"]` {
			t.Errorf("/label/http%%2Fmethod/values data = %s, want [\"GET\"]", string(body.Data))
		}
	}

	// 4. /query_exemplars under rule_mode=after: seriesLabels relabelled, exemplar trace_id unmodified.
	{
		form := url.Values{"query": {"rate(app_requests_total[5m])"}, "rule_mode": {"after"}}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/prom/api/v1/query_exemplars", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		body := assertPromSuccess(t, rec)
		if !strings.Contains(string(body.Data), `"trace-abc-123"`) || !strings.Contains(string(body.Data), `"env_prod"`) {
			t.Errorf("/query_exemplars after data = %s, want unmodified trace-abc-123 and relabelled env_prod", string(body.Data))
		}
	}

	// 5. /metadata: live Catalogue metadata, ignores rule_mode=after, supports metric & limit.
	{
		req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/metadata?rule_mode=after", nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		body := assertPromSuccess(t, rec)
		var meta map[string][]promMetadataEntry
		if err := json.Unmarshal(body.Data, &meta); err != nil {
			t.Fatalf("decode metadata: %v", err)
		}
		if len(meta["debug_drop_total"]) != 1 || meta["debug_drop_total"][0].Type != "gauge" {
			t.Errorf("/metadata should ignore rule_mode and include debug_drop_total: %+v", meta)
		}
		if len(meta["app_requests_total"]) != 1 || meta["app_requests_total"][0].Help != "Total application requests" {
			t.Errorf("/metadata app_requests_total = %+v", meta["app_requests_total"])
		}

		// Filter by exact metric name.
		reqOne := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/metadata?metric=app_requests_total", nil)
		recOne := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recOne, reqOne)
		bodyOne := assertPromSuccess(t, recOne)
		var metaOne map[string][]promMetadataEntry
		_ = json.Unmarshal(bodyOne.Data, &metaOne)
		if len(metaOne) != 1 || len(metaOne["app_requests_total"]) != 1 {
			t.Errorf("/metadata?metric=app_requests_total = %+v", metaOne)
		}

		// limit=1 returns exactly 1 metric.
		reqLim := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/metadata?limit=1", nil)
		recLim := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recLim, reqLim)
		bodyLim := assertPromSuccess(t, recLim)
		var metaLim map[string][]promMetadataEntry
		_ = json.Unmarshal(bodyLim.Data, &metaLim)
		if len(metaLim) != 1 {
			t.Errorf("/metadata?limit=1 returned %d metrics, want 1", len(metaLim))
		}
	}

	// 6. POST /history/series before & after: rules_revision, collapsed_series_count, active_in_catalogue, JSONFloat.
	{
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", strings.NewReader(`{"metric":"special_floats_gauge"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("/history/series special floats status = %d body=%s", rec.Code, rec.Body.String())
		}
		rawBody := rec.Body.String()
		for _, want := range []string{`"NaN"`, `"+Inf"`, `"-Inf"`} {
			if !strings.Contains(rawBody, want) {
				t.Errorf("/history/series missing %s in %s", want, rawBody)
			}
		}
	}
	{
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", strings.NewReader(`{"rule_mode":"after","metric":"app_requests_total"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("/history/series after status = %d body=%s", rec.Code, rec.Body.String())
		}
		var resp historySeriesWireResp
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode /history/series after: %v", err)
		}
		if resp.RulesRevision != rev || resp.Total != 1 || resp.CollapsedSeriesCount != 1 {
			t.Fatalf("/history/series after = {rev:%d total:%d collapsed:%d}, want {%d 1 1}", resp.RulesRevision, resp.Total, resp.CollapsedSeriesCount, rev)
		}
		if len(resp.Items) != 1 || !resp.Items[0].ActiveInCatalogue || resp.Items[0].RuleOutcome != "mutated" {
			t.Fatalf("/history/series after item = %+v, want active_in_catalogue=true rule_outcome=mutated", resp.Items)
		}
	}
}

func TestPromAPIContentFreeErrorsAndSlog(t *testing.T) {
	fix := newPromTestFixture(t, nil)
	sess, _ := fix.store.Get(config.DefaultSessionID)

	tsMs := fix.now.UnixMilli()
	secretA := "secret-label-value-alpha-999"
	secretB := "secret-label-value-beta-888"
	fix.recordFloats(sess, []testFloatEntry{
		{metric: "m2m_left_total", extra: map[string]string{"k": "same", "tag": secretA}, tsMs: tsMs, val: 1},
		{metric: "m2m_left_total", extra: map[string]string{"k": "same", "tag": "other-a"}, tsMs: tsMs, val: 2},
		{metric: "m2m_right_total", extra: map[string]string{"k": "same", "tag": secretB}, tsMs: tsMs, val: 3},
		{metric: "m2m_right_total", extra: map[string]string{"k": "same", "tag": "other-b"}, tsMs: tsMs, val: 4},
	})

	form := url.Values{
		"query": {"m2m_left_total + on(k) m2m_right_total"},
		"time":  {fmt.Sprintf("%d", tsMs/1000)},
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/prom/api/v1/query", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	fix.csrfWrap.ServeHTTP(rec, req)

	errBody := assertPromError(t, rec, http.StatusUnprocessableEntity, "execution")
	for _, secret := range []string{secretA, secretB, "other-a", "other-b", "m2m_left_total", "m2m_right_total"} {
		if strings.Contains(rec.Body.String(), secret) {
			t.Errorf("HTTP error response leaked %q: %s", secret, rec.Body.String())
		}
		if strings.Contains(fix.logBuf.String(), secret) {
			t.Errorf("slog output leaked %q: %s", secret, fix.logBuf.String())
		}
	}
	if errBody.Error == "" {
		t.Error("expected static non-empty error message")
	}
}

func TestPromAPIStatusTableCapsGuardrailsAndCancellation(t *testing.T) {
	fix := newPromTestFixture(t, nil)
	sess, _ := fix.store.Get(config.DefaultSessionID)
	tsMs := fix.now.UnixMilli()

	// Seed 12 native histogram series for raw-histogram guardrail checks.
	histEntries := make([]testHistEntry, 0, 12)
	for i := range 12 {
		histEntries = append(histEntries, testHistEntry{metric: "raw_hist_seconds", extra: map[string]string{"inst": fmt.Sprintf("i-%02d", i)}, tsMs: tsMs, sum: 10, count: 5})
	}
	fix.recordHistograms(sess, histEntries)

	// 1. 405 bad_data on GET-only /metadata, /label/{name}/values, and PUT on /query.
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/api/v1/sessions/default/prom/api/v1/metadata"},
		{http.MethodPost, "/api/v1/sessions/default/prom/api/v1/label/inst/values"},
		{http.MethodPut, "/api/v1/sessions/default/prom/api/v1/query"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusMethodNotAllowed, "bad_data")
		if rec.Header().Get("Allow") == "" {
			t.Errorf("%s %s missing Allow header", tc.method, tc.path)
		}
	}

	// 2. 415 bad_data on POST /prom/ with non-form Content-Type or missing Content-Type.
	for _, ct := range []string{"", "application/json", "text/plain"} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/prom/api/v1/query", strings.NewReader("query=up"))
		if ct != "" {
			req.Header.Set("Content-Type", ct)
		}
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusUnsupportedMediaType, "bad_data")
	}

	// 3. 413 on > 64 KiB POST body for both /prom/ (bad_data) and /history/series (payload_too_large).
	bigBody := "query=" + strings.Repeat("a", config.MaxQueryBodyBytes+10)
	{
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/prom/api/v1/query", strings.NewReader(bigBody))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusRequestEntityTooLarge, "bad_data")
	}
	{
		bigJSON := `{"metric":"` + strings.Repeat("a", config.MaxQueryBodyBytes+10) + `"}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", strings.NewReader(bigJSON))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("/history/series > 64 KiB status = %d, want 413", rec.Code)
		}
	}

	// 4. 400 bad_data on GET query > 16 KiB, steps > 1200, invalid limit, missing match[], invalid rule_mode.
	{
		bigQ := "query=" + strings.Repeat("a", config.MaxQueryGetBytes+10)
		req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query?"+bigQ, nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusBadRequest, "bad_data")
	}
	{
		q := url.Values{
			"query": {"raw_hist_seconds"},
			"start": {"1700000000"},
			"end":   {"1700002000"},
			"step":  {"1s"}, // 2001 steps > 1200
		}
		req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query_range?"+q.Encode(), nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusBadRequest, "bad_data")
	}
	for _, target := range []string{
		"/api/v1/sessions/default/prom/api/v1/query?query=raw_hist_seconds&limit=-1",
		"/api/v1/sessions/default/prom/api/v1/query?query=raw_hist_seconds&limit=501",
		"/api/v1/sessions/default/prom/api/v1/series",
		"/api/v1/sessions/default/prom/api/v1/query?query=raw_hist_seconds&rule_mode=bogus",
		"/api/v1/sessions/default/prom/api/v1/metadata?limit=501",
	} {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusBadRequest, "bad_data")
	}

	// 5. Explicit page=0 / limit=0 / limit=201 on POST /history/series -> 400 invalid_request.
	for _, payload := range []string{`{"page":0}`, `{"limit":0}`, `{"limit":201}`, `{"rule_mode":"bogus"}`} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(session.HeaderCSRF, "1")
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("/history/series %s status = %d, want 400", payload, rec.Code)
		}
	}

	// 6. Raw native histogram guardrails:
	//    - 12 series without limit -> 422 execution
	//    - explicit limit=5 <= 10 -> 200 OK
	//    - limit=0 on /series -> default 500 -> 200 OK
	//    - > 120 steps on /query_range -> 422 execution
	{
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/sessions/default/prom/api/v1/query?query=raw_hist_seconds&time=%d", tsMs/1000), nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusUnprocessableEntity, "execution")
	}
	{
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/sessions/default/prom/api/v1/query?query=raw_hist_seconds&time=%d&limit=5", tsMs/1000), nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromSuccess(t, rec)
	}
	{
		req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/series?match[]=raw_hist_seconds&limit=0", nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromSuccess(t, rec)
	}
	{
		q := url.Values{
			"query": {`raw_hist_seconds{inst="i-00"}`},
			"start": {fmt.Sprintf("%d", (tsMs/1000)-130)},
			"end":   {fmt.Sprintf("%d", tsMs/1000)},
			"step":  {"1s"}, // 131 steps > 120 raw histogram step cap
		}
		req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query_range?"+q.Encode(), nil)
		rec := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(rec, req)
		assertPromError(t, rec, http.StatusUnprocessableEntity, "execution")
	}

	// 7. MaxConcurrentQueries (4) saturation -> 429 unavailable + Retry-After: 1 on /prom/,
	//    and 429 limit_exceeded + Retry-After: 1 on /history/series.
	{
		release := make(chan struct{})
		entered := make(chan struct{}, config.MaxConcurrentQueries)
		var wg sync.WaitGroup
		for range config.MaxConcurrentQueries {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = fix.queryEng.RunAdmitted(context.Background(), "metadata", time.Second, func(context.Context) error {
					entered <- struct{}{}
					<-release
					return nil
				})
			}()
		}
		for range config.MaxConcurrentQueries {
			<-entered
		}

		reqProm := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query?query=raw_hist_seconds&limit=1", nil)
		recProm := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recProm, reqProm)
		assertPromError(t, recProm, http.StatusTooManyRequests, "unavailable")
		if recProm.Header().Get("Retry-After") != "1" {
			t.Errorf("/prom/ 429 Retry-After = %q, want 1", recProm.Header().Get("Retry-After"))
		}

		reqHist := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", strings.NewReader(`{}`))
		reqHist.Header.Set("Content-Type", "application/json")
		reqHist.Header.Set(session.HeaderCSRF, "1")
		recHist := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recHist, reqHist)
		if recHist.Code != http.StatusTooManyRequests || recHist.Header().Get("Retry-After") != "1" {
			t.Errorf("/history/series 429 status=%d Retry-After=%q, want 429/1", recHist.Code, recHist.Header().Get("Retry-After"))
		}

		close(release)
		wg.Wait()
	}

	// 8. Timeout -> 504 timeout on /prom/ and 504 query_timeout on /history/series.
	{
		expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()

		reqProm := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query?query=raw_hist_seconds&limit=1", nil).WithContext(expiredCtx)
		recProm := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recProm, reqProm)
		assertPromError(t, recProm, http.StatusGatewayTimeout, "timeout")

		reqHist := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", strings.NewReader(`{}`)).WithContext(expiredCtx)
		reqHist.Header.Set("Content-Type", "application/json")
		reqHist.Header.Set(session.HeaderCSRF, "1")
		recHist := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recHist, reqHist)
		if recHist.Code != http.StatusGatewayTimeout {
			t.Errorf("/history/series expired ctx status = %d, want 504", recHist.Code)
		}
	}

	// 9. Client cancellation -> 499 canceled vs server draining -> 503 unavailable / draining.
	{
		cctx, cancel := context.WithCancel(context.Background())
		cancel()

		reqProm := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query?query=raw_hist_seconds&limit=1", nil).WithContext(cctx)
		recProm := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recProm, reqProm)
		assertPromError(t, recProm, statusClientClosedRequest, "canceled") //nolint:misspell // Prometheus contract

		reqHist := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", strings.NewReader(`{}`)).WithContext(cctx)
		reqHist.Header.Set("Content-Type", "application/json")
		reqHist.Header.Set(session.HeaderCSRF, "1")
		recHist := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recHist, reqHist)
		if recHist.Code != statusClientClosedRequest {
			t.Errorf("/history/series client cancel status = %d, want 499", recHist.Code)
		}

		// Server-initiated cancel (e.g., Session.Purge cancelling internal query while client
		// request context is still live) -> 503 canceled / query_canceled.
		liveReq := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query?query=up", nil)
		recServerCancelProm := httptest.NewRecorder()
		fix.handler.writePromQueryError(recServerCancelProm, liveReq, query.ErrCanceled)
		assertPromError(t, recServerCancelProm, http.StatusServiceUnavailable, "canceled") //nolint:misspell // Prometheus contract

		recServerCancelHist := httptest.NewRecorder()
		fix.handler.writeHistorySeriesError(recServerCancelHist, liveReq, query.ErrCanceled)
		if recServerCancelHist.Code != http.StatusServiceUnavailable {
			t.Errorf("/history/series server cancel status = %d, want 503", recServerCancelHist.Code)
		}
		var scErr ErrorResponse
		if err := json.Unmarshal(recServerCancelHist.Body.Bytes(), &scErr); err != nil || scErr.Error.Code != "query_canceled" { //nolint:misspell // cardiscope wire contract
			t.Errorf("/history/series server cancel body = %s, want code=query_canceled", recServerCancelHist.Body.String())
		}

		// Server-initiated cancel during readiness drain -> 503.
		fix.readiness.SetDraining()
		recDrainCancelProm := httptest.NewRecorder()
		fix.handler.writePromQueryError(recDrainCancelProm, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query", nil).WithContext(cctx), query.ErrCanceled)
		assertPromError(t, recDrainCancelProm, http.StatusServiceUnavailable, "canceled") //nolint:misspell // Prometheus contract

		recDrainProm := httptest.NewRecorder()
		fix.csrfWrap.ServeHTTP(recDrainProm, httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query?query=raw_hist_seconds&limit=1", nil))
		assertPromError(t, recDrainProm, http.StatusServiceUnavailable, "unavailable")

		recDrainHist := httptest.NewRecorder()
		reqDrainHist := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", strings.NewReader(`{}`))
		reqDrainHist.Header.Set("Content-Type", "application/json")
		reqDrainHist.Header.Set(session.HeaderCSRF, "1")
		fix.csrfWrap.ServeHTTP(recDrainHist, reqDrainHist)
		if recDrainHist.Code != http.StatusServiceUnavailable {
			t.Errorf("/history/series draining status = %d, want 503", recDrainHist.Code)
		}
		fix.readiness.SetReady()
	}
}

func TestPromAPIHistoryDisabledReturns503(t *testing.T) {
	fix := newPromTestFixture(t, func(cfg *config.Config) {
		cfg.HistoryRetention = 0
		cfg.DataDir = ""
	})

	reqProm := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/default/prom/api/v1/query?query=up", nil)
	recProm := httptest.NewRecorder()
	fix.csrfWrap.ServeHTTP(recProm, reqProm)
	assertPromError(t, recProm, http.StatusServiceUnavailable, "unavailable")

	reqHist := httptest.NewRequest(http.MethodPost, "/api/v1/sessions/default/history/series", strings.NewReader(`{}`))
	reqHist.Header.Set("Content-Type", "application/json")
	reqHist.Header.Set(session.HeaderCSRF, "1")
	recHist := httptest.NewRecorder()
	fix.csrfWrap.ServeHTTP(recHist, reqHist)
	if recHist.Code != http.StatusServiceUnavailable {
		t.Fatalf("disabled /history/series status = %d, want 503", recHist.Code)
	}
	var errResp ErrorResponse
	if err := json.Unmarshal(recHist.Body.Bytes(), &errResp); err != nil || errResp.Error.Code != "history_disabled" {
		t.Fatalf("disabled /history/series body = %s, want history_disabled", recHist.Body.String())
	}
}

func TestPromAPIGuardTLSOriginSchemeEnforcement(t *testing.T) {
	fix := newPromTestFixture(t, nil)
	sess, _ := fix.store.Get(config.DefaultSessionID)
	fix.recordFloats(sess, []testFloatEntry{
		{metric: "tls_origin_up", tsMs: fix.now.UnixMilli(), val: 1},
	})

	cases := []struct {
		name       string
		isTLS      bool
		reqHost    string
		origin     string
		wantStatus int
	}{
		{"TLS rejects cross-scheme http origin on explicit port", true, "127.0.0.1:8443", "http://127.0.0.1:8443", http.StatusForbidden},
		{"TLS rejects cross-scheme http origin on default port", true, "example.com", "http://example.com", http.StatusForbidden},
		{"TLS accepts matching https origin on explicit port", true, "127.0.0.1:8443", "https://127.0.0.1:8443", http.StatusOK},
		{"TLS accepts matching https origin on default 443 port", true, "example.com", "https://example.com:443", http.StatusOK},
		{"TLS rejects https origin with wrong port", true, "127.0.0.1:8443", "https://127.0.0.1:9443", http.StatusForbidden},
		{"plaintext preserves https origin for reverse proxy", false, "example.com", "https://example.com", http.StatusOK},
		{"plaintext accepts matching http origin", false, "127.0.0.1:8080", "http://127.0.0.1:8080", http.StatusOK},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, method := range []string{http.MethodGet, http.MethodPost} {
				target := "/api/v1/sessions/default/prom/api/v1/query"
				var req *http.Request
				if method == http.MethodGet {
					req = httptest.NewRequest(http.MethodGet, target+"?query=tls_origin_up", nil)
				} else {
					req = httptest.NewRequest(http.MethodPost, target, strings.NewReader("query=tls_origin_up"))
					req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				}
				req.Host = tc.reqHost
				req.Header.Set("Origin", tc.origin)
				if tc.isTLS {
					req.TLS = &tls.ConnectionState{Version: tls.VersionTLS13}
				}
				rec := httptest.NewRecorder()
				fix.csrfWrap.ServeHTTP(rec, req)
				if tc.wantStatus == http.StatusForbidden {
					assertPromError(t, rec, http.StatusForbidden, "forbidden")
				} else {
					assertPromSuccess(t, rec)
				}
			}
		})
	}
}
