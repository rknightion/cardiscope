// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/scrape"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/workspace"
)

// The privacy canary (#18, docs/design.md Section 15): every snapshot test
// env seeds this metric name and label value. They must reach an exported
// file and never the env's captured slog output, GET /metrics, or any error
// body; newSnapEnv checks the last three when the test ends.
const (
	canaryMetric = "canary_snapshot_c4f1_total"
	canaryValue  = "canary-value-9e27"
)

const (
	snapExportPath = "/api/v1/workspace/snapshot"
	snapImportPath = "/api/v1/workspace/import"
	snapHost       = "127.0.0.1:8080"
	snapFileName   = "cardiscope-snapshot.v1.ndjson.gz"
)

var snapT0 = time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)

// lockedBuffer is a bytes.Buffer safe for a logger written from handler
// goroutines while the test reads it.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// fakeTargets is a LifecycleHook reporting n interval scrape targets.
type fakeTargets struct{ n int }

func (fakeTargets) CancelInflight()      {}
func (fakeTargets) Close()               {}
func (f fakeTargets) ActiveTargets() int { return f.n }

type snapEnvOpts struct {
	// token enables shared-token auth; without one the handler sits behind
	// workspace.HostGuard, as cmd/cardiscope wires a loopback instance.
	token            string
	maxSeries        int
	snapshotMaxBytes int64
	hook             workspace.LifecycleHook
	scraper          bool // a scrape manager serves the scrape routes and is the lifecycle hook
	forwarding       bool // -forward-url is configured
}

// snapEnv is one workspace behind the API handler wired as cmd/cardiscope
// wires /api/v1/, with its slog output, self-metrics, and every non-2xx
// response body captured for the privacy canary.
type snapEnv struct {
	t       *testing.T
	ws      *workspace.Workspace
	api     *Handler
	h       http.Handler
	logs    *lockedBuffer
	metrics *selfobs.Metrics

	mu     sync.Mutex
	bodies []string
}

func newSnapEnv(t *testing.T, o snapEnvOpts) *snapEnv {
	t.Helper()
	cfg := config.Defaults()
	if o.token != "" {
		cfg.AuthToken = o.token
		cfg.ResolvedAuthToken = o.token
	}
	if o.maxSeries > 0 {
		cfg.MaxSeriesGlobal = o.maxSeries
	}
	if o.snapshotMaxBytes > 0 {
		cfg.SnapshotMaxBytes = o.snapshotMaxBytes
	}
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var ws *workspace.Workspace
	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{
		ActiveSeries: func() int64 {
			if ws == nil {
				return 0
			}
			return ws.ActiveSeries()
		},
	})
	limiter := ingest.NewLimiter()
	pipe := &pipeline.Pipeline{}
	readiness := selfobs.NewReadiness()
	hook := o.hook
	var mgr *scrape.Manager
	if o.scraper {
		pol, err := scrape.ParsePolicy([]string{"198.51.100.10"}, false)
		if err != nil {
			t.Fatalf("ParsePolicy: %v", err)
		}
		mgr = scrape.NewManager(scrape.ManagerOptions{
			Policy:         pol,
			Limiter:        limiter,
			Pipeline:       pipe,
			Readiness:      readiness,
			Observer:       metrics,
			ScrapeObserver: metrics,
			Logger:         logger,
		})
		t.Cleanup(mgr.Close)
		hook = mgr
	}
	ws = workspace.New(workspace.Options{
		Config:        cfg,
		LifecycleHook: hook,
		Observer:      metrics,
		Logger:        logger,
		Now:           func() time.Time { return snapT0 },
	})
	t.Cleanup(ws.Close)
	var fwd ForwardingStatus
	if o.forwarding {
		fwd = ForwardingStatus{Configured: true, Mode: "preview", Protocol: "auto"}
	}
	apiHandler := NewHandler(Options{
		Workspace:        ws,
		Scraper:          mgr,
		Limiter:          limiter,
		Pipeline:         pipe,
		Readiness:        readiness,
		Observer:         metrics,
		Logger:           logger,
		Now:              func() time.Time { return snapT0 },
		Forwarding:       fwd,
		MaxSeries:        cfg.MaxSeriesGlobal,
		SnapshotMaxBytes: cfg.SnapshotMaxBytes,
	})
	h := workspace.CSRF(apiHandler)
	if o.token == "" {
		h = workspace.HostGuard(nil, h)
	}
	e := &snapEnv{t: t, ws: ws, api: apiHandler, h: h, logs: logs, metrics: metrics}
	t.Cleanup(e.assertCanaryContained)
	return e
}

// seed records three series of two metrics; one series carries the canary
// metric name and label value.
func (e *snapEnv) seed() {
	e.t.Helper()
	ser := func(name string, mtype pipeline.MetricType, help string, kv ...string) pipeline.SeriesRecord {
		labels := []pipeline.LabelPair{{Name: "__name__", Value: name}}
		for i := 0; i+1 < len(kv); i += 2 {
			labels = append(labels, pipeline.LabelPair{Name: kv[i], Value: kv[i+1]})
		}
		return pipeline.SeriesRecord{
			Labels:      labels,
			SampleCount: 4,
			HasNonStale: true,
			Metadata:    &pipeline.MetricMetadata{FamilyName: name, Type: mtype, Help: help},
		}
	}
	seedBatch(e.t, e.ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{
		ser(canaryMetric, pipeline.MetricTypeCounter, "Requests served.", "instance", "192.0.2.10:9100", "path", canaryValue),
		ser(canaryMetric, pipeline.MetricTypeCounter, "Requests served.", "instance", "192.0.2.11:9100", "path", "/healthz"),
		ser("queue_jobs", pipeline.MetricTypeGauge, "Jobs waiting.", "queue", "q1"),
	})
	if e.ws.ActiveSeries() == 0 {
		e.t.Fatal("seeded no series")
	}
}

type reqOpt func(*http.Request)

func header(k, v string) reqOpt { return func(r *http.Request) { r.Header.Set(k, v) } }

func withHost(h string) reqOpt { return func(r *http.Request) { r.Host = h } }

func withCookie(c *http.Cookie) reqOpt { return func(r *http.Request) { r.AddCookie(c) } }

var (
	gzipType = header("Content-Type", "application/gzip")
	csrf     = header(workspace.HeaderCSRF, "1")
)

// do serves one request with a loopback Host and keeps any non-2xx body for
// the privacy canary.
func (e *snapEnv) do(method, target string, body io.Reader, opts ...reqOpt) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, body)
	req.Host = snapHost
	for _, o := range opts {
		o(req)
	}
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	if rec.Code >= 300 {
		e.mu.Lock()
		e.bodies = append(e.bodies, rec.Body.String())
		e.mu.Unlock()
	}
	return rec
}

func (e *snapEnv) importFile(data []byte, query string, opts ...reqOpt) *httptest.ResponseRecorder {
	return e.do(http.MethodPost, snapImportPath+query, bytes.NewReader(data), append([]reqOpt{gzipType, csrf}, opts...)...)
}

// exportOK exports the workspace and returns the file.
func (e *snapEnv) exportOK(opts ...reqOpt) []byte {
	e.t.Helper()
	rec := e.do(http.MethodGet, snapExportPath, nil, opts...)
	if rec.Code != http.StatusOK {
		e.t.Fatalf("GET %s status = %d (%s)", snapExportPath, rec.Code, rec.Body.String())
	}
	return rec.Body.Bytes()
}

func (e *snapEnv) metricsText() string {
	var b bytes.Buffer
	e.metrics.WritePrometheus(&b)
	return b.String()
}

// opCount returns the cardiscope_snapshot_operations_total sample for op and
// outcome, or -1 when the series is absent.
func (e *snapEnv) opCount(op, outcome string) int {
	prefix := fmt.Sprintf("cardiscope_snapshot_operations_total{op=%q,outcome=%q} ", op, outcome)
	for _, line := range strings.Split(e.metricsText(), "\n") {
		if rest, ok := strings.CutPrefix(line, prefix); ok {
			var n int
			if _, err := fmt.Sscanf(rest, "%d", &n); err == nil {
				return n
			}
		}
	}
	return -1
}

// assertCanaryContained is the privacy canary's negative half.
func (e *snapEnv) assertCanaryContained() {
	e.t.Helper()
	e.mu.Lock()
	bodies := append([]string(nil), e.bodies...)
	e.mu.Unlock()
	places := map[string]string{"slog output": e.logs.String(), "GET /metrics": e.metricsText()}
	for i, b := range bodies {
		places[fmt.Sprintf("error body %d", i)] = b
	}
	for where, text := range places {
		for _, c := range []string{canaryMetric, canaryValue} {
			if strings.Contains(text, c) {
				e.t.Errorf("%s contains the canary %q", where, c)
			}
		}
	}
}

// signalReader closes first on its first Read.
type signalReader struct {
	r     io.Reader
	first chan struct{}
	once  sync.Once
}

func (s *signalReader) Read(p []byte) (int, error) {
	s.once.Do(func() { close(s.first) })
	return s.r.Read(p)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func gunzipLines(t *testing.T, data []byte) []string {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("gzip: %v", err)
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("gunzip: %v", err)
	}
	return strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
}

func gzLines(lines ...string) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, l := range lines {
		_, _ = io.WriteString(zw, l+"\n")
	}
	_ = zw.Close()
	return buf.Bytes()
}

func editRecord(t *testing.T, line string, fn func(m map[string]any)) string {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		t.Fatal(err)
	}
	fn(m)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func seriesRecord(labels ...string) string {
	b, _ := json.Marshal(map[string]any{"type": "series", "labels": labels})
	return string(b)
}

func insertLines(lines []string, i int, l ...string) []string {
	out := append([]string(nil), lines[:i]...)
	out = append(out, l...)
	return append(out, lines[i:]...)
}

func decodeJSON(t *testing.T, rec *httptest.ResponseRecorder, v any) {
	t.Helper()
	if err := json.Unmarshal(rec.Body.Bytes(), v); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var env ErrorResponse
	decodeJSON(t, rec, &env)
	return env.Error.Code
}

// snapshotWire is the wire form of WorkspaceSummary.snapshot.
type snapshotWire struct {
	CapturedAt    time.Time `json:"captured_at"`
	ExportedAt    time.Time `json:"exported_at"`
	ImportedAt    time.Time `json:"imported_at"`
	SourceVersion string    `json:"source_version"`
	FormatVersion int       `json:"format_version"`
}

type importWire struct {
	Workspace map[string]json.RawMessage `json:"workspace"`
	Series    int64                      `json:"series"`
	Metrics   int                        `json:"metrics"`
}

func summaryWorkspace(t *testing.T, e *snapEnv) map[string]json.RawMessage {
	t.Helper()
	rec := e.do(http.MethodGet, "/api/v1/summary", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/summary status = %d", rec.Code)
	}
	var s struct {
		Workspace map[string]json.RawMessage `json:"workspace"`
	}
	decodeJSON(t, rec, &s)
	return s.Workspace
}

// TestSnapshotExportImportRoundTrip: an export streams the captured series
// (canary included) with the fixed download headers; importing it into
// another instance replaces that workspace's data, reports the snapshot in
// the summary until a reset, and re-exporting keeps captured_at.
func TestSnapshotExportImportRoundTrip(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{})
	src.seed()
	if _, _, _, err := src.ws.SetRules(rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules:         []rules.Rule{{Kind: rules.KindDropMetric, Enabled: true, Metric: "queue_jobs", MatchType: rules.MatchExact}},
	}, snapT0); err != nil {
		t.Fatalf("SetRules: %v", err)
	}

	rec := src.do(http.MethodGet, snapExportPath, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("export status = %d (%s)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/gzip" {
		t.Errorf("export Content-Type = %q, want application/gzip", ct)
	}
	if cd := rec.Header().Get("Content-Disposition"); cd != `attachment; filename="cardiscope-snapshot.v1.ndjson.gz"` {
		t.Errorf("export Content-Disposition = %q", cd)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("export Cache-Control = %q, want no-store", cc)
	}
	file := rec.Body.Bytes()
	lines := gunzipLines(t, file)
	raw := strings.Join(lines, "\n")
	// The privacy canary's positive half: the file holds the raw content.
	for _, c := range []string{canaryMetric, canaryValue} {
		if !strings.Contains(raw, c) {
			t.Errorf("exported file lacks the canary %q", c)
		}
	}
	if !strings.HasPrefix(lines[0], `{"type":"header"`) || !strings.HasPrefix(lines[len(lines)-1], `{"type":"end","series":3,"metrics":2}`) {
		t.Fatalf("export is not a complete snapshot:\n%s", raw)
	}
	if n := src.opCount("export", "ok"); n != 1 {
		t.Errorf("export ok count = %d, want 1", n)
	}
	logs := src.logs.String()
	if !strings.Contains(logs, `"msg":"snapshot export"`) || !strings.Contains(logs, `"outcome":"ok"`) || !strings.Contains(logs, `"series":3`) {
		t.Errorf("export log line missing or incomplete:\n%s", logs)
	}

	dst := newSnapEnv(t, snapEnvOpts{})
	if ws := summaryWorkspace(t, dst); ws["importing"] != nil || ws["snapshot"] != nil {
		t.Errorf("live workspace summary carries importing or snapshot: %v", ws)
	}
	imp := dst.importFile(file, "?rules=replace&included_dpm=2.5")
	if imp.Code != http.StatusOK {
		t.Fatalf("import status = %d (%s)", imp.Code, imp.Body.String())
	}
	var resp importWire
	decodeJSON(t, imp, &resp)
	if resp.Series != 3 || resp.Metrics != 2 {
		t.Errorf("import response series/metrics = %d/%d, want 3/2", resp.Series, resp.Metrics)
	}
	var info snapshotWire
	if err := json.Unmarshal(resp.Workspace["snapshot"], &info); err != nil {
		t.Fatalf("import response workspace.snapshot: %v (%s)", err, imp.Body.String())
	}
	if !info.CapturedAt.Equal(snapT0) || !info.ExportedAt.Equal(snapT0) || !info.ImportedAt.Equal(snapT0) || info.FormatVersion != 1 || info.SourceVersion == "" {
		t.Errorf("workspace.snapshot = %+v", info)
	}
	if string(resp.Workspace["included_dpm"]) != "2.5" {
		t.Errorf("included_dpm = %s, want 2.5", resp.Workspace["included_dpm"])
	}
	if dst.ws.State() != workspace.StateSnapshot || dst.ws.ActiveSeries() != 3 {
		t.Errorf("after import: state %v, %d series", dst.ws.State(), dst.ws.ActiveSeries())
	}
	if rs, _ := dst.ws.Rules(); len(rs.Rules) != 1 || rs.Rules[0].Metric != "queue_jobs" {
		t.Errorf("rules=replace left rules %+v", rs.Rules)
	}
	if ws := summaryWorkspace(t, dst); ws["snapshot"] == nil {
		t.Error("summary lacks workspace.snapshot while read-only")
	}
	if n := dst.opCount("import", "ok"); n != 1 {
		t.Errorf("import ok count = %d, want 1", n)
	}

	// Re-export keeps captured_at and writes the frozen catalogue.
	again := gunzipLines(t, dst.exportOK())
	var hdr struct {
		CapturedAt time.Time `json:"captured_at"`
		Series     int64     `json:"series"`
	}
	if err := json.Unmarshal([]byte(again[0]), &hdr); err != nil || !hdr.CapturedAt.Equal(snapT0) || hdr.Series != 3 {
		t.Errorf("re-export header = %s (%v)", again[0], err)
	}

	if rec := dst.do(http.MethodPost, "/api/v1/workspace/reset", nil, csrf); rec.Code != http.StatusOK {
		t.Fatalf("reset status = %d", rec.Code)
	}
	if ws := summaryWorkspace(t, dst); ws["snapshot"] != nil || ws["importing"] != nil {
		t.Errorf("summary after reset still carries snapshot state: %v", ws)
	}
}

// TestSnapshotRoutesCredentialHostAndCSRFGuards: both routes sit behind the
// loopback Host guard, the shared token as Bearer or login cookie, and (for
// the import) the CSRF header.
func TestSnapshotRoutesCredentialHostAndCSRFGuards(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{})
	src.seed()
	file := src.exportOK()

	t.Run("loopback Host guard", func(t *testing.T) {
		e := newSnapEnv(t, snapEnvOpts{})
		e.seed()
		for _, rec := range []*httptest.ResponseRecorder{
			e.do(http.MethodGet, snapExportPath, nil, withHost("evil.example.com:8080")),
			e.importFile(file, "?rules=keep", withHost("evil.example.com:8080")),
		} {
			if rec.Code != http.StatusForbidden {
				t.Errorf("disallowed Host status = %d, want 403", rec.Code)
			}
		}
		if e.ws.State() != workspace.StateLive || e.ws.ActiveSeries() != 3 {
			t.Fatal("a refused import changed the workspace")
		}
		if rec := e.importFile(file, "?rules=keep", header(workspace.HeaderCSRF, "")); rec.Code != http.StatusForbidden {
			t.Errorf("import without the CSRF header status = %d, want 403", rec.Code)
		}
		e.exportOK()
		if rec := e.importFile(file, "?rules=keep"); rec.Code != http.StatusOK {
			t.Errorf("loopback import status = %d (%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("shared token", func(t *testing.T) {
		tok := strings.Repeat("s", config.MinAuthTokenBytes)
		e := newSnapEnv(t, snapEnvOpts{token: tok})
		e.seed()
		bearer := header("Authorization", "Bearer "+tok)
		for name, opts := range map[string][]reqOpt{
			"no credential": nil,
			"wrong token":   {header("Authorization", "Bearer "+strings.Repeat("x", config.MinAuthTokenBytes))},
			"basic":         {header("Authorization", "Basic dXNlcjpwYXNz")},
		} {
			if rec := e.do(http.MethodGet, snapExportPath, nil, opts...); rec.Code != http.StatusUnauthorized {
				t.Errorf("export with %s status = %d, want 401", name, rec.Code)
			}
			if rec := e.importFile(file, "?rules=keep", opts...); rec.Code != http.StatusUnauthorized {
				t.Errorf("import with %s status = %d, want 401", name, rec.Code)
			}
		}
		if e.ws.State() != workspace.StateLive || e.ws.ActiveSeries() != 3 {
			t.Fatal("a refused import changed the workspace")
		}

		e.exportOK(bearer)
		// A Bearer token needs no CSRF header.
		if rec := e.do(http.MethodPost, snapImportPath+"?rules=keep", bytes.NewReader(file), gzipType, bearer); rec.Code != http.StatusOK {
			t.Errorf("bearer import status = %d (%s)", rec.Code, rec.Body.String())
		}

		login := e.do(http.MethodPost, "/api/v1/auth/login", strings.NewReader(fmt.Sprintf(`{"token":%q}`, tok)), header("Content-Type", "application/json"), csrf)
		if login.Code != http.StatusOK || len(login.Result().Cookies()) == 0 {
			t.Fatalf("login status = %d", login.Code)
		}
		cookie := withCookie(login.Result().Cookies()[0])
		e.exportOK(cookie)
		if rec := e.do(http.MethodPost, snapImportPath+"?rules=keep", bytes.NewReader(file), gzipType, cookie); rec.Code != http.StatusForbidden {
			t.Errorf("cookie import without the CSRF header status = %d, want 403", rec.Code)
		}
		if rec := e.importFile(file, "?rules=keep", cookie); rec.Code != http.StatusOK {
			t.Errorf("cookie import status = %d (%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("methods", func(t *testing.T) {
		e := newSnapEnv(t, snapEnvOpts{})
		if rec := e.do(http.MethodPost, snapExportPath, nil, csrf); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST export status = %d, want 405", rec.Code)
		}
		if rec := e.do(http.MethodGet, snapImportPath, nil); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("GET import status = %d, want 405", rec.Code)
		}
	})
}

// TestSnapshotExportSameOriginGuard: a cross-site browser request cannot
// start an export while the login cookie or no auth is the credential; a
// same-origin page and a non-browser client can.
func TestSnapshotExportSameOriginGuard(t *testing.T) {
	e := newSnapEnv(t, snapEnvOpts{})
	e.seed()
	for name, opts := range map[string][]reqOpt{
		"cross-site fetch":   {header("Sec-Fetch-Site", "cross-site")},
		"same-site fetch":    {header("Sec-Fetch-Site", "same-site")},
		"foreign Origin":     {header("Origin", "http://evil.example.com")},
		"null Origin":        {header("Origin", "null")},
		"foreign port":       {header("Origin", "http://127.0.0.1:9999")},
		"same-origin, cross": {header("Sec-Fetch-Site", "cross-site"), header("Origin", "http://"+snapHost)},
	} {
		rec := e.do(http.MethodGet, snapExportPath, nil, opts...)
		if rec.Code != http.StatusForbidden || errorCode(t, rec) != "forbidden" {
			t.Errorf("%s: export status = %d, want 403 forbidden", name, rec.Code)
		}
	}
	e.exportOK()                                 // non-browser client
	e.exportOK(header("Sec-Fetch-Site", "none")) // typed into the address bar
	e.exportOK(header("Sec-Fetch-Site", "same-origin"), header("Origin", "http://"+snapHost))

	tok := strings.Repeat("o", config.MinAuthTokenBytes)
	a := newSnapEnv(t, snapEnvOpts{token: tok})
	a.seed()
	login := a.do(http.MethodPost, "/api/v1/auth/login", strings.NewReader(fmt.Sprintf(`{"token":%q}`, tok)), header("Content-Type", "application/json"), csrf)
	cookie := withCookie(login.Result().Cookies()[0])
	if rec := a.do(http.MethodGet, snapExportPath, nil, cookie, header("Sec-Fetch-Site", "cross-site")); rec.Code != http.StatusForbidden {
		t.Errorf("cross-site cookie export status = %d, want 403", rec.Code)
	}
	a.exportOK(cookie, header("Sec-Fetch-Site", "same-origin"))
	// A Bearer token is not a browser credential: no origin check.
	a.exportOK(header("Authorization", "Bearer "+tok), header("Sec-Fetch-Site", "cross-site"))
}

// TestSnapshotImportMediaTypeQueryAndDeclaredSize: the handler refuses a
// wrong media type (415), a bad query (400), and a declared body over the
// compressed cap (413) before touching the workspace.
func TestSnapshotImportMediaTypeQueryAndDeclaredSize(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{})
	src.seed()
	file := src.exportOK()

	e := newSnapEnv(t, snapEnvOpts{})
	e.seed()
	for _, ct := range []string{"", "text/plain", "application/json", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x", "application/gzip;;"} {
		rec := e.do(http.MethodPost, snapImportPath+"?rules=keep", bytes.NewReader(file), header("Content-Type", ct), csrf)
		if rec.Code != http.StatusUnsupportedMediaType || errorCode(t, rec) != "unsupported_media_type" {
			t.Errorf("Content-Type %q: status = %d, want 415 unsupported_media_type", ct, rec.Code)
		}
	}
	for _, q := range []string{"", "?rules=", "?rules=merge", "?rules=keep&rules=replace", "?rules=keep&included_dpm=", "?rules=keep&included_dpm=abc",
		"?rules=keep&included_dpm=0", "?rules=keep&included_dpm=1000.5", "?rules=keep&included_dpm=NaN", "?rules=keep&included_dpm=1&included_dpm=2"} {
		rec := e.importFile(file, q)
		if rec.Code != http.StatusBadRequest || errorCode(t, rec) != "invalid_request" {
			t.Errorf("query %q: status = %d, want 400 invalid_request", q, rec.Code)
		}
	}

	over := e.do(http.MethodPost, snapImportPath+"?rules=keep", bytes.NewReader(file), gzipType, csrf, func(r *http.Request) {
		r.ContentLength = 256<<20 + 1
	})
	if over.Code != http.StatusRequestEntityTooLarge || errorCode(t, over) != "payload_too_large" {
		t.Errorf("declared 256 MiB + 1 body: status = %d, want 413 payload_too_large", over.Code)
	}
	if e.ws.State() != workspace.StateLive || e.ws.ActiveSeries() != 3 {
		t.Fatal("a refused import changed the workspace")
	}
	if n := e.opCount("import", "invalid"); n != 16 {
		t.Errorf("import invalid count = %d, want 16", n)
	}
	if n := e.opCount("import", "too_large"); n != 1 {
		t.Errorf("import too_large count = %d, want 1", n)
	}

	if rec := e.importFile(file, "?rules=keep"); rec.Code != http.StatusOK {
		t.Errorf("application/gzip import status = %d (%s)", rec.Code, rec.Body.String())
	}
}

// TestSnapshotImportRejectsEachReasonWithItsLine: every file rejection the
// import can reach answers 422 with one field error naming the record field
// and "<reason> at line <n>", says whether the workspace was reset, and leaves
// it unchanged (preflight) or empty and live (after the reset).
func TestSnapshotImportRejectsEachReasonWithItsLine(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{})
	src.seed()
	valid := src.exportOK()
	base := gunzipLines(t, valid)
	ser0, canaryRec := -1, -1
	for i, l := range base {
		if ser0 < 0 && strings.HasPrefix(l, `{"type":"series"`) {
			ser0 = i
		}
		if strings.HasPrefix(l, `{"type":"metric","name":"`+canaryMetric+`"`) {
			canaryRec = i
		}
	}
	end := len(base) // 1-based line of the end record
	if ser0 != 2 || canaryRec < 0 || end != 8 {
		t.Fatalf("fixture layout: series at %d, canary record at %d, %d lines", ser0, canaryRec, end)
	}
	edit := func(fn func(l []string) []string) []byte {
		return gzLines(fn(append([]string(nil), base...))...)
	}
	setHeader := func(fn func(m map[string]any)) []byte {
		return edit(func(l []string) []string { l[0] = editRecord(t, l[0], fn); return l })
	}
	setEnd := func(l []string, series, metrics int) []string {
		l[len(l)-1] = editRecord(t, l[len(l)-1], func(m map[string]any) { m["series"] = series; m["metrics"] = metrics })
		return l
	}
	labels := []string{"__name__", "wide"}
	for i := range 129 {
		labels = append(labels, fmt.Sprintf("l%03d", i), "v")
	}

	const (
		unchanged = "snapshot rejected; workspace unchanged"
		emptied   = "snapshot rejected; workspace reset and empty"
	)
	cases := []struct {
		name      string
		data      []byte
		maxSeries int
		field     string
		message   string // exact, or a regexp when it starts with ^
		reset     bool
	}{
		{name: "not gzip", data: []byte("{\"type\":\"header\"}\n"), field: "file", message: "not_gzip"},
		{name: "unsupported format", data: setHeader(func(m map[string]any) { m["format"] = canaryValue }), field: "header.format", message: "unsupported_format at line 1"},
		{name: "unsupported version", data: setHeader(func(m map[string]any) { m["version"] = 2 }), field: "header.version", message: "unsupported_version at line 1"},
		{name: "invalid header", data: setHeader(func(m map[string]any) { m["cardiscope_version"] = strings.Repeat("v", 65) }), field: "header.cardiscope_version", message: "invalid_header at line 1"},
		{name: "series over -max-series", data: valid, maxSeries: 2, field: "header.series", message: "exceeds_series_cap at line 1: the file holds more series than -max-series"},
		{name: "corrupt gzip", data: valid[:len(valid)-5], field: "file", message: fmt.Sprintf("corrupt_or_truncated at line %d", end+1), reset: true},
		{name: "missing rules", data: edit(func(l []string) []string { return append(l[:1], l[2:]...) }), field: "type", message: "record_out_of_order at line 2", reset: true},
		{name: "unknown record type", data: edit(func(l []string) []string { return insertLines(l, ser0, `{"type":"comment"}`) }), field: "type", message: "unknown_record_type at line 3", reset: true},
		{name: "not a record", data: edit(func(l []string) []string { return insertLines(l, ser0, `["series"]`) }), field: "record", message: "invalid_record at line 3", reset: true},
		{name: "invalid rules", data: edit(func(l []string) []string {
			l[1] = `{"type":"rules","rules":{"schema_version":1,"rules":[{"id":"r1","kind":"no_such_kind","enabled":true}]}}`
			return l
		}), field: "rules", message: "invalid_rules at line 2", reset: true},
		{name: "invalid UTF-8", data: edit(func(l []string) []string {
			return insertLines(l, ser0, `{"type":"series","labels":["__name__","bad`+"\xff"+`"]}`)
		}), field: "record", message: "invalid_utf8 at line 3", reset: true},
		{name: "line over 4 MiB", data: edit(func(l []string) []string {
			return insertLines(l, ser0, seriesRecord("__name__", strings.Repeat("a", 4<<20)))
		}), field: "record", message: "line_too_long at line 3", reset: true},
		{name: "empty label value", data: edit(func(l []string) []string { return insertLines(l, ser0, seriesRecord("__name__", "m", canaryValue, "")) }), field: "series.labels", message: "invalid_label at line 3", reset: true},
		{name: "too many labels", data: edit(func(l []string) []string { return insertLines(l, ser0, seriesRecord(labels...)) }), field: "series.labels", message: "too_many_labels at line 3", reset: true},
		{name: "missing __name__", data: edit(func(l []string) []string { return insertLines(l, ser0, seriesRecord("path", canaryValue)) }), field: "series.labels", message: "missing_metric_name at line 3", reset: true},
		{name: "duplicate series", data: edit(func(l []string) []string { return insertLines(l, ser0+1, l[ser0]) }), field: "series.labels", message: "duplicate_series at line 4", reset: true},
		{name: "invalid metric", data: edit(func(l []string) []string {
			l[canaryRec] = editRecord(t, l[canaryRec], func(m map[string]any) { m["metric_type"] = canaryValue })
			return l
		}), field: "metric.metric_type", message: fmt.Sprintf("invalid_metric at line %d", canaryRec+1), reset: true},
		{name: "duplicate metric", data: edit(func(l []string) []string { return insertLines(l, canaryRec+1, l[canaryRec]) }), field: "metric.name", message: fmt.Sprintf("duplicate_metric at line %d", canaryRec+2), reset: true},
		{name: "metric with series but no record", data: edit(func(l []string) []string {
			l = append(l[:canaryRec], l[canaryRec+1:]...)
			return setEnd(l, 3, 1)
		}), field: "metric.name", message: fmt.Sprintf("missing_metric_record at line %d", end-1), reset: true},
		{name: "end count", data: edit(func(l []string) []string { return setEnd(l, 4, 2) }), field: "end.series", message: fmt.Sprintf("count_mismatch at line %d", end), reset: true},
		{name: "missing end", data: edit(func(l []string) []string { return l[:len(l)-1] }), field: "end", message: fmt.Sprintf("missing_end at line %d", end), reset: true},
		{name: "data after end", data: edit(func(l []string) []string { return append(l, l[len(l)-1]) }), field: "record", message: fmt.Sprintf("data_after_end at line %d", end+1), reset: true},
		// -max-series 2 puts the per-metric cap at one series; which cap
		// refuses first depends on the file's series order.
		{name: "importing instance's series caps", data: setHeader(func(m map[string]any) { m["series"] = 2 }), maxSeries: 2, field: "series.labels", message: "^exceeds_capacity at line [345]: (metric_)?series_limit$", reset: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newSnapEnv(t, snapEnvOpts{maxSeries: tc.maxSeries})
			e.seed()
			before := e.ws.ActiveSeries()
			rec := e.importFile(tc.data, "?rules=keep")
			if rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("status = %d, want 422 (%s)", rec.Code, rec.Body.String())
			}
			var v ValidationErrorResponse
			decodeJSON(t, rec, &v)
			wantMsg := unchanged
			if tc.reset {
				wantMsg = emptied
			}
			if v.Error.Code != "validation_failed" || v.Error.Message != wantMsg {
				t.Errorf("error = %+v, want validation_failed %q", v.Error, wantMsg)
			}
			if len(v.FieldErrors) != 1 || v.FieldErrors[0].Field != tc.field {
				t.Fatalf("field_errors = %+v, want one on %q", v.FieldErrors, tc.field)
			}
			got := v.FieldErrors[0].Message
			if strings.HasPrefix(tc.message, "^") {
				if !regexp.MustCompile(tc.message).MatchString(got) {
					t.Errorf("message = %q, want %s", got, tc.message)
				}
			} else if got != tc.message {
				t.Errorf("message = %q, want %q", got, tc.message)
			}
			wantSeries := before
			if tc.reset {
				wantSeries = 0
			}
			if e.ws.State() != workspace.StateLive || e.ws.ActiveSeries() != wantSeries {
				t.Errorf("after rejection: state %v, %d series, want live with %d", e.ws.State(), e.ws.ActiveSeries(), wantSeries)
			}
			if n := e.opCount("import", "invalid"); n != 1 {
				t.Errorf("import invalid count = %d, want 1", n)
			}
		})
	}
}

// TestSnapshotOneOperationAtATimeAndReadOnlyConflicts: one snapshot operation
// runs at a time (429, including an import still in its preflight); while an
// import runs and while a snapshot is held, export (importing only), reset
// (importing only), paste, scrape, adding a scrape target, and turning
// forwarding on answer 409; a reset returns the workspace to live.
func TestSnapshotOneOperationAtATimeAndReadOnlyConflicts(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{})
	src.seed()
	lines := gunzipLines(t, src.exportOK())

	e := newSnapEnv(t, snapEnvOpts{scraper: true, forwarding: true})
	e.seed()

	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.CloseWithError(io.ErrUnexpectedEOF) })
	reading := make(chan struct{})
	body := &signalReader{r: pr, first: reading}
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- e.do(http.MethodPost, snapImportPath+"?rules=keep", body, gzipType, csrf)
	}()

	expect := func(rec *httptest.ResponseRecorder, status int, code, what string) {
		t.Helper()
		if rec.Code != status || errorCode(t, rec) != code {
			t.Errorf("%s: status = %d (%s), want %d %s", what, rec.Code, rec.Body.String(), status, code)
		}
	}

	// The import reads its body only once it holds the operation slot; it
	// waits for its header there, and the workspace is still live.
	select {
	case <-reading:
	case rec := <-done:
		t.Fatalf("import ended before reading its body: %d (%s)", rec.Code, rec.Body.String())
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the import to read its body")
	}
	busy := e.do(http.MethodGet, snapExportPath, nil)
	expect(busy, http.StatusTooManyRequests, "limit_exceeded", "export during an import's preflight")
	if busy.Header().Get("Retry-After") != "1" {
		t.Errorf("429 Retry-After = %q, want 1", busy.Header().Get("Retry-After"))
	}
	second := e.importFile(gzLines(lines...), "?rules=keep")
	expect(second, http.StatusTooManyRequests, "limit_exceeded", "second import")
	if e.ws.State() != workspace.StateLive || e.ws.ActiveSeries() != 3 {
		t.Fatalf("preflight changed the workspace: %v, %d series", e.ws.State(), e.ws.ActiveSeries())
	}

	zw := gzip.NewWriter(pw)
	for _, l := range lines[:2] {
		_, _ = io.WriteString(zw, l+"\n")
	}
	if err := zw.Flush(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the import to pass its preflight", func() bool { return e.ws.State() == workspace.StateImporting })

	paste := func() *httptest.ResponseRecorder {
		return e.do(http.MethodPost, "/api/v1/ingest/exposition", strings.NewReader("paste_probe_total 1\n"), header("Content-Type", "text/plain"), csrf)
	}
	patch := func(body string) *httptest.ResponseRecorder {
		return e.do(http.MethodPatch, "/api/v1/workspace", strings.NewReader(body), header("Content-Type", "application/json"), csrf)
	}
	expect(e.do(http.MethodGet, snapExportPath, nil), http.StatusConflict, "conflict", "export while importing")
	expect(e.do(http.MethodPost, "/api/v1/workspace/reset", nil, csrf), http.StatusConflict, "conflict", "reset while importing")
	expect(paste(), http.StatusConflict, "conflict", "paste while importing")
	expect(patch(`{"enforce_forwarding":true}`), http.StatusConflict, "conflict", "forwarding on while importing")
	if ws := summaryWorkspace(t, e); string(ws["importing"]) != "true" {
		t.Errorf("summary workspace.importing = %s, want true", ws["importing"])
	}

	for _, l := range lines[2:] {
		_, _ = io.WriteString(zw, l+"\n")
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	_ = pw.Close()
	if rec := <-done; rec.Code != http.StatusOK {
		t.Fatalf("import status = %d (%s)", rec.Code, rec.Body.String())
	}
	if e.ws.State() != workspace.StateSnapshot {
		t.Fatalf("state after import = %v", e.ws.State())
	}

	jsonBody := func(s string) io.Reader { return strings.NewReader(s) }
	jsonType := header("Content-Type", "application/json")
	expect(paste(), http.StatusConflict, "conflict", "paste on a snapshot")
	expect(e.do(http.MethodPost, "/api/v1/scrape", jsonBody(`{"url":"http://198.51.100.10/metrics"}`), jsonType, csrf), http.StatusConflict, "conflict", "scrape on a snapshot")
	expect(e.do(http.MethodPost, "/api/v1/scrape/targets", jsonBody(`{"url":"http://198.51.100.10/metrics","interval_seconds":60}`), jsonType, csrf), http.StatusConflict, "conflict", "scrape target on a snapshot")
	expect(patch(`{"included_dpm":3,"enforce_forwarding":true}`), http.StatusConflict, "conflict", "forwarding on for a snapshot")
	if got := e.ws.IncludedDPM(); got == 3 {
		t.Error("a refused PATCH applied included_dpm")
	}
	if rec := patch(`{"included_dpm":3,"enforce_forwarding":false}`); rec.Code != http.StatusOK {
		t.Errorf("PATCH included_dpm on a snapshot status = %d (%s)", rec.Code, rec.Body.String())
	}
	if n := len(e.api.scraper.ListTargets()); n != 0 {
		t.Errorf("%d scrape targets after a refused add", n)
	}
	e.exportOK()
	if e.ws.ActiveSeries() != 3 {
		t.Errorf("refused writes changed the snapshot: %d series", e.ws.ActiveSeries())
	}

	if rec := e.do(http.MethodPost, "/api/v1/workspace/reset", nil, csrf); rec.Code != http.StatusOK {
		t.Fatalf("reset status = %d", rec.Code)
	}
	if rec := paste(); rec.Code != http.StatusOK {
		t.Errorf("paste after reset status = %d (%s)", rec.Code, rec.Body.String())
	}
	if n := e.opCount("export", "limit"); n != 1 {
		t.Errorf("export limit count = %d, want 1", n)
	}
	if n := e.opCount("export", "conflict"); n != 1 {
		t.Errorf("export conflict count = %d, want 1", n)
	}
	if n := e.opCount("import", "limit"); n != 1 {
		t.Errorf("import limit count = %d, want 1", n)
	}
}

// TestSnapshotImportRefusedWhileIntervalTargetsExist: interval targets would
// scrape into a read-only workspace, so the import answers 409 and changes
// nothing.
func TestSnapshotImportRefusedWhileIntervalTargetsExist(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{})
	src.seed()
	file := src.exportOK()

	e := newSnapEnv(t, snapEnvOpts{hook: fakeTargets{n: 1}})
	e.seed()
	rec := e.importFile(file, "?rules=replace")
	if rec.Code != http.StatusConflict || errorCode(t, rec) != "conflict" {
		t.Fatalf("import with an interval target: status = %d (%s), want 409 conflict", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "interval scrape targets") {
		t.Errorf("409 message does not name the fix: %s", rec.Body.String())
	}
	if e.ws.State() != workspace.StateLive || e.ws.ActiveSeries() != 3 || e.ws.LastResetAt() != nil {
		t.Errorf("a refused import changed the workspace: %v, %d series", e.ws.State(), e.ws.ActiveSeries())
	}
	if n := e.opCount("import", "conflict"); n != 1 {
		t.Errorf("import conflict count = %d, want 1", n)
	}
}
