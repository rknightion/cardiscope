// SPDX-License-Identifier: Apache-2.0

package workspace

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/snapshot"
)

// importT0 is the fixed start of the import tests' clock.
var importT0 = time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)

type importClock struct {
	mu sync.Mutex
	t  time.Time
}

func newImportClock() *importClock { return &importClock{t: importT0} }

func (c *importClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *importClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// sourceSnapshot exports n series spread over four metrics from a source
// catalogue with its own budget, with rs as the exported rule set.
func sourceSnapshot(t *testing.T, n int, rs rules.RuleSet, includedDPM float64) []byte {
	t.Helper()
	cat := catalogue.New(catalogue.Options{
		ActiveWindow:              20 * time.Minute,
		MaxSeries:                 config.DefaultMaxSeries,
		Budget:                    catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig()),
		MaxSeriesPerMetricPercent: 100,
	})
	defer cat.Close()
	batch := make([]pipeline.SeriesRecord, 0, 500)
	flush := func() {
		eval := pipeline.EvaluatedBatch{Input: &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: importT0, Series: batch}}
		if _, err := cat.Record(context.Background(), eval, pipeline.ForwardResult{Accepted: true}); err != nil {
			t.Fatalf("source Record: %v", err)
		}
		batch = batch[:0]
	}
	for i := range n {
		batch = append(batch, pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: fmt.Sprintf("demo_source_%d_total", i%4)},
				{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:9100", i%250)},
				{Name: "pod", Value: fmt.Sprintf("pod-%06d", i)},
			},
			SampleCount:    1,
			MinTimestampMs: importT0.UnixMilli(),
			MaxTimestampMs: importT0.UnixMilli(),
			HasTimestamp:   true,
			HasNonStale:    true,
		})
		if len(batch) == cap(batch) {
			flush()
		}
	}
	if len(batch) > 0 {
		flush()
	}
	var buf bytes.Buffer
	if _, err := snapshot.Write(context.Background(), &buf, cat, snapshot.WriteOptions{
		Rules:         rs,
		IncludedDPM:   includedDPM,
		Now:           importT0,
		CapturedAt:    importT0.Add(-time.Minute),
		SourceVersion: "v1.1.0-test",
	}); err != nil {
		t.Fatalf("snapshot.Write: %v", err)
	}
	return buf.Bytes()
}

func emptyRuleSet() rules.RuleSet {
	return rules.RuleSet{SchemaVersion: rules.SchemaVersion, Rules: []rules.Rule{}}
}

// snapshotLines returns a snapshot's records, one per line.
func snapshotLines(t *testing.T, data []byte) []string {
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

// gzipLines compresses lines into a snapshot file, each followed by a newline.
func gzipLines(lines ...string) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, l := range lines {
		_, _ = zw.Write([]byte(l + "\n"))
	}
	_ = zw.Close()
	return buf.Bytes()
}

func headerLine(series int64, capReached bool, capReason string, overflow int64) string {
	return fmt.Sprintf(`{"type":"header","format":"cardiscope.catalogue-snapshot","version":1,"cardiscope_version":"v1.1.0-test","exported_at":"2026-12-07T11:00:00Z","captured_at":"2026-12-07T10:59:00Z","series":%d,"active_window_seconds":1200,"included_dpm":1.0,"dpm_known":true,"ingest":{"cap_reached":%t,"cap_reason":%q,"overflow_estimated_series":%d,"out_of_order_samples":0,"duplicate_timestamp_samples":0}}`, series, capReached, capReason, overflow)
}

const emptyRulesLine = `{"type":"rules","rules":{"schema_version":1,"rules":[]}}`

func seriesLine(labels ...string) string {
	b, _ := json.Marshal(map[string]any{"type": "series", "labels": labels})
	return string(b)
}

func metricLine(name string, active int64, help string) string {
	b, _ := json.Marshal(map[string]any{
		"type": "metric", "name": name, "metric_type": "counter", "help": help, "unit": "",
		"active_series": active, "estimated_dpm": 1.0, "has_native_histogram": false,
		"out_of_order_samples": 0, "duplicate_timestamp_samples": 0, "overflow_samples": 0,
	})
	return string(b)
}

func endLine(series, metrics int64) string {
	return fmt.Sprintf(`{"type":"end","series":%d,"metrics":%d}`, series, metrics)
}

// fileSeries returns a snapshot's series as sorted flat label strings.
func fileSeries(t *testing.T, data []byte) []string {
	t.Helper()
	var out []string
	for _, l := range snapshotLines(t, data) {
		var rec struct {
			Type   string   `json:"type"`
			Labels []string `json:"labels"`
		}
		if err := json.Unmarshal([]byte(l), &rec); err != nil {
			t.Fatalf("record: %v", err)
		}
		if rec.Type == "series" {
			out = append(out, strings.Join(rec.Labels, "ÿ"))
		}
	}
	slices.Sort(out)
	return out
}

// catalogueSeries returns a catalogue's series as sorted flat label strings.
func catalogueSeries(cat *catalogue.Catalogue) []string {
	var out []string
	cat.VisitSeries(func(_ uint32, _ string, labels []pipeline.LabelPair, _ []uint32) bool {
		flat := make([]string, 0, 2*len(labels))
		for _, lp := range labels {
			flat = append(flat, lp.Name, lp.Value)
		}
		out = append(out, strings.Join(flat, "ÿ"))
		return true
	})
	slices.Sort(out)
	return out
}

// stepReader hands out at most 512 bytes per Read, calling before first, so
// a test can act part-way through a load.
type stepReader struct {
	r      io.Reader
	before func()
}

func (s *stepReader) Read(p []byte) (int, error) {
	if s.before != nil {
		s.before()
	}
	if len(p) > 512 {
		p = p[:512]
	}
	return s.r.Read(p)
}

// duringLoad returns a stepReader over data that runs fn once, on the first
// Read after ws is importing and holds at least minSeries series, and a
// function reporting whether fn ran.
func duringLoad(ws *Workspace, data []byte, minSeries int64, fn func()) (*stepReader, func() bool) {
	var (
		once  sync.Once
		fired atomic.Bool
	)
	return &stepReader{r: bytes.NewReader(data), before: func() {
		if ws.State() != StateImporting || ws.Catalogue.CapturedSeries() < minSeries {
			return
		}
		once.Do(func() {
			fn()
			fired.Store(true)
		})
	}}, fired.Load
}

func oneSeriesBatch(at time.Time, name, pod string) *pipeline.Batch {
	return &pipeline.Batch{
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: at,
		Series: []pipeline.SeriesRecord{{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: name}, {Name: "pod", Value: pod}},
			SampleCount: 1,
			HasNonStale: true,
		}},
	}
}

func recordLive(t *testing.T, ws *Workspace, at time.Time, name, pod string) {
	t.Helper()
	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), oneSeriesBatch(at, name, pod), ws.Recorder()); err != nil {
		t.Fatalf("record %s: %v", name, err)
	}
}

// assertEmptyLive checks the state a failed import leaves: live, empty, the
// budget at zero, LastResetAt set, and ingest accepted again.
func assertEmptyLive(t *testing.T, ws *Workspace, now time.Time) {
	t.Helper()
	if got := ws.State(); got != StateLive {
		t.Errorf("State() = %v, want live", got)
	}
	if ws.Snapshot() != nil {
		t.Error("Snapshot() != nil after a failed import")
	}
	if st := ws.budget.Stats(); st != (catalogue.BudgetStats{}) {
		t.Errorf("GlobalBudget.Stats() = %+v, want zero", st)
	}
	if ws.LastResetAt() == nil {
		t.Error("LastResetAt() = nil, want the import's reset time")
	}
	recordLive(t, ws, now, "after_failure_total", "a")
	if got := ws.Catalogue.CapturedSeries(); got != 1 {
		t.Errorf("CapturedSeries after a write = %d, want 1 (workspace accepts ingest again)", got)
	}
}

// TestImportRecorderRefusesWritersDuringImport: writers calling the
// workspace recorder directly, as the handlers do after their early state
// check, never add a series to the imported catalogue, whose series set
// equals the file's. It fails without the recorder's state check under
// recordMu.RLock().
func TestImportRecorderRefusesWritersDuringImport(t *testing.T) {
	clock := newImportClock()
	ws := New(Options{Config: config.Defaults(), Now: clock.now})
	defer ws.Close()
	data := sourceSnapshot(t, 3000, emptyRuleSet(), 1)

	const wantOverlap = 200
	var (
		overlap  atomic.Int64
		badErr   atomic.Value
		stop     = make(chan struct{})
		writers  sync.WaitGroup
		recorder = ws.Recorder()
	)
	for g := range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				st := ws.State()
				eval := pipeline.EvaluatedBatch{Input: oneSeriesBatch(clock.now(), fmt.Sprintf("writer_%d_total", g), fmt.Sprintf("w-%d", i))}
				_, err := recorder.Record(context.Background(), eval, pipeline.ForwardResult{Accepted: true})
				if err != nil && !errors.Is(err, ErrReadOnly) {
					badErr.Store(err)
				}
				if st == StateImporting {
					overlap.Add(1)
				}
			}
		}()
	}

	body, fired := duringLoad(ws, data, 0, func() {
		deadline := time.Now().Add(10 * time.Second)
		for overlap.Load() < wantOverlap && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	})
	res, err := ws.Import(context.Background(), body, ImportOptions{Rules: ImportRulesKeep})
	close(stop)
	writers.Wait()
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	if !fired() || overlap.Load() < wantOverlap {
		t.Fatalf("writers made %d attempts while importing, want at least %d", overlap.Load(), wantOverlap)
	}
	if v := badErr.Load(); v != nil {
		t.Errorf("writer error = %v, want nil or ErrReadOnly", v)
	}
	if res.Series != 3000 {
		t.Errorf("ImportResult.Series = %d, want 3000", res.Series)
	}
	if got, want := catalogueSeries(ws.Catalogue), fileSeries(t, data); !slices.Equal(got, want) {
		t.Fatalf("imported catalogue holds %d series, want exactly the file's %d", len(got), len(want))
	}
	if got := ws.State(); got != StateSnapshot {
		t.Errorf("State() = %v, want snapshot", got)
	}
}

// TestImportSweepSkippedUntilCommit: with a 1m active window and the clock
// advanced 90s part-way through a load while the sweep runs, every loaded
// series is present at commit. It fails without the sweep stop.
func TestImportSweepSkippedUntilCommit(t *testing.T) {
	clock := newImportClock()
	cfg := config.Defaults()
	cfg.ActiveWindow = time.Minute
	ws := New(Options{Config: cfg, Now: clock.now, SweepInterval: 2 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer ws.Close()
	ws.Start(ctx)
	data := sourceSnapshot(t, 5000, emptyRuleSet(), 1)

	body, fired := duringLoad(ws, data, 1000, func() {
		clock.advance(90 * time.Second)
		ws.Sweep(clock.now())
		time.Sleep(20 * time.Millisecond) // the ticker sweeps too
	})
	if _, err := ws.Import(context.Background(), body, ImportOptions{Rules: ImportRulesKeep}); err != nil {
		t.Fatalf("Import: %v", err)
	}
	if !fired() {
		t.Fatal("the clock was never advanced during the load")
	}
	if got, want := catalogueSeries(ws.Catalogue), fileSeries(t, data); !slices.Equal(got, want) {
		t.Fatalf("committed catalogue holds %d series, want all %d loaded", len(got), len(want))
	}
	// The frozen catalogue keeps its series as time passes.
	clock.advance(time.Hour)
	ws.Sweep(clock.now())
	if got := ws.Catalogue.CapturedSeries(); got != 5000 {
		t.Errorf("CapturedSeries an hour after commit = %d, want 5000", got)
	}
}

// TestImportIntervalTargetRace: a target added while an import runs either
// makes the import refuse with the workspace untouched or is refused itself,
// never both accepted. The deterministic case fails without the recheck
// under recordMu.Lock().
func TestImportIntervalTargetRace(t *testing.T) {
	data := sourceSnapshot(t, 20, emptyRuleSet(), 1)

	t.Run("target added during the preflight refuses the import", func(t *testing.T) {
		clock := newImportClock()
		hook := &recordingLifecycleHook{}
		ws := New(Options{Config: config.Defaults(), Now: clock.now, LifecycleHook: hook})
		defer ws.Close()
		recordLive(t, ws, clock.now(), "live_total", "a")

		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		body := &stepReader{r: bytes.NewReader(data), before: func() {
			once.Do(func() {
				close(entered)
				<-release
			})
		}}
		errc := make(chan error, 1)
		go func() {
			_, err := ws.Import(context.Background(), body, ImportOptions{Rules: ImportRulesKeep})
			errc <- err
		}()
		<-entered
		if err := ws.WhileLive(func() error { hook.addTarget(); return nil }); err != nil {
			t.Fatalf("WhileLive during the preflight = %v, want nil (still live)", err)
		}
		close(release)
		if err := <-errc; !errors.Is(err, ErrIntervalTargets) {
			t.Fatalf("Import = %v, want ErrIntervalTargets", err)
		}
		if got := ws.State(); got != StateLive {
			t.Errorf("State() = %v, want live", got)
		}
		if got := ws.Catalogue.CapturedSeries(); got != 1 {
			t.Errorf("CapturedSeries = %d, want the 1 live series untouched", got)
		}
		if ws.LastResetAt() != nil {
			t.Error("LastResetAt() set by a refused import")
		}
	})

	t.Run("targets refused while importing and in snapshot", func(t *testing.T) {
		clock := newImportClock()
		hook := &recordingLifecycleHook{}
		ws := New(Options{Config: config.Defaults(), Now: clock.now, LifecycleHook: hook})
		defer ws.Close()
		var duringErr error
		called := false
		body, fired := duringLoad(ws, data, 0, func() {
			duringErr = ws.WhileLive(func() error { called = true; return nil })
		})
		if _, err := ws.Import(context.Background(), body, ImportOptions{Rules: ImportRulesKeep}); err != nil {
			t.Fatalf("Import: %v", err)
		}
		if !fired() || !errors.Is(duringErr, ErrReadOnly) {
			t.Errorf("WhileLive while importing = %v (ran %v), want ErrReadOnly", duringErr, fired())
		}
		if err := ws.WhileLive(func() error { called = true; return nil }); !errors.Is(err, ErrReadOnly) {
			t.Errorf("WhileLive in snapshot = %v, want ErrReadOnly", err)
		}
		if called {
			t.Error("WhileLive ran fn while the workspace was not live")
		}
		if err := ws.Reset(); err != nil {
			t.Fatalf("Reset: %v", err)
		}
		if err := ws.WhileLive(func() error { called = true; return nil }); err != nil || !called {
			t.Errorf("WhileLive after reset = %v (ran %v), want nil and run", err, called)
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		clock := newImportClock()
		hook := &recordingLifecycleHook{}
		ws := New(Options{Config: config.Defaults(), Now: clock.now, LifecycleHook: hook})
		defer ws.Close()
		for iter := range 40 {
			if err := ws.Reset(); err != nil {
				t.Fatalf("iter %d: Reset: %v", iter, err)
			}
			hook.mu.Lock()
			hook.targets = 0
			hook.mu.Unlock()

			var (
				start         = make(chan struct{})
				wg            sync.WaitGroup
				impErr, wlErr error
			)
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				_, impErr = ws.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: ImportRulesKeep})
			}()
			go func() {
				defer wg.Done()
				<-start
				wlErr = ws.WhileLive(func() error { hook.addTarget(); return nil })
			}()
			close(start)
			wg.Wait()

			switch {
			case impErr == nil && wlErr == nil:
				t.Fatalf("iter %d: both the import and the target were accepted", iter)
			case impErr == nil:
				if !errors.Is(wlErr, ErrReadOnly) || hook.ActiveTargets() != 0 || ws.State() != StateSnapshot {
					t.Fatalf("iter %d: import accepted but target err=%v targets=%d state=%v", iter, wlErr, hook.ActiveTargets(), ws.State())
				}
			case wlErr == nil:
				if !errors.Is(impErr, ErrIntervalTargets) || ws.State() != StateLive {
					t.Fatalf("iter %d: target accepted but import err=%v state=%v", iter, impErr, ws.State())
				}
			default:
				t.Fatalf("iter %d: both refused: import %v, target %v", iter, impErr, wlErr)
			}
		}
	})
}

// TestImportFailureAfterPreflightLeavesEmptyLiveWorkspace: a failure at each
// stage after the reset leaves an empty live workspace with the budget at
// zero and LastResetAt set.
func TestImportFailureAfterPreflightLeavesEmptyLiveWorkspace(t *testing.T) {
	valid := sourceSnapshot(t, 20, emptyRuleSet(), 1)
	lines := snapshotLines(t, valid)
	// lines: header, rules, 20 series, 4 metrics, end.
	edited := func(edit func([]string) []string) []byte {
		return gzipLines(edit(slices.Clone(lines))...)
	}
	big := sourceSnapshot(t, 3000, emptyRuleSet(), 1)

	cases := []struct {
		name   string
		body   func(ws *Workspace, cancel context.CancelFunc) io.Reader
		reason string
		cause  error
	}{
		{
			name: "invalid label mid-stream",
			body: func(*Workspace, context.CancelFunc) io.Reader {
				return bytes.NewReader(edited(func(l []string) []string {
					l[10] = seriesLine("__name__", "demo_source_0_total", "pod", "")
					return l
				}))
			},
			reason: snapshot.ReasonInvalidLabel,
		},
		{
			name: "duplicate series",
			body: func(*Workspace, context.CancelFunc) io.Reader {
				return bytes.NewReader(edited(func(l []string) []string {
					return slices.Insert(l, 5, l[4])
				}))
			},
			reason: snapshot.ReasonDuplicateSeries,
		},
		{
			name: "invalid rules",
			body: func(*Workspace, context.CancelFunc) io.Reader {
				return bytes.NewReader(edited(func(l []string) []string {
					l[1] = `{"type":"rules","rules":{"schema_version":1,"rules":[{"kind":"no_such_kind"}]}}`
					return l
				}))
			},
			reason: snapshot.ReasonInvalidRules,
		},
		{
			name: "metric active_series mismatch",
			body: func(*Workspace, context.CancelFunc) io.Reader {
				return bytes.NewReader(edited(func(l []string) []string {
					i := len(l) - 2
					l[i] = strings.Replace(l[i], `"active_series":5`, `"active_series":6`, 1)
					return l
				}))
			},
			reason: snapshot.ReasonCountMismatch,
		},
		{
			name: "end count mismatch",
			body: func(*Workspace, context.CancelFunc) io.Reader {
				return bytes.NewReader(edited(func(l []string) []string {
					l[len(l)-1] = endLine(21, 4)
					return l
				}))
			},
			reason: snapshot.ReasonCountMismatch,
		},
		{
			name: "truncated gzip trailer",
			body: func(*Workspace, context.CancelFunc) io.Reader {
				return bytes.NewReader(valid[:len(valid)-4])
			},
			reason: snapshot.ReasonCorrupt,
		},
		{
			name: "client disconnect mid-load",
			body: func(ws *Workspace, cancel context.CancelFunc) io.Reader {
				r, _ := duringLoad(ws, big, 0, cancel)
				return r
			},
			cause: context.Canceled,
		},
		{
			name: "body read error mid-load",
			body: func(ws *Workspace, _ context.CancelFunc) io.Reader {
				return &failingReader{r: bytes.NewReader(big), ws: ws, err: errBodyBroken}
			},
			cause: errBodyBroken,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := newImportClock()
			ws := New(Options{Config: config.Defaults(), Now: clock.now})
			defer ws.Close()
			recordLive(t, ws, clock.now(), "live_total", "a")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			_, err := ws.Import(ctx, tc.body(ws, cancel), ImportOptions{Rules: ImportRulesReplace})
			var ie *ImportError
			if !errors.As(err, &ie) {
				t.Fatalf("Import = %v (%T), want an *ImportError (failed after the reset)", err, err)
			}
			if tc.reason != "" {
				var se *snapshot.Error
				if !errors.As(err, &se) || se.Reason != tc.reason {
					t.Fatalf("Import = %v, want reason %s", err, tc.reason)
				}
			}
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Fatalf("Import = %v, want %v", err, tc.cause)
			}
			assertEmptyLive(t, ws, clock.now())
		})
	}
}

var errBodyBroken = errors.New("test: connection reset")

// failingReader fails with err on the first Read after ws is importing.
type failingReader struct {
	r   io.Reader
	ws  *Workspace
	err error
}

func (f *failingReader) Read(p []byte) (int, error) {
	if f.ws.State() == StateImporting {
		return 0, f.err
	}
	if len(p) > 512 {
		p = p[:512]
	}
	return f.r.Read(p)
}

// TestImportPreflightFailureLeavesWorkspaceUntouched: a file rejected by the
// preflight changes no series, history, rules, included_dpm, or settings,
// and cancels no scrape.
func TestImportPreflightFailureLeavesWorkspaceUntouched(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	ws, mgr, _, _ := newHistoryWorkspace(t, func() time.Time { return now })
	defer ws.Close()
	hook := &recordingLifecycleHook{}
	ws.lifecycleHook = hook
	if ws.History == nil {
		t.Fatal("History = nil, want an enabled store")
	}
	rs := rules.RuleSet{SchemaVersion: rules.SchemaVersion, Rules: []rules.Rule{{
		ID: "drop-debug", Kind: rules.KindDropMetric, Enabled: true, Metric: "demo_debug_total", MatchType: rules.MatchExact,
	}}}
	if _, _, _, err := ws.SetRules(rs, now); err != nil {
		t.Fatalf("SetRules: %v", err)
	}
	if err := ws.SetIncludedDPM(2.5); err != nil {
		t.Fatalf("SetIncludedDPM: %v", err)
	}
	ws.SetEnforceForwarding(true)
	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), makeRetainedBatch(now, now.UnixMilli(), "live_total", "a", 1), ws.Recorder()); err != nil {
		t.Fatalf("record: %v", err)
	}
	histBefore := mgr.Status(now)
	if histBefore.DiskUsedBytes <= 0 {
		t.Fatalf("history status before import = %+v, want data on disk", histBefore)
	}

	header := headerLine(1, false, "", 0)
	cases := []struct {
		name   string
		data   []byte
		reason string
	}{
		{"not gzip", []byte("not a snapshot"), snapshot.ReasonNotGzip},
		{"newer version", gzipLines(strings.Replace(header, `"version":1`, `"version":2`, 1), emptyRulesLine), snapshot.ReasonUnsupportedVersion},
		{"wrong format", gzipLines(strings.Replace(header, "cardiscope.catalogue-snapshot", "other", 1)), snapshot.ReasonUnsupportedFormat},
		{"more series than -max-series", gzipLines(headerLine(int64(config.DefaultMaxSeries)+1, false, "", 0), emptyRulesLine), snapshot.ReasonExceedsSeriesCap},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ws.Import(context.Background(), bytes.NewReader(tc.data), ImportOptions{Rules: ImportRulesReplace})
			var se *snapshot.Error
			if !errors.As(err, &se) || se.Reason != tc.reason {
				t.Fatalf("Import = %v, want reason %s", err, tc.reason)
			}
			var ie *ImportError
			if errors.As(err, &ie) {
				t.Fatal("preflight failure reported as failed after reset")
			}
			if got := ws.State(); got != StateLive {
				t.Errorf("State() = %v, want live", got)
			}
			if got := ws.Catalogue.CapturedSeries(); got != 1 {
				t.Errorf("CapturedSeries = %d, want 1", got)
			}
			if st := mgr.Status(now); st.DiskUsedBytes != histBefore.DiskUsedBytes {
				t.Errorf("history disk bytes = %d, want %d unchanged", st.DiskUsedBytes, histBefore.DiskUsedBytes)
			}
			if got, rev := ws.Rules(); rev != 1 || len(got.Rules) != 1 || got.Rules[0].ID != "drop-debug" {
				t.Errorf("Rules() = (%+v, %d), want the workspace rule at revision 1", got, rev)
			}
			if got := ws.IncludedDPM(); got != 2.5 {
				t.Errorf("IncludedDPM() = %v, want 2.5", got)
			}
			if !ws.EnforceForwarding() {
				t.Error("EnforceForwarding() cleared by a preflight failure")
			}
			if ws.LastResetAt() != nil {
				t.Error("LastResetAt() set by a preflight failure")
			}
			if c, _ := hook.counts(); c != 0 {
				t.Errorf("CancelInflight called %d times, want 0", c)
			}
		})
	}
}

// TestImportRulesKeepAndReplace: rules=keep leaves the workspace's rule set
// and revision, rules=replace installs the snapshot's as a new revision, and
// included_dpm defaults to the header's.
func TestImportRulesKeepAndReplace(t *testing.T) {
	clock := newImportClock()
	ws := New(Options{Config: config.Defaults(), Now: clock.now})
	defer ws.Close()
	own := rules.RuleSet{SchemaVersion: rules.SchemaVersion, Rules: []rules.Rule{{
		ID: "own-rule", Kind: rules.KindDropMetric, Enabled: true, Metric: "demo_debug_total", MatchType: rules.MatchExact,
	}}}
	if _, _, _, err := ws.SetRules(own, clock.now()); err != nil {
		t.Fatalf("SetRules: %v", err)
	}
	if err := ws.SetIncludedDPM(2.5); err != nil {
		t.Fatalf("SetIncludedDPM: %v", err)
	}
	src := rules.RuleSet{SchemaVersion: rules.SchemaVersion, Rules: []rules.Rule{{
		ID: "source-rule", Kind: rules.KindDropMetric, Enabled: true, Metric: "demo_source_1_total", MatchType: rules.MatchExact,
	}}}
	data := sourceSnapshot(t, 20, src, 4)

	clock.advance(time.Second)
	res, err := ws.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: ImportRulesKeep})
	if err != nil {
		t.Fatalf("Import keep: %v", err)
	}
	if got, rev := ws.Rules(); rev != 1 || len(got.Rules) != 1 || got.Rules[0].ID != "own-rule" {
		t.Errorf("Rules() after keep = (%+v, %d), want own-rule at revision 1", got, rev)
	}
	if got := ws.IncludedDPM(); got != 4 {
		t.Errorf("IncludedDPM() after keep = %v, want the header's 4", got)
	}
	info := ws.Snapshot()
	want := SnapshotInfo{
		CapturedAt: importT0.Add(-time.Minute), ExportedAt: importT0, ImportedAt: importT0.Add(time.Second),
		SourceVersion: "v1.1.0-test", FormatVersion: 1,
	}
	if info == nil || *info != want || res.Snapshot != want {
		t.Errorf("Snapshot() = %+v, result %+v, want %+v", info, res.Snapshot, want)
	}
	if got := ws.Predict(clock.now()); got.BeforeSeries != 20 || got.AfterSeries != 20 {
		t.Errorf("Predict under own-rule = before %d after %d, want 20 and 20", got.BeforeSeries, got.AfterSeries)
	}

	dpm := 7.5
	res, err = ws.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: ImportRulesReplace, IncludedDPM: &dpm})
	if err != nil {
		t.Fatalf("Import replace from snapshot: %v", err)
	}
	if got, rev := ws.Rules(); rev != 2 || len(got.Rules) != 1 || got.Rules[0].ID != "source-rule" {
		t.Errorf("Rules() after replace = (%+v, %d), want source-rule at revision 2", got, rev)
	}
	if got := ws.IncludedDPM(); got != 7.5 {
		t.Errorf("IncludedDPM() after replace = %v, want 7.5", got)
	}
	if res.Series != 20 || res.Metrics != 4 {
		t.Errorf("result = %d series %d metrics, want 20 and 4", res.Series, res.Metrics)
	}
	if got := ws.Predict(clock.now()); got.BeforeSeries != 20 || got.AfterSeries != 15 {
		t.Errorf("Predict under source-rule = before %d after %d, want 20 and 15", got.BeforeSeries, got.AfterSeries)
	}

	if _, err := ws.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: "merge"}); !errors.Is(err, ErrInvalidImportRules) {
		t.Errorf("Import rules=merge = %v, want ErrInvalidImportRules", err)
	}
	bad := 0.0
	if _, err := ws.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: ImportRulesKeep, IncludedDPM: &bad}); !errors.Is(err, ErrInvalidIncludedDPM) {
		t.Errorf("Import included_dpm=0 = %v, want ErrInvalidIncludedDPM", err)
	}
	if got := ws.State(); got != StateSnapshot {
		t.Errorf("State() after refused option checks = %v, want snapshot", got)
	}
}

// TestImportCapacityCheckedBeforeFreeze: with the catalogue's metric and
// string caps set low, a file whose zero-series metrics or metadata strings
// exceed them fails with exceeds_capacity before Freeze, leaving an empty
// live workspace; a committed import reports the file's cap state.
func TestImportCapacityCheckedBeforeFreeze(t *testing.T) {
	newCapped := func(t *testing.T, clock *importClock, bc catalogue.BudgetConfig) *Workspace {
		t.Helper()
		ws := New(Options{Config: config.Defaults(), Now: clock.now, budgetConfig: &bc})
		t.Cleanup(ws.Close)
		return ws
	}
	series := seriesLine("__name__", "m_a", "pod", "p1")

	t.Run("zero-series metrics over the metric cap", func(t *testing.T) {
		clock := newImportClock()
		bc := catalogue.DefaultBudgetConfig()
		bc.MaxMetricsGlobal = 2
		ws := newCapped(t, clock, bc)
		data := gzipLines(headerLine(1, false, "", 0), emptyRulesLine, series,
			metricLine("m_a", 1, ""), metricLine("z_one", 0, ""), metricLine("z_two", 0, ""), endLine(1, 3))
		_, err := ws.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: ImportRulesKeep})
		var se *snapshot.Error
		if !errors.As(err, &se) || se.Reason != snapshot.ReasonExceedsCapacity || se.CapReason != "metric_limit" {
			t.Fatalf("Import = %v, want exceeds_capacity naming metric_limit", err)
		}
		assertEmptyLive(t, ws, clock.now())
	})

	t.Run("metadata strings over the string cap", func(t *testing.T) {
		clock := newImportClock()
		bc := catalogue.DefaultBudgetConfig()
		bc.MaxStringBytesGlobal = 4096
		ws := newCapped(t, clock, bc)
		help := strings.Repeat("h", config.MaxHelpBytes)
		lines := []string{headerLine(1, false, "", 0), emptyRulesLine, series, metricLine("m_a", 1, "")}
		for i := range 6 {
			lines = append(lines, metricLine(fmt.Sprintf("z_%d", i), 0, help))
		}
		lines = append(lines, endLine(1, 7))
		_, err := ws.Import(context.Background(), bytes.NewReader(gzipLines(lines...)), ImportOptions{Rules: ImportRulesKeep})
		var se *snapshot.Error
		if !errors.As(err, &se) || se.Reason != snapshot.ReasonExceedsCapacity || se.CapReason != "string_memory" {
			t.Fatalf("Import = %v, want exceeds_capacity naming string_memory", err)
		}
		assertEmptyLive(t, ws, clock.now())
	})

	t.Run("committed import reports the file's cap state", func(t *testing.T) {
		clock := newImportClock()
		bc := catalogue.DefaultBudgetConfig()
		bc.MaxMetricsGlobal = 2
		ws := newCapped(t, clock, bc)
		data := gzipLines(headerLine(1, true, "series_limit", 7), emptyRulesLine, series,
			metricLine("m_a", 1, ""), metricLine("z_one", 0, "Zero-series metric."), endLine(1, 2))
		if _, err := ws.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: ImportRulesKeep}); err != nil {
			t.Fatalf("Import: %v", err)
		}
		sum := ws.Catalogue.Summary(clock.now())
		if !sum.CapReached || sum.CapReason != "series_limit" || sum.OverflowEstimatedSeries != 7 {
			t.Errorf("Summary cap state = (%v, %q, %d), want the file's (true, series_limit, 7)", sum.CapReached, sum.CapReason, sum.OverflowEstimatedSeries)
		}
		if sum.MetricCount != 2 || sum.CapturedSeries != 1 {
			t.Errorf("Summary = %d metrics %d series, want 2 and 1", sum.MetricCount, sum.CapturedSeries)
		}
	})
}

// TestImportStateTransitions: an import owns the catalogue (reset and a
// second import refused while importing), ingest is refused while importing
// and in snapshot, and reset from snapshot accepts ingest again.
func TestImportStateTransitions(t *testing.T) {
	clock := newImportClock()
	ws := New(Options{Config: config.Defaults(), Now: clock.now})
	defer ws.Close()
	data := sourceSnapshot(t, 3000, emptyRuleSet(), 1)
	req := func() *http.Request { return httptest.NewRequest(http.MethodPost, "/api/v1/write", nil) }

	var resetErr, importErr, resolveErr error
	body, fired := duringLoad(ws, data, 0, func() {
		resetErr = ws.Reset()
		_, importErr = ws.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: ImportRulesKeep})
		_, resolveErr = ws.ResolveIngest(req())
	})
	if _, err := ws.Import(context.Background(), body, ImportOptions{Rules: ImportRulesKeep}); err != nil {
		t.Fatalf("Import: %v", err)
	}
	if !fired() {
		t.Fatal("never acted during the load")
	}
	if !errors.Is(resetErr, ErrImporting) || !errors.Is(importErr, ErrImporting) {
		t.Errorf("while importing: Reset = %v, Import = %v, want ErrImporting for both", resetErr, importErr)
	}
	if !errors.Is(resolveErr, ingest.ErrReadOnly) {
		t.Errorf("ResolveIngest while importing = %v, want ingest.ErrReadOnly", resolveErr)
	}

	if got := ws.State(); got != StateSnapshot {
		t.Fatalf("State() = %v, want snapshot", got)
	}
	if _, err := ws.ResolveIngest(req()); !errors.Is(err, ingest.ErrReadOnly) {
		t.Errorf("ResolveIngest in snapshot = %v, want ingest.ErrReadOnly", err)
	}
	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), oneSeriesBatch(clock.now(), "late_total", "a"), ws.Recorder()); !errors.Is(err, ErrReadOnly) {
		t.Errorf("Record in snapshot = %v, want ErrReadOnly", err)
	}
	if got := ws.Catalogue.CapturedSeries(); got != 3000 {
		t.Errorf("CapturedSeries in snapshot = %d, want 3000", got)
	}

	if err := ws.Reset(); err != nil {
		t.Fatalf("Reset from snapshot: %v", err)
	}
	if got := ws.State(); got != StateLive || ws.Snapshot() != nil {
		t.Fatalf("after reset: State() = %v, Snapshot() = %+v, want live and nil", got, ws.Snapshot())
	}
	if st := ws.budget.Stats(); st != (catalogue.BudgetStats{}) {
		t.Errorf("GlobalBudget.Stats() after reset = %+v, want zero", st)
	}
	if _, err := ws.ResolveIngest(req()); err != nil {
		t.Errorf("ResolveIngest after reset = %v, want nil", err)
	}
	recordLive(t, ws, clock.now(), "live_again_total", "a")
	// The live catalogue ages series out again.
	clock.advance(2 * config.DefaultActiveWindow)
	ws.Sweep(clock.now())
	if got := ws.Catalogue.CapturedSeries(); got != 0 {
		t.Errorf("CapturedSeries after the active window = %d, want 0 (catalogue live, not frozen)", got)
	}
}

// TestRemoteWriteConflictWhileImportingAndInSnapshot drives POST
// /api/v1/write through the ingest handler with the workspace as resolver.
func TestRemoteWriteConflictWhileImportingAndInSnapshot(t *testing.T) {
	clock := newImportClock()
	ws := New(Options{Config: config.Defaults(), Now: clock.now})
	defer ws.Close()
	h := ingest.NewHandler(ingest.Options{Resolver: ws})
	post := func() int {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, nil)))
		req.Header.Set("Content-Type", ingest.ContentTypePRW1)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	if got := post(); got != http.StatusNoContent {
		t.Fatalf("live write = %d, want 204", got)
	}
	data := sourceSnapshot(t, 3000, emptyRuleSet(), 1)
	var during int
	body, fired := duringLoad(ws, data, 0, func() { during = post() })
	if _, err := ws.Import(context.Background(), body, ImportOptions{Rules: ImportRulesKeep}); err != nil {
		t.Fatalf("Import: %v", err)
	}
	if !fired() || during != http.StatusConflict {
		t.Errorf("write while importing = %d, want 409", during)
	}
	if got := post(); got != http.StatusConflict {
		t.Errorf("write in snapshot = %d, want 409", got)
	}
	if err := ws.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if got := post(); got != http.StatusNoContent {
		t.Errorf("write after reset = %d, want 204", got)
	}
}

// TestImportHonoursConfiguredSnapshotMaxBytes proves Workspace.Import enforces
// Config.SnapshotMaxBytes on the decompressed stream.
func TestImportHonoursConfiguredSnapshotMaxBytes(t *testing.T) {
	// 12,000 series produces ~1.3 MiB decompressed NDJSON, over the 1 MiB
	// configured cap and well under the 256 MiB compressed cap.
	data := sourceSnapshot(t, 12_000, emptyRuleSet(), 1)

	cfgTight := config.Defaults()
	cfgTight.SnapshotMaxBytes = config.MinSnapshotMaxBytes // 1 MiB
	wsTight := New(Options{Config: cfgTight, Now: newImportClock().now})
	defer wsTight.Close()

	_, err := wsTight.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: ImportRulesKeep})
	var se *snapshot.Error
	if !errors.As(err, &se) || !se.TooLarge() {
		t.Fatalf("Import under 1 MiB cap: err = %v, want *snapshot.Error TooLarge", err)
	}
	if wsTight.State() != StateLive {
		t.Errorf("State() after too-large import = %v, want live", wsTight.State())
	}

	cfgWide := config.Defaults()
	cfgWide.SnapshotMaxBytes = 4 << 20 // 4 MiB
	wsWide := New(Options{Config: cfgWide, Now: newImportClock().now})
	defer wsWide.Close()

	res, err := wsWide.Import(context.Background(), bytes.NewReader(data), ImportOptions{Rules: ImportRulesKeep})
	if err != nil {
		t.Fatalf("Import under 4 MiB cap: err = %v", err)
	}
	if res.Series != 12_000 {
		t.Errorf("Series = %d, want 12000", res.Series)
	}
}
