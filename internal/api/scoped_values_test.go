// SPDX-License-Identifier: Apache-2.0

package api

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/workspace"
)

func TestScopedValuesSearchBeyondTopValuesOnImportedCappedCapture(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{maxSeries: 208})
	records := make([]pipeline.SeriesRecord, 0, 209)
	for i := 0; i < 104; i++ {
		records = append(records,
			capturedSeries("traffic_total", pipeline.MetricTypeCounter, "link", fmt.Sprintf("uplink-%03d", i)),
			capturedSeries("errors_total", pipeline.MetricTypeCounter, "link", "uplink-000", "replica", fmt.Sprint(i)),
		)
	}
	// Fill the capture, then send one value that cannot be inventoried.
	records = append(records, capturedSeries("traffic_total", pipeline.MetricTypeCounter, "link", "unrecorded"))
	seedBatch(t, src.ws, pipeline.ProtocolPRW2, snapT0, records)
	dst := newSnapEnv(t, snapEnvOpts{})
	if w := dst.importFile(src.exportOK(), "?rules=keep"); w.Code != http.StatusOK {
		t.Fatalf("import = %d %s", w.Code, w.Body.String())
	}

	const path = "/api/v1/labels/values"
	const body = `{"metrics":["traffic_total","errors_total"],"label":"link"}`
	page := draftJSON[scopedValuesResponse](t, draftPost(dst.h, t.Context(), path+"?limit=1", body))
	if page.Total != 104 || !page.Coverage.Truncated || !page.Coverage.Frozen || len(page.Values) != 1 || page.Values[0] != (TopValue{Value: "uplink-000", SeriesCount: 105}) {
		t.Fatalf("first page = %+v", page)
	}
	last := draftJSON[scopedValuesResponse](t, draftPost(dst.h, t.Context(), path+"?limit=1&page=104", body))
	if len(last.Values) != 1 || last.Values[0] != (TopValue{Value: "uplink-103", SeriesCount: 1}) {
		t.Errorf("last page = %+v", last)
	}
	searched := draftJSON[scopedValuesResponse](t, draftPost(dst.h, t.Context(), path, `{"metrics":["traffic_total","errors_total"],"label":"link","search":"103"}`))
	if searched.Total != 1 || len(searched.Values) != 1 || searched.Values[0] != (TopValue{Value: "uplink-103", SeriesCount: 1}) {
		t.Errorf("search = %+v", searched)
	}
}

func TestScopedValueRulesPreviewMatchesEmittedRelabel(t *testing.T) {
	ws, h := newTestAPI(t, snapT0)
	fixtures := []struct {
		name, id string
		link     *string
		included bool
		excluded bool
	}{
		{"traffic_total", "literal", new("xe.1[+]"), true, false},
		{"traffic_total", "not-literal", new("xeX1+"), false, true},
		{"traffic_total", "empty", new(""), true, false},
		{"errors_total", "missing", nil, true, false},
		{"errors_total", "literal", new("xe.1[+]"), true, false},
		{"errors_total", "new", new("future\nvalue"), false, true},
		{"exporter_health", "missing", nil, true, true},
		{"unrelated_total", "same-label", new("xe.1[+]"), true, true},
		{"traffic_total\nother", "separator-in-name", new("future"), true, true},
	}
	for _, f := range fixtures {
		attrs := []string{"fixture", f.id}
		if f.link != nil {
			attrs = append(attrs, "link", *f.link)
		}
		seedBatch(t, ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{capturedSeries(f.name, pipeline.MetricTypeCounter, attrs...)})
	}
	for _, mode := range []string{"include", "exclude"} {
		t.Run(mode, func(t *testing.T) {
			body := `{"metrics":["traffic_total","errors_total"],"label":"link","mode":"` + mode + `","values":["xe.1[+]",""]}`
			compiled := draftJSON[draftRequest](t, draftPost(h, t.Context(), "/api/v1/rules/scoped-values", body))
			candidate, err := json.Marshal(compiled)
			if err != nil {
				t.Fatal(err)
			}
			p := draftJSON[draftPreviewResponse](t, draftPost(h, t.Context(), previewPath, string(candidate)))
			a := draftJSON[draftEmitResponse](t, draftPost(h, t.Context(), previewPath+"/emit/alloy?preview_id="+p.PreviewID, string(candidate)))
			if a.Content == nil {
				t.Fatal("Alloy content missing")
			}
			configs := scopedAlloyRelabelConfigs(t, *a.Content)
			kept := map[string]int64{}
			for _, f := range fixtures {
				in := map[string]string{"__name__": f.name, "fixture": f.id}
				if f.link != nil {
					in["link"] = *f.link
				}
				original := labels.FromMap(in)
				builder := labels.NewBuilder(original)
				unchanged := builder.Labels()
				keep := relabel.ProcessBuilder(builder, configs...)
				want := f.included
				if mode == "exclude" {
					want = f.excluded
				}
				if keep != want || keep && !labels.Equal(builder.Labels(), unchanged) {
					t.Errorf("emitted relabel for %s/%s = keep:%v labels:%v; want keep:%v with original labels", f.name, f.id, keep, builder.Labels(), want)
				}
				if keep {
					kept[f.name]++
				}
			}
			if p.Total != 5 {
				t.Fatalf("preview omitted input metrics: %+v", p.Metrics)
			}
			for _, m := range p.Metrics {
				if m.AfterSeries != kept[m.MetricName] {
					t.Errorf("preview for %s says %d kept; emitted rules kept %d", m.MetricName, m.AfterSeries, kept[m.MetricName])
				}
			}
		})
	}
}

// Read just the emitted rule attributes; their values use the JSON subset of
// River syntax for this fixture. Prometheus executes the decoded rule blocks.
func scopedAlloyRelabelConfigs(t *testing.T, content string) []*relabel.Config {
	t.Helper()
	var out []*relabel.Config
	for _, block := range strings.Split(content, "\n\trule {\n")[1:] {
		attrs, _, ok := strings.Cut(block, "\n\t}")
		if !ok {
			t.Fatalf("unclosed emitted rule: %q", block)
		}
		fields := make(map[string]json.RawMessage)
		for _, attr := range strings.Split(attrs, "\n") {
			key, value, ok := strings.Cut(attr, "=")
			if !ok {
				t.Fatalf("invalid emitted attribute: %q", attr)
			}
			fields[strings.TrimSpace(key)] = json.RawMessage(strings.TrimSpace(value))
		}
		data, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		cfg := relabel.DefaultRelabelConfig
		if err := json.Unmarshal(data, &cfg); err != nil {
			t.Fatal(err)
		}
		if err := cfg.Validate(model.UTF8Validation); err != nil {
			t.Fatal(err)
		}
		out = append(out, &cfg)
	}
	if len(out) == 0 {
		t.Fatal("no emitted rules")
	}
	return out
}

func seedLargeScopedWorkspace(tb testing.TB, metricCount, seriesPerMetric int) (*workspace.Workspace, http.Handler) {
	tb.Helper()
	now := snapT0
	store := workspace.New(workspace.Options{
		Config: config.Defaults(),
		Now:    func() time.Time { return now },
	})
	tb.Cleanup(store.Close)
	h := workspace.CSRF(NewHandler(Options{
		Workspace: store,
		Now:       func() time.Time { return now },
	}))

	pipe := &pipeline.Pipeline{}
	batch := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now}
	flush := func() {
		if len(batch.Series) == 0 {
			return
		}
		if _, err := pipe.ProcessWithRecorder(context.Background(), batch, store.Catalogue); err != nil {
			tb.Fatalf("seed batch: %v", err)
		}
		batch.Series = batch.Series[:0]
	}
	for m := range metricCount {
		name := fmt.Sprintf("svc_metric_%03d_total", m)
		for s := range seriesPerMetric {
			batch.Series = append(batch.Series, pipeline.SeriesRecord{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: name},
					{Name: "cluster", Value: fmt.Sprintf("cluster-%02d", m%5)},
					{Name: "env", Value: fmt.Sprintf("env-%02d", s%4)},
					{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:9090", (s%250)+1)},
					{Name: "job", Value: fmt.Sprintf("job-%02d", m%10)},
					{Name: "namespace", Value: fmt.Sprintf("ns-%02d", m%8)},
					{Name: "pod", Value: fmt.Sprintf("pod-%03d", s)},
					{Name: "region", Value: fmt.Sprintf("region-%02d", s%10)},
					{Name: "service", Value: fmt.Sprintf("svc-%02d", m%12)},
					{Name: "team", Value: fmt.Sprintf("team-%02d", m%6)},
					{Name: "version", Value: fmt.Sprintf("v1.%d.0", s%5)},
					{Name: "zone", Value: fmt.Sprintf("zone-%02d", s%20)},
				},
				SampleCount:    1,
				HasNonStale:    true,
				HasTimestamp:   true,
				MinTimestampMs: now.UnixMilli(),
				MaxTimestampMs: now.UnixMilli(),
			})
			if len(batch.Series) >= 1000 {
				flush()
			}
		}
	}
	flush()
	return store, h
}

func TestScopedValuesParityAndEdgeCases(t *testing.T) {
	ws, h := newTestAPI(t, snapT0)
	seedBatch(t, ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{
		capturedSeries("alpha_total", pipeline.MetricTypeCounter, "region", "west-1", "slot", "1"),
		capturedSeries("alpha_total", pipeline.MetricTypeCounter, "region", "west-2", "slot", "2"),
		capturedSeries("alpha_total", pipeline.MetricTypeCounter, "region", "", "slot", "3"),
		capturedSeries("alpha_total", pipeline.MetricTypeCounter, "slot", "4"), // missing region label -> ""
		capturedSeries("beta_total", pipeline.MetricTypeCounter, "region", "east-1", "slot", "1"),
		capturedSeries("beta_total", pipeline.MetricTypeCounter, "region", "west-1", "slot", "2"),
		capturedSeries("gamma_total", pipeline.MetricTypeCounter, "region", "ignored-north", "slot", "1"),
	})

	const path = "/api/v1/labels/values"

	// Single metric with missing + empty label values.
	single := draftJSON[scopedValuesResponse](t, draftPost(h, t.Context(), path, `{"metrics":["alpha_total"],"label":"region"}`))
	wantSingle := []TopValue{
		{Value: "", SeriesCount: 2},
		{Value: "west-1", SeriesCount: 1},
		{Value: "west-2", SeriesCount: 1},
	}
	if single.Total != len(wantSingle) || !slices.Equal(single.Values, wantSingle) {
		t.Fatalf("single metric = %+v, want %+v", single, wantSingle)
	}
	if single.Coverage.CapturedSeries != 7 || single.Coverage.Frozen {
		t.Fatalf("single coverage = %+v", single.Coverage)
	}

	// Duplicate metric names must not double-count, and unknown metrics are ignored cleanly.
	dupAndUnknown := draftJSON[scopedValuesResponse](t, draftPost(h, t.Context(), path, `{"metrics":["alpha_total","alpha_total","missing_total"],"label":"region"}`))
	if dupAndUnknown.Total != single.Total || !slices.Equal(dupAndUnknown.Values, single.Values) {
		t.Fatalf("duplicate+unknown = %+v, want %+v", dupAndUnknown, single)
	}

	// All unknown metrics skip scanning and return empty values with valid coverage.
	unknownOnly := draftJSON[scopedValuesResponse](t, draftPost(h, t.Context(), path, `{"metrics":["missing_a","missing_b"],"label":"region"}`))
	if unknownOnly.Total != 0 || len(unknownOnly.Values) != 0 || unknownOnly.Coverage.CapturedSeries != 7 {
		t.Fatalf("unknown only = %+v", unknownOnly)
	}

	// Multi-metric with substring search and pagination.
	multiSearch := draftJSON[scopedValuesResponse](t, draftPost(h, t.Context(), path+"?limit=1&page=1", `{"metrics":["alpha_total","beta_total"],"label":"region","search":"west"}`))
	if multiSearch.Total != 2 || len(multiSearch.Values) != 1 || multiSearch.Values[0] != (TopValue{Value: "west-1", SeriesCount: 2}) {
		t.Fatalf("multi search page 1 = %+v", multiSearch)
	}
	multiSearchP2 := draftJSON[scopedValuesResponse](t, draftPost(h, t.Context(), path+"?limit=1&page=2", `{"metrics":["alpha_total","beta_total"],"label":"region","search":"west"}`))
	if multiSearchP2.Total != 2 || len(multiSearchP2.Values) != 1 || multiSearchP2.Values[0] != (TopValue{Value: "west-2", SeriesCount: 1}) {
		t.Fatalf("multi search page 2 = %+v", multiSearchP2)
	}

	// Frozen capture preserves counts, order, and Frozen coverage.
	src := newSnapEnv(t, snapEnvOpts{})
	seedBatch(t, src.ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{
		capturedSeries("alpha_total", pipeline.MetricTypeCounter, "region", "west-1"),
		capturedSeries("beta_total", pipeline.MetricTypeCounter, "region", "west-1"),
		capturedSeries("gamma_total", pipeline.MetricTypeCounter, "region", "north-1"),
	})
	dst := newSnapEnv(t, snapEnvOpts{})
	if w := dst.importFile(src.exportOK(), "?rules=keep"); w.Code != http.StatusOK {
		t.Fatalf("import = %d %s", w.Code, w.Body.String())
	}
	frozenSingle := draftJSON[scopedValuesResponse](t, draftPost(dst.h, t.Context(), path, `{"metrics":["alpha_total"],"label":"region"}`))
	if !frozenSingle.Coverage.Frozen || frozenSingle.Total != 1 || !slices.Equal(frozenSingle.Values, []TopValue{{Value: "west-1", SeriesCount: 1}}) {
		t.Fatalf("frozen single = %+v", frozenSingle)
	}
	frozenMulti := draftJSON[scopedValuesResponse](t, draftPost(dst.h, t.Context(), path, `{"metrics":["alpha_total","beta_total"],"label":"region"}`))
	if !frozenMulti.Coverage.Frozen || frozenMulti.Total != 1 || !slices.Equal(frozenMulti.Values, []TopValue{{Value: "west-1", SeriesCount: 2}}) {
		t.Fatalf("frozen multi = %+v", frozenMulti)
	}
}

func TestScopedValuesConflictWhileImporting(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{})
	src.seed()
	lines := gunzipLines(t, src.exportOK())

	e := newSnapEnv(t, snapEnvOpts{})
	e.seed()

	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.CloseWithError(io.ErrUnexpectedEOF) })
	reading := make(chan struct{})
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- e.do(http.MethodPost, snapImportPath+"?rules=keep", &signalReader{r: pr, first: reading}, gzipType, csrf)
	}()
	select {
	case <-reading:
	case rec := <-done:
		t.Fatalf("import ended early: %d %s", rec.Code, rec.Body.String())
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for import body read")
	}

	zw := gzip.NewWriter(pw)
	for _, l := range lines[:2] {
		_, _ = io.WriteString(zw, l+"\n")
	}
	if err := zw.Flush(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "import state", func() bool { return e.ws.State() == workspace.StateImporting })

	rec := draftPost(e.h, t.Context(), "/api/v1/labels/values", `{"metrics":["queue_jobs"],"label":"queue"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status while importing = %d %s, want 409", rec.Code, rec.Body.String())
	}

	for _, l := range lines[2:] {
		_, _ = io.WriteString(zw, l+"\n")
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	if imp := <-done; imp.Code != http.StatusOK {
		t.Fatalf("import = %d %s", imp.Code, imp.Body.String())
	}
}

func TestScopedValuesConcurrentIngestAndPurge(t *testing.T) {
	ws, h := newTestAPI(t, snapT0)
	var initSeries []pipeline.SeriesRecord
	for i := range 200 {
		initSeries = append(initSeries,
			capturedSeries("alpha_total", pipeline.MetricTypeCounter, "region", fmt.Sprintf("r-%02d", i%10), "slot", fmt.Sprint(i)),
			capturedSeries("beta_total", pipeline.MetricTypeCounter, "region", fmt.Sprintf("r-%02d", i%10), "slot", fmt.Sprint(i)),
			capturedSeries("gamma_total", pipeline.MetricTypeCounter, "region", fmt.Sprintf("r-%02d", i%10), "slot", fmt.Sprint(i)),
		)
	}
	seedBatch(t, ws, pipeline.ProtocolPRW2, snapT0, initSeries)

	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 10 {
			seedBatch(t, ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{
				capturedSeries("delta_total", pipeline.MetricTypeCounter, "region", fmt.Sprintf("new-%d", i), "slot", fmt.Sprint(i)),
			})
			if i == 5 {
				ws.Catalogue.Purge()
				seedBatch(t, ws, pipeline.ProtocolPRW2, snapT0, initSeries[:20])
			}
		}
	})
	wg.Go(func() {
		for range 20 {
			rec := draftPost(h, t.Context(), "/api/v1/labels/values", `{"metrics":["alpha_total","beta_total"],"label":"region"}`)
			if rec.Code != http.StatusOK && rec.Code != http.StatusConflict {
				t.Errorf("concurrent query status = %d %s, want 200 or 409", rec.Code, rec.Body.String())
			}
		}
	})
	wg.Wait()
}

func measureColdScopedValueAllocBytes(t *testing.T, h http.Handler, body string) (scopedValuesResponse, uint64) {
	t.Helper()
	var samples [3]uint64
	var last scopedValuesResponse
	for i := range samples {
		// Two GCs clear sync.Pool local and victim caches so scratch sizing
		// reflects the actual scanned/decoded series rather than a pooled slab.
		runtime.GC()
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		rec := draftPost(h, t.Context(), "/api/v1/labels/values?limit=100", body)
		runtime.ReadMemStats(&after)
		last = draftJSON[scopedValuesResponse](t, rec)
		samples[i] = after.TotalAlloc - before.TotalAlloc
	}
	slices.Sort(samples[:])
	return last, samples[1]
}

func TestScopedValuesSkipsUnselectedMetricsBeforeDecode(t *testing.T) {
	const (
		metricCount     = 400
		seriesPerMetric = 100
	)
	_, h := seedLargeScopedWorkspace(t, metricCount, seriesPerMetric)

	allMetrics := make([]string, 0, metricCount)
	for m := range metricCount {
		allMetrics = append(allMetrics, fmt.Sprintf("svc_metric_%03d_total", m))
	}
	allJSON, err := json.Marshal(allMetrics)
	if err != nil {
		t.Fatal(err)
	}
	allResp, allAlloc := measureColdScopedValueAllocBytes(t, h, `{"metrics":`+string(allJSON)+`,"label":"region"}`)
	if allResp.Total != 10 || allResp.Coverage.CapturedSeries != metricCount*seriesPerMetric {
		t.Fatalf("all response = %+v", allResp)
	}

	// 1 metric out of 400 (100 of 40,000 series): must not allocate full chunk buffers
	// for unselected series.
	singleBody := `{"metrics":["svc_metric_000_total"],"label":"region"}`
	singleResp, singleAlloc := measureColdScopedValueAllocBytes(t, h, singleBody)
	if singleResp.Total != 10 || singleResp.Coverage.CapturedSeries != metricCount*seriesPerMetric {
		t.Fatalf("single response = %+v", singleResp)
	}
	for _, tv := range singleResp.Values {
		if tv.SeriesCount != 10 {
			t.Fatalf("single value %+v, want SeriesCount=10", tv)
		}
	}

	// 5 metrics out of 400 (500 of 40,000 series).
	multiBody := `{"metrics":["svc_metric_000_total","svc_metric_001_total","svc_metric_002_total","svc_metric_003_total","svc_metric_004_total"],"label":"region"}`
	multiResp, multiAlloc := measureColdScopedValueAllocBytes(t, h, multiBody)
	if multiResp.Total != 10 || multiResp.Coverage.CapturedSeries != metricCount*seriesPerMetric {
		t.Fatalf("multi response = %+v", multiResp)
	}
	for _, tv := range multiResp.Values {
		if tv.SeriesCount != 50 {
			t.Fatalf("multi value %+v, want SeriesCount=50", tv)
		}
	}

	t.Logf("cold alloc bytes: single=%d multi=%d all=%d", singleAlloc, multiAlloc, allAlloc)

	if singleAlloc*3 > allAlloc {
		t.Fatalf("single-metric scoped value search allocated %d bytes vs full-scan %d bytes (want <= 1/3): unselected metrics are being copied/decoded", singleAlloc, allAlloc)
	}
	if multiAlloc*2 > allAlloc {
		t.Fatalf("5-metric scoped value search allocated %d bytes vs full-scan %d bytes (want <= 1/2): unselected metrics are being copied/decoded", multiAlloc, allAlloc)
	}
}

func TestScopedFilterBuilderSparseIDs(t *testing.T) {
	selected := map[string]struct{}{
		"alpha_total": {},
		"omega_total": {},
	}
	b := scopedFilterBuilder{selected: selected}
	// Visit in unsorted ID order (as a frozen catalogue can) across the flat/sparse boundary.
	entries := []struct {
		id   uint32
		name string
	}{
		{70_000, "unselected_high_total"},
		{2, "alpha_total"},
		{maxFlatScopedMetricID, "unselected_boundary_total"},
		{5, "unselected_low_total"},
		{65_600, "omega_total"},
	}
	for _, e := range entries {
		if !b.add(e.id, e.name) {
			t.Fatalf("add(%d, %q) stopped early for multi-metric selection", e.id, e.name)
		}
	}
	filter := b.build()
	if filter.matchedCount != 2 {
		t.Fatalf("matchedCount = %d, want 2", filter.matchedCount)
	}
	if len(filter.skipFlat) != 6 || !filter.skipFlat[5] || filter.skipFlat[2] {
		t.Fatalf("skipFlat = %v, want len 6 with only index 5 true", filter.skipFlat)
	}
	if _, ok := filter.skipSparse[maxFlatScopedMetricID]; !ok {
		t.Fatalf("skipSparse missing boundary ID %d", maxFlatScopedMetricID)
	}
	if _, ok := filter.skipSparse[70_000]; !ok {
		t.Fatalf("skipSparse missing high ID 70000")
	}
	if _, ok := filter.skipSparse[65_600]; ok {
		t.Fatalf("skipSparse must not contain selected ID 65600")
	}
}

func BenchmarkScopedValues100k(b *testing.B) {
	const (
		metricCount     = 500
		seriesPerMetric = 200
	)
	_, h := seedLargeScopedWorkspace(b, metricCount, seriesPerMetric)

	allMetrics := make([]string, 0, metricCount)
	for m := range metricCount {
		allMetrics = append(allMetrics, fmt.Sprintf("svc_metric_%03d_total", m))
	}
	allJSON, err := json.Marshal(allMetrics)
	if err != nil {
		b.Fatal(err)
	}

	cases := []struct {
		name string
		body string
	}{
		{
			name: "1_metric",
			body: `{"metrics":["svc_metric_000_total"],"label":"region"}`,
		},
		{
			name: "5_metrics",
			body: `{"metrics":["svc_metric_000_total","svc_metric_001_total","svc_metric_002_total","svc_metric_003_total","svc_metric_004_total"],"label":"region"}`,
		},
		{
			name: "all_500_metrics",
			body: `{"metrics":` + string(allJSON) + `,"label":"region"}`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				rec := draftPost(h, b.Context(), "/api/v1/labels/values", tc.body)
				if rec.Code != http.StatusOK {
					b.Fatalf("status = %d %s", rec.Code, rec.Body.String())
				}
			}
		})
	}
}
