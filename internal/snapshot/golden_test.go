// SPDX-License-Identifier: Apache-2.0

package snapshot_test

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/snapshot"
)

var updateGolden = flag.Bool("update", false, "rewrite testdata/golden.v1.ndjson.gz from the golden fixture")

const goldenPath = "testdata/golden.v1.ndjson.gz"

// goldenRules is the rule set written into the golden file.
func goldenRules() rules.RuleSet {
	return rs(
		rules.Rule{ID: "drop-debug", Kind: rules.KindDropMetric, Enabled: true, MatchType: rules.MatchPrefix, Metric: "debug_", Comment: "Debug metrics are not shipped."},
		rules.Rule{ID: "host", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"instance"}, Regex: "(.*):.*", TargetLabel: "host", Replacement: strp("$1")},
		rules.Rule{ID: "drop-pod", Kind: rules.KindDropLabel, Enabled: false, Regex: "pod"},
	)
}

// goldenWriteOptions fixes every input to Write except the catalogue.
func goldenWriteOptions() snapshot.WriteOptions {
	return snapshot.WriteOptions{
		Rules:         goldenRules(),
		IncludedDPM:   1,
		Now:           t0.Add(90 * time.Second),
		ExportedAt:    t0.Add(2 * time.Hour),
		CapturedAt:    t0.Add(90 * time.Second),
		SourceVersion: "v1.1.0",
	}
}

// goldenSource builds the catalogue behind the golden file: invented metric
// names, RFC 5737 addresses, a counter, a gauge, a native histogram, a summary
// with quantiles, a metric with no series left, and label values that need
// JSON escaping.
func goldenSource(tb testing.TB) *catalogue.Catalogue {
	tb.Helper()
	cat := newCat(tb, catOpts{})
	prw2 := pipeline.ProtocolPRW2
	var recs []pipeline.SeriesRecord
	for _, inst := range []string{"192.0.2.10:9100", "198.51.100.20:9100", "203.0.113.30:9100"} {
		for _, status := range []string{"200", "404"} {
			recs = append(recs, meta(ser("demo_http_requests_total", "instance", inst, "job", "demo-api", "status", status), pipeline.MetricTypeCounter, "Requests served by the demo API.", ""))
		}
		recs = append(recs, meta(ser("demo_queue_depth", "instance", inst, "queue", "jobs \"main\"\tq\xc3\xa9"), pipeline.MetricTypeGauge, "Items waiting.", "items"))
		h := meta(ser("demo_request_latency_seconds", "instance", inst), pipeline.MetricTypeHistogram, "Request latency.", "seconds")
		h.SampleCount, h.HistogramCount = 0, 1
		recs = append(recs, h)
	}
	for _, q := range []string{"0.5", "0.99"} {
		recs = append(recs, meta(ser("demo_rpc_duration_seconds", "instance", "192.0.2.10:9100", "quantile", q), pipeline.MetricTypeSummary, "RPC latency.", "seconds"))
	}
	recs = append(recs, ser("debug_demo_cache_entries", "instance", "192.0.2.10:9100"), ser("demo_retired_total", "instance", "192.0.2.10:9100"))
	recordAt(tb, cat, prw2, t0, recs...)
	again := recs[0]
	again.SampleCount = 4
	recordAt(tb, cat, prw2, t0.Add(30*time.Second), again)
	gone := ser("demo_retired_total", "instance", "192.0.2.10:9100")
	gone.LastIsStale = true
	recordAt(tb, cat, prw2, t0.Add(60*time.Second), gone)
	return cat
}

// splitRecords returns the non-series records in order and the series
// records sorted, since series order follows the per-process hash seed.
func splitRecords(lines []string) (other, series []string) {
	for _, l := range lines {
		if strings.HasPrefix(l, `{"type":"series"`) {
			series = append(series, l)
		} else {
			other = append(other, l)
		}
	}
	slices.Sort(series)
	return other, series
}

// TestGoldenV1Writer: Write still produces the checked-in v1 file (series
// order aside). Run with -update to rewrite it after an intended change, which
// for v1 may only add fields.
func TestGoldenV1Writer(t *testing.T) {
	data := export(t, goldenSource(t), goldenWriteOptions())
	if *updateGolden {
		if err := os.MkdirAll(filepath.Dir(goldenPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(goldenPath, data, 0o644); err != nil { //nolint:gosec // a checked-in test fixture
			t.Fatal(err)
		}
	}
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read %s: %v", goldenPath, err)
	}
	wantOther, wantSeries := splitRecords(gunzipLines(t, golden))
	gotOther, gotSeries := splitRecords(gunzipLines(t, data))
	if !slices.Equal(gotOther, wantOther) || !slices.Equal(gotSeries, wantSeries) {
		t.Fatalf("Write output differs from %s:\ngot:\n%s\n%s\nwant:\n%s\n%s", goldenPath,
			strings.Join(gotOther, "\n"), strings.Join(gotSeries, "\n"), strings.Join(wantOther, "\n"), strings.Join(wantSeries, "\n"))
	}
}

// TestGoldenV1Loads: the checked-in v1 file loads, and a later reader must
// keep loading it (docs/design.md Section 15, Versioning and Compatibility).
func TestGoldenV1Loads(t *testing.T) {
	data, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read %s: %v", goldenPath, err)
	}
	cat, res := importFrozen(t, data, catOpts{})
	h := res.Header
	if h.Format != snapshot.Format || h.Version != 1 || h.CardiscopeVersion != "v1.1.0" || h.Series != 15 ||
		!h.ExportedAt.Equal(t0.Add(2*time.Hour)) || !h.CapturedAt.Equal(t0.Add(90*time.Second)) || h.IncludedDPM != 1 ||
		!h.DPMKnown || h.ActiveWindowSeconds != 1200 || h.Ingest.CapReached {
		t.Fatalf("header = %+v", h)
	}
	if !reflect.DeepEqual(res.Rules, goldenRules()) {
		t.Fatalf("rules = %+v", res.Rules)
	}
	if res.Series != 15 || res.Metrics != 6 || cat.CapturedSeries() != 15 {
		t.Fatalf("loaded %d series and %d metrics (catalogue %d series), want 15 and 6", res.Series, res.Metrics, cat.CapturedSeries())
	}
	var got []string
	for _, m := range cat.Metrics(t0.Add(48 * time.Hour)) {
		dpm := "nil"
		if m.EstimatedDPM != nil {
			dpm = fmt.Sprint(*m.EstimatedDPM)
		}
		got = append(got, fmt.Sprintf("%s %s %q %q series=%d dpm=%s native=%v", m.Name, m.Type, m.Help, m.Unit, m.ActiveSeries, dpm, m.HasNativeHistogram))
	}
	want := []string{
		`demo_http_requests_total counter "Requests served by the demo API." "" series=6 dpm=6.666666666666667 native=false`,
		`demo_queue_depth gauge "Items waiting." "items" series=3 dpm=2 native=false`,
		`demo_request_latency_seconds histogram "Request latency." "seconds" series=3 dpm=2 native=true`,
		`demo_rpc_duration_seconds summary "RPC latency." "seconds" series=2 dpm=1.3333333333333333 native=false`,
		`debug_demo_cache_entries unknown "" "" series=1 dpm=0.6666666666666666 native=false`,
		`demo_retired_total unknown "" "" series=0 dpm=1.3333333333333333 native=false`,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("metrics:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if !cat.HasSeries([]pipeline.LabelPair{{Name: "__name__", Value: "demo_queue_depth"}, {Name: "instance", Value: "203.0.113.30:9100"}, {Name: "queue", Value: "jobs \"main\"\tq\xc3\xa9"}}) {
		t.Fatal("escaped label value not loaded byte for byte")
	}
}

// TestExportRacingIngestLoadsCleanly: exports taken while writers add series
// and send staleness markers, and a sweeper evicts series and drains metrics
// (so metrics leave the table and come back under new IDs mid-pass), always
// load cleanly with consistent counts.
func TestExportRacingIngestLoadsCleanly(t *testing.T) {
	src := newCat(t, catOpts{})
	ctx, cancel := context.WithCancel(context.Background())
	var (
		wg     sync.WaitGroup
		writes atomic.Int64
	)
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				name := fmt.Sprintf("churn_%d_%d", g, i%7)
				r := ser(name, "id", fmt.Sprintf("%d", i%3))
				r.LastIsStale = i%5 == 0
				recordAt(t, src, pipeline.ProtocolPRW2, t0, r)
				writes.Add(1)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			src.Sweep(t0.Add(30 * time.Minute)) // past the active window and the DPM ring
		}
	}()
	defer func() {
		cancel()
		wg.Wait()
	}()

	for i := range 40 {
		var buf bytes.Buffer
		if _, err := snapshot.Write(context.Background(), &buf, src, snapshot.WriteOptions{Now: t0.Add(time.Minute)}); err != nil {
			t.Fatalf("export %d: %v", i, err)
		}
		dst := newCat(t, catOpts{})
		res, err := snapshot.Load(context.Background(), &buf, dst, snapshot.LoadOptions{})
		if err != nil {
			t.Fatalf("export %d does not load: %v", i, err)
		}
		if res.Series != dst.CapturedSeries() || res.Metrics != int64(len(dst.Metrics(t0))) {
			t.Fatalf("export %d: result %d series %d metrics, catalogue %d and %d", i, res.Series, res.Metrics, dst.CapturedSeries(), len(dst.Metrics(t0)))
		}
	}
	if writes.Load() == 0 {
		t.Fatal("no concurrent writes happened")
	}
}
