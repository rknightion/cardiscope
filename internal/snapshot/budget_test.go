// SPDX-License-Identifier: Apache-2.0

//go:build loadbudget

package snapshot_test

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/snapshot"
)

// The #18 1M gates (docs/design.md, #18 Build Plan, PR 2). Run by
// just bench-load-1m, not in CI.
const (
	snap1MSeries       = 1_000_000
	snap1MMetrics      = 200
	snap1MGOMAXPROCS   = 4
	snap1MMaxWall      = 150 * time.Second // a quarter of the 10m deadline ceiling
	snap1MMaxTransient = 64 << 20
	snap1MMaxP95       = 500 * time.Millisecond
	snap1MPredictRuns  = 20
	hostileMaxAlloc    = 16 << 20
)

// TestSnapshot1M exports and loads the standard and realistic 1M shapes,
// recording file sizes, wall times, and transient heap, and rejects two
// hostile 4 MiB lines within a small allocation budget.
func TestSnapshot1M(t *testing.T) {
	prev := runtime.GOMAXPROCS(snap1MGOMAXPROCS)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	t.Logf("host: NumCPU=%d GOMAXPROCS=%d %s/%s %s", runtime.NumCPU(), runtime.GOMAXPROCS(0), runtime.GOOS, runtime.GOARCH, runtime.Version())

	for _, shape := range []struct {
		name  string
		build func(tb testing.TB, cat *catalogue.Catalogue, now time.Time)
	}{
		{"standard", recordStandard1M},
		{"realistic", recordRealistic1M},
	} {
		t.Run(shape.name, func(t *testing.T) { snapshotShape1M(t, shape.build) })
	}
	t.Run("hostile_lines", testHostileLines)
}

func new1MCatalogue() *catalogue.Catalogue {
	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxSeriesGlobal = snap1MSeries
	return catalogue.New(catalogue.Options{
		ActiveWindow: config.DefaultActiveWindow,
		MaxSeries:    snap1MSeries,
		Budget:       catalogue.NewGlobalBudget(cfg),
	})
}

func snapshotShape1M(t *testing.T, build func(tb testing.TB, cat *catalogue.Catalogue, now time.Time)) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	src := new1MCatalogue()
	build(t, src, now)
	if s := src.Summary(now); s.CapturedSeries != snap1MSeries || s.CapReached {
		src.Close()
		t.Fatalf("source holds %d series (cap reached %v %q), want %d", s.CapturedSeries, s.CapReached, s.CapReason, snap1MSeries)
	}

	// Predict on the live source, for comparison with the loaded catalogue.
	srcGateP95, _ := predictP95(t, src, gate1MRules(), now)
	srcP95, _ := predictP95(t, src, snap1MRules(), now)
	t.Logf("Predict on the live source: p95 %v (1M gate rules), %v (snapshot rules)", srcGateP95, srcP95)

	path := filepath.Join(t.TempDir(), snapshot.FileName)
	f, err := os.Create(path) //nolint:gosec // test temp dir
	if err != nil {
		t.Fatal(err)
	}
	var stats snapshot.WriteStats
	bw := bufio.NewWriterSize(f, 1<<20)
	exportWall, exportPeak := measure(func() {
		stats, err = snapshot.Write(context.Background(), bw, src, snapshot.WriteOptions{Now: now, Rules: snap1MRules()})
		if err == nil {
			err = bw.Flush()
		}
	})
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	src.Close()
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("export: %d series, %d metrics, %.1f MiB NDJSON, %.2f MiB gzip, wall %v, transient heap %.1f MiB",
		stats.Series, stats.Metrics, mib(stats.DecompressedBytes), mib(fi.Size()), exportWall.Round(time.Millisecond), mib(exportPeak))

	dst := new1MCatalogue()
	defer dst.Close()
	in, err := os.Open(path) //nolint:gosec // test temp dir
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Close() }()
	var res *snapshot.Result
	runtime.GC()
	loadWall, loadPeakLive := measurePeakLive(func() {
		res, err = snapshot.Load(context.Background(), in, dst, snapshot.LoadOptions{MaxSeries: snap1MSeries, Now: now})
	})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	runtime.GC()
	loaded := liveHeap()
	loadTransient := int64(loadPeakLive) - int64(loaded)
	t.Logf("load: %d series, %d metrics, wall %v, loaded catalogue live heap %.1f MiB, peak live %.1f MiB, transient %.1f MiB",
		res.Series, res.Metrics, loadWall.Round(time.Millisecond), mib(int64(loaded)), mib(int64(loadPeakLive)), mib(loadTransient))

	dst.Freeze(res.Frozen)
	p95, pred := predictP95(t, dst, gate1MRules(), now.Add(time.Hour))
	t.Logf("Predict on the loaded catalogue, 1M gate rules: p95 %v (before %d dropped %d collapsed %d after %d)",
		p95, pred.BeforeSeries, pred.DroppedSeries, pred.CollapsedSeries, pred.AfterSeries)
	snapP95, pred := predictP95(t, dst, snap1MRules(), now.Add(time.Hour))
	t.Logf("Predict on the loaded catalogue, snapshot rules: p95 %v (before %d dropped %d collapsed %d after %d)",
		snapP95, pred.BeforeSeries, pred.DroppedSeries, pred.CollapsedSeries, pred.AfterSeries)

	switch {
	case res.Series != snap1MSeries || stats.Series != snap1MSeries:
		t.Errorf("exported %d and loaded %d series, want %d", stats.Series, res.Series, snap1MSeries)
	case exportWall > snap1MMaxWall || loadWall > snap1MMaxWall:
		t.Errorf("export %v or load %v over %v", exportWall, loadWall, snap1MMaxWall)
	case exportPeak > snap1MMaxTransient:
		t.Errorf("export transient heap %.1f MiB over %d MiB", mib(exportPeak), snap1MMaxTransient>>20)
	case loadTransient > snap1MMaxTransient:
		t.Errorf("load transient heap %.1f MiB over %d MiB", mib(loadTransient), snap1MMaxTransient>>20)
	case p95 >= snap1MMaxP95:
		t.Errorf("Predict p95 %v with the 1M gate rules, want < %v", p95, snap1MMaxP95)
	case fi.Size() > snapshot.MaxCompressedBytes/4 || stats.DecompressedBytes > snapshot.MaxDecompressedBytes/4:
		t.Errorf("file %.1f MiB gzip / %.1f MiB NDJSON exceeds a quarter of a size cap: raise the cap and update Section 15", mib(fi.Size()), mib(stats.DecompressedBytes))
	}
}

// predictP95 runs Predict snap1MPredictRuns times and returns the p95 and
// the last prediction.
func predictP95(tb testing.TB, cat *catalogue.Catalogue, rs rules.RuleSet, at time.Time) (time.Duration, rules.Prediction) {
	tb.Helper()
	durations := make([]time.Duration, snap1MPredictRuns)
	var pred rules.Prediction
	for i := range durations {
		start := time.Now()
		var err error
		pred, err = rules.Predict(cat, rs, config.DefaultIncludedDPM, at, nil)
		durations[i] = time.Since(start)
		if err != nil {
			tb.Fatal(err)
		}
	}
	slices.SortFunc(durations, cmp.Compare)
	return durations[int(math.Ceil(0.95*float64(len(durations))))-1], pred
}

// measure runs fn with frequent garbage collection and returns its wall time
// and its peak live heap above the live heap before it started.
func measure(fn func()) (time.Duration, int64) {
	runtime.GC()
	base := liveHeap()
	wall, peak := measurePeakLive(fn)
	return wall, int64(peak) - int64(base)
}

// measurePeakLive runs fn and returns its wall time and the largest live heap
// (marked live at the end of a GC cycle) seen while it ran. GOGC is lowered
// so cycles, and samples, are frequent.
func measurePeakLive(fn func()) (time.Duration, uint64) {
	old := debug.SetGCPercent(10)
	defer debug.SetGCPercent(old)
	var (
		peak uint64
		mu   sync.Mutex
		done = make(chan struct{})
		wg   sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(2 * time.Millisecond)
		defer tick.Stop()
		for {
			v := liveHeap()
			mu.Lock()
			peak = max(peak, v)
			mu.Unlock()
			select {
			case <-done:
				return
			case <-tick.C:
			}
		}
	}()
	start := time.Now()
	fn()
	wall := time.Since(start)
	runtime.GC()
	close(done)
	wg.Wait()
	return wall, peak
}

func liveHeap() uint64 {
	s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

func allocBytes() uint64 {
	s := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

func mib(n int64) float64 { return float64(n) / (1 << 20) }

// gate1MRules is realisticBudgetRuleSet from internal/rules/budget_test.go,
// the rule set TestPredict1M holds to the 500 ms 1M gate; keep the two equal.
func gate1MRules() rules.RuleSet {
	sep := "/"
	return rs(
		rules.Rule{ID: "r-drop-debug", Kind: rules.KindDropMetric, Enabled: true, Metric: "debug_metric_", MatchType: rules.MatchPrefix},
		rules.Rule{ID: "r-drop-pod-on-svc020", Kind: rules.KindDropMetricLabel, Enabled: true, Metric: "svc_metric_020_total", MatchType: rules.MatchExact, Label: "pod"},
		rules.Rule{ID: "r-drop-instance", Kind: rules.KindDropLabel, Enabled: true, Regex: "instance"},
		rules.Rule{ID: "r-replace-region-env", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"region", "env"}, Separator: &sep, Regex: "(.*)/(.*)", TargetLabel: "zone_env", Replacement: strp("$1-$2")},
	)
}

// snap1MRules is the rule set written into the 1M files, with a replace on
// the near-unique instance values; its Predict time is logged, not gated.
func snap1MRules() rules.RuleSet {
	return rs(
		rules.Rule{ID: "drop-debug", Kind: rules.KindDropMetric, Enabled: true, MatchType: rules.MatchPrefix, Metric: "debug_"},
		rules.Rule{ID: "drop-pod", Kind: rules.KindDropLabel, Enabled: true, Regex: "pod"},
		rules.Rule{ID: "drop-5xx", Kind: rules.KindDropSeries, Enabled: true, Label: "status", Regex: "5.."},
		rules.Rule{ID: "host", Kind: rules.KindReplace, Enabled: true, SourceLabels: []string{"instance"}, Regex: "(.*):.*", TargetLabel: "host", Replacement: strp("$1")},
	)
}

// record1M records 1M series in batches of 1,000, each built by labels.
func record1M(tb testing.TB, cat *catalogue.Catalogue, now time.Time, labels func(m, s int) []pipeline.LabelPair) {
	tb.Helper()
	perMetric := snap1MSeries / snap1MMetrics
	batch := make([]pipeline.SeriesRecord, 0, 1000)
	flush := func() {
		recordAt(tb, cat, pipeline.ProtocolPRW2, now, batch...)
		batch = batch[:0]
	}
	for m := range snap1MMetrics {
		for s := range perMetric {
			batch = append(batch, pipeline.SeriesRecord{Labels: labels(m, s), SampleCount: 1, HasNonStale: true, HasTimestamp: true,
				MinTimestampMs: now.UnixMilli(), MaxTimestampMs: now.UnixMilli()})
			if len(batch) == cap(batch) {
				flush()
			}
		}
	}
	if len(batch) > 0 {
		flush()
	}
}

func metricName1M(m int) string {
	if m < 20 {
		return fmt.Sprintf("debug_metric_%03d_total", m)
	}
	return fmt.Sprintf("svc_metric_%03d_total", m)
}

var (
	clusters   = [...]string{"eu-west-1", "us-east-1"}
	envs       = [...]string{"prod", "staging", "dev"}
	methods    = [...]string{"GET", "POST", "PUT", "DELETE", "PATCH"}
	namespaces = [...]string{"payments", "checkout", "edge", "batch"}
	regions    = [...]string{"eu-west", "us-east", "ap-south"}
	statuses   = [...]string{"200", "204", "400", "500"}
)

// recordStandard1M is the TestBudget100k shape at 1M: 200 metrics of 5,000
// series, ten labels each.
func recordStandard1M(tb testing.TB, cat *catalogue.Catalogue, now time.Time) {
	pods := make([]string, snap1MSeries/snap1MMetrics)
	for s := range pods {
		pods[s] = fmt.Sprintf("pod-%04d", s)
	}
	record1M(tb, cat, now, func(m, s int) []pipeline.LabelPair {
		return []pipeline.LabelPair{
			{Name: "__name__", Value: metricName1M(m)},
			{Name: "cluster", Value: clusters[s%len(clusters)]},
			{Name: "env", Value: envs[s%len(envs)]},
			{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:8080", s%200+1)},
			{Name: "job", Value: fmt.Sprintf("svc-%02d", m%20)},
			{Name: "method", Value: methods[s%len(methods)]},
			{Name: "namespace", Value: namespaces[s%len(namespaces)]},
			{Name: "pod", Value: pods[s]},
			{Name: "region", Value: regions[s%len(regions)]},
			{Name: "status", Value: statuses[s%len(statuses)]},
		}
	})
}

// recordRealistic1M is the realistic shape: hashed pod names and random
// instance addresses (RFC 5737 hosts on random ports), ten labels.
func recordRealistic1M(tb testing.TB, cat *catalogue.Catalogue, now time.Time) {
	rng := rand.New(rand.NewPCG(18, 1))
	nets := [...]string{"192.0.2", "198.51.100", "203.0.113"}
	record1M(tb, cat, now, func(m, s int) []pipeline.LabelPair {
		job := fmt.Sprintf("svc-%02d", m%20)
		return []pipeline.LabelPair{
			{Name: "__name__", Value: metricName1M(m)},
			{Name: "cluster", Value: clusters[rng.IntN(len(clusters))]},
			{Name: "env", Value: envs[rng.IntN(len(envs))]},
			{Name: "instance", Value: fmt.Sprintf("%s.%d:%d", nets[rng.IntN(len(nets))], 1+rng.IntN(254), 1024+rng.IntN(64000))},
			{Name: "job", Value: job},
			{Name: "method", Value: methods[rng.IntN(len(methods))]},
			{Name: "namespace", Value: namespaces[rng.IntN(len(namespaces))]},
			{Name: "pod", Value: fmt.Sprintf("%s-%08x-%05x", job, uint32(s*2654435761)^rng.Uint32(), s)}, //nolint:gosec // a name, not a size
			{Name: "region", Value: regions[rng.IntN(len(regions))]},
			{Name: "status", Value: statuses[rng.IntN(len(statuses))]},
		}
	})
}

// testHostileLines: a 4 MiB line of one-byte strings and a 4 MiB line holding
// one value are each rejected allocating under 16 MiB in all, an upper bound
// on the transient heap.
func testHostileLines(t *testing.T) {
	head := gunzipLines(t, export(t, newCat(t, catOpts{}), snapshot.WriteOptions{Now: t0}))[:2]
	prefix := `{"type":"series","labels":[`
	n := (snapshot.MaxLineBytes - len(prefix) - 2) / 4
	tiny := prefix + strings.TrimSuffix(strings.Repeat(`"a",`, n), ",") + "]}"
	one := prefix + `"__name__","` + strings.Repeat("v", snapshot.MaxLineBytes-len(prefix)-len(`"__name__","`)-3) + `"]}`
	for _, tc := range []struct {
		name, line, reason string
	}{
		{"one-byte strings", tiny, snapshot.ReasonTooManyLabels},
		{"one value", one, snapshot.ReasonInvalidLabel},
	} {
		if len(tc.line) > snapshot.MaxLineBytes || len(tc.line) < snapshot.MaxLineBytes-8 {
			t.Fatalf("%s: line is %d bytes, want just under %d", tc.name, len(tc.line), snapshot.MaxLineBytes)
		}
		data := gz(head[0], head[1], tc.line)
		runtime.GC()
		before := allocBytes()
		_, err := snapshot.Load(context.Background(), bytes.NewReader(data), newCat(t, catOpts{}), snapshot.LoadOptions{})
		allocated := allocBytes() - before
		se := asSnapshotError(t, err)
		t.Logf("%s: %d-byte line rejected with %s at line %d, %.2f MiB allocated", tc.name, len(tc.line), se.Reason, se.Line, mib(int64(allocated)))
		if se.Reason != tc.reason || se.Line != 3 {
			t.Errorf("%s: error %+v, want %s at line 3", tc.name, *se, tc.reason)
		}
		if allocated > hostileMaxAlloc {
			t.Errorf("%s: allocated %.2f MiB, want under %d MiB", tc.name, mib(int64(allocated)), hostileMaxAlloc>>20)
		}
	}
}
