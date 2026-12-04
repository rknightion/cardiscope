// SPDX-License-Identifier: Apache-2.0

//go:build loadbudget

package session_test

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/session"
)

const (
	combinedBudgetSeriesCount    = 100_000
	combinedBudgetMetricCount    = 200
	combinedBudgetScrapeCount    = 20
	combinedBudgetMetricsPerReq  = 10 // 10 metrics * 500 series = 5,000 series/request
	combinedBudgetMaxHeapInuse   = 100 << 20
	combinedBudgetMaxP95Predict  = 250 * time.Millisecond
	combinedBudgetMinSamplesPerS = 50_000.0
)

type combinedHistoryDropObserver struct {
	selfobs.NopHistoryObserver
	dropped atomic.Uint64
}

func (o *combinedHistoryDropObserver) ObserveSamplesDropped(_ string, n uint64) {
	o.dropped.Add(n)
}

type prw2SampleSpec struct {
	valueBits uint64
	timestamp int64
	startTS   int64
}

type prw2SeriesSpec struct {
	labelRefs []uint32
	sample    prw2SampleSpec
	metaType  uint64
	helpRef   uint32
	unitRef   uint32
}

func appendSignedVarint(b []byte, v int64) []byte {
	//nolint:gosec // intentional two's-complement bit-cast for protobuf int64 wire encoding
	return protowire.AppendVarint(b, uint64(v))
}

func encodePRW2BudgetRequest(symbols []string, series []prw2SeriesSpec) []byte {
	var b []byte
	for _, sym := range symbols {
		b = protowire.AppendTag(b, 4, protowire.BytesType)
		b = protowire.AppendString(b, sym)
	}
	for i := range series {
		s := &series[i]
		var tsb []byte

		var packed []byte
		for _, ref := range s.labelRefs {
			packed = protowire.AppendVarint(packed, uint64(ref))
		}
		tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, packed)

		var sb []byte
		sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
		sb = protowire.AppendFixed64(sb, s.sample.valueBits)
		sb = protowire.AppendTag(sb, 2, protowire.VarintType)
		sb = appendSignedVarint(sb, s.sample.timestamp)
		sb = protowire.AppendTag(sb, 3, protowire.VarintType)
		sb = appendSignedVarint(sb, s.sample.startTS)
		tsb = protowire.AppendTag(tsb, 2, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, sb)

		var mb []byte
		mb = protowire.AppendTag(mb, 1, protowire.VarintType)
		mb = protowire.AppendVarint(mb, s.metaType)
		mb = protowire.AppendTag(mb, 3, protowire.VarintType)
		mb = protowire.AppendVarint(mb, uint64(s.helpRef))
		mb = protowire.AppendTag(mb, 4, protowire.VarintType)
		mb = protowire.AppendVarint(mb, uint64(s.unitRef))
		tsb = protowire.AppendTag(tsb, 5, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, mb)

		b = protowire.AppendTag(b, 5, protowire.BytesType)
		b = protowire.AppendBytes(b, tsb)
	}
	return b
}

func buildPRW2CompressedBatch(
	metricStart, metricCount, seriesPerMetric int,
	tsMs, startTSMs int64,
	scrapeIdx int,
) ([]byte, int) {
	symbols := []string{""}
	symIndex := map[string]uint32{"": 0}
	intern := func(s string) uint32 {
		if idx, ok := symIndex[s]; ok {
			return idx
		}
		idx := uint32(len(symbols))
		symbols = append(symbols, s)
		symIndex[s] = idx
		return idx
	}

	// Labels strictly sorted lexicographically by Name so catalogue and history
	// canonicalisation take their zero-allocation fast paths.
	labelNames := [...]string{
		"__name__",
		"cluster",
		"env",
		"instance",
		"job",
		"method",
		"namespace",
		"pod",
		"region",
		"status",
	}
	var nameRefs [len(labelNames)]uint32
	for i, ln := range labelNames {
		nameRefs[i] = intern(ln)
	}

	clusters := [...]string{"eu-west-1", "us-east-1"}
	envs := [...]string{"prod", "staging", "dev"}
	methods := [...]string{"GET", "POST", "PUT", "DELETE", "PATCH"}
	namespaces := [...]string{"payments", "checkout", "edge", "batch"}
	regions := [...]string{"eu-west", "us-east", "ap-south"}
	statuses := [...]string{"200", "204", "400", "500"}

	helpRef := intern("Standard load-budget counter metric")
	unitRef := intern("1")

	totalSeries := metricCount * seriesPerMetric
	series := make([]prw2SeriesSpec, 0, totalSeries)
	valScale := float64(scrapeIdx + 1)

	for mOff := range metricCount {
		m := metricStart + mOff
		var mName string
		if m < 20 {
			mName = fmt.Sprintf("debug_metric_%03d_total", m)
		} else {
			mName = fmt.Sprintf("svc_metric_%03d_total", m)
		}
		mRef := intern(mName)
		jobRef := intern(fmt.Sprintf("svc-%02d", m%20))

		for s := range seriesPerMetric {
			valRefs := [...]uint32{
				mRef,
				intern(clusters[s%len(clusters)]),
				intern(envs[s%len(envs)]),
				intern(fmt.Sprintf("192.0.2.%d:8080", (s%200)+1)),
				jobRef,
				intern(methods[s%len(methods)]),
				intern(namespaces[s%len(namespaces)]),
				intern(fmt.Sprintf("pod-%03d", s)),
				intern(regions[s%len(regions)]),
				intern(statuses[s%len(statuses)]),
			}
			refs := make([]uint32, 0, len(labelNames)*2)
			for i := range labelNames {
				refs = append(refs, nameRefs[i], valRefs[i])
			}
			series = append(series, prw2SeriesSpec{
				labelRefs: refs,
				sample: prw2SampleSpec{
					valueBits: math.Float64bits(valScale * float64(s+1)),
					timestamp: tsMs,
					startTS:   startTSMs,
				},
				metaType: 1, // counter
				helpRef:  helpRef,
				unitRef:  unitRef,
			})
		}
	}

	raw := encodePRW2BudgetRequest(symbols, series)
	return snappy.Encode(nil, raw), totalSeries
}

func realisticCombinedRuleSet() rules.RuleSet {
	sep := "/"
	repl := "$1-$2"
	return rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules: []rules.Rule{
			{
				ID:        "r-drop-debug",
				Kind:      rules.KindDropMetric,
				Enabled:   true,
				Metric:    "debug_metric_",
				MatchType: rules.MatchPrefix,
			},
			{
				ID:        "r-drop-pod-on-svc020",
				Kind:      rules.KindDropMetricLabel,
				Enabled:   true,
				Metric:    "svc_metric_020_total",
				MatchType: rules.MatchExact,
				Label:     "pod",
			},
			{
				ID:      "r-drop-instance",
				Kind:    rules.KindDropLabel,
				Enabled: true,
				Regex:   "instance",
			},
			{
				ID:           "r-replace-region-env",
				Kind:         rules.KindReplace,
				Enabled:      true,
				SourceLabels: []string{"region", "env"},
				Separator:    &sep,
				Regex:        "(.*)/(.*)",
				TargetLabel:  "zone_env",
				Replacement:  &repl,
			},
		},
	}
}

func ingestCombinedScrape(
	tb testing.TB,
	ctx context.Context,
	pipe *pipeline.Pipeline,
	sess *session.Session,
	scrapeIdx int,
	scrapeTime time.Time,
	startTSMs int64,
) (uint64, time.Duration) {
	tb.Helper()

	const (
		seriesPerMetric = combinedBudgetSeriesCount / combinedBudgetMetricCount
		reqCount        = combinedBudgetMetricCount / combinedBudgetMetricsPerReq
	)

	// Pre-encode this scrape's 20 Snappy-compressed PRW 2.0 requests outside the
	// timed ingest section so fixture generation is excluded from throughput and
	// released immediately once this helper returns.
	tsMs := scrapeTime.UnixMilli()
	payloads := make([][]byte, reqCount)
	counts := make([]int, reqCount)
	for r := range reqCount {
		payloads[r], counts[r] = buildPRW2CompressedBatch(
			r*combinedBudgetMetricsPerReq,
			combinedBudgetMetricsPerReq,
			seriesPerMetric,
			tsMs,
			startTSMs,
			scrapeIdx,
		)
	}

	recorder := sess.Recorder()
	var (
		recorded uint64
		elapsed  time.Duration
	)
	for r, comp := range payloads {
		t0 := time.Now()
		decodedLen, err := snappy.DecodedLen(comp)
		if err != nil {
			tb.Fatalf("scrape %d req %d snappy.DecodedLen: %v", scrapeIdx, r, err)
		}
		raw := make([]byte, decodedLen)
		raw, err = snappy.Decode(raw, comp)
		if err != nil {
			tb.Fatalf("scrape %d req %d snappy.Decode: %v", scrapeIdx, r, err)
		}
		decRes, err := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeStatelessST, ingest.DecodeOptions{
			RetainSamples: true,
		})
		if err != nil {
			tb.Fatalf("scrape %d req %d DecodePRW2WithOptions: %v", scrapeIdx, r, err)
		}
		if decRes.InvalidSeries != 0 {
			tb.Fatalf("scrape %d req %d InvalidSeries = %d, want 0 (%s)", scrapeIdx, r, decRes.InvalidSeries, decRes.FirstInvalidReason)
		}
		decRes.Batch.SessionID = sess.ID
		decRes.Batch.ReceivedAt = scrapeTime
		recRes, err := pipe.ProcessWithRecorder(ctx, decRes.Batch, recorder)
		elapsed += time.Since(t0)

		if err != nil {
			tb.Fatalf("scrape %d req %d ProcessWithRecorder: %v", scrapeIdx, r, err)
		}
		if recRes.SamplesRecorded != uint64(counts[r]) {
			tb.Fatalf("scrape %d req %d SamplesRecorded = %d, want %d", scrapeIdx, r, recRes.SamplesRecorded, counts[r])
		}
		if recRes.HistorySamplesDroppedOutOfWindow != 0 {
			tb.Fatalf("scrape %d req %d HistorySamplesDroppedOutOfWindow = %d, want 0", scrapeIdx, r, recRes.HistorySamplesDroppedOutOfWindow)
		}
		recorded += recRes.SamplesRecorded
	}

	return recorded, elapsed
}

func TestCombinedBudget100k(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = config.DefaultHistoryMaxDiskBytes
	cfg.ActiveWindow = 20 * time.Minute
	cfg.MaxSessions = 1
	cfg.MaxSeriesPerSession = combinedBudgetSeriesCount
	cfg.MaxSeriesGlobal = combinedBudgetSeriesCount

	histObs := &combinedHistoryDropObserver{}
	mgr, err := history.NewManager(history.ManagerOptions{
		Config:   cfg,
		Observer: histObs,
		Now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("history.NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	store := session.NewStore(session.StoreOptions{
		Config:  cfg,
		History: mgr,
		Now:     func() time.Time { return now },
	})
	defer store.Close()

	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		t.Fatalf("missing default session %q", config.DefaultSessionID)
	}
	if sess.History == nil {
		t.Fatal("expected sess.History to be initialised when HistoryRetention=1h")
	}

	pipe := &pipeline.Pipeline{
		Mode:      pipeline.ModePredictOnly,
		Evaluator: pipeline.NopEvaluator{},
		Forwarder: pipeline.NopForwarder{},
	}

	ctx := context.Background()
	startTSMs := now.Add(-time.Duration(combinedBudgetScrapeCount) * 15 * time.Second).UnixMilli()

	var (
		totalSamples  uint64
		ingestElapsed time.Duration
	)
	for scrape := range combinedBudgetScrapeCount {
		scrapeTime := now.Add(-time.Duration(combinedBudgetScrapeCount-1-scrape) * 15 * time.Second)
		n, dur := ingestCombinedScrape(t, ctx, pipe, sess, scrape, scrapeTime, startTSMs)
		totalSamples += n
		ingestElapsed += dur
	}

	if err := sess.History.ForceSeal(ctx); err != nil {
		t.Fatalf("sess.History.ForceSeal: %v", err)
	}

	const wantSamples = uint64(combinedBudgetSeriesCount * combinedBudgetScrapeCount)
	if totalSamples != wantSamples {
		t.Fatalf("totalSamples = %d, want %d", totalSamples, wantSamples)
	}

	summary := sess.Catalogue.Summary(now)
	if summary.CapturedSeries != combinedBudgetSeriesCount {
		t.Fatalf("CapturedSeries = %d, want %d", summary.CapturedSeries, combinedBudgetSeriesCount)
	}
	if summary.MetricCount != combinedBudgetMetricCount {
		t.Fatalf("MetricCount = %d, want %d", summary.MetricCount, combinedBudgetMetricCount)
	}
	if summary.CapReached {
		t.Fatalf("unexpected cap reached: reason=%q", summary.CapReason)
	}

	histStatus := mgr.SessionStatus(sess.History, now)
	if !histStatus.Enabled {
		t.Fatalf("histStatus.Enabled = false, want true (%+v)", histStatus)
	}
	if histStatus.DegradedDiskError != "" {
		t.Fatalf("histStatus.DegradedDiskError = %q, want empty", histStatus.DegradedDiskError)
	}
	if histStatus.SegmentCount <= 0 || histStatus.DiskUsedBytes <= 0 {
		t.Fatalf("expected sealed history segments on disk after ForceSeal, got %+v", histStatus)
	}
	if dropped := histObs.dropped.Load(); dropped != 0 {
		t.Fatalf("history dropped %d samples during combined 100k ingest, want 0", dropped)
	}

	// Gate 1: Sustained PRW 2.0 ingest throughput >= 50,000 samples/s.
	samplesPerSec := float64(totalSamples) / ingestElapsed.Seconds()
	t.Logf("combined 100k x %d scrapes ingest: %d samples in %v = %.0f samples/s (history_dropped=%d segments=%d disk=%.2f MiB)",
		combinedBudgetScrapeCount,
		totalSamples,
		ingestElapsed,
		samplesPerSec,
		histObs.dropped.Load(),
		histStatus.SegmentCount,
		float64(histStatus.DiskUsedBytes)/(1024*1024),
	)
	if samplesPerSec < combinedBudgetMinSamplesPerS {
		t.Fatalf("sustained PRW 2.0 ingest throughput = %.0f samples/s, want >= %.0f samples/s",
			samplesPerSec, combinedBudgetMinSamplesPerS)
	}

	// Gate 2: Post-GC HeapInuse < 100 MiB with live Catalogue + sealed History.
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("combined 100k post-GC HeapInuse = %.2f MiB (%d bytes), HeapAlloc = %.2f MiB",
		float64(ms.HeapInuse)/(1024*1024), ms.HeapInuse, float64(ms.HeapAlloc)/(1024*1024))
	if ms.HeapInuse >= combinedBudgetMaxHeapInuse {
		t.Fatalf("combined post-GC HeapInuse = %.2f MiB, want < %.2f MiB",
			float64(ms.HeapInuse)/(1024*1024), float64(combinedBudgetMaxHeapInuse)/(1024*1024))
	}

	// Gate 3: p95 Predict < 250 ms across 20 runs on the populated 100k Catalogue.
	rs := realisticCombinedRuleSet()
	const predictRuns = 20
	durations := make([]time.Duration, predictRuns)
	var lastPred rules.Prediction
	for i := range predictRuns {
		start := time.Now()
		pred, err := rules.Predict(sess.Catalogue, rs, config.DefaultIncludedDPM, now, nil)
		durations[i] = time.Since(start)
		if err != nil {
			t.Fatalf("rules.Predict run %d: %v", i, err)
		}
		lastPred = pred
	}

	if lastPred.BeforeSeries != combinedBudgetSeriesCount {
		t.Fatalf("Predict BeforeSeries = %d, want %d", lastPred.BeforeSeries, combinedBudgetSeriesCount)
	}
	if lastPred.DroppedSeries != 10_000 {
		t.Fatalf("Predict DroppedSeries = %d, want 10000", lastPred.DroppedSeries)
	}
	if lastPred.CollapsedSeries == 0 {
		t.Fatal("expected CollapsedSeries > 0 from drop_metric_label and drop_label rules")
	}

	slices.SortFunc(durations, cmp.Compare)
	p50 := durations[len(durations)/2]
	p95Idx := int(math.Ceil(0.95*float64(len(durations)))) - 1
	p95 := durations[p95Idx]
	maxDur := durations[len(durations)-1]
	t.Logf("combined 100k Predict (%d runs): p50=%v p95=%v max=%v (before=%d dropped=%d collapsed=%d after=%d)",
		predictRuns, p50, p95, maxDur, lastPred.BeforeSeries, lastPred.DroppedSeries, lastPred.CollapsedSeries, lastPred.AfterSeries)
	if p95 >= combinedBudgetMaxP95Predict {
		t.Fatalf("combined 100k Predict p95 = %v, want < %v", p95, combinedBudgetMaxP95Predict)
	}

	runtime.KeepAlive(store)
	runtime.KeepAlive(mgr)
	runtime.KeepAlive(sess)
}

func BenchmarkIngestPRW2WithHistory(b *testing.B) {
	const (
		numMetrics      = 20
		seriesPerMetric = 250
	)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	tsMs := now.UnixMilli()
	compressed, samplesPerBatch := buildPRW2CompressedBatch(0, numMetrics, seriesPerMetric, tsMs, tsMs-60_000, 0)

	cfg := config.Defaults()
	cfg.DataDir = b.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = config.DefaultHistoryMaxDiskBytes
	cfg.ActiveWindow = 20 * time.Minute
	cfg.MaxSessions = 1
	cfg.MaxSeriesPerSession = combinedBudgetSeriesCount
	cfg.MaxSeriesGlobal = combinedBudgetSeriesCount

	mgr, err := history.NewManager(history.ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		b.Fatalf("history.NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	store := session.NewStore(session.StoreOptions{
		Config:  cfg,
		History: mgr,
		Now:     func() time.Time { return now },
	})
	defer store.Close()

	sess, ok := store.Get(config.DefaultSessionID)
	if !ok {
		b.Fatalf("missing default session %q", config.DefaultSessionID)
	}

	pipe := &pipeline.Pipeline{
		Mode:      pipeline.ModePredictOnly,
		Evaluator: pipeline.NopEvaluator{},
		Forwarder: pipeline.NopForwarder{},
	}
	recorder := sess.Recorder()
	ctx := context.Background()

	// Warm up catalogue and active history spool once before steady-state timing.
	warmRaw, err := snappy.Decode(nil, compressed)
	if err != nil {
		b.Fatalf("warm snappy.Decode: %v", err)
	}
	warmRes, err := ingest.DecodePRW2WithOptions(warmRaw, ingest.PRW2ModeStatelessST, ingest.DecodeOptions{
		RetainSamples: true,
	})
	if err != nil {
		b.Fatalf("warm DecodePRW2WithOptions: %v", err)
	}
	if warmRes.InvalidSeries != 0 {
		b.Fatalf("warm InvalidSeries = %d, want 0 (%s)", warmRes.InvalidSeries, warmRes.FirstInvalidReason)
	}
	warmRes.Batch.SessionID = sess.ID
	warmRes.Batch.ReceivedAt = now
	warmRec, err := pipe.ProcessWithRecorder(ctx, warmRes.Batch, recorder)
	if err != nil {
		b.Fatalf("warm ProcessWithRecorder: %v", err)
	}
	if warmRec.SamplesRecorded != uint64(samplesPerBatch) {
		b.Fatalf("warm SamplesRecorded = %d, want %d", warmRec.SamplesRecorded, samplesPerBatch)
	}

	b.ReportAllocs()
	b.ResetTimer()
	var totalSamples uint64
	for b.Loop() {
		decodedLen, err := snappy.DecodedLen(compressed)
		if err != nil {
			b.Fatalf("snappy.DecodedLen: %v", err)
		}
		raw := make([]byte, decodedLen)
		raw, err = snappy.Decode(raw, compressed)
		if err != nil {
			b.Fatalf("snappy.Decode: %v", err)
		}
		res, err := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeStatelessST, ingest.DecodeOptions{
			RetainSamples: true,
		})
		if err != nil {
			b.Fatalf("DecodePRW2WithOptions: %v", err)
		}
		if res.InvalidSeries != 0 {
			b.Fatalf("InvalidSeries = %d, want 0 (%s)", res.InvalidSeries, res.FirstInvalidReason)
		}
		res.Batch.SessionID = sess.ID
		res.Batch.ReceivedAt = now
		recRes, err := pipe.ProcessWithRecorder(ctx, res.Batch, recorder)
		if err != nil {
			b.Fatalf("ProcessWithRecorder: %v", err)
		}
		if recRes.SamplesRecorded != uint64(samplesPerBatch) {
			b.Fatalf("SamplesRecorded = %d, want %d", recRes.SamplesRecorded, samplesPerBatch)
		}
		if recRes.HistorySamplesDroppedOutOfWindow != 0 {
			b.Fatalf("HistorySamplesDroppedOutOfWindow = %d, want 0", recRes.HistorySamplesDroppedOutOfWindow)
		}
		totalSamples += recRes.SamplesRecorded
	}
	b.StopTimer()

	elapsed := b.Elapsed()
	if totalSamples == 0 || elapsed <= 0 {
		b.Fatalf("invalid benchmark measurement: totalSamples=%d elapsed=%v", totalSamples, elapsed)
	}
	b.ReportMetric(float64(totalSamples)/elapsed.Seconds(), "samples/s")
}
