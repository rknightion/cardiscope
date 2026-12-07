// SPDX-License-Identifier: Apache-2.0

//go:build loadbudget

package history

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// The 1M query shape follows the soak's mix: a scraper-like sender that
// emits every metric of one target before the next (so each batch
// interleaves hundreds of metrics), native exponential and custom-bucket
// histograms spread over 32 metrics each, and a small cohort of query
// anchors that carry the leak canary label.
const (
	hq1MTargets        = 2600
	hq1MTargetMetrics  = 300
	hq1MTargetBatch    = 5000
	hq1MExpHist        = 150_000
	hq1MCustomHist     = 50_000
	hq1MHistMetrics    = 32
	hq1MHistBatch      = 1000
	hq1MScrapes        = 8
	hq1MWorkers        = 4
	hq1MQueriesPerWkr  = 4
	hq1MQueryP95Limit  = 500 * time.Millisecond
	hq1MCanaryLabel    = "soak_leak_canary"
	hq1MCanaryValue    = "canary-7f3a"
	hq1MExpHistMetric0 = "soak_native_exp_duration_seconds"
)

type hq1MSeries struct {
	labels []pipeline.LabelPair
	kind   int // 0 float, 1 exponential histogram, 2 custom-bucket histogram
}

func hq1MShape() [][]hq1MSeries {
	var batches [][]hq1MSeries
	var cur []hq1MSeries
	flush := func(limit int) {
		if len(cur) >= limit {
			batches = append(batches, cur)
			cur = nil
		}
	}
	metricNames := make([]string, hq1MTargetMetrics)
	for m := range metricNames {
		metricNames[m] = fmt.Sprintf("node_like_metric_%03d", m)
	}
	for tgt := range hq1MTargets {
		node := fmt.Sprintf("ip-10-0-%d-%d", tgt/250, tgt%250)
		pod := fmt.Sprintf("pod-%05d", tgt)
		for m := range hq1MTargetMetrics {
			cur = append(cur, hq1MSeries{labels: []pipeline.LabelPair{
				{Name: "__name__", Value: metricNames[m]},
				{Name: "cluster", Value: "soak-eks-0"},
				{Name: "container", Value: "app"},
				{Name: "instance", Value: node},
				{Name: "job", Value: "integrations/kubernetes"},
				{Name: "namespace", Value: "default"},
				{Name: "pod", Value: pod},
			}})
			flush(hq1MTargetBatch)
		}
	}
	flush(1)
	hist := func(n int, kind int, base string) {
		for i := range n {
			name := base
			if m := i % hq1MHistMetrics; m != 0 {
				name = fmt.Sprintf("%s_m%02d", base, m)
			}
			cur = append(cur, hq1MSeries{kind: kind, labels: []pipeline.LabelPair{
				{Name: "__name__", Value: name},
				{Name: "instance", Value: fmt.Sprintf("edge-%06d", i)},
				{Name: "service", Value: fmt.Sprintf("svc-%d", (i/hq1MHistMetrics)%50)},
				{Name: "soak_shape", Value: "0"},
			}})
			flush(hq1MHistBatch)
		}
		flush(1)
	}
	hist(hq1MExpHist, 1, hq1MExpHistMetric0)
	hist(hq1MCustomHist, 2, "soak_custom_bucket_duration_seconds")
	for _, a := range []struct {
		name string
		n    int
	}{{"soak_requests_total", 40}, {"soak_errors_total", 40}, {"soak_noisy_gauge", 20}, {"soak_drop_candidate_total", 40}} {
		for i := range a.n {
			cur = append(cur, hq1MSeries{labels: []pipeline.LabelPair{
				{Name: "__name__", Value: a.name},
				{Name: "route", Value: fmt.Sprintf("r%02d", i)},
				{Name: hq1MCanaryLabel, Value: hq1MCanaryValue},
			}})
		}
	}
	flush(1)
	return batches
}

func hq1MExpHistogram() *histogram.Histogram {
	buckets := make([]int64, 20)
	for i := range buckets {
		buckets[i] = int64(i%3) - 1
	}
	buckets[0] = 5
	return &histogram.Histogram{
		CounterResetHint: histogram.NotCounterReset,
		Schema:           3,
		ZeroThreshold:    0.001,
		ZeroCount:        1,
		Count:            100,
		Sum:              42,
		PositiveSpans:    []histogram.Span{{Offset: -4, Length: 20}},
		PositiveBuckets:  buckets,
	}
}

func hq1MCustomHistogram() *histogram.Histogram {
	return &histogram.Histogram{
		CounterResetHint: histogram.NotCounterReset,
		Schema:           histogram.CustomBucketsSchema,
		Count:            30,
		Sum:              7,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 11}},
		PositiveBuckets:  []int64{3, 0, 1, -1, 0, 0, 2, -2, 0, 1, 0},
		CustomValues:     []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	}
}

func buildHQ1MBatch(series []hq1MSeries) *pipeline.Batch {
	b := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2}
	for _, s := range series {
		sr := pipeline.SeriesRecord{Labels: s.labels}
		switch s.kind {
		case 0:
			sr.SampleCount, sr.SamplesLen = 1, 1
			sr.SamplesOff = uint32(len(b.FloatSamples)) //nolint:gosec // bounded batch
			b.FloatSamples = append(b.FloatSamples, pipeline.FloatSample{})
		default:
			h := hq1MExpHistogram()
			if s.kind == 2 {
				h = hq1MCustomHistogram()
			}
			sr.HistogramCount, sr.HistogramsLen = 1, 1
			sr.HistogramsOff = uint32(len(b.Histograms)) //nolint:gosec // bounded batch
			b.Histograms = append(b.Histograms, pipeline.HistogramSample{Int: h})
		}
		b.Series = append(b.Series, sr)
	}
	return b
}

func stampHQ1MBatch(b *pipeline.Batch, now time.Time, round int) {
	b.ReceivedAt = now
	ts := now.UnixMilli()
	for i := range b.FloatSamples {
		b.FloatSamples[i] = pipeline.FloatSample{TimestampMs: ts, Value: float64(round*7 + i)}
	}
	for i := range b.Histograms {
		b.Histograms[i].TimestampMs = ts
		b.Histograms[i].Int.Count = uint64(100 + round)
		b.Histograms[i].Int.Sum = float64(round + 1)
	}
}

type hq1MQuery struct {
	name string
	reqs []ScanRequest
	want int
}

func hq1MQueries(t *testing.T) []hq1MQuery {
	return []hq1MQuery{
		{name: "rate", reqs: []ScanRequest{{Metric: "soak_requests_total"}}, want: 40},
		{name: "ratio", reqs: []ScanRequest{{Metric: "soak_errors_total"}, {Metric: "soak_requests_total"}}, want: 80},
		{name: "hist_q95", reqs: []ScanRequest{{
			Metric:   hq1MExpHistMetric0,
			Matchers: []Matcher{mustMatcher(t, MatchEqual, "service", "svc-0")},
		}}, want: hq1MSvc0Series()},
		{name: "non_name", reqs: []ScanRequest{{
			Matchers: []Matcher{mustMatcher(t, MatchEqual, hq1MCanaryLabel, hq1MCanaryValue)},
		}}, want: 140},
	}
}

// hq1MSvc0Series counts the series of the first exponential histogram
// metric that carry service="svc-0".
func hq1MSvc0Series() int {
	n := 0
	for i := 0; i < hq1MExpHist; i += hq1MHistMetrics {
		if (i/hq1MHistMetrics)%50 == 0 {
			n++
		}
	}
	return n
}

// runHQ1MQuery runs every selector of q over a fresh snapshot, as one PromQL
// query does, and returns the series count.
func runHQ1MQuery(ctx context.Context, store *Store, mint, maxt int64, pool *limit.BytePool, q hq1MQuery) (int, error) {
	snap, err := store.Snapshot(mint, maxt)
	if err != nil {
		return 0, err
	}
	defer snap.Release()
	n := 0
	for _, req := range q.reqs {
		req.Mem = pool
		if err := snap.ScanSeries(ctx, req, func(SeriesHeader, ChunkRef) error {
			n++
			return nil
		}); err != nil {
			return n, err
		}
	}
	return n, nil
}

func hq1MPercentile(durs []time.Duration, p float64) time.Duration {
	s := slices.Clone(durs)
	slices.Sort(s)
	idx := int(p*float64(len(s))+0.5) - 1
	return s[min(max(idx, 0), len(s)-1)]
}

// TestHistory1MQuery fills one active spool with ~1M series over eight
// scrapes in the soak's shape and times history selectors over it with
// GOMAXPROCS=4: one selector alone, then 16 queries of the soak's mix from 4
// workers sharing one QueryMemPool. The 16-query p95 must stay under the
// soak's 500 ms history query limit with no pool rejections (#110).
func TestHistory1MQuery(t *testing.T) {
	epochStart := time.UnixMilli(4000 * config.HistoryCoalesceSpan.Milliseconds()).UTC()
	start := epochStart.Add(10 * time.Second)
	var clockNs atomic.Int64
	clockNs.Store(start.UnixNano())

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 10 << 30
	cfg.HistoryMaxDiskSet = true
	cfg.MaxSeriesGlobal = 1_000_000

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return time.Unix(0, clockNs.Load()).UTC() },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	store, err := mgr.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	shape := hq1MShape()
	batches := make([]*pipeline.Batch, len(shape))
	total := 0
	for i, s := range shape {
		batches[i] = buildHQ1MBatch(s)
		total += len(s)
	}
	ctx := context.Background()
	began := time.Now()
	var now time.Time
	for round := range hq1MScrapes {
		now = start.Add(time.Duration(round) * 15 * time.Second)
		clockNs.Store(now.UnixNano())
		for _, b := range batches {
			stampHQ1MBatch(b, now, round)
			admitted := make([]bool, len(b.Series))
			for i := range admitted {
				admitted[i] = true
			}
			if d := store.Record(ctx, pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, admitted); d != 0 {
				t.Fatalf("Record dropped %d observations, want 0", d)
			}
		}
	}
	store.metaMu.RLock()
	oneSpool := store.activeSpool != nil && len(store.pendingSpools) == 0 && len(store.sealedSegments) == 0
	var compressed, uncompressed, idxBytes int64
	if store.activeSpool != nil {
		compressed, uncompressed = store.activeSpool.compressedBytes, store.activeSpool.uncompressedBytes
		idxBytes = store.activeSpool.estRAMBytes()
	}
	store.metaMu.RUnlock()
	t.Logf("wrote %d series x %d scrapes in %d batches each in %v; spool %.1f MiB compressed, %.1f MiB decoded; spool RAM estimate %.1f MiB",
		total, hq1MScrapes, len(batches), time.Since(began).Round(time.Millisecond),
		float64(compressed)/(1<<20), float64(uncompressed)/(1<<20), float64(idxBytes)/(1<<20))
	if !oneSpool {
		t.Fatal("want every scrape in the one active spool")
	}
	batches = nil
	shape = nil
	runtime.GC()

	prevProcs := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prevProcs)
	mint, maxt := start.UnixMilli(), now.UnixMilli()
	queries := hq1MQueries(t)

	// One selector alone, five times.
	var single []time.Duration
	for range 5 {
		pool := limit.NewBytePool(config.QueryMemPoolGlobalBytes)
		t0 := time.Now()
		n, err := runHQ1MQuery(ctx, store, mint, maxt, pool, queries[0])
		single = append(single, time.Since(t0))
		if err != nil || n != queries[0].want {
			t.Fatalf("one selector: %d series, err %v; want %d", n, err, queries[0].want)
		}
	}
	t.Logf("one selector (soak_requests_total): min %v median %v max %v",
		slices.Min(single).Round(time.Microsecond), hq1MPercentile(single, 0.5).Round(time.Microsecond), slices.Max(single).Round(time.Microsecond))

	// 16 queries from 4 workers sharing one pool.
	pool := limit.NewBytePool(config.QueryMemPoolGlobalBytes)
	var (
		mu       sync.Mutex
		durs     []time.Duration
		perQuery = map[string][]time.Duration{}
		rejected int
		failures []string
		peak     atomic.Int64
	)
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			if u := pool.GlobalUsed(); u > peak.Load() {
				peak.Store(u)
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()
	var wg sync.WaitGroup
	phase := time.Now()
	for w := range hq1MWorkers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for k := range hq1MQueriesPerWkr {
				q := queries[(id+k)%len(queries)]
				t0 := time.Now()
				n, err := runHQ1MQuery(ctx, store, mint, maxt, pool, q)
				d := time.Since(t0)
				mu.Lock()
				switch {
				case errors.Is(err, limit.ErrPoolLimitExceeded):
					rejected++
				case err != nil:
					failures = append(failures, fmt.Sprintf("%s: %v", q.name, err))
				case n != q.want:
					failures = append(failures, fmt.Sprintf("%s: %d series, want %d", q.name, n, q.want))
				default:
					durs = append(durs, d)
					perQuery[q.name] = append(perQuery[q.name], d)
				}
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	<-sampled
	elapsed := time.Since(phase)
	for _, q := range queries {
		if d := perQuery[q.name]; len(d) > 0 {
			t.Logf("  %-9s n=%d median %v max %v", q.name, len(d), hq1MPercentile(d, 0.5).Round(time.Microsecond), slices.Max(d).Round(time.Microsecond))
		}
	}
	if len(failures) > 0 {
		t.Fatalf("query failures: %v", failures)
	}
	if len(durs) == 0 {
		t.Fatalf("all %d queries rejected by the pool", rejected)
	}
	p50, p95 := hq1MPercentile(durs, 0.5), hq1MPercentile(durs, 0.95)
	t.Logf("16 queries from 4 workers in %v: p50 %v p95 %v max %v; rejected %d; pool peak %.1f MiB",
		elapsed.Round(time.Millisecond), p50.Round(time.Microsecond), p95.Round(time.Microsecond),
		slices.Max(durs).Round(time.Microsecond), rejected, float64(peak.Load())/(1<<20))
	if rejected != 0 {
		t.Fatalf("%d of 16 queries rejected by QueryMemPool, want 0", rejected)
	}
	if p95 >= hq1MQueryP95Limit {
		t.Fatalf("16-query p95 = %v, want < %v", p95, hq1MQueryP95Limit)
	}
}
