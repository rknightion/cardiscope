// SPDX-License-Identifier: Apache-2.0

//go:build loadbudget

package catalogue_test

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

func overflowPostGCHeapInuse() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapInuse
}

// TestOverflowSketchHeap measures the sketch slots alone: the baseline is
// taken with 25,000 registered metrics and no overflow, then 64 of them
// overflow into slots, and the post-GC HeapInuse growth must stay within the
// 1.25 MiB the design budgets for 64 slots.
func TestOverflowSketchHeap(t *testing.T) {
	const metrics = config.MaxMetricsGlobal
	// The series cap equals the metric count, so after one series per metric
	// every new series is refused (series_limit) and only feeds overflow.
	cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: metrics})
	defer cat.Close()

	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	record := func(recs []pipeline.SeriesRecord) {
		t.Helper()
		if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, now, recs), acceptedFwd()); err != nil {
			t.Fatal(err)
		}
	}
	for start := 0; start < metrics; start += 1_000 {
		recs := make([]pipeline.SeriesRecord, 1_000)
		for i := range recs {
			recs[i] = makeSeries(fmt.Sprintf("heap_%05d_total", start+i), 1000, pipeline.LabelPair{Name: "id", Value: "0"})
		}
		record(recs)
	}
	sum := cat.Summary(now)
	if sum.MetricCount != metrics || sum.CapturedSeries != metrics || sum.Overflow.MetricsOverflowing != 0 {
		t.Fatalf("baseline: %d metrics, %d series, %d overflowing; want %d, %d, 0",
			sum.MetricCount, sum.CapturedSeries, sum.Overflow.MetricsOverflowing, metrics, metrics)
	}

	base := overflowPostGCHeapInuse()
	recs := make([]pipeline.SeriesRecord, config.OverflowSketchSlots)
	for i := range recs {
		recs[i] = makeSeries(fmt.Sprintf("heap_%05d_total", i), 1000, pipeline.LabelPair{Name: "id", Value: "1"})
	}
	record(recs)
	recs = nil
	after := overflowPostGCHeapInuse()

	if got := cat.Summary(now).Overflow.MetricsEstimated; got != config.OverflowSketchSlots {
		t.Fatalf("%d overflowing metrics hold a slot, want %d", got, config.OverflowSketchSlots)
	}
	delta := int64(after) - int64(base)
	t.Logf("64 overflow sketch slots: post-GC HeapInuse %d -> %d (delta %.3f MiB)", base, after, float64(delta)/(1<<20))
	if delta > 1_310_720 {
		t.Fatalf("64 sketch slots grew post-GC HeapInuse by %d B, want at most 1.25 MiB", delta)
	}
	runtime.KeepAlive(recs)
}

// overflowSendConcurrently records batches from GOMAXPROCS writers and returns
// the wall time taken.
func overflowSendConcurrently(t *testing.T, cat *catalogue.Catalogue, at time.Time, batches [][]pipeline.SeriesRecord) time.Duration {
	t.Helper()
	var next atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= len(batches) {
					return
				}
				if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, at, batches[i]), acceptedFwd()); err != nil {
					t.Errorf("Record: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()
	return time.Since(start)
}

// overflowFirstFillBatches returns 1,000 batches of 1,000 unseen series, each
// batch holding one series of each of 1,000 metrics of 1,000 series.
func overflowFirstFillBatches(prefix string) [][]pipeline.SeriesRecord {
	const metrics, perMetric = 1_000, 1_000
	batches := make([][]pipeline.SeriesRecord, perMetric)
	for j := range batches {
		b := make([]pipeline.SeriesRecord, metrics)
		for k := range b {
			m := (j + k) % metrics
			b[k] = makeSeries(fmt.Sprintf("fill_%04d_total", m), 1000, pipeline.LabelPair{Name: "id", Value: prefix + strconv.Itoa(j)})
		}
		batches[j] = b
	}
	return batches
}

// overflowFirstFillRate fills cat with 1,000,000 unseen series below every
// cap and returns series admitted per second. TestOverflowFlood1M runs it
// with the per-metric cap on; the base-commit comparison runs the same
// function with no per-metric cap, on the same machine.
func overflowFirstFillRate(t *testing.T, cat *catalogue.Catalogue, at time.Time) float64 {
	t.Helper()
	batches := overflowFirstFillBatches("s")
	elapsed := overflowSendConcurrently(t, cat, at, batches)
	captured := cat.Summary(at).CapturedSeries
	if captured != 1_000_000 {
		t.Fatalf("first fill captured %d series, want 1,000,000", captured)
	}
	return float64(captured) / elapsed.Seconds()
}

// TestOverflowFlood1M is the owner-run #19 gate at the 1M default with
// MaxSeriesPerMetricPercent 50: a flood of 1,200,000 series of one metric
// with 100 series of each of 1,000 others leaves the flooding metric at
// exactly 500,000, captures every small series, never sets cap_reached, and
// estimates the 700,000 refused series within 6.5%. It logs first-fill
// admission throughput (compared with the base commit on the same machine;
// PR 1 does not merge if the head is more than 10% slower) and, without a
// gate, the refusal throughput of the per-metric overflow path against the
// workspace cap-reached path.
func TestOverflowFlood1M(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	t.Logf("GOMAXPROCS=%d NumCPU=%d %s/%s", runtime.GOMAXPROCS(0), runtime.NumCPU(), runtime.GOOS, runtime.GOARCH)

	var capReachedRate float64
	{
		cat := catalogue.New(catalogue.Options{MaxSeriesPerMetricPercent: 50})
		fill := overflowFirstFillRate(t, cat, now)
		t.Logf("first-fill admission: %.0f series/s (1,000,000 unseen series, 1,000 metrics)", fill)
		refused := overflowFirstFillBatches("late")[:200]
		elapsed := overflowSendConcurrently(t, cat, now, refused)
		capReachedRate = 200_000 / elapsed.Seconds()
		if sum := cat.Summary(now); !sum.CapReached || sum.CapReason != "series_limit" {
			t.Fatalf("full workspace: cap %v %q, want true series_limit", sum.CapReached, sum.CapReason)
		}
		cat.Close()
	}
	runtime.GC()

	cat := catalogue.New(catalogue.Options{MaxSeriesPerMetricPercent: 50})
	defer cat.Close()
	const floodSeries, smallMetrics, smallSeries = 1_200_000, 1_000, 100
	// Interleave one small series after every 12 flood series, 1,000 to a batch.
	all := make([]pipeline.SeriesRecord, 0, floodSeries+smallMetrics*smallSeries)
	small := 0
	for i := range floodSeries {
		all = append(all, makeSeries("flood_total", 1000, pipeline.LabelPair{Name: "id", Value: strconv.Itoa(i)}))
		if i%12 == 11 && small < smallMetrics*smallSeries {
			all = append(all, makeSeries(fmt.Sprintf("small_%04d_total", small%smallMetrics), 1000,
				pipeline.LabelPair{Name: "id", Value: strconv.Itoa(small / smallMetrics)}))
			small++
		}
	}
	if small != smallMetrics*smallSeries {
		t.Fatalf("built %d small series, want %d", small, smallMetrics*smallSeries)
	}
	var batches [][]pipeline.SeriesRecord
	for start := 0; start < len(all); start += 1_000 {
		batches = append(batches, all[start:min(start+1_000, len(all))])
	}
	overflowSendConcurrently(t, cat, now, batches)
	all, batches = nil, nil

	sum := cat.Summary(now)
	if sum.CapReached {
		t.Fatalf("cap_reached set (%q) by a per-metric flood", sum.CapReason)
	}
	if want := int64(500_000 + smallMetrics*smallSeries); sum.CapturedSeries != want {
		t.Fatalf("captured %d series, want %d", sum.CapturedSeries, want)
	}
	var flood catalogue.MetricSnapshot
	smallCaptured := 0
	for _, m := range cat.Metrics(now) {
		switch {
		case m.Name == "flood_total":
			flood = m
		case m.ActiveSeries == smallSeries:
			smallCaptured++
		}
	}
	if flood.ActiveSeries != 500_000 {
		t.Fatalf("flooding metric holds %d series, want exactly 500,000", flood.ActiveSeries)
	}
	if smallCaptured != smallMetrics {
		t.Fatalf("%d of %d small metrics hold all %d series", smallCaptured, smallMetrics, smallSeries)
	}
	if flood.OverflowEstimatedSeries == nil {
		t.Fatal("flooding metric has no overflow estimate")
	}
	est := *flood.OverflowEstimatedSeries
	if rel := math.Abs(float64(est)-700_000) / 700_000; rel > 0.065 {
		t.Fatalf("flood estimate %d is %.2f%% from 700,000, want within 6.5%%", est, rel*100)
	}
	t.Logf("flood estimate %d (%.2f%% from 700,000)", est, math.Abs(float64(est)-700_000)/7_000)

	more := make([][]pipeline.SeriesRecord, 200)
	for j := range more {
		b := make([]pipeline.SeriesRecord, 1_000)
		for k := range b {
			b[k] = makeSeries("flood_total", 1000, pipeline.LabelPair{Name: "id", Value: "late" + strconv.Itoa(j*1_000+k)})
		}
		more[j] = b
	}
	elapsed := overflowSendConcurrently(t, cat, now, more)
	t.Logf("refusal throughput: metric_series_limit %.0f series/s, series_limit (cap reached) %.0f series/s",
		200_000/elapsed.Seconds(), capReachedRate)
}
