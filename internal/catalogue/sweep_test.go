// SPDX-License-Identifier: Apache-2.0

package catalogue_test

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// TestSweepConcurrentAdmitRefreshAndStaleNaN exercises concurrent unseen
// admission, steady-state refresh, StaleNaN deletion, reads, and Sweep under
// the race detector, checking that actively refreshed series survive Sweep and
// that a final drain Sweep reclaims every live budget unit.
func TestSweepConcurrentAdmitRefreshAndStaleNaN(t *testing.T) {
	const (
		activeWindow = 2 * time.Minute
		pinnedCount  = 64
	)

	budget := catalogue.NewGlobalBudget(catalogue.DefaultBudgetConfig())
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: activeWindow,
		Budget:       budget,
	})
	defer cat.Close()

	ctx := context.Background()
	fwd := acceptedFwd()
	t0 := baseTime

	// Seed a set of pinned series that a refresher keeps alive throughout.
	pinnedLabels := make([][]pipeline.LabelPair, pinnedCount)
	seedRecs := make([]pipeline.SeriesRecord, pinnedCount)
	for i := range pinnedCount {
		rec := makeSeries(
			fmt.Sprintf("pinned_metric_%02d", i%8),
			t0.UnixMilli(),
			pipeline.LabelPair{Name: "env", Value: "prod"},
			pipeline.LabelPair{Name: "pod", Value: fmt.Sprintf("pinned-%03d", i)},
		)
		pinnedLabels[i] = rec.Labels
		seedRecs[i] = rec
	}
	if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, t0, seedRecs), fwd); err != nil {
		t.Fatalf("seed pinned Record: %v", err)
	}

	var (
		clockNano atomic.Int64
		stop      atomic.Bool
		wg        sync.WaitGroup
	)
	clockNano.Store(t0.UnixNano())

	// Refresher keeps all pinned series fresh at or ahead of the sweep clock.
	wg.Go(func() {
		for !stop.Load() {
			now := time.Unix(0, clockNano.Load()).UTC()
			recs := make([]pipeline.SeriesRecord, pinnedCount)
			for i := range pinnedCount {
				recs[i] = pipeline.SeriesRecord{
					Labels:         pinnedLabels[i],
					SampleCount:    1,
					MinTimestampMs: now.UnixMilli(),
					MaxTimestampMs: now.UnixMilli(),
					HasTimestamp:   true,
					HasNonStale:    true,
				}
			}
			if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, now, recs), fwd); err != nil {
				t.Errorf("refresher Record: %v", err)
				return
			}
		}
	})

	// Admitters insert unseen series and periodically send StaleNaN for older ones.
	for w := range 4 {
		wg.Go(func() {
			for step := range 200 {
				now := time.Unix(0, clockNano.Load()).UTC()
				admitRec := makeSeries(
					fmt.Sprintf("churn_metric_%02d", (w*7+step)%16),
					now.UnixMilli(),
					pipeline.LabelPair{Name: "env", Value: "staging"},
					pipeline.LabelPair{Name: "pod", Value: fmt.Sprintf("w%d-s%d", w, step)},
				)
				batchRecs := []pipeline.SeriesRecord{admitRec}
				if step >= 10 {
					staleRec := makeSeries(
						fmt.Sprintf("churn_metric_%02d", (w*7+step-10)%16),
						now.UnixMilli(),
						pipeline.LabelPair{Name: "env", Value: "staging"},
						pipeline.LabelPair{Name: "pod", Value: fmt.Sprintf("w%d-s%d", w, step-10)},
					)
					staleRec.HasNonStale = false
					staleRec.LastIsStale = true
					batchRecs = append(batchRecs, staleRec)
				}
				if _, err := cat.Record(ctx, makeBatch(pipeline.ProtocolPRW2, now, batchRecs), fwd); err != nil {
					t.Errorf("admitter Record: %v", err)
					return
				}
			}
		})
	}

	// Two concurrent sweepers advance the clock and sweep across activeWindow boundaries.
	var sweepDone sync.WaitGroup
	for s := range 2 {
		sweepDone.Go(func() {
			for step := range 40 {
				cur := t0.Add(time.Duration(step*5+s) * time.Second)
				for {
					prev := clockNano.Load()
					if cur.UnixNano() <= prev || clockNano.CompareAndSwap(prev, cur.UnixNano()) {
						break
					}
				}
				cat.Sweep(cur)
			}
		})
	}

	// Concurrent reader verifying read APIs remain race-free during Sweep.
	wg.Go(func() {
		for !stop.Load() {
			now := time.Unix(0, clockNano.Load()).UTC()
			_ = cat.Summary(now)
			_ = cat.LabelList(now)
			cat.VisitSeries(func(uint32, string, []pipeline.LabelPair, []uint32) bool {
				return true
			})
		}
	})

	sweepDone.Wait()
	stop.Store(true)
	wg.Wait()

	// Every pinned series was refreshed within activeWindow of the latest sweep
	// time (max sweep time is t0 + 196s; refresher ran until after sweepDone).
	for i, labels := range pinnedLabels {
		if !cat.HasSeries(labels) {
			t.Fatalf("pinned series %d was wrongly evicted during concurrent Sweep", i)
		}
	}

	// Advance past activeWindow + 5m DPM ring and drain everything cleanly.
	drainAt := time.Unix(0, clockNano.Load()).UTC().Add(activeWindow + 10*time.Minute)
	cat.Sweep(drainAt)

	if got := cat.CapturedSeries(); got != 0 {
		t.Fatalf("CapturedSeries after drain Sweep = %d, want 0", got)
	}
	if st := budget.Stats(); st != (catalogue.BudgetStats{}) {
		t.Fatalf("BudgetStats after drain Sweep = %+v, want zero", st)
	}
}

// BenchmarkSweepAdmitStall measures the worst-case single-series admit latency
// experienced by concurrent ingest while Catalogue.Sweep scans a 1M-series
// catalogue.
//
// Two workloads are measured:
//   - NoExpiry: 1,000,000 active series (~62,500/shard), zero expired - the
//     shard scan dominates.
//   - PartialExpiry: 1,000,000 series with 16,000 (~1,000/shard) expired on
//     each Sweep - exercises both the scan and write-locked deletion path.
func BenchmarkSweepAdmitStall(b *testing.B) {
	b.Run("NoExpiry", func(b *testing.B) {
		benchSweepAdmitStall(b, 1_000_000, 0)
	})
	b.Run("PartialExpiry", func(b *testing.B) {
		benchSweepAdmitStall(b, 1_000_000, 16_000)
	})
}

func benchSweepAdmitStall(b *testing.B, totalSeries, expiredPerSweep int) {
	const (
		activeWindow = 20 * time.Minute
		metricCount  = 100
		admitters    = 8
		admitPace    = 50 * time.Microsecond
	)

	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxSeriesGlobal = totalSeries + 2_000_000
	cfg.MaxStringBytesGlobal = 1 << 30
	budget := catalogue.NewGlobalBudget(cfg)
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: activeWindow,
		Budget:       budget,
	})
	defer cat.Close()

	liveAt := baseTime
	expiredAt := baseTime.Add(-activeWindow - time.Minute)
	sweepAt := baseTime.Add(5 * time.Minute)

	seedSeries := func(prefix string, count int, at time.Time) {
		b.Helper()
		const batchSize = 1_000
		var next atomic.Int64
		var wg sync.WaitGroup
		workers := max(runtime.GOMAXPROCS(0), 1)
		for range workers {
			wg.Go(func() {
				recs := make([]pipeline.SeriesRecord, 0, batchSize)
				for {
					start := int(next.Add(batchSize) - batchSize)
					if start >= count {
						return
					}
					end := min(start+batchSize, count)
					recs = recs[:0]
					for i := start; i < end; i++ {
						recs = append(recs, makeSeries(
							fmt.Sprintf("sweep_bench_%03d_total", i%metricCount),
							at.UnixMilli(),
							pipeline.LabelPair{Name: "env", Value: "prod"},
							pipeline.LabelPair{Name: "pod", Value: prefix + strconv.Itoa(i)},
						))
					}
					if _, err := cat.Record(context.Background(), makeBatch(pipeline.ProtocolPRW2, at, recs), acceptedFwd()); err != nil {
						b.Errorf("seed Record: %v", err)
						return
					}
				}
			})
		}
		wg.Wait()
	}

	liveCount := totalSeries - expiredPerSweep
	seedSeries("live-", liveCount, liveAt)

	var (
		admitSeq   atomic.Int64
		expiredGen int
		maxStallNs atomic.Int64
		admitCount atomic.Int64
		totalSweep time.Duration
	)

	runtime.GC()
	b.ResetTimer()

	for range b.N {
		if expiredPerSweep > 0 {
			b.StopTimer()
			expiredGen++
			seedSeries(fmt.Sprintf("exp-%d-", expiredGen), expiredPerSweep, expiredAt)
			b.StartTimer()
		}

		// Launch paced concurrent admitters that continuously insert unseen
		// single series across all shards while Sweep runs. Pacing prevents the
		// admitters themselves from flooding hundreds of thousands of series
		// into the 1M-series maps and masking Sweep's lock hold with map-growth
		// or GC-assist spikes.
		var (
			started  atomic.Int32
			allReady = make(chan struct{})
			stop     atomic.Bool
			wg       sync.WaitGroup
		)
		for w := range admitters {
			wg.Go(func() {
				ctx := context.Background()
				fwd := acceptedFwd()
				mName := fmt.Sprintf("sweep_bench_%03d_total", w%metricCount)
				labels := []pipeline.LabelPair{
					{Name: "__name__", Value: mName},
					{Name: "env", Value: "prod"},
					{Name: "pod", Value: ""},
				}
				rec := pipeline.SeriesRecord{
					Labels:         labels,
					SampleCount:    1,
					MinTimestampMs: sweepAt.UnixMilli(),
					MaxTimestampMs: sweepAt.UnixMilli(),
					HasTimestamp:   true,
					HasNonStale:    true,
				}
				recs := []pipeline.SeriesRecord{rec}
				batch := makeBatch(pipeline.ProtocolPRW2, sweepAt, recs)

				readySignalled := false
				for !stop.Load() {
					id := admitSeq.Add(1)
					labels[2].Value = "admit-" + strconv.FormatInt(id, 10)
					t0 := time.Now()
					_, adm, err := cat.RecordWithAdmissions(ctx, batch, fwd)
					dur := time.Since(t0).Nanoseconds()
					if err != nil {
						b.Errorf("admit Record: %v", err)
						return
					}
					if len(adm) != 1 || !adm[0] {
						b.Errorf("admit refused during sweep (id=%d)", id)
						return
					}
					if !readySignalled {
						readySignalled = true
						if started.Add(1) == admitters {
							close(allReady)
						}
						continue
					}
					admitCount.Add(1)
					for {
						cur := maxStallNs.Load()
						if dur <= cur || maxStallNs.CompareAndSwap(cur, dur) {
							break
						}
					}
					time.Sleep(admitPace)
				}
			})
		}

		<-allReady
		sweepStart := time.Now()
		cat.Sweep(sweepAt)
		totalSweep += time.Since(sweepStart)
		stop.Store(true)
		wg.Wait()
	}

	b.StopTimer()

	// Confirm the workload actually traversed the expected paths.
	if admitCount.Load() == 0 {
		b.Fatal("expected concurrent admits during Sweep, got 0")
	}
	if !cat.HasSeries([]pipeline.LabelPair{
		{Name: "__name__", Value: "sweep_bench_000_total"},
		{Name: "env", Value: "prod"},
		{Name: "pod", Value: "live-0"},
	}) {
		b.Fatal("live series was unexpectedly evicted")
	}
	if expiredPerSweep > 0 && expiredGen > 0 {
		if cat.HasSeries([]pipeline.LabelPair{
			{Name: "__name__", Value: "sweep_bench_000_total"},
			{Name: "env", Value: "prod"},
			{Name: "pod", Value: fmt.Sprintf("exp-%d-0", expiredGen)},
		}) {
			b.Fatal("expired series was not evicted by Sweep")
		}
	}

	if b.N > 0 {
		b.ReportMetric(float64(maxStallNs.Load())/1000.0, "max-admit-stall-us")
		b.ReportMetric(float64(totalSweep.Microseconds())/float64(b.N)/1000.0, "sweep-ms/op")
		b.ReportMetric(float64(admitCount.Load())/float64(b.N), "admits/op")
	}
}
