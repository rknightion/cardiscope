// SPDX-License-Identifier: Apache-2.0

package catalogue

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/pipeline"
)

func sweepSeries(name, pod string, tsMs int64) pipeline.SeriesRecord {
	return pipeline.SeriesRecord{
		Labels: []pipeline.LabelPair{
			{Name: "__name__", Value: name},
			{Name: "env", Value: "prod"},
			{Name: "pod", Value: pod},
		},
		SampleCount:    1,
		MinTimestampMs: tsMs,
		MaxTimestampMs: tsMs,
		HasTimestamp:   true,
		HasNonStale:    true,
	}
}

func sweepRecord(t testing.TB, c *Catalogue, at time.Time, recs ...pipeline.SeriesRecord) {
	t.Helper()
	batch := pipeline.EvaluatedBatch{
		Input: &pipeline.Batch{
			Protocol:   pipeline.ProtocolPRW2,
			ReceivedAt: at,
			Series:     recs,
		},
	}
	if _, err := c.Record(context.Background(), batch, pipeline.ForwardResult{Accepted: true}); err != nil {
		t.Fatalf("Record: %v", err)
	}
}

// findSameShardSeries returns n distinct SeriesRecords that all hash to the
// same series shard of c.
func findSameShardSeries(c *Catalogue, metricName string, tsMs int64, n int) (uint64, []pipeline.SeriesRecord) {
	first := sweepSeries(metricName, "s-0", tsMs)
	targetShard := hashLabels(c.seed, first.Labels) >> 60
	out := []pipeline.SeriesRecord{first}
	for i := 1; len(out) < n; i++ {
		cand := sweepSeries(metricName, fmt.Sprintf("s-%d", i), tsMs)
		if hashLabels(c.seed, cand.Labels)>>60 == targetShard {
			out = append(out, cand)
		}
	}
	return targetShard, out
}

func assertShardCountsConsistent(t *testing.T, c *Catalogue) {
	t.Helper()
	var total int
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.RLock()
		bucketCount := 0
		for _, b := range shard.buckets {
			if b.first != nil {
				bucketCount++
			}
			bucketCount += len(b.extra)
		}
		entriesLen := len(shard.entries)
		shardCount := shard.count
		for idx, e := range shard.entries {
			if e.shardIdx != idx {
				shard.mu.RUnlock()
				t.Fatalf("shard %d entry %d has shardIdx=%d, want %d", i, idx, e.shardIdx, idx)
			}
		}
		shard.mu.RUnlock()
		if shardCount != entriesLen || shardCount != bucketCount {
			t.Fatalf("shard %d inconsistent counts: count=%d entries=%d buckets=%d", i, shardCount, entriesLen, bucketCount)
		}
		total += shardCount
	}
	if got := c.CapturedSeries(); got != int64(total) {
		t.Fatalf("CapturedSeries() = %d, sum of shard counts = %d", got, total)
	}
}

// TestSweepTOCTOURefreshedSeriesSurvives proves that a series collected as an
// expired candidate during Sweep's scan phase and refreshed before Sweep takes
// the shard write lock is NOT evicted.
func TestSweepTOCTOURefreshedSeriesSurvives(t *testing.T) {
	const activeWindow = 10 * time.Minute
	budget := NewGlobalBudget(DefaultBudgetConfig())
	c := New(Options{ActiveWindow: activeWindow, Budget: budget})
	defer c.Close()

	t0 := ovBase
	t1 := t0.Add(activeWindow + time.Minute)

	_, recs := findSameShardSeries(c, "toctou_refresh_total", t0.UnixMilli(), 2)
	refreshed, stale := recs[0], recs[1]
	sweepRecord(t, c, t0, refreshed, stale)

	var hookCalls atomic.Int32
	c.testHookAfterSweepScan = func() {
		hookCalls.Add(1)
		// Refresh the first series at t1 so it is no longer expired when
		// Phase 2 acquires shard.mu.Lock().
		fresh := sweepSeries("toctou_refresh_total", refreshed.Labels[2].Value, t1.UnixMilli())
		sweepRecord(t, c, t1, fresh)
	}
	c.Sweep(t1)
	c.testHookAfterSweepScan = nil

	if got := hookCalls.Load(); got != 1 {
		t.Fatalf("testHookAfterSweepScan called %d times, want 1", got)
	}
	if !c.HasSeries(refreshed.Labels) {
		t.Fatal("refreshed series was wrongly deleted by Sweep (TOCTOU)")
	}
	if c.HasSeries(stale.Labels) {
		t.Fatal("unrefreshed expired series in the same shard was not deleted by Sweep")
	}
	if got := c.CapturedSeries(); got != 1 {
		t.Fatalf("CapturedSeries() = %d, want 1", got)
	}
	if st := budget.Stats(); st.SeriesUsed != 1 || st.LabelPairsUsed != int64(len(refreshed.Labels)) {
		t.Fatalf("BudgetStats after Sweep = %+v, want SeriesUsed=1 LabelPairsUsed=%d", st, len(refreshed.Labels))
	}
	assertShardCountsConsistent(t, c)

	// Confirm the surviving entry retains exact canonical label values.
	var visited [][]pipeline.LabelPair
	c.VisitSeries(func(_ uint32, _ string, labels []pipeline.LabelPair, _ []uint32) bool {
		visited = append(visited, slices.Clone(labels))
		return true
	})
	if len(visited) != 1 || !slices.Equal(visited[0], refreshed.Labels) {
		t.Fatalf("VisitSeries = %v, want [%v]", visited, refreshed.Labels)
	}

	// Final drain Sweep must reclaim everything cleanly.
	c.Sweep(t1.Add(activeWindow + 10*time.Minute))
	if st := budget.Stats(); st != (BudgetStats{}) {
		t.Fatalf("BudgetStats after drain = %+v, want zero", st)
	}
	assertShardCountsConsistent(t, c)
}

// TestSweepTOCTOUStaleNaNBeforeDeleteNoDoubleRelease proves that when an
// expired candidate is already removed by StaleNaN between Sweep's scan and
// write-lock deletion, Sweep skips it without double-decrementing shard,
// metric, label, value, or budget counters.
func TestSweepTOCTOUStaleNaNBeforeDeleteNoDoubleRelease(t *testing.T) {
	const activeWindow = 10 * time.Minute
	budget := NewGlobalBudget(DefaultBudgetConfig())
	c := New(Options{ActiveWindow: activeWindow, Budget: budget})
	defer c.Close()

	t0 := ovBase
	t1 := t0.Add(activeWindow + time.Minute)

	_, recs := findSameShardSeries(c, "toctou_stale_total", t0.UnixMilli(), 3)
	staleTarget, expiredOther, survivor := recs[0], recs[1], recs[2]
	sweepRecord(t, c, t0, staleTarget, expiredOther)
	survivorFresh := sweepSeries("toctou_stale_total", survivor.Labels[2].Value, t1.UnixMilli())
	sweepRecord(t, c, t1, survivorFresh)

	var hookCalls atomic.Int32
	c.testHookAfterSweepScan = func() {
		hookCalls.Add(1)
		staleMarker := sweepSeries("toctou_stale_total", staleTarget.Labels[2].Value, t1.UnixMilli())
		staleMarker.HasNonStale = false
		staleMarker.LastIsStale = true
		sweepRecord(t, c, t1, staleMarker)
	}
	c.Sweep(t1)
	c.testHookAfterSweepScan = nil

	if got := hookCalls.Load(); got != 1 {
		t.Fatalf("testHookAfterSweepScan called %d times, want 1", got)
	}
	if c.HasSeries(staleTarget.Labels) {
		t.Fatal("StaleNaN target still present")
	}
	if c.HasSeries(expiredOther.Labels) {
		t.Fatal("expired sibling still present")
	}
	if !c.HasSeries(survivorFresh.Labels) {
		t.Fatal("fresh survivor was wrongly evicted")
	}
	if got := ovActive(t, c, "toctou_stale_total"); got != 1 {
		t.Fatalf("activeSeriesCount = %d, want 1", got)
	}
	if st := budget.Stats(); st.SeriesUsed != 1 || st.LabelPairsUsed != int64(len(survivorFresh.Labels)) {
		t.Fatalf("BudgetStats = %+v, want SeriesUsed=1 LabelPairsUsed=%d", st, len(survivorFresh.Labels))
	}
	assertShardCountsConsistent(t, c)

	c.Sweep(t1.Add(activeWindow + 10*time.Minute))
	if st := budget.Stats(); st != (BudgetStats{}) {
		t.Fatalf("BudgetStats after drain = %+v, want zero", st)
	}
	assertShardCountsConsistent(t, c)
}

// TestSweepTOCTOUStaleNaNAndReadmitSameLabelsABA proves that if an expired
// series is deleted via StaleNaN and immediately re-admitted with the exact
// same labels between Sweep's scan and write-lock deletion, the new entry at
// that hash bucket is NOT deleted and the old entry is NOT double-cleaned.
func TestSweepTOCTOUStaleNaNAndReadmitSameLabelsABA(t *testing.T) {
	const activeWindow = 10 * time.Minute
	budget := NewGlobalBudget(DefaultBudgetConfig())
	c := New(Options{ActiveWindow: activeWindow, Budget: budget})
	defer c.Close()

	t0 := ovBase
	t1 := t0.Add(activeWindow + time.Minute)

	orig := sweepSeries("toctou_aba_total", "pod-aba", t0.UnixMilli())
	sweepRecord(t, c, t0, orig)

	var hookCalls atomic.Int32
	c.testHookAfterSweepScan = func() {
		hookCalls.Add(1)
		staleMarker := sweepSeries("toctou_aba_total", "pod-aba", t1.UnixMilli())
		staleMarker.HasNonStale = false
		staleMarker.LastIsStale = true
		sweepRecord(t, c, t1, staleMarker)

		readmitted := sweepSeries("toctou_aba_total", "pod-aba", t1.UnixMilli())
		sweepRecord(t, c, t1, readmitted)
	}
	c.Sweep(t1)
	c.testHookAfterSweepScan = nil

	if got := hookCalls.Load(); got != 1 {
		t.Fatalf("testHookAfterSweepScan called %d times, want 1", got)
	}
	if !c.HasSeries(orig.Labels) {
		t.Fatal("re-admitted series with same labels was wrongly deleted by Sweep (ABA)")
	}
	if got := ovActive(t, c, "toctou_aba_total"); got != 1 {
		t.Fatalf("activeSeriesCount = %d, want 1", got)
	}
	if st := budget.Stats(); st.SeriesUsed != 1 || st.LabelPairsUsed != int64(len(orig.Labels)) {
		t.Fatalf("BudgetStats = %+v, want SeriesUsed=1 LabelPairsUsed=%d", st, len(orig.Labels))
	}
	assertShardCountsConsistent(t, c)

	var visited [][]pipeline.LabelPair
	c.VisitSeries(func(_ uint32, _ string, labels []pipeline.LabelPair, _ []uint32) bool {
		visited = append(visited, slices.Clone(labels))
		return true
	})
	if len(visited) != 1 || !slices.Equal(visited[0], orig.Labels) {
		t.Fatalf("VisitSeries = %v, want [%v]", visited, orig.Labels)
	}

	c.Sweep(t1.Add(activeWindow + 10*time.Minute))
	if st := budget.Stats(); st != (BudgetStats{}) {
		t.Fatalf("BudgetStats after drain = %+v, want zero", st)
	}
	assertShardCountsConsistent(t, c)
}

// TestSweepTOCTOUConcurrentSweepsNoDoubleRelease synchronises two concurrent
// Sweep calls right after Phase 1 scan across multi-batch expiry so both race
// to delete the exact same candidates, verifying every series is released once.
func TestSweepTOCTOUConcurrentSweepsNoDoubleRelease(t *testing.T) {
	const (
		activeWindow = 10 * time.Minute
		expiredCount = 6_000 // ~375/shard > sweepDeleteBatch (256)
		liveCount    = 128
	)
	budget := NewGlobalBudget(DefaultBudgetConfig())
	c := New(Options{ActiveWindow: activeWindow, Budget: budget})
	defer c.Close()

	t0 := ovBase
	t1 := t0.Add(activeWindow + time.Minute)

	expiredRecs := make([]pipeline.SeriesRecord, expiredCount)
	for i := range expiredCount {
		expiredRecs[i] = sweepSeries(fmt.Sprintf("conc_exp_%02d_total", i%10), fmt.Sprintf("exp-%d", i), t0.UnixMilli())
	}
	sweepRecord(t, c, t0, expiredRecs...)

	liveRecs := make([]pipeline.SeriesRecord, liveCount)
	for i := range liveCount {
		liveRecs[i] = sweepSeries(fmt.Sprintf("conc_exp_%02d_total", i%10), fmt.Sprintf("live-%d", i), t1.UnixMilli())
	}
	sweepRecord(t, c, t1, liveRecs...)

	// Barrier on the very first shard with candidates so both Sweep calls
	// collect overlapping candidate lists before entering Phase 2.
	var arrived atomic.Int32
	bothScanned := make(chan struct{})
	c.testHookAfterSweepScan = func() {
		n := arrived.Add(1)
		if n == 2 {
			close(bothScanned)
		}
		if n <= 2 {
			<-bothScanned
		}
	}

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			c.Sweep(t1)
		})
	}
	wg.Wait()
	c.testHookAfterSweepScan = nil

	if got := c.CapturedSeries(); got != liveCount {
		t.Fatalf("CapturedSeries() = %d, want %d", got, liveCount)
	}
	if st := budget.Stats(); st.SeriesUsed != liveCount || st.LabelPairsUsed != int64(liveCount*3) {
		t.Fatalf("BudgetStats = %+v, want SeriesUsed=%d LabelPairsUsed=%d", st, liveCount, liveCount*3)
	}
	for i, rec := range liveRecs {
		if !c.HasSeries(rec.Labels) {
			t.Fatalf("live series %d was wrongly evicted", i)
		}
	}
	assertShardCountsConsistent(t, c)

	c.Sweep(t1.Add(activeWindow + 10*time.Minute))
	if st := budget.Stats(); st != (BudgetStats{}) {
		t.Fatalf("BudgetStats after drain = %+v, want zero", st)
	}
	assertShardCountsConsistent(t, c)
}
