// SPDX-License-Identifier: Apache-2.0

package catalogue

import (
	"context"
	"math"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

var ovBase = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

func ovSeries(name string, id int) pipeline.SeriesRecord {
	return pipeline.SeriesRecord{
		Labels:         []pipeline.LabelPair{{Name: "__name__", Value: name}, {Name: "id", Value: strconv.Itoa(id)}},
		SampleCount:    1,
		MinTimestampMs: 1000,
		MaxTimestampMs: 1000,
		HasTimestamp:   true,
		HasNonStale:    true,
	}
}

func ovRecord(t testing.TB, c *Catalogue, at time.Time, recs []pipeline.SeriesRecord) []bool {
	t.Helper()
	batch := pipeline.EvaluatedBatch{Input: &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: at, Series: recs}}
	_, admitted, err := c.RecordWithAdmissions(context.Background(), batch, pipeline.ForwardResult{Accepted: true})
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	return admitted
}

func ovMetricID(t testing.TB, c *Catalogue, name string) uint32 {
	t.Helper()
	c.metaMu.RLock()
	defer c.metaMu.RUnlock()
	m := c.metricsByName[name]
	if m == nil {
		t.Fatalf("metric %q not in the catalogue", name)
	}
	return m.id
}

func ovActive(t testing.TB, c *Catalogue, name string) int64 {
	t.Helper()
	c.metaMu.RLock()
	defer c.metaMu.RUnlock()
	if m := c.metricsByName[name]; m != nil {
		return m.activeSeriesCount.Load()
	}
	return 0
}

func ovInUse(owners []uint32) int {
	n := 0
	for _, id := range owners {
		if id != 0 {
			n++
		}
	}
	return n
}

// ovFullWorkspace returns a catalogue whose series cap is full with one
// series of each of n metrics, so every new series is refused with
// series_limit and counts as an overflow record of its metric. The per-metric
// cap is off.
func ovFullWorkspace(t testing.TB, n int) (*Catalogue, []string, func(at time.Time, name string, records int)) {
	t.Helper()
	c := New(Options{ActiveWindow: 20 * time.Minute, MaxSeries: n})
	t.Cleanup(c.Close)
	names := make([]string, n)
	seed := make([]pipeline.SeriesRecord, n)
	for i := range n {
		names[i] = "ov_" + strconv.Itoa(1000+i) + "_total"
		seed[i] = ovSeries(names[i], 0)
	}
	for i, ok := range ovRecord(t, c, ovBase, seed) {
		if !ok {
			t.Fatalf("seed series %d refused", i)
		}
	}
	next := 1
	overflow := func(at time.Time, name string, records int) {
		t.Helper()
		recs := make([]pipeline.SeriesRecord, records)
		for i := range recs {
			recs[i] = ovSeries(name, next)
			next++
		}
		for _, ok := range ovRecord(t, c, at, recs) {
			if ok {
				t.Fatal("series admitted into a full workspace")
			}
		}
	}
	return c, names, overflow
}

// TestPerMetricCapIsExactUnderConcurrentAdmission holds 16 writers of new
// series of one metric between the pre-checks and the locked check while the
// metric is one series under its cap: exactly one may be admitted, and only
// that one may take series quota. A check made only outside the lock admits
// all 16; a locked check that takes quota before testing the metric cap takes
// it 16 times.
func TestPerMetricCapIsExactUnderConcurrentAdmission(t *testing.T) {
	t.Run("sixteen_writers_past_the_pre_check", func(t *testing.T) {
		const name = "exact_total"
		const metricCap = 100
		c := New(Options{MaxSeries: 1_000, MaxSeriesPerMetricPercent: 10})
		defer c.Close()

		fill := make([]pipeline.SeriesRecord, metricCap-1)
		for i := range fill {
			fill[i] = ovSeries(name, i)
		}
		ovRecord(t, c, ovBase, fill)
		if got := ovActive(t, c, name); got != metricCap-1 {
			t.Fatalf("setup holds %d series, want %d", got, metricCap-1)
		}

		// One unseen series in each series shard, so no writer held at the
		// hook blocks another on a shard lock.
		var writers [numSeriesShards]pipeline.SeriesRecord
		var seen [numSeriesShards]bool
		for i, found := 1_000_000, 0; found < numSeriesShards; i++ {
			rec := ovSeries(name, i)
			shard := hashLabels(c.seed, rec.Labels) >> 60
			if !seen[shard] {
				seen[shard] = true
				writers[shard] = rec
				found++
			}
		}

		acquiresBefore := c.budget.series.acquires.Load()
		var arrived atomic.Int32
		allArrived := make(chan struct{})
		release := make(chan struct{})
		c.testHookAfterPreCheck = func() {
			if arrived.Add(1) == numSeriesShards {
				close(allArrived)
			}
			<-release
		}
		var wg sync.WaitGroup
		var admitted atomic.Int32
		for i := range writers {
			wg.Go(func() {
				batch := pipeline.EvaluatedBatch{Input: &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: ovBase, Series: writers[i : i+1]}}
				_, adm, err := c.RecordWithAdmissions(context.Background(), batch, pipeline.ForwardResult{Accepted: true})
				if err != nil {
					t.Errorf("Record: %v", err)
					return
				}
				if adm[0] {
					admitted.Add(1)
				}
			})
		}
		select {
		case <-allArrived:
		case <-time.After(10 * time.Second):
		}
		reached := arrived.Load()
		close(release)
		wg.Wait()
		c.testHookAfterPreCheck = nil

		if reached != numSeriesShards {
			t.Fatalf("%d of %d writers reached testHookAfterPreCheck, want all", reached, numSeriesShards)
		}
		if got := admitted.Load(); got != 1 {
			t.Fatalf("admitted %d of %d writers that passed the pre-check at cap-1, want exactly 1", got, numSeriesShards)
		}
		if got := ovActive(t, c, name); got != metricCap {
			t.Fatalf("metric holds %d series, want its cap of %d", got, metricCap)
		}
		if got := c.budget.series.acquires.Load() - acquiresBefore; got != 1 {
			t.Fatalf("series quota acquired %d times, want 1: a series refused by its metric cap must take no quota", got)
		}
	})

	t.Run("stress", func(t *testing.T) {
		const name = "stress_total"
		const writers, perWriter, batch = 16, 10_000, 500
		const metricCap = 50_000
		c := New(Options{MaxSeries: 100_000, MaxSeriesPerMetricPercent: 50})
		defer c.Close()

		var wg sync.WaitGroup
		for w := range writers {
			wg.Go(func() {
				for start := 0; start < perWriter; start += batch {
					recs := make([]pipeline.SeriesRecord, batch)
					for i := range recs {
						recs[i] = ovSeries(name, w*perWriter+start+i)
					}
					batch := pipeline.EvaluatedBatch{Input: &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: ovBase, Series: recs}}
					if _, err := c.Record(context.Background(), batch, pipeline.ForwardResult{Accepted: true}); err != nil {
						t.Errorf("Record: %v", err)
						return
					}
				}
			})
		}
		wg.Wait()
		if got := ovActive(t, c, name); got != metricCap {
			t.Fatalf("metric holds %d series after %d concurrent writers, want exactly %d", got, writers, metricCap)
		}
		if got := c.capturedSeries.Load(); got != metricCap {
			t.Fatalf("captured %d, want %d", got, metricCap)
		}
		if got := c.OverflowRecordsByReason()[capReasonMetricSeriesLimit]; got != writers*perWriter-metricCap {
			t.Fatalf("metric_series_limit records = %d, want %d", got, writers*perWriter-metricCap)
		}
	})
}

// TestSeriesRefusedByMetricCapHoldsNoQuota checks that 10,000 series of a
// metric at its cap never take series quota (an acquire-then-release would
// move the acquire count 10,000 times), so the last free series slot is
// still there for another metric and cap_reached stays false.
func TestSeriesRefusedByMetricCapHoldsNoQuota(t *testing.T) {
	c := New(Options{MaxSeries: 10, MaxSeriesPerMetricPercent: 90})
	defer c.Close()

	fill := make([]pipeline.SeriesRecord, 9)
	for i := range fill {
		fill[i] = ovSeries("full_total", i)
	}
	ovRecord(t, c, ovBase, fill)
	acquiresBefore := c.budget.series.acquires.Load()
	statsBefore := c.budget.Stats()
	// Every refusal must come from the pre-check, which takes no metaMu
	// write lock: none may reach the locked check behind the hook.
	var pastPreCheck atomic.Int32
	c.testHookAfterPreCheck = func() { pastPreCheck.Add(1) }
	defer func() { c.testHookAfterPreCheck = nil }()

	for start := 0; start < 10_000; start += 1_000 {
		recs := make([]pipeline.SeriesRecord, 1_000)
		for i := range recs {
			recs[i] = ovSeries("full_total", 100+start+i)
		}
		for i, ok := range ovRecord(t, c, ovBase, recs) {
			if ok {
				t.Fatalf("series %d of a metric at its cap admitted", start+i)
			}
		}
	}
	if got := c.budget.series.acquires.Load() - acquiresBefore; got != 0 {
		t.Fatalf("refused series acquired series quota %d times, want 0", got)
	}
	if got := pastPreCheck.Load(); got != 0 {
		t.Fatalf("%d series of a metric at its cap passed the pre-check, want 0", got)
	}
	if got := c.budget.Stats(); got != statsBefore {
		t.Fatalf("budget after refusals = %+v, want unchanged %+v", got, statsBefore)
	}
	if !ovRecord(t, c, ovBase, []pipeline.SeriesRecord{ovSeries("other_total", 0)})[0] {
		t.Fatal("another metric could not take the last free series slot")
	}
	if got := c.capturedSeries.Load(); got != 10 {
		t.Fatalf("captured %d, want 10", got)
	}
	if c.isCapReached() {
		t.Fatal("cap_reached set by metric_series_limit refusals")
	}
}

// TestPreCheckFollowsTheMetricBelowAndBackAtItsCap checks that the refusal
// pre-check tracks a metric leaving and reaching its cap again: after a
// StaleNaN frees one series, the next new series is admitted through the
// locked check, and the one after that is refused by the pre-check.
func TestPreCheckFollowsTheMetricBelowAndBackAtItsCap(t *testing.T) {
	c := New(Options{MaxSeries: 100, MaxSeriesPerMetricPercent: 5}) // cap 5
	defer c.Close()
	fill := make([]pipeline.SeriesRecord, 5)
	for i := range fill {
		fill[i] = ovSeries("cycle_total", i)
	}
	ovRecord(t, c, ovBase, fill)

	var pastPreCheck atomic.Int32
	c.testHookAfterPreCheck = func() { pastPreCheck.Add(1) }
	defer func() { c.testHookAfterPreCheck = nil }()

	if ovRecord(t, c, ovBase, []pipeline.SeriesRecord{ovSeries("cycle_total", 100)})[0] || pastPreCheck.Load() != 0 {
		t.Fatalf("at the cap: a new series was admitted or passed the pre-check (%d)", pastPreCheck.Load())
	}
	stale := ovSeries("cycle_total", 0)
	stale.LastIsStale = true
	ovRecord(t, c, ovBase, []pipeline.SeriesRecord{stale})
	if got := ovActive(t, c, "cycle_total"); got != 4 {
		t.Fatalf("after StaleNaN the metric holds %d series, want 4", got)
	}
	if !ovRecord(t, c, ovBase, []pipeline.SeriesRecord{ovSeries("cycle_total", 101)})[0] || pastPreCheck.Load() != 1 {
		t.Fatalf("below the cap: the new series was refused or skipped the locked check (%d)", pastPreCheck.Load())
	}
	if ovRecord(t, c, ovBase, []pipeline.SeriesRecord{ovSeries("cycle_total", 102)})[0] || pastPreCheck.Load() != 1 {
		t.Fatalf("back at the cap: a new series was admitted or passed the pre-check (%d)", pastPreCheck.Load())
	}
	c.Purge()
	if !ovRecord(t, c, ovBase, []pipeline.SeriesRecord{ovSeries("cycle_total", 103)})[0] {
		t.Fatal("after reset the metric's first series was refused")
	}
}

// TestOverflowSlotsDoNotChurnAtEqualRank checks that with 65 metrics
// overflowing at the same rate, 64 hold slots and no slot changes hands over
// ten sweeps.
func TestOverflowSlotsDoNotChurnAtEqualRank(t *testing.T) {
	c, names, overflow := ovFullWorkspace(t, config.OverflowSketchSlots+1)
	var first []uint32
	for tick := range 11 {
		now := ovBase.Add(time.Duration(tick) * 30 * time.Second)
		for _, name := range names {
			overflow(now, name, 1)
		}
		c.Sweep(now)
		owners := c.overflowSlotOwners()
		if got := ovInUse(owners); got != config.OverflowSketchSlots {
			t.Fatalf("tick %d: %d slots in use, want %d", tick, got, config.OverflowSketchSlots)
		}
		if tick == 0 {
			first = slices.Clone(owners)
		} else if !slices.Equal(owners, first) {
			t.Fatalf("tick %d: slots changed hands at equal rank:\n got %v\nwant %v", tick, owners, first)
		}
	}
}

// TestOverflowSlotReplacementNeedsMoreThanRatio checks the replacement rule:
// an untracked metric replaces the lowest tracked one only when its rank is
// more than 1.25 times higher, at most 8 slots move per sweep.
func TestOverflowSlotReplacementNeedsMoreThanRatio(t *testing.T) {
	// sweepsUntilTracked runs up to sweeps 30-second ticks in which the 64
	// incumbents overflow 10 times each and one candidate candidateRate
	// times, and returns the sweep after which the candidate holds a slot,
	// or -1.
	sweepsUntilTracked := func(t *testing.T, candidateRate, sweeps int) int {
		c, names, overflow := ovFullWorkspace(t, config.OverflowSketchSlots+1)
		candidate := names[config.OverflowSketchSlots]
		candidateID := ovMetricID(t, c, candidate)
		for tick := range sweeps {
			now := ovBase.Add(time.Duration(tick) * 30 * time.Second)
			for _, name := range names[:config.OverflowSketchSlots] {
				overflow(now, name, 10)
			}
			overflow(now, candidate, candidateRate)
			if tick == 0 && slices.Contains(c.overflowSlotOwners(), candidateID) {
				t.Fatal("candidate took a slot first-come; the incumbents should hold all of them")
			}
			c.Sweep(now)
			if slices.Contains(c.overflowSlotOwners(), candidateID) {
				return tick + 1
			}
		}
		return -1
	}

	t.Run("1.3x_replaces_within_two_sweeps", func(t *testing.T) {
		if got := sweepsUntilTracked(t, 13, 2); got < 0 {
			t.Fatal("a candidate at 1.3x the lowest tracked rank never got a slot in two sweeps")
		}
	})
	t.Run("1.2x_never_replaces", func(t *testing.T) {
		if got := sweepsUntilTracked(t, 12, 10); got >= 0 {
			t.Fatalf("a candidate at 1.2x the lowest tracked rank got a slot after %d sweeps", got)
		}
	})
	t.Run("at_most_8_swaps_per_sweep", func(t *testing.T) {
		const candidates = 20
		c, names, overflow := ovFullWorkspace(t, config.OverflowSketchSlots+candidates)
		candidateIDs := make([]uint32, candidates)
		for i, name := range names[config.OverflowSketchSlots:] {
			candidateIDs[i] = ovMetricID(t, c, name)
		}
		var prev []uint32
		for tick := range 4 {
			now := ovBase.Add(time.Duration(tick) * 30 * time.Second)
			for i, name := range names {
				rate := 10
				if i >= config.OverflowSketchSlots {
					rate = 20
				}
				overflow(now, name, rate)
			}
			if tick == 0 {
				prev = slices.Clone(c.overflowSlotOwners())
			}
			c.Sweep(now)
			owners := c.overflowSlotOwners()
			moved := 0
			for i := range owners {
				if owners[i] != prev[i] {
					moved++
				}
			}
			want := min(config.OverflowMaxSwapsPerSweep, candidates-tick*config.OverflowMaxSwapsPerSweep)
			want = max(want, 0)
			if moved != want {
				t.Fatalf("sweep %d moved %d slots, want %d (at most %d per sweep)", tick+1, moved, want, config.OverflowMaxSwapsPerSweep)
			}
			prev = slices.Clone(owners)
		}
		for _, id := range candidateIDs {
			if !slices.Contains(prev, id) {
				t.Fatalf("candidate %d at twice the incumbent rank holds no slot after 4 sweeps", id)
			}
		}
	})
}

// TestOverflowSketchAccuracy checks the per-metric sketch (the workspace
// hllRing, p = 12) stays within 4 standard errors (4 x 1.6%) of the true
// distinct count.
func TestOverflowSketchAccuracy(t *testing.T) {
	splitmix := func(x uint64) uint64 {
		x += 0x9e3779b97f4a7c15
		x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
		x = (x ^ (x >> 27)) * 0x94d049bb133111eb
		return x ^ (x >> 31)
	}
	for _, n := range []int{1_000, 50_000, 700_000} {
		r := newHLLRing(20 * time.Minute)
		for i := range n {
			r.add(splitmix(uint64(i)), ovBase)
		}
		est := r.estimate(ovBase)
		if rel := math.Abs(float64(est)-float64(n)) / float64(n); rel > 4*0.016 {
			t.Errorf("estimate of %d distinct hashes = %d (%.2f%% off), want within 6.4%%", n, est, rel*100)
		}
	}
}

// TestOverflowSketchBudget is the CI memory gate for the slot table: 200
// overflowing metrics hold exactly 64 slots, and one slot with its ring
// costs at most 20 KiB allocated, size-class rounding included.
func TestOverflowSketchBudget(t *testing.T) {
	c, names, overflow := ovFullWorkspace(t, 200)
	for _, name := range names {
		overflow(ovBase, name, 3)
	}
	c.Sweep(ovBase)
	if got := ovInUse(c.overflowSlotOwners()); got != config.OverflowSketchSlots {
		t.Fatalf("%d slots in use with 200 overflowing metrics, want exactly %d", got, config.OverflowSketchSlots)
	}

	const rings = 64
	held := make([]*hllRing, rings)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := range held {
		held[i] = newHLLRing(time.Minute)
	}
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(held)
	perRing := (after.TotalAlloc - before.TotalAlloc) / rings
	perSlot := uint64(unsafe.Sizeof(overflowSlot{})) + max(perRing, uint64(unsafe.Sizeof(hllRing{})))
	if perSlot > 20<<10 {
		t.Fatalf("one slot costs %d B (header %d B, ring %d B allocated), want at most 20 KiB",
			perSlot, unsafe.Sizeof(overflowSlot{}), perRing)
	}
}

// metricEntrySizeOnMain is unsafe.Sizeof(metricEntry{}) on main before #19
// PR 1 (64-bit). TestMetricEntrySize allows 32 B of growth, which with
// size-class rounding keeps 25,000 metrics within 1.53 MiB of growth.
const metricEntrySizeOnMain = 400

func TestMetricEntrySize(t *testing.T) {
	if got := unsafe.Sizeof(metricEntry{}); got > metricEntrySizeOnMain+32 {
		t.Fatalf("metricEntry is %d B, want at most %d B (%d on main + 32)", got, metricEntrySizeOnMain+32, metricEntrySizeOnMain)
	}
}
