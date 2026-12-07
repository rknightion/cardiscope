// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// Tests for the single-workspace history layout and sizing (#117-C).

func newWorkspaceTestManager(t *testing.T, dataDir string, nowFn func() time.Time) *Manager {
	t.Helper()
	cfg := config.Defaults()
	cfg.DataDir = dataDir
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20
	mgr, err := NewManager(ManagerOptions{Config: cfg, Now: nowFn})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	return mgr
}

func topLevelNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

func writeLeftover(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("MkdirAll(%s): %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte("leftover"), 0o600); err != nil {
		t.Fatalf("WriteFile(%s): %v", path, err)
	}
}

// A restart over an explicit -data-dir with a valid sentinel wipes every entry
// other than the two markers, including a sessions/ tree left by a crashed
// pre-#117 build, and recreates an empty workspace/ directory.
func TestExplicitStartupWipesEveryNonMarkerEntry(t *testing.T) {
	dataDir := t.TempDir()
	first := newWorkspaceTestManager(t, dataDir, nil)
	if err := first.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}

	writeLeftover(t, filepath.Join(dataDir, "sessions", "00000000-0000-4000-8000-000000000001", "spool-1024.s2"))
	writeLeftover(t, filepath.Join(dataDir, "workspace", "seg-2048.csg"))
	writeLeftover(t, filepath.Join(dataDir, "stray.tmp"))
	writeLeftover(t, filepath.Join(dataDir, "other", "nested", "file.bin"))

	mgr := newWorkspaceTestManager(t, dataDir, nil)
	defer func() { _ = mgr.Close() }()

	want := []string{".cardiscope-scratch", ".cardiscope.lock", "workspace"}
	if got := topLevelNames(t, dataDir); !slices.Equal(got, want) {
		t.Fatalf("data dir entries after restart = %v, want %v", got, want)
	}
	fi, err := os.Lstat(filepath.Join(dataDir, "workspace"))
	if err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 {
		t.Fatalf("workspace/ = (%v, %v), want a 0700 directory", fi, err)
	}
	if got := topLevelNames(t, filepath.Join(dataDir, "workspace")); len(got) != 0 {
		t.Fatalf("workspace/ after restart = %v, want empty", got)
	}
}

func recordOneFloat(t *testing.T, s interface {
	Record(context.Context, pipeline.EvaluatedBatch, pipeline.ForwardResult, []bool) uint64
}, now time.Time, metric string, v float64,
) {
	t.Helper()
	b := makeTestFloatBatch("", now, []pipeline.LabelPair{
		{Name: "__name__", Value: metric},
		{Name: "job", Value: "api"},
	}, []pipeline.FloatSample{{TimestampMs: now.UnixMilli(), Value: v}})
	if d := s.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, []bool{true}); d != 0 {
		t.Fatalf("Record dropped %d, want 0", d)
	}
}

// Every scratch file of the store lives under <data-dir>/workspace/, and a
// clean shutdown wipes workspace/ and leaves only the two markers.
func TestStoreScratchFilesLiveUnderWorkspaceDirAndShutdownWipes(t *testing.T) {
	dataDir := t.TempDir()
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	mgr := newWorkspaceTestManager(t, dataDir, func() time.Time { return now })

	store, err := mgr.Open()
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	recordOneFloat(t, store, now, "layout_a", 1)
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}
	recordOneFloat(t, store, now, "layout_b", 2)

	var csgFiles, spoolFiles int
	err = filepath.WalkDir(dataDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(dataDir, p)
		if rel == lockFilename || rel == sentinelFilename {
			return nil
		}
		if !strings.HasPrefix(rel, "workspace"+string(filepath.Separator)) {
			t.Errorf("scratch file %q is outside workspace/", rel)
		}
		switch filepath.Ext(rel) {
		case ".csg":
			csgFiles++
		case ".s2":
			spoolFiles++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
	if csgFiles == 0 || spoolFiles == 0 {
		t.Fatalf("found %d .csg and %d .s2 files, want at least one of each", csgFiles, spoolFiles)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	want := []string{".cardiscope-scratch", ".cardiscope.lock"}
	if got := topLevelNames(t, dataDir); !slices.Equal(got, want) {
		t.Fatalf("data dir entries after shutdown = %v, want %v", got, want)
	}
}

// The first spool rotates on the full history_spool_interval: with one
// workspace there is nothing to stagger against.
func TestFirstSpoolRotatesOnFullSpoolInterval(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 5, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(t0.UnixNano())
	nowFn := func() time.Time { return time.Unix(0, clock.Load()).UTC() }
	mgr := newWorkspaceTestManager(t, t.TempDir(), nowFn)
	defer func() { _ = mgr.Close() }()

	store, err := mgr.Open()
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	rotated := func() bool {
		store.metaMu.RLock()
		defer store.metaMu.RUnlock()
		return len(store.pendingSpools)+len(store.sealedSegments)+len(store.finishingSealSeqs) > 0
	}

	recordOneFloat(t, store, t0, "stagger_probe", 1)
	clock.Store(t0.Add(config.HistorySpoolInterval - time.Second).UnixNano())
	recordOneFloat(t, store, nowFn(), "stagger_probe", 2)
	if rotated() {
		t.Fatalf("first spool rotated before %v", config.HistorySpoolInterval)
	}

	clock.Store(t0.Add(config.HistorySpoolInterval).UnixNano())
	recordOneFloat(t, store, nowFn(), "stagger_probe", 3)
	if !rotated() {
		t.Fatalf("first spool did not rotate at %v", config.HistorySpoolInterval)
	}
}

// The spool size triggers scale with -max-series:
// clamp(effectiveDiskCap / 4, 1 MiB, max(16 MiB, 256 B * max_series)).
func TestEffectiveSpoolMaxBytesScalesWithMaxSeries(t *testing.T) {
	const (
		mib int64 = 1 << 20
		gib int64 = 1 << 30
	)
	cases := []struct {
		capBytes  int64
		maxSeries int
		want      int64
	}{
		{10 * gib, 1_000_000, 256_000_000},
		{10 * gib, 250_000, 64_000_000},
		{10 * gib, 65_536, 16 * mib},
		{10 * gib, 50_000, 16 * mib},
		{10 * gib, 100, 16 * mib},
		{512 * mib, 1_000_000, 128 * mib},
		{64 * mib, 1_000_000, 16 * mib},
		{2 * mib, 1_000_000, 1 * mib},
		{0, 1_000_000, 1 * mib},
	}
	for _, tc := range cases {
		if got := computeEffectiveSpoolMaxBytes(tc.capBytes, tc.maxSeries); got != tc.want {
			t.Errorf("computeEffectiveSpoolMaxBytes(%d, %d) = %d, want %d", tc.capBytes, tc.maxSeries, got, tc.want)
		}
	}
}

func writeSingleMetricSpool(t *testing.T, metric string, series int) *activeSpool {
	t.Helper()
	root := openTestRoot(t)
	baseTime := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)
	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-split.s2",
		SegmentSeq: 1,
		CreatedAt:  baseTime,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}
	batch := make([]spoolSeriesWrite, 0, 512)
	for i := range series {
		// A coprime stride writes the series out of label order.
		perm := (i * 7919) % series
		batch = append(batch, spoolSeriesWrite{
			Labels: makeCanonicalLabels("__name__", metric, "instance", fmt.Sprintf("i-%07d", perm)),
			Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: float64(perm)}},
		})
		if len(batch) == cap(batch) {
			if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
				t.Fatalf("appendBatch: %v", err)
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
			t.Fatalf("appendBatch: %v", err)
		}
	}
	if err := spool.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}
	return spool
}

// A seal plans min(64, ceil(series / threshold)) partitions, no longer capped
// at 8.
func TestSealPartitionPlanFollowsSeriesCount(t *testing.T) {
	const (
		threshold = 64
		series    = 20 * threshold
	)
	spool := writeSingleMetricSpool(t, "wide_metric", series)
	plan, err := buildPartitionPlan(context.Background(), sealOptions{
		Root:            spool.root,
		SpoolRelPath:    spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		MetricCounts:    spool.metricCounts,
	}, series, threshold, 64)
	if err != nil {
		t.Fatalf("buildPartitionPlan: %v", err)
	}
	if got := plan.numPartitions(); got != 20 {
		t.Fatalf("numPartitions = %d, want 20", got)
	}
}

// A metric above the partition threshold is split at reservoir-sampled label
// quantiles, so its sub-ranges are near-equal rather than skewed by a small
// sample.
func TestSkewedMetricSplitPointsAreNearEqual(t *testing.T) {
	const (
		threshold = 1024
		parts     = 8
		series    = parts * threshold
	)
	spool := writeSingleMetricSpool(t, "skewed_metric", series)
	plan, err := buildPartitionPlan(context.Background(), sealOptions{
		Root:            spool.root,
		SpoolRelPath:    spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		MetricCounts:    spool.metricCounts,
	}, series, threshold, parts)
	if err != nil {
		t.Fatalf("buildPartitionPlan: %v", err)
	}
	if got := plan.numPartitions(); got != parts {
		t.Fatalf("numPartitions = %d, want %d", got, parts)
	}
	counts := make([]int, plan.numPartitions())
	for i := range series {
		ls := makeCanonicalLabels("__name__", "skewed_metric", "instance", fmt.Sprintf("i-%07d", i))
		counts[plan.partitionFor("skewed_metric", ls)]++
	}
	for p, n := range counts {
		if n < threshold*85/100 || n > threshold*115/100 {
			t.Errorf("partition %d holds %d series, want within 15%% of %d (all: %v)", p, n, threshold, counts)
		}
	}
}

// recordSeriesAt records n distinct series of one metric, one float each at
// tsMs.
func recordSeriesAt(t *testing.T, s *Store, now time.Time, tsMs int64, metric string, n int) {
	t.Helper()
	b := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now}
	admitted := make([]bool, n)
	for i := range n {
		off := uint32(len(b.FloatSamples))
		b.FloatSamples = append(b.FloatSamples, pipeline.FloatSample{TimestampMs: tsMs, Value: float64(i)})
		b.Series = append(b.Series, pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "id", Value: fmt.Sprintf("s-%05d", i)},
			},
			SampleCount: 1,
			SamplesOff:  off,
			SamplesLen:  1,
		})
		admitted[i] = true
	}
	if d := s.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, admitted); d != 0 {
		t.Fatalf("Record(%s) dropped %d, want 0", metric, d)
	}
}

// A seal that plans more than 8 partitions holds both seal slots; a smaller
// seal holds one and leaves the other free.
func TestSealOfMoreThanEightPartitionsHoldsBothSealSlots(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 30, 0, time.UTC)
	mgr := newWorkspaceTestManager(t, t.TempDir(), func() time.Time { return now })
	defer func() { _ = mgr.Close() }()

	type slotObs struct{ held, free int }
	var mu sync.Mutex
	var seen []slotObs
	mgr.sealPartitionThreshold = 16
	mgr.sealHook = func(held, free int) {
		mu.Lock()
		seen = append(seen, slotObs{held, free})
		mu.Unlock()
	}

	store, err := mgr.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	// 200 series / threshold 16 = 13 partitions: both slots.
	recordSeriesAt(t, store, now, now.UnixMilli(), "wide_metric", 200)
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal wide: %v", err)
	}
	// 100 series / threshold 16 = 7 partitions: one slot.
	recordSeriesAt(t, store, now, now.UnixMilli()+1, "narrow_metric", 100)
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal narrow: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	want := []slotObs{{held: 2, free: 0}, {held: 1, free: 1}}
	if !slices.Equal(seen, want) {
		t.Fatalf("seal slot observations = %+v, want %+v", seen, want)
	}
	store.metaMu.RLock()
	segs := len(store.sealedSegments)
	store.metaMu.RUnlock()
	if segs < 2 {
		t.Fatalf("sealed segments = %d, want both spools sealed", segs)
	}
}

// Disk-cap eviction takes the segment with the oldest maxTS first, whatever
// order the segments were sealed in, and the diskEvictedUntilMs watermark
// never moves backwards.
func TestStoreEvictsOldestMaxTSFirstAndWatermarkNeverMovesBack(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 5, 0, 0, time.UTC)
	nowMs := now.UnixMilli()
	mgr := newWorkspaceTestManager(t, t.TempDir(), func() time.Time { return now })
	defer func() { _ = mgr.Close() }()

	store, err := mgr.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	// Seal order: newest, oldest, middle.
	offsets := []int64{-30_000, -90_000, -60_000}
	for i, off := range offsets {
		recordSeriesAt(t, store, now, nowMs+off, fmt.Sprintf("evict_%d", i), 4)
		if err := store.ForceSeal(context.Background()); err != nil {
			t.Fatalf("ForceSeal %d: %v", i, err)
		}
	}

	remainingMaxTS := func() []int64 {
		store.metaMu.RLock()
		defer store.metaMu.RUnlock()
		var out []int64
		for _, seg := range store.sealedSegments {
			out = append(out, seg.maxTS)
		}
		slices.Sort(out)
		return out
	}
	watermark := func() int64 {
		store.metaMu.RLock()
		defer store.metaMu.RUnlock()
		return store.diskEvictedUntilMs
	}
	if got := remainingMaxTS(); len(got) != 3 {
		t.Fatalf("sealed segments maxTS = %v, want 3 segments", got)
	}

	evictOne := func() {
		t.Helper()
		if !mgr.runEviction(mgr.budget.GlobalLiveTotal() - 1) {
			t.Fatalf("runEviction evicted nothing")
		}
	}

	evictOne()
	if got, want := remainingMaxTS(), []int64{nowMs - 60_000, nowMs - 30_000}; !slices.Equal(got, want) {
		t.Fatalf("after first eviction maxTS = %v, want %v (oldest gone)", got, want)
	}
	if got := watermark(); got != nowMs-90_000 {
		t.Fatalf("watermark = %d, want %d", got, nowMs-90_000)
	}

	// A watermark already ahead of the next victim stays where it is.
	ahead := nowMs - 10_000
	store.metaMu.Lock()
	store.diskEvictedUntilMs = ahead
	store.metaMu.Unlock()
	evictOne()
	if got, want := remainingMaxTS(), []int64{nowMs - 30_000}; !slices.Equal(got, want) {
		t.Fatalf("after second eviction maxTS = %v, want %v", got, want)
	}
	if got := watermark(); got != ahead {
		t.Fatalf("watermark moved backwards: %d, want %d", got, ahead)
	}
}

// A workspace reset fences out a seal that was in flight when it ran, while
// writers and queries keep running: no pre-reset sample comes back, and the
// disk budget and live refs drain to zero.
func TestResetFencesInFlightSealUnderConcurrentWritersAndQueries(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 1, 0, 0, time.UTC)
	nowMs := now.UnixMilli()
	mgr := newWorkspaceTestManager(t, t.TempDir(), func() time.Time { return now })

	entered := make(chan struct{})
	release := make(chan struct{})
	var hookOnce sync.Once
	mgr.sealHook = func(int, int) {
		first := false
		hookOnce.Do(func() { first = true })
		if first {
			close(entered)
			<-release
		}
	}

	store, err := mgr.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	recordSeriesAt(t, store, now, nowMs, "before_reset", 50)
	forceDone := make(chan error, 1)
	go func() { forceDone <- store.ForceSeal(context.Background()) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("seal of the pre-reset spool never started")
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				b := makeTestFloatBatch("", now, []pipeline.LabelPair{
					{Name: "__name__", Value: "during_reset"},
					{Name: "w", Value: fmt.Sprintf("%d", w)},
				}, []pipeline.FloatSample{{TimestampMs: nowMs + int64(i%1000), Value: float64(i)}})
				store.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, []bool{true})
			}
		}()
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				snap, err := store.Snapshot(nowMs-60_000, nowMs+60_000)
				if err != nil {
					continue
				}
				_, _ = snap.MetricNames(context.Background(), nil, nil)
				snap.Release()
			}
		}()
	}

	purged := make(chan struct{})
	go func() {
		store.Purge()
		close(purged)
	}()
	select {
	case <-purged:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("Purge blocked on the in-flight seal")
	}
	close(release)
	select {
	case <-forceDone:
	case <-time.After(10 * time.Second):
		t.Fatal("ForceSeal did not return after the reset")
	}
	close(stop)
	wg.Wait()

	// Seal whatever the writers left so the check reads sealed segments too.
	if err := store.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal after reset: %v", err)
	}
	snap, err := store.Snapshot(nowMs-60_000, nowMs+60_000)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	names, err := snap.MetricNames(context.Background(), nil, nil)
	snap.Release()
	if err != nil {
		t.Fatalf("MetricNames: %v", err)
	}
	if slices.Contains(names, "before_reset") {
		t.Fatalf("pre-reset metric survived the reset: names=%v", names)
	}

	store.Close()
	if err := mgr.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	if refs := store.liveRefs.Load(); refs != 0 {
		t.Fatalf("liveRefs = %d after Close, want 0", refs)
	}
	if got := mgr.budget.GlobalTotal(); got != 0 {
		t.Fatalf("disk budget = %d after Close, want 0", got)
	}
}
