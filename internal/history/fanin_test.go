// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// The 96-block fan-in fixture builds 96 real 15-minute L1 .csg blocks spanning
// a full 24h retention window with a fake clock, through the production
// Record -> ForceSeal -> L0 -> L1 coalesce path. It stands in for a 24h
// wall-clock soak when measuring query fan-in latency, pinned sub-index memory
// and file descriptor churn.
//
// The default series count keeps the test suite fast (smaller again under the
// race detector). Set CARDISCOPE_FANIN_SERIES=100000 to build the full
// soak-sized fixture.
const (
	faninBlocks          = 96
	faninSamplesPerBlock = 15 // one sample per minute
	faninSeriesEnv       = "CARDISCOPE_FANIN_SERIES"
	faninSeriesPerMetric = 200
	faninWideMetric      = "fanin_wide_requests_total"
	faninSessionID       = "sess-fanin"
)

type faninFixture struct {
	mgr       *Manager
	sess      *SessionStore
	startMs   int64
	endMs     int64
	pairs     int
	l1Blocks  int
	buildTime time.Duration
}

func faninSeriesCount(tb testing.TB) int {
	tb.Helper()
	v := os.Getenv(faninSeriesEnv)
	if v == "" {
		return faninDefaultSeries
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 2*faninSeriesPerMetric {
		tb.Fatalf("%s must be an integer >= %d", faninSeriesEnv, 2*faninSeriesPerMetric)
	}
	return n
}

func faninPairMetric(pair int, errors bool) string {
	if errors {
		return fmt.Sprintf("fanin_m%03d_errors_total", pair)
	}
	return fmt.Sprintf("fanin_m%03d_requests_total", pair)
}

// faninLabelSets mirrors the soak-fanin distribution: metric pairs of 200
// series each, plus one wide metric whose long per-series path label fills
// every .csg sub-block close to HistorySubBlockMaxBytes.
func faninLabelSets(series int) (sets [][]pipeline.LabelPair, pairs int) {
	pairs = max(1, series/(2*faninSeriesPerMetric))
	sets = make([][]pipeline.LabelPair, 0, series+faninWideSeries)
	for i := range series {
		pairIdx := i / 2
		pair := pairIdx % pairs
		inMetric := pairIdx / pairs
		sets = append(sets, []pipeline.LabelPair{
			{Name: "__name__", Value: faninPairMetric(pair, i%2 == 1)},
			{Name: "cluster", Value: "fanin-cluster"},
			{Name: "instance", Value: fmt.Sprintf("198.51.100.%d:8080", (pairIdx%250)+1)},
			{Name: "job", Value: "fanin"},
			{Name: "pod", Value: fmt.Sprintf("fanin-pod-%06d", pairIdx)},
			{Name: "service", Value: "svc-" + strconv.Itoa(inMetric%10)},
		})
	}
	pathPad := strings.Repeat("x", 160)
	for i := range faninWideSeries {
		sets = append(sets, []pipeline.LabelPair{
			{Name: "__name__", Value: faninWideMetric},
			{Name: "job", Value: "fanin"},
			{Name: "path", Value: fmt.Sprintf("/api/v1/resource/%06d/%s", i, pathPad)},
			{Name: "pod", Value: fmt.Sprintf("fanin-wide-pod-%06d", i)},
		})
	}
	return sets, pairs
}

// faninBatch builds one batch carrying minutes [fromMin, toMin) of every
// series inside the epoch starting at epochStartMs.
func faninBatch(sets [][]pipeline.LabelPair, receivedAt time.Time, epochStartMs int64, block, fromMin, toMin int) *pipeline.Batch {
	n := toMin - fromMin
	b := &pipeline.Batch{
		SessionID:    faninSessionID,
		Protocol:     pipeline.ProtocolPRW2,
		ReceivedAt:   receivedAt,
		Series:       make([]pipeline.SeriesRecord, len(sets)),
		FloatSamples: make([]pipeline.FloatSample, 0, len(sets)*n),
	}
	for i, ls := range sets {
		off := uint32(len(b.FloatSamples)) //nolint:gosec // bounded by fixture size
		for m := fromMin; m < toMin; m++ {
			b.FloatSamples = append(b.FloatSamples, pipeline.FloatSample{
				// +45s keeps the first sample of block 0 inside the 24h
				// retention window once block 95 has closed.
				TimestampMs: epochStartMs + int64(m)*60_000 + 45_000,
				Value:       float64((block*faninSamplesPerBlock + m) * (i%7 + 1)),
			})
		}
		b.Series[i] = pipeline.SeriesRecord{
			Labels:      ls,
			SampleCount: uint32(n), //nolint:gosec // n <= faninSamplesPerBlock
			SamplesOff:  off,
			SamplesLen:  uint32(n), //nolint:gosec // n <= faninSamplesPerBlock
		}
	}
	return b
}

func buildFaninFixture(tb testing.TB) *faninFixture {
	tb.Helper()
	began := time.Now()
	series := faninSeriesCount(tb)
	sets, pairs := faninLabelSets(series)

	// 2026-01-01T00:00:00Z sits on a 15-minute epoch boundary.
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var clockNs atomic.Int64
	clockNs.Store(start.UnixNano())
	setClock := func(t time.Time) { clockNs.Store(t.UnixNano()) }

	cfg := config.Defaults()
	cfg.DataDir = tb.TempDir()
	cfg.HistoryRetention = config.MaxHistoryRetention
	cfg.HistoryMaxDiskBytes = 4 << 30
	cfg.HistoryMaxDiskSet = true
	cfg.MaxSeriesPerSession = max(cfg.MaxSeriesPerSession, len(sets))
	cfg.MaxSeriesGlobal = max(cfg.MaxSeriesGlobal, len(sets))

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return time.Unix(0, clockNs.Load()).UTC() },
	})
	if err != nil {
		tb.Fatalf("NewManager: %v", err)
	}
	tb.Cleanup(func() { _ = mgr.Close() })
	sess, err := mgr.OpenSession(faninSessionID)
	if err != nil {
		tb.Fatalf("OpenSession: %v", err)
	}
	tb.Cleanup(sess.Close)

	admitted := make([]bool, len(sets))
	for i := range admitted {
		admitted[i] = true
	}
	ctx := context.Background()
	half := faninSamplesPerBlock / 2
	for block := range faninBlocks {
		epochStart := start.Add(time.Duration(block) * config.HistoryCoalesceSpan)
		// Two L0 seals per epoch so the worker coalesces each epoch into L1.
		for _, part := range [][2]int{{0, half}, {half, faninSamplesPerBlock}} {
			now := epochStart.Add(time.Duration(part[1])*time.Minute - 10*time.Second)
			setClock(now)
			b := faninBatch(sets, now, epochStart.UnixMilli(), block, part[0], part[1])
			sess.Record(ctx, pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, admitted)
			if err := sess.ForceSeal(ctx); err != nil {
				tb.Fatalf("ForceSeal block %d: %v", block, err)
			}
		}
		mgr.notifyWorkers()
	}
	// Close the last epoch: (95+1)*15m + 30s grace.
	end := start.Add(faninBlocks*config.HistoryCoalesceSpan + 31*time.Second)
	setClock(end)

	deadline := time.Now().Add(5 * time.Minute)
	for {
		mgr.notifyWorkers()
		l0, epochs := 0, map[int64]struct{}{}
		sess.metaMu.RLock()
		for _, seg := range sess.sealedSegments {
			if seg.level == segmentLevelL0 {
				l0++
			}
			epochs[seg.ingestEpochID] = struct{}{}
		}
		total := len(sess.sealedSegments)
		sess.metaMu.RUnlock()
		if l0 == 0 && len(epochs) == faninBlocks {
			if total != faninBlocks {
				tb.Fatalf("fixture has %d L1 segments across %d epochs, want exactly %d (one per epoch)", total, len(epochs), faninBlocks)
			}
			break
		}
		if time.Now().After(deadline) {
			tb.Fatalf("coalesce did not settle: %d L0 left, %d epochs, %d segments", l0, len(epochs), total)
		}
		time.Sleep(20 * time.Millisecond)
	}

	return &faninFixture{
		mgr:       mgr,
		sess:      sess,
		startMs:   start.UnixMilli(),
		endMs:     end.UnixMilli(),
		pairs:     pairs,
		l1Blocks:  faninBlocks,
		buildTime: time.Since(began),
	}
}

type faninQueryStats struct {
	series       int
	samples      int
	segments     int
	fdOpens      int
	decodes      int
	peakFDs      int
	peakScanMem  int64 // peak pool bytes seen while ScanSeries cursors are pinned
	peakQueryMem int64
	dur          time.Duration
}

// runFaninQuery mirrors the PromQL engine's access pattern for a selector set:
// one ScanSeries per selector collecting every ChunkRef, then series-major
// ReadChunks with full sample decoding, all on one query-scoped snapshot.
func runFaninQuery(ctx context.Context, fx *faninFixture, mem *limit.BytePool, metrics ...string) (faninQueryStats, error) {
	var st faninQueryStats
	began := time.Now()
	snap, err := fx.sess.Snapshot(fx.startMs, fx.endMs)
	if err != nil {
		return st, err
	}
	defer snap.Release()
	st.segments = len(snap.segments)

	notePeak := func(dst *int64) {
		if used := mem.SessionUsed(faninSessionID); used > *dst {
			*dst = used
		}
	}
	var refs []ChunkRef
	for _, metric := range metrics {
		err := snap.ScanSeries(ctx, ScanRequest{Metric: metric, Mem: mem, SessionID: faninSessionID}, func(_ SeriesHeader, ref ChunkRef) error {
			notePeak(&st.peakScanMem)
			refs = append(refs, ref)
			return nil
		})
		if err != nil {
			return st, err
		}
	}
	st.series = len(refs)
	st.peakQueryMem = st.peakScanMem
	for _, ref := range refs {
		chunks, err := snap.ReadChunks(ctx, ref, mem, faninSessionID)
		if err != nil {
			return st, err
		}
		notePeak(&st.peakQueryMem)
		for _, c := range chunks {
			chk, cErr := decodeCSGChunk(c.Encoding, c.Data)
			if cErr != nil {
				return st, cErr
			}
			it := chk.Iterator(nil)
			for it.Next() != 0 {
				st.samples++
			}
			if it.Err() != nil {
				return st, it.Err()
			}
			c.Release()
		}
	}
	st.fdOpens, st.decodes = snap.sr.ioStats()
	st.peakFDs = snap.sr.peakOpenFDs()
	st.dur = time.Since(began)
	return st, nil
}

func newFaninPool() *limit.BytePool {
	return limit.NewBytePool(config.QueryMemPoolGlobalBytes, config.QueryMemPoolSessionBytes)
}

func (st faninQueryStats) String() string {
	return fmt.Sprintf("series=%d samples=%d segments=%d dur=%s fd_opens=%d zstd_decodes=%d peak_fds=%d peak_scan_mem=%d peak_query_mem=%d",
		st.series, st.samples, st.segments, st.dur, st.fdOpens, st.decodes, st.peakFDs, st.peakScanMem, st.peakQueryMem)
}

// TestFanin96SegmentQueryBounds is the #99 / #107 regression: a 24h, 96-block
// fan-in query must stay within the 8-FD cap without reopening every segment
// per series, and pinned ScanSeries cursor memory must not scale with the
// segment count.
func TestFanin96SegmentQueryBounds(t *testing.T) {
	fx := buildFaninFixture(t)
	t.Logf("fixture: %d L1 blocks, %d metric pairs, built in %s", fx.l1Blocks, fx.pairs, fx.buildTime)
	ctx := context.Background()

	t.Run("ratio_query_fd_churn", func(t *testing.T) {
		mem := newFaninPool()
		st, err := runFaninQuery(ctx, fx, mem, faninPairMetric(0, true), faninPairMetric(0, false))
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		t.Logf("ratio query: %s", st)
		if st.segments != faninBlocks {
			t.Fatalf("snapshot pinned %d segments, want %d", st.segments, faninBlocks)
		}
		wantSeries := 2 * faninSeriesPerMetric
		if st.series != wantSeries {
			t.Fatalf("series = %d, want %d", st.series, wantSeries)
		}
		if want := wantSeries * faninBlocks * faninSamplesPerBlock; st.samples != want {
			t.Fatalf("samples = %d, want %d (every series, every block, every minute)", st.samples, want)
		}
		if st.peakFDs > config.QueryMaxOpenFDs {
			t.Fatalf("peak open FDs = %d, exceeds cap %d", st.peakFDs, config.QueryMaxOpenFDs)
		}
		// Every segment has to be opened at least once per query through
		// the 8-FD cap. Re-opening each segment once per series (cyclic LRU
		// misses) scales with series x segments; allow a small constant
		// number of passes per selector instead.
		if limit := 4 * faninBlocks * 2; st.fdOpens > limit {
			t.Fatalf("fd opens = %d for %d series across %d segments, want <= %d (no per-series reopen churn)",
				st.fdOpens, st.series, st.segments, limit)
		}
		if got := mem.SessionUsed(faninSessionID); got != 0 {
			t.Fatalf("pool leaked %d bytes after query", got)
		}
	})

	t.Run("wide_metric_pinned_cursor_memory", func(t *testing.T) {
		mem := newFaninPool()
		st, err := runFaninQuery(ctx, fx, mem, faninWideMetric)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		t.Logf("wide query: %s", st)
		if st.series != faninWideSeries {
			t.Fatalf("series = %d, want %d", st.series, faninWideSeries)
		}
		if want := faninWideSeries * faninBlocks * faninSamplesPerBlock; st.samples != want {
			t.Fatalf("samples = %d, want %d", st.samples, want)
		}
		// Pinned cursor memory must stay within a fixed share of the 24 MiB
		// session query pool (4 MiB plus one sub-block of slack for the
		// cursor being refilled), not scale with segments x sub-index size
		// (~96 x 128 KiB).
		if limit := config.QueryMemPoolSessionBytes/6 + 2*config.HistorySubBlockMaxBytes; st.peakScanMem > limit {
			t.Fatalf("peak pinned ScanSeries memory = %d bytes across %d segments, want <= %d", st.peakScanMem, st.segments, limit)
		}
		if got := mem.SessionUsed(faninSessionID); got != 0 {
			t.Fatalf("pool leaked %d bytes after query", got)
		}
	})
}

// BenchmarkFanin96Segments reports per-query latency, FD opens, Zstd index
// decodes and peak pool bytes for the 96-block fixture.
func BenchmarkFanin96Segments(b *testing.B) {
	fx := buildFaninFixture(b)
	b.Logf("fixture: %d L1 blocks, %d metric pairs, built in %s", fx.l1Blocks, fx.pairs, fx.buildTime)
	cases := []struct {
		name    string
		metrics []string
	}{
		{"ratio", []string{faninPairMetric(0, true), faninPairMetric(0, false)}},
		{"single", []string{faninPairMetric(1, false)}},
		{"wide", []string{faninWideMetric}},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			mem := newFaninPool()
			var last faninQueryStats
			for b.Loop() {
				st, err := runFaninQuery(context.Background(), fx, mem, tc.metrics...)
				if err != nil {
					b.Fatalf("query: %v", err)
				}
				last = st
			}
			b.ReportMetric(float64(last.fdOpens), "fd-opens/op")
			b.ReportMetric(float64(last.decodes), "zstd-decodes/op")
			b.ReportMetric(float64(last.peakScanMem), "peak-scan-B")
			b.ReportMetric(float64(last.peakQueryMem), "peak-query-B")
		})
	}
}
