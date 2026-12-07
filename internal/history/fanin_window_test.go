// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// writeWindowTestSegment writes one metric of n series (every third with an
// exemplar, every fifth with two chunks) and returns the open file, envelope
// and first sub-block ref.
func writeWindowTestSegment(t *testing.T, n int) (*os.Root, string, csgEnvelope, csgSubBlockRef) {
	t.Helper()
	root := openTestRoot(t)
	const relPath = "seg-window.csg"
	w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 7, subBlockMaxSeries: n + 1, subBlockMaxBytes: 4 << 20})
	if err != nil {
		t.Fatalf("newCSGWriterInRoot: %v", err)
	}
	for i := range n {
		samples := 3
		if i%5 == 0 {
			samples = 130 // spills into a second chunk
		}
		obs := make([]csgObservation, samples)
		for j := range obs {
			obs[j] = csgObservation{Kind: csgObsFloat, TimestampMs: int64(1000 + j*1000), Value: float64(i*1000 + j)}
		}
		in := csgSeriesInput{
			Labels: makeCanonicalLabels(
				"__name__", "window_metric",
				"instance", fmt.Sprintf("host-%04d.example.com:9100", i),
				"path", fmt.Sprintf("/v1/items/%04d/%s", i, strings.Repeat("p", i%40)),
				"zone", fmt.Sprintf("z%d", i%3),
			),
			Observations: obs,
		}
		if i%3 == 0 {
			in.Exemplar = &csgExemplar{
				TimestampMs: int64(1500 + i),
				Value:       float64(i) + 0.5,
				Labels:      []pipeline.LabelPair{{Name: "trace_id", Value: fmt.Sprintf("trace-%04d", i)}},
			}
		}
		if err := w.addSeries(in); err != nil {
			t.Fatalf("addSeries(%d): %v", i, err)
		}
	}
	env, err := w.finish()
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	f, err := root.Open(relPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()
	toc, relTOC, err := readTOC(f, env, nil, nil, "")
	if err != nil {
		t.Fatalf("readTOC: %v", err)
	}
	defer relTOC()
	if len(toc.metrics) != 1 || len(toc.metrics[0].subBlocks) != 1 {
		t.Fatalf("fixture: want one metric with one sub-block, got %d metrics", len(toc.metrics))
	}
	return root, relPath, env, toc.metrics[0].subBlocks[0]
}

func TestCompactSubIndexWindowMatchesSourceAndChargesExactly(t *testing.T) {
	root, relPath, env, ref := writeWindowTestSegment(t, 300)
	f, err := root.Open(relPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()
	src, relSrc, err := readSubIndex(f, env, ref, nil, nil, "")
	if err != nil {
		t.Fatalf("readSubIndex: %v", err)
	}
	defer relSrc()
	full := subIndexRetainedBytes(src)

	for _, budget := range []int64{1, full / 9, full / 3, full - 1, full} {
		t.Run(fmt.Sprintf("budget_%d", budget), func(t *testing.T) {
			pool := limit.NewBytePool(1<<30, 1<<30)
			from, windows := 0, 0
			for from < len(src.series) {
				res := poolReservation{pool: pool, sessionID: "s"}
				win, end, err := compactSubIndexWindow(src, from, budget, &res)
				if err != nil {
					t.Fatalf("compact from %d: %v", from, err)
				}
				if end <= from || end > len(src.series) || len(win.series) != end-from {
					t.Fatalf("window [%d, %d) holds %d series", from, end, len(win.series))
				}
				got := subIndexRetainedBytes(win)
				if used := pool.GlobalUsed(); used != got {
					t.Fatalf("pool charge = %d, want exact retained bytes %d", used, got)
				}
				if got > budget && end-from > 1 {
					t.Fatalf("window of %d series retains %d bytes, over budget %d", end-from, got, budget)
				}
				for i := 1; i < len(win.symSpans); i++ {
					if win.symbol(uint32(i)) <= win.symbol(uint32(i-1)) { //nolint:gosec // test index
						t.Fatalf("window symbols not strictly ascending at %d", i)
					}
				}
				for j := range win.series {
					si := from + j
					if !slices.Equal(win.seriesLabels(j), src.seriesLabels(si)) {
						t.Fatalf("series %d labels differ", si)
					}
					if !slices.Equal(win.seriesChunks(j), src.seriesChunks(si)) {
						t.Fatalf("series %d chunks differ", si)
					}
					if win.series[j].lastTimestampMs != src.series[si].lastTimestampMs {
						t.Fatalf("series %d last timestamp differs", si)
					}
					wex, wok := win.seriesExemplar(j)
					sex, sok := src.seriesExemplar(si)
					if wok != sok || wex.TimestampMs != sex.TimestampMs ||
						math.Float64bits(wex.Value) != math.Float64bits(sex.Value) ||
						!slices.Equal(wex.Labels, sex.Labels) {
						t.Fatalf("series %d exemplar differs: %+v vs %+v", si, wex, sex)
					}
				}
				res.release()
				if used := pool.GlobalUsed(); used != 0 {
					t.Fatalf("pool holds %d bytes after window release", used)
				}
				from = end
				windows++
			}
			if budget >= full && windows != 1 {
				t.Fatalf("budget >= full sub-index took %d windows, want 1", windows)
			}
			if budget < full/2 && windows < 2 {
				t.Fatalf("budget %d of %d took %d windows, want several", budget, full, windows)
			}
		})
	}
}

func TestSegmentReaderChunkWindowReadsBatchedAndAccounted(t *testing.T) {
	root, relPath, env, ref := writeWindowTestSegment(t, 400)
	f, err := root.Open(relPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()
	subIdx, relSub, err := readSubIndex(f, env, ref, nil, nil, "")
	if err != nil {
		t.Fatalf("readSubIndex: %v", err)
	}
	defer relSub()
	var descs []csgChunkDesc
	for i := range subIdx.series {
		descs = append(descs, subIdx.seriesChunks(i)...)
	}
	want := make([][]byte, len(descs))
	for i, d := range descs {
		b, rel, err := readChunkBytes(f, env, ref, d, nil, "")
		if err != nil {
			t.Fatalf("direct read %d: %v", i, err)
		}
		want[i] = b
		rel()
	}
	src := csgSegmentSource{id: 1, root: root, relPath: relPath, env: env}
	const winBytes = 4 << 10
	if int64(ref.chunksLen) < 3*winBytes {
		t.Fatalf("fixture: chunk section %d bytes, want several windows", ref.chunksLen)
	}

	t.Run("batched_reads_match_and_release", func(t *testing.T) {
		pool := limit.NewBytePool(1<<30, 1<<30)
		sr := newSegmentReader(8, nil, nil, "")
		sr.chunkWindowBytes = winBytes
		for i, d := range descs {
			b, rel, err := sr.readChunkBytesWithMem(src, ref, d, pool, "s")
			if err != nil {
				t.Fatalf("windowed read %d: %v", i, err)
			}
			if !bytes.Equal(b, want[i]) {
				t.Fatalf("chunk %d bytes differ from direct read", i)
			}
			if used := pool.GlobalUsed(); used > winBytes+int64(len(b)) {
				t.Fatalf("pool holds %d bytes, want <= one window plus the chunk", used)
			}
			rel()
		}
		opens, _ := sr.ioStats()
		if opens != 1 {
			t.Fatalf("opens = %d, want 1", opens)
		}
		// Only the last window is still held, charged to the pool.
		if held := pool.GlobalUsed(); held <= 0 || held > winBytes {
			t.Fatalf("held window bytes = %d, want (0, %d]", held, winBytes)
		}
		if err := sr.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if used := pool.GlobalUsed(); used != 0 {
			t.Fatalf("pool holds %d bytes after Close, want 0", used)
		}
	})

	t.Run("no_pool_no_window", func(t *testing.T) {
		sr := newSegmentReader(8, nil, nil, "")
		sr.chunkWindowBytes = winBytes
		defer sr.Close()
		for i, d := range descs[:20] {
			b, rel, err := sr.readChunkBytesWithMem(src, ref, d, nil, "")
			if err != nil || !bytes.Equal(b, want[i]) {
				t.Fatalf("nil-pool read %d: err=%v", i, err)
			}
			rel()
		}
		if len(sr.windows) != 0 {
			t.Fatalf("nil pool left %d unaccounted windows", len(sr.windows))
		}
	})

	t.Run("pool_pressure_drops_window_then_reads", func(t *testing.T) {
		pool := limit.NewBytePool(1<<20, 1<<20)
		sr := newSegmentReader(8, nil, nil, "")
		sr.chunkWindowBytes = winBytes
		defer sr.Close()
		b, rel, err := sr.readChunkBytesWithMem(src, ref, descs[0], pool, "s")
		if err != nil || !bytes.Equal(b, want[0]) {
			t.Fatalf("first read: %v", err)
		}
		rel()
		window := pool.SessionUsed("s")
		if window <= 0 {
			t.Fatalf("no window charged after first read")
		}
		// Leave less free than the next chunk needs while the window is held.
		next := int64(descs[1].len)
		filler := int64(1<<20) - window - next + 1
		if err := pool.TryAcquire("s", filler); err != nil {
			t.Fatalf("filler: %v", err)
		}
		b, rel, err = sr.readChunkBytesWithMem(src, ref, descs[1], pool, "s")
		if err != nil || !bytes.Equal(b, want[1]) {
			t.Fatalf("read under pressure: %v", err)
		}
		rel()
		if len(sr.windows) != 0 {
			t.Fatalf("window kept under pool pressure")
		}
		if used := pool.SessionUsed("s"); used != filler {
			t.Fatalf("pool holds %d, want only the filler %d", used, filler)
		}
		pool.Release("s", filler)
	})
}

func TestChunkWindowBytesForStaysWithinBudget(t *testing.T) {
	for _, n := range []int{0, 1, 8, 32, 96, 200, 512, 600, 10_000} {
		w := chunkWindowBytesFor(n)
		if n == 0 && w != 0 {
			t.Fatalf("segments=0: window %d, want 0", w)
		}
		if w < 0 || w > chunkWindowMaxBytes || int64(n)*int64(w) > chunkReadaheadBudgetBytes {
			t.Fatalf("segments=%d: window %d breaks the %d byte read-ahead budget", n, w, chunkReadaheadBudgetBytes)
		}
		if w != 0 && w < chunkWindowMinBytes {
			t.Fatalf("segments=%d: window %d below minimum", n, w)
		}
	}
	if w := chunkWindowBytesFor(96); w < chunkWindowMinBytes {
		t.Fatalf("96 segments: read-ahead disabled (%d)", w)
	}
}

// TestReadChunksSpoolEncodingEvictsReadAhead covers a series with sealed
// chunks and pinned spool observations: the sealed read fills a read-ahead
// window, and the spool encode that follows must give that optional window
// back rather than fail a query the pool can afford without it.
func TestReadChunksSpoolEncodingEvictsReadAhead(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var clockNs atomic.Int64
	clockNs.Store(start.UnixNano())

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryMaxDiskBytes = 256 << 20
	cfg.HistoryMaxDiskSet = true
	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return time.Unix(0, clockNs.Load()).UTC() },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	sess, err := mgr.OpenSession(faninSessionID)
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()

	// 300 series of one metric give a sealed chunk section much larger
	// than one series' chunk, so the first series' read fills a window.
	sets := make([][]pipeline.LabelPair, 300)
	for i := range sets {
		sets[i] = []pipeline.LabelPair{
			{Name: "__name__", Value: "mixed_requests_total"},
			{Name: "pod", Value: fmt.Sprintf("mixed-pod-%04d", i)},
		}
	}
	record := func(sets [][]pipeline.LabelPair, now time.Time, epochStartMs int64) {
		admitted := make([]bool, len(sets))
		for i := range admitted {
			admitted[i] = true
		}
		b := faninBatch(sets, now, epochStartMs, 0, 0, faninSamplesPerBlock)
		sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, admitted)
	}
	clockNs.Store(start.Add(15 * time.Minute).UnixNano())
	record(sets, start.Add(15*time.Minute), start.UnixMilli())
	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}
	// Later samples of the first series stay in the active spool.
	now := start.Add(30 * time.Minute)
	clockNs.Store(now.UnixNano())
	record(sets[:1], now, start.Add(15*time.Minute).UnixMilli())

	readFirst := func(mem *limit.BytePool) (*ReadSnapshot, ChunkRef, []ChunkSlice, error) {
		snap, err := sess.Snapshot(start.UnixMilli(), now.UnixMilli())
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		var ref ChunkRef
		found := false
		err = snap.ScanSeries(context.Background(), ScanRequest{Metric: "mixed_requests_total"}, func(_ SeriesHeader, r ChunkRef) error {
			if !found {
				ref, found = r, true
			}
			return nil
		})
		if err != nil || !found {
			t.Fatalf("ScanSeries: found=%v err=%v", found, err)
		}
		if len(ref.csgSources) == 0 || len(ref.spoolSources) == 0 {
			t.Fatalf("fixture: first series has %d sealed and %d spool sources, want both", len(ref.csgSources), len(ref.spoolSources))
		}
		chunks, err := snap.ReadChunks(context.Background(), ref, mem, faninSessionID)
		return snap, ref, chunks, err
	}

	// Calibrate with a roomy pool: retained chunk bytes and the window.
	roomy := limit.NewBytePool(1<<30, 1<<30)
	snap, ref, chunks, err := readFirst(roomy)
	if err != nil {
		t.Fatalf("roomy ReadChunks: %v", err)
	}
	var window int64
	for _, w := range snap.sr.windows {
		window += int64(len(w.buf))
	}
	retained := roomy.SessionUsed(faninSessionID) - window
	var encoded int64
	for _, c := range chunks {
		if c.SegmentSeq == ref.spoolSources[0].segmentSeq {
			encoded += int64(cap(c.Data))
		}
		c.Release()
	}
	snap.Release()
	if got := roomy.SessionUsed(faninSessionID); got != 0 {
		t.Fatalf("roomy pool leaked %d bytes", got)
	}
	estWork := max(int64(len(ref.spoolSources[0].obs))*32, 256)
	// The pool fits the sealed chunk plus its window exactly, so the window
	// is filled, leaving nothing for the spool encode; without the window
	// the query needs only retained + estWork, which also fits.
	poolLimit := retained - encoded + window
	if poolLimit < retained+estWork {
		t.Fatalf("fixture: window %d bytes too small (encoded spool %d, estWork %d)", window, encoded, estWork)
	}

	tight := limit.NewBytePool(poolLimit, poolLimit)
	snap, _, chunks, err = readFirst(tight)
	defer snap.Release()
	if err != nil {
		t.Fatalf("ReadChunks with pool %d (needs %d without read-ahead, window %d): %v", poolLimit, retained+estWork, window, err)
	}
	if len(chunks) == 0 {
		t.Fatalf("ReadChunks returned no chunks")
	}
	for _, c := range chunks {
		c.Release()
	}
	snap.Release()
	if got := tight.SessionUsed(faninSessionID); got != 0 {
		t.Fatalf("tight pool leaked %d bytes", got)
	}
}
