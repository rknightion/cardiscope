// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const testStaleNaNBits uint64 = 0x7ff0000000000002

func obsSealedCount(o *recordingHistoryObserver, reason string) uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.sealed[reason]
}

func obsDroppedCount(o *recordingHistoryObserver, reason string) uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.droppedSamp[reason]
}

func testStaleNaN() float64 {
	return math.Float64frombits(testStaleNaNBits)
}

func makeTestFloatBatch(
	sessionID string,
	receivedAt time.Time,
	labels []pipeline.LabelPair,
	samples []pipeline.FloatSample,
	exemplars ...struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	},
) *pipeline.Batch {
	b := &pipeline.Batch{
		SessionID:    sessionID,
		Protocol:     pipeline.ProtocolPRW2,
		ReceivedAt:   receivedAt,
		FloatSamples: samples,
	}
	sr := pipeline.SeriesRecord{
		Labels:      labels,
		SampleCount: uint32(len(samples)),
		SamplesOff:  0,
		SamplesLen:  uint32(len(samples)),
	}
	for _, ex := range exemplars {
		off := uint32(len(b.ExemplarLabels))
		b.ExemplarLabels = append(b.ExemplarLabels, ex.labels...)
		b.Exemplars = append(b.Exemplars, pipeline.Exemplar{
			TimestampMs: ex.ts,
			Value:       ex.val,
			LabelsOff:   off,
			LabelsLen:   uint32(len(ex.labels)),
		})
	}
	sr.ExemplarCount = uint32(len(b.Exemplars))
	sr.ExemplarsOff = 0
	sr.ExemplarsLen = uint32(len(b.Exemplars))
	b.Series = []pipeline.SeriesRecord{sr}
	return b
}

func newSessionTestIntHist(schema int32, count uint64, sum float64, custom []float64) *histogram.Histogram {
	h := &histogram.Histogram{
		CounterResetHint: histogram.NotCounterReset,
		Schema:           schema,
		ZeroThreshold:    0.001,
		ZeroCount:        1,
		Count:            count,
		Sum:              sum,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets:  []int64{2, 1},
	}
	if schema == histogram.CustomBucketsSchema {
		h.CustomValues = custom
		h.ZeroThreshold = 0
		h.ZeroCount = 0
	}
	return h
}

func newSessionTestFloatHist(schema int32, count, sum float64, custom []float64) *histogram.FloatHistogram {
	fh := &histogram.FloatHistogram{
		CounterResetHint: histogram.GaugeType,
		Schema:           schema,
		ZeroThreshold:    0.001,
		ZeroCount:        1.5,
		Count:            count,
		Sum:              sum,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets:  []float64{2.5, 3.5},
	}
	if schema == histogram.CustomBucketsSchema {
		fh.CustomValues = custom
		fh.ZeroThreshold = 0
		fh.ZeroCount = 0
	}
	return fh
}

type decodedSample struct {
	ts     int64
	st     int64
	isHist bool
	val    float64
	intH   *histogram.Histogram
	fltH   *histogram.FloatHistogram
	segSeq uint64
}

func decodeAllChunksMerged(t *testing.T, slicesIn []ChunkSlice) []decodedSample {
	t.Helper()
	var all []decodedSample
	for _, cs := range slicesIn {
		chk, err := chunkenc.FromData(cs.Encoding, cs.Data)
		if err != nil {
			t.Fatalf("chunkenc.FromData(%v): %v", cs.Encoding, err)
		}
		it := chk.Iterator(nil)
		for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
			switch vt {
			case chunkenc.ValFloat:
				ts, v := it.At()
				all = append(all, decodedSample{
					ts:     ts,
					st:     it.AtST(),
					val:    v,
					segSeq: cs.SegmentSeq,
				})
			case chunkenc.ValHistogram:
				ts, h := it.AtHistogram(nil)
				all = append(all, decodedSample{
					ts:     ts,
					st:     it.AtST(),
					isHist: true,
					intH:   h.Copy(),
					segSeq: cs.SegmentSeq,
				})
			case chunkenc.ValFloatHistogram:
				ts, fh := it.AtFloatHistogram(nil)
				all = append(all, decodedSample{
					ts:     ts,
					st:     it.AtST(),
					isHist: true,
					fltH:   fh.Copy(),
					segSeq: cs.SegmentSeq,
				})
			}
		}
		if err := it.Err(); err != nil {
			t.Fatalf("chunk iterator err: %v", err)
		}
	}
	slices.SortFunc(all, func(a, b decodedSample) int {
		if a.ts != b.ts {
			if a.ts < b.ts {
				return -1
			}
			return 1
		}
		if a.segSeq < b.segSeq {
			return -1
		}
		if a.segSeq > b.segSeq {
			return 1
		}
		return 0
	})
	var dedup []decodedSample
	for i := range all {
		if i+1 < len(all) && all[i+1].ts == all[i].ts {
			continue
		}
		dedup = append(dedup, all[i])
	}
	return dedup
}

func TestSessionStoreDisabledManager(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cfg := config.Defaults()
	cfg.HistoryRetention = 0

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager(disabled): %v", err)
	}
	defer func() { _ = mgr.Close() }()

	if mgr.Enabled() {
		t.Fatalf("Enabled() = true, want false")
	}
	sess, err := mgr.OpenSession("any-uid")
	if err != nil || sess != nil {
		t.Fatalf("OpenSession on disabled manager = (%v, %v), want (nil, nil)", sess, err)
	}
	st := mgr.SessionStatus(nil, now)
	if st.Enabled || st.StorageMode != "disabled" || st.ConfiguredRetentionSeconds != 0 || st.DiskCapBytes != 0 || st.DegradedDiskError != "" {
		t.Fatalf("SessionStatus(disabled) = %+v, unexpected fields", st)
	}
	if stats := mgr.Stats(); stats != (ManagerStats{}) {
		t.Fatalf("Stats(disabled) = %+v, want zero", stats)
	}

	// Nil SessionStore methods must all be safe no-ops.
	var nilSess *SessionStore
	if got := nilSess.Record(context.Background(), pipeline.EvaluatedBatch{}, pipeline.ForwardResult{Accepted: true}, nil); got != 0 {
		t.Fatalf("nilSess.Record = %d, want 0", got)
	}
	if err := nilSess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("nilSess.ForceSeal = %v, want nil", err)
	}
	snap, err := nilSess.Snapshot(0, now.UnixMilli())
	if err != nil {
		t.Fatalf("nilSess.Snapshot = %v, want nil", err)
	}
	if snap.EffectiveRetentionStartMs() != nil {
		t.Fatalf("nilSess snapshot EffectiveRetentionStartMs != nil")
	}
	snap.Release()
	nilSess.Purge()
	nilSess.Close()
}

func TestManagerSessionStatusNilStoreOnEnabledManager(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	dataDir := t.TempDir()
	cfg := config.Defaults()
	cfg.DataDir = dataDir
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	if !mgr.Enabled() || mgr.DegradedError() != "" {
		t.Fatalf("manager state = (enabled=%v, degraded=%q), want (true, \"\")", mgr.Enabled(), mgr.DegradedError())
	}

	// Simulate an individual OpenSession failure (e.g. obstacle file at session
	// path) while manager-wide runtime degradation remains unset.
	blockedUID := "blocked-session"
	if err := os.WriteFile(filepath.Join(dataDir, sessionsDirname, blockedUID), []byte("not-a-dir"), 0o600); err != nil {
		t.Fatalf("create blocking file: %v", err)
	}
	sess, err := mgr.OpenSession(blockedUID)
	if err == nil || sess != nil {
		t.Fatalf("OpenSession(%q) = (%v, %v), want (nil, error)", blockedUID, sess, err)
	}

	st := mgr.SessionStatus(sess, now)
	if st.Enabled || st.StorageMode != "disabled" || st.ConfiguredRetentionSeconds != 3600 || st.DiskCapBytes != 0 || st.DegradedDiskError != degradedReasonDirUnwritable {
		t.Fatalf("SessionStatus(nil) with unset manager degrade = %+v, want disabled with DegradedDiskError=%q", st, degradedReasonDirUnwritable)
	}

	// When manager-wide runtime degradation is already set, preserve its reason.
	mgr.degrade.markDegraded(degradedReasonDiskFull, "seal", now, mgr.obs, mgr.logger)
	stDegraded := mgr.SessionStatus(nil, now)
	if stDegraded.Enabled || stDegraded.StorageMode != "disabled" || stDegraded.DegradedDiskError != degradedReasonDiskFull {
		t.Fatalf("SessionStatus(nil) with manager disk_full = %+v, want DegradedDiskError=%q", stDegraded, degradedReasonDiskFull)
	}
}

func TestManagerOpenSessionUIDValidationAndDuplicates(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	badUIDs := []string{
		"",
		".",
		"..",
		"../escape",
		"a/b",
		"a\\b",
		".hidden",
		"trailing.",
		"a..b",
		"has space",
		"null\x00byte",
		"CON",
		"nul.txt",
		"COM1",
		strings.Repeat("a", maxSessionUIDLen+1),
	}
	for _, uid := range badUIDs {
		if _, err := mgr.OpenSession(uid); err == nil {
			t.Errorf("OpenSession(%q) succeeded, want error", uid)
		}
	}

	// Concurrent OpenSession for the same UID must allow exactly one winner.
	const uid = "550e8400-e29b-41d4-a716-446655440000"
	var (
		wg       sync.WaitGroup
		success  atomic.Int32
		winnerMu sync.Mutex
		winner   *SessionStore
	)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, openErr := mgr.OpenSession(uid)
			if openErr == nil {
				success.Add(1)
				winnerMu.Lock()
				winner = s
				winnerMu.Unlock()
			}
		}()
	}
	wg.Wait()
	if got := success.Load(); got != 1 {
		t.Fatalf("concurrent OpenSession(%s) winners = %d, want 1", uid, got)
	}

	// Duplicate open while active fails cleanly.
	if _, err := mgr.OpenSession(uid); !errors.Is(err, errSessionAlreadyOpen) {
		t.Fatalf("duplicate OpenSession err = %v, want %v", err, errSessionAlreadyOpen)
	}

	winner.Close()

	// Reopening after Close succeeds.
	reopened, err := mgr.OpenSession(uid)
	if err != nil {
		t.Fatalf("reopen after Close: %v", err)
	}
	reopened.Close()
}

func TestSessionStoreEndToEndFourStateIdentity(t *testing.T) {
	// Pin epochID = 1000 so we can advance time cleanly past epoch close for L1 coalescing.
	const epochID int64 = 1000
	epochStart := time.UnixMilli(epochID * config.HistoryCoalesceSpan.Milliseconds()).UTC()
	var curNow atomic.Int64
	curNow.Store(epochStart.Add(30 * time.Second).UnixNano())

	obs := newRecordingHistoryObserver()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = 2 * time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config:   cfg,
		Observer: obs,
		Now:      func() time.Time { return time.Unix(0, curNow.Load()).UTC() },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("Manager.Close: %v", err)
		}
	}()

	sess, err := mgr.OpenSession("sess-four-states")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()

	t1 := epochStart.Add(10 * time.Second).UnixMilli()
	t2 := epochStart.Add(20 * time.Second).UnixMilli()
	t3 := epochStart.Add(40 * time.Second).UnixMilli()
	t4 := epochStart.Add(50 * time.Second).UnixMilli()

	floatLabels := []pipeline.LabelPair{
		{Name: "__name__", Value: "req_total"},
		{Name: "job", Value: "api"},
	}
	histLabels := []pipeline.LabelPair{
		{Name: "__name__", Value: "req_duration_seconds"},
		{Name: "job", Value: "api"},
	}
	ex1Labels := []pipeline.LabelPair{{Name: "trace_id", Value: "t-1"}}
	ex2Labels := []pipeline.LabelPair{{Name: "trace_id", Value: "t-2"}}

	// Batch 1 (will become L0 #1).
	b1 := makeTestFloatBatch("sess-four-states", time.UnixMilli(t2), floatLabels, []pipeline.FloatSample{
		{TimestampMs: t1, StartTimestampMs: t1 - 5000, Value: 10.5},
		{TimestampMs: t2, StartTimestampMs: t1 - 5000, Value: 20.25},
	}, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: t2, val: 0.42, labels: ex1Labels})
	b1.Histograms = []pipeline.HistogramSample{
		{TimestampMs: t1, StartTimestampMs: t1 - 5000, Int: newSessionTestIntHist(2, 5, 1.25, nil)},
	}
	b1.Series = append(b1.Series, pipeline.SeriesRecord{
		Labels:         histLabels,
		HistogramCount: 1,
		HistogramsOff:  0,
		HistogramsLen:  1,
	})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b1}, pipeline.ForwardResult{Accepted: true}, []bool{true, true})

	// Verify active buffer bytes tracked > 0 while ActiveSpool is open.
	if stats := mgr.Stats(); stats.ActiveBufferBytes <= 0 || stats.DiskCapBytes <= 0 {
		t.Fatalf("Stats while active spool open = %+v, want positive ActiveBufferBytes and DiskCapBytes", stats)
	}

	assertState := func(label string, wantFloats []float64, wantFloatTS []int64, wantHistCount int, wantExTrace string, wantLatestFloat float64, wantLatestTS int64) {
		t.Helper()
		snap, snapErr := sess.Snapshot(t1-1000, t4+1000)
		if snapErr != nil {
			t.Fatalf("%s: Snapshot: %v", label, snapErr)
		}
		defer snap.Release()

		mem := limit.NewBytePool(8<<20, 4<<20)
		names, err := snap.MetricNames(context.Background(), nil, mem, "sess-four-states")
		if err != nil {
			t.Fatalf("%s: MetricNames: %v", label, err)
		}
		wantNames := []string{"req_duration_seconds", "req_total"}
		if !slices.Equal(names, wantNames) {
			t.Fatalf("%s: MetricNames = %v, want %v", label, names, wantNames)
		}
		if mem.GlobalUsed() != 0 {
			t.Fatalf("%s: BytePool leaked %d after MetricNames", label, mem.GlobalUsed())
		}

		var gotRefs = make(map[string]ChunkRef)
		var gotHeaders = make(map[string]SeriesHeader)
		err = snap.ScanSeries(context.Background(), ScanRequest{
			Mem:       mem,
			SessionID: "sess-four-states",
		}, func(hdr SeriesHeader, ref ChunkRef) error {
			gotHeaders[hdr.Metric] = hdr
			gotRefs[hdr.Metric] = ref
			return nil
		})
		if err != nil {
			t.Fatalf("%s: ScanSeries: %v", label, err)
		}
		if mem.GlobalUsed() != 0 {
			t.Fatalf("%s: BytePool leaked %d after ScanSeries", label, mem.GlobalUsed())
		}

		// Verify float series chunks & latest payload.
		fHdr, ok := gotHeaders["req_total"]
		if !ok {
			t.Fatalf("%s: missing req_total header", label)
		}
		if fHdr.LatestExemplar == nil || len(fHdr.LatestExemplar.Labels) != 1 || fHdr.LatestExemplar.Labels[0].Value != wantExTrace {
			t.Fatalf("%s: req_total LatestExemplar = %+v, want trace_id=%s", label, fHdr.LatestExemplar, wantExTrace)
		}

		chunks, err := snap.ReadChunks(context.Background(), gotRefs["req_total"], mem, "sess-four-states")
		if err != nil {
			t.Fatalf("%s: ReadChunks(req_total): %v", label, err)
		}
		decoded := decodeAllChunksMerged(t, chunks)
		for _, c := range chunks {
			c.Release()
		}
		if mem.GlobalUsed() != 0 {
			t.Fatalf("%s: BytePool leaked %d after ReadChunks release", label, mem.GlobalUsed())
		}
		if len(decoded) != len(wantFloats) {
			t.Fatalf("%s: decoded float count = %d, want %d", label, len(decoded), len(wantFloats))
		}
		for i, wantV := range wantFloats {
			if decoded[i].ts != wantFloatTS[i] || math.Float64bits(decoded[i].val) != math.Float64bits(wantV) {
				t.Fatalf("%s: sample[%d] = (%d, %v), want (%d, %v)", label, i, decoded[i].ts, decoded[i].val, wantFloatTS[i], wantV)
			}
			if decoded[i].st != t1-5000 {
				t.Fatalf("%s: sample[%d] startTS = %d, want %d", label, i, decoded[i].st, t1-5000)
			}
		}

		lp, err := snap.ReadLatestPayload(context.Background(), gotRefs["req_total"], t1-1000, t4+1000)
		if err != nil {
			t.Fatalf("%s: ReadLatestPayload(req_total): %v", label, err)
		}
		if !lp.HasValue || lp.IsHistogram || lp.TimestampMs != wantLatestTS || math.Float64bits(lp.FloatValue) != math.Float64bits(wantLatestFloat) {
			t.Fatalf("%s: ReadLatestPayload(req_total) = %+v, want (%d, %v)", label, lp, wantLatestTS, wantLatestFloat)
		}
		if lp.LatestExemplar == nil || lp.LatestExemplar.Labels[0].Value != wantExTrace {
			t.Fatalf("%s: ReadLatestPayload LatestExemplar = %+v, want %s", label, lp.LatestExemplar, wantExTrace)
		}

		// Verify histogram series chunks.
		hChunks, err := snap.ReadChunks(context.Background(), gotRefs["req_duration_seconds"], mem, "sess-four-states")
		if err != nil {
			t.Fatalf("%s: ReadChunks(hist): %v", label, err)
		}
		hDecoded := decodeAllChunksMerged(t, hChunks)
		for _, c := range hChunks {
			c.Release()
		}
		if len(hDecoded) != wantHistCount {
			t.Fatalf("%s: decoded hist count = %d, want %d", label, len(hDecoded), wantHistCount)
		}
		hLP, err := snap.ReadLatestPayload(context.Background(), gotRefs["req_duration_seconds"], t1-1000, t4+1000)
		if err != nil {
			t.Fatalf("%s: ReadLatestPayload(hist): %v", label, err)
		}
		if !hLP.HasValue || !hLP.IsHistogram || hLP.Histogram == nil {
			t.Fatalf("%s: ReadLatestPayload(hist) = %+v, want integer histogram", label, hLP)
		}
	}

	// State 1: Live ActiveSpool.
	assertState("active_spool", []float64{10.5, 20.25}, []int64{t1, t2}, 1, "t-1", 20.25, t2)

	// State 2: Pending closed spool (rotate manually under metaMu without waking worker yet,
	// pinning pe.sealing = true transiently so we deterministically snapshot pendingSpools).
	sess.metaMu.Lock()
	if _, err := sess.rotateActiveSpoolLocked("age"); err != nil {
		sess.metaMu.Unlock()
		t.Fatalf("rotateActiveSpoolLocked: %v", err)
	}
	if len(sess.pendingSpools) != 1 {
		sess.metaMu.Unlock()
		t.Fatalf("pendingSpools len = %d, want 1", len(sess.pendingSpools))
	}
	sess.pendingSpools[0].sealing = true
	sess.metaMu.Unlock()

	assertState("pending_spool", []float64{10.5, 20.25}, []int64{t1, t2}, 1, "t-1", 20.25, t2)

	// Unpin pending spool and seal into L0 #1 via ForceSeal.
	sess.metaMu.Lock()
	sess.pendingSpools[0].sealing = false
	sess.metaMu.Unlock()
	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal #1: %v", err)
	}

	// State 3: Sealed L0 #1.
	assertState("sealed_L0_1", []float64{10.5, 20.25}, []int64{t1, t2}, 1, "t-1", 20.25, t2)

	// Record Batch 2 in the SAME epoch (will become L0 #2) and seal it.
	curNow.Store(epochStart.Add(60 * time.Second).UnixNano())
	b2 := makeTestFloatBatch("sess-four-states", time.UnixMilli(t4), floatLabels, []pipeline.FloatSample{
		{TimestampMs: t3, StartTimestampMs: t1 - 5000, Value: 30.75},
		{TimestampMs: t4, StartTimestampMs: t1 - 5000, Value: 40.0},
	}, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: t4, val: 0.99, labels: ex2Labels})
	b2.Histograms = []pipeline.HistogramSample{
		{TimestampMs: t3, StartTimestampMs: t1 - 5000, Int: newSessionTestIntHist(2, 9, 3.5, nil)},
	}
	b2.Series = append(b2.Series, pipeline.SeriesRecord{
		Labels:         histLabels,
		HistogramCount: 1,
		HistogramsOff:  0,
		HistogramsLen:  1,
	})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b2}, pipeline.ForwardResult{Accepted: true}, []bool{true, true})

	// Mixed state: L0 #1 + live ActiveSpool #2 simultaneously.
	assertState("L0_plus_active", []float64{10.5, 20.25, 30.75, 40.0}, []int64{t1, t2, t3, t4}, 2, "t-2", 40.0, t4)

	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal #2: %v", err)
	}
	if st := mgr.SessionStatus(sess, time.Unix(0, curNow.Load())); st.SegmentCount != 2 {
		t.Fatalf("SegmentCount after 2 seals = %d, want 2", st.SegmentCount)
	}

	// State 3b: Two L0 segments.
	assertState("two_L0_segments", []float64{10.5, 20.25, 30.75, 40.0}, []int64{t1, t2, t3, t4}, 2, "t-2", 40.0, t4)

	// State 4: Advance clock past epoch close ((epochID+1)*15m + 30s) and trigger coalescing into L1.
	curNow.Store(time.UnixMilli(epochCloseTimeMs(epochID) + 5_000).UnixNano())
	mgr.notifyWorkers()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		sess.metaMu.RLock()
		isL1 := len(sess.sealedSegments) == 1 && sess.sealedSegments[0].level == segmentLevelL1
		sess.metaMu.RUnlock()
		if isL1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	sess.metaMu.RLock()
	segCount := len(sess.sealedSegments)
	var level uint8
	if segCount == 1 {
		level = sess.sealedSegments[0].level
	}
	sess.metaMu.RUnlock()
	if segCount != 1 || level != segmentLevelL1 {
		t.Fatalf("expected 1 coalesced L1 segment, got count=%d level=%d", segCount, level)
	}
	if got := obsSealedCount(obs, "coalesce"); got != 1 {
		t.Fatalf("ObserveSegmentSealed(coalesce) = %d, want 1", got)
	}

	assertState("coalesced_L1", []float64{10.5, 20.25, 30.75, 40.0}, []int64{t1, t2, t3, t4}, 2, "t-2", 40.0, t4)
}

func TestSessionStoreEdgeCaseSemantics(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	obs := newRecordingHistoryObserver()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config:   cfg,
		Observer: obs,
		Now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	sess, err := mgr.OpenSession("sess-edge")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()

	// 1. Retryable downstream rejection skips recording completely.
	retryBatch := makeTestFloatBatch("sess-edge", now, []pipeline.LabelPair{
		{Name: "__name__", Value: "skipped_retry"},
	}, []pipeline.FloatSample{{TimestampMs: nowMs, Value: 1}})
	if d := sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: retryBatch}, pipeline.ForwardResult{Accepted: false, Retryable: true}, []bool{true}); d != 0 {
		t.Fatalf("retryable Record dropped = %d, want 0", d)
	}

	// 2. Unadmitted series increments overflow drop and is skipped.
	overflowBatch := makeTestFloatBatch("sess-edge", now, []pipeline.LabelPair{
		{Name: "__name__", Value: "skipped_overflow"},
	}, []pipeline.FloatSample{{TimestampMs: nowMs, Value: 1}, {TimestampMs: nowMs + 1, Value: 2}})
	if d := sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: overflowBatch}, pipeline.ForwardResult{Accepted: true}, []bool{false}); d != 0 {
		t.Fatalf("overflow Record droppedOOW = %d, want 0", d)
	}
	if got := obsDroppedCount(obs, "overflow"); got != 2 {
		t.Fatalf("ObserveSamplesDropped(overflow) = %d, want 2", got)
	}

	// 3. OOO window (<= 30m accepted, > 30m dropped), future skew (<= 10m accepted, > 10m dropped),
	// zero timestamp substitution, NaN/+Inf/-Inf/-0.0/StaleNaN.
	negZero := math.Copysign(0, -1)
	nanVal := math.NaN()
	posInf := math.Inf(1)
	negInf := math.Inf(-1)
	stale := testStaleNaN()

	specialLabels := []pipeline.LabelPair{{Name: "__name__", Value: "special_floats"}}
	specialBatch := makeTestFloatBatch("sess-edge", now, specialLabels, []pipeline.FloatSample{
		{TimestampMs: nowMs - 31*60_000, Value: 999}, // out_of_window
		{TimestampMs: nowMs - 29*60_000, Value: negZero},
		{TimestampMs: nowMs - 20_000, Value: nanVal},
		{TimestampMs: nowMs - 15_000, Value: posInf},
		{TimestampMs: nowMs - 10_000, Value: negInf},
		{TimestampMs: 0, Value: 77.0}, // substituted with batch.ReceivedAt == nowMs
		{TimestampMs: nowMs + 9*60_000, Value: stale},
		{TimestampMs: nowMs + 11*60_000, Value: 888}, // future_skew
	}, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: nowMs + 15*60_000, val: 9.9, labels: []pipeline.LabelPair{{Name: "trace", Value: "future-bad"}}})

	dropped := sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: specialBatch}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if dropped != 3 {
		t.Fatalf("specialBatch droppedOOW = %d, want 3 (1 ooo + 1 future sample + 1 future exemplar)", dropped)
	}
	if obsDroppedCount(obs, "out_of_window") != 1 || obsDroppedCount(obs, "future_skew") != 2 {
		t.Fatalf("drops: ooo=%d future=%d, want 1, 2", obsDroppedCount(obs, "out_of_window"), obsDroppedCount(obs, "future_skew"))
	}

	// 4. Native histograms: exponential schema -4..8, custom -53, StaleNaN Sum, float histogram, zero-ts substitution.
	histLabels := []pipeline.LabelPair{{Name: "__name__", Value: "native_hist"}}
	histBatch := &pipeline.Batch{
		SessionID:  "sess-edge",
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series: []pipeline.SeriesRecord{{
			Labels:         histLabels,
			HistogramCount: 4,
			HistogramsOff:  0,
			HistogramsLen:  4,
		}},
		Histograms: []pipeline.HistogramSample{
			{TimestampMs: nowMs - 40_000, StartTimestampMs: nowMs - 50_000, Int: newSessionTestIntHist(-4, 4, 2.0, nil)},
			{TimestampMs: nowMs - 30_000, StartTimestampMs: nowMs - 50_000, Int: newSessionTestIntHist(8, 6, 3.0, nil)},
			{TimestampMs: nowMs - 20_000, Int: newSessionTestIntHist(histogram.CustomBucketsSchema, 3, 1.5, []float64{0.1, 0.5, 1.0})},
			{TimestampMs: 0, Float: newSessionTestFloatHist(2, 5.0, stale, nil)},
		},
	}
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: histBatch}, pipeline.ForwardResult{Accepted: true}, []bool{true})

	// 5. Exemplar-only PRW 2.0 batch with TimestampMs == 0 (substituted with ReceivedAt).
	exOnlyLabels := []pipeline.LabelPair{{Name: "__name__", Value: "exemplar_only"}}
	exOnlyBatch := makeTestFloatBatch("sess-edge", now, exOnlyLabels, nil, struct {
		ts     int64
		val    float64
		labels []pipeline.LabelPair
	}{ts: 0, val: 1.23, labels: []pipeline.LabelPair{{Name: "span", Value: "abc"}}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: exOnlyBatch}, pipeline.ForwardResult{Accepted: true}, []bool{true})

	// 6. Duplicate timestamp LWW: float-vs-histogram within spool AND across segments.
	lwwLabels := []pipeline.LabelPair{{Name: "__name__", Value: "lww_mixed"}}
	lwwTS1 := nowMs - 5_000
	lwwTS2 := nowMs - 4_000
	lwwB1 := &pipeline.Batch{
		SessionID:  "sess-edge",
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series: []pipeline.SeriesRecord{{
			Labels:         lwwLabels,
			SampleCount:    1,
			SamplesOff:     0,
			SamplesLen:     1,
			HistogramCount: 1,
			HistogramsOff:  0,
			HistogramsLen:  1,
		}},
		// In spool appendBatch, floats write before histograms for the same SeriesWrite,
		// so histogram wins at lwwTS1 within spool!
		FloatSamples: []pipeline.FloatSample{{TimestampMs: lwwTS1, Value: 11.0}},
		Histograms:   []pipeline.HistogramSample{{TimestampMs: lwwTS1, Int: newSessionTestIntHist(1, 7, 7.0, nil)}},
	}
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: lwwB1}, pipeline.ForwardResult{Accepted: true}, []bool{true})

	// Seal segment 1.
	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal 1: %v", err)
	}

	// Segment 2: write a float at lwwTS1 (must beat segment 1's histogram via higher segmentSeq!)
	// and write a histogram at lwwTS2 after a float in another batch.
	lwwB2 := makeTestFloatBatch("sess-edge", now, lwwLabels, []pipeline.FloatSample{
		{TimestampMs: lwwTS1, Value: 99.5},
		{TimestampMs: lwwTS2, Value: 1.0},
	})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: lwwB2}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	lwwB3 := &pipeline.Batch{
		SessionID:  "sess-edge",
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series: []pipeline.SeriesRecord{{
			Labels:         lwwLabels,
			HistogramCount: 1,
			HistogramsOff:  0,
			HistogramsLen:  1,
		}},
		Histograms: []pipeline.HistogramSample{{TimestampMs: lwwTS2, Int: newSessionTestIntHist(1, 12, 12.0, nil)}},
	}
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: lwwB3}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal 2: %v", err)
	}

	snap, err := sess.Snapshot(nowMs-35*60_000, nowMs+15*60_000)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Release()

	mem := limit.NewBytePool(8<<20, 4<<20)
	names, err := snap.MetricNames(context.Background(), nil, mem, "sess-edge")
	if err != nil {
		t.Fatalf("MetricNames: %v", err)
	}
	wantNames := []string{"exemplar_only", "lww_mixed", "native_hist", "special_floats"}
	if !slices.Equal(names, wantNames) {
		t.Fatalf("MetricNames = %v, want %v", names, wantNames)
	}

	refs := make(map[string]ChunkRef)
	hdrs := make(map[string]SeriesHeader)
	err = snap.ScanSeries(context.Background(), ScanRequest{Mem: mem, SessionID: "sess-edge"}, func(h SeriesHeader, r ChunkRef) error {
		hdrs[h.Metric] = h
		refs[h.Metric] = r
		return nil
	})
	if err != nil {
		t.Fatalf("ScanSeries: %v", err)
	}

	// Verify special_floats bit-exact values and rejected future exemplar.
	if hdrs["special_floats"].LatestExemplar != nil {
		t.Fatalf("future-skew exemplar was not dropped: %+v", hdrs["special_floats"].LatestExemplar)
	}
	spChunks, err := snap.ReadChunks(context.Background(), refs["special_floats"], mem, "sess-edge")
	if err != nil {
		t.Fatalf("ReadChunks(special_floats): %v", err)
	}
	spDec := decodeAllChunksMerged(t, spChunks)
	for _, c := range spChunks {
		c.Release()
	}
	if len(spDec) != 6 {
		t.Fatalf("special_floats count = %d, want 6", len(spDec))
	}
	if math.Float64bits(spDec[0].val) != math.Float64bits(negZero) {
		t.Fatalf("-0.0 not preserved bit-exact: 0x%x", math.Float64bits(spDec[0].val))
	}
	if !math.IsNaN(spDec[1].val) || math.Float64bits(spDec[1].val) == testStaleNaNBits {
		t.Fatalf("ordinary NaN not preserved: %v (0x%x)", spDec[1].val, math.Float64bits(spDec[1].val))
	}
	if !math.IsInf(spDec[2].val, 1) || !math.IsInf(spDec[3].val, -1) {
		t.Fatalf("+Inf/-Inf not preserved: %v, %v", spDec[2].val, spDec[3].val)
	}
	if spDec[4].ts != nowMs || spDec[4].val != 77.0 {
		t.Fatalf("zero-ts substitution failed: got (%d, %v), want (%d, 77.0)", spDec[4].ts, spDec[4].val, nowMs)
	}
	if math.Float64bits(spDec[5].val) != testStaleNaNBits {
		t.Fatalf("float StaleNaN not preserved bit-exact: 0x%x", math.Float64bits(spDec[5].val))
	}

	// Verify native_hist schemas -4, 8, -53, and float StaleNaN histogram.
	hChunks, err := snap.ReadChunks(context.Background(), refs["native_hist"], mem, "sess-edge")
	if err != nil {
		t.Fatalf("ReadChunks(native_hist): %v", err)
	}
	hDec := decodeAllChunksMerged(t, hChunks)
	for _, c := range hChunks {
		c.Release()
	}
	if len(hDec) != 4 {
		t.Fatalf("native_hist count = %d, want 4", len(hDec))
	}
	if hDec[0].intH == nil || hDec[0].intH.Schema != -4 || hDec[0].st != nowMs-50_000 {
		t.Fatalf("hist[0] mismatch: %+v", hDec[0])
	}
	if hDec[1].intH == nil || hDec[1].intH.Schema != 8 {
		t.Fatalf("hist[1] mismatch: %+v", hDec[1])
	}
	if hDec[2].intH == nil || hDec[2].intH.Schema != histogram.CustomBucketsSchema || !slices.Equal(hDec[2].intH.CustomValues, []float64{0.1, 0.5, 1.0}) {
		t.Fatalf("hist[2] custom -53 mismatch: %+v", hDec[2])
	}
	if hDec[3].fltH == nil || hDec[3].ts != nowMs || math.Float64bits(hDec[3].fltH.Sum) != testStaleNaNBits {
		t.Fatalf("hist[3] float StaleNaN / zero-ts mismatch: %+v", hDec[3])
	}

	// Verify exemplar-only series has no chunks and valid exemplar at nowMs.
	exChunks, err := snap.ReadChunks(context.Background(), refs["exemplar_only"], mem, "sess-edge")
	if err != nil || len(exChunks) != 0 {
		t.Fatalf("ReadChunks(exemplar_only) = (%d, %v), want (0, nil)", len(exChunks), err)
	}
	exLP, err := snap.ReadLatestPayload(context.Background(), refs["exemplar_only"], nowMs-10_000, nowMs+10_000)
	if err != nil {
		t.Fatalf("ReadLatestPayload(exemplar_only): %v", err)
	}
	if exLP.HasValue || exLP.LatestExemplar == nil || exLP.LatestExemplar.TimestampMs != nowMs || exLP.LatestExemplar.Value != 1.23 {
		t.Fatalf("ReadLatestPayload(exemplar_only) = %+v, unexpected", exLP)
	}

	// Verify LWW mixed float-vs-histogram ties across segments and within spool.
	lwwChunks, err := snap.ReadChunks(context.Background(), refs["lww_mixed"], mem, "sess-edge")
	if err != nil {
		t.Fatalf("ReadChunks(lww_mixed): %v", err)
	}
	lwwDec := decodeAllChunksMerged(t, lwwChunks)
	for _, c := range lwwChunks {
		c.Release()
	}
	if len(lwwDec) != 2 {
		t.Fatalf("lww_mixed count = %d, want 2", len(lwwDec))
	}
	if lwwDec[0].isHist || lwwDec[0].ts != lwwTS1 || lwwDec[0].val != 99.5 {
		t.Fatalf("lww[0] = %+v, want float 99.5 winning over older segment histogram", lwwDec[0])
	}
	if !lwwDec[1].isHist || lwwDec[1].ts != lwwTS2 || lwwDec[1].intH == nil || lwwDec[1].intH.Count != 12 {
		t.Fatalf("lww[1] = %+v, want histogram count=12 winning over earlier float in same spool", lwwDec[1])
	}
	lwwLP, err := snap.ReadLatestPayload(context.Background(), refs["lww_mixed"], nowMs-10_000, lwwTS1)
	if err != nil {
		t.Fatalf("ReadLatestPayload(lww_mixed at lwwTS1): %v", err)
	}
	if !lwwLP.HasValue || lwwLP.IsHistogram || lwwLP.FloatValue != 99.5 {
		t.Fatalf("ReadLatestPayload(lww_mixed at lwwTS1) = %+v, want float 99.5", lwwLP)
	}
}

func TestSessionStoreSeriesCapAndSealBackpressure(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	obs := newRecordingHistoryObserver()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20 // <= 128 MiB => maxPending == 1
	cfg.MaxSeriesPerSession = 10       // spool perSessionCap = 20
	cfg.MaxSeriesGlobal = 20           // spool globalCap = 40
	cfg.MaxSessions = 1

	mgr, err := NewManager(ManagerOptions{
		Config:   cfg,
		Observer: obs,
		Now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	sess, err := mgr.OpenSession("sess-caps")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()

	// Flood 25 distinct [sample, StaleNaN] series -> first 20 admitted, last 5 dropped (10 samples) with series_cap.
	batch := &pipeline.Batch{
		SessionID:  "sess-caps",
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
	}
	admitted := make([]bool, 25)
	for i := range 25 {
		off := uint32(len(batch.FloatSamples))
		batch.FloatSamples = append(batch.FloatSamples,
			pipeline.FloatSample{TimestampMs: nowMs, Value: float64(i)},
			pipeline.FloatSample{TimestampMs: nowMs + 1, Value: testStaleNaN()},
		)
		batch.Series = append(batch.Series, pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "flood_metric"},
				{Name: "id", Value: fmt.Sprintf("s-%03d", i)},
			},
			SampleCount: 2,
			SamplesOff:  off,
			SamplesLen:  2,
		})
		admitted[i] = true
	}
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: batch}, pipeline.ForwardResult{Accepted: true}, admitted)

	if got := obsDroppedCount(obs, "series_cap"); got != 10 {
		t.Fatalf("ObserveSamplesDropped(series_cap) = %d, want 10 (5 series x 2 samples)", got)
	}
	// Verify series_cap did NOT trigger early rotation.
	sess.metaMu.RLock()
	pendingCount := len(sess.pendingSpools)
	sess.metaMu.RUnlock()
	if pendingCount != 0 {
		t.Fatalf("series_cap triggered early rotation: pendingSpools = %d, want 0", pendingCount)
	}

	// Test seal_backpressure: fill pendingSpools to maxPending (1) with sealing=true
	// and age the active spool so rotation is required -> Record drops immediately without blocking.
	sess.metaMu.Lock()
	if _, err := sess.rotateActiveSpoolLocked("age"); err != nil {
		sess.metaMu.Unlock()
		t.Fatalf("rotateActiveSpoolLocked: %v", err)
	}
	sess.pendingSpools[0].sealing = true
	sess.metaMu.Unlock()

	// Write one batch to open a fresh ActiveSpool, then age it past rotateInterval.
	bOne := makeTestFloatBatch("sess-caps", now, []pipeline.LabelPair{{Name: "__name__", Value: "bp_metric"}}, []pipeline.FloatSample{{TimestampMs: nowMs, Value: 1}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: bOne}, pipeline.ForwardResult{Accepted: true}, []bool{true})

	sess.metaMu.Lock()
	sess.activeSpool.createdAt = now.Add(-10 * time.Minute)
	sess.metaMu.Unlock()

	start := time.Now()
	bBP := makeTestFloatBatch("sess-caps", now, []pipeline.LabelPair{{Name: "__name__", Value: "bp_dropped"}}, []pipeline.FloatSample{{TimestampMs: nowMs, Value: 2}, {TimestampMs: nowMs + 1, Value: 3}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: bBP}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Record blocked on seal_backpressure for %v", elapsed)
	}
	if got := obsDroppedCount(obs, "seal_backpressure"); got != 2 {
		t.Fatalf("ObserveSamplesDropped(seal_backpressure) = %d, want 2", got)
	}

	// Unpin pending spool so Close/ForceSeal drains cleanly.
	sess.metaMu.Lock()
	sess.pendingSpools[0].sealing = false
	sess.metaMu.Unlock()
}

func TestReadSnapshotCanonicalOrderingMatchersAndBytePool(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	sess, err := mgr.OpenSession("sess-order")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()

	// Include label names sorting BEFORE '_' (ASCII 95): "0", "A", "Zone" plus UTF-8 names/values.
	seriesDefs := [][]pipeline.LabelPair{
		{{Name: "Zone", Value: "eu"}, {Name: "__name__", Value: "m_beta"}, {Name: "env", Value: "prod"}},
		{{Name: "0", Value: "zero"}, {Name: "__name__", Value: "m_alpha"}, {Name: "env", Value: "prod"}, {Name: "job", Value: "api"}},
		{{Name: "A", Value: "upper"}, {Name: "__name__", Value: "m_alpha"}, {Name: "env", Value: "staging"}, {Name: "job", Value: "web"}},
		{{Name: "__name__", Value: "http.req/s"}, {Name: "résumé", Value: "αβγ"}},
		{{Name: "__name__", Value: "m_alpha"}}, // missing env & job (tests empty-matching != and ="")
	}

	// Split across sealed segment 1 and live ActiveSpool to test cross-source merge ordering.
	for idx, ls := range seriesDefs {
		b := makeTestFloatBatch("sess-order", now, ls, []pipeline.FloatSample{{TimestampMs: nowMs - int64(10-idx)*1000, Value: float64(idx + 1)}})
		sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, []bool{true})
		if idx == 2 {
			if err := sess.ForceSeal(context.Background()); err != nil {
				t.Fatalf("ForceSeal: %v", err)
			}
		}
	}

	snap, err := sess.Snapshot(nowMs-60_000, nowMs+60_000)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Release()

	mem := limit.NewBytePool(8<<20, 4<<20)

	// Full scan must be strictly ordered by (__name__ asc, labels.Compare asc).
	var got []SeriesHeader
	err = snap.ScanSeries(context.Background(), ScanRequest{Mem: mem, SessionID: "sess-order"}, func(h SeriesHeader, _ ChunkRef) error {
		got = append(got, h)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanSeries: %v", err)
	}
	if len(got) != len(seriesDefs) {
		t.Fatalf("ScanSeries len = %d, want %d", len(got), len(seriesDefs))
	}
	for i := 1; i < len(got); i++ {
		prev, cur := got[i-1], got[i]
		if prev.Metric > cur.Metric || (prev.Metric == cur.Metric && compareLabelPairs(prev.Labels, cur.Labels) >= 0) {
			t.Fatalf("out of canonical (__name__, labels.Compare) order at %d: prev=%v cur=%v", i, prev.Labels, cur.Labels)
		}
	}
	if got[0].Metric != "http.req/s" || got[1].Metric != "m_alpha" || got[4].Metric != "m_beta" {
		t.Fatalf("unexpected metric ordering: %v", []string{got[0].Metric, got[1].Metric, got[2].Metric, got[3].Metric, got[4].Metric})
	}

	// Cross-series conjunction must NOT return m_alpha (series 1 has job=api,env=prod; series 2 has job=web,env=staging).
	mJobAPI, _ := NewMatcher(MatchEqual, "job", "api")
	mEnvStaging, _ := NewMatcher(MatchEqual, "env", "staging")
	conjNames, err := snap.MetricNames(context.Background(), []Matcher{mJobAPI, mEnvStaging}, mem, "sess-order")
	if err != nil {
		t.Fatalf("MetricNames(conjunction): %v", err)
	}
	if len(conjNames) != 0 {
		t.Fatalf("MetricNames(job=api,env=staging) = %v, want empty (no single series matches both)", conjNames)
	}

	// Empty-value negative matcher env!="prod" must match series without env label too!
	mEnvNotProd, _ := NewMatcher(MatchNotEqual, "env", "prod")
	var notProdMetrics []string
	err = snap.ScanSeries(context.Background(), ScanRequest{
		Matchers:  []Matcher{mEnvNotProd},
		Mem:       mem,
		SessionID: "sess-order",
	}, func(h SeriesHeader, _ ChunkRef) error {
		notProdMetrics = append(notProdMetrics, h.Metric)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanSeries(env!=prod): %v", err)
	}
	// Expect: http.req/s, m_alpha(staging), m_alpha(no env) = 3 series.
	if len(notProdMetrics) != 3 {
		t.Fatalf("ScanSeries(env!=prod) got %d series (%v), want 3", len(notProdMetrics), notProdMetrics)
	}

	// Regexp matcher on UTF-8 label value.
	mUTF8, err := NewMatcher(MatchRegexp, "résumé", "α.*γ")
	if err != nil {
		t.Fatalf("NewMatcher: %v", err)
	}
	utf8Names, err := snap.MetricNames(context.Background(), []Matcher{mUTF8}, mem, "sess-order")
	if err != nil {
		t.Fatalf("MetricNames(utf8): %v", err)
	}
	if !slices.Equal(utf8Names, []string{"http.req/s"}) {
		t.Fatalf("MetricNames(utf8) = %v, want [http.req/s]", utf8Names)
	}

	// Verify BytePool exhaustion fails cleanly with zero leaked bytes.
	tinyPool := limit.NewBytePool(32, 32)
	if _, err := snap.MetricNames(context.Background(), nil, tinyPool, "sess-order"); !errors.Is(err, limit.ErrPoolLimitExceeded) && !errors.Is(err, limit.ErrPoolExhausted) {
		t.Fatalf("MetricNames with tiny BytePool err = %v, want pool limit error", err)
	}
	if tinyPool.GlobalUsed() != 0 {
		t.Fatalf("tinyPool leaked %d bytes on MetricNames error", tinyPool.GlobalUsed())
	}
	if err := snap.ScanSeries(context.Background(), ScanRequest{Mem: tinyPool, SessionID: "sess-order"}, func(SeriesHeader, ChunkRef) error { return nil }); !errors.Is(err, limit.ErrPoolLimitExceeded) && !errors.Is(err, limit.ErrPoolExhausted) {
		t.Fatalf("ScanSeries with tiny BytePool err = %v, want pool limit error", err)
	}
	if tinyPool.GlobalUsed() != 0 {
		t.Fatalf("tinyPool leaked %d bytes on ScanSeries error", tinyPool.GlobalUsed())
	}

	// Query range completely before effective_retention_start_ms returns empty cleanly.
	oldSnap, err := sess.Snapshot(nowMs-5*60*60_000, nowMs-4*60*60_000)
	if err != nil {
		t.Fatalf("oldSnap: %v", err)
	}
	defer oldSnap.Release()
	if oldSnap.EffectiveRetentionStartMs() == nil {
		t.Fatalf("oldSnap EffectiveRetentionStartMs = nil, want non-nil")
	}
	oldNames, err := oldSnap.MetricNames(context.Background(), nil, mem, "sess-order")
	if err != nil || len(oldNames) != 0 {
		t.Fatalf("oldSnap MetricNames = (%v, %v), want empty", oldNames, err)
	}
	if mem.GlobalUsed() != 0 {
		t.Fatalf("mem leaked %d bytes", mem.GlobalUsed())
	}
}

func TestReadSnapshotCorruptCSGSkippedCleanly(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	obs := newRecordingHistoryObserver()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config:   cfg,
		Observer: obs,
		Now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	sess, err := mgr.OpenSession("sess-corrupt")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()

	// Segment 1 (will be corrupted on disk).
	b1 := makeTestFloatBatch("sess-corrupt", now, []pipeline.LabelPair{{Name: "__name__", Value: "bad_metric"}}, []pipeline.FloatSample{{TimestampMs: nowMs - 20_000, Value: 1}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b1}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal 1: %v", err)
	}

	// Segment 2 (remains healthy).
	b2 := makeTestFloatBatch("sess-corrupt", now, []pipeline.LabelPair{{Name: "__name__", Value: "good_metric"}}, []pipeline.FloatSample{{TimestampMs: nowMs - 10_000, Value: 42}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b2}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal 2: %v", err)
	}

	// Flip bytes inside segment 1's TOC section on disk.
	sess.metaMu.RLock()
	corruptRelPath := sess.sealedSegments[0].relPath
	tocOff := int64(sess.sealedSegments[0].envelope.tocOff)
	sess.metaMu.RUnlock()

	f, err := mgr.root.OpenFile(corruptRelPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open segment to corrupt: %v", err)
	}
	var b [4]byte
	if _, err := f.ReadAt(b[:], tocOff); err != nil {
		_ = f.Close()
		t.Fatalf("ReadAt toc: %v", err)
	}
	b[0] ^= 0xff
	b[1] ^= 0xff
	if _, err := f.WriteAt(b[:], tocOff); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt toc: %v", err)
	}
	_ = f.Close()

	snap, err := sess.Snapshot(nowMs-60_000, nowMs+60_000)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Release()

	mem := limit.NewBytePool(8<<20, 4<<20)
	names, err := snap.MetricNames(context.Background(), nil, mem, "sess-corrupt")
	if err != nil {
		t.Fatalf("MetricNames with corrupt segment: %v", err)
	}
	if !slices.Equal(names, []string{"good_metric"}) {
		t.Fatalf("MetricNames = %v, want [good_metric]", names)
	}

	var gotMetrics []string
	var goodRef ChunkRef
	err = snap.ScanSeries(context.Background(), ScanRequest{Mem: mem, SessionID: "sess-corrupt"}, func(h SeriesHeader, r ChunkRef) error {
		gotMetrics = append(gotMetrics, h.Metric)
		goodRef = r
		return nil
	})
	if err != nil {
		t.Fatalf("ScanSeries with corrupt segment: %v", err)
	}
	if !slices.Equal(gotMetrics, []string{"good_metric"}) {
		t.Fatalf("ScanSeries metrics = %v, want [good_metric]", gotMetrics)
	}

	lp, err := snap.ReadLatestPayload(context.Background(), goodRef, nowMs-60_000, nowMs+60_000)
	if err != nil || !lp.HasValue || lp.FloatValue != 42 {
		t.Fatalf("ReadLatestPayload(good_metric) = (%+v, %v), want 42", lp, err)
	}

	if got := obs.diskErrorCount("read"); got != 1 {
		t.Fatalf("ObserveDiskError(read) = %d, want 1", got)
	}
	if warns := snap.Warnings(); !slices.Equal(warns, []string{corruptSegmentWarning}) {
		t.Fatalf("Warnings = %v, want [%q]", warns, corruptSegmentWarning)
	}
}

func TestSessionStorePurgeMidSealAndCloseWithPinnedSnapshot(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	sess, err := mgr.OpenSession("sess-purge-close")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}

	// Write enough data and seal, then simulate disk eviction watermark & degraded backoff.
	b1 := makeTestFloatBatch("sess-purge-close", now, []pipeline.LabelPair{{Name: "__name__", Value: "before_purge"}}, []pipeline.FloatSample{{TimestampMs: nowMs - 10_000, Value: 1}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b1}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}

	sess.metaMu.Lock()
	sess.diskEvictedUntilMs = nowMs - 5_000
	sess.metaMu.Unlock()
	mgr.degrade.markDegraded(degradedReasonDiskFull, "seal", now, mgr.obs, mgr.logger)

	if st := mgr.SessionStatus(sess, now); !st.TruncatedByDiskCap || st.DegradedDiskError != degradedReasonDiskFull {
		t.Fatalf("pre-purge status = %+v, want truncated + disk_full", st)
	}

	// Queue a new batch, rotate it to trigger background seal, and immediately Purge().
	b2 := makeTestFloatBatch("sess-purge-close", now, []pipeline.LabelPair{{Name: "__name__", Value: "mid_seal_purge"}}, []pipeline.FloatSample{{TimestampMs: nowMs, Value: 2}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b2}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	sess.metaMu.Lock()
	_, _ = sess.rotateActiveSpoolLocked("age")
	sess.metaMu.Unlock()
	mgr.notifyWorkers()

	sess.Purge()

	// Wait for any cancelled mid-seal worker to finish aborting and releasing its spool ref.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if sess.liveRefs.Load() == 0 && mgr.budget.SessionTotal(sess.uid) == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if refs, used := sess.liveRefs.Load(), mgr.budget.SessionTotal(sess.uid); refs != 0 || used != 0 {
		t.Fatalf("timed out waiting for purged session refs to drain: liveRefs=%d budget=%d", refs, used)
	}

	st := mgr.SessionStatus(sess, now)
	if st.TruncatedByDiskCap || st.EffectiveRetentionStartMs != nil || st.SegmentCount != 0 || st.DiskUsedBytes != 0 {
		t.Fatalf("post-purge status = %+v, want clean reset", st)
	}
	// Backoff must have been reset by Purge (backoffActive == false).
	if _, backoffActive := mgr.degrade.isDegraded(now); backoffActive {
		t.Fatalf("expected degradation backoff to reset on Purge")
	}
	// Clear degraded state via recovery probe by recording fresh data.
	b3 := makeTestFloatBatch("sess-purge-close", now, []pipeline.LabelPair{{Name: "__name__", Value: "after_purge"}}, []pipeline.FloatSample{{TimestampMs: nowMs, Value: 99}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b3}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal after purge: %v", err)
	}
	if got := mgr.DegradedError(); got != "" {
		t.Fatalf("expected recovery probe to clear DegradedError, got %q", got)
	}

	// Pin a ReadSnapshot, then Close() the session while snapshot is still held.
	snap, err := sess.Snapshot(nowMs-60_000, nowMs+60_000)
	if err != nil {
		t.Fatalf("Snapshot before Close: %v", err)
	}
	sess.Close()

	// Directory sessions/<uid> must STILL exist while snap holds liveRefs > 0.
	sessDir := path.Join(sessionsDirname, "sess-purge-close")
	if _, err := mgr.root.Stat(sessDir); err != nil {
		t.Fatalf("session dir removed prematurely while ReadSnapshot still pinned: %v", err)
	}
	if sess.liveRefs.Load() <= 0 {
		t.Fatalf("expected liveRefs > 0 while snapshot pinned")
	}

	// Pinned snapshot must still be readable cleanly after SessionStore.Close().
	names, err := snap.MetricNames(context.Background(), nil, nil, "sess-purge-close")
	if err != nil || !slices.Equal(names, []string{"after_purge"}) {
		t.Fatalf("pinned snapshot MetricNames after Close = (%v, %v), want [after_purge]", names, err)
	}

	// Releasing snapshot must drop liveRefs to 0 and immediately remove sessions/<uid>.
	snap.Release()

	if got := sess.liveRefs.Load(); got != 0 {
		t.Fatalf("liveRefs after Snapshot.Release = %d, want 0", got)
	}
	if _, err := mgr.root.Stat(sessDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("session dir still exists after Snapshot.Release: err=%v", err)
	}
	if got := mgr.budget.GlobalTotal(); got != 0 {
		t.Fatalf("diskBudget leaked %d bytes after Close + Snapshot.Release", got)
	}
}

func TestSessionStoreForceSealWaitsForSpoolRefRelease(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	// Restore removeFileInRootFn only after mgr.Close() stops all workers.
	prevRemove := removeFileInRootFn
	defer func() { removeFileInRootFn = prevRemove }()
	removeFileInRootFn = func(root *os.Root, relPath string) error {
		if strings.HasSuffix(relPath, ".s2") {
			time.Sleep(30 * time.Millisecond)
		}
		return prevRemove(root, relPath)
	}

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	sess, err := mgr.OpenSession("sess-forceseal-release")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}

	b := makeTestFloatBatch("sess-forceseal-release", now, []pipeline.LabelPair{{Name: "__name__", Value: "sealed_metric"}}, []pipeline.FloatSample{{TimestampMs: nowMs, Value: 42}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if err := sess.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal: %v", err)
	}

	snap, err := sess.Snapshot(nowMs-60_000, nowMs+60_000)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	sess.Close()

	names, err := snap.MetricNames(context.Background(), nil, nil, "sess-forceseal-release")
	if err != nil || !slices.Equal(names, []string{"sealed_metric"}) {
		snap.Release()
		t.Fatalf("pinned snapshot MetricNames = (%v, %v), want [sealed_metric]", names, err)
	}

	// ForceSeal already waited for the worker to release the replaced spool ref,
	// so Release() on the pinned snapshot must drop liveRefs to 0 synchronously.
	snap.Release()

	if got := sess.liveRefs.Load(); got != 0 {
		t.Fatalf("liveRefs after Snapshot.Release = %d, want 0", got)
	}
	sessDir := path.Join(sessionsDirname, "sess-forceseal-release")
	if _, err := mgr.root.Stat(sessDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("session dir still exists after Snapshot.Release: err=%v", err)
	}
	if got := mgr.budget.GlobalTotal(); got != 0 {
		t.Fatalf("diskBudget leaked %d bytes after Close + Snapshot.Release", got)
	}
}

func TestSessionStoreConcurrentStressRace(t *testing.T) {
	const epochID int64 = 2000
	baseTime := time.UnixMilli(epochID * config.HistoryCoalesceSpan.Milliseconds()).UTC()
	var clockNs atomic.Int64
	clockNs.Store(baseTime.Add(10 * time.Second).UnixNano())

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return time.Unix(0, clockNs.Load()).UTC() },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	const numSessions = 4
	sessions := make([]*SessionStore, numSessions)
	for i := range numSessions {
		uid := fmt.Sprintf("stress-sess-%d", i)
		s, err := mgr.OpenSession(uid)
		if err != nil {
			t.Fatalf("OpenSession(%s): %v", uid, err)
		}
		sessions[i] = s
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var (
		wg     sync.WaitGroup
		errCh  = make(chan error, 32)
		stopCh = make(chan struct{})
	)
	reportErr := func(err error) {
		if err == nil {
			return
		}
		select {
		case errCh <- err:
		default:
		}
	}

	// Writers + periodic ForceSeal across all 4 sessions.
	for sIdx, sess := range sessions {
		wg.Add(1)
		go func(idx int, s *SessionStore) {
			defer wg.Done()
			for round := range 8 {
				cur := time.Unix(0, clockNs.Load()).UTC()
				curMs := cur.UnixMilli()
				b := &pipeline.Batch{
					SessionID:  s.uid,
					Protocol:   pipeline.ProtocolPRW2,
					ReceivedAt: cur,
				}
				admitted := make([]bool, 0, 12)
				for m := range 4 {
					for k := range 3 {
						fOff := uint32(len(b.FloatSamples))
						b.FloatSamples = append(b.FloatSamples,
							pipeline.FloatSample{TimestampMs: curMs + int64(round*100+k), Value: float64(round*10 + k)},
							pipeline.FloatSample{TimestampMs: curMs + int64(round*100+k), Value: float64(round*10 + k + 1)}, // dup TS LWW
						)
						sr := pipeline.SeriesRecord{
							Labels: []pipeline.LabelPair{
								{Name: "__name__", Value: fmt.Sprintf("stress_m_%d", m)},
								{Name: "inst", Value: fmt.Sprintf("i-%d", k)},
								{Name: "sess", Value: s.uid},
							},
							SampleCount: 2,
							SamplesOff:  fOff,
							SamplesLen:  2,
						}
						if m == 0 {
							hOff := uint32(len(b.Histograms))
							b.Histograms = append(b.Histograms, pipeline.HistogramSample{
								TimestampMs: curMs + int64(round*100+k+50),
								Int:         newSessionTestIntHist(1, uint64(round+1), float64(round+1), nil),
							})
							sr.HistogramCount = 1
							sr.HistogramsOff = hOff
							sr.HistogramsLen = 1
						}
						b.Series = append(b.Series, sr)
						admitted = append(admitted, true)
					}
				}
				s.Record(ctx, pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, admitted)

				if round%2 == 1 {
					if err := s.ForceSeal(ctx); err != nil && !errors.Is(err, errSessionClosed) {
						reportErr(fmt.Errorf("ForceSeal(%s): %w", s.uid, err))
						return
					}
				}
				if idx == numSessions-1 && round == 4 {
					s.Purge()
				}
			}
		}(sIdx, sess)
	}

	// Concurrent query readers across all sessions.
	var readerWG sync.WaitGroup
	queryPool := limit.NewBytePool(16<<20, 8<<20)
	for _, sess := range sessions {
		readerWG.Add(1)
		go func(s *SessionStore) {
			defer readerWG.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				curMs := time.Unix(0, clockNs.Load()).UnixMilli()
				snap, err := s.Snapshot(curMs-60*60_000, curMs+60*60_000)
				if err != nil {
					if errors.Is(err, errSessionClosed) {
						return
					}
					reportErr(fmt.Errorf("Snapshot(%s): %w", s.uid, err))
					return
				}
				if _, err := snap.MetricNames(ctx, nil, queryPool, s.uid); err != nil {
					snap.Release()
					reportErr(fmt.Errorf("MetricNames(%s): %w", s.uid, err))
					return
				}
				var sampleRef *ChunkRef
				err = snap.ScanSeries(ctx, ScanRequest{Mem: queryPool, SessionID: s.uid}, func(_ SeriesHeader, ref ChunkRef) error {
					if sampleRef == nil {
						r := ref
						sampleRef = &r
					}
					return nil
				})
				if err != nil {
					snap.Release()
					reportErr(fmt.Errorf("ScanSeries(%s): %w", s.uid, err))
					return
				}
				if sampleRef != nil {
					chunks, err := snap.ReadChunks(ctx, *sampleRef, queryPool, s.uid)
					if err != nil {
						snap.Release()
						reportErr(fmt.Errorf("ReadChunks(%s): %w", s.uid, err))
						return
					}
					for _, c := range chunks {
						c.Release()
					}
					if _, err := snap.ReadLatestPayload(ctx, *sampleRef, curMs-60*60_000, curMs+60*60_000); err != nil {
						snap.Release()
						reportErr(fmt.Errorf("ReadLatestPayload(%s): %w", s.uid, err))
						return
					}
				}
				_ = mgr.SessionStatus(s, time.Unix(0, clockNs.Load()))
				_ = mgr.Stats()
				snap.Release()
			}
		}(sess)
	}

	// Background maintenance + coalescing trigger.
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		for range 5 {
			select {
			case <-stopCh:
				return
			case <-time.After(15 * time.Millisecond):
			}
			mgr.runMaintenancePass()
		}
	}()

	wg.Wait()

	// Advance clock past epoch close to exercise concurrent coalescing + maintenance, then stop readers.
	clockNs.Store(time.UnixMilli(epochCloseTimeMs(epochID) + 5_000).UnixNano())
	mgr.runMaintenancePass()
	time.Sleep(50 * time.Millisecond)

	close(stopCh)
	readerWG.Wait()

	select {
	case err := <-errCh:
		t.Fatalf("concurrent stress test failed: %v", err)
	default:
	}

	if got := queryPool.GlobalUsed(); got != 0 {
		t.Fatalf("queryPool leaked %d bytes", got)
	}

	for _, s := range sessions {
		s.Close()
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	for _, s := range sessions {
		if refs := s.liveRefs.Load(); refs != 0 {
			t.Fatalf("session %s leaked liveRefs = %d after Manager.Close", s.uid, refs)
		}
	}
	if got := mgr.budget.GlobalTotal(); got != 0 {
		t.Fatalf("diskBudget leaked %d bytes after Manager.Close", got)
	}
	if got := mgr.activeBufferBytes.Load(); got != 0 {
		t.Fatalf("activeBufferBytes leaked %d bytes after Manager.Close", got)
	}
}

func TestManagerMaintenanceRetentionEvictionAndFDBounds(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var clockNs atomic.Int64
	clockNs.Store(baseTime.UnixNano())

	obs := newRecordingHistoryObserver()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = 10 * time.Minute
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config:   cfg,
		Observer: obs,
		Now:      func() time.Time { return time.Unix(0, clockNs.Load()).UTC() },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	sessA, err := mgr.OpenSession("sess-fd-a")
	if err != nil {
		t.Fatalf("OpenSession A: %v", err)
	}
	defer sessA.Close()

	// Create 12 sealed L0 segments (> QueryMaxOpenFDs = 8) across the session.
	for i := range 12 {
		cur := baseTime.Add(time.Duration(i) * 10 * time.Second)
		clockNs.Store(cur.UnixNano())
		b := makeTestFloatBatch("sess-fd-a", cur, []pipeline.LabelPair{
			{Name: "__name__", Value: "fd_metric"},
			{Name: "slot", Value: fmt.Sprintf("%02d", i)},
		}, []pipeline.FloatSample{{TimestampMs: cur.UnixMilli(), Value: float64(i + 1)}})
		sessA.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, []bool{true})
		if err := sessA.ForceSeal(context.Background()); err != nil {
			t.Fatalf("ForceSeal %d: %v", i, err)
		}
	}

	// Query all 12 segments with math.MaxInt64 maxt and verify peak open FDs <= 8.
	snap, err := sessA.Snapshot(0, math.MaxInt64)
	if err != nil {
		t.Fatalf("Snapshot(0, MaxInt64): %v", err)
	}
	var count int
	var lastRef ChunkRef
	err = snap.ScanSeries(context.Background(), ScanRequest{Metric: "fd_metric"}, func(_ SeriesHeader, ref ChunkRef) error {
		count++
		lastRef = ref
		return nil
	})
	if err != nil {
		snap.Release()
		t.Fatalf("ScanSeries across 12 segments: %v", err)
	}
	if count != 12 {
		snap.Release()
		t.Fatalf("ScanSeries count = %d, want 12", count)
	}
	if lp, err := snap.ReadLatestPayload(context.Background(), lastRef, 0, math.MaxInt64); err != nil || !lp.HasValue {
		snap.Release()
		t.Fatalf("ReadLatestPayload(0, MaxInt64) = (%+v, %v), want value", lp, err)
	}
	if peak := snap.sr.peakOpenFDs(); peak > config.QueryMaxOpenFDs {
		snap.Release()
		t.Fatalf("SegmentReader peakOpenFDs = %d, exceeds cap %d", peak, config.QueryMaxOpenFDs)
	}
	sr := snap.sr
	snap.Release()
	if open := sr.openFDCount(); open != 0 {
		t.Fatalf("SegmentReader openFDCount after Release = %d, want 0", open)
	}

	// Trigger disk-cap eviction to a small target and verify TruncatedByDiskCap + OOO watermark floor.
	mgr.runEviction(1)
	curNow := time.Unix(0, clockNs.Load()).UTC()
	st := mgr.SessionStatus(sessA, curNow)
	if !st.TruncatedByDiskCap || st.DiskCapEvictionsTotal == 0 {
		t.Fatalf("expected disk-cap eviction status, got %+v", st)
	}

	// Record a fresh sample after eviction, then advance clock past retention (10m) and reap.
	curNow = curNow.Add(30 * time.Second)
	clockNs.Store(curNow.UnixNano())
	bFresh := makeTestFloatBatch("sess-fd-a", curNow, []pipeline.LabelPair{{Name: "__name__", Value: "reap_me"}}, []pipeline.FloatSample{{TimestampMs: curNow.UnixMilli(), Value: 5}})
	sessA.Record(context.Background(), pipeline.EvaluatedBatch{Input: bFresh}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if err := sessA.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal fresh: %v", err)
	}

	clockNs.Store(curNow.Add(20 * time.Minute).UnixNano())
	mgr.runMaintenancePass()

	stAfterReap := mgr.SessionStatus(sessA, time.Unix(0, clockNs.Load()).UTC())
	if stAfterReap.SegmentCount != 0 || stAfterReap.EffectiveRetentionStartMs != nil || stAfterReap.EffectiveRetentionSeconds != 0 || stAfterReap.TruncatedByDiskCap {
		t.Fatalf("status after retention reap = %+v, want 0 segments and nil effective retention", stAfterReap)
	}
	if obs.evictionCount("retention") == 0 {
		t.Fatalf("expected ObserveEviction(retention) > 0")
	}
}

func TestManagerWorkerNoSpinWhenOverCapWithoutEvictableSegments(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	sess, err := mgr.OpenSession("sess-nospin")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()

	// Record into active spool only (zero sealed segments), then push budget
	// above Cap via a direct reservation so GlobalLiveTotal() > Cap() with
	// zero evictable sealed segments.
	b := makeTestFloatBatch("sess-nospin", now, []pipeline.LabelPair{{Name: "__name__", Value: "m"}}, []pipeline.FloatSample{{TimestampMs: now.UnixMilli(), Value: 1}})
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, []bool{true})

	over := mgr.budget.Reserve("sess-nospin", mgr.budget.Cap()+4096)
	defer mgr.budget.ReleaseReserved("sess-nospin", over)

	before := mgr.evictionPasses.Load()
	mgr.triggerEviction()
	time.Sleep(60 * time.Millisecond)
	after := mgr.evictionPasses.Load()
	delta := after - before
	if delta == 0 {
		t.Fatalf("expected at least 1 eviction pass after triggerEviction, got 0")
	}
	if delta > 4 {
		t.Fatalf("worker spun when over cap with zero evictable segments: evictionPasses delta = %d, want <= 4", delta)
	}

	// Verify draining session map is pruned once pinned snapshots release.
	sess2, err := mgr.OpenSession("sess-drain-prune")
	if err != nil {
		t.Fatalf("OpenSession sess2: %v", err)
	}
	b2 := makeTestFloatBatch("sess-drain-prune", now, []pipeline.LabelPair{{Name: "__name__", Value: "m2"}}, []pipeline.FloatSample{{TimestampMs: now.UnixMilli(), Value: 2}})
	sess2.Record(context.Background(), pipeline.EvaluatedBatch{Input: b2}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	snap, err := sess2.Snapshot(now.UnixMilli()-1000, now.UnixMilli()+1000)
	if err != nil {
		t.Fatalf("Snapshot sess2: %v", err)
	}
	sess2.Close()

	mgr.sessionsMu.RLock()
	drainingBefore := len(mgr.draining)
	mgr.sessionsMu.RUnlock()
	if drainingBefore != 1 {
		snap.Release()
		t.Fatalf("len(mgr.draining) while pinned = %d, want 1", drainingBefore)
	}

	snap.Release()
	mgr.runMaintenancePass()

	mgr.sessionsMu.RLock()
	drainingAfter := len(mgr.draining)
	mgr.sessionsMu.RUnlock()
	if drainingAfter != 0 {
		t.Fatalf("len(mgr.draining) after release + maintenance = %d, want 0", drainingAfter)
	}
}

func TestConcurrentSessionCloseAndManagerCloseDrainsPinnedSnapshot(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	for iter := range 10 {
		cfg := config.Defaults()
		cfg.DataDir = t.TempDir()
		cfg.HistoryRetention = time.Hour
		cfg.HistoryMaxDiskBytes = 64 << 20

		mgr, err := NewManager(ManagerOptions{
			Config: cfg,
			Now:    func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("iter %d: NewManager: %v", iter, err)
		}

		sess, err := mgr.OpenSession(fmt.Sprintf("sess-conc-close-%d", iter))
		if err != nil {
			_ = mgr.Close()
			t.Fatalf("iter %d: OpenSession: %v", iter, err)
		}

		b := makeTestFloatBatch(sess.uid, now, []pipeline.LabelPair{{Name: "__name__", Value: "m_close"}}, []pipeline.FloatSample{{TimestampMs: nowMs, Value: 7}})
		sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, []bool{true})
		if err := sess.ForceSeal(context.Background()); err != nil {
			_ = mgr.Close()
			t.Fatalf("iter %d: ForceSeal: %v", iter, err)
		}

		snap, err := sess.Snapshot(nowMs-1000, nowMs+1000)
		if err != nil {
			_ = mgr.Close()
			t.Fatalf("iter %d: Snapshot: %v", iter, err)
		}

		var (
			wg       sync.WaitGroup
			closeErr error
			readErr  error
			readSeen atomic.Bool
		)
		start := make(chan struct{})

		// Goroutine 1: read from pinned snapshot then release cleanly.
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			names, err := snap.MetricNames(context.Background(), nil, nil, sess.uid)
			if err != nil {
				readErr = err
			} else if len(names) == 1 && names[0] == "m_close" {
				readSeen.Store(true)
			}
			time.Sleep(5 * time.Millisecond)
			snap.Release()
		}()

		// Goroutine 2: concurrent SessionStore.Close().
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			sess.Close()
		}()

		// Goroutine 3: concurrent Manager.Close().
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			closeErr = mgr.Close()
		}()

		close(start)
		wg.Wait()

		if readErr != nil {
			t.Fatalf("iter %d: pinned snapshot read failed during concurrent Close: %v", iter, readErr)
		}
		if !readSeen.Load() {
			t.Fatalf("iter %d: pinned snapshot did not see expected metric", iter)
		}
		if closeErr != nil {
			t.Fatalf("iter %d: Manager.Close: %v", iter, closeErr)
		}
		if refs := sess.liveRefs.Load(); refs != 0 {
			t.Fatalf("iter %d: leaked liveRefs = %d after concurrent Close", iter, refs)
		}
		if used := mgr.budget.GlobalTotal(); used != 0 {
			t.Fatalf("iter %d: leaked diskBudget = %d after concurrent Close", iter, used)
		}
	}
}

func TestReadChunksSpoolNativeHistogramBytePoolAccounting(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	sess, err := mgr.OpenSession("sess-hist-pool")
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer sess.Close()

	// Build a wide 200-bucket integer native histogram (> 1600 bytes payload).
	buckets := make([]int64, 200)
	buckets[0] = 5
	for i := 1; i < len(buckets); i++ {
		buckets[i] = 1
	}
	wideHist := &histogram.Histogram{
		CounterResetHint: histogram.NotCounterReset,
		Schema:           2,
		ZeroThreshold:    0.001,
		ZeroCount:        1,
		Count:            205,
		Sum:              42.0,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 200}},
		PositiveBuckets:  buckets,
	}

	batch := &pipeline.Batch{
		SessionID:  "sess-hist-pool",
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: now,
		Series: []pipeline.SeriesRecord{{
			Labels:         []pipeline.LabelPair{{Name: "__name__", Value: "wide_native_hist"}},
			HistogramCount: 1,
			HistogramsOff:  0,
			HistogramsLen:  1,
		}},
		Histograms: []pipeline.HistogramSample{{
			TimestampMs: nowMs,
			Int:         wideHist,
		}},
	}
	sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: batch}, pipeline.ForwardResult{Accepted: true}, []bool{true})

	snap, err := sess.Snapshot(nowMs-1000, nowMs+1000)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer snap.Release()

	scanPool := limit.NewBytePool(8<<20, 4<<20)
	var histRef ChunkRef
	var found bool
	err = snap.ScanSeries(context.Background(), ScanRequest{
		Metric:    "wide_native_hist",
		Mem:       scanPool,
		SessionID: "sess-hist-pool",
	}, func(_ SeriesHeader, ref ChunkRef) error {
		histRef = ref
		found = true
		return nil
	})
	if err != nil || !found {
		t.Fatalf("ScanSeries = (%v, found=%v), want found", err, found)
	}
	if scanPool.GlobalUsed() != 0 {
		t.Fatalf("scanPool leaked %d bytes", scanPool.GlobalUsed())
	}

	// Tight BytePool (512 B): larger than the old flat 256 B estimate, smaller
	// than the 200-bucket histogram's ~1.7 KiB obsPayloadHeapBytes.
	tightPool := limit.NewBytePool(512, 512)
	if _, err := snap.ReadChunks(context.Background(), histRef, tightPool, "sess-hist-pool"); !errors.Is(err, limit.ErrPoolLimitExceeded) {
		t.Fatalf("ReadChunks with 512 B BytePool err = %v, want %v", err, limit.ErrPoolLimitExceeded)
	}
	if tightPool.GlobalUsed() != 0 {
		t.Fatalf("tightPool leaked %d bytes on error", tightPool.GlobalUsed())
	}

	// Sufficient BytePool: retained charge must equal exact sum of cap(c.Data),
	// dropping to 0 once all ChunkSlice.Release callbacks run.
	okPool := limit.NewBytePool(1<<20, 1<<20)
	chunks, err := snap.ReadChunks(context.Background(), histRef, okPool, "sess-hist-pool")
	if err != nil {
		t.Fatalf("ReadChunks with okPool: %v", err)
	}
	if len(chunks) != 1 {
		t.Fatalf("len(chunks) = %d, want 1", len(chunks))
	}
	wantHeld := int64(cap(chunks[0].Data))
	if gotHeld := okPool.GlobalUsed(); gotHeld != wantHeld {
		chunks[0].Release()
		t.Fatalf("okPool.GlobalUsed() while chunk retained = %d, want exact cap(Data) = %d", gotHeld, wantHeld)
	}
	chunks[0].Release()
	if got := okPool.GlobalUsed(); got != 0 {
		t.Fatalf("okPool.GlobalUsed() after Release = %d, want 0", got)
	}
}

func TestOpenSessionRejectsReopenWhileDrainingThenSucceedsAfterRelease(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	const uid = "sess-reopen-drain"
	s1, err := mgr.OpenSession(uid)
	if err != nil {
		t.Fatalf("OpenSession #1: %v", err)
	}

	b1 := makeTestFloatBatch(uid, now, []pipeline.LabelPair{{Name: "__name__", Value: "old_metric"}}, []pipeline.FloatSample{{TimestampMs: nowMs - 10_000, Value: 1}})
	s1.Record(context.Background(), pipeline.EvaluatedBatch{Input: b1}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if err := s1.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal #1: %v", err)
	}

	snap1, err := s1.Snapshot(nowMs-60_000, nowMs+60_000)
	if err != nil {
		t.Fatalf("Snapshot #1: %v", err)
	}
	s1.Close()

	// While snap1 is pinned, reopening the same UID must fail cleanly without
	// touching the draining directory or clobbering seg-1024.csg.
	if sBad, err := mgr.OpenSession(uid); err == nil {
		sBad.Close()
		snap1.Release()
		t.Fatalf("OpenSession(%s) succeeded while previous session still draining pinned snapshot, want error", uid)
	}

	// Old snapshot must remain readable cleanly.
	names1, err := snap1.MetricNames(context.Background(), nil, nil, uid)
	if err != nil || !slices.Equal(names1, []string{"old_metric"}) {
		snap1.Release()
		t.Fatalf("snap1 MetricNames = (%v, %v), want [old_metric]", names1, err)
	}

	// Releasing snap1 completes directory removal synchronously via dirRemoveOnce.
	snap1.Release()

	// Reopening the same UID now succeeds and operates completely cleanly.
	s2, err := mgr.OpenSession(uid)
	if err != nil {
		t.Fatalf("OpenSession #2 after Release: %v", err)
	}
	defer s2.Close()

	b2 := makeTestFloatBatch(uid, now, []pipeline.LabelPair{{Name: "__name__", Value: "new_metric"}}, []pipeline.FloatSample{{TimestampMs: nowMs, Value: 2}})
	s2.Record(context.Background(), pipeline.EvaluatedBatch{Input: b2}, pipeline.ForwardResult{Accepted: true}, []bool{true})
	if err := s2.ForceSeal(context.Background()); err != nil {
		t.Fatalf("ForceSeal #2: %v", err)
	}

	snap2, err := s2.Snapshot(nowMs-60_000, nowMs+60_000)
	if err != nil {
		t.Fatalf("Snapshot #2: %v", err)
	}
	defer snap2.Release()

	names2, err := snap2.MetricNames(context.Background(), nil, nil, uid)
	if err != nil || !slices.Equal(names2, []string{"new_metric"}) {
		t.Fatalf("snap2 MetricNames = (%v, %v), want [new_metric]", names2, err)
	}
}

func TestWorkerDoesNotSpinOnUnclassifiedCoalesceFailure(t *testing.T) {
	const epochID int64 = 3000
	epochStart := time.UnixMilli(epochID * config.HistoryCoalesceSpan.Milliseconds()).UTC()
	var clockNs atomic.Int64
	clockNs.Store(epochStart.Add(10 * time.Second).UnixNano())

	obs := newRecordingHistoryObserver()
	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = 2 * time.Hour
	cfg.HistoryMaxDiskBytes = 64 << 20

	mgr, err := NewManager(ManagerOptions{
		Config:   cfg,
		Observer: obs,
		Now:      func() time.Time { return time.Unix(0, clockNs.Load()).UTC() },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	// Create 2 sessions (matching HistoryMaxConcurrentSeals = 2), each with
	// 2 sealed L0 segments in the same epoch so both workers claim runs
	// concurrently and any pre-attempt self-notify leaves queued wakeups behind.
	sessions := make([]*SessionStore, config.HistoryMaxConcurrentSeals)
	for sIdx := range sessions {
		sess, err := mgr.OpenSession(fmt.Sprintf("sess-coalesce-nospin-%d", sIdx))
		if err != nil {
			t.Fatalf("OpenSession %d: %v", sIdx, err)
		}
		defer sess.Close()
		sessions[sIdx] = sess

		for i := range 2 {
			cur := epochStart.Add(time.Duration(i+1) * 15 * time.Second)
			clockNs.Store(cur.UnixNano())
			b := makeTestFloatBatch(sess.uid, cur, []pipeline.LabelPair{{Name: "__name__", Value: "c_metric"}}, []pipeline.FloatSample{{TimestampMs: cur.UnixMilli(), Value: float64(i + 1)}})
			sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, []bool{true})
			if err := sess.ForceSeal(context.Background()); err != nil {
				t.Fatalf("ForceSeal %d/%d: %v", sIdx, i, err)
			}
		}
	}

	// Inject an unclassified non-ENOSPC/non-EIO/non-corrupt error (os.ErrPermission)
	// on L1 rename and advance clock past epoch close.
	var renameAttempts atomic.Int64
	origRename := renameCoalescedSegmentFn
	renameCoalescedSegmentFn = func(*os.Root, string, string) error {
		renameAttempts.Add(1)
		return os.ErrPermission
	}
	defer func() { renameCoalescedSegmentFn = origRename }()

	clockNs.Store(time.UnixMilli(epochCloseTimeMs(epochID) + 5_000).UnixNano())
	mgr.notifyWorkers()
	mgr.notifyWorkers()

	// Wait 80ms; without the fix, self-notifying before coalesceSessionRun causes
	// an unbounded tight retry loop across the 2 workers.
	time.Sleep(80 * time.Millisecond)

	got := renameAttempts.Load()
	if got == 0 {
		t.Fatalf("expected at least 1 coalesce attempt, got 0")
	}
	if got > 4 {
		t.Fatalf("worker spun on unclassified coalesce failure: renameAttempts = %d, want <= 4", got)
	}

	// Verify all original L0 segments remain intact and un-coalescing.
	for _, sess := range sessions {
		sess.metaMu.RLock()
		segCount := len(sess.sealedSegments)
		anyCoalescing := false
		for _, seg := range sess.sealedSegments {
			if seg.coalescing {
				anyCoalescing = true
			}
		}
		sess.metaMu.RUnlock()
		if segCount != 2 || anyCoalescing {
			t.Fatalf("L0 segments after failed coalesce (%s): count=%d anyCoalescing=%v, want 2, false", sess.uid, segCount, anyCoalescing)
		}
	}
}

func TestCoalesceConcurrentPurgeAndCloseRace(t *testing.T) {
	const epochID int64 = 3100
	epochStart := time.UnixMilli(epochID * config.HistoryCoalesceSpan.Milliseconds()).UTC()

	for _, op := range []string{"purge", "close"} {
		t.Run(op, func(t *testing.T) {
			var clockNs atomic.Int64
			clockNs.Store(epochStart.Add(10 * time.Second).UnixNano())

			obs := newRecordingHistoryObserver()
			cfg := config.Defaults()
			cfg.DataDir = t.TempDir()
			cfg.HistoryRetention = 2 * time.Hour
			cfg.HistoryMaxDiskBytes = 64 << 20

			mgr, err := NewManager(ManagerOptions{
				Config:   cfg,
				Observer: obs,
				Now:      func() time.Time { return time.Unix(0, clockNs.Load()).UTC() },
			})
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			defer func() { _ = mgr.Close() }()

			var sess *SessionStore
			if op == "purge" {
				sess, err = mgr.OpenSession("sess-race-purge")
				if err != nil {
					t.Fatalf("OpenSession: %v", err)
				}
				defer sess.Close()
			}

			const rounds = 20
			claimedCount := 0
			for round := range rounds {
				if op == "close" {
					sess, err = mgr.OpenSession(fmt.Sprintf("sess-race-close-%d", round))
					if err != nil {
						t.Fatalf("OpenSession round %d: %v", round, err)
					}
				}

				// Record and ForceSeal two L0 segments in the same ingest epoch
				// while the clock is still inside the epoch.
				for i := range 2 {
					cur := epochStart.Add(time.Duration(i+1) * 15 * time.Second)
					clockNs.Store(cur.UnixNano())
					b := makeTestFloatBatch(
						sess.uid,
						cur,
						[]pipeline.LabelPair{{Name: "__name__", Value: "race_metric"}},
						[]pipeline.FloatSample{{TimestampMs: cur.UnixMilli(), Value: float64(round*10 + i + 1)}},
					)
					sess.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, []bool{true})
					if err := sess.ForceSeal(context.Background()); err != nil {
						t.Fatalf("ForceSeal round %d/%d: %v", round, i, err)
					}
				}

				// Advance past epoch close and try to claim the coalesce job
				// directly so we can barrier-race coalesceSessionRun against
				// Purge/Close. If a background worker already claimed the run
				// after ForceSeal woke it, Purge/Close races directly against
				// that live worker goroutine too.
				clockNs.Store(time.UnixMilli(epochCloseTimeMs(epochID) + 5_000).UnixNano())
				job, ok := mgr.claimCoalesceRun()
				if ok {
					claimedCount++
					start := make(chan struct{})
					var wg sync.WaitGroup
					wg.Add(2)
					go func() {
						defer wg.Done()
						<-start
						mgr.coalesceSessionRun(job)
					}()
					go func() {
						defer wg.Done()
						<-start
						if op == "purge" {
							sess.Purge()
						} else {
							sess.Close()
						}
					}()
					close(start)
					wg.Wait()
				} else {
					if op == "purge" {
						sess.Purge()
					} else {
						sess.Close()
					}
				}

				if op == "close" {
					select {
					case <-sess.zeroLiveCh:
					case <-time.After(5 * time.Second):
						t.Fatalf("round %d: timed out waiting for closed session to drain (liveRefs=%d)", round, sess.liveRefs.Load())
					}
					if refs := sess.liveRefs.Load(); refs != 0 {
						t.Fatalf("round %d: liveRefs after Close + coalesce = %d, want 0", round, refs)
					}
				}
			}

			if claimedCount == 0 {
				t.Fatalf("expected at least 1 explicit barrier-raced coalesce claim during %s test", op)
			}
			if got := obs.diskErrorCount("seal"); got != 0 {
				t.Fatalf("unexpected seal disk errors during concurrent %s: got %d, want 0", op, got)
			}
		})
	}
}
