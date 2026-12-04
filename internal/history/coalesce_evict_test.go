// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

type recordingHistoryObserver struct {
	mu          sync.Mutex
	sealed      map[string]uint64
	evictions   map[string]uint64
	diskErrors  map[string]uint64
	droppedSamp map[string]uint64
}

var _ selfobs.HistoryObserver = (*recordingHistoryObserver)(nil)

func newRecordingHistoryObserver() *recordingHistoryObserver {
	return &recordingHistoryObserver{
		sealed:      make(map[string]uint64),
		evictions:   make(map[string]uint64),
		diskErrors:  make(map[string]uint64),
		droppedSamp: make(map[string]uint64),
	}
}

func (o *recordingHistoryObserver) ObserveSegmentSealed(reason string) {
	o.mu.Lock()
	o.sealed[reason]++
	o.mu.Unlock()
}

func (o *recordingHistoryObserver) ObserveEviction(reason string, n uint64) {
	o.mu.Lock()
	o.evictions[reason] += n
	o.mu.Unlock()
}

func (o *recordingHistoryObserver) ObserveDiskError(op string) {
	o.mu.Lock()
	o.diskErrors[op]++
	o.mu.Unlock()
}

func (o *recordingHistoryObserver) ObserveSamplesDropped(reason string, n uint64) {
	o.mu.Lock()
	o.droppedSamp[reason] += n
	o.mu.Unlock()
}

func (o *recordingHistoryObserver) evictionCount(reason string) uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.evictions[reason]
}

func (o *recordingHistoryObserver) diskErrorCount(op string) uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.diskErrors[op]
}

// writeTestL0Segment writes a valid L0 .csg segment under root at relPath,
// tracks it in budget via fileRef, and returns its *sealedSegment.
func writeTestL0Segment(
	t *testing.T,
	root *os.Root,
	relPath string,
	sessionUID string,
	budget *diskBudget,
	liveRefs *atomic.Int64,
	seq uint64,
	epochID int64,
	wallSealedAtMs int64,
	series []csgSeriesInput,
	writerOpts ...func(*csgWriterOptions),
) *sealedSegment {
	t.Helper()
	if dir := sealOutputDir(relPath); dir != "" {
		if err := root.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("MkdirAll(%s): %v", dir, err)
		}
	}
	opts := csgWriterOptions{
		segmentSeq: seq,
		isL1:       false,
	}
	for _, fn := range writerOpts {
		fn(&opts)
	}
	cw, err := newCSGWriterInRoot(root, relPath, opts)
	if err != nil {
		t.Fatalf("newCSGWriterInRoot(%s): %v", relPath, err)
	}
	sorted := slices.Clone(series)
	sortSeriesInputs(sorted)
	for _, s := range sorted {
		if err := cw.addSeries(s); err != nil {
			_ = cw.abort()
			t.Fatalf("addSeries(%s): %v", relPath, err)
		}
	}
	env, err := cw.finish()
	if err != nil {
		t.Fatalf("finish(%s): %v", relPath, err)
	}
	ref := newFileRef(root, relPath, sessionUID, budget, liveRefs, nil)
	ref.Reconcile(0, env.fileSize)
	return &sealedSegment{
		relPath:        relPath,
		segmentSeq:     seq,
		ingestEpochID:  epochID,
		level:          segmentLevelL0,
		envelope:       env,
		minTS:          env.minTS,
		maxTS:          env.maxTS,
		wallSealedAtMs: wallSealedAtMs,
		file:           ref,
	}
}

func readAllSealedCSGSeries(t *testing.T, root *os.Root, segs []*sealedSegment) []decodedCSGSeries {
	t.Helper()
	metas := make([]sealedSegmentMeta, len(segs))
	for i, s := range segs {
		metas[i] = sealedSegmentMeta{
			SegmentSeq:     s.segmentSeq,
			IngestEpochID:  s.ingestEpochID,
			RelPath:        s.relPath,
			FileRef:        s.file,
			Envelope:       s.envelope,
			WallSealedAtMs: s.wallSealedAtMs,
		}
	}
	return readAllCSGSeries(t, root, metas)
}

func assertDecodedObservationsMatch(t *testing.T, label string, want []csgObservation, got []decodedObservation) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: observation count = %d, want %d", label, len(got), len(want))
	}
	for i := range want {
		w := want[i]
		g := got[i]
		if g.kind != w.Kind {
			t.Fatalf("%s[%d]: kind = %d, want %d", label, i, g.kind, w.Kind)
		}
		if g.ts != w.TimestampMs {
			t.Fatalf("%s[%d]: ts = %d, want %d", label, i, g.ts, w.TimestampMs)
		}
		if g.st != w.StartTimestampMs {
			t.Fatalf("%s[%d]: st = %d, want %d", label, i, g.st, w.StartTimestampMs)
		}
		switch w.Kind {
		case csgObsFloat:
			assertFloatBitsEqual(t, fmt.Sprintf("%s[%d]", label, i), g.val, w.Value)
		case csgObsHistogram:
			assertIntHistogramEqual(t, i, w.Histogram, g.intH)
		case csgObsFloatHistogram:
			assertFloatHistogramEqual(t, i, w.FloatHistogram, g.fltH)
		}
	}
}

func assertExemplarEqual(t *testing.T, label string, want, got *csgExemplar) {
	t.Helper()
	if want == nil && got == nil {
		return
	}
	if want == nil || got == nil {
		t.Fatalf("%s: exemplar mismatch: got %+v, want %+v", label, got, want)
	}
	if got.TimestampMs != want.TimestampMs {
		t.Fatalf("%s: exemplar ts = %d, want %d", label, got.TimestampMs, want.TimestampMs)
	}
	assertFloatBitsEqual(t, label+" exemplar value", got.Value, want.Value)
	if !slices.Equal(got.Labels, want.Labels) {
		t.Fatalf("%s: exemplar labels = %v, want %v", label, got.Labels, want.Labels)
	}
}

// --- 1. L0 -> L1 Coalescing & Epoch Selection Tests ---

func TestCoalesceSegmentsLosslessAndLWWOrder(t *testing.T) {
	root := openTestRoot(t)
	budget := newDiskBudget(64 << 20)
	var liveRefs atomic.Int64

	const (
		sessUID = "sess-coalesce-1"
		epochID = int64(2000)
	)
	baseTS := epochID * config.HistoryCoalesceSpan.Milliseconds()
	staleFloat := math.Float64frombits(value.StaleNaN)
	normalNaN := math.Float64frombits(0x7ff8000000000001)
	negZero := math.Copysign(0, -1)

	// Series label sets exercising pre-'_' label names (0_rank, Zone) and UTF-8.
	lblFloat := makeCanonicalLabels("__name__", "http.requests/total", "0_rank", "a", "Zone", "eu-west", "café", "λ")
	lblHistInt := makeCanonicalLabels("__name__", "latency_seconds", "0_rank", "b", "Zone", "us-east")
	lblHistFloat := makeCanonicalLabels("__name__", "payload_bytes", "Zone", "ap-south")
	lblMixed1 := makeCanonicalLabels("__name__", "mixed_series", "kind", "float_then_hist")
	lblMixed2 := makeCanonicalLabels("__name__", "mixed_series", "kind", "hist_then_stale")
	lblExTie := makeCanonicalLabels("__name__", "exemplar_ties", "job", "api")
	lblExOnly := makeCanonicalLabels("__name__", "exemplar_only_metric", "job", "worker")

	// Multi-sub-block metric series (6 series with SubBlockMaxSeries=2).
	multiSeries := make([][]pipeline.LabelPair, 6)
	for i := range multiSeries {
		multiSeries[i] = makeCanonicalLabels("__name__", "multi_subblock_metric", "0_slot", fmt.Sprintf("%02d", i))
	}

	hIntS0 := makeTestIntHistogram(0, histogram.UnknownCounterReset, 10, 2, 12.5, []int64{3, 5}, nil)
	hIntS3 := makeTestIntHistogram(3, histogram.CounterReset, 5, 1, 4.25, []int64{2, 2}, nil)
	hIntNeg4 := makeTestIntHistogram(-4, histogram.GaugeType, 8, 0, 16.0, []int64{4, 4}, nil)
	hIntS8 := makeTestIntHistogram(8, histogram.UnknownCounterReset, 12, 3, 22.0, []int64{4, 5}, nil)
	hIntCustom := makeTestIntHistogram(histogram.CustomBucketsSchema, histogram.UnknownCounterReset, 7, 0, 9.5, []int64{3, 4}, []float64{0.1, 1.0, 10.0})
	hIntStale := &histogram.Histogram{Sum: staleFloat}

	hFltS2 := makeTestFloatHistogram(2, histogram.UnknownCounterReset, 15.5, 1.5, 30.25, []float64{6.0, 8.0}, nil)
	hFltCustom := makeTestFloatHistogram(histogram.CustomBucketsSchema, histogram.GaugeType, 9.5, 0, 18.75, []float64{4.5, 5.0}, []float64{10, 100})
	hFltStale := &histogram.FloatHistogram{Sum: staleFloat}

	hMixedWin := makeTestIntHistogram(1, histogram.UnknownCounterReset, 4, 1, 7.5, []int64{1, 2}, nil)
	hMixedLose := makeTestIntHistogram(1, histogram.UnknownCounterReset, 2, 0, 3.0, []int64{2}, nil)

	exOldHighTS := &csgExemplar{TimestampMs: baseTS + 5000, Value: 1.5, Labels: makeCanonicalLabels("trace_id", "t-old-high")}
	exNewLowTS := &csgExemplar{TimestampMs: baseTS + 2000, Value: 9.5, Labels: makeCanonicalLabels("trace_id", "t-new-low")}
	exTieSeq2 := &csgExemplar{TimestampMs: baseTS + 4000, Value: 2.0, Labels: makeCanonicalLabels("trace_id", "t-seq2")}
	exTieSeq4 := &csgExemplar{TimestampMs: baseTS + 4000, Value: 4.0, Labels: makeCanonicalLabels("trace_id", "t-seq4")}
	exOnly := &csgExemplar{TimestampMs: baseTS + 3000, Value: 7.25, Labels: makeCanonicalLabels("span_id", "s-only")}

	// Create 5 contiguous L0 segments (seqs 10..14) in sessions/<uid>/ with
	// overlapping timestamps, special floats, histogram schema transitions,
	// mixed float-vs-histogram collisions, and exemplar ties.
	subBlockOpt := func(o *csgWriterOptions) { o.subBlockMaxSeries = 2 }

	l0s := []*sealedSegment{
		writeTestL0Segment(t, root, path.Join("sessions", sessUID, "seg-10.csg"), sessUID, budget, &liveRefs,
			10, epochID, baseTS+120_000, []csgSeriesInput{
				{
					Labels: lblFloat,
					Observations: []csgObservation{
						{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 1.0}, // overwritten by seq 12
						{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: negZero},
						{Kind: csgObsFloat, TimestampMs: baseTS + 3000, StartTimestampMs: baseTS + 500, Value: normalNaN},
					},
					Exemplar: exOldHighTS,
				},
				{
					Labels: lblHistInt,
					Observations: []csgObservation{
						{Kind: csgObsHistogram, TimestampMs: baseTS + 1000, Histogram: hIntS0},
						{Kind: csgObsHistogram, TimestampMs: baseTS + 2000, StartTimestampMs: baseTS + 100, Histogram: hIntS3},
					},
				},
				{
					Labels: lblMixed1,
					Observations: []csgObservation{
						{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 111.0}, // loses to seq 13 histogram at same ts
					},
				},
				{
					Labels: lblMixed2,
					Observations: []csgObservation{
						{Kind: csgObsHistogram, TimestampMs: baseTS + 1000, Histogram: hMixedLose}, // loses to seq 14 float StaleNaN
					},
				},
				{Labels: multiSeries[0], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 10}}},
				{Labels: multiSeries[2], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 20}}},
				{Labels: multiSeries[4], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 40}}},
			}, subBlockOpt),
		writeTestL0Segment(t, root, path.Join("sessions", sessUID, "seg-11.csg"), sessUID, budget, &liveRefs,
			11, epochID, baseTS+240_000, []csgSeriesInput{
				{
					Labels: lblFloat,
					Observations: []csgObservation{
						{Kind: csgObsFloat, TimestampMs: baseTS + 4000, Value: math.Inf(1)},
						{Kind: csgObsFloat, TimestampMs: baseTS + 5000, Value: math.Inf(-1)},
					},
					Exemplar: exNewLowTS, // lower ts than seq 10's exemplar, must NOT overwrite
				},
				{
					Labels: lblHistFloat,
					Observations: []csgObservation{
						{Kind: csgObsFloatHistogram, TimestampMs: baseTS + 1500, StartTimestampMs: baseTS + 200, FloatHistogram: hFltS2},
					},
				},
				{
					Labels:   lblExTie,
					Exemplar: exTieSeq2,
					Observations: []csgObservation{
						{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 2.0},
					},
				},
				{Labels: multiSeries[1], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 11}}},
				{Labels: multiSeries[3], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 31}}},
				{Labels: multiSeries[5], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 51}}},
			}, subBlockOpt),
		writeTestL0Segment(t, root, path.Join("sessions", sessUID, "seg-12.csg"), sessUID, budget, &liveRefs,
			12, epochID, baseTS+360_000, []csgSeriesInput{
				{
					Labels: lblFloat,
					Observations: []csgObservation{
						{Kind: csgObsFloat, TimestampMs: baseTS + 1000, StartTimestampMs: baseTS + 900, Value: 99.5}, // wins over seq 10
						{Kind: csgObsFloat, TimestampMs: baseTS + 6000, Value: staleFloat},
					},
				},
				{
					Labels: lblHistInt,
					Observations: []csgObservation{
						{Kind: csgObsHistogram, TimestampMs: baseTS + 3000, Histogram: hIntNeg4},
						{Kind: csgObsHistogram, TimestampMs: baseTS + 4000, Histogram: hIntS8},
					},
				},
				{Labels: multiSeries[0], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: 100}}},
			}, subBlockOpt),
		writeTestL0Segment(t, root, path.Join("sessions", sessUID, "seg-13.csg"), sessUID, budget, &liveRefs,
			13, epochID, baseTS+480_000, []csgSeriesInput{
				{
					Labels: lblHistInt,
					Observations: []csgObservation{
						{Kind: csgObsHistogram, TimestampMs: baseTS + 5000, Histogram: hIntCustom},
						{Kind: csgObsHistogram, TimestampMs: baseTS + 6000, Histogram: hIntStale},
					},
				},
				{
					Labels: lblMixed1,
					Observations: []csgObservation{
						{Kind: csgObsHistogram, TimestampMs: baseTS + 1000, Histogram: hMixedWin}, // wins over seq 10 float!
						{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: 222.0},
					},
				},
				{
					Labels:   lblExOnly,
					Exemplar: exOnly,
				},
			}, subBlockOpt),
		writeTestL0Segment(t, root, path.Join("sessions", sessUID, "seg-14.csg"), sessUID, budget, &liveRefs,
			14, epochID, baseTS+600_000, []csgSeriesInput{
				{
					Labels: lblHistFloat,
					Observations: []csgObservation{
						{Kind: csgObsFloatHistogram, TimestampMs: baseTS + 2500, FloatHistogram: hFltCustom},
						{Kind: csgObsFloatHistogram, TimestampMs: baseTS + 3500, FloatHistogram: hFltStale},
					},
				},
				{
					Labels: lblMixed2,
					Observations: []csgObservation{
						{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: staleFloat}, // wins over seq 10 histogram!
					},
				},
				{
					Labels:   lblExTie,
					Exemplar: exTieSeq4, // same ts as seq 11; higher segmentSeq 14 MUST win!
					Observations: []csgObservation{
						{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: 4.0},
					},
				},
			}, subBlockOpt),
	}

	var l0Bytes int64
	for _, s := range l0s {
		l0Bytes += s.envelope.fileSize
	}

	coalesceNow := time.UnixMilli(epochCloseTimeMs(epochID) + 10_000)
	l1Segs, err := coalesceSegments(context.Background(), coalesceOptions{
		Root:              root,
		Inputs:            l0s,
		DiskBudget:        budget,
		SessionUID:        sessUID,
		LiveRefs:          &liveRefs,
		Now:               func() time.Time { return coalesceNow },
		SubBlockMaxSeries: 2,
	})
	if err != nil {
		t.Fatalf("coalesceSegments: %v", err)
	}
	if len(l1Segs) != 1 {
		t.Fatalf("len(l1Segs) = %d, want 1", len(l1Segs))
	}

	l1 := l1Segs[0]
	if l1.level != segmentLevelL1 {
		t.Fatalf("l1.level = %d, want %d", l1.level, segmentLevelL1)
	}
	if l1.envelope.flags&csgFlagL1 == 0 {
		t.Fatalf("l1 flags = 0x%x, want csgFlagL1 set", l1.envelope.flags)
	}
	if l1.segmentSeq != 14 || l1.envelope.segmentSeq != 14 {
		t.Fatalf("l1 segmentSeq = %d (env %d), want 14", l1.segmentSeq, l1.envelope.segmentSeq)
	}
	if l1.ingestEpochID != epochID {
		t.Fatalf("l1 ingestEpochID = %d, want %d", l1.ingestEpochID, epochID)
	}
	wantRelPath := path.Join("sessions", sessUID, "seg-14-l1-0.csg")
	if l1.relPath != wantRelPath {
		t.Fatalf("l1.relPath = %q, want %q", l1.relPath, wantRelPath)
	}
	if l1.wallSealedAtMs != baseTS+600_000 {
		t.Fatalf("l1.wallSealedAtMs = %d, want %d (bounded by newest L0 seal wall time)", l1.wallSealedAtMs, baseTS+600_000)
	}
	if got := budget.GlobalUsed(); got != l0Bytes+l1.envelope.fileSize {
		t.Fatalf("budget.GlobalUsed() = %d, want %d", got, l0Bytes+l1.envelope.fileSize)
	}
	if got := budget.GlobalReserved(); got != 0 {
		t.Fatalf("budget.GlobalReserved() = %d, want 0", got)
	}

	// Verify L1 reads back sample-for-sample identically in canonical order.
	gotSeries := readAllSealedCSGSeries(t, root, l1Segs)
	wantSeries := []csgSeriesInput{
		{
			Labels:   lblExOnly,
			Exemplar: exOnly,
		},
		{
			Labels:   lblExTie,
			Exemplar: exTieSeq4,
			Observations: []csgObservation{
				{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 2.0},
				{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: 4.0},
			},
		},
		{
			Labels:   lblFloat,
			Exemplar: exOldHighTS,
			Observations: []csgObservation{
				{Kind: csgObsFloat, TimestampMs: baseTS + 1000, StartTimestampMs: baseTS + 900, Value: 99.5},
				{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: negZero},
				{Kind: csgObsFloat, TimestampMs: baseTS + 3000, StartTimestampMs: baseTS + 500, Value: normalNaN},
				{Kind: csgObsFloat, TimestampMs: baseTS + 4000, Value: math.Inf(1)},
				{Kind: csgObsFloat, TimestampMs: baseTS + 5000, Value: math.Inf(-1)},
				{Kind: csgObsFloat, TimestampMs: baseTS + 6000, Value: staleFloat},
			},
		},
		{
			Labels: lblHistInt,
			Observations: []csgObservation{
				{Kind: csgObsHistogram, TimestampMs: baseTS + 1000, Histogram: hIntS0},
				{Kind: csgObsHistogram, TimestampMs: baseTS + 2000, StartTimestampMs: baseTS + 100, Histogram: hIntS3},
				{Kind: csgObsHistogram, TimestampMs: baseTS + 3000, Histogram: hIntNeg4},
				{Kind: csgObsHistogram, TimestampMs: baseTS + 4000, Histogram: hIntS8},
				{Kind: csgObsHistogram, TimestampMs: baseTS + 5000, Histogram: hIntCustom},
				{Kind: csgObsHistogram, TimestampMs: baseTS + 6000, Histogram: hIntStale},
			},
		},
		{
			Labels: lblMixed1,
			Observations: []csgObservation{
				{Kind: csgObsHistogram, TimestampMs: baseTS + 1000, Histogram: hMixedWin},
				{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: 222.0},
			},
		},
		{
			Labels: lblMixed2,
			Observations: []csgObservation{
				{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: staleFloat},
			},
		},
		{Labels: multiSeries[0], Observations: []csgObservation{
			{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 10},
			{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: 100},
		}},
		{Labels: multiSeries[1], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 11}}},
		{Labels: multiSeries[2], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 20}}},
		{Labels: multiSeries[3], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 31}}},
		{Labels: multiSeries[4], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 40}}},
		{Labels: multiSeries[5], Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 51}}},
		{
			Labels: lblHistFloat,
			Observations: []csgObservation{
				{Kind: csgObsFloatHistogram, TimestampMs: baseTS + 1500, StartTimestampMs: baseTS + 200, FloatHistogram: hFltS2},
				{Kind: csgObsFloatHistogram, TimestampMs: baseTS + 2500, FloatHistogram: hFltCustom},
				{Kind: csgObsFloatHistogram, TimestampMs: baseTS + 3500, FloatHistogram: hFltStale},
			},
		},
	}
	sortSeriesInputs(wantSeries)

	if len(gotSeries) != len(wantSeries) {
		t.Fatalf("decoded series count = %d, want %d", len(gotSeries), len(wantSeries))
	}
	for i := range wantSeries {
		w := wantSeries[i]
		g := gotSeries[i]
		if !slices.Equal(g.labels, w.Labels) {
			t.Fatalf("series[%d] labels = %v, want %v", i, g.labels, w.Labels)
		}
		assertDecodedObservationsMatch(t, fmt.Sprintf("series[%d](%s)", i, g.metric), w.Observations, g.obs)
		assertExemplarEqual(t, fmt.Sprintf("series[%d](%s)", i, g.metric), w.Exemplar, g.exemplar)
	}

	// Verify XOR vs XOR2 encoding choice was preserved for start timestamps.
	for _, g := range gotSeries {
		if g.metric == "http.requests/total" {
			if g.obs[0].enc != chunkenc.EncXOR2 {
				t.Fatalf("expected EncXOR2 for series with StartTimestampMs, got %v", g.obs[0].enc)
			}
		}
	}

	// No .tmp files left behind in sessions/<uid>/.
	for _, name := range listRootSubdirFiles(t, root, path.Join("sessions", sessUID)) {
		if strings.HasSuffix(name, ".tmp") {
			t.Fatalf("unexpected leftover temp file %q", name)
		}
	}
}

func TestSelectCoalesceRunRules(t *testing.T) {
	const epoch int64 = 100
	closeTime := time.UnixMilli(epochCloseTimeMs(epoch))
	beforeClose := closeTime.Add(-time.Millisecond)

	mkSeg := func(seq uint64, ep int64, level uint8, coalescing, deleted bool) *sealedSegment {
		seg := &sealedSegment{
			relPath:       fmt.Sprintf("seg-%d.csg", seq),
			segmentSeq:    seq,
			ingestEpochID: ep,
			level:         level,
			coalescing:    coalescing,
		}
		if deleted {
			seg.markDeleted()
		}
		return seg
	}

	t.Run("unclosed by wall clock returns nil", func(t *testing.T) {
		segs := []*sealedSegment{
			mkSeg(1, epoch, segmentLevelL0, false, false),
			mkSeg(2, epoch, segmentLevelL0, false, false),
		}
		if run := selectCoalesceRun(segs, beforeClose, nil, nil); run != nil {
			t.Fatalf("expected nil before epoch close, got %d segments", len(run))
		}
	})

	t.Run("open spool in epoch blocks coalescing", func(t *testing.T) {
		segs := []*sealedSegment{
			mkSeg(1, epoch, segmentLevelL0, false, false),
			mkSeg(2, epoch, segmentLevelL0, false, false),
		}
		hasOpen := func(e int64) bool { return e >= epoch }
		if run := selectCoalesceRun(segs, closeTime, hasOpen, nil); run != nil {
			t.Fatalf("expected nil when open spool exists in epoch, got %d segments", len(run))
		}
		// Once no spool has ingestEpochID <= epoch, selection succeeds.
		noOpen := func(e int64) bool { return e > epoch }
		run := selectCoalesceRun(segs, closeTime, noOpen, nil)
		if len(run) != 2 || run[0].segmentSeq != 1 || run[1].segmentSeq != 2 {
			t.Fatalf("unexpected run after epoch close: %+v", run)
		}
	})

	t.Run("L1 segments are never selected or crossed", func(t *testing.T) {
		allL1 := []*sealedSegment{
			mkSeg(1, epoch, segmentLevelL1, false, false),
			mkSeg(2, epoch, segmentLevelL1, false, false),
			mkSeg(3, epoch, segmentLevelL1, false, false),
		}
		if run := selectCoalesceRun(allL1, closeTime, nil, nil); run != nil {
			t.Fatalf("expected nil for L1-only segments, got %d", len(run))
		}

		// Intervening L1 breaks contiguity between L0(1) and L0(3).
		splitByL1 := []*sealedSegment{
			mkSeg(1, epoch, segmentLevelL0, false, false),
			mkSeg(2, epoch, segmentLevelL1, false, false),
			mkSeg(3, epoch, segmentLevelL0, false, false),
		}
		if run := selectCoalesceRun(splitByL1, closeTime, nil, nil); run != nil {
			t.Fatalf("expected nil when L1 sits between L0s, got %+v", run)
		}
	})

	t.Run("intervening epoch or coalescing segment breaks contiguity", func(t *testing.T) {
		splitByEpoch := []*sealedSegment{
			mkSeg(1, epoch, segmentLevelL0, false, false),
			mkSeg(2, epoch+1, segmentLevelL0, false, false),
			mkSeg(3, epoch, segmentLevelL0, false, false),
		}
		if run := selectCoalesceRun(splitByEpoch, closeTime.Add(config.HistoryCoalesceSpan), nil, nil); run != nil {
			t.Fatalf("expected nil across intervening epoch, got %+v", run)
		}

		splitByPin := []*sealedSegment{
			mkSeg(1, epoch, segmentLevelL0, false, false),
			mkSeg(2, epoch, segmentLevelL0, true, false),
			mkSeg(3, epoch, segmentLevelL0, false, false),
			mkSeg(4, epoch, segmentLevelL0, false, false),
		}
		run := selectCoalesceRun(splitByPin, closeTime, nil, nil)
		if len(run) != 2 || run[0].segmentSeq != 3 || run[1].segmentSeq != 4 {
			t.Fatalf("expected earliest unpinned contiguous run [3,4], got %+v", run)
		}
	})

	t.Run("intervening open or pending spool segmentSeq splits run to preserve LWW", func(t *testing.T) {
		// Open/pending spool with seq=3 sits between sealed L0s [1,2] and [5,6].
		hasSpoolAt3 := func(minSeq, maxSeq uint64) bool {
			return minSeq < 3 && 3 < maxSeq
		}

		segs := []*sealedSegment{
			mkSeg(1, epoch, segmentLevelL0, false, false),
			mkSeg(2, epoch, segmentLevelL0, false, false),
			mkSeg(5, epoch, segmentLevelL0, false, false),
			mkSeg(6, epoch, segmentLevelL0, false, false),
		}
		run := selectCoalesceRun(segs, closeTime, nil, hasSpoolAt3)
		if len(run) != 2 || run[0].segmentSeq != 1 || run[1].segmentSeq != 2 {
			t.Fatalf("expected run split at [1,2] before open spool seq=3, got %+v", run)
		}

		// After [1,2] becomes L1(seq=2), [5,6] does not span seq=3 and coalesces cleanly.
		afterFirst := []*sealedSegment{
			mkSeg(2, epoch, segmentLevelL1, false, false),
			mkSeg(5, epoch, segmentLevelL0, false, false),
			mkSeg(6, epoch, segmentLevelL0, false, false),
		}
		run2 := selectCoalesceRun(afterFirst, closeTime, nil, hasSpoolAt3)
		if len(run2) != 2 || run2[0].segmentSeq != 5 || run2[1].segmentSeq != 6 {
			t.Fatalf("expected second run [5,6], got %+v", run2)
		}

		// Single L0 on each side of open spool seq=3 must NOT merge across seq=3.
		straddling := []*sealedSegment{
			mkSeg(1, epoch, segmentLevelL0, false, false),
			mkSeg(5, epoch, segmentLevelL0, false, false),
		}
		if run3 := selectCoalesceRun(straddling, closeTime, nil, hasSpoolAt3); run3 != nil {
			t.Fatalf("expected nil when open spool seq=3 sits between seq=1 and seq=5, got %+v", run3)
		}
	})

	t.Run("caps run at 8 and sorts unsorted input slice", func(t *testing.T) {
		segs := make([]*sealedSegment, 0, 10)
		for seq := uint64(10); seq >= 1; seq-- {
			segs = append(segs, mkSeg(seq, epoch, segmentLevelL0, false, false))
		}
		run := selectCoalesceRun(segs, closeTime, nil, nil)
		if len(run) != 8 {
			t.Fatalf("len(run) = %d, want 8", len(run))
		}
		for i, s := range run {
			if s.segmentSeq != uint64(i+1) {
				t.Fatalf("run[%d].segmentSeq = %d, want %d", i, s.segmentSeq, i+1)
			}
		}
	})
}

func TestCoalesceMemorySafetyAndEmptyInputs(t *testing.T) {
	t.Run("cloneLabelPairs decouples strings from sub-index symSlab", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(16 << 20)
		var liveRefs atomic.Int64
		seg := writeTestL0Segment(t, root, "sessions/m/seg-1.csg", "s", budget, &liveRefs, 1, 10, 1000, []csgSeriesInput{
			{
				Labels:       makeCanonicalLabels("__name__", "slab_metric", "env", "prod", "region", "eu-west-1"),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 1}},
				Exemplar: &csgExemplar{
					TimestampMs: 1000,
					Value:       1,
					Labels:      makeCanonicalLabels("trace_id", "abc123"),
				},
			},
		})
		sr := newSegmentReader(2, defaultZstdPool, nil, "")
		defer func() { _ = sr.Close() }()
		src := csgSegmentSource{id: 1, root: root, relPath: seg.relPath, env: seg.envelope}
		toc, relTOC, err := sr.readTOC(src)
		if err != nil {
			t.Fatalf("readTOC: %v", err)
		}
		defer relTOC()
		subIdx, relSub, err := sr.readSubIndex(src, toc.metrics[0].subBlocks[0])
		if err != nil {
			t.Fatalf("readSubIndex: %v", err)
		}
		defer relSub()

		slabStart := uintptr(unsafe.Pointer(unsafe.StringData(subIdx.symSlab)))
		slabEnd := slabStart + uintptr(len(subIdx.symSlab))
		inSlab := func(s string) bool {
			if len(s) == 0 {
				return false
			}
			p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
			return p >= slabStart && p < slabEnd
		}

		rawLabels := subIdx.seriesLabels(0)
		if !inSlab(rawLabels[0].Name) {
			t.Fatalf("precondition failed: expected seriesLabels to slice into symSlab")
		}
		cloned := cloneLabelPairs(rawLabels)
		for _, lp := range cloned {
			if inSlab(lp.Name) || inSlab(lp.Value) {
				t.Fatalf("cloned label %v still aliases sub-index symSlab", lp)
			}
		}
		ex, ok := subIdx.seriesExemplar(0)
		if !ok {
			t.Fatalf("expected exemplar")
		}
		for _, lp := range cloneLabelPairs(ex.Labels) {
			if inSlab(lp.Name) || inSlab(lp.Value) {
				t.Fatalf("cloned exemplar label %v still aliases sub-index symSlab", lp)
			}
		}
	})

	t.Run("decodeOneCSGChunk retains chunk bytes in BytePool until iteration completes", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(16 << 20)
		var liveRefs atomic.Int64
		seg := writeTestL0Segment(t, root, "sessions/p/seg-1.csg", "s", budget, &liveRefs, 1, 10, 1000, []csgSeriesInput{
			{
				Labels: makeCanonicalLabels("__name__", "pool_metric", "k", "v"),
				Observations: []csgObservation{
					{Kind: csgObsFloat, TimestampMs: 1000, Value: 1},
					{Kind: csgObsFloat, TimestampMs: 2000, Value: 2},
				},
			},
		})
		pool := limit.NewBytePool(1<<20, 1<<20)
		sr := newSegmentReader(2, defaultZstdPool, pool, "s")
		defer func() { _ = sr.Close() }()

		src := csgSegmentSource{id: 1, root: root, relPath: seg.relPath, env: seg.envelope}
		toc, relTOC, err := sr.readTOC(src)
		if err != nil {
			t.Fatalf("readTOC: %v", err)
		}
		defer relTOC()
		cur := subBlockSeriesCursor{
			origIndex:  0,
			segmentSeq: 1,
			src:        src,
			subBlocks:  toc.metrics[0].subBlocks,
		}
		if err := cur.advance(sr); err != nil {
			t.Fatalf("advance: %v", err)
		}
		defer cur.close()

		usedBefore := pool.GlobalUsed()
		chunks := cur.curSubIdx.seriesChunks(cur.seriesIdx)
		var (
			hasPrev bool
			prevTS  int64
		)
		obs, err := decodeOneCSGChunk(sr, &cur, chunks[0], nil, &hasPrev, &prevTS)
		if err != nil {
			t.Fatalf("decodeOneCSGChunk: %v", err)
		}
		if len(obs) != 2 {
			t.Fatalf("decoded %d obs, want 2", len(obs))
		}
		if pool.GlobalUsed() != usedBefore {
			t.Fatalf("BytePool leaked after decodeOneCSGChunk: got %d, want %d", pool.GlobalUsed(), usedBefore)
		}
	})

	t.Run("mergeTaggedObservations clears stale histogram pointers in output slice", func(t *testing.T) {
		h := makeTestIntHistogram(0, histogram.UnknownCounterReset, 1, 0, 1.0, []int64{1}, nil)
		out := []csgObservation{
			{Kind: csgObsHistogram, TimestampMs: 1000, Histogram: h},
			{Kind: csgObsHistogram, TimestampMs: 2000, Histogram: h},
		}
		res := mergeTaggedObservations([]taggedObservation{
			{obs: csgObservation{Kind: csgObsFloat, TimestampMs: 3000, Value: 3}, segmentSeq: 1},
		}, false, out)
		if len(res) != 1 || cap(res) < 2 {
			t.Fatalf("unexpected slice shape len=%d cap=%d", len(res), cap(res))
		}
		full := res[:cap(res)]
		if full[1].Histogram != nil || full[1].FloatHistogram != nil {
			t.Fatalf("stale histogram pointer retained beyond len in mergedBuf")
		}
	})

	t.Run("all-empty L0 inputs return (nil, nil) with zero files and zero leaked budget", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(16 << 20)
		var liveRefs atomic.Int64

		l0a := writeTestL0Segment(t, root, "sessions/empty/seg-1.csg", "s", budget, &liveRefs, 1, 50, 1000, nil)
		l0b := writeTestL0Segment(t, root, "sessions/empty/seg-2.csg", "s", budget, &liveRefs, 2, 50, 2000, nil)
		l0Bytes := l0a.envelope.fileSize + l0b.envelope.fileSize

		l1s, err := coalesceSegments(context.Background(), coalesceOptions{
			Root:       root,
			Inputs:     []*sealedSegment{l0a, l0b},
			DiskBudget: budget,
			SessionUID: "s",
			LiveRefs:   &liveRefs,
		})
		if err != nil {
			t.Fatalf("coalesceSegments on empty L0s: %v", err)
		}
		if len(l1s) != 0 {
			t.Fatalf("expected nil/empty result for empty L0s, got %d", len(l1s))
		}
		if got := budget.GlobalTotal(); got != l0Bytes {
			t.Fatalf("budget.GlobalTotal() = %d, want exact L0 bytes %d", got, l0Bytes)
		}
		if files := listRootSubdirFiles(t, root, "sessions/empty"); !slices.Equal(files, []string{"seg-1.csg", "seg-2.csg"}) {
			t.Fatalf("unexpected files after empty coalesce: %v", files)
		}
	})
}

func TestCoalesceSegmentsSpillOnMaxSeriesAndTOCCap(t *testing.T) {
	t.Run("spill on MaxSegmentSeries", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(64 << 20)
		var liveRefs atomic.Int64

		const (
			sessUID = "sess-spill-series"
			epochID = int64(300)
		)
		baseTS := epochID * config.HistoryCoalesceSpan.Milliseconds()

		var s1, s2 []csgSeriesInput
		for i := range 6 {
			lbls := makeCanonicalLabels("__name__", fmt.Sprintf("m_%02d", i/2), "k", fmt.Sprintf("%d", i))
			if i%2 == 0 {
				s1 = append(s1, csgSeriesInput{
					Labels:       lbls,
					Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: float64(i)}},
				})
			} else {
				s2 = append(s2, csgSeriesInput{
					Labels:       lbls,
					Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: float64(i)}},
				})
			}
		}

		l0a := writeTestL0Segment(t, root, "sessions/s/seg-1.csg", sessUID, budget, &liveRefs, 1, epochID, baseTS+60_000, s1)
		l0b := writeTestL0Segment(t, root, "sessions/s/seg-2.csg", sessUID, budget, &liveRefs, 2, epochID, baseTS+120_000, s2)

		l1s, err := coalesceSegments(context.Background(), coalesceOptions{
			Root:             root,
			Inputs:           []*sealedSegment{l0a, l0b},
			DiskBudget:       budget,
			SessionUID:       sessUID,
			LiveRefs:         &liveRefs,
			MaxSegmentSeries: 2,
		})
		if err != nil {
			t.Fatalf("coalesceSegments spill: %v", err)
		}
		if len(l1s) != 3 {
			t.Fatalf("len(l1s) = %d, want 3 spilled parts", len(l1s))
		}
		for i, seg := range l1s {
			wantPath := fmt.Sprintf("sessions/s/seg-2-l1-%d.csg", i)
			if seg.relPath != wantPath {
				t.Fatalf("l1s[%d].relPath = %q, want %q", i, seg.relPath, wantPath)
			}
			if seg.segmentSeq != 2 || seg.envelope.segmentSeq != 2 {
				t.Fatalf("l1s[%d].segmentSeq = %d, want 2", i, seg.segmentSeq)
			}
			if seg.envelope.flags&csgFlagL1 == 0 {
				t.Fatalf("l1s[%d] missing csgFlagL1", i)
			}
		}

		decoded := readAllSealedCSGSeries(t, root, l1s)
		if len(decoded) != 6 {
			t.Fatalf("decoded series = %d, want 6 (zero dropped)", len(decoded))
		}
		// Verify strict non-overlapping ascending canonical order across spilled L1 parts.
		for i := 1; i < len(decoded); i++ {
			prev, cur := decoded[i-1], decoded[i]
			if prev.metric > cur.metric || (prev.metric == cur.metric && compareLabelPairs(prev.labels, cur.labels) >= 0) {
				t.Fatalf("non-ascending order across spilled L1 parts at %d: %v >= %v", i, prev.labels, cur.labels)
			}
		}
	})

	t.Run("spill on TOCWriteCap", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(64 << 20)
		var liveRefs atomic.Int64

		const (
			sessUID = "sess-spill-toc"
			epochID = int64(301)
		)
		baseTS := epochID * config.HistoryCoalesceSpan.Milliseconds()

		var s1, s2 []csgSeriesInput
		for i := range 8 {
			name := fmt.Sprintf("toc_spill_metric_%02d_padding_name", i)
			inp := csgSeriesInput{
				Labels:       makeCanonicalLabels("__name__", name, "env", "prod"),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + int64(i+1)*1000, Value: float64(i)}},
			}
			if i%2 == 0 {
				s1 = append(s1, inp)
			} else {
				s2 = append(s2, inp)
			}
		}

		l0a := writeTestL0Segment(t, root, "sessions/t/seg-5.csg", sessUID, budget, &liveRefs, 5, epochID, baseTS+60_000, s1)
		l0b := writeTestL0Segment(t, root, "sessions/t/seg-9.csg", sessUID, budget, &liveRefs, 9, epochID, baseTS+120_000, s2)

		// Each metric TOC entry is ~92 B; a 240 B cap fits ~2 metrics per L1 part.
		l1s, err := coalesceSegments(context.Background(), coalesceOptions{
			Root:        root,
			Inputs:      []*sealedSegment{l0a, l0b},
			DiskBudget:  budget,
			SessionUID:  sessUID,
			LiveRefs:    &liveRefs,
			TOCWriteCap: 240,
		})
		if err != nil {
			t.Fatalf("coalesceSegments TOC spill: %v", err)
		}
		if len(l1s) < 2 {
			t.Fatalf("expected >= 2 spilled L1 parts under tight TOCWriteCap, got %d", len(l1s))
		}
		for i, seg := range l1s {
			if seg.segmentSeq != 9 || seg.envelope.segmentSeq != 9 {
				t.Fatalf("l1s[%d].segmentSeq = %d, want 9", i, seg.segmentSeq)
			}
			if seg.envelope.flags&csgFlagL1 == 0 {
				t.Fatalf("l1s[%d] missing csgFlagL1", i)
			}
		}
		decoded := readAllSealedCSGSeries(t, root, l1s)
		if len(decoded) != 8 {
			t.Fatalf("decoded series = %d, want 8", len(decoded))
		}
	})
}

func TestCoalesceSegmentsErrorCleanupAndCorruptTagging(t *testing.T) {
	const (
		sessUID = "sess-err"
		epochID = int64(400)
	)
	baseTS := epochID * config.HistoryCoalesceSpan.Milliseconds()

	makeTwoL0s := func(t *testing.T, root *os.Root, budget *diskBudget, liveRefs *atomic.Int64) ([]*sealedSegment, int64) {
		t.Helper()
		l0a := writeTestL0Segment(t, root, "sessions/e/seg-1.csg", sessUID, budget, liveRefs, 1, epochID, baseTS+60_000, []csgSeriesInput{
			{Labels: makeCanonicalLabels("__name__", "m_a", "i", "1"), Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 1}}},
			{Labels: makeCanonicalLabels("__name__", "m_b", "i", "1"), Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 1000, Value: 2}}},
		})
		l0b := writeTestL0Segment(t, root, "sessions/e/seg-2.csg", sessUID, budget, liveRefs, 2, epochID, baseTS+120_000, []csgSeriesInput{
			{Labels: makeCanonicalLabels("__name__", "m_c", "i", "1"), Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: 3}}},
			{Labels: makeCanonicalLabels("__name__", "m_d", "i", "1"), Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: baseTS + 2000, Value: 4}}},
		})
		return []*sealedSegment{l0a, l0b}, l0a.envelope.fileSize + l0b.envelope.fileSize
	}

	t.Run("cancelled context cleans up and preserves L0s", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(64 << 20)
		var liveRefs atomic.Int64
		l0s, l0Bytes := makeTwoL0s(t, root, budget, &liveRefs)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		l1s, err := coalesceSegments(ctx, coalesceOptions{
			Root:       root,
			Inputs:     l0s,
			DiskBudget: budget,
			SessionUID: sessUID,
			LiveRefs:   &liveRefs,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if len(l1s) != 0 {
			t.Fatalf("expected 0 outputs on cancel, got %d", len(l1s))
		}
		if got := budget.GlobalTotal(); got != l0Bytes {
			t.Fatalf("budget.GlobalTotal() = %d, want exact L0 bytes %d", got, l0Bytes)
		}
		if files := listRootSubdirFiles(t, root, "sessions/e"); !slices.Equal(files, []string{"seg-1.csg", "seg-2.csg"}) {
			t.Fatalf("unexpected files after cancel: %v", files)
		}
	})

	t.Run("simulated ENOSPC mid-spill unlinks tmp and earlier part, preserving L0s", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(64 << 20)
		var liveRefs atomic.Int64
		l0s, l0Bytes := makeTwoL0s(t, root, budget, &liveRefs)

		prevRename := renameCoalescedSegmentFn
		var calls int
		renameCoalescedSegmentFn = func(r *os.Root, oldPath, newPath string) error {
			calls++
			if calls == 2 {
				return fmt.Errorf("simulated disk full: %w", errTestDiskFull)
			}
			return prevRename(r, oldPath, newPath)
		}
		t.Cleanup(func() { renameCoalescedSegmentFn = prevRename })

		l1s, err := coalesceSegments(context.Background(), coalesceOptions{
			Root:             root,
			Inputs:           l0s,
			DiskBudget:       budget,
			SessionUID:       sessUID,
			LiveRefs:         &liveRefs,
			MaxSegmentSeries: 2, // forces 2 parts so part 0 succeeds and part 1 hits ENOSPC
		})
		if !errors.Is(err, errTestDiskFull) {
			t.Fatalf("err = %v, want %v", err, errTestDiskFull)
		}
		if len(l1s) != 0 {
			t.Fatalf("expected 0 outputs on ENOSPC, got %d", len(l1s))
		}
		if got := budget.GlobalTotal(); got != l0Bytes {
			t.Fatalf("budget.GlobalTotal() = %d, want exact L0 bytes %d", got, l0Bytes)
		}
		if got := liveRefs.Load(); got != 2 {
			t.Fatalf("liveRefs = %d, want 2 (only untouched L0s)", got)
		}
		if files := listRootSubdirFiles(t, root, "sessions/e"); !slices.Equal(files, []string{"seg-1.csg", "seg-2.csg"}) {
			t.Fatalf("unexpected files after ENOSPC abort: %v", files)
		}
	})

	t.Run("corrupt input tags input index and leaves L0s untouched", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(64 << 20)
		var liveRefs atomic.Int64
		l0s, l0Bytes := makeTwoL0s(t, root, budget, &liveRefs)

		// Corrupt one byte inside input[1]'s compressed TOC section so CRC32C fails.
		f, err := root.OpenFile(l0s[1].relPath, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatalf("open corrupt target: %v", err)
		}
		var b [1]byte
		tocOff := int64(l0s[1].envelope.tocOff)
		if _, err := f.ReadAt(b[:], tocOff); err != nil {
			_ = f.Close()
			t.Fatalf("ReadAt toc: %v", err)
		}
		b[0] ^= 0xff
		if _, err := f.WriteAt(b[:], tocOff); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt toc: %v", err)
		}
		_ = f.Close()

		_, err = coalesceSegments(context.Background(), coalesceOptions{
			Root:       root,
			Inputs:     l0s,
			DiskBudget: budget,
			SessionUID: sessUID,
			LiveRefs:   &liveRefs,
		})
		if !errors.Is(err, errCorruptSegment) {
			t.Fatalf("err = %v, want errCorruptSegment", err)
		}
		var ce *corruptInputError
		if !errors.As(err, &ce) {
			t.Fatalf("expected *corruptInputError, got %T (%v)", err, err)
		}
		if ce.inputIndex != 1 || ce.segmentSeq != 2 {
			t.Fatalf("corruptInputError = {index:%d seq:%d}, want {index:1 seq:2}", ce.inputIndex, ce.segmentSeq)
		}
		if got := budget.GlobalTotal(); got != l0Bytes {
			t.Fatalf("budget.GlobalTotal() = %d, want exact L0 bytes %d", got, l0Bytes)
		}
		if files := listRootSubdirFiles(t, root, "sessions/e"); !slices.Equal(files, []string{"seg-1.csg", "seg-2.csg"}) {
			t.Fatalf("unexpected files after corrupt input: %v", files)
		}
	})
}

// --- 2. Retention Reaping & Largest-Excess Eviction Tests ---

// testEvictSession is a minimal concrete implementation of evictableSession
// mirroring SessionStore's metaMu lock hierarchy for P6b unit and race tests.
type testEvictSession struct {
	uid                   string
	metaMu                sync.RWMutex
	segments              []*sealedSegment
	diskEvictedUntilMs    int64
	diskCapEvictionsTotal uint64
}

var _ evictableSession = (*testEvictSession)(nil)

func (s *testEvictSession) sessionUID() string {
	return s.uid
}

func (s *testEvictSession) peekOldestEvictable() (int64, bool) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	_, maxTS, ok := peekOldestEvictableLocked(s.segments)
	return maxTS, ok
}

func (s *testEvictSession) detachOldestEvictable(nowMs int64) (*sealedSegment, bool) {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	return detachOldestEvictableLocked(&s.segments, &s.diskEvictedUntilMs, &s.diskCapEvictionsTotal, nowMs)
}

func (s *testEvictSession) detachExpiredSegments(cutoffMs int64) []*sealedSegment {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	return detachExpiredSegmentsLocked(&s.segments, cutoffMs)
}

func (s *testEvictSession) addSegment(seg *sealedSegment) {
	s.metaMu.Lock()
	s.segments = append(s.segments, seg)
	s.metaMu.Unlock()
}

func (s *testEvictSession) segmentSeqs() []uint64 {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	out := make([]uint64, len(s.segments))
	for i, seg := range s.segments {
		out[i] = seg.segmentSeq
	}
	return out
}

func (s *testEvictSession) watermarkAndCount() (int64, uint64) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return s.diskEvictedUntilMs, s.diskCapEvictionsTotal
}

// makeSizedSegment creates a real scratch file under root with exact accounted
// bytes in budget so eviction tests can exercise exact MiB quotas quickly.
func makeSizedSegment(
	t *testing.T,
	root *os.Root,
	relPath string,
	sessionUID string,
	budget *diskBudget,
	liveRefs *atomic.Int64,
	seq uint64,
	maxTS int64,
	wallSealedAtMs int64,
	accountedSize int64,
) *sealedSegment {
	t.Helper()
	if dir := sealOutputDir(relPath); dir != "" {
		if err := root.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("MkdirAll(%s): %v", dir, err)
		}
	}
	f, err := root.OpenFile(relPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("create %s: %v", relPath, err)
	}
	_, _ = f.Write([]byte("CSG1"))
	_ = f.Close()

	ref := newFileRef(root, relPath, sessionUID, budget, liveRefs, nil)
	ref.Reconcile(0, accountedSize)
	return &sealedSegment{
		relPath:        relPath,
		segmentSeq:     seq,
		level:          segmentLevelL0,
		minTS:          maxTS - 60_000,
		maxTS:          maxTS,
		wallSealedAtMs: wallSealedAtMs,
		file:           ref,
		envelope: csgEnvelope{
			segmentSeq: seq,
			hasTS:      true,
			minTS:      maxTS - 60_000,
			maxTS:      maxTS,
			fileSize:   accountedSize,
		},
	}
}

func TestReapSessionRetentionAndPinnedQuerySafety(t *testing.T) {
	root := openTestRoot(t)
	budget := newDiskBudget(100 << 20)
	obs := newRecordingHistoryObserver()
	var liveRefs atomic.Int64

	const nowMs int64 = 10_000_000
	const retentionMs int64 = 3_600_000 // 1h
	cutoffMs := nowMs - retentionMs     // 6,400,000

	sess := &testEvictSession{uid: "sess-ret"}
	segExpiredUnpinned := makeSizedSegment(t, root, "sessions/r/seg-1.csg", sess.uid, budget, &liveRefs, 1, cutoffMs-1000, cutoffMs-500, 10<<20)
	segExpiredPinned := makeSizedSegment(t, root, "sessions/r/seg-2.csg", sess.uid, budget, &liveRefs, 2, cutoffMs-500, cutoffMs-200, 15<<20)
	segExpiredCoalescing := makeSizedSegment(t, root, "sessions/r/seg-3.csg", sess.uid, budget, &liveRefs, 3, cutoffMs-100, cutoffMs-50, 5<<20)
	segExpiredCoalescing.coalescing = true
	segFresh := makeSizedSegment(t, root, "sessions/r/seg-4.csg", sess.uid, budget, &liveRefs, 4, cutoffMs, nowMs-1000, 20<<20)

	sess.addSegment(segExpiredUnpinned)
	sess.addSegment(segExpiredPinned)
	sess.addSegment(segExpiredCoalescing)
	sess.addSegment(segFresh)

	// Simulate an active query ReadSnapshot pinning seg-2.
	if !segExpiredPinned.file.Acquire() {
		t.Fatalf("failed to acquire query ref on seg-2")
	}

	reaped := reapSessionRetention(sess, cutoffMs, nil, obs)
	if reaped != 2 {
		t.Fatalf("reaped = %d, want 2 (seg-1 and seg-2)", reaped)
	}
	if obs.evictionCount("retention") != 2 {
		t.Fatalf("ObserveEviction(retention) = %d, want 2", obs.evictionCount("retention"))
	}
	// Retention reaping must never touch diskEvictedUntilMs or diskCapEvictionsTotal.
	wm, evictCnt := sess.watermarkAndCount()
	if wm != 0 || evictCnt != 0 {
		t.Fatalf("retention altered disk-cap watermark/count: wm=%d cnt=%d", wm, evictCnt)
	}

	// seg-3 (coalescing) and seg-4 (fresh) remain in session.
	if got := sess.segmentSeqs(); !slices.Equal(got, []uint64{3, 4}) {
		t.Fatalf("remaining segments = %v, want [3, 4]", got)
	}

	// seg-1 unlinked immediately; seg-2 stays on disk and in physical GlobalUsed
	// while pinned, but is immediately excluded from GlobalLiveTotal.
	if _, err := root.Stat(segExpiredUnpinned.relPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected seg-1 unlinked, stat err = %v", err)
	}
	if _, err := root.Stat(segExpiredPinned.relPath); err != nil {
		t.Fatalf("expected pinned seg-2 still on disk, stat err = %v", err)
	}
	if got := budget.GlobalUsed(); got != (15+5+20)<<20 {
		t.Fatalf("budget.GlobalUsed() while query pinned = %d, want %d", got, (15+5+20)<<20)
	}
	if got := budget.GlobalPendingUnlink(); got != 15<<20 {
		t.Fatalf("budget.GlobalPendingUnlink() while query pinned = %d, want %d", got, 15<<20)
	}
	if got := budget.GlobalLiveTotal(); got != (5+20)<<20 {
		t.Fatalf("budget.GlobalLiveTotal() while query pinned = %d, want %d", got, (5+20)<<20)
	}

	// Query finishes and releases seg-2 -> unlinks and deducts diskBudget cleanly.
	if err := segExpiredPinned.file.Release(); err != nil {
		t.Fatalf("query release seg-2: %v", err)
	}
	if _, err := root.Stat(segExpiredPinned.relPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected seg-2 unlinked after query release, stat err = %v", err)
	}
	if got := budget.GlobalUsed(); got != (5+20)<<20 {
		t.Fatalf("budget after query release = %d, want %d", got, (5+20)<<20)
	}
	if got := budget.GlobalPendingUnlink(); got != 0 {
		t.Fatalf("budget.GlobalPendingUnlink() after query release = %d, want 0", got)
	}
	if got := budget.GlobalLiveTotal(); got != (5+20)<<20 {
		t.Fatalf("budget.GlobalLiveTotal() after query release = %d, want %d", got, (5+20)<<20)
	}
}

func TestEvictForDiskCapFairnessPinnedAndFutureSkewClamp(t *testing.T) {
	const MiB = 1 << 20
	const nowMs int64 = 50_000_000

	t.Run("largest-excess fairness evicts strictly from Session A and handles pinned query without over-evicting", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(60 * MiB)
		obs := newRecordingHistoryObserver()
		var liveRefs atomic.Int64
		var evictor diskEvictor

		sessA := &testEvictSession{uid: "sess-a"}
		sessB := &testEvictSession{uid: "sess-b"}

		// Session A: 80 MiB across 4 x 20 MiB segments (oldest seg-1 pinned by query, seg-2 coalescing).
		a1 := makeSizedSegment(t, root, "sessions/a/seg-1.csg", sessA.uid, budget, &liveRefs, 1, nowMs-400_000, nowMs-390_000, 20*MiB)
		a2 := makeSizedSegment(t, root, "sessions/a/seg-2.csg", sessA.uid, budget, &liveRefs, 2, nowMs-300_000, nowMs-290_000, 20*MiB)
		a2.coalescing = true // pinned by active L0 -> L1 merge; MUST be skipped!
		a3 := makeSizedSegment(t, root, "sessions/a/seg-3.csg", sessA.uid, budget, &liveRefs, 3, nowMs-200_000, nowMs-190_000, 20*MiB)
		a4 := makeSizedSegment(t, root, "sessions/a/seg-4.csg", sessA.uid, budget, &liveRefs, 4, nowMs-100_000, nowMs-90_000, 20*MiB)
		for _, seg := range []*sealedSegment{a1, a2, a3, a4} {
			sessA.addSegment(seg)
		}

		// Session B: 10 MiB across 2 x 5 MiB segments (older timestamps than A, yet far below fairShare=30 MiB).
		b1 := makeSizedSegment(t, root, "sessions/b/seg-1.csg", sessB.uid, budget, &liveRefs, 1, nowMs-900_000, nowMs-890_000, 5*MiB)
		b2 := makeSizedSegment(t, root, "sessions/b/seg-2.csg", sessB.uid, budget, &liveRefs, 2, nowMs-800_000, nowMs-790_000, 5*MiB)
		sessB.addSegment(b1)
		sessB.addSegment(b2)

		// Active query pins a1 (20 MiB).
		if !a1.file.Acquire() {
			t.Fatalf("acquire query ref on a1 failed")
		}

		// Global is 90 MiB vs 60 MiB cap -> needs 30 MiB reclaimed -> evict a1 (20 MiB, pinned) + a3 (20 MiB, unpinned; skipping coalescing a2) => effective global = 50 MiB <= 60 MiB.
		res := evictor.evictForDiskCap([]evictableSession{sessA, sessB}, budget, budget.Cap(), nowMs, obs)
		if res.evictedSegments != 2 {
			t.Fatalf("evictedSegments = %d, want 2 (a1 and a3)", res.evictedSegments)
		}
		if obs.evictionCount("disk_cap") != 2 {
			t.Fatalf("ObserveEviction(disk_cap) = %d, want 2", obs.evictionCount("disk_cap"))
		}

		// Session A keeps coalescing a2 and newer a4 (NO over-eviction of a4!).
		if got := sessA.segmentSeqs(); !slices.Equal(got, []uint64{2, 4}) {
			t.Fatalf("sessA remaining = %v, want [2, 4]", got)
		}
		// Session B is completely untouched!
		if got := sessB.segmentSeqs(); !slices.Equal(got, []uint64{1, 2}) {
			t.Fatalf("sessB remaining = %v, want [1, 2] (untouched)", got)
		}
		if got := budget.SessionTotal(sessB.uid); got != 10*MiB {
			t.Fatalf("sessB disk usage = %d, want %d", got, 10*MiB)
		}

		// Calling evictForDiskCap again while a1 is STILL pinned must evict 0 more segments (no over-eviction / no infinite loop).
		res2 := evictor.evictForDiskCap([]evictableSession{sessA, sessB}, budget, budget.Cap(), nowMs, obs)
		if res2.evictedSegments != 0 {
			t.Fatalf("second eviction pass while a1 pinned evicted %d segments, want 0", res2.evictedSegments)
		}

		// Once query finishes and releases a1, budget drops to exact 50 MiB.
		if err := a1.file.Release(); err != nil {
			t.Fatalf("release query ref a1: %v", err)
		}
		if got := budget.GlobalUsed(); got != 50*MiB {
			t.Fatalf("budget.GlobalUsed() after query release = %d, want %d", got, 50*MiB)
		}
	})

	t.Run("future-skew +10m watermark clamp and monotonicity", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(10 * MiB)
		var liveRefs atomic.Int64
		var evictor diskEvictor

		sess := &testEvictSession{uid: "sess-skew"}
		// Segment with +10m future-skewed maxTS but wallSealedAtMs = now - 1m.
		skewSeg := makeSizedSegment(t, root, "sessions/sk/seg-1.csg", sess.uid, budget, &liveRefs,
			1, nowMs+10*60_000, nowMs-60_000, 15*MiB)
		// Second segment sealed slightly after clock step backwards (wallSealedAtMs = now + 30s, maxTS = now + 10m).
		clockStepSeg := makeSizedSegment(t, root, "sessions/sk/seg-2.csg", sess.uid, budget, &liveRefs,
			2, nowMs+10*60_000, nowMs+30_000, 15*MiB)
		// Older segment evicted later must not move watermark backwards.
		olderSeg := makeSizedSegment(t, root, "sessions/sk/seg-3.csg", sess.uid, budget, &liveRefs,
			3, nowMs-5*60_000, nowMs-4*60_000, 15*MiB)

		sess.addSegment(skewSeg)
		res := evictor.evictForDiskCap([]evictableSession{sess}, budget, 0, nowMs, nil)
		if res.evictedSegments != 1 {
			t.Fatalf("evictedSegments = %d, want 1", res.evictedSegments)
		}
		wm, cnt := sess.watermarkAndCount()
		if wm != nowMs-60_000 {
			t.Fatalf("watermark after +10m future-skew eviction = %d, want %d (clamped to wallSealedAtMs = now-1m)", wm, nowMs-60_000)
		}
		if cnt != 1 {
			t.Fatalf("diskCapEvictionsTotal = %d, want 1", cnt)
		}

		// Evict clock-step segment: watermark clamps to nowMs (never future).
		sess.addSegment(clockStepSeg)
		evictor.evictForDiskCap([]evictableSession{sess}, budget, 0, nowMs, nil)
		wm, cnt = sess.watermarkAndCount()
		if wm != nowMs {
			t.Fatalf("watermark after clock-step eviction = %d, want %d (clamped to nowMs)", wm, nowMs)
		}
		if cnt != 2 {
			t.Fatalf("diskCapEvictionsTotal = %d, want 2", cnt)
		}

		// Evict older segment: watermark stays monotonic at nowMs.
		sess.addSegment(olderSeg)
		evictor.evictForDiskCap([]evictableSession{sess}, budget, 0, nowMs, nil)
		wm, cnt = sess.watermarkAndCount()
		if wm != nowMs || cnt != 3 {
			t.Fatalf("watermark regressed or count wrong: wm=%d cnt=%d, want wm=%d cnt=3", wm, cnt, nowMs)
		}
	})

	t.Run("tie-breaks by oldest maxTS then sessionUID, and terminates with zero evictable segments", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(20 * MiB)
		var liveRefs atomic.Int64
		var evictor diskEvictor

		sessZ := &testEvictSession{uid: "sess-z"}
		sessA := &testEvictSession{uid: "sess-a"}

		// Equal usage (15 MiB each) and equal oldest maxTS -> lexicographically smaller UID ("sess-a") evicted first.
		makeA := makeSizedSegment(t, root, "sessions/a/seg-1.csg", sessA.uid, budget, &liveRefs, 1, nowMs-100_000, nowMs-90_000, 15*MiB)
		makeZ := makeSizedSegment(t, root, "sessions/z/seg-1.csg", sessZ.uid, budget, &liveRefs, 1, nowMs-100_000, nowMs-90_000, 15*MiB)
		sessA.addSegment(makeA)
		sessZ.addSegment(makeZ)

		res := evictor.evictForDiskCap([]evictableSession{sessZ, sessA}, budget, budget.Cap(), nowMs, nil)
		if res.evictedSegments != 1 {
			t.Fatalf("evictedSegments = %d, want 1", res.evictedSegments)
		}
		if len(sessA.segmentSeqs()) != 0 || len(sessZ.segmentSeqs()) != 1 {
			t.Fatalf("expected sess-a evicted on UID tie-break: a=%v z=%v", sessA.segmentSeqs(), sessZ.segmentSeqs())
		}

		// Unsealed spool bytes alone above cap -> terminates immediately without spinning.
		budget.Reserve("sess-spool-only", 50*MiB)
		sessZ.segments[0].coalescing = true
		resNone := evictor.evictForDiskCap([]evictableSession{sessZ, sessA}, budget, budget.Cap(), nowMs, nil)
		if resNone.evictedSegments != 0 {
			t.Fatalf("expected 0 evictions when no evictable sealed segments exist, got %d", resNone.evictedSegments)
		}
	})

	t.Run("ENOSPC reclaim target below budget cap evicts largest negative-excess session", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(100 * MiB) // fairShare = 50 MiB across 2 sessions
		var liveRefs atomic.Int64
		var evictor diskEvictor

		sessA := &testEvictSession{uid: "sess-a"}
		sessB := &testEvictSession{uid: "sess-b"}
		// Both sessions are below fairShare=50 MiB (A=30 MiB -> excess -20 MiB; B=10 MiB -> excess -40 MiB).
		a1 := makeSizedSegment(t, root, "sessions/a/seg-1.csg", sessA.uid, budget, &liveRefs, 1, nowMs-200_000, nowMs-190_000, 15*MiB)
		a2 := makeSizedSegment(t, root, "sessions/a/seg-2.csg", sessA.uid, budget, &liveRefs, 2, nowMs-100_000, nowMs-90_000, 15*MiB)
		b1 := makeSizedSegment(t, root, "sessions/b/seg-1.csg", sessB.uid, budget, &liveRefs, 1, nowMs-500_000, nowMs-490_000, 10*MiB)
		sessA.addSegment(a1)
		sessA.addSegment(a2)
		sessB.addSegment(b1)

		// Target 25 MiB (e.g. ENOSPC 2x reclaim): must evict from Session A (-20 > -40), leaving Session B untouched.
		res := evictor.evictForDiskCap([]evictableSession{sessA, sessB}, budget, 25*MiB, nowMs, nil)
		if res.evictedSegments != 1 {
			t.Fatalf("evictedSegments = %d, want 1", res.evictedSegments)
		}
		if got := sessA.segmentSeqs(); !slices.Equal(got, []uint64{2}) {
			t.Fatalf("sessA remaining = %v, want [2]", got)
		}
		if got := sessB.segmentSeqs(); !slices.Equal(got, []uint64{1}) {
			t.Fatalf("sessB remaining = %v, want [1] (untouched)", got)
		}
	})

	t.Run("retention-reaped pinned file is visible to disk-cap eviction without double eviction", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(60 * MiB)
		obs := newRecordingHistoryObserver()
		var liveRefs atomic.Int64
		var evictor diskEvictor

		sessA := &testEvictSession{uid: "sess-a"}
		sessB := &testEvictSession{uid: "sess-b"}

		// Session A: 80 MiB (30 MiB expired + pinned by query, 50 MiB fresh). Session B: 10 MiB.
		cutoffMs := nowMs - 3_600_000
		aExpired := makeSizedSegment(t, root, "sessions/a/seg-1.csg", sessA.uid, budget, &liveRefs, 1, cutoffMs-1000, cutoffMs-500, 30*MiB)
		aFresh := makeSizedSegment(t, root, "sessions/a/seg-2.csg", sessA.uid, budget, &liveRefs, 2, nowMs-60_000, nowMs-30_000, 50*MiB)
		bFresh := makeSizedSegment(t, root, "sessions/b/seg-1.csg", sessB.uid, budget, &liveRefs, 1, nowMs-60_000, nowMs-30_000, 10*MiB)
		sessA.addSegment(aExpired)
		sessA.addSegment(aFresh)
		sessB.addSegment(bFresh)

		if !aExpired.file.Acquire() {
			t.Fatalf("acquire query ref failed")
		}

		// Reap expired segment -> GlobalUsed stays 90 MiB while pinned, but GlobalLiveTotal drops to 60 MiB == Cap.
		if reaped := reapSessionRetention(sessA, cutoffMs, &evictor, obs); reaped != 1 {
			t.Fatalf("reaped = %d, want 1", reaped)
		}
		if budget.GlobalUsed() != 90*MiB || budget.GlobalPendingUnlink() != 30*MiB || budget.GlobalLiveTotal() != 60*MiB {
			t.Fatalf("unexpected budget after pinned retention reap: used=%d pending=%d live=%d",
				budget.GlobalUsed(), budget.GlobalPendingUnlink(), budget.GlobalLiveTotal())
		}

		// Disk-cap eviction must see GlobalLiveTotal == 60 MiB <= Cap and evict 0 segments!
		res := evictor.evictForDiskCap([]evictableSession{sessA, sessB}, budget, budget.Cap(), nowMs, obs)
		if res.evictedSegments != 0 {
			t.Fatalf("evictForDiskCap over-evicted %d segments despite retention-reaped pinned file", res.evictedSegments)
		}
		if !slices.Equal(sessA.segmentSeqs(), []uint64{2}) || !slices.Equal(sessB.segmentSeqs(), []uint64{1}) {
			t.Fatalf("fresh segments unexpectedly evicted: a=%v b=%v", sessA.segmentSeqs(), sessB.segmentSeqs())
		}

		// Query releases pinned segment -> physical GlobalUsed drops to 60 MiB, PendingUnlink drops to 0.
		if err := aExpired.file.Release(); err != nil {
			t.Fatalf("query release: %v", err)
		}
		if budget.GlobalUsed() != 60*MiB || budget.GlobalPendingUnlink() != 0 || budget.GlobalLiveTotal() != 60*MiB {
			t.Fatalf("unexpected budget after query release: used=%d pending=%d live=%d",
				budget.GlobalUsed(), budget.GlobalPendingUnlink(), budget.GlobalLiveTotal())
		}
	})

	t.Run("transient unlink failure is retried cleanly and Release runs outside evictor and session locks", func(t *testing.T) {
		root := openTestRoot(t)
		budget := newDiskBudget(10 * MiB)
		var liveRefs atomic.Int64
		var evictor diskEvictor
		sess := &testEvictSession{uid: "sess-retry"}

		var zeroLiveCalled atomic.Bool
		seg := makeSizedSegment(t, root, "sessions/retry/seg-1.csg", sess.uid, budget, &liveRefs, 1, nowMs-100_000, nowMs-90_000, 15*MiB)
		// Register onZeroLive callback that acquires both evictor.mu and sess.metaMu;
		// if evictForDiskCap or retryFailedUnlinks held either lock during Release, this would deadlock.
		seg.file.onZeroLive = func() {
			evictor.mu.Lock()
			_ = len(evictor.failedUnlinks)
			evictor.mu.Unlock()
			sess.metaMu.Lock()
			_ = len(sess.segments)
			sess.metaMu.Unlock()
			zeroLiveCalled.Store(true)
		}
		sess.addSegment(seg)

		prevRemove := removeFileInRootFn
		var failRemove atomic.Bool
		failRemove.Store(true)
		removeFileInRootFn = func(r *os.Root, relPath string) error {
			if failRemove.Load() {
				return errors.New("simulated transient EBUSY")
			}
			return prevRemove(r, relPath)
		}
		t.Cleanup(func() { removeFileInRootFn = prevRemove })

		// First eviction pass detaches seg, deducts GlobalLiveTotal to 0, hits transient remove error,
		// and queues seg.file for retry without leaking permanently.
		res := evictor.evictForDiskCap([]evictableSession{sess}, budget, 0, nowMs, nil)
		if res.evictedSegments != 1 {
			t.Fatalf("evictedSegments = %d, want 1", res.evictedSegments)
		}
		if budget.GlobalLiveTotal() != 0 || budget.GlobalUsed() != 15*MiB || budget.GlobalPendingUnlink() != 15*MiB {
			t.Fatalf("budget after transient unlink failure: used=%d pending=%d live=%d",
				budget.GlobalUsed(), budget.GlobalPendingUnlink(), budget.GlobalLiveTotal())
		}
		if liveRefs.Load() != 1 || zeroLiveCalled.Load() {
			t.Fatalf("expected file still pending unlink: liveRefs=%d zeroLive=%v", liveRefs.Load(), zeroLiveCalled.Load())
		}

		// Clear transient error and invoke next eviction pass -> retries failed unlink outside locks and reclaims everything.
		failRemove.Store(false)
		evictor.evictForDiskCap([]evictableSession{sess}, budget, 0, nowMs, nil)
		if _, err := root.Stat(seg.relPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected seg unlinked after retry, stat err = %v", err)
		}
		if budget.GlobalUsed() != 0 || budget.GlobalPendingUnlink() != 0 || budget.GlobalLiveTotal() != 0 {
			t.Fatalf("budget leaked after retry recovery: used=%d pending=%d live=%d",
				budget.GlobalUsed(), budget.GlobalPendingUnlink(), budget.GlobalLiveTotal())
		}
		if liveRefs.Load() != 0 || !zeroLiveCalled.Load() {
			t.Fatalf("expected liveRefs=0 and onZeroLive fired after retry: liveRefs=%d zeroLive=%v",
				liveRefs.Load(), zeroLiveCalled.Load())
		}
	})
}

func TestComputeRetentionStatus(t *testing.T) {
	const nowMs int64 = 10_000_000
	const retMs int64 = 3_600_000 // 1h

	t.Run("empty session without eviction", func(t *testing.T) {
		st := computeRetentionStatus(nowMs, retMs, 0, false, 0)
		if st.effectiveRetentionStartMs != nil || st.effectiveRetentionSeconds != 0 || st.truncatedByDiskCap {
			t.Fatalf("unexpected empty status: %+v", st)
		}
	})

	t.Run("empty session with active disk-cap watermark", func(t *testing.T) {
		st := computeRetentionStatus(nowMs, retMs, nowMs-600_000, false, 0)
		if st.effectiveRetentionStartMs != nil || st.effectiveRetentionSeconds != 0 || !st.truncatedByDiskCap {
			t.Fatalf("unexpected empty truncated status: %+v", st)
		}
	})

	t.Run("normal window bounded by oldestRetainedMs", func(t *testing.T) {
		oldest := nowMs - 900_000 // 15m ago
		st := computeRetentionStatus(nowMs, retMs, 0, true, oldest)
		if st.effectiveRetentionStartMs == nil || *st.effectiveRetentionStartMs != oldest {
			t.Fatalf("effectiveStart = %v, want %d", st.effectiveRetentionStartMs, oldest)
		}
		if st.effectiveRetentionSeconds != 900 {
			t.Fatalf("effectiveSeconds = %d, want 900", st.effectiveRetentionSeconds)
		}
		if st.truncatedByDiskCap {
			t.Fatalf("expected truncatedByDiskCap == false")
		}
	})

	t.Run("oldest older than retention clips to now-retention", func(t *testing.T) {
		st := computeRetentionStatus(nowMs, retMs, 0, true, nowMs-5_400_000)
		if st.effectiveRetentionStartMs == nil || *st.effectiveRetentionStartMs != nowMs-retMs {
			t.Fatalf("effectiveStart = %v, want %d", st.effectiveRetentionStartMs, nowMs-retMs)
		}
		if st.effectiveRetentionSeconds != 3600 || st.truncatedByDiskCap {
			t.Fatalf("unexpected status: %+v", st)
		}
	})

	t.Run("truncated by disk cap", func(t *testing.T) {
		wm := nowMs - 1_200_000 // 20m ago
		st := computeRetentionStatus(nowMs, retMs, wm, true, nowMs-1_800_000)
		if st.effectiveRetentionStartMs == nil || *st.effectiveRetentionStartMs != wm {
			t.Fatalf("effectiveStart = %v, want %d", st.effectiveRetentionStartMs, wm)
		}
		if st.effectiveRetentionSeconds != 1200 {
			t.Fatalf("effectiveSeconds = %d, want 1200", st.effectiveRetentionSeconds)
		}
		if !st.truncatedByDiskCap {
			t.Fatalf("expected truncatedByDiskCap == true")
		}
	})

	t.Run("watermark aged past retention clears truncated_by_disk_cap", func(t *testing.T) {
		wm := nowMs - retMs - 60_000 // 61m ago
		oldest := nowMs - 3_000_000  // 50m ago
		st := computeRetentionStatus(nowMs, retMs, wm, true, oldest)
		if st.effectiveRetentionStartMs == nil || *st.effectiveRetentionStartMs != oldest {
			t.Fatalf("effectiveStart = %v, want %d", st.effectiveRetentionStartMs, oldest)
		}
		if st.effectiveRetentionSeconds != 3000 {
			t.Fatalf("effectiveSeconds = %d, want 3000", st.effectiveRetentionSeconds)
		}
		if st.truncatedByDiskCap {
			t.Fatalf("expected truncatedByDiskCap == false once watermark ages past retention")
		}
	})

	t.Run("future-skewed oldest sample clamps effectiveStart to nowMs", func(t *testing.T) {
		st := computeRetentionStatus(nowMs, retMs, 0, true, nowMs+300_000)
		if st.effectiveRetentionStartMs == nil || *st.effectiveRetentionStartMs != nowMs {
			t.Fatalf("effectiveStart = %v, want %d", st.effectiveRetentionStartMs, nowMs)
		}
		if st.effectiveRetentionSeconds != 0 {
			t.Fatalf("effectiveSeconds = %d, want 0", st.effectiveRetentionSeconds)
		}
	})
}

// --- 3. Acyclic Deadlock-Free Concurrency (-race) Test ---

func TestConcurrentSpoolSealCoalesceEvictReapRace(t *testing.T) {
	root := openTestRoot(t)
	// Cap sized so >= 2 L0 segments per session accumulate for coalescing while
	// 36 sealed segments + active spools reliably exceed cap and trigger eviction.
	budget := newDiskBudget(20 << 10)
	spoolBudget := newSpoolSeriesBudget(10_000, 2_000, 4)
	obs := newRecordingHistoryObserver()
	var (
		liveRefs      atomic.Int64
		sealsDone     atomic.Int64
		coalescesDone atomic.Int64
		evictor       diskEvictor
	)

	type liveSession struct {
		testEvictSession
		spoolQuota *spoolSessionQuota
		hasher     seriesHasher
		active     *activeSpool
		nextSeq    uint64
	}

	const epochID int64 = 100
	baseTS := epochID * config.HistoryCoalesceSpan.Milliseconds()
	coalesceNow := time.UnixMilli(epochCloseTimeMs(epochID) + 60_000)

	sessions := make([]*liveSession, 3)
	evictList := make([]evictableSession, 3)
	for i := range sessions {
		uid := fmt.Sprintf("conc-sess-%d", i)
		dir := path.Join("sessions", uid)
		if err := root.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("MkdirAll(%s): %v", dir, err)
		}
		q := spoolBudget.openSession()
		s := &liveSession{
			testEvictSession: testEvictSession{uid: uid},
			spoolQuota:       q,
			hasher:           newSeriesHasher(),
			nextSeq:          1,
		}
		sp, err := newActiveSpool(activeSpoolOptions{
			Root:           root,
			RelPath:        path.Join(dir, "spool-1.s2"),
			SessionUID:     uid,
			SegmentSeq:     1,
			CreatedAt:      time.UnixMilli(baseTS),
			RotateInterval: time.Hour,
			Hasher:         s.hasher,
			DiskBudget:     budget,
			SeriesBudget:   spoolBudget,
			SeriesQuota:    q,
			LiveRefs:       &liveRefs,
		})
		if err != nil {
			t.Fatalf("newActiveSpool(%s): %v", uid, err)
		}
		s.active = sp
		sessions[i] = s
		evictList[i] = &s.testEvictSession
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var (
		wg   sync.WaitGroup
		errs = make(chan error, 32)
	)
	reportErr := func(err error) {
		if err == nil {
			return
		}
		select {
		case errs <- err:
		default:
		}
	}

	// Writer + rotator + sealer goroutines (one per session) acquiring
	// session.metaMu for activeSpool.appendBatch (atomic diskBudget only).
	for sIdx, sess := range sessions {
		wg.Add(1)
		go func(idx int, s *liveSession) {
			defer wg.Done()
			dir := path.Join("sessions", s.uid)
			for round := range 12 {
				// Append batches under session.metaMu.Lock().
				for b := range 3 {
					ts := baseTS + int64(round*10+b+1)*1000
					writes := []spoolSeriesWrite{
						{
							Labels: makeCanonicalLabels("__name__", fmt.Sprintf("conc_metric_%d", idx), "round", fmt.Sprintf("%d", round)),
							Floats: []pipeline.FloatSample{{TimestampMs: ts, Value: float64(round*10 + b)}},
						},
						{
							Labels: makeCanonicalLabels("__name__", fmt.Sprintf("conc_extra_%d", idx), "round", fmt.Sprintf("%d", round), "slot", fmt.Sprintf("%d", b)),
							Floats: []pipeline.FloatSample{{TimestampMs: ts, Value: float64(round*100 + b)}},
						},
					}
					s.metaMu.Lock()
					_, err := s.active.appendBatch(writes, spoolAppendOptions{
						ReceivedAt:    time.UnixMilli(ts),
						EnforceWindow: true,
						MinAllowedTS:  baseTS - 60_000,
						MaxAllowedTS:  baseTS + 3_600_000,
					})
					s.metaMu.Unlock()
					if err != nil {
						reportErr(fmt.Errorf("appendBatch(%s): %w", s.uid, err))
						return
					}
				}

				// Rotate under brief session.metaMu.Lock() and seal outside metaMu.
				s.metaMu.Lock()
				closedSpool := s.active
				s.nextSeq++
				newSeq := s.nextSeq
				nextSpool, err := newActiveSpool(activeSpoolOptions{
					Root:           root,
					RelPath:        path.Join(dir, fmt.Sprintf("spool-%d.s2", newSeq)),
					SessionUID:     s.uid,
					SegmentSeq:     newSeq,
					CreatedAt:      time.UnixMilli(baseTS),
					RotateInterval: time.Hour,
					Hasher:         s.hasher,
					DiskBudget:     budget,
					SeriesBudget:   spoolBudget,
					SeriesQuota:    s.spoolQuota,
					LiveRefs:       &liveRefs,
				})
				if err != nil {
					s.metaMu.Unlock()
					reportErr(err)
					return
				}
				if err := closedSpool.closeForSeal(); err != nil {
					s.metaMu.Unlock()
					reportErr(err)
					return
				}
				s.active = nextSpool
				s.metaMu.Unlock()

				metas, err := sealSpool(ctx, sealOptions{
					Root:            root,
					SpoolRelPath:    closedSpool.relPath,
					PublishedOffset: closedSpool.publishedOffsetBytes(),
					SegmentSeq:      closedSpool.segmentSeq,
					IngestEpochID:   closedSpool.ingestEpochID,
					MetricCounts:    closedSpool.metricCounts,
					DiskBudget:      budget,
					SessionUID:      s.uid,
					LiveRefs:        &liveRefs,
					Now:             func() time.Time { return time.UnixMilli(baseTS + int64(round+1)*30_000) },
				})
				_ = closedSpool.fileRef.MarkDeleted()
				_ = closedSpool.fileRef.Release()
				if err != nil {
					reportErr(fmt.Errorf("sealSpool(%s): %w", s.uid, err))
					return
				}

				s.metaMu.Lock()
				for _, m := range metas {
					s.segments = append(s.segments, newSealedSegmentFromMeta(m, segmentLevelL0))
				}
				s.metaMu.Unlock()
				sealsDone.Add(int64(len(metas)))
			}
		}(sIdx, sess)
	}

	// Background evictor + retention reaper goroutine following strict
	// evictMu -> session.metaMu order.
	doneWorkers := make(chan struct{})
	var bgWG sync.WaitGroup
	bgWG.Add(3)

	go func() {
		defer bgWG.Done()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-doneWorkers:
				return
			case <-ticker.C:
			}
			evictor.evictForDiskCap(evictList, budget, budget.Cap(), coalesceNow.UnixMilli(), obs)
		}
	}()

	go func() {
		defer bgWG.Done()
		for {
			select {
			case <-doneWorkers:
				return
			default:
			}
			for _, s := range sessions {
				reapSessionRetention(&s.testEvictSession, baseTS+15_000, &evictor, obs)
			}
		}
	}()

	// Background coalescer + query-pinning goroutine.
	go func() {
		defer bgWG.Done()
		for {
			select {
			case <-doneWorkers:
				return
			default:
			}
			for _, s := range sessions {
				// Pin a run under metaMu, release any rollback refs strictly
				// outside metaMu, coalesce outside metaMu, then swap under metaMu.
				var (
					run       []*sealedSegment
					refs      []*fileRef
					abortRefs []*fileRef
				)
				s.metaMu.Lock()
				var activeSeq uint64
				if s.active != nil {
					activeSeq = s.active.segmentSeq
				}
				hasOpenBetween := func(minSeq, maxSeq uint64) bool {
					return activeSeq > minSeq && activeSeq < maxSeq
				}
				run = selectCoalesceRun(s.segments, coalesceNow, nil, hasOpenBetween)
				for _, seg := range run {
					if seg.file != nil && seg.file.Acquire() {
						seg.coalescing = true
						refs = append(refs, seg.file)
					} else {
						for _, prev := range run {
							prev.coalescing = false
						}
						abortRefs = refs
						refs = nil
						run = nil
						break
					}
				}
				s.metaMu.Unlock()

				for _, r := range abortRefs {
					_ = r.Release()
				}

				if len(run) < coalesceMinFanIn {
					continue
				}

				l1s, err := coalesceSegments(ctx, coalesceOptions{
					Root:       root,
					Inputs:     run,
					DiskBudget: budget,
					SessionUID: s.uid,
					LiveRefs:   &liveRefs,
					Now:        func() time.Time { return coalesceNow },
				})

				var detachOld []*fileRef
				s.metaMu.Lock()
				if err == nil {
					mergedSet := make(map[*sealedSegment]struct{}, len(run))
					for _, seg := range run {
						mergedSet[seg] = struct{}{}
						seg.coalescing = false
						seg.markDeleted()
						detachOld = append(detachOld, seg.file)
					}
					kept := s.segments[:0]
					for _, seg := range s.segments {
						if _, ok := mergedSet[seg]; !ok {
							kept = append(kept, seg)
						}
					}
					kept = append(kept, l1s...)
					s.segments = kept
					coalescesDone.Add(1)
				} else {
					for _, seg := range run {
						seg.coalescing = false
					}
				}
				s.metaMu.Unlock()

				for _, r := range refs {
					_ = r.Release()
				}
				for _, old := range detachOld {
					if old != nil {
						_ = old.MarkDeleted()
						_ = old.Release()
					}
				}
				if err != nil && !errors.Is(err, context.Canceled) {
					reportErr(fmt.Errorf("coalesceSegments(%s): %w", s.uid, err))
				}
			}
		}
	}()

	wg.Wait()
	close(doneWorkers)
	bgWG.Wait()

	// Clean up all remaining spools and sealed segments and verify exact zero-leak budget.
	for _, s := range sessions {
		s.metaMu.Lock()
		sp := s.active
		s.active = nil
		segs := s.segments
		s.segments = nil
		s.metaMu.Unlock()

		if sp != nil {
			_ = sp.closeForSeal()
			_ = sp.fileRef.MarkDeleted()
			_ = sp.fileRef.Release()
		}
		for _, seg := range segs {
			if seg.file != nil {
				_ = seg.file.MarkDeleted()
				_ = seg.file.Release()
			}
		}
		spoolBudget.closeSession(s.spoolQuota)
	}

	select {
	case err := <-errs:
		t.Fatalf("concurrent race test failed: %v", err)
	default:
	}
	if got := budget.GlobalTotal(); got != 0 {
		t.Fatalf("leaked diskBudget bytes after full cleanup: %d", got)
	}
	if got := budget.GlobalLiveTotal(); got != 0 {
		t.Fatalf("leaked diskBudget live bytes after full cleanup: %d", got)
	}
	if got := budget.GlobalPendingUnlink(); got != 0 {
		t.Fatalf("leaked diskBudget pendingUnlink bytes after full cleanup: %d", got)
	}
	if got := liveRefs.Load(); got != 0 {
		t.Fatalf("leaked liveRefs after full cleanup: %d", got)
	}
	if sealsDone.Load() != 36 {
		t.Fatalf("sealsDone = %d, want 36", sealsDone.Load())
	}
	evictions := obs.evictionCount("disk_cap") + obs.evictionCount("retention")
	if evictions == 0 {
		t.Fatalf("expected concurrent disk_cap or retention evictions > 0")
	}
	if coalescesDone.Load() == 0 {
		t.Fatalf("expected concurrent coalescesDone > 0")
	}
}

// --- 4. Runtime ENOSPC / EIO Degradation & Recovery Probe Tests ---

func TestSealWithENOSPCRetryAndEIOPolicy(t *testing.T) {
	baseNow := time.Unix(1_700_000_000, 0)

	t.Run("ENOSPC reclaims 2x and retries once; success keeps healthy", func(t *testing.T) {
		var deg diskDegradation
		obs := newRecordingHistoryObserver()
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))

		var (
			attempts       int
			reclaimCalls   int
			reclaimedBytes int64
		)
		res, err := sealWithENOSPCRetry(
			context.Background(),
			&deg,
			func(context.Context) (string, error) {
				attempts++
				if attempts == 1 {
					return "", fmt.Errorf("write segment: %w", errTestDiskFull)
				}
				return "sealed-ok", nil
			},
			func(b int64) {
				reclaimCalls++
				reclaimedBytes = b
			},
			4<<20,
			func() time.Time { return baseNow },
			obs,
			logger,
		)
		if err != nil {
			t.Fatalf("expected retry success, got err: %v", err)
		}
		if res != "sealed-ok" {
			t.Fatalf("res = %q, want sealed-ok", res)
		}
		if attempts != 2 {
			t.Fatalf("attempts = %d, want 2 (initial + 1 retry)", attempts)
		}
		if reclaimCalls != 1 || reclaimedBytes != 8<<20 {
			t.Fatalf("reclaim = (%d calls, %d bytes), want (1, %d)", reclaimCalls, reclaimedBytes, 8<<20)
		}
		if deg.reasonString() != "" {
			t.Fatalf("expected healthy degradation state, got %q", deg.reasonString())
		}
		if obs.diskErrorCount("seal") != 0 {
			t.Fatalf("expected 0 seal disk errors on successful retry, got %d", obs.diskErrorCount("seal"))
		}
		if logBuf.Len() != 0 {
			t.Fatalf("expected no warning log on successful retry, got %q", logBuf.String())
		}
	})

	t.Run("ENOSPC exhausted retry enters disk_full with 30s backoff and rate-limited content-free warn", func(t *testing.T) {
		var deg diskDegradation
		obs := newRecordingHistoryObserver()
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))

		var attempts int
		_, err := sealWithENOSPCRetry(
			context.Background(),
			&deg,
			func(context.Context) (int, error) {
				attempts++
				return 0, fmt.Errorf("/secret/tenant/path: %w", errTestQuota)
			},
			func(int64) {},
			2<<20,
			func() time.Time { return baseNow },
			obs,
			logger,
		)
		if !errors.Is(err, errTestQuota) {
			t.Fatalf("err = %v, want %v", err, errTestQuota)
		}
		if attempts != 2 {
			t.Fatalf("attempts = %d, want 2", attempts)
		}
		if deg.reasonString() != degradedReasonDiskFull {
			t.Fatalf("reasonString = %q, want %q", deg.reasonString(), degradedReasonDiskFull)
		}
		if r, active := deg.isDegraded(baseNow.Add(15 * time.Second)); r != degradedReasonDiskFull || !active {
			t.Fatalf("isDegraded(+15s) = (%q, %v), want (%q, true)", r, active, degradedReasonDiskFull)
		}
		if r, active := deg.isDegraded(baseNow.Add(config.HistoryENOSPCBackoff)); r != degradedReasonDiskFull || active {
			t.Fatalf("isDegraded(+30s) = (%q, %v), want (%q, false)", r, active, degradedReasonDiskFull)
		}
		if obs.diskErrorCount("seal") != 1 {
			t.Fatalf("ObserveDiskError(seal) = %d, want 1", obs.diskErrorCount("seal"))
		}

		// Verify content-free warning (no raw path leaked) and 30s rate limiting.
		logText := logBuf.String()
		if strings.Contains(logText, "/secret/tenant/path") {
			t.Fatalf("slog.Warn leaked raw path: %q", logText)
		}
		if !strings.Contains(logText, "degraded_disk_error=disk_full") {
			t.Fatalf("slog.Warn missing degraded_disk_error=disk_full: %q", logText)
		}
		firstWarnCount := strings.Count(logText, "history scratch storage degraded")
		if firstWarnCount != 1 {
			t.Fatalf("expected 1 warn log, got %d (%q)", firstWarnCount, logText)
		}

		// Second markDegraded 10s later must suppress duplicate warning.
		deg.markDegraded(degradedReasonDiskFull, "seal", baseNow.Add(10*time.Second), obs, logger)
		if strings.Count(logBuf.String(), "history scratch storage degraded") != 1 {
			t.Fatalf("expected rate-limited warning to stay at 1 within 30s")
		}
		// After 30s, warning is emitted again.
		deg.markDegraded(degradedReasonDiskFull, "seal", baseNow.Add(30*time.Second), obs, logger)
		if strings.Count(logBuf.String(), "history scratch storage degraded") != 2 {
			t.Fatalf("expected second warning after 30s interval")
		}
	})

	t.Run("EIO performs zero retries and immediately enters io_error", func(t *testing.T) {
		var deg diskDegradation
		obs := newRecordingHistoryObserver()
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))

		var (
			attempts     int
			reclaimCalls int
		)
		_, err := sealWithENOSPCRetry(
			context.Background(),
			&deg,
			func(context.Context) (int, error) {
				attempts++
				return 0, fmt.Errorf("read/write fault: %w", errTestIO)
			},
			func(int64) { reclaimCalls++ },
			2<<20,
			func() time.Time { return baseNow },
			obs,
			logger,
		)
		if !errors.Is(err, errTestIO) {
			t.Fatalf("err = %v, want %v", err, errTestIO)
		}
		if attempts != 1 {
			t.Fatalf("EIO attempts = %d, want 1 (zero retries)", attempts)
		}
		if reclaimCalls != 0 {
			t.Fatalf("EIO reclaimCalls = %d, want 0", reclaimCalls)
		}
		if deg.reasonString() != degradedReasonIOError {
			t.Fatalf("reasonString = %q, want %q", deg.reasonString(), degradedReasonIOError)
		}
		if obs.diskErrorCount("seal") != 1 {
			t.Fatalf("ObserveDiskError(seal) = %d, want 1", obs.diskErrorCount("seal"))
		}
	})

	t.Run("context cancellation does not mark disk degraded", func(t *testing.T) {
		var deg diskDegradation
		obs := newRecordingHistoryObserver()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := sealWithENOSPCRetry(
			ctx,
			&deg,
			func(c context.Context) (int, error) { return 0, c.Err() },
			func(int64) {},
			1<<20,
			func() time.Time { return baseNow },
			obs,
			nil,
		)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if deg.reasonString() != "" || obs.diskErrorCount("seal") != 0 {
			t.Fatalf("context cancel must not degrade disk: reason=%q errs=%d", deg.reasonString(), obs.diskErrorCount("seal"))
		}
	})
}

func TestDiskDegradationProbeRecoveryAndSingleFlight(t *testing.T) {
	baseNow := time.Unix(1_700_000_000, 0)

	t.Run("respects 30s backoff, advances backoff on failure, resetBackoff allows immediate probe", func(t *testing.T) {
		var deg diskDegradation
		deg.markDegraded(degradedReasonDiskFull, "seal", baseNow, nil, nil)

		// Before 30s backoff elapses: probe must NOT run.
		probeCalled := false
		attempted, recovered := deg.tryProbeRecovery(
			baseNow.Add(29*time.Second),
			func() (bool, error) { probeCalled = true; return true, nil },
			func() error { probeCalled = true; return nil },
		)
		if attempted || recovered || probeCalled {
			t.Fatalf("probe ran before backoff elapsed: attempted=%v recovered=%v called=%v", attempted, recovered, probeCalled)
		}

		// At +30s with insufficient free space via statFSFn: attempted=true, recovered=false, backoff advances to +60s.
		prevStat := statFSFn
		statFSFn = func(string) (fsStats, error) {
			return fsStats{freeBytes: 3 << 20}, nil // < 2 * 2 MiB
		}
		t.Cleanup(func() { statFSFn = prevStat })

		attempted, recovered = deg.tryProbeRecovery(
			baseNow.Add(30*time.Second),
			func() (bool, error) { return checkFreeSpaceForProbe(t.TempDir(), 2<<20) },
			func() error { t.Fatalf("probeOp must not run when free space is insufficient"); return nil },
		)
		if !attempted || recovered {
			t.Fatalf("expected failed free-space probe (true, false), got (%v, %v)", attempted, recovered)
		}
		if deg.reasonString() != degradedReasonDiskFull {
			t.Fatalf("expected still disk_full, got %q", deg.reasonString())
		}

		// At +45s (within advanced backoff [+30s..+60s]): still blocked.
		if _, active := deg.isDegraded(baseNow.Add(45 * time.Second)); !active {
			t.Fatalf("expected backoff still active at +45s")
		}

		// Session.Purge calls resetBackoff() -> immediately eligible for probe at +45s!
		deg.resetBackoff()
		if r, active := deg.isDegraded(baseNow.Add(45 * time.Second)); r != degradedReasonDiskFull || active {
			t.Fatalf("after resetBackoff: isDegraded = (%q, %v), want (%q, false)", r, active, degradedReasonDiskFull)
		}

		// Now statFSFn reports ample free space (>= 2 * 2 MiB) -> probe succeeds and clears degraded mode!
		statFSFn = func(string) (fsStats, error) {
			return fsStats{freeBytes: 10 << 20}, nil
		}
		attempted, recovered = deg.tryProbeRecovery(
			baseNow.Add(45*time.Second),
			func() (bool, error) { return checkFreeSpaceForProbe(t.TempDir(), 2<<20) },
			func() error { return nil },
		)
		if !attempted || !recovered {
			t.Fatalf("expected recovery (true, true), got (%v, %v)", attempted, recovered)
		}
		if r, active := deg.isDegraded(baseNow.Add(45 * time.Second)); r != "" || active {
			t.Fatalf("expected cleared degradation state, got (%q, %v)", r, active)
		}
	})

	t.Run("single-flight probing CAS under 16 concurrent goroutines", func(t *testing.T) {
		var deg diskDegradation
		deg.markDegraded(degradedReasonDiskFull, "seal", baseNow, nil, nil)

		const workers = 16
		probeNow := baseNow.Add(config.HistoryENOSPCBackoff)

		start := make(chan struct{})
		probeEntered := make(chan struct{})
		releaseProbe := make(chan struct{})

		var (
			probeRuns      atomic.Int32
			attemptedCount atomic.Int32
			recoveredCount atomic.Int32
			wg             sync.WaitGroup
		)

		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				<-start
				att, rec := deg.tryProbeRecovery(
					probeNow,
					func() (bool, error) { return true, nil },
					func() error {
						if probeRuns.Add(1) == 1 {
							close(probeEntered)
							<-releaseProbe
						}
						return nil
					},
				)
				if att {
					attemptedCount.Add(1)
				}
				if rec {
					recoveredCount.Add(1)
				}
			}()
		}

		close(start)
		<-probeEntered
		// Let other goroutines contend with the active probe before releasing it.
		close(releaseProbe)
		wg.Wait()

		if probeRuns.Load() != 1 {
			t.Fatalf("probeRuns = %d, want exactly 1", probeRuns.Load())
		}
		if attemptedCount.Load() != 1 || recoveredCount.Load() != 1 {
			t.Fatalf("attempted=%d recovered=%d, want 1 and 1", attemptedCount.Load(), recoveredCount.Load())
		}
		if deg.reasonString() != "" {
			t.Fatalf("expected degraded state cleared, got %q", deg.reasonString())
		}
	})

	t.Run("concurrent markDegraded during in-flight probe is never clobbered", func(t *testing.T) {
		var deg diskDegradation
		deg.markDegraded(degradedReasonDiskFull, "seal", baseNow, nil, nil)

		probeNow := baseNow.Add(config.HistoryENOSPCBackoff)
		freshErrTime := probeNow.Add(2 * time.Second)

		probeEntered := make(chan struct{})
		releaseProbe := make(chan struct{})
		done := make(chan [2]bool, 1)

		go func() {
			att, rec := deg.tryProbeRecovery(
				probeNow,
				func() (bool, error) { return true, nil },
				func() error {
					close(probeEntered)
					<-releaseProbe
					return nil
				},
			)
			done <- [2]bool{att, rec}
		}()

		<-probeEntered
		// Concurrent disk error arrives while probe is in flight.
		deg.markDegraded(degradedReasonIOError, "seal", freshErrTime, nil, nil)
		close(releaseProbe)

		res := <-done
		if !res[0] || res[1] {
			t.Fatalf("expected (attempted=true, recovered=false) when concurrent markDegraded won, got (%v, %v)", res[0], res[1])
		}
		if deg.reasonString() != degradedReasonIOError {
			t.Fatalf("concurrent io_error reason was clobbered: got %q", deg.reasonString())
		}
		if r, active := deg.isDegraded(freshErrTime.Add(15 * time.Second)); r != degradedReasonIOError || !active {
			t.Fatalf("concurrent 30s backoff was clobbered: isDegraded(+15s) = (%q, %v), want (%q, true)", r, active, degradedReasonIOError)
		}
	})
}

func TestCoalesceSegmentsRejectsDeletedInput(t *testing.T) {
	root := openTestRoot(t)
	seg1 := &sealedSegment{
		relPath:       "seg-1.csg",
		segmentSeq:    1,
		ingestEpochID: 100,
		level:         segmentLevelL0,
	}
	seg2 := &sealedSegment{
		relPath:       "seg-2.csg",
		segmentSeq:    2,
		ingestEpochID: 100,
		level:         segmentLevelL0,
	}
	seg2.markDeleted()

	_, err := coalesceSegments(context.Background(), coalesceOptions{
		Root:   root,
		Inputs: []*sealedSegment{seg1, seg2},
	})
	if err == nil {
		t.Fatal("expected error when coalescing a deleted segment with an active context")
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("expected invalid input error, got context.Canceled: %v", err)
	}
}
