// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/klauspost/compress/s2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

func exactScannedSeriesHeapBytes(series []csgSeriesInput) int64 {
	if len(series) == 0 {
		return 0
	}
	total := int64(len(series)) * int64(unsafe.Sizeof(csgSeriesInput{}))
	for _, s := range series {
		total += labelsHeapBytes(s.Labels)
		total += int64(len(s.Observations)) * int64(unsafe.Sizeof(csgObservation{}))
		for _, o := range s.Observations {
			total += obsPayloadHeapBytes(o)
		}
		if s.Exemplar != nil {
			total += int64(unsafe.Sizeof(csgExemplar{})) + labelsHeapBytes(s.Exemplar.Labels)
		}
	}
	return total
}

func listRootSubdirFiles(t *testing.T, root *os.Root, subdir string) []string {
	t.Helper()
	f, err := root.Open(subdir)
	if err != nil {
		t.Fatalf("open %s: %v", subdir, err)
	}
	defer func() { _ = f.Close() }()
	entries, err := f.ReadDir(-1)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", subdir, err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

func writeRawS2Spool(t *testing.T, root *os.Root, relPath string, payload []byte) int64 {
	t.Helper()
	f, err := root.OpenFile(relPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("create %s: %v", relPath, err)
	}
	cfw := &countingFileWriter{f: f}
	s2w := s2.NewWriter(cfw, s2.WriterBlockSize(spoolS2BlockSize), s2.WriterConcurrency(1))
	if _, err := s2w.Write(payload); err != nil {
		_ = f.Close()
		t.Fatalf("s2 write %s: %v", relPath, err)
	}
	if err := s2w.Close(); err != nil {
		_ = f.Close()
		t.Fatalf("s2 close %s: %v", relPath, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", relPath, err)
	}
	return cfw.written
}

func listRootFiles(t *testing.T, root *os.Root) []string {
	t.Helper()
	entries, err := readRootDirEntries(root)
	if err != nil {
		t.Fatalf("readRootDirEntries: %v", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

func assertFloatBitsEqual(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("%s: got float bits 0x%016x (%v), want 0x%016x (%v)",
			label, math.Float64bits(got), got, math.Float64bits(want), want)
	}
}

func makeTestIntHistogram(schema int32, reset histogram.CounterResetHint, count, zeroCount uint64, sum float64, buckets []int64, custom []float64) *histogram.Histogram {
	h := &histogram.Histogram{
		CounterResetHint: reset,
		Schema:           schema,
		ZeroThreshold:    0.001,
		ZeroCount:        zeroCount,
		Count:            count,
		Sum:              sum,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: uint32(len(buckets))}},
		PositiveBuckets:  slices.Clone(buckets),
	}
	if schema == histogram.CustomBucketsSchema {
		h.ZeroThreshold = 0
		h.ZeroCount = 0
		h.CustomValues = slices.Clone(custom)
	}
	return h
}

func makeTestFloatHistogram(schema int32, reset histogram.CounterResetHint, count, zeroCount, sum float64, buckets []float64, custom []float64) *histogram.FloatHistogram {
	fh := &histogram.FloatHistogram{
		CounterResetHint: reset,
		Schema:           schema,
		ZeroThreshold:    0.001,
		ZeroCount:        zeroCount,
		Count:            count,
		Sum:              sum,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: uint32(len(buckets))}},
		PositiveBuckets:  slices.Clone(buckets),
	}
	if schema == histogram.CustomBucketsSchema {
		fh.ZeroThreshold = 0
		fh.ZeroCount = 0
		fh.CustomValues = slices.Clone(custom)
	}
	return fh
}

type decodedCSGSeries struct {
	metric   string
	labels   []pipeline.LabelPair
	obs      []decodedObservation
	exemplar *csgExemplar
}

func readAllCSGSeries(t *testing.T, root *os.Root, metas []sealedSegmentMeta) []decodedCSGSeries {
	t.Helper()
	sr := newSegmentReader(config.QueryMaxOpenFDs, defaultZstdPool, nil, "")
	defer func() { _ = sr.Close() }()

	var all []decodedCSGSeries
	for idx, meta := range metas {
		src := csgSegmentSource{
			id:      uint64(idx + 1),
			root:    root,
			relPath: meta.RelPath,
			env:     meta.Envelope,
		}
		env, err := sr.readEnvelope(src)
		if err != nil {
			t.Fatalf("readEnvelope(%s): %v", meta.RelPath, err)
		}
		if env.fileSize != meta.Envelope.fileSize || env.segmentSeq != meta.SegmentSeq {
			t.Fatalf("envelope mismatch for %s: got %+v, want %+v", meta.RelPath, env, meta.Envelope)
		}

		toc, relTOC, err := sr.readTOC(src)
		if err != nil {
			t.Fatalf("readTOC(%s): %v", meta.RelPath, err)
		}

		rf, err := root.Open(meta.RelPath)
		if err != nil {
			relTOC()
			t.Fatalf("open %s: %v", meta.RelPath, err)
		}

		var prevMetric string
		for mIdx, m := range toc.metrics {
			if mIdx > 0 && m.name <= prevMetric {
				_ = rf.Close()
				relTOC()
				t.Fatalf("metric order violation in %s: %q after %q", meta.RelPath, m.name, prevMetric)
			}
			prevMetric = m.name

			var prevProm labels.Labels
			hasPrev := false
			for _, sb := range m.subBlocks {
				subIdx, relSub, err := sr.readSubIndex(src, sb)
				if err != nil {
					_ = rf.Close()
					relTOC()
					t.Fatalf("readSubIndex(%s, %s): %v", meta.RelPath, m.name, err)
				}
				for sIdx := range subIdx.series {
					ls := subIdx.seriesLabels(sIdx)
					curProm := toPromLabels(ls)
					if hasPrev && labels.Compare(prevProm, curProm) >= 0 {
						relSub()
						_ = rf.Close()
						relTOC()
						t.Fatalf("intra-metric labels.Compare violation in %s metric %q: %v >= %v",
							meta.RelPath, m.name, prevProm, curProm)
					}
					prevProm = curProm
					hasPrev = true

					obs := readAllSeriesObservations(t, rf, env, sb, subIdx.seriesChunks(sIdx))
					var exPtr *csgExemplar
					if ex, ok := subIdx.seriesExemplar(sIdx); ok {
						exCopy := ex
						exPtr = &exCopy
					}
					all = append(all, decodedCSGSeries{
						metric:   m.name,
						labels:   ls,
						obs:      obs,
						exemplar: exPtr,
					})
				}
				relSub()
			}
		}

		_ = rf.Close()
		relTOC()
	}
	return all
}

func TestSpoolFrameSizesAndSeriesHasherNULSafety(t *testing.T) {
	t.Parallel()

	fFrame := appendFloatFrame(nil, 42, pipeline.FloatSample{TimestampMs: 1000, Value: 3.14})
	if len(fFrame) != 21 {
		t.Fatalf("FLOAT frame size = %d, want exact 21", len(fFrame))
	}
	fSTFrame := appendFloatFrame(nil, 42, pipeline.FloatSample{TimestampMs: 1000, StartTimestampMs: 500, Value: 3.14})
	if len(fSTFrame) != 29 {
		t.Fatalf("FLOAT_ST frame size = %d, want exact 29", len(fSTFrame))
	}

	// Verify length-prefixed 128-bit SeriesHasher and canonicalLabelsKey have
	// zero NUL-byte delimiter ambiguity.
	hasher := newSeriesHasher()
	lsA := makeCanonicalLabels("__name__", "m", "a\x00b", "c")
	lsB := makeCanonicalLabels("__name__", "m", "a", "b\x00c")
	if hasher.hash(lsA) == hasher.hash(lsB) {
		t.Fatalf("NUL-byte collision in seriesHasher")
	}
	if canonicalLabelsKey(lsA) == canonicalLabelsKey(lsB) {
		t.Fatalf("NUL-byte collision in canonicalLabelsKey")
	}
}

func TestActiveSpoolAndSealLosslessRoundTrip(t *testing.T) {
	t.Parallel()

	root := openTestRoot(t)
	diskB := newDiskBudget(64 << 20)
	baseTime := time.Date(2026, 6, 1, 12, 17, 30, 0, time.UTC) // epoch = floor(unix / 900)
	receivedAt := baseTime.Add(15 * time.Second)
	receivedMs := receivedAt.UnixMilli()

	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-1.s2",
		SessionUID: "sess-a",
		SegmentSeq: 7,
		CreatedAt:  baseTime,
		DiskBudget: diskB,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}
	if wantEpoch := baseTime.Unix() / 900; spool.ingestEpochID != wantEpoch {
		t.Fatalf("ingestEpochID = %d, want %d", spool.ingestEpochID, wantEpoch)
	}

	// Series 1: Float edge cases (EncXOR, EncXOR2 with ST, StaleNaN, NaN, +Inf, -Inf, -0.0, OOO, duplicate ts, ts==0).
	negZero := math.Copysign(0, -1)
	ordinaryNaN := math.Float64frombits(0x7ff8000000000001)
	staleNaN := math.Float64frombits(value.StaleNaN)
	sFloatLabels := makeCanonicalLabels("__name__", "float_edge_metric", "0_rank", "alpha", "Zone", "eu-west", "utf8", "café_λ")

	// Series 2: Integer native histograms across exponential schemas (-4, 3, 8) + schema -53 CustomValues + ResetHints + ST.
	sIntHistLabels := makeCanonicalLabels("__name__", "hist_int_metric", "job", "api")
	ih1 := makeTestIntHistogram(3, histogram.UnknownCounterReset, 10, 2, 12.5, []int64{3, 2, -1}, nil)
	ih2 := makeTestIntHistogram(-4, histogram.CounterReset, 4, 1, 5.0, []int64{2, 1}, nil)
	ih3 := makeTestIntHistogram(8, histogram.NotCounterReset, 7, 0, 9.25, []int64{4, 3}, nil)
	ihCustom := makeTestIntHistogram(histogram.CustomBucketsSchema, histogram.GaugeType, 6, 0, 15.0, []int64{2, 2, -2}, []float64{0.1, 0.5, 1.0})

	// Series 3: Float native histograms (exponential + custom -53 + StaleNaN in Sum + ST).
	sFltHistLabels := makeCanonicalLabels("__name__", "hist_float_metric", "job", "api")
	fh1 := makeTestFloatHistogram(2, histogram.CounterReset, 12.5, 1.5, 22.75, []float64{3.5, 4.5, 3.0}, nil)
	fhCustom := makeTestFloatHistogram(histogram.CustomBucketsSchema, histogram.GaugeType, 8.0, 0, 11.25, []float64{2.5, 5.5}, []float64{0.25, 1.0})
	fhStale := makeTestFloatHistogram(2, histogram.UnknownCounterReset, 0, 0, staleNaN, nil, nil)
	fhStale.PositiveSpans = nil
	fhStale.PositiveBuckets = nil

	// Series 4: Mixed float + histogram with same-timestamp last-write-wins ties!
	// t=1000: float(1.0) then intHist -> intHist wins
	// t=2000: intHist then float(StaleNaN) -> float(StaleNaN) wins
	// t=3000: floatHist then intHist -> intHist wins
	sMixedLabels := makeCanonicalLabels("__name__", "mixed_tie_metric", "Zone", "us-east")
	ihTie1 := makeTestIntHistogram(1, histogram.UnknownCounterReset, 5, 1, 4.0, []int64{2, 0}, nil)
	ihTie2 := makeTestIntHistogram(1, histogram.NotCounterReset, 8, 1, 7.0, []int64{3, 1}, nil)
	fhTie3 := makeTestFloatHistogram(1, histogram.UnknownCounterReset, 3.0, 0.5, 2.5, []float64{2.5}, nil)
	ihTie3Win := makeTestIntHistogram(1, histogram.CounterReset, 9, 2, 10.0, []int64{4, -1}, nil)

	// Series 5: Exemplar-only series (zero samples, exemplar with ts==0 and explicit ts with >= tie-break).
	sExOnlyLabels := makeCanonicalLabels("__name__", "exemplar_only_metric", "0_key", "val")

	// Series 6: Pre-underscore label name ordering test + UTF-8 metric name.
	sPreUnderscoreLabels := makeCanonicalLabels("__name__", "alpha_metric", "0_first", "a", "Zone", "b", "env", "prod")

	// Batch 1: initial observations (including OOO and duplicate timestamps).
	res1, err := spool.appendBatch([]spoolSeriesWrite{
		{
			Labels: sFloatLabels,
			Floats: []pipeline.FloatSample{
				{TimestampMs: 5000, Value: math.Inf(-1)},
				{TimestampMs: 1000, Value: 1.0}, // will be overwritten by duplicate t=1000 below
				{TimestampMs: 3000, Value: ordinaryNaN},
				{TimestampMs: 2000, StartTimestampMs: 1500, Value: staleNaN},
				{TimestampMs: 4000, Value: math.Inf(1)},
			},
			Exemplars: []spoolExemplarInput{
				{TimestampMs: 2500, Value: 2.5, Labels: makeCanonicalLabels("trace_id", "t-newer")},
				{TimestampMs: 2000, Value: 2.0, Labels: makeCanonicalLabels("trace_id", "t-older-ignored")},
			},
		},
		{
			Labels: sIntHistLabels,
			Histograms: []pipeline.HistogramSample{
				{TimestampMs: 2000, StartTimestampMs: 1000, Int: ih2},
				{TimestampMs: 1000, Int: ih1},
			},
		},
		{
			Labels: sFltHistLabels,
			Histograms: []pipeline.HistogramSample{
				{TimestampMs: 1000, StartTimestampMs: 500, Float: fh1},
				{TimestampMs: 2000, Float: fhCustom},
				{TimestampMs: 3000, Float: fhStale},
			},
		},
		{
			Labels: sMixedLabels,
			Floats: []pipeline.FloatSample{
				{TimestampMs: 1000, Value: 1.0},
			},
			Histograms: []pipeline.HistogramSample{
				{TimestampMs: 1000, Int: ihTie1},   // written after float@1000 -> wins
				{TimestampMs: 2000, Int: ihTie2},   // will be overwritten in batch 2 by StaleNaN@2000
				{TimestampMs: 3000, Float: fhTie3}, // will be overwritten in batch 2 by ihTie3Win@3000
			},
		},
		{
			Labels: sExOnlyLabels,
			Exemplars: []spoolExemplarInput{
				{TimestampMs: 0, Value: 42.0, Labels: makeCanonicalLabels("trace_id", "first-zero-ts")},
			},
		},
		{
			Labels: sPreUnderscoreLabels,
			Floats: []pipeline.FloatSample{
				{TimestampMs: 0, Value: 99.5}, // ts==0 -> receivedMs
			},
		},
	}, spoolAppendOptions{ReceivedAt: receivedAt})
	if err != nil {
		t.Fatalf("appendBatch 1: %v", err)
	}
	if res1.SeriesWritten != 6 {
		t.Fatalf("batch 1 SeriesWritten = %d, want 6", res1.SeriesWritten)
	}
	offAfterBatch1 := spool.publishedOffsetBytes()

	// Batch 2: overwrite duplicate timestamps, resolve mixed ties, add more histograms & equal-ts exemplar tie-break.
	_, err = spool.appendBatch([]spoolSeriesWrite{
		{
			Labels: sFloatLabels,
			Floats: []pipeline.FloatSample{
				{TimestampMs: 1000, Value: negZero}, // overwrites 1.0 at t=1000 with -0.0
			},
			Exemplars: []spoolExemplarInput{
				{TimestampMs: 2500, Value: 2.75, Labels: makeCanonicalLabels("trace_id", "t-tie-winner")},
			},
		},
		{
			Labels: sIntHistLabels,
			Histograms: []pipeline.HistogramSample{
				{TimestampMs: 3000, Int: ih3},
				{TimestampMs: 4000, StartTimestampMs: 3500, Int: ihCustom},
			},
		},
		{
			Labels: sMixedLabels,
			Floats: []pipeline.FloatSample{
				{TimestampMs: 2000, Value: staleNaN}, // overwrites ihTie2@2000
			},
			Histograms: []pipeline.HistogramSample{
				{TimestampMs: 3000, Int: ihTie3Win}, // overwrites fhTie3@3000
			},
		},
	}, spoolAppendOptions{ReceivedAt: receivedAt})
	if err != nil {
		t.Fatalf("appendBatch 2: %v", err)
	}

	// Prove publishedOffset snapshot isolation: scanning at offAfterBatch1 MUST
	// observe only batch 1 (v=1.0 at t=1000, not -0.0 from batch 2).
	snap1, relSnap1, err := scanSpool(context.Background(), scanSpoolOptions{
		Root:            root,
		RelPath:         spool.relPath,
		PublishedOffset: offAfterBatch1,
	})
	if err != nil {
		t.Fatalf("scanSpool snapshot 1: %v", err)
	}
	assertFloatBitsEqual(t, "snapshot1 float@1000", snap1[2].Observations[0].Value, 1.0)
	if len(snap1[4].Observations) != 2 {
		t.Fatalf("snapshot1 int hist obs = %d, want 2 (batch 1 only)", len(snap1[4].Observations))
	}
	relSnap1()

	// Verify exemplar-only series and zero-ts substitution updated spool [minTS, maxTS].
	if !spool.hasTS || spool.minTS != 1000 || spool.maxTS != receivedMs {
		t.Fatalf("spool timestamps = (has=%v, min=%d, max=%d), want (true, 1000, %d)",
			spool.hasTS, spool.minTS, spool.maxTS, receivedMs)
	}

	// 1. Live scanSpool BEFORE closeForSeal with BytePool accounting!
	memPool := limit.NewBytePool(8<<20, 4<<20)
	liveSeries, relLive, err := scanSpool(context.Background(), scanSpoolOptions{
		Root:            root,
		RelPath:         spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		Mem:             memPool,
		SessionID:       "sess-a",
	})
	if err != nil {
		t.Fatalf("live scanSpool: %v", err)
	}
	if wantRetained := exactScannedSeriesHeapBytes(liveSeries); memPool.GlobalUsed() != wantRetained {
		t.Fatalf("live scanSpool BytePool GlobalUsed = %d, want exact retained footprint %d",
			memPool.GlobalUsed(), wantRetained)
	}
	if len(liveSeries) != 6 {
		t.Fatalf("live scanSpool series count = %d, want 6", len(liveSeries))
	}

	// Verify canonical (__name__ asc, labels.Compare asc) order in live scanSpool.
	wantMetricOrder := []string{
		"alpha_metric",
		"exemplar_only_metric",
		"float_edge_metric",
		"hist_float_metric",
		"hist_int_metric",
		"mixed_tie_metric",
	}
	for i, wantM := range wantMetricOrder {
		if gotM := metricNameFromLabels(liveSeries[i].Labels); gotM != wantM {
			t.Fatalf("liveSeries[%d] metric = %q, want %q", i, gotM, wantM)
		}
	}

	// Check float_edge_metric observations from live scanSpool.
	liveFloat := liveSeries[2]
	if len(liveFloat.Observations) != 5 {
		t.Fatalf("liveFloat obs = %d, want 5", len(liveFloat.Observations))
	}
	assertFloatBitsEqual(t, "live float@1000 (-0.0)", liveFloat.Observations[0].Value, negZero)
	assertFloatBitsEqual(t, "live float@2000 (StaleNaN)", liveFloat.Observations[1].Value, staleNaN)
	if liveFloat.Observations[1].StartTimestampMs != 1500 {
		t.Fatalf("live float@2000 ST = %d, want 1500", liveFloat.Observations[1].StartTimestampMs)
	}
	if !math.IsNaN(liveFloat.Observations[2].Value) || value.IsStaleNaN(liveFloat.Observations[2].Value) {
		t.Fatalf("live float@3000 expected ordinary NaN, got 0x%x", math.Float64bits(liveFloat.Observations[2].Value))
	}
	if !math.IsInf(liveFloat.Observations[3].Value, 1) || !math.IsInf(liveFloat.Observations[4].Value, -1) {
		t.Fatalf("live float +/-Inf mismatch: %v, %v", liveFloat.Observations[3].Value, liveFloat.Observations[4].Value)
	}
	if liveFloat.Exemplar == nil || liveFloat.Exemplar.TimestampMs != 2500 || liveFloat.Exemplar.Value != 2.75 ||
		liveFloat.Exemplar.Labels[0].Value != "t-tie-winner" {
		t.Fatalf("live float exemplar = %+v, want ts=2500 val=2.75 trace_id=t-tie-winner", liveFloat.Exemplar)
	}

	// Check mixed_tie_metric from live scanSpool.
	liveMixed := liveSeries[5]
	if len(liveMixed.Observations) != 3 {
		t.Fatalf("liveMixed obs = %d, want 3", len(liveMixed.Observations))
	}
	if liveMixed.Observations[0].Kind != csgObsHistogram || liveMixed.Observations[0].TimestampMs != 1000 {
		t.Fatalf("liveMixed[0] = %+v, want int histogram@1000", liveMixed.Observations[0])
	}
	if liveMixed.Observations[1].Kind != csgObsFloat || liveMixed.Observations[1].TimestampMs != 2000 || !value.IsStaleNaN(liveMixed.Observations[1].Value) {
		t.Fatalf("liveMixed[1] = %+v, want float StaleNaN@2000", liveMixed.Observations[1])
	}
	if liveMixed.Observations[2].Kind != csgObsHistogram || liveMixed.Observations[2].TimestampMs != 3000 || liveMixed.Observations[2].Histogram.Count != 9 {
		t.Fatalf("liveMixed[2] = %+v, want ihTie3Win@3000", liveMixed.Observations[2])
	}

	// Release BytePool and verify zero leak.
	relLive()
	if memPool.GlobalUsed() != 0 {
		t.Fatalf("BytePool leaked %d bytes after release", memPool.GlobalUsed())
	}

	// 2. Close spool and seal via direct Path A -> verify .csg reader output matches bit-for-bit!
	if err := spool.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}

	metas, err := sealSpool(context.Background(), sealOptions{
		Root:            root,
		SpoolRelPath:    spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		SegmentSeq:      spool.segmentSeq,
		IngestEpochID:   spool.ingestEpochID,
		MetricCounts:    spool.metricCounts,
		DiskBudget:      diskB,
		SessionUID:      spool.sessionUID,
	})
	if err != nil {
		t.Fatalf("sealSpool: %v", err)
	}
	if len(metas) != 1 {
		t.Fatalf("sealed segment count = %d, want 1", len(metas))
	}
	// Release closed spool file and check diskBudget matches exact .csg file size.
	_ = spool.fileRef.MarkDeleted()
	_ = spool.fileRef.Release()
	if diskB.GlobalTotal() != metas[0].Envelope.fileSize || diskB.GlobalReserved() != 0 {
		t.Fatalf("diskBudget = (used=%d, res=%d), want (%d, 0)",
			diskB.GlobalUsed(), diskB.GlobalReserved(), metas[0].Envelope.fileSize)
	}

	sealed := readAllCSGSeries(t, root, metas)
	if len(sealed) != 6 {
		t.Fatalf("sealed series count = %d, want 6", len(sealed))
	}

	// Verify alpha_metric (ts==0 -> receivedMs).
	if sealed[0].metric != "alpha_metric" || len(sealed[0].obs) != 1 || sealed[0].obs[0].ts != receivedMs || sealed[0].obs[0].val != 99.5 {
		t.Fatalf("sealed alpha_metric mismatch: %+v", sealed[0])
	}

	// Verify exemplar_only_metric has non-zero TOC minTS/maxTS and intact exemplar.
	if sealed[1].metric != "exemplar_only_metric" || len(sealed[1].obs) != 0 || sealed[1].exemplar == nil || sealed[1].exemplar.TimestampMs != receivedMs {
		t.Fatalf("sealed exemplar_only_metric mismatch: %+v", sealed[1])
	}

	// Verify float_edge_metric bit-exact values and EncXOR2 for ST.
	sf := sealed[2]
	if len(sf.obs) != 5 {
		t.Fatalf("sealed float_edge_metric obs = %d, want 5", len(sf.obs))
	}
	assertFloatBitsEqual(t, "sealed float@1000 (-0.0)", sf.obs[0].val, negZero)
	assertFloatBitsEqual(t, "sealed float@2000 (StaleNaN)", sf.obs[1].val, staleNaN)
	if sf.obs[1].st != 1500 || sf.obs[1].enc != chunkenc.EncXOR2 {
		t.Fatalf("sealed float@2000 ST/enc = (%d, %v), want (1500, EncXOR2)", sf.obs[1].st, sf.obs[1].enc)
	}
	if !math.IsNaN(sf.obs[2].val) || value.IsStaleNaN(sf.obs[2].val) {
		t.Fatalf("sealed float@3000 expected ordinary NaN")
	}
	if !math.IsInf(sf.obs[3].val, 1) || !math.IsInf(sf.obs[4].val, -1) {
		t.Fatalf("sealed float +/-Inf mismatch")
	}
	if sf.exemplar == nil || sf.exemplar.TimestampMs != 2500 || sf.exemplar.Value != 2.75 {
		t.Fatalf("sealed float exemplar mismatch: %+v", sf.exemplar)
	}

	// Verify float histograms (schemas 2, -53 custom, StaleNaN in Sum, ST).
	sfh := sealed[3]
	if len(sfh.obs) != 3 {
		t.Fatalf("sealed hist_float_metric obs = %d, want 3", len(sfh.obs))
	}
	if sfh.obs[0].st != 500 || sfh.obs[0].enc != chunkenc.EncFloatHistogramST || !sfh.obs[0].fltH.Equals(fh1) {
		t.Fatalf("sealed float hist 0 mismatch: st=%d enc=%v got=%v", sfh.obs[0].st, sfh.obs[0].enc, sfh.obs[0].fltH)
	}
	if sfh.obs[1].fltH.Schema != histogram.CustomBucketsSchema || !slices.Equal(sfh.obs[1].fltH.CustomValues, fhCustom.CustomValues) {
		t.Fatalf("sealed float hist 1 custom values mismatch: got=%+v", sfh.obs[1].fltH)
	}
	if !value.IsStaleNaN(sfh.obs[2].fltH.Sum) {
		t.Fatalf("sealed float hist 2 expected StaleNaN sum, got %v", sfh.obs[2].fltH.Sum)
	}

	// Verify int histograms (schemas 3, -4, 8, -53 custom, ST).
	sih := sealed[4]
	if len(sih.obs) != 4 {
		t.Fatalf("sealed hist_int_metric obs = %d, want 4", len(sih.obs))
	}
	if sih.obs[0].intH.Schema != 3 || sih.obs[0].intH.Count != 10 {
		t.Fatalf("sealed int hist 0 mismatch: %+v", sih.obs[0].intH)
	}
	if sih.obs[1].intH.Schema != -4 || sih.obs[1].st != 1000 || sih.obs[1].enc != chunkenc.EncHistogramST {
		t.Fatalf("sealed int hist 1 mismatch: st=%d enc=%v h=%+v", sih.obs[1].st, sih.obs[1].enc, sih.obs[1].intH)
	}
	if sih.obs[2].intH.Schema != 8 || sih.obs[2].intH.Count != 7 {
		t.Fatalf("sealed int hist 2 mismatch: %+v", sih.obs[2].intH)
	}
	if sih.obs[3].intH.Schema != histogram.CustomBucketsSchema || sih.obs[3].st != 3500 || !slices.Equal(sih.obs[3].intH.CustomValues, ihCustom.CustomValues) {
		t.Fatalf("sealed int hist 3 custom mismatch: %+v", sih.obs[3].intH)
	}

	// Verify mixed float + histogram ties survived identically into .csg.
	sm := sealed[5]
	if len(sm.obs) != 3 {
		t.Fatalf("sealed mixed_tie_metric obs = %d, want 3", len(sm.obs))
	}
	if sm.obs[0].kind != csgObsHistogram || sm.obs[0].ts != 1000 {
		t.Fatalf("sealed mixed[0] mismatch: %+v", sm.obs[0])
	}
	if sm.obs[1].kind != csgObsFloat || sm.obs[1].ts != 2000 || !value.IsStaleNaN(sm.obs[1].val) {
		t.Fatalf("sealed mixed[1] mismatch: %+v", sm.obs[1])
	}
	if sm.obs[2].kind != csgObsHistogram || sm.obs[2].ts != 3000 || sm.obs[2].intH.Count != 9 {
		t.Fatalf("sealed mixed[2] mismatch: %+v", sm.obs[2])
	}

	// Verify exemplar-only batch alone still produces non-zero spool/segment timestamps.
	spoolEx, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-ex-only.s2",
		SessionUID: "sess-a",
		SegmentSeq: 8,
		CreatedAt:  baseTime,
	})
	if err != nil {
		t.Fatalf("newActiveSpool exemplar-only: %v", err)
	}
	_, err = spoolEx.appendBatch([]spoolSeriesWrite{
		{
			Labels:    makeCanonicalLabels("__name__", "pure_ex_metric", "job", "a"),
			Exemplars: []spoolExemplarInput{{TimestampMs: 0, Value: 1.5, Labels: makeCanonicalLabels("trace_id", "abc")}},
		},
	}, spoolAppendOptions{ReceivedAt: receivedAt})
	if err != nil {
		t.Fatalf("appendBatch exemplar-only: %v", err)
	}
	if !spoolEx.hasTS || spoolEx.minTS != receivedMs || spoolEx.maxTS != receivedMs {
		t.Fatalf("exemplar-only spool timestamps = (%v, %d, %d), want (true, %d, %d)",
			spoolEx.hasTS, spoolEx.minTS, spoolEx.maxTS, receivedMs, receivedMs)
	}
	_ = spoolEx.closeForSeal()
	exMetas, err := sealSpool(context.Background(), sealOptions{
		Root:            root,
		SpoolRelPath:    spoolEx.relPath,
		PublishedOffset: spoolEx.publishedOffsetBytes(),
		SegmentSeq:      spoolEx.segmentSeq,
		IngestEpochID:   spoolEx.ingestEpochID,
		MetricCounts:    spoolEx.metricCounts,
	})
	if err != nil {
		t.Fatalf("sealSpool exemplar-only: %v", err)
	}
	if !exMetas[0].Envelope.hasTS || exMetas[0].Envelope.minTS != receivedMs || exMetas[0].Envelope.maxTS != receivedMs {
		t.Fatalf("exemplar-only .csg envelope timestamps = (%v, %d, %d), want (true, %d, %d)",
			exMetas[0].Envelope.hasTS, exMetas[0].Envelope.minTS, exMetas[0].Envelope.maxTS, receivedMs, receivedMs)
	}

	// Release sealed segments cleanly.
	for _, m := range metas {
		_ = m.FileRef.MarkDeleted()
		_ = m.FileRef.Release()
	}
	if diskB.GlobalTotal() != 0 {
		t.Fatalf("diskBudget after releasing all files = %d, want 0", diskB.GlobalTotal())
	}
}

func TestActiveSpoolWindowFilteringAndBytePoolLimit(t *testing.T) {
	t.Parallel()

	root := openTestRoot(t)
	sb := newSpoolSeriesBudget(100, 100, 2)
	quota := sb.openSession()
	defer sb.closeSession(quota)

	spool, err := newActiveSpool(activeSpoolOptions{
		Root:         root,
		RelPath:      "spool-win.s2",
		SessionUID:   "sess-w",
		SegmentSeq:   1,
		SeriesBudget: sb,
		SeriesQuota:  quota,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}

	res, err := spool.appendBatch([]spoolSeriesWrite{
		{
			// All observations out of window -> must NOT consume series budget or write SERIES_DEF.
			Labels: makeCanonicalLabels("__name__", "dropped_all", "i", "1"),
			Floats: []pipeline.FloatSample{
				{TimestampMs: 500, Value: 1},
				{TimestampMs: 5000, Value: 2},
			},
			Exemplars: []spoolExemplarInput{
				{TimestampMs: 400, Value: 3},
			},
		},
		{
			// Partial valid observations.
			Labels: makeCanonicalLabels("__name__", "partial_ok", "i", "2"),
			Floats: []pipeline.FloatSample{
				{TimestampMs: 900, Value: 1},
				{TimestampMs: 1500, Value: 42},
				{TimestampMs: 2500, Value: 3},
			},
		},
	}, spoolAppendOptions{
		ReceivedAt:    time.UnixMilli(1500),
		EnforceWindow: true,
		MinAllowedTS:  1000,
		MaxAllowedTS:  2000,
	})
	if err != nil {
		t.Fatalf("appendBatch: %v", err)
	}
	if res.SeriesWritten != 1 || res.FloatsWritten != 1 || res.DroppedOutOfWin != 3 || res.DroppedFutureSkew != 2 {
		t.Fatalf("unexpected window result: %+v", res)
	}
	if spool.seriesCount != 1 || sb.globalUsed() != 1 {
		t.Fatalf("seriesCount=%d budgetUsed=%d, want 1 and 1", spool.seriesCount, sb.globalUsed())
	}

	// Verify scanSpool rejects cleanly and leaks 0 bytes when BytePool is too small.
	tinyPool := limit.NewBytePool(32<<10, 32<<10)
	_, _, err = scanSpool(context.Background(), scanSpoolOptions{
		Root:            root,
		RelPath:         spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		Mem:             tinyPool,
		SessionID:       "sess-w",
	})
	if !errors.Is(err, limit.ErrPoolLimitExceeded) && !errors.Is(err, limit.ErrPoolExhausted) {
		t.Fatalf("expected BytePool error, got %v", err)
	}
	if tinyPool.GlobalUsed() != 0 {
		t.Fatalf("BytePool leaked %d bytes on error", tinyPool.GlobalUsed())
	}
}

func TestSealSpoolRangePartitionedMultiMetric9000(t *testing.T) {
	t.Parallel()

	const (
		numMetrics       = 20
		seriesPerMetric  = 450 // 9,000 total (> default 8,192 partition threshold!)
		totalSeriesCount = numMetrics * seriesPerMetric
	)

	root := openTestRoot(t)
	diskB := newDiskBudget(256 << 20)
	baseTime := time.Date(2026, 6, 1, 14, 0, 0, 0, time.UTC)

	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-9k-multi.s2",
		SessionUID: "sess-multi",
		SegmentSeq: 10,
		CreatedAt:  baseTime,
		DiskBudget: diskB,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}

	type expectedVal struct {
		val1 float64
		val2 float64
		ex   bool
	}
	expected := make(map[string]expectedVal, totalSeriesCount)

	// Write in scrambled reverse metric order and non-monotonic series order to
	// prove partitioning + sorting restores exact (__name__ asc, labels.Compare asc).
	batch := make([]spoolSeriesWrite, 0, 500)
	flushBatch := func() {
		if len(batch) == 0 {
			return
		}
		if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
			t.Fatalf("appendBatch: %v", err)
		}
		batch = batch[:0]
	}

	for m := numMetrics - 1; m >= 0; m-- {
		metricName := fmt.Sprintf("metric_%02d_requests_total", m)
		for s := seriesPerMetric - 1; s >= 0; s-- {
			// Mix pre-underscore label name "Zone" with standard labels.
			ls := makeCanonicalLabels(
				"__name__", metricName,
				"Zone", fmt.Sprintf("z%d", s%3),
				"instance", fmt.Sprintf("inst-%04d", (s*37)%seriesPerMetric),
			)
			v1 := float64(m*1000 + s)
			v2 := v1 + 0.5
			sw := spoolSeriesWrite{
				Labels: ls,
				Floats: []pipeline.FloatSample{
					{TimestampMs: 2000, Value: v2},
					{TimestampMs: 1000, Value: -1}, // overwritten by duplicate t=1000
					{TimestampMs: 1000, Value: v1},
				},
			}
			hasEx := s%50 == 0
			if hasEx {
				sw.Exemplars = []spoolExemplarInput{
					{TimestampMs: 1500, Value: v1, Labels: makeCanonicalLabels("trace_id", fmt.Sprintf("tr-%d-%d", m, s))},
				}
			}
			expected[canonicalLabelsKey(ls)] = expectedVal{val1: v1, val2: v2, ex: hasEx}
			batch = append(batch, sw)
			if len(batch) >= 500 {
				flushBatch()
			}
		}
	}
	flushBatch()

	if spool.seriesCount != totalSeriesCount {
		t.Fatalf("spool.seriesCount = %d, want %d", spool.seriesCount, totalSeriesCount)
	}
	if err := spool.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}

	// Verify partition planner chooses >= 2 contiguous ascending partitions without exceeding 8.
	plan, err := buildPartitionPlan(context.Background(), sealOptions{
		Root:            root,
		SpoolRelPath:    spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		MetricCounts:    spool.metricCounts,
	}, totalSeriesCount, defaultSealPartitionThreshold, defaultSealMaxPartitions)
	if err != nil {
		t.Fatalf("buildPartitionPlan: %v", err)
	}
	if plan.numPartitions() < 2 || plan.numPartitions() > defaultSealMaxPartitions {
		t.Fatalf("partition count = %d, want in [2, %d]", plan.numPartitions(), defaultSealMaxPartitions)
	}

	// Seal with default 8,192 threshold.
	metas, err := sealSpool(context.Background(), sealOptions{
		Root:            root,
		SpoolRelPath:    spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		SegmentSeq:      spool.segmentSeq,
		IngestEpochID:   spool.ingestEpochID,
		MetricCounts:    spool.metricCounts,
		DiskBudget:      diskB,
		SessionUID:      spool.sessionUID,
	})
	if err != nil {
		t.Fatalf("sealSpool: %v", err)
	}
	if len(metas) != 1 {
		t.Fatalf("sealed segment count = %d, want 1", len(metas))
	}

	// Remove source spool; verify zero temp/partition files remain and diskBudget == exact .csg size.
	_ = spool.fileRef.MarkDeleted()
	_ = spool.fileRef.Release()

	files := listRootFiles(t, root)
	if !slices.Equal(files, []string{metas[0].RelPath}) {
		t.Fatalf("root files = %v, want only [%s]", files, metas[0].RelPath)
	}
	if diskB.GlobalTotal() != metas[0].Envelope.fileSize || diskB.GlobalReserved() != 0 {
		t.Fatalf("diskBudget = (used=%d, res=%d), want (%d, 0)",
			diskB.GlobalUsed(), diskB.GlobalReserved(), metas[0].Envelope.fileSize)
	}

	// Read back and verify every single series, order, sample value, and exemplar!
	sealed := readAllCSGSeries(t, root, metas)
	if len(sealed) != totalSeriesCount {
		t.Fatalf("sealed series count = %d, want %d", len(sealed), totalSeriesCount)
	}
	for _, s := range sealed {
		key := canonicalLabelsKey(s.labels)
		want, ok := expected[key]
		if !ok {
			t.Fatalf("unexpected series in sealed segment: %v", s.labels)
		}
		delete(expected, key)
		if len(s.obs) != 2 || s.obs[0].ts != 1000 || s.obs[0].val != want.val1 || s.obs[1].ts != 2000 || s.obs[1].val != want.val2 {
			t.Fatalf("series %v obs mismatch: got %+v, want (%v, %v)", s.labels, s.obs, want.val1, want.val2)
		}
		if want.ex && (s.exemplar == nil || s.exemplar.TimestampMs != 1500 || s.exemplar.Value != want.val1) {
			t.Fatalf("series %v exemplar mismatch: %+v", s.labels, s.exemplar)
		}
	}
	if len(expected) != 0 {
		t.Fatalf("%d series missing from sealed segment", len(expected))
	}
}

func TestSealSpoolSkewedSingleMetric9000(t *testing.T) {
	t.Parallel()

	const totalSeriesCount = 9_200 // single metric > default 8,192 threshold!

	root := openTestRoot(t)
	diskB := newDiskBudget(256 << 20)
	baseTime := time.Date(2026, 6, 1, 15, 0, 0, 0, time.UTC)

	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-9k-skewed.s2",
		SessionUID: "sess-skewed",
		SegmentSeq: 20,
		CreatedAt:  baseTime,
		DiskBudget: diskB,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}

	// Deterministic permutation across 9,200 series under ONE metric name,
	// mixing pre-underscore label names plus FLOAT_ST, int/float histograms,
	// and exemplars so skewed-metric sampling skips every spool frame type.
	type skewedExpect struct {
		val     float64
		st      int64
		hasHist bool
		hasEx   bool
	}
	expected := make(map[string]skewedExpect, totalSeriesCount)
	batch := make([]spoolSeriesWrite, 0, 500)
	flushBatch := func() {
		if len(batch) == 0 {
			return
		}
		if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
			t.Fatalf("appendBatch: %v", err)
		}
		batch = batch[:0]
	}

	for i := range totalSeriesCount {
		perm := (i * 4099) % totalSeriesCount // 4099 is coprime to 9200
		ls := makeCanonicalLabels(
			"__name__", "skewed_http_requests_total",
			"0_shard", fmt.Sprintf("s%02d", perm%10),
			"Zone", fmt.Sprintf("z%d", perm%4),
			"path", fmt.Sprintf("/v1/item/%05d", perm),
		)
		val := float64(perm) + 0.25
		var st int64
		if perm%7 == 0 {
			st = 500
		}
		sw := spoolSeriesWrite{
			Labels: ls,
			Floats: []pipeline.FloatSample{
				{TimestampMs: 1000, StartTimestampMs: st, Value: val - 10}, // overwritten by t=1000 below
				{TimestampMs: 1000, StartTimestampMs: st, Value: val},
			},
		}
		hasHist := false
		switch perm % 200 {
		case 0:
			hasHist = true
			sw.Histograms = []pipeline.HistogramSample{
				{TimestampMs: 2000, StartTimestampMs: 1500, Int: makeTestIntHistogram(2, histogram.NotCounterReset, 5, 1, 6.0, []int64{2, 2}, nil)},
			}
		case 1:
			hasHist = true
			sw.Histograms = []pipeline.HistogramSample{
				{TimestampMs: 2000, Float: makeTestFloatHistogram(histogram.CustomBucketsSchema, histogram.GaugeType, 4.0, 0, 8.0, []float64{1.5, 2.5}, []float64{0.5, 2.0})},
			}
		}
		hasEx := perm%150 == 0
		if hasEx {
			sw.Exemplars = []spoolExemplarInput{
				{TimestampMs: 1200, Value: val, Labels: makeCanonicalLabels("trace_id", fmt.Sprintf("sk-%05d", perm))},
			}
		}
		expected[canonicalLabelsKey(ls)] = skewedExpect{val: val, st: st, hasHist: hasHist, hasEx: hasEx}
		batch = append(batch, sw)
		if len(batch) >= 500 {
			flushBatch()
		}
	}
	flushBatch()

	if err := spool.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}

	// Prove that buildPartitionPlan produced skewed-metric label-key boundaries!
	plan, err := buildPartitionPlan(context.Background(), sealOptions{
		Root:            root,
		SpoolRelPath:    spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		MetricCounts:    spool.metricCounts,
	}, totalSeriesCount, defaultSealPartitionThreshold, defaultSealMaxPartitions)
	if err != nil {
		t.Fatalf("buildPartitionPlan: %v", err)
	}
	if len(plan.boundaries) < 1 || len(plan.boundaries[0].labels) == 0 {
		t.Fatalf("expected skewed-metric label-key splitter boundary, got %+v", plan.boundaries)
	}

	metas, err := sealSpool(context.Background(), sealOptions{
		Root:            root,
		SpoolRelPath:    spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		SegmentSeq:      spool.segmentSeq,
		IngestEpochID:   spool.ingestEpochID,
		MetricCounts:    spool.metricCounts,
		DiskBudget:      diskB,
		SessionUID:      spool.sessionUID,
	})
	if err != nil {
		t.Fatalf("sealSpool skewed: %v", err)
	}
	if len(metas) != 1 {
		t.Fatalf("sealed segment count = %d, want 1", len(metas))
	}

	_ = spool.fileRef.MarkDeleted()
	_ = spool.fileRef.Release()

	files := listRootFiles(t, root)
	if !slices.Equal(files, []string{metas[0].RelPath}) {
		t.Fatalf("stray temp files remain after skewed seal: %v", files)
	}
	if diskB.GlobalTotal() != metas[0].Envelope.fileSize || diskB.GlobalReserved() != 0 {
		t.Fatalf("diskBudget = (%d, %d), want (%d, 0)",
			diskB.GlobalUsed(), diskB.GlobalReserved(), metas[0].Envelope.fileSize)
	}

	// readAllCSGSeries strictly checks labels.Compare ascending across ALL sub-blocks!
	sealed := readAllCSGSeries(t, root, metas)
	if len(sealed) != totalSeriesCount {
		t.Fatalf("sealed skewed series count = %d, want %d", len(sealed), totalSeriesCount)
	}
	for _, s := range sealed {
		key := canonicalLabelsKey(s.labels)
		want, ok := expected[key]
		if !ok {
			t.Fatalf("unexpected skewed series: %v", s.labels)
		}
		delete(expected, key)
		wantObsLen := 1
		if want.hasHist {
			wantObsLen = 2
		}
		if len(s.obs) != wantObsLen || s.obs[0].ts != 1000 || s.obs[0].st != want.st || s.obs[0].val != want.val {
			t.Fatalf("skewed series %v mismatch: got %+v, want val=%v st=%d len=%d", s.labels, s.obs, want.val, want.st, wantObsLen)
		}
		if want.hasHist && (s.obs[1].ts != 2000 || (s.obs[1].kind != csgObsHistogram && s.obs[1].kind != csgObsFloatHistogram)) {
			t.Fatalf("skewed series %v histogram mismatch: %+v", s.labels, s.obs[1])
		}
		if want.hasEx && (s.exemplar == nil || s.exemplar.TimestampMs != 1200 || s.exemplar.Value != want.val) {
			t.Fatalf("skewed series %v exemplar mismatch: %+v", s.labels, s.exemplar)
		}
	}
	if len(expected) != 0 {
		t.Fatalf("%d skewed series missing from sealed segment", len(expected))
	}

	// Also verify mixed skewed metric surrounded by small metrics (a_small + m_skewed + z_small).
	rootMix := openTestRoot(t)
	spoolMix, err := newActiveSpool(activeSpoolOptions{
		Root:       rootMix,
		RelPath:    "spool-mixed-skewed.s2",
		SessionUID: "sess-mix",
		SegmentSeq: 21,
		CreatedAt:  baseTime,
	})
	if err != nil {
		t.Fatalf("newActiveSpool mixed skewed: %v", err)
	}
	var mixBatch []spoolSeriesWrite
	for i := range 20 {
		mixBatch = append(mixBatch, spoolSeriesWrite{
			Labels: makeCanonicalLabels("__name__", "a_small", "i", fmt.Sprintf("%02d", i)),
			Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: float64(i)}},
		})
		mixBatch = append(mixBatch, spoolSeriesWrite{
			Labels: makeCanonicalLabels("__name__", "z_small", "i", fmt.Sprintf("%02d", i)),
			Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: float64(i + 1000)}},
		})
	}
	for i := range 300 {
		mixBatch = append(mixBatch, spoolSeriesWrite{
			Labels: makeCanonicalLabels("__name__", "m_skewed", "k", fmt.Sprintf("%03d", (i*73)%300)),
			Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: float64(i + 100)}},
		})
	}
	if _, err := spoolMix.appendBatch(mixBatch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
		t.Fatalf("appendBatch mixed skewed: %v", err)
	}
	_ = spoolMix.closeForSeal()
	mixMetas, err := sealSpool(context.Background(), sealOptions{
		Root:               rootMix,
		SpoolRelPath:       spoolMix.relPath,
		PublishedOffset:    spoolMix.publishedOffsetBytes(),
		SegmentSeq:         spoolMix.segmentSeq,
		IngestEpochID:      spoolMix.ingestEpochID,
		MetricCounts:       spoolMix.metricCounts,
		PartitionThreshold: 100,
	})
	if err != nil {
		t.Fatalf("sealSpool mixed skewed: %v", err)
	}
	mixSealed := readAllCSGSeries(t, rootMix, mixMetas)
	if len(mixSealed) != 340 {
		t.Fatalf("mixed skewed sealed count = %d, want 340", len(mixSealed))
	}
	if mixSealed[0].metric != "a_small" || mixSealed[20].metric != "m_skewed" || mixSealed[320].metric != "z_small" {
		t.Fatalf("mixed skewed ordering boundaries unexpected: %q, %q, %q",
			mixSealed[0].metric, mixSealed[20].metric, mixSealed[320].metric)
	}
}

func TestSealSpoolSpillsOnMaxSegmentSeriesAndTOCCap(t *testing.T) {
	t.Parallel()

	root := openTestRoot(t)
	diskB := newDiskBudget(64 << 20)
	baseTime := time.Date(2026, 6, 1, 16, 0, 0, 0, time.UTC)

	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-spill.s2",
		SessionUID: "sess-spill",
		SegmentSeq: 100,
		CreatedAt:  baseTime,
		DiskBudget: diskB,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}

	const totalSeries = 60
	batch := make([]spoolSeriesWrite, 0, totalSeries)
	for i := range totalSeries {
		batch = append(batch, spoolSeriesWrite{
			Labels: makeCanonicalLabels(
				"__name__", fmt.Sprintf("spill_metric_%02d", i/3),
				"idx", fmt.Sprintf("%02d", i),
			),
			Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: float64(i)}},
		})
	}
	if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
		t.Fatalf("appendBatch: %v", err)
	}
	if err := spool.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}

	nextSeq := uint64(100)
	allocSeq := func() uint64 {
		nextSeq++
		return nextSeq
	}

	// Trigger BOTH partitioned path (threshold=20) AND MaxSegmentSeries spill (25/seg -> 3 segments).
	metas, err := sealSpool(context.Background(), sealOptions{
		Root:               root,
		SpoolRelPath:       spool.relPath,
		PublishedOffset:    spool.publishedOffsetBytes(),
		SegmentSeq:         spool.segmentSeq,
		IngestEpochID:      spool.ingestEpochID,
		MetricCounts:       spool.metricCounts,
		DiskBudget:         diskB,
		SessionUID:         spool.sessionUID,
		PartitionThreshold: 20,
		MaxSegmentSeries:   25,
		AllocSeq:           allocSeq,
	})
	if err != nil {
		t.Fatalf("sealSpool spill: %v", err)
	}
	if len(metas) != 3 {
		t.Fatalf("spill segment count = %d, want 3", len(metas))
	}
	if metas[0].SegmentSeq != 100 || metas[1].SegmentSeq != 101 || metas[2].SegmentSeq != 102 {
		t.Fatalf("unexpected spilled segment seqs: %d, %d, %d",
			metas[0].SegmentSeq, metas[1].SegmentSeq, metas[2].SegmentSeq)
	}

	_ = spool.fileRef.MarkDeleted()
	_ = spool.fileRef.Release()

	var totalBytes int64
	for _, m := range metas {
		totalBytes += m.Envelope.fileSize
	}
	if diskB.GlobalTotal() != totalBytes {
		t.Fatalf("diskBudget = %d, want sum of spilled segments %d", diskB.GlobalTotal(), totalBytes)
	}

	sealed := readAllCSGSeries(t, root, metas)
	if len(sealed) != totalSeries {
		t.Fatalf("total spilled series = %d, want %d", len(sealed), totalSeries)
	}

	// Also verify TOCWriteCap spill path.
	root2 := openTestRoot(t)
	spool2, err := newActiveSpool(activeSpoolOptions{
		Root:       root2,
		RelPath:    "spool-toc-spill.s2",
		SessionUID: "sess-toc",
		SegmentSeq: 200,
		CreatedAt:  baseTime,
	})
	if err != nil {
		t.Fatalf("newActiveSpool 2: %v", err)
	}
	if _, err := spool2.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
		t.Fatalf("appendBatch 2: %v", err)
	}
	_ = spool2.closeForSeal()

	nextSeq2 := uint64(200)
	metasTOC, err := sealSpool(context.Background(), sealOptions{
		Root:            root2,
		SpoolRelPath:    spool2.relPath,
		PublishedOffset: spool2.publishedOffsetBytes(),
		SegmentSeq:      spool2.segmentSeq,
		IngestEpochID:   spool2.ingestEpochID,
		MetricCounts:    spool2.metricCounts,
		TOCWriteCap:     512, // forces multiple spills across 20 metrics
		AllocSeq: func() uint64 {
			nextSeq2++
			return nextSeq2
		},
	})
	if err != nil {
		t.Fatalf("sealSpool TOC cap spill: %v", err)
	}
	if len(metasTOC) < 2 {
		t.Fatalf("expected TOC cap spill into >= 2 segments, got %d", len(metasTOC))
	}
	sealedTOC := readAllCSGSeries(t, root2, metasTOC)
	if len(sealedTOC) != totalSeries {
		t.Fatalf("TOC spilled series = %d, want %d", len(sealedTOC), totalSeries)
	}
}

func TestActiveSpoolConcurrentLiveWriteAndScanRace(t *testing.T) {
	t.Parallel()

	root := openTestRoot(t)
	diskB := newDiskBudget(64 << 20)
	baseTime := time.Date(2026, 6, 1, 17, 0, 0, 0, time.UTC)

	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-concurrent.s2",
		SessionUID: "sess-race",
		SegmentSeq: 5,
		CreatedAt:  baseTime,
		DiskBudget: diskB,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}

	const (
		numBatches   = 40
		numReaders   = 4
		seriesPerBch = 5
	)

	var (
		done    atomic.Bool
		wg      sync.WaitGroup
		errCh   = make(chan error, numReaders+1)
		scanCnt atomic.Int64
	)

	// Start concurrent lock-free readers reading up to publishedOffset.Load().
	for r := range numReaders {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			var prevTotalObs int
			var prevOffset int64
			for {
				off := spool.publishedOffsetBytes()
				if off < prevOffset {
					errCh <- fmt.Errorf("reader %d: publishedOffset regressed %d < %d", readerID, off, prevOffset)
					return
				}
				if off > 0 {
					series, rel, err := scanSpool(context.Background(), scanSpoolOptions{
						Root:            root,
						RelPath:         spool.relPath,
						PublishedOffset: off,
					})
					if err != nil {
						errCh <- fmt.Errorf("reader %d at offset %d: scanSpool error: %w", readerID, off, err)
						return
					}
					obsTotal := 0
					for _, s := range series {
						obsTotal += len(s.Observations)
					}
					rel()
					if obsTotal < prevTotalObs {
						errCh <- fmt.Errorf("reader %d: observed samples regressed %d < %d", readerID, obsTotal, prevTotalObs)
						return
					}
					prevTotalObs = obsTotal
					prevOffset = off
					scanCnt.Add(1)
				}
				if done.Load() && off == spool.publishedOffsetBytes() {
					return
				}
			}
		}(r)
	}

	// Writer goroutine continuously appending floats, FLOAT_ST, histograms, and exemplars.
	for b := range numBatches {
		ts := int64(10_000 + b*1000)
		writes := make([]spoolSeriesWrite, 0, seriesPerBch)
		for s := range seriesPerBch {
			sw := spoolSeriesWrite{
				Labels: makeCanonicalLabels("__name__", fmt.Sprintf("live_m_%d", s), "slot", fmt.Sprintf("s%d", s)),
				Floats: []pipeline.FloatSample{
					{TimestampMs: ts, StartTimestampMs: int64(b%2) * 5000, Value: float64(b*10 + s)},
				},
				Exemplars: []spoolExemplarInput{
					{TimestampMs: ts, Value: float64(b), Labels: makeCanonicalLabels("trace_id", fmt.Sprintf("tr-%d-%d", b, s))},
				},
			}
			if s == 0 {
				sw.Histograms = []pipeline.HistogramSample{
					{
						TimestampMs: ts + 500,
						Int:         makeTestIntHistogram(2, histogram.NotCounterReset, uint64(b+1), 0, float64(b+1), []int64{int64(b + 1)}, nil),
					},
				}
			}
			writes = append(writes, sw)
		}
		if _, err := spool.appendBatch(writes, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
			done.Store(true)
			wg.Wait()
			t.Fatalf("appendBatch %d: %v", b, err)
		}
	}
	done.Store(true)
	wg.Wait()

	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
	if scanCnt.Load() == 0 {
		t.Fatalf("expected concurrent readers to execute scans")
	}

	// Final scan must observe every single written observation.
	finalSeries, rel, err := scanSpool(context.Background(), scanSpoolOptions{
		Root:            root,
		RelPath:         spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
	})
	if err != nil {
		t.Fatalf("final scanSpool: %v", err)
	}
	defer rel()
	if len(finalSeries) != seriesPerBch {
		t.Fatalf("final series = %d, want %d", len(finalSeries), seriesPerBch)
	}
	// Series 0 has numBatches floats + numBatches histograms = 2*numBatches; others have numBatches.
	if len(finalSeries[0].Observations) != 2*numBatches {
		t.Fatalf("series 0 obs = %d, want %d", len(finalSeries[0].Observations), 2*numBatches)
	}
	for s := 1; s < seriesPerBch; s++ {
		if len(finalSeries[s].Observations) != numBatches {
			t.Fatalf("series %d obs = %d, want %d", s, len(finalSeries[s].Observations), numBatches)
		}
	}

	_ = spool.closeForSeal()
	_ = spool.fileRef.MarkDeleted()
	_ = spool.fileRef.Release()
	if diskB.GlobalTotal() != 0 {
		t.Fatalf("diskBudget = %d, want 0", diskB.GlobalTotal())
	}
}

func TestActiveSpoolRotationTriggersAndSeriesBudgetFlood(t *testing.T) {
	t.Parallel()

	// 1. Verify computeEffectiveSpoolMaxBytes clamping.
	if got := computeEffectiveSpoolMaxBytes(10<<30, 1); got != config.HistorySpoolMaxBytes {
		t.Fatalf("10 GiB / 1 session = %d, want 16 MiB", got)
	}
	if got := computeEffectiveSpoolMaxBytes(64<<20, 4); got != 4<<20 {
		t.Fatalf("64 MiB / 4 sessions = %d, want 4 MiB", got)
	}
	if got := computeEffectiveSpoolMaxBytes(64<<20, 32); got != 1<<20 {
		t.Fatalf("64 MiB / 32 sessions = %d, want 1 MiB clamp", got)
	}
	if got := computeEffectiveSpoolMaxBytes(64<<20, 0); got != 16<<20 {
		t.Fatalf("64 MiB / 0 sessions = %d, want 16 MiB", got)
	}

	// 2. Verify staggeredInitialSpoolInterval is deterministic and in (0, 2m].
	staggerA := staggeredInitialSpoolInterval("11111111-1111-4111-8111-111111111111", config.HistorySpoolInterval)
	staggerB := staggeredInitialSpoolInterval("22222222-2222-4222-8222-222222222222", config.HistorySpoolInterval)
	if staggerA <= 0 || staggerA > config.HistorySpoolInterval {
		t.Fatalf("staggerA = %v out of (0, %v]", staggerA, config.HistorySpoolInterval)
	}
	if staggerA == staggerB {
		t.Fatalf("expected distinct session UIDs to stagger differently, both got %v", staggerA)
	}

	// 3. Age trigger + compressed size trigger + 4x uncompressed size trigger (repetitive labels!).
	root := openTestRoot(t)
	created := time.Date(2026, 6, 1, 18, 0, 0, 0, time.UTC)

	spoolAge, err := newActiveSpool(activeSpoolOptions{
		Root:           root,
		RelPath:        "spool-age.s2",
		SessionUID:     "sess-rot",
		SegmentSeq:     1,
		CreatedAt:      created,
		RotateInterval: config.HistorySpoolInterval,
	})
	if err != nil {
		t.Fatalf("newActiveSpool age: %v", err)
	}
	if rot, _ := spoolAge.shouldRotate(created.Add(119*time.Second), 16<<20); rot {
		t.Fatalf("rotated prematurely before 2m")
	}
	if rot, reason := spoolAge.shouldRotate(created.Add(2*time.Minute), 16<<20); !rot || reason != "age" {
		t.Fatalf("expected age rotation at 2m, got (%v, %q)", rot, reason)
	}

	// 4x uncompressed size trigger: repetitive long label values compress >10x in s2!
	spoolRep, err := newActiveSpool(activeSpoolOptions{
		Root:           root,
		RelPath:        "spool-uncomp.s2",
		SessionUID:     "sess-rot",
		SegmentSeq:     2,
		CreatedAt:      created,
		RotateInterval: config.HistorySpoolInterval,
	})
	if err != nil {
		t.Fatalf("newActiveSpool uncomp: %v", err)
	}
	const capBytes int64 = 16 << 10 // 16 KiB test cap -> 4x uncompressed = 64 KiB
	repetitiveVal := strings.Repeat("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 16)
	for i := range 200 {
		_, err := spoolRep.appendBatch([]spoolSeriesWrite{
			{
				Labels: makeCanonicalLabels(
					"__name__", "repetitive_metric",
					"blob", repetitiveVal+fmt.Sprintf("-%04d", i),
				),
				Floats: []pipeline.FloatSample{{TimestampMs: int64(1000 + i), Value: float64(i)}},
			},
		}, spoolAppendOptions{ReceivedAt: created})
		if err != nil {
			t.Fatalf("appendBatch repetitive %d: %v", i, err)
		}
		if rot, reason := spoolRep.shouldRotate(created.Add(time.Second), capBytes); rot {
			if reason != "spool_size" {
				t.Fatalf("expected spool_size reason, got %q", reason)
			}
			if spoolRep.compressedBytes >= capBytes {
				t.Fatalf("wanted 4x uncompressed trigger BEFORE compressedBytes (%d) hit cap (%d)",
					spoolRep.compressedBytes, capBytes)
			}
			if spoolRep.uncompressedBytes < 4*capBytes {
				t.Fatalf("uncompressedBytes = %d, want >= %d", spoolRep.uncompressedBytes, 4*capBytes)
			}
			break
		}
	}
	if rot, reason := spoolRep.shouldRotate(created.Add(time.Second), capBytes); !rot || reason != "spool_size" {
		t.Fatalf("expected 4x uncompressed trigger to fire (comp=%d, uncomp=%d)",
			spoolRep.compressedBytes, spoolRep.uncompressedBytes)
	}

	// Compressed size trigger.
	if rot, reason := spoolRep.shouldRotate(created.Add(time.Second), spoolRep.compressedBytes); !rot || reason != "spool_size" {
		t.Fatalf("expected compressed size trigger at %d bytes, got (%v, %q)", spoolRep.compressedBytes, rot, reason)
	}

	// Verify closeForSeal nils seen and drops estRAMBytes sharply while preserving metadata.
	ramBefore := spoolRep.estRAMBytes()
	if err := spoolRep.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}
	if spoolRep.seen != nil {
		t.Fatalf("expected spool.seen == nil after closeForSeal")
	}
	if ramAfter := spoolRep.estRAMBytes(); ramAfter >= ramBefore {
		t.Fatalf("expected estRAMBytes to decrease after closeForSeal: before=%d after=%d", ramBefore, ramAfter)
	}
	if len(spoolRep.metricCounts) == 0 || spoolRep.publishedOffsetBytes() <= 0 || !spoolRep.hasTS {
		t.Fatalf("closeForSeal lost metadata required for queries/sealing")
	}

	// 4. [sample, StaleNaN] flood hitting spoolSeriesBudget + multi-session floor protection!
	// maxSeriesGlobal=50 -> globalCap=100; maxSeriesPerSession=40 -> perSessionCap=80; maxSessions=4
	// floor = min(8000, 80, 100/(2*4)=12) = 12 per session; maxBurst = 100 - 4*12 = 52.
	// So session A can acquire at most floor(12) + maxBurst(52) = 64 series, preserving
	// floor(12) for each of the other 3 sessions!
	sb := newSpoolSeriesBudget(50, 40, 4)
	qA := sb.openSession()
	defer sb.closeSession(qA)
	qB := sb.openSession()
	defer sb.closeSession(qB)

	spoolFlood, err := newActiveSpool(activeSpoolOptions{
		Root:         root,
		RelPath:      "spool-flood.s2",
		SessionUID:   "sess-flood-a",
		SegmentSeq:   3,
		CreatedAt:    created,
		SeriesBudget: sb,
		SeriesQuota:  qA,
	})
	if err != nil {
		t.Fatalf("newActiveSpool flood: %v", err)
	}

	staleNaN := math.Float64frombits(value.StaleNaN)
	var admittedSeries int
	var droppedCapObs uint64
	for i := range 90 {
		res, err := spoolFlood.appendBatch([]spoolSeriesWrite{
			{
				Labels: makeCanonicalLabels("__name__", "flood_metric", "ephemeral", fmt.Sprintf("id-%04d", i)),
				Floats: []pipeline.FloatSample{
					{TimestampMs: int64(1000 + i*10), Value: 1.0},
					{TimestampMs: int64(1001 + i*10), Value: staleNaN},
				},
			},
		}, spoolAppendOptions{ReceivedAt: created})
		if err != nil {
			t.Fatalf("flood appendBatch %d: %v", i, err)
		}
		admittedSeries += res.SeriesWritten
		droppedCapObs += res.DroppedSeriesCap
	}
	if admittedSeries != 64 {
		t.Fatalf("session A admitted = %d, want 64 (floor 12 + burst 52)", admittedSeries)
	}
	if droppedCapObs != uint64((90-64)*2) {
		t.Fatalf("droppedCapObs = %d, want %d", droppedCapObs, (90-64)*2)
	}
	// Flood MUST NOT force early rotation!
	if rot, reason := spoolFlood.shouldRotate(created.Add(time.Second), 16<<20); rot {
		t.Fatalf("series_cap flood triggered early rotation (%q)", reason)
	}

	// Existing seen series in session A MUST keep writing even at cap!
	existingRes, err := spoolFlood.appendBatch([]spoolSeriesWrite{
		{
			Labels: makeCanonicalLabels("__name__", "flood_metric", "ephemeral", "id-0000"),
			Floats: []pipeline.FloatSample{{TimestampMs: 5000, Value: 77.0}},
		},
	}, spoolAppendOptions{ReceivedAt: created})
	if err != nil {
		t.Fatalf("existing series write at cap: %v", err)
	}
	if existingRes.FloatsWritten != 1 || existingRes.DroppedSeriesCap != 0 {
		t.Fatalf("existing series at cap result = %+v, want 1 float written, 0 dropped", existingRes)
	}

	// Session B's guaranteed floor (12) MUST remain completely unstarved!
	for i := range 12 {
		if !sb.tryAcquire(qB, 1) {
			t.Fatalf("session B guaranteed floor starved at series %d", i)
		}
	}
	if sb.tryAcquire(qB, 1) {
		t.Fatalf("session B exceeded floor when burst pool was exhausted by session A")
	}

	// Closing spoolFlood releases 100% of session A's 64 series back to the budget!
	if err := spoolFlood.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal flood: %v", err)
	}
	if sb.sessionUsed(qA) != 0 {
		t.Fatalf("session A used after closeForSeal = %d, want 0", sb.sessionUsed(qA))
	}
	if sb.globalUsed() != 12 {
		t.Fatalf("global used after closing session A spool = %d, want 12 (session B only)", sb.globalUsed())
	}
	// Now session B can burst cleanly into the freed global burst pool!
	if !sb.tryAcquire(qB, 10) {
		t.Fatalf("session B could not burst after session A released spool budget")
	}
	sb.release(qB, 22)
	if sb.globalUsed() != 0 {
		t.Fatalf("globalUsed = %d, want 0", sb.globalUsed())
	}
}

func TestSealSpoolCancellationLeavesZeroTempFilesAndZeroDiskBudget(t *testing.T) {
	t.Parallel()

	root := openTestRoot(t)
	baseTime := time.Date(2026, 6, 1, 19, 0, 0, 0, time.UTC)

	// Build a spool large enough to exercise partitioned sealing + skewed metric sampling.
	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-cancel.s2",
		SessionUID: "sess-cancel",
		SegmentSeq: 50,
		CreatedAt:  baseTime,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}

	batch := make([]spoolSeriesWrite, 0, 600)
	for i := range 600 {
		batch = append(batch, spoolSeriesWrite{
			Labels: makeCanonicalLabels("__name__", "cancel_metric", "k", fmt.Sprintf("%04d", i)),
			Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: float64(i)}},
		})
	}
	if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
		t.Fatalf("appendBatch: %v", err)
	}
	if err := spool.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}

	// Subtest 1: already-cancelled context before seal starts.
	sealBudget1 := newDiskBudget(64 << 20)
	ctx1, cancel1 := context.WithCancel(context.Background())
	cancel1()
	_, err = sealSpool(ctx1, sealOptions{
		Root:               root,
		SpoolRelPath:       spool.relPath,
		PublishedOffset:    spool.publishedOffsetBytes(),
		SegmentSeq:         50,
		IngestEpochID:      spool.ingestEpochID,
		MetricCounts:       spool.metricCounts,
		DiskBudget:         sealBudget1,
		SessionUID:         spool.sessionUID,
		PartitionThreshold: 100,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if sealBudget1.GlobalTotal() != 0 {
		t.Fatalf("sealBudget1 = %d, want 0", sealBudget1.GlobalTotal())
	}

	// Subtest 2: cancel mid-seal right after first spilled segment finishes (via AllocSeq hook!).
	// Proves that BOTH already-renamed segment 1 AND in-progress partition temp files are
	// completely cleaned up and diskBudget returns to exact 0!
	sealBudget2 := newDiskBudget(64 << 20)
	ctx2, cancel2 := context.WithCancel(context.Background())
	nextSeq := uint64(50)
	_, err = sealSpool(ctx2, sealOptions{
		Root:               root,
		SpoolRelPath:       spool.relPath,
		PublishedOffset:    spool.publishedOffsetBytes(),
		SegmentSeq:         50,
		IngestEpochID:      spool.ingestEpochID,
		MetricCounts:       spool.metricCounts,
		DiskBudget:         sealBudget2,
		SessionUID:         spool.sessionUID,
		PartitionThreshold: 100, // forces partitioned temp files
		MaxSegmentSeries:   150, // forces spill mid-way through partitions
		AllocSeq: func() uint64 {
			// Cancel context right after segment 1 has already been written and renamed!
			cancel2()
			nextSeq++
			return nextSeq
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected mid-seal context.Canceled, got %v", err)
	}
	if sealBudget2.GlobalTotal() != 0 || sealBudget2.GlobalReserved() != 0 || sealBudget2.GlobalUsed() != 0 {
		t.Fatalf("sealBudget2 after mid-seal cancel = (used=%d, res=%d), want (0, 0)",
			sealBudget2.GlobalUsed(), sealBudget2.GlobalReserved())
	}

	files := listRootFiles(t, root)
	if !slices.Equal(files, []string{spool.relPath}) {
		t.Fatalf("stray files remained after mid-seal cancellation: %v", files)
	}
}

func TestScanSpoolBytePoolPreAllocAndExactRetainedFootprint(t *testing.T) {
	t.Parallel()

	root := openTestRoot(t)
	baseTime := time.Date(2026, 6, 1, 20, 0, 0, 0, time.UTC)

	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-mem.s2",
		SessionUID: "sess-mem",
		SegmentSeq: 30,
		CreatedAt:  baseTime,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}

	// Build a multi-series spool exercising floats, duplicate timestamps
	// (including superseded histogram payloads), int/float histograms,
	// older discarded exemplars, and newer replacing exemplars.
	writes := make([]spoolSeriesWrite, 0, 12)
	for i := range 12 {
		sw := spoolSeriesWrite{
			Labels: makeCanonicalLabels(
				"__name__", fmt.Sprintf("mem_metric_%02d", i%4),
				"instance", fmt.Sprintf("host-%03d.example.com", i),
				"route", fmt.Sprintf("/api/v1/resource/%03d", i),
			),
			Floats: []pipeline.FloatSample{
				{TimestampMs: 1000, Value: float64(i)},
				{TimestampMs: 1000, Value: float64(i) + 1}, // duplicate timestamp
				{TimestampMs: 2000, StartTimestampMs: 500, Value: float64(i) + 2},
				{TimestampMs: 3000, Value: float64(i) + 3},
				{TimestampMs: 4000, Value: float64(i) + 4},
				{TimestampMs: 5000, Value: float64(i) + 5}, // forces acc.obs slice capacity growth (>4)
			},
			Histograms: []pipeline.HistogramSample{
				// Superseded int histogram at t=6000 (replaced by float histogram below).
				{TimestampMs: 6000, Int: makeTestIntHistogram(2, histogram.UnknownCounterReset, 10, 1, 15.0, []int64{3, 4, 2}, nil)},
				{TimestampMs: 6000, Float: makeTestFloatHistogram(2, histogram.CounterReset, 12.0, 2.0, 20.0, []float64{5.0, 5.0}, nil)},
			},
			Exemplars: []spoolExemplarInput{
				{TimestampMs: 2500, Value: 1.5, Labels: makeCanonicalLabels("trace_id", "initial-long-trace-identifier-0001")},
				{TimestampMs: 2000, Value: 1.0, Labels: makeCanonicalLabels("trace_id", "older-discarded-trace")},
				{TimestampMs: 2500, Value: 2.5, Labels: makeCanonicalLabels("trace_id", "winner")},
			},
		}
		writes = append(writes, sw)
	}
	if _, err := spool.appendBatch(writes, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
		t.Fatalf("appendBatch: %v", err)
	}
	if err := spool.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}

	// 1. Generous BytePool: verify exact retained Go-heap footprint on return and 0 after release.
	generous := limit.NewBytePool(4<<20, 4<<20)
	series, rel, err := scanSpool(context.Background(), scanSpoolOptions{
		Root:            root,
		RelPath:         spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		Mem:             generous,
		SessionID:       "sess-mem",
	})
	if err != nil {
		t.Fatalf("scanSpool generous: %v", err)
	}
	wantRetained := exactScannedSeriesHeapBytes(series)
	if generous.GlobalUsed() != wantRetained {
		t.Fatalf("GlobalUsed after scanSpool = %d, want exact retained %d", generous.GlobalUsed(), wantRetained)
	}
	rel()
	if generous.GlobalUsed() != 0 {
		t.Fatalf("GlobalUsed after release = %d, want 0", generous.GlobalUsed())
	}

	// 2. Sweep tight mid-scan caps strictly above the initial reader scratch
	// (spoolReadBufBytes + spoolS2BlockSize) so decode starts, allocates
	// partial state, and exhausts BytePool at multiple mid-scan allocation
	// sites (labels, histograms, acc.obs growth, exemplars, final out/deduped).
	const readerScratch = int64(spoolReadBufBytes + spoolS2BlockSize)
	rejectedCount := 0
	for extra := int64(32); extra <= wantRetained; extra += 384 {
		capBytes := readerScratch + extra
		tight := limit.NewBytePool(capBytes, capBytes)
		_, _, err := scanSpool(context.Background(), scanSpoolOptions{
			Root:            root,
			RelPath:         spool.relPath,
			PublishedOffset: spool.publishedOffsetBytes(),
			Mem:             tight,
			SessionID:       "sess-mem",
		})
		if err != nil {
			if !errors.Is(err, limit.ErrPoolExhausted) && !errors.Is(err, limit.ErrPoolLimitExceeded) {
				t.Fatalf("cap=%d: expected BytePool error, got %v", capBytes, err)
			}
			rejectedCount++
		}
		if err == nil {
			t.Fatalf("cap=%d (readerScratch+%d <= peak): expected exhaustion before succeeding", capBytes, extra)
		}
		if tight.GlobalUsed() != 0 {
			t.Fatalf("cap=%d: BytePool leaked %d bytes on mid-scan exhaustion", capBytes, tight.GlobalUsed())
		}
	}
	if rejectedCount == 0 {
		t.Fatalf("expected at least one mid-scan BytePool exhaustion")
	}
}

func TestScanSpoolCorruptAndTruncatedFrames(t *testing.T) {
	t.Parallel()

	root := openTestRoot(t)
	baseTime := time.Date(2026, 6, 1, 21, 0, 0, 0, time.UTC)

	// Helper to verify errCorruptSpool and zero BytePool leak.
	assertCorrupt := func(t *testing.T, relPath string, offset int64, mem *limit.BytePool) {
		t.Helper()
		_, _, err := scanSpool(context.Background(), scanSpoolOptions{
			Root:            root,
			RelPath:         relPath,
			PublishedOffset: offset,
			Mem:             mem,
			SessionID:       "sess-corrupt",
		})
		if !errors.Is(err, errCorruptSpool) {
			t.Fatalf("expected errCorruptSpool for %s, got %v", relPath, err)
		}
		if mem != nil && mem.GlobalUsed() != 0 {
			t.Fatalf("BytePool leaked %d bytes on corrupt spool %s", mem.GlobalUsed(), relPath)
		}
	}

	t.Run("bad s2 bytes", func(t *testing.T) {
		f, err := root.OpenFile("bad-s2.s2", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatalf("create bad-s2.s2: %v", err)
		}
		n, _ := f.Write([]byte("definitely-not-an-s2-framed-stream-payload"))
		_ = f.Close()
		assertCorrupt(t, "bad-s2.s2", int64(n), limit.NewBytePool(1<<20, 1<<20))
	})

	t.Run("truncated PublishedOffset", func(t *testing.T) {
		spool, err := newActiveSpool(activeSpoolOptions{
			Root:       root,
			RelPath:    "valid-for-trunc.s2",
			SessionUID: "sess-corrupt",
			SegmentSeq: 1,
			CreatedAt:  baseTime,
		})
		if err != nil {
			t.Fatalf("newActiveSpool: %v", err)
		}
		_, err = spool.appendBatch([]spoolSeriesWrite{
			{
				Labels: makeCanonicalLabels("__name__", "trunc_metric", "k", "v"),
				Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: 1.0}},
			},
		}, spoolAppendOptions{ReceivedAt: baseTime})
		if err != nil {
			t.Fatalf("appendBatch: %v", err)
		}
		_ = spool.closeForSeal()
		fullOff := spool.publishedOffsetBytes()
		// Mid-stream-header truncation (5 B) and mid-block truncation (fullOff - 3).
		assertCorrupt(t, spool.relPath, 5, limit.NewBytePool(1<<20, 1<<20))
		assertCorrupt(t, spool.relPath, fullOff-3, limit.NewBytePool(1<<20, 1<<20))
	})

	t.Run("unknown frame tag", func(t *testing.T) {
		raw := []byte{99, 0, 0, 0, 0}
		off := writeRawS2Spool(t, root, "bad-tag.s2", raw)
		assertCorrupt(t, "bad-tag.s2", off, limit.NewBytePool(1<<20, 1<<20))
	})

	t.Run("unknown localID", func(t *testing.T) {
		raw := appendFloatFrame(nil, 42, pipeline.FloatSample{TimestampMs: 1000, Value: 1.0})
		off := writeRawS2Spool(t, root, "bad-localid.s2", raw)
		assertCorrupt(t, "bad-localid.s2", off, limit.NewBytePool(1<<20, 1<<20))
	})

	t.Run("non-canonical labels in SERIES_DEF", func(t *testing.T) {
		// Unsorted label names ("z" before "__name__").
		raw, err := appendSeriesDefFrame(nil, 0, []pipeline.LabelPair{
			{Name: "z", Value: "1"},
			{Name: "__name__", Value: "m"},
		})
		if err != nil {
			t.Fatalf("appendSeriesDefFrame: %v", err)
		}
		off := writeRawS2Spool(t, root, "bad-unsorted.s2", raw)
		assertCorrupt(t, "bad-unsorted.s2", off, limit.NewBytePool(1<<20, 1<<20))

		// Missing __name__.
		rawNoName, err := appendSeriesDefFrame(nil, 0, []pipeline.LabelPair{
			{Name: "a", Value: "1"},
		})
		if err != nil {
			t.Fatalf("appendSeriesDefFrame no name: %v", err)
		}
		offNoName := writeRawS2Spool(t, root, "bad-noname.s2", rawNoName)
		assertCorrupt(t, "bad-noname.s2", offNoName, limit.NewBytePool(1<<20, 1<<20))
	})

	// Tight pool sized ONLY for reader scratch + 64 bytes: if corrupt count
	// caps were NOT enforced BEFORE BytePool reservation, these cases would
	// return ErrPoolExhausted instead of errCorruptSpool!
	const tightCap = int64(spoolReadBufBytes + spoolS2BlockSize + 64)

	t.Run("oversized SERIES_DEF label count rejected before BytePool", func(t *testing.T) {
		var raw []byte
		raw = append(raw, spoolTagSeriesDef)
		raw = binary.LittleEndian.AppendUint32(raw, 0)
		raw = binary.LittleEndian.AppendUint16(raw, config.MaxLabelsPerSeries+1)
		off := writeRawS2Spool(t, root, "bad-series-labels.s2", raw)
		assertCorrupt(t, "bad-series-labels.s2", off, limit.NewBytePool(tightCap, tightCap))

		var rawZero []byte
		rawZero = append(rawZero, spoolTagSeriesDef)
		rawZero = binary.LittleEndian.AppendUint32(rawZero, 0)
		rawZero = binary.LittleEndian.AppendUint16(rawZero, 0)
		offZero := writeRawS2Spool(t, root, "bad-series-zero-labels.s2", rawZero)
		assertCorrupt(t, "bad-series-zero-labels.s2", offZero, limit.NewBytePool(tightCap, tightCap))
	})

	t.Run("oversized EXEMPLAR label count rejected before BytePool", func(t *testing.T) {
		raw, _ := appendSeriesDefFrame(nil, 0, makeCanonicalLabels("__name__", "m"))
		raw = append(raw, spoolTagExemplar)
		raw = binary.LittleEndian.AppendUint32(raw, 0)
		raw = binary.LittleEndian.AppendUint64(raw, 1000)
		raw = binary.LittleEndian.AppendUint64(raw, math.Float64bits(1.0))
		raw = binary.LittleEndian.AppendUint16(raw, config.MaxExemplarLabels+1)
		off := writeRawS2Spool(t, root, "bad-ex-labels.s2", raw)
		// Pool allows reader + SERIES_DEF + 64 B (well below 33 * sizeof(LabelPair) = 1056 B).
		mem := limit.NewBytePool(tightCap+512, tightCap+512)
		assertCorrupt(t, "bad-ex-labels.s2", off, mem)
	})

	t.Run("oversized HIST spans, buckets, and custom values rejected before BytePool", func(t *testing.T) {
		makeCorruptHist := func(posSpanN, negSpanN, posBktN, negBktN, customN uint32) []byte {
			raw, _ := appendSeriesDefFrame(nil, 0, makeCanonicalLabels("__name__", "h"))
			raw = append(raw, spoolTagHist)
			raw = binary.LittleEndian.AppendUint32(raw, 0) // localID
			var fixed [53]byte
			raw = append(raw, fixed[:]...)
			raw = binary.LittleEndian.AppendUint32(raw, posSpanN)
			if posSpanN <= config.MaxHistogramSpansPerSide {
				raw = binary.LittleEndian.AppendUint32(raw, negSpanN)
				if negSpanN <= config.MaxHistogramSpansPerSide {
					raw = binary.LittleEndian.AppendUint32(raw, posBktN)
					if posBktN <= config.MaxHistogramBucketsPerSample {
						for range posBktN {
							raw = binary.LittleEndian.AppendUint64(raw, 0)
						}
						raw = binary.LittleEndian.AppendUint32(raw, negBktN)
						if negBktN <= config.MaxHistogramBucketsPerSample && uint64(posBktN)+uint64(negBktN) <= config.MaxHistogramBucketsPerSample {
							raw = binary.LittleEndian.AppendUint32(raw, customN)
						}
					}
				}
			}
			return raw
		}

		cases := []struct {
			name string
			raw  []byte
		}{
			{"posSpans", makeCorruptHist(config.MaxHistogramSpansPerSide+1, 0, 0, 0, 0)},
			{"negSpans", makeCorruptHist(0, config.MaxHistogramSpansPerSide+1, 0, 0, 0)},
			{"posBuckets", makeCorruptHist(0, 0, config.MaxHistogramBucketsPerSample+1, 0, 0)},
			{"combinedBuckets", makeCorruptHist(0, 0, 600, 500, 0)},
			{"customValues", makeCorruptHist(0, 0, 0, 0, config.MaxCustomValuesPerSample+1)},
		}
		for _, tc := range cases {
			rel := "bad-hist-" + tc.name + ".s2"
			off := writeRawS2Spool(t, root, rel, tc.raw)
			// Small pool: enough for SERIES_DEF (and 600*8=4800 B for combinedBuckets)
			// but far below the oversized cap that should fail before reserving.
			mem := limit.NewBytePool(tightCap+6144, tightCap+6144)
			assertCorrupt(t, rel, off, mem)
		}
	})
}

func TestSealSpoolPreservesSessionSubdirectoryOnSharedRoot(t *testing.T) {
	t.Parallel()

	root := openTestRoot(t)
	if err := root.Mkdir("sessions", 0o700); err != nil {
		t.Fatalf("mkdir sessions: %v", err)
	}
	if err := root.Mkdir("sessions/uid-alpha", 0o700); err != nil {
		t.Fatalf("mkdir uid-alpha: %v", err)
	}
	if err := root.Mkdir("sessions/uid-beta", 0o700); err != nil {
		t.Fatalf("mkdir uid-beta: %v", err)
	}

	diskB := newDiskBudget(64 << 20)
	baseTime := time.Date(2026, 6, 1, 22, 0, 0, 0, time.UTC)

	writeAndSealSession := func(uid, metricPrefix string, valOffset float64) []sealedSegmentMeta {
		spoolPath := "sessions/" + uid + "/spool-1.s2"
		spool, err := newActiveSpool(activeSpoolOptions{
			Root:       root,
			RelPath:    spoolPath,
			SessionUID: uid,
			SegmentSeq: 1, // identical SegmentSeq across both sessions!
			CreatedAt:  baseTime,
			DiskBudget: diskB,
		})
		if err != nil {
			t.Fatalf("newActiveSpool(%s): %v", uid, err)
		}

		batch := make([]spoolSeriesWrite, 0, 40)
		for i := range 40 {
			batch = append(batch, spoolSeriesWrite{
				Labels: makeCanonicalLabels("__name__", metricPrefix+"_metric", "k", fmt.Sprintf("%03d", i)),
				Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: valOffset + float64(i)}},
			})
		}
		if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
			t.Fatalf("appendBatch(%s): %v", uid, err)
		}
		if err := spool.closeForSeal(); err != nil {
			t.Fatalf("closeForSeal(%s): %v", uid, err)
		}

		metas, err := sealSpool(context.Background(), sealOptions{
			Root:               root,
			SpoolRelPath:       spoolPath,
			PublishedOffset:    spool.publishedOffsetBytes(),
			SegmentSeq:         1,
			IngestEpochID:      spool.ingestEpochID,
			MetricCounts:       spool.metricCounts,
			DiskBudget:         diskB,
			SessionUID:         uid,
			PartitionThreshold: 10, // exercises partitioned temp files inside session subdir!
		})
		if err != nil {
			t.Fatalf("sealSpool(%s): %v", uid, err)
		}
		_ = spool.fileRef.MarkDeleted()
		_ = spool.fileRef.Release()
		return metas
	}

	metasA := writeAndSealSession("uid-alpha", "alpha", 100)
	metasB := writeAndSealSession("uid-beta", "beta", 200)

	if len(metasA) != 1 || metasA[0].RelPath != "sessions/uid-alpha/seg-1.csg" {
		t.Fatalf("metasA RelPath = %+v, want sessions/uid-alpha/seg-1.csg", metasA)
	}
	if len(metasB) != 1 || metasB[0].RelPath != "sessions/uid-beta/seg-1.csg" {
		t.Fatalf("metasB RelPath = %+v, want sessions/uid-beta/seg-1.csg", metasB)
	}

	// Shared root MUST have ZERO .csg, .tmp, or partition files at root!
	if rootFiles := listRootFiles(t, root); !slices.Equal(rootFiles, []string{"sessions"}) {
		t.Fatalf("root files = %v, want only [sessions]", rootFiles)
	}
	if filesA := listRootSubdirFiles(t, root, "sessions/uid-alpha"); !slices.Equal(filesA, []string{"seg-1.csg"}) {
		t.Fatalf("uid-alpha files = %v, want [seg-1.csg]", filesA)
	}
	if filesB := listRootSubdirFiles(t, root, "sessions/uid-beta"); !slices.Equal(filesB, []string{"seg-1.csg"}) {
		t.Fatalf("uid-beta files = %v, want [seg-1.csg]", filesB)
	}

	// Verify both sessions' sealed segments contain their own independent data.
	seriesA := readAllCSGSeries(t, root, metasA)
	seriesB := readAllCSGSeries(t, root, metasB)
	if len(seriesA) != 40 || seriesA[0].metric != "alpha_metric" || seriesA[0].obs[0].val != 100 {
		t.Fatalf("session alpha data mismatch: len=%d first=%+v", len(seriesA), seriesA[0])
	}
	if len(seriesB) != 40 || seriesB[0].metric != "beta_metric" || seriesB[0].obs[0].val != 200 {
		t.Fatalf("session beta data mismatch: len=%d first=%+v", len(seriesB), seriesB[0])
	}

	wantDisk := metasA[0].Envelope.fileSize + metasB[0].Envelope.fileSize
	if diskB.GlobalTotal() != wantDisk || diskB.GlobalReserved() != 0 {
		t.Fatalf("diskBudget = (%d, %d), want (%d, 0)", diskB.GlobalUsed(), diskB.GlobalReserved(), wantDisk)
	}
}

func TestSealSpoolMaxPartitionsUpperBoundClamp(t *testing.T) {
	t.Parallel()

	root := openTestRoot(t)
	baseTime := time.Date(2026, 6, 1, 23, 0, 0, 0, time.UTC)

	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-clamp.s2",
		SessionUID: "sess-clamp",
		SegmentSeq: 77,
		CreatedAt:  baseTime,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}

	const (
		numMetrics      = 20
		seriesPerMetric = 5
		totalSeries     = numMetrics * seriesPerMetric
	)
	batch := make([]spoolSeriesWrite, 0, totalSeries)
	for m := range numMetrics {
		for s := range seriesPerMetric {
			batch = append(batch, spoolSeriesWrite{
				Labels: makeCanonicalLabels(
					"__name__", fmt.Sprintf("clamp_m_%02d", m),
					"s", fmt.Sprintf("%02d", s),
				),
				Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: float64(m*100 + s)}},
			})
		}
	}
	if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
		t.Fatalf("appendBatch: %v", err)
	}
	if err := spool.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}

	// Pass MaxPartitions: 300 (> 255 uint8 wraparound threshold and > 8 FD cap).
	plan, err := buildPartitionPlan(context.Background(), sealOptions{
		Root:            root,
		SpoolRelPath:    spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		MetricCounts:    spool.metricCounts,
	}, totalSeries, 5, 300)
	if err != nil {
		t.Fatalf("buildPartitionPlan: %v", err)
	}
	if plan.numPartitions() != defaultSealMaxPartitions {
		t.Fatalf("plan.numPartitions() with MaxPartitions=300 = %d, want clamped %d",
			plan.numPartitions(), defaultSealMaxPartitions)
	}

	metas, err := sealSpool(context.Background(), sealOptions{
		Root:               root,
		SpoolRelPath:       spool.relPath,
		PublishedOffset:    spool.publishedOffsetBytes(),
		SegmentSeq:         spool.segmentSeq,
		IngestEpochID:      spool.ingestEpochID,
		MetricCounts:       spool.metricCounts,
		PartitionThreshold: 5,
		MaxPartitions:      300,
	})
	if err != nil {
		t.Fatalf("sealSpool MaxPartitions=300: %v", err)
	}
	sealed := readAllCSGSeries(t, root, metas)
	if len(sealed) != totalSeries {
		t.Fatalf("sealed series count = %d, want %d", len(sealed), totalSeries)
	}
}
