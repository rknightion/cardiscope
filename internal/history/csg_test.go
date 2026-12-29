// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// These ReaderAt adapters let format tests exercise the CSG decoders without a
// segmentReader's file cache or read-ahead.
func readTOC(r io.ReaderAt, env csgEnvelope, pool *zstdCodecPool, mem *limit.BytePool) (*csgTOC, func(), error) {
	return readTOCWithReader(func(dst []byte, off int64) error {
		return readFullAt(r, dst, off)
	}, env, pool, mem)
}

// Pass metricCount >= 0 when the exact count is known (including zero), or < 0
// when unknown.
func readPostings(r io.ReaderAt, env csgEnvelope, metricCount int, pool *zstdCodecPool, mem *limit.BytePool) (*csgPostings, func(), error) {
	return readPostingsWithReader(func(dst []byte, off int64) error {
		return readFullAt(r, dst, off)
	}, env, metricCount, pool, mem)
}

func readSubIndex(r io.ReaderAt, env csgEnvelope, ref csgSubBlockRef, pool *zstdCodecPool, mem *limit.BytePool) (*csgSubIndex, func(), error) {
	return readSubIndexWithReader(func(dst []byte, off int64) error {
		return readFullAt(r, dst, off)
	}, env, ref, pool, mem)
}

func readChunkBytes(r io.ReaderAt, env csgEnvelope, ref csgSubBlockRef, desc csgChunkDesc, mem *limit.BytePool) ([]byte, func(), error) {
	return readChunkBytesWithReader(func(dst []byte, off int64) error {
		return readFullAt(r, dst, off)
	}, env, ref, desc, mem)
}

func openTestRoot(t *testing.T) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatalf("os.OpenRoot: %v", err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

func makeCanonicalLabels(pairs ...string) []pipeline.LabelPair {
	if len(pairs)%2 != 0 {
		panic("odd number of label arguments")
	}
	out := make([]pipeline.LabelPair, 0, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		out = append(out, pipeline.LabelPair{Name: pairs[i], Value: pairs[i+1]})
	}
	slices.SortFunc(out, func(a, b pipeline.LabelPair) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func toPromLabels(ls []pipeline.LabelPair) labels.Labels {
	b := labels.NewScratchBuilder(len(ls))
	for _, lp := range ls {
		b.Add(lp.Name, lp.Value)
	}
	b.Sort()
	return b.Labels()
}

type decodedObservation struct {
	kind  csgObsKind
	ts    int64
	st    int64
	val   float64
	intH  *histogram.Histogram
	fltH  *histogram.FloatHistogram
	enc   chunkenc.Encoding
	reset chunkenc.CounterResetHeader
}

func readAllSeriesObservations(
	t *testing.T,
	r io.ReaderAt,
	env csgEnvelope,
	ref csgSubBlockRef,
	chunks []csgChunkDesc,
) []decodedObservation {
	t.Helper()
	var out []decodedObservation
	for _, cd := range chunks {
		raw, rel, err := readChunkBytes(r, env, ref, cd, nil)
		if err != nil {
			t.Fatalf("readChunkBytes: %v", err)
		}
		chk, err := decodeCSGChunk(cd.enc, raw)
		rel()
		if err != nil {
			t.Fatalf("decodeCSGChunk: %v", err)
		}
		if chk.NumSamples() > config.HistoryChunkMaxSamples {
			t.Fatalf("chunk sample count = %d, exceeds max %d", chk.NumSamples(), config.HistoryChunkMaxSamples)
		}
		var hdr chunkenc.CounterResetHeader
		switch c := chk.(type) {
		case *chunkenc.HistogramChunk:
			hdr = c.GetCounterResetHeader()
		case *chunkenc.HistogramSTChunk:
			hdr = c.GetCounterResetHeader()
		case *chunkenc.FloatHistogramChunk:
			hdr = c.GetCounterResetHeader()
		case *chunkenc.FloatHistogramSTChunk:
			hdr = c.GetCounterResetHeader()
		}

		it := chk.Iterator(nil)
		for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
			switch vt {
			case chunkenc.ValFloat:
				ts, v := it.At()
				out = append(out, decodedObservation{
					kind: csgObsFloat,
					ts:   ts,
					st:   it.AtST(),
					val:  v,
					enc:  cd.enc,
				})
			case chunkenc.ValHistogram:
				ts, h := it.AtHistogram(nil)
				out = append(out, decodedObservation{
					kind:  csgObsHistogram,
					ts:    ts,
					st:    it.AtST(),
					intH:  h.Copy(),
					enc:   cd.enc,
					reset: hdr,
				})
			case chunkenc.ValFloatHistogram:
				ts, fh := it.AtFloatHistogram(nil)
				out = append(out, decodedObservation{
					kind:  csgObsFloatHistogram,
					ts:    ts,
					st:    it.AtST(),
					fltH:  fh.Copy(),
					enc:   cd.enc,
					reset: hdr,
				})
			default:
				t.Fatalf("unexpected value type %v", vt)
			}
		}
		if err := it.Err(); err != nil {
			t.Fatalf("chunk iterator err: %v", err)
		}
	}
	return out
}

func makeIntHistogram(schema int32, zeroThresh float64, count, zeroCount uint64, sum float64, resetHint histogram.CounterResetHint, posSpans []histogram.Span, posDeltas []int64, customVals []float64) *histogram.Histogram {
	return &histogram.Histogram{
		CounterResetHint: resetHint,
		Schema:           schema,
		ZeroThreshold:    zeroThresh,
		ZeroCount:        zeroCount,
		Count:            count,
		Sum:              sum,
		PositiveSpans:    posSpans,
		PositiveBuckets:  posDeltas,
		CustomValues:     customVals,
	}
}

func makeFloatHistogram(schema int32, zeroThresh, count, zeroCount, sum float64, resetHint histogram.CounterResetHint, posSpans []histogram.Span, posCounts []float64, customVals []float64) *histogram.FloatHistogram {
	return &histogram.FloatHistogram{
		CounterResetHint: resetHint,
		Schema:           schema,
		ZeroThreshold:    zeroThresh,
		ZeroCount:        zeroCount,
		Count:            count,
		Sum:              sum,
		PositiveSpans:    posSpans,
		PositiveBuckets:  posCounts,
		CustomValues:     customVals,
	}
}

func assertIntHistogramEqual(t *testing.T, idx int, want, got *histogram.Histogram) {
	t.Helper()
	if value.IsStaleNaN(want.Sum) {
		if !value.IsStaleNaN(got.Sum) || math.Float64bits(got.Sum) != value.StaleNaN {
			t.Fatalf("sample[%d]: want StaleNaN histogram sum (0x%x), got 0x%x", idx, value.StaleNaN, math.Float64bits(got.Sum))
		}
		return
	}
	if want.Schema != got.Schema {
		t.Fatalf("sample[%d]: schema = %d, want %d", idx, got.Schema, want.Schema)
	}
	if math.Float64bits(want.ZeroThreshold) != math.Float64bits(got.ZeroThreshold) {
		t.Fatalf("sample[%d]: ZeroThreshold = %g, want %g", idx, got.ZeroThreshold, want.ZeroThreshold)
	}
	if want.Count != got.Count || want.ZeroCount != got.ZeroCount {
		t.Fatalf("sample[%d]: count/zeroCount = %d/%d, want %d/%d", idx, got.Count, got.ZeroCount, want.Count, want.ZeroCount)
	}
	if math.Float64bits(want.Sum) != math.Float64bits(got.Sum) {
		t.Fatalf("sample[%d]: sum = %g (0x%x), want %g (0x%x)", idx, got.Sum, math.Float64bits(got.Sum), want.Sum, math.Float64bits(want.Sum))
	}
	if !slices.Equal(want.CustomValues, got.CustomValues) {
		t.Fatalf("sample[%d]: customValues = %v, want %v", idx, got.CustomValues, want.CustomValues)
	}
	// Compare effective non-zero bucket counts (chunkenc may insert zero-valued
	// padding buckets during span recoding, which represent identical histogram density).
	wCopy := want.Copy().Compact(0)
	gCopy := got.Copy().Compact(0)
	if !slices.Equal(wCopy.PositiveSpans, gCopy.PositiveSpans) || !slices.Equal(wCopy.PositiveBuckets, gCopy.PositiveBuckets) {
		t.Fatalf("sample[%d]: positive buckets mismatch:\nwant spans=%v deltas=%v\ngot  spans=%v deltas=%v",
			idx, wCopy.PositiveSpans, wCopy.PositiveBuckets, gCopy.PositiveSpans, gCopy.PositiveBuckets)
	}
	if !slices.Equal(wCopy.NegativeSpans, gCopy.NegativeSpans) || !slices.Equal(wCopy.NegativeBuckets, gCopy.NegativeBuckets) {
		t.Fatalf("sample[%d]: negative buckets mismatch:\nwant spans=%v deltas=%v\ngot  spans=%v deltas=%v",
			idx, wCopy.NegativeSpans, wCopy.NegativeBuckets, gCopy.NegativeSpans, gCopy.NegativeBuckets)
	}
}

func assertFloatHistogramEqual(t *testing.T, idx int, want, got *histogram.FloatHistogram) {
	t.Helper()
	if value.IsStaleNaN(want.Sum) {
		if !value.IsStaleNaN(got.Sum) || math.Float64bits(got.Sum) != value.StaleNaN {
			t.Fatalf("sample[%d]: want StaleNaN float histogram sum (0x%x), got 0x%x", idx, value.StaleNaN, math.Float64bits(got.Sum))
		}
		return
	}
	if want.Schema != got.Schema {
		t.Fatalf("sample[%d]: schema = %d, want %d", idx, got.Schema, want.Schema)
	}
	if math.Float64bits(want.ZeroThreshold) != math.Float64bits(got.ZeroThreshold) {
		t.Fatalf("sample[%d]: ZeroThreshold = %g, want %g", idx, got.ZeroThreshold, want.ZeroThreshold)
	}
	if math.Float64bits(want.Count) != math.Float64bits(got.Count) || math.Float64bits(want.ZeroCount) != math.Float64bits(got.ZeroCount) {
		t.Fatalf("sample[%d]: count/zeroCount = %g/%g, want %g/%g", idx, got.Count, got.ZeroCount, want.Count, want.ZeroCount)
	}
	if math.Float64bits(want.Sum) != math.Float64bits(got.Sum) {
		t.Fatalf("sample[%d]: sum = %g (0x%x), want %g (0x%x)", idx, got.Sum, math.Float64bits(got.Sum), want.Sum, math.Float64bits(want.Sum))
	}
	if !slices.Equal(want.CustomValues, got.CustomValues) {
		t.Fatalf("sample[%d]: customValues = %v, want %v", idx, got.CustomValues, want.CustomValues)
	}
	wCopy := want.Copy().Compact(0)
	gCopy := got.Copy().Compact(0)
	if !slices.Equal(wCopy.PositiveSpans, gCopy.PositiveSpans) || !slices.Equal(wCopy.PositiveBuckets, gCopy.PositiveBuckets) {
		t.Fatalf("sample[%d]: positive float buckets mismatch:\nwant spans=%v counts=%v\ngot  spans=%v counts=%v",
			idx, wCopy.PositiveSpans, wCopy.PositiveBuckets, gCopy.PositiveSpans, gCopy.PositiveBuckets)
	}
	if !slices.Equal(wCopy.NegativeSpans, gCopy.NegativeSpans) || !slices.Equal(wCopy.NegativeBuckets, gCopy.NegativeBuckets) {
		t.Fatalf("sample[%d]: negative float buckets mismatch:\nwant spans=%v counts=%v\ngot  spans=%v counts=%v",
			idx, wCopy.NegativeSpans, wCopy.NegativeBuckets, gCopy.NegativeSpans, gCopy.NegativeBuckets)
	}
}

func assertFloatValueEqual(t *testing.T, idx int, want, got float64) {
	t.Helper()
	switch {
	case value.IsStaleNaN(want):
		if !value.IsStaleNaN(got) || math.Float64bits(got) != value.StaleNaN {
			t.Fatalf("sample[%d]: want StaleNaN 0x%x, got 0x%x", idx, value.StaleNaN, math.Float64bits(got))
		}
	case math.IsNaN(want):
		if !math.IsNaN(got) {
			t.Fatalf("sample[%d]: want ordinary NaN, got %g", idx, got)
		}
		if value.IsStaleNaN(got) {
			t.Fatalf("sample[%d]: ordinary NaN mutated into StaleNaN", idx)
		}
	default:
		if math.Float64bits(want) != math.Float64bits(got) {
			t.Fatalf("sample[%d]: got %g (0x%x), want %g (0x%x)", idx, got, math.Float64bits(got), want, math.Float64bits(want))
		}
	}
}

type countingReaderAt struct {
	r     io.ReaderAt
	calls int
	bytes int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls++
	n, err := c.r.ReadAt(p, off)
	c.bytes += int64(n)
	return n, err
}

func TestCSGLosslessRoundTripFloatsHistogramsMixedAndExemplars(t *testing.T) {
	root := openTestRoot(t)
	const relPath = "seg-roundtrip.csg"

	staleVal := math.Float64frombits(value.StaleNaN)
	normalNaN := math.Float64frombits(value.NormalNaN)
	negZero := math.Copysign(0, -1)

	// 1. Float series with StartTimestampMs == 0 (EncXOR), special IEEE-754 values, and > 120 samples.
	floatNoST := make([]csgObservation, 0, 265)
	specials := []float64{0.0, negZero, 42.5, math.Inf(1), math.Inf(-1), normalNaN, staleVal, -123.456}
	for i := range 265 {
		v := float64(i) * 1.25
		if i < len(specials) {
			v = specials[i]
		}
		floatNoST = append(floatNoST, csgObservation{
			Kind:        csgObsFloat,
			TimestampMs: 1_700_000_000_000 + int64(i)*15_000,
			Value:       v,
		})
	}

	// 2. Float series with StartTimestampMs != 0 (EncXOR2), including mixed st == 0 and st != 0 + specials.
	floatWithST := make([]csgObservation, 0, 140)
	for i := range 140 {
		st := int64(1_699_999_000_000)
		if i == 0 || i == 5 {
			st = 0 // mix st==0 and st!=0 inside same EncXOR2 chunk
		}
		if i >= 60 {
			st = 1_700_000_500_000 // counter reset ST change
		}
		v := float64(i) + 0.5
		if i < len(specials) {
			v = specials[i]
		}
		floatWithST = append(floatWithST, csgObservation{
			Kind:             csgObsFloat,
			TimestampMs:      1_700_000_000_000 + int64(i)*10_000,
			StartTimestampMs: st,
			Value:            v,
		})
	}

	// 3. Integer native histogram series covering schemas -4..8, ZeroThreshold change,
	// custom -53 CustomValues change, bucket layout expansion + shrink, ResetHint variants,
	// StaleNaN in Sum, StartTimestampMs != 0, and > 120 samples.
	var intHistObs []csgObservation
	ts := int64(1_700_001_000_000)
	step := int64(10_000)
	// Schemas -4..8 (each schema change cuts a new chunk cleanly).
	for schema := int32(-4); schema <= 8; schema++ {
		intHistObs = append(intHistObs, csgObservation{
			Kind:        csgObsHistogram,
			TimestampMs: ts,
			Histogram: makeIntHistogram(schema, 0.001, 10, 2, 12.5, histogram.UnknownCounterReset,
				[]histogram.Span{{Offset: 0, Length: 2}}, []int64{4, 0}, nil),
		})
		ts += step
	}
	// Same schema, ZeroThreshold change.
	intHistObs = append(intHistObs, csgObservation{
		Kind:        csgObsHistogram,
		TimestampMs: ts,
		Histogram: makeIntHistogram(8, 0.01, 15, 3, 19.0, histogram.NotCounterReset,
			[]histogram.Span{{Offset: 0, Length: 2}}, []int64{6, 0}, nil),
	})
	ts += step
	// Backward & forward bucket span change (recoding) + bucket shrink (new chunk).
	intHistObs = append(intHistObs, csgObservation{
		Kind:        csgObsHistogram,
		TimestampMs: ts,
		Histogram: makeIntHistogram(8, 0.01, 22, 3, 25.0, histogram.NotCounterReset,
			[]histogram.Span{{Offset: -1, Length: 4}}, []int64{2, 4, 0, 1}, nil),
	})
	ts += step
	// Bucket count decrease (counter reset detected / explicit CounterReset).
	intHistObs = append(intHistObs, csgObservation{
		Kind:        csgObsHistogram,
		TimestampMs: ts,
		Histogram: makeIntHistogram(8, 0.01, 5, 1, 4.0, histogram.CounterReset,
			[]histogram.Span{{Offset: 0, Length: 1}}, []int64{4}, nil),
	})
	ts += step
	// Custom buckets schema -53 and CustomValues change.
	intHistObs = append(intHistObs, csgObservation{
		Kind:        csgObsHistogram,
		TimestampMs: ts,
		Histogram: makeIntHistogram(histogram.CustomBucketsSchema, 0, 7, 0, 11.2, histogram.UnknownCounterReset,
			[]histogram.Span{{Offset: 0, Length: 2}}, []int64{3, 1}, []float64{0.1, 0.5, 1.0}),
	})
	ts += step
	intHistObs = append(intHistObs, csgObservation{
		Kind:        csgObsHistogram,
		TimestampMs: ts,
		Histogram: makeIntHistogram(histogram.CustomBucketsSchema, 0, 9, 0, 14.2, histogram.NotCounterReset,
			[]histogram.Span{{Offset: 0, Length: 2}}, []int64{4, 1}, []float64{0.1, 1.0, 5.0}),
	})
	ts += step
	// Gauge histogram (ResetHint == GaugeType).
	intHistObs = append(intHistObs, csgObservation{
		Kind:        csgObsHistogram,
		TimestampMs: ts,
		Histogram: makeIntHistogram(2, 0.001, 20, 4, 30.0, histogram.GaugeType,
			[]histogram.Span{{Offset: 0, Length: 2}}, []int64{8, 0}, nil),
	})
	ts += step
	intHistObs = append(intHistObs, csgObservation{
		Kind:        csgObsHistogram,
		TimestampMs: ts,
		Histogram: makeIntHistogram(2, 0.001, 12, 2, 18.0, histogram.GaugeType,
			[]histogram.Span{{Offset: 0, Length: 2}}, []int64{5, 0}, nil),
	})
	ts += step
	// Shift the gauge layout right: recoding must insert the missing left bucket
	// into a copy of this histogram, not into the caller's input.
	intGauge := makeIntHistogram(2, 0.001, 10, 3, 17.0, histogram.GaugeType,
		[]histogram.Span{{Offset: 1, Length: 2}}, []int64{3, 1}, nil)
	intHistObs = append(intHistObs, csgObservation{Kind: csgObsHistogram, TimestampMs: ts, Histogram: intGauge})
	ts += step
	// StaleNaN in histogram Sum, followed by fresh histogram with StartTimestampMs != 0.
	intHistObs = append(intHistObs, csgObservation{
		Kind:        csgObsHistogram,
		TimestampMs: ts,
		Histogram:   &histogram.Histogram{Sum: staleVal},
	})
	ts += step
	// > 120 histograms with StartTimestampMs != 0 (EncHistogramST), including
	// mixed st == 0 inside the ST run, to test chunk splitting and ST transitions.
	for i := range 135 {
		c := uint64(10 + i*2)
		st := int64(1_700_000_900_000)
		if i == 7 || i == 125 {
			st = 0
		}
		intHistObs = append(intHistObs, csgObservation{
			Kind:             csgObsHistogram,
			TimestampMs:      ts,
			StartTimestampMs: st,
			Histogram: makeIntHistogram(1, 0.001, c, 2, float64(c)*1.5, histogram.NotCounterReset,
				[]histogram.Span{{Offset: 0, Length: 2}}, []int64{int64(4 + i), 0}, nil),
		})
		ts += step
	}

	// Snapshot one input histogram to ensure encoding never mutates caller's slices.
	callerCheckIdx := 14
	origSpans := slices.Clone(intHistObs[callerCheckIdx].Histogram.PositiveSpans)
	origBuckets := slices.Clone(intHistObs[callerCheckIdx].Histogram.PositiveBuckets)

	// 4. Float native histogram series (EncFloatHistogram + EncFloatHistogramST, schemas -4..8,
	// custom -53, ZeroThreshold change, GaugeType, CounterReset, StaleNaN, > 120 samples).
	var fltHistObs []csgObservation
	ts = int64(1_700_005_000_000)
	for schema := int32(-4); schema <= 8; schema++ {
		fltHistObs = append(fltHistObs, csgObservation{
			Kind:        csgObsFloatHistogram,
			TimestampMs: ts,
			FloatHistogram: makeFloatHistogram(schema, 0.001, 10.5, 2.5, 13.75, histogram.UnknownCounterReset,
				[]histogram.Span{{Offset: 0, Length: 2}}, []float64{3.5, 4.5}, nil),
		})
		ts += step
	}
	floatGauge := makeFloatHistogram(3, 0.001, 15.5, 1.5, 22.0, histogram.GaugeType,
		[]histogram.Span{{Offset: 1, Length: 2}}, []float64{6.0, 8.0}, nil)
	fltHistObs = append(fltHistObs,
		csgObservation{
			Kind:        csgObsFloatHistogram,
			TimestampMs: ts,
			FloatHistogram: makeFloatHistogram(8, 0.05, 12.5, 2.5, 16.0, histogram.NotCounterReset,
				[]histogram.Span{{Offset: 0, Length: 2}}, []float64{4.5, 5.5}, nil),
		},
		csgObservation{
			Kind:        csgObsFloatHistogram,
			TimestampMs: ts + step,
			FloatHistogram: makeFloatHistogram(8, 0.05, 4.0, 1.0, 3.0, histogram.CounterReset,
				[]histogram.Span{{Offset: 0, Length: 1}}, []float64{3.0}, nil),
		},
		csgObservation{
			Kind:        csgObsFloatHistogram,
			TimestampMs: ts + 2*step,
			FloatHistogram: makeFloatHistogram(histogram.CustomBucketsSchema, 0, 5.5, 0, 8.25, histogram.UnknownCounterReset,
				[]histogram.Span{{Offset: 0, Length: 2}}, []float64{2.5, 3.0}, []float64{0.2, 0.8}),
		},
		csgObservation{
			Kind:        csgObsFloatHistogram,
			TimestampMs: ts + 3*step,
			FloatHistogram: makeFloatHistogram(histogram.CustomBucketsSchema, 0, 6.5, 0, 9.25, histogram.NotCounterReset,
				[]histogram.Span{{Offset: 0, Length: 2}}, []float64{3.5, 3.0}, []float64{0.2, 1.5}),
		},
		csgObservation{
			Kind:        csgObsFloatHistogram,
			TimestampMs: ts + 4*step,
			FloatHistogram: makeFloatHistogram(3, 0.001, 9.5, 1.5, 20.0, histogram.GaugeType,
				[]histogram.Span{{Offset: 0, Length: 2}}, []float64{4.0, 4.0}, nil),
		},
		csgObservation{
			Kind:           csgObsFloatHistogram,
			TimestampMs:    ts + 5*step,
			FloatHistogram: floatGauge,
		},
		csgObservation{
			Kind:           csgObsFloatHistogram,
			TimestampMs:    ts + 6*step,
			FloatHistogram: &histogram.FloatHistogram{Sum: staleVal},
		},
	)
	ts += 7 * step
	for i := range 130 {
		c := 10.0 + float64(i)*1.5
		st := int64(1_700_004_900_000)
		if i == 9 || i == 122 {
			st = 0
		}
		fltHistObs = append(fltHistObs, csgObservation{
			Kind:             csgObsFloatHistogram,
			TimestampMs:      ts,
			StartTimestampMs: st,
			FloatHistogram: makeFloatHistogram(2, 0.001, c, 1.5, c*2.0, histogram.NotCounterReset,
				[]histogram.Span{{Offset: 0, Length: 2}}, []float64{4.0 + float64(i), 4.5 + float64(i)*0.5}, nil),
		})
		ts += step
	}

	// 5. Mixed float + integer histogram + float histogram on the SAME series.
	mixedObs := []csgObservation{
		{Kind: csgObsFloat, TimestampMs: 1_700_010_000_000, Value: 1.5},
		{Kind: csgObsFloat, TimestampMs: 1_700_010_015_000, Value: 2.5},
		{
			Kind:             csgObsHistogram,
			TimestampMs:      1_700_010_030_000,
			StartTimestampMs: 1_700_009_000_000,
			Histogram: makeIntHistogram(2, 0.001, 6, 1, 7.5, histogram.UnknownCounterReset,
				[]histogram.Span{{Offset: 0, Length: 2}}, []int64{3, -1}, nil),
		},
		{Kind: csgObsFloat, TimestampMs: 1_700_010_045_000, StartTimestampMs: 1_700_009_500_000, Value: staleVal},
		{
			Kind:        csgObsFloatHistogram,
			TimestampMs: 1_700_010_060_000,
			FloatHistogram: makeFloatHistogram(1, 0.001, 3.5, 0.5, 4.25, histogram.GaugeType,
				[]histogram.Span{{Offset: 0, Length: 1}}, []float64{3.0}, nil),
		},
		{Kind: csgObsFloat, TimestampMs: 1_700_010_075_000, Value: negZero},
	}

	utf8Exemplar := &csgExemplar{
		TimestampMs: 1_700_010_070_000,
		Value:       0.42,
		Labels: []pipeline.LabelPair{
			{Name: "trace_id", Value: "abc123"},
			{Name: "日本語", Value: "値"},
		},
	}
	emptyLabelExemplar := &csgExemplar{
		TimestampMs: 1_700_010_080_000,
		Value:       9.99,
		Labels:      nil,
	}

	inputs := []csgSeriesInput{
		{
			Labels:       makeCanonicalLabels("__name__", "a_float_no_st", "env", "prod"),
			Observations: floatNoST,
			Exemplar:     utf8Exemplar,
		},
		{
			Labels:       makeCanonicalLabels("__name__", "b_float_with_st", "env", "prod"),
			Observations: floatWithST,
			Exemplar:     emptyLabelExemplar,
		},
		{
			Labels:       makeCanonicalLabels("__name__", "c_int_hist", "env", "prod"),
			Observations: intHistObs,
		},
		{
			Labels:       makeCanonicalLabels("__name__", "d_flt_hist", "env", "prod"),
			Observations: fltHistObs,
		},
		{
			Labels:       makeCanonicalLabels("__name__", "e_mixed", "env", "prod"),
			Observations: mixedObs,
			Exemplar:     utf8Exemplar,
		},
		{
			Labels:       makeCanonicalLabels("__name__", "f_exemplar_only", "env", "prod"),
			Observations: nil,
			Exemplar:     utf8Exemplar,
		},
	}

	w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{
		segmentSeq: 42,
		isL1:       true,
	})
	if err != nil {
		t.Fatalf("newCSGWriterInRoot: %v", err)
	}
	for _, in := range inputs {
		if err := w.addSeries(in); err != nil {
			t.Fatalf("addSeries(%s): %v", metricNameFromLabels(in.Labels), err)
		}
	}
	writtenEnv, err := w.finish()
	if err != nil {
		t.Fatalf("finish: %v", err)
	}

	// Verify caller histogram slices were not mutated by chunkenc recoding.
	if !slices.Equal(origSpans, intHistObs[callerCheckIdx].Histogram.PositiveSpans) ||
		!slices.Equal(origBuckets, intHistObs[callerCheckIdx].Histogram.PositiveBuckets) {
		t.Fatal("csgWriter mutated caller histogram spans/buckets in place")
	}

	wantGaugeSpans := []histogram.Span{{Offset: 1, Length: 2}}
	if !slices.Equal(intGauge.PositiveSpans, wantGaugeSpans) || !slices.Equal(intGauge.PositiveBuckets, []int64{3, 1}) {
		t.Fatal("csgWriter mutated caller integer gauge spans/buckets in place")
	}
	if !slices.Equal(floatGauge.PositiveSpans, wantGaugeSpans) || !slices.Equal(floatGauge.PositiveBuckets, []float64{6, 8}) {
		t.Fatal("csgWriter mutated caller float gauge spans/buckets in place")
	}

	// Verify 0600 file permissions on Unix.
	fi, err := root.Stat(relPath)
	if err != nil {
		t.Fatalf("root.Stat: %v", err)
	}
	if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o600 {
		t.Fatalf("file mode = %#o, want 0600", fi.Mode().Perm())
	}
	if fi.Size() != writtenEnv.fileSize {
		t.Fatalf("file size = %d, envelope fileSize = %d", fi.Size(), writtenEnv.fileSize)
	}

	// Verify openCSGEnvelope reads ONLY header (16 B) + footer (36 B) = 52 bytes.
	f, err := root.Open(relPath)
	if err != nil {
		t.Fatalf("root.Open: %v", err)
	}
	defer f.Close()

	cr := &countingReaderAt{r: f}
	diskEnv, err := openCSGEnvelope(cr, fi.Size())
	if err != nil {
		t.Fatalf("openCSGEnvelope: %v", err)
	}
	if cr.bytes != csgHeaderSize+csgFooterSize {
		t.Fatalf("openCSGEnvelope read %d bytes, want exactly %d (header+footer only)", cr.bytes, csgHeaderSize+csgFooterSize)
	}
	if diskEnv.segmentSeq != 42 || diskEnv.flags != csgFlagL1 {
		t.Fatalf("envelope header mismatch: seq=%d flags=0x%x", diskEnv.segmentSeq, diskEnv.flags)
	}

	toc, relTOC, err := readTOC(f, diskEnv, nil, nil)
	if err != nil {
		t.Fatalf("readTOC: %v", err)
	}
	defer relTOC()
	if len(toc.metrics) != len(inputs) {
		t.Fatalf("toc metrics = %d, want %d", len(toc.metrics), len(inputs))
	}

	for mIdx, wantSeries := range inputs {
		m := toc.metrics[mIdx]
		if len(m.subBlocks) != 1 {
			t.Fatalf("metric %s subBlocks = %d, want 1", m.name, len(m.subBlocks))
		}
		subIdx, relSub, err := readSubIndex(f, diskEnv, m.subBlocks[0], nil, nil)
		if err != nil {
			t.Fatalf("readSubIndex(%s): %v", m.name, err)
		}
		defer relSub()

		if len(subIdx.series) != 1 {
			t.Fatalf("metric %s series = %d, want 1", m.name, len(subIdx.series))
		}
		gotLabels := subIdx.seriesLabels(0)
		if !slices.Equal(gotLabels, wantSeries.Labels) {
			t.Fatalf("metric %s labels = %v, want %v", m.name, gotLabels, wantSeries.Labels)
		}

		// Verify exemplar round-trip.
		gotEx, hasEx := subIdx.seriesExemplar(0)
		if (wantSeries.Exemplar != nil) != hasEx {
			t.Fatalf("metric %s hasExemplar = %v, want %v", m.name, hasEx, wantSeries.Exemplar != nil)
		}
		if hasEx {
			if gotEx.TimestampMs != wantSeries.Exemplar.TimestampMs ||
				math.Float64bits(gotEx.Value) != math.Float64bits(wantSeries.Exemplar.Value) ||
				!slices.Equal(gotEx.Labels, wantSeries.Exemplar.Labels) {
				t.Fatalf("metric %s exemplar mismatch:\ngot  %+v\nwant %+v", m.name, gotEx, *wantSeries.Exemplar)
			}
		}

		chunks := subIdx.seriesChunks(0)
		switch m.name {
		case "a_float_no_st":
			if len(chunks) != 3 { // 120 + 120 + 25
				t.Fatalf("a_float_no_st chunk count = %d, want 3", len(chunks))
			}
			for _, c := range chunks {
				if c.enc != chunkenc.EncXOR {
					t.Fatalf("a_float_no_st chunk encoding = %v, want EncXOR", c.enc)
				}
			}
		case "b_float_with_st":
			if len(chunks) != 2 { // 120 + 20
				t.Fatalf("b_float_with_st chunk count = %d, want 2", len(chunks))
			}
			for _, c := range chunks {
				if c.enc != chunkenc.EncXOR2 {
					t.Fatalf("b_float_with_st chunk encoding = %v, want EncXOR2", c.enc)
				}
			}
		case "c_int_hist":
			var sawPlain, sawST bool
			for _, c := range chunks {
				if c.enc == chunkenc.EncHistogram {
					sawPlain = true
				}
				if c.enc == chunkenc.EncHistogramST {
					sawST = true
				}
			}
			if !sawPlain || !sawST {
				t.Fatalf("c_int_hist encodings: sawPlain=%v sawST=%v, want both", sawPlain, sawST)
			}
		case "d_flt_hist":
			var sawPlain, sawST bool
			for _, c := range chunks {
				if c.enc == chunkenc.EncFloatHistogram {
					sawPlain = true
				}
				if c.enc == chunkenc.EncFloatHistogramST {
					sawST = true
				}
			}
			if !sawPlain || !sawST {
				t.Fatalf("d_flt_hist encodings: sawPlain=%v sawST=%v, want both", sawPlain, sawST)
			}
		case "f_exemplar_only":
			if len(chunks) != 0 {
				t.Fatalf("f_exemplar_only chunk count = %d, want 0", len(chunks))
			}
		}

		gotObs := readAllSeriesObservations(t, f, diskEnv, m.subBlocks[0], chunks)
		if len(gotObs) != len(wantSeries.Observations) {
			t.Fatalf("metric %s obs count = %d, want %d", m.name, len(gotObs), len(wantSeries.Observations))
		}
		for i, want := range wantSeries.Observations {
			got := gotObs[i]
			if got.kind != want.Kind {
				t.Fatalf("metric %s sample[%d]: kind = %v, want %v", m.name, i, got.kind, want.Kind)
			}
			if got.ts != want.TimestampMs {
				t.Fatalf("metric %s sample[%d]: ts = %d, want %d", m.name, i, got.ts, want.TimestampMs)
			}
			if got.st != want.StartTimestampMs {
				t.Fatalf("metric %s sample[%d]: st = %d, want %d", m.name, i, got.st, want.StartTimestampMs)
			}
			switch want.Kind {
			case csgObsFloat:
				assertFloatValueEqual(t, i, want.Value, got.val)
			case csgObsHistogram:
				assertIntHistogramEqual(t, i, want.Histogram, got.intH)
				if want.Histogram.CounterResetHint == histogram.GaugeType && got.intH.CounterResetHint != histogram.GaugeType {
					t.Fatalf("metric %s sample[%d]: gauge reset hint lost: got %v", m.name, i, got.intH.CounterResetHint)
				}
				if want.Histogram.CounterResetHint == histogram.CounterReset && got.reset != chunkenc.CounterReset {
					t.Fatalf("metric %s sample[%d]: CounterReset chunk header lost: got %v", m.name, i, got.reset)
				}
			case csgObsFloatHistogram:
				assertFloatHistogramEqual(t, i, want.FloatHistogram, got.fltH)
				if want.FloatHistogram.CounterResetHint == histogram.GaugeType && got.fltH.CounterResetHint != histogram.GaugeType {
					t.Fatalf("metric %s sample[%d]: float gauge reset hint lost: got %v", m.name, i, got.fltH.CounterResetHint)
				}
				if want.FloatHistogram.CounterResetHint == histogram.CounterReset && got.reset != chunkenc.CounterReset {
					t.Fatalf("metric %s sample[%d]: float CounterReset chunk header lost: got %v", m.name, i, got.reset)
				}
			}
		}
	}
}

func TestCSGWriterRejectsNilHistograms(t *testing.T) {
	w, err := newCSGWriterInRoot(openTestRoot(t), "seg-nil.csg", csgWriterOptions{})
	if err != nil {
		t.Fatalf("newCSGWriterInRoot: %v", err)
	}
	t.Cleanup(func() { _ = w.abort() })
	for _, tc := range []struct {
		kind csgObsKind
		want string
	}{
		{csgObsHistogram, "history: nil integer histogram observation"},
		{csgObsFloatHistogram, "history: nil float histogram observation"},
	} {
		err := w.addSeries(csgSeriesInput{
			Labels:       makeCanonicalLabels("__name__", "nil_histogram"),
			Observations: []csgObservation{{Kind: tc.kind, TimestampMs: 1}},
		})
		if err == nil || err.Error() != tc.want {
			t.Errorf("addSeries with nil histogram kind %v: got %v, want %q", tc.kind, err, tc.want)
		}
	}
}

func TestCSGCanonicalOrderingPreUnderscoreAndUTF8(t *testing.T) {
	root := openTestRoot(t)
	const relPath = "seg-order.csg"

	// Intentionally unsorted input with label names sorting BEFORE '_' (ASCII 95)
	// and UTF-8 metric & label names/values.
	series := []csgSeriesInput{
		{
			Labels:       makeCanonicalLabels("__name__", "日本語_metric", "env", "prod"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 1}},
		},
		{
			Labels:       makeCanonicalLabels("__name__", "métrique", "Zone", "eu"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 2}},
		},
		{
			Labels:       makeCanonicalLabels("__name__", "http.requests", "env", "prod"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 3}},
		},
		{
			// Bare metric (only __name__): under labels.Compare, Zone < __name__ < env,
			// so {Zone="eu", __name__="http.requests"} MUST sort BEFORE {__name__="http.requests"}!
			Labels:       makeCanonicalLabels("__name__", "http.requests"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 4}},
		},
		{
			Labels:       makeCanonicalLabels("__name__", "http.requests", "Zone", "eu-west"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 5}},
		},
		{
			Labels:       makeCanonicalLabels("__name__", "http.requests", "0_rank", "1"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 6}},
		},
		{
			Labels:       makeCanonicalLabels("__name__", "http.requests", "A_env", "staging"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 7}},
		},
		{
			Labels:       makeCanonicalLabels("__name__", "http.requests", "Zone", "eu-west", "日本語", "値"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 8}},
		},
	}

	sortSeriesInputs(series)

	w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 7})
	if err != nil {
		t.Fatalf("newCSGWriterInRoot: %v", err)
	}
	for _, s := range series {
		if err := w.addSeries(s); err != nil {
			t.Fatalf("addSeries: %v", err)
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

	toc, relTOC, err := readTOC(f, env, nil, nil)
	if err != nil {
		t.Fatalf("readTOC: %v", err)
	}
	defer relTOC()

	wantMetrics := []string{"http.requests", "métrique", "日本語_metric"}
	if len(toc.metrics) != len(wantMetrics) {
		t.Fatalf("metric count = %d, want %d", len(toc.metrics), len(wantMetrics))
	}
	for i, wantName := range wantMetrics {
		if toc.metrics[i].name != wantName {
			t.Fatalf("toc.metrics[%d].name = %q, want %q", i, toc.metrics[i].name, wantName)
		}
	}

	// Verify intra-metric series order matches upstream prometheus/model/labels.Compare strictly.
	_, httpMetric, ok := toc.findMetric("http.requests")
	if !ok {
		t.Fatal("findMetric(http.requests) returned false")
	}
	subIdx, relSub, err := readSubIndex(f, env, httpMetric.subBlocks[0], nil, nil)
	if err != nil {
		t.Fatalf("readSubIndex: %v", err)
	}
	defer relSub()

	if len(subIdx.series) != 6 {
		t.Fatalf("http.requests series = %d, want 6", len(subIdx.series))
	}
	var prev labels.Labels
	var bareIdx, zoneIdx int
	for i := range subIdx.series {
		ls := subIdx.seriesLabels(i)
		promL := toPromLabels(ls)
		if i > 0 && labels.Compare(prev, promL) >= 0 {
			t.Fatalf("series[%d] %v not strictly greater than series[%d] %v under labels.Compare", i, promL, i-1, prev)
		}
		if len(ls) == 1 && ls[0].Name == "__name__" {
			bareIdx = i
		}
		if len(ls) == 2 && ls[0].Name == "Zone" {
			zoneIdx = i
		}
		prev = promL
	}
	if zoneIdx >= bareIdx {
		t.Fatalf("expected {Zone=eu-west, __name__=http.requests} (idx %d) before bare {__name__=http.requests} (idx %d)", zoneIdx, bareIdx)
	}

	// Verify writer rejects out-of-order metrics and intra-metric series.
	wBad, err := newCSGWriterInRoot(root, "seg-bad-order.csg", csgWriterOptions{segmentSeq: 8})
	if err != nil {
		t.Fatalf("newCSGWriterInRoot: %v", err)
	}
	defer wBad.abort()
	if err := wBad.addSeries(csgSeriesInput{
		Labels:       makeCanonicalLabels("__name__", "m_b", "a", "2"),
		Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1, Value: 1}},
	}); err != nil {
		t.Fatalf("first addSeries: %v", err)
	}
	if err := wBad.addSeries(csgSeriesInput{
		Labels:       makeCanonicalLabels("__name__", "m_a", "a", "1"),
		Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1, Value: 1}},
	}); err == nil {
		t.Fatal("expected error for descending metric order")
	}
	if err := wBad.addSeries(csgSeriesInput{
		Labels:       makeCanonicalLabels("__name__", "m_b", "a", "1"),
		Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1, Value: 1}},
	}); err == nil {
		t.Fatal("expected error for descending intra-metric series order")
	}
}

func TestCSGSubBlockSplittingAndWideSeries(t *testing.T) {
	root := openTestRoot(t)

	t.Run("600 series splits into 512 plus 88", func(t *testing.T) {
		const relPath = "seg-600.csg"
		w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 1})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot: %v", err)
		}
		for i := range 600 {
			s := csgSeriesInput{
				Labels:       makeCanonicalLabels("__name__", "req_total", "id", fmt.Sprintf("%04d", i)),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: float64(i)}},
			}
			if err := w.addSeries(s); err != nil {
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

		toc, relTOC, err := readTOC(f, env, nil, nil)
		if err != nil {
			t.Fatalf("readTOC: %v", err)
		}
		defer relTOC()

		if len(toc.metrics) != 1 || len(toc.metrics[0].subBlocks) != 2 {
			t.Fatalf("subBlocks = %d, want 2", len(toc.metrics[0].subBlocks))
		}
		s0, rel0, err := readSubIndex(f, env, toc.metrics[0].subBlocks[0], nil, nil)
		if err != nil {
			t.Fatalf("readSubIndex[0]: %v", err)
		}
		defer rel0()
		s1, rel1, err := readSubIndex(f, env, toc.metrics[0].subBlocks[1], nil, nil)
		if err != nil {
			t.Fatalf("readSubIndex[1]: %v", err)
		}
		defer rel1()

		if len(s0.series) != config.HistorySubBlockMaxSeries || len(s1.series) != 88 {
			t.Fatalf("sub-block series counts = (%d, %d), want (512, 88)", len(s0.series), len(s1.series))
		}
	})

	t.Run("sub-index exceeding 128 KiB splits before 512 series", func(t *testing.T) {
		const relPath = "seg-128k.csg"
		w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 2})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot: %v", err)
		}
		// Each series adds a unique ~1.5 KiB label value -> ~85 series per 128 KiB sub-block.
		pad := strings.Repeat("x", 1500)
		for i := range 200 {
			s := csgSeriesInput{
				Labels:       makeCanonicalLabels("__name__", "wide_vals", "payload", fmt.Sprintf("%04d-%s", i, pad)),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: float64(i)}},
			}
			if err := w.addSeries(s); err != nil {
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

		toc, relTOC, err := readTOC(f, env, nil, nil)
		if err != nil {
			t.Fatalf("readTOC: %v", err)
		}
		defer relTOC()

		if len(toc.metrics[0].subBlocks) < 2 {
			t.Fatalf("expected >= 2 sub-blocks for >128 KiB sub-index, got %d", len(toc.metrics[0].subBlocks))
		}
		total := 0
		for i, sb := range toc.metrics[0].subBlocks {
			si, rel, err := readSubIndex(f, env, sb, nil, nil)
			if err != nil {
				t.Fatalf("readSubIndex[%d]: %v", i, err)
			}
			if len(si.series) >= config.HistorySubBlockMaxSeries {
				t.Fatalf("sub-block %d had %d series, expected split before %d", i, len(si.series), config.HistorySubBlockMaxSeries)
			}
			total += len(si.series)
			rel()
		}
		if total != 200 {
			t.Fatalf("total decoded series = %d, want 200", total)
		}
	})

	t.Run("single wide series exceeding 128 KiB occupies its own sub-block", func(t *testing.T) {
		const relPath = "seg-single-wide.csg"
		w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 3})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot: %v", err)
		}
		// Build a single series with 40 labels x ~4 KiB unique values (~160 KiB > 128 KiB).
		widePairs := []string{"__name__", "giant_series", "a_key", "01_wide"}
		for j := range 40 {
			widePairs = append(widePairs, fmt.Sprintf("lbl_%02d", j), fmt.Sprintf("v_%02d_%s", j, strings.Repeat("w", 4000)))
		}
		before := csgSeriesInput{
			Labels:       makeCanonicalLabels("__name__", "giant_series", "a_key", "00_small"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 1}},
		}
		wide := csgSeriesInput{
			Labels:       makeCanonicalLabels(widePairs...),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 2}},
		}
		after := csgSeriesInput{
			Labels:       makeCanonicalLabels("__name__", "giant_series", "a_key", "02_small"),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 3}},
		}

		for _, s := range []csgSeriesInput{before, wide, after} {
			if err := w.addSeries(s); err != nil {
				t.Fatalf("addSeries: %v", err)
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

		toc, relTOC, err := readTOC(f, env, nil, nil)
		if err != nil {
			t.Fatalf("readTOC: %v", err)
		}
		defer relTOC()

		if len(toc.metrics[0].subBlocks) != 3 {
			t.Fatalf("subBlocks = %d, want 3 (small, wide-alone, small)", len(toc.metrics[0].subBlocks))
		}
		for i, wantLabels := range [][]pipeline.LabelPair{before.Labels, wide.Labels, after.Labels} {
			si, rel, err := readSubIndex(f, env, toc.metrics[0].subBlocks[i], nil, nil)
			if err != nil {
				t.Fatalf("readSubIndex[%d]: %v", i, err)
			}
			if len(si.series) != 1 {
				t.Fatalf("sub-block[%d] series = %d, want 1", i, len(si.series))
			}
			if !slices.Equal(si.seriesLabels(0), wantLabels) {
				t.Fatalf("sub-block[%d] labels mismatch", i)
			}
			rel()
		}
	})
}

func TestCSGTier1PostingsCardinalityCapAndTOCSpill(t *testing.T) {
	root := openTestRoot(t)

	t.Run("256 values kept exact while 257 values omit value postings but keep labelName", func(t *testing.T) {
		const relPath = "seg-postings.csg"
		w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 10})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot: %v", err)
		}

		// Metric 0: label exact_256 has 256 distinct values; label shared="yes".
		for i := range 256 {
			if err := w.addSeries(csgSeriesInput{
				Labels:       makeCanonicalLabels("__name__", "m0_exact", "exact_256", fmt.Sprintf("v%03d", i), "shared", "yes"),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: float64(i)}},
			}); err != nil {
				t.Fatalf("m0 addSeries(%d): %v", i, err)
			}
		}
		// Metric 1: label overflow_257 has 257 distinct values; label shared="yes".
		for i := range 257 {
			if err := w.addSeries(csgSeriesInput{
				Labels:       makeCanonicalLabels("__name__", "m1_overflow", "overflow_257", fmt.Sprintf("v%03d", i), "shared", "yes"),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: float64(i)}},
			}); err != nil {
				t.Fatalf("m1 addSeries(%d): %v", i, err)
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

		postings, relPost, err := readPostings(f, env, int(env.metricCount), nil, nil)
		if err != nil {
			t.Fatalf("readPostings: %v", err)
		}
		defer relPost()

		// exact_256 MUST have exact value postings for all 256 values and negative lookup for absent values.
		ords, exact, allMetrics, found := postings.metricsForLabelValue("exact_256", "v255")
		if !exact || allMetrics || !found || !slices.Equal(ords, []uint32{0}) {
			t.Fatalf("exact_256=v255: ords=%v exact=%v all=%v found=%v, want [0] exact=true found=true", ords, exact, allMetrics, found)
		}
		ords, exact, allMetrics, found = postings.metricsForLabelValue("exact_256", "absent")
		if !exact || allMetrics || found || len(ords) != 0 {
			t.Fatalf("exact_256=absent: ords=%v exact=%v all=%v found=%v, want exact=true found=false", ords, exact, allMetrics, found)
		}

		// overflow_257 MUST omit value postings (exact == false) while retaining labelName -> [1].
		lbl, ok := postings.findLabel("overflow_257")
		if !ok {
			t.Fatal("overflow_257 missing from postings")
		}
		if lbl.mode != csgPostingsModeNameOnly || len(lbl.values) != 0 {
			t.Fatalf("overflow_257 mode=%d len(values)=%d, want NameOnly with 0 values", lbl.mode, len(lbl.values))
		}
		ords, allMetrics, found = postings.metricsForLabel("overflow_257")
		if allMetrics || !found || !slices.Equal(ords, []uint32{1}) {
			t.Fatalf("metricsForLabel(overflow_257): ords=%v all=%v found=%v, want [1]", ords, allMetrics, found)
		}
		ords, exact, allMetrics, found = postings.metricsForLabelValue("overflow_257", "v000")
		if exact || allMetrics || !found || !slices.Equal(ords, []uint32{1}) {
			t.Fatalf("overflow_257=v000 fallback: ords=%v exact=%v all=%v found=%v, want [1] exact=false", ords, exact, allMetrics, found)
		}

		// shared="yes" spans both metrics [0, 1].
		ords, exact, allMetrics, found = postings.metricsForLabelValue("shared", "yes")
		if !exact || allMetrics || !found || !slices.Equal(ords, []uint32{0, 1}) {
			t.Fatalf("shared=yes: ords=%v exact=%v all=%v found=%v, want [0 1]", ords, exact, allMetrics, found)
		}
	})

	t.Run("postings write cap drops highest-cardinality value postings gracefully", func(t *testing.T) {
		const relPath = "seg-postings-cap.csg"
		w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{
			segmentSeq:       11,
			postingsWriteCap: 1024, // tight cap forcing value-posting eviction on heavy label
		})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot: %v", err)
		}
		// heavy_lbl has 40 distinct 40-byte values (> 1024 B); tiny_lbl has 2 values.
		for i := range 40 {
			if err := w.addSeries(csgSeriesInput{
				Labels: makeCanonicalLabels(
					"__name__", "m_cap",
					"heavy_lbl", fmt.Sprintf("%02d-%s", i, strings.Repeat("h", 40)),
					"tiny_lbl", fmt.Sprintf("t%d", i%2),
				),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: float64(i)}},
			}); err != nil {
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

		// Confirm raw decoded postings bytes stayed <= 1024.
		raw, relRaw, err := readAndDecodeSection(
			func(dst []byte, off int64) error { return readFullAt(f, dst, off) },
			env.fileSize, "postings", env.postOff, env.postLen, env.postCRC,
			csgMaxSectionReadBytes, nil, nil,
		)
		if err != nil {
			t.Fatalf("readAndDecodeSection(postings): %v", err)
		}
		relRaw()
		if len(raw) > 1024 {
			t.Fatalf("uncompressed postings bytes = %d, exceeds write cap 1024", len(raw))
		}

		postings, relPost, err := readPostings(f, env, int(env.metricCount), nil, nil)
		if err != nil {
			t.Fatalf("readPostings: %v", err)
		}
		defer relPost()

		// heavy_lbl dropped value postings but kept labelName -> [0].
		ords, exact, allMetrics, found := postings.metricsForLabelValue("heavy_lbl", "any")
		if exact || allMetrics || !found || !slices.Equal(ords, []uint32{0}) {
			t.Fatalf("heavy_lbl after cap drop: ords=%v exact=%v all=%v found=%v", ords, exact, allMetrics, found)
		}
		// tiny_lbl kept exact value postings.
		ords, exact, allMetrics, found = postings.metricsForLabelValue("tiny_lbl", "t1")
		if !exact || allMetrics || !found || !slices.Equal(ords, []uint32{0}) {
			t.Fatalf("tiny_lbl should retain exact postings: ords=%v exact=%v all=%v found=%v", ords, exact, allMetrics, found)
		}
	})

	t.Run("TOC write cap triggers errTOCLimitExceeded cleanly for segment spill", func(t *testing.T) {
		const rel1 = "seg-spill-1.csg"
		const rel2 = "seg-spill-2.csg"
		w1, err := newCSGWriterInRoot(root, rel1, csgWriterOptions{
			segmentSeq:  20,
			tocWriteCap: 200, // fits ~2 metrics cleanly, spills on 3rd
		})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot: %v", err)
		}

		var spilled []csgSeriesInput
		for i := range 5 {
			s := csgSeriesInput{
				Labels:       makeCanonicalLabels("__name__", fmt.Sprintf("metric_%02d_name", i), "env", "prod"),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: float64(i)}},
			}
			canFit := w1.canFitMetric(fmt.Sprintf("metric_%02d_name", i), 1)
			err := w1.addSeries(s)
			if errors.Is(err, errTOCLimitExceeded) {
				if canFit {
					t.Fatalf("canFitMetric returned true for metric %d but addSeries returned errTOCLimitExceeded", i)
				}
				spilled = append(spilled, s)
				continue
			}
			if err != nil {
				t.Fatalf("addSeries(%d): %v", i, err)
			}
			if !canFit {
				t.Fatalf("canFitMetric returned false for metric %d but addSeries succeeded", i)
			}
		}
		if len(spilled) == 0 {
			t.Fatal("expected at least one metric to spill with errTOCLimitExceeded")
		}
		if w1.estimatedTOCBytes() > 200 {
			t.Fatalf("estimatedTOCBytes = %d, exceeds cap 200", w1.estimatedTOCBytes())
		}

		env1, err := w1.finish()
		if err != nil {
			t.Fatalf("w1.finish after spill: %v", err)
		}

		// Spilled metrics write cleanly into segment 2.
		w2, err := newCSGWriterInRoot(root, rel2, csgWriterOptions{segmentSeq: 21})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot(2): %v", err)
		}
		for _, s := range spilled {
			if err := w2.addSeries(s); err != nil {
				t.Fatalf("w2.addSeries: %v", err)
			}
		}
		env2, err := w2.finish()
		if err != nil {
			t.Fatalf("w2.finish: %v", err)
		}

		if int(env1.metricCount+env2.metricCount) != 5 {
			t.Fatalf("split metric counts = %d + %d, want 5", env1.metricCount, env2.metricCount)
		}
		f1, err := root.Open(rel1)
		if err != nil {
			t.Fatalf("open seg 1: %v", err)
		}
		defer f1.Close()
		toc1, rel1Fn, err := readTOC(f1, env1, nil, nil)
		if err != nil {
			t.Fatalf("readTOC(seg1): %v", err)
		}
		defer rel1Fn()
		if len(toc1.metrics) != int(env1.metricCount) {
			t.Fatalf("seg1 toc metrics = %d, want %d", len(toc1.metrics), env1.metricCount)
		}
	})
}

func TestCSGCorruptionAndZstdBombRejection(t *testing.T) {
	root := openTestRoot(t)
	const relPath = "seg-valid.csg"

	w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 99})
	if err != nil {
		t.Fatalf("newCSGWriterInRoot: %v", err)
	}
	if err := w.addSeries(csgSeriesInput{
		Labels:       makeCanonicalLabels("__name__", "cpu_seconds", "host", "node-1"),
		Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 12.5}},
	}); err != nil {
		t.Fatalf("addSeries: %v", err)
	}
	env, err := w.finish()
	if err != nil {
		t.Fatalf("finish: %v", err)
	}

	origBytes, err := root.ReadFile(relPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	tocOrig, relOrig, err := readTOC(bytes.NewReader(origBytes), env, nil, nil)
	if err != nil {
		t.Fatalf("baseline readTOC: %v", err)
	}
	sbRef := tocOrig.metrics[0].subBlocks[0]
	relOrig()

	t.Run("flipped bit in header magic, version, flags, and footer magic", func(t *testing.T) {
		offsets := []struct {
			name string
			off  int
		}{
			{"header magic", 0},
			{"header version", 4},
			{"header unknown flag", 7},
			{"footer magic", len(origBytes) - 1},
		}
		for _, tc := range offsets {
			mut := slices.Clone(origBytes)
			mut[tc.off] ^= 0x01
			if _, err := openCSGEnvelope(bytes.NewReader(mut), int64(len(mut))); !errors.Is(err, errCorruptSegment) {
				t.Fatalf("%s flip: err = %v, want errCorruptSegment", tc.name, err)
			}
		}
	})

	t.Run("flipped bit in TOC, postings, and sub-index payloads fail CRC32C", func(t *testing.T) {
		mutTOC := slices.Clone(origBytes)
		mutTOC[env.tocOff] ^= 0x80
		if _, _, err := readTOC(bytes.NewReader(mutTOC), env, nil, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("TOC bit flip: err = %v, want errCorruptSegment", err)
		}

		mutPost := slices.Clone(origBytes)
		mutPost[env.postOff] ^= 0x80
		if _, _, err := readPostings(bytes.NewReader(mutPost), env, int(env.metricCount), nil, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("postings bit flip: err = %v, want errCorruptSegment", err)
		}

		mutSub := slices.Clone(origBytes)
		mutSub[sbRef.subIdxOff] ^= 0x80
		if _, _, err := readSubIndex(bytes.NewReader(mutSub), env, sbRef, nil, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("sub-index bit flip: err = %v, want errCorruptSegment", err)
		}
	})

	t.Run("truncated files and out-of-bounds offsets return errCorruptSegment", func(t *testing.T) {
		for _, truncLen := range []int{0, 10, 16, csgHeaderSize + csgFooterSize - 1} {
			if _, err := openCSGEnvelope(bytes.NewReader(origBytes[:truncLen]), int64(truncLen)); !errors.Is(err, errCorruptSegment) {
				t.Fatalf("trunc(%d): err = %v, want errCorruptSegment", truncLen, err)
			}
		}

		// Corrupt tocOff in footer to point past dataEnd.
		mutOff := slices.Clone(origBytes)
		binary.LittleEndian.PutUint64(mutOff[len(mutOff)-csgFooterSize:], uint64(len(mutOff)))
		if _, err := openCSGEnvelope(bytes.NewReader(mutOff), int64(len(mutOff))); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("out-of-bounds tocOff: err = %v, want errCorruptSegment", err)
		}

		// Out-of-bounds sub-block ref.
		badRef := sbRef
		badRef.subIdxOff = env.postOff + 1
		if _, _, err := readSubIndex(bytes.NewReader(origBytes), env, badRef, nil, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("out-of-bounds subIdxOff: err = %v, want errCorruptSegment", err)
		}

		// Truncated file with stale envelope pointing beyond EOF.
		if _, _, err := readTOC(bytes.NewReader(origBytes[:env.tocOff+1]), env, nil, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("truncated TOC read: err = %v, want errCorruptSegment", err)
		}
	})

	t.Run("5 MiB Zstd bomb with valid CRC32C rejected at 4 MiB cap", func(t *testing.T) {
		// Compress 5 MiB of zeros using the same 128 KiB window (compresses to a few hundred bytes)
		// and embed it as a TOC section with a VALID Castagnoli CRC32C and valid header/footer.
		bombPlain := make([]byte, 5<<20)
		bombComp, err := defaultZstdPool.encode(bombPlain)
		if err != nil {
			t.Fatalf("encode bomb: %v", err)
		}
		if len(bombComp) > 64<<10 {
			t.Fatalf("expected 5 MiB zero bomb to compress small, got %d bytes", len(bombComp))
		}

		// Build a valid minimal .csg file whose postings is valid empty and whose TOC is the 5 MiB bomb.
		var emptyPost [5]byte
		compPost, err := defaultZstdPool.encode(emptyPost[:])
		if err != nil {
			t.Fatalf("encode empty postings: %v", err)
		}

		var file bytes.Buffer
		var hdr [csgHeaderSize]byte
		copy(hdr[0:4], csgMagic[:])
		binary.LittleEndian.PutUint16(hdr[4:6], csgVersion)
		binary.LittleEndian.PutUint64(hdr[8:16], 1)
		file.Write(hdr[:])

		postOff := uint64(file.Len())
		file.Write(compPost)
		tocOff := uint64(file.Len())
		file.Write(bombComp)

		var ftr [csgFooterSize]byte
		binary.LittleEndian.PutUint64(ftr[0:8], tocOff)
		binary.LittleEndian.PutUint32(ftr[8:12], uint32(len(bombComp)))
		binary.LittleEndian.PutUint32(ftr[12:16], crc32.Checksum(bombComp, csgCRC32CTable))
		binary.LittleEndian.PutUint64(ftr[16:24], postOff)
		binary.LittleEndian.PutUint32(ftr[24:28], uint32(len(compPost)))
		binary.LittleEndian.PutUint32(ftr[28:32], crc32.Checksum(compPost, csgCRC32CTable))
		copy(ftr[32:36], csgMagic[:])
		file.Write(ftr[:])

		data := file.Bytes()
		bombEnv, err := openCSGEnvelope(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("openCSGEnvelope on valid bomb envelope: %v", err)
		}
		if _, _, err := readTOC(bytes.NewReader(data), bombEnv, nil, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("5 MiB Zstd bomb: err = %v, want errCorruptSegment", err)
		}
	})

	t.Run("Zstd frame exceeding 128 KiB window rejected as errCorruptSegment", func(t *testing.T) {
		bigEnc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<20))
		if err != nil {
			t.Fatalf("zstd.NewWriter(1MiB): %v", err)
		}
		defer bigEnc.Close()
		// 256 KiB payload forces frame window descriptor > 128 KiB.
		payload := make([]byte, 256<<10)
		for i := range payload {
			payload[i] = byte(i * 31)
		}
		comp := bigEnc.EncodeAll(payload, nil)
		if _, _, err := defaultZstdPool.decodeBounded(comp, csgMaxSectionReadBytes, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("oversized zstd window: err = %v, want errCorruptSegment", err)
		}
	})

	t.Run("corrupt internal offsets and oversized slice counts with valid CRC32C fail cleanly", func(t *testing.T) {
		// Fake TOC with metricCount = 0xFFFFFFFF (would OOM if unchecked).
		var badTOC [4]byte
		binary.LittleEndian.PutUint32(badTOC[:], math.MaxUint32)
		if _, err := parseTOC(badTOC[:], env, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("parseTOC(MaxUint32): err = %v, want errCorruptSegment", err)
		}

		// Sub-index with out-of-bounds label symbol ID.
		var badSub []byte
		badSub = binary.LittleEndian.AppendUint32(badSub, 1) // symCount = 1
		badSub = binary.LittleEndian.AppendUint32(badSub, 1) // slabLen = 1
		badSub = binary.LittleEndian.AppendUint32(badSub, 0) // sym[0].off
		badSub = binary.LittleEndian.AppendUint32(badSub, 1) // sym[0].len
		badSub = append(badSub, 'a')                         // slab
		badSub = binary.LittleEndian.AppendUint32(badSub, 1) // seriesCount = 1
		badSub = binary.LittleEndian.AppendUint64(badSub, 1) // lastTS
		badSub = binary.LittleEndian.AppendUint32(badSub, 0) // labelOff
		badSub = binary.LittleEndian.AppendUint32(badSub, 1) // labelLen
		badSub = binary.LittleEndian.AppendUint32(badSub, 0) // chunkOff
		badSub = binary.LittleEndian.AppendUint32(badSub, 0) // chunkLen
		badSub = binary.LittleEndian.AppendUint32(badSub, ^uint32(0))
		badSub = binary.LittleEndian.AppendUint32(badSub, 1)  // totalLabelPairs = 1
		badSub = binary.LittleEndian.AppendUint32(badSub, 99) // invalid nameSym >= symCount
		badSub = binary.LittleEndian.AppendUint32(badSub, 0)  // valSym
		badSub = binary.LittleEndian.AppendUint32(badSub, 0)  // totalChunks
		badSub = binary.LittleEndian.AppendUint32(badSub, 0)  // exemplarCount
		badSub = binary.LittleEndian.AppendUint32(badSub, 0)  // totalExLabelPairs
		if _, err := parseSubIndex(badSub, sbRef, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("parseSubIndex(bad symID): err = %v, want errCorruptSegment", err)
		}

		// Empty segment round-trip succeeds cleanly.
		wEmpty, err := newCSGWriterInRoot(root, "seg-empty.csg", csgWriterOptions{segmentSeq: 100})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot(empty): %v", err)
		}
		emptyEnv, err := wEmpty.finish()
		if err != nil {
			t.Fatalf("finish(empty): %v", err)
		}
		ef, err := root.Open("seg-empty.csg")
		if err != nil {
			t.Fatalf("open(empty): %v", err)
		}
		defer ef.Close()
		diskEmpty, err := openCSGEnvelope(ef, emptyEnv.fileSize)
		if err != nil {
			t.Fatalf("openCSGEnvelope(empty): %v", err)
		}
		emptyTOC, relEmptyTOC, err := readTOC(ef, diskEmpty, nil, nil)
		if err != nil {
			t.Fatalf("readTOC(empty): %v", err)
		}
		relEmptyTOC()
		if len(emptyTOC.metrics) != 0 {
			t.Fatalf("empty segment metrics = %d, want 0", len(emptyTOC.metrics))
		}
		emptyPost, relEmptyPost, err := readPostings(ef, diskEmpty, 0, nil, nil)
		if err != nil {
			t.Fatalf("readPostings(empty): %v", err)
		}
		relEmptyPost()
		if len(emptyPost.labels) != 0 {
			t.Fatalf("empty segment postings = %d, want 0", len(emptyPost.labels))
		}
	})
}

func TestSegmentReaderFDCapAndBytePoolAccounting(t *testing.T) {
	root := openTestRoot(t)

	const segCount = 20
	sources := make([]csgSegmentSource, segCount)
	for i := range segCount {
		rel := fmt.Sprintf("seg-%02d.csg", i)
		w, err := newCSGWriterInRoot(root, rel, csgWriterOptions{segmentSeq: uint64(i + 1)})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot(%d): %v", i, err)
		}
		if err := w.addSeries(csgSeriesInput{
			Labels:       makeCanonicalLabels("__name__", fmt.Sprintf("m_%02d", i), "seg", fmt.Sprintf("%d", i)),
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: int64(1000 + i), Value: float64(i) * 10}},
		}); err != nil {
			t.Fatalf("addSeries(%d): %v", i, err)
		}
		env, err := w.finish()
		if err != nil {
			t.Fatalf("finish(%d): %v", i, err)
		}
		sources[i] = csgSegmentSource{
			id:      uint64(i + 1),
			root:    root,
			relPath: rel,
			env:     env,
		}
	}

	t.Run("20 segments cap open FDs at 8 and Close drops to 0", func(t *testing.T) {
		pool := limit.NewBytePool(1 << 20)
		sr := newSegmentReader(config.QueryMaxOpenFDs, nil, pool)
		defer sr.Close()

		// Sequential + reverse + interleaved passes across all 20 segments.
		var baseLinuxFDs int
		if runtime.GOOS == "linux" {
			if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
				baseLinuxFDs = len(entries)
			}
		}
		for pass := range 2 {
			for idx := range segCount {
				i := idx
				if pass == 1 {
					i = segCount - 1 - idx
				}
				src := sources[i]
				env, err := sr.readEnvelope(src)
				if err != nil {
					t.Fatalf("readEnvelope(%d): %v", i, err)
				}
				if env.segmentSeq != uint64(i+1) {
					t.Fatalf("seg %d seq = %d", i, env.segmentSeq)
				}

				toc, relTOC, err := sr.readTOC(src)
				if err != nil {
					t.Fatalf("readTOC(%d): %v", i, err)
				}
				postings, relPost, err := sr.readPostingsWithMem(src, len(toc.metrics), sr.mem)
				if err != nil {
					relTOC()
					t.Fatalf("readPostings(%d): %v", i, err)
				}
				subIdx, relSub, err := sr.readSubIndex(src, toc.metrics[0].subBlocks[0])
				if err != nil {
					relPost()
					relTOC()
					t.Fatalf("readSubIndex(%d): %v", i, err)
				}
				rawChunk, relChunk, err := sr.readChunkBytes(src, toc.metrics[0].subBlocks[0], subIdx.seriesChunks(0)[0])
				if err != nil {
					relSub()
					relPost()
					relTOC()
					t.Fatalf("readChunkBytes(%d): %v", i, err)
				}

				if pool.GlobalUsed() <= 0 {
					t.Fatalf("expected BytePool GlobalUsed > 0 while sections held, got %d", pool.GlobalUsed())
				}

				chk, err := decodeCSGChunk(subIdx.seriesChunks(0)[0].enc, rawChunk)
				if err != nil {
					t.Fatalf("decodeCSGChunk(%d): %v", i, err)
				}
				it := chk.Iterator(nil)
				if it.Next() != chunkenc.ValFloat {
					t.Fatalf("seg %d expected float sample", i)
				}
				gotTS, gotV := it.At()
				if gotTS != int64(1000+i) || gotV != float64(i)*10 {
					t.Fatalf("seg %d sample = (%d, %g), want (%d, %g)", i, gotTS, gotV, 1000+i, float64(i)*10)
				}

				// Verify postings lookup on every segment too.
				ords, exact, _, found := postings.metricsForLabelValue("seg", fmt.Sprintf("%d", i))
				if !exact || !found || !slices.Equal(ords, []uint32{0}) {
					t.Fatalf("seg %d postings mismatch", i)
				}

				relChunk()
				relSub()
				relPost()
				relTOC()
				if pool.GlobalUsed() != 0 {
					t.Fatalf("BytePool GlobalUsed after release = %d, want 0", pool.GlobalUsed())
				}
				if got := sr.openFDCount(); got > config.QueryMaxOpenFDs {
					t.Fatalf("openFDCount = %d, exceeds %d", got, config.QueryMaxOpenFDs)
				}
				if runtime.GOOS == "linux" && baseLinuxFDs > 0 {
					if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
						if delta := len(entries) - baseLinuxFDs; delta > config.QueryMaxOpenFDs+2 {
							t.Fatalf("OS /proc/self/fd grew by %d (base=%d cur=%d), exceeds cap %d",
								delta, baseLinuxFDs, len(entries), config.QueryMaxOpenFDs)
						}
					}
				}
			}
		}

		// Concurrent reads under -race also stay <= 8 open FDs.
		var wg sync.WaitGroup
		errCh := make(chan error, segCount)
		for i := range segCount {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				toc, rel, err := sr.readTOC(sources[idx])
				if err != nil {
					errCh <- err
					return
				}
				if len(toc.metrics) != 1 {
					errCh <- fmt.Errorf("seg %d metric count = %d", idx, len(toc.metrics))
				}
				rel()
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent readTOC err: %v", err)
		}

		if peak := sr.peakOpenFDs(); peak > config.QueryMaxOpenFDs || peak != config.QueryMaxOpenFDs {
			t.Fatalf("peakOpenFDs = %d, want %d (<= %d)", peak, config.QueryMaxOpenFDs, config.QueryMaxOpenFDs)
		}
		if pool.GlobalUsed() != 0 {
			t.Fatalf("BytePool GlobalUsed after concurrent reads = %d, want 0", pool.GlobalUsed())
		}

		if err := sr.Close(); err != nil {
			t.Fatalf("sr.Close: %v", err)
		}
		if got := sr.openFDCount(); got != 0 {
			t.Fatalf("openFDCount after Close = %d, want 0", got)
		}
		// Close is idempotent and subsequent reads fail with os.ErrClosed.
		if err := sr.Close(); err != nil {
			t.Fatalf("second sr.Close: %v", err)
		}
		if _, _, err := sr.readTOC(sources[0]); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("readTOC after Close err = %v, want os.ErrClosed", err)
		}
	})

	t.Run("tight BytePool rejects oversized read and leaks zero bytes", func(t *testing.T) {
		tightPool := limit.NewBytePool(32) // smaller than TOC section bytes
		sr := newSegmentReader(config.QueryMaxOpenFDs, nil, tightPool)
		defer sr.Close()

		_, _, err := sr.readTOC(sources[0])
		if !errors.Is(err, limit.ErrPoolLimitExceeded) && !errors.Is(err, limit.ErrPoolExhausted) {
			t.Fatalf("readTOC with 32B pool: err = %v, want ErrPoolLimitExceeded or ErrPoolExhausted", err)
		}
		if got := tightPool.GlobalUsed(); got != 0 {
			t.Fatalf("tightPool.GlobalUsed() after rejection = %d, want 0", got)
		}

		// Also test pool exhaustion when another holder has all headroom.
		sharedPool := limit.NewBytePool(512)
		if err := sharedPool.TryAcquire(500); err != nil {
			t.Fatalf("TryAcquire(other): %v", err)
		}
		defer sharedPool.Release(500)

		sr2 := newSegmentReader(config.QueryMaxOpenFDs, nil, sharedPool)
		defer sr2.Close()
		_, _, err = sr2.readTOC(sources[0])
		if !errors.Is(err, limit.ErrPoolExhausted) {
			t.Fatalf("readTOC with exhausted pool: err = %v, want ErrPoolExhausted", err)
		}
		if got := sharedPool.GlobalUsed(); got != 500 {
			t.Fatalf("sharedPool used = %d after rejection, want 500 (the other holder only)", got)
		}

		// Mid-stream Zstd decode BytePool rejection: room for compressed TOC,
		// not enough for compressed + uncompressed decoded bytes -> 0 leaked bytes.
		midCap := int64(sources[0].env.tocLen) + 4
		midPool := limit.NewBytePool(midCap)
		srMid := newSegmentReader(config.QueryMaxOpenFDs, nil, midPool)
		defer srMid.Close()
		_, _, err = srMid.readTOC(sources[0])
		if !errors.Is(err, limit.ErrPoolExhausted) && !errors.Is(err, limit.ErrPoolLimitExceeded) {
			t.Fatalf("mid-stream BytePool cap (%d B): err = %v, want pool error", midCap, err)
		}
		if got := midPool.GlobalUsed(); got != 0 {
			t.Fatalf("midPool.GlobalUsed() after mid-stream rejection = %d, want 0", got)
		}
	})
}

type failOnReadAt struct {
	t *testing.T
}

func (f failOnReadAt) ReadAt(_ []byte, off int64) (int, error) {
	f.t.Fatalf("unexpected ReadAt at offset %d on oversized compressed section", off)
	return 0, io.EOF
}

type headerFooterOnlyReaderAt struct {
	hdr      [csgHeaderSize]byte
	ftr      [csgFooterSize]byte
	fileSize int64
}

func (r headerFooterOnlyReaderAt) ReadAt(p []byte, off int64) (int, error) {
	switch {
	case off == 0 && len(p) == csgHeaderSize:
		return copy(p, r.hdr[:]), nil
	case off == r.fileSize-csgFooterSize && len(p) == csgFooterSize:
		return copy(p, r.ftr[:]), nil
	default:
		return 0, io.ErrUnexpectedEOF
	}
}

func TestCSGOversizedCompressedSectionRejectedBeforePoolOrAlloc(t *testing.T) {
	const oversizedLen uint32 = csgMaxSectionReadBytes + 64<<10 + 1
	const fakeFileSize int64 = csgHeaderSize + 64 + int64(oversizedLen) + csgFooterSize

	// 1. Corrupt footer with tocLen > 4 MiB + 64 KiB rejected by openCSGEnvelope.
	var hf headerFooterOnlyReaderAt
	hf.fileSize = fakeFileSize
	copy(hf.hdr[0:4], csgMagic[:])
	binary.LittleEndian.PutUint16(hf.hdr[4:6], csgVersion)
	binary.LittleEndian.PutUint64(hf.hdr[8:16], 1)

	binary.LittleEndian.PutUint64(hf.ftr[0:8], csgHeaderSize+64)
	binary.LittleEndian.PutUint32(hf.ftr[8:12], oversizedLen)
	binary.LittleEndian.PutUint32(hf.ftr[12:16], 0)
	binary.LittleEndian.PutUint64(hf.ftr[16:24], csgHeaderSize)
	binary.LittleEndian.PutUint32(hf.ftr[24:28], 64)
	binary.LittleEndian.PutUint32(hf.ftr[28:32], 0)
	copy(hf.ftr[32:36], csgMagic[:])

	if _, err := openCSGEnvelope(hf, fakeFileSize); !errors.Is(err, errCorruptSegment) {
		t.Fatalf("openCSGEnvelope(oversized tocLen): err = %v, want errCorruptSegment", err)
	}

	// 2. Forged envelope with oversized tocLen passed to readTOC must fail with
	// errCorruptSegment BEFORE BytePool.TryAcquire, make, or ReadAt (both mem==nil and tight BytePool).
	forgedEnv := csgEnvelope{
		segmentSeq: 1,
		postOff:    csgHeaderSize,
		postLen:    64,
		tocOff:     csgHeaderSize + 64,
		tocLen:     oversizedLen,
		fileSize:   fakeFileSize,
	}
	if _, _, err := readTOC(failOnReadAt{t: t}, forgedEnv, nil, nil); !errors.Is(err, errCorruptSegment) {
		t.Fatalf("readTOC(mem=nil, oversized tocLen): err = %v, want errCorruptSegment", err)
	}

	smallPool := limit.NewBytePool(1024)
	_, _, err := readTOC(failOnReadAt{t: t}, forgedEnv, nil, smallPool)
	if !errors.Is(err, errCorruptSegment) {
		t.Fatalf("readTOC(smallPool, oversized tocLen): err = %v, want errCorruptSegment (not pool error)", err)
	}
	if errors.Is(err, limit.ErrPoolLimitExceeded) || errors.Is(err, limit.ErrPoolExhausted) {
		t.Fatalf("readTOC(smallPool, oversized tocLen) returned pool error instead of errCorruptSegment: %v", err)
	}
	if got := smallPool.GlobalUsed(); got != 0 {
		t.Fatalf("smallPool.GlobalUsed() = %d, want 0", got)
	}

	// 3. Corrupt TOC payload carrying subIdxLen > 4 MiB + 64 KiB rejected by parseTOC.
	var badTOC []byte
	badTOC = binary.LittleEndian.AppendUint32(badTOC, 1) // metricCount
	badTOC = binary.LittleEndian.AppendUint32(badTOC, 1) // nameLen
	badTOC = append(badTOC, 'm')
	badTOC = binary.LittleEndian.AppendUint64(badTOC, 1000) // minTS
	badTOC = binary.LittleEndian.AppendUint64(badTOC, 1000) // maxTS
	badTOC = binary.LittleEndian.AppendUint32(badTOC, 1)    // seriesCount
	badTOC = binary.LittleEndian.AppendUint32(badTOC, 1)    // subBlockCount
	badTOC = binary.LittleEndian.AppendUint64(badTOC, csgHeaderSize)
	badTOC = binary.LittleEndian.AppendUint32(badTOC, oversizedLen) // subIdxLen > 4 MiB + 64 KiB
	badTOC = binary.LittleEndian.AppendUint32(badTOC, 0)            // subIdxCRC
	badTOC = binary.LittleEndian.AppendUint64(badTOC, csgHeaderSize)
	badTOC = binary.LittleEndian.AppendUint64(badTOC, 0) // chunksLen

	bigPostEnv := csgEnvelope{
		postOff:  uint64(csgHeaderSize) + uint64(oversizedLen) + 64,
		fileSize: fakeFileSize + 1024,
	}
	if _, err := parseTOC(badTOC, bigPostEnv, nil); !errors.Is(err, errCorruptSegment) {
		t.Fatalf("parseTOC(oversized subIdxLen): err = %v, want errCorruptSegment", err)
	}
}

func TestCSGPostingsStage3TruncationFallback(t *testing.T) {
	root := openTestRoot(t)

	for _, tc := range []struct {
		name string
		cap  int
	}{
		{name: "partial truncation keeps cap <= 96 B", cap: 96},
		{name: "full truncation at 5 B header keeps finish succeeding", cap: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relPath := fmt.Sprintf("seg-postings-trunc-%d.csg", tc.cap)
			w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{
				segmentSeq:       30,
				postingsWriteCap: tc.cap,
			})
			if err != nil {
				t.Fatalf("newCSGWriterInRoot: %v", err)
			}

			// Create 20 distinct long label names so even Stage 2 (AllMetrics) exceeds tc.cap.
			pairs := []string{"__name__", "many_labels_metric"}
			for i := range 20 {
				pairs = append(pairs, fmt.Sprintf("distinct_label_name_%02d_padding", i), "v")
			}
			if err := w.addSeries(csgSeriesInput{
				Labels:       makeCanonicalLabels(pairs...),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: 1}},
			}); err != nil {
				t.Fatalf("addSeries: %v", err)
			}
			env, err := w.finish()
			if err != nil {
				t.Fatalf("finish failed under tight postingsWriteCap=%d: %v", tc.cap, err)
			}

			f, err := root.Open(relPath)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer f.Close()

			raw, relRaw, err := readAndDecodeSection(
				func(dst []byte, off int64) error { return readFullAt(f, dst, off) },
				env.fileSize, "postings", env.postOff, env.postLen, env.postCRC,
				csgMaxSectionReadBytes, nil, nil,
			)
			if err != nil {
				t.Fatalf("readAndDecodeSection(postings): %v", err)
			}
			relRaw()
			if len(raw) > tc.cap {
				t.Fatalf("uncompressed postings bytes = %d, exceeds write cap %d", len(raw), tc.cap)
			}

			postings, relPost, err := readPostings(f, env, int(env.metricCount), nil, nil)
			if err != nil {
				t.Fatalf("readPostings: %v", err)
			}
			defer relPost()

			if !postings.truncated {
				t.Fatal("expected postings.truncated == true under Stage 3 truncation")
			}

			// Every omitted label (and any unseen label) must fall back to allMetrics=true, found=true
			// so pruning has zero false negatives.
			for i := range 20 {
				lblName := fmt.Sprintf("distinct_label_name_%02d_padding", i)
				_, allMetrics, found := postings.metricsForLabel(lblName)
				if !allMetrics || !found {
					t.Fatalf("metricsForLabel(%q): allMetrics=%v found=%v, want true/true", lblName, allMetrics, found)
				}
				_, exact, allMetrics, found := postings.metricsForLabelValue(lblName, "v")
				if exact || !allMetrics || !found {
					t.Fatalf("metricsForLabelValue(%q, v): exact=%v allMetrics=%v found=%v, want false/true/true", lblName, exact, allMetrics, found)
				}
			}
		})
	}
}

func TestCSGZeroMetricSegmentRejectsCorruptPostingOrdinal(t *testing.T) {
	buildCorruptZeroMetricPostings := func(ord uint32) []byte {
		var raw []byte
		raw = append(raw, 0)                             // flags = 0
		raw = binary.LittleEndian.AppendUint32(raw, 1)   // labelCount = 1
		raw = binary.LittleEndian.AppendUint32(raw, 3)   // nameLen = 3
		raw = append(raw, "env"...)                      // name
		raw = append(raw, csgPostingsModeNameOnly)       // mode = NameOnly
		raw = binary.LittleEndian.AppendUint32(raw, 1)   // ordCount = 1
		raw = binary.LittleEndian.AppendUint32(raw, ord) // corrupt metricOrd on 0-metric segment
		return raw
	}

	for _, badOrd := range []uint32{0, 999} {
		raw := buildCorruptZeroMetricPostings(badOrd)
		if _, err := parsePostings(raw, 0, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("parsePostings(ord=%d, metricCount=0): err = %v, want errCorruptSegment", badOrd, err)
		}
		// Negative metricCount explicitly denotes unknown metric count and accepts the ordinal.
		if p, err := parsePostings(raw, -1, nil); err != nil || len(p.labels) != 1 {
			t.Fatalf("parsePostings(ord=%d, metricCount=-1): p=%v err=%v, want success", badOrd, p, err)
		}

		// End-to-end via readPostings on a 0-metric .csg file.
		compPost, err := defaultZstdPool.encode(raw)
		if err != nil {
			t.Fatalf("encode postings: %v", err)
		}
		var emptyTOC [4]byte
		compTOC, err := defaultZstdPool.encode(emptyTOC[:])
		if err != nil {
			t.Fatalf("encode empty toc: %v", err)
		}
		var file bytes.Buffer
		var hdr [csgHeaderSize]byte
		copy(hdr[0:4], csgMagic[:])
		binary.LittleEndian.PutUint16(hdr[4:6], csgVersion)
		binary.LittleEndian.PutUint64(hdr[8:16], 1)
		file.Write(hdr[:])
		postOff := uint64(file.Len())
		file.Write(compPost)
		tocOff := uint64(file.Len())
		file.Write(compTOC)
		var ftr [csgFooterSize]byte
		binary.LittleEndian.PutUint64(ftr[0:8], tocOff)
		binary.LittleEndian.PutUint32(ftr[8:12], uint32(len(compTOC)))
		binary.LittleEndian.PutUint32(ftr[12:16], crc32.Checksum(compTOC, csgCRC32CTable))
		binary.LittleEndian.PutUint64(ftr[16:24], postOff)
		binary.LittleEndian.PutUint32(ftr[24:28], uint32(len(compPost)))
		binary.LittleEndian.PutUint32(ftr[28:32], crc32.Checksum(compPost, csgCRC32CTable))
		copy(ftr[32:36], csgMagic[:])
		file.Write(ftr[:])

		data := file.Bytes()
		env, err := openCSGEnvelope(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("openCSGEnvelope: %v", err)
		}
		toc, relTOC, err := readTOC(bytes.NewReader(data), env, nil, nil)
		if err != nil {
			t.Fatalf("readTOC: %v", err)
		}
		relTOC()
		if len(toc.metrics) != 0 {
			t.Fatalf("expected 0 metrics in TOC, got %d", len(toc.metrics))
		}
		if _, _, err := readPostings(bytes.NewReader(data), env, len(toc.metrics), nil, nil); !errors.Is(err, errCorruptSegment) {
			t.Fatalf("readPostings(ord=%d, metricCount=0): err = %v, want errCorruptSegment", badOrd, err)
		}
	}
}

func TestCSGWriterClonesCallerLabelAndExemplarSlices(t *testing.T) {
	root := openTestRoot(t)
	const relPath = "seg-caller-reuse.csg"

	w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 55})
	if err != nil {
		t.Fatalf("newCSGWriterInRoot: %v", err)
	}

	// Reuse a single scratch label slice and exemplar across all addSeries calls,
	// clobbering them immediately after each call.
	scratchLabels := make([]pipeline.LabelPair, 2)
	scratchExLabels := make([]pipeline.LabelPair, 1)
	scratchEx := csgExemplar{}

	wantLabels := make([][]pipeline.LabelPair, 5)
	wantExemplars := make([]csgExemplar, 5)

	for i := range 5 {
		scratchLabels[0] = pipeline.LabelPair{Name: "__name__", Value: "reused_metric"}
		scratchLabels[1] = pipeline.LabelPair{Name: "instance", Value: fmt.Sprintf("node-%02d", i)}
		scratchExLabels[0] = pipeline.LabelPair{Name: "trace_id", Value: fmt.Sprintf("trace-%02d", i)}
		scratchEx = csgExemplar{
			TimestampMs: int64(2000 + i),
			Value:       float64(i) + 0.25,
			Labels:      scratchExLabels,
		}

		wantLabels[i] = slices.Clone(scratchLabels)
		wantExemplars[i] = csgExemplar{
			TimestampMs: scratchEx.TimestampMs,
			Value:       scratchEx.Value,
			Labels:      slices.Clone(scratchExLabels),
		}

		if err := w.addSeries(csgSeriesInput{
			Labels:       scratchLabels,
			Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: int64(1000 + i), Value: float64(i)}},
			Exemplar:     &scratchEx,
		}); err != nil {
			t.Fatalf("addSeries(%d): %v", i, err)
		}

		// Immediately mutate caller slices and exemplar struct in place.
		scratchLabels[0] = pipeline.LabelPair{Name: "__name__", Value: "CLOBBERED"}
		scratchLabels[1] = pipeline.LabelPair{Name: "instance", Value: "zzz-clobbered"}
		scratchExLabels[0] = pipeline.LabelPair{Name: "trace_id", Value: "CLOBBERED"}
		scratchEx.TimestampMs = 999_999
		scratchEx.Value = -999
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

	toc, relTOC, err := readTOC(f, env, nil, nil)
	if err != nil {
		t.Fatalf("readTOC: %v", err)
	}
	defer relTOC()

	subIdx, relSub, err := readSubIndex(f, env, toc.metrics[0].subBlocks[0], nil, nil)
	if err != nil {
		t.Fatalf("readSubIndex: %v", err)
	}
	defer relSub()

	if len(subIdx.series) != 5 {
		t.Fatalf("series count = %d, want 5", len(subIdx.series))
	}
	for i := range 5 {
		gotLabels := subIdx.seriesLabels(i)
		if !slices.Equal(gotLabels, wantLabels[i]) {
			t.Fatalf("series[%d] labels = %v, want %v", i, gotLabels, wantLabels[i])
		}
		gotEx, ok := subIdx.seriesExemplar(i)
		if !ok {
			t.Fatalf("series[%d] missing exemplar", i)
		}
		if gotEx.TimestampMs != wantExemplars[i].TimestampMs ||
			math.Float64bits(gotEx.Value) != math.Float64bits(wantExemplars[i].Value) ||
			!slices.Equal(gotEx.Labels, wantExemplars[i].Labels) {
			t.Fatalf("series[%d] exemplar = %+v, want %+v", i, gotEx, wantExemplars[i])
		}
	}
}

func TestCSGParsedSectionHeapAccountingInBytePool(t *testing.T) {
	root := openTestRoot(t)

	t.Run("readPostings charges parsed structs, slices, and strings beyond wire size", func(t *testing.T) {
		const relPath = "seg-pool-postings.csg"
		w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 1})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot: %v", err)
		}
		// 200 short 2-byte values on label "k": ~14 B/value on disk vs ~46 B/value on 64-bit heap.
		for i := range 200 {
			if err := w.addSeries(csgSeriesInput{
				Labels:       makeCanonicalLabels("__name__", "m", "k", fmt.Sprintf("%02x", i)),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: float64(i)}},
			}); err != nil {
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

		raw, relRaw, err := readAndDecodeSection(
			func(dst []byte, off int64) error { return readFullAt(f, dst, off) },
			env.fileSize, "postings", env.postOff, env.postLen, env.postCRC,
			csgMaxSectionReadBytes, nil, nil,
		)
		if err != nil {
			t.Fatalf("readAndDecodeSection: %v", err)
		}
		rawLen := int64(len(raw))
		relRaw()

		baseline, relBase, err := readPostings(f, env, int(env.metricCount), nil, nil)
		if err != nil {
			t.Fatalf("baseline readPostings: %v", err)
		}
		wantHeap := int64(unsafe.Sizeof(csgPostings{})) +
			int64(len(baseline.labels))*int64(unsafe.Sizeof(csgPostingsLabel{}))
		for _, lbl := range baseline.labels {
			wantHeap += int64(len(lbl.name)) +
				int64(len(lbl.metricOrds))*int64(unsafe.Sizeof(uint32(0))) +
				int64(len(lbl.values))*int64(unsafe.Sizeof(csgPostingsValue{}))
			for _, v := range lbl.values {
				wantHeap += int64(len(v.value)) + int64(len(v.metricOrds))*int64(unsafe.Sizeof(uint32(0)))
			}
		}
		relBase()

		if wantHeap <= rawLen {
			t.Fatalf("fixture sanity: wantHeap (%d) must exceed wire rawLen (%d)", wantHeap, rawLen)
		}

		// Pool sized above compressed + decompressed wire bytes, but below parsed Go-heap footprint.
		capAboveWire := int64(env.postLen) + rawLen + 64
		if capAboveWire >= wantHeap {
			t.Fatalf("fixture sanity: capAboveWire (%d) must be < wantHeap (%d)", capAboveWire, wantHeap)
		}
		tightPool := limit.NewBytePool(capAboveWire)
		_, _, err = readPostings(f, env, int(env.metricCount), nil, tightPool)
		if !errors.Is(err, limit.ErrPoolExhausted) && !errors.Is(err, limit.ErrPoolLimitExceeded) {
			t.Fatalf("readPostings with cap=%d (< parsedHeap=%d): err = %v, want pool error", capAboveWire, wantHeap, err)
		}
		if got := tightPool.GlobalUsed(); got != 0 {
			t.Fatalf("tightPool.GlobalUsed() after rejection = %d, want 0", got)
		}

		// Roomy pool must hold exact parsed Go-heap footprint (not wire bytes) until release().
		roomyPool := limit.NewBytePool(1 << 20)
		_, rel, err := readPostings(f, env, int(env.metricCount), nil, roomyPool)
		if err != nil {
			t.Fatalf("readPostings(roomy): %v", err)
		}
		if got := roomyPool.GlobalUsed(); got != wantHeap {
			rel()
			t.Fatalf("roomyPool.GlobalUsed() while postings held = %d, want parsed heap %d (wire=%d)", got, wantHeap, rawLen)
		}
		rel()
		if got := roomyPool.GlobalUsed(); got != 0 {
			t.Fatalf("roomyPool.GlobalUsed() after release = %d, want 0", got)
		}
	})

	t.Run("readTOC charges parsed metric and sub-block heap footprint", func(t *testing.T) {
		const relPath = "seg-pool-toc.csg"
		w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 2})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot: %v", err)
		}
		for i := range 60 {
			if err := w.addSeries(csgSeriesInput{
				Labels:       makeCanonicalLabels("__name__", fmt.Sprintf("m%02d", i)),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: float64(i)}},
			}); err != nil {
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

		raw, relRaw, err := readAndDecodeSection(
			func(dst []byte, off int64) error { return readFullAt(f, dst, off) },
			env.fileSize, "toc", env.tocOff, env.tocLen, env.tocCRC,
			csgMaxSectionReadBytes, nil, nil,
		)
		if err != nil {
			t.Fatalf("readAndDecodeSection: %v", err)
		}
		rawLen := int64(len(raw))
		relRaw()

		baseline, relBase, err := readTOC(f, env, nil, nil)
		if err != nil {
			t.Fatalf("baseline readTOC: %v", err)
		}
		wantHeap := int64(unsafe.Sizeof(csgTOC{})) +
			int64(len(baseline.metrics))*int64(unsafe.Sizeof(csgTOCMetric{}))
		for _, m := range baseline.metrics {
			wantHeap += int64(len(m.name)) + int64(len(m.subBlocks))*int64(unsafe.Sizeof(csgSubBlockRef{}))
		}
		relBase()

		if wantHeap <= rawLen {
			t.Fatalf("fixture sanity: wantHeap (%d) must exceed wire rawLen (%d)", wantHeap, rawLen)
		}

		// Pool sized above compressed + decompressed wire bytes, but below wire + parsed heap.
		capAboveWire := int64(env.tocLen) + rawLen + 64
		if capAboveWire >= rawLen+wantHeap {
			t.Fatalf("fixture sanity: capAboveWire (%d) must be < rawLen+wantHeap (%d)", capAboveWire, rawLen+wantHeap)
		}
		tightPool := limit.NewBytePool(capAboveWire)
		_, _, err = readTOC(f, env, nil, tightPool)
		if !errors.Is(err, limit.ErrPoolExhausted) && !errors.Is(err, limit.ErrPoolLimitExceeded) {
			t.Fatalf("readTOC with cap=%d (< raw+parsed=%d): err = %v, want pool error", capAboveWire, rawLen+wantHeap, err)
		}
		if got := tightPool.GlobalUsed(); got != 0 {
			t.Fatalf("tightPool.GlobalUsed() after rejection = %d, want 0", got)
		}

		roomyPool := limit.NewBytePool(1 << 20)
		_, rel, err := readTOC(f, env, nil, roomyPool)
		if err != nil {
			t.Fatalf("readTOC(roomy): %v", err)
		}
		if got := roomyPool.GlobalUsed(); got != wantHeap {
			rel()
			t.Fatalf("roomyPool.GlobalUsed() while TOC held = %d, want parsed heap %d (wire=%d)", got, wantHeap, rawLen)
		}
		rel()
		if got := roomyPool.GlobalUsed(); got != 0 {
			t.Fatalf("roomyPool.GlobalUsed() after release = %d, want 0", got)
		}
	})

	t.Run("readSubIndex charges parsed descriptors, slices, and symbol slab", func(t *testing.T) {
		const relPath = "seg-pool-subidx.csg"
		w, err := newCSGWriterInRoot(root, relPath, csgWriterOptions{segmentSeq: 3})
		if err != nil {
			t.Fatalf("newCSGWriterInRoot: %v", err)
		}
		for i := range 200 {
			if err := w.addSeries(csgSeriesInput{
				Labels:       makeCanonicalLabels("__name__", "m", "i", fmt.Sprintf("%03d", i)),
				Observations: []csgObservation{{Kind: csgObsFloat, TimestampMs: 1000, Value: float64(i)}},
			}); err != nil {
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

		toc, relTOC, err := readTOC(f, env, nil, nil)
		if err != nil {
			t.Fatalf("readTOC: %v", err)
		}
		sbRef := toc.metrics[0].subBlocks[0]
		relTOC()

		raw, relRaw, err := readAndDecodeSection(
			func(dst []byte, off int64) error { return readFullAt(f, dst, off) },
			env.fileSize, "sub-index", sbRef.subIdxOff, sbRef.subIdxLen, sbRef.subIdxCRC,
			csgMaxSectionReadBytes, nil, nil,
		)
		if err != nil {
			t.Fatalf("readAndDecodeSection: %v", err)
		}
		rawLen := int64(len(raw))
		relRaw()

		baseline, relBase, err := readSubIndex(f, env, sbRef, nil, nil)
		if err != nil {
			t.Fatalf("baseline readSubIndex: %v", err)
		}
		wantHeap := int64(unsafe.Sizeof(csgSubIndex{})) +
			int64(len(baseline.symSpans))*int64(unsafe.Sizeof(csgSymbolSpan{})) +
			int64(len(baseline.symSlab)) +
			int64(len(baseline.series))*int64(unsafe.Sizeof(csgSeriesDesc{})) +
			int64(len(baseline.labelSyms))*int64(unsafe.Sizeof(csgLabelSym{})) +
			int64(len(baseline.chunks))*int64(unsafe.Sizeof(csgChunkDesc{})) +
			int64(len(baseline.exemplars))*int64(unsafe.Sizeof(csgExemplarDesc{})) +
			int64(len(baseline.exemplarLabels))*int64(unsafe.Sizeof(csgLabelSym{}))
		relBase()

		if wantHeap <= rawLen {
			t.Fatalf("fixture sanity: wantHeap (%d) must exceed wire rawLen (%d)", wantHeap, rawLen)
		}

		// Pool sized above compressed + decompressed wire bytes, but below wire + parsed heap.
		capAboveWire := int64(sbRef.subIdxLen) + rawLen + 64
		if capAboveWire >= rawLen+wantHeap {
			t.Fatalf("fixture sanity: capAboveWire (%d) must be < rawLen+wantHeap (%d)", capAboveWire, rawLen+wantHeap)
		}
		tightPool := limit.NewBytePool(capAboveWire)
		_, _, err = readSubIndex(f, env, sbRef, nil, tightPool)
		if !errors.Is(err, limit.ErrPoolExhausted) && !errors.Is(err, limit.ErrPoolLimitExceeded) {
			t.Fatalf("readSubIndex with cap=%d (< raw+parsed=%d): err = %v, want pool error", capAboveWire, rawLen+wantHeap, err)
		}
		if got := tightPool.GlobalUsed(); got != 0 {
			t.Fatalf("tightPool.GlobalUsed() after rejection = %d, want 0", got)
		}

		roomyPool := limit.NewBytePool(1 << 20)
		_, rel, err := readSubIndex(f, env, sbRef, nil, roomyPool)
		if err != nil {
			t.Fatalf("readSubIndex(roomy): %v", err)
		}
		if got := roomyPool.GlobalUsed(); got != wantHeap {
			rel()
			t.Fatalf("roomyPool.GlobalUsed() while sub-index held = %d, want parsed heap %d (wire=%d)", got, wantHeap, rawLen)
		}
		rel()
		if got := roomyPool.GlobalUsed(); got != 0 {
			t.Fatalf("roomyPool.GlobalUsed() after release = %d, want 0", got)
		}
	})
}

func TestZstdDecodeBoundedReservesBackingCapacity(t *testing.T) {
	makePayload := func(size int) []byte {
		b := make([]byte, size)
		for i := range b {
			b[i] = byte((i / 64) & 0xff)
		}
		return b
	}

	t.Run("300 KiB payload reserves grown backing capacity before allocation", func(t *testing.T) {
		const plainSize = 300 << 10
		plain := makePayload(plainSize)
		comp, err := defaultZstdPool.encode(plain)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}

		// Pool slightly above len(plain) (300 KiB + 4 KiB) cannot cover the 512 KiB
		// grown backing array (or 256 KiB + 512 KiB transient peak), so decodeBounded
		// must fail with a pool error before allocating and leak 0 bytes.
		tightCap := int64(plainSize) + 4<<10
		tightPool := limit.NewBytePool(tightCap)
		if _, _, err := defaultZstdPool.decodeBounded(comp, csgMaxSectionReadBytes, tightPool); !errors.Is(err, limit.ErrPoolExhausted) && !errors.Is(err, limit.ErrPoolLimitExceeded) {
			t.Fatalf("decodeBounded(300KiB, tightCap=%d): err = %v, want pool error", tightCap, err)
		}
		if got := tightPool.GlobalUsed(); got != 0 {
			t.Fatalf("tightPool.GlobalUsed() after rejection = %d, want 0", got)
		}

		roomyPool := limit.NewBytePool(4 << 20)
		out, rel, err := defaultZstdPool.decodeBounded(comp, csgMaxSectionReadBytes, roomyPool)
		if err != nil {
			t.Fatalf("decodeBounded(300KiB, roomy): %v", err)
		}
		if cap(out) > csgMaxSectionReadBytes {
			rel()
			t.Fatalf("cap(out) = %d, exceeds maxDecoded %d", cap(out), csgMaxSectionReadBytes)
		}
		if got := roomyPool.GlobalUsed(); got != int64(cap(out)) {
			rel()
			t.Fatalf("roomyPool.GlobalUsed() while held = %d, want cap(out) %d (len=%d)", got, cap(out), len(out))
		}
		if !bytes.Equal(out, plain) {
			rel()
			t.Fatal("decoded 300 KiB payload mismatch")
		}
		rel()
		if got := roomyPool.GlobalUsed(); got != 0 {
			t.Fatalf("roomyPool.GlobalUsed() after release = %d, want 0", got)
		}
	})

	t.Run("4 MiB payload clamps cap to maxDecoded and charges full backing capacity", func(t *testing.T) {
		const plainSize = csgMaxSectionReadBytes // 4 MiB (128 x 32 KiB chunks)
		plain := makePayload(plainSize)
		comp, err := defaultZstdPool.encode(plain)
		if err != nil {
			t.Fatalf("encode(4MiB): %v", err)
		}

		// Pool equal to 4 MiB cannot cover the 2 MiB + 4 MiB = 6 MiB transient copy peak.
		tightPool := limit.NewBytePool(plainSize)
		if _, _, err := defaultZstdPool.decodeBounded(comp, csgMaxSectionReadBytes, tightPool); !errors.Is(err, limit.ErrPoolExhausted) && !errors.Is(err, limit.ErrPoolLimitExceeded) {
			t.Fatalf("decodeBounded(4MiB, 4MiB pool): err = %v, want pool error", err)
		}
		if got := tightPool.GlobalUsed(); got != 0 {
			t.Fatalf("tightPool.GlobalUsed() after 4MiB rejection = %d, want 0", got)
		}

		roomyPool := limit.NewBytePool(16 << 20)
		out, rel, err := defaultZstdPool.decodeBounded(comp, csgMaxSectionReadBytes, roomyPool)
		if err != nil {
			t.Fatalf("decodeBounded(4MiB, roomy): %v", err)
		}
		if len(out) != plainSize {
			rel()
			t.Fatalf("len(out) = %d, want %d", len(out), plainSize)
		}
		if cap(out) != plainSize {
			rel()
			t.Fatalf("cap(out) = %d, want exact maxDecoded %d (no geometric overshoot)", cap(out), plainSize)
		}
		if got := roomyPool.GlobalUsed(); got != int64(cap(out)) {
			rel()
			t.Fatalf("roomyPool.GlobalUsed() while 4MiB held = %d, want cap(out) %d", got, cap(out))
		}
		if !bytes.Equal(out, plain) {
			rel()
			t.Fatal("decoded 4 MiB payload mismatch")
		}
		rel()
		if got := roomyPool.GlobalUsed(); got != 0 {
			t.Fatalf("roomyPool.GlobalUsed() after 4MiB release = %d, want 0", got)
		}
	})
}
