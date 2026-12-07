// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/klauspost/compress/s2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"

	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

type spoolScanFunc func(ctx context.Context, opts scanSpoolOptions, cm *compiledMatcherSet, mint, maxt int64, includeObs bool) ([]csgSeriesInput, func(), error)

func openRootTB(tb testing.TB) *os.Root {
	tb.Helper()
	root, err := os.OpenRoot(tb.TempDir())
	if err != nil {
		tb.Fatalf("os.OpenRoot: %v", err)
	}
	tb.Cleanup(func() { _ = root.Close() })
	return root
}

func mustMatcher(tb testing.TB, typ MatchType, name, val string) Matcher {
	tb.Helper()
	m, err := NewMatcher(typ, name, val)
	if err != nil {
		tb.Fatalf("NewMatcher: %v", err)
	}
	return m
}

func mustCompileMatcherSet(tb testing.TB, metric string, ms ...Matcher) *compiledMatcherSet {
	tb.Helper()
	cm, err := compileMatcherSet(metric, ms)
	if err != nil {
		tb.Fatalf("compileMatcherSet: %v", err)
	}
	return &cm
}

// encodeScanResult renders a filtered scan result as bytes. Every float is
// written as its IEEE-754 bit pattern, so StaleNaN, other NaN payloads and -0
// compare exactly, and nil is kept apart from empty.
func encodeScanResult(series []csgSeriesInput) []byte {
	var b bytes.Buffer
	fl := func(v float64) { fmt.Fprintf(&b, "%016x,", math.Float64bits(v)) }
	lbls := func(tag string, ls []pipeline.LabelPair) {
		fmt.Fprintf(&b, "%s nil=%t n=%d{", tag, ls == nil, len(ls))
		for _, lp := range ls {
			fmt.Fprintf(&b, "%q=%q,", lp.Name, lp.Value)
		}
		b.WriteString("}\n")
	}
	spans := func(tag string, s []histogram.Span) {
		fmt.Fprintf(&b, " %s nil=%t %v", tag, s == nil, s)
	}
	fmt.Fprintf(&b, "series nil=%t n=%d\n", series == nil, len(series))
	for _, s := range series {
		lbls("labels", s.Labels)
		fmt.Fprintf(&b, "obs nil=%t n=%d\n", s.Observations == nil, len(s.Observations))
		for _, o := range s.Observations {
			fmt.Fprintf(&b, "kind=%d ts=%d st=%d v=", o.Kind, o.TimestampMs, o.StartTimestampMs)
			fl(o.Value)
			if h := o.Histogram; h != nil {
				fmt.Fprintf(&b, " ih hint=%d schema=%d zt=", h.CounterResetHint, h.Schema)
				fl(h.ZeroThreshold)
				fmt.Fprintf(&b, " zc=%d count=%d sum=", h.ZeroCount, h.Count)
				fl(h.Sum)
				spans("ps", h.PositiveSpans)
				spans("ns", h.NegativeSpans)
				fmt.Fprintf(&b, " pb nil=%t %v nb nil=%t %v cv nil=%t ",
					h.PositiveBuckets == nil, h.PositiveBuckets, h.NegativeBuckets == nil, h.NegativeBuckets, h.CustomValues == nil)
				for _, v := range h.CustomValues {
					fl(v)
				}
			} else {
				b.WriteString(" ih=nil")
			}
			if h := o.FloatHistogram; h != nil {
				fmt.Fprintf(&b, " fh hint=%d schema=%d zt=", h.CounterResetHint, h.Schema)
				fl(h.ZeroThreshold)
				b.WriteString(" zc=")
				fl(h.ZeroCount)
				b.WriteString(" count=")
				fl(h.Count)
				b.WriteString(" sum=")
				fl(h.Sum)
				spans("ps", h.PositiveSpans)
				spans("ns", h.NegativeSpans)
				fmt.Fprintf(&b, " pb nil=%t ", h.PositiveBuckets == nil)
				for _, v := range h.PositiveBuckets {
					fl(v)
				}
				fmt.Fprintf(&b, " nb nil=%t ", h.NegativeBuckets == nil)
				for _, v := range h.NegativeBuckets {
					fl(v)
				}
				fmt.Fprintf(&b, " cv nil=%t ", h.CustomValues == nil)
				for _, v := range h.CustomValues {
					fl(v)
				}
			} else {
				b.WriteString(" fh=nil")
			}
			b.WriteString("\n")
		}
		if s.Exemplar == nil {
			b.WriteString("exemplar=nil\n")
		} else {
			fmt.Fprintf(&b, "exemplar ts=%d v=", s.Exemplar.TimestampMs)
			fl(s.Exemplar.Value)
			lbls(" exlabels", s.Exemplar.Labels)
		}
	}
	return b.Bytes()
}

func fillerSeries(i int, withExemplar bool) spoolSeriesWrite {
	sw := spoolSeriesWrite{
		Labels: makeCanonicalLabels(
			"__name__", fmt.Sprintf("filler_metric_%02d", i%40),
			"instance", fmt.Sprintf("host-%05d", i),
			"job", "filler",
		),
		Floats: []pipeline.FloatSample{
			{TimestampMs: 1000 + int64(i%7)*500, Value: float64(i)},
			{TimestampMs: 2500, Value: math.Float64frombits(value.StaleNaN)},
		},
	}
	if withExemplar {
		sw.Exemplars = []spoolExemplarInput{{TimestampMs: 2500, Value: 1, Labels: makeCanonicalLabels("trace_id", "filler")}}
	}
	if i%5 == 0 {
		sw.Histograms = []pipeline.HistogramSample{
			{TimestampMs: 2000, Int: makeTestIntHistogram(1, histogram.UnknownCounterReset, 3, 0, 1.5, []int64{1, 1}, nil)},
		}
	}
	return sw
}

type scanFixture struct {
	root       *os.Root
	relPath    string
	offsets    []int64
	receivedMs int64
	// spool and decoded (the decoded offset matching each of offsets) let
	// a test scan through the spool's block index.
	spool   *activeSpool
	decoded []int64
}

// writeScanFixtureSpool writes the edge-case series of
// TestActiveSpoolAndSealLosslessRoundTrip (StaleNaN, NaN payloads, +-Inf, -0,
// out-of-order and duplicate timestamps, integer and float native histograms
// with custom buckets, mixed float and histogram ties, exemplars) buried among
// non-matching filler series, in two batches.
func writeScanFixtureSpool(t *testing.T, fillerPerSide int) scanFixture {
	t.Helper()
	root := openTestRoot(t)
	baseTime := time.Date(2026, 6, 1, 12, 17, 30, 0, time.UTC)
	receivedAt := baseTime.Add(15 * time.Second)

	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-filtered.s2",
		SegmentSeq: 3,
		CreatedAt:  baseTime,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}
	t.Cleanup(func() { _ = spool.closeForSeal() })

	negZero := math.Copysign(0, -1)
	ordinaryNaN := math.Float64frombits(0x7ff8000000000001)
	staleNaN := math.Float64frombits(value.StaleNaN)

	sFloat := makeCanonicalLabels("__name__", "float_edge_metric", "0_rank", "alpha", "Zone", "eu-west", "utf8", "café_λ")
	sIntHist := makeCanonicalLabels("__name__", "hist_int_metric", "job", "api")
	sFltHist := makeCanonicalLabels("__name__", "hist_float_metric", "job", "api")
	sMixed := makeCanonicalLabels("__name__", "mixed_tie_metric", "Zone", "us-east")
	sExOnly := makeCanonicalLabels("__name__", "exemplar_only_metric", "0_key", "val")
	sAlpha := makeCanonicalLabels("__name__", "alpha_metric", "0_first", "a", "Zone", "b", "env", "prod")

	ih1 := makeTestIntHistogram(3, histogram.UnknownCounterReset, 10, 2, 12.5, []int64{3, 2, -1}, nil)
	ih2 := makeTestIntHistogram(-4, histogram.CounterReset, 4, 1, 5.0, []int64{2, 1}, nil)
	ih3 := makeTestIntHistogram(8, histogram.NotCounterReset, 7, 0, 9.25, []int64{4, 3}, nil)
	ihCustom := makeTestIntHistogram(histogram.CustomBucketsSchema, histogram.GaugeType, 6, 0, 15.0, []int64{2, 2, -2}, []float64{0.1, 0.5, 1.0})
	fh1 := makeTestFloatHistogram(2, histogram.CounterReset, 12.5, 1.5, 22.75, []float64{3.5, 4.5, 3.0}, nil)
	fhCustom := makeTestFloatHistogram(histogram.CustomBucketsSchema, histogram.GaugeType, 8.0, 0, 11.25, []float64{2.5, 5.5}, []float64{0.25, 1.0})
	fhStale := makeTestFloatHistogram(2, histogram.UnknownCounterReset, 0, 0, staleNaN, nil, nil)
	fhStale.PositiveSpans = nil
	fhStale.PositiveBuckets = nil
	ihTie1 := makeTestIntHistogram(1, histogram.UnknownCounterReset, 5, 1, 4.0, []int64{2, 0}, nil)
	ihTie2 := makeTestIntHistogram(1, histogram.NotCounterReset, 8, 1, 7.0, []int64{3, 1}, nil)
	fhTie3 := makeTestFloatHistogram(1, histogram.UnknownCounterReset, 3.0, 0.5, 2.5, []float64{2.5}, nil)
	ihTie3Win := makeTestIntHistogram(1, histogram.CounterReset, 9, 2, 10.0, []int64{4, -1}, nil)

	batch1 := make([]spoolSeriesWrite, 0, 2*fillerPerSide+6)
	for i := range fillerPerSide {
		batch1 = append(batch1, fillerSeries(i, i%3 == 0))
	}
	batch1 = append(batch1,
		spoolSeriesWrite{
			Labels: sFloat,
			Floats: []pipeline.FloatSample{
				{TimestampMs: 5000, Value: math.Inf(-1)},
				{TimestampMs: 1000, Value: 1.0},
				{TimestampMs: 3000, Value: ordinaryNaN},
				{TimestampMs: 2000, StartTimestampMs: 1500, Value: staleNaN},
				{TimestampMs: 4000, Value: math.Inf(1)},
			},
			Exemplars: []spoolExemplarInput{
				{TimestampMs: 2500, Value: 2.5, Labels: makeCanonicalLabels("trace_id", "t-newer")},
				{TimestampMs: 2000, Value: 2.0, Labels: makeCanonicalLabels("trace_id", "t-older-ignored")},
			},
		},
		spoolSeriesWrite{
			Labels: sIntHist,
			Histograms: []pipeline.HistogramSample{
				{TimestampMs: 2000, StartTimestampMs: 1000, Int: ih2},
				{TimestampMs: 1000, Int: ih1},
			},
		},
		spoolSeriesWrite{
			Labels: sFltHist,
			Histograms: []pipeline.HistogramSample{
				{TimestampMs: 1000, StartTimestampMs: 500, Float: fh1},
				{TimestampMs: 2000, Float: fhCustom},
				{TimestampMs: 3000, Float: fhStale},
			},
		},
		spoolSeriesWrite{
			Labels: sMixed,
			Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: 1.0}},
			Histograms: []pipeline.HistogramSample{
				{TimestampMs: 1000, Int: ihTie1},
				{TimestampMs: 2000, Int: ihTie2},
				{TimestampMs: 3000, Float: fhTie3},
			},
		},
		spoolSeriesWrite{
			Labels:    sExOnly,
			Exemplars: []spoolExemplarInput{{TimestampMs: 0, Value: 42.0, Labels: makeCanonicalLabels("trace_id", "first-zero-ts")}},
		},
		spoolSeriesWrite{
			Labels: sAlpha,
			Floats: []pipeline.FloatSample{{TimestampMs: 0, Value: 99.5}},
		},
	)
	for i := fillerPerSide; i < 2*fillerPerSide; i++ {
		batch1 = append(batch1, fillerSeries(i, i%3 == 0))
	}
	if _, err := spool.appendBatch(batch1, spoolAppendOptions{ReceivedAt: receivedAt}); err != nil {
		t.Fatalf("appendBatch 1: %v", err)
	}
	off1 := spool.publishedOffsetBytes()
	dec1 := spool.decodedPublished.Load()

	batch2 := []spoolSeriesWrite{
		{
			Labels:    sFloat,
			Floats:    []pipeline.FloatSample{{TimestampMs: 1000, Value: negZero}},
			Exemplars: []spoolExemplarInput{{TimestampMs: 2500, Value: 2.75, Labels: makeCanonicalLabels("trace_id", "t-tie-winner")}},
		},
		{
			Labels: sIntHist,
			Histograms: []pipeline.HistogramSample{
				{TimestampMs: 3000, Int: ih3},
				{TimestampMs: 4000, StartTimestampMs: 3500, Int: ihCustom},
			},
		},
		{
			Labels:     sMixed,
			Floats:     []pipeline.FloatSample{{TimestampMs: 2000, Value: staleNaN}},
			Histograms: []pipeline.HistogramSample{{TimestampMs: 3000, Int: ihTie3Win}},
		},
	}
	// Re-sample half the existing fillers (frames only) and add new fillers
	// (fresh SERIES_DEFs after the matching series were defined).
	for i := 0; i < 3*fillerPerSide; i += 2 {
		batch2 = append(batch2, fillerSeries(i, i%4 == 0))
	}
	if _, err := spool.appendBatch(batch2, spoolAppendOptions{ReceivedAt: receivedAt}); err != nil {
		t.Fatalf("appendBatch 2: %v", err)
	}
	off2 := spool.publishedOffsetBytes()
	dec2 := spool.decodedPublished.Load()
	return scanFixture{
		root: root, relPath: spool.relPath, offsets: []int64{off1, off2}, receivedMs: receivedAt.UnixMilli(),
		spool: spool, decoded: []int64{dec1, dec2},
	}
}

func runScan(t *testing.T, fn spoolScanFunc, root *os.Root, relPath string, off int64, cm *compiledMatcherSet, mint, maxt int64, includeObs bool) (enc []byte, held int64, pool *limit.BytePool, release func(), err error) {
	t.Helper()
	pool = limit.NewBytePool(1 << 30)
	series, rel, err := fn(context.Background(), scanSpoolOptions{
		Root:            root,
		RelPath:         relPath,
		PublishedOffset: off,
		Mem:             pool,
	}, cm, mint, maxt, includeObs)
	if err != nil {
		return nil, pool.GlobalUsed(), pool, nil, err
	}
	return encodeScanResult(series), pool.GlobalUsed(), pool, rel, nil
}

// TestScanSpoolFilteredMatchesLegacy proves the allocation-free SERIES_DEF
// filter returns byte-identical series, observations, histograms and
// exemplars, and holds the same BytePool reservation, as the pre-#102 path
// for every matcher shape, window and spool offset below.
func TestScanSpoolFilteredMatchesLegacy(t *testing.T) {
	t.Parallel()
	fx := writeScanFixtureSpool(t, 300)

	type matcherCase struct {
		name string
		cm   func(t *testing.T) *compiledMatcherSet
	}
	set := func(metric string, ms ...[3]string) func(t *testing.T) *compiledMatcherSet {
		return func(t *testing.T) *compiledMatcherSet {
			out := make([]Matcher, 0, len(ms))
			for _, m := range ms {
				var typ MatchType
				switch m[1] {
				case "=":
					typ = MatchEqual
				case "!=":
					typ = MatchNotEqual
				case "=~":
					typ = MatchRegexp
				case "!~":
					typ = MatchNotRegexp
				default:
					t.Fatalf("bad op %q", m[1])
				}
				out = append(out, mustMatcher(t, typ, m[0], m[2]))
			}
			return mustCompileMatcherSet(t, metric, out...)
		}
	}
	matchers := []matcherCase{
		{"nil", func(*testing.T) *compiledMatcherSet { return nil }},
		{"exact_metric", set("float_edge_metric")},
		{"name_regex", set("", [3]string{"__name__", "=~", "hist_.*|mixed_tie_metric"})},
		{"label_eq", set("", [3]string{"job", "=", "api"})},
		{"label_neq_absent_ok", set("", [3]string{"Zone", "!=", "us-east"}, [3]string{"job", "!=", "filler"})},
		{"name_not_regex", set("", [3]string{"__name__", "!~", "filler_.*"})},
		{"absent_label_empty_regex", set("", [3]string{"instance", "=~", ""})},
		{"utf8_value", set("", [3]string{"utf8", "=~", "caf.*"})},
		{"selective_filler", set("filler_metric_07", [3]string{"instance", "=~", "host-0004.*"})},
		{"impossible", set("float_edge_metric", [3]string{"__name__", "=", "hist_int_metric"})},
		{"no_match", set("does_not_exist")},
	}
	windows := [][2]int64{
		{math.MinInt64, math.MaxInt64},
		{1500, 2600},
		{3000, 3000},
		{fx.receivedMs, fx.receivedMs},
		{0, 999},
		{5001, fx.receivedMs - 1},
	}

	var sawIntHist, sawFloatHist, sawExemplar, sawStaleNaN, sawEmpty, sawFiller bool
	for _, mc := range matchers {
		for _, w := range windows {
			for _, includeObs := range []bool{true, false} {
				for oi, off := range fx.offsets {
					name := fmt.Sprintf("%s/w=%d..%d/obs=%t/off=%d", mc.name, w[0], w[1], includeObs, oi)
					cm := mc.cm(t)
					wantEnc, wantHeld, wantPool, wantRel, wantErr := runScan(t, scanSpoolFilteredLegacy, fx.root, fx.relPath, off, cm, w[0], w[1], includeObs)
					gotEnc, gotHeld, gotPool, gotRel, gotErr := runScan(t, scanSpoolFiltered, fx.root, fx.relPath, off, cm, w[0], w[1], includeObs)
					if wantErr != nil || gotErr != nil {
						t.Fatalf("%s: unexpected error: legacy=%v current=%v", name, wantErr, gotErr)
					}
					if !bytes.Equal(gotEnc, wantEnc) {
						t.Fatalf("%s: result differs from legacy path\n--- legacy ---\n%s\n--- current ---\n%s", name, wantEnc, gotEnc)
					}
					if gotHeld != wantHeld {
						t.Fatalf("%s: BytePool held after scan = %d, legacy = %d", name, gotHeld, wantHeld)
					}
					wantRel()
					gotRel()
					if u := wantPool.GlobalUsed(); u != 0 {
						t.Fatalf("%s: legacy pool not released: %d", name, u)
					}
					if u := gotPool.GlobalUsed(); u != 0 {
						t.Fatalf("%s: current pool not released after release(): %d", name, u)
					}
					sawIntHist = sawIntHist || bytes.Contains(gotEnc, []byte(" ih hint="))
					sawFloatHist = sawFloatHist || bytes.Contains(gotEnc, []byte(" fh hint="))
					sawExemplar = sawExemplar || bytes.Contains(gotEnc, []byte("exemplar ts="))
					sawStaleNaN = sawStaleNaN || bytes.Contains(gotEnc, fmt.Appendf(nil, "%016x", value.StaleNaN))
					sawEmpty = sawEmpty || string(gotEnc) == "series nil=true n=0\n"
					sawFiller = sawFiller || bytes.Contains(gotEnc, []byte("filler_metric_07"))
				}
			}
		}
	}
	if !sawIntHist || !sawFloatHist || !sawExemplar || !sawStaleNaN || !sawEmpty || !sawFiller {
		t.Fatalf("differential test is vacuous: intHist=%t floatHist=%t exemplar=%t staleNaN=%t empty=%t filler=%t",
			sawIntHist, sawFloatHist, sawExemplar, sawStaleNaN, sawEmpty, sawFiller)
	}
}

func rawSeriesDefFrame(localID uint32, count uint16, strs ...string) []byte {
	b := []byte{spoolTagSeriesDef}
	b = binary.LittleEndian.AppendUint32(b, localID)
	b = binary.LittleEndian.AppendUint16(b, count)
	for _, s := range strs {
		b = binary.LittleEndian.AppendUint32(b, uint32(len(s))) //nolint:gosec // test string length bounded
		b = append(b, s...)
	}
	return b
}

func rawFloatFrame(localID uint32, ts int64, v float64) []byte {
	b := []byte{spoolTagFloat}
	b = binary.LittleEndian.AppendUint32(b, localID)
	b = binary.LittleEndian.AppendUint64(b, uint64(ts)) //nolint:gosec // test timestamp bit pattern
	return binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
}

func writeRawSpool(t *testing.T, root *os.Root, name string, frames ...[]byte) int64 {
	t.Helper()
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("create raw spool: %v", err)
	}
	w := s2.NewWriter(f, s2.WriterBlockSize(spoolS2BlockSize), s2.WriterConcurrency(1))
	for _, fr := range frames {
		if _, err := w.Write(fr); err != nil {
			t.Fatalf("write raw frame: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close s2 writer: %v", err)
	}
	st, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return st.Size()
}

// TestScanSpoolFilteredCorruptSeriesDefMatchesLegacy proves the byte-level
// SERIES_DEF reader rejects the same malformed records, with the same error,
// as the legacy path, whether or not the query would have matched the series,
// and leaves no BytePool reservation behind.
func TestScanSpoolFilteredCorruptSeriesDefMatchesLegacy(t *testing.T) {
	t.Parallel()
	root := openTestRoot(t)
	good := rawSeriesDefFrame(1, 2, "__name__", "m", "job", "a")
	oversize := []byte{spoolTagSeriesDef}
	oversize = binary.LittleEndian.AppendUint32(oversize, 1)
	oversize = binary.LittleEndian.AppendUint16(oversize, 1)
	oversize = binary.LittleEndian.AppendUint32(oversize, spoolMaxStringBytes+1)
	truncated := rawSeriesDefFrame(1, 1, "__name__")
	truncated = binary.LittleEndian.AppendUint32(truncated, 10)
	truncated = append(truncated, "abc"...)

	cases := map[string][][]byte{
		"unsorted":        {rawSeriesDefFrame(1, 2, "job", "a", "__name__", "m")},
		"duplicate_name":  {rawSeriesDefFrame(1, 2, "__name__", "m", "__name__", "n")},
		"empty_name":      {rawSeriesDefFrame(1, 2, "", "x", "__name__", "m")},
		"missing_name":    {rawSeriesDefFrame(1, 1, "job", "a")},
		"empty_name_val":  {rawSeriesDefFrame(1, 1, "__name__", "")},
		"zero_count":      {rawSeriesDefFrame(1, 0)},
		"over_label_cap":  {rawSeriesDefFrame(1, 129)},
		"oversize_string": {oversize},
		"truncated":       {truncated},
		"unknown_localid": {good, rawFloatFrame(2, 1000, 1)},
		"unknown_tag":     {good, {0xEE, 1, 0, 0, 0}},
	}
	for name, frames := range cases {
		off := writeRawSpool(t, root, name+".s2", frames...)
		for _, cmName := range []string{"nil", "match", "nomatch"} {
			var cm *compiledMatcherSet
			switch cmName {
			case "match":
				cm = mustCompileMatcherSet(t, "m")
			case "nomatch":
				cm = mustCompileMatcherSet(t, "zzz")
			}
			_, _, _, _, wantErr := runScan(t, scanSpoolFilteredLegacy, root, name+".s2", off, cm, math.MinInt64, math.MaxInt64, true)
			_, gotHeld, _, _, gotErr := runScan(t, scanSpoolFiltered, root, name+".s2", off, cm, math.MinInt64, math.MaxInt64, true)
			if wantErr == nil {
				t.Fatalf("%s/%s: legacy accepted a corrupt spool", name, cmName)
			}
			if gotErr == nil {
				t.Fatalf("%s/%s: current accepted a corrupt spool legacy rejects with %v", name, cmName, wantErr)
			}
			if gotErr.Error() != wantErr.Error() || errors.Is(gotErr, errCorruptSpool) != errors.Is(wantErr, errCorruptSpool) {
				t.Fatalf("%s/%s: error = %v, legacy = %v", name, cmName, gotErr, wantErr)
			}
			if gotHeld != 0 {
				t.Fatalf("%s/%s: BytePool held %d bytes after error", name, cmName, gotHeld)
			}
		}
	}
}

func writeSelectiveSpool(tb testing.TB, root *os.Root, total, every int) *activeSpool {
	tb.Helper()
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    "spool-selective.s2",
		SegmentSeq: 1,
		CreatedAt:  baseTime,
	})
	if err != nil {
		tb.Fatalf("newActiveSpool: %v", err)
	}
	tb.Cleanup(func() { _ = spool.closeForSeal() })
	const batchSize = 5000
	batch := make([]spoolSeriesWrite, 0, batchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
			tb.Fatalf("appendBatch: %v", err)
		}
		batch = batch[:0]
	}
	baseMs := baseTime.UnixMilli()
	for i := range total {
		name, job := fmt.Sprintf("filler_metric_%02d", i%97), "filler"
		if i%every == 0 {
			name, job = "target_metric", "api"
		}
		floats := make([]pipeline.FloatSample, 4)
		for k := range floats {
			floats[k] = pipeline.FloatSample{TimestampMs: baseMs + int64(k)*15_000, Value: float64(i + k)}
		}
		batch = append(batch, spoolSeriesWrite{
			Labels: makeCanonicalLabels(
				"__name__", name,
				"instance", fmt.Sprintf("host-%06d", i),
				"job", job,
				"zone", fmt.Sprintf("zone-%d", i%3),
			),
			Floats: floats,
		})
		if len(batch) == batchSize {
			flush()
		}
	}
	flush()
	if spool.seriesCount != total {
		tb.Fatalf("spool holds %d series, want %d", spool.seriesCount, total)
	}
	return spool
}

// TestScanSpoolFilteredNonMatchingSeriesDoNotAllocate pins the #102 fix: a
// selective query over a spool of mostly non-matching series must not
// allocate per non-matching SERIES_DEF. The legacy path allocated a label
// slice, every label string and a BytePool wake-up channel per series.
func TestScanSpoolFilteredNonMatchingSeriesDoNotAllocate(t *testing.T) {
	// Not parallel: testing.AllocsPerRun panics in a parallel test.
	const (
		total = 20_000
		every = 1_000
	)
	root := openTestRoot(t)
	spool := writeSelectiveSpool(t, root, total, every)
	cm := mustCompileMatcherSet(t, "target_metric")
	pool := limit.NewBytePool(1 << 32)
	opts := scanSpoolOptions{
		Root:            root,
		RelPath:         spool.relPath,
		PublishedOffset: spool.publishedOffsetBytes(),
		Mem:             pool,
	}
	matched := -1
	allocs := testing.AllocsPerRun(3, func() {
		series, rel, err := scanSpoolFiltered(context.Background(), opts, cm, math.MinInt64, math.MaxInt64, true)
		if err != nil {
			t.Fatalf("scanSpoolFiltered: %v", err)
		}
		matched = len(series)
		rel()
	})
	if want := total / every; matched != want {
		t.Fatalf("matched %d series, want %d", matched, want)
	}
	nonMatching := total - total/every
	perSeries := allocs / float64(nonMatching)
	t.Logf("allocs/scan = %.0f over %d non-matching series (%.4f per series)", allocs, nonMatching, perSeries)
	if perSeries > 0.05 {
		t.Fatalf("allocs/scan = %.0f over %d non-matching series (%.4f per series), want <= 0.05 per series: "+
			"non-matching SERIES_DEF records must be filtered without allocating", allocs, nonMatching, perSeries)
	}
	if u := pool.GlobalUsed(); u != 0 {
		t.Fatalf("BytePool held %d bytes after release", u)
	}
}

// BenchmarkScanSpoolFilteredSelective110k measures a selective query (1% of
// series match) over one active spool of 110,000 series, for the legacy path
// and the current one. 108,900 of the series do not match.
func BenchmarkScanSpoolFilteredSelective110k(b *testing.B) {
	const (
		total = 110_000
		every = 100
	)
	root := openRootTB(b)
	spool := writeSelectiveSpool(b, root, total, every)
	cm := mustCompileMatcherSet(b, "target_metric", mustMatcher(b, MatchEqual, "job", "api"))
	impls := []struct {
		name string
		fn   spoolScanFunc
	}{
		{"legacy", scanSpoolFilteredLegacy},
		{"current", scanSpoolFiltered},
	}
	for _, mode := range []struct {
		name       string
		includeObs bool
	}{{"series", true}, {"names", false}} {
		for _, impl := range impls {
			b.Run("mode="+mode.name+"/impl="+impl.name, func(b *testing.B) {
				pool := limit.NewBytePool(1 << 32)
				opts := scanSpoolOptions{
					Root:            root,
					RelPath:         spool.relPath,
					PublishedOffset: spool.publishedOffsetBytes(),
					Mem:             pool,
				}
				b.ReportAllocs()
				for b.Loop() {
					series, rel, err := impl.fn(context.Background(), opts, cm, math.MinInt64, math.MaxInt64, mode.includeObs)
					if err != nil {
						b.Fatalf("scan: %v", err)
					}
					if len(series) != total/every {
						b.Fatalf("matched %d series, want %d", len(series), total/every)
					}
					rel()
				}
			})
		}
	}
}
