// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"errors"
	"math"
	"unicode/utf8"
	"unsafe"

	"github.com/prometheus/prometheus/model/histogram"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// ErrBatchTooLarge indicates that a single decoded batch's estimated Go-heap
// footprint exceeded DecodeOptions.MaxBatchBytes (mapped to non-retryable HTTP 413).
var ErrBatchTooLarge = errors.New("ingest: decoded batch exceeds max heap bytes")

// DecodeOptions configures sample retention and Go-heap byte accounting during
// Stage 2 decoding.
type DecodeOptions struct {
	RetainSamples bool
	MaxBatchBytes int64
	ReserveExtra  func(delta int64) error
}

// Conservative Go-heap byte estimates derived from unsafe.Sizeof for structures
// retained on pipeline.Batch so estimates never undercount on any architecture.
const (
	estBytesPerSeriesRecord    = int64(unsafe.Sizeof(pipeline.SeriesRecord{}))
	estBytesPerLabelPair       = int64(unsafe.Sizeof(pipeline.LabelPair{}))
	estBytesPerMetadata        = int64(unsafe.Sizeof(pipeline.MetricMetadata{}))
	estBytesPerFloatSample     = int64(unsafe.Sizeof(pipeline.FloatSample{}))
	estBytesPerHistogramSample = int64(unsafe.Sizeof(pipeline.HistogramSample{}))
	estBytesPerIntHistogram    = int64(unsafe.Sizeof(histogram.Histogram{}))
	estBytesPerFloatHistogram  = int64(unsafe.Sizeof(histogram.FloatHistogram{}))
	estBytesPerHistogramSpan   = int64(unsafe.Sizeof(histogram.Span{}))
	estBytesPerIntBucket       = max(16, int64(unsafe.Sizeof(int64(0))))
	estBytesPerFloatBucket     = max(16, int64(unsafe.Sizeof(float64(0))))
	estBytesPerCustomValue     = int64(unsafe.Sizeof(float64(0)))
	estBytesPerExemplar        = max(64, int64(unsafe.Sizeof(pipeline.Exemplar{})))
	estBytesPerExemplarSlot    = int64(unsafe.Sizeof(pipeline.Exemplar{}))
)

type batchBudget struct {
	estBytes      int64
	reserved      int64
	maxBatchBytes int64
	reserveExtra  func(delta int64) error
}

func newBatchBudget(initialReserved int64, opts DecodeOptions) batchBudget {
	if initialReserved < 0 {
		initialReserved = 0
	}
	return batchBudget{
		reserved:      initialReserved,
		maxBatchBytes: opts.MaxBatchBytes,
		reserveExtra:  opts.ReserveExtra,
	}
}

func (b *batchBudget) charge(n int64) error {
	if n <= 0 {
		return nil
	}
	b.estBytes += n
	if b.maxBatchBytes > 0 && b.estBytes > b.maxBatchBytes {
		return ErrBatchTooLarge
	}
	if b.reserveExtra != nil && b.estBytes > b.reserved {
		delta := b.estBytes - b.reserved
		if err := b.reserveExtra(delta); err != nil {
			return err
		}
		b.reserved += delta
	}
	return nil
}

type batchTotals struct {
	labelPairs       int
	samples          int
	histograms       int
	histogramBuckets int
	histogramSpans   int
	customValues     int
	exemplars        int
	exemplarBytes    int
	metadata         int
}

func checkedUint32(n int) uint32 {
	if n <= 0 || n > math.MaxUint32 {
		return 0
	}
	return uint32(n)
}

func decodeZigZagInt32(v uint64) (int32, bool) {
	if v > math.MaxUint32 {
		return 0, false
	}
	d := protowire.DecodeZigZag(v)
	if d < math.MinInt32 || d > math.MaxInt32 {
		return 0, false
	}
	return int32(d), true
}

func rollbackBatchPayloads(batch *pipeline.Batch, snapSamples, snapHistograms, snapExemplars, snapExLabels int) {
	if len(batch.FloatSamples) > snapSamples {
		clear(batch.FloatSamples[snapSamples:])
		batch.FloatSamples = batch.FloatSamples[:snapSamples]
	}
	if len(batch.Histograms) > snapHistograms {
		clear(batch.Histograms[snapHistograms:])
		batch.Histograms = batch.Histograms[:snapHistograms]
	}
	if len(batch.Exemplars) > snapExemplars {
		clear(batch.Exemplars[snapExemplars:])
		batch.Exemplars = batch.Exemplars[:snapExemplars]
	}
	if len(batch.ExemplarLabels) > snapExLabels {
		clear(batch.ExemplarLabels[snapExLabels:])
		batch.ExemplarLabels = batch.ExemplarLabels[:snapExLabels]
	}
}

func spareSliceBytes(length, capacity int, elemBytes int64) int64 {
	if capacity <= length || elemBytes <= 0 {
		return 0
	}
	return int64(capacity-length) * elemBytes
}

func finalizeIntHistogramSlices(h *histogram.Histogram) int64 {
	if len(h.PositiveSpans) == 0 {
		h.PositiveSpans = nil
	}
	if len(h.NegativeSpans) == 0 {
		h.NegativeSpans = nil
	}
	if len(h.PositiveBuckets) == 0 {
		h.PositiveBuckets = nil
	}
	if len(h.NegativeBuckets) == 0 {
		h.NegativeBuckets = nil
	}
	if len(h.CustomValues) == 0 {
		h.CustomValues = nil
	}
	var unused int64
	unused += spareSliceBytes(len(h.PositiveSpans), cap(h.PositiveSpans), estBytesPerHistogramSpan)
	unused += spareSliceBytes(len(h.NegativeSpans), cap(h.NegativeSpans), estBytesPerHistogramSpan)
	unused += spareSliceBytes(len(h.PositiveBuckets), cap(h.PositiveBuckets), estBytesPerIntBucket)
	unused += spareSliceBytes(len(h.NegativeBuckets), cap(h.NegativeBuckets), estBytesPerIntBucket)
	unused += spareSliceBytes(len(h.CustomValues), cap(h.CustomValues), estBytesPerCustomValue)
	return unused
}

func finalizeFloatHistogramSlices(fh *histogram.FloatHistogram) int64 {
	if len(fh.PositiveSpans) == 0 {
		fh.PositiveSpans = nil
	}
	if len(fh.NegativeSpans) == 0 {
		fh.NegativeSpans = nil
	}
	if len(fh.PositiveBuckets) == 0 {
		fh.PositiveBuckets = nil
	}
	if len(fh.NegativeBuckets) == 0 {
		fh.NegativeBuckets = nil
	}
	if len(fh.CustomValues) == 0 {
		fh.CustomValues = nil
	}
	var unused int64
	unused += spareSliceBytes(len(fh.PositiveSpans), cap(fh.PositiveSpans), estBytesPerHistogramSpan)
	unused += spareSliceBytes(len(fh.NegativeSpans), cap(fh.NegativeSpans), estBytesPerHistogramSpan)
	unused += spareSliceBytes(len(fh.PositiveBuckets), cap(fh.PositiveBuckets), estBytesPerFloatBucket)
	unused += spareSliceBytes(len(fh.NegativeBuckets), cap(fh.NegativeBuckets), estBytesPerFloatBucket)
	unused += spareSliceBytes(len(fh.CustomValues), cap(fh.CustomValues), estBytesPerCustomValue)
	return unused
}

// finalizeBatchRetainedSlices drops references to empty slice backing arrays
// across batch and every nested SeriesRecord / HistogramSample (making
// discarded allocations GC-eligible immediately) and returns the estimated
// bytes of unused backing capacity remaining on all non-empty retained slices.
func finalizeBatchRetainedSlices(batch *pipeline.Batch) int64 {
	if batch == nil {
		return 0
	}
	if len(batch.Series) == 0 {
		batch.Series = nil
	}
	if len(batch.Metadata) == 0 {
		batch.Metadata = nil
	}
	if len(batch.FloatSamples) == 0 {
		batch.FloatSamples = nil
	}
	if len(batch.Histograms) == 0 {
		batch.Histograms = nil
	}
	if len(batch.Exemplars) == 0 {
		batch.Exemplars = nil
	}
	if len(batch.ExemplarLabels) == 0 {
		batch.ExemplarLabels = nil
	}

	var unused int64
	unused += spareSliceBytes(len(batch.Series), cap(batch.Series), estBytesPerSeriesRecord)
	unused += spareSliceBytes(len(batch.Metadata), cap(batch.Metadata), estBytesPerMetadata)
	unused += spareSliceBytes(len(batch.FloatSamples), cap(batch.FloatSamples), estBytesPerFloatSample)
	unused += spareSliceBytes(len(batch.Histograms), cap(batch.Histograms), estBytesPerHistogramSample)
	unused += spareSliceBytes(len(batch.Exemplars), cap(batch.Exemplars), estBytesPerExemplarSlot)
	unused += spareSliceBytes(len(batch.ExemplarLabels), cap(batch.ExemplarLabels), estBytesPerLabelPair)

	for i := range batch.Series {
		if len(batch.Series[i].Labels) == 0 {
			batch.Series[i].Labels = nil
			continue
		}
		unused += spareSliceBytes(len(batch.Series[i].Labels), cap(batch.Series[i].Labels), estBytesPerLabelPair)
	}
	for i := range batch.Histograms {
		if h := batch.Histograms[i].Int; h != nil {
			unused += finalizeIntHistogramSlices(h)
		}
		if fh := batch.Histograms[i].Float; fh != nil {
			unused += finalizeFloatHistogramSlices(fh)
		}
	}
	return unused
}

type decodedHistogram struct {
	sumBits       uint64
	timestamp     int64
	startTS       int64
	sample        pipeline.HistogramSample
	estBytes      int64
	invalidReason string
}

func decodeHistogram(hb []byte, readStartTS bool, totals *batchTotals, retain bool) (decodedHistogram, error) {
	var (
		res            decodedHistogram
		isInt          bool
		isFloat        bool
		countInt       uint64
		countFloat     float64
		sum            float64
		schema         int32
		zeroThreshold  float64
		zeroCountInt   uint64
		zeroCountFloat float64
		resetHint      histogram.CounterResetHint
		negSpans       []histogram.Span
		posSpans       []histogram.Span
		negDeltas      []int64
		posDeltas      []int64
		negCounts      []float64
		posCounts      []float64
		customValues   []float64
		negSpanCount   int
		posSpanCount   int
		sampleBuckets  int
		sampleCustom   int
		invalidReason  string
	)

	markInvalid := func(reason string) {
		if invalidReason == "" {
			invalidReason = reason
		}
	}

	b := hb
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return decodedHistogram{}, errors.New("malformed histogram wire data")
		}
		b = b[n:]

		switch num {
		case 1: // uint64 count_int
			if typ != protowire.VarintType {
				return decodedHistogram{}, errors.New("malformed histogram count_int wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram count_int")
			}
			b = b[m:]
			isInt = true
			countInt = v

		case 2: // double count_float
			if typ != protowire.Fixed64Type {
				return decodedHistogram{}, errors.New("malformed histogram count_float wire type")
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram count_float")
			}
			b = b[m:]
			isFloat = true
			countFloat = math.Float64frombits(v)

		case 3: // double sum
			if typ != protowire.Fixed64Type {
				return decodedHistogram{}, errors.New("malformed histogram sum wire type")
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram sum")
			}
			b = b[m:]
			res.sumBits = v
			sum = math.Float64frombits(v)

		case 4: // sint32 schema
			if typ != protowire.VarintType {
				return decodedHistogram{}, errors.New("malformed histogram schema wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram schema")
			}
			b = b[m:]
			if s, ok := decodeZigZagInt32(v); !ok {
				markInvalid("invalid_histogram")
			} else {
				schema = s
			}

		case 5: // double zero_threshold
			if typ != protowire.Fixed64Type {
				return decodedHistogram{}, errors.New("malformed histogram zero_threshold wire type")
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram zero_threshold")
			}
			b = b[m:]
			zeroThreshold = math.Float64frombits(v)

		case 6: // uint64 zero_count_int
			if typ != protowire.VarintType {
				return decodedHistogram{}, errors.New("malformed histogram zero_count_int wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram zero_count_int")
			}
			b = b[m:]
			isInt = true
			zeroCountInt = v

		case 7: // double zero_count_float
			if typ != protowire.Fixed64Type {
				return decodedHistogram{}, errors.New("malformed histogram zero_count_float wire type")
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram zero_count_float")
			}
			b = b[m:]
			isFloat = true
			zeroCountFloat = math.Float64frombits(v)

		case 8: // repeated BucketSpan negative_spans
			if typ != protowire.BytesType {
				return decodedHistogram{}, errors.New("malformed histogram negative_spans wire type")
			}
			sb, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram negative_spans")
			}
			b = b[m:]
			totals.histogramSpans++
			if totals.histogramSpans > config.MaxHistogramSpansPerRequest {
				return decodedHistogram{}, errors.New("histogram spans limit exceeded")
			}
			span, valid, err := decodeBucketSpan(sb)
			if err != nil {
				return decodedHistogram{}, err
			}
			negSpanCount++
			if negSpanCount > config.MaxHistogramSpansPerSide {
				markInvalid("histogram_spans_limit_exceeded")
				continue
			}
			if !valid {
				markInvalid("invalid_histogram")
				continue
			}
			if invalidReason == "" {
				negSpans = append(negSpans, span)
			}

		case 9: // repeated sint64 negative_deltas (packed or unpacked)
			isInt = true
			var err error
			b, negDeltas, err = consumeSignedDeltas(b, typ, totals, &sampleBuckets, negDeltas, markInvalid, &invalidReason)
			if err != nil {
				return decodedHistogram{}, err
			}

		case 10: // repeated double negative_counts (packed or unpacked)
			isFloat = true
			var err error
			b, negCounts, err = consumeBucketFloats(b, typ, totals, &sampleBuckets, negCounts, markInvalid, &invalidReason)
			if err != nil {
				return decodedHistogram{}, err
			}

		case 11: // repeated BucketSpan positive_spans
			if typ != protowire.BytesType {
				return decodedHistogram{}, errors.New("malformed histogram positive_spans wire type")
			}
			sb, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram positive_spans")
			}
			b = b[m:]
			totals.histogramSpans++
			if totals.histogramSpans > config.MaxHistogramSpansPerRequest {
				return decodedHistogram{}, errors.New("histogram spans limit exceeded")
			}
			span, valid, err := decodeBucketSpan(sb)
			if err != nil {
				return decodedHistogram{}, err
			}
			posSpanCount++
			if posSpanCount > config.MaxHistogramSpansPerSide {
				markInvalid("histogram_spans_limit_exceeded")
				continue
			}
			if !valid {
				markInvalid("invalid_histogram")
				continue
			}
			if invalidReason == "" {
				posSpans = append(posSpans, span)
			}

		case 12: // repeated sint64 positive_deltas (packed or unpacked)
			isInt = true
			var err error
			b, posDeltas, err = consumeSignedDeltas(b, typ, totals, &sampleBuckets, posDeltas, markInvalid, &invalidReason)
			if err != nil {
				return decodedHistogram{}, err
			}

		case 13: // repeated double positive_counts (packed or unpacked)
			isFloat = true
			var err error
			b, posCounts, err = consumeBucketFloats(b, typ, totals, &sampleBuckets, posCounts, markInvalid, &invalidReason)
			if err != nil {
				return decodedHistogram{}, err
			}

		case 14: // ResetHint reset_hint
			if typ != protowire.VarintType {
				return decodedHistogram{}, errors.New("malformed histogram reset_hint wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram reset_hint")
			}
			b = b[m:]
			if v > uint64(histogram.GaugeType) {
				markInvalid("invalid_histogram")
			} else {
				resetHint = histogram.CounterResetHint(v)
			}

		case 15: // int64 timestamp
			if typ != protowire.VarintType {
				return decodedHistogram{}, errors.New("malformed histogram timestamp wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram timestamp")
			}
			b = b[m:]
			res.timestamp = varintToInt64(v)

		case 16: // repeated double custom_values (packed or unpacked)
			var err error
			b, customValues, err = consumeCustomValues(b, typ, totals, &sampleCustom, customValues, markInvalid, &invalidReason)
			if err != nil {
				return decodedHistogram{}, err
			}

		case 17: // int64 start_timestamp (PRW 2.0 only)
			if readStartTS {
				if typ != protowire.VarintType {
					return decodedHistogram{}, errors.New("malformed histogram start_timestamp wire type")
				}
				v, m := protowire.ConsumeVarint(b)
				if m < 0 {
					return decodedHistogram{}, errors.New("malformed histogram start_timestamp")
				}
				b = b[m:]
				res.startTS = varintToInt64(v)
			} else {
				m := protowire.ConsumeFieldValue(num, typ, b)
				if m < 0 {
					return decodedHistogram{}, errors.New("malformed histogram field")
				}
				b = b[m:]
			}

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return decodedHistogram{}, errors.New("malformed histogram field")
			}
			b = b[m:]
		}
	}

	if isInt && isFloat {
		markInvalid("mixed_histogram_counts")
	}
	if invalidReason != "" {
		res.invalidReason = invalidReason
		return res, nil
	}

	// Enforce finite non-negative zero_threshold (not checked by upstream
	// Validate for exponential schemas).
	if math.IsNaN(zeroThreshold) || math.IsInf(zeroThreshold, 0) || zeroThreshold < 0 {
		res.invalidReason = "invalid_histogram"
		return res, nil
	}

	if len(customValues) == 0 {
		customValues = nil
	}

	if isFloat {
		if !isFiniteNonNegative(countFloat) || !isFiniteNonNegative(zeroCountFloat) ||
			!allFiniteNonNegative(posCounts) || !allFiniteNonNegative(negCounts) {
			res.invalidReason = "invalid_histogram"
			return res, nil
		}
		fh := &histogram.FloatHistogram{
			CounterResetHint: resetHint,
			Schema:           schema,
			ZeroThreshold:    zeroThreshold,
			ZeroCount:        zeroCountFloat,
			Count:            countFloat,
			Sum:              sum,
			PositiveSpans:    posSpans,
			NegativeSpans:    negSpans,
			PositiveBuckets:  posCounts,
			NegativeBuckets:  negCounts,
			CustomValues:     customValues,
		}
		if err := fh.Validate(); err != nil {
			res.invalidReason = "invalid_histogram"
			return res, nil
		}
		if retain {
			res.sample = pipeline.HistogramSample{
				TimestampMs:      res.timestamp,
				StartTimestampMs: res.startTS,
				Float:            fh,
			}
			res.estBytes = estBytesPerHistogramSample + estBytesPerFloatHistogram +
				estBytesPerFloatBucket*int64(len(posCounts)+len(negCounts)) +
				estBytesPerHistogramSpan*int64(len(posSpans)+len(negSpans)) +
				estBytesPerCustomValue*int64(len(customValues))
		}
		return res, nil
	}

	h := &histogram.Histogram{
		CounterResetHint: resetHint,
		Schema:           schema,
		ZeroThreshold:    zeroThreshold,
		ZeroCount:        zeroCountInt,
		Count:            countInt,
		Sum:              sum,
		PositiveSpans:    posSpans,
		NegativeSpans:    negSpans,
		PositiveBuckets:  posDeltas,
		NegativeBuckets:  negDeltas,
		CustomValues:     customValues,
	}
	if err := h.Validate(); err != nil {
		res.invalidReason = "invalid_histogram"
		return res, nil
	}
	if retain {
		res.sample = pipeline.HistogramSample{
			TimestampMs:      res.timestamp,
			StartTimestampMs: res.startTS,
			Int:              h,
		}
		res.estBytes = estBytesPerHistogramSample + estBytesPerIntHistogram +
			estBytesPerIntBucket*int64(len(posDeltas)+len(negDeltas)) +
			estBytesPerHistogramSpan*int64(len(posSpans)+len(negSpans)) +
			estBytesPerCustomValue*int64(len(customValues))
	}
	return res, nil
}

func decodeBucketSpan(sb []byte) (histogram.Span, bool, error) {
	var (
		span  histogram.Span
		valid = true
	)
	b := sb
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return histogram.Span{}, false, errors.New("malformed bucket span wire data")
		}
		b = b[n:]

		switch num {
		case 1: // sint32 offset
			if typ != protowire.VarintType {
				return histogram.Span{}, false, errors.New("malformed bucket span offset wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return histogram.Span{}, false, errors.New("malformed bucket span offset")
			}
			b = b[m:]
			if off, ok := decodeZigZagInt32(v); !ok {
				valid = false
			} else {
				span.Offset = off
			}

		case 2: // uint32 length
			if typ != protowire.VarintType {
				return histogram.Span{}, false, errors.New("malformed bucket span length wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return histogram.Span{}, false, errors.New("malformed bucket span length")
			}
			b = b[m:]
			if v > math.MaxUint32 {
				valid = false
			} else {
				span.Length = uint32(v)
			}

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return histogram.Span{}, false, errors.New("malformed bucket span field")
			}
			b = b[m:]
		}
	}
	return span, valid, nil
}

func consumeSignedDeltas(
	b []byte,
	typ protowire.Type,
	totals *batchTotals,
	sampleBuckets *int,
	dst []int64,
	markInvalid func(string),
	invalidReason *string,
) ([]byte, []int64, error) {
	switch typ {
	case protowire.VarintType:
		v, m := protowire.ConsumeVarint(b)
		if m < 0 {
			return nil, nil, errors.New("malformed histogram deltas")
		}
		b = b[m:]
		totals.histogramBuckets++
		if totals.histogramBuckets > config.MaxHistogramBucketsPerRequest {
			return nil, nil, errors.New("histogram buckets limit exceeded")
		}
		*sampleBuckets++
		if *sampleBuckets > config.MaxHistogramBucketsPerSample {
			markInvalid("histogram_buckets_limit_exceeded")
			return b, dst, nil
		}
		if *invalidReason == "" {
			dst = append(dst, protowire.DecodeZigZag(v))
		}
		return b, dst, nil

	case protowire.BytesType:
		packed, m := protowire.ConsumeBytes(b)
		if m < 0 {
			return nil, nil, errors.New("malformed packed histogram deltas")
		}
		b = b[m:]
		for len(packed) > 0 {
			v, k := protowire.ConsumeVarint(packed)
			if k < 0 {
				return nil, nil, errors.New("malformed varint in histogram deltas")
			}
			packed = packed[k:]
			totals.histogramBuckets++
			if totals.histogramBuckets > config.MaxHistogramBucketsPerRequest {
				return nil, nil, errors.New("histogram buckets limit exceeded")
			}
			*sampleBuckets++
			if *sampleBuckets > config.MaxHistogramBucketsPerSample {
				markInvalid("histogram_buckets_limit_exceeded")
				continue
			}
			if *invalidReason == "" {
				dst = append(dst, protowire.DecodeZigZag(v))
			}
		}
		return b, dst, nil

	default:
		return nil, nil, errors.New("malformed histogram deltas wire type")
	}
}

func consumeBucketFloats(
	b []byte,
	typ protowire.Type,
	totals *batchTotals,
	sampleBuckets *int,
	dst []float64,
	markInvalid func(string),
	invalidReason *string,
) ([]byte, []float64, error) {
	switch typ {
	case protowire.Fixed64Type:
		v, m := protowire.ConsumeFixed64(b)
		if m < 0 {
			return nil, nil, errors.New("malformed histogram counts")
		}
		b = b[m:]
		totals.histogramBuckets++
		if totals.histogramBuckets > config.MaxHistogramBucketsPerRequest {
			return nil, nil, errors.New("histogram buckets limit exceeded")
		}
		*sampleBuckets++
		if *sampleBuckets > config.MaxHistogramBucketsPerSample {
			markInvalid("histogram_buckets_limit_exceeded")
			return b, dst, nil
		}
		if *invalidReason == "" {
			dst = append(dst, math.Float64frombits(v))
		}
		return b, dst, nil

	case protowire.BytesType:
		packed, m := protowire.ConsumeBytes(b)
		if m < 0 {
			return nil, nil, errors.New("malformed packed histogram counts")
		}
		b = b[m:]
		if len(packed)%8 != 0 {
			return nil, nil, errors.New("malformed packed histogram counts length")
		}
		count := len(packed) / 8
		totals.histogramBuckets += count
		if totals.histogramBuckets > config.MaxHistogramBucketsPerRequest {
			return nil, nil, errors.New("histogram buckets limit exceeded")
		}
		*sampleBuckets += count
		if *sampleBuckets > config.MaxHistogramBucketsPerSample {
			markInvalid("histogram_buckets_limit_exceeded")
			return b, dst, nil
		}
		if *invalidReason == "" && count > 0 {
			if dst == nil {
				dst = make([]float64, 0, count)
			}
			for len(packed) > 0 {
				v, k := protowire.ConsumeFixed64(packed)
				if k < 0 {
					return nil, nil, errors.New("malformed packed histogram counts")
				}
				packed = packed[k:]
				dst = append(dst, math.Float64frombits(v))
			}
		}
		return b, dst, nil

	default:
		return nil, nil, errors.New("malformed histogram counts wire type")
	}
}

func consumeCustomValues(
	b []byte,
	typ protowire.Type,
	totals *batchTotals,
	sampleCustom *int,
	dst []float64,
	markInvalid func(string),
	invalidReason *string,
) ([]byte, []float64, error) {
	switch typ {
	case protowire.Fixed64Type:
		v, m := protowire.ConsumeFixed64(b)
		if m < 0 {
			return nil, nil, errors.New("malformed histogram custom_values")
		}
		b = b[m:]
		totals.customValues++
		if totals.customValues > config.MaxCustomValuesPerRequest {
			return nil, nil, errors.New("custom values limit exceeded")
		}
		*sampleCustom++
		if *sampleCustom > config.MaxCustomValuesPerSample {
			markInvalid("histogram_custom_values_limit_exceeded")
			return b, dst, nil
		}
		if *invalidReason == "" {
			dst = append(dst, math.Float64frombits(v))
		}
		return b, dst, nil

	case protowire.BytesType:
		packed, m := protowire.ConsumeBytes(b)
		if m < 0 {
			return nil, nil, errors.New("malformed packed histogram custom_values")
		}
		b = b[m:]
		if len(packed)%8 != 0 {
			return nil, nil, errors.New("malformed packed histogram custom_values length")
		}
		count := len(packed) / 8
		totals.customValues += count
		if totals.customValues > config.MaxCustomValuesPerRequest {
			return nil, nil, errors.New("custom values limit exceeded")
		}
		*sampleCustom += count
		if *sampleCustom > config.MaxCustomValuesPerSample {
			markInvalid("histogram_custom_values_limit_exceeded")
			return b, dst, nil
		}
		if *invalidReason == "" && count > 0 {
			if dst == nil {
				dst = make([]float64, 0, count)
			}
			for len(packed) > 0 {
				v, k := protowire.ConsumeFixed64(packed)
				if k < 0 {
					return nil, nil, errors.New("malformed packed histogram custom_values")
				}
				packed = packed[k:]
				dst = append(dst, math.Float64frombits(v))
			}
		}
		return b, dst, nil

	default:
		return nil, nil, errors.New("malformed histogram custom_values wire type")
	}
}

func isFiniteNonNegative(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
}

func allFiniteNonNegative(xs []float64) bool {
	for _, v := range xs {
		if !isFiniteNonNegative(v) {
			return false
		}
	}
	return true
}

func decodePRW2Exemplar(
	eb []byte,
	symbols []string,
	chargeSymbol func(int) int64,
	totals *batchTotals,
	retain bool,
	batch *pipeline.Batch,
	budget *batchBudget,
) (string, error) {
	var (
		pendingRef    int
		hasPendingRef bool
		exLabelCount  int
		exBytes       int
		valBits       uint64
		ts            int64
		invalidReason string
		pairs         []pipeline.LabelPair
		symRefs       []int
	)

	markInvalid := func(reason string) {
		if invalidReason == "" {
			invalidReason = reason
		}
	}

	consumeRef := func(v uint64) error {
		idx, ok := symbolIndex(v, len(symbols))
		if !ok {
			return errors.New("symbol index out of range")
		}
		if !hasPendingRef {
			pendingRef = idx
			hasPendingRef = true
			return nil
		}
		hasPendingRef = false

		name := symbols[pendingRef]
		val := symbols[idx]
		pairBytes := len(name) + len(val)
		totals.exemplarBytes += pairBytes
		if totals.exemplarBytes > config.MaxExemplarBytesPerRequest {
			return errors.New("exemplar bytes limit exceeded")
		}

		exLabelCount++
		exBytes += pairBytes
		switch {
		case exLabelCount > config.MaxExemplarLabels:
			markInvalid("exemplar_label_limit_exceeded")
		case exBytes > config.MaxExemplarLabelBytes:
			markInvalid("exemplar_label_bytes_exceeded")
		case name == "" || val == "" || !utf8.ValidString(name) || !utf8.ValidString(val):
			markInvalid("invalid_exemplar_label")
		case retain && invalidReason == "":
			pairs = append(pairs, pipeline.LabelPair{Name: name, Value: val})
			symRefs = append(symRefs, pendingRef, idx)
		}
		return nil
	}

	b := eb
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", errors.New("malformed exemplar wire data")
		}
		b = b[n:]

		switch num {
		case 1: // repeated uint32 labels_refs (packed or unpacked)
			switch typ {
			case protowire.BytesType:
				packed, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return "", errors.New("malformed packed exemplar labels_refs")
				}
				b = b[m:]
				for len(packed) > 0 {
					v, k := protowire.ConsumeVarint(packed)
					if k < 0 {
						return "", errors.New("malformed varint in exemplar labels_refs")
					}
					packed = packed[k:]
					if err := consumeRef(v); err != nil {
						return "", err
					}
				}
			case protowire.VarintType:
				v, m := protowire.ConsumeVarint(b)
				if m < 0 {
					return "", errors.New("malformed unpacked exemplar labels_refs")
				}
				b = b[m:]
				if err := consumeRef(v); err != nil {
					return "", err
				}
			default:
				return "", errors.New("malformed exemplar labels_refs wire type")
			}

		case 2: // double value
			if typ != protowire.Fixed64Type {
				return "", errors.New("malformed exemplar value wire type")
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return "", errors.New("malformed exemplar value")
			}
			b = b[m:]
			valBits = v

		case 3: // int64 timestamp
			if typ != protowire.VarintType {
				return "", errors.New("malformed exemplar timestamp wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return "", errors.New("malformed exemplar timestamp")
			}
			b = b[m:]
			ts = varintToInt64(v)

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return "", errors.New("malformed exemplar field")
			}
			b = b[m:]
		}
	}

	if hasPendingRef {
		return "", errors.New("odd exemplar labels_refs length")
	}
	if invalidReason != "" {
		return invalidReason, nil
	}
	if retain {
		cost := estBytesPerExemplar + int64(len(pairs))*estBytesPerLabelPair
		for _, idx := range symRefs {
			cost += chargeSymbol(idx)
		}
		if err := budget.charge(cost); err != nil {
			return "", err
		}
		labelsOff := checkedUint32(len(batch.ExemplarLabels))
		batch.ExemplarLabels = append(batch.ExemplarLabels, pairs...)
		batch.Exemplars = append(batch.Exemplars, pipeline.Exemplar{
			TimestampMs: ts,
			Value:       math.Float64frombits(valBits),
			LabelsOff:   labelsOff,
			LabelsLen:   checkedUint32(len(pairs)),
		})
	}
	return "", nil
}

func decodePRW1Exemplar(
	eb []byte,
	totals *batchTotals,
	retain bool,
	batch *pipeline.Batch,
	budget *batchBudget,
) (string, error) {
	var (
		exLabelCount  int
		exBytes       int
		valBits       uint64
		ts            int64
		invalidReason string
		pairs         []pipeline.LabelPair
	)

	markInvalid := func(reason string) {
		if invalidReason == "" {
			invalidReason = reason
		}
	}

	b := eb
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", errors.New("malformed exemplar wire data")
		}
		b = b[n:]

		switch num {
		case 1: // repeated Label labels
			if typ != protowire.BytesType {
				return "", errors.New("malformed exemplar label wire type")
			}
			lb, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return "", errors.New("malformed exemplar label field")
			}
			b = b[m:]

			rawName, rawVal, err := decodePRW1Label(lb)
			if err != nil {
				return "", err
			}
			pairBytes := len(rawName) + len(rawVal)
			totals.exemplarBytes += pairBytes
			if totals.exemplarBytes > config.MaxExemplarBytesPerRequest {
				return "", errors.New("exemplar bytes limit exceeded")
			}

			exLabelCount++
			exBytes += pairBytes
			switch {
			case exLabelCount > config.MaxExemplarLabels:
				markInvalid("exemplar_label_limit_exceeded")
			case exBytes > config.MaxExemplarLabelBytes:
				markInvalid("exemplar_label_bytes_exceeded")
			case len(rawName) == 0 || len(rawVal) == 0 || !utf8.Valid(rawName) || !utf8.Valid(rawVal):
				markInvalid("invalid_exemplar_label")
			case retain && invalidReason == "":
				pairs = append(pairs, pipeline.LabelPair{
					Name:  string(rawName),
					Value: string(rawVal),
				})
			}

		case 2: // double value
			if typ != protowire.Fixed64Type {
				return "", errors.New("malformed exemplar value wire type")
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return "", errors.New("malformed exemplar value")
			}
			b = b[m:]
			valBits = v

		case 3: // int64 timestamp
			if typ != protowire.VarintType {
				return "", errors.New("malformed exemplar timestamp wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return "", errors.New("malformed exemplar timestamp")
			}
			b = b[m:]
			ts = varintToInt64(v)

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return "", errors.New("malformed exemplar field")
			}
			b = b[m:]
		}
	}

	if invalidReason != "" {
		return invalidReason, nil
	}
	if retain {
		cost := estBytesPerExemplar + int64(len(pairs))*estBytesPerLabelPair + int64(exBytes)
		if err := budget.charge(cost); err != nil {
			return "", err
		}
		labelsOff := checkedUint32(len(batch.ExemplarLabels))
		batch.ExemplarLabels = append(batch.ExemplarLabels, pairs...)
		batch.Exemplars = append(batch.Exemplars, pipeline.Exemplar{
			TimestampMs: ts,
			Value:       math.Float64frombits(valBits),
			LabelsOff:   labelsOff,
			LabelsLen:   checkedUint32(len(pairs)),
		})
	}
	return "", nil
}
