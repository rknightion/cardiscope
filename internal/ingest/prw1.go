// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"errors"
	"math"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// DecodePRW1 decodes an uncompressed prometheus.WriteRequest protobuf payload
// incrementally using protowire, enforcing all structural and size caps before
// allocating slices.
func DecodePRW1(data []byte) (DecodeResult, error) {
	return DecodePRW1WithOptions(data, DecodeOptions{})
}

// DecodePRW1WithOptions decodes an uncompressed prometheus.WriteRequest
// protobuf payload with configurable sample payload retention and Go-heap byte
// budget tracking.
func DecodePRW1WithOptions(data []byte, opts DecodeOptions) (DecodeResult, error) {
	batch := &pipeline.Batch{
		Protocol: pipeline.ProtocolPRW1,
	}
	var (
		res     = DecodeResult{Batch: batch}
		totals  batchTotals
		budget  = newBatchBudget(int64(len(data)), opts)
		tsCount int
	)

	b := data
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return DecodeResult{}, errors.New("malformed protobuf wire data")
		}
		b = b[n:]

		switch num {
		case 1: // repeated TimeSeries timeseries
			if typ != protowire.BytesType {
				return DecodeResult{}, errors.New("malformed timeseries wire type")
			}
			tsRaw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return DecodeResult{}, errors.New("malformed timeseries field")
			}
			b = b[m:]
			tsCount++
			if tsCount > config.MaxTimeSeriesPerRequest {
				return DecodeResult{}, errors.New("timeseries limit exceeded")
			}

			rec, valid, reason, err := decodePRW1TimeSeries(tsRaw, &totals, opts.RetainSamples, batch, &budget)
			if err != nil {
				return DecodeResult{}, err
			}
			if !valid {
				res.InvalidSeries++
				if res.FirstInvalidReason == "" {
					res.FirstInvalidReason = reason
				}
				continue
			}
			batch.Series = append(batch.Series, rec)

		case 3: // repeated MetricMetadata metadata
			if typ != protowire.BytesType {
				return DecodeResult{}, errors.New("malformed metadata wire type")
			}
			mb, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return DecodeResult{}, errors.New("malformed metadata field")
			}
			b = b[m:]
			totals.metadata++
			if totals.metadata > config.MaxMetadataPerRequest {
				return DecodeResult{}, errors.New("metadata limit exceeded")
			}

			meta, err := decodePRW1Metadata(mb)
			if err != nil {
				return DecodeResult{}, err
			}
			metaCost := estBytesPerMetadata + int64(len(meta.FamilyName)+len(meta.Help)+len(meta.Unit))
			if err := budget.charge(metaCost); err != nil {
				return DecodeResult{}, err
			}
			batch.Metadata = append(batch.Metadata, meta)

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return DecodeResult{}, errors.New("malformed protobuf field")
			}
			b = b[m:]
		}
	}

	if err := budget.charge(finalizeBatchRetainedSlices(batch)); err != nil {
		return DecodeResult{}, err
	}
	res.EstBatchBytes = budget.estBytes
	return res, nil
}

func decodePRW1TimeSeries(
	tsRaw []byte,
	totals *batchTotals,
	retain bool,
	batch *pipeline.Batch,
	budget *batchBudget,
) (pipeline.SeriesRecord, bool, string, error) {
	snapSamples := len(batch.FloatSamples)
	snapHistograms := len(batch.Histograms)
	snapExemplars := len(batch.Exemplars)
	snapExLabels := len(batch.ExemplarLabels)
	startEstBytes := budget.estBytes

	var (
		rec           pipeline.SeriesRecord
		labels        []pipeline.LabelPair
		seriesPairs   int
		prevName      string
		hasPrevName   bool
		hasMetricName bool
		invalidReason string
	)

	markInvalid := func(reason string) {
		if invalidReason == "" {
			invalidReason = reason
		}
		labels = nil
	}

	b := tsRaw
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return pipeline.SeriesRecord{}, false, "", errors.New("malformed timeseries wire data")
		}
		b = b[n:]

		switch num {
		case 1: // repeated Label labels
			if typ != protowire.BytesType {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed label wire type")
			}
			lb, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed label field")
			}
			b = b[m:]
			totals.labelPairs++
			if totals.labelPairs > config.MaxLabelPairsPerRequest {
				return pipeline.SeriesRecord{}, false, "", errors.New("label pairs limit exceeded")
			}
			seriesPairs++

			rawName, rawVal, err := decodePRW1Label(lb)
			if err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}
			if seriesPairs > config.MaxLabelsPerSeries {
				markInvalid("label_limit_exceeded")
				continue
			}
			if invalidReason != "" {
				continue
			}
			if len(rawName) == 0 || len(rawVal) == 0 {
				markInvalid("empty_label")
				continue
			}
			if len(rawName) > config.MaxLabelNameBytes || len(rawVal) > config.MaxLabelValueBytes {
				markInvalid("label_size_exceeded")
				continue
			}
			if !utf8.Valid(rawName) || !utf8.Valid(rawVal) {
				markInvalid("invalid_utf8_label")
				continue
			}
			// Copy out of Pool B buffer only after bounds and UTF-8 checks pass.
			name := string(rawName)
			val := string(rawVal)
			if hasPrevName && name <= prevName {
				markInvalid("unsorted_or_duplicate_labels")
				continue
			}
			if err := budget.charge(estBytesPerLabelPair + int64(len(name)+len(val))); err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}
			prevName = name
			hasPrevName = true
			if name == "__name__" {
				hasMetricName = true
			}
			labels = append(labels, pipeline.LabelPair{Name: name, Value: val})

		case 2: // repeated Sample samples
			if typ != protowire.BytesType {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed sample wire type")
			}
			sb, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed sample field")
			}
			b = b[m:]
			totals.samples++
			if totals.samples > config.MaxSamplesPerRequest {
				return pipeline.SeriesRecord{}, false, "", errors.New("samples limit exceeded")
			}
			valBits, ts, _, err := decodeSample(sb, false)
			if err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}
			rec.SampleCount++
			recordObservation(&rec, ts, valBits == StaleNaNBits)
			if retain && invalidReason == "" {
				if err := budget.charge(estBytesPerFloatSample); err != nil {
					return pipeline.SeriesRecord{}, false, "", err
				}
				batch.FloatSamples = append(batch.FloatSamples, pipeline.FloatSample{
					TimestampMs: ts,
					Value:       math.Float64frombits(valBits),
				})
			}

		case 3: // repeated Exemplar exemplars (field 3 in PRW 1.0)
			if typ != protowire.BytesType {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed exemplar wire type")
			}
			eb, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed exemplar field")
			}
			b = b[m:]
			totals.exemplars++
			if totals.exemplars > config.MaxExemplarsPerRequest {
				return pipeline.SeriesRecord{}, false, "", errors.New("exemplars limit exceeded")
			}
			exInvalid, err := decodePRW1Exemplar(eb, totals, retain && invalidReason == "", batch, budget)
			if err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}
			if exInvalid != "" {
				markInvalid(exInvalid)
				continue
			}
			rec.ExemplarCount++

		case 4: // repeated Histogram histograms (field 4 in PRW 1.0)
			if typ != protowire.BytesType {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed histogram wire type")
			}
			hb, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed histogram field")
			}
			b = b[m:]
			totals.histograms++
			if totals.histograms > config.MaxHistogramsPerRequest {
				return pipeline.SeriesRecord{}, false, "", errors.New("histograms limit exceeded")
			}
			dh, err := decodeHistogram(hb, false, totals, retain && invalidReason == "")
			if err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}
			if dh.invalidReason != "" {
				markInvalid(dh.invalidReason)
				continue
			}
			rec.HistogramCount++
			recordObservation(&rec, dh.timestamp, dh.sumBits == StaleNaNBits)
			if retain && invalidReason == "" {
				if err := budget.charge(dh.estBytes); err != nil {
					return pipeline.SeriesRecord{}, false, "", err
				}
				batch.Histograms = append(batch.Histograms, dh.sample)
			}

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed timeseries field")
			}
			b = b[m:]
		}
	}

	if invalidReason == "" && !hasMetricName {
		markInvalid("missing_metric_name")
	}
	if invalidReason != "" {
		rollbackBatchPayloads(batch, snapSamples, snapHistograms, snapExemplars, snapExLabels)
		budget.estBytes = startEstBytes
		return pipeline.SeriesRecord{}, false, invalidReason, nil
	}
	if err := budget.charge(estBytesPerSeriesRecord); err != nil {
		rollbackBatchPayloads(batch, snapSamples, snapHistograms, snapExemplars, snapExLabels)
		budget.estBytes = startEstBytes
		return pipeline.SeriesRecord{}, false, "", err
	}

	rec.Labels = labels
	if retain {
		if n := len(batch.FloatSamples) - snapSamples; n > 0 {
			rec.SamplesOff = checkedUint32(snapSamples)
			rec.SamplesLen = checkedUint32(n)
		}
		if n := len(batch.Histograms) - snapHistograms; n > 0 {
			rec.HistogramsOff = checkedUint32(snapHistograms)
			rec.HistogramsLen = checkedUint32(n)
		}
		if n := len(batch.Exemplars) - snapExemplars; n > 0 {
			rec.ExemplarsOff = checkedUint32(snapExemplars)
			rec.ExemplarsLen = checkedUint32(n)
		}
	}
	return rec, true, "", nil
}

func decodePRW1Label(lb []byte) (name, val []byte, err error) {
	b := lb
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, nil, errors.New("malformed label wire data")
		}
		b = b[n:]

		switch num {
		case 1: // string name
			if typ != protowire.BytesType {
				return nil, nil, errors.New("malformed label name wire type")
			}
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil, nil, errors.New("malformed label name")
			}
			b = b[m:]
			name = raw

		case 2: // string value
			if typ != protowire.BytesType {
				return nil, nil, errors.New("malformed label value wire type")
			}
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil, nil, errors.New("malformed label value")
			}
			b = b[m:]
			val = raw

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return nil, nil, errors.New("malformed label field")
			}
			b = b[m:]
		}
	}
	return name, val, nil
}

func decodePRW1Metadata(mb []byte) (pipeline.MetricMetadata, error) {
	var (
		meta    pipeline.MetricMetadata
		rawHelp []byte
		rawUnit []byte
	)

	b := mb
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return pipeline.MetricMetadata{}, errors.New("malformed metadata wire data")
		}
		b = b[n:]

		switch num {
		case 1: // MetricType type
			if typ != protowire.VarintType {
				return pipeline.MetricMetadata{}, errors.New("malformed metadata type wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return pipeline.MetricMetadata{}, errors.New("malformed metadata type")
			}
			b = b[m:]
			meta.Type = mapMetricType(v)

		case 2: // string metric_family_name
			if typ != protowire.BytesType {
				return pipeline.MetricMetadata{}, errors.New("malformed metric_family_name wire type")
			}
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return pipeline.MetricMetadata{}, errors.New("malformed metric_family_name")
			}
			b = b[m:]
			if len(raw) > config.MaxLabelValueBytes {
				return pipeline.MetricMetadata{}, errors.New("metric_family_name exceeds max byte length")
			}
			meta.FamilyName = string(raw)

		case 4: // string help
			if typ != protowire.BytesType {
				return pipeline.MetricMetadata{}, errors.New("malformed metadata help wire type")
			}
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return pipeline.MetricMetadata{}, errors.New("malformed metadata help")
			}
			b = b[m:]
			rawHelp = raw

		case 5: // string unit
			if typ != protowire.BytesType {
				return pipeline.MetricMetadata{}, errors.New("malformed metadata unit wire type")
			}
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return pipeline.MetricMetadata{}, errors.New("malformed metadata unit")
			}
			b = b[m:]
			rawUnit = raw

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return pipeline.MetricMetadata{}, errors.New("malformed metadata field")
			}
			b = b[m:]
		}
	}

	meta.Help = truncateUTF8Bytes(rawHelp, config.MaxHelpBytes)
	meta.Unit = truncateUTF8Bytes(rawUnit, config.MaxUnitBytes)
	return meta, nil
}

func truncateUTF8Bytes(raw []byte, maxBytes int) string {
	if len(raw) == 0 {
		return ""
	}
	// Bound the string copy before allocating.
	if len(raw) <= maxBytes {
		return string(raw)
	}
	i := maxBytes
	for i > 0 && !utf8.RuneStart(raw[i]) {
		i--
	}
	return string(raw[:i])
}
