// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"errors"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// DecodePRW1 decodes an uncompressed prometheus.WriteRequest protobuf payload
// incrementally using protowire, enforcing all structural and size caps before
// allocating slices.
func DecodePRW1(data []byte, scrubber SecretScrubber) (DecodeResult, error) {
	batch := &pipeline.Batch{
		Protocol: pipeline.ProtocolPRW1,
	}
	var (
		res     = DecodeResult{Batch: batch}
		totals  batchTotals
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

			rec, valid, reason, err := decodePRW1TimeSeries(tsRaw, &totals)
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

			meta, err := decodePRW1Metadata(mb, scrubber)
			if err != nil {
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

	return res, nil
}

func decodePRW1TimeSeries(tsRaw []byte, totals *batchTotals) (pipeline.SeriesRecord, bool, string, error) {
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
			if err := skipSubmessage(eb); err != nil {
				return pipeline.SeriesRecord{}, false, "", err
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
			sumBits, ts, _, err := decodeHistogram(hb, false)
			if err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}
			rec.HistogramCount++
			recordObservation(&rec, ts, sumBits == StaleNaNBits)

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
		return pipeline.SeriesRecord{}, false, invalidReason, nil
	}

	rec.Labels = labels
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

func decodePRW1Metadata(mb []byte, scrubber SecretScrubber) (pipeline.MetricMetadata, error) {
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

	meta.Help = scrubAndTruncateBytes(rawHelp, scrubber, config.MaxHelpBytes)
	meta.Unit = scrubAndTruncateBytes(rawUnit, scrubber, config.MaxUnitBytes)
	return meta, nil
}

func scrubAndTruncateBytes(raw []byte, scrubber SecretScrubber, maxBytes int) string {
	if len(raw) == 0 {
		return ""
	}
	if scrubber != nil {
		return truncateUTF8(scrubber(string(raw)), maxBytes)
	}
	// When no scrubber is configured, bound the string copy before allocating.
	if len(raw) <= maxBytes {
		return string(raw)
	}
	i := maxBytes
	for i > 0 && !utf8.RuneStart(raw[i]) {
		i--
	}
	return string(raw[:i])
}
