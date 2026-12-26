// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"errors"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// StaleNaNBits is the exact IEEE 754 bit representation of Prometheus StaleNaN.
const StaleNaNBits uint64 = 0x7ff0000000000002

// PRW2Mode represents the optional Content-Type mode parameter negotiated for
// Prometheus Remote-Write 2.0 requests.
type PRW2Mode uint8

const (
	PRW2ModeNone PRW2Mode = iota
	PRW2ModeStateless
	PRW2ModeStatelessST
)

// DecodeResult contains the valid portion of a decoded batch together with a
// content-free summary of any skipped invalid individual series and the
// estimated Go-heap bytes retained on Batch.
type DecodeResult struct {
	Batch              *pipeline.Batch
	InvalidSeries      int
	FirstInvalidReason string
	EstBatchBytes      int64
}

// DecodePRW2 decodes an uncompressed io.prometheus.write.v2.Request protobuf
// payload using a two-pass incremental protowire scan that enforces all
// structural caps before allocating per-series slices.
//
// Whole-batch structural or wire errors return a non-nil error (zero items
// written). Per-series validation failures are skipped and counted in
// DecodeResult.InvalidSeries.
func DecodePRW2(data []byte, mode PRW2Mode) (DecodeResult, error) {
	return DecodePRW2WithOptions(data, mode, DecodeOptions{})
}

// DecodePRW2WithOptions decodes an uncompressed io.prometheus.write.v2.Request
// protobuf payload with configurable sample payload retention and Go-heap byte
// budget tracking.
func DecodePRW2WithOptions(data []byte, mode PRW2Mode, opts DecodeOptions) (DecodeResult, error) {
	// Pass 1: collect symbols (field 4) and count timeseries (field 5) while
	// validating top-level wire framing and caps without allocating TimeSeries.
	var (
		symbols []string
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
		case 4: // repeated string symbols
			if typ != protowire.BytesType {
				return DecodeResult{}, errors.New("malformed symbols wire type")
			}
			raw, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return DecodeResult{}, errors.New("malformed symbols field")
			}
			b = b[m:]
			if len(symbols) >= config.MaxSymbols {
				return DecodeResult{}, errors.New("symbols limit exceeded")
			}
			if len(raw) > config.MaxSymbolBytes {
				return DecodeResult{}, errors.New("symbol exceeds max byte length")
			}
			if len(symbols) == 0 && len(raw) != 0 {
				return DecodeResult{}, errors.New("symbols[0] must be empty")
			}
			// Regular string(raw) copies bytes out of data so the decompressed
			// Pool B buffer can be released immediately after Stage 2.
			symbols = append(symbols, string(raw))

		case 5: // repeated TimeSeries timeseries
			if typ != protowire.BytesType {
				return DecodeResult{}, errors.New("malformed timeseries wire type")
			}
			_, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return DecodeResult{}, errors.New("malformed timeseries field")
			}
			b = b[m:]
			tsCount++
			if tsCount > config.MaxTimeSeriesPerRequest {
				return DecodeResult{}, errors.New("timeseries limit exceeded")
			}

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return DecodeResult{}, errors.New("malformed protobuf field")
			}
			b = b[m:]
		}
	}

	batch := &pipeline.Batch{
		Protocol: pipeline.ProtocolPRW2,
	}
	if tsCount == 0 {
		return DecodeResult{Batch: batch}, nil
	}

	// Pass 2: decode each TimeSeries (field 5) against the completed symbol table.
	var (
		totals        batchTotals
		budget        = newBatchBudget(int64(len(data)), opts)
		symbolCharged = make([]bool, len(symbols))
		res           = DecodeResult{Batch: batch}
		initCap       = min(tsCount, 256)
	)
	batch.Series = make([]pipeline.SeriesRecord, 0, initCap)

	b = data
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return DecodeResult{}, errors.New("malformed protobuf wire data")
		}
		b = b[n:]

		if num != 5 {
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return DecodeResult{}, errors.New("malformed protobuf field")
			}
			b = b[m:]
			continue
		}

		tsRaw, m := protowire.ConsumeBytes(b)
		if m < 0 {
			return DecodeResult{}, errors.New("malformed timeseries field")
		}
		b = b[m:]

		rec, valid, reason, err := decodePRW2TimeSeries(
			tsRaw,
			symbols,
			symbolCharged,
			mode,
			&totals,
			opts.RetainSamples,
			batch,
			&budget,
		)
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
	}

	if err := budget.charge(finalizeBatchRetainedSlices(batch)); err != nil {
		return DecodeResult{}, err
	}
	res.EstBatchBytes = budget.estBytes
	return res, nil
}

func decodePRW2TimeSeries(
	tsRaw []byte,
	symbols []string,
	symbolCharged []bool,
	mode PRW2Mode,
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
		rec                        pipeline.SeriesRecord
		labels                     []pipeline.LabelPair
		newlyChargedSyms           []int
		pendingRef                 int
		hasPendingRef              bool
		seriesPairs                int
		prevName                   string
		hasPrevName                bool
		hasMetricName              bool
		metricName                 string
		invalidReason              string
		hasNonStaleSampleWithoutST bool
		hasNonStaleHistWithoutST   bool

		metaSeen   bool
		metaType   pipeline.MetricType
		helpRef    int
		helpRefSet bool
		unitRef    int
		unitRefSet bool
	)

	markInvalid := func(reason string) {
		if invalidReason == "" {
			invalidReason = reason
		}
		labels = nil
	}

	chargeSymbol := func(idx int) int64 {
		if !symbolCharged[idx] {
			symbolCharged[idx] = true
			newlyChargedSyms = append(newlyChargedSyms, idx)
			return int64(len(symbols[idx]))
		}
		return 0
	}

	rollbackSeries := func() {
		rollbackBatchPayloads(batch, snapSamples, snapHistograms, snapExemplars, snapExLabels)
		for _, idx := range newlyChargedSyms {
			symbolCharged[idx] = false
		}
		budget.estBytes = startEstBytes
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
		totals.labelPairs++
		if totals.labelPairs > config.MaxLabelPairsPerRequest {
			return errors.New("label pairs limit exceeded")
		}
		seriesPairs++
		if seriesPairs > config.MaxLabelsPerSeries {
			markInvalid("label_limit_exceeded")
			return nil
		}
		if invalidReason != "" {
			return nil
		}

		name := symbols[pendingRef]
		val := symbols[idx]
		if reason := validateLabelPair(name, val, prevName, hasPrevName); reason != "" {
			markInvalid(reason)
			return nil
		}
		cost := estBytesPerLabelPair + chargeSymbol(pendingRef) + chargeSymbol(idx)
		if err := budget.charge(cost); err != nil {
			return err
		}
		prevName = name
		hasPrevName = true
		if name == "__name__" {
			hasMetricName = true
			metricName = val
		}
		labels = append(labels, pipeline.LabelPair{Name: name, Value: val})
		return nil
	}

	b := tsRaw
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return pipeline.SeriesRecord{}, false, "", errors.New("malformed timeseries wire data")
		}
		b = b[n:]

		switch num {
		case 1: // repeated uint32 labels_refs (packed or unpacked)
			switch typ {
			case protowire.BytesType:
				packed, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return pipeline.SeriesRecord{}, false, "", errors.New("malformed packed labels_refs")
				}
				b = b[m:]
				if invalidReason == "" && len(packed) > 0 {
					pending := 0
					if hasPendingRef {
						pending = 1
					}
					maxPairs := min(config.MaxLabelsPerSeries-seriesPairs, config.MaxLabelPairsPerRequest-totals.labelPairs)
					if maxPairs > 0 {
						// Any count above 2*maxPairs+1-pending guarantees exceeding a label limit,
						// so preallocating is skipped and ConsumeVarint + consumeRef handle the rejection.
						maxRefs := 2*maxPairs + 1 - pending
						if n := countPackedVarints(packed, maxRefs); n > 0 && n <= maxRefs {
							if pairs := (n + pending) / 2; pairs > 0 {
								if labels == nil {
									labels = make([]pipeline.LabelPair, 0, pairs)
								} else {
									labels = slices.Grow(labels, pairs)
								}
							}
						}
					}
				}
				for len(packed) > 0 {
					v, k := protowire.ConsumeVarint(packed)
					if k < 0 {
						return pipeline.SeriesRecord{}, false, "", errors.New("malformed varint in labels_refs")
					}
					packed = packed[k:]
					if err := consumeRef(v); err != nil {
						return pipeline.SeriesRecord{}, false, "", err
					}
				}
			case protowire.VarintType:
				v, m := protowire.ConsumeVarint(b)
				if m < 0 {
					return pipeline.SeriesRecord{}, false, "", errors.New("malformed unpacked labels_refs")
				}
				b = b[m:]
				if err := consumeRef(v); err != nil {
					return pipeline.SeriesRecord{}, false, "", err
				}
			default:
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed labels_refs wire type")
			}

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
			valBits, ts, startTS, err := decodeSample(sb, true)
			if err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}
			rec.SampleCount++
			stale := valBits == StaleNaNBits
			recordObservation(&rec, ts, stale)
			if !stale && startTS == 0 {
				hasNonStaleSampleWithoutST = true
			}
			if retain && invalidReason == "" {
				if err := budget.charge(estBytesPerFloatSample); err != nil {
					return pipeline.SeriesRecord{}, false, "", err
				}
				batch.FloatSamples = append(batch.FloatSamples, pipeline.FloatSample{
					TimestampMs:      ts,
					StartTimestampMs: startTS,
					Value:            math.Float64frombits(valBits),
				})
			}

		case 3: // repeated Histogram histograms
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
			dh, err := decodeHistogram(hb, true, totals, retain && invalidReason == "")
			if err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}
			if dh.invalidReason != "" {
				markInvalid(dh.invalidReason)
				continue
			}
			rec.HistogramCount++
			stale := dh.sumBits == StaleNaNBits
			recordObservation(&rec, dh.timestamp, stale)
			if !stale && dh.startTS == 0 {
				hasNonStaleHistWithoutST = true
			}
			if retain && invalidReason == "" {
				if err := budget.charge(dh.estBytes); err != nil {
					return pipeline.SeriesRecord{}, false, "", err
				}
				batch.Histograms = append(batch.Histograms, dh.sample)
			}

		case 4: // repeated Exemplar exemplars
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
			exInvalid, err := decodePRW2Exemplar(eb, symbols, chargeSymbol, totals, retain && invalidReason == "", batch, budget)
			if err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}
			if exInvalid != "" {
				markInvalid(exInvalid)
				continue
			}
			rec.ExemplarCount++

		case 5: // Metadata metadata
			if typ != protowire.BytesType {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed metadata wire type")
			}
			mb, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed metadata field")
			}
			b = b[m:]
			totals.metadata++
			if totals.metadata > config.MaxMetadataPerRequest {
				return pipeline.SeriesRecord{}, false, "", errors.New("metadata limit exceeded")
			}
			metaSeen = true
			if err := decodePRW2Metadata(mb, len(symbols), &metaType, &helpRef, &helpRefSet, &unitRef, &unitRefSet); err != nil {
				return pipeline.SeriesRecord{}, false, "", err
			}

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return pipeline.SeriesRecord{}, false, "", errors.New("malformed timeseries field")
			}
			b = b[m:]
		}
	}

	// Whole-batch structural invariant: labels_refs length must be even.
	if hasPendingRef {
		return pipeline.SeriesRecord{}, false, "", errors.New("odd labels_refs length")
	}

	// Per-series validation (partial-write semantics).
	if invalidReason == "" {
		switch {
		case !hasMetricName:
			markInvalid("missing_metric_name")
		case rec.SampleCount == 0 && rec.HistogramCount == 0 && rec.ExemplarCount == 0:
			markInvalid("empty_series")
		case rec.SampleCount > 0 && rec.HistogramCount > 0:
			markInvalid("samples_and_histograms_mutually_exclusive")
		case mode == PRW2ModeStateless || mode == PRW2ModeStatelessST:
			switch {
			case rec.SampleCount == 0 && rec.HistogramCount == 0:
				markInvalid("exemplar_only_disallowed")
			case metaType == pipeline.MetricTypeUnknown:
				markInvalid("missing_metadata_type")
			case (metaType == pipeline.MetricTypeHistogram || metaType == pipeline.MetricTypeGaugeHistogram) && rec.SampleCount > 0:
				markInvalid("histogram_requires_native_samples")
			case mode == PRW2ModeStatelessST && requiresStartTimestamp(metaType, metricName) && (hasNonStaleSampleWithoutST || hasNonStaleHistWithoutST):
				markInvalid("missing_start_timestamp")
			}
		}
	}

	if invalidReason != "" {
		rollbackSeries()
		return pipeline.SeriesRecord{}, false, invalidReason, nil
	}

	seriesCost := estBytesPerSeriesRecord
	if metaSeen {
		seriesCost += estBytesPerMetadata
		if helpRefSet {
			seriesCost += chargeSymbol(helpRef)
		}
		if unitRefSet {
			seriesCost += chargeSymbol(unitRef)
		}
	}
	if err := budget.charge(seriesCost); err != nil {
		rollbackSeries()
		return pipeline.SeriesRecord{}, false, "", err
	}

	rec.Labels = labels
	if metaSeen {
		var help, unit string
		if helpRefSet {
			help = symbols[helpRef]
		}
		if unitRefSet {
			unit = symbols[unitRef]
		}
		rec.Metadata = &pipeline.MetricMetadata{
			FamilyName: metricName,
			Type:       metaType,
			Help:       truncateUTF8(help, config.MaxHelpBytes),
			Unit:       truncateUTF8(unit, config.MaxUnitBytes),
		}
	}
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

func decodePRW2Metadata(
	mb []byte,
	symbolCount int,
	metaType *pipeline.MetricType,
	helpRef *int,
	helpRefSet *bool,
	unitRef *int,
	unitRefSet *bool,
) error {
	b := mb
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return errors.New("malformed metadata wire data")
		}
		b = b[n:]

		switch num {
		case 1: // MetricType type
			if typ != protowire.VarintType {
				return errors.New("malformed metadata type wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return errors.New("malformed metadata type")
			}
			b = b[m:]
			*metaType = mapMetricType(v)

		case 3: // uint32 help_ref
			if typ != protowire.VarintType {
				return errors.New("malformed metadata help_ref wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return errors.New("malformed metadata help_ref")
			}
			b = b[m:]
			idx, ok := symbolIndex(v, symbolCount)
			if !ok {
				return errors.New("symbol index out of range")
			}
			*helpRef = idx
			*helpRefSet = true

		case 4: // uint32 unit_ref
			if typ != protowire.VarintType {
				return errors.New("malformed metadata unit_ref wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return errors.New("malformed metadata unit_ref")
			}
			b = b[m:]
			idx, ok := symbolIndex(v, symbolCount)
			if !ok {
				return errors.New("symbol index out of range")
			}
			*unitRef = idx
			*unitRefSet = true

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return errors.New("malformed metadata field")
			}
			b = b[m:]
		}
	}
	return nil
}

// --- Shared PRW 2.0 / PRW 1.0 wire helpers ---

func decodeSample(sb []byte, readStartTS bool) (valBits uint64, ts int64, startTS int64, err error) {
	b := sb
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, 0, 0, errors.New("malformed sample wire data")
		}
		b = b[n:]

		switch num {
		case 1: // double value
			if typ != protowire.Fixed64Type {
				return 0, 0, 0, errors.New("malformed sample value wire type")
			}
			v, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return 0, 0, 0, errors.New("malformed sample value")
			}
			b = b[m:]
			valBits = v

		case 2: // int64 timestamp
			if typ != protowire.VarintType {
				return 0, 0, 0, errors.New("malformed sample timestamp wire type")
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0, 0, 0, errors.New("malformed sample timestamp")
			}
			b = b[m:]
			ts = varintToInt64(v)

		case 3: // int64 start_timestamp (PRW 2.0 only)
			if readStartTS {
				if typ != protowire.VarintType {
					return 0, 0, 0, errors.New("malformed sample start_timestamp wire type")
				}
				v, m := protowire.ConsumeVarint(b)
				if m < 0 {
					return 0, 0, 0, errors.New("malformed sample start_timestamp")
				}
				b = b[m:]
				startTS = varintToInt64(v)
			} else {
				m := protowire.ConsumeFieldValue(num, typ, b)
				if m < 0 {
					return 0, 0, 0, errors.New("malformed sample field")
				}
				b = b[m:]
			}

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return 0, 0, 0, errors.New("malformed sample field")
			}
			b = b[m:]
		}
	}
	return valBits, ts, startTS, nil
}

func recordObservation(rec *pipeline.SeriesRecord, ts int64, stale bool) {
	if !rec.HasTimestamp {
		rec.HasTimestamp = true
		rec.MinTimestampMs = ts
		rec.MaxTimestampMs = ts
	} else {
		if ts < rec.MinTimestampMs {
			rec.MinTimestampMs = ts
		}
		switch {
		case ts < rec.MaxTimestampMs:
			rec.OutOfOrderCount++
		case ts == rec.MaxTimestampMs:
			rec.DuplicateTimestampCount++
		default:
			rec.MaxTimestampMs = ts
		}
	}
	if stale {
		rec.LastIsStale = true
	} else {
		rec.HasNonStale = true
		rec.LastIsStale = false
	}
}

func validateLabelPair(name, val, prevName string, hasPrev bool) string {
	if name == "" || val == "" {
		return "empty_label"
	}
	if len(name) > config.MaxLabelNameBytes || len(val) > config.MaxLabelValueBytes {
		return "label_size_exceeded"
	}
	if !utf8.ValidString(name) || !utf8.ValidString(val) {
		return "invalid_utf8_label"
	}
	if hasPrev && name <= prevName {
		return "unsorted_or_duplicate_labels"
	}
	return ""
}

func requiresStartTimestamp(mt pipeline.MetricType, metricName string) bool {
	switch mt {
	case pipeline.MetricTypeCounter, pipeline.MetricTypeHistogram:
		return true
	case pipeline.MetricTypeSummary:
		return strings.HasSuffix(metricName, "_sum") || strings.HasSuffix(metricName, "_count")
	default:
		return false
	}
}

func mapMetricType(v uint64) pipeline.MetricType {
	switch v {
	case 1:
		return pipeline.MetricTypeCounter
	case 2:
		return pipeline.MetricTypeGauge
	case 3:
		return pipeline.MetricTypeHistogram
	case 4:
		return pipeline.MetricTypeGaugeHistogram
	case 5:
		return pipeline.MetricTypeSummary
	case 6:
		return pipeline.MetricTypeInfo
	case 7:
		return pipeline.MetricTypeStateset
	default:
		return pipeline.MetricTypeUnknown
	}
}

// countPackedVarints counts complete varint terminators (bytes < 0x80) in
// packed, stopping once count exceeds limit or an overlong varint is seen.
func countPackedVarints(packed []byte, limit int) int {
	count := 0
	cont := 0
	for _, c := range packed {
		if c < 0x80 {
			cont = 0
			count++
			if count > limit {
				return count
			}
			continue
		}
		cont++
		if cont >= 10 {
			return 0
		}
	}
	return count
}

// symbolIndex safely bounds-checks a protobuf uint32 symbol table reference
// against symbolCount (which is itself bounded by config.MaxSymbols).
func symbolIndex(v uint64, symbolCount int) (int, bool) {
	if symbolCount <= 0 || v >= config.MaxSymbols {
		return 0, false
	}
	idx := int(v)
	if idx >= symbolCount {
		return 0, false
	}
	return idx, true
}

// varintToInt64 reinterprets a 64-bit two's-complement protobuf varint as int64
// with explicit range guards.
func varintToInt64(v uint64) int64 {
	if v <= math.MaxInt64 {
		return int64(v)
	}
	inv := ^v
	if inv <= math.MaxInt64 {
		return -int64(inv) - 1
	}
	return 0
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	i := maxBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}
