// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

var (
	// ErrUnsupportedMediaType indicates an unsupported exposition Content-Type.
	ErrUnsupportedMediaType = errors.New("unsupported media type")
	// ErrBodyTooLarge indicates that an exposition payload exceeds its byte limit.
	ErrBodyTooLarge = errors.New("ingest: exposition body exceeds size limit")
	// ErrBodyReadFailed indicates an I/O error while reading an exposition stream.
	ErrBodyReadFailed = errors.New("ingest: failed to read exposition body")
)

// ExpositionParseError reports a content-free parse or validation error on an
// exposition payload, naming only the 1-based line number and error class.
type ExpositionParseError struct {
	Line  int
	Class string
}

// Error implements error without echoing any raw metric or label values.
func (e *ExpositionParseError) Error() string {
	if e.Line > 0 {
		return fmt.Sprintf("exposition parse error at line %d: %s", e.Line, e.Class)
	}
	return fmt.Sprintf("exposition parse error: %s", e.Class)
}

// Is allows errors.Is(err, ErrUnsupportedMediaType) matching.
func (e *ExpositionParseError) Is(target error) bool {
	return target == ErrUnsupportedMediaType && e.Class == "unsupported_media_type"
}

// ParseExposition parses Prometheus text exposition (text/plain) or OpenMetrics
// (application/openmetrics-text) into a pipeline.Batch with ProtocolExposition,
// enforcing all batch and per-series bounds.
func ParseExposition(data []byte, contentType string, receivedAt time.Time) (*pipeline.Batch, error) {
	batch, _, err := ParseExpositionWithOptions(data, contentType, receivedAt, DecodeOptions{})
	return batch, err
}

// ParseExpositionWithOptions parses Prometheus text exposition (text/plain) or
// OpenMetrics (application/openmetrics-text) into a pipeline.Batch with
// configurable payload retention and Go-heap byte budget tracking.
func ParseExpositionWithOptions(
	data []byte,
	contentType string,
	receivedAt time.Time,
	opts DecodeOptions,
) (*pipeline.Batch, int64, error) {
	isOpenMetrics, ok := NegotiateExpositionMediaType(contentType)
	if !ok {
		return nil, 0, &ExpositionParseError{Class: "unsupported_media_type"}
	}
	if receivedAt.IsZero() {
		receivedAt = time.Now().UTC()
	}

	batch := &pipeline.Batch{
		Protocol:   pipeline.ProtocolExposition,
		ReceivedAt: receivedAt,
	}

	var (
		metaIndex          = make(map[string]int)
		budget             = newBatchBudget(int64(len(data)), opts)
		totalLabelPairs    int
		totalExemplars     int
		totalExemplarBytes int
		sawEOF             bool
		defaultTsMs        = receivedAt.UnixMilli()
	)

	offset := 0
	lineNum := 0
	for offset < len(data) {
		lineNum++
		end := offset
		for end < len(data) && data[end] != '\n' {
			end++
		}
		lineBytes := data[offset:end]
		if end < len(data) {
			offset = end + 1
		} else {
			offset = end
		}

		if len(lineBytes) > 0 && lineBytes[len(lineBytes)-1] == '\r' {
			lineBytes = lineBytes[:len(lineBytes)-1]
		}
		if !utf8.Valid(lineBytes) {
			return nil, 0, &ExpositionParseError{Line: lineNum, Class: "invalid_utf8"}
		}

		trimStart := 0
		for trimStart < len(lineBytes) && (lineBytes[trimStart] == ' ' || lineBytes[trimStart] == '\t') {
			trimStart++
		}
		if trimStart == len(lineBytes) {
			continue
		}
		line := string(lineBytes[trimStart:])
		if sawEOF {
			return nil, 0, &ExpositionParseError{Line: lineNum, Class: "trailing_content_after_eof"}
		}

		if line[0] == '#' {
			isEOF, err := parseExpositionComment(line[1:], lineNum, batch, metaIndex, &budget)
			if err != nil {
				return nil, 0, err
			}
			if isEOF {
				sawEOF = true
			}
			continue
		}

		if len(batch.Series) >= config.MaxTimeSeriesPerRequest {
			return nil, 0, &ExpositionParseError{Line: lineNum, Class: "timeseries_limit_exceeded"}
		}

		rec, err := parseExpositionSampleLine(
			line,
			lineNum,
			isOpenMetrics,
			defaultTsMs,
			opts.RetainSamples,
			batch,
			&budget,
			&totalExemplars,
			&totalExemplarBytes,
		)
		if err != nil {
			return nil, 0, err
		}
		totalLabelPairs += len(rec.Labels)
		if totalLabelPairs > config.MaxLabelPairsPerRequest {
			return nil, 0, &ExpositionParseError{Line: lineNum, Class: "label_pairs_limit_exceeded"}
		}
		batch.Series = append(batch.Series, rec)
	}

	if err := budget.charge(finalizeBatchRetainedSlices(batch)); err != nil {
		return nil, 0, err
	}
	return batch, budget.estBytes, nil
}

// NegotiateExpositionMediaType validates an exposition Content-Type header,
// returning isOpenMetrics=true for application/openmetrics-text and
// isOpenMetrics=false for text/plain.
func NegotiateExpositionMediaType(contentType string) (isOpenMetrics bool, ok bool) {
	if strings.TrimSpace(contentType) == "" {
		return false, false
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false, false
	}
	switch mediaType {
	case "text/plain":
		return false, true
	case "application/openmetrics-text":
		return true, true
	default:
		return false, false
	}
}

// ReadAndParseExposition reads a bounded exposition stream from r using
// chunked rawPool admission, acquires decodePool for parsing, parses via
// ParseExpositionWithOptions, releases rawPool immediately upon parse
// completion, and shrinks decodePool to the retained batch estimate. The
// caller is responsible for releasing the returned poolBHeld bytes from
// decodePool once Stage 3-5 pipeline processing finishes.
func ReadAndParseExposition(
	ctx context.Context,
	r io.Reader,
	contentType string,
	rawPool, decodePool *limit.BytePool,
	waitTimeout time.Duration,
	sessionID string,
	maxBytes int64,
	now time.Time,
	opts DecodeOptions,
) (batch *pipeline.Batch, poolBHeld int64, err error) {
	if _, ok := NegotiateExpositionMediaType(contentType); !ok {
		return nil, 0, &ExpositionParseError{Class: "unsupported_media_type"}
	}
	if maxBytes <= 0 {
		maxBytes = config.MaxRequestBytes
	}

	var (
		raw         []byte
		rawPoolHeld int64
	)
	defer func() {
		if rawPool != nil && rawPoolHeld > 0 {
			rawPool.Release(sessionID, rawPoolHeld)
		}
	}()

	if r != nil {
		chunk := make([]byte, config.IngestReadChunkBytes)
		for {
			remaining := maxBytes - int64(len(raw))
			if remaining <= 0 {
				var probe [1]byte
				n, readErr := r.Read(probe[:])
				if n > 0 {
					return nil, 0, ErrBodyTooLarge
				}
				if readErr == nil {
					continue
				}
				if errors.Is(readErr, io.EOF) {
					break
				}
				return nil, 0, fmt.Errorf("%w: %w", ErrBodyReadFailed, readErr)
			}

			readBuf := chunk
			if remaining < int64(len(readBuf)) {
				readBuf = chunk[:int(remaining)]
			}
			n, readErr := r.Read(readBuf)
			if n > 0 {
				if rawPool != nil {
					if acqErr := rawPool.Acquire(ctx, sessionID, int64(n), waitTimeout); acqErr != nil {
						return nil, 0, acqErr
					}
					rawPoolHeld += int64(n)
				}
				raw = append(raw, readBuf[:n]...)
			}
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil {
				return nil, 0, fmt.Errorf("%w: %w", ErrBodyReadFailed, readErr)
			}
		}
	}

	if len(raw) > 0 && decodePool != nil {
		if acqErr := decodePool.Acquire(ctx, sessionID, int64(len(raw)), waitTimeout); acqErr != nil {
			return nil, 0, acqErr
		}
		poolBHeld = int64(len(raw))
	}

	decodeOpts := opts
	if decodePool != nil && decodeOpts.ReserveExtra == nil {
		decodeOpts.ReserveExtra = func(delta int64) error {
			if acqErr := decodePool.TryAcquire(sessionID, delta); acqErr != nil {
				return acqErr
			}
			poolBHeld += delta
			return nil
		}
	}

	batch, estBatchBytes, parseErr := ParseExpositionWithOptions(raw, contentType, now, decodeOpts)
	if parseErr != nil {
		if decodePool != nil && poolBHeld > 0 {
			decodePool.Release(sessionID, poolBHeld)
		}
		return nil, 0, parseErr
	}

	if decodePool != nil {
		targetHeld := max(estBatchBytes, 0)
		if targetHeld < poolBHeld {
			decodePool.ReleasePartial(sessionID, poolBHeld-targetHeld)
			poolBHeld = targetHeld
		}
	}
	return batch, poolBHeld, nil
}

func parseExpositionComment(
	rest string,
	lineNum int,
	batch *pipeline.Batch,
	metaIndex map[string]int,
	budget *batchBudget,
) (isEOF bool, err error) {
	s := strings.TrimLeft(rest, " \t")
	if s == "" {
		return false, nil
	}
	if strings.TrimRight(s, " \t") == "EOF" {
		return true, nil
	}

	kwEnd := 0
	for kwEnd < len(s) && s[kwEnd] != ' ' && s[kwEnd] != '\t' {
		kwEnd++
	}
	keyword := s[:kwEnd]
	if keyword != "TYPE" && keyword != "HELP" && keyword != "UNIT" {
		return false, nil
	}

	afterKW := strings.TrimLeft(s[kwEnd:], " \t")
	if afterKW == "" {
		return false, &ExpositionParseError{Line: lineNum, Class: "invalid_metadata_line"}
	}

	metricName, pos, err := parseMetricToken(afterKW, lineNum)
	if err != nil {
		return false, err
	}
	if len(metricName) > config.MaxLabelValueBytes {
		return false, &ExpositionParseError{Line: lineNum, Class: "label_value_too_long"}
	}

	if pos < len(afterKW) && afterKW[pos] != ' ' && afterKW[pos] != '\t' {
		return false, &ExpositionParseError{Line: lineNum, Class: "invalid_metadata_line"}
	}
	valPart := ""
	if pos < len(afterKW) {
		valPart = strings.TrimLeft(afterKW[pos:], " \t")
	}
	if keyword == "TYPE" && valPart == "" {
		return false, &ExpositionParseError{Line: lineNum, Class: "invalid_metadata_line"}
	}

	idx, exists := metaIndex[metricName]
	if !exists {
		if len(batch.Metadata) >= config.MaxMetadataPerRequest {
			return false, &ExpositionParseError{Line: lineNum, Class: "metadata_limit_exceeded"}
		}
		clonedName := strings.Clone(metricName)
		if err := budget.charge(estBytesPerMetadata + int64(len(clonedName))); err != nil {
			return false, err
		}
		idx = len(batch.Metadata)
		metaIndex[clonedName] = idx
		batch.Metadata = append(batch.Metadata, pipeline.MetricMetadata{
			FamilyName: clonedName,
		})
	}

	switch keyword {
	case "TYPE":
		typeTok := strings.TrimRight(valPart, " \t")
		if strings.ContainsAny(typeTok, " \t") {
			return false, &ExpositionParseError{Line: lineNum, Class: "invalid_metric_type"}
		}
		mtype, ok := parseExpositionMetricType(typeTok)
		if !ok {
			return false, &ExpositionParseError{Line: lineNum, Class: "invalid_metric_type"}
		}
		batch.Metadata[idx].Type = mtype

	case "HELP":
		if valPart == "" {
			batch.Metadata[idx].Help = ""
			return false, nil
		}
		helpText, err := unescapeHelpText(valPart, lineNum)
		if err != nil {
			return false, err
		}
		truncated := strings.Clone(truncateUTF8(helpText, config.MaxHelpBytes))
		if delta := len(truncated) - len(batch.Metadata[idx].Help); delta > 0 {
			if err := budget.charge(int64(delta)); err != nil {
				return false, err
			}
		}
		batch.Metadata[idx].Help = truncated

	case "UNIT":
		unitTok := strings.TrimRight(valPart, " \t")
		if strings.ContainsAny(unitTok, " \t") {
			return false, &ExpositionParseError{Line: lineNum, Class: "invalid_unit_line"}
		}
		truncated := strings.Clone(truncateUTF8(unitTok, config.MaxUnitBytes))
		if delta := len(truncated) - len(batch.Metadata[idx].Unit); delta > 0 {
			if err := budget.charge(int64(delta)); err != nil {
				return false, err
			}
		}
		batch.Metadata[idx].Unit = truncated
	}

	return false, nil
}

func parseExpositionMetricType(raw string) (pipeline.MetricType, bool) {
	switch strings.ToLower(raw) {
	case "counter":
		return pipeline.MetricTypeCounter, true
	case "gauge":
		return pipeline.MetricTypeGauge, true
	case "histogram":
		return pipeline.MetricTypeHistogram, true
	case "gaugehistogram", "gauge_histogram":
		return pipeline.MetricTypeGaugeHistogram, true
	case "summary":
		return pipeline.MetricTypeSummary, true
	case "info":
		return pipeline.MetricTypeInfo, true
	case "stateset":
		return pipeline.MetricTypeStateset, true
	case "untyped", "unknown":
		return pipeline.MetricTypeUnknown, true
	default:
		return pipeline.MetricTypeUnknown, false
	}
}

func parseExpositionSampleLine(
	line string,
	lineNum int,
	isOpenMetrics bool,
	defaultTsMs int64,
	retain bool,
	batch *pipeline.Batch,
	budget *batchBudget,
	totalExemplars *int,
	totalExemplarBytes *int,
) (pipeline.SeriesRecord, error) {
	var (
		metricName string
		labels     []pipeline.LabelPair
		seenNames  []string
		pos        int
		hadBraces  bool
	)

	if line[0] == '{' {
		hadBraces = true
		var err error
		metricName, labels, seenNames, pos, err = parseBracedLabelsAndOptionalMetric(line, 1, lineNum, "")
		if err != nil {
			return pipeline.SeriesRecord{}, err
		}
		if metricName == "" {
			return pipeline.SeriesRecord{}, &ExpositionParseError{Line: lineNum, Class: "missing_metric_name"}
		}
	} else {
		name, nextPos, err := parseMetricToken(line, lineNum)
		if err != nil {
			return pipeline.SeriesRecord{}, err
		}
		metricName = name
		pos = skipSpacesTabs(line, nextPos)
		if pos < len(line) && line[pos] == '{' {
			hadBraces = true
			_, labels, seenNames, pos, err = parseBracedLabelsAndOptionalMetric(line, pos+1, lineNum, metricName)
			if err != nil {
				return pipeline.SeriesRecord{}, err
			}
		} else if pos == nextPos {
			return pipeline.SeriesRecord{}, &ExpositionParseError{Line: lineNum, Class: "missing_whitespace"}
		}
	}

	if len(metricName) > config.MaxLabelValueBytes {
		return pipeline.SeriesRecord{}, &ExpositionParseError{Line: lineNum, Class: "label_value_too_long"}
	}
	// seenNames tracks all parsed label keys (including empty-valued ones), so
	// check MaxLabelsPerSeries including __name__.
	if len(seenNames)+1 > config.MaxLabelsPerSeries || len(labels)+1 > config.MaxLabelsPerSeries {
		return pipeline.SeriesRecord{}, &ExpositionParseError{Line: lineNum, Class: "label_limit_exceeded"}
	}

	labels = append(labels, pipeline.LabelPair{Name: "__name__", Value: strings.Clone(metricName)})
	slices.SortFunc(labels, func(a, b pipeline.LabelPair) int {
		return cmp.Compare(a.Name, b.Name)
	})

	if hadBraces {
		pos = skipSpacesTabs(line, pos)
	}
	if pos >= len(line) {
		return pipeline.SeriesRecord{}, &ExpositionParseError{Line: lineNum, Class: "missing_value"}
	}

	valEnd := pos
	for valEnd < len(line) && line[valEnd] != ' ' && line[valEnd] != '\t' && line[valEnd] != '#' {
		valEnd++
	}
	valTok := line[pos:valEnd]
	val, err := parseExpositionFloat(valTok, lineNum)
	if err != nil {
		return pipeline.SeriesRecord{}, err
	}
	pos = skipSpacesTabs(line, valEnd)
	hasSpaceBeforeHash := pos > valEnd

	tsMs := defaultTsMs
	if pos < len(line) && line[pos] != '#' {
		tsEnd := pos
		for tsEnd < len(line) && line[tsEnd] != ' ' && line[tsEnd] != '\t' && line[tsEnd] != '#' {
			tsEnd++
		}
		tsTok := line[pos:tsEnd]
		tsMs, err = parseExpositionTimestamp(tsTok, isOpenMetrics, lineNum)
		if err != nil {
			return pipeline.SeriesRecord{}, err
		}
		pos = skipSpacesTabs(line, tsEnd)
		hasSpaceBeforeHash = pos > tsEnd
		if pos < len(line) && line[pos] != '#' {
			return pipeline.SeriesRecord{}, &ExpositionParseError{Line: lineNum, Class: "trailing_tokens"}
		}
	}

	var (
		hasExemplar bool
		exLabels    []pipeline.LabelPair
		exBytes     int
		exVal       float64
		exTsMs      int64
	)
	if pos < len(line) {
		if !isOpenMetrics {
			return pipeline.SeriesRecord{}, &ExpositionParseError{Line: lineNum, Class: "exemplar_unsupported"}
		}
		if !hasSpaceBeforeHash {
			return pipeline.SeriesRecord{}, &ExpositionParseError{Line: lineNum, Class: "invalid_exemplar"}
		}
		*totalExemplars++
		if *totalExemplars > config.MaxExemplarsPerRequest {
			return pipeline.SeriesRecord{}, &ExpositionParseError{Line: lineNum, Class: "exemplars_limit_exceeded"}
		}
		exLabels, exBytes, exVal, exTsMs, err = parseOpenMetricsExemplar(line, pos, lineNum, defaultTsMs, totalExemplarBytes)
		if err != nil {
			return pipeline.SeriesRecord{}, err
		}
		hasExemplar = true
	}

	cost := estBytesPerSeriesRecord + int64(len(labels))*estBytesPerLabelPair
	for _, lp := range labels {
		cost += int64(len(lp.Name) + len(lp.Value))
	}
	if retain {
		cost += estBytesPerFloatSample
		if hasExemplar {
			cost += estBytesPerExemplar + int64(len(exLabels))*estBytesPerLabelPair + int64(exBytes)
		}
	}
	if err := budget.charge(cost); err != nil {
		return pipeline.SeriesRecord{}, err
	}

	rec := pipeline.SeriesRecord{
		Labels:      labels,
		SampleCount: 1,
	}
	if hasExemplar {
		rec.ExemplarCount = 1
	}
	recordObservation(&rec, tsMs, math.Float64bits(val) == StaleNaNBits)

	if retain {
		rec.SamplesOff = checkedUint32(len(batch.FloatSamples))
		rec.SamplesLen = 1
		batch.FloatSamples = append(batch.FloatSamples, pipeline.FloatSample{
			TimestampMs: tsMs,
			Value:       val,
		})
		if hasExemplar {
			labelsOff := checkedUint32(len(batch.ExemplarLabels))
			batch.ExemplarLabels = append(batch.ExemplarLabels, exLabels...)
			rec.ExemplarsOff = checkedUint32(len(batch.Exemplars))
			rec.ExemplarsLen = 1
			batch.Exemplars = append(batch.Exemplars, pipeline.Exemplar{
				TimestampMs: exTsMs,
				Value:       exVal,
				LabelsOff:   labelsOff,
				LabelsLen:   checkedUint32(len(exLabels)),
			})
		}
	}
	return rec, nil
}

func parseOpenMetricsExemplar(
	line string,
	hashPos int,
	lineNum int,
	defaultTsMs int64,
	totalExemplarBytes *int,
) (labels []pipeline.LabelPair, labelBytes int, val float64, tsMs int64, err error) {
	pos := skipSpacesTabs(line, hashPos+1)
	if pos == hashPos+1 || pos >= len(line) || line[pos] != '{' {
		return nil, 0, 0, 0, &ExpositionParseError{Line: lineNum, Class: "invalid_exemplar"}
	}

	labels, labelBytes, afterBrace, err := parseExemplarBracedLabels(line, pos+1, lineNum, totalExemplarBytes)
	if err != nil {
		return nil, 0, 0, 0, err
	}

	valStart := skipSpacesTabs(line, afterBrace)
	if valStart == afterBrace || valStart >= len(line) {
		return nil, 0, 0, 0, &ExpositionParseError{Line: lineNum, Class: "invalid_exemplar"}
	}
	valEnd := valStart
	for valEnd < len(line) && line[valEnd] != ' ' && line[valEnd] != '\t' {
		valEnd++
	}
	val, err = parseExpositionFloat(line[valStart:valEnd], lineNum)
	if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
		return nil, 0, 0, 0, &ExpositionParseError{Line: lineNum, Class: "invalid_exemplar"}
	}

	tsMs = defaultTsMs
	tsStart := skipSpacesTabs(line, valEnd)
	if tsStart < len(line) {
		tsEnd := tsStart
		for tsEnd < len(line) && line[tsEnd] != ' ' && line[tsEnd] != '\t' {
			tsEnd++
		}
		tsMs, err = parseExpositionTimestamp(line[tsStart:tsEnd], true, lineNum)
		if err != nil {
			return nil, 0, 0, 0, err
		}
		tail := skipSpacesTabs(line, tsEnd)
		if tail < len(line) {
			return nil, 0, 0, 0, &ExpositionParseError{Line: lineNum, Class: "trailing_tokens"}
		}
	}

	slices.SortFunc(labels, func(a, b pipeline.LabelPair) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return labels, labelBytes, val, tsMs, nil
}

func parseExemplarBracedLabels(
	line string,
	pos int,
	lineNum int,
	totalExemplarBytes *int,
) (labels []pipeline.LabelPair, labelBytes int, nextPos int, err error) {
	var seenNames []string
	for {
		pos = skipSpacesTabs(line, pos)
		if pos >= len(line) {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "unclosed_braces"}
		}
		if line[pos] == '}' {
			return labels, labelBytes, pos + 1, nil
		}

		name, afterTok, _, tokErr := parseLabelOrMetricToken(line, pos, lineNum)
		if tokErr != nil {
			return nil, 0, 0, tokErr
		}
		if name == "__name__" {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "reserved_label_name"}
		}
		if slices.Contains(seenNames, name) {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "duplicate_exemplar_label"}
		}

		pos = skipSpacesTabs(line, afterTok)
		if pos >= len(line) || line[pos] != '=' {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "expected_equals"}
		}
		pos = skipSpacesTabs(line, pos+1)
		if pos >= len(line) || line[pos] != '"' {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "expected_label_value"}
		}
		val, valEnd, valErr := parseQuotedString(line, pos, lineNum)
		if valErr != nil {
			return nil, 0, 0, valErr
		}
		if val == "" {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "invalid_exemplar_label"}
		}

		seenNames = append(seenNames, name)
		if len(seenNames) > config.MaxExemplarLabels {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "exemplar_label_limit_exceeded"}
		}
		pairBytes := len(name) + len(val)
		*totalExemplarBytes += pairBytes
		if *totalExemplarBytes > config.MaxExemplarBytesPerRequest {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "exemplar_bytes_limit_exceeded"}
		}
		labelBytes += pairBytes
		if labelBytes > config.MaxExemplarLabelBytes {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "exemplar_label_bytes_exceeded"}
		}
		labels = append(labels, pipeline.LabelPair{Name: strings.Clone(name), Value: strings.Clone(val)})

		pos = skipSpacesTabs(line, valEnd)
		if pos >= len(line) {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "unclosed_braces"}
		}
		if line[pos] == '}' {
			return labels, labelBytes, pos + 1, nil
		}
		if line[pos] != ',' {
			return nil, 0, 0, &ExpositionParseError{Line: lineNum, Class: "expected_comma_or_brace"}
		}
		pos++
	}
}

func parseBracedLabelsAndOptionalMetric(
	line string,
	pos int,
	lineNum int,
	initialMetric string,
) (metricName string, labels []pipeline.LabelPair, seenNames []string, nextPosOut int, err error) {
	metricName = initialMetric
	allowMetricInside := initialMetric == ""

	for {
		pos = skipSpacesTabs(line, pos)
		if pos >= len(line) {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "unclosed_braces"}
		}
		if line[pos] == '}' {
			return metricName, labels, seenNames, pos + 1, nil
		}

		name, afterTok, isQuoted, tokErr := parseLabelOrMetricToken(line, pos, lineNum)
		if tokErr != nil {
			return "", nil, nil, 0, tokErr
		}

		pos = skipSpacesTabs(line, afterTok)
		if pos >= len(line) {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "unclosed_braces"}
		}

		if line[pos] != '=' {
			if !allowMetricInside || !isQuoted {
				return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "expected_equals"}
			}
			if metricName != "" {
				return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "duplicate_metric_name"}
			}
			if name == "" {
				return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "empty_metric_name"}
			}
			metricName = name
			if line[pos] == '}' {
				return metricName, labels, seenNames, pos + 1, nil
			}
			if line[pos] != ',' {
				return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "expected_comma_or_brace"}
			}
			pos++
			continue
		}

		if name == "__name__" {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "reserved_label_name"}
		}
		if len(name) > config.MaxLabelNameBytes {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "label_name_too_long"}
		}
		if slices.Contains(seenNames, name) {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "duplicate_label_name"}
		}
		seenNames = append(seenNames, name)
		if len(seenNames)+1 > config.MaxLabelsPerSeries {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "label_limit_exceeded"}
		}

		pos = skipSpacesTabs(line, pos+1)
		if pos >= len(line) || line[pos] != '"' {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "expected_label_value"}
		}

		val, valEnd, valErr := parseQuotedString(line, pos, lineNum)
		if valErr != nil {
			return "", nil, nil, 0, valErr
		}
		if len(val) > config.MaxLabelValueBytes {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "label_value_too_long"}
		}
		if val != "" {
			labels = append(labels, pipeline.LabelPair{Name: strings.Clone(name), Value: strings.Clone(val)})
		}

		pos = skipSpacesTabs(line, valEnd)
		if pos >= len(line) {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "unclosed_braces"}
		}
		if line[pos] == '}' {
			return metricName, labels, seenNames, pos + 1, nil
		}
		if line[pos] != ',' {
			return "", nil, nil, 0, &ExpositionParseError{Line: lineNum, Class: "expected_comma_or_brace"}
		}
		pos++
	}
}

func parseLabelOrMetricToken(s string, pos int, lineNum int) (name string, nextPos int, isQuoted bool, err error) {
	if pos >= len(s) {
		return "", 0, false, &ExpositionParseError{Line: lineNum, Class: "invalid_label_name"}
	}
	if s[pos] == '"' {
		val, end, qErr := parseQuotedString(s, pos, lineNum)
		if qErr != nil {
			return "", 0, true, qErr
		}
		if val == "" {
			return "", 0, true, &ExpositionParseError{Line: lineNum, Class: "empty_label_name"}
		}
		return val, end, true, nil
	}
	if !isASCIIAlphaUnderscore(s[pos]) {
		return "", 0, false, &ExpositionParseError{Line: lineNum, Class: "invalid_label_name"}
	}
	i := pos + 1
	for i < len(s) && (isASCIIAlphaUnderscore(s[i]) || (s[i] >= '0' && s[i] <= '9')) {
		i++
	}
	return s[pos:i], i, false, nil
}

func parseMetricToken(s string, lineNum int) (string, int, error) {
	if s == "" {
		return "", 0, &ExpositionParseError{Line: lineNum, Class: "invalid_metric_name"}
	}
	if s[0] == '"' {
		val, end, err := parseQuotedString(s, 0, lineNum)
		if err != nil {
			return "", 0, err
		}
		if val == "" {
			return "", 0, &ExpositionParseError{Line: lineNum, Class: "empty_metric_name"}
		}
		return val, end, nil
	}
	if !isASCIIAlphaUnderscoreColon(s[0]) {
		return "", 0, &ExpositionParseError{Line: lineNum, Class: "invalid_metric_name"}
	}
	i := 1
	for i < len(s) && (isASCIIAlphaUnderscoreColon(s[i]) || (s[i] >= '0' && s[i] <= '9')) {
		i++
	}
	return s[:i], i, nil
}

func parseQuotedString(s string, start int, lineNum int) (string, int, error) {
	if start >= len(s) || s[start] != '"' {
		return "", 0, &ExpositionParseError{Line: lineNum, Class: "expected_quote"}
	}
	var b strings.Builder
	escaped := false
	for i := start + 1; i < len(s); i++ {
		c := s[i]
		if escaped {
			switch c {
			case '\\', '"':
				b.WriteByte(c)
			case 'n':
				b.WriteByte('\n')
			default:
				return "", 0, &ExpositionParseError{Line: lineNum, Class: "invalid_escape_sequence"}
			}
			escaped = false
			continue
		}
		switch c {
		case '"':
			return b.String(), i + 1, nil
		case '\\':
			escaped = true
		case '\n':
			return "", 0, &ExpositionParseError{Line: lineNum, Class: "unescaped_newline"}
		default:
			b.WriteByte(c)
		}
	}
	return "", 0, &ExpositionParseError{Line: lineNum, Class: "unterminated_quote"}
}

func unescapeHelpText(s string, lineNum int) (string, error) {
	if !strings.ContainsRune(s, '\\') {
		return s, nil
	}
	var b strings.Builder
	b.Grow(len(s))
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			switch c {
			case '\\', '"':
				b.WriteByte(c)
			case 'n':
				b.WriteByte('\n')
			default:
				return "", &ExpositionParseError{Line: lineNum, Class: "invalid_escape_sequence"}
			}
			escaped = false
			continue
		}
		if c == '\\' {
			escaped = true
			continue
		}
		b.WriteByte(c)
	}
	if escaped {
		return "", &ExpositionParseError{Line: lineNum, Class: "invalid_escape_sequence"}
	}
	return b.String(), nil
}

func hasInvalidNumericPrefixOrUnderscore(tok string) bool {
	return tok == "" ||
		strings.ContainsRune(tok, '_') ||
		strings.HasPrefix(tok, "0x") || strings.HasPrefix(tok, "0X") ||
		strings.HasPrefix(tok, "+0x") || strings.HasPrefix(tok, "-0x") ||
		strings.HasPrefix(tok, "+0X") || strings.HasPrefix(tok, "-0X")
}

func parseExpositionFloat(tok string, lineNum int) (float64, error) {
	if hasInvalidNumericPrefixOrUnderscore(tok) {
		return 0, &ExpositionParseError{Line: lineNum, Class: "invalid_value"}
	}
	v, err := strconv.ParseFloat(tok, 64)
	if err != nil {
		return 0, &ExpositionParseError{Line: lineNum, Class: "invalid_value"}
	}
	return v, nil
}

func parseExpositionTimestamp(tok string, isOpenMetrics bool, lineNum int) (int64, error) {
	if hasInvalidNumericPrefixOrUnderscore(tok) {
		return 0, &ExpositionParseError{Line: lineNum, Class: "invalid_timestamp"}
	}
	if isOpenMetrics || strings.ContainsAny(tok, ".eE") {
		ts, err := strconv.ParseFloat(tok, 64)
		if err != nil || math.IsNaN(ts) || math.IsInf(ts, 0) {
			return 0, &ExpositionParseError{Line: lineNum, Class: "invalid_timestamp"}
		}
		scaled := math.Round(ts * 1000)
		if math.IsNaN(scaled) || math.IsInf(scaled, 0) || scaled >= 9223372036854775808.0 || scaled < -9223372036854775808.0 {
			return 0, &ExpositionParseError{Line: lineNum, Class: "invalid_timestamp"}
		}
		return int64(scaled), nil
	}
	ts, err := strconv.ParseInt(tok, 10, 64)
	if err != nil {
		return 0, &ExpositionParseError{Line: lineNum, Class: "invalid_timestamp"}
	}
	return ts, nil
}

func skipSpacesTabs(s string, pos int) int {
	for pos < len(s) && (s[pos] == ' ' || s[pos] == '\t') {
		pos++
	}
	return pos
}

func isASCIIAlphaUnderscore(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isASCIIAlphaUnderscoreColon(c byte) bool {
	return isASCIIAlphaUnderscore(c) || c == ':'
}
