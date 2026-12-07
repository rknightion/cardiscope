// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/maphash"
	"io"
	"math"
	"time"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

// LoadOptions configures ReadHeader and Load.
type LoadOptions struct {
	// MaxSeries is the importing instance's -max-series. The preflight
	// rejects a header whose series count exceeds it; 0 skips that check.
	MaxSeries int64
	// MaxDecompressedBytes defaults to MaxDecompressedBytes.
	MaxDecompressedBytes int64
	// Now is the arrival time given to loaded series; zero means time.Now().
	Now time.Time
}

// Result is a loaded snapshot. The caller freezes the catalogue with Frozen
// once it is ready to commit, and installs Rules if it chooses to.
type Result struct {
	Header            Header
	Rules             rules.RuleSet
	Frozen            catalogue.FrozenState
	Series            int64
	Metrics           int64
	DecompressedBytes int64
}

// Reader is a snapshot stream whose header has been read and validated.
type Reader struct {
	opts   LoadOptions
	src    *sourceReader
	raw    *bufio.Reader
	lim    *limitReader
	lines  *lineReader
	header Header
	line   int64
	used   bool
}

var (
	errDecompressedCap = errors.New("snapshot: decompressed cap")
	errLineTooLong     = errors.New("snapshot: line too long")
	errReaderUsed      = errors.New("snapshot: Reader.Load called twice")
)

// ReadHeader opens the gzip stream and reads and validates the header record:
// the import preflight. It touches no catalogue, so a failure here leaves the
// importing workspace as it was. Errors are *Error, or the error r itself
// returned (a request body cap or a dropped connection, say).
func ReadHeader(r io.Reader, opts LoadOptions) (*Reader, error) {
	if opts.MaxDecompressedBytes <= 0 {
		opts.MaxDecompressedBytes = MaxDecompressedBytes
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	src := &sourceReader{r: r}
	raw := bufio.NewReaderSize(src, 64<<10)
	gz, err := gzip.NewReader(raw)
	if err != nil {
		if src.err != nil {
			return nil, src.err
		}
		return nil, &Error{Reason: ReasonNotGzip}
	}
	gz.Multistream(false)
	lim := &limitReader{r: gz, max: opts.MaxDecompressedBytes}
	rd := &Reader{
		opts:  opts,
		src:   src,
		raw:   raw,
		lim:   lim,
		lines: &lineReader{br: bufio.NewReaderSize(lim, 64<<10)},
	}

	line, err := rd.next()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, &Error{Reason: ReasonInvalidHeader, Field: "header", Line: 1}
		}
		return nil, err
	}
	var h headerProbe
	if err := json.Unmarshal(line, &h); err != nil {
		return nil, &Error{Reason: ReasonInvalidHeader, Field: "header", Line: 1}
	}
	if h.Type == nil || *h.Type != typeHeader {
		reason := ReasonOutOfOrder
		if h.Type != nil && !knownType(*h.Type) {
			reason = ReasonUnknownRecordType
		}
		return nil, &Error{Reason: reason, Field: "type", Line: 1}
	}
	hdr, herr := h.validate(opts.MaxSeries)
	if herr != nil {
		herr.Line = 1
		return nil, herr
	}
	rd.header = hdr
	return rd, nil
}

// Header returns the validated header.
func (r *Reader) Header() Header { return r.header }

// Load is ReadHeader followed by Reader.Load.
func Load(ctx context.Context, r io.Reader, cat *catalogue.Catalogue, opts LoadOptions) (*Result, error) {
	rd, err := ReadHeader(r, opts)
	if err != nil {
		return nil, err
	}
	return rd.Load(ctx, cat)
}

// Load streams the rest of the snapshot into cat, which should be empty and
// live and receive nothing else until the load ends: series through
// RecordWithAdmissions in batches, then each metric record through
// LoadMetric. It reads the stream to its end, so the gzip checksum and length
// are verified, then checks that cat holds every metric with its metadata and
// did not reach a cap. It does not freeze cat.
//
// Errors are *Error for a malformed file or one over a cap, ctx's error on
// cancellation, the source reader's own error, or a catalogue error
// (ErrFrozen, ErrClosed). After an error cat holds a partial load and should
// be purged.
func (r *Reader) Load(ctx context.Context, cat *catalogue.Catalogue) (*Result, error) {
	if r.used {
		return nil, errReaderUsed
	}
	r.used = true
	if ctx == nil {
		ctx = context.Background()
	}
	l := &loader{
		r:        r,
		ctx:      ctx,
		cat:      cat,
		now:      r.opts.Now,
		dpmKnown: r.header.DPMKnown,
		tally:    make(map[string]int64),
		records:  make(map[string]*loadedMetric),
		seed:     maphash.MakeSeed(),
		inBatch:  make(map[uint64]int, loadBatchSeries),
		refused:  cat.OverflowRecordsByReason(),
	}
	return l.run()
}

// next reads the next line, mapping read failures to *Error. It returns
// io.EOF at the verified end of the gzip member.
func (r *Reader) next() ([]byte, error) {
	line, err := r.lines.next()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.EOF
		}
		return nil, r.mapReadErr(err)
	}
	r.line++
	if !utf8.Valid(line) {
		return nil, &Error{Reason: ReasonInvalidUTF8, Field: "record", Line: r.line}
	}
	return line, nil
}

func (r *Reader) mapReadErr(err error) error {
	switch {
	case errors.Is(err, errDecompressedCap):
		return &Error{Reason: ReasonTooLarge, Line: r.line + 1}
	case errors.Is(err, errLineTooLong):
		return &Error{Reason: ReasonLineTooLong, Field: "record", Line: r.line + 1}
	case r.src.err != nil:
		return r.src.err
	default:
		// gzip and flate errors (bad checksum, bad data, a stream cut short)
		// can quote nothing, but are mapped all the same.
		return &Error{Reason: ReasonCorrupt, Line: r.line + 1}
	}
}

// sourceReader records the first error other than io.EOF that the caller's
// reader returned, so it can be told apart from a gzip error.
type sourceReader struct {
	r   io.Reader
	err error
}

func (s *sourceReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && s.err == nil {
		s.err = err
	}
	return n, err
}

// limitReader passes through at most max bytes and fails with
// errDecompressedCap if the stream holds more.
type limitReader struct {
	r   io.Reader
	max int64
	n   int64
}

func (l *limitReader) Read(p []byte) (int, error) {
	if l.n >= l.max {
		var one [1]byte
		for range 64 {
			k, err := l.r.Read(one[:])
			if k > 0 {
				return 0, errDecompressedCap
			}
			if err != nil {
				return 0, err
			}
		}
		return 0, io.ErrNoProgress
	}
	if rem := l.max - l.n; int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := l.r.Read(p)
	l.n += int64(n)
	return n, err
}

// lineReader splits a stream into lines of at most MaxLineBytes, never
// buffering more than that plus one bufio chunk.
type lineReader struct {
	br  *bufio.Reader
	buf []byte
}

func (lr *lineReader) next() ([]byte, error) {
	lr.buf = lr.buf[:0]
	for {
		chunk, err := lr.br.ReadSlice('\n')
		if len(lr.buf)+len(chunk) > MaxLineBytes+1 ||
			(err != nil && len(lr.buf)+len(chunk) > MaxLineBytes) {
			return nil, errLineTooLong
		}
		if need := len(lr.buf) + len(chunk); need > cap(lr.buf) {
			// Grow by doubling up to the line cap, so a 4 MiB line costs
			// about 8 MiB of allocation in all rather than append's 1.25x
			// steps.
			next := make([]byte, len(lr.buf), min(max(2*cap(lr.buf), need), MaxLineBytes+1))
			copy(next, lr.buf)
			lr.buf = next
		}
		lr.buf = append(lr.buf, chunk...)
		switch {
		case err == nil:
			return lr.buf[:len(lr.buf)-1], nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if len(lr.buf) == 0 {
				return nil, io.EOF
			}
			// A last line without a newline.
			return lr.buf, nil
		default:
			return nil, err
		}
	}
}

// headerProbe decodes a header with every required field a pointer, so a
// missing field is told apart from a zero one.
type headerProbe struct {
	Type                *string    `json:"type"`
	Format              *string    `json:"format"`
	Version             *int       `json:"version"`
	CardiscopeVersion   *string    `json:"cardiscope_version"`
	ExportedAt          *time.Time `json:"exported_at"`
	CapturedAt          *time.Time `json:"captured_at"`
	Series              *int64     `json:"series"`
	ActiveWindowSeconds *int64     `json:"active_window_seconds"`
	IncludedDPM         *float64   `json:"included_dpm"`
	DPMKnown            *bool      `json:"dpm_known"`
	Ingest              *struct {
		CapReached                *bool   `json:"cap_reached"`
		CapReason                 *string `json:"cap_reason"`
		OverflowEstimatedSeries   *int64  `json:"overflow_estimated_series"`
		OutOfOrderSamples         *uint64 `json:"out_of_order_samples"`
		DuplicateTimestampSamples *uint64 `json:"duplicate_timestamp_samples"`
	} `json:"ingest"`
}

func (h *headerProbe) validate(maxSeries int64) (Header, *Error) {
	bad := func(field string) (Header, *Error) {
		return Header{}, &Error{Reason: ReasonInvalidHeader, Field: field}
	}
	if h.Format == nil || *h.Format != Format {
		return Header{}, &Error{Reason: ReasonUnsupportedFormat, Field: "header.format"}
	}
	if h.Version == nil || *h.Version != Version {
		return Header{}, &Error{Reason: ReasonUnsupportedVersion, Field: "header.version"}
	}
	if h.CardiscopeVersion == nil || !validSourceVersion(*h.CardiscopeVersion) {
		return bad("header.cardiscope_version")
	}
	if h.ExportedAt == nil || h.ExportedAt.IsZero() {
		return bad("header.exported_at")
	}
	if h.CapturedAt == nil || h.CapturedAt.IsZero() {
		return bad("header.captured_at")
	}
	if h.Series == nil || *h.Series < 0 {
		return bad("header.series")
	}
	if maxSeries > 0 && *h.Series > maxSeries {
		return Header{}, &Error{Reason: ReasonExceedsSeriesCap, Field: "header.series"}
	}
	if w := h.ActiveWindowSeconds; w == nil ||
		*w < int64(config.MinActiveWindow/time.Second) || *w > int64(config.MaxActiveWindow/time.Second) {
		return bad("header.active_window_seconds")
	}
	if d := h.IncludedDPM; d == nil || math.IsNaN(*d) || *d < minIncludedDPM || *d > maxIncludedDPM {
		return bad("header.included_dpm")
	}
	if h.DPMKnown == nil {
		return bad("header.dpm_known")
	}
	in := h.Ingest
	if in == nil || in.CapReached == nil || in.CapReason == nil || in.OverflowEstimatedSeries == nil ||
		in.OutOfOrderSamples == nil || in.DuplicateTimestampSamples == nil {
		return bad("header.ingest")
	}
	if *in.CapReached != capReasons[*in.CapReason] || (!*in.CapReached && *in.CapReason != "") {
		return bad("header.ingest.cap_reason")
	}
	if *in.OverflowEstimatedSeries < 0 {
		return bad("header.ingest.overflow_estimated_series")
	}
	return Header{
		Type:                typeHeader,
		Format:              *h.Format,
		Version:             *h.Version,
		CardiscopeVersion:   *h.CardiscopeVersion,
		ExportedAt:          h.ExportedAt.UTC(),
		CapturedAt:          h.CapturedAt.UTC(),
		Series:              *h.Series,
		ActiveWindowSeconds: *h.ActiveWindowSeconds,
		IncludedDPM:         *h.IncludedDPM,
		DPMKnown:            *h.DPMKnown,
		Ingest: IngestState{
			CapReached:                *in.CapReached,
			CapReason:                 *in.CapReason,
			OverflowEstimatedSeries:   *in.OverflowEstimatedSeries,
			OutOfOrderSamples:         *in.OutOfOrderSamples,
			DuplicateTimestampSamples: *in.DuplicateTimestampSamples,
		},
	}, nil
}

func knownType(t string) bool {
	switch t {
	case typeHeader, typeRules, typeSeries, typeMetric, typeEnd:
		return true
	}
	return false
}

// recordProbe finds a record's type, keeping a series record's labels raw.
type recordProbe struct {
	Type   *string         `json:"type"`
	Labels json.RawMessage `json:"labels"`
}

// loadedMetric is a metric record that has been applied.
type loadedMetric struct {
	line  int64
	mtype pipeline.MetricType
	help  string
	unit  string
}

// load phases, in file order.
const (
	phaseRules = iota
	phaseSeries
	phaseMetrics
	phaseDone
)

type loader struct {
	r        *Reader
	ctx      context.Context //nolint:containedctx // one load's context, scoped to run
	cat      *catalogue.Catalogue
	now      time.Time
	dpmKnown bool
	phase    int

	ruleSet rules.RuleSet

	// The pending admission batch.
	batch      []pipeline.SeriesRecord
	batchLines []int64
	batchBytes int
	arena      []pipeline.LabelPair
	inBatch    map[uint64]int
	seed       maphash.Seed
	strs       []string

	series  int64
	tally   map[string]int64
	records map[string]*loadedMetric
	frozen  []catalogue.FrozenMetric
	refused map[string]uint64
}

func (l *loader) fail(reason, field string) *Error {
	return &Error{Reason: reason, Field: field, Line: l.r.line}
}

func (l *loader) run() (*Result, error) {
	for {
		line, err := l.r.next()
		if errors.Is(err, io.EOF) {
			if l.phase != phaseDone {
				return nil, &Error{Reason: ReasonMissingEnd, Field: "end", Line: l.r.line + 1}
			}
			break
		}
		if err != nil {
			return nil, err
		}
		if l.phase == phaseDone {
			return nil, l.fail(ReasonDataAfterEnd, "record")
		}
		if l.r.line%4096 == 0 {
			if err := l.ctx.Err(); err != nil {
				return nil, err
			}
		}
		if err := l.record(line); err != nil {
			return nil, err
		}
	}
	// The gzip member ended with a verified trailer; nothing may follow it.
	if _, err := l.r.raw.Peek(1); err == nil {
		return nil, &Error{Reason: ReasonDataAfterEnd, Line: l.r.line}
	} else if l.r.src.err != nil {
		return nil, l.r.src.err
	}
	return l.commit()
}

func (l *loader) record(line []byte) error {
	if l.phase == phaseSeries || l.phase == phaseRules {
		if labels, ok, err := l.parseSeriesFast(line); ok || err != nil {
			if err != nil {
				return err
			}
			if l.phase != phaseSeries {
				return l.fail(ReasonOutOfOrder, "type")
			}
			return l.addSeries(labels)
		}
	}
	var probe recordProbe
	if err := json.Unmarshal(line, &probe); err != nil || probe.Type == nil {
		return l.fail(ReasonInvalidRecord, "record")
	}
	typ := *probe.Type
	if !knownType(typ) {
		return l.fail(ReasonUnknownRecordType, "type")
	}
	switch {
	case typ == typeRules && l.phase == phaseRules:
		return l.addRules(line)
	case typ == typeSeries && l.phase == phaseSeries:
		if len(probe.Labels) == 0 {
			return l.fail(ReasonInvalidLabel, "series.labels")
		}
		labels, err := l.parseLabels(probe.Labels)
		if err != nil {
			return err
		}
		return l.addSeries(labels)
	case typ == typeMetric && (l.phase == phaseSeries || l.phase == phaseMetrics):
		if l.phase == phaseSeries {
			if err := l.flush(); err != nil {
				return err
			}
			l.phase = phaseMetrics
		}
		return l.addMetric(line)
	case typ == typeEnd && (l.phase == phaseSeries || l.phase == phaseMetrics):
		if err := l.flush(); err != nil {
			return err
		}
		return l.end(line)
	default:
		return l.fail(ReasonOutOfOrder, "type")
	}
}

func (l *loader) addRules(line []byte) error {
	var rec struct {
		Rules json.RawMessage `json:"rules"`
	}
	if err := json.Unmarshal(line, &rec); err != nil || len(rec.Rules) == 0 {
		return l.fail(ReasonInvalidRules, "rules")
	}
	rs, err := rules.DecodeRuleSetJSON(bytes.NewReader(rec.Rules))
	if err != nil || len(rules.Validate(rs)) > 0 {
		return l.fail(ReasonInvalidRules, "rules")
	}
	l.ruleSet = rs
	l.phase = phaseSeries
	return nil
}

var seriesFastPrefix = []byte(`{"type":"series","labels":`)

// parseSeriesFast parses a series line in the exact shape Write produces
// without decoding it twice. ok is false when the line has another shape;
// the caller then decodes it in full.
func (l *loader) parseSeriesFast(line []byte) (labels []string, ok bool, err error) {
	if !bytes.HasPrefix(line, seriesFastPrefix) {
		return nil, false, nil
	}
	rest := line[len(seriesFastPrefix):]
	labels, n, err := l.scanLabelArray(rest)
	if err != nil {
		return nil, true, err
	}
	tail := bytes.TrimLeft(rest[n:], " \t\r")
	if len(tail) == 0 || tail[0] != '}' || len(bytes.TrimLeft(tail[1:], " \t\r")) != 0 {
		// More fields, or not valid JSON: decode in full.
		return nil, false, nil
	}
	return labels, true, nil
}

// parseLabels parses the raw labels value of a fully decoded series record.
func (l *loader) parseLabels(raw json.RawMessage) ([]string, error) {
	labels, n, err := l.scanLabelArray(raw)
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimLeft(raw[n:], " \t\r\n")) != 0 {
		return nil, l.fail(ReasonInvalidLabel, "series.labels")
	}
	return labels, nil
}

// scanLabelArray scans a JSON array of strings at the start of b, returning
// the decoded strings (reusing l.strs) and the bytes consumed. It counts
// elements before decoding them and checks each element's size before
// allocating it, so a line of a million tiny strings stops at element
// 2*MaxLabelsPerSeries+1 and an over-long value is never copied.
func (l *loader) scanLabelArray(b []byte) ([]string, int, error) {
	const maxElems = 2 * config.MaxLabelsPerSeries
	strs := l.strs[:0]
	i := skipSpace(b, 0)
	if i >= len(b) || b[i] != '[' {
		return nil, 0, l.fail(ReasonInvalidLabel, "series.labels")
	}
	i = skipSpace(b, i+1)
	if i < len(b) && b[i] == ']' {
		l.strs = strs
		return strs, i + 1, nil
	}
	for {
		if i >= len(b) || b[i] != '"' {
			return nil, 0, l.fail(ReasonInvalidLabel, "series.labels")
		}
		end, escaped, ok := scanString(b, i)
		if !ok {
			return nil, 0, l.fail(ReasonInvalidRecord, "series.labels")
		}
		if len(strs) == maxElems {
			return nil, 0, l.fail(ReasonTooManyLabels, "series.labels")
		}
		limit := config.MaxLabelNameBytes
		if len(strs)%2 == 1 {
			limit = config.MaxLabelValueBytes
		}
		raw := b[i:end]
		var s string
		if !escaped {
			if len(raw)-2 > limit {
				return nil, 0, l.fail(ReasonInvalidLabel, "series.labels")
			}
			s = string(raw[1 : len(raw)-1])
		} else {
			// An escape is at least 2 bytes for 1 decoded byte and at most 6
			// for 1 to 3 bytes, so a value over 6*limit is over the limit.
			if len(raw)-2 > 6*limit {
				return nil, 0, l.fail(ReasonInvalidLabel, "series.labels")
			}
			if err := json.Unmarshal(raw, &s); err != nil {
				return nil, 0, l.fail(ReasonInvalidRecord, "series.labels")
			}
			if len(s) > limit {
				return nil, 0, l.fail(ReasonInvalidLabel, "series.labels")
			}
		}
		strs = append(strs, s)
		i = skipSpace(b, end)
		if i >= len(b) {
			return nil, 0, l.fail(ReasonInvalidRecord, "series.labels")
		}
		switch b[i] {
		case ',':
			i = skipSpace(b, i+1)
		case ']':
			l.strs = strs
			return strs, i + 1, nil
		default:
			return nil, 0, l.fail(ReasonInvalidRecord, "series.labels")
		}
	}
}

func skipSpace(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' || b[i] == '\n') {
		i++
	}
	return i
}

// scanString finds the end of the JSON string starting at b[i] (a quote),
// returning the index after the closing quote, whether it holds an escape,
// and false for an unterminated string or a raw control character.
func scanString(b []byte, i int) (end int, escaped, ok bool) {
	for j := i + 1; j < len(b); j++ {
		switch c := b[j]; {
		case c == '"':
			return j + 1, escaped, true
		case c == '\\':
			escaped = true
			j++
		case c < 0x20:
			return 0, false, false
		}
	}
	return 0, false, false
}

// addSeries validates one series' flat label array and queues it for
// admission. The checks mirror validateLabelPair in internal/ingest/prw2.go,
// which is unexported in a guarded path; the catalogue's own normalisation
// checks no byte or UTF-8 limits and keeps the last of a repeated label.
func (l *loader) addSeries(flat []string) error {
	if len(flat) == 0 || len(flat)%2 != 0 {
		return l.fail(ReasonInvalidLabel, "series.labels")
	}
	start := len(l.arena)
	var (
		metricName string
		hasName    bool
		bytesN     int
	)
	for i := 0; i < len(flat); i += 2 {
		name, val := flat[i], flat[i+1]
		if name == "" || val == "" || len(name) > config.MaxLabelNameBytes || len(val) > config.MaxLabelValueBytes ||
			!utf8.ValidString(name) || !utf8.ValidString(val) || (i > 0 && name <= flat[i-2]) {
			l.arena = l.arena[:start]
			return l.fail(ReasonInvalidLabel, "series.labels")
		}
		if name == rules.MetricNameLabel {
			metricName, hasName = val, true
		}
		bytesN += len(name) + len(val)
		l.arena = append(l.arena, pipeline.LabelPair{Name: name, Value: val})
	}
	if !hasName {
		l.arena = l.arena[:start]
		return l.fail(ReasonMissingMetricName, "series.labels")
	}
	pairs := l.arena[start:len(l.arena):len(l.arena)]

	// A repeat within the batch, then one already admitted.
	h := l.hashLabels(pairs)
	if j, ok := l.inBatch[h]; ok && sameLabels(l.batch[j].Labels, pairs) {
		return l.fail(ReasonDuplicateSeries, "series.labels")
	} else if ok {
		for k := range l.batch {
			if sameLabels(l.batch[k].Labels, pairs) {
				return l.fail(ReasonDuplicateSeries, "series.labels")
			}
		}
	} else {
		l.inBatch[h] = len(l.batch)
	}
	if l.cat.HasSeries(pairs) {
		return l.fail(ReasonDuplicateSeries, "series.labels")
	}

	ts := l.now.UnixMilli()
	l.batch = append(l.batch, pipeline.SeriesRecord{
		Labels:         pairs,
		SampleCount:    1,
		MinTimestampMs: ts,
		MaxTimestampMs: ts,
		HasTimestamp:   true,
		HasNonStale:    true,
	})
	l.batchLines = append(l.batchLines, l.r.line)
	l.batchBytes += bytesN
	l.tally[metricName]++
	l.series++
	if len(l.batch) >= loadBatchSeries || l.batchBytes >= loadBatchBytes {
		return l.flush()
	}
	return nil
}

func (l *loader) hashLabels(pairs []pipeline.LabelPair) uint64 {
	var h maphash.Hash
	h.SetSeed(l.seed)
	var n [8]byte
	for _, lp := range pairs {
		binary.LittleEndian.PutUint64(n[:], uint64(len(lp.Name)))
		_, _ = h.Write(n[:])
		_, _ = h.WriteString(lp.Name)
		binary.LittleEndian.PutUint64(n[:], uint64(len(lp.Value)))
		_, _ = h.Write(n[:])
		_, _ = h.WriteString(lp.Value)
	}
	return h.Sum64()
}

func sameLabels(a, b []pipeline.LabelPair) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// flush admits the pending batch. Any series the catalogue does not admit
// fails the load, because a partial import would silently change every
// number the reviewer sees.
func (l *loader) flush() error {
	if len(l.batch) == 0 {
		return nil
	}
	if err := l.ctx.Err(); err != nil {
		return err
	}
	before := l.cat.CapturedSeries()
	eval := pipeline.EvaluatedBatch{Input: &pipeline.Batch{
		Protocol:   pipeline.ProtocolExposition,
		ReceivedAt: l.now,
		Series:     l.batch,
	}}
	_, admitted, err := l.cat.RecordWithAdmissions(l.ctx, eval, pipeline.ForwardResult{Accepted: true})
	if err != nil {
		return err
	}
	for i, ok := range admitted {
		if !ok {
			return &Error{Reason: ReasonExceedsCapacity, Field: "series.labels", Line: l.batchLines[i], CapReason: l.refusalReason()}
		}
	}
	if got := l.cat.CapturedSeries() - before; got != int64(len(l.batch)) {
		// HasSeries and the batch check should have caught it.
		return &Error{Reason: ReasonDuplicateSeries, Field: "series.labels", Line: l.batchLines[0]}
	}
	l.batch = l.batch[:0]
	l.batchLines = l.batchLines[:0]
	l.batchBytes = 0
	l.arena = l.arena[:0]
	clear(l.inBatch)
	return nil
}

// refusalReason names the cap that refused a series: a workspace cap first,
// then the per-metric cap (#19), which does not set cap_reached.
func (l *loader) refusalReason() string {
	now := l.cat.OverflowRecordsByReason()
	// A fixed order, workspace caps first, so a batch refused for two
	// reasons always reports the same one.
	for _, reason := range refusalOrder {
		if now[reason] > l.refused[reason] {
			return reason
		}
	}
	return l.cat.Summary(l.now).CapReason
}

func (l *loader) addMetric(line []byte) error {
	var rec metricRecord
	if err := json.Unmarshal(line, &rec); err != nil {
		return l.fail(ReasonInvalidRecord, "metric")
	}
	if rec.Name == "" || len(rec.Name) > config.MaxLabelValueBytes {
		return l.fail(ReasonInvalidMetric, "metric.name")
	}
	mtype, ok := parseMetricType(rec.MetricType)
	if !ok {
		return l.fail(ReasonInvalidMetric, "metric.metric_type")
	}
	if len(rec.Help) > config.MaxHelpBytes {
		return l.fail(ReasonInvalidMetric, "metric.help")
	}
	if len(rec.Unit) > config.MaxUnitBytes {
		return l.fail(ReasonInvalidMetric, "metric.unit")
	}
	var dpm float64
	if l.dpmKnown {
		if rec.EstimatedDPM == nil || math.IsNaN(*rec.EstimatedDPM) || math.IsInf(*rec.EstimatedDPM, 0) || *rec.EstimatedDPM < 0 {
			return l.fail(ReasonInvalidMetric, "metric.estimated_dpm")
		}
		dpm = *rec.EstimatedDPM
	} else if rec.EstimatedDPM != nil {
		return l.fail(ReasonInvalidMetric, "metric.estimated_dpm")
	}
	if l.records[rec.Name] != nil {
		return l.fail(ReasonDuplicateMetric, "metric.name")
	}
	if rec.ActiveSeries != l.tally[rec.Name] {
		return l.fail(ReasonCountMismatch, "metric.active_series")
	}
	err := l.cat.LoadMetric(catalogue.MetricRecord{Name: rec.Name, Type: mtype, Help: rec.Help, Unit: rec.Unit})
	var capErr *catalogue.CapError
	switch {
	case errors.As(err, &capErr):
		e := l.fail(ReasonExceedsCapacity, "metric")
		e.CapReason = capErr.Reason
		return e
	case errors.Is(err, catalogue.ErrInvalidMetricRecord):
		return l.fail(ReasonInvalidMetric, "metric")
	case err != nil:
		return err
	}
	l.records[rec.Name] = &loadedMetric{line: l.r.line, mtype: mtype, help: rec.Help, unit: rec.Unit}
	l.frozen = append(l.frozen, catalogue.FrozenMetric{
		Name:                      rec.Name,
		EstimatedDPM:              dpm,
		HasNativeHistogram:        rec.HasNativeHistogram,
		OutOfOrderSamples:         rec.OutOfOrderSamples,
		DuplicateTimestampSamples: rec.DuplicateTimestampSamples,
		OverflowSamples:           rec.OverflowSamples,
	})
	return nil
}

func (l *loader) end(line []byte) error {
	var rec endRecord
	if err := json.Unmarshal(line, &rec); err != nil {
		return l.fail(ReasonInvalidRecord, "end")
	}
	if rec.Series != l.series {
		return l.fail(ReasonCountMismatch, "end.series")
	}
	if rec.Metrics != int64(len(l.frozen)) {
		return l.fail(ReasonCountMismatch, "end.metrics")
	}
	for name := range l.tally {
		if l.records[name] == nil {
			return l.fail(ReasonMissingMetric, "metric.name")
		}
	}
	l.phase = phaseDone
	return nil
}

// commit checks the loaded catalogue itself: no cap reached, and every metric,
// those with no series included, present with its metadata.
func (l *loader) commit() (*Result, error) {
	sum := l.cat.Summary(l.now)
	if sum.CapReached {
		return nil, &Error{Reason: ReasonExceedsCapacity, CapReason: sum.CapReason}
	}
	metrics := l.cat.Metrics(l.now)
	if len(metrics) != len(l.records) {
		return nil, &Error{Reason: ReasonMetadataNotStored, Field: "metric"}
	}
	for i := range metrics {
		m := &metrics[i]
		rec := l.records[m.Name]
		if rec == nil {
			return nil, &Error{Reason: ReasonMetadataNotStored, Field: "metric.name"}
		}
		if m.Type != rec.mtype || m.Help != rec.help || m.Unit != rec.unit {
			return nil, &Error{Reason: ReasonMetadataNotStored, Field: "metric", Line: rec.line}
		}
	}
	h := l.r.header
	return &Result{
		Header: h,
		Rules:  l.ruleSet,
		Frozen: catalogue.FrozenState{
			ActiveWindow:              time.Duration(h.ActiveWindowSeconds) * time.Second,
			DPMKnown:                  h.DPMKnown,
			CapReached:                h.Ingest.CapReached,
			CapReason:                 h.Ingest.CapReason,
			OverflowEstimatedSeries:   h.Ingest.OverflowEstimatedSeries,
			OutOfOrderSamples:         h.Ingest.OutOfOrderSamples,
			DuplicateTimestampSamples: h.Ingest.DuplicateTimestampSamples,
			Metrics:                   l.frozen,
		},
		Series:            l.series,
		Metrics:           int64(len(l.frozen)),
		DecompressedBytes: l.r.lim.n,
	}, nil
}

func parseMetricType(s string) (pipeline.MetricType, bool) {
	for t := pipeline.MetricTypeUnknown; t <= pipeline.MetricTypeStateset; t++ {
		if t.String() == s {
			return t, true
		}
	}
	return pipeline.MetricTypeUnknown, false
}
