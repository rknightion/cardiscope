// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/version"
)

// WriteOptions configures Write.
type WriteOptions struct {
	// Rules is the workspace rule set written into the rules record; the zero
	// value writes an empty rule set.
	Rules rules.RuleSet
	// IncludedDPM is the workspace included_dpm setting; zero means
	// config.DefaultIncludedDPM.
	IncludedDPM float64
	// Now is the clock the catalogue's DPM is read at; zero means time.Now().
	Now time.Time
	// ExportedAt defaults to Now. CapturedAt defaults to Now; re-exporting an
	// imported snapshot passes the imported captured_at.
	ExportedAt time.Time
	CapturedAt time.Time
	// SourceVersion is header.cardiscope_version; empty means
	// version.Version. A value that is not 1-64 bytes of printable ASCII is
	// written as "unknown".
	SourceVersion string
	// MaxDecompressedBytes defaults to MaxDecompressedBytes.
	MaxDecompressedBytes int64
}

// WriteStats reports what Write wrote.
type WriteStats struct {
	Series  int64
	Metrics int64
	// DecompressedBytes is the NDJSON size before compression.
	DecompressedBytes int64
}

var errOverCap = errors.New("snapshot: over the decompressed cap")

// Write streams a snapshot of cat to w: first a sizing pass that encodes the
// whole snapshot into a byte counter and returns ErrTooLarge, having written
// nothing, when it exceeds the decompressed cap; then the gzip stream itself.
//
// cat may be live and receiving ingest. VisitSeries copies one shard at a
// time, so a series added or evicted during the pass may or may not appear,
// but the file is self-consistent: each metric record's active_series counts
// the series written, and there is a record for every metric in the table read
// after the series pass and for every metric that has series in the file.
//
// On any error after the first byte, including ctx cancellation, Write stops
// without writing the end record or the gzip trailer, so the partial output
// fails to load.
func Write(ctx context.Context, w io.Writer, cat *catalogue.Catalogue, opts WriteOptions) (WriteStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	opts = opts.withDefaults()

	sizer := &capWriter{w: io.Discard, max: opts.MaxDecompressedBytes}
	if _, err := encode(ctx, sizer, cat, opts); err != nil {
		if errors.Is(err, errOverCap) {
			return WriteStats{}, ErrTooLarge
		}
		return WriteStats{}, err
	}

	gz := gzip.NewWriter(w)
	cw := &capWriter{w: gz, max: opts.MaxDecompressedBytes}
	stats, err := encode(ctx, cw, cat, opts)
	stats.DecompressedBytes = cw.n
	if err != nil {
		if errors.Is(err, errOverCap) {
			return stats, ErrTooLarge
		}
		return stats, err
	}
	if err := gz.Close(); err != nil {
		return stats, err
	}
	return stats, nil
}

func (o WriteOptions) withDefaults() WriteOptions {
	if o.Now.IsZero() {
		o.Now = time.Now()
	}
	if o.ExportedAt.IsZero() {
		o.ExportedAt = o.Now
	}
	if o.CapturedAt.IsZero() {
		o.CapturedAt = o.Now
	}
	if o.SourceVersion == "" {
		o.SourceVersion = version.Version
	}
	if !validSourceVersion(o.SourceVersion) {
		o.SourceVersion = "unknown"
	}
	if o.MaxDecompressedBytes <= 0 {
		o.MaxDecompressedBytes = MaxDecompressedBytes
	}
	if o.IncludedDPM == 0 {
		o.IncludedDPM = config.DefaultIncludedDPM
	}
	if o.Rules.SchemaVersion == 0 && len(o.Rules.Rules) == 0 {
		o.Rules.SchemaVersion = rules.SchemaVersion
	}
	if o.Rules.Rules == nil {
		o.Rules.Rules = []rules.Rule{}
	}
	return o
}

// capWriter counts the bytes written through it and fails once they would
// pass max.
type capWriter struct {
	w   io.Writer
	max int64
	n   int64
}

func (c *capWriter) Write(p []byte) (int, error) {
	if c.n+int64(len(p)) > c.max {
		return 0, errOverCap
	}
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// exportMetric is one metric record being assembled.
type exportMetric struct {
	id   uint32
	snap catalogue.MetricSnapshot
	// written counts the series written under this record's name.
	written int64
}

// encode writes one complete snapshot of cat to w.
func encode(ctx context.Context, w io.Writer, cat *catalogue.Catalogue, opts WriteOptions) (WriteStats, error) {
	var stats WriteStats
	now := opts.Now
	sum := cat.Summary(now)
	before := cat.Metrics(now)
	dpmKnown := sum.EstimatedDPM != nil

	var line bytes.Buffer
	enc := json.NewEncoder(&line)
	enc.SetEscapeHTML(false)
	put := func(v any) error {
		line.Reset()
		if err := enc.Encode(v); err != nil {
			return err
		}
		_, err := w.Write(line.Bytes())
		return err
	}

	if err := put(Header{
		Type:                typeHeader,
		Format:              Format,
		Version:             Version,
		CardiscopeVersion:   opts.SourceVersion,
		ExportedAt:          opts.ExportedAt.UTC(),
		CapturedAt:          opts.CapturedAt.UTC(),
		Series:              sum.CapturedSeries,
		ActiveWindowSeconds: int64(sum.ActiveWindow / time.Second),
		IncludedDPM:         opts.IncludedDPM,
		DPMKnown:            dpmKnown,
		Ingest: IngestState{
			CapReached:                sum.CapReached,
			CapReason:                 sum.CapReason,
			OverflowEstimatedSeries:   sum.OverflowEstimatedSeries,
			OutOfOrderSamples:         sum.OutOfOrderSamples,
			DuplicateTimestampSamples: sum.DuplicateTimestampSamples,
		},
	}); err != nil {
		return stats, err
	}
	if err := put(struct {
		Type  string        `json:"type"`
		Rules rules.RuleSet `json:"rules"`
	}{typeRules, opts.Rules}); err != nil {
		return stats, err
	}

	// The series pass. written counts series per source metric ID and names
	// remembers each ID's name, for metrics that leave the table during the
	// pass.
	written := make(map[uint32]int64)
	names := make(map[uint32]string)
	var (
		buf     []byte
		werr    error
		visited int64
	)
	cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, _ []uint32) bool {
		if visited%1024 == 0 {
			if werr = ctx.Err(); werr != nil {
				return false
			}
		}
		visited++
		buf = appendSeriesLine(buf[:0], labels)
		if _, werr = w.Write(buf); werr != nil {
			return false
		}
		if _, ok := names[metricID]; !ok {
			names[metricID] = metricName
		}
		written[metricID]++
		stats.Series++
		return true
	})
	if werr != nil {
		return stats, werr
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}

	records := metricRecords(cat.Metrics(now), before, written, names)
	for _, m := range records {
		var dpm *float64
		if dpmKnown {
			d := 0.0
			if m.snap.EstimatedDPM != nil {
				d = *m.snap.EstimatedDPM
			}
			dpm = &d
		}
		if err := put(metricRecord{
			Type:                      typeMetric,
			Name:                      m.snap.Name,
			MetricType:                m.snap.Type.String(),
			Help:                      m.snap.Help,
			Unit:                      m.snap.Unit,
			ActiveSeries:              m.written,
			EstimatedDPM:              dpm,
			HasNativeHistogram:        m.snap.HasNativeHistogram,
			OutOfOrderSamples:         m.snap.OutOfOrderSamples,
			DuplicateTimestampSamples: m.snap.DuplicateTimestampSamples,
			OverflowSamples:           m.snap.OverflowSamples,
		}); err != nil {
			return stats, err
		}
		stats.Metrics++
	}
	if err := put(endRecord{Type: typeEnd, Series: stats.Series, Metrics: stats.Metrics}); err != nil {
		return stats, err
	}
	return stats, nil
}

// metricRecords lists the metric records to write: every metric in after (the
// table read after the series pass) in its order, then every metric that has
// series in the file but left the table during the pass, with its fields from
// before (the table read before the pass) or, when it appeared and drained
// within the pass, type unknown and zero DPM. Each name gets one record: a
// metric that drained and was created again under a new ID shares the record
// of its name.
func metricRecords(after, before []catalogue.MetricSnapshot, written map[uint32]int64, names map[uint32]string) []*exportMetric {
	records := make([]*exportMetric, 0, len(after))
	byName := make(map[string]*exportMetric, len(after))
	inAfter := make(map[uint32]bool, len(after))
	for i := range after {
		inAfter[after[i].MetricID] = true
		if byName[after[i].Name] != nil {
			continue
		}
		m := &exportMetric{id: after[i].MetricID, snap: after[i]}
		byName[m.snap.Name] = m
		records = append(records, m)
	}

	beforeByID := make(map[uint32]*catalogue.MetricSnapshot, len(before))
	for i := range before {
		beforeByID[before[i].MetricID] = &before[i]
	}
	extras := false
	for id := range written {
		name := names[id]
		if inAfter[id] || byName[name] != nil {
			continue
		}
		m := &exportMetric{id: id, snap: catalogue.MetricSnapshot{MetricID: id, Name: name}}
		if b := beforeByID[id]; b != nil {
			m.snap = *b
		}
		byName[name] = m
		records = append(records, m)
		extras = true
	}
	for id, n := range written {
		byName[names[id]].written += n
	}
	if extras {
		// Only a live catalogue loses metrics during the pass, and a live
		// catalogue's table is in metric ID order, so sorting the merged list
		// by ID keeps the source order.
		slices.SortFunc(records, func(a, b *exportMetric) int { return cmp.Compare(a.id, b.id) })
	}
	return records
}

const seriesLinePrefix = `{"type":"series","labels":[`

// appendSeriesLine appends one series record, newline included, encoded as
// encoding/json encodes it with SetEscapeHTML(false).
func appendSeriesLine(dst []byte, labels []pipeline.LabelPair) []byte {
	dst = append(dst, seriesLinePrefix...)
	for i, lp := range labels {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONString(dst, lp.Name)
		dst = append(dst, ',')
		dst = appendJSONString(dst, lp.Value)
	}
	return append(dst, "]}\n"...)
}

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as a JSON string exactly as encoding/json does
// with SetEscapeHTML(false): the quote, the backslash, and control characters
// escaped, each invalid UTF-8 byte replaced by U+FFFD, and U+2028 and U+2029
// escaped. The catalogue holds only valid UTF-8, so the replacement never
// happens in practice.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		if b := s[i]; b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch b {
			case '"', '\\':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0xf])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			dst = append(dst, s[start:i]...)
			dst = append(dst, "\xef\xbf\xbd"...) // U+FFFD, unescaped
			start = i + size
		case r == 0x2028 || r == 0x2029:
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[r&0xf])
			start = i + size
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}
