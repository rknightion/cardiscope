// SPDX-License-Identifier: Apache-2.0

package snapshot_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/snapshot"
	"github.com/rknightion/cardiscope/internal/workspace"
)

// canary is a label value and help text in the small fixture; no error
// message may contain it.
const canary = "canary-7f3a"

// smallLines returns the records of a small valid snapshot: three series of
// two metrics, and a third metric with no series, in the order Write gives
// (header, rules, three series, three metric records, end).
func smallLines(tb testing.TB) []string {
	tb.Helper()
	cat := newCat(tb, catOpts{})
	recordAt(tb, cat, pipeline.ProtocolPRW2, t0,
		meta(ser("http_requests_total", "instance", "192.0.2.10:9100", "path", canary), pipeline.MetricTypeCounter, "Help "+canary, ""),
		meta(ser("http_requests_total", "instance", "192.0.2.11:9100", "path", canary), pipeline.MetricTypeCounter, "Help "+canary, ""),
		meta(ser("jobs", "queue", "q1"), pipeline.MetricTypeGauge, "x", ""),
		ser("gone_total", "instance", "192.0.2.12:9100"),
	)
	st := ser("gone_total", "instance", "192.0.2.12:9100")
	st.LastIsStale = true
	recordAt(tb, cat, pipeline.ProtocolPRW2, t0.Add(30*time.Second), st)
	lines := gunzipLines(tb, export(tb, cat, snapshot.WriteOptions{Now: t0.Add(time.Minute), SourceVersion: "v1.1.0"}))
	if len(lines) != 9 {
		tb.Fatalf("fixture: %d lines, want 9:\n%s", len(lines), strings.Join(lines, "\n"))
	}
	return lines
}

// editLine decodes line as a JSON object, applies fn, and encodes it again
// (keys sorted, so it takes the full decode path).
func editLine(tb testing.TB, line string, fn func(m map[string]any)) string {
	tb.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		tb.Fatal(err)
	}
	fn(m)
	b, err := json.Marshal(m)
	if err != nil {
		tb.Fatal(err)
	}
	return string(b)
}

func seriesLine(labels ...string) string {
	b, _ := json.Marshal(map[string]any{"type": "series", "labels": labels})
	return string(b)
}

// firstOf returns the index of the first line of the given record type.
func firstOf(lines []string, typ string) int {
	for i, l := range lines {
		if strings.Contains(l, `"type":"`+typ+`"`) {
			return i
		}
	}
	return -1
}

// metricIndex returns the index of the metric record named name.
func metricIndex(lines []string, name string) int {
	for i, l := range lines {
		if strings.HasPrefix(l, `{"type":"metric","name":"`+name+`"`) {
			return i
		}
	}
	return -1
}

func withLines(lines []string, fn func([]string) []string) []byte {
	return gz(fn(append([]string(nil), lines...))...)
}

func insertAt(lines []string, i int, l ...string) []string {
	return append(lines[:i], append(l, lines[i:]...)...)
}

func setEnd(tb testing.TB, lines []string, series, metrics float64) []string {
	tb.Helper()
	n := len(lines) - 1
	lines[n] = editLine(tb, lines[n], func(m map[string]any) {
		m["series"] = series
		m["metrics"] = metrics
	})
	return lines
}

// TestLoadRejectsMalformedSnapshots covers every rejection path: each returns
// its fixed reason, field, and line, and never quotes the file.
func TestLoadRejectsMalformedSnapshots(t *testing.T) {
	base := smallLines(t)
	valid := gz(base...)
	header := func(fn func(m map[string]any)) []byte {
		return withLines(base, func(l []string) []string {
			l[0] = editLine(t, l[0], fn)
			return l
		})
	}
	ser0 := firstOf(base, "series")
	met0 := firstOf(base, "metric")
	endLine := int64(len(base))
	httpRec := metricIndex(base, "http_requests_total")
	if ser0 != 2 || met0 != 5 || httpRec < 0 {
		t.Fatalf("fixture layout: series at %d, metric at %d, http record at %d", ser0, met0, httpRec)
	}

	flipped := append([]byte(nil), valid...)
	flipped[len(flipped)-6] ^= 0xff // inside the CRC-32

	bomb := gz(base[0], base[1], seriesLine("__name__", strings.Repeat(" ", 3<<20)))

	var dupAcross []string
	dupAcross = append(dupAcross, base[0], base[1])
	for i := range 1500 {
		dupAcross = append(dupAcross, seriesLine("__name__", "many", "i", fmt.Sprintf("%04d", i)))
	}
	dupAcross = append(dupAcross, seriesLine("__name__", "many", "i", "0000"))

	manyLabels := []string{"__name__", "wide"}
	for i := range 128 {
		manyLabels = append(manyLabels, fmt.Sprintf("l%03d", i), "v")
	}

	cases := []struct {
		name   string
		data   []byte
		opts   snapshot.LoadOptions
		cat    catOpts
		reason string
		field  string
		line   int64
		cap    string
	}{
		{name: "not gzip", data: []byte("{\"type\":\"header\"}\n"), reason: snapshot.ReasonNotGzip},
		{name: "empty body", data: nil, reason: snapshot.ReasonNotGzip},
		{name: "empty gzip", data: gz(), reason: snapshot.ReasonInvalidHeader, field: "header", line: 1},
		{name: "wrong format", data: header(func(m map[string]any) { m["format"] = "other" }), reason: snapshot.ReasonUnsupportedFormat, field: "header.format", line: 1},
		{name: "wrong version", data: header(func(m map[string]any) { m["version"] = 2 }), reason: snapshot.ReasonUnsupportedVersion, field: "header.version", line: 1},
		{name: "version of the wrong type", data: header(func(m map[string]any) { m["version"] = "1" }), reason: snapshot.ReasonInvalidHeader, field: "header", line: 1},
		{name: "long source version", data: header(func(m map[string]any) { m["cardiscope_version"] = strings.Repeat("v", 65) }), reason: snapshot.ReasonInvalidHeader, field: "header.cardiscope_version", line: 1},
		{name: "non-ASCII source version", data: header(func(m map[string]any) { m["cardiscope_version"] = "v1.1.0-\xc3\xa9" }), reason: snapshot.ReasonInvalidHeader, field: "header.cardiscope_version", line: 1},
		{name: "missing exported_at", data: header(func(m map[string]any) { delete(m, "exported_at") }), reason: snapshot.ReasonInvalidHeader, field: "header.exported_at", line: 1},
		{name: "bad captured_at", data: header(func(m map[string]any) { m["captured_at"] = "yesterday" }), reason: snapshot.ReasonInvalidHeader, field: "header", line: 1},
		{name: "negative series", data: header(func(m map[string]any) { m["series"] = -1 }), reason: snapshot.ReasonInvalidHeader, field: "header.series", line: 1},
		{name: "active window out of range", data: header(func(m map[string]any) { m["active_window_seconds"] = 0 }), reason: snapshot.ReasonInvalidHeader, field: "header.active_window_seconds", line: 1},
		{name: "included dpm out of range", data: header(func(m map[string]any) { m["included_dpm"] = 0 }), reason: snapshot.ReasonInvalidHeader, field: "header.included_dpm", line: 1},
		{name: "unknown cap reason", data: header(func(m map[string]any) {
			m["ingest"] = map[string]any{"cap_reached": true, "cap_reason": canary, "overflow_estimated_series": 0, "out_of_order_samples": 0, "duplicate_timestamp_samples": 0}
		}), reason: snapshot.ReasonInvalidHeader, field: "header.ingest.cap_reason", line: 1},
		{name: "header series over -max-series", data: valid, opts: snapshot.LoadOptions{MaxSeries: 2}, reason: snapshot.ReasonExceedsSeriesCap, field: "header.series", line: 1},
		{name: "missing header", data: withLines(base, func(l []string) []string { return l[1:] }), reason: snapshot.ReasonOutOfOrder, field: "type", line: 1},
		{name: "repeated header", data: withLines(base, func(l []string) []string { return insertAt(l, 1, l[0]) }), reason: snapshot.ReasonOutOfOrder, field: "type", line: 2},
		{name: "missing rules", data: withLines(base, func(l []string) []string { return append(l[:1], l[2:]...) }), reason: snapshot.ReasonOutOfOrder, field: "type", line: 2},
		{name: "repeated rules", data: withLines(base, func(l []string) []string { return insertAt(l, 2, l[1]) }), reason: snapshot.ReasonOutOfOrder, field: "type", line: 3},
		{name: "invalid rules", data: withLines(base, func(l []string) []string {
			l[1] = `{"type":"rules","rules":{"schema_version":1,"rules":[{"id":"r1","kind":"no_such_kind","enabled":true}]}}`
			return l
		}), reason: snapshot.ReasonInvalidRules, field: "rules", line: 2},
		{name: "unknown record type", data: withLines(base, func(l []string) []string { return insertAt(l, 3, `{"type":"comment"}`) }), reason: snapshot.ReasonUnknownRecordType, field: "type", line: 4},
		{name: "not a JSON object", data: withLines(base, func(l []string) []string { return insertAt(l, 3, `["series"]`) }), reason: snapshot.ReasonInvalidRecord, field: "record", line: 4},
		{name: "empty line", data: withLines(base, func(l []string) []string { return insertAt(l, 3, "") }), reason: snapshot.ReasonInvalidRecord, field: "record", line: 4},
		// A series of a new metric after every metric record, so no metric
		// record's count check can fire first, whatever the series order.
		{name: "series after a metric", data: withLines(base, func(l []string) []string {
			return insertAt(l, len(l)-1, seriesLine("__name__", "late_total"))
		}), reason: snapshot.ReasonOutOfOrder, field: "type", line: int64(len(base))},
		{name: "missing end", data: withLines(base, func(l []string) []string { return l[:len(l)-1] }), reason: snapshot.ReasonMissingEnd, field: "end", line: endLine},
		{name: "data after end", data: withLines(base, func(l []string) []string { return append(l, l[len(l)-1]) }), reason: snapshot.ReasonDataAfterEnd, field: "record", line: endLine + 1},
		{name: "second gzip member", data: append(append([]byte(nil), valid...), gz(base[len(base)-1])...), reason: snapshot.ReasonDataAfterEnd, line: endLine},
		{name: "bytes after the gzip trailer", data: append(append([]byte(nil), valid...), "trailing"...), reason: snapshot.ReasonDataAfterEnd, line: endLine},
		{name: "corrupt gzip trailer", data: flipped, reason: snapshot.ReasonCorrupt, line: endLine + 1},
		{name: "truncated gzip", data: valid[:len(valid)-5], reason: snapshot.ReasonCorrupt, line: endLine + 1},
		{name: "truncated deflate data", data: valid[:len(valid)/2], reason: snapshot.ReasonCorrupt},
		{name: "end series count", data: withLines(base, func(l []string) []string { return setEnd(t, l, 4, 3) }), reason: snapshot.ReasonCountMismatch, field: "end.series", line: endLine},
		{name: "end metric count", data: withLines(base, func(l []string) []string { return setEnd(t, l, 3, 2) }), reason: snapshot.ReasonCountMismatch, field: "end.metrics", line: endLine},
		{name: "line over 4 MiB", data: withLines(base, func(l []string) []string {
			return insertAt(l, ser0, seriesLine("__name__", strings.Repeat("a", snapshot.MaxLineBytes)))
		}), reason: snapshot.ReasonLineTooLong, field: "record", line: 3},
		{name: "decompressed cap", data: bomb, opts: snapshot.LoadOptions{MaxDecompressedBytes: 1 << 20}, reason: snapshot.ReasonTooLarge, line: 3},
		{name: "invalid UTF-8", data: withLines(base, func(l []string) []string {
			return insertAt(l, ser0, `{"type":"series","labels":["__name__","bad`+"\xff"+`"]}`)
		}), reason: snapshot.ReasonInvalidUTF8, field: "record", line: 3},
		{name: "empty label name", data: withLines(base, func(l []string) []string { return insertAt(l, ser0, seriesLine("", "x", "__name__", "m")) }), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "empty label value", data: withLines(base, func(l []string) []string { return insertAt(l, ser0, seriesLine("__name__", "m", "a", "")) }), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "unsorted label names", data: withLines(base, func(l []string) []string { return insertAt(l, ser0, seriesLine("__name__", "m", "b", "1", "a", "2")) }), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "repeated label name", data: withLines(base, func(l []string) []string { return insertAt(l, ser0, seriesLine("__name__", "m", "a", "1", "a", "2")) }), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "odd label array", data: withLines(base, func(l []string) []string { return insertAt(l, ser0, seriesLine("__name__", "m", "a")) }), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "label value over 4 KiB", data: withLines(base, func(l []string) []string {
			return insertAt(l, ser0, seriesLine("__name__", "m", "a", strings.Repeat("v", 4097)))
		}), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "escaped label value over 4 KiB", data: withLines(base, func(l []string) []string {
			return insertAt(l, ser0, `{"type":"series","labels":["__name__","m","a","`+strings.Repeat(`\"`, 4097)+`"]}`)
		}), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "label name over 1 KiB", data: withLines(base, func(l []string) []string {
			return insertAt(l, ser0, seriesLine("__name__", "m", strings.Repeat("n", 1025), "v"))
		}), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "labels not an array", data: withLines(base, func(l []string) []string { return insertAt(l, ser0, `{"type":"series","labels":{"__name__":"m"}}`) }), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "label not a string", data: withLines(base, func(l []string) []string { return insertAt(l, ser0, `{"type":"series","labels":["__name__",7]}`) }), reason: snapshot.ReasonInvalidLabel, field: "series.labels", line: 3},
		{name: "too many labels", data: withLines(base, func(l []string) []string { return insertAt(l, ser0, seriesLine(manyLabels...)) }), reason: snapshot.ReasonTooManyLabels, field: "series.labels", line: 3},
		{name: "missing __name__", data: withLines(base, func(l []string) []string { return insertAt(l, ser0, seriesLine("instance", "192.0.2.1:80")) }), reason: snapshot.ReasonMissingMetricName, field: "series.labels", line: 3},
		{name: "duplicate series in a batch", data: withLines(base, func(l []string) []string { return insertAt(l, ser0+1, l[ser0]) }), reason: snapshot.ReasonDuplicateSeries, field: "series.labels", line: 4},
		{name: "duplicate series across batches", data: gz(append(dupAcross, `{"type":"end","series":1501,"metrics":0}`)...), reason: snapshot.ReasonDuplicateSeries, field: "series.labels", line: 1503},
		{name: "repeated metric record", data: withLines(base, func(l []string) []string { return insertAt(l, httpRec+1, l[httpRec]) }), reason: snapshot.ReasonDuplicateMetric, field: "metric.name", line: int64(httpRec + 2)},
		{name: "metric with series but no record", data: withLines(base, func(l []string) []string {
			l = append(l[:httpRec], l[httpRec+1:]...)
			return setEnd(t, l, 3, 2)
		}), reason: snapshot.ReasonMissingMetric, field: "metric.name", line: endLine - 1},
		{name: "active_series disagrees", data: withLines(base, func(l []string) []string {
			l[httpRec] = editLine(t, l[httpRec], func(m map[string]any) { m["active_series"] = 1 })
			return l
		}), reason: snapshot.ReasonCountMismatch, field: "metric.active_series", line: int64(httpRec + 1)},
		{name: "unknown metric type", data: withLines(base, func(l []string) []string {
			l[httpRec] = editLine(t, l[httpRec], func(m map[string]any) { m["metric_type"] = canary })
			return l
		}), reason: snapshot.ReasonInvalidMetric, field: "metric.metric_type", line: int64(httpRec + 1)},
		{name: "missing DPM while dpm_known", data: withLines(base, func(l []string) []string {
			l[httpRec] = editLine(t, l[httpRec], func(m map[string]any) { m["estimated_dpm"] = nil })
			return l
		}), reason: snapshot.ReasonInvalidMetric, field: "metric.estimated_dpm", line: int64(httpRec + 1)},
		{name: "help over 1 KiB", data: withLines(base, func(l []string) []string {
			l[httpRec] = editLine(t, l[httpRec], func(m map[string]any) { m["help"] = strings.Repeat("h", 1025) })
			return l
		}), reason: snapshot.ReasonInvalidMetric, field: "metric.help", line: int64(httpRec + 1)},
		{name: "series cap", data: header(func(m map[string]any) { m["series"] = 1 }), cat: catOpts{maxSeries: 2},
			reason: snapshot.ReasonExceedsCapacity, field: "series.labels", cap: "series_limit"},
		{name: "per-metric series cap", data: valid, cat: catOpts{maxSeries: 100, perMetricPercent: 1},
			reason: snapshot.ReasonExceedsCapacity, field: "series.labels", cap: "metric_series_limit"},
		{name: "help over the string cap", data: withLines(base, func(l []string) []string {
			l[httpRec] = editLine(t, l[httpRec], func(m map[string]any) { m["help"] = strings.Repeat("h", 1000) })
			return l
		}), cat: catOpts{maxStringBytes: 900}, reason: snapshot.ReasonExceedsCapacity, field: "metric", line: int64(httpRec + 1), cap: "string_memory"},
		{name: "metric cap", data: valid, cat: catOpts{maxMetrics: 2}, reason: snapshot.ReasonExceedsCapacity, field: "metric", cap: "metric_limit"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cat := newCat(t, tc.cat)
			_, err := snapshot.Load(context.Background(), bytes.NewReader(tc.data), cat, tc.opts)
			if err == nil {
				t.Fatal("Load accepted the file")
			}
			se := asSnapshotError(t, err)
			if se.Reason != tc.reason || (tc.field != "" && se.Field != tc.field) || (tc.line != 0 && se.Line != tc.line) || se.CapReason != tc.cap {
				t.Fatalf("error = %+v, want reason %q field %q line %d cap %q", *se, tc.reason, tc.field, tc.line, tc.cap)
			}
			if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), "192.0.2") {
				t.Fatalf("error message quotes the file: %q", err.Error())
			}
		})
	}
}

// TestLoadAcceptsEquivalentEncodings: a file re-encoded with other key
// orders, unknown fields on known records, escapes, and spacing loads to the
// same catalogue as the original.
func TestLoadAcceptsEquivalentEncodings(t *testing.T) {
	base := smallLines(t)
	var edited []string
	for _, l := range base {
		edited = append(edited, editLine(t, l, func(m map[string]any) { m["future_field"] = map[string]any{"x": 1} }))
	}
	edited = insertAt(edited, 2, `{ "labels" : [ "__name__" , "esc\u00e9\"q" ] , "type" : "series" }`)
	edited = insertAt(edited, len(edited)-1, `{"type":"metric","name":"esc\u00e9\"q","metric_type":"unknown","help":"","unit":"","active_series":1,"estimated_dpm":0}`)
	edited[len(edited)-1] = editLine(t, edited[len(edited)-1], func(m map[string]any) {
		m["series"] = m["series"].(float64) + 1
		m["metrics"] = m["metrics"].(float64) + 1
	})
	for name, data := range map[string][]byte{"original": gz(base...), "edited": gz(edited...)} {
		t.Run(name, func(t *testing.T) {
			cat, res := importFrozen(t, data, catOpts{})
			want := int64(3)
			if name == "edited" {
				want = 4
				if !cat.HasSeries([]pipeline.LabelPair{{Name: "__name__", Value: "esc\xc3\xa9\"q"}}) {
					t.Fatal("escaped series not loaded as decoded")
				}
			}
			if res.Series != want || cat.CapturedSeries() != want {
				t.Fatalf("loaded %d series (catalogue %d), want %d", res.Series, cat.CapturedSeries(), want)
			}
			byName := map[string]catalogue.MetricSnapshot{}
			for _, m := range cat.Metrics(t0) {
				byName[m.Name] = m
			}
			if m := byName["http_requests_total"]; m.Type != pipeline.MetricTypeCounter || m.Help != "Help "+canary || m.ActiveSeries != 2 {
				t.Fatalf("http_requests_total = %+v", m)
			}
			if m, ok := byName["gone_total"]; !ok || m.ActiveSeries != 0 || m.EstimatedDPM == nil || *m.EstimatedDPM == 0 {
				t.Fatalf("gone_total = %+v (present %v), want a metric with no series and its DPM", m, ok)
			}
		})
	}
}

// TestReadHeaderIsThePreflight: ReadHeader validates the header alone and
// reports it; a bad record later in the file is found only by Load.
func TestReadHeaderIsThePreflight(t *testing.T) {
	base := smallLines(t)
	base[3] = `{"type":"comment"}`
	rd, err := snapshot.ReadHeader(bytes.NewReader(gz(base...)), snapshot.LoadOptions{MaxSeries: 3})
	if err != nil {
		t.Fatalf("ReadHeader: %v", err)
	}
	if h := rd.Header(); h.Series != 3 || h.CardiscopeVersion != "v1.1.0" || h.Version != snapshot.Version || h.Format != snapshot.Format {
		t.Fatalf("header = %+v", h)
	}
	_, err = rd.Load(context.Background(), newCat(t, catOpts{}))
	if se := asSnapshotError(t, err); se.Reason != snapshot.ReasonUnknownRecordType || se.Line != 4 {
		t.Fatalf("Load error = %+v", *se)
	}
}

// TestLoadHonoursCancellation: a cancelled context stops the load with the
// context's error.
func TestLoadHonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := snapshot.Load(ctx, bytes.NewReader(gz(smallLines(t)...)), newCat(t, catOpts{}), snapshot.LoadOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Load with a cancelled context: %v", err)
	}
}

// TestIncludedDPMBoundsMatchWorkspace keeps the header's included_dpm range
// equal to the workspace's, which this package cannot import.
func TestIncludedDPMBoundsMatchWorkspace(t *testing.T) {
	base := smallLines(t)
	for _, tc := range []struct {
		v  float64
		ok bool
	}{{workspace.MinIncludedDPM, true}, {workspace.MaxIncludedDPM, true}, {workspace.MinIncludedDPM / 2, false}, {workspace.MaxIncludedDPM * 2, false}} {
		l := append([]string(nil), base...)
		l[0] = editLine(t, l[0], func(m map[string]any) { m["included_dpm"] = tc.v })
		_, err := snapshot.ReadHeader(bytes.NewReader(gz(l...)), snapshot.LoadOptions{})
		if (err == nil) != tc.ok {
			t.Fatalf("included_dpm %v: err = %v, want accepted %v", tc.v, err, tc.ok)
		}
	}
}

// TestWriteRefusesOverTheDecompressedCap: the sizing pass refuses before a
// byte is written.
func TestWriteRefusesOverTheDecompressedCap(t *testing.T) {
	cat := newCat(t, catOpts{})
	recordAt(t, cat, pipeline.ProtocolPRW2, t0, ser("m", "a", strings.Repeat("v", 4000)))
	var buf bytes.Buffer
	_, err := snapshot.Write(context.Background(), &buf, cat, snapshot.WriteOptions{Now: t0, MaxDecompressedBytes: 1024})
	if !errors.Is(err, snapshot.ErrTooLarge) || buf.Len() != 0 {
		t.Fatalf("Write = %v with %d bytes written, want ErrTooLarge and none", err, buf.Len())
	}
}

func TestDefaultMaxDecompressedBytesMatchesConfig(t *testing.T) {
	if snapshot.MaxDecompressedBytes != config.DefaultSnapshotMaxBytes {
		t.Errorf("snapshot.MaxDecompressedBytes = %d, want config.DefaultSnapshotMaxBytes (%d)", snapshot.MaxDecompressedBytes, config.DefaultSnapshotMaxBytes)
	}
	if snapshot.MaxDecompressedBytes != 2<<30 {
		t.Errorf("snapshot.MaxDecompressedBytes = %d, want %d (2 GiB)", snapshot.MaxDecompressedBytes, int64(2<<30))
	}
}

// TestWriteAndLoadExactDecompressedCapBoundary checks that Write and Load both
// accept a stream equal to MaxDecompressedBytes and reject one 1 byte smaller.
func TestWriteAndLoadExactDecompressedCapBoundary(t *testing.T) {
	cat := newCat(t, catOpts{})
	recordAt(t, cat, pipeline.ProtocolPRW2, t0, ser("m", "a", strings.Repeat("v", 2048)))
	var buf bytes.Buffer
	stats, err := snapshot.Write(context.Background(), &buf, cat, snapshot.WriteOptions{Now: t0})
	if err != nil {
		t.Fatalf("baseline Write: %v", err)
	}

	var exactBuf bytes.Buffer
	if _, err := snapshot.Write(context.Background(), &exactBuf, cat, snapshot.WriteOptions{Now: t0, MaxDecompressedBytes: stats.DecompressedBytes}); err != nil {
		t.Fatalf("Write at exact cap (%d): %v", stats.DecompressedBytes, err)
	}
	var underBuf bytes.Buffer
	if _, err := snapshot.Write(context.Background(), &underBuf, cat, snapshot.WriteOptions{Now: t0, MaxDecompressedBytes: stats.DecompressedBytes - 1}); !errors.Is(err, snapshot.ErrTooLarge) || underBuf.Len() != 0 {
		t.Fatalf("Write 1 byte under (%d): err=%v len=%d, want ErrTooLarge and 0 bytes", stats.DecompressedBytes-1, err, underBuf.Len())
	}

	dstExact := newCat(t, catOpts{})
	if _, err := snapshot.Load(context.Background(), bytes.NewReader(exactBuf.Bytes()), dstExact, snapshot.LoadOptions{MaxDecompressedBytes: stats.DecompressedBytes, Now: t0}); err != nil {
		t.Fatalf("Load at exact cap (%d): %v", stats.DecompressedBytes, err)
	}
	dstUnder := newCat(t, catOpts{})
	if _, err := snapshot.Load(context.Background(), bytes.NewReader(exactBuf.Bytes()), dstUnder, snapshot.LoadOptions{MaxDecompressedBytes: stats.DecompressedBytes - 1, Now: t0}); asSnapshotError(t, err).Reason != snapshot.ReasonTooLarge {
		t.Fatalf("Load 1 byte under: err=%v, want ReasonTooLarge", err)
	}
}
