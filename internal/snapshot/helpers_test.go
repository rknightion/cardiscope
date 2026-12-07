// SPDX-License-Identifier: Apache-2.0

package snapshot_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/snapshot"
)

// t0 is the fixed test clock.
var t0 = time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)

// catOpts sizes a test catalogue.
type catOpts struct {
	maxSeries        int
	maxStringBytes   int64
	maxMetrics       int
	perMetricPercent int
}

// newCat returns a catalogue with its own budget, closed at test end.
func newCat(tb testing.TB, o catOpts) *catalogue.Catalogue {
	tb.Helper()
	cfg := catalogue.DefaultBudgetConfig()
	if o.maxSeries > 0 {
		cfg.MaxSeriesGlobal = o.maxSeries
	}
	if o.maxStringBytes > 0 {
		cfg.MaxStringBytesGlobal = o.maxStringBytes
	}
	if o.maxMetrics > 0 {
		cfg.MaxMetricsGlobal = o.maxMetrics
	}
	cat := catalogue.New(catalogue.Options{
		ActiveWindow:              20 * time.Minute,
		MaxSeries:                 cfg.MaxSeriesGlobal,
		Budget:                    catalogue.NewGlobalBudget(cfg),
		MaxSeriesPerMetricPercent: o.perMetricPercent,
	})
	tb.Cleanup(cat.Close)
	return cat
}

// ser builds a one-sample series from a metric name and label name, value
// pairs.
func ser(name string, kv ...string) pipeline.SeriesRecord {
	labels := []pipeline.LabelPair{{Name: "__name__", Value: name}}
	for i := 0; i+1 < len(kv); i += 2 {
		labels = append(labels, pipeline.LabelPair{Name: kv[i], Value: kv[i+1]})
	}
	return pipeline.SeriesRecord{
		Labels:         labels,
		SampleCount:    1,
		MinTimestampMs: t0.UnixMilli(),
		MaxTimestampMs: t0.UnixMilli(),
		HasTimestamp:   true,
		HasNonStale:    true,
	}
}

// meta gives r per-series (PRW 2.0) metadata.
func meta(r pipeline.SeriesRecord, mtype pipeline.MetricType, help, unit string) pipeline.SeriesRecord {
	name := ""
	for _, lp := range r.Labels {
		if lp.Name == "__name__" {
			name = lp.Value
		}
	}
	r.Metadata = &pipeline.MetricMetadata{FamilyName: name, Type: mtype, Help: help, Unit: unit}
	return r
}

// recordAt records recs as one batch of proto at at.
func recordAt(tb testing.TB, cat *catalogue.Catalogue, proto pipeline.Protocol, at time.Time, recs ...pipeline.SeriesRecord) {
	tb.Helper()
	eval := pipeline.EvaluatedBatch{Input: &pipeline.Batch{Protocol: proto, ReceivedAt: at, Series: recs}}
	if _, err := cat.Record(context.Background(), eval, pipeline.ForwardResult{Accepted: true}); err != nil {
		tb.Fatalf("Record: %v", err)
	}
}

// export writes a snapshot of cat at now.
func export(tb testing.TB, cat *catalogue.Catalogue, opts snapshot.WriteOptions) []byte {
	tb.Helper()
	var buf bytes.Buffer
	if _, err := snapshot.Write(context.Background(), &buf, cat, opts); err != nil {
		tb.Fatalf("Write: %v", err)
	}
	return buf.Bytes()
}

// importFrozen loads data into a new catalogue sized by o and freezes it.
func importFrozen(tb testing.TB, data []byte, o catOpts) (*catalogue.Catalogue, *snapshot.Result) {
	tb.Helper()
	cat := newCat(tb, o)
	res, err := snapshot.Load(context.Background(), bytes.NewReader(data), cat, snapshot.LoadOptions{Now: t0.Add(time.Hour)})
	if err != nil {
		tb.Fatalf("Load: %v", err)
	}
	cat.Freeze(res.Frozen)
	return cat, res
}

// gunzipLines returns the records of a snapshot, one per line.
func gunzipLines(tb testing.TB, data []byte) []string {
	tb.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		tb.Fatalf("gzip: %v", err)
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		tb.Fatalf("gunzip: %v", err)
	}
	return strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
}

// gz compresses lines, each followed by a newline.
func gz(lines ...string) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, l := range lines {
		_, _ = zw.Write([]byte(l))
		_, _ = zw.Write([]byte("\n"))
	}
	_ = zw.Close()
	return buf.Bytes()
}

// asSnapshotError returns err as *snapshot.Error or fails.
func asSnapshotError(tb testing.TB, err error) *snapshot.Error {
	tb.Helper()
	var se *snapshot.Error
	if !errors.As(err, &se) {
		tb.Fatalf("error %v (%T) is not a *snapshot.Error", err, err)
	}
	return se
}
