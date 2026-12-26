// SPDX-License-Identifier: Apache-2.0

package prw2

import (
	"math"
	"slices"
	"testing"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/histogram"

	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

func TestEncodeSnappyRoundTripThroughIngestDecoder(t *testing.T) {
	t.Parallel()

	const (
		startTS int64 = 1_700_000_000_000
		ts      int64 = 1_700_000_030_000
	)
	customBounds := []float64{0.01, 0.05, 0.25, 1.0}

	series := []Series{
		{
			Labels: []LabelPair{
				{Name: "service", Value: "checkout"},
				{Name: "__name__", Value: "http_requests_total"},
			},
			Type: MetricTypeCounter,
			Help: "Total HTTP requests processed",
			Unit: "requests",
			Samples: []FloatSample{{
				Value:          42.5,
				TimestampMs:    ts,
				StartTimestamp: startTS,
			}},
		},
		{
			Labels: []LabelPair{
				{Name: "__name__", Value: "queue_depth"},
				{Name: "queue", Value: "orders"},
			},
			Type: MetricTypeGauge,
			Help: "Current queue depth",
			Samples: []FloatSample{
				{Value: 0, TimestampMs: ts},
				{Value: StaleNaN(), TimestampMs: ts + 1000},
			},
		},
		{
			Labels: []LabelPair{
				{Name: "__name__", Value: "request_duration_seconds"},
				{Name: "route", Value: "/v1/orders"},
			},
			Type: MetricTypeHistogram,
			Help: "Custom-bucket request latency",
			Unit: "seconds",
			Histograms: []NativeHistSample{{
				TimestampMs:    ts,
				StartTimestamp: startTS,
				Schema:         histogram.CustomBucketsSchema,
				ZeroThreshold:  0,
				CountInt:       11,
				Sum:            1.75,
				PositiveSpans:  []BucketSpan{{Offset: 0, Length: 5}},
				PositiveDeltas: []int64{2, 1, 0, -2, 1},
				CustomValues:   customBounds,
				ResetHint:      int32(histogram.CounterReset),
			}},
			Exemplars: []ExemplarSample{{
				Labels: []LabelPair{
					{Name: "trace_id", Value: "4bf92f3577b34da6a3ce929d0e0e4736"},
				},
				Value:       0.42,
				TimestampMs: ts,
			}},
		},
	}

	compressed := EncodeSnappy(series)
	raw, err := snappy.Decode(nil, compressed)
	if err != nil {
		t.Fatalf("snappy.Decode: %v", err)
	}

	res, err := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeStatelessST, ingest.DecodeOptions{
		RetainSamples: true,
	})
	if err != nil {
		t.Fatalf("ingest.DecodePRW2WithOptions: %v", err)
	}
	if res.InvalidSeries != 0 {
		t.Fatalf("InvalidSeries = %d (first reason: %s)", res.InvalidSeries, res.FirstInvalidReason)
	}
	if len(res.Batch.Series) != 3 {
		t.Fatalf("decoded %d series, want 3", len(res.Batch.Series))
	}

	// 1. Counter sample: Help, Unit, Type, Value, TimestampMs, StartTimestampMs.
	counterRec := res.Batch.Series[0]
	if counterRec.Metadata == nil {
		t.Fatal("counter Metadata = nil")
	}
	if counterRec.Metadata.Type != pipeline.MetricTypeCounter ||
		counterRec.Metadata.Help != "Total HTTP requests processed" ||
		counterRec.Metadata.Unit != "requests" {
		t.Fatalf("counter Metadata = %+v", counterRec.Metadata)
	}
	if counterRec.SamplesLen != 1 {
		t.Fatalf("counter SamplesLen = %d, want 1", counterRec.SamplesLen)
	}
	counterSmp := res.Batch.FloatSamples[counterRec.SamplesOff]
	if counterSmp.Value != 42.5 || counterSmp.TimestampMs != ts || counterSmp.StartTimestampMs != startTS {
		t.Fatalf("counter sample = %+v, want Value=42.5 TimestampMs=%d StartTimestampMs=%d", counterSmp, ts, startTS)
	}

	// 2. Gauge samples: Help, empty Unit, 0 value, StaleNaN.
	gaugeRec := res.Batch.Series[1]
	if gaugeRec.Metadata == nil || gaugeRec.Metadata.Help != "Current queue depth" || gaugeRec.Metadata.Unit != "" {
		t.Fatalf("gauge Metadata = %+v", gaugeRec.Metadata)
	}
	if gaugeRec.SamplesLen != 2 {
		t.Fatalf("gauge SamplesLen = %d, want 2", gaugeRec.SamplesLen)
	}
	gaugeSamples := res.Batch.FloatSamples[gaugeRec.SamplesOff : gaugeRec.SamplesOff+gaugeRec.SamplesLen]
	if gaugeSamples[0].Value != 0 || math.Float64bits(gaugeSamples[1].Value) != StaleNaNBits {
		t.Fatalf("gauge samples = %+v, want [0, StaleNaN]", gaugeSamples)
	}

	// 3. Custom-bucket native histogram: Help, Unit, StartTimestampMs, CustomValues, Exemplar.
	histRec := res.Batch.Series[2]
	if histRec.Metadata == nil ||
		histRec.Metadata.Type != pipeline.MetricTypeHistogram ||
		histRec.Metadata.Help != "Custom-bucket request latency" ||
		histRec.Metadata.Unit != "seconds" {
		t.Fatalf("histogram Metadata = %+v", histRec.Metadata)
	}
	if histRec.HistogramsLen != 1 {
		t.Fatalf("HistogramsLen = %d, want 1", histRec.HistogramsLen)
	}
	hs := res.Batch.Histograms[histRec.HistogramsOff]
	if hs.TimestampMs != ts || hs.StartTimestampMs != startTS {
		t.Fatalf("histogram timestamps = (%d, %d), want (%d, %d)", hs.TimestampMs, hs.StartTimestampMs, ts, startTS)
	}
	if hs.Int == nil {
		t.Fatal("histogram Int = nil")
	}
	if hs.Int.Schema != histogram.CustomBucketsSchema {
		t.Fatalf("histogram Schema = %d, want %d", hs.Int.Schema, histogram.CustomBucketsSchema)
	}
	if !slices.Equal(hs.Int.CustomValues, customBounds) {
		t.Fatalf("histogram CustomValues = %v, want %v", hs.Int.CustomValues, customBounds)
	}
	if hs.Int.CounterResetHint != histogram.CounterReset {
		t.Fatalf("histogram CounterResetHint = %v, want CounterReset", hs.Int.CounterResetHint)
	}
	if histRec.ExemplarsLen != 1 {
		t.Fatalf("ExemplarsLen = %d, want 1", histRec.ExemplarsLen)
	}
	ex := res.Batch.Exemplars[histRec.ExemplarsOff]
	if ex.Value != 0.42 || ex.TimestampMs != ts {
		t.Fatalf("exemplar = %+v, want Value=0.42 TimestampMs=%d", ex, ts)
	}
}
