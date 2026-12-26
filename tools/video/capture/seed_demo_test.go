// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"

	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/prw2"
)

func TestSeedDemoPRW2RoundTripThroughIngestDecoder(t *testing.T) {
	t.Parallel()

	specs := buildDemoSpecs()
	acc := make([]float64, len(specs))
	now := time.Unix(1_700_000_000, 0).UTC()
	const ticks = 40
	const step = 30 * time.Second
	startTs := now.Add(-time.Duration(ticks) * step).UnixMilli()
	ts := now.UnixMilli()

	batch := buildDemoTickBatch(specs, acc, ticks-1, ticks, ts, startTs)

	var gotContentType string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotContentType = r.Header.Get("Content-Type")
		var err error
		gotBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	if err := postPRW2(context.Background(), srv.Client(), srv.URL, batch[:600]); err != nil {
		t.Fatalf("postPRW2: %v", err)
	}
	if gotContentType != prw2.ContentType {
		t.Fatalf("Content-Type = %q, want %q", gotContentType, prw2.ContentType)
	}

	raw, err := snappy.Decode(nil, gotBody)
	if err != nil {
		t.Fatalf("snappy.Decode: %v", err)
	}
	res, err := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeNone, ingest.DecodeOptions{
		RetainSamples: true,
	})
	if err != nil {
		t.Fatalf("ingest.DecodePRW2WithOptions: %v", err)
	}
	if res.InvalidSeries != 0 {
		t.Fatalf("InvalidSeries = %d (first reason: %s)", res.InvalidSeries, res.FirstInvalidReason)
	}

	// Verify metadata (Help + Unit) and sample StartTimestampMs on counters, plus
	// native histogram StartTimestampMs + Help + Unit from the remaining chunks.
	var sawCounterHelp, sawHistHelp, sawHistUnit, sawSampleStartTS, sawHistStartTS bool

	checkDecoded := func(d ingest.DecodeResult) {
		for _, rec := range d.Batch.Series {
			if rec.Metadata == nil {
				continue
			}
			switch rec.Metadata.FamilyName {
			case "api_gateway_requests_total":
				if rec.Metadata.Help != "Total HTTP requests handled by API gateway services" {
					t.Fatalf("counter Help = %q", rec.Metadata.Help)
				}
				sawCounterHelp = true
				for _, smp := range d.Batch.FloatSamples[rec.SamplesOff : rec.SamplesOff+rec.SamplesLen] {
					if smp.StartTimestampMs != startTs {
						t.Fatalf("counter StartTimestampMs = %d, want %d", smp.StartTimestampMs, startTs)
					}
					sawSampleStartTS = true
				}
			case "http_request_duration_seconds":
				if rec.Metadata.Help != "Native exponential histogram of HTTP request latency" {
					t.Fatalf("histogram Help = %q", rec.Metadata.Help)
				}
				if rec.Metadata.Unit != "seconds" {
					t.Fatalf("histogram Unit = %q", rec.Metadata.Unit)
				}
				sawHistHelp = true
				sawHistUnit = true
				for _, hs := range d.Batch.Histograms[rec.HistogramsOff : rec.HistogramsOff+rec.HistogramsLen] {
					if hs.StartTimestampMs != startTs {
						t.Fatalf("histogram StartTimestampMs = %d, want %d", hs.StartTimestampMs, startTs)
					}
					sawHistStartTS = true
				}
			}
		}
	}

	checkDecoded(res)

	for start := 600; start < len(batch); start += 600 {
		end := min(start+600, len(batch))
		if err := postPRW2(context.Background(), srv.Client(), srv.URL, batch[start:end]); err != nil {
			t.Fatalf("postPRW2 chunk %d: %v", start, err)
		}
		chunkRaw, err := snappy.Decode(nil, gotBody)
		if err != nil {
			t.Fatalf("snappy.Decode chunk %d: %v", start, err)
		}
		chunkRes, err := ingest.DecodePRW2WithOptions(chunkRaw, ingest.PRW2ModeNone, ingest.DecodeOptions{
			RetainSamples: true,
		})
		if err != nil {
			t.Fatalf("DecodePRW2WithOptions chunk %d: %v", start, err)
		}
		if chunkRes.InvalidSeries != 0 {
			t.Fatalf("chunk %d InvalidSeries = %d (first reason: %s)", start, chunkRes.InvalidSeries, chunkRes.FirstInvalidReason)
		}
		checkDecoded(chunkRes)
	}

	if !sawCounterHelp || !sawHistHelp || !sawHistUnit || !sawSampleStartTS || !sawHistStartTS {
		t.Fatalf("missing seed_demo field coverage: counterHelp=%v histHelp=%v histUnit=%v sampleStartTS=%v histStartTS=%v",
			sawCounterHelp, sawHistHelp, sawHistUnit, sawSampleStartTS, sawHistStartTS)
	}
}
