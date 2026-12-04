// SPDX-License-Identifier: Apache-2.0

//go:build loadbudget

package ingest

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

func buildBenchPRW2Payload(numMetrics, seriesPerMetric int) ([]byte, int) {
	symbols := []string{""}
	symIndex := map[string]uint32{"": 0}
	intern := func(s string) uint32 {
		if idx, ok := symIndex[s]; ok {
			return idx
		}
		idx := uint32(len(symbols))
		symbols = append(symbols, s)
		symIndex[s] = idx
		return idx
	}

	labelNames := []string{
		"__name__",
		"cluster",
		"env",
		"instance",
		"job",
		"method",
		"namespace",
		"pod",
		"region",
		"status",
	}
	nameRefs := make([]uint32, len(labelNames))
	for i, ln := range labelNames {
		nameRefs[i] = intern(ln)
	}

	clusters := [...]string{"eu-west-1", "us-east-1"}
	envs := [...]string{"prod", "staging", "dev"}
	methods := [...]string{"GET", "POST", "PUT", "DELETE", "PATCH"}
	namespaces := [...]string{"payments", "checkout", "edge", "batch"}
	regions := [...]string{"eu-west", "us-east", "ap-south"}
	statuses := [...]string{"200", "204", "400", "500"}

	totalSeries := numMetrics * seriesPerMetric
	series := make([]testPRW2Series, 0, totalSeries)
	tsMs := int64(1_700_000_000_000)

	for m := range numMetrics {
		mName := fmt.Sprintf("svc_http_requests_%02d_total", m)
		mRef := intern(mName)
		jobRef := intern(fmt.Sprintf("svc-%02d", m%10))
		helpRef := intern("Total HTTP requests")
		unitRef := intern("1")

		for s := range seriesPerMetric {
			valRefs := [...]uint32{
				mRef,
				intern(clusters[s%len(clusters)]),
				intern(envs[s%len(envs)]),
				intern(fmt.Sprintf("192.0.2.%d:8080", (s%200)+1)),
				jobRef,
				intern(methods[s%len(methods)]),
				intern(namespaces[s%len(namespaces)]),
				intern(fmt.Sprintf("pod-%04d", s)),
				intern(regions[s%len(regions)]),
				intern(statuses[s%len(statuses)]),
			}
			refs := make([]uint32, 0, len(labelNames)*2)
			for i := range labelNames {
				refs = append(refs, nameRefs[i], valRefs[i])
			}
			series = append(series, testPRW2Series{
				labelRefs: refs,
				samples: []testPRW2Sample{
					{
						valueBits: math.Float64bits(float64(s + 1)),
						timestamp: tsMs,
						startTS:   tsMs - 60_000,
					},
				},
				meta: testPRW2Meta{
					present: true,
					typ:     1, // counter
					helpRef: helpRef,
					unitRef: unitRef,
				},
			})
		}
	}

	raw := encodePRW2Request(symbols, series, false)
	compressed := snappy.Encode(nil, raw)
	return compressed, totalSeries
}

func BenchmarkIngestPRW2(b *testing.B) {
	const (
		numMetrics      = 20
		seriesPerMetric = 250
	)
	compressed, samplesPerBatch := buildBenchPRW2Payload(numMetrics, seriesPerMetric)

	cfg := catalogue.DefaultBudgetConfig()
	cfg.MaxSessions = 1
	budget := catalogue.NewGlobalBudget(cfg)
	cat := catalogue.New(catalogue.Options{
		ActiveWindow: 20 * time.Minute,
		MaxSeries:    100_000,
		Budget:       budget,
	})
	defer cat.Close()

	pipe := &pipeline.Pipeline{
		Mode:      pipeline.ModePredictOnly,
		Evaluator: pipeline.NopEvaluator{},
		Forwarder: pipeline.NopForwarder{},
		Recorder:  cat,
	}

	ctx := context.Background()
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

	// Warm up catalogue with the active series set once before timing
	// steady-state Snappy + PRW 2.0 decode + pipeline record throughput.
	warmRaw, err := snappy.Decode(nil, compressed)
	if err != nil {
		b.Fatalf("warm snappy.Decode failed: %v", err)
	}
	warmRes, err := DecodePRW2(warmRaw, PRW2ModeStatelessST)
	if err != nil {
		b.Fatalf("warm DecodePRW2 failed: %v", err)
	}
	if warmRes.InvalidSeries != 0 {
		b.Fatalf("warm DecodePRW2 InvalidSeries = %d, want 0 (%s)", warmRes.InvalidSeries, warmRes.FirstInvalidReason)
	}
	warmRes.Batch.SessionID = "bench-prw2"
	warmRes.Batch.ReceivedAt = now
	warmRec, err := pipe.Process(ctx, warmRes.Batch)
	if err != nil {
		b.Fatalf("warm pipe.Process failed: %v", err)
	}
	if warmRec.SamplesRecorded != uint64(samplesPerBatch) {
		b.Fatalf("warm SamplesRecorded = %d, want %d", warmRec.SamplesRecorded, samplesPerBatch)
	}

	b.ReportAllocs()
	b.ResetTimer()
	var totalSamples uint64
	for b.Loop() {
		decodedLen, err := snappy.DecodedLen(compressed)
		if err != nil {
			b.Fatalf("snappy.DecodedLen failed: %v", err)
		}
		raw := make([]byte, decodedLen)
		raw, err = snappy.Decode(raw, compressed)
		if err != nil {
			b.Fatalf("snappy.Decode failed: %v", err)
		}
		res, err := DecodePRW2(raw, PRW2ModeStatelessST)
		if err != nil {
			b.Fatalf("DecodePRW2 failed: %v", err)
		}
		if res.InvalidSeries != 0 {
			b.Fatalf("DecodePRW2 InvalidSeries = %d, want 0 (%s)", res.InvalidSeries, res.FirstInvalidReason)
		}
		res.Batch.SessionID = "bench-prw2"
		res.Batch.ReceivedAt = now
		recRes, err := pipe.Process(ctx, res.Batch)
		if err != nil {
			b.Fatalf("pipe.Process failed: %v", err)
		}
		if recRes.SamplesRecorded != uint64(samplesPerBatch) {
			b.Fatalf("SamplesRecorded = %d, want %d", recRes.SamplesRecorded, samplesPerBatch)
		}
		totalSamples += recRes.SamplesRecorded
	}
	b.StopTimer()

	elapsed := b.Elapsed()
	if totalSamples == 0 || elapsed <= 0 {
		b.Fatalf("invalid benchmark measurement: totalSamples=%d elapsed=%v", totalSamples, elapsed)
	}
	b.ReportMetric(float64(totalSamples)/elapsed.Seconds(), "samples/s")
}
