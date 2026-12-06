// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// leakCanaryLabelName and leakCanaryLabelValue are injected into edge-case
	// soak series so stderr and /metrics leakage checks are non-tautological.
	leakCanaryLabelName  = "soak_leak_canary"
	leakCanaryLabelValue = "cardiscope-canary-7f3a9c2e"

	// loaderBatchSize keeps each PRW 2.0 request well within cardiscope's
	// per-request series (20k), histogram bucket (200k), and custom-values (50k) caps.
	loaderBatchSize = 1000
)

var customHistogramBounds = []float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
}

// edgeSessionPlan defines the exact Go edge-case series counts for one soak session.
type edgeSessionPlan struct {
	SessionID         string
	IngestToken       string
	TotalTarget       int
	SynthkitTarget    int
	ExpHistSeries     int // 15% of TotalTarget (native exponential histograms, 20 buckets, schema 3 + transitions)
	CustomHistSeries  int // 5% of TotalTarget (custom-bucket -53 histograms)
	ChurnSeriesPerMin int // 1% of TotalTarget (StaleNaN + ephemeral pod churn/min)
	OOOSeriesPerTick  int // 1% of TotalTarget (late OOO samples 5-25m late)
	QueryAnchorSeries int // fixed counters/gauges/drop-candidates for deterministic PromQL + rules
}

func buildSessionPlan(sessionID, ingestToken string, totalTarget int) edgeSessionPlan {
	expHist := totalTarget * 15 / 100
	customHist := totalTarget * 5 / 100
	churn := max(1, totalTarget/100)
	ooo := max(1, totalTarget/100)
	// Query anchor cohort: 40 request/error counter pairs + 20 noisy gauges + 40 drop candidates = 140 series.
	anchors := min(140, max(20, totalTarget/20))
	if totalTarget >= 2000 {
		anchors = 140
	}
	// Reserve room for edge-case series so global total matches TotalTarget (~80% synthkit, ~20% edge loader).
	synthTarget := max(0, totalTarget-expHist-customHist-churn-ooo-anchors)
	return edgeSessionPlan{
		SessionID:         sessionID,
		IngestToken:       ingestToken,
		TotalTarget:       totalTarget,
		SynthkitTarget:    synthTarget,
		ExpHistSeries:     expHist,
		CustomHistSeries:  customHist,
		ChurnSeriesPerMin: churn,
		OOOSeriesPerTick:  ooo,
		QueryAnchorSeries: anchors,
	}
}

type loaderStats struct {
	writes2xx       atomic.Uint64
	writes4xx       atomic.Uint64
	writes5xx       atomic.Uint64
	writeErrors     atomic.Uint64
	expHistSent     atomic.Uint64
	customHistSent  atomic.Uint64
	exemplarsSent   atomic.Uint64
	staleNaNSent    atomic.Uint64
	oooSamplesSent  atomic.Uint64
	schemaFlipTicks atomic.Uint64
}

type edgeLoader struct {
	client   *apiClient
	plan     edgeSessionPlan
	interval time.Duration
	stats    *loaderStats
	startMs  int64
}

func newEdgeLoader(client *apiClient, plan edgeSessionPlan, interval time.Duration, stats *loaderStats) *edgeLoader {
	return &edgeLoader{
		client:   client,
		plan:     plan,
		interval: interval,
		stats:    stats,
		startMs:  time.Now().UnixMilli(),
	}
}

func (l *edgeLoader) run(ctx context.Context) {
	ticker := time.NewTicker(l.interval)
	defer ticker.Stop()

	tick := 0
	l.emitTick(ctx, tick, time.Now())
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			tick++
			l.emitTick(ctx, tick, now)
		}
	}
}

func (l *edgeLoader) emitTick(ctx context.Context, tick int, now time.Time) {
	nowMs := now.UnixMilli()
	series := l.buildTickSeries(tick, nowMs)
	l.sendBatched(ctx, series)
}

func (l *edgeLoader) buildTickSeries(tick int, nowMs int64) []prw2Series {
	p := l.plan
	estCap := p.ExpHistSeries + p.CustomHistSeries + p.ChurnSeriesPerMin*2 + p.OOOSeriesPerTick + p.QueryAnchorSeries
	out := make([]prw2Series, 0, estCap)

	// 1. Native exponential histograms (15% of session): 20 buckets, schema 3,
	// with periodic schema/bucket changes (schema 3 -> 2 -> 3 every 8 ticks / 2m).
	schema := int32(3)
	offset := int32(-4)
	if tick > 0 && tick%8 >= 6 {
		schema = 2
		offset = -2
		if l.stats != nil {
			l.stats.schemaFlipTicks.Add(1)
		}
	}
	for i := range p.ExpHistSeries {
		metricName := "soak_native_exp_duration_seconds"
		if m := i % 32; m != 0 {
			metricName = fmt.Sprintf("soak_native_exp_m%02d_duration_seconds", m)
		}
		svc := "svc-" + strconv.Itoa((i/32)%16)
		inst := fmt.Sprintf("198.51.100.%d:8080", (i%250)+1)
		lbls := []labelPair{
			{Name: "__name__", Value: metricName},
			{Name: "job", Value: "soak-edge"},
			{Name: "env", Value: "staging"},
			{Name: "service", Value: svc},
			{Name: "instance", Value: inst},
			{Name: "cluster", Value: "soak-eks-" + p.SessionID},
			{Name: "region", Value: "eu-west-1"},
			{Name: "pod", Value: fmt.Sprintf("exp-pod-%05d", i)},
			{Name: "soak_session", Value: p.SessionID},
			{Name: "soak_cohort", Value: "exp_hist"},
		}
		h := buildExponentialHistogram(nowMs, l.startMs, schema, offset, tick, i)
		s := prw2Series{
			Labels:     lbls,
			Type:       metricTypeHistogram,
			Histograms: []nativeHistSample{h},
		}
		// Attach trace_id exemplars on 50% of edge histograms (= 10% of global 250k series).
		if i%2 == 0 {
			s.Exemplars = []exemplarSample{{
				Labels: []labelPair{
					{Name: "trace_id", Value: fmt.Sprintf("%016x%016x", uint64(tick+1), uint64(i+1))}, // #nosec G115 -- non-negative loop indices
				},
				Value:       0.05 + float64((tick+i)%40)*0.01,
				TimestampMs: nowMs,
			}}
			if l.stats != nil {
				l.stats.exemplarsSent.Add(1)
			}
		}
		out = append(out, s)
		if l.stats != nil {
			l.stats.expHistSent.Add(1)
		}
	}

	// 2. Custom-bucket (-53) histograms (5% of session): 10 custom bounds => 11 buckets.
	for i := range p.CustomHistSeries {
		metricName := "soak_custom_bucket_duration_seconds"
		if m := i % 16; m != 0 {
			metricName = fmt.Sprintf("soak_custom_bucket_m%02d_duration_seconds", m)
		}
		svc := "svc-" + strconv.Itoa((i/16)%16)
		inst := fmt.Sprintf("203.0.113.%d:8080", (i%250)+1)
		lbls := []labelPair{
			{Name: "__name__", Value: metricName},
			{Name: "job", Value: "soak-edge"},
			{Name: "env", Value: "staging"},
			{Name: "service", Value: svc},
			{Name: "instance", Value: inst},
			{Name: "cluster", Value: "soak-eks-" + p.SessionID},
			{Name: "region", Value: "eu-west-1"},
			{Name: "pod", Value: fmt.Sprintf("cb-pod-%05d", i)},
			{Name: "soak_session", Value: p.SessionID},
			{Name: "soak_cohort", Value: "custom_hist"},
		}
		h := buildCustomBucketHistogram(nowMs, l.startMs, tick, i)
		s := prw2Series{
			Labels:     lbls,
			Type:       metricTypeHistogram,
			Histograms: []nativeHistSample{h},
		}
		if i%2 == 0 {
			s.Exemplars = []exemplarSample{{
				Labels: []labelPair{
					{Name: "trace_id", Value: fmt.Sprintf("%016x%016x", uint64(tick+1000), uint64(i+1))}, // #nosec G115 -- non-negative loop indices
				},
				Value:       0.12 + float64((tick+i)%25)*0.02,
				TimestampMs: nowMs,
			}}
			if l.stats != nil {
				l.stats.exemplarsSent.Add(1)
			}
		}
		out = append(out, s)
		if l.stats != nil {
			l.stats.customHistSent.Add(1)
		}
	}

	// 3. 1% StaleNaN + ephemeral pod churn per minute (every 4 ticks at 15s cadence).
	gen := tick / 4
	retirePrev := tick > 0 && tick%4 == 0
	for i := range p.ChurnSeriesPerMin {
		baseLabels := func(g int) []labelPair {
			return []labelPair{
				{Name: "__name__", Value: "soak_ephemeral_pod_cpu_seconds_total"},
				{Name: "job", Value: "soak-churn"},
				{Name: "env", Value: "staging"},
				{Name: "service", Value: "worker-" + strconv.Itoa(i%8)},
				{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:9100", (i%250)+1)},
				{Name: "cluster", Value: "soak-eks-" + p.SessionID},
				{Name: "region", Value: "eu-west-1"},
				{Name: "pod", Value: fmt.Sprintf("ephemeral-g%d-%05d", g, i)},
				{Name: "soak_session", Value: p.SessionID},
				{Name: "soak_cohort", Value: "churn"},
			}
		}
		if retirePrev {
			out = append(out, prw2Series{
				Labels:  baseLabels(gen - 1),
				Type:    metricTypeCounter,
				Samples: []floatSample{{Value: staleNaN(), TimestampMs: nowMs}},
			})
			if l.stats != nil {
				l.stats.staleNaNSent.Add(1)
			}
		}
		out = append(out, prw2Series{
			Labels: baseLabels(gen),
			Type:   metricTypeCounter,
			Samples: []floatSample{{
				Value:       float64((tick%4)+1) * 1.5,
				TimestampMs: nowMs,
			}},
		})
	}

	// 4. 1% late OOO samples (5-25 minutes late, inside cardiscope's 30m OOO window).
	for i := range p.OOOSeriesPerTick {
		// Spread backdate evenly across [5m, 25m] = [300s, 1500s].
		lateSec := 300 + ((tick*37 + i*13) % 1201)
		lateTs := nowMs - int64(lateSec)*1000
		lbls := []labelPair{
			{Name: "__name__", Value: "soak_ooo_events_total"},
			{Name: "job", Value: "soak-ooo"},
			{Name: "env", Value: "staging"},
			{Name: "service", Value: "ingest-" + strconv.Itoa(i%8)},
			{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:9200", (i%250)+1)},
			{Name: "cluster", Value: "soak-eks-" + p.SessionID},
			{Name: "region", Value: "eu-west-1"},
			{Name: "pod", Value: fmt.Sprintf("ooo-pod-%05d", i)},
			{Name: "soak_session", Value: p.SessionID},
			{Name: "soak_cohort", Value: "ooo"},
		}
		// Emit both an in-order current sample and a late OOO sample so the series
		// actively exercises out-of-order merge on sealed/active spools.
		out = append(out, prw2Series{
			Labels: lbls,
			Type:   metricTypeCounter,
			Samples: []floatSample{
				{Value: float64(tick+1) * 5.0, TimestampMs: lateTs},
				{Value: float64(tick+1)*5.0 + 1.0, TimestampMs: nowMs},
			},
		})
		if l.stats != nil {
			l.stats.oooSamplesSent.Add(1)
		}
	}

	// 5. Query anchor counters/gauges/drop-candidates (deterministic PromQL + rule_mode=after).
	anchorPairs := max(4, p.QueryAnchorSeries/4)
	for i := range anchorPairs {
		svc := "api-" + strconv.Itoa(i%4)
		collapseBucket := "b" + strconv.Itoa(i%5)
		common := []labelPair{
			{Name: "job", Value: "soak-anchor"},
			{Name: "env", Value: "staging"},
			{Name: "service", Value: svc},
			{Name: "instance", Value: fmt.Sprintf("198.51.100.%d:8081", (i%40)+1)},
			{Name: "cluster", Value: "soak-eks-" + p.SessionID},
			{Name: "region", Value: "eu-west-1"},
			{Name: "soak_collapse_bucket", Value: collapseBucket},
			{Name: "soak_session", Value: p.SessionID},
			{Name: leakCanaryLabelName, Value: leakCanaryLabelValue},
		}

		reqLabels := append([]labelPair{{Name: "__name__", Value: "soak_requests_total"}}, common...)
		out = append(out, prw2Series{
			Labels: reqLabels,
			Type:   metricTypeCounter,
			Samples: []floatSample{{
				Value:          float64(tick+1) * float64(100+i),
				TimestampMs:    nowMs,
				StartTimestamp: l.startMs,
			}},
		})

		errLabels := append([]labelPair{{Name: "__name__", Value: "soak_errors_total"}}, common...)
		out = append(out, prw2Series{
			Labels: errLabels,
			Type:   metricTypeCounter,
			Samples: []floatSample{{
				Value:          float64(tick+1) * float64(2+(i%3)),
				TimestampMs:    nowMs,
				StartTimestamp: l.startMs,
			}},
		})

		gaugeLabels := append([]labelPair{{Name: "__name__", Value: "soak_noisy_gauge"}}, common...)
		noisyVal := 50.0 + 25.0*math.Sin(float64(tick)*0.7+float64(i)*0.3) + float64((tick*17+i*31)%19)*0.13
		out = append(out, prw2Series{
			Labels:  gaugeLabels,
			Type:    metricTypeGauge,
			Samples: []floatSample{{Value: noisyVal, TimestampMs: nowMs}},
		})

		dropLabels := append([]labelPair{{Name: "__name__", Value: "soak_drop_candidate_total"}}, common...)
		out = append(out, prw2Series{
			Labels:  dropLabels,
			Type:    metricTypeCounter,
			Samples: []floatSample{{Value: float64(tick+1) * 10.0, TimestampMs: nowMs}},
		})
	}

	return out
}

func buildExponentialHistogram(nowMs, startMs int64, schema, offset int32, tick, idx int) nativeHistSample {
	// 20 populated positive buckets; delta-encoded cumulative counts.
	const numBuckets = 20
	deltas := make([]int64, numBuckets)
	deltas[0] = int64(tick + 2)
	for b := 1; b < numBuckets; b++ {
		// Small deterministic delta pattern keeping every bucket count strictly >= 1.
		switch b % 4 {
		case 0:
			deltas[b] = 1
		case 2:
			deltas[b] = -1
		}
	}
	var total uint64
	var running int64
	for _, d := range deltas {
		running += d
		total += uint64(running) // #nosec G115 -- running >= 1 by construction
	}
	zeroCount := uint64(tick + 1) // #nosec G115 -- tick >= 0
	total += zeroCount
	return nativeHistSample{
		TimestampMs:    nowMs,
		StartTimestamp: startMs,
		Schema:         schema,
		ZeroThreshold:  0.001,
		CountInt:       total,
		ZeroCountInt:   zeroCount,
		Sum:            float64(total) * (0.15 + float64(idx%7)*0.02),
		PositiveSpans:  []bucketSpan{{Offset: offset, Length: numBuckets}},
		PositiveDeltas: deltas,
	}
}

func buildCustomBucketHistogram(nowMs, startMs int64, tick, idx int) nativeHistSample {
	// Schema -53 with 10 custom bounds => 11 buckets (0..9 + overflow bucket 10).
	numBuckets := len(customHistogramBounds) + 1
	deltas := make([]int64, numBuckets)
	base := int64(tick + 2)
	deltas[0] = base
	var total uint64
	var running int64
	for b := range numBuckets {
		if b > 0 {
			switch b % 3 {
			case 0:
				deltas[b] = 1
			case 2:
				deltas[b] = -1
			}
		}
		running += deltas[b]
		total += uint64(running) // #nosec G115 -- running >= 1 by construction
	}
	return nativeHistSample{
		TimestampMs:    nowMs,
		StartTimestamp: startMs,
		Schema:         -53,
		CountInt:       total,
		Sum:            float64(total) * (0.25 + float64(idx%5)*0.05),
		PositiveSpans:  []bucketSpan{{Offset: 0, Length: uint32(numBuckets)}}, // #nosec G115 -- small constant 11
		PositiveDeltas: deltas,
		CustomValues:   customHistogramBounds,
	}
}

func (l *edgeLoader) sendBatched(ctx context.Context, series []prw2Series) {
	if len(series) == 0 {
		return
	}
	// Send batches with bounded concurrency (2 workers) so a 20k+ edge cohort
	// completes well inside the 15s scrape cadence.
	type chunk struct {
		items []prw2Series
	}
	ch := make(chan chunk, 4)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range ch {
				if ctx.Err() != nil {
					return
				}
				body := encodePRW2Snappy(c.items)
				var (
					status int
					err    error
				)
				for attempt := range 3 {
					status, err = l.client.writePRW2(ctx, l.plan.SessionID, l.plan.IngestToken, body)
					if err == nil && status == 429 && attempt < 2 {
						select {
						case <-ctx.Done():
							return
						case <-time.After(250 * time.Millisecond):
						}
						continue
					}
					break
				}
				if l.stats != nil {
					if err != nil {
						// Ignore intentional shutdown cancellation; count genuine transport failures.
						if ctx.Err() == nil && !errors.Is(err, context.Canceled) {
							l.stats.writeErrors.Add(1)
						}
					} else if status >= 200 && status < 300 {
						l.stats.writes2xx.Add(1)
					} else if status >= 400 && status < 500 {
						l.stats.writes4xx.Add(1)
					} else if status >= 500 {
						l.stats.writes5xx.Add(1)
					} else {
						l.stats.writeErrors.Add(1)
					}
				}
			}
		}()
	}
	for start := 0; start < len(series); start += loaderBatchSize {
		end := min(len(series), start+loaderBatchSize)
		select {
		case <-ctx.Done():
			close(ch)
			wg.Wait()
			return
		case ch <- chunk{items: series[start:end]}:
		}
	}
	close(ch)
	wg.Wait()
}
