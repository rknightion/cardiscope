// SPDX-License-Identifier: Apache-2.0

package query

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// TestSpoolQueryFitsPoolShareAtMaxSeries pins the 1M sizing of QueryMemPool
// for the live spool (#110). The pool must hold MaxConcurrentQueries queries
// at once, and at max_series the active spool defines every series of the
// workspace, so one query over that spool must fit in its 1/4 share of the
// pool. The test keeps the ratio at 1/8 scale: max_series/8 series in the
// spool against a pool of QueryMemPoolGlobalBytes/MaxConcurrentQueries/8.
//
// In the 1M soak a spool scan charged 12 B for every series it skipped, so
// three concurrent queries filled the 32 MiB pool and most returned 422.
func TestSpoolQueryFitsPoolShareAtMaxSeries(t *testing.T) {
	t.Parallel()

	const scale = 8
	seriesN := config.MaxMaxSeries / scale
	share := config.QueryMemPoolGlobalBytes / config.MaxConcurrentQueries / scale

	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	ts := now.Add(-time.Minute).UnixMilli()

	// Four series of the queried metric among seriesN in the spool.
	const anchors = 4
	const batchLen = 5_000
	b := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now}
	flush := func() {
		store.Record(context.Background(), pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, nil)
		b = &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now}
	}
	for i := range seriesN {
		name := fmt.Sprintf("filler_metric_%03d", i%500)
		if i < anchors {
			name = "queried_metric"
		}
		b.Series = append(b.Series, pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: name},
				{Name: "instance", Value: fmt.Sprintf("i-%07d", i)},
				{Name: "job", Value: "job-a"},
			},
			SampleCount: 1,
			SamplesOff:  uint32(len(b.FloatSamples)),
			SamplesLen:  1,
		})
		b.FloatSamples = append(b.FloatSamples, pipeline.FloatSample{TimestampMs: ts, Value: float64(i + 1)})
		if len(b.Series) == batchLen {
			flush()
		}
	}
	if len(b.Series) > 0 {
		flush()
	}

	eng := NewEngine(nil)
	defer func() { _ = eng.Close() }()
	eng.mem = limit.NewBytePool(share)

	res, err := eng.InstantQuery(context.Background(), InstantQueryRequest{
		Store: store, Query: "queried_metric", Time: time.UnixMilli(ts),
	})
	if err != nil {
		t.Fatalf("query over a %d-series spool with a %d B pool share: %v", seriesN, share, err)
	}
	if len(res.Vector) != anchors {
		t.Fatalf("got %d series, want %d", len(res.Vector), anchors)
	}
	for i, s := range res.Vector {
		inst := lookupLabelPair(s.Metric, "instance")
		if want := fmt.Sprintf("i-%07d", i); inst != want || s.Float == nil || s.Float.Value != float64(i+1) {
			t.Errorf("series %d = instance %q value %+v, want instance %q value %d", i, inst, s.Float, want, i+1)
		}
	}
	if used := eng.mem.GlobalUsed(); used != 0 {
		t.Errorf("QueryMemPool holds %d B after the query, want 0", used)
	}
}
