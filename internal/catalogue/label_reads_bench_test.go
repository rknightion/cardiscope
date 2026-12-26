// SPDX-License-Identifier: Apache-2.0

package catalogue

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/pipeline"
)

func BenchmarkLabelReads100k(b *testing.B) {
	now := time.Unix(0, 0)
	cat := New(Options{ActiveWindow: time.Minute})
	defer cat.Close()
	pipe := &pipeline.Pipeline{}
	for start := 0; start < 100_000; start += 1000 {
		batch := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now}
		for i := start; i < start+1000; i++ {
			batch.Series = append(batch.Series, pipeline.SeriesRecord{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "read_bench_total"},
					{Name: "env", Value: "test"},
					{Name: "instance", Value: strconv.Itoa(i)},
					{Name: "region", Value: strconv.Itoa(i % 8)},
				},
				SampleCount:    1,
				MinTimestampMs: 1,
				MaxTimestampMs: 1,
				HasTimestamp:   true,
				HasNonStale:    true,
			})
		}
		if _, err := pipe.ProcessWithRecorder(context.Background(), batch, cat); err != nil {
			b.Fatal(err)
		}
	}
	metric := cat.Metrics(now)[0]
	if metric.ActiveSeries != 100_000 {
		b.Fatalf("captured %d series, want 100000", metric.ActiveSeries)
	}
	label := cat.LabelList(now)[0]
	if label.Name != "instance" || label.DistinctValues != 100_000 {
		b.Fatalf("unexpected high-cardinality label: %+v", label)
	}

	b.Run("MetricDetail", func(b *testing.B) {
		for b.Loop() {
			cat.MetricDetail(metric.MetricID, 20, now)
		}
	})
	b.Run("LabelDetail", func(b *testing.B) {
		for b.Loop() {
			cat.LabelDetail(label.LabelID, 20)
		}
	})
	b.Run("LabelListCold", func(b *testing.B) {
		for b.Loop() {
			cat.labelListValid = false
			cat.LabelList(now)
		}
	})
}
