// SPDX-License-Identifier: Apache-2.0

package query

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

func TestHistorySeriesAfterNonMutatingRulesFitPool(t *testing.T) {
	const seriesCount, poolBytes = 35_000, 32 << 20
	eng, req := sealedHistorySeriesFixture(t, seriesCount, poolBytes)
	req.Page = intPtr(2)

	for _, mode := range []string{RuleModeBefore, RuleModeAfter} {
		req.RuleMode = mode
		res, err := eng.HistorySeries(t.Context(), req)
		if used := eng.mem.GlobalUsed(); used != 0 {
			t.Errorf("%s rules leaked %d bytes from the query pool", mode, used)
		}
		if err != nil {
			t.Fatalf("%s rules history series under a 32 MiB pool: %v", mode, err)
		}
		wantTotal := seriesCount
		if mode == RuleModeAfter {
			wantTotal-- // The last series is dropped.
		}
		if res.Total != wantTotal || res.CollapsedSeriesCount != 0 || len(res.Items) != 50 {
			t.Fatalf("%s rules: total=%d collapsed=%d items=%d, want %d/0/50", mode, res.Total, res.CollapsedSeriesCount, len(res.Items), wantTotal)
		}
		for i, item := range res.Items {
			want := 50 + i
			if item.Labels["instance"] != fmt.Sprintf("i-%05d", want) || item.RuleOutcome != "kept" ||
				item.LatestValue == nil || float64(*item.LatestValue) != float64(want) {
				t.Errorf("%s rules page item %d = %+v, want kept instance i-%05d with value %d", mode, i, item, want, want)
			}
		}
	}
}

func TestHistorySeriesAfterNonMutatingRulesPagination(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	_, store := newTestHistoryStore(t, now)
	stamp := now.Add(-time.Minute).UnixMilli()

	// An uppercase label sorts before __name__, but rows still sort by metric first.
	for _, row := range []struct{ metric, instance, state string }{
		{"z_gauge", "a", "keep"},
		{"a_gauge", "e", "keep"},
		{"a_gauge", "c", "drop"},
		{"a_gauge", "d", "hidden"},
		{"a_gauge", "b", "keep"},
		{"a_gauge", "a", "drop"},
		{"b_dropped", "a", "keep"},
	} {
		recordFloatSeries(store, now, []pipeline.LabelPair{
			{Name: "Instance", Value: row.instance},
			{Name: "__name__", Value: row.metric},
			{Name: "state", Value: row.state},
		}, []pipeline.FloatSample{{TimestampMs: stamp, Value: 3}})
	}
	compiled := mustCompileRules(t, rules.RuleSet{Rules: []rules.Rule{
		{Kind: rules.KindDropMetric, Enabled: true, Metric: "b_dropped", MatchType: rules.MatchExact},
		{Kind: rules.KindKeepSeries, Enabled: true, Label: "state", Regex: "keep|hidden"},
	}})
	eng := NewEngine(nil)
	t.Cleanup(func() { _ = eng.Close() })
	req := HistorySeriesRequest{
		Store: store, EndMs: i64Ptr(now.UnixMilli()), CompiledRules: compiled,
		RulesRevision: 7, RuleMode: RuleModeAfter, Limit: intPtr(2),
		Matchers:  []string{`state!="hidden"`},
		HasSeries: func(ls []pipeline.LabelPair) bool { return ls[0].Value == "e" },
	}
	value := JSONFloat(3)
	wantItem := func(metric, instance string, active bool) HistorySeriesItem {
		return HistorySeriesItem{
			Labels:            map[string]string{"__name__": metric, "Instance": instance, "state": "keep"},
			RuleOutcome:       "kept",
			ActiveInCatalogue: active,
			LastTimestampMs:   stamp,
			LatestValue:       &value,
		}
	}
	for i, items := range [][]HistorySeriesItem{
		{wantItem("a_gauge", "b", false), wantItem("a_gauge", "e", true)},
		{wantItem("z_gauge", "a", false)},
		{},
	} {
		page := i + 1
		req.Page = &page
		got, err := eng.HistorySeries(t.Context(), req)
		want := HistorySeriesResult{Total: 3, Page: page, Limit: 2, RulesRevision: 7, Items: items}
		if err != nil || !reflect.DeepEqual(got, &want) {
			t.Fatalf("page %d: got %+v, err=%v, want %+v", page, got, err, &want)
		}
	}
}

func BenchmarkHistorySeriesSealed20k(b *testing.B) {
	eng, req := sealedHistorySeriesFixture(b, 20_000, 32<<20)
	for _, tc := range []struct{ name, mode string }{
		{"before", RuleModeBefore},
		{"after_drop_only", RuleModeAfter},
	} {
		b.Run(tc.name, func(b *testing.B) {
			req.RuleMode = tc.mode
			b.ReportAllocs()
			for b.Loop() {
				if _, err := eng.HistorySeries(b.Context(), req); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func sealedHistorySeriesFixture(tb testing.TB, seriesCount int, poolBytes int64) (*Engine, HistorySeriesRequest) {
	tb.Helper()
	const metric = "many_series_gauge"
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	cfg := config.Defaults()
	cfg.DataDir = tb.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.MaxSeriesGlobal = 100_000
	mgr, err := history.NewManager(history.ManagerOptions{Config: cfg, Now: func() time.Time { return now }})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = mgr.Close() })
	store, err := mgr.Open()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(store.Close)

	stamp := now.Add(-time.Minute).UnixMilli()
	batch := &pipeline.Batch{
		Protocol: pipeline.ProtocolPRW2, ReceivedAt: now,
		Series: make([]pipeline.SeriesRecord, 0, seriesCount), FloatSamples: make([]pipeline.FloatSample, 0, seriesCount),
	}
	// A longer label value makes retaining all rows exceed the test's pool,
	// without fitting the regression to internal per-row byte estimates.
	group := strings.Repeat("x", 256)
	for i := range seriesCount {
		state := "keep"
		if i == seriesCount-1 {
			state = "drop"
		}
		batch.Series = append(batch.Series, pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: metric},
				{Name: "group", Value: group},
				{Name: "instance", Value: fmt.Sprintf("i-%05d", i)},
				{Name: "state", Value: state},
			},
			SampleCount: 1, SamplesOff: uint32(len(batch.FloatSamples)), SamplesLen: 1,
		})
		batch.FloatSamples = append(batch.FloatSamples, pipeline.FloatSample{TimestampMs: stamp, Value: float64(i)})
	}
	ctx := context.Background()
	store.Record(ctx, pipeline.EvaluatedBatch{Input: batch}, pipeline.ForwardResult{Accepted: true}, nil)
	if err := store.ForceSeal(ctx); err != nil {
		tb.Fatalf("ForceSeal: %v", err)
	}

	rs := rules.RuleSet{SchemaVersion: rules.SchemaVersion, Rules: []rules.Rule{
		{Kind: rules.KindDropSeries, Enabled: true, Label: "state", Regex: "drop"},
	}}
	if err := rules.EnsureIDs(&rs); err != nil {
		tb.Fatal(err)
	}
	compiled, err := rules.Compile(rs)
	if err != nil {
		tb.Fatal(err)
	}
	eng := NewEngine(nil)
	eng.mem = limit.NewBytePool(poolBytes)
	tb.Cleanup(func() { _ = eng.Close() })
	return eng, HistorySeriesRequest{
		Store: store, Metric: metric, EndMs: i64Ptr(now.UnixMilli()), Limit: intPtr(50), CompiledRules: compiled,
	}
}
