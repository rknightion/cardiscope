// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const (
	spoolIdxTestMetric   = "idx_target_total"
	spoolIdxTestCanary   = "idx_canary"
	spoolIdxTestFillers  = 40
	spoolIdxTestPerFill  = 50
	spoolIdxTestTargets  = 3
	spoolIdxTestScrapes  = 4
	spoolIdxTestMaxShare = 20 // a selective scan may decode at most 1/20 of the spool
)

// buildSpoolIdxTestBatch builds one scrape as a single batch that interleaves
// the filler metrics series by series (as a sender that emits per target
// does), with the target metric's few series spread through it.
func buildSpoolIdxTestBatch(now time.Time, round int) *pipeline.Batch {
	b := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now}
	ts := now.UnixMilli()
	add := func(ls []pipeline.LabelPair, v float64) {
		b.Series = append(b.Series, pipeline.SeriesRecord{
			Labels:      ls,
			SampleCount: 1,
			SamplesOff:  uint32(len(b.FloatSamples)), //nolint:gosec // test batch is small
			SamplesLen:  1,
		})
		b.FloatSamples = append(b.FloatSamples, pipeline.FloatSample{TimestampMs: ts, Value: v})
	}
	target := 0
	for s := range spoolIdxTestPerFill {
		for m := range spoolIdxTestFillers {
			add([]pipeline.LabelPair{
				{Name: "__name__", Value: fmt.Sprintf("idx_filler_%02d", m)},
				{Name: "instance", Value: fmt.Sprintf("host-%03d", s)},
				{Name: "job", Value: "node"},
			}, float64(round*1000+s))
		}
		if target < spoolIdxTestTargets && s%(spoolIdxTestPerFill/spoolIdxTestTargets) == 7 {
			add([]pipeline.LabelPair{
				{Name: "__name__", Value: spoolIdxTestMetric},
				{Name: spoolIdxTestCanary, Value: "yes"},
				{Name: "instance", Value: fmt.Sprintf("host-%03d", s)},
				{Name: "job", Value: "node"},
			}, float64(round))
			target++
		}
	}
	return b
}

// A selective history query over the live spool decodes only the spool
// bytes that hold its metric, not the whole spool (#110): by exact name, by
// a name regexp, and by a label only the target metric carries.
func TestSpoolQueryDecodesOnlyTheSelectedMetric(t *testing.T) {
	start := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	now := start
	var nowMu sync.Mutex
	mgr := newWorkspaceTestManager(t, t.TempDir(), func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	})
	defer func() { _ = mgr.Close() }()
	store, err := mgr.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	for round := range spoolIdxTestScrapes {
		ts := start.Add(time.Duration(round) * 15 * time.Second)
		nowMu.Lock()
		now = ts
		nowMu.Unlock()
		b := buildSpoolIdxTestBatch(ts, round)
		admitted := make([]bool, len(b.Series))
		for i := range admitted {
			admitted[i] = true
		}
		if d := store.Record(ctx, pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, admitted); d != 0 {
			t.Fatalf("Record dropped %d, want 0", d)
		}
	}

	store.metaMu.RLock()
	if store.activeSpool == nil || len(store.pendingSpools) != 0 || len(store.sealedSegments) != 0 {
		store.metaMu.RUnlock()
		t.Fatal("want every scrape in the one active spool")
	}
	spoolBytes := store.activeSpool.uncompressedBytes
	root := store.root
	store.metaMu.RUnlock()

	var (
		decodedMu sync.Mutex
		decoded   int64
		scans     int
	)
	hook := func(r *os.Root, _ string, n int64) {
		if r != root {
			return
		}
		decodedMu.Lock()
		decoded += n
		scans++
		decodedMu.Unlock()
	}
	spoolScanDecodeHook.Store(&hook)
	t.Cleanup(func() { spoolScanDecodeHook.Store(nil) })

	cases := []struct {
		name     string
		req      ScanRequest
		selected bool
	}{
		{name: "exact metric", req: ScanRequest{Metric: spoolIdxTestMetric}, selected: true},
		{name: "name regexp", req: ScanRequest{Matchers: []Matcher{mustMatcher(t, MatchRegexp, "__name__", "idx_target_.*")}}, selected: true},
		{name: "label only the target has", req: ScanRequest{Matchers: []Matcher{mustMatcher(t, MatchEqual, spoolIdxTestCanary, "yes")}}, selected: true},
		{name: "every metric", req: ScanRequest{Matchers: []Matcher{mustMatcher(t, MatchEqual, "job", "node")}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snap, err := store.Snapshot(start.UnixMilli(), now.UnixMilli())
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			defer snap.Release()

			decodedMu.Lock()
			decoded, scans = 0, 0
			decodedMu.Unlock()

			tc.req.Mem = limit.NewBytePool(32 << 20)
			targets, others := 0, 0
			err = snap.ScanSeries(ctx, tc.req, func(h SeriesHeader, ref ChunkRef) error {
				if h.Metric != spoolIdxTestMetric {
					others++
					return nil
				}
				targets++
				n := 0
				for _, src := range ref.spoolSources {
					n += len(src.obs)
				}
				if n != spoolIdxTestScrapes {
					t.Errorf("series %v has %d observations, want %d", h.Labels, n, spoolIdxTestScrapes)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("ScanSeries: %v", err)
			}
			if targets != spoolIdxTestTargets {
				t.Fatalf("target series = %d, want %d", targets, spoolIdxTestTargets)
			}

			decodedMu.Lock()
			gotDecoded, gotScans := decoded, scans
			decodedMu.Unlock()
			t.Logf("decoded %d of %d spool bytes in %d scans", gotDecoded, spoolBytes, gotScans)
			if !tc.selected {
				if others != spoolIdxTestFillers*spoolIdxTestPerFill {
					t.Fatalf("other series = %d, want %d", others, spoolIdxTestFillers*spoolIdxTestPerFill)
				}
				return
			}
			if others != 0 {
				t.Fatalf("other series = %d, want 0", others)
			}
			if gotScans != 1 {
				t.Fatalf("spool scans = %d, want 1", gotScans)
			}
			if gotDecoded*spoolIdxTestMaxShare > spoolBytes {
				t.Fatalf("decoded %d of %d spool bytes, want at most 1/%d", gotDecoded, spoolBytes, spoolIdxTestMaxShare)
			}
		})
	}
}
