// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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

// runIndexedScan scans like runScan, through the spool's block index.
func runIndexedScan(t *testing.T, fx scanFixture, oi int, cm *compiledMatcherSet, mint, maxt int64, includeObs bool) (enc []byte, held int64, release func(), err error) {
	t.Helper()
	pool := limit.NewBytePool(1 << 30)
	series, rel, err := scanSpoolFiltered(context.Background(), scanSpoolOptions{
		Root:            fx.root,
		RelPath:         fx.relPath,
		PublishedOffset: fx.offsets[oi],
		Mem:             pool,
		Index:           fx.spool.index,
		DecodedOffset:   fx.decoded[oi],
	}, cm, mint, maxt, includeObs)
	if err != nil {
		return nil, pool.GlobalUsed(), nil, err
	}
	enc = encodeScanResult(series)
	held = pool.GlobalUsed()
	return enc, held, func() {
		rel()
		if u := pool.GlobalUsed(); u != 0 {
			t.Errorf("indexed scan pool not released: %d", u)
		}
	}, nil
}

// An indexed scan returns byte-identical series, observations, histograms
// and exemplars, and holds the same retained BytePool bytes, as a full scan,
// for every matcher shape, window and published offset of the edge-case
// fixture; and for the selective shapes it decodes less of the spool.
func TestSpoolIndexScanMatchesFullScan(t *testing.T) {
	fx := writeScanFixtureSpool(t, 300)
	if len(fx.spool.index.blocks) < 2 {
		t.Fatalf("fixture spool has %d chunk marks, want several", len(fx.spool.index.blocks))
	}

	set := func(metric string, ms ...Matcher) *compiledMatcherSet { return mustCompileMatcherSet(t, metric, ms...) }
	m := func(typ MatchType, name, val string) Matcher { return mustMatcher(t, typ, name, val) }
	cases := []struct {
		name      string
		cm        *compiledMatcherSet
		selective bool
	}{
		{"nil", nil, false},
		{"exact_metric", set("float_edge_metric"), true},
		{"exact_metric_label", set("hist_int_metric", m(MatchEqual, "job", "api")), true},
		{"name_regex", set("", m(MatchRegexp, "__name__", "hist_.*|mixed_tie_metric")), true},
		{"label_eq", set("", m(MatchEqual, "job", "api")), false},
		{"label_only_some_carry", set("", m(MatchRegexp, "utf8", "caf.*")), true},
		{"label_neq", set("", m(MatchNotEqual, "Zone", "us-east")), false},
		{"name_not_regex", set("", m(MatchNotRegexp, "__name__", "filler_.*")), true},
		{"name_not_regex_most", set("", m(MatchNotRegexp, "__name__", "float_edge_metric")), false},
		{"selective_filler", set("filler_metric_07", m(MatchRegexp, "instance", "host-0004.*")), true},
		{"exemplar_only", set("exemplar_only_metric"), true},
		{"impossible", set("float_edge_metric", m(MatchEqual, "__name__", "hist_int_metric")), false},
		{"absent_metric", set("does_not_exist"), true},
		{"absent_label", set("", m(MatchEqual, "no_such_label", "x")), true},
	}
	windows := [][2]int64{
		{math.MinInt64, math.MaxInt64},
		{1500, 2600},
		{fx.receivedMs, fx.receivedMs},
		{0, 999},
	}

	var (
		decodedMu sync.Mutex
		decoded   int64
	)
	hook := func(r *os.Root, _ string, n int64) {
		if r == fx.root {
			decodedMu.Lock()
			decoded += n
			decodedMu.Unlock()
		}
	}
	spoolScanDecodeHook.Store(&hook)
	t.Cleanup(func() { spoolScanDecodeHook.Store(nil) })
	takeDecoded := func() int64 {
		decodedMu.Lock()
		defer decodedMu.Unlock()
		n := decoded
		decoded = 0
		return n
	}

	sawResult := false
	for _, tc := range cases {
		for _, w := range windows {
			for _, includeObs := range []bool{true, false} {
				for oi := range fx.offsets {
					name := fmt.Sprintf("%s/w=%d..%d/obs=%t/off=%d", tc.name, w[0], w[1], includeObs, oi)
					takeDecoded()
					wantEnc, wantHeld, _, wantRel, wantErr := runScan(t, scanSpoolFiltered, fx.root, fx.relPath, fx.offsets[oi], tc.cm, w[0], w[1], includeObs)
					fullDecoded := takeDecoded()
					gotEnc, gotHeld, gotRel, gotErr := runIndexedScan(t, fx, oi, tc.cm, w[0], w[1], includeObs)
					idxDecoded := takeDecoded()
					if wantErr != nil || gotErr != nil {
						t.Fatalf("%s: unexpected error: full=%v indexed=%v", name, wantErr, gotErr)
					}
					if !bytes.Equal(gotEnc, wantEnc) {
						t.Fatalf("%s: indexed result differs from full scan\n--- full ---\n%s\n--- indexed ---\n%s", name, wantEnc, gotEnc)
					}
					if gotHeld != wantHeld {
						t.Fatalf("%s: retained BytePool bytes = %d, full scan = %d", name, gotHeld, wantHeld)
					}
					wantRel()
					gotRel()
					sawResult = sawResult || !bytes.Equal(gotEnc, []byte("series nil=true n=0\n"))
					if tc.selective && idxDecoded*4 > fullDecoded {
						t.Fatalf("%s: indexed scan decoded %d bytes, full scan %d; want at most a quarter", name, idxDecoded, fullDecoded)
					}
					if !tc.selective && idxDecoded != fullDecoded && tc.cm != nil && !tc.cm.impossible {
						t.Fatalf("%s: unselective indexed scan decoded %d bytes, full scan %d; want the same full scan", name, idxDecoded, fullDecoded)
					}
				}
			}
		}
	}
	if !sawResult {
		t.Fatal("differential test is vacuous: every scan was empty")
	}
}

// A run that continues across batches is merged in the index, and a query
// pinned to the earlier batch's published offset reads only that batch's
// part of it.
func TestSpoolIndexMergedRunCutAtSnapshotOffset(t *testing.T) {
	root := openTestRoot(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	sp, err := newActiveSpool(activeSpoolOptions{Root: root, RelPath: "spool-merge.s2", SegmentSeq: 1, CreatedAt: base})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}
	t.Cleanup(func() { _ = sp.closeForSeal() })
	write := func(ts int64) {
		batch := []spoolSeriesWrite{
			{Labels: makeCanonicalLabels("__name__", "zz_merge", "i", "1"), Floats: []pipeline.FloatSample{{TimestampMs: ts, Value: float64(ts)}}},
		}
		if ts == 1000 {
			// The first batch ends with zz_merge after many other series
			// (so the index, not a full scan, serves the query); the second
			// holds only zz_merge, continuing the first batch's last run.
			for i := range 300 {
				batch = append(batch, spoolSeriesWrite{
					Labels: makeCanonicalLabels("__name__", "aa_other", "i", fmt.Sprintf("%03d", i)),
					Floats: []pipeline.FloatSample{{TimestampMs: ts, Value: 1}},
				})
			}
		}
		if _, err := sp.appendBatch(batch, spoolAppendOptions{ReceivedAt: base}); err != nil {
			t.Fatalf("appendBatch: %v", err)
		}
	}
	write(1000)
	off1, dec1 := sp.publishedOffsetBytes(), sp.decodedPublished.Load()
	write(2000)
	if runs := sp.index.metrics["zz_merge"].runs; len(runs) != 1 || int64(runs[0].end) != sp.decodedPublished.Load() {
		t.Fatalf("zz_merge runs = %+v, want one run merged to the end of the spool", runs)
	}
	fx := scanFixture{root: root, relPath: sp.relPath, offsets: []int64{off1}, decoded: []int64{dec1}, spool: sp}
	cm := mustCompileMatcherSet(t, "zz_merge")
	plan, ok, err := sp.index.plan(cm, dec1, &poolReservation{})
	if err != nil || !ok || len(plan.runs) != 1 || int64(plan.runs[0].end) != dec1 {
		t.Fatalf("plan at the first offset = (%+v, ok %t, err %v), want one run cut at %d", plan.runs, ok, err, dec1)
	}
	wantEnc, _, _, wantRel, wantErr := runScan(t, scanSpoolFiltered, root, sp.relPath, off1, cm, math.MinInt64, math.MaxInt64, true)
	gotEnc, _, gotRel, gotErr := runIndexedScan(t, fx, 0, cm, math.MinInt64, math.MaxInt64, true)
	if wantErr != nil || gotErr != nil {
		t.Fatalf("scan errors: full=%v indexed=%v", wantErr, gotErr)
	}
	defer wantRel()
	defer gotRel()
	if !bytes.Equal(gotEnc, wantEnc) {
		t.Fatalf("indexed scan at the first offset differs\n--- full ---\n%s\n--- indexed ---\n%s", wantEnc, gotEnc)
	}
	if bytes.Contains(gotEnc, []byte("ts=2000")) {
		t.Fatalf("indexed scan at the first offset returned the second batch's sample:\n%s", gotEnc)
	}
}

// Frames larger than one s2 block (a series definition carrying 20 labels
// of 4 KiB) span several chunks; indexed scans still match full scans, and
// the series beside them stay seekable.
func TestSpoolIndexOversizedFrames(t *testing.T) {
	root := openTestRoot(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	sp, err := newActiveSpool(activeSpoolOptions{Root: root, RelPath: "spool-big.s2", SegmentSeq: 1, CreatedAt: base})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}
	t.Cleanup(func() { _ = sp.closeForSeal() })
	big := []string{"__name__", "big_labels_metric"}
	for i := range 20 {
		big = append(big, fmt.Sprintf("l%02d", i), strings.Repeat(string(rune('a'+i)), 4000))
	}
	for b := range 3 {
		var batch []spoolSeriesWrite
		for i := range 200 {
			batch = append(batch, spoolSeriesWrite{
				Labels: makeCanonicalLabels("__name__", fmt.Sprintf("small_%02d", i%7), "i", fmt.Sprintf("%03d", i)),
				Floats: []pipeline.FloatSample{{TimestampMs: int64(1000 * (b + 1)), Value: float64(i)}},
			})
			if i == 100 {
				ls := append([]string(nil), big...)
				ls = append(ls, "copy", fmt.Sprintf("%d", b))
				batch = append(batch, spoolSeriesWrite{
					Labels: makeCanonicalLabels(ls...),
					Floats: []pipeline.FloatSample{{TimestampMs: int64(1000 * (b + 1)), Value: -1}},
				})
			}
		}
		if _, err := sp.appendBatch(batch, spoolAppendOptions{ReceivedAt: base}); err != nil {
			t.Fatalf("appendBatch %d: %v", b, err)
		}
	}
	fx := scanFixture{root: root, relPath: sp.relPath, offsets: []int64{sp.publishedOffsetBytes()}, decoded: []int64{sp.decodedPublished.Load()}, spool: sp}
	for _, metric := range []string{"big_labels_metric", "small_00", "small_06"} {
		cm := mustCompileMatcherSet(t, metric)
		wantEnc, _, _, wantRel, wantErr := runScan(t, scanSpoolFiltered, root, sp.relPath, fx.offsets[0], cm, math.MinInt64, math.MaxInt64, true)
		gotEnc, _, gotRel, gotErr := runIndexedScan(t, fx, 0, cm, math.MinInt64, math.MaxInt64, true)
		if wantErr != nil || gotErr != nil {
			t.Fatalf("%s: scan errors: full=%v indexed=%v", metric, wantErr, gotErr)
		}
		if !bytes.Equal(gotEnc, wantEnc) {
			t.Fatalf("%s: indexed scan differs from full scan", metric)
		}
		if bytes.Equal(gotEnc, []byte("series nil=true n=0\n")) {
			t.Fatalf("%s: scan found nothing", metric)
		}
		wantRel()
		gotRel()
	}
}

// An index that outgrows its cap is dropped: queries scan the spool whole
// and still return the same result, and the spool no longer counts the
// index in its RAM estimate.
func TestSpoolIndexDroppedPastCapFallsBackToFullScan(t *testing.T) {
	root := openTestRoot(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	sp, err := newActiveSpool(activeSpoolOptions{Root: root, RelPath: "spool-capped.s2", SegmentSeq: 1, CreatedAt: base, IndexMaxBytes: 2048})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}
	t.Cleanup(func() { _ = sp.closeForSeal() })
	var batch []spoolSeriesWrite
	for i := range 100 {
		batch = append(batch, spoolSeriesWrite{
			Labels: makeCanonicalLabels("__name__", fmt.Sprintf("capped_%03d", i), "i", "x"),
			Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: float64(i)}},
		})
	}
	if _, err := sp.appendBatch(batch, spoolAppendOptions{ReceivedAt: base}); err != nil {
		t.Fatalf("appendBatch: %v", err)
	}
	if !sp.index.dropped || sp.index.ramBytes() != 0 {
		t.Fatalf("index dropped=%t ram=%d, want dropped with 0 bytes", sp.index.dropped, sp.index.ramBytes())
	}
	cm := mustCompileMatcherSet(t, "capped_042")
	if _, ok, err := sp.index.plan(cm, sp.decodedPublished.Load(), &poolReservation{}); ok || err != nil {
		t.Fatalf("plan on a dropped index = (ok %t, err %v), want a full scan", ok, err)
	}
	fx := scanFixture{root: root, relPath: sp.relPath, offsets: []int64{sp.publishedOffsetBytes()}, decoded: []int64{sp.decodedPublished.Load()}, spool: sp}
	wantEnc, _, _, wantRel, _ := runScan(t, scanSpoolFiltered, root, sp.relPath, fx.offsets[0], cm, math.MinInt64, math.MaxInt64, true)
	gotEnc, _, gotRel, err := runIndexedScan(t, fx, 0, cm, math.MinInt64, math.MaxInt64, true)
	if err != nil || !bytes.Equal(gotEnc, wantEnc) || !bytes.Contains(gotEnc, []byte("capped_042")) {
		t.Fatalf("scan over a dropped index: err %v\n%s\nwant\n%s", err, gotEnc, wantEnc)
	}
	wantRel()
	gotRel()
}

// Readers that pin a (published, decoded) pair as Store.Snapshot does get
// the same result through the index as a full scan while the writer keeps
// appending, merging runs and adding chunk marks (run with -race).
func TestSpoolIndexConcurrentWriteAndIndexedScan(t *testing.T) {
	root := openTestRoot(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	sp, err := newActiveSpool(activeSpoolOptions{Root: root, RelPath: "spool-race.s2", SegmentSeq: 1, CreatedAt: base})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}
	t.Cleanup(func() { _ = sp.closeForSeal() })

	var (
		pinMu sync.RWMutex // stands in for Store.metaMu
		done  atomic.Bool
		wg    sync.WaitGroup
		errCh = make(chan error, 4)
		scans atomic.Int64
	)
	for r := range 3 {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			metric := fmt.Sprintf("race_%d", r)
			for !done.Load() {
				pinMu.RLock()
				off, dec := sp.publishedOffsetBytes(), sp.decodedPublished.Load()
				pinMu.RUnlock()
				if off == 0 {
					continue
				}
				fx := scanFixture{root: root, relPath: sp.relPath, offsets: []int64{off}, decoded: []int64{dec}, spool: sp}
				cm, _ := compileMatcherSet(metric, nil)
				full, rel, err := scanSpoolFiltered(context.Background(), scanSpoolOptions{Root: root, RelPath: sp.relPath, PublishedOffset: off}, &cm, math.MinInt64, math.MaxInt64, true)
				if err != nil {
					errCh <- err
					return
				}
				want := encodeScanResult(full)
				rel()
				pool := limit.NewBytePool(1 << 30)
				got, rel2, err := scanSpoolFiltered(context.Background(), scanSpoolOptions{
					Root: root, RelPath: fx.relPath, PublishedOffset: off, Mem: pool, Index: sp.index, DecodedOffset: dec,
				}, &cm, math.MinInt64, math.MaxInt64, true)
				if err != nil {
					errCh <- err
					return
				}
				if enc := encodeScanResult(got); !bytes.Equal(enc, want) {
					errCh <- fmt.Errorf("reader %d at offset %d: indexed result differs from full scan", r, off)
					rel2()
					return
				}
				rel2()
				scans.Add(1)
			}
		}(r)
	}
	for b := range 60 {
		var batch []spoolSeriesWrite
		for i := range 400 {
			batch = append(batch, spoolSeriesWrite{
				Labels: makeCanonicalLabels("__name__", fmt.Sprintf("race_%d", (i+b)%5), "i", fmt.Sprintf("%03d", i)),
				Floats: []pipeline.FloatSample{{TimestampMs: int64(1000 + b), Value: float64(i)}},
			})
		}
		pinMu.Lock()
		_, err := sp.appendBatch(batch, spoolAppendOptions{ReceivedAt: base})
		pinMu.Unlock()
		if err != nil {
			t.Fatalf("appendBatch %d: %v", b, err)
		}
	}
	done.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if scans.Load() == 0 {
		t.Fatal("no concurrent indexed scans ran")
	}
}

// Grouping a batch by metric changes the spool's frame order but not what a
// seal writes: the same series written in two different orders, through the
// range-partitioned seal path with a skewed metric, seal to identical bytes.
func TestSealOutputIndependentOfBatchOrder(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var writes []spoolSeriesWrite
	for i := range 9200 {
		metric := "skewed_total"
		if i%3 == 0 {
			metric = fmt.Sprintf("small_%02d", i%40)
		}
		sw := spoolSeriesWrite{
			Labels: makeCanonicalLabels("__name__", metric, "path", fmt.Sprintf("/v/%05d", (i*4099)%9200), "Zone", fmt.Sprintf("z%d", i%4)),
			Floats: []pipeline.FloatSample{{TimestampMs: 1000, Value: float64(i)}, {TimestampMs: 2000, Value: -float64(i)}},
		}
		if i%97 == 0 {
			sw.Exemplars = []spoolExemplarInput{{TimestampMs: 1500, Value: 1, Labels: makeCanonicalLabels("trace_id", fmt.Sprintf("t%d", i))}}
		}
		writes = append(writes, sw)
	}
	seal := func(order []spoolSeriesWrite) []byte {
		root := openTestRoot(t)
		sp, err := newActiveSpool(activeSpoolOptions{Root: root, RelPath: "spool-order.s2", SegmentSeq: 7, CreatedAt: base})
		if err != nil {
			t.Fatalf("newActiveSpool: %v", err)
		}
		for start := 0; start < len(order); start += 1000 {
			if _, err := sp.appendBatch(order[start:min(start+1000, len(order))], spoolAppendOptions{ReceivedAt: base}); err != nil {
				t.Fatalf("appendBatch: %v", err)
			}
		}
		if err := sp.closeForSeal(); err != nil {
			t.Fatalf("closeForSeal: %v", err)
		}
		metas, err := sealSpool(context.Background(), sealOptions{
			Root:            root,
			SpoolRelPath:    sp.relPath,
			PublishedOffset: sp.publishedOffsetBytes(),
			SegmentSeq:      sp.segmentSeq,
			IngestEpochID:   sp.ingestEpochID,
			MetricCounts:    sp.metricCounts,
		})
		if err != nil || len(metas) != 1 {
			t.Fatalf("sealSpool: %d segments, err %v", len(metas), err)
		}
		f, err := root.Open(metas[0].RelPath)
		if err != nil {
			t.Fatalf("open segment: %v", err)
		}
		defer func() { _ = f.Close() }()
		b, err := io.ReadAll(f)
		if err != nil {
			t.Fatalf("read segment: %v", err)
		}
		return b
	}
	reversed := slices.Clone(writes)
	slices.Reverse(reversed)
	a, b := seal(writes), seal(reversed)
	if !bytes.Equal(a, b) {
		t.Fatalf("seal output depends on batch order: %d and %d bytes differ", len(a), len(b))
	}
}
