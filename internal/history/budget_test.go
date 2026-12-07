// SPDX-License-Identifier: Apache-2.0

//go:build loadbudget

package history

import (
	"context"
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const (
	history1MSeries      = 1_000_000
	history1MChunkSeries = 10_000
	history1MScrape      = 15 * time.Second
	history1MSealHeapCap = 32 << 20
)

// history1MShape spreads 1M series over metrics of mixed size: one skewed
// metric above the 8,192-series split threshold by far, fifty mid-size
// metrics (ten of them native histograms), and many small metrics.
type history1MSeriesDef struct {
	labels    []pipeline.LabelPair
	histogram bool
}

func history1MShape() []history1MSeriesDef {
	defs := make([]history1MSeriesDef, 0, history1MSeries)
	add := func(metric string, n int, hist bool) {
		for i := range n {
			defs = append(defs, history1MSeriesDef{
				labels: []pipeline.LabelPair{
					{Name: "__name__", Value: metric},
					{Name: "instance", Value: fmt.Sprintf("i-%03d", i%250)},
					{Name: "id", Value: fmt.Sprintf("%07d", i)},
				},
				histogram: hist,
			})
		}
	}
	add("h1m_skewed_total", 200_000, false)
	for m := range 50 {
		add(fmt.Sprintf("h1m_mid_%02d", m), 10_000, m < 10)
	}
	small := history1MSeries - len(defs)
	const smallMetrics = 950
	for m := range smallMetrics {
		n := small / smallMetrics
		if m == smallMetrics-1 {
			n = small - n*(smallMetrics-1)
		}
		add(fmt.Sprintf("h1m_small_%03d", m), n, false)
	}
	return defs
}

// buildHistory1MBatches builds one reusable batch per chunk; each scrape
// rewrites its timestamps and values in place.
func buildHistory1MBatches(defs []history1MSeriesDef) []*pipeline.Batch {
	var batches []*pipeline.Batch
	for start := 0; start < len(defs); start += history1MChunkSeries {
		end := min(start+history1MChunkSeries, len(defs))
		b := &pipeline.Batch{Protocol: pipeline.ProtocolPRW2}
		for _, d := range defs[start:end] {
			sr := pipeline.SeriesRecord{Labels: d.labels}
			if d.histogram {
				sr.HistogramCount = 1
				sr.HistogramsOff = uint32(len(b.Histograms))
				sr.HistogramsLen = 1
				b.Histograms = append(b.Histograms, pipeline.HistogramSample{
					Int: newSessionTestIntHist(0, 6, 1, nil),
				})
			} else {
				sr.SampleCount = 1
				sr.SamplesOff = uint32(len(b.FloatSamples))
				sr.SamplesLen = 1
				b.FloatSamples = append(b.FloatSamples, pipeline.FloatSample{})
			}
			b.Series = append(b.Series, sr)
		}
		batches = append(batches, b)
	}
	return batches
}

func stampHistory1MBatch(b *pipeline.Batch, now time.Time, round int) {
	b.ReceivedAt = now
	ts := now.UnixMilli()
	for i := range b.FloatSamples {
		b.FloatSamples[i] = pipeline.FloatSample{TimestampMs: ts, Value: float64(round*7 + i)}
	}
	for i := range b.Histograms {
		b.Histograms[i].TimestampMs = ts
		b.Histograms[i].Int.Count = uint64(6 + round)
		b.Histograms[i].Int.Sum = float64(round + 1)
	}
}

// sealHeapProbe measures HeapInuse growth while one seal runs: the seal hook
// takes a post-GC baseline, then a sampler records the peak until stopped.
// GOGC is held at 1 for the seal so HeapInuse tracks the seal's live working
// set rather than garbage the pacer has not collected yet (at the default
// GOGC=100 the test's own 1M-series batches let the heap double before a GC).
type sealHeapProbe struct {
	prevGC   int
	baseline uint64
	peak     atomic.Uint64
	stop     chan struct{}
	done     chan struct{}
}

func startSealHeapProbe() *sealHeapProbe {
	prevGC := debug.SetGCPercent(1)
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	p := &sealHeapProbe{prevGC: prevGC, baseline: ms.HeapInuse, stop: make(chan struct{}), done: make(chan struct{})}
	p.peak.Store(ms.HeapInuse)
	go func() {
		defer close(p.done)
		tick := time.NewTicker(2 * time.Millisecond)
		defer tick.Stop()
		for {
			var cur runtime.MemStats
			runtime.ReadMemStats(&cur)
			if cur.HeapInuse > p.peak.Load() {
				p.peak.Store(cur.HeapInuse)
			}
			select {
			case <-p.stop:
				return
			case <-tick.C:
			}
		}
	}()
	return p
}

func (p *sealHeapProbe) finish() (growth uint64) {
	close(p.stop)
	<-p.done
	debug.SetGCPercent(p.prevGC)
	if peak := p.peak.Load(); peak > p.baseline {
		return peak - p.baseline
	}
	return 0
}

// TestHistory1M writes 1M mixed series through two spool intervals on an
// injected clock with a 10 GiB disk cap. Each spool rotates on age and seals
// into exactly one L0 segment, and a seal grows HeapInuse by at most 32 MiB.
func TestHistory1M(t *testing.T) {
	// 10s into a 15-minute coalesce epoch, so both seals land in one epoch
	// that stays open (no L1 coalesce runs during the test).
	epochStart := time.UnixMilli(4000 * config.HistoryCoalesceSpan.Milliseconds()).UTC()
	start := epochStart.Add(10 * time.Second)
	var clockNs atomic.Int64
	clockNs.Store(start.UnixNano())

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = 10 << 30
	cfg.HistoryMaxDiskSet = true
	cfg.MaxSeriesGlobal = history1MSeries

	mgr, err := NewManager(ManagerOptions{
		Config: cfg,
		Now:    func() time.Time { return time.Unix(0, clockNs.Load()).UTC() },
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	if got, want := mgr.effectiveSpoolMaxBytes(), int64(256*history1MSeries); got != want {
		t.Fatalf("effectiveSpoolMaxBytes = %d, want %d (256 B * max_series)", got, want)
	}

	type sealStart struct {
		reasons []string
		probe   *sealHeapProbe
	}
	sealStarted := make(chan sealStart, 4)
	var storeRef atomic.Pointer[Store]
	var hookMu sync.Mutex
	mgr.sealHook = func(int, int) {
		hookMu.Lock()
		defer hookMu.Unlock()
		var reasons []string
		if s := storeRef.Load(); s != nil {
			s.metaMu.RLock()
			for _, pe := range s.pendingSpools {
				reasons = append(reasons, pe.reason)
			}
			s.metaMu.RUnlock()
		}
		sealStarted <- sealStart{reasons: reasons, probe: startSealHeapProbe()}
	}

	store, err := mgr.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()
	storeRef.Store(store)

	defs := history1MShape()
	if len(defs) != history1MSeries {
		t.Fatalf("shape has %d series, want %d", len(defs), history1MSeries)
	}
	batches := buildHistory1MBatches(defs)

	segmentCount := func() (total, l0 int) {
		store.metaMu.RLock()
		defer store.metaMu.RUnlock()
		for _, seg := range store.sealedSegments {
			total++
			if seg.level == segmentLevelL0 {
				l0++
			}
		}
		return total, l0
	}
	pendingCount := func() int {
		store.metaMu.RLock()
		defer store.metaMu.RUnlock()
		return len(store.pendingSpools)
	}

	// waitSeal waits for the seal the last Record started, then checks its
	// rotation reason, its single L0 output, and its heap growth.
	seals := 0
	waitSeal := func() {
		t.Helper()
		var st sealStart
		select {
		case st = <-sealStarted:
		case <-time.After(2 * time.Minute):
			t.Fatalf("seal %d never started", seals+1)
		}
		deadline := time.Now().Add(5 * time.Minute)
		for pendingCount() != 0 {
			if time.Now().After(deadline) {
				st.probe.finish()
				t.Fatalf("seal %d did not finish", seals+1)
			}
			time.Sleep(5 * time.Millisecond)
		}
		growth := st.probe.finish()
		seals++
		total, l0 := segmentCount()
		t.Logf("seal %d: reasons=%v heap growth=%.1f MiB segments=%d (L0 %d)",
			seals, st.reasons, float64(growth)/(1<<20), total, l0)
		if len(st.reasons) != 1 || st.reasons[0] != "age" {
			t.Fatalf("seal %d rotation reasons = %v, want [age]", seals, st.reasons)
		}
		if total != seals || l0 != seals {
			t.Fatalf("after seal %d: segments=%d L0=%d, want one L0 per spool (%d)", seals, total, l0, seals)
		}
		if growth > history1MSealHeapCap {
			t.Fatalf("seal %d HeapInuse growth = %d bytes, want <= %d", seals, growth, history1MSealHeapCap)
		}
	}

	ctx := context.Background()
	record := func(b *pipeline.Batch) {
		admitted := make([]bool, len(b.Series))
		for i := range admitted {
			admitted[i] = true
		}
		if dropped := store.Record(ctx, pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, admitted); dropped != 0 {
			t.Fatalf("Record dropped %d observations, want 0", dropped)
		}
	}

	// Scrapes 0..7 fill spool 1; scrape 8 (2m later) rotates it on age;
	// scrapes 8..15 fill spool 2; scrape 16 rotates it.
	spoolInterval := int(config.HistorySpoolInterval / history1MScrape)
	began := time.Now()
	for round := 0; round <= 2*spoolInterval; round++ {
		now := start.Add(time.Duration(round) * history1MScrape)
		clockNs.Store(now.UnixNano())
		for i, b := range batches {
			stampHistory1MBatch(b, now, round)
			record(b)
			if i == 0 && round > 0 && round%spoolInterval == 0 {
				// The first chunk after the interval rotated the spool.
				waitSeal()
				if round == 2*spoolInterval {
					break
				}
			}
		}
	}
	t.Logf("wrote %d series x %d scrapes in %v", history1MSeries, 2*spoolInterval, time.Since(began).Round(time.Millisecond))

	if seals != 2 {
		t.Fatalf("seals = %d, want 2", seals)
	}
	select {
	case st := <-sealStarted:
		st.probe.finish()
		t.Fatalf("unexpected extra seal (reasons %v)", st.reasons)
	default:
	}
}
