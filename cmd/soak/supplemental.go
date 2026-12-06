// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type faninConfig struct {
	Image        string
	Duration     time.Duration
	Series       int
	TargetBlocks int
	DiskCapBytes int64
}

// runSupplementalFanin executes Supplemental Check #1 from Testing Strategy #7:
// Pre-populated 96-block fan-in run (100k series) exercising PromQL rate, ratio,
// and non-__name__ queries over 96 sealed .csg blocks in the 512m / 2-CPU container.
//
// Note on L0 vs 24h L1 layout: against an unmodified cardiscope container over HTTP,
// true 24h-span L1 blocks cannot be synthesised inside a 10-minute black-box run
// because (a) internal/history/coalesce.go keys 15m L1 epochs strictly on wall-clock
// time.Now(), (b) ingest caps backdating to HistoryMaxOOOWindow (30m), and (c) startup
// wipes -data-dir unconditionally. Pre-populating 96 L0 .csg segments inside the 30m
// OOO window exercises the identical .csg v1 binary format, 8-FD segmentReader LRU,
// TOC, Tier-1 postings, sub-indexes, and chunk decoders across 96 files; the report
// prints segments, coalesced_l1, and actual timestamp span explicitly.
func runSupplementalFanin(ctx context.Context, cfg faninConfig) error {
	if err := ensureDockerImage(ctx, cfg.Image); err != nil {
		return err
	}
	scratchDir, err := os.MkdirTemp("", "cardiscope-soak-fanin-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(scratchDir) }()

	dataDir := filepath.Join(scratchDir, "data")
	if err := prepareNonRootDir(ctx, dataDir); err != nil {
		return err
	}
	adminToken, err := randomHexToken(24)
	if err != nil {
		return err
	}

	cname := fmt.Sprintf("cardiscope-soak-fanin-%d", time.Now().Unix())
	rc, err := startContainer(ctx, containerOpts{
		Image:      cfg.Image,
		Name:       cname,
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env: []string{
			"GOMEMLIMIT=400MiB",
			"CARDISCOPE_ADMIN_TOKEN=" + adminToken,
		},
		Volumes: []string{dataDir + ":/var/lib/cardiscope"},
		Args: []string{
			"-listen", "0.0.0.0:8080",
			"-data-dir", "/var/lib/cardiscope",
			"-history-retention", "24h",
			"-history-max-disk-bytes", fmt.Sprintf("%d", cfg.DiskCapBytes),
			"-max-sessions", "1",
			"-max-series-per-session", fmt.Sprintf("%d", max(100_000, cfg.Series)),
			"-max-series-global", fmt.Sprintf("%d", max(250_000, cfg.Series)),
			"-default-session-ttl", "24h",
		},
	})
	if err != nil {
		return err
	}
	defer rc.remove()

	client := newAPIClient(rc.baseURL, adminToken)
	readyCtx, readyCancel := context.WithTimeout(ctx, 30*time.Second)
	err = client.waitReady(readyCtx)
	readyCancel()
	if err != nil {
		return err
	}

	created, err := client.createSession(ctx, "fanin", 86400)
	if err != nil {
		return err
	}

	// Pre-populate TargetBlocks sealed .csg blocks across cfg.Series series.
	// Each full scrape carries enough label payload (~700 B/series at 100k, or
	// scaled proportionally for smaller smoke series counts) to exceed 4*effSpoolMax
	// (64 MiB uncompressed), triggering deterministic spool_size rotation into a
	// fresh sealed .csg segment on every scrape.
	// Timestamps advance 15s per block inside [now - 26m, now] (within 30m OOO window).
	fmt.Printf("Pre-populating %d sealed .csg blocks (%d series, L0 container proxy inside 30m OOO window) in %s...\n",
		cfg.TargetBlocks, cfg.Series, cname)
	baseTS := time.Now().Add(-26 * time.Minute).UnixMilli()
	lastTS := baseTS
	var write5xx atomic.Uint64

	seriesTemplates := buildFaninSeriesTemplates(cfg.Series)
	maxAttempts := cfg.TargetBlocks*3 + 10
	for block := range maxAttempts {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		tsMs := baseTS + int64(block)*15_000
		if tsMs > time.Now().UnixMilli() {
			tsMs = time.Now().UnixMilli()
		}
		if tsMs > lastTS {
			lastTS = tsMs
		}
		pushFaninScrape(ctx, client, "fanin", created.IngestToken, seriesTemplates, block, tsMs, &write5xx)

		// Wait briefly for the newly rotated spool to seal without stalling long if
		// multiple scrapes are needed to cross the 64 MiB uncompressed rotation threshold.
		waitDeadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(waitDeadline) {
			sum, _, serr := client.getSummary(ctx, "fanin")
			if serr == nil && sum.History.SegmentCount >= cfg.TargetBlocks {
				break
			}
			if serr == nil && sum.History.SegmentCount >= block+1 {
				break
			}
			time.Sleep(150 * time.Millisecond)
		}

		sum, _, serr := client.getSummary(ctx, "fanin")
		if serr == nil {
			if block%10 == 0 || sum.History.SegmentCount >= cfg.TargetBlocks {
				fmt.Printf("  pre-populate scrape=%d segments=%d captured=%d disk=%.1f MiB\n",
					block, sum.History.SegmentCount, sum.Ingest.CapturedSeries, float64(sum.History.DiskUsedBytes)/mib)
			}
			if sum.History.SegmentCount >= cfg.TargetBlocks {
				break
			}
		}
	}

	preSum, _, err := client.getSummary(ctx, "fanin")
	if err != nil {
		return err
	}
	actualSpan := time.Duration(lastTS-baseTS) * time.Millisecond
	fmt.Printf("Pre-population complete: segments=%d span=%s captured=%d disk=%.1f MiB\n",
		preSum.History.SegmentCount, actualSpan.Round(time.Second), preSum.Ingest.CapturedSeries, float64(preSum.History.DiskUsedBytes)/mib)

	// Run PromQL fan-in query workload over the full populated range for cfg.Duration.
	qCtx, qCancel := context.WithTimeout(ctx, cfg.Duration)
	defer qCancel()

	faninQueries := []string{
		`rate(soak_fanin_m000_requests_total{service="svc-0"}[5m])`,
		`sum(rate(soak_fanin_m000_errors_total{service="svc-0"}[5m])) / sum(rate(soak_fanin_m000_requests_total{service="svc-0"}[5m]))`,
		`count({soak_fanin_group="g0"})`,
	}

	var (
		wg                sync.WaitGroup
		mu                sync.Mutex
		queryClientErrs   int
		nonEmptyQueries   int
		empty200Queries   int
		queryStatusCounts = make(map[int]uint64)
		perQueryDurs      = make([][]time.Duration, len(faninQueries))
		maxMemBytes       int64
		memSource         string
		maxHeapBytes      int64
		maxFDs            int
		fdSource          string
		oomKilled         bool
		containerCrashed  bool
	)

	queryStartTS := time.UnixMilli(baseTS)
	queryEndTS := time.Now()

	for workerID := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			idx := id
			for qCtx.Err() == nil {
				qIdx := idx % len(faninQueries)
				q := faninQueries[qIdx]
				idx++
				res, qerr := client.queryRange(qCtx, "fanin", q, queryStartTS, queryEndTS, "30s", "before", "15s")
				mu.Lock()
				if qerr != nil {
					if qCtx.Err() == nil {
						queryClientErrs++
					}
				} else {
					queryStatusCounts[res.StatusCode]++
					perQueryDurs[qIdx] = append(perQueryDurs[qIdx], res.Duration)
					if res.StatusCode != 200 {
						queryClientErrs++
					} else if res.ResultCount > 0 {
						nonEmptyQueries++
					} else {
						empty200Queries++
					}
				}
				mu.Unlock()
				select {
				case <-qCtx.Done():
					return
				case <-time.After(250 * time.Millisecond):
				}
			}
		}(workerID)
	}

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for qCtx.Err() == nil {
		st, ierr := rc.inspect(ctx)
		if ierr != nil || !st.Running || st.OOMKilled {
			mu.Lock()
			oomKilled = ierr == nil && st.OOMKilled
			containerCrashed = ierr != nil || !st.Running
			mu.Unlock()
			qCancel()
			break
		}
		if ms, merr := rc.sampleMemory(ctx, st.PID); merr == nil {
			peak := max(ms.CurrentBytes, ms.PeakBytes)
			mu.Lock()
			if peak > maxMemBytes {
				maxMemBytes = peak
				memSource = ms.Source
			}
			mu.Unlock()
		}
		if fds, src, ferr := sampleOpenFDs(ctx, st.PID); ferr == nil {
			mu.Lock()
			if fds > maxFDs {
				maxFDs = fds
				fdSource = src
			}
			mu.Unlock()
		}
		if snap, merr := client.scrapeMetrics(ctx); merr == nil {
			mu.Lock()
			if snap.HeapInuseBytes > maxHeapBytes {
				maxHeapBytes = snap.HeapInuseBytes
			}
			mu.Unlock()
		}
		select {
		case <-qCtx.Done():
		case <-ticker.C:
		}
	}
	wg.Wait()

	finalSnap, err := client.scrapeMetrics(context.Background())
	if err != nil {
		return err
	}
	fmt.Printf("Per-query latency breakdown (4 concurrent workers):\n")
	for i, q := range faninQueries {
		p50, _ := percentileDuration(perQueryDurs[i], 0.50)
		p95, _ := percentileDuration(perQueryDurs[i], 0.95)
		fmt.Printf("  Q%d n=%d p50=%v p95=%v query=%s\n",
			i, len(perQueryDurs[i]), p50.Round(time.Millisecond), p95.Round(time.Millisecond), q)
	}
	qP95Sec, hasQ := finalSnap.QueryDuration.quantile(0.95)
	qP95 := time.Duration(qP95Sec * float64(time.Second))

	checks := []criterionResult{
		{
			Name:   fmt.Sprintf("Sealed .csg segments >= %d (L0 black-box proxy; 24h L1 requires wall-clock epochs)", cfg.TargetBlocks),
			Passed: preSum.History.SegmentCount >= cfg.TargetBlocks,
			Detail: fmt.Sprintf("segments=%d coalesced_l1=%d span=%s captured=%d",
				preSum.History.SegmentCount, finalSnap.SegmentsSealed["coalesce"],
				actualSpan.Round(time.Second), preSum.Ingest.CapturedSeries),
		},
		{
			Name:   "Zero OOMKills",
			Passed: !oomKilled && !containerCrashed,
			Detail: fmt.Sprintf("oom=%v crashed=%v", oomKilled, containerCrashed),
		},
		{
			Name:   "Container cgroup memory.current <= 512 MiB",
			Passed: maxMemBytes > 0 && maxMemBytes <= maxCgroupMemBytes,
			Detail: fmt.Sprintf("max=%.2f MiB (%s)", float64(maxMemBytes)/mib, memSource),
		},
		{
			Name:   "go_memstats_heap_inuse_bytes < 320 MiB",
			Passed: maxHeapBytes > 0 && maxHeapBytes < maxHeapInuseBytes,
			Detail: fmt.Sprintf("max=%.2f MiB", float64(maxHeapBytes)/mib),
		},
		{
			Name:   "Zero 5xx ingest responses",
			Passed: finalSnap.Ingest5xxTotal == 0 && write5xx.Load() == 0,
			Detail: fmt.Sprintf("server_5xx=%d client_5xx=%d", finalSnap.Ingest5xxTotal, write5xx.Load()),
		},
		{
			Name:   "Fan-in PromQL query p95 < 500 ms with non-empty results",
			Passed: hasQ && qP95 < maxQueryP95 && nonEmptyQueries > 0 && empty200Queries == 0 && queryClientErrs == 0,
			Detail: fmt.Sprintf("p95=%v (n=%d non_empty=%d empty_200=%d client_errs=%d statuses=%s)",
				qP95.Round(time.Millisecond), finalSnap.QueryDuration.Count, nonEmptyQueries, empty200Queries,
				queryClientErrs, formatStatusCounts(queryStatusCounts)),
		},
		{
			Name:   "Open FDs <= 256",
			Passed: maxFDs > 0 && maxFDs <= maxOpenFDs,
			Detail: fmt.Sprintf("max=%d (%s)", maxFDs, fdSource),
		},
	}
	ok := true
	for _, c := range checks {
		if !c.Passed {
			ok = false
		}
	}
	printReport("Supplemental #1: 96-Block Fan-In Soak", checks, ok)
	if !ok {
		return errors.New("supplemental fan-in soak failed")
	}
	return nil
}

func buildFaninSeriesTemplates(count int) []prw2Series {
	// Size the shared descriptor label so 1 scrape writes ~70 MiB uncompressed
	// (> 64 MiB rotation threshold for 1 session), staying <= 3 KiB per label value.
	// At the full 100k series target, padLen is 512 B (realistic ~700 B/series total).
	padLen := 512
	if count > 0 && count < 100_000 {
		padLen = min(3072, max(512, (70*mib)/count))
	}
	pad := strings.Repeat("f", padLen)

	// Distribute series across ~500 metrics (250 request/error pairs x 200 series/metric
	// at 100k) so each metric fits inside one .csg sub-block (<= 512 series) and Tier-1
	// postings prune non-matching metrics during 96-block fan-in queries.
	numMetricPairs := max(1, (count+399)/400)

	out := make([]prw2Series, count)
	for i := range count {
		pairIdx := i / 2
		metricPair := pairIdx % numMetricPairs
		seriesInMetric := pairIdx / numMetricPairs

		metricName := fmt.Sprintf("soak_fanin_m%03d_requests_total", metricPair)
		if i%2 == 1 {
			metricName = fmt.Sprintf("soak_fanin_m%03d_errors_total", metricPair)
		}

		// Scope soak_fanin_group="g0" to 40 series across the 2 m000 metrics so
		// non-__name__ label queries exercise Tier-1 postings pruning across all
		// 96 blocks while staying well within QueryMemPoolSessionBytes.
		groupVal := "g" + strconv.Itoa(metricPair)
		if metricPair == 0 && seriesInMetric >= 20 {
			groupVal = "g0-rest"
		}

		out[i] = prw2Series{
			Type: metricTypeCounter,
			Labels: []labelPair{
				{Name: "__name__", Value: metricName},
				{Name: "job", Value: "soak-fanin"},
				{Name: "env", Value: "staging"},
				{Name: "service", Value: "svc-" + strconv.Itoa(seriesInMetric%10)},
				{Name: "instance", Value: fmt.Sprintf("198.51.100.%d:8080", (pairIdx%250)+1)},
				{Name: "cluster", Value: "soak-fanin-eks"},
				{Name: "region", Value: "eu-west-1"},
				{Name: "pod", Value: fmt.Sprintf("fanin-pod-%06d", pairIdx)},
				{Name: "soak_fanin_group", Value: groupVal},
				{Name: "soak_descriptor", Value: "shared-fanin-descriptor-" + pad},
			},
		}
	}
	return out
}

func pushFaninScrape(
	ctx context.Context,
	client *apiClient,
	sessionID, ingestToken string,
	templates []prw2Series,
	block int,
	tsMs int64,
	write5xx *atomic.Uint64,
) {
	const batchSize = 2000
	batch := make([]prw2Series, 0, batchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		body := encodePRW2Snappy(batch)
		for attempt := range 3 {
			status, err := client.writePRW2(ctx, sessionID, ingestToken, body)
			if err == nil && status == 429 && attempt < 2 {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			if err == nil && status >= 500 {
				write5xx.Add(1)
			}
			break
		}
		batch = batch[:0]
		// Pace strictly below cardiscope's 100 req/s per-session ingest rate limit.
		time.Sleep(15 * time.Millisecond)
	}
	for i := range templates {
		s := templates[i]
		val := float64(block+1) * 10.0
		if i%2 == 1 {
			val = float64(block+1) * 1.0
		}
		s.Samples = []floatSample{{Value: val, TimestampMs: tsMs}}
		batch = append(batch, s)
		if len(batch) >= batchSize {
			flush()
		}
	}
	flush()
}

type sessionsSoakConfig struct {
	Image            string
	Duration         time.Duration
	SessionCount     int
	SeriesPerSession int
	DiskCapBytes     int64
}

// runSupplementalSessions executes Supplemental Check #2 from Testing Strategy #7:
// 32-session overhead run (32 active sessions with ActiveSpool + sealed segments)
// verifying HeapInuse stays bounded in the same 512m / 2-CPU container.
func runSupplementalSessions(ctx context.Context, cfg sessionsSoakConfig) error {
	if err := ensureDockerImage(ctx, cfg.Image); err != nil {
		return err
	}
	scratchDir, err := os.MkdirTemp("", "cardiscope-soak-sessions-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(scratchDir) }()

	dataDir := filepath.Join(scratchDir, "data")
	if err := prepareNonRootDir(ctx, dataDir); err != nil {
		return err
	}
	adminToken, err := randomHexToken(24)
	if err != nil {
		return err
	}

	cname := fmt.Sprintf("cardiscope-soak-sessions-%d", time.Now().Unix())
	rc, err := startContainer(ctx, containerOpts{
		Image:      cfg.Image,
		Name:       cname,
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env: []string{
			"GOMEMLIMIT=400MiB",
			"CARDISCOPE_ADMIN_TOKEN=" + adminToken,
		},
		Volumes: []string{dataDir + ":/var/lib/cardiscope"},
		Args: []string{
			"-listen", "0.0.0.0:8080",
			"-data-dir", "/var/lib/cardiscope",
			"-history-retention", "24h",
			"-history-max-disk-bytes", fmt.Sprintf("%d", cfg.DiskCapBytes),
			"-max-sessions", fmt.Sprintf("%d", max(32, cfg.SessionCount)),
			"-default-session-ttl", "24h",
		},
	})
	if err != nil {
		return err
	}
	defer rc.remove()

	client := newAPIClient(rc.baseURL, adminToken)
	readyCtx, readyCancel := context.WithTimeout(ctx, 30*time.Second)
	err = client.waitReady(readyCtx)
	readyCancel()
	if err != nil {
		return err
	}

	type sessInfo struct {
		id    string
		token string
	}
	sessions := make([]sessInfo, 0, cfg.SessionCount)
	for i := range cfg.SessionCount {
		id := fmt.Sprintf("s%02d", i+1)
		created, cerr := client.createSession(ctx, id, 86400)
		if cerr != nil {
			return cerr
		}
		sessions = append(sessions, sessInfo{id: id, token: created.IngestToken})
	}
	fmt.Printf("Created %d active sessions in %s; driving ActiveSpool + sealed segments for %s...\n",
		len(sessions), cname, cfg.Duration)

	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()

	var (
		wg               sync.WaitGroup
		mu               sync.Mutex
		write5xx         atomic.Uint64
		maxMemBytes      int64
		memSource        string
		maxHeapBytes     int64
		maxFDs           int
		fdSource         string
		oomKilled        bool
		containerCrashed bool
	)

	// Drive all 32 sessions concurrently so every session maintains an ActiveSpool
	// and rotates sealed .csg segments (via 2m age rotation or spool_size).
	for sIdx, s := range sessions {
		wg.Add(1)
		go func(idx int, info sessInfo) {
			defer wg.Done()
			templates := make([]prw2Series, cfg.SeriesPerSession)
			for i := range cfg.SeriesPerSession {
				templates[i] = prw2Series{
					Type: metricTypeCounter,
					Labels: []labelPair{
						{Name: "__name__", Value: "soak_multisess_requests_total"},
						{Name: "job", Value: "soak-32sess"},
						{Name: "env", Value: "staging"},
						{Name: "service", Value: "svc-" + strconv.Itoa(i%10)},
						{Name: "instance", Value: fmt.Sprintf("192.0.2.%d:8080", (i%200)+1)},
						{Name: "cluster", Value: fmt.Sprintf("cluster-%02d", idx)},
						{Name: "region", Value: "eu-west-1"},
						{Name: "pod", Value: fmt.Sprintf("s%02d-pod-%05d", idx, i)},
					},
				}
			}
			tick := 0
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				tsMs := time.Now().UnixMilli()
				for start := 0; start < len(templates); start += 1000 {
					end := min(len(templates), start+1000)
					batch := make([]prw2Series, end-start)
					for j := start; j < end; j++ {
						item := templates[j]
						item.Samples = []floatSample{{Value: float64(tick+1) * 3.0, TimestampMs: tsMs}}
						batch[j-start] = item
					}
					body := encodePRW2Snappy(batch)
					status, werr := client.writePRW2(runCtx, info.id, info.token, body)
					if werr == nil && status >= 500 {
						write5xx.Add(1)
					}
				}
				tick++
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
				}
			}
		}(sIdx, s)
	}

	poll := time.NewTicker(5 * time.Second)
	defer poll.Stop()
	for runCtx.Err() == nil {
		st, ierr := rc.inspect(ctx)
		if ierr != nil || !st.Running || st.OOMKilled {
			mu.Lock()
			oomKilled = ierr == nil && st.OOMKilled
			containerCrashed = ierr != nil || !st.Running
			mu.Unlock()
			cancel()
			break
		}
		if ms, merr := rc.sampleMemory(ctx, st.PID); merr == nil {
			peak := max(ms.CurrentBytes, ms.PeakBytes)
			mu.Lock()
			if peak > maxMemBytes {
				maxMemBytes = peak
				memSource = ms.Source
			}
			mu.Unlock()
		}
		if fds, src, ferr := sampleOpenFDs(ctx, st.PID); ferr == nil {
			mu.Lock()
			if fds > maxFDs {
				maxFDs = fds
				fdSource = src
			}
			mu.Unlock()
		}
		if snap, merr := client.scrapeMetrics(ctx); merr == nil {
			mu.Lock()
			if snap.HeapInuseBytes > maxHeapBytes {
				maxHeapBytes = snap.HeapInuseBytes
			}
			mu.Unlock()
		}
		select {
		case <-runCtx.Done():
		case <-poll.C:
		}
	}
	wg.Wait()

	// Verify all 32 sessions sealed at least one segment (when run >= 2m30s).
	sessionsWithSealed := 0
	for _, s := range sessions {
		if sum, _, serr := client.getSummary(context.Background(), s.id); serr == nil && sum.History.SegmentCount > 0 {
			sessionsWithSealed++
		}
	}
	finalSnap, err := client.scrapeMetrics(context.Background())
	if err != nil {
		return err
	}

	requireSealedAll := cfg.Duration >= 3*time.Minute
	sealedOK := sessionsWithSealed == cfg.SessionCount
	if !requireSealedAll {
		sealedOK = finalSnap.ActiveSessions == int64(cfg.SessionCount)
	}

	checks := []criterionResult{
		{
			Name:   fmt.Sprintf("All %d sessions active with sealed segments", cfg.SessionCount),
			Passed: finalSnap.ActiveSessions == int64(cfg.SessionCount) && sealedOK,
			Detail: fmt.Sprintf("active_sessions=%d sessions_with_sealed=%d/%d (require_all=%v)",
				finalSnap.ActiveSessions, sessionsWithSealed, cfg.SessionCount, requireSealedAll),
		},
		{
			Name:   "Zero OOMKills",
			Passed: !oomKilled && !containerCrashed,
			Detail: fmt.Sprintf("oom=%v crashed=%v", oomKilled, containerCrashed),
		},
		{
			Name:   "Container cgroup memory.current <= 512 MiB",
			Passed: maxMemBytes > 0 && maxMemBytes <= maxCgroupMemBytes,
			Detail: fmt.Sprintf("max=%.2f MiB (%s)", float64(maxMemBytes)/mib, memSource),
		},
		{
			Name:   "go_memstats_heap_inuse_bytes < 320 MiB",
			Passed: maxHeapBytes > 0 && maxHeapBytes < maxHeapInuseBytes,
			Detail: fmt.Sprintf("max=%.2f MiB", float64(maxHeapBytes)/mib),
		},
		{
			Name:   "Zero 5xx ingest responses",
			Passed: finalSnap.Ingest5xxTotal == 0 && write5xx.Load() == 0,
			Detail: fmt.Sprintf("server_5xx=%d client_5xx=%d", finalSnap.Ingest5xxTotal, write5xx.Load()),
		},
		{
			Name:   "Open FDs <= 256",
			Passed: maxFDs > 0 && maxFDs <= maxOpenFDs,
			Detail: fmt.Sprintf("max=%d (%s)", maxFDs, fdSource),
		},
	}
	ok := true
	for _, c := range checks {
		if !c.Passed {
			ok = false
		}
	}
	printReport("Supplemental #2: 32-Session Overhead Soak", checks, ok)
	if !ok {
		return errors.New("supplemental 32-session soak failed")
	}
	return nil
}
