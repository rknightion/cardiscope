// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	mib = 1024 * 1024

	maxBinaryBytes    int64 = 25 * mib  // 25 MiB
	maxCgroupMemBytes int64 = 512 * mib // 512 MiB, applied to cgroup memory.stat anon + kernel
	maxHeapInuseBytes int64 = 320 * mib // 320 MiB
	maxOpenFDs              = 256
	maxPredictP95           = 250 * time.Millisecond
	maxQueryP95             = 500 * time.Millisecond
)

type mainSoakConfig struct {
	Image            string
	BinaryPath       string
	Duration         time.Duration
	QueryDuration    time.Duration
	Scale            float64
	DiskCapBytes     int64
	Retention        time.Duration
	ScrapeInterval   time.Duration
	SynthkitBin      string
	SynthkitDir      string
	SynthkitImage    string
	RequireEvictions bool
}

type sessionTracker struct {
	ID                         string
	TargetSeries               int
	MaxCapturedSeries          int64
	MaxDiskUsedBytes           int64
	MaxSegmentCount            int
	MaxEvictions               uint64
	SawCapReached              bool
	LastCapReason              string
	SawTruncated               bool
	FinalTruncated             bool
	FirstTruncatedStartMs      int64
	LastTruncatedStartMs       int64
	RetentionStartNonMonotonic bool
	LastDegradedError          string
}

func (st *sessionTracker) observe(s summaryResp) {
	if s.Ingest.CapturedSeries > st.MaxCapturedSeries {
		st.MaxCapturedSeries = s.Ingest.CapturedSeries
	}
	if s.Ingest.CapReached {
		st.SawCapReached = true
		st.LastCapReason = s.Ingest.CapReason
	}
	if s.History.DiskUsedBytes > st.MaxDiskUsedBytes {
		st.MaxDiskUsedBytes = s.History.DiskUsedBytes
	}
	if s.History.SegmentCount > st.MaxSegmentCount {
		st.MaxSegmentCount = s.History.SegmentCount
	}
	if s.History.DiskCapEvictionsTotal > st.MaxEvictions {
		st.MaxEvictions = s.History.DiskCapEvictionsTotal
	}
	st.FinalTruncated = s.History.TruncatedByDiskCap
	st.LastDegradedError = s.History.DegradedDiskError
	if s.History.TruncatedByDiskCap {
		st.SawTruncated = true
		if s.History.EffectiveRetentionStartMs != nil {
			cur := *s.History.EffectiveRetentionStartMs
			if st.FirstTruncatedStartMs == 0 {
				st.FirstTruncatedStartMs = cur
				st.LastTruncatedStartMs = cur
			} else {
				if cur < st.LastTruncatedStartMs {
					st.RetentionStartNonMonotonic = true
				}
				if cur > st.LastTruncatedStartMs {
					st.LastTruncatedStartMs = cur
				}
			}
		}
	}
}

// memTracker records the container memory measures across samples. The pass/fail
// measure is cgroup memory.stat anon + kernel; memory.current (and memory.peak)
// include page cache, so they are tracked for information only.
type memTracker struct {
	MaxAnonKernelBytes int64
	KernelSource       string
	MaxCurrentBytes    int64
	CurrentSource      string
}

func (t *memTracker) observe(ms memSample) {
	if cur := max(ms.CurrentBytes, ms.PeakBytes); cur > t.MaxCurrentBytes {
		t.MaxCurrentBytes = cur
		t.CurrentSource = ms.Source
	}
	if ms.HasAnonKernel && ms.AnonKernelBytes > t.MaxAnonKernelBytes {
		t.MaxAnonKernelBytes = ms.AnonKernelBytes
		t.KernelSource = ms.KernelSource
	}
}

func (t memTracker) criterion() criterionResult {
	return criterionResult{
		Name:   "Container cgroup memory.stat anon + kernel <= 512 MiB",
		Passed: t.MaxAnonKernelBytes > 0 && t.MaxAnonKernelBytes <= maxCgroupMemBytes,
		Detail: fmt.Sprintf("max_anon_kernel=%.2f MiB (kernel=%s) memory.current_max=%.2f MiB (informational, %s)",
			float64(t.MaxAnonKernelBytes)/mib, t.KernelSource, float64(t.MaxCurrentBytes)/mib, t.CurrentSource),
	}
}

type soakMeasurements struct {
	BinaryBytes              int64
	BinaryChecked            bool
	OOMKilled                bool
	ContainerCrashed         bool
	Mem                      memTracker
	MaxHeapInuseBytes        int64
	Ingest5xxTotal           uint64
	Ingest2xxTotal           uint64
	Proxy2xxTotal            uint64
	Proxy4xxTotal            uint64
	Proxy5xxTotal            uint64
	ProxyErrorsTotal         uint64
	Loader2xxTotal           uint64
	Loader4xxTotal           uint64
	Loader5xxTotal           uint64
	LoaderErrsTotal          uint64
	PredictP95Metrics        time.Duration
	PredictCountMetrics      uint64
	PredictP95Client110k     time.Duration
	PredictCountClient110k   int
	QueryP95Metrics          time.Duration
	QueryCountMetrics        uint64
	QueryClientErrors        int
	QueryStatusCounts        map[int]uint64
	MaxOpenFDs               int
	FDSource                 string
	MaxGlobalSeries          int64
	MaxGlobalDiskUsedBytes   int64
	CoalescedSegments        uint64
	DiskCapEvictionsGlobal   uint64
	LeakedInStderr           []string
	LeakedInMetrics          []string
	Sessions                 map[string]*sessionTracker
	RequireEvictions         bool
	RequireActiveSeriesFloor int64
}

type criterionResult struct {
	Name   string
	Passed bool
	Detail string
}

func evaluateMainSoak(m soakMeasurements) ([]criterionResult, bool) {
	var checks []criterionResult
	add := func(name string, ok bool, detail string) {
		checks = append(checks, criterionResult{Name: name, Passed: ok, Detail: detail})
	}

	if m.BinaryChecked {
		add("Static binary <= 25 MiB", m.BinaryBytes > 0 && m.BinaryBytes <= maxBinaryBytes,
			fmt.Sprintf("%.2f MiB (%d B)", float64(m.BinaryBytes)/mib, m.BinaryBytes))
	} else {
		add("Static binary <= 25 MiB", false, "bin/cardiscope not found (run `just build` first)")
	}

	add("Zero OOMKills", !m.OOMKilled && !m.ContainerCrashed,
		fmt.Sprintf("oom_killed=%v crashed=%v", m.OOMKilled, m.ContainerCrashed))

	checks = append(checks, m.Mem.criterion())

	add("go_memstats_heap_inuse_bytes < 320 MiB",
		m.MaxHeapInuseBytes > 0 && m.MaxHeapInuseBytes < maxHeapInuseBytes,
		fmt.Sprintf("max=%.2f MiB", float64(m.MaxHeapInuseBytes)/mib))

	total5xx := m.Ingest5xxTotal + m.Proxy5xxTotal + m.Loader5xxTotal
	add("Zero 5xx ingest responses", total5xx == 0 && m.Ingest2xxTotal > 0,
		fmt.Sprintf("server_5xx=%d proxy_5xx=%d loader_5xx=%d server_2xx=%d",
			m.Ingest5xxTotal, m.Proxy5xxTotal, m.Loader5xxTotal, m.Ingest2xxTotal))

	add("Zero synthkit proxy non-2xx rejections",
		m.Proxy4xxTotal == 0 && m.Proxy5xxTotal == 0 && m.ProxyErrorsTotal == 0,
		fmt.Sprintf("proxy_2xx=%d proxy_4xx=%d proxy_5xx=%d proxy_errs=%d",
			m.Proxy2xxTotal, m.Proxy4xxTotal, m.Proxy5xxTotal, m.ProxyErrorsTotal))

	add("Sustained edge-loader ingestion with zero rejections or transport errors",
		m.Loader2xxTotal > 0 && m.Loader4xxTotal == 0 && m.Loader5xxTotal == 0 && m.LoaderErrsTotal == 0,
		fmt.Sprintf("loader_2xx=%d loader_4xx=%d loader_5xx=%d loader_errs=%d",
			m.Loader2xxTotal, m.Loader4xxTotal, m.Loader5xxTotal, m.LoaderErrsTotal))

	predictOK := m.PredictCountClient110k > 0 && m.PredictP95Client110k < maxPredictP95
	if m.PredictCountMetrics > 0 && m.PredictP95Metrics >= maxPredictP95 {
		predictOK = false
	}
	add("Predict p95 < 250 ms on 110k session", predictOK,
		fmt.Sprintf("client_p95=%v (n=%d) metrics_p95=%v (n=%d)",
			m.PredictP95Client110k.Round(time.Millisecond), m.PredictCountClient110k,
			m.PredictP95Metrics.Round(time.Millisecond), m.PredictCountMetrics))

	queryOK := m.QueryCountMetrics > 0 && m.QueryP95Metrics < maxQueryP95 && m.QueryClientErrors == 0
	add("cardiscope_history_query_duration_seconds p95 < 500 ms", queryOK,
		fmt.Sprintf("metrics_p95=%v (n=%d) client_errors=%d statuses=%s",
			m.QueryP95Metrics.Round(time.Millisecond), m.QueryCountMetrics, m.QueryClientErrors,
			formatStatusCounts(m.QueryStatusCounts)))

	add("Open FDs <= 256", m.MaxOpenFDs > 0 && m.MaxOpenFDs <= maxOpenFDs,
		fmt.Sprintf("max=%d (source=%s)", m.MaxOpenFDs, m.FDSource))

	s110 := m.Sessions["110"]
	s70 := m.Sessions["70"]
	s15 := m.Sessions["15"]
	monoOK := true
	for _, st := range m.Sessions {
		if st.RetentionStartNonMonotonic {
			monoOK = false
		}
	}
	if m.RequireEvictions {
		evictOK := monoOK &&
			s110 != nil && s110.FinalTruncated && s110.MaxEvictions > 0 &&
			s70 != nil && s70.FinalTruncated && s70.MaxEvictions > 0 &&
			s15 != nil && !s15.SawTruncated && s15.MaxEvictions == 0
		add("Fair-share disk eviction & monotonic watermark (110k/70k truncated, 15k untouched)", evictOK,
			fmt.Sprintf("monotonic=%v 110k(trunc=%v ev=%d) 70k(trunc=%v ev=%d) 15k(trunc=%v ev=%d)",
				monoOK,
				s110 != nil && s110.FinalTruncated, safeEv(s110),
				s70 != nil && s70.FinalTruncated, safeEv(s70),
				s15 != nil && s15.SawTruncated, safeEv(s15)))
	} else {
		fairOK := monoOK && (s15 == nil || !s15.SawTruncated)
		add("Monotonic retention watermark & 15k session un-truncated (smoke mode)", fairOK,
			fmt.Sprintf("monotonic=%v 110k_ev=%d 70k_ev=%d 15k_trunc=%v",
				monoOK, safeEv(s110), safeEv(s70), s15 != nil && s15.SawTruncated))
	}

	leakOK := len(m.LeakedInStderr) == 0 && len(m.LeakedInMetrics) == 0
	add("Zero raw label values or query strings in stderr or /metrics", leakOK,
		fmt.Sprintf("stderr_leaks=%v metrics_leaks=%v", m.LeakedInStderr, m.LeakedInMetrics))

	if m.RequireActiveSeriesFloor > 0 {
		perSessionOK := true
		var shortfall []string
		for _, id := range []string{"110", "70", "55", "15"} {
			st := m.Sessions[id]
			if st == nil || st.TargetSeries <= 0 {
				continue
			}
			minSession := int64(st.TargetSeries * 80 / 100)
			if st.MaxCapturedSeries < minSession {
				perSessionOK = false
				shortfall = append(shortfall, fmt.Sprintf("%s=%d/%d", id, st.MaxCapturedSeries, st.TargetSeries))
			}
		}
		detail := fmt.Sprintf("max_active=%d floor=%d", m.MaxGlobalSeries, m.RequireActiveSeriesFloor)
		if len(shortfall) > 0 {
			detail += " session_shortfall=[" + strings.Join(shortfall, ",") + "]"
		}
		add("Active global series reached >= 95% of target", m.MaxGlobalSeries >= m.RequireActiveSeriesFloor && perSessionOK, detail)
	}

	allOK := true
	for _, c := range checks {
		if !c.Passed {
			allOK = false
		}
	}
	return checks, allOK
}

func safeEv(st *sessionTracker) uint64 {
	if st == nil {
		return 0
	}
	return st.MaxEvictions
}

func scanForLeaks(content string, needles []string) []string {
	var hits []string
	for _, n := range needles {
		if n != "" && strings.Contains(content, n) {
			hits = append(hits, n)
		}
	}
	return hits
}

var soakLeakNeedles = []string{
	leakCanaryLabelValue,
	leakCanaryLabelName,
	"soak_requests_total",
	"soak_native_exp_duration_seconds",
	"histogram_quantile",
}

func runMainSoak(ctx context.Context, cfg mainSoakConfig) error {
	if cfg.Scale <= 0 || cfg.Scale > 1.0 {
		return fmt.Errorf("scale must be in (0, 1.0], got %v", cfg.Scale)
	}
	if err := ensureDockerImage(ctx, cfg.Image); err != nil {
		return err
	}

	scratchDir, err := os.MkdirTemp("", "cardiscope-soak-main-*")
	if err != nil {
		return err
	}
	defer removeScratch(scratchDir)

	dataDir := filepath.Join(scratchDir, "data")
	if err := prepareNonRootDir(ctx, dataDir); err != nil {
		return err
	}

	skRes, err := resolveSynthkit(ctx, cfg.SynthkitBin, cfg.SynthkitDir, cfg.SynthkitImage, scratchDir)
	if err != nil {
		return err
	}

	adminToken, err := randomHexToken(24)
	if err != nil {
		return err
	}

	// Scale the 110k / 70k / 55k / 15k split cleanly.
	sessionSpecs := []struct {
		id     string
		target int
	}{
		{"110", max(500, int(float64(110_000)*cfg.Scale))},
		{"70", max(350, int(float64(70_000)*cfg.Scale))},
		{"55", max(275, int(float64(55_000)*cfg.Scale))},
		{"15", max(100, int(float64(15_000)*cfg.Scale))},
	}
	totalTarget := 0
	for _, sp := range sessionSpecs {
		totalTarget += sp.target
	}
	// Allow headroom above 110k per session so the 110k session admits its full target
	// (including 1% churn overlap) while enforcing the 250k global ceiling.
	maxPerSession := max(100_000, sessionSpecs[0].target+5_000)
	maxGlobal := max(250_000, totalTarget)

	cname := fmt.Sprintf("cardiscope-soak-main-%d", time.Now().Unix())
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
		Volumes: []string{
			dataDir + ":/var/lib/cardiscope",
		},
		Args: []string{
			"-listen", "0.0.0.0:8080",
			"-data-dir", "/var/lib/cardiscope",
			"-history-retention", cfg.Retention.String(),
			"-history-max-disk-bytes", fmt.Sprintf("%d", cfg.DiskCapBytes),
			"-max-sessions", fmt.Sprintf("%d", len(sessionSpecs)),
			"-max-series-per-session", fmt.Sprintf("%d", maxPerSession),
			"-max-series-global", fmt.Sprintf("%d", maxGlobal),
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
		_, stderr, _ := rc.logs(context.Background())
		return fmt.Errorf("%w\ncontainer stderr:\n%s", err, stderr)
	}

	proxy, err := startSynthkitProxy(rc.baseURL, scratchDir)
	if err != nil {
		return err
	}
	defer proxy.close()

	fmt.Printf("Started cardiscope container %s (%s) limits=512m/2CPU GOMEMLIMIT=400MiB cap=%d MiB duration=%s\n",
		cname, rc.baseURL, cfg.DiskCapBytes/mib, cfg.Duration)

	plans := make([]edgeSessionPlan, 0, len(sessionSpecs))
	trackers := make(map[string]*sessionTracker, len(sessionSpecs))
	for _, sp := range sessionSpecs {
		created, cerr := client.createSession(ctx, sp.id, 86400)
		if cerr != nil {
			return cerr
		}
		plan := buildSessionPlan(sp.id, created.IngestToken, sp.target)
		plans = append(plans, plan)
		trackers[sp.id] = &sessionTracker{ID: sp.id, TargetSeries: sp.target}
		fmt.Printf("  session %s: total=%d (synthkit_target=%d exp_hist=%d custom_hist=%d churn/m=%d ooo=%d anchors=%d)\n",
			sp.id, plan.TotalTarget, plan.SynthkitTarget, plan.ExpHistSeries, plan.CustomHistSeries,
			plan.ChurnSeriesPerMin, plan.OOOSeriesPerTick, plan.QueryAnchorSeries)
	}

	// Install rules on the 110k session so Predict and rule_mode=after exercise drops and collapses.
	soakRules := defaultSoakRuleSet()
	if err := client.putRules(ctx, "110", soakRules); err != nil {
		return fmt.Errorf("install rules on session 110: %w", err)
	}

	loadCtx, loadCancel := context.WithCancel(ctx)
	defer loadCancel()

	// Start 4 synthkit instances (one per session).
	skInstances := make([]*synthkitInstance, 0, len(plans))
	defer func() {
		for _, inst := range skInstances {
			inst.stop()
		}
	}()
	for _, plan := range plans {
		if plan.SynthkitTarget <= 0 {
			continue
		}
		// Keep synthkit pod churn at 0: synthkit drops retired pods locally without
		// emitting StaleNaN, whereas edgeLoader drives genuine 1%/min StaleNaN pod churn.
		inst, serr := startSynthkitInstance(
			loadCtx, skRes, proxy, scratchDir,
			plan.SessionID, plan.IngestToken, plan.SynthkitTarget, cfg.ScrapeInterval, 0,
		)
		if serr != nil {
			return serr
		}
		skInstances = append(skInstances, inst)
	}

	// Start Go edge-case loaders (one per session).
	lStats := &loaderStats{}
	var loaderWG sync.WaitGroup
	for _, plan := range plans {
		loader := newEdgeLoader(client, plan, cfg.ScrapeInterval, lStats)
		loaderWG.Add(1)
		go func(ld *edgeLoader) {
			defer loaderWG.Done()
			ld.run(loadCtx)
		}(loader)
	}

	// Compute query-mix phase timing: run query mix for the final queryDur of the soak
	// (minimum 15s warmup before queries start so series and history are populated).
	queryDur := cfg.QueryDuration
	if queryDur > cfg.Duration/2 {
		queryDur = cfg.Duration / 2
	}
	if queryDur < 20*time.Second {
		queryDur = min(cfg.Duration/2, 20*time.Second)
	}
	queryStartAfter := max(15*time.Second, cfg.Duration-queryDur)

	var (
		mu                sync.Mutex
		meas              = soakMeasurements{Sessions: trackers, RequireEvictions: cfg.RequireEvictions}
		predictDurs110k   []time.Duration
		queryErrors       int
		queryStatusCounts = make(map[int]uint64)
		perQueryDurs      = make(map[string][]time.Duration)
		lastMetricsRaw    string
	)

	// Measure static binary size if present.
	if info, statErr := os.Stat(cfg.BinaryPath); statErr == nil && !info.IsDir() {
		meas.BinaryChecked = true
		meas.BinaryBytes = info.Size()
	}

	// Monitoring loop (every 5s).
	soakStart := time.Now()
	soakDeadline := soakStart.Add(cfg.Duration)
	queryPhaseStarted := false
	var queryWG sync.WaitGroup
	qCtx, queryCancel := context.WithDeadline(ctx, soakDeadline)
	defer func() {
		queryCancel()
		queryWG.Wait()
	}()

	pollTicker := time.NewTicker(5 * time.Second)
	defer pollTicker.Stop()

	for {
		now := time.Now()
		if !now.Before(soakDeadline) {
			break
		}

		// Start the query mix + live summary/validate polling phase at queryStartAfter.
		if !queryPhaseStarted && time.Since(soakStart) >= queryStartAfter {
			queryPhaseStarted = true
			fmt.Printf("[%s] Starting query-mix & live summary/validate phase (%s)...\n",
				time.Since(soakStart).Round(time.Second), time.Until(soakDeadline).Round(time.Second))
			runQueryMixAsync(qCtx, &queryWG, client, "110", soakRules, &mu, &predictDurs110k, &queryErrors, queryStatusCounts, perQueryDurs)
		}

		// Sample container state, memory, FDs, /metrics, and all 4 session summaries.
		st, ierr := rc.inspect(ctx)
		if ierr != nil || !st.Running || st.OOMKilled {
			mu.Lock()
			if ierr == nil {
				meas.OOMKilled = st.OOMKilled
				meas.ContainerCrashed = !st.Running
			} else {
				meas.ContainerCrashed = true
			}
			mu.Unlock()
			fmt.Printf("Container exited unexpectedly: state=%+v err=%v\n", st, ierr)
			break
		}

		if ms, merr := rc.sampleMemory(ctx, st.PID); merr == nil {
			mu.Lock()
			meas.Mem.observe(ms)
			mu.Unlock()
		}

		if fds, src, ferr := sampleOpenFDs(ctx, st.PID); ferr == nil {
			mu.Lock()
			if fds > meas.MaxOpenFDs {
				meas.MaxOpenFDs = fds
				meas.FDSource = src
			}
			mu.Unlock()
		}

		if snap, merr := client.scrapeMetrics(ctx); merr == nil {
			mu.Lock()
			lastMetricsRaw = snap.Raw
			if snap.HeapInuseBytes > meas.MaxHeapInuseBytes {
				meas.MaxHeapInuseBytes = snap.HeapInuseBytes
			}
			if snap.ActiveSeries > meas.MaxGlobalSeries {
				meas.MaxGlobalSeries = snap.ActiveSeries
			}
			if snap.HistoryDiskUsedBytes > meas.MaxGlobalDiskUsedBytes {
				meas.MaxGlobalDiskUsedBytes = snap.HistoryDiskUsedBytes
			}
			meas.Ingest5xxTotal = snap.Ingest5xxTotal
			meas.Ingest2xxTotal = snap.Ingest2xxTotal
			meas.CoalescedSegments = snap.SegmentsSealed["coalesce"]
			meas.DiskCapEvictionsGlobal = snap.Evictions["disk_cap"]
			meas.PredictCountMetrics = snap.PredictDuration.Count
			if p95, ok := snap.PredictDuration.quantile(0.95); ok {
				meas.PredictP95Metrics = time.Duration(p95 * float64(time.Second))
			}
			meas.QueryCountMetrics = snap.QueryDuration.Count
			if p95, ok := snap.QueryDuration.quantile(0.95); ok {
				meas.QueryP95Metrics = time.Duration(p95 * float64(time.Second))
			}
			mu.Unlock()
		}

		for _, sp := range sessionSpecs {
			if sum, _, serr := client.getSummary(ctx, sp.id); serr == nil {
				mu.Lock()
				trackers[sp.id].observe(sum)
				mu.Unlock()
			}
		}

		// Print periodic progress every ~30s.
		elapsed := time.Since(soakStart)
		if int(elapsed.Seconds())%30 < 5 {
			mu.Lock()
			fmt.Printf("[%s] series=%d anon+kernel=%.1fMiB heap=%.1fMiB fds=%d disk=%.1fMiB evict=%d coal=%d 2xx=%d 5xx=%d (110k=%d/trunc=%v 70k=%d/trunc=%v 55k=%d/trunc=%v 15k=%d/trunc=%v)\n",
				elapsed.Round(time.Second),
				meas.MaxGlobalSeries,
				float64(meas.Mem.MaxAnonKernelBytes)/mib,
				float64(meas.MaxHeapInuseBytes)/mib,
				meas.MaxOpenFDs,
				float64(meas.MaxGlobalDiskUsedBytes)/mib,
				meas.DiskCapEvictionsGlobal,
				meas.CoalescedSegments,
				meas.Ingest2xxTotal,
				meas.Ingest5xxTotal,
				trackers["110"].MaxCapturedSeries, trackers["110"].FinalTruncated,
				trackers["70"].MaxCapturedSeries, trackers["70"].FinalTruncated,
				trackers["55"].MaxCapturedSeries, trackers["55"].FinalTruncated,
				trackers["15"].MaxCapturedSeries, trackers["15"].FinalTruncated,
			)
			mu.Unlock()
		}

		select {
		case <-ctx.Done():
			proxy.beginShutdown()
			loadCancel()
			return ctx.Err()
		case <-pollTicker.C:
		}
	}

	// Stop query phase and load generators cleanly before final inspection.
	proxy.beginShutdown()
	queryCancel()
	queryWG.Wait()
	loadCancel()
	for _, inst := range skInstances {
		inst.stop()
	}
	loaderWG.Wait()

	// Final scrape and container log scan.
	if st, ierr := rc.inspect(context.Background()); ierr == nil {
		if st.OOMKilled {
			meas.OOMKilled = true
		}
		if !st.Running {
			meas.ContainerCrashed = true
		}
	}
	if snap, merr := client.scrapeMetrics(context.Background()); merr == nil {
		lastMetricsRaw = snap.Raw
		meas.Ingest5xxTotal = snap.Ingest5xxTotal
		meas.Ingest2xxTotal = snap.Ingest2xxTotal
		meas.CoalescedSegments = snap.SegmentsSealed["coalesce"]
		meas.DiskCapEvictionsGlobal = snap.Evictions["disk_cap"]
		meas.PredictCountMetrics = snap.PredictDuration.Count
		if p95, ok := snap.PredictDuration.quantile(0.95); ok {
			meas.PredictP95Metrics = time.Duration(p95 * float64(time.Second))
		}
		meas.QueryCountMetrics = snap.QueryDuration.Count
		if p95, ok := snap.QueryDuration.quantile(0.95); ok {
			meas.QueryP95Metrics = time.Duration(p95 * float64(time.Second))
		}
	}
	_, stderrLogs, _ := rc.logs(context.Background())

	meas.Proxy2xxTotal = proxy.prom2xx.Load()
	meas.Proxy4xxTotal = proxy.prom4xx.Load()
	meas.Proxy5xxTotal = proxy.prom5xx.Load()
	meas.ProxyErrorsTotal = proxy.promErrors.Load()
	meas.Loader2xxTotal = lStats.writes2xx.Load()
	meas.Loader4xxTotal = lStats.writes4xx.Load()
	meas.Loader5xxTotal = lStats.writes5xx.Load()
	meas.LoaderErrsTotal = lStats.writeErrors.Load()
	meas.QueryClientErrors = queryErrors
	meas.QueryStatusCounts = queryStatusCounts
	meas.PredictCountClient110k = len(predictDurs110k)
	if p95, perr := percentileDuration(predictDurs110k, 0.95); perr == nil {
		meas.PredictP95Client110k = p95
	}
	meas.LeakedInStderr = scanForLeaks(stderrLogs, soakLeakNeedles)
	meas.LeakedInMetrics = scanForLeaks(lastMetricsRaw, soakLeakNeedles)
	// Require at least 95% of target series to have been admitted so silent caps or rejections fail.
	meas.RequireActiveSeriesFloor = int64(totalTarget * 95 / 100)

	fmt.Printf("\n=== Workload Coverage Summary ===\n")
	proxyStatuses, non2xxSamples := proxy.snapshotStatus()
	fmt.Printf("  synthkit proxy writes: 2xx=%d 4xx=%d 5xx=%d errs=%d shutdown_cancels=%d statuses=%s\n",
		meas.Proxy2xxTotal, meas.Proxy4xxTotal, meas.Proxy5xxTotal, meas.ProxyErrorsTotal,
		proxy.promShutdownCancels.Load(), formatStatusCounts(proxyStatuses))
	for i, sample := range non2xxSamples {
		fmt.Printf("    proxy non-2xx sample #%d: %s\n", i+1, sample)
	}
	fmt.Printf("  edge loader writes:    2xx=%d 4xx=%d 5xx=%d errs=%d\n",
		meas.Loader2xxTotal, meas.Loader4xxTotal, meas.Loader5xxTotal, meas.LoaderErrsTotal)
	fmt.Printf("  edge shapes sent:      exp_hist=%d custom_-53=%d exemplars=%d stale_nan=%d ooo=%d schema_flip_ticks=%d\n",
		lStats.expHistSent.Load(), lStats.customHistSent.Load(), lStats.exemplarsSent.Load(),
		lStats.staleNaNSent.Load(), lStats.oooSamplesSent.Load(), lStats.schemaFlipTicks.Load())
	fmt.Printf("  per-session peak:      110k=%d(cap=%v/%s) 70k=%d(cap=%v/%s) 55k=%d(cap=%v/%s) 15k=%d(cap=%v/%s)\n",
		trackers["110"].MaxCapturedSeries, trackers["110"].SawCapReached, trackers["110"].LastCapReason,
		trackers["70"].MaxCapturedSeries, trackers["70"].SawCapReached, trackers["70"].LastCapReason,
		trackers["55"].MaxCapturedSeries, trackers["55"].SawCapReached, trackers["55"].LastCapReason,
		trackers["15"].MaxCapturedSeries, trackers["15"].SawCapReached, trackers["15"].LastCapReason)
	fmt.Printf("  history segments:      coalesced=%d disk_cap_evictions=%d max_disk=%.2f MiB\n",
		meas.CoalescedSegments, meas.DiskCapEvictionsGlobal, float64(meas.MaxGlobalDiskUsedBytes)/mib)
	if len(perQueryDurs) > 0 {
		fmt.Printf("  query mix breakdown:\n")
		for _, key := range []string{"rate:before", "rate:after", "ratio:before", "ratio:after", "hist_q95:before", "hist_q95:after", "non_name:before", "non_name:after"} {
			if durs := perQueryDurs[key]; len(durs) > 0 {
				p50, _ := percentileDuration(durs, 0.50)
				p95, _ := percentileDuration(durs, 0.95)
				fmt.Printf("    %-18s n=%d p50=%v p95=%v\n", key, len(durs), p50.Round(time.Millisecond), p95.Round(time.Millisecond))
			}
		}
	}

	checks, ok := evaluateMainSoak(meas)
	printReport("Main 250k-Series Container Soak", checks, ok)
	if !ok {
		return errors.New("main soak failed one or more pass criteria")
	}
	return nil
}

// runQueryMixAsync launches 4 concurrent PromQL range-query clients (covering
// rate, ratio a/b, histogram_quantile(0.95, ...), and non-__name__ label queries
// across rule_mode=before and rule_mode=after) plus live GET /summary and
// POST /rules/validate polling on the target session.
func runQueryMixAsync(
	ctx context.Context,
	wg *sync.WaitGroup,
	client *apiClient,
	sessionID string,
	rs ruleSetPayload,
	mu *sync.Mutex,
	predictDurs *[]time.Duration,
	queryErrors *int,
	queryStatusCounts map[int]uint64,
	perQueryDurs map[string][]time.Duration,
) {
	queries := []struct {
		name string
		expr string
	}{
		{"rate", `rate(soak_requests_total[5m])`},
		{"ratio", `rate(soak_errors_total[5m]) / rate(soak_requests_total[5m])`},
		{"hist_q95", `histogram_quantile(0.95, sum(rate(soak_native_exp_duration_seconds{service="svc-0"}[5m])))`},
		{"non_name", `count({soak_leak_canary="` + leakCanaryLabelValue + `"})`},
	}
	modes := []string{"before", "after"}

	// 4 concurrent PromQL range-query clients.
	for workerID := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			idx := id
			for {
				if ctx.Err() != nil {
					return
				}
				q := queries[idx%len(queries)]
				mode := modes[(idx/len(queries))%len(modes)]
				idx++

				end := time.Now()
				start := end.Add(-15 * time.Minute)
				res, err := client.queryRange(ctx, sessionID, q.expr, start, end, "30s", mode, "15s")
				mu.Lock()
				if err != nil {
					if ctx.Err() == nil {
						*queryErrors++
					}
				} else {
					queryStatusCounts[res.StatusCode]++
					key := q.name + ":" + mode
					perQueryDurs[key] = append(perQueryDurs[key], res.Duration)
					if res.StatusCode != 200 {
						*queryErrors++
					}
				}
				mu.Unlock()
				select {
				case <-ctx.Done():
					return
				case <-time.After(500 * time.Millisecond):
				}
			}
		}(workerID)
	}

	// Live GET /summary + POST /rules/validate poller on the 110k session.
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(1500 * time.Millisecond)
		defer t.Stop()
		for {
			_, _, _ = client.getSummary(ctx, sessionID)
			dur, verr := client.validateRules(ctx, sessionID, rs)
			if verr == nil {
				mu.Lock()
				*predictDurs = append(*predictDurs, dur)
				mu.Unlock()
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
}

func printReport(title string, checks []criterionResult, passed bool) {
	fmt.Printf("\n=== %s ===\n", title)
	for _, c := range checks {
		tag := "PASS"
		if !c.Passed {
			tag = "FAIL"
		}
		fmt.Printf("  [%s] %-70s %s\n", tag, c.Name, c.Detail)
	}
	if passed {
		fmt.Printf("RESULT: PASS (%s)\n", title)
	} else {
		fmt.Printf("RESULT: FAIL (%s)\n", title)
	}
}

func randomHexToken(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
