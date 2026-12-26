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
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

const (
	mib = 1024 * 1024

	// Container and pass criteria for the 1,000,000-series soak (#117,
	// docs/design.md Testing Strategy #7): a 2 GiB container with
	// GOMEMLIMIT=1600MiB and 4 vCPU; the post-GC heap gate is 62.5% of the
	// limit; Predict p95 moves to 500 ms at 1M by owner ruling.
	soakContainerMemory       = "2g"
	soakContainerCPUs         = "4"
	soakGOMEMLIMIT            = "1600MiB"
	soakWorkspaceSeries       = 1_000_000
	maxBinaryBytes      int64 = 25 * mib   // 25 MiB
	maxCgroupMemBytes   int64 = 2048 * mib // 2 GiB, applied to cgroup memory.stat anon + kernel
	maxHeapLiveBytes    int64 = 1280 * mib // 1,280 MiB, live heap after GC
	maxOpenFDs                = 256
	maxPredictP95             = 500 * time.Millisecond
	maxQueryP95               = 500 * time.Millisecond

	soakPollInterval                = 5 * time.Second
	minQueryPollCoverage            = 90 // percent of scheduled slots with both readings
	minPostEvictionRetentionSeconds = 1800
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

type workspaceTracker struct {
	TargetSeries                 int
	MaxCapturedSeries            int64
	MaxDiskUsedBytes             int64
	MaxSegmentCount              int
	MaxEvictions                 uint64
	SawCapReached                bool
	LastCapReason                string
	SawTruncated                 bool
	FinalTruncated               bool
	FirstTruncatedStartMs        int64
	LastTruncatedStartMs         int64
	lastTruncatedNowMs           int64
	hasTruncatedStart            bool
	RetentionStartNonMonotonic   bool
	MinPostEvictionRetention     *int64
	MissingPostEvictionRetention int
	LastDegradedError            string
}

func (st *workspaceTracker) resetTruncatedWindow() {
	st.FirstTruncatedStartMs = 0
	st.LastTruncatedStartMs = 0
	st.lastTruncatedNowMs = 0
	st.hasTruncatedStart = false
}

// legalRetentionOOOFloorMs returns the observation clock estimate and the lower
// bound below which effective_retention_start_ms cannot legally drop. Per
// docs/design.md, diskEvictedUntilMs is monotonic, while an in-window OOO
// sample (<= min(configured_retention, 30m)) arriving after an idle gap or
// eviction burst may move effective_retention_start_ms earlier into
// [diskEvictedUntilMs, prevOldestRetainedMs).
func legalRetentionOOOFloorMs(s summaryHistory, prevNowMs int64) (curNowMs, oooFloorMs int64) {
	oooWindowMs := config.HistoryMaxOOOWindow.Milliseconds()
	if s.ConfiguredRetentionSeconds > 0 {
		oooWindowMs = min(oooWindowMs, s.ConfiguredRetentionSeconds*1000)
	}
	cur := *s.EffectiveRetentionStartMs
	var effSec int64
	if s.EffectiveRetentionSeconds != nil {
		effSec = max(0, *s.EffectiveRetentionSeconds)
	}
	curNowMs = cur + effSec*1000
	refNowMs := max(prevNowMs, curNowMs)
	return curNowMs, refNowMs - oooWindowMs
}

func (st *workspaceTracker) observe(s summaryResp) {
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
			curNowMs, oooFloorMs := legalRetentionOOOFloorMs(s.History, st.lastTruncatedNowMs)
			if !st.hasTruncatedStart {
				st.hasTruncatedStart = true
				st.FirstTruncatedStartMs = cur
				st.LastTruncatedStartMs = cur
				st.lastTruncatedNowMs = curNowMs
			} else {
				if cur < st.LastTruncatedStartMs && cur < oooFloorMs {
					st.RetentionStartNonMonotonic = true
				}
				st.LastTruncatedStartMs = cur
				if curNowMs > st.lastTruncatedNowMs {
					st.lastTruncatedNowMs = curNowMs
				}
			}
		}
	}
	if st.hasEvictions() {
		seconds := s.History.EffectiveRetentionSeconds
		if seconds == nil {
			st.MissingPostEvictionRetention++
		} else if st.MinPostEvictionRetention == nil || *seconds < *st.MinPostEvictionRetention {
			st.MinPostEvictionRetention = seconds
		}
	}
}

func (st *workspaceTracker) hasEvictions() bool {
	return st.MaxEvictions > 0 || st.SawTruncated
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
		Name:   "Container cgroup memory.stat anon + kernel <= 2 GiB",
		Passed: t.MaxAnonKernelBytes > 0 && t.MaxAnonKernelBytes <= maxCgroupMemBytes,
		Detail: fmt.Sprintf("max_anon_kernel=%.2f MiB (kernel=%s) memory.current_max=%.2f MiB (informational, %s)",
			float64(t.MaxAnonKernelBytes)/mib, t.KernelSource, float64(t.MaxCurrentBytes)/mib, t.CurrentSource),
	}
}

type phasePolls struct {
	Scheduled int
	MemoryOK  int
	SeriesOK  int
	PairedOK  int
	SeriesMin int64
}

func (p phasePolls) detail() string {
	coverage := 0.0
	if p.Scheduled > 0 {
		coverage = 100 * float64(p.PairedOK) / float64(p.Scheduled)
	}
	lowWater := "unmeasured"
	if p.SeriesOK > 0 {
		lowWater = fmt.Sprint(p.SeriesMin)
	}
	return fmt.Sprintf("scheduled=%d memory_ok=%d memory_missed=%d active_ok=%d active_missed=%d paired_ok=%d coverage=%.1f%% active_low_water=%s",
		p.Scheduled, p.MemoryOK, p.Scheduled-p.MemoryOK, p.SeriesOK, p.Scheduled-p.SeriesOK, p.PairedOK, coverage, lowWater)
}

// soakPollSlots counts interval starts in [0, end), including the immediate poll.
func soakPollSlots(end time.Duration) int {
	if end <= 0 {
		return 0
	}
	return int(1 + (end-1)/soakPollInterval)
}

type soakMeasurements struct {
	WarmupPolls              phasePolls
	QueryPolls               phasePolls
	BinaryBytes              int64
	BinaryChecked            bool
	OOMKilled                bool
	ContainerCrashed         bool
	Mem                      memTracker
	MaxHeapLiveBytes         int64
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
	PredictP95Client         time.Duration
	PredictCountClient       int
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
	FinalHistoryDrops        map[string]uint64
	LeakedInStderr           []string
	LeakedInMetrics          []string
	Workspace                *workspaceTracker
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

	add("go_gc_heap_live_bytes (live heap after GC) < 1,280 MiB",
		m.MaxHeapLiveBytes > 0 && m.MaxHeapLiveBytes < maxHeapLiveBytes,
		fmt.Sprintf("max=%.2f MiB", float64(m.MaxHeapLiveBytes)/mib))

	polls := m.QueryPolls
	add(fmt.Sprintf("Query-phase memory and active series coverage >= %d%%", minQueryPollCoverage),
		polls.Scheduled > 0 && int64(polls.PairedOK)*100 >= int64(polls.Scheduled)*minQueryPollCoverage, polls.detail())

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

	predictOK := m.PredictCountClient > 0 && m.PredictP95Client < maxPredictP95
	if m.PredictCountMetrics > 0 && m.PredictP95Metrics >= maxPredictP95 {
		predictOK = false
	}
	add("Predict p95 < 500 ms on the workspace", predictOK,
		fmt.Sprintf("client_p95=%v (n=%d) metrics_p95=%v (n=%d)",
			m.PredictP95Client.Round(time.Millisecond), m.PredictCountClient,
			m.PredictP95Metrics.Round(time.Millisecond), m.PredictCountMetrics))

	queryOK := m.QueryCountMetrics > 0 && m.QueryP95Metrics < maxQueryP95 && m.QueryClientErrors == 0
	add("cardiscope_history_query_duration_seconds p95 < 500 ms", queryOK,
		fmt.Sprintf("metrics_p95=%v (n=%d) client_errors=%d statuses=%s",
			m.QueryP95Metrics.Round(time.Millisecond), m.QueryCountMetrics, m.QueryClientErrors,
			formatStatusCounts(m.QueryStatusCounts)))

	add("Open FDs <= 256", m.MaxOpenFDs > 0 && m.MaxOpenFDs <= maxOpenFDs,
		fmt.Sprintf("max=%d (source=%s)", m.MaxOpenFDs, m.FDSource))

	ws := m.Workspace
	monoOK := ws == nil || !ws.RetentionStartNonMonotonic
	if m.RequireEvictions {
		evictOK := monoOK && ws != nil && ws.FinalTruncated && ws.MaxEvictions > 0
		add("Disk-cap eviction & monotonic watermark (workspace truncated)", evictOK,
			fmt.Sprintf("monotonic=%v trunc=%v ev=%d", monoOK, ws != nil && ws.FinalTruncated, safeEv(ws)))
	} else {
		add("Monotonic retention watermark (smoke mode)", monoOK,
			fmt.Sprintf("monotonic=%v ev=%d", monoOK, safeEv(ws)))
	}

	sealDrops, hasSealDrops := m.FinalHistoryDrops["seal_backpressure"]
	diskDrops, hasDiskDrops := m.FinalHistoryDrops["disk_degraded"]
	formatDrops := func(n uint64, observed bool) string {
		if !observed {
			return "unmeasured"
		}
		return fmt.Sprint(n)
	}
	add("Zero history drops from seal backpressure or disk degradation",
		hasSealDrops && hasDiskDrops && sealDrops == 0 && diskDrops == 0,
		fmt.Sprintf("seal_backpressure=%s disk_degraded=%s", formatDrops(sealDrops, hasSealDrops), formatDrops(diskDrops, hasDiskDrops)))

	if m.DiskCapEvictionsGlobal > 0 || (ws != nil && ws.hasEvictions()) {
		lowest := "unmeasured"
		var missing int
		retentionOK := false
		if ws != nil {
			missing = ws.MissingPostEvictionRetention
			if ws.MinPostEvictionRetention != nil {
				lowest = fmt.Sprint(*ws.MinPostEvictionRetention)
				retentionOK = missing == 0 && *ws.MinPostEvictionRetention >= minPostEvictionRetentionSeconds
			}
		}
		add(fmt.Sprintf("Post-eviction effective retention >= %ds", minPostEvictionRetentionSeconds), retentionOK,
			fmt.Sprintf("min_seconds=%s missing=%d", lowest, missing))
	}

	leakOK := len(m.LeakedInStderr) == 0 && len(m.LeakedInMetrics) == 0
	add("Zero raw label values or query strings in stderr or /metrics", leakOK,
		fmt.Sprintf("stderr_leaks=%v metrics_leaks=%v", m.LeakedInStderr, m.LeakedInMetrics))

	if m.RequireActiveSeriesFloor > 0 {
		var captured int64
		if ws != nil {
			captured = ws.MaxCapturedSeries
		}
		add("Active series reached >= 95% of target", m.MaxGlobalSeries >= m.RequireActiveSeriesFloor,
			fmt.Sprintf("max_active=%d max_captured=%d floor=%d", m.MaxGlobalSeries, captured, m.RequireActiveSeriesFloor))
	}

	allOK := true
	for _, c := range checks {
		if !c.Passed {
			allOK = false
		}
	}
	return checks, allOK
}

func safeEv(st *workspaceTracker) uint64 {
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

type soakShapeSpec struct {
	id     string
	target int
}

// mainSoakShapes splits the 1,000,000-series workload into four senders into
// the one workspace (440k / 280k / 220k / 60k, four times the former 250k
// split), each with its own synthkit instance and edge loader, scaled by
// scale. It returns the shapes and their total.
func mainSoakShapes(scale float64) ([]soakShapeSpec, int) {
	shapes := []soakShapeSpec{
		{"440", max(500, int(float64(440_000)*scale))},
		{"280", max(350, int(float64(280_000)*scale))},
		{"220", max(275, int(float64(220_000)*scale))},
		{"60", max(100, int(float64(60_000)*scale))},
	}
	total := 0
	for _, sp := range shapes {
		total += sp.target
	}
	return shapes, total
}

// mainSoakMaxSeries is the workspace series cap for the soak: the 1M default,
// or the total target if a scale ever exceeds it.
func mainSoakMaxSeries(totalTarget int) int {
	return max(soakWorkspaceSeries, totalTarget)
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

	authToken, err := randomHexToken(24)
	if err != nil {
		return err
	}

	shapeSpecs, totalTarget := mainSoakShapes(cfg.Scale)
	maxSeries := mainSoakMaxSeries(totalTarget)

	cname := fmt.Sprintf("cardiscope-soak-main-%d", time.Now().Unix())
	rc, err := startContainer(ctx, containerOpts{
		Image:      cfg.Image,
		Name:       cname,
		Memory:     soakContainerMemory,
		MemorySwap: soakContainerMemory,
		CPUs:       soakContainerCPUs,
		Env: []string{
			"GOMEMLIMIT=" + soakGOMEMLIMIT,
			"CARDISCOPE_AUTH_TOKEN=" + authToken,
		},
		Volumes: []string{
			dataDir + ":/var/lib/cardiscope",
		},
		Args: []string{
			"-listen", "0.0.0.0:8080",
			"-data-dir", "/var/lib/cardiscope",
			"-history-retention", cfg.Retention.String(),
			"-history-max-disk-bytes", fmt.Sprintf("%d", cfg.DiskCapBytes),
			"-max-series", fmt.Sprintf("%d", maxSeries),
		},
	})
	if err != nil {
		return err
	}
	defer rc.remove()

	client := newAPIClient(rc.baseURL, authToken)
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

	fmt.Printf("Started cardiscope container %s (%s) limits=%s/%sCPU GOMEMLIMIT=%s cap=%d MiB duration=%s\n",
		cname, rc.baseURL, soakContainerMemory, soakContainerCPUs, soakGOMEMLIMIT, cfg.DiskCapBytes/mib, cfg.Duration)

	plans := make([]edgeShapePlan, 0, len(shapeSpecs))
	tracker := &workspaceTracker{}
	for _, sp := range shapeSpecs {
		plan := buildShapePlan(sp.id, sp.target)
		plans = append(plans, plan)
		fmt.Printf("  shape %s: total=%d (synthkit_target=%d exp_hist=%d custom_hist=%d churn/m=%d ooo=%d anchors=%d)\n",
			sp.id, plan.TotalTarget, plan.SynthkitTarget, plan.ExpHistSeries, plan.CustomHistSeries,
			plan.ChurnSeriesPerMin, plan.OOOSeriesPerTick, plan.QueryAnchorSeries)
	}

	// Install rules on the workspace so Predict and rule_mode=after exercise drops and collapses.
	soakRules := defaultSoakRuleSet()
	if err := client.putRules(ctx, soakRules); err != nil {
		return fmt.Errorf("install rules on workspace: %w", err)
	}

	loadCtx, loadCancel := context.WithCancel(ctx)
	defer loadCancel()

	// Start 4 synthkit instances (one per shape).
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
			plan.ShapeID, authToken, plan.SynthkitTarget, cfg.ScrapeInterval, 0,
		)
		if serr != nil {
			return serr
		}
		skInstances = append(skInstances, inst)
	}

	// Start Go edge-case loaders (one per shape).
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
		meas              = soakMeasurements{Workspace: tracker, RequireEvictions: cfg.RequireEvictions}
		predictDurs       []time.Duration
		queryErrors       int
		queryStatusCounts = make(map[int]uint64)
		queryErrorKinds   = make(map[int]map[string]uint64)
		perQueryDurs      = make(map[string][]time.Duration)
		lastMetricsRaw    string
	)

	// Measure static binary size if present.
	if info, statErr := os.Stat(cfg.BinaryPath); statErr == nil && !info.IsDir() {
		meas.BinaryChecked = true
		meas.BinaryBytes = info.Size()
	}

	// Count scheduled poll slots, not attempts: overruns leave missed slots.
	totalSlots := soakPollSlots(cfg.Duration)
	meas.WarmupPolls.Scheduled = min(soakPollSlots(queryStartAfter), totalSlots)
	meas.QueryPolls.Scheduled = totalSlots - meas.WarmupPolls.Scheduled
	soakStart := time.Now()
	soakDeadline := soakStart.Add(cfg.Duration)
	queryPhaseStarted := false
	var queryWG sync.WaitGroup
	qCtx, queryCancel := context.WithDeadline(ctx, soakDeadline)
	defer func() {
		queryCancel()
		queryWG.Wait()
	}()

	for now := soakStart; now.Before(soakDeadline); now = time.Now() {
		roundStart := now.Sub(soakStart)
		slot := int(roundStart / soakPollInterval)
		phase := &meas.WarmupPolls
		if slot >= meas.WarmupPolls.Scheduled {
			phase = &meas.QueryPolls
			// Start the query mix at the first monitoring round in the query phase.
			if !queryPhaseStarted {
				queryPhaseStarted = true
				fmt.Printf("[%s] Starting query-mix & live summary/validate phase (%s)...\n",
					time.Since(soakStart).Round(time.Second), time.Until(soakDeadline).Round(time.Second))
				runQueryMixAsync(qCtx, &queryWG, client, soakRules, &mu, &predictDurs, &queryErrors, queryStatusCounts, queryErrorKinds, perQueryDurs)
			}
		}

		// Sample container state, memory, FDs, /metrics, and the workspace summary.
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

		// Only readings completed before the soak deadline count towards coverage.
		ms, memErr := rc.sampleMemory(qCtx, st.PID)
		if memErr != nil || !time.Now().Before(soakDeadline) {
			ms = memSample{}
		}
		snap, metricsErr := client.scrapeMetrics(qCtx)
		metricsOK := metricsErr == nil && time.Now().Before(soakDeadline)
		if !metricsOK {
			snap = metricsSnapshot{}
		}
		meas.observePoll(phase, ms, snap)

		if metricsOK {
			mu.Lock()
			lastMetricsRaw = snap.Raw
			if snap.HistoryDiskUsedBytes > meas.MaxGlobalDiskUsedBytes {
				meas.MaxGlobalDiskUsedBytes = snap.HistoryDiskUsedBytes
			}
			meas.Ingest5xxTotal = snap.Ingest5xxTotal
			meas.Ingest2xxTotal = snap.Ingest2xxTotal
			meas.CoalescedSegments = snap.SegmentsSealed["coalesce"]
			meas.DiskCapEvictionsGlobal = max(meas.DiskCapEvictionsGlobal, snap.Evictions["disk_cap"])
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

		if fds, src, ferr := sampleOpenFDs(ctx, st.PID); ferr == nil && fds > meas.MaxOpenFDs {
			meas.MaxOpenFDs = fds
			meas.FDSource = src
		}

		sum, _, summaryErr := client.getSummary(ctx)
		meas.observeSummary(sum, summaryErr)

		// Print periodic progress every ~30s.
		elapsed := time.Since(soakStart)
		if int(elapsed.Seconds())%30 < 5 {
			mu.Lock()
			fmt.Printf("[%s] series=%d anon+kernel=%.1fMiB live_heap=%.1fMiB fds=%d disk=%.1fMiB evict=%d coal=%d 2xx=%d 5xx=%d (workspace=%d/trunc=%v)\n",
				elapsed.Round(time.Second),
				meas.MaxGlobalSeries,
				float64(meas.Mem.MaxAnonKernelBytes)/mib,
				float64(meas.MaxHeapLiveBytes)/mib,
				meas.MaxOpenFDs,
				float64(meas.MaxGlobalDiskUsedBytes)/mib,
				meas.DiskCapEvictionsGlobal,
				meas.CoalescedSegments,
				meas.Ingest2xxTotal,
				meas.Ingest5xxTotal,
				tracker.MaxCapturedSeries, tracker.FinalTruncated,
			)
			mu.Unlock()
		}

		// Wait for the next slot boundary. After an overrun, sample the current
		// slot once rather than trying to catch up on earlier slots.
		nextSlot := now.Add(soakPollInterval - roundStart%soakPollInterval)
		wait := time.NewTimer(min(time.Until(nextSlot), time.Until(soakDeadline)))
		select {
		case <-ctx.Done():
			wait.Stop()
			proxy.beginShutdown()
			loadCancel()
			return ctx.Err()
		case <-wait.C:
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
		meas.DiskCapEvictionsGlobal = max(meas.DiskCapEvictionsGlobal, snap.Evictions["disk_cap"])
		// The cumulative counters cover the run through loader shutdown. An
		// earlier zero is not sufficient if the final counters are unreadable.
		meas.FinalHistoryDrops = snap.SamplesDropped
		meas.PredictCountMetrics = snap.PredictDuration.Count
		if p95, ok := snap.PredictDuration.quantile(0.95); ok {
			meas.PredictP95Metrics = time.Duration(p95 * float64(time.Second))
		}
		meas.QueryCountMetrics = snap.QueryDuration.Count
		if p95, ok := snap.QueryDuration.quantile(0.95); ok {
			meas.QueryP95Metrics = time.Duration(p95 * float64(time.Second))
		}
	}
	sum, _, summaryErr := client.getSummary(context.Background())
	meas.observeSummary(sum, summaryErr)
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
	meas.PredictCountClient = len(predictDurs)
	if p95, perr := percentileDuration(predictDurs, 0.95); perr == nil {
		meas.PredictP95Client = p95
	}
	meas.LeakedInStderr = scanForLeaks(stderrLogs, soakLeakNeedles)
	meas.LeakedInMetrics = scanForLeaks(lastMetricsRaw, soakLeakNeedles)
	// Require at least 95% of target series to have been admitted so silent caps or rejections fail.
	meas.RequireActiveSeriesFloor = int64(totalTarget * 95 / 100)

	fmt.Printf("\n=== Workload Coverage Summary ===\n")
	fmt.Printf("  warm-up polls:         %s\n", meas.WarmupPolls.detail())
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
	fmt.Printf("  workspace peak:        %d(cap=%v/%s)\n",
		tracker.MaxCapturedSeries, tracker.SawCapReached, tracker.LastCapReason)
	fmt.Printf("  history segments:      coalesced=%d disk_cap_evictions=%d max_disk=%.2f MiB\n",
		meas.CoalescedSegments, meas.DiskCapEvictionsGlobal, float64(meas.MaxGlobalDiskUsedBytes)/mib)
	fmt.Printf("  query non-2xx kinds:   %s\n", formatQueryErrorKinds(queryErrorKinds))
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
	printReport("Main 1M-Series Container Soak", checks, ok)
	if !ok {
		return errors.New("main soak failed one or more pass criteria")
	}
	return nil
}

func (m *soakMeasurements) observeSummary(sum summaryResp, err error) {
	if err == nil {
		m.Workspace.observe(sum)
	} else if m.DiskCapEvictionsGlobal > 0 || m.Workspace.hasEvictions() {
		m.Workspace.MissingPostEvictionRetention++
	}
}

// observePoll records the round's available readings. A fallback memory.current
// reading is informational and does not count as an anon + kernel sample.
func (m *soakMeasurements) observePoll(p *phasePolls, ms memSample, snap metricsSnapshot) {
	m.Mem.observe(ms)
	m.observeHeap(snap)
	if ms.HasAnonKernel {
		p.MemoryOK++
	}
	if snap.HasActiveSeries {
		m.MaxGlobalSeries = max(m.MaxGlobalSeries, snap.ActiveSeries)
		if p.SeriesOK == 0 || snap.ActiveSeries < p.SeriesMin {
			p.SeriesMin = snap.ActiveSeries
		}
		p.SeriesOK++
		if ms.HasAnonKernel {
			p.PairedOK++
		}
	}
}

// observeHeap folds one /metrics scrape into the live-heap peak. The gate is
// the live heap after GC; raw heap_inuse samples include garbage the next GC
// frees and are not used.
func (m *soakMeasurements) observeHeap(snap metricsSnapshot) {
	if snap.HeapLiveBytes > m.MaxHeapLiveBytes {
		m.MaxHeapLiveBytes = snap.HeapLiveBytes
	}
}

// recordQueryErrorKind counts the Prometheus errorType of a non-2xx history
// query response by HTTP status.
func recordQueryErrorKind(kinds map[int]map[string]uint64, res queryRangeResult) {
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return
	}
	byKind := kinds[res.StatusCode]
	if byKind == nil {
		byKind = make(map[string]uint64)
		kinds[res.StatusCode] = byKind
	}
	byKind[res.ErrorType]++
}

// formatQueryErrorKinds renders per-status error kinds, e.g.
// "422:{timeout=3} 503:{unavailable=2}".
func formatQueryErrorKinds(kinds map[int]map[string]uint64) string {
	if len(kinds) == 0 {
		return "none"
	}
	codes := make([]int, 0, len(kinds))
	for code := range kinds {
		codes = append(codes, code)
	}
	sort.Ints(codes)
	parts := make([]string, 0, len(codes))
	for _, code := range codes {
		names := make([]string, 0, len(kinds[code]))
		for name := range kinds[code] {
			names = append(names, name)
		}
		sort.Strings(names)
		items := make([]string, 0, len(names))
		for _, name := range names {
			label := name
			if label == "" {
				label = "(none)"
			}
			items = append(items, fmt.Sprintf("%s=%d", label, kinds[code][name]))
		}
		sort.Strings(items)
		parts = append(parts, fmt.Sprintf("%d:{%s}", code, strings.Join(items, ",")))
	}
	return strings.Join(parts, " ")
}

// runQueryMixAsync launches 4 concurrent PromQL range-query clients (covering
// rate, ratio a/b, histogram_quantile(0.95, ...), and non-__name__ label queries
// across rule_mode=before and rule_mode=after) plus live GET /summary and
// POST /rules/validate polling on the workspace.
func runQueryMixAsync(
	ctx context.Context,
	wg *sync.WaitGroup,
	client *apiClient,
	rs ruleSetPayload,
	mu *sync.Mutex,
	predictDurs *[]time.Duration,
	queryErrors *int,
	queryStatusCounts map[int]uint64,
	queryErrorKinds map[int]map[string]uint64,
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
				res, err := client.queryRange(ctx, q.expr, start, end, "30s", mode, "15s")
				mu.Lock()
				if err != nil {
					if ctx.Err() == nil {
						*queryErrors++
					}
				} else {
					queryStatusCounts[res.StatusCode]++
					recordQueryErrorKind(queryErrorKinds, res)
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

	// Live GET /summary + POST /rules/validate poller on the workspace.
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(1500 * time.Millisecond)
		defer t.Stop()
		for {
			_, _, _ = client.getSummary(ctx)
			dur, verr := client.validateRules(ctx, rs)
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
