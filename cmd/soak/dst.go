// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/snappy"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/prw2"
)

const (
	soakDSTEnvSeed          = "CARDISCOPE_DST_SEED"
	soakDSTDefaultSteps     = 250
	soakDSTDiskCapBytes     = 48 << 10  // 48 KiB cap to exercise real disk-cap eviction quickly
	soakDSTStartupFreeBytes = 256 << 20 // 256 MiB virtual volume satisfying >= 64 MiB guard
)

type soakDSTConfig struct {
	Seed  uint64
	Steps int
	Quiet bool
}

type soakDSTResult struct {
	Seed            uint64
	Steps           int
	Elapsed         time.Duration
	Digest          uint64
	Records         int
	Seals           int
	SnapshotQueries int
	Purges          int
	FaultsInjected  int64
	Recoveries      int
	MaxDiskUsed     int64
	MaxSegments     int
	MaxEvictions    uint64
	LeakedInLogs    []string
}

type soakDSTClock struct {
	unixNano atomic.Int64
}

func newSoakDSTClock(start time.Time) *soakDSTClock {
	c := &soakDSTClock{}
	c.unixNano.Store(start.UTC().UnixNano())
	return c
}

func (c *soakDSTClock) Now() time.Time {
	return time.Unix(0, c.unixNano.Load()).UTC()
}

func (c *soakDSTClock) Advance(d time.Duration) time.Time {
	return time.Unix(0, c.unixNano.Add(d.Nanoseconds())).UTC()
}

type soakDSTFaultMode uint8

const (
	soakFaultNone soakDSTFaultMode = iota
	soakFaultENOSPC
	soakFaultQuota
	soakFaultIO
	soakFaultUnlink
)

type soakDSTFaultController struct {
	mu          sync.Mutex
	mode        soakDSTFaultMode
	targetOp    string
	freeBytes   uint64
	unlinkFails int
	injected    int64
	writeCalls  int64
}

func newSoakDSTFaultController() *soakDSTFaultController {
	return &soakDSTFaultController{
		mode:      soakFaultNone,
		freeBytes: soakDSTStartupFreeBytes,
	}
}

func (f *soakDSTFaultController) clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mode = soakFaultNone
	f.targetOp = ""
	f.freeBytes = soakDSTStartupFreeBytes
	f.unlinkFails = 0
}

func (f *soakDSTFaultController) arm(mode soakDSTFaultMode, targetOp string, unlinkFails int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mode = mode
	f.targetOp = targetOp
	f.unlinkFails = unlinkFails
	if mode == soakFaultENOSPC || mode == soakFaultQuota {
		f.freeBytes = 256 << 10 // < 2 * effectiveSpoolMaxBytes so probes stay degraded until space recovers
	} else {
		f.freeBytes = soakDSTStartupFreeBytes
	}
}

func (f *soakDSTFaultController) writeCount() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writeCalls
}

func (f *soakDSTFaultController) injectedCount() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.injected
}

func (f *soakDSTFaultController) hooks() *history.StorageFaultHooks {
	return &history.StorageFaultHooks{
		StatFS: func(_ string) (uint64, bool, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.freeBytes, false, nil
		},
		BeforeOpen: func(op, _ string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.maybeErrLocked(op)
		},
		BeforeWrite: func(op, _ string, _ int) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.writeCalls++
			return f.maybeErrLocked(op)
		},
		BeforeRename: func(op, _, _ string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.targetOp == op {
				return f.maybeErrLocked(op)
			}
			return nil
		},
		Remove: func(root *os.Root, relPath string) error {
			f.mu.Lock()
			fail := false
			if f.mode == soakFaultUnlink && f.unlinkFails > 0 && !strings.HasSuffix(relPath, ".tmp") {
				if _, err := root.Lstat(relPath); err == nil {
					f.unlinkFails--
					f.injected++
					fail = true
				}
			}
			f.mu.Unlock()
			if fail {
				return errDSTIO
			}
			return root.Remove(relPath)
		},
	}
}

func (f *soakDSTFaultController) maybeErrLocked(op string) error {
	if f.targetOp != "" && f.targetOp != op {
		return nil
	}
	switch f.mode {
	case soakFaultENOSPC:
		f.injected++
		return errDSTDiskFull
	case soakFaultQuota:
		f.injected++
		return errDSTQuota
	case soakFaultIO:
		f.injected++
		return errDSTIO
	default:
		return nil
	}
}

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func historyStatusToSummary(st history.Status) summaryResp {
	return summaryResp{
		History: summaryHistory{
			Enabled:                    st.Enabled,
			StorageMode:                st.StorageMode,
			ConfiguredRetentionSeconds: st.ConfiguredRetentionSeconds,
			EffectiveRetentionStartMs:  st.EffectiveRetentionStartMs,
			EffectiveRetentionSeconds:  &st.EffectiveRetentionSeconds,
			DiskUsedBytes:              st.DiskUsedBytes,
			DiskCapBytes:               st.DiskCapBytes,
			DiskCapEvictionsTotal:      st.DiskCapEvictionsTotal,
			TruncatedByDiskCap:         st.TruncatedByDiskCap,
			DegradedDiskError:          st.DegradedDiskError,
			SegmentCount:               st.SegmentCount,
		},
	}
}

// runSoakDST runs an in-process seeded deterministic simulation of
// internal/history spool sealing, eviction, and ENOSPC/EIO degradation built
// directly atop cmd/soak's edgeLoader, PRW2 encoder, workspaceTracker, and
// leak-canary verification.
func runSoakDST(ctx context.Context, cfg soakDSTConfig) (soakDSTResult, error) {
	if cfg.Steps < 1 {
		cfg.Steps = soakDSTDefaultSteps
	}
	startWall := time.Now()

	dataDir, err := os.MkdirTemp("", "cardiscope-soak-dst-*")
	if err != nil {
		return soakDSTResult{}, fmt.Errorf("create dst temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(dataDir) }()

	startVirtual := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	clock := newSoakDSTClock(startVirtual)
	faults := newSoakDSTFaultController()
	logs := &syncLogBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn}))

	hcfg := config.Defaults()
	hcfg.DataDir = dataDir
	hcfg.HistoryRetention = time.Hour
	hcfg.HistoryMaxDiskBytes = soakDSTDiskCapBytes
	hcfg.MaxSeriesGlobal = 2048

	hooks := faults.hooks()
	hooks.ManualWorkers = true
	mgr, err := history.NewManager(history.ManagerOptions{
		Config:     hcfg,
		Logger:     logger,
		Now:        clock.Now,
		FaultHooks: hooks,
	})
	if err != nil {
		return soakDSTResult{}, fmt.Errorf("history.NewManager(seed=%d): %w", cfg.Seed, err)
	}
	closedMgr := false
	defer func() {
		faults.clear()
		if !closedMgr {
			_ = mgr.Close()
		}
	}()

	store, err := mgr.Open()
	if err != nil {
		return soakDSTResult{}, fmt.Errorf("history.Manager.Open(seed=%d): %w", cfg.Seed, err)
	}

	// Build an edgeLoader with a fixed startMs so generated PRW2 batches are
	// 100% deterministic for a given seed and virtual clock.
	plan := buildShapePlan("dst", 40)
	lStats := &loaderStats{}
	loader := newEdgeLoader(nil, plan, 15*time.Second, lStats)
	loader.startMs = startVirtual.UnixMilli()

	// #nosec G404 -- deterministic simulation PRNG, never used for security or tokens
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))
	tracker := &workspaceTracker{TargetSeries: plan.TotalTarget}
	digest := fnv.New64a()

	var (
		res          = soakDSTResult{Seed: cfg.Seed, Steps: cfg.Steps}
		tick         int
		lastDeg      string
		prevEvictTot uint64
		prevEffStart int64
		hasPrevStart bool
		invariant    error
	)

	failAt := func(step int, action, detail string) error {
		return fmt.Errorf("soak dst invariant break (seed=%d step=%d action=%s): %s (replay: go run ./cmd/soak dst -seed=%d -steps=%d)",
			cfg.Seed, step, action, detail, cfg.Seed, cfg.Steps)
	}

	for step := range cfg.Steps {
		if ctx.Err() != nil {
			return res, ctx.Err()
		}

		var action string
		if step > 0 && step%65 == 64 {
			action = "recovery_probe"
		} else {
			switch roll := rng.IntN(100); {
			case roll < 42:
				action = "record"
			case roll < 58:
				action = "force_seal"
			case roll < 72:
				action = "advance_clock"
			case roll < 84:
				action = "toggle_fault"
			case roll < 94:
				action = "snapshot_query"
			default:
				action = "purge"
			}
		}

		switch action {
		case "record":
			now := clock.Now()
			series := loader.buildTickSeries(tick, now.UnixMilli())
			tick++
			encoded := prw2.EncodeSnappy(series)
			raw, decErr := snappy.Decode(nil, encoded)
			if decErr != nil {
				invariant = failAt(step, action, fmt.Sprintf("snappy decode: %v", decErr))
				break
			}
			decoded, prwErr := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeNone, ingest.DecodeOptions{
				RetainSamples: true,
			})
			if prwErr != nil || decoded.InvalidSeries != 0 {
				invariant = failAt(step, action, fmt.Sprintf("DecodePRW2 err=%v invalid=%d", prwErr, decoded.InvalidSeries))
				break
			}
			decoded.Batch.ReceivedAt = now
			store.Record(ctx, pipeline.EvaluatedBatch{Input: decoded.Batch}, pipeline.ForwardResult{Accepted: true}, nil)
			res.Records++
			// Synchronously drain any pending seal, eviction, or coalescing
			// triggered by Record before inspecting status or mutating faults.
			mgr.StepBackgroundWork()

		case "force_seal":
			if err := store.ForceSeal(ctx); err != nil {
				invariant = failAt(step, action, fmt.Sprintf("ForceSeal: %v", err))
				break
			}
			res.Seals++

		case "advance_clock":
			jumps := []time.Duration{
				15 * time.Second,
				30 * time.Second,
				2 * time.Minute,
				16 * time.Minute,
			}
			clock.Advance(jumps[rng.IntN(len(jumps))])
			// Synchronously process any aged spool rotation, retention reaping,
			// or newly-eligible L0 -> L1 coalescing after the clock jump.
			mgr.StepBackgroundWork()

		case "toggle_fault":
			switch roll := rng.IntN(100); {
			case roll < 50:
				faults.clear()
			case roll < 70:
				ops := []string{"", "spool_write", "seal_write", "seal_rename"}
				faults.arm(soakFaultENOSPC, ops[rng.IntN(len(ops))], 0)
			case roll < 80:
				faults.arm(soakFaultQuota, "", 0)
			case roll < 92:
				ops := []string{"", "spool_write", "seal_write"}
				faults.arm(soakFaultIO, ops[rng.IntN(len(ops))], 0)
			default:
				faults.arm(soakFaultUnlink, "", 1+rng.IntN(2))
			}

		case "snapshot_query":
			nowMs := clock.Now().UnixMilli()
			snap, snapErr := store.Snapshot(nowMs-time.Hour.Milliseconds(), nowMs+time.Minute.Milliseconds())
			if snapErr != nil {
				invariant = failAt(step, action, fmt.Sprintf("Snapshot: %v", snapErr))
				break
			}
			mem := limit.NewBytePool(8 << 20)
			scanErr := snap.ScanSeries(ctx, history.ScanRequest{Mem: mem}, func(_ history.SeriesHeader, _ history.ChunkRef) error {
				return nil
			})
			snap.Release()
			if scanErr != nil {
				invariant = failAt(step, action, fmt.Sprintf("ScanSeries: %v", scanErr))
				break
			}
			if used := mem.GlobalUsed(); used != 0 {
				invariant = failAt(step, action, fmt.Sprintf("BytePool leaked %d bytes after Release", used))
				break
			}
			res.SnapshotQueries++

		case "purge":
			store.Purge()
			mgr.StepBackgroundWork()
			// Reset tracker's truncated-start window across a deliberate Purge.
			tracker.resetTruncatedWindow()
			hasPrevStart = false
			prevEffStart = 0
			res.Purges++

		case "recovery_probe":
			// Exercise ENOSPC -> degraded -> 30s backoff -> clear -> recovery probe.
			faults.arm(soakFaultENOSPC, "", 0)
			now := clock.Now()
			series := loader.buildTickSeries(tick, now.UnixMilli())
			tick++
			raw, _ := snappy.Decode(nil, prw2.EncodeSnappy(series[:min(len(series), 8)]))
			decoded, _ := ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeNone, ingest.DecodeOptions{RetainSamples: true})
			decoded.Batch.ReceivedAt = now
			store.Record(ctx, pipeline.EvaluatedBatch{Input: decoded.Batch}, pipeline.ForwardResult{Accepted: true}, nil)
			_ = store.ForceSeal(ctx)

			if mgr.DegradedError() != "" {
				// Inside 30s backoff: Record must perform zero disk writes.
				clock.Advance(15 * time.Second)
				writesBefore := faults.writeCount()
				decoded.Batch.ReceivedAt = clock.Now()
				store.Record(ctx, pipeline.EvaluatedBatch{Input: decoded.Batch}, pipeline.ForwardResult{Accepted: true}, nil)
				if faults.writeCount() != writesBefore {
					invariant = failAt(step, action, "Record issued disk writes during active 30s backoff")
					break
				}
				// Restore free space, advance past 30s backoff, and confirm recovery.
				faults.clear()
				clock.Advance(config.HistoryENOSPCBackoff + time.Second)
				now = clock.Now()
				series = loader.buildTickSeries(tick, now.UnixMilli())
				tick++
				raw, _ = snappy.Decode(nil, prw2.EncodeSnappy(series[:min(len(series), 8)]))
				decoded, _ = ingest.DecodePRW2WithOptions(raw, ingest.PRW2ModeNone, ingest.DecodeOptions{RetainSamples: true})
				decoded.Batch.ReceivedAt = now
				store.Record(ctx, pipeline.EvaluatedBatch{Input: decoded.Batch}, pipeline.ForwardResult{Accepted: true}, nil)
				mgr.StepBackgroundWork()
				if deg := mgr.DegradedError(); deg != "" {
					invariant = failAt(step, action, fmt.Sprintf("recovery probe failed to clear degraded state: %q", deg))
					break
				}
				res.Recoveries++
			}
			faults.clear()
		}

		if invariant != nil {
			return res, invariant
		}

		st := mgr.Status(clock.Now())
		switch st.DegradedDiskError {
		case "", "disk_full", "io_error", "dir_unwritable":
		default:
			return res, failAt(step, action, fmt.Sprintf("non-enum degraded_disk_error=%q", st.DegradedDiskError))
		}
		if lastDeg != "" && st.DegradedDiskError == "" {
			res.Recoveries++
		}
		lastDeg = st.DegradedDiskError

		if st.DiskUsedBytes < 0 || st.SegmentCount < 0 {
			return res, failAt(step, action, fmt.Sprintf("negative status counters: used=%d segs=%d", st.DiskUsedBytes, st.SegmentCount))
		}
		if st.DiskCapEvictionsTotal < prevEvictTot {
			return res, failAt(step, action, fmt.Sprintf("disk_cap_evictions_total regressed: %d < %d", st.DiskCapEvictionsTotal, prevEvictTot))
		}
		prevEvictTot = st.DiskCapEvictionsTotal

		nowMs := clock.Now().UnixMilli()
		if st.EffectiveRetentionStartMs != nil {
			cur := *st.EffectiveRetentionStartMs
			windowStart := nowMs - hcfg.HistoryRetention.Milliseconds()
			if cur > nowMs || cur < windowStart {
				return res, failAt(step, action, fmt.Sprintf("effective_retention_start_ms=%d outside [%d, %d]", cur, windowStart, nowMs))
			}
			// EffectiveRetentionStartMs may legally move earlier only when an
			// in-window OOO sample (within HistoryMaxOOOWindow) fills an idle
			// gap above diskEvictedUntilMs; never older than the OOO floor.
			if hasPrevStart && cur < prevEffStart {
				oooFloor := nowMs - config.HistoryMaxOOOWindow.Milliseconds()
				if cur < oooFloor {
					return res, failAt(step, action, fmt.Sprintf("effective_retention_start_ms regressed past OOO floor: %d < %d (prev=%d)", cur, oooFloor, prevEffStart))
				}
			}
			prevEffStart = cur
			hasPrevStart = true
		} else {
			hasPrevStart = false
			prevEffStart = 0
		}
		tracker.observe(historyStatusToSummary(st))
		if tracker.RetentionStartNonMonotonic {
			return res, failAt(step, action, "workspaceTracker flagged non-monotonic effective_retention_start_ms past OOO floor")
		}

		_, _ = fmt.Fprintf(digest, "%d|%s|%d|%s|%d|%d|%v\n",
			step, action, clock.Now().UnixMilli(), st.DegradedDiskError,
			st.SegmentCount, st.DiskCapEvictionsTotal, st.TruncatedByDiskCap)
	}

	faults.clear()
	if err := mgr.Close(); err != nil {
		return res, fmt.Errorf("history.Manager.Close(seed=%d): %w", cfg.Seed, err)
	}
	closedMgr = true

	// Verify clean shutdown wiped workspace/.
	if entries, err := os.ReadDir(filepath.Join(dataDir, "workspace")); err == nil && len(entries) > 0 {
		return res, fmt.Errorf("workspace/ not wiped on clean close (seed=%d): %d leftover entries", cfg.Seed, len(entries))
	}

	res.Elapsed = time.Since(startWall)
	res.Digest = digest.Sum64()
	res.FaultsInjected = faults.injectedCount()
	res.MaxDiskUsed = tracker.MaxDiskUsedBytes
	res.MaxSegments = tracker.MaxSegmentCount
	res.MaxEvictions = tracker.MaxEvictions
	res.LeakedInLogs = scanForLeaks(logs.String(), soakLeakNeedles)

	checks := []criterionResult{
		{
			Name:   fmt.Sprintf("Executed >=200 seeded fault-injected steps in <15s (seed=%d)", cfg.Seed),
			Passed: res.Steps >= 200 && res.Elapsed < 15*time.Second && res.FaultsInjected > 0,
			Detail: fmt.Sprintf("steps=%d elapsed=%v faults=%d digest=%016x", res.Steps, res.Elapsed.Round(time.Millisecond), res.FaultsInjected, res.Digest),
		},
		{
			Name:   "Bounded retention window & active disk-cap eviction",
			Passed: res.MaxSegments > 0 && res.MaxEvictions > 0,
			Detail: fmt.Sprintf("max_segs=%d max_evictions=%d max_disk=%d B", res.MaxSegments, res.MaxEvictions, res.MaxDiskUsed),
		},
		{
			Name:   "Degraded ENOSPC/EIO recovery probes succeeded cleanly",
			Passed: res.Recoveries > 0,
			Detail: fmt.Sprintf("recoveries=%d records=%d seals=%d snapshots=%d purges=%d", res.Recoveries, res.Records, res.Seals, res.SnapshotQueries, res.Purges),
		},
		{
			Name:   "Zero raw label values or metric names leaked into logs",
			Passed: len(res.LeakedInLogs) == 0,
			Detail: fmt.Sprintf("leaks=%v", res.LeakedInLogs),
		},
	}

	if !cfg.Quiet {
		if err := finishFault(fmt.Sprintf("In-Process Seeded DST (seed=%d)", cfg.Seed), checks); err != nil {
			return res, err
		}
	} else {
		for _, c := range checks {
			if !c.Passed {
				return res, fmt.Errorf("soak dst check failed (seed=%d): %s (%s)", cfg.Seed, c.Name, c.Detail)
			}
		}
	}
	return res, nil
}

func parseSoakDSTSeedEnv() (uint64, bool, error) {
	raw := strings.TrimSpace(os.Getenv(soakDSTEnvSeed))
	if raw == "" {
		return 0, false, nil
	}
	v, err := strconv.ParseUint(raw, 0, 64)
	if err != nil {
		return 0, false, fmt.Errorf("invalid %s=%q: %w", soakDSTEnvSeed, raw, err)
	}
	return v, true, nil
}
