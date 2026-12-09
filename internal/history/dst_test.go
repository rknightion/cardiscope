// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"io/fs"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const (
	dstEnvSeed           = "CARDISCOPE_DST_SEED"
	dstDefaultSteps      = 250
	dstLeakCanaryName    = "soak_leak_canary"
	dstLeakCanaryValue   = "cardiscope-canary-7f3a9c2e"
	dstStartupFreeBytes  = 256 << 20 // 256 MiB virtual volume so explicit -data-dir >= 64 MiB guard passes
	dstDiskCapBytes      = 40 << 10  // 40 KiB cap so real L0/L1 segments trigger genuine disk-cap evictions
	dstSeriesPoolSize    = 24
	dstMaxTraceRingLines = 16
)

var (
	dstSeedFlag  = flag.Int64("seed", -1, "deterministic simulation seed for TestSpoolDST (overrides CARDISCOPE_DST_SEED; <0 runs default seed suite)")
	dstStepsFlag = flag.Int("dst-steps", dstDefaultSteps, "fault-injected simulation steps per DST seed")
)

var dstDefaultSeeds = []uint64{1, 42, 20261208}

// resolveDSTSeeds returns the seed list selected by -seed, CARDISCOPE_DST_SEED,
// or the default multi-seed suite.
func resolveDSTSeeds(t *testing.T) []uint64 {
	t.Helper()
	if dstSeedFlag != nil && *dstSeedFlag >= 0 {
		return []uint64{uint64(*dstSeedFlag)}
	}
	if raw := strings.TrimSpace(os.Getenv(dstEnvSeed)); raw != "" {
		v, err := strconv.ParseUint(raw, 0, 64)
		if err != nil {
			t.Fatalf("invalid %s=%q: %v", dstEnvSeed, raw, err)
		}
		return []uint64{v}
	}
	return dstDefaultSeeds
}

func resolveDSTSteps(t *testing.T) int {
	t.Helper()
	if dstStepsFlag != nil && *dstStepsFlag > 0 {
		return *dstStepsFlag
	}
	return dstDefaultSteps
}

// dstVirtualClock provides a deterministic, thread-safe virtual clock.
type dstVirtualClock struct {
	unixNano atomic.Int64
}

func newDSTVirtualClock(start time.Time) *dstVirtualClock {
	c := &dstVirtualClock{}
	c.unixNano.Store(start.UTC().UnixNano())
	return c
}

func (c *dstVirtualClock) Now() time.Time {
	return time.Unix(0, c.unixNano.Load()).UTC()
}

func (c *dstVirtualClock) Advance(d time.Duration) time.Time {
	return time.Unix(0, c.unixNano.Add(d.Nanoseconds())).UTC()
}

type dstFaultKind uint8

const (
	dstFaultNone dstFaultKind = iota
	dstFaultENOSPCReclaim
	dstFaultENOSPCPinned
	dstFaultQuota
	dstFaultIO
	dstFaultTransientUnlink
)

func (k dstFaultKind) String() string {
	switch k {
	case dstFaultNone:
		return "none"
	case dstFaultENOSPCReclaim:
		return "enospc_reclaim"
	case dstFaultENOSPCPinned:
		return "enospc_pinned"
	case dstFaultQuota:
		return "edquot"
	case dstFaultIO:
		return "eio"
	case dstFaultTransientUnlink:
		return "transient_unlink"
	default:
		return "unknown"
	}
}

// dstFaultModel simulates an in-process scratch disk with virtualised statfs
// free space, reclaim-sensitive ENOSPC, pinned external filler ENOSPC, EDQUOT,
// EIO, and transient unlink failures.
type dstFaultModel struct {
	mu sync.Mutex

	mode               dstFaultKind
	statFSFreeBytes    uint64
	reclaimHeadroom    int64
	unlinkFailuresLeft int
	targetOp           string // optional op filter ("", "spool_write", "seal_write", "seal_rename", "coalesce_rename", ...)

	openCalls      int64
	writeCalls     int64
	renameCalls    int64
	removeCalls    int64
	statFSCalls    int64
	injectedFaults int64
	reclaimedBytes int64
}

func newDSTFaultModel() *dstFaultModel {
	return &dstFaultModel{
		mode:            dstFaultNone,
		statFSFreeBytes: dstStartupFreeBytes,
	}
}

func (f *dstFaultModel) clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mode = dstFaultNone
	f.statFSFreeBytes = dstStartupFreeBytes
	f.reclaimHeadroom = 0
	f.unlinkFailuresLeft = 0
	f.targetOp = ""
}

func (f *dstFaultModel) arm(mode dstFaultKind, targetOp string, headroom int64, unlinkFails int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mode = mode
	f.targetOp = targetOp
	f.reclaimHeadroom = headroom
	f.unlinkFailuresLeft = unlinkFails
	switch mode {
	case dstFaultENOSPCPinned, dstFaultQuota:
		// Pin virtual free space below 2 * effectiveSpoolMaxBytes (2 MiB) so
		// recovery probes fail until space is explicitly restored.
		f.statFSFreeBytes = 256 << 10
	default:
		f.statFSFreeBytes = dstStartupFreeBytes
	}
}

func (f *dstFaultModel) currentMode() dstFaultKind {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mode
}

func (f *dstFaultModel) writeCount() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writeCalls
}

func (f *dstFaultModel) hooks() *StorageFaultHooks {
	return &StorageFaultHooks{
		StatFS:       f.statFS,
		BeforeOpen:   f.beforeOpen,
		BeforeWrite:  f.beforeWrite,
		BeforeRename: f.beforeRename,
		Remove:       f.remove,
	}
}

func (f *dstFaultModel) statFS(_ string) (uint64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statFSCalls++
	return f.statFSFreeBytes, false, nil
}

func (f *dstFaultModel) matchOpLocked(op string) bool {
	return f.targetOp == "" || f.targetOp == op
}

func (f *dstFaultModel) checkWriteFaultLocked(op string, n int) error {
	if !f.matchOpLocked(op) {
		return nil
	}
	switch f.mode {
	case dstFaultNone, dstFaultTransientUnlink:
		return nil
	case dstFaultENOSPCReclaim:
		if int64(n) > f.reclaimHeadroom {
			f.injectedFaults++
			return errTestDiskFull
		}
		f.reclaimHeadroom -= int64(n)
		return nil
	case dstFaultENOSPCPinned:
		f.injectedFaults++
		return errTestDiskFull
	case dstFaultQuota:
		f.injectedFaults++
		return errTestQuota
	case dstFaultIO:
		f.injectedFaults++
		return errTestIO
	default:
		return nil
	}
}

func (f *dstFaultModel) beforeOpen(op, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.openCalls++
	if f.mode == dstFaultENOSPCReclaim {
		// Let open succeed in reclaim mode so writes exercise eviction + retry.
		return nil
	}
	if f.targetOp == "" && (f.mode == dstFaultENOSPCPinned || f.mode == dstFaultQuota || f.mode == dstFaultIO) {
		return f.checkWriteFaultLocked(op, 4096)
	}
	if f.targetOp == op {
		return f.checkWriteFaultLocked(op, 4096)
	}
	return nil
}

func (f *dstFaultModel) beforeWrite(op, _ string, n int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writeCalls++
	return f.checkWriteFaultLocked(op, n)
}

func (f *dstFaultModel) beforeRename(op, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renameCalls++
	if f.targetOp == op {
		return f.checkWriteFaultLocked(op, 4096)
	}
	return nil
}

func (f *dstFaultModel) remove(root *os.Root, relPath string) error {
	f.mu.Lock()
	f.removeCalls++
	shouldFail := false
	if f.mode == dstFaultTransientUnlink && f.unlinkFailuresLeft > 0 {
		if _, statErr := root.Lstat(relPath); statErr == nil {
			f.unlinkFailuresLeft--
			f.injectedFaults++
			shouldFail = true
		}
	}
	f.mu.Unlock()

	if shouldFail {
		return errTestIO
	}

	var removedSize int64
	if fi, err := root.Lstat(relPath); err == nil {
		removedSize = fi.Size()
	}
	err := root.Remove(relPath)
	if err == nil && removedSize > 0 {
		f.mu.Lock()
		// Unlinking evicted files restores virtual headroom for ENOSPC retry.
		if f.mode == dstFaultENOSPCReclaim {
			f.reclaimHeadroom += removedSize * 4
			f.reclaimedBytes += removedSize
		}
		f.mu.Unlock()
	}
	return err
}

// lockedBuffer is a concurrency-safe byte buffer for capturing slog output.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// dstOracle tracks every float observation committed to an active spool along
// with its spool sequence so ReadSnapshot queries can be verified against
// ground truth (zero phantom/corrupted samples, exact LWW values, rolling back
// cleanly if a later pending spool is discarded on exhausted ENOSPC/EIO).
type dstOracleVersion struct {
	valBits  uint64
	spoolSeq uint64
}

type dstOracle struct {
	// seriesKey -> timestampMs -> chronologically appended committed versions.
	data map[string]map[int64][]dstOracleVersion
}

func newDSTOracle() *dstOracle {
	return &dstOracle{data: make(map[string]map[int64][]dstOracleVersion)}
}

func (o *dstOracle) record(seriesKey string, tsMs int64, val float64, spoolSeq uint64) {
	byTS := o.data[seriesKey]
	if byTS == nil {
		byTS = make(map[int64][]dstOracleVersion)
		o.data[seriesKey] = byTS
	}
	byTS[tsMs] = append(byTS[tsMs], dstOracleVersion{
		valBits:  math.Float64bits(val),
		spoolSeq: spoolSeq,
	})
}

func (o *dstOracle) markSpoolDiscarded(spoolSeq uint64) {
	for _, byTS := range o.data {
		for ts, vers := range byTS {
			kept := vers[:0]
			for _, v := range vers {
				if v.spoolSeq != spoolSeq {
					kept = append(kept, v)
				}
			}
			if len(kept) == 0 {
				delete(byTS, ts)
			} else {
				byTS[ts] = kept
			}
		}
	}
}

func (o *dstOracle) latest(seriesKey string, tsMs int64) (uint64, bool) {
	byTS := o.data[seriesKey]
	if len(byTS) == 0 {
		return 0, false
	}
	vers := byTS[tsMs]
	if len(vers) == 0 {
		return 0, false
	}
	return vers[len(vers)-1].valBits, true
}

func (o *dstOracle) purge() {
	clear(o.data)
}

func (o *dstOracle) clone() *dstOracle {
	cp := make(map[string]map[int64][]dstOracleVersion, len(o.data))
	for k, byTS := range o.data {
		inner := make(map[int64][]dstOracleVersion, len(byTS))
		for ts, vers := range byTS {
			inner[ts] = slices.Clone(vers)
		}
		cp[k] = inner
	}
	return &dstOracle{data: cp}
}

type dstPinnedSnap struct {
	snap   *ReadSnapshot
	mem    *limit.BytePool
	oracle *dstOracle
	mint   int64
	maxt   int64
}

type dstStats struct {
	steps                  int
	records                int
	sealsSucceeded         int
	sealsFailed            int
	coalescesSucceeded     int
	coalescesFailed        int
	evictions              uint64
	retentionReaps         int
	enospcEvents           int
	ioEvents               int
	unlinkFaultEvents      int
	degradedSteps          int
	recoveries             int
	snapshotQueries        int
	snapshotSamplesChecked int
	pinnedSnapshots        int
	purges                 int
	digest                 uint64
}

type dstRunner struct {
	t       *testing.T
	seed    uint64
	steps   int
	rng     *rand.Rand
	clock   *dstVirtualClock
	faults  *dstFaultModel
	obs     *recordingHistoryObserver
	logs    *lockedBuffer
	dataDir string
	mgr     *Manager
	store   *Store
	oracle  *dstOracle
	pinned  []dstPinnedSnap

	maxEvictedUntilSincePurge int64
	maxEvictionsTotal         uint64
	trace                     []string
	stats                     dstStats
	digestHash                hash64Writer
}

type hash64Writer struct {
	h interface {
		Write([]byte) (int, error)
		Sum64() uint64
	}
}

func newDSTRunner(t *testing.T, seed uint64, steps int) *dstRunner {
	t.Helper()
	dataDir := t.TempDir()
	clock := newDSTVirtualClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	faults := newDSTFaultModel()
	obs := newRecordingHistoryObserver()
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	cfg := config.Defaults()
	cfg.DataDir = dataDir
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = dstDiskCapBytes
	cfg.MaxSeriesGlobal = 2048

	hooks := faults.hooks()
	hooks.ManualWorkers = true
	mgr, err := NewManager(ManagerOptions{
		Config:     cfg,
		Observer:   obs,
		Logger:     logger,
		Now:        clock.Now,
		FaultHooks: hooks,
	})
	if err != nil {
		t.Fatalf("NewManager(seed=%d): %v", seed, err)
	}
	// Exercise partitioned seals periodically even with small synthetic batches.
	mgr.sealPartitionThreshold = 16

	store, err := mgr.Open()
	if err != nil {
		_ = mgr.Close()
		t.Fatalf("mgr.Open(seed=%d): %v", seed, err)
	}

	return &dstRunner{
		t:          t,
		seed:       seed,
		steps:      steps,
		rng:        rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		clock:      clock,
		faults:     faults,
		obs:        obs,
		logs:       logs,
		dataDir:    dataDir,
		mgr:        mgr,
		store:      store,
		oracle:     newDSTOracle(),
		digestHash: hash64Writer{h: fnv.New64a()},
	}
}

func (r *dstRunner) failf(step int, action, format string, args ...any) {
	r.t.Helper()
	msg := fmt.Sprintf(format, args...)
	r.t.Fatalf(
		"DST invariant break (seed=%d step=%d action=%s): %s\nReplay: go test -race ./internal/history -run TestSpoolDST -seed=%d  (or %s=%d)\nRecent trace:\n  %s",
		r.seed, step, action, msg, r.seed, dstEnvSeed, r.seed, strings.Join(r.trace, "\n  "),
	)
}

func (r *dstRunner) recordTrace(line string) {
	if len(r.trace) >= dstMaxTraceRingLines {
		copy(r.trace, r.trace[1:])
		r.trace[len(r.trace)-1] = line
		return
	}
	r.trace = append(r.trace, line)
}

func (r *dstRunner) closeAndVerifyShutdown() {
	r.t.Helper()
	r.faults.clear()
	for _, ps := range r.pinned {
		ps.snap.Release()
	}
	r.pinned = nil

	if err := r.mgr.Close(); err != nil {
		r.failf(r.steps, "shutdown", "Manager.Close: %v", err)
	}

	entries, err := os.ReadDir(r.dataDir)
	if err != nil {
		r.failf(r.steps, "shutdown", "ReadDir(%s): %v", r.dataDir, err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	want := []string{sentinelFilename, lockFilename}
	if !slices.Equal(names, want) {
		r.failf(r.steps, "shutdown", "dataDir entries after Close = %v, want %v", names, want)
	}
	if r.store.liveRefs.Load() != 0 {
		r.failf(r.steps, "shutdown", "store.liveRefs after Close = %d, want 0", r.store.liveRefs.Load())
	}
}

func (r *dstRunner) run() dstStats {
	defer r.closeAndVerifyShutdown()

	for step := range r.steps {
		action := r.pickAction(step)
		r.executeAction(step, action)
		r.checkInvariants(step, action)
		r.recordStepDigest(step, action)
	}

	// Clear any residual transient unlink fault and drain via maintenance so
	// end-of-run state converges cleanly.
	r.faults.clear()
	for _, ps := range r.pinned {
		r.verifyPinnedSnapshot(r.steps, "final_drain", ps)
		ps.snap.Release()
		if used := ps.mem.GlobalUsed(); used != 0 {
			r.failf(r.steps, "final_drain", "BytePool leaked %d bytes after final snapshot Release", used)
		}
	}
	r.pinned = nil
	r.mgr.runMaintenancePass()
	r.checkInvariants(r.steps, "final_drain")

	r.stats.steps = r.steps
	r.stats.evictions = r.maxEvictionsTotal
	r.stats.digest = r.digestHash.h.Sum64()
	return r.stats
}

func (r *dstRunner) pickAction(step int) string {
	// Ensure periodic structured scenario milestones so every seed exercises
	// the full seal -> coalesce -> disk-cap evict -> ENOSPC/EIO -> backoff ->
	// recovery probe -> purge lifecycle while keeping the vast majority of
	// steps PRNG-driven.
	if step > 0 && step%60 == 59 {
		return "recovery_cycle"
	}
	if step > 0 && step%95 == 94 {
		return "eio_cycle"
	}
	roll := r.rng.IntN(100)
	switch {
	case roll < 33:
		return "record_batch"
	case roll < 46:
		return "advance_clock"
	case roll < 60:
		return "seal_pending"
	case roll < 69:
		return "coalesce_run"
	case roll < 76:
		return "maintenance_pass"
	case roll < 82:
		return "evict_disk_cap"
	case roll < 91:
		return "toggle_fault"
	case roll < 96:
		return "snapshot_query"
	default:
		return "purge_store"
	}
}

func (r *dstRunner) executeAction(step int, action string) {
	now := r.clock.Now()
	switch action {
	case "record_batch":
		r.stepRecordBatch(step, now)
	case "advance_clock":
		r.stepAdvanceClock(step)
	case "seal_pending":
		r.stepSealPending(step)
	case "coalesce_run":
		r.stepCoalesceRun(step)
	case "maintenance_pass":
		r.stepMaintenancePass(step)
	case "evict_disk_cap":
		r.stepEvictDiskCap(step)
	case "toggle_fault":
		r.stepToggleFault(step)
	case "snapshot_query":
		r.stepSnapshotQuery(step, now)
	case "purge_store":
		r.stepPurgeStore(step)
	case "recovery_cycle":
		r.stepRecoveryCycle(step)
	case "eio_cycle":
		r.stepEIOCycle(step)
	default:
		r.failf(step, action, "unknown action %q", action)
	}
}

func (r *dstRunner) buildBatch(step int, now time.Time) (*pipeline.Batch, []dstExpectedFloat) {
	nowMs := now.UnixMilli()
	numSeries := 4 + r.rng.IntN(12)
	b := &pipeline.Batch{
		ReceivedAt: now,
		Series:     make([]pipeline.SeriesRecord, 0, numSeries),
	}
	var expected []dstExpectedFloat

	for i := range numSeries {
		sid := r.rng.IntN(dstSeriesPoolSize)
		metricIdx := sid % 4
		metricName := fmt.Sprintf("dst_metric_%d_total", metricIdx)
		labels := []pipeline.LabelPair{
			{Name: "__name__", Value: metricName},
			{Name: "env", Value: "sim"},
			{Name: "instance", Value: fmt.Sprintf("198.51.100.%d:8080", (sid%20)+1)},
			{Name: "pod", Value: fmt.Sprintf("dst-pod-%02d", sid)},
			{Name: dstLeakCanaryName, Value: dstLeakCanaryValue},
		}
		slices.SortFunc(labels, func(a, b pipeline.LabelPair) int {
			return strings.Compare(a.Name, b.Name)
		})

		sr := pipeline.SeriesRecord{Labels: labels}

		// Choose timestamp pattern: mostly current, occasionally OOO (5-25m late),
		// valid future skew (+2m), rejected future skew (+15m), or rejected OOO (-45m).
		ts := nowMs + int64(i)
		tsRoll := r.rng.IntN(20)
		switch tsRoll {
		case 0:
			// Valid late OOO sample inside 30m OOO window.
			ts = nowMs - int64(5+r.rng.IntN(20))*60_000
		case 1:
			// Valid future-skew sample (+2m, inside +10m cap) to test watermark clamping.
			ts = nowMs + 2*60_000
		case 2:
			// Rejected future skew (+15m, outside +10m cap).
			ts = nowMs + 15*60_000
		case 3:
			// Rejected out-of-window (-45m, outside 30m OOO cap).
			ts = nowMs - 45*60_000
		}

		if sid%6 == 5 {
			// Native histogram series (alternating exponential schema 3/2 and custom -53).
			sr.HistogramsOff = uint32(len(b.Histograms))
			var ih *histogram.Histogram
			if step%3 == 0 {
				ih = &histogram.Histogram{
					Schema:          histogram.CustomBucketsSchema,
					Count:           uint64(step + 5),
					Sum:             float64(step+5) * 0.25,
					PositiveSpans:   []histogram.Span{{Offset: 0, Length: 3}},
					PositiveBuckets: []int64{2, 1, 0},
					CustomValues:    []float64{0.1, 0.5},
				}
			} else {
				schema := int32(3)
				if step%2 == 1 {
					schema = 2
				}
				ih = &histogram.Histogram{
					Schema:          schema,
					ZeroThreshold:   0.001,
					ZeroCount:       1,
					Count:           uint64(step + 4),
					Sum:             float64(step+4) * 0.15,
					PositiveSpans:   []histogram.Span{{Offset: -1, Length: 3}},
					PositiveBuckets: []int64{1, 1, 0},
				}
			}
			b.Histograms = append(b.Histograms, pipeline.HistogramSample{
				TimestampMs: ts,
				Int:         ih,
			})
			sr.HistogramsLen = 1
		} else {
			// Float sample (occasionally StaleNaN, else deterministic float value).
			val := float64(step*100+sid) + 0.25
			if r.rng.IntN(25) == 0 {
				val = math.Float64frombits(0x7ff0000000000002) // StaleNaN
			}
			sr.SamplesOff = uint32(len(b.FloatSamples))
			b.FloatSamples = append(b.FloatSamples, pipeline.FloatSample{
				TimestampMs: ts,
				Value:       val,
			})
			sr.SamplesLen = 1
			expected = append(expected, dstExpectedFloat{
				seriesKey: canonicalLabelsKey(labels),
				tsMs:      ts,
				val:       val,
			})
		}

		// Attach an exemplar on ~25% of series.
		if r.rng.IntN(4) == 0 {
			lblOff := uint32(len(b.ExemplarLabels))
			b.ExemplarLabels = append(b.ExemplarLabels, pipeline.LabelPair{
				Name:  "trace_id",
				Value: fmt.Sprintf("%016x%016x", uint64(step+1), uint64(sid+1)),
			})
			sr.ExemplarsOff = uint32(len(b.Exemplars))
			b.Exemplars = append(b.Exemplars, pipeline.Exemplar{
				TimestampMs: ts,
				Value:       0.42,
				LabelsOff:   lblOff,
				LabelsLen:   1,
			})
			sr.ExemplarsLen = 1
		}

		b.Series = append(b.Series, sr)
	}
	return b, expected
}

type dstExpectedFloat struct {
	seriesKey string
	tsMs      int64
	val       float64
}

func (r *dstRunner) stepRecordBatch(step int, now time.Time) {
	batch, expected := r.buildBatch(step, now)

	degBefore, backoffActive := r.mgr.degrade.isDegraded(now)
	writesBefore := r.faults.writeCount()
	errBefore := r.obs.diskErrorCount("seal")
	bpBefore := r.droppedCount("seal_backpressure")
	degDropBefore := r.droppedCount("disk_degraded")
	capDropBefore := r.droppedCount("series_cap")

	r.store.metaMu.RLock()
	oooFloor := max(now.UnixMilli()-min(r.mgr.cfg.HistoryRetention, config.HistoryMaxOOOWindow).Milliseconds(), r.store.diskEvictedUntilMs)
	futureCeil := now.UnixMilli() + config.HistoryMaxFutureSkew.Milliseconds()
	pendingBefore := len(r.store.pendingSpools)
	r.store.metaMu.RUnlock()

	r.store.Record(context.Background(), pipeline.EvaluatedBatch{Input: batch}, pipeline.ForwardResult{Accepted: true}, nil)
	r.stats.records++

	writesAfter := r.faults.writeCount()
	degAfter := r.mgr.DegradedError()
	errAfter := r.obs.diskErrorCount("seal")
	bpAfter := r.droppedCount("seal_backpressure")
	degDropAfter := r.droppedCount("disk_degraded")
	capDropAfter := r.droppedCount("series_cap")

	// Invariant: while inside an active 30s backoff window, Record MUST fast-path
	// drop without issuing any disk writes.
	if degBefore != "" && backoffActive && writesAfter != writesBefore {
		r.failf(step, "record_batch", "Record issued %d disk writes during active degraded backoff (%q)", writesAfter-writesBefore, degBefore)
	}

	if degBefore != "" && degAfter == "" {
		r.stats.recoveries++
	}
	if degAfter != "" {
		r.stats.degradedSteps++
	}

	// Determine whether the batch was committed cleanly (no disk error, no
	// backpressure drop, no degraded drop, no series-cap drop) so the
	// reference oracle stays exact.
	r.store.metaMu.RLock()
	var committedSeq uint64
	if degAfter == "" && errAfter == errBefore && bpAfter == bpBefore && degDropAfter == degDropBefore && capDropAfter == capDropBefore && (!backoffActive || degBefore == "") {
		if r.store.activeSpool != nil && r.store.activeSpool.hasTS {
			committedSeq = r.store.activeSpool.segmentSeq
		} else if len(r.store.pendingSpools) > pendingBefore {
			committedSeq = r.store.pendingSpools[len(r.store.pendingSpools)-1].spool.segmentSeq
		}
	}
	r.store.metaMu.RUnlock()

	if committedSeq != 0 {
		for _, ef := range expected {
			if ef.tsMs >= oooFloor && ef.tsMs <= futureCeil {
				r.oracle.record(ef.seriesKey, ef.tsMs, ef.val, committedSeq)
			}
		}
	}

	r.recordTrace(fmt.Sprintf("step=%d record deg=%q->%q writes=%d->%d fault=%s",
		step, degBefore, degAfter, writesBefore, writesAfter, r.faults.currentMode()))
}

func (r *dstRunner) stepAdvanceClock(step int) {
	choices := []time.Duration{
		10 * time.Second,
		30 * time.Second, // exact HistoryENOSPCBackoff boundary
		2 * time.Minute,  // exact HistorySpoolInterval age trigger
		5 * time.Minute,
		16 * time.Minute, // crosses 15m coalesce epoch + 30s grace
		35 * time.Minute, // pushes past OOO / moves toward retention expiry
	}
	d := choices[r.rng.IntN(len(choices))]
	next := r.clock.Advance(d)
	r.recordTrace(fmt.Sprintf("step=%d clock +%s -> %s", step, d, next.Format(time.RFC3339)))
}

func (r *dstRunner) stepSealPending(step int) {
	// Occasionally force-rotate an active spool before sealing so seals happen
	// reliably even before 2m age elapsed.
	r.store.metaMu.Lock()
	var discardRef *fileRef
	if len(r.store.pendingSpools) == 0 && r.store.activeSpool != nil && r.store.activeSpool.hasTS {
		discardRef, _ = r.store.rotateActiveSpoolLocked("age")
	}
	r.store.metaMu.Unlock()
	if discardRef != nil {
		r.mgr.releaseFileRefs(discardRef)
	}

	job, ok := r.mgr.claimPendingSpool()
	if !ok {
		r.recordTrace(fmt.Sprintf("step=%d seal_pending noop", step))
		return
	}

	spoolSeq := job.spool.segmentSeq
	modeBefore := r.faults.currentMode()
	segsBefore := r.countSealedSegments()
	evictPassesBefore := r.mgr.evictionPasses.Load()

	// Track seal attempts via a fresh per-step counter on open calls when
	// verifying EIO zero-retry policy.
	r.faults.mu.Lock()
	opensBefore := r.faults.openCalls
	r.faults.mu.Unlock()

	slots := r.mgr.sealSlotsFor(job.spool)
	r.mgr.sealPendingSpool(job, slots)

	r.faults.mu.Lock()
	opensAfter := r.faults.openCalls
	r.faults.mu.Unlock()

	segsAfter := r.countSealedSegments()
	degAfter := r.mgr.DegradedError()
	evictPassesAfter := r.mgr.evictionPasses.Load()

	if r.hasSealedSeq(spoolSeq) {
		r.stats.sealsSucceeded++
	} else {
		r.stats.sealsFailed++
		// Pending spool was discarded on exhausted ENOSPC or EIO.
		r.oracle.markSpoolDiscarded(spoolSeq)

		// Invariant: EIO must perform zero retries and immediately set io_error.
		if modeBefore == dstFaultIO {
			if degAfter != degradedReasonIOError {
				r.failf(step, "seal_pending", "EIO during seal left degraded_disk_error=%q, want %q", degAfter, degradedReasonIOError)
			}
			if evictPassesAfter != evictPassesBefore {
				r.failf(step, "seal_pending", "EIO during seal unexpectedly triggered %d eviction passes (want 0 retries)", evictPassesAfter-evictPassesBefore)
			}
		}
		// Invariant: Pinned ENOSPC/EDQUOT must attempt eviction reclaim and enter disk_full.
		if modeBefore == dstFaultENOSPCPinned || modeBefore == dstFaultQuota {
			if degAfter != degradedReasonDiskFull {
				r.failf(step, "seal_pending", "%s during seal left degraded_disk_error=%q, want %q", modeBefore, degAfter, degradedReasonDiskFull)
			}
			if evictPassesAfter <= evictPassesBefore {
				r.failf(step, "seal_pending", "%s during seal did not invoke eviction reclaim before retry", modeBefore)
			}
		}
	}

	r.recordTrace(fmt.Sprintf("step=%d seal seq=%d mode=%s opens=%d segs=%d->%d deg=%q",
		step, spoolSeq, modeBefore, opensAfter-opensBefore, segsBefore, segsAfter, degAfter))
}

func (r *dstRunner) stepCoalesceRun(step int) {
	job, ok := r.mgr.claimCoalesceRun()
	if !ok {
		r.recordTrace(fmt.Sprintf("step=%d coalesce noop", step))
		return
	}

	inputSeqs := make([]uint64, len(job.run))
	for i, seg := range job.run {
		inputSeqs[i] = seg.segmentSeq
	}
	modeBefore := r.faults.currentMode()

	okCoalesced := r.mgr.coalesceRun(job)
	if okCoalesced {
		r.stats.coalescesSucceeded++
	} else {
		r.stats.coalescesFailed++
		// Invariant: on ENOSPC/EIO coalesce failure, every L0 input segment
		// MUST remain intact, non-deleted, and unpinned (coalescing == false).
		r.store.metaMu.RLock()
		present := make(map[uint64]*sealedSegment, len(r.store.sealedSegments))
		for _, seg := range r.store.sealedSegments {
			present[seg.segmentSeq] = seg
		}
		for _, seq := range inputSeqs {
			seg, exists := present[seq]
			if !exists || seg.isDeleted() {
				r.store.metaMu.RUnlock()
				r.failf(step, "coalesce_run", "failed coalesce (%s) lost input L0 segment seq=%d", modeBefore, seq)
			}
			if seg.coalescing {
				r.store.metaMu.RUnlock()
				r.failf(step, "coalesce_run", "failed coalesce (%s) left segment seq=%d pinned with coalescing=true", modeBefore, seq)
			}
		}
		r.store.metaMu.RUnlock()
	}

	r.recordTrace(fmt.Sprintf("step=%d coalesce inputs=%v mode=%s ok=%v", step, inputSeqs, modeBefore, okCoalesced))
}

func (r *dstRunner) stepMaintenancePass(step int) {
	retBefore := r.obs.evictionCount("retention")
	r.mgr.runMaintenancePass()
	retAfter := r.obs.evictionCount("retention")
	if retAfter > retBefore {
		r.stats.retentionReaps += int(retAfter - retBefore)
	}
	r.recordTrace(fmt.Sprintf("step=%d maintenance reaped=%d live=%d pendingUnlink=%d",
		step, retAfter-retBefore, r.mgr.budget.GlobalLiveTotal(), r.mgr.budget.GlobalPendingUnlink()))
}

func (r *dstRunner) stepEvictDiskCap(step int) {
	capBytes := r.mgr.budget.Cap()
	r.mgr.runEviction(capBytes)

	// Invariant: after eviction with no coalescing-pinned segments, either live
	// usage is <= cap or zero evictable sealed segments remain.
	r.store.metaMu.RLock()
	evictable := 0
	for _, seg := range r.store.sealedSegments {
		if seg != nil && !seg.isDeleted() && !seg.coalescing {
			evictable++
		}
	}
	r.store.metaMu.RUnlock()

	if live := r.mgr.budget.GlobalLiveTotal(); live > capBytes && evictable > 0 {
		r.failf(step, "evict_disk_cap", "after runEviction(cap=%d), GlobalLiveTotal=%d still exceeds cap with %d evictable segments",
			capBytes, live, evictable)
	}
	r.recordTrace(fmt.Sprintf("step=%d evict cap=%d live=%d evictable=%d", step, capBytes, r.mgr.budget.GlobalLiveTotal(), evictable))
}

func (r *dstRunner) stepToggleFault(step int) {
	// Bias ~45% toward clearing faults so the store regularly recovers and seals.
	roll := r.rng.IntN(100)
	switch {
	case roll < 45:
		r.faults.clear()
	case roll < 60:
		// Reclaim-sensitive ENOSPC: headroom tight enough to fail first attempt
		// on seal or spool write, recoverable once eviction unlinks old files.
		r.faults.arm(dstFaultENOSPCReclaim, "", int64(r.rng.IntN(2048)), 0)
		r.stats.enospcEvents++
	case roll < 74:
		ops := []string{"", "spool_write", "seal_write", "seal_rename", "coalesce_rename"}
		op := ops[r.rng.IntN(len(ops))]
		r.faults.arm(dstFaultENOSPCPinned, op, 0, 0)
		r.stats.enospcEvents++
	case roll < 82:
		r.faults.arm(dstFaultQuota, "", 0, 0)
		r.stats.enospcEvents++
	case roll < 91:
		ops := []string{"", "spool_write", "seal_write", "seal_rename", "coalesce_rename"}
		op := ops[r.rng.IntN(len(ops))]
		r.faults.arm(dstFaultIO, op, 0, 0)
		r.stats.ioEvents++
	default:
		r.faults.arm(dstFaultTransientUnlink, "", 0, 1+r.rng.IntN(3))
		r.stats.unlinkFaultEvents++
	}
	r.recordTrace(fmt.Sprintf("step=%d fault -> %s (target=%q)", step, r.faults.currentMode(), r.faults.targetOp))
}

func (r *dstRunner) stepSnapshotQuery(step int, now time.Time) {
	// Occasionally release an already-pinned snapshot after verifying it still
	// reads cleanly even after intervening evictions/coalesces/purges.
	if len(r.pinned) > 0 && r.rng.IntN(2) == 0 {
		ps := r.pinned[0]
		r.pinned = r.pinned[1:]
		func() {
			defer ps.snap.Release()
			r.verifyPinnedSnapshot(step, "snapshot_query_release", ps)
		}()
		if used := ps.mem.GlobalUsed(); used != 0 {
			r.failf(step, "snapshot_query_release", "BytePool leaked %d bytes after pinned snapshot Release", used)
		}
	}

	nowMs := now.UnixMilli()
	mint := nowMs - r.mgr.cfg.HistoryRetention.Milliseconds()
	maxt := nowMs + config.HistoryMaxFutureSkew.Milliseconds()
	snap, err := r.store.Snapshot(mint, maxt)
	if err != nil {
		r.failf(step, "snapshot_query", "Store.Snapshot: %v", err)
	}
	ps := dstPinnedSnap{
		snap:   snap,
		mem:    limit.NewBytePool(8 << 20),
		oracle: r.oracle.clone(),
		mint:   mint,
		maxt:   maxt,
	}
	pinned := false
	defer func() {
		if !pinned {
			ps.snap.Release()
		}
	}()
	r.verifyPinnedSnapshot(step, "snapshot_query", ps)
	r.stats.snapshotQueries++

	// Keep up to 2 snapshots pinned across subsequent mutations to exercise
	// deferred unlinking via fileRef refcounts.
	if len(r.pinned) < 2 && r.rng.IntN(3) == 0 {
		r.pinned = append(r.pinned, ps)
		pinned = true
		r.stats.pinnedSnapshots++
		r.recordTrace(fmt.Sprintf("step=%d snapshot pinned (active_pins=%d)", step, len(r.pinned)))
		return
	}
	ps.snap.Release()
	pinned = true // already released cleanly above
	if used := ps.mem.GlobalUsed(); used != 0 {
		r.failf(step, "snapshot_query", "BytePool leaked %d bytes after snapshot Release", used)
	}
	r.recordTrace(fmt.Sprintf("step=%d snapshot queried & released", step))
}

func (r *dstRunner) verifyPinnedSnapshot(step int, action string, ps dstPinnedSnap) {
	mem := ps.mem
	type scannedSeries struct {
		hdr SeriesHeader
		ref ChunkRef
	}
	var scanned []scannedSeries

	err := ps.snap.ScanSeries(context.Background(), ScanRequest{Mem: mem}, func(hdr SeriesHeader, ref ChunkRef) error {
		scanned = append(scanned, scannedSeries{hdr: hdr, ref: ref})
		return nil
	})
	if err != nil {
		r.failf(step, action, "ScanSeries: %v", err)
	}
	if used := mem.GlobalUsed(); used > chunkReadaheadBudgetBytes {
		r.failf(step, action, "BytePool exceeded read-ahead budget after ScanSeries: %d > %d", used, chunkReadaheadBudgetBytes)
	}

	effMint := ps.mint
	if ps.snap.effRetentionMs != nil && *ps.snap.effRetentionMs > effMint {
		effMint = *ps.snap.effRetentionMs
	}

	for _, sc := range scanned {
		// Verify canonical sorted label ordering.
		for i := 1; i < len(sc.hdr.Labels); i++ {
			if sc.hdr.Labels[i-1].Name >= sc.hdr.Labels[i].Name {
				r.failf(step, action, "non-canonical labels in snapshot header: %+v", sc.hdr.Labels)
			}
		}

		chunks, readErr := ps.snap.ReadChunks(context.Background(), sc.ref, mem)
		if readErr != nil {
			r.failf(step, action, "ReadChunks(%s): %v", sc.hdr.Metric, readErr)
		}

		sKey := canonicalLabelsKey(sc.hdr.Labels)

		// Merge float samples across chunks by timestamp using SegmentSeq LWW
		// semantics, matching ReadSnapshot's contract.
		type lwwFloat struct {
			valBits uint64
			segSeq  uint64
		}
		mergedFloats := make(map[int64]lwwFloat)

		for _, ch := range chunks {
			chk, decErr := chunkenc.FromData(ch.Encoding, ch.Data)
			if decErr != nil {
				if ch.Release != nil {
					ch.Release()
				}
				r.failf(step, action, "chunkenc.FromData(%s): %v", sc.hdr.Metric, decErr)
			}
			var prevTS int64
			hasPrev := false
			it := chk.Iterator(nil)
			for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
				switch vt {
				case chunkenc.ValFloat:
					ts, v := it.At()
					if hasPrev && ts < prevTS {
						r.failf(step, action, "non-monotonic float timestamps %d -> %d within chunk of %s", prevTS, ts, sc.hdr.Metric)
					}
					prevTS = ts
					hasPrev = true
					if ts >= effMint && ts <= ps.maxt {
						prev, seen := mergedFloats[ts]
						if !seen || ch.SegmentSeq >= prev.segSeq {
							mergedFloats[ts] = lwwFloat{
								valBits: math.Float64bits(v),
								segSeq:  ch.SegmentSeq,
							}
						}
						r.stats.snapshotSamplesChecked++
					}
				case chunkenc.ValHistogram:
					ts, _ := it.AtHistogram(nil)
					if ts >= effMint && ts <= ps.maxt {
						r.stats.snapshotSamplesChecked++
					}
				case chunkenc.ValFloatHistogram:
					ts, _ := it.AtFloatHistogram(nil)
					if ts >= effMint && ts <= ps.maxt {
						r.stats.snapshotSamplesChecked++
					}
				}
			}
			if itErr := it.Err(); itErr != nil {
				if ch.Release != nil {
					ch.Release()
				}
				r.failf(step, action, "chunk iterator error in %s: %v", sc.hdr.Metric, itErr)
			}
			if ch.Release != nil {
				ch.Release()
			}
		}
		if used := mem.GlobalUsed(); used > chunkReadaheadBudgetBytes {
			r.failf(step, action, "BytePool exceeded read-ahead budget after ReadChunks: %d > %d", used, chunkReadaheadBudgetBytes)
		}

		// Verify every returned sample against the point-in-time oracle:
		// zero phantom samples and exact LWW bit-pattern match.
		if ps.oracle != nil {
			for ts, got := range mergedFloats {
				wantBits, exists := ps.oracle.latest(sKey, ts)
				if !exists {
					r.failf(step, action, "phantom float sample for %s@%d (bits %016x) not present in oracle",
						sc.hdr.Metric, ts, got.valBits)
				}
				if got.valBits != wantBits {
					r.failf(step, action, "float value corruption for %s@%d: got bits %016x, want %016x",
						sc.hdr.Metric, ts, got.valBits, wantBits)
				}
			}
		}
	}
}

func (r *dstRunner) stepPurgeStore(step int) {
	r.store.Purge()
	r.oracle.purge()
	r.maxEvictedUntilSincePurge = 0
	r.stats.purges++

	// Invariant: Purge resets backoff immediately (degradedUntilNs == 0),
	// clears active/pending/sealed metadata, and drops diskEvictedUntilMs to 0.
	if reason, active := r.mgr.degrade.isDegraded(r.clock.Now()); reason != "" && active {
		r.failf(step, "purge_store", "Purge did not reset degraded backoff for reason=%q", reason)
	}
	st := r.mgr.Status(r.clock.Now())
	if st.SegmentCount != 0 || st.TruncatedByDiskCap || st.EffectiveRetentionStartMs != nil {
		r.failf(step, "purge_store", "post-Purge status not clean: %+v", st)
	}
	if used := r.mgr.seriesBudget.usedSeries(); used != 0 {
		r.failf(step, "purge_store", "post-Purge spoolSeriesBudget.usedSeries = %d, want 0", used)
	}
	if buf := r.mgr.Stats().ActiveBufferBytes; buf != 0 {
		r.failf(step, "purge_store", "post-Purge ActiveBufferBytes = %d, want 0", buf)
	}

	// When no snapshots are pinned and no transient unlink failures exist,
	// Purge must leave zero files on disk and zero accounted budget bytes.
	if len(r.pinned) == 0 && r.failedUnlinkCount() == 0 {
		if tot := r.mgr.budget.GlobalTotal(); tot != 0 {
			r.failf(step, "purge_store", "post-Purge GlobalTotal = %d, want 0 (no pins, no failed unlinks)", tot)
		}
		if files := r.listWorkspaceFiles(); len(files) != 0 {
			r.failf(step, "purge_store", "post-Purge workspace/ still has files: %v", files)
		}
	}

	r.recordTrace(fmt.Sprintf("step=%d purge pins=%d failedUnlinks=%d", step, len(r.pinned), r.failedUnlinkCount()))
}

// stepRecoveryCycle explicitly tests the ENOSPC -> backoff -> insufficient-space
// probe refusal -> space restoration -> recovery probe success path.
func (r *dstRunner) stepRecoveryCycle(step int) {
	// 1. Force pinned ENOSPC on spool_write so the store enters disk_full.
	r.faults.arm(dstFaultENOSPCPinned, "", 0, 0)
	r.stats.enospcEvents++
	r.stepRecordBatch(step, r.clock.Now())
	if deg := r.mgr.DegradedError(); deg == "" {
		// If activeSpool already existed and needed rotation or another batch to
		// trigger a write, seal any pending spool to trigger ENOSPC cleanly.
		r.stepSealPending(step)
	}
	if deg := r.mgr.DegradedError(); deg == "" {
		r.recordTrace(fmt.Sprintf("step=%d recovery_cycle skipped (not degraded)", step))
		r.faults.clear()
		return
	}

	// 2. Advance 15s (still inside 30s backoff) and confirm zero disk writes.
	r.clock.Advance(15 * time.Second)
	writesBefore := r.faults.writeCount()
	r.stepRecordBatch(step, r.clock.Now())
	if r.faults.writeCount() != writesBefore {
		r.failf(step, "recovery_cycle", "writes occurred during 30s backoff window")
	}

	// 3. Advance +16s (past 30s backoff) while statFS freeBytes < 2*effSpoolMax:
	// probe MUST fail free-space check without writing, staying degraded.
	r.clock.Advance(16 * time.Second)
	writesBefore = r.faults.writeCount()
	r.stepRecordBatch(step, r.clock.Now())
	if r.faults.writeCount() != writesBefore {
		r.failf(step, "recovery_cycle", "recovery probe wrote to disk despite insufficient statFS free space")
	}
	if deg := r.mgr.DegradedError(); deg == "" {
		r.failf(step, "recovery_cycle", "recovery probe cleared degraded state despite insufficient statFS free space")
	}

	// 4. Clear faults (restoring virtual free space >= 2*effSpoolMax), advance
	// past the extended 30s backoff, and confirm probe recovers cleanly!
	r.faults.clear()
	r.clock.Advance(config.HistoryENOSPCBackoff + time.Second)
	r.stepRecordBatch(step, r.clock.Now())
	if deg := r.mgr.DegradedError(); deg != "" {
		r.failf(step, "recovery_cycle", "recovery probe failed to clear degraded state after space restored: %q", deg)
	}
	r.recordTrace(fmt.Sprintf("step=%d recovery_cycle recovered cleanly", step))
}

// stepEIOCycle explicitly verifies that an EIO fault during sealing performs
// zero retries, transitions immediately to degraded_disk_error="io_error",
// discards the unsealable spool cleanly, and recovers once healthy after backoff.
func (r *dstRunner) stepEIOCycle(step int) {
	// Ensure we have a clean non-empty spool ready to seal.
	r.faults.clear()
	if r.mgr.DegradedError() != "" {
		r.clock.Advance(config.HistoryENOSPCBackoff + time.Second)
	}
	r.stepRecordBatch(step, r.clock.Now())

	// Arm EIO on seal_write and seal: stepSealPending asserts zero retries and
	// degraded_disk_error == "io_error".
	r.faults.arm(dstFaultIO, "seal_write", 0, 0)
	r.stats.ioEvents++
	r.stepSealPending(step)

	// Clear EIO, advance past 30s backoff, and confirm recovery probe succeeds.
	r.faults.clear()
	r.clock.Advance(config.HistoryENOSPCBackoff + time.Second)
	r.stepRecordBatch(step, r.clock.Now())
	if deg := r.mgr.DegradedError(); deg != "" {
		r.failf(step, "eio_cycle", "failed to recover from EIO degraded state: %q", deg)
	}
	r.recordTrace(fmt.Sprintf("step=%d eio_cycle verified zero-retry & recovered", step))
}

func (r *dstRunner) checkInvariants(step int, action string) {
	now := r.clock.Now()
	nowMs := now.UnixMilli()

	// 1. Disk budget conservation & non-negativity.
	used := r.mgr.budget.GlobalUsed()
	reserved := r.mgr.budget.GlobalReserved()
	total := r.mgr.budget.GlobalTotal()
	live := r.mgr.budget.GlobalLiveTotal()
	pendingUnlink := r.mgr.budget.GlobalPendingUnlink()

	if used < 0 || reserved < 0 || total < 0 || live < 0 || pendingUnlink < 0 {
		r.failf(step, action, "negative diskBudget counter: used=%d reserved=%d total=%d live=%d pendingUnlink=%d",
			used, reserved, total, live, pendingUnlink)
	}
	if total != used+reserved {
		r.failf(step, action, "diskBudget GlobalTotal=%d != used(%d)+reserved(%d)", total, used, reserved)
	}
	if live+pendingUnlink != total {
		r.failf(step, action, "diskBudget conservation broken: live(%d)+pendingUnlink(%d)=%d != total(%d)",
			live, pendingUnlink, live+pendingUnlink, total)
	}

	// 2. Spool series budget conservation & store metadata consistency.
	r.store.metaMu.RLock()
	active := r.store.activeSpool
	pending := slices.Clone(r.store.pendingSpools)
	sealed := slices.Clone(r.store.sealedSegments)
	evictedUntil := r.store.diskEvictedUntilMs
	evictionsTotal := r.store.diskCapEvictionsTotal
	hasRetained := r.store.hasRetainedSamples
	oldestRetained := r.store.oldestRetainedSampleMs
	r.store.metaMu.RUnlock()

	usedSeries := r.mgr.seriesBudget.usedSeries()
	if usedSeries < 0 || usedSeries > r.mgr.seriesBudget.capSeries {
		r.failf(step, action, "spoolSeriesBudget out of range: used=%d cap=%d", usedSeries, r.mgr.seriesBudget.capSeries)
	}
	if active == nil && usedSeries != 0 {
		r.failf(step, action, "spoolSeriesBudget leaked %d series with nil activeSpool", usedSeries)
	}
	if active != nil && usedSeries != active.reservedSeries {
		r.failf(step, action, "spoolSeriesBudget used=%d != activeSpool.reservedSeries=%d", usedSeries, active.reservedSeries)
	}

	// 3. Sealed segment ordering, cleanliness, and live accounting.
	expectedLivePaths := make(map[string]int64)
	if active != nil && active.fileRef != nil {
		expectedLivePaths[active.relPath] = active.fileRef.accountedBytes()
	}
	for _, pe := range pending {
		if pe == nil || pe.spool == nil || pe.spool.fileRef == nil {
			r.failf(step, action, "nil entry in store.pendingSpools")
		}
		if pe.sealing {
			r.failf(step, action, "pendingSpool seq=%d stuck with sealing=true at quiescent boundary", pe.spool.segmentSeq)
		}
		expectedLivePaths[pe.spool.relPath] = pe.spool.fileRef.accountedBytes()
	}

	var prevSeq uint64
	for i, seg := range sealed {
		if seg == nil || seg.isDeleted() {
			r.failf(step, action, "nil or deleted segment at sealedSegments[%d]", i)
		}
		if seg.coalescing {
			r.failf(step, action, "segment seq=%d stuck with coalescing=true at quiescent boundary", seg.segmentSeq)
		}
		if i > 0 && seg.segmentSeq <= prevSeq {
			r.failf(step, action, "sealedSegments not strictly ascending: [%d]=%d <= [%d]=%d", i, seg.segmentSeq, i-1, prevSeq)
		}
		prevSeq = seg.segmentSeq
		if seg.file != nil {
			expectedLivePaths[seg.relPath] = seg.file.accountedBytes()
		}
	}

	// Live byte conservation against tracked fileRefs.
	var sumLiveTracked int64
	for _, sz := range expectedLivePaths {
		sumLiveTracked += sz
	}
	if live != sumLiveTracked {
		r.failf(step, action, "GlobalLiveTotal=%d != sum(tracked live fileRefs)=%d", live, sumLiveTracked)
	}

	// 4. On-disk workspace reconciliation: zero orphan .tmp files (outside
	// failed unlinks already queued on diskEvictor for retry), exact disk match
	// when no snapshots are pinned and no unlinks are queued for retry.
	diskFiles := r.listWorkspaceFiles()
	failedPaths := r.failedUnlinkPaths()
	for rel := range diskFiles {
		if strings.HasSuffix(rel, ".tmp") {
			if _, queued := failedPaths[rel]; !queued {
				r.failf(step, action, "orphan temp file leaked on disk: %s", rel)
			}
		}
	}
	if len(r.pinned) == 0 && len(failedPaths) == 0 {
		if pendingUnlink != 0 {
			r.failf(step, action, "GlobalPendingUnlink=%d with zero pinned snapshots and zero failedUnlinks", pendingUnlink)
		}
		if reserved != 0 {
			r.failf(step, action, "GlobalReserved=%d at quiescent boundary", reserved)
		}
		if len(diskFiles) != len(expectedLivePaths) {
			r.failf(step, action, "on-disk file count=%d != tracked live count=%d (disk=%v tracked=%v)",
				len(diskFiles), len(expectedLivePaths), diskFiles, expectedLivePaths)
		}
		var diskSum int64
		for rel, sz := range diskFiles {
			if _, ok := expectedLivePaths[rel]; !ok {
				r.failf(step, action, "untracked orphan file on disk: %s (%d bytes)", rel, sz)
			}
			diskSum += sz
		}
		if used != diskSum {
			r.failf(step, action, "GlobalUsed=%d != actual on-disk workspace bytes=%d", used, diskSum)
		}
	}

	// 5. Monotonic diskEvictedUntilMs watermark & future-skew clamping.
	if evictedUntil < r.maxEvictedUntilSincePurge {
		r.failf(step, action, "diskEvictedUntilMs regressed: %d < %d", evictedUntil, r.maxEvictedUntilSincePurge)
	}
	if evictedUntil > r.maxEvictedUntilSincePurge {
		r.maxEvictedUntilSincePurge = evictedUntil
	}
	if evictedUntil > nowMs {
		r.failf(step, action, "diskEvictedUntilMs=%d exceeded nowMs=%d (future-skew clamping broken)", evictedUntil, nowMs)
	}
	if evictionsTotal < r.maxEvictionsTotal {
		r.failf(step, action, "DiskCapEvictionsTotal regressed: %d < %d", evictionsTotal, r.maxEvictionsTotal)
	}
	if evictionsTotal > r.maxEvictionsTotal {
		r.maxEvictionsTotal = evictionsTotal
	}

	// 6. Status(now) mathematical invariants & fixed low-cardinality error enum.
	st := r.mgr.Status(now)
	switch st.DegradedDiskError {
	case "", degradedReasonDiskFull, degradedReasonIOError, degradedReasonDirUnwritable:
	default:
		r.failf(step, action, "non-enum DegradedDiskError=%q", st.DegradedDiskError)
	}
	if st.SegmentCount != len(sealed) {
		r.failf(step, action, "Status.SegmentCount=%d != len(sealedSegments)=%d", st.SegmentCount, len(sealed))
	}
	wantRet := computeRetentionStatus(nowMs, r.mgr.cfg.HistoryRetention.Milliseconds(), evictedUntil, hasRetained, oldestRetained)
	if st.TruncatedByDiskCap != wantRet.truncatedByDiskCap {
		r.failf(step, action, "Status.TruncatedByDiskCap=%v != expected %v", st.TruncatedByDiskCap, wantRet.truncatedByDiskCap)
	}
	if st.EffectiveRetentionStartMs != nil {
		start := *st.EffectiveRetentionStartMs
		if start > nowMs {
			r.failf(step, action, "EffectiveRetentionStartMs=%d > nowMs=%d", start, nowMs)
		}
		if start < evictedUntil {
			r.failf(step, action, "EffectiveRetentionStartMs=%d < diskEvictedUntilMs=%d", start, evictedUntil)
		}
	}

	// 7. Content-free logging invariant: zero raw label values or metric names.
	logText := r.logs.String()
	for _, needle := range []string{dstLeakCanaryName, dstLeakCanaryValue, "dst_metric_", "dst-pod-"} {
		if strings.Contains(logText, needle) {
			r.failf(step, action, "raw label/metric needle %q leaked into Manager logs:\n%s", needle, logText)
		}
	}
}

func (r *dstRunner) recordStepDigest(step int, action string) {
	st := r.mgr.Status(r.clock.Now())
	line := fmt.Sprintf("%d|%s|%d|%s|%d|%d|%d|%d|%v\n",
		step, action, r.clock.Now().UnixMilli(), st.DegradedDiskError,
		st.SegmentCount, st.DiskCapEvictionsTotal,
		r.mgr.budget.GlobalLiveTotal(), r.mgr.budget.GlobalPendingUnlink(),
		st.TruncatedByDiskCap)
	_, _ = r.digestHash.h.Write([]byte(line))
}

func (r *dstRunner) countSealedSegments() int {
	r.store.metaMu.RLock()
	defer r.store.metaMu.RUnlock()
	return len(r.store.sealedSegments)
}

func (r *dstRunner) hasSealedSeq(seq uint64) bool {
	r.store.metaMu.RLock()
	defer r.store.metaMu.RUnlock()
	for _, seg := range r.store.sealedSegments {
		if seg != nil && seg.segmentSeq >= seq && seg.segmentSeq < seq+spoolSeqStride {
			return true
		}
	}
	return false
}

func (r *dstRunner) droppedCount(reason string) uint64 {
	r.obs.mu.Lock()
	defer r.obs.mu.Unlock()
	return r.obs.droppedSamp[reason]
}

func (r *dstRunner) failedUnlinkCount() int {
	r.mgr.evictor.mu.Lock()
	defer r.mgr.evictor.mu.Unlock()
	return len(r.mgr.evictor.failedUnlinks)
}

func (r *dstRunner) failedUnlinkPaths() map[string]struct{} {
	r.mgr.evictor.mu.Lock()
	defer r.mgr.evictor.mu.Unlock()
	if len(r.mgr.evictor.failedUnlinks) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(r.mgr.evictor.failedUnlinks))
	for _, f := range r.mgr.evictor.failedUnlinks {
		if f != nil && f.relPath != "" {
			out[f.relPath] = struct{}{}
		}
	}
	return out
}

func (r *dstRunner) listWorkspaceFiles() map[string]int64 {
	wsDir := filepath.Join(r.dataDir, workspaceDirname)
	out := make(map[string]int64)
	_ = filepath.WalkDir(wsDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		rel, relErr := filepath.Rel(r.dataDir, p)
		if relErr != nil {
			return nil
		}
		fi, statErr := d.Info()
		if statErr != nil {
			return nil
		}
		out[filepath.ToSlash(rel)] = fi.Size()
		return nil
	})
	return out
}

// TestSpoolDST runs the in-process seeded deterministic simulation against
// internal/history spool rotation, sealing, coalescing, disk-cap eviction,
// retention reaping, snapshot pinning, purge, and ENOSPC/EDQUOT/EIO
// degradation + recovery.
//
// Reproduce any failing seed with:
//
//	go test -race ./internal/history -run TestSpoolDST -seed=<N>
//	CARDISCOPE_DST_SEED=<N> go test -race ./internal/history -run TestSpoolDST
func TestSpoolDST(t *testing.T) {
	seeds := resolveDSTSeeds(t)
	steps := resolveDSTSteps(t)
	if steps < 200 {
		t.Fatalf("dst-steps=%d must be >= 200", steps)
	}

	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			start := time.Now()
			runner := newDSTRunner(t, seed, steps)
			stats := runner.run()
			elapsed := time.Since(start)

			t.Logf("seed=%d steps=%d elapsed=%v digest=%016x records=%d seals=%d/%d coalesces=%d/%d evictions=%d reaps=%d enospc=%d io=%d unlinkFaults=%d recoveries=%d snapshots=%d samples=%d purges=%d",
				seed, stats.steps, elapsed.Round(time.Millisecond), stats.digest,
				stats.records, stats.sealsSucceeded, stats.sealsFailed,
				stats.coalescesSucceeded, stats.coalescesFailed,
				stats.evictions, stats.retentionReaps,
				stats.enospcEvents, stats.ioEvents, stats.unlinkFaultEvents,
				stats.recoveries, stats.snapshotQueries, stats.snapshotSamplesChecked, stats.purges)

			// Ensure the simulation genuinely exercised all core fault/lifecycle paths.
			if stats.sealsSucceeded == 0 {
				t.Fatalf("seed=%d: simulation sealed 0 spools", seed)
			}
			if stats.enospcEvents == 0 || stats.ioEvents == 0 {
				t.Fatalf("seed=%d: simulation did not inject ENOSPC (%d) and EIO (%d) faults", seed, stats.enospcEvents, stats.ioEvents)
			}
			if stats.recoveries == 0 {
				t.Fatalf("seed=%d: simulation exercised 0 degraded->healthy recoveries", seed)
			}
			if stats.snapshotQueries == 0 {
				t.Fatalf("seed=%d: simulation exercised 0 ReadSnapshot queries", seed)
			}
		})
	}
}

// TestSpoolDSTDeterministicReplay verifies AC2 directly: executing the exact
// same seed twice in fresh Managers produces byte-identical step transcripts
// and final digests.
func TestSpoolDSTDeterministicReplay(t *testing.T) {
	const seed uint64 = 20261208
	const steps = 200

	r1 := newDSTRunner(t, seed, steps)
	s1 := r1.run()

	r2 := newDSTRunner(t, seed, steps)
	s2 := r2.run()

	if s1 != s2 {
		t.Fatalf("non-deterministic replay for seed=%d:\nrun1=%+v\nrun2=%+v", seed, s1, s2)
	}
}

// TestSpoolDSTConcurrentRace exercises the real background worker goroutines
// (NewManager with active seal/coalesce/evict/maintenance workers) alongside
// concurrent Record, ForceSeal, Snapshot, Status, and Purge calls under seeded
// ENOSPC/EIO/unlink fault injection to prove race-freedom under -race.
func TestSpoolDSTConcurrentRace(t *testing.T) {
	const seed uint64 = 9001
	clock := newDSTVirtualClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	faults := newDSTFaultModel()
	obs := newRecordingHistoryObserver()
	logs := &lockedBuffer{}

	cfg := config.Defaults()
	cfg.DataDir = t.TempDir()
	cfg.HistoryRetention = time.Hour
	cfg.HistoryMaxDiskBytes = dstDiskCapBytes
	cfg.MaxSeriesGlobal = 2048

	mgr, err := NewManager(ManagerOptions{
		Config:     cfg,
		Observer:   obs,
		Logger:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})),
		Now:        clock.Now,
		FaultHooks: faults.hooks(),
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	store, err := mgr.Open()
	if err != nil {
		_ = mgr.Close()
		t.Fatalf("mgr.Open: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup

	// Concurrent reader goroutine: continuously takes snapshots, reads chunks,
	// and checks Status invariants while writers/workers/faults mutate the store.
	readerDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		mem := limit.NewBytePool(4 << 20)
		for {
			select {
			case <-readerDone:
				return
			default:
			}
			now := clock.Now()
			st := mgr.Status(now)
			switch st.DegradedDiskError {
			case "", degradedReasonDiskFull, degradedReasonIOError, degradedReasonDirUnwritable:
			default:
				t.Errorf("concurrent non-enum DegradedDiskError=%q", st.DegradedDiskError)
				return
			}
			snap, snapErr := store.Snapshot(now.UnixMilli()-time.Hour.Milliseconds(), now.UnixMilli()+time.Minute.Milliseconds())
			if snapErr != nil {
				if !errors.Is(snapErr, errStoreClosed) {
					t.Errorf("concurrent Snapshot: %v", snapErr)
				}
				return
			}
			_ = snap.ScanSeries(ctx, ScanRequest{Mem: mem}, func(_ SeriesHeader, _ ChunkRef) error {
				return nil
			})
			snap.Release()
		}
	}()

	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	for step := range 80 {
		now := clock.Now()
		switch step % 8 {
		case 0, 1, 2:
			b := makeTestFloatBatch("", now, []pipeline.LabelPair{
				{Name: "__name__", Value: fmt.Sprintf("dst_race_metric_%d", step%4)},
				{Name: "pod", Value: fmt.Sprintf("race-pod-%02d", rng.IntN(16))},
				{Name: dstLeakCanaryName, Value: dstLeakCanaryValue},
			}, []pipeline.FloatSample{{TimestampMs: now.UnixMilli(), Value: float64(step)}})
			store.Record(ctx, pipeline.EvaluatedBatch{Input: b}, pipeline.ForwardResult{Accepted: true}, nil)
		case 3:
			clock.Advance(2 * time.Minute)
			_ = store.ForceSeal(ctx)
		case 4:
			if rng.IntN(2) == 0 {
				faults.arm(dstFaultENOSPCPinned, "", 0, 0)
			} else {
				faults.arm(dstFaultIO, "seal_write", 0, 0)
			}
		case 5:
			clock.Advance(35 * time.Second)
		case 6:
			faults.clear()
			clock.Advance(35 * time.Second)
		case 7:
			if rng.IntN(3) == 0 {
				store.Purge()
			} else {
				mgr.runMaintenancePass()
			}
		}
	}

	close(readerDone)
	wg.Wait()

	faults.clear()
	if err := mgr.Close(); err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	if strings.Contains(logs.String(), dstLeakCanaryValue) {
		t.Fatalf("canary value leaked into concurrent logs:\n%s", logs.String())
	}
}
