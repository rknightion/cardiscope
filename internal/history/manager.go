// SPDX-License-Identifier: Apache-2.0

// Package history manages ephemeral scratch-disk storage, OS-level lockfile
// and free-space safety, and atomic disk-budget accounting for rolling metric
// sample history.
package history

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

const (
	lockFilename        = ".cardiscope.lock"
	sentinelFilename    = ".cardiscope-scratch"
	sentinelTmpFilename = ".cardiscope-scratch.tmp"
	workspaceDirname    = "workspace"
	sentinelMagic       = "cardiscope-scratch-v1"
	runDirPrefix        = "run-"

	maxSentinelBytes            = 4096
	minExplicitFreeBytes uint64 = 64 << 20 // 64 MiB
	minDefaultFreeBytes  uint64 = 16 << 20 // 16 MiB

	defaultMaintenanceInterval = 30 * time.Second
	closeDrainGraceTimeout     = 500 * time.Millisecond
)

var (
	errUnsafeScratchDir = errors.New("unsafe history scratch directory")
	errLockContended    = errors.New("history scratch directory is locked by another process")
	errStoreAlreadyOpen = errors.New("history: store already open")
	errStoreDraining    = errors.New("history: store still draining")
	errManagerClosed    = errors.New("history: manager closed")

	// Injectable hooks for deterministic unit tests of free-space clamping,
	// Linux tmpfs handling, lock contention races, and atomic sentinel updates.
	statFSFn              = statFS
	lockFileExclusiveNBFn = lockFileExclusiveNB
	writeSentinelTmpFn    = writeSentinelTmp
)

type fsStats struct {
	freeBytes uint64
	isTmpfs   bool
}

type scratchSentinel struct {
	Magic string `json:"magic"`
	PID   int    `json:"pid"`
}

// ManagerOptions configures a scratch-disk history Manager.
type ManagerOptions struct {
	Config     config.Config
	Observer   selfobs.HistoryObserver
	Logger     *slog.Logger
	Now        func() time.Time
	FaultHooks *StorageFaultHooks
}

// ManagerStats reports global scratch-disk usage, effective cap, and active
// write buffer bytes for self-observability gauges.
type ManagerStats struct {
	DiskUsedBytes     int64
	DiskCapBytes      int64
	ActiveBufferBytes int64
}

// Status reports the workspace's history retention, disk usage, and health
// fields matching SummaryResponse.history in the HTTP API.
type Status struct {
	Enabled                    bool   `json:"enabled"`
	StorageMode                string `json:"storage_mode"`
	ConfiguredRetentionSeconds int64  `json:"configured_retention_seconds"`
	EffectiveRetentionStartMs  *int64 `json:"effective_retention_start_ms"`
	EffectiveRetentionSeconds  int64  `json:"effective_retention_seconds"`
	DiskUsedBytes              int64  `json:"disk_used_bytes"`
	DiskCapBytes               int64  `json:"disk_cap_bytes"`
	DiskCapEvictionsTotal      uint64 `json:"disk_cap_evictions_total"`
	TruncatedByDiskCap         bool   `json:"truncated_by_disk_cap"`
	DegradedDiskError          string `json:"degraded_disk_error"`
	SegmentCount               int    `json:"segment_count"`
}

// Manager owns the verified scratch directory lifecycle, OS lockfile, sentinel,
// global atomic disk budget, shared Zstd codec pool, and background seal,
// coalesce, eviction, and retention workers for rolling metric sample history.
type Manager struct {
	cfg           config.Config
	obs           selfobs.HistoryObserver
	logger        *slog.Logger
	nowFn         func() time.Time
	faultHooks    *StorageFaultHooks
	manualWorkers bool

	enabled         bool
	degradedError   string
	explicitDataDir bool

	parentDir  string
	runDirName string
	rootDir    string
	root       *os.Root
	lockFile   *os.File

	budget       *diskBudget
	seriesBudget *spoolSeriesBudget
	zstdPool     *zstdCodecPool
	evictor      *diskEvictor
	degrade      *diskDegradation

	activeBufferBytes atomic.Int64

	// storeMu guards the workspace Store's open, close, and drain state.
	storeMu     sync.Mutex
	storeClosed bool
	store       *Store
	opening     bool
	draining    *Store

	// sealSlots holds one token per history_max_concurrent_seals slot. Every
	// seal or coalesce takes one; a seal of more than
	// sealSharedSlotMaxPartitions partitions takes them all, so it runs alone.
	// sealSlotsAllMu serialises all-slot acquisitions so two of them never
	// each hold part of the pool.
	sealSlots      chan struct{}
	sealSlotsAllMu sync.Mutex
	// sealPartitionThreshold overrides defaultSealPartitionThreshold and
	// sealHook observes (slots held, slots free) as each seal starts; both are
	// set only by tests, before the first Record.
	sealPartitionThreshold int
	sealHook               func(slotsHeld, slotsFree int)

	workerCtx           context.Context
	workerCancel        context.CancelFunc
	workNotify          chan struct{}
	evictNeeded         atomic.Bool
	evictionPasses      atomic.Int64
	workerWg            sync.WaitGroup
	maintenanceInterval time.Duration

	closeMu sync.Mutex
	closed  bool
}

// NewManager initialises the scratch-disk history directory, acquires its
// exclusive non-blocking lock before writing the scratch sentinel, sweeps dead
// sibling run-* directories in default temp mode, and computes the clamped
// disk cap.
//
// When HistoryRetention is 0, NewManager returns a disabled Manager without
// creating any files or directories. When -data-dir is unset and the default
// temporary directory is unwritable or has less than 16 MiB free, NewManager
// degrades gracefully to disabled mode with DegradedError() == "dir_unwritable".
// Explicit -data-dir errors and unsafe directory states (symlinks, loose
// permissions, or non-empty foreign directories) always fail closed.
func NewManager(opts ManagerOptions) (*Manager, error) {
	obs := opts.Observer
	if obs == nil {
		obs = selfobs.NopHistoryObserver{}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	cfg := opts.Config
	if cfg.HistoryRetention < 0 {
		return nil, fmt.Errorf("invalid history retention %v: must be >= 0", cfg.HistoryRetention)
	}
	manualWorkers := opts.FaultHooks != nil && opts.FaultHooks.ManualWorkers
	if cfg.HistoryRetention == 0 {
		return &Manager{
			cfg:           cfg,
			obs:           obs,
			logger:        logger,
			nowFn:         nowFn,
			faultHooks:    opts.FaultHooks,
			manualWorkers: manualWorkers,
			enabled:       false,
			budget:        newDiskBudget(0),
		}, nil
	}
	if cfg.HistoryMaxDiskBytes < 0 {
		return nil, fmt.Errorf("invalid history max disk bytes %d: must be >= 0", cfg.HistoryMaxDiskBytes)
	}
	if cfg.HistoryMaxDiskBytes == 0 {
		cfg.HistoryMaxDiskBytes = config.DefaultHistoryMaxDiskBytes
	}

	var (
		m   *Manager
		err error
	)
	if strings.TrimSpace(cfg.DataDir) == "" {
		m, err = initDefaultManager(cfg, obs, logger, nowFn, opts.FaultHooks)
	} else {
		m, err = initExplicitManager(cfg, obs, logger, nowFn, opts.FaultHooks)
	}
	if err != nil {
		return nil, err
	}
	m.faultHooks = opts.FaultHooks
	m.manualWorkers = manualWorkers
	if m.enabled {
		m.initRuntime(cfg, nowFn, !manualWorkers)
	}
	return m, nil
}

func newDegradedManager(cfg config.Config, obs selfobs.HistoryObserver, logger *slog.Logger, nowFn func() time.Time, reason string) *Manager {
	obs.ObserveDiskError("init")
	logger.Warn("history disabled because default scratch directory is unavailable; set -data-dir to a writable path or pass -history-retention=0s",
		"degraded_disk_error", reason,
	)
	return &Manager{
		cfg:           cfg,
		obs:           obs,
		logger:        logger,
		nowFn:         nowFn,
		enabled:       false,
		degradedError: reason,
		budget:        newDiskBudget(0),
	}
}

func initDefaultManager(cfg config.Config, obs selfobs.HistoryObserver, logger *slog.Logger, nowFn func() time.Time, hooks *StorageFaultHooks) (*Manager, error) {
	parentDir, err := defaultScratchParentDir()
	if err != nil {
		return newDegradedManager(cfg, obs, logger, nowFn, degradedReasonDirUnwritable), nil
	}
	if err := ensureDefaultScratchParent(parentDir); err != nil {
		if errors.Is(err, errUnsafeScratchDir) {
			return nil, fmt.Errorf("default history scratch directory failed safety check: %w", err)
		}
		if isUnwritableErr(err) || classifyDiskError(err) != "" {
			return newDegradedManager(cfg, obs, logger, nowFn, degradedReasonDirUnwritable), nil
		}
		return nil, fmt.Errorf("prepare default history scratch parent: %w", err)
	}

	// Reclaim dead sibling runs before inspecting free space so leftover
	// scratch files from a crashed process do not cause a false degraded-mode
	// decision or artificially low disk cap.
	sweepDeadSiblings(parentDir, "", logger)

	fsInfo, err := hooks.statFS(parentDir)
	if err != nil {
		if isUnwritableErr(err) {
			return newDegradedManager(cfg, obs, logger, nowFn, degradedReasonDirUnwritable), nil
		}
		return nil, fmt.Errorf("inspect default history scratch filesystem: %w", err)
	}
	effectiveCap, degrade, err := computeEffectiveDiskCap(cfg, fsInfo, false, logger)
	if err != nil {
		return nil, err
	}
	if degrade {
		return newDegradedManager(cfg, obs, logger, nowFn, degradedReasonDirUnwritable), nil
	}

	runUUID, err := newRunUUID()
	if err != nil {
		return nil, err
	}
	runDirName := runDirPrefix + runUUID
	runDir := filepath.Join(parentDir, runDirName)
	if err := os.Mkdir(runDir, 0o700); err != nil {
		if isUnwritableErr(err) || classifyDiskError(err) != "" {
			return newDegradedManager(cfg, obs, logger, nowFn, degradedReasonDirUnwritable), nil
		}
		return nil, fmt.Errorf("create history run directory: %w", err)
	}

	cleanupRunDir := func() {
		_ = os.Remove(runDir)
	}

	root, err := openVerifiedRoot(runDir)
	if err != nil {
		cleanupRunDir()
		return nil, fmt.Errorf("verify history run directory: %w", err)
	}

	// Lock-before-sentinel order: acquire .cardiscope.lock exclusively BEFORE
	// writing .cardiscope-scratch so a concurrent sibling sweeper can never
	// observe a valid sentinel on an unlocked run directory during setup.
	lockFile, err := root.OpenFile(lockFilename, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		_ = root.Close()
		cleanupRunDir()
		if isUnwritableErr(err) || classifyDiskError(err) != "" {
			return newDegradedManager(cfg, obs, logger, nowFn, degradedReasonDirUnwritable), nil
		}
		return nil, fmt.Errorf("create history lockfile: %w", err)
	}
	if err := lockFileExclusiveNBFn(lockFile); err != nil {
		// Never unlink lockFilename when lock acquisition fails: another
		// process may hold the lock on this inode even if we created it.
		_ = lockFile.Close()
		_ = root.Close()
		return nil, fmt.Errorf("acquire history lockfile: %w", err)
	}

	if err := writeSentinel(root); err != nil {
		_ = unlockFile(lockFile)
		_ = lockFile.Close()
		_ = root.Remove(lockFilename)
		_ = root.Close()
		cleanupRunDir()
		if isUnwritableErr(err) || classifyDiskError(err) != "" {
			return newDegradedManager(cfg, obs, logger, nowFn, degradedReasonDirUnwritable), nil
		}
		return nil, fmt.Errorf("write history sentinel: %w", err)
	}
	if err := root.Mkdir(workspaceDirname, 0o700); err != nil {
		_ = unlockFile(lockFile)
		_ = lockFile.Close()
		_ = root.Remove(sentinelFilename)
		_ = root.Remove(lockFilename)
		_ = root.Close()
		cleanupRunDir()
		if isUnwritableErr(err) || classifyDiskError(err) != "" {
			return newDegradedManager(cfg, obs, logger, nowFn, degradedReasonDirUnwritable), nil
		}
		return nil, fmt.Errorf("create history workspace directory: %w", err)
	}

	return &Manager{
		cfg:             cfg,
		obs:             obs,
		logger:          logger,
		nowFn:           nowFn,
		enabled:         true,
		explicitDataDir: false,
		parentDir:       parentDir,
		runDirName:      runDirName,
		rootDir:         runDir,
		root:            root,
		lockFile:        lockFile,
		budget:          newDiskBudget(effectiveCap),
	}, nil
}

func initExplicitManager(cfg config.Config, obs selfobs.HistoryObserver, logger *slog.Logger, nowFn func() time.Time, hooks *StorageFaultHooks) (*Manager, error) {
	dataDir := filepath.Clean(cfg.DataDir)

	fi, err := os.Lstat(dataDir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			if isUnwritableErr(err) {
				return nil, fmt.Errorf("explicit -data-dir is unwritable (set a writable -data-dir or -history-retention=0s): %w", err)
			}
			return nil, fmt.Errorf("stat explicit -data-dir: %w", err)
		}
		if mkErr := os.MkdirAll(dataDir, 0o700); mkErr != nil {
			if isUnwritableErr(mkErr) {
				return nil, fmt.Errorf("explicit -data-dir is unwritable (set a writable -data-dir or -history-retention=0s): %w", mkErr)
			}
			return nil, fmt.Errorf("create explicit -data-dir: %w", mkErr)
		}
	} else {
		if fi.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("explicit -data-dir must not be a symlink: %w", errUnsafeScratchDir)
		}
		if !fi.IsDir() {
			return nil, fmt.Errorf("explicit -data-dir is not a directory: %w", errUnsafeScratchDir)
		}
	}

	root, err := openVerifiedRoot(dataDir)
	if err != nil {
		if isUnwritableErr(err) {
			return nil, fmt.Errorf("explicit -data-dir is unwritable (set a writable -data-dir or -history-retention=0s): %w", err)
		}
		return nil, fmt.Errorf("verify explicit -data-dir: %w", err)
	}

	// Lock-before-sentinel order: open and acquire .cardiscope.lock FIRST,
	// tracking whether we created it so fail-closed abort never leaves a stray
	// lockfile inside a foreign directory.
	createdLock := false
	lockFile, err := root.OpenFile(lockFilename, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			lfi, lstatErr := root.Lstat(lockFilename)
			if lstatErr != nil {
				_ = root.Close()
				return nil, fmt.Errorf("stat history lockfile in -data-dir: %w", lstatErr)
			}
			if !lfi.Mode().IsRegular() {
				_ = root.Close()
				return nil, fmt.Errorf("history lockfile in -data-dir is not a regular file: %w", errUnsafeScratchDir)
			}
			lockFile, err = root.OpenFile(lockFilename, os.O_RDWR, 0o600)
		}
		if err != nil {
			_ = root.Close()
			if isUnwritableErr(err) {
				return nil, fmt.Errorf("explicit -data-dir is unwritable (set a writable -data-dir or -history-retention=0s): %w", err)
			}
			return nil, fmt.Errorf("open history lockfile in -data-dir: %w", err)
		}
	} else {
		createdLock = true
	}

	if err := lockFileExclusiveNBFn(lockFile); err != nil {
		// Never unlink lockFilename when lock acquisition fails: another
		// process may hold the lock on this inode even if we created it.
		_ = lockFile.Close()
		_ = root.Close()
		return nil, fmt.Errorf("acquire history lockfile in -data-dir: %w", err)
	}

	abortLocked := func(cause error) (*Manager, error) {
		_ = unlockFile(lockFile)
		_ = lockFile.Close()
		if createdLock {
			_ = root.Remove(lockFilename)
		}
		_ = root.Close()
		return nil, cause
	}

	validSentinel, err := hasValidSentinel(root)
	if err != nil {
		return abortLocked(fmt.Errorf("read history sentinel in -data-dir: %w", err))
	}
	if !validSentinel {
		okEmpty, emptyErr := isSafeEmptyExplicitDir(root)
		if emptyErr != nil {
			return abortLocked(fmt.Errorf("inspect explicit -data-dir contents: %w", emptyErr))
		}
		if !okEmpty {
			return abortLocked(fmt.Errorf("refusing to use non-empty -data-dir without a valid %s sentinel (use an empty directory or pass -history-retention=0s): %w", sentinelFilename, errUnsafeScratchDir))
		}
	} else {
		// Reclaim every prior non-marker entry (a crashed run's workspace/,
		// a sessions/ tree left by a pre-#117 build, temp files) before
		// measuring available disk space so a previously full explicit
		// scratch directory can recover cleanly on restart.
		if err := wipeNonMarkerEntries(root); err != nil {
			return abortLocked(fmt.Errorf("wipe prior history scratch data: %w", err))
		}
	}

	fsInfo, err := hooks.statFS(dataDir)
	if err != nil {
		return abortLocked(fmt.Errorf("inspect explicit -data-dir filesystem: %w", err))
	}
	effectiveCap, _, err := computeEffectiveDiskCap(cfg, fsInfo, true, logger)
	if err != nil {
		return abortLocked(err)
	}

	if err := writeSentinel(root); err != nil {
		return abortLocked(fmt.Errorf("write history sentinel in -data-dir: %w", err))
	}
	if !validSentinel {
		if err := root.RemoveAll(workspaceDirname); err != nil {
			return abortLocked(fmt.Errorf("wipe prior history workspace directory: %w", err))
		}
	}
	if err := root.Mkdir(workspaceDirname, 0o700); err != nil {
		return abortLocked(fmt.Errorf("create history workspace directory: %w", err))
	}
	if err := root.Chmod(workspaceDirname, 0o700); err != nil {
		return abortLocked(fmt.Errorf("enforce permissions on history workspace directory: %w", err))
	}

	return &Manager{
		cfg:             cfg,
		obs:             obs,
		logger:          logger,
		nowFn:           nowFn,
		enabled:         true,
		explicitDataDir: true,
		rootDir:         dataDir,
		root:            root,
		lockFile:        lockFile,
		budget:          newDiskBudget(effectiveCap),
	}, nil
}

func (m *Manager) initRuntime(cfg config.Config, nowFn func() time.Time, startWorkers bool) {
	m.cfg = cfg
	m.nowFn = nowFn
	m.seriesBudget = newSpoolSeriesBudget(m.maxSeries())
	m.zstdPool = newZstdCodecPool()
	m.evictor = &diskEvictor{}
	m.degrade = &diskDegradation{}
	m.sealSlots = make(chan struct{}, config.HistoryMaxConcurrentSeals)
	for range config.HistoryMaxConcurrentSeals {
		m.sealSlots <- struct{}{}
	}
	m.maintenanceInterval = defaultMaintenanceInterval
	m.workerCtx, m.workerCancel = context.WithCancel(context.Background())
	m.workNotify = make(chan struct{}, config.HistoryMaxConcurrentSeals)
	if startWorkers {
		m.startWorkers()
	}
}

func (m *Manager) checkFreeSpaceForProbe(effectiveSpoolMaxBytes int64) (bool, error) {
	return checkFreeSpaceForProbeWith(m.rootDir, effectiveSpoolMaxBytes, m.faultHooks.statFS)
}

func (m *Manager) now() time.Time {
	if m != nil && m.nowFn != nil {
		return m.nowFn()
	}
	return time.Now()
}

// maxSeries returns -max-series, the workspace series cap that sizes the spool
// series budget, the spool size triggers, and the segment series cap.
func (m *Manager) maxSeries() int {
	if m.cfg.MaxSeriesGlobal > 0 {
		return m.cfg.MaxSeriesGlobal
	}
	return config.DefaultMaxSeries
}

// maxSegmentSeries returns max_segment_series = 2 * max_series.
func (m *Manager) maxSegmentSeries() int {
	return 2 * m.maxSeries()
}

// effectiveSpoolMaxBytes returns the compressed spool rotation cap for the
// clamped disk cap and -max-series.
func (m *Manager) effectiveSpoolMaxBytes() int64 {
	return computeEffectiveSpoolMaxBytes(m.budget.Cap(), m.maxSeries())
}

// wipeNonMarkerEntries removes every entry of root other than the lockfile and
// the sentinel. It stops at the first failure, leaving both markers so a later
// startup can retry.
func wipeNonMarkerEntries(root *os.Root) error {
	entries, err := readRootDirEntries(root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == lockFilename || name == sentinelFilename {
			continue
		}
		if err := root.RemoveAll(name); err != nil {
			return err
		}
	}
	return nil
}

func computeEffectiveDiskCap(cfg config.Config, fsInfo fsStats, isExplicit bool, logger *slog.Logger) (effectiveCap int64, degrade bool, err error) {
	if cfg.HistoryMaxDiskBytes <= 0 {
		return 0, false, fmt.Errorf("invalid history max disk bytes %d: must be > 0", cfg.HistoryMaxDiskBytes)
	}
	if isExplicit && fsInfo.freeBytes < minExplicitFreeBytes {
		return 0, false, fmt.Errorf("explicit -data-dir filesystem has less than 64 MiB free space (free up space, choose another -data-dir, or pass -history-retention=0s)")
	}
	if !isExplicit && fsInfo.freeBytes < minDefaultFreeBytes {
		return 0, true, nil
	}

	configuredCap := uint64(cfg.HistoryMaxDiskBytes)

	if fsInfo.isTmpfs && !cfg.HistoryMaxDiskSet {
		halfFree := fsInfo.freeBytes / 2
		capU64 := min(uint64(config.HistoryTmpfsDefaultCapBytes), halfFree, configuredCap)
		if !isExplicit && capU64 < minDefaultFreeBytes {
			return 0, true, nil
		}
		effectiveCap = clampUint64ToInt64(capU64)
		logger.Warn("history scratch directory is on tmpfs; clamping disk cap to protect container memory",
			"effective_disk_cap_bytes", effectiveCap,
		)
		return effectiveCap, false, nil
	}

	eightyPct := (fsInfo.freeBytes/5)*4 + ((fsInfo.freeBytes%5)*4)/5
	capU64 := configuredCap
	if eightyPct < configuredCap {
		capU64 = eightyPct
		effectiveCap = clampUint64ToInt64(capU64)
		if !isExplicit && capU64 < minDefaultFreeBytes {
			return 0, true, nil
		}
		logger.Warn("history disk cap clamped to 80% of available filesystem space",
			"configured_disk_cap_bytes", cfg.HistoryMaxDiskBytes,
			"effective_disk_cap_bytes", effectiveCap,
		)
		return effectiveCap, false, nil
	}

	effectiveCap = clampUint64ToInt64(capU64)
	return effectiveCap, false, nil
}

func clampUint64ToInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

func newRunUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate scratch run uuid: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40 // RFC 9562 version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 9562 variant 10xx
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func writeSentinel(root *os.Root) error {
	if fi, err := root.Lstat(sentinelFilename); err == nil {
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("%w: %s is not a regular file", errUnsafeScratchDir, sentinelFilename)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	data, err := json.Marshal(scratchSentinel{
		Magic: sentinelMagic,
		PID:   os.Getpid(),
	})
	if err != nil {
		return err
	}

	// Write to a sibling temp file and atomically rename over .cardiscope-scratch
	// so a crash or write failure never truncates an existing valid sentinel.
	if err := writeSentinelTmpFn(root, data); err != nil {
		_ = root.Remove(sentinelTmpFilename)
		return err
	}
	if err := root.Rename(sentinelTmpFilename, sentinelFilename); err != nil {
		_ = root.Remove(sentinelTmpFilename)
		return err
	}
	return nil
}

func writeSentinelTmp(root *os.Root, data []byte) error {
	if fi, err := root.Lstat(sentinelTmpFilename); err == nil {
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("%w: %s is not a regular file", errUnsafeScratchDir, sentinelTmpFilename)
		}
		if rmErr := root.Remove(sentinelTmpFilename); rmErr != nil {
			return rmErr
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	f, err := root.OpenFile(sentinelTmpFilename, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func hasValidSentinel(root *os.Root) (bool, error) {
	fi, err := root.Lstat(sentinelFilename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if !fi.Mode().IsRegular() {
		return false, nil
	}
	f, err := root.Open(sentinelFilename)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(io.LimitReader(f, maxSentinelBytes+1))
	if err != nil {
		return false, err
	}
	if len(data) > maxSentinelBytes {
		return false, nil
	}
	var s scratchSentinel
	if err := json.Unmarshal(data, &s); err != nil {
		return false, nil
	}
	return s.Magic == sentinelMagic, nil
}

func readRootDirEntries(root *os.Root) ([]os.DirEntry, error) {
	f, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return f.ReadDir(-1)
}

func isRootSubdirEmpty(root *os.Root, name string) (bool, error) {
	fi, err := root.Lstat(name)
	if err != nil {
		return false, err
	}
	if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		return false, nil
	}
	f, err := root.Open(name)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	entries, err := f.ReadDir(1)
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	return len(entries) == 0, nil
}

func isSafeEmptyExplicitDir(root *os.Root) (bool, error) {
	entries, err := readRootDirEntries(root)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == lockFilename {
			continue
		}
		if name == workspaceDirname {
			empty, err := isRootSubdirEmpty(root, name)
			if err != nil || !empty {
				return false, err
			}
			continue
		}
		return false, nil
	}
	return true, nil
}

// sweepDeadSiblings reclaims crashed or SIGKILL-terminated sibling run-*
// directories under the verified default temp parent without touching live
// instances, symlinks, or foreign directories.
func sweepDeadSiblings(parentDir, selfRunName string, logger *slog.Logger) {
	parentRoot, err := openVerifiedRoot(parentDir)
	if err != nil {
		return
	}
	defer func() { _ = parentRoot.Close() }()

	entries, err := readRootDirEntries(parentRoot)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if (selfRunName != "" && name == selfRunName) || !strings.HasPrefix(name, runDirPrefix) {
			continue
		}
		if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
			continue
		}
		sweepOneSibling(parentRoot, parentDir, name, logger)
	}
}

func sweepOneSibling(parentRoot *os.Root, parentDir, name string, logger *slog.Logger) {
	sibPath := filepath.Join(parentDir, name)
	owned, err := isDirOwnedByCurrentUser(sibPath)
	if err != nil || !owned {
		return
	}
	sibRoot, err := openVerifiedRoot(sibPath)
	if err != nil {
		return
	}

	// Pre-check that the sentinel exists before opening or locking
	// .cardiscope.lock so we never contend with a starting sibling (which
	// acquires its lock before writing the sentinel) or a cleanly closing
	// sibling (which removes its sentinel before unlocking). We still re-verify
	// sentinel contents authoritatively after acquiring the exclusive lock.
	sfi, err := sibRoot.Lstat(sentinelFilename)
	if err != nil || !sfi.Mode().IsRegular() {
		_ = sibRoot.Close()
		return
	}

	// Open .cardiscope.lock without O_CREATE: a missing lockfile means either
	// a directory mid-creation before lock acquisition or a foreign directory.
	lfi, err := sibRoot.Lstat(lockFilename)
	if err != nil || !lfi.Mode().IsRegular() {
		_ = sibRoot.Close()
		return
	}
	sibLock, err := sibRoot.OpenFile(lockFilename, os.O_RDWR, 0)
	if err != nil {
		_ = sibRoot.Close()
		return
	}
	if err := lockFileExclusiveNBFn(sibLock); err != nil {
		_ = sibLock.Close()
		_ = sibRoot.Close()
		return
	}

	validSentinel, err := hasValidSentinel(sibRoot)
	if err != nil || !validSentinel {
		_ = unlockFile(sibLock)
		_ = sibLock.Close()
		_ = sibRoot.Close()
		return
	}

	// Phase 1: Remove all non-marker entries (workspace/, temp files, etc.)
	// first. If any removal fails, leave BOTH .cardiscope-scratch and
	// .cardiscope.lock intact so a future startup sweep can retry cleanup.
	children, err := readRootDirEntries(sibRoot)
	if err != nil {
		if logger != nil {
			logger.Warn("dead history scratch sibling inspection failed; preserving recovery markers for retry",
				"degraded_disk_error", classifyDiskError(err),
			)
		}
		_ = unlockFile(sibLock)
		_ = sibLock.Close()
		_ = sibRoot.Close()
		return
	}
	for _, child := range children {
		childName := child.Name()
		if childName == lockFilename || childName == sentinelFilename {
			continue
		}
		if rmErr := sibRoot.RemoveAll(childName); rmErr != nil {
			if logger != nil {
				logger.Warn("dead history scratch sibling cleanup incomplete; preserving recovery markers for retry",
					"degraded_disk_error", classifyDiskError(rmErr),
				)
			}
			_ = unlockFile(sibLock)
			_ = sibLock.Close()
			_ = sibRoot.Close()
			return
		}
	}

	// Phase 2: All non-marker data is gone. Remove .cardiscope-scratch while
	// still holding sibLock, then unlock and close sibLock strictly before
	// removing .cardiscope.lock and closing sibRoot (Windows safety).
	if rmErr := sibRoot.Remove(sentinelFilename); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		_ = unlockFile(sibLock)
		_ = sibLock.Close()
		_ = sibRoot.Close()
		return
	}

	_ = unlockFile(sibLock)
	_ = sibLock.Close()
	_ = sibRoot.Remove(lockFilename)
	_ = sibRoot.Close()
	_ = parentRoot.Remove(name)
}

// newScratchFileRef constructs a ref-counted scratch file handle rooted inside
// Manager's verified os.Root and accounted against Manager's atomic diskBudget.
func (m *Manager) newScratchFileRef(relPath string, liveRefs *atomic.Int64, onZeroLive func()) *fileRef {
	return newFileRefWithHooks(m.root, relPath, m.budget, liveRefs, onZeroLive, m.faultHooks)
}

// Enabled reports whether scratch-disk history storage is active.
func (m *Manager) Enabled() bool {
	if m == nil {
		return false
	}
	return m.enabled
}

// DegradedError returns the fixed low-cardinality startup or runtime disk
// degradation reason ("", "dir_unwritable", "disk_full", or "io_error").
func (m *Manager) DegradedError() string {
	if m == nil {
		return ""
	}
	if m.enabled && m.degrade != nil {
		return m.degrade.reasonString()
	}
	return m.degradedError
}

// Stats returns global scratch-disk usage, effective disk cap, and active
// buffer bytes for self-observability gauges.
func (m *Manager) Stats() ManagerStats {
	if m == nil || !m.enabled || m.budget == nil {
		return ManagerStats{}
	}
	bufBytes := m.activeBufferBytes.Load()
	if bufBytes < 0 {
		bufBytes = 0
	}
	return ManagerStats{
		DiskUsedBytes:     m.budget.GlobalUsed(),
		DiskCapBytes:      m.budget.Cap(),
		ActiveBufferBytes: bufBytes,
	}
}

// Open creates the workspace Store under <scratch-root>/workspace/. It returns
// (nil, nil) when history is disabled. A second Open while the store is open,
// or while a closed store still drains pinned snapshots, fails cleanly.
func (m *Manager) Open() (*Store, error) {
	if m == nil || !m.enabled {
		return nil, nil
	}

	m.storeMu.Lock()
	if m.storeClosed {
		m.storeMu.Unlock()
		return nil, errManagerClosed
	}
	if m.draining != nil && !m.draining.isDraining() {
		m.draining = nil
	}
	if m.draining != nil {
		m.storeMu.Unlock()
		return nil, errStoreDraining
	}
	if m.store != nil || m.opening {
		m.storeMu.Unlock()
		return nil, errStoreAlreadyOpen
	}
	m.opening = true
	root := m.root
	m.storeMu.Unlock()

	releaseOpening := func() {
		m.storeMu.Lock()
		m.opening = false
		m.storeMu.Unlock()
	}

	dirRelPath := workspaceDirname
	if err := root.Mkdir(dirRelPath, 0o700); err != nil {
		if errors.Is(err, os.ErrExist) {
			fi, lstatErr := root.Lstat(dirRelPath)
			if lstatErr != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
				releaseOpening()
				return nil, fmt.Errorf("verify history workspace directory: %w", errUnsafeScratchDir)
			}
		} else {
			releaseOpening()
			return nil, fmt.Errorf("create history workspace directory: %w", err)
		}
	}

	storeCtx, storeCancel := context.WithCancel(m.workerCtx)
	st := &Store{
		mgr:         m,
		root:        root,
		dirRelPath:  dirRelPath,
		hasher:      newSeriesHasher(),
		storeCtx:    storeCtx,
		storeCancel: storeCancel,
		zeroLiveCh:  make(chan struct{}),
		sealWaitCh:  make(chan struct{}),
	}
	st.onZeroLive = func() {
		if st.closedAtomic.Load() && st.liveRefs.Load() == 0 {
			st.dirRemoveOnce.Do(func() {
				_ = root.Remove(dirRelPath)
				st.dirRemoved.Store(true)
				st.signalZeroLive()
			})
		}
	}

	m.storeMu.Lock()
	m.opening = false
	if m.storeClosed {
		m.storeMu.Unlock()
		storeCancel()
		_ = root.Remove(dirRelPath)
		return nil, errManagerClosed
	}
	m.store = st
	m.storeMu.Unlock()

	return st, nil
}

func (m *Manager) unregisterStore(s *Store) {
	if m == nil || s == nil {
		return
	}
	m.storeMu.Lock()
	if m.draining != nil && !m.draining.isDraining() {
		m.draining = nil
	}
	if m.store == s {
		m.store = nil
	}
	if s.isDraining() {
		m.draining = s
	}
	m.storeMu.Unlock()
}

func (m *Manager) pruneDraining() {
	if m == nil {
		return
	}
	m.storeMu.Lock()
	if m.draining != nil && !m.draining.isDraining() {
		m.draining = nil
	}
	m.storeMu.Unlock()
}

// openStore returns the open workspace Store, or nil.
func (m *Manager) openStore() *Store {
	if m == nil {
		return nil
	}
	m.storeMu.Lock()
	s := m.store
	m.storeMu.Unlock()
	return s
}

// Status returns the workspace's history retention, disk usage, and health
// snapshot matching SummaryResponse.history in the HTTP API. It handles a nil
// Manager and a Manager with no open Store cleanly.
func (m *Manager) Status(now time.Time) Status {
	if m == nil {
		return Status{
			Enabled:     false,
			StorageMode: "disabled",
		}
	}
	if now.IsZero() {
		now = m.now()
	}
	cfgRetSec := int64(m.cfg.HistoryRetention / time.Second)
	if !m.enabled {
		return Status{
			Enabled:                    false,
			StorageMode:                "disabled",
			ConfiguredRetentionSeconds: cfgRetSec,
			DiskCapBytes:               0,
			DegradedDiskError:          m.degradedError,
		}
	}
	s := m.openStore()
	if s == nil {
		degradedErr := m.DegradedError()
		if degradedErr == "" {
			degradedErr = degradedReasonDirUnwritable
		}
		return Status{
			Enabled:                    false,
			StorageMode:                "disabled",
			ConfiguredRetentionSeconds: cfgRetSec,
			DiskCapBytes:               0,
			DegradedDiskError:          degradedErr,
		}
	}

	s.metaMu.RLock()
	diskEvictedUntilMs := s.diskEvictedUntilMs
	evictionsTotal := s.diskCapEvictionsTotal
	hasRetained := s.hasRetainedSamples
	oldestRetained := s.oldestRetainedSampleMs
	segCount := 0
	for _, seg := range s.sealedSegments {
		if seg != nil && !seg.isDeleted() {
			segCount++
		}
	}
	s.metaMu.RUnlock()

	rs := computeRetentionStatus(
		now.UnixMilli(),
		m.cfg.HistoryRetention.Milliseconds(),
		diskEvictedUntilMs,
		hasRetained,
		oldestRetained,
	)

	return Status{
		Enabled:                    true,
		StorageMode:                "disk",
		ConfiguredRetentionSeconds: cfgRetSec,
		EffectiveRetentionStartMs:  rs.effectiveRetentionStartMs,
		EffectiveRetentionSeconds:  rs.effectiveRetentionSeconds,
		DiskUsedBytes:              m.budget.GlobalTotal(),
		DiskCapBytes:               m.budget.Cap(),
		DiskCapEvictionsTotal:      evictionsTotal,
		TruncatedByDiskCap:         rs.truncatedByDiskCap,
		DegradedDiskError:          m.DegradedError(),
		SegmentCount:               segCount,
	}
}

// Close stops background workers, closes the open Store, awaits detached
// file references, safely wipes ephemeral scratch contents, and releases the
// directory lockfile. In default temp mode it removes the run-<uuid> directory;
// in explicit -data-dir mode it wipes workspace/ and leaves -data-dir intact.
// Close is idempotent.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.closeMu.Lock()
	if m.closed || !m.enabled {
		m.closed = true
		m.closeMu.Unlock()
		return nil
	}
	m.closed = true
	m.closeMu.Unlock()

	// Prevent new Open calls before stopping workers and closing the store.
	m.storeMu.Lock()
	m.storeClosed = true
	m.storeMu.Unlock()

	if m.workerCancel != nil {
		m.workerCancel()
	}
	m.workerWg.Wait()

	// Close the open store outside m.storeMu.
	m.storeMu.Lock()
	open := m.store
	m.store = nil
	m.storeMu.Unlock()

	if open != nil {
		open.Close()
	}

	if m.evictor != nil {
		m.evictor.retryFailedUnlinks()
	}

	// Wait cleanly (with a bounded grace timeout so a caller that forgot to
	// release a ReadSnapshot cannot hang shutdown forever) for detached refs.
	// Check both m.draining and the store just closed so a concurrent
	// Store.Close() paused between s.metaMu.Unlock() and unregisterStore() is
	// never skipped.
	m.storeMu.Lock()
	drain := m.draining
	m.draining = nil
	m.storeMu.Unlock()
	if drain == nil || !drain.isDraining() {
		drain = nil
		if open != nil && open.isDraining() {
			drain = open
		}
	}

	if drain != nil {
		timer := time.NewTimer(closeDrainGraceTimeout)
		select {
		case <-drain.zeroLiveCh:
		case <-timer.C:
			if m.logger != nil {
				m.logger.Warn("history manager closing with pinned snapshot references still active")
			}
		}
		timer.Stop()
	}

	if m.evictor != nil {
		m.evictor.retryFailedUnlinks()
	}

	var firstErr error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	// In default temp mode, preserve recovery markers (.cardiscope-scratch and
	// .cardiscope.lock) if wiping workspace/ or non-marker scratch files fails
	// so a future startup sweep can retry cleanup.
	dataClean := true
	if m.root != nil {
		if err := m.root.RemoveAll(workspaceDirname); err != nil {
			dataClean = false
			recordErr(err)
		}
		if !m.explicitDataDir && dataClean {
			if err := wipeNonMarkerEntries(m.root); err != nil {
				dataClean = false
				recordErr(err)
			}
		}
		if !m.explicitDataDir && dataClean {
			if err := m.root.Remove(sentinelFilename); err != nil && !errors.Is(err, os.ErrNotExist) {
				dataClean = false
				recordErr(err)
			}
		}
	}

	if m.lockFile != nil {
		recordErr(unlockFile(m.lockFile))
		recordErr(m.lockFile.Close())
		m.lockFile = nil
	}

	if m.root != nil {
		if !m.explicitDataDir && dataClean {
			if err := m.root.Remove(lockFilename); err != nil && !errors.Is(err, os.ErrNotExist) {
				dataClean = false
				recordErr(err)
			}
		}
		recordErr(m.root.Close())
		m.root = nil
	}

	if !m.explicitDataDir && dataClean && m.parentDir != "" && m.runDirName != "" {
		if parentRoot, err := openVerifiedRoot(m.parentDir); err == nil {
			if rmErr := parentRoot.Remove(m.runDirName); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				recordErr(rmErr)
			}
			recordErr(parentRoot.Close())
		} else {
			recordErr(err)
		}
	}

	return firstErr
}
