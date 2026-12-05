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
	"path"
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
	sessionsDirname     = "sessions"
	sentinelMagic       = "cardiscope-scratch-v1"
	runDirPrefix        = "run-"

	maxSentinelBytes            = 4096
	minExplicitFreeBytes uint64 = 64 << 20 // 64 MiB
	minDefaultFreeBytes  uint64 = 16 << 20 // 16 MiB

	defaultMaintenanceInterval = 30 * time.Second
	closeDrainGraceTimeout     = 500 * time.Millisecond
	maxSessionUIDLen           = 128
)

var (
	errUnsafeScratchDir   = errors.New("unsafe history scratch directory")
	errLockContended      = errors.New("history scratch directory is locked by another process")
	errInvalidSessionUID  = errors.New("history: invalid session uid")
	errSessionAlreadyOpen = errors.New("history: session already open")
	errSessionDraining    = errors.New("history: session still draining")
	errManagerClosed      = errors.New("history: manager closed")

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
	Config   config.Config
	Observer selfobs.HistoryObserver
	Logger   *slog.Logger
	Now      func() time.Time
}

// ManagerStats reports global scratch-disk usage, effective cap, and active
// write buffer bytes for self-observability gauges.
type ManagerStats struct {
	DiskUsedBytes     int64
	DiskCapBytes      int64
	ActiveBufferBytes int64
}

// Status reports per-session history retention, disk usage, and health fields
// matching SummaryResponse.history in the HTTP API.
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
	cfg    config.Config
	obs    selfobs.HistoryObserver
	logger *slog.Logger
	nowFn  func() time.Time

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

	sessionsMu     sync.RWMutex
	sessionsClosed bool
	sessions       map[string]*SessionStore
	opening        map[string]struct{}
	draining       map[*SessionStore]struct{}
	rrCursor       int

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
	if cfg.HistoryRetention == 0 {
		return &Manager{
			cfg:     cfg,
			obs:     obs,
			logger:  logger,
			nowFn:   nowFn,
			enabled: false,
			budget:  newDiskBudget(0),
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
		m, err = initDefaultManager(cfg, obs, logger, nowFn)
	} else {
		m, err = initExplicitManager(cfg, obs, logger, nowFn)
	}
	if err != nil {
		return nil, err
	}
	if m.enabled {
		m.initRuntime(cfg, nowFn)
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

func initDefaultManager(cfg config.Config, obs selfobs.HistoryObserver, logger *slog.Logger, nowFn func() time.Time) (*Manager, error) {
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

	fsInfo, err := statFSFn(parentDir)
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
	if err := root.Mkdir(sessionsDirname, 0o700); err != nil {
		_ = unlockFile(lockFile)
		_ = lockFile.Close()
		_ = root.Remove(sentinelFilename)
		_ = root.Remove(lockFilename)
		_ = root.Close()
		cleanupRunDir()
		if isUnwritableErr(err) || classifyDiskError(err) != "" {
			return newDegradedManager(cfg, obs, logger, nowFn, degradedReasonDirUnwritable), nil
		}
		return nil, fmt.Errorf("create history sessions directory: %w", err)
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

func initExplicitManager(cfg config.Config, obs selfobs.HistoryObserver, logger *slog.Logger, nowFn func() time.Time) (*Manager, error) {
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
		// Reclaim prior crashed sessions/ and any leftover sentinel temp file
		// before measuring available disk space so a previously full explicit
		// scratch directory can recover cleanly on restart.
		_ = root.Remove(sentinelTmpFilename)
		if err := root.RemoveAll(sessionsDirname); err != nil {
			return abortLocked(fmt.Errorf("wipe prior history sessions directory: %w", err))
		}
	}

	fsInfo, err := statFSFn(dataDir)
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
		if err := root.RemoveAll(sessionsDirname); err != nil {
			return abortLocked(fmt.Errorf("wipe prior history sessions directory: %w", err))
		}
	}
	if err := root.Mkdir(sessionsDirname, 0o700); err != nil {
		return abortLocked(fmt.Errorf("create history sessions directory: %w", err))
	}
	if err := root.Chmod(sessionsDirname, 0o700); err != nil {
		return abortLocked(fmt.Errorf("enforce permissions on history sessions directory: %w", err))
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

func (m *Manager) initRuntime(cfg config.Config, nowFn func() time.Time) {
	m.cfg = cfg
	m.nowFn = nowFn
	m.seriesBudget = newSpoolSeriesBudget(cfg.MaxSeriesGlobal, cfg.MaxSeriesPerSession, cfg.MaxSessions)
	m.zstdPool = newZstdCodecPool()
	m.evictor = &diskEvictor{}
	m.degrade = &diskDegradation{}
	m.sessions = make(map[string]*SessionStore)
	m.opening = make(map[string]struct{})
	m.draining = make(map[*SessionStore]struct{})
	m.maintenanceInterval = defaultMaintenanceInterval
	m.startWorkers()
}

func (m *Manager) now() time.Time {
	if m != nil && m.nowFn != nil {
		return m.nowFn()
	}
	return time.Now()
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
		if name == sessionsDirname {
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

	// Phase 1: Remove all non-marker entries (sessions/, temp files, etc.)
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
func (m *Manager) newScratchFileRef(relPath, sessionUID string, liveRefs *atomic.Int64, onZeroLive func()) *fileRef {
	return newFileRef(m.root, relPath, sessionUID, m.budget, liveRefs, onZeroLive)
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

// validateSessionUID enforces that uid is a safe, non-empty single path
// segment suitable for creating sessions/<uid> on Linux, macOS, and Windows.
func validateSessionUID(uid string) error {
	if uid == "" || len(uid) > maxSessionUIDLen {
		return errInvalidSessionUID
	}
	if uid == "." || uid == ".." || uid[0] == '.' || uid[len(uid)-1] == '.' || strings.Contains(uid, "..") {
		return errInvalidSessionUID
	}
	for i := range len(uid) {
		c := uid[i]
		ok := (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.'
		if !ok {
			return errInvalidSessionUID
		}
	}
	base := uid
	if dot := strings.IndexByte(base, '.'); dot >= 0 {
		base = base[:dot]
	}
	switch strings.ToUpper(base) {
	case "CON", "PRN", "AUX", "NUL",
		"COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
		"LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9":
		return errInvalidSessionUID
	}
	return nil
}

// OpenSession creates an isolated scratch directory and SessionStore for uid.
// It returns (nil, nil) when history is disabled. Concurrent or duplicate opens
// for the same uid fail cleanly, and invalid or path-traversing uids are
// rejected before touching the filesystem.
func (m *Manager) OpenSession(uid string) (*SessionStore, error) {
	if m == nil || !m.enabled {
		return nil, nil
	}
	if err := validateSessionUID(uid); err != nil {
		return nil, err
	}

	m.sessionsMu.Lock()
	if m.sessionsClosed {
		m.sessionsMu.Unlock()
		return nil, errManagerClosed
	}
	for ds := range m.draining {
		if ds == nil || !ds.isDraining() {
			delete(m.draining, ds)
			continue
		}
		if ds.uid == uid {
			m.sessionsMu.Unlock()
			return nil, errSessionDraining
		}
	}
	if _, exists := m.sessions[uid]; exists {
		m.sessionsMu.Unlock()
		return nil, errSessionAlreadyOpen
	}
	if _, opening := m.opening[uid]; opening {
		m.sessionsMu.Unlock()
		return nil, errSessionAlreadyOpen
	}
	m.opening[uid] = struct{}{}
	root := m.root
	m.sessionsMu.Unlock()

	releaseOpening := func() {
		m.sessionsMu.Lock()
		delete(m.opening, uid)
		m.sessionsMu.Unlock()
	}

	dirRelPath := path.Join(sessionsDirname, uid)
	if err := root.Mkdir(dirRelPath, 0o700); err != nil {
		if errors.Is(err, os.ErrExist) {
			fi, lstatErr := root.Lstat(dirRelPath)
			if lstatErr != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
				releaseOpening()
				return nil, fmt.Errorf("verify history session directory: %w", errUnsafeScratchDir)
			}
		} else {
			releaseOpening()
			return nil, fmt.Errorf("create history session directory: %w", err)
		}
	}

	quota := m.seriesBudget.openSession()
	sessCtx, sessCancel := context.WithCancel(m.workerCtx)
	sess := &SessionStore{
		mgr:             m,
		root:            root,
		uid:             uid,
		dirRelPath:      dirRelPath,
		hasher:          newSeriesHasher(),
		staggerInterval: staggeredInitialSpoolInterval(uid, config.HistorySpoolInterval),
		firstSpool:      true,
		seriesQuota:     quota,
		sessionCtx:      sessCtx,
		sessionCancel:   sessCancel,
		zeroLiveCh:      make(chan struct{}),
		sealWaitCh:      make(chan struct{}),
	}
	sess.onZeroLive = func() {
		if sess.closedAtomic.Load() && sess.liveRefs.Load() == 0 {
			sess.dirRemoveOnce.Do(func() {
				_ = root.Remove(dirRelPath)
				sess.dirRemoved.Store(true)
				sess.signalZeroLive()
			})
		}
	}

	m.sessionsMu.Lock()
	delete(m.opening, uid)
	if m.sessionsClosed {
		m.sessionsMu.Unlock()
		sessCancel()
		m.seriesBudget.closeSession(quota)
		_ = root.Remove(dirRelPath)
		return nil, errManagerClosed
	}
	m.sessions[uid] = sess
	m.sessionsMu.Unlock()

	return sess, nil
}

func (m *Manager) unregisterSession(s *SessionStore) {
	if m == nil || s == nil {
		return
	}
	m.sessionsMu.Lock()
	for ds := range m.draining {
		if ds == nil || !ds.isDraining() {
			delete(m.draining, ds)
		}
	}
	if cur, ok := m.sessions[s.uid]; ok && cur == s {
		delete(m.sessions, s.uid)
	}
	if s.isDraining() {
		m.draining[s] = struct{}{}
	}
	m.sessionsMu.Unlock()
}

func (m *Manager) pruneDrainingSessions() {
	if m == nil {
		return
	}
	m.sessionsMu.Lock()
	for ds := range m.draining {
		if ds == nil || !ds.isDraining() {
			delete(m.draining, ds)
		}
	}
	m.sessionsMu.Unlock()
}

func (m *Manager) activeSessionCount() int {
	if m == nil {
		return 0
	}
	m.sessionsMu.RLock()
	n := len(m.sessions)
	m.sessionsMu.RUnlock()
	return n
}

// SessionStatus returns the per-session history retention, disk usage, and
// health snapshot matching SummaryResponse.history in the HTTP API. It handles
// nil Manager or nil SessionStore cleanly.
func (m *Manager) SessionStatus(s *SessionStore, now time.Time) Status {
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
		DiskUsedBytes:              m.budget.SessionTotal(s.uid),
		DiskCapBytes:               m.budget.Cap(),
		DiskCapEvictionsTotal:      evictionsTotal,
		TruncatedByDiskCap:         rs.truncatedByDiskCap,
		DegradedDiskError:          m.DegradedError(),
		SegmentCount:               segCount,
	}
}

// Close stops background workers, closes all open sessions, awaits detached
// file references, safely wipes ephemeral scratch contents, and releases the
// directory lockfile. In default temp mode it removes the run-<uuid> directory;
// in explicit -data-dir mode it wipes sessions/ and leaves -data-dir intact.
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

	// Prevent new OpenSession calls before stopping workers and closing sessions.
	m.sessionsMu.Lock()
	m.sessionsClosed = true
	m.sessionsMu.Unlock()

	if m.workerCancel != nil {
		m.workerCancel()
	}
	m.workerWg.Wait()

	// Snapshot and close all remaining open sessions outside m.sessionsMu.
	m.sessionsMu.Lock()
	openSessions := make([]*SessionStore, 0, len(m.sessions))
	for _, sess := range m.sessions {
		openSessions = append(openSessions, sess)
	}
	clear(m.sessions)
	m.sessionsMu.Unlock()

	for _, sess := range openSessions {
		sess.Close()
	}

	if m.evictor != nil {
		m.evictor.retryFailedUnlinks()
	}

	// Wait cleanly (with a bounded grace timeout so a caller that forgot to
	// release a ReadSnapshot cannot hang shutdown forever) for detached refs.
	// Include both m.draining and openSessions so a concurrent SessionStore.Close()
	// paused between s.metaMu.Unlock() and unregisterSession() is never skipped.
	drainingSet := make(map[*SessionStore]struct{}, len(openSessions))
	m.sessionsMu.Lock()
	for sess := range m.draining {
		if sess != nil && sess.isDraining() {
			drainingSet[sess] = struct{}{}
		}
	}
	clear(m.draining)
	m.sessionsMu.Unlock()

	for _, sess := range openSessions {
		if sess != nil && sess.isDraining() {
			drainingSet[sess] = struct{}{}
		}
	}

	if len(drainingSet) > 0 {
		timer := time.NewTimer(closeDrainGraceTimeout)
		for sess := range drainingSet {
			if !sess.isDraining() {
				continue
			}
			select {
			case <-sess.zeroLiveCh:
			case <-timer.C:
				if m.logger != nil {
					m.logger.Warn("history manager closing with pinned session snapshot references still active")
				}
			}
			if sess.isDraining() {
				break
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
	// .cardiscope.lock) if wiping sessions/ or non-marker scratch files fails
	// so a future startup sweep can retry cleanup.
	dataClean := true
	if m.root != nil {
		if err := m.root.RemoveAll(sessionsDirname); err != nil {
			dataClean = false
			recordErr(err)
		}
		if !m.explicitDataDir && dataClean {
			if entries, err := readRootDirEntries(m.root); err != nil {
				dataClean = false
				recordErr(err)
			} else {
				for _, entry := range entries {
					name := entry.Name()
					if name == lockFilename || name == sentinelFilename {
						continue
					}
					if rmErr := m.root.RemoveAll(name); rmErr != nil {
						dataClean = false
						recordErr(rmErr)
					}
				}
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
