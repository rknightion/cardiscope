// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

const (
	degradedCodeNone int32 = iota
	degradedCodeDiskFull
	degradedCodeIOError
)

const degradedWarnMinInterval = 30 * time.Second

func reasonCodeFor(reason string) int32 {
	switch reason {
	case degradedReasonDiskFull:
		return degradedCodeDiskFull
	case degradedReasonIOError:
		return degradedCodeIOError
	default:
		return degradedCodeIOError
	}
}

func reasonStringFor(code int32) string {
	switch code {
	case degradedCodeDiskFull:
		return degradedReasonDiskFull
	case degradedCodeIOError:
		return degradedReasonIOError
	default:
		return ""
	}
}

// diskDegradation manages runtime ENOSPC/EDQUOT/ERROR_DISK_FULL/EIO scratch
// disk degradation state, 30s backoff, rate-limited content-free warnings, and
// single-flight recovery probing for the store.
//
// Hot-path checks (reasonString and isDegraded) use lock-free atomics only.
// State transitions (markDegraded, resetBackoff, and tryProbeRecovery commits)
// serialise under mu with a monotonic generation counter so a completing probe
// can never clobber a concurrent markDegraded's fresh reason or 30s backoff.
type diskDegradation struct {
	reason          atomic.Int32
	degradedUntilNs atomic.Int64
	probing         atomic.Bool

	mu         sync.Mutex
	gen        uint64
	hasWarned  bool
	lastWarnNs int64
}

// reasonString returns the current fixed low-cardinality runtime degradation
// reason ("", "disk_full", or "io_error").
func (d *diskDegradation) reasonString() string {
	if d == nil {
		return ""
	}
	return reasonStringFor(d.reason.Load())
}

// isDegraded is the lock-free atomic fast path for Record.
//
// It returns:
//   - ("", false) when scratch disk storage is healthy;
//   - (reason, true) when degraded and still inside the 30s backoff window
//     (caller should fast-path drop with reason="disk_degraded");
//   - (reason, false) when degraded and backoff has elapsed or was reset by
//     Purge (caller may invoke tryProbeRecovery).
func (d *diskDegradation) isDegraded(now time.Time) (reason string, active bool) {
	if d == nil {
		return "", false
	}
	code := d.reason.Load()
	if code == degradedCodeNone {
		return "", false
	}
	return reasonStringFor(code), now.UnixNano() < d.degradedUntilNs.Load()
}

// markDegraded transitions storage into degraded mode with a fixed enum reason,
// sets a 30s backoff window, increments ObserveDiskError(op), and emits a
// rate-limited content-free slog.Warn at most once every 30s.
func (d *diskDegradation) markDegraded(
	reason string,
	op string,
	now time.Time,
	obs selfobs.HistoryObserver,
	logger *slog.Logger,
) {
	if d == nil {
		return
	}
	code := reasonCodeFor(reason)
	fixedReason := reasonStringFor(code)

	nowNs := now.UnixNano()
	untilNs := now.Add(config.HistoryENOSPCBackoff).UnixNano()

	d.mu.Lock()
	d.gen++
	// Store degradedUntilNs before reason so a concurrent lock-free reader in
	// isDegraded never observes a non-zero reason with an unset backoff deadline.
	d.degradedUntilNs.Store(untilNs)
	d.reason.Store(code)
	shouldWarn := logger != nil && (!d.hasWarned || nowNs-d.lastWarnNs >= degradedWarnMinInterval.Nanoseconds())
	if shouldWarn {
		d.hasWarned = true
		d.lastWarnNs = nowNs
	}
	d.mu.Unlock()

	if obs != nil {
		obs.ObserveDiskError(op)
	}
	if shouldWarn {
		logger.Warn("history scratch storage degraded; dropping history samples until recovery",
			"degraded_disk_error", fixedReason,
			"op", op,
		)
	}
}

// resetBackoff clears the backoff timer (called by Store.Purge) so the next
// recovery probe can run immediately without waiting for the 30s window.
func (d *diskDegradation) resetBackoff() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.degradedUntilNs.Store(0)
	d.mu.Unlock()
}

// tryProbeRecovery attempts a single-flight recovery probe once degraded mode
// has passed its backoff deadline (or resetBackoff was called).
//
// Only one goroutine wins the probing CAS; concurrent callers return
// (false, false) immediately. When both checkFreeSpace (verifying
// freeBytes >= 2*effectiveSpoolMaxBytes) and probeOp succeed and no concurrent
// markDegraded occurred while probing, degraded state is cleared and
// (true, true) is returned. Otherwise degradedUntil advances by
// 30s (unless a newer markDegraded already updated it) and (true, false) is
// returned.
func (d *diskDegradation) tryProbeRecovery(
	now time.Time,
	checkFreeSpace func() (bool, error),
	probeOp func() error,
) (attempted bool, recovered bool) {
	if d == nil {
		return false, false
	}
	if d.reason.Load() == degradedCodeNone || now.UnixNano() < d.degradedUntilNs.Load() {
		return false, false
	}
	if !d.probing.CompareAndSwap(false, true) {
		return false, false
	}
	defer d.probing.Store(false)

	d.mu.Lock()
	if d.reason.Load() == degradedCodeNone || now.UnixNano() < d.degradedUntilNs.Load() {
		d.mu.Unlock()
		return false, false
	}
	startGen := d.gen
	d.mu.Unlock()

	okSpace := true
	if checkFreeSpace != nil {
		ok, err := checkFreeSpace()
		if err != nil || !ok {
			okSpace = false
		}
	}

	var probeErr error
	if okSpace && probeOp != nil {
		probeErr = probeOp()
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.gen != startGen {
		// A fresh markDegraded occurred while the probe was in flight; never
		// clobber the newer degraded reason or its 30s backoff deadline.
		return true, false
	}

	if okSpace && probeErr == nil {
		d.gen++
		// Clear reason before zeroing degradedUntilNs so lock-free readers
		// never see a stale non-zero reason with a cleared deadline.
		d.reason.Store(degradedCodeNone)
		d.degradedUntilNs.Store(0)
		return true, true
	}

	if probeErr != nil {
		if r := classifyDiskError(probeErr); r != "" {
			d.reason.Store(reasonCodeFor(r))
		}
	}
	d.degradedUntilNs.Store(now.Add(config.HistoryENOSPCBackoff).UnixNano())
	return true, false
}

// checkFreeSpaceForProbe verifies that dir's filesystem reports at least
// 2 * effectiveSpoolMaxBytes free space before attempting a recovery write.
func checkFreeSpaceForProbe(dir string, effectiveSpoolMaxBytes int64) (bool, error) {
	return checkFreeSpaceForProbeWith(dir, effectiveSpoolMaxBytes, statFSFn)
}

func checkFreeSpaceForProbeWith(dir string, effectiveSpoolMaxBytes int64, statFn func(string) (fsStats, error)) (bool, error) {
	if effectiveSpoolMaxBytes < spoolMinEffectiveMaxBytes {
		effectiveSpoolMaxBytes = spoolMinEffectiveMaxBytes
	}
	if statFn == nil {
		statFn = statFSFn
	}
	fsInfo, err := statFn(dir)
	if err != nil {
		return false, err
	}
	needed := uint64(effectiveSpoolMaxBytes) * 2 //nolint:gosec // clamped >= spoolMinEffectiveMaxBytes above
	return fsInfo.freeBytes >= needed, nil
}

// sealWithENOSPCRetry runs sealFn with runtime disk-error policy:
//   - On ENOSPC/EDQUOT/ERROR_DISK_FULL: invokes evictReclaimFn(2*neededBytes)
//     and retries sealFn exactly once; if the retry still fails, transitions
//     deg into degraded mode with op="seal".
//   - On EIO (or Windows I/O fault): performs zero retries and immediately
//     transitions deg into "io_error" degraded mode with op="seal".
//   - On non-disk errors (such as context cancellation): returns the error
//     without marking storage degraded.
func sealWithENOSPCRetry[T any](
	ctx context.Context,
	deg *diskDegradation,
	sealFn func(context.Context) (T, error),
	evictReclaimFn func(reclaimBytes int64),
	neededBytes int64,
	nowFn func() time.Time,
	obs selfobs.HistoryObserver,
	logger *slog.Logger,
) (T, error) {
	var zero T
	if sealFn == nil {
		return zero, errors.New("history: nil seal function")
	}
	if nowFn == nil {
		nowFn = time.Now
	}

	res, err := sealFn(ctx)
	if err == nil {
		return res, nil
	}

	reason := classifyDiskError(err)
	switch reason {
	case degradedReasonDiskFull:
		var reclaim int64
		if neededBytes > 0 {
			if neededBytes > math.MaxInt64/2 {
				reclaim = math.MaxInt64
			} else {
				reclaim = neededBytes * 2
			}
		}
		if evictReclaimFn != nil {
			evictReclaimFn(reclaim)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return zero, ctxErr
		}

		retryRes, retryErr := sealFn(ctx)
		if retryErr == nil {
			return retryRes, nil
		}
		if errors.Is(retryErr, context.Canceled) || errors.Is(retryErr, context.DeadlineExceeded) {
			return zero, retryErr
		}
		retryReason := classifyDiskError(retryErr)
		if retryReason == "" {
			retryReason = degradedReasonDiskFull
		}
		deg.markDegraded(retryReason, "seal", nowFn(), obs, logger)
		return zero, retryErr

	case degradedReasonIOError:
		deg.markDegraded(degradedReasonIOError, "seal", nowFn(), obs, logger)
		return zero, err

	default:
		return zero, err
	}
}
