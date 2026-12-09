// SPDX-License-Identifier: Apache-2.0

package history

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/rknightion/cardiscope/internal/selfobs"
)

// evictableStore exposes the minimal Store operations required by
// time-window retention reaping and background disk-cap eviction.
//
// Lock ordering invariant: diskEvictor.mu -> Store.metaMu -> fileRef.mu.
// Implementations acquire and release only their own metaMu inside these
// methods and perform zero disk I/O; fileRef.Release always runs outside both
// diskEvictor.mu and Store.metaMu.
type evictableStore interface {
	detachOldestEvictable(nowMs int64) (*sealedSegment, bool)
	detachExpiredSegments(cutoffMs int64) []*sealedSegment
}

// peekOldestEvictableLocked finds the oldest non-deleted, non-coalescing
// sealed segment (smallest maxTS, tie-breaking by smallest segmentSeq).
// Caller must hold Store.metaMu.
func peekOldestEvictableLocked(segments []*sealedSegment) (idx int, maxTS int64, ok bool) {
	idx = -1
	var bestSeq uint64
	for i, seg := range segments {
		if seg == nil || seg.isDeleted() || seg.coalescing {
			continue
		}
		if !ok || seg.maxTS < maxTS || (seg.maxTS == maxTS && seg.segmentSeq < bestSeq) {
			idx = i
			maxTS = seg.maxTS
			bestSeq = seg.segmentSeq
			ok = true
		}
	}
	return idx, maxTS, ok
}

// detachOldestEvictableLocked removes the oldest evictable sealed segment from
// segments, updates the store's monotonic diskEvictedUntilMs watermark
// clamped by both wallSealedAtMs and nowMs, and increments diskCapEvictionsTotal.
// Caller must hold Store.metaMu and invoke fileRef.Release strictly outside
// Store.metaMu.
func detachOldestEvictableLocked(
	segments *[]*sealedSegment,
	diskEvictedUntilMs *int64,
	diskCapEvictionsTotal *uint64,
	nowMs int64,
) (*sealedSegment, bool) {
	if segments == nil {
		return nil, false
	}
	s := *segments
	idx, _, ok := peekOldestEvictableLocked(s)
	if !ok {
		return nil, false
	}

	seg := s[idx]
	seg.markDeleted()
	copy(s[idx:], s[idx+1:])
	s[len(s)-1] = nil
	*segments = s[:len(s)-1]

	if diskEvictedUntilMs != nil {
		wm := min(seg.maxTS, seg.wallSealedAtMs, nowMs)
		if wm > *diskEvictedUntilMs {
			*diskEvictedUntilMs = wm
		}
	}
	if diskCapEvictionsTotal != nil {
		*diskCapEvictionsTotal++
	}
	return seg, true
}

// detachExpiredSegmentsLocked removes every non-deleted, non-coalescing sealed
// segment whose maxTS is strictly less than cutoffMs. Caller must hold
// Store.metaMu and release each returned segment's fileRef outside metaMu.
func detachExpiredSegmentsLocked(segments *[]*sealedSegment, cutoffMs int64) []*sealedSegment {
	if segments == nil || len(*segments) == 0 {
		return nil
	}
	s := *segments
	var detached []*sealedSegment
	kept := 0
	for _, seg := range s {
		if seg == nil || seg.isDeleted() {
			continue
		}
		if !seg.coalescing && seg.maxTS < cutoffMs {
			seg.markDeleted()
			detached = append(detached, seg)
			continue
		}
		s[kept] = seg
		kept++
	}
	for i := kept; i < len(s); i++ {
		s[i] = nil
	}
	*segments = s[:kept]
	return detached
}

// reapRetention removes expired sealed segments (maxTS < cutoffMs, skipping
// segments pinned by active coalescing), transitions their bytes out of
// diskBudget live totals via MarkDeleted, unlinks their files via Release
// strictly outside Store.metaMu, and records retention evictions.
//
// If evictor is non-nil, any fileRef whose unlink fails transiently is queued
// on evictor for subsequent retryFailedUnlinks recovery.
func reapRetention(
	store evictableStore,
	cutoffMs int64,
	evictor *diskEvictor,
	obs selfobs.HistoryObserver,
) int {
	if store == nil {
		return 0
	}
	detached := store.detachExpiredSegments(cutoffMs)
	if len(detached) == 0 {
		return 0
	}
	var failed []*fileRef
	for _, seg := range detached {
		if seg == nil || seg.file == nil {
			continue
		}
		if err := seg.file.MarkDeleted(); err != nil {
			failed = append(failed, seg.file)
			continue
		}
		if err := seg.file.Release(); err != nil {
			failed = append(failed, seg.file)
		}
	}
	if evictor != nil && len(failed) > 0 {
		evictor.recordFailedUnlinks(failed)
	}
	if obs != nil {
		obs.ObserveEviction("retention", uint64(len(detached)))
	}
	return len(detached)
}

// evictResult summarises one background disk-cap eviction pass.
type evictResult struct {
	evictedSegments uint64
	evictedBytes    int64
}

// diskEvictor serialises background disk-cap eviction selection strictly in
// the acyclic lock order diskEvictor.mu -> Store.metaMu -> fileRef.mu.
//
// All fileRef.Release unlinks (os.Remove and onZeroLive callbacks) execute
// strictly outside diskEvictor.mu and Store.metaMu; atomic live/pendingUnlink
// counters inside diskBudget ensure each iteration observes deleted segments
// immediately without holding locks across disk I/O. Any transient unlink
// failure is retained in failedUnlinks and retried on subsequent passes.
type diskEvictor struct {
	mu            sync.Mutex
	failedUnlinks []*fileRef
	attemptSeq    atomic.Uint64
}

// nextAttempt allocates a unique per-evictor attempt token so .tmp and final
// .csg output paths created by a retry never collide with a failed unlink
// awaiting retryFailedUnlinks recovery. Returns 0 when e is nil.
func (e *diskEvictor) nextAttempt() uint64 {
	if e == nil {
		return 0
	}
	return e.attemptSeq.Add(1)
}

func (e *diskEvictor) recordFailedUnlinks(refs []*fileRef) {
	if e == nil || len(refs) == 0 {
		return
	}
	e.mu.Lock()
	for _, f := range refs {
		if f == nil || slices.Contains(e.failedUnlinks, f) {
			continue
		}
		e.failedUnlinks = append(e.failedUnlinks, f)
	}
	e.mu.Unlock()
}

// deleteAndReleaseFileRef marks f deleted, releases the caller's reference,
// and queues f on evictor (when non-nil) if unlinking fails transiently so
// retryFailedUnlinks reclaims its file and GlobalPendingUnlink accounting.
// Must be called strictly outside diskEvictor.mu and Store.metaMu.
func deleteAndReleaseFileRef(f *fileRef, evictor *diskEvictor) {
	if f == nil {
		return
	}
	if err := f.MarkDeleted(); err != nil {
		evictor.recordFailedUnlinks([]*fileRef{f})
		return
	}
	if err := f.Release(); err != nil {
		evictor.recordFailedUnlinks([]*fileRef{f})
	}
}

// retryFailedUnlinks retries unlinking any deleted zero-ref fileRefs that
// previously failed root.Remove transiently. Runs root.Remove strictly outside
// diskEvictor.mu and returns the number of files successfully reclaimed.
func (e *diskEvictor) retryFailedUnlinks() int {
	if e == nil {
		return 0
	}
	e.mu.Lock()
	if len(e.failedUnlinks) == 0 {
		e.mu.Unlock()
		return 0
	}
	batch := e.failedUnlinks
	e.failedUnlinks = nil
	e.mu.Unlock()

	var (
		reclaimed  int
		stillFails []*fileRef
	)
	for _, f := range batch {
		if f == nil {
			continue
		}
		ok, err := f.retryUnlink()
		if err != nil {
			stillFails = append(stillFails, f)
			continue
		}
		if ok {
			reclaimed++
		}
	}
	if len(stillFails) > 0 {
		e.recordFailedUnlinks(stillFails)
	}
	return reclaimed
}

// evictForDiskCap evicts the store's oldest non-coalescing sealed segments
// (oldest maxTS first) until live non-deleted disk usage
// (budget.GlobalLiveTotal) is at or below targetBytes, or no evictable sealed
// segments remain.
//
// File unlinks (fileRef.Release) execute strictly outside diskEvictor.mu and
// Store.metaMu so slow removes or onZeroLive callbacks never block eviction
// state or ingest.
func (e *diskEvictor) evictForDiskCap(
	store evictableStore,
	budget *diskBudget,
	targetBytes int64,
	nowMs int64,
	obs selfobs.HistoryObserver,
) evictResult {
	if budget == nil || store == nil {
		return evictResult{}
	}
	if targetBytes < 0 {
		targetBytes = 0
	}

	// Reclaim any previously failed unlinks outside e.mu before evaluating cap.
	e.retryFailedUnlinks()

	var (
		res       evictResult
		toRelease []*fileRef
		failed    []*fileRef
	)

	e.mu.Lock()
	for budget.GlobalLiveTotal() > targetBytes {
		seg, ok := store.detachOldestEvictable(nowMs)
		if !ok || seg == nil {
			break
		}

		segBytes := seg.envelope.fileSize
		if seg.file != nil {
			if acct := seg.file.accountedBytes(); acct > 0 {
				segBytes = acct
			}
			// seg.file still carries the store's reference (refs >= 1), so
			// MarkDeleted performs zero disk I/O and atomically deducts its
			// bytes from budget live totals for subsequent loop iterations.
			if err := seg.file.MarkDeleted(); err != nil {
				failed = append(failed, seg.file)
			} else {
				toRelease = append(toRelease, seg.file)
			}
		}

		res.evictedSegments++
		res.evictedBytes += segBytes
		if obs != nil {
			obs.ObserveEviction("disk_cap", 1)
		}
	}
	e.mu.Unlock()

	// Unlink and run onZeroLive callbacks strictly outside diskEvictor.mu and
	// Store.metaMu.
	for _, f := range toRelease {
		if err := f.Release(); err != nil {
			failed = append(failed, f)
		}
	}
	if len(failed) > 0 {
		e.recordFailedUnlinks(failed)
	}

	return res
}

// retentionStatus holds the computed effective retention window and truncation
// indicator for the store's Status response.
type retentionStatus struct {
	effectiveRetentionStartMs *int64
	effectiveRetentionSeconds int64
	truncatedByDiskCap        bool
}

// computeRetentionStatus calculates effective_retention_start_ms,
// effective_retention_seconds, and truncated_by_disk_cap from the store's
// retention window, monotonic diskEvictedUntilMs watermark, and oldest
// retained sample timestamp.
func computeRetentionStatus(
	nowMs int64,
	retentionMs int64,
	diskEvictedUntilMs int64,
	hasRetained bool,
	oldestRetainedMs int64,
) retentionStatus {
	if retentionMs < 0 {
		retentionMs = 0
	}
	windowStartMs := nowMs - retentionMs
	truncated := diskEvictedUntilMs > 0 && diskEvictedUntilMs > windowStartMs
	if !hasRetained {
		return retentionStatus{
			effectiveRetentionStartMs: nil,
			effectiveRetentionSeconds: 0,
			truncatedByDiskCap:        truncated,
		}
	}

	start := min(nowMs, max(windowStartMs, diskEvictedUntilMs, oldestRetainedMs))
	effSec := max(int64(0), (nowMs-start)/1000)
	return retentionStatus{
		effectiveRetentionStartMs: &start,
		effectiveRetentionSeconds: effSec,
		truncatedByDiskCap:        truncated,
	}
}
