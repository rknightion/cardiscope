// SPDX-License-Identifier: Apache-2.0

package history

import (
	"sync"

	"github.com/rknightion/cardiscope/internal/selfobs"
)

// evictableSession exposes the minimal per-session operations required by
// time-window retention reaping and background disk-cap eviction.
//
// Lock ordering invariant: diskEvictor.mu -> session.metaMu -> fileRef.mu.
// Implementations acquire and release only their own metaMu inside these
// methods and perform zero disk I/O; fileRef.Release always runs outside both
// diskEvictor.mu and session.metaMu.
type evictableSession interface {
	sessionUID() string
	peekOldestEvictable() (maxTS int64, ok bool)
	detachOldestEvictable(nowMs int64) (*sealedSegment, bool)
	detachExpiredSegments(cutoffMs int64) []*sealedSegment
}

// peekOldestEvictableLocked finds the oldest non-deleted, non-coalescing
// sealed segment (smallest maxTS, tie-breaking by smallest segmentSeq).
// Caller must hold session.metaMu.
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
// segments, updates the session's monotonic diskEvictedUntilMs watermark
// clamped by both wallSealedAtMs and nowMs, and increments diskCapEvictionsTotal.
// Caller must hold session.metaMu and invoke fileRef.Release strictly outside
// session.metaMu.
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
// session.metaMu and release each returned segment's fileRef outside metaMu.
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

// reapSessionRetention removes expired sealed segments (maxTS < cutoffMs,
// skipping segments pinned by active coalescing), transitions their bytes out
// of diskBudget live totals via MarkDeleted, unlinks their files via Release
// strictly outside session.metaMu, and records retention evictions.
//
// If evictor is non-nil, any fileRef whose unlink fails transiently is queued
// on evictor for subsequent retryFailedUnlinks recovery.
func reapSessionRetention(
	sess evictableSession,
	cutoffMs int64,
	evictor *diskEvictor,
	obs selfobs.HistoryObserver,
) int {
	if sess == nil {
		return 0
	}
	detached := sess.detachExpiredSegments(cutoffMs)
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

// diskEvictor serialises cross-session background disk-cap eviction selection
// strictly in the acyclic lock order diskEvictor.mu -> session.metaMu -> fileRef.mu.
//
// All fileRef.Release unlinks (os.Remove and onZeroLive callbacks) execute
// strictly outside diskEvictor.mu and session.metaMu; atomic live/pendingUnlink
// counters inside diskBudget ensure each iteration observes deleted segments
// immediately without holding locks across disk I/O. Any transient unlink
// failure is retained in failedUnlinks and retried on subsequent passes.
type diskEvictor struct {
	mu            sync.Mutex
	failedUnlinks []*fileRef
}

func (e *diskEvictor) recordFailedUnlinks(refs []*fileRef) {
	if len(refs) == 0 {
		return
	}
	e.mu.Lock()
	e.failedUnlinks = append(e.failedUnlinks, refs...)
	e.mu.Unlock()
}

// retryFailedUnlinks retries unlinking any deleted zero-ref fileRefs that
// previously failed root.Remove transiently. Runs root.Remove strictly outside
// diskEvictor.mu and returns the number of files successfully reclaimed.
func (e *diskEvictor) retryFailedUnlinks() int {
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
		wasAccounted := f.accountedBytes() > 0
		if err := f.retryUnlink(); err != nil {
			stillFails = append(stillFails, f)
			continue
		}
		if wasAccounted && f.accountedBytes() == 0 {
			reclaimed++
		}
	}
	if len(stillFails) > 0 {
		e.recordFailedUnlinks(stillFails)
	}
	return reclaimed
}

// evictForDiskCap evicts oldest non-coalescing sealed segments from whichever
// session has the largest excess over its fair share until live non-deleted
// global disk usage (budget.GlobalLiveTotal) is at or below targetBytes, or no
// evictable sealed segments remain.
//
// File unlinks (fileRef.Release) execute strictly outside diskEvictor.mu and
// session.metaMu so slow removes or onZeroLive callbacks never block eviction
// state or ingest.
func (e *diskEvictor) evictForDiskCap(
	sessions []evictableSession,
	budget *diskBudget,
	targetBytes int64,
	nowMs int64,
	obs selfobs.HistoryObserver,
) evictResult {
	if budget == nil || len(sessions) == 0 {
		return evictResult{}
	}
	if targetBytes < 0 {
		targetBytes = 0
	}

	// Reclaim any previously failed unlinks outside e.mu before evaluating cap.
	e.retryFailedUnlinks()

	var (
		res        evictResult
		toRelease  []*fileRef
		failed     []*fileRef
		noProgress int
	)

	e.mu.Lock()
	for budget.GlobalLiveTotal() > targetBytes {
		activeSessionsWithData := 0
		for _, s := range sessions {
			if s == nil {
				continue
			}
			if budget.SessionLiveTotal(s.sessionUID()) > 0 {
				activeSessionsWithData++
			}
		}
		if activeSessionsWithData < 1 {
			activeSessionsWithData = 1
		}
		fairShare := budget.Cap() / int64(activeSessionsWithData)

		var (
			bestSess     evictableSession
			bestExcess   int64
			bestOldestTS int64
			bestUID      string
		)
		for _, s := range sessions {
			if s == nil {
				continue
			}
			oldestTS, ok := s.peekOldestEvictable()
			if !ok {
				continue
			}
			uid := s.sessionUID()
			excess := budget.SessionLiveTotal(uid) - fairShare
			if bestSess == nil ||
				excess > bestExcess ||
				(excess == bestExcess && oldestTS < bestOldestTS) ||
				(excess == bestExcess && oldestTS == bestOldestTS && uid < bestUID) {
				bestSess = s
				bestExcess = excess
				bestOldestTS = oldestTS
				bestUID = uid
			}
		}
		if bestSess == nil {
			break
		}

		seg, ok := bestSess.detachOldestEvictable(nowMs)
		if !ok || seg == nil {
			noProgress++
			if noProgress >= len(sessions) {
				break
			}
			continue
		}
		noProgress = 0

		segBytes := seg.envelope.fileSize
		if seg.file != nil {
			if acct := seg.file.accountedBytes(); acct > 0 {
				segBytes = acct
			}
			// seg.file still carries the session's reference (refs >= 1), so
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
	// session.metaMu.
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
// indicator for a session's Status response.
type retentionStatus struct {
	effectiveRetentionStartMs *int64
	effectiveRetentionSeconds int64
	truncatedByDiskCap        bool
}

// computeRetentionStatus calculates effective_retention_start_ms,
// effective_retention_seconds, and truncated_by_disk_cap from the session's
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
