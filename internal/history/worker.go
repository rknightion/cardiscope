// SPDX-License-Identifier: Apache-2.0

package history

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

var errSpoolSeqStrideExhausted = errors.New("history: spool sequence stride exhausted")

type claimedSealJob struct {
	sess     *SessionStore
	entry    *pendingSpoolEntry
	spool    *activeSpool
	reason   string
	purgeGen uint64
	ctx      context.Context
}

type claimedCoalesceJob struct {
	sess     *SessionStore
	run      []*sealedSegment
	refs     []*fileRef
	purgeGen uint64
	ctx      context.Context
}

func (m *Manager) startWorkers() {
	m.workerCtx, m.workerCancel = context.WithCancel(context.Background())
	m.workNotify = make(chan struct{}, config.HistoryMaxConcurrentSeals)

	for range config.HistoryMaxConcurrentSeals {
		m.workerWg.Add(1)
		go func() {
			defer m.workerWg.Done()
			m.runWorker()
		}()
	}

	m.workerWg.Add(1)
	go func() {
		defer m.workerWg.Done()
		m.runMaintenance()
	}()
}

func (m *Manager) notifyWorkers() {
	if m == nil || m.workNotify == nil {
		return
	}
	select {
	case m.workNotify <- struct{}{}:
	default:
	}
}

func (m *Manager) triggerEviction() {
	if m == nil {
		return
	}
	m.evictNeeded.Store(true)
	m.notifyWorkers()
}

func (m *Manager) runWorker() {
	for {
		if m.workerCtx.Err() != nil {
			return
		}

		didWork := false

		if m.evictNeeded.Swap(false) || (m.budget != nil && m.budget.Cap() > 0 && m.budget.GlobalLiveTotal() > m.budget.Cap()) {
			if m.runEviction(m.budget.Cap()) {
				didWork = true
			}
		}

		if job, ok := m.claimPendingSpool(); ok {
			// Wake peer worker immediately in case additional spools or
			// coalescing runs are ready.
			m.notifyWorkers()
			m.sealPendingSpool(job)
			didWork = true
			continue
		}

		if job, ok := m.claimCoalesceRun(); ok {
			if m.coalesceSessionRun(job) {
				m.notifyWorkers()
				didWork = true
				continue
			}
		}

		if didWork {
			continue
		}

		select {
		case <-m.workNotify:
		case <-m.workerCtx.Done():
			return
		}
	}
}

func (m *Manager) runMaintenance() {
	interval := m.maintenanceInterval
	if interval <= 0 {
		interval = defaultMaintenanceInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-m.workerCtx.Done():
			return
		case <-ticker.C:
			m.runMaintenancePass()
		}
	}
}

func (m *Manager) runMaintenancePass() {
	if m == nil || !m.enabled || m.workerCtx.Err() != nil {
		return
	}
	now := m.now()
	sessions := m.snapshotSessions()

	// Rotate idle aged-out non-empty spools so inactive sessions still seal,
	// coalesce, and expire cleanly under retention.
	effMax := computeEffectiveSpoolMaxBytes(m.budget.Cap(), len(sessions))
	maxPending := config.HistoryMaxPendingSpools
	if m.budget.Cap() <= 128<<20 {
		maxPending = 1
	}
	rotatedAny := false
	for _, sess := range sessions {
		if sess.rotateIfAged(now, effMax, maxPending) {
			rotatedAny = true
		}
	}

	cutoffMs := now.UnixMilli() - m.cfg.HistoryRetention.Milliseconds()
	for _, sess := range sessions {
		if m.workerCtx.Err() != nil {
			return
		}
		reapSessionRetention(sess, cutoffMs, m.evictor, m.obs)
	}

	if m.evictor != nil {
		m.evictor.retryFailedUnlinks()
	}

	m.pruneDrainingSessions()

	if m.budget != nil && m.budget.Cap() > 0 && m.budget.GlobalLiveTotal() > m.budget.Cap() {
		m.runEviction(m.budget.Cap())
	}

	if rotatedAny || len(sessions) > 0 {
		m.notifyWorkers()
	}
}

func (m *Manager) snapshotSessions() []*SessionStore {
	if m == nil {
		return nil
	}
	m.sessionsMu.RLock()
	out := make([]*SessionStore, 0, len(m.sessions))
	for _, sess := range m.sessions {
		if sess != nil {
			out = append(out, sess)
		}
	}
	m.sessionsMu.RUnlock()

	slices.SortFunc(out, func(a, b *SessionStore) int {
		return strings.Compare(a.uid, b.uid)
	})
	return out
}

func (m *Manager) runEviction(targetBytes int64) bool {
	if m == nil || m.evictor == nil || m.budget == nil {
		return false
	}
	m.evictionPasses.Add(1)
	sessions := m.snapshotSessions()
	if len(sessions) == 0 {
		return m.evictor.retryFailedUnlinks() > 0
	}
	reclaimed := m.evictor.retryFailedUnlinks()
	evictList := make([]evictableSession, len(sessions))
	for i, s := range sessions {
		evictList[i] = s
	}
	res := m.evictor.evictForDiskCap(evictList, m.budget, targetBytes, m.now().UnixMilli(), m.obs)
	return res.evictedSegments > 0 || reclaimed > 0
}

func (m *Manager) nextRoundRobinStart(n int) int {
	if n <= 1 {
		return 0
	}
	m.sessionsMu.Lock()
	start := m.rrCursor % n
	m.rrCursor = (m.rrCursor + 1) % n
	m.sessionsMu.Unlock()
	return start
}

func (m *Manager) claimPendingSpool() (claimedSealJob, bool) {
	sessions := m.snapshotSessions()
	if len(sessions) == 0 {
		return claimedSealJob{}, false
	}
	start := m.nextRoundRobinStart(len(sessions))
	for offset := range len(sessions) {
		sess := sessions[(start+offset)%len(sessions)]
		sess.metaMu.Lock()
		if sess.closed || len(sess.pendingSpools) == 0 {
			sess.metaMu.Unlock()
			continue
		}
		var picked *pendingSpoolEntry
		for _, pe := range sess.pendingSpools {
			if pe != nil && !pe.sealing && pe.spool != nil && pe.spool.fileRef != nil {
				if pe.spool.fileRef.Acquire() {
					pe.sealing = true
					picked = pe
					break
				}
			}
		}
		if picked == nil {
			sess.metaMu.Unlock()
			continue
		}
		job := claimedSealJob{
			sess:     sess,
			entry:    picked,
			spool:    picked.spool,
			reason:   picked.reason,
			purgeGen: sess.purgeGen,
			ctx:      sess.sessionCtx,
		}
		sess.metaMu.Unlock()
		return job, true
	}
	return claimedSealJob{}, false
}

func (m *Manager) releaseFileRefs(refs ...*fileRef) {
	var failed []*fileRef
	for _, f := range refs {
		if f == nil {
			continue
		}
		if err := f.Release(); err != nil {
			failed = append(failed, f)
		}
	}
	if len(failed) > 0 && m.evictor != nil {
		m.evictor.recordFailedUnlinks(failed)
	}
}

func (m *Manager) finishSealAndRelease(sess *SessionStore, segSeq uint64, refs ...*fileRef) {
	m.releaseFileRefs(refs...)
	sess.metaMu.Lock()
	sess.removeFinishingSealSeqLocked(segSeq)
	sess.broadcastSealWaitLocked()
	sess.metaMu.Unlock()
}

func (m *Manager) sealPendingSpool(job claimedSealJob) {
	sess := job.sess
	sp := job.spool
	workerRefReleased := false
	defer func() {
		if !workerRefReleased {
			m.releaseFileRefs(sp.fileRef)
		}
	}()

	maxSegSeries := 2 * m.cfg.MaxSeriesPerSession
	if maxSegSeries <= 0 {
		maxSegSeries = 2 * config.DefaultMaxSeriesPerSession
	}

	neededBytes := max(sp.compressedBytes, sp.uncompressedBytes/2, 64<<10)

	metas, err := sealWithENOSPCRetry(
		job.ctx,
		m.degrade,
		func(ctx context.Context) ([]sealedSegmentMeta, error) {
			attemptCtx, attemptCancel := context.WithCancel(ctx)
			defer attemptCancel()

			// Reset spillOffset per seal attempt so an ENOSPC retry starts at
			// offset 1 instead of consuming extra offsets from spoolSeqStride,
			// and fail cleanly rather than exceeding the stride and breaking
			// cross-segment LWW monotonicity.
			var (
				spillOffset    atomic.Uint64
				strideExceeded atomic.Bool
			)
			allocSeq := func() uint64 {
				off := spillOffset.Add(1)
				if off >= spoolSeqStride {
					strideExceeded.Store(true)
					attemptCancel()
					return 0
				}
				return sp.segmentSeq + off
			}

			res, sealErr := sealSpool(attemptCtx, sealOptions{
				Root:             sess.root,
				SpoolRelPath:     sp.relPath,
				PublishedOffset:  sp.publishedOffsetBytes(),
				SegmentSeq:       sp.segmentSeq,
				IngestEpochID:    sp.ingestEpochID,
				MetricCounts:     sp.metricCounts,
				DiskBudget:       m.budget,
				SessionUID:       sess.uid,
				LiveRefs:         &sess.liveRefs,
				OnZeroLive:       sess.onZeroLive,
				ZstdPool:         m.zstdPool,
				MaxSegmentSeries: maxSegSeries,
				AllocSeq:         allocSeq,
				Now:              m.now,
			})
			if strideExceeded.Load() {
				return nil, errSpoolSeqStrideExhausted
			}
			return res, sealErr
		},
		func(reclaimBytes int64) {
			target := m.budget.GlobalLiveTotal() - reclaimBytes
			if target < 0 {
				target = 0
			}
			m.runEviction(target)
		},
		neededBytes,
		m.now,
		m.obs,
		m.logger,
	)

	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			sess.metaMu.Lock()
			if !sess.closed && sess.purgeGen == job.purgeGen {
				for _, pe := range sess.pendingSpools {
					if pe == job.entry {
						pe.sealing = false
						break
					}
				}
				sess.broadcastSealWaitLocked()
			}
			sess.metaMu.Unlock()
			return
		}

		// Exhausted ENOSPC retry, EIO, or corrupt spool: discard the unsealable
		// pending spool cleanly so ingest and subsequent spools are not blocked.
		if errors.Is(err, errCorruptSpool) {
			m.obs.ObserveDiskError("seal")
			m.logger.Warn("discarding corrupt history spool during seal")
		}

		var detachRefs []*fileRef
		addedFinishing := false
		sess.metaMu.Lock()
		if !sess.closed && sess.purgeGen == job.purgeGen {
			if sess.removePendingSpoolLocked(job.entry) {
				_ = sp.fileRef.MarkDeleted()
				detachRefs = append(detachRefs, sp.fileRef)
				sess.addFinishingSealSeqLocked(sp.segmentSeq)
				addedFinishing = true
			}
			sess.recomputeRetainedLocked()
			sess.updateActiveRAMLocked()
		}
		sess.metaMu.Unlock()

		if addedFinishing {
			detachRefs = append(detachRefs, sp.fileRef)
			workerRefReleased = true
			m.finishSealAndRelease(sess, sp.segmentSeq, detachRefs...)
		} else {
			m.releaseFileRefs(detachRefs...)
		}
		return
	}

	newSegs := make([]*sealedSegment, 0, len(metas))
	for _, meta := range metas {
		newSegs = append(newSegs, newSealedSegmentFromMeta(meta, segmentLevelL0))
	}

	var toRelease []*fileRef
	committed := false
	addedFinishing := false

	sess.metaMu.Lock()
	if sess.closed || sess.purgeGen != job.purgeGen {
		for _, seg := range newSegs {
			seg.markDeleted()
			if seg.file != nil {
				_ = seg.file.MarkDeleted()
				toRelease = append(toRelease, seg.file)
			}
		}
	} else {
		committed = true
		sess.sealedSegments = append(sess.sealedSegments, newSegs...)
		slices.SortFunc(sess.sealedSegments, func(a, b *sealedSegment) int {
			return cmp.Compare(a.segmentSeq, b.segmentSeq)
		})
		if sess.removePendingSpoolLocked(job.entry) {
			_ = sp.fileRef.MarkDeleted()
			toRelease = append(toRelease, sp.fileRef)
			sess.addFinishingSealSeqLocked(sp.segmentSeq)
			addedFinishing = true
		}
		sess.recomputeRetainedLocked()
		sess.updateActiveRAMLocked()
	}
	sess.metaMu.Unlock()

	if addedFinishing {
		toRelease = append(toRelease, sp.fileRef)
		workerRefReleased = true
		m.finishSealAndRelease(sess, sp.segmentSeq, toRelease...)
	} else {
		m.releaseFileRefs(toRelease...)
	}

	if committed && len(newSegs) > 0 {
		reason := job.reason
		if reason != "age" && reason != "spool_size" {
			reason = "age"
		}
		m.obs.ObserveSegmentSealed(reason)
	}

	if m.budget != nil && m.budget.Cap() > 0 && m.budget.GlobalLiveTotal() > m.budget.Cap() {
		m.runEviction(m.budget.Cap())
	}
}

func (m *Manager) claimCoalesceRun() (claimedCoalesceJob, bool) {
	if reason, _ := m.degrade.isDegraded(m.now()); reason != "" {
		return claimedCoalesceJob{}, false
	}
	sessions := m.snapshotSessions()
	if len(sessions) == 0 {
		return claimedCoalesceJob{}, false
	}

	now := m.now()
	start := m.nextRoundRobinStart(len(sessions))
	for offset := range len(sessions) {
		sess := sessions[(start+offset)%len(sessions)]

		var (
			run       []*sealedSegment
			refs      []*fileRef
			abortRefs []*fileRef
			purgeGen  uint64
			sessCtx   context.Context
		)

		sess.metaMu.Lock()
		if !sess.closed && len(sess.sealedSegments) >= coalesceMinFanIn {
			hasOpenEpoch := func(epochID int64) bool {
				if sess.activeSpool != nil && sess.activeSpool.hasTS && sess.activeSpool.ingestEpochID <= epochID {
					return true
				}
				for _, pe := range sess.pendingSpools {
					if pe != nil && pe.spool != nil && pe.spool.ingestEpochID <= epochID {
						return true
					}
				}
				return false
			}
			hasOpenSpoolBetween := func(minSeq, maxSeq uint64) bool {
				if sess.activeSpool != nil && sess.activeSpool.hasTS &&
					sess.activeSpool.segmentSeq > minSeq && sess.activeSpool.segmentSeq < maxSeq {
					return true
				}
				for _, pe := range sess.pendingSpools {
					if pe != nil && pe.spool != nil &&
						pe.spool.segmentSeq > minSeq && pe.spool.segmentSeq < maxSeq {
						return true
					}
				}
				return false
			}

			cand := selectCoalesceRun(sess.sealedSegments, now, hasOpenEpoch, hasOpenSpoolBetween)
			if len(cand) >= coalesceMinFanIn {
				okAll := true
				refs = make([]*fileRef, 0, len(cand))
				for _, seg := range cand {
					if seg.file == nil || !seg.file.Acquire() {
						okAll = false
						break
					}
					refs = append(refs, seg.file)
				}
				if okAll {
					for _, seg := range cand {
						seg.coalescing = true
					}
					run = cand
					purgeGen = sess.purgeGen
					sessCtx = sess.sessionCtx
				} else {
					abortRefs = refs
					refs = nil
				}
			}
		}
		sess.metaMu.Unlock()

		if len(abortRefs) > 0 {
			m.releaseFileRefs(abortRefs...)
		}
		if len(run) >= coalesceMinFanIn {
			return claimedCoalesceJob{
				sess:     sess,
				run:      run,
				refs:     refs,
				purgeGen: purgeGen,
				ctx:      sessCtx,
			}, true
		}
	}
	return claimedCoalesceJob{}, false
}

func (m *Manager) coalesceSessionRun(job claimedCoalesceJob) bool {
	sess := job.sess
	defer m.releaseFileRefs(job.refs...)

	maxSegSeries := 2 * m.cfg.MaxSeriesPerSession
	if maxSegSeries <= 0 {
		maxSegSeries = 2 * config.DefaultMaxSeriesPerSession
	}

	l1Segs, err := coalesceSegments(job.ctx, coalesceOptions{
		Root:             sess.root,
		Inputs:           job.run,
		DiskBudget:       m.budget,
		SessionUID:       sess.uid,
		LiveRefs:         &sess.liveRefs,
		OnZeroLive:       sess.onZeroLive,
		ZstdPool:         m.zstdPool,
		MaxSegmentSeries: maxSegSeries,
		Now:              m.now,
	})

	if err != nil {
		var corruptErr *corruptInputError
		if errors.As(err, &corruptErr) {
			m.obs.ObserveDiskError("read")
			m.logger.Warn("quarantining corrupt L0 history segment during coalescing")

			var corruptRef *fileRef
			sess.metaMu.Lock()
			for i, seg := range job.run {
				seg.coalescing = false
				if i == corruptErr.inputIndex && !sess.closed && sess.purgeGen == job.purgeGen {
					if sess.removeSealedSegmentLocked(seg) {
						seg.markDeleted()
						if seg.file != nil {
							_ = seg.file.MarkDeleted()
							corruptRef = seg.file
						}
					}
				}
			}
			if !sess.closed && sess.purgeGen == job.purgeGen {
				sess.recomputeRetainedLocked()
			}
			sess.metaMu.Unlock()

			m.releaseFileRefs(corruptRef)
			return true
		}

		// Preserve all L0 inputs intact on ENOSPC, EIO, cancellation, or
		// unexpected errors; return false on non-cancel failures so runWorker
		// waits for the next trigger instead of tight-spinning.
		sess.metaMu.Lock()
		for _, seg := range job.run {
			seg.coalescing = false
		}
		sess.metaMu.Unlock()

		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return false
		}

		if reason := classifyDiskError(err); reason != "" {
			m.degrade.markDegraded(reason, "seal", m.now(), m.obs, m.logger)
			if reason == degradedReasonDiskFull {
				m.triggerEviction()
			}
		} else {
			m.obs.ObserveDiskError("seal")
			m.logger.Warn("coalescing pass failed; preserving L0 segments for retry")
		}
		return false
	}

	var toRelease []*fileRef
	committed := false

	sess.metaMu.Lock()
	if sess.closed || sess.purgeGen != job.purgeGen {
		for _, seg := range job.run {
			seg.coalescing = false
		}
		for _, seg := range l1Segs {
			seg.markDeleted()
			if seg.file != nil {
				_ = seg.file.MarkDeleted()
				toRelease = append(toRelease, seg.file)
			}
		}
	} else {
		committed = true
		runSet := make(map[*sealedSegment]struct{}, len(job.run))
		for _, seg := range job.run {
			runSet[seg] = struct{}{}
			seg.coalescing = false
			seg.markDeleted()
			if seg.file != nil {
				_ = seg.file.MarkDeleted()
				toRelease = append(toRelease, seg.file)
			}
		}
		kept := sess.sealedSegments[:0]
		for _, seg := range sess.sealedSegments {
			if _, replaced := runSet[seg]; !replaced {
				kept = append(kept, seg)
			}
		}
		clear(sess.sealedSegments[len(kept):])
		sess.sealedSegments = append(kept, l1Segs...)
		slices.SortFunc(sess.sealedSegments, func(a, b *sealedSegment) int {
			return cmp.Compare(a.segmentSeq, b.segmentSeq)
		})
		sess.recomputeRetainedLocked()
	}
	sess.metaMu.Unlock()

	m.releaseFileRefs(toRelease...)

	if committed && len(l1Segs) > 0 {
		m.obs.ObserveSegmentSealed("coalesce")
	}

	if m.budget != nil && m.budget.Cap() > 0 && m.budget.GlobalLiveTotal() > m.budget.Cap() {
		m.runEviction(m.budget.Cap())
	}
	return true
}
