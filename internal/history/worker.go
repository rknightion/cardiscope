// SPDX-License-Identifier: Apache-2.0

package history

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

var errSpoolSeqStrideExhausted = errors.New("history: spool sequence stride exhausted")

type claimedSealJob struct {
	store    *Store
	entry    *pendingSpoolEntry
	spool    *activeSpool
	reason   string
	purgeGen uint64
	ctx      context.Context
}

type claimedCoalesceJob struct {
	store    *Store
	run      []*sealedSegment
	refs     []*fileRef
	purgeGen uint64
	ctx      context.Context
}

func (m *Manager) startWorkers() {
	if m.workerCtx == nil {
		m.workerCtx, m.workerCancel = context.WithCancel(context.Background())
	}
	if m.workNotify == nil {
		m.workNotify = make(chan struct{}, config.HistoryMaxConcurrentSeals)
	}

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
			slots := m.sealSlotsFor(job.spool)
			if !m.acquireSealSlots(slots) {
				m.unclaimPendingSpool(job)
				return
			}
			m.sealPendingSpool(job, slots)
			m.releaseSealSlots(slots)
			didWork = true
			continue
		}

		if job, ok := m.claimCoalesceRun(); ok {
			if !m.acquireSealSlots(1) {
				m.unclaimCoalesceRun(job)
				return
			}
			coalesced := m.coalesceRun(job)
			m.releaseSealSlots(1)
			if coalesced {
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
	store := m.openStore()

	// Rotate an idle aged-out non-empty spool so an inactive workspace still
	// seals, coalesces, and expires cleanly under retention.
	rotated := false
	if store != nil {
		maxPending := config.HistoryMaxPendingSpools
		if m.budget.Cap() <= 128<<20 {
			maxPending = 1
		}
		rotated = store.rotateIfAged(now, m.effectiveSpoolMaxBytes(), maxPending)

		cutoffMs := now.UnixMilli() - m.cfg.HistoryRetention.Milliseconds()
		reapRetention(store, cutoffMs, m.evictor, m.obs)
	}

	if m.evictor != nil {
		m.evictor.retryFailedUnlinks()
	}

	m.pruneDraining()

	if m.budget != nil && m.budget.Cap() > 0 && m.budget.GlobalLiveTotal() > m.budget.Cap() {
		m.runEviction(m.budget.Cap())
	}

	if rotated || store != nil {
		m.notifyWorkers()
	}
}

// StepBackgroundWork synchronously drains one maintenance pass plus all
// pending seals, eligible L0 -> L1 coalescing runs, failed-unlink retries, and
// disk-cap evictions until quiescence (or until workerCtx is cancelled).
//
// It is intended for deterministic in-process simulations constructed with
// StorageFaultHooks{ManualWorkers: true}, and is also concurrency-safe when
// background workers are running.
func (m *Manager) StepBackgroundWork() {
	if m == nil || !m.enabled || m.workerCtx == nil || m.workerCtx.Err() != nil {
		return
	}

	m.runMaintenancePass()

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
			slots := m.sealSlotsFor(job.spool)
			if !m.acquireSealSlots(slots) {
				m.unclaimPendingSpool(job)
				return
			}
			m.sealPendingSpool(job, slots)
			m.releaseSealSlots(slots)
			if job.ctx.Err() != nil {
				return
			}
			didWork = true
			continue
		}

		if job, ok := m.claimCoalesceRun(); ok {
			if !m.acquireSealSlots(1) {
				m.unclaimCoalesceRun(job)
				return
			}
			coalesced := m.coalesceRun(job)
			m.releaseSealSlots(1)
			if coalesced {
				didWork = true
				continue
			}
			// A failed coalesce (for example ENOSPC) may have flagged
			// evictNeeded; drain that eviction pass synchronously before
			// returning so the caller observes quiescent state.
			if m.evictNeeded.Swap(false) {
				m.runEviction(m.budget.Cap())
			}
		}

		if !didWork {
			return
		}
	}
}

func (m *Manager) runEviction(targetBytes int64) bool {
	if m == nil || m.evictor == nil || m.budget == nil {
		return false
	}
	m.evictionPasses.Add(1)
	reclaimed := m.evictor.retryFailedUnlinks()
	store := m.openStore()
	if store == nil {
		return reclaimed > 0
	}
	res := m.evictor.evictForDiskCap(store, m.budget, targetBytes, m.now().UnixMilli(), m.obs)
	return res.evictedSegments > 0 || reclaimed > 0
}

// sealSlotsFor returns the seal slots a closed spool's seal holds: all of them
// when it plans more than sealSharedSlotMaxPartitions partitions, else one.
func (m *Manager) sealSlotsFor(sp *activeSpool) int {
	var series int
	for _, n := range sp.metricCounts {
		series += int(n)
	}
	if sealPartitionCount(series, m.sealThreshold()) > sealSharedSlotMaxPartitions {
		return config.HistoryMaxConcurrentSeals
	}
	return 1
}

func (m *Manager) sealThreshold() int {
	if m.sealPartitionThreshold > 0 {
		return m.sealPartitionThreshold
	}
	return defaultSealPartitionThreshold
}

// acquireSealSlots takes n seal slots, waiting for them to free up. It returns
// false, holding none, when the workers are stopping. An all-slot request
// holds sealSlotsAllMu while it gathers tokens; a released token passes
// straight to the waiting receiver, so single-slot jobs cannot starve it.
func (m *Manager) acquireSealSlots(n int) bool {
	if n > 1 {
		m.sealSlotsAllMu.Lock()
		defer m.sealSlotsAllMu.Unlock()
	}
	for taken := range n {
		select {
		case <-m.sealSlots:
		case <-m.workerCtx.Done():
			m.releaseSealSlots(taken)
			return false
		}
	}
	return true
}

func (m *Manager) releaseSealSlots(n int) {
	for range n {
		m.sealSlots <- struct{}{}
	}
}

func (m *Manager) claimPendingSpool() (claimedSealJob, bool) {
	store := m.openStore()
	if store == nil {
		return claimedSealJob{}, false
	}
	store.metaMu.Lock()
	defer store.metaMu.Unlock()
	if store.closed || len(store.pendingSpools) == 0 {
		return claimedSealJob{}, false
	}
	for _, pe := range store.pendingSpools {
		if pe != nil && !pe.sealing && pe.spool != nil && pe.spool.fileRef != nil {
			if pe.spool.fileRef.Acquire() {
				pe.sealing = true
				return claimedSealJob{
					store:    store,
					entry:    pe,
					spool:    pe.spool,
					reason:   pe.reason,
					purgeGen: store.purgeGen,
					ctx:      store.storeCtx,
				}, true
			}
		}
	}
	return claimedSealJob{}, false
}

// unclaimPendingSpool hands back a claimed spool that was never sealed.
func (m *Manager) unclaimPendingSpool(job claimedSealJob) {
	store := job.store
	store.metaMu.Lock()
	if !store.closed && store.purgeGen == job.purgeGen {
		job.entry.sealing = false
		store.broadcastSealWaitLocked()
	}
	store.metaMu.Unlock()
	m.releaseFileRefs(job.spool.fileRef)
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

func (m *Manager) finishSealAndRelease(store *Store, segSeq uint64, refs ...*fileRef) {
	m.releaseFileRefs(refs...)
	store.metaMu.Lock()
	store.removeFinishingSealSeqLocked(segSeq)
	store.broadcastSealWaitLocked()
	store.metaMu.Unlock()
}

// sealPendingSpool seals a claimed spool while holding slots seal slots. A
// seal holding fewer than all of them plans at most
// sealSharedSlotMaxPartitions partitions.
func (m *Manager) sealPendingSpool(job claimedSealJob, slots int) {
	store := job.store
	sp := job.spool
	workerRefReleased := false
	defer func() {
		if !workerRefReleased {
			m.releaseFileRefs(sp.fileRef)
		}
	}()

	maxSegSeries := m.maxSegmentSeries()
	maxParts := sealSharedSlotMaxPartitions
	if slots >= config.HistoryMaxConcurrentSeals {
		maxParts = defaultSealMaxPartitions
	}
	if m.sealHook != nil {
		m.sealHook(slots, len(m.sealSlots))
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
				Root:               store.root,
				SpoolRelPath:       sp.relPath,
				PublishedOffset:    sp.publishedOffsetBytes(),
				SegmentSeq:         sp.segmentSeq,
				IngestEpochID:      sp.ingestEpochID,
				MetricCounts:       sp.metricCounts,
				DiskBudget:         m.budget,
				Evictor:            m.evictor,
				LiveRefs:           &store.liveRefs,
				OnZeroLive:         store.onZeroLive,
				ZstdPool:           m.zstdPool,
				MaxSegmentSeries:   maxSegSeries,
				PartitionThreshold: m.sealThreshold(),
				MaxPartitions:      maxParts,
				AllocSeq:           allocSeq,
				Now:                m.now,
				FaultHooks:         m.faultHooks,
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
			store.metaMu.Lock()
			if !store.closed && store.purgeGen == job.purgeGen {
				for _, pe := range store.pendingSpools {
					if pe == job.entry {
						pe.sealing = false
						break
					}
				}
				store.broadcastSealWaitLocked()
			}
			store.metaMu.Unlock()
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
		store.metaMu.Lock()
		if !store.closed && store.purgeGen == job.purgeGen {
			if store.removePendingSpoolLocked(job.entry) {
				_ = sp.fileRef.MarkDeleted()
				detachRefs = append(detachRefs, sp.fileRef)
				store.addFinishingSealSeqLocked(sp.segmentSeq)
				addedFinishing = true
			}
			store.recomputeRetainedLocked()
			store.updateActiveRAMLocked()
		}
		store.metaMu.Unlock()

		if addedFinishing {
			detachRefs = append(detachRefs, sp.fileRef)
			workerRefReleased = true
			m.finishSealAndRelease(store, sp.segmentSeq, detachRefs...)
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

	store.metaMu.Lock()
	if store.closed || store.purgeGen != job.purgeGen {
		for _, seg := range newSegs {
			seg.markDeleted()
			if seg.file != nil {
				_ = seg.file.MarkDeleted()
				toRelease = append(toRelease, seg.file)
			}
		}
	} else {
		committed = true
		store.sealedSegments = append(store.sealedSegments, newSegs...)
		slices.SortFunc(store.sealedSegments, func(a, b *sealedSegment) int {
			return cmp.Compare(a.segmentSeq, b.segmentSeq)
		})
		if store.removePendingSpoolLocked(job.entry) {
			_ = sp.fileRef.MarkDeleted()
			toRelease = append(toRelease, sp.fileRef)
			store.addFinishingSealSeqLocked(sp.segmentSeq)
			addedFinishing = true
		}
		store.recomputeRetainedLocked()
		store.updateActiveRAMLocked()
	}
	store.metaMu.Unlock()

	if addedFinishing {
		toRelease = append(toRelease, sp.fileRef)
		workerRefReleased = true
		m.finishSealAndRelease(store, sp.segmentSeq, toRelease...)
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
	store := m.openStore()
	if store == nil {
		return claimedCoalesceJob{}, false
	}

	now := m.now()
	var (
		run       []*sealedSegment
		refs      []*fileRef
		abortRefs []*fileRef
		purgeGen  uint64
		storeCtx  context.Context
	)

	store.metaMu.Lock()
	if !store.closed && len(store.sealedSegments) >= coalesceMinFanIn {
		hasOpenEpoch := func(epochID int64) bool {
			if store.activeSpool != nil && store.activeSpool.hasTS && store.activeSpool.ingestEpochID <= epochID {
				return true
			}
			for _, pe := range store.pendingSpools {
				if pe != nil && pe.spool != nil && pe.spool.ingestEpochID <= epochID {
					return true
				}
			}
			return false
		}
		hasOpenSpoolBetween := func(minSeq, maxSeq uint64) bool {
			if store.activeSpool != nil && store.activeSpool.hasTS &&
				store.activeSpool.segmentSeq > minSeq && store.activeSpool.segmentSeq < maxSeq {
				return true
			}
			for _, pe := range store.pendingSpools {
				if pe != nil && pe.spool != nil &&
					pe.spool.segmentSeq > minSeq && pe.spool.segmentSeq < maxSeq {
					return true
				}
			}
			return false
		}

		cand := selectCoalesceRun(store.sealedSegments, now, hasOpenEpoch, hasOpenSpoolBetween)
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
				purgeGen = store.purgeGen
				storeCtx = store.storeCtx
			} else {
				abortRefs = refs
				refs = nil
			}
		}
	}
	store.metaMu.Unlock()

	if len(abortRefs) > 0 {
		m.releaseFileRefs(abortRefs...)
	}
	if len(run) < coalesceMinFanIn {
		return claimedCoalesceJob{}, false
	}
	return claimedCoalesceJob{
		store:    store,
		run:      run,
		refs:     refs,
		purgeGen: purgeGen,
		ctx:      storeCtx,
	}, true
}

// unclaimCoalesceRun hands back a claimed run that was never coalesced.
func (m *Manager) unclaimCoalesceRun(job claimedCoalesceJob) {
	job.store.metaMu.Lock()
	for _, seg := range job.run {
		seg.coalescing = false
	}
	job.store.metaMu.Unlock()
	m.releaseFileRefs(job.refs...)
}

func (m *Manager) coalesceRun(job claimedCoalesceJob) bool {
	store := job.store
	defer m.releaseFileRefs(job.refs...)

	maxSegSeries := m.maxSegmentSeries()

	l1Segs, err := coalesceSegments(job.ctx, coalesceOptions{
		Root:             store.root,
		Inputs:           job.run,
		DiskBudget:       m.budget,
		Evictor:          m.evictor,
		LiveRefs:         &store.liveRefs,
		OnZeroLive:       store.onZeroLive,
		ZstdPool:         m.zstdPool,
		MaxSegmentSeries: maxSegSeries,
		Now:              m.now,
		FaultHooks:       m.faultHooks,
	})

	if err != nil {
		var corruptErr *corruptInputError
		if errors.As(err, &corruptErr) {
			m.obs.ObserveDiskError("read")
			m.logger.Warn("quarantining corrupt L0 history segment during coalescing")

			var corruptRef *fileRef
			store.metaMu.Lock()
			for i, seg := range job.run {
				seg.coalescing = false
				if i == corruptErr.inputIndex && !store.closed && store.purgeGen == job.purgeGen {
					if store.removeSealedSegmentLocked(seg) {
						seg.markDeleted()
						if seg.file != nil {
							_ = seg.file.MarkDeleted()
							corruptRef = seg.file
						}
					}
				}
			}
			if !store.closed && store.purgeGen == job.purgeGen {
				store.recomputeRetainedLocked()
			}
			store.metaMu.Unlock()

			m.releaseFileRefs(corruptRef)
			return true
		}

		// Preserve all L0 inputs intact on ENOSPC, EIO, cancellation, or
		// unexpected errors; return false on non-cancel failures so runWorker
		// waits for the next trigger instead of tight-spinning.
		store.metaMu.Lock()
		for _, seg := range job.run {
			seg.coalescing = false
		}
		store.metaMu.Unlock()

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

	store.metaMu.Lock()
	if store.closed || store.purgeGen != job.purgeGen {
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
		kept := store.sealedSegments[:0]
		for _, seg := range store.sealedSegments {
			if _, replaced := runSet[seg]; !replaced {
				kept = append(kept, seg)
			}
		}
		clear(store.sealedSegments[len(kept):])
		store.sealedSegments = append(kept, l1Segs...)
		slices.SortFunc(store.sealedSegments, func(a, b *sealedSegment) int {
			return cmp.Compare(a.segmentSeq, b.segmentSeq)
		})
		store.recomputeRetainedLocked()
	}
	store.metaMu.Unlock()

	m.releaseFileRefs(toRelease...)

	if committed && len(l1Segs) > 0 {
		m.obs.ObserveSegmentSealed("coalesce")
	}

	if m.budget != nil && m.budget.Cap() > 0 && m.budget.GlobalLiveTotal() > m.budget.Cap() {
		m.runEviction(m.budget.Cap())
	}
	return true
}
