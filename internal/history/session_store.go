// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

const spoolSeqStride uint64 = 1024

var (
	errSealBackpressure = errors.New("history: pending spools full")
	errSessionClosed    = errors.New("history: session closed")
)

type pendingSpoolEntry struct {
	spool   *activeSpool
	reason  string
	sealing bool
}

// SessionStore owns one session's rolling scratch-disk metric history:
// one sequential s2-framed ActiveSpool, bounded pending closed spools awaiting
// background sealing, and O(1) RAM envelopes for immutable L0/L1 .csg segments.
//
// Lock ordering invariant: diskEvictor.mu -> SessionStore.metaMu -> fileRef.mu.
// fileRef.Release is never called while holding metaMu, diskEvictor.mu, or
// Manager.sessionsMu.
type SessionStore struct {
	mgr             *Manager
	root            *os.Root
	uid             string
	dirRelPath      string
	hasher          seriesHasher
	staggerInterval time.Duration
	seriesQuota     *spoolSessionQuota

	liveRefs      atomic.Int64
	closedAtomic  atomic.Bool
	dirRemoveOnce sync.Once
	dirRemoved    atomic.Bool
	zeroLiveOnce  sync.Once
	zeroLiveCh    chan struct{}
	onZeroLive    func()

	metaMu                 sync.RWMutex
	closed                 bool
	purgeGen               uint64
	sessionCtx             context.Context
	sessionCancel          context.CancelFunc
	nextSpoolBaseSeq       uint64
	firstSpool             bool
	activeSpool            *activeSpool
	activeSpoolRAMBytes    int64
	pendingSpools          []*pendingSpoolEntry
	finishingSealSeqs      []uint64
	sealedSegments         []*sealedSegment
	diskEvictedUntilMs     int64
	diskCapEvictionsTotal  uint64
	hasRetainedSamples     bool
	oldestRetainedSampleMs int64
	sealWaitCh             chan struct{}
}

var _ evictableSession = (*SessionStore)(nil)

func (s *SessionStore) signalZeroLive() {
	s.zeroLiveOnce.Do(func() {
		if s.zeroLiveCh != nil {
			close(s.zeroLiveCh)
		}
	})
}

func (s *SessionStore) isDraining() bool {
	return s != nil && (s.liveRefs.Load() > 0 || !s.dirRemoved.Load())
}

func (s *SessionStore) sessionUID() string {
	return s.uid
}

func (s *SessionStore) peekOldestEvictable() (int64, bool) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	if s.closed {
		return 0, false
	}
	_, maxTS, ok := peekOldestEvictableLocked(s.sealedSegments)
	return maxTS, ok
}

func (s *SessionStore) detachOldestEvictable(nowMs int64) (*sealedSegment, bool) {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	if s.closed {
		return nil, false
	}
	seg, ok := detachOldestEvictableLocked(&s.sealedSegments, &s.diskEvictedUntilMs, &s.diskCapEvictionsTotal, nowMs)
	if ok {
		s.recomputeRetainedLocked()
	}
	return seg, ok
}

func (s *SessionStore) detachExpiredSegments(cutoffMs int64) []*sealedSegment {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	if s.closed {
		return nil
	}
	detached := detachExpiredSegmentsLocked(&s.sealedSegments, cutoffMs)
	if len(detached) > 0 {
		s.recomputeRetainedLocked()
	}
	return detached
}

func (s *SessionStore) allocSpoolBaseSeqLocked() uint64 {
	s.nextSpoolBaseSeq += spoolSeqStride
	return s.nextSpoolBaseSeq
}

func (s *SessionStore) recomputeRetainedLocked() {
	var (
		has    bool
		oldest int64
	)
	consider := func(ts int64) {
		if !has || ts < oldest {
			has = true
			oldest = ts
		}
	}
	if s.activeSpool != nil && s.activeSpool.hasTS {
		consider(s.activeSpool.minTS)
	}
	for _, pe := range s.pendingSpools {
		if pe != nil && pe.spool != nil && pe.spool.hasTS {
			consider(pe.spool.minTS)
		}
	}
	for _, seg := range s.sealedSegments {
		if seg != nil && !seg.isDeleted() && seg.envelope.hasTS {
			consider(seg.minTS)
		}
	}
	s.hasRetainedSamples = has
	if has {
		s.oldestRetainedSampleMs = oldest
	} else {
		s.oldestRetainedSampleMs = 0
	}
}

func (s *SessionStore) updateActiveRAMLocked() {
	var cur int64
	if s.activeSpool != nil {
		cur += s.activeSpool.estRAMBytes()
	}
	for _, pe := range s.pendingSpools {
		if pe != nil && pe.spool != nil {
			cur += pe.spool.estRAMBytes()
		}
	}
	delta := cur - s.activeSpoolRAMBytes
	s.activeSpoolRAMBytes = cur
	if delta != 0 && s.mgr != nil {
		s.mgr.activeBufferBytes.Add(delta)
	}
}

func (s *SessionStore) broadcastSealWaitLocked() {
	if s.sealWaitCh != nil {
		close(s.sealWaitCh)
	}
	s.sealWaitCh = make(chan struct{})
}

func (s *SessionStore) addFinishingSealSeqLocked(seq uint64) {
	s.finishingSealSeqs = append(s.finishingSealSeqs, seq)
}

func (s *SessionStore) removeFinishingSealSeqLocked(seq uint64) {
	for i, cur := range s.finishingSealSeqs {
		if cur == seq {
			copy(s.finishingSealSeqs[i:], s.finishingSealSeqs[i+1:])
			s.finishingSealSeqs = s.finishingSealSeqs[:len(s.finishingSealSeqs)-1]
			return
		}
	}
}

func (s *SessionStore) removePendingSpoolLocked(target *pendingSpoolEntry) bool {
	for i, pe := range s.pendingSpools {
		if pe == target {
			copy(s.pendingSpools[i:], s.pendingSpools[i+1:])
			s.pendingSpools[len(s.pendingSpools)-1] = nil
			s.pendingSpools = s.pendingSpools[:len(s.pendingSpools)-1]
			return true
		}
	}
	return false
}

func (s *SessionStore) removeSealedSegmentLocked(target *sealedSegment) bool {
	for i, seg := range s.sealedSegments {
		if seg == target {
			copy(s.sealedSegments[i:], s.sealedSegments[i+1:])
			s.sealedSegments[len(s.sealedSegments)-1] = nil
			s.sealedSegments = s.sealedSegments[:len(s.sealedSegments)-1]
			return true
		}
	}
	return false
}

func (s *SessionStore) rotateActiveSpoolLocked(reason string) (*fileRef, error) {
	sp := s.activeSpool
	if sp == nil {
		return nil, nil
	}
	s.activeSpool = nil
	s.firstSpool = false

	closeErr := sp.closeForSeal()
	if !sp.hasTS || sp.publishedOffsetBytes() <= 0 {
		_ = sp.fileRef.MarkDeleted()
		s.updateActiveRAMLocked()
		return sp.fileRef, closeErr
	}

	s.pendingSpools = append(s.pendingSpools, &pendingSpoolEntry{
		spool:  sp,
		reason: reason,
	})
	s.updateActiveRAMLocked()
	return nil, closeErr
}

func (s *SessionStore) rotateIfAged(now time.Time, effMax int64, maxPending int) bool {
	var discardRef *fileRef
	rotated := false

	s.metaMu.Lock()
	if !s.closed && s.activeSpool != nil && s.activeSpool.hasTS && len(s.pendingSpools) < maxPending {
		if shouldRot, reason := s.activeSpool.shouldRotate(now, effMax); shouldRot {
			discardRef, _ = s.rotateActiveSpoolLocked(reason)
			rotated = discardRef == nil
		}
	}
	s.metaMu.Unlock()

	if discardRef != nil {
		s.mgr.releaseFileRefs(discardRef)
	}
	return rotated
}

func canonicaliseSeriesLabels(in []pipeline.LabelPair) ([]pipeline.LabelPair, bool) {
	if len(in) == 0 {
		return nil, false
	}
	fastOK := true
	hasMetric := false
	for i, lp := range in {
		if lp.Name == "" || lp.Value == "" {
			fastOK = false
			break
		}
		if i > 0 && in[i-1].Name >= lp.Name {
			fastOK = false
			break
		}
		if lp.Name == csgMetricNameLabel {
			hasMetric = true
		}
	}
	if fastOK && hasMetric {
		return in, true
	}

	out := make([]pipeline.LabelPair, 0, len(in))
	for _, lp := range in {
		if lp.Name == "" || lp.Value == "" {
			continue
		}
		out = append(out, lp)
	}
	if len(out) == 0 {
		return nil, false
	}
	slices.SortStableFunc(out, func(a, b pipeline.LabelPair) int {
		return strings.Compare(a.Name, b.Name)
	})
	dedup := out[:0]
	for _, lp := range out {
		if len(dedup) > 0 && dedup[len(dedup)-1].Name == lp.Name {
			dedup[len(dedup)-1] = lp
			continue
		}
		dedup = append(dedup, lp)
	}
	if metricNameFromLabels(dedup) == "" {
		return nil, false
	}
	return dedup, true
}

func extractBatchObservations(batch *pipeline.Batch, sr *pipeline.SeriesRecord) ([]pipeline.FloatSample, []pipeline.HistogramSample, []spoolExemplarInput, uint64) {
	var floats []pipeline.FloatSample
	if sr.SamplesLen > 0 {
		start := uint64(sr.SamplesOff)
		end := start + uint64(sr.SamplesLen)
		if end <= uint64(len(batch.FloatSamples)) {
			floats = batch.FloatSamples[start:end]
		}
	}

	var hists []pipeline.HistogramSample
	var validHists uint64
	if sr.HistogramsLen > 0 {
		start := uint64(sr.HistogramsOff)
		end := start + uint64(sr.HistogramsLen)
		if end <= uint64(len(batch.Histograms)) {
			hists = batch.Histograms[start:end]
			for i := range hists {
				if hists[i].Int != nil || hists[i].Float != nil {
					validHists++
				}
			}
		}
	}

	var exemplars []spoolExemplarInput
	if sr.ExemplarsLen > 0 {
		start := uint64(sr.ExemplarsOff)
		end := start + uint64(sr.ExemplarsLen)
		if end <= uint64(len(batch.Exemplars)) {
			rawEx := batch.Exemplars[start:end]
			exemplars = make([]spoolExemplarInput, 0, len(rawEx))
			for _, ex := range rawEx {
				var exLabels []pipeline.LabelPair
				if ex.LabelsLen > 0 {
					lStart := uint64(ex.LabelsOff)
					lEnd := lStart + uint64(ex.LabelsLen)
					if lEnd <= uint64(len(batch.ExemplarLabels)) {
						exLabels = batch.ExemplarLabels[lStart:lEnd]
					}
				}
				exemplars = append(exemplars, spoolExemplarInput{
					TimestampMs: ex.TimestampMs,
					Value:       ex.Value,
					Labels:      exLabels,
				})
			}
		}
	}

	total := uint64(len(floats)) + validHists + uint64(len(exemplars))
	return floats, hists, exemplars, total
}

// Record appends admitted float samples, native histograms, and exemplars from
// eval into the session's ActiveSpool and returns the total number of samples
// and exemplars dropped due to out-of-window or future-skew timestamps.
//
// Record never blocks waiting on background sealing or cross-session eviction,
// and returns 0 immediately when s is nil, closed, disabled, or when fwd
// represents a retryable downstream rejection.
func (s *SessionStore) Record(
	_ context.Context,
	eval pipeline.EvaluatedBatch,
	fwd pipeline.ForwardResult,
	admitted []bool,
) (droppedOOW uint64) {
	if s == nil || s.mgr == nil || !s.mgr.enabled || eval.Input == nil {
		return 0
	}
	if !fwd.Accepted && fwd.Retryable {
		return 0
	}
	if s.closedAtomic.Load() {
		return 0
	}

	batch := eval.Input
	if len(batch.Series) == 0 {
		return 0
	}

	var (
		writes           []spoolSeriesWrite
		overflowDropped  uint64
		totalAdmittedObs uint64
	)

	for i := range batch.Series {
		sr := &batch.Series[i]
		floats, hists, exemplars, obsCount := extractBatchObservations(batch, sr)
		if obsCount == 0 {
			continue
		}
		if admitted != nil {
			if i >= len(admitted) || (i < len(admitted) && !admitted[i]) {
				overflowDropped += obsCount
				continue
			}
		}
		canonLabels, ok := canonicaliseSeriesLabels(sr.Labels)
		if !ok {
			overflowDropped += obsCount
			continue
		}
		if writes == nil {
			writes = make([]spoolSeriesWrite, 0, len(batch.Series)-i)
		}
		writes = append(writes, spoolSeriesWrite{
			Labels:     canonLabels,
			Floats:     floats,
			Histograms: hists,
			Exemplars:  exemplars,
		})
		totalAdmittedObs += obsCount
	}

	if overflowDropped > 0 {
		s.mgr.obs.ObserveSamplesDropped("overflow", overflowDropped)
	}
	if len(writes) == 0 {
		return 0
	}

	now := s.mgr.now()
	receivedAt := batch.ReceivedAt
	if receivedAt.IsZero() {
		receivedAt = now
	}
	oooWindow := min(s.mgr.cfg.HistoryRetention, config.HistoryMaxOOOWindow)
	futureCeil := now.UnixMilli() + config.HistoryMaxFutureSkew.Milliseconds()

	// Lock-free degradation fast path.
	if degReason, backoffActive := s.mgr.degrade.isDegraded(now); degReason != "" {
		if backoffActive {
			s.mgr.obs.ObserveSamplesDropped("disk_degraded", totalAdmittedObs)
			return 0
		}

		effSpoolMax := computeEffectiveSpoolMaxBytes(s.mgr.budget.Cap(), s.mgr.activeSessionCount())
		var (
			probeOOW   uint64
			probeErr   error
			probeRanOp bool
		)
		attempted, recovered := s.mgr.degrade.tryProbeRecovery(
			now,
			func() (bool, error) {
				return checkFreeSpaceForProbe(s.mgr.rootDir, effSpoolMax)
			},
			func() error {
				probeRanOp = true
				probeOOW, probeErr = s.recordToSpool(writes, totalAdmittedObs, now, receivedAt, oooWindow, futureCeil, true)
				return probeErr
			},
		)
		if recovered {
			return probeOOW
		}
		if !attempted || !probeRanOp {
			s.mgr.obs.ObserveSamplesDropped("disk_degraded", totalAdmittedObs)
			return 0
		}
		if errors.Is(probeErr, errSealBackpressure) {
			return probeOOW
		}
		return probeOOW
	}

	oow, _ := s.recordToSpool(writes, totalAdmittedObs, now, receivedAt, oooWindow, futureCeil, false)
	return oow
}

func (s *SessionStore) recordToSpool(
	writes []spoolSeriesWrite,
	totalAdmittedObs uint64,
	now time.Time,
	receivedAt time.Time,
	oooWindow time.Duration,
	futureCeil int64,
	inProbe bool,
) (uint64, error) {
	// Compute scaling parameters before taking s.metaMu so Manager.sessionsMu
	// is never acquired inside SessionStore.metaMu.
	capBytes := s.mgr.budget.Cap()
	effSpoolMax := computeEffectiveSpoolMaxBytes(capBytes, s.mgr.activeSessionCount())
	maxPending := config.HistoryMaxPendingSpools
	if capBytes <= 128<<20 {
		maxPending = 1
	}

	var (
		toRelease []*fileRef
		rotated   bool
		res       spoolAppendResult
		writeErr  error
	)

	s.metaMu.Lock()
	if s.closed {
		s.metaMu.Unlock()
		return 0, errSessionClosed
	}

	if s.activeSpool != nil {
		if s.activeSpool.broken {
			sp := s.activeSpool
			s.activeSpool = nil
			_ = sp.closeForSeal()
			if sp.hasTS && sp.publishedOffsetBytes() > 0 && len(s.pendingSpools) < maxPending {
				s.pendingSpools = append(s.pendingSpools, &pendingSpoolEntry{
					spool:  sp,
					reason: "spool_size",
				})
				rotated = true
			} else {
				_ = sp.fileRef.MarkDeleted()
				toRelease = append(toRelease, sp.fileRef)
			}
			s.updateActiveRAMLocked()
		} else if shouldRot, reason := s.activeSpool.shouldRotate(now, effSpoolMax); shouldRot {
			if !s.activeSpool.hasTS {
				s.activeSpool.createdAt = now
				s.activeSpool.ingestEpochID = ingestEpochForTime(now)
				s.activeSpool.rotateInterval = config.HistorySpoolInterval
			} else {
				if len(s.pendingSpools) >= maxPending {
					s.metaMu.Unlock()
					s.mgr.releaseFileRefs(toRelease...)
					s.mgr.notifyWorkers()
					s.mgr.obs.ObserveSamplesDropped("seal_backpressure", totalAdmittedObs)
					return 0, errSealBackpressure
				}
				discardRef, rotErr := s.rotateActiveSpoolLocked(reason)
				if discardRef != nil {
					toRelease = append(toRelease, discardRef)
				} else {
					rotated = true
				}
				if rotErr != nil && classifyDiskError(rotErr) != "" {
					s.metaMu.Unlock()
					s.mgr.releaseFileRefs(toRelease...)
					if rotated {
						s.mgr.notifyWorkers()
					}
					s.handleSpoolWriteError(rotErr, now, totalAdmittedObs, inProbe)
					return 0, rotErr
				}
			}
		}
	}

	if s.activeSpool == nil {
		seq := s.allocSpoolBaseSeqLocked()
		relPath := path.Join(s.dirRelPath, fmt.Sprintf("spool-%d.s2", seq))
		rotInterval := config.HistorySpoolInterval
		if s.firstSpool {
			rotInterval = s.staggerInterval
		}
		sp, err := newActiveSpool(activeSpoolOptions{
			Root:           s.root,
			RelPath:        relPath,
			SessionUID:     s.uid,
			SegmentSeq:     seq,
			CreatedAt:      now,
			RotateInterval: rotInterval,
			Hasher:         s.hasher,
			DiskBudget:     s.mgr.budget,
			SeriesBudget:   s.mgr.seriesBudget,
			SeriesQuota:    s.seriesQuota,
			LiveRefs:       &s.liveRefs,
			OnZeroLive:     s.onZeroLive,
		})
		if err != nil {
			s.metaMu.Unlock()
			s.mgr.releaseFileRefs(toRelease...)
			if rotated {
				s.mgr.notifyWorkers()
			}
			s.handleSpoolWriteError(err, now, totalAdmittedObs, inProbe)
			return 0, err
		}
		s.activeSpool = sp
		s.updateActiveRAMLocked()
	}

	oooFloor := max(now.UnixMilli()-oooWindow.Milliseconds(), s.diskEvictedUntilMs)
	res, writeErr = s.activeSpool.appendBatch(writes, spoolAppendOptions{
		ReceivedAt:    receivedAt,
		EnforceWindow: true,
		MinAllowedTS:  oooFloor,
		MaxAllowedTS:  futureCeil,
	})
	if writeErr != nil {
		sp := s.activeSpool
		s.activeSpool = nil
		_ = sp.closeForSeal()
		if sp.hasTS && sp.publishedOffsetBytes() > 0 && len(s.pendingSpools) < maxPending {
			s.pendingSpools = append(s.pendingSpools, &pendingSpoolEntry{
				spool:  sp,
				reason: "spool_size",
			})
			rotated = true
		} else {
			_ = sp.fileRef.MarkDeleted()
			toRelease = append(toRelease, sp.fileRef)
		}
		s.recomputeRetainedLocked()
		s.updateActiveRAMLocked()
		s.metaMu.Unlock()

		s.mgr.releaseFileRefs(toRelease...)
		if rotated {
			s.mgr.notifyWorkers()
		}
		if res.DroppedOutOfWin > 0 {
			s.mgr.obs.ObserveSamplesDropped("out_of_window", res.DroppedOutOfWin)
		}
		if res.DroppedFutureSkew > 0 {
			s.mgr.obs.ObserveSamplesDropped("future_skew", res.DroppedFutureSkew)
		}
		if res.DroppedSeriesCap > 0 {
			s.mgr.obs.ObserveSamplesDropped("series_cap", res.DroppedSeriesCap)
		}
		accounted := res.DroppedOutOfWin + res.DroppedFutureSkew + res.DroppedSeriesCap
		droppedDegraded := totalAdmittedObs
		if accounted < droppedDegraded {
			droppedDegraded -= accounted
		} else {
			droppedDegraded = 0
		}
		s.handleSpoolWriteError(writeErr, now, droppedDegraded, inProbe)
		return res.DroppedOutOfWin + res.DroppedFutureSkew, writeErr
	}

	if s.activeSpool.hasTS {
		if !s.hasRetainedSamples || s.activeSpool.minTS < s.oldestRetainedSampleMs {
			s.hasRetainedSamples = true
			s.oldestRetainedSampleMs = s.activeSpool.minTS
		}
	}
	if shouldRot, reason := s.activeSpool.shouldRotate(now, effSpoolMax); shouldRot && s.activeSpool.hasTS && len(s.pendingSpools) < maxPending {
		discardRef, _ := s.rotateActiveSpoolLocked(reason)
		if discardRef != nil {
			toRelease = append(toRelease, discardRef)
		} else {
			rotated = true
		}
	}
	s.updateActiveRAMLocked()
	s.metaMu.Unlock()

	s.mgr.releaseFileRefs(toRelease...)

	if res.DroppedOutOfWin > 0 {
		s.mgr.obs.ObserveSamplesDropped("out_of_window", res.DroppedOutOfWin)
	}
	if res.DroppedFutureSkew > 0 {
		s.mgr.obs.ObserveSamplesDropped("future_skew", res.DroppedFutureSkew)
	}
	if res.DroppedSeriesCap > 0 {
		s.mgr.obs.ObserveSamplesDropped("series_cap", res.DroppedSeriesCap)
	}

	if rotated {
		s.mgr.notifyWorkers()
	}

	if capBytes > 0 {
		threshold := (capBytes/10)*9 + ((capBytes%10)*9)/10
		if s.mgr.budget.GlobalLiveTotal() > threshold {
			s.mgr.triggerEviction()
		}
	}

	return res.DroppedOutOfWin + res.DroppedFutureSkew, nil
}

func (s *SessionStore) handleSpoolWriteError(err error, now time.Time, dropped uint64, inProbe bool) {
	reason := classifyDiskError(err)
	if reason != "" {
		if !inProbe {
			s.mgr.degrade.markDegraded(reason, "seal", now, s.mgr.obs, s.mgr.logger)
		}
		if reason == degradedReasonDiskFull {
			s.mgr.triggerEviction()
		}
	} else {
		s.mgr.obs.ObserveDiskError("seal")
	}
	if dropped > 0 {
		s.mgr.obs.ObserveSamplesDropped("disk_degraded", dropped)
	}
}

// ForceSeal rotates any non-empty ActiveSpool into pendingSpools, triggers the
// background seal workers, and waits until all pending spools up to that point
// have sealed into immutable L0 .csg segments (or until the session is purged,
// closed, or ctx expires).
func (s *SessionStore) ForceSeal(ctx context.Context) error {
	if s == nil || s.mgr == nil || !s.mgr.enabled {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var (
		discardRef    *fileRef
		startPurgeGen uint64
		targetSeq     uint64
		hasTarget     bool
	)

	s.metaMu.Lock()
	if s.closed {
		s.metaMu.Unlock()
		return errSessionClosed
	}
	startPurgeGen = s.purgeGen
	if s.activeSpool != nil && s.activeSpool.hasTS && s.activeSpool.publishedOffsetBytes() > 0 {
		targetSeq = s.activeSpool.segmentSeq
		discardRef, _ = s.rotateActiveSpoolLocked("age")
		if discardRef == nil {
			hasTarget = true
		}
	}
	if !hasTarget && len(s.pendingSpools) > 0 {
		targetSeq = s.pendingSpools[len(s.pendingSpools)-1].spool.segmentSeq
		hasTarget = true
	}
	if !hasTarget && len(s.finishingSealSeqs) > 0 {
		targetSeq = slices.Max(s.finishingSealSeqs)
		hasTarget = true
	}
	s.metaMu.Unlock()

	if discardRef != nil {
		s.mgr.releaseFileRefs(discardRef)
	}
	if !hasTarget {
		return nil
	}

	s.mgr.notifyWorkers()

	for {
		s.metaMu.Lock()
		if s.closed {
			s.metaMu.Unlock()
			return errSessionClosed
		}
		if s.purgeGen != startPurgeGen {
			s.metaMu.Unlock()
			return nil
		}
		stillPending := false
		for _, pe := range s.pendingSpools {
			if pe != nil && pe.spool != nil && pe.spool.segmentSeq <= targetSeq {
				stillPending = true
				break
			}
		}
		if !stillPending {
			for _, seq := range s.finishingSealSeqs {
				if seq <= targetSeq {
					stillPending = true
					break
				}
			}
		}
		if !stillPending {
			s.metaMu.Unlock()
			return nil
		}
		waitCh := s.sealWaitCh
		s.metaMu.Unlock()

		s.mgr.notifyWorkers()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.mgr.workerCtx.Done():
			return errManagerClosed
		}
	}
}

// Snapshot atomically pins all sealed .csg segments, pending closed spools, and
// the current ActiveSpool (up to its atomic publishedOffset) overlapping
// [max(mint, effective_retention_start_ms), maxt] under a brief read lock with
// zero disk I/O or buffer mutation.
//
// Callers must invoke Release() on the returned ReadSnapshot when finished.
func (s *SessionStore) Snapshot(mint, maxt int64) (*ReadSnapshot, error) {
	if s == nil || s.mgr == nil || !s.mgr.enabled {
		return newEmptySnapshot(mint, maxt, nil, nil, nil), nil
	}

	nowMs := s.mgr.now().UnixMilli()

	s.metaMu.RLock()
	if s.closed {
		s.metaMu.RUnlock()
		return nil, errSessionClosed
	}

	rs := computeRetentionStatus(
		nowMs,
		s.mgr.cfg.HistoryRetention.Milliseconds(),
		s.diskEvictedUntilMs,
		s.hasRetainedSamples,
		s.oldestRetainedSampleMs,
	)

	effMint := mint
	if rs.effectiveRetentionStartMs != nil && effMint < *rs.effectiveRetentionStartMs {
		effMint = *rs.effectiveRetentionStartMs
	}

	if rs.effectiveRetentionStartMs == nil || maxt < effMint {
		s.metaMu.RUnlock()
		return newEmptySnapshot(effMint, maxt, rs.effectiveRetentionStartMs, s.mgr.obs, s.mgr.logger), nil
	}

	var (
		pinnedSegs   []snapshotSegment
		pinnedSpools []snapshotSpool
		pinnedRefs   []*fileRef
		nextSrcID    uint64 = 1
	)

	for _, seg := range s.sealedSegments {
		if seg == nil || seg.isDeleted() || !seg.envelope.hasTS {
			continue
		}
		if seg.maxTS < effMint || seg.minTS > maxt {
			continue
		}
		if seg.file == nil || !seg.file.Acquire() {
			continue
		}
		pinnedRefs = append(pinnedRefs, seg.file)
		pinnedSegs = append(pinnedSegs, snapshotSegment{
			src: csgSegmentSource{
				id:      nextSrcID,
				root:    s.root,
				relPath: seg.relPath,
				env:     seg.envelope,
			},
			segmentSeq: seg.segmentSeq,
			minTS:      seg.minTS,
			maxTS:      seg.maxTS,
			hasTS:      seg.envelope.hasTS,
		})
		nextSrcID++
	}

	pinSpool := func(sp *activeSpool) {
		if sp == nil || sp.fileRef == nil || !sp.hasTS {
			return
		}
		pubOff := sp.publishedOffset.Load()
		if pubOff <= 0 {
			return
		}
		if sp.maxTS < effMint || sp.minTS > maxt {
			return
		}
		if !sp.fileRef.Acquire() {
			return
		}
		pinnedRefs = append(pinnedRefs, sp.fileRef)
		pinnedSpools = append(pinnedSpools, snapshotSpool{
			root:            s.root,
			relPath:         sp.relPath,
			publishedOffset: pubOff,
			segmentSeq:      sp.segmentSeq,
			minTS:           sp.minTS,
			maxTS:           sp.maxTS,
			hasTS:           sp.hasTS,
		})
	}

	for _, pe := range s.pendingSpools {
		if pe != nil {
			pinSpool(pe.spool)
		}
	}
	pinSpool(s.activeSpool)

	s.metaMu.RUnlock()

	sr := newSegmentReader(config.QueryMaxOpenFDs, s.mgr.zstdPool, nil, "")
	sr.chunkWindowBytes = chunkWindowBytesFor(len(pinnedSegs))

	return &ReadSnapshot{
		mgr:             s.mgr,
		obs:             s.mgr.obs,
		logger:          s.mgr.logger,
		mint:            effMint,
		maxt:            maxt,
		effRetentionMs:  rs.effectiveRetentionStartMs,
		sr:              sr,
		segments:        pinnedSegs,
		spools:          pinnedSpools,
		pinnedRefs:      pinnedRefs,
		corruptSegments: make(map[int]struct{}),
	}, nil
}

// Purge clears all active, pending, and sealed history for this session,
// cancels in-flight seals and coalesces, resets eviction watermarks and
// degradation backoff, and unlinks detached files once all pinned query
// snapshots release.
func (s *SessionStore) Purge() {
	if s == nil || s.mgr == nil {
		return
	}

	var toRelease []*fileRef

	s.metaMu.Lock()
	if s.closed {
		s.metaMu.Unlock()
		return
	}
	s.purgeGen++
	if s.sessionCancel != nil {
		s.sessionCancel()
	}
	s.sessionCtx, s.sessionCancel = context.WithCancel(s.mgr.workerCtx)

	if s.activeSpool != nil {
		sp := s.activeSpool
		s.activeSpool = nil
		_ = sp.closeForSeal()
		if sp.fileRef != nil {
			_ = sp.fileRef.MarkDeleted()
			toRelease = append(toRelease, sp.fileRef)
		}
	}
	for _, pe := range s.pendingSpools {
		if pe != nil && pe.spool != nil && pe.spool.fileRef != nil {
			_ = pe.spool.fileRef.MarkDeleted()
			toRelease = append(toRelease, pe.spool.fileRef)
		}
	}
	clear(s.pendingSpools)
	s.pendingSpools = nil

	for _, seg := range s.sealedSegments {
		if seg != nil {
			seg.markDeleted()
			if seg.file != nil {
				_ = seg.file.MarkDeleted()
				toRelease = append(toRelease, seg.file)
			}
		}
	}
	clear(s.sealedSegments)
	s.sealedSegments = nil

	s.diskEvictedUntilMs = 0
	s.hasRetainedSamples = false
	s.oldestRetainedSampleMs = 0
	s.firstSpool = true
	s.updateActiveRAMLocked()
	s.broadcastSealWaitLocked()
	s.metaMu.Unlock()

	s.mgr.releaseFileRefs(toRelease...)
	if s.mgr.degrade != nil {
		s.mgr.degrade.resetBackoff()
	}
}

// Close detaches and marks deleted all scratch files belonging to this session,
// unregisters the session from Manager, releases spool series quota, and removes
// sessions/<uid> once all pinned ReadSnapshots have released (liveRefs == 0).
// Close is idempotent.
func (s *SessionStore) Close() {
	if s == nil || s.mgr == nil {
		return
	}

	var toRelease []*fileRef

	s.metaMu.Lock()
	if s.closed {
		s.metaMu.Unlock()
		return
	}
	s.closed = true
	s.closedAtomic.Store(true)
	s.purgeGen++
	if s.sessionCancel != nil {
		s.sessionCancel()
	}

	if s.activeSpool != nil {
		sp := s.activeSpool
		s.activeSpool = nil
		_ = sp.closeForSeal()
		if sp.fileRef != nil {
			_ = sp.fileRef.MarkDeleted()
			toRelease = append(toRelease, sp.fileRef)
		}
	}
	for _, pe := range s.pendingSpools {
		if pe != nil && pe.spool != nil && pe.spool.fileRef != nil {
			_ = pe.spool.fileRef.MarkDeleted()
			toRelease = append(toRelease, pe.spool.fileRef)
		}
	}
	clear(s.pendingSpools)
	s.pendingSpools = nil

	for _, seg := range s.sealedSegments {
		if seg != nil {
			seg.markDeleted()
			if seg.file != nil {
				_ = seg.file.MarkDeleted()
				toRelease = append(toRelease, seg.file)
			}
		}
	}
	clear(s.sealedSegments)
	s.sealedSegments = nil

	s.hasRetainedSamples = false
	s.oldestRetainedSampleMs = 0
	s.updateActiveRAMLocked()
	s.broadcastSealWaitLocked()
	s.metaMu.Unlock()

	if s.mgr.seriesBudget != nil {
		s.mgr.seriesBudget.closeSession(s.seriesQuota)
	}

	// Release session-owned refs and remove the session directory immediately
	// if no external snapshots remain before unregistering, so immediate
	// OpenSession(uid) calls see a clean state while pinned sessions stay in
	// Manager.draining until liveRefs == 0 && dirRemoved == true.
	s.mgr.releaseFileRefs(toRelease...)
	if s.liveRefs.Load() == 0 && s.onZeroLive != nil {
		s.onZeroLive()
	}
	s.mgr.unregisterSession(s)
	if s.liveRefs.Load() == 0 && !s.dirRemoved.Load() && s.onZeroLive != nil {
		s.onZeroLive()
	}
}
