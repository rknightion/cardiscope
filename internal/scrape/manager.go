// SPDX-License-Identifier: Apache-2.0

package scrape

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

// TargetSink identifies the target session and Stage 5 Recorder for a scrape.
type TargetSink struct {
	SessionID  string
	SessionUID string
	Recorder   pipeline.Recorder
}

// ScrapeResult summarises one completed scrape attempt.
type ScrapeResult struct {
	SeriesIngested                   int
	MetricsUpdated                   int
	HistorySamplesDroppedOutOfWindow uint64
	Duration                         time.Duration
}

// TargetStatus is the point-in-time snapshot of one active interval scrape target.
type TargetStatus struct {
	ID                 string
	URL                string
	Interval           time.Duration
	CreatedAt          time.Time
	LastScrapeAt       *time.Time
	LastStatus         string
	LastErrorCode      string
	LastDuration       *time.Duration
	LastSeriesIngested int
	ScrapesTotal       uint64
	ErrorsTotal        uint64
}

// ManagerOptions configures an active scrape Manager.
type ManagerOptions struct {
	Policy         *Policy
	Limiter        *ingest.Limiter
	Pipeline       *pipeline.Pipeline
	Readiness      *selfobs.Readiness
	Observer       selfobs.Observer
	ScrapeObserver selfobs.ScrapeObserver
	Resolver       Resolver
	UserAgent      string
	Logger         *slog.Logger
	Now            func() time.Time
	RetainSamples  bool
}

type sessionState struct {
	sessionCtx     context.Context
	sessionCancel  context.CancelFunc
	inflightCtx    context.Context
	inflightCancel context.CancelFunc

	targets   map[string]*targetEntry
	byCanon   map[string]string
	onceWG    sync.WaitGroup
	targetsWG sync.WaitGroup
}

type targetEntry struct {
	target   ValidatedURL
	interval time.Duration
	cancel   context.CancelFunc
	done     chan struct{}

	mu     sync.Mutex
	status TargetStatus
}

func (e *targetEntry) snapshot() TargetStatus {
	e.mu.Lock()
	defer e.mu.Unlock()
	cp := e.status
	if e.status.LastScrapeAt != nil {
		t := *e.status.LastScrapeAt
		cp.LastScrapeAt = &t
	}
	if e.status.LastDuration != nil {
		d := *e.status.LastDuration
		cp.LastDuration = &d
	}
	return cp
}

// Manager coordinates one-shot scrapes, per-session interval scrape targets,
// disjoint ScrapePoolA admission, flat once/interval concurrency gates, and
// session lifecycle cleanup.
type Manager struct {
	policy         *Policy
	limiter        *ingest.Limiter
	scrapePoolA    *limit.BytePool
	client         *Client
	pipeline       *pipeline.Pipeline
	readiness      *selfobs.Readiness
	observer       selfobs.Observer
	scrapeObserver selfobs.ScrapeObserver
	logger         *slog.Logger
	now            func() time.Time
	jitterFraction func() float64

	onceSem     *limit.CountSemaphore
	intervalSem *limit.CountSemaphore
	inflight    atomic.Int64

	mu           sync.Mutex
	closed       bool
	sessions     map[string]*sessionState
	totalTargets int
	wg           sync.WaitGroup
}

// NewManager constructs a Manager owning its disjoint 8 MiB ScrapePoolA and
// flat once/interval concurrency semaphores.
func NewManager(opts ManagerOptions) *Manager {
	limiter := opts.Limiter
	if limiter == nil {
		limiter = ingest.NewLimiter()
	}
	pipe := opts.Pipeline
	if pipe == nil {
		pipe = &pipeline.Pipeline{
			Mode:      pipeline.ModePredictOnly,
			Evaluator: pipeline.NopEvaluator{},
			Forwarder: pipeline.NopForwarder{},
		}
	}
	readiness := opts.Readiness
	if readiness == nil {
		readiness = selfobs.NewReadiness()
	}
	obs := opts.Observer
	if obs == nil {
		obs = selfobs.NopObserver{}
	}
	scrapeObs := opts.ScrapeObserver
	if scrapeObs == nil {
		if so, ok := obs.(selfobs.ScrapeObserver); ok {
			scrapeObs = so
		} else {
			scrapeObs = selfobs.NopScrapeObserver{}
		}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	scrapePoolA := limit.NewBytePool(config.ScrapePoolABytes, config.ScrapePoolABytes)
	client := NewClient(ClientOptions{
		Policy:        opts.Policy,
		Limiter:       limiter,
		ScrapePoolA:   scrapePoolA,
		Resolver:      opts.Resolver,
		UserAgent:     opts.UserAgent,
		Now:           nowFn,
		RetainSamples: opts.RetainSamples,
	})

	return &Manager{
		policy:         opts.Policy,
		limiter:        limiter,
		scrapePoolA:    scrapePoolA,
		client:         client,
		pipeline:       pipe,
		readiness:      readiness,
		observer:       obs,
		scrapeObserver: scrapeObs,
		logger:         logger,
		now:            nowFn,
		jitterFraction: defaultJitterFraction,
		onceSem:        limit.NewCountSemaphore(config.ScrapeMaxConcurrentOnce),
		intervalSem:    limit.NewCountSemaphore(config.ScrapeMaxConcurrentInterval),
		sessions:       make(map[string]*sessionState),
	}
}

func defaultJitterFraction() float64 {
	// #nosec G404 -- non-cryptographic jitter for scrape retry backoff.
	return rand.Float64()*2.0 - 1.0
}

// OpenSession registers an active session slot keyed by sessionUID.
func (m *Manager) OpenSession(sessionUID string) {
	if m == nil || sessionUID == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	if _, exists := m.sessions[sessionUID]; exists {
		return
	}
	sCtx, sCancel := context.WithCancel(context.Background())
	iCtx, iCancel := context.WithCancel(sCtx)
	m.sessions[sessionUID] = &sessionState{
		sessionCtx:     sCtx,
		sessionCancel:  sCancel,
		inflightCtx:    iCtx,
		inflightCancel: iCancel,
		targets:        make(map[string]*targetEntry),
		byCanon:        make(map[string]string),
	}
}

// CancelInflight cancels all currently in-flight scrapes for sessionUID without
// blocking or removing configured interval targets (called by Session.Purge).
func (m *Manager) CancelInflight(sessionUID string) {
	if m == nil || sessionUID == "" {
		return
	}
	m.mu.Lock()
	st := m.sessions[sessionUID]
	if st == nil {
		m.mu.Unlock()
		return
	}
	oldCancel := st.inflightCancel
	newCtx, newCancel := context.WithCancel(st.sessionCtx)
	st.inflightCtx = newCtx
	st.inflightCancel = newCancel
	m.mu.Unlock()

	oldCancel()
}

// CloseSession cancels all in-flight scrapes and stops/removes all interval
// targets for sessionUID, awaiting their goroutines before returning.
func (m *Manager) CloseSession(sessionUID string) {
	if m == nil || sessionUID == "" {
		return
	}
	m.mu.Lock()
	st := m.sessions[sessionUID]
	if st == nil {
		m.mu.Unlock()
		return
	}
	delete(m.sessions, sessionUID)
	m.totalTargets -= len(st.targets)
	if m.totalTargets < 0 {
		m.totalTargets = 0
	}
	iCancel := st.inflightCancel
	sCancel := st.sessionCancel
	cancels := make([]context.CancelFunc, 0, len(st.targets))
	for _, entry := range st.targets {
		cancels = append(cancels, entry.cancel)
	}
	m.mu.Unlock()

	iCancel()
	for _, c := range cancels {
		c()
	}
	sCancel()
	st.targetsWG.Wait()
	st.onceWG.Wait()
}

// Close cancels every active scrape and interval target across all sessions
// and waits for all goroutines to exit. Close is idempotent.
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	states := make([]*sessionState, 0, len(m.sessions))
	var targetCancels []context.CancelFunc
	for _, st := range m.sessions {
		states = append(states, st)
		for _, entry := range st.targets {
			targetCancels = append(targetCancels, entry.cancel)
		}
	}
	m.sessions = make(map[string]*sessionState)
	m.totalTargets = 0
	m.mu.Unlock()

	for _, c := range targetCancels {
		c()
	}
	for _, st := range states {
		st.inflightCancel()
		st.sessionCancel()
	}
	for _, st := range states {
		st.targetsWG.Wait()
		st.onceWG.Wait()
	}
	m.wg.Wait()
	m.client.CloseIdleConnections()
}

// ActiveTargets returns the current total number of active interval targets.
func (m *Manager) ActiveTargets() int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.totalTargets
}

// Inflight returns the current number of admitted in-flight scrapes.
func (m *Manager) Inflight() int {
	if m == nil {
		return 0
	}
	return int(m.inflight.Load())
}

// ScrapeOnce executes one synchronous SSRF-checked scrape of rawURL into sink.
func (m *Manager) ScrapeOnce(ctx context.Context, sink TargetSink, rawURL string) (ScrapeResult, error) {
	if m == nil {
		return ScrapeResult{}, ErrDisabled
	}
	if m.readiness != nil && m.readiness.IsDraining() {
		return ScrapeResult{}, ErrDraining
	}
	start := m.now()
	target, err := m.policy.ValidateURL(rawURL)
	if err != nil {
		if errors.Is(err, ErrTargetBlocked) {
			m.scrapeObserver.ObserveScrape("once", "blocked", m.now().Sub(start))
		}
		return ScrapeResult{}, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ScrapeResult{}, ErrSessionClosed
	}
	st := m.sessions[sink.SessionUID]
	if st == nil {
		m.mu.Unlock()
		return ScrapeResult{}, ErrSessionClosed
	}
	inflightCtx := st.inflightCtx
	st.onceWG.Add(1)
	m.mu.Unlock()
	defer st.onceWG.Done()

	// Derive attemptCtx directly from inflightCtx so CancelInflight / CloseSession
	// propagate cancellation synchronously before returning (no AfterFunc goroutine
	// race against Session.Purge). Preserve any caller deadline and bridge caller
	// cancellation onto attemptCancel.
	var (
		attemptCtx    context.Context
		attemptCancel context.CancelFunc
	)
	if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
		attemptCtx, attemptCancel = context.WithDeadline(inflightCtx, deadline)
	} else {
		attemptCtx, attemptCancel = context.WithCancel(inflightCtx)
	}
	defer attemptCancel()
	stopWatch := context.AfterFunc(ctx, attemptCancel)
	defer stopWatch()
	if ctx.Err() != nil {
		attemptCancel()
	}

	if acqErr := m.onceSem.Acquire(attemptCtx, config.SemaphoreWaitTimeout); acqErr != nil {
		dur := m.now().Sub(start)
		if errors.Is(acqErr, limit.ErrPoolExhausted) {
			m.scrapeObserver.ObserveScrape("once", "rate_limited", dur)
			return ScrapeResult{Duration: dur}, ErrRateLimited
		}
		if errors.Is(acqErr, context.DeadlineExceeded) {
			m.scrapeObserver.ObserveScrape("once", "timeout", dur)
			return ScrapeResult{Duration: dur}, ErrTimeout
		}
		m.scrapeObserver.ObserveScrape("once", "canceled", dur) //nolint:misspell // Prometheus/selfobs contract
		return ScrapeResult{Duration: dur}, ErrCanceled
	}
	defer m.onceSem.Release()

	return m.executeAttempt(attemptCtx, "once", sink, target)
}

// AddTarget validates rawURL and interval, enforces per-session (8) and global
// (64) target caps and canonical URL uniqueness, and starts a non-overlapping
// single-goroutine interval scrape loop with an immediate first scrape.
func (m *Manager) AddTarget(sink TargetSink, rawURL string, interval time.Duration) (TargetStatus, error) {
	if m == nil {
		return TargetStatus{}, ErrDisabled
	}
	if m.readiness != nil && m.readiness.IsDraining() {
		return TargetStatus{}, ErrDraining
	}
	target, err := m.policy.ValidateURL(rawURL)
	if err != nil {
		return TargetStatus{}, err
	}
	if interval == 0 {
		interval = config.ScrapeDefaultInterval
	}
	if interval < config.ScrapeMinInterval || interval > config.ScrapeMaxInterval {
		return TargetStatus{}, ErrInvalidInterval
	}

	id, err := rules.NewRuleID()
	if err != nil {
		return TargetStatus{}, ErrFetchFailed
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return TargetStatus{}, ErrSessionClosed
	}
	st := m.sessions[sink.SessionUID]
	if st == nil {
		m.mu.Unlock()
		return TargetStatus{}, ErrSessionClosed
	}
	if _, dup := st.byCanon[target.Canonical]; dup {
		m.mu.Unlock()
		return TargetStatus{}, ErrDuplicateTarget
	}
	if len(st.targets) >= config.ScrapeMaxTargetsPerSession || m.totalTargets >= config.ScrapeMaxTargetsGlobal {
		m.mu.Unlock()
		return TargetStatus{}, ErrTargetLimitExceeded
	}

	tCtx, tCancel := context.WithCancel(st.sessionCtx)
	entry := &targetEntry{
		target:   target,
		interval: interval,
		cancel:   tCancel,
		done:     make(chan struct{}),
		status: TargetStatus{
			ID:         id,
			URL:        target.Canonical,
			Interval:   interval,
			CreatedAt:  m.now().UTC(),
			LastStatus: "pending",
		},
	}
	st.targets[id] = entry
	st.byCanon[target.Canonical] = id
	m.totalTargets++
	st.targetsWG.Add(1)
	m.wg.Add(1)
	initial := entry.snapshot()
	m.mu.Unlock()

	go m.runTargetLoop(st, entry, sink, tCtx)
	return initial, nil
}

// ListTargets returns all active interval targets for sessionUID sorted by
// CreatedAt ascending (tie-breaking on ID ascending).
func (m *Manager) ListTargets(sessionUID string) []TargetStatus {
	if m == nil || sessionUID == "" {
		return []TargetStatus{}
	}
	m.mu.Lock()
	st := m.sessions[sessionUID]
	if st == nil || len(st.targets) == 0 {
		m.mu.Unlock()
		return []TargetStatus{}
	}
	entries := make([]*targetEntry, 0, len(st.targets))
	for _, e := range st.targets {
		entries = append(entries, e)
	}
	m.mu.Unlock()

	out := make([]TargetStatus, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.snapshot())
	}
	slices.SortFunc(out, func(a, b TargetStatus) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out
}

// DeleteTarget cancels any in-flight scrape for targetID in sessionUID, awaits
// goroutine exit, and removes the target.
func (m *Manager) DeleteTarget(ctx context.Context, sessionUID, targetID string) error {
	if m == nil {
		return ErrDisabled
	}
	m.mu.Lock()
	st := m.sessions[sessionUID]
	if st == nil {
		m.mu.Unlock()
		return ErrSessionClosed
	}
	entry := st.targets[targetID]
	if entry == nil {
		m.mu.Unlock()
		return ErrTargetNotFound
	}
	delete(st.targets, targetID)
	delete(st.byCanon, entry.target.Canonical)
	m.totalTargets--
	if m.totalTargets < 0 {
		m.totalTargets = 0
	}
	tCancel := entry.cancel
	done := entry.done
	m.mu.Unlock()

	tCancel()
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ErrCanceled
	}
}

func (m *Manager) runTargetLoop(st *sessionState, entry *targetEntry, sink TargetSink, tCtx context.Context) {
	defer st.targetsWG.Done()
	defer m.wg.Done()
	defer close(entry.done)

	consecutiveFailures := 0
	for {
		if tCtx.Err() != nil {
			return
		}

		m.mu.Lock()
		inflightCtx := st.inflightCtx
		m.mu.Unlock()

		// Derive attemptCtx directly from inflightCtx so CancelInflight / CloseSession
		// propagate purge cancellation synchronously before returning. Target deletion
		// (tCtx) bridges onto attemptCancel and DeleteTarget awaits <-entry.done.
		attemptCtx, attemptCancel := context.WithCancel(inflightCtx)
		stopWatch := context.AfterFunc(tCtx, attemptCancel)
		if tCtx.Err() != nil {
			attemptCancel()
		}

		start := m.now()
		var (
			res ScrapeResult
			err error
		)
		if acqErr := m.intervalSem.Acquire(attemptCtx, config.SemaphoreWaitTimeout); acqErr != nil {
			dur := m.now().Sub(start)
			if errors.Is(acqErr, limit.ErrPoolExhausted) {
				err = ErrRateLimited
				res = ScrapeResult{Duration: dur}
				m.scrapeObserver.ObserveScrape("interval", "rate_limited", dur)
			} else {
				err = ErrCanceled
				res = ScrapeResult{Duration: dur}
				if tCtx.Err() == nil {
					m.scrapeObserver.ObserveScrape("interval", "canceled", dur) //nolint:misspell // Prometheus/selfobs contract
				}
			}
		} else {
			res, err = m.executeAttempt(attemptCtx, "interval", sink, entry.target)
			m.intervalSem.Release()
		}
		stopWatch()
		attemptCancel()

		if tCtx.Err() != nil {
			return
		}

		completedAt := m.now().UTC()
		dur := res.Duration
		entry.mu.Lock()
		entry.status.LastScrapeAt = &completedAt
		entry.status.LastDuration = &dur
		entry.status.ScrapesTotal++
		if err == nil {
			entry.status.LastStatus = "ok"
			entry.status.LastErrorCode = ""
			entry.status.LastSeriesIngested = res.SeriesIngested
			consecutiveFailures = 0
		} else {
			entry.status.LastStatus = "error"
			entry.status.LastErrorCode = ErrorCode(err)
			entry.status.LastSeriesIngested = 0
			entry.status.ErrorsTotal++
			consecutiveFailures++
		}
		entry.mu.Unlock()

		delay := entry.interval
		if consecutiveFailures > 0 {
			delay = computeBackoffDelay(entry.interval, consecutiveFailures, m.jitterFraction)
		}

		timer := time.NewTimer(delay)
		select {
		case <-tCtx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (m *Manager) executeAttempt(ctx context.Context, mode string, sink TargetSink, target ValidatedURL) (ScrapeResult, error) {
	start := m.now()
	m.inflight.Add(1)
	defer m.inflight.Add(-1)

	batch, poolBHeld, err := m.client.FetchAndParse(ctx, sink.SessionID, target)
	defer func() {
		if poolBHeld > 0 {
			m.limiter.PoolB.Release(sink.SessionID, poolBHeld)
		}
	}()
	if err != nil {
		dur := m.now().Sub(start)
		m.scrapeObserver.ObserveScrape(mode, scrapeOutcome(err), dur)
		return ScrapeResult{Duration: dur}, err
	}

	if ctx.Err() != nil {
		dur := m.now().Sub(start)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			m.scrapeObserver.ObserveScrape(mode, "timeout", dur)
			return ScrapeResult{Duration: dur}, ErrTimeout
		}
		m.scrapeObserver.ObserveScrape(mode, "canceled", dur) //nolint:misspell // Prometheus/selfobs contract
		return ScrapeResult{Duration: dur}, ErrCanceled
	}

	recRes, procErr := m.pipeline.ProcessWithRecorder(ctx, batch, sink.Recorder)
	dur := m.now().Sub(start)
	if procErr != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			m.scrapeObserver.ObserveScrape(mode, "timeout", dur)
			return ScrapeResult{Duration: dur}, ErrTimeout
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			m.scrapeObserver.ObserveScrape(mode, "canceled", dur) //nolint:misspell // Prometheus/selfobs contract
			return ScrapeResult{Duration: dur}, ErrCanceled
		}
		m.logger.Error("scrape pipeline processing failed", "mode", mode)
		m.scrapeObserver.ObserveScrape(mode, "fetch_failed", dur)
		return ScrapeResult{Duration: dur}, ErrFetchFailed
	}

	m.observer.ObserveIngestCounts("exposition", recRes.SamplesRecorded, recRes.HistogramsRecorded)
	m.scrapeObserver.ObserveScrape(mode, "ok", dur)
	return ScrapeResult{
		SeriesIngested:                   len(batch.Series),
		MetricsUpdated:                   countDistinctBatchMetrics(batch),
		HistorySamplesDroppedOutOfWindow: recRes.HistorySamplesDroppedOutOfWindow,
		Duration:                         dur,
	}, nil
}

// computeBackoffDelay calculates exponential retry backoff capped at
// max(interval, ScrapeMaxBackoff) with +/-10% uniform jitter clamped to >= interval.
func computeBackoffDelay(interval time.Duration, consecutiveFailures int, jitterFraction func() float64) time.Duration {
	if consecutiveFailures <= 0 {
		return interval
	}
	backoffCap := max(interval, config.ScrapeMaxBackoff)
	shift := min(consecutiveFailures, 6)
	var baseDelay time.Duration
	if interval > backoffCap>>shift {
		baseDelay = backoffCap
	} else {
		baseDelay = min(interval<<shift, backoffCap)
	}
	frac := 0.0
	if jitterFraction != nil {
		frac = jitterFraction()
	}
	jitter := time.Duration(float64(baseDelay/10) * frac)
	return max(interval, baseDelay+jitter)
}

func countDistinctBatchMetrics(batch *pipeline.Batch) int {
	if batch == nil {
		return 0
	}
	seen := make(map[string]struct{})
	for i := range batch.Series {
		for _, lp := range batch.Series[i].Labels {
			if lp.Name == "__name__" && lp.Value != "" {
				seen[lp.Value] = struct{}{}
				break
			}
		}
	}
	if len(seen) == 0 {
		for i := range batch.Metadata {
			if batch.Metadata[i].FamilyName != "" {
				seen[batch.Metadata[i].FamilyName] = struct{}{}
			}
		}
	}
	return len(seen)
}
