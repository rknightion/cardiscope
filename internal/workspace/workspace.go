// SPDX-License-Identifier: Apache-2.0

package workspace

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/maphash"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/emit"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

// Compile-time seam checks guaranteeing *catalogue.Catalogue feeds rules.Predict
// directly, workspaceRecorder implements pipeline.Recorder, and *Workspace
// satisfies ingest.Resolver with zero adapters.
var (
	_ rules.CatalogueReader        = (*catalogue.Catalogue)(nil)
	_ rules.ShardedCatalogueReader = (*catalogue.Catalogue)(nil)
	_ pipeline.Recorder            = workspaceRecorder{}
	_ ingest.Resolver              = (*Workspace)(nil)
)

const (
	// DefaultSweepInterval is the cadence of the background catalogue and
	// login-cookie reaper.
	DefaultSweepInterval = 30 * time.Second

	// MinIncludedDPM and MaxIncludedDPM bound Workspace.IncludedDPM.
	MinIncludedDPM = 0.01
	MaxIncludedDPM = 1000.0
)

// ErrInvalidIncludedDPM reports an out-of-range or non-finite included_dpm value.
var ErrInvalidIncludedDPM = errors.New("included_dpm must be between 0.01 and 1000.0")

// LifecycleHook receives workspace reset and shutdown transitions without
// importing downstream subsystems such as internal/scrape.
type LifecycleHook interface {
	// CancelInflight aborts in-flight one-shot and interval scrape attempts
	// without removing interval targets (called by Reset).
	CancelInflight()
	// Close stops every scrape and interval target (called by Close).
	Close()
}

// Options configures the one Workspace.
type Options struct {
	Config             config.Config
	History            *history.Manager
	LifecycleHook      LifecycleHook
	Observer           selfobs.Observer
	Logger             *slog.Logger
	SweepInterval      time.Duration
	Now                func() time.Time
	ForwardVerdictPool *limit.BytePool // optional test override; nil allocates lazily on first ModeEnforce
}

// Workspace holds the in-memory catalogue, optional rolling scratch-disk
// history store, rule set, compiled steps, memoised prediction cache, and
// settings for the one workspace a process serves, plus its shared-token
// auth state. It has no ID, TTL, or per-workspace tokens.
type Workspace struct {
	StartedAt time.Time
	Catalogue *catalogue.Catalogue
	History   *history.Store

	cfg           config.Config
	cookieSecure  bool
	budget        *catalogue.GlobalBudget
	lifecycleHook LifecycleHook
	observer      selfobs.Observer
	logger        *slog.Logger
	sweepInterval time.Duration
	now           func() time.Time

	authEnabled          bool
	tokenHash            [32]byte
	hasToken             bool
	cookies              *cookieStore
	loginLimiter         *tokenBucket
	writeAuthFailLimiter *tokenBucket

	verdictPoolOnce sync.Once
	verdictPool     *limit.BytePool
	evaluatorOnce   sync.Once
	evaluator       pipeline.Evaluator

	recordMu          sync.RWMutex // lifecycle barrier across Catalogue and History
	writeMu           sync.Mutex   // serialises SetRules updates
	mu                sync.RWMutex
	includedDPM       float64
	enforceForwarding bool
	lastResetAt       *time.Time
	rules             rules.RuleSet
	compiled          *rules.CompiledRuleSet
	rulesRevision     uint64
	predCache         *rules.PredictionCache
	amCache           *amCache
	dryRuns           chan struct{} // config.MaxConcurrentDryRuns slots

	closeOnce sync.Once

	sweepMu     sync.Mutex
	sweepStop   context.CancelFunc
	sweepActive bool
	sweepClosed bool
	sweepWG     sync.WaitGroup
}

// New constructs the Workspace from opts. The catalogue caps come from
// -max-series (#117-B); history sizes its spool and segment series caps
// from the same value.
func New(opts Options) *Workspace {
	cfg := opts.Config
	if cfg.ActiveWindow <= 0 {
		cfg.ActiveWindow = config.DefaultActiveWindow
	}
	if cfg.MaxSeriesGlobal <= 0 {
		cfg.MaxSeriesGlobal = config.DefaultMaxSeries
	}

	obs := opts.Observer
	if obs == nil {
		obs = selfobs.NopObserver{}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	sweepInterval := opts.SweepInterval
	if sweepInterval <= 0 {
		sweepInterval = DefaultSweepInterval
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	budgetCfg := catalogue.DefaultBudgetConfig()
	budgetCfg.MaxSeriesGlobal = cfg.MaxSeriesGlobal
	budget := catalogue.NewGlobalBudget(budgetCfg)

	authEnabled := cfg.AuthEnabled()
	var (
		tokenHash [32]byte
		hasToken  bool
	)
	if authEnabled {
		if tok := cfg.EffectiveAuthToken(); tok != "" {
			tokenHash = sha256.Sum256([]byte(tok))
			hasToken = true
		}
	}
	// Keep only the SHA-256 digest: clear every plaintext token copy from the
	// retained config.
	cfg.AuthToken = ""
	cfg.AuthTokenEnv = ""
	cfg.ResolvedAuthToken = ""

	emptyRules := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules:         []rules.Rule{},
	}
	compiled, err := rules.Compile(emptyRules)
	if err != nil {
		panic("workspace: compile empty ruleset: " + err.Error())
	}

	w := &Workspace{
		StartedAt:            nowFn().UTC(),
		cfg:                  cfg,
		cookieSecure:         cfg.EffectiveCookieSecure(),
		budget:               budget,
		lifecycleHook:        opts.LifecycleHook,
		observer:             obs,
		logger:               logger,
		sweepInterval:        sweepInterval,
		now:                  nowFn,
		authEnabled:          authEnabled,
		tokenHash:            tokenHash,
		hasToken:             hasToken,
		cookies:              newCookieStore(config.MaxAuthCookies),
		loginLimiter:         newTokenBucket(config.LoginRateLimit, config.LoginRateBurst, nowFn),
		writeAuthFailLimiter: newTokenBucket(config.WriteAuthFailRateLimit, config.WriteAuthFailRateBurst, nowFn),
		verdictPool:          opts.ForwardVerdictPool,
		includedDPM:          config.DefaultIncludedDPM,
		rules:                emptyRules,
		compiled:             compiled,
		predCache:            rules.NewPredictionCache(obs),
		amCache:              &amCache{},
		dryRuns:              make(chan struct{}, config.MaxConcurrentDryRuns),
	}
	w.Catalogue = catalogue.New(catalogue.Options{
		ActiveWindow: cfg.ActiveWindow,
		MaxSeries:    cfg.MaxSeriesGlobal,
		Budget:       budget,
	})
	w.History = openHistory(opts.History, obs, logger)
	return w
}

// openHistory opens the workspace's scratch history store, degrading to
// memory-only (and counting an init disk error) when the directory cannot be
// opened.
func openHistory(m *history.Manager, obs selfobs.Observer, logger *slog.Logger) *history.Store {
	if m == nil || !m.Enabled() {
		return nil
	}
	hs, err := m.Open()
	if err != nil {
		if hObs, ok := obs.(selfobs.HistoryObserver); ok {
			hObs.ObserveDiskError("init")
		}
		logger.Warn("failed to open workspace history scratch directory; running memory-only")
		return nil
	}
	return hs
}

type workspaceRecorder struct {
	w *Workspace
}

func (r workspaceRecorder) Record(
	ctx context.Context,
	eval pipeline.EvaluatedBatch,
	fwd pipeline.ForwardResult,
) (pipeline.RecordResult, error) {
	w := r.w
	w.recordMu.RLock()
	defer w.recordMu.RUnlock()

	if ctx != nil && ctx.Err() != nil {
		return pipeline.RecordResult{}, ctx.Err()
	}

	res, admitted, err := w.Catalogue.RecordWithAdmissions(ctx, eval, fwd)
	if err != nil {
		return res, err
	}
	if w.History != nil {
		res.HistorySamplesDroppedOutOfWindow = w.History.Record(ctx, eval, fwd, admitted)
	}
	return res, nil
}

// Recorder returns the Stage 5 pipeline.Recorder, coordinating writes to both
// Catalogue and (when enabled) History under the recordMu lifecycle barrier.
func (w *Workspace) Recorder() pipeline.Recorder {
	return workspaceRecorder{w: w}
}

// AuthEnabled reports whether shared-token authentication is active.
func (w *Workspace) AuthEnabled() bool {
	return w.authEnabled
}

// ActiveSeries returns the current live count of captured series.
func (w *Workspace) ActiveSeries() int64 {
	return w.budget.Stats().SeriesUsed
}

// IncludedDPM returns the configured data-points-per-minute allowance used to
// compute billable series equivalents.
func (w *Workspace) IncludedDPM() float64 {
	w.mu.RLock()
	v := w.includedDPM
	w.mu.RUnlock()
	return v
}

// SetIncludedDPM validates and updates the workspace's included_dpm setting.
func (w *Workspace) SetIncludedDPM(v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < MinIncludedDPM || v > MaxIncludedDPM {
		return ErrInvalidIncludedDPM
	}
	w.mu.Lock()
	w.includedDPM = v
	w.mu.Unlock()
	return nil
}

// EnforceForwarding reports whether live Stage 3/4 rule enforcement and
// Remote-Write forwarding are enabled (default false, set false by Reset).
func (w *Workspace) EnforceForwarding() bool {
	w.mu.RLock()
	v := w.enforceForwarding
	w.mu.RUnlock()
	return v
}

// SetEnforceForwarding updates the workspace's enforcement toggle.
func (w *Workspace) SetEnforceForwarding(enabled bool) {
	w.mu.Lock()
	w.enforceForwarding = enabled
	w.mu.Unlock()
}

// LastResetAt returns the time of the last Reset, or nil before the first.
func (w *Workspace) LastResetAt() *time.Time {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.lastResetAt == nil {
		return nil
	}
	t := *w.lastResetAt
	return &t
}

func (w *Workspace) forwardVerdictPool() *limit.BytePool {
	w.verdictPoolOnce.Do(func() {
		if w.verdictPool == nil {
			w.verdictPool = limit.NewBytePool(config.ForwardVerdictPoolGlobalBytes)
		}
	})
	return w.verdictPool
}

// Evaluator returns the Stage 3 pipeline.Evaluator, snapshotting
// CompiledRules() once per batch so concurrent PUT /rules updates never split
// a batch across rule revisions, and charging the process-wide
// ForwardVerdictPool when enforcing.
func (w *Workspace) Evaluator() pipeline.Evaluator {
	w.evaluatorOnce.Do(func() {
		w.evaluator = rules.NewEvaluatorWithPool(func() *rules.CompiledRuleSet {
			compiled, _ := w.CompiledRules()
			return compiled
		}, w.forwardVerdictPool())
	})
	return w.evaluator
}

// Rules returns a defensive copy of the current RuleSet and revision.
func (w *Workspace) Rules() (rules.RuleSet, uint64) {
	w.mu.RLock()
	rs := cloneRuleSet(w.rules)
	rev := w.rulesRevision
	w.mu.RUnlock()
	return rs, rev
}

// RulesRevision returns the monotonic rules revision counter.
func (w *Workspace) RulesRevision() uint64 {
	w.mu.RLock()
	rev := w.rulesRevision
	w.mu.RUnlock()
	return rev
}

// CompiledRules returns the compiled rule set and its matching revision
// atomically so rule_mode=after queries snapshot one consistent revision
// without racing concurrent rule updates.
func (w *Workspace) CompiledRules() (*rules.CompiledRuleSet, uint64) {
	w.mu.RLock()
	compiled := w.compiled
	rev := w.rulesRevision
	w.mu.RUnlock()
	return compiled, rev
}

// SetRules validates rs, populates missing RFC 9562 UUIDv4 rule IDs, compiles
// the rule chain, increments RulesRevision, and returns a fresh Prediction.
func (w *Workspace) SetRules(rs rules.RuleSet, now time.Time) (rules.RuleSet, uint64, rules.Prediction, error) {
	if errs := rules.Validate(rs); len(errs) > 0 {
		return rules.RuleSet{}, 0, rules.Prediction{}, &rules.ValidationError{Errors: errs}
	}

	cloned := cloneRuleSet(rs)
	if err := rules.EnsureIDs(&cloned); err != nil {
		return rules.RuleSet{}, 0, rules.Prediction{}, err
	}
	compiled, err := rules.Compile(cloned)
	if err != nil {
		return rules.RuleSet{}, 0, rules.Prediction{}, err
	}

	w.writeMu.Lock()
	defer w.writeMu.Unlock()

	w.mu.Lock()
	w.rules = cloned
	w.compiled = compiled
	w.rulesRevision++
	rev := w.rulesRevision
	incDPM := w.includedDPM
	cache := w.predCache
	w.mu.Unlock()

	pred := cache.Get(w.Catalogue, compiled, rev, incDPM, now)
	return cloneRuleSet(cloned), rev, pred, nil
}

// AcquireDryRun claims one of config.MaxConcurrentDryRuns slots for a rule
// dry run (POST /api/v1/rules/validate), each of which runs a full prediction
// pass, waiting while every slot is in use. It returns the function that
// releases the slot, or ctx.Err() when ctx ends before a slot frees.
func (w *Workspace) AcquireDryRun(ctx context.Context) (func(), error) {
	select {
	case w.dryRuns <- struct{}{}:
		return func() { <-w.dryRuns }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// ValidateRules performs dry-run validation and prediction against the current
// catalogue without mutating stored rules, RulesRevision, or PredictionCache.
func (w *Workspace) ValidateRules(rs rules.RuleSet, now time.Time) ([]rules.FieldError, *rules.Prediction) {
	if errs := rules.Validate(rs); len(errs) > 0 {
		return errs, nil
	}
	compiled, err := rules.Compile(rs)
	if err != nil {
		var valErr *rules.ValidationError
		if errors.As(err, &valErr) {
			return valErr.Errors, nil
		}
		return []rules.FieldError{{Field: "rules", Message: "failed to compile ruleset"}}, nil
	}

	w.mu.RLock()
	rev := w.rulesRevision
	incDPM := w.includedDPM
	w.mu.RUnlock()

	pred := rules.PredictCompiled(w.Catalogue, compiled, rev, incDPM, now, w.observer)
	return nil, &pred
}

// Predict returns the memoised or freshly evaluated Prediction.
func (w *Workspace) Predict(now time.Time) rules.Prediction {
	w.mu.RLock()
	compiled := w.compiled
	rev := w.rulesRevision
	incDPM := w.includedDPM
	cache := w.predCache
	w.mu.RUnlock()

	return cache.Get(w.Catalogue, compiled, rev, incDPM, now)
}

// AdaptiveMetrics returns the memoised or freshly evaluated Adaptive Metrics
// rules, expressibility report, and cost-shape projection.
func (w *Workspace) AdaptiveMetrics(now time.Time) ([]emit.AggregationRule, emit.ExpressibilityReport, emit.AMProjection) {
	w.mu.RLock()
	rs := cloneRuleSet(w.rules)
	rev := w.rulesRevision
	incDPM := w.includedDPM
	cache := w.amCache
	w.mu.RUnlock()

	return cache.get(w.Catalogue, rs, rev, incDPM, now)
}

// Reset clears captured data: the catalogue (series, value table, HLL
// overflow, DPM rings, downstream rejection counters) and the rolling history
// store, after cancelling in-flight scrapes. It keeps the rule set,
// included_dpm, interval scrape targets, and login cookies, sets
// enforce_forwarding to false (the next sender has not been reviewed against
// the kept rules), records LastResetAt, and invalidates the prediction and
// Adaptive Metrics caches.
func (w *Workspace) Reset() {
	if w.lifecycleHook != nil {
		w.lifecycleHook.CancelInflight()
	}
	w.mu.Lock()
	w.enforceForwarding = false
	w.mu.Unlock()

	w.recordMu.Lock()
	w.Catalogue.Purge()
	if w.History != nil {
		w.History.Purge()
	}
	w.recordMu.Unlock()

	now := w.now().UTC()
	w.mu.Lock()
	w.lastResetAt = &now
	w.mu.Unlock()

	w.predCache.Invalidate()
	w.amCache.invalidate()
}

// Start launches the background sweep goroutine (catalogue eviction and
// expired login cookies). Calling Start more than once or after Close is a
// no-op.
func (w *Workspace) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	w.sweepMu.Lock()
	if w.sweepClosed || w.sweepActive {
		w.sweepMu.Unlock()
		return
	}
	sweepCtx, cancel := context.WithCancel(ctx)
	w.sweepStop = cancel
	w.sweepActive = true
	w.sweepWG.Add(1)
	w.sweepMu.Unlock()

	go func() {
		defer w.sweepWG.Done()
		ticker := time.NewTicker(w.sweepInterval)
		defer ticker.Stop()

		for {
			select {
			case <-sweepCtx.Done():
				return
			case <-ticker.C:
				w.Sweep(w.now())
			}
		}
	}()
}

// Sweep reaps expired login cookies and runs Catalogue.Sweep(now).
func (w *Workspace) Sweep(now time.Time) {
	w.cookies.sweep(now)
	w.Catalogue.Sweep(now)
}

// Close stops the sweep goroutine and the lifecycle hook (scrapes), clears
// every login cookie, and closes the Catalogue and history store. Close is
// idempotent.
func (w *Workspace) Close() {
	w.sweepMu.Lock()
	w.sweepClosed = true
	cancel := w.sweepStop
	w.sweepStop = nil
	w.sweepActive = false
	w.sweepMu.Unlock()
	if cancel != nil {
		cancel()
	}
	w.sweepWG.Wait()

	w.closeOnce.Do(func() {
		if w.lifecycleHook != nil {
			w.lifecycleHook.Close()
		}
		w.cookies.clear()

		w.recordMu.Lock()
		w.Catalogue.Close()
		h := w.History
		w.recordMu.Unlock()

		if h != nil {
			h.Close()
		}
		w.logger.Debug("workspace closed")
	})
}

// ResolveIngest implements ingest.Resolver for POST /api/v1/write. When auth
// is enabled it accepts the shared token as a Bearer header or as the HTTP
// Basic password (any username, for Alloy basic_auth), compared in constant
// time; failures draw on the global failed-write-auth limiter. When auth is
// disabled any Authorization header is refused so a misconfigured sender
// notices.
func (w *Workspace) ResolveIngest(r *http.Request) (ingest.Target, error) {
	failAuth := func() (ingest.Target, error) {
		if !w.writeAuthFailLimiter.allow() {
			return ingest.Target{}, ingest.ErrRateLimited
		}
		return ingest.Target{}, ingest.ErrUnauthorized
	}

	if w.authEnabled {
		var tok string
		if _, password, hasBasic := r.BasicAuth(); hasBasic {
			tok = password
		} else if bearer, _, isBearer := extractBearerToken(r.Header); isBearer {
			tok = bearer
		}
		if !w.matchToken(tok) {
			return failAuth()
		}
	} else if len(r.Header.Values("Authorization")) > 0 {
		return failAuth()
	}

	enforce := w.EnforceForwarding()
	var eval pipeline.Evaluator
	if enforce {
		eval = w.Evaluator()
	}
	return ingest.Target{
		Recorder:  w.Recorder(),
		Enforce:   enforce,
		Evaluator: eval,
	}, nil
}

// amCache memoises the Adaptive Metrics rules, expressibility report, and
// projection keyed by (rulesRevision, seriesSetGeneration, metric-type
// fingerprint). As for rules.PredictionCache, a change in the generation alone
// is served from the cache until the cached result is
// config.PredictionChurnInterval old (#117); a new rulesRevision, a change in
// any metric's type or in the set of metrics, and invalidate (workspace reset)
// always recompute.
type amCache struct {
	mu              sync.Mutex
	seedOnce        sync.Once
	seed            maphash.Seed
	valid           bool
	rulesRev        uint64
	gen             uint64
	computedAt      time.Time
	typeFP          uint64
	rules           []emit.AggregationRule
	report          emit.ExpressibilityReport
	projectedSeries int64
	matchedDPM      float64
	unchangedIDs    map[uint32]struct{}
}

type metricTypeEntry struct {
	id    uint32
	mtype pipeline.MetricType
}

func (c *amCache) ensureSeed() maphash.Seed {
	c.seedOnce.Do(func() {
		c.seed = maphash.MakeSeed()
	})
	return c.seed
}

func (c *amCache) invalidate() {
	c.mu.Lock()
	c.valid = false
	c.typeFP = 0
	c.rules = nil
	c.report = emit.ExpressibilityReport{}
	c.unchangedIDs = nil
	c.mu.Unlock()
}

func (c *amCache) get(
	cat *catalogue.Catalogue,
	rs rules.RuleSet,
	rulesRev uint64,
	incDPM float64,
	now time.Time,
) ([]emit.AggregationRule, emit.ExpressibilityReport, emit.AMProjection) {
	if cat == nil {
		return c.getFromReader(nil, rs, rulesRev, incDPM, now)
	}
	return c.getFromReader(cat, rs, rulesRev, incDPM, now)
}

func (c *amCache) getFromReader(
	cat rules.CatalogueReader,
	rs rules.RuleSet,
	rulesRev uint64,
	incDPM float64,
	now time.Time,
) ([]emit.AggregationRule, emit.ExpressibilityReport, emit.AMProjection) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if now.IsZero() {
		now = time.Now()
	}
	if cat == nil {
		r, rep, proj := emit.EmitAdaptiveMetrics(rs, nil, incDPM, now)
		return r, rep, proj
	}

	seed := c.ensureSeed()
	preGen := cat.Generation()
	var (
		preTypeFP     uint64
		havePreTypeFP bool
	)
	if c.valid && c.rulesRev == rulesRev && c.serves(preGen, now) {
		var (
			metricCount  int
			hasAnyDPM    bool
			unchangedDPM float64
		)
		preTypeFP, metricCount, hasAnyDPM, unchangedDPM = scanMetricsForAMCache(cat, seed, c.unchangedIDs, now)
		havePreTypeFP = true
		if preTypeFP == c.typeFP {
			proj := buildRecomputedAMProjection(c.projectedSeries, c.matchedDPM, metricCount, hasAnyDPM, unchangedDPM, incDPM)
			return cloneAggregationRules(c.rules), cloneExpressibilityReport(c.report), proj
		}
	}
	if !havePreTypeFP {
		preTypeFP = computeMetricTypeFP(cat, seed, now)
	}

	amRules, report, proj := emit.EmitAdaptiveMetrics(rs, cat, incDPM, now)
	unchangedIDs, unchangedSeries, postTypeFP := collectUnchangedAndTypeFP(cat, seed, amRules, now)

	if !c.valid || rulesRev >= c.rulesRev {
		// Cache under the generation read before the pass, as
		// rules.PredictionCache does, so series churn during the pass does
		// not stop the result being cached; the next call recomputes once
		// the churn interval has passed. A metric type change during the pass
		// still leaves the cache invalid.
		if postTypeFP == preTypeFP {
			c.valid = true
			c.rulesRev = rulesRev
			c.gen = preGen
			c.computedAt = now
			c.typeFP = postTypeFP
			c.rules = amRules
			c.report = report
			c.projectedSeries = proj.ProjectedSeries
			c.matchedDPM = float64(proj.ProjectedSeries - unchangedSeries)
			c.unchangedIDs = unchangedIDs
		} else {
			c.valid = false
			c.typeFP = 0
			c.rules = nil
			c.report = emit.ExpressibilityReport{}
			c.unchangedIDs = nil
		}
	}

	return cloneAggregationRules(amRules), cloneExpressibilityReport(report), cloneAMProjection(proj)
}

// serves reports whether a cached result computed for generation c.gen may
// answer a request at generation gen and time now. The caller holds c.mu.
func (c *amCache) serves(gen uint64, now time.Time) bool {
	if c.gen == gen {
		return true
	}
	age := now.Sub(c.computedAt)
	return age >= 0 && age < config.PredictionChurnInterval
}

func computeMetricTypeFP(cat rules.CatalogueReader, seed maphash.Seed, now time.Time) uint64 {
	var entries []metricTypeEntry
	cat.VisitMetrics(now, func(metricID uint32, _ string, mtype pipeline.MetricType, _ int64, _ *float64) bool {
		entries = append(entries, metricTypeEntry{id: metricID, mtype: mtype})
		return true
	})
	return hashMetricTypes(seed, entries)
}

func scanMetricsForAMCache(
	cat rules.CatalogueReader,
	seed maphash.Seed,
	unchangedIDs map[uint32]struct{},
	now time.Time,
) (typeFP uint64, metricCount int, hasAnyDPM bool, unchangedDPM float64) {
	_, catEstDPM := cat.IngestDPM(now)
	hasAnyDPM = catEstDPM != nil

	var entries []metricTypeEntry
	cat.VisitMetrics(now, func(metricID uint32, _ string, mtype pipeline.MetricType, _ int64, estDPM *float64) bool {
		metricCount++
		entries = append(entries, metricTypeEntry{id: metricID, mtype: mtype})
		if estDPM != nil {
			hasAnyDPM = true
			if _, ok := unchangedIDs[metricID]; ok {
				unchangedDPM += *estDPM
			}
		}
		return true
	})

	typeFP = hashMetricTypes(seed, entries)
	return typeFP, metricCount, hasAnyDPM, unchangedDPM
}

func collectUnchangedAndTypeFP(
	cat rules.CatalogueReader,
	seed maphash.Seed,
	amRules []emit.AggregationRule,
	now time.Time,
) (map[uint32]struct{}, int64, uint64) {
	unchanged := make(map[uint32]struct{})
	var unchangedSeries int64
	var entries []metricTypeEntry
	cat.VisitMetrics(now, func(metricID uint32, name string, mtype pipeline.MetricType, activeSeries int64, _ *float64) bool {
		entries = append(entries, metricTypeEntry{id: metricID, mtype: mtype})
		if !hasMatchingAMRule(name, amRules) {
			unchanged[metricID] = struct{}{}
			unchangedSeries += activeSeries
		}
		return true
	})
	return unchanged, unchangedSeries, hashMetricTypes(seed, entries)
}

func hashMetricTypes(seed maphash.Seed, entries []metricTypeEntry) uint64 {
	slices.SortFunc(entries, func(a, b metricTypeEntry) int {
		return cmp.Compare(a.id, b.id)
	})
	var h maphash.Hash
	h.SetSeed(seed)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(len(entries)))
	_, _ = h.Write(buf[:])
	for _, e := range entries {
		binary.LittleEndian.PutUint32(buf[:4], e.id)
		buf[4] = byte(e.mtype)
		_, _ = h.Write(buf[:5])
	}
	return h.Sum64()
}

func hasMatchingAMRule(metricName string, amRules []emit.AggregationRule) bool {
	for i := range amRules {
		r := &amRules[i]
		switch r.MatchType {
		case "":
			if metricName == r.Metric {
				return true
			}
		case rules.MatchPrefix:
			if strings.HasPrefix(metricName, r.Metric) {
				return true
			}
		case rules.MatchSuffix:
			if strings.HasSuffix(metricName, r.Metric) {
				return true
			}
		}
	}
	return false
}

func buildRecomputedAMProjection(
	projectedSeries int64,
	matchedDPM float64,
	metricCount int,
	hasAnyDPM bool,
	unchangedDPM float64,
	incDPM float64,
) emit.AMProjection {
	if metricCount == 0 {
		return emit.AMProjection{}
	}
	if !hasAnyDPM {
		return emit.AMProjection{
			ProjectedSeries: projectedSeries,
			ProjectedDPM:    nil,
			BillableEquiv:   float64(projectedSeries),
		}
	}

	if incDPM <= 0 || math.IsNaN(incDPM) || math.IsInf(incDPM, 0) {
		incDPM = config.DefaultIncludedDPM
	}
	totalDPM := matchedDPM + unchangedDPM
	return emit.AMProjection{
		ProjectedSeries: projectedSeries,
		ProjectedDPM:    &totalDPM,
		BillableEquiv:   math.Max(float64(projectedSeries), totalDPM/incDPM),
	}
}

func cloneAggregationRules(in []emit.AggregationRule) []emit.AggregationRule {
	out := make([]emit.AggregationRule, len(in))
	for i, r := range in {
		if len(r.DropLabels) > 0 {
			r.DropLabels = slices.Clone(r.DropLabels)
		}
		if len(r.Aggregations) > 0 {
			r.Aggregations = slices.Clone(r.Aggregations)
		}
		out[i] = r
	}
	return out
}

func cloneExpressibilityReport(in emit.ExpressibilityReport) emit.ExpressibilityReport {
	items := make([]emit.RuleExpressibility, len(in.Items))
	copy(items, in.Items)
	return emit.ExpressibilityReport{Items: items}
}

func cloneAMProjection(in emit.AMProjection) emit.AMProjection {
	out := in
	if in.ProjectedDPM != nil {
		v := *in.ProjectedDPM
		out.ProjectedDPM = &v
	}
	return out
}

func cloneRuleSet(in rules.RuleSet) rules.RuleSet {
	out := rules.RuleSet{
		SchemaVersion: in.SchemaVersion,
		Rules:         make([]rules.Rule, len(in.Rules)),
	}
	if in.ExportedAt != nil {
		ts := *in.ExportedAt
		out.ExportedAt = &ts
	}
	for i, r := range in.Rules {
		cp := r
		if len(r.Metrics) > 0 {
			cp.Metrics = slices.Clone(r.Metrics)
		}
		if len(r.SourceLabels) > 0 {
			cp.SourceLabels = slices.Clone(r.SourceLabels)
		}
		if len(r.Aggregations) > 0 {
			cp.Aggregations = slices.Clone(r.Aggregations)
		}
		if r.Separator != nil {
			v := *r.Separator
			cp.Separator = &v
		}
		if r.Replacement != nil {
			v := *r.Replacement
			cp.Replacement = &v
		}
		out.Rules[i] = cp
	}
	return out
}
