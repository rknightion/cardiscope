// SPDX-License-Identifier: Apache-2.0

package session

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"log/slog"
	"math"
	"net/http"
	"regexp"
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
// directly, sessionRecorder implements pipeline.Recorder, and *Store satisfies
// ingest.SessionResolver with zero adapters.
var (
	_ rules.CatalogueReader  = (*catalogue.Catalogue)(nil)
	_ pipeline.Recorder      = sessionRecorder{}
	_ ingest.SessionResolver = (*Store)(nil)
)

const (
	// DefaultSweepInterval is the cadence of the background catalogue reaper.
	DefaultSweepInterval = 30 * time.Second

	// MinIncludedDPM and MaxIncludedDPM bound Session.IncludedDPM.
	MinIncludedDPM = 0.01
	MaxIncludedDPM = 1000.0
)

var (
	// ErrInvalidIncludedDPM reports an out-of-range or non-finite included_dpm value.
	ErrInvalidIncludedDPM = errors.New("included_dpm must be between 0.01 and 1000.0")
	// ErrSessionExists reports a duplicate session ID on Create.
	ErrSessionExists = errors.New("session already exists")
	// ErrSessionNotFound reports a missing or expired session.
	ErrSessionNotFound = errors.New("session not found")
	// ErrSessionLimitExceeded reports that max_sessions is reached.
	ErrSessionLimitExceeded = errors.New("maximum number of active sessions reached")
	// ErrCannotDeleteDefault reports an attempt to delete the loopback default session.
	ErrCannotDeleteDefault = errors.New("cannot delete default session")
	// ErrStoreClosed reports an operation against a closed session Store.
	ErrStoreClosed = errors.New("session store is closed")

	sessionIDRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
)

// FieldError describes one structured field-level validation failure.
type FieldError struct {
	Field   string
	Message string
}

// ValidationError aggregates one or more session parameter validation errors.
type ValidationError struct {
	Errors []FieldError
}

// Error summarises the first validation failure.
func (e *ValidationError) Error() string {
	if e == nil || len(e.Errors) == 0 {
		return "validation failed"
	}
	return fmt.Sprintf("validation failed: %s: %s", e.Errors[0].Field, e.Errors[0].Message)
}

// CreateSessionParams holds inputs for Store.Create.
type CreateSessionParams struct {
	ID          string
	TTL         *time.Duration
	IncludedDPM *float64
}

// CreatedSession returns a newly created Session alongside its one-time tokens.
type CreatedSession struct {
	Session      *Session
	IngestToken  string
	SessionToken string
}

// LifecycleHook receives session lifecycle transitions without importing
// downstream subsystems such as internal/scrape.
type LifecycleHook interface {
	OpenSession(sessionUID string)
	CloseSession(sessionUID string)
	CancelInflight(sessionUID string)
}

// Session holds the in-memory catalogue, optional rolling scratch-disk history
// store, rule set, compiled steps, and memoised prediction cache for one
// isolated workbench session.
type Session struct {
	UID       string
	ID        string
	CreatedAt time.Time
	ExpiresAt *time.Time
	Catalogue *catalogue.Catalogue
	History   *history.SessionStore

	ingestTokenHash [32]byte
	hasIngestToken  bool
	accessTokenHash [32]byte
	hasAccessToken  bool
	rateLimiter     *tokenBucket
	lifecycleHook   LifecycleHook

	recordMu          sync.RWMutex // lifecycle barrier across Catalogue and History
	writeMu           sync.Mutex   // serialises SetRules updates
	mu                sync.RWMutex
	includedDPM       float64
	enforceForwarding bool
	rules             rules.RuleSet
	compiled          *rules.CompiledRuleSet
	rulesRevision     uint64
	predCache         *rules.PredictionCache
	amCache           *amCache
	observer          selfobs.Observer
	verdictPoolFn     func() *limit.BytePool
	evaluatorOnce     sync.Once
	evaluator         pipeline.Evaluator
}

type sessionRecorder struct {
	session *Session
}

func (r sessionRecorder) Record(
	ctx context.Context,
	eval pipeline.EvaluatedBatch,
	fwd pipeline.ForwardResult,
) (pipeline.RecordResult, error) {
	s := r.session
	s.recordMu.RLock()
	defer s.recordMu.RUnlock()

	if ctx != nil && ctx.Err() != nil {
		return pipeline.RecordResult{}, ctx.Err()
	}

	res, admitted, err := s.Catalogue.RecordWithAdmissions(ctx, eval, fwd)
	if err != nil {
		return res, err
	}
	if s.History != nil {
		res.HistorySamplesDroppedOutOfWindow = s.History.Record(ctx, eval, fwd, admitted)
	}
	return res, nil
}

// Recorder returns the Stage 5 pipeline.Recorder for s, coordinating writes to
// both Catalogue and (when enabled) History under Session.recordMu.
func (s *Session) Recorder() pipeline.Recorder {
	return sessionRecorder{session: s}
}

// IsExpired reports whether s has reached or passed its fixed ExpiresAt time.
func (s *Session) IsExpired(now time.Time) bool {
	return s.ExpiresAt != nil && !now.Before(*s.ExpiresAt)
}

// AllowIngest consumes one token from the session's per-session rate limiter
// (100 req/s, burst 200).
func (s *Session) AllowIngest() bool {
	if s.rateLimiter == nil {
		return true
	}
	return s.rateLimiter.allow()
}

// MatchIngestToken performs a constant-time SHA-256 comparison against the
// session's write-only ingest token digest.
func (s *Session) MatchIngestToken(raw string) bool {
	if !s.hasIngestToken || raw == "" {
		return false
	}
	return matchDigest(sha256.Sum256([]byte(raw)), s.ingestTokenHash)
}

// MatchAccessToken performs a constant-time SHA-256 comparison against the
// session's workbench access token digest.
func (s *Session) MatchAccessToken(raw string) bool {
	if !s.hasAccessToken || raw == "" {
		return false
	}
	return matchDigest(sha256.Sum256([]byte(raw)), s.accessTokenHash)
}

// IncludedDPM returns the configured data-points-per-minute allowance used to
// compute billable series equivalents.
func (s *Session) IncludedDPM() float64 {
	s.mu.RLock()
	v := s.includedDPM
	s.mu.RUnlock()
	return v
}

// SetIncludedDPM validates and updates the session's included_dpm setting.
func (s *Session) SetIncludedDPM(v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < MinIncludedDPM || v > MaxIncludedDPM {
		return ErrInvalidIncludedDPM
	}
	s.mu.Lock()
	s.includedDPM = v
	s.mu.Unlock()
	return nil
}

// EnforceForwarding reports whether live Stage 3/4 rule enforcement and
// Remote-Write forwarding are enabled for this session (default false).
func (s *Session) EnforceForwarding() bool {
	s.mu.RLock()
	v := s.enforceForwarding
	s.mu.RUnlock()
	return v
}

// SetEnforceForwarding updates the session's per-session opt-in enforcement
// toggle.
func (s *Session) SetEnforceForwarding(enabled bool) {
	s.mu.Lock()
	s.enforceForwarding = enabled
	s.mu.Unlock()
}

// Evaluator returns the Stage 3 pipeline.Evaluator for s, snapshotting
// Session.CompiledRules() once per batch so concurrent PUT /rules updates
// never split a batch across rule revisions, and charging the Store's shared
// process-wide ForwardVerdictPool when enforcing.
func (s *Session) Evaluator() pipeline.Evaluator {
	s.evaluatorOnce.Do(func() {
		var pool *limit.BytePool
		if s.verdictPoolFn != nil {
			pool = s.verdictPoolFn()
		}
		s.evaluator = rules.NewEvaluatorWithPool(func() *rules.CompiledRuleSet {
			compiled, _ := s.CompiledRules()
			return compiled
		}, pool)
	})
	return s.evaluator
}

// Rules returns a defensive copy of the session's current RuleSet and revision.
func (s *Session) Rules() (rules.RuleSet, uint64) {
	s.mu.RLock()
	rs := cloneRuleSet(s.rules)
	rev := s.rulesRevision
	s.mu.RUnlock()
	return rs, rev
}

// RulesRevision returns the monotonic rules revision counter for the session.
func (s *Session) RulesRevision() uint64 {
	s.mu.RLock()
	rev := s.rulesRevision
	s.mu.RUnlock()
	return rev
}

// CompiledRules returns the session's compiled rule set and its matching
// revision atomically so rule_mode=after queries snapshot one consistent
// revision without racing concurrent rule updates.
func (s *Session) CompiledRules() (*rules.CompiledRuleSet, uint64) {
	s.mu.RLock()
	compiled := s.compiled
	rev := s.rulesRevision
	s.mu.RUnlock()
	return compiled, rev
}

// SetRules validates rs, populates missing RFC 9562 UUIDv4 rule IDs, compiles
// the rule chain, increments RulesRevision, and returns a fresh Prediction.
func (s *Session) SetRules(rs rules.RuleSet, now time.Time) (rules.RuleSet, uint64, rules.Prediction, error) {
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

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.mu.Lock()
	s.rules = cloned
	s.compiled = compiled
	s.rulesRevision++
	rev := s.rulesRevision
	incDPM := s.includedDPM
	cache := s.predCache
	s.mu.Unlock()

	pred := cache.Get(s.Catalogue, compiled, rev, incDPM, now)
	return cloneRuleSet(cloned), rev, pred, nil
}

// ValidateRules performs dry-run validation and prediction against the current
// catalogue without mutating stored rules, RulesRevision, or PredictionCache.
func (s *Session) ValidateRules(rs rules.RuleSet, now time.Time) ([]rules.FieldError, *rules.Prediction) {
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

	s.mu.RLock()
	rev := s.rulesRevision
	incDPM := s.includedDPM
	obs := s.observer
	s.mu.RUnlock()

	pred := rules.PredictCompiled(s.Catalogue, compiled, rev, incDPM, now, obs)
	return nil, &pred
}

// Predict returns the memoised or freshly evaluated Prediction for the session.
func (s *Session) Predict(now time.Time) rules.Prediction {
	s.mu.RLock()
	compiled := s.compiled
	rev := s.rulesRevision
	incDPM := s.includedDPM
	cache := s.predCache
	s.mu.RUnlock()

	return cache.Get(s.Catalogue, compiled, rev, incDPM, now)
}

// AdaptiveMetrics returns the memoised or freshly evaluated Adaptive Metrics
// rules, expressibility report, and cost-shape projection for the session.
func (s *Session) AdaptiveMetrics(now time.Time) ([]emit.AggregationRule, emit.ExpressibilityReport, emit.AMProjection) {
	s.mu.RLock()
	rs := cloneRuleSet(s.rules)
	rev := s.rulesRevision
	incDPM := s.includedDPM
	cache := s.amCache
	s.mu.RUnlock()

	return cache.get(s.Catalogue, rs, rev, incDPM, now)
}

// Purge clears the session's catalogue and rolling history and invalidates its
// cached prediction and Adaptive Metrics projection while preserving the
// session, rules, and settings. Any in-flight scrapes are cancelled via the
// lifecycle hook while configured interval scrape targets remain active.
func (s *Session) Purge() {
	if s.lifecycleHook != nil {
		s.lifecycleHook.CancelInflight(s.UID)
	}
	s.recordMu.Lock()
	s.Catalogue.Purge()
	if s.History != nil {
		s.History.Purge()
	}
	s.recordMu.Unlock()

	s.predCache.Invalidate()
	if s.amCache != nil {
		s.amCache.invalidate()
	}
}

// Close closes the session's Catalogue and rolling history store, cancelling
// and stopping any lifecycle-hook resources before acquiring recordMu so
// in-flight writers drain cleanly without holding recordMu during teardown.
// Close is idempotent.
func (s *Session) Close() {
	if s.lifecycleHook != nil {
		s.lifecycleHook.CloseSession(s.UID)
	}
	s.recordMu.Lock()
	s.Catalogue.Close()
	h := s.History
	s.recordMu.Unlock()

	if h != nil {
		h.Close()
	}
}

type amCache struct {
	mu              sync.Mutex
	seedOnce        sync.Once
	seed            maphash.Seed
	valid           bool
	rulesRev        uint64
	gen             uint64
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
	if c.valid && c.rulesRev == rulesRev && c.gen == preGen {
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
	postGen := cat.Generation()

	if !c.valid || rulesRev >= c.rulesRev {
		if postGen == preGen && postTypeFP == preTypeFP {
			c.valid = true
			c.rulesRev = rulesRev
			c.gen = postGen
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

// StoreOptions configures an ephemeral in-memory session Store.
type StoreOptions struct {
	Config             config.Config
	History            *history.Manager
	LifecycleHook      LifecycleHook
	Observer           selfobs.Observer
	Logger             *slog.Logger
	SweepInterval      time.Duration
	Now                func() time.Time
	ForwardVerdictPool *limit.BytePool // optional test override; nil allocates lazily on first ModeEnforce
}

// Store owns the process-wide catalogue GlobalBudget, active in-memory
// sessions, cookie auth state, decoupled rate limiters, and the periodic
// 30-second catalogue and session reaper goroutine.
type Store struct {
	cfg                  config.Config
	budget               *catalogue.GlobalBudget
	history              *history.Manager
	lifecycleHook        LifecycleHook
	observer             selfobs.Observer
	logger               *slog.Logger
	sweepInterval        time.Duration
	now                  func() time.Time
	authEnabled          bool
	adminTokenHash       [32]byte
	hasAdminToken        bool
	cookies              *cookieStore
	loginLimiter         *tokenBucket
	writeAuthFailLimiter *tokenBucket
	verdictPoolOnce      sync.Once
	verdictPool          *limit.BytePool

	mu       sync.RWMutex
	sessions map[string]*Session
	closed   bool

	sweepMu     sync.Mutex
	sweepStop   context.CancelFunc
	sweepActive bool
	sweepClosed bool
	sweepWG     sync.WaitGroup
}

// NewStore constructs a Store from opts, creating the loopback "default"
// session whenever authentication is disabled.
func NewStore(opts StoreOptions) *Store {
	cfg := opts.Config
	if cfg.ActiveWindow <= 0 {
		cfg.ActiveWindow = config.DefaultActiveWindow
	}
	if cfg.MaxSeriesPerSession <= 0 {
		cfg.MaxSeriesPerSession = config.DefaultMaxSeriesPerSession
	}
	if cfg.MaxSeriesGlobal <= 0 {
		cfg.MaxSeriesGlobal = max(config.DefaultMaxSeriesGlobal, cfg.MaxSeriesPerSession)
	}
	if cfg.MaxSessions <= 0 {
		cfg.MaxSessions = config.DefaultMaxSessions
	}
	if cfg.DefaultSessionTTL <= 0 {
		cfg.DefaultSessionTTL = config.DefaultSessionTTL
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
	budgetCfg.MaxSessions = cfg.MaxSessions
	budgetCfg.MaxSeriesPerSession = cfg.MaxSeriesPerSession
	budgetCfg.MaxSeriesGlobal = cfg.MaxSeriesGlobal
	budget := catalogue.NewGlobalBudget(budgetCfg)

	authEnabled := cfg.AuthEnabled()
	var (
		adminTokenHash [32]byte
		hasAdminToken  bool
	)
	if authEnabled {
		if adminTok := cfg.EffectiveAdminToken(); adminTok != "" {
			adminTokenHash = sha256.Sum256([]byte(adminTok))
			hasAdminToken = true
		}
	}
	// Clear plaintext admin token copies from the retained config struct once
	// hashed so Store retains only the SHA-256 digest in memory.
	cfg.AdminToken = ""
	cfg.ResolvedAdminToken = ""

	s := &Store{
		cfg:                  cfg,
		budget:               budget,
		history:              opts.History,
		lifecycleHook:        opts.LifecycleHook,
		observer:             obs,
		logger:               logger,
		sweepInterval:        sweepInterval,
		now:                  nowFn,
		authEnabled:          authEnabled,
		adminTokenHash:       adminTokenHash,
		hasAdminToken:        hasAdminToken,
		cookies:              newCookieStore(config.MaxAuthCookies, config.ReservedAdminCookies),
		loginLimiter:         newTokenBucket(config.LoginRateLimit, config.LoginRateBurst, nowFn),
		writeAuthFailLimiter: newTokenBucket(config.WriteAuthFailRateLimit, config.WriteAuthFailRateBurst, nowFn),
		verdictPool:          opts.ForwardVerdictPool,
		sessions:             make(map[string]*Session),
	}

	if !authEnabled {
		uid := mustNewSessionUID()
		histSess := s.openSessionHistory(uid, config.DefaultSessionID)
		if s.lifecycleHook != nil {
			s.lifecycleHook.OpenSession(uid)
		}
		s.sessions[config.DefaultSessionID] = s.newSession(
			uid,
			config.DefaultSessionID,
			s.now().UTC(),
			nil,
			config.DefaultIncludedDPM,
			[32]byte{}, false,
			[32]byte{}, false,
			histSess,
		)
	}
	return s
}

func mustNewSessionUID() string {
	uid, err := rules.NewRuleID()
	if err != nil {
		// crypto/rand failure is non-recoverable for UUID generation; fall back
		// to a deterministic panic so no session runs with a blank UID.
		panic("session: generate session UID: " + err.Error())
	}
	return uid
}

func (s *Store) openSessionHistory(uid, sessionID string) *history.SessionStore {
	if s.history == nil || !s.history.Enabled() {
		return nil
	}
	hs, err := s.history.OpenSession(uid)
	if err != nil {
		if hObs, ok := s.observer.(selfobs.HistoryObserver); ok {
			hObs.ObserveDiskError("init")
		}
		s.logger.Warn("failed to open session history scratch directory; degrading session to memory-only",
			"session_id", sessionID,
		)
		return nil
	}
	return hs
}

func (s *Store) newSession(
	uid string,
	id string,
	createdAt time.Time,
	expiresAt *time.Time,
	includedDPM float64,
	ingestHash [32]byte, hasIngest bool,
	accessHash [32]byte, hasAccess bool,
	histSess *history.SessionStore,
) *Session {
	emptyRules := rules.RuleSet{
		SchemaVersion: rules.SchemaVersion,
		Rules:         []rules.Rule{},
	}
	compiled, err := rules.Compile(emptyRules)
	if err != nil {
		panic("session: compile empty ruleset: " + err.Error())
	}

	cat := catalogue.New(catalogue.Options{
		ActiveWindow: s.cfg.ActiveWindow,
		MaxSeries:    s.cfg.MaxSeriesPerSession,
		Budget:       s.budget,
	})

	return &Session{
		UID:             uid,
		ID:              id,
		CreatedAt:       createdAt,
		ExpiresAt:       expiresAt,
		Catalogue:       cat,
		History:         histSess,
		ingestTokenHash: ingestHash,
		hasIngestToken:  hasIngest,
		accessTokenHash: accessHash,
		hasAccessToken:  hasAccess,
		rateLimiter:     newTokenBucket(config.SessionRateLimit, config.SessionRateBurst, s.now),
		lifecycleHook:   s.lifecycleHook,
		includedDPM:     includedDPM,
		rules:           emptyRules,
		compiled:        compiled,
		predCache:       rules.NewPredictionCache(s.observer),
		amCache:         &amCache{},
		observer:        s.observer,
		verdictPoolFn:   s.forwardVerdictPool,
	}
}

func (s *Store) forwardVerdictPool() *limit.BytePool {
	s.verdictPoolOnce.Do(func() {
		if s.verdictPool == nil {
			s.verdictPool = limit.NewBytePool(config.ForwardVerdictPoolGlobalBytes, config.ForwardVerdictPoolSessionBytes)
		}
	})
	return s.verdictPool
}

// Create validates params, mints one-time capability tokens, reserves dynamic
// budget floors via a new Catalogue, and stores the session in memory.
func (s *Store) Create(params CreateSessionParams) (CreatedSession, error) {
	var fieldErrs []FieldError

	if params.ID == "" {
		fieldErrs = append(fieldErrs, FieldError{Field: "id", Message: "id is required"})
	} else if params.ID == config.DefaultSessionID {
		fieldErrs = append(fieldErrs, FieldError{Field: "id", Message: "id cannot be \"default\""})
	} else if !sessionIDRe.MatchString(params.ID) {
		fieldErrs = append(fieldErrs, FieldError{Field: "id", Message: "id must match ^[a-z0-9][a-z0-9_-]{0,62}$"})
	}

	ttl := s.cfg.DefaultSessionTTL
	if params.TTL != nil {
		ttl = *params.TTL
		if ttl < config.MinSessionTTL || ttl > config.MaxSessionTTL {
			fieldErrs = append(fieldErrs, FieldError{
				Field:   "ttl_seconds",
				Message: "ttl_seconds must be between 900 and 86400",
			})
		}
	}

	includedDPM := config.DefaultIncludedDPM
	if params.IncludedDPM != nil {
		v := *params.IncludedDPM
		if math.IsNaN(v) || math.IsInf(v, 0) || v < MinIncludedDPM || v > MaxIncludedDPM {
			fieldErrs = append(fieldErrs, FieldError{
				Field:   "included_dpm",
				Message: ErrInvalidIncludedDPM.Error(),
			})
		} else {
			includedDPM = v
		}
	}

	if len(fieldErrs) > 0 {
		return CreatedSession{}, &ValidationError{Errors: fieldErrs}
	}

	ingestToken, err := generateRandomToken(16)
	if err != nil {
		return CreatedSession{}, fmt.Errorf("session: generate ingest token: %w", err)
	}
	ingestHash := sha256.Sum256([]byte(ingestToken))

	var (
		sessionToken string
		accessHash   [32]byte
		hasAccess    bool
	)
	if s.authEnabled {
		sessionToken, err = generateRandomToken(16)
		if err != nil {
			return CreatedSession{}, fmt.Errorf("session: generate session token: %w", err)
		}
		accessHash = sha256.Sum256([]byte(sessionToken))
		hasAccess = true
	}

	// Evict and close any expired sessions BEFORE opening the new session's
	// scratch history directory and Catalogue so budget floor reservations are
	// released first and the replacement session receives its full dynamic floor
	// under full budget. Per-session history scratch setup runs outside s.mu.Lock().
	var (
		uid      string
		histSess *history.SessionStore
	)
	rollbackHistory := func() {
		if histSess != nil {
			histSess.Close()
			histSess = nil
		}
	}

	for {
		now := s.now().UTC()
		var expired []*Session

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			rollbackHistory()
			return CreatedSession{}, ErrStoreClosed
		}

		for id, existing := range s.sessions {
			if existing.IsExpired(now) {
				delete(s.sessions, id)
				expired = append(expired, existing)
			}
		}
		if len(expired) > 0 {
			s.mu.Unlock()
			s.cleanupRemoved(expired)
			continue
		}

		if _, exists := s.sessions[params.ID]; exists {
			s.mu.Unlock()
			rollbackHistory()
			return CreatedSession{}, ErrSessionExists
		}
		if len(s.sessions) >= s.cfg.MaxSessions {
			s.mu.Unlock()
			rollbackHistory()
			return CreatedSession{}, ErrSessionLimitExceeded
		}

		if uid == "" {
			s.mu.Unlock()
			uid = mustNewSessionUID()
			histSess = s.openSessionHistory(uid, params.ID)
			continue
		}

		exp := now.Add(ttl)
		if s.lifecycleHook != nil {
			s.lifecycleHook.OpenSession(uid)
		}
		sess := s.newSession(uid, params.ID, now, &exp, includedDPM, ingestHash, true, accessHash, hasAccess, histSess)
		s.sessions[params.ID] = sess
		s.mu.Unlock()

		return CreatedSession{
			Session:      sess,
			IngestToken:  ingestToken,
			SessionToken: sessionToken,
		}, nil
	}
}

// Delete removes session id, immediately revokes every login cookie bound to
// its sessionUID, and closes its Catalogue and rolling history store so
// reserved floors return to GlobalBudget and scratch files are wiped. Deleting
// the loopback "default" session returns ErrCannotDeleteDefault.
func (s *Store) Delete(id string) error {
	if id == config.DefaultSessionID && !s.authEnabled {
		return ErrCannotDeleteDefault
	}

	now := s.now().UTC()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrStoreClosed
	}
	sess, ok := s.sessions[id]
	if !ok {
		s.mu.Unlock()
		return ErrSessionNotFound
	}
	delete(s.sessions, id)
	wasExpired := sess.IsExpired(now)
	s.mu.Unlock()

	s.cookies.revokeSession(sess.UID)
	sess.Close()
	if wasExpired {
		return ErrSessionNotFound
	}
	return nil
}

func (s *Store) cleanupRemoved(removed []*Session) {
	for _, sess := range removed {
		s.cookies.revokeSession(sess.UID)
		sess.Close()
	}
}

func (s *Store) evictExpired(now time.Time) {
	var expired []*Session
	s.mu.Lock()
	if !s.closed {
		for id, sess := range s.sessions {
			if sess.IsExpired(now) {
				delete(s.sessions, id)
				expired = append(expired, sess)
			}
		}
	}
	s.mu.Unlock()
	s.cleanupRemoved(expired)
}

// Start launches the background 30-second catalogue sweep goroutine. Calling
// Start more than once or after Close is a no-op.
func (s *Store) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	s.sweepMu.Lock()
	if s.sweepClosed || s.sweepActive {
		s.sweepMu.Unlock()
		return
	}
	sweepCtx, cancel := context.WithCancel(ctx)
	s.sweepStop = cancel
	s.sweepActive = true
	s.sweepWG.Add(1)
	s.sweepMu.Unlock()

	go func() {
		defer s.sweepWG.Done()
		ticker := time.NewTicker(s.sweepInterval)
		defer ticker.Stop()

		for {
			select {
			case <-sweepCtx.Done():
				return
			case <-ticker.C:
				s.Sweep(s.now())
			}
		}
	}()
}

// Sweep expires sessions past their fixed ExpiresAt TTL, sweeps expired auth
// cookies, and runs Catalogue.Sweep(now) on every remaining active session
// without holding the store mutex during per-session sweeping.
func (s *Store) Sweep(now time.Time) {
	s.evictExpired(now)
	s.cookies.sweep(now)
	sessions := s.List()
	for _, sess := range sessions {
		sess.Catalogue.Sweep(now)
	}
}

// Close stops the background sweep goroutine, clears all login cookies, and
// closes every session's Catalogue, releasing all global budget reservations.
// Close is idempotent.
func (s *Store) Close() {
	s.sweepMu.Lock()
	s.sweepClosed = true
	cancel := s.sweepStop
	s.sweepStop = nil
	s.sweepActive = false
	s.sweepMu.Unlock()

	if cancel != nil {
		cancel()
	}
	s.sweepWG.Wait()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	toClose := make([]*Session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		toClose = append(toClose, sess)
	}
	s.sessions = make(map[string]*Session)
	s.mu.Unlock()

	s.cookies.clear()
	for _, sess := range toClose {
		sess.Close()
	}
	s.logger.Debug("session store closed", "sessions_closed", len(toClose))
}

// Get returns the session with id if present, unexpired, and the store is open.
func (s *Store) Get(id string) (*Session, bool) {
	now := s.now().UTC()
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, false
	}
	sess, ok := s.sessions[id]
	s.mu.RUnlock()
	if !ok {
		return nil, false
	}
	if sess.IsExpired(now) {
		s.evictExpired(now)
		return nil, false
	}
	return sess, true
}

// List returns all open, unexpired sessions sorted by ID ascending.
func (s *Store) List() []*Session {
	now := s.now().UTC()
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return []*Session{}
	}
	out := make([]*Session, 0, len(s.sessions))
	var sawExpired bool
	for _, sess := range s.sessions {
		if sess.IsExpired(now) {
			sawExpired = true
			continue
		}
		out = append(out, sess)
	}
	s.mu.RUnlock()

	if sawExpired {
		s.evictExpired(now)
	}

	slices.SortFunc(out, func(a, b *Session) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return out
}

// ActiveSessions returns the current count of live unexpired sessions.
func (s *Store) ActiveSessions() int {
	now := s.now().UTC()
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return 0
	}
	count := 0
	for _, sess := range s.sessions {
		if !sess.IsExpired(now) {
			count++
		}
	}
	s.mu.RUnlock()
	return count
}

// ActiveSeries returns the current live count of captured series across all
// active sessions.
func (s *Store) ActiveSeries() int64 {
	return s.budget.Stats().SeriesUsed
}

// AuthEnabled reports whether token authentication is active for this store.
func (s *Store) AuthEnabled() bool {
	return s.authEnabled
}

// BudgetStats returns a snapshot of the process-wide catalogue GlobalBudget.
func (s *Store) BudgetStats() catalogue.BudgetStats {
	return s.budget.Stats()
}

// ResolveIngest implements ingest.SessionResolver. It verifies HTTP Basic
// credentials against the target session's write-only ingest token (with a
// decoupled global write-auth-fail limiter on failure) and enforces the
// per-session rate limiter (100 req/s, burst 200). When authentication is
// disabled and no Authorization header is sent, requests route to the loopback
// "default" session.
func (s *Store) ResolveIngest(r *http.Request) (ingest.SessionTarget, error) {
	failAuth := func() (ingest.SessionTarget, error) {
		if !s.writeAuthFailLimiter.allow() {
			return ingest.SessionTarget{}, ingest.ErrRateLimited
		}
		return ingest.SessionTarget{}, ingest.ErrUnauthorized
	}

	if username, password, hasBasic := r.BasicAuth(); hasBasic {
		sess, ok := s.Get(username)
		if !ok {
			// Perform a dummy constant-time hash comparison so missing session
			// IDs follow the same timing profile as mismatched tokens.
			_ = matchDigest(sha256.Sum256([]byte(password)), [32]byte{})
			return failAuth()
		}
		if !sess.MatchIngestToken(password) {
			return failAuth()
		}
		if !sess.AllowIngest() {
			return ingest.SessionTarget{}, ingest.ErrRateLimited
		}
		enforce := sess.EnforceForwarding()
		var eval pipeline.Evaluator
		if enforce {
			eval = sess.Evaluator()
		}
		return ingest.SessionTarget{
			SessionID: sess.ID,
			Recorder:  sess.Recorder(),
			Enforce:   enforce,
			Evaluator: eval,
		}, nil
	}

	if s.authEnabled || len(r.Header.Values("Authorization")) > 0 {
		return failAuth()
	}

	sess, ok := s.Get(config.DefaultSessionID)
	if !ok {
		return ingest.SessionTarget{}, ingest.ErrUnauthorized
	}
	if !sess.AllowIngest() {
		return ingest.SessionTarget{}, ingest.ErrRateLimited
	}
	enforce := sess.EnforceForwarding()
	var eval pipeline.Evaluator
	if enforce {
		eval = sess.Evaluator()
	}
	return ingest.SessionTarget{
		SessionID: sess.ID,
		Recorder:  sess.Recorder(),
		Enforce:   enforce,
		Evaluator: eval,
	}, nil
}
