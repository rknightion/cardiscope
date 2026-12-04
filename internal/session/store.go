// SPDX-License-Identifier: Apache-2.0

package session

import (
	"cmp"
	"context"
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
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

// Compile-time seam checks guaranteeing *catalogue.Catalogue feeds rules.Predict
// directly and *Store satisfies ingest.SessionResolver with zero adapters.
var (
	_ rules.CatalogueReader  = (*catalogue.Catalogue)(nil)
	_ ingest.SessionResolver = (*Store)(nil)
)

const (
	// DefaultSweepInterval is the cadence of the background catalogue reaper.
	DefaultSweepInterval = 30 * time.Second

	// MinIncludedDPM and MaxIncludedDPM bound Session.IncludedDPM.
	MinIncludedDPM = 0.01
	MaxIncludedDPM = 1000.0
)

// ErrInvalidIncludedDPM reports an out-of-range or non-finite included_dpm value.
var ErrInvalidIncludedDPM = errors.New("included_dpm must be between 0.01 and 1000.0")

// Session holds the in-memory catalogue, rule set, compiled steps, and
// memoised prediction cache for one isolated workbench session.
type Session struct {
	UID       string
	ID        string
	CreatedAt time.Time
	ExpiresAt *time.Time
	Catalogue *catalogue.Catalogue

	writeMu       sync.Mutex // serialises SetRules updates
	mu            sync.RWMutex
	includedDPM   float64
	rules         rules.RuleSet
	compiled      *rules.CompiledRuleSet
	rulesRevision uint64
	predCache     *rules.PredictionCache
	amCache       *amCache
	observer      selfobs.Observer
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

// Purge clears the session's catalogue and invalidates its cached prediction
// and Adaptive Metrics projection while preserving the session, rules, and
// settings.
func (s *Session) Purge() {
	s.Catalogue.Purge()
	s.predCache.Invalidate()
	if s.amCache != nil {
		s.amCache.invalidate()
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
	Config        config.Config
	Observer      selfobs.Observer
	Logger        *slog.Logger
	SweepInterval time.Duration
	Now           func() time.Time
}

// Store owns the process-wide catalogue GlobalBudget, active in-memory
// sessions, and the periodic 30-second catalogue sweep goroutine.
type Store struct {
	cfg           config.Config
	budget        *catalogue.GlobalBudget
	observer      selfobs.Observer
	logger        *slog.Logger
	sweepInterval time.Duration
	now           func() time.Time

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

	s := &Store{
		cfg:           cfg,
		budget:        budget,
		observer:      obs,
		logger:        logger,
		sweepInterval: sweepInterval,
		now:           nowFn,
		sessions:      make(map[string]*Session),
	}

	if !cfg.AuthEnabled() {
		s.sessions[config.DefaultSessionID] = s.newSessionLocked(config.DefaultSessionID, nil)
	}
	return s
}

func (s *Store) newSessionLocked(id string, expiresAt *time.Time) *Session {
	uid, err := rules.NewRuleID()
	if err != nil {
		// crypto/rand failure is non-recoverable for UUID generation; fall back
		// to a deterministic panic so no session runs with a blank UID.
		panic("session: generate session UID: " + err.Error())
	}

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
		UID:         uid,
		ID:          id,
		CreatedAt:   s.now().UTC(),
		ExpiresAt:   expiresAt,
		Catalogue:   cat,
		includedDPM: config.DefaultIncludedDPM,
		rules:       emptyRules,
		compiled:    compiled,
		predCache:   rules.NewPredictionCache(s.observer),
		amCache:     &amCache{},
		observer:    s.observer,
	}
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

// Sweep runs Catalogue.Sweep(now) on every active session without holding the
// store mutex during per-session sweeping.
func (s *Store) Sweep(now time.Time) {
	sessions := s.List()
	for _, sess := range sessions {
		sess.Catalogue.Sweep(now)
	}
}

// Close stops the background sweep goroutine and closes every session's
// Catalogue, releasing all global budget reservations. Close is idempotent.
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

	for _, sess := range toClose {
		sess.Catalogue.Close()
	}
	s.logger.Debug("session store closed", "sessions_closed", len(toClose))
}

// Get returns the session with id if present and the store is open.
func (s *Store) Get(id string) (*Session, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, false
	}
	sess, ok := s.sessions[id]
	return sess, ok
}

// List returns all open sessions sorted by ID ascending.
func (s *Store) List() []*Session {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return []*Session{}
	}
	out := make([]*Session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		out = append(out, sess)
	}
	s.mu.RUnlock()

	slices.SortFunc(out, func(a, b *Session) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return out
}

// AuthEnabled reports whether token authentication is active for this store.
func (s *Store) AuthEnabled() bool {
	return s.cfg.AuthEnabled()
}

// BudgetStats returns a snapshot of the process-wide catalogue GlobalBudget.
func (s *Store) BudgetStats() catalogue.BudgetStats {
	return s.budget.Stats()
}

// ResolveIngest implements ingest.SessionResolver. When authentication is
// disabled it routes remote-write requests to the loopback "default" session.
func (s *Store) ResolveIngest(_ *http.Request) (ingest.SessionTarget, error) {
	if s.cfg.AuthEnabled() {
		return ingest.SessionTarget{}, ingest.ErrUnauthorized
	}
	sess, ok := s.Get(config.DefaultSessionID)
	if !ok {
		return ingest.SessionTarget{}, ingest.ErrUnauthorized
	}
	return ingest.SessionTarget{
		SessionID: sess.ID,
		Recorder:  sess.Catalogue,
	}, nil
}
