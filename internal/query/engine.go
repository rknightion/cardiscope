// SPDX-License-Identifier: Apache-2.0

package query

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

const (
	defaultSubqueryIntervalMs = 60_000
	historySeriesDefaultPage  = 1
	historySeriesDefaultLimit = 50
	historySeriesMaxLimit     = 200
)

// Engine executes bounded PromQL instant/range queries, Prometheus discovery
// queries, exemplar lookups, and paginated POST /history/series scans over
// per-session history.SessionStore instances.
type Engine struct {
	prom   *promql.Engine
	parser parser.Parser
	obs    selfobs.QueryObserver
	sem    *limit.CountSemaphore
	mem    *limit.BytePool

	inflight atomic.Int64

	// Configurable safety caps (defaulted to config.* constants in NewEngine).
	queryTimeout                time.Duration
	maxHistogramBuckets         int64
	maxCollapseFanIn            int
	maxHistogramSeries          int
	maxHistogramSteps           int
	maxHistogramRespBytes       int
	maxSteps                    int
	maxSeriesLimit              int
	defaultSeriesLimit          int
	defaultExemplarsLimit       int
	historySeriesMaxPageBuckets int
	nowFn                       func() time.Time
}

// NewEngine constructs an Engine enforcing config.MaxConcurrentQueries,
// config.QueryMemPoolGlobalBytes/SessionBytes, config.QueryTimeout,
// config.QueryMaxSamples, and config.QueryMaxHistogramBuckets.
func NewEngine(obs selfobs.QueryObserver) *Engine {
	if obs == nil {
		obs = selfobs.NopQueryObserver{}
	}
	p := parser.NewParser(parser.Options{})
	pe := promql.NewEngine(promql.EngineOpts{
		Logger:               slog.New(slog.DiscardHandler),
		MaxSamples:           config.QueryMaxSamples,
		Timeout:              config.QueryTimeout,
		LookbackDelta:        config.QueryLookbackDelta,
		EnableAtModifier:     true,
		EnableNegativeOffset: true,
		UseStartTimestamps:   true,
		Parser:               p,
		NoStepSubqueryIntervalFn: func(int64) int64 {
			return defaultSubqueryIntervalMs
		},
	})
	return &Engine{
		prom:                        pe,
		parser:                      p,
		obs:                         obs,
		sem:                         limit.NewCountSemaphore(config.MaxConcurrentQueries),
		mem:                         limit.NewBytePool(config.QueryMemPoolGlobalBytes, config.QueryMemPoolSessionBytes),
		queryTimeout:                config.QueryTimeout,
		maxHistogramBuckets:         config.QueryMaxHistogramBuckets,
		maxCollapseFanIn:            config.QueryMaxCollapseFanIn,
		maxHistogramSeries:          config.QueryMaxHistogramSeries,
		maxHistogramSteps:           config.QueryMaxHistogramSteps,
		maxHistogramRespBytes:       config.QueryMaxHistogramResponseBytes,
		maxSteps:                    config.QueryMaxSteps,
		maxSeriesLimit:              config.QueryMaxSeriesLimit,
		defaultSeriesLimit:          config.QueryDefaultSeriesLimit,
		defaultExemplarsLimit:       config.QueryDefaultExemplarsLimit,
		historySeriesMaxPageBuckets: config.HistorySeriesMaxPageBuckets,
		nowFn:                       time.Now,
	}
}

// Close shuts down the embedded PromQL engine.
func (e *Engine) Close() error {
	if e == nil || e.prom == nil {
		return nil
	}
	return e.prom.Close()
}

// Inflight reports the current number of admitted in-flight queries across all
// query endpoints.
func (e *Engine) Inflight() int {
	if e == nil {
		return 0
	}
	return int(e.inflight.Load())
}

// RunAdmitted executes fn under Engine's concurrency semaphore, timeout clamp,
// inflight counter, and QueryObserver recording. Used by callers such as
// /prom/api/v1/metadata so all 8 query endpoints share identical admission and
// observability controls.
func (e *Engine) RunAdmitted(
	ctx context.Context,
	endpoint string,
	timeout time.Duration,
	fn func(ctx context.Context) error,
) error {
	start := time.Now()
	qctx, finish, err := e.admit(ctx, timeout)
	if err != nil {
		e.obs.ObserveQuery(endpoint, outcomeForError(err), time.Since(start))
		return err
	}
	defer finish()

	runErr := mapError(qctx, fn(qctx))
	e.obs.ObserveQuery(endpoint, outcomeForError(runErr), time.Since(start))
	return runErr
}

func (e *Engine) admit(ctx context.Context, reqTimeout time.Duration) (context.Context, func(), error) {
	if e == nil {
		return nil, nil, newError(ErrExecution, "query engine unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if reqTimeout < 0 {
		return nil, nil, newError(ErrBadData, "invalid timeout parameter")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, mapError(ctx, err)
	}
	if err := e.sem.Acquire(ctx, 0); err != nil {
		if errors.Is(err, limit.ErrPoolExhausted) {
			return nil, nil, newError(ErrTooManyConcurrent, "too many concurrent queries")
		}
		return nil, nil, mapError(ctx, err)
	}

	effTimeout := e.queryTimeout
	if reqTimeout > 0 && reqTimeout < effTimeout {
		effTimeout = reqTimeout
	}
	qctx, cancel := context.WithTimeout(ctx, effTimeout)
	e.inflight.Add(1)

	finish := func() {
		cancel()
		e.inflight.Add(-1)
		e.sem.Release()
	}
	return qctx, finish, nil
}

// InstantQueryRequest configures an Engine.InstantQuery call.
type InstantQueryRequest struct {
	SessionID     string
	Store         *history.SessionStore
	RuleMode      string // "" | "before" | "after"
	CompiledRules *rules.CompiledRuleSet
	RulesRevision uint64

	Query   string
	Time    time.Time // zero defaults to now
	Timeout time.Duration
	Limit   int // 0 -> default 50; 1..500; < 0 or > 500 -> ErrBadData
}

// RangeQueryRequest configures an Engine.RangeQuery call.
type RangeQueryRequest struct {
	SessionID     string
	Store         *history.SessionStore
	RuleMode      string // "" | "before" | "after"
	CompiledRules *rules.CompiledRuleSet
	RulesRevision uint64

	Query   string
	Start   time.Time
	End     time.Time
	Step    time.Duration
	Timeout time.Duration
	Limit   int // 0 -> default 50; 1..500; < 0 or > 500 -> ErrBadData
}

// SeriesRequest configures an Engine.Series call.
type SeriesRequest struct {
	SessionID     string
	Store         *history.SessionStore
	RuleMode      string
	CompiledRules *rules.CompiledRuleSet
	RulesRevision uint64

	Match   []string
	Start   *time.Time
	End     *time.Time
	Timeout time.Duration
	Limit   int // 0 -> default 500; 1..500
}

// LabelNamesRequest configures an Engine.LabelNames call.
type LabelNamesRequest struct {
	SessionID     string
	Store         *history.SessionStore
	RuleMode      string
	CompiledRules *rules.CompiledRuleSet
	RulesRevision uint64

	Match   []string
	Start   *time.Time
	End     *time.Time
	Timeout time.Duration
	Limit   int // 0 -> default 500; 1..500
}

// LabelValuesRequest configures an Engine.LabelValues call.
type LabelValuesRequest struct {
	SessionID     string
	Store         *history.SessionStore
	RuleMode      string
	CompiledRules *rules.CompiledRuleSet
	RulesRevision uint64

	Name    string
	Match   []string
	Start   *time.Time
	End     *time.Time
	Timeout time.Duration
	Limit   int // 0 -> default 500; 1..500
}

// ExemplarsRequest configures an Engine.Exemplars call.
type ExemplarsRequest struct {
	SessionID     string
	Store         *history.SessionStore
	RuleMode      string
	CompiledRules *rules.CompiledRuleSet
	RulesRevision uint64

	Query   string
	Start   *time.Time
	End     *time.Time
	Timeout time.Duration
	Limit   int // 0 -> default 100; 1..500
}

// HistorySeriesRequest configures an Engine.HistorySeries call.
type HistorySeriesRequest struct {
	SessionID     string
	Store         *history.SessionStore
	CompiledRules *rules.CompiledRuleSet
	RulesRevision uint64
	HasSeries     func([]pipeline.LabelPair) bool

	Metric   string
	Matchers []string
	StartMs  *int64
	EndMs    *int64
	RuleMode string
	Page     *int
	Limit    *int
	Timeout  time.Duration
}

// InstantQuery evaluates a PromQL instant query at req.Time (or now when zero).
func (e *Engine) InstantQuery(ctx context.Context, req InstantQueryRequest) (out *InstantQueryResult, retErr error) {
	start := time.Now()
	defer func() {
		if e != nil && e.obs != nil {
			e.obs.ObserveQuery("query", outcomeForError(retErr), time.Since(start))
		}
	}()

	if req.Store == nil {
		return nil, newError(ErrHistoryDisabled, ErrHistoryDisabled.Error())
	}
	ruleMode, err := normaliseRuleMode(req.RuleMode)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Query) == "" {
		return nil, newError(ErrBadData, "query parameter is required")
	}
	effLimit, err := resolvePromLimit(req.Limit, e.defaultSeriesLimit, e.maxSeriesLimit)
	if err != nil {
		return nil, err
	}

	qctx, finish, err := e.admit(ctx, req.Timeout)
	if err != nil {
		return nil, err
	}
	defer finish()

	evalTime := req.Time
	if evalTime.IsZero() {
		evalTime = e.nowFn()
	}

	var bucketCount atomic.Int64
	qable := &ruleOverlayQueryable{
		store:            req.Store,
		sessionID:        req.SessionID,
		ruleMode:         ruleMode,
		compiled:         req.CompiledRules,
		mem:              e.mem,
		bucketCount:      &bucketCount,
		maxBuckets:       e.maxHistogramBuckets,
		maxCollapseFanIn: e.maxCollapseFanIn,
	}

	qry, err := e.prom.NewInstantQuery(qctx, qable, nil, req.Query, evalTime)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, mapError(qctx, err)
		}
		var eqt promql.ErrQueryTimeout
		var eqc promql.ErrQueryCanceled
		if errors.As(err, &eqt) || errors.As(err, &eqc) {
			return nil, mapError(qctx, err)
		}
		return nil, newError(ErrBadData, "invalid query expression")
	}
	defer qry.Close()

	res := qry.Exec(qctx)
	if res.Err != nil {
		return nil, mapError(qctx, res.Err)
	}
	if e.maxHistogramBuckets > 0 && bucketCount.Load() > e.maxHistogramBuckets {
		return nil, newError(ErrLimitExceeded, "query histogram bucket limit exceeded")
	}

	preserveOrder := preservesResultOrder(qry.Statement())
	warnings := collectAnnotationWarnings(res.Warnings)

	switch v := res.Value.(type) {
	case promql.Vector:
		if !preserveOrder && len(v) > 1 {
			slices.SortFunc(v, func(a, b promql.Sample) int {
				return labels.Compare(effectiveMetricLabels(a.Metric, a.DropName), effectiveMetricLabels(b.Metric, b.DropName))
			})
		}

		totalMatched := len(v)
		hasRawHist := vectorHasHistograms(v)
		if hasRawHist {
			// Apply explicit caller limit <= maxHistogramSeries first (docs/design.md:757).
			if req.Limit > 0 && req.Limit <= e.maxHistogramSeries && len(v) > req.Limit {
				v = v[:req.Limit]
				warnings = append(warnings, fmt.Sprintf("result truncated to limit; total matched series: %d", totalMatched))
			}
			if len(v) > e.maxHistogramSeries {
				return nil, newError(ErrLimitExceeded, "raw native histogram response exceeds series limit; use histogram_quantile() or narrower label filters")
			}
		} else if len(v) > effLimit {
			v = v[:effLimit]
			warnings = append(warnings, fmt.Sprintf("result truncated to limit; total matched series: %d", totalMatched))
		}

		maxBytes := 0
		if hasRawHist {
			maxBytes = e.maxHistogramRespBytes
		}
		dataJSON, err := marshalVectorDataJSON(v, maxBytes)
		if err != nil {
			return nil, err
		}

		vecOut := make([]VectorSample, len(v))
		for i, s := range v {
			vs := VectorSample{
				Metric: promLabelsToPairs(effectiveMetricLabels(s.Metric, s.DropName)),
			}
			if s.H == nil {
				vs.Float = &FloatPoint{TimestampMs: s.T, Value: s.F}
			} else {
				vs.Histogram = &HistogramPoint{
					TimestampMs: s.T,
					Histogram:   floatHistogramToValue(s.H),
				}
			}
			vecOut[i] = vs
		}
		return &InstantQueryResult{
			ResultType: "vector",
			Vector:     vecOut,
			DataJSON:   dataJSON,
			Warnings:   dedupStrings(warnings),
		}, nil

	case promql.Matrix:
		if !preserveOrder && len(v) > 1 {
			slices.SortFunc(v, func(a, b promql.Series) int {
				return labels.Compare(effectiveMetricLabels(a.Metric, a.DropName), effectiveMetricLabels(b.Metric, b.DropName))
			})
		}

		totalMatched := len(v)
		hasRawHist := matrixHasHistograms(v)
		if hasRawHist {
			if req.Limit > 0 && req.Limit <= e.maxHistogramSeries && len(v) > req.Limit {
				v = v[:req.Limit]
				warnings = append(warnings, fmt.Sprintf("result truncated to limit; total matched series: %d", totalMatched))
			}
			if len(v) > e.maxHistogramSeries {
				return nil, newError(ErrLimitExceeded, "raw native histogram response exceeds series limit; use histogram_quantile() or narrower label filters")
			}
		} else if len(v) > effLimit {
			v = v[:effLimit]
			warnings = append(warnings, fmt.Sprintf("result truncated to limit; total matched series: %d", totalMatched))
		}

		maxBytes := 0
		if hasRawHist {
			maxBytes = e.maxHistogramRespBytes
		}
		dataJSON, err := marshalMatrixDataJSON(v, maxBytes)
		if err != nil {
			return nil, err
		}

		return &InstantQueryResult{
			ResultType: "matrix",
			Matrix:     convertPromMatrix(v),
			DataJSON:   dataJSON,
			Warnings:   dedupStrings(warnings),
		}, nil

	case promql.Scalar:
		return &InstantQueryResult{
			ResultType: "scalar",
			Scalar:     &FloatPoint{TimestampMs: v.T, Value: v.V},
			DataJSON:   marshalScalarDataJSON(v),
			Warnings:   dedupStrings(warnings),
		}, nil

	case promql.String:
		return &InstantQueryResult{
			ResultType: "string",
			StringVal:  &StringPoint{TimestampMs: v.T, Value: v.V},
			DataJSON:   marshalStringDataJSON(v),
			Warnings:   dedupStrings(warnings),
		}, nil

	default:
		return nil, newError(ErrExecution, "unsupported query result type")
	}
}

// RangeQuery evaluates a PromQL range query over [req.Start, req.End] with
// step req.Step, enforcing QueryMaxSteps, output limit, and raw native
// histogram guardrails.
func (e *Engine) RangeQuery(ctx context.Context, req RangeQueryRequest) (out *RangeQueryResult, retErr error) {
	start := time.Now()
	defer func() {
		if e != nil && e.obs != nil {
			e.obs.ObserveQuery("query_range", outcomeForError(retErr), time.Since(start))
		}
	}()

	if req.Store == nil {
		return nil, newError(ErrHistoryDisabled, ErrHistoryDisabled.Error())
	}
	ruleMode, err := normaliseRuleMode(req.RuleMode)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Query) == "" {
		return nil, newError(ErrBadData, "query parameter is required")
	}
	if req.Step < time.Millisecond {
		return nil, newError(ErrBadData, "step must be at least 1ms")
	}
	if req.End.Before(req.Start) {
		return nil, newError(ErrBadData, "end timestamp must not be before start timestamp")
	}
	steps, err := computeRangeSteps(req.Start, req.End, req.Step, e.maxSteps)
	if err != nil {
		return nil, err
	}
	effLimit, err := resolvePromLimit(req.Limit, e.defaultSeriesLimit, e.maxSeriesLimit)
	if err != nil {
		return nil, err
	}

	qctx, finish, err := e.admit(ctx, req.Timeout)
	if err != nil {
		return nil, err
	}
	defer finish()

	var bucketCount atomic.Int64
	qable := &ruleOverlayQueryable{
		store:            req.Store,
		sessionID:        req.SessionID,
		ruleMode:         ruleMode,
		compiled:         req.CompiledRules,
		mem:              e.mem,
		bucketCount:      &bucketCount,
		maxBuckets:       e.maxHistogramBuckets,
		maxCollapseFanIn: e.maxCollapseFanIn,
	}

	qry, err := e.prom.NewRangeQuery(qctx, qable, nil, req.Query, req.Start, req.End, req.Step)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, mapError(qctx, err)
		}
		var eqt promql.ErrQueryTimeout
		var eqc promql.ErrQueryCanceled
		if errors.As(err, &eqt) || errors.As(err, &eqc) {
			return nil, mapError(qctx, err)
		}
		return nil, newError(ErrBadData, "invalid query expression")
	}
	defer qry.Close()

	res := qry.Exec(qctx)
	if res.Err != nil {
		return nil, mapError(qctx, res.Err)
	}
	if e.maxHistogramBuckets > 0 && bucketCount.Load() > e.maxHistogramBuckets {
		return nil, newError(ErrLimitExceeded, "query histogram bucket limit exceeded")
	}

	mat, err := res.Matrix()
	if err != nil {
		return nil, newError(ErrExecution, "query execution failed")
	}

	preserveOrder := preservesResultOrder(qry.Statement())
	if !preserveOrder && len(mat) > 1 {
		slices.SortFunc(mat, func(a, b promql.Series) int {
			return labels.Compare(effectiveMetricLabels(a.Metric, a.DropName), effectiveMetricLabels(b.Metric, b.DropName))
		})
	}

	warnings := collectAnnotationWarnings(res.Warnings)
	totalMatched := len(mat)
	hasRawHist := matrixHasHistograms(mat)
	if hasRawHist {
		if req.Limit > 0 && req.Limit <= e.maxHistogramSeries && len(mat) > req.Limit {
			mat = mat[:req.Limit]
			warnings = append(warnings, fmt.Sprintf("result truncated to limit; total matched series: %d", totalMatched))
		}
		if len(mat) > e.maxHistogramSeries {
			return nil, newError(ErrLimitExceeded, "raw native histogram response exceeds series limit; use histogram_quantile() or narrower label filters")
		}
		if steps > int64(e.maxHistogramSteps) || matrixMaxHistogramPoints(mat) > e.maxHistogramSteps {
			return nil, newError(ErrLimitExceeded, "raw native histogram range query exceeds step limit; use histogram_quantile() or a coarser step")
		}
	} else if len(mat) > effLimit {
		mat = mat[:effLimit]
		warnings = append(warnings, fmt.Sprintf("result truncated to limit; total matched series: %d", totalMatched))
	}

	maxBytes := 0
	if hasRawHist {
		maxBytes = e.maxHistogramRespBytes
	}
	dataJSON, err := marshalMatrixDataJSON(mat, maxBytes)
	if err != nil {
		return nil, err
	}

	return &RangeQueryResult{
		ResultType: "matrix",
		Matrix:     convertPromMatrix(mat),
		DataJSON:   dataJSON,
		Warnings:   dedupStrings(warnings),
	}, nil
}

// Series implements /prom/api/v1/series discovery with optional rule_mode
// projection. Post-rule label collapse is exempt from QueryMaxCollapseFanIn
// and bounded solely by QueryMemPool.
func (e *Engine) Series(ctx context.Context, req SeriesRequest) (out *SeriesResult, retErr error) {
	start := time.Now()
	defer func() {
		if e != nil && e.obs != nil {
			e.obs.ObserveQuery("series", outcomeForError(retErr), time.Since(start))
		}
	}()

	if req.Store == nil {
		return nil, newError(ErrHistoryDisabled, ErrHistoryDisabled.Error())
	}
	ruleMode, err := normaliseRuleMode(req.RuleMode)
	if err != nil {
		return nil, err
	}
	if len(req.Match) == 0 {
		return nil, newError(ErrBadData, "match[] parameter is required")
	}
	matcherSets, err := parsePromSelectors(e.parser, req.Match)
	if err != nil {
		return nil, err
	}
	effLimit, err := resolvePromLimit(req.Limit, e.maxSeriesLimit, e.maxSeriesLimit)
	if err != nil {
		return nil, err
	}
	mint, maxt, err := resolveOptionalTimeBounds(req.Start, req.End)
	if err != nil {
		return nil, err
	}

	qctx, finish, err := e.admit(ctx, req.Timeout)
	if err != nil {
		return nil, err
	}
	defer finish()

	snap, err := req.Store.Snapshot(mint, maxt)
	if err != nil {
		return nil, mapError(qctx, err)
	}
	defer snap.Release()

	applyRules := ruleMode == RuleModeAfter && req.CompiledRules != nil && req.CompiledRules.StepCount() > 0
	var ws *rules.EvalWorkspace
	if applyRules {
		ws = req.CompiledRules.NewEvalWorkspace()
	}

	lease := poolLease{pool: e.mem, sessionID: req.SessionID}
	defer lease.release()

	seen := make(map[string]struct{})
	var unique [][]pipeline.LabelPair

	for _, ms := range matcherSets {
		scanReq, impossible, pErr := buildPushdownScanRequest(ruleMode, req.CompiledRules, ms, e.mem, req.SessionID)
		if pErr != nil {
			return nil, mapError(qctx, pErr)
		}
		if impossible {
			continue
		}
		scanErr := snap.ScanSeries(qctx, scanReq, func(hdr history.SeriesHeader, _ history.ChunkRef) error {
			if err := qctx.Err(); err != nil {
				return err
			}
			lbls := hdr.Labels
			if applyRules {
				if req.CompiledRules.DropsMetricByNameOnly(hdr.Metric) {
					return nil
				}
				var keep bool
				lbls, keep, _ = ws.EvalLabels(hdr.Labels)
				if !keep || !matchesAllPromMatchers(lbls, ms) {
					return nil
				}
			}
			key := canonicalLabelPairsKey(lbls)
			if _, exists := seen[key]; exists {
				return nil
			}
			charge := int64(len(key)) + labelPairsBytes(lbls) + 64
			if err := lease.acquire(charge); err != nil {
				return err
			}
			seen[key] = struct{}{}
			unique = append(unique, cloneLabelPairs(lbls))
			return nil
		})
		if scanErr != nil {
			return nil, mapError(qctx, scanErr)
		}
	}

	slices.SortFunc(unique, compareLabelPairs)
	if len(unique) > effLimit {
		unique = unique[:effLimit]
	}

	seriesMaps := make([]map[string]string, len(unique))
	for i, ls := range unique {
		seriesMaps[i] = labelPairsToMap(ls)
	}
	return &SeriesResult{
		Series:   seriesMaps,
		Warnings: dedupStrings(snap.Warnings()),
	}, nil
}

// LabelNames implements /prom/api/v1/labels discovery with optional match[]
// selectors and rule_mode projection.
func (e *Engine) LabelNames(ctx context.Context, req LabelNamesRequest) (out *LabelNamesResult, retErr error) {
	start := time.Now()
	defer func() {
		if e != nil && e.obs != nil {
			e.obs.ObserveQuery("labels", outcomeForError(retErr), time.Since(start))
		}
	}()

	if req.Store == nil {
		return nil, newError(ErrHistoryDisabled, ErrHistoryDisabled.Error())
	}
	ruleMode, err := normaliseRuleMode(req.RuleMode)
	if err != nil {
		return nil, err
	}
	matcherSets, err := parsePromSelectors(e.parser, req.Match)
	if err != nil {
		return nil, err
	}
	effLimit, err := resolvePromLimit(req.Limit, e.maxSeriesLimit, e.maxSeriesLimit)
	if err != nil {
		return nil, err
	}
	mint, maxt, err := resolveOptionalTimeBounds(req.Start, req.End)
	if err != nil {
		return nil, err
	}

	qctx, finish, err := e.admit(ctx, req.Timeout)
	if err != nil {
		return nil, err
	}
	defer finish()

	qable := &ruleOverlayQueryable{
		store:     req.Store,
		sessionID: req.SessionID,
		ruleMode:  ruleMode,
		compiled:  req.CompiledRules,
		mem:       e.mem,
	}
	qrRaw, err := qable.Querier(mint, maxt)
	if err != nil {
		return nil, mapError(qctx, err)
	}
	defer func() { _ = qrRaw.Close() }()
	qr := qrRaw.(*ruleOverlayQuerier)

	lease := poolLease{pool: e.mem, sessionID: req.SessionID}
	defer lease.release()

	nameSet := make(map[string]struct{})
	if len(matcherSets) == 0 {
		if lErr := qr.collectLabelNamesInto(qctx, nil, nameSet, &lease); lErr != nil {
			return nil, mapError(qctx, lErr)
		}
	} else {
		for _, ms := range matcherSets {
			if lErr := qr.collectLabelNamesInto(qctx, ms, nameSet, &lease); lErr != nil {
				return nil, mapError(qctx, lErr)
			}
		}
	}

	names := make([]string, 0, len(nameSet))
	for n := range nameSet {
		names = append(names, n)
	}
	slices.Sort(names)
	if len(names) > effLimit {
		names = names[:effLimit]
	}
	return &LabelNamesResult{
		Names:    names,
		Warnings: dedupStrings(qr.snap.Warnings()),
	}, nil
}

// LabelValues implements /prom/api/v1/label/{name}/values discovery with
// optional match[] selectors and rule_mode projection.
func (e *Engine) LabelValues(ctx context.Context, req LabelValuesRequest) (out *LabelValuesResult, retErr error) {
	start := time.Now()
	defer func() {
		if e != nil && e.obs != nil {
			e.obs.ObserveQuery("label_values", outcomeForError(retErr), time.Since(start))
		}
	}()

	if req.Store == nil {
		return nil, newError(ErrHistoryDisabled, ErrHistoryDisabled.Error())
	}
	name, err := normaliseLabelName(req.Name)
	if err != nil {
		return nil, err
	}
	ruleMode, err := normaliseRuleMode(req.RuleMode)
	if err != nil {
		return nil, err
	}
	matcherSets, err := parsePromSelectors(e.parser, req.Match)
	if err != nil {
		return nil, err
	}
	effLimit, err := resolvePromLimit(req.Limit, e.maxSeriesLimit, e.maxSeriesLimit)
	if err != nil {
		return nil, err
	}
	mint, maxt, err := resolveOptionalTimeBounds(req.Start, req.End)
	if err != nil {
		return nil, err
	}

	qctx, finish, err := e.admit(ctx, req.Timeout)
	if err != nil {
		return nil, err
	}
	defer finish()

	qable := &ruleOverlayQueryable{
		store:     req.Store,
		sessionID: req.SessionID,
		ruleMode:  ruleMode,
		compiled:  req.CompiledRules,
		mem:       e.mem,
	}
	qrRaw, err := qable.Querier(mint, maxt)
	if err != nil {
		return nil, mapError(qctx, err)
	}
	defer func() { _ = qrRaw.Close() }()
	qr := qrRaw.(*ruleOverlayQuerier)

	lease := poolLease{pool: e.mem, sessionID: req.SessionID}
	defer lease.release()

	valSet := make(map[string]struct{})
	if len(matcherSets) == 0 {
		if lErr := qr.collectLabelValuesInto(qctx, name, nil, valSet, &lease); lErr != nil {
			return nil, mapError(qctx, lErr)
		}
	} else {
		for _, ms := range matcherSets {
			if lErr := qr.collectLabelValuesInto(qctx, name, ms, valSet, &lease); lErr != nil {
				return nil, mapError(qctx, lErr)
			}
		}
	}

	vals := make([]string, 0, len(valSet))
	for v := range valSet {
		vals = append(vals, v)
	}
	slices.Sort(vals)
	if len(vals) > effLimit {
		vals = vals[:effLimit]
	}
	return &LabelValuesResult{
		Values:   vals,
		Warnings: dedupStrings(qr.snap.Warnings()),
	}, nil
}

// Exemplars implements /prom/api/v1/query_exemplars using the upstream PromQL
// selector extractor. Under rule_mode="after", only seriesLabels are relabelled
// (exemplar labels are never modified) and highest exemplar TimestampMs wins
// across collapsed series, exempt from QueryMaxCollapseFanIn.
func (e *Engine) Exemplars(ctx context.Context, req ExemplarsRequest) (out *ExemplarsResult, retErr error) {
	start := time.Now()
	defer func() {
		if e != nil && e.obs != nil {
			e.obs.ObserveQuery("exemplars", outcomeForError(retErr), time.Since(start))
		}
	}()

	if req.Store == nil {
		return nil, newError(ErrHistoryDisabled, ErrHistoryDisabled.Error())
	}
	ruleMode, err := normaliseRuleMode(req.RuleMode)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Query) == "" {
		return nil, newError(ErrBadData, "query parameter is required")
	}
	parsedExpr, err := e.parser.ParseExpr(req.Query)
	if err != nil {
		return nil, newError(ErrBadData, "invalid query expression")
	}
	effLimit, err := resolvePromLimit(req.Limit, e.defaultExemplarsLimit, e.maxSeriesLimit)
	if err != nil {
		return nil, err
	}
	mint, maxt, err := resolveOptionalTimeBounds(req.Start, req.End)
	if err != nil {
		return nil, err
	}

	qctx, finish, err := e.admit(ctx, req.Timeout)
	if err != nil {
		return nil, err
	}
	defer finish()

	selectors := parser.ExtractSelectors(parsedExpr)
	if len(selectors) == 0 {
		return &ExemplarsResult{Series: []ExemplarSeries{}}, nil
	}

	snap, err := req.Store.Snapshot(mint, maxt)
	if err != nil {
		return nil, mapError(qctx, err)
	}
	defer snap.Release()

	effMint := mint
	if effRet := snap.EffectiveRetentionStartMs(); effRet != nil && effMint < *effRet {
		effMint = *effRet
	}

	applyRules := ruleMode == RuleModeAfter && req.CompiledRules != nil && req.CompiledRules.StepCount() > 0
	var ws *rules.EvalWorkspace
	if applyRules {
		ws = req.CompiledRules.NewEvalWorkspace()
	}

	type exAcc struct {
		seriesLabels []pipeline.LabelPair
		ex           *history.Exemplar
		preKey       string
	}

	lease := poolLease{pool: e.mem, sessionID: req.SessionID}
	defer lease.release()

	byKey := make(map[string]int)
	var accs []exAcc

	for _, ms := range selectors {
		scanReq, impossible, pErr := buildPushdownScanRequest(ruleMode, req.CompiledRules, ms, e.mem, req.SessionID)
		if pErr != nil {
			return nil, mapError(qctx, pErr)
		}
		if impossible {
			continue
		}
		scanErr := snap.ScanSeries(qctx, scanReq, func(hdr history.SeriesHeader, _ history.ChunkRef) error {
			if err := qctx.Err(); err != nil {
				return err
			}
			ex := hdr.LatestExemplar
			if ex == nil || ex.TimestampMs < effMint || ex.TimestampMs > maxt {
				return nil
			}
			lbls := hdr.Labels
			if applyRules {
				if req.CompiledRules.DropsMetricByNameOnly(hdr.Metric) {
					return nil
				}
				var keep bool
				lbls, keep, _ = ws.EvalLabels(hdr.Labels)
				if !keep || !matchesAllPromMatchers(lbls, ms) {
					return nil
				}
			}

			key := canonicalLabelPairsKey(lbls)
			preKey := canonicalLabelPairsKey(hdr.Labels)
			if idx, exists := byKey[key]; exists {
				cur := &accs[idx]
				if ex.TimestampMs > cur.ex.TimestampMs || (ex.TimestampMs == cur.ex.TimestampMs && preKey < cur.preKey) {
					oldBytes := int64(len(cur.preKey)) + labelPairsBytes(cur.ex.Labels)
					newBytes := int64(len(preKey)) + labelPairsBytes(ex.Labels)
					if newBytes > oldBytes {
						if err := lease.acquire(newBytes - oldBytes); err != nil {
							return err
						}
					}
					cur.ex = ex
					cur.preKey = preKey
				}
				return nil
			}

			charge := int64(len(key)) + int64(len(preKey)) + labelPairsBytes(lbls) + labelPairsBytes(ex.Labels) + 128
			if err := lease.acquire(charge); err != nil {
				return err
			}
			byKey[key] = len(accs)
			accs = append(accs, exAcc{
				seriesLabels: cloneLabelPairs(lbls),
				ex:           ex,
				preKey:       preKey,
			})
			return nil
		})
		if scanErr != nil {
			return nil, mapError(qctx, scanErr)
		}
	}

	slices.SortFunc(accs, func(a, b exAcc) int {
		return compareLabelPairs(a.seriesLabels, b.seriesLabels)
	})
	if len(accs) > effLimit {
		accs = accs[:effLimit]
	}

	outSeries := make([]ExemplarSeries, len(accs))
	for i, a := range accs {
		outSeries[i] = ExemplarSeries{
			SeriesLabels: labelPairsToMap(a.seriesLabels),
			Exemplars: []ExemplarPoint{
				{
					Labels:      labelPairsToMap(a.ex.Labels),
					Value:       JSONFloat(a.ex.Value),
					Timestamp:   PromTimestamp(a.ex.TimestampMs),
					TimestampMs: a.ex.TimestampMs,
				},
			},
		}
	}
	return &ExemplarsResult{
		Series:   outSeries,
		Warnings: dedupStrings(snap.Warnings()),
	}, nil
}

// HistorySeries implements POST /api/v1/sessions/{id}/history/series with
// canonical (__name__ asc, labels.Compare asc) pagination, before/after rule
// projection, lazy per-page ReadLatestPayload hydration, and the 2,048-bucket
// per-page histogram budget.
func (e *Engine) HistorySeries(ctx context.Context, req HistorySeriesRequest) (out *HistorySeriesResult, retErr error) {
	start := time.Now()
	defer func() {
		if e != nil && e.obs != nil {
			e.obs.ObserveQuery("history_series", outcomeForError(retErr), time.Since(start))
		}
	}()

	if req.Store == nil {
		return nil, newError(ErrHistoryDisabled, ErrHistoryDisabled.Error())
	}
	ruleMode, err := normaliseRuleMode(req.RuleMode)
	if err != nil {
		return nil, err
	}

	page := historySeriesDefaultPage
	if req.Page != nil {
		if *req.Page < 1 {
			return nil, newError(ErrBadData, "page must be >= 1")
		}
		page = *req.Page
	}
	pageLimit := historySeriesDefaultLimit
	if req.Limit != nil {
		if *req.Limit < 1 || *req.Limit > historySeriesMaxLimit {
			return nil, newError(ErrBadData, "limit must be between 1 and 200")
		}
		pageLimit = *req.Limit
	}

	parsedMatchers, err := parseHistoryMatchers(e.parser, req.Matchers)
	if err != nil {
		return nil, err
	}
	if req.Metric != "" {
		mm, mErr := labels.NewMatcher(labels.MatchEqual, rules.MetricNameLabel, req.Metric)
		if mErr != nil {
			return nil, newError(ErrBadData, "invalid metric filter")
		}
		parsedMatchers = append([]*labels.Matcher{mm}, parsedMatchers...)
	}

	if req.StartMs != nil && req.EndMs != nil && *req.StartMs > *req.EndMs {
		return nil, newError(ErrBadData, "end_ms must not be before start_ms")
	}

	qctx, finish, err := e.admit(ctx, req.Timeout)
	if err != nil {
		return nil, err
	}
	defer finish()

	endMs := e.nowFn().UnixMilli()
	if req.EndMs != nil {
		endMs = *req.EndMs
	}
	startMs := int64(math.MinInt64)
	if req.StartMs != nil {
		startMs = *req.StartMs
	}

	snap, err := req.Store.Snapshot(startMs, endMs)
	if err != nil {
		return nil, mapError(qctx, err)
	}
	defer snap.Release()

	effRet := snap.EffectiveRetentionStartMs()
	if req.StartMs == nil && effRet == nil {
		return &HistorySeriesResult{
			Total:         0,
			Page:          page,
			Limit:         pageLimit,
			RulesRevision: req.RulesRevision,
			Items:         []HistorySeriesItem{},
			Warnings:      dedupStrings(snap.Warnings()),
		}, nil
	}
	effMint := startMs
	if effRet != nil && effMint < *effRet {
		effMint = *effRet
	}

	// Safe page offset calculation without integer overflow.
	offset := 0
	pageOverflow := false
	if page > 1 {
		if (page - 1) > math.MaxInt/pageLimit {
			pageOverflow = true
		} else {
			offset = (page - 1) * pageLimit
		}
	}

	type pageCandidate struct {
		labels             []pipeline.LabelPair
		postKey            string
		ref                history.ChunkRef
		lastTS             int64
		sampleRef          history.ChunkRef
		sampleLastTS       int64
		samplePreKey       string
		hasSampleRef       bool
		hasAmbiguousHigher bool
		collapsed          bool
		bestEx             *history.Exemplar
		ruleOutcome        string
		activeInCatalogue  bool
		preKey             string
	}

	applyAfter := ruleMode == RuleModeAfter && req.CompiledRules != nil && req.CompiledRules.StepCount() > 0

	var (
		total        int
		collapsedCnt int
		pageSlice    []pageCandidate
		afterScanReq history.ScanRequest
	)

	lease := poolLease{pool: e.mem, sessionID: req.SessionID}
	defer lease.release()

	if !applyAfter {
		// Streaming O(limit) pagination directly in canonical (__name__ asc, labels.Compare asc) order.
		hms, convErr := labelsMatchersToHistory(parsedMatchers)
		if convErr != nil {
			return nil, convErr
		}
		scanReq := history.ScanRequest{
			Matchers:  hms,
			Mem:       e.mem,
			SessionID: req.SessionID,
		}
		scanErr := snap.ScanSeries(qctx, scanReq, func(hdr history.SeriesHeader, ref history.ChunkRef) error {
			if err := qctx.Err(); err != nil {
				return err
			}
			idx := total
			total++
			if pageOverflow || idx < offset || idx >= offset+pageLimit {
				return nil
			}
			charge := labelPairsBytes(hdr.Labels) + 128
			if err := lease.acquire(charge); err != nil {
				return err
			}
			pageSlice = append(pageSlice, pageCandidate{
				labels: hdr.Labels,
				ref:    ref,
				lastTS: hdr.LastTimestampMs,
				bestEx: hdr.LatestExemplar,
			})
			return nil
		})
		if scanErr != nil {
			return nil, mapError(qctx, scanErr)
		}

		// Evaluate rules and Catalogue.HasSeries only for the <= limit page items.
		var ws *rules.EvalWorkspace
		if req.CompiledRules != nil && req.CompiledRules.StepCount() > 0 {
			ws = req.CompiledRules.NewEvalWorkspace()
		}
		for i := range pageSlice {
			cand := &pageSlice[i]
			if ws == nil {
				cand.ruleOutcome = "kept"
			} else {
				_, keep, mutated := ws.EvalLabels(cand.labels)
				switch {
				case !keep:
					cand.ruleOutcome = "dropped"
				case mutated:
					cand.ruleOutcome = "mutated"
				default:
					cand.ruleOutcome = "kept"
				}
			}
			if req.HasSeries != nil {
				cand.activeInCatalogue = req.HasSeries(cand.labels)
			}
		}
	} else {
		// rule_mode="after": omit dropped series, deduplicate collapsed post-rule
		// series with NO QueryMaxCollapseFanIn cap (bounded only by QueryMemPool).
		scanReq, impossible, pErr := buildPushdownScanRequest(ruleMode, req.CompiledRules, parsedMatchers, e.mem, req.SessionID)
		if pErr != nil {
			return nil, mapError(qctx, pErr)
		}
		afterScanReq = scanReq
		if !impossible {
			ws := req.CompiledRules.NewEvalWorkspace()
			byPostKey := make(map[string]int)
			var allPost []pageCandidate
			preSurviving := 0

			scanErr := snap.ScanSeries(qctx, scanReq, func(hdr history.SeriesHeader, ref history.ChunkRef) error {
				if err := qctx.Err(); err != nil {
					return err
				}
				if req.CompiledRules.DropsMetricByNameOnly(hdr.Metric) {
					return nil
				}
				postPairs, keep, mutated := ws.EvalLabels(hdr.Labels)
				if !keep {
					return nil
				}
				if !matchesAllPromMatchers(postPairs, parsedMatchers) {
					return nil
				}
				preSurviving++

				active := req.HasSeries != nil && req.HasSeries(hdr.Labels)
				postKey := canonicalLabelPairsKey(postPairs)
				guaranteedSample := hdr.LatestExemplar == nil || hdr.LastTimestampMs > hdr.LatestExemplar.TimestampMs

				if idx, exists := byPostKey[postKey]; exists {
					cur := &allPost[idx]
					cur.collapsed = true
					if mutated {
						cur.ruleOutcome = "mutated"
					}
					if active {
						cur.activeInCatalogue = true
					}
					preKey := pairsToPromLabels(hdr.Labels).String()
					if hdr.LastTimestampMs > cur.lastTS || (hdr.LastTimestampMs == cur.lastTS && preKey < cur.preKey) {
						if len(preKey) > len(cur.preKey) {
							if err := lease.acquire(int64(len(preKey) - len(cur.preKey))); err != nil {
								return err
							}
						}
						cur.lastTS = hdr.LastTimestampMs
						cur.ref = ref
						cur.preKey = preKey
					}
					if guaranteedSample {
						if !cur.hasSampleRef || hdr.LastTimestampMs > cur.sampleLastTS ||
							(hdr.LastTimestampMs == cur.sampleLastTS && preKey < cur.samplePreKey) {
							if len(preKey) > len(cur.samplePreKey) {
								if err := lease.acquire(int64(len(preKey) - len(cur.samplePreKey))); err != nil {
									return err
								}
							}
							cur.hasSampleRef = true
							cur.sampleLastTS = hdr.LastTimestampMs
							cur.sampleRef = ref
							cur.samplePreKey = preKey
						}
					} else if !cur.hasSampleRef || hdr.LastTimestampMs >= cur.sampleLastTS {
						cur.hasAmbiguousHigher = true
					}
					if hdr.LatestExemplar != nil {
						if cur.bestEx == nil || hdr.LatestExemplar.TimestampMs > cur.bestEx.TimestampMs {
							var oldExBytes int64
							if cur.bestEx != nil {
								oldExBytes = labelPairsBytes(cur.bestEx.Labels)
							}
							newExBytes := labelPairsBytes(hdr.LatestExemplar.Labels)
							if newExBytes > oldExBytes {
								if err := lease.acquire(newExBytes - oldExBytes); err != nil {
									return err
								}
							}
							cur.bestEx = hdr.LatestExemplar
						}
					}
					return nil
				}

				preKeyEst := estPromLabelsStringBytes(hdr.Labels)
				var exBytes int64
				if hdr.LatestExemplar != nil {
					exBytes = labelPairsBytes(hdr.LatestExemplar.Labels)
				}
				charge := int64(len(postKey)) + preKeyEst + labelPairsBytes(postPairs) + exBytes + 192
				if err := lease.acquire(charge); err != nil {
					return err
				}
				preKey := pairsToPromLabels(hdr.Labels).String()
				outcome := "kept"
				if mutated {
					outcome = "mutated"
				}
				cand := pageCandidate{
					labels:            cloneLabelPairs(postPairs),
					postKey:           postKey,
					ref:               ref,
					lastTS:            hdr.LastTimestampMs,
					bestEx:            hdr.LatestExemplar,
					ruleOutcome:       outcome,
					activeInCatalogue: active,
					preKey:            preKey,
				}
				if guaranteedSample {
					cand.hasSampleRef = true
					cand.sampleLastTS = hdr.LastTimestampMs
					cand.sampleRef = ref
					cand.samplePreKey = preKey
				}
				byPostKey[postKey] = len(allPost)
				allPost = append(allPost, cand)
				return nil
			})
			if scanErr != nil {
				return nil, mapError(qctx, scanErr)
			}

			slices.SortFunc(allPost, func(a, b pageCandidate) int {
				return compareMetricThenLabels(a.labels, b.labels)
			})
			total = len(allPost)
			collapsedCnt = preSurviving - total
			if !pageOverflow && offset < total {
				endIdx := min(offset+pageLimit, total)
				pageSlice = allPost[offset:endIdx]
			}
		}
	}

	// Lazily hydrate latest payload ONLY for the <= 200 items on this page,
	// enforcing the 2,048 cumulative histogram bucket tuple budget across the page.
	items := make([]HistorySeriesItem, 0, len(pageSlice))
	pageBucketsUsed := 0
	bucketsExhausted := false

	for i := range pageSlice {
		if err := qctx.Err(); err != nil {
			return nil, mapError(qctx, err)
		}
		cand := &pageSlice[i]
		payload, pErr := snap.ReadLatestPayload(qctx, cand.ref, effMint, endMs)
		if pErr != nil {
			return nil, mapError(qctx, pErr)
		}
		if !payload.HasValue && cand.collapsed {
			// Primary contributor was exemplar-only; fall back to the newest
			// guaranteed-sample contributor, and if an ambiguous higher-TS
			// contributor exists, resolve the newest real sample lazily.
			if cand.hasSampleRef {
				alt, altErr := snap.ReadLatestPayload(qctx, cand.sampleRef, effMint, endMs)
				if altErr != nil {
					return nil, mapError(qctx, altErr)
				}
				if alt.HasValue {
					payload = alt
				}
			}
			if !payload.HasValue || (cand.hasAmbiguousHigher && (!payload.HasValue || payload.TimestampMs < cand.lastTS)) {
				alt, altErr := resolveCollapsedLatestSample(qctx, snap, afterScanReq, req.CompiledRules, parsedMatchers, cand.postKey, effMint, endMs, payload)
				if altErr != nil {
					return nil, mapError(qctx, altErr)
				}
				payload = alt
			}
		}

		item := HistorySeriesItem{
			Labels:            labelPairsToMap(cand.labels),
			ActiveInCatalogue: cand.activeInCatalogue,
			RuleOutcome:       cand.ruleOutcome,
			LastTimestampMs:   cand.lastTS,
		}

		if payload.HasValue {
			item.LastTimestampMs = payload.TimestampMs
			if !payload.IsHistogram {
				v := JSONFloat(payload.FloatValue)
				item.LatestValue = &v
			} else {
				fh := payload.FloatHistogram
				if fh == nil && payload.Histogram != nil {
					fh = payload.Histogram.ToFloat(nil)
				}
				if fh != nil {
					hv := &HistogramSummaryView{
						TimestampMs: payload.TimestampMs,
						Schema:      fh.Schema,
						Count:       JSONFloat(fh.Count),
						Sum:         JSONFloat(fh.Sum),
					}
					tuples := floatHistogramBucketTuples(fh)
					if bucketsExhausted || pageBucketsUsed+len(tuples) > e.historySeriesMaxPageBuckets {
						bucketsExhausted = true
						item.BucketsTruncated = true
					} else {
						hv.Buckets = tuples
						pageBucketsUsed += len(tuples)
					}
					item.LatestHistogram = hv
				}
			}
		}

		bestEx := payload.LatestExemplar
		if cand.bestEx != nil && cand.bestEx.TimestampMs >= effMint && cand.bestEx.TimestampMs <= endMs {
			if bestEx == nil || cand.bestEx.TimestampMs > bestEx.TimestampMs {
				bestEx = cand.bestEx
			}
		}
		if bestEx != nil {
			if bestEx.TimestampMs > item.LastTimestampMs {
				item.LastTimestampMs = bestEx.TimestampMs
			}
			item.LatestExemplar = &ExemplarView{
				Labels:      labelPairsToMap(bestEx.Labels),
				Value:       JSONFloat(bestEx.Value),
				TimestampMs: bestEx.TimestampMs,
			}
		}

		items = append(items, item)
	}

	return &HistorySeriesResult{
		Total:                total,
		Page:                 page,
		Limit:                pageLimit,
		RulesRevision:        req.RulesRevision,
		CollapsedSeriesCount: collapsedCnt,
		Items:                items,
		Warnings:             dedupStrings(snap.Warnings()),
	}, nil
}

func resolveCollapsedLatestSample(
	ctx context.Context,
	snap *history.ReadSnapshot,
	scanReq history.ScanRequest,
	compiled *rules.CompiledRuleSet,
	parsedMatchers []*labels.Matcher,
	targetPostKey string,
	effMint, endMs int64,
	best history.LatestPayload,
) (history.LatestPayload, error) {
	ws := compiled.NewEvalWorkspace()
	var bestPreKey string
	err := snap.ScanSeries(ctx, scanReq, func(hdr history.SeriesHeader, ref history.ChunkRef) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if best.HasValue && hdr.LastTimestampMs < best.TimestampMs {
			return nil
		}
		if compiled.DropsMetricByNameOnly(hdr.Metric) {
			return nil
		}
		postPairs, keep, _ := ws.EvalLabels(hdr.Labels)
		if !keep || !matchesAllPromMatchers(postPairs, parsedMatchers) {
			return nil
		}
		if canonicalLabelPairsKey(postPairs) != targetPostKey {
			return nil
		}
		p, pErr := snap.ReadLatestPayload(ctx, ref, effMint, endMs)
		if pErr != nil {
			return pErr
		}
		if !p.HasValue {
			return nil
		}
		preKey := pairsToPromLabels(hdr.Labels).String()
		if !best.HasValue || p.TimestampMs > best.TimestampMs || (p.TimestampMs == best.TimestampMs && (bestPreKey == "" || preKey < bestPreKey)) {
			best = p
			bestPreKey = preKey
		}
		return nil
	})
	return best, err
}

func computeRangeSteps(start, end time.Time, step time.Duration, maxSteps int) (int64, error) {
	const (
		minSafeUnixSec = math.MinInt64 / 1000
		maxSafeUnixSec = math.MaxInt64 / 1000
	)
	if step < time.Millisecond || end.Before(start) {
		return 0, newError(ErrBadData, "invalid range parameters")
	}
	if start.Unix() < minSafeUnixSec || start.Unix() > maxSafeUnixSec ||
		end.Unix() < minSafeUnixSec || end.Unix() > maxSafeUnixSec {
		return 0, newError(ErrBadData, "range timestamp out of bounds")
	}

	startMs := start.UnixMilli()
	endMs := end.UnixMilli()
	stepMs := step.Milliseconds()
	if stepMs <= 0 || endMs < startMs {
		return 0, newError(ErrBadData, "invalid range parameters")
	}

	// Unsigned subtraction avoids signed int64 overflow for extreme ranges such as ±5e15s.
	diffU64 := uint64(endMs) - uint64(startMs) //nolint:gosec // endMs >= startMs guarantees exact non-negative two's-complement distance
	stepU64 := uint64(stepMs)
	q := diffU64 / stepU64
	if maxSteps > 0 && q >= uint64(maxSteps) {
		return 0, newError(ErrBadData, "range query exceeds maximum step count")
	}
	if q >= math.MaxInt64 {
		return math.MaxInt64, nil
	}
	return int64(q + 1), nil //nolint:gosec // bounded by q < math.MaxInt64
}

func preservesResultOrder(stmt parser.Statement) bool {
	evalStmt, ok := stmt.(*parser.EvalStmt)
	if !ok || evalStmt == nil {
		return false
	}
	expr := evalStmt.Expr
	for {
		pe, isParen := expr.(*parser.ParenExpr)
		if !isParen {
			break
		}
		expr = pe.Expr
	}
	switch n := expr.(type) {
	case *parser.AggregateExpr:
		return n.Op == parser.TOPK || n.Op == parser.BOTTOMK
	case *parser.Call:
		if n.Func == nil {
			return false
		}
		switch n.Func.Name {
		case "sort", "sort_desc", "sort_by_label", "sort_by_label_desc":
			return true
		}
	}
	return false
}

func vectorHasHistograms(v promql.Vector) bool {
	for i := range v {
		if v[i].H != nil {
			return true
		}
	}
	return false
}

func matrixHasHistograms(m promql.Matrix) bool {
	for i := range m {
		if len(m[i].Histograms) > 0 {
			return true
		}
	}
	return false
}

func matrixMaxHistogramPoints(m promql.Matrix) int {
	maxPts := 0
	for i := range m {
		if len(m[i].Histograms) > maxPts {
			maxPts = len(m[i].Histograms)
		}
	}
	return maxPts
}

func convertPromMatrix(mat promql.Matrix) []MatrixSeries {
	out := make([]MatrixSeries, len(mat))
	for i, s := range mat {
		ms := MatrixSeries{
			Metric: promLabelsToPairs(effectiveMetricLabels(s.Metric, s.DropName)),
		}
		if len(s.Floats) > 0 {
			ms.Floats = make([]FloatPoint, len(s.Floats))
			for j, fp := range s.Floats {
				ms.Floats[j] = FloatPoint{TimestampMs: fp.T, Value: fp.F}
			}
		}
		if len(s.Histograms) > 0 {
			ms.Histograms = make([]HistogramPoint, len(s.Histograms))
			for j, hp := range s.Histograms {
				ms.Histograms[j] = HistogramPoint{
					TimestampMs: hp.T,
					Histogram:   floatHistogramToValue(hp.H),
				}
			}
		}
		out[i] = ms
	}
	return out
}

func collectAnnotationWarnings(annos annotations.Annotations) []string {
	if len(annos) == 0 {
		return nil
	}
	warns, _ := annos.AsStrings("", 20, 0)
	return warns
}

func dedupStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		if s == "" {
			continue
		}
		if _, exists := seen[s]; exists {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}
