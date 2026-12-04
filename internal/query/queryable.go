// SPDX-License-Identifier: Apache-2.0

package query

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

const (
	labelPairOverheadBytes = int64(unsafe.Sizeof(pipeline.LabelPair{}))
	seriesEntryOverhead    = int64(unsafe.Sizeof(matchedSeries{}) + 64)
	contribEntryOverhead   = int64(unsafe.Sizeof(seriesContributor{}) + 32)
)

// poolLease tracks resident BytePool bytes acquired during one query or querier
// and releases them deterministically on release().
type poolLease struct {
	pool      *limit.BytePool
	sessionID string
	held      int64
}

func (l *poolLease) acquire(n int64) error {
	if l == nil || l.pool == nil || n <= 0 {
		return nil
	}
	if err := l.pool.TryAcquire(l.sessionID, n); err != nil {
		return err
	}
	l.held += n
	return nil
}

func (l *poolLease) releasePartial(delta int64) {
	if l == nil || l.pool == nil || delta <= 0 || l.held <= 0 {
		return
	}
	d := min(delta, l.held)
	l.pool.ReleasePartial(l.sessionID, d)
	l.held -= d
}

func (l *poolLease) release() {
	if l == nil || l.pool == nil || l.held <= 0 {
		return
	}
	l.pool.Release(l.sessionID, l.held)
	l.held = 0
}

func labelPairsBytes(ls []pipeline.LabelPair) int64 {
	total := int64(len(ls)) * labelPairOverheadBytes
	for _, lp := range ls {
		total += int64(len(lp.Name) + len(lp.Value))
	}
	return total
}

func estPromLabelsStringBytes(ls []pipeline.LabelPair) int64 {
	total := int64(2) // "{}"
	for _, lp := range ls {
		total += int64(len(lp.Name)+len(lp.Value)) + 5 // k="v",
	}
	return total
}

func pairsToPromLabels(ls []pipeline.LabelPair) labels.Labels {
	var sb labels.ScratchBuilder
	for _, lp := range ls {
		if lp.Value == "" {
			continue
		}
		sb.Add(lp.Name, lp.Value)
	}
	sb.Sort()
	return sb.Labels()
}

func cloneLabelPairs(in []pipeline.LabelPair) []pipeline.LabelPair {
	if len(in) == 0 {
		return nil
	}
	out := make([]pipeline.LabelPair, len(in))
	copy(out, in)
	return out
}

func lookupLabelPair(ls []pipeline.LabelPair, name string) string {
	idx, ok := slices.BinarySearchFunc(ls, name, func(lp pipeline.LabelPair, target string) int {
		return strings.Compare(lp.Name, target)
	})
	if !ok {
		return ""
	}
	return ls[idx].Value
}

func metricNameOfPairs(ls []pipeline.LabelPair) string {
	return lookupLabelPair(ls, rules.MetricNameLabel)
}

func compareLabelPairs(a, b []pipeline.LabelPair) int {
	n := min(len(a), len(b))
	for i := range n {
		if c := strings.Compare(a[i].Name, b[i].Name); c != 0 {
			return c
		}
		if c := strings.Compare(a[i].Value, b[i].Value); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a), len(b))
}

func compareMetricThenLabels(a, b []pipeline.LabelPair) int {
	if c := strings.Compare(metricNameOfPairs(a), metricNameOfPairs(b)); c != 0 {
		return c
	}
	return compareLabelPairs(a, b)
}

func matchesAllPromMatchers(ls []pipeline.LabelPair, matchers []*labels.Matcher) bool {
	for _, m := range matchers {
		if m == nil {
			continue
		}
		if !m.Matches(lookupLabelPair(ls, m.Name)) {
			return false
		}
	}
	return true
}

// canonicalLabelPairsKey builds an unambiguous, collision-free binary key for
// deduplicating sorted canonical label slices using uvarint length prefixes
// for every label name and value (safe for arbitrary UTF-8 including NUL bytes).
func canonicalLabelPairsKey(ls []pipeline.LabelPair) string {
	n := 0
	for _, lp := range ls {
		n += len(lp.Name) + len(lp.Value) + 4
	}
	buf := make([]byte, 0, n)
	for _, lp := range ls {
		buf = binary.AppendUvarint(buf, uint64(len(lp.Name)))
		buf = append(buf, lp.Name...)
		buf = binary.AppendUvarint(buf, uint64(len(lp.Value)))
		buf = append(buf, lp.Value...)
	}
	return string(buf)
}

func hasMutatingStep(compiled *rules.CompiledRuleSet) bool {
	if compiled == nil || compiled.StepCount() == 0 {
		return false
	}
	for _, step := range compiled.Steps() {
		switch step.Action {
		case rules.ActionReplace, rules.ActionLabelDrop, rules.ActionLabelKeep:
			return true
		}
	}
	return false
}

// stepMayMutateMetricName mirrors rules.stepMayMutateName using exported
// CompiledStep fields so we can soundly extract leading __name__-only drop/keep
// pushdown filters before any __name__-mutating step.
func stepMayMutateMetricName(step *rules.CompiledStep) bool {
	switch step.Action {
	case rules.ActionLabelDrop:
		return step.Regex != nil && step.Regex.MatchString(rules.MetricNameLabel)
	case rules.ActionLabelKeep:
		return step.Regex != nil && !step.Regex.MatchString(rules.MetricNameLabel)
	case rules.ActionReplace:
		lit, isStatic := expandStaticTargetLabel(step.TargetLabel)
		return !isStatic || lit == rules.MetricNameLabel
	default:
		return false
	}
}

func expandStaticTargetLabel(tmpl string) (string, bool) {
	if !strings.Contains(tmpl, "$") {
		return tmpl, true
	}
	var b strings.Builder
	b.Grow(len(tmpl))
	for i := 0; i < len(tmpl); i++ {
		if tmpl[i] != '$' {
			b.WriteByte(tmpl[i])
			continue
		}
		if i+1 >= len(tmpl) || tmpl[i+1] != '$' {
			return "", false
		}
		b.WriteByte('$')
		i++
	}
	return b.String(), true
}

// buildPushdownScanRequest constructs a sound history.ScanRequest for
// queryMatchers under ruleMode and compiled. When impossible is true, no series
// can satisfy the query and callers can skip scanning altogether.
func buildPushdownScanRequest(
	ruleMode string,
	compiled *rules.CompiledRuleSet,
	queryMatchers []*labels.Matcher,
	mem *limit.BytePool,
	sessionID string,
) (req history.ScanRequest, impossible bool, err error) {
	req = history.ScanRequest{
		Mem:       mem,
		SessionID: sessionID,
	}

	applyRules := ruleMode == RuleModeAfter && compiled != nil && compiled.StepCount() > 0
	if !applyRules {
		hms, convErr := labelsMatchersToHistory(queryMatchers)
		if convErr != nil {
			return history.ScanRequest{}, false, convErr
		}
		req.Matchers = hms
		return req, false, nil
	}

	// Sound static positive-matcher pushdown (docs/design.md:765-767):
	// When any enabled replace has a dynamic $ TargetLabel, push down NO label
	// matchers and scan segment metric headers directly.
	if compiled.MutatesAllLabels() {
		return req, false, nil
	}

	var pushed []history.Matcher

	// Push down leading __name__-only drop/keep steps before any step that may
	// mutate __name__, so dropped metrics skip sub-index reads completely.
	for _, step := range compiled.Steps() {
		if stepMayMutateMetricName(&step) {
			break
		}
		if len(step.SourceLabels) == 1 && step.SourceLabels[0] == rules.MetricNameLabel {
			switch step.Action {
			case rules.ActionDrop:
				hm, mErr := history.NewMatcher(history.MatchNotRegexp, rules.MetricNameLabel, step.RawRegex)
				if mErr == nil {
					pushed = append(pushed, hm)
				}
			case rules.ActionKeep:
				hm, mErr := history.NewMatcher(history.MatchRegexp, rules.MetricNameLabel, step.RawRegex)
				if mErr == nil {
					pushed = append(pushed, hm)
				}
			}
		}
	}

	mayMutateName := compiled.MayMutateMetricName()
	for _, m := range queryMatchers {
		if m == nil {
			continue
		}
		// Only push down strictly positive matchers (`=` non-empty, or `=~` not
		// matching empty string). Negative (`!=`, `!~`) and empty-matching
		// matchers always evaluate per series after reading sub-index headers.
		isPositive := (m.Type == labels.MatchEqual && m.Value != "") ||
			(m.Type == labels.MatchRegexp && !m.Matches(""))
		if !isPositive {
			continue
		}

		if m.Name == rules.MetricNameLabel {
			if mayMutateName {
				continue
			}
			if m.Type == labels.MatchEqual && compiled.DropsMetricByNameOnly(m.Value) {
				return history.ScanRequest{}, true, nil
			}
		} else if compiled.MutatesLabel(m.Name) {
			continue
		}

		hm, convErr := labelsMatcherToHistory(m)
		if convErr != nil {
			return history.ScanRequest{}, false, convErr
		}
		pushed = append(pushed, hm)
	}

	req.Matchers = pushed
	return req, false, nil
}

func hasExactMetricMatcher(matchers []*labels.Matcher) bool {
	for _, m := range matchers {
		if m != nil && m.Name == rules.MetricNameLabel && m.Type == labels.MatchEqual && m.Value != "" {
			return true
		}
	}
	return false
}

// ruleOverlayQueryable implements storage.Queryable over a single session's
// history.SessionStore with optional before/after relabel rule projection.
type ruleOverlayQueryable struct {
	store            *history.SessionStore
	sessionID        string
	ruleMode         string
	compiled         *rules.CompiledRuleSet
	mem              *limit.BytePool
	bucketCount      *atomic.Int64
	maxBuckets       int64
	maxCollapseFanIn int
}

var _ storage.Queryable = (*ruleOverlayQueryable)(nil)

func (q *ruleOverlayQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	if q.store == nil {
		return nil, newError(ErrHistoryDisabled, ErrHistoryDisabled.Error())
	}
	snap, err := q.store.Snapshot(mint, maxt)
	if err != nil {
		return nil, mapError(context.Background(), err)
	}
	effMint := mint
	if effRet := snap.EffectiveRetentionStartMs(); effRet != nil && effMint < *effRet {
		effMint = *effRet
	}
	return &ruleOverlayQuerier{
		parent:      q,
		snap:        snap,
		effMint:     effMint,
		effMaxt:     maxt,
		lease:       poolLease{pool: q.mem, sessionID: q.sessionID},
		activeIters: make(map[closableIterator]struct{}),
	}, nil
}

type ruleOverlayQuerier struct {
	parent  *ruleOverlayQueryable
	snap    *history.ReadSnapshot
	effMint int64
	effMaxt int64

	mu          sync.Mutex
	closed      bool
	lease       poolLease
	activeIters map[closableIterator]struct{}
}

var _ storage.Querier = (*ruleOverlayQuerier)(nil)

func (q *ruleOverlayQuerier) registerIter(it closableIterator, reuse chunkenc.Iterator) {
	if prev, ok := reuse.(closableIterator); ok {
		prev.close()
		q.mu.Lock()
		delete(q.activeIters, prev)
		q.mu.Unlock()
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		it.close()
		return
	}
	q.activeIters[it] = struct{}{}
	q.mu.Unlock()
}

func (q *ruleOverlayQuerier) Close() error {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil
	}
	q.closed = true
	iters := make([]closableIterator, 0, len(q.activeIters))
	for it := range q.activeIters {
		iters = append(iters, it)
	}
	clear(q.activeIters)
	held := q.lease.held
	q.lease.held = 0
	q.mu.Unlock()

	for _, it := range iters {
		it.close()
	}
	if held > 0 && q.lease.pool != nil {
		q.lease.pool.Release(q.lease.sessionID, held)
	}
	if q.snap != nil {
		q.snap.Release()
	}
	return nil
}

type seriesContributor struct {
	preKey string
	ref    history.ChunkRef
}

type matchedSeries struct {
	labels   labels.Labels
	contribs []seriesContributor
}

func (q *ruleOverlayQuerier) Select(
	ctx context.Context,
	sortSeries bool,
	_ *storage.SelectHints,
	matchers ...*labels.Matcher,
) storage.SeriesSet {
	if err := ctx.Err(); err != nil {
		return storage.ErrSeriesSet(err)
	}

	p := q.parent
	scanReq, impossible, err := buildPushdownScanRequest(p.ruleMode, p.compiled, matchers, p.mem, p.sessionID)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}
	if impossible {
		return storage.EmptySeriesSet()
	}

	applyRules := p.ruleMode == RuleModeAfter && p.compiled != nil && p.compiled.StepCount() > 0
	mayMutate := applyRules && hasMutatingStep(p.compiled)
	exactMetric := hasExactMetricMatcher(matchers)
	needsSort := sortSeries && (!exactMetric || mayMutate)

	var (
		ws           *rules.EvalWorkspace
		series       []matchedSeries
		byPostKey    map[string]int
		preSurviving int
		localLease   = poolLease{pool: p.mem, sessionID: p.sessionID}
	)
	if applyRules {
		ws = p.compiled.NewEvalWorkspace()
	}
	if mayMutate {
		byPostKey = make(map[string]int)
	}

	scanErr := q.snap.ScanSeries(ctx, scanReq, func(hdr history.SeriesHeader, ref history.ChunkRef) error {
		if err := ctx.Err(); err != nil {
			return err
		}

		if !applyRules {
			charge := labelPairsBytes(hdr.Labels) + ref.RetainedBytes() + seriesEntryOverhead + contribEntryOverhead
			if err := localLease.acquire(charge); err != nil {
				return err
			}
			promLbls := pairsToPromLabels(hdr.Labels)
			series = append(series, matchedSeries{
				labels: promLbls,
				contribs: []seriesContributor{
					{ref: ref},
				},
			})
			return nil
		}

		if p.compiled.DropsMetricByNameOnly(hdr.Metric) {
			return nil
		}

		postPairs, keep, _ := ws.EvalLabels(hdr.Labels)
		if !keep {
			return nil
		}
		if !matchesAllPromMatchers(postPairs, matchers) {
			return nil
		}

		preSurviving++

		if !mayMutate {
			charge := labelPairsBytes(postPairs) + ref.RetainedBytes() + seriesEntryOverhead + contribEntryOverhead
			if err := localLease.acquire(charge); err != nil {
				return err
			}
			promLbls := pairsToPromLabels(postPairs)
			series = append(series, matchedSeries{
				labels: promLbls,
				contribs: []seriesContributor{
					{ref: ref},
				},
			})
			return nil
		}

		postKey := canonicalLabelPairsKey(postPairs)
		preKeyEst := estPromLabelsStringBytes(hdr.Labels)
		refBytes := ref.RetainedBytes()

		if idx, exists := byPostKey[postKey]; exists {
			if p.maxCollapseFanIn > 0 && len(series[idx].contribs) >= p.maxCollapseFanIn {
				return newError(ErrLimitExceeded, "post-rule series collapse fan-in limit exceeded")
			}
			charge := preKeyEst + refBytes + contribEntryOverhead
			if err := localLease.acquire(charge); err != nil {
				return err
			}
			preKey := pairsToPromLabels(hdr.Labels).String()
			series[idx].contribs = append(series[idx].contribs, seriesContributor{
				preKey: preKey,
				ref:    ref,
			})
			return nil
		}

		charge := int64(len(postKey)) + preKeyEst + labelPairsBytes(postPairs) + refBytes + seriesEntryOverhead + contribEntryOverhead
		if err := localLease.acquire(charge); err != nil {
			return err
		}
		preKey := pairsToPromLabels(hdr.Labels).String()
		promLbls := pairsToPromLabels(postPairs)
		byPostKey[postKey] = len(series)
		series = append(series, matchedSeries{
			labels: promLbls,
			contribs: []seriesContributor{
				{preKey: preKey, ref: ref},
			},
		})
		return nil
	})
	if scanErr != nil {
		localLease.release()
		return storage.ErrSeriesSet(scanErr)
	}

	// Transfer lease ownership to the querier so headers remain accounted until
	// Querier.Close().
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		localLease.release()
		return storage.EmptySeriesSet()
	}
	q.lease.held += localLease.held
	localLease.held = 0
	q.mu.Unlock()

	var warns annotations.Annotations
	for _, w := range q.snap.Warnings() {
		warns.Add(errors.New(w))
	}

	if mayMutate {
		collapsed := preSurviving - len(series)
		if collapsed > 0 {
			warns.Add(fmt.Errorf("%d surviving series collapsed after relabelling; counter rates may show collision artefacts", collapsed))
		}
		// Sort contributors of every collapsed series by lexicographically
		// smallest pre-rule canonical label string so timestamp ties resolve
		// deterministically.
		for i := range series {
			if len(series[i].contribs) > 1 {
				slices.SortFunc(series[i].contribs, func(a, b seriesContributor) int {
					return strings.Compare(a.preKey, b.preKey)
				})
			}
		}
	}

	if needsSort && len(series) > 1 {
		slices.SortFunc(series, func(a, b matchedSeries) int {
			return labels.Compare(a.labels, b.labels)
		})
	}

	return &overlaySeriesSet{
		ctx:     ctx,
		querier: q,
		series:  series,
		idx:     -1,
		warns:   warns,
	}
}

func (q *ruleOverlayQuerier) collectLabelNamesInto(
	ctx context.Context,
	matchers []*labels.Matcher,
	nameSet map[string]struct{},
	lease *poolLease,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p := q.parent
	scanReq, impossible, err := buildPushdownScanRequest(p.ruleMode, p.compiled, matchers, p.mem, p.sessionID)
	if err != nil {
		return err
	}
	if impossible {
		return nil
	}

	applyRules := p.ruleMode == RuleModeAfter && p.compiled != nil && p.compiled.StepCount() > 0
	var ws *rules.EvalWorkspace
	if applyRules {
		ws = p.compiled.NewEvalWorkspace()
	}

	return q.snap.ScanSeries(ctx, scanReq, func(hdr history.SeriesHeader, _ history.ChunkRef) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		lbls := hdr.Labels
		if applyRules {
			if p.compiled.DropsMetricByNameOnly(hdr.Metric) {
				return nil
			}
			var keep bool
			lbls, keep, _ = ws.EvalLabels(hdr.Labels)
			if !keep || !matchesAllPromMatchers(lbls, matchers) {
				return nil
			}
		}
		for _, lp := range lbls {
			if _, exists := nameSet[lp.Name]; exists {
				continue
			}
			if err := lease.acquire(int64(len(lp.Name)) + 32); err != nil {
				return err
			}
			nameSet[strings.Clone(lp.Name)] = struct{}{}
		}
		return nil
	})
}

func (q *ruleOverlayQuerier) LabelNames(
	ctx context.Context,
	hints *storage.LabelHints,
	matchers ...*labels.Matcher,
) ([]string, annotations.Annotations, error) {
	p := q.parent
	lease := poolLease{pool: p.mem, sessionID: p.sessionID}
	defer lease.release()

	nameSet := make(map[string]struct{})
	if err := q.collectLabelNamesInto(ctx, matchers, nameSet, &lease); err != nil {
		return nil, nil, err
	}

	names := make([]string, 0, len(nameSet))
	for name := range nameSet {
		names = append(names, name)
	}
	slices.Sort(names)
	if hints != nil && hints.Limit > 0 && len(names) > hints.Limit {
		names = names[:hints.Limit]
	}

	var warns annotations.Annotations
	for _, w := range q.snap.Warnings() {
		warns.Add(errors.New(w))
	}
	return names, warns, nil
}

func (q *ruleOverlayQuerier) collectLabelValuesInto(
	ctx context.Context,
	name string,
	matchers []*labels.Matcher,
	valSet map[string]struct{},
	lease *poolLease,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p := q.parent
	applyRules := p.ruleMode == RuleModeAfter && p.compiled != nil && p.compiled.StepCount() > 0

	// Fast path for __name__ when no rules are active: use ReadSnapshot.MetricNames
	// and charge each newly retained metric name into the caller's shared lease.
	if name == rules.MetricNameLabel && !applyRules {
		hms, err := labelsMatchersToHistory(matchers)
		if err != nil {
			return err
		}
		vals, err := q.snap.MetricNames(ctx, hms, p.mem, p.sessionID)
		if err != nil {
			return err
		}
		for _, v := range vals {
			if _, exists := valSet[v]; exists {
				continue
			}
			if err := lease.acquire(int64(len(v)) + 32); err != nil {
				return err
			}
			valSet[v] = struct{}{}
		}
		return nil
	}

	// Build scan matchers; when label `name` is unmutated, add `name != ""` so
	// Tier-1 postings prune metrics that never carry `name`.
	effMatchers := matchers
	if !applyRules || (!p.compiled.MutatesAllLabels() && !p.compiled.MutatesLabel(name)) {
		nonEmpty, mErr := labels.NewMatcher(labels.MatchNotEqual, name, "")
		if mErr == nil {
			effMatchers = append(slices.Clone(matchers), nonEmpty)
		}
	}

	scanReq, impossible, err := buildPushdownScanRequest(p.ruleMode, p.compiled, effMatchers, p.mem, p.sessionID)
	if err != nil {
		return err
	}
	if impossible {
		return nil
	}
	// If we are in rule_mode=after and `name` is unmutated (not __name__),
	// buildPushdownScanRequest skips negative matchers, so explicitly push
	// `name != ""` as a Tier-1 presence filter (sound because `name` is unmutated).
	if applyRules && name != rules.MetricNameLabel && !p.compiled.MutatesAllLabels() && !p.compiled.MutatesLabel(name) {
		if hm, hmErr := history.NewMatcher(history.MatchNotEqual, name, ""); hmErr == nil {
			scanReq.Matchers = append(scanReq.Matchers, hm)
		}
	}

	var ws *rules.EvalWorkspace
	if applyRules {
		ws = p.compiled.NewEvalWorkspace()
	}

	return q.snap.ScanSeries(ctx, scanReq, func(hdr history.SeriesHeader, _ history.ChunkRef) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		lbls := hdr.Labels
		if applyRules {
			if p.compiled.DropsMetricByNameOnly(hdr.Metric) {
				return nil
			}
			var keep bool
			lbls, keep, _ = ws.EvalLabels(hdr.Labels)
			if !keep || !matchesAllPromMatchers(lbls, matchers) {
				return nil
			}
		}
		val := lookupLabelPair(lbls, name)
		if val == "" {
			return nil
		}
		if _, exists := valSet[val]; exists {
			return nil
		}
		if err := lease.acquire(int64(len(val)) + 32); err != nil {
			return err
		}
		valSet[strings.Clone(val)] = struct{}{}
		return nil
	})
}

func (q *ruleOverlayQuerier) LabelValues(
	ctx context.Context,
	name string,
	hints *storage.LabelHints,
	matchers ...*labels.Matcher,
) ([]string, annotations.Annotations, error) {
	p := q.parent
	lease := poolLease{pool: p.mem, sessionID: p.sessionID}
	defer lease.release()

	valSet := make(map[string]struct{})
	if err := q.collectLabelValuesInto(ctx, name, matchers, valSet, &lease); err != nil {
		return nil, nil, err
	}

	vals := make([]string, 0, len(valSet))
	for v := range valSet {
		vals = append(vals, v)
	}
	slices.Sort(vals)
	if hints != nil && hints.Limit > 0 && len(vals) > hints.Limit {
		vals = vals[:hints.Limit]
	}

	var warns annotations.Annotations
	for _, w := range q.snap.Warnings() {
		warns.Add(errors.New(w))
	}
	return vals, warns, nil
}

type overlaySeriesSet struct {
	ctx     context.Context
	querier *ruleOverlayQuerier
	series  []matchedSeries
	idx     int
	warns   annotations.Annotations
}

func (s *overlaySeriesSet) Next() bool {
	s.idx++
	return s.idx < len(s.series)
}

func (s *overlaySeriesSet) At() storage.Series {
	return &overlaySeries{
		ctx:     s.ctx,
		querier: s.querier,
		entry:   &s.series[s.idx],
	}
}

func (s *overlaySeriesSet) Err() error {
	return nil
}

func (s *overlaySeriesSet) Warnings() annotations.Annotations {
	return s.warns
}

type overlaySeries struct {
	ctx     context.Context
	querier *ruleOverlayQuerier
	entry   *matchedSeries
}

func (s *overlaySeries) Labels() labels.Labels {
	return s.entry.labels
}

func (s *overlaySeries) Iterator(reuse chunkenc.Iterator) chunkenc.Iterator {
	q := s.querier
	p := q.parent
	if len(s.entry.contribs) == 0 {
		if prev, ok := reuse.(closableIterator); ok {
			prev.close()
		}
		return chunkenc.NewNopIterator()
	}

	if len(s.entry.contribs) == 1 {
		it := newChunkStreamIterator(
			s.ctx,
			q.snap,
			s.entry.contribs[0].ref,
			p.mem,
			p.sessionID,
			q.effMint,
			q.effMaxt,
			p.bucketCount,
			p.maxBuckets,
		)
		q.registerIter(it, reuse)
		return it
	}

	subs := make([]*chunkStreamIterator, len(s.entry.contribs))
	for i, c := range s.entry.contribs {
		subs[i] = newChunkStreamIterator(
			s.ctx,
			q.snap,
			c.ref,
			p.mem,
			p.sessionID,
			q.effMint,
			q.effMaxt,
			p.bucketCount,
			p.maxBuckets,
		)
	}
	it := newCollapseMergeIterator(s.ctx, subs)
	q.registerIter(it, reuse)
	return it
}
