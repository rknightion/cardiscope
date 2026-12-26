// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"context"
	"fmt"
	"hash/maphash"
	"math/bits"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

// The serial reference follows the single-goroutine pass PredictCompiled ran
// before #117-D. It derives draft metadata directly from the final labels
// and collision groups, rather than from the parallel pass's records.

func predictSerialReference(
	cat CatalogueReader,
	compiled *CompiledRuleSet,
	rulesRevision uint64,
	includedDPM float64,
	now time.Time,
	obs selfobs.Observer,
) Prediction {
	start := time.Now()
	if now.IsZero() {
		now = start
	}

	pred := Prediction{
		RulesRevision:     rulesRevision,
		DroppedByRule:     make(map[string]int64),
		CollapsedByRule:   make(map[string]int64),
		MutatedByRule:     make(map[string]int64),
		CollisionWarnings: []CollisionWarning{},
	}

	if cat == nil {
		pred.Metrics = make(map[uint32]MetricPrediction)
		if obs != nil {
			obs.ObservePredict(time.Since(start))
		}
		return pred
	}

	var steps []CompiledStep
	if compiled != nil {
		steps = compiled.steps
	}

	totalSeriesHint, _ := cat.IngestDPM(now)
	seenCap := 0
	if totalSeriesHint > 0 {
		seenCap = int(min(totalSeriesHint, maxPredictSeenPrealloc))
	}

	seen := acquireSeenTable(seenCap)
	defer releaseSeenTable(seen)

	var (
		memo           = newPassMemo(steps)
		ws             evalWorkspace
		hashSeed       = maphash.MakeSeed()
		hashBuf        = make([]byte, 0, 256)
		collisions     = make(map[string]*collisionAccum)
		droppedIntern  droppedSetInterner
		diffScratch    []string
		metricFlat     []metricAccum
		metricFlatIDs  []uint32
		metricOverflow map[uint32]*metricAccum
	)

	cat.VisitSeries(func(metricID uint32, metricName string, labels []pipeline.LabelPair, labelIDs []uint32) bool {
		pred.BeforeSeries++

		var acc *metricAccum
		if metricID < maxFlatMemoID {
			idx := int(metricID)
			if idx >= len(metricFlat) {
				newLen := min(max(len(metricFlat)*2, idx+1, 256), maxFlatMemoID)
				next := make([]metricAccum, newLen)
				copy(next, metricFlat)
				metricFlat = next
			}
			acc = &metricFlat[idx]
			if acc.pred.ActiveSeries == 0 {
				acc.pred.MetricID = metricID
				acc.pred.MetricName = metricName
				metricFlatIDs = append(metricFlatIDs, metricID)
			}
		} else {
			if metricOverflow == nil {
				metricOverflow = make(map[uint32]*metricAccum)
			}
			acc = metricOverflow[metricID]
			if acc == nil {
				acc = &metricAccum{
					pred: MetricPrediction{
						MetricID:   metricID,
						MetricName: metricName,
					},
				}
				metricOverflow[metricID] = acc
			}
		}
		mp := &acc.pred
		mp.ActiveSeries++

		outcome := ws.eval(labels, labelIDs, metricID, metricName, true, steps, memo)
		if !outcome.keep {
			pred.DroppedSeries++
			mp.DroppedSeries++
			if outcome.droppedStep != 0 {
				setStepBit(&acc.droppedSteps, int(outcome.droppedStep-1))
			}
			if outcome.droppedByRuleID != "" {
				pred.DroppedByRule[outcome.droppedByRuleID]++
			}
			if outcome.clearedMetricName {
				pred.ClearedNameWarnings++
				if pred.ClearedNameByRule == nil {
					pred.ClearedNameByRule = make(map[string]int64)
				}
				if outcome.droppedByRuleID != "" {
					pred.ClearedNameByRule[outcome.droppedByRuleID]++
				}
			}
			return true
		}

		mp.SurvivingPreCollapse++
		postMetric := ws.getLabel(MetricNameLabel)
		if postMetric == "" {
			postMetric = metricName
		}
		if postMetric != metricName {
			pred.RenamedSeries++
		}
		if outcome.mutated {
			for idx, step := range steps {
				if step.RuleID != "" && outcome.mutatedSteps[idx/64]&(uint64(1)<<(idx%64)) != 0 {
					pred.MutatedByRule[step.RuleID]++
				}
			}
			acc.mutatedSteps[0] |= outcome.mutatedSteps[0]
			acc.mutatedSteps[1] |= outcome.mutatedSteps[1]
			acc.mutatedSteps[2] |= outcome.mutatedSteps[2]
			acc.mutatedSteps[3] |= outcome.mutatedSteps[3]
		}

		var droppedSetID uint32
		if outcome.droppedFallback {
			diffScratch = diffDroppedLabels(labels, ws.work, diffScratch[:0])
			droppedSetID = droppedIntern.internSlice(diffScratch)
		} else if mask := outcome.droppedMask; mask != 0 {
			if mask&(mask-1) == 0 {
				droppedSetID = droppedIntern.internSingle(labels[bits.TrailingZeros64(mask)].Name)
			} else {
				diffScratch = diffScratch[:0]
				for m := mask; m != 0; m &= m - 1 {
					diffScratch = append(diffScratch, labels[bits.TrailingZeros64(m)].Name)
				}
				droppedSetID = droppedIntern.internSlice(diffScratch)
			}
		}

		var fp uint64
		fp, hashBuf = fingerprintWorkLabels(hashSeed, ws.work, hashBuf)
		if existing, collided := seen.lookupOrInsert(fp, seenSeriesEntry{
			lastMutatingStep: outcome.lastMutatingStep,
			droppedSetID:     droppedSetID,
		}); collided {
			pred.CollapsedSeries++

			// Attribute collapse to the colliding series' lastMutatingStep,
			// falling back to the existing entry's lastMutatingStep when the
			// colliding series was unmutated.
			attrStep := outcome.lastMutatingStep
			if attrStep == 0 {
				attrStep = existing.lastMutatingStep
			} else if existing.lastMutatingStep == 0 {
				// Backfill existing entry in place so a third unmutated series
				// also attributes consistently regardless of visit order.
				existing.lastMutatingStep = attrStep
			}
			if attrStep != 0 {
				stepIdx := int(attrStep - 1)
				setStepBit(&acc.collapsedSteps, stepIdx)
				if rid := steps[stepIdx].RuleID; rid != "" {
					pred.CollapsedByRule[rid]++
				}
			}

			cAcc := collisions[postMetric]
			if cAcc == nil {
				cAcc = &collisionAccum{
					metric:        postMetric,
					droppedLabels: make(map[string]struct{}),
				}
				collisions[postMetric] = cAcc
			}
			cAcc.seriesCount++
			for _, ln := range droppedIntern.get(existing.droppedSetID) {
				cAcc.droppedLabels[ln] = struct{}{}
			}
			for _, ln := range droppedIntern.get(droppedSetID) {
				cAcc.droppedLabels[ln] = struct{}{}
			}
		} else {
			pred.AfterSeries++
			mp.AfterSeries++
		}

		return true
	})

	pred.Metrics = make(map[uint32]MetricPrediction, len(metricFlatIDs)+len(metricOverflow))
	for _, id := range metricFlatIDs {
		acc := &metricFlat[id]
		acc.pred.RuleOutcome = classifyRuleOutcome(acc.pred.ActiveSeries, acc.pred.SurvivingPreCollapse, acc.pred.AfterSeries)
		acc.pred.AffectingRules = materialiseAffectingRules(steps, acc.droppedSteps, acc.collapsedSteps, acc.mutatedSteps)
		pred.Metrics[id] = acc.pred
	}
	for id, acc := range metricOverflow {
		acc.pred.RuleOutcome = classifyRuleOutcome(acc.pred.ActiveSeries, acc.pred.SurvivingPreCollapse, acc.pred.AfterSeries)
		acc.pred.AffectingRules = materialiseAffectingRules(steps, acc.droppedSteps, acc.collapsedSteps, acc.mutatedSteps)
		pred.Metrics[id] = acc.pred
	}

	if pred.BeforeSeries > 0 {
		pred.ReductionPercent = float64(pred.BeforeSeries-pred.AfterSeries) / float64(pred.BeforeSeries) * 100.0
	}

	pred.CollisionMetricCount = len(collisions)
	pred.CollisionWarnings = buildCollisionWarnings(collisions)
	recomputeDPM(&pred, cat, includedDPM, now)

	if obs != nil {
		obs.ObservePredict(time.Since(start))
	}
	return pred
}

type shardSeries struct {
	metricID   uint32
	metricName string
	labels     []pipeline.LabelPair
	labelIDs   []uint32
}

// shardedFakeCatalogue is a ShardedCatalogueReader over fixed shards.
// VisitSeries visits the shards in index order, as *catalogue.Catalogue does.
type shardedFakeCatalogue struct {
	shards  [][]shardSeries
	metrics []shardSeries // one entry per metric: ID and name
}

func (f *shardedFakeCatalogue) Generation() uint64 { return 1 }

func (f *shardedFakeCatalogue) IngestDPM(time.Time) (int64, *float64) {
	var n int64
	for _, sh := range f.shards {
		n += int64(len(sh))
	}
	dpm := float64(n) * 4
	return n, &dpm
}

func (f *shardedFakeCatalogue) VisitSeries(fn func(uint32, string, []pipeline.LabelPair, []uint32) bool) {
	for _, sh := range f.shards {
		for _, s := range sh {
			if !fn(s.metricID, s.metricName, s.labels, s.labelIDs) {
				return
			}
		}
	}
}

func (f *shardedFakeCatalogue) VisitMetrics(_ time.Time, fn func(uint32, string, pipeline.MetricType, int64, *float64) bool) {
	for _, m := range f.metrics {
		dpm := float64(m.metricID % 7)
		if !fn(m.metricID, m.metricName, pipeline.MetricTypeCounter, 0, &dpm) {
			return
		}
	}
}

func (f *shardedFakeCatalogue) NumShards() int { return len(f.shards) }

func (f *shardedFakeCatalogue) VisitShards(next func() (int, bool), fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool) {
	for {
		shard, ok := next()
		if !ok {
			return
		}
		for _, s := range f.shards[shard] {
			if !fn(shard, s.metricID, s.metricName, s.labels, s.labelIDs) {
				return
			}
		}
	}
}

// reversed returns the same catalogue with its shards in reverse order.
func (f *shardedFakeCatalogue) reversed() *shardedFakeCatalogue {
	out := &shardedFakeCatalogue{shards: slices.Clone(f.shards), metrics: f.metrics}
	slices.Reverse(out.shards)
	return out
}

var (
	randMetricIDs   = []uint32{1, 2, 3, 4, 5, 70_000} // 70,000 exercises the overflow accumulators
	randMetricNames = []string{"m0_total", "m1_total", "m2_total", "dbg_m3", "dbg_m4", "big_metric"}
	randLabelNames  = []string{"a", "b", "c", "d"}
	randLabelIDs    = map[string]uint32{"__name__": 1, "a": 2, "b": 3, "c": 4, "d": 5}
	randLabelValues = []string{"x", "y", "z"}
)

// randomShardedCatalogue builds up to maxSeries distinct series over a small
// metric and label-value space, so rules collapse series often, and spreads
// them over 16 shards at random, so collapses happen inside and across shards.
func randomShardedCatalogue(rng *rand.Rand, maxSeries int) *shardedFakeCatalogue {
	f := &shardedFakeCatalogue{shards: make([][]shardSeries, 16)}
	for i, id := range randMetricIDs {
		f.metrics = append(f.metrics, shardSeries{metricID: id, metricName: randMetricNames[i]})
	}
	seen := make(map[string]bool)
	n := rng.IntN(maxSeries + 1)
	for range n {
		mi := rng.IntN(len(randMetricIDs))
		name := randMetricNames[mi]
		labels := []pipeline.LabelPair{{Name: "__name__", Value: name}}
		for _, ln := range randLabelNames {
			if rng.IntN(4) != 0 {
				labels = append(labels, pipeline.LabelPair{Name: ln, Value: randLabelValues[rng.IntN(len(randLabelValues))]})
			}
		}
		var key strings.Builder
		for _, lp := range labels {
			key.WriteString(lp.Name + "=" + lp.Value + ";")
		}
		if seen[key.String()] {
			continue
		}
		seen[key.String()] = true
		ids := make([]uint32, len(labels))
		for i, lp := range labels {
			ids[i] = randLabelIDs[lp.Name]
		}
		shard := rng.IntN(16)
		f.shards[shard] = append(f.shards[shard], shardSeries{metricID: randMetricIDs[mi], metricName: name, labels: labels, labelIDs: ids})
	}
	return f
}

func randRulePtr(s string) *string { return &s }

// randomRuleSet picks rules from templates that drop, collapse, rename
// (merging metrics), and clear __name__, each enabled at random.
func randomRuleSet(rng *rand.Rand) RuleSet {
	templates := []Rule{
		{Kind: KindDropLabel, Regex: "a"},
		{Kind: KindDropLabel, Regex: "b|d"},
		{Kind: KindDropMetricLabel, Metric: "m1_total", MatchType: MatchExact, Label: "c"},
		{Kind: KindKeepLabels, Regex: "__name__|a|c"},
		{Kind: KindReplace, SourceLabels: []string{"a"}, Regex: "x|y", TargetLabel: "a", Replacement: randRulePtr("q")},
		{Kind: KindReplace, SourceLabels: []string{"__name__"}, Regex: "m[12]_total", TargetLabel: "__name__", Replacement: randRulePtr("merged_total")},
		{Kind: KindReplace, SourceLabels: []string{"c"}, Regex: "z(.*)", TargetLabel: "__name__", Replacement: randRulePtr("$1")},
		{Kind: KindReplace, SourceLabels: []string{"b", "d"}, Regex: "(.*);(.*)", TargetLabel: "bd", Replacement: randRulePtr("$1$2")},
		{Kind: KindDropSeries, Label: "c", Regex: "y"},
		{Kind: KindKeepSeries, Label: "d", Regex: "x|z|"},
		{Kind: KindDropMetric, Metric: "dbg_", MatchType: MatchPrefix},
		{Kind: KindKeepMetrics, Metrics: []string{"m0_total", "m1_total", "m2_total", "big_metric", "dbg_m4"}},
	}
	rs := RuleSet{SchemaVersion: SchemaVersion}
	count := 1 + rng.IntN(6)
	for i := range count {
		r := templates[rng.IntN(len(templates))]
		r.ID = fmt.Sprintf("r%d", i)
		r.Enabled = rng.IntN(5) != 0
		if r.Kind == KindKeepMetrics && slices.ContainsFunc(rs.Rules, func(x Rule) bool { return x.Kind == KindKeepMetrics }) {
			continue
		}
		rs.Rules = append(rs.Rules, r)
	}
	rng.Shuffle(len(rs.Rules), func(i, j int) { rs.Rules[i], rs.Rules[j] = rs.Rules[j], rs.Rules[i] })
	return rs
}

// TestPredictParallelEqualsSerialRandomised checks that the two-phase pass,
// with shards evaluated on several workers and folded in shard order, gives
// exactly the serial pass's Prediction on randomised catalogues and rule sets
// with collapses inside and across shards. The corpus is also checked to be
// sensitive to visit order (the serial pass over the shards in reverse order
// differs on some cases), so a fold in any other order than shard order fails.
func TestPredictParallelEqualsSerialRandomised(t *testing.T) {
	prev := runtime.GOMAXPROCS(config.PredictMaxWorkers)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	rng := rand.New(rand.NewPCG(117, 4))
	const cases = 400
	var compiledCases, orderSensitive, collapsedCases, crossShardCollapses int
	for c := range cases {
		cat := randomShardedCatalogue(rng, 300)
		rs := randomRuleSet(rng)
		compiled, err := Compile(rs)
		if err != nil {
			continue
		}
		compiledCases++

		want := predictSerialReference(cat, compiled, 7, 2.0, now, nil)
		got := PredictCompiled(cat, compiled, 7, 2.0, now, nil)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("case %d: parallel prediction differs from serial\nrules: %+v\ngot:  %+v\nwant: %+v", c, rs.Rules, got, want)
		}

		if want.CollapsedSeries > 0 {
			collapsedCases++
			if collapsesAcrossShards(cat, compiled) {
				crossShardCollapses++
			}
		}
		if rev := predictSerialReference(cat.reversed(), compiled, 7, 2.0, now, nil); !reflect.DeepEqual(rev, want) {
			orderSensitive++
		}
	}
	t.Logf("cases=%d compiled=%d collapsed=%d cross-shard=%d order-sensitive=%d", cases, compiledCases, collapsedCases, crossShardCollapses, orderSensitive)
	if compiledCases < cases/2 || collapsedCases < compiledCases/4 || crossShardCollapses == 0 || orderSensitive == 0 {
		t.Fatalf("corpus too weak: compiled=%d collapsed=%d cross-shard=%d order-sensitive=%d", compiledCases, collapsedCases, crossShardCollapses, orderSensitive)
	}
}

// collapsesAcrossShards reports whether two surviving series from different
// shards share a post-rule label set.
func collapsesAcrossShards(cat *shardedFakeCatalogue, compiled *CompiledRuleSet) bool {
	firstShard := make(map[string]int)
	ev := compiled.NewEvalWorkspace()
	for shard, sh := range cat.shards {
		for _, s := range sh {
			out, keep, _ := ev.EvalLabels(s.labels)
			if !keep {
				continue
			}
			var key strings.Builder
			for _, lp := range out {
				key.WriteString(lp.Name + "=" + lp.Value + ";")
			}
			if first, ok := firstShard[key.String()]; ok && first != shard {
				return true
			} else if !ok {
				firstShard[key.String()] = shard
			}
		}
	}
	return false
}

// TestPredictParallelEqualsSerialOnCatalogue checks the same equivalence on a
// real catalogue, whose shards come from label hashing, and that the serial
// pass over VisitSeries and the parallel pass over VisitShards see the same
// series.
func TestPredictParallelEqualsSerialOnCatalogue(t *testing.T) {
	prev := runtime.GOMAXPROCS(config.PredictMaxWorkers)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	rng := rand.New(rand.NewPCG(117, 5))
	for c := range 20 {
		cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: 10_000})
		src := randomShardedCatalogue(rng, 600)
		var series []pipeline.SeriesRecord
		for _, sh := range src.shards {
			for _, s := range sh {
				series = append(series, pipeline.SeriesRecord{Labels: s.labels, SampleCount: 1, HasNonStale: true})
			}
		}
		if len(series) > 0 {
			batch := pipeline.EvaluatedBatch{Input: &pipeline.Batch{Protocol: pipeline.ProtocolPRW2, ReceivedAt: now, Series: series}}
			if _, err := cat.Record(context.Background(), batch, pipeline.ForwardResult{Accepted: true}); err != nil {
				t.Fatalf("case %d: Record: %v", c, err)
			}
		}

		for r := range 5 {
			compiled, err := Compile(randomRuleSet(rng))
			if err != nil {
				continue
			}
			want := predictSerialReference(cat, compiled, 3, 1.0, now, nil)
			got := PredictCompiled(cat, compiled, 3, 1.0, now, selfobs.NopObserver{})
			if want.BeforeSeries != int64(len(series)) {
				t.Fatalf("case %d/%d: serial BeforeSeries = %d, want %d", c, r, want.BeforeSeries, len(series))
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("case %d/%d: parallel prediction differs from serial\ngot:  %+v\nwant: %+v", c, r, got, want)
			}
		}
		cat.Close()
	}
}

func TestPredictParallelEqualsSerialDraftMetadata(t *testing.T) {
	fixture := func(id uint32, name string) shardSeries {
		return shardSeries{metricID: id, metricName: name, labels: []pipeline.LabelPair{{Name: "__name__", Value: name}}}
	}
	a, b := fixture(1, "a_total"), fixture(2, "b_total")
	cat := &shardedFakeCatalogue{shards: [][]shardSeries{{a}, {b}}, metrics: []shardSeries{a, b}}
	compiled, err := Compile(RuleSet{SchemaVersion: SchemaVersion, Rules: []Rule{{
		ID: "rename", Kind: KindReplace, Enabled: true, SourceLabels: []string{"__name__"},
		Regex: "a_total", TargetLabel: "__name__", Replacement: new("b_total"),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	want := predictSerialReference(cat, compiled, 1, 1, now, nil)
	if want.CollisionMetricCount != 1 || want.RenamedSeries != 1 {
		t.Fatalf("serial draft metadata: collision metrics = %d, renamed series = %d; want 1 each", want.CollisionMetricCount, want.RenamedSeries)
	}
	if got := PredictCompiled(cat, compiled, 1, 1, now, nil); !reflect.DeepEqual(got, want) {
		t.Fatalf("draft prediction differs from serial\ngot:  %+v\nwant: %+v", got, want)
	}
}

// closingShardedCatalogue is a shardedFakeCatalogue whose VisitShards stops
// after visiting one shard per call, as *catalogue.Catalogue does when it is
// closed mid-visit, so the remaining shards are never handed out.
type closingShardedCatalogue struct {
	*shardedFakeCatalogue
}

func (f closingShardedCatalogue) VisitShards(next func() (int, bool), fn func(int, uint32, string, []pipeline.LabelPair, []uint32) bool) {
	shard, ok := next()
	if !ok {
		return
	}
	for _, s := range f.shards[shard] {
		if !fn(shard, s.metricID, s.metricName, s.labels, s.labelIDs) {
			return
		}
	}
}

// TestPredictReturnsWhenVisitEndsEarly checks that a pass whose visit ends
// before every shard was handed out (the catalogue closed mid-pass) still
// returns, folding the shards that were visited: the fold must not wait for
// a shard no worker took.
func TestPredictReturnsWhenVisitEndsEarly(t *testing.T) {
	prev := runtime.GOMAXPROCS(config.PredictMaxWorkers)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	src := randomShardedCatalogue(rand.New(rand.NewPCG(110, 1)), 300)
	compiled, err := Compile(RuleSet{SchemaVersion: SchemaVersion})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	done := make(chan Prediction, 1)
	go func() { done <- PredictCompiled(closingShardedCatalogue{src}, compiled, 1, 1.0, now, nil) }()
	select {
	case pred := <-done:
		// Each of the PredictMaxWorkers workers visits one shard and stops.
		var want int64
		for _, sh := range src.shards[:config.PredictMaxWorkers] {
			want += int64(len(sh))
		}
		if pred.BeforeSeries != want {
			t.Fatalf("BeforeSeries = %d, want %d (the shards visited before the visit ended)", pred.BeforeSeries, want)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("PredictCompiled did not return after the visit ended early")
	}
}
