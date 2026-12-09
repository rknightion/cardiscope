// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

func compileTestRules(t *testing.T, rs RuleSet) *CompiledRuleSet {
	t.Helper()
	compiled, err := Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	return compiled
}

func testStrPtr(s string) *string { return &s }

func TestVerdictBudgetChargeAndClampBoundaries(t *testing.T) {
	t.Parallel()

	t.Run("non-positive charge is a no-op even when over budget or pool empty", func(t *testing.T) {
		t.Parallel()
		pool := limit.NewBytePool(10)
		budget := verdictBudget{
			pool:          pool,
			maxBatchBytes: 10,
			estBytes:      20,
		}
		if err := budget.charge(0); err != nil {
			t.Fatalf("charge(0) = %v, want nil", err)
		}
		if err := budget.charge(-16); err != nil {
			t.Fatalf("charge(-16) = %v, want nil", err)
		}
		if budget.estBytes != 20 || pool.GlobalUsed() != 0 {
			t.Fatalf("estBytes=%d GlobalUsed=%d, want 20 and 0", budget.estBytes, pool.GlobalUsed())
		}
	})

	t.Run("maxBatchBytes zero disables batch cap and exact boundary passes", func(t *testing.T) {
		t.Parallel()
		pool := limit.NewBytePool(verdictPoolChunkBytes * 2)
		unlimited := verdictBudget{pool: pool, maxBatchBytes: 0}
		if err := unlimited.charge(128); err != nil {
			t.Fatalf("unlimited charge(128) = %v, want nil", err)
		}
		if got := pool.GlobalUsed(); got != verdictPoolChunkBytes {
			t.Fatalf("GlobalUsed = %d, want chunk %d", got, verdictPoolChunkBytes)
		}
		unlimited.releaseAll()

		capped := verdictBudget{pool: pool, maxBatchBytes: 100}
		if err := capped.charge(100); err != nil {
			t.Fatalf("exact boundary charge(100) = %v, want nil", err)
		}
		if err := capped.charge(1); !errors.Is(err, ErrEnforceLimitExceeded) {
			t.Fatalf("charge(1) past cap = %v, want ErrEnforceLimitExceeded", err)
		}
		capped.releaseAll()
		if pool.GlobalUsed() != 0 {
			t.Fatalf("GlobalUsed after releaseAll = %d, want 0", pool.GlobalUsed())
		}
	})

	t.Run("estBytes equal to reserved does not reserve another chunk", func(t *testing.T) {
		t.Parallel()
		pool := limit.NewBytePool(verdictPoolChunkBytes * 4)
		budget := verdictBudget{
			pool:          pool,
			maxBatchBytes: verdictPoolChunkBytes * 4,
		}
		if err := budget.charge(1000); err != nil {
			t.Fatalf("first charge(1000) = %v", err)
		}
		if got := pool.GlobalUsed(); got != verdictPoolChunkBytes {
			t.Fatalf("GlobalUsed after first charge = %d, want %d", got, verdictPoolChunkBytes)
		}
		if err := budget.charge(verdictPoolChunkBytes - 1000); err != nil {
			t.Fatalf("second charge to exact reserved = %v", err)
		}
		if got := pool.GlobalUsed(); got != verdictPoolChunkBytes {
			t.Fatalf("GlobalUsed after exact reserved charge = %d, want %d (no extra chunk)", got, verdictPoolChunkBytes)
		}
		budget.releaseAll()
	})

	t.Run("chunk reservation clamps to maxBatchBytes headroom", func(t *testing.T) {
		t.Parallel()
		const batchCap = verdictPoolChunkBytes + (16 << 10)
		pool := limit.NewBytePool(verdictPoolChunkBytes * 2)
		budget := verdictBudget{
			pool:          pool,
			maxBatchBytes: batchCap,
		}
		if err := budget.charge(1000); err != nil {
			t.Fatalf("first charge = %v", err)
		}
		// Advance estBytes just past the first chunk; reserved+64KiB > batchCap,
		// so want must clamp to batchCap - reserved (16 KiB).
		if err := budget.charge(verdictPoolChunkBytes); err != nil {
			t.Fatalf("second charge = %v", err)
		}
		if got := pool.GlobalUsed(); got != batchCap {
			t.Fatalf("GlobalUsed = %d, want clamped batchCap %d", got, batchCap)
		}
		budget.releaseAll()
	})

	t.Run("tight pool falls back to exact delta when chunk exceeds headroom", func(t *testing.T) {
		t.Parallel()
		const poolCap = verdictPoolChunkBytes + (36 << 10)
		pool := limit.NewBytePool(poolCap)
		budget := verdictBudget{pool: pool}

		if err := budget.charge(verdictPoolChunkBytes); err != nil {
			t.Fatalf("first chunk charge = %v", err)
		}
		// Remaining headroom is 36 KiB < 64 KiB chunk, so chunk TryAcquire fails
		// and fallback must compute needed = estBytes - reserved (10 KiB), not +.
		if err := budget.charge(10 << 10); err != nil {
			t.Fatalf("tight fallback charge = %v", err)
		}
		if got := pool.GlobalUsed(); got != verdictPoolChunkBytes+(10<<10) {
			t.Fatalf("GlobalUsed = %d, want %d", got, verdictPoolChunkBytes+(10<<10))
		}
		budget.releaseAll()
	})

	t.Run("single small charge succeeds when pool is smaller than chunk", func(t *testing.T) {
		t.Parallel()
		pool := limit.NewBytePool(4 << 10)
		budget := verdictBudget{pool: pool, maxBatchBytes: 64 << 10}
		if err := budget.charge(1024); err != nil {
			t.Fatalf("small charge on sub-chunk pool = %v", err)
		}
		if got := pool.GlobalUsed(); got != 1024 {
			t.Fatalf("GlobalUsed = %d, want 1024", got)
		}
		if err := budget.charge(4 << 10); !errors.Is(err, ErrVerdictPoolExhausted) || !errors.Is(err, limit.ErrPoolExhausted) {
			t.Fatalf("over-pool charge = %v, want ErrVerdictPoolExhausted wrapping ErrPoolExhausted", err)
		}
		budget.releaseAll()
	})
}

func TestEvaluatorModeAndBudgetBoundaries(t *testing.T) {
	t.Parallel()

	replaceCompiled := compileTestRules(t, RuleSet{
		SchemaVersion: SchemaVersion,
		Rules: []Rule{
			{
				ID: "tag", Kind: KindReplace, Enabled: true,
				SourceLabels: []string{"env"}, Regex: "dev", TargetLabel: "env", Replacement: testStrPtr("prod"),
			},
		},
	})
	dropAllCompiled := compileTestRules(t, RuleSet{
		SchemaVersion: SchemaVersion,
		Rules: []Rule{
			{ID: "drop_all", Kind: KindDropMetric, Enabled: true, Metric: "m", MatchType: MatchExact},
		},
	})

	t.Run("nil Evaluator and zero-step or empty-batch pass-throughs", func(t *testing.T) {
		t.Parallel()
		batch := &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series: []pipeline.SeriesRecord{{
				Labels: []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "env", Value: "dev"}},
			}},
		}

		var nilEval *Evaluator
		gotNil, err := nilEval.Evaluate(context.Background(), pipeline.ModeEnforce, batch)
		if err != nil || gotNil.Verdicts != nil || gotNil.Stats.InputSeries != 1 {
			t.Fatalf("nil Evaluator.Evaluate = (%+v, %v), want pass-through", gotNil, err)
		}

		pool := limit.NewBytePool(verdictPoolChunkBytes)
		emptyEval := NewEvaluatorWithPool(func() *CompiledRuleSet { return replaceCompiled }, pool)
		gotEmpty, err := emptyEval.Evaluate(context.Background(), pipeline.ModeEnforce, &pipeline.Batch{Protocol: pipeline.ProtocolPRW2})
		if err != nil || gotEmpty.Verdicts != nil || gotEmpty.Stats.InputSeries != 0 || pool.GlobalUsed() != 0 {
			t.Fatalf("empty batch Evaluate = (%+v, %v, used=%d), want zero pass-through", gotEmpty, err, pool.GlobalUsed())
		}

		disabledCompiled := compileTestRules(t, RuleSet{
			SchemaVersion: SchemaVersion,
			Rules: []Rule{
				{ID: "off", Kind: KindDropMetric, Enabled: false, Metric: "m", MatchType: MatchExact},
			},
		})
		zeroStepEval := NewEvaluatorWithPool(func() *CompiledRuleSet { return disabledCompiled }, pool)
		gotDisabled, err := zeroStepEval.Evaluate(context.Background(), pipeline.ModeEnforce, batch)
		if err != nil || gotDisabled.Verdicts != nil || gotDisabled.Stats.InputSeries != 1 || pool.GlobalUsed() != 0 {
			t.Fatalf("zero-step Evaluate = (%+v, %v, used=%d), want zero pass-through", gotDisabled, err, pool.GlobalUsed())
		}

		// Nil context on ModeEnforce succeeds and unmutated surviving batch releases pool immediately.
		unmutatedBatch := &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series: []pipeline.SeriesRecord{{
				Labels: []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "env", Value: "keep"}},
			}},
		}
		//nolint:staticcheck // intentionally exercising nil ctx defensive path in Evaluate
		gotUnmutated, err := emptyEval.Evaluate(nil, pipeline.ModeEnforce, unmutatedBatch)
		if err != nil || gotUnmutated.Verdicts != nil || pool.GlobalUsed() != 0 {
			t.Fatalf("unmutated nil-ctx Evaluate = (%+v, %v, used=%d), want pass-through and 0 pool used", gotUnmutated, err, pool.GlobalUsed())
		}
	})

	t.Run("shrinkToActual releases unused chunk bytes before ReleaseVerdicts", func(t *testing.T) {
		t.Parallel()
		pool := limit.NewBytePool(verdictPoolChunkBytes * 2)
		eval := NewEvaluatorWithPool(func() *CompiledRuleSet { return replaceCompiled }, pool)
		batch := &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series: []pipeline.SeriesRecord{{
				Labels: []pipeline.LabelPair{{Name: "__name__", Value: "m"}, {Name: "env", Value: "dev"}},
			}},
		}

		eb, err := eval.Evaluate(context.Background(), pipeline.ModeEnforce, batch)
		if err != nil {
			t.Fatalf("Evaluate: %v", err)
		}
		usedBeforeRelease := pool.GlobalUsed()
		if usedBeforeRelease <= 0 || usedBeforeRelease >= verdictPoolChunkBytes {
			t.Fatalf("GlobalUsed before ReleaseVerdicts = %d, want in (0, %d)", usedBeforeRelease, verdictPoolChunkBytes)
		}
		eb.ReleaseVerdicts()
		eb.ReleaseVerdicts() // idempotent
		if pool.GlobalUsed() != 0 {
			t.Fatalf("GlobalUsed after ReleaseVerdicts = %d, want 0", pool.GlobalUsed())
		}
	})

	t.Run("series verdict slice cost uses multiplication not division", func(t *testing.T) {
		t.Parallel()
		// 40 dropped series -> 40 * estBytesPerSeriesVerdict > 1000 bytes,
		// whereas 40 / estBytesPerSeriesVerdict <= 1000.
		pool := limit.NewBytePool(1000)
		eval := NewEvaluatorWithPool(func() *CompiledRuleSet { return dropAllCompiled }, pool)
		series := make([]pipeline.SeriesRecord, 40)
		for i := range series {
			series[i] = pipeline.SeriesRecord{
				Labels: []pipeline.LabelPair{{Name: "__name__", Value: "m"}},
			}
		}
		_, err := eval.Evaluate(context.Background(), pipeline.ModeEnforce, &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series:   series,
		})
		if !errors.Is(err, ErrVerdictPoolExhausted) {
			t.Fatalf("Evaluate error = %v, want ErrVerdictPoolExhausted", err)
		}
		if pool.GlobalUsed() != 0 {
			t.Fatalf("GlobalUsed leaked %d bytes on error", pool.GlobalUsed())
		}
	})

	t.Run("outCost label pair slice cost uses multiplication not division", func(t *testing.T) {
		t.Parallel()
		// 100 short labels -> ~400 bytes of strings + 100 * estBytesPerLabelPair (~3200 bytes) > 1000,
		// whereas 100 / estBytesPerLabelPair + 400 < 1000.
		pool := limit.NewBytePool(1000)
		eval := NewEvaluatorWithPool(func() *CompiledRuleSet { return replaceCompiled }, pool)
		labels := make([]pipeline.LabelPair, 0, 100)
		labels = append(labels,
			pipeline.LabelPair{Name: "__name__", Value: "m"},
			pipeline.LabelPair{Name: "env", Value: "dev"},
		)
		for i := range 98 {
			labels = append(labels, pipeline.LabelPair{Name: fmt.Sprintf("k%02d", i), Value: "v"})
		}
		_, err := eval.Evaluate(context.Background(), pipeline.ModeEnforce, &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series:   []pipeline.SeriesRecord{{Labels: labels}},
		})
		if !errors.Is(err, ErrVerdictPoolExhausted) {
			t.Fatalf("Evaluate error = %v, want ErrVerdictPoolExhausted", err)
		}
		if pool.GlobalUsed() != 0 {
			t.Fatalf("GlobalUsed leaked %d bytes on error", pool.GlobalUsed())
		}
	})

	t.Run("Evaluator custom maxBatchBytes and zero fallback to config.MaxBatchBytes", func(t *testing.T) {
		t.Parallel()
		smallBatch := &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series: []pipeline.SeriesRecord{{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "m"},
					{Name: "env", Value: "dev"},
					{Name: "pad", Value: strings.Repeat("p", 300)},
				},
			}},
		}
		tightEval := &Evaluator{
			source:        func() *CompiledRuleSet { return replaceCompiled },
			maxBatchBytes: 200,
		}
		if _, err := tightEval.Evaluate(context.Background(), pipeline.ModeEnforce, smallBatch); !errors.Is(err, ErrEnforceLimitExceeded) {
			t.Fatalf("tight custom maxBatchBytes Evaluate = %v, want ErrEnforceLimitExceeded", err)
		}

		// Zero maxBatchBytes on Evaluator falls back to config.MaxBatchBytes (32 MiB),
		// rejecting batches whose expanded verdicts exceed 32 MiB while sharing backing string storage.
		bigVal := strings.Repeat("b", config.MaxLabelValueBytes)
		bigLabels := make([]pipeline.LabelPair, 0, 102)
		bigLabels = append(bigLabels,
			pipeline.LabelPair{Name: "__name__", Value: "m"},
			pipeline.LabelPair{Name: "env", Value: "dev"},
		)
		for i := range 100 {
			bigLabels = append(bigLabels, pipeline.LabelPair{
				Name:  fmt.Sprintf("k%03d", i),
				Value: bigVal,
			})
		}
		// Each mutated series costs > 400 KiB; 90 series > 36 MiB > 32 MiB config.MaxBatchBytes.
		bigSeries := make([]pipeline.SeriesRecord, 90)
		for i := range bigSeries {
			bigSeries[i] = pipeline.SeriesRecord{Labels: bigLabels}
		}
		defaultEval := &Evaluator{
			source:        func() *CompiledRuleSet { return replaceCompiled },
			maxBatchBytes: 0,
		}
		if _, err := defaultEval.Evaluate(context.Background(), pipeline.ModeEnforce, &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series:   bigSeries,
		}); !errors.Is(err, ErrEnforceLimitExceeded) {
			t.Fatalf("zero maxBatchBytes Evaluate over 32 MiB = %v, want ErrEnforceLimitExceeded", err)
		}
	})
}

func TestEvaluatorExactLabelLimitBoundaries(t *testing.T) {
	t.Parallel()

	t.Run("exact MaxLabelsPerSeries succeeds", func(t *testing.T) {
		t.Parallel()
		compiled := compileTestRules(t, RuleSet{
			SchemaVersion: SchemaVersion,
			Rules: []Rule{
				{
					ID: "add_one", Kind: KindReplace, Enabled: true,
					SourceLabels: []string{"__name__"}, Regex: "(.+)", TargetLabel: "added",
					Replacement: testStrPtr("v"),
				},
			},
		})
		eval := NewEvaluator(func() *CompiledRuleSet { return compiled })

		labels := make([]pipeline.LabelPair, 0, config.MaxLabelsPerSeries-1)
		labels = append(labels, pipeline.LabelPair{Name: "__name__", Value: "m"})
		for i := 1; i < config.MaxLabelsPerSeries-1; i++ {
			labels = append(labels, pipeline.LabelPair{Name: fmt.Sprintf("k%03d", i), Value: "v"})
		}

		eb, err := eval.Evaluate(context.Background(), pipeline.ModeEnforce, &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series:   []pipeline.SeriesRecord{{Labels: labels}},
		})
		if err != nil {
			t.Fatalf("Evaluate at exact MaxLabelsPerSeries = %v, want nil", err)
		}
		if !eb.Verdicts[0].Mutated || len(eb.Verdicts[0].OutLabels) != config.MaxLabelsPerSeries {
			t.Fatalf("verdict = %+v (len=%d), want Mutated with len %d", eb.Verdicts[0], len(eb.Verdicts[0].OutLabels), config.MaxLabelsPerSeries)
		}
	})

	t.Run("exact MaxLabelNameBytes and MaxLabelValueBytes succeed", func(t *testing.T) {
		t.Parallel()
		compiled := compileTestRules(t, RuleSet{
			SchemaVersion: SchemaVersion,
			Rules: []Rule{
				{
					ID: "exact_val", Kind: KindReplace, Enabled: true,
					SourceLabels: []string{"seed"}, Regex: "(.+)", TargetLabel: "exact_val_lbl",
					Replacement: testStrPtr("$1$1$1$1"),
				},
			},
		})
		eval := NewEvaluator(func() *CompiledRuleSet { return compiled })

		exactName := strings.Repeat("n", config.MaxLabelNameBytes)
		exactSeed := strings.Repeat("v", config.MaxLabelValueBytes/4)
		eb, err := eval.Evaluate(context.Background(), pipeline.ModeEnforce, &pipeline.Batch{
			Protocol: pipeline.ProtocolPRW2,
			Series: []pipeline.SeriesRecord{{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "m"},
					{Name: exactName, Value: "ok"},
					{Name: "seed", Value: exactSeed},
				},
			}},
		})
		if err != nil {
			t.Fatalf("Evaluate at exact label name/value byte limits = %v, want nil", err)
		}
		if !eb.Verdicts[0].Mutated {
			t.Fatalf("expected Mutated verdict, got %+v", eb.Verdicts[0])
		}
		idx := slices.IndexFunc(eb.Verdicts[0].OutLabels, func(lp pipeline.LabelPair) bool {
			return lp.Name == "exact_val_lbl"
		})
		if idx < 0 || len(eb.Verdicts[0].OutLabels[idx].Value) != config.MaxLabelValueBytes {
			t.Fatalf("expanded value len = %v, want %d", idx, config.MaxLabelValueBytes)
		}
	})

	t.Run("releaseEnforceWorkspace handles nil safely", func(t *testing.T) {
		t.Parallel()
		releaseEnforceWorkspace(nil)
	})
}
