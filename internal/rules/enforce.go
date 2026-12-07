// SPDX-License-Identifier: Apache-2.0

package rules

import (
	"context"
	"fmt"
	"sync"
	"unsafe"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// Compile-time check that Evaluator satisfies Stage 3 pipeline.Evaluator.
var _ pipeline.Evaluator = (*Evaluator)(nil)

// Sentinel errors returned by Stage 3 ModeEnforce evaluation. They alias the
// canonical internal/pipeline sentinels so callers may match either package.
var (
	// ErrEnforceLimitExceeded reports that Stage 3 in-flight rule enforcement
	// exceeded MaxLabelsPerSeries, MaxLabelNameBytes, MaxLabelValueBytes, or
	// per-batch MaxBatchBytes verdict heap bounds.
	ErrEnforceLimitExceeded = pipeline.ErrEnforceLimitExceeded

	// ErrVerdictPoolExhausted reports that the process-wide Stage 3 verdict
	// memory pool could not admit additional expanded verdict bytes.
	ErrVerdictPoolExhausted = pipeline.ErrVerdictPoolExhausted
)

const (
	estBytesPerSeriesVerdict = int64(unsafe.Sizeof(pipeline.SeriesVerdict{}))
	estBytesPerLabelPair     = int64(unsafe.Sizeof(pipeline.LabelPair{}))

	verdictPoolChunkBytes   int64 = 64 << 10
	maxPooledWorkCap              = 256
	maxPooledScratchBufCaps       = 16 << 10
)

var enforceWorkspacePool = sync.Pool{
	New: func() any {
		return &evalWorkspace{enforceLimits: true}
	},
}

// RuleSource snapshots the current compiled rule set for a single batch
// evaluation so concurrent rule edits never split a batch across revisions.
type RuleSource func() *CompiledRuleSet

// Evaluator implements pipeline.Evaluator for Stage 3 in-flight rule
// enforcement (ModeEnforce) using pooled scratch workspaces and bounded
// per-batch and process-wide verdict memory budgets.
type Evaluator struct {
	source        RuleSource
	verdictPool   *limit.BytePool
	maxBatchBytes int64
}

// NewEvaluator constructs a Stage 3 Evaluator backed by source with default
// per-batch bounds (config.MaxBatchBytes) and no process-wide verdict pool.
func NewEvaluator(source RuleSource) *Evaluator {
	return NewEvaluatorWithPool(source, nil)
}

// NewEvaluatorWithPool constructs a Stage 3 Evaluator backed by source and
// bounded by the process-wide verdictPool (when non-nil) in addition to the
// per-batch MaxBatchBytes limit.
func NewEvaluatorWithPool(source RuleSource, verdictPool *limit.BytePool) *Evaluator {
	return &Evaluator{
		source:        source,
		verdictPool:   verdictPool,
		maxBatchBytes: config.MaxBatchBytes,
	}
}

// verdictPoolKey is the one ForwardVerdictPool key the workspace charges.
// limit.BytePool keeps a per-key sub-cap until #117-B; it equals the global
// cap meanwhile.
const verdictPoolKey = ""

type verdictBudget struct {
	pool          *limit.BytePool
	sessionID     string
	maxBatchBytes int64
	estBytes      int64
	reserved      int64
}

func (b *verdictBudget) charge(n int64) error {
	if n <= 0 {
		return nil
	}
	b.estBytes += n
	if b.maxBatchBytes > 0 && b.estBytes > b.maxBatchBytes {
		return ErrEnforceLimitExceeded
	}
	if b.pool == nil || b.estBytes <= b.reserved {
		return nil
	}

	needed := b.estBytes - b.reserved
	// Reserve in 64 KiB chunks when headroom allows to minimise lock traffic,
	// falling back to the exact delta so tight pool limits never false-reject.
	want := max(needed, verdictPoolChunkBytes)
	if b.maxBatchBytes > 0 && b.reserved+want > b.maxBatchBytes {
		want = b.maxBatchBytes - b.reserved
		if want < needed {
			want = needed
		}
	}
	if err := b.pool.TryAcquire(b.sessionID, want); err == nil {
		b.reserved += want
		return nil
	}
	if want != needed {
		if err := b.pool.TryAcquire(b.sessionID, needed); err == nil {
			b.reserved += needed
			return nil
		} else {
			return fmt.Errorf("%w: %w", ErrVerdictPoolExhausted, err)
		}
	}
	return fmt.Errorf("%w: %w", ErrVerdictPoolExhausted, limit.ErrPoolExhausted)
}

func (b *verdictBudget) shrinkToActual() {
	if b.pool == nil {
		return
	}
	if b.reserved > b.estBytes {
		b.pool.ReleasePartial(b.sessionID, b.reserved-b.estBytes)
		b.reserved = b.estBytes
	}
}

func (b *verdictBudget) releaseAll() {
	if b.pool == nil || b.reserved <= 0 {
		return
	}
	b.pool.Release(b.sessionID, b.reserved)
	b.reserved = 0
}

// Evaluate applies the snapshotted CompiledRuleSet to batch in ModeEnforce,
// producing non-destructive per-series verdicts without mutating batch.
// In ModePredictOnly, or when the snapshot has zero steps, Evaluate returns
// a zero-allocation pass-through envelope with Verdicts == nil.
func (e *Evaluator) Evaluate(
	ctx context.Context,
	mode pipeline.EvalMode,
	batch *pipeline.Batch,
) (pipeline.EvaluatedBatch, error) {
	if batch == nil {
		return pipeline.EvaluatedBatch{}, nil
	}
	seriesCount := len(batch.Series)
	if mode == pipeline.ModePredictOnly || seriesCount == 0 {
		return pipeline.EvaluatedBatch{
			Input: batch,
			Stats: pipeline.EvalStats{InputSeries: seriesCount},
		}, nil
	}

	var compiled *CompiledRuleSet
	if e != nil && e.source != nil {
		compiled = e.source()
	}
	if compiled == nil || compiled.StepCount() == 0 {
		return pipeline.EvaluatedBatch{
			Input: batch,
			Stats: pipeline.EvalStats{InputSeries: seriesCount},
		}, nil
	}

	maxBatch := int64(config.MaxBatchBytes)
	if e != nil && e.maxBatchBytes > 0 {
		maxBatch = e.maxBatchBytes
	}
	var pool *limit.BytePool
	if e != nil {
		pool = e.verdictPool
	}

	budget := verdictBudget{
		pool:          pool,
		sessionID:     verdictPoolKey,
		maxBatchBytes: maxBatch,
	}
	committed := false
	defer func() {
		if !committed {
			budget.releaseAll()
		}
	}()

	// Charge the []SeriesVerdict backing slice up front before allocating it.
	if err := budget.charge(int64(seriesCount) * estBytesPerSeriesVerdict); err != nil {
		return pipeline.EvaluatedBatch{}, err
	}

	verdicts := make([]pipeline.SeriesVerdict, seriesCount)
	ws := acquireEnforceWorkspace()
	defer releaseEnforceWorkspace(ws)

	steps := compiled.steps
	stats := pipeline.EvalStats{InputSeries: seriesCount}

	for i := range batch.Series {
		if i&255 == 0 && ctx != nil && ctx.Err() != nil {
			return pipeline.EvaluatedBatch{}, ctx.Err()
		}

		outcome := ws.eval(batch.Series[i].Labels, nil, 0, "", false, steps, nil)
		if outcome.limitExceeded {
			return pipeline.EvaluatedBatch{}, ErrEnforceLimitExceeded
		}
		if !outcome.keep {
			verdicts[i] = pipeline.SeriesVerdict{Dropped: true}
			stats.DroppedSeries++
			continue
		}
		if !outcome.mutated {
			// Unmutated surviving series leave SeriesVerdict zero-valued so
			// Stage 4 reads batch.Series[i].Labels directly without copying.
			continue
		}

		if len(ws.work) > config.MaxLabelsPerSeries {
			return pipeline.EvaluatedBatch{}, ErrEnforceLimitExceeded
		}
		outCost := int64(len(ws.work)) * estBytesPerLabelPair
		for j := range ws.work {
			wl := &ws.work[j]
			if len(wl.name) > config.MaxLabelNameBytes || len(wl.value) > config.MaxLabelValueBytes {
				return pipeline.EvaluatedBatch{}, ErrEnforceLimitExceeded
			}
			outCost += int64(len(wl.name) + len(wl.value))
		}
		if err := budget.charge(outCost); err != nil {
			return pipeline.EvaluatedBatch{}, err
		}

		outLabels := make([]pipeline.LabelPair, len(ws.work))
		for j := range ws.work {
			outLabels[j] = pipeline.LabelPair{
				Name:  ws.work[j].name,
				Value: ws.work[j].value,
			}
		}
		verdicts[i] = pipeline.SeriesVerdict{
			Mutated:   true,
			OutLabels: outLabels,
		}
		stats.MutatedSeries++
	}

	// If no series were dropped or mutated, discard the verdict slice and
	// release the pool reservation immediately.
	if stats.DroppedSeries == 0 && stats.MutatedSeries == 0 {
		budget.releaseAll()
		committed = true
		return pipeline.EvaluatedBatch{
			Input: batch,
			Stats: stats,
		}, nil
	}

	budget.shrinkToActual()
	held := budget.reserved
	res := pipeline.EvaluatedBatch{
		Input:    batch,
		Verdicts: verdicts,
		Stats:    stats,
	}
	if pool != nil && held > 0 {
		sessionID := verdictPoolKey
		res.SetVerdictReleaser(func() {
			pool.Release(sessionID, held)
		})
	}
	committed = true
	return res, nil
}

func acquireEnforceWorkspace() *evalWorkspace {
	ws, _ := enforceWorkspacePool.Get().(*evalWorkspace)
	if ws == nil {
		return &evalWorkspace{enforceLimits: true}
	}
	ws.enforceLimits = true
	ws.limitExceeded = false
	return ws
}

func releaseEnforceWorkspace(ws *evalWorkspace) {
	if ws == nil {
		return
	}
	// Clear every element up to cap(ws.work) so pooled workspaces never retain
	// string headers pointing into Batch buffers after Evaluate returns.
	clear(ws.work[:cap(ws.work)])
	ws.work = ws.work[:0]
	ws.joinBytes = ws.joinBytes[:0]
	ws.expandBuf = ws.expandBuf[:0]
	ws.limitExceeded = false

	if cap(ws.work) > maxPooledWorkCap ||
		cap(ws.joinBytes) > maxPooledScratchBufCaps ||
		cap(ws.expandBuf) > maxPooledScratchBufCaps {
		return
	}
	enforceWorkspacePool.Put(ws)
}
