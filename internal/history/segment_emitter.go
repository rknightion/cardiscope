// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
)

// segmentEmitter writes and rolls over a stream of sorted series. It owns
// the temp and final file references until the caller takes results on success.
// Output-specific hooks select the sequence, name, publication and result.
type segmentEmitter[T any] struct {
	root             *os.Root
	outDir           string
	diskBudget       *diskBudget
	evictor          *diskEvictor
	liveRefs         *atomic.Int64
	onZeroLive       func()
	maxSegmentSeries int
	writerOpts       csgWriterOptions

	sequence          func(ctx context.Context, part int) (uint64, error)
	name              func(seq uint64, part int) string
	statSize          func(tmpPath string) (int64, error) // nil uses the writer's final size
	rename            func(root *os.Root, oldPath, newPath string) error
	renameDescription string
	makeResult        func(env csgEnvelope, file *fileRef) T
	resultFile        func(T) *fileRef

	curTmpRef    *fileRef
	curFinalPath string
	curAccounted int64
	cw           *csgWriter
	results      []T
}

func (e *segmentEmitter[T]) openNext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	part := len(e.results)
	seq, err := e.sequence(ctx, part)
	if err != nil {
		return err
	}
	name := e.name(seq, part)
	if attempt := e.evictor.nextAttempt(); attempt > 0 {
		name = fmt.Sprintf("%s-t%d", name, attempt)
	}
	finalPath := sealRelPath(e.outDir, name+".csg")
	tmpPath := finalPath + ".tmp"

	opts := e.writerOpts
	opts.segmentSeq = seq
	opts.relPath = tmpPath
	cw, err := newCSGWriterInRoot(e.root, tmpPath, opts)
	if err != nil {
		return err
	}

	e.curTmpRef = e.newFileRef(tmpPath)
	e.curFinalPath = finalPath
	e.cw = cw
	e.reconcileCur(cw.written)
	return nil
}

func (e *segmentEmitter[T]) newFileRef(relPath string) *fileRef {
	return newFileRefWithHooks(e.root, relPath, e.diskBudget, e.liveRefs, e.onZeroLive, e.writerOpts.faultHooks)
}

func (e *segmentEmitter[T]) reconcileCur(size int64) {
	if delta := size - e.curAccounted; delta != 0 {
		e.curTmpRef.Reconcile(0, delta)
		e.curAccounted = size
	}
}

func (e *segmentEmitter[T]) discardTmpRef() {
	if e.curTmpRef != nil {
		deleteAndReleaseFileRef(e.curTmpRef, e.evictor)
		e.curTmpRef = nil
	}
	e.curAccounted = 0
}

func (e *segmentEmitter[T]) finishCur(ctx context.Context) error {
	if e.cw == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Finish flushes and closes the writer before rename (needed on Windows).
	env, err := e.cw.finish()
	e.cw = nil
	if err != nil {
		e.discardTmpRef()
		return err
	}

	tmpPath := e.curTmpRef.relPath
	if e.statSize != nil {
		size, err := e.statSize(tmpPath)
		if err != nil {
			e.discardTmpRef()
			return err
		}
		env.fileSize = size
	}
	e.reconcileCur(env.fileSize)

	if err := ctx.Err(); err != nil {
		e.discardTmpRef()
		return err
	}

	err = e.writerOpts.faultHooks.beforeRename(e.writerOpts.faultOp+"_rename", tmpPath, e.curFinalPath)
	if err == nil {
		err = e.rename(e.root, tmpPath, e.curFinalPath)
	}
	if err != nil {
		e.discardTmpRef()
		return fmt.Errorf("history: rename %s: %w", e.renameDescription, err)
	}

	finalRef := e.newFileRef(e.curFinalPath)
	finalRef.Reconcile(0, env.fileSize)

	// The temp path is already gone. Drop its accounting while the final
	// reference keeps the segment live.
	e.discardTmpRef()
	e.results = append(e.results, e.makeResult(env, finalRef))
	return nil
}

func (e *segmentEmitter[T]) addSeries(ctx context.Context, s csgSeriesInput) error {
	if e.cw == nil {
		if err := e.openNext(ctx); err != nil {
			return err
		}
	}
	if int(e.cw.totalSeries) >= e.maxSegmentSeries {
		if err := e.finishCur(ctx); err != nil {
			return err
		}
		if err := e.openNext(ctx); err != nil {
			return err
		}
	}

	err := e.cw.addSeries(s)
	if errors.Is(err, errTOCLimitExceeded) {
		if e.cw.totalSeries == 0 {
			return err
		}
		if finErr := e.finishCur(ctx); finErr != nil {
			return finErr
		}
		if openErr := e.openNext(ctx); openErr != nil {
			return openErr
		}
		err = e.cw.addSeries(s)
	}
	if err != nil {
		return err
	}

	if e.cw.written-e.curAccounted >= 64<<10 {
		e.reconcileCur(e.cw.written)
	}
	return nil
}

func (e *segmentEmitter[T]) abortAll() {
	if e.cw != nil {
		_ = e.cw.abort()
		e.cw = nil
	}
	e.discardTmpRef()
	for _, result := range e.results {
		deleteAndReleaseFileRef(e.resultFile(result), e.evictor)
	}
	e.results = nil
}
