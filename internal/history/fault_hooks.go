// SPDX-License-Identifier: Apache-2.0

package history

import (
	"io"
	"os"
)

// StorageFaultHooks optionally intercepts scratch-disk filesystem operations
// for in-process deterministic simulation and fault injection (ENOSPC, EDQUOT,
// EIO, transient unlink failures, and virtualised statfs free-space).
//
// A nil *StorageFaultHooks or nil callback performs normal OS I/O with zero
// extra allocations. Callbacks must be safe for concurrent use whenever
// Manager background workers are running.
type StorageFaultHooks struct {
	// ManualWorkers disables Manager's background seal, coalesce, eviction, and
	// maintenance goroutines so deterministic simulations can advance background
	// work synchronously via (*Manager).StepBackgroundWork (and (*Store).ForceSeal)
	// without goroutine-scheduling nondeterminism.
	ManualWorkers bool

	// StatFS overrides filesystem free-space and tmpfs inspection for dir.
	StatFS func(dir string) (freeBytes uint64, isTmpfs bool, err error)

	// BeforeOpen runs before creating a spool, seal partition temp file, or
	// .csg.tmp segment for writing. Returning a non-nil error aborts the open.
	BeforeOpen func(op, relPath string) error

	// BeforeWrite runs before writing n bytes to an open spool, partition temp
	// file, or .csg.tmp segment. Returning a non-nil error aborts the write
	// without mutating the underlying file.
	BeforeWrite func(op, relPath string, n int) error

	// BeforeRename runs before renaming a finished .csg.tmp segment to its
	// final .csg path. Returning a non-nil error aborts the rename.
	BeforeRename func(op, oldPath, newPath string) error

	// Remove overrides unlinking a deleted scratch file confined inside root.
	Remove func(root *os.Root, relPath string) error
}

func (h *StorageFaultHooks) beforeOpen(op, relPath string) error {
	if h == nil || h.BeforeOpen == nil {
		return nil
	}
	return h.BeforeOpen(op, relPath)
}

func (h *StorageFaultHooks) beforeWrite(op, relPath string, n int) error {
	if h == nil || h.BeforeWrite == nil {
		return nil
	}
	return h.BeforeWrite(op, relPath, n)
}

func (h *StorageFaultHooks) beforeRename(op, oldPath, newPath string) error {
	if h == nil || h.BeforeRename == nil {
		return nil
	}
	return h.BeforeRename(op, oldPath, newPath)
}

func (h *StorageFaultHooks) statFS(dir string) (fsStats, error) {
	if h != nil && h.StatFS != nil {
		freeBytes, isTmpfs, err := h.StatFS(dir)
		if err != nil {
			return fsStats{}, err
		}
		return fsStats{freeBytes: freeBytes, isTmpfs: isTmpfs}, nil
	}
	return statFSFn(dir)
}

func (h *StorageFaultHooks) wrapWriter(w io.Writer, op, relPath string) io.Writer {
	if h == nil || h.BeforeWrite == nil {
		return w
	}
	return &faultWriter{
		w:       w,
		hooks:   h,
		op:      op,
		relPath: relPath,
	}
}

type faultWriter struct {
	w       io.Writer
	hooks   *StorageFaultHooks
	op      string
	relPath string
}

func (fw *faultWriter) Write(p []byte) (int, error) {
	if err := fw.hooks.beforeWrite(fw.op, fw.relPath, len(p)); err != nil {
		return 0, err
	}
	return fw.w.Write(p)
}
