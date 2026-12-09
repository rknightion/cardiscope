// SPDX-License-Identifier: Apache-2.0

package history

import (
	"errors"
	"math"
	"os"
	"sync"
	"sync/atomic"
)

const (
	degradedReasonDirUnwritable = "dir_unwritable"
	degradedReasonDiskFull      = "disk_full"
	degradedReasonIOError       = "io_error"
)

// removeFileInRootFn allows deterministic tests of transient unlink failures
// and retry recovery without relying on platform-specific file-locking quirks.
var removeFileInRootFn = func(root *os.Root, relPath string) error {
	return root.Remove(relPath)
}

// diskBudget provides lock-free atomic disk accounting for the workspace's
// scratch files. Record and fileRef.Release never take a budget mutex while
// holding Store.metaMu, keeping background eviction deadlock-free.
//
// In addition to physical on-disk used+reserved totals, diskBudget maintains
// atomic pendingUnlink and live (non-deleted used+reserved) counters so
// retention reaping and background disk-cap eviction share one consistent
// atomic view of live bytes with zero double-subtraction race against
// concurrent fileRef.Release unlinks.
type diskBudget struct {
	capBytes            int64
	globalUsed          atomic.Int64
	globalReserved      atomic.Int64
	globalPendingUnlink atomic.Int64
	globalLive          atomic.Int64
}

func newDiskBudget(capBytes int64) *diskBudget {
	if capBytes < 0 {
		capBytes = 0
	}
	return &diskBudget{capBytes: capBytes}
}

func align4K(n int64) int64 {
	if n <= 0 {
		return 0
	}
	const block = 4096
	if n > math.MaxInt64-(block-1) {
		return math.MaxInt64 &^ (block - 1)
	}
	return (n + (block - 1)) &^ (block - 1)
}

func subClampZero(a *atomic.Int64, delta int64) {
	if delta <= 0 {
		return
	}
	for {
		cur := a.Load()
		next := cur - delta
		if next < 0 {
			next = 0
		}
		if a.CompareAndSwap(cur, next) {
			return
		}
	}
}

// Reserve atomically reserves bytes (rounded up to 4 KiB blocks) against the
// reserved and live counters and returns the rounded reservation.
func (b *diskBudget) Reserve(bytes int64) int64 {
	aligned := align4K(bytes)
	if aligned == 0 {
		return 0
	}
	b.globalReserved.Add(aligned)
	b.globalLive.Add(aligned)
	return aligned
}

func adjustAtomic(a *atomic.Int64, delta int64) {
	if delta > 0 {
		a.Add(delta)
	} else if delta < 0 {
		subClampZero(a, -delta)
	}
}

// Reconcile atomically adjusts reserved bytes by reservedDelta (negative to
// settle prior reservations, positive to add), adds actualBytes to used bytes
// (negative deducts, clamped at zero), and updates the live counter in lockstep.
func (b *diskBudget) Reconcile(reservedDelta, actualBytes int64) {
	adjustAtomic(&b.globalReserved, reservedDelta)
	adjustAtomic(&b.globalUsed, actualBytes)
	adjustAtomic(&b.globalLive, reservedDelta+actualBytes)
}

// reconcilePending adjusts used, reserved, and pendingUnlink counters for an
// already-deleted fileRef without modifying the live counter.
func (b *diskBudget) reconcilePending(reservedDelta, actualBytes int64) {
	adjustAtomic(&b.globalReserved, reservedDelta)
	adjustAtomic(&b.globalUsed, actualBytes)
	adjustAtomic(&b.globalPendingUnlink, reservedDelta+actualBytes)
}

// markPendingUnlink moves bytes from live to pendingUnlink when a fileRef is
// first marked deleted, leaving physical used/reserved intact until unlink.
func (b *diskBudget) markPendingUnlink(bytes int64) {
	if bytes <= 0 {
		return
	}
	b.globalPendingUnlink.Add(bytes)
	subClampZero(&b.globalLive, bytes)
}

// releaseUnlinked deducts physical used, reserved, and pendingUnlink counters
// after a deleted fileRef's root.Remove succeeds. The live counter was already
// decremented when the file was marked deleted and is untouched here.
func (b *diskBudget) releaseUnlinked(used, reserved, pending int64) {
	if reserved > 0 {
		subClampZero(&b.globalReserved, reserved)
	}
	if used > 0 {
		subClampZero(&b.globalUsed, used)
	}
	if pending > 0 {
		subClampZero(&b.globalPendingUnlink, pending)
	}
}

// ReleaseUsed atomically deducts actualBytes from the used and live counters
// after a direct (non-fileRef) unlink, clamping safely at zero.
func (b *diskBudget) ReleaseUsed(actualBytes int64) {
	if actualBytes <= 0 {
		return
	}
	subClampZero(&b.globalUsed, actualBytes)
	subClampZero(&b.globalLive, actualBytes)
}

// ReleaseReserved atomically deducts reservedBytes from the reserved and live
// counters when a direct (non-fileRef) allocation is discarded.
func (b *diskBudget) ReleaseReserved(reservedBytes int64) {
	if reservedBytes <= 0 {
		return
	}
	subClampZero(&b.globalReserved, reservedBytes)
	subClampZero(&b.globalLive, reservedBytes)
}

func (b *diskBudget) GlobalUsed() int64 {
	return b.globalUsed.Load()
}

func (b *diskBudget) GlobalReserved() int64 {
	return b.globalReserved.Load()
}

func (b *diskBudget) GlobalTotal() int64 {
	return b.globalUsed.Load() + b.globalReserved.Load()
}

func (b *diskBudget) GlobalPendingUnlink() int64 {
	return b.globalPendingUnlink.Load()
}

// GlobalLiveTotal returns the single atomic count of non-deleted used+reserved
// bytes, excluding files marked deleted and awaiting unlink.
func (b *diskBudget) GlobalLiveTotal() int64 {
	return b.globalLive.Load()
}

func (b *diskBudget) Cap() int64 {
	return b.capBytes
}

func (b *diskBudget) OverCap() bool {
	return b.capBytes > 0 && b.GlobalTotal() > b.capBytes
}

func (b *diskBudget) NearCap() bool {
	if b.capBytes <= 0 {
		return false
	}
	threshold := (b.capBytes/10)*9 + ((b.capBytes%10)*9)/10
	return b.GlobalTotal() >= threshold
}

// fileRef tracks reference counts, deletion state, and disk-budget accounting
// for a single scratch file confined inside Manager's os.Root. Release is the
// sole unlink and post-unlink budget deduction owner once refs reaches zero
// and deleted is set.
type fileRef struct {
	root       *os.Root
	relPath    string
	budget     *diskBudget
	liveRefs   *atomic.Int64
	onZeroLive func()
	hooks      *StorageFaultHooks
	origFI     os.FileInfo

	mu            sync.Mutex
	refs          int32
	deleted       bool
	unlinked      bool
	usedBytes     int64
	reserved      int64
	pendingUnlink int64
}

func newFileRef(root *os.Root, relPath string, budget *diskBudget, liveRefs *atomic.Int64, onZeroLive func()) *fileRef {
	return newFileRefWithHooks(root, relPath, budget, liveRefs, onZeroLive, nil)
}

func newFileRefWithHooks(root *os.Root, relPath string, budget *diskBudget, liveRefs *atomic.Int64, onZeroLive func(), hooks *StorageFaultHooks) *fileRef {
	if liveRefs != nil {
		liveRefs.Add(1)
	}
	return &fileRef{
		root:       root,
		relPath:    relPath,
		budget:     budget,
		liveRefs:   liveRefs,
		onZeroLive: onZeroLive,
		hooks:      hooks,
		refs:       1,
	}
}

// Acquire increments the reference count if the file is still live and not
// marked deleted.
func (f *fileRef) Acquire() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleted || f.unlinked || f.refs <= 0 {
		return false
	}
	f.refs++
	return true
}

// Reserve accounts a new 4 KiB-aligned reservation against this file and the
// disk budget under f.mu so reservations cannot race with Release/MarkDeleted.
func (f *fileRef) Reserve(bytes int64) int64 {
	if f.budget == nil {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleted || f.unlinked {
		return 0
	}
	aligned := f.budget.Reserve(bytes)
	if aligned == 0 {
		return 0
	}
	f.reserved += aligned
	return aligned
}

// Reconcile adjusts this file's reserved and actual on-disk bytes in lockstep
// with the atomic disk budget under f.mu. Only the clamped applied deltas are
// forwarded to diskBudget so an over-decrement on one file can never steal
// bytes accounted to another file.
func (f *fileRef) Reconcile(reservedDelta, actualDelta int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unlinked {
		return
	}
	prevRes := f.reserved
	nextRes := prevRes + reservedDelta
	if nextRes < 0 {
		nextRes = 0
	}
	f.reserved = nextRes
	appliedRes := nextRes - prevRes

	prevUsed := f.usedBytes
	nextUsed := prevUsed + actualDelta
	if nextUsed < 0 {
		nextUsed = 0
	}
	f.usedBytes = nextUsed
	appliedUsed := nextUsed - prevUsed

	if f.budget != nil && (appliedRes != 0 || appliedUsed != 0) {
		if f.deleted {
			f.pendingUnlink = f.usedBytes + f.reserved
			f.budget.reconcilePending(appliedRes, appliedUsed)
		} else {
			f.budget.Reconcile(appliedRes, appliedUsed)
		}
	}
}

// accountedBytes returns this file's used and reserved bytes currently
// reflected in diskBudget, dropping to zero only after unlink deduction.
func (f *fileRef) accountedBytes() int64 {
	if f == nil {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.usedBytes + f.reserved
}

// MarkDeleted marks the file for unlinking once its reference count reaches
// zero and atomically transitions its bytes from live to pendingUnlink inside
// diskBudget. When refs is still positive this performs zero disk I/O so it is
// safe to call under Store.metaMu or diskEvictor.mu.
func (f *fileRef) MarkDeleted() error {
	f.mu.Lock()
	if !f.deleted {
		f.deleted = true
		if !f.unlinked {
			pending := f.usedBytes + f.reserved
			f.pendingUnlink = pending
			if f.budget != nil && pending > 0 {
				f.budget.markPendingUnlink(pending)
			}
		}
	}
	shouldUnlink := f.refs == 0 && !f.unlinked
	var used, res int64
	if shouldUnlink {
		f.unlinked = true
		used = f.usedBytes
		res = f.reserved
	}
	f.mu.Unlock()

	if !shouldUnlink {
		return nil
	}
	return f.unlinkAndDeduct(used, res)
}

// Release decrements the reference count. When the count drops to zero and the
// file is marked deleted, Release unlinks the file via os.Root and deducts its
// bytes from the disk budget only after unlink succeeds.
func (f *fileRef) Release() error {
	f.mu.Lock()
	if f.refs <= 0 {
		f.mu.Unlock()
		return nil
	}
	f.refs--
	shouldUnlink := f.refs == 0 && f.deleted && !f.unlinked
	var used, res int64
	if shouldUnlink {
		f.unlinked = true
		used = f.usedBytes
		res = f.reserved
	}
	f.mu.Unlock()

	if !shouldUnlink {
		return nil
	}
	return f.unlinkAndDeduct(used, res)
}

// retryUnlink retries unlinking a deleted fileRef whose reference count already
// reached zero after a previous transient root.Remove failure. It reports
// whether this call completed the unlink and budget deduction.
func (f *fileRef) retryUnlink() (bool, error) {
	if f == nil {
		return false, nil
	}
	f.mu.Lock()
	if !f.deleted || f.unlinked || f.refs > 0 {
		f.mu.Unlock()
		return false, nil
	}
	f.unlinked = true
	used := f.usedBytes
	res := f.reserved
	f.mu.Unlock()
	if err := f.unlinkAndDeduct(used, res); err != nil {
		return false, err
	}
	return true, nil
}

func (f *fileRef) unlinkAndDeduct(used, res int64) error {
	if f.root != nil && f.relPath != "" {
		skipRemove := false
		if f.origFI != nil {
			if curFI, statErr := f.root.Lstat(f.relPath); statErr == nil && !os.SameFile(curFI, f.origFI) {
				skipRemove = true
			}
		}
		if !skipRemove {
			var err error
			if f.hooks != nil && f.hooks.Remove != nil {
				err = f.hooks.Remove(f.root, f.relPath)
			} else {
				err = removeFileInRootFn(f.root, f.relPath)
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				f.mu.Lock()
				f.unlinked = false
				f.mu.Unlock()
				return err
			}
		}
	}
	f.mu.Lock()
	pending := f.pendingUnlink
	if f.budget != nil {
		f.budget.releaseUnlinked(used, res, pending)
	}
	f.reserved = 0
	f.usedBytes = 0
	f.pendingUnlink = 0
	f.mu.Unlock()

	if f.liveRefs != nil && f.liveRefs.Add(-1) == 0 && f.onZeroLive != nil {
		f.onZeroLive()
	}
	return nil
}

// classifyDiskError maps OS storage errors to fixed low-cardinality degraded
// reason strings.
func classifyDiskError(err error) string {
	switch {
	case isDiskFullErr(err):
		return degradedReasonDiskFull
	case isIOErr(err):
		return degradedReasonIOError
	default:
		return ""
	}
}
