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

type sessionDiskCounter struct {
	used     atomic.Int64
	reserved atomic.Int64
}

// diskBudget provides lock-free atomic global and per-session disk accounting
// for scratch files. Record and fileRef.Release never take a budget mutex while
// holding session.metaMu, keeping cross-session eviction deadlock-free.
type diskBudget struct {
	capBytes       int64
	globalUsed     atomic.Int64
	globalReserved atomic.Int64
	perSession     sync.Map // sessionUID string -> *sessionDiskCounter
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

func (b *diskBudget) counterFor(sessionUID string) *sessionDiskCounter {
	if v, ok := b.perSession.Load(sessionUID); ok {
		return v.(*sessionDiskCounter)
	}
	c := &sessionDiskCounter{}
	actual, _ := b.perSession.LoadOrStore(sessionUID, c)
	return actual.(*sessionDiskCounter)
}

func (b *diskBudget) loadCounter(sessionUID string) *sessionDiskCounter {
	if v, ok := b.perSession.Load(sessionUID); ok {
		return v.(*sessionDiskCounter)
	}
	return nil
}

// Reserve atomically reserves bytes (rounded up to 4 KiB blocks) against both
// global and per-session reserved counters and returns the rounded reservation.
func (b *diskBudget) Reserve(sessionUID string, bytes int64) int64 {
	aligned := align4K(bytes)
	if aligned == 0 {
		return 0
	}
	b.globalReserved.Add(aligned)
	b.counterFor(sessionUID).reserved.Add(aligned)
	return aligned
}

// Reconcile atomically adjusts reserved bytes by reservedDelta (negative to
// settle prior reservations, positive to add) and adds actualBytes to used
// bytes (negative deducts, clamped at zero).
func (b *diskBudget) Reconcile(sessionUID string, reservedDelta, actualBytes int64) {
	sc := b.counterFor(sessionUID)
	if reservedDelta > 0 {
		b.globalReserved.Add(reservedDelta)
		sc.reserved.Add(reservedDelta)
	} else if reservedDelta < 0 {
		dec := -reservedDelta
		subClampZero(&b.globalReserved, dec)
		subClampZero(&sc.reserved, dec)
	}

	if actualBytes > 0 {
		b.globalUsed.Add(actualBytes)
		sc.used.Add(actualBytes)
	} else if actualBytes < 0 {
		dec := -actualBytes
		subClampZero(&b.globalUsed, dec)
		subClampZero(&sc.used, dec)
	}
}

// ReleaseUsed atomically deducts actualBytes from global and per-session used
// counters after a successful file unlink, clamping safely at zero.
func (b *diskBudget) ReleaseUsed(sessionUID string, actualBytes int64) {
	if actualBytes <= 0 {
		return
	}
	subClampZero(&b.globalUsed, actualBytes)
	if sc := b.loadCounter(sessionUID); sc != nil {
		subClampZero(&sc.used, actualBytes)
	}
}

// ReleaseReserved atomically deducts reservedBytes from global and per-session
// reserved counters when a temp or spool allocation is discarded.
func (b *diskBudget) ReleaseReserved(sessionUID string, reservedBytes int64) {
	if reservedBytes <= 0 {
		return
	}
	subClampZero(&b.globalReserved, reservedBytes)
	if sc := b.loadCounter(sessionUID); sc != nil {
		subClampZero(&sc.reserved, reservedBytes)
	}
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

func (b *diskBudget) Cap() int64 {
	return b.capBytes
}

func (b *diskBudget) SessionUsed(sessionUID string) int64 {
	if sc := b.loadCounter(sessionUID); sc != nil {
		return sc.used.Load()
	}
	return 0
}

func (b *diskBudget) SessionTotal(sessionUID string) int64 {
	if sc := b.loadCounter(sessionUID); sc != nil {
		return sc.used.Load() + sc.reserved.Load()
	}
	return 0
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
	sessionUID string
	budget     *diskBudget
	liveRefs   *atomic.Int64
	onZeroLive func()

	mu        sync.Mutex
	refs      int32
	deleted   bool
	unlinked  bool
	usedBytes int64
	reserved  int64
}

func newFileRef(root *os.Root, relPath, sessionUID string, budget *diskBudget, liveRefs *atomic.Int64, onZeroLive func()) *fileRef {
	if liveRefs != nil {
		liveRefs.Add(1)
	}
	return &fileRef{
		root:       root,
		relPath:    relPath,
		sessionUID: sessionUID,
		budget:     budget,
		liveRefs:   liveRefs,
		onZeroLive: onZeroLive,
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
	if f.unlinked {
		return 0
	}
	aligned := f.budget.Reserve(f.sessionUID, bytes)
	if aligned == 0 {
		return 0
	}
	f.reserved += aligned
	return aligned
}

// Reconcile adjusts this file's reserved and actual on-disk bytes in lockstep
// with the atomic disk budget under f.mu. Only the clamped applied deltas are
// forwarded to diskBudget so an over-decrement on one file can never steal
// bytes accounted to another file in the same session.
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
		f.budget.Reconcile(f.sessionUID, appliedRes, appliedUsed)
	}
}

// MarkDeleted marks the file for unlinking once its reference count reaches
// zero. When refs is still positive this performs zero disk I/O so it is safe
// to call under session.metaMu.
func (f *fileRef) MarkDeleted() error {
	f.mu.Lock()
	f.deleted = true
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

func (f *fileRef) unlinkAndDeduct(used, res int64) error {
	if f.root != nil && f.relPath != "" {
		err := f.root.Remove(f.relPath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			f.mu.Lock()
			f.unlinked = false
			f.mu.Unlock()
			return err
		}
	}
	f.mu.Lock()
	if f.budget != nil {
		if res > 0 {
			f.budget.ReleaseReserved(f.sessionUID, res)
		}
		if used > 0 {
			f.budget.ReleaseUsed(f.sessionUID, used)
		}
	}
	f.reserved = 0
	f.usedBytes = 0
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
