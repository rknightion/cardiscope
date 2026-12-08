// SPDX-License-Identifier: Apache-2.0

package catalogue

import (
	"fmt"
	"hash/maphash"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestValueSlotSizeUnchanged(t *testing.T) {
	// Guard against accidental struct growth at 1M-series scale: string (16B) +
	// uint32 refCount (4B) + 4B padding = 24B on 64-bit platforms.
	if got := unsafe.Sizeof(valueSlot{}); got > 24 {
		t.Fatalf("valueSlot size = %d bytes, want <= 24", got)
	}
}

func TestValueTableInternExistingDoesNotBlockOnRLockAll(t *testing.T) {
	var strings capCounter
	strings.limit = 1 << 20
	vt := newValueTable(maphash.MakeSeed(), &strings)

	const existingVal = "prod-eu-west-1"
	firstID, ok := vt.intern(existingVal)
	if !ok || firstID == 0 {
		t.Fatalf("initial intern(%q) failed: id=%d ok=%v", existingVal, firstID, ok)
	}
	wantBytes := int64(len(existingVal))
	if got := strings.used.Load(); got != wantBytes {
		t.Fatalf("string bytes after first intern = %d, want %d", got, wantBytes)
	}

	// Pin the string-byte cap at current usage to also confirm an existing
	// value does not charge or fail on string budget under the RLock fast path.
	strings.limit = wantBytes

	vt.rlockAll()
	done := make(chan struct{})
	var secondID uint32
	var secondOK bool
	go func() {
		secondID, secondOK = vt.intern(existingVal)
		close(done)
	}()

	select {
	case <-done:
		vt.runlockAll()
	case <-time.After(2 * time.Second):
		vt.runlockAll()
		<-done
		t.Fatal("intern of an existing value blocked while rlockAll was held")
	}

	if !secondOK || secondID != firstID {
		t.Fatalf("second intern(%q) = (%d, %v), want (%d, true)", existingVal, secondID, secondOK, firstID)
	}
	if got := strings.used.Load(); got != wantBytes {
		t.Fatalf("string bytes after duplicate intern = %d, want %d", got, wantBytes)
	}

	// Unseen value must still be rejected cleanly when at string-byte cap.
	if unseenID, ok := vt.intern("unseen-over-cap"); ok || unseenID != 0 {
		t.Fatalf("intern over cap = (%d, %v), want (0, false)", unseenID, ok)
	}
	if got := strings.used.Load(); got != wantBytes {
		t.Fatalf("string bytes after rejected intern = %d, want %d", got, wantBytes)
	}

	// Two references are held; the first release must keep the value live and
	// the second release must delete it and return its string bytes.
	vt.release(firstID)
	if got := vt.get(firstID); got != existingVal {
		t.Fatalf("get after first release = %q, want %q", got, existingVal)
	}
	if !vt.lookupEqual(firstID, existingVal) {
		t.Fatalf("lookupEqual after first release = false, want true")
	}
	if got := strings.used.Load(); got != wantBytes {
		t.Fatalf("string bytes after first release = %d, want %d", got, wantBytes)
	}

	vt.release(secondID)
	if got := vt.get(firstID); got != "" {
		t.Fatalf("get after second release = %q, want empty", got)
	}
	if vt.lookupEqual(firstID, existingVal) {
		t.Fatalf("lookupEqual after second release = true, want false")
	}
	if got := strings.used.Load(); got != 0 {
		t.Fatalf("string bytes after second release = %d, want 0", got)
	}
}

func TestValueTableConcurrentInternVisitAndReleaseRace(t *testing.T) {
	var strings capCounter
	strings.limit = 64 << 20
	vt := newValueTable(maphash.MakeSeed(), &strings)

	// Hot values stay pinned for the duration of the concurrent phase so
	// interners hammer the RLock fast path while visitors hold rlockAll.
	const numHot = 64
	hotVals := make([]string, numHot)
	hotIDs := make([]uint32, numHot)
	for i := range numHot {
		hotVals[i] = fmt.Sprintf("hot-label-value-%03d", i)
		id, ok := vt.intern(hotVals[i])
		if !ok || id == 0 {
			t.Fatalf("pre-intern %q failed", hotVals[i])
		}
		hotIDs[i] = id
	}

	// Churn values are interned and released down to zero across goroutines so
	// slow-path inserts, double-checked hits under Lock, and freeList reuse all
	// race against concurrent visitors and hot-value interners.
	const numChurn = 64
	churnVals := make([]string, numChurn)
	for i := range numChurn {
		churnVals[i] = fmt.Sprintf("churn-label-value-%03d", i)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup

	// Visitors exercising rlockAll + getLocked, get, and lookupEqual.
	const numVisitors = 4
	for v := range numVisitors {
		wg.Add(1)
		go func(visitorID int) {
			defer wg.Done()
			for !stop.Load() {
				vt.rlockAll()
				for i, id := range hotIDs {
					if got := vt.getLocked(id); got != hotVals[i] {
						vt.runlockAll()
						t.Errorf("visitor %d getLocked(%d) = %q, want %q", visitorID, id, got, hotVals[i])
						return
					}
				}
				vt.runlockAll()

				idx := visitorID % numHot
				if got := vt.get(hotIDs[idx]); got != hotVals[idx] {
					t.Errorf("visitor %d get(%d) = %q, want %q", visitorID, hotIDs[idx], got, hotVals[idx])
					return
				}
				if !vt.lookupEqual(hotIDs[idx], hotVals[idx]) {
					t.Errorf("visitor %d lookupEqual(%d, %q) = false", visitorID, hotIDs[idx], hotVals[idx])
					return
				}
			}
		}(v)
	}

	// Workers concurrently interning hot values (RLock fast path) and churning
	// ephemeral values (RLock miss -> Lock insert/hit -> release -> freeList).
	const (
		numWorkers = 8
		iters      = 500
	)
	var workerWG sync.WaitGroup
	for w := range numWorkers {
		workerWG.Add(1)
		go func(workerID int) {
			defer workerWG.Done()
			heldHot := make([]uint32, 0, 16)
			for step := range iters {
				hi := (workerID*7 + step) % numHot
				id, ok := vt.intern(hotVals[hi])
				if !ok || id != hotIDs[hi] {
					t.Errorf("worker %d hot intern(%q) = (%d, %v), want (%d, true)", workerID, hotVals[hi], id, ok, hotIDs[hi])
					return
				}
				heldHot = append(heldHot, id)

				ci := (workerID*3 + step) % numChurn
				cid, ok := vt.intern(churnVals[ci])
				if !ok || cid == 0 {
					t.Errorf("worker %d churn intern(%q) failed", workerID, churnVals[ci])
					return
				}
				if !vt.lookupEqual(cid, churnVals[ci]) {
					t.Errorf("worker %d lookupEqual on held churn id %d failed", workerID, cid)
					return
				}
				vt.release(cid)

				if len(heldHot) == cap(heldHot) {
					for _, hid := range heldHot {
						vt.release(hid)
					}
					heldHot = heldHot[:0]
				}
			}
			for _, hid := range heldHot {
				vt.release(hid)
			}
		}(w)
	}

	workerWG.Wait()
	stop.Store(true)
	wg.Wait()

	// Every hot value must still have exactly its single baseline reference
	// intact (any lost atomic increment would have freed it prematurely, and
	// any leaked increment would leave refCount > 1 after the final release).
	for i, id := range hotIDs {
		if got := vt.get(id); got != hotVals[i] {
			t.Fatalf("post-race get(%d) = %q, want %q", id, got, hotVals[i])
		}
		vt.release(id)
		if got := vt.get(id); got != "" {
			t.Fatalf("after final release of %q: get(%d) = %q, want empty (leaked refCount)", hotVals[i], id, got)
		}
	}

	if got := strings.used.Load(); got != 0 {
		t.Fatalf("string bytes after releasing all values = %d, want 0", got)
	}
	for shardIdx := range vt.shards {
		s := &vt.shards[shardIdx]
		if len(s.byVal) != 0 {
			t.Fatalf("shard %d still has %d entries in byVal after full release", shardIdx, len(s.byVal))
		}
		for slotIdx := range s.slots {
			if rc := atomic.LoadUint32(&s.slots[slotIdx].refCount); rc != 0 {
				t.Fatalf("shard %d slot %d has refCount=%d, want 0", shardIdx, slotIdx, rc)
			}
		}
	}
}

// BenchmarkValueTableInternAndVisit measures concurrent interning of already
// existing label values while background visitors hold rlockAll and copy chunks
// via getLocked (mirroring Catalogue.VisitSeries during active ingest).
func BenchmarkValueTableInternAndVisit(b *testing.B) {
	var strings capCounter
	strings.limit = 64 << 20
	vt := newValueTable(maphash.MakeSeed(), &strings)

	const numVals = 256
	vals := make([]string, numVals)
	ids := make([]uint32, numVals)
	for i := range numVals {
		vals[i] = fmt.Sprintf("bench-label-value-%04d", i)
		id, ok := vt.intern(vals[i])
		if !ok {
			b.Fatalf("pre-intern %q failed", vals[i])
		}
		ids[i] = id
	}

	var stop atomic.Bool
	var sink atomic.Int64
	var visitors sync.WaitGroup
	numVisitors := max(2, runtime.GOMAXPROCS(0)/2)
	for range numVisitors {
		visitors.Add(1)
		go func() {
			defer visitors.Done()
			var local int64
			for !stop.Load() {
				vt.rlockAll()
				// Read 2048 values per rlockAll hold (4x256x2), comparable to a
				// VisitSeries chunk copy of ~256 series x 8 labels.
				for range 8 {
					for _, id := range ids {
						local += int64(len(vt.getLocked(id)))
					}
				}
				vt.runlockAll()
			}
			sink.Add(local)
		}()
	}

	var seq atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := seq.Add(1) * 31
		for pb.Next() {
			v := vals[i&(numVals-1)]
			i++
			id, ok := vt.intern(v)
			if !ok || id == 0 {
				b.Errorf("intern(%q) failed", v)
				return
			}
		}
	})
	b.StopTimer()

	stop.Store(true)
	visitors.Wait()
	_ = sink.Load()
}
