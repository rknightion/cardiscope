// SPDX-License-Identifier: Apache-2.0

package catalogue

import (
	"hash/maphash"
	"sync"
)

const (
	numValueShards  = 16
	valueShardShift = 28
	valueSlotMask   = (uint32(1) << valueShardShift) - 1
)

type valueSlot struct {
	val      string
	refCount uint32
}

type valueShard struct {
	mu       sync.RWMutex
	byVal    map[string]uint32
	slots    []valueSlot
	freeList []uint32
}

// valueTable is a 16-shard, leaf-locked, reference-counted label-value
// interner. Every shard hashes UTF-8 value bytes independently so shared
// label values deduplicate across series shards and reclaim memory in O(1)
// the moment their reference count reaches zero.
//
// Lock ordering: valueTable shard locks are strictly leaf locks (above only
// tieredPool.mu). When multiple valueTable shard locks are held simultaneously
// (via rlockAll), they must be acquired strictly in ascending shard index order
// (0..numValueShards-1) and no outer lock (seriesShard or metaMu) may be
// acquired while any valueTable shard lock is held. Callers holding a
// seriesShard RLock must copy immutable Go string values before unlocking to
// prevent ABA slot reuse.
type valueTable struct {
	seed        maphash.Seed
	stringPool  *tieredPool
	stringQuota *sessionQuota
	shards      [numValueShards]valueShard
}

func newValueTable(seed maphash.Seed, pool *tieredPool, quota *sessionQuota) *valueTable {
	return &valueTable{
		seed:        seed,
		stringPool:  pool,
		stringQuota: quota,
	}
}

// intern increments the reference count for val (inserting it and charging its
// UTF-8 byte length to the unified string budget when unseen). It returns
// (0, false) without mutating the table if the string-byte cap would be
// exceeded.
func (vt *valueTable) intern(val string) (uint32, bool) {
	shardIdx := uint32(maphash.String(vt.seed, val) >> 60)
	s := &vt.shards[shardIdx]

	s.mu.Lock()
	if id, ok := s.byVal[val]; ok {
		slotIdx := (id & valueSlotMask) - 1
		s.slots[slotIdx].refCount++
		s.mu.Unlock()
		return id, true
	}

	if !vt.stringPool.tryAcquire(vt.stringQuota, int64(len(val))) {
		s.mu.Unlock()
		return 0, false
	}

	var slotIdx uint32
	if n := len(s.freeList); n > 0 {
		slotIdx = s.freeList[n-1]
		s.freeList = s.freeList[:n-1]
		s.slots[slotIdx] = valueSlot{
			val:      val,
			refCount: 1,
		}
	} else {
		if uint64(len(s.slots)) >= uint64(valueSlotMask) {
			s.mu.Unlock()
			vt.stringPool.release(vt.stringQuota, int64(len(val)))
			return 0, false
		}
		slotIdx = uint32(len(s.slots)) //nolint:gosec // bounded strictly below valueSlotMask above
		s.slots = append(s.slots, valueSlot{
			val:      val,
			refCount: 1,
		})
	}

	id := (shardIdx << valueShardShift) | (slotIdx + 1)
	if s.byVal == nil {
		s.byVal = make(map[string]uint32)
	}
	s.byVal[val] = id
	s.mu.Unlock()
	return id, true
}

// release decrements the reference count for id and immediately deletes the
// interned string and returns its bytes to the unified string budget when the
// reference count reaches zero.
func (vt *valueTable) release(id uint32) {
	if id == 0 {
		return
	}
	shardIdx := id >> valueShardShift
	slotIdx := (id & valueSlotMask) - 1
	s := &vt.shards[shardIdx]

	s.mu.Lock()
	if int(slotIdx) >= len(s.slots) || s.slots[slotIdx].refCount == 0 {
		s.mu.Unlock()
		return
	}
	s.slots[slotIdx].refCount--
	if s.slots[slotIdx].refCount == 0 {
		val := s.slots[slotIdx].val
		delete(s.byVal, val)
		s.slots[slotIdx] = valueSlot{}
		s.freeList = append(s.freeList, slotIdx)
		s.mu.Unlock()
		vt.stringPool.release(vt.stringQuota, int64(len(val)))
		return
	}
	s.mu.Unlock()
}

// lookupEqual reports whether the live entry at id has the exact value raw,
// acquiring only the shard read lock (read-first fast path).
func (vt *valueTable) lookupEqual(id uint32, raw string) bool {
	if id == 0 {
		return false
	}
	shardIdx := id >> valueShardShift
	slotIdx := (id & valueSlotMask) - 1
	s := &vt.shards[shardIdx]

	s.mu.RLock()
	ok := int(slotIdx) < len(s.slots) && s.slots[slotIdx].refCount > 0 && s.slots[slotIdx].val == raw
	s.mu.RUnlock()
	return ok
}

// get copies the immutable string value for id under the shard read lock.
func (vt *valueTable) get(id uint32) string {
	if id == 0 {
		return ""
	}
	shardIdx := id >> valueShardShift
	slotIdx := (id & valueSlotMask) - 1
	s := &vt.shards[shardIdx]

	s.mu.RLock()
	var val string
	if int(slotIdx) < len(s.slots) && s.slots[slotIdx].refCount > 0 {
		val = s.slots[slotIdx].val
	}
	s.mu.RUnlock()
	return val
}

// rlockAll acquires every value shard read lock in strict ascending index order
// (0..numValueShards-1) so bulk readers (such as Catalogue.VisitSeries) pay one
// lock/unlock cycle per series shard rather than per label pair. Callers must
// not acquire metaMu or any seriesShard lock while rlockAll is held.
func (vt *valueTable) rlockAll() {
	for i := range vt.shards {
		vt.shards[i].mu.RLock()
	}
}

// runlockAll releases all value shard read locks acquired by rlockAll.
func (vt *valueTable) runlockAll() {
	for i := len(vt.shards) - 1; i >= 0; i-- {
		vt.shards[i].mu.RUnlock()
	}
}

// getLocked copies the immutable string value for id. Callers must hold all
// value shard read locks via rlockAll.
func (vt *valueTable) getLocked(id uint32) string {
	if id == 0 {
		return ""
	}
	shardIdx := id >> valueShardShift
	slotIdx := (id & valueSlotMask) - 1
	s := &vt.shards[shardIdx]
	if int(slotIdx) < len(s.slots) && s.slots[slotIdx].refCount > 0 {
		return s.slots[slotIdx].val
	}
	return ""
}

// clear drops all shards without touching stringPool counters; callers must
// hold Catalogue.purgeMu.Lock() and reset stringQuota separately.
func (vt *valueTable) clear() {
	for i := range vt.shards {
		vt.shards[i].byVal = nil
		vt.shards[i].slots = nil
		vt.shards[i].freeList = nil
	}
}
