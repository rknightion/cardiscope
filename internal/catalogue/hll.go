// SPDX-License-Identifier: Apache-2.0

package catalogue

import (
	"math"
	"math/bits"
	"sync"
	"time"
)

const (
	hllPrecision   = 12
	hllM           = 1 << hllPrecision // 4,096 uint8 registers = 4 KiB per bucket
	hllRingBuckets = 4                 // 4 * 4 KiB = 16 KiB per ring
	hllMaxZeros    = 64 - hllPrecision // 52 remaining hash bits
)

var hllAlphaM = 0.7213 / (1.0 + 1.079/float64(hllM))

type hllBucket struct {
	epoch  int64
	active bool
	regs   [hllM]uint8
}

// hllRing tracks overflow series cardinality with four rotating dense 12-bit
// HyperLogLog buckets, each spanning activeWindow / 4. Expired buckets are
// cleared on rotation and ignored on read so overflow estimates decay over
// the configured active window.
type hllRing struct {
	mu           sync.Mutex
	span         time.Duration
	hasAnchor    bool
	anchor       time.Time
	currentEpoch int64
	buckets      [hllRingBuckets]hllBucket
}

func newHLLRing(activeWindow time.Duration) *hllRing {
	span := activeWindow / hllRingBuckets
	if span <= 0 {
		span = time.Nanosecond
	}
	return &hllRing{span: span}
}

func (r *hllRing) epochFor(t time.Time) int64 {
	delta := t.Sub(r.anchor)
	q := delta / r.span
	if delta%r.span < 0 {
		q--
	}
	return int64(q)
}

func hllBucketIndex(epoch int64) int {
	idx := int(epoch % hllRingBuckets)
	if idx < 0 {
		idx += hllRingBuckets
	}
	return idx
}

func (r *hllRing) expireLocked(refEpoch int64) {
	minEpoch := refEpoch - (hllRingBuckets - 1)
	for i := range r.buckets {
		if r.buckets[i].active && r.buckets[i].epoch < minEpoch {
			r.buckets[i] = hllBucket{}
		}
	}
}

// add records a 64-bit series hash into the bucket corresponding to at.
func (r *hllRing) add(hash uint64, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addLocked(hash, at)
}

// addLocked is add for a ring whose every access is serialised by an outer
// lock (overflowTable.mu), so r.mu is not taken.
func (r *hllRing) addLocked(hash uint64, at time.Time) {
	if !r.hasAnchor {
		r.hasAnchor = true
		r.anchor = at
		r.currentEpoch = 0
	}

	ep := r.epochFor(at)
	if ep > r.currentEpoch {
		r.currentEpoch = ep
		r.expireLocked(r.currentEpoch)
	} else if ep < r.currentEpoch-(hllRingBuckets-1) {
		return
	}

	b := &r.buckets[hllBucketIndex(ep)]
	if !b.active || b.epoch != ep {
		*b = hllBucket{epoch: ep, active: true}
	}

	regIdx := hash >> (64 - hllPrecision)
	// Place a sentinel 1-bit immediately below the 52 remaining hash bits so
	// rho is bounded to [1, 53].
	w := (hash << hllPrecision) | (uint64(1) << (hllPrecision - 1))
	lz := bits.LeadingZeros64(w)
	if lz > hllMaxZeros {
		lz = hllMaxZeros
	}
	rho := uint8(lz + 1) //nolint:gosec // lz is clamped to [0, 52], so lz+1 fits in uint8
	if rho > b.regs[regIdx] {
		b.regs[regIdx] = rho
	}
}

// rotate advances the ring to now and clears any expired buckets.
func (r *hllRing) rotate(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rotateLocked(now)
}

// rotateLocked is rotate without r.mu; see addLocked.
func (r *hllRing) rotateLocked(now time.Time) {
	if !r.hasAnchor {
		return
	}
	ep := r.epochFor(now)
	if ep > r.currentEpoch {
		r.currentEpoch = ep
		r.expireLocked(r.currentEpoch)
	}
}

// estimate merges all active, non-expired buckets via register-wise maximum
// and computes the HyperLogLog cardinality estimate with linear counting for
// small ranges.
func (r *hllRing) estimate(now time.Time) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.estimateLocked(now)
}

// estimateLocked is estimate without r.mu; see addLocked.
func (r *hllRing) estimateLocked(now time.Time) int64 {
	if !r.hasAnchor {
		return 0
	}
	refEpoch := r.currentEpoch
	if ep := r.epochFor(now); ep > refEpoch {
		refEpoch = ep
	}
	minEpoch := refEpoch - (hllRingBuckets - 1)

	var merged [hllM]uint8
	anyActive := false
	for i := range r.buckets {
		b := &r.buckets[i]
		if !b.active || b.epoch < minEpoch {
			continue
		}
		anyActive = true
		for j := range hllM {
			if b.regs[j] > merged[j] {
				merged[j] = b.regs[j]
			}
		}
	}

	if !anyActive {
		return 0
	}

	var (
		sum   float64
		zeros int
	)
	for _, v := range merged {
		if v == 0 {
			zeros++
			sum += 1.0
		} else {
			sum += math.Ldexp(1.0, -int(v))
		}
	}

	m := float64(hllM)
	est := hllAlphaM * m * m / sum
	if est <= 2.5*m && zeros > 0 {
		est = m * math.Log(m/float64(zeros))
	}
	return int64(math.Round(est))
}

// clear zeroes all buckets and resets the ring epoch anchor.
func (r *hllRing) clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clearLocked()
}

// clearLocked is clear without r.mu; see addLocked.
func (r *hllRing) clearLocked() {
	r.hasAnchor = false
	r.anchor = time.Time{}
	r.currentEpoch = 0
	r.buckets = [hllRingBuckets]hllBucket{}
}
