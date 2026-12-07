// SPDX-License-Identifier: Apache-2.0

// Package limit provides stdlib-only concurrency and byte-weighted admission
// limiters shared across ingest, exposition, and query paths.
package limit

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrPoolExhausted reports that an admission semaphore could not grant permits
// immediately or within its configured wait timeout.
var ErrPoolExhausted = errors.New("limit: admission pool exhausted")

// ErrPoolLimitExceeded reports that a single acquire request exceeds the pool's
// maximum capacity and can never succeed.
var ErrPoolLimitExceeded = errors.New("limit: request exceeds pool capacity")

// CountSemaphore bounds the total number of concurrent in-flight operations.
type CountSemaphore struct {
	ch chan struct{}
}

// NewCountSemaphore returns a CountSemaphore with capacity limit (clamped to >= 1).
func NewCountSemaphore(limit int) *CountSemaphore {
	if limit < 1 {
		limit = 1
	}
	return &CountSemaphore{ch: make(chan struct{}, limit)}
}

// Acquire claims one permit from s, waiting at most timeout or until ctx ends.
func (s *CountSemaphore) Acquire(ctx context.Context, timeout time.Duration) error {
	select {
	case s.ch <- struct{}{}:
		return nil
	default:
	}

	if timeout <= 0 {
		return ErrPoolExhausted
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case s.ch <- struct{}{}:
		return nil
	case <-timer.C:
		return ErrPoolExhausted
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release returns one previously acquired permit to s.
func (s *CountSemaphore) Release() {
	select {
	case <-s.ch:
	default:
	}
}

// BytePool is a byte-weighted admission semaphore enforcing one byte cap.
type BytePool struct {
	mu     sync.Mutex
	limit  int64
	used   int64
	notify chan struct{}
}

// NewBytePool returns a BytePool bounded by limit bytes.
func NewBytePool(limit int64) *BytePool {
	return &BytePool{
		limit:  limit,
		notify: make(chan struct{}),
	}
}

// Acquire reserves n bytes, waiting up to timeout or until ctx is cancelled.
// Zero or negative n is a no-op.
func (p *BytePool) Acquire(ctx context.Context, n int64, timeout time.Duration) error {
	if n <= 0 {
		return nil
	}

	p.mu.Lock()
	if n > p.limit {
		p.mu.Unlock()
		return ErrPoolLimitExceeded
	}
	if p.tryAcquireLocked(n) {
		p.mu.Unlock()
		return nil
	}
	if timeout <= 0 {
		p.mu.Unlock()
		return ErrPoolExhausted
	}
	ch := p.notify
	p.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ch:
		case <-timer.C:
			return ErrPoolExhausted
		case <-ctx.Done():
			return ctx.Err()
		}

		p.mu.Lock()
		if p.tryAcquireLocked(n) {
			p.mu.Unlock()
			return nil
		}
		ch = p.notify
		p.mu.Unlock()
	}
}

// TryAcquire attempts a non-blocking reservation of n bytes. It returns
// ErrPoolLimitExceeded when n exceeds the pool's limit and ErrPoolExhausted
// when the pool lacks headroom now. Zero or negative n is a no-op.
func (p *BytePool) TryAcquire(n int64) error {
	if n <= 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if n > p.limit {
		return ErrPoolLimitExceeded
	}
	if p.tryAcquireLocked(n) {
		return nil
	}
	return ErrPoolExhausted
}

func (p *BytePool) tryAcquireLocked(n int64) bool {
	if p.used+n > p.limit {
		return false
	}
	p.used += n
	return true
}

// Release returns n previously acquired bytes and wakes waiting callers.
func (p *BytePool) Release(n int64) {
	p.release(n)
}

// ReleasePartial shrinks a held permit by delta bytes and wakes waiting
// callers. Zero or negative delta is a no-op.
func (p *BytePool) ReleasePartial(delta int64) {
	p.release(delta)
}

func (p *BytePool) release(n int64) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	released := min(n, p.used)
	if released > 0 {
		p.used -= released
		close(p.notify)
		p.notify = make(chan struct{})
	}
	p.mu.Unlock()
}

// GlobalUsed reports the total bytes currently reserved.
func (p *BytePool) GlobalUsed() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.used
}
