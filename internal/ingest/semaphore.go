// SPDX-License-Identifier: Apache-2.0

// Package ingest implements the Prometheus Remote-Write 2.0 and 1.0 HTTP
// receiver, two-pool byte-weighted ingress admission controls, and streaming
// protowire decoders.
package ingest

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

// ErrPoolExhausted reports that an admission semaphore could not grant permits
// within its configured wait timeout.
var ErrPoolExhausted = errors.New("ingest: admission pool exhausted")

// ErrPoolLimitExceeded reports that a single acquire request exceeds the pool's
// global or per-session maximum capacity and can never succeed.
var ErrPoolLimitExceeded = errors.New("ingest: request exceeds pool capacity")

// CountSemaphore bounds the total number of concurrent in-flight ingest requests.
type CountSemaphore struct {
	ch chan struct{}
}

// NewCountSemaphore returns a CountSemaphore with capacity limit.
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

// BytePool is a byte-weighted admission semaphore enforcing both a global byte
// cap and a per-session byte cap. Disjoint Pool A (compressed body) and Pool B
// (decompressed decode buffer) instances prevent hold-and-wait deadlocks.
type BytePool struct {
	mu           sync.Mutex
	globalLimit  int64
	sessionLimit int64
	globalUsed   int64
	sessionUsed  map[string]int64
	notify       chan struct{}
}

// NewBytePool returns a BytePool bounded by globalLimit across all sessions and
// sessionLimit per session.
func NewBytePool(globalLimit, sessionLimit int64) *BytePool {
	return &BytePool{
		globalLimit:  globalLimit,
		sessionLimit: sessionLimit,
		sessionUsed:  make(map[string]int64),
		notify:       make(chan struct{}),
	}
}

// Acquire reserves n bytes for sessionID, waiting up to timeout or until ctx
// is cancelled. Zero or negative n is a no-op.
func (p *BytePool) Acquire(ctx context.Context, sessionID string, n int64, timeout time.Duration) error {
	if n <= 0 {
		return nil
	}

	p.mu.Lock()
	if n > p.globalLimit || n > p.sessionLimit {
		p.mu.Unlock()
		return ErrPoolLimitExceeded
	}
	if p.tryAcquireLocked(sessionID, n) {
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
		if p.tryAcquireLocked(sessionID, n) {
			p.mu.Unlock()
			return nil
		}
		ch = p.notify
		p.mu.Unlock()
	}
}

func (p *BytePool) tryAcquireLocked(sessionID string, n int64) bool {
	if p.globalUsed+n > p.globalLimit {
		return false
	}
	if p.sessionUsed[sessionID]+n > p.sessionLimit {
		return false
	}
	p.globalUsed += n
	p.sessionUsed[sessionID] += n
	return true
}

// Release returns n previously acquired bytes for sessionID and wakes waiting
// callers.
func (p *BytePool) Release(sessionID string, n int64) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	p.globalUsed -= n
	if p.globalUsed < 0 {
		p.globalUsed = 0
	}
	rem := p.sessionUsed[sessionID] - n
	if rem <= 0 {
		delete(p.sessionUsed, sessionID)
	} else {
		p.sessionUsed[sessionID] = rem
	}
	close(p.notify)
	p.notify = make(chan struct{})
	p.mu.Unlock()
}

// GlobalUsed reports the total bytes currently reserved across all sessions.
func (p *BytePool) GlobalUsed() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.globalUsed
}

// SessionUsed reports the bytes currently reserved for sessionID.
func (p *BytePool) SessionUsed(sessionID string) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sessionUsed[sessionID]
}

// Limiter bundles the global in-flight count semaphore and disjoint Pool A
// (compressed body) and Pool B (decompressed decode) byte semaphores.
// Pool A is exported so M6 exposition ingestion can share the same ingress
// body budget.
type Limiter struct {
	Inflight    *CountSemaphore
	PoolA       *BytePool
	PoolB       *BytePool
	WaitTimeout time.Duration
}

// NewLimiter constructs a Limiter using the standard internal/config caps.
func NewLimiter() *Limiter {
	return &Limiter{
		Inflight:    NewCountSemaphore(config.MaxInflightWrites),
		PoolA:       NewBytePool(config.CompressedPoolGlobal, config.CompressedPoolPerSession),
		PoolB:       NewBytePool(config.DecodedPoolGlobal, config.DecodedPoolPerSession),
		WaitTimeout: config.SemaphoreWaitTimeout,
	}
}
