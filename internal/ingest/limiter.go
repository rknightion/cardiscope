// SPDX-License-Identifier: Apache-2.0

// Package ingest implements the Prometheus Remote-Write 2.0 and 1.0 HTTP
// receiver, two-pool byte-weighted ingress admission controls, and streaming
// protowire decoders.
package ingest

import (
	"time"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
)

// Limiter bundles the global in-flight count semaphore and disjoint Pool A
// (compressed body) and Pool B (decompressed decode) byte semaphores.
// Pool A is exported so M6 exposition ingestion can share the same ingress
// body budget.
type Limiter struct {
	Inflight    *limit.CountSemaphore
	PoolA       *limit.BytePool
	PoolB       *limit.BytePool
	WaitTimeout time.Duration
}

// NewLimiter constructs a Limiter using the standard internal/config caps.
func NewLimiter() *Limiter {
	return &Limiter{
		Inflight:    limit.NewCountSemaphore(config.MaxInflightWrites),
		PoolA:       limit.NewBytePool(config.CompressedPoolGlobal, config.CompressedPoolPerSession),
		PoolB:       limit.NewBytePool(config.DecodedPoolGlobal, config.DecodedPoolPerSession),
		WaitTimeout: config.SemaphoreWaitTimeout,
	}
}
