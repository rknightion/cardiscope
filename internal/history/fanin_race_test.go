// SPDX-License-Identifier: Apache-2.0

//go:build race

package history

// The race detector slows fixture construction roughly tenfold, so the
// race-enabled suite builds a smaller fan-in fixture. The wide metric still
// fills one sub-block per segment to HistorySubBlockMaxBytes.
const (
	faninDefaultSeries = 400
	faninWideSeries    = 600
)
