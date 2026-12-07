// SPDX-License-Identifier: Apache-2.0

// Package selfobs provides liveness and readiness HTTP probes, the graceful
// shutdown readiness gate, and the self-observability Observer hook.
package selfobs

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/version"
)

// Readiness tracks whether the process is serving traffic or draining for
// graceful shutdown. Its zero value is ready (not draining).
type Readiness struct {
	draining atomic.Bool
}

// NewReadiness returns a Readiness gate initialised in the ready state.
func NewReadiness() *Readiness {
	return &Readiness{}
}

// IsReady reports whether the process is ready to accept new traffic.
func (r *Readiness) IsReady() bool {
	if r == nil {
		return true
	}
	return !r.draining.Load()
}

// IsDraining reports whether the process is draining for shutdown.
func (r *Readiness) IsDraining() bool {
	return !r.IsReady()
}

// SetDraining transitions the readiness gate to draining so /readyz and
// /api/v1/write immediately return 503 Service Unavailable.
func (r *Readiness) SetDraining() {
	if r != nil {
		r.draining.Store(true)
	}
}

// SetReady transitions the readiness gate back to the ready state.
func (r *Readiness) SetReady() {
	if r != nil {
		r.draining.Store(false)
	}
}

// Observer records low-cardinality self-observability counters and histograms
// for ingest and rule prediction paths. Implementations must never record raw
// incoming label values or tenant identifiers.
type Observer interface {
	ObserveIngestRequest(protocol string, status int, dur time.Duration)
	ObserveIngestCounts(protocol string, samples, histograms uint64)
	ObservePredict(dur time.Duration)
}

// NopObserver discards all self-observability observations.
type NopObserver struct{}

// ObserveIngestRequest is a no-op.
func (NopObserver) ObserveIngestRequest(string, int, time.Duration) {}

// ObserveIngestCounts is a no-op.
func (NopObserver) ObserveIngestCounts(string, uint64, uint64) {}

// ObservePredict is a no-op.
func (NopObserver) ObservePredict(time.Duration) {}

// HistoryObserver records low-cardinality self-observability counters for
// rolling sample history storage, compaction, eviction, and disk health.
// Implementations must never record raw label values, sample values, or paths.
type HistoryObserver interface {
	ObserveSegmentSealed(reason string)
	ObserveEviction(reason string, n uint64)
	ObserveDiskError(op string)
	ObserveSamplesDropped(reason string, n uint64)
}

// NopHistoryObserver discards all history self-observability observations.
type NopHistoryObserver struct{}

var _ HistoryObserver = NopHistoryObserver{}

// ObserveSegmentSealed is a no-op.
func (NopHistoryObserver) ObserveSegmentSealed(string) {}

// ObserveEviction is a no-op.
func (NopHistoryObserver) ObserveEviction(string, uint64) {}

// ObserveDiskError is a no-op.
func (NopHistoryObserver) ObserveDiskError(string) {}

// ObserveSamplesDropped is a no-op.
func (NopHistoryObserver) ObserveSamplesDropped(string, uint64) {}

// QueryObserver records low-cardinality self-observability counters and
// histograms for PromQL query endpoints. Implementations must never record raw
// query strings, label values, or tenant identifiers.
type QueryObserver interface {
	ObserveQuery(endpoint, outcome string, dur time.Duration)
}

// NopQueryObserver discards all query self-observability observations.
type NopQueryObserver struct{}

var _ QueryObserver = NopQueryObserver{}

// ObserveQuery is a no-op.
func (NopQueryObserver) ObserveQuery(string, string, time.Duration) {}

// ForwardObserver records low-cardinality self-observability counters and
// histograms for Stage 4 Remote-Write forwarding. Implementations must never
// record target URLs, hostnames, downstream response bodies, or label values.
type ForwardObserver interface {
	ObserveForwardRequest(protocol, outcome string, dur time.Duration)
	ObserveForwardSeries(unchanged, mutated, dropped int)
	ObserveForwardBytes(protocol string, compressedBytes int)
}

// NopForwardObserver discards all forwarding self-observability observations.
type NopForwardObserver struct{}

var _ ForwardObserver = NopForwardObserver{}

// ObserveForwardRequest is a no-op.
func (NopForwardObserver) ObserveForwardRequest(string, string, time.Duration) {}

// ObserveForwardSeries is a no-op.
func (NopForwardObserver) ObserveForwardSeries(int, int, int) {}

// ObserveForwardBytes is a no-op.
func (NopForwardObserver) ObserveForwardBytes(string, int) {}

// ScrapeObserver records low-cardinality self-observability counters and
// histograms for active /metrics URL scraping. Implementations must never
// record target URLs, hostnames, or IPs.
type ScrapeObserver interface {
	ObserveScrape(mode, outcome string, dur time.Duration)
}

// NopScrapeObserver discards all scrape self-observability observations.
type NopScrapeObserver struct{}

var _ ScrapeObserver = NopScrapeObserver{}

// ObserveScrape is a no-op.
func (NopScrapeObserver) ObserveScrape(string, string, time.Duration) {}

// SnapshotObserver records catalogue snapshot export and import outcomes
// (#18). op is "export" or "import"; outcome is one of "ok", "too_large",
// "invalid", "conflict", "limit", "canceled", or "error". Implementations
// must never record file content, label values, or query strings.
type SnapshotObserver interface {
	ObserveSnapshotOperation(op, outcome string)
}

// NopSnapshotObserver discards all snapshot self-observability observations.
type NopSnapshotObserver struct{}

var _ SnapshotObserver = NopSnapshotObserver{}

// ObserveSnapshotOperation is a no-op.
func (NopSnapshotObserver) ObserveSnapshotOperation(string, string) {}

// HandleHealthz returns an HTTP handler serving unconditional liveness status
// and the stamped build version. If ver is empty, version.Version is used.
func HandleHealthz(ver string) http.HandlerFunc {
	if ver == "" {
		ver = version.Version
	}
	return func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{
			"status":  "ok",
			"version": ver,
		})
	}
}

// HandleReadyz returns an HTTP handler backed by r, responding with 200 OK
// while ready and 503 Service Unavailable once draining begins.
func HandleReadyz(r *Readiness) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if r.IsDraining() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"status": "draining",
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"status": "ready",
		})
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, "internal encode error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}
