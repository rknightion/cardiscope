// SPDX-License-Identifier: Apache-2.0

package selfobs

import (
	"bytes"
	"cmp"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"time"
)

const metricsContentType = "text/plain; version=0.0.4; charset=utf-8"

var (
	durationBuckets      = [...]float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}
	durationBucketLabels = [...]string{"0.001", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5"}
)

var _ Observer = (*Metrics)(nil)

// MetricsOptions configures live gauge callbacks for Metrics.
type MetricsOptions struct {
	ActiveSeries   func() int64
	ActiveSessions func() int
}

type requestKey struct {
	protocol string
	status   int
}

type durationHistogram struct {
	// counts[i] holds observations falling into bucket i (non-cumulative on write);
	// counts[len(durationBuckets)] holds observations strictly greater than the
	// largest finite bound. Cumulative bucket totals are summed on scrape.
	counts [len(durationBuckets) + 1]uint64
	count  uint64
	sum    float64
}

func (h *durationHistogram) observe(seconds float64) {
	if seconds < 0 {
		seconds = 0
	}
	idx := len(durationBuckets)
	for i, upper := range durationBuckets {
		if seconds <= upper {
			idx = i
			break
		}
	}
	h.counts[idx]++
	h.count++
	h.sum += seconds
}

// Metrics collects low-cardinality self-observability counters, histograms,
// and live gauges, and renders standard Prometheus 0.0.4 text exposition on
// GET /metrics. It never records incoming label values or tenant identifiers.
type Metrics struct {
	activeSeriesFn   func() int64
	activeSessionsFn func() int

	mu               sync.Mutex
	ingestRequests   map[requestKey]uint64
	ingestSamples    map[string]uint64
	ingestHistograms map[string]uint64
	ingestDuration   durationHistogram
	predictDuration  durationHistogram
}

// NewMetrics constructs a Metrics collector implementing Observer.
func NewMetrics(opts MetricsOptions) *Metrics {
	return &Metrics{
		activeSeriesFn:   opts.ActiveSeries,
		activeSessionsFn: opts.ActiveSessions,
		ingestRequests:   make(map[requestKey]uint64),
		ingestSamples: map[string]uint64{
			"exposition": 0,
			"prw1":       0,
			"prw2":       0,
		},
		ingestHistograms: map[string]uint64{
			"exposition": 0,
			"prw1":       0,
			"prw2":       0,
		},
	}
}

// ObserveIngestRequest records one completed ingest HTTP request and its latency.
func (m *Metrics) ObserveIngestRequest(protocol string, status int, dur time.Duration) {
	if m == nil {
		return
	}
	proto := normaliseProtocol(protocol)
	if status < 0 || status > 999 {
		status = 0
	}
	m.mu.Lock()
	m.ingestRequests[requestKey{protocol: proto, status: status}]++
	m.ingestDuration.observe(dur.Seconds())
	m.mu.Unlock()
}

// ObserveIngestCounts adds recorded sample and histogram counts for protocol.
func (m *Metrics) ObserveIngestCounts(protocol string, samples, histograms uint64) {
	if m == nil {
		return
	}
	proto := normaliseProtocol(protocol)
	m.mu.Lock()
	m.ingestSamples[proto] += samples
	m.ingestHistograms[proto] += histograms
	m.mu.Unlock()
}

// ObservePredict records one rule-prediction evaluation duration.
func (m *Metrics) ObservePredict(dur time.Duration) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.predictDuration.observe(dur.Seconds())
	m.mu.Unlock()
}

// HandleMetrics returns an HTTP handler serving Prometheus text exposition 0.0.4.
func (m *Metrics) HandleMetrics() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		var buf bytes.Buffer
		m.WritePrometheus(&buf)
		w.Header().Set("Content-Type", metricsContentType)
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf.Bytes())
	}
}

type requestSample struct {
	key   requestKey
	count uint64
}

type protoSample struct {
	protocol string
	count    uint64
}

// WritePrometheus writes all runtime gauges and cardiscope_* metrics in
// deterministic Prometheus 0.0.4 text exposition format to w.
func (m *Metrics) WritePrometheus(w io.Writer) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	goroutines := runtime.NumGoroutine()

	var activeSeries int64
	if m != nil && m.activeSeriesFn != nil {
		activeSeries = m.activeSeriesFn()
	}
	var activeSessions int
	if m != nil && m.activeSessionsFn != nil {
		activeSessions = m.activeSessionsFn()
	}

	var (
		reqs     []requestSample
		samples  []protoSample
		hists    []protoSample
		ingestH  durationHistogram
		predictH durationHistogram
	)
	if m != nil {
		m.mu.Lock()
		reqs = make([]requestSample, 0, len(m.ingestRequests))
		for k, v := range m.ingestRequests {
			reqs = append(reqs, requestSample{key: k, count: v})
		}
		samples = make([]protoSample, 0, len(m.ingestSamples))
		for p, v := range m.ingestSamples {
			samples = append(samples, protoSample{protocol: p, count: v})
		}
		hists = make([]protoSample, 0, len(m.ingestHistograms))
		for p, v := range m.ingestHistograms {
			hists = append(hists, protoSample{protocol: p, count: v})
		}
		ingestH = m.ingestDuration
		predictH = m.predictDuration
		m.mu.Unlock()
	}

	slices.SortFunc(reqs, func(a, b requestSample) int {
		if c := cmp.Compare(a.key.protocol, b.key.protocol); c != 0 {
			return c
		}
		return cmp.Compare(a.key.status, b.key.status)
	})
	slices.SortFunc(samples, func(a, b protoSample) int {
		return cmp.Compare(a.protocol, b.protocol)
	})
	slices.SortFunc(hists, func(a, b protoSample) int {
		return cmp.Compare(a.protocol, b.protocol)
	})

	_, _ = fmt.Fprintf(w, "# HELP go_memstats_heap_inuse_bytes Number of heap bytes that are in use.\n")
	_, _ = fmt.Fprintf(w, "# TYPE go_memstats_heap_inuse_bytes gauge\n")
	_, _ = fmt.Fprintf(w, "go_memstats_heap_inuse_bytes %d\n", ms.HeapInuse)

	_, _ = fmt.Fprintf(w, "# HELP go_memstats_alloc_bytes Number of bytes allocated and still in use.\n")
	_, _ = fmt.Fprintf(w, "# TYPE go_memstats_alloc_bytes gauge\n")
	_, _ = fmt.Fprintf(w, "go_memstats_alloc_bytes %d\n", ms.Alloc)

	_, _ = fmt.Fprintf(w, "# HELP go_goroutines Number of goroutines that currently exist.\n")
	_, _ = fmt.Fprintf(w, "# TYPE go_goroutines gauge\n")
	_, _ = fmt.Fprintf(w, "go_goroutines %d\n", goroutines)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_ingest_requests_total Total number of ingest HTTP requests by protocol and status.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_ingest_requests_total counter\n")
	for _, r := range reqs {
		_, _ = fmt.Fprintf(w, "cardiscope_ingest_requests_total{protocol=%q,status=%q} %d\n",
			r.key.protocol, strconv.Itoa(r.key.status), r.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_ingest_samples_total Total number of ingested samples by protocol.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_ingest_samples_total counter\n")
	for _, s := range samples {
		_, _ = fmt.Fprintf(w, "cardiscope_ingest_samples_total{protocol=%q} %d\n", s.protocol, s.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_ingest_histograms_total Total number of ingested native histograms by protocol.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_ingest_histograms_total counter\n")
	for _, h := range hists {
		_, _ = fmt.Fprintf(w, "cardiscope_ingest_histograms_total{protocol=%q} %d\n", h.protocol, h.count)
	}

	writeHistogram(w, "cardiscope_ingest_duration_seconds", "Ingest request handling duration in seconds.", ingestH)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_active_series Current number of active captured series across all sessions.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_active_series gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_active_series %d\n", activeSeries)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_active_sessions Current number of active in-memory sessions.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_active_sessions gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_active_sessions %d\n", activeSessions)

	writeHistogram(w, "cardiscope_predict_duration_seconds", "Rule prediction evaluation duration in seconds.", predictH)
}

func writeHistogram(w io.Writer, name, help string, h durationHistogram) {
	_, _ = fmt.Fprintf(w, "# HELP %s %s\n", name, help)
	_, _ = fmt.Fprintf(w, "# TYPE %s histogram\n", name)
	var cumulative uint64
	for i, label := range durationBucketLabels {
		cumulative += h.counts[i]
		_, _ = fmt.Fprintf(w, "%s_bucket{le=%q} %d\n", name, label, cumulative)
	}
	cumulative += h.counts[len(durationBuckets)]
	_, _ = fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n", name, cumulative)
	_, _ = fmt.Fprintf(w, "%s_sum %s\n", name, strconv.FormatFloat(h.sum, 'g', -1, 64))
	_, _ = fmt.Fprintf(w, "%s_count %d\n", name, h.count)
}

func normaliseProtocol(p string) string {
	switch p {
	case "prw2", "prw1", "exposition", "unknown":
		return p
	default:
		return "unknown"
	}
}
