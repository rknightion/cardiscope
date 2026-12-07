// SPDX-License-Identifier: Apache-2.0

package selfobs

import (
	"bytes"
	"cmp"
	"fmt"
	"io"
	"net/http"
	"runtime"
	rtmetrics "runtime/metrics"
	"slices"
	"strconv"
	"sync"
	"time"
)

const metricsContentType = "text/plain; version=0.0.4; charset=utf-8"

// snapshotOps and snapshotOutcomes are the op and outcome label values of
// cardiscope_snapshot_operations_total, sorted (#18).
var (
	snapshotOps      = []string{"export", "import"}
	snapshotOutcomes = []string{"canceled", "conflict", "error", "invalid", "limit", "ok", "too_large"} //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
)

// catalogueOverflowReasons are the reason label values of
// cardiscope_catalogue_overflow_records_total, sorted (#19).
var catalogueOverflowReasons = []string{
	"label_name_limit",
	"label_pair_limit",
	"metric_limit",
	"metric_series_limit",
	"series_limit",
	"string_memory",
}

var (
	durationBuckets             = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}
	durationBucketLabels        = []string{"0.001", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5"}
	queryDurationBuckets        = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15}
	queryDurationBucketLabels   = []string{"0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "15"}
	forwardDurationBuckets      = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20}
	forwardDurationBucketLabels = []string{"0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "20"}
	scrapeDurationBuckets       = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	scrapeDurationBucketLabels  = []string{"0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10"}
)

var (
	_ Observer         = (*Metrics)(nil)
	_ HistoryObserver  = (*Metrics)(nil)
	_ QueryObserver    = (*Metrics)(nil)
	_ ForwardObserver  = (*Metrics)(nil)
	_ ScrapeObserver   = (*Metrics)(nil)
	_ SnapshotObserver = (*Metrics)(nil)
)

// MetricsOptions configures live gauge callbacks for Metrics.
type MetricsOptions struct {
	ActiveSeries             func() int64
	HistoryDiskUsedBytes     func() int64
	HistoryDiskCapBytes      func() int64
	HistoryActiveBufferBytes func() int64
	HistoryQueriesInflight   func() int
	TLSCertExpiryUnixSeconds func() int64
	ForwardInflight          func() int
	ScrapeTargetsActive      func() int
	ScrapeInflight           func() int
	// CatalogueOverflowRecords returns refused series records by overflow
	// reason since start; only the fixed reasons are rendered.
	CatalogueOverflowRecords func() map[string]uint64
	// CatalogueOverflowMetrics returns the metrics overflowing at the last
	// catalogue sweep.
	CatalogueOverflowMetrics func() int
	// CatalogueOverflowSketches returns the overflow sketch slots in use.
	CatalogueOverflowSketches func() int
}

type requestKey struct {
	protocol string
	status   int
}

type queryKey struct {
	endpoint string
	outcome  string
}

type forwardRequestKey struct {
	protocol string
	outcome  string
}

type scrapeKey struct {
	mode    string
	outcome string
}

type snapshotKey struct {
	op      string
	outcome string
}

type durationHistogram struct {
	bounds []float64
	labels []string
	// counts[i] holds observations falling into bucket i (non-cumulative on write);
	// counts[len(bounds)] holds observations strictly greater than the
	// largest finite bound. Cumulative bucket totals are summed on scrape.
	counts []uint64
	count  uint64
	sum    float64
}

func newDurationHistogram(bounds []float64, labels []string) durationHistogram {
	return durationHistogram{
		bounds: bounds,
		labels: labels,
		counts: make([]uint64, len(bounds)+1),
	}
}

func (h *durationHistogram) observe(seconds float64) {
	if seconds < 0 {
		seconds = 0
	}
	idx := len(h.bounds)
	for i, upper := range h.bounds {
		if seconds <= upper {
			idx = i
			break
		}
	}
	h.counts[idx]++
	h.count++
	h.sum += seconds
}

func (h *durationHistogram) snapshot() durationHistogram {
	return durationHistogram{
		bounds: h.bounds,
		labels: h.labels,
		counts: slices.Clone(h.counts),
		count:  h.count,
		sum:    h.sum,
	}
}

// Metrics collects low-cardinality self-observability counters, histograms,
// and live gauges, and renders standard Prometheus 0.0.4 text exposition on
// GET /metrics. It never records incoming label values or tenant identifiers.
type Metrics struct {
	activeSeriesFn             func() int64
	historyDiskUsedBytesFn     func() int64
	historyDiskCapBytesFn      func() int64
	historyActiveBufferBytesFn func() int64
	historyQueriesInflightFn   func() int
	tlsCertExpiryUnixSecondsFn func() int64
	forwardInflightFn          func() int
	scrapeTargetsActiveFn      func() int
	scrapeInflightFn           func() int
	overflowRecordsFn          func() map[string]uint64
	overflowMetricsFn          func() int
	overflowSketchesFn         func() int

	mu                    sync.Mutex
	ingestRequests        map[requestKey]uint64
	ingestSamples         map[string]uint64
	ingestHistograms      map[string]uint64
	ingestDuration        durationHistogram
	predictDuration       durationHistogram
	historySegmentsSealed map[string]uint64
	historyEvictions      map[string]uint64
	historyDiskErrors     map[string]uint64
	historySamplesDropped map[string]uint64
	historyQueries        map[queryKey]uint64
	historyQueryDuration  durationHistogram
	tlsCertReloads        map[string]uint64
	forwardRequests       map[forwardRequestKey]uint64
	forwardDuration       durationHistogram
	forwardSeries         map[string]uint64
	forwardBytes          map[string]uint64
	scrapeRequests        map[scrapeKey]uint64
	scrapeDuration        durationHistogram
	snapshotOperations    map[snapshotKey]uint64
}

// NewMetrics constructs a Metrics collector implementing Observer,
// HistoryObserver, QueryObserver, ForwardObserver, ScrapeObserver, and
// SnapshotObserver.
func NewMetrics(opts MetricsOptions) *Metrics {
	snapshotOperations := make(map[snapshotKey]uint64, len(snapshotOps)*len(snapshotOutcomes))
	for _, op := range snapshotOps {
		for _, out := range snapshotOutcomes {
			snapshotOperations[snapshotKey{op: op, outcome: out}] = 0
		}
	}
	return &Metrics{
		activeSeriesFn:             opts.ActiveSeries,
		historyDiskUsedBytesFn:     opts.HistoryDiskUsedBytes,
		historyDiskCapBytesFn:      opts.HistoryDiskCapBytes,
		historyActiveBufferBytesFn: opts.HistoryActiveBufferBytes,
		historyQueriesInflightFn:   opts.HistoryQueriesInflight,
		tlsCertExpiryUnixSecondsFn: opts.TLSCertExpiryUnixSeconds,
		forwardInflightFn:          opts.ForwardInflight,
		scrapeTargetsActiveFn:      opts.ScrapeTargetsActive,
		scrapeInflightFn:           opts.ScrapeInflight,
		overflowRecordsFn:          opts.CatalogueOverflowRecords,
		overflowMetricsFn:          opts.CatalogueOverflowMetrics,
		overflowSketchesFn:         opts.CatalogueOverflowSketches,
		ingestRequests:             make(map[requestKey]uint64),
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
		ingestDuration:  newDurationHistogram(durationBuckets, durationBucketLabels),
		predictDuration: newDurationHistogram(durationBuckets, durationBucketLabels),
		historySegmentsSealed: map[string]uint64{
			"age":        0,
			"coalesce":   0,
			"spool_size": 0,
		},
		historyEvictions: map[string]uint64{
			"disk_cap":  0,
			"retention": 0,
		},
		historyDiskErrors: map[string]uint64{
			"evict": 0,
			"init":  0,
			"read":  0,
			"seal":  0,
		},
		historySamplesDropped: map[string]uint64{
			"disk_degraded":     0,
			"future_skew":       0,
			"out_of_window":     0,
			"overflow":          0,
			"seal_backpressure": 0,
			"series_cap":        0,
		},
		historyQueries:       make(map[queryKey]uint64),
		historyQueryDuration: newDurationHistogram(queryDurationBuckets, queryDurationBucketLabels),
		tlsCertReloads: map[string]uint64{
			"error": 0,
			"ok":    0,
		},
		forwardRequests: make(map[forwardRequestKey]uint64),
		forwardDuration: newDurationHistogram(forwardDurationBuckets, forwardDurationBucketLabels),
		forwardSeries: map[string]uint64{
			"dropped":             0,
			"forwarded_mutated":   0,
			"forwarded_unchanged": 0,
		},
		forwardBytes: map[string]uint64{
			"prw1": 0,
			"prw2": 0,
		},
		scrapeRequests:     make(map[scrapeKey]uint64),
		scrapeDuration:     newDurationHistogram(scrapeDurationBuckets, scrapeDurationBucketLabels),
		snapshotOperations: snapshotOperations,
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

// ObserveSegmentSealed records one sealed or coalesced history segment by reason.
func (m *Metrics) ObserveSegmentSealed(reason string) {
	if m == nil {
		return
	}
	r := normaliseSealReason(reason)
	m.mu.Lock()
	m.historySegmentsSealed[r]++
	m.mu.Unlock()
}

// ObserveEviction records n evicted history segments by reason.
func (m *Metrics) ObserveEviction(reason string, n uint64) {
	if m == nil || n == 0 {
		return
	}
	r := normaliseEvictionReason(reason)
	m.mu.Lock()
	m.historyEvictions[r] += n
	m.mu.Unlock()
}

// ObserveDiskError records one scratch-disk operation error by op.
func (m *Metrics) ObserveDiskError(op string) {
	if m == nil {
		return
	}
	o := normaliseDiskErrorOp(op)
	m.mu.Lock()
	m.historyDiskErrors[o]++
	m.mu.Unlock()
}

// ObserveSamplesDropped records n dropped history samples/histograms/exemplars by reason.
func (m *Metrics) ObserveSamplesDropped(reason string, n uint64) {
	if m == nil || n == 0 {
		return
	}
	r := normaliseDropReason(reason)
	m.mu.Lock()
	m.historySamplesDropped[r] += n
	m.mu.Unlock()
}

// ObserveQuery records one completed history or PromQL query by endpoint,
// outcome, and latency.
func (m *Metrics) ObserveQuery(endpoint, outcome string, dur time.Duration) {
	if m == nil {
		return
	}
	ep := normaliseQueryEndpoint(endpoint)
	out := normaliseQueryOutcome(outcome)
	m.mu.Lock()
	m.historyQueries[queryKey{endpoint: ep, outcome: out}]++
	m.historyQueryDuration.observe(dur.Seconds())
	m.mu.Unlock()
}

// ObserveTLSCertReload records one runtime TLS certificate reload attempt by result.
func (m *Metrics) ObserveTLSCertReload(result string) {
	if m == nil {
		return
	}
	r := normaliseTLSReloadResult(result)
	m.mu.Lock()
	m.tlsCertReloads[r]++
	m.mu.Unlock()
}

// ObserveForwardRequest records one Stage 4 forwarding request outcome and duration.
func (m *Metrics) ObserveForwardRequest(protocol, outcome string, dur time.Duration) {
	if m == nil {
		return
	}
	proto := normaliseForwardProtocol(protocol)
	out := normaliseForwardOutcome(outcome)
	m.mu.Lock()
	m.forwardRequests[forwardRequestKey{protocol: proto, outcome: out}]++
	m.forwardDuration.observe(dur.Seconds())
	m.mu.Unlock()
}

// ObserveForwardSeries records the disjoint partition of unchanged, mutated,
// and dropped series evaluated for Stage 4 forwarding.
func (m *Metrics) ObserveForwardSeries(unchanged, mutated, dropped int) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if unchanged > 0 {
		m.forwardSeries["forwarded_unchanged"] += uint64(unchanged)
	}
	if mutated > 0 {
		m.forwardSeries["forwarded_mutated"] += uint64(mutated)
	}
	if dropped > 0 {
		m.forwardSeries["dropped"] += uint64(dropped)
	}
	m.mu.Unlock()
}

// ObserveForwardBytes records compressed outbound wire bytes forwarded by protocol.
func (m *Metrics) ObserveForwardBytes(protocol string, compressedBytes int) {
	if m == nil || compressedBytes <= 0 {
		return
	}
	proto := normaliseForwardProtocol(protocol)
	m.mu.Lock()
	m.forwardBytes[proto] += uint64(compressedBytes)
	m.mu.Unlock()
}

// ObserveScrape records one completed active scrape attempt by mode, outcome,
// and latency using fixed low-cardinality labels.
func (m *Metrics) ObserveScrape(mode, outcome string, dur time.Duration) {
	if m == nil {
		return
	}
	md := normaliseScrapeMode(mode)
	out := normaliseScrapeOutcome(outcome)
	m.mu.Lock()
	m.scrapeRequests[scrapeKey{mode: md, outcome: out}]++
	m.scrapeDuration.observe(dur.Seconds())
	m.mu.Unlock()
}

// ObserveSnapshotOperation counts one snapshot export or import by its fixed
// outcome. An op outside {"export","import"} is dropped and an outcome
// outside the fixed set counts as "error", so no other value is rendered.
func (m *Metrics) ObserveSnapshotOperation(op, outcome string) {
	if m == nil || !slices.Contains(snapshotOps, op) {
		return
	}
	if !slices.Contains(snapshotOutcomes, outcome) {
		outcome = "error"
	}
	m.mu.Lock()
	m.snapshotOperations[snapshotKey{op: op, outcome: outcome}]++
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

type querySample struct {
	key   queryKey
	count uint64
}

type forwardRequestSample struct {
	key   forwardRequestKey
	count uint64
}

type scrapeSample struct {
	key   scrapeKey
	count uint64
}

type labelSample struct {
	label string
	count uint64
}

func snapshotCounterMap(src map[string]uint64) []labelSample {
	out := make([]labelSample, 0, len(src))
	for k, v := range src {
		out = append(out, labelSample{label: k, count: v})
	}
	return out
}

func sortLabelSamples(samples []labelSample) {
	slices.SortFunc(samples, func(a, b labelSample) int {
		return cmp.Compare(a.label, b.label)
	})
}

// WritePrometheus writes all runtime gauges and cardiscope_* metrics in
// deterministic Prometheus 0.0.4 text exposition format to w.
func (m *Metrics) WritePrometheus(w io.Writer) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	liveSample := []rtmetrics.Sample{{Name: "/gc/heap/live:bytes"}}
	rtmetrics.Read(liveSample)
	var heapLive uint64
	if liveSample[0].Value.Kind() == rtmetrics.KindUint64 {
		heapLive = liveSample[0].Value.Uint64()
	}
	goroutines := runtime.NumGoroutine()

	var activeSeries int64
	if m != nil && m.activeSeriesFn != nil {
		activeSeries = m.activeSeriesFn()
	}
	var historyDiskUsed int64
	if m != nil && m.historyDiskUsedBytesFn != nil {
		historyDiskUsed = m.historyDiskUsedBytesFn()
	}
	var historyDiskCap int64
	if m != nil && m.historyDiskCapBytesFn != nil {
		historyDiskCap = m.historyDiskCapBytesFn()
	}
	var historyActiveBuf int64
	if m != nil && m.historyActiveBufferBytesFn != nil {
		historyActiveBuf = m.historyActiveBufferBytesFn()
	}
	var historyQueriesInflight int
	if m != nil && m.historyQueriesInflightFn != nil {
		historyQueriesInflight = m.historyQueriesInflightFn()
	}
	var tlsCertExpiry int64
	if m != nil && m.tlsCertExpiryUnixSecondsFn != nil {
		tlsCertExpiry = m.tlsCertExpiryUnixSecondsFn()
	}
	var forwardInflight int
	if m != nil && m.forwardInflightFn != nil {
		forwardInflight = m.forwardInflightFn()
	}
	var scrapeTargetsActive int
	if m != nil && m.scrapeTargetsActiveFn != nil {
		scrapeTargetsActive = m.scrapeTargetsActiveFn()
	}
	var scrapeInflight int
	if m != nil && m.scrapeInflightFn != nil {
		scrapeInflight = m.scrapeInflightFn()
	}
	// Only the fixed overflow reasons are rendered, in this sorted order, so
	// no key the callback returns can reach the exposition.
	overflowRecords := make([]labelSample, len(catalogueOverflowReasons))
	var overflowRecordsSrc map[string]uint64
	if m != nil && m.overflowRecordsFn != nil {
		overflowRecordsSrc = m.overflowRecordsFn()
	}
	for i, reason := range catalogueOverflowReasons {
		overflowRecords[i] = labelSample{label: reason, count: overflowRecordsSrc[reason]}
	}
	var overflowMetrics, overflowSketches int
	if m != nil && m.overflowMetricsFn != nil {
		overflowMetrics = m.overflowMetricsFn()
	}
	if m != nil && m.overflowSketchesFn != nil {
		overflowSketches = m.overflowSketchesFn()
	}

	ingestH := newDurationHistogram(durationBuckets, durationBucketLabels)
	predictH := newDurationHistogram(durationBuckets, durationBucketLabels)
	queryH := newDurationHistogram(queryDurationBuckets, queryDurationBucketLabels)
	forwardH := newDurationHistogram(forwardDurationBuckets, forwardDurationBucketLabels)
	scrapeH := newDurationHistogram(scrapeDurationBuckets, scrapeDurationBucketLabels)

	var (
		reqs       []requestSample
		samples    []labelSample
		hists      []labelSample
		sealed     []labelSample
		evictions  []labelSample
		diskErrs   []labelSample
		dropped    []labelSample
		queries    []querySample
		tlsReloads []labelSample
		fwdReqs    []forwardRequestSample
		fwdSeries  []labelSample
		fwdBytes   []labelSample
		scrapes    []scrapeSample
		snapOps    = make([]uint64, len(snapshotOps)*len(snapshotOutcomes))
	)
	if m != nil {
		m.mu.Lock()
		reqs = make([]requestSample, 0, len(m.ingestRequests))
		for k, v := range m.ingestRequests {
			reqs = append(reqs, requestSample{key: k, count: v})
		}
		samples = snapshotCounterMap(m.ingestSamples)
		hists = snapshotCounterMap(m.ingestHistograms)
		sealed = snapshotCounterMap(m.historySegmentsSealed)
		evictions = snapshotCounterMap(m.historyEvictions)
		diskErrs = snapshotCounterMap(m.historyDiskErrors)
		dropped = snapshotCounterMap(m.historySamplesDropped)
		queries = make([]querySample, 0, len(m.historyQueries))
		for k, v := range m.historyQueries {
			queries = append(queries, querySample{key: k, count: v})
		}
		tlsReloads = snapshotCounterMap(m.tlsCertReloads)
		fwdReqs = make([]forwardRequestSample, 0, len(m.forwardRequests))
		for k, v := range m.forwardRequests {
			fwdReqs = append(fwdReqs, forwardRequestSample{key: k, count: v})
		}
		fwdSeries = snapshotCounterMap(m.forwardSeries)
		fwdBytes = snapshotCounterMap(m.forwardBytes)
		scrapes = make([]scrapeSample, 0, len(m.scrapeRequests))
		for k, v := range m.scrapeRequests {
			scrapes = append(scrapes, scrapeSample{key: k, count: v})
		}
		ingestH = m.ingestDuration.snapshot()
		predictH = m.predictDuration.snapshot()
		queryH = m.historyQueryDuration.snapshot()
		forwardH = m.forwardDuration.snapshot()
		scrapeH = m.scrapeDuration.snapshot()
		for i, op := range snapshotOps {
			for j, out := range snapshotOutcomes {
				snapOps[i*len(snapshotOutcomes)+j] = m.snapshotOperations[snapshotKey{op: op, outcome: out}]
			}
		}
		m.mu.Unlock()
	}

	slices.SortFunc(reqs, func(a, b requestSample) int {
		if c := cmp.Compare(a.key.protocol, b.key.protocol); c != 0 {
			return c
		}
		return cmp.Compare(a.key.status, b.key.status)
	})
	slices.SortFunc(queries, func(a, b querySample) int {
		if c := cmp.Compare(a.key.endpoint, b.key.endpoint); c != 0 {
			return c
		}
		return cmp.Compare(a.key.outcome, b.key.outcome)
	})
	slices.SortFunc(fwdReqs, func(a, b forwardRequestSample) int {
		if c := cmp.Compare(a.key.protocol, b.key.protocol); c != 0 {
			return c
		}
		return cmp.Compare(a.key.outcome, b.key.outcome)
	})
	slices.SortFunc(scrapes, func(a, b scrapeSample) int {
		if c := cmp.Compare(a.key.mode, b.key.mode); c != 0 {
			return c
		}
		return cmp.Compare(a.key.outcome, b.key.outcome)
	})
	sortLabelSamples(samples)
	sortLabelSamples(hists)
	sortLabelSamples(sealed)
	sortLabelSamples(evictions)
	sortLabelSamples(diskErrs)
	sortLabelSamples(dropped)
	sortLabelSamples(tlsReloads)
	sortLabelSamples(fwdSeries)
	sortLabelSamples(fwdBytes)

	_, _ = fmt.Fprintf(w, "# HELP go_memstats_heap_inuse_bytes Number of heap bytes that are in use.\n")
	_, _ = fmt.Fprintf(w, "# TYPE go_memstats_heap_inuse_bytes gauge\n")
	_, _ = fmt.Fprintf(w, "go_memstats_heap_inuse_bytes %d\n", ms.HeapInuse)

	_, _ = fmt.Fprintf(w, "# HELP go_gc_heap_live_bytes Heap memory occupied by live objects that were marked by the previous GC.\n")
	_, _ = fmt.Fprintf(w, "# TYPE go_gc_heap_live_bytes gauge\n")
	_, _ = fmt.Fprintf(w, "go_gc_heap_live_bytes %d\n", heapLive)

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
		_, _ = fmt.Fprintf(w, "cardiscope_ingest_samples_total{protocol=%q} %d\n", s.label, s.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_ingest_histograms_total Total number of ingested native histograms by protocol.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_ingest_histograms_total counter\n")
	for _, h := range hists {
		_, _ = fmt.Fprintf(w, "cardiscope_ingest_histograms_total{protocol=%q} %d\n", h.label, h.count)
	}

	writeHistogram(w, "cardiscope_ingest_duration_seconds", "Ingest request handling duration in seconds.", ingestH)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_active_series Current number of active captured series in the workspace.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_active_series gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_active_series %d\n", activeSeries)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_catalogue_overflow_records_total Total number of series records refused by the catalogue by overflow reason.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_catalogue_overflow_records_total counter\n")
	for _, r := range overflowRecords {
		_, _ = fmt.Fprintf(w, "cardiscope_catalogue_overflow_records_total{reason=%q} %d\n", r.label, r.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_catalogue_overflow_metrics Metrics with a refused series within the overflow window at the last catalogue sweep.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_catalogue_overflow_metrics gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_catalogue_overflow_metrics %d\n", overflowMetrics)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_catalogue_overflow_sketches Per-metric overflow sketch slots in use.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_catalogue_overflow_sketches gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_catalogue_overflow_sketches %d\n", overflowSketches)

	writeHistogram(w, "cardiscope_predict_duration_seconds", "Rule prediction evaluation duration in seconds.", predictH)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_history_disk_used_bytes Current scratch disk bytes used by rolling sample history.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_history_disk_used_bytes gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_history_disk_used_bytes %d\n", historyDiskUsed)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_history_disk_cap_bytes Effective global scratch disk byte cap for rolling sample history.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_history_disk_cap_bytes gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_history_disk_cap_bytes %d\n", historyDiskCap)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_history_active_buffer_bytes Estimated RAM bytes across all active history spools.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_history_active_buffer_bytes gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_history_active_buffer_bytes %d\n", historyActiveBuf)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_history_segments_sealed_total Total number of history segments sealed or coalesced by reason.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_history_segments_sealed_total counter\n")
	for _, s := range sealed {
		_, _ = fmt.Fprintf(w, "cardiscope_history_segments_sealed_total{reason=%q} %d\n", s.label, s.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_history_evictions_total Total number of history segments evicted by reason.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_history_evictions_total counter\n")
	for _, e := range evictions {
		_, _ = fmt.Fprintf(w, "cardiscope_history_evictions_total{reason=%q} %d\n", e.label, e.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_history_disk_errors_total Total number of history scratch-disk errors by operation.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_history_disk_errors_total counter\n")
	for _, d := range diskErrs {
		_, _ = fmt.Fprintf(w, "cardiscope_history_disk_errors_total{op=%q} %d\n", d.label, d.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_history_samples_dropped_total Total number of history samples, histograms, and exemplars dropped by reason.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_history_samples_dropped_total counter\n")
	for _, d := range dropped {
		_, _ = fmt.Fprintf(w, "cardiscope_history_samples_dropped_total{reason=%q} %d\n", d.label, d.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_history_queries_total Total number of history and PromQL queries by endpoint and outcome.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_history_queries_total counter\n")
	for _, q := range queries {
		_, _ = fmt.Fprintf(w, "cardiscope_history_queries_total{endpoint=%q,outcome=%q} %d\n", q.key.endpoint, q.key.outcome, q.count)
	}

	writeHistogram(w, "cardiscope_history_query_duration_seconds", "History and PromQL query execution duration in seconds.", queryH)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_history_queries_inflight Current number of admitted in-flight history and PromQL queries.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_history_queries_inflight gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_history_queries_inflight %d\n", historyQueriesInflight)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_tls_cert_expiry_timestamp_seconds Unix timestamp when the active TLS server certificate expires.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_tls_cert_expiry_timestamp_seconds gauge\n")
	if tlsCertExpiry > 0 {
		_, _ = fmt.Fprintf(w, "cardiscope_tls_cert_expiry_timestamp_seconds %d\n", tlsCertExpiry)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_tls_cert_reloads_total Total number of runtime TLS certificate reload attempts by result.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_tls_cert_reloads_total counter\n")
	for _, r := range tlsReloads {
		_, _ = fmt.Fprintf(w, "cardiscope_tls_cert_reloads_total{result=%q} %d\n", r.label, r.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_forward_requests_total Total number of downstream forwarding attempts by protocol and outcome.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_forward_requests_total counter\n")
	for _, fr := range fwdReqs {
		_, _ = fmt.Fprintf(w, "cardiscope_forward_requests_total{protocol=%q,outcome=%q} %d\n", fr.key.protocol, fr.key.outcome, fr.count)
	}

	writeHistogram(w, "cardiscope_forward_duration_seconds", "Downstream remote-write forwarding duration in seconds.", forwardH)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_forward_series_total Total number of series evaluated for forwarding by outcome.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_forward_series_total counter\n")
	for _, s := range fwdSeries {
		_, _ = fmt.Fprintf(w, "cardiscope_forward_series_total{outcome=%q} %d\n", s.label, s.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_forward_bytes_total Total number of compressed bytes forwarded downstream by protocol.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_forward_bytes_total counter\n")
	for _, b := range fwdBytes {
		_, _ = fmt.Fprintf(w, "cardiscope_forward_bytes_total{protocol=%q} %d\n", b.label, b.count)
	}

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_forward_inflight Current number of in-flight downstream remote-write requests.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_forward_inflight gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_forward_inflight %d\n", forwardInflight)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_scrape_requests_total Total number of active scrape attempts by mode and outcome.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_scrape_requests_total counter\n")
	for _, s := range scrapes {
		_, _ = fmt.Fprintf(w, "cardiscope_scrape_requests_total{mode=%q,outcome=%q} %d\n", s.key.mode, s.key.outcome, s.count)
	}

	writeHistogram(w, "cardiscope_scrape_duration_seconds", "Active scrape execution duration in seconds.", scrapeH)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_scrape_targets_active Current number of active interval scrape targets.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_scrape_targets_active gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_scrape_targets_active %d\n", scrapeTargetsActive)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_scrape_inflight Current number of admitted in-flight active scrapes.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_scrape_inflight gauge\n")
	_, _ = fmt.Fprintf(w, "cardiscope_scrape_inflight %d\n", scrapeInflight)

	_, _ = fmt.Fprintf(w, "# HELP cardiscope_snapshot_operations_total Total number of catalogue snapshot exports and imports by operation and outcome.\n")
	_, _ = fmt.Fprintf(w, "# TYPE cardiscope_snapshot_operations_total counter\n")
	for i, op := range snapshotOps {
		for j, out := range snapshotOutcomes {
			_, _ = fmt.Fprintf(w, "cardiscope_snapshot_operations_total{op=%q,outcome=%q} %d\n", op, out, snapOps[i*len(snapshotOutcomes)+j])
		}
	}
}

func writeHistogram(w io.Writer, name, help string, h durationHistogram) {
	_, _ = fmt.Fprintf(w, "# HELP %s %s\n", name, help)
	_, _ = fmt.Fprintf(w, "# TYPE %s histogram\n", name)
	var cumulative uint64
	for i, label := range h.labels {
		cumulative += h.counts[i]
		_, _ = fmt.Fprintf(w, "%s_bucket{le=%q} %d\n", name, label, cumulative)
	}
	cumulative += h.counts[len(h.bounds)]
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

func normaliseSealReason(r string) string {
	switch r {
	case "age", "spool_size", "coalesce":
		return r
	default:
		return "unknown"
	}
}

func normaliseEvictionReason(r string) string {
	switch r {
	case "disk_cap", "retention":
		return r
	default:
		return "unknown"
	}
}

func normaliseDiskErrorOp(op string) string {
	switch op {
	case "init", "seal", "read", "evict":
		return op
	default:
		return "unknown"
	}
}

func normaliseDropReason(r string) string {
	switch r {
	case "out_of_window", "future_skew", "disk_degraded", "seal_backpressure", "overflow", "series_cap":
		return r
	default:
		return "unknown"
	}
}

func normaliseQueryEndpoint(ep string) string {
	switch ep {
	case "query", "query_range", "series", "labels", "label_values", "exemplars", "metadata", "history_series":
		return ep
	default:
		return "unknown"
	}
}

func normaliseQueryOutcome(out string) string {
	switch out {
	case "ok", "bad_data", "limit", "timeout", "canceled", "error": //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
		return out
	default:
		return "unknown"
	}
}

func normaliseTLSReloadResult(r string) string {
	switch r {
	case "ok", "error":
		return r
	default:
		return "unknown"
	}
}

func normaliseScrapeMode(mode string) string {
	switch mode {
	case "once", "interval":
		return mode
	default:
		return "unknown"
	}
}

func normaliseForwardProtocol(p string) string {
	switch p {
	case "prw2", "prw1":
		return p
	default:
		return "unknown"
	}
}

func normaliseForwardOutcome(out string) string {
	switch out {
	case "ok", "all_dropped", "rate_limited", "downstream_5xx", "downstream_4xx", "timeout", "canceled", "downstream_error", "saturated": //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
		return out
	default:
		return "unknown"
	}
}

func normaliseScrapeOutcome(out string) string {
	switch out {
	case "ok", "blocked", "redirect_blocked", "timeout", "body_too_large", "unsupported_media_type", "parse_failed", "fetch_failed", "rate_limited", "canceled": //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
		return out
	default:
		return "unknown"
	}
}
