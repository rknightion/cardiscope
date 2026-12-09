// Command capture seeds a local cardiscope instance with deterministic demo
// metrics (counters, gauges, classic histograms, and PRW 2.0 native histograms
// with exemplars) and optionally applies the walkthrough drop rules.
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"slices"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"
)

const prw2ContentType = "application/x-protobuf;proto=io.prometheus.write.v2.Request"

type metricType int32

const (
	metricTypeCounter   metricType = 1
	metricTypeGauge     metricType = 2
	metricTypeHistogram metricType = 3
)

type labelPair struct {
	Name  string
	Value string
}

type bucketSpan struct {
	Offset int32
	Length uint32
}

type nativeHistSample struct {
	TimestampMs    int64
	StartTimestamp int64
	Schema         int32
	ZeroThreshold  float64
	CountInt       uint64
	ZeroCountInt   uint64
	Sum            float64
	PositiveSpans  []bucketSpan
	PositiveDeltas []int64
	ResetHint      int32
}

type exemplarSample struct {
	Labels      []labelPair
	Value       float64
	TimestampMs int64
}

type floatSample struct {
	Value          float64
	TimestampMs    int64
	StartTimestamp int64
}

type prw2Series struct {
	Labels     []labelPair
	Type       metricType
	Help       string
	Unit       string
	Samples    []floatSample
	Histograms []nativeHistSample
	Exemplars  []exemplarSample
}

type symbolTable struct {
	idx  map[string]uint32
	syms []string
}

func newSymbolTable() *symbolTable {
	return &symbolTable{
		idx:  map[string]uint32{"": 0},
		syms: []string{""},
	}
}

func (st *symbolTable) intern(s string) uint32 {
	if i, ok := st.idx[s]; ok {
		return i
	}
	i := uint32(len(st.syms)) //nolint:gosec // symbol table stays well within uint32
	st.idx[s] = i
	st.syms = append(st.syms, s)
	return i
}

func encodePRW2Snappy(series []prw2Series) []byte {
	st := newSymbolTable()
	tsPayloads := make([][]byte, 0, len(series))
	for i := range series {
		tsPayloads = append(tsPayloads, encodePRW2TimeSeries(st, &series[i]))
	}
	var out []byte
	for _, sym := range st.syms {
		out = protowire.AppendTag(out, 4, protowire.BytesType)
		out = protowire.AppendString(out, sym)
	}
	for _, ts := range tsPayloads {
		out = protowire.AppendTag(out, 5, protowire.BytesType)
		out = protowire.AppendBytes(out, ts)
	}
	return snappy.Encode(nil, out)
}

func encodePRW2TimeSeries(st *symbolTable, s *prw2Series) []byte {
	var out []byte
	sorted := slices.Clone(s.Labels)
	slices.SortFunc(sorted, func(a, b labelPair) int {
		return cmp.Compare(a.Name, b.Name)
	})
	var refs []byte
	for _, lp := range sorted {
		refs = protowire.AppendVarint(refs, uint64(st.intern(lp.Name)))
		refs = protowire.AppendVarint(refs, uint64(st.intern(lp.Value)))
	}
	if len(refs) > 0 {
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, refs)
	}
	for _, smp := range s.Samples {
		var sb []byte
		if smp.Value != 0 || math.IsNaN(smp.Value) || math.Signbit(smp.Value) {
			sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
			sb = protowire.AppendFixed64(sb, math.Float64bits(smp.Value))
		}
		if smp.TimestampMs != 0 {
			sb = protowire.AppendTag(sb, 2, protowire.VarintType)
			sb = protowire.AppendVarint(sb, uint64(smp.TimestampMs)) //nolint:gosec // protobuf int64 wire encoding
		}
		if smp.StartTimestamp != 0 {
			sb = protowire.AppendTag(sb, 4, protowire.VarintType)
			sb = protowire.AppendVarint(sb, uint64(smp.StartTimestamp)) //nolint:gosec // protobuf int64 wire encoding
		}
		out = protowire.AppendTag(out, 2, protowire.BytesType)
		out = protowire.AppendBytes(out, sb)
	}
	for i := range s.Histograms {
		hb := encodePRW2Histogram(&s.Histograms[i])
		out = protowire.AppendTag(out, 3, protowire.BytesType)
		out = protowire.AppendBytes(out, hb)
	}
	for i := range s.Exemplars {
		eb := encodePRW2Exemplar(st, &s.Exemplars[i])
		out = protowire.AppendTag(out, 4, protowire.BytesType)
		out = protowire.AppendBytes(out, eb)
	}
	if s.Type != 0 {
		var mb []byte
		mb = protowire.AppendTag(mb, 1, protowire.VarintType)
		mb = protowire.AppendVarint(mb, uint64(s.Type)) //nolint:gosec // enum value is positive
		if s.Help != "" {
			mb = protowire.AppendTag(mb, 2, protowire.VarintType)
			mb = protowire.AppendVarint(mb, uint64(st.intern(s.Help)))
		}
		if s.Unit != "" {
			mb = protowire.AppendTag(mb, 4, protowire.VarintType)
			mb = protowire.AppendVarint(mb, uint64(st.intern(s.Unit)))
		}
		out = protowire.AppendTag(out, 5, protowire.BytesType)
		out = protowire.AppendBytes(out, mb)
	}
	return out
}

func encodePRW2Histogram(h *nativeHistSample) []byte {
	var out []byte
	out = protowire.AppendTag(out, 1, protowire.VarintType)
	out = protowire.AppendVarint(out, h.CountInt)
	out = protowire.AppendTag(out, 3, protowire.Fixed64Type)
	out = protowire.AppendFixed64(out, math.Float64bits(h.Sum))
	if h.Schema != 0 {
		out = protowire.AppendTag(out, 4, protowire.VarintType)
		out = protowire.AppendVarint(out, protowire.EncodeZigZag(int64(h.Schema)))
	}
	if h.ZeroThreshold != 0 {
		out = protowire.AppendTag(out, 5, protowire.Fixed64Type)
		out = protowire.AppendFixed64(out, math.Float64bits(h.ZeroThreshold))
	}
	if h.ZeroCountInt != 0 {
		out = protowire.AppendTag(out, 6, protowire.VarintType)
		out = protowire.AppendVarint(out, h.ZeroCountInt)
	}
	for _, sp := range h.PositiveSpans {
		var sb []byte
		if sp.Offset != 0 {
			sb = protowire.AppendTag(sb, 1, protowire.VarintType)
			sb = protowire.AppendVarint(sb, protowire.EncodeZigZag(int64(sp.Offset)))
		}
		if sp.Length != 0 {
			sb = protowire.AppendTag(sb, 2, protowire.VarintType)
			sb = protowire.AppendVarint(sb, uint64(sp.Length))
		}
		out = protowire.AppendTag(out, 11, protowire.BytesType)
		out = protowire.AppendBytes(out, sb)
	}
	if len(h.PositiveDeltas) > 0 {
		var db []byte
		for _, d := range h.PositiveDeltas {
			db = protowire.AppendVarint(db, protowire.EncodeZigZag(d))
		}
		out = protowire.AppendTag(out, 12, protowire.BytesType)
		out = protowire.AppendBytes(out, db)
	}
	if h.ResetHint != 0 {
		out = protowire.AppendTag(out, 14, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(h.ResetHint)) //nolint:gosec // enum value is non-negative
	}
	if h.TimestampMs != 0 {
		out = protowire.AppendTag(out, 15, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(h.TimestampMs)) //nolint:gosec // protobuf int64 wire encoding
	}
	return out
}

func encodePRW2Exemplar(st *symbolTable, e *exemplarSample) []byte {
	var out []byte
	sorted := slices.Clone(e.Labels)
	slices.SortFunc(sorted, func(a, b labelPair) int {
		return cmp.Compare(a.Name, b.Name)
	})
	var refs []byte
	for _, lp := range sorted {
		refs = protowire.AppendVarint(refs, uint64(st.intern(lp.Name)))
		refs = protowire.AppendVarint(refs, uint64(st.intern(lp.Value)))
	}
	if len(refs) > 0 {
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, refs)
	}
	out = protowire.AppendTag(out, 2, protowire.Fixed64Type)
	out = protowire.AppendFixed64(out, math.Float64bits(e.Value))
	if e.TimestampMs != 0 {
		out = protowire.AppendTag(out, 3, protowire.VarintType)
		out = protowire.AppendVarint(out, uint64(e.TimestampMs)) //nolint:gosec // protobuf int64 wire encoding
	}
	return out
}

func validateLocalBaseURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid base URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("unsupported URL scheme %q", u.Scheme)
	}
	host := u.Hostname()
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return "", fmt.Errorf("refusing non-loopback target host %q", host)
	}
	return u.Scheme + "://" + u.Host, nil
}

func postPRW2(ctx context.Context, client *http.Client, writeURL string, batch []prw2Series) error {
	body := encodePRW2Snappy(batch)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, writeURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", prw2ContentType)
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "2.0.0")
	resp, err := client.Do(req) //nolint:gosec // target validated as loopback by validateLocalBaseURL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("write failed: HTTP %d: %s", resp.StatusCode, string(b))
	}
	return nil
}

func applyRules(ctx context.Context, client *http.Client, baseURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/v1/rules", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req) //nolint:gosec // target validated as loopback by validateLocalBaseURL
	if err != nil {
		return err
	}
	etag := resp.Header.Get("ETag")
	_ = resp.Body.Close()

	payload := map[string]any{
		"schema_version": 1,
		"rules": []map[string]any{
			{
				"id":         "r1-drop-debug",
				"kind":       "drop_metric",
				"enabled":    true,
				"metric":     "worker_debug_events_total",
				"match_type": "exact",
				"comment":    "Drop high-volume worker debug counters before remote write",
			},
			{
				"id":           "r2-drop-pod-uid",
				"kind":         "drop_metric_label",
				"enabled":      true,
				"metric":       "api_gateway_requests_total",
				"match_type":   "exact",
				"label":        "pod_uid",
				"aggregations": []string{"sum:counter"},
				"comment":      "Remove ephemeral pod_uid label causing cardinality explosion",
			},
			{
				"id":      "r3-drop-replica-hash",
				"kind":    "drop_label",
				"enabled": true,
				"regex":   "replica_hash",
				"comment": "Drop redundant replica_hash label across all services",
			},
			{
				"id":      "r4-drop-canary",
				"kind":    "drop_series",
				"enabled": true,
				"label":   "env",
				"regex":   "staging-canary",
				"comment": "Exclude temporary staging-canary traffic from paid storage",
			},
		},
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal rules: %w", err)
	}
	putReq, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/api/v1/rules", bytes.NewReader(b))
	if err != nil {
		return err
	}
	putReq.Header.Set("Content-Type", "application/json")
	putReq.Header.Set("X-Cardiscope-CSRF", "1")
	if etag != "" {
		putReq.Header.Set("If-Match", etag)
	}
	putResp, err := client.Do(putReq) //nolint:gosec // target validated as loopback by validateLocalBaseURL
	if err != nil {
		return err
	}
	defer func() { _ = putResp.Body.Close() }()
	if putResp.StatusCode < 200 || putResp.StatusCode >= 300 {
		rb, _ := io.ReadAll(putResp.Body)
		return fmt.Errorf("PUT /api/v1/rules failed: HTTP %d: %s", putResp.StatusCode, string(rb))
	}
	return nil
}

func main() {
	rawURL := flag.String("url", "http://127.0.0.1:18080", "local cardiscope base URL")
	mode := flag.String("mode", "seed", "seed or apply-rules")
	flag.Parse()

	baseURL, err := validateLocalBaseURL(*rawURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	ctx := context.Background()
	client := &http.Client{Timeout: 30 * time.Second}

	if *mode == "apply-rules" {
		if err := applyRules(ctx, client, baseURL); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("Rules applied successfully.")
		return
	}

	writeURL := baseURL + "/api/v1/write"
	now := time.Now().Truncate(15 * time.Second)
	const ticks = 40 // 40 * 30s = 20 minutes of history
	const step = 30 * time.Second
	startTs := now.Add(-time.Duration(ticks) * step).UnixMilli()

	type seriesSpec struct {
		labels []labelPair
		mtype  metricType
		help   string
		unit   string
		kind   string // "counter", "gauge", "native_hist"
		base   float64
		amp    float64
		phase  float64
	}

	var specs []seriesSpec

	// 1. api_gateway_requests_total (Counter) - 1,280 series with high-cardinality pod_uid.
	services := []string{"gateway", "checkout", "payments", "catalogue"}
	statuses := []string{"200", "500"}
	envs := []string{"prod", "staging-canary"}
	regions := []string{"eu-west-1", "us-east-1"}
	replicas := []string{"r-a1", "r-b2"}

	podIdx := 0
	for si, svc := range services {
		for _, status := range statuses {
			for ei, env := range envs {
				for ri, reg := range regions {
					for p := range 40 {
						uid := fmt.Sprintf("pod-%s-%02x%02x", svc[:3], (p+si*7)%256, (p*13+ei*3+ri)%256)
						rateBase := 45.0 + float64(si)*18.0
						if status == "500" {
							rateBase = 1.8 + float64(si)*0.5
						}
						if env == "staging-canary" {
							rateBase *= 0.25
						}
						specs = append(specs, seriesSpec{
							labels: []labelPair{
								{Name: "__name__", Value: "api_gateway_requests_total"},
								{Name: "service", Value: svc},
								{Name: "status", Value: status},
								{Name: "env", Value: env},
								{Name: "region", Value: reg},
								{Name: "pod_uid", Value: uid},
							},
							mtype: metricTypeCounter,
							help:  "Total HTTP requests handled by API gateway services",
							kind:  "counter",
							base:  rateBase,
							amp:   rateBase * 0.35,
							phase: float64(podIdx) * 0.17,
						})
						podIdx++
					}
				}
			}
		}
	}

	// 2. worker_debug_events_total (Counter) - 480 noisy debug series to drop completely.
	stages := []string{"parse", "enrich", "flush", "retry"}
	for stIdx, st := range stages {
		for sh := range 120 {
			specs = append(specs, seriesSpec{
				labels: []labelPair{
					{Name: "__name__", Value: "worker_debug_events_total"},
					{Name: "job", Value: "worker-debug"},
					{Name: "stage", Value: st},
					{Name: "debug_shard", Value: fmt.Sprintf("shard-%03d", sh)},
					{Name: "env", Value: "prod"},
				},
				mtype: metricTypeCounter,
				help:  "Verbose per-shard worker debug events",
				kind:  "counter",
				base:  12.0 + float64(stIdx)*4.0,
				amp:   5.0,
				phase: float64(sh) * 0.2,
			})
		}
	}

	// 3. http_request_duration_seconds (PRW 2.0 Native Histogram + Exemplars) - 160 series.
	routes := []string{"/v1/orders", "/v1/items", "/v1/charge", "/v1/search"}
	for si, svc := range services {
		for rtIdx, route := range routes {
			for _, reg := range regions {
				for _, env := range envs {
					for _, rep := range []string{"r-a1", "r-b2", "r-c3"} {
						if si%2 == 0 && rep == "r-c3" {
							continue
						}
						specs = append(specs, seriesSpec{
							labels: []labelPair{
								{Name: "__name__", Value: "http_request_duration_seconds"},
								{Name: "service", Value: svc},
								{Name: "route", Value: route},
								{Name: "region", Value: reg},
								{Name: "env", Value: env},
								{Name: "replica_hash", Value: rep},
							},
							mtype: metricTypeHistogram,
							help:  "Native exponential histogram of HTTP request latency",
							unit:  "seconds",
							kind:  "native_hist",
							base:  0.08 + float64(si)*0.03 + float64(rtIdx)*0.02,
							amp:   0.04,
							phase: float64(si+rtIdx) * 0.7,
						})
					}
				}
			}
		}
	}

	// 4. checkout_latency_seconds_bucket (Classic Histogram) - 168 series.
	leBuckets := []string{"0.05", "0.1", "0.25", "0.5", "1.0", "2.5", "+Inf"}
	rails := []string{"card", "bank", "wallet"}
	for rIdx, rail := range rails {
		for _, reg := range regions {
			for _, env := range envs {
				for _, rep := range replicas {
					for bIdx, le := range leBuckets {
						specs = append(specs, seriesSpec{
							labels: []labelPair{
								{Name: "__name__", Value: "checkout_latency_seconds_bucket"},
								{Name: "service", Value: "checkout"},
								{Name: "payment_rail", Value: rail},
								{Name: "region", Value: reg},
								{Name: "env", Value: env},
								{Name: "replica_hash", Value: rep},
								{Name: "le", Value: le},
							},
							mtype: metricTypeHistogram,
							help:  "Classic histogram buckets for checkout processing latency",
							unit:  "seconds",
							kind:  "counter",
							base:  float64(bIdx+1) * (8.0 + float64(rIdx)*3.0),
							amp:   3.0,
							phase: float64(rIdx+bIdx) * 0.4,
						})
					}
				}
			}
		}
	}

	// 5. queue_depth_messages (Gauge) - 120 series.
	queues := []string{"orders", "webhooks", "emails", "indexing", "audit"}
	clusters := []string{"eu-a", "us-a"}
	for qIdx, q := range queues {
		for _, cl := range clusters {
			for _, env := range envs {
				for r := range 6 {
					specs = append(specs, seriesSpec{
						labels: []labelPair{
							{Name: "__name__", Value: "queue_depth_messages"},
							{Name: "queue", Value: q},
							{Name: "cluster", Value: cl},
							{Name: "env", Value: env},
							{Name: "replica_hash", Value: fmt.Sprintf("r-%02d", r+1)},
						},
						mtype: metricTypeGauge,
						help:  "Current pending messages in each background worker queue",
						kind:  "gauge",
						base:  140.0 + float64(qIdx)*95.0 + float64(r)*18.0,
						amp:   65.0 + float64(qIdx)*25.0,
						phase: float64(qIdx)*0.9 + float64(r)*0.35,
					})
				}
			}
		}
	}

	// 6. db_pool_connections_active (Gauge) - 64 series.
	dbs := []string{"orders-primary", "orders-replica", "catalogue-rw", "sessions"}
	states := []string{"active", "idle"}
	for dIdx, db := range dbs {
		for sIdx, st := range states {
			for _, reg := range regions {
				for _, env := range envs {
					for _, rep := range replicas {
						specs = append(specs, seriesSpec{
							labels: []labelPair{
								{Name: "__name__", Value: "db_pool_connections_active"},
								{Name: "db", Value: db},
								{Name: "state", Value: st},
								{Name: "region", Value: reg},
								{Name: "env", Value: env},
								{Name: "replica_hash", Value: rep},
							},
							mtype: metricTypeGauge,
							help:  "Active database connection pool usage",
							kind:  "gauge",
							base:  24.0 + float64(dIdx)*12.0 + float64(sIdx)*8.0,
							amp:   10.0,
							phase: float64(dIdx+sIdx) * 0.6,
						})
					}
				}
			}
		}
	}

	// 7. cache_hit_ratio (Gauge) - 48 series.
	caches := []string{"product-catalogue", "rate-limiter", "auth-jwks"}
	tiers := []string{"l1", "l2"}
	for cIdx, c := range caches {
		for _, tier := range tiers {
			for _, reg := range regions {
				for _, env := range envs {
					for _, rep := range replicas {
						specs = append(specs, seriesSpec{
							labels: []labelPair{
								{Name: "__name__", Value: "cache_hit_ratio"},
								{Name: "cache", Value: c},
								{Name: "tier", Value: tier},
								{Name: "region", Value: reg},
								{Name: "env", Value: env},
								{Name: "replica_hash", Value: rep},
							},
							mtype: metricTypeGauge,
							help:  "Cache hit ratio across edge and service caches",
							kind:  "gauge",
							base:  0.88 + float64(cIdx)*0.03,
							amp:   0.04,
							phase: float64(cIdx) * 1.1,
						})
					}
				}
			}
		}
	}

	// 8. process_cpu_seconds_total (Counter) - 24 prod-only series (stays KEPT).
	for si, svc := range services {
		for h := range 3 {
			for _, reg := range regions {
				specs = append(specs, seriesSpec{
					labels: []labelPair{
						{Name: "__name__", Value: "process_cpu_seconds_total"},
						{Name: "service", Value: svc},
						{Name: "instance", Value: fmt.Sprintf("198.51.100.%d:9100", 10+si*10+h)},
						{Name: "region", Value: reg},
						{Name: "env", Value: "prod"},
					},
					mtype: metricTypeCounter,
					help:  "Total user and system CPU time spent in seconds",
					unit:  "seconds",
					kind:  "counter",
					base:  6.0 + float64(si)*2.5,
					amp:   1.5,
					phase: float64(si+h) * 0.5,
				})
			}
		}
	}

	// 9. billing_jobs_failed_total (Counter) - 24 series.
	reasons := []string{"timeout", "declined", "rate_limited"}
	for rIdx, reason := range reasons {
		for _, reg := range regions {
			for _, env := range envs {
				for _, rep := range replicas {
					specs = append(specs, seriesSpec{
						labels: []labelPair{
							{Name: "__name__", Value: "billing_jobs_failed_total"},
							{Name: "reason", Value: reason},
							{Name: "region", Value: reg},
							{Name: "env", Value: env},
							{Name: "replica_hash", Value: rep},
						},
						mtype: metricTypeCounter,
						help:  "Failed billing jobs by failure reason",
						kind:  "counter",
						base:  0.8 + float64(rIdx)*0.4,
						amp:   0.5,
						phase: float64(rIdx) * 0.8,
					})
				}
			}
		}
	}

	fmt.Printf("Seeding %d series over %d ticks into %s...\n", len(specs), ticks, writeURL)
	acc := make([]float64, len(specs))

	for t := range ticks {
		ts := now.Add(-time.Duration(ticks-1-t) * step).UnixMilli()
		theta := float64(t) / float64(ticks) * 2.0 * math.Pi
		batch := make([]prw2Series, 0, len(specs))

		for i, sp := range specs {
			s := prw2Series{
				Labels: sp.labels,
				Type:   sp.mtype,
				Help:   sp.help,
				Unit:   sp.unit,
			}
			wave := math.Sin(theta*1.5+sp.phase) + 0.35*math.Cos(theta*3.0+sp.phase*0.5)
			switch sp.kind {
			case "counter":
				delta := math.Max(0.1, sp.base+sp.amp*wave)
				acc[i] += delta
				s.Samples = []floatSample{{
					Value:          math.Round(acc[i]*100) / 100,
					TimestampMs:    ts,
					StartTimestamp: startTs,
				}}
			case "gauge":
				val := math.Max(0, sp.base+sp.amp*wave)
				s.Samples = []floatSample{{
					Value:       math.Round(val*1000) / 1000,
					TimestampMs: ts,
				}}
			case "native_hist":
				cDelta := uint64(math.Max(16, 90+35*wave))
				acc[i] += float64(cDelta)
				scale := int64(math.Max(2, acc[i]/40.0))
				tailBoost := int64(math.Max(1, (sp.base*35.0)+(wave+1.5)*4.0))
				counts := []int64{
					scale * 3,
					scale * 6,
					scale * 10,
					scale * 9,
					scale*5 + tailBoost*int64(t+1)/4,
					scale*2 + tailBoost*int64(t+1)/5,
					scale + tailBoost*int64(t+1)/8,
					1 + tailBoost*int64(t+1)/12,
				}
				deltas := make([]int64, len(counts))
				var sumBuckets uint64
				var prev int64
				for bi, c := range counts {
					deltas[bi] = c - prev
					prev = c
					sumBuckets += uint64(c) //nolint:gosec // counts are strictly positive
				}
				zeroCount := uint64(scale) //nolint:gosec // scale >= 2
				totalCount := sumBuckets + zeroCount
				avgLat := math.Max(0.01, sp.base+sp.amp*0.5*wave)
				offset := int32(-14 + int(sp.base*25)) //nolint:gosec // bounded small offset
				s.Histograms = []nativeHistSample{{
					TimestampMs:    ts,
					StartTimestamp: startTs,
					Schema:         2,
					ZeroThreshold:  0.001,
					CountInt:       totalCount,
					ZeroCountInt:   zeroCount,
					Sum:            float64(totalCount) * avgLat,
					PositiveSpans:  []bucketSpan{{Offset: offset, Length: uint32(len(counts))}}, //nolint:gosec // len(counts) == 8
					PositiveDeltas: deltas,
				}}
				if t >= ticks-4 && i%3 == 0 {
					s.Exemplars = []exemplarSample{{
						Labels: []labelPair{
							{Name: "trace_id", Value: fmt.Sprintf("4bf92f3577b34da6a3ce929d%08x", i*100+t)},
						},
						Value:       math.Round((avgLat*2.1)*1000) / 1000,
						TimestampMs: ts,
					}}
				}
			}
			batch = append(batch, s)
		}

		for start := 0; start < len(batch); start += 600 {
			end := min(start+600, len(batch))
			if err := postPRW2(ctx, client, writeURL, batch[start:end]); err != nil {
				fmt.Fprintf(os.Stderr, "tick %d chunk %d error: %v\n", t, start, err)
				os.Exit(1)
			}
		}
	}
	fmt.Println("Seeding complete.")
}
