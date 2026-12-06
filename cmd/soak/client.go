// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// apiClient talks to a running cardiscope container over HTTP.
type apiClient struct {
	baseURL    string
	adminToken string
	httpClient *http.Client
}

func newAPIClient(baseURL, adminToken string) *apiClient {
	return &apiClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		adminToken: adminToken,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     60 * time.Second,
			},
		},
	}
}

// waitReady polls GET /readyz until it returns HTTP 200 or ctx expires.
func (c *apiClient) waitReady(ctx context.Context) error {
	deadline := time.NewTicker(200 * time.Millisecond)
	defer deadline.Stop()
	var lastErr error
	for {
		status, err := c.readyz(ctx)
		if err == nil && status == http.StatusOK {
			return nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("readyz status %d", status)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cardiscope not ready: %w (last: %w)", ctx.Err(), lastErr)
		case <-deadline.C:
		}
	}
}

func (c *apiClient) readyz(ctx context.Context) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/readyz", nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

type createSessionReq struct {
	ID         string `json:"id"`
	TTLSeconds *int   `json:"ttl_seconds,omitempty"`
}

type createSessionResp struct {
	Session struct {
		ID string `json:"id"`
	} `json:"session"`
	IngestToken  string `json:"ingest_token"`
	SessionToken string `json:"session_token"`
}

func (c *apiClient) createSession(ctx context.Context, id string, ttlSeconds int) (createSessionResp, error) {
	body, err := json.Marshal(createSessionReq{ID: id, TTLSeconds: &ttlSeconds})
	if err != nil {
		return createSessionResp{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/sessions", bytes.NewReader(body))
	if err != nil {
		return createSessionResp{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.adminToken)
	} else {
		req.Header.Set("X-Cardiscope-CSRF", "1")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return createSessionResp{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return createSessionResp{}, err
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return createSessionResp{}, fmt.Errorf("create session %q: status %d: %s", id, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out createSessionResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return createSessionResp{}, fmt.Errorf("decode create session %q: %w", id, err)
	}
	return out, nil
}

type summaryHistory struct {
	Enabled                    bool   `json:"enabled"`
	StorageMode                string `json:"storage_mode"`
	ConfiguredRetentionSeconds int64  `json:"configured_retention_seconds"`
	EffectiveRetentionStartMs  *int64 `json:"effective_retention_start_ms"`
	EffectiveRetentionSeconds  int64  `json:"effective_retention_seconds"`
	DiskUsedBytes              int64  `json:"disk_used_bytes"`
	DiskCapBytes               int64  `json:"disk_cap_bytes"`
	DiskCapEvictionsTotal      uint64 `json:"disk_cap_evictions_total"`
	TruncatedByDiskCap         bool   `json:"truncated_by_disk_cap"`
	DegradedDiskError          string `json:"degraded_disk_error"`
	SegmentCount               int    `json:"segment_count"`
}

type summaryResp struct {
	Session struct {
		ID             string `json:"id"`
		CapturedSeries int64  `json:"captured_series"`
		MetricCount    int    `json:"metric_count"`
	} `json:"session"`
	Ingest struct {
		CapReached                bool   `json:"cap_reached"`
		CapReason                 string `json:"cap_reason"`
		CapturedSeries            int64  `json:"captured_series"`
		OverflowEstimatedSeries   int64  `json:"overflow_estimated_series"`
		OutOfOrderSamples         uint64 `json:"out_of_order_samples"`
		DuplicateTimestampSamples uint64 `json:"duplicate_timestamp_samples"`
	} `json:"ingest"`
	Prediction struct {
		BeforeSeries    int64 `json:"before_series"`
		DroppedSeries   int64 `json:"dropped_series"`
		CollapsedSeries int64 `json:"collapsed_series"`
		AfterSeries     int64 `json:"after_series"`
	} `json:"prediction"`
	History summaryHistory `json:"history"`
}

func (c *apiClient) getSummary(ctx context.Context, sessionID string) (summaryResp, time.Duration, error) {
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/summary", nil)
	if err != nil {
		return summaryResp{}, 0, err
	}
	if c.adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.adminToken)
	}
	resp, err := c.httpClient.Do(req)
	dur := time.Since(start)
	if err != nil {
		return summaryResp{}, dur, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return summaryResp{}, dur, err
	}
	if resp.StatusCode != http.StatusOK {
		return summaryResp{}, dur, fmt.Errorf("get summary %q: status %d: %s", sessionID, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out summaryResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return summaryResp{}, dur, fmt.Errorf("decode summary %q: %w", sessionID, err)
	}
	return out, dur, nil
}

type ruleIR struct {
	ID        string `json:"id,omitempty"`
	Kind      string `json:"kind"`
	Enabled   bool   `json:"enabled"`
	Comment   string `json:"comment,omitempty"`
	Metric    string `json:"metric,omitempty"`
	MatchType string `json:"match_type,omitempty"`
	Label     string `json:"label,omitempty"`
	Regex     string `json:"regex,omitempty"`
}

type ruleSetPayload struct {
	SchemaVersion int      `json:"schema_version"`
	Rules         []ruleIR `json:"rules"`
}

func defaultSoakRuleSet() ruleSetPayload {
	return ruleSetPayload{
		SchemaVersion: 1,
		Rules: []ruleIR{
			{
				Kind:      "drop_metric",
				Enabled:   true,
				Comment:   "drop high-noise soak candidate metric",
				Metric:    "soak_drop_candidate_total",
				MatchType: "exact",
			},
			{
				Kind:    "drop_label",
				Enabled: true,
				Comment: "collapse label to exercise rule_mode=after merge",
				Regex:   "soak_collapse_bucket",
			},
		},
	}
}

func (c *apiClient) putRules(ctx context.Context, sessionID string, rs ruleSetPayload) error {
	body, err := json.Marshal(rs)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/rules", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.adminToken)
	} else {
		req.Header.Set("X-Cardiscope-CSRF", "1")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("put rules %q: status %d: %s", sessionID, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func (c *apiClient) validateRules(ctx context.Context, sessionID string, rs ruleSetPayload) (time.Duration, error) {
	body, err := json.Marshal(rs)
	if err != nil {
		return 0, err
	}
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/rules/validate", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.adminToken)
	} else {
		req.Header.Set("X-Cardiscope-CSRF", "1")
	}
	resp, err := c.httpClient.Do(req)
	dur := time.Since(start)
	if err != nil {
		return dur, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return dur, err
	}
	if resp.StatusCode != http.StatusOK {
		return dur, fmt.Errorf("validate rules %q: status %d: %s", sessionID, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return dur, nil
}

func (c *apiClient) purgeSession(ctx context.Context, sessionID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/purge", nil)
	if err != nil {
		return err
	}
	if c.adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.adminToken)
	} else {
		req.Header.Set("X-Cardiscope-CSRF", "1")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("purge session %q: status %d: %s", sessionID, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

type queryRangeResult struct {
	StatusCode  int
	Duration    time.Duration
	ResultCount int
	StatusField string
	ErrorType   string
}

func (c *apiClient) queryRange(
	ctx context.Context,
	sessionID string,
	promQL string,
	startTS, endTS time.Time,
	step string,
	ruleMode string,
	timeout string,
) (queryRangeResult, error) {
	form := url.Values{}
	form.Set("query", promQL)
	form.Set("start", strconv.FormatFloat(float64(startTS.UnixMilli())/1000.0, 'f', 3, 64))
	form.Set("end", strconv.FormatFloat(float64(endTS.UnixMilli())/1000.0, 'f', 3, 64))
	form.Set("step", step)
	if ruleMode != "" {
		form.Set("rule_mode", ruleMode)
	}
	if timeout != "" {
		form.Set("timeout", timeout)
	}
	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		c.baseURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/prom/api/v1/query_range",
		strings.NewReader(form.Encode()),
	)
	if err != nil {
		return queryRangeResult{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if c.adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.adminToken)
	} else {
		req.Header.Set("X-Cardiscope-CSRF", "1")
	}

	t0 := time.Now()
	resp, err := c.httpClient.Do(req)
	dur := time.Since(t0)
	if err != nil {
		return queryRangeResult{Duration: dur}, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return queryRangeResult{StatusCode: resp.StatusCode, Duration: dur}, err
	}
	res := queryRangeResult{StatusCode: resp.StatusCode, Duration: dur}
	var env struct {
		Status    string `json:"status"`
		ErrorType string `json:"errorType"`
		Data      struct {
			Result []json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(raw, &env) == nil {
		res.StatusField = env.Status
		res.ErrorType = env.ErrorType
		res.ResultCount = len(env.Data.Result)
	}
	return res, nil
}

func (c *apiClient) writePRW2(ctx context.Context, sessionID, ingestToken string, snappyBody []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/write", bytes.NewReader(snappyBody))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", prw2ContentType)
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "2.0.0")
	if sessionID != "" && ingestToken != "" {
		req.SetBasicAuth(sessionID, ingestToken)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// histBucket is one cumulative bucket from Prometheus 0.0.4 exposition.
type histBucket struct {
	LE    float64
	Count uint64
}

// promHistogram holds parsed buckets, count, and sum for one Prometheus histogram.
type promHistogram struct {
	Buckets []histBucket
	Count   uint64
	Sum     float64
}

// quantile computes the standard Prometheus linear-interpolated histogram quantile in [0,1].
func (h promHistogram) quantile(q float64) (float64, bool) {
	if h.Count == 0 || len(h.Buckets) == 0 {
		return 0, false
	}
	buckets := append([]histBucket(nil), h.Buckets...)
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].LE < buckets[j].LE })

	target := q * float64(h.Count)
	var prevLE float64
	var prevCount uint64
	for _, b := range buckets {
		if float64(b.Count) >= target {
			if math.IsInf(b.LE, 1) {
				return prevLE, true
			}
			span := float64(b.Count - prevCount)
			if span <= 0 {
				return b.LE, true
			}
			frac := (target - float64(prevCount)) / span
			return prevLE + (b.LE-prevLE)*frac, true
		}
		prevLE = b.LE
		prevCount = b.Count
	}
	return prevLE, true
}

// metricsSnapshot captures parsed self-observability metrics from GET /metrics.
type metricsSnapshot struct {
	Raw                  string
	HeapInuseBytes       int64
	AllocBytes           int64
	Goroutines           int64
	ActiveSeries         int64
	ActiveSessions       int64
	HistoryDiskUsedBytes int64
	HistoryDiskCapBytes  int64
	IngestRequests       map[string]uint64 // key: "protocol:status"
	Ingest5xxTotal       uint64
	Ingest2xxTotal       uint64
	IngestSamplesPRW2    uint64
	IngestHistogramsPRW2 uint64
	SegmentsSealed       map[string]uint64 // key: reason
	Evictions            map[string]uint64 // key: reason
	DiskErrors           map[string]uint64 // key: op
	SamplesDropped       map[string]uint64 // key: reason
	PredictDuration      promHistogram
	QueryDuration        promHistogram
}

func (c *apiClient) scrapeMetrics(ctx context.Context) (metricsSnapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/metrics", nil)
	if err != nil {
		return metricsSnapshot{}, err
	}
	if c.adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.adminToken)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return metricsSnapshot{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return metricsSnapshot{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return metricsSnapshot{}, fmt.Errorf("scrape /metrics: status %d", resp.StatusCode)
	}
	return parseMetricsText(string(raw))
}

func parseMetricsText(raw string) (metricsSnapshot, error) {
	snap := metricsSnapshot{
		Raw:            raw,
		IngestRequests: make(map[string]uint64),
		SegmentsSealed: make(map[string]uint64),
		Evictions:      make(map[string]uint64),
		DiskErrors:     make(map[string]uint64),
		SamplesDropped: make(map[string]uint64),
	}

	sc := bufio.NewScanner(strings.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, labels, valStr, ok := parsePromLine(line)
		if !ok {
			continue
		}
		fval, err := strconv.ParseFloat(valStr, 64)
		if err != nil {
			continue
		}
		uval := uint64(0)
		if fval >= 0 {
			uval = uint64(fval)
		}

		switch name {
		case "go_memstats_heap_inuse_bytes":
			snap.HeapInuseBytes = int64(fval)
		case "go_memstats_alloc_bytes":
			snap.AllocBytes = int64(fval)
		case "go_goroutines":
			snap.Goroutines = int64(fval)
		case "cardiscope_active_series":
			snap.ActiveSeries = int64(fval)
		case "cardiscope_active_sessions":
			snap.ActiveSessions = int64(fval)
		case "cardiscope_history_disk_used_bytes":
			snap.HistoryDiskUsedBytes = int64(fval)
		case "cardiscope_history_disk_cap_bytes":
			snap.HistoryDiskCapBytes = int64(fval)
		case "cardiscope_ingest_requests_total":
			proto := labels["protocol"]
			status := labels["status"]
			snap.IngestRequests[proto+":"+status] = uval
			if code, cerr := strconv.Atoi(status); cerr == nil {
				if code >= 500 && code < 600 {
					snap.Ingest5xxTotal += uval
				} else if code >= 200 && code < 300 {
					snap.Ingest2xxTotal += uval
				}
			}
		case "cardiscope_ingest_samples_total":
			if labels["protocol"] == "prw2" {
				snap.IngestSamplesPRW2 = uval
			}
		case "cardiscope_ingest_histograms_total":
			if labels["protocol"] == "prw2" {
				snap.IngestHistogramsPRW2 = uval
			}
		case "cardiscope_history_segments_sealed_total":
			snap.SegmentsSealed[labels["reason"]] = uval
		case "cardiscope_history_evictions_total":
			snap.Evictions[labels["reason"]] = uval
		case "cardiscope_history_disk_errors_total":
			snap.DiskErrors[labels["op"]] = uval
		case "cardiscope_history_samples_dropped_total":
			snap.SamplesDropped[labels["reason"]] = uval
		case "cardiscope_predict_duration_seconds_bucket":
			if le, lerr := parseLE(labels["le"]); lerr == nil {
				snap.PredictDuration.Buckets = append(snap.PredictDuration.Buckets, histBucket{LE: le, Count: uval})
			}
		case "cardiscope_predict_duration_seconds_count":
			snap.PredictDuration.Count = uval
		case "cardiscope_predict_duration_seconds_sum":
			snap.PredictDuration.Sum = fval
		case "cardiscope_history_query_duration_seconds_bucket":
			if le, lerr := parseLE(labels["le"]); lerr == nil {
				snap.QueryDuration.Buckets = append(snap.QueryDuration.Buckets, histBucket{LE: le, Count: uval})
			}
		case "cardiscope_history_query_duration_seconds_count":
			snap.QueryDuration.Count = uval
		case "cardiscope_history_query_duration_seconds_sum":
			snap.QueryDuration.Sum = fval
		}
	}
	if err := sc.Err(); err != nil {
		return metricsSnapshot{}, err
	}
	return snap, nil
}

func parseLE(raw string) (float64, error) {
	if raw == "+Inf" {
		return math.Inf(1), nil
	}
	return strconv.ParseFloat(raw, 64)
}

func parsePromLine(line string) (name string, labels map[string]string, val string, ok bool) {
	if idx := strings.IndexByte(line, '{'); idx != -1 {
		end := strings.IndexByte(line[idx:], '}')
		if end == -1 {
			return "", nil, "", false
		}
		end += idx
		name = line[:idx]
		labels = parsePromLabels(line[idx+1 : end])
		rest := strings.TrimSpace(line[end+1:])
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return "", nil, "", false
		}
		return name, labels, fields[0], true
	}
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return "", nil, "", false
	}
	return fields[0], nil, fields[1], true
}

func parsePromLabels(raw string) map[string]string {
	out := make(map[string]string)
	s := raw
	for len(s) > 0 {
		s = strings.TrimLeft(s, " ,")
		if s == "" {
			break
		}
		eq := strings.IndexByte(s, '=')
		if eq == -1 {
			break
		}
		key := strings.TrimSpace(s[:eq])
		s = strings.TrimLeft(s[eq+1:], " ")
		if !strings.HasPrefix(s, `"`) {
			break
		}
		s = s[1:]
		var val strings.Builder
		escaped := false
		consumed := 0
		for i := 0; i < len(s); i++ {
			ch := s[i]
			if escaped {
				val.WriteByte(ch)
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				consumed = i + 1
				break
			}
			val.WriteByte(ch)
		}
		if consumed == 0 {
			break
		}
		out[key] = val.String()
		s = s[consumed:]
	}
	return out
}

// percentileDuration returns the p-th percentile (p in [0,1]) of durations.
func percentileDuration(samples []time.Duration, p float64) (time.Duration, error) {
	if len(samples) == 0 {
		return 0, errors.New("no duration samples")
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx], nil
}
