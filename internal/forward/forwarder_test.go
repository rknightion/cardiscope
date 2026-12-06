// SPDX-License-Identifier: Apache-2.0

package forward

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/histogram"

	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

func makeTestPRW2Batch() *pipeline.Batch {
	return &pipeline.Batch{
		SessionID:  "team-alpha",
		Protocol:   pipeline.ProtocolPRW2,
		ReceivedAt: time.Unix(1_700_000_000, 0).UTC(),
		Series: []pipeline.SeriesRecord{
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "http_requests_total"},
					{Name: "job", Value: "api"},
					{Name: "pod", Value: "api-1"},
				},
				Metadata: &pipeline.MetricMetadata{
					FamilyName: "http_requests_total",
					Type:       pipeline.MetricTypeCounter,
					Help:       "Total HTTP requests",
					Unit:       "1",
				},
				SampleCount:   2,
				ExemplarCount: 1,
				SamplesOff:    0,
				SamplesLen:    2,
				ExemplarsOff:  0,
				ExemplarsLen:  1,
			},
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "debug_series_total"},
					{Name: "job", Value: "api"},
				},
				SampleCount: 1,
				SamplesOff:  2,
				SamplesLen:  1,
			},
			{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "request_duration_seconds"},
					{Name: "job", Value: "api"},
				},
				Metadata: &pipeline.MetricMetadata{
					FamilyName: "request_duration_seconds",
					Type:       pipeline.MetricTypeHistogram,
					Help:       "Request latency",
					Unit:       "s",
				},
				HistogramCount: 1,
				HistogramsOff:  0,
				HistogramsLen:  1,
			},
		},
		FloatSamples: []pipeline.FloatSample{
			{TimestampMs: 1_700_000_000_000, StartTimestampMs: 1_699_999_000_000, Value: 42.5},
			{TimestampMs: 1_700_000_015_000, StartTimestampMs: 1_699_999_000_000, Value: 43.5},
			{TimestampMs: 1_700_000_000_000, Value: 7.0},
		},
		Histograms: []pipeline.HistogramSample{
			{
				TimestampMs:      1_700_000_000_000,
				StartTimestampMs: 1_699_999_000_000,
				Int: &histogram.Histogram{
					Schema:          2,
					ZeroThreshold:   0.001,
					ZeroCount:       3,
					Count:           10,
					Sum:             12.5,
					PositiveSpans:   []histogram.Span{{Offset: 0, Length: 2}},
					PositiveBuckets: []int64{4, -1},
				},
			},
		},
		Exemplars: []pipeline.Exemplar{
			{TimestampMs: 1_700_000_000_000, Value: 1.25, LabelsOff: 0, LabelsLen: 1},
		},
		ExemplarLabels: []pipeline.LabelPair{
			{Name: "trace_id", Value: "abc123"},
		},
	}
}

func makeEvaluatedWithVerdicts(batch *pipeline.Batch) pipeline.EvaluatedBatch {
	return pipeline.EvaluatedBatch{
		Input: batch,
		Verdicts: []pipeline.SeriesVerdict{
			{
				Mutated: true,
				OutLabels: []pipeline.LabelPair{
					{Name: "__name__", Value: "http_requests_total"},
					{Name: "job", Value: "api"},
				},
			},
			{Dropped: true},
			{}, // unmutated surviving
		},
		Stats: pipeline.EvalStats{
			InputSeries:   3,
			DroppedSeries: 1,
			MutatedSeries: 1,
		},
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestForwardStatusTableAndWrittenHeaders(t *testing.T) {
	tests := []struct {
		name           string
		dsStatus       int
		dsHeaders      map[string]string
		wantAccepted   bool
		wantRetryable  bool
		wantStatus     int
		wantOutcome    string
		wantRetryAfter time.Duration
		wantHasWritten bool
		wantWS         uint64
		wantWH         uint64
		wantWE         uint64
	}{
		{
			name:           "204 with all 3 valid PRW2 written headers",
			dsStatus:       http.StatusNoContent,
			dsHeaders:      map[string]string{pipeline.HeaderSamplesWritten: "2", pipeline.HeaderHistogramsWritten: "1", pipeline.HeaderExemplarsWritten: "1"},
			wantAccepted:   true,
			wantStatus:     http.StatusNoContent,
			wantOutcome:    "ok",
			wantHasWritten: true,
			wantWS:         3, // 1 dropped + 2 kept
			wantWH:         1,
			wantWE:         1,
		},
		{
			name:           "200 clamps downstream written counts to kept",
			dsStatus:       http.StatusOK,
			dsHeaders:      map[string]string{pipeline.HeaderSamplesWritten: "999", pipeline.HeaderHistogramsWritten: "999", pipeline.HeaderExemplarsWritten: "999"},
			wantAccepted:   true,
			wantStatus:     http.StatusNoContent,
			wantOutcome:    "ok",
			wantHasWritten: true,
			wantWS:         3, // 1 dropped + min(999, 2)
			wantWH:         1,
			wantWE:         1,
		},
		{
			name:           "200 with missing one written header falls back all-or-nothing to dropped+kept",
			dsStatus:       http.StatusOK,
			dsHeaders:      map[string]string{pipeline.HeaderSamplesWritten: "1", pipeline.HeaderHistogramsWritten: "0"},
			wantAccepted:   true,
			wantStatus:     http.StatusNoContent,
			wantOutcome:    "ok",
			wantHasWritten: true,
			wantWS:         3,
			wantWH:         1,
			wantWE:         1,
		},
		{
			name:           "202 ignores written headers and reports dropped+kept",
			dsStatus:       http.StatusAccepted,
			dsHeaders:      map[string]string{pipeline.HeaderSamplesWritten: "0", pipeline.HeaderHistogramsWritten: "0", pipeline.HeaderExemplarsWritten: "0"},
			wantAccepted:   true,
			wantStatus:     http.StatusNoContent,
			wantOutcome:    "ok",
			wantHasWritten: true,
			wantWS:         3,
			wantWH:         1,
			wantWE:         1,
		},
		{
			name:           "429 clamps oversized Retry-After to 60s",
			dsStatus:       http.StatusTooManyRequests,
			dsHeaders:      map[string]string{"Retry-After": "120"},
			wantAccepted:   false,
			wantRetryable:  true,
			wantStatus:     http.StatusTooManyRequests,
			wantOutcome:    "rate_limited",
			wantRetryAfter: 60 * time.Second,
			wantHasWritten: true,
		},
		{
			name:           "429 defaults Retry-After to 1s when absent or invalid",
			dsStatus:       http.StatusTooManyRequests,
			dsHeaders:      map[string]string{"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"},
			wantAccepted:   false,
			wantRetryable:  true,
			wantStatus:     http.StatusTooManyRequests,
			wantOutcome:    "rate_limited",
			wantRetryAfter: time.Second,
			wantHasWritten: true,
		},
		{
			name:           "503 forwards clamped Retry-After",
			dsStatus:       http.StatusServiceUnavailable,
			dsHeaders:      map[string]string{"Retry-After": "7"},
			wantAccepted:   false,
			wantRetryable:  true,
			wantStatus:     http.StatusServiceUnavailable,
			wantOutcome:    "downstream_5xx",
			wantRetryAfter: 7 * time.Second,
		},
		{
			name:          "503 omits invalid Retry-After",
			dsStatus:      http.StatusServiceUnavailable,
			dsHeaders:     map[string]string{"Retry-After": "-2"},
			wantAccepted:  false,
			wantRetryable: true,
			wantStatus:    http.StatusServiceUnavailable,
			wantOutcome:   "downstream_5xx",
		},
		{
			name:          "504 maps to retryable 504",
			dsStatus:      http.StatusGatewayTimeout,
			wantAccepted:  false,
			wantRetryable: true,
			wantStatus:    http.StatusGatewayTimeout,
			wantOutcome:   "downstream_5xx",
		},
		{
			name:          "500 maps to retryable 502",
			dsStatus:      http.StatusInternalServerError,
			wantAccepted:  false,
			wantRetryable: true,
			wantStatus:    http.StatusBadGateway,
			wantOutcome:   "downstream_5xx",
		},
		{
			name:           "400 non-retryable uses all-3 written headers when valid",
			dsStatus:       http.StatusBadRequest,
			dsHeaders:      map[string]string{pipeline.HeaderSamplesWritten: "1", pipeline.HeaderHistogramsWritten: "0", pipeline.HeaderExemplarsWritten: "0"},
			wantAccepted:   false,
			wantRetryable:  false,
			wantStatus:     http.StatusBadRequest,
			wantOutcome:    "downstream_4xx",
			wantHasWritten: true,
			wantWS:         2, // 1 dropped + 1 ds
			wantWH:         0,
			wantWE:         0,
		},
		{
			name:           "422 non-retryable falls back to dropped when headers missing",
			dsStatus:       http.StatusUnprocessableEntity,
			wantAccepted:   false,
			wantRetryable:  false,
			wantStatus:     http.StatusBadRequest,
			wantOutcome:    "downstream_4xx",
			wantHasWritten: true,
			wantWS:         1, // dropped only
			wantWH:         0,
			wantWE:         0,
		},
		{
			name:           "413 non-retryable reports 0 written",
			dsStatus:       http.StatusRequestEntityTooLarge,
			wantAccepted:   false,
			wantRetryable:  false,
			wantStatus:     http.StatusRequestEntityTooLarge,
			wantOutcome:    "downstream_4xx",
			wantHasWritten: true,
		},
		{
			name:          "401 maps to retryable 502 protecting Alloy WAL",
			dsStatus:      http.StatusUnauthorized,
			wantAccepted:  false,
			wantRetryable: true,
			wantStatus:    http.StatusBadGateway,
			wantOutcome:   "downstream_error",
		},
		{
			name:          "403 maps to retryable 502",
			dsStatus:      http.StatusForbidden,
			wantAccepted:  false,
			wantRetryable: true,
			wantStatus:    http.StatusBadGateway,
			wantOutcome:   "downstream_error",
		},
		{
			name:          "404 maps to retryable 502",
			dsStatus:      http.StatusNotFound,
			wantAccepted:  false,
			wantRetryable: true,
			wantStatus:    http.StatusBadGateway,
			wantOutcome:   "downstream_error",
		},
		{
			name:          "415 maps to retryable 502",
			dsStatus:      http.StatusUnsupportedMediaType,
			wantAccepted:  false,
			wantRetryable: true,
			wantStatus:    http.StatusBadGateway,
			wantOutcome:   "downstream_error",
		},
		{
			name:          "418 unlisted 4xx maps to retryable 502",
			dsStatus:      http.StatusTeapot,
			wantAccepted:  false,
			wantRetryable: true,
			wantStatus:    http.StatusBadGateway,
			wantOutcome:   "downstream_error",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Content-Encoding") != "snappy" {
					t.Errorf("Content-Encoding = %q, want snappy", r.Header.Get("Content-Encoding"))
				}
				if r.Header.Get("Content-Type") != pipeline.ContentTypePRW2 {
					t.Errorf("Content-Type = %q, want %q", r.Header.Get("Content-Type"), pipeline.ContentTypePRW2)
				}
				if r.Header.Get("X-Prometheus-Remote-Write-Version") != "2.0.0" {
					t.Errorf("RW version header = %q, want 2.0.0", r.Header.Get("X-Prometheus-Remote-Write-Version"))
				}
				if r.Header.Get("Authorization") != "Bearer synthetic-token-123" {
					t.Errorf("Authorization = %q, want Bearer", r.Header.Get("Authorization"))
				}
				for k, v := range tc.dsHeaders {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tc.dsStatus)
				_, _ = io.WriteString(w, "downstream-secret-body-never-logged")
			}))
			defer srv.Close()

			fwd, err := New(Options{
				TargetURL:   srv.URL,
				Protocol:    "auto",
				BearerToken: "synthetic-token-123",
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer fwd.Close()

			eval := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
			res, err := fwd.Forward(context.Background(), &eval)
			if err != nil {
				t.Fatalf("Forward error = %v", err)
			}
			if res.Accepted != tc.wantAccepted || res.Retryable != tc.wantRetryable ||
				res.StatusCode != tc.wantStatus || res.Outcome != tc.wantOutcome ||
				res.RetryAfter != tc.wantRetryAfter || res.HasWrittenCounts != tc.wantHasWritten ||
				res.WrittenSamples != tc.wantWS || res.WrittenHistograms != tc.wantWH || res.WrittenExemplars != tc.wantWE {
				t.Fatalf("ForwardResult = %+v, want accepted=%v retryable=%v status=%d outcome=%q ra=%v hasW=%v (%d/%d/%d)",
					res, tc.wantAccepted, tc.wantRetryable, tc.wantStatus, tc.wantOutcome, tc.wantRetryAfter,
					tc.wantHasWritten, tc.wantWS, tc.wantWH, tc.wantWE)
			}
			if eval.Verdicts != nil {
				t.Error("expected eval.Verdicts to be nil after Forward")
			}
		})
	}
}

func TestForwardRedirectRefusalAndBasicAuth(t *testing.T) {
	var redirectTargetHit atomic.Bool
	target2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectTargetHit.Store(true)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target2.Close()

	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		http.Redirect(w, r, target2.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()

	fwd, err := New(Options{
		TargetURL:     srv.URL,
		BasicAuthUser: "writer",
		BasicAuthPass: "synthetic-pass",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer fwd.Close()

	eval := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
	res, err := fwd.Forward(context.Background(), &eval)
	if err != nil {
		t.Fatalf("Forward error = %v", err)
	}
	if redirectTargetHit.Load() {
		t.Fatal("CheckRedirect followed 307 redirect to second host")
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("writer:synthetic-pass"))
	if gotAuth != wantAuth {
		t.Errorf("Basic auth header = %q, want %q", gotAuth, wantAuth)
	}
	if res.Accepted || !res.Retryable || res.StatusCode != http.StatusBadGateway || res.Outcome != "downstream_error" {
		t.Fatalf("3xx result = %+v, want retryable 502 downstream_error", res)
	}
}

func TestForwardAllDroppedAndExpositionSkipHTTP(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{})
	fwd, err := New(Options{
		TargetURL: srv.URL,
		Observer:  metrics,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer fwd.Close()

	// All series dropped -> zero HTTP POST, Accepted=true, Outcome=all_dropped, Written=dropped.
	batch := makeTestPRW2Batch()
	eval := pipeline.EvaluatedBatch{
		Input: batch,
		Verdicts: []pipeline.SeriesVerdict{
			{Dropped: true},
			{Dropped: true},
			{Dropped: true},
		},
		Stats: pipeline.EvalStats{InputSeries: 3, DroppedSeries: 3},
	}
	res, err := fwd.Forward(context.Background(), &eval)
	if err != nil {
		t.Fatalf("Forward(all_dropped) error = %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP requests on all_dropped, got %d", hits.Load())
	}
	if !res.Accepted || res.Outcome != "all_dropped" || res.WrittenSamples != 3 || res.WrittenHistograms != 1 || res.WrittenExemplars != 1 {
		t.Fatalf("all_dropped result = %+v", res)
	}

	// Exposition batch is never forwarded (defence in depth).
	expo := pipeline.EvaluatedBatch{
		Input: &pipeline.Batch{
			SessionID: "default",
			Protocol:  pipeline.ProtocolExposition,
			Series:    batch.Series,
		},
	}
	resExpo, err := fwd.Forward(context.Background(), &expo)
	if err != nil || !resExpo.Accepted || hits.Load() != 0 {
		t.Fatalf("exposition forward: res=%+v err=%v hits=%d", resExpo, err, hits.Load())
	}
}

func TestForwardReleasesVerdictsBeforeNetworkIO(t *testing.T) {
	verdictReleased := atomic.Bool{}
	var evalPtr *pipeline.EvaluatedBatch

	fwd, err := New(Options{
		TargetURL: "http://127.0.0.1:9999/api/v1/write",
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			if !verdictReleased.Load() {
				t.Error("verdict releaser was NOT invoked before http.RoundTripper.RoundTrip")
			}
			if evalPtr.Verdicts != nil {
				t.Error("eval.Verdicts was NOT cleared before http.RoundTripper.RoundTrip")
			}
			return &http.Response{
				StatusCode: http.StatusNoContent,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader("")),
			}, nil
		}),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	eval := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
	eval.SetVerdictReleaser(func() { verdictReleased.Store(true) })
	evalPtr = &eval

	res, err := fwd.Forward(context.Background(), &eval)
	if err != nil || !res.Accepted {
		t.Fatalf("Forward: res=%+v err=%v", res, err)
	}
}

func TestForwardTimeoutCancelAndPrivacy(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	secretURL := "https://downstream.example.com/api/v1/write?api_key=super-secret-query-token"
	secretBearer := "super-secret-bearer-token"

	t.Run("derived timeout returns 504 without leaking URL or token", func(t *testing.T) {
		fwd, err := New(Options{
			TargetURL:   secretURL,
			Timeout:     40 * time.Millisecond,
			BearerToken: secretBearer,
			Logger:      logger,
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				<-req.Context().Done()
				return nil, fmt.Errorf("Post %q: %w", secretURL, req.Context().Err())
			}),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		eval := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
		res, err := fwd.Forward(context.Background(), &eval)
		if err != nil {
			t.Fatalf("Forward error = %v", err)
		}
		if res.Accepted || !res.Retryable || res.StatusCode != http.StatusGatewayTimeout || res.Outcome != "timeout" {
			t.Fatalf("timeout res = %+v, want retryable 504 timeout", res)
		}
	})

	t.Run("parent cancel returns canceled without error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		fwd, err := New(Options{
			TargetURL: secretURL,
			Timeout:   5 * time.Second,
			Logger:    logger,
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				cancel()
				<-req.Context().Done()
				return nil, req.Context().Err()
			}),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		eval := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
		res, err := fwd.Forward(ctx, &eval)
		if err != nil {
			t.Fatalf("Forward canceled error = %v", err)
		}
		if res.Accepted || !res.Retryable || res.Outcome != "canceled" { //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
			t.Fatalf("canceled res = %+v", res)
		}
	})

	t.Run("transport error maps to 502 without leaking URL or error details", func(t *testing.T) {
		fwd, err := New(Options{
			TargetURL:   secretURL,
			BearerToken: secretBearer,
			Logger:      logger,
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return nil, errors.New("dial tcp 198.51.100.10:443: connection refused for " + secretURL)
			}),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		eval := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
		res, err := fwd.Forward(context.Background(), &eval)
		if err != nil {
			t.Fatalf("Forward error = %v", err)
		}
		if res.Accepted || !res.Retryable || res.StatusCode != http.StatusBadGateway || res.Outcome != "downstream_error" {
			t.Fatalf("transport error res = %+v", res)
		}
	})

	logs := logBuf.String()
	for _, forbidden := range []string{"super-secret-query-token", "super-secret-bearer-token", "downstream.example.com", "http_requests_total", "api-1"} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("forwarder logs leaked %q:\n%s", forbidden, logs)
		}
	}
}

func TestForwardCustomCATLSAndProtocolDowngrade(t *testing.T) {
	var gotCT, gotVer string
	var gotBody []byte
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCT = r.Header.Get("Content-Type")
		gotVer = r.Header.Get("X-Prometheus-Remote-Write-Version")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer tlsSrv.Close()

	// Without CA PEM, self-signed TLS server must fail closed with 502 downstream_error.
	fwdNoCA, err := New(Options{TargetURL: tlsSrv.URL, Protocol: "prw1"})
	if err != nil {
		t.Fatalf("New(no CA): %v", err)
	}
	defer fwdNoCA.Close()

	evalFail := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
	resFail, err := fwdNoCA.Forward(context.Background(), &evalFail)
	if err != nil || resFail.Accepted || resFail.StatusCode != http.StatusBadGateway || resFail.Outcome != "downstream_error" {
		t.Fatalf("expected TLS verification failure -> 502 downstream_error, got res=%+v err=%v", resFail, err)
	}

	// With server cert PEM in CAPEM, TLS succeeds and PRW 2.0 downgrades to PRW 1.0.
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsSrv.Certificate().Raw})
	fwdWithCA, err := New(Options{
		TargetURL: tlsSrv.URL,
		Protocol:  "prw1",
		CAPEM:     caPEM,
	})
	if err != nil {
		t.Fatalf("New(with CA): %v", err)
	}
	defer fwdWithCA.Close()

	evalOK := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
	resOK, err := fwdWithCA.Forward(context.Background(), &evalOK)
	if err != nil || !resOK.Accepted || resOK.Outcome != "ok" {
		t.Fatalf("Forward(with CA) res=%+v err=%v", resOK, err)
	}
	if gotCT != pipeline.ContentTypePRW1 || gotVer != "0.1.0" {
		t.Errorf("downgraded headers: CT=%q ver=%q", gotCT, gotVer)
	}
	decoded, err := snappy.Decode(nil, gotBody)
	if err != nil || len(decoded) == 0 {
		t.Fatalf("expected valid Snappy PRW 1.0 payload, len=%d err=%v", len(decoded), err)
	}
}

func TestForwardPoolSaturationAndEncodedCaps(t *testing.T) {
	t.Run("ForwardInflightPool saturation returns 503 with Retry-After 1", func(t *testing.T) {
		gate := make(chan struct{})
		inFlight := make(chan struct{}, 1)
		fwd, err := New(Options{
			TargetURL: "http://127.0.0.1:9999/write",
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				select {
				case inFlight <- struct{}{}:
				default:
				}
				<-gate
				return &http.Response{
					StatusCode: http.StatusNoContent,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			}),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		fwd.inflightPool = limit.NewBytePool(1, 1)
		fwd.waitTimeout = 15 * time.Millisecond

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			ev1 := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
			_, _ = fwd.Forward(context.Background(), &ev1)
		}()

		<-inFlight
		if fwd.Inflight() != 1 {
			t.Errorf("Inflight() = %d, want 1", fwd.Inflight())
		}

		ev2 := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
		res2, err := fwd.Forward(context.Background(), &ev2)
		close(gate)
		wg.Wait()

		if err != nil {
			t.Fatalf("Forward error = %v", err)
		}
		if res2.Accepted || !res2.Retryable || res2.StatusCode != http.StatusServiceUnavailable ||
			res2.RetryAfter != time.Second || res2.Outcome != "saturated" {
			t.Fatalf("saturated res = %+v, want retryable 503 Retry-After 1s saturated", res2)
		}
		if fwd.Inflight() != 0 {
			t.Errorf("Inflight() after drain = %d, want 0", fwd.Inflight())
		}
	})

	t.Run("local encoded cap returns non-retryable 413 without HTTP POST", func(t *testing.T) {
		var hits atomic.Int32
		fwd, err := New(Options{
			TargetURL: "http://127.0.0.1:9999/write",
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				hits.Add(1)
				return &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(strings.NewReader(""))}, nil
			}),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		fwd.maxDecodedBytes = 16 // force ErrEncodedTooLarge

		ev := makeEvaluatedWithVerdicts(makeTestPRW2Batch())
		res, err := fwd.Forward(context.Background(), &ev)
		if err != nil {
			t.Fatalf("Forward error = %v", err)
		}
		if hits.Load() != 0 {
			t.Fatalf("expected 0 HTTP hits on local 413, got %d", hits.Load())
		}
		if res.Accepted || res.Retryable || res.StatusCode != http.StatusRequestEntityTooLarge || res.Outcome != "downstream_4xx" {
			t.Fatalf("local 413 res = %+v", res)
		}
	})

	t.Run("Snappy tight copy trims large compressible buffers", func(t *testing.T) {
		var bodyLen int
		fwd, err := New(Options{
			TargetURL: "http://127.0.0.1:9999/write",
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				b, _ := io.ReadAll(r.Body)
				bodyLen = len(b)
				return &http.Response{
					StatusCode: http.StatusNoContent,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			}),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		// Highly repetitive payload > 256 KiB compresses to a few KiB, triggering
		// the > 64 KiB Snappy slack tight-copy guard.
		series := make([]pipeline.SeriesRecord, 200)
		samples := make([]pipeline.FloatSample, 200)
		repVal := strings.Repeat("a", 1500)
		for i := range series {
			samples[i] = pipeline.FloatSample{TimestampMs: 1_700_000_000_000 + int64(i), Value: 1.0}
			series[i] = pipeline.SeriesRecord{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "compressible_metric"},
					{Name: "pad", Value: repVal},
					{Name: "id", Value: fmt.Sprintf("%d", i)},
				},
				SampleCount: 1,
				SamplesOff:  uint32(i),
				SamplesLen:  1,
			}
		}
		ev := pipeline.EvaluatedBatch{
			Input: &pipeline.Batch{
				SessionID:    "default",
				Protocol:     pipeline.ProtocolPRW1,
				Series:       series,
				FloatSamples: samples,
			},
		}
		res, err := fwd.Forward(context.Background(), &ev)
		if err != nil || !res.Accepted || bodyLen == 0 {
			t.Fatalf("compressible forward failed: res=%+v err=%v bodyLen=%d", res, err, bodyLen)
		}
	})
}

func makeBenchmarkBatch(proto pipeline.Protocol, seriesCount int) *pipeline.Batch {
	series := make([]pipeline.SeriesRecord, seriesCount)
	samples := make([]pipeline.FloatSample, seriesCount)
	for i := range series {
		samples[i] = pipeline.FloatSample{
			TimestampMs:      1_700_000_000_000 + int64(i)*1000,
			StartTimestampMs: 1_699_999_000_000,
			Value:            float64(i) + 0.5,
		}
		series[i] = pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "http_server_requests_total"},
				{Name: "cluster", Value: "prod-eu-1"},
				{Name: "env", Value: "production"},
				{Name: "instance", Value: fmt.Sprintf("198.51.100.%d:8080", i%250+1)},
				{Name: "job", Value: "checkout-api"},
				{Name: "method", Value: "POST"},
				{Name: "pod", Value: fmt.Sprintf("checkout-%04d", i)},
				{Name: "status", Value: "200"},
			},
			SampleCount: 1,
			SamplesOff:  uint32(i),
			SamplesLen:  1,
		}
	}
	return &pipeline.Batch{
		SessionID:    "bench",
		Protocol:     proto,
		Series:       series,
		FloatSamples: samples,
	}
}

func BenchmarkForwardEncode(b *testing.B) {
	b.Run("PRW2_500series", func(b *testing.B) {
		ev := pipeline.EvaluatedBatch{Input: makeBenchmarkBatch(pipeline.ProtocolPRW2, 500)}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			buf, err := EncodePRW2(&ev)
			if err != nil {
				b.Fatalf("EncodePRW2: %v", err)
			}
			_ = snappy.Encode(nil, buf)
		}
	})

	b.Run("PRW1_500series", func(b *testing.B) {
		ev := pipeline.EvaluatedBatch{Input: makeBenchmarkBatch(pipeline.ProtocolPRW1, 500)}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			buf, err := EncodePRW1(&ev)
			if err != nil {
				b.Fatalf("EncodePRW1: %v", err)
			}
			_ = snappy.Encode(nil, buf)
		}
	})
}
