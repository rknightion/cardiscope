// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

// --- Minimal protowire test encoders (zero extra dependencies) ---

type testPRW2Sample struct {
	valueBits uint64
	timestamp int64
	startTS   int64
}

type testPRW2Hist struct {
	sumBits   uint64
	timestamp int64
	startTS   int64
}

type testPRW2Meta struct {
	present bool
	typ     uint64
	helpRef uint32
	unitRef uint32
}

type testPRW2Series struct {
	labelRefs     []uint32
	unpackedRefs  bool
	samples       []testPRW2Sample
	histograms    []testPRW2Hist
	exemplars     int
	meta          testPRW2Meta
	metaBeforeObs bool
}

func appendSignedVarint(b []byte, v int64) []byte {
	return protowire.AppendVarint(b, uint64(v))
}

func encodePRW2Series(s testPRW2Series) []byte {
	var b []byte

	appendMeta := func() {
		if !s.meta.present {
			return
		}
		var mb []byte
		if s.meta.typ != 0 {
			mb = protowire.AppendTag(mb, 1, protowire.VarintType)
			mb = protowire.AppendVarint(mb, s.meta.typ)
		}
		if s.meta.helpRef != 0 {
			mb = protowire.AppendTag(mb, 3, protowire.VarintType)
			mb = protowire.AppendVarint(mb, uint64(s.meta.helpRef))
		}
		if s.meta.unitRef != 0 {
			mb = protowire.AppendTag(mb, 4, protowire.VarintType)
			mb = protowire.AppendVarint(mb, uint64(s.meta.unitRef))
		}
		b = protowire.AppendTag(b, 5, protowire.BytesType)
		b = protowire.AppendBytes(b, mb)
	}

	if s.metaBeforeObs {
		appendMeta()
	}

	if len(s.labelRefs) > 0 {
		if s.unpackedRefs {
			for _, ref := range s.labelRefs {
				b = protowire.AppendTag(b, 1, protowire.VarintType)
				b = protowire.AppendVarint(b, uint64(ref))
			}
		} else {
			var packed []byte
			for _, ref := range s.labelRefs {
				packed = protowire.AppendVarint(packed, uint64(ref))
			}
			b = protowire.AppendTag(b, 1, protowire.BytesType)
			b = protowire.AppendBytes(b, packed)
		}
	}

	for _, sm := range s.samples {
		var sb []byte
		sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
		sb = protowire.AppendFixed64(sb, sm.valueBits)
		if sm.timestamp != 0 {
			sb = protowire.AppendTag(sb, 2, protowire.VarintType)
			sb = appendSignedVarint(sb, sm.timestamp)
		}
		if sm.startTS != 0 {
			sb = protowire.AppendTag(sb, 3, protowire.VarintType)
			sb = appendSignedVarint(sb, sm.startTS)
		}
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendBytes(b, sb)
	}

	for _, h := range s.histograms {
		var hb []byte
		hb = protowire.AppendTag(hb, 3, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, h.sumBits)
		if h.timestamp != 0 {
			hb = protowire.AppendTag(hb, 15, protowire.VarintType)
			hb = appendSignedVarint(hb, h.timestamp)
		}
		if h.startTS != 0 {
			hb = protowire.AppendTag(hb, 17, protowire.VarintType)
			hb = appendSignedVarint(hb, h.startTS)
		}
		b = protowire.AppendTag(b, 3, protowire.BytesType)
		b = protowire.AppendBytes(b, hb)
	}

	for range s.exemplars {
		var eb []byte
		eb = protowire.AppendTag(eb, 2, protowire.Fixed64Type)
		eb = protowire.AppendFixed64(eb, math.Float64bits(1.5))
		eb = protowire.AppendTag(eb, 3, protowire.VarintType)
		eb = appendSignedVarint(eb, 1700000000000)
		b = protowire.AppendTag(b, 4, protowire.BytesType)
		b = protowire.AppendBytes(b, eb)
	}

	if !s.metaBeforeObs {
		appendMeta()
	}

	return b
}

func encodePRW2Request(symbols []string, series []testPRW2Series, seriesFirst bool) []byte {
	var b []byte
	appendSyms := func() {
		for _, sym := range symbols {
			b = protowire.AppendTag(b, 4, protowire.BytesType)
			b = protowire.AppendString(b, sym)
		}
	}
	appendTS := func() {
		for _, ts := range series {
			b = protowire.AppendTag(b, 5, protowire.BytesType)
			b = protowire.AppendBytes(b, encodePRW2Series(ts))
		}
	}
	if seriesFirst {
		appendTS()
		appendSyms()
	} else {
		appendSyms()
		appendTS()
	}
	return b
}

type testPRW1Series struct {
	labels     []pipeline.LabelPair
	samples    []testPRW2Sample
	exemplars  int
	histograms []testPRW2Hist
}

type testPRW1Meta struct {
	typ    uint64
	family string
	help   string
	unit   string
}

func encodePRW1Request(series []testPRW1Series, metas []testPRW1Meta) []byte {
	var b []byte
	for _, ts := range series {
		var tsb []byte
		for _, lbl := range ts.labels {
			var lb []byte
			lb = protowire.AppendTag(lb, 1, protowire.BytesType)
			lb = protowire.AppendString(lb, lbl.Name)
			lb = protowire.AppendTag(lb, 2, protowire.BytesType)
			lb = protowire.AppendString(lb, lbl.Value)
			tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
			tsb = protowire.AppendBytes(tsb, lb)
		}
		for _, sm := range ts.samples {
			var sb []byte
			sb = protowire.AppendTag(sb, 1, protowire.Fixed64Type)
			sb = protowire.AppendFixed64(sb, sm.valueBits)
			sb = protowire.AppendTag(sb, 2, protowire.VarintType)
			sb = appendSignedVarint(sb, sm.timestamp)
			tsb = protowire.AppendTag(tsb, 2, protowire.BytesType)
			tsb = protowire.AppendBytes(tsb, sb)
		}
		for range ts.exemplars {
			var eb []byte
			eb = protowire.AppendTag(eb, 2, protowire.Fixed64Type)
			eb = protowire.AppendFixed64(eb, math.Float64bits(2.0))
			tsb = protowire.AppendTag(tsb, 3, protowire.BytesType)
			tsb = protowire.AppendBytes(tsb, eb)
		}
		for _, h := range ts.histograms {
			var hb []byte
			hb = protowire.AppendTag(hb, 3, protowire.Fixed64Type)
			hb = protowire.AppendFixed64(hb, h.sumBits)
			hb = protowire.AppendTag(hb, 15, protowire.VarintType)
			hb = appendSignedVarint(hb, h.timestamp)
			tsb = protowire.AppendTag(tsb, 4, protowire.BytesType)
			tsb = protowire.AppendBytes(tsb, hb)
		}
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendBytes(b, tsb)
	}

	for _, m := range metas {
		var mb []byte
		if m.typ != 0 {
			mb = protowire.AppendTag(mb, 1, protowire.VarintType)
			mb = protowire.AppendVarint(mb, m.typ)
		}
		if m.family != "" {
			mb = protowire.AppendTag(mb, 2, protowire.BytesType)
			mb = protowire.AppendString(mb, m.family)
		}
		if m.help != "" {
			mb = protowire.AppendTag(mb, 4, protowire.BytesType)
			mb = protowire.AppendString(mb, m.help)
		}
		if m.unit != "" {
			mb = protowire.AppendTag(mb, 5, protowire.BytesType)
			mb = protowire.AppendString(mb, m.unit)
		}
		b = protowire.AppendTag(b, 3, protowire.BytesType)
		b = protowire.AppendBytes(b, mb)
	}
	return b
}

// --- Test helpers ---

type captureRecorder struct {
	mu      sync.Mutex
	batches []*pipeline.Batch
}

func (c *captureRecorder) Record(_ context.Context, eval pipeline.EvaluatedBatch, _ pipeline.ForwardResult) (pipeline.RecordResult, error) {
	c.mu.Lock()
	c.batches = append(c.batches, eval.Input)
	c.mu.Unlock()
	return (pipeline.NopRecorder{}).Record(context.Background(), eval, pipeline.ForwardResult{Accepted: true})
}

type captureObserver struct {
	mu       sync.Mutex
	requests []struct {
		protocol string
		status   int
	}
	samples    uint64
	histograms uint64
}

func (o *captureObserver) ObserveIngestRequest(protocol string, status int, _ time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.requests = append(o.requests, struct {
		protocol string
		status   int
	}{protocol: protocol, status: status})
}

func (o *captureObserver) ObserveIngestCounts(_ string, samples, histograms uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.samples += samples
	o.histograms += histograms
}

func (o *captureObserver) ObservePredict(time.Duration) {}

func assertWrittenHeaders(t *testing.T, h http.Header, samples, histograms, exemplars string) {
	t.Helper()
	if got := h.Get(HeaderSamplesWritten); got != samples {
		t.Errorf("%s = %q, want %q", HeaderSamplesWritten, got, samples)
	}
	if got := h.Get(HeaderHistogramsWritten); got != histograms {
		t.Errorf("%s = %q, want %q", HeaderHistogramsWritten, got, histograms)
	}
	if got := h.Get(HeaderExemplarsWritten); got != exemplars {
		t.Errorf("%s = %q, want %q", HeaderExemplarsWritten, got, exemplars)
	}
}

func assertNoWrittenHeaders(t *testing.T, h http.Header) {
	t.Helper()
	for _, name := range []string{HeaderSamplesWritten, HeaderHistogramsWritten, HeaderExemplarsWritten} {
		if got := h.Get(name); got != "" {
			t.Errorf("%s = %q, want header omitted", name, got)
		}
	}
}

func newTestHandler(rec pipeline.Recorder, readiness *selfobs.Readiness, obs selfobs.Observer) *Handler {
	if rec == nil {
		rec = pipeline.NopRecorder{}
	}
	if readiness == nil {
		readiness = selfobs.NewReadiness()
	}
	return NewHandler(Options{
		Readiness: readiness,
		Observer:  obs,
		Pipeline:  &pipeline.Pipeline{Recorder: rec},
		Resolver:  NewStaticResolver(rec),
	})
}

// --- Tests ---

func TestContentNegotiationAndPreStep5Responses(t *testing.T) {
	readiness := selfobs.NewReadiness()
	obs := &captureObserver{}
	h := newTestHandler(nil, readiness, obs)

	t.Run("step 1 draining returns 503 with Retry-After and no Written headers", func(t *testing.T) {
		readiness.SetDraining()
		defer readiness.SetReady()

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
		if got := rec.Header().Get("Retry-After"); got != "5" {
			t.Errorf("Retry-After = %q, want 5", got)
		}
		assertNoWrittenHeaders(t, rec.Header())
	})

	t.Run("step 2 non-POST returns 405 with Allow: POST and no Written headers", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/write", nil)
		req.Header.Set("Content-Type", ContentTypePRW2)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", rec.Code)
		}
		if got := rec.Header().Get("Allow"); got != http.MethodPost {
			t.Errorf("Allow = %q, want POST", got)
		}
		assertNoWrittenHeaders(t, rec.Header())
	})

	t.Run("step 3 resolver 401 and 429 omit Written headers", func(t *testing.T) {
		resolverFunc := func(err error) Resolver {
			return resolverFunc(func(_ *http.Request) (Target, error) {
				return Target{}, err
			})
		}

		h401 := NewHandler(Options{Resolver: resolverFunc(ErrUnauthorized)})
		rec401 := httptest.NewRecorder()
		req401 := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req401.Header.Set("Content-Type", ContentTypePRW2)
		h401.ServeHTTP(rec401, req401)
		if rec401.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec401.Code)
		}
		assertNoWrittenHeaders(t, rec401.Header())

		h429 := NewHandler(Options{Resolver: resolverFunc(ErrRateLimited)})
		rec429 := httptest.NewRecorder()
		req429 := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req429.Header.Set("Content-Type", ContentTypePRW2)
		h429.ServeHTTP(rec429, req429)
		if rec429.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", rec429.Code)
		}
		if got := rec429.Header().Get("Retry-After"); got != "1" {
			t.Errorf("Retry-After = %q, want 1", got)
		}
		assertNoWrittenHeaders(t, rec429.Header())
	})

	t.Run("step 5 bad Content-Type, proto, or mode returns 415 with Accept headers and no Written headers", func(t *testing.T) {
		badCTs := []string{
			"",
			"application/json",
			"application/x-protobuf;proto=unknown.Message",
			"application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=bogus",
			"invalid/type; ; =",
		}
		for _, ct := range badCTs {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, nil)))
			if ct != "" {
				req.Header.Set("Content-Type", ct)
			}
			req.Header.Set("Content-Encoding", "snappy")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnsupportedMediaType {
				t.Errorf("Content-Type %q: status = %d, want 415", ct, rec.Code)
			}
			if got := rec.Header().Get("Accept"); got != AcceptHeaderValue {
				t.Errorf("Content-Type %q: Accept = %q, want %q", ct, got, AcceptHeaderValue)
			}
			if got := rec.Header().Get("Accept-Encoding"); got != "snappy" {
				t.Errorf("Content-Type %q: Accept-Encoding = %q, want snappy", ct, got)
			}
			assertNoWrittenHeaders(t, rec.Header())
		}
	})

	t.Run("step 6 missing or non-snappy Content-Encoding returns 415 with Written:0 for PRW 2.0 and none for PRW 1.0", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			ct      string
			enc     string
			written bool
		}{
			{"prw2 missing encoding", ContentTypePRW2, "", true},
			{"prw2 gzip encoding", ContentTypePRW2, "gzip", true},
			{"prw1 missing encoding", ContentTypePRW1, "", false},
			{"prw1 zstd encoding", ContentTypePRW1, "zstd", false},
		} {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(nil))
			req.Header.Set("Content-Type", tc.ct)
			if tc.enc != "" {
				req.Header.Set("Content-Encoding", tc.enc)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnsupportedMediaType {
				t.Errorf("%s: status = %d, want 415", tc.name, rec.Code)
			}
			if got := rec.Header().Get("Accept"); got != AcceptHeaderValue {
				t.Errorf("%s: Accept = %q, want %q", tc.name, got, AcceptHeaderValue)
			}
			if got := rec.Header().Get("Accept-Encoding"); got != "snappy" {
				t.Errorf("%s: Accept-Encoding = %q, want snappy", tc.name, got)
			}
			if tc.written {
				assertWrittenHeaders(t, rec.Header(), "0", "0", "0")
			} else {
				assertNoWrittenHeaders(t, rec.Header())
			}
		}
	})
}

type resolverFunc func(*http.Request) (Target, error)

func (f resolverFunc) ResolveIngest(r *http.Request) (Target, error) {
	return f(r)
}

func TestPRW2ModesAndWireOrdering(t *testing.T) {
	symbols := []string{
		"",                         // 0
		"__name__",                 // 1
		"demo_requests_total",      // 2
		"env",                      // 3
		"prod",                     // 4
		"Total synthetic requests", // 5
		"requests",                 // 6
		"demo_latency_seconds",     // 7
		"demo_summary_sum",         // 8
		"demo_summary_count",       // 9
		"demo_summary",             // 10
		"quantile",                 // 11
		"0.5",                      // 12
		"demo_temperature_celsius", // 13
	}

	t.Run("mode=none accepts timeseries-before-symbols, unpacked labels_refs, exemplar-only, and metadata", func(t *testing.T) {
		capRec := &captureRecorder{}
		obs := &captureObserver{}
		h := newTestHandler(capRec, nil, obs)

		payload := encodePRW2Request(symbols, []testPRW2Series{
			{
				labelRefs:    []uint32{1, 2, 3, 4},
				unpackedRefs: true,
				samples: []testPRW2Sample{
					{valueBits: math.Float64bits(10), timestamp: 1000},
					{valueBits: math.Float64bits(20), timestamp: 2000},
					{valueBits: math.Float64bits(25), timestamp: 1500}, // OOO
					{valueBits: math.Float64bits(30), timestamp: 2000}, // duplicate of maxTS
					{valueBits: StaleNaNBits, timestamp: 3000},         // trailing stale
				},
				exemplars: 1,
				meta:      testPRW2Meta{present: true, typ: 1, helpRef: 5, unitRef: 6},
			},
			{
				// Exemplar-only series allowed in mode=none.
				labelRefs: []uint32{1, 13},
				exemplars: 2,
			},
		}, true) // series BEFORE symbols on wire!

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
		req.Header.Set("Content-Type", ContentTypePRW2+"; mode=none")
		req.Header.Set("Content-Encoding", "SNAPPY")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d body=%q, want 204", rec.Code, rec.Body.String())
		}
		assertWrittenHeaders(t, rec.Header(), "5", "0", "3")

		if len(capRec.batches) != 1 || len(capRec.batches[0].Series) != 2 {
			t.Fatalf("recorded batches = %+v", capRec.batches)
		}
		s0 := capRec.batches[0].Series[0]
		if s0.SampleCount != 5 || s0.ExemplarCount != 1 || !s0.HasTimestamp || s0.MinTimestampMs != 1000 || s0.MaxTimestampMs != 3000 {
			t.Errorf("unexpected s0 counts/timestamps: %+v", s0)
		}
		if s0.OutOfOrderCount != 1 || s0.DuplicateTimestampCount != 1 {
			t.Errorf("s0 ooo=%d dup=%d, want 1/1", s0.OutOfOrderCount, s0.DuplicateTimestampCount)
		}
		if !s0.HasNonStale || !s0.LastIsStale {
			t.Errorf("s0 HasNonStale=%v LastIsStale=%v, want true/true", s0.HasNonStale, s0.LastIsStale)
		}
		if s0.Metadata == nil || s0.Metadata.Type != pipeline.MetricTypeCounter || s0.Metadata.Help != "Total synthetic requests" || s0.Metadata.Unit != "requests" || s0.Metadata.FamilyName != "demo_requests_total" {
			t.Errorf("unexpected s0 metadata: %+v", s0.Metadata)
		}
		if obs.samples != 5 || obs.histograms != 0 {
			t.Errorf("observer counts = %d/%d, want 5/0", obs.samples, obs.histograms)
		}
	})

	t.Run("mode=stateless enforces metadata type, no exemplar-only, and native histograms", func(t *testing.T) {
		h := newTestHandler(nil, nil, nil)

		// Valid native histogram + invalid classic histogram sample + invalid exemplar-only + invalid unspecified type.
		payload := encodePRW2Request(symbols, []testPRW2Series{
			{
				labelRefs:  []uint32{1, 7},
				histograms: []testPRW2Hist{{sumBits: math.Float64bits(4.2), timestamp: 1000}},
				meta:       testPRW2Meta{present: true, typ: 3}, // HISTOGRAM
			},
			{
				labelRefs: []uint32{1, 7},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
				meta:      testPRW2Meta{present: true, typ: 3}, // HISTOGRAM with float sample -> invalid!
			},
			{
				labelRefs: []uint32{1, 2},
				exemplars: 1,
				meta:      testPRW2Meta{present: true, typ: 1}, // exemplar-only -> invalid in stateless!
			},
			{
				labelRefs: []uint32{1, 13},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(21.5), timestamp: 1000}},
				// missing metadata type -> invalid in stateless!
			},
		}, false)

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
		req.Header.Set("Content-Type", ContentTypePRW2+"; mode=stateless")
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (partial write)", rec.Code)
		}
		assertWrittenHeaders(t, rec.Header(), "0", "1", "0")
		if !strings.Contains(rec.Body.String(), "3 skipped") {
			t.Errorf("body = %q, want 3 skipped", rec.Body.String())
		}
	})

	t.Run("mode=stateless-st enforces start_timestamp on non-stale counter, histogram, and summary _sum/_count while exempting StaleNaN, gauge, and summary quantiles", func(t *testing.T) {
		h := newTestHandler(nil, nil, nil)

		payload := encodePRW2Request(symbols, []testPRW2Series{
			// 1. Valid counter with start_timestamp
			{
				labelRefs: []uint32{1, 2},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(5), timestamp: 2000, startTS: 1000}},
				meta:      testPRW2Meta{present: true, typ: 1},
			},
			// 2. Valid counter carrying only StaleNaN without start_timestamp (exempt)
			{
				labelRefs: []uint32{1, 2, 3, 4},
				samples:   []testPRW2Sample{{valueBits: StaleNaNBits, timestamp: 2000, startTS: 0}},
				meta:      testPRW2Meta{present: true, typ: 1},
			},
			// 3. Valid gauge without start_timestamp (exempt)
			{
				labelRefs: []uint32{1, 13},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(42), timestamp: 2000, startTS: 0}},
				meta:      testPRW2Meta{present: true, typ: 2},
			},
			// 4. Valid summary quantile without start_timestamp (exempt)
			{
				labelRefs: []uint32{1, 10, 11, 12},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(0.5), timestamp: 2000, startTS: 0}},
				meta:      testPRW2Meta{present: true, typ: 5},
			},
			// 5. Valid native histogram with start_timestamp
			{
				labelRefs:  []uint32{1, 7},
				histograms: []testPRW2Hist{{sumBits: math.Float64bits(3.1), timestamp: 2000, startTS: 1000}},
				meta:       testPRW2Meta{present: true, typ: 3},
			},
			// 6. Valid stale native histogram without start_timestamp (exempt)
			{
				labelRefs:  []uint32{1, 7, 3, 4},
				histograms: []testPRW2Hist{{sumBits: StaleNaNBits, timestamp: 2000, startTS: 0}},
				meta:       testPRW2Meta{present: true, typ: 3},
			},
			// 7. Invalid counter missing start_timestamp
			{
				labelRefs: []uint32{1, 2},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(5), timestamp: 2000, startTS: 0}},
				meta:      testPRW2Meta{present: true, typ: 1},
			},
			// 8. Invalid summary _sum missing start_timestamp
			{
				labelRefs: []uint32{1, 8},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(9), timestamp: 2000, startTS: 0}},
				meta:      testPRW2Meta{present: true, typ: 5},
			},
			// 9. Invalid summary _count missing start_timestamp
			{
				labelRefs: []uint32{1, 9},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(2), timestamp: 2000, startTS: 0}},
				meta:      testPRW2Meta{present: true, typ: 5},
			},
			// 10. Invalid histogram missing start_timestamp
			{
				labelRefs:  []uint32{1, 7},
				histograms: []testPRW2Hist{{sumBits: math.Float64bits(1.1), timestamp: 2000, startTS: 0}},
				meta:       testPRW2Meta{present: true, typ: 3},
			},
		}, false)

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
		req.Header.Set("Content-Type", ContentTypePRW2+"; mode=stateless-st")
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d body=%q, want 400", rec.Code, rec.Body.String())
		}
		// 4 valid float samples + 2 valid histograms written; 4 series skipped.
		assertWrittenHeaders(t, rec.Header(), "4", "2", "0")
		if !strings.Contains(rec.Body.String(), "4 skipped") {
			t.Errorf("body = %q, want 4 skipped", rec.Body.String())
		}
	})

	t.Run("PRW 2.0 metadata help and unit are UTF-8-safely truncated to byte limits", func(t *testing.T) {
		longHelp := "a" + strings.Repeat("é", 600) // 1201 bytes; multi-byte rune straddles byte 1024
		longUnit := "u" + strings.Repeat("é", 80)  // 161 bytes; multi-byte rune straddles byte 128
		truncSyms := []string{"", "__name__", "demo_trunc_metric", longHelp, longUnit}
		payload := encodePRW2Request(truncSyms, []testPRW2Series{
			{
				labelRefs: []uint32{1, 2},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
				meta:      testPRW2Meta{present: true, typ: 2, helpRef: 3, unitRef: 4},
			},
		}, false)

		res, err := DecodePRW2(payload, PRW2ModeNone)
		if err != nil {
			t.Fatalf("DecodePRW2 error = %v", err)
		}
		if len(res.Batch.Series) != 1 || res.Batch.Series[0].Metadata == nil {
			t.Fatalf("expected 1 series with metadata, got %+v", res.Batch.Series)
		}
		m := res.Batch.Series[0].Metadata
		if !utf8.ValidString(m.Help) || len(m.Help) != config.MaxHelpBytes-1 || !strings.HasPrefix(m.Help, "aé") {
			t.Errorf("PRW 2.0 Help truncation: valid=%v len=%d prefix=%q", utf8.ValidString(m.Help), len(m.Help), m.Help[:min(8, len(m.Help))])
		}
		if !utf8.ValidString(m.Unit) || len(m.Unit) != config.MaxUnitBytes-1 || !strings.HasPrefix(m.Unit, "ué") {
			t.Errorf("PRW 2.0 Unit truncation: valid=%v len=%d prefix=%q", utf8.ValidString(m.Unit), len(m.Unit), m.Unit[:min(8, len(m.Unit))])
		}
	})

	t.Run("empty PRW 2.0 request returns 204 with zero Written headers", func(t *testing.T) {
		h := newTestHandler(nil, nil, nil)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, nil)))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", rec.Code)
		}
		assertWrittenHeaders(t, rec.Header(), "0", "0", "0")
	})
}

func TestPRW1IngestAndMetadataOnly204(t *testing.T) {
	t.Run("PRW 1.0 accepts absent proto and explicit proto, omits Written headers", func(t *testing.T) {
		for _, ct := range []string{"application/x-protobuf", ContentTypePRW1} {
			capRec := &captureRecorder{}
			h := newTestHandler(capRec, nil, nil)

			payload := encodePRW1Request([]testPRW1Series{
				{
					labels: []pipeline.LabelPair{
						{Name: "__name__", Value: "demo_cpu_seconds_total"},
						{Name: "job", Value: "worker"},
					},
					samples:    []testPRW2Sample{{valueBits: math.Float64bits(12.5), timestamp: 5000}},
					exemplars:  1,
					histograms: []testPRW2Hist{{sumBits: math.Float64bits(1.0), timestamp: 5000}},
				},
			}, []testPRW1Meta{
				{typ: 1, family: "demo_cpu_seconds", help: "CPU seconds", unit: "seconds"},
			})

			req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
			req.Header.Set("Content-Type", ct)
			req.Header.Set("Content-Encoding", "snappy")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("ct=%q status = %d body=%q, want 204", ct, rec.Code, rec.Body.String())
			}
			assertNoWrittenHeaders(t, rec.Header())
			if len(capRec.batches) != 1 || len(capRec.batches[0].Series) != 1 || len(capRec.batches[0].Metadata) != 1 {
				t.Fatalf("ct=%q unexpected batch: %+v", ct, capRec.batches)
			}
			s := capRec.batches[0].Series[0]
			if s.SampleCount != 1 || s.ExemplarCount != 1 || s.HistogramCount != 1 {
				t.Errorf("ct=%q counts = %d/%d/%d, want 1/1/1", ct, s.SampleCount, s.ExemplarCount, s.HistogramCount)
			}
		}
	})

	t.Run("PRW 1.0 metadata-only request passes metadata to pipeline, UTF-8-safely truncates help and unit, and returns 204", func(t *testing.T) {
		capRec := &captureRecorder{}
		h := newTestHandler(capRec, nil, nil)

		longHelp := "a" + strings.Repeat("é", 600) // 1201 bytes; multi-byte rune straddles byte 1024
		longUnit := "u" + strings.Repeat("é", 80)  // 161 bytes; multi-byte rune straddles byte 128
		payload := encodePRW1Request(nil, []testPRW1Meta{
			{typ: 2, family: "demo_mem_bytes", help: longHelp, unit: longUnit},
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
		req.Header.Set("Content-Type", ContentTypePRW1)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d body=%q, want 204", rec.Code, rec.Body.String())
		}
		assertNoWrittenHeaders(t, rec.Header())
		if len(capRec.batches) != 1 || len(capRec.batches[0].Metadata) != 1 {
			t.Fatalf("expected 1 batch with 1 metadata entry, got %+v", capRec.batches)
		}
		m := capRec.batches[0].Metadata[0]
		if m.FamilyName != "demo_mem_bytes" || m.Type != pipeline.MetricTypeGauge {
			t.Errorf("metadata = %+v", m)
		}
		if !utf8.ValidString(m.Help) || len(m.Help) != config.MaxHelpBytes-1 || !strings.HasPrefix(m.Help, "aé") {
			t.Errorf("Help truncation: valid=%v len=%d prefix=%q", utf8.ValidString(m.Help), len(m.Help), m.Help[:min(8, len(m.Help))])
		}
		if !utf8.ValidString(m.Unit) || len(m.Unit) != config.MaxUnitBytes-1 || !strings.HasPrefix(m.Unit, "ué") {
			t.Errorf("Unit truncation: valid=%v len=%d prefix=%q", utf8.ValidString(m.Unit), len(m.Unit), m.Unit[:min(8, len(m.Unit))])
		}
	})

	t.Run("PRW 1.0 partial invalid returns 400 without Written headers and never echoes raw label values", func(t *testing.T) {
		capRec := &captureRecorder{}
		h := newTestHandler(capRec, nil, nil)

		const sensitiveVal = "private-label-value-never-echo"
		payload := encodePRW1Request([]testPRW1Series{
			{
				labels:  []pipeline.LabelPair{{Name: "__name__", Value: "demo_valid"}},
				samples: []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
			},
			{
				// Missing __name__ and carries sensitive value.
				labels:  []pipeline.LabelPair{{Name: "host", Value: sensitiveVal}},
				samples: []testPRW2Sample{{valueBits: math.Float64bits(2), timestamp: 1000}},
			},
		}, nil)

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
		req.Header.Set("Content-Type", ContentTypePRW1)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
		assertNoWrittenHeaders(t, rec.Header())
		if strings.Contains(rec.Body.String(), sensitiveVal) {
			t.Errorf("400 response leaked raw label value: %q", rec.Body.String())
		}
		if len(capRec.batches) != 1 || len(capRec.batches[0].Series) != 1 {
			t.Errorf("valid series was not recorded on partial write: %+v", capRec.batches)
		}
	})
}

func TestPRW2StructuralWholeBatchAndPerSeriesRejections(t *testing.T) {
	t.Run("non-empty symbols[0] rejects whole batch", func(t *testing.T) {
		payload := encodePRW2Request([]string{"nonempty"}, nil, false)
		if _, err := DecodePRW2(payload, PRW2ModeNone); err == nil {
			t.Fatal("expected whole-batch error for non-empty symbols[0]")
		}
	})

	t.Run("odd labels_refs rejects whole batch", func(t *testing.T) {
		payload := encodePRW2Request([]string{"", "__name__", "demo"}, []testPRW2Series{
			{
				labelRefs: []uint32{1, 2, 1}, // odd
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
			},
		}, false)
		if _, err := DecodePRW2(payload, PRW2ModeNone); err == nil {
			t.Fatal("expected whole-batch error for odd labels_refs")
		}
	})

	t.Run("out-of-range symbol ref rejects whole batch", func(t *testing.T) {
		payload := encodePRW2Request([]string{"", "__name__"}, []testPRW2Series{
			{
				labelRefs: []uint32{1, 99},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
			},
		}, false)
		if _, err := DecodePRW2(payload, PRW2ModeNone); err == nil {
			t.Fatal("expected whole-batch error for out-of-range symbol ref")
		}
	})

	t.Run("samples and histograms mutually exclusive in PRW 2.0", func(t *testing.T) {
		payload := encodePRW2Request([]string{"", "__name__", "demo"}, []testPRW2Series{
			{
				labelRefs:  []uint32{1, 2},
				samples:    []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
				histograms: []testPRW2Hist{{sumBits: math.Float64bits(1), timestamp: 1000}},
			},
		}, false)
		res, err := DecodePRW2(payload, PRW2ModeNone)
		if err != nil {
			t.Fatalf("unexpected whole-batch error: %v", err)
		}
		if res.InvalidSeries != 1 || len(res.Batch.Series) != 0 {
			t.Errorf("got InvalidSeries=%d valid=%d, want 1/0", res.InvalidSeries, len(res.Batch.Series))
		}
	})

	t.Run("unsorted and duplicate label names rejected per-series", func(t *testing.T) {
		payload := encodePRW2Request([]string{"", "__name__", "demo", "b", "1", "a", "2"}, []testPRW2Series{
			{
				labelRefs: []uint32{1, 2, 3, 4, 5, 6}, // __name__, b, a -> unsorted!
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
			},
			{
				labelRefs: []uint32{1, 2, 5, 6, 5, 4}, // duplicate "a"
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
			},
		}, false)
		res, err := DecodePRW2(payload, PRW2ModeNone)
		if err != nil {
			t.Fatalf("unexpected whole-batch error: %v", err)
		}
		if res.InvalidSeries != 2 || len(res.Batch.Series) != 0 {
			t.Errorf("got InvalidSeries=%d valid=%d, want 2/0", res.InvalidSeries, len(res.Batch.Series))
		}
	})

	t.Run("invalid UTF-8 label value rejected per-series", func(t *testing.T) {
		payload := encodePRW2Request([]string{"", "__name__", "demo", "bad", "\xff\xfe"}, []testPRW2Series{
			{
				labelRefs: []uint32{1, 2, 3, 4},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
			},
		}, false)
		res, err := DecodePRW2(payload, PRW2ModeNone)
		if err != nil {
			t.Fatalf("unexpected whole-batch error: %v", err)
		}
		if res.InvalidSeries != 1 {
			t.Errorf("InvalidSeries = %d, want 1", res.InvalidSeries)
		}
	})

	t.Run("PRW 2.0 symbol > 4 KiB and PRW 1.0 metric_family_name > 4 KiB reject whole batch", func(t *testing.T) {
		big := strings.Repeat("x", config.MaxSymbolBytes+1)
		p2 := encodePRW2Request([]string{"", big}, nil, false)
		if _, err := DecodePRW2(p2, PRW2ModeNone); err == nil {
			t.Error("DecodePRW2 accepted symbol > 4 KiB")
		}

		p1 := encodePRW1Request(nil, []testPRW1Meta{{typ: 1, family: big}})
		if _, err := DecodePRW1(p1); err == nil {
			t.Error("DecodePRW1 accepted metric_family_name > 4 KiB")
		}
	})

	t.Run("PRW 2.0 gauge histogram in stateless and stateless-st plus negative timestamps", func(t *testing.T) {
		syms := []string{"", "__name__", "demo_gh"}
		// Classic float samples rejected for GAUGEHISTOGRAM in stateless.
		badGH := encodePRW2Request(syms, []testPRW2Series{
			{
				labelRefs: []uint32{1, 2},
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: -500}},
				meta:      testPRW2Meta{present: true, typ: 4}, // GAUGEHISTOGRAM
			},
		}, false)
		resBad, err := DecodePRW2(badGH, PRW2ModeStateless)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resBad.InvalidSeries != 1 {
			t.Errorf("gauge histogram classic sample InvalidSeries = %d, want 1", resBad.InvalidSeries)
		}

		// Native histogram accepted for GAUGEHISTOGRAM without start_timestamp in stateless-st.
		okGH := encodePRW2Request(syms, []testPRW2Series{
			{
				labelRefs:  []uint32{1, 2},
				histograms: []testPRW2Hist{{sumBits: math.Float64bits(2.5), timestamp: -500, startTS: 0}},
				meta:       testPRW2Meta{present: true, typ: 4},
			},
		}, false)
		resOK, err := DecodePRW2(okGH, PRW2ModeStatelessST)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resOK.InvalidSeries != 0 || len(resOK.Batch.Series) != 1 || resOK.Batch.Series[0].MinTimestampMs != -500 {
			t.Errorf("unexpected gauge histogram result: invalid=%d series=%+v", resOK.InvalidSeries, resOK.Batch.Series)
		}
	})

	t.Run("empty 0-byte body and corrupt snappy return 400 with Written:0 on PRW 2.0", func(t *testing.T) {
		h := newTestHandler(nil, nil, nil)
		for _, tc := range []struct {
			name string
			body []byte
		}{
			{"empty body", nil},
			{"corrupt snappy", []byte{0x05, 0xff, 0xff}},
		} {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(tc.body))
			req.Header.Set("Content-Type", ContentTypePRW2)
			req.Header.Set("Content-Encoding", "snappy")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("%s: status = %d, want 400", tc.name, rec.Code)
			}
			assertWrittenHeaders(t, rec.Header(), "0", "0", "0")
		}
	})
}

func TestProtowireAllocationBombRejectedBeforeAllocation(t *testing.T) {
	// 32 MiB of 2-byte empty PRW 2.0 TimeSeries messages (tag 5, len 0: 0x2a, 0x00)
	// = 16,777,216 elements. Standard proto.Unmarshal would allocate GiBs before
	// post-unmarshal checks; incremental protowire must reject at 20,001 with tiny allocs.
	bomb := bytes.Repeat([]byte{0x2a, 0x00}, config.MaxDecodedBytes/2)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	_, err := DecodePRW2(bomb, PRW2ModeNone)

	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("expected whole-batch error for 32 MiB timeseries allocation bomb")
	}
	if allocBytes := after.TotalAlloc - before.TotalAlloc; allocBytes > 1<<20 {
		t.Errorf("DecodePRW2 allocated %d bytes on allocation bomb, want < 1 MiB", allocBytes)
	}

	// Verify end-to-end HTTP rejects the Snappy-compressed bomb with 400 and Written: 0.
	compressed := snappy.Encode(nil, bomb)
	h := newTestHandler(nil, nil, nil)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(compressed))
	req.Header.Set("Content-Type", ContentTypePRW2)
	req.Header.Set("Content-Encoding", "snappy")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("HTTP bomb status = %d, want 400", rec.Code)
	}
	assertWrittenHeaders(t, rec.Header(), "0", "0", "0")

	// Also verify PRW 1.0 empty TimeSeries bomb (tag 1, len 0: 0x0a, 0x00).
	bombV1 := bytes.Repeat([]byte{0x0a, 0x00}, config.MaxTimeSeriesPerRequest+1000)
	if _, err := DecodePRW1(bombV1); err == nil {
		t.Fatal("expected whole-batch error for PRW 1.0 timeseries bomb")
	}

	// Also verify PRW 2.0 packed labels_refs bomb (>320,000 label pairs in 1 series).
	var packed []byte
	for range (config.MaxLabelPairsPerRequest + 10) * 2 {
		packed = protowire.AppendVarint(packed, 1)
	}
	var tsb []byte
	tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
	tsb = protowire.AppendBytes(tsb, packed)
	var reqBomb []byte
	reqBomb = protowire.AppendTag(reqBomb, 4, protowire.BytesType)
	reqBomb = protowire.AppendString(reqBomb, "")
	reqBomb = protowire.AppendTag(reqBomb, 4, protowire.BytesType)
	reqBomb = protowire.AppendString(reqBomb, "x")
	reqBomb = protowire.AppendTag(reqBomb, 5, protowire.BytesType)
	reqBomb = protowire.AppendBytes(reqBomb, tsb)

	if _, err := DecodePRW2(reqBomb, PRW2ModeNone); err == nil {
		t.Fatal("expected whole-batch error for labels_refs bomb exceeding 320,000 pairs")
	}
}

func TestTwoPoolSemaphoresValid32MiBAndLimits(t *testing.T) {
	t.Run("valid 32 MiB decompressed PRW 2.0 payload succeeds without self-deadlock and releases permits", func(t *testing.T) {
		limiter := NewLimiter()
		h := NewHandler(Options{
			Limiter:  limiter,
			Pipeline: &pipeline.Pipeline{},
			Resolver: NewStaticResolver(pipeline.NopRecorder{}),
		})

		// Construct a valid PRW 2.0 payload whose uncompressed size is exactly 32 MiB
		// (33,554,432 bytes), compressing via Snappy well under 8 MiB.
		var raw []byte
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, "")
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, "__name__")
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendString(raw, "demo_32mib_payload")

		tsBytes := encodePRW2Series(testPRW2Series{
			labelRefs: []uint32{1, 2},
			samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1700000000000}},
		})
		var tsField []byte
		tsField = protowire.AppendTag(tsField, 5, protowire.BytesType)
		tsField = protowire.AppendBytes(tsField, tsBytes)

		target := config.MaxDecodedBytes - len(tsField)
		chunk := strings.Repeat("a", config.MaxSymbolBytes) // 4 KiB
		for len(raw) < target {
			remaining := target - len(raw)
			if remaining > config.MaxSymbolBytes+3 {
				raw = protowire.AppendTag(raw, 4, protowire.BytesType)
				raw = protowire.AppendString(raw, chunk)
				continue
			}
			// Exact final symbol to hit exact MaxDecodedBytes.
			// Overhead for tag(1 byte) + length varint(1 or 2 bytes).
			overhead := 2
			if remaining-overhead >= 128 {
				overhead = 3
			}
			strLen := remaining - overhead
			if strLen < 0 {
				break
			}
			raw = protowire.AppendTag(raw, 4, protowire.BytesType)
			raw = protowire.AppendString(raw, strings.Repeat("b", strLen))
			break
		}
		raw = append(raw, tsField...)
		if len(raw) != config.MaxDecodedBytes {
			t.Fatalf("constructed payload size = %d, want exact %d", len(raw), config.MaxDecodedBytes)
		}

		compressed := snappy.Encode(nil, raw)
		if len(compressed) > config.MaxRequestBytes {
			t.Fatalf("compressed payload %d exceeds MaxRequestBytes", len(compressed))
		}

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(compressed))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusNoContent {
			t.Fatalf("32 MiB payload status = %d body=%q, want 204", rec.Code, rec.Body.String())
		}
		assertWrittenHeaders(t, rec.Header(), "1", "0", "0")

		// Confirm both pools returned to zero after request completion.
		if usedA := limiter.PoolA.GlobalUsed(); usedA != 0 {
			t.Errorf("PoolA leaked %d bytes", usedA)
		}
		if usedB := limiter.PoolB.GlobalUsed(); usedB != 0 {
			t.Errorf("PoolB leaked %d bytes", usedB)
		}
	})

	t.Run("decoded > 32 MiB returns 413 with Written:0 before allocating", func(t *testing.T) {
		// Craft a minimal Snappy stream header declaring decodedLen = 32 MiB + 1
		// (only 4 bytes on the wire!).
		var hdr []byte
		hdr = protowire.AppendVarint(hdr, uint64(config.MaxDecodedBytes+1))

		h := newTestHandler(nil, nil, nil)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(hdr))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", rec.Code)
		}
		assertWrittenHeaders(t, rec.Header(), "0", "0", "0")
	})

	t.Run("compressed > 8 MiB returns 413 both with known Content-Length and chunked body", func(t *testing.T) {
		h := newTestHandler(nil, nil, nil)

		// Known Content-Length fast reject.
		req1 := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req1.ContentLength = config.MaxRequestBytes + 1
		req1.Header.Set("Content-Type", ContentTypePRW2)
		req1.Header.Set("Content-Encoding", "snappy")
		rec1 := httptest.NewRecorder()
		h.ServeHTTP(rec1, req1)
		if rec1.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("known Content-Length status = %d, want 413", rec1.Code)
		}
		assertWrittenHeaders(t, rec1.Header(), "0", "0", "0")

		// Unknown Content-Length (-1) streaming reject at 8 MiB + 1.
		req2 := httptest.NewRequest(http.MethodPost, "/api/v1/write", io.LimitReader(zeroReader{}, config.MaxRequestBytes+1))
		req2.ContentLength = -1
		req2.Header.Set("Content-Type", ContentTypePRW2)
		req2.Header.Set("Content-Encoding", "snappy")
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("chunked >8MiB status = %d, want 413", rec2.Code)
		}
		assertWrittenHeaders(t, rec2.Header(), "0", "0", "0")
	})

	t.Run("Pool A and Pool B exhaustion return 429 with Retry-After and Written:0 for PRW 2.0", func(t *testing.T) {
		payload := encodePRW2Request([]string{"", "__name__", "demo"}, []testPRW2Series{
			{labelRefs: []uint32{1, 2}, samples: []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}}},
		}, false)
		compressed := snappy.Encode(nil, payload)

		// Saturate Pool A.
		limA := NewLimiter()
		limA.WaitTimeout = 20 * time.Millisecond
		if err := limA.PoolA.Acquire(context.Background(), config.CompressedPoolGlobal, time.Second); err != nil {
			t.Fatalf("pre-acquire PoolA: %v", err)
		}
		defer limA.PoolA.Release(config.CompressedPoolGlobal)

		hA := NewHandler(Options{Limiter: limA, Resolver: NewStaticResolver(pipeline.NopRecorder{})})
		reqA := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(compressed))
		reqA.Header.Set("Content-Type", ContentTypePRW2)
		reqA.Header.Set("Content-Encoding", "snappy")
		recA := httptest.NewRecorder()
		hA.ServeHTTP(recA, reqA)
		if recA.Code != http.StatusTooManyRequests || recA.Header().Get("Retry-After") != "1" {
			t.Fatalf("PoolA exhausted: status=%d retry=%q, want 429/1", recA.Code, recA.Header().Get("Retry-After"))
		}
		assertWrittenHeaders(t, recA.Header(), "0", "0", "0")

		// Saturate Pool B.
		limB := NewLimiter()
		limB.WaitTimeout = 20 * time.Millisecond
		if err := limB.PoolB.Acquire(context.Background(), config.DecodedPoolGlobal, time.Second); err != nil {
			t.Fatalf("pre-acquire PoolB: %v", err)
		}
		defer limB.PoolB.Release(config.DecodedPoolGlobal)

		hB := NewHandler(Options{Limiter: limB, Resolver: NewStaticResolver(pipeline.NopRecorder{})})
		reqB := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(compressed))
		reqB.Header.Set("Content-Type", ContentTypePRW2)
		reqB.Header.Set("Content-Encoding", "snappy")
		recB := httptest.NewRecorder()
		hB.ServeHTTP(recB, reqB)
		if recB.Code != http.StatusTooManyRequests || recB.Header().Get("Retry-After") != "1" {
			t.Fatalf("PoolB exhausted: status=%d retry=%q, want 429/1", recB.Code, recB.Header().Get("Retry-After"))
		}
		assertWrittenHeaders(t, recB.Header(), "0", "0", "0")
	})

	t.Run("Pool B permits shrink via ReleasePartial before Pipeline.Process executes and release on exit", func(t *testing.T) {
		limiter := NewLimiter()
		var observedPoolA, observedPoolB int64
		rec := recorderFunc(func(_ context.Context, eval pipeline.EvaluatedBatch, _ pipeline.ForwardResult) (pipeline.RecordResult, error) {
			observedPoolA = limiter.PoolA.GlobalUsed()
			observedPoolB = limiter.PoolB.GlobalUsed()
			return (pipeline.NopRecorder{}).Record(context.Background(), eval, pipeline.ForwardResult{Accepted: true})
		})

		h := NewHandler(Options{
			Limiter:       limiter,
			Pipeline:      &pipeline.Pipeline{Recorder: rec},
			Resolver:      NewStaticResolver(rec),
			RetainSamples: true,
		})
		// Pad symbol table with unused 4 KiB symbols so decodedLen (~16 KiB) is
		// much larger than EstBatchBytes (~164 B) and ReleasePartial must shrink Pool B.
		syms := []string{"", "__name__", "demo", strings.Repeat("p", 4096), strings.Repeat("q", 4096), strings.Repeat("r", 4096), strings.Repeat("s", 4096)}
		payload := encodePRW2Request(syms, []testPRW2Series{
			{labelRefs: []uint32{1, 2}, samples: []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}}},
		}, false)
		expectedRes, err := DecodePRW2WithOptions(payload, PRW2ModeNone, DecodeOptions{RetainSamples: true})
		if err != nil {
			t.Fatalf("DecodePRW2WithOptions: %v", err)
		}
		if expectedRes.EstBatchBytes <= 0 || expectedRes.EstBatchBytes >= int64(len(payload)) {
			t.Fatalf("expected 0 < EstBatchBytes (%d) < decodedLen (%d)", expectedRes.EstBatchBytes, len(payload))
		}

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)

		if w.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", w.Code)
		}
		if observedPoolA != 0 || observedPoolB != expectedRes.EstBatchBytes {
			t.Errorf("permits held during Pipeline.Process: PoolA=%d PoolB=%d, want 0/%d", observedPoolA, observedPoolB, expectedRes.EstBatchBytes)
		}
		if limiter.PoolA.GlobalUsed() != 0 || limiter.PoolB.GlobalUsed() != 0 {
			t.Errorf("permits leaked after ServeHTTP: PoolA=%d PoolB=%d", limiter.PoolA.GlobalUsed(), limiter.PoolB.GlobalUsed())
		}

		// Also verify Pool B releases to 0 when Stage 5 Recorder returns an error.
		errRec := recorderFunc(func(context.Context, pipeline.EvaluatedBatch, pipeline.ForwardResult) (pipeline.RecordResult, error) {
			return pipeline.RecordResult{}, errors.New("recorder failure")
		})
		hErr := NewHandler(Options{
			Limiter:       limiter,
			Pipeline:      &pipeline.Pipeline{Recorder: errRec},
			Resolver:      NewStaticResolver(errRec),
			RetainSamples: true,
		})
		req2 := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
		req2.Header.Set("Content-Type", ContentTypePRW2)
		req2.Header.Set("Content-Encoding", "snappy")
		w2 := httptest.NewRecorder()
		hErr.ServeHTTP(w2, req2)
		if w2.Code != http.StatusInternalServerError {
			t.Fatalf("recorder error status = %d, want 500", w2.Code)
		}
		if limiter.PoolB.GlobalUsed() != 0 {
			t.Errorf("PoolB leaked %d bytes on recorder error", limiter.PoolB.GlobalUsed())
		}
	})

	t.Run("global count semaphore exhaustion returns 429 pre-negotiation without Written headers", func(t *testing.T) {
		lim := &Limiter{
			Inflight:    limit.NewCountSemaphore(1),
			PoolA:       limit.NewBytePool(config.CompressedPoolGlobal),
			PoolB:       limit.NewBytePool(config.DecodedPoolGlobal),
			WaitTimeout: 20 * time.Millisecond,
		}
		if err := lim.Inflight.Acquire(context.Background(), time.Second); err != nil {
			t.Fatalf("acquire inflight: %v", err)
		}
		defer lim.Inflight.Release()

		h := NewHandler(Options{Limiter: lim, Resolver: NewStaticResolver(pipeline.NopRecorder{})})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", nil)
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "1" {
			t.Fatalf("status=%d retry=%q, want 429/1", rec.Code, rec.Header().Get("Retry-After"))
		}
		assertNoWrittenHeaders(t, rec.Header())
	})
}

func TestBytePoolConcurrentAcquireRelease(t *testing.T) {
	pool := limit.NewBytePool(1024)
	const workers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for range workers {
		wg.Go(func() {
			for range 20 {
				if err := pool.Acquire(context.Background(), 256, 2*time.Second); err != nil {
					errCh <- err
					return
				}
				time.Sleep(time.Millisecond)
				pool.Release(256)
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent BytePool error: %v", err)
	}
	if used := pool.GlobalUsed(); used != 0 {
		t.Errorf("GlobalUsed after all releases = %d, want 0", used)
	}
	if err := pool.Acquire(context.Background(), 1025, time.Second); !errors.Is(err, limit.ErrPoolLimitExceeded) {
		t.Errorf("Acquire(>limit) err = %v, want ErrPoolLimitExceeded", err)
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

type recorderFunc func(context.Context, pipeline.EvaluatedBatch, pipeline.ForwardResult) (pipeline.RecordResult, error)

func (f recorderFunc) Record(ctx context.Context, eval pipeline.EvaluatedBatch, fwd pipeline.ForwardResult) (pipeline.RecordResult, error) {
	return f(ctx, eval, fwd)
}

func encodeRawValidIntHist(count uint64, sum float64, ts int64) []byte {
	var span []byte
	span = protowire.AppendTag(span, 1, protowire.VarintType)
	span = protowire.AppendVarint(span, protowire.EncodeZigZag(0))
	span = protowire.AppendTag(span, 2, protowire.VarintType)
	span = protowire.AppendVarint(span, 1)

	var hb []byte
	hb = protowire.AppendTag(hb, 1, protowire.VarintType)
	hb = protowire.AppendVarint(hb, count)
	hb = protowire.AppendTag(hb, 3, protowire.Fixed64Type)
	hb = protowire.AppendFixed64(hb, math.Float64bits(sum))
	hb = protowire.AppendTag(hb, 11, protowire.BytesType)
	hb = protowire.AppendBytes(hb, span)
	hb = protowire.AppendTag(hb, 12, protowire.VarintType)
	hb = protowire.AppendVarint(hb, protowire.EncodeZigZag(int64(count)))
	hb = protowire.AppendTag(hb, 15, protowire.VarintType)
	hb = appendSignedVarint(hb, ts)
	return hb
}

func encodeRawInvalidSchemaHist(ts int64) []byte {
	var hb []byte
	hb = protowire.AppendTag(hb, 4, protowire.VarintType)
	hb = protowire.AppendVarint(hb, protowire.EncodeZigZag(99)) // invalid schema
	hb = protowire.AppendTag(hb, 15, protowire.VarintType)
	hb = appendSignedVarint(hb, ts)
	return hb
}

func TestM9HistogramExemplarRollbackAndRetainToggle(t *testing.T) {
	t.Run("PRW 2.0 per-series invalid histogram rolls back partial payload slices and leaves siblings intact", func(t *testing.T) {
		var raw []byte
		for _, sym := range []string{"", "__name__", "valid_a", "bad_b", "valid_c", "trace_id", "t1"} {
			raw = protowire.AppendTag(raw, 4, protowire.BytesType)
			raw = protowire.AppendString(raw, sym)
		}

		appendSeries := func(nameRef uint32, hists [][]byte, withEx bool) {
			var tsb []byte
			var refs []byte
			refs = protowire.AppendVarint(refs, 1)
			refs = protowire.AppendVarint(refs, uint64(nameRef))
			tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
			tsb = protowire.AppendBytes(tsb, refs)
			for _, hb := range hists {
				tsb = protowire.AppendTag(tsb, 3, protowire.BytesType)
				tsb = protowire.AppendBytes(tsb, hb)
			}
			if withEx {
				var exRefs []byte
				exRefs = protowire.AppendVarint(exRefs, 5)
				exRefs = protowire.AppendVarint(exRefs, 6)
				var eb []byte
				eb = protowire.AppendTag(eb, 1, protowire.BytesType)
				eb = protowire.AppendBytes(eb, exRefs)
				eb = protowire.AppendTag(eb, 2, protowire.Fixed64Type)
				eb = protowire.AppendFixed64(eb, math.Float64bits(0.5))
				eb = protowire.AppendTag(eb, 3, protowire.VarintType)
				eb = appendSignedVarint(eb, 1000)
				tsb = protowire.AppendTag(tsb, 4, protowire.BytesType)
				tsb = protowire.AppendBytes(tsb, eb)
			}
			raw = protowire.AppendTag(raw, 5, protowire.BytesType)
			raw = protowire.AppendBytes(raw, tsb)
		}

		// Series A: 1 valid histogram + 1 valid exemplar.
		appendSeries(2, [][]byte{encodeRawValidIntHist(3, 1.5, 1000)}, true)
		// Series B: 1 valid histogram + 1 valid exemplar THEN 1 invalid histogram -> must roll back BOTH!
		appendSeries(3, [][]byte{encodeRawValidIntHist(7, 3.5, 2000), encodeRawInvalidSchemaHist(2500)}, true)
		// Series C: 1 valid histogram + 1 valid exemplar.
		appendSeries(4, [][]byte{encodeRawValidIntHist(5, 2.5, 3000)}, true)

		capRec := &captureRecorder{}
		h := NewHandler(Options{
			Pipeline:      &pipeline.Pipeline{Recorder: capRec},
			Resolver:      NewStaticResolver(capRec),
			RetainSamples: true,
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d body=%q, want 400", rec.Code, rec.Body.String())
		}
		// Exact PRW 2.0 Written headers reflect ONLY valid series A and C (2 histograms, 2 exemplars).
		assertWrittenHeaders(t, rec.Header(), "0", "2", "2")
		if len(capRec.batches) != 1 {
			t.Fatalf("expected 1 batch, got %d", len(capRec.batches))
		}
		b := capRec.batches[0]
		if len(b.Series) != 2 {
			t.Fatalf("len(Series) = %d, want 2", len(b.Series))
		}
		if len(b.Histograms) != 2 || len(b.Exemplars) != 2 || len(b.ExemplarLabels) != 2 {
			t.Fatalf("orphaned payload entries after rollback: hists=%d ex=%d exLabels=%d, want 2/2/2",
				len(b.Histograms), len(b.Exemplars), len(b.ExemplarLabels))
		}
		if b.Histograms[0].Int.Count != 3 || b.Histograms[1].Int.Count != 5 {
			t.Fatalf("surviving histogram counts = %d,%d, want 3,5", b.Histograms[0].Int.Count, b.Histograms[1].Int.Count)
		}
		if b.Series[0].HistogramsOff != 0 || b.Series[0].HistogramsLen != 1 || b.Series[1].HistogramsOff != 1 || b.Series[1].HistogramsLen != 1 {
			t.Fatalf("unexpected histogram offsets: s0=%+v s1=%+v", b.Series[0], b.Series[1])
		}

		// Same payload with RetainSamples: false must STILL return 400 with exact Written headers
		// and allocate zero payload slices.
		capRecNoRetain := &captureRecorder{}
		hNoRetain := NewHandler(Options{
			Pipeline:      &pipeline.Pipeline{Recorder: capRecNoRetain},
			Resolver:      NewStaticResolver(capRecNoRetain),
			RetainSamples: false,
		})
		req2 := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
		req2.Header.Set("Content-Type", ContentTypePRW2)
		req2.Header.Set("Content-Encoding", "snappy")
		rec2 := httptest.NewRecorder()
		hNoRetain.ServeHTTP(rec2, req2)

		if rec2.Code != http.StatusBadRequest {
			t.Fatalf("RetainSamples=false status = %d, want 400", rec2.Code)
		}
		assertWrittenHeaders(t, rec2.Header(), "0", "2", "2")
		b2 := capRecNoRetain.batches[0]
		if b2.FloatSamples != nil || b2.Histograms != nil || b2.Exemplars != nil || b2.ExemplarLabels != nil {
			t.Fatalf("RetainSamples=false allocated payload slices")
		}
	})

	t.Run("PRW 1.0 per-series invalid histogram and exemplar rollback", func(t *testing.T) {
		appendSeries := func(dst []byte, name string, hists [][]byte, badExemplar bool) []byte {
			var lb []byte
			lb = protowire.AppendTag(lb, 1, protowire.BytesType)
			lb = protowire.AppendString(lb, "__name__")
			lb = protowire.AppendTag(lb, 2, protowire.BytesType)
			lb = protowire.AppendString(lb, name)

			var tsb []byte
			tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
			tsb = protowire.AppendBytes(tsb, lb)
			for _, hb := range hists {
				tsb = protowire.AppendTag(tsb, 4, protowire.BytesType)
				tsb = protowire.AppendBytes(tsb, hb)
			}
			if badExemplar {
				// Exemplar exceeding MaxExemplarLabelBytes (512).
				var elb []byte
				elb = protowire.AppendTag(elb, 1, protowire.BytesType)
				elb = protowire.AppendString(elb, "trace_id")
				elb = protowire.AppendTag(elb, 2, protowire.BytesType)
				elb = protowire.AppendString(elb, strings.Repeat("x", config.MaxExemplarLabelBytes+1))
				var eb []byte
				eb = protowire.AppendTag(eb, 1, protowire.BytesType)
				eb = protowire.AppendBytes(eb, elb)
				eb = protowire.AppendTag(eb, 2, protowire.Fixed64Type)
				eb = protowire.AppendFixed64(eb, math.Float64bits(1.0))
				tsb = protowire.AppendTag(tsb, 3, protowire.BytesType)
				tsb = protowire.AppendBytes(tsb, eb)
			}
			dst = protowire.AppendTag(dst, 1, protowire.BytesType)
			return protowire.AppendBytes(dst, tsb)
		}

		var raw []byte
		raw = appendSeries(raw, "ok_1", [][]byte{encodeRawValidIntHist(4, 2.0, 1000)}, false)
		raw = appendSeries(raw, "bad_ex", [][]byte{encodeRawValidIntHist(8, 4.0, 2000)}, true)
		raw = appendSeries(raw, "ok_2", [][]byte{encodeRawValidIntHist(6, 3.0, 3000)}, false)

		res, err := DecodePRW1WithOptions(raw, DecodeOptions{RetainSamples: true})
		if err != nil {
			t.Fatalf("DecodePRW1WithOptions: %v", err)
		}
		if res.InvalidSeries != 1 || res.FirstInvalidReason != "exemplar_label_bytes_exceeded" {
			t.Fatalf("got invalid=%d reason=%q", res.InvalidSeries, res.FirstInvalidReason)
		}
		if len(res.Batch.Series) != 2 || len(res.Batch.Histograms) != 2 {
			t.Fatalf("got series=%d hists=%d, want 2/2", len(res.Batch.Series), len(res.Batch.Histograms))
		}
		if res.Batch.Histograms[0].Int.Count != 4 || res.Batch.Histograms[1].Int.Count != 6 {
			t.Fatalf("surviving PRW1 counts = %d,%d, want 4,6", res.Batch.Histograms[0].Int.Count, res.Batch.Histograms[1].Int.Count)
		}
	})

	t.Run("per-histogram structural caps reject per-series and whole-request caps abort batch", func(t *testing.T) {
		// Per-histogram > 1024 buckets -> partial invalid, not whole-batch error.
		var packedDeltas []byte
		for range config.MaxHistogramBucketsPerSample + 1 {
			packedDeltas = protowire.AppendVarint(packedDeltas, protowire.EncodeZigZag(1))
		}
		var bigHist []byte
		bigHist = protowire.AppendTag(bigHist, 12, protowire.BytesType)
		bigHist = protowire.AppendBytes(bigHist, packedDeltas)

		var tsb []byte
		var refs []byte
		refs = protowire.AppendVarint(refs, 1)
		refs = protowire.AppendVarint(refs, 2)
		tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, refs)
		tsb = protowire.AppendTag(tsb, 3, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, bigHist)

		var raw []byte
		for _, sym := range []string{"", "__name__", "oversized_hist"} {
			raw = protowire.AppendTag(raw, 4, protowire.BytesType)
			raw = protowire.AppendString(raw, sym)
		}
		raw = protowire.AppendTag(raw, 5, protowire.BytesType)
		raw = protowire.AppendBytes(raw, tsb)

		res, err := DecodePRW2WithOptions(raw, PRW2ModeNone, DecodeOptions{RetainSamples: true})
		if err != nil {
			t.Fatalf("unexpected whole-batch error: %v", err)
		}
		if res.InvalidSeries != 1 || res.FirstInvalidReason != "histogram_buckets_limit_exceeded" {
			t.Fatalf("got invalid=%d reason=%q", res.InvalidSeries, res.FirstInvalidReason)
		}

		// Whole-request > 200,000 histogram buckets -> abort whole batch with error.
		var bombDeltas []byte
		for range config.MaxHistogramBucketsPerRequest + 1 {
			bombDeltas = protowire.AppendVarint(bombDeltas, 0)
		}
		var bombHist []byte
		bombHist = protowire.AppendTag(bombHist, 12, protowire.BytesType)
		bombHist = protowire.AppendBytes(bombHist, bombDeltas)

		var bombTS []byte
		bombTS = protowire.AppendTag(bombTS, 1, protowire.BytesType)
		bombTS = protowire.AppendBytes(bombTS, refs)
		bombTS = protowire.AppendTag(bombTS, 3, protowire.BytesType)
		bombTS = protowire.AppendBytes(bombTS, bombHist)

		var bombReq []byte
		for _, sym := range []string{"", "__name__", "bomb_hist"} {
			bombReq = protowire.AppendTag(bombReq, 4, protowire.BytesType)
			bombReq = protowire.AppendString(bombReq, sym)
		}
		bombReq = protowire.AppendTag(bombReq, 5, protowire.BytesType)
		bombReq = protowire.AppendBytes(bombReq, bombTS)

		if _, err := DecodePRW2WithOptions(bombReq, PRW2ModeNone, DecodeOptions{RetainSamples: true}); err == nil {
			t.Fatal("expected whole-batch error when histogram buckets exceed MaxHistogramBucketsPerRequest")
		}

		// Odd exemplar labels_refs in PRW 2.0 aborts whole batch.
		var oddEx []byte
		oddEx = protowire.AppendTag(oddEx, 1, protowire.VarintType)
		oddEx = protowire.AppendVarint(oddEx, 1) // odd count
		var oddTS []byte
		oddTS = protowire.AppendTag(oddTS, 1, protowire.BytesType)
		oddTS = protowire.AppendBytes(oddTS, refs)
		oddTS = protowire.AppendTag(oddTS, 4, protowire.BytesType)
		oddTS = protowire.AppendBytes(oddTS, oddEx)
		var oddReq []byte
		for _, sym := range []string{"", "__name__", "odd_ex"} {
			oddReq = protowire.AppendTag(oddReq, 4, protowire.BytesType)
			oddReq = protowire.AppendString(oddReq, sym)
		}
		oddReq = protowire.AppendTag(oddReq, 5, protowire.BytesType)
		oddReq = protowire.AppendBytes(oddReq, oddTS)
		if _, err := DecodePRW2WithOptions(oddReq, PRW2ModeNone, DecodeOptions{RetainSamples: false}); err == nil {
			t.Fatal("expected whole-batch error for odd exemplar labels_refs")
		}
	})
}

func TestM9MaxBatchBytes413AndReserveExtra429(t *testing.T) {
	t.Run("DecodeOptions.MaxBatchBytes returns ErrBatchTooLarge", func(t *testing.T) {
		p2 := encodePRW2Request([]string{"", "__name__", "demo"}, []testPRW2Series{
			{labelRefs: []uint32{1, 2}, samples: []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}}},
		}, false)
		if _, err := DecodePRW2WithOptions(p2, PRW2ModeNone, DecodeOptions{RetainSamples: true, MaxBatchBytes: 64}); !errors.Is(err, ErrBatchTooLarge) {
			t.Fatalf("DecodePRW2WithOptions err = %v, want ErrBatchTooLarge", err)
		}

		p1 := encodePRW1Request([]testPRW1Series{
			{labels: []pipeline.LabelPair{{Name: "__name__", Value: "demo"}}, samples: []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}}},
		}, nil)
		if _, err := DecodePRW1WithOptions(p1, DecodeOptions{RetainSamples: true, MaxBatchBytes: 64}); !errors.Is(err, ErrBatchTooLarge) {
			t.Fatalf("DecodePRW1WithOptions err = %v, want ErrBatchTooLarge", err)
		}
	})

	t.Run("HTTP handler maps ReserveExtra Pool B saturation to 429 with Retry-After:1 and zero permit leak", func(t *testing.T) {
		// Construct a small packed PRW 2.0 payload (~1 KiB uncompressed) that expands to
		// > 8 KiB of Batch SeriesRecord + LabelPair structs, saturating a 4 KiB Pool B
		// during ReserveExtra after passing initial PoolB.Acquire(decodedLen).
		syms := []string{"", "__name__", "m"}
		var labelRefs []uint32
		labelRefs = append(labelRefs, 1, 2)
		for i := range 15 {
			syms = append(syms, fmt.Sprintf("l%02d", i), "v")
			labelRefs = append(labelRefs, uint32(3+i*2), uint32(4+i*2))
		}
		series := make([]testPRW2Series, 20)
		for i := range series {
			series[i] = testPRW2Series{
				labelRefs: labelRefs,
				samples:   []testPRW2Sample{{valueBits: math.Float64bits(float64(i)), timestamp: 1000}},
			}
		}
		raw := encodePRW2Request(syms, series, false)
		estRes, err := DecodePRW2WithOptions(raw, PRW2ModeNone, DecodeOptions{RetainSamples: true})
		if err != nil {
			t.Fatalf("baseline decode: %v", err)
		}
		// Pick PoolB cap strictly between decodedLen and EstBatchBytes.
		poolBCap := int64(len(raw)) + 256
		if poolBCap >= estRes.EstBatchBytes {
			t.Fatalf("expected EstBatchBytes (%d) > len(raw)+256 (%d)", estRes.EstBatchBytes, poolBCap)
		}

		lim := &Limiter{
			Inflight:    limit.NewCountSemaphore(config.MaxInflightWrites),
			PoolA:       limit.NewBytePool(config.CompressedPoolGlobal),
			PoolB:       limit.NewBytePool(poolBCap),
			WaitTimeout: 50 * time.Millisecond,
		}
		h := NewHandler(Options{
			Limiter:       lim,
			Pipeline:      &pipeline.Pipeline{},
			Resolver:      NewStaticResolver(pipeline.NopRecorder{}),
			RetainSamples: true,
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "1" {
			t.Fatalf("status=%d retry=%q body=%q, want 429/1", rec.Code, rec.Header().Get("Retry-After"), rec.Body.String())
		}
		assertWrittenHeaders(t, rec.Header(), "0", "0", "0")
		if lim.PoolA.GlobalUsed() != 0 || lim.PoolB.GlobalUsed() != 0 {
			t.Fatalf("permits leaked after 429: PoolA=%d PoolB=%d", lim.PoolA.GlobalUsed(), lim.PoolB.GlobalUsed())
		}
	})

	t.Run("HTTP handler maps EstBatchBytes > MaxBatchBytes (32 MiB) to non-retryable 413 with Written:0", func(t *testing.T) {
		// Build a valid PRW 2.0 payload staying within every structural cap and
		// well under 32 MiB on the wire, whose retained Go-heap estimate exceeds 32 MiB:
		// 20,000 series x (16 labels + 1 valid 10-bucket histogram + 1 exemplar with 24 2-byte labels):
		//   SeriesRecords:   20,000 * 96              =  1.92 MB
		//   LabelPairs:      320,000 * 32             = 10.24 MB
		//   Histograms:      20,000 * (160+10*16+8)   =  6.56 MB (200,000 buckets <= 200,000 cap)
		//   Exemplars:       20,000 * (64 + 24*32)    = 16.64 MB (960,000 ex bytes < 1 MiB cap)
		//   Total EstBatchBytes                       = ~35.36 MB > 32 MiB (33.55 MB)!
		syms := []string{"", "__name__", "m"}
		var seriesLabelRefs []uint32
		seriesLabelRefs = append(seriesLabelRefs, 1, 2)
		for i := range 15 {
			syms = append(syms, fmt.Sprintf("a%02d", i), "1")
			seriesLabelRefs = append(seriesLabelRefs, uint32(3+i*2), uint32(4+i*2))
		}
		var exLabelRefs []byte
		for i := range 24 {
			nameIdx := uint64(len(syms))
			syms = append(syms, string(rune('a'+i)))
			valIdx := uint64(len(syms))
			syms = append(syms, "x")
			exLabelRefs = protowire.AppendVarint(exLabelRefs, nameIdx)
			exLabelRefs = protowire.AppendVarint(exLabelRefs, valIdx)
		}

		var packedSeriesRefs []byte
		for _, r := range seriesLabelRefs {
			packedSeriesRefs = protowire.AppendVarint(packedSeriesRefs, uint64(r))
		}

		// Valid 10-bucket integer histogram (1 span of length 10, deltas [1,0,...,0] => sum 10 == CountInt 10).
		var hSpan []byte
		hSpan = protowire.AppendTag(hSpan, 1, protowire.VarintType)
		hSpan = protowire.AppendVarint(hSpan, protowire.EncodeZigZag(0))
		hSpan = protowire.AppendTag(hSpan, 2, protowire.VarintType)
		hSpan = protowire.AppendVarint(hSpan, 10)
		var packedDeltas []byte
		packedDeltas = protowire.AppendVarint(packedDeltas, protowire.EncodeZigZag(1))
		for range 9 {
			packedDeltas = protowire.AppendVarint(packedDeltas, 0)
		}
		var hb []byte
		hb = protowire.AppendTag(hb, 1, protowire.VarintType)
		hb = protowire.AppendVarint(hb, 10)
		hb = protowire.AppendTag(hb, 3, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(5.0))
		hb = protowire.AppendTag(hb, 11, protowire.BytesType)
		hb = protowire.AppendBytes(hb, hSpan)
		hb = protowire.AppendTag(hb, 12, protowire.BytesType)
		hb = protowire.AppendBytes(hb, packedDeltas)
		hb = protowire.AppendTag(hb, 15, protowire.VarintType)
		hb = appendSignedVarint(hb, 1000)

		var eb []byte
		eb = protowire.AppendTag(eb, 1, protowire.BytesType)
		eb = protowire.AppendBytes(eb, exLabelRefs)
		eb = protowire.AppendTag(eb, 2, protowire.Fixed64Type)
		eb = protowire.AppendFixed64(eb, math.Float64bits(1.0))
		eb = protowire.AppendTag(eb, 3, protowire.VarintType)
		eb = appendSignedVarint(eb, 1000)

		var tsb []byte
		tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, packedSeriesRefs)
		tsb = protowire.AppendTag(tsb, 3, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, hb)
		tsb = protowire.AppendTag(tsb, 4, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, eb)

		var tsField []byte
		tsField = protowire.AppendTag(tsField, 5, protowire.BytesType)
		tsField = protowire.AppendBytes(tsField, tsb)

		var raw []byte
		for _, sym := range syms {
			raw = protowire.AppendTag(raw, 4, protowire.BytesType)
			raw = protowire.AppendString(raw, sym)
		}
		for range config.MaxTimeSeriesPerRequest {
			raw = append(raw, tsField...)
		}
		if len(raw) >= config.MaxDecodedBytes {
			t.Fatalf("test setup error: raw len %d >= MaxDecodedBytes %d", len(raw), config.MaxDecodedBytes)
		}

		lim := NewLimiter()
		h := NewHandler(Options{
			Limiter:       lim,
			Pipeline:      &pipeline.Pipeline{},
			Resolver:      NewStaticResolver(pipeline.NopRecorder{}),
			RetainSamples: true,
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d body=%q, want 413", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Retry-After") != "" {
			t.Fatalf("413 must be non-retryable, got Retry-After=%q", rec.Header().Get("Retry-After"))
		}
		assertWrittenHeaders(t, rec.Header(), "0", "0", "0")
		if lim.PoolA.GlobalUsed() != 0 || lim.PoolB.GlobalUsed() != 0 {
			t.Fatalf("permits leaked after 413: PoolA=%d PoolB=%d", lim.PoolA.GlobalUsed(), lim.PoolB.GlobalUsed())
		}
	})
}

func TestM9InvalidSeriesRollbackRestoresBudget(t *testing.T) {
	// Helper for a valid 10-bucket integer histogram (1 span of 10, sum 10 == CountInt 10).
	makeValid10BucketHist := func() []byte {
		var hSpan []byte
		hSpan = protowire.AppendTag(hSpan, 1, protowire.VarintType)
		hSpan = protowire.AppendVarint(hSpan, protowire.EncodeZigZag(0))
		hSpan = protowire.AppendTag(hSpan, 2, protowire.VarintType)
		hSpan = protowire.AppendVarint(hSpan, 10)
		var packedDeltas []byte
		packedDeltas = protowire.AppendVarint(packedDeltas, protowire.EncodeZigZag(1))
		for range 9 {
			packedDeltas = protowire.AppendVarint(packedDeltas, 0)
		}
		var hb []byte
		hb = protowire.AppendTag(hb, 1, protowire.VarintType)
		hb = protowire.AppendVarint(hb, 10)
		hb = protowire.AppendTag(hb, 3, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(5.0))
		hb = protowire.AppendTag(hb, 11, protowire.BytesType)
		hb = protowire.AppendBytes(hb, hSpan)
		hb = protowire.AppendTag(hb, 12, protowire.BytesType)
		hb = protowire.AppendBytes(hb, packedDeltas)
		hb = protowire.AppendTag(hb, 15, protowire.VarintType)
		hb = appendSignedVarint(hb, 1000)
		return hb
	}

	t.Run("PRW 2.0 discarded invalid series roll back budget, symbol charges, and survive partial-write HTTP 400", func(t *testing.T) {
		// 19,998 invalid series (missing __name__, each charging 16 labels + 10-bucket hist + 25-label exemplar
		// = 1,704 B each => ~34.08 MB > 32 MiB MaxBatchBytes cumulatively) bracketed by 2 valid series.
		syms := []string{"", "__name__", "surviving_a", "surviving_b"}
		var badLabelRefs []byte
		for i := range 16 {
			nIdx := uint64(len(syms))
			syms = append(syms, fmt.Sprintf("a%02d", i))
			vIdx := uint64(len(syms))
			syms = append(syms, "1")
			badLabelRefs = protowire.AppendVarint(badLabelRefs, nIdx)
			badLabelRefs = protowire.AppendVarint(badLabelRefs, vIdx)
		}
		var exLabelRefs []byte
		for i := range 25 {
			nIdx := uint64(len(syms))
			syms = append(syms, string(rune('a'+i)))
			vIdx := uint64(len(syms))
			syms = append(syms, "x")
			exLabelRefs = protowire.AppendVarint(exLabelRefs, nIdx)
			exLabelRefs = protowire.AppendVarint(exLabelRefs, vIdx)
		}

		hb := makeValid10BucketHist()
		var eb []byte
		eb = protowire.AppendTag(eb, 1, protowire.BytesType)
		eb = protowire.AppendBytes(eb, exLabelRefs)
		eb = protowire.AppendTag(eb, 2, protowire.Fixed64Type)
		eb = protowire.AppendFixed64(eb, math.Float64bits(1.0))
		eb = protowire.AppendTag(eb, 3, protowire.VarintType)
		eb = appendSignedVarint(eb, 1000)

		var badTS []byte
		badTS = protowire.AppendTag(badTS, 1, protowire.BytesType)
		badTS = protowire.AppendBytes(badTS, badLabelRefs)
		badTS = protowire.AppendTag(badTS, 3, protowire.BytesType)
		badTS = protowire.AppendBytes(badTS, hb)
		badTS = protowire.AppendTag(badTS, 4, protowire.BytesType)
		badTS = protowire.AppendBytes(badTS, eb)
		var badTSField []byte
		badTSField = protowire.AppendTag(badTSField, 5, protowire.BytesType)
		badTSField = protowire.AppendBytes(badTSField, badTS)

		validA := encodePRW2Series(testPRW2Series{
			labelRefs: []uint32{1, 2},
			samples:   []testPRW2Sample{{valueBits: math.Float64bits(11), timestamp: 1000}},
		})
		validB := encodePRW2Series(testPRW2Series{
			labelRefs: []uint32{1, 3},
			samples:   []testPRW2Sample{{valueBits: math.Float64bits(22), timestamp: 2000}},
		})

		var raw []byte
		for _, sym := range syms {
			raw = protowire.AppendTag(raw, 4, protowire.BytesType)
			raw = protowire.AppendString(raw, sym)
		}
		raw = protowire.AppendTag(raw, 5, protowire.BytesType)
		raw = protowire.AppendBytes(raw, validA)
		const invalidCount = config.MaxTimeSeriesPerRequest - 2
		for range invalidCount {
			raw = append(raw, badTSField...)
		}
		raw = protowire.AppendTag(raw, 5, protowire.BytesType)
		raw = protowire.AppendBytes(raw, validB)

		lim := NewLimiter()
		capRec := &captureRecorder{}
		h := NewHandler(Options{
			Limiter:       lim,
			Pipeline:      &pipeline.Pipeline{Recorder: capRec},
			Resolver:      NewStaticResolver(capRec),
			RetainSamples: true,
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d body=%q, want 400 (partial write, not 413)", rec.Code, rec.Body.String())
		}
		assertWrittenHeaders(t, rec.Header(), "2", "0", "0")
		if len(capRec.batches) != 1 || len(capRec.batches[0].Series) != 2 {
			t.Fatalf("expected 1 batch with 2 surviving series, got %d batches", len(capRec.batches))
		}
		b := capRec.batches[0]
		if len(b.FloatSamples) != 2 || b.FloatSamples[0].Value != 11 || b.FloatSamples[1].Value != 22 {
			t.Fatalf("surviving float samples = %+v, want [11, 22]", b.FloatSamples)
		}
		if len(b.Histograms) != 0 || len(b.Exemplars) != 0 || len(b.ExemplarLabels) != 0 {
			t.Fatalf("leaked rolled-back payloads: hists=%d ex=%d exL=%d", len(b.Histograms), len(b.Exemplars), len(b.ExemplarLabels))
		}
		if lim.PoolA.GlobalUsed() != 0 || lim.PoolB.GlobalUsed() != 0 {
			t.Fatalf("permits leaked: PoolA=%d PoolB=%d", lim.PoolA.GlobalUsed(), lim.PoolB.GlobalUsed())
		}

		// Verify symbolCharged rollback: a 2 KiB symbol first touched by an invalid series
		// MUST still be charged when referenced by a later valid series.
		bigSym := strings.Repeat("z", 2048)
		symRollbackRaw := encodePRW2Request(
			[]string{"", "__name__", "ok_metric", "k", bigSym},
			[]testPRW2Series{
				{
					// Missing __name__ -> invalid after charging bigSym.
					labelRefs: []uint32{3, 4},
					samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
				},
				{
					// Valid series referencing the same bigSym.
					labelRefs: []uint32{1, 2, 3, 4},
					samples:   []testPRW2Sample{{valueBits: math.Float64bits(2), timestamp: 2000}},
				},
			},
			false,
		)
		resSym, err := DecodePRW2WithOptions(symRollbackRaw, PRW2ModeNone, DecodeOptions{
			RetainSamples: true,
			MaxBatchBytes: 16 << 10,
		})
		if err != nil {
			t.Fatalf("symbol rollback decode: %v", err)
		}
		if resSym.InvalidSeries != 1 || len(resSym.Batch.Series) != 1 {
			t.Fatalf("got invalid=%d valid=%d, want 1/1", resSym.InvalidSeries, len(resSym.Batch.Series))
		}
		if resSym.EstBatchBytes < int64(len(bigSym)) {
			t.Fatalf("EstBatchBytes = %d, want >= %d (bigSym must be charged to surviving series)", resSym.EstBatchBytes, len(bigSym))
		}
	})

	t.Run("PRW 1.0 discarded invalid series roll back budget and survive partial-write HTTP 400", func(t *testing.T) {
		hb := makeValid10BucketHist()

		var badTS []byte
		for i := range 16 {
			var lb []byte
			lb = protowire.AppendTag(lb, 1, protowire.BytesType)
			lb = protowire.AppendString(lb, fmt.Sprintf("a%02d", i))
			lb = protowire.AppendTag(lb, 2, protowire.BytesType)
			lb = protowire.AppendString(lb, "1")
			badTS = protowire.AppendTag(badTS, 1, protowire.BytesType)
			badTS = protowire.AppendBytes(badTS, lb)
		}
		var eb []byte
		for i := range 25 {
			var elb []byte
			elb = protowire.AppendTag(elb, 1, protowire.BytesType)
			elb = protowire.AppendString(elb, string(rune('a'+i)))
			elb = protowire.AppendTag(elb, 2, protowire.BytesType)
			elb = protowire.AppendString(elb, "x")
			eb = protowire.AppendTag(eb, 1, protowire.BytesType)
			eb = protowire.AppendBytes(eb, elb)
		}
		eb = protowire.AppendTag(eb, 2, protowire.Fixed64Type)
		eb = protowire.AppendFixed64(eb, math.Float64bits(1.0))
		eb = protowire.AppendTag(eb, 3, protowire.VarintType)
		eb = appendSignedVarint(eb, 1000)

		badTS = protowire.AppendTag(badTS, 3, protowire.BytesType)
		badTS = protowire.AppendBytes(badTS, eb)
		badTS = protowire.AppendTag(badTS, 4, protowire.BytesType)
		badTS = protowire.AppendBytes(badTS, hb)

		var badTSField []byte
		badTSField = protowire.AppendTag(badTSField, 1, protowire.BytesType)
		badTSField = protowire.AppendBytes(badTSField, badTS)

		validReqA := encodePRW1Request([]testPRW1Series{{
			labels:  []pipeline.LabelPair{{Name: "__name__", Value: "prw1_surviving_a"}},
			samples: []testPRW2Sample{{valueBits: math.Float64bits(33), timestamp: 1000}},
		}}, nil)
		validReqB := encodePRW1Request([]testPRW1Series{{
			labels:  []pipeline.LabelPair{{Name: "__name__", Value: "prw1_surviving_b"}},
			samples: []testPRW2Sample{{valueBits: math.Float64bits(44), timestamp: 2000}},
		}}, nil)

		var raw []byte
		raw = append(raw, validReqA...)
		const invalidCount = config.MaxTimeSeriesPerRequest - 2
		for range invalidCount {
			raw = append(raw, badTSField...)
		}
		raw = append(raw, validReqB...)
		if len(raw) >= config.MaxDecodedBytes {
			t.Fatalf("test setup error: PRW1 raw len %d >= MaxDecodedBytes %d", len(raw), config.MaxDecodedBytes)
		}

		lim := NewLimiter()
		capRec := &captureRecorder{}
		h := NewHandler(Options{
			Limiter:       lim,
			Pipeline:      &pipeline.Pipeline{Recorder: capRec},
			Resolver:      NewStaticResolver(capRec),
			RetainSamples: true,
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
		req.Header.Set("Content-Type", ContentTypePRW1)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("PRW1 status = %d body=%q, want 400 (partial write, not 413)", rec.Code, rec.Body.String())
		}
		assertNoWrittenHeaders(t, rec.Header())
		if len(capRec.batches) != 1 || len(capRec.batches[0].Series) != 2 {
			t.Fatalf("expected 1 PRW1 batch with 2 surviving series, got %d batches", len(capRec.batches))
		}
		b := capRec.batches[0]
		if len(b.FloatSamples) != 2 || b.FloatSamples[0].Value != 33 || b.FloatSamples[1].Value != 44 {
			t.Fatalf("surviving PRW1 float samples = %+v, want [33, 44]", b.FloatSamples)
		}
		if len(b.Histograms) != 0 || len(b.Exemplars) != 0 || len(b.ExemplarLabels) != 0 {
			t.Fatalf("leaked PRW1 rolled-back payloads: hists=%d ex=%d exL=%d", len(b.Histograms), len(b.Exemplars), len(b.ExemplarLabels))
		}
		if lim.PoolA.GlobalUsed() != 0 || lim.PoolB.GlobalUsed() != 0 {
			t.Fatalf("PRW1 permits leaked: PoolA=%d PoolB=%d", lim.PoolA.GlobalUsed(), lim.PoolB.GlobalUsed())
		}
	})

	t.Run("EstBatchBytes accounts for unused retained backing-slice capacity after rollback", func(t *testing.T) {
		manySamples := make([]testPRW2Sample, 500)
		for i := range manySamples {
			manySamples[i] = testPRW2Sample{valueBits: math.Float64bits(float64(i)), timestamp: int64(1000 + i)}
		}
		raw := encodePRW2Request(
			[]string{"", "__name__", "surviving", "k", "v"},
			[]testPRW2Series{
				{
					labelRefs: []uint32{1, 2},
					samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
				},
				{
					// Missing __name__: appends 500 FloatSamples (growing cap >= 501) then rolls back to len 1.
					labelRefs: []uint32{3, 4},
					samples:   manySamples,
				},
			},
			false,
		)
		res, err := DecodePRW2WithOptions(raw, PRW2ModeNone, DecodeOptions{
			RetainSamples: true,
			MaxBatchBytes: config.MaxBatchBytes,
		})
		if err != nil {
			t.Fatalf("DecodePRW2WithOptions: %v", err)
		}
		if res.InvalidSeries != 1 || len(res.Batch.Series) != 1 || len(res.Batch.FloatSamples) != 1 {
			t.Fatalf("unexpected counts: invalid=%d series=%d samples=%d",
				res.InvalidSeries, len(res.Batch.Series), len(res.Batch.FloatSamples))
		}
		unusedCap := cap(res.Batch.FloatSamples) - len(res.Batch.FloatSamples)
		if unusedCap < 500 {
			t.Fatalf("expected unused FloatSamples cap >= 500, got %d", unusedCap)
		}
		wantMinBytes := int64(unusedCap) * estBytesPerFloatSample
		if res.EstBatchBytes < wantMinBytes {
			t.Fatalf("EstBatchBytes = %d, want >= %d to cover unused FloatSamples backing capacity", res.EstBatchBytes, wantMinBytes)
		}
	})

	t.Run("final retained backing capacity enforces MaxBatchBytes and ReserveExtra in PRW 2.0 and PRW 1.0", func(t *testing.T) {
		// PRW 2.0: 1 valid series + 255 empty invalid series preallocates 256 SeriesRecord
		// slots (255 * 96 = 24,480 B unused backing capacity), exceeding MaxBatchBytes=1024.
		prw2Series := make([]testPRW2Series, 256)
		prw2Series[0] = testPRW2Series{
			labelRefs: []uint32{1, 2},
			samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
		}
		prw2Raw := encodePRW2Request([]string{"", "__name__", "m"}, prw2Series, false)

		if _, err := DecodePRW2WithOptions(prw2Raw, PRW2ModeNone, DecodeOptions{
			RetainSamples: true,
			MaxBatchBytes: 1024,
		}); !errors.Is(err, ErrBatchTooLarge) {
			t.Fatalf("PRW2 backing-cap MaxBatchBytes err = %v, want ErrBatchTooLarge", err)
		}

		var prw2ExtraCalled bool
		if _, err := DecodePRW2WithOptions(prw2Raw, PRW2ModeNone, DecodeOptions{
			RetainSamples: true,
			ReserveExtra: func(delta int64) error {
				prw2ExtraCalled = true
				return limit.ErrPoolExhausted
			},
		}); !errors.Is(err, limit.ErrPoolExhausted) || !prw2ExtraCalled {
			t.Fatalf("PRW2 backing-cap ReserveExtra err = %v (called=%v), want limit.ErrPoolExhausted", err, prw2ExtraCalled)
		}

		// PRW 1.0: 1 valid series (1 sample, 164 B) + 1 invalid series (missing __name__,
		// 32 samples = 768 B -> peak 932 B <= 1024 B mid-series, growing FloatSamples cap to 64
		// so rolled-back unused backing capacity = 63 * 24 = 1,512 B => final 1,676 B > 1,024 B).
		samples32 := make([]testPRW2Sample, 32)
		for i := range samples32 {
			samples32[i] = testPRW2Sample{valueBits: math.Float64bits(float64(i)), timestamp: int64(2000 + i)}
		}
		prw1Raw := encodePRW1Request([]testPRW1Series{
			{
				labels:  []pipeline.LabelPair{{Name: "__name__", Value: "m"}},
				samples: []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
			},
			{
				labels:  nil, // missing __name__ -> rolls back after growing FloatSamples cap to 64
				samples: samples32,
			},
		}, nil)

		if _, err := DecodePRW1WithOptions(prw1Raw, DecodeOptions{
			RetainSamples: true,
			MaxBatchBytes: 1024,
		}); !errors.Is(err, ErrBatchTooLarge) {
			t.Fatalf("PRW1 backing-cap MaxBatchBytes err = %v, want ErrBatchTooLarge", err)
		}

		prw1Reserved := int64(len(prw1Raw))
		if _, err := DecodePRW1WithOptions(prw1Raw, DecodeOptions{
			RetainSamples: true,
			ReserveExtra: func(delta int64) error {
				// Allow mid-series peak (<= 1024 B) but reject final backing-cap overage (> 1024 B).
				if prw1Reserved+delta > 1024 {
					return limit.ErrPoolExhausted
				}
				prw1Reserved += delta
				return nil
			},
		}); !errors.Is(err, limit.ErrPoolExhausted) {
			t.Fatalf("PRW1 backing-cap ReserveExtra err = %v, want limit.ErrPoolExhausted", err)
		}
	})
}

func TestM9NestedSliceSpareCapacityEnforcesBudget(t *testing.T) {
	t.Run("SeriesRecord.Labels spare capacity enforced for PRW 2.0 and PRW 1.0 regardless of RetainSamples", func(t *testing.T) {
		// 9 labels (__name__ + k0..k7) appended one by one grow Labels cap to 16
		// (7 spare LabelPair slots = 224 B). Without spare cap: ~410-441 B; with spare: ~634-665 B.
		// PRW 2.0 packed labels_refs pre-sizes exact capacity (#321), so use unpacked
		// labels_refs here to exercise PRW 2.0 SeriesRecord.Labels spare-capacity accounting.
		syms := []string{"", "__name__", "m", "v"}
		var labelRefs []uint32
		labelRefs = append(labelRefs, 1, 2)
		prw1Labels := []pipeline.LabelPair{{Name: "__name__", Value: "m"}}
		for i := range 8 {
			k := fmt.Sprintf("k%d", i)
			syms = append(syms, k)
			labelRefs = append(labelRefs, uint32(4+i), 3)
			prw1Labels = append(prw1Labels, pipeline.LabelPair{Name: k, Value: "v"})
		}

		prw2Raw := encodePRW2Request(syms, []testPRW2Series{{
			labelRefs:    labelRefs,
			unpackedRefs: true,
			samples:      []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
		}}, false)
		prw1Raw := encodePRW1Request([]testPRW1Series{{
			labels:  prw1Labels,
			samples: []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
		}}, nil)

		for _, retain := range []bool{false, true} {
			if _, err := DecodePRW2WithOptions(prw2Raw, PRW2ModeNone, DecodeOptions{
				RetainSamples: retain,
				MaxBatchBytes: 500,
			}); !errors.Is(err, ErrBatchTooLarge) {
				t.Fatalf("PRW2 retain=%v Labels spare cap MaxBatchBytes=500 err = %v, want ErrBatchTooLarge", retain, err)
			}
			res2 := int64(len(prw2Raw))
			if _, err := DecodePRW2WithOptions(prw2Raw, PRW2ModeNone, DecodeOptions{
				RetainSamples: retain,
				ReserveExtra: func(delta int64) error {
					if res2+delta > 500 {
						return limit.ErrPoolExhausted
					}
					res2 += delta
					return nil
				},
			}); !errors.Is(err, limit.ErrPoolExhausted) {
				t.Fatalf("PRW2 retain=%v Labels spare cap ReserveExtra err = %v, want limit.ErrPoolExhausted", retain, err)
			}

			if _, err := DecodePRW1WithOptions(prw1Raw, DecodeOptions{
				RetainSamples: retain,
				MaxBatchBytes: 500,
			}); !errors.Is(err, ErrBatchTooLarge) {
				t.Fatalf("PRW1 retain=%v Labels spare cap MaxBatchBytes=500 err = %v, want ErrBatchTooLarge", retain, err)
			}
			res1 := int64(len(prw1Raw))
			if _, err := DecodePRW1WithOptions(prw1Raw, DecodeOptions{
				RetainSamples: retain,
				ReserveExtra: func(delta int64) error {
					if res1+delta > 500 {
						return limit.ErrPoolExhausted
					}
					res1 += delta
					return nil
				},
			}); !errors.Is(err, limit.ErrPoolExhausted) {
				t.Fatalf("PRW1 retain=%v Labels spare cap ReserveExtra err = %v, want limit.ErrPoolExhausted", retain, err)
			}
		}
	})

	wrapPRW2Hist := func(hb []byte) []byte {
		var refs []byte
		refs = protowire.AppendVarint(refs, 1)
		refs = protowire.AppendVarint(refs, 2)
		var tsb []byte
		tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, refs)
		tsb = protowire.AppendTag(tsb, 3, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, hb)
		var raw []byte
		for _, sym := range []string{"", "__name__", "m"} {
			raw = protowire.AppendTag(raw, 4, protowire.BytesType)
			raw = protowire.AppendString(raw, sym)
		}
		raw = protowire.AppendTag(raw, 5, protowire.BytesType)
		return protowire.AppendBytes(raw, tsb)
	}

	wrapPRW1Hist := func(hb []byte) []byte {
		var lb []byte
		lb = protowire.AppendTag(lb, 1, protowire.BytesType)
		lb = protowire.AppendString(lb, "__name__")
		lb = protowire.AppendTag(lb, 2, protowire.BytesType)
		lb = protowire.AppendString(lb, "m")
		var tsb []byte
		tsb = protowire.AppendTag(tsb, 1, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, lb)
		tsb = protowire.AppendTag(tsb, 4, protowire.BytesType)
		tsb = protowire.AppendBytes(tsb, hb)
		var raw []byte
		raw = protowire.AppendTag(raw, 1, protowire.BytesType)
		return protowire.AppendBytes(raw, tsb)
	}

	appendSpan := func(dst []byte, fieldNum protowire.Number, offset int32, length uint32) []byte {
		var sb []byte
		sb = protowire.AppendTag(sb, 1, protowire.VarintType)
		sb = protowire.AppendVarint(sb, protowire.EncodeZigZag(int64(offset)))
		sb = protowire.AppendTag(sb, 2, protowire.VarintType)
		sb = protowire.AppendVarint(sb, uint64(length))
		dst = protowire.AppendTag(dst, fieldNum, protowire.BytesType)
		return protowire.AppendBytes(dst, sb)
	}

	// Build exponential int & float histograms: 5 pos spans + 5 neg spans (each cap 8 => 6*8=48 B spare)
	// and 9 pos buckets + 9 neg buckets (each cap 16 => 14*16=224 B spare) => 272 B nested spare.
	// Base ~665 B, total with nested spare ~937 B => cap 750 B separates base from spare!
	buildExpHist := func(isFloat bool) []byte {
		var hb []byte
		if isFloat {
			hb = protowire.AppendTag(hb, 2, protowire.Fixed64Type)
			hb = protowire.AppendFixed64(hb, math.Float64bits(18))
		} else {
			hb = protowire.AppendTag(hb, 1, protowire.VarintType)
			hb = protowire.AppendVarint(hb, 18)
		}
		hb = protowire.AppendTag(hb, 3, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(9.0))
		// 5 spans totaling 9 buckets: lengths [2, 2, 2, 2, 1].
		lengths := []uint32{2, 2, 2, 2, 1}
		for i, l := range lengths {
			off := int32(1)
			if i == 0 {
				off = 0
			}
			hb = appendSpan(hb, 8, off, l)  // negative_spans
			hb = appendSpan(hb, 11, off, l) // positive_spans
		}
		if isFloat {
			for range 9 {
				hb = protowire.AppendTag(hb, 10, protowire.Fixed64Type) // unpacked negative_counts
				hb = protowire.AppendFixed64(hb, math.Float64bits(1))
				hb = protowire.AppendTag(hb, 13, protowire.Fixed64Type) // unpacked positive_counts
				hb = protowire.AppendFixed64(hb, math.Float64bits(1))
			}
		} else {
			for i := range 9 {
				delta := int64(0)
				if i == 0 {
					delta = 1
				}
				hb = protowire.AppendTag(hb, 9, protowire.VarintType) // negative_deltas
				hb = protowire.AppendVarint(hb, protowire.EncodeZigZag(delta))
				hb = protowire.AppendTag(hb, 12, protowire.VarintType) // positive_deltas
				hb = protowire.AppendVarint(hb, protowire.EncodeZigZag(delta))
			}
		}
		hb = protowire.AppendTag(hb, 15, protowire.VarintType)
		return appendSignedVarint(hb, 1000)
	}

	// Build custom-bucket (-53) int & float histograms: 5 pos spans (cap 8 => 24 B spare),
	// 9 pos buckets (cap 16 => 112 B spare), 9 unpacked CustomValues (cap 16 => 56 B spare)
	// => 192 B nested spare. Base ~553 B, total ~745 B => cap 620 B separates base from spare!
	buildCustomHist := func(isFloat bool) []byte {
		var hb []byte
		if isFloat {
			hb = protowire.AppendTag(hb, 2, protowire.Fixed64Type)
			hb = protowire.AppendFixed64(hb, math.Float64bits(9))
		} else {
			hb = protowire.AppendTag(hb, 1, protowire.VarintType)
			hb = protowire.AppendVarint(hb, 9)
		}
		hb = protowire.AppendTag(hb, 3, protowire.Fixed64Type)
		hb = protowire.AppendFixed64(hb, math.Float64bits(4.5))
		hb = protowire.AppendTag(hb, 4, protowire.VarintType)
		hb = protowire.AppendVarint(hb, protowire.EncodeZigZag(-53))
		lengths := []uint32{2, 2, 2, 2, 1}
		for _, l := range lengths {
			hb = appendSpan(hb, 11, 0, l)
		}
		if isFloat {
			for range 9 {
				hb = protowire.AppendTag(hb, 13, protowire.Fixed64Type)
				hb = protowire.AppendFixed64(hb, math.Float64bits(1))
			}
		} else {
			for i := range 9 {
				delta := int64(0)
				if i == 0 {
					delta = 1
				}
				hb = protowire.AppendTag(hb, 12, protowire.VarintType)
				hb = protowire.AppendVarint(hb, protowire.EncodeZigZag(delta))
			}
		}
		for i := range 9 {
			hb = protowire.AppendTag(hb, 16, protowire.Fixed64Type) // unpacked custom_values
			hb = protowire.AppendFixed64(hb, math.Float64bits(float64(i+1)*0.1))
		}
		hb = protowire.AppendTag(hb, 15, protowire.VarintType)
		return appendSignedVarint(hb, 1000)
	}

	cases := []struct {
		name  string
		hb    []byte
		limit int64
	}{
		{"exponential int histogram", buildExpHist(false), 750},
		{"exponential float histogram", buildExpHist(true), 750},
		{"custom-bucket int histogram", buildCustomHist(false), 620},
		{"custom-bucket float histogram", buildCustomHist(true), 620},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw2 := wrapPRW2Hist(tc.hb)
			raw1 := wrapPRW1Hist(tc.hb)

			if _, err := DecodePRW2WithOptions(raw2, PRW2ModeNone, DecodeOptions{
				RetainSamples: true,
				MaxBatchBytes: tc.limit,
			}); !errors.Is(err, ErrBatchTooLarge) {
				t.Fatalf("PRW2 %s MaxBatchBytes=%d err = %v, want ErrBatchTooLarge", tc.name, tc.limit, err)
			}
			res2 := int64(len(raw2))
			if _, err := DecodePRW2WithOptions(raw2, PRW2ModeNone, DecodeOptions{
				RetainSamples: true,
				ReserveExtra: func(delta int64) error {
					if res2+delta > tc.limit {
						return limit.ErrPoolExhausted
					}
					res2 += delta
					return nil
				},
			}); !errors.Is(err, limit.ErrPoolExhausted) {
				t.Fatalf("PRW2 %s ReserveExtra cap=%d err = %v, want limit.ErrPoolExhausted", tc.name, tc.limit, err)
			}

			if _, err := DecodePRW1WithOptions(raw1, DecodeOptions{
				RetainSamples: true,
				MaxBatchBytes: tc.limit,
			}); !errors.Is(err, ErrBatchTooLarge) {
				t.Fatalf("PRW1 %s MaxBatchBytes=%d err = %v, want ErrBatchTooLarge", tc.name, tc.limit, err)
			}
			res1 := int64(len(raw1))
			if _, err := DecodePRW1WithOptions(raw1, DecodeOptions{
				RetainSamples: true,
				ReserveExtra: func(delta int64) error {
					if res1+delta > tc.limit {
						return limit.ErrPoolExhausted
					}
					res1 += delta
					return nil
				},
			}); !errors.Is(err, limit.ErrPoolExhausted) {
				t.Fatalf("PRW1 %s ReserveExtra cap=%d err = %v, want limit.ErrPoolExhausted", tc.name, tc.limit, err)
			}
		})
	}
}

func TestM9StructSizeEstimatesMatchUnsafeSizeof(t *testing.T) {
	checks := []struct {
		name string
		est  int64
		size int64
	}{
		{"SeriesRecord", estBytesPerSeriesRecord, int64(unsafe.Sizeof(pipeline.SeriesRecord{}))},
		{"LabelPair", estBytesPerLabelPair, int64(unsafe.Sizeof(pipeline.LabelPair{}))},
		{"MetricMetadata", estBytesPerMetadata, int64(unsafe.Sizeof(pipeline.MetricMetadata{}))},
		{"FloatSample", estBytesPerFloatSample, int64(unsafe.Sizeof(pipeline.FloatSample{}))},
		{"HistogramSample", estBytesPerHistogramSample, int64(unsafe.Sizeof(pipeline.HistogramSample{}))},
		{"IntHistogram", estBytesPerIntHistogram, int64(unsafe.Sizeof(histogram.Histogram{}))},
		{"FloatHistogram", estBytesPerFloatHistogram, int64(unsafe.Sizeof(histogram.FloatHistogram{}))},
		{"HistogramSpan", estBytesPerHistogramSpan, int64(unsafe.Sizeof(histogram.Span{}))},
		{"IntBucket", estBytesPerIntBucket, int64(unsafe.Sizeof(int64(0)))},
		{"FloatBucket", estBytesPerFloatBucket, int64(unsafe.Sizeof(float64(0)))},
		{"CustomValue", estBytesPerCustomValue, int64(unsafe.Sizeof(float64(0)))},
		{"Exemplar", estBytesPerExemplar, int64(unsafe.Sizeof(pipeline.Exemplar{}))},
		{"ExemplarSlot", estBytesPerExemplarSlot, int64(unsafe.Sizeof(pipeline.Exemplar{}))},
	}
	for _, c := range checks {
		if c.est < c.size {
			t.Errorf("%s estimate %d < unsafe.Sizeof %d", c.name, c.est, c.size)
		}
	}

	// Verify 1-series PRW 2.0 batch charges at least unsafe.Sizeof(SeriesRecord) + unsafe.Sizeof(LabelPair) + label string bytes.
	rawSeries := encodePRW2Request([]string{"", "__name__", "m"}, []testPRW2Series{{
		labelRefs: []uint32{1, 2},
		samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
	}}, false)
	minSeriesBytes := int64(unsafe.Sizeof(pipeline.SeriesRecord{})) +
		int64(unsafe.Sizeof(pipeline.LabelPair{})) +
		int64(len("__name__")+len("m"))
	if _, err := DecodePRW2WithOptions(rawSeries, PRW2ModeNone, DecodeOptions{
		RetainSamples: false,
		MaxBatchBytes: minSeriesBytes - 1,
	}); !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("1-series MaxBatchBytes=%d err = %v, want ErrBatchTooLarge", minSeriesBytes-1, err)
	}

	// Verify 1-histogram PRW 2.0 batch charges at least HistogramSample slot + pointed-to histogram.Histogram struct.
	rawHist := encodePRW2Request([]string{"", "__name__", "m"}, []testPRW2Series{{
		labelRefs:  []uint32{1, 2},
		histograms: []testPRW2Hist{{sumBits: math.Float64bits(0), timestamp: 1000}},
	}}, false)
	minHistBytes := minSeriesBytes +
		int64(unsafe.Sizeof(pipeline.HistogramSample{})) +
		int64(unsafe.Sizeof(histogram.Histogram{}))
	if _, err := DecodePRW2WithOptions(rawHist, PRW2ModeNone, DecodeOptions{
		RetainSamples: true,
		MaxBatchBytes: minHistBytes - 1,
	}); !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("1-histogram MaxBatchBytes=%d err = %v, want ErrBatchTooLarge", minHistBytes-1, err)
	}
}

func TestM9PRW2TruncatedMetadataSharesSymbolBacking(t *testing.T) {
	longHelp := strings.Repeat("h", config.MaxHelpBytes+512)
	longUnit := strings.Repeat("u", config.MaxUnitBytes+64)
	syms := []string{"", "__name__", "m_a", "m_b", longHelp, longUnit}
	raw := encodePRW2Request(syms, []testPRW2Series{
		{
			labelRefs: []uint32{1, 2},
			samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
			meta:      testPRW2Meta{present: true, typ: 1, helpRef: 4, unitRef: 5},
		},
		{
			labelRefs: []uint32{1, 3},
			samples:   []testPRW2Sample{{valueBits: math.Float64bits(2), timestamp: 1000}},
			meta:      testPRW2Meta{present: true, typ: 1, helpRef: 4, unitRef: 5},
		},
	}, false)

	res, err := DecodePRW2WithOptions(raw, PRW2ModeNone, DecodeOptions{RetainSamples: true})
	if err != nil {
		t.Fatalf("DecodePRW2WithOptions: %v", err)
	}
	if len(res.Batch.Series) != 2 {
		t.Fatalf("len(Series) = %d, want 2", len(res.Batch.Series))
	}
	m0 := res.Batch.Series[0].Metadata
	m1 := res.Batch.Series[1].Metadata
	if m0 == nil || m1 == nil {
		t.Fatalf("expected non-nil metadata on both series")
	}
	if len(m0.Help) != config.MaxHelpBytes || len(m0.Unit) != config.MaxUnitBytes {
		t.Fatalf("unexpected truncated lengths: help=%d unit=%d", len(m0.Help), len(m0.Unit))
	}
	if unsafe.StringData(m0.Help) != unsafe.StringData(m1.Help) {
		t.Fatalf("truncated PRW 2.0 Help strings do not share symbol backing array: %p != %p",
			unsafe.StringData(m0.Help), unsafe.StringData(m1.Help))
	}
	if unsafe.StringData(m0.Unit) != unsafe.StringData(m1.Unit) {
		t.Fatalf("truncated PRW 2.0 Unit strings do not share symbol backing array: %p != %p",
			unsafe.StringData(m0.Unit), unsafe.StringData(m1.Unit))
	}
}

type stubForwarder struct {
	fn func(ctx context.Context, eval *pipeline.EvaluatedBatch) (pipeline.ForwardResult, error)
}

func (s stubForwarder) Forward(ctx context.Context, eval *pipeline.EvaluatedBatch) (pipeline.ForwardResult, error) {
	return s.fn(ctx, eval)
}

type stubEnforceResolver struct {
	target Target
}

func (r stubEnforceResolver) ResolveIngest(_ *http.Request) (Target, error) {
	return r.target, nil
}

type recordingIngestObs struct {
	selfobs.NopObserver
	lastStatus    int
	sampleTotal   uint64
	histTotal     uint64
	ingestCountOp int
}

func (o *recordingIngestObs) ObserveIngestRequest(_ string, status int, _ time.Duration) {
	o.lastStatus = status
}

func (o *recordingIngestObs) ObserveIngestCounts(_ string, samples, histograms uint64) {
	o.ingestCountOp++
	o.sampleTotal += samples
	o.histTotal += histograms
}

func TestIngestHandlerForwardingStatusTableCancelAndRetryGuard(t *testing.T) {
	syms := []string{"", "__name__", "demo_total"}
	validRaw := encodePRW2Request(syms, []testPRW2Series{{
		labelRefs: []uint32{1, 2},
		samples:   []testPRW2Sample{{valueBits: math.Float64bits(1.5), timestamp: 1000}},
	}}, false)
	validSnappy := snappy.Encode(nil, validRaw)

	tests := []struct {
		name           string
		fwdRes         pipeline.ForwardResult
		wantStatus     int
		wantBody       string
		wantRetryAfter string
		wantWritten    bool
		wantWS         string
		wantCountCalls int
	}{
		{
			name:           "accepted 204 uses ForwardResult written counts and increments ingest counts",
			fwdRes:         pipeline.ForwardResult{Accepted: true, StatusCode: 204, Outcome: "ok", WrittenSamples: 1, HasWrittenCounts: true},
			wantStatus:     http.StatusNoContent,
			wantWritten:    true,
			wantWS:         "1",
			wantCountCalls: 1,
		},
		{
			name:           "downstream 429 omits ingest count increment and sets Retry-After + Written 0",
			fwdRes:         pipeline.ForwardResult{Accepted: false, Retryable: true, StatusCode: 429, RetryAfter: 5 * time.Second, Outcome: "rate_limited", HasWrittenCounts: true},
			wantStatus:     http.StatusTooManyRequests,
			wantBody:       "downstream rate limited\n",
			wantRetryAfter: "5",
			wantWritten:    true,
			wantWS:         "0",
			wantCountCalls: 0,
		},
		{
			name:           "local Stage 3 verdict pool exhaustion 429 sets Retry-After 1 and static body",
			fwdRes:         pipeline.ForwardResult{Accepted: false, Retryable: true, StatusCode: 429, RetryAfter: time.Second, Outcome: "saturated", HasWrittenCounts: true},
			wantStatus:     http.StatusTooManyRequests,
			wantBody:       "too many requests\n",
			wantRetryAfter: "1",
			wantWritten:    true,
			wantWS:         "0",
			wantCountCalls: 0,
		},
		{
			name:           "503 omits Written headers and skips ingest counts",
			fwdRes:         pipeline.ForwardResult{Accepted: false, Retryable: true, StatusCode: 503, RetryAfter: 3 * time.Second, Outcome: "downstream_5xx"},
			wantStatus:     http.StatusServiceUnavailable,
			wantBody:       "downstream unavailable\n",
			wantRetryAfter: "3",
			wantWritten:    false,
			wantCountCalls: 0,
		},
		{
			name:           "504 timeout returns static body and skips ingest counts",
			fwdRes:         pipeline.ForwardResult{Accepted: false, Retryable: true, StatusCode: 504, Outcome: "timeout"},
			wantStatus:     http.StatusGatewayTimeout,
			wantBody:       "downstream timeout\n",
			wantWritten:    false,
			wantCountCalls: 0,
		},
		{
			name:           "502 downstream error skips ingest counts",
			fwdRes:         pipeline.ForwardResult{Accepted: false, Retryable: true, StatusCode: 502, Outcome: "downstream_error"},
			wantStatus:     http.StatusBadGateway,
			wantBody:       "downstream unavailable\n",
			wantWritten:    false,
			wantCountCalls: 0,
		},
		{
			name:           "non-retryable 400 increments ingest counts and emits Written headers",
			fwdRes:         pipeline.ForwardResult{Accepted: false, Retryable: false, StatusCode: 400, Outcome: "downstream_4xx", WrittenSamples: 1, HasWrittenCounts: true},
			wantStatus:     http.StatusBadRequest,
			wantBody:       "downstream rejected batch\n",
			wantWritten:    true,
			wantWS:         "1",
			wantCountCalls: 1,
		},
		{
			name:           "non-retryable 413 increments ingest counts and emits Written 0",
			fwdRes:         pipeline.ForwardResult{Accepted: false, Retryable: false, StatusCode: 413, Outcome: "downstream_4xx", HasWrittenCounts: true},
			wantStatus:     http.StatusRequestEntityTooLarge,
			wantBody:       "forwarded batch too large\n",
			wantWritten:    true,
			wantWS:         "0",
			wantCountCalls: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			obs := &recordingIngestObs{}
			var gotTimeoutHint time.Duration
			pipe := &pipeline.Pipeline{
				Mode: pipeline.ModeEnforce,
				Forwarder: stubForwarder{fn: func(ctx context.Context, eval *pipeline.EvaluatedBatch) (pipeline.ForwardResult, error) {
					if d, ok := pipeline.ForwardTimeoutFromContext(ctx); ok {
						gotTimeoutHint = d
					}
					eval.ReleaseVerdicts()
					return tc.fwdRes, nil
				}},
			}
			h := NewHandler(Options{
				Observer: obs,
				Pipeline: pipe,
				Resolver: stubEnforceResolver{target: Target{
					Recorder: pipeline.NopRecorder{},
					Enforce:  true,
				}},
				RetainSamples: true,
			})

			req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(validSnappy))
			req.Header.Set("Content-Type", ContentTypePRW2)
			req.Header.Set("Content-Encoding", "snappy")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%q)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantBody != "" && rec.Body.String() != tc.wantBody {
				t.Errorf("body = %q, want %q", rec.Body.String(), tc.wantBody)
			}
			if rec.Header().Get("Retry-After") != tc.wantRetryAfter {
				t.Errorf("Retry-After = %q, want %q", rec.Header().Get("Retry-After"), tc.wantRetryAfter)
			}
			if tc.wantWritten {
				assertWrittenHeaders(t, rec.Header(), tc.wantWS, "0", "0")
			} else if rec.Header().Get(HeaderSamplesWritten) != "" {
				t.Errorf("expected Written headers omitted on %d, got %q", tc.wantStatus, rec.Header().Get(HeaderSamplesWritten))
			}
			if obs.ingestCountOp != tc.wantCountCalls {
				t.Errorf("ObserveIngestCounts calls = %d, want %d", obs.ingestCountOp, tc.wantCountCalls)
			}
			if gotTimeoutHint != config.ForwardTimeout {
				t.Errorf("ForwardTimeoutFromContext = %v, want %v", gotTimeoutHint, config.ForwardTimeout)
			}
		})
	}

	t.Run("parent cancel observes 499 when ready and returns 503 when draining", func(t *testing.T) {
		for _, draining := range []bool{false, true} {
			obs := &recordingIngestObs{}
			ready := selfobs.NewReadiness()
			ctx, cancel := context.WithCancel(context.Background())
			pipe := &pipeline.Pipeline{
				Mode: pipeline.ModeEnforce,
				Forwarder: stubForwarder{fn: func(_ context.Context, _ *pipeline.EvaluatedBatch) (pipeline.ForwardResult, error) {
					if draining {
						ready.SetDraining()
					}
					cancel()
					return pipeline.ForwardResult{Accepted: false, Retryable: true, Outcome: "canceled"}, nil //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
				}},
			}
			h := NewHandler(Options{
				Readiness: ready,
				Observer:  obs,
				Pipeline:  pipe,
				Resolver: stubEnforceResolver{target: Target{
					Recorder: pipeline.NopRecorder{},
					Enforce:  true,
				}},
				RetainSamples: true,
			})
			req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(validSnappy)).WithContext(ctx)
			req.Header.Set("Content-Type", ContentTypePRW2)
			req.Header.Set("Content-Encoding", "snappy")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if draining {
				if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "5" || obs.lastStatus != http.StatusServiceUnavailable {
					t.Fatalf("draining cancel: code=%d retry=%q obs=%d", rec.Code, rec.Header().Get("Retry-After"), obs.lastStatus)
				}
			} else {
				if obs.lastStatus != 499 {
					t.Fatalf("non-draining cancel observed status = %d, want 499", obs.lastStatus)
				}
			}
		}
	})
}

// TestReadOnlyWorkspaceReturns409 pins the #18 contract for POST
// /api/v1/write while a workspace is importing or holds a snapshot: 409 with
// a fixed body, counted under status 409, whether the resolver's early state
// check refused the request or the recorder refused it under the workspace
// lock after the state changed.
func TestReadOnlyWorkspaceReturns409(t *testing.T) {
	payload := encodePRW2Request([]string{"", "__name__", "demo_total"}, []testPRW2Series{
		{labelRefs: []uint32{1, 2}, samples: []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}}},
	}, false)
	post := func(h *Handler) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	check := func(t *testing.T, rec *httptest.ResponseRecorder, obs *captureObserver) {
		t.Helper()
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
		if got := rec.Body.String(); got != readOnlyBody {
			t.Errorf("body = %q, want the fixed %q", got, readOnlyBody)
		}
		obs.mu.Lock()
		defer obs.mu.Unlock()
		if len(obs.requests) != 1 || obs.requests[0].status != http.StatusConflict {
			t.Errorf("observed requests = %+v, want one with status 409", obs.requests)
		}
		if obs.samples != 0 {
			t.Errorf("observed %d samples written, want 0", obs.samples)
		}
	}

	t.Run("resolver refuses before decoding", func(t *testing.T) {
		var recorded bool
		rec := recorderFunc(func(context.Context, pipeline.EvaluatedBatch, pipeline.ForwardResult) (pipeline.RecordResult, error) {
			recorded = true
			return pipeline.RecordResult{}, nil
		})
		obs := &captureObserver{}
		h := NewHandler(Options{
			Observer: obs,
			Pipeline: &pipeline.Pipeline{Recorder: rec},
			Resolver: resolverFunc(func(*http.Request) (Target, error) { return Target{}, ErrReadOnly }),
		})
		got := post(h)
		check(t, got, obs)
		if recorded {
			t.Error("recorder called for a request the resolver refused")
		}
		assertNoWrittenHeaders(t, got.Header())
	})

	t.Run("recorder refuses after the state changed", func(t *testing.T) {
		rec := recorderFunc(func(context.Context, pipeline.EvaluatedBatch, pipeline.ForwardResult) (pipeline.RecordResult, error) {
			return pipeline.RecordResult{}, fmt.Errorf("record: %w", ErrReadOnly)
		})
		obs := &captureObserver{}
		h := NewHandler(Options{
			Observer: obs,
			Pipeline: &pipeline.Pipeline{Recorder: rec},
			Resolver: NewStaticResolver(rec),
		})
		got := post(h)
		check(t, got, obs)
		assertWrittenHeaders(t, got.Header(), "0", "0", "0")
	})
}

func TestPRW2PackedLabelsExactCapacity(t *testing.T) {
	syms := []string{"", "__name__", "req_total", "v"}
	labelRefs := []uint32{1, 2}
	for i := range 9 {
		syms = append(syms, fmt.Sprintf("k%02d", i))
		labelRefs = append(labelRefs, uint32(4+i), 3)
	}
	raw := encodePRW2Request(syms, []testPRW2Series{{
		labelRefs: labelRefs,
		samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
	}}, false)

	capRec := &captureRecorder{}
	h := NewHandler(Options{
		Limiter:       NewLimiter(),
		Pipeline:      &pipeline.Pipeline{Recorder: capRec},
		Resolver:      NewStaticResolver(capRec),
		RetainSamples: true,
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	req.Header.Set("Content-Type", ContentTypePRW2)
	req.Header.Set("Content-Encoding", "snappy")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d body=%q, want 204", rec.Code, rec.Body.String())
	}
	if len(capRec.batches) != 1 || len(capRec.batches[0].Series) != 1 {
		t.Fatalf("unexpected recorded batches/series: %d", len(capRec.batches))
	}
	labels := capRec.batches[0].Series[0].Labels
	if len(labels) != 10 {
		t.Fatalf("len(Labels) = %d, want 10", len(labels))
	}
	if cap(labels) != len(labels) {
		t.Fatalf("cap(Labels) = %d, want %d (exact labels_refs capacity)", cap(labels), len(labels))
	}

	t.Run("9 packed labels fit under MaxBatchBytes=500 with zero spare slots", func(t *testing.T) {
		syms9 := []string{"", "__name__", "m", "v"}
		refs9 := []uint32{1, 2}
		for i := range 8 {
			syms9 = append(syms9, fmt.Sprintf("k%d", i))
			refs9 = append(refs9, uint32(4+i), 3)
		}
		raw9 := encodePRW2Request(syms9, []testPRW2Series{{
			labelRefs: refs9,
			samples:   []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}},
		}}, false)
		for _, retain := range []bool{false, true} {
			res, err := DecodePRW2WithOptions(raw9, PRW2ModeNone, DecodeOptions{
				RetainSamples: retain,
				MaxBatchBytes: 500,
			})
			if err != nil {
				t.Fatalf("retain=%v DecodePRW2WithOptions err = %v, want nil", retain, err)
			}
			got := res.Batch.Series[0].Labels
			if len(got) != 9 || cap(got) != 9 {
				t.Fatalf("retain=%v len/cap = %d/%d, want 9/9", retain, len(got), cap(got))
			}
		}
	})

	t.Run("split packed labels_refs bridging odd ref and >MaxLabelsPerSeries rollback", func(t *testing.T) {
		var chunk1, chunk2, sampleBytes []byte
		for _, ref := range []uint32{1, 2, 4} {
			chunk1 = protowire.AppendVarint(chunk1, uint64(ref))
		}
		for _, ref := range []uint32{3, 5, 3} {
			chunk2 = protowire.AppendVarint(chunk2, uint64(ref))
		}
		sampleBytes = protowire.AppendTag(sampleBytes, 1, protowire.Fixed64Type)
		sampleBytes = protowire.AppendFixed64(sampleBytes, math.Float64bits(2.5))
		sampleBytes = protowire.AppendTag(sampleBytes, 2, protowire.VarintType)
		sampleBytes = appendSignedVarint(sampleBytes, 2000)

		var splitTS []byte
		splitTS = protowire.AppendTag(splitTS, 1, protowire.BytesType)
		splitTS = protowire.AppendBytes(splitTS, chunk1)
		splitTS = protowire.AppendTag(splitTS, 1, protowire.BytesType)
		splitTS = protowire.AppendBytes(splitTS, chunk2)
		splitTS = protowire.AppendTag(splitTS, 2, protowire.BytesType)
		splitTS = protowire.AppendBytes(splitTS, sampleBytes)

		var overPacked []byte
		overSyms := []string{"", "__name__", "m", "v"}
		overRefs := []uint32{1, 2}
		for i := range config.MaxLabelsPerSeries {
			overSyms = append(overSyms, fmt.Sprintf("l%03d", i))
			overRefs = append(overRefs, uint32(4+i), 3)
		}
		for _, ref := range overRefs {
			overPacked = protowire.AppendVarint(overPacked, uint64(ref))
		}
		var overTS []byte
		overTS = protowire.AppendTag(overTS, 1, protowire.BytesType)
		overTS = protowire.AppendBytes(overTS, overPacked)
		overTS = protowire.AppendTag(overTS, 2, protowire.BytesType)
		overTS = protowire.AppendBytes(overTS, sampleBytes)

		var reqRaw []byte
		for _, sym := range overSyms {
			reqRaw = protowire.AppendTag(reqRaw, 4, protowire.BytesType)
			reqRaw = protowire.AppendString(reqRaw, sym)
		}
		reqRaw = protowire.AppendTag(reqRaw, 5, protowire.BytesType)
		reqRaw = protowire.AppendBytes(reqRaw, overTS)
		reqRaw = protowire.AppendTag(reqRaw, 5, protowire.BytesType)
		reqRaw = protowire.AppendBytes(reqRaw, splitTS)

		res, err := DecodePRW2WithOptions(reqRaw, PRW2ModeNone, DecodeOptions{RetainSamples: true})
		if err != nil {
			t.Fatalf("DecodePRW2WithOptions: %v", err)
		}
		if res.InvalidSeries != 1 || res.FirstInvalidReason != "label_limit_exceeded" {
			t.Fatalf("got invalid=%d reason=%q, want 1/label_limit_exceeded", res.InvalidSeries, res.FirstInvalidReason)
		}
		if len(res.Batch.Series) != 1 || len(res.Batch.Series[0].Labels) != 3 {
			t.Fatalf("surviving series = %+v, want 1 series with 3 labels", res.Batch.Series)
		}
	})

	t.Run("overlong varint in packed labels_refs fails cleanly", func(t *testing.T) {
		var badPacked []byte
		for range 11 {
			badPacked = append(badPacked, 0x80)
		}
		var ts []byte
		ts = protowire.AppendTag(ts, 1, protowire.BytesType)
		ts = protowire.AppendBytes(ts, badPacked)
		var reqRaw []byte
		for _, sym := range []string{"", "__name__", "m"} {
			reqRaw = protowire.AppendTag(reqRaw, 4, protowire.BytesType)
			reqRaw = protowire.AppendString(reqRaw, sym)
		}
		reqRaw = protowire.AppendTag(reqRaw, 5, protowire.BytesType)
		reqRaw = protowire.AppendBytes(reqRaw, ts)

		if _, err := DecodePRW2WithOptions(reqRaw, PRW2ModeNone, DecodeOptions{}); err == nil {
			t.Fatal("expected error for overlong varint in packed labels_refs")
		}
	})
}
