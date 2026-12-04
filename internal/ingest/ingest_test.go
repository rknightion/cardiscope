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

	"github.com/klauspost/compress/snappy"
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
		Resolver:  NewStaticSessionResolver(config.DefaultSessionID, rec),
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
		resolverFunc := func(err error) SessionResolver {
			return sessionResolverFunc(func(_ *http.Request) (SessionTarget, error) {
				return SessionTarget{}, err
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

type sessionResolverFunc func(*http.Request) (SessionTarget, error)

func (f sessionResolverFunc) ResolveIngest(r *http.Request) (SessionTarget, error) {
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
			Resolver: NewStaticSessionResolver(config.DefaultSessionID, pipeline.NopRecorder{}),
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

		// Saturate Pool A per-session budget.
		limA := NewLimiter()
		limA.WaitTimeout = 20 * time.Millisecond
		if err := limA.PoolA.Acquire(context.Background(), config.DefaultSessionID, config.CompressedPoolPerSession, time.Second); err != nil {
			t.Fatalf("pre-acquire PoolA: %v", err)
		}
		defer limA.PoolA.Release(config.DefaultSessionID, config.CompressedPoolPerSession)

		hA := NewHandler(Options{Limiter: limA, Resolver: NewStaticSessionResolver(config.DefaultSessionID, pipeline.NopRecorder{})})
		reqA := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(compressed))
		reqA.Header.Set("Content-Type", ContentTypePRW2)
		reqA.Header.Set("Content-Encoding", "snappy")
		recA := httptest.NewRecorder()
		hA.ServeHTTP(recA, reqA)
		if recA.Code != http.StatusTooManyRequests || recA.Header().Get("Retry-After") != "1" {
			t.Fatalf("PoolA exhausted: status=%d retry=%q, want 429/1", recA.Code, recA.Header().Get("Retry-After"))
		}
		assertWrittenHeaders(t, recA.Header(), "0", "0", "0")

		// Saturate Pool B per-session budget.
		limB := NewLimiter()
		limB.WaitTimeout = 20 * time.Millisecond
		if err := limB.PoolB.Acquire(context.Background(), config.DefaultSessionID, config.DecodedPoolPerSession, time.Second); err != nil {
			t.Fatalf("pre-acquire PoolB: %v", err)
		}
		defer limB.PoolB.Release(config.DefaultSessionID, config.DecodedPoolPerSession)

		hB := NewHandler(Options{Limiter: limB, Resolver: NewStaticSessionResolver(config.DefaultSessionID, pipeline.NopRecorder{})})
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

	t.Run("Pool B permits are released before Pipeline.Process executes", func(t *testing.T) {
		limiter := NewLimiter()
		var observedPoolA, observedPoolB int64
		rec := recorderFunc(func(_ context.Context, eval pipeline.EvaluatedBatch, _ pipeline.ForwardResult) (pipeline.RecordResult, error) {
			observedPoolA = limiter.PoolA.GlobalUsed()
			observedPoolB = limiter.PoolB.GlobalUsed()
			return (pipeline.NopRecorder{}).Record(context.Background(), eval, pipeline.ForwardResult{Accepted: true})
		})

		h := NewHandler(Options{
			Limiter:  limiter,
			Pipeline: &pipeline.Pipeline{Recorder: rec},
			Resolver: NewStaticSessionResolver(config.DefaultSessionID, rec),
		})
		payload := encodePRW2Request([]string{"", "__name__", "demo"}, []testPRW2Series{
			{labelRefs: []uint32{1, 2}, samples: []testPRW2Sample{{valueBits: math.Float64bits(1), timestamp: 1000}}},
		}, false)

		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, payload)))
		req.Header.Set("Content-Type", ContentTypePRW2)
		req.Header.Set("Content-Encoding", "snappy")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)

		if w.Code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", w.Code)
		}
		if observedPoolA != 0 || observedPoolB != 0 {
			t.Errorf("permits held during Pipeline.Process: PoolA=%d PoolB=%d, want 0/0", observedPoolA, observedPoolB)
		}
	})

	t.Run("global count semaphore exhaustion returns 429 pre-negotiation without Written headers", func(t *testing.T) {
		lim := &Limiter{
			Inflight:    limit.NewCountSemaphore(1),
			PoolA:       limit.NewBytePool(config.CompressedPoolGlobal, config.CompressedPoolPerSession),
			PoolB:       limit.NewBytePool(config.DecodedPoolGlobal, config.DecodedPoolPerSession),
			WaitTimeout: 20 * time.Millisecond,
		}
		if err := lim.Inflight.Acquire(context.Background(), time.Second); err != nil {
			t.Fatalf("acquire inflight: %v", err)
		}
		defer lim.Inflight.Release()

		h := NewHandler(Options{Limiter: lim, Resolver: NewStaticSessionResolver(config.DefaultSessionID, pipeline.NopRecorder{})})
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
	pool := limit.NewBytePool(1024, 512)
	const workers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for i := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			session := fmt.Sprintf("sess-%d", id%4)
			for range 20 {
				if err := pool.Acquire(context.Background(), session, 256, 2*time.Second); err != nil {
					errCh <- err
					return
				}
				time.Sleep(time.Millisecond)
				pool.Release(session, 256)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent BytePool error: %v", err)
	}
	if used := pool.GlobalUsed(); used != 0 {
		t.Errorf("GlobalUsed after all releases = %d, want 0", used)
	}
	if err := pool.Acquire(context.Background(), "s1", 513, time.Second); !errors.Is(err, limit.ErrPoolLimitExceeded) {
		t.Errorf("Acquire(>sessionLimit) err = %v, want ErrPoolLimitExceeded", err)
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
