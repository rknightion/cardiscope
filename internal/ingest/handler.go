// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/snappy"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/selfobs"
)

// Canonical Prometheus Remote-Write media types and response headers.
const (
	ContentTypePRW2         = pipeline.ContentTypePRW2
	ContentTypePRW1         = pipeline.ContentTypePRW1
	AcceptHeaderValue       = ContentTypePRW2 + ", " + ContentTypePRW1
	HeaderSamplesWritten    = pipeline.HeaderSamplesWritten
	HeaderHistogramsWritten = pipeline.HeaderHistogramsWritten
	HeaderExemplarsWritten  = pipeline.HeaderExemplarsWritten
)

// Sentinel errors returned by Resolver implementations.
var (
	// ErrUnauthorized signals missing or invalid ingest credentials (HTTP 401).
	ErrUnauthorized = errors.New("ingest: unauthenticated")
	// ErrRateLimited signals that the failed-auth limiter is exhausted
	// (HTTP 429 with Retry-After: 1).
	ErrRateLimited = errors.New("ingest: rate limited")
	// ErrReadOnly signals a workspace that is importing or holds an imported
	// snapshot (#18). A Resolver returns it after authentication, and a
	// Recorder returns it when the state changed after the request was
	// resolved; both produce HTTP 409, which Remote-Write senders treat as
	// not retryable and drop.
	ErrReadOnly = errors.New("ingest: workspace is read-only")
)

// readOnlyBody is the fixed 409 response body.
const readOnlyBody = "conflict: workspace holds an imported snapshot; reset it to receive data\n"

// Target is the authenticated workspace destination resolved for a single
// remote-write request.
type Target struct {
	Recorder  pipeline.Recorder
	Enforce   bool
	Evaluator pipeline.Evaluator
}

// Resolver authenticates a remote-write HTTP request (Step 3) and returns the
// Stage 5 Recorder and enforcement settings. Returning an error wrapping
// ErrUnauthorized produces 401; returning an error wrapping ErrRateLimited
// produces 429 with Retry-After: 1.
type Resolver interface {
	ResolveIngest(r *http.Request) (Target, error)
}

// StaticResolver routes every ingest request to a fixed Recorder without
// authentication. Tests and the default Handler use it.
type StaticResolver struct {
	Recorder pipeline.Recorder
}

// NewStaticResolver constructs a StaticResolver for recorder.
func NewStaticResolver(recorder pipeline.Recorder) StaticResolver {
	if recorder == nil {
		recorder = pipeline.NopRecorder{}
	}
	return StaticResolver{Recorder: recorder}
}

// ResolveIngest returns the configured static Target.
func (s StaticResolver) ResolveIngest(_ *http.Request) (Target, error) {
	return Target{Recorder: s.Recorder}, nil
}

// Options configures a remote-write Handler.
type Options struct {
	Readiness     *selfobs.Readiness
	Observer      selfobs.Observer
	Pipeline      *pipeline.Pipeline
	Resolver      Resolver
	Limiter       *Limiter
	Logger        *slog.Logger
	Now           func() time.Time
	RetainSamples bool
}

// Handler serves POST /api/v1/write for Prometheus Remote-Write 2.0 and 1.0.
type Handler struct {
	readiness     *selfobs.Readiness
	observer      selfobs.Observer
	pipeline      *pipeline.Pipeline
	resolver      Resolver
	limiter       *Limiter
	logger        *slog.Logger
	now           func() time.Time
	retainSamples bool
}

// NewHandler constructs a remote-write Handler with safe defaults for any
// omitted optional dependency.
func NewHandler(opts Options) *Handler {
	readiness := opts.Readiness
	if readiness == nil {
		readiness = selfobs.NewReadiness()
	}
	observer := opts.Observer
	if observer == nil {
		observer = selfobs.NopObserver{}
	}
	pipe := opts.Pipeline
	if pipe == nil {
		pipe = &pipeline.Pipeline{}
	}
	resolver := opts.Resolver
	if resolver == nil {
		resolver = NewStaticResolver(pipe.Recorder)
	}
	limiter := opts.Limiter
	if limiter == nil {
		limiter = NewLimiter()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Handler{
		readiness:     readiness,
		observer:      observer,
		pipeline:      pipe,
		resolver:      resolver,
		limiter:       limiter,
		logger:        logger,
		now:           nowFn,
		retainSamples: opts.RetainSamples,
	}
}

const (
	serverWriteTimeout   = 30 * time.Second
	forwardWriteHeadroom = 2 * time.Second
)

// ServeHTTP executes Steps 1 through 10 of the remote-write ingest pipeline.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := h.now()
	protoLabel := "unknown"

	observe := func(status int) {
		h.observer.ObserveIngestRequest(protoLabel, status, h.now().Sub(start))
	}

	// Step 1: Drain check.
	if h.readiness.IsDraining() {
		w.Header().Set("Retry-After", "5")
		writePlain(w, http.StatusServiceUnavailable, "service unavailable: shutting down\n")
		observe(http.StatusServiceUnavailable)
		return
	}

	// Step 2: Method check.
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writePlain(w, http.StatusMethodNotAllowed, "method not allowed\n")
		observe(http.StatusMethodNotAllowed)
		return
	}

	// Step 3: Authentication.
	target, err := h.resolver.ResolveIngest(r)
	if err != nil {
		switch {
		case errors.Is(err, ErrRateLimited):
			w.Header().Set("Retry-After", "1")
			writePlain(w, http.StatusTooManyRequests, "too many requests\n")
			observe(http.StatusTooManyRequests)
		case errors.Is(err, ErrUnauthorized):
			w.Header().Set("WWW-Authenticate", `Basic realm="cardiscope"`)
			writePlain(w, http.StatusUnauthorized, "unauthenticated\n")
			observe(http.StatusUnauthorized)
		case errors.Is(err, ErrReadOnly):
			writePlain(w, http.StatusConflict, readOnlyBody)
			observe(http.StatusConflict)
		default:
			h.logger.Error("ingest auth resolution failed")
			writePlain(w, http.StatusInternalServerError, "internal server error\n")
			observe(http.StatusInternalServerError)
		}
		return
	}

	// Step 4b: Global in-flight count concurrency admission.
	if err := h.limiter.Inflight.Acquire(r.Context(), h.limiter.WaitTimeout); err != nil {
		w.Header().Set("Retry-After", "1")
		writePlain(w, http.StatusTooManyRequests, "too many requests\n")
		observe(http.StatusTooManyRequests)
		return
	}
	defer h.limiter.Inflight.Release()

	// Step 5: Content-Type and protocol negotiation.
	proto, prw2Mode, ok := negotiateContentType(r.Header.Get("Content-Type"))
	if !ok {
		setUnsupportedMediaHeaders(w)
		writePlain(w, http.StatusUnsupportedMediaType, "unsupported media type\n")
		observe(http.StatusUnsupportedMediaType)
		return
	}
	isPRW2 := proto == pipeline.ProtocolPRW2
	protoLabel = proto.String()

	// Helper applying PRW 2.0 Written headers for all post-Step-5 2xx/4xx responses.
	writePostNegotiationError := func(status int, body string, samples, histograms, exemplars uint64) {
		if isPRW2 {
			setWrittenHeaders(w, samples, histograms, exemplars)
		}
		writePlain(w, status, body)
		observe(status)
	}

	// Step 6: Content-Encoding check (snappy required).
	if !hasSnappyEncoding(r.Header) {
		setUnsupportedMediaHeaders(w)
		writePostNegotiationError(http.StatusUnsupportedMediaType, "unsupported content encoding: snappy required\n", 0, 0, 0)
		return
	}

	// Step 7 & Step 8: Two-pool byte-weighted ingress admission, Snappy
	// decompression, and incremental protowire decoding. Pool A is released
	// immediately after Snappy decode; Pool B is shrunk to EstBatchBytes after
	// Stage 2 and held through Stage 5.
	var poolBHeld int64
	defer func() {
		if poolBHeld > 0 {
			h.limiter.PoolB.Release(poolBHeld)
		}
	}()

	decodeRes, errStatus, errMsg := h.admitAndDecode(r, isPRW2, prw2Mode, &poolBHeld)
	if errStatus != 0 {
		if errStatus == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		writePostNegotiationError(errStatus, errMsg, 0, 0, 0)
		return
	}

	// Step 9 & 10: Pipeline processing and response.
	decodeRes.Batch.Protocol = proto
	decodeRes.Batch.ReceivedAt = h.now().UTC()

	var procRes pipeline.ProcessResult
	if len(decodeRes.Batch.Series) > 0 || len(decodeRes.Batch.Metadata) > 0 {
		procCtx := r.Context()
		if target.Enforce {
			remaining := serverWriteTimeout - h.now().Sub(start) - forwardWriteHeadroom
			budget := min(config.ForwardTimeout, remaining)
			if budget < 0 {
				budget = 0
			}
			procCtx = pipeline.WithForwardTimeout(procCtx, budget)
		}
		procRes, err = h.pipeline.ProcessBatch(procCtx, decodeRes.Batch, target.Enforce, target.Evaluator, target.Recorder)
		if errors.Is(err, ErrReadOnly) {
			writePostNegotiationError(http.StatusConflict, readOnlyBody, 0, 0, 0)
			return
		}
		if err != nil {
			h.logger.Error("ingest pipeline processing failed", "protocol", protoLabel)
			writePlain(w, http.StatusInternalServerError, "internal server error\n")
			observe(http.StatusInternalServerError)
			return
		}
		if procRes.Forward.Outcome == "canceled" || r.Context().Err() != nil { //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
			if h.readiness.IsDraining() {
				w.Header().Set("Retry-After", "5")
				writePlain(w, http.StatusServiceUnavailable, "service unavailable: shutting down\n")
				observe(http.StatusServiceUnavailable)
				return
			}
			observe(499)
			return
		}
		if procRes.Forward.Accepted || !procRes.Forward.Retryable {
			h.observer.ObserveIngestCounts(protoLabel, procRes.Record.SamplesRecorded, procRes.Record.HistogramsRecorded)
		}
	} else {
		procRes.Forward.Accepted = true
	}

	writtenSamples := procRes.Record.SamplesRecorded
	writtenHistograms := procRes.Record.HistogramsRecorded
	writtenExemplars := procRes.Record.ExemplarsRecorded
	if procRes.Forward.HasWrittenCounts {
		writtenSamples = procRes.Forward.WrittenSamples
		writtenHistograms = procRes.Forward.WrittenHistograms
		writtenExemplars = procRes.Forward.WrittenExemplars
	}

	if !procRes.Forward.Accepted {
		switch procRes.Forward.StatusCode {
		case http.StatusTooManyRequests:
			secs := max(1, int(procRes.Forward.RetryAfter/time.Second))
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			body := "downstream rate limited\n"
			if procRes.Forward.Outcome == "saturated" {
				body = "too many requests\n"
			}
			writePostNegotiationError(http.StatusTooManyRequests, body, 0, 0, 0)
		case http.StatusServiceUnavailable:
			if procRes.Forward.RetryAfter > 0 {
				secs := max(1, int(procRes.Forward.RetryAfter/time.Second))
				w.Header().Set("Retry-After", strconv.Itoa(secs))
			}
			writePlain(w, http.StatusServiceUnavailable, "downstream unavailable\n")
			observe(http.StatusServiceUnavailable)
		case http.StatusGatewayTimeout:
			writePlain(w, http.StatusGatewayTimeout, "downstream timeout\n")
			observe(http.StatusGatewayTimeout)
		case http.StatusBadRequest:
			writePostNegotiationError(http.StatusBadRequest, "downstream rejected batch\n", writtenSamples, writtenHistograms, writtenExemplars)
		case http.StatusRequestEntityTooLarge:
			writePostNegotiationError(http.StatusRequestEntityTooLarge, "forwarded batch too large\n", 0, 0, 0)
		default:
			writePlain(w, http.StatusBadGateway, "downstream unavailable\n")
			observe(http.StatusBadGateway)
		}
		return
	}

	if decodeRes.InvalidSeries > 0 {
		msg := fmt.Sprintf("invalid series: %d skipped (%s)\n", decodeRes.InvalidSeries, decodeRes.FirstInvalidReason)
		writePostNegotiationError(http.StatusBadRequest, msg, writtenSamples, writtenHistograms, writtenExemplars)
		return
	}

	if isPRW2 {
		setWrittenHeaders(w, writtenSamples, writtenHistograms, writtenExemplars)
	}
	w.WriteHeader(http.StatusNoContent)
	observe(http.StatusNoContent)
}

func (h *Handler) admitAndDecode(
	r *http.Request,
	isPRW2 bool,
	prw2Mode PRW2Mode,
	poolBHeld *int64,
) (DecodeResult, int, string) {
	decoded, status, msg := h.readAndDecompress(r, poolBHeld)
	if status != 0 {
		return DecodeResult{}, status, msg
	}

	decodeOpts := DecodeOptions{
		RetainSamples: h.retainSamples,
		MaxBatchBytes: config.MaxBatchBytes,
		ReserveExtra: func(delta int64) error {
			if err := h.limiter.PoolB.TryAcquire(delta); err != nil {
				return err
			}
			*poolBHeld += delta
			return nil
		},
	}

	var (
		res DecodeResult
		err error
	)
	if isPRW2 {
		res, err = DecodePRW2WithOptions(decoded, prw2Mode, decodeOpts)
	} else {
		res, err = DecodePRW1WithOptions(decoded, decodeOpts)
	}
	if err != nil {
		switch {
		case errors.Is(err, ErrBatchTooLarge):
			return DecodeResult{}, http.StatusRequestEntityTooLarge, "decoded batch too large\n"
		case errors.Is(err, limit.ErrPoolExhausted), errors.Is(err, limit.ErrPoolLimitExceeded):
			return DecodeResult{}, http.StatusTooManyRequests, "too many requests\n"
		default:
			return DecodeResult{}, http.StatusBadRequest, fmt.Sprintf("invalid request: %s\n", err.Error())
		}
	}

	// decoded is no longer referenced once Stage 2 finishes; shrink Pool B down
	// to the estimated Go-heap footprint retained on Batch while Stage 3-5 run.
	targetHeld := max(res.EstBatchBytes, 0)
	if targetHeld < *poolBHeld {
		h.limiter.PoolB.ReleasePartial(*poolBHeld - targetHeld)
		*poolBHeld = targetHeld
	}
	return res, 0, ""
}

func (h *Handler) readAndDecompress(r *http.Request, poolBHeld *int64) ([]byte, int, string) {
	if r.ContentLength > config.MaxRequestBytes {
		return nil, http.StatusRequestEntityTooLarge, "request body too large\n"
	}

	var poolAHeld int64
	defer func() {
		if poolAHeld > 0 {
			h.limiter.PoolA.Release(poolAHeld)
		}
	}()

	compressed, readStatus, readMsg := h.readCompressedBody(r, &poolAHeld)
	if readStatus != 0 {
		return nil, readStatus, readMsg
	}

	decodedLen, err := snappy.DecodedLen(compressed)
	if err != nil {
		return nil, http.StatusBadRequest, "invalid snappy payload\n"
	}
	if decodedLen < 0 || decodedLen > config.MaxDecodedBytes {
		return nil, http.StatusRequestEntityTooLarge, "decoded payload too large\n"
	}

	if decodedLen > 0 {
		if acqErr := h.limiter.PoolB.Acquire(r.Context(), int64(decodedLen), h.limiter.WaitTimeout); acqErr != nil {
			return nil, http.StatusTooManyRequests, "too many requests\n"
		}
		*poolBHeld = int64(decodedLen)
	}

	decodedBuf := make([]byte, decodedLen)
	decoded, err := snappy.Decode(decodedBuf, compressed)
	if err != nil {
		return nil, http.StatusBadRequest, "corrupt snappy payload\n"
	}
	return decoded, 0, ""
}

func (h *Handler) readCompressedBody(r *http.Request, poolAHeld *int64) ([]byte, int, string) {
	if r.Body == nil {
		return nil, 0, ""
	}

	var compressed []byte
	if r.ContentLength > 0 && r.ContentLength <= config.MaxRequestBytes {
		compressed = make([]byte, 0, min(int(r.ContentLength), config.IngestReadChunkBytes))
	}

	chunk := make([]byte, config.IngestReadChunkBytes)
	for {
		remaining := config.MaxRequestBytes - len(compressed)
		if remaining == 0 {
			var probe [1]byte
			n, err := r.Body.Read(probe[:])
			if n > 0 {
				return nil, http.StatusRequestEntityTooLarge, "request body too large\n"
			}
			if err == nil {
				continue
			}
			if errors.Is(err, io.EOF) {
				return compressed, 0, ""
			}
			return nil, http.StatusBadRequest, "failed to read request body\n"
		}

		readBuf := chunk
		if remaining < len(readBuf) {
			readBuf = chunk[:remaining]
		}
		n, err := r.Body.Read(readBuf)
		if n > 0 {
			if acqErr := h.limiter.PoolA.Acquire(r.Context(), int64(n), h.limiter.WaitTimeout); acqErr != nil {
				return nil, http.StatusTooManyRequests, "too many requests\n"
			}
			*poolAHeld += int64(n)
			compressed = append(compressed, readBuf[:n]...)
		}
		if errors.Is(err, io.EOF) {
			return compressed, 0, ""
		}
		if err != nil {
			return nil, http.StatusBadRequest, "failed to read request body\n"
		}
	}
}

func negotiateContentType(header string) (pipeline.Protocol, PRW2Mode, bool) {
	if strings.TrimSpace(header) == "" {
		return 0, 0, false
	}
	mediaType, params, err := mime.ParseMediaType(header)
	if err != nil || mediaType != "application/x-protobuf" {
		return 0, 0, false
	}

	switch params["proto"] {
	case "io.prometheus.write.v2.Request":
		switch params["mode"] {
		case "", "none":
			return pipeline.ProtocolPRW2, PRW2ModeNone, true
		case "stateless":
			return pipeline.ProtocolPRW2, PRW2ModeStateless, true
		case "stateless-st":
			return pipeline.ProtocolPRW2, PRW2ModeStatelessST, true
		default:
			return 0, 0, false
		}
	case "", "prometheus.WriteRequest":
		return pipeline.ProtocolPRW1, PRW2ModeNone, true
	default:
		return 0, 0, false
	}
}

func hasSnappyEncoding(h http.Header) bool {
	vals := h.Values("Content-Encoding")
	if len(vals) != 1 {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(vals[0]), "snappy")
}

func setUnsupportedMediaHeaders(w http.ResponseWriter) {
	w.Header().Set("Accept", AcceptHeaderValue)
	w.Header().Set("Accept-Encoding", "snappy")
}

func setWrittenHeaders(w http.ResponseWriter, samples, histograms, exemplars uint64) {
	w.Header().Set(HeaderSamplesWritten, strconv.FormatUint(samples, 10))
	w.Header().Set(HeaderHistogramsWritten, strconv.FormatUint(histograms, 10))
	w.Header().Set(HeaderExemplarsWritten, strconv.FormatUint(exemplars, 10))
}

func writePlain(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, msg)
}
