// SPDX-License-Identifier: Apache-2.0

package forward

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/snappy"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/version"
)

// Compile-time check that RemoteWriteForwarder satisfies pipeline.Forwarder.
var _ pipeline.Forwarder = (*RemoteWriteForwarder)(nil)

// Options configures a Stage 4 synchronous RemoteWriteForwarder.
type Options struct {
	TargetURL     string                  // validated operator URL
	Protocol      string                  // "auto" | "prw1"
	Timeout       time.Duration           // defaults to config.ForwardTimeout (10s)
	BearerToken   string                  // mutually exclusive with BasicAuthUser/Pass
	BasicAuthUser string                  // optional HTTP Basic username
	BasicAuthPass string                  // optional HTTP Basic password
	CAPEM         []byte                  // optional pre-validated PEM CA bundle
	UserAgent     string                  // defaults to "cardiscope/" + version.Version
	Observer      selfobs.ForwardObserver // optional low-cardinality metrics observer
	Logger        *slog.Logger            // optional content-free structured logger
	Transport     http.RoundTripper       // optional test override; nil builds hardened *http.Transport
	Now           func() time.Time        // optional test clock
}

// RemoteWriteForwarder implements synchronous inline Prometheus Remote-Write
// 2.0 and 1.0 forwarding behind pipeline.Forwarder with bounded concurrency,
// post-rule encode/Snappy/wire memory pools, hardened TLS 1.2+, and redirect
// refusal.
type RemoteWriteForwarder struct {
	targetURL       string
	protocol        string
	timeout         time.Duration
	authHeader      string
	userAgent       string
	observer        selfobs.ForwardObserver
	logger          *slog.Logger
	client          *http.Client
	ownedTransport  *http.Transport
	now             func() time.Time
	waitTimeout     time.Duration
	maxDecodedBytes int
	maxBodyBytes    int

	inflightPool *limit.BytePool
	encodeSem    *limit.CountSemaphore
	encodePool   *limit.BytePool
	wirePool     *limit.BytePool
	inflight     atomic.Int64
}

// New constructs a RemoteWriteForwarder from opts.
func New(opts Options) (*RemoteWriteForwarder, error) {
	targetURL := strings.TrimSpace(opts.TargetURL)
	if targetURL == "" {
		return nil, errors.New("forward: target URL is required")
	}
	proto := strings.ToLower(strings.TrimSpace(opts.Protocol))
	if proto == "" {
		proto = config.DefaultForwardProtocol
	}
	if proto != "auto" && proto != "prw1" {
		return nil, errors.New("forward: protocol must be auto or prw1")
	}
	if opts.BearerToken != "" && (opts.BasicAuthUser != "" || opts.BasicAuthPass != "") {
		return nil, errors.New("forward: Bearer token and Basic Auth are mutually exclusive")
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = config.ForwardTimeout
	}
	userAgent := strings.TrimSpace(opts.UserAgent)
	if userAgent == "" {
		userAgent = "cardiscope/" + version.Version
	}
	obs := opts.Observer
	if obs == nil {
		obs = selfobs.NopForwardObserver{}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	var authHeader string
	switch {
	case opts.BearerToken != "":
		authHeader = "Bearer " + opts.BearerToken
	case opts.BasicAuthUser != "":
		raw := opts.BasicAuthUser + ":" + opts.BasicAuthPass
		authHeader = "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
	}

	var (
		rt             = opts.Transport
		ownedTransport *http.Transport
	)
	if rt == nil {
		var rootCAs *x509.CertPool
		if len(opts.CAPEM) > 0 {
			pool, err := x509.SystemCertPool()
			if err != nil || pool == nil {
				pool = x509.NewCertPool()
			}
			if !pool.AppendCertsFromPEM(opts.CAPEM) {
				return nil, errors.New("forward: invalid PEM CA certificate bundle")
			}
			rootCAs = pool
		}
		ownedTransport = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   5 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   32,
			MaxConnsPerHost:       32,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: timeout,
			ExpectContinueTimeout: 1 * time.Second,
			DisableCompression:    true,
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    rootCAs,
			},
		}
		rt = ownedTransport
	}

	client := &http.Client{
		Transport: rt,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	return &RemoteWriteForwarder{
		targetURL:       targetURL,
		protocol:        proto,
		timeout:         timeout,
		authHeader:      authHeader,
		userAgent:       userAgent,
		observer:        obs,
		logger:          logger,
		client:          client,
		ownedTransport:  ownedTransport,
		now:             nowFn,
		waitTimeout:     config.SemaphoreWaitTimeout,
		maxDecodedBytes: config.MaxForwardDecodedBytes,
		maxBodyBytes:    config.MaxForwardBodyBytes,
		inflightPool:    limit.NewBytePool(config.MaxInflightForwards, config.MaxInflightForwardsPerSession),
		encodeSem:       limit.NewCountSemaphore(config.MaxConcurrentForwardEncodes),
		encodePool:      limit.NewBytePool(config.ForwardEncodePoolBytes, config.ForwardEncodePoolBytes),
		wirePool:        limit.NewBytePool(config.ForwardWirePoolGlobalBytes, config.ForwardWirePoolSessionBytes),
	}, nil
}

// Inflight returns the current number of active downstream forwarding requests.
func (f *RemoteWriteForwarder) Inflight() int {
	if f == nil {
		return 0
	}
	return int(f.inflight.Load())
}

// Close releases idle keep-alive connections held by the underlying transport.
func (f *RemoteWriteForwarder) Close() {
	if f == nil || f.ownedTransport == nil {
		return
	}
	f.ownedTransport.CloseIdleConnections()
}

type forwardInventory struct {
	unchangedSeries   int
	mutatedSeries     int
	droppedSeries     int
	survivingSeries   int
	droppedSamples    uint64
	droppedHistograms uint64
	droppedExemplars  uint64
	keptSamples       uint64
	keptHistograms    uint64
	keptExemplars     uint64
	estProtoBytes     int64
}

func scanForwardInventory(eval *pipeline.EvaluatedBatch, outboundProto pipeline.Protocol) forwardInventory {
	batch := eval.Input
	verdicts := eval.Verdicts
	var inv forwardInventory
	inv.estProtoBytes = 64

	for i := range batch.Series {
		var v pipeline.SeriesVerdict
		if i < len(verdicts) {
			v = verdicts[i]
		}
		s := &batch.Series[i]
		if v.Dropped {
			inv.droppedSeries++
			inv.droppedSamples += uint64(s.SampleCount)
			inv.droppedHistograms += uint64(s.HistogramCount)
			inv.droppedExemplars += uint64(s.ExemplarCount)
			continue
		}

		inv.survivingSeries++
		labels := s.Labels
		if v.Mutated {
			inv.mutatedSeries++
			labels = v.OutLabels
		} else {
			inv.unchangedSeries++
		}
		inv.keptSamples += uint64(s.SampleCount)
		inv.keptHistograms += uint64(s.HistogramCount)
		inv.keptExemplars += uint64(s.ExemplarCount)

		// Conservative single-pass wire-size upper bound for upfront
		// ForwardEncodePool reservation (zero encoder callbacks).
		inv.estProtoBytes += 16
		for j := range labels {
			inv.estProtoBytes += 16 + int64(len(labels[j].Name)+len(labels[j].Value))
		}
		inv.estProtoBytes += int64(s.SamplesLen) * 48
		if s.HistogramsLen > 0 {
			hists := batch.Histograms[s.HistogramsOff : s.HistogramsOff+s.HistogramsLen]
			for j := range hists {
				inv.estProtoBytes += estimateHistogramWireBytes(&hists[j])
			}
		}
		if s.ExemplarsLen > 0 {
			exs := batch.Exemplars[s.ExemplarsOff : s.ExemplarsOff+s.ExemplarsLen]
			for j := range exs {
				ex := &exs[j]
				inv.estProtoBytes += 48
				exLabels := batch.ExemplarLabels[ex.LabelsOff : ex.LabelsOff+ex.LabelsLen]
				for k := range exLabels {
					inv.estProtoBytes += 16 + int64(len(exLabels[k].Name)+len(exLabels[k].Value))
				}
			}
		}
		if s.Metadata != nil {
			inv.estProtoBytes += 32 + int64(len(s.Metadata.FamilyName)+len(s.Metadata.Help)+len(s.Metadata.Unit))
		}
	}

	if outboundProto == pipeline.ProtocolPRW1 && batch.Protocol == pipeline.ProtocolPRW1 {
		for i := range batch.Metadata {
			m := &batch.Metadata[i]
			inv.estProtoBytes += 32 + int64(len(m.FamilyName)+len(m.Help)+len(m.Unit))
		}
	}
	return inv
}

func estimateHistogramWireBytes(hs *pipeline.HistogramSample) int64 {
	if hs.Float != nil {
		fh := hs.Float
		return 96 +
			int64(len(fh.PositiveSpans)+len(fh.NegativeSpans))*16 +
			int64(len(fh.PositiveBuckets)+len(fh.NegativeBuckets))*10 +
			int64(len(fh.CustomValues))*10
	}
	if hs.Int != nil {
		h := hs.Int
		return 96 +
			int64(len(h.PositiveSpans)+len(h.NegativeSpans))*16 +
			int64(len(h.PositiveBuckets)+len(h.NegativeBuckets))*12 +
			int64(len(h.CustomValues))*10
	}
	return 32
}

// Forward re-encodes surviving series from eval and synchronously POSTs the
// Snappy-compressed payload to the configured downstream target. Ownership of
// eval.Verdicts is transferred here: Forward clears eval.Verdicts (and releases
// any Stage 3 ForwardVerdictPool reservation) before calling http.Client.Do and
// on every early return.
func (f *RemoteWriteForwarder) Forward(
	ctx context.Context,
	eval *pipeline.EvaluatedBatch,
) (pipeline.ForwardResult, error) {
	defer eval.ReleaseVerdicts()

	if eval == nil || eval.Input == nil {
		return pipeline.ForwardResult{Accepted: true}, nil
	}
	batch := eval.Input
	// Exposition paste is preview-only and never forwarded (defence in depth).
	if batch.Protocol == pipeline.ProtocolExposition {
		return pipeline.ForwardResult{Accepted: true}, nil
	}

	start := f.now()
	outboundProto := pipeline.ProtocolPRW2
	if f.protocol == "prw1" || batch.Protocol == pipeline.ProtocolPRW1 {
		outboundProto = pipeline.ProtocolPRW1
	}
	protoLabel := outboundProto.String()
	sessionID := batch.SessionID

	inv := scanForwardInventory(eval, outboundProto)
	hasPRW1Meta := outboundProto == pipeline.ProtocolPRW1 && batch.Protocol == pipeline.ProtocolPRW1 && len(batch.Metadata) > 0

	// Skip HTTP POST when zero surviving series and zero metadata remain.
	if inv.survivingSeries == 0 && !hasPRW1Meta {
		eval.ReleaseVerdicts()
		f.observer.ObserveForwardSeries(inv.unchangedSeries, inv.mutatedSeries, inv.droppedSeries)
		f.observer.ObserveForwardRequest(protoLabel, "all_dropped", f.now().Sub(start))
		return pipeline.ForwardResult{
			Accepted:          true,
			StatusCode:        http.StatusNoContent,
			Outcome:           "all_dropped",
			WrittenSamples:    inv.droppedSamples,
			WrittenHistograms: inv.droppedHistograms,
			WrittenExemplars:  inv.droppedExemplars,
			HasWrittenCounts:  true,
		}, nil
	}

	// Admission 1: Per-session & global in-flight forwarding concurrency fairness.
	if err := f.inflightPool.Acquire(ctx, sessionID, 1, f.waitTimeout); err != nil {
		return f.handleAdmissionErr(ctx, err, protoLabel, sessionID, start, inv), nil
	}
	defer f.inflightPool.Release(sessionID, 1)
	f.inflight.Add(1)
	defer f.inflight.Add(-1)

	// Admission 2: Bounded encode concurrency + upfront post-rule encode/Snappy
	// byte budget (held only across encode, Snappy, tight copy, and verdict release).
	if err := f.encodeSem.Acquire(ctx, f.waitTimeout); err != nil {
		return f.handleAdmissionErr(ctx, err, protoLabel, sessionID, start, inv), nil
	}
	encodeSemHeld := true
	releaseEncodeSem := func() {
		if encodeSemHeld {
			encodeSemHeld = false
			f.encodeSem.Release()
		}
	}
	defer releaseEncodeSem()

	upper := min(inv.estProtoBytes, int64(f.maxDecodedBytes))
	if upper < 0 {
		upper = 0
	}
	encodePermit := upper + int64(snappy.MaxEncodedLen(int(upper)))
	if err := f.encodePool.Acquire(ctx, sessionID, encodePermit, f.waitTimeout); err != nil {
		return f.handleAdmissionErr(ctx, err, protoLabel, sessionID, start, inv), nil
	}
	encodePoolHeld := true
	releaseEncodePool := func() {
		if encodePoolHeld {
			encodePoolHeld = false
			f.encodePool.Release(sessionID, encodePermit)
		}
	}
	defer releaseEncodePool()

	var (
		protoBuf []byte
		encErr   error
	)
	if outboundProto == pipeline.ProtocolPRW2 {
		protoBuf, encErr = encodePRW2(eval, f.maxDecodedBytes)
	} else {
		protoBuf, encErr = encodePRW1(eval, f.maxDecodedBytes)
	}
	if encErr != nil {
		eval.ReleaseVerdicts()
		releaseEncodePool()
		releaseEncodeSem()
		f.observer.ObserveForwardRequest(protoLabel, "downstream_4xx", f.now().Sub(start))
		f.logger.Warn("forwarded batch exceeded encoded size cap",
			"protocol", protoLabel,
			"outcome", "downstream_4xx",
			"status", http.StatusRequestEntityTooLarge,
			"duration_ms", f.now().Sub(start).Milliseconds(),
			"input_series", len(batch.Series),
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:         false,
			Retryable:        false,
			StatusCode:       http.StatusRequestEntityTooLarge,
			Outcome:          "downstream_4xx",
			HasWrittenCounts: true,
		}, nil
	}

	compressed := snappy.Encode(nil, protoBuf)
	// Drop protoBuf immediately after Snappy encoding.
	protoBuf = nil
	_ = protoBuf

	if len(compressed) > f.maxBodyBytes {
		eval.ReleaseVerdicts()
		releaseEncodePool()
		releaseEncodeSem()
		f.observer.ObserveForwardRequest(protoLabel, "downstream_4xx", f.now().Sub(start))
		f.logger.Warn("forwarded batch exceeded compressed body size cap",
			"protocol", protoLabel,
			"outcome", "downstream_4xx",
			"status", http.StatusRequestEntityTooLarge,
			"duration_ms", f.now().Sub(start).Milliseconds(),
			"input_series", len(batch.Series),
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:         false,
			Retryable:        false,
			StatusCode:       http.StatusRequestEntityTooLarge,
			Outcome:          "downstream_4xx",
			HasWrittenCounts: true,
		}, nil
	}

	// Snappy slice-pinning guard: copy into exact-length slice whenever slack
	// exceeds 64 KiB so oversized Snappy buffers are not retained across I/O.
	if cap(compressed)-len(compressed) > config.ForwardSnappySlackBytes {
		tight := make([]byte, len(compressed))
		copy(tight, compressed)
		compressed = tight
	}

	// Release Stage 3 verdict slices and ForwardVerdictPool BEFORE network I/O.
	eval.ReleaseVerdicts()

	// Admission 3: Wire body pool held across http.Client.Do.
	wireBytes := int64(len(compressed))
	if err := f.wirePool.Acquire(ctx, sessionID, wireBytes, f.waitTimeout); err != nil {
		releaseEncodePool()
		releaseEncodeSem()
		return f.handleAdmissionErr(ctx, err, protoLabel, sessionID, start, inv), nil
	}
	defer f.wirePool.Release(sessionID, wireBytes)

	// Release encode pool and encode semaphore BEFORE network I/O.
	releaseEncodePool()
	releaseEncodeSem()

	f.observer.ObserveForwardBytes(protoLabel, len(compressed))

	timeout := f.timeout
	if hint, ok := pipeline.ForwardTimeoutFromContext(ctx); ok && hint < timeout {
		timeout = hint
	}
	fwdCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(fwdCtx, http.MethodPost, f.targetURL, bytes.NewReader(compressed))
	if err != nil {
		dur := f.now().Sub(start)
		f.observer.ObserveForwardRequest(protoLabel, "downstream_error", dur)
		f.logger.Warn("failed to construct downstream forward request",
			"protocol", protoLabel,
			"outcome", "downstream_error",
			"status", http.StatusBadGateway,
			"duration_ms", dur.Milliseconds(),
			"input_series", len(batch.Series),
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:   false,
			Retryable:  true,
			StatusCode: http.StatusBadGateway,
			Outcome:    "downstream_error",
		}, nil
	}

	if outboundProto == pipeline.ProtocolPRW2 {
		req.Header.Set("Content-Type", pipeline.ContentTypePRW2)
		req.Header.Set("X-Prometheus-Remote-Write-Version", "2.0.0")
	} else {
		req.Header.Set("Content-Type", pipeline.ContentTypePRW1)
		req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	}
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("User-Agent", f.userAgent)
	if f.authHeader != "" {
		req.Header.Set("Authorization", f.authHeader)
	}

	resp, doErr := f.client.Do(req)
	dur := f.now().Sub(start)
	if doErr != nil {
		// Never log or return doErr.Error(): *url.Error embeds target URLs and
		// query strings.
		if ctx.Err() != nil {
			f.observer.ObserveForwardRequest(protoLabel, "canceled", dur) //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
			return pipeline.ForwardResult{
				Accepted:  false,
				Retryable: true,
				Outcome:   "canceled", //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
			}, nil
		}
		if fwdCtx.Err() != nil {
			f.observer.ObserveForwardRequest(protoLabel, "timeout", dur)
			f.logger.Warn("downstream remote-write timed out",
				"protocol", protoLabel,
				"outcome", "timeout",
				"status", http.StatusGatewayTimeout,
				"duration_ms", dur.Milliseconds(),
				"input_series", len(batch.Series),
				"dropped_series", inv.droppedSeries,
				"mutated_series", inv.mutatedSeries,
				"session_id", sessionID,
			)
			return pipeline.ForwardResult{
				Accepted:   false,
				Retryable:  true,
				StatusCode: http.StatusGatewayTimeout,
				Outcome:    "timeout",
			}, nil
		}
		f.observer.ObserveForwardRequest(protoLabel, "downstream_error", dur)
		f.logger.Warn("downstream remote-write transport error",
			"protocol", protoLabel,
			"outcome", "downstream_error",
			"status", http.StatusBadGateway,
			"duration_ms", dur.Milliseconds(),
			"input_series", len(batch.Series),
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:   false,
			Retryable:  true,
			StatusCode: http.StatusBadGateway,
			Outcome:    "downstream_error",
		}, nil
	}

	// Drain at most 4 KiB to recycle keep-alive connections without buffering
	// unbounded bodies or exposing downstream error text.
	_, _ = io.CopyN(io.Discard, resp.Body, config.MaxForwardResponseDrainBytes)
	_ = resp.Body.Close()

	return f.mapDownstreamResponse(resp, outboundProto, protoLabel, sessionID, dur, len(batch.Series), inv), nil
}

func (f *RemoteWriteForwarder) handleAdmissionErr(
	ctx context.Context,
	_ error,
	protoLabel string,
	sessionID string,
	start time.Time,
	inv forwardInventory,
) pipeline.ForwardResult {
	dur := f.now().Sub(start)
	if ctx.Err() != nil {
		f.observer.ObserveForwardRequest(protoLabel, "canceled", dur) //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
		return pipeline.ForwardResult{
			Accepted:  false,
			Retryable: true,
			Outcome:   "canceled", //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
		}
	}
	f.observer.ObserveForwardRequest(protoLabel, "saturated", dur)
	f.logger.Warn("forwarding admission pool saturated",
		"protocol", protoLabel,
		"outcome", "saturated",
		"status", http.StatusServiceUnavailable,
		"duration_ms", dur.Milliseconds(),
		"input_series", inv.survivingSeries+inv.droppedSeries,
		"dropped_series", inv.droppedSeries,
		"mutated_series", inv.mutatedSeries,
		"session_id", sessionID,
	)
	return pipeline.ForwardResult{
		Accepted:   false,
		Retryable:  true,
		StatusCode: http.StatusServiceUnavailable,
		RetryAfter: time.Second,
		Outcome:    "saturated",
	}
}

func (f *RemoteWriteForwarder) mapDownstreamResponse(
	resp *http.Response,
	outboundProto pipeline.Protocol,
	protoLabel string,
	sessionID string,
	dur time.Duration,
	inputSeries int,
	inv forwardInventory,
) pipeline.ForwardResult {
	code := resp.StatusCode

	switch {
	case code >= 200 && code < 300:
		wS := inv.droppedSamples + inv.keptSamples
		wH := inv.droppedHistograms + inv.keptHistograms
		wE := inv.droppedExemplars + inv.keptExemplars
		if outboundProto == pipeline.ProtocolPRW2 && code != http.StatusAccepted {
			if dsS, dsH, dsE, ok := parseWrittenHeaders(resp.Header); ok {
				wS = inv.droppedSamples + min(dsS, inv.keptSamples)
				wH = inv.droppedHistograms + min(dsH, inv.keptHistograms)
				wE = inv.droppedExemplars + min(dsE, inv.keptExemplars)
			}
		}
		f.observer.ObserveForwardSeries(inv.unchangedSeries, inv.mutatedSeries, inv.droppedSeries)
		f.observer.ObserveForwardRequest(protoLabel, "ok", dur)
		return pipeline.ForwardResult{
			Accepted:          true,
			StatusCode:        http.StatusNoContent,
			Outcome:           "ok",
			WrittenSamples:    wS,
			WrittenHistograms: wH,
			WrittenExemplars:  wE,
			HasWrittenCounts:  true,
		}

	case code == http.StatusTooManyRequests:
		ra := parseRetryAfter(resp.Header.Get("Retry-After"))
		if ra == 0 {
			ra = time.Second
		}
		f.observer.ObserveForwardRequest(protoLabel, "rate_limited", dur)
		f.logger.Warn("downstream remote-write rate limited",
			"protocol", protoLabel,
			"outcome", "rate_limited",
			"status", code,
			"duration_ms", dur.Milliseconds(),
			"input_series", inputSeries,
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:         false,
			Retryable:        true,
			StatusCode:       http.StatusTooManyRequests,
			RetryAfter:       ra,
			Outcome:          "rate_limited",
			HasWrittenCounts: true,
		}

	case code == http.StatusServiceUnavailable:
		ra := parseRetryAfter(resp.Header.Get("Retry-After"))
		f.observer.ObserveForwardRequest(protoLabel, "downstream_5xx", dur)
		f.logger.Warn("downstream remote-write unavailable",
			"protocol", protoLabel,
			"outcome", "downstream_5xx",
			"status", code,
			"duration_ms", dur.Milliseconds(),
			"input_series", inputSeries,
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:   false,
			Retryable:  true,
			StatusCode: http.StatusServiceUnavailable,
			RetryAfter: ra,
			Outcome:    "downstream_5xx",
		}

	case code == http.StatusGatewayTimeout:
		f.observer.ObserveForwardRequest(protoLabel, "downstream_5xx", dur)
		f.logger.Warn("downstream remote-write gateway timeout",
			"protocol", protoLabel,
			"outcome", "downstream_5xx",
			"status", code,
			"duration_ms", dur.Milliseconds(),
			"input_series", inputSeries,
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:   false,
			Retryable:  true,
			StatusCode: http.StatusGatewayTimeout,
			Outcome:    "downstream_5xx",
		}

	case code >= 500 && code < 600:
		f.observer.ObserveForwardRequest(protoLabel, "downstream_5xx", dur)
		f.logger.Warn("downstream remote-write server error",
			"protocol", protoLabel,
			"outcome", "downstream_5xx",
			"status", code,
			"duration_ms", dur.Milliseconds(),
			"input_series", inputSeries,
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:   false,
			Retryable:  true,
			StatusCode: http.StatusBadGateway,
			Outcome:    "downstream_5xx",
		}

	case code == http.StatusBadRequest || code == http.StatusUnprocessableEntity:
		wS := inv.droppedSamples
		wH := inv.droppedHistograms
		wE := inv.droppedExemplars
		if outboundProto == pipeline.ProtocolPRW2 {
			if dsS, dsH, dsE, ok := parseWrittenHeaders(resp.Header); ok {
				wS = inv.droppedSamples + min(dsS, inv.keptSamples)
				wH = inv.droppedHistograms + min(dsH, inv.keptHistograms)
				wE = inv.droppedExemplars + min(dsE, inv.keptExemplars)
			}
		}
		f.observer.ObserveForwardRequest(protoLabel, "downstream_4xx", dur)
		f.logger.Warn("downstream remote-write rejected batch payload",
			"protocol", protoLabel,
			"outcome", "downstream_4xx",
			"status", code,
			"duration_ms", dur.Milliseconds(),
			"input_series", inputSeries,
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:          false,
			Retryable:         false,
			StatusCode:        http.StatusBadRequest,
			Outcome:           "downstream_4xx",
			WrittenSamples:    wS,
			WrittenHistograms: wH,
			WrittenExemplars:  wE,
			HasWrittenCounts:  true,
		}

	case code == http.StatusRequestEntityTooLarge:
		f.observer.ObserveForwardRequest(protoLabel, "downstream_4xx", dur)
		f.logger.Warn("downstream remote-write rejected oversized batch",
			"protocol", protoLabel,
			"outcome", "downstream_4xx",
			"status", code,
			"duration_ms", dur.Milliseconds(),
			"input_series", inputSeries,
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:         false,
			Retryable:        false,
			StatusCode:       http.StatusRequestEntityTooLarge,
			Outcome:          "downstream_4xx",
			HasWrittenCounts: true,
		}

	case code == http.StatusUnsupportedMediaType:
		f.observer.ObserveForwardRequest(protoLabel, "downstream_error", dur)
		f.logger.Error("downstream rejected remote-write media type; consider -forward-protocol=prw1",
			"protocol", protoLabel,
			"outcome", "downstream_error",
			"status", code,
			"duration_ms", dur.Milliseconds(),
			"input_series", inputSeries,
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:   false,
			Retryable:  true,
			StatusCode: http.StatusBadGateway,
			Outcome:    "downstream_error",
		}

	default:
		// Covers 401/403, 3xx redirects, 404/405, and unlisted 4xx: mapped to
		// retryable 502 so Alloy WAL retains batches and never misinterprets
		// downstream auth failures as upstream cardiscope auth failures.
		f.observer.ObserveForwardRequest(protoLabel, "downstream_error", dur)
		f.logger.Warn("downstream remote-write returned unexpected status",
			"protocol", protoLabel,
			"outcome", "downstream_error",
			"status", code,
			"duration_ms", dur.Milliseconds(),
			"input_series", inputSeries,
			"dropped_series", inv.droppedSeries,
			"mutated_series", inv.mutatedSeries,
			"session_id", sessionID,
		)
		return pipeline.ForwardResult{
			Accepted:   false,
			Retryable:  true,
			StatusCode: http.StatusBadGateway,
			Outcome:    "downstream_error",
		}
	}
}

// parseWrittenHeaders parses all three PRW 2.0 Written headers all-or-nothing
// as base-10 uint64 values.
func parseWrittenHeaders(h http.Header) (samples, histograms, exemplars uint64, ok bool) {
	sRaw := strings.TrimSpace(h.Get(pipeline.HeaderSamplesWritten))
	hRaw := strings.TrimSpace(h.Get(pipeline.HeaderHistogramsWritten))
	eRaw := strings.TrimSpace(h.Get(pipeline.HeaderExemplarsWritten))
	if sRaw == "" || hRaw == "" || eRaw == "" {
		return 0, 0, 0, false
	}
	s, err1 := strconv.ParseUint(sRaw, 10, 64)
	hi, err2 := strconv.ParseUint(hRaw, 10, 64)
	e, err3 := strconv.ParseUint(eRaw, 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, 0, 0, false
	}
	return s, hi, e, true
}

// parseRetryAfter parses positive integer delta-seconds clamped to [1s, 60s].
func parseRetryAfter(raw string) time.Duration {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	secs, err := strconv.Atoi(s)
	if err != nil || secs <= 0 {
		return 0
	}
	d := time.Duration(secs) * time.Second
	if d > config.MaxForwardRetryAfter {
		return config.MaxForwardRetryAfter
	}
	return d
}
