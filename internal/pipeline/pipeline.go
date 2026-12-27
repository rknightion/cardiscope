// SPDX-License-Identifier: Apache-2.0

// Package pipeline defines the shared five-stage ingest data contracts and
// stage interfaces decoupling decoders, rule evaluation, forwarding, and
// catalogue recording.
package pipeline

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
)

// Canonical Prometheus Remote-Write media types and response headers shared
// across Stage 2 (ingest) and Stage 4 (forward).
const (
	ContentTypePRW2         = "application/x-protobuf;proto=io.prometheus.write.v2.Request"
	ContentTypePRW1         = "application/x-protobuf;proto=prometheus.WriteRequest"
	HeaderSamplesWritten    = "X-Prometheus-Remote-Write-Samples-Written"
	HeaderHistogramsWritten = "X-Prometheus-Remote-Write-Histograms-Written"
	HeaderExemplarsWritten  = "X-Prometheus-Remote-Write-Exemplars-Written"
)

// Sentinel errors returned by Stage 3 ModeEnforce evaluators and mapped cleanly
// by Pipeline.ProcessBatch.
var (
	// ErrEnforceLimitExceeded reports that Stage 3 in-flight rule enforcement
	// exceeded per-series label count, label byte size, or per-batch verdict
	// heap bounds (mapped to non-retryable HTTP 413).
	ErrEnforceLimitExceeded = errors.New("pipeline: enforce evaluation limit exceeded")

	// ErrVerdictPoolExhausted reports that the process-wide Stage 3 verdict
	// memory pool could not admit expanded verdict bytes for the batch (mapped
	// to retryable HTTP 429).
	ErrVerdictPoolExhausted = errors.New("pipeline: verdict memory pool exhausted")
)

type forwardTimeoutKey struct{}

// WithForwardTimeout attaches a per-request outbound forwarding timeout ceiling
// to ctx without altering ctx's own cancellation or deadline, allowing Stage 4
// to clamp its derived HTTP timeout to remaining server write headroom while
// distinguishing derived timeouts from parent request cancellation.
func WithForwardTimeout(ctx context.Context, d time.Duration) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if d < 0 {
		d = 0
	}
	return context.WithValue(ctx, forwardTimeoutKey{}, d)
}

// ForwardTimeoutFromContext extracts a timeout ceiling attached by
// WithForwardTimeout.
func ForwardTimeoutFromContext(ctx context.Context) (time.Duration, bool) {
	if ctx == nil {
		return 0, false
	}
	d, ok := ctx.Value(forwardTimeoutKey{}).(time.Duration)
	return d, ok
}

// Protocol identifies the ingest wire format that produced a Batch.
type Protocol uint8

const (
	ProtocolPRW2 Protocol = iota + 1
	ProtocolPRW1
	ProtocolExposition
)

// String returns the canonical low-cardinality protocol label used in
// self-observability metrics.
func (p Protocol) String() string {
	switch p {
	case ProtocolPRW2:
		return "prw2"
	case ProtocolPRW1:
		return "prw1"
	case ProtocolExposition:
		return "exposition"
	default:
		return "unknown"
	}
}

// MetricType represents the Prometheus metric type attached to a series or
// metric family.
type MetricType uint8

const (
	MetricTypeUnknown        MetricType = iota // canonical wire string: "unknown"
	MetricTypeCounter                          // "counter"
	MetricTypeGauge                            // "gauge"
	MetricTypeHistogram                        // "histogram"
	MetricTypeGaugeHistogram                   // "gauge_histogram"
	MetricTypeSummary                          // "summary"
	MetricTypeInfo                             // "info"
	MetricTypeStateset                         // "stateset"
)

// String returns the canonical wire name for m.
func (m MetricType) String() string {
	switch m {
	case MetricTypeCounter:
		return "counter"
	case MetricTypeGauge:
		return "gauge"
	case MetricTypeHistogram:
		return "histogram"
	case MetricTypeGaugeHistogram:
		return "gauge_histogram"
	case MetricTypeSummary:
		return "summary"
	case MetricTypeInfo:
		return "info"
	case MetricTypeStateset:
		return "stateset"
	default:
		return "unknown"
	}
}

// LabelPair is a single Prometheus label name and value.
type LabelPair struct {
	Name  string
	Value string
}

// MetricMetadata carries type, help, and unit information for a metric family
// or PRW 2.0 series.
type MetricMetadata struct {
	FamilyName string // PRW 1.0 family name, or PRW 2.0 / exposition metric name
	Type       MetricType
	Help       string // UTF-8-safely truncated to 1024 bytes
	Unit       string // UTF-8-safely truncated to 128 bytes
}

// FloatSample holds a single retained float observation from Stage 2.
// Populated only when DecodeOptions.RetainSamples is true.
type FloatSample struct {
	TimestampMs      int64
	StartTimestampMs int64 // 0 when unset (PRW 1.0 / exposition / PRW 2.0 omitted)
	Value            float64
}

// HistogramSample holds a single retained native histogram observation from Stage 2.
// Exactly one of Int or Float is non-nil.
type HistogramSample struct {
	TimestampMs      int64
	StartTimestampMs int64
	Int              *histogram.Histogram      // non-nil for integer native histograms
	Float            *histogram.FloatHistogram // non-nil for float native histograms
}

// Exemplar holds a single retained exemplar observation whose labels live in
// Batch.ExemplarLabels[LabelsOff : LabelsOff+LabelsLen].
type Exemplar struct {
	TimestampMs int64
	Value       float64
	LabelsOff   uint32 // offset and length into Batch.ExemplarLabels
	LabelsLen   uint32
}

// SeriesRecord carries compact summary fields plus payload references populated
// only when DecodeOptions.RetainSamples is true.
type SeriesRecord struct {
	Labels                  []LabelPair
	Metadata                *MetricMetadata // non-nil for PRW 2.0 per-series metadata
	SampleCount             uint32
	HistogramCount          uint32
	ExemplarCount           uint32
	MinTimestampMs          int64
	MaxTimestampMs          int64
	HasTimestamp            bool
	HasNonStale             bool   // false if batch carries only StaleNaN for this series
	LastIsStale             bool   // true if final observation in this batch is StaleNaN
	OutOfOrderCount         uint32 // intra-batch out-of-order observations
	DuplicateTimestampCount uint32 // intra-batch duplicate-timestamp observations
	// Payload slice references into Batch (all zero when RetainSamples == false):
	SamplesOff, SamplesLen       uint32
	HistogramsOff, HistogramsLen uint32
	ExemplarsOff, ExemplarsLen   uint32
}

// Batch is immutable after Stage 2 (Decoder) produces it.
type Batch struct {
	Protocol   Protocol
	ReceivedAt time.Time // server wall-clock ingest timestamp
	Series     []SeriesRecord
	Metadata   []MetricMetadata // PRW 1.0 WriteRequest.metadata and exposition # TYPE/# HELP/# UNIT
	// Retained sample payloads (nil when history is disabled):
	FloatSamples   []FloatSample
	Histograms     []HistogramSample
	Exemplars      []Exemplar
	ExemplarLabels []LabelPair
}

// EvalMode controls whether Stage 3 acts as a pass-through preview or enforces rules.
type EvalMode uint8

const (
	ModePredictOnly EvalMode = iota // v1 default: pass-through, zero mutation
	ModeEnforce                     // v2: evaluate rules into verdict envelope
)

// SeriesVerdict holds the non-destructive per-series outcome produced by Stage 3.
type SeriesVerdict struct {
	Dropped   bool
	Mutated   bool
	OutLabels []LabelPair // populated only when Mutated == true
}

// EvalStats summarises Stage 3 rule evaluation counts.
type EvalStats struct {
	InputSeries   int
	DroppedSeries int
	MutatedSeries int
}

// EvaluatedBatch pairs the immutable ingress Batch with optional Stage 3 verdicts.
type EvaluatedBatch struct {
	Input           *Batch          // immutable pre-rule ingress batch
	Verdicts        []SeriesVerdict // nil in ModePredictOnly or after Stage 4 ReleaseVerdicts
	Stats           EvalStats
	releaseVerdicts func()
}

// SetVerdictReleaser attaches an idempotent cleanup hook invoked when
// ReleaseVerdicts clears Verdicts, allowing Stage 3 evaluators to release
// process-wide verdict-memory pool reservations before network I/O.
func (e *EvaluatedBatch) SetVerdictReleaser(fn func()) {
	if e == nil {
		return
	}
	e.releaseVerdicts = fn
}

// ReleaseVerdicts clears Verdicts on e and invokes any attached verdict-budget
// release hook at most once while preserving Input and Stats for Stage 5.
func (e *EvaluatedBatch) ReleaseVerdicts() {
	if e == nil {
		return
	}
	e.Verdicts = nil
	if fn := e.releaseVerdicts; fn != nil {
		e.releaseVerdicts = nil
		fn()
	}
}

// ForwardResult reports the Stage 4 downstream forwarding outcome to Stage 5
// and the upstream ingest HTTP handler.
type ForwardResult struct {
	Accepted          bool          // true in NopForwarder or when downstream accepted / all dropped
	Retryable         bool          // true for downstream 429/5xx/timeout/saturation; false for non-retryable 4xx
	StatusCode        int           // mapped upstream HTTP status code (0 means handler default)
	RetryAfter        time.Duration // optional Retry-After hint for 429/503 responses
	Outcome           string        // low-cardinality outcome class
	WrittenSamples    uint64        // upstream-reportable PRW 2.0 samples written
	WrittenHistograms uint64        // upstream-reportable PRW 2.0 histograms written
	WrittenExemplars  uint64        // upstream-reportable PRW 2.0 exemplars written
	HasWrittenCounts  bool          // true when Written* counts are authoritative
}

// ProcessResult aggregates the Stage 3, Stage 4, and Stage 5 outputs of one
// Pipeline.ProcessBatch invocation.
type ProcessResult struct {
	EvalStats EvalStats
	Forward   ForwardResult
	Record    RecordResult
}

// RecordResult reports the counts recorded by Stage 5 for PRW 2.0 Written headers,
// exposition/scrape admission reporting, and self-observability counters.
type RecordResult struct {
	SamplesRecorded                  uint64
	HistogramsRecorded               uint64
	ExemplarsRecorded                uint64
	SeriesOverflowed                 uint64
	HistorySamplesDroppedOutOfWindow uint64
	SeriesAdmitted                   int
	MetricsUpdated                   int
	HasAdmissions                    bool
}

// Evaluator is Stage 3 of the ingest pipeline.
type Evaluator interface {
	Evaluate(ctx context.Context, mode EvalMode, batch *Batch) (EvaluatedBatch, error)
}

// Forwarder is Stage 4 of the ingest pipeline. Ownership of eval.Verdicts is
// transferred to Forward so implementations may call eval.ReleaseVerdicts()
// after encoding and before waiting on downstream network I/O while keeping
// eval.Input and eval.Stats intact for Stage 5.
type Forwarder interface {
	Forward(ctx context.Context, eval *EvaluatedBatch) (ForwardResult, error)
}

// Recorder is Stage 5 of the ingest pipeline.
type Recorder interface {
	Record(ctx context.Context, eval EvaluatedBatch, fwd ForwardResult) (RecordResult, error)
}

// NopEvaluator is the v1 Stage 3 pass-through evaluator.
type NopEvaluator struct{}

// Evaluate returns batch unchanged with no verdicts.
func (NopEvaluator) Evaluate(_ context.Context, _ EvalMode, batch *Batch) (EvaluatedBatch, error) {
	var n int
	if batch != nil {
		n = len(batch.Series)
	}
	return EvaluatedBatch{
		Input: batch,
		Stats: EvalStats{InputSeries: n},
	}, nil
}

// NopForwarder is the v1 Stage 4 pass-through forwarder.
type NopForwarder struct{}

// Forward immediately reports the batch as accepted without performing I/O.
func (NopForwarder) Forward(_ context.Context, eval *EvaluatedBatch) (ForwardResult, error) {
	eval.ReleaseVerdicts()
	return ForwardResult{Accepted: true}, nil
}

// NopRecorder is the M1 Stage 5 recorder that sums decoded observation counts
// so PRW 2.0 Written response headers can be verified before M2 adds the catalogue.
type NopRecorder struct{}

// Record sums decoded sample, histogram, and exemplar counts from eval.Input.
func (NopRecorder) Record(_ context.Context, eval EvaluatedBatch, _ ForwardResult) (RecordResult, error) {
	var res RecordResult
	if eval.Input == nil {
		return res, nil
	}
	for i := range eval.Input.Series {
		s := &eval.Input.Series[i]
		res.SamplesRecorded += uint64(s.SampleCount)
		res.HistogramsRecorded += uint64(s.HistogramCount)
		res.ExemplarsRecorded += uint64(s.ExemplarCount)
	}
	return res, nil
}

// Pipeline coordinates Stages 3 through 5 (Evaluator -> Forwarder -> Recorder).
// Any nil stage defaults to its Nop implementation.
type Pipeline struct {
	Mode      EvalMode
	Evaluator Evaluator
	Forwarder Forwarder
	Recorder  Recorder
}

// Process executes Stage 3 (Evaluator), Stage 4 (Forwarder), and Stage 5
// (Recorder) in order using p.Recorder.
func (p *Pipeline) Process(ctx context.Context, batch *Batch) (RecordResult, error) {
	return p.ProcessWithRecorder(ctx, batch, p.Recorder)
}

// ProcessWithRecorder executes Stages 3 through 5 using recorder in place of
// p.Recorder when recorder is non-nil.
func (p *Pipeline) ProcessWithRecorder(ctx context.Context, batch *Batch, recorder Recorder) (RecordResult, error) {
	res, err := p.process(ctx, batch, p.Mode, p.Evaluator, p.Forwarder, recorder)
	if err != nil {
		return RecordResult{}, err
	}
	return res.Record, nil
}

// ProcessBatch executes Stages 3 through 5 for a single workspace batch.
// When enforce is false, it runs in ModePredictOnly with NopEvaluator and
// NopForwarder (zero outbound I/O). When enforce is true, it runs in
// ModeEnforce with eval (falling back to p.Evaluator) and p.Forwarder.
//
// ProcessBatch transfers eval.Verdicts ownership to Stage 4 via &eval with
// no separate alias so Stage 4 can release verdict memory before network I/O,
// guarantees cleanup on every return path, maps ErrEnforceLimitExceeded to
// non-retryable 413 (still recording pre-rule ingress in Stage 5), maps
// ErrVerdictPoolExhausted to retryable 429, and skips Stage 5 cleanly when
// the parent context is cancelled.
func (p *Pipeline) ProcessBatch(
	ctx context.Context,
	batch *Batch,
	enforce bool,
	evalStage Evaluator,
	recorder Recorder,
) (ProcessResult, error) {
	if !enforce {
		return p.process(ctx, batch, ModePredictOnly, NopEvaluator{}, NopForwarder{}, recorder)
	}
	if evalStage == nil {
		evalStage = p.Evaluator
	}
	return p.process(ctx, batch, ModeEnforce, evalStage, p.Forwarder, recorder)
}

func (p *Pipeline) process(
	ctx context.Context,
	batch *Batch,
	mode EvalMode,
	evalStage Evaluator,
	fwdStage Forwarder,
	recorder Recorder,
) (ProcessResult, error) {
	if batch == nil {
		return ProcessResult{}, errors.New("pipeline: nil batch")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if evalStage == nil {
		evalStage = NopEvaluator{}
	}
	if fwdStage == nil {
		fwdStage = NopForwarder{}
	}
	recStage := recorder
	if recStage == nil {
		recStage = p.Recorder
	}
	if recStage == nil {
		recStage = NopRecorder{}
	}

	eval, err := evalStage.Evaluate(ctx, mode, batch)
	defer eval.ReleaseVerdicts()
	if err != nil {
		if ctx.Err() != nil {
			return ProcessResult{
				EvalStats: EvalStats{InputSeries: len(batch.Series)},
				Forward: ForwardResult{
					Accepted:  false,
					Retryable: true,
					Outcome:   "canceled", //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
				},
			}, nil
		}
		if errors.Is(err, ErrEnforceLimitExceeded) {
			fallbackEval := EvaluatedBatch{
				Input: batch,
				Stats: EvalStats{InputSeries: len(batch.Series)},
			}
			fwd := ForwardResult{
				Accepted:         false,
				Retryable:        false,
				StatusCode:       http.StatusRequestEntityTooLarge,
				Outcome:          "downstream_4xx",
				HasWrittenCounts: true,
			}
			rec, recErr := recStage.Record(ctx, fallbackEval, fwd)
			if recErr != nil {
				return ProcessResult{}, recErr
			}
			return ProcessResult{
				EvalStats: fallbackEval.Stats,
				Forward:   fwd,
				Record:    rec,
			}, nil
		}
		if errors.Is(err, ErrVerdictPoolExhausted) {
			return ProcessResult{
				EvalStats: EvalStats{InputSeries: len(batch.Series)},
				Forward: ForwardResult{
					Accepted:         false,
					Retryable:        true,
					StatusCode:       http.StatusTooManyRequests,
					RetryAfter:       time.Second,
					Outcome:          "saturated",
					HasWrittenCounts: true,
				},
			}, nil
		}
		return ProcessResult{}, err
	}

	if ctx.Err() != nil {
		eval.ReleaseVerdicts()
		return ProcessResult{
			EvalStats: eval.Stats,
			Forward: ForwardResult{
				Accepted:  false,
				Retryable: true,
				Outcome:   "canceled", //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
			},
		}, nil
	}

	fwd, err := fwdStage.Forward(ctx, &eval)
	if err != nil {
		if ctx.Err() != nil {
			return ProcessResult{
				EvalStats: eval.Stats,
				Forward: ForwardResult{
					Accepted:  false,
					Retryable: true,
					Outcome:   "canceled", //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
				},
			}, nil
		}
		return ProcessResult{}, err
	}

	if ctx.Err() != nil || fwd.Outcome == "canceled" { //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
		return ProcessResult{
			EvalStats: eval.Stats,
			Forward:   fwd,
		}, nil
	}

	rec, err := recStage.Record(ctx, eval, fwd)
	if err != nil {
		return ProcessResult{}, err
	}
	return ProcessResult{
		EvalStats: eval.Stats,
		Forward:   fwd,
		Record:    rec,
	}, nil
}
