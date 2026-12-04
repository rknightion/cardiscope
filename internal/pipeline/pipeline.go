// SPDX-License-Identifier: Apache-2.0

// Package pipeline defines the shared five-stage ingest data contracts and
// stage interfaces decoupling decoders, rule evaluation, forwarding, and
// catalogue recording.
package pipeline

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
)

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
	SessionID  string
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
	Input    *Batch          // immutable pre-rule ingress batch
	Verdicts []SeriesVerdict // nil in ModePredictOnly
	Stats    EvalStats
}

// ForwardResult reports the Stage 4 downstream forwarding outcome to Stage 5.
type ForwardResult struct {
	Accepted  bool // true in v1 NopForwarder
	Retryable bool // true for v2 downstream 429/5xx; false for non-retryable 400
}

// RecordResult reports the counts recorded by Stage 5 for PRW 2.0 Written headers
// and self-observability counters.
type RecordResult struct {
	SamplesRecorded                  uint64
	HistogramsRecorded               uint64
	ExemplarsRecorded                uint64
	SeriesOverflowed                 uint64
	HistorySamplesDroppedOutOfWindow uint64
}

// Evaluator is Stage 3 of the ingest pipeline.
type Evaluator interface {
	Evaluate(ctx context.Context, mode EvalMode, batch *Batch) (EvaluatedBatch, error)
}

// Forwarder is Stage 4 of the ingest pipeline.
type Forwarder interface {
	Forward(ctx context.Context, eval EvaluatedBatch) (ForwardResult, error)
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
func (NopForwarder) Forward(_ context.Context, _ EvaluatedBatch) (ForwardResult, error) {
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
	if batch == nil {
		return RecordResult{}, errors.New("pipeline: nil batch")
	}

	evalStage := p.Evaluator
	if evalStage == nil {
		evalStage = NopEvaluator{}
	}
	fwdStage := p.Forwarder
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

	eval, err := evalStage.Evaluate(ctx, p.Mode, batch)
	if err != nil {
		return RecordResult{}, err
	}
	fwd, err := fwdStage.Forward(ctx, eval)
	if err != nil {
		return RecordResult{}, err
	}
	return recStage.Record(ctx, eval, fwd)
}
