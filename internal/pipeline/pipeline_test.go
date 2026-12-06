// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestMetricTypeString(t *testing.T) {
	tests := []struct {
		mt   MetricType
		want string
	}{
		{MetricTypeUnknown, "unknown"},
		{MetricTypeCounter, "counter"},
		{MetricTypeGauge, "gauge"},
		{MetricTypeHistogram, "histogram"},
		{MetricTypeGaugeHistogram, "gauge_histogram"},
		{MetricTypeSummary, "summary"},
		{MetricTypeInfo, "info"},
		{MetricTypeStateset, "stateset"},
		{MetricType(99), "unknown"},
	}
	for _, tc := range tests {
		if got := tc.mt.String(); got != tc.want {
			t.Errorf("MetricType(%d).String() = %q, want %q", tc.mt, got, tc.want)
		}
	}
}

func TestProtocolString(t *testing.T) {
	tests := []struct {
		p    Protocol
		want string
	}{
		{ProtocolPRW2, "prw2"},
		{ProtocolPRW1, "prw1"},
		{ProtocolExposition, "exposition"},
		{Protocol(0), "unknown"},
		{Protocol(99), "unknown"},
	}
	for _, tc := range tests {
		if got := tc.p.String(); got != tc.want {
			t.Errorf("Protocol(%d).String() = %q, want %q", tc.p, got, tc.want)
		}
	}
}

type fakeEvaluator struct {
	order   *[]string
	gotMode EvalMode
	verdict []SeriesVerdict
	err     error
}

func (f *fakeEvaluator) Evaluate(_ context.Context, mode EvalMode, batch *Batch) (EvaluatedBatch, error) {
	*f.order = append(*f.order, "evaluate")
	f.gotMode = mode
	if f.err != nil {
		return EvaluatedBatch{}, f.err
	}
	return EvaluatedBatch{
		Input:    batch,
		Verdicts: f.verdict,
		Stats:    EvalStats{InputSeries: len(batch.Series)},
	}, nil
}

type fakeForwarder struct {
	order         *[]string
	gotEval       EvaluatedBatch
	releaseBefore bool
	result        ForwardResult
	err           error
}

func (f *fakeForwarder) Forward(_ context.Context, eval *EvaluatedBatch) (ForwardResult, error) {
	*f.order = append(*f.order, "forward")
	if eval != nil {
		f.gotEval = *eval
		if f.releaseBefore {
			eval.ReleaseVerdicts()
		}
	}
	if f.err != nil {
		return ForwardResult{}, f.err
	}
	return f.result, nil
}

type fakeRecorder struct {
	order   *[]string
	gotEval EvaluatedBatch
	gotFwd  ForwardResult
	result  RecordResult
	err     error
}

func (f *fakeRecorder) Record(_ context.Context, eval EvaluatedBatch, fwd ForwardResult) (RecordResult, error) {
	*f.order = append(*f.order, "record")
	f.gotEval = eval
	f.gotFwd = fwd
	if f.err != nil {
		return RecordResult{}, f.err
	}
	return f.result, nil
}

func TestPipelineStageOrderingAndForwardPropagation(t *testing.T) {
	outcomes := []struct {
		name string
		fwd  ForwardResult
	}{
		{"accepted", ForwardResult{Accepted: true}},
		{"rejected retryable", ForwardResult{Accepted: false, Retryable: true}},
		{"rejected non-retryable", ForwardResult{Accepted: false, Retryable: false}},
	}

	for _, tc := range outcomes {
		t.Run(tc.name, func(t *testing.T) {
			var order []string
			verdicts := []SeriesVerdict{{Dropped: true}}
			eval := &fakeEvaluator{order: &order, verdict: verdicts}
			fwd := &fakeForwarder{order: &order, result: tc.fwd}
			rec := &fakeRecorder{
				order:  &order,
				result: RecordResult{SamplesRecorded: 3, HistogramsRecorded: 1, ExemplarsRecorded: 2},
			}

			p := &Pipeline{
				Mode:      ModeEnforce,
				Evaluator: eval,
				Forwarder: fwd,
				Recorder:  rec,
			}
			batch := &Batch{
				SessionID:  "default",
				Protocol:   ProtocolPRW2,
				ReceivedAt: time.Unix(1700000000, 0).UTC(),
				Series: []SeriesRecord{
					{
						Labels:         []LabelPair{{Name: "__name__", Value: "demo_requests_total"}},
						SampleCount:    3,
						HistogramCount: 1,
						ExemplarCount:  2,
					},
				},
			}

			got, err := p.Process(context.Background(), batch)
			if err != nil {
				t.Fatalf("Process() error = %v", err)
			}
			wantOrder := []string{"evaluate", "forward", "record"}
			if !reflect.DeepEqual(order, wantOrder) {
				t.Errorf("stage order = %v, want %v", order, wantOrder)
			}
			if eval.gotMode != ModeEnforce {
				t.Errorf("evaluator mode = %v, want ModeEnforce", eval.gotMode)
			}
			if fwd.gotEval.Input != batch || rec.gotEval.Input != batch {
				t.Error("immutable Batch pointer was not preserved across stages")
			}
			if !reflect.DeepEqual(rec.gotEval.Verdicts, verdicts) {
				t.Errorf("verdicts = %+v, want %+v", rec.gotEval.Verdicts, verdicts)
			}
			if rec.gotFwd != tc.fwd {
				t.Errorf("ForwardResult = %+v, want %+v", rec.gotFwd, tc.fwd)
			}
			if got != rec.result {
				t.Errorf("RecordResult = %+v, want %+v", got, rec.result)
			}
		})
	}
}

func TestPipelineErrorsShortCircuit(t *testing.T) {
	batch := &Batch{SessionID: "default", Protocol: ProtocolPRW2}

	t.Run("nil batch", func(t *testing.T) {
		p := &Pipeline{}
		if _, err := p.Process(context.Background(), nil); err == nil {
			t.Fatal("Process(nil) succeeded, want error")
		}
	})

	t.Run("evaluator error stops pipeline", func(t *testing.T) {
		var order []string
		wantErr := errors.New("eval failed")
		p := &Pipeline{
			Evaluator: &fakeEvaluator{order: &order, err: wantErr},
			Forwarder: &fakeForwarder{order: &order},
			Recorder:  &fakeRecorder{order: &order},
		}
		if _, err := p.Process(context.Background(), batch); !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		if !reflect.DeepEqual(order, []string{"evaluate"}) {
			t.Errorf("order = %v, want [evaluate]", order)
		}
	})

	t.Run("forwarder error stops recorder", func(t *testing.T) {
		var order []string
		wantErr := errors.New("forward failed")
		p := &Pipeline{
			Evaluator: &fakeEvaluator{order: &order},
			Forwarder: &fakeForwarder{order: &order, err: wantErr},
			Recorder:  &fakeRecorder{order: &order},
		}
		if _, err := p.Process(context.Background(), batch); !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		if !reflect.DeepEqual(order, []string{"evaluate", "forward"}) {
			t.Errorf("order = %v, want [evaluate forward]", order)
		}
	})
}

func TestNopDefaultsAndProcessWithRecorder(t *testing.T) {
	batch := &Batch{
		SessionID: "default",
		Protocol:  ProtocolPRW2,
		Series: []SeriesRecord{
			{SampleCount: 2, HistogramCount: 0, ExemplarCount: 1},
			{SampleCount: 0, HistogramCount: 4, ExemplarCount: 3},
		},
	}

	p := &Pipeline{}
	got, err := p.Process(context.Background(), batch)
	if err != nil {
		t.Fatalf("Pipeline{}.Process() error = %v", err)
	}
	want := RecordResult{
		SamplesRecorded:    2,
		HistogramsRecorded: 4,
		ExemplarsRecorded:  4,
	}
	if got != want {
		t.Errorf("NopRecorder result = %+v, want %+v", got, want)
	}

	var order []string
	override := &fakeRecorder{order: &order, result: RecordResult{SamplesRecorded: 99}}
	gotOverride, err := p.ProcessWithRecorder(context.Background(), batch, override)
	if err != nil {
		t.Fatalf("ProcessWithRecorder() error = %v", err)
	}
	if gotOverride.SamplesRecorded != 99 || !override.gotFwd.Accepted {
		t.Errorf("override result=%+v fwd=%+v", gotOverride, override.gotFwd)
	}
}

func TestPipelineProcessSessionVerdictReleaseAndErrors(t *testing.T) {
	batch := &Batch{
		SessionID: "default",
		Protocol:  ProtocolPRW2,
		Series: []SeriesRecord{
			{
				Labels:      []LabelPair{{Name: "__name__", Value: "demo_total"}},
				SampleCount: 2,
			},
		},
	}

	t.Run("enforce false uses predict-only and nop forwarder", func(t *testing.T) {
		var order []string
		eval := &fakeEvaluator{order: &order}
		fwd := &fakeForwarder{order: &order, err: errors.New("must not run")}
		rec := &fakeRecorder{order: &order, result: RecordResult{SamplesRecorded: 2}}
		p := &Pipeline{Mode: ModeEnforce, Evaluator: eval, Forwarder: fwd, Recorder: rec}

		res, err := p.ProcessSession(context.Background(), batch, false, eval, rec)
		if err != nil {
			t.Fatalf("ProcessSession(enforce=false) error = %v", err)
		}
		if !reflect.DeepEqual(order, []string{"record"}) {
			t.Fatalf("order = %v, want [record]", order)
		}
		if !res.Forward.Accepted || res.Record.SamplesRecorded != 2 {
			t.Fatalf("res = %+v, want accepted with 2 samples", res)
		}
	})

	t.Run("forwarder releases verdicts before Stage 5 while preserving Input and Stats", func(t *testing.T) {
		var order []string
		released := 0
		evalFn := evalFunc(func(_ context.Context, mode EvalMode, b *Batch) (EvaluatedBatch, error) {
			order = append(order, "evaluate")
			if mode != ModeEnforce {
				t.Errorf("mode = %v, want ModeEnforce", mode)
			}
			eb := EvaluatedBatch{
				Input:    b,
				Verdicts: []SeriesVerdict{{Mutated: true, OutLabels: []LabelPair{{Name: "__name__", Value: "x"}}}},
				Stats:    EvalStats{InputSeries: 1, MutatedSeries: 1},
			}
			eb.SetVerdictReleaser(func() { released++ })
			return eb, nil
		})
		fwd := &fakeForwarder{order: &order, releaseBefore: true, result: ForwardResult{Accepted: true, Outcome: "ok"}}
		rec := &fakeRecorder{order: &order, result: RecordResult{SamplesRecorded: 2}}
		p := &Pipeline{Forwarder: fwd, Recorder: rec}

		res, err := p.ProcessSession(context.Background(), batch, true, evalFn, rec)
		if err != nil {
			t.Fatalf("ProcessSession(enforce=true) error = %v", err)
		}
		if released != 1 {
			t.Fatalf("verdict releaser called %d times, want 1", released)
		}
		if rec.gotEval.Verdicts != nil {
			t.Fatalf("Stage 5 saw non-nil Verdicts = %+v, want nil after Stage 4 ReleaseVerdicts", rec.gotEval.Verdicts)
		}
		if rec.gotEval.Input != batch || rec.gotEval.Stats.MutatedSeries != 1 {
			t.Fatalf("Stage 5 lost Input or Stats: %+v", rec.gotEval)
		}
		if res.EvalStats.MutatedSeries != 1 || res.Forward.Outcome != "ok" {
			t.Fatalf("res = %+v", res)
		}
	})

	t.Run("ErrEnforceLimitExceeded maps to non-retryable 413 and still records pre-rule ingress", func(t *testing.T) {
		var order []string
		eval := &fakeEvaluator{order: &order, err: ErrEnforceLimitExceeded}
		fwd := &fakeForwarder{order: &order}
		rec := &fakeRecorder{order: &order, result: RecordResult{SamplesRecorded: 2}}
		p := &Pipeline{Forwarder: fwd}

		res, err := p.ProcessSession(context.Background(), batch, true, eval, rec)
		if err != nil {
			t.Fatalf("ProcessSession error = %v", err)
		}
		if !reflect.DeepEqual(order, []string{"evaluate", "record"}) {
			t.Fatalf("order = %v, want [evaluate record]", order)
		}
		if res.Forward.Accepted || res.Forward.Retryable || res.Forward.StatusCode != 413 || res.Forward.Outcome != "downstream_4xx" || !res.Forward.HasWrittenCounts {
			t.Fatalf("Forward = %+v, want non-retryable 413 downstream_4xx", res.Forward)
		}
		if rec.gotFwd != res.Forward {
			t.Fatalf("Stage 5 gotFwd = %+v, want %+v", rec.gotFwd, res.Forward)
		}
	})

	t.Run("ErrVerdictPoolExhausted maps to retryable 429 and skips Stage 5", func(t *testing.T) {
		var order []string
		eval := &fakeEvaluator{order: &order, err: ErrVerdictPoolExhausted}
		fwd := &fakeForwarder{order: &order}
		rec := &fakeRecorder{order: &order}
		p := &Pipeline{Forwarder: fwd}

		res, err := p.ProcessSession(context.Background(), batch, true, eval, rec)
		if err != nil {
			t.Fatalf("ProcessSession error = %v", err)
		}
		if !reflect.DeepEqual(order, []string{"evaluate"}) {
			t.Fatalf("order = %v, want [evaluate]", order)
		}
		if res.Forward.Accepted || !res.Forward.Retryable || res.Forward.StatusCode != 429 || res.Forward.RetryAfter != time.Second || res.Forward.Outcome != "saturated" {
			t.Fatalf("Forward = %+v, want retryable 429 saturated", res.Forward)
		}
	})

	t.Run("parent cancellation skips Stage 5 cleanly with nil error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var order []string
		released := 0
		evalFn := evalFunc(func(_ context.Context, _ EvalMode, b *Batch) (EvaluatedBatch, error) {
			order = append(order, "evaluate")
			eb := EvaluatedBatch{Input: b, Verdicts: []SeriesVerdict{{Dropped: true}}}
			eb.SetVerdictReleaser(func() { released++ })
			cancel()
			return eb, nil
		})
		fwd := &fakeForwarder{order: &order}
		rec := &fakeRecorder{order: &order}
		p := &Pipeline{Forwarder: fwd}

		res, err := p.ProcessSession(ctx, batch, true, evalFn, rec)
		if err != nil {
			t.Fatalf("ProcessSession canceled error = %v, want nil", err)
		}
		if !reflect.DeepEqual(order, []string{"evaluate"}) {
			t.Fatalf("order = %v, want [evaluate]", order)
		}
		if res.Forward.Outcome != "canceled" { //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
			t.Fatalf("Outcome = %q, want canceled", res.Forward.Outcome)
		}
		if released != 1 {
			t.Fatalf("verdict releaser called %d times, want 1", released)
		}
	})
}

type evalFunc func(ctx context.Context, mode EvalMode, batch *Batch) (EvaluatedBatch, error)

func (f evalFunc) Evaluate(ctx context.Context, mode EvalMode, batch *Batch) (EvaluatedBatch, error) {
	return f(ctx, mode, batch)
}
