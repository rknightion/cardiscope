// SPDX-License-Identifier: Apache-2.0

package relabeldiff_test

import (
	"cmp"
	"errors"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

type expSample struct {
	labels string
	tsMs   int64
}

func canonicalLabelsString(lbls []pipeline.LabelPair) string {
	var b strings.Builder
	for i, lp := range lbls {
		if i > 0 {
			b.WriteByte('\x00')
		}
		b.WriteString(lp.Name)
		b.WriteByte('=')
		b.WriteString(lp.Value)
	}
	return b.String()
}

func canonicalMetricString(m model.Metric) string {
	pairs := make([]pipeline.LabelPair, 0, len(m))
	for k, v := range m {
		if v == "" {
			continue
		}
		pairs = append(pairs, pipeline.LabelPair{Name: string(k), Value: string(v)})
	}
	slices.SortFunc(pairs, func(a, b pipeline.LabelPair) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return canonicalLabelsString(pairs)
}

func mapDTOType(t dto.MetricType) pipeline.MetricType {
	switch t {
	case dto.MetricType_COUNTER:
		return pipeline.MetricTypeCounter
	case dto.MetricType_GAUGE:
		return pipeline.MetricTypeGauge
	case dto.MetricType_HISTOGRAM:
		return pipeline.MetricTypeHistogram
	case dto.MetricType_GAUGE_HISTOGRAM:
		return pipeline.MetricTypeGaugeHistogram
	case dto.MetricType_SUMMARY:
		return pipeline.MetricTypeSummary
	default:
		return pipeline.MetricTypeUnknown
	}
}

func TestExpositionParityAgainstUpstreamExpfmt(t *testing.T) {
	receivedAt := time.Date(2026, 12, 3, 22, 0, 0, 0, time.UTC)
	defaultTs := model.TimeFromUnixNano(receivedAt.UnixNano())

	cases := []struct {
		name        string
		contentType string
		format      expfmt.Format
		payload     string
	}{
		{
			name:        "prometheus 0.0.4 counters, gauges, histogram, summary, specials, and ms timestamps",
			contentType: "text/plain; version=0.0.4; charset=utf-8",
			format:      expfmt.FmtText,
			payload: strings.Join([]string{
				`# HELP http_requests_total Total HTTP\nrequests with \\ slash`,
				`# TYPE http_requests_total counter`,
				`http_requests_total{method="GET",code="200"} 1027 1700000000123`,
				`http_requests_total{method="POST",code="500"} 3`,
				`# HELP mem_bytes Memory usage`,
				`# TYPE mem_bytes gauge`,
				`mem_bytes{role="worker",empty=""} 42.5 1700000001000`,
				`mem_bytes{role="nan"} NaN 1700000002000`,
				`mem_bytes{role="pos_inf"} +Inf 1700000003000`,
				`mem_bytes{role="neg_inf"} -Inf 1700000004000`,
				`# TYPE req_dur histogram`,
				`req_dur_bucket{le="0.1"} 5`,
				`req_dur_bucket{le="+Inf"} 10`,
				`req_dur_sum 1.25`,
				`req_dur_count 10`,
				`# TYPE rpc_lat summary`,
				`rpc_lat{quantile="0.5"} 0.2`,
				`rpc_lat{quantile="0.99"} 0.9`,
				`rpc_lat_sum 12.0`,
				`rpc_lat_count 30`,
			}, "\n") + "\n",
		},
		{
			name:        "prometheus 1.0.0 UTF-8 quoted metric and label names",
			contentType: "text/plain; version=1.0.0; escaping=allow-utf-8; charset=utf-8",
			format:      expfmt.FmtText_1_0_0.WithEscapingScheme(model.NoEscaping),
			payload: strings.Join([]string{
				`# TYPE "http.server.duration" gauge`,
				`# HELP "http.server.duration" Server \"latency\"\nseconds`,
				`# HELP "empty.help.metric"`,
				`{"http.server.duration", "k8s.pod/日本語"="api-1", "a/b"="c\"d"} 0.125 1700000005000`,
				`{"simple.utf8.metric"} 7`,
				`{env="prod", "empty.help.metric"} 9`,
			}, "\n") + "\n",
		},
		{
			name:        "openmetrics 1.0.0 with UNIT, exemplars, float seconds timestamps, and # EOF",
			contentType: "application/openmetrics-text; version=1.0.0; charset=utf-8",
			format:      expfmt.FmtOpenMetrics_1_0_0,
			payload: strings.Join([]string{
				`# TYPE app_events counter`,
				`# HELP app_events Processed events`,
				`# UNIT app_events events`,
				`app_events_total{env="prod"} 99 1700000000.250 # {trace_id="t1"} 1.0 1700000000.250`,
				`app_events_total{env="dev"} 12 1700000001`,
				`# TYPE temp_celsius gauge`,
				`# UNIT temp_celsius celsius`,
				`temp_celsius{sensor="a"} NaN`,
				`temp_celsius{sensor="b"} +Inf`,
				`temp_celsius{sensor="c"} -Inf`,
				`# EOF`,
			}, "\n") + "\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			batch, err := ingest.ParseExposition([]byte(tc.payload), tc.contentType, receivedAt)
			if err != nil {
				t.Fatalf("ParseExposition failed: %v", err)
			}

			dec := expfmt.NewDecoder(strings.NewReader(tc.payload), tc.format)
			var fams []*dto.MetricFamily
			for {
				var mf dto.MetricFamily
				err := dec.Decode(&mf)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("upstream expfmt Decode failed: %v", err)
				}
				fams = append(fams, &mf)
			}

			vec, err := expfmt.ExtractSamples(&expfmt.DecodeOptions{Timestamp: defaultTs}, fams...)
			if err != nil {
				t.Fatalf("upstream expfmt ExtractSamples failed: %v", err)
			}

			gotSamples := make([]expSample, 0, len(batch.Series))
			for _, s := range batch.Series {
				gotSamples = append(gotSamples, expSample{
					labels: canonicalLabelsString(s.Labels),
					tsMs:   s.MinTimestampMs,
				})
			}
			wantSamples := make([]expSample, 0, len(vec))
			for _, s := range vec {
				wantSamples = append(wantSamples, expSample{
					labels: canonicalMetricString(s.Metric),
					tsMs:   int64(s.Timestamp),
				})
			}

			sortSamples := func(xs []expSample) {
				sort.Slice(xs, func(i, j int) bool {
					if xs[i].labels != xs[j].labels {
						return xs[i].labels < xs[j].labels
					}
					return xs[i].tsMs < xs[j].tsMs
				})
			}
			sortSamples(gotSamples)
			sortSamples(wantSamples)

			if !slices.Equal(gotSamples, wantSamples) {
				t.Fatalf("samples mismatch against upstream expfmt:\ngot:  %+v\nwant: %+v", gotSamples, wantSamples)
			}

			gotMeta := map[string]pipeline.MetricMetadata{}
			for _, m := range batch.Metadata {
				gotMeta[m.FamilyName] = m
			}
			for _, mf := range fams {
				if mf.GetType() == dto.MetricType_UNTYPED && mf.GetHelp() == "" && mf.GetUnit() == "" {
					continue
				}
				name := mf.GetName()
				gm, ok := gotMeta[name]
				if !ok && tc.format == expfmt.FmtOpenMetrics_1_0_0 && mf.GetType() == dto.MetricType_COUNTER {
					gm, ok = gotMeta[strings.TrimSuffix(name, "_total")]
				}
				if !ok {
					t.Fatalf("missing metadata for family %q", name)
				}
				if gm.Type != mapDTOType(mf.GetType()) {
					t.Fatalf("metadata %q type = %v, want %v", name, gm.Type, mapDTOType(mf.GetType()))
				}
				if gm.Help != mf.GetHelp() {
					t.Fatalf("metadata %q help = %q, want %q", name, gm.Help, mf.GetHelp())
				}
				if gm.Unit != mf.GetUnit() {
					t.Fatalf("metadata %q unit = %q, want %q", name, gm.Unit, mf.GetUnit())
				}
			}
		})
	}
}

func TestExpositionOpenMetricsExemplarsAndProm004Parity(t *testing.T) {
	receivedAt := time.Date(2026, 12, 3, 22, 0, 0, 0, time.UTC)

	t.Run("openmetrics 1.0.0 exemplars match upstream expfmt", func(t *testing.T) {
		payload := strings.Join([]string{
			`# TYPE app_events counter`,
			`# HELP app_events Processed events`,
			`# UNIT app_events events`,
			`app_events_total{env="prod"} 99 1700000000.250 # {trace_id="t1",span_id="s1"} 1.5 1700000000.500`,
			`app_events_total{env="dev"} 12 # {trace_id="t2"} 2.25`,
			`# TYPE req_dur histogram`,
			`req_dur_bucket{le="0.5"} 3 # {trace_id="h1"} 0.25 1700000001.125`,
			`req_dur_bucket{le="+Inf"} 5`,
			`req_dur_sum 1.75`,
			`req_dur_count 5`,
			`# EOF`,
		}, "\n") + "\n"

		// Upstream expfmt parse.
		dec := expfmt.NewDecoder(strings.NewReader(payload), expfmt.FmtOpenMetrics_1_0_0)
		var fams []*dto.MetricFamily
		for {
			var mf dto.MetricFamily
			err := dec.Decode(&mf)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("upstream expfmt Decode: %v", err)
			}
			fams = append(fams, &mf)
		}

		type wantEx struct {
			labels []pipeline.LabelPair
			val    float64
			tsMs   int64
		}
		var wantExemplars []wantEx
		extractDTOEx := func(ex *dto.Exemplar) {
			if ex == nil {
				return
			}
			pairs := make([]pipeline.LabelPair, 0, len(ex.GetLabel()))
			for _, lp := range ex.GetLabel() {
				pairs = append(pairs, pipeline.LabelPair{Name: lp.GetName(), Value: lp.GetValue()})
			}
			slices.SortFunc(pairs, func(a, b pipeline.LabelPair) int {
				return cmp.Compare(a.Name, b.Name)
			})
			tsMs := receivedAt.UnixMilli()
			if ex.Timestamp != nil {
				tsMs = ex.Timestamp.AsTime().UnixMilli()
			}
			wantExemplars = append(wantExemplars, wantEx{
				labels: pairs,
				val:    ex.GetValue(),
				tsMs:   tsMs,
			})
		}
		for _, mf := range fams {
			for _, m := range mf.GetMetric() {
				if m.Counter != nil {
					extractDTOEx(m.Counter.Exemplar)
				}
				if m.Histogram != nil {
					for _, b := range m.Histogram.Bucket {
						extractDTOEx(b.Exemplar)
					}
				}
			}
		}

		batch, estBytes, err := ingest.ParseExpositionWithOptions(
			[]byte(payload),
			"application/openmetrics-text; version=1.0.0; charset=utf-8",
			receivedAt,
			ingest.DecodeOptions{RetainSamples: true},
		)
		if err != nil {
			t.Fatalf("ParseExpositionWithOptions: %v", err)
		}
		if estBytes <= 0 {
			t.Fatalf("estBytes = %d, want > 0", estBytes)
		}
		if len(batch.Exemplars) != len(wantExemplars) {
			t.Fatalf("got %d exemplars, want %d", len(batch.Exemplars), len(wantExemplars))
		}
		for i, want := range wantExemplars {
			got := batch.Exemplars[i]
			if got.TimestampMs != want.tsMs {
				t.Fatalf("exemplar[%d].TimestampMs = %d, want %d", i, got.TimestampMs, want.tsMs)
			}
			if math.Float64bits(got.Value) != math.Float64bits(want.val) {
				t.Fatalf("exemplar[%d].Value = %v, want %v", i, got.Value, want.val)
			}
			gotLabels := batch.ExemplarLabels[got.LabelsOff : got.LabelsOff+got.LabelsLen]
			if !slices.Equal(gotLabels, want.labels) {
				t.Fatalf("exemplar[%d].Labels = %+v, want %+v", i, gotLabels, want.labels)
			}
		}

		// Verify RetainSamples=false allocates nil payload slices while keeping ExemplarCount accurate.
		batchNoRetain, _, err := ingest.ParseExpositionWithOptions(
			[]byte(payload),
			"application/openmetrics-text; version=1.0.0; charset=utf-8",
			receivedAt,
			ingest.DecodeOptions{RetainSamples: false},
		)
		if err != nil {
			t.Fatalf("ParseExpositionWithOptions(RetainSamples=false): %v", err)
		}
		if batchNoRetain.FloatSamples != nil || batchNoRetain.Exemplars != nil || batchNoRetain.ExemplarLabels != nil {
			t.Fatalf("expected nil payload slices when RetainSamples=false")
		}
		var exCount uint32
		for _, s := range batchNoRetain.Series {
			exCount += s.ExemplarCount
		}
		if int(exCount) != len(wantExemplars) {
			t.Fatalf("total ExemplarCount = %d, want %d", exCount, len(wantExemplars))
		}
	})

	t.Run("prometheus 0.0.4 trailing # rejected by both upstream expfmt and cardiscope", func(t *testing.T) {
		payloads := []string{
			"http_requests_total{method=\"GET\"} 42 1700000000000 # {trace_id=\"t1\"} 1.0\n",
			"http_requests_total{method=\"GET\"} 42 # {trace_id=\"t1\"} 1.0\n",
			"http_requests_total 42 # trailing comment\n",
		}
		for _, p := range payloads {
			dec := expfmt.NewDecoder(strings.NewReader(p), expfmt.FmtText)
			var upErr error
			for {
				var mf dto.MetricFamily
				err := dec.Decode(&mf)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					upErr = err
					break
				}
			}
			if upErr == nil {
				t.Fatalf("expected upstream expfmt FmtText to reject %q", p)
			}
			if _, _, err := ingest.ParseExpositionWithOptions([]byte(p), "text/plain; version=0.0.4; charset=utf-8", receivedAt, ingest.DecodeOptions{RetainSamples: true}); err == nil {
				t.Fatalf("expected ParseExpositionWithOptions to reject Prometheus 0.0.4 trailing # in %q", p)
			}
		}
	})
}
