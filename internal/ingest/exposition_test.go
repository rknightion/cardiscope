// SPDX-License-Identifier: Apache-2.0

package ingest_test

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

func TestParseExpositionPrometheusAndOpenMetrics(t *testing.T) {
	receivedAt := time.Date(2026, 12, 3, 21, 30, 0, 123_000_000, time.UTC)

	t.Run("prometheus 0.0.4 with UTF-8 quoted names, escapes, float specials, and ms/decimal timestamps", func(t *testing.T) {
		payload := strings.Join([]string{
			`# HELP http_requests_total Total "HTTP" requests\nwith newline and \\ backslash`,
			`# TYPE http_requests_total counter`,
			`http_requests_total{method="GET",path="/api\"v1\"\nline\\end"} 42 1700000000123`,
			`http_requests_total{method="POST",empty=""} NaN`,
			`{"http.server.duration", "k8s.pod/日本語"="api-1", env="prod"} +Inf 1700000001.5`,
			`gauge_neg{env="dev"} -Inf`,
		}, "\n")

		batch, err := ingest.ParseExposition([]byte(payload), "text/plain; version=0.0.4; charset=utf-8", receivedAt)
		if err != nil {
			t.Fatalf("ParseExposition failed: %v", err)
		}
		if batch.Protocol != pipeline.ProtocolExposition {
			t.Fatalf("protocol = %v, want ProtocolExposition", batch.Protocol)
		}
		if !batch.ReceivedAt.Equal(receivedAt) {
			t.Fatalf("receivedAt = %v, want %v", batch.ReceivedAt, receivedAt)
		}
		if len(batch.Metadata) != 1 {
			t.Fatalf("metadata count = %d, want 1", len(batch.Metadata))
		}
		meta := batch.Metadata[0]
		if meta.FamilyName != "http_requests_total" || meta.Type != pipeline.MetricTypeCounter {
			t.Fatalf("unexpected metadata: %+v", meta)
		}
		wantHelp := "Total \"HTTP\" requests\nwith newline and \\ backslash"
		if meta.Help != wantHelp {
			t.Fatalf("help = %q, want %q", meta.Help, wantHelp)
		}

		if len(batch.Series) != 4 {
			t.Fatalf("series count = %d, want 4", len(batch.Series))
		}

		s0 := batch.Series[0]
		wantL0 := []pipeline.LabelPair{
			{Name: "__name__", Value: "http_requests_total"},
			{Name: "method", Value: "GET"},
			{Name: "path", Value: "/api\"v1\"\nline\\end"},
		}
		if !slices.Equal(s0.Labels, wantL0) {
			t.Fatalf("s0 labels = %+v, want %+v", s0.Labels, wantL0)
		}
		if !s0.HasTimestamp || s0.MinTimestampMs != 1700000000123 || s0.MaxTimestampMs != 1700000000123 {
			t.Fatalf("s0 timestamps = min:%d max:%d has:%v", s0.MinTimestampMs, s0.MaxTimestampMs, s0.HasTimestamp)
		}
		if !s0.HasNonStale || s0.LastIsStale || s0.SampleCount != 1 {
			t.Fatalf("s0 sample state = %+v", s0)
		}

		// Empty label value omitted; omitted timestamp defaults to receivedAt.UnixMilli().
		s1 := batch.Series[1]
		wantL1 := []pipeline.LabelPair{
			{Name: "__name__", Value: "http_requests_total"},
			{Name: "method", Value: "POST"},
		}
		if !slices.Equal(s1.Labels, wantL1) {
			t.Fatalf("s1 labels = %+v, want %+v", s1.Labels, wantL1)
		}
		if s1.MinTimestampMs != receivedAt.UnixMilli() {
			t.Fatalf("s1 default ts = %d, want %d", s1.MinTimestampMs, receivedAt.UnixMilli())
		}

		// Quoted metric & label names, sorted labels, decimal seconds timestamp.
		s2 := batch.Series[2]
		wantL2 := []pipeline.LabelPair{
			{Name: "__name__", Value: "http.server.duration"},
			{Name: "env", Value: "prod"},
			{Name: "k8s.pod/日本語", Value: "api-1"},
		}
		if !slices.Equal(s2.Labels, wantL2) {
			t.Fatalf("s2 labels = %+v, want %+v", s2.Labels, wantL2)
		}
		if s2.MinTimestampMs != 1700000001500 {
			t.Fatalf("s2 decimal ts = %d, want 1700000001500", s2.MinTimestampMs)
		}
	})

	t.Run("openmetrics 1.0.0 with UNIT, exemplars, float seconds timestamps, and # EOF", func(t *testing.T) {
		payload := strings.Join([]string{
			"# TYPE rpc_duration summary",
			"# HELP rpc_duration RPC latency",
			"# UNIT rpc_duration seconds",
			`rpc_duration_sum{service="auth"} 12.5 1700000000.250 # {trace_id="abc123"} 0.42 1700000000.250`,
			`rpc_duration_count{service="auth"} 3 1700000001`,
			`# TYPE build_info info`,
			`build_info{version="1.0"} 1`,
			`# TYPE feature_flag stateset`,
			`feature_flag{flag="dark_mode"} 1`,
			`# EOF`,
			``,
		}, "\n")

		batch, err := ingest.ParseExposition([]byte(payload), "application/openmetrics-text; version=1.0.0; charset=utf-8", receivedAt)
		if err != nil {
			t.Fatalf("ParseExposition OpenMetrics failed: %v", err)
		}
		if len(batch.Metadata) != 3 {
			t.Fatalf("metadata count = %d, want 3", len(batch.Metadata))
		}
		if batch.Metadata[0].Type != pipeline.MetricTypeSummary || batch.Metadata[0].Unit != "seconds" || batch.Metadata[0].Help != "RPC latency" {
			t.Fatalf("meta[0] = %+v", batch.Metadata[0])
		}
		if batch.Metadata[1].Type != pipeline.MetricTypeInfo || batch.Metadata[2].Type != pipeline.MetricTypeStateset {
			t.Fatalf("unexpected info/stateset metadata: %+v", batch.Metadata)
		}
		if len(batch.Series) != 4 {
			t.Fatalf("series count = %d, want 4", len(batch.Series))
		}
		if batch.Series[0].MinTimestampMs != 1700000000250 {
			t.Fatalf("s0 ts = %d, want 1700000000250", batch.Series[0].MinTimestampMs)
		}
		if batch.Series[1].MinTimestampMs != 1700000001000 {
			t.Fatalf("s1 ts = %d, want 1700000001000", batch.Series[1].MinTimestampMs)
		}
	})

	t.Run("help and unit UTF-8 safe byte truncation", func(t *testing.T) {
		longHelp := strings.Repeat("é", 600) // 1200 bytes > 1024
		longUnit := strings.Repeat("é", 80)  // 160 bytes > 128
		payload := fmt.Sprintf("# HELP m %s\n# UNIT m %s\nm 1\n", longHelp, longUnit)

		batch, err := ingest.ParseExposition([]byte(payload), "application/openmetrics-text", receivedAt)
		if err != nil {
			t.Fatalf("ParseExposition truncation failed: %v", err)
		}
		if len(batch.Metadata) != 1 {
			t.Fatalf("metadata count = %d, want 1", len(batch.Metadata))
		}
		m := batch.Metadata[0]
		if len(m.Help) > config.MaxHelpBytes || !utf8.ValidString(m.Help) {
			t.Fatalf("invalid truncated Help len=%d valid=%v", len(m.Help), utf8.ValidString(m.Help))
		}
		if len(m.Unit) > config.MaxUnitBytes || !utf8.ValidString(m.Unit) {
			t.Fatalf("invalid truncated Unit len=%d valid=%v", len(m.Unit), utf8.ValidString(m.Unit))
		}
	})

	t.Run("empty HELP/UNIT and braced metric name in any label position", func(t *testing.T) {
		payload := strings.Join([]string{
			"# HELP empty_help_metric ",
			"# UNIT empty_help_metric",
			"# TYPE empty_help_metric gauge",
			"empty_help_metric 1",
			`{env="prod", "http.requests", zone="a"} 42`,
		}, "\n")
		batch, err := ingest.ParseExposition([]byte(payload), "application/openmetrics-text", receivedAt)
		if err != nil {
			t.Fatalf("ParseExposition failed: %v", err)
		}
		if len(batch.Metadata) != 1 || batch.Metadata[0].Help != "" || batch.Metadata[0].Unit != "" || batch.Metadata[0].Type != pipeline.MetricTypeGauge {
			t.Fatalf("unexpected metadata: %+v", batch.Metadata)
		}
		if len(batch.Series) != 2 {
			t.Fatalf("series count = %d, want 2", len(batch.Series))
		}
		wantL := []pipeline.LabelPair{
			{Name: "__name__", Value: "http.requests"},
			{Name: "env", Value: "prod"},
			{Name: "zone", Value: "a"},
		}
		if !slices.Equal(batch.Series[1].Labels, wantL) {
			t.Fatalf("braced mid-position labels = %+v, want %+v", batch.Series[1].Labels, wantL)
		}
	})
}

func TestParseExpositionValidationAndBounds(t *testing.T) {
	receivedAt := time.Date(2026, 12, 3, 21, 30, 0, 0, time.UTC)

	t.Run("content-free structured errors on malformed lines", func(t *testing.T) {
		secretSentinel := "super-secret-label-value-do-not-echo"
		cases := []struct {
			name    string
			payload string
			line    int
		}{
			{
				name:    "duplicate label",
				payload: fmt.Sprintf("m{a=%q,a=\"other\"} 1\n", secretSentinel),
				line:    1,
			},
			{
				name:    "invalid float value",
				payload: fmt.Sprintf("\nm{a=%q} not_a_float\n", secretSentinel),
				line:    2,
			},
			{
				name:    "underscore in numeric literal rejected",
				payload: fmt.Sprintf("m{a=%q} 1_000\n", secretSentinel),
				line:    1,
			},
			{
				name:    "invalid escape",
				payload: "m{a=\"bad\\x\"} 1\n",
				line:    1,
			},
			{
				name:    "missing value",
				payload: fmt.Sprintf("m{a=%q}\n", secretSentinel),
				line:    1,
			},
			{
				name:    "content after # EOF",
				payload: "m 1\n# EOF\nm2 2\n",
				line:    3,
			},
			{
				name:    "empty braces",
				payload: "{} 1\n",
				line:    1,
			},
			{
				name:    "signed hex float timestamp rejected",
				payload: "m 1 +0x1p10\n",
				line:    1,
			},
			{
				name:    "float timestamp overflow rejected",
				payload: "m 1 1e308\n",
				line:    1,
			},
			{
				name:    "int64 scaled timestamp overflow rejected",
				payload: "m 1 1e20\n",
				line:    1,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := ingest.ParseExposition([]byte(tc.payload), "text/plain", receivedAt)
				if err == nil {
					t.Fatal("expected parse error, got nil")
				}
				var parseErr *ingest.ExpositionParseError
				if !errors.As(err, &parseErr) {
					t.Fatalf("expected *ExpositionParseError, got %T: %v", err, err)
				}
				if parseErr.Line != tc.line {
					t.Fatalf("line = %d, want %d (err=%v)", parseErr.Line, tc.line, err)
				}
				if parseErr.Class == "" {
					t.Fatal("expected non-empty error Class")
				}
				if strings.Contains(err.Error(), secretSentinel) {
					t.Fatalf("parse error leaked raw label value: %q", err.Error())
				}
			})
		}
	})

	t.Run("unsupported content type", func(t *testing.T) {
		_, err := ingest.ParseExposition([]byte("m 1\n"), "application/json", receivedAt)
		if !errors.Is(err, ingest.ErrUnsupportedMediaType) {
			t.Fatalf("expected ErrUnsupportedMediaType, got %v", err)
		}
	})

	t.Run("invalid UTF-8 rejected", func(t *testing.T) {
		_, err := ingest.ParseExposition([]byte("m{a=\"\xff\"} 1\n"), "text/plain", receivedAt)
		if err == nil {
			t.Fatal("expected UTF-8 error")
		}
	})

	t.Run("per-series and batch caps enforced", func(t *testing.T) {
		// > MaxLabelsPerSeries (128): metric name + 128 labels = 129 labels.
		var lbls []string
		for i := 0; i < config.MaxLabelsPerSeries; i++ {
			lbls = append(lbls, fmt.Sprintf(`l%03d="v"`, i))
		}
		tooManyLabels := fmt.Sprintf("m{%s} 1\n", strings.Join(lbls, ","))
		if _, err := ingest.ParseExposition([]byte(tooManyLabels), "text/plain", receivedAt); err == nil {
			t.Fatal("expected MaxLabelsPerSeries error")
		}

		// > MaxLabelNameBytes (1 KiB).
		longName := strings.Repeat("a", config.MaxLabelNameBytes+1)
		if _, err := ingest.ParseExposition([]byte(fmt.Sprintf(`m{"%s"="v"} 1`, longName)), "text/plain", receivedAt); err == nil {
			t.Fatal("expected MaxLabelNameBytes error")
		}

		// > MaxLabelValueBytes (4 KiB).
		longVal := strings.Repeat("v", config.MaxLabelValueBytes+1)
		if _, err := ingest.ParseExposition([]byte(fmt.Sprintf(`m{a="%s"} 1`, longVal)), "text/plain", receivedAt); err == nil {
			t.Fatal("expected MaxLabelValueBytes error")
		}

		// > MaxTimeSeriesPerRequest (20,000).
		var sb strings.Builder
		for i := 0; i <= config.MaxTimeSeriesPerRequest; i++ {
			sb.WriteString("m 1\n")
		}
		if _, err := ingest.ParseExposition([]byte(sb.String()), "text/plain", receivedAt); err == nil {
			t.Fatal("expected MaxTimeSeriesPerRequest error")
		}

		// > MaxLabelPairsPerRequest (320,000): 10,000 series x 33 labels = 330,000 pairs.
		var lpList []string
		for i := 0; i < 32; i++ {
			lpList = append(lpList, fmt.Sprintf(`l%02d="v"`, i))
		}
		line := fmt.Sprintf("m{%s} 1\n", strings.Join(lpList, ","))
		sb.Reset()
		for i := 0; i < 10_000; i++ {
			sb.WriteString(line)
		}
		if _, err := ingest.ParseExposition([]byte(sb.String()), "text/plain", receivedAt); err == nil {
			t.Fatal("expected MaxLabelPairsPerRequest error")
		}

		// > MaxMetadataPerRequest (20,000).
		sb.Reset()
		for i := 0; i <= config.MaxMetadataPerRequest; i++ {
			fmt.Fprintf(&sb, "# TYPE m_%d counter\n", i)
		}
		if _, err := ingest.ParseExposition([]byte(sb.String()), "text/plain", receivedAt); err == nil {
			t.Fatal("expected MaxMetadataPerRequest error")
		}
	})
}

func TestParseExpositionWithOptionsExemplarsAndBudget(t *testing.T) {
	receivedAt := time.Date(2026, 12, 3, 21, 30, 0, 123_000_000, time.UTC)

	t.Run("openmetrics exemplars retained with RetainSamples=true and skipped with RetainSamples=false", func(t *testing.T) {
		payload := strings.Join([]string{
			`# TYPE http_req counter`,
			`http_req_total{env="prod"} 10 1700000000.250 # {"span.id/日本語"="s\"1",trace_id="t1"} 0.5 1700000000.750`,
			`http_req_total{env="dev"} 2 # {trace_id="t2"} 1.25`,
			`http_req_total{env="stage"} 3 # {} 0.1`,
			`# EOF`,
		}, "\n") + "\n"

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
		if len(batch.Series) != 3 || len(batch.FloatSamples) != 3 || len(batch.Exemplars) != 3 {
			t.Fatalf("counts: series=%d samples=%d exemplars=%d, want 3/3/3",
				len(batch.Series), len(batch.FloatSamples), len(batch.Exemplars))
		}
		if batch.FloatSamples[0].Value != 10 || batch.FloatSamples[0].TimestampMs != 1700000000250 {
			t.Fatalf("sample[0] = %+v", batch.FloatSamples[0])
		}

		// Exemplar 0: UTF-8 quoted label name + escaped value + explicit timestamp.
		ex0 := batch.Exemplars[0]
		if ex0.TimestampMs != 1700000000750 || ex0.Value != 0.5 {
			t.Fatalf("ex0 = %+v", ex0)
		}
		wantL0 := []pipeline.LabelPair{
			{Name: "span.id/日本語", Value: "s\"1"},
			{Name: "trace_id", Value: "t1"},
		}
		gotL0 := batch.ExemplarLabels[ex0.LabelsOff : ex0.LabelsOff+ex0.LabelsLen]
		if !slices.Equal(gotL0, wantL0) {
			t.Fatalf("ex0 labels = %+v, want %+v", gotL0, wantL0)
		}

		// Exemplar 1: omitted timestamp defaults to receivedAt.UnixMilli().
		ex1 := batch.Exemplars[1]
		if ex1.TimestampMs != receivedAt.UnixMilli() || ex1.Value != 1.25 {
			t.Fatalf("ex1 = %+v, want ts=%d val=1.25", ex1, receivedAt.UnixMilli())
		}

		// Exemplar 2: empty label set {}.
		ex2 := batch.Exemplars[2]
		if ex2.LabelsLen != 0 || ex2.Value != 0.1 || ex2.TimestampMs != receivedAt.UnixMilli() {
			t.Fatalf("ex2 = %+v", ex2)
		}

		// RetainSamples=false allocates nil payload slices while incrementing ExemplarCount.
		bNo, estNo, err := ingest.ParseExpositionWithOptions(
			[]byte(payload),
			"application/openmetrics-text; version=1.0.0",
			receivedAt,
			ingest.DecodeOptions{RetainSamples: false},
		)
		if err != nil {
			t.Fatalf("RetainSamples=false err: %v", err)
		}
		if estNo <= 0 || estNo >= estBytes {
			t.Fatalf("expected 0 < estNo (%d) < estBytes (%d)", estNo, estBytes)
		}
		if bNo.FloatSamples != nil || bNo.Exemplars != nil || bNo.ExemplarLabels != nil {
			t.Fatalf("expected nil payload slices when RetainSamples=false")
		}
		for i, s := range bNo.Series {
			if s.ExemplarCount != 1 || s.ExemplarsLen != 0 || s.SamplesLen != 0 {
				t.Fatalf("series[%d] = %+v", i, s)
			}
		}
	})

	t.Run("prometheus 0.0.4 rejects trailing # exemplars and comments", func(t *testing.T) {
		cases := []string{
			`m 1 # {trace_id="t1"} 1.0`,
			`m 1 1700000000000 # {trace_id="t1"} 1.0`,
			`m 1 # comment`,
			`m 1#{trace_id="t1"} 1.0`,
		}
		for _, payload := range cases {
			_, _, err := ingest.ParseExpositionWithOptions([]byte(payload), "text/plain; version=0.0.4", receivedAt, ingest.DecodeOptions{RetainSamples: true})
			if err == nil {
				t.Fatalf("expected 0.0.4 parse error for %q", payload)
			}
			var parseErr *ingest.ExpositionParseError
			if !errors.As(err, &parseErr) || parseErr.Class != "exemplar_unsupported" {
				t.Fatalf("for %q got err=%v, want ExpositionParseError(exemplar_unsupported)", payload, err)
			}
		}
	})

	t.Run("openmetrics malformed and oversized exemplars rejected without leaking values", func(t *testing.T) {
		const secret = "sensitive-exemplar-value-never-echo"
		var tooManyLabels []string
		for i := range config.MaxExemplarLabels + 1 {
			tooManyLabels = append(tooManyLabels, fmt.Sprintf(`k%02d="v"`, i))
		}
		cases := []struct {
			name    string
			payload string
			class   string
		}{
			{"missing whitespace before hash", `m 1#{a="b"} 1.0`, "invalid_exemplar"},
			{"missing braces", `m 1 # 1.0`, "invalid_exemplar"},
			{"missing value", fmt.Sprintf(`m 1 # {a=%q}`, secret), "invalid_exemplar"},
			{"NaN exemplar value", fmt.Sprintf(`m 1 # {a=%q} NaN`, secret), "invalid_exemplar"},
			{"Inf exemplar value", fmt.Sprintf(`m 1 # {a=%q} +Inf`, secret), "invalid_exemplar"},
			{"trailing token after ts", `m 1 # {a="b"} 1.0 1700000000 extra`, "trailing_tokens"},
			{"duplicate exemplar label", fmt.Sprintf(`m 1 # {a=%q,a="2"} 1.0`, secret), "duplicate_exemplar_label"},
			{"reserved __name__", `m 1 # {__name__="x"} 1.0`, "reserved_label_name"},
			{"empty label value", `m 1 # {a=""} 1.0`, "invalid_exemplar_label"},
			{"too many exemplar labels", fmt.Sprintf(`m 1 # {%s} 1.0`, strings.Join(tooManyLabels, ",")), "exemplar_label_limit_exceeded"},
			{"exemplar bytes > 512", fmt.Sprintf(`m 1 # {a=%q} 1.0`, strings.Repeat("x", config.MaxExemplarLabelBytes+1)), "exemplar_label_bytes_exceeded"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, _, err := ingest.ParseExpositionWithOptions([]byte(tc.payload), "application/openmetrics-text", receivedAt, ingest.DecodeOptions{RetainSamples: false})
				if err == nil {
					t.Fatalf("expected error for %s", tc.name)
				}
				var parseErr *ingest.ExpositionParseError
				if !errors.As(err, &parseErr) {
					t.Fatalf("got %T (%v), want *ExpositionParseError", err, err)
				}
				if parseErr.Class != tc.class {
					t.Fatalf("class = %q, want %q", parseErr.Class, tc.class)
				}
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("error leaked secret exemplar value: %q", err.Error())
				}
			})
		}
	})

	t.Run("MaxBatchBytes and ReserveExtra errors propagate directly", func(t *testing.T) {
		payload := []byte("m{a=\"1\"} 42\n")
		if _, _, err := ingest.ParseExpositionWithOptions(payload, "text/plain", receivedAt, ingest.DecodeOptions{
			RetainSamples: true,
			MaxBatchBytes: 64,
		}); !errors.Is(err, ingest.ErrBatchTooLarge) {
			t.Fatalf("MaxBatchBytes err = %v, want ErrBatchTooLarge", err)
		}

		// len(payload) is 12 B, EstBatchBytes is > 150 B, so ReserveExtra MUST fire.
		var calledDelta int64
		_, _, err := ingest.ParseExpositionWithOptions(payload, "text/plain", receivedAt, ingest.DecodeOptions{
			RetainSamples: true,
			ReserveExtra: func(delta int64) error {
				calledDelta = delta
				return limit.ErrPoolExhausted
			},
		})
		if !errors.Is(err, limit.ErrPoolExhausted) {
			t.Fatalf("ReserveExtra err = %v, want limit.ErrPoolExhausted", err)
		}
		if calledDelta <= 0 {
			t.Fatalf("ReserveExtra delta = %d, want > 0", calledDelta)
		}

		// Retained slice backing capacity: 3 lines ("m 1\nm 2\nm 3\n") charge 507 B
		// during parsing (3 * (104 + 32 + 9 + 24)), while 4-slot Series (1*104 B) +
		// FloatSamples (1*24 B) retain an extra 128 B (635 B total > 550 B). Both
		// MaxBatchBytes and ReserveExtra must enforce this final backing-capacity charge.
		threeLines := []byte("m 1\nm 2\nm 3\n")
		if _, _, err := ingest.ParseExpositionWithOptions(threeLines, "text/plain", receivedAt, ingest.DecodeOptions{
			RetainSamples: true,
			MaxBatchBytes: 550,
		}); !errors.Is(err, ingest.ErrBatchTooLarge) {
			t.Fatalf("exposition backing-cap MaxBatchBytes=550 err = %v, want ErrBatchTooLarge", err)
		}

		reserved := int64(len(threeLines))
		if _, _, err := ingest.ParseExpositionWithOptions(threeLines, "text/plain", receivedAt, ingest.DecodeOptions{
			RetainSamples: true,
			ReserveExtra: func(delta int64) error {
				// Allow mid-parse 507 B, reject final backing-capacity overage (> 550 B).
				if reserved+delta > 550 {
					return limit.ErrPoolExhausted
				}
				reserved += delta
				return nil
			},
		}); !errors.Is(err, limit.ErrPoolExhausted) {
			t.Fatalf("exposition backing-cap ReserveExtra err = %v, want limit.ErrPoolExhausted", err)
		}

		// Nested SeriesRecord.Labels spare capacity: 9 labels (__name__ + k0..k7) grow
		// Labels cap to 16 (7 spare slots * 32 B = 224 B). Base is 417 B (retain=false)
		// or 441 B (retain=true); with spare cap: 641 B / 665 B (> 500 B).
		nineLabels := []byte(`m{k0="v",k1="v",k2="v",k3="v",k4="v",k5="v",k6="v",k7="v"} 1` + "\n")
		for _, retain := range []bool{false, true} {
			if _, _, err := ingest.ParseExpositionWithOptions(nineLabels, "text/plain", receivedAt, ingest.DecodeOptions{
				RetainSamples: retain,
				MaxBatchBytes: 500,
			}); !errors.Is(err, ingest.ErrBatchTooLarge) {
				t.Fatalf("exposition retain=%v Labels spare cap MaxBatchBytes=500 err = %v, want ErrBatchTooLarge", retain, err)
			}
			resEx := int64(len(nineLabels))
			if _, _, err := ingest.ParseExpositionWithOptions(nineLabels, "text/plain", receivedAt, ingest.DecodeOptions{
				RetainSamples: retain,
				ReserveExtra: func(delta int64) error {
					if resEx+delta > 500 {
						return limit.ErrPoolExhausted
					}
					resEx += delta
					return nil
				},
			}); !errors.Is(err, limit.ErrPoolExhausted) {
				t.Fatalf("exposition retain=%v Labels spare cap ReserveExtra err = %v, want limit.ErrPoolExhausted", retain, err)
			}
		}
	})
}

func TestParseExpositionClonesRetainedStrings(t *testing.T) {
	receivedAt := time.Date(2026, 12, 3, 21, 30, 0, 0, time.UTC)

	// Measure baseline heap BEFORE constructing the 20 MiB padded payload.
	runtime.GC()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	var batch *pipeline.Batch
	func() {
		pad := strings.Repeat(" ", 1<<20) // 1 MiB whitespace per line

		// Build 20 x 1 MiB padded lines covering every retained string category:
		// - 5 # HELP lines (including truncated > 1024 B help) -> FamilyName & Help
		// - 5 # UNIT lines (including truncated > 128 B unit)  -> Unit
		// - 5 sample lines (unquoted metric + unquoted label)  -> SeriesRecord.Labels
		// - 5 OpenMetrics exemplar lines (unquoted ex label)   -> Batch.ExemplarLabels
		// If ANY category aliases its 1 MiB line string, post-GC retained heap grows by >= 5 MiB.
		var sb strings.Builder
		for i := range 5 {
			helpBody := "short help"
			if i >= 3 {
				helpBody = strings.Repeat("h", config.MaxHelpBytes+200)
			}
			fmt.Fprintf(&sb, "# HELP m_%d %s%s\n", i, pad, helpBody)
		}
		for i := range 5 {
			unitBody := "seconds"
			if i >= 3 {
				unitBody = strings.Repeat("u", config.MaxUnitBytes+64)
			}
			fmt.Fprintf(&sb, "# UNIT m_%d %s%s\n", i, pad, unitBody)
		}
		for i := range 5 {
			fmt.Fprintf(&sb, "sample_m_%d{env=\"prod\"}%s1\n", i, pad)
		}
		for i := range 5 {
			fmt.Fprintf(&sb, "ex_m_%d 1 %s# {trace_id=\"t%d\"} 0.5\n", i, pad, i)
		}
		payload := []byte(sb.String())

		var estBytes int64
		var err error
		batch, estBytes, err = ingest.ParseExpositionWithOptions(
			payload,
			"application/openmetrics-text; version=1.0.0; charset=utf-8",
			receivedAt,
			ingest.DecodeOptions{
				RetainSamples: true,
				MaxBatchBytes: 64 << 10, // cloned tokens + structs fit well under 64 KiB
			},
		)
		if err != nil {
			t.Fatalf("ParseExpositionWithOptions failed: %v", err)
		}
		if estBytes <= 0 || estBytes > 64<<10 {
			t.Fatalf("estBytes = %d, want in (0, 65536]", estBytes)
		}
	}()

	if len(batch.Metadata) != 5 || len(batch.Series) != 10 || len(batch.Exemplars) != 5 {
		t.Fatalf("unexpected counts: meta=%d series=%d ex=%d", len(batch.Metadata), len(batch.Series), len(batch.Exemplars))
	}

	// Deterministic same-line backing-pointer non-aliasing check: if two unquoted
	// tokens separated by a 1 MiB gap aliased the same line buffer, their
	// unsafe.StringData addresses would sit exactly ~1 MiB apart inside that line.
	const gap = 1 << 20
	var exMetric, exLabel string
	for _, lp := range batch.Series[5].Labels {
		if lp.Name == "__name__" {
			exMetric = lp.Value
		}
	}
	exLabel = batch.ExemplarLabels[batch.Exemplars[0].LabelsOff].Name
	p1 := uintptr(unsafe.Pointer(unsafe.StringData(exMetric)))
	p2 := uintptr(unsafe.Pointer(unsafe.StringData(exLabel)))
	if p2 > p1 && p2-p1 >= gap && p2-p1 < gap+256 {
		t.Fatalf("retained metric %q and exemplar label %q alias the same 1 MiB line buffer (delta=%d)", exMetric, exLabel, p2-p1)
	}

	// Force GC while keeping only batch live; all 20 MiB of line buffers must be collected.
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(batch)

	var retained int64
	if after.HeapAlloc > before.HeapAlloc {
		retained = int64(after.HeapAlloc - before.HeapAlloc)
	}
	const maxRetained = 3 << 20 // 3 MiB ceiling vs 20 MiB padded input (5 MiB per category)
	if retained > maxRetained {
		t.Fatalf("batch retained %d bytes on heap after GC (> %d B): retained strings are aliasing padded line buffers", retained, maxRetained)
	}
}
