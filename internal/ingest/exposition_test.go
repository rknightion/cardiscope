// SPDX-License-Identifier: Apache-2.0

package ingest_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/ingest"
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
