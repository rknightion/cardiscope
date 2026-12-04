// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"testing"
	"time"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

func assertFuzzBatchInvariants(t *testing.T, batch *pipeline.Batch, wantProto pipeline.Protocol) {
	t.Helper()
	if batch == nil {
		t.Fatal("decoded nil batch with nil error")
	}
	if batch.Protocol != wantProto {
		t.Fatalf("batch.Protocol = %v, want %v", batch.Protocol, wantProto)
	}
	if len(batch.Series) > config.MaxTimeSeriesPerRequest {
		t.Fatalf("series count %d exceeds MaxTimeSeriesPerRequest %d", len(batch.Series), config.MaxTimeSeriesPerRequest)
	}
	if len(batch.Metadata) > config.MaxMetadataPerRequest {
		t.Fatalf("metadata count %d exceeds MaxMetadataPerRequest %d", len(batch.Metadata), config.MaxMetadataPerRequest)
	}

	for i, rec := range batch.Series {
		if len(rec.Labels) == 0 || len(rec.Labels) > config.MaxLabelsPerSeries {
			t.Fatalf("series[%d] label count %d out of range [1, %d]", i, len(rec.Labels), config.MaxLabelsPerSeries)
		}
		var hasName bool
		for j, lp := range rec.Labels {
			if lp.Name == "" || lp.Value == "" {
				t.Fatalf("series[%d].Labels[%d] has empty name or value", i, j)
			}
			if len(lp.Name) > config.MaxLabelNameBytes || len(lp.Value) > config.MaxLabelValueBytes {
				t.Fatalf("series[%d].Labels[%d] exceeds byte caps", i, j)
			}
			if !utf8.ValidString(lp.Name) || !utf8.ValidString(lp.Value) {
				t.Fatalf("series[%d].Labels[%d] contains invalid UTF-8", i, j)
			}
			if j > 0 && lp.Name <= rec.Labels[j-1].Name {
				t.Fatalf("series[%d] labels not strictly sorted at index %d: %q <= %q", i, j, lp.Name, rec.Labels[j-1].Name)
			}
			if lp.Name == "__name__" {
				hasName = true
			}
		}
		if !hasName {
			t.Fatalf("series[%d] missing __name__", i)
		}
		if rec.Metadata != nil {
			if len(rec.Metadata.Help) > config.MaxHelpBytes {
				t.Fatalf("series[%d] metadata Help length %d exceeds MaxHelpBytes", i, len(rec.Metadata.Help))
			}
			if len(rec.Metadata.Unit) > config.MaxUnitBytes {
				t.Fatalf("series[%d] metadata Unit length %d exceeds MaxUnitBytes", i, len(rec.Metadata.Unit))
			}
		}
	}

	for i, m := range batch.Metadata {
		if len(m.FamilyName) > config.MaxLabelValueBytes {
			t.Fatalf("metadata[%d] FamilyName length %d exceeds MaxLabelValueBytes", i, len(m.FamilyName))
		}
		if len(m.Help) > config.MaxHelpBytes {
			t.Fatalf("metadata[%d] Help length %d exceeds MaxHelpBytes", i, len(m.Help))
		}
		if len(m.Unit) > config.MaxUnitBytes {
			t.Fatalf("metadata[%d] Unit length %d exceeds MaxUnitBytes", i, len(m.Unit))
		}
	}
}

func FuzzDecodePRW2(f *testing.F) {
	modes := [...]PRW2Mode{PRW2ModeNone, PRW2ModeStateless, PRW2ModeStatelessST}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > config.MaxDecodedBytes {
			return
		}
		for _, mode := range modes {
			res, err := DecodePRW2(data, mode)
			if err != nil {
				continue
			}
			assertFuzzBatchInvariants(t, res.Batch, pipeline.ProtocolPRW2)
		}
	})
}

func FuzzDecodePRW1(f *testing.F) {
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > config.MaxDecodedBytes {
			return
		}
		res, err := DecodePRW1(data)
		if err != nil {
			return
		}
		assertFuzzBatchInvariants(t, res.Batch, pipeline.ProtocolPRW1)
	})
}

func FuzzParseExposition(f *testing.F) {
	receivedAt := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	contentTypes := [...]string{
		"text/plain; version=0.0.4; charset=utf-8",
		"application/openmetrics-text; version=1.0.0; charset=utf-8",
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > config.MaxRequestBytes {
			return
		}
		for _, ct := range contentTypes {
			batch, err := ParseExposition(data, ct, receivedAt)
			if err != nil {
				if err.Error() == "" {
					t.Fatal("expected non-empty error string")
				}
				continue
			}
			assertFuzzBatchInvariants(t, batch, pipeline.ProtocolExposition)
		}
	})
}
