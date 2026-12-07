// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"bytes"
	"encoding/json"
	"math/rand/v2"
	"testing"
	"unicode/utf8"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// TestAppendJSONStringMatchesEncodingJSON: the hand-written series encoder
// gives exactly what encoding/json gives with SetEscapeHTML(false), so values
// round-trip byte for byte.
func TestAppendJSONStringMatchesEncodingJSON(t *testing.T) {
	inputs := []string{"", "plain", "<&>", "quote\"back\\slash", "tab\tnl\ncr\rbs\bff\f",
		"\x00\x01\x1f\x7f", "caf\xc3\xa9", "bad\xff\xfe", "\xe2\x80\xa8\xe2\x80\xa9", "\xf0\x9f\x98\x80", "\xed\xa0\x80"}
	for b := range 256 {
		inputs = append(inputs, string([]byte{byte(b)}), "a"+string([]byte{byte(b)})+"z")
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		buf := make([]byte, rng.IntN(24))
		for i := range buf {
			buf[i] = byte(rng.IntN(256))
		}
		inputs = append(inputs, string(buf))
	}
	for _, s := range inputs {
		var want bytes.Buffer
		enc := json.NewEncoder(&want)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(s); err != nil {
			t.Fatal(err)
		}
		got := appendJSONString(nil, s)
		if !bytes.Equal(got, bytes.TrimSuffix(want.Bytes(), []byte("\n"))) {
			t.Fatalf("appendJSONString(%q) = %s, encoding/json gives %s", s, got, want.Bytes())
		}
		if utf8.ValidString(s) {
			var back string
			if err := json.Unmarshal(got, &back); err != nil || back != s {
				t.Fatalf("%q did not round-trip: %q, %v", s, back, err)
			}
		}
	}
}

// TestMetricRecordsForAMovingSource: the records written for a catalogue that
// changed during the series pass.
func TestMetricRecordsForAMovingSource(t *testing.T) {
	dpm := func(v float64) *float64 { return &v }
	snap := func(id uint32, name string, mt pipeline.MetricType, d float64) catalogue.MetricSnapshot {
		return catalogue.MetricSnapshot{MetricID: id, Name: name, Type: mt, Help: name + " help", EstimatedDPM: dpm(d)}
	}
	before := []catalogue.MetricSnapshot{
		snap(1, "kept", pipeline.MetricTypeCounter, 1),
		snap(2, "drained", pipeline.MetricTypeGauge, 2),
		snap(3, "recreated", pipeline.MetricTypeGauge, 3),
		snap(4, "idle", pipeline.MetricTypeGauge, 4),
	}
	after := []catalogue.MetricSnapshot{
		snap(1, "kept", pipeline.MetricTypeCounter, 1.5),
		snap(4, "idle", pipeline.MetricTypeGauge, 4),
		snap(6, "recreated", pipeline.MetricTypeSummary, 6),
		snap(7, "new", pipeline.MetricTypeGauge, 7),
	}
	// Series were written for kept, drained (gone from after), recreated
	// under both IDs, new, and transient (created and drained within the
	// pass, in neither table).
	written := map[uint32]int64{1: 2, 2: 3, 3: 1, 5: 4, 6: 2, 7: 1}
	names := map[uint32]string{1: "kept", 2: "drained", 3: "recreated", 5: "transient", 6: "recreated", 7: "new"}

	got := metricRecords(after, before, written, names)
	type row struct {
		id      uint32
		name    string
		mtype   pipeline.MetricType
		written int64
		dpm     *float64
	}
	want := []row{
		{1, "kept", pipeline.MetricTypeCounter, 2, dpm(1.5)},
		{2, "drained", pipeline.MetricTypeGauge, 3, dpm(2)},
		{4, "idle", pipeline.MetricTypeGauge, 0, dpm(4)},
		{5, "transient", pipeline.MetricTypeUnknown, 4, nil},
		{6, "recreated", pipeline.MetricTypeSummary, 3, dpm(6)},
		{7, "new", pipeline.MetricTypeGauge, 1, dpm(7)},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if g.id != w.id || g.snap.Name != w.name || g.snap.Type != w.mtype || g.written != w.written ||
			(w.dpm == nil) != (g.snap.EstimatedDPM == nil) || (w.dpm != nil && *w.dpm != *g.snap.EstimatedDPM) {
			t.Fatalf("record %d = id %d %s %v written %d dpm %v, want %+v", i, g.id, g.snap.Name, g.snap.Type, g.written, g.snap.EstimatedDPM, w)
		}
	}

	// A frozen catalogue loses nothing during the pass: the table's own
	// (source) order is kept, not sorted by ID.
	frozenOrder := []catalogue.MetricSnapshot{snap(9, "b", pipeline.MetricTypeGauge, 1), snap(3, "a", pipeline.MetricTypeGauge, 1)}
	got = metricRecords(frozenOrder, frozenOrder, map[uint32]int64{9: 1, 3: 1}, map[uint32]string{9: "b", 3: "a"})
	if len(got) != 2 || got[0].snap.Name != "b" || got[1].snap.Name != "a" {
		t.Fatalf("frozen order not kept: %v, %v", got[0].snap.Name, got[1].snap.Name)
	}
}
