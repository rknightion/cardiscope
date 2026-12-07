// SPDX-License-Identifier: Apache-2.0

package snapshot_test

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/snapshot"
)

// marginalImport is a lossy stand-in for Load that keeps per-metric label
// marginals only: each metric's series count and each label's distinct
// values, but not which values occur together. The equivalence test must tell
// it from an exact load.
func marginalImport(tb testing.TB, data []byte, o catOpts) *catalogue.Catalogue {
	tb.Helper()
	full, res := importFrozen(tb, data, o)
	type marginal struct {
		n      int
		values map[string][]string
	}
	byMetric := map[string]*marginal{}
	full.VisitSeries(func(_ uint32, name string, labels []pipeline.LabelPair, _ []uint32) bool {
		m := byMetric[name]
		if m == nil {
			m = &marginal{values: map[string][]string{}}
			byMetric[name] = m
		}
		m.n++
		for _, lp := range labels {
			if lp.Name != "__name__" && !slices.Contains(m.values[lp.Name], lp.Value) {
				m.values[lp.Name] = append(m.values[lp.Name], lp.Value)
			}
		}
		return true
	})
	stub := newCat(tb, o)
	for _, name := range slices.Sorted(maps.Keys(byMetric)) {
		m := byMetric[name]
		labelNames := slices.Sorted(maps.Keys(m.values))
		// The first n label sets of the product of the distinct values, in
		// mixed-radix order: n distinct series with the source's label
		// names and values, but not its joint distribution.
		var recs []pipeline.SeriesRecord
		for i := range m.n {
			kv := make([]string, 2*len(labelNames))
			rem := i
			for k := len(labelNames) - 1; k >= 0; k-- {
				vals := m.values[labelNames[k]]
				kv[2*k], kv[2*k+1] = labelNames[k], vals[rem%len(vals)]
				rem /= len(vals)
			}
			recs = append(recs, ser(name, kv...))
		}
		recordAt(tb, stub, pipeline.ProtocolExposition, t0, recs...)
	}
	for _, m := range full.Metrics(t0) {
		if err := stub.LoadMetric(catalogue.MetricRecord{Name: m.Name, Type: m.Type, Help: m.Help, Unit: m.Unit}); err != nil {
			tb.Fatalf("LoadMetric: %v", err)
		}
	}
	stub.Freeze(res.Frozen)
	return stub
}

// labelDroppingImport is a lossy stand-in for Load that drops the status
// label pair from the first http_requests_total series it reads.
func labelDroppingImport(tb testing.TB, data []byte, o catOpts) *catalogue.Catalogue {
	tb.Helper()
	lines := gunzipLines(tb, data)
	dropped := false
	for i, l := range lines {
		if dropped || !strings.HasPrefix(l, `{"type":"series"`) || !strings.Contains(l, `"http_requests_total"`) {
			continue
		}
		var rec struct {
			Labels []string `json:"labels"`
		}
		if err := json.Unmarshal([]byte(l), &rec); err != nil {
			tb.Fatal(err)
		}
		for j := 0; j < len(rec.Labels); j += 2 {
			if rec.Labels[j] == "status" {
				rec.Labels = slices.Delete(rec.Labels, j, j+2)
				break
			}
		}
		b, _ := json.Marshal(map[string]any{"type": "series", "labels": rec.Labels})
		lines[i] = string(b)
		dropped = true
	}
	if !dropped {
		return exactImport(tb, data, o)
	}
	cat := newCat(tb, o)
	res, err := snapshot.Load(context.Background(), bytes.NewReader(gz(lines...)), cat, snapshot.LoadOptions{})
	if err != nil {
		tb.Fatalf("Load of the edited file: %v", err)
	}
	cat.Freeze(res.Frozen)
	return cat
}

// TestPredictionEquivalenceDetectsLossyLoads shows the acceptance test tells a
// lossy file from an exact one: a load that keeps marginals only, and one that
// drops one label pair from one series, each fail it on collapsed counts.
func TestPredictionEquivalenceDetectsLossyLoads(t *testing.T) {
	for name, imp := range map[string]importer{"marginals": marginalImport, "label_dropping": labelDroppingImport} {
		t.Run(name, func(t *testing.T) {
			diffs := equivalenceDiffs(t, imp)
			collapsed := false
			for _, d := range diffs {
				if strings.Contains(d, "collapsed_series") {
					collapsed = true
				}
			}
			if !collapsed {
				t.Fatalf("the equivalence test did not fail the %s load on collapsed counts; differences: %v", name, diffs)
			}
			t.Logf("%s load: %d differences, e.g. %v", name, len(diffs), diffs[:min(3, len(diffs))])
		})
	}
}
