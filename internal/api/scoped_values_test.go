// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"

	"github.com/rknightion/cardiscope/internal/pipeline"
)

func TestScopedValuesSearchBeyondTopValuesOnImportedCappedCapture(t *testing.T) {
	src := newSnapEnv(t, snapEnvOpts{maxSeries: 208})
	records := make([]pipeline.SeriesRecord, 0, 209)
	for i := 0; i < 104; i++ {
		records = append(records,
			capturedSeries("traffic_total", pipeline.MetricTypeCounter, "link", fmt.Sprintf("uplink-%03d", i)),
			capturedSeries("errors_total", pipeline.MetricTypeCounter, "link", "uplink-000", "replica", fmt.Sprint(i)),
		)
	}
	// Fill the capture, then send one value that cannot be inventoried.
	records = append(records, capturedSeries("traffic_total", pipeline.MetricTypeCounter, "link", "unrecorded"))
	seedBatch(t, src.ws, pipeline.ProtocolPRW2, snapT0, records)
	dst := newSnapEnv(t, snapEnvOpts{})
	if w := dst.importFile(src.exportOK(), "?rules=keep"); w.Code != http.StatusOK {
		t.Fatalf("import = %d %s", w.Code, w.Body.String())
	}

	const path = "/api/v1/labels/values"
	const body = `{"metrics":["traffic_total","errors_total"],"label":"link"}`
	page := draftJSON[scopedValuesResponse](t, draftPost(dst.h, t.Context(), path+"?limit=1", body))
	if page.Total != 104 || !page.Coverage.Truncated || !page.Coverage.Frozen || len(page.Values) != 1 || page.Values[0] != (TopValue{Value: "uplink-000", SeriesCount: 105}) {
		t.Fatalf("first page = %+v", page)
	}
	last := draftJSON[scopedValuesResponse](t, draftPost(dst.h, t.Context(), path+"?limit=1&page=104", body))
	if len(last.Values) != 1 || last.Values[0] != (TopValue{Value: "uplink-103", SeriesCount: 1}) {
		t.Errorf("last page = %+v", last)
	}
	searched := draftJSON[scopedValuesResponse](t, draftPost(dst.h, t.Context(), path, `{"metrics":["traffic_total","errors_total"],"label":"link","search":"103"}`))
	if searched.Total != 1 || len(searched.Values) != 1 || searched.Values[0] != (TopValue{Value: "uplink-103", SeriesCount: 1}) {
		t.Errorf("search = %+v", searched)
	}
}

func TestScopedValueRulesPreviewMatchesEmittedRelabel(t *testing.T) {
	ws, h := newTestAPI(t, snapT0)
	fixtures := []struct {
		name, id string
		link     *string
		included bool
		excluded bool
	}{
		{"traffic_total", "literal", new("xe.1[+]"), true, false},
		{"traffic_total", "not-literal", new("xeX1+"), false, true},
		{"traffic_total", "empty", new(""), true, false},
		{"errors_total", "missing", nil, true, false},
		{"errors_total", "literal", new("xe.1[+]"), true, false},
		{"errors_total", "new", new("future\nvalue"), false, true},
		{"exporter_health", "missing", nil, true, true},
		{"unrelated_total", "same-label", new("xe.1[+]"), true, true},
		{"traffic_total\nother", "separator-in-name", new("future"), true, true},
	}
	for _, f := range fixtures {
		attrs := []string{"fixture", f.id}
		if f.link != nil {
			attrs = append(attrs, "link", *f.link)
		}
		seedBatch(t, ws, pipeline.ProtocolPRW2, snapT0, []pipeline.SeriesRecord{capturedSeries(f.name, pipeline.MetricTypeCounter, attrs...)})
	}
	for _, mode := range []string{"include", "exclude"} {
		t.Run(mode, func(t *testing.T) {
			body := `{"metrics":["traffic_total","errors_total"],"label":"link","mode":"` + mode + `","values":["xe.1[+]",""]}`
			compiled := draftJSON[draftRequest](t, draftPost(h, t.Context(), "/api/v1/rules/scoped-values", body))
			candidate, err := json.Marshal(compiled)
			if err != nil {
				t.Fatal(err)
			}
			p := draftJSON[draftPreviewResponse](t, draftPost(h, t.Context(), previewPath, string(candidate)))
			a := draftJSON[draftEmitResponse](t, draftPost(h, t.Context(), previewPath+"/emit/alloy?preview_id="+p.PreviewID, string(candidate)))
			if a.Content == nil {
				t.Fatal("Alloy content missing")
			}
			configs := scopedAlloyRelabelConfigs(t, *a.Content)
			kept := map[string]int64{}
			for _, f := range fixtures {
				in := map[string]string{"__name__": f.name, "fixture": f.id}
				if f.link != nil {
					in["link"] = *f.link
				}
				original := labels.FromMap(in)
				builder := labels.NewBuilder(original)
				unchanged := builder.Labels()
				keep := relabel.ProcessBuilder(builder, configs...)
				want := f.included
				if mode == "exclude" {
					want = f.excluded
				}
				if keep != want || keep && !labels.Equal(builder.Labels(), unchanged) {
					t.Errorf("emitted relabel for %s/%s = keep:%v labels:%v; want keep:%v with original labels", f.name, f.id, keep, builder.Labels(), want)
				}
				if keep {
					kept[f.name]++
				}
			}
			if p.Total != 5 {
				t.Fatalf("preview omitted input metrics: %+v", p.Metrics)
			}
			for _, m := range p.Metrics {
				if m.AfterSeries != kept[m.MetricName] {
					t.Errorf("preview for %s says %d kept; emitted rules kept %d", m.MetricName, m.AfterSeries, kept[m.MetricName])
				}
			}
		})
	}
}

// Read just the emitted rule attributes; their values use the JSON subset of
// River syntax for this fixture. Prometheus executes the decoded rule blocks.
func scopedAlloyRelabelConfigs(t *testing.T, content string) []*relabel.Config {
	t.Helper()
	var out []*relabel.Config
	for _, block := range strings.Split(content, "\n\trule {\n")[1:] {
		attrs, _, ok := strings.Cut(block, "\n\t}")
		if !ok {
			t.Fatalf("unclosed emitted rule: %q", block)
		}
		fields := make(map[string]json.RawMessage)
		for _, attr := range strings.Split(attrs, "\n") {
			key, value, ok := strings.Cut(attr, "=")
			if !ok {
				t.Fatalf("invalid emitted attribute: %q", attr)
			}
			fields[strings.TrimSpace(key)] = json.RawMessage(strings.TrimSpace(value))
		}
		data, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		cfg := relabel.DefaultRelabelConfig
		if err := json.Unmarshal(data, &cfg); err != nil {
			t.Fatal(err)
		}
		if err := cfg.Validate(model.UTF8Validation); err != nil {
			t.Fatal(err)
		}
		out = append(out, &cfg)
	}
	if len(out) == 0 {
		t.Fatal("no emitted rules")
	}
	return out
}
