// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"
	"go.yaml.in/yaml/v4"

	"github.com/rknightion/cardiscope/internal/workspace"
)

func TestSavedRelabelYAMLExport(t *testing.T) {
	const path = "/api/v1/emit/relabel-yaml"
	for _, tc := range []struct {
		name  string
		rules string
		steps int
	}{
		{
			name: "ordered",
			rules: `[
				{"kind":"drop_metric","enabled":false,"match_type":"exact","metric":"app.requests"},
				{"kind":"drop_metric_label","enabled":true,"match_type":"exact","metric":"app.requests","label":"pod.$id","comment":"Remove pod\n identifier"},
				{"kind":"keep_series","enabled":true,"source_labels":["service.name","true"],"separator":"\n\u0085\"","regex":"api\\n\u0085\"prod"},
				{"kind":"drop_label","enabled":true,"regex":"tmp_.*"},
				{"kind":"replace","enabled":true,"source_labels":["service.name","true"],"separator":"","regex":"(.*)","target_label":"service_tier"}
			]`,
			steps: 4,
		},
		{
			name: "omitted",
			rules: `[
				{"kind":"drop_metric","enabled":false,"match_type":"exact","metric":"app.requests"},
				{"kind":"replace","enabled":true,"source_labels":["__name__"],"regex":".*","target_label":"__type__","replacement":"not_a_type"}
			]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, h := newTestAPI(t, snapT0)
			r := httptest.NewRequest(http.MethodPut, "/api/v1/rules", strings.NewReader(`{"schema_version":1,"rules":`+tc.rules+`}`))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set(workspace.HeaderCSRF, "1")
			r.Header.Set("If-Match", `"0"`)
			put := httptest.NewRecorder()
			h.ServeHTTP(put, r)
			if put.Code != http.StatusOK {
				t.Fatalf("save rules: status %d, body %s", put.Code, put.Body)
			}

			want, err := os.ReadFile(filepath.Join("testdata", "relabel_"+tc.name+".golden"))
			if err != nil {
				t.Fatal(err)
			}
			var preview struct {
				Content string `json:"content"`
			}
			getJSON(t, h, path, &preview)
			if preview.Content != string(want) {
				t.Errorf("preview YAML:\n%s\nwant:\n%s", preview.Content, want)
			}

			download := httptest.NewRecorder()
			h.ServeHTTP(download, httptest.NewRequest(http.MethodGet, path+"?download=true", nil))
			if download.Code != http.StatusOK || download.Body.String() != string(want) {
				t.Fatalf("download: status %d, body:\n%s\nwant:\n%s", download.Code, download.Body, want)
			}
			if ct := download.Header().Get("Content-Type"); ct != "application/yaml; charset=utf-8" {
				t.Errorf("Content-Type = %q", ct)
			}
			if cd := download.Header().Get("Content-Disposition"); cd != `attachment; filename="relabel-configs.yaml"` {
				t.Errorf("Content-Disposition = %q", cd)
			}

			var configs []*relabel.Config
			if err := yaml.Unmarshal(download.Body.Bytes(), &configs); err != nil {
				t.Fatal(err)
			}
			if len(configs) != tc.steps {
				t.Fatalf("Prometheus config has %d steps, want %d", len(configs), tc.steps)
			}
			for _, cfg := range configs {
				if err := cfg.Validate(model.UTF8Validation); err != nil {
					t.Fatal(err)
				}
			}
			if tc.steps > 0 {
				in := labels.FromStrings("__name__", "app.requests", "pod.$id", "worker", "tmp_marker", "discard", "service.name", "api", "true", "prod")
				b := labels.NewBuilder(in)
				expected := labels.FromStrings("__name__", "app.requests", "service.name", "api", "true", "prod", "service_tier", "apiprod")
				if !relabel.ProcessBuilder(b, configs...) || !labels.Equal(b.Labels(), expected) {
					t.Errorf("relabelled series = %s, want kept with labels %s", b.Labels(), expected)
				}
			}
		})
	}
}
