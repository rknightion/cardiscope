// SPDX-License-Identifier: Apache-2.0

package api

import (
	"cmp"
	"net/http"
	"slices"
	"strings"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
	"github.com/rknightion/cardiscope/internal/workspace"
)

const maxFlatScopedMetricID = 65536

type scopedMetricFilter struct {
	matchedCount   int
	singleMetricID uint32
	skipFlat       []bool
	skipSparse     map[uint32]struct{}
}

type scopedFilterBuilder struct {
	selected       map[string]struct{}
	matchedCount   int
	singleMetricID uint32
	unselectedIDs  []uint32
	maxFlatID      uint32
	hasFlat        bool
	skipSparse     map[uint32]struct{}
}

func (b *scopedFilterBuilder) add(metricID uint32, name string) bool {
	if _, ok := b.selected[name]; ok {
		b.matchedCount++
		b.singleMetricID = metricID
		return len(b.selected) > 1
	}
	if len(b.selected) <= 1 {
		return true
	}
	if metricID < maxFlatScopedMetricID {
		b.unselectedIDs = append(b.unselectedIDs, metricID)
		if !b.hasFlat || metricID > b.maxFlatID {
			b.maxFlatID = metricID
			b.hasFlat = true
		}
		return true
	}
	if b.skipSparse == nil {
		b.skipSparse = make(map[uint32]struct{})
	}
	b.skipSparse[metricID] = struct{}{}
	return true
}

func (b *scopedFilterBuilder) build() scopedMetricFilter {
	filter := scopedMetricFilter{
		matchedCount:   b.matchedCount,
		singleMetricID: b.singleMetricID,
	}
	if b.matchedCount <= 1 {
		return filter
	}
	if b.hasFlat {
		filter.skipFlat = make([]bool, b.maxFlatID+1)
		for _, id := range b.unselectedIDs {
			filter.skipFlat[id] = true
		}
	}
	filter.skipSparse = b.skipSparse
	return filter
}

type valueScope struct {
	Metrics []string `json:"metrics"`
	Label   string   `json:"label"`
}

type scopedValuesResponse struct {
	Values   []TopValue    `json:"values"`
	Coverage draftCoverage `json:"coverage"`
	Page     int           `json:"page"`
	Limit    int           `json:"limit"`
	Total    int           `json:"total"`
}

func (h *Handler) routeScopedValues(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok || !requireJSONContentType(w, r) {
		return
	}
	page, limit, ok := parsePagination(w, r.URL.Query())
	if !ok {
		return
	}
	var req struct {
		valueScope
		Search string `json:"search"`
	}
	if !decodeStrictJSON(w, http.MaxBytesReader(w, r.Body, config.MaxRulesBodyBytes), &req) {
		return
	}
	if errs := rules.ValidateValueScope(req.Metrics, req.Label); len(errs) != 0 {
		writeValidationError(w, convertFieldErrors(errs))
		return
	}

	ctx := r.Context()
	release, err := ws.AcquireDryRun(ctx)
	if err != nil {
		draftEnded(w, ctx)
		return
	}
	defer release()
	if draftEnded(w, ctx) {
		return
	}
	if ws.State() == workspace.StateImporting {
		writeError(w, http.StatusConflict, "conflict", "capture is being imported; retry the value search")
		return
	}

	selected := make(map[string]struct{}, len(req.Metrics))
	for _, metric := range req.Metrics {
		selected[metric] = struct{}{}
	}
	counts := make(map[string]int64)
	collectValue := func(labels []pipeline.LabelPair) {
		var value string
		for _, lp := range labels {
			if lp.Name == req.Label {
				value = lp.Value
				break
			}
		}
		if strings.Contains(value, req.Search) {
			counts[value]++
		}
	}

	now := h.now()
	gen := ws.Catalogue.Generation()
	builder := scopedFilterBuilder{selected: selected}
	ws.Catalogue.VisitMetrics(now, func(metricID uint32, name string, _ pipeline.MetricType, _ int64, _ *float64) bool {
		if ctx.Err() != nil {
			return false
		}
		return builder.add(metricID, name)
	})
	filter := builder.build()

	switch {
	case ctx.Err() != nil, filter.matchedCount == 0:
		// Skip scanning series when cancelled or no selected metric exists.
	case filter.matchedCount == 1:
		ws.Catalogue.VisitMetricSeries(filter.singleMetricID, func(labels []pipeline.LabelPair, _ []uint32) bool {
			if ctx.Err() != nil {
				return false
			}
			collectValue(labels)
			return true
		})
	default:
		numShards := ws.Catalogue.NumShards()
		shard := 0
		ws.Catalogue.VisitShardsFiltered(func() (int, bool) {
			if shard >= numShards {
				return 0, false
			}
			s := shard
			shard++
			return s, true
		}, filter.skipFlat, filter.skipSparse, func(_ int, _ uint32, metric string, labels []pipeline.LabelPair, _ []uint32) bool {
			if ctx.Err() != nil {
				return false
			}
			if _, ok := selected[metric]; !ok {
				return true
			}
			collectValue(labels)
			return true
		})
	}
	coverage := draftCoverageFor(ws.State(), ws.Catalogue.Summary(now))
	if draftEnded(w, ctx) {
		return
	}
	if ws.Catalogue.Generation() != gen || ws.State() == workspace.StateImporting {
		writeError(w, http.StatusConflict, "conflict", "capture changed; retry the value search")
		return
	}

	values := make([]TopValue, 0, len(counts))
	for value, count := range counts {
		values = append(values, TopValue{Value: value, SeriesCount: count})
	}
	slices.SortFunc(values, func(a, b TopValue) int { return cmp.Compare(a.Value, b.Value) })
	writeJSON(w, http.StatusOK, scopedValuesResponse{
		Values: paginateSlice(values, page, limit), Coverage: coverage,
		Page: page, Limit: limit, Total: len(values),
	})
}

func (h *Handler) routeScopedValueRules(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if _, ok := h.authenticate(w, r); !ok || !requireJSONContentType(w, r) {
		return
	}
	var req struct {
		valueScope
		Mode   string   `json:"mode"`
		Values []string `json:"values"`
	}
	if !decodeStrictJSON(w, http.MaxBytesReader(w, r.Body, config.MaxRulesBodyBytes), &req) {
		return
	}
	rs, errs := rules.ScopedValueRules(req.Metrics, req.Label, req.Mode, req.Values)
	if len(errs) != 0 {
		writeValidationError(w, convertFieldErrors(errs))
		return
	}
	writeJSON(w, http.StatusOK, draftRequest{RuleSet: rs})
}
