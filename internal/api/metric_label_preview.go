// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/binary"
	"hash/maphash"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/rules"
)

// previewMetricLabelDrops evaluates the saved chain once per captured series
// of this metric, then models appending one exact drop_metric_label rule per
// candidate. Each scenario is independent; other metrics are not included.
func previewMetricLabelDrops(ctx context.Context, cat *catalogue.Catalogue, compiled *rules.CompiledRuleSet, metric catalogue.MetricSnapshot, labels []MetricLabelStat) {
	if len(labels) == 0 {
		return
	}
	byName := make(map[string]int, len(labels))
	for i, label := range labels {
		byName[label.Name] = i
	}
	projected := make([][]uint64, len(labels))
	baseline := make(map[uint64]struct{})
	eval := compiled.NewEvalWorkspace()
	var hash maphash.Hash
	hash.SetSeed(maphash.MakeSeed())
	type removal struct {
		index int
		pair  uint64
	}
	var removals []removal
	cat.VisitMetricSeries(metric.MetricID, func(in []pipeline.LabelPair, labelIDs []uint32) bool {
		if ctx.Err() != nil {
			return false
		}
		out, keep, _ := eval.EvalSeries(metric.MetricID, metric.Name, in, labelIDs)
		if !keep {
			return true
		}
		// EvalLabels emits unique names. XOR lets every projection reuse the
		// same full fingerprint instead of hashing all other labels again.
		var full uint64
		var exactMatch bool
		removals = removals[:0]
		for _, lp := range out {
			hash.Reset()
			var nameLen [8]byte
			binary.LittleEndian.PutUint64(nameLen[:], uint64(len(lp.Name)))
			_, _ = hash.Write(nameLen[:])
			_, _ = hash.WriteString(lp.Name)
			_, _ = hash.WriteString(lp.Value)
			pair := hash.Sum64()
			full ^= pair
			if lp.Name == rules.MetricNameLabel {
				exactMatch = lp.Value == metric.Name
			} else if i, ok := byName[lp.Name]; ok {
				removals = append(removals, removal{index: i, pair: pair})
			}
		}
		if _, seen := baseline[full]; !seen {
			baseline[full] = struct{}{}
			if exactMatch {
				for _, drop := range removals {
					projected[drop.index] = append(projected[drop.index], full^drop.pair)
				}
			}
		}
		return true
	})

	added := make(map[uint64]struct{})
	for i, fingerprints := range projected {
		if ctx.Err() != nil {
			return
		}
		clear(added)
		for _, fp := range fingerprints {
			// A projection already in baseline lacked this label all along,
			// so it is retained without adding it back here.
			if _, exists := baseline[fp]; !exists {
				added[fp] = struct{}{}
			}
		}
		labels[i].SeriesAfterDrop = int64(len(baseline) - len(fingerprints) + len(added))
	}
}
