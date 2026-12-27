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

const minPreviewFPSetSlots = 16

// previewFPSet is an insert-only, pointer-free open-addressed uint64 set used
// to count distinct series fingerprints without GC pointer scanning.
type previewFPSet struct {
	slots   []uint64
	mask    uint64
	count   int
	maxLoad int
	hasZero bool
}

func previewFPSetMaxLoad(slotCap int) int {
	// 13/16 (81.25%) keeps 50,000 items inside 65,536 slots while keeping
	// linear-probe lengths bounded.
	return slotCap - (slotCap*3)/16
}

func newPreviewFPSet(hint int) previewFPSet {
	if hint <= 0 {
		return previewFPSet{}
	}
	slotCap := minPreviewFPSetSlots
	for previewFPSetMaxLoad(slotCap) < hint {
		next := slotCap * 2
		if next <= slotCap {
			break
		}
		slotCap = next
	}
	return previewFPSet{
		slots:   make([]uint64, slotCap),
		mask:    uint64(slotCap - 1), //nolint:gosec // slotCap >= minPreviewFPSetSlots > 0
		maxLoad: previewFPSetMaxLoad(slotCap),
	}
}

func (s *previewFPSet) len() int {
	if s.hasZero {
		return s.count + 1
	}
	return s.count
}

func (s *previewFPSet) contains(fp uint64) bool {
	if fp == 0 {
		return s.hasZero
	}
	if len(s.slots) == 0 {
		return false
	}
	slots := s.slots
	mask := s.mask
	idx := fp & mask
	for {
		cur := slots[idx]
		if cur == 0 {
			return false
		}
		if cur == fp {
			return true
		}
		idx = (idx + 1) & mask
	}
}

func (s *previewFPSet) insert(fp uint64) bool {
	if fp == 0 {
		if s.hasZero {
			return false
		}
		s.hasZero = true
		return true
	}
	if len(s.slots) == 0 {
		s.slots = make([]uint64, minPreviewFPSetSlots)
		s.mask = minPreviewFPSetSlots - 1
		s.maxLoad = previewFPSetMaxLoad(minPreviewFPSetSlots)
	} else if s.count >= s.maxLoad {
		s.grow()
	}
	slots := s.slots
	mask := s.mask
	idx := fp & mask
	for {
		cur := slots[idx]
		if cur == 0 {
			slots[idx] = fp
			s.count++
			return true
		}
		if cur == fp {
			return false
		}
		idx = (idx + 1) & mask
	}
}

func (s *previewFPSet) grow() {
	old := s.slots
	newCap := max(len(old)*2, minPreviewFPSetSlots)
	next := make([]uint64, newCap)
	mask := uint64(newCap - 1) //nolint:gosec // newCap >= minPreviewFPSetSlots > 0
	for _, fp := range old {
		if fp == 0 {
			continue
		}
		idx := fp & mask
		for next[idx] != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = fp
	}
	s.slots = next
	s.mask = mask
	s.maxLoad = previewFPSetMaxLoad(newCap)
}

// previewMetricLabelDrops evaluates the saved chain once per captured series
// of this metric, then models appending one exact drop_metric_label rule per
// candidate. Each scenario is independent; other metrics are not included.
func previewMetricLabelDrops(ctx context.Context, cat *catalogue.Catalogue, compiled *rules.CompiledRuleSet, metric catalogue.MetricSnapshot, labels []MetricLabelStat) {
	if len(labels) == 0 || ctx.Err() != nil {
		return
	}
	byName := make(map[string]int, len(labels))
	for i, label := range labels {
		byName[label.Name] = i
	}
	projected := make([]previewFPSet, len(labels))
	matched := make([]int, len(labels))
	baseline := newPreviewFPSet(max(0, int(metric.ActiveSeries)))
	eval := compiled.NewEvalWorkspace()
	var hash maphash.Hash
	hash.SetSeed(maphash.MakeSeed())
	type removal struct {
		index int
		pair  uint64
	}
	removals := make([]removal, 0, len(labels))
	var nameLen [8]byte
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
		if baseline.insert(full) && exactMatch {
			for _, drop := range removals {
				matched[drop.index]++
				projected[drop.index].insert(full ^ drop.pair)
			}
		}
		return true
	})
	if ctx.Err() != nil {
		return
	}

	baselineCount := baseline.len()
	for i := range projected {
		if ctx.Err() != nil {
			return
		}
		set := &projected[i]
		addedCount := 0
		if set.hasZero && !baseline.contains(0) {
			addedCount++
		}
		for _, fp := range set.slots {
			if fp != 0 && !baseline.contains(fp) {
				addedCount++
			}
		}
		labels[i].SeriesAfterDrop = int64(baselineCount - matched[i] + addedCount)
	}
}
