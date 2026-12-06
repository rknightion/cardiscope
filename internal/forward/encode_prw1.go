// SPDX-License-Identifier: Apache-2.0

package forward

import (
	"math"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// EncodePRW1 encodes surviving series and metadata from eval into an
// uncompressed prometheus.WriteRequest protobuf payload bounded by
// config.MaxForwardDecodedBytes.
func EncodePRW1(eval *pipeline.EvaluatedBatch) ([]byte, error) {
	if eval == nil || eval.Input == nil {
		return nil, nil
	}
	return encodePRW1(eval, config.MaxForwardDecodedBytes)
}

type prw1MetaKey struct {
	family string
	mtype  pipeline.MetricType
	help   string
	unit   string
}

// encodePRW1 encodes surviving series and metadata from eval into an
// uncompressed prometheus.WriteRequest protobuf payload. When downgrading a
// PRW 2.0 batch (-forward-protocol=prw1), surviving per-series Metadata is
// flattened into deduplicated WriteRequest.metadata entries and PRW 2.0
// start_timestamp fields are omitted.
func encodePRW1(eval *pipeline.EvaluatedBatch, maxDecodedBytes int) ([]byte, error) {
	batch := eval.Input
	verdicts := eval.Verdicts

	var (
		out         []byte
		seriesBuf   []byte
		subBuf      []byte
		packBuf     []byte
		seenMeta    map[prw1MetaKey]struct{}
		downgraded  []pipeline.MetricMetadata
		isDowngrade = batch.Protocol == pipeline.ProtocolPRW2
	)

	for i := range batch.Series {
		var v pipeline.SeriesVerdict
		if i < len(verdicts) {
			v = verdicts[i]
		}
		if v.Dropped {
			continue
		}
		s := &batch.Series[i]
		labels := s.Labels
		if v.Mutated {
			labels = v.OutLabels
		}

		seriesBuf = seriesBuf[:0]

		// Field 1: repeated Label labels.
		var metricName string
		for j := range labels {
			lp := &labels[j]
			if lp.Name == "__name__" {
				metricName = lp.Value
			}
			subBuf = appendPRW1Label(subBuf[:0], lp.Name, lp.Value)
			seriesBuf = protowire.AppendTag(seriesBuf, 1, protowire.BytesType)
			seriesBuf = protowire.AppendBytes(seriesBuf, subBuf)
		}

		// Field 2: repeated Sample samples (no start_timestamp in PRW 1.0).
		if s.SamplesLen > 0 {
			samples := batch.FloatSamples[s.SamplesOff : s.SamplesOff+s.SamplesLen]
			for j := range samples {
				subBuf = appendSample(subBuf[:0], &samples[j], false)
				seriesBuf = protowire.AppendTag(seriesBuf, 2, protowire.BytesType)
				seriesBuf = protowire.AppendBytes(seriesBuf, subBuf)
			}
		}

		// Field 3: repeated Exemplar exemplars (field 3 in PRW 1.0).
		if s.ExemplarsLen > 0 {
			exs := batch.Exemplars[s.ExemplarsOff : s.ExemplarsOff+s.ExemplarsLen]
			for j := range exs {
				ex := &exs[j]
				exLabels := batch.ExemplarLabels[ex.LabelsOff : ex.LabelsOff+ex.LabelsLen]
				subBuf = appendPRW1Exemplar(subBuf[:0], ex, exLabels, &packBuf)
				seriesBuf = protowire.AppendTag(seriesBuf, 3, protowire.BytesType)
				seriesBuf = protowire.AppendBytes(seriesBuf, subBuf)
			}
		}

		// Field 4: repeated Histogram histograms (field 4 in PRW 1.0; no start_timestamp).
		if s.HistogramsLen > 0 {
			hists := batch.Histograms[s.HistogramsOff : s.HistogramsOff+s.HistogramsLen]
			for j := range hists {
				subBuf = appendHistogram(subBuf[:0], &hists[j], false, &packBuf)
				seriesBuf = protowire.AppendTag(seriesBuf, 4, protowire.BytesType)
				seriesBuf = protowire.AppendBytes(seriesBuf, subBuf)
			}
		}

		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, seriesBuf)
		if maxDecodedBytes > 0 && len(out) > maxDecodedBytes {
			return nil, ErrEncodedTooLarge
		}

		if isDowngrade && s.Metadata != nil {
			family := metricName
			if family == "" {
				family = s.Metadata.FamilyName
			}
			key := prw1MetaKey{
				family: family,
				mtype:  s.Metadata.Type,
				help:   s.Metadata.Help,
				unit:   s.Metadata.Unit,
			}
			if seenMeta == nil {
				seenMeta = make(map[prw1MetaKey]struct{})
			}
			if _, ok := seenMeta[key]; !ok {
				seenMeta[key] = struct{}{}
				downgraded = append(downgraded, pipeline.MetricMetadata{
					FamilyName: family,
					Type:       s.Metadata.Type,
					Help:       s.Metadata.Help,
					Unit:       s.Metadata.Unit,
				})
			}
		}
	}

	// Field 3: repeated MetricMetadata metadata.
	metaList := batch.Metadata
	if isDowngrade {
		metaList = downgraded
	}
	for i := range metaList {
		subBuf = appendPRW1Metadata(subBuf[:0], &metaList[i])
		out = protowire.AppendTag(out, 3, protowire.BytesType)
		out = protowire.AppendBytes(out, subBuf)
		if maxDecodedBytes > 0 && len(out) > maxDecodedBytes {
			return nil, ErrEncodedTooLarge
		}
	}

	return out, nil
}

func appendPRW1Label(dst []byte, name, value string) []byte {
	if name != "" {
		dst = protowire.AppendTag(dst, 1, protowire.BytesType)
		dst = protowire.AppendString(dst, name)
	}
	if value != "" {
		dst = protowire.AppendTag(dst, 2, protowire.BytesType)
		dst = protowire.AppendString(dst, value)
	}
	return dst
}

func appendPRW1Exemplar(dst []byte, ex *pipeline.Exemplar, exLabels []pipeline.LabelPair, scratch *[]byte) []byte {
	for i := range exLabels {
		lb := appendPRW1Label((*scratch)[:0], exLabels[i].Name, exLabels[i].Value)
		*scratch = lb
		dst = protowire.AppendTag(dst, 1, protowire.BytesType)
		dst = protowire.AppendBytes(dst, lb)
	}
	if bits := math.Float64bits(ex.Value); bits != 0 {
		dst = protowire.AppendTag(dst, 2, protowire.Fixed64Type)
		dst = protowire.AppendFixed64(dst, bits)
	}
	if ex.TimestampMs != 0 {
		dst = protowire.AppendTag(dst, 3, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(ex.TimestampMs)) //nolint:gosec // standard protobuf two's-complement int64 varint
	}
	return dst
}

func appendPRW1Metadata(dst []byte, meta *pipeline.MetricMetadata) []byte {
	if meta.Type != pipeline.MetricTypeUnknown {
		dst = protowire.AppendTag(dst, 1, protowire.VarintType)
		dst = protowire.AppendVarint(dst, uint64(meta.Type))
	}
	if meta.FamilyName != "" {
		dst = protowire.AppendTag(dst, 2, protowire.BytesType)
		dst = protowire.AppendString(dst, meta.FamilyName)
	}
	if meta.Help != "" {
		dst = protowire.AppendTag(dst, 4, protowire.BytesType)
		dst = protowire.AppendString(dst, meta.Help)
	}
	if meta.Unit != "" {
		dst = protowire.AppendTag(dst, 5, protowire.BytesType)
		dst = protowire.AppendString(dst, meta.Unit)
	}
	return dst
}
