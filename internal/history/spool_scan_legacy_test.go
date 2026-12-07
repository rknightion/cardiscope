// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"unsafe"

	"github.com/klauspost/compress/s2"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
)

// scanSpoolFilteredLegacy is a verbatim copy of scanSpoolFiltered as it stood
// before #102, when every SERIES_DEF allocated its labels and reserved them in
// the BytePool whether or not it matched. It is the differential oracle for
// TestScanSpoolFilteredMatchesLegacy and the "before" leg of
// BenchmarkScanSpoolFilteredSelective110k. Do not optimise it.
//
// Original doc comment:
//
// scanSpoolFiltered streams an active or pending spool strictly up to
// PublishedOffset, pruning non-matching series on SERIES_DEF via cm (skipping
// their subsequent observation/exemplar payloads without allocating) and
// filtering observations and exemplars to [mint, maxt]. When includeObs is
// false, only series presence (for MetricNames) is tracked without retaining
// observations in opts.Mem.
func scanSpoolFilteredLegacy(
	ctx context.Context,
	opts scanSpoolOptions,
	cm *compiledMatcherSet,
	mint, maxt int64,
	includeObs bool,
) ([]csgSeriesInput, func(), error) {
	if opts.PublishedOffset <= 0 {
		return nil, func() {}, nil
	}
	if opts.Root == nil || opts.RelPath == "" {
		return nil, nil, errors.New("history: invalid spool scan target")
	}

	const (
		readerScratchBytes    = int64(spoolReadBufBytes + spoolS2BlockSize)
		localMapEntryBytes    = int64(unsafe.Sizeof(uint32(0)) + unsafe.Sizeof((*scannedSeriesAcc)(nil)))
		byCanonicalEntryBytes = int64(unsafe.Sizeof("") + unsafe.Sizeof((*scannedSeriesAcc)(nil)) + unsafe.Sizeof(scannedSeriesAcc{}))
	)

	transient := &poolReservation{pool: opts.Mem, sessionID: opts.SessionID}
	retained := &poolReservation{pool: opts.Mem, sessionID: opts.SessionID}
	committed := false
	defer func() {
		transient.release()
		if !committed {
			retained.release()
		}
	}()

	if err := transient.reserve(readerScratchBytes); err != nil {
		return nil, nil, err
	}

	rf, err := opts.Root.Open(opts.RelPath)
	if err != nil {
		return nil, nil, fmt.Errorf("history: open spool for filtered scan: %w", err)
	}
	defer func() { _ = rf.Close() }()

	sr := io.NewSectionReader(rf, 0, opts.PublishedOffset)
	s2r := s2.NewReader(sr)
	br := bufio.NewReaderSize(s2r, spoolReadBufBytes)

	type filteredAcc struct {
		labels      []pipeline.LabelPair
		obs         []orderedSpoolObs
		exemplar    *csgExemplar
		hasInWindow bool
	}

	localMap := make(map[uint32]*filteredAcc) // nil value => defined but filtered out by cm
	byCanonical := make(map[string]*filteredAcc)

	var (
		buf        [8]byte
		scratch    []byte
		appendOrd  uint64
		frameCount int
	)

	for {
		if frameCount%spoolCtxCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
		}
		frameCount++

		tag, err := br.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, nil, fmt.Errorf("%w: read frame tag: %w", errCorruptSpool, err)
		}

		localID, err := readStreamUint32(br, &buf)
		if err != nil {
			return nil, nil, err
		}

		if tag == spoolTagSeriesDef {
			count, err := readStreamUint16(br, &buf)
			if err != nil {
				return nil, nil, err
			}
			if count == 0 || int(count) > config.MaxLabelsPerSeries {
				return nil, nil, fmt.Errorf("%w: series label count %d outside [1, %d]", errCorruptSpool, count, config.MaxLabelsPerSeries)
			}
			ls, err := readStreamLabels(br, count, config.MaxLabelsPerSeries, &buf, &scratch, transient, retained)
			if err != nil {
				return nil, nil, err
			}
			if _, err := validateCanonicalLabels(ls); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
			}

			if _, hadLocal := localMap[localID]; !hadLocal {
				if err := transient.reserve(localMapEntryBytes); err != nil {
					return nil, nil, err
				}
			}

			if cm != nil && !cm.matchesLabels(ls) {
				retained.releasePartial(labelsHeapBytes(ls))
				localMap[localID] = nil
				continue
			}

			keyLen := canonicalLabelsKeyLen(ls)
			if err := transient.reserve(keyLen); err != nil {
				return nil, nil, err
			}
			key := canonicalLabelsKey(ls)
			acc, exists := byCanonical[key]
			if !exists {
				if err := transient.reserve(byCanonicalEntryBytes); err != nil {
					return nil, nil, err
				}
				acc = &filteredAcc{labels: ls}
				byCanonical[key] = acc
			} else {
				retained.releasePartial(labelsHeapBytes(ls))
				transient.releasePartial(keyLen)
			}
			localMap[localID] = acc
			continue
		}

		acc, exists := localMap[localID]
		if !exists {
			return nil, nil, fmt.Errorf("%w: frame references unknown localID %d", errCorruptSpool, localID)
		}
		if acc == nil {
			if err := legacySkipSpoolFramePayload(br, tag); err != nil {
				return nil, nil, err
			}
			continue
		}

		// Re-inject tag + localID? Better: decode payload directly for matching
		// series using a tiny helper without allocating for skipped series.
		switch tag {
		case spoolTagFloat:
			var payload [spoolFloatFrameBytes - 5]byte
			if _, err := io.ReadFull(br, payload[:]); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
			}
			ts := int64(binary.LittleEndian.Uint64(payload[0:8])) //nolint:gosec // int64 timestamp bit pattern
			if ts < mint || ts > maxt {
				continue
			}
			acc.hasInWindow = true
			if !includeObs {
				continue
			}
			obs := csgObservation{
				Kind:        csgObsFloat,
				TimestampMs: ts,
				Value:       math.Float64frombits(binary.LittleEndian.Uint64(payload[8:16])),
			}
			if err := appendFilteredObs(&acc.obs, obs, &appendOrd, transient); err != nil {
				return nil, nil, err
			}

		case spoolTagFloatST:
			var payload [spoolFloatSTFrameBytes - 5]byte
			if _, err := io.ReadFull(br, payload[:]); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
			}
			ts := int64(binary.LittleEndian.Uint64(payload[0:8])) //nolint:gosec // int64 timestamp bit pattern
			if ts < mint || ts > maxt {
				continue
			}
			acc.hasInWindow = true
			if !includeObs {
				continue
			}
			obs := csgObservation{
				Kind:             csgObsFloat,
				TimestampMs:      ts,
				StartTimestampMs: int64(binary.LittleEndian.Uint64(payload[8:16])), //nolint:gosec // int64 timestamp bit pattern
				Value:            math.Float64frombits(binary.LittleEndian.Uint64(payload[16:24])),
			}
			if err := appendFilteredObs(&acc.obs, obs, &appendOrd, transient); err != nil {
				return nil, nil, err
			}

		case spoolTagHist:
			obs, err := readHistPayload(br, &buf, retained, includeObs, mint, maxt)
			if err != nil {
				return nil, nil, err
			}
			if obs.Kind == 0 {
				continue
			}
			acc.hasInWindow = true
			if !includeObs {
				continue
			}
			if err := appendFilteredObs(&acc.obs, obs, &appendOrd, transient); err != nil {
				return nil, nil, err
			}

		case spoolTagExemplar:
			var fixed [18]byte
			if _, err := io.ReadFull(br, fixed[:]); err != nil {
				return nil, nil, fmt.Errorf("%w: %w", errCorruptSpool, err)
			}
			ts := int64(binary.LittleEndian.Uint64(fixed[0:8])) //nolint:gosec // int64 timestamp bit pattern
			val := math.Float64frombits(binary.LittleEndian.Uint64(fixed[8:16]))
			count := binary.LittleEndian.Uint16(fixed[16:18])
			if int(count) > config.MaxExemplarLabels {
				return nil, nil, fmt.Errorf("%w: exemplar label count %d exceeds cap %d", errCorruptSpool, count, config.MaxExemplarLabels)
			}
			if ts < mint || ts > maxt || !includeObs {
				if ts >= mint && ts <= maxt {
					acc.hasInWindow = true
				}
				for range count {
					nLen, err := readStreamUint32(br, &buf)
					if err != nil {
						return nil, nil, err
					}
					if nLen > spoolMaxStringBytes {
						return nil, nil, fmt.Errorf("%w: string length %d exceeds cap", errCorruptSpool, nLen)
					}
					if err := discardExact(br, int64(nLen)); err != nil {
						return nil, nil, err
					}
					vLen, err := readStreamUint32(br, &buf)
					if err != nil {
						return nil, nil, err
					}
					if vLen > spoolMaxStringBytes {
						return nil, nil, fmt.Errorf("%w: string length %d exceeds cap", errCorruptSpool, vLen)
					}
					if err := discardExact(br, int64(vLen)); err != nil {
						return nil, nil, err
					}
				}
				continue
			}
			ls, err := readStreamLabels(br, count, config.MaxExemplarLabels, &buf, &scratch, transient, retained)
			if err != nil {
				return nil, nil, err
			}
			acc.hasInWindow = true
			ex := csgExemplar{
				TimestampMs: ts,
				Value:       val,
				Labels:      ls,
			}
			switch {
			case acc.exemplar == nil:
				if err := retained.reserve(int64(unsafe.Sizeof(csgExemplar{}))); err != nil {
					return nil, nil, err
				}
				acc.exemplar = &ex
			case ex.TimestampMs >= acc.exemplar.TimestampMs:
				oldLabelBytes := labelsHeapBytes(acc.exemplar.Labels)
				*acc.exemplar = ex
				retained.releasePartial(oldLabelBytes)
			default:
				retained.releasePartial(labelsHeapBytes(ex.Labels))
			}

		default:
			return nil, nil, fmt.Errorf("%w: unknown spool frame tag %d", errCorruptSpool, tag)
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	transient.releasePartial(readerScratchBytes + int64(cap(scratch)) + int64(len(localMap))*localMapEntryBytes)
	scratch = nil

	nonEmptyCount := 0
	for _, acc := range byCanonical {
		if !acc.hasInWindow {
			retained.releasePartial(labelsHeapBytes(acc.labels))
			continue
		}
		nonEmptyCount++
	}
	if nonEmptyCount == 0 {
		transient.release()
		committed = true
		return nil, retained.releaseFunc(), nil
	}

	outCountU32, err := checkedUint32(nonEmptyCount)
	if err != nil {
		return nil, nil, limit.ErrPoolLimitExceeded
	}
	if err := retained.reserveSlice(outCountU32, unsafe.Sizeof(csgSeriesInput{})); err != nil {
		return nil, nil, err
	}
	out := make([]csgSeriesInput, 0, nonEmptyCount)

	for _, acc := range byCanonical {
		if !acc.hasInWindow {
			continue
		}
		var deduped []csgObservation
		if includeObs {
			obsCap := cap(acc.obs)
			deduped, err = sortAndDedupObservations(acc.obs, retained)
			if err != nil {
				return nil, nil, err
			}
			acc.obs = nil
			if obsCap > 0 {
				transient.releasePartial(int64(obsCap) * int64(unsafe.Sizeof(orderedSpoolObs{})))
			}
		}
		out = append(out, csgSeriesInput{
			Labels:       acc.labels,
			Observations: deduped,
			Exemplar:     acc.exemplar,
		})
	}
	sortSeriesInputs(out)
	transient.release()
	committed = true
	return out, retained.releaseFunc(), nil
}

// legacySkipSpoolFramePayload reproduces the pre-#102 skipSpoolFramePayload,
// whose own scratch array escaped and cost one heap allocation per skipped
// frame, so the legacy leg of the benchmark keeps its original cost.
func legacySkipSpoolFramePayload(br *bufio.Reader, tag uint8) error {
	var buf [8]byte
	return skipSpoolFramePayload(br, tag, &buf)
}
