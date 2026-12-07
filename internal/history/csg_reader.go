// SPDX-License-Identifier: Apache-2.0

package history

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sync"
	"unsafe"

	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/limit"
)

func readFullAt(r io.ReaderAt, dst []byte, off int64) error {
	if len(dst) == 0 {
		return nil
	}
	if off < 0 {
		return fmt.Errorf("%w: negative read offset %d", errCorruptSegment, off)
	}
	total := 0
	for total < len(dst) {
		n, err := r.ReadAt(dst[total:], off+int64(total))
		total += n
		if err != nil {
			if total == len(dst) && errors.Is(err, io.EOF) {
				return nil
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return fmt.Errorf("%w: truncated read at offset %d: %w", errCorruptSegment, off, err)
			}
			return err
		}
		if n == 0 {
			return fmt.Errorf("%w: zero-byte read at offset %d", errCorruptSegment, off)
		}
	}
	return nil
}

// openCSGEnvelope reads ONLY the 16-byte header and 36-byte footer via
// io.ReaderAt (no mmap, no TOC or postings decompression) and validates the
// structural envelope of a .csg v1 segment.
func openCSGEnvelope(r io.ReaderAt, fileSize int64) (csgEnvelope, error) {
	if r == nil {
		return csgEnvelope{}, fmt.Errorf("%w: nil reader", errCorruptSegment)
	}
	if fileSize < csgHeaderSize+csgFooterSize {
		return csgEnvelope{}, fmt.Errorf("%w: file size %d smaller than header+footer", errCorruptSegment, fileSize)
	}

	var hdr [csgHeaderSize]byte
	if err := readFullAt(r, hdr[:], 0); err != nil {
		return csgEnvelope{}, err
	}
	if [4]byte(hdr[0:4]) != csgMagic {
		return csgEnvelope{}, fmt.Errorf("%w: invalid header magic", errCorruptSegment)
	}
	version := binary.LittleEndian.Uint16(hdr[4:6])
	if version != csgVersion {
		return csgEnvelope{}, fmt.Errorf("%w: unsupported csg version %d", errCorruptSegment, version)
	}
	flags := binary.LittleEndian.Uint16(hdr[6:8])
	if flags&^csgFlagL1 != 0 {
		return csgEnvelope{}, fmt.Errorf("%w: unknown csg flags 0x%x", errCorruptSegment, flags)
	}
	segmentSeq := binary.LittleEndian.Uint64(hdr[8:16])

	var ftr [csgFooterSize]byte
	if err := readFullAt(r, ftr[:], fileSize-csgFooterSize); err != nil {
		return csgEnvelope{}, err
	}
	if [4]byte(ftr[32:36]) != csgMagic {
		return csgEnvelope{}, fmt.Errorf("%w: invalid footer magic", errCorruptSegment)
	}

	tocOff := binary.LittleEndian.Uint64(ftr[0:8])
	tocLen := binary.LittleEndian.Uint32(ftr[8:12])
	tocCRC := binary.LittleEndian.Uint32(ftr[12:16])
	postOff := binary.LittleEndian.Uint64(ftr[16:24])
	postLen := binary.LittleEndian.Uint32(ftr[24:28])
	postCRC := binary.LittleEndian.Uint32(ftr[28:32])

	dataEnd := uint64(fileSize - csgFooterSize) //nolint:gosec // fileSize >= csgHeaderSize+csgFooterSize verified above
	if err := validateSectionRange("postings", postOff, postLen, csgHeaderSize, dataEnd, csgMaxSectionCompressedBytes); err != nil {
		return csgEnvelope{}, err
	}
	if err := validateSectionRange("toc", tocOff, tocLen, csgHeaderSize, dataEnd, csgMaxSectionCompressedBytes); err != nil {
		return csgEnvelope{}, err
	}
	if postOff+uint64(postLen) > tocOff {
		return csgEnvelope{}, fmt.Errorf("%w: overlapping postings and toc sections", errCorruptSegment)
	}

	return csgEnvelope{
		segmentSeq: segmentSeq,
		flags:      flags,
		tocOff:     tocOff,
		tocLen:     tocLen,
		tocCRC:     tocCRC,
		postOff:    postOff,
		postLen:    postLen,
		postCRC:    postCRC,
		fileSize:   fileSize,
	}, nil
}

func validateSectionRange(name string, off uint64, length uint32, minOff, maxEnd, maxCompressed uint64) error {
	if length == 0 {
		return fmt.Errorf("%w: empty %s section", errCorruptSegment, name)
	}
	if uint64(length) > maxCompressed {
		return fmt.Errorf("%w: %s compressed section length %d exceeds cap %d", errCorruptSegment, name, length, maxCompressed)
	}
	if off < minOff || off > maxEnd || uint64(length) > maxEnd-off {
		return fmt.Errorf("%w: %s section [%d, +%d) out of bounds [%d, %d)", errCorruptSegment, name, off, length, minOff, maxEnd)
	}
	return nil
}

func makeMemRelease(mem *limit.BytePool, sessionID string, n int64) func() {
	if mem == nil || n <= 0 {
		return func() {}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			mem.Release(sessionID, n)
		})
	}
}

func mulInt64Checked(a, b uint64) (int64, error) {
	if a == 0 || b == 0 {
		return 0, nil
	}
	if a > uint64(math.MaxInt64)/b {
		return 0, fmt.Errorf("allocation size overflow: %d * %d", a, b)
	}
	return int64(a * b), nil //nolint:gosec // bounded <= math.MaxInt64 above
}

type poolReservation struct {
	pool      *limit.BytePool
	sessionID string
	held      int64
}

func (r *poolReservation) reserve(n int64) error {
	if r == nil || r.pool == nil || n <= 0 {
		return nil
	}
	if err := r.pool.TryAcquire(r.sessionID, n); err != nil {
		return err
	}
	r.held += n
	return nil
}

func (r *poolReservation) reserveSlice(count uint32, elemSize uintptr) error {
	if r == nil || r.pool == nil || count == 0 || elemSize == 0 {
		return nil
	}
	n, err := mulInt64Checked(uint64(count), uint64(elemSize))
	if err != nil {
		return limit.ErrPoolLimitExceeded
	}
	return r.reserve(n)
}

func (r *poolReservation) reserveString(n uint32) error {
	if r == nil || r.pool == nil || n == 0 {
		return nil
	}
	return r.reserve(int64(n))
}

func (r *poolReservation) release() {
	if r != nil && r.pool != nil && r.held > 0 {
		r.pool.Release(r.sessionID, r.held)
		r.held = 0
	}
}

func (r *poolReservation) releaseFunc() func() {
	if r == nil || r.pool == nil || r.held <= 0 {
		return func() {}
	}
	pool := r.pool
	sessionID := r.sessionID
	held := r.held
	r.held = 0
	return makeMemRelease(pool, sessionID, held)
}

func readAndDecodeSection(
	readRange func(dst []byte, off int64) error,
	fileSize int64,
	name string,
	off uint64,
	length uint32,
	expectedCRC uint32,
	maxDecoded int,
	pool *zstdCodecPool,
	mem *limit.BytePool,
	sessionID string,
) ([]byte, func(), error) {
	if maxDecoded < 0 {
		return nil, nil, fmt.Errorf("%w: negative max decoded limit %d", errCorruptSegment, maxDecoded)
	}
	maxCompressed := uint64(maxDecoded) + csgMaxSectionCompressedSlop
	if fileSize < csgHeaderSize+csgFooterSize {
		return nil, nil, fmt.Errorf("%w: invalid file size %d", errCorruptSegment, fileSize)
	}
	dataEnd := uint64(fileSize - csgFooterSize) //nolint:gosec // checked above
	if err := validateSectionRange(name, off, length, csgHeaderSize, dataEnd, maxCompressed); err != nil {
		return nil, nil, err
	}
	readOff, err := checkedInt64FromUint64(off)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %s offset: %w", errCorruptSegment, name, err)
	}

	compBytes := int64(length)
	if mem != nil {
		if err := mem.TryAcquire(sessionID, compBytes); err != nil {
			return nil, nil, err
		}
	}
	comp := make([]byte, length)
	if err := readRange(comp, readOff); err != nil {
		if mem != nil {
			mem.Release(sessionID, compBytes)
		}
		return nil, nil, err
	}
	if crc32.Checksum(comp, csgCRC32CTable) != expectedCRC {
		if mem != nil {
			mem.Release(sessionID, compBytes)
		}
		return nil, nil, fmt.Errorf("%w: %s crc32c mismatch", errCorruptSegment, name)
	}

	raw, decRelease, err := pool.decodeBounded(comp, maxDecoded, mem, sessionID)
	if mem != nil {
		mem.Release(sessionID, compBytes)
	}
	if err != nil {
		return nil, nil, err
	}
	return raw, decRelease, nil
}

type binReader struct {
	b []byte
}

func (r *binReader) remaining() int {
	return len(r.b)
}

func (r *binReader) readUint8() (uint8, error) {
	if len(r.b) < 1 {
		return 0, fmt.Errorf("%w: unexpected end of section", errCorruptSegment)
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v, nil
}

func (r *binReader) readUint32() (uint32, error) {
	if len(r.b) < 4 {
		return 0, fmt.Errorf("%w: unexpected end of section", errCorruptSegment)
	}
	v := binary.LittleEndian.Uint32(r.b[:4])
	r.b = r.b[4:]
	return v, nil
}

func (r *binReader) readInt32() (int32, error) {
	u, err := r.readUint32()
	if err != nil {
		return 0, err
	}
	return int32(u), nil //nolint:gosec // intentional two's-complement bit conversion
}

func (r *binReader) readUint64() (uint64, error) {
	if len(r.b) < 8 {
		return 0, fmt.Errorf("%w: unexpected end of section", errCorruptSegment)
	}
	v := binary.LittleEndian.Uint64(r.b[:8])
	r.b = r.b[8:]
	return v, nil
}

func (r *binReader) readInt64() (int64, error) {
	u, err := r.readUint64()
	if err != nil {
		return 0, err
	}
	return int64(u), nil //nolint:gosec // intentional two's-complement bit conversion
}

func (r *binReader) checkAvailable(n uint32) error {
	if uint64(n) > uint64(len(r.b)) {
		return fmt.Errorf("%w: section truncated reading %d bytes", errCorruptSegment, n)
	}
	return nil
}

func (r *binReader) readBytes(n uint32) ([]byte, error) {
	if err := r.checkAvailable(n); err != nil {
		return nil, err
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out, nil
}

func (r *binReader) readString(n uint32) (string, error) {
	b, err := r.readBytes(n)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func checkSliceCount(count uint32, minEntryBytes uint64, remaining int) error {
	if count == 0 {
		return nil
	}
	if remaining < 0 {
		return fmt.Errorf("%w: negative remaining bytes", errCorruptSegment)
	}
	rem := uint64(remaining)
	if uint64(count) > rem/minEntryBytes {
		return fmt.Errorf("%w: entry count %d exceeds section size", errCorruptSegment, count)
	}
	return nil
}

// readTOC lazily reads, CRC32C-verifies, Zstd-decompresses (<= 4 MiB), and
// validates the Metric Directory TOC of a .csg v1 segment via io.ReaderAt.
func readTOC(r io.ReaderAt, env csgEnvelope, pool *zstdCodecPool, mem *limit.BytePool, sessionID string) (*csgTOC, func(), error) {
	return readTOCWithReader(func(dst []byte, off int64) error {
		return readFullAt(r, dst, off)
	}, env, pool, mem, sessionID)
}

func readTOCWithReader(
	readRange func(dst []byte, off int64) error,
	env csgEnvelope,
	pool *zstdCodecPool,
	mem *limit.BytePool,
	sessionID string,
) (*csgTOC, func(), error) {
	raw, rawRelease, err := readAndDecodeSection(
		readRange, env.fileSize, "toc",
		env.tocOff, env.tocLen, env.tocCRC,
		csgMaxSectionReadBytes, pool, mem, sessionID,
	)
	if err != nil {
		return nil, nil, err
	}

	res := poolReservation{pool: mem, sessionID: sessionID}
	toc, err := parseTOC(raw, env, &res)
	rawRelease()
	if err != nil {
		res.release()
		return nil, nil, err
	}
	return toc, res.releaseFunc(), nil
}

func parseTOC(raw []byte, env csgEnvelope, res *poolReservation) (*csgTOC, error) {
	br := binReader{b: raw}
	metricCount, err := br.readUint32()
	if err != nil {
		return nil, err
	}
	if err := checkSliceCount(metricCount, csgTOCMetricFixedBytes+1, br.remaining()); err != nil {
		return nil, err
	}
	if err := res.reserve(int64(unsafe.Sizeof(csgTOC{}))); err != nil {
		return nil, err
	}
	if err := res.reserveSlice(metricCount, unsafe.Sizeof(csgTOCMetric{})); err != nil {
		return nil, err
	}

	metrics := make([]csgTOCMetric, metricCount)
	var prevName string
	for i := range metricCount {
		nameLen, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		if nameLen == 0 {
			return nil, fmt.Errorf("%w: empty metric name in toc", errCorruptSegment)
		}
		if err := br.checkAvailable(nameLen); err != nil {
			return nil, err
		}
		if err := res.reserveString(nameLen); err != nil {
			return nil, err
		}
		name, err := br.readString(nameLen)
		if err != nil {
			return nil, err
		}
		if i > 0 && name <= prevName {
			return nil, fmt.Errorf("%w: unsorted metric names in toc", errCorruptSegment)
		}
		prevName = name

		minTS, err := br.readInt64()
		if err != nil {
			return nil, err
		}
		maxTS, err := br.readInt64()
		if err != nil {
			return nil, err
		}
		if minTS > maxTS {
			return nil, fmt.Errorf("%w: toc metric minTS > maxTS", errCorruptSegment)
		}
		seriesCount, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		sbCount, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		if seriesCount > 0 && sbCount == 0 {
			return nil, fmt.Errorf("%w: toc metric has series without sub-blocks", errCorruptSegment)
		}
		if err := checkSliceCount(sbCount, csgSubBlockRefDiskBytes, br.remaining()); err != nil {
			return nil, err
		}
		if err := res.reserveSlice(sbCount, unsafe.Sizeof(csgSubBlockRef{})); err != nil {
			return nil, err
		}

		subBlocks := make([]csgSubBlockRef, sbCount)
		for j := range sbCount {
			subIdxOff, err := br.readUint64()
			if err != nil {
				return nil, err
			}
			subIdxLen, err := br.readUint32()
			if err != nil {
				return nil, err
			}
			subIdxCRC, err := br.readUint32()
			if err != nil {
				return nil, err
			}
			chunksOff, err := br.readUint64()
			if err != nil {
				return nil, err
			}
			chunksLen, err := br.readUint64()
			if err != nil {
				return nil, err
			}

			if chunksOff < csgHeaderSize || chunksOff > env.postOff || chunksLen > env.postOff-chunksOff {
				return nil, fmt.Errorf("%w: sub-block chunks range out of bounds", errCorruptSegment)
			}
			chunksEnd := chunksOff + chunksLen
			if err := validateSectionRange("sub-index", subIdxOff, subIdxLen, chunksEnd, env.postOff, csgMaxSectionCompressedBytes); err != nil {
				return nil, err
			}

			subBlocks[j] = csgSubBlockRef{
				subIdxOff: subIdxOff,
				subIdxLen: subIdxLen,
				subIdxCRC: subIdxCRC,
				chunksOff: chunksOff,
				chunksLen: chunksLen,
			}
		}

		metrics[i] = csgTOCMetric{
			name:        name,
			minTS:       minTS,
			maxTS:       maxTS,
			seriesCount: seriesCount,
			subBlocks:   subBlocks,
		}
	}

	if br.remaining() != 0 {
		return nil, fmt.Errorf("%w: trailing %d bytes in toc", errCorruptSegment, br.remaining())
	}
	return &csgTOC{metrics: metrics}, nil
}

// readPostings lazily reads, CRC32C-verifies, Zstd-decompresses (<= 4 MiB),
// and validates the Tier-1 inverted postings section via io.ReaderAt.
// Pass metricCount >= 0 when the segment's exact metric count is known (0
// validates that no metric ordinals appear), or < 0 when unknown.
func readPostings(r io.ReaderAt, env csgEnvelope, metricCount int, pool *zstdCodecPool, mem *limit.BytePool, sessionID string) (*csgPostings, func(), error) {
	return readPostingsWithReader(func(dst []byte, off int64) error {
		return readFullAt(r, dst, off)
	}, env, metricCount, pool, mem, sessionID)
}

func readPostingsWithReader(
	readRange func(dst []byte, off int64) error,
	env csgEnvelope,
	metricCount int,
	pool *zstdCodecPool,
	mem *limit.BytePool,
	sessionID string,
) (*csgPostings, func(), error) {
	raw, rawRelease, err := readAndDecodeSection(
		readRange, env.fileSize, "postings",
		env.postOff, env.postLen, env.postCRC,
		csgMaxSectionReadBytes, pool, mem, sessionID,
	)
	if err != nil {
		return nil, nil, err
	}

	res := poolReservation{pool: mem, sessionID: sessionID}
	postings, err := parsePostings(raw, metricCount, &res)
	rawRelease()
	if err != nil {
		res.release()
		return nil, nil, err
	}
	return postings, res.releaseFunc(), nil
}

func readMetricOrds(br *binReader, count uint32, metricCount int, res *poolReservation) ([]uint32, error) {
	if err := checkSliceCount(count, 4, br.remaining()); err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, nil
	}
	if err := res.reserveSlice(count, unsafe.Sizeof(uint32(0))); err != nil {
		return nil, err
	}
	ords := make([]uint32, count)
	for i := range count {
		ord, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		if metricCount >= 0 && uint64(ord) >= uint64(metricCount) {
			return nil, fmt.Errorf("%w: posting metricOrd %d >= metricCount %d", errCorruptSegment, ord, metricCount)
		}
		if i > 0 && ord <= ords[i-1] {
			return nil, fmt.Errorf("%w: unsorted posting metricOrds", errCorruptSegment)
		}
		ords[i] = ord
	}
	return ords, nil
}

func parsePostings(raw []byte, metricCount int, res *poolReservation) (*csgPostings, error) {
	br := binReader{b: raw}
	flags, err := br.readUint8()
	if err != nil {
		return nil, err
	}
	if flags&^csgPostingsFlagTruncated != 0 {
		return nil, fmt.Errorf("%w: unknown postings flags 0x%x", errCorruptSegment, flags)
	}
	labelCount, err := br.readUint32()
	if err != nil {
		return nil, err
	}
	if err := checkSliceCount(labelCount, 10, br.remaining()); err != nil {
		return nil, err
	}
	if err := res.reserve(int64(unsafe.Sizeof(csgPostings{}))); err != nil {
		return nil, err
	}
	if err := res.reserveSlice(labelCount, unsafe.Sizeof(csgPostingsLabel{})); err != nil {
		return nil, err
	}

	out := make([]csgPostingsLabel, labelCount)
	var prevName string
	for i := range labelCount {
		nameLen, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		if nameLen == 0 {
			return nil, fmt.Errorf("%w: empty label name in postings", errCorruptSegment)
		}
		if err := br.checkAvailable(nameLen); err != nil {
			return nil, err
		}
		if err := res.reserveString(nameLen); err != nil {
			return nil, err
		}
		name, err := br.readString(nameLen)
		if err != nil {
			return nil, err
		}
		if i > 0 && name <= prevName {
			return nil, fmt.Errorf("%w: unsorted label names in postings", errCorruptSegment)
		}
		prevName = name

		mode, err := br.readUint8()
		if err != nil {
			return nil, err
		}
		if mode != csgPostingsModeNameOnly && mode != csgPostingsModeWithValues && mode != csgPostingsModeAllMetrics {
			return nil, fmt.Errorf("%w: invalid postings mode %d", errCorruptSegment, mode)
		}

		ordCount, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		if mode == csgPostingsModeAllMetrics && ordCount != 0 {
			return nil, fmt.Errorf("%w: all-metrics posting carries explicit ordinals", errCorruptSegment)
		}
		ords, err := readMetricOrds(&br, ordCount, metricCount, res)
		if err != nil {
			return nil, err
		}

		var vals []csgPostingsValue
		if mode == csgPostingsModeWithValues {
			valCount, err := br.readUint32()
			if err != nil {
				return nil, err
			}
			if err := checkSliceCount(valCount, 8, br.remaining()); err != nil {
				return nil, err
			}
			if err := res.reserveSlice(valCount, unsafe.Sizeof(csgPostingsValue{})); err != nil {
				return nil, err
			}
			vals = make([]csgPostingsValue, valCount)
			var prevVal string
			for j := range valCount {
				valLen, err := br.readUint32()
				if err != nil {
					return nil, err
				}
				if err := br.checkAvailable(valLen); err != nil {
					return nil, err
				}
				if err := res.reserveString(valLen); err != nil {
					return nil, err
				}
				val, err := br.readString(valLen)
				if err != nil {
					return nil, err
				}
				if j > 0 && val <= prevVal {
					return nil, fmt.Errorf("%w: unsorted label values in postings", errCorruptSegment)
				}
				prevVal = val

				vOrdCount, err := br.readUint32()
				if err != nil {
					return nil, err
				}
				vOrds, err := readMetricOrds(&br, vOrdCount, metricCount, res)
				if err != nil {
					return nil, err
				}
				vals[j] = csgPostingsValue{
					value:      val,
					metricOrds: vOrds,
				}
			}
		}

		out[i] = csgPostingsLabel{
			name:       name,
			mode:       mode,
			metricOrds: ords,
			values:     vals,
		}
	}

	if br.remaining() != 0 {
		return nil, fmt.Errorf("%w: trailing %d bytes in postings", errCorruptSegment, br.remaining())
	}
	return &csgPostings{
		truncated: flags&csgPostingsFlagTruncated != 0,
		labels:    out,
	}, nil
}

// readSubIndex lazily reads, CRC32C-verifies, Zstd-decompresses (<= 4 MiB),
// and validates one metric sub-block's symbol table and series descriptors.
func readSubIndex(r io.ReaderAt, env csgEnvelope, ref csgSubBlockRef, pool *zstdCodecPool, mem *limit.BytePool, sessionID string) (*csgSubIndex, func(), error) {
	return readSubIndexWithReader(func(dst []byte, off int64) error {
		return readFullAt(r, dst, off)
	}, env, ref, pool, mem, sessionID)
}

func readSubIndexWithReader(
	readRange func(dst []byte, off int64) error,
	env csgEnvelope,
	ref csgSubBlockRef,
	pool *zstdCodecPool,
	mem *limit.BytePool,
	sessionID string,
) (*csgSubIndex, func(), error) {
	if ref.chunksOff < csgHeaderSize || ref.chunksOff > env.postOff || ref.chunksLen > env.postOff-ref.chunksOff {
		return nil, nil, fmt.Errorf("%w: sub-block chunks range out of bounds", errCorruptSegment)
	}
	if err := validateSectionRange("sub-index", ref.subIdxOff, ref.subIdxLen, ref.chunksOff+ref.chunksLen, env.postOff, csgMaxSectionCompressedBytes); err != nil {
		return nil, nil, err
	}

	raw, rawRelease, err := readAndDecodeSection(
		readRange, env.fileSize, "sub-index",
		ref.subIdxOff, ref.subIdxLen, ref.subIdxCRC,
		csgMaxSectionReadBytes, pool, mem, sessionID,
	)
	if err != nil {
		return nil, nil, err
	}

	res := poolReservation{pool: mem, sessionID: sessionID}
	subIdx, err := parseSubIndex(raw, ref, &res)
	rawRelease()
	if err != nil {
		res.release()
		return nil, nil, err
	}
	return subIdx, res.releaseFunc(), nil
}

func parseSubIndex(raw []byte, ref csgSubBlockRef, res *poolReservation) (*csgSubIndex, error) {
	br := binReader{b: raw}

	if err := res.reserve(int64(unsafe.Sizeof(csgSubIndex{}))); err != nil {
		return nil, err
	}

	// 1. Local symbol table.
	symCount, err := br.readUint32()
	if err != nil {
		return nil, err
	}
	slabLen, err := br.readUint32()
	if err != nil {
		return nil, err
	}
	if err := checkSliceCount(symCount, 8, br.remaining()); err != nil {
		return nil, err
	}
	if err := res.reserveSlice(symCount, unsafe.Sizeof(csgSymbolSpan{})); err != nil {
		return nil, err
	}
	symSpans := make([]csgSymbolSpan, symCount)
	for i := range symCount {
		off, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		length, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		if off > slabLen || length > slabLen-off {
			return nil, fmt.Errorf("%w: symbol %d span [%d, +%d) exceeds slab %d", errCorruptSegment, i, off, length, slabLen)
		}
		symSpans[i] = csgSymbolSpan{off: off, len: length}
	}
	if err := br.checkAvailable(slabLen); err != nil {
		return nil, err
	}
	if err := res.reserveString(slabLen); err != nil {
		return nil, err
	}
	symSlab, err := br.readString(slabLen)
	if err != nil {
		return nil, err
	}
	for i := uint32(1); i < symCount; i++ {
		prev := symSlab[symSpans[i-1].off : symSpans[i-1].off+symSpans[i-1].len]
		cur := symSlab[symSpans[i].off : symSpans[i].off+symSpans[i].len]
		if cur <= prev {
			return nil, fmt.Errorf("%w: unsorted local symbol table in sub-index", errCorruptSegment)
		}
	}

	// 2. Fixed-width series descriptors.
	seriesCount, err := br.readUint32()
	if err != nil {
		return nil, err
	}
	if err := checkSliceCount(seriesCount, csgSeriesDescDiskBytes, br.remaining()); err != nil {
		return nil, err
	}
	if err := res.reserveSlice(seriesCount, unsafe.Sizeof(csgSeriesDesc{})); err != nil {
		return nil, err
	}
	series := make([]csgSeriesDesc, seriesCount)
	for i := range seriesCount {
		lastTS, err := br.readInt64()
		if err != nil {
			return nil, err
		}
		labelOff, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		labelLen, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		chunkOff, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		chunkLen, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		exIdx, err := br.readInt32()
		if err != nil {
			return nil, err
		}
		series[i] = csgSeriesDesc{
			lastTimestampMs: lastTS,
			labelOff:        labelOff,
			labelLen:        labelLen,
			chunkOff:        chunkOff,
			chunkLen:        chunkLen,
			exemplarIdx:     exIdx,
		}
	}

	// 3. Flat label symID pairs.
	totalLabelPairs, err := br.readUint32()
	if err != nil {
		return nil, err
	}
	if err := checkSliceCount(totalLabelPairs, 8, br.remaining()); err != nil {
		return nil, err
	}
	if err := res.reserveSlice(totalLabelPairs, unsafe.Sizeof(csgLabelSym{})); err != nil {
		return nil, err
	}
	labelSyms := make([]csgLabelSym, totalLabelPairs)
	for i := range totalLabelPairs {
		nameSym, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		valSym, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		if nameSym >= symCount || valSym >= symCount {
			return nil, fmt.Errorf("%w: label symbol ID out of bounds", errCorruptSegment)
		}
		labelSyms[i] = csgLabelSym{nameSym: nameSym, valSym: valSym}
	}

	// 4. Flat chunk descriptors.
	totalChunks, err := br.readUint32()
	if err != nil {
		return nil, err
	}
	if err := checkSliceCount(totalChunks, csgChunkDescDiskBytes, br.remaining()); err != nil {
		return nil, err
	}
	if err := res.reserveSlice(totalChunks, unsafe.Sizeof(csgChunkDesc{})); err != nil {
		return nil, err
	}
	chunks := make([]csgChunkDesc, totalChunks)
	for i := range totalChunks {
		encRaw, err := br.readUint8()
		if err != nil {
			return nil, err
		}
		enc := chunkenc.Encoding(encRaw)
		if !isSupportedCSGEncoding(enc) {
			return nil, fmt.Errorf("%w: invalid chunk encoding %d", errCorruptSegment, encRaw)
		}
		off, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		length, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		minTS, err := br.readInt64()
		if err != nil {
			return nil, err
		}
		maxTS, err := br.readInt64()
		if err != nil {
			return nil, err
		}
		if uint64(length) < uint64(minChunkHeaderBytes(enc)) { //nolint:gosec // minChunkHeaderBytes is a small positive constant
			return nil, fmt.Errorf("%w: chunk length %d below minimum header size", errCorruptSegment, length)
		}
		if uint64(off) > ref.chunksLen || uint64(length) > ref.chunksLen-uint64(off) {
			return nil, fmt.Errorf("%w: chunk [%d, +%d) exceeds sub-block chunksLen %d", errCorruptSegment, off, length, ref.chunksLen)
		}
		if minTS > maxTS {
			return nil, fmt.Errorf("%w: chunk minTS > maxTS", errCorruptSegment)
		}
		chunks[i] = csgChunkDesc{
			enc:   enc,
			off:   off,
			len:   length,
			minTS: minTS,
			maxTS: maxTS,
		}
	}

	// 5. Flat exemplars and exemplar label symID pairs.
	exemplarCount, err := br.readUint32()
	if err != nil {
		return nil, err
	}
	if err := checkSliceCount(exemplarCount, csgExemplarDescDiskSize, br.remaining()); err != nil {
		return nil, err
	}
	if err := res.reserveSlice(exemplarCount, unsafe.Sizeof(csgExemplarDesc{})); err != nil {
		return nil, err
	}
	exemplars := make([]csgExemplarDesc, exemplarCount)
	for i := range exemplarCount {
		ts, err := br.readInt64()
		if err != nil {
			return nil, err
		}
		valBits, err := br.readUint64()
		if err != nil {
			return nil, err
		}
		lOff, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		lLen, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		exemplars[i] = csgExemplarDesc{
			timestampMs: ts,
			value:       math.Float64frombits(valBits),
			labelOff:    lOff,
			labelLen:    lLen,
		}
	}

	totalExLabelPairs, err := br.readUint32()
	if err != nil {
		return nil, err
	}
	if err := checkSliceCount(totalExLabelPairs, 8, br.remaining()); err != nil {
		return nil, err
	}
	if err := res.reserveSlice(totalExLabelPairs, unsafe.Sizeof(csgLabelSym{})); err != nil {
		return nil, err
	}
	exLabelSyms := make([]csgLabelSym, totalExLabelPairs)
	for i := range totalExLabelPairs {
		nameSym, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		valSym, err := br.readUint32()
		if err != nil {
			return nil, err
		}
		if nameSym >= symCount || valSym >= symCount {
			return nil, fmt.Errorf("%w: exemplar label symbol ID out of bounds", errCorruptSegment)
		}
		exLabelSyms[i] = csgLabelSym{nameSym: nameSym, valSym: valSym}
	}

	if br.remaining() != 0 {
		return nil, fmt.Errorf("%w: trailing %d bytes in sub-index", errCorruptSegment, br.remaining())
	}

	// Cross-validate series and exemplar slice bounds.
	for i, ex := range exemplars {
		if ex.labelOff > totalExLabelPairs || ex.labelLen > totalExLabelPairs-ex.labelOff {
			return nil, fmt.Errorf("%w: exemplar %d label slice out of bounds", errCorruptSegment, i)
		}
	}
	for i, s := range series {
		if s.labelLen == 0 || s.labelOff > totalLabelPairs || s.labelLen > totalLabelPairs-s.labelOff {
			return nil, fmt.Errorf("%w: series %d label slice out of bounds", errCorruptSegment, i)
		}
		if s.chunkOff > totalChunks || s.chunkLen > totalChunks-s.chunkOff {
			return nil, fmt.Errorf("%w: series %d chunk slice out of bounds", errCorruptSegment, i)
		}
		if s.exemplarIdx < -1 || (s.exemplarIdx >= 0 && uint32(s.exemplarIdx) >= exemplarCount) {
			return nil, fmt.Errorf("%w: series %d exemplar index %d out of bounds", errCorruptSegment, i, s.exemplarIdx)
		}
		// Validate strictly ascending label names within each series.
		for j := uint32(1); j < s.labelLen; j++ {
			prevSym := labelSyms[s.labelOff+j-1].nameSym
			curSym := labelSyms[s.labelOff+j].nameSym
			if curSym <= prevSym {
				return nil, fmt.Errorf("%w: series %d labels not strictly sorted", errCorruptSegment, i)
			}
		}
	}

	return &csgSubIndex{
		symSpans:       symSpans,
		symSlab:        symSlab,
		series:         series,
		labelSyms:      labelSyms,
		chunks:         chunks,
		exemplars:      exemplars,
		exemplarLabels: exLabelSyms,
	}, nil
}

// readChunkBytes reads one raw chunkenc payload via io.ReaderAt with optional
// BytePool accounting.
func readChunkBytes(r io.ReaderAt, env csgEnvelope, ref csgSubBlockRef, desc csgChunkDesc, mem *limit.BytePool, sessionID string) ([]byte, func(), error) {
	return readChunkBytesWithReader(func(dst []byte, off int64) error {
		return readFullAt(r, dst, off)
	}, env, ref, desc, mem, sessionID)
}

func readChunkBytesWithReader(
	readRange func(dst []byte, off int64) error,
	env csgEnvelope,
	ref csgSubBlockRef,
	desc csgChunkDesc,
	mem *limit.BytePool,
	sessionID string,
) ([]byte, func(), error) {
	readOff, _, err := validateChunkRange(env, ref, desc)
	if err != nil {
		return nil, nil, err
	}

	nBytes := int64(desc.len)
	if mem != nil {
		if err := mem.TryAcquire(sessionID, nBytes); err != nil {
			return nil, nil, err
		}
	}
	buf := make([]byte, desc.len)
	if err := readRange(buf, readOff); err != nil {
		if mem != nil {
			mem.Release(sessionID, nBytes)
		}
		return nil, nil, err
	}
	return buf, makeMemRelease(mem, sessionID, nBytes), nil
}

// validateChunkRange checks one chunk descriptor against its sub-block and the
// file bounds, returning the chunk's absolute file offset and the absolute end
// of the sub-block's chunk section (a safe read-ahead limit).
func validateChunkRange(env csgEnvelope, ref csgSubBlockRef, desc csgChunkDesc) (readOff, chunksEnd int64, err error) {
	if !isSupportedCSGEncoding(desc.enc) {
		return 0, 0, fmt.Errorf("%w: unsupported chunk encoding %d", errCorruptSegment, desc.enc)
	}
	if uint64(desc.len) < uint64(minChunkHeaderBytes(desc.enc)) { //nolint:gosec // minChunkHeaderBytes is a small positive constant
		return 0, 0, fmt.Errorf("%w: chunk length %d below minimum header size", errCorruptSegment, desc.len)
	}
	if ref.chunksOff < csgHeaderSize || ref.chunksOff > env.postOff || ref.chunksLen > env.postOff-ref.chunksOff {
		return 0, 0, fmt.Errorf("%w: sub-block chunks range out of bounds", errCorruptSegment)
	}
	if uint64(desc.off) > ref.chunksLen || uint64(desc.len) > ref.chunksLen-uint64(desc.off) {
		return 0, 0, fmt.Errorf("%w: chunk range exceeds sub-block", errCorruptSegment)
	}
	absOff := ref.chunksOff + uint64(desc.off)
	if env.fileSize < csgHeaderSize+csgFooterSize {
		return 0, 0, fmt.Errorf("%w: invalid file size %d", errCorruptSegment, env.fileSize)
	}
	dataEnd := uint64(env.fileSize - csgFooterSize) //nolint:gosec // checked above
	if absOff > dataEnd || uint64(desc.len) > dataEnd-absOff {
		return 0, 0, fmt.Errorf("%w: chunk range exceeds file bounds", errCorruptSegment)
	}
	readOff, err = checkedInt64FromUint64(absOff)
	if err != nil {
		return 0, 0, fmt.Errorf("%w: chunk offset: %w", errCorruptSegment, err)
	}
	// chunksOff + chunksLen <= postOff < fileSize, so the end fits as well.
	end := min(ref.chunksOff+ref.chunksLen, dataEnd)
	chunksEnd, err = checkedInt64FromUint64(end)
	if err != nil {
		return 0, 0, fmt.Errorf("%w: chunk section end: %w", errCorruptSegment, err)
	}
	return readOff, chunksEnd, nil
}

// Chunk read-ahead: series-major ReadChunks across many segments (one call per
// series, each touching every segment) would otherwise cycle through more
// segments than the 8-FD LRU holds, reopening a file and issuing one pread per
// chunk for every series. Each segment instead keeps one accounted read-ahead
// window over its current sub-block's chunk section; series are stored in the
// same canonical order queries read them, so consecutive series hit the window.
const (
	// chunkReadaheadBudgetBytes caps all read-ahead windows of one snapshot.
	chunkReadaheadBudgetBytes = 2 << 20
	// chunkWindowMaxBytes caps one segment's window when few segments are pinned.
	chunkWindowMaxBytes = 64 << 10
	// chunkWindowMinBytes disables read-ahead when the per-segment share is too
	// small to batch more than a handful of chunks.
	chunkWindowMinBytes = 4 << 10
)

// chunkWindowBytesFor returns the per-segment read-ahead window size for a
// snapshot pinning segments sealed segments, keeping segments x window within
// chunkReadaheadBudgetBytes, or 0 to disable read-ahead.
func chunkWindowBytesFor(segments int) int {
	if segments <= 0 {
		return 0
	}
	w := min(chunkReadaheadBudgetBytes/segments, chunkWindowMaxBytes)
	if w < chunkWindowMinBytes {
		return 0
	}
	return w
}

// chunkWindow is one segment's read-ahead buffer, charged to the query pool
// that filled it until it is replaced, dropped, or the reader closes.
type chunkWindow struct {
	off     int64
	buf     []byte
	release func()
}

// csgSegmentSource locates an immutable .csg file confined to a verified os.Root.
type csgSegmentSource struct {
	id      uint64
	root    *os.Root
	relPath string
	env     csgEnvelope
}

type openCSGEntry struct {
	id   uint64
	file *os.File
}

// segmentReader is a query-scoped io.ReaderAt handle manager capped at
// maxOpenFDs (default config.QueryMaxOpenFDs = 8) simultaneous open .csg files.
// Evicted file descriptors are closed strictly before opening the replacement
// handle, and Close releases every remaining descriptor deterministically.
type segmentReader struct {
	mu         sync.Mutex
	maxOpenFDs int
	zstdPool   *zstdCodecPool
	mem        *limit.BytePool
	sessionID  string

	entries   []openCSGEntry // LRU at index 0, MRU at back; len <= maxOpenFDs
	openCount int
	peakOpen  int
	opens     int // total file opens over the reader's lifetime (LRU misses)
	decodes   int // total Zstd index section decodes (TOC, postings, sub-index)
	closed    bool

	chunkWindowBytes int                     // per-segment read-ahead size; 0 disables
	windows          map[uint64]*chunkWindow // keyed by csgSegmentSource.id
}

func newSegmentReader(maxOpenFDs int, zstdPool *zstdCodecPool, mem *limit.BytePool, sessionID string) *segmentReader {
	if maxOpenFDs <= 0 {
		maxOpenFDs = config.QueryMaxOpenFDs
	}
	if zstdPool == nil {
		zstdPool = defaultZstdPool
	}
	return &segmentReader{
		maxOpenFDs: maxOpenFDs,
		zstdPool:   zstdPool,
		mem:        mem,
		sessionID:  sessionID,
		entries:    make([]openCSGEntry, 0, maxOpenFDs),
	}
}

func (sr *segmentReader) openHandleLocked(src csgSegmentSource) (*os.File, error) {
	if sr.closed {
		return nil, os.ErrClosed
	}
	if src.root == nil || src.relPath == "" {
		return nil, fmt.Errorf("%w: empty segment source", errCorruptSegment)
	}

	for i, e := range sr.entries {
		if e.id == src.id {
			if i < len(sr.entries)-1 {
				copy(sr.entries[i:], sr.entries[i+1:])
				sr.entries[len(sr.entries)-1] = e
			}
			return e.file, nil
		}
	}

	// Evict and close LRU handle strictly before opening the next handle so
	// open FDs never exceed maxOpenFDs even transiently.
	if len(sr.entries) >= sr.maxOpenFDs {
		evicted := sr.entries[0]
		copy(sr.entries, sr.entries[1:])
		sr.entries = sr.entries[:len(sr.entries)-1]
		sr.openCount--
		_ = evicted.file.Close()
	}

	f, err := src.root.Open(src.relPath)
	if err != nil {
		return nil, err
	}
	sr.entries = append(sr.entries, openCSGEntry{id: src.id, file: f})
	sr.openCount++
	sr.opens++
	if sr.openCount > sr.peakOpen {
		sr.peakOpen = sr.openCount
	}
	return f, nil
}

func (sr *segmentReader) readAt(src csgSegmentSource, dst []byte, off int64) error {
	sr.mu.Lock()
	defer sr.mu.Unlock()

	f, err := sr.openHandleLocked(src)
	if err != nil {
		return err
	}
	return readFullAt(f, dst, off)
}

func (sr *segmentReader) readEnvelope(src csgSegmentSource) (csgEnvelope, error) {
	sr.mu.Lock()
	defer sr.mu.Unlock()

	f, err := sr.openHandleLocked(src)
	if err != nil {
		return csgEnvelope{}, err
	}
	fileSize := src.env.fileSize
	if fileSize == 0 {
		fi, err := f.Stat()
		if err != nil {
			return csgEnvelope{}, err
		}
		fileSize = fi.Size()
	}
	return openCSGEnvelope(f, fileSize)
}

func (sr *segmentReader) readTOC(src csgSegmentSource) (*csgTOC, func(), error) {
	return sr.readTOCWithMem(src, sr.mem, sr.sessionID)
}

func (sr *segmentReader) readTOCWithMem(src csgSegmentSource, mem *limit.BytePool, sessionID string) (*csgTOC, func(), error) {
	sr.countDecode()
	return readTOCWithReader(func(dst []byte, off int64) error {
		return sr.readAt(src, dst, off)
	}, src.env, sr.zstdPool, mem, sessionID)
}

func (sr *segmentReader) readPostings(src csgSegmentSource, metricCount int) (*csgPostings, func(), error) {
	return sr.readPostingsWithMem(src, metricCount, sr.mem, sr.sessionID)
}

func (sr *segmentReader) readPostingsWithMem(src csgSegmentSource, metricCount int, mem *limit.BytePool, sessionID string) (*csgPostings, func(), error) {
	sr.countDecode()
	return readPostingsWithReader(func(dst []byte, off int64) error {
		return sr.readAt(src, dst, off)
	}, src.env, metricCount, sr.zstdPool, mem, sessionID)
}

func (sr *segmentReader) readSubIndex(src csgSegmentSource, ref csgSubBlockRef) (*csgSubIndex, func(), error) {
	return sr.readSubIndexWithMem(src, ref, sr.mem, sr.sessionID)
}

func (sr *segmentReader) readSubIndexWithMem(src csgSegmentSource, ref csgSubBlockRef, mem *limit.BytePool, sessionID string) (*csgSubIndex, func(), error) {
	sr.countDecode()
	return readSubIndexWithReader(func(dst []byte, off int64) error {
		return sr.readAt(src, dst, off)
	}, src.env, ref, sr.zstdPool, mem, sessionID)
}

func (sr *segmentReader) readChunkBytes(src csgSegmentSource, ref csgSubBlockRef, desc csgChunkDesc) ([]byte, func(), error) {
	return sr.readChunkBytesWithMem(src, ref, desc, sr.mem, sr.sessionID)
}

// readChunkBytesWithMem reads one raw chunk payload into a freshly allocated
// buffer charged to mem. With a non-nil mem and read-ahead enabled, the bytes
// come from the segment's read-ahead window (refilled as needed) rather than a
// dedicated pread; without mem no unaccounted window is ever held.
func (sr *segmentReader) readChunkBytesWithMem(src csgSegmentSource, ref csgSubBlockRef, desc csgChunkDesc, mem *limit.BytePool, sessionID string) ([]byte, func(), error) {
	if mem == nil {
		return readChunkBytesWithReader(func(dst []byte, off int64) error {
			return sr.readAt(src, dst, off)
		}, src.env, ref, desc, mem, sessionID)
	}
	readOff, chunksEnd, err := validateChunkRange(src.env, ref, desc)
	if err != nil {
		return nil, nil, err
	}
	nBytes := int64(desc.len)
	if err := mem.TryAcquire(sessionID, nBytes); err != nil {
		// Read-ahead is opportunistic: give its bytes back before failing
		// a read that the pool could otherwise satisfy.
		if !sr.dropChunkWindows() {
			return nil, nil, err
		}
		if err := mem.TryAcquire(sessionID, nBytes); err != nil {
			return nil, nil, err
		}
	}
	buf := make([]byte, desc.len)
	if err := sr.readChunkInto(src, buf, readOff, chunksEnd, mem, sessionID); err != nil {
		mem.Release(sessionID, nBytes)
		return nil, nil, err
	}
	return buf, makeMemRelease(mem, sessionID, nBytes), nil
}

// readChunkInto fills dst from the absolute offset readOff, serving it from
// the segment's read-ahead window when that window covers it, otherwise
// refilling the window with up to chunkWindowBytes of the sub-block's chunk
// section (never past chunksEnd). When the window cannot be charged to mem,
// it falls back to a direct pread.
func (sr *segmentReader) readChunkInto(src csgSegmentSource, dst []byte, readOff, chunksEnd int64, mem *limit.BytePool, sessionID string) error {
	sr.mu.Lock()
	defer sr.mu.Unlock()

	n := int64(len(dst))
	if w := sr.windows[src.id]; w != nil && readOff >= w.off && readOff+n <= w.off+int64(len(w.buf)) {
		copy(dst, w.buf[readOff-w.off:])
		return nil
	}

	f, err := sr.openHandleLocked(src)
	if err != nil {
		return err
	}

	winLen := min(int64(sr.chunkWindowBytes), chunksEnd-readOff)
	if winLen <= n {
		return readFullAt(f, dst, readOff)
	}
	if old := sr.windows[src.id]; old != nil {
		delete(sr.windows, src.id)
		old.release()
	}
	if err := mem.TryAcquire(sessionID, winLen); err != nil {
		return readFullAt(f, dst, readOff)
	}
	win := make([]byte, winLen)
	if err := readFullAt(f, win, readOff); err != nil {
		mem.Release(sessionID, winLen)
		return err
	}
	if sr.windows == nil {
		sr.windows = make(map[uint64]*chunkWindow)
	}
	sr.windows[src.id] = &chunkWindow{off: readOff, buf: win, release: makeMemRelease(mem, sessionID, winLen)}
	copy(dst, win)
	return nil
}

// dropChunkWindows releases every read-ahead window, reporting whether any
// pool bytes were returned.
func (sr *segmentReader) dropChunkWindows() bool {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	return sr.dropChunkWindowsLocked()
}

func (sr *segmentReader) dropChunkWindowsLocked() bool {
	dropped := len(sr.windows) > 0
	for id, w := range sr.windows {
		delete(sr.windows, id)
		w.release()
	}
	return dropped
}

func (sr *segmentReader) openFDCount() int {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	return sr.openCount
}

func (sr *segmentReader) countDecode() {
	sr.mu.Lock()
	sr.decodes++
	sr.mu.Unlock()
}

// ioStats returns the total file opens and Zstd index section decodes so far.
func (sr *segmentReader) ioStats() (opens, decodes int) {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	return sr.opens, sr.decodes
}

func (sr *segmentReader) peakOpenFDs() int {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	return sr.peakOpen
}

// Close deterministically closes every open .csg file descriptor owned by sr.
// Close is idempotent.
func (sr *segmentReader) Close() error {
	sr.mu.Lock()
	defer sr.mu.Unlock()

	if sr.closed {
		return nil
	}
	sr.closed = true
	sr.dropChunkWindowsLocked()
	var firstErr error
	for _, e := range sr.entries {
		if err := e.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	sr.entries = nil
	sr.openCount = 0
	return firstErr
}
