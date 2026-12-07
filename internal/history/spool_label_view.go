// SPDX-License-Identifier: Apache-2.0

package history

import (
	"fmt"
	"io"
	"unsafe"

	"github.com/rknightion/cardiscope/internal/pipeline"
)

// spoolLabelView decodes one SERIES_DEF label record into buffers reused
// across records, so a filtered spool scan can validate and match a series
// without allocating or reserving BytePool bytes per record (#102).
//
// labels alias data through unsafe.String: they are valid only until the next
// read, and must never be retained, stored in a map or returned. clone copies
// them into owned memory for a series that matches.
type spoolLabelView struct {
	data     []byte
	ends     []uint32 // end offset in data of each name, then value, per label
	labels   []pipeline.LabelPair
	reserved int64 // capacity of data, ends and labels held in the scan's transient reservation
}

// read decodes count label pairs from r, enforcing the same per-string cap
// and returning the same errors as readStreamLabels. Buffer growth is
// reserved in res; steady-state reads allocate nothing.
func (v *spoolLabelView) read(r io.Reader, count uint16, buf *[8]byte, res *poolReservation) error {
	v.data = v.data[:0]
	v.ends = v.ends[:0]
	v.labels = v.labels[:0]
	if err := v.growEnds(2*int(count), res); err != nil {
		return err
	}
	for range 2 * int(count) {
		n, err := readStreamUint32(r, buf)
		if err != nil {
			return err
		}
		if n > spoolMaxStringBytes {
			return fmt.Errorf("%w: string length %d exceeds cap", errCorruptSpool, n)
		}
		if n > 0 {
			start := len(v.data)
			if err := v.growData(start+int(n), res); err != nil {
				return err
			}
			v.data = v.data[:start+int(n)]
			if _, err := io.ReadFull(r, v.data[start:]); err != nil {
				return fmt.Errorf("%w: %w", errCorruptSpool, err)
			}
		}
		// len(v.data) <= MaxLabelsPerSeries * 2 * spoolMaxStringBytes (1 GiB).
		v.ends = append(v.ends, uint32(len(v.data))) //nolint:gosec // bounded above
	}
	if err := v.growLabels(int(count), res); err != nil {
		return err
	}
	v.labels = v.labels[:count]
	var start uint32
	for i := range v.labels {
		nameEnd, valEnd := v.ends[2*i], v.ends[2*i+1]
		v.labels[i] = pipeline.LabelPair{Name: v.alias(start, nameEnd), Value: v.alias(nameEnd, valEnd)}
		start = valEnd
	}
	return nil
}

func (v *spoolLabelView) alias(start, end uint32) string {
	if start == end {
		return ""
	}
	// G103: the string aliases v.data and is only read before the next
	// read() call; see the type comment.
	return unsafe.String(&v.data[start], int(end-start)) //nolint:gosec // audited aliasing, see above
}

// clone returns an owned copy of the decoded labels, reserving exactly
// labelsHeapBytes in res, the amount readStreamLabels would have reserved.
// The strings share one backing allocation of the same total size.
func (v *spoolLabelView) clone(res *poolReservation) ([]pipeline.LabelPair, error) {
	if err := res.reserve(labelsHeapBytes(v.labels)); err != nil {
		return nil, err
	}
	backing := string(v.data)
	out := make([]pipeline.LabelPair, len(v.labels))
	var start uint32
	for i := range out {
		nameEnd, valEnd := v.ends[2*i], v.ends[2*i+1]
		out[i] = pipeline.LabelPair{Name: backing[start:nameEnd], Value: backing[nameEnd:valEnd]}
		start = valEnd
	}
	return out, nil
}

func (v *spoolLabelView) growData(need int, res *poolReservation) error {
	if need <= cap(v.data) {
		return nil
	}
	newCap := max(need, 2*cap(v.data), 256)
	if err := res.reserve(int64(newCap)); err != nil {
		return err
	}
	next := make([]byte, len(v.data), newCap)
	copy(next, v.data)
	res.releasePartial(int64(cap(v.data)))
	v.reserved += int64(newCap - cap(v.data))
	v.data = next
	return nil
}

func (v *spoolLabelView) growEnds(need int, res *poolReservation) error {
	if need <= cap(v.ends) {
		return nil
	}
	size := int64(unsafe.Sizeof(uint32(0)))
	if err := res.reserve(int64(need) * size); err != nil {
		return err
	}
	res.releasePartial(int64(cap(v.ends)) * size)
	v.reserved += int64(need-cap(v.ends)) * size
	v.ends = make([]uint32, 0, need)
	return nil
}

func (v *spoolLabelView) growLabels(need int, res *poolReservation) error {
	if need <= cap(v.labels) {
		return nil
	}
	size := int64(unsafe.Sizeof(pipeline.LabelPair{}))
	if err := res.reserve(int64(need) * size); err != nil {
		return err
	}
	res.releasePartial(int64(cap(v.labels)) * size)
	v.reserved += int64(need-cap(v.labels)) * size
	v.labels = make([]pipeline.LabelPair, 0, need)
	return nil
}
