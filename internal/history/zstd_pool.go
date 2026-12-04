// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/rknightion/cardiscope/internal/limit"
)

const (
	zstdWindowSizeBytes    = 128 << 10 // 128 KiB window matching .csg sub-block target
	zstdDecoderMaxMemBytes = 32 << 20  // 32 MiB hard decoder safety ceiling
	zstdDecodeChunkBytes   = 32 << 10  // 32 KiB streaming read chunk
	zstdDecodeMinGrowBytes = 4 << 10   // 4 KiB minimum multi-chunk growth capacity
)

type pooledZstdDecoder struct {
	dec *zstd.Decoder
	buf [zstdDecodeChunkBytes]byte
}

// zstdCodecPool pools low-memory single-threaded Zstd encoders and decoders
// configured with a 128 KiB window so process-wide Zstd state stays well under
// 1 MiB and spawns no background goroutines.
type zstdCodecPool struct {
	encPool sync.Pool
	decPool sync.Pool
}

var defaultZstdPool = newZstdCodecPool()

func newZstdCodecPool() *zstdCodecPool {
	return &zstdCodecPool{}
}

func (p *zstdCodecPool) getEncoder() (*zstd.Encoder, error) {
	if v := p.encPool.Get(); v != nil {
		return v.(*zstd.Encoder), nil
	}
	return zstd.NewWriter(nil,
		zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(zstdWindowSizeBytes),
	)
}

func (p *zstdCodecPool) putEncoder(enc *zstd.Encoder) {
	if enc != nil {
		p.encPool.Put(enc)
	}
}

func (p *zstdCodecPool) getDecoder() (*pooledZstdDecoder, error) {
	if v := p.decPool.Get(); v != nil {
		return v.(*pooledZstdDecoder), nil
	}
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(zstdWindowSizeBytes),
		zstd.WithDecoderMaxMemory(zstdDecoderMaxMemBytes),
	)
	if err != nil {
		return nil, err
	}
	return &pooledZstdDecoder{dec: dec}, nil
}

func (p *zstdCodecPool) putDecoder(pd *pooledZstdDecoder) {
	if pd != nil {
		_ = pd.dec.Reset(nil)
		p.decPool.Put(pd)
	}
}

// encode compresses src into a standalone Zstd frame using a pooled encoder.
func (p *zstdCodecPool) encode(src []byte) ([]byte, error) {
	if p == nil {
		p = defaultZstdPool
	}
	enc, err := p.getEncoder()
	if err != nil {
		return nil, fmt.Errorf("create zstd encoder: %w", err)
	}
	defer p.putEncoder(enc)

	out := enc.EncodeAll(src, make([]byte, 0, len(src)/2+64))
	return out, nil
}

// decodeBounded streams src through a pooled Zstd decoder while enforcing a
// strict maxDecoded byte cap so crafted Zstd memory bombs fail immediately
// with errCorruptSegment without unbounded allocation.
//
// When mem is non-nil, buffer growth reserves the full new backing capacity
// from mem via TryAcquire before allocating, immediately releases the replaced
// backing capacity via ReleasePartial after copy, and returns a release callback
// holding exact int64(cap(out)) bytes (on error, 100% of reserved bytes are
// released).
func (p *zstdCodecPool) decodeBounded(src []byte, maxDecoded int, mem *limit.BytePool, sessionID string) ([]byte, func(), error) {
	if len(src) == 0 {
		return nil, nil, fmt.Errorf("%w: empty zstd section", errCorruptSegment)
	}
	if maxDecoded < 0 {
		return nil, nil, fmt.Errorf("%w: negative decode limit", errCorruptSegment)
	}
	if p == nil {
		p = defaultZstdPool
	}

	pd, err := p.getDecoder()
	if err != nil {
		return nil, nil, fmt.Errorf("create zstd decoder: %w", err)
	}
	defer p.putDecoder(pd)

	// bytes.NewReader does not implement klauspost's internal byter interface,
	// ensuring Reset always uses the synchronous streaming decoder rather than
	// DecodeAll's full-buffer shortcut.
	if err := pd.dec.Reset(bytes.NewReader(src)); err != nil {
		return nil, nil, fmt.Errorf("%w: zstd reset: %w", errCorruptSegment, err)
	}

	lr := io.LimitReader(pd.dec, int64(maxDecoded)+1)
	var (
		out  []byte
		held int64
	)
	releaseOnErr := func() {
		if mem != nil && held > 0 {
			mem.Release(sessionID, held)
			held = 0
		}
	}

	for {
		n, readErr := lr.Read(pd.buf[:])
		if n > 0 {
			nextLen := len(out) + n
			if nextLen > maxDecoded {
				releaseOnErr()
				return nil, nil, fmt.Errorf("%w: zstd section exceeds %d byte limit", errCorruptSegment, maxDecoded)
			}
			if nextLen > cap(out) {
				var newCap int
				if errors.Is(readErr, io.EOF) {
					newCap = nextLen
				} else {
					newCap = min(max(cap(out)*2, nextLen, zstdDecodeMinGrowBytes), maxDecoded)
				}
				oldCap := int64(cap(out))
				if mem != nil {
					if err := mem.TryAcquire(sessionID, int64(newCap)); err != nil {
						releaseOnErr()
						return nil, nil, err
					}
					held += int64(newCap)
				}
				next := make([]byte, len(out), newCap)
				copy(next, out)
				out = next
				if mem != nil && oldCap > 0 {
					mem.ReleasePartial(sessionID, oldCap)
					held -= oldCap
				}
			}
			prevLen := len(out)
			out = out[:nextLen]
			copy(out[prevLen:], pd.buf[:n])
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			releaseOnErr()
			return nil, nil, fmt.Errorf("%w: zstd decode: %w", errCorruptSegment, readErr)
		}
	}

	return out, makeMemRelease(mem, sessionID, held), nil
}
