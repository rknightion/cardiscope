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
)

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

func (p *zstdCodecPool) getDecoder() (*zstd.Decoder, error) {
	if v := p.decPool.Get(); v != nil {
		return v.(*zstd.Decoder), nil
	}
	return zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(zstdWindowSizeBytes),
		zstd.WithDecoderMaxMemory(zstdDecoderMaxMemBytes),
	)
}

func (p *zstdCodecPool) putDecoder(dec *zstd.Decoder) {
	if dec != nil {
		_ = dec.Reset(nil)
		p.decPool.Put(dec)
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
// When mem is non-nil, decoded output bytes are reserved incrementally from
// mem via TryAcquire for sessionID; the caller owns releasing the returned
// byte count (on error, all bytes reserved during decode are released).
func (p *zstdCodecPool) decodeBounded(src []byte, maxDecoded int, mem *limit.BytePool, sessionID string) ([]byte, int64, error) {
	if len(src) == 0 {
		return nil, 0, fmt.Errorf("%w: empty zstd section", errCorruptSegment)
	}
	if maxDecoded < 0 {
		return nil, 0, fmt.Errorf("%w: negative decode limit", errCorruptSegment)
	}
	if p == nil {
		p = defaultZstdPool
	}

	dec, err := p.getDecoder()
	if err != nil {
		return nil, 0, fmt.Errorf("create zstd decoder: %w", err)
	}
	defer p.putDecoder(dec)

	// bytes.NewReader does not implement klauspost's internal byter interface,
	// ensuring Reset always uses the synchronous streaming decoder rather than
	// DecodeAll's full-buffer shortcut.
	if err := dec.Reset(bytes.NewReader(src)); err != nil {
		return nil, 0, fmt.Errorf("%w: zstd reset: %w", errCorruptSegment, err)
	}

	lr := io.LimitReader(dec, int64(maxDecoded)+1)
	var (
		out      []byte
		reserved int64
		buf      [zstdDecodeChunkBytes]byte
	)
	releaseOnErr := func() {
		if mem != nil && reserved > 0 {
			mem.Release(sessionID, reserved)
			reserved = 0
		}
	}

	for {
		n, readErr := lr.Read(buf[:])
		if n > 0 {
			nextLen := len(out) + n
			if nextLen > maxDecoded {
				releaseOnErr()
				return nil, 0, fmt.Errorf("%w: zstd section exceeds %d byte limit", errCorruptSegment, maxDecoded)
			}
			if mem != nil {
				if err := mem.TryAcquire(sessionID, int64(n)); err != nil {
					releaseOnErr()
					return nil, 0, err
				}
				reserved += int64(n)
			}
			out = append(out, buf[:n]...)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			releaseOnErr()
			return nil, 0, fmt.Errorf("%w: zstd decode: %w", errCorruptSegment, readErr)
		}
	}

	return out, reserved, nil
}
