package httputil

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"sync"

	"github.com/klauspost/compress/zstd"
)

var requestZstdDecoderPool = sync.Pool{New: func() any {
	d, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(maxRequestZstdWindowSize),
		zstd.WithDecoderMaxMemory(maxDecompressedBodySize),
		zstd.WithDecodeAllCapLimit(true),
	)
	if err != nil {
		panic(err)
	}
	return d
}}

func pooledRequestZstdDecoder() *zstd.Decoder   { return requestZstdDecoderPool.Get().(*zstd.Decoder) }
func releaseRequestZstdDecoder(d *zstd.Decoder) { d.Reset(nil); requestZstdDecoderPool.Put(d) }

func decodeZstdRequest(ctx context.Context, raw []byte, limit int64) (requestBodyBuffer, error) {
	var hdr zstd.Header
	if err := hdr.Decode(raw); err != nil {
		return requestBodyBuffer{}, err
	}
	if !hdr.SingleSegment && hdr.WindowSize > maxRequestZstdWindowSize {
		return requestBodyBuffer{}, zstd.ErrDecoderSizeExceeded
	}
	if hdr.HasFCS && hdr.FrameContentSize > uint64(limit) {
		return requestBodyBuffer{}, &http.MaxBytesError{Limit: limit}
	}
	if err := ctx.Err(); err != nil {
		return requestBodyBuffer{}, err
	}
	if err := reserveRequestBodyMemory(ctx, maxRequestZstdWindowSize); err != nil {
		return requestBodyBuffer{}, err
	}
	defer releaseRequestBodyMemory(ctx, maxRequestZstdWindowSize)
	dec := pooledRequestZstdDecoder()
	defer releaseRequestZstdDecoder(dec)

	// Only trust plausible sizes for preallocation. Limit DecodeAll to this
	// reservation so a later frame cannot trigger an unbudgeted allocation.
	size := hdr.FrameContentSize
	if hdr.HasFCS && size > 0 && size <= 16<<20 && size <= max(uint64(len(raw))*64, 256<<10) {
		if err := reserveRequestBodyMemory(ctx, int64(size)); err != nil {
			return requestBodyBuffer{}, err
		}
		data, err := dec.DecodeAll(raw, make([]byte, 0, int(size)))
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			return requestBodyBuffer{data: data, charged: int64(cap(data))}, nil
		}
		releaseRequestBodyMemory(ctx, int64(size))
		if !errors.Is(err, zstd.ErrDecoderSizeExceeded) {
			return requestBodyBuffer{}, err
		}
		// Concatenated frames can exceed the first frame's size. Replay
		// through the bounded reader to enforce the aggregate limit.
	}
	if err := dec.Reset(bytes.NewReader(raw)); err != nil {
		return requestBodyBuffer{}, err
	}
	var reader io.Reader = dec
	if limit < math.MaxInt64 {
		reader = io.LimitReader(dec, limit+1)
	}
	decoded, err := readRequestBodyChunksWithBudget(ctx, reader, requestBodyReadInitCap, -1)
	if err != nil {
		return requestBodyBuffer{}, err
	}
	if int64(len(decoded.data)) > limit {
		decoded.release(ctx)
		return requestBodyBuffer{}, &http.MaxBytesError{Limit: limit}
	}
	return decoded, nil
}
