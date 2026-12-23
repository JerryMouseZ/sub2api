package httputil

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

func TestDecodeZstdRequestPooledFrame(t *testing.T) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	raw := enc.EncodeAll(bytes.Repeat([]byte("x"), 4096), nil)
	enc.Close()
	got, err := decodeZstdRequest(context.Background(), raw, 8192)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.data) != 4096 {
		t.Fatalf("decoded length = %d", len(got.data))
	}
	got.release(context.Background())
}

func TestZstdFrameBudget(t *testing.T) {
	// Raw final blocks with explicit frame descriptors for the FCS variants.
	unknown := []byte{0x28, 0xb5, 0x2f, 0xfd, 0, 0, 9, 0, 0, 'x'}
	empty := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x20, 0, 1, 0, 0}
	one := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x20, 1, 9, 0, 0, 'x'}
	two := append(bytes.Clone(one), one...)
	spoof := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x80, 0, 0, 0, 0, 1, 9, 0, 0, 'x'}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	plain := bytes.Repeat([]byte("a"), 2<<20)
	repeated := enc.EncodeAll(plain, nil)
	floor := enc.EncodeAll(plain[:256<<10], nil)
	enc.Close()
	var h zstd.Header
	if err := h.Decode(repeated); err != nil || !h.HasFCS || h.FrameContentSize <= 64*uint64(len(repeated)) {
		t.Fatalf("invalid high expansion fixture: %+v %v", h, err)
	}
	const workspace = maxRequestZstdWindowSize
	for _, tc := range []struct {
		name          string
		raw           []byte
		limit, budget int64
		want          []byte
		failure       string
	}{
		{"unknown", unknown, 1, workspace + 512, []byte("x"), ""},
		{"zero", empty, 1, workspace + 512, nil, ""},
		{"boundary", one, 1, workspace + 1, []byte("x"), ""},
		{"oversize", []byte{0x28, 0xb5, 0x2f, 0xfd, 0x20, 2, 17, 0, 0, 'x', 'y'}, 1, 1, nil, "limit"},
		{"spoof", spoof, 16 << 20, workspace + 512, nil, "invalid"},
		{"preallocation floor", floor, 256 << 10, workspace + (256 << 10), plain[:256<<10], ""},
		{"repetitive", repeated, int64(len(plain)), 16 << 20, plain, ""},
		{"malformed", []byte("invalid"), 10, workspace, nil, "invalid"},
		{"truncated", one[:len(one)-1], 1, workspace + 1, nil, "invalid"},
		{"concatenated", two, 2, workspace + 512, []byte("xx"), ""},
		{"aggregate limit", two, 1, workspace + 512, nil, "limit"},
		{"stream limit", append(bytes.Clone(unknown), repeated...), 10, workspace + 512, nil, "limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBodyMemoryBudget(tc.budget)
			ctx, release := WithRequestBodyMemoryBudget(context.Background(), b)
			defer release()
			got, err := decodeZstdRequest(ctx, tc.raw, tc.limit)
			var maxErr *http.MaxBytesError
			switch tc.failure {
			case "limit":
				if !errors.As(err, &maxErr) || maxErr.Limit != tc.limit {
					t.Fatalf("limit error: %v", err)
				}
			case "invalid":
				if err == nil || errors.Is(err, ErrRequestBodyMemoryBudget) || errors.As(err, &maxErr) {
					t.Fatalf("expected corrupt frame error, got %v", err)
				}
			default:
				if err != nil || !bytes.Equal(got.data, tc.want) {
					t.Fatalf("decoded %d bytes: %v", len(got.data), err)
				}
			}
			if used := requestBodyBudgetUsed(b); used != int64(cap(got.data)) || (err != nil && used != 0) {
				t.Fatalf("used %d, cap %d", used, cap(got.data))
			}
			got.release(ctx)
			if used := requestBodyBudgetUsed(b); used != 0 {
				t.Fatalf("leaked %d", used)
			}
		})
	}
}

type interruptedChunkReader struct {
	first         bool
	ready, resume chan struct{}
	err           error
}

func (r *interruptedChunkReader) Read(p []byte) (int, error) {
	if !r.first {
		r.first = true
		clear(p)
		return len(p), nil
	}
	r.ready <- struct{}{}
	<-r.resume
	return 0, r.err
}

func TestPooledChunksConcurrentInterruption(t *testing.T) {
	const size = requestBodyReadMaxInitCap
	b := NewBodyMemoryBudget(6 * size)
	ready, resume := make(chan struct{}, 3), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	var releases []func()
	for _, want := range []error{context.Canceled, io.ErrUnexpectedEOF, &http.MaxBytesError{Limit: size}} {
		parent := context.Background()
		if want == context.Canceled {
			parent = ctx
		}
		child, release := WithRequestBodyMemoryBudget(parent, b)
		releases = append(releases, release)
		wg.Go(func() {
			r := &interruptedChunkReader{ready: ready, resume: resume, err: want}
			if want == context.Canceled {
				r.err = io.EOF
			}
			got, err := readRequestBodyChunksWithBudget(child, r, size, -1)
			if !errors.Is(err, want) || got.data != nil {
				t.Errorf("want %v, got %v and %d bytes", want, err, len(got.data))
			}
		})
	}
	timeout := time.After(5 * time.Second)
	for range 3 {
		select {
		case <-ready:
		case <-timeout:
			close(resume)
			wg.Wait()
			t.Fatal("readers failed to reach the second chunk")
		}
	}
	cancel()
	close(resume)
	wg.Wait()
	if used := requestBodyBudgetUsed(b); used != 0 {
		t.Errorf("leaked %d", used)
	}
	for _, release := range releases {
		release()
	}
}

func TestPooledChunkOwnership(t *testing.T) {
	const size = requestBodyReadMaxInitCap
	for _, n := range []int{size / 2, size - 1, size, size + 1} {
		src := bytes.Repeat([]byte{42}, n)
		b := NewBodyMemoryBudget(4 * size)
		ctx, release := WithRequestBodyMemoryBudget(context.Background(), b)
		got, err := readRequestBodyChunksWithBudget(ctx, bytes.NewReader(src), size, -1)
		if err != nil || requestBodyBudgetUsed(b) != int64(cap(got.data)) {
			t.Fatalf("size %d: %v, used %d", n, err, requestBodyBudgetUsed(b))
		}
		probe := requestBodyChunkPool.Get().([]byte)
		clear(probe)
		requestBodyChunkPool.Put(probe)
		if !bytes.Equal(got.data, src) {
			t.Fatalf("returned body aliased scratch at size %d", n)
		}
		release()
	}
}

func TestPooledChunkReservationFailures(t *testing.T) {
	const size = requestBodyReadMaxInitCap
	for _, tc := range []struct {
		name             string
		length, capacity int
	}{
		{"EOF probe", size, size},
		{"assembly", size + 1, 2 * size},
		{"short copy", size / 2, size},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBodyMemoryBudget(int64(tc.capacity))
			ctx, release := WithRequestBodyMemoryBudget(context.Background(), b)
			defer release()
			got, err := readRequestBodyChunksWithBudget(ctx, bytes.NewReader(make([]byte, tc.length)), size, -1)
			if !errors.Is(err, ErrRequestBodyMemoryBudget) || got.data != nil || requestBodyBudgetUsed(b) != 0 {
				t.Fatalf("got %d bytes, err %v, retained %d", len(got.data), err, requestBodyBudgetUsed(b))
			}
		})
	}
}
