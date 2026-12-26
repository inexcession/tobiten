// Package zstd implements the bounded single-threaded streaming Zstandard decompressor.
package zstd

import (
	"errors"
	"fmt"
	"io"

	"github.com/klauspost/compress/zstd"
)

const (
	// MinWindowSize is the minimum window size accepted by klauspost/compress/zstd.
	MinWindowSize = zstd.MinWindowSize
	// DefaultMaxWindowSize is the default upper bound for a Zstandard window (256 MiB).
	DefaultMaxWindowSize = 256 << 20
)

type readCloser struct {
	c io.Closer
	r *zstd.Decoder
}

var (
	// ErrWindowLimit indicates a Zstandard frame window exceeds the configured limit.
	ErrWindowLimit = errors.New("zstd: window size exceeds limit")

	errAlreadyClosed = errors.New("zstd: already closed")
	errNeedOneReader = errors.New("zstd: need exactly one reader")
)

func (rc *readCloser) Close() error {
	if rc.c == nil || rc.r == nil {
		return errAlreadyClosed
	}

	r := rc.r
	c := rc.c
	rc.r, rc.c = nil, nil

	r.Close()

	if err := c.Close(); err != nil {
		return fmt.Errorf("zstd: error closing: %w", err)
	}

	return nil
}

func (rc *readCloser) Read(p []byte) (int, error) {
	if rc.r == nil {
		return 0, errAlreadyClosed
	}

	n, err := rc.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		if errors.Is(err, zstd.ErrWindowSizeExceeded) || errors.Is(err, zstd.ErrDecoderSizeExceeded) {
			return n, fmt.Errorf("%w: %w", ErrWindowLimit, err)
		}

		err = fmt.Errorf("zstd: error reading: %w", err)
	}

	return n, err
}

// NewReader returns a bounded, single-threaded streaming Zstandard io.ReadCloser
// with DefaultMaxWindowSize.
func NewReader(p []byte, s uint64, readers []io.ReadCloser) (io.ReadCloser, error) {
	return NewReaderWithLimit(p, s, readers, DefaultMaxWindowSize)
}

// NewReaderWithLimit returns a single-threaded streaming Zstandard io.ReadCloser
// enforcing maxWindowBytes for both regular and single-segment frames.
func NewReaderWithLimit(_ []byte, _ uint64, readers []io.ReadCloser, maxWindowBytes uint64) (io.ReadCloser, error) {
	if len(readers) != 1 {
		return nil, errNeedOneReader
	}

	if maxWindowBytes < MinWindowSize {
		return nil, fmt.Errorf("%w: budget %d below minimum %d", ErrWindowLimit, maxWindowBytes, MinWindowSize)
	}

	r, err := zstd.NewReader(
		readers[0],
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxWindow(maxWindowBytes),
		zstd.WithDecoderMaxMemory(maxWindowBytes),
		zstd.WithDecodeBuffersBelow(0),
	)
	if err != nil {
		return nil, fmt.Errorf("zstd: error creating reader: %w", err)
	}

	return &readCloser{
		c: readers[0],
		r: r,
	}, nil
}
