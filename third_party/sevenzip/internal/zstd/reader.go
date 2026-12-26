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

	// klauspost/compress@v1.21.0 single-threaded streaming low-mem allocations:
	//   ringBlock = min(windowSize, 128<<10) + 32   (blockdec.go:40-45, 165-167)
	//   history.ring = windowSize + 2*ringBlock     (history.go:97-98)
	//   blockDec.dataStorage = ringBlock            (blockdec.go:198)
	//   blockDec.literalBuf = ringBlock             (blockdec.go:370, 462-475)
	//   blockDec.dst = ringBlock + 1                (blockdec.go:212)
	//   two-pass sequence slice on arm64 when window >= 1 MiB:
	//     max nSeqs = 0x7F00 + 0xFFFF, sizeof(seqVals) = 24 (blockdec.go:558,677; seqdec.go:24; seqdec_arm64.go:18)
	maxCompressedBlockSize uint64 = 128 << 10
	compressedBlockSlack   uint64 = 32
	fixedDecoderOverhead   uint64 = 128 << 10
	twoPassMinWindow       uint64 = 1 << 20
	maxTwoPassSeqBytes     uint64 = (0x7F00 + 0xFFFF) * 24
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

// TotalBudgetForWindow returns the conservative total decoder memory required
// for a single-threaded streaming low-mem Zstandard decoder with the given window.
func TotalBudgetForWindow(window uint64) uint64 {
	ringBlock := min(window, maxCompressedBlockSize) + compressedBlockSlack
	total := window + 5*ringBlock + 1 + fixedDecoderOverhead
	if window >= twoPassMinWindow {
		total += maxTwoPassSeqBytes
	}
	return total
}

// MaxWindowForBudget solves TotalBudgetForWindow(window) <= budget for the
// largest allowable window size, failing with ErrWindowLimit when budget cannot
// accommodate MinWindowSize plus concurrent buffers, tables, and scratch.
func MaxWindowForBudget(budget uint64) (uint64, error) {
	minTotal := TotalBudgetForWindow(MinWindowSize)
	if budget < minTotal {
		return 0, fmt.Errorf("%w: budget %d below minimum %d", ErrWindowLimit, budget, minTotal)
	}

	fixedSmall := 5*compressedBlockSlack + 1 + fixedDecoderOverhead
	fixedMid := 5*(maxCompressedBlockSize+compressedBlockSlack) + 1 + fixedDecoderOverhead
	fixedLarge := fixedMid + maxTwoPassSeqBytes

	// Check from highest piecewise band down to handle the two-pass step jump at 1 MiB.
	if budget >= twoPassMinWindow+fixedLarge {
		return budget - fixedLarge, nil
	}
	if budget >= maxCompressedBlockSize+fixedMid {
		return min(budget-fixedMid, twoPassMinWindow-1), nil
	}
	return (budget - fixedSmall) / 6, nil
}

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
	return NewReaderWithWindowLimit(p, s, readers, DefaultMaxWindowSize)
}

// NewReaderWithLimit derives the maximum Zstandard window that fits within
// totalBudget (including ring, input, literal, dst, sequence, and table overhead)
// and constructs a single-threaded streaming decoder enforcing it.
func NewReaderWithLimit(p []byte, s uint64, readers []io.ReadCloser, totalBudget uint64) (io.ReadCloser, error) {
	win, err := MaxWindowForBudget(totalBudget)
	if err != nil {
		return nil, err
	}
	return NewReaderWithWindowLimit(p, s, readers, win)
}

// NewReaderWithWindowLimit returns a single-threaded streaming Zstandard
// io.ReadCloser enforcing maxWindowBytes for both regular and single-segment frames.
func NewReaderWithWindowLimit(_ []byte, _ uint64, readers []io.ReadCloser, maxWindowBytes uint64) (io.ReadCloser, error) {
	if len(readers) != 1 {
		return nil, errNeedOneReader
	}

	if maxWindowBytes < MinWindowSize {
		return nil, fmt.Errorf("%w: window %d below minimum %d", ErrWindowLimit, maxWindowBytes, MinWindowSize)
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
