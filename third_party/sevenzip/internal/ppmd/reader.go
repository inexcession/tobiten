// Package ppmd implements the PPMD filter.
package ppmd

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/stangelandcl/ppmd"
)

const (
	// DefaultMaxMemory is the default upper bound for a PPMD model heap (256 MiB).
	DefaultMaxMemory = 256 << 20
	// FixedStateBytes conservatively covers ModelPpm fixed struct tables
	// (binSumm [128][64]uint32 = 32 KiB, charMask/Ns2*/Hb2Flag, ps, See2Cont).
	FixedStateBytes uint64 = 48 << 10

	minOrder  = 2
	maxOrder  = 64
	minMemory = 1 << 11
	maxMemory = 0xFFFFFFFF - 12*3
)

var (
	// ErrMemoryLimit indicates a declared PPMD model size exceeds the configured limit.
	ErrMemoryLimit = errors.New("ppmd: memory size exceeds limit")

	errAlreadyClosed          = errors.New("ppmd: already closed")
	errNeedOneReader          = errors.New("ppmd: need exactly one reader")
	errInsufficientProperties = errors.New("ppmd: not enough properties")
	errInvalidProperties      = errors.New("ppmd: invalid properties")
	errCorruptData            = errors.New("ppmd: corrupt data")
)

type readCloser struct {
	c   io.Closer
	r   io.Reader
	err error
}

func (rc *readCloser) Close() error {
	var err error
	if rc.c != nil {
		err = rc.c.Close()
		rc.c, rc.r = nil, nil
	}

	if err != nil {
		return fmt.Errorf("ppmd: error closing: %w", err)
	}

	return nil
}

func (rc *readCloser) Read(p []byte) (n int, err error) {
	if rc.r == nil {
		return 0, errAlreadyClosed
	}

	if rc.err != nil {
		return 0, rc.err
	}

	// The decoder doesn't validate the model it builds from the compressed
	// data, so a corrupt or malicious stream can make it panic. Report that
	// as an error instead of crashing the caller.
	defer func() {
		if r := recover(); r != nil {
			n, err = 0, fmt.Errorf("%w: %v", errCorruptData, r)
			rc.err = err
		}
	}()

	n, err = rc.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		err = fmt.Errorf("ppmd: error reading: %w", err)
	}

	return n, err
}

// ParseProperties validates 5-byte 7z PPMD properties and returns the order and
// declared model memory size in bytes.
func ParseProperties(p []byte) (uint8, uint64, error) {
	if len(p) != 5 {
		return 0, 0, errInsufficientProperties
	}

	order := p[0]
	if order < minOrder || order > maxOrder {
		return 0, 0, fmt.Errorf("%w: order %d out of range", errInvalidProperties, order)
	}

	memory := uint64(binary.LittleEndian.Uint32(p[1:5]))
	if memory < minMemory || memory > maxMemory {
		return 0, 0, fmt.Errorf("%w: memory %d out of range", errInvalidProperties, memory)
	}

	return order, memory, nil
}

// NewReader returns a new PPMD io.ReadCloser bounded by DefaultMaxMemory.
func NewReader(p []byte, uncompressedSize uint64, readers []io.ReadCloser) (io.ReadCloser, error) {
	return NewReaderWithLimit(p, uncompressedSize, readers, DefaultMaxMemory)
}

// NewReaderWithLimit returns a new PPMD io.ReadCloser enforcing maxTotalBytes
// across the model heap and FixedStateBytes before allocating.
func NewReaderWithLimit(p []byte, uncompressedSize uint64, readers []io.ReadCloser, maxTotalBytes uint64) (io.ReadCloser, error) {
	if len(readers) != 1 {
		return nil, errNeedOneReader
	}

	order, memory, err := ParseProperties(p)
	if err != nil {
		return nil, err
	}

	if FixedStateBytes > maxTotalBytes || memory > maxTotalBytes-FixedStateBytes || memory > uint64(math.MaxInt) {
		return nil, fmt.Errorf("%w: %d + %d > %d", ErrMemoryLimit, memory, FixedStateBytes, maxTotalBytes)
	}

	if uncompressedSize > uint64(math.MaxInt) {
		return nil, fmt.Errorf("%w: uncompressed size %d overflows int", ErrMemoryLimit, uncompressedSize)
	}

	pr, err := ppmd.NewH7zReader(readers[0], int(order), int(memory), int(uncompressedSize)) //nolint:gosec
	if err != nil {
		return nil, fmt.Errorf("ppmd: error creating reader: %w", err)
	}

	return &readCloser{
		c: readers[0],
		r: &pr,
	}, nil
}
