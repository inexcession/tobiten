// Package lzma2 implements the LZMA2 decompressor.
package lzma2

import (
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/ulikunitz/xz/lzma"
)

const (
	// DefaultMaxDictCap is the default upper bound for an LZMA2 dictionary (256 MiB).
	DefaultMaxDictCap = 256 << 20
	// MaxModelBytes conservatively covers the worst-case LZMA literal probability
	// table (LC=8, LP=4 -> (0x300<<12)*2 = 6 MiB) plus fixed state, because LZMA2
	// chunk headers supply LC/LP/PB inside the stream rather than 7z properties.
	MaxModelBytes uint64 = (0x300<<12)*2 + 4<<10
)

type readCloser struct {
	c io.Closer
	r io.Reader
}

var (
	// ErrDictLimit indicates a declared LZMA2 dictionary/model exceeds the configured limit.
	ErrDictLimit = errors.New("lzma2: dictionary size exceeds limit")

	errAlreadyClosed          = errors.New("lzma2: already closed")
	errNeedOneReader          = errors.New("lzma2: need exactly one reader")
	errInsufficientProperties = errors.New("lzma2: not enough properties")
	errInvalidProperties      = errors.New("lzma2: invalid properties")
)

func (rc *readCloser) Close() error {
	if rc.c == nil || rc.r == nil {
		return errAlreadyClosed
	}

	err := rc.c.Close()
	rc.c, rc.r = nil, nil

	if err != nil {
		return fmt.Errorf("lzma2: error closing: %w", err)
	}

	return nil
}

func (rc *readCloser) Read(p []byte) (int, error) {
	if rc.r == nil {
		return 0, errAlreadyClosed
	}

	n, err := rc.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		err = fmt.Errorf("lzma2: error reading: %w", err)
	}

	return n, err
}

// ParseProperties validates 1-byte 7z LZMA2 properties and returns the declared
// dictionary capacity without overflowing 32-bit or signed integers.
func ParseProperties(p []byte) (uint64, error) {
	if len(p) != 1 {
		return 0, errInsufficientProperties
	}

	if p[0] > 40 {
		return 0, errInvalidProperties
	}

	if p[0] == 40 {
		return math.MaxUint32, nil
	}

	return uint64(2|(p[0]&1)) << (uint(p[0])/2 + 11), nil
}

// NewReader returns a new LZMA2 io.ReadCloser bounded by DefaultMaxDictCap.
func NewReader(p []byte, s uint64, readers []io.ReadCloser) (io.ReadCloser, error) {
	return NewReaderWithLimit(p, s, readers, DefaultMaxDictCap)
}

// NewReaderWithLimit returns a new LZMA2 io.ReadCloser enforcing maxTotalBytes
// across dictionary, worst-case literal model, and fixed state before
// constructing the underlying decoder.
func NewReaderWithLimit(p []byte, _ uint64, readers []io.ReadCloser, maxTotalBytes uint64) (io.ReadCloser, error) {
	if len(readers) != 1 {
		return nil, errNeedOneReader
	}

	dictCap, err := ParseProperties(p)
	if err != nil {
		return nil, err
	}

	if MaxModelBytes > maxTotalBytes || dictCap > maxTotalBytes-MaxModelBytes || dictCap > uint64(math.MaxInt) {
		return nil, fmt.Errorf("%w: %d + %d > %d", ErrDictLimit, dictCap, MaxModelBytes, maxTotalBytes)
	}

	config := lzma.Reader2Config{
		DictCap: int(dictCap), //nolint:gosec
	}

	if err := config.Verify(); err != nil {
		return nil, fmt.Errorf("lzma2: error verifying config: %w", err)
	}

	lr, err := config.NewReader2(readers[0])
	if err != nil {
		return nil, fmt.Errorf("lzma2: error creating reader: %w", err)
	}

	return &readCloser{
		c: readers[0],
		r: lr,
	}, nil
}
