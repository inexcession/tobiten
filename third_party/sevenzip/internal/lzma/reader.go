// Package lzma implements the LZMA decompressor.
package lzma

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/ulikunitz/xz/lzma"
)

const (
	// DefaultMaxDictCap is the default upper bound for an LZMA dictionary (256 MiB).
	DefaultMaxDictCap = 256 << 20
	// MinDictCap is the minimum dictionary allocated by the underlying decoder.
	MinDictCap = lzma.MinDictCap
	// FixedStateBytes conservatively covers fixed probability tables and struct
	// state in github.com/ulikunitz/xz/lzma (state, lenCodec, repLenCodec, distCodec).
	FixedStateBytes uint64 = 4 << 10
)

type readCloser struct {
	c io.Closer
	r io.Reader
}

var (
	// ErrDictLimit indicates a declared LZMA dictionary/model exceeds the configured limit.
	ErrDictLimit = errors.New("lzma: dictionary size exceeds limit")

	errAlreadyClosed          = errors.New("lzma: already closed")
	errNeedOneReader          = errors.New("lzma: need exactly one reader")
	errInsufficientProperties = errors.New("lzma: invalid properties length")
	errInvalidProperties      = errors.New("lzma: invalid properties byte")
)

func (rc *readCloser) Close() error {
	if rc.c == nil || rc.r == nil {
		return errAlreadyClosed
	}

	err := rc.c.Close()
	rc.c, rc.r = nil, nil

	if err != nil {
		return fmt.Errorf("lzma: error closing: %w", err)
	}

	return nil
}

func (rc *readCloser) Read(p []byte) (int, error) {
	if rc.r == nil {
		return 0, errAlreadyClosed
	}

	n, err := rc.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		err = fmt.Errorf("lzma: error reading: %w", err)
	}

	return n, err
}

// ParseProperties validates 5-byte 7z LZMA properties and returns the declared
// dictionary size (at least MinDictCap if the underlying decoder clamps upward).
func ParseProperties(p []byte) (uint64, error) {
	dictSize, _, err := ParsePropertiesWithModel(p)
	return dictSize, err
}

// ParsePropertiesWithModel validates 5-byte 7z LZMA properties and returns both
// the dictionary capacity and the model/fixed-state allocation (literalCodec
// probs = (0x300 << (lc+lp)) * 2 bytes plus FixedStateBytes).
func ParsePropertiesWithModel(p []byte) (dictSize, modelBytes uint64, err error) {
	if len(p) != 5 {
		return 0, 0, errInsufficientProperties
	}

	props, err := lzma.PropertiesForCode(p[0])
	if err != nil {
		return 0, 0, fmt.Errorf("%w: %w", errInvalidProperties, err)
	}

	dictSize = uint64(binary.LittleEndian.Uint32(p[1:5]))
	if dictSize < MinDictCap {
		dictSize = MinDictCap
	}

	// ulikunitz/xz/lzma/literalcodec.go:31 allocates make([]prob, 0x300<<uint(lc+lp))
	// where prob is uint16 (2 bytes).
	litProbs := (uint64(0x300) << uint(props.LC+props.LP)) * 2
	modelBytes = litProbs + FixedStateBytes

	return dictSize, modelBytes, nil
}

// NewReader returns a new LZMA io.ReadCloser bounded by DefaultMaxDictCap.
func NewReader(p []byte, s uint64, readers []io.ReadCloser) (io.ReadCloser, error) {
	return NewReaderWithLimit(p, s, readers, DefaultMaxDictCap)
}

// NewReaderWithLimit returns a new LZMA io.ReadCloser enforcing maxTotalBytes
// across dictionary, literal probability model, and fixed state before
// constructing the underlying decoder.
func NewReaderWithLimit(p []byte, s uint64, readers []io.ReadCloser, maxTotalBytes uint64) (io.ReadCloser, error) {
	if len(readers) != 1 {
		return nil, errNeedOneReader
	}

	dictSize, modelBytes, err := ParsePropertiesWithModel(p)
	if err != nil {
		return nil, err
	}

	if modelBytes > maxTotalBytes || dictSize > maxTotalBytes-modelBytes || dictSize > uint64(math.MaxInt) {
		return nil, fmt.Errorf("%w: %d + %d > %d", ErrDictLimit, dictSize, modelBytes, maxTotalBytes)
	}

	var hdr [13]byte
	copy(hdr[0:5], p)
	binary.LittleEndian.PutUint64(hdr[5:13], s)

	cfg := lzma.ReaderConfig{
		DictCap: int(dictSize), //nolint:gosec
	}

	lr, err := cfg.NewReader(multiReader(bytes.NewReader(hdr[:]), readers[0]))
	if err != nil {
		var dictErr *lzma.ErrDictSize
		if errors.As(err, &dictErr) {
			return nil, fmt.Errorf("%w: %w", ErrDictLimit, err)
		}

		return nil, fmt.Errorf("lzma: error creating reader: %w", err)
	}

	return &readCloser{
		c: readers[0],
		r: lr,
	}, nil
}

func multiReader(b *bytes.Reader, rc io.ReadCloser) io.Reader {
	mr := io.MultiReader(b, rc)

	if br, ok := rc.(io.ByteReader); ok {
		return &multiByteReader{
			b:  b,
			br: br,
			mr: mr,
		}
	}

	return mr
}

type multiByteReader struct {
	b  *bytes.Reader
	br io.ByteReader
	mr io.Reader
}

func (m *multiByteReader) ReadByte() (b byte, err error) {
	if m.b.Len() > 0 {
		b, err = m.b.ReadByte()
	} else {
		b, err = m.br.ReadByte()
	}

	if err != nil {
		err = fmt.Errorf("lzma: error multi byte reading: %w", err)
	}

	return b, err
}

func (m *multiByteReader) Read(p []byte) (int, error) {
	n, err := m.mr.Read(p)
	if err != nil {
		err = fmt.Errorf("lzma: error multi reading: %w", err)
	}

	return n, err
}
