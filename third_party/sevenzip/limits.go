package sevenzip

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"

	"github.com/bodgit/sevenzip/internal/lzma"
	"github.com/bodgit/sevenzip/internal/lzma2"
	"github.com/bodgit/sevenzip/internal/ppmd"
	"github.com/bodgit/sevenzip/internal/zstd"
)

const (
	// DefaultMaxNextHeaderBytes bounds the raw next header read from the archive (16 MiB).
	DefaultMaxNextHeaderBytes int64 = 16 << 20
	// DefaultMaxDecodedHeaderBytes bounds the decoded output of an encoded header (16 MiB).
	DefaultMaxDecodedHeaderBytes int64 = 16 << 20
	// DefaultMaxFiles bounds the number of file entries in an archive.
	DefaultMaxFiles uint64 = 32768
	// DefaultMaxFolders bounds the number of folders in an archive.
	DefaultMaxFolders uint64 = 32768
	// DefaultMaxPackedStreams bounds the number of packed streams in an archive.
	DefaultMaxPackedStreams uint64 = 32768
	// DefaultMaxSubStreams bounds the number of substreams across an archive.
	DefaultMaxSubStreams uint64 = 32768
	// DefaultMaxCodersPerFolder bounds the number of coders stacked in one folder.
	DefaultMaxCodersPerFolder uint64 = 16
	// DefaultMaxCoderPropertiesBytes bounds one coder's property buffer (64 KiB).
	DefaultMaxCoderPropertiesBytes uint64 = 64 << 10
	// DefaultMaxMetadataBytes bounds aggregate metadata allocations across both header stages (64 MiB).
	DefaultMaxMetadataBytes int64 = 64 << 20
	// DefaultMaxFolderDecoderBytes bounds combined declared decoder state per active folder (256 MiB).
	DefaultMaxFolderDecoderBytes uint64 = 256 << 20

	maxCoderInputsCap uint64 = 16
	propertyOverhead  uint64 = 32
	fileHeaderCost    uint64 = 128
	folderStructCost  uint64 = 128
	coderStructCost   uint64 = 64
	bindPairCost      uint64 = 16
	timeStructCost    uint64 = 24
	stringHeaderCost  uint64 = 16

	deltaStateBytes  uint64 = 256
	bcj2BufferBytes  uint64 = 64 << 10
	braFilterBytes   uint64 = 4 << 10
	deflateStateByte uint64 = 32 << 10
	bzip2StateBytes  uint64 = 900 << 10
	brotliStateBytes uint64 = 16 << 20
	lz4StateBytes    uint64 = 4 << 20
	aesStateBytes    uint64 = 4 << 10
	customCoderBytes uint64 = 4 << 10
)

// ErrLimit is returned whenever an archive header, count, offset conversion,
// metadata allocation, or folder decoder budget exceeds configured limits.
var ErrLimit = errors.New("sevenzip: allocation limit exceeded")

var (
	methodCopy    = []byte{0x00}
	methodDelta   = []byte{0x03}
	methodLZMA    = []byte{0x03, 0x01, 0x01}
	methodBCJ     = []byte{0x03, 0x03, 0x01, 0x03}
	methodBCJ2    = []byte{0x03, 0x03, 0x01, 0x1b}
	methodPPC     = []byte{0x03, 0x03, 0x02, 0x05}
	methodARM     = []byte{0x03, 0x03, 0x05, 0x01}
	methodSPARC   = []byte{0x03, 0x03, 0x08, 0x05}
	methodDeflate = []byte{0x04, 0x01, 0x08}
	methodBzip2   = []byte{0x04, 0x02, 0x02}
	methodZstd    = []byte{0x04, 0xf7, 0x11, 0x01}
	methodBrotli  = []byte{0x04, 0xf7, 0x11, 0x02}
	methodLZ4     = []byte{0x04, 0xf7, 0x11, 0x04}
	methodAES7z   = []byte{0x06, 0xf1, 0x07, 0x01}
	methodARM64   = []byte{0x0a}
	methodLZMA2   = []byte{0x21}
	methodPPMD    = []byte{0x03, 0x04, 0x01}
)

// Limits configures per-reader allocation and structural bounds.
// Zero values are filled from DefaultLimits. Negative values are rejected.
type Limits struct {
	MaxNextHeaderBytes      int64
	MaxDecodedHeaderBytes   int64
	MaxFiles                uint64
	MaxFolders              uint64
	MaxPackedStreams        uint64
	MaxSubStreams           uint64
	MaxCodersPerFolder      uint64
	MaxCoderPropertiesBytes uint64
	MaxMetadataBytes        int64
	MaxFolderDecoderBytes   uint64
}

// DefaultLimits returns the production safety limits.
func DefaultLimits() Limits {
	return Limits{
		MaxNextHeaderBytes:      DefaultMaxNextHeaderBytes,
		MaxDecodedHeaderBytes:   DefaultMaxDecodedHeaderBytes,
		MaxFiles:                DefaultMaxFiles,
		MaxFolders:              DefaultMaxFolders,
		MaxPackedStreams:        DefaultMaxPackedStreams,
		MaxSubStreams:           DefaultMaxSubStreams,
		MaxCodersPerFolder:      DefaultMaxCodersPerFolder,
		MaxCoderPropertiesBytes: DefaultMaxCoderPropertiesBytes,
		MaxMetadataBytes:        DefaultMaxMetadataBytes,
		MaxFolderDecoderBytes:   DefaultMaxFolderDecoderBytes,
	}
}

func (l Limits) normalize() (Limits, error) {
	def := DefaultLimits()
	if l.MaxNextHeaderBytes < 0 || l.MaxDecodedHeaderBytes < 0 || l.MaxMetadataBytes < 0 {
		return Limits{}, fmt.Errorf("%w: negative limit", ErrLimit)
	}
	if l.MaxNextHeaderBytes == 0 {
		l.MaxNextHeaderBytes = def.MaxNextHeaderBytes
	}
	if l.MaxDecodedHeaderBytes == 0 {
		l.MaxDecodedHeaderBytes = def.MaxDecodedHeaderBytes
	}
	if l.MaxFiles == 0 {
		l.MaxFiles = def.MaxFiles
	}
	if l.MaxFolders == 0 {
		l.MaxFolders = def.MaxFolders
	}
	if l.MaxPackedStreams == 0 {
		l.MaxPackedStreams = def.MaxPackedStreams
	}
	if l.MaxSubStreams == 0 {
		l.MaxSubStreams = def.MaxSubStreams
	}
	if l.MaxCodersPerFolder == 0 {
		l.MaxCodersPerFolder = def.MaxCodersPerFolder
	}
	if l.MaxCoderPropertiesBytes == 0 {
		l.MaxCoderPropertiesBytes = def.MaxCoderPropertiesBytes
	}
	if l.MaxMetadataBytes == 0 {
		l.MaxMetadataBytes = def.MaxMetadataBytes
	}
	if l.MaxFolderDecoderBytes == 0 {
		l.MaxFolderDecoderBytes = def.MaxFolderDecoderBytes
	}
	return l, nil
}

// Stats reports instance-owned metadata and decoder accounting for a Reader.
type Stats struct {
	MetadataBytes         int64
	LiveDecoders          int64
	PeakLiveDecoders      int64
	MaxFolderDecoderBytes uint64
}

type metaBudget struct {
	used  uint64
	limit uint64
}

func newMetaBudget(limit int64) *metaBudget {
	return &metaBudget{limit: uint64(limit)}
}

func (b *metaBudget) charge(n uint64) error {
	if b == nil {
		return nil
	}
	if n > b.limit-b.used {
		return fmt.Errorf("%w: metadata allocation %d exceeds remaining budget %d (limit %d)", ErrLimit, n, b.limit-b.used, b.limit)
	}
	b.used += n
	return nil
}

func (b *metaBudget) chargeSlice(count, elemSize uint64) error {
	total, ok := checkedMulUint64(count, elemSize)
	if !ok {
		return fmt.Errorf("%w: metadata size overflow (%d * %d)", ErrLimit, count, elemSize)
	}
	return b.charge(total)
}

func checkedAddUint64(a, b uint64) (uint64, bool) {
	sum, carry := bits.Add64(a, b, 0)
	return sum, carry == 0
}

func checkedMulUint64(a, b uint64) (uint64, bool) {
	hi, lo := bits.Mul64(a, b)
	return lo, hi == 0
}

func checkedAddInt64(a, b int64) (int64, bool) {
	if a < 0 || b < 0 || b > math.MaxInt64-a {
		return 0, false
	}
	return a + b, true
}

func uint64ToInt64(v uint64) (int64, bool) {
	if v > math.MaxInt64 {
		return 0, false
	}
	return int64(v), true
}

// limitedHeaderReader enforces both MaxDecodedHeaderBytes and MaxMetadataBytes
// on every decoded header read before bytes are buffered or parsed.
type limitedHeaderReader struct {
	r         io.Reader
	br        io.ByteReader
	maxBytes  uint64
	readBytes uint64
	budget    *metaBudget
}

func newLimitedHeaderReader(r io.Reader, maxBytes int64, budget *metaBudget) *limitedHeaderReader {
	br, _ := r.(io.ByteReader)
	return &limitedHeaderReader{
		r:        r,
		br:       br,
		maxBytes: uint64(maxBytes),
		budget:   budget,
	}
}

func (l *limitedHeaderReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	rem := l.maxBytes - l.readBytes
	if rem == 0 {
		var probe [1]byte
		n, err := l.r.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("%w: decoded header exceeds %d-byte limit", ErrLimit, l.maxBytes)
		}
		if err != nil {
			return 0, err
		}
		return 0, nil
	}
	if uint64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := l.r.Read(p)
	if n > 0 {
		l.readBytes += uint64(n)
		if berr := l.budget.charge(uint64(n)); berr != nil {
			return n, berr
		}
	}
	return n, err
}

func (l *limitedHeaderReader) ReadByte() (byte, error) {
	if l.readBytes >= l.maxBytes {
		var probe [1]byte
		n, err := l.r.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("%w: decoded header exceeds %d-byte limit", ErrLimit, l.maxBytes)
		}
		if err != nil {
			return 0, err
		}
		return 0, io.ErrNoProgress
	}

	var b byte
	var err error
	if l.br != nil {
		b, err = l.br.ReadByte()
	} else {
		var buf [1]byte
		var n int
		n, err = l.r.Read(buf[:])
		if n == 0 && err == nil {
			return 0, io.ErrNoProgress
		}
		b = buf[0]
	}
	if err != nil {
		return 0, err
	}
	l.readBytes++
	if berr := l.budget.charge(1); berr != nil {
		return 0, berr
	}
	return b, nil
}

type folderPlan struct {
	totalBytes   uint64
	coderBudgets []uint64
}

func mapCodecLimitErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrLimit) ||
		errors.Is(err, lzma.ErrDictLimit) ||
		errors.Is(err, lzma2.ErrDictLimit) ||
		errors.Is(err, ppmd.ErrMemoryLimit) ||
		errors.Is(err, zstd.ErrWindowLimit) {
		return fmt.Errorf("%w: %w", ErrLimit, err)
	}
	return err
}

func preflightFolderDecoders(f *folder, maxBytes uint64) (folderPlan, error) {
	plan := folderPlan{
		coderBudgets: make([]uint64, len(f.coder)),
	}

	var total uint64
	var zstdIndices []int

	add := func(cost uint64) error {
		next, ok := checkedAddUint64(total, cost)
		if !ok || next > maxBytes {
			return fmt.Errorf("%w: folder decoder memory %d exceeds limit %d", ErrLimit, next, maxBytes)
		}
		total = next
		return nil
	}

	for i, c := range f.coder {
		if c.out != 1 {
			return folderPlan{}, errMultipleOutputStreams
		}
		if f.size[i] > math.MaxInt64 {
			return folderPlan{}, fmt.Errorf("%w: coder %d unpack size %d exceeds int64", ErrLimit, i, f.size[i])
		}
		if decompressor(c.id) == nil {
			return folderPlan{}, errAlgorithm
		}

		switch {
		case bytes.Equal(c.id, methodCopy):
			// Zero decoder overhead.
		case bytes.Equal(c.id, methodDelta):
			if err := add(deltaStateBytes); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = deltaStateBytes
		case bytes.Equal(c.id, methodLZMA):
			dictCap, err := lzma.ParseProperties(c.properties)
			if err != nil {
				return folderPlan{}, err
			}
			if dictCap > uint64(math.MaxInt) {
				return folderPlan{}, fmt.Errorf("%w: lzma dictionary %d exceeds int", ErrLimit, dictCap)
			}
			if err := add(dictCap); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = dictCap
		case bytes.Equal(c.id, methodLZMA2):
			dictCap, err := lzma2.ParseProperties(c.properties)
			if err != nil {
				return folderPlan{}, err
			}
			if dictCap > uint64(math.MaxInt) {
				return folderPlan{}, fmt.Errorf("%w: lzma2 dictionary %d exceeds int", ErrLimit, dictCap)
			}
			if err := add(dictCap); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = dictCap
		case bytes.Equal(c.id, methodPPMD):
			_, mem, err := ppmd.ParseProperties(c.properties)
			if err != nil {
				return folderPlan{}, err
			}
			if mem > uint64(math.MaxInt) || f.size[i] > uint64(math.MaxInt) {
				return folderPlan{}, fmt.Errorf("%w: ppmd allocation exceeds int", ErrLimit)
			}
			if err := add(mem); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = mem
		case bytes.Equal(c.id, methodZstd):
			zstdIndices = append(zstdIndices, i)
		case bytes.Equal(c.id, methodBCJ2):
			if err := add(bcj2BufferBytes); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = bcj2BufferBytes
		case bytes.Equal(c.id, methodBCJ),
			bytes.Equal(c.id, methodPPC),
			bytes.Equal(c.id, methodARM),
			bytes.Equal(c.id, methodSPARC),
			bytes.Equal(c.id, methodARM64):
			if err := add(braFilterBytes); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = braFilterBytes
		case bytes.Equal(c.id, methodDeflate):
			if err := add(deflateStateByte); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = deflateStateByte
		case bytes.Equal(c.id, methodBzip2):
			if err := add(bzip2StateBytes); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = bzip2StateBytes
		case bytes.Equal(c.id, methodBrotli):
			if err := add(brotliStateBytes); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = brotliStateBytes
		case bytes.Equal(c.id, methodLZ4):
			if err := add(lz4StateBytes); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = lz4StateBytes
		case bytes.Equal(c.id, methodAES7z):
			if err := add(aesStateBytes); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = aesStateBytes
		default:
			if err := add(customCoderBytes); err != nil {
				return folderPlan{}, err
			}
			plan.coderBudgets[i] = customCoderBytes
		}
	}

	if len(zstdIndices) > 0 {
		remaining := maxBytes - total
		perZstd := remaining / uint64(len(zstdIndices))
		if perZstd < zstd.MinWindowSize {
			return folderPlan{}, fmt.Errorf("%w: remaining folder budget %d below zstd minimum window %d (across %d decoder(s))", ErrLimit, perZstd, zstd.MinWindowSize, len(zstdIndices))
		}
		for _, idx := range zstdIndices {
			plan.coderBudgets[idx] = perZstd
			total += perZstd
		}
	}

	plan.totalBytes = total
	return plan, nil
}
