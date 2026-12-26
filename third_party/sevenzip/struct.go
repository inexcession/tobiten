package sevenzip

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	iofs "io/fs"
	"path"
	"sync"
	"time"

	"github.com/bodgit/plumbing"
	"github.com/bodgit/sevenzip/internal/lzma"
	"github.com/bodgit/sevenzip/internal/lzma2"
	"github.com/bodgit/sevenzip/internal/ppmd"
	"github.com/bodgit/sevenzip/internal/util"
	"github.com/bodgit/sevenzip/internal/zstd"
)

var (
	errAlgorithm             = errors.New("sevenzip: unsupported compression algorithm")
	errInvalidWhence         = errors.New("invalid whence")
	errNegativeSeek          = errors.New("negative seek")
	errSeekBackwards         = errors.New("cannot seek backwards")
	errSeekEOF               = errors.New("cannot seek beyond EOF")
	errMultipleOutputStreams = errors.New("more than one output stream")
	errNoBoundStream         = errors.New("cannot find bound stream")
	errNoUnboundStream       = errors.New("expecting one unbound output stream")
)

// CryptoReadCloser adds a Password method to decompressors.
type CryptoReadCloser interface {
	Password(password string) error
}

type signatureHeader struct {
	Signature [6]byte
	Major     byte
	Minor     byte
	CRC       uint32
}

type startHeader struct {
	Offset uint64
	Size   uint64
	CRC    uint32
}

type packInfo struct {
	position uint64
	streams  uint64
	size     []uint64
	digest   []uint32
}

type coder struct {
	id         []byte
	in, out    uint64
	properties []byte
}

type bindPair struct {
	in, out uint64
}

type folder struct {
	in, out         uint64
	packedStreams   uint64
	coder           []*coder
	bindPair        []*bindPair
	size            []uint64
	packed          []uint64
	unpackOut       int
	unpackSizeVal   uint64
	packStreamStart int
	packByteStart   uint64
}

func (f *folder) findInBindPair(i uint64) *bindPair {
	for _, v := range f.bindPair {
		if v.in == i {
			return v
		}
	}

	return nil
}

func (f *folder) findOutBindPair(i uint64) *bindPair {
	for _, v := range f.bindPair {
		if v.out == i {
			return v
		}
	}

	return nil
}

func (f *folder) coderReader(
	readers []io.ReadCloser,
	coderIdx uint64,
	coderBudget uint64,
	password string,
	hook func(id, props []byte, size uint64, readers []io.ReadCloser, budget uint64) (io.ReadCloser, error),
) (io.ReadCloser, bool, error) {
	c := f.coder[coderIdx]

	var (
		cr  io.ReadCloser
		err error
	)

	if hook != nil {
		cr, err = hook(c.id, c.properties, f.size[coderIdx], readers, coderBudget)
	} else {
		switch {
		case bytes.Equal(c.id, methodLZMA):
			cr, err = lzma.NewReaderWithLimit(c.properties, f.size[coderIdx], readers, coderBudget)
		case bytes.Equal(c.id, methodLZMA2):
			cr, err = lzma2.NewReaderWithLimit(c.properties, f.size[coderIdx], readers, coderBudget)
		case bytes.Equal(c.id, methodPPMD):
			cr, err = ppmd.NewReaderWithLimit(c.properties, f.size[coderIdx], readers, coderBudget)
		case bytes.Equal(c.id, methodZstd):
			cr, err = zstd.NewReaderWithWindowLimit(c.properties, f.size[coderIdx], readers, coderBudget)
		default:
			dcomp := decompressor(c.id)
			if dcomp == nil {
				return nil, false, errAlgorithm
			}

			cr, err = dcomp(c.properties, f.size[coderIdx], readers)
		}
	}

	if err != nil {
		return nil, false, mapCodecLimitErr(err)
	}

	crc, ok := cr.(CryptoReadCloser)
	if ok {
		if err = crc.Password(password); err != nil {
			err = errors.Join(fmt.Errorf("sevenzip: error setting password: %w", err), cr.Close())
			return nil, true, err
		}
	}

	limit, okInt := uint64ToInt64(f.size[coderIdx])
	if !okInt {
		err = errors.Join(fmt.Errorf("%w: coder %d unpack size exceeds int64", ErrLimit, coderIdx), cr.Close())
		return nil, ok, err
	}

	return plumbing.LimitReadCloser(cr, limit), ok, nil
}

type folderReadCloser struct {
	io.ReadCloser
	h             hash.Hash
	wc            *plumbing.WriteCounter
	size          int64
	hasEncryption bool
	closeOnce     sync.Once
	closeErr      error
	onClose       func()
}

func (rc *folderReadCloser) Close() error {
	rc.closeOnce.Do(func() {
		rc.closeErr = rc.ReadCloser.Close()
		if rc.onClose != nil {
			rc.onClose()
		}
	})

	return rc.closeErr
}

func (rc *folderReadCloser) Checksum() []byte {
	return rc.h.Sum(nil)
}

func (rc *folderReadCloser) Seek(offset int64, whence int) (int64, error) {
	var newo int64

	switch whence {
	case io.SeekStart:
		newo = offset
	case io.SeekCurrent:
		newo = int64(rc.wc.Count()) + offset //nolint:gosec
	case io.SeekEnd:
		newo = rc.Size() + offset
	default:
		return 0, errInvalidWhence
	}

	if newo < 0 {
		return 0, errNegativeSeek
	}

	if uint64(newo) < rc.wc.Count() {
		return 0, errSeekBackwards
	}

	if newo > rc.Size() {
		return 0, errSeekEOF
	}

	if _, err := io.CopyN(io.Discard, rc, newo-int64(rc.wc.Count())); err != nil { //nolint:gosec
		return 0, fmt.Errorf("sevenzip: error seeking: %w", mapCodecLimitErr(err))
	}

	return newo, nil
}

func (rc *folderReadCloser) Size() int64 {
	return rc.size
}

func newFolderReadCloser(rc io.ReadCloser, size int64, hasEncryption bool, onClose func()) *folderReadCloser {
	nrc := new(folderReadCloser)
	nrc.h = crc32.NewIEEE()
	nrc.wc = new(plumbing.WriteCounter)
	nrc.ReadCloser = plumbing.TeeReadCloser(rc, io.MultiWriter(nrc.h, nrc.wc))
	nrc.size = size
	nrc.hasEncryption = hasEncryption
	nrc.onClose = onClose

	return nrc
}

func (f *folder) unpackSize() uint64 {
	if len(f.size) == 0 {
		return 0
	}

	return f.unpackSizeVal
}

type unpackInfo struct {
	folder []*folder
	digest []uint32
}

type subStreamsInfo struct {
	streams []uint64
	size    []uint64
	digest  []uint32
}

type streamsInfo struct {
	packInfo       *packInfo
	unpackInfo     *unpackInfo
	subStreamsInfo *subStreamsInfo
}

func (si *streamsInfo) Folders() int {
	if si != nil && si.unpackInfo != nil {
		return len(si.unpackInfo.folder)
	}

	return 0
}

func (si *streamsInfo) checkPackBounds(packedRegionLen uint64) error {
	if si == nil || si.unpackInfo == nil {
		return nil
	}

	if si.packInfo == nil || si.packInfo.size == nil {
		return errMissingPackInfo
	}

	if _, ok := uint64ToInt64(si.packInfo.position); !ok {
		return fmt.Errorf("%w: pack position %d exceeds int64", ErrLimit, si.packInfo.position)
	}

	if si.packInfo.position > packedRegionLen {
		return errInvalidPackedStream
	}

	avail := packedRegionLen - si.packInfo.position
	streamIdx := 0
	byteOffset := uint64(0)

	for _, f := range si.unpackInfo.folder {
		f.packStreamStart = streamIdx
		f.packByteStart = byteOffset

		for range f.packedStreams {
			if streamIdx >= len(si.packInfo.size) {
				return errPackStreamMismatch
			}

			sz := si.packInfo.size[streamIdx]
			if _, ok := uint64ToInt64(sz); !ok {
				return fmt.Errorf("%w: pack size %d exceeds int64", ErrLimit, sz)
			}

			next, ok := checkedAddUint64(byteOffset, sz)
			if !ok || next > avail {
				return errInvalidPackedStream
			}

			byteOffset = next
			streamIdx++
		}
	}

	if streamIdx != len(si.packInfo.size) {
		return errPackStreamMismatch
	}

	return nil
}

//nolint:cyclop,funlen,lll
func (si *streamsInfo) folderReader(
	r io.ReaderAt,
	folderIdx int,
	password string,
	maxDecoderBytes uint64,
	hook func(id, props []byte, size uint64, readers []io.ReadCloser, budget uint64) (io.ReadCloser, error),
	onOpen func(planBytes uint64),
	onClose func(),
) (*folderReadCloser, uint32, bool, error) {
	f := si.unpackInfo.folder[folderIdx]

	plan, err := preflightFolderDecoders(f, maxDecoderBytes)
	if err != nil {
		return nil, 0, false, err
	}

	in := make([]io.ReadCloser, f.in)
	out := make([]io.ReadCloser, f.out)
	inOwned := make([]bool, f.in)
	outOwned := make([]bool, f.out)

	cleanup := func() {
		for i := len(out) - 1; i >= 0; i-- {
			if out[i] != nil && !outOwned[i] {
				_ = out[i].Close()
			}
		}

		for i := len(in) - 1; i >= 0; i-- {
			if in[i] != nil && !inOwned[i] {
				_ = in[i].Close()
			}
		}
	}

	baseOff, ok := checkedAddUint64(si.packInfo.position, f.packByteStart)
	if !ok {
		return nil, 0, false, fmt.Errorf("%w: folder offset overflow", ErrLimit)
	}

	baseOffInt, ok := uint64ToInt64(baseOff)
	if !ok {
		return nil, 0, false, fmt.Errorf("%w: folder offset exceeds int64", ErrLimit)
	}

	offset := int64(0)

	for i, input := range f.packed {
		size, okSz := uint64ToInt64(si.packInfo.size[f.packStreamStart+i])
		if !okSz {
			cleanup()
			return nil, 0, false, fmt.Errorf("%w: pack size exceeds int64", ErrLimit)
		}

		off, okOff := checkedAddInt64(baseOffInt, offset)
		if !okOff {
			cleanup()
			return nil, 0, false, fmt.Errorf("%w: stream offset overflow", ErrLimit)
		}

		in[input] = util.NopCloser(bufio.NewReader(io.NewSectionReader(r, off, size)))

		nextOffset, okNext := checkedAddInt64(offset, size)
		if !okNext {
			cleanup()
			return nil, 0, false, fmt.Errorf("%w: stream offset overflow", ErrLimit)
		}

		offset = nextOffset
	}

	var (
		hasEncryption bool
		input, output uint64
	)

	for i, c := range f.coder {
		if c.out != 1 {
			cleanup()
			return nil, 0, hasEncryption, errMultipleOutputStreams
		}

		for j := input; j < input+c.in; j++ {
			if in[j] != nil {
				continue
			}

			bp := f.findInBindPair(j)
			if bp == nil || out[bp.out] == nil {
				cleanup()
				return nil, 0, hasEncryption, errNoBoundStream
			}

			in[j] = out[bp.out]
			inOwned[j] = true // owned by out[bp.out], never double-close via in[]
			outOwned[bp.out] = true
		}

		var isEncrypted bool

		out[output], isEncrypted, err = f.coderReader(in[input:input+c.in], uint64(i), plan.coderBudgets[i], password, hook)
		if err != nil {
			// Undo outOwned for inputs passed to the failed coder so cleanup
			// closes upstream readers that were never adopted by a new coder.
			for j := input; j < input+c.in; j++ {
				if bp := f.findInBindPair(j); bp != nil {
					outOwned[bp.out] = false
				}
			}

			cleanup()

			return nil, 0, hasEncryption, err
		}

		for j := input; j < input+c.in; j++ {
			inOwned[j] = true
		}

		if isEncrypted {
			hasEncryption = true
		}

		input += c.in
		output += c.out
	}

	unbound := make([]uint64, 0, f.out)

	for i := range f.out {
		if bp := f.findOutBindPair(i); bp == nil {
			unbound = append(unbound, i)
		}
	}

	if len(unbound) != 1 || out[unbound[0]] == nil {
		cleanup()
		return nil, 0, hasEncryption, errNoUnboundStream
	}

	unpackSize, ok := uint64ToInt64(f.unpackSize())
	if !ok {
		cleanup()
		return nil, 0, hasEncryption, fmt.Errorf("%w: folder unpack size exceeds int64", ErrLimit)
	}

	outOwned[unbound[0]] = true

	if onOpen != nil {
		onOpen(plan.totalBytes)
	}

	fr := newFolderReadCloser(out[unbound[0]], unpackSize, hasEncryption, onClose)

	if si.unpackInfo.digest != nil {
		return fr, si.unpackInfo.digest[folderIdx], hasEncryption, nil
	}

	return fr, 0, hasEncryption, nil
}

type filesInfo struct {
	file []FileHeader
}

type header struct {
	streamsInfo *streamsInfo
	filesInfo   *filesInfo
}

// FileHeader describes a file within a 7-zip file.
type FileHeader struct {
	Name             string
	Created          time.Time
	Accessed         time.Time
	Modified         time.Time
	Attributes       uint32
	CRC32            uint32
	UncompressedSize uint64

	// Stream is an opaque identifier representing the compressed stream
	// that contains the file. Any File with the same value can be assumed
	// to be stored within the same stream.
	Stream int

	isEmptyStream bool
	isEmptyFile   bool
}

// FileInfo returns an [fs.FileInfo] for the FileHeader.
func (h *FileHeader) FileInfo() iofs.FileInfo {
	return headerFileInfo{h}
}

type headerFileInfo struct {
	fh *FileHeader
}

func (fi headerFileInfo) Name() string        { return path.Base(toValidName(fi.fh.Name)) }
func (fi headerFileInfo) Size() int64         { return int64(fi.fh.UncompressedSize) } //nolint:gosec
func (fi headerFileInfo) IsDir() bool         { return fi.Mode().IsDir() }
func (fi headerFileInfo) ModTime() time.Time  { return fi.fh.Modified.UTC() }
func (fi headerFileInfo) Mode() iofs.FileMode { return fi.fh.Mode() }
func (fi headerFileInfo) Type() iofs.FileMode { return fi.fh.Mode().Type() }
func (fi headerFileInfo) Sys() interface{}    { return fi.fh }

func (fi headerFileInfo) Info() (iofs.FileInfo, error) { return fi, nil }

const (
	// Unix constants. The specification doesn't mention them,
	// but these seem to be the values agreed on by tools.
	sIFMT   = 0xf000
	sIFSOCK = 0xc000
	sIFLNK  = 0xa000
	sIFREG  = 0x8000
	sIFBLK  = 0x6000
	sIFCHR  = 0x2000
	sIFDIR  = 0x4000
	sIFIFO  = 0x1000
	sISUID  = 0x800
	sISGID  = 0x400
	sISVTX  = 0x200

	msdosDir      = 0x10
	msdosReadOnly = 0x01
)

// Mode returns the permission and mode bits for the FileHeader.
func (h *FileHeader) Mode() (mode iofs.FileMode) {
	// Prefer the POSIX attributes if they're present
	if h.Attributes&0xf0000000 != 0 {
		mode = unixModeToFileMode(h.Attributes >> 16)
	} else {
		mode = msdosModeToFileMode(h.Attributes)
	}

	return
}

func msdosModeToFileMode(m uint32) (mode iofs.FileMode) {
	if m&msdosDir != 0 {
		mode = iofs.ModeDir | 0o777
	} else {
		mode = 0o666
	}

	if m&msdosReadOnly != 0 {
		mode &^= 0o222
	}

	return mode
}

//nolint:cyclop
func unixModeToFileMode(m uint32) iofs.FileMode {
	mode := iofs.FileMode(m & 0o777)

	switch m & sIFMT {
	case sIFBLK:
		mode |= iofs.ModeDevice
	case sIFCHR:
		mode |= iofs.ModeDevice | iofs.ModeCharDevice
	case sIFDIR:
		mode |= iofs.ModeDir
	case sIFIFO:
		mode |= iofs.ModeNamedPipe
	case sIFLNK:
		mode |= iofs.ModeSymlink
	case sIFREG:
		// nothing to do
	case sIFSOCK:
		mode |= iofs.ModeSocket
	}

	if m&sISGID != 0 {
		mode |= iofs.ModeSetgid
	}

	if m&sISUID != 0 {
		mode |= iofs.ModeSetuid
	}

	if m&sISVTX != 0 {
		mode |= iofs.ModeSticky
	}

	return mode
}
