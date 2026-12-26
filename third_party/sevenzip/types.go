package sevenzip

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/bodgit/sevenzip/internal/util"
	"github.com/bodgit/windows"
)

const (
	idEnd = iota
	idHeader
	idArchiveProperties
	idAdditionalStreamsInfo
	idMainStreamsInfo
	idFilesInfo
	idPackInfo
	idUnpackInfo
	idSubStreamsInfo
	idSize
	idCRC
	idFolder
	idCodersUnpackSize
	idNumUnpackStream
	idEmptyStream
	idEmptyFile
	idAnti
	idName
	idCTime
	idATime
	idMTime
	idWinAttributes
	idComment
	idEncodedHeader
	idStartPos
	idDummy
)

var (
	errUnexpectedID           = errors.New("sevenzip: unexpected id")
	errMissingUnpackInfo      = errors.New("sevenzip: missing unpack info")
	errWrongNumberOfFilenames = errors.New("sevenzip: wrong number of filenames")
	errPropertyLength         = errors.New("sevenzip: property length mismatch")
	errDuplicateProperty      = errors.New("sevenzip: duplicate file info property")
	errUint64NonZero          = errors.New("sevenzip: uint64 value must be non-zero")
	errUint64TooLarge         = errors.New("sevenzip: uint64 value too large")
	errInvalidBindPair        = errors.New("sevenzip: invalid bind pair")
	errStreamMismatch         = errors.New("sevenzip: number of files and streams do not match")
	errMissingSubStreamSizes  = errors.New("sevenzip: missing substream sizes")
	errSubStreamSizes         = errors.New("sevenzip: substream sizes exceed folder size")
	errInvalidPackedStream    = errors.New("sevenzip: invalid packed stream")
	errMissingPackInfo        = errors.New("sevenzip: missing pack info")
	errPackStreamMismatch     = errors.New("sevenzip: number of folder and pack streams do not match")
)

func checkUint64(v uint64, nonZero bool) error {
	if nonZero && v == 0 {
		return errUint64NonZero
	}

	// Ensure the value does not exceed math.MaxInt to prevent implicit
	// conversion panics when passed to make() on 32-bit architectures,
	// and limit it to math.MaxUint32 to prevent slice allocation panics
	// on 64-bit architectures.
	if v > uint64(math.MaxInt) || v > math.MaxUint32 {
		return errUint64TooLarge
	}

	return nil
}

func checkCountLimit(v, maxCount uint64, nonZero bool, label string) error {
	if nonZero && v == 0 {
		return errUint64NonZero
	}

	if v > maxCount {
		return fmt.Errorf("%w: %s count %d exceeds limit %d", ErrLimit, label, v, maxCount)
	}

	return checkUint64(v, nonZero)
}

func readUint64(r io.ByteReader) (uint64, error) {
	b, err := r.ReadByte()
	if err != nil {
		return 0, fmt.Errorf("readUint64: ReadByte error: %w", err)
	}

	l := bits.LeadingZeros8(^b)

	var v uint64
	if l < 7 {
		v |= uint64(b&((1<<(8-l))-1)) << (8 * l)
	}

	for i := range l {
		b, err := r.ReadByte()
		if err != nil {
			return 0, fmt.Errorf("readUint64: ReadByte error: %w", err)
		}

		v |= uint64(b) << (8 * i)
	}

	return v, nil
}

// readUint64Bounded is for values that are ultimately used as the length
// argument of a slice. Fuzzing can generate lengths that will cause a panic.
func readUint64Bounded(r io.ByteReader, nonZero bool) (uint64, error) {
	v, err := readUint64(r)
	if err != nil {
		return 0, err
	}

	if err := checkUint64(v, nonZero); err != nil {
		return 0, err
	}

	return v, nil
}

func readBool(r io.ByteReader, count uint64, budget *metaBudget) ([]bool, error) {
	if err := checkUint64(count, true); err != nil {
		return nil, err
	}

	if err := budget.chargeSlice(count, 1); err != nil {
		return nil, err
	}

	defined := make([]bool, 0, count)

	var b, mask byte
	for range count {
		if mask == 0 {
			var err error

			b, err = r.ReadByte()
			if err != nil {
				return nil, fmt.Errorf("readBool: ReadByte error: %w", err)
			}

			mask = 0x80
		}

		defined = append(defined, (b&mask) != 0)
		mask >>= 1
	}

	return defined, nil
}

func readOptionalBool(r io.ByteReader, count uint64, budget *metaBudget) ([]bool, error) {
	if err := checkUint64(count, true); err != nil {
		return nil, err
	}

	all, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readOptionalBool: ReadByte error: %w", err)
	}

	if all == 0 {
		return readBool(r, count, budget)
	}

	if err := budget.chargeSlice(count, 1); err != nil {
		return nil, err
	}

	defined := make([]bool, count)
	for i := range defined {
		defined[i] = true
	}

	return defined, nil
}

func readSizes(r io.ByteReader, count uint64, budget *metaBudget) ([]uint64, error) {
	if err := checkUint64(count, true); err != nil {
		return nil, err
	}

	if err := budget.chargeSlice(count, 8); err != nil {
		return nil, err
	}

	sizes := make([]uint64, 0, count)

	for range count {
		size, err := readUint64(r)
		if err != nil {
			return nil, err
		}

		sizes = append(sizes, size)
	}

	return sizes, nil
}

func readCRC(r util.Reader, count uint64, budget *metaBudget) ([]uint32, error) {
	if err := checkUint64(count, true); err != nil {
		return nil, err
	}

	defined, err := readOptionalBool(r, count, budget)
	if err != nil {
		return nil, err
	}

	if err := budget.chargeSlice(count, 4); err != nil {
		return nil, err
	}

	crcs := make([]uint32, count)

	for i := range defined {
		if defined[i] {
			if err := binary.Read(r, binary.LittleEndian, &crcs[i]); err != nil {
				return nil, fmt.Errorf("readCRC: Read error: %w", err)
			}
		}
	}

	return crcs, nil
}

//nolint:cyclop
func readPackInfo(r util.Reader, limits Limits, budget *metaBudget) (*packInfo, error) {
	p := new(packInfo)

	var err error

	p.position, err = readUint64(r)
	if err != nil {
		return nil, err
	}

	p.streams, err = readUint64(r)
	if err != nil {
		return nil, err
	}

	if err := checkCountLimit(p.streams, limits.MaxPackedStreams, true, "packed streams"); err != nil {
		return nil, err
	}

	if err := budget.takePackedStreams(p.streams, limits.MaxPackedStreams); err != nil {
		return nil, err
	}

	id, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readPackInfo: ReadByte error: %w", err)
	}

	if id == idSize {
		if p.size, err = readSizes(r, p.streams, budget); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readPackInfo: ReadByte error: %w", err)
		}
	}

	if id == idCRC {
		if p.digest, err = readCRC(r, p.streams, budget); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readPackInfo: ReadByte error: %w", err)
		}
	}

	if id != idEnd {
		return nil, errUnexpectedID
	}

	return p, nil
}

func readCoder(r util.Reader, limits Limits, budget *metaBudget) (*coder, error) {
	if err := budget.charge(coderStructCost); err != nil {
		return nil, err
	}

	c := new(coder)

	v, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readCoder: ReadByte error: %w", err)
	}

	idLen := uint64(v & 0xf)
	if err := budget.charge(idLen); err != nil {
		return nil, err
	}

	c.id = make([]byte, idLen)
	if _, err := io.ReadFull(r, c.id); err != nil {
		return nil, fmt.Errorf("readCoder: ReadFull error: %w", err)
	}

	if v&0x10 != 0 {
		c.in, err = readUint64(r)
		if err != nil {
			return nil, err
		}

		if err := checkCountLimit(c.in, maxCoderInputsCap, true, "coder inputs"); err != nil {
			return nil, err
		}

		c.out, err = readUint64(r)
		if err != nil {
			return nil, err
		}

		if err := checkCountLimit(c.out, maxCoderInputsCap, true, "coder outputs"); err != nil {
			return nil, err
		}
	} else {
		c.in, c.out = 1, 1
	}

	if v&0x20 != 0 {
		size, err := readUint64(r)
		if err != nil {
			return nil, err
		}

		if err := checkCountLimit(size, limits.MaxCoderPropertiesBytes, true, "coder properties"); err != nil {
			return nil, err
		}

		if err := budget.charge(size); err != nil {
			return nil, err
		}

		c.properties = make([]byte, size)
		if _, err := io.ReadFull(r, c.properties); err != nil {
			return nil, fmt.Errorf("readCoder: ReadFull error: %w", err)
		}
	}

	return c, nil
}

//nolint:cyclop,funlen,gocognit
func readFolder(r util.Reader, limits Limits, budget *metaBudget) (*folder, error) {
	if err := budget.charge(folderStructCost); err != nil {
		return nil, err
	}

	f := new(folder)

	coders, err := readUint64(r)
	if err != nil {
		return nil, err
	}

	if err := checkCountLimit(coders, limits.MaxCodersPerFolder, true, "coders per folder"); err != nil {
		return nil, err
	}

	if err := budget.chargeSlice(coders, 8); err != nil {
		return nil, err
	}

	f.coder = make([]*coder, 0, coders)

	maxFolderIO, ok := checkedMulUint64(limits.MaxCodersPerFolder, 4)
	if !ok {
		maxFolderIO = math.MaxUint64
	}

	for range coders {
		c, err := readCoder(r, limits, budget)
		if err != nil {
			return nil, err
		}

		f.coder = append(f.coder, c)

		nextIn, okIn := checkedAddUint64(f.in, c.in)
		if !okIn || nextIn > maxFolderIO {
			return nil, fmt.Errorf("%w: folder input count exceeds limit %d", ErrLimit, maxFolderIO)
		}

		nextOut, okOut := checkedAddUint64(f.out, c.out)
		if !okOut || nextOut > maxFolderIO {
			return nil, fmt.Errorf("%w: folder output count exceeds limit %d", ErrLimit, maxFolderIO)
		}

		f.in = nextIn
		f.out = nextOut
	}

	if err := checkUint64(f.in, true); err != nil {
		return nil, err
	}

	if err := checkUint64(f.out, true); err != nil {
		return nil, err
	}

	if f.in < f.out {
		return nil, errInvalidBindPair
	}

	// Map each input index to the output index cursor at the coder owning that input,
	// so forward references and cycles are rejected at header parse time.
	if err := budget.chargeSlice(f.in, 8); err != nil {
		return nil, err
	}

	inOwnerOut := make([]uint64, f.in)
	inCur, outCur := uint64(0), uint64(0)

	for _, c := range f.coder {
		for j := inCur; j < inCur+c.in; j++ {
			inOwnerOut[j] = outCur
		}

		inCur += c.in
		outCur += c.out
	}

	bindPairs := f.out - 1

	if err := budget.chargeSlice(bindPairs, bindPairCost+8); err != nil {
		return nil, err
	}

	if err := budget.chargeSlice(f.in, 1); err != nil {
		return nil, err
	}

	if err := budget.chargeSlice(f.out, 1); err != nil {
		return nil, err
	}

	f.bindPair = make([]*bindPair, 0, bindPairs)
	inBound := make([]bool, f.in)
	outBound := make([]bool, f.out)

	for range bindPairs {
		inIdx, err := readUint64Bounded(r, false)
		if err != nil {
			return nil, err
		}

		outIdx, err := readUint64Bounded(r, false)
		if err != nil {
			return nil, err
		}

		if inIdx >= f.in || outIdx >= f.out {
			return nil, errInvalidBindPair
		}

		if inBound[inIdx] || outBound[outIdx] || outIdx >= inOwnerOut[inIdx] {
			return nil, errInvalidBindPair
		}

		inBound[inIdx] = true
		outBound[outIdx] = true

		f.bindPair = append(f.bindPair, &bindPair{
			in:  inIdx,
			out: outIdx,
		})
	}

	f.packedStreams = f.in - bindPairs
	if f.packedStreams > limits.MaxPackedStreams {
		return nil, fmt.Errorf("%w: folder packed streams %d exceeds limit %d", ErrLimit, f.packedStreams, limits.MaxPackedStreams)
	}

	if err := budget.chargeSlice(f.packedStreams, 8); err != nil {
		return nil, err
	}

	if f.packedStreams == 1 {
		f.packed = make([]uint64, 0, 1)

		for i := range f.in {
			if !inBound[i] {
				f.packed = append(f.packed, i)
			}
		}
	} else {
		if err := budget.chargeSlice(f.in, 1); err != nil {
			return nil, err
		}

		f.packed = make([]uint64, f.packedStreams)
		packedSeen := make([]bool, f.in)

		for i := range f.packedStreams {
			idx, err := readUint64(r)
			if err != nil {
				return nil, err
			}

			if idx >= f.in || inBound[idx] || packedSeen[idx] {
				return nil, errInvalidPackedStream
			}

			packedSeen[idx] = true
			f.packed[i] = idx
		}
	}

	if uint64(len(f.packed)) != f.packedStreams || slices.ContainsFunc(f.packed, func(i uint64) bool {
		return i >= f.in
	}) {
		return nil, errInvalidPackedStream
	}

	// Cache the single unbound output index for O(1) unpackSize lookup.
	unboundCount := 0
	for i := range f.out {
		if !outBound[i] {
			f.unpackOut = int(i) //nolint:gosec
			unboundCount++
		}
	}

	if unboundCount != 1 {
		return nil, errInvalidBindPair
	}

	return f, nil
}

//nolint:cyclop,funlen,gocognit
func readUnpackInfo(r util.Reader, limits Limits, budget *metaBudget, hasPackInfo bool, packInfoStreams uint64) (*unpackInfo, error) {
	u := new(unpackInfo)

	if id, err := r.ReadByte(); err != nil || id != idFolder {
		if err != nil {
			return nil, fmt.Errorf("readUnpackInfo: ReadByte error: %w", err)
		}

		return nil, errUnexpectedID
	}

	folders, err := readUint64(r)
	if err != nil {
		return nil, err
	}

	if err := checkCountLimit(folders, limits.MaxFolders, true, "folders"); err != nil {
		return nil, err
	}

	if err := budget.takeFolders(folders, limits.MaxFolders); err != nil {
		return nil, err
	}

	external, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readUnpackInfo: ReadByte error: %w", err)
	}

	if external > 0 {
		return nil, errors.New("sevenzip: TODO readUnpackInfo external") //nolint:err113
	}

	if err := budget.chargeSlice(folders, 8); err != nil {
		return nil, err
	}

	u.folder = make([]*folder, 0, folders)

	policyRemaining := limits.MaxPackedStreams - budget.packedStreamsUsed
	if hasPackInfo {
		// packInfoStreams was already deducted from budget.packedStreamsUsed.
		policyRemaining += packInfoStreams
	}

	var totalPacked uint64

	for range folders {
		f, err := readFolder(r, limits, budget)
		if err != nil {
			return nil, err
		}

		nextPacked, ok := checkedAddUint64(totalPacked, f.packedStreams)
		if !ok || nextPacked > policyRemaining {
			return nil, fmt.Errorf("%w: cumulative folder packed streams %d exceeds limit %d", ErrLimit, nextPacked, policyRemaining)
		}

		if hasPackInfo && nextPacked > packInfoStreams {
			return nil, errPackStreamMismatch
		}

		totalPacked = nextPacked
		u.folder = append(u.folder, f)
	}

	if !hasPackInfo {
		if err := budget.takePackedStreams(totalPacked, limits.MaxPackedStreams); err != nil {
			return nil, err
		}
	}

	if id, err := r.ReadByte(); err != nil || id != idCodersUnpackSize {
		if err != nil {
			return nil, fmt.Errorf("readUnpackInfo: ReadByte error: %w", err)
		}

		return nil, errUnexpectedID
	}

	for _, f := range u.folder {
		total := uint64(0)
		for _, c := range f.coder {
			next, ok := checkedAddUint64(total, c.out)
			if !ok {
				return nil, fmt.Errorf("%w: folder coder output overflow", ErrLimit)
			}

			total = next
		}

		if err := checkUint64(total, true); err != nil {
			return nil, err
		}

		if err := budget.chargeSlice(total, 8); err != nil {
			return nil, err
		}

		f.size = make([]uint64, total)
		for i := range f.size {
			sz, err := readUint64(r)
			if err != nil {
				return nil, err
			}

			if _, ok := uint64ToInt64(sz); !ok {
				return nil, fmt.Errorf("%w: coder unpack size %d exceeds int64", ErrLimit, sz)
			}

			f.size[i] = sz
		}

		if f.unpackOut < len(f.size) {
			f.unpackSizeVal = f.size[f.unpackOut]
		}
	}

	id, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readUnpackInfo: ReadByte error: %w", err)
	}

	if id == idCRC {
		if u.digest, err = readCRC(r, folders, budget); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readUnpackInfo: ReadByte error: %w", err)
		}
	}

	if id != idEnd {
		return nil, errUnexpectedID
	}

	return u, nil
}

// readSubStreamSizes appends the sizes of the n streams in a folder of the
// given size to sizes. Only the first n-1 sizes are stored, the last is
// whatever remains of the folder.
func readSubStreamSizes(r util.Reader, sizes []uint64, n, folderSize uint64) ([]uint64, error) {
	if n == 0 {
		return sizes, nil
	}

	var total uint64

	for range n - 1 {
		size, err := readUint64(r)
		if err != nil {
			return nil, err
		}

		next, ok := checkedAddUint64(total, size)
		if !ok || next > folderSize {
			return nil, errSubStreamSizes
		}

		total = next
		sizes = append(sizes, size)
	}

	if total > folderSize {
		return nil, errSubStreamSizes
	}

	return append(sizes, folderSize-total), nil
}

//nolint:cyclop,funlen
func readSubStreamsInfo(r util.Reader, folders []*folder, limits Limits, budget *metaBudget) (*subStreamsInfo, error) {
	s := new(subStreamsInfo)

	id, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readSubStreamsInfo: ReadByte error: %w", err)
	}

	if err := budget.chargeSlice(uint64(len(folders)), 8); err != nil {
		return nil, err
	}

	s.streams = make([]uint64, len(folders))
	if id == idNumUnpackStream {
		for i := range s.streams {
			if s.streams[i], err = readUint64(r); err != nil {
				return nil, err
			}
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readSubStreamsInfo: ReadByte error: %w", err)
		}
	} else {
		for i := range s.streams {
			s.streams[i] = 1
		}
	}

	// Count the files in each stream with overflow and limit checks.
	files := uint64(0)
	for _, v := range s.streams {
		next, ok := checkedAddUint64(files, v)
		if !ok || next > limits.MaxSubStreams {
			return nil, fmt.Errorf("%w: substream count exceeds limit %d", ErrLimit, limits.MaxSubStreams)
		}

		files = next
	}

	if err := checkUint64(files, false); err != nil {
		return nil, err
	}

	if err := budget.takeSubStreams(files, limits.MaxSubStreams); err != nil {
		return nil, err
	}

	// Sizes are required if any folder has more than one stream
	if id != idSize && slices.ContainsFunc(s.streams, func(v uint64) bool { return v > 1 }) {
		return nil, errMissingSubStreamSizes
	}

	if id == idSize {
		if err := budget.chargeSlice(files, 8); err != nil {
			return nil, err
		}

		s.size = make([]uint64, 0, files)

		for i := range s.streams {
			if s.size, err = readSubStreamSizes(r, s.size, s.streams[i], folders[i].unpackSize()); err != nil {
				return nil, err
			}
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readSubStreamsInfo: ReadByte error: %w", err)
		}
	}

	if id == idCRC {
		if s.digest, err = readCRC(r, files, budget); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readSubStreamsInfo: ReadByte error: %w", err)
		}
	}

	if id != idEnd {
		return nil, errUnexpectedID
	}

	return s, nil
}

//nolint:cyclop
func readStreamsInfo(r util.Reader, limits Limits, budget *metaBudget) (*streamsInfo, error) {
	s := new(streamsInfo)

	id, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readStreamsInfo: ReadByte error: %w", err)
	}

	if id == idPackInfo {
		if s.packInfo, err = readPackInfo(r, limits, budget); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readStreamsInfo: ReadByte error: %w", err)
		}
	}

	if id == idUnpackInfo {
		hasPack := s.packInfo != nil
		packStreams := uint64(0)
		if hasPack {
			packStreams = s.packInfo.streams
		}

		if s.unpackInfo, err = readUnpackInfo(r, limits, budget, hasPack, packStreams); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readStreamsInfo: ReadByte error: %w", err)
		}
	}

	if id == idSubStreamsInfo {
		if s.unpackInfo == nil {
			return nil, errMissingUnpackInfo
		}

		if s.subStreamsInfo, err = readSubStreamsInfo(r, s.unpackInfo.folder, limits, budget); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readStreamsInfo: ReadByte error: %w", err)
		}
	} else if s.unpackInfo != nil {
		// Without explicit SubStreamsInfo, each folder is one implicit substream.
		if err := budget.takeSubStreams(uint64(len(s.unpackInfo.folder)), limits.MaxSubStreams); err != nil {
			return nil, err
		}
	}

	if id != idEnd {
		return nil, errUnexpectedID
	}

	if err := s.checkPackStreams(); err != nil {
		return nil, err
	}

	return s, nil
}

// checkPackStreams ensures there is exactly one pack stream with a size for
// each packed stream across all of the folders.
func (si *streamsInfo) checkPackStreams() error {
	if si.unpackInfo == nil {
		return nil
	}

	var streams uint64
	for _, f := range si.unpackInfo.folder {
		next, ok := checkedAddUint64(streams, f.packedStreams)
		if !ok {
			return fmt.Errorf("%w: packed stream count overflow", ErrLimit)
		}

		streams = next
	}

	if si.packInfo == nil || si.packInfo.size == nil {
		return errMissingPackInfo
	}

	if streams != uint64(len(si.packInfo.size)) {
		return errPackStreamMismatch
	}

	return nil
}

func readTimes(r util.Reader, count uint64, budget *metaBudget) ([]time.Time, error) {
	if err := checkUint64(count, true); err != nil {
		return nil, err
	}

	defined, err := readOptionalBool(r, count, budget)
	if err != nil {
		return nil, err
	}

	external, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readTimes: ReadByte error: %w", err)
	}

	if external > 0 {
		return nil, errors.New("sevenzip: TODO readTimes external") //nolint:err113
	}

	if err := budget.chargeSlice(count, timeStructCost); err != nil {
		return nil, err
	}

	times := make([]time.Time, count)

	for i := range defined {
		if defined[i] {
			var ft windows.Filetime
			if err := binary.Read(r, binary.LittleEndian, &ft); err != nil {
				return nil, fmt.Errorf("readTimes: Read error: %w", err)
			}

			times[i] = time.Unix(0, ft.Nanoseconds()).UTC()
		}
	}

	return times, nil
}

func readNames(r util.Reader, count, length uint64, budget *metaBudget) ([]string, error) {
	if err := checkUint64(count, true); err != nil {
		return nil, err
	}

	if length < 1 {
		return nil, errPropertyLength
	}

	external, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readNames: ReadByte error: %w", err)
	}

	if external > 0 {
		return nil, errors.New("sevenzip: TODO readNames external") //nolint:err113
	}

	rawLen := length - 1
	if rawLen%2 != 0 {
		return nil, errPropertyLength
	}

	if err := budget.charge(rawLen); err != nil {
		return nil, err
	}

	raw := make([]byte, rawLen)
	if _, err := io.ReadFull(r, raw); err != nil {
		return nil, fmt.Errorf("readNames: ReadFull error: %w", err)
	}

	// Pass 1 (zero allocations): compute exact decoded UTF-8 byte count and
	// verify the filename count before allocating any strings or slices.
	var nameCount, totalUTF8 uint64
	inName := false

	for i := 0; i < len(raw); i += 2 {
		u := uint16(raw[i]) | uint16(raw[i+1])<<8
		if u == 0 {
			nameCount++
			inName = false
			continue
		}

		inName = true
		rn := rune(u)
		if utf16.IsSurrogate(rn) {
			if i+3 < len(raw) {
				u2 := uint16(raw[i+2]) | uint16(raw[i+3])<<8
				rn2 := rune(u2)
				if dec := utf16.DecodeRune(rn, rn2); dec != utf8.RuneError {
					rn = dec
					i += 2
				} else {
					rn = utf8.RuneError
				}
			} else {
				rn = utf8.RuneError
			}
		}

		totalUTF8 += uint64(utf8.RuneLen(rn))
	}

	if inName {
		nameCount++
	}

	if nameCount != count {
		return nil, errWrongNumberOfFilenames
	}

	// Reserve exact backing string bytes, string header slice, and end offsets before allocating.
	if err := budget.charge(totalUTF8); err != nil {
		return nil, err
	}

	if err := budget.chargeSlice(count, stringHeaderCost+8); err != nil {
		return nil, err
	}

	totalUTF8Int, ok := uint64ToInt64(totalUTF8)
	if !ok {
		return nil, fmt.Errorf("%w: decoded names size %d overflows int", ErrLimit, totalUTF8)
	}

	var sb strings.Builder
	sb.Grow(int(totalUTF8Int)) //nolint:gosec

	ends := make([]int, 0, count)
	inName = false

	for i := 0; i < len(raw); i += 2 {
		u := uint16(raw[i]) | uint16(raw[i+1])<<8
		if u == 0 {
			ends = append(ends, sb.Len())
			inName = false
			continue
		}

		inName = true
		rn := rune(u)
		if utf16.IsSurrogate(rn) {
			if i+3 < len(raw) {
				u2 := uint16(raw[i+2]) | uint16(raw[i+3])<<8
				rn2 := rune(u2)
				if dec := utf16.DecodeRune(rn, rn2); dec != utf8.RuneError {
					rn = dec
					i += 2
				} else {
					rn = utf8.RuneError
				}
			} else {
				rn = utf8.RuneError
			}
		}

		sb.WriteRune(rn)
	}

	if inName {
		ends = append(ends, sb.Len())
	}

	all := sb.String()
	names := make([]string, count)
	start := 0

	for i, end := range ends {
		names[i] = all[start:end]
		start = end
	}

	return names, nil
}

func readAttributes(r util.Reader, count uint64, budget *metaBudget) ([]uint32, error) {
	if err := checkUint64(count, true); err != nil {
		return nil, err
	}

	defined, err := readOptionalBool(r, count, budget)
	if err != nil {
		return nil, err
	}

	external, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readAttributes: ReadByte error: %w", err)
	}

	if external > 0 {
		return nil, errors.New("sevenzip: TODO readAttributes external") //nolint:err113
	}

	if err := budget.chargeSlice(count, 4); err != nil {
		return nil, err
	}

	attributes := make([]uint32, count)

	for i := range defined {
		if defined[i] {
			if err := binary.Read(r, binary.LittleEndian, &attributes[i]); err != nil {
				return nil, fmt.Errorf("readAttributes: Read error: %w", err)
			}
		}
	}

	return attributes, nil
}

//nolint:cyclop,funlen,gocognit,gocyclo
func readFilesInfo(r util.Reader, limits Limits, budget *metaBudget) (*filesInfo, error) {
	f := new(filesInfo)

	files, err := readUint64(r)
	if err != nil {
		return nil, err
	}

	if err := checkCountLimit(files, limits.MaxFiles, true, "files"); err != nil {
		return nil, err
	}

	if err := budget.takeFiles(files, limits.MaxFiles); err != nil {
		return nil, err
	}

	if err := budget.chargeSlice(files, fileHeaderCost); err != nil {
		return nil, err
	}

	f.file = make([]FileHeader, files)

	var (
		emptyStreams uint64
		seenProps    uint64
	)

	markSeen := func(prop byte) error {
		bit := uint64(1) << prop
		if seenProps&bit != 0 {
			return errDuplicateProperty
		}

		seenProps |= bit

		return nil
	}

	for {
		property, err := r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readFilesInfo: ReadByte error: %w", err)
		}

		if property == idEnd {
			break
		}

		if err := budget.charge(propertyOverhead); err != nil {
			return nil, err
		}

		length, err := readUint64Bounded(r, false)
		if err != nil {
			return nil, err
		}

		// Limit each property to its declared length so it can't
		// read into the next one
		pr := &propertyReader{r: r, n: length}

		switch property {
		case idEmptyStream:
			if err := markSeen(property); err != nil {
				return nil, err
			}

			empty, err := readBool(pr, files, budget)
			if err != nil {
				return nil, err
			}

			for i := range f.file {
				f.file[i].isEmptyStream = empty[i]

				if empty[i] {
					emptyStreams++
				}
			}
		case idEmptyFile:
			if err := markSeen(property); err != nil {
				return nil, err
			}

			empty, err := readBool(pr, emptyStreams, budget)
			if err != nil {
				return nil, err
			}

			j := 0

			for i := range f.file {
				if f.file[i].isEmptyStream {
					f.file[i].isEmptyFile = empty[j]
					j++
				}
			}
		case idCTime:
			if err := markSeen(property); err != nil {
				return nil, err
			}

			times, err := readTimes(pr, files, budget)
			if err != nil {
				return nil, err
			}

			for i, t := range times {
				f.file[i].Created = t
			}
		case idATime:
			if err := markSeen(property); err != nil {
				return nil, err
			}

			times, err := readTimes(pr, files, budget)
			if err != nil {
				return nil, err
			}

			for i, t := range times {
				f.file[i].Accessed = t
			}
		case idMTime:
			if err := markSeen(property); err != nil {
				return nil, err
			}

			times, err := readTimes(pr, files, budget)
			if err != nil {
				return nil, err
			}

			for i, t := range times {
				f.file[i].Modified = t
			}
		case idName:
			if err := markSeen(property); err != nil {
				return nil, err
			}

			names, err := readNames(pr, files, length, budget)
			if err != nil {
				return nil, err
			}

			for i, n := range names {
				f.file[i].Name = n
			}
		case idWinAttributes:
			if err := markSeen(property); err != nil {
				return nil, err
			}

			attributes, err := readAttributes(pr, files, budget)
			if err != nil {
				return nil, err
			}

			for i, a := range attributes {
				f.file[i].Attributes = a
			}
		default:
			if err := skipProperty(pr, length); err != nil {
				return nil, err
			}
		}

		// As 7-Zip does, reject properties with unused data
		if pr.n != 0 {
			return nil, errPropertyLength
		}
	}

	return f, nil
}

// propertyReader limits reading to the declared length of a property.
type propertyReader struct {
	r util.Reader
	n uint64
}

func (pr *propertyReader) Read(p []byte) (int, error) {
	if pr.n == 0 {
		return 0, io.EOF
	}

	if uint64(len(p)) > pr.n {
		p = p[:pr.n]
	}

	n, err := pr.r.Read(p)
	pr.n -= uint64(n) //nolint:gosec

	return n, err //nolint:wrapcheck
}

func (pr *propertyReader) ReadByte() (byte, error) {
	if pr.n == 0 {
		return 0, io.EOF
	}

	b, err := pr.r.ReadByte()
	if err != nil {
		return 0, err //nolint:wrapcheck
	}

	pr.n--

	return b, nil
}

// skipProperty discards the data of a property that isn't needed.
func skipProperty(r io.Reader, length uint64) error {
	n, ok := uint64ToInt64(length)
	if !ok {
		return errUint64TooLarge
	}

	if _, err := io.CopyN(io.Discard, r, n); err != nil {
		return fmt.Errorf("skipProperty: CopyN error: %w", err)
	}

	return nil
}

// readArchiveProperties skips over the archive properties, none of which are
// currently defined, as 7-Zip does.
func readArchiveProperties(r util.Reader, budget *metaBudget) error {
	for {
		id, err := r.ReadByte()
		if err != nil {
			return fmt.Errorf("readArchiveProperties: ReadByte error: %w", err)
		}

		if id == idEnd {
			return nil
		}

		if err := budget.charge(propertyOverhead); err != nil {
			return err
		}

		length, err := readUint64(r)
		if err != nil {
			return err
		}

		if err := skipProperty(r, length); err != nil {
			return err
		}
	}
}

//nolint:cyclop,funlen
func readHeader(r util.Reader, limits Limits, budget *metaBudget) (*header, error) {
	h := new(header)

	id, err := r.ReadByte()
	if err != nil {
		return nil, fmt.Errorf("readHeader: ReadByte error: %w", err)
	}

	if id == idArchiveProperties {
		if err := readArchiveProperties(r, budget); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readHeader: ReadByte error: %w", err)
		}
	}

	if id == idAdditionalStreamsInfo {
		return nil, errors.New("sevenzip: TODO idAdditionalStreamsInfo") //nolint:err113
	}

	if id == idMainStreamsInfo {
		if h.streamsInfo, err = readStreamsInfo(r, limits, budget); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readHeader: ReadByte error: %w", err)
		}
	}

	if id == idFilesInfo {
		if h.filesInfo, err = readFilesInfo(r, limits, budget); err != nil {
			return nil, err
		}

		id, err = r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("readHeader: ReadByte error: %w", err)
		}
	}

	if id != idEnd {
		return nil, errUnexpectedID
	}

	if h.filesInfo == nil {
		return h, nil
	}

	if err := h.checkStreams(limits); err != nil {
		return nil, err
	}

	// Single linear pass over folders and files (avoids quadratic rescans).
	si := h.streamsInfo
	folderIdx, inFolder, fileStreamIdx := 0, uint64(0), 0

	for i := range h.filesInfo.file {
		if h.filesInfo.file[i].isEmptyStream {
			continue
		}

		var streams uint64 = 1

		if si.subStreamsInfo != nil {
			for folderIdx < len(si.subStreamsInfo.streams) && inFolder >= si.subStreamsInfo.streams[folderIdx] {
				folderIdx++
				inFolder = 0
			}

			streams = si.subStreamsInfo.streams[folderIdx]
		} else {
			folderIdx = fileStreamIdx
		}

		var crc uint32
		if si.subStreamsInfo != nil && len(si.subStreamsInfo.digest) > 0 {
			crc = si.subStreamsInfo.digest[fileStreamIdx]
		}

		if streams == 1 {
			if len(si.unpackInfo.digest) > 0 {
				crc = si.unpackInfo.digest[folderIdx]
			}

			h.filesInfo.file[i].UncompressedSize = si.unpackInfo.folder[folderIdx].unpackSize()
		} else {
			h.filesInfo.file[i].UncompressedSize = si.subStreamsInfo.size[fileStreamIdx]
		}

		h.filesInfo.file[i].CRC32 = crc
		inFolder++
		fileStreamIdx++
	}

	return h, nil
}

// checkStreams ensures there is exactly one stream for each file that isn't
// empty, so they can be safely mapped to each other.
func (h *header) checkStreams(limits Limits) error {
	var files uint64

	for i := range h.filesInfo.file {
		if !h.filesInfo.file[i].isEmptyStream {
			files++
		}
	}

	var streams uint64

	switch si := h.streamsInfo; {
	case si == nil || si.unpackInfo == nil:
	case si.subStreamsInfo != nil:
		for _, n := range si.subStreamsInfo.streams {
			next, ok := checkedAddUint64(streams, n)
			if !ok || next > limits.MaxSubStreams {
				return fmt.Errorf("%w: stream count exceeds limit %d", ErrLimit, limits.MaxSubStreams)
			}

			streams = next
		}
	default:
		// Without substreams, each folder is a single stream
		streams = uint64(len(si.unpackInfo.folder))
	}

	if files != streams {
		return errStreamMismatch
	}

	return nil
}

func readEncodedHeader(r util.Reader, limits Limits, budget *metaBudget) (*header, error) {
	if id, err := r.ReadByte(); err != nil || id != idHeader {
		if err != nil {
			return nil, fmt.Errorf("readEncodedHeader: ReadByte error: %w", err)
		}

		return nil, errUnexpectedID
	}

	header, err := readHeader(r, limits, budget)
	if err != nil {
		return nil, err
	}

	return header, nil
}
