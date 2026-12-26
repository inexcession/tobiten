// Package sevenzip provides read access to 7-zip archives.
package sevenzip

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	iofs "io/fs"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bodgit/plumbing"
	"github.com/bodgit/sevenzip/internal/pool"
	"github.com/bodgit/sevenzip/internal/util"
	"github.com/spf13/afero"
	"go4.org/readerutil"
)

var (
	errFormat          = errors.New("sevenzip: not a valid 7-zip file")
	errChecksum        = errors.New("sevenzip: checksum error")
	errTooMuch         = errors.New("sevenzip: too much data")
	errNegativeSize    = errors.New("sevenzip: size cannot be negative")
	errOneHeaderStream = errors.New("sevenzip: expected only one folder in header stream")
)

// ReadError is used to wrap read I/O errors.
type ReadError struct {
	// Encrypted is a hint that there is encryption involved.
	Encrypted bool
	Err       error
}

func (e ReadError) Error() string {
	return fmt.Sprintf("sevenzip: read error: %v", e.Err)
}

func (e ReadError) Unwrap() error {
	return e.Err
}

// A Reader serves content from a 7-Zip archive.
type Reader struct {
	r      io.ReaderAt
	start  int64
	end    int64
	si     *streamsInfo
	p      string
	limits Limits
	File   []*File
	pool   []pool.Pooler

	metaBytes       int64
	liveDecoders    atomic.Int64
	peakDecoders    atomic.Int64
	maxFolderBudget atomic.Uint64
	decoderHook     func(id, props []byte, size uint64, readers []io.ReadCloser, budget uint64) (io.ReadCloser, error)

	fileListOnce sync.Once
	fileList     []fileListEntry
}

// Stats returns instance-owned metadata and decoder accounting for z.
func (z *Reader) Stats() Stats {
	return Stats{
		MetadataBytes:         z.metaBytes,
		LiveDecoders:          z.liveDecoders.Load(),
		PeakLiveDecoders:      z.peakDecoders.Load(),
		MaxFolderDecoderBytes: z.maxFolderBudget.Load(),
	}
}

func (z *Reader) onDecoderOpen(planBytes uint64) {
	live := z.liveDecoders.Add(1)
	for {
		peak := z.peakDecoders.Load()
		if live <= peak || z.peakDecoders.CompareAndSwap(peak, live) {
			break
		}
	}
	for {
		prev := z.maxFolderBudget.Load()
		if planBytes <= prev || z.maxFolderBudget.CompareAndSwap(prev, planBytes) {
			break
		}
	}
}

func (z *Reader) onDecoderClose() {
	z.liveDecoders.Add(-1)
}

// Close closes all pooled stream decoders owned by z. It never closes the
// caller-supplied io.ReaderAt.
func (z *Reader) Close() error {
	if z == nil {
		return nil
	}

	var errs []error

	for _, p := range z.pool {
		if p != nil {
			if err := p.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}

	return errors.Join(errs...)
}

// A ReadCloser is a [Reader] that must be closed when no longer needed.
type ReadCloser struct {
	f []afero.File
	Reader
}

// A File is a single file in a 7-Zip archive. The file information is in the
// embedded [FileHeader]. The file content can be accessed by calling
// [File.Open].
type File struct {
	FileHeader
	zip    *Reader
	folder int
	offset int64
}

type fileReader struct {
	rc util.SizeReadSeekCloser
	f  *File
	n  int64
}

func (fr *fileReader) Stat() (iofs.FileInfo, error) {
	return headerFileInfo{&fr.f.FileHeader}, nil
}

func (fr *fileReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	if fr.n <= 0 {
		return 0, io.EOF
	}

	if int64(len(p)) > fr.n {
		p = p[0:fr.n]
	}

	n, err := fr.rc.Read(p)
	fr.n -= int64(n)

	if errors.Is(err, io.EOF) {
		if fr.n <= 0 {
			return n, err //nolint:wrapcheck
		}

		err = io.ErrUnexpectedEOF
	}

	if err != nil {
		e := &ReadError{
			Err: mapCodecLimitErr(err),
		}

		if frc, ok := fr.rc.(*folderReadCloser); ok {
			e.Encrypted = frc.hasEncryption
		}

		return n, e
	}

	return n, nil
}

func (fr *fileReader) Close() error {
	if fr.rc == nil {
		return nil
	}

	rc := fr.rc
	fr.rc = nil

	offset, err := rc.Seek(0, io.SeekCurrent)
	if err != nil {
		return errors.Join(fmt.Errorf("sevenzip: error seeking current position: %w", err), rc.Close())
	}

	if offset == rc.Size() { // EOF reached
		if err := rc.Close(); err != nil {
			return fmt.Errorf("sevenzip: error closing: %w", err)
		}
	} else {
		f := fr.f
		if _, err := f.zip.pool[f.folder].Put(offset, rc); err != nil {
			return fmt.Errorf("sevenzip: error adding to pool: %w", err)
		}
	}

	return nil
}

// Open returns an [io.ReadCloser] that provides access to the [File]'s
// contents. Multiple files may be read concurrently.
func (f *File) Open() (io.ReadCloser, error) {
	if f.isEmptyStream || f.isEmptyFile {
		// Return empty reader for directory or empty file, it still needs
		// to implement fs.File for Reader.Open
		return &fileReader{f: f}, nil
	}

	rc, _ := f.zip.pool[f.folder].Get(f.offset)
	if rc == nil {
		var (
			encrypted bool
			err       error
		)

		rc, _, encrypted, err = f.zip.folderReader(f.zip.si, f.folder)
		if err != nil {
			return nil, &ReadError{
				Encrypted: encrypted,
				Err:       err,
			}
		}
	}

	if _, err := rc.Seek(f.offset, io.SeekStart); err != nil {
		e := &ReadError{
			Err: errors.Join(err, rc.Close()),
		}

		if fr, ok := rc.(*folderReadCloser); ok {
			e.Encrypted = fr.hasEncryption
		}

		return nil, e
	}

	n, ok := uint64ToInt64(f.UncompressedSize)
	if !ok {
		return nil, &ReadError{
			Err: errors.Join(fmt.Errorf("%w: file size %d exceeds int64", ErrLimit, f.UncompressedSize), rc.Close()),
		}
	}

	return &fileReader{
		rc: rc,
		f:  f,
		n:  n,
	}, nil
}

func openReader(fs afero.Fs, name string) (io.ReaderAt, int64, []afero.File, error) {
	f, err := fs.Open(filepath.Clean(name))
	if err != nil {
		return nil, 0, nil, fmt.Errorf("sevenzip: error opening: %w", err)
	}

	info, err := f.Stat()
	if err != nil {
		err = errors.Join(err, f.Close())

		return nil, 0, nil, fmt.Errorf("sevenzip: error retrieving file info: %w", err)
	}

	var reader io.ReaderAt = f

	size := info.Size()
	files := []afero.File{f}

	if ext := filepath.Ext(name); ext == ".001" {
		sr := []readerutil.SizeReaderAt{io.NewSectionReader(f, 0, size)}

		for i := 2; true; i++ {
			f, err := fs.Open(fmt.Sprintf("%s.%03d", strings.TrimSuffix(name, ext), i))
			if err != nil {
				if errors.Is(err, iofs.ErrNotExist) {
					break
				}

				errs := make([]error, 0, len(files)+1)
				errs = append(errs, err)

				for _, file := range files {
					errs = append(errs, file.Close())
				}

				return nil, 0, nil, fmt.Errorf("sevenzip: error opening: %w", errors.Join(errs...))
			}

			files = append(files, f)

			info, err = f.Stat()
			if err != nil {
				errs := make([]error, 0, len(files)+1)
				errs = append(errs, err)

				for _, file := range files {
					errs = append(errs, file.Close())
				}

				return nil, 0, nil, fmt.Errorf("sevenzip: error retrieving file info: %w", errors.Join(errs...))
			}

			sr = append(sr, io.NewSectionReader(f, 0, info.Size()))
		}

		mr := readerutil.NewMultiReaderAt(sr...)
		reader, size = mr, mr.Size()
	}

	return reader, size, files, nil
}

// OpenReaderWithPassword will open the 7-zip file specified by name using
// password as the basis of the decryption key and return a [*ReadCloser]. If
// name has a ".001" suffix it is assumed there are multiple volumes and each
// sequential volume will be opened.
func OpenReaderWithPassword(name, password string) (*ReadCloser, error) {
	reader, size, files, err := openReader(afero.NewOsFs(), name)
	if err != nil {
		return nil, err
	}

	limits, err := DefaultLimits().normalize()
	if err != nil {
		return nil, err
	}

	r := new(ReadCloser)
	r.p = password
	r.limits = limits

	if err := r.init(reader, size); err != nil {
		errs := make([]error, 0, len(files)+1)
		errs = append(errs, err)

		for _, file := range files {
			errs = append(errs, file.Close())
		}

		return nil, fmt.Errorf("sevenzip: error initialising: %w", errors.Join(errs...))
	}

	r.f = files

	return r, nil
}

// OpenReader will open the 7-zip file specified by name and return a
// [*ReadCloser]. If name has a ".001" suffix it is assumed there are multiple
// volumes and each sequential volume will be opened.
func OpenReader(name string) (*ReadCloser, error) {
	return OpenReaderWithPassword(name, "")
}

// NewReaderWithLimits returns a new [*Reader] reading from r enforcing limits.
func NewReaderWithLimits(r io.ReaderAt, size int64, limits Limits) (*Reader, error) {
	return NewReaderWithPasswordAndLimits(r, size, "", limits)
}

// NewReaderWithPasswordAndLimits returns a new [*Reader] reading from r using
// password and enforcing limits.
func NewReaderWithPasswordAndLimits(r io.ReaderAt, size int64, password string, limits Limits) (*Reader, error) {
	if size < 0 {
		return nil, errNegativeSize
	}

	norm, err := limits.normalize()
	if err != nil {
		return nil, err
	}

	zr := new(Reader)
	zr.p = password
	zr.limits = norm

	if err := zr.init(r, size); err != nil {
		return nil, err
	}

	return zr, nil
}

// NewReaderWithPassword returns a new [*Reader] reading from r using password
// as the basis of the decryption key, which is assumed to have the given size
// in bytes, enforcing DefaultLimits.
func NewReaderWithPassword(r io.ReaderAt, size int64, password string) (*Reader, error) {
	return NewReaderWithPasswordAndLimits(r, size, password, DefaultLimits())
}

// NewReader returns a new [*Reader] reading from r, which is assumed to have
// the given size in bytes, enforcing DefaultLimits.
func NewReader(r io.ReaderAt, size int64) (*Reader, error) {
	return NewReaderWithPasswordAndLimits(r, size, "", DefaultLimits())
}

// Open opens the named file in the 7-zip archive, using the semantics of
// [fs.FS.Open]: paths are always slash separated, with no leading / or ../
// elements.
func (z *Reader) Open(name string) (iofs.File, error) {
	z.initFileList()

	if !iofs.ValidPath(name) {
		return nil, &iofs.PathError{Op: "open", Path: name, Err: iofs.ErrInvalid}
	}

	e := z.openLookup(name)
	if e == nil {
		return nil, &iofs.PathError{Op: "open", Path: name, Err: iofs.ErrNotExist}
	}

	if e.isDir {
		return &openDir{e, z.openReadDir(name), 0}, nil
	}

	rc, err := e.file.Open()
	if err != nil {
		return nil, err
	}

	return rc.(iofs.File), nil //nolint:forcetypeassert
}

func (z *Reader) folderReader(si *streamsInfo, f int) (*folderReadCloser, uint32, bool, error) {
	// Create a SectionReader covering all of the streams data
	return si.folderReader(
		io.NewSectionReader(z.r, z.start, z.end-z.start),
		f,
		z.p,
		z.limits.MaxFolderDecoderBytes,
		z.decoderHook,
		z.onDecoderOpen,
		z.onDecoderClose,
	)
}

const (
	chunkSize   = 4096
	searchLimit = 1 << 20 // 1 MiB
)

func findSignature(r io.ReaderAt, search []byte) ([]int64, error) {
	chunk := make([]byte, chunkSize+len(search))
	offsets := make([]int64, 0, 2)

	for offset := int64(0); offset < searchLimit; offset += chunkSize {
		n, err := r.ReadAt(chunk, offset)

		for i := 0; ; {
			idx := bytes.Index(chunk[i:n], search)
			if idx == -1 {
				break
			}

			offsets = append(offsets, offset+int64(i+idx))
			if offsets[0] == 0 {
				// If signature is at the beginning, return immediately, it's a regular archive
				return offsets, nil
			}

			i += idx + 1
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}

			return nil, fmt.Errorf("sevenzip: error reading chunk: %w", err)
		}
	}

	return offsets, nil
}

//nolint:cyclop,funlen,gocognit,gocyclo,maintidx
func (z *Reader) init(r io.ReaderAt, size int64) (err error) {
	h := crc32.NewIEEE()
	tra := plumbing.TeeReaderAt(r, h)

	var (
		signature = []byte{'7', 'z', 0xbc, 0xaf, 0x27, 0x1c}
		offsets   []int64
	)

	offsets, err = findSignature(r, signature)
	if err != nil {
		return err
	}

	if len(offsets) == 0 {
		return errFormat
	}

	var (
		off   int64
		start startHeader
	)

	for _, off = range offsets {
		if off < 0 || off > size {
			err = errFormat
			continue
		}

		sr := io.NewSectionReader(tra, off, size-off)

		var sh signatureHeader
		if err = binary.Read(sr, binary.LittleEndian, &sh); err != nil {
			return fmt.Errorf("sevenzip: error reading signature header: %w", err)
		}

		z.r = r

		h.Reset()

		if err = binary.Read(sr, binary.LittleEndian, &start); err != nil {
			return fmt.Errorf("sevenzip: error reading start header: %w", err)
		}

		// CRC of the start header should match
		if util.CRC32Equal(h.Sum(nil), sh.CRC) {
			break
		}

		err = errChecksum
	}

	if err != nil {
		return err
	}

	// Compute physical header positions with checked arithmetic before seeking.
	const headerPrefixSize int64 = 32

	z.start, err = checkedAddInt64Err(off, headerPrefixSize)
	if err != nil || z.start > size {
		return errFormat
	}

	startOffInt, ok := uint64ToInt64(start.Offset)
	if !ok {
		return fmt.Errorf("%w: next header offset %d exceeds int64", ErrLimit, start.Offset)
	}

	z.end, ok = checkedAddInt64(z.start, startOffInt)
	if !ok || z.end > size {
		return errFormat
	}

	if start.Size > uint64(z.limits.MaxNextHeaderBytes) {
		return fmt.Errorf("%w: next header size %d exceeds limit %d", ErrLimit, start.Size, z.limits.MaxNextHeaderBytes)
	}

	nextHeaderSize, ok := uint64ToInt64(start.Size)
	if !ok {
		return fmt.Errorf("%w: next header size %d exceeds int64", ErrLimit, start.Size)
	}

	if nextHeaderSize > size-z.end {
		return errFormat
	}

	h.Reset()

	budget := newMetaBudget(z.limits.MaxMetadataBytes)

	// Bound bufio.Reader otherwise it can read trailing garbage which screws up the CRC check
	br := bufio.NewReader(io.NewSectionReader(tra, z.end, nextHeaderSize))

	var (
		id          byte
		header      *header
		streamsInfo *streamsInfo
	)

	if id, err = br.ReadByte(); err != nil {
		return fmt.Errorf("sevenzip: error reading header id: %w", err)
	}

	switch id {
	case idHeader:
		if header, err = readHeader(br, z.limits, budget); err != nil {
			return err
		}
	case idEncodedHeader:
		if streamsInfo, err = readStreamsInfo(br, z.limits, budget); err != nil {
			return err
		}
	default:
		return errUnexpectedID
	}

	// If there's more data to read, we've not parsed this correctly. This
	// won't break with trailing data as the bufio.Reader was bounded
	if n, _ := io.CopyN(io.Discard, br, 1); n != 0 {
		return errTooMuch
	}

	// CRC should match the one from the start header
	if !util.CRC32Equal(h.Sum(nil), start.CRC) {
		return errChecksum
	}

	packedRegionLen := uint64(z.end - z.start)

	// If the header was encoded we should have sufficient information now
	// to decode it
	if streamsInfo != nil {
		if streamsInfo.Folders() != 1 {
			return errOneHeaderStream
		}

		if err = streamsInfo.checkPackBounds(packedRegionLen); err != nil {
			return err
		}

		hdrFolder := streamsInfo.unpackInfo.folder[0]
		for i, sz := range hdrFolder.size {
			if sz > uint64(z.limits.MaxDecodedHeaderBytes) {
				return fmt.Errorf("%w: encoded header coder %d unpack size %d exceeds limit %d", ErrLimit, i, sz, z.limits.MaxDecodedHeaderBytes)
			}
		}

		if unpackLen := hdrFolder.unpackSize(); unpackLen > uint64(z.limits.MaxDecodedHeaderBytes) {
			return fmt.Errorf("%w: encoded header declared unpack size %d exceeds limit %d", ErrLimit, unpackLen, z.limits.MaxDecodedHeaderBytes)
		}

		var (
			fr        *folderReadCloser
			crc       uint32
			encrypted bool
		)

		fr, crc, encrypted, err = z.folderReader(streamsInfo, 0)
		if err != nil {
			return &ReadError{
				Encrypted: encrypted,
				Err:       err,
			}
		}

		defer func() {
			err = errors.Join(err, fr.Close())
		}()

		lr := newLimitedHeaderReader(fr, z.limits.MaxDecodedHeaderBytes, budget)

		if header, err = readEncodedHeader(lr, z.limits, budget); err != nil {
			return &ReadError{
				Encrypted: fr.hasEncryption,
				Err:       mapCodecLimitErr(err),
			}
		}

		// Verify there is no trailing data or excess decoded output beyond limit.
		var tail [1]byte
		tn, terr := lr.Read(tail[:])
		if tn > 0 {
			return errTooMuch
		}
		if terr != nil && !errors.Is(terr, io.EOF) {
			return &ReadError{
				Encrypted: fr.hasEncryption,
				Err:       mapCodecLimitErr(terr),
			}
		}

		if crc != 0 && !util.CRC32Equal(fr.Checksum(), crc) {
			return errChecksum
		}
	}

	if err = header.streamsInfo.checkPackBounds(packedRegionLen); err != nil {
		return err
	}

	z.si = header.streamsInfo

	folderCount := uint64(z.si.Folders())
	if err = budget.chargeSlice(folderCount, mapEntryCost+poolEntryCost); err != nil {
		return err
	}

	filesPerStream := make(map[int]int, z.si.Folders())

	if header.filesInfo != nil {
		fileCount := uint64(len(header.filesInfo.file))
		if err = budget.chargeSlice(fileCount, 8+fileStructCost); err != nil {
			return err
		}

		folderIdx, inFolder, fileStreamIdx := 0, uint64(0), 0
		prevFolder, offset := -1, int64(0)
		z.File = make([]*File, 0, len(header.filesInfo.file))

		for _, fh := range header.filesInfo.file {
			f := new(File)
			f.zip = z
			f.FileHeader = fh

			if f.FileHeader.FileInfo().IsDir() && !strings.HasSuffix(f.Name, "/") {
				if err = budget.charge(uint64(len(f.Name) + 1)); err != nil {
					return err
				}

				f.Name += "/"
			}

			if !fh.isEmptyStream && !fh.isEmptyFile {
				if z.si.subStreamsInfo != nil {
					for folderIdx < len(z.si.subStreamsInfo.streams) && inFolder >= z.si.subStreamsInfo.streams[folderIdx] {
						folderIdx++
						inFolder = 0
					}

					f.folder = folderIdx
				} else {
					f.folder = fileStreamIdx
				}

				f.Stream = f.folder
				filesPerStream[f.folder]++

				if f.folder != prevFolder {
					offset = 0
				}

				f.offset = offset

				sz, okSz := uint64ToInt64(f.UncompressedSize)
				if !okSz {
					return fmt.Errorf("%w: file size %d exceeds int64", ErrLimit, f.UncompressedSize)
				}

				nextOffset, okNext := checkedAddInt64(offset, sz)
				if !okNext {
					return fmt.Errorf("%w: stream offset overflow", ErrLimit)
				}

				offset = nextOffset
				prevFolder = f.folder
				inFolder++
				fileStreamIdx++
			}

			z.File = append(z.File, f)
		}
	}

	z.pool = make([]pool.Pooler, z.si.Folders())
	for i := range z.pool {
		var newPool pool.Constructor = pool.NewNoopPool

		if filesPerStream[i] > 1 {
			newPool = pool.NewPool
		}

		if z.pool[i], err = newPool(); err != nil {
			for j := range i {
				_ = z.pool[j].Close()
			}

			return err
		}
	}

	z.metaBytes = int64(budget.used) //nolint:gosec

	return nil
}

func checkedAddInt64Err(a, b int64) (int64, error) {
	sum, ok := checkedAddInt64(a, b)
	if !ok {
		return 0, fmt.Errorf("%w: offset overflow", ErrLimit)
	}
	return sum, nil
}

// Volumes returns the list of volumes that have been opened as part of the
// current archive.
func (rc *ReadCloser) Volumes() []string {
	volumes := make([]string, len(rc.f))
	for idx, f := range rc.f {
		volumes[idx] = f.Name()
	}

	return volumes
}

// Close closes the 7-zip file or volumes, rendering them unusable for I/O.
// Any readers kept for reuse by [File.Open] are also closed.
func (rc *ReadCloser) Close() error {
	errs := make([]error, 0, len(rc.pool)+len(rc.f))

	// Close any pooled readers first as they read from the files
	for _, p := range rc.pool {
		if p != nil {
			errs = append(errs, p.Close())
		}
	}

	for _, f := range rc.f {
		errs = append(errs, f.Close())
	}

	err := errors.Join(errs...)
	if err != nil {
		err = fmt.Errorf("sevenzip: error closing: %w", err)
	}

	return err
}

type fileListEntry struct {
	name  string
	file  *File
	isDir bool
	isDup bool
}

type fileInfoDirEntry interface {
	iofs.FileInfo
	iofs.DirEntry
}

func (e *fileListEntry) Name() string {
	_, elem := split(e.name)

	return elem
}

func (e *fileListEntry) Size() int64         { return 0 }
func (e *fileListEntry) Mode() iofs.FileMode { return iofs.ModeDir | 0o555 }
func (e *fileListEntry) Type() iofs.FileMode { return iofs.ModeDir }
func (e *fileListEntry) IsDir() bool         { return true }
func (e *fileListEntry) Sys() interface{}    { return nil }

func (e *fileListEntry) ModTime() time.Time {
	if e.file == nil {
		return time.Time{}
	}

	return e.file.Modified.UTC()
}

func (e *fileListEntry) Info() (iofs.FileInfo, error) { return e, nil }

func (e *fileListEntry) stat() (fileInfoDirEntry, error) {
	if e.isDup {
		return nil, errors.New(e.name + ": duplicate entries in 7-zip file") //nolint:err113
	}

	if !e.isDir {
		return headerFileInfo{&e.file.FileHeader}, nil
	}

	return e, nil
}

func toValidName(name string) string {
	name = strings.ReplaceAll(name, `\`, `/`)

	p := strings.TrimPrefix(path.Clean(name), "/")

	for strings.HasPrefix(p, "../") {
		p = p[len("../"):]
	}

	return p
}

//nolint:cyclop,funlen
func (z *Reader) initFileList() {
	z.fileListOnce.Do(func() {
		files := make(map[string]int)
		knownDirs := make(map[string]int)

		dirs := make(map[string]struct{})

		for _, file := range z.File {
			isDir := len(file.Name) > 0 && file.Name[len(file.Name)-1] == '/'

			name := toValidName(file.Name)
			if name == "" {
				continue
			}

			if idx, ok := files[name]; ok {
				z.fileList[idx].isDup = true

				continue
			}

			if idx, ok := knownDirs[name]; ok {
				z.fileList[idx].isDup = true

				continue
			}

			for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
				dirs[dir] = struct{}{}
			}

			idx := len(z.fileList)
			entry := fileListEntry{
				name:  name,
				file:  file,
				isDir: isDir,
			}
			z.fileList = append(z.fileList, entry)

			if isDir {
				knownDirs[name] = idx
			} else {
				files[name] = idx
			}
		}

		for dir := range dirs {
			if _, ok := knownDirs[dir]; !ok {
				if idx, ok := files[dir]; ok {
					z.fileList[idx].isDup = true
				} else {
					entry := fileListEntry{
						name:  dir,
						file:  nil,
						isDir: true,
					}
					z.fileList = append(z.fileList, entry)
				}
			}
		}

		sort.Slice(z.fileList, func(i, j int) bool { return fileEntryLess(z.fileList[i].name, z.fileList[j].name) })
	})
}

func fileEntryLess(x, y string) bool {
	xdir, xelem := split(x)
	ydir, yelem := split(y)

	return xdir < ydir || xdir == ydir && xelem < yelem
}

func split(name string) (dir, elem string) {
	if len(name) > 0 && name[len(name)-1] == '/' {
		name = name[:len(name)-1]
	}

	i := len(name) - 1
	for i >= 0 && name[i] != '/' {
		i--
	}

	if i < 0 {
		return ".", name
	}

	return name[:i], name[i+1:]
}

//nolint:gochecknoglobals
var dotFile = &fileListEntry{name: "./", isDir: true}

func (z *Reader) openLookup(name string) *fileListEntry {
	if name == "." {
		return dotFile
	}

	dir, elem := split(name)

	files := z.fileList
	i := sort.Search(len(files), func(i int) bool {
		idir, ielem := split(files[i].name)

		return idir > dir || idir == dir && ielem >= elem
	})

	if i < len(files) {
		fname := files[i].name
		if fname == name || len(fname) == len(name)+1 && fname[len(name)] == '/' && fname[:len(name)] == name {
			return &files[i]
		}
	}

	return nil
}

func (z *Reader) openReadDir(dir string) []fileListEntry {
	files := z.fileList

	i := sort.Search(len(files), func(i int) bool {
		idir, _ := split(files[i].name)

		return idir >= dir
	})

	j := sort.Search(len(files), func(j int) bool {
		jdir, _ := split(files[j].name)

		return jdir > dir
	})

	return files[i:j]
}

type openDir struct {
	e      *fileListEntry
	files  []fileListEntry
	offset int
}

func (d *openDir) Close() error                 { return nil }
func (d *openDir) Stat() (iofs.FileInfo, error) { return d.e.stat() }

var errIsDirectory = errors.New("is a directory")

func (d *openDir) Read([]byte) (int, error) {
	return 0, &iofs.PathError{Op: "read", Path: d.e.name, Err: errIsDirectory}
}

func (d *openDir) ReadDir(count int) ([]iofs.DirEntry, error) {
	n := len(d.files) - d.offset
	if count > 0 && n > count {
		n = count
	}

	if n == 0 {
		if count <= 0 {
			return nil, nil
		}

		return nil, io.EOF
	}

	list := make([]iofs.DirEntry, n)
	for i := range list {
		s, err := d.files[d.offset+i].stat()
		if err != nil {
			return nil, err
		}

		list[i] = s
	}

	d.offset += n

	return list, nil
}
