// Package rar implements the pure-Go CBR (RAR4/RAR5) container backend.
package rar

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/nwaples/rardecode/v2"
)

// FormatName is the registry name for the RAR comic-book backend.
const FormatName = "cbr"

// MaxDictionarySize caps the RAR decompression window allocation at 256 MiB.
// Upstream rardecode defaults to 4 GiB.
const MaxDictionarySize int64 = 256 << 20

const syntheticName = "archive.rar"

var (
	sigRAR4 = []byte{'R', 'a', 'r', '!', 0x1a, 0x07, 0x00}
	sigRAR5 = []byte{'R', 'a', 'r', '!', 0x1a, 0x07, 0x01, 0x00}

	// errMultiVolume is returned by singleSourceFS for any filename other than
	// syntheticName. It deliberately does not wrap fs.ErrNotExist because
	// rardecode treats fs.ErrNotExist as normal end-of-archive when probing
	// continuation volumes.
	errMultiVolume = errors.New("rar: multi-volume continuation requested")
)

// Format provides a registry entry; registration is deliberately left to callers.
func Format() container.Format {
	return container.Format{
		Name:       FormatName,
		Sniff:      Sniff,
		Open:       Open,
		ListSolid:  ListSolid,
		VisitSolid: VisitSolid,
	}
}

// Sniff reports whether header starts with an ordinary RAR4 or RAR5 signature
// at offset zero. Self-extracting archives with embedded signatures are rejected.
func Sniff(header []byte) bool {
	return bytes.HasPrefix(header, sigRAR5) || bytes.HasPrefix(header, sigRAR4)
}

// Open opens a non-solid single-volume RAR archive backed by size bytes of ra.
func Open(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
	r, err := NewReader(ra, size)
	if err != nil {
		return nil, err
	}
	return r, nil
}

type sourceError struct{ err error }

func (e *sourceError) Error() string { return e.err.Error() }
func (e *sourceError) Unwrap() error { return e.err }

func wrapSourceErr(err error) error { return &sourceError{err: err} }

type sourceReader struct{ io.ReaderAt }

func (r sourceReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(p, off)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return n, wrapSourceErr(err)
	}
	return n, err
}

// singleSourceFS exposes exactly one fixed synthetic archive backed by the
// caller's io.ReaderAt and refuses any continuation-volume lookup without
// touching the host filesystem.
type singleSourceFS struct {
	ra   io.ReaderAt
	size int64
}

func (s *singleSourceFS) Open(name string) (fs.File, error) {
	if name != syntheticName {
		return nil, errMultiVolume
	}
	return &syntheticFile{
		sr:   io.NewSectionReader(s.ra, 0, s.size),
		size: s.size,
	}, nil
}

type syntheticFile struct {
	sr   *io.SectionReader
	size int64
	pos  int64
}

func (f *syntheticFile) Read(p []byte) (int, error) {
	n, err := f.sr.Read(p)
	f.pos += int64(n)
	return n, err
}

func (f *syntheticFile) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = f.pos + offset
	case io.SeekEnd:
		next = f.size + offset
	default:
		return 0, fs.ErrInvalid
	}
	if next < 0 || next > f.size {
		return 0, fs.ErrInvalid
	}
	pos, err := f.sr.Seek(next, io.SeekStart)
	if err != nil {
		return 0, err
	}
	f.pos = pos
	return pos, nil
}

func (f *syntheticFile) Stat() (fs.FileInfo, error) { return syntheticFileInfo{size: f.size}, nil }
func (f *syntheticFile) Close() error               { return nil }

type syntheticFileInfo struct{ size int64 }

func (i syntheticFileInfo) Name() string       { return syntheticName }
func (i syntheticFileInfo) Size() int64        { return i.size }
func (i syntheticFileInfo) Mode() fs.FileMode  { return 0o444 }
func (i syntheticFileInfo) ModTime() time.Time { return time.Time{} }
func (i syntheticFileInfo) IsDir() bool        { return false }
func (i syntheticFileInfo) Sys() any           { return nil }

// Reader reads non-solid single-volume RAR archives directly from an
// io.ReaderAt without temporary files. Names preserve the decoder's raw byte
// representation before display formatting (rardecode does not append trailing
// slashes to RAR5 directory names).
type Reader struct {
	mu          sync.Mutex
	files       []*rardecode.File
	entries     []container.Entry
	pages       []container.Entry
	comicInfo   int
	diagnostics container.Diagnostics
}

// NewReader does not own ra; all reads are bounded by size.
func NewReader(ra io.ReaderAt, size int64) (*Reader, error) {
	if ra == nil {
		return nil, fmt.Errorf("%w: nil source", container.ErrCorrupt)
	}
	if size < 0 {
		return nil, fmt.Errorf("%w: negative size", container.ErrCorrupt)
	}
	sr := sourceReader{ra}
	if err := verifySignature(sr, size); err != nil {
		return nil, err
	}
	files, err := listArchive(sr, size)
	if err != nil {
		return nil, err
	}
	r := &Reader{
		files:     files,
		entries:   make([]container.Entry, len(files)),
		comicInfo: -1,
	}
	for i, f := range files {
		if f.UnKnownSize {
			return nil, fmt.Errorf("%w: unknown uncompressed size for %q", container.ErrUnsupported, f.Name)
		}
		if f.UnPackedSize < 0 {
			return nil, fmt.Errorf("%w: negative uncompressed size for %q", container.ErrCorrupt, f.Name)
		}
		if f.Solid {
			return nil, container.ErrExtractionRequired
		}
		entry, invalidUTF8 := buildEntry(i, &f.FileHeader)
		if invalidUTF8 {
			r.diagnostics.InvalidUTF8Path = true
		}
		r.entries[i] = entry
		if r.comicInfo < 0 && !entry.IsDir && !container.IsHiddenPath(entry.NameBytes) && bytes.EqualFold(entry.NameBytes, []byte("ComicInfo.xml")) {
			r.comicInfo = i
		}
	}
	r.pages = container.SelectPages(r.entries)
	r.diagnostics.ImageCodecs = container.DiagnoseCodecs(r.pages)
	return r, nil
}

func verifySignature(ra io.ReaderAt, size int64) error {
	if size < int64(len(sigRAR4)) {
		return fmt.Errorf("%w: archive shorter than RAR signature", container.ErrCorrupt)
	}
	n := min(size, int64(len(sigRAR5)))
	header := make([]byte, n)
	if err := container.ReadFullAt(ra, header, 0); err != nil {
		return classify(err)
	}
	if !Sniff(header) {
		return fmt.Errorf("%w: invalid RAR signature", container.ErrCorrupt)
	}
	return nil
}

func listArchive(ra io.ReaderAt, size int64) ([]*rardecode.File, error) {
	fsys := &singleSourceFS{ra: ra, size: size}
	files, err := rardecode.List(
		syntheticName,
		rardecode.FileSystem(fsys),
		rardecode.MaxDictionarySize(MaxDictionarySize),
	)
	if err != nil {
		return nil, classify(err)
	}
	return files, nil
}

func buildEntry(index int, h *rardecode.FileHeader) (container.Entry, bool) {
	name := []byte(h.Name)
	display, invalid := domain.FormatPathDisplay(name)
	return container.Entry{
		Index:     index,
		NameBytes: name,
		Name:      display,
		Size:      h.UnPackedSize,
		IsDir:     h.IsDir,
	}, invalid
}

func isLinkEntry(h *rardecode.FileHeader) bool {
	if h.LinkType != rardecode.LinkTypeNone {
		return true
	}
	return h.HostOS == rardecode.HostOSUnix && h.Attributes&0xF000 == 0xA000
}

func classify(err error) error {
	var src *sourceError
	if errors.As(err, &src) {
		return src.err
	}
	switch {
	case errors.Is(err, rardecode.ErrArchiveEncrypted),
		errors.Is(err, rardecode.ErrArchivedFileEncrypted),
		errors.Is(err, rardecode.ErrBadPassword),
		errors.Is(err, rardecode.ErrUnknownEncryptMethod),
		errors.Is(err, rardecode.ErrCorruptEncryptData):
		return fmt.Errorf("%w: %v", container.ErrEncrypted, err)
	case errors.Is(err, rardecode.ErrPPMModelTooLarge),
		errors.Is(err, rardecode.ErrFilterBlockTooLarge):
		return fmt.Errorf("%w: %w", container.ErrExtractionLimit, err)
	case errors.Is(err, rardecode.ErrDictionaryTooLarge),
		errors.Is(err, rardecode.ErrUnsupportedDecoder),
		errors.Is(err, rardecode.ErrUnknownDecoder),
		errors.Is(err, rardecode.ErrMultipleDecoders),
		errors.Is(err, rardecode.ErrMultiVolume),
		errors.Is(err, rardecode.ErrBadVolumeNumber),
		errors.Is(err, rardecode.ErrVerMismatch),
		errors.Is(err, rardecode.ErrPlatformIntSize),
		errors.Is(err, errMultiVolume):
		return fmt.Errorf("%w: %v", container.ErrUnsupported, err)
	case errors.Is(err, rardecode.ErrSolidOpen):
		return container.ErrExtractionRequired
	default:
		return fmt.Errorf("%w: %v", container.ErrCorrupt, err)
	}
}

func cloneEntries(in []container.Entry) []container.Entry {
	out := make([]container.Entry, len(in))
	for i, e := range in {
		out[i] = e.Clone()
	}
	return out
}

// Format returns FormatName ("cbr").
func (r *Reader) Format() string { return FormatName }

// Entries returns a cloned slice of all archive members in listing order.
func (r *Reader) Entries() []container.Entry { return cloneEntries(r.entries) }

// Pages returns a cloned slice of readable image pages in natural reading order.
func (r *Reader) Pages() []container.Entry { return cloneEntries(r.pages) }

// ComicInfo returns the first root-level non-hidden ComicInfo.xml entry, if present.
func (r *Reader) ComicInfo() (container.Entry, bool) {
	if r.comicInfo < 0 {
		return container.Entry{}, false
	}
	return r.entries[r.comicInfo].Clone(), true
}

// Diagnostics returns a copy of observations recorded at open time.
func (r *Reader) Diagnostics() container.Diagnostics {
	d := r.diagnostics
	d.ImageCodecs = append([]string(nil), d.ImageCodecs...)
	return d
}

// Open streams the uncompressed bytes of the entry at index.
func (r *Reader) Open(index int) (io.ReadCloser, error) {
	if index < 0 || index >= len(r.entries) || r.entries[index].IsDir {
		return nil, container.ErrEntryNotFound
	}
	f := r.files[index]
	if f.Encrypted || f.HeaderEncrypted {
		return nil, container.ErrEncrypted
	}
	if isLinkEntry(&f.FileHeader) {
		return nil, fmt.Errorf("%w: redirection link entry", container.ErrUnsupported)
	}
	if r.entries[index].Size == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	// Upstream rardecode mutates h.winSize in packedFileReader.newArchiveFileFrom
	// for non-solid files whose dictionary exceeds UnPackedSize.
	r.mu.Lock()
	rc, err := f.Open()
	r.mu.Unlock()
	if err != nil {
		return nil, classify(err)
	}
	return &entryReader{rc: rc, remaining: r.entries[index].Size}, nil
}

type entryReader struct {
	rc        io.ReadCloser
	remaining int64
}

func (r *entryReader) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	r.remaining -= int64(n)
	if err != nil && !errors.Is(err, io.EOF) {
		return n, classify(err)
	}
	if errors.Is(err, io.EOF) && r.remaining > 0 {
		return n, fmt.Errorf("%w: truncated entry", container.ErrCorrupt)
	}
	return n, err
}

func (r *entryReader) Close() error {
	if err := r.rc.Close(); err != nil {
		return classify(err)
	}
	return nil
}

// Close is a no-op; the caller owns the underlying io.ReaderAt.
func (r *Reader) Close() error { return nil }
