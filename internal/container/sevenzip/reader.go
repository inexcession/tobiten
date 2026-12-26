// Package sevenzip implements the pure-Go CB7 container backend.
package sevenzip

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"

	sz "github.com/bodgit/sevenzip"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/domain"
)

const FormatName = "cb7"

var signature = []byte{'7', 'z', 0xbc, 0xaf, 0x27, 0x1c}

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
func Sniff(header []byte) bool { return bytes.HasPrefix(header, signature) }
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

type sourceReader struct{ io.ReaderAt }

func (r sourceReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(p, off)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return n, &sourceError{err}
	}
	return n, err
}

// Reader lists the decoder's UTF-8 names before display formatting. The decoder
// appends a slash to directory names that do not already have one.
type Reader struct {
	archive     *sz.Reader
	entries     []container.Entry
	pages       []container.Entry
	comicInfo   int
	diagnostics container.Diagnostics
}

// NewReader does not own ra; all reads are bounded by size and DefaultLimits.
func NewReader(ra io.ReaderAt, size int64) (*Reader, error) {
	return NewReaderWithLimits(ra, size, DefaultLimits())
}

func equalFoldASCII(a, b []byte) bool { return bytes.EqualFold(a, b) }

func buildEntry(index int, f *sz.File) (container.Entry, bool) {
	name := []byte(f.Name)
	display, invalid := domain.FormatPathDisplay(name)
	return container.Entry{
		Index:     index,
		NameBytes: name,
		Name:      display,
		Size:      int64(f.UncompressedSize),
		IsDir:     f.FileInfo().IsDir(),
	}, invalid
}

func classify(err error) error {
	var src *sourceError
	if errors.As(err, &src) {
		return src.err
	}
	if errors.Is(err, sz.ErrLimit) {
		return fmt.Errorf("%w: %v", container.ErrExtractionLimit, err)
	}
	var readErr *sz.ReadError
	if errors.As(err, &readErr) && readErr.Encrypted {
		return fmt.Errorf("%w: %v", container.ErrEncrypted, err)
	}
	// sevenzip does not export its unsupported-algorithm sentinel.
	if strings.Contains(err.Error(), "sevenzip: unsupported compression algorithm") || strings.Contains(err.Error(), "sevenzip: TODO idAdditionalStreamsInfo") {
		return fmt.Errorf("%w: %v", container.ErrUnsupported, err)
	}
	return fmt.Errorf("%w: %v", container.ErrCorrupt, err)
}
func (r *Reader) Format() string { return FormatName }
func cloneEntries(in []container.Entry) []container.Entry {
	out := make([]container.Entry, len(in))
	for i, e := range in {
		out[i] = e.Clone()
	}
	return out
}
func (r *Reader) Entries() []container.Entry { return cloneEntries(r.entries) }
func (r *Reader) Pages() []container.Entry   { return cloneEntries(r.pages) }
func (r *Reader) ComicInfo() (container.Entry, bool) {
	if r.comicInfo < 0 {
		return container.Entry{}, false
	}
	return r.entries[r.comicInfo].Clone(), true
}
func (r *Reader) Diagnostics() container.Diagnostics {
	d := r.diagnostics
	d.ImageCodecs = append([]string(nil), d.ImageCodecs...)
	return d
}
func (r *Reader) Open(index int) (io.ReadCloser, error) {
	if index < 0 || index >= len(r.entries) || r.entries[index].IsDir {
		return nil, container.ErrEntryNotFound
	}
	// Avoid seeking through a shared stream for an empty tail substream.
	// Streamless empty files also need no decoder or source access.
	if r.entries[index].Size == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	rc, err := r.archive.File[index].Open()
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
func (r *Reader) Close() error {
	if r == nil || r.archive == nil {
		return nil
	}
	if err := r.archive.Close(); err != nil {
		return classify(err)
	}
	return nil
}
