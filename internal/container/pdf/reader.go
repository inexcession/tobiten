package pdf

import (
	"context"
	"fmt"
	"io"

	"github.com/inexcession/tobiten/internal/container"
)

// Reader is an immutable, metadata-only container.ContainerReader populated by
// synchronous bounded PDF inspection. It never retains the borrowed io.ReaderAt
// and never renders PDF pages inline in Open.
type Reader struct {
	info    DocumentInfo
	entries []container.Entry
}

var _ container.ContainerReader = (*Reader)(nil)

// NewReader runs bounded synchronous inspection through svc over the borrowed
// size bytes of ra. All guest and host read work completes before NewReader
// returns; ra is never retained.
func NewReader(ctx context.Context, svc *Service, ra io.ReaderAt, size int64) (*Reader, error) {
	if svc == nil {
		return nil, ErrNotRunning
	}
	info, err := svc.InspectBorrowed(ctx, ra, size)
	if err != nil {
		return nil, err
	}
	entries := make([]container.Entry, info.PageCount)
	for i := range info.PageCount {
		name := fmt.Sprintf("page-%04d.png", i+1)
		entries[i] = container.Entry{
			Index:     i,
			NameBytes: []byte(name),
			Name:      name,
			Size:      0,
			IsDir:     false,
		}
	}
	return &Reader{
		info:    info.Clone(),
		entries: entries,
	}, nil
}

// DocumentInfo returns a cloned snapshot of inspected page dimensions and rotations.
func (r *Reader) DocumentInfo() DocumentInfo {
	if r == nil {
		return DocumentInfo{}
	}
	return r.info.Clone()
}

// Format implements container.ContainerReader.
func (r *Reader) Format() string { return FormatName }

// Entries implements container.ContainerReader.
func (r *Reader) Entries() []container.Entry {
	return cloneEntries(r.entries)
}

// Pages implements container.ContainerReader.
func (r *Reader) Pages() []container.Entry {
	return cloneEntries(r.entries)
}

// ComicInfo implements container.ContainerReader. PDF containers do not carry ComicInfo.xml.
func (r *Reader) ComicInfo() (container.Entry, bool) {
	return container.Entry{}, false
}

// Open implements container.ContainerReader. Inline PDF rendering is rejected;
// callers must render pages through Service.RenderPage.
func (r *Reader) Open(int) (io.ReadCloser, error) {
	return nil, ErrInlineRenderUnsupported
}

// Diagnostics implements container.ContainerReader.
func (r *Reader) Diagnostics() container.Diagnostics {
	return container.Diagnostics{}
}

// Close implements container.ContainerReader. The borrowed io.ReaderAt is
// released before NewReader returns, so Close is a no-op.
func (r *Reader) Close() error {
	return nil
}

func cloneEntries(in []container.Entry) []container.Entry {
	if len(in) == 0 {
		return nil
	}
	out := make([]container.Entry, len(in))
	for i, e := range in {
		out[i] = e.Clone()
	}
	return out
}
