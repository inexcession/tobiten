package sevenzip

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"

	sz "github.com/bodgit/sevenzip"
	"github.com/inexcession/tobiten/internal/container"
)

// Limits mirrors github.com/bodgit/sevenzip.Limits so callers and tests can
// inject explicit allocation and structural budgets through the adapter API.
type Limits = sz.Limits

// Stats reports instance-owned metadata and decoder accounting for a reader.
type Stats = sz.Stats

// DefaultLimits returns the production safety limits enforced by default.
func DefaultLimits() Limits {
	return sz.DefaultLimits()
}

// NewReaderWithLimits opens a CB7 archive enforcing limits across headers and decoders.
// It does not own ra; all reads are bounded by size.
func NewReaderWithLimits(ra io.ReaderAt, size int64, limits Limits) (*Reader, error) {
	if ra == nil {
		return nil, fmt.Errorf("%w: nil source", container.ErrCorrupt)
	}
	if size < 0 {
		return nil, fmt.Errorf("%w: negative size", container.ErrCorrupt)
	}
	zr, err := sz.NewReaderWithLimits(io.NewSectionReader(sourceReader{ra}, 0, size), size, limits)
	if err != nil {
		return nil, classify(err)
	}
	r := &Reader{archive: zr, comicInfo: -1, entries: make([]container.Entry, len(zr.File))}
	streams := make(map[int]bool)
	for i, f := range zr.File {
		if f.UncompressedSize > math.MaxInt64 {
			_ = zr.Close()
			return nil, fmt.Errorf("%w: entry size exceeds int64", container.ErrUnsupported)
		}
		// The decoder reports Stream=0 for streamless members as well as the
		// first stream. Only positive-size members count as payloads; count all
		// of them, including directories, hidden files, and non-page members.
		if f.UncompressedSize > 0 {
			if streams[f.Stream] {
				_ = zr.Close()
				return nil, container.ErrExtractionRequired
			}
			streams[f.Stream] = true
		}
		entry, invalid := buildEntry(i, f)
		if invalid {
			r.diagnostics.InvalidUTF8Path = true
		}
		r.entries[i] = entry
		if r.comicInfo < 0 && !entry.IsDir && !container.IsHiddenPath(entry.NameBytes) && equalFoldASCII(entry.NameBytes, []byte("ComicInfo.xml")) {
			r.comicInfo = i
		}
	}
	r.pages = container.SelectPages(r.entries)
	r.diagnostics.ImageCodecs = container.DiagnoseCodecs(r.pages)
	return r, nil
}

// Stats returns instance-owned metadata and decoder accounting for r.
func (r *Reader) Stats() Stats {
	if r == nil || r.archive == nil {
		return Stats{}
	}
	return r.archive.Stats()
}

// ListSolidWithLimits lists all members of a CB7 archive using explicit limits.
func ListSolidWithLimits(ctx context.Context, ra io.ReaderAt, size int64, limits Limits) ([]container.Entry, error) {
	if ctx == nil {
		return nil, errors.New("container: nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ra == nil {
		return nil, fmt.Errorf("%w: nil source", container.ErrCorrupt)
	}
	if size < 0 {
		return nil, fmt.Errorf("%w: negative archive size", container.ErrCorrupt)
	}
	cra := container.ContextReaderAt(ctx, ra, size, wrapSourceErr)
	zr, err := sz.NewReaderWithLimits(cra, size, limits)
	if err != nil {
		return nil, classify(err)
	}
	defer func() { _ = zr.Close() }()
	entries := make([]container.Entry, len(zr.File))
	for i, f := range zr.File {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if f.UncompressedSize > math.MaxInt64 {
			return nil, fmt.Errorf("%w: entry %d size exceeds int64", container.ErrUnsupported, i)
		}
		entry, _ := buildEntry(i, f)
		entries[i] = entry
	}
	return entries, nil
}

// VisitSolidWithLimits traverses all members of a CB7 archive in listing order
// while enforcing both maxBytes and limits.
func VisitSolidWithLimits(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, limits Limits, visit container.MemberVisitor) error {
	_, err := visitSolidWithStats(ctx, ra, size, maxBytes, limits, visit)
	return err
}

func visitSolidWithStats(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, limits Limits, visit container.MemberVisitor) (stats Stats, err error) {
	if err := container.CheckVisitArgs(ctx, ra, size, maxBytes, visit); err != nil {
		return Stats{}, err
	}
	cra := container.ContextReaderAt(ctx, ra, size, wrapSourceErr)
	zr, err := sz.NewReaderWithLimits(cra, size, limits)
	if err != nil {
		return Stats{}, classify(err)
	}
	defer func() {
		_ = zr.Close()
		stats = zr.Stats()
	}()
	entries, err := preflightSolidEntries(ctx, zr.File, maxBytes)
	if err != nil {
		return Stats{}, err
	}
	drainBuf := make([]byte, container.DrainBufferSize)
	remaining := maxBytes
	for i, entry := range entries {
		if err := ctx.Err(); err != nil {
			return Stats{}, err
		}
		consumed, err := visitSolidEntry(ctx, zr.File[i], entry, remaining, drainBuf, visit)
		if err != nil {
			return Stats{}, err
		}
		remaining -= consumed
	}
	return Stats{}, nil
}
