package sevenzip

import (
	"context"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"

	sz "github.com/bodgit/sevenzip"
	"github.com/inexcession/tobiten/internal/container"
)

func wrapSourceErr(err error) error { return &sourceError{err: err} }

func classifySolid(err error) error {
	if errors.Is(err, container.ErrCorrupt) ||
		errors.Is(err, container.ErrUnsupported) ||
		errors.Is(err, container.ErrEncrypted) ||
		errors.Is(err, container.ErrExtractionLimit) {
		return err
	}
	return classify(err)
}

// ListSolid lists all members of a CB7 archive in archive order using header
// inspection without decoding ordinary packed member payloads (apart from a 7z
// encoded header itself) or opening member paths on disk.
func ListSolid(ctx context.Context, ra io.ReaderAt, size int64) ([]container.Entry, error) {
	return ListSolidWithLimits(ctx, ra, size, DefaultLimits())
}

// VisitSolid traverses all members of a CB7 archive in listing order over a
// single bounded source reader, reusing bodgit/sevenzip's per-stream pool
// across consecutive positive-size members of each solid stream. It validates
// declared budgets before decoding, verifies exposed nonzero member CRC32
// checksums, and never creates, opens, or resolves paths on disk.
func VisitSolid(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
	return VisitSolidWithLimits(ctx, ra, size, maxBytes, DefaultLimits(), visit)
}

func preflightSolidEntries(ctx context.Context, files []*sz.File, maxBytes int64) ([]container.Entry, error) {
	entries := make([]container.Entry, len(files))
	var total int64
	for i, f := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if f.UncompressedSize > math.MaxInt64 {
			return nil, fmt.Errorf("%w: entry %d size exceeds int64", container.ErrExtractionLimit, i)
		}
		var err error
		total, err = container.AddSolidBudget(total, int64(f.UncompressedSize), maxBytes)
		if err != nil {
			return nil, err
		}
		entry, _ := buildEntry(i, f)
		entries[i] = entry
	}
	return entries, nil
}

func visitSolidEntry(
	ctx context.Context,
	f *sz.File,
	entry container.Entry,
	remaining int64,
	drainBuf []byte,
	visit container.MemberVisitor,
) (int64, error) {
	if entry.IsDir || entry.Size == 0 {
		// Never open directories or zero-size members: preserves the zero-size
		// bypass and leaves any active pooled stream reader untouched.
		return container.VisitMember(ctx, entry, nil, remaining, classifySolid, drainBuf, visit)
	}
	rc, err := f.Open()
	if err != nil {
		return 0, classify(err)
	}
	var src io.Reader = rc
	if f.CRC32 != 0 {
		src = &crcCheckReader{
			r:     rc,
			h:     crc32.NewIEEE(),
			want:  f.CRC32,
			index: entry.Index,
		}
	}
	consumed, visitErr := container.VisitMember(ctx, entry, src, remaining, classifySolid, drainBuf, visit)
	closeErr := rc.Close()
	if visitErr != nil {
		return consumed, visitErr
	}
	if closeErr != nil {
		return consumed, classify(closeErr)
	}
	return consumed, nil
}

type crcCheckReader struct {
	r       io.Reader
	h       hash.Hash32
	want    uint32
	index   int
	checked bool
	err     error
}

func (c *crcCheckReader) Read(p []byte) (int, error) {
	if c.checked {
		if c.err != nil {
			return 0, c.err
		}
		return 0, io.EOF
	}
	n, err := c.r.Read(p)
	if n > 0 {
		_, _ = c.h.Write(p[:n])
	}
	if errors.Is(err, io.EOF) {
		c.checked = true
		if got := c.h.Sum32(); got != c.want {
			c.err = fmt.Errorf("%w: entry %d CRC32 mismatch (got %08x, want %08x)", container.ErrCorrupt, c.index, got, c.want)
			return n, c.err
		}
	}
	return n, err
}
