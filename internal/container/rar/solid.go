package rar

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/nwaples/rardecode/v2"
)

var _ container.SequentialVisitor = VisitSolid

// ListSolid lists all members of a single-volume RAR archive in archive order
// using packed-header inspection without decoding ordinary packed payloads,
// opening member paths, or probing continuation volumes.
func ListSolid(ctx context.Context, ra io.ReaderAt, size int64) ([]container.Entry, error) {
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
	if err := verifySignature(cra, size); err != nil {
		return nil, err
	}
	files, err := listSolidFiles(ctx, cra, size)
	if err != nil {
		return nil, err
	}
	entries := make([]container.Entry, len(files))
	for i, f := range files {
		if f.UnKnownSize {
			return nil, fmt.Errorf("%w: unknown uncompressed size for %q", container.ErrUnsupported, f.Name)
		}
		if f.UnPackedSize < 0 {
			return nil, fmt.Errorf("%w: negative uncompressed size for %q", container.ErrCorrupt, f.Name)
		}
		entry, _ := buildEntry(i, &f.FileHeader)
		entries[i] = entry
	}
	return entries, nil
}

// VisitSolid preflights a single-volume RAR archive with packed-header listing
// and then traverses it once sequentially via rardecode.NewReader, delivering
// each member in archive order to visit while enforcing maxBytes across all
// uncompressed payloads.
func VisitSolid(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
	if err := container.CheckVisitArgs(ctx, ra, size, maxBytes, visit); err != nil {
		return err
	}
	cra := container.ContextReaderAt(ctx, ra, size, wrapSourceErr)
	if err := verifySignature(cra, size); err != nil {
		return err
	}
	entries, err := preflightSolid(ctx, cra, size, maxBytes)
	if err != nil {
		return err
	}
	rr, err := rardecode.NewReader(
		io.NewSectionReader(cra, 0, size),
		rardecode.MaxDictionarySize(MaxDictionarySize),
	)
	if err != nil {
		return classify(err)
	}
	return traverseSolid(ctx, rr, entries, maxBytes, visit)
}

func listSolidFiles(ctx context.Context, ra io.ReaderAt, size int64) ([]*rardecode.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	files, err := listArchive(ra, size)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return files, nil
}

func preflightSolid(ctx context.Context, ra io.ReaderAt, size, maxBytes int64) ([]container.Entry, error) {
	files, err := listSolidFiles(ctx, ra, size)
	if err != nil {
		return nil, err
	}
	entries := make([]container.Entry, len(files))
	var total int64
	for i, f := range files {
		if f.Encrypted || f.HeaderEncrypted {
			return nil, fmt.Errorf("%w: encrypted member %q", container.ErrEncrypted, f.Name)
		}
		if isLinkEntry(&f.FileHeader) {
			return nil, fmt.Errorf("%w: redirection link entry %q", container.ErrUnsupported, f.Name)
		}
		if f.UnKnownSize {
			return nil, fmt.Errorf("%w: unknown uncompressed size for %q", container.ErrUnsupported, f.Name)
		}
		total, err = container.AddSolidBudget(total, f.UnPackedSize, maxBytes)
		if err != nil {
			return nil, err
		}
		entry, _ := buildEntry(i, &f.FileHeader)
		entries[i] = entry
	}
	return entries, nil
}

func traverseSolid(
	ctx context.Context,
	rr *rardecode.Reader,
	entries []container.Entry,
	maxBytes int64,
	visit container.MemberVisitor,
) error {
	drainBuf := make([]byte, container.DrainBufferSize)
	var used int64
	idx := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := rr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return classify(err)
		}
		if err := reconcileHeader(idx, entries, hdr); err != nil {
			return err
		}
		n, err := container.VisitMember(ctx, entries[idx], rr, maxBytes-used, classify, drainBuf, visit)
		if err != nil {
			return err
		}
		used += n
		idx++
	}
	if idx != len(entries) {
		return fmt.Errorf("%w: archive ended after %d of %d members", container.ErrCorrupt, idx, len(entries))
	}
	return ctx.Err()
}

func reconcileHeader(index int, entries []container.Entry, hdr *rardecode.FileHeader) error {
	if index >= len(entries) {
		return fmt.Errorf("%w: unexpected extra member %q", container.ErrCorrupt, hdr.Name)
	}
	want := entries[index]
	if hdr.Encrypted || hdr.HeaderEncrypted {
		return fmt.Errorf("%w: encrypted member %q", container.ErrEncrypted, hdr.Name)
	}
	if isLinkEntry(hdr) {
		return fmt.Errorf("%w: redirection link entry %q", container.ErrUnsupported, hdr.Name)
	}
	if hdr.UnKnownSize || hdr.Name != string(want.NameBytes) || hdr.IsDir != want.IsDir || hdr.UnPackedSize != want.Size {
		return fmt.Errorf("%w: member %d header mismatch", container.ErrCorrupt, index)
	}
	return nil
}
