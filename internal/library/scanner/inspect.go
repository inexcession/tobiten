package scanner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
)

// maxSolidScanMetadataBytes caps declared uncompressed prefix traversal when
// reading root ComicInfo.xml from a solid archive during library scans.
// It is independent of the page extraction cache budget.
const maxSolidScanMetadataBytes int64 = 4 << 30 // 4 GiB

// errStopSolidMetadata terminates sequential solid traversal immediately after
// reading the target root ComicInfo.xml member.
var errStopSolidMetadata = errors.New("scanner: stop solid metadata traversal")

func mediaFormatForContainer(name string) (domain.MediaFormat, bool) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "cbz":
		return domain.MediaFormatCBZ, true
	case "cbr":
		return domain.MediaFormatCBR, true
	case "cb7":
		return domain.MediaFormatCB7, true
	case "epub":
		return domain.MediaFormatEPUB, true
	case "pdf":
		return domain.MediaFormatPDF, true
	default:
		return "", false
	}
}

func eligibleSuffixesForRegistry(formats *container.FormatRegistry) [][]byte {
	var suffixes [][]byte
	seen := make(map[string]struct{})
	add := func(ext string) {
		if _, ok := seen[ext]; ok {
			return
		}
		seen[ext] = struct{}{}
		suffixes = append(suffixes, []byte(ext))
	}
	for _, f := range formats.Formats() {
		switch strings.ToLower(strings.TrimSpace(f.Name)) {
		case "cbz":
			add(".cbz")
		case "cbr":
			add(".cbr")
			add(".rar")
		case "cb7":
			add(".cb7")
			add(".7z")
		case "epub":
			add(".epub")
		case "pdf":
			add(".pdf")
		}
	}
	return suffixes
}

func callerDeadlineExpired(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	if ctx.Err() != nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline)
}

func isDocumentTimeoutPDFError(ctx context.Context, err error) bool {
	if err == nil || callerDeadlineExpired(ctx) {
		return false
	}
	var docTimeout *pdf.DocumentTimeoutError
	return errors.As(err, &docTimeout)
}

func isRetryablePDFError(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, pdf.ErrDocumentTimeout) {
		return false
	}
	if errors.Is(err, pdf.ErrQueueFull) ||
		errors.Is(err, pdf.ErrWaitersFull) ||
		errors.Is(err, pdf.ErrWaitTimeout) ||
		errors.Is(err, pdf.ErrShutdown) ||
		errors.Is(err, pdf.ErrNotRunning) ||
		errors.Is(err, pdf.ErrRuntimeClosed) ||
		errors.Is(err, pdf.ErrResultBudgetExceeded) {
		return true
	}
	return !callerDeadlineExpired(ctx) && errors.Is(err, context.DeadlineExceeded)
}

func hasEligibleArchiveSuffix(name []byte, suffixes [][]byte) bool {
	for _, suffix := range suffixes {
		if len(name) > len(suffix) && bytes.EqualFold(name[len(name)-len(suffix):], suffix) {
			return true
		}
	}
	return false
}

func isContextAbortErr(ctx context.Context, err error) bool {
	return callerDeadlineExpired(ctx) && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
}

func findRootComicInfo(entries []container.Entry) (int, container.Entry, bool) {
	for i, e := range entries {
		if !e.IsDir && !container.IsHiddenPath(e.NameBytes) && bytes.EqualFold(e.NameBytes, []byte("ComicInfo.xml")) {
			return i, e, true
		}
	}
	return -1, container.Entry{}, false
}

func hasInvalidUTF8Entry(entries []container.Entry) bool {
	for _, e := range entries {
		if !utf8.Valid(e.NameBytes) {
			return true
		}
	}
	return false
}

func preflightSolidMetadata(entries []container.Entry, ciPos int, maxMetadataBytes int64) (int64, error) {
	var prefixTotal int64
	for i := 0; i <= ciPos; i++ {
		var err error
		prefixTotal, err = container.AddSolidBudget(prefixTotal, entries[i].Size, maxMetadataBytes)
		if err != nil {
			return 0, err
		}
	}
	total := prefixTotal
	for i := ciPos + 1; i < len(entries); i++ {
		var err error
		total, err = container.AddSolidBudget(total, entries[i].Size, math.MaxInt64)
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}

func inspectSolidArchive(
	ctx context.Context,
	ra io.ReaderAt,
	size int64,
	format container.Format,
	mediaFormat domain.MediaFormat,
	maxMetadataBytes int64,
) (inspected *InspectedFile, cancelled bool, err error) {
	return inspectSolidArchiveWithLimiter(ctx, ra, size, format, mediaFormat, maxMetadataBytes, nil)
}

func inspectSolidArchiveWithLimiter(
	ctx context.Context,
	ra io.ReaderAt,
	size int64,
	format container.Format,
	mediaFormat domain.MediaFormat,
	maxMetadataBytes int64,
	limiter *container.DecoderLimiter,
) (inspected *InspectedFile, cancelled bool, err error) {
	if format.ListSolid == nil || format.VisitSolid == nil {
		return nil, false, container.ErrExtractionRequired
	}
	var (
		entries []container.Entry
		listErr error
	)
	if limiter != nil {
		entries, listErr = limiter.ListSolid(ctx, format, ra, size)
	} else {
		entries, listErr = format.ListSolid(ctx, ra, size)
	}
	if listErr != nil {
		if isContextAbortErr(ctx, listErr) {
			return nil, true, nil
		}
		return nil, false, listErr
	}
	for i, e := range entries {
		if e.Index != i {
			return nil, false, fmt.Errorf("%w: header entry ordinal %d at position %d", container.ErrCorrupt, e.Index, i)
		}
		if e.Size < 0 {
			return nil, false, fmt.Errorf("%w: negative uncompressed size for entry %d", container.ErrCorrupt, i)
		}
	}

	pages := container.SelectPages(entries)
	inspected = &InspectedFile{
		Format:             mediaFormat,
		SolidArchive:       true,
		PageCount:          len(pages),
		ImageCodecs:        slices.Clone(container.DiagnoseCodecs(pages)),
		ArchiveInvalidUTF8: hasInvalidUTF8Entry(entries),
	}

	ciPos, ciEntry, hasCI := findRootComicInfo(entries)
	if !hasCI {
		inspected.CoverPageIndex, inspected.SuppressedPages = selectPagesAndCover(pages, nil)
		return inspected, false, nil
	}
	if ciEntry.Size > maxComicInfoBytes {
		inspected.ComicInfoErr = fmt.Errorf("comicinfo: XML exceeds %d bytes", maxComicInfoBytes)
		inspected.CoverPageIndex, inspected.SuppressedPages = selectPagesAndCover(pages, nil)
		return inspected, false, nil
	}

	visitMaxBytes, err := preflightSolidMetadata(entries, ciPos, maxMetadataBytes)
	if err != nil {
		if errors.Is(err, container.ErrExtractionLimit) {
			inspected.ComicInfoErr = fmt.Errorf("comicinfo: solid metadata prefix exceeds %d-byte limit: %w", maxMetadataBytes, err)
			inspected.CoverPageIndex, inspected.SuppressedPages = selectPagesAndCover(pages, nil)
			return inspected, false, nil
		}
		return nil, false, err
	}

	visitFn := format.VisitSolid
	if limiter != nil {
		visitFn = func(visitCtx context.Context, visitRA io.ReaderAt, visitSize, maxBytes int64, memberVisit container.MemberVisitor) error {
			return limiter.VisitSolid(visitCtx, format, visitRA, visitSize, maxBytes, memberVisit)
		}
	}
	rawXML, cancelled, err := readSolidComicInfo(ctx, ra, size, visitFn, visitMaxBytes, entries, ciPos)
	if cancelled {
		return nil, true, nil
	}
	if err != nil {
		if errors.Is(err, container.ErrExtractionLimit) {
			inspected.ComicInfoErr = fmt.Errorf("comicinfo: solid metadata exceeds limit: %w", err)
			inspected.CoverPageIndex, inspected.SuppressedPages = selectPagesAndCover(pages, nil)
			return inspected, false, nil
		}
		return nil, false, err
	}

	meta, diags, parseErr := comicinfo.Parse(bytes.NewReader(rawXML), comicinfo.Lenient)
	if parseErr != nil {
		inspected.ComicInfoErr = parseErr
	} else {
		inspected.ComicInfo = &meta
		inspected.ComicInfoDiagnostics = diags
	}
	inspected.CoverPageIndex, inspected.SuppressedPages = selectPagesAndCover(pages, inspected.ComicInfo)
	if inspected.ComicInfo != nil {
		inspected.ComicInfo.Pages = nil
	}
	return inspected, false, nil
}

func readSolidComicInfo(
	ctx context.Context,
	ra io.ReaderAt,
	size int64,
	visit container.SequentialVisitor,
	visitMaxBytes int64,
	entries []container.Entry,
	ciPos int,
) (rawXML []byte, cancelled bool, err error) {
	ciEntry := entries[ciPos]
	visitIdx := 0
	var captured []byte

	visitErr := visit(ctx, ra, size, visitMaxBytes, func(e container.Entry, r io.Reader) error {
		if visitIdx > ciPos || visitIdx >= len(entries) {
			return fmt.Errorf("%w: unexpected member %d past target %d", container.ErrCorrupt, e.Index, ciPos)
		}
		want := entries[visitIdx]
		if e.Index != want.Index || !bytes.Equal(e.NameBytes, want.NameBytes) || e.Size != want.Size || e.IsDir != want.IsDir {
			return fmt.Errorf("%w: solid member %d header mismatch", container.ErrCorrupt, visitIdx)
		}
		isTarget := visitIdx == ciPos
		visitIdx++
		if !isTarget {
			return nil
		}

		raw, readErr := io.ReadAll(io.LimitReader(r, maxComicInfoBytes+1))
		if readErr != nil {
			return readErr
		}
		if len(raw) > maxComicInfoBytes {
			return fmt.Errorf("%w: comicinfo: XML exceeds %d bytes", container.ErrExtractionLimit, maxComicInfoBytes)
		}
		if int64(len(raw)) != ciEntry.Size {
			return fmt.Errorf("%w: solid ComicInfo.xml size mismatch (%d of %d bytes)", container.ErrCorrupt, len(raw), ciEntry.Size)
		}
		captured = raw
		return errStopSolidMetadata
	})

	if errors.Is(visitErr, errStopSolidMetadata) {
		if visitIdx != ciPos+1 {
			return nil, false, fmt.Errorf("%w: solid visitor stopped at member %d, want %d", container.ErrCorrupt, visitIdx, ciPos+1)
		}
		return captured, false, nil
	}
	if isContextAbortErr(ctx, visitErr) {
		return nil, true, nil
	}
	if visitErr != nil {
		return nil, false, visitErr
	}
	return nil, false, fmt.Errorf("%w: archive ended before ComicInfo.xml at ordinal %d", container.ErrCorrupt, ciPos)
}
