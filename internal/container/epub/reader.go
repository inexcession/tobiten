// Package epub implements a pure-Go EPUB container reader over caller-owned
// io.ReaderAt inputs without extracting files to disk or fetching remote
// resources (ADR-0004, ADR-0009).
//
// It recognizes EPUB archives strictly by their leading local ZIP entry named
// "mimetype" with a stored "application/epub+zip" payload within
// container.SniffLen (1024 bytes), registers ahead of generic ZIP/CBZ in a
// container.FormatRegistry, validates META-INF/container.xml, rejects
// unsupported encryption, reuses internal/metadata/opf.Parse, validates
// manifest and spine targets, and exposes typed spine and relative-asset
// access without fabricating comic pages.
//
// Default safety ceilings enforced during open and streaming:
//   - DefaultMaxEntries (10,000): ZIP central directory entries indexed.
//   - DefaultMaxCentralDirBytes (16 MiB): central directory size before indexing.
//   - DefaultMaxPathBytes (4,096): member path and URI reference byte length.
//   - DefaultMaxArchivePathDepth (128): '/' directory edges in archive paths.
//   - DefaultMaxContainerXMLBytes (256 KiB): META-INF/container.xml size.
//   - DefaultMaxContainerXMLDepth (16): META-INF/container.xml nesting depth.
//   - DefaultMaxContainerXMLElements (1,024): container.xml start elements.
//   - DefaultMaxContainerXMLAttributes (32): attributes per start element.
//   - DefaultMaxContainerXMLTotalAttributes (2,048): total container.xml attrs.
//   - DefaultMaxContainerXMLTokens (4,096): total container.xml XML tokens.
//   - DefaultMaxOPFBytes (2 MiB, opf.MaxBytes): selected OPF document size.
//   - DefaultMaxMetadataBytes (4 MiB): combined metadata decoded during open.
//   - DefaultMaxAssetBytes (64 MiB): declared and decoded bytes per opened entry.
//   - DefaultMaxFallbackDepth (64): iterative manifest fallback-chain steps.
package epub

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/metadata/opf"
)

const (
	// FormatName is the registered name of the EPUB container backend.
	FormatName = "epub"
	// FormatPriority places EPUB sniffing ahead of generic ZIP/CBZ (priority 0).
	FormatPriority = 10

	epubMimetypeName = "mimetype"
	epubMimetype     = "application/epub+zip"

	zipLocalHeaderLen  = 30
	zipFlagEncrypted   = 0x1
	zipFlagDataDesc    = 0x8
	zipLocalHeaderSign = "PK\x03\x04"

	// DefaultMaxEntries bounds ZIP central directory entries indexed on open.
	DefaultMaxEntries = 10000
	// DefaultMaxCentralDirBytes bounds ZIP central directory size before indexing.
	DefaultMaxCentralDirBytes int64 = 16 << 20
	// DefaultMaxPathBytes bounds archive member paths and URI references.
	DefaultMaxPathBytes = 4096
	// DefaultMaxArchivePathDepth bounds '/' directory edges in archive paths.
	DefaultMaxArchivePathDepth = 128
	// DefaultMaxContainerXMLBytes bounds META-INF/container.xml size.
	DefaultMaxContainerXMLBytes int64 = 256 << 10
	// DefaultMaxContainerXMLDepth bounds nesting depth in META-INF/container.xml.
	DefaultMaxContainerXMLDepth = 16
	// DefaultMaxContainerXMLElements bounds start elements in META-INF/container.xml.
	DefaultMaxContainerXMLElements = 1024
	// DefaultMaxContainerXMLAttributes bounds attributes per start element in container.xml.
	DefaultMaxContainerXMLAttributes = 32
	// DefaultMaxContainerXMLTotalAttributes bounds total attributes in container.xml.
	DefaultMaxContainerXMLTotalAttributes = 2048
	// DefaultMaxContainerXMLTokens bounds XML tokens scanned in container.xml.
	DefaultMaxContainerXMLTokens = 4096
	// DefaultMaxOPFBytes bounds the selected OPF document size.
	DefaultMaxOPFBytes int64 = opf.MaxBytes
	// DefaultMaxMetadataBytes bounds combined decoded metadata bytes read on open.
	DefaultMaxMetadataBytes int64 = 4 << 20
	// DefaultMaxAssetBytes bounds declared and decoded bytes per opened archive member.
	DefaultMaxAssetBytes int64 = 64 << 20
	// DefaultMaxFallbackDepth bounds iterative manifest fallback-chain validation steps.
	DefaultMaxFallbackDepth = 64
)

// Sentinel errors returned by package epub. Each wraps the corresponding
// container sentinel so callers can match either layer.
var (
	// ErrInvalidContainer indicates a malformed or incomplete EPUB container.
	ErrInvalidContainer = fmt.Errorf("%w: invalid epub container", container.ErrCorrupt)
	// ErrInvalidPackage indicates an invalid OPF package or reference graph.
	ErrInvalidPackage = fmt.Errorf("%w: invalid epub package", container.ErrCorrupt)
	// ErrInvalidResource indicates a malformed, external, absolute, or escaping URI reference.
	ErrInvalidResource = fmt.Errorf("%w: invalid epub resource reference", container.ErrCorrupt)
	// ErrAmbiguousResource indicates duplicate or colliding archive member paths.
	ErrAmbiguousResource = fmt.Errorf("%w: ambiguous duplicate archive member", container.ErrCorrupt)
	// ErrResourceNotFound indicates a missing target archive member.
	ErrResourceNotFound = fmt.Errorf("%w: epub resource not found", container.ErrEntryNotFound)
	// ErrUnsupportedEncryption indicates ZIP encryption or META-INF/encryption.xml.
	ErrUnsupportedEncryption = fmt.Errorf("%w: %w: unsupported epub encryption", container.ErrEncrypted, container.ErrUnsupported)
	// ErrUnsupportedRootfile indicates container.xml lists no supported OPF rootfile.
	ErrUnsupportedRootfile = fmt.Errorf("%w: unsupported container rootfile media type", container.ErrUnsupported)
	// ErrLimitExceeded indicates a structural, metadata, or decoded-byte ceiling was exceeded.
	ErrLimitExceeded = fmt.Errorf("%w: epub limit exceeded", container.ErrExtractionLimit)
)

// Limits defines explicit bounds enforced when opening and streaming an EPUB.
type Limits struct {
	MaxEntries                     int
	MaxCentralDirBytes             int64
	MaxPathBytes                   int
	MaxArchivePathDepth            int
	MaxContainerXMLBytes           int64
	MaxContainerXMLDepth           int
	MaxContainerXMLElements        int
	MaxContainerXMLAttributes      int
	MaxContainerXMLTotalAttributes int
	MaxContainerXMLTokens          int
	MaxOPFBytes                    int64
	MaxMetadataBytes               int64
	MaxAssetBytes                  int64
	MaxFallbackDepth               int
}

// DefaultLimits returns the production safety ceilings enforced by NewReader.
func DefaultLimits() Limits {
	return Limits{
		MaxEntries:                     DefaultMaxEntries,
		MaxCentralDirBytes:             DefaultMaxCentralDirBytes,
		MaxPathBytes:                   DefaultMaxPathBytes,
		MaxArchivePathDepth:            DefaultMaxArchivePathDepth,
		MaxContainerXMLBytes:           DefaultMaxContainerXMLBytes,
		MaxContainerXMLDepth:           DefaultMaxContainerXMLDepth,
		MaxContainerXMLElements:        DefaultMaxContainerXMLElements,
		MaxContainerXMLAttributes:      DefaultMaxContainerXMLAttributes,
		MaxContainerXMLTotalAttributes: DefaultMaxContainerXMLTotalAttributes,
		MaxContainerXMLTokens:          DefaultMaxContainerXMLTokens,
		MaxOPFBytes:                    DefaultMaxOPFBytes,
		MaxMetadataBytes:               DefaultMaxMetadataBytes,
		MaxAssetBytes:                  DefaultMaxAssetBytes,
		MaxFallbackDepth:               DefaultMaxFallbackDepth,
	}
}

func validateLimits(l Limits) error {
	positive := []struct {
		name string
		val  int64
	}{
		{"MaxEntries", int64(l.MaxEntries)},
		{"MaxCentralDirBytes", l.MaxCentralDirBytes},
		{"MaxPathBytes", int64(l.MaxPathBytes)},
		{"MaxArchivePathDepth", int64(l.MaxArchivePathDepth)},
		{"MaxContainerXMLBytes", l.MaxContainerXMLBytes},
		{"MaxContainerXMLDepth", int64(l.MaxContainerXMLDepth)},
		{"MaxContainerXMLElements", int64(l.MaxContainerXMLElements)},
		{"MaxContainerXMLAttributes", int64(l.MaxContainerXMLAttributes)},
		{"MaxContainerXMLTotalAttributes", int64(l.MaxContainerXMLTotalAttributes)},
		{"MaxContainerXMLTokens", int64(l.MaxContainerXMLTokens)},
		{"MaxOPFBytes", l.MaxOPFBytes},
		{"MaxMetadataBytes", l.MaxMetadataBytes},
		{"MaxAssetBytes", l.MaxAssetBytes},
		{"MaxFallbackDepth", int64(l.MaxFallbackDepth)},
	}
	for _, p := range positive {
		if p.val <= 0 {
			return fmt.Errorf("%w: invalid limit %s=%d", ErrInvalidContainer, p.name, p.val)
		}
	}
	if l.MaxOPFBytes > opf.MaxBytes {
		return fmt.Errorf("%w: MaxOPFBytes=%d exceeds opf.MaxBytes=%d", ErrInvalidContainer, l.MaxOPFBytes, opf.MaxBytes)
	}
	return nil
}

// Format returns the container.Format registration for EPUB. It does not alter
// production registration; callers register it explicitly.
func Format() container.Format {
	return container.Format{
		Name:     FormatName,
		Priority: FormatPriority,
		Sniff:    Sniff,
		Open:     Open,
	}
}

// Sniff reports whether header begins with a local ZIP file header for an
// unencrypted, stored "mimetype" entry with exact payload "application/epub+zip"
// contained within container.SniffLen bytes.
func Sniff(header []byte) bool {
	if len(header) > container.SniffLen {
		header = header[:container.SniffLen]
	}
	if len(header) < zipLocalHeaderLen || !bytes.HasPrefix(header, []byte(zipLocalHeaderSign)) {
		return false
	}
	flags := binary.LittleEndian.Uint16(header[6:8])
	if flags&(zipFlagEncrypted|zipFlagDataDesc) != 0 {
		return false
	}
	method := binary.LittleEndian.Uint16(header[8:10])
	if method != zip.Store {
		return false
	}
	compSize := binary.LittleEndian.Uint32(header[18:22])
	uncompSize := binary.LittleEndian.Uint32(header[22:26])
	if compSize != uint32(len(epubMimetype)) || uncompSize != uint32(len(epubMimetype)) {
		return false
	}
	nameLen := int(binary.LittleEndian.Uint16(header[26:28]))
	if nameLen != len(epubMimetypeName) {
		return false
	}
	extraLen := int(binary.LittleEndian.Uint16(header[28:30]))
	nameEnd := zipLocalHeaderLen + nameLen
	dataStart := nameEnd + extraLen
	dataEnd := dataStart + len(epubMimetype)
	if dataEnd > len(header) {
		return false
	}
	return string(header[zipLocalHeaderLen:nameEnd]) == epubMimetypeName &&
		string(header[dataStart:dataEnd]) == epubMimetype
}

// Open implements container.Format.Open using DefaultLimits.
func Open(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
	return NewReader(ra, size)
}

type sourceError struct{ err error }

func (e *sourceError) Error() string { return e.err.Error() }
func (e *sourceError) Unwrap() error { return e.err }

type sourceReader struct{ io.ReaderAt }

func (r sourceReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(p, off)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return n, &sourceError{err: err}
	}
	return n, err
}

func unwrapSourceErr(err error) error {
	var se *sourceError
	if errors.As(err, &se) {
		return se.err
	}
	return nil
}

// Reader is a validated, concurrency-safe EPUB ContainerReader over a
// caller-owned io.ReaderAt. It never extracts to disk or closes ra.
type Reader struct {
	zr           *zip.Reader
	limits       Limits
	entries      []container.Entry
	index        *memberIndex
	pkg          Package
	manifestByID map[string]int
	diagnostics  container.Diagnostics
}

var _ container.ContainerReader = (*Reader)(nil)

// NewReader opens and validates an EPUB archive using DefaultLimits.
func NewReader(ra io.ReaderAt, size int64) (*Reader, error) {
	return NewReaderWithLimits(ra, size, DefaultLimits())
}

// NewReaderWithLimits opens and validates an EPUB archive enforcing limits.
func NewReaderWithLimits(ra io.ReaderAt, size int64, limits Limits) (*Reader, error) {
	if ra == nil {
		return nil, fmt.Errorf("%w: nil source", ErrInvalidContainer)
	}
	if size < 0 {
		return nil, fmt.Errorf("%w: negative size", ErrInvalidContainer)
	}
	if err := validateLimits(limits); err != nil {
		return nil, err
	}
	sra := sourceReader{ra}
	if err := verifyLeadingHeader(sra, size); err != nil {
		return nil, err
	}
	zr, entries, diag, err := openBoundedZip(sra, size, limits)
	if err != nil {
		return nil, err
	}
	idx, err := buildMemberIndex(entries, limits.MaxPathBytes, limits.MaxArchivePathDepth)
	if err != nil {
		return nil, err
	}
	remaining := limits.MaxMetadataBytes
	if remaining, err = validateMimetype(zr, idx, remaining); err != nil {
		return nil, err
	}
	if exists, _ := idx.hasFile(encryptionXMLPath); exists {
		return nil, fmt.Errorf("%w: %s present", ErrUnsupportedEncryption, encryptionXMLPath)
	}
	opfPath, remaining, err := readAndParseContainerXML(zr, idx, limits, remaining)
	if err != nil {
		return nil, err
	}
	parsedOPF, err := readAndParseOPF(zr, idx, opfPath, limits, remaining)
	if err != nil {
		return nil, err
	}
	pkg, byID, err := buildPackage(opfPath, parsedOPF, idx, limits)
	if err != nil {
		return nil, err
	}
	return &Reader{
		zr:           zr,
		limits:       limits,
		entries:      entries,
		index:        idx,
		pkg:          pkg,
		manifestByID: byID,
		diagnostics:  diag,
	}, nil
}

func verifyLeadingHeader(sra sourceReader, size int64) error {
	n := int64(container.SniffLen)
	if size < n {
		n = size
	}
	if n == 0 {
		return container.ErrUnknownFormat
	}
	header := make([]byte, n)
	if err := container.ReadFullAt(sra, header, 0); err != nil {
		if src := unwrapSourceErr(err); src != nil {
			return src
		}
		return fmt.Errorf("%w: read header: %v", ErrInvalidContainer, err)
	}
	if !Sniff(header) {
		return container.ErrUnknownFormat
	}
	return nil
}

func openBoundedZip(sra sourceReader, size int64, limits Limits) (*zip.Reader, []container.Entry, container.Diagnostics, error) {
	dir, err := cbz.LocateDirectory(sra, size)
	if err != nil {
		if src := unwrapSourceErr(err); src != nil {
			return nil, nil, container.Diagnostics{}, src
		}
		return nil, nil, container.Diagnostics{}, err
	}
	if dir.Size > limits.MaxCentralDirBytes {
		return nil, nil, container.Diagnostics{}, fmt.Errorf("%w: central directory size %d exceeds limit %d", ErrLimitExceeded, dir.Size, limits.MaxCentralDirBytes)
	}
	zr, err := zip.NewReader(sra, size)
	if err != nil && (!errors.Is(err, zip.ErrInsecurePath) || zr == nil) {
		if src := unwrapSourceErr(err); src != nil {
			return nil, nil, container.Diagnostics{}, src
		}
		return nil, nil, container.Diagnostics{}, fmt.Errorf("%w: %v", ErrInvalidContainer, err)
	}
	if len(zr.File) > limits.MaxEntries {
		return nil, nil, container.Diagnostics{}, fmt.Errorf("%w: entry count %d exceeds limit %d", ErrLimitExceeded, len(zr.File), limits.MaxEntries)
	}
	entries := make([]container.Entry, len(zr.File))
	var diag container.Diagnostics
	for i, f := range zr.File {
		if f.Flags&zipFlagEncrypted != 0 {
			return nil, nil, container.Diagnostics{}, fmt.Errorf("%w: encrypted entry %q", ErrUnsupportedEncryption, f.Name)
		}
		if f.UncompressedSize64 > math.MaxInt64 {
			return nil, nil, container.Diagnostics{}, fmt.Errorf("%w: entry %d size exceeds int64", ErrLimitExceeded, i)
		}
		name := []byte(f.Name)
		display, invalid := domain.FormatPathDisplay(name)
		if invalid {
			diag.InvalidUTF8Path = true
		}
		entries[i] = container.Entry{
			Index:     i,
			NameBytes: name,
			Name:      display,
			Size:      int64(f.UncompressedSize64),
			IsDir:     len(name) > 0 && name[len(name)-1] == '/',
		}
	}
	return zr, entries, diag, nil
}

func validateMimetype(zr *zip.Reader, idx *memberIndex, remaining int64) (int64, error) {
	if len(zr.File) == 0 {
		return 0, fmt.Errorf("%w: empty archive", ErrInvalidContainer)
	}
	first := zr.File[0]
	if first.Name != epubMimetypeName || first.Method != zip.Store || first.Flags&(zipFlagEncrypted|zipFlagDataDesc) != 0 {
		return 0, fmt.Errorf("%w: first entry must be unencrypted stored %q", ErrInvalidContainer, epubMimetypeName)
	}
	res, err := idx.lookupContainerPath(epubMimetypeName)
	if err != nil {
		return 0, err
	}
	if res.EntryIndex != 0 {
		return 0, fmt.Errorf("%w: %q must be the first archive entry", ErrInvalidContainer, epubMimetypeName)
	}
	data, nextRemaining, err := readBoundedEntry(first, int64(len(epubMimetype)), remaining)
	if err != nil {
		return 0, err
	}
	if string(data) != epubMimetype {
		return 0, fmt.Errorf("%w: invalid mimetype payload %q", ErrInvalidContainer, string(data))
	}
	return nextRemaining, nil
}

func readAndParseContainerXML(zr *zip.Reader, idx *memberIndex, limits Limits, remaining int64) (string, int64, error) {
	res, err := idx.lookupContainerPath(containerXMLPath)
	if err != nil {
		return "", 0, fmt.Errorf("missing or invalid %s: %w", containerXMLPath, err)
	}
	data, nextRemaining, err := readBoundedEntry(zr.File[res.EntryIndex], limits.MaxContainerXMLBytes, remaining)
	if err != nil {
		return "", 0, err
	}
	opfPath, err := parseContainerXML(data, limits)
	if err != nil {
		return "", 0, err
	}
	return opfPath, nextRemaining, nil
}

func readAndParseOPF(zr *zip.Reader, idx *memberIndex, opfPath string, limits Limits, remaining int64) (opf.Package, error) {
	res, err := idx.lookupContainerPath(opfPath)
	if err != nil {
		return opf.Package{}, fmt.Errorf("OPF rootfile %q: %w", opfPath, err)
	}
	data, _, err := readBoundedEntry(zr.File[res.EntryIndex], limits.MaxOPFBytes, remaining)
	if err != nil {
		return opf.Package{}, err
	}
	parsed, err := opf.Parse(bytes.NewReader(data))
	if err != nil {
		return opf.Package{}, wrapOPFError(err)
	}
	return parsed, nil
}

func readBoundedEntry(f *zip.File, maxBytes, remaining int64) ([]byte, int64, error) {
	limit := maxBytes
	if remaining < limit {
		limit = remaining
	}
	if limit < 0 {
		return nil, 0, fmt.Errorf("%w: metadata byte budget exhausted", ErrLimitExceeded)
	}
	if f.UncompressedSize64 > uint64(limit) {
		return nil, 0, fmt.Errorf("%w: entry %q declared size %d exceeds limit %d", ErrLimitExceeded, f.Name, f.UncompressedSize64, limit)
	}
	rc, err := openZipFile(f, limit)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(rc)
	if err != nil {
		return nil, 0, err
	}
	return data, remaining - int64(len(data)), nil
}

func openZipFile(f *zip.File, maxBytes int64) (io.ReadCloser, error) {
	if f.Flags&zipFlagEncrypted != 0 {
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedEncryption, f.Name)
	}
	if f.UncompressedSize64 > uint64(maxBytes) {
		return nil, fmt.Errorf("%w: entry %q declared size %d exceeds limit %d", ErrLimitExceeded, f.Name, f.UncompressedSize64, maxBytes)
	}
	rc, err := f.Open()
	if err != nil {
		return nil, classifyZipErr(err)
	}
	return &boundedReadCloser{
		rc:       rc,
		name:     f.Name,
		declared: int64(f.UncompressedSize64),
		maxBytes: maxBytes,
	}, nil
}

func classifyZipErr(err error) error {
	if src := unwrapSourceErr(err); src != nil {
		return src
	}
	if errors.Is(err, zip.ErrAlgorithm) {
		return fmt.Errorf("%w: %w", container.ErrUnsupported, err)
	}
	if errors.Is(err, zip.ErrChecksum) {
		return fmt.Errorf("%w: %w", container.ErrCorrupt, err)
	}
	return fmt.Errorf("%w: %w", container.ErrCorrupt, err)
}

type boundedReadCloser struct {
	rc       io.ReadCloser
	name     string
	declared int64
	maxBytes int64
	read     int64
}

func (b *boundedReadCloser) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.read >= b.declared {
		var probe [1]byte
		n, err := b.rc.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("%w: entry %q decoded output exceeds declared size %d", ErrInvalidContainer, b.name, b.declared)
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, classifyZipErr(err)
		}
		return 0, io.EOF
	}
	n, err := b.rc.Read(p)
	if n > 0 {
		next := b.read + int64(n)
		if next > b.maxBytes {
			return 0, fmt.Errorf("%w: entry %q decoded output exceeds limit %d", ErrLimitExceeded, b.name, b.maxBytes)
		}
		if next > b.declared {
			return 0, fmt.Errorf("%w: entry %q decoded output exceeds declared size %d", ErrInvalidContainer, b.name, b.declared)
		}
		b.read = next
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return n, classifyZipErr(err)
	}
	return n, err
}

func (b *boundedReadCloser) Close() error {
	if err := b.rc.Close(); err != nil {
		return classifyZipErr(err)
	}
	return nil
}

// Format implements container.ContainerReader.
func (r *Reader) Format() string { return FormatName }

// Entries implements container.ContainerReader.
func (r *Reader) Entries() []container.Entry {
	out := make([]container.Entry, len(r.entries))
	for i, e := range r.entries {
		out[i] = e.Clone()
	}
	return out
}

// Pages implements container.ContainerReader. Reflowable EPUBs never fabricate
// comic pages; callers use Spine and resource resolution instead.
func (r *Reader) Pages() []container.Entry { return nil }

// ComicInfo implements container.ContainerReader.
func (r *Reader) ComicInfo() (container.Entry, bool) { return container.Entry{}, false }

// Diagnostics implements container.ContainerReader.
func (r *Reader) Diagnostics() container.Diagnostics {
	d := r.diagnostics
	d.ImageCodecs = append([]string(nil), d.ImageCodecs...)
	return d
}

// Open implements container.ContainerReader. It streams the uncompressed bytes
// of the entry at index directly from the caller-owned io.ReaderAt.
func (r *Reader) Open(index int) (io.ReadCloser, error) {
	if index < 0 || index >= len(r.zr.File) || r.entries[index].IsDir {
		return nil, container.ErrEntryNotFound
	}
	return openZipFile(r.zr.File[index], r.limits.MaxAssetBytes)
}

// Close implements container.ContainerReader. The caller owns the io.ReaderAt.
func (r *Reader) Close() error { return nil }

// OPFPath returns the selected container-relative OPF package path.
func (r *Reader) OPFPath() string { return r.pkg.OPFPath }

// Package returns a defensive copy of the parsed and validated EPUB package.
func (r *Reader) Package() Package { return clonePackage(r.pkg) }

// Manifest returns a defensive copy of the manifest items in source order.
func (r *Reader) Manifest() []ManifestItem { return cloneManifest(r.pkg.Manifest) }

// Spine returns a defensive copy of the spine metadata and ordered items.
func (r *Reader) Spine() Spine { return cloneSpine(r.pkg.Spine) }

// ManifestItemByID returns a defensive copy of the manifest item with id.
func (r *Reader) ManifestItemByID(id string) (ManifestItem, bool) {
	i, ok := r.manifestByID[id]
	if !ok {
		return ManifestItem{}, false
	}
	item := r.pkg.Manifest[i]
	item.Properties = append([]string(nil), item.Properties...)
	return item, true
}

// Resolve maps a base archive path and a relative URI reference to an
// unambiguous non-directory archive member.
func (r *Reader) Resolve(basePath, ref string) (ResolvedResource, error) {
	return r.index.resolve(basePath, ref)
}

// OpenSpine streams the uncompressed bytes of the i-th spine item.
func (r *Reader) OpenSpine(index int) (io.ReadCloser, error) {
	if index < 0 || index >= len(r.pkg.Spine.Items) {
		return nil, container.ErrEntryNotFound
	}
	return r.Open(r.pkg.Spine.Items[index].EntryIndex)
}

// OpenResource resolves ref relative to basePath and streams the target member.
func (r *Reader) OpenResource(basePath, ref string) (ResolvedResource, io.ReadCloser, error) {
	res, err := r.Resolve(basePath, ref)
	if err != nil {
		return ResolvedResource{}, nil, err
	}
	rc, err := r.Open(res.EntryIndex)
	if err != nil {
		return ResolvedResource{}, nil, err
	}
	return res, rc, nil
}
