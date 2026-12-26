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
	"hash/crc32"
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
	zipDataDescSign    = uint32(0x08074b50)
	zipCDHeaderSign    = uint32(0x02014b50)
	zipCDHeaderLen     = 46
	zipEOCDSign        = uint32(0x06054b50)
	zipEOCDLen         = 22
	zip64EndSign       = uint32(0x06064b50)
	zip64EndLen        = 56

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

var epubMimetypeCRC = crc32.ChecksumIEEE([]byte(epubMimetype))

type zipReaderConstructor func(io.ReaderAt, int64) (*zip.Reader, error)

// Sniff reports whether header begins with a local ZIP file header for an
// unencrypted, stored "mimetype" entry with exact payload "application/epub+zip"
// contained within container.SniffLen bytes. A data descriptor (flag 0x8) is
// accepted only when a matching classic or ZIP64 descriptor (with or without
// PK\x07\x08 signature) carrying the exact CRC and length immediately follows.
func Sniff(header []byte) bool {
	if len(header) > container.SniffLen {
		header = header[:container.SniffLen]
	}
	if len(header) < zipLocalHeaderLen || !bytes.HasPrefix(header, []byte(zipLocalHeaderSign)) {
		return false
	}
	flags := binary.LittleEndian.Uint16(header[6:8])
	if flags&zipFlagEncrypted != 0 {
		return false
	}
	method := binary.LittleEndian.Uint16(header[8:10])
	if method != zip.Store {
		return false
	}
	lfhCRC := binary.LittleEndian.Uint32(header[14:18])
	compSize := binary.LittleEndian.Uint32(header[18:22])
	uncompSize := binary.LittleEndian.Uint32(header[22:26])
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
	if string(header[zipLocalHeaderLen:nameEnd]) != epubMimetypeName ||
		string(header[dataStart:dataEnd]) != epubMimetype {
		return false
	}
	const mlen = uint32(len(epubMimetype))
	if flags&zipFlagDataDesc == 0 {
		return compSize == mlen && uncompSize == mlen
	}
	if lfhCRC != 0 && lfhCRC != epubMimetypeCRC {
		return false
	}
	if (compSize != 0 || uncompSize != 0) && (compSize != mlen || uncompSize != mlen) {
		return false
	}
	return hasValidMimetypeDescriptor(header[dataEnd:])
}

func hasValidMimetypeDescriptor(tail []byte) bool {
	const mlen = uint64(len(epubMimetype))
	if len(tail) >= 4 && binary.LittleEndian.Uint32(tail[:4]) == zipDataDescSign {
		tail = tail[4:]
	}
	if len(tail) >= 12 {
		crc := binary.LittleEndian.Uint32(tail[0:4])
		c32 := uint64(binary.LittleEndian.Uint32(tail[4:8]))
		u32 := uint64(binary.LittleEndian.Uint32(tail[8:12]))
		if crc == epubMimetypeCRC && c32 == mlen && u32 == mlen {
			return true
		}
	}
	if len(tail) >= 20 {
		crc := binary.LittleEndian.Uint32(tail[0:4])
		c64 := binary.LittleEndian.Uint64(tail[4:12])
		u64 := binary.LittleEndian.Uint64(tail[12:20])
		if crc == epubMimetypeCRC && c64 == mlen && u64 == mlen {
			return true
		}
	}
	return false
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
	return newReaderWithZipConstructor(ra, size, limits, zip.NewReader)
}

func newReaderWithZipConstructor(ra io.ReaderAt, size int64, limits Limits, ctor zipReaderConstructor) (*Reader, error) {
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
	zr, entries, diag, err := openBoundedZip(sra, size, limits, ctor)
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
	if idx.hasFile(encryptionXMLPath) {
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

func openBoundedZip(sra sourceReader, size int64, limits Limits, ctor zipReaderConstructor) (*zip.Reader, []container.Entry, container.Diagnostics, error) {
	dir, err := cbz.LocateDirectory(sra, size)
	if err != nil {
		if src := unwrapSourceErr(err); src != nil {
			return nil, nil, container.Diagnostics{}, src
		}
		return nil, nil, container.Diagnostics{}, err
	}
	if err := preflightZipDirectory(sra, dir, limits); err != nil {
		return nil, nil, container.Diagnostics{}, err
	}
	zr, err := ctor(sra, size)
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

// preflightZipDirectory verifies declared entry counts (classic and ZIP64),
// directory byte size, and actual central directory record bounds before
// archive/zip allocates its file table.
func preflightZipDirectory(sra sourceReader, dir cbz.Directory, limits Limits) error {
	if dir.Size < 0 || dir.Offset < 0 || dir.EndOffset < dir.Offset || dir.EndOffset-dir.Offset != dir.Size {
		return fmt.Errorf("%w: invalid central directory range", ErrInvalidContainer)
	}
	if dir.Size > limits.MaxCentralDirBytes {
		return fmt.Errorf("%w: central directory size %d exceeds limit %d", ErrLimitExceeded, dir.Size, limits.MaxCentralDirBytes)
	}
	declared, err := readDeclaredEntryCount(sra, dir)
	if err != nil {
		return err
	}
	if declared > uint64(limits.MaxEntries) {
		return fmt.Errorf("%w: declared entry count %d exceeds limit %d", ErrLimitExceeded, declared, limits.MaxEntries)
	}
	if uint64(dir.Size)/zipCDHeaderLen < declared {
		return fmt.Errorf("%w: declared entry count %d exceeds central directory size %d", ErrInvalidContainer, declared, dir.Size)
	}
	return walkCentralDirectory(sra, dir, declared, limits)
}

func readDeclaredEntryCount(sra sourceReader, dir cbz.Directory) (uint64, error) {
	if dir.Zip64 {
		var rec [zip64EndLen]byte
		if err := container.ReadFullAt(sra, rec[:], dir.EndOffset); err != nil {
			if src := unwrapSourceErr(err); src != nil {
				return 0, src
			}
			return 0, fmt.Errorf("%w: read zip64 end record: %v", ErrInvalidContainer, err)
		}
		if binary.LittleEndian.Uint32(rec[0:4]) != zip64EndSign {
			return 0, fmt.Errorf("%w: bad zip64 end record signature", ErrInvalidContainer)
		}
		diskNum := binary.LittleEndian.Uint32(rec[16:20])
		cdDisk := binary.LittleEndian.Uint32(rec[20:24])
		diskEntries := binary.LittleEndian.Uint64(rec[24:32])
		totalEntries := binary.LittleEndian.Uint64(rec[32:40])
		if diskNum != 0 || cdDisk != 0 || diskEntries != totalEntries {
			return 0, fmt.Errorf("%w: inconsistent zip64 central directory counts", ErrInvalidContainer)
		}
		return totalEntries, nil
	}
	var eocd [zipEOCDLen]byte
	if err := container.ReadFullAt(sra, eocd[:], dir.EndOffset); err != nil {
		if src := unwrapSourceErr(err); src != nil {
			return 0, src
		}
		return 0, fmt.Errorf("%w: read zip end record: %v", ErrInvalidContainer, err)
	}
	if binary.LittleEndian.Uint32(eocd[0:4]) != zipEOCDSign {
		return 0, fmt.Errorf("%w: bad zip end record signature", ErrInvalidContainer)
	}
	diskNum := binary.LittleEndian.Uint16(eocd[4:6])
	cdDisk := binary.LittleEndian.Uint16(eocd[6:8])
	diskEntries := uint64(binary.LittleEndian.Uint16(eocd[8:10]))
	totalEntries := uint64(binary.LittleEndian.Uint16(eocd[10:12]))
	if diskNum != 0 || cdDisk != 0 || diskEntries != totalEntries {
		return 0, fmt.Errorf("%w: inconsistent central directory counts", ErrInvalidContainer)
	}
	return totalEntries, nil
}

func walkCentralDirectory(sra sourceReader, dir cbz.Directory, declared uint64, limits Limits) error {
	var hdr [zipCDHeaderLen]byte
	pos := dir.Offset
	var count uint64
	for pos < dir.EndOffset {
		if dir.EndOffset-pos < zipCDHeaderLen {
			return fmt.Errorf("%w: truncated central directory header", ErrInvalidContainer)
		}
		if err := container.ReadFullAt(sra, hdr[:], pos); err != nil {
			if src := unwrapSourceErr(err); src != nil {
				return src
			}
			return fmt.Errorf("%w: read central directory header: %v", ErrInvalidContainer, err)
		}
		if binary.LittleEndian.Uint32(hdr[0:4]) != zipCDHeaderSign {
			return fmt.Errorf("%w: bad central directory header signature", ErrInvalidContainer)
		}
		count++
		if count > uint64(limits.MaxEntries) {
			return fmt.Errorf("%w: central directory entry count exceeds limit %d", ErrLimitExceeded, limits.MaxEntries)
		}
		nameLen := int64(binary.LittleEndian.Uint16(hdr[28:30]))
		extraLen := int64(binary.LittleEndian.Uint16(hdr[30:32]))
		commentLen := int64(binary.LittleEndian.Uint16(hdr[32:34]))
		recLen := int64(zipCDHeaderLen) + nameLen + extraLen + commentLen
		if recLen > dir.EndOffset-pos {
			return fmt.Errorf("%w: central directory record exceeds directory bounds", ErrInvalidContainer)
		}
		if nameLen > int64(limits.MaxPathBytes) {
			return fmt.Errorf("%w: central directory entry name length %d exceeds limit %d", ErrLimitExceeded, nameLen, limits.MaxPathBytes)
		}
		if flags := binary.LittleEndian.Uint16(hdr[8:10]); flags&zipFlagEncrypted != 0 {
			return fmt.Errorf("%w: encrypted central directory entry", ErrUnsupportedEncryption)
		}
		if lfhOff := binary.LittleEndian.Uint32(hdr[42:46]); lfhOff != 0xffffffff && int64(lfhOff) >= dir.Offset {
			return fmt.Errorf("%w: central directory local header offset %d out of range", ErrInvalidContainer, lfhOff)
		}
		pos += recLen
	}
	if count != declared {
		return fmt.Errorf("%w: central directory record count %d does not match declared %d", ErrInvalidContainer, count, declared)
	}
	return nil
}

func validateMimetype(zr *zip.Reader, idx *memberIndex, remaining int64) (int64, error) {
	if len(zr.File) == 0 {
		return 0, fmt.Errorf("%w: empty archive", ErrInvalidContainer)
	}
	first := zr.File[0]
	const mlen = uint64(len(epubMimetype))
	if first.Name != epubMimetypeName || first.Method != zip.Store || first.Flags&zipFlagEncrypted != 0 {
		return 0, fmt.Errorf("%w: first entry must be unencrypted stored %q", ErrInvalidContainer, epubMimetypeName)
	}
	if first.CompressedSize64 != mlen || first.UncompressedSize64 != mlen || first.CRC32 != epubMimetypeCRC {
		return 0, fmt.Errorf("%w: invalid central directory metadata for %q", ErrInvalidContainer, epubMimetypeName)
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
