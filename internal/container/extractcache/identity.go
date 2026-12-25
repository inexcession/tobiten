// Package extractcache provides a bounded, crash-safe, shared disk extraction
// cache for sequential/solid archives (ADR-0004, ADR-0015, ADR-0017).
package extractcache

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/zeebo/xxh3"
)

const (
	// RevisionKeyVersion versions the canonical extraction revision key framing.
	RevisionKeyVersion uint8 = 1

	revisionDomainPrefix = "tobiten:extract_rev:v1\x00"

	// KeyHexLen is the fixed hex length of an opaque extraction cache Key (SHA-256).
	KeyHexLen = sha256.Size * 2

	// SourceDigestBytes is the byte length of a full-source XXH3-128 digest.
	SourceDigestBytes = 16

	// BytesPerMiB converts MiB configuration budgets to bytes.
	BytesPerMiB int64 = 1024 * 1024

	hashChunkSize = 128 * 1024
	maxFormatLen  = 64
)

// Sentinel errors exposed by extractcache for callers and T1.8 error mapping.
var (
	// ErrInvalidRoot means the cache root directory is missing, unsafe, a symlink, or not a directory.
	ErrInvalidRoot = errors.New("extractcache: invalid cache root")
	// ErrInvalidRevision means a revision, format, size, digest, or key is invalid.
	ErrInvalidRevision = errors.New("extractcache: invalid source revision")
	// ErrInvalidMemberIndex means a member index is out of range or refers to a directory.
	ErrInvalidMemberIndex = errors.New("extractcache: invalid member index")
	// ErrCacheMiss means no valid complete generation exists on disk for the requested key.
	ErrCacheMiss = errors.New("extractcache: cache miss")
	// ErrStaleSource means the archive source changed before serving a hit or publishing.
	ErrStaleSource = errors.New("extractcache: source changed")
	// ErrExtractionLimit means cache admission is disabled (budget 0), a generation exceeds
	// the configured byte budget, or a budget calculation overflows.
	ErrExtractionLimit = errors.New("extractcache: extraction limit exceeded")
	// ErrCapacity means eviction could not free enough disk space due to pinned readers
	// or active reservations. Callers may retry later.
	ErrCapacity = errors.New("extractcache: cache capacity unavailable")
	// ErrQueueFull means the pending extraction job queue is saturated.
	ErrQueueFull = errors.New("extractcache: extraction queue is full")
	// ErrWaitTimeout means a caller's wait expired while shared extraction continues.
	ErrWaitTimeout = errors.New("extractcache: extraction wait timed out")
	// ErrShutdown means the extraction pool has been stopped or is shutting down.
	ErrShutdown = errors.New("extractcache: extraction pool closed")
	// ErrNotRunning means the extraction pool has not been started.
	ErrNotRunning = errors.New("extractcache: extraction pool is not running")
	// ErrAlreadyRunning means Start was called on a running extraction pool.
	ErrAlreadyRunning = errors.New("extractcache: extraction pool is already running")
	// ErrInvalidConfig means a pool, budget, or service option is invalid.
	ErrInvalidConfig = errors.New("extractcache: invalid configuration")
	// ErrLeaseClosed means an operation was attempted on a closed generation lease.
	ErrLeaseClosed = errors.New("extractcache: lease closed")
)

// WaitTimeoutError reports that a caller wait expired while shared background
// extraction continues inside the bounded pool.
type WaitTimeoutError struct {
	Key     Key
	Timeout time.Duration
}

// Error implements error.
func (e *WaitTimeoutError) Error() string {
	return fmt.Sprintf("%s after %s", ErrWaitTimeout, e.Timeout)
}

// Unwrap returns ErrWaitTimeout for errors.Is matching.
func (e *WaitTimeoutError) Unwrap() error {
	return ErrWaitTimeout
}

// IsTimeout reports that this error represents a caller wait timeout.
func (e *WaitTimeoutError) IsTimeout() bool {
	return true
}

// LimitError reports a cache budget refusal: disabled budget (0), oversized
// archive/generation, or MiB-to-byte overflow. It matches both
// extractcache.ErrExtractionLimit and container.ErrExtractionLimit.
type LimitError struct {
	Reason   string
	Limit    int64
	Required int64
	Err      error
}

// Error implements error.
func (e *LimitError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s (%s: required=%d, limit=%d): %v", ErrExtractionLimit, e.Reason, e.Required, e.Limit, e.Err)
	}
	return fmt.Sprintf("%s (%s: required=%d, limit=%d)", ErrExtractionLimit, e.Reason, e.Required, e.Limit)
}

// Unwrap exposes ErrExtractionLimit, container.ErrExtractionLimit, and any cause.
func (e *LimitError) Unwrap() []error {
	if e.Err != nil {
		return []error{ErrExtractionLimit, container.ErrExtractionLimit, e.Err}
	}
	return []error{ErrExtractionLimit, container.ErrExtractionLimit}
}

// SourceDigest holds a full-source XXH3-128 digest (16 bytes, big-endian).
type SourceDigest [SourceDigestBytes]byte

// String returns the canonical 32-character lowercase hexadecimal encoding.
func (d SourceDigest) String() string {
	return hex.EncodeToString(d[:])
}

// MarshalJSON encodes d as a lowercase hexadecimal string.
func (d SourceDigest) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.String())
}

// UnmarshalJSON decodes d from a 32-character lowercase hexadecimal string.
func (d *SourceDigest) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed, err := ParseSourceDigest(raw)
	if err != nil {
		return err
	}
	*d = parsed
	return nil
}

// ParseSourceDigest parses a 32-character lowercase hexadecimal XXH3-128 digest.
func ParseSourceDigest(raw string) (SourceDigest, error) {
	var out SourceDigest
	if len(raw) != SourceDigestBytes*2 {
		return out, fmt.Errorf("%w: digest length %d, want %d", ErrInvalidRevision, len(raw), SourceDigestBytes*2)
	}
	if !isLowerHex(raw) {
		return out, fmt.Errorf("%w: digest must be lowercase hexadecimal", ErrInvalidRevision)
	}
	n, err := hex.Decode(out[:], []byte(raw))
	if err != nil || n != SourceDigestBytes {
		return out, fmt.Errorf("%w: invalid hex digest", ErrInvalidRevision)
	}
	return out, nil
}

// Key is the fixed-width opaque lowercase hexadecimal identifier derived from a
// canonical Revision. No archive member names or format labels appear in Key.
type Key string

// ParseKey validates a 64-character lowercase hexadecimal cache key.
func ParseKey(raw string) (Key, error) {
	if len(raw) != KeyHexLen || !isLowerHex(raw) {
		return "", fmt.Errorf("%w: invalid opaque cache key", ErrInvalidRevision)
	}
	return Key(raw), nil
}

// Validate checks that k is a well-formed fixed opaque hex cache key.
func (k Key) Validate() error {
	_, err := ParseKey(string(k))
	return err
}

// Shards returns the two-level hex directory shard prefixes for k.
func (k Key) Shards() (string, string) {
	return string(k[0:2]), string(k[2:4])
}

// Revision uniquely identifies an archive source snapshot by format, exact
// source byte size, and full-source XXH3-128 digest.
type Revision struct {
	Version uint8        `json:"version"`
	Format  string       `json:"format"`
	Size    int64        `json:"size"`
	Digest  SourceDigest `json:"digest"`
}

// Normalize validates r and returns a copy with a normalized format name.
func (r Revision) Normalize() (Revision, error) {
	if r.Version != RevisionKeyVersion {
		return Revision{}, fmt.Errorf("%w: unsupported version %d", ErrInvalidRevision, r.Version)
	}
	format := strings.ToLower(strings.TrimSpace(r.Format))
	if !isValidFormatName(format) {
		return Revision{}, fmt.Errorf("%w: invalid format %q", ErrInvalidRevision, r.Format)
	}
	if r.Size < 0 {
		return Revision{}, fmt.Errorf("%w: negative source size %d", ErrInvalidRevision, r.Size)
	}
	r.Format = format
	return r, nil
}

// Key computes the versioned, unambiguous, opaque SHA-256 hex key for r.
// Framing: prefix || version(1B) || uint32BE(len(format)) || format || uint64BE(size) || digest(16B).
func (r Revision) Key() (Key, error) {
	norm, err := r.Normalize()
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, _ = h.Write([]byte(revisionDomainPrefix))
	var ver [1]byte
	ver[0] = norm.Version
	_, _ = h.Write(ver[:])
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(norm.Format)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(norm.Format))
	var sizeBuf [8]byte
	binary.BigEndian.PutUint64(sizeBuf[:], uint64(norm.Size))
	_, _ = h.Write(sizeBuf[:])
	_, _ = h.Write(norm.Digest[:])
	return Key(hex.EncodeToString(h.Sum(nil))), nil
}

// ComputeRevision streams size bytes from ra in bounded chunks to compute a
// full-source XXH3-128 digest and return the canonical Revision.
func ComputeRevision(ctx context.Context, format string, ra io.ReaderAt, size int64) (Revision, error) {
	if ctx == nil {
		return Revision{}, errors.New("extractcache: nil context")
	}
	if err := ctx.Err(); err != nil {
		return Revision{}, err
	}
	if ra == nil {
		return Revision{}, fmt.Errorf("%w: nil source reader", ErrInvalidRevision)
	}
	normFmt := strings.ToLower(strings.TrimSpace(format))
	if !isValidFormatName(normFmt) {
		return Revision{}, fmt.Errorf("%w: invalid format %q", ErrInvalidRevision, format)
	}
	if size < 0 {
		return Revision{}, fmt.Errorf("%w: negative source size %d", ErrInvalidRevision, size)
	}

	h := xxh3.New()
	if size > 0 {
		bufSize := min(size, hashChunkSize)
		buf := make([]byte, bufSize)
		var off int64
		for off < size {
			if err := ctx.Err(); err != nil {
				return Revision{}, err
			}
			chunkLen := min(size-off, int64(len(buf)))
			if err := container.ReadFullAt(ra, buf[:chunkLen], off); err != nil {
				return Revision{}, fmt.Errorf("extractcache: read source at offset %d: %w", off, err)
			}
			_, _ = h.Write(buf[:chunkLen])
			off += chunkLen
		}
	}
	if err := ctx.Err(); err != nil {
		return Revision{}, err
	}
	sum := h.Sum128().Bytes()
	return Revision{
		Version: RevisionKeyVersion,
		Format:  normFmt,
		Size:    size,
		Digest:  SourceDigest(sum),
	}, nil
}

// SourceHandle is the read-only random-access handle owned and closed by a cold job.
type SourceHandle interface {
	io.ReaderAt
	io.Closer
}

// SourceOpener opens an independent source handle for a single cold extraction job.
// The returned handle is owned and closed by the job.
type SourceOpener func(ctx context.Context) (SourceHandle, int64, error)

// SourceValidator verifies that the underlying source still matches rev before
// returning a warm cache hit or publishing a staged cold generation.
// When called for a cold job, handle is the job's opened source handle; for a
// warm hit check, handle is nil. Implementations must not retain handle.
type SourceValidator func(ctx context.Context, rev Revision, handle SourceHandle, size int64) error

// StatFileInfo extracts os.FileInfo when handle exposes Stat().
func StatFileInfo(handle SourceHandle) (os.FileInfo, bool) {
	if handle == nil {
		return nil, false
	}
	st, ok := handle.(interface{ Stat() (os.FileInfo, error) })
	if !ok {
		return nil, false
	}
	info, err := st.Stat()
	if err != nil {
		return nil, false
	}
	return info, true
}

// ValidateSourceIdentity verifies that handle still matches rev and, when
// provided, initial file identity/stat metadata. Any mismatch returns an error
// matching ErrStaleSource.
func ValidateSourceIdentity(
	ctx context.Context,
	rev Revision,
	handle SourceHandle,
	size int64,
	initial os.FileInfo,
) error {
	if ctx == nil {
		return errors.New("extractcache: nil context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	norm, err := rev.Normalize()
	if err != nil {
		return err
	}
	if handle == nil {
		return fmt.Errorf("%w: nil source handle", ErrStaleSource)
	}
	if size != norm.Size {
		return fmt.Errorf("%w: source size changed (%d != %d)", ErrStaleSource, size, norm.Size)
	}
	if err := checkStatMatch(norm, initial, initial); err != nil {
		return err
	}
	if st, ok := handle.(interface{ Stat() (os.FileInfo, error) }); ok {
		before, err := st.Stat()
		if err != nil {
			return fmt.Errorf("%w: stat source before verify: %v", ErrStaleSource, err)
		}
		if err := checkStatMatch(norm, initial, before); err != nil {
			return err
		}
		if initial == nil {
			initial = before
		}
	}

	got, err := ComputeRevision(ctx, norm.Format, handle, size)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return fmt.Errorf("%w: recompute revision: %v", ErrStaleSource, err)
	}
	if got != norm {
		return fmt.Errorf("%w: source digest changed", ErrStaleSource)
	}

	if st, ok := handle.(interface{ Stat() (os.FileInfo, error) }); ok {
		after, err := st.Stat()
		if err != nil {
			return fmt.Errorf("%w: stat source after verify: %v", ErrStaleSource, err)
		}
		if err := checkStatMatch(norm, initial, after); err != nil {
			return err
		}
	}
	return nil
}

func checkStatMatch(rev Revision, expected, current os.FileInfo) error {
	if current == nil {
		return nil
	}
	if !current.Mode().IsRegular() {
		return fmt.Errorf("%w: source is not a regular file", ErrStaleSource)
	}
	if current.Size() != rev.Size {
		return fmt.Errorf("%w: stat size changed (%d != %d)", ErrStaleSource, current.Size(), rev.Size)
	}
	if expected == nil {
		return nil
	}
	if !os.SameFile(expected, current) {
		return fmt.Errorf("%w: source file identity changed", ErrStaleSource)
	}
	if current.Mode() != expected.Mode() {
		return fmt.Errorf("%w: source mode changed", ErrStaleSource)
	}
	if !current.ModTime().Equal(expected.ModTime()) {
		return fmt.Errorf("%w: source modtime changed", ErrStaleSource)
	}
	return nil
}

// ValidateSourceFile validates an open *os.File against rev and optional expected os.FileInfo.
func ValidateSourceFile(ctx context.Context, f *os.File, rev Revision, expected os.FileInfo) error {
	if f == nil {
		return fmt.Errorf("%w: nil source file", ErrStaleSource)
	}
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("%w: stat source file: %v", ErrStaleSource, err)
	}
	return ValidateSourceIdentity(ctx, rev, f, info.Size(), expected)
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func isHexByte(s string) bool {
	return len(s) == 2 && isLowerHex(s)
}

func isValidFormatName(s string) bool {
	if s == "" || len(s) > maxFormatLen {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isAlpha := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if !isAlpha && !isDigit && c != '_' && c != '-' {
			return false
		}
	}
	return true
}
