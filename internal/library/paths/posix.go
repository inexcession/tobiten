// Package paths implements raw-byte POSIX path joining and file access helpers (ADR-0003 §5).
package paths

import (
	"bytes"
	"errors"
	"os"
	"syscall"

	"github.com/inexcession/tobiten/internal/domain"
)

// ErrInvalidRawPath is returned when a raw byte path is empty or contains a NUL byte.
var ErrInvalidRawPath = errors.New("raw path must be non-empty and NUL-free")

// JoinDirEntry joins an absolute directory byte path and a raw directory entry
// name using the POSIX separator without validating name as a root-relative
// path. It is intended for directory-walk and watch traversal over OS entries.
func JoinDirEntry(absDir, name []byte) []byte {
	dir := absDir
	for len(dir) > 1 && dir[len(dir)-1] == '/' {
		dir = dir[:len(dir)-1]
	}
	if len(dir) == 0 || (len(dir) == 1 && dir[0] == '/') {
		joined := make([]byte, 0, 1+len(name))
		joined = append(joined, '/')
		joined = append(joined, name...)
		return joined
	}
	joined := make([]byte, 0, len(dir)+1+len(name))
	joined = append(joined, dir...)
	joined = append(joined, '/')
	joined = append(joined, name...)
	return joined
}

// JoinRootRelative joins an absolute root byte path and a validated root-relative
// byte path using the POSIX separator without UTF-8 conversion, Unicode normalization,
// or lexical cleaning of valid filename bytes (ADR-0003 §5).
func JoinRootRelative(rootBytes, relBytes []byte) ([]byte, error) {
	if err := domain.ValidateRootPathBytes(rootBytes); err != nil {
		return nil, err
	}
	if err := domain.ValidateRelativePathBytes(relBytes); err != nil {
		return nil, err
	}
	return JoinDirEntry(rootBytes, relBytes), nil
}

// OpenRaw opens a file by its exact raw POSIX path bytes without UTF-8 validation
// or Unicode normalization, using O_NONBLOCK so FIFOs and other special files never
// block the opener.
func OpenRaw(rawPath []byte) (*os.File, error) {
	if len(rawPath) == 0 || bytes.IndexByte(rawPath, 0) >= 0 {
		return nil, ErrInvalidRawPath
	}
	return os.OpenFile(string(rawPath), os.O_RDONLY|syscall.O_NONBLOCK, 0)
}
