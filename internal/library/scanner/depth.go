package scanner

import (
	"bytes"
	"errors"
)

// ErrDirectoryDepthLimit indicates that a directory lies beyond the scanner's
// supported traversal depth relative to its configured root.
var ErrDirectoryDepthLimit = errors.New("scanner: directory traversal depth limit exceeded")

const maxDirectoryDepth = 128

// directoryDepth counts directory edges in a raw root-relative path. The root
// itself is represented by an empty path. Callers pass directory paths only.
func directoryDepth(rel []byte) int {
	if len(rel) == 0 {
		return 0
	}
	return 1 + bytes.Count(rel, []byte{'/'})
}
