package epub

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/container"
)

// ResolvedResource identifies an unambiguous archive member targeted by a
// package-relative URI reference.
type ResolvedResource struct {
	// EntryIndex is the archive entry index for Reader.Open.
	EntryIndex int
	// Path is the canonical archive-relative UTF-8 path (without fragment).
	Path string
	// Fragment is the raw URI fragment following '#' if present.
	Fragment string
	// Size is the member's declared uncompressed size in bytes.
	Size int64
}

type indexedMember struct {
	index int
	size  int64
}

// memberIndex maps canonical archive-relative paths to unique non-directory
// entry indices and records duplicate or colliding paths as ambiguous.
type memberIndex struct {
	entries   map[string]indexedMember
	ambiguous map[string]bool
	maxPath   int
	maxDepth  int
}

func buildMemberIndex(entries []container.Entry, maxPathBytes, maxDepth int) (*memberIndex, error) {
	idx := &memberIndex{
		entries:   make(map[string]indexedMember, len(entries)),
		ambiguous: make(map[string]bool),
		maxPath:   maxPathBytes,
		maxDepth:  maxDepth,
	}
	seenRaw := make(map[string]int, len(entries))
	for _, e := range entries {
		if len(e.NameBytes) > maxPathBytes {
			return nil, fmt.Errorf("%w: entry %d path length %d exceeds limit %d", ErrLimitExceeded, e.Index, len(e.NameBytes), maxPathBytes)
		}
		raw := string(e.NameBytes)
		if !utf8.ValidString(raw) {
			continue
		}
		seenRaw[raw]++
		if seenRaw[raw] > 1 {
			idx.ambiguous[raw] = true
			delete(idx.entries, raw)
			if clean, ok := cleanMemberPath(raw); ok {
				idx.ambiguous[clean] = true
				delete(idx.entries, clean)
			}
			continue
		}
		if e.IsDir {
			if depth := pathEdgeDepth(strings.TrimSuffix(raw, "/")); depth > maxDepth {
				return nil, fmt.Errorf("%w: directory %q depth %d exceeds limit %d", ErrLimitExceeded, e.Name, depth, maxDepth)
			}
			continue
		}
		clean, ok := cleanMemberPath(raw)
		if !ok {
			// Malformed member names cannot be resolved safely and mark raw ambiguous.
			idx.ambiguous[raw] = true
			continue
		}
		if depth := pathEdgeDepth(clean); depth > maxDepth {
			return nil, fmt.Errorf("%w: entry %q depth %d exceeds limit %d", ErrLimitExceeded, e.Name, depth, maxDepth)
		}
		if clean != raw {
			// Uncleaned member names (such as "a/./b" or "a/x/../b") must not
			// alias or shadow canonical targets.
			idx.ambiguous[raw] = true
			idx.ambiguous[clean] = true
			delete(idx.entries, clean)
			continue
		}
		if idx.ambiguous[raw] {
			continue
		}
		idx.entries[raw] = indexedMember{index: e.Index, size: e.Size}
	}
	return idx, nil
}

// hasFile reports whether a container-relative file path exists and whether it
// is ambiguous due to duplicate or colliding archive members.
func (idx *memberIndex) hasFile(path string) (exists bool, ambiguous bool) {
	if idx.ambiguous[path] {
		return true, true
	}
	_, ok := idx.entries[path]
	return ok, false
}

// lookupContainerPath resolves a raw container-relative file path (such as
// META-INF/container.xml or a <rootfile full-path="..."> value) without URI
// percent-decoding or fragment parsing.
func (idx *memberIndex) lookupContainerPath(path string) (ResolvedResource, error) {
	if err := validateContainerPath(path, idx.maxPath, idx.maxDepth); err != nil {
		return ResolvedResource{}, err
	}
	return idx.lookupExact(path, "")
}

// resolve maps a base archive path and a relative URI reference to an
// unambiguous non-directory archive member.
func (idx *memberIndex) resolve(basePath, ref string) (ResolvedResource, error) {
	target, fragment, err := resolveReference(basePath, ref, idx.maxPath, idx.maxDepth)
	if err != nil {
		return ResolvedResource{}, err
	}
	return idx.lookupExact(target, fragment)
}

func (idx *memberIndex) lookupExact(path, fragment string) (ResolvedResource, error) {
	if idx.ambiguous[path] {
		return ResolvedResource{}, fmt.Errorf("%w: %q", ErrAmbiguousResource, path)
	}
	m, ok := idx.entries[path]
	if !ok {
		return ResolvedResource{}, fmt.Errorf("%w: %q", ErrResourceNotFound, path)
	}
	return ResolvedResource{
		EntryIndex: m.index,
		Path:       path,
		Fragment:   fragment,
		Size:       m.size,
	}, nil
}

func validateContainerPath(path string, maxPathBytes, maxDepth int) error {
	if path == "" {
		return fmt.Errorf("%w: empty container path", ErrInvalidResource)
	}
	if len(path) > maxPathBytes {
		return fmt.Errorf("%w: path length %d exceeds limit %d", ErrLimitExceeded, len(path), maxPathBytes)
	}
	if !utf8.ValidString(path) {
		return fmt.Errorf("%w: invalid UTF-8 container path", ErrInvalidResource)
	}
	if hasControlByte(path) || strings.ContainsAny(path, "\\?#") {
		return fmt.Errorf("%w: illegal character in container path %q", ErrInvalidResource, path)
	}
	if strings.HasPrefix(path, "/") || strings.HasSuffix(path, "/") {
		return fmt.Errorf("%w: container path must be relative file path %q", ErrInvalidResource, path)
	}
	segs := strings.Split(path, "/")
	if len(segs)-1 > maxDepth {
		return fmt.Errorf("%w: container path %q depth %d exceeds limit %d", ErrLimitExceeded, path, len(segs)-1, maxDepth)
	}
	for _, seg := range segs {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: invalid segment in container path %q", ErrInvalidResource, path)
		}
	}
	return nil
}

// resolveReference resolves a relative URI reference against a clean
// archive-relative base file path. Parent steps ("..") are permitted only
// within the archive root. External schemes, absolute paths, queries,
// backslashes, control bytes, invalid escapes, encoded separators, and encoded
// dot-segment traversals are rejected.
func resolveReference(basePath, ref string, maxPathBytes, maxDepth int) (string, string, error) {
	if err := validateContainerPath(basePath, maxPathBytes, maxDepth); err != nil {
		return "", "", fmt.Errorf("base path: %w", err)
	}
	if ref == "" || strings.TrimSpace(ref) == "" {
		return "", "", fmt.Errorf("%w: empty resource reference", ErrInvalidResource)
	}
	if len(ref) > maxPathBytes {
		return "", "", fmt.Errorf("%w: reference length %d exceeds limit %d", ErrLimitExceeded, len(ref), maxPathBytes)
	}
	if !utf8.ValidString(ref) {
		return "", "", fmt.Errorf("%w: invalid UTF-8 reference", ErrInvalidResource)
	}
	if hasControlByte(ref) {
		return "", "", fmt.Errorf("%w: control character in reference", ErrInvalidResource)
	}

	pathPart, fragment, hasFragment := strings.Cut(ref, "#")
	if strings.ContainsRune(pathPart, '?') {
		return "", "", fmt.Errorf("%w: query strings are not allowed in %q", ErrInvalidResource, ref)
	}
	if pathPart == "" && hasFragment {
		return basePath, fragment, nil
	}
	if strings.HasPrefix(pathPart, "/") || strings.ContainsRune(pathPart, '\\') {
		return "", "", fmt.Errorf("%w: absolute or backslash path %q", ErrInvalidResource, ref)
	}

	rawSegs := strings.Split(pathPart, "/")
	// RFC 3986 §4.2: a colon in the first segment of a relative path denotes a scheme.
	if strings.ContainsRune(rawSegs[0], ':') {
		return "", "", fmt.Errorf("%w: external URI scheme not allowed in %q", ErrInvalidResource, ref)
	}

	stack, err := resolveSegments(baseDirSegments(basePath), rawSegs, ref)
	if err != nil {
		return "", "", err
	}
	if len(stack) == 0 {
		return "", "", fmt.Errorf("%w: resolved path is empty for %q", ErrInvalidResource, ref)
	}
	if len(stack)-1 > maxDepth {
		return "", "", fmt.Errorf("%w: resolved path depth %d exceeds limit %d", ErrLimitExceeded, len(stack)-1, maxDepth)
	}
	resolved := strings.Join(stack, "/")
	if len(resolved) > maxPathBytes {
		return "", "", fmt.Errorf("%w: resolved path length %d exceeds limit %d", ErrLimitExceeded, len(resolved), maxPathBytes)
	}
	return resolved, fragment, nil
}

func resolveSegments(stack, rawSegs []string, ref string) ([]string, error) {
	last := len(rawSegs) - 1
	for i, rawSeg := range rawSegs {
		if rawSeg == "" {
			return nil, fmt.Errorf("%w: empty path segment in %q", ErrInvalidResource, ref)
		}
		if rawSeg == "." {
			if i == last {
				return nil, fmt.Errorf("%w: trailing dot segment in %q", ErrInvalidResource, ref)
			}
			continue
		}
		if rawSeg == ".." {
			if len(stack) == 0 {
				return nil, fmt.Errorf("%w: path escapes archive root in %q", ErrInvalidResource, ref)
			}
			if i == last {
				return nil, fmt.Errorf("%w: trailing parent segment in %q", ErrInvalidResource, ref)
			}
			stack = stack[:len(stack)-1]
			continue
		}
		decoded, err := decodeSegment(rawSeg)
		if err != nil {
			return nil, err
		}
		if decoded == "." || decoded == ".." {
			return nil, fmt.Errorf("%w: encoded traversal segment in %q", ErrInvalidResource, ref)
		}
		stack = append(stack, decoded)
	}
	return stack, nil
}

// decodeSegment performs a single RFC 3986 percent-decoding pass on one path
// segment and rejects invalid escapes, encoded separators, control bytes, and
// invalid UTF-8.
func decodeSegment(raw string) (string, error) {
	if !strings.ContainsRune(raw, '%') {
		return raw, nil
	}
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != '%' {
			out = append(out, raw[i])
			continue
		}
		if i+2 >= len(raw) {
			return "", fmt.Errorf("%w: truncated percent escape in %q", ErrInvalidResource, raw)
		}
		hi, ok1 := hexValue(raw[i+1])
		lo, ok2 := hexValue(raw[i+2])
		if !ok1 || !ok2 {
			return "", fmt.Errorf("%w: invalid percent escape in %q", ErrInvalidResource, raw)
		}
		b := (hi << 4) | lo
		if b == '/' || b == '\\' {
			return "", fmt.Errorf("%w: encoded path separator in %q", ErrInvalidResource, raw)
		}
		if b < 0x20 || b == 0x7f {
			return "", fmt.Errorf("%w: encoded control byte in %q", ErrInvalidResource, raw)
		}
		out = append(out, b)
		i += 2
	}
	if !utf8.Valid(out) {
		return "", fmt.Errorf("%w: decoded segment is not valid UTF-8 in %q", ErrInvalidResource, raw)
	}
	return string(out), nil
}

func hexValue(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

func hasControlByte(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func baseDirSegments(basePath string) []string {
	idx := strings.LastIndexByte(basePath, '/')
	if idx < 0 {
		return nil
	}
	return strings.Split(basePath[:idx], "/")
}

func pathEdgeDepth(path string) int {
	if path == "" {
		return 0
	}
	return strings.Count(path, "/")
}

// cleanMemberPath normalizes non-escaping relative ZIP member names so that
// uncleaned aliases (such as "OEBPS/./a.xhtml" or "OEBPS/x/../a.xhtml") can
// be detected as collisions against canonical members.
func cleanMemberPath(raw string) (string, bool) {
	if raw == "" || hasControlByte(raw) || strings.ContainsRune(raw, '\\') {
		return "", false
	}
	if strings.HasPrefix(raw, "/") || strings.HasSuffix(raw, "/") {
		return "", false
	}
	segs := strings.Split(raw, "/")
	stack := make([]string, 0, len(segs))
	for _, seg := range segs {
		switch seg {
		case "":
			return "", false
		case ".":
			continue
		case "..":
			if len(stack) == 0 {
				return "", false
			}
			stack = stack[:len(stack)-1]
		default:
			stack = append(stack, seg)
		}
	}
	if len(stack) == 0 {
		return "", false
	}
	return strings.Join(stack, "/"), true
}
