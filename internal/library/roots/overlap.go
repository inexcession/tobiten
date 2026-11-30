// Package roots implements library root and managed intake path validation,
// canonical overlap detection, and configuration services (ADR-0002, ADR-0003, ADR-0019).
package roots

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/mount"
	"github.com/inexcession/tobiten/internal/storage"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// ErrPathOverlap is returned when a candidate root or intake path is equal to,
// inside, or contains an existing configured library root, intake path, or reserved Tobiten directory.
var ErrPathOverlap = errors.New("path overlaps an existing library root, intake, or reserved directory")

// PathKind identifies whether an ExistingPath came from a library root, managed intake,
// or Tobiten-owned runtime directory.
type PathKind string

const (
	// PathKindRoot identifies a configured library root directory.
	PathKindRoot PathKind = "root"
	// PathKindIntake identifies a managed library's configured intake directory.
	PathKindIntake PathKind = "intake"
	// PathKindReserved identifies a Tobiten-owned runtime directory (data, covers, cache).
	PathKindReserved PathKind = "reserved"
)

// ExistingPath describes a configured library root or intake path for overlap checking.
type ExistingPath struct {
	LibraryID string
	RootID    string
	Kind      PathKind
	Path      []byte
}

// CollectOptions excludes specific existing entries when validating a replacement
// (such as replacing a library's own intake path or relocating a specific root).
type CollectOptions struct {
	ExcludeRootID          string
	ExcludeIntakeLibraryID string
}

// CollectExistingPaths loads all configured root and intake paths from repo,
// optionally excluding a target root or intake being replaced.
func CollectExistingPaths(ctx context.Context, repo storage.LibraryRepository, opts CollectOptions) ([]ExistingPath, error) {
	if repo == nil {
		return nil, errors.New("library repository is required")
	}

	roots, err := repo.ListAllLibraryRoots(ctx)
	if err != nil {
		return nil, err
	}
	libs, err := repo.ListLibraries(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]ExistingPath, 0, len(roots)+len(libs))
	for _, r := range roots {
		if opts.ExcludeRootID != "" && r.ID == opts.ExcludeRootID {
			continue
		}
		out = append(out, ExistingPath{
			LibraryID: r.LibraryID,
			RootID:    r.ID,
			Kind:      PathKindRoot,
			Path:      slices.Clone(r.Path.Bytes),
		})
	}
	for _, lib := range libs {
		if lib.IntakePath == nil {
			continue
		}
		if opts.ExcludeIntakeLibraryID != "" && lib.ID == opts.ExcludeIntakeLibraryID {
			continue
		}
		out = append(out, ExistingPath{
			LibraryID: lib.ID,
			Kind:      PathKindIntake,
			Path:      slices.Clone(lib.IntakePath.Bytes),
		})
	}
	return out, nil
}

func normalizeReservedPaths(rawPaths [][]byte) ([]ExistingPath, error) {
	if len(rawPaths) == 0 {
		return nil, nil
	}
	reserved := make([]ExistingPath, 0, len(rawPaths))
	for _, raw := range rawPaths {
		if err := domain.ValidateRootPathBytes(raw); err != nil {
			return nil, fmt.Errorf("invalid reserved path: %w", err)
		}
		canon, err := paths.CanonicalPathBytes(raw)
		if err != nil {
			return nil, fmt.Errorf("canonicalizing reserved path: %w", err)
		}
		reserved = append(reserved, ExistingPath{
			Kind: PathKindReserved,
			Path: canon,
		})
	}
	return reserved, nil
}

func collectOverlapTargets(
	ctx context.Context,
	repo storage.LibraryRepository,
	opts CollectOptions,
	reserved []ExistingPath,
) ([]ExistingPath, error) {
	existing, err := CollectExistingPaths(ctx, repo, opts)
	if err != nil {
		return nil, err
	}
	if len(reserved) == 0 {
		return existing, nil
	}
	out := make([]ExistingPath, 0, len(existing)+len(reserved))
	out = append(out, existing...)
	for _, rp := range reserved {
		out = append(out, ExistingPath{
			Kind: rp.Kind,
			Path: slices.Clone(rp.Path),
		})
	}
	return out, nil
}

type lstatFunc func(rawPath []byte) (os.FileInfo, error)

func normalizeLstat(fn lstatFunc) lstatFunc {
	if fn != nil {
		return fn
	}
	return func(rawPath []byte) (os.FileInfo, error) {
		return os.Lstat(string(rawPath))
	}
}

func canonicalizeCandidate(raw []byte) ([]byte, error) {
	if err := domain.ValidateRootPathBytes(raw); err != nil {
		return nil, fmt.Errorf("%w: %w", app.ErrInvalidInput, err)
	}
	canon, err := paths.CanonicalPathBytes(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", app.ErrInvalidInput, err)
	}
	return canon, nil
}

// ResolveDirectoryPath validates raw as a non-empty, absolute, NUL-free path,
// canonicalizes it through paths.CanonicalPathBytes without modifying the filesystem,
// and rejects any existing non-directory path. Missing directories are permitted.
func ResolveDirectoryPath(raw []byte) ([]byte, error) {
	canon, _, err := resolveAndInspectDirectory(raw, nil)
	return canon, err
}

func resolveAndInspectDirectory(raw []byte, lstat lstatFunc) ([]byte, *pathIdentityInfo, error) {
	canon, err := canonicalizeCandidate(raw)
	if err != nil {
		return nil, nil, err
	}
	info, err := inspectPathIdentity(canon, true, lstat)
	if err != nil {
		return nil, nil, err
	}
	return canon, info, nil
}

const linuxCasefoldFlag = 0x40000000 // FS_CASEFOLD_FL

type lookupSemantics struct {
	caseInsensitive        bool
	normInsensitive        bool
	ignoreDefaultIgnorable bool
}

func linuxStatfsSemantics(magic uint32, extFlags int, extFlagsErr error) lookupSemantics {
	switch magic {
	case mount.LinuxExtSuperMagic:
		if extFlagsErr != nil || (extFlags&linuxCasefoldFlag) != 0 {
			return lookupSemantics{
				caseInsensitive:        true,
				normInsensitive:        true,
				ignoreDefaultIgnorable: true,
			}
		}
		return lookupSemantics{caseInsensitive: false, normInsensitive: false, ignoreDefaultIgnorable: false}
	case mount.LinuxTmpfsMagic, mount.LinuxBtrfsSuperMagic:
		return lookupSemantics{caseInsensitive: false, normInsensitive: false, ignoreDefaultIgnorable: false}
	default:
		// Network, FUSE, overlay, or foreign mounts can alias case, normalization,
		// or default-ignorable code points depending on backing storage; fail closed.
		return lookupSemantics{
			caseInsensitive:        true,
			normInsensitive:        true,
			ignoreDefaultIgnorable: true,
		}
	}
}

// defaultIgnorableRangeTable enumerates Unicode Default_Ignorable_Code_Point ranges,
// which Linux fs/unicode (utf8ncasefold) strips during ext4 casefold normalization.
var defaultIgnorableRangeTable = &unicode.RangeTable{
	R16: []unicode.Range16{
		{Lo: 0x00AD, Hi: 0x00AD, Stride: 1},
		{Lo: 0x034F, Hi: 0x034F, Stride: 1},
		{Lo: 0x061C, Hi: 0x061C, Stride: 1},
		{Lo: 0x115F, Hi: 0x1160, Stride: 1},
		{Lo: 0x17B4, Hi: 0x17B5, Stride: 1},
		{Lo: 0x180B, Hi: 0x180F, Stride: 1},
		{Lo: 0x200B, Hi: 0x200F, Stride: 1},
		{Lo: 0x202A, Hi: 0x202E, Stride: 1},
		{Lo: 0x2060, Hi: 0x206F, Stride: 1},
		{Lo: 0x3164, Hi: 0x3164, Stride: 1},
		{Lo: 0xFE00, Hi: 0xFE0F, Stride: 1},
		{Lo: 0xFEFF, Hi: 0xFEFF, Stride: 1},
		{Lo: 0xFFA0, Hi: 0xFFA0, Stride: 1},
		{Lo: 0xFFF0, Hi: 0xFFF8, Stride: 1},
	},
	R32: []unicode.Range32{
		{Lo: 0x1BCA0, Hi: 0x1BCA3, Stride: 1},
		{Lo: 0x1D173, Hi: 0x1D17A, Stride: 1},
		{Lo: 0xE0000, Hi: 0xE0FFF, Stride: 1},
	},
	LatinOffset: 1,
}

type pathIdentityInfo struct {
	ancestors []os.FileInfo
	leafPath  string
	tail      [][]byte
}

func (p *pathIdentityInfo) leaf() os.FileInfo {
	return p.ancestors[len(p.ancestors)-1]
}

func inspectPathIdentity(canonicalPath []byte, requireDir bool, lstat lstatFunc) (*pathIdentityInfo, error) {
	lstat = normalizeLstat(lstat)
	comps, err := SplitCanonicalComponents(canonicalPath)
	if err != nil {
		return nil, err
	}

	rootInfo, err := lstat([]byte("/"))
	if err != nil {
		return nil, fmt.Errorf("%w: inspecting root path %q: %w", app.ErrInvalidInput, "/", err)
	}

	ancestors := make([]os.FileInfo, 1, 1+len(comps))
	ancestors[0] = rootInfo
	cur := "/"
	leafPath := "/"
	var tail [][]byte

	for i, comp := range comps {
		if cur == "/" {
			cur = "/" + string(comp)
		} else {
			cur = cur + "/" + string(comp)
		}

		fi, err := lstat([]byte(cur))
		if err != nil {
			if os.IsNotExist(err) {
				tail = comps[i:]
				break
			}
			return nil, fmt.Errorf("%w: inspecting path %q: %w", app.ErrInvalidInput, cur, err)
		}
		if requireDir && !fi.IsDir() {
			return nil, fmt.Errorf("%w: path %q is not a directory", app.ErrInvalidInput, cur)
		}
		ancestors = append(ancestors, fi)
		leafPath = cur
	}

	return &pathIdentityInfo{
		ancestors: ancestors,
		leafPath:  leafPath,
		tail:      tail,
	}, nil
}

func anySameFile(infos []os.FileInfo, target os.FileInfo) bool {
	for _, fi := range infos {
		if os.SameFile(fi, target) {
			return true
		}
	}
	return false
}

func identitiesOverlap(a, b *pathIdentityInfo) bool {
	switch {
	case len(a.tail) == 0 && len(b.tail) == 0:
		return anySameFile(a.ancestors, b.leaf()) || anySameFile(b.ancestors, a.leaf())
	case len(a.tail) == 0:
		return anySameFile(b.ancestors, a.leaf())
	case len(b.tail) == 0:
		return anySameFile(a.ancestors, b.leaf())
	default:
		if !os.SameFile(a.leaf(), b.leaf()) {
			return false
		}
		sem := directoryLookupSemantics(a.leafPath)
		return hasComponentPrefix(a.tail, b.tail, sem) || hasComponentPrefix(b.tail, a.tail, sem)
	}
}

// SplitCanonicalComponents splits a clean canonical POSIX absolute path into its
// path components. The root path "/" yields an empty slice.
func SplitCanonicalComponents(canonicalPath []byte) ([][]byte, error) {
	if len(canonicalPath) == 0 || bytes.IndexByte(canonicalPath, 0) >= 0 || canonicalPath[0] != '/' {
		return nil, fmt.Errorf("%w: canonical path must be non-empty, absolute, and NUL-free", app.ErrInvalidInput)
	}
	var comps [][]byte
	start := 1
	for start <= len(canonicalPath) {
		rel := bytes.IndexByte(canonicalPath[start:], '/')
		var seg []byte
		if rel < 0 {
			seg = canonicalPath[start:]
			start = len(canonicalPath) + 1
		} else {
			seg = canonicalPath[start : start+rel]
			start += rel + 1
		}
		if len(seg) == 0 {
			continue
		}
		if len(seg) == 1 && seg[0] == '.' || len(seg) == 2 && seg[0] == '.' && seg[1] == '.' {
			return nil, fmt.Errorf("%w: canonical path cannot contain dot segments", app.ErrInvalidInput)
		}
		comps = append(comps, seg)
	}
	return comps, nil
}

// CanonicalPathsOverlap reports whether two canonical absolute POSIX paths refer to the
// same directory or one contains the other, using filesystem identity for existing
// directories/ancestors and component-prefix comparison for non-existent suffixes.
func CanonicalPathsOverlap(a, b []byte) (bool, error) {
	infoA, err := inspectPathIdentity(a, false, nil)
	if err != nil {
		return false, err
	}
	infoB, err := inspectPathIdentity(b, false, nil)
	if err != nil {
		return false, err
	}
	return identitiesOverlap(infoA, infoB), nil
}

func hasComponentPrefix(prefix, target [][]byte, sem lookupSemantics) bool {
	if len(prefix) > len(target) {
		return false
	}
	for i := range prefix {
		if !componentEqual(prefix[i], target[i], sem) {
			return false
		}
	}
	return true
}

func componentEqual(a, b []byte, sem lookupSemantics) bool {
	if bytes.Equal(a, b) {
		return true
	}
	if !sem.caseInsensitive && !sem.normInsensitive && !sem.ignoreDefaultIgnorable {
		return false
	}
	// Non-strict ext4 (including casefold directories) and POSIX filesystems compare
	// malformed UTF-8 names byte-for-byte rather than folding ASCII bytes inside them.
	if !utf8.Valid(a) || !utf8.Valid(b) {
		return false
	}
	return normalizeComponent(string(a), sem) == normalizeComponent(string(b), sem)
}

func normalizeComponent(s string, sem lookupSemantics) string {
	if sem.ignoreDefaultIgnorable {
		s = stripDefaultIgnorable(s)
	}
	if sem.normInsensitive {
		s = norm.NFC.String(s)
	}
	if sem.caseInsensitive {
		s = cases.Fold().String(s)
		if sem.normInsensitive {
			s = norm.NFC.String(s)
		}
	}
	return s
}

func stripDefaultIgnorable(s string) string {
	hasIgnorable := false
	for _, r := range s {
		if unicode.Is(defaultIgnorableRangeTable, r) {
			hasIgnorable = true
			break
		}
	}
	if !hasIgnorable {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if !unicode.Is(defaultIgnorableRangeTable, r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

type candidatePath struct {
	kind  PathKind
	canon []byte
}

type resolvedExistingTarget struct {
	target    ExistingPath
	info      *pathIdentityInfo
	inspected bool
}

func pathOverlapError(item ExistingPath) error {
	if item.LibraryID != "" {
		return fmt.Errorf("%w: %w (%s in library %s)", app.ErrConflict, ErrPathOverlap, item.Kind, item.LibraryID)
	}
	return fmt.Errorf("%w: %w (%s)", app.ErrConflict, ErrPathOverlap, item.Kind)
}

func componentsOverlapExact(a, b [][]byte) bool {
	return hasComponentPrefix(a, b, lookupSemantics{}) || hasComponentPrefix(b, a, lookupSemantics{})
}

func checkStoredPathsOverlap(canonCandidate []byte, existing []ExistingPath) error {
	candComps, err := SplitCanonicalComponents(canonCandidate)
	if err != nil {
		return err
	}
	for _, item := range existing {
		itemComps, err := SplitCanonicalComponents(item.Path)
		if err != nil {
			return fmt.Errorf("invalid stored %s path: %w", item.Kind, err)
		}
		if componentsOverlapExact(candComps, itemComps) {
			return pathOverlapError(item)
		}
	}
	return nil
}

const maxConfigOverlapRetries = 16

type configTargetsChangedError struct {
	existing []ExistingPath
	changed  []ExistingPath
}

func (e *configTargetsChangedError) Error() string {
	return "roots: overlap targets changed before configuration lock"
}

func newOrChangedOverlapTargets(verified, current []ExistingPath) []ExistingPath {
	if len(current) == 0 {
		return nil
	}
	type targetKey struct {
		kind PathKind
		path string
	}
	seen := make(map[targetKey]struct{}, len(verified))
	for _, item := range verified {
		seen[targetKey{kind: item.Kind, path: string(item.Path)}] = struct{}{}
	}
	var changed []ExistingPath
	for _, item := range current {
		if _, ok := seen[targetKey{kind: item.Kind, path: string(item.Path)}]; !ok {
			changed = append(changed, item)
		}
	}
	return changed
}

func asCleanOverlapTargetChange(err error, callbackChanged *configTargetsChangedError) *configTargetsChangedError {
	// Require exact pointer identity so joined/wrapped rollback failures are never retried.
	if callbackChanged == nil || err != callbackChanged {
		return nil
	}
	return callbackChanged
}

func checkStoredAndDetectChangedTargets(candidates []candidatePath, verified, current []ExistingPath) error {
	if err := checkStoredCandidatesOverlap(candidates, current); err != nil {
		return err
	}
	if changed := newOrChangedOverlapTargets(verified, current); len(changed) > 0 {
		return &configTargetsChangedError{
			existing: current,
			changed:  changed,
		}
	}
	return nil
}

func checkStoredCandidatesOverlap(candidates []candidatePath, existing []ExistingPath) error {
	if len(candidates) == 0 {
		return nil
	}
	cur := slices.Clone(existing)
	for _, cand := range candidates {
		if err := checkStoredPathsOverlap(cand.canon, cur); err != nil {
			return err
		}
		cur = append(cur, ExistingPath{
			Kind: cand.kind,
			Path: cand.canon,
		})
	}
	return nil
}

func checkLexicalTargetsOverlap(candComps [][]byte, targets []resolvedExistingTarget) error {
	for _, entry := range targets {
		itemComps, err := SplitCanonicalComponents(entry.target.Path)
		if err != nil {
			continue
		}
		if componentsOverlapExact(candComps, itemComps) {
			return pathOverlapError(entry.target)
		}
	}
	return nil
}

func inspectExistingTarget(entry *resolvedExistingTarget, lstat lstatFunc) error {
	if entry.inspected {
		return nil
	}
	entry.inspected = true

	canonExisting, err := paths.CanonicalPathBytes(entry.target.Path)
	if err != nil {
		if errors.Is(err, paths.ErrInvalidRawPath) || domain.ValidateRootPathBytes(entry.target.Path) != nil {
			if entry.target.LibraryID != "" {
				return fmt.Errorf("canonicalizing existing %s path for library %s: %w", entry.target.Kind, entry.target.LibraryID, err)
			}
			return fmt.Errorf("canonicalizing existing %s path: %w", entry.target.Kind, err)
		}
		return nil
	}
	entry.target.Path = canonExisting

	info, err := inspectPathIdentity(canonExisting, false, lstat)
	if err == nil {
		entry.info = info
	}
	return nil
}

func targetOverlapsCandidate(candComps [][]byte, candInfo *pathIdentityInfo, entry *resolvedExistingTarget) (bool, error) {
	if entry.info != nil {
		return identitiesOverlap(candInfo, entry.info), nil
	}
	itemComps, err := SplitCanonicalComponents(entry.target.Path)
	if err != nil {
		return false, fmt.Errorf("invalid stored %s path: %w", entry.target.Kind, err)
	}
	return componentsOverlapExact(candComps, itemComps), nil
}

func checkCanonicalCandidatesOverlap(candidates []candidatePath, existing []ExistingPath, lstat lstatFunc) error {
	if len(candidates) == 0 {
		return nil
	}
	targets := make([]resolvedExistingTarget, len(existing))
	for i, item := range existing {
		targets[i] = resolvedExistingTarget{target: item}
	}

	for _, cand := range candidates {
		candComps, err := SplitCanonicalComponents(cand.canon)
		if err != nil {
			return err
		}
		if err := checkLexicalTargetsOverlap(candComps, targets); err != nil {
			return err
		}
		candInfo, err := inspectPathIdentity(cand.canon, true, lstat)
		if err != nil {
			return err
		}
		for i := range targets {
			if err := inspectExistingTarget(&targets[i], lstat); err != nil {
				return err
			}
			overlap, err := targetOverlapsCandidate(candComps, candInfo, &targets[i])
			if err != nil {
				return err
			}
			if overlap {
				return pathOverlapError(targets[i].target)
			}
		}
		targets = append(targets, resolvedExistingTarget{
			target:    ExistingPath{Kind: cand.kind, Path: cand.canon},
			info:      candInfo,
			inspected: true,
		})
	}
	return nil
}

// CheckPathOverlap resolves candidateRaw to its canonical POSIX path and rejects it
// with app.ErrConflict / ErrPathOverlap if it equals, lies inside, or contains any
// canonicalized path in existing (including filesystem case/normalization aliases).
// Existing paths that cannot be inspected on the filesystem fall back to stored-path comparison.
func CheckPathOverlap(candidateRaw []byte, existing []ExistingPath) ([]byte, error) {
	canonCandidate, err := canonicalizeCandidate(candidateRaw)
	if err != nil {
		return nil, err
	}
	if err := checkCanonicalCandidatesOverlap([]candidatePath{{canon: canonCandidate}}, existing, nil); err != nil {
		return nil, err
	}
	return canonCandidate, nil
}
