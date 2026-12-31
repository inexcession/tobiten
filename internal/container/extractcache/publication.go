package extractcache

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"
	"sync"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/zeebo/xxh3"
)

// StagedGeneration owns a private temporary generation directory in the same
// parent shard directory as its final committed location. Partial writes stay
// private (0700 dir, 0600 files) and invisible to readers until Commit renames
// the fully synced staging directory into place and syncs its parent.
type StagedGeneration struct {
	store          *Store
	key            Key
	rev            Revision
	parentRel      string
	stageRel       string
	membersDirRel  string
	finalRel       string
	membersCreated bool

	mu                sync.Mutex
	closed            bool
	renameAttempted   bool
	renamePreInfo     os.FileInfo
	hasManifestSum    bool
	renameManifestSum xxh3.Uint128
	renamed           bool
	cleaned           bool
	members           []ManifestMember
	entries           []container.Entry
	payloadBytes      int64
	diskBytes         int64
	copyBuf           []byte
}

// BeginStage creates a private staging directory in the same parent directory
// as the final committed generation for rev.
func (s *Store) BeginStage(ctx context.Context, rev Revision) (*StagedGeneration, error) {
	return s.beginStageOwned(ctx, rev, nil)
}

func (s *Store) beginStageOwned(ctx context.Context, rev Revision, bind func(*StagedGeneration)) (*StagedGeneration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	norm, err := rev.Normalize()
	if err != nil {
		return nil, err
	}
	key, err := norm.Key()
	if err != nil {
		return nil, err
	}
	parentRel, err := s.ensureShardParent(key)
	if err != nil {
		return nil, err
	}
	nonce, err := randomNonceHex(8)
	if err != nil {
		return nil, fmt.Errorf("extractcache: generate stage nonce: %w", err)
	}
	stageName := stageDirPrefix + string(key) + "-" + nonce
	stageRel := path.Join(parentRel, stageName)
	stage := &StagedGeneration{
		store:         s,
		key:           key,
		rev:           norm,
		parentRel:     parentRel,
		stageRel:      stageRel,
		membersDirRel: path.Join(stageRel, membersDirName),
		finalRel:      path.Join(parentRel, string(key)),
		copyBuf:       make([]byte, verifyChunkSize),
	}
	if bind != nil {
		// Bind stage ownership before mkdir so a panic after directory creation
		// still lets the caller abort or record a retryable orphan.
		bind(stage)
	}
	returnedNormal := false
	if bind == nil {
		defer func() {
			if !returnedNormal {
				_ = stage.Abort()
			}
		}()
	}
	err = s.ops.mkdir(s.root, stageRel, stageDirPerm)
	returnedNormal = true
	if err != nil {
		if bind != nil {
			// Definite normal refusal (including EEXIST on an existing stage
			// owned by another caller): clear binding so the caller never
			// aborts or claims the refused path.
			bind(nil)
		}
		return nil, fmt.Errorf("extractcache: create stage dir: %w", err)
	}
	return stage, nil
}

// Key returns the opaque cache key for this staged generation.
func (g *StagedGeneration) Key() Key { return g.key }

// Revision returns the canonical source revision for this staged generation.
func (g *StagedGeneration) Revision() Revision { return g.rev }

// PayloadBytes returns the total positive member payload bytes written so far.
func (g *StagedGeneration) PayloadBytes() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.payloadBytes
}

// WriteMember records entry metadata in contiguous ordinal order and, for
// positive-size regular members, reserves space via reserveFn (if non-nil)
// before exclusively creating, streaming, verifying exact length, syncing, and
// closing the opaque ordinal file.
func (g *StagedGeneration) WriteMember(
	ctx context.Context,
	entry container.Entry,
	r io.Reader,
	reserveFn func(bytes int64) error,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.closed {
		return 0, errors.New("extractcache: stage already closed")
	}
	if entry.Index != len(g.members) {
		return 0, fmt.Errorf("%w: non-contiguous member index %d (want %d)", ErrInvalidMemberIndex, entry.Index, len(g.members))
	}
	if entry.Size < 0 {
		return 0, fmt.Errorf("%w: negative member %d size", container.ErrCorrupt, entry.Index)
	}

	cloned := entry.Clone()
	display, _ := domain.FormatPathDisplay(cloned.NameBytes)
	cloned.Name = display

	memberMeta := ManifestMember{
		Index:   cloned.Index,
		NameB64: base64.StdEncoding.EncodeToString(cloned.NameBytes),
		Name:    cloned.Name,
		Size:    cloned.Size,
		IsDir:   cloned.IsDir,
	}

	if cloned.IsDir || cloned.Size == 0 {
		g.members = append(g.members, memberMeta)
		g.entries = append(g.entries, cloned)
		return 0, nil
	}
	if r == nil {
		return 0, fmt.Errorf("%w: nil reader for positive member %d", container.ErrCorrupt, cloned.Index)
	}
	if reserveFn != nil {
		if err := reserveFn(cloned.Size); err != nil {
			return 0, err
		}
	}
	if !g.membersCreated {
		if err := g.store.ops.mkdir(g.store.root, g.membersDirRel, stageDirPerm); err != nil {
			return 0, fmt.Errorf("extractcache: create stage members dir: %w", err)
		}
		g.membersCreated = true
	}

	fileRel := path.Join(g.membersDirRel, strconv.Itoa(cloned.Index))
	digest, err := g.writeExactFile(ctx, fileRel, cloned.Size, r)
	if err != nil {
		return 0, err
	}
	memberMeta.Digest = digest
	g.members = append(g.members, memberMeta)
	g.entries = append(g.entries, cloned)
	g.payloadBytes += cloned.Size
	return cloned.Size, nil
}

// closeOwnedFile retains the concrete *os.File across ops.closeFile so a panic
// or failed callback cannot leave the underlying descriptor open.
func (g *StagedGeneration) closeOwnedFile(f *os.File) (err error) {
	closed := false
	defer func() {
		if !closed {
			_ = f.Close()
		}
	}()
	err = g.store.ops.closeFile(f)
	closed = err == nil
	return err
}

func (g *StagedGeneration) writeExactFile(ctx context.Context, fileRel string, wantSize int64, r io.Reader) (string, error) {
	f, err := g.store.ops.openWrite(g.store.root, fileRel, filePerm)
	if err != nil {
		return "", fmt.Errorf("extractcache: create staged member %q: %w", fileRel, err)
	}
	closed := false
	committed := false
	cleanup := func() {
		defer func() {
			_ = g.store.ops.remove(g.store.root, fileRel)
		}()
		if !closed {
			closed = true
			_ = g.closeOwnedFile(f)
		}
	}
	defer func() {
		if !committed {
			cleanup()
		}
	}()

	h := xxh3.New()
	var written int64
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n, rerr := r.Read(g.copyBuf)
		if n > 0 {
			if int64(n) > wantSize-written {
				return "", fmt.Errorf("%w: member stream exceeded declared size %d", container.ErrCorrupt, wantSize)
			}
			if err := g.writeAll(f, g.copyBuf[:n]); err != nil {
				return "", fmt.Errorf("extractcache: write staged member: %w", err)
			}
			_, _ = h.Write(g.copyBuf[:n])
			written += int64(n)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return "", rerr
		}
	}
	if written != wantSize {
		return "", fmt.Errorf("%w: short member write (%d of %d bytes)", container.ErrCorrupt, written, wantSize)
	}
	if err := g.store.ops.syncFile(f); err != nil {
		return "", fmt.Errorf("extractcache: sync staged member: %w", err)
	}
	closed = true
	if err := g.closeOwnedFile(f); err != nil {
		return "", fmt.Errorf("extractcache: close staged member: %w", err)
	}
	committed = true
	return SourceDigest(h.Sum128().Bytes()).String(), nil
}

func (g *StagedGeneration) writeAll(f *os.File, p []byte) error {
	for len(p) > 0 {
		n, err := g.store.ops.write(f, p)
		p = p[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// Commit writes and syncs the versioned manifest, syncs staged directories,
// atomically renames the stage into its final same-parent location, and syncs
// the parent directory. It never returns success on a failed operation.
func (g *StagedGeneration) Commit(
	ctx context.Context,
	reserveManifestFn func(manifestBytes int64) error,
) (GenerationInfo, error) {
	if err := ctx.Err(); err != nil {
		return GenerationInfo{}, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.closed {
		return GenerationInfo{}, errors.New("extractcache: stage already closed")
	}

	manifest := Manifest{
		Version:           manifestVersion,
		Key:               g.key,
		Revision:          g.rev,
		TotalPayloadBytes: g.payloadBytes,
		Members:           g.members,
	}
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		return GenerationInfo{}, fmt.Errorf("extractcache: marshal manifest: %w", err)
	}
	manifestBytes := int64(len(rawManifest))
	if manifestBytes > maxManifestBytes {
		return GenerationInfo{}, &LimitError{Reason: "manifest_too_large", Limit: maxManifestBytes, Required: manifestBytes}
	}
	if reserveManifestFn != nil {
		if err := reserveManifestFn(manifestBytes); err != nil {
			return GenerationInfo{}, err
		}
	}

	if err := g.writeManifest(rawManifest); err != nil {
		return GenerationInfo{}, err
	}
	if g.membersCreated {
		if err := g.store.ops.syncDir(g.store.root, g.membersDirRel); err != nil {
			return GenerationInfo{}, fmt.Errorf("extractcache: sync staged members dir: %w", err)
		}
	}
	if err := g.store.ops.syncDir(g.store.root, g.stageRel); err != nil {
		return GenerationInfo{}, fmt.Errorf("extractcache: sync stage dir: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return GenerationInfo{}, err
	}

	g.diskBytes = g.payloadBytes + manifestBytes
	g.renameAttempted = true
	g.hasManifestSum = true
	g.renameManifestSum = xxh3.Hash128(rawManifest)
	g.renamePreInfo, _ = g.store.root.Lstat(g.stageRel)
	if err := g.store.ops.rename(g.store.root, g.stageRel, g.finalRel); err != nil {
		return GenerationInfo{}, fmt.Errorf("extractcache: publish generation rename: %w", err)
	}
	g.closed = true
	g.renamed = true
	g.cleaned = true
	g.renamePreInfo = nil
	g.hasManifestSum = false
	modTime := g.finalModTime()
	entries := make([]container.Entry, len(g.entries))
	for i, e := range g.entries {
		entries[i] = e.Clone()
	}
	genInfo := GenerationInfo{
		Key:               g.key,
		Revision:          g.rev,
		Entries:           entries,
		TotalPayloadBytes: g.payloadBytes,
		DiskBytes:         g.payloadBytes + manifestBytes,
		LastAccess:        modTime,
	}
	if err := g.store.ops.syncDir(g.store.root, g.parentRel); err != nil {
		return genInfo, fmt.Errorf("extractcache: sync parent dir after publish: %w", err)
	}
	return genInfo, nil
}

func (g *StagedGeneration) writeManifest(data []byte) error {
	manifestRel := path.Join(g.stageRel, manifestFileName)
	f, err := g.store.ops.openWrite(g.store.root, manifestRel, filePerm)
	if err != nil {
		return fmt.Errorf("extractcache: create staged manifest: %w", err)
	}
	closed := false
	committed := false
	cleanup := func() {
		defer func() {
			_ = g.store.ops.remove(g.store.root, manifestRel)
		}()
		if !closed {
			closed = true
			_ = g.closeOwnedFile(f)
		}
	}
	defer func() {
		if !committed {
			cleanup()
		}
	}()
	if err := g.writeAll(f, data); err != nil {
		return fmt.Errorf("extractcache: write staged manifest: %w", err)
	}
	if err := g.store.ops.syncFile(f); err != nil {
		return fmt.Errorf("extractcache: sync staged manifest: %w", err)
	}
	closed = true
	if err := g.closeOwnedFile(f); err != nil {
		return fmt.Errorf("extractcache: close staged manifest: %w", err)
	}
	committed = true
	return nil
}

func (g *StagedGeneration) finalModTime() (t time.Time) {
	info, err := g.store.root.Lstat(g.finalRel)
	if err == nil {
		return info.ModTime()
	}
	return time.Now()
}

type renameStatus int

const (
	renameNotAttempted renameStatus = iota
	renameConfirmed
	renameNotPublished
	renameAbsent
	renameAmbiguous
)

func (g *StagedGeneration) wasRenameAttempted() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.renameAttempted
}

func (g *StagedGeneration) resolveRenameStatus() (renameStatus, int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.renamed {
		return renameConfirmed, g.diskBytes
	}
	if !g.renameAttempted {
		return renameNotAttempted, 0
	}
	stageInfo, stageErr := g.store.root.Lstat(g.stageRel)
	finalInfo, finalErr := g.store.root.Lstat(g.finalRel)
	if stageErr == nil {
		if g.renamePreInfo == nil || os.SameFile(g.renamePreInfo, stageInfo) {
			return renameNotPublished, 0
		}
		return renameAmbiguous, g.diskBytes
	}
	if !errors.Is(stageErr, os.ErrNotExist) {
		return renameAmbiguous, g.diskBytes
	}
	if finalErr == nil {
		if finalInfo.Mode()&os.ModeSymlink == 0 && finalInfo.IsDir() &&
			g.renamePreInfo != nil && os.SameFile(g.renamePreInfo, finalInfo) &&
			g.finalManifestMatchesLocked() {
			g.closed = true
			g.renamed = true
			g.cleaned = true
			g.renamePreInfo = nil
			g.hasManifestSum = false
			return renameConfirmed, g.diskBytes
		}
		return renameAmbiguous, g.diskBytes
	}
	if errors.Is(finalErr, os.ErrNotExist) {
		if _, ancErr := g.store.checkShardAncestors(g.key); ancErr == nil || errors.Is(ancErr, os.ErrNotExist) {
			g.closed = true
			g.cleaned = true
			g.renamePreInfo = nil
			g.hasManifestSum = false
			return renameAbsent, 0
		}
	}
	return renameAmbiguous, g.diskBytes
}

func (g *StagedGeneration) finalManifestMatchesLocked() bool {
	if !g.hasManifestSum {
		return false
	}
	manifestRel := path.Join(g.finalRel, manifestFileName)
	info, err := g.store.root.Lstat(manifestRel)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxManifestBytes {
		return false
	}
	f, err := g.store.ops.openRead(g.store.root, manifestRel)
	if err != nil {
		return false
	}
	defer func() { _ = g.closeOwnedFile(f) }()
	data, err := io.ReadAll(io.LimitReader(f, maxManifestBytes+1))
	if err != nil || int64(len(data)) > maxManifestBytes {
		return false
	}
	return xxh3.Hash128(data) == g.renameManifestSum
}

// Abort removes the staging directory if Commit has not already renamed it.
// If removal fails, Abort remains retryable until deletion succeeds or the
// directory is confirmed absent. Safe to call multiple times, including after Commit.
func (g *StagedGeneration) Abort() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	if g.renamed || g.cleaned {
		return nil
	}
	if _, err := g.store.checkShardAncestors(g.key); errors.Is(err, os.ErrNotExist) {
		g.cleaned = true
		return nil
	} else if err != nil {
		return err
	}
	info, err := g.store.root.Lstat(g.stageRel)
	if errors.Is(err, os.ErrNotExist) {
		g.cleaned = true
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: lstat stage %q: %v", ErrInvalidRoot, g.stageRel, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: stage %q is not a real directory", ErrInvalidRoot, g.stageRel)
	}
	if err := g.store.removeSafeStageDir(g.stageRel); err != nil {
		return err
	}
	g.cleaned = true
	return nil
}

func randomNonceHex(n int) (string, error) {
	var buf = make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}
