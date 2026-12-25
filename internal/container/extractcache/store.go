package extractcache

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/zeebo/xxh3"
)

const (
	manifestVersion  = 1
	manifestFileName = "manifest.json"
	membersDirName   = "m"
	stageDirPrefix   = ".stage-"

	maxManifestBytes = 16 * 1024 * 1024
	verifyChunkSize  = 128 * 1024
	dirPerm          = 0o755
	stageDirPerm     = 0o700
	filePerm         = 0o600
)

// Manifest records the complete, verified metadata for one extracted generation.
// Archive member names are stored losslessly as base64 bytes and are never used
// as filesystem path components.
type Manifest struct {
	Version           int              `json:"version"`
	Key               Key              `json:"key"`
	Revision          Revision         `json:"revision"`
	TotalPayloadBytes int64            `json:"total_payload_bytes"`
	Members           []ManifestMember `json:"members"`
}

// ManifestMember records one archive member by ordinal archive index.
type ManifestMember struct {
	Index   int    `json:"index"`
	NameB64 string `json:"name_b64"`
	Name    string `json:"name"`
	Size    int64  `json:"size"`
	IsDir   bool   `json:"is_dir"`
	Digest  string `json:"digest,omitempty"`
}

// ToEntry reconstructs a container.Entry with cloned lossless NameBytes.
func (m ManifestMember) ToEntry() (container.Entry, error) {
	raw, err := base64.StdEncoding.DecodeString(m.NameB64)
	if err != nil {
		return container.Entry{}, fmt.Errorf("invalid member %d name encoding: %w", m.Index, err)
	}
	display, _ := domain.FormatPathDisplay(raw)
	return container.Entry{
		Index:     m.Index,
		NameBytes: raw,
		Name:      display,
		Size:      m.Size,
		IsDir:     m.IsDir,
	}, nil
}

// GenerationInfo describes a verified committed generation on disk.
type GenerationInfo struct {
	Key               Key
	Revision          Revision
	Entries           []container.Entry
	TotalPayloadBytes int64
	DiskBytes         int64
	LastAccess        time.Time
}

// CloneEntries returns a deep copy of g.Entries safe from caller mutation.
func (g GenerationInfo) CloneEntries() []container.Entry {
	out := make([]container.Entry, len(g.Entries))
	for i, e := range g.Entries {
		out[i] = e.Clone()
	}
	return out
}

// ReconcileResult summarizes startup reconciliation of the extraction cache root.
type ReconcileResult struct {
	Valid          []GenerationInfo
	RemovedStages  int
	RemovedInvalid int
	Rejected       []string
}

type fsOps struct {
	mkdir     func(root *os.Root, name string, perm fs.FileMode) error
	openWrite func(root *os.Root, name string, perm fs.FileMode) (*os.File, error)
	openRead  func(root *os.Root, name string) (*os.File, error)
	write     func(f *os.File, p []byte) (int, error)
	syncFile  func(f *os.File) error
	closeFile func(f *os.File) error
	syncDir   func(root *os.Root, name string) error
	rename    func(root *os.Root, oldName, newName string) error
	remove    func(root *os.Root, name string) error
	removeAll func(root *os.Root, name string) error
}

func defaultFSOps() fsOps {
	return fsOps{
		mkdir: func(root *os.Root, name string, perm fs.FileMode) error {
			return root.Mkdir(name, perm)
		},
		openWrite: func(root *os.Root, name string, perm fs.FileMode) (*os.File, error) {
			return root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY|syscall.O_NOFOLLOW, perm)
		},
		openRead: func(root *os.Root, name string) (*os.File, error) {
			return root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		},
		write: func(f *os.File, p []byte) (int, error) {
			return f.Write(p)
		},
		syncFile: func(f *os.File) error {
			return f.Sync()
		},
		closeFile: func(f *os.File) error {
			return f.Close()
		},
		syncDir: func(root *os.Root, name string) error {
			d, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
			if err != nil {
				return err
			}
			syncErr := d.Sync()
			closeErr := d.Close()
			if syncErr != nil {
				return syncErr
			}
			return closeErr
		},
		rename: func(root *os.Root, oldName, newName string) error {
			return root.Rename(oldName, newName)
		},
		remove: func(root *os.Root, name string) error {
			return root.Remove(name)
		},
		removeAll: func(root *os.Root, name string) error {
			return root.RemoveAll(name)
		},
	}
}

// Store owns opaque on-disk storage, symlink-safe access, crash-safe staged
// publication, verification, eviction deletion, and restart reconciliation
// beneath ExtractCacheDir.
type Store struct {
	rootDir string
	root    *os.Root
	ops     fsOps

	mu     sync.Mutex
	closed bool
}

// OpenStore validates and opens rootDir using os.Root, rejecting symlinked or
// non-directory extraction roots. It creates rootDir if it does not yet exist.
func OpenStore(rootDir string) (*Store, error) {
	if strings.TrimSpace(rootDir) == "" {
		return nil, fmt.Errorf("%w: directory cannot be empty", ErrInvalidRoot)
	}
	cleaned := filepath.Clean(rootDir)
	if err := ensureSafeRootDir(cleaned); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(cleaned)
	if err != nil {
		return nil, fmt.Errorf("%w: open root %q: %v", ErrInvalidRoot, cleaned, err)
	}
	// Verify root itself is a real directory, not a symlink or special file.
	info, err := os.Lstat(cleaned)
	if err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("%w: lstat root %q: %v", ErrInvalidRoot, cleaned, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		_ = root.Close()
		return nil, fmt.Errorf("%w: %q is not a real directory", ErrInvalidRoot, cleaned)
	}
	return &Store{
		rootDir: cleaned,
		root:    root,
		ops:     defaultFSOps(),
	}, nil
}

// RootDir returns the cleaned absolute or configured root path owned by Store.
func (s *Store) RootDir() string {
	return s.rootDir
}

// Close releases the underlying os.Root handle.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.root.Close()
}

func ensureSafeRootDir(cleaned string) error {
	missing, err := findMissingRootDirs(cleaned)
	if err != nil {
		return err
	}
	for i := len(missing) - 1; i >= 0; i-- {
		dir := missing[i]
		parent := filepath.Dir(dir)
		mkdirErr := os.Mkdir(dir, dirPerm)
		if mkdirErr != nil && !errors.Is(mkdirErr, os.ErrExist) {
			return fmt.Errorf("%w: create directory %q: %v", ErrInvalidRoot, dir, mkdirErr)
		}
		if syncErr := syncOSDir(parent); syncErr != nil {
			if mkdirErr == nil {
				_ = os.Remove(dir)
			}
			return fmt.Errorf("%w: sync parent directory %q: %v", ErrInvalidRoot, parent, syncErr)
		}
	}
	return nil
}

func findMissingRootDirs(cleaned string) ([]string, error) {
	var missing []string
	cur := cleaned
	for {
		info, err := os.Lstat(cur)
		if err == nil {
			return missing, validateExistingRootNode(cleaned, cur, info)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: lstat %q: %v", ErrInvalidRoot, cur, err)
		}
		missing = append(missing, cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			return missing, nil
		}
		cur = parent
	}
}

func validateExistingRootNode(cleaned, cur string, info os.FileInfo) error {
	if info.Mode()&os.ModeSymlink != 0 {
		// Reject symlinked root itself; ancestor symlinks (e.g. macOS /var -> /private/var)
		// are allowed only above the requested root path.
		if cur == cleaned {
			return fmt.Errorf("%w: %q is a symlink", ErrInvalidRoot, cleaned)
		}
		targetInfo, statErr := os.Stat(cur)
		if statErr != nil || !targetInfo.IsDir() {
			return fmt.Errorf("%w: ancestor %q is not a directory", ErrInvalidRoot, cur)
		}
		return nil
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %q is not a real directory", ErrInvalidRoot, cur)
	}
	return nil
}

func syncOSDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func generationParentRel(key Key) string {
	s1, s2 := key.Shards()
	return path.Join(s1, s2)
}

func (s *Store) ensureShardParent(key Key) (string, error) {
	s1, s2 := key.Shards()
	if err := s.ensureDir(s1, ".", dirPerm); err != nil {
		return "", err
	}
	parent := path.Join(s1, s2)
	if err := s.ensureDir(parent, s1, dirPerm); err != nil {
		return "", err
	}
	return parent, nil
}

func (s *Store) ensureDir(rel, parentRel string, perm fs.FileMode) error {
	info, err := s.root.Lstat(rel)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("%w: cache path %q is not a real directory", ErrInvalidRoot, rel)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: lstat %q: %v", ErrInvalidRoot, rel, err)
	}
	mkdirErr := s.ops.mkdir(s.root, rel, perm)
	if mkdirErr != nil && !errors.Is(mkdirErr, os.ErrExist) {
		return fmt.Errorf("extractcache: mkdir %q: %w", rel, mkdirErr)
	}
	if syncErr := s.ops.syncDir(s.root, parentRel); syncErr != nil {
		if mkdirErr == nil {
			_ = s.ops.remove(s.root, rel)
		}
		return fmt.Errorf("extractcache: sync dir %q: %w", parentRel, syncErr)
	}
	info, err = s.root.Lstat(rel)
	if err != nil {
		return fmt.Errorf("%w: lstat created %q: %v", ErrInvalidRoot, rel, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: cache path %q is not a real directory", ErrInvalidRoot, rel)
	}
	return nil
}

// Open verifies and returns metadata for a committed generation matching key.
// It returns ErrCacheMiss when absent and an error wrapping ErrInvalidRoot if
// symlinks or unexpected file types are detected inside the cache path.
func (s *Store) Open(ctx context.Context, key Key) (GenerationInfo, error) {
	if err := ctx.Err(); err != nil {
		return GenerationInfo{}, err
	}
	if err := key.Validate(); err != nil {
		return GenerationInfo{}, err
	}
	s1, s2 := key.Shards()
	if err := s.checkRealDirOrMissing(s1); err != nil {
		return GenerationInfo{}, err
	}
	parent := path.Join(s1, s2)
	if err := s.checkRealDirOrMissing(parent); err != nil {
		return GenerationInfo{}, err
	}
	return s.verifyGeneration(ctx, path.Join(parent, string(key)), key)
}

func (s *Store) checkRealDirOrMissing(rel string) error {
	info, err := s.root.Lstat(rel)
	if errors.Is(err, os.ErrNotExist) {
		return ErrCacheMiss
	}
	if err != nil {
		return fmt.Errorf("%w: lstat %q: %v", ErrInvalidRoot, rel, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: %q is not a real directory", ErrInvalidRoot, rel)
	}
	return nil
}

// checkShardAncestors verifies that both shard directory components exist as
// real non-symlink directories beneath os.Root. It returns os.ErrNotExist when
// either shard is absent and ErrInvalidRoot when a symlink or non-directory is
// encountered.
func (s *Store) checkShardAncestors(key Key) (string, error) {
	s1, s2 := key.Shards()
	if err := s.checkRealDir(s1); err != nil {
		return "", err
	}
	parent := path.Join(s1, s2)
	if err := s.checkRealDir(parent); err != nil {
		return "", err
	}
	return parent, nil
}

func (s *Store) checkRealDir(rel string) error {
	info, err := s.root.Lstat(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return os.ErrNotExist
		}
		return fmt.Errorf("%w: lstat %q: %v", ErrInvalidRoot, rel, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: %q is not a real directory", ErrInvalidRoot, rel)
	}
	return nil
}

func (s *Store) syncParentDir(key Key) error {
	if err := key.Validate(); err != nil {
		return err
	}
	parent, err := s.checkShardAncestors(key)
	if err != nil {
		return err
	}
	if err := s.ops.syncDir(s.root, parent); err != nil {
		return fmt.Errorf("extractcache: sync parent dir %q: %w", parent, err)
	}
	return nil
}

// OpenMember opens the regular file for a positive-size member index of a
// verified generation. It refuses symlinks and verifies exact member length.
func (s *Store) OpenMember(key Key, entry container.Entry) (*os.File, error) {
	if err := key.Validate(); err != nil {
		return nil, err
	}
	if entry.Index < 0 {
		return nil, fmt.Errorf("%w: negative index %d", ErrInvalidMemberIndex, entry.Index)
	}
	if entry.IsDir {
		return nil, fmt.Errorf("%w: index %d is a directory", ErrInvalidMemberIndex, entry.Index)
	}
	if entry.Size <= 0 {
		return nil, fmt.Errorf("%w: index %d has no stored file", ErrInvalidMemberIndex, entry.Index)
	}
	s1, s2 := key.Shards()
	if err := s.checkRealDirOrMissing(s1); err != nil {
		return nil, err
	}
	parent := path.Join(s1, s2)
	if err := s.checkRealDirOrMissing(parent); err != nil {
		return nil, err
	}
	genRel := path.Join(parent, string(key))
	if err := s.checkRealDirOrMissing(genRel); err != nil {
		return nil, err
	}
	memDirRel := path.Join(genRel, membersDirName)
	if err := s.checkRealDirOrMissing(memDirRel); err != nil {
		return nil, err
	}
	fileRel := path.Join(memDirRel, strconv.Itoa(entry.Index))
	info, err := s.root.Lstat(fileRel)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrCacheMiss
	}
	if err != nil {
		return nil, fmt.Errorf("%w: lstat member %q: %v", ErrInvalidRoot, fileRel, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: member %q is not a regular file", ErrInvalidRoot, fileRel)
	}
	if info.Size() != entry.Size {
		return nil, fmt.Errorf("%w: member %d size mismatch (%d != %d)", ErrCacheMiss, entry.Index, info.Size(), entry.Size)
	}
	f, err := s.ops.openRead(s.root, fileRel)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, fmt.Errorf("%w: member %q is a symlink", ErrInvalidRoot, fileRel)
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrCacheMiss
		}
		return nil, fmt.Errorf("extractcache: open member %d: %w", entry.Index, err)
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("extractcache: stat member %d: %w", entry.Index, err)
	}
	if !finfo.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("%w: member %q is not a regular file", ErrInvalidRoot, fileRel)
	}
	if finfo.Size() != entry.Size {
		_ = f.Close()
		return nil, fmt.Errorf("%w: member %d size mismatch (%d != %d)", ErrCacheMiss, entry.Index, finfo.Size(), entry.Size)
	}
	return f, nil
}

// TouchAccess updates the generation directory mtime best-effort so restart
// reconciliation recovers a useful LRU order. Callers must hold a pin on key.
func (s *Store) TouchAccess(key Key, at time.Time) {
	if key.Validate() != nil {
		return
	}
	parent, err := s.checkShardAncestors(key)
	if err != nil {
		return
	}
	rel := path.Join(parent, string(key))
	info, err := s.root.Lstat(rel)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return
	}
	_ = s.root.Chtimes(rel, at, at)
}

// Remove deletes a committed generation directory if all owned shard ancestors
// and the target directory are real directories without symlinks, and syncs
// its parent shard directory.
func (s *Store) Remove(key Key) error {
	if err := key.Validate(); err != nil {
		return err
	}
	parent, err := s.checkShardAncestors(key)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	genRel := path.Join(parent, string(key))
	info, err := s.root.Lstat(genRel)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: lstat %q: %v", ErrInvalidRoot, genRel, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: refuse to remove non-directory or symlink %q", ErrInvalidRoot, genRel)
	}
	if err := s.ensureNoSymlinkInside(genRel); err != nil {
		return err
	}
	if err := s.ops.removeAll(s.root, genRel); err != nil {
		return fmt.Errorf("extractcache: remove generation %s: %w", key, err)
	}
	if err := s.ops.syncDir(s.root, parent); err != nil {
		return fmt.Errorf("extractcache: sync parent dir %q after remove: %w", parent, err)
	}
	return nil
}

func (s *Store) ensureNoSymlinkInside(dirRel string) error {
	type item struct {
		rel   string
		depth int
	}
	const maxDirDepth = 2
	stack := []item{{rel: dirRel, depth: 0}}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		entries, err := s.readDirNames(cur.rel)
		if err != nil {
			return err
		}
		for _, name := range entries {
			child := path.Join(cur.rel, name)
			info, err := s.root.Lstat(child)
			if err != nil {
				return fmt.Errorf("%w: lstat %q: %v", ErrInvalidRoot, child, err)
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: symlink %q inside cache", ErrInvalidRoot, child)
			}
			if info.IsDir() {
				if cur.depth >= maxDirDepth {
					return fmt.Errorf("%w: unexpected nested directory %q", ErrInvalidRoot, child)
				}
				stack = append(stack, item{rel: child, depth: cur.depth + 1})
			}
		}
	}
	return nil
}

// Reconcile inspects the cache tree on startup, cleans owned incomplete stage
// directories, validates committed generations (sorted oldest-to-newest access
// time for LRU seeding), and reports/rejects symlinks or unexpected file types
// without following them or touching external targets.
func (s *Store) Reconcile(ctx context.Context) (ReconcileResult, error) {
	var res ReconcileResult
	var errs []error

	s1Names, err := s.readDirNames(".")
	if err != nil {
		return res, err
	}
	for _, s1 := range s1Names {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if !isHexByte(s1) {
			res.Rejected = append(res.Rejected, s1)
			errs = append(errs, fmt.Errorf("%w: unexpected entry %q in cache root", ErrInvalidRoot, s1))
			continue
		}
		if err := s.reconcileShard1(ctx, s1, &res); err != nil {
			errs = append(errs, err)
		}
	}

	sort.Slice(res.Valid, func(i, j int) bool {
		if !res.Valid[i].LastAccess.Equal(res.Valid[j].LastAccess) {
			return res.Valid[i].LastAccess.Before(res.Valid[j].LastAccess)
		}
		return res.Valid[i].Key < res.Valid[j].Key
	})
	if err := ctx.Err(); err != nil {
		return res, err
	}
	return res, errors.Join(errs...)
}

// hasEntries reports whether the cache root contains at least one entry.
// Used by Service startup to fail closed on a non-empty un-reconciled cache.
func (s *Store) hasEntries() (bool, error) {
	d, err := s.ops.openRead(s.root, ".")
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return false, fmt.Errorf("%w: cache root is a symlink", ErrInvalidRoot)
		}
		return false, fmt.Errorf("extractcache: open cache root: %w", err)
	}
	names, readErr := d.Readdirnames(1)
	closeErr := d.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return false, fmt.Errorf("extractcache: read cache root: %w", readErr)
	}
	if closeErr != nil {
		return false, fmt.Errorf("extractcache: close cache root: %w", closeErr)
	}
	return len(names) > 0, nil
}

func (s *Store) reconcileShard1(ctx context.Context, s1 string, res *ReconcileResult) error {
	info, err := s.root.Lstat(s1)
	if err != nil {
		res.Rejected = append(res.Rejected, s1)
		return fmt.Errorf("%w: lstat shard %q: %v", ErrInvalidRoot, s1, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		res.Rejected = append(res.Rejected, s1)
		return fmt.Errorf("%w: shard %q is not a real directory", ErrInvalidRoot, s1)
	}

	s2Names, err := s.readDirNames(s1)
	if err != nil {
		return err
	}
	var errs []error
	for _, s2 := range s2Names {
		if err := ctx.Err(); err != nil {
			return err
		}
		s2Rel := path.Join(s1, s2)
		if !isHexByte(s2) {
			res.Rejected = append(res.Rejected, s2Rel)
			errs = append(errs, fmt.Errorf("%w: unexpected entry %q in shard %q", ErrInvalidRoot, s2, s1))
			continue
		}
		if err := s.reconcileShard2(ctx, s1, s2, s2Rel, res); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (s *Store) reconcileShard2(ctx context.Context, s1, s2, s2Rel string, res *ReconcileResult) error {
	info, err := s.root.Lstat(s2Rel)
	if err != nil {
		res.Rejected = append(res.Rejected, s2Rel)
		return fmt.Errorf("%w: lstat shard %q: %v", ErrInvalidRoot, s2Rel, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		res.Rejected = append(res.Rejected, s2Rel)
		return fmt.Errorf("%w: shard %q is not a real directory", ErrInvalidRoot, s2Rel)
	}

	names, err := s.readDirNames(s2Rel)
	if err != nil {
		return err
	}
	var errs []error
	modified := false
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		changed, rerr := s.reconcileShardEntry(ctx, s1, s2, path.Join(s2Rel, name), name, res)
		if errors.Is(rerr, context.Canceled) || errors.Is(rerr, context.DeadlineExceeded) {
			return rerr
		}
		if rerr != nil {
			errs = append(errs, rerr)
		}
		if changed {
			modified = true
		}
	}
	if modified {
		if err := s.ops.syncDir(s.root, s2Rel); err != nil {
			errs = append(errs, fmt.Errorf("extractcache: sync shard %q: %w", s2Rel, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Store) reconcileShardEntry(
	ctx context.Context,
	s1, s2, entryRel, name string,
	res *ReconcileResult,
) (bool, error) {
	entryInfo, lerr := s.root.Lstat(entryRel)
	if lerr != nil {
		res.Rejected = append(res.Rejected, entryRel)
		return false, fmt.Errorf("%w: lstat %q: %v", ErrInvalidRoot, entryRel, lerr)
	}
	if entryInfo.Mode()&os.ModeSymlink != 0 || !entryInfo.IsDir() {
		res.Rejected = append(res.Rejected, entryRel)
		return false, fmt.Errorf("%w: unexpected symlink or non-directory %q", ErrInvalidRoot, entryRel)
	}

	if isStageDirName(name) {
		if err := s.removeSafeStageDir(entryRel); err != nil {
			res.Rejected = append(res.Rejected, entryRel)
			return false, err
		}
		res.RemovedStages++
		return true, nil
	}

	key, kerr := ParseKey(name)
	if kerr != nil || !matchesShards(key, s1, s2) {
		res.Rejected = append(res.Rejected, entryRel)
		return false, fmt.Errorf("%w: invalid generation directory %q", ErrInvalidRoot, entryRel)
	}

	genInfo, verr := s.verifyGeneration(ctx, entryRel, key)
	if verr == nil {
		res.Valid = append(res.Valid, genInfo)
		return false, nil
	}
	if errors.Is(verr, context.Canceled) || errors.Is(verr, context.DeadlineExceeded) {
		return false, verr
	}
	if errors.Is(verr, ErrInvalidRoot) {
		res.Rejected = append(res.Rejected, entryRel)
		return false, verr
	}
	if rerr := s.removeVerifiedSafeDir(entryRel); rerr != nil {
		res.Rejected = append(res.Rejected, entryRel)
		return false, rerr
	}
	res.RemovedInvalid++
	return true, nil
}

func (s *Store) removeSafeStageDir(rel string) error {
	if err := s.ensureNoSymlinkInside(rel); err != nil {
		return err
	}
	if err := s.ops.removeAll(s.root, rel); err != nil {
		return fmt.Errorf("extractcache: remove stale stage %q: %w", rel, err)
	}
	return nil
}

func (s *Store) removeVerifiedSafeDir(rel string) error {
	if err := s.ensureNoSymlinkInside(rel); err != nil {
		return err
	}
	if err := s.ops.removeAll(s.root, rel); err != nil {
		return fmt.Errorf("extractcache: remove invalid generation %q: %w", rel, err)
	}
	return nil
}

func (s *Store) readDirNames(rel string) ([]string, error) {
	d, err := s.ops.openRead(s.root, rel)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, fmt.Errorf("%w: %q is a symlink", ErrInvalidRoot, rel)
		}
		return nil, fmt.Errorf("extractcache: open dir %q: %w", rel, err)
	}
	names, readErr := d.Readdirnames(-1)
	closeErr := d.Close()
	if readErr != nil {
		return nil, fmt.Errorf("extractcache: readdir %q: %w", rel, readErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("extractcache: close dir %q: %w", rel, closeErr)
	}
	slices.Sort(names)
	return names, nil
}

func (s *Store) verifyGeneration(ctx context.Context, genRel string, expectedKey Key) (GenerationInfo, error) {
	genStat, err := s.root.Lstat(genRel)
	if errors.Is(err, os.ErrNotExist) {
		return GenerationInfo{}, ErrCacheMiss
	}
	if err != nil {
		return GenerationInfo{}, fmt.Errorf("%w: lstat %q: %v", ErrInvalidRoot, genRel, err)
	}
	if genStat.Mode()&os.ModeSymlink != 0 || !genStat.IsDir() {
		return GenerationInfo{}, fmt.Errorf("%w: %q is not a real directory", ErrInvalidRoot, genRel)
	}

	topNames, err := s.readDirNames(genRel)
	if err != nil {
		return GenerationInfo{}, err
	}
	hasMembersDir, err := validateGenerationTopEntries(genRel, topNames)
	if err != nil {
		return GenerationInfo{}, err
	}

	manifest, manifestSize, err := s.readAndValidateManifest(genRel, expectedKey)
	if err != nil {
		return GenerationInfo{}, err
	}

	entries, expectedFiles, err := validateManifestMembers(&manifest)
	if err != nil {
		return GenerationInfo{}, err
	}

	diskBytes := manifestSize
	memBytes, err := s.verifyMembersDir(ctx, genRel, hasMembersDir, expectedFiles)
	if err != nil {
		return GenerationInfo{}, err
	}
	diskBytes += memBytes

	return GenerationInfo{
		Key:               expectedKey,
		Revision:          manifest.Revision,
		Entries:           entries,
		TotalPayloadBytes: manifest.TotalPayloadBytes,
		DiskBytes:         diskBytes,
		LastAccess:        genStat.ModTime(),
	}, nil
}

func validateGenerationTopEntries(genRel string, names []string) (bool, error) {
	hasManifest := false
	hasMembers := false
	for _, name := range names {
		switch name {
		case manifestFileName:
			hasManifest = true
		case membersDirName:
			hasMembers = true
		default:
			return false, fmt.Errorf("%w: unexpected entry %q in %q", ErrCacheMiss, name, genRel)
		}
	}
	if !hasManifest {
		return false, fmt.Errorf("%w: missing manifest in %q", ErrCacheMiss, genRel)
	}
	return hasMembers, nil
}

func (s *Store) readAndValidateManifest(genRel string, expectedKey Key) (Manifest, int64, error) {
	manifestRel := path.Join(genRel, manifestFileName)
	info, err := s.root.Lstat(manifestRel)
	if errors.Is(err, os.ErrNotExist) {
		return Manifest{}, 0, ErrCacheMiss
	}
	if err != nil {
		return Manifest{}, 0, fmt.Errorf("%w: lstat manifest %q: %v", ErrInvalidRoot, manifestRel, err)
	}
	if !info.Mode().IsRegular() {
		return Manifest{}, 0, fmt.Errorf("%w: manifest %q is not a regular file", ErrInvalidRoot, manifestRel)
	}
	if info.Size() <= 0 || info.Size() > maxManifestBytes {
		return Manifest{}, 0, fmt.Errorf("%w: manifest size %d out of bounds", ErrCacheMiss, info.Size())
	}

	f, err := s.ops.openRead(s.root, manifestRel)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return Manifest{}, 0, fmt.Errorf("%w: manifest %q is a symlink", ErrInvalidRoot, manifestRel)
		}
		return Manifest{}, 0, fmt.Errorf("extractcache: open manifest: %w", err)
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, maxManifestBytes+1))
	closeErr := f.Close()
	if readErr != nil {
		return Manifest{}, 0, fmt.Errorf("extractcache: read manifest: %w", readErr)
	}
	if closeErr != nil {
		return Manifest{}, 0, fmt.Errorf("extractcache: close manifest: %w", closeErr)
	}
	if int64(len(raw)) != info.Size() {
		return Manifest{}, 0, fmt.Errorf("%w: manifest size changed during read", ErrCacheMiss)
	}

	var manifest Manifest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&manifest); err != nil {
		return Manifest{}, 0, fmt.Errorf("%w: corrupt manifest JSON: %v", ErrCacheMiss, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Manifest{}, 0, fmt.Errorf("%w: trailing data in manifest JSON", ErrCacheMiss)
	}
	if manifest.Version != manifestVersion {
		return Manifest{}, 0, fmt.Errorf("%w: unsupported manifest version %d", ErrCacheMiss, manifest.Version)
	}
	if manifest.Key != expectedKey {
		return Manifest{}, 0, fmt.Errorf("%w: manifest key mismatch", ErrCacheMiss)
	}
	derivedKey, err := manifest.Revision.Key()
	if err != nil || derivedKey != expectedKey {
		return Manifest{}, 0, fmt.Errorf("%w: manifest revision key mismatch", ErrCacheMiss)
	}
	normRev, err := manifest.Revision.Normalize()
	if err != nil {
		return Manifest{}, 0, fmt.Errorf("%w: invalid manifest revision", ErrCacheMiss)
	}
	manifest.Revision = normRev
	return manifest, info.Size(), nil
}

func validateManifestMembers(manifest *Manifest) ([]container.Entry, map[string]ManifestMember, error) {
	entries := make([]container.Entry, len(manifest.Members))
	expectedFiles := make(map[string]ManifestMember)
	var totalPayload int64
	for i, m := range manifest.Members {
		if m.Index != i {
			return nil, nil, fmt.Errorf("%w: non-contiguous member index %d at %d", ErrCacheMiss, m.Index, i)
		}
		if m.Size < 0 {
			return nil, nil, fmt.Errorf("%w: negative member %d size", ErrCacheMiss, i)
		}
		entry, err := m.ToEntry()
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %v", ErrCacheMiss, err)
		}
		entries[i] = entry
		if m.IsDir || m.Size == 0 {
			if m.Digest != "" {
				return nil, nil, fmt.Errorf("%w: empty/dir member %d must not carry digest", ErrCacheMiss, i)
			}
			continue
		}
		if _, err := ParseSourceDigest(m.Digest); err != nil {
			return nil, nil, fmt.Errorf("%w: invalid digest for member %d", ErrCacheMiss, i)
		}
		if m.Size > int64(^uint64(0)>>1)-totalPayload {
			return nil, nil, fmt.Errorf("%w: payload size overflow", ErrCacheMiss)
		}
		totalPayload += m.Size
		expectedFiles[strconv.Itoa(i)] = m
	}
	if totalPayload != manifest.TotalPayloadBytes {
		return nil, nil, fmt.Errorf("%w: total payload mismatch (%d != %d)", ErrCacheMiss, totalPayload, manifest.TotalPayloadBytes)
	}
	return entries, expectedFiles, nil
}

func (s *Store) verifyMembersDir(
	ctx context.Context,
	genRel string,
	hasMembersDir bool,
	expectedFiles map[string]ManifestMember,
) (int64, error) {
	if !hasMembersDir {
		if len(expectedFiles) > 0 {
			return 0, fmt.Errorf("%w: missing members directory", ErrCacheMiss)
		}
		return 0, nil
	}
	memDirRel := path.Join(genRel, membersDirName)
	memInfo, err := s.root.Lstat(memDirRel)
	if err != nil {
		return 0, fmt.Errorf("%w: lstat members dir %q: %v", ErrInvalidRoot, memDirRel, err)
	}
	if memInfo.Mode()&os.ModeSymlink != 0 || !memInfo.IsDir() {
		return 0, fmt.Errorf("%w: members path %q is not a real directory", ErrInvalidRoot, memDirRel)
	}
	names, err := s.readDirNames(memDirRel)
	if err != nil {
		return 0, err
	}
	if len(names) != len(expectedFiles) {
		for _, name := range names {
			child := path.Join(memDirRel, name)
			info, lerr := s.root.Lstat(child)
			if lerr == nil && !info.Mode().IsRegular() {
				return 0, fmt.Errorf("%w: unexpected non-regular file or symlink %q", ErrInvalidRoot, child)
			}
		}
		return 0, fmt.Errorf("%w: member file count mismatch (%d != %d)", ErrCacheMiss, len(names), len(expectedFiles))
	}

	var total int64
	buf := make([]byte, verifyChunkSize)
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		want, ok := expectedFiles[name]
		if !ok {
			child := path.Join(memDirRel, name)
			if info, lerr := s.root.Lstat(child); lerr == nil && !info.Mode().IsRegular() {
				return 0, fmt.Errorf("%w: unexpected non-regular file or symlink %q", ErrInvalidRoot, child)
			}
			return 0, fmt.Errorf("%w: unexpected member file %q", ErrCacheMiss, name)
		}
		n, err := s.verifyOneMemberFile(ctx, path.Join(memDirRel, name), want, buf)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

func (s *Store) verifyOneMemberFile(
	ctx context.Context,
	fileRel string,
	want ManifestMember,
	buf []byte,
) (int64, error) {
	info, err := s.root.Lstat(fileRel)
	if err != nil {
		return 0, fmt.Errorf("%w: lstat member %q: %v", ErrInvalidRoot, fileRel, err)
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("%w: member %q is not a regular file", ErrInvalidRoot, fileRel)
	}
	if info.Size() != want.Size {
		return 0, fmt.Errorf("%w: member %d size mismatch (%d != %d)", ErrCacheMiss, want.Index, info.Size(), want.Size)
	}
	f, err := s.ops.openRead(s.root, fileRel)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return 0, fmt.Errorf("%w: member %q is a symlink", ErrInvalidRoot, fileRel)
		}
		return 0, fmt.Errorf("extractcache: open member %d: %w", want.Index, err)
	}
	defer func() { _ = f.Close() }()

	h := xxh3.New()
	var read int64
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		n, rerr := f.Read(buf)
		if n > 0 {
			read += int64(n)
			if read > want.Size {
				return 0, fmt.Errorf("%w: member %d exceeded declared size", ErrCacheMiss, want.Index)
			}
			_, _ = h.Write(buf[:n])
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return 0, fmt.Errorf("extractcache: read member %d: %w", want.Index, rerr)
		}
	}
	if read != want.Size {
		return 0, fmt.Errorf("%w: member %d short read (%d != %d)", ErrCacheMiss, want.Index, read, want.Size)
	}
	gotDigest := SourceDigest(h.Sum128().Bytes()).String()
	if gotDigest != want.Digest {
		return 0, fmt.Errorf("%w: member %d digest mismatch", ErrCacheMiss, want.Index)
	}
	return read, nil
}

func matchesShards(key Key, s1, s2 string) bool {
	k1, k2 := key.Shards()
	return k1 == s1 && k2 == s2
}

func isStageDirName(name string) bool {
	if !strings.HasPrefix(name, stageDirPrefix) {
		return false
	}
	rest := strings.TrimPrefix(name, stageDirPrefix)
	keyPart, noncePart, ok := strings.Cut(rest, "-")
	if !ok {
		return false
	}
	if _, err := ParseKey(keyPart); err != nil {
		return false
	}
	return len(noncePart) >= 16 && isLowerHex(noncePart)
}
