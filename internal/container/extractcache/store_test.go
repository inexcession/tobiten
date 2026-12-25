package extractcache

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
)

func TestStore_OpenRejectsSymlinkAndNonDirRoot(t *testing.T) {
	base := t.TempDir()
	realDir := filepath.Join(base, "real")
	if err := os.Mkdir(realDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	linkDir := filepath.Join(base, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := OpenStore(linkDir); !errors.Is(err, ErrInvalidRoot) {
		t.Fatalf("symlink root err = %v, want ErrInvalidRoot", err)
	}

	regFile := filepath.Join(base, "file")
	if err := os.WriteFile(regFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := OpenStore(regFile); !errors.Is(err, ErrInvalidRoot) {
		t.Fatalf("file root err = %v, want ErrInvalidRoot", err)
	}
	if _, err := OpenStore("   "); !errors.Is(err, ErrInvalidRoot) {
		t.Fatalf("empty root err = %v, want ErrInvalidRoot", err)
	}
}

func TestStore_OpaquePathsDuplicatesAndLosslessNames(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "extract")
	store, err := OpenStore(rootDir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader([]byte("src-payload")), 11)
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	stage, err := store.BeginStage(t.Context(), rev)
	if err != nil {
		t.Fatalf("BeginStage: %v", err)
	}
	defer func() { _ = stage.Abort() }()

	rawBadUTF8 := []byte("bad-\xff-name.png")
	entries := []struct {
		entry container.Entry
		data  []byte
	}{
		{container.Entry{Index: 0, NameBytes: []byte("../escape/dir"), IsDir: true}, nil},
		{container.Entry{Index: 1, NameBytes: []byte("dup.png"), Size: 5}, []byte("first")},
		{container.Entry{Index: 2, NameBytes: []byte("dup.png"), Size: 6}, []byte("second")},
		{container.Entry{Index: 3, NameBytes: []byte("empty.png"), Size: 0}, nil},
		{container.Entry{Index: 4, NameBytes: rawBadUTF8, Size: 3}, []byte("xyz")},
	}
	for _, item := range entries {
		var r io.Reader
		if len(item.data) > 0 {
			r = bytes.NewReader(item.data)
		}
		if _, err := stage.WriteMember(t.Context(), item.entry, r, nil); err != nil {
			t.Fatalf("WriteMember(%d): %v", item.entry.Index, err)
		}
	}
	info, err := stage.Commit(t.Context(), nil)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Verify no member name appears anywhere in the on-disk path hierarchy.
	if err := filepath.WalkDir(rootDir, func(p string, d os.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		rel, _ := filepath.Rel(rootDir, p)
		for _, forbidden := range []string{"dup.png", "empty.png", "escape", "bad-", "cbr"} {
			if strings.Contains(rel, forbidden) {
				t.Errorf("cache path %q leaks forbidden token %q", rel, forbidden)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("walk: %v", err)
	}

	reopened, err := store.Open(t.Context(), info.Key)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if len(reopened.Entries) != len(entries) {
		t.Fatalf("entries len = %d, want %d", len(reopened.Entries), len(entries))
	}
	if !bytes.Equal(reopened.Entries[4].NameBytes, rawBadUTF8) {
		t.Fatalf("non-UTF-8 NameBytes corrupted: got %x, want %x", reopened.Entries[4].NameBytes, rawBadUTF8)
	}

	for _, idx := range []int{1, 2, 4} {
		f, err := store.OpenMember(info.Key, reopened.Entries[idx])
		if err != nil {
			t.Fatalf("OpenMember(%d): %v", idx, err)
		}
		got, err := io.ReadAll(f)
		_ = f.Close()
		if err != nil {
			t.Fatalf("ReadAll(%d): %v", idx, err)
		}
		if !bytes.Equal(got, entries[idx].data) {
			t.Fatalf("member %d bytes = %q, want %q", idx, got, entries[idx].data)
		}
	}

	// Directory and empty members have no stored files and OpenMember rejects them.
	if _, err := store.OpenMember(info.Key, reopened.Entries[0]); !errors.Is(err, ErrInvalidMemberIndex) {
		t.Fatalf("dir OpenMember err = %v, want ErrInvalidMemberIndex", err)
	}
	if _, err := store.OpenMember(info.Key, reopened.Entries[3]); !errors.Is(err, ErrInvalidMemberIndex) {
		t.Fatalf("empty OpenMember err = %v, want ErrInvalidMemberIndex", err)
	}
}

func TestStore_VerificationAndSymlinkIsolation(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "extract")
	secretFile := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(secretFile, []byte("TOP-SECRET"), 0o600); err != nil {
		t.Fatalf("write secret: %v", err)
	}

	store, err := OpenStore(rootDir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	writeOne := func(src string, payload string) GenerationInfo {
		rev, err := ComputeRevision(t.Context(), "cb7", bytes.NewReader([]byte(src)), int64(len(src)))
		if err != nil {
			t.Fatalf("ComputeRevision: %v", err)
		}
		st, err := store.BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatalf("BeginStage: %v", err)
		}
		if _, err := st.WriteMember(t.Context(), container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: int64(len(payload))}, strings.NewReader(payload), nil); err != nil {
			t.Fatalf("WriteMember: %v", err)
		}
		info, err := st.Commit(t.Context(), nil)
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		return info
	}

	// Corrupt payload triggers ErrCacheMiss.
	corrupt := writeOne("corrupt-src", "abcdef")
	s1, s2 := corrupt.Key.Shards()
	memberPath := filepath.Join(rootDir, s1, s2, string(corrupt.Key), membersDirName, "0")
	if err := os.WriteFile(memberPath, []byte("abcdeX"), 0o600); err != nil {
		t.Fatalf("corrupt member: %v", err)
	}
	if _, err := store.Open(t.Context(), corrupt.Key); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("corrupt Open err = %v, want ErrCacheMiss", err)
	}

	// Extra member file triggers ErrCacheMiss.
	extra := writeOne("extra-src", "hello")
	s1, s2 = extra.Key.Shards()
	extraPath := filepath.Join(rootDir, s1, s2, string(extra.Key), membersDirName, "99")
	if err := os.WriteFile(extraPath, []byte("junk"), 0o600); err != nil {
		t.Fatalf("write extra: %v", err)
	}
	if _, err := store.Open(t.Context(), extra.Key); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("extra file Open err = %v, want ErrCacheMiss", err)
	}

	// Symlink member is rejected without reading target.
	sym := writeOne("symlink-src", "0123456789")
	s1, s2 = sym.Key.Shards()
	symMember := filepath.Join(rootDir, s1, s2, string(sym.Key), membersDirName, "0")
	if err := os.Remove(symMember); err != nil {
		t.Fatalf("remove member: %v", err)
	}
	if err := os.Symlink(secretFile, symMember); err != nil {
		t.Fatalf("symlink member: %v", err)
	}
	if _, err := store.Open(t.Context(), sym.Key); !errors.Is(err, ErrInvalidRoot) {
		t.Fatalf("symlink Open err = %v, want ErrInvalidRoot", err)
	}
	if _, err := store.OpenMember(sym.Key, sym.Entries[0]); !errors.Is(err, ErrInvalidRoot) {
		t.Fatalf("symlink OpenMember err = %v, want ErrInvalidRoot", err)
	}

	// Plant a symlinked generation directory pointing outside root, plus a real stale stage and a valid gen.
	valid := writeOne("valid-src", "good-data")
	otherRev, _ := ComputeRevision(t.Context(), "cb7", bytes.NewReader([]byte("sym-gen")), 7)
	otherKey, _ := otherRev.Key()
	os1, os2 := otherKey.Shards()
	outsideGenDir := filepath.Join(t.TempDir(), "outside-gen")
	if err := os.Mkdir(outsideGenDir, 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outsideGenDir, "keep.txt"), []byte("keep"), 0o600); err != nil {
		t.Fatalf("write keep: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(rootDir, os1, os2), 0o755); err != nil {
		t.Fatalf("mkdir shards: %v", err)
	}
	if err := os.Symlink(outsideGenDir, filepath.Join(rootDir, os1, os2, string(otherKey))); err != nil {
		t.Fatalf("symlink gen: %v", err)
	}

	staleStage := filepath.Join(rootDir, os1, os2, stageDirPrefix+string(valid.Key)+"-0123456789abcdef")
	if err := os.Mkdir(staleStage, 0o700); err != nil {
		t.Fatalf("mkdir stale stage: %v", err)
	}

	// Reconcile cleans stale stage + invalid generations, preserves valid, rejects symlinks, and never touches outsideGenDir.
	rec, err := store.Reconcile(t.Context())
	if !errors.Is(err, ErrInvalidRoot) {
		t.Fatalf("Reconcile err = %v, want ErrInvalidRoot", err)
	}
	if rec.RemovedStages != 1 {
		t.Errorf("RemovedStages = %d, want 1", rec.RemovedStages)
	}
	if rec.RemovedInvalid != 2 {
		t.Errorf("RemovedInvalid = %d, want 2 (corrupt + extra)", rec.RemovedInvalid)
	}
	if len(rec.Valid) != 1 || rec.Valid[0].Key != valid.Key {
		t.Fatalf("Valid = %+v, want only %s", rec.Valid, valid.Key)
	}
	if len(rec.Rejected) < 2 {
		t.Errorf("Rejected = %v, expected symlink member and symlink gen", rec.Rejected)
	}
	if got, err := os.ReadFile(filepath.Join(outsideGenDir, "keep.txt")); err != nil || string(got) != "keep" {
		t.Fatalf("outside target modified: got=%q err=%v", got, err)
	}
	if got, err := os.ReadFile(secretFile); err != nil || string(got) != "TOP-SECRET" {
		t.Fatalf("secret target modified: got=%q err=%v", got, err)
	}
}

func TestStore_ReconcileAccessOrder(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "extract")
	store, err := OpenStore(rootDir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	keys := make([]Key, 3)
	base := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	for i := range 3 {
		src := "archive-" + strconv.Itoa(i)
		rev, _ := ComputeRevision(t.Context(), "cbr", bytes.NewReader([]byte(src)), int64(len(src)))
		st, err := store.BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatalf("BeginStage: %v", err)
		}
		if _, err := st.WriteMember(t.Context(), container.Entry{Index: 0, NameBytes: []byte("a.png"), Size: 4}, strings.NewReader("data"), nil); err != nil {
			t.Fatalf("WriteMember: %v", err)
		}
		info, err := st.Commit(t.Context(), nil)
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		keys[i] = info.Key
	}
	// Make order oldest->newest: keys[2], keys[0], keys[1].
	store.TouchAccess(keys[2], base.Add(1*time.Minute))
	store.TouchAccess(keys[0], base.Add(2*time.Minute))
	store.TouchAccess(keys[1], base.Add(3*time.Minute))

	rec, err := store.Reconcile(t.Context())
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(rec.Valid) != 3 {
		t.Fatalf("Valid len = %d, want 3", len(rec.Valid))
	}
	want := []Key{keys[2], keys[0], keys[1]}
	for i, k := range want {
		if rec.Valid[i].Key != k {
			t.Errorf("Valid[%d] = %s, want %s", i, rec.Valid[i].Key, k)
		}
	}
}

func TestReviewEvictionRefusesSymlinkAncestor(t *testing.T) {
	rootDir := filepath.Join(t.TempDir(), "extract")
	store, err := OpenStore(rootDir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader([]byte("ancestor-sym")), 12)
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	st, err := store.BeginStage(t.Context(), rev)
	if err != nil {
		t.Fatalf("BeginStage: %v", err)
	}
	if _, err := st.WriteMember(t.Context(), container.Entry{Index: 0, NameBytes: []byte("1.png"), Size: 5}, strings.NewReader("hello"), nil); err != nil {
		t.Fatalf("WriteMember: %v", err)
	}
	info, err := st.Commit(t.Context(), nil)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}

	s1, s2 := info.Key.Shards()
	// Case 1: first shard renamed within root and replaced by relative symlink.
	movedS1 := filepath.Join(rootDir, "moved-shard1")
	origS1 := filepath.Join(rootDir, s1)
	if err := os.Rename(origS1, movedS1); err != nil {
		t.Fatalf("rename s1: %v", err)
	}
	if err := os.Symlink("moved-shard1", origS1); err != nil {
		t.Fatalf("symlink s1: %v", err)
	}
	targetGen := filepath.Join(movedS1, s2, string(info.Key))
	if err := store.Remove(info.Key); !errors.Is(err, ErrInvalidRoot) {
		t.Fatalf("Remove with symlinked s1 err = %v, want ErrInvalidRoot", err)
	}
	if _, err := os.Stat(filepath.Join(targetGen, manifestFileName)); err != nil {
		t.Fatalf("same-root symlink target was damaged: %v", err)
	}
	store.TouchAccess(info.Key, time.Now().Add(time.Hour))

	// Restore s1, then replace s2 with a symlink pointing outside the cache root.
	if err := os.Remove(origS1); err != nil {
		t.Fatalf("remove symlink s1: %v", err)
	}
	if err := os.Rename(movedS1, origS1); err != nil {
		t.Fatalf("restore s1: %v", err)
	}
	outsideS2 := filepath.Join(t.TempDir(), "outside-s2")
	origS2 := filepath.Join(origS1, s2)
	if err := os.Rename(origS2, outsideS2); err != nil {
		t.Fatalf("rename s2 outside: %v", err)
	}
	if err := os.Symlink(outsideS2, origS2); err != nil {
		t.Fatalf("symlink s2 outside: %v", err)
	}
	if err := store.Remove(info.Key); !errors.Is(err, ErrInvalidRoot) {
		t.Fatalf("Remove with outside symlinked s2 err = %v, want ErrInvalidRoot", err)
	}
	if _, err := os.Stat(filepath.Join(outsideS2, string(info.Key), manifestFileName)); err != nil {
		t.Fatalf("outside symlink target was damaged: %v", err)
	}

	// Restore real directory and confirm normal eviction still succeeds.
	if err := os.Remove(origS2); err != nil {
		t.Fatalf("remove symlink s2: %v", err)
	}
	if err := os.Rename(outsideS2, origS2); err != nil {
		t.Fatalf("restore s2: %v", err)
	}
	if err := store.Remove(info.Key); err != nil {
		t.Fatalf("normal Remove after restore: %v", err)
	}
	if _, err := store.Open(t.Context(), info.Key); !errors.Is(err, ErrCacheMiss) {
		t.Fatalf("Open after Remove = %v, want ErrCacheMiss", err)
	}
}
