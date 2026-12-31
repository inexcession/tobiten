package extractcache

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/zeebo/xxh3"
)

func TestPublication_SameDirOrderAndInjectedFailures(t *testing.T) {
	injected := errors.New("injected io failure")
	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader([]byte("src")), 3)
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	key, _ := rev.Key()

	t.Run("durable publication ordering and same-parent rename", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		store, err := OpenStore(rootDir)
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer func() { _ = store.Close() }()

		var trace []string
		var renamedOld, renamedNew string
		orig := store.ops
		store.ops.syncFile = func(f *os.File) error {
			trace = append(trace, "syncFile:"+filepath.Base(f.Name()))
			return orig.syncFile(f)
		}
		store.ops.syncDir = func(root *os.Root, name string) error {
			trace = append(trace, "syncDir:"+name)
			return orig.syncDir(root, name)
		}
		store.ops.rename = func(root *os.Root, oldName, newName string) error {
			renamedOld, renamedNew = oldName, newName
			trace = append(trace, "rename")
			return orig.rename(root, oldName, newName)
		}

		st, err := store.BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatalf("BeginStage: %v", err)
		}
		if _, err := st.WriteMember(t.Context(), container.Entry{Index: 0, NameBytes: []byte("p1.png"), Size: 4}, strings.NewReader("page"), nil); err != nil {
			t.Fatalf("WriteMember: %v", err)
		}
		if _, err := st.Commit(t.Context(), nil); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		if filepath.Dir(renamedOld) != filepath.Dir(renamedNew) {
			t.Fatalf("rename not same-parent: %q -> %q", renamedOld, renamedNew)
		}
		// Ensure syncFile(0), syncFile(manifest.json), syncDir(members), syncDir(stage), rename, syncDir(parent) order.
		renameIdx := -1
		parentSyncIdx := -1
		parentRel := generationParentRel(key)
		for i, ev := range trace {
			if ev == "rename" {
				renameIdx = i
			}
			if renameIdx >= 0 && ev == "syncDir:"+parentRel {
				parentSyncIdx = i
			}
		}
		if renameIdx < 0 || parentSyncIdx <= renameIdx {
			t.Fatalf("expected parent syncDir after rename, trace=%v", trace)
		}
		// Ensure manifest and member files were synced before rename.
		var syncedMember, syncedManifest bool
		for _, ev := range trace[:renameIdx] {
			if ev == "syncFile:0" {
				syncedMember = true
			}
			if ev == "syncFile:manifest.json" {
				syncedManifest = true
			}
		}
		if !syncedMember || !syncedManifest {
			t.Fatalf("missing file fsync before rename: member=%v manifest=%v trace=%v", syncedMember, syncedManifest, trace)
		}
	})

	cases := []struct {
		name      string
		setupFail func(store *Store)
		expectHit bool
	}{
		{
			name: "short write member",
			setupFail: func(store *Store) {
				store.ops.write = func(f *os.File, p []byte) (int, error) {
					return 0, injected
				}
			},
		},
		{
			name: "sync member file failure",
			setupFail: func(store *Store) {
				store.ops.syncFile = func(f *os.File) error {
					if filepath.Base(f.Name()) == "0" {
						return injected
					}
					return f.Sync()
				}
			},
		},
		{
			name: "sync manifest failure",
			setupFail: func(store *Store) {
				store.ops.syncFile = func(f *os.File) error {
					if filepath.Base(f.Name()) == manifestFileName {
						return injected
					}
					return f.Sync()
				}
			},
		},
		{
			name: "sync stage dir failure",
			setupFail: func(store *Store) {
				orig := store.ops.syncDir
				store.ops.syncDir = func(root *os.Root, name string) error {
					if strings.Contains(name, stageDirPrefix) && !strings.HasSuffix(name, "/"+membersDirName) {
						return injected
					}
					return orig(root, name)
				}
			},
		},
		{
			name: "rename failure",
			setupFail: func(store *Store) {
				store.ops.rename = func(root *os.Root, oldName, newName string) error {
					return injected
				}
			},
		},
		{
			name: "parent dir sync failure returns error",
			setupFail: func(store *Store) {
				orig := store.ops.syncDir
				store.ops.syncDir = func(root *os.Root, name string) error {
					if name == generationParentRel(key) {
						return injected
					}
					return orig(root, name)
				}
			},
			expectHit: true, // rename completed; caller still gets error
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rootDir := filepath.Join(t.TempDir(), "extract")
			store, err := OpenStore(rootDir)
			if err != nil {
				t.Fatalf("OpenStore: %v", err)
			}
			defer func() { _ = store.Close() }()

			st, err := store.BeginStage(t.Context(), rev)
			if err != nil {
				t.Fatalf("BeginStage: %v", err)
			}
			tc.setupFail(store)

			_, werr := st.WriteMember(t.Context(), container.Entry{Index: 0, NameBytes: []byte("a.png"), Size: 4}, strings.NewReader("data"), nil)
			var cerr error
			if werr == nil {
				_, cerr = st.Commit(t.Context(), nil)
			}
			_ = st.Abort()

			gotErr := werr
			if gotErr == nil {
				gotErr = cerr
			}
			if !errors.Is(gotErr, injected) {
				t.Fatalf("error = %v, want injected error", gotErr)
			}

			_, openErr := store.Open(t.Context(), key)
			if tc.expectHit {
				if openErr != nil {
					t.Fatalf("expected valid generation after post-rename sync failure, got %v", openErr)
				}
			} else if !errors.Is(openErr, ErrCacheMiss) {
				t.Fatalf("Open after failure = %v, want ErrCacheMiss", openErr)
			}
		})
	}

	t.Run("short reader and cancelled write publish nothing", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		store, err := OpenStore(rootDir)
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer func() { _ = store.Close() }()

		st, err := store.BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatalf("BeginStage: %v", err)
		}
		if _, err := st.WriteMember(t.Context(), container.Entry{Index: 0, NameBytes: []byte("a.png"), Size: 10}, strings.NewReader("short"), nil); !errors.Is(err, container.ErrCorrupt) {
			t.Fatalf("short reader err = %v, want ErrCorrupt", err)
		}
		_ = st.Abort()

		st2, err := store.BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatalf("BeginStage 2: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := st2.WriteMember(ctx, container.Entry{Index: 0, NameBytes: []byte("a.png"), Size: 4}, io.LimitReader(strings.NewReader("data"), 4), nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel err = %v, want context.Canceled", err)
		}
		_ = st2.Abort()

		if _, err := store.Open(t.Context(), key); !errors.Is(err, ErrCacheMiss) {
			t.Fatalf("Open err = %v, want ErrCacheMiss", err)
		}
	})
}

type panicReader struct{}

func (panicReader) Read([]byte) (int, error) {
	panic("synthetic member read panic")
}

func TestPublication_PanicDuringMemberReadAndManifestWriteCleansUp(t *testing.T) {
	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader([]byte("panic-pub")), 9)
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	key, _ := rev.Key()

	t.Run("member read panic closes file and removes partial member", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		store, err := OpenStore(rootDir)
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer func() { _ = store.Close() }()

		var closed, removed int
		orig := store.ops
		store.ops.closeFile = func(f *os.File) error {
			if filepath.Base(f.Name()) == "0" {
				closed++
			}
			return orig.closeFile(f)
		}
		store.ops.remove = func(root *os.Root, name string) error {
			if strings.HasSuffix(name, "/"+membersDirName+"/0") {
				removed++
			}
			return orig.remove(root, name)
		}

		st, err := store.BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatalf("BeginStage: %v", err)
		}
		var rec any
		func() {
			defer func() { rec = recover() }()
			_, _ = st.WriteMember(t.Context(), container.Entry{Index: 0, NameBytes: []byte("a.png"), Size: 4}, panicReader{}, nil)
		}()
		if rec == nil {
			t.Fatal("expected panic from member reader")
		}
		if closed != 1 || removed != 1 {
			t.Fatalf("closed=%d removed=%d, want 1 and 1", closed, removed)
		}
		if err := st.Abort(); err != nil {
			t.Fatalf("Abort after panic: %v", err)
		}
		if _, err := store.Open(t.Context(), key); !errors.Is(err, ErrCacheMiss) {
			t.Fatalf("Open err = %v, want ErrCacheMiss", err)
		}
	})

	t.Run("manifest write panic closes file and removes partial manifest", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		store, err := OpenStore(rootDir)
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer func() { _ = store.Close() }()

		st, err := store.BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatalf("BeginStage: %v", err)
		}
		if _, err := st.WriteMember(t.Context(), container.Entry{Index: 0, NameBytes: []byte("a.png"), Size: 4}, strings.NewReader("data"), nil); err != nil {
			t.Fatalf("WriteMember: %v", err)
		}

		var closed, removed int
		orig := store.ops
		store.ops.write = func(f *os.File, p []byte) (int, error) {
			if filepath.Base(f.Name()) == manifestFileName {
				panic("synthetic manifest write panic")
			}
			return orig.write(f, p)
		}
		store.ops.closeFile = func(f *os.File) error {
			if filepath.Base(f.Name()) == manifestFileName {
				closed++
			}
			return orig.closeFile(f)
		}
		store.ops.remove = func(root *os.Root, name string) error {
			if strings.HasSuffix(name, "/"+manifestFileName) {
				removed++
			}
			return orig.remove(root, name)
		}

		var rec any
		func() {
			defer func() { rec = recover() }()
			_, _ = st.Commit(t.Context(), nil)
		}()
		if rec == nil {
			t.Fatal("expected panic from manifest write")
		}
		if closed != 1 || removed != 1 {
			t.Fatalf("manifest closed=%d removed=%d, want 1 and 1", closed, removed)
		}
		if err := st.Abort(); err != nil {
			t.Fatalf("Abort after manifest panic: %v", err)
		}
		if _, err := store.Open(t.Context(), key); !errors.Is(err, ErrCacheMiss) {
			t.Fatalf("Open err = %v, want ErrCacheMiss", err)
		}
	})
}

func TestPublication_DirectBeginStagePanicAndResolveRenameStatus(t *testing.T) {
	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader([]byte("pub-attempt2")), 12)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := rev.Key()

	t.Run("direct BeginStage panic after mkdir removes stage dir", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		store, err := OpenStore(rootDir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.Close() }()

		origMkdir := store.ops.mkdir
		store.ops.mkdir = func(root *os.Root, name string, perm fs.FileMode) error {
			err := origMkdir(root, name, perm)
			if err == nil && strings.HasPrefix(filepath.Base(name), stageDirPrefix) {
				panic("synthetic mkdir panic")
			}
			return err
		}
		var rec any
		func() {
			defer func() { rec = recover() }()
			_, _ = store.BeginStage(t.Context(), rev)
		}()
		if rec == nil {
			t.Fatal("expected panic from BeginStage")
		}
		entries, err := fs.ReadDir(store.root.FS(), generationParentRel(key))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), stageDirPrefix) {
				t.Fatalf("leftover stage dir %s after direct BeginStage panic", e.Name())
			}
		}
	})

	t.Run("resolveRenameStatus distinguishes all four states", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		store, err := OpenStore(rootDir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.Close() }()

		st, err := store.BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatal(err)
		}
		if status, _ := st.resolveRenameStatus(); status != renameNotAttempted {
			t.Fatalf("initial status = %v, want renameNotAttempted", status)
		}

		// Simulate attempted rename that did not move stageRel.
		st.renameAttempted = true
		st.diskBytes = 123
		st.renamePreInfo, err = store.root.Lstat(st.stageRel)
		if err != nil {
			t.Fatal(err)
		}
		if status, _ := st.resolveRenameStatus(); status != renameNotPublished {
			t.Fatalf("pre-rename status = %v, want renameNotPublished", status)
		}

		// Real rename confirms same inode and matching manifest at finalRel.
		rawManifest := []byte(`{"version":1}`)
		if err := st.writeManifest(rawManifest); err != nil {
			t.Fatal(err)
		}
		st.hasManifestSum = true
		st.renameManifestSum = xxh3.Hash128(rawManifest)
		if err := store.ops.rename(store.root, st.stageRel, st.finalRel); err != nil {
			t.Fatal(err)
		}
		if status, disk := st.resolveRenameStatus(); status != renameConfirmed || disk != 123 {
			t.Fatalf("confirmed status = (%v, %d), want (renameConfirmed, 123)", status, disk)
		}

		// Unrelated occupied finalRel with vanished stageRel yields renameAmbiguous.
		st2, err := store.BeginStage(t.Context(), rev)
		if err != nil {
			t.Fatal(err)
		}
		st2.renameAttempted = true
		st2.diskBytes = 456
		st2.renamePreInfo, err = store.root.Lstat(st2.stageRel)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.root.RemoveAll(st2.stageRel); err != nil {
			t.Fatal(err)
		}
		if status, disk := st2.resolveRenameStatus(); status != renameAmbiguous || disk != 456 {
			t.Fatalf("ambiguous status = (%v, %d), want (renameAmbiguous, 456)", status, disk)
		}

		// Once finalRel is also removed under verified shard ancestors, absence is confirmed.
		if err := store.root.RemoveAll(st2.finalRel); err != nil {
			t.Fatal(err)
		}
		if status, disk := st2.resolveRenameStatus(); status != renameAbsent || disk != 0 {
			t.Fatalf("absent status = (%v, %d), want (renameAbsent, 0)", status, disk)
		}
	})

	t.Run("direct BeginStage EEXIST collision preserves existing stage directory", func(t *testing.T) {
		rootDir := filepath.Join(t.TempDir(), "extract")
		store, err := OpenStore(rootDir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.Close() }()

		origMkdir := store.ops.mkdir
		var occupied string
		store.ops.mkdir = func(root *os.Root, name string, perm fs.FileMode) error {
			if strings.HasPrefix(filepath.Base(name), stageDirPrefix) {
				occupied = name
				if err := origMkdir(root, name, perm); err != nil {
					return err
				}
				if err := root.WriteFile(filepath.Join(name, "keep.txt"), []byte("other owner"), 0o600); err != nil {
					return err
				}
				return origMkdir(root, name, perm)
			}
			return origMkdir(root, name, perm)
		}
		st, err := store.BeginStage(t.Context(), rev)
		if st != nil || !errors.Is(err, os.ErrExist) {
			t.Fatalf("BeginStage = (%v, %v), want (nil, os.ErrExist)", st, err)
		}
		data, err := store.root.ReadFile(filepath.Join(occupied, "keep.txt"))
		if err != nil || string(data) != "other owner" {
			t.Fatalf("existing stage removed or altered: %q err=%v", data, err)
		}
	})
}

func TestPublication_CloseOwnedFileFallback(t *testing.T) {
	openTemp := func(t *testing.T) (*StagedGeneration, *os.File) {
		t.Helper()
		store, err := OpenStore(filepath.Join(t.TempDir(), "extract"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		f, err := os.CreateTemp(t.TempDir(), "owned-*")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return &StagedGeneration{store: store}, f
	}

	t.Run("panic before actual close closes file and propagates panic", func(t *testing.T) {
		g, f := openTemp(t)
		var calls int
		g.store.ops.closeFile = func(*os.File) error {
			calls++
			panic("before close")
		}
		var rec any
		func() {
			defer func() { rec = recover() }()
			_ = g.closeOwnedFile(f)
		}()
		if rec == nil || calls != 1 {
			t.Fatalf("rec=%v calls=%d, want panic and 1 call", rec, calls)
		}
		if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("expected file closed on pre-close panic, stat err=%v", err)
		}
	})

	t.Run("panic after actual close propagates panic without failing", func(t *testing.T) {
		g, f := openTemp(t)
		var calls int
		origClose := g.store.ops.closeFile
		g.store.ops.closeFile = func(file *os.File) error {
			calls++
			if err := origClose(file); err != nil {
				return err
			}
			panic("after close")
		}
		var rec any
		func() {
			defer func() { rec = recover() }()
			_ = g.closeOwnedFile(f)
		}()
		if rec == nil || calls != 1 {
			t.Fatalf("rec=%v calls=%d, want panic and 1 call", rec, calls)
		}
		if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("expected file closed on post-close panic, stat err=%v", err)
		}
	})

	t.Run("normal error without closing still closes file and preserves error", func(t *testing.T) {
		g, f := openTemp(t)
		sentinel := errors.New("callback close error")
		var calls int
		g.store.ops.closeFile = func(*os.File) error {
			calls++
			return sentinel
		}
		err := g.closeOwnedFile(f)
		if !errors.Is(err, sentinel) || calls != 1 {
			t.Fatalf("err=%v calls=%d, want sentinel and 1 call", err, calls)
		}
		if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("expected file closed on callback error, stat err=%v", err)
		}
	})

	t.Run("normal success invokes callback once and closes file", func(t *testing.T) {
		g, f := openTemp(t)
		var calls int
		origClose := g.store.ops.closeFile
		g.store.ops.closeFile = func(file *os.File) error {
			calls++
			return origClose(file)
		}
		if err := g.closeOwnedFile(f); err != nil || calls != 1 {
			t.Fatalf("err=%v calls=%d, want nil and 1 call", err, calls)
		}
		if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("expected file closed on success, stat err=%v", err)
		}
	})
}
