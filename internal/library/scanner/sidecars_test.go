package scanner

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/domain"
)

func writeTestFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func makeMinimalCBZBytes(t *testing.T, comicInfoXML string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	if w, err := zw.Create("001.png"); err != nil {
		t.Fatal(err)
	} else if _, err := w.Write([]byte("\x89PNG\r\n\x1a\n")); err != nil {
		t.Fatal(err)
	}
	if comicInfoXML != "" {
		if w, err := zw.Create("ComicInfo.xml"); err != nil {
			t.Fatal(err)
		} else if _, err := w.Write([]byte(comicInfoXML)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestDirSidecarIndex_AllTypesAndExactRawStemOwnership(t *testing.T) {
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "BookA.cbz"), makeMinimalCBZBytes(t, ""))
	writeTestFile(t, filepath.Join(dir, "BookA.opf"), []byte(`<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>BookA Title</dc:title></metadata></package>`))
	writeTestFile(t, filepath.Join(dir, "BookA.ComicInfo.xml"), []byte(`<ComicInfo><Series>Alpha</Series><Title>CI Title</Title></ComicInfo>`))
	writeTestFile(t, filepath.Join(dir, "BookA.xml"), []byte(`<ComicInfo><Series>Alpha</Series><Summary>XML Summary</Summary></ComicInfo>`))
	writeTestFile(t, filepath.Join(dir, "BookA.jpg"), []byte("img-a"))
	writeTestFile(t, filepath.Join(dir, "cover.jpg"), []byte("folder-cover"))
	writeTestFile(t, filepath.Join(dir, "poster.png"), []byte("folder-poster"))
	writeTestFile(t, filepath.Join(dir, "folder.webp"), []byte("folder-thumb"))
	writeTestFile(t, filepath.Join(dir, "series.json"), []byte(`{"metadata":{"name":"Alpha","publisher":"Pub"}}`))
	// Non-ComicInfo XML must be silently ignored.
	writeTestFile(t, filepath.Join(dir, "BookB.cbz"), makeMinimalCBZBytes(t, ""))
	writeTestFile(t, filepath.Join(dir, "BookB.xml"), []byte(`<note><to>reader</to></note>`))
	// Generic sole-book files must NOT be assigned in a multi-book directory.
	writeTestFile(t, filepath.Join(dir, "ComicInfo.xml"), []byte(`<ComicInfo><Series>Generic</Series></ComicInfo>`))
	writeTestFile(t, filepath.Join(dir, "metadata.opf"), []byte(`<?xml version="1.0"?><package xmlns="http://www.idpf.org/2007/opf" version="2.0"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Generic</dc:title></metadata></package>`))

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	idx := buildDirSidecarIndex(nil, []byte(dir), entries, [][]byte{[]byte(".cbz")}, nil)

	bA := idx.collectForAsset(domain.NewPathIdentity([]byte("BookA.cbz")), KnownSidecarState{})
	if !bA.DirComplete || bA.DirMediaCount != 2 {
		t.Fatalf("unexpected bundle dir info: complete=%v count=%d", bA.DirComplete, bA.DirMediaCount)
	}
	metaSlotsA := make([]string, 0, len(bA.Metadata))
	for _, obs := range bA.Metadata {
		if obs.Status != SidecarStatusPresent {
			t.Fatalf("expected present for %s, got %s (%s)", obs.Slot, obs.Status, obs.Reason)
		}
		metaSlotsA = append(metaSlotsA, obs.Slot)
	}
	wantA := []string{"comicinfo_base", "comicinfo_xml", "mylar", "opf_base"}
	if !slices.Equal(metaSlotsA, wantA) {
		t.Fatalf("BookA metadata slots = %v, want %v", metaSlotsA, wantA)
	}

	// Verify basename artwork vs folder artwork classification.
	artScopes := make(map[string]ArtworkScope)
	for _, art := range bA.Artwork {
		artScopes[art.Slot] = art.ArtworkScope
	}
	if artScopes["artwork_book"] != ArtworkScopeBook ||
		artScopes["artwork_folder:cover"] != ArtworkScopeFolder ||
		artScopes["artwork_folder:poster"] != ArtworkScopeFolder ||
		artScopes["artwork_folder:folder"] != ArtworkScopeFolder {
		t.Fatalf("unexpected artwork scopes: %+v", artScopes)
	}

	// BookB must NOT see BookA's sidecars, non-ComicInfo XML, or multi-book generic files.
	bB := idx.collectForAsset(domain.NewPathIdentity([]byte("BookB.cbz")), KnownSidecarState{})
	metaSlotsB := make([]string, 0, len(bB.Metadata))
	for _, obs := range bB.Metadata {
		metaSlotsB = append(metaSlotsB, obs.Slot)
	}
	if !slices.Equal(metaSlotsB, []string{"mylar"}) {
		t.Fatalf("BookB metadata slots = %v, want [mylar]", metaSlotsB)
	}

	// When BookA previously owned comicinfo_generic, becoming multi-book marks it indeterminate.
	prevGeneric := KnownSidecarState{
		HasState: true,
		Slots: map[string]KnownSidecarSlot{
			"comicinfo_generic": {Kind: SidecarKindComicInfoGeneric, RelPathBytes: []byte("ComicInfo.xml"), Status: SidecarStatusPresent},
		},
	}
	bAAmbig := idx.collectForAsset(domain.NewPathIdentity([]byte("BookA.cbz")), prevGeneric)
	foundIndet := false
	for _, obs := range bAAmbig.Metadata {
		if obs.Slot == "comicinfo_generic" {
			foundIndet = obs.Status == SidecarStatusIndeterminate && obs.Reason == "ambiguous_generic_owner"
		}
	}
	if !foundIndet {
		t.Fatalf("expected ambiguous_generic_owner indeterminate observation, got %+v", bAAmbig.Metadata)
	}
}

func TestDirSidecarIndex_CoverBasenameAndFolderSeparate(t *testing.T) {
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "cover.cbz"), makeMinimalCBZBytes(t, ""))
	writeTestFile(t, filepath.Join(dir, "cover.jpg"), []byte("cover-img"))

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	idx := buildDirSidecarIndex(nil, []byte(dir), entries, [][]byte{[]byte(".cbz")}, nil)
	b := idx.collectForAsset(domain.NewPathIdentity([]byte("cover.cbz")), KnownSidecarState{})
	var hasBook, hasFolder bool
	for _, a := range b.Artwork {
		if a.Slot == "artwork_book" && a.ArtworkScope == ArtworkScopeBook {
			hasBook = true
		}
		if a.Slot == "artwork_folder:cover" && a.ArtworkScope == ArtworkScopeFolder {
			hasFolder = true
		}
	}
	if !hasBook || !hasFolder {
		t.Fatalf("expected both book and folder artwork classifications for cover.cbz+cover.jpg, got %+v", b.Artwork)
	}
}

func TestDirSidecarIndex_SafetyIndeterminateAndSameSizeReplace(t *testing.T) {
	base := t.TempDir()
	outside := filepath.Join(base, "outside.opf")
	writeTestFile(t, outside, []byte(`<?xml version="1.0"?><package xmlns="http://www.idpf.org/2007/opf" version="2.0"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Secret</dc:title></metadata></package>`))

	dir := filepath.Join(base, "lib")
	writeTestFile(t, filepath.Join(dir, "Escape.cbz"), makeMinimalCBZBytes(t, ""))
	if err := os.Symlink(outside, filepath.Join(dir, "Escape.opf")); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(dir, "Broken.cbz"), makeMinimalCBZBytes(t, ""))
	if err := os.Symlink(filepath.Join(dir, "missing.opf"), filepath.Join(dir, "Broken.opf")); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(dir, "FIFO.cbz"), makeMinimalCBZBytes(t, ""))
	if err := syscall.Mkfifo(filepath.Join(dir, "FIFO.opf"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(dir, "Healthy.cbz"), makeMinimalCBZBytes(t, ""))
	writeTestFile(t, filepath.Join(dir, "Healthy.ComicInfo.xml"), []byte(`<ComicInfo><Series>Good</Series><Title>One</Title></ComicInfo>`))
	writeTestFile(t, filepath.Join(dir, "series.json"), []byte(`{"metadata":{"name":"Good\u0000"}}`))

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	idx := buildDirSidecarIndex(nil, []byte(dir), entries, [][]byte{[]byte(".cbz")}, nil)

	expectReason := func(media, slot, wantReason string) {
		t.Helper()
		b := idx.collectForAsset(domain.NewPathIdentity([]byte(media)), KnownSidecarState{})
		for _, obs := range b.Metadata {
			if obs.Slot == slot {
				if obs.Status != SidecarStatusIndeterminate || obs.Reason != wantReason {
					t.Fatalf("%s/%s = (%s, %s), want (indeterminate, %s)", media, slot, obs.Status, obs.Reason, wantReason)
				}
				return
			}
		}
		t.Fatalf("%s/%s not found", media, slot)
	}
	expectReason("Escape.cbz", "opf_base", "escaping_symlink")
	expectReason("Broken.cbz", "opf_base", "broken_symlink")
	expectReason("FIFO.cbz", "opf_base", "non_regular")
	expectReason("Healthy.cbz", "mylar", "invalid_string")

	// Healthy sibling comicinfo_base succeeds alongside failures.
	hb := idx.collectForAsset(domain.NewPathIdentity([]byte("Healthy.cbz")), KnownSidecarState{})
	var foundHealthy bool
	for _, obs := range hb.Metadata {
		if obs.Slot == "comicinfo_base" && obs.Status == SidecarStatusPresent {
			foundHealthy = true
		}
	}
	if !foundHealthy {
		t.Fatalf("expected Healthy.ComicInfo.xml to succeed, got %+v", hb.Metadata)
	}

	// Same-size / same-mtime replacement must be detected by content SHA-256.
	xmlPath := filepath.Join(dir, "Healthy.ComicInfo.xml")
	fixedTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	first := []byte(`<ComicInfo><Series>Good</Series><Title>One</Title></ComicInfo>`)
	second := []byte(`<ComicInfo><Series>Good</Series><Title>Two</Title></ComicInfo>`)
	if len(first) != len(second) {
		t.Fatal("fixture length mismatch")
	}
	writeTestFile(t, xmlPath, first)
	_ = os.Chtimes(xmlPath, fixedTime, fixedTime)
	entries1, _ := os.ReadDir(dir)
	idx1 := buildDirSidecarIndex(nil, []byte(dir), entries1, [][]byte{[]byte(".cbz")}, nil)
	b1 := idx1.collectForAsset(domain.NewPathIdentity([]byte("Healthy.cbz")), KnownSidecarState{})
	var hash1 string
	for _, o := range b1.Metadata {
		if o.Slot == "comicinfo_base" {
			hash1 = o.ContentSHA256
		}
	}

	writeTestFile(t, xmlPath, second)
	_ = os.Chtimes(xmlPath, fixedTime, fixedTime)
	entries2, _ := os.ReadDir(dir)
	idx2 := buildDirSidecarIndex(nil, []byte(dir), entries2, [][]byte{[]byte(".cbz")}, nil)
	b2 := idx2.collectForAsset(domain.NewPathIdentity([]byte("Healthy.cbz")), KnownSidecarState{})
	var hash2 string
	for _, o := range b2.Metadata {
		if o.Slot == "comicinfo_base" {
			hash2 = o.ContentSHA256
		}
	}
	if hash1 == "" || hash2 == "" || hash1 == hash2 {
		t.Fatalf("expected distinct content SHA-256 for same-size/mtime replace: %q vs %q", hash1, hash2)
	}
	known := KnownSidecarState{
		HasState: true,
		Slots: map[string]KnownSidecarSlot{
			"comicinfo_base": {Kind: SidecarKindComicInfoBase, RelPathBytes: []byte("Healthy.ComicInfo.xml"), ContentSHA256: hash1, Status: SidecarStatusPresent},
		},
	}
	if b2.matchesKnown(known) {
		t.Fatal("expected matchesKnown=false after same-size/mtime replacement")
	}
}

func TestWalkRoot_SidecarFastPathAndRefresh(t *testing.T) {
	dir := t.TempDir()
	mediaPath := filepath.Join(dir, "book.cbz")
	writeTestFile(t, mediaPath, makeMinimalCBZBytes(t, `<ComicInfo><Series>Emb</Series></ComicInfo>`))
	info, err := os.Stat(mediaPath)
	if err != nil {
		t.Fatal(err)
	}
	mt := normalizeMtime(info.ModTime())

	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}

	// Unchanged media with NO sidecars must NOT open the archive.
	opened := 0
	res, err := WalkRoot(context.Background(), []byte(dir), WalkOptions{
		DiscoverSidecars: true,
		Formats:          reg,
		Known:            map[string]KnownFile{"book.cbz": {Size: info.Size(), Mtime: &mt}},
		Open: func(_ context.Context, raw []byte) (ReadAtCloser, error) {
			opened++
			return os.Open(string(raw))
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if opened != 0 || res.UnchangedCount != 1 || res.SidecarRefreshCount != 0 {
		t.Fatalf("expected fast path unchanged with 0 opens, got opened=%d unchanged=%d refresh=%d", opened, res.UnchangedCount, res.SidecarRefreshCount)
	}

	// Adding a sidecar triggers EntrySidecarRefresh and reads embedded fallback once when HasEmbedded=false.
	writeTestFile(t, filepath.Join(dir, "series.json"), []byte(`{"metadata":{"name":"Emb","publisher":"SidePub"}}`))
	opened = 0
	var refreshes []SidecarRefreshFile
	_, err = WalkRoot(context.Background(), []byte(dir), WalkOptions{
		DiscoverSidecars: true,
		Formats:          reg,
		Known:            map[string]KnownFile{"book.cbz": {Size: info.Size(), Mtime: &mt}},
		Open: func(_ context.Context, raw []byte) (ReadAtCloser, error) {
			opened++
			return os.Open(string(raw))
		},
		OnEntry: func(e WalkEntry) error {
			if e.Kind == EntrySidecarRefresh && e.SidecarRefresh != nil {
				refreshes = append(refreshes, *e.SidecarRefresh)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if opened != 1 || len(refreshes) != 1 || refreshes[0].Inspected == nil {
		t.Fatalf("expected 1 open + 1 refresh with embedded fallback, got opened=%d refreshes=%d", opened, len(refreshes))
	}

	// Once HasEmbedded=true is persisted, a sidecar edit emits EntrySidecarRefresh WITHOUT opening media.
	opened = 0
	refreshes = nil
	knownSidecars := map[string]KnownSidecarState{
		"book.cbz": {HasState: true, HasEmbedded: true, Slots: map[string]KnownSidecarSlot{}},
	}
	_, err = WalkRoot(context.Background(), []byte(dir), WalkOptions{
		DiscoverSidecars: true,
		Formats:          reg,
		Known:            map[string]KnownFile{"book.cbz": {Size: info.Size(), Mtime: &mt}},
		KnownSidecars:    knownSidecars,
		Open: func(_ context.Context, raw []byte) (ReadAtCloser, error) {
			opened++
			return os.Open(string(raw))
		},
		OnEntry: func(e WalkEntry) error {
			if e.Kind == EntrySidecarRefresh && e.SidecarRefresh != nil {
				refreshes = append(refreshes, *e.SidecarRefresh)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if opened != 0 || len(refreshes) != 1 || refreshes[0].Inspected != nil {
		t.Fatalf("expected 0 opens + 1 refresh without reinspecting media, got opened=%d refreshes=%d", opened, len(refreshes))
	}
}

func TestWatcher_PollSnapshotDetectsSameSizeMtimeSidecarReplacement(t *testing.T) {
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "book.cbz"), makeMinimalCBZBytes(t, ""))
	jsonPath := filepath.Join(dir, "series.json")
	fixedTime := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	first := []byte(`{"metadata":{"name":"Saga","publisher":"PubA"}}`)
	second := []byte(`{"metadata":{"name":"Saga","publisher":"PubB"}}`)
	writeTestFile(t, jsonPath, first)
	_ = os.Chtimes(jsonPath, fixedTime, fixedTime)

	w, err := NewWatcher(WatcherOptions{
		Trigger: &recordedTrigger{},
	})
	if err != nil {
		t.Fatal(err)
	}
	wr := &watchedRoot{
		root:               domain.LibraryRoot{ID: "r1", LibraryID: "l1", Path: domain.NewPathIdentity([]byte(dir))},
		mode:               WatchModePoll,
		unreadableSubpaths: make(map[string]struct{}),
	}
	if changed := w.pollWatchedRoot(context.Background(), wr); changed {
		t.Fatal("initial baseline must stay quiet")
	}
	if changed := w.pollWatchedRoot(context.Background(), wr); changed {
		t.Fatal("unchanged second poll must stay quiet")
	}

	writeTestFile(t, jsonPath, second)
	_ = os.Chtimes(jsonPath, fixedTime, fixedTime)
	if changed := w.pollWatchedRoot(context.Background(), wr); !changed {
		t.Fatal("same-size/same-mtime series.json replacement must trigger poll change")
	}
}
