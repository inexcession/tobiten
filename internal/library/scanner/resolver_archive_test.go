package scanner_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/resolver"
	"github.com/inexcession/tobiten/internal/library/scanner"
)

func TestResolverAndScanner_ArchiveSuffixesFallbackTitlesAndOrdering(t *testing.T) {
	t.Parallel()
	_, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	reg := newArchiveTestRegistry(t)
	// solid-no-meta fixtures have no root ComicInfo.xml so folder/filename fallback applies.
	noMetaCBR := readScannerFixture(t, "solid-no-meta.cbr")
	noMetaCB7 := readScannerFixture(t, "solid-no-meta.cb7")
	cbzBytes := buildTestCBZ(t, map[string]string{"01.png": "p1"})

	writeDiskFile(t, filepath.Join(rootDir, "Fallback Folder/Issue v01.cbr"), noMetaCBR)
	writeDiskFile(t, filepath.Join(rootDir, "Fallback Folder/Issue v02.7z"), noMetaCB7)
	writeDiskFile(t, filepath.Join(rootDir, "Fallback Folder/Issue v03.cbz"), cbzBytes)
	writeDiskFile(t, filepath.Join(rootDir, "Filename Only v04.7Z"), noMetaCB7)

	// Pure resolver agreement on fallback titles and ordering.
	for _, tc := range []struct {
		rel       string
		wantTitle string
		wantNum   float64
	}{
		{"Fallback Folder/Issue v01.cbr", "Fallback Folder", 1},
		{"Fallback Folder/Issue v02.7z", "Fallback Folder", 2},
		{"Fallback Folder/Issue v03.cbz", "Fallback Folder", 3},
		{"Filename Only v04.7Z", "Filename Only", 4},
	} {
		relID, err := domain.NewRelativePathIdentity([]byte(tc.rel))
		if err != nil {
			t.Fatal(err)
		}
		got, err := resolver.Resolve(nil, relID, domain.DefaultResolverChain())
		if err != nil {
			t.Fatalf("Resolve(%s): %v", tc.rel, err)
		}
		if got.Standalone || got.Series == nil || got.Series.Title != tc.wantTitle {
			t.Fatalf("Resolve(%s) series = %+v, want %q", tc.rel, got.Series, tc.wantTitle)
		}
		if got.Number == nil || *got.Number != tc.wantNum {
			t.Fatalf("Resolve(%s) number = %v, want %v", tc.rel, got.Number, tc.wantNum)
		}
	}

	lib, libRoots := seedLibrary(t, transactor, "Fallback Series Lib", domain.DefaultResolverChain(), []byte(rootDir))
	sc := mustScanner(t, transactor, scanner.Options{})
	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || res.IndexedCount != 4 {
		t.Fatalf("ScanLibrary = (%+v, %v), want 4 indexed", res, err)
	}

	assets := listAssetsForRoot(ctx, t, transactor, libRoots[0].ID)
	wantFormats := map[string]domain.MediaFormat{
		"Fallback Folder/Issue v01.cbr": domain.MediaFormatCBR,
		"Fallback Folder/Issue v02.7z":  domain.MediaFormatCB7,
		"Fallback Folder/Issue v03.cbz": domain.MediaFormatCBZ,
		"Filename Only v04.7Z":          domain.MediaFormatCB7,
	}
	if len(assets) != 4 {
		t.Fatalf("persisted assets = %d, want 4", len(assets))
	}
	folderVols := make(map[string]bool)
	for _, a := range assets {
		rel := string(a.RelPathBytes)
		if a.Format != wantFormats[rel] {
			t.Errorf("%s format = %s, want %s", rel, a.Format, wantFormats[rel])
		}
		if rel != "Filename Only v04.7Z" {
			folderVols[a.VolumeID] = true
		}
	}
	if len(folderVols) != 3 {
		t.Fatalf("expected 3 distinct volumes for v01/v02/v03 in Fallback Folder, got %d", len(folderVols))
	}
}
