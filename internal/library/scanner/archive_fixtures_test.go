package scanner_test

import (
	"archive/zip"
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
	"github.com/inexcession/tobiten/internal/domain"
)

func newArchiveTestRegistry(t *testing.T) *container.FormatRegistry {
	t.Helper()
	reg := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), rar.Format(), sevenzip.Format()} {
		if err := reg.Register(f); err != nil {
			t.Fatalf("register format %q: %v", f.Name, err)
		}
	}
	return reg
}

func readScannerFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return data
}

func buildTestCBZ(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, body := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create zip entry %s: %v", name, err)
		}
		if _, err := w.Write([]byte(body)); err != nil {
			t.Fatalf("write zip entry %s: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	return buf.Bytes()
}

type archiveFixtureSpec struct {
	file            string
	format          domain.MediaFormat
	solid           bool
	pageCount       int
	coverPageIndex  int
	suppressedPages []int
	imageCodecs     []string
	series          string
	volume          int32
	number          string
	title           string
}

func nonSolidComicSpecs() []archiveFixtureSpec {
	return []archiveFixtureSpec{
		{
			file:            "non-solid-comic.cbr",
			format:          domain.MediaFormatCBR,
			solid:           false,
			pageCount:       3,
			coverPageIndex:  1,
			suppressedPages: []int{0},
			imageCodecs:     []string{"jxl", "avif"},
			series:          "Archive Atlas",
			volume:          1,
			number:          "2",
			title:           "Non-Solid Control",
		},
		{
			file:            "non-solid-comic.cb7",
			format:          domain.MediaFormatCB7,
			solid:           false,
			pageCount:       3,
			coverPageIndex:  1,
			suppressedPages: []int{0},
			imageCodecs:     []string{"jxl", "avif"},
			series:          "Archive Atlas",
			volume:          1,
			number:          "2",
			title:           "Non-Solid Control",
		},
	}
}

func solidComicSpecs() []archiveFixtureSpec {
	return []archiveFixtureSpec{
		{
			file:            "solid-comic.cbr",
			format:          domain.MediaFormatCBR,
			solid:           true,
			pageCount:       6,
			coverPageIndex:  2,
			suppressedPages: []int{0},
			imageCodecs:     []string{"jxl", "avif"},
			series:          "Solid Saga",
			volume:          2,
			number:          "3",
			title:           "Solid Control",
		},
		{
			file:            "solid-comic.cb7",
			format:          domain.MediaFormatCB7,
			solid:           true,
			pageCount:       6,
			coverPageIndex:  2,
			suppressedPages: []int{0},
			imageCodecs:     []string{"jxl", "avif"},
			series:          "Solid Saga",
			volume:          2,
			number:          "3",
			title:           "Solid Control",
		},
	}
}

func solidNoMetaSpecs() []archiveFixtureSpec {
	return []archiveFixtureSpec{
		{
			file:           "solid-no-meta.cbr",
			format:         domain.MediaFormatCBR,
			solid:          true,
			pageCount:      2,
			coverPageIndex: 0,
			imageCodecs:    []string{"jxl", "avif"},
		},
		{
			file:           "solid-no-meta.cb7",
			format:         domain.MediaFormatCB7,
			solid:          true,
			pageCount:      2,
			coverPageIndex: 0,
			imageCodecs:    []string{"jxl", "avif"},
		},
	}
}

func rar4StoredComicSpec() archiveFixtureSpec {
	return archiveFixtureSpec{
		file:           "rar4-stored-comic.cbr",
		format:         domain.MediaFormatCBR,
		solid:          false,
		pageCount:      2,
		coverPageIndex: 0,
		imageCodecs:    []string{"jxl"},
		series:         "Legacy Run",
		volume:         1,
		number:         "1",
		title:          "RAR4 Stored Control",
	}
}
