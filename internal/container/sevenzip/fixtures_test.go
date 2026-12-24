package sevenzip_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"sync"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
)

var fixtureBytes = map[string]string{
	".hidden/1.png":        "hidden",
	"10.avif":              "page ten",
	"2.jxl":                "page two",
	"ComicInfo.xml":        "<comic>root</comic>",
	"__MACOSX/3.png":       "macos",
	"nested/ComicInfo.xml": "nested",
	"é.png":                "unicode page",
	"empty":                "",
}

type ownedSource struct {
	*bytes.Reader
	closed bool
}

func (s *ownedSource) Close() error { s.closed = true; return nil }

func openFixture(t *testing.T) (container.ContainerReader, *ownedSource) {
	t.Helper()
	data, err := os.ReadFile("testdata/non-solid-control.cb7")
	if err != nil {
		t.Fatal(err)
	}
	source := &ownedSource{Reader: bytes.NewReader(data)}
	r, err := sevenzip.Open(source, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r, source
}

func TestFixtureListingAndSelection(t *testing.T) {
	r, _ := openFixture(t)
	entries := r.Entries()
	names := []string{".hidden/", "__MACOSX/", "empty-dir/", "nested/", "empty", ".hidden/1.png", "10.avif", "2.jxl", "ComicInfo.xml", "__MACOSX/3.png", "nested/ComicInfo.xml", "é.png"}
	if len(entries) != len(names) {
		t.Fatalf("entry count = %d, want %d", len(entries), len(names))
	}
	for i, name := range names {
		e := entries[i]
		if e.Index != i || string(e.NameBytes) != name || e.Name != name || e.IsDir != (i < 4) {
			t.Errorf("entry %d = %+v, want %q dir=%v", i, e, name, i < 4)
		}
		if want := int64(len(fixtureBytes[name])); e.Size != want {
			t.Errorf("entry %q size = %d, want %d", name, e.Size, want)
		}
	}
	pages := r.Pages()
	var got []string
	for _, p := range pages {
		got = append(got, string(p.NameBytes))
	}
	if want := []string{"2.jxl", "10.avif", "é.png"}; !reflect.DeepEqual(got, want) {
		t.Errorf("pages = %q, want %q", got, want)
	}
	info, ok := r.ComicInfo()
	if !ok || string(info.NameBytes) != "ComicInfo.xml" {
		t.Fatalf("ComicInfo = %+v, %v", info, ok)
	}
	if got, want := r.Diagnostics().ImageCodecs, []string{"jxl", "avif"}; !reflect.DeepEqual(got, want) {
		t.Errorf("codecs = %v, want %v", got, want)
	}
	entries[0].NameBytes[0] = 'x'
	pages[0].NameBytes[0] = 'x'
	info.NameBytes[0] = 'x'
	diag := r.Diagnostics()
	diag.ImageCodecs[0] = "changed"
	if string(r.Entries()[0].NameBytes) != names[0] || string(r.Pages()[0].NameBytes) != "2.jxl" {
		t.Error("entry or page names share backing arrays")
	}
	info, _ = r.ComicInfo()
	if string(info.NameBytes) != "ComicInfo.xml" || r.Diagnostics().ImageCodecs[0] != "jxl" {
		t.Error("metadata or diagnostics share backing arrays")
	}
}

func readFixtureEntry(r container.ContainerReader, e container.Entry) error {
	rc, err := r.Open(e.Index)
	if err != nil {
		return err
	}
	b, readErr := io.ReadAll(rc)
	closeErr := rc.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	if string(b) != fixtureBytes[string(e.NameBytes)] {
		return fmt.Errorf("%s = %q", e.Name, b)
	}
	return nil
}

func TestFixtureIndexedConcurrentReadsAndOwnership(t *testing.T) {
	r, source := openFixture(t)
	entries := r.Entries()
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].IsDir {
			continue
		}
		for repeat := 0; repeat < 2; repeat++ {
			if err := readFixtureEntry(r, entries[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(entries)*4)
	for repeat := 0; repeat < 4; repeat++ {
		for _, e := range entries {
			if e.IsDir {
				continue
			}
			wg.Add(1)
			go func(e container.Entry) {
				defer wg.Done()
				if err := readFixtureEntry(r, e); err != nil {
					errs <- err
				}
			}(e)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	for _, i := range []int{-1, len(entries), 0} {
		if _, err := r.Open(i); !errors.Is(err, container.ErrEntryNotFound) {
			t.Errorf("Open(%d) = %v", i, err)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if source.closed {
		t.Fatal("reader closed caller-owned source")
	}
	b := make([]byte, 6)
	if _, err := source.ReadAt(b, 0); err != nil {
		t.Fatal(err)
	}
}

// countingReader records reads after archive construction, so an empty member
// cannot silently scan an earlier member in the same compressed stream.
type countingReader struct {
	*bytes.Reader
	calls int
}

func (r *countingReader) ReadAt(p []byte, off int64) (int, error) {
	r.calls++
	return r.Reader.ReadAt(p, off)
}

func TestEmptyFilesNeverReadSource(t *testing.T) {
	for _, tc := range []struct {
		name, file, empty, payload, want string
	}{
		{"streamless", "non-solid-control.cb7", "empty", "2.jxl", "page two"},
		{"shared-stream-tail", "empty-tail.cb7", "notes.txt", "1.png", "pagenon-page"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := os.ReadFile("testdata/" + tc.file)
			if err != nil {
				t.Fatal(err)
			}
			source := &countingReader{Reader: bytes.NewReader(data)}
			r, err := sevenzip.Open(source, int64(len(data)))
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			var empty, payload *container.Entry
			entries := r.Entries()
			for i := range entries {
				switch entries[i].Name {
				case tc.empty:
					empty = &entries[i]
				case tc.payload:
					payload = &entries[i]
				}
			}
			if empty == nil || empty.IsDir || empty.Size != 0 || payload == nil || payload.Size == 0 {
				t.Fatalf("unexpected entries: %+v", entries)
			}
			before := source.calls
			first, err := r.Open(empty.Index)
			if err != nil {
				t.Fatal(err)
			}
			second, err := r.Open(empty.Index)
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 1)
			if n, err := first.Read(buf); n != 0 || err != io.EOF {
				t.Fatalf("first empty read = %d, %v", n, err)
			}
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			if n, err := second.Read(buf); n != 0 || err != io.EOF {
				t.Fatalf("second empty read after first close = %d, %v", n, err)
			}
			if err := second.Close(); err != nil {
				t.Fatal(err)
			}
			if source.calls != before {
				t.Fatalf("empty opens/reads/closes made %d source calls", source.calls-before)
			}
			rc, err := r.Open(payload.Index)
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(rc)
			if err != nil {
				t.Fatal(err)
			}
			if err := rc.Close(); err != nil {
				t.Fatal(err)
			}
			if string(got) != tc.want {
				t.Fatalf("payload = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestFixtureFirstRootComicInfoAndRepeatedCodecs(t *testing.T) {
	data, err := os.ReadFile("testdata/selection.cb7")
	if err != nil {
		t.Fatal(err)
	}
	r, err := sevenzip.Open(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	entries := r.Entries()
	if len(entries) != 7 || entries[0].Name != "nested/ComicInfo.xml" || entries[1].Name != "CoMiCiNfo.xml" || entries[2].Name != "comicinfo.XML" {
		t.Fatalf("unexpected archive order: %+v", entries)
	}
	info, ok := r.ComicInfo()
	if !ok || info.Index != 1 || info.Name != "CoMiCiNfo.xml" {
		t.Fatalf("ComicInfo = %+v, %v", info, ok)
	}
	rc, err := r.Open(info.Index)
	if err != nil {
		t.Fatal(err)
	}
	contents, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
	if string(contents) != "first-root" {
		t.Fatalf("ComicInfo bytes = %q", contents)
	}
	if len(r.Pages()) != 4 || !reflect.DeepEqual(r.Diagnostics().ImageCodecs, []string{"jxl", "avif"}) {
		t.Fatalf("pages = %+v; codecs = %v", r.Pages(), r.Diagnostics().ImageCodecs)
	}
}
