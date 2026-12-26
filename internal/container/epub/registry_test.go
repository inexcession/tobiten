package epub_test

import (
	"archive/zip"
	"bytes"
	"errors"
	"io"
	"os"
	"sync"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/epub"
)

func TestRegistryEPUBAndCBZ_BothOrders(t *testing.T) {
	epubBytes, err := os.ReadFile("testdata/nested.epub")
	if err != nil {
		t.Fatal(err)
	}
	createHeaderEPUB := buildZip(t,
		zipItem{name: "mimetype", data: []byte("application/epub+zip"), method: zip.Store, useDataDesc: true},
		zipItem{name: "META-INF/container.xml", data: []byte(simpleContainerXML)},
		zipItem{name: "OEBPS/content.opf", data: []byte(simpleOPFXML)},
		zipItem{name: "OEBPS/ch1.xhtml", data: []byte("<html/>")},
	)
	createRawEPUB := minimalEPUB(t, simpleContainerXML, simpleOPFXML,
		zipItem{name: "OEBPS/ch1.xhtml", data: []byte("<html/>")},
	)
	incidentalCBZ, err := os.ReadFile("testdata/incidental-opf.cbz")
	if err != nil {
		t.Fatal(err)
	}
	deflatedMimeCBZ := buildZip(t,
		zipItem{name: "mimetype", data: []byte("application/epub+zip"), method: zip.Deflate},
		zipItem{name: "001.png", data: []byte("png"), method: zip.Store},
	)
	secondMimeCBZ := buildZip(t,
		zipItem{name: "001.png", data: []byte("png"), method: zip.Store},
		zipItem{name: "mimetype", data: []byte("application/epub+zip"), method: zip.Store},
	)

	orders := []struct {
		name    string
		formats []container.Format
	}{
		{"epub-then-cbz", []container.Format{epub.Format(), cbz.Format()}},
		{"cbz-then-epub", []container.Format{cbz.Format(), epub.Format()}},
	}

	for _, order := range orders {
		t.Run(order.name, func(t *testing.T) {
			reg := container.NewFormatRegistry()
			for _, f := range order.formats {
				if err := reg.Register(f); err != nil {
					t.Fatal(err)
				}
			}
			formats := reg.Formats()
			if len(formats) != 2 || formats[0].Name != epub.FormatName || formats[1].Name != cbz.FormatName {
				t.Fatalf("registry priority order = %+v, want [epub, cbz]", formats)
			}

			cases := []struct {
				name       string
				data       []byte
				wantFormat string
				wantPages  int
				wantErr    error
			}{
				{"nested-epub", epubBytes, epub.FormatName, 0, nil},
				{"create-header-epub", createHeaderEPUB, epub.FormatName, 0, nil},
				{"create-raw-epub", createRawEPUB, epub.FormatName, 0, nil},
				{"incidental-opf-cbz", incidentalCBZ, cbz.FormatName, 2, nil},
				{"deflated-mimetype-cbz", deflatedMimeCBZ, cbz.FormatName, 1, nil},
				{"second-mimetype-cbz", secondMimeCBZ, cbz.FormatName, 1, nil},
				{"unknown", []byte("plain text"), "", 0, container.ErrUnknownFormat},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					r, err := reg.Open(bytes.NewReader(tc.data), int64(len(tc.data)))
					if tc.wantErr != nil {
						if !errors.Is(err, tc.wantErr) {
							t.Fatalf("Open error = %v, want %v", err, tc.wantErr)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = r.Close() }()
					if got := r.Format(); got != tc.wantFormat {
						t.Fatalf("Format = %q, want %q", got, tc.wantFormat)
					}
					if got := len(r.Pages()); got != tc.wantPages {
						t.Fatalf("len(Pages) = %d, want %d", got, tc.wantPages)
					}
					if tc.wantFormat == cbz.FormatName && tc.name == "incidental-opf-cbz" {
						if _, ok := r.ComicInfo(); !ok {
							t.Fatal("expected ComicInfo.xml on incidental-opf.cbz")
						}
					}
				})
			}
		})
	}
}

func TestRegistryEPUB_ConcurrentReadsMatchOriginalBytes(t *testing.T) {
	epubBytes, err := os.ReadFile("testdata/nested.epub")
	if err != nil {
		t.Fatal(err)
	}
	wantByPath := readAllZipMembers(t, epubBytes)

	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(epub.Format()); err != nil {
		t.Fatal(err)
	}

	cr, err := reg.Open(bytes.NewReader(epubBytes), int64(len(epubBytes)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cr.Close() }()
	er, ok := cr.(*epub.Reader)
	if !ok {
		t.Fatalf("expected *epub.Reader, got %T", cr)
	}

	spine := er.Spine()
	const workers = 8
	const iters = 10
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				idx := (id + i) % len(spine.Items)
				item := spine.Items[idx]
				rc, err := er.OpenSpine(idx)
				if err != nil {
					errCh <- err
					return
				}
				got, err := io.ReadAll(rc)
				_ = rc.Close()
				if err != nil {
					errCh <- err
					return
				}
				if !bytes.Equal(got, wantByPath[item.Path]) {
					errCh <- errors.New("spine bytes mismatch for " + item.Path)
					return
				}

				if idx == 0 {
					for _, ref := range []struct {
						href string
						path string
					}{
						{"../styles/main.css", "OPS/書籍/styles/main.css"},
						{"../images/%E5%9B%B3%201.svg#layer1", "OPS/書籍/images/図 1.svg"},
					} {
						res, arc, err := er.OpenResource(item.Path, ref.href)
						if err != nil {
							errCh <- err
							return
						}
						asset, err := io.ReadAll(arc)
						_ = arc.Close()
						if err != nil {
							errCh <- err
							return
						}
						if res.Path != ref.path || !bytes.Equal(asset, wantByPath[ref.path]) {
							errCh <- errors.New("linked asset mismatch for " + ref.path)
							return
						}
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Also verify concurrent opens through the registry preserve original bytes.
	openErrCh := make(chan error, workers)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := reg.Open(bytes.NewReader(epubBytes), int64(len(epubBytes)))
			if err != nil {
				openErrCh <- err
				return
			}
			defer func() { _ = r.Close() }()
			e, ok := r.(*epub.Reader)
			if !ok {
				openErrCh <- errors.New("concurrent Open did not return *epub.Reader")
				return
			}
			for i, item := range e.Spine().Items {
				rc, err := e.OpenSpine(i)
				if err != nil {
					openErrCh <- err
					return
				}
				got, err := io.ReadAll(rc)
				_ = rc.Close()
				if err != nil {
					openErrCh <- err
					return
				}
				if !bytes.Equal(got, wantByPath[item.Path]) {
					openErrCh <- errors.New("concurrent Open spine bytes mismatch for " + item.Path)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(openErrCh)
	for err := range openErrCh {
		t.Fatal(err)
	}
}

func readAllZipMembers(t *testing.T, data []byte) map[string][]byte {
	t.Helper()
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string][]byte, len(zr.File))
	for _, f := range zr.File {
		rc, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		out[f.Name] = b
	}
	return out
}
