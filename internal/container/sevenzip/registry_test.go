package sevenzip_test

import (
	"archive/zip"
	"bytes"
	"errors"
	"os"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
)

func TestRegistryCB7AndCBZ(t *testing.T) {
	registry := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), sevenzip.Format()} {
		if err := registry.Register(f); err != nil {
			t.Fatal(err)
		}
	}
	cb7, err := os.ReadFile("testdata/non-solid-control.cb7")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	if _, err := zw.Create("page.png"); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		data   []byte
		format string
		want   error
	}{
		{"cb7", cb7, "cb7", nil},
		{"cbz", buf.Bytes(), "cbz", nil},
		{"short-7z", cb7[:5], "", container.ErrUnknownFormat},
		{"other", []byte("not an archive"), "", container.ErrUnknownFormat},
		{"truncated-7z", cb7[:6], "", container.ErrCorrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := registry.Open(bytes.NewReader(tc.data), int64(len(tc.data)))
			if tc.want != nil {
				if !errors.Is(err, tc.want) {
					t.Fatalf("Open error = %v, want %v", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if got := r.Format(); got != tc.format {
				t.Fatalf("format = %q, want %q", got, tc.format)
			}
		})
	}
}

func TestSolidFixtureRequiresExtraction(t *testing.T) {
	b, err := os.ReadFile("testdata/solid-deflate.cb7")
	if err != nil {
		t.Fatal(err)
	}
	r, err := sevenzip.Format().Open(bytes.NewReader(b), int64(len(b)))
	if r != nil {
		r.Close()
		t.Fatal("solid archive returned a reader")
	}
	if !errors.Is(err, container.ErrExtractionRequired) || !errors.Is(err, container.ErrUnsupported) {
		t.Fatalf("solid archive error = %v, want extraction-required and unsupported", err)
	}
}
