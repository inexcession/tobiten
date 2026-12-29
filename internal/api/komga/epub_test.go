package komga_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

type fakeEPUBPageService struct {
	epubBytes []byte
}

func (f *fakeEPUBPageService) ListVolumePages(_ context.Context, _ *domain.Principal, _ string) ([]app.PageEntry, error) {
	return []app.PageEntry{}, nil
}

func (f *fakeEPUBPageService) OpenVolumePage(_ context.Context, _ *domain.Principal, _ string, _ int, _ app.PageReadOptions) (*app.PageStream, error) {
	return nil, app.ErrNotFound
}

func (f *fakeEPUBPageService) OpenVolumeFile(_ context.Context, _ *domain.Principal, _ string) (*app.FileStream, error) {
	return &app.FileStream{
		AssetID:   "ast-epub-1",
		FileName:  "Novel.epub",
		MediaType: "application/epub+zip",
		SizeBytes: int64(len(f.epubBytes)),
		ModTime:   time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC),
		ETag:      `W/"epub-1"`,
		Content:   &bytesReadSeekCloser{Reader: bytes.NewReader(f.epubBytes)},
	}, nil
}

type bytesReadSeekCloser struct {
	*bytes.Reader
}

func (*bytesReadSeekCloser) Close() error { return nil }

func TestKomgaEPUB_MetadataEmptyPagesAndOriginalDownload(t *testing.T) {
	rawEPUB := []byte("PK\x03\x04fake-epub-download-bytes")
	lib := &fakeLibraryService{
		libraries: []app.Library{{ID: "lib-1", Name: "Books"}},
		volumes: []app.Volume{
			{
				ID:                    "vol-epub-1",
				LibraryID:             "lib-1",
				SelectedAssetName:     "Novel.epub",
				SelectedAssetFormat:   "EPUB",
				SelectedAssetFileSize: int64(len(rawEPUB)),
				PageCount:             0,
			},
		},
	}
	handler := komga.NewModule(&app.Services{
		Library: lib,
		Pages:   &fakeEPUBPageService{epubBytes: rawEPUB},
	}, komga.Options{}).RouteMounts()[0].Handler

	reader := domain.NewPrincipal(
		domain.User{ID: "u-epub", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"c-epub",
		nil,
	)
	doGet := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), reader))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	bookRec := doGet("/komga/api/v1/books/vol-epub-1")
	if bookRec.Code != http.StatusOK {
		t.Fatalf("GET book = %d body=%s", bookRec.Code, bookRec.Body.String())
	}
	var book komga.BookDto
	if err := json.Unmarshal(bookRec.Body.Bytes(), &book); err != nil {
		t.Fatalf("unmarshal book: %v", err)
	}
	if book.Name != "Novel" || book.Media.MediaProfile != "EPUB" || book.Media.MediaType != "application/epub+zip" || book.Media.PagesCount != 0 || book.Media.EpubDivinaCompatible {
		t.Fatalf("unexpected EPUB book DTO: name=%q media=%+v", book.Name, book.Media)
	}

	pagesRec := doGet("/komga/api/v1/books/vol-epub-1/pages")
	if pagesRec.Code != http.StatusOK || pagesRec.Body.String() != "[]\n" {
		t.Fatalf("GET pages = (%d, %q), want (200, [])", pagesRec.Code, pagesRec.Body.String())
	}
	if page1Rec := doGet("/komga/api/v1/books/vol-epub-1/pages/1"); page1Rec.Code != http.StatusNotFound {
		t.Fatalf("GET pages/1 = %d, want 404", page1Rec.Code)
	}

	dlRec := doGet("/komga/api/v1/books/vol-epub-1/file")
	if dlRec.Code != http.StatusOK {
		t.Fatalf("GET file = %d body=%s", dlRec.Code, dlRec.Body.String())
	}
	got, err := io.ReadAll(dlRec.Body)
	if err != nil || !bytes.Equal(got, rawEPUB) {
		t.Fatalf("download mismatch: err=%v len=%d", err, len(got))
	}
	if ct := dlRec.Header().Get("Content-Type"); ct != "application/epub+zip" {
		t.Fatalf("Content-Type = %q, want application/epub+zip", ct)
	}
}
