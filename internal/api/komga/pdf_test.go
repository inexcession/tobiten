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

type fakePDFPageService struct {
	pdfBytes  []byte
	pngBytes  []byte
	pagesErr  error
	pageErr   error
	fileErr   error
	etag      string
	fileETag  string
	seenOpts  app.PageReadOptions
	listCalls int
}

func (f *fakePDFPageService) ListVolumePages(_ context.Context, _ *domain.Principal, _ string) ([]app.PageEntry, error) {
	f.listCalls++
	if f.pagesErr != nil {
		return nil, f.pagesErr
	}
	return []app.PageEntry{
		{Number: 1, FileName: "page-0001.png", MediaType: "image/png", Width: nil, Height: nil, SizeBytes: 0},
		{Number: 2, FileName: "page-0002.png", MediaType: "image/png", Width: nil, Height: nil, SizeBytes: 0},
		{Number: 3, FileName: "page-0003.png", MediaType: "image/png", Width: nil, Height: nil, SizeBytes: 0},
	}, nil
}

func (f *fakePDFPageService) OpenVolumePage(_ context.Context, _ *domain.Principal, _ string, pageNumber int, opts app.PageReadOptions) (*app.PageStream, error) {
	f.seenOpts = opts
	if f.pageErr != nil {
		return nil, f.pageErr
	}
	if pageNumber < 1 || pageNumber > 3 {
		return nil, app.ErrNotFound
	}
	if opts.IfNoneMatch == f.etag && f.etag != "" {
		return &app.PageStream{
			AssetID:     "ast-pdf-1",
			PageNumber:  pageNumber,
			FileName:    "page-0001.png",
			ETag:        f.etag,
			NotModified: true,
		}, nil
	}
	w, h := 120, 240
	return &app.PageStream{
		AssetID:    "ast-pdf-1",
		PageNumber: pageNumber,
		FileName:   "page-0001.png",
		MediaType:  "image/png",
		Width:      &w,
		Height:     &h,
		SizeBytes:  int64(len(f.pngBytes)),
		ETag:       f.etag,
		Converted:  true,
		Body:       io.NopCloser(bytes.NewReader(f.pngBytes)),
	}, nil
}

func (f *fakePDFPageService) OpenVolumeFile(_ context.Context, _ *domain.Principal, _ string) (*app.FileStream, error) {
	if f.fileErr != nil {
		return nil, f.fileErr
	}
	return &app.FileStream{
		AssetID:   "ast-pdf-1",
		FileName:  "Manual.PDF",
		MediaType: "application/pdf",
		SizeBytes: int64(len(f.pdfBytes)),
		ModTime:   time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC),
		ETag:      f.fileETag,
		Content:   &bytesReadSeekCloser{Reader: bytes.NewReader(f.pdfBytes)},
	}, nil
}

func TestKomgaPDF_MetadataPagesRenderRangeAndBusyStatus(t *testing.T) {
	rawPDF := []byte("%PDF-1.4\nfake-pdf-download-bytes-0123456789")
	fakePNG := []byte("\x89PNG\r\n\x1a\nfake-png-bytes")
	lib := &fakeLibraryService{
		libraries: []app.Library{{ID: "lib-1", Name: "PDFs"}},
		volumes: []app.Volume{
			{
				ID:                    "vol-pdf-1",
				LibraryID:             "lib-1",
				SelectedAssetName:     "Manual.PDF",
				SelectedAssetFormat:   "PDF",
				SelectedAssetFileSize: int64(len(rawPDF)),
				PageCount:             3,
			},
		},
	}
	pagesSvc := &fakePDFPageService{
		pdfBytes: rawPDF,
		pngBytes: fakePNG,
		etag:     `"pdf-page-rev-1"`,
		fileETag: `"pdf-file-rev-1"`,
	}
	handler := komga.NewModule(&app.Services{
		Library: lib,
		Pages:   pagesSvc,
	}, komga.Options{}).RouteMounts()[0].Handler

	reader := domain.NewPrincipal(
		domain.User{ID: "u-pdf", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"c-pdf",
		nil,
	)
	doReq := func(method, path string, headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		req = req.WithContext(domain.ContextWithPrincipal(req.Context(), reader))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Book DTO exposes PDF profile, MIME, trimmed suffix, and real page count.
	bookRec := doReq(http.MethodGet, "/komga/api/v1/books/vol-pdf-1", nil)
	if bookRec.Code != http.StatusOK {
		t.Fatalf("GET book = %d body=%s", bookRec.Code, bookRec.Body.String())
	}
	var book komga.BookDto
	if err := json.Unmarshal(bookRec.Body.Bytes(), &book); err != nil {
		t.Fatalf("unmarshal book: %v", err)
	}
	if book.Name != "Manual" || book.Media.MediaProfile != "PDF" || book.Media.MediaType != "application/pdf" || book.Media.PagesCount != 3 || book.Media.EpubDivinaCompatible {
		t.Fatalf("unexpected PDF book DTO: name=%q media=%+v", book.Name, book.Media)
	}

	// 2. Pages manifest lists virtual PNG names with unknown dimensions/sizes.
	pagesRec := doReq(http.MethodGet, "/komga/api/v1/books/vol-pdf-1/pages", nil)
	if pagesRec.Code != http.StatusOK {
		t.Fatalf("GET pages = %d body=%s", pagesRec.Code, pagesRec.Body.String())
	}
	var pages []komga.PageDto
	if err := json.Unmarshal(pagesRec.Body.Bytes(), &pages); err != nil {
		t.Fatalf("unmarshal pages: %v", err)
	}
	if len(pages) != 3 || pages[0].FileName != "page-0001.png" || pages[0].MediaType != "image/png" || pages[0].Width != nil || pages[0].Height != nil || pages[0].SizeBytes != 0 {
		t.Fatalf("unexpected pages manifest: %+v", pages)
	}

	// 3. Page render returns PNG with dimension headers, Content-Length, strong ETag, and 304 support.
	p1 := doReq(http.MethodGet, "/komga/api/v1/books/vol-pdf-1/pages/1?convert=png", nil)
	if p1.Code != http.StatusOK {
		t.Fatalf("GET page 1 = %d body=%s", p1.Code, p1.Body.String())
	}
	if p1.Header().Get("Content-Type") != "image/png" || p1.Header().Get("X-Page-Width") != "120" || p1.Header().Get("X-Page-Height") != "240" || p1.Header().Get("ETag") != pagesSvc.etag {
		t.Fatalf("unexpected page 1 headers: %v", p1.Header())
	}
	if !bytes.Equal(p1.Body.Bytes(), fakePNG) {
		t.Fatalf("page 1 body mismatch")
	}
	p304 := doReq(http.MethodGet, "/komga/api/v1/books/vol-pdf-1/pages/1", map[string]string{"If-None-Match": pagesSvc.etag})
	if p304.Code != http.StatusNotModified {
		t.Fatalf("GET page 1 conditional = %d, want 304", p304.Code)
	}

	// 4. Original file supports full download, HEAD, Range, and strong If-Range.
	dl := doReq(http.MethodGet, "/komga/api/v1/books/vol-pdf-1/file", nil)
	if dl.Code != http.StatusOK || dl.Header().Get("Content-Type") != "application/pdf" || dl.Header().Get("ETag") != pagesSvc.fileETag {
		t.Fatalf("GET file = (%d, headers=%v)", dl.Code, dl.Header())
	}
	if !bytes.Equal(dl.Body.Bytes(), rawPDF) {
		t.Fatal("downloaded PDF bytes mismatch")
	}
	rng := doReq(http.MethodGet, "/komga/api/v1/books/vol-pdf-1/file", map[string]string{
		"Range":    "bytes=0-8",
		"If-Range": pagesSvc.fileETag,
	})
	if rng.Code != http.StatusPartialContent || !bytes.Equal(rng.Body.Bytes(), rawPDF[:9]) {
		t.Fatalf("Range GET = (%d, %q), want (206, %q)", rng.Code, rng.Body.Bytes(), rawPDF[:9])
	}
	head := doReq(http.MethodHead, "/komga/api/v1/books/vol-pdf-1/file", nil)
	if head.Code != http.StatusOK || head.Body.Len() != 0 {
		t.Fatalf("HEAD file = (%d, len=%d), want (200, 0)", head.Code, head.Body.Len())
	}

	// 5. Transient busy status returns 503 distinct from 404.
	pagesSvc.pageErr = app.ErrServiceBusy
	busy := doReq(http.MethodGet, "/komga/api/v1/books/vol-pdf-1/pages/1", nil)
	if busy.Code != http.StatusServiceUnavailable {
		t.Fatalf("busy page GET = %d, want 503", busy.Code)
	}
}
