package curation

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image/jpeg"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/image/purego"
	"github.com/inexcession/tobiten/internal/library"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
)

type pdfCoverReadTx struct {
	storage.ReadTx
	storage.CatalogueRepository
	files []storage.AuthorizedAssetFile
}

func (s pdfCoverReadTx) WithRepeatableReadTx(_ context.Context, fn func(tx storage.ReadTx) error) error {
	return fn(s)
}

func (s pdfCoverReadTx) Catalogue() storage.CatalogueRepository { return s }

func (s pdfCoverReadTx) ListAuthorizedVolumeAssetFiles(_ context.Context, _ storage.CatalogueReadScope, _ string) ([]storage.AuthorizedAssetFile, error) {
	return s.files, nil
}

func TestPDFCover_DirectJPEGSuppressionCacheHitAndTransientBusyNotMemoized(t *testing.T) {
	var countCalls, inspectCalls atomic.Int64
	pdfSvc, err := pdf.NewService(pdf.ServiceOptions{
		Runtime: pdf.RuntimeOptions{
			OnCallStart: func(op string) {
				switch op {
				case "count":
					countCalls.Add(1)
				case "inspect":
					inspectCalls.Add(1)
				}
			},
		},
		Pool: pdf.PoolOptions{Workers: 1, WaitTimeout: 10 * time.Second, JobTimeout: 60 * time.Second},
	})
	if err != nil {
		t.Fatalf("pdf.NewService: %v", err)
	}
	if err := pdfSvc.Start(context.Background()); err != nil {
		_ = pdfSvc.Stop()
		t.Fatalf("pdf.Service.Start: %v", err)
	}
	t.Cleanup(func() { _ = pdfSvc.Stop() })

	warmCtx, warmCancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer warmCancel()
	if err := pdfSvc.Runtime().Warm(warmCtx); err != nil {
		t.Fatalf("Warm: %v", err)
	}

	rawPDF, err := os.ReadFile(filepath.Join("..", "..", "container", "pdf", "testdata", "multipage.pdf"))
	if err != nil {
		t.Fatalf("read multipage.pdf: %v", err)
	}
	root := t.TempDir()
	fullPath := filepath.Join(root, "book.pdf")
	if err := os.WriteFile(fullPath, rawPDF, 0o600); err != nil {
		t.Fatal(err)
	}
	fp, err := scanner.PartialFingerprint(bytes.NewReader(rawPDF), int64(len(rawPDF)))
	if err != nil {
		t.Fatal(err)
	}
	file := storage.AuthorizedAssetFile{
		AssetID:         "ast-pdf-cov",
		VolumeID:        "vol-pdf-cov",
		LibraryID:       "lib-1",
		LibraryRootID:   "root-1",
		RootPathBytes:   []byte(root),
		RootState:       string(domain.LibraryRootStateOnline),
		RelPathBytes:    []byte("book.pdf"),
		RelPathDisplay:  "book.pdf",
		FileSize:        int64(len(rawPDF)),
		Format:          domain.MediaFormatPDF,
		DigestKind:      domain.DigestKindXXH364Partial,
		Digest:          fp,
		PageCount:       3,
		CoverPageIndex:  0,
		SuppressedPages: []int{0}, // skip page 0 -> render page 1
	}

	formats := container.NewFormatRegistry()
	if err := formats.Register(pdf.Format(pdfSvc)); err != nil {
		t.Fatal(err)
	}
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: 2, MaxWaiters: 4, WaitTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	opener, err := library.NewArchiveOpener(library.ArchiveOpenerOptions{
		Formats: formats,
		Limiter: lim,
		PDF:     pdfSvc,
	})
	if err != nil {
		t.Fatal(err)
	}
	coverCache, err := image.NewCoverCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pipelines := image.NewRegistry()
	p, err := purego.New(purego.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := pipelines.Register(p); err != nil {
		t.Fatal(err)
	}

	svc, err := NewCoverService(CoverServiceOptions{
		ReadTx:        pdfCoverReadTx{files: []storage.AuthorizedAssetFile{file}},
		Cache:         coverCache,
		Pipelines:     pipelines,
		Formats:       formats,
		ArchiveOpener: opener,
		Workers:       1,
		WaitTimeout:   15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Stop)

	principal := domain.NewPrincipal(
		domain.User{ID: "u-cov", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"c-cov",
		nil,
	)

	// 1. Cold cover generation renders JPEG directly within default cover bounds, no decoder permit used.
	cov, err := svc.GetCover(context.Background(), principal, domain.ItemTypeVolume, file.VolumeID)
	if err != nil {
		t.Fatalf("GetCover(cold): %v", err)
	}
	if cov.ContentType != "image/jpeg" || cov.ETag == "" {
		t.Fatalf("unexpected cover metadata: ct=%q etag=%q", cov.ContentType, cov.ETag)
	}
	decoded, err := jpeg.Decode(bytes.NewReader(cov.Data))
	if err != nil {
		t.Fatalf("jpeg.Decode cover: %v", err)
	}
	opts := image.DefaultCoverOptions()
	if decoded.Bounds().Dx() > opts.MaxWidth || decoded.Bounds().Dy() > opts.MaxHeight {
		t.Fatalf("cover bounds %v exceed %dx%d", decoded.Bounds(), opts.MaxWidth, opts.MaxHeight)
	}
	if st := pdfSvc.Stats(); st.RetainedBytes != 0 {
		t.Fatalf("pdf retained bytes after cover = %d, want 0", st.RetainedBytes)
	}
	if st := lim.Stats(); st.PeakActive != 0 || st.Active != 0 || st.Retained != 0 {
		t.Fatalf("decoder limiter touched by PDF cover: %+v", st)
	}
	if countCalls.Load() != 1 || inspectCalls.Load() != 0 {
		t.Fatalf("GetCover ops count=%d inspect=%d, want 1/0", countCalls.Load(), inspectCalls.Load())
	}

	// 2b. Large valid path-heavy PDF generates a direct JPEG cover using count-only admission.
	heavyPDF := buildCurationPathHeavyPDF(1000, 3000)
	heavyPath := filepath.Join(root, "heavy.pdf")
	if err := os.WriteFile(heavyPath, heavyPDF, 0o600); err != nil {
		t.Fatal(err)
	}
	heavyFP, err := scanner.PartialFingerprint(bytes.NewReader(heavyPDF), int64(len(heavyPDF)))
	if err != nil {
		t.Fatal(err)
	}
	heavyFile := file
	heavyFile.AssetID = "ast-pdf-cov-heavy"
	heavyFile.VolumeID = "vol-pdf-cov-heavy"
	heavyFile.RelPathBytes = []byte("heavy.pdf")
	heavyFile.RelPathDisplay = "heavy.pdf"
	heavyFile.FileSize = int64(len(heavyPDF))
	heavyFile.Digest = heavyFP
	heavyFile.PageCount = 1000
	heavyFile.SuppressedPages = nil
	heavySvc, err := NewCoverService(CoverServiceOptions{
		ReadTx:        pdfCoverReadTx{files: []storage.AuthorizedAssetFile{heavyFile}},
		Cache:         coverCache,
		Pipelines:     pipelines,
		Formats:       formats,
		ArchiveOpener: opener,
		Workers:       1,
		WaitTimeout:   15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := heavySvc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(heavySvc.Stop)
	heavyCov, err := heavySvc.GetCover(context.Background(), principal, domain.ItemTypeVolume, heavyFile.VolumeID)
	if err != nil {
		t.Fatalf("heavy GetCover: %v", err)
	}
	if heavyCov.ContentType != "image/jpeg" || len(heavyCov.Data) == 0 {
		t.Fatalf("unexpected heavy cover metadata: ct=%q len=%d", heavyCov.ContentType, len(heavyCov.Data))
	}
	if inspectCalls.Load() != 0 || countCalls.Load() != 2 {
		t.Fatalf("heavy GetCover ops count=%d inspect=%d, want 2/0", countCalls.Load(), inspectCalls.Load())
	}
	if st := pdfSvc.Stats(); st.RetainedBytes != 0 {
		t.Fatalf("pdf retained bytes after heavy cover = %d, want 0", st.RetainedBytes)
	}

	// 2. Warm cover cache hit returns identical ETag and bytes.
	cov2, err := svc.GetCover(context.Background(), principal, domain.ItemTypeVolume, file.VolumeID)
	if err != nil {
		t.Fatalf("GetCover(warm): %v", err)
	}
	if cov2.ETag != cov.ETag || !bytes.Equal(cov2.Data, cov.Data) {
		t.Fatalf("warm cache hit mismatch: etag %q vs %q", cov2.ETag, cov.ETag)
	}

	// 3. Transient PDF busy/shutdown is returned as ErrServiceBusy and NOT memoized.
	stoppedPDF, err := pdf.NewService(pdf.ServiceOptions{Pool: pdf.PoolOptions{Workers: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := stoppedPDF.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = stoppedPDF.Stop()
	stoppedFormats := container.NewFormatRegistry()
	_ = stoppedFormats.Register(pdf.Format(stoppedPDF))
	stoppedOpener, err := library.NewArchiveOpener(library.ArchiveOpenerOptions{
		Formats: stoppedFormats,
		Limiter: lim,
		PDF:     stoppedPDF,
	})
	if err != nil {
		t.Fatal(err)
	}
	busySvc, err := NewCoverService(CoverServiceOptions{
		ReadTx:        pdfCoverReadTx{files: []storage.AuthorizedAssetFile{file}},
		Cache:         coverCache,
		Pipelines:     pipelines,
		Formats:       stoppedFormats,
		ArchiveOpener: stoppedOpener,
		Workers:       1,
		WaitTimeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := busySvc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(busySvc.Stop)
	if _, err := busySvc.GetCover(context.Background(), principal, domain.ItemTypeVolume, file.VolumeID); !errors.Is(err, app.ErrServiceBusy) || !errors.Is(err, pdf.ErrShutdown) {
		t.Fatalf("stopped PDF GetCover = %v, want ErrServiceBusy + ErrShutdown", err)
	}
	busySvc.mu.Lock()
	memoCount := len(busySvc.failureMemo.entries)
	busySvc.mu.Unlock()
	if memoCount != 0 {
		t.Fatalf("transient PDF error was memoized: %d entries", memoCount)
	}
}

func buildCurationPathHeavyPDF(pages, opsPerPage int) []byte {
	var heavyContent bytes.Buffer
	for i := range opsPerPage {
		fmt.Fprintf(&heavyContent, "%d %d m %d %d l S\n", i%600, i%700, (i*7)%600, (i*13)%700)
	}
	coverContent := []byte("1 0 0 rg 0 0 612 792 re f\n")
	var out bytes.Buffer
	var offsets []int
	obj := func(body string) {
		offsets = append(offsets, out.Len())
		fmt.Fprintf(&out, "%d 0 obj\n%s\nendobj\n", len(offsets), body)
	}
	streamObj := func(data []byte) {
		offsets = append(offsets, out.Len())
		fmt.Fprintf(&out, "%d 0 obj\n<< /Length %d >>\nstream\n", len(offsets), len(data))
		out.Write(data)
		out.WriteString("\nendstream\nendobj\n")
	}
	out.WriteString("%PDF-1.4\n")
	obj("<< /Type /Catalog /Pages 2 0 R >>")
	var kids strings.Builder
	for i := range pages {
		fmt.Fprintf(&kids, "%d 0 R ", 5+i)
	}
	obj(fmt.Sprintf("<< /Type /Pages /Count %d /MediaBox [0 0 612 792] /Kids [%s] >>", pages, kids.String()))
	streamObj(heavyContent.Bytes()) // object 3: heavy content shared by non-cover pages
	streamObj(coverContent)         // object 4: lightweight target cover page
	for i := range pages {
		contentObj := 3
		if i == 0 {
			contentObj = 4
		}
		obj(fmt.Sprintf("<< /Type /Page /Parent 2 0 R /Contents %d 0 R >>", contentObj))
	}
	xref := out.Len()
	fmt.Fprintf(&out, "xref\n0 %d\n0000000000 65535 f \n", len(offsets)+1)
	for _, off := range offsets {
		fmt.Fprintf(&out, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&out, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets)+1, xref)
	return out.Bytes()
}
