package curation

import (
	"bytes"
	"context"
	"errors"
	"image/jpeg"
	"os"
	"path/filepath"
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
	pdfSvc, err := pdf.NewService(pdf.ServiceOptions{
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
