package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestDaemonVolumeDiagnostics_AuthenticatedJoinedFixture(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, "http://localhost:8080/api/v1/auth/setup")
	if err != nil {
		t.Fatalf("bootstrap.NewSetup: %v", err)
	}
	defer setup.Close()

	daemonSvcs, err := newDaemonServices(db.Pool, cfg, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices: %v", err)
	}
	reg := BuildRegistryWithServices(cfg, daemonSvcs.app)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	srv, err := api.NewServer(api.ServerOptions{
		Config:   cfg,
		Logger:   discardLogger,
		Listener: ln,
		Registry: reg,
	})
	if err != nil {
		_ = ln.Close()
		t.Fatalf("api.NewServer: %v", err)
	}
	defer func() { _ = srv.Close() }()

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	admin := createTestUserWithPassword(ctx, t, userRepo, "diagadmin", "admin-pass-123", domain.RoleAdminID)
	reader := createTestUserWithPassword(ctx, t, userRepo, "diagreader", "reader-pass-123", domain.RoleReaderID)

	// Scan real T1.6 solid JXL/AVIF fixture into a disposable temp root with injected formats.
	rootDir := t.TempDir()
	solidBytes, err := os.ReadFile(filepath.Join("..", "..", "internal", "library", "scanner", "testdata", "solid-comic.cbr"))
	if err != nil {
		t.Fatalf("read solid-comic.cbr fixture: %v", err)
	}
	solidFile := filepath.Join(rootDir, "Series/vol01-solid.cbr")
	if err := os.MkdirAll(filepath.Dir(solidFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(solidFile, solidBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	beforeInfo, err := os.Stat(solidFile)
	if err != nil {
		t.Fatal(err)
	}

	transactor := postgres.NewTransactor(db.Pool)
	var (
		lib    domain.Library
		rootID string
	)
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		lib = domain.Library{Name: "Diag Daemon", Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain()}
		if err := tx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		rp, err := domain.NewRootPathIdentity([]byte(rootDir))
		if err != nil {
			return err
		}
		r := domain.LibraryRoot{LibraryID: lib.ID, Path: rp, State: domain.LibraryRootStateOnline}
		if err := tx.Libraries().CreateLibraryRoot(ctx, &r); err != nil {
			return err
		}
		rootID = r.ID
		return nil
	}); err != nil {
		t.Fatalf("seed library: %v", err)
	}

	fmtReg := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), rar.Format(), sevenzip.Format()} {
		if err := fmtReg.Register(f); err != nil {
			t.Fatalf("register format %s: %v", f.Name, err)
		}
	}
	sc, err := scanner.NewScanner(transactor, scanner.Options{})
	if err != nil {
		t.Fatalf("NewScanner: %v", err)
	}
	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: fmtReg})
	if err != nil || res.IndexedCount != 1 {
		t.Fatalf("ScanLibrary = (%+v, %v), want 1 indexed", res, err)
	}

	// Verify source file was untouched by scan.
	afterInfo, err := os.Stat(solidFile)
	if err != nil {
		t.Fatal(err)
	}
	if afterInfo.Size() != beforeInfo.Size() || !afterInfo.ModTime().Equal(beforeInfo.ModTime()) {
		t.Fatalf("source file mutated during scan")
	}

	// Attach a second ordinary CBZ asset to the same volume and mark the solid CBR asset restricted for reader.
	var (
		solidAsset domain.MediaAsset
		plainAsset domain.MediaAsset
		noFileVol  domain.Volume
	)
	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		assets, err := tx.CatalogueWrites().ListAssetsByRoot(ctx, rootID)
		if err != nil {
			return err
		}
		if len(assets) != 1 {
			t.Fatalf("expected 1 scanned asset, got %d", len(assets))
		}
		solidAsset = assets[0]

		ident := domain.NewPathIdentity([]byte("Series/vol01-plain.cbz"))
		plainAsset = domain.MediaAsset{
			VolumeID:       solidAsset.VolumeID,
			LibraryRootID:  rootID,
			RelPathBytes:   ident.Bytes,
			RelPathDisplay: ident.Display,
			RelPathMatch:   ident.Match,
			FileSize:       128,
			Format:         domain.MediaFormatCBZ,
			PageCount:      6,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		if err := tx.CatalogueWrites().CreateAsset(ctx, &plainAsset); err != nil {
			return err
		}

		// Explicitly prefer the restricted solid asset on the volume.
		vol, err := tx.CatalogueWrites().GetVolumeByIDForUpdate(ctx, solidAsset.VolumeID)
		if err != nil {
			return err
		}
		pref := solidAsset.ID
		vol.PreferredAssetID = &pref
		if err := tx.CatalogueWrites().UpdateVolume(ctx, vol); err != nil {
			return err
		}

		noFileVol = domain.Volume{
			LibraryID: lib.ID,
			Kind:      domain.VolumeKindVolume,
			CreatedAt: now.Add(time.Second),
			UpdatedAt: now.Add(time.Second),
		}
		if err := tx.CatalogueWrites().CreateVolume(ctx, &noFileVol); err != nil {
			return err
		}

		labels := tx.Labels()
		if err := labels.EnsureBuiltInServerLabels(ctx); err != nil {
			return err
		}
		nsfw := domain.Label{ID: "lbl-d-nsfw", Name: "DaemonNSFW", Scope: domain.LabelScopeServer}
		if err := labels.CreateLabel(ctx, &nsfw); err != nil {
			return err
		}
		if err := labels.SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{
			UserID:  reader.ID,
			LabelID: nsfw.ID,
			Effect:  domain.PolicyEffectRestrict,
		}); err != nil {
			return err
		}
		il := domain.ItemLabel{LabelID: nsfw.ID, ItemType: domain.ItemTypeAsset, ItemID: solidAsset.ID}
		return labels.AssignItemLabel(ctx, &il)
	}); err != nil {
		t.Fatalf("seed joined variant fixture: %v", err)
	}

	// Read the stored asset.added event and verify it matches the persisted solid asset.
	var storedRaw []byte
	if err := db.QueryRow(ctx, `
		SELECT payload FROM domain_events
		WHERE kind = $1 AND aggregate_id = $2
		ORDER BY id ASC LIMIT 1`,
		string(domain.EventAssetAdded), solidAsset.ID,
	).Scan(&storedRaw); err != nil {
		t.Fatalf("query stored asset.added event: %v", err)
	}
	var storedEvent domain.AssetEventPayloadV1
	if err := json.Unmarshal(storedRaw, &storedEvent); err != nil {
		t.Fatalf("unmarshal stored event: %v", err)
	}
	if storedEvent.Diagnostics == nil || !storedEvent.Diagnostics.SolidArchive ||
		!reflect.DeepEqual(storedEvent.Diagnostics.ImageCodecs, []string{"jxl", "avif"}) {
		t.Fatalf("stored event diagnostics = %+v, want solid [jxl avif]", storedEvent.Diagnostics)
	}

	client := &http.Client{Timeout: 5 * time.Second}

	// Admin sees the preferred solid asset's diagnostics matching the stored event.
	code, body := doBasicGet(t, client, ts.URL+"/api/v1/volumes/"+solidAsset.VolumeID, admin.Username, "admin-pass-123")
	if code != http.StatusOK {
		t.Fatalf("admin GET volume = %d (%s), want 200", code, body)
	}
	var adminVol app.Volume
	if err := json.Unmarshal([]byte(body), &adminVol); err != nil {
		t.Fatalf("unmarshal admin volume: %v", err)
	}
	if adminVol.Diagnostics == nil || adminVol.Diagnostics.AssetID != storedEvent.AssetID ||
		adminVol.Diagnostics.SolidArchive != storedEvent.Diagnostics.SolidArchive ||
		!reflect.DeepEqual(adminVol.Diagnostics.ImageCodecs, storedEvent.Diagnostics.ImageCodecs) {
		t.Fatalf("admin volume diagnostics = %+v, want match with stored event %+v", adminVol.Diagnostics, storedEvent.Diagnostics)
	}

	// Reader with restriction on the solid asset sees only the ordinary CBZ asset on both list and detail.
	code, listBody := doBasicGet(t, client, ts.URL+"/api/v1/volumes?limit=10", reader.Username, "reader-pass-123")
	if code != http.StatusOK {
		t.Fatalf("reader GET volumes = %d (%s), want 200", code, listBody)
	}
	var readerPage app.VolumePage
	if err := json.Unmarshal([]byte(listBody), &readerPage); err != nil {
		t.Fatalf("unmarshal reader page: %v", err)
	}
	byID := make(map[string]app.Volume, len(readerPage.Items))
	for _, v := range readerPage.Items {
		byID[v.ID] = v
	}
	rv := byID[solidAsset.VolumeID]
	if rv.Diagnostics == nil || rv.Diagnostics.AssetID != plainAsset.ID ||
		rv.Diagnostics.SolidArchive || rv.Diagnostics.ImageCodecs == nil || len(rv.Diagnostics.ImageCodecs) != 0 {
		t.Fatalf("reader list diagnostics = %#v, want ordinary %s", rv.Diagnostics, plainAsset.ID)
	}
	if byID[noFileVol.ID].Diagnostics != nil {
		t.Fatalf("reader no-file volume diagnostics = %+v, want nil", byID[noFileVol.ID].Diagnostics)
	}
	if strings.Contains(listBody, solidAsset.ID) {
		t.Fatalf("reader list leaked restricted asset ID %s: %s", solidAsset.ID, listBody)
	}

	code, detailBody := doBasicGet(t, client, ts.URL+"/api/v1/volumes/"+solidAsset.VolumeID, reader.Username, "reader-pass-123")
	if code != http.StatusOK {
		t.Fatalf("reader GET volume = %d (%s), want 200", code, detailBody)
	}
	if strings.Contains(detailBody, solidAsset.ID) {
		t.Fatalf("reader detail leaked restricted asset ID %s: %s", solidAsset.ID, detailBody)
	}
	var readerVol app.Volume
	if err := json.Unmarshal([]byte(detailBody), &readerVol); err != nil {
		t.Fatalf("unmarshal reader detail: %v", err)
	}
	if readerVol.Diagnostics == nil || readerVol.Diagnostics.AssetID != plainAsset.ID ||
		readerVol.Diagnostics.SolidArchive || len(readerVol.Diagnostics.ImageCodecs) != 0 {
		t.Fatalf("reader detail diagnostics = %#v, want ordinary %s", readerVol.Diagnostics, plainAsset.ID)
	}

	// Verify no reading progress rows were created by browsing.
	var progCount int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM reading_progress`).Scan(&progCount); err != nil {
		t.Fatal(err)
	}
	if progCount != 0 {
		t.Fatalf("passive browsing created %d reading_progress rows, want 0", progCount)
	}
}
