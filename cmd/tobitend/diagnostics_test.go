package main

import (
	"archive/zip"
	"bytes"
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

func buildDiagnosticPlainCBZ(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	files := map[string]string{
		"ComicInfo.xml": `<ComicInfo><Series>Ordinary Run</Series><Number>1</Number><Title>Plain</Title></ComicInfo>`,
		"001.jpg":       "plain-jpeg",
		"002.png":       "plain-png",
	}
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

func loadStoredAssetAddedEvent(ctx context.Context, t *testing.T, db *testdb.TestDB, assetID string) domain.AssetEventPayloadV1 {
	t.Helper()
	var raw []byte
	if err := db.QueryRow(ctx, `
		SELECT payload FROM domain_events
		WHERE kind = $1 AND aggregate_id = $2
		ORDER BY id ASC LIMIT 1`,
		string(domain.EventAssetAdded), assetID,
	).Scan(&raw); err != nil {
		t.Fatalf("query stored asset.added event for %s: %v", assetID, err)
	}
	var ev domain.AssetEventPayloadV1
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatalf("unmarshal stored event for %s: %v", assetID, err)
	}
	return ev
}

func assertVolumeDiagnosticsMatchEventAndAsset(
	t *testing.T,
	label string,
	got *app.VolumeDiagnostics,
	asset domain.MediaAsset,
	ev domain.AssetEventPayloadV1,
	wantCodecs []string,
	wantSolid bool,
) {
	t.Helper()
	wantSnap := asset.Diagnostics.CompatibilityDiagnostics()
	if ev.Diagnostics == nil || ev.AssetID != asset.ID ||
		ev.Diagnostics.SolidArchive != wantSolid || !reflect.DeepEqual(ev.Diagnostics.ImageCodecs, wantCodecs) ||
		ev.Diagnostics.SolidArchive != wantSnap.SolidArchive || !reflect.DeepEqual(ev.Diagnostics.ImageCodecs, wantSnap.ImageCodecs) {
		t.Fatalf("%s event diagnostics = %#v (asset=%+v), want solid=%v codecs=%#v", label, ev.Diagnostics, wantSnap, wantSolid, wantCodecs)
	}
	if got == nil || got.AssetID != asset.ID || got.SolidArchive != wantSolid ||
		got.ImageCodecs == nil || !reflect.DeepEqual(got.ImageCodecs, wantCodecs) ||
		got.AssetID != ev.AssetID || got.SolidArchive != ev.Diagnostics.SolidArchive ||
		!reflect.DeepEqual(got.ImageCodecs, ev.Diagnostics.ImageCodecs) {
		t.Fatalf("%s API diagnostics = %#v, want match with asset=%s event=%#v", label, got, asset.ID, ev.Diagnostics)
	}
}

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

	// Scan real mixed solid CBR, single-codec stored RAR4, and ordinary CBZ into a disposable temp root.
	rootDir := t.TempDir()
	solidBytes, err := os.ReadFile(filepath.Join("..", "..", "internal", "library", "scanner", "testdata", "solid-comic.cbr"))
	if err != nil {
		t.Fatalf("read solid-comic.cbr fixture: %v", err)
	}
	rar4Bytes, err := os.ReadFile(filepath.Join("..", "..", "internal", "library", "scanner", "testdata", "rar4-stored-comic.cbr"))
	if err != nil {
		t.Fatalf("read rar4-stored-comic.cbr fixture: %v", err)
	}
	cbzBytes := buildDiagnosticPlainCBZ(t)

	type diskFixture struct {
		rel  string
		data []byte
	}
	fixtures := []diskFixture{
		{rel: "Solid/vol01-solid.cbr", data: solidBytes},
		{rel: "Legacy/vol01-rar4.cbr", data: rar4Bytes},
		{rel: "Ordinary/vol01-plain.cbz", data: cbzBytes},
	}
	beforeInfo := make(map[string]os.FileInfo, len(fixtures))
	for _, f := range fixtures {
		full := filepath.Join(rootDir, f.rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, f.data, 0o600); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(full)
		if err != nil {
			t.Fatal(err)
		}
		beforeInfo[f.rel] = info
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
	if err != nil || res.IndexedCount != len(fixtures) {
		t.Fatalf("ScanLibrary = (%+v, %v), want %d indexed", res, err, len(fixtures))
	}

	// Verify none of the scanned source archives were modified.
	for _, f := range fixtures {
		after, err := os.Stat(filepath.Join(rootDir, f.rel))
		if err != nil {
			t.Fatal(err)
		}
		before := beforeInfo[f.rel]
		if after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) {
			t.Fatalf("source file %s mutated during scan", f.rel)
		}
	}

	// Attach a plain CBZ fallback variant to the solid volume, restrict the solid asset for reader,
	// and add a volume with zero assets for explicit null diagnostics.
	var (
		solidAsset domain.MediaAsset
		rar4Asset  domain.MediaAsset
		cbzAsset   domain.MediaAsset
		plainAsset domain.MediaAsset
		noFileVol  domain.Volume
	)
	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		assets, err := tx.CatalogueWrites().ListAssetsByRoot(ctx, rootID)
		if err != nil {
			return err
		}
		if len(assets) != len(fixtures) {
			t.Fatalf("expected %d scanned assets, got %d", len(fixtures), len(assets))
		}
		byPath := make(map[string]domain.MediaAsset, len(assets))
		for _, a := range assets {
			byPath[string(a.RelPathBytes)] = a
		}
		solidAsset = byPath["Solid/vol01-solid.cbr"]
		rar4Asset = byPath["Legacy/vol01-rar4.cbr"]
		cbzAsset = byPath["Ordinary/vol01-plain.cbz"]

		ident := domain.NewPathIdentity([]byte("Solid/vol01-fallback.cbz"))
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

		// Explicitly prefer the restricted solid asset on the solid volume.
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

	if solidAsset.VolumeID == rar4Asset.VolumeID || solidAsset.VolumeID == cbzAsset.VolumeID || rar4Asset.VolumeID == cbzAsset.VolumeID {
		t.Fatalf("expected distinct volumes for scanned fixtures, got solid=%s rar4=%s cbz=%s",
			solidAsset.VolumeID, rar4Asset.VolumeID, cbzAsset.VolumeID)
	}

	solidEvent := loadStoredAssetAddedEvent(ctx, t, db, solidAsset.ID)
	rar4Event := loadStoredAssetAddedEvent(ctx, t, db, rar4Asset.ID)
	cbzEvent := loadStoredAssetAddedEvent(ctx, t, db, cbzAsset.ID)

	client := &http.Client{Timeout: 5 * time.Second}

	// Admin list and detail match persisted asset and stored event for all three scanned controls.
	code, adminListBody := doBasicGet(t, client, ts.URL+"/api/v1/volumes?limit=10", admin.Username, "admin-pass-123")
	if code != http.StatusOK {
		t.Fatalf("admin GET volumes = %d (%s), want 200", code, adminListBody)
	}
	var adminPage app.VolumePage
	if err := json.Unmarshal([]byte(adminListBody), &adminPage); err != nil {
		t.Fatalf("unmarshal admin page: %v", err)
	}
	adminByID := make(map[string]app.Volume, len(adminPage.Items))
	for _, v := range adminPage.Items {
		adminByID[v.ID] = v
	}
	assertVolumeDiagnosticsMatchEventAndAsset(t, "admin list solid", adminByID[solidAsset.VolumeID].Diagnostics, solidAsset, solidEvent, []string{"jxl", "avif"}, true)
	assertVolumeDiagnosticsMatchEventAndAsset(t, "admin list rar4", adminByID[rar4Asset.VolumeID].Diagnostics, rar4Asset, rar4Event, []string{"jxl"}, false)
	assertVolumeDiagnosticsMatchEventAndAsset(t, "admin list cbz", adminByID[cbzAsset.VolumeID].Diagnostics, cbzAsset, cbzEvent, []string{}, false)
	if adminByID[noFileVol.ID].Diagnostics != nil {
		t.Fatalf("admin no-file volume diagnostics = %+v, want nil", adminByID[noFileVol.ID].Diagnostics)
	}
	if !strings.Contains(adminListBody, `"image_codecs":[],"solid_archive":false`) {
		t.Fatalf("expected explicit empty image_codecs and false solid_archive in admin list JSON: %s", adminListBody)
	}
	if !strings.Contains(adminListBody, `"diagnostics":null`) {
		t.Fatalf("expected explicit null diagnostics in admin list JSON: %s", adminListBody)
	}

	for _, tc := range []struct {
		label  string
		asset  domain.MediaAsset
		event  domain.AssetEventPayloadV1
		codecs []string
		solid  bool
	}{
		{"admin detail solid", solidAsset, solidEvent, []string{"jxl", "avif"}, true},
		{"admin detail rar4", rar4Asset, rar4Event, []string{"jxl"}, false},
		{"admin detail cbz", cbzAsset, cbzEvent, []string{}, false},
	} {
		code, body := doBasicGet(t, client, ts.URL+"/api/v1/volumes/"+tc.asset.VolumeID, admin.Username, "admin-pass-123")
		if code != http.StatusOK {
			t.Fatalf("%s GET = %d (%s), want 200", tc.label, code, body)
		}
		var vol app.Volume
		if err := json.Unmarshal([]byte(body), &vol); err != nil {
			t.Fatalf("%s unmarshal: %v", tc.label, err)
		}
		assertVolumeDiagnosticsMatchEventAndAsset(t, tc.label, vol.Diagnostics, tc.asset, tc.event, tc.codecs, tc.solid)
	}

	// Reader sees fallback CBZ on the solid volume without leaking the restricted asset ID,
	// plus the exact single-codec RAR4 and scanned ordinary CBZ diagnostics and null on noFileVol.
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
		t.Fatalf("reader list solid fallback diagnostics = %#v, want ordinary %s", rv.Diagnostics, plainAsset.ID)
	}
	assertVolumeDiagnosticsMatchEventAndAsset(t, "reader list rar4", byID[rar4Asset.VolumeID].Diagnostics, rar4Asset, rar4Event, []string{"jxl"}, false)
	assertVolumeDiagnosticsMatchEventAndAsset(t, "reader list cbz", byID[cbzAsset.VolumeID].Diagnostics, cbzAsset, cbzEvent, []string{}, false)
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
		readerVol.Diagnostics.SolidArchive || readerVol.Diagnostics.ImageCodecs == nil || len(readerVol.Diagnostics.ImageCodecs) != 0 {
		t.Fatalf("reader detail solid fallback diagnostics = %#v, want ordinary %s", readerVol.Diagnostics, plainAsset.ID)
	}

	// Verify reader detail also matches scanned single-codec RAR4 and ordinary CBZ.
	for _, tc := range []struct {
		label  string
		asset  domain.MediaAsset
		event  domain.AssetEventPayloadV1
		codecs []string
		solid  bool
	}{
		{"reader detail rar4", rar4Asset, rar4Event, []string{"jxl"}, false},
		{"reader detail cbz", cbzAsset, cbzEvent, []string{}, false},
	} {
		code, body := doBasicGet(t, client, ts.URL+"/api/v1/volumes/"+tc.asset.VolumeID, reader.Username, "reader-pass-123")
		if code != http.StatusOK {
			t.Fatalf("%s GET = %d (%s), want 200", tc.label, code, body)
		}
		var vol app.Volume
		if err := json.Unmarshal([]byte(body), &vol); err != nil {
			t.Fatalf("%s unmarshal: %v", tc.label, err)
		}
		assertVolumeDiagnosticsMatchEventAndAsset(t, tc.label, vol.Diagnostics, tc.asset, tc.event, tc.codecs, tc.solid)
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
