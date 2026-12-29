package scanner_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

type recordedAssetEvent struct {
	id      int64
	kind    domain.EventKind
	aggID   string
	raw     json.RawMessage
	payload domain.AssetEventPayloadV1
}

func readAllAssetEvents(ctx context.Context, t *testing.T, db *testdb.TestDB) []recordedAssetEvent {
	t.Helper()
	rows, err := db.Query(ctx, `
		SELECT id, kind, aggregate_id, payload
		FROM domain_events
		WHERE aggregate_type = $1
		ORDER BY id ASC`,
		domain.AggregateTypeAsset,
	)
	if err != nil {
		t.Fatalf("query domain_events: %v", err)
	}
	defer rows.Close()

	var out []recordedAssetEvent
	for rows.Next() {
		var (
			ev   recordedAssetEvent
			kind string
		)
		if err := rows.Scan(&ev.id, &kind, &ev.aggID, &ev.raw); err != nil {
			t.Fatalf("scan domain_event: %v", err)
		}
		ev.kind = domain.EventKind(kind)
		if err := json.Unmarshal(ev.raw, &ev.payload); err != nil {
			t.Fatalf("unmarshal event %d (%s): %v", ev.id, ev.kind, err)
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate domain_events: %v", err)
	}
	return out
}

func readRawAssetDiagnosticsJSON(ctx context.Context, t *testing.T, db *testdb.TestDB, assetID string) map[string]any {
	t.Helper()
	var raw []byte
	if err := db.QueryRow(ctx, `SELECT diagnostics FROM media_assets WHERE id = $1`, assetID).Scan(&raw); err != nil {
		t.Fatalf("select diagnostics for %s: %v", assetID, err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal diagnostics JSONB %s: %v", raw, err)
	}
	return out
}

func TestArchiveDiagnostics_ScanRescanReplaceMoveRestoreEvents(t *testing.T) {
	t.Parallel()
	db, transactor := setupIndexerTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	rootDir := t.TempDir()
	reg := newArchiveTestRegistry(t)

	solidCBR := readScannerFixture(t, "solid-comic.cbr")
	rar4CBR := readScannerFixture(t, "rar4-stored-comic.cbr")
	ordinaryCBZ := buildTestCBZ(t, map[string]string{
		"ComicInfo.xml": `<ComicInfo><Series>Ordinary Run</Series><Number>1</Number><Title>Plain</Title></ComicInfo>`,
		"001.jpg":       "fake-jpeg-bytes",
		"002.png":       "fake-png-bytes",
	})

	solidPath := filepath.Join(rootDir, "Solid/vol01.cbr")
	rar4Path := filepath.Join(rootDir, "Legacy/vol01.cbr")
	cbzPath := filepath.Join(rootDir, "Ordinary/vol01.cbz")
	writeDiskFile(t, solidPath, solidCBR)
	writeDiskFile(t, rar4Path, rar4CBR)
	writeDiskFile(t, cbzPath, ordinaryCBZ)

	lib, libRoots := seedLibrary(t, transactor, "Diag Matrix", domain.DefaultResolverChain(), []byte(rootDir))
	rootID := libRoots[0].ID

	// Scanner module reports the formats registered on its FormatRegistry.
	sc := mustScanner(t, transactor, scanner.Options{})
	mod, err := scanner.NewModule(sc, scanner.ModuleOptions{Formats: reg})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	if fmts := mod.ContainerFormats(); len(fmts) != 3 {
		t.Fatalf("Module.ContainerFormats() = %+v, want 3 formats", fmts)
	}

	// 1. Initial scan indexes solid mixed JXL/AVIF, single-codec RAR4, and ordinary CBZ without modifying files.
	beforeSnap := snapshotTree(t, rootDir)
	res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Workers: 2, Formats: reg})
	if err != nil || res.IndexedCount != 3 {
		t.Fatalf("initial scan = (%+v, %v), want 3 indexed", res, err)
	}
	assertTreeUnchanged(t, "root", rootDir, beforeSnap)

	assets := listAssetsForRoot(ctx, t, transactor, rootID)
	byPath := make(map[string]domain.MediaAsset, len(assets))
	for _, a := range assets {
		byPath[string(a.RelPathBytes)] = a
	}
	solidAsset := byPath["Solid/vol01.cbr"]
	rar4Asset := byPath["Legacy/vol01.cbr"]
	cbzAsset := byPath["Ordinary/vol01.cbz"]

	// Verify persisted JSONB readback.
	if got := solidAsset.Diagnostics; !got.SolidArchive || !reflect.DeepEqual(got.ImageCodecs, []string{"jxl", "avif"}) || got.InvalidUTF8Path {
		t.Fatalf("solid diagnostics = %+v", got)
	}
	if got := rar4Asset.Diagnostics; got.SolidArchive || !reflect.DeepEqual(got.ImageCodecs, []string{"jxl"}) || got.InvalidUTF8Path {
		t.Fatalf("rar4 diagnostics = %+v", got)
	}
	if got := cbzAsset.Diagnostics; got.SolidArchive || len(got.ImageCodecs) != 0 || got.InvalidUTF8Path {
		t.Fatalf("cbz diagnostics = %+v", got)
	}

	// Verify initial asset.added events carry exact compatibility snapshots (non-nil empty slice for CBZ).
	events := readAllAssetEvents(ctx, t, db)
	if len(events) != 3 {
		t.Fatalf("initial asset events = %d, want 3", len(events))
	}
	addedByAsset := make(map[string]recordedAssetEvent, 3)
	for _, ev := range events {
		if ev.kind != domain.EventAssetAdded {
			t.Fatalf("unexpected initial event kind %s", ev.kind)
		}
		addedByAsset[ev.aggID] = ev
	}
	if d := addedByAsset[solidAsset.ID].payload.Diagnostics; d == nil || !d.SolidArchive || !reflect.DeepEqual(d.ImageCodecs, []string{"jxl", "avif"}) {
		t.Fatalf("solid asset.added diagnostics = %+v", d)
	}
	if d := addedByAsset[rar4Asset.ID].payload.Diagnostics; d == nil || d.SolidArchive || !reflect.DeepEqual(d.ImageCodecs, []string{"jxl"}) {
		t.Fatalf("rar4 asset.added diagnostics = %+v", d)
	}
	if d := addedByAsset[cbzAsset.ID].payload.Diagnostics; d == nil || d.SolidArchive || d.ImageCodecs == nil || len(d.ImageCodecs) != 0 {
		t.Fatalf("cbz asset.added diagnostics = %#v, want explicit empty []", d)
	}
	var cbzRaw map[string]json.RawMessage
	if err := json.Unmarshal(addedByAsset[cbzAsset.ID].raw, &cbzRaw); err != nil {
		t.Fatal(err)
	}
	assertDiagnosticsJSONEqual(t, "cbz event diagnostics", cbzRaw["diagnostics"], `{"image_codecs":[],"solid_archive":false}`)

	// 2. Unchanged rescan emits zero new asset events.
	res2, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || res2.UnchangedCount != 3 {
		t.Fatalf("unchanged rescan = (%+v, %v), want 3 unchanged", res2, err)
	}
	if after := readAllAssetEvents(ctx, t, db); len(after) != 3 {
		t.Fatalf("events after unchanged rescan = %d, want 3", len(after))
	}

	// 3. Same-path replacement: replace solid JXL/AVIF CBR with ordinary CBZ content at the same path.
	//    Must preserve asset/volume identity and reading progress, clear stale codecs & solid flag
	//    in JSONB, and emit exactly one existing asset.modified event with the cleared snapshot.
	userID := seedUserAndReadingProgress(ctx, t, db, transactor, "diag-reader", solidAsset, 1)
	prevEventCount := len(events)
	writeDiskFile(t, solidPath, ordinaryCBZ)
	future := time.Now().Add(3 * time.Second)
	if err := os.Chtimes(solidPath, future, future); err != nil {
		t.Fatal(err)
	}
	modRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || modRes.ModifiedCount != 1 {
		t.Fatalf("replace scan = (%+v, %v), want 1 modified", modRes, err)
	}
	replaced := mustGetAsset(ctx, t, transactor, solidAsset.ID)
	if replaced.VolumeID != solidAsset.VolumeID || replaced.Format != domain.MediaFormatCBZ ||
		replaced.Diagnostics.SolidArchive || len(replaced.Diagnostics.ImageCodecs) != 0 {
		t.Fatalf("replaced asset = %+v, want same volume ID, CBZ, cleared diagnostics", replaced)
	}
	rawJSONB := readRawAssetDiagnosticsJSON(ctx, t, db, solidAsset.ID)
	if _, hasCodecs := rawJSONB["image_codecs"]; hasCodecs {
		t.Fatalf("stale image_codecs remained in JSONB: %v", rawJSONB)
	}
	if _, hasSolid := rawJSONB["solid_archive"]; hasSolid {
		t.Fatalf("stale solid_archive remained in JSONB: %v", rawJSONB)
	}
	assertReadingProgressPreserved(ctx, t, db, userID, solidAsset.VolumeID, solidAsset.ID, 1)

	modEvents := readAllAssetEvents(ctx, t, db)[prevEventCount:]
	if len(modEvents) != 1 || modEvents[0].kind != domain.EventAssetModified || modEvents[0].aggID != solidAsset.ID {
		t.Fatalf("replace events = %+v, want single asset.modified for %s", modEvents, solidAsset.ID)
	}
	if modEvents[0].payload.Format != domain.MediaFormatCBZ {
		t.Fatalf("asset.modified format = %s, want CBZ", modEvents[0].payload.Format)
	}
	var modRaw map[string]json.RawMessage
	if err := json.Unmarshal(modEvents[0].raw, &modRaw); err != nil {
		t.Fatal(err)
	}
	assertDiagnosticsJSONEqual(t, "asset.modified cleared diagnostics", modRaw["diagnostics"], `{"image_codecs":[],"solid_archive":false}`)

	// 4. Move & remove/restore preserve diagnostics snapshot on moved, missing, and restored events.
	movedRAR4Path := filepath.Join(rootDir, "Moved/legacy.cbr")
	mustRenameDiskFile(t, rar4Path, movedRAR4Path)
	prevEventCount = len(readAllAssetEvents(ctx, t, db))
	mvRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || mvRes.MovedCount != 1 {
		t.Fatalf("move scan = (%+v, %v), want 1 moved", mvRes, err)
	}
	mvEvents := readAllAssetEvents(ctx, t, db)[prevEventCount:]
	if len(mvEvents) != 1 || mvEvents[0].kind != domain.EventAssetMoved || mvEvents[0].aggID != rar4Asset.ID {
		t.Fatalf("move events = %+v, want single asset.moved", mvEvents)
	}
	if d := mvEvents[0].payload.Diagnostics; d == nil || d.SolidArchive || !reflect.DeepEqual(d.ImageCodecs, []string{"jxl"}) {
		t.Fatalf("asset.moved diagnostics = %+v, want [jxl] non-solid", d)
	}

	if err := os.Remove(movedRAR4Path); err != nil {
		t.Fatal(err)
	}
	prevEventCount = len(readAllAssetEvents(ctx, t, db))
	missRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || missRes.MissingCount != 1 {
		t.Fatalf("missing scan = (%+v, %v), want 1 missing", missRes, err)
	}
	missEvents := readAllAssetEvents(ctx, t, db)[prevEventCount:]
	if len(missEvents) != 1 || missEvents[0].kind != domain.EventAssetMissing {
		t.Fatalf("missing events = %+v, want single asset.missing", missEvents)
	}
	if d := missEvents[0].payload.Diagnostics; d == nil || d.SolidArchive || !reflect.DeepEqual(d.ImageCodecs, []string{"jxl"}) {
		t.Fatalf("asset.missing diagnostics = %+v, want [jxl] non-solid", d)
	}

	writeDiskFile(t, movedRAR4Path, rar4CBR)
	prevEventCount = len(readAllAssetEvents(ctx, t, db))
	revRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{Formats: reg})
	if err != nil || revRes.RestoredCount != 1 {
		t.Fatalf("restore scan = (%+v, %v), want 1 restored", revRes, err)
	}
	revEvents := readAllAssetEvents(ctx, t, db)[prevEventCount:]
	if len(revEvents) != 1 || revEvents[0].kind != domain.EventAssetRestored {
		t.Fatalf("restore events = %+v, want single asset.restored", revEvents)
	}
	if d := revEvents[0].payload.Diagnostics; d == nil || d.SolidArchive || !reflect.DeepEqual(d.ImageCodecs, []string{"jxl"}) {
		t.Fatalf("asset.restored diagnostics = %+v, want [jxl] non-solid", d)
	}

	// Ensure default CBZ-only scan leaves persisted .cbr assets untouched (skipped by suffix filter, not marked missing).
	defaultRes, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || defaultRes.UnchangedCount != 1 || defaultRes.SkippedByReason[scanner.SkipReasonNonCBZ] != 2 || defaultRes.MissingCount != 0 {
		t.Fatalf("cbz-only scan = (%+v, %v), want unchanged=1 non_cbz=2 missing=0", defaultRes, err)
	}
	if got := mustGetAsset(ctx, t, transactor, rar4Asset.ID); got.Format != domain.MediaFormatCBR || !reflect.DeepEqual(got.Diagnostics.ImageCodecs, []string{"jxl"}) {
		t.Fatalf("cbz-only scan altered rar4 diagnostics: %+v", got)
	}

	// Confirm repository readback matches CatalogueWriteRepository.
	catRepo := postgres.NewCatalogueRepository(db.Pool)
	admin := domain.NewPrincipal(
		domain.User{ID: "u-diag-check", Username: "diag-check"},
		[]domain.Role{domain.BuiltInRoles()[0]},
		domain.CredentialKindPassword,
		"c-1",
		nil,
	)
	gotVol, err := catRepo.GetVolumeByID(ctx, storage.CatalogueReadScope{Principal: admin}, rar4Asset.VolumeID)
	if err != nil {
		t.Fatalf("CatalogueRepository.GetVolumeByID: %v", err)
	}
	if len(gotVol.Assets) != 1 || gotVol.Assets[0].Diagnostics.SolidArchive || !reflect.DeepEqual(gotVol.Assets[0].Diagnostics.ImageCodecs, []string{"jxl"}) {
		t.Fatalf("CatalogueRepository asset diagnostics = %+v, want [jxl] non-solid", gotVol.Assets)
	}
}

func assertDiagnosticsJSONEqual(t *testing.T, label string, raw json.RawMessage, want string) {
	t.Helper()
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		t.Fatalf("%s compact %s: %v", label, raw, err)
	}
	if buf.String() != want {
		t.Fatalf("%s JSON = %s, want %s", label, buf.String(), want)
	}
}
