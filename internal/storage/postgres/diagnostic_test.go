package postgres_test

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
)

func TestAssetDiagnostics_JSONBReplacementAndLegacyEvents(t *testing.T) {
	t.Parallel()
	db, transactor := setupCatalogueWriteTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	now := time.Now().UTC().Truncate(time.Microsecond)
	var (
		lib     domain.Library
		root    domain.LibraryRoot
		vol     domain.Volume
		assetID string
	)
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		lib, root = seedTestLibraryAndRoot(ctx, t, tx, "Diag Storage", []byte("/srv/diag"))
		vol = domain.Volume{LibraryID: lib.ID, Kind: domain.VolumeKindVolume, CreatedAt: now, UpdatedAt: now}
		if err := tx.CatalogueWrites().CreateVolume(ctx, &vol); err != nil {
			return err
		}
		ident := mustRelPath(t, []byte("Solid/v1.cbr"))
		a := domain.MediaAsset{
			VolumeID:       vol.ID,
			LibraryRootID:  root.ID,
			RelPathBytes:   ident.Bytes,
			RelPathDisplay: ident.Display,
			RelPathMatch:   ident.Match,
			FileSize:       1024,
			Format:         domain.MediaFormatCBR,
			PageCount:      4,
			Diagnostics: domain.AssetDiagnostics{
				SolidArchive:    true,
				ImageCodecs:     []string{"jxl", "avif"},
				InvalidUTF8Path: false,
			},
			CreatedAt: now,
			UpdatedAt: now,
		}
		if err := tx.CatalogueWrites().CreateAsset(ctx, &a); err != nil {
			return err
		}
		assetID = a.ID

		// Persist one legacy V1 event lacking diagnostics.
		legacyEv, err := domain.NewDomainEvent(
			domain.EventAssetAdded,
			domain.EventVersion1,
			domain.AggregateTypeAsset,
			assetID,
			json.RawMessage(`{"asset_id":"`+assetID+`","volume_id":"`+vol.ID+`","library_id":"`+lib.ID+`","library_root_id":"`+root.ID+`","format":"CBR","path_display":"Solid/v1.cbr"}`),
			now,
		)
		if err != nil {
			return err
		}
		return tx.Events().AppendEvent(ctx, &legacyEv)
	}); err != nil {
		t.Fatalf("seed diagnostics fixture: %v", err)
	}

	// Read back initial JSONB observation.
	var stored *domain.MediaAsset
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		var err error
		stored, err = tx.CatalogueWrites().GetAssetByID(ctx, assetID)
		return err
	}); err != nil {
		t.Fatalf("GetAssetByID: %v", err)
	}
	if !stored.Diagnostics.SolidArchive || !reflect.DeepEqual(stored.Diagnostics.ImageCodecs, []string{"jxl", "avif"}) {
		t.Fatalf("initial diagnostics = %+v, want solid + [jxl avif]", stored.Diagnostics)
	}

	// Replace content with ordinary CBZ clearing both solid_archive and image_codecs.
	updated := *stored
	updated.Format = domain.MediaFormatCBZ
	updated.Diagnostics = domain.AssetDiagnostics{SolidArchive: false, ImageCodecs: nil}
	updated.UpdatedAt = now.Add(time.Second)
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.CatalogueWrites().UpdateAssetContent(ctx, &updated); err != nil {
			return err
		}
		snap := updated.Diagnostics.CompatibilityDiagnostics()
		ev, err := domain.NewDomainEvent(
			domain.EventAssetModified,
			domain.EventVersion1,
			domain.AggregateTypeAsset,
			assetID,
			domain.AssetEventPayloadV1{
				AssetID:       assetID,
				VolumeID:      vol.ID,
				LibraryID:     lib.ID,
				LibraryRootID: root.ID,
				Format:        domain.MediaFormatCBZ,
				PathDisplay:   updated.RelPathDisplay,
				Diagnostics:   &snap,
			},
			now.Add(time.Second),
		)
		if err != nil {
			return err
		}
		return tx.Events().AppendEvent(ctx, &ev)
	}); err != nil {
		t.Fatalf("replace content: %v", err)
	}

	var rawJSONB []byte
	if err := db.QueryRow(ctx, `SELECT diagnostics FROM media_assets WHERE id = $1`, assetID).Scan(&rawJSONB); err != nil {
		t.Fatal(err)
	}
	if string(rawJSONB) != "{}" {
		t.Fatalf("raw cleared JSONB = %s, want {}", rawJSONB)
	}

	// Verify both legacy V1 event (Diagnostics == nil) and new modified event (explicit empty snapshot) decode cleanly.
	rows, err := db.Query(ctx, `SELECT kind, payload FROM domain_events WHERE aggregate_id = $1 ORDER BY id ASC`, assetID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var payloads []domain.AssetEventPayloadV1
	for rows.Next() {
		var (
			kind string
			raw  []byte
			p    domain.AssetEventPayloadV1
		)
		if err := rows.Scan(&kind, &raw); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			t.Fatalf("unmarshal %s: %v", kind, err)
		}
		payloads = append(payloads, p)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate domain_events: %v", err)
	}
	if len(payloads) != 2 {
		t.Fatalf("len(payloads) = %d, want 2", len(payloads))
	}
	if payloads[0].Diagnostics != nil {
		t.Fatalf("legacy event Diagnostics = %+v, want nil", payloads[0].Diagnostics)
	}
	if payloads[1].Diagnostics == nil || payloads[1].Diagnostics.SolidArchive ||
		payloads[1].Diagnostics.ImageCodecs == nil || len(payloads[1].Diagnostics.ImageCodecs) != 0 {
		t.Fatalf("modified event Diagnostics = %#v, want explicit empty snapshot", payloads[1].Diagnostics)
	}

	// Verify CatalogueRepository readback preserves cleared diagnostics.
	catRepo := postgres.NewCatalogueRepository(db.Pool)
	admin := domain.NewPrincipal(domain.User{ID: "u-admin", Username: "admin"}, []domain.Role{{ID: domain.RoleAdminID, Permissions: []domain.Permission{domain.PermissionLibraryRead}}}, domain.CredentialKindPassword, "c1", nil)
	gotVol, err := catRepo.GetVolumeByID(ctx, storage.CatalogueReadScope{Principal: admin}, vol.ID)
	if err != nil {
		t.Fatalf("GetVolumeByID: %v", err)
	}
	if len(gotVol.Assets) != 1 || gotVol.Assets[0].Diagnostics.SolidArchive || len(gotVol.Assets[0].Diagnostics.ImageCodecs) != 0 {
		t.Fatalf("CatalogueRepository asset diagnostics = %+v", gotVol.Assets)
	}
}
