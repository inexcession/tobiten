package postgres_test

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library"
	"github.com/inexcession/tobiten/internal/metadata/sortkey"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestSortRefresh_EndToEndMetadataAndRepositoryOrdering(t *testing.T) {
	t.Parallel()
	db, transactor := setupCatalogueWriteTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	curNow := time.Date(2027, 1, 2, 3, 0, 0, 0, time.UTC)
	svc, err := library.NewMetadataService(transactor, transactor, library.MetadataServiceOptions{
		Now: func() time.Time { return curNow },
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		lib   domain.Library
		admin *domain.Principal
		sEn   domain.Series
		sDe   domain.Series
		sFr   domain.Series
		sJa   domain.Series
		sV2   domain.Series
		sV10  domain.Series
	)
	strPtr := func(s string) *string { return &s }

	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		lib, _ = seedTestLibraryAndRoot(ctx, t, tx, "SortRefreshE2E", []byte("/srv/sre2e"))
		cw := tx.CatalogueWrites()
		sEn = domain.Series{LibraryID: lib.ID, Title: "The Alpha", Language: strPtr("en"), Status: domain.SeriesStatusOngoing, CreatedAt: curNow, UpdatedAt: curNow}
		sDe = domain.Series{LibraryID: lib.ID, Title: "Der Beta", Language: strPtr("de"), Status: domain.SeriesStatusOngoing, CreatedAt: curNow, UpdatedAt: curNow}
		sFr = domain.Series{LibraryID: lib.ID, Title: "Les Gamma", Language: strPtr("fr"), Status: domain.SeriesStatusOngoing, CreatedAt: curNow, UpdatedAt: curNow}
		sJa = domain.Series{LibraryID: lib.ID, Title: "Zeta Display", Language: strPtr("ja"), ReadingKana: strPtr("あああ"), RomajiTitle: strPtr("Zulu Romaji"), OriginalTitle: strPtr("原題"), Status: domain.SeriesStatusOngoing, CreatedAt: curNow, UpdatedAt: curNow}
		sV2 = domain.Series{LibraryID: lib.ID, Title: "Series v2", Status: domain.SeriesStatusOngoing, CreatedAt: curNow, UpdatedAt: curNow}
		sV10 = domain.Series{LibraryID: lib.ID, Title: "Series v10", Status: domain.SeriesStatusOngoing, CreatedAt: curNow, UpdatedAt: curNow}
		for _, s := range []*domain.Series{&sEn, &sDe, &sFr, &sJa, &sV2, &sV10} {
			if err := cw.CreateSeries(ctx, s); err != nil {
				return err
			}
		}
		adminRole := domain.BuiltInRoles()[0]
		u := domain.User{ID: "u-sre2e-admin", Username: "sre2e-admin"}
		if err := tx.Users().CreateUser(ctx, &u); err != nil {
			return err
		}
		admin = domain.NewPrincipal(u, []domain.Role{adminRole}, domain.CredentialKindPassword, "c-sre2e", nil)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	catRepo := postgres.NewCatalogueRepository(db.Pool)
	scope := storage.CatalogueReadScope{Principal: admin}
	listOrder := func() []string {
		t.Helper()
		p, err := catRepo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
			LibraryID: lib.ID,
			Sort:      []storage.SortField{{Field: "title_sort"}},
			Limit:     50,
		})
		if err != nil {
			t.Fatal(err)
		}
		ids := make([]string, len(p.Items))
		for i, s := range p.Items {
			ids[i] = s.ID
		}
		return ids
	}

	wantInitial := []string{sEn.ID, sDe.ID, sFr.ID, sV2.ID, sV10.ID, sJa.ID}
	if got := listOrder(); !slices.Equal(got, wantInitial) {
		t.Fatalf("initial order = %v, want %v", got, wantInitial)
	}

	// Rename sEn to "The Omega" via MetadataService -> moves after "Series v10" while keeping article stripped.
	curNow = curNow.Add(time.Minute)
	snap, err := svc.GetSeriesMetadata(ctx, admin, sEn.ID)
	if err != nil {
		t.Fatal(err)
	}
	snap, err = svc.UpdateSeriesMetadata(ctx, admin, sEn.ID, app.UpdateSeriesMetadataRequest{
		Revision: snap.Revision,
		Title:    app.OptionalValue("The Omega"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if snap.TitleSort != "omega" {
		t.Fatalf("renamed title_sort = %q, want omega", snap.TitleSort)
	}
	wantRenamed := []string{sDe.ID, sFr.ID, sEn.ID, sV2.ID, sV10.ID, sJa.ID}
	if got := listOrder(); !slices.Equal(got, wantRenamed) {
		t.Fatalf("renamed order = %v, want %v", got, wantRenamed)
	}

	// Verify DB title_sort_key matches Go NaturalKey exactly after metadata edit.
	var dbKey []byte
	if err := db.QueryRow(ctx, `SELECT title_sort_key FROM series WHERE id = $1`, sEn.ID).Scan(&dbKey); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dbKey, sortkey.NaturalKey("omega")) {
		t.Fatalf("persisted title_sort_key mismatch after rename")
	}

	// Lock sEn to "000 First" -> moves to index 0; renaming title keeps it locked at index 0.
	curNow = curNow.Add(time.Minute)
	snap, err = svc.UpdateSeriesMetadata(ctx, admin, sEn.ID, app.UpdateSeriesMetadataRequest{
		Revision:  snap.Revision,
		TitleSort: app.OptionalValue("000 First"),
	})
	if err != nil {
		t.Fatal(err)
	}
	curNow = curNow.Add(time.Minute)
	snap, err = svc.UpdateSeriesMetadata(ctx, admin, sEn.ID, app.UpdateSeriesMetadataRequest{
		Revision: snap.Revision,
		Title:    app.OptionalValue("The ZZZ"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := listOrder(); got[0] != sEn.ID {
		t.Fatalf("locked manual series did not stay first: %v", got)
	}

	// Unlock -> regenerates "zzz" and moves behind "Series v10".
	curNow = curNow.Add(time.Minute)
	if _, err := svc.UpdateSeriesMetadata(ctx, admin, sEn.ID, app.UpdateSeriesMetadataRequest{
		Revision:     snap.Revision,
		LockedFields: app.OptionalValue(map[string]bool{app.LockKeyTitleSort: false}),
	}); err != nil {
		t.Fatal(err)
	}
	wantUnlocked := []string{sDe.ID, sFr.ID, sV2.ID, sV10.ID, sEn.ID, sJa.ID}
	if got := listOrder(); !slices.Equal(got, wantUnlocked) {
		t.Fatalf("unlocked order = %v, want %v", got, wantUnlocked)
	}

	// No spurious events when testdb checks event count on untouched sV2.
	if cnt := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, sV2.ID); cnt != 0 {
		t.Fatalf("untouched series emitted events: %d", cnt)
	}
}
