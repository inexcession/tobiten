package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestReadingProgressRepository_UpsertAndLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db := testdb.NewMigrated(t)
	userRepo := postgres.NewUserRepository(db.Pool)
	user := createSeededTestUser(ctx, t, userRepo, "prog-repo-user")
	now := time.Now().UTC().Truncate(time.Microsecond)

	if _, err := db.Exec(ctx, `
		INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at)
		VALUES ('lib-rp1', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now); err != nil {
		t.Fatalf("insert library: %v", err)
	}
	if _, err := db.Exec(ctx, `
		INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at)
		VALUES ('vol-rp1', 'lib-rp1', 'VOLUME', 1, 'Vol 1', 100, $1, $1)`, now); err != nil {
		t.Fatalf("insert volume: %v", err)
	}

	// Non-transactional lock call fails closed with ErrTransactionRequired.
	poolRepo := postgres.NewReadingProgressRepository(db.Pool)
	if err := poolRepo.AcquireUserSeriesProgressLock(ctx, user.ID, "ser-1"); !errors.Is(err, storage.ErrTransactionRequired) {
		t.Fatalf("non-tx AcquireUserSeriesProgressLock = %v, want ErrTransactionRequired", err)
	}
	if err := poolRepo.AcquireUserVolumeProgressLock(ctx, user.ID, "vol-rp1"); !errors.Is(err, storage.ErrTransactionRequired) {
		t.Fatalf("non-tx AcquireUserVolumeProgressLock = %v, want ErrTransactionRequired", err)
	}

	// Invalid locator (missing asset_id) is rejected by UpsertReadingProgress.
	p0 := 0
	bad := &domain.ReadingProgress{
		UserID:           user.ID,
		VolumeID:         "vol-rp1",
		Locator:          domain.Locator{Type: domain.LocatorTypePage, Page: &p0},
		TotalProgression: 0.5,
		Source:           "KOMGA",
		Completed:        false,
		UpdatedAt:        now,
	}
	if err := poolRepo.UpsertReadingProgress(ctx, bad); !errors.Is(err, domain.ErrMissingLocatorAssetID) {
		t.Fatalf("invalid locator UpsertReadingProgress = %v, want ErrMissingLocatorAssetID", err)
	}

	// Valid insert and subsequent update round-trip cleanly inside a transaction.
	digest := &domain.LocatorDigest{Kind: domain.DigestKindXXH364Partial, Value: "deadbeef01234567"}
	device := "tablet"
	transactor := postgres.NewTransactor(db.Pool)
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		rpRepo := tx.ReadingProgress()
		if err := rpRepo.AcquireUserSeriesProgressLock(ctx, "", "ser-1"); !errors.Is(err, domain.ErrEmptyUserID) {
			t.Fatalf("empty user lock = %v, want ErrEmptyUserID", err)
		}
		if err := rpRepo.AcquireUserSeriesProgressLock(ctx, user.ID, ""); !errors.Is(err, domain.ErrEmptySeriesID) {
			t.Fatalf("empty series lock = %v, want ErrEmptySeriesID", err)
		}
		if err := rpRepo.AcquireUserSeriesProgressLock(ctx, user.ID, "ser-1"); err != nil {
			return err
		}
		if err := rpRepo.AcquireUserVolumeProgressLock(ctx, "", "vol-rp1"); !errors.Is(err, domain.ErrEmptyUserID) {
			t.Fatalf("empty user volume lock = %v, want ErrEmptyUserID", err)
		}
		if err := rpRepo.AcquireUserVolumeProgressLock(ctx, user.ID, ""); !errors.Is(err, domain.ErrEmptyVolumeID) {
			t.Fatalf("empty volume lock = %v, want ErrEmptyVolumeID", err)
		}
		if err := rpRepo.AcquireUserVolumeProgressLock(ctx, user.ID, "vol-rp1"); err != nil {
			return err
		}
		rp := &domain.ReadingProgress{
			UserID:           user.ID,
			VolumeID:         "vol-rp1",
			Locator:          domain.NewPageLocator(12, 100, "ast-1", digest),
			TotalProgression: 0.12,
			Device:           &device,
			Source:           "KOMGA",
			Completed:        false,
			UpdatedAt:        now,
		}
		if err := rpRepo.UpsertReadingProgress(ctx, rp); err != nil {
			return err
		}
		if rp.Completed || rp.Locator.Page == nil || *rp.Locator.Page != 12 {
			t.Fatalf("unexpected inserted row: %+v", rp)
		}

		rp.Completed = true
		rp.TotalProgression = 1.0
		rp.UpdatedAt = now.Add(time.Minute)
		if err := rpRepo.UpsertReadingProgress(ctx, rp); err != nil {
			return err
		}
		if !rp.Completed || rp.TotalProgression != 1.0 || rp.Locator.Page == nil || *rp.Locator.Page != 12 {
			t.Fatalf("unexpected updated row: %+v", rp)
		}

		// Delete another user's non-existent row returns false and leaves user's row intact.
		otherDeleted, err := rpRepo.DeleteReadingProgress(ctx, "other-user", "vol-rp1")
		if err != nil {
			return err
		}
		if otherDeleted {
			t.Fatalf("expected DeleteReadingProgress for other user to return false")
		}

		// Delete user's row returns true; retry returns false.
		deleted, err := rpRepo.DeleteReadingProgress(ctx, user.ID, "vol-rp1")
		if err != nil {
			return err
		}
		if !deleted {
			t.Fatalf("expected DeleteReadingProgress to return true")
		}
		deletedAgain, err := rpRepo.DeleteReadingProgress(ctx, user.ID, "vol-rp1")
		if err != nil {
			return err
		}
		if deletedAgain {
			t.Fatalf("expected repeated DeleteReadingProgress to return false")
		}

		// Text locator with zero progression, zero total_progression, and CFI round-trips verbatim.
		cfi := "epubcfi(/6/4!/2/1:0)"
		textRP := &domain.ReadingProgress{
			UserID:           user.ID,
			VolumeID:         "vol-rp1",
			Locator:          domain.NewTextLocator("OEBPS/ch01.xhtml", 0.0, &cfi, "ast-epub-1", digest),
			TotalProgression: 0.0,
			Device:           &device,
			Source:           "REST",
			Completed:        false,
			UpdatedAt:        now.Add(2 * time.Minute),
		}
		if err := rpRepo.UpsertReadingProgress(ctx, textRP); err != nil {
			return err
		}
		catRepo := postgres.NewCatalogueRepository(db.Pool)
		loaded, err := catRepo.GetReadingProgress(ctx, storage.CatalogueReadScope{
			Principal: domain.NewPrincipal(*user, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "cred-rp", nil),
		}, "vol-rp1")
		if err != nil {
			return err
		}
		if loaded.Locator.Type != domain.LocatorTypeText ||
			loaded.Locator.Href != "OEBPS/ch01.xhtml" ||
			loaded.Locator.Progression == nil || *loaded.Locator.Progression != 0.0 ||
			loaded.Locator.CFI == nil || *loaded.Locator.CFI != cfi ||
			loaded.TotalProgression != 0.0 ||
			loaded.Locator.AssetID != "ast-epub-1" ||
			loaded.Locator.AssetDigest == nil || *loaded.Locator.AssetDigest != *digest {
			t.Fatalf("text locator round-trip mismatch: %+v (loc=%+v)", loaded, loaded.Locator)
		}
		return nil
	}); err != nil {
		t.Fatalf("tx failed: %v", err)
	}
}
