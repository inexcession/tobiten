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

type metadataReadEnforcementSpec struct {
	callWithRepo func(ctx context.Context, repo *postgres.MetadataRepository, scope storage.CatalogueReadScope) error
}

// metadataReadEnforcementSpecs maps every exported method on MetadataRepository to its
// predicate-error propagation call. TestMetadataRepository_EveryMethodAppliesPredicate
// fails if any exported method lacks an entry here.
var metadataReadEnforcementSpecs = map[string]metadataReadEnforcementSpec{
	"GetSeriesMetadata": {
		callWithRepo: func(ctx context.Context, repo *postgres.MetadataRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.GetSeriesMetadata(ctx, scope, "s-any")
			return err
		},
	},
	"GetSeriesMetadataForUpdate": {
		callWithRepo: func(ctx context.Context, repo *postgres.MetadataRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.GetSeriesMetadataForUpdate(ctx, scope, "s-any")
			return err
		},
	},
	"GetVolumeMetadata": {
		callWithRepo: func(ctx context.Context, repo *postgres.MetadataRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.GetVolumeMetadata(ctx, scope, "v-any")
			return err
		},
	},
	"GetVolumeMetadataForUpdate": {
		callWithRepo: func(ctx context.Context, repo *postgres.MetadataRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.GetVolumeMetadataForUpdate(ctx, scope, "v-any")
			return err
		},
	},
	"VerifyVisibleSeries": {
		callWithRepo: func(ctx context.Context, repo *postgres.MetadataRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.VerifyVisibleSeries(ctx, scope, []string{"s-any"})
			return err
		},
	},
}

func TestMetadataRepository_VisibilityVariantsAndHiddenMemberships(t *testing.T) {
	t.Parallel()
	db, transactor := setupCatalogueWriteTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var (
		lib           domain.Library
		root          domain.LibraryRoot
		sAllowed      domain.Series
		sHidden       domain.Series
		sRestricted   domain.Series
		sTrashed      domain.Series
		volHiddenMem  domain.Volume
		volHiddenOnly domain.Volume
		volMixedVar   domain.Volume
		volMissHidden domain.Volume
		volTrulyMiss  domain.Volume
		volRestricted domain.Volume
		adminScope    storage.CatalogueReadScope
		readerScope   storage.CatalogueReadScope
		kidScope      storage.CatalogueReadScope
		blankKidScope storage.CatalogueReadScope
	)

	err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		var seedErr error
		lib, root = seedTestLibraryAndRoot(ctx, t, tx, "MetaLib", []byte("/srv/meta"))
		sAllowed = seedMembershipSeries(ctx, t, tx, lib.ID, "Allowed Series")
		sHidden = seedMembershipSeries(ctx, t, tx, lib.ID, "Hidden Secondary")
		sRestricted = seedMembershipSeries(ctx, t, tx, lib.ID, "Restricted Series")
		sTrashed = seedMembershipSeries(ctx, t, tx, lib.ID, "Trashed Series")

		lblAllow := domain.Label{ID: domain.MustNewID(), Scope: domain.LabelScopeServer, Name: "all-ages"}
		lblRestrict := domain.Label{ID: domain.MustNewID(), Scope: domain.LabelScopeServer, Name: "mature"}
		lblPrivate := domain.Label{ID: domain.MustNewID(), Scope: domain.LabelScopeUser, Name: "my-fav"}
		for _, lbl := range []*domain.Label{&lblAllow, &lblRestrict} {
			if seedErr = tx.Labels().CreateLabel(ctx, lbl); seedErr != nil {
				return seedErr
			}
		}

		adminUser := domain.User{ID: domain.MustNewID(), Username: "meta-admin", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
		if seedErr = tx.Users().CreateUser(ctx, &adminUser); seedErr != nil {
			return seedErr
		}
		adminRole, _ := tx.Users().GetRoleByName(ctx, domain.RoleAdminName)
		if seedErr = tx.Users().AssignUserRole(ctx, adminUser.ID, adminRole.ID); seedErr != nil {
			return seedErr
		}
		adminScope = storage.CatalogueReadScope{Principal: domain.NewPrincipal(adminUser, []domain.Role{*adminRole}, domain.CredentialKindPassword, "c-adm", nil)}

		readerScope = seedTestPrincipalScope(ctx, t, tx, "meta-reader")
		if seedErr = tx.Labels().SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{
			UserID:  readerScope.Principal.User.ID,
			LabelID: lblRestrict.ID,
			Effect:  domain.PolicyEffectRestrict,
		}); seedErr != nil {
			return seedErr
		}

		kidUser := domain.User{ID: domain.MustNewID(), Username: "meta-kid", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
		blankKid := domain.User{ID: domain.MustNewID(), Username: "meta-blank-kid", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
		for _, u := range []*domain.User{&kidUser, &blankKid} {
			if seedErr = tx.Users().CreateUser(ctx, u); seedErr != nil {
				return seedErr
			}
		}
		kidRole, _ := tx.Users().GetRoleByName(ctx, domain.RoleRestrictedReaderName)
		if seedErr = tx.Users().AssignUserRole(ctx, kidUser.ID, kidRole.ID); seedErr != nil {
			return seedErr
		}
		if seedErr = tx.Users().AssignUserRole(ctx, blankKid.ID, kidRole.ID); seedErr != nil {
			return seedErr
		}
		if seedErr = tx.Labels().SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{
			UserID:  kidUser.ID,
			LabelID: lblAllow.ID,
			Effect:  domain.PolicyEffectAllow,
		}); seedErr != nil {
			return seedErr
		}
		kidScope = storage.CatalogueReadScope{Principal: domain.NewPrincipal(kidUser, []domain.Role{*kidRole}, domain.CredentialKindPassword, "c-kid", nil)}
		blankKidScope = storage.CatalogueReadScope{Principal: domain.NewPrincipal(blankKid, []domain.Role{*kidRole}, domain.CredentialKindPassword, "c-bkid", nil)}

		// Create private user label for kid on sHidden — must NEVER grant access.
		lblPrivate.OwnerID = &kidUser.ID
		if seedErr = tx.Labels().CreateLabel(ctx, &lblPrivate); seedErr != nil {
			return seedErr
		}

		// Assign server labels on series.
		for _, assign := range []struct {
			lblID    string
			itemType domain.ItemType
			itemID   string
		}{
			{lblAllow.ID, domain.ItemTypeSeries, sAllowed.ID},
			{lblPrivate.ID, domain.ItemTypeSeries, sHidden.ID},
			{lblRestrict.ID, domain.ItemTypeSeries, sRestricted.ID},
			{domain.LabelMarkedForDeletionID, domain.ItemTypeSeries, sTrashed.ID},
		} {
			if seedErr = tx.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
				LabelID:  assign.lblID,
				ItemType: assign.itemType,
				ItemID:   assign.itemID,
			}); seedErr != nil {
				return seedErr
			}
		}

		// Volume with visible primary (sAllowed) + hidden secondary (sHidden) for kid.
		volHiddenMem = seedMembershipVolume(ctx, t, tx, lib.ID, domain.VolumeKindVolume, 1)
		pos1 := 1.0
		pos2 := 2.0
		if seedErr = tx.SeriesMemberships().SetVolumeMemberships(ctx, volHiddenMem.ID, []domain.SeriesMembership{
			mem(volHiddenMem.ID, sAllowed.ID, true, domain.MembershipKindSeries, &pos1, domain.MembershipSourceResolver),
			mem(volHiddenMem.ID, sHidden.ID, false, domain.MembershipKindSubSeries, &pos2, domain.MembershipSourceMetadata),
		}); seedErr != nil {
			return seedErr
		}

		// Volume whose only available asset is restricted for reader.
		volHiddenOnly = seedMembershipVolume(ctx, t, tx, lib.ID, domain.VolumeKindVolume, 2)
		astHidden := domain.MediaAsset{
			VolumeID:       volHiddenOnly.ID,
			LibraryRootID:  root.ID,
			RelPathBytes:   []byte("hidden-only.cbz"),
			RelPathDisplay: "hidden-only.cbz",
			RelPathMatch:   "hidden-only.cbz",
			FileSize:       100,
			Format:         domain.MediaFormatCBZ,
		}
		if seedErr = tx.CatalogueWrites().CreateAsset(ctx, &astHidden); seedErr != nil {
			return seedErr
		}
		if seedErr = tx.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  lblRestrict.ID,
			ItemType: domain.ItemTypeAsset,
			ItemID:   astHidden.ID,
		}); seedErr != nil {
			return seedErr
		}
		if seedErr = tx.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  lblAllow.ID,
			ItemType: domain.ItemTypeVolume,
			ItemID:   volHiddenOnly.ID,
		}); seedErr != nil {
			return seedErr
		}

		// Volume with one restricted and one visible variant.
		volMixedVar = seedMembershipVolume(ctx, t, tx, lib.ID, domain.VolumeKindVolume, 3)
		astRestricted := domain.MediaAsset{
			VolumeID:       volMixedVar.ID,
			LibraryRootID:  root.ID,
			RelPathBytes:   []byte("mixed-r.cbz"),
			RelPathDisplay: "mixed-r.cbz",
			RelPathMatch:   "mixed-r.cbz",
			FileSize:       100,
			Format:         domain.MediaFormatCBZ,
		}
		astVisible := domain.MediaAsset{
			VolumeID:       volMixedVar.ID,
			LibraryRootID:  root.ID,
			RelPathBytes:   []byte("mixed-v.cbz"),
			RelPathDisplay: "mixed-v.cbz",
			RelPathMatch:   "mixed-v.cbz",
			FileSize:       100,
			Format:         domain.MediaFormatCBZ,
		}
		if seedErr = tx.CatalogueWrites().CreateAsset(ctx, &astRestricted); seedErr != nil {
			return seedErr
		}
		if seedErr = tx.CatalogueWrites().CreateAsset(ctx, &astVisible); seedErr != nil {
			return seedErr
		}
		if seedErr = tx.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  lblRestrict.ID,
			ItemType: domain.ItemTypeAsset,
			ItemID:   astRestricted.ID,
		}); seedErr != nil {
			return seedErr
		}

		// Volume whose only missing asset is restricted for reader.
		volMissHidden = seedMembershipVolume(ctx, t, tx, lib.ID, domain.VolumeKindVolume, 4)
		now := time.Now().UTC()
		astMissR := domain.MediaAsset{
			VolumeID:       volMissHidden.ID,
			LibraryRootID:  root.ID,
			RelPathBytes:   []byte("miss-r.cbz"),
			RelPathDisplay: "miss-r.cbz",
			RelPathMatch:   "miss-r.cbz",
			FileSize:       100,
			Format:         domain.MediaFormatCBZ,
			MissingSince:   &now,
		}
		if seedErr = tx.CatalogueWrites().CreateAsset(ctx, &astMissR); seedErr != nil {
			return seedErr
		}
		if seedErr = tx.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  lblRestrict.ID,
			ItemType: domain.ItemTypeAsset,
			ItemID:   astMissR.ID,
		}); seedErr != nil {
			return seedErr
		}

		// Truly missing volume with zero assets.
		volTrulyMiss = seedMembershipVolume(ctx, t, tx, lib.ID, domain.VolumeKindVolume, 5)
		if seedErr = tx.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  lblAllow.ID,
			ItemType: domain.ItemTypeVolume,
			ItemID:   volTrulyMiss.ID,
		}); seedErr != nil {
			return seedErr
		}

		// Volume restricted via parent series membership.
		volRestricted = seedMembershipVolume(ctx, t, tx, lib.ID, domain.VolumeKindVolume, 6)
		return tx.SeriesMemberships().SetVolumeMemberships(ctx, volRestricted.ID, []domain.SeriesMembership{
			mem(volRestricted.ID, sRestricted.ID, true, domain.MembershipKindSeries, &pos1, domain.MembershipSourceResolver),
		})
	})
	if err != nil {
		t.Fatalf("seed fixture: %v", err)
	}

	repo := postgres.NewMetadataRepository(db.Pool)

	// Series visibility matrix.
	if _, err := repo.GetSeriesMetadata(ctx, readerScope, sRestricted.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("reader restricted series = %v, want ErrNotFound", err)
	}
	if _, err := repo.GetSeriesMetadata(ctx, readerScope, sTrashed.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("reader trashed series = %v, want ErrNotFound", err)
	}
	if _, err := repo.GetSeriesMetadata(ctx, kidScope, sHidden.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("kid private-label-only series = %v, want ErrNotFound", err)
	}
	if _, err := repo.GetSeriesMetadata(ctx, blankKidScope, sAllowed.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("blank kid fail-closed series = %v, want ErrNotFound", err)
	}

	// VerifyVisibleSeries omits absent and invisible series identically.
	visKid, err := repo.VerifyVisibleSeries(ctx, kidScope, []string{sAllowed.ID, sHidden.ID, sRestricted.ID, "missing-id"})
	if err != nil {
		t.Fatalf("VerifyVisibleSeries(kid): %v", err)
	}
	if len(visKid) != 1 || visKid[sAllowed.ID].LibraryID != lib.ID {
		t.Fatalf("VerifyVisibleSeries(kid) = %+v, want only %s", visKid, sAllowed.ID)
	}

	// Volume hidden-membership check.
	kidVolRec, err := repo.GetVolumeMetadata(ctx, kidScope, volHiddenMem.ID)
	if err != nil {
		t.Fatalf("kid GetVolumeMetadata(volHiddenMem): %v", err)
	}
	if len(kidVolRec.Memberships) != 1 || kidVolRec.Memberships[0].SeriesID != sAllowed.ID {
		t.Fatalf("kid visible memberships = %+v, want only %s", kidVolRec.Memberships, sAllowed.ID)
	}
	if !kidVolRec.HasHiddenMemberships {
		t.Fatalf("expected HasHiddenMemberships=true for kid on volHiddenMem")
	}
	if kidVolRec.MembershipStateDigest == "" {
		t.Fatalf("expected non-empty MembershipStateDigest")
	}

	adminVolRec, err := repo.GetVolumeMetadata(ctx, adminScope, volHiddenMem.ID)
	if err != nil {
		t.Fatalf("admin GetVolumeMetadata(volHiddenMem): %v", err)
	}
	if len(adminVolRec.Memberships) != 2 || adminVolRec.HasHiddenMemberships {
		t.Fatalf("admin memberships = %+v (hidden=%v), want 2 and hidden=false", adminVolRec.Memberships, adminVolRec.HasHiddenMemberships)
	}

	// Variant visibility checks.
	if _, err := repo.GetVolumeMetadata(ctx, readerScope, volHiddenOnly.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("reader restricted-only variant = %v, want ErrNotFound", err)
	}
	if _, err := repo.GetVolumeMetadata(ctx, readerScope, volMissHidden.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("reader missing-only restricted variant = %v, want ErrNotFound", err)
	}
	if _, err := repo.GetVolumeMetadata(ctx, readerScope, volRestricted.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("reader restricted-series volume = %v, want ErrNotFound", err)
	}
	if _, err := repo.GetVolumeMetadata(ctx, readerScope, volMixedVar.ID); err != nil {
		t.Fatalf("reader mixed variant should be visible: %v", err)
	}
	if _, err := repo.GetVolumeMetadata(ctx, kidScope, volTrulyMiss.ID); err != nil {
		t.Fatalf("kid truly missing 0-asset allowed volume should be visible: %v", err)
	}

	// ForUpdate outside a transaction fails closed.
	if _, err := repo.GetSeriesMetadataForUpdate(ctx, adminScope, sAllowed.ID); !errors.Is(err, storage.ErrTransactionRequired) {
		t.Fatalf("GetSeriesMetadataForUpdate outside tx = %v, want ErrTransactionRequired", err)
	}
	if _, err := repo.GetVolumeMetadataForUpdate(ctx, adminScope, volHiddenMem.ID); !errors.Is(err, storage.ErrTransactionRequired) {
		t.Fatalf("GetVolumeMetadataForUpdate outside tx = %v, want ErrTransactionRequired", err)
	}

	// ForUpdate reloads label policy after acquiring row lock in READ COMMITTED.
	lblLate := domain.Label{ID: domain.MustNewID(), Scope: domain.LabelScopeServer, Name: "late-restrict"}
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		if err := tx.Labels().CreateLabel(ctx, &lblLate); err != nil {
			return err
		}
		return tx.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  lblLate.ID,
			ItemType: domain.ItemTypeSeries,
			ItemID:   sAllowed.ID,
		})
	}); err != nil {
		t.Fatalf("create late-restrict label: %v", err)
	}

	holderLocked := make(chan struct{})
	releaseHolder := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
			if _, err := tx.CatalogueWrites().GetSeriesByIDForUpdate(ctx, sAllowed.ID); err != nil {
				return err
			}
			if err := tx.Labels().SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{
				UserID:  readerScope.Principal.User.ID,
				LabelID: lblLate.ID,
				Effect:  domain.PolicyEffectRestrict,
			}); err != nil {
				return err
			}
			close(holderLocked)
			<-releaseHolder
			return nil
		})
	}()

	<-holderLocked
	waiterDone := make(chan error, 1)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		waiterDone <- transactor.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
			_, err := tx.Metadata().GetSeriesMetadataForUpdate(ctx, readerScope, sAllowed.ID)
			return err
		})
	}()

	if err := testdb.WaitForLockWaiter(ctx, db, "query ILIKE '%FOR UPDATE OF s%'", 1, exited); err != nil {
		close(releaseHolder)
		t.Fatalf("wait for lock waiter: %v", err)
	}
	close(releaseHolder)
	if err := <-holderDone; err != nil {
		t.Fatalf("holder tx: %v", err)
	}
	if err := <-waiterDone; !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("waiter GetSeriesMetadataForUpdate after concurrent restriction = %v, want ErrNotFound", err)
	}
}

func TestMetadataRepository_PreservesInternalSortFields(t *testing.T) {
	t.Parallel()
	db, transactor := setupCatalogueWriteTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	var (
		ser   domain.Series
		vol   domain.Volume
		admin *domain.Principal
	)
	kana := "どろへどろ"
	lang := "ja"
	volTitle := "The First"
	volSort := "First, The"
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		lib, _ := seedTestLibraryAndRoot(ctx, t, tx, "MetaSort", []byte("/srv/metasort"))
		cw := tx.CatalogueWrites()
		ser = domain.Series{
			LibraryID:   lib.ID,
			Title:       "Dorohedoro",
			ReadingKana: &kana,
			Language:    &lang,
			Status:      domain.SeriesStatusOngoing,
		}
		if err := cw.CreateSeries(ctx, &ser); err != nil {
			return err
		}
		vol = domain.Volume{
			LibraryID: lib.ID,
			Kind:      domain.VolumeKindVolume,
			Title:     &volTitle,
			TitleSort: &volSort,
		}
		if err := cw.CreateVolume(ctx, &vol); err != nil {
			return err
		}
		adminRole := domain.BuiltInRoles()[0]
		u := domain.User{ID: "u-meta-sort-admin", Username: "meta-sort-admin"}
		if err := tx.Users().CreateUser(ctx, &u); err != nil {
			return err
		}
		admin = domain.NewPrincipal(u, []domain.Role{adminRole}, domain.CredentialKindPassword, "c-ms", nil)
		return nil
	}); err != nil {
		t.Fatalf("seed failed: %v", err)
	}

	metaRepo := postgres.NewMetadataRepository(db.Pool)
	scope := storage.CatalogueReadScope{Principal: admin}
	serRec, err := metaRepo.GetSeriesMetadata(ctx, scope, ser.ID)
	if err != nil {
		t.Fatal(err)
	}
	if serRec.Series.ReadingKana == nil || *serRec.Series.ReadingKana != kana {
		t.Fatalf("GetSeriesMetadata ReadingKana = %v, want %q", serRec.Series.ReadingKana, kana)
	}
	volRec, err := metaRepo.GetVolumeMetadata(ctx, scope, vol.ID)
	if err != nil {
		t.Fatal(err)
	}
	if volRec.Volume.TitleSort == nil || *volRec.Volume.TitleSort != volSort {
		t.Fatalf("GetVolumeMetadata TitleSort = %v, want %q", volRec.Volume.TitleSort, volSort)
	}
}
