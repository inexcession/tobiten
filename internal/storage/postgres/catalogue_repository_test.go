package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

type catalogueEnforcementCtx struct {
	ctx       context.Context
	cat       *seededCatalogue
	repo      *postgres.CatalogueRepository
	admin     *domain.Principal
	adminPAT  *domain.Principal
	reader    *domain.Principal
	timmy     *domain.Principal
	multiRole *domain.Principal
}

type catalogueReadEnforcementSpec struct {
	runEnforcement func(t *testing.T, ec *catalogueEnforcementCtx)
	callWithRepo   func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error
}

// catalogueReadEnforcementSpecs maps every exported read/count method on CatalogueRepository
// to both its PostgreSQL visibility-enforcement test and its predicate-error propagation call.
// TestCatalogueRepository_EveryReadMethodAppliesPredicate fails if any read method lacks an entry here.
var catalogueReadEnforcementSpecs = map[string]catalogueReadEnforcementSpec{
	"GetSeriesByID": {
		runEnforcement: enforceGetSeriesByID,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.GetSeriesByID(ctx, scope, "s-any")
			return err
		},
	},
	"ListSeriesPaged": {
		runEnforcement: enforceListSeriesPaged,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{})
			return err
		},
	},
	"GetVolumeByID": {
		runEnforcement: enforceGetVolumeByID,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.GetVolumeByID(ctx, scope, "v-any")
			return err
		},
	},
	"ListVolumes": {
		runEnforcement: enforceListVolumes,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.ListVolumes(ctx, scope, storage.VolumeReadFilter{})
			return err
		},
	},
	"ListVolumesPaged": {
		runEnforcement: enforceListVolumesPaged,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.ListVolumesPaged(ctx, scope, storage.VolumeReadFilter{})
			return err
		},
	},
	"CountSeriesVolumes": {
		runEnforcement: enforceCountSeriesVolumes,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.CountSeriesVolumes(ctx, scope, []string{"ser-none"})
			return err
		},
	},
	"GetAssetByID": {
		runEnforcement: enforceGetAssetByID,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.GetAssetByID(ctx, scope, "a-any")
			return err
		},
	},
	"GetAuthorizedAssetFile": {
		runEnforcement: enforceGetAuthorizedAssetFile,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.GetAuthorizedAssetFile(ctx, scope, "a-any")
			return err
		},
	},
	"SelectPreferredAssetFileForVolume": {
		runEnforcement: enforceSelectPreferredAssetFileForVolume,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.SelectPreferredAssetFileForVolume(ctx, scope, "v-any")
			return err
		},
	},
	"ListAuthorizedVolumeAssetFiles": {
		runEnforcement: enforceListAuthorizedVolumeAssetFiles,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.ListAuthorizedVolumeAssetFiles(ctx, scope, "v-any")
			return err
		},
	},
	"ListSeriesCoverCandidates": {
		runEnforcement: enforceListSeriesCoverCandidates,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.ListSeriesCoverCandidates(ctx, scope, "s-any", 8, nil)
			return err
		},
	},
	"GetReadingProgress": {
		runEnforcement: enforceGetReadingProgress,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.GetReadingProgress(ctx, scope, "v-any")
			return err
		},
	},
	"ListReadingProgress": {
		runEnforcement: enforceListReadingProgress,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.ListReadingProgress(ctx, scope, storage.ReadingProgressReadFilter{})
			return err
		},
	},
	"CountReadingProgress": {
		runEnforcement: enforceCountReadingProgress,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.CountReadingProgress(ctx, scope, storage.ReadingProgressReadFilter{})
			return err
		},
	},
	"ListSeriesTrackerBooks": {
		runEnforcement: enforceListSeriesTrackerBooks,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.ListSeriesTrackerBooks(ctx, scope, "ser-none")
			return err
		},
	},
	"BrowseFolder": {
		runEnforcement: enforceBrowseFolder,
		callWithRepo: func(ctx context.Context, repo *postgres.CatalogueRepository, scope storage.CatalogueReadScope) error {
			_, err := repo.BrowseFolder(ctx, scope, storage.FolderBrowseFilter{LibraryID: "lib-any"})
			return err
		},
	},
}

func TestCatalogueRepository_EveryReadMethodHasEnforcementTest(t *testing.T) {
	ctx := context.Background()
	cat := setupSeededCatalogue(t)
	repo := postgres.NewCatalogueRepository(cat.tdb.Pool)

	ec := &catalogueEnforcementCtx{
		ctx:       ctx,
		cat:       cat,
		repo:      repo,
		admin:     domain.NewPrincipal(*cat.adminUser, []domain.Role{cat.adminRole}, domain.CredentialKindPassword, "c-admin", nil),
		adminPAT:  domain.NewPrincipal(*cat.adminUser, []domain.Role{cat.adminRole}, domain.CredentialKindPAT, "c-admin-pat", []domain.PATScope{domain.ScopeRead}),
		reader:    domain.NewPrincipal(*cat.readerUser, []domain.Role{cat.readerRole}, domain.CredentialKindPassword, "c-reader", nil),
		timmy:     domain.NewPrincipal(*cat.restrictedUser, []domain.Role{cat.restrictedRole}, domain.CredentialKindPassword, "c-timmy", nil),
		multiRole: domain.NewPrincipal(*cat.multiRoleUser, []domain.Role{cat.readerRole, cat.restrictedRole}, domain.CredentialKindPassword, "c-multi", nil),
	}

	// Seed additional reading progress for adminUser on vInKids and vInTrashedSeries
	// to prove per-user scoping on ReadingProgress methods.
	for _, item := range []struct {
		volID     string
		completed bool
	}{
		{cat.vInKids, true},
		{cat.vInTrashedSeries, false},
	} {
		if _, err := cat.tdb.Exec(ctx, `
			INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed)
			VALUES ($1, $2, '{"type":"page","page":5}', 0.8, 'KOMGA', $3)`,
			cat.adminUser.ID, item.volID, item.completed,
		); err != nil {
			t.Fatalf("seed admin reading_progress for %s: %v", item.volID, err)
		}
	}

	// Persist policies:
	// - reader: RESTRICT nsfw (blacklist mode)
	// - timmy (Restricted reader): ALLOW kids, RESTRICT nsfw
	// - multiRole: zero policies (must fail closed)
	mustSetUserPolicies(ctx, t, cat, cat.readerUser.ID, []domain.UserLabelPolicy{
		{UserID: cat.readerUser.ID, LabelID: cat.lblNSFW, Effect: domain.PolicyEffectRestrict},
	})
	mustSetUserPolicies(ctx, t, cat, cat.restrictedUser.ID, []domain.UserLabelPolicy{
		{UserID: cat.restrictedUser.ID, LabelID: cat.lblKids, Effect: domain.PolicyEffectAllow},
		{UserID: cat.restrictedUser.ID, LabelID: cat.lblNSFW, Effect: domain.PolicyEffectRestrict},
	})
	mustSetUserPolicies(ctx, t, cat, cat.multiRoleUser.ID, nil)

	names := make([]string, 0, len(catalogueReadEnforcementSpecs))
	for name := range catalogueReadEnforcementSpecs {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		spec := catalogueReadEnforcementSpecs[name]
		t.Run(name, func(t *testing.T) {
			spec.runEnforcement(t, ec)
		})
	}
}

func TestCatalogueRepository_PredicateErrorsFailClosedAcrossAllMethods(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("injected predicate query failure")

	failingDB := &predicateFailingDBTX{err: boom}
	failingRepo := postgres.NewCatalogueRepository(failingDB)
	var nilRepo *postgres.CatalogueRepository
	uninitRepo := postgres.NewCatalogueRepository(nil)

	readerRole, ok := domain.BuiltInRoleByName(domain.RoleReaderName)
	if !ok {
		t.Fatal("Reader role missing")
	}
	principal := domain.NewPrincipal(domain.User{ID: "u-err", Username: "erruser"}, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-1", nil)
	scope := storage.CatalogueReadScope{Principal: principal}

	for name, spec := range catalogueReadEnforcementSpecs {
		t.Run(name, func(t *testing.T) {
			failingDB.queriesCalled = 0
			err := spec.callWithRepo(ctx, failingRepo, scope)
			if !errors.Is(err, boom) {
				t.Fatalf("%s: expected injected predicate error %v, got %v", name, boom, err)
			}
			if failingDB.queriesCalled != 1 {
				t.Fatalf("%s: expected only predicate load query to run before failing, got %d queries", name, failingDB.queriesCalled)
			}

			if err := spec.callWithRepo(ctx, nilRepo, storage.CatalogueReadScope{}); err == nil {
				t.Fatalf("%s: nil repository must return error even with nil principal", name)
			}
			if err := spec.callWithRepo(ctx, uninitRepo, storage.CatalogueReadScope{}); err == nil {
				t.Fatalf("%s: uninitialized repository must return error even with nil principal", name)
			}
		})
	}
}

type predicateFailingDBTX struct {
	err           error
	queriesCalled int
}

func (f *predicateFailingDBTX) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	f.queriesCalled++
	return pgconn.CommandTag{}, f.err
}

func (f *predicateFailingDBTX) Query(context.Context, string, ...any) (pgx.Rows, error) {
	f.queriesCalled++
	return nil, f.err
}

func (f *predicateFailingDBTX) QueryRow(context.Context, string, ...any) pgx.Row {
	f.queriesCalled++
	return errRow{err: f.err}
}

type errRow struct {
	err error
}

func (r errRow) Scan(...any) error {
	return r.err
}

func mustSetUserPolicies(ctx context.Context, t *testing.T, cat *seededCatalogue, userID string, policies []domain.UserLabelPolicy) {
	t.Helper()
	if _, err := cat.tdb.Exec(ctx, `DELETE FROM user_label_policies WHERE user_id = $1`, userID); err != nil {
		t.Fatalf("clearing policies for %s: %v", userID, err)
	}
	for _, p := range policies {
		if err := cat.labelRepo.SetUserLabelPolicy(ctx, &p); err != nil {
			t.Fatalf("SetUserLabelPolicy(%s, %s): %v", userID, p.LabelID, err)
		}
	}
}

func assertNotFound(t *testing.T, label string, err error) {
	t.Helper()
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("%s: expected storage.ErrNotFound (404), got %v", label, err)
	}
}

func enforceGetSeriesByID(t *testing.T, ec *catalogueEnforcementCtx) {
	// Permitted series returns full entity
	got, err := ec.repo.GetSeriesByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.sKids)
	if err != nil || got.ID != ec.cat.sKids || got.Title != "Kids Series" {
		t.Fatalf("timmy GetSeriesByID(sKids) = (%+v, %v)", got, err)
	}

	// Restricted/unallowed/user-labeled/trashed series return ErrNotFound
	for _, tc := range []struct {
		name  string
		scope storage.CatalogueReadScope
		id    string
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, ec.cat.sKids},
		{"empty user principal", storage.CatalogueReadScope{Principal: &domain.Principal{}}, ec.cat.sKids},
		{"multiRole zero policies", storage.CatalogueReadScope{Principal: ec.multiRole, IncludeTrashed: true}, ec.cat.sKids},
		{"reader RESTRICT nsfw on sNSFW", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.sNSFW},
		{"reader RESTRICT nsfw on sKidsNSFW", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.sKidsNSFW},
		{"timmy ALLOW kids on sClean", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.sClean},
		{"timmy ALLOW kids on sUserKidsOnly (USER label ignored)", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.sUserKidsOnly},
		{"timmy group RESTRICT kids cancels ALLOW", storage.CatalogueReadScope{
			Principal:     ec.timmy,
			GroupPolicies: []domain.GroupLabelPolicy{{GroupClaim: "g", LabelID: ec.cat.lblKids, Effect: domain.PolicyEffectRestrict}},
		}, ec.cat.sKids},
		{"admin normal hides sTrashed", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: false}, ec.cat.sTrashed},
		{"admin read PAT IncludeTrashed=true hides sTrashed", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, ec.cat.sTrashed},
	} {
		_, err := ec.repo.GetSeriesByID(ec.ctx, tc.scope, tc.id)
		assertNotFound(t, tc.name, err)
	}

	// Admin with PermissionTrashPurge and IncludeTrashed=true sees sTrashed
	trashed, err := ec.repo.GetSeriesByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.sTrashed)
	if err != nil || trashed.ID != ec.cat.sTrashed {
		t.Fatalf("admin trash GetSeriesByID(sTrashed) = (%+v, %v)", trashed, err)
	}
}

func enforceListSeriesPaged(t *testing.T, ec *catalogueEnforcementCtx) {
	assertPage := func(name string, scope storage.CatalogueReadScope, filter storage.SeriesReadFilter, wantTotal int64, wantLimit int, wantIDs []string) {
		t.Helper()
		res, err := ec.repo.ListSeriesPaged(ec.ctx, scope, filter)
		if err != nil {
			t.Fatalf("%s: ListSeriesPaged err: %v", name, err)
		}
		if res.TotalCount != wantTotal || res.Limit != wantLimit || res.Offset != filter.Offset {
			t.Fatalf("%s: page meta = (total=%d limit=%d offset=%d), want (%d %d %d)", name, res.TotalCount, res.Limit, res.Offset, wantTotal, wantLimit, filter.Offset)
		}
		got := make([]string, len(res.Items))
		for i, s := range res.Items {
			got[i] = s.ID
		}
		slices.Sort(got)
		wantSorted := slices.Clone(wantIDs)
		slices.Sort(wantSorted)
		if !slices.Equal(got, wantSorted) {
			t.Fatalf("%s: ListSeriesPaged IDs = %v, want %v", name, got, wantSorted)
		}
	}

	nonTrashedSeries := slices.DeleteFunc(slices.Clone(ec.cat.allSeriesIDs), func(id string) bool {
		return id == ec.cat.sTrashed
	})

	assertPage("nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, storage.SeriesReadFilter{}, 0, storage.DefaultCataloguePageLimit, nil)
	assertPage("multiRole fail closed", storage.CatalogueReadScope{Principal: ec.multiRole, IncludeTrashed: true}, storage.SeriesReadFilter{}, 0, storage.DefaultCataloguePageLimit, nil)
	assertPage("timmy ALLOW kids + RESTRICT nsfw", storage.CatalogueReadScope{Principal: ec.timmy}, storage.SeriesReadFilter{}, 1, storage.DefaultCataloguePageLimit, []string{ec.cat.sKids})
	assertPage("timmy Search=NSFW", storage.CatalogueReadScope{Principal: ec.timmy}, storage.SeriesReadFilter{Search: "NSFW"}, 0, storage.DefaultCataloguePageLimit, nil)
	assertPage("timmy + group ALLOW all-ages", storage.CatalogueReadScope{
		Principal:     ec.timmy,
		GroupPolicies: []domain.GroupLabelPolicy{{GroupClaim: "family", LabelID: ec.cat.lblAllAges, Effect: domain.PolicyEffectAllow}},
	}, storage.SeriesReadFilter{}, 2, storage.DefaultCataloguePageLimit, []string{ec.cat.sKids, ec.cat.sAllAges})
	assertPage("reader RESTRICT nsfw", storage.CatalogueReadScope{Principal: ec.reader}, storage.SeriesReadFilter{Limit: 999}, 4, storage.MaxCataloguePageLimit, []string{
		ec.cat.sClean, ec.cat.sKids, ec.cat.sAllAges, ec.cat.sUserKidsOnly,
	})
	assertPage("reader Search=NSFW returns empty", storage.CatalogueReadScope{Principal: ec.reader}, storage.SeriesReadFilter{Search: "NSFW"}, 0, storage.DefaultCataloguePageLimit, nil)
	assertPage("reader Search=Series excludes restricted/trashed", storage.CatalogueReadScope{Principal: ec.reader}, storage.SeriesReadFilter{Search: "Series"}, 4, storage.DefaultCataloguePageLimit, []string{
		ec.cat.sClean, ec.cat.sKids, ec.cat.sAllAges, ec.cat.sUserKidsOnly,
	})
	assertPage("reader offset past end retains total_count", storage.CatalogueReadScope{Principal: ec.reader}, storage.SeriesReadFilter{Limit: 2, Offset: 100}, 4, 2, nil)
	assertPage("admin normal", storage.CatalogueReadScope{Principal: ec.admin}, storage.SeriesReadFilter{}, int64(len(nonTrashedSeries)), storage.DefaultCataloguePageLimit, nonTrashedSeries)
	assertPage("admin IncludeTrashed=true", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, storage.SeriesReadFilter{}, int64(len(ec.cat.allSeriesIDs)), storage.DefaultCataloguePageLimit, ec.cat.allSeriesIDs)
	assertPage("admin IncludeTrashed=true Search=Trashed", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, storage.SeriesReadFilter{Search: "Trashed"}, 1, storage.DefaultCataloguePageLimit, []string{ec.cat.sTrashed})
	assertPage("adminPAT IncludeTrashed=true excludes sTrashed", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, storage.SeriesReadFilter{}, int64(len(nonTrashedSeries)), storage.DefaultCataloguePageLimit, nonTrashedSeries)
	assertPage("adminPAT IncludeTrashed=true Search=Trashed excludes sTrashed", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, storage.SeriesReadFilter{Search: "Trashed"}, 0, storage.DefaultCataloguePageLimit, nil)
	// Literal % search wildcard escaping check
	assertPage("Search literal percent matches nothing", storage.CatalogueReadScope{Principal: ec.admin}, storage.SeriesReadFilter{Search: "%"}, 0, storage.DefaultCataloguePageLimit, nil)

	paged, err := ec.repo.ListSeriesPaged(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, storage.SeriesReadFilter{Limit: 2, Offset: 1})
	if err != nil || len(paged.Items) != 2 || paged.TotalCount != 4 {
		t.Fatalf("reader ListSeriesPaged(Limit=2, Offset=1) = (len=%d total=%d err=%v), want (2, 4, nil)", len(paged.Items), paged.TotalCount, err)
	}
	if _, err := ec.repo.ListSeriesPaged(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin}, storage.SeriesReadFilter{Limit: -1}); err == nil {
		t.Fatal("expected error for negative Limit")
	}
	if _, err := ec.repo.ListSeriesPaged(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin}, storage.SeriesReadFilter{Offset: -1}); err == nil {
		t.Fatal("expected error for negative Offset")
	}
}

func enforceGetVolumeByID(t *testing.T, ec *catalogueEnforcementCtx) {
	got, err := ec.repo.GetVolumeByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vInKids)
	if err != nil || got.ID != ec.cat.vInKids {
		t.Fatalf("timmy GetVolumeByID(vInKids) = (%+v, %v)", got, err)
	}
	if got.IsStandalone() || len(got.Memberships) != 1 || got.Memberships[0].SeriesID != ec.cat.sKids {
		t.Fatalf("timmy vInKids Memberships = %+v, want [%s]", got.Memberships, ec.cat.sKids)
	}
	if !got.IsOwned() || len(got.Assets) != 1 || got.Assets[0].ID != ec.cat.aKidsClean {
		t.Fatalf("timmy vInKids Assets = %+v, want [%s]", got.Assets, ec.cat.aKidsClean)
	}

	// Cross-series membership filtering: vInKidsAndClean belongs to sKids + sClean, so timmy sees ONLY sKids.
	vCross, err := ec.repo.GetVolumeByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vInKidsAndClean)
	if err != nil {
		t.Fatalf("timmy GetVolumeByID(vInKidsAndClean) err: %v", err)
	}
	if len(vCross.Memberships) != 1 || vCross.Memberships[0].SeriesID != ec.cat.sKids {
		t.Fatalf("timmy GetVolumeByID(vInKidsAndClean) leaked hidden series membership: %+v", vCross.Memberships)
	}
	// Reader sees both authorized memberships on vInKidsAndClean.
	vCrossReader, err := ec.repo.GetVolumeByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKidsAndClean)
	if err != nil || len(vCrossReader.Memberships) != 2 {
		t.Fatalf("reader GetVolumeByID(vInKidsAndClean) Memberships = %+v, err=%v (want 2)", vCrossReader, err)
	}

	// Standalone and zero-asset checks populate empty non-nil associations truthfully.
	vStandalone, err := ec.repo.GetVolumeByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vStandaloneKids)
	if err != nil || !vStandalone.IsStandalone() || len(vStandalone.Memberships) != 0 {
		t.Fatalf("timmy standalone GetVolumeByID = (%+v, %v)", vStandalone, err)
	}
	vZero, err := ec.repo.GetVolumeByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vZeroAssetsInKids)
	if err != nil || vZero.IsOwned() || !vZero.IsMissing() || len(vZero.Assets) != 0 {
		t.Fatalf("timmy zero-assets GetVolumeByID = (%+v, %v)", vZero, err)
	}

	// PreferredAssetID redaction: set preferred_asset_id = aKidsNSFW on vInKids.
	if _, err := ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, ec.cat.aKidsNSFW, ec.cat.vInKids); err != nil {
		t.Fatalf("set preferred_asset_id=aKidsNSFW: %v", err)
	}
	t.Cleanup(func() {
		_, _ = ec.cat.tdb.Exec(context.Background(), `UPDATE volumes SET preferred_asset_id = NULL WHERE id = $1`, ec.cat.vInKids)
	})
	vReader, err := ec.repo.GetVolumeByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKids)
	if err != nil {
		t.Fatalf("reader GetVolumeByID(vInKids) err: %v", err)
	}
	if vReader.PreferredAssetID != nil {
		t.Fatalf("reader GetVolumeByID(vInKids) leaked restricted PreferredAssetID %q", *vReader.PreferredAssetID)
	}
	if len(vReader.Assets) != 1 || vReader.Assets[0].ID != ec.cat.aKidsClean {
		t.Fatalf("reader GetVolumeByID(vInKids) Assets = %+v, want [%s]", vReader.Assets, ec.cat.aKidsClean)
	}
	vAdmin, err := ec.repo.GetVolumeByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.vInKids)
	if err != nil || vAdmin.PreferredAssetID == nil || *vAdmin.PreferredAssetID != ec.cat.aKidsNSFW || len(vAdmin.Assets) != 2 {
		t.Fatalf("admin GetVolumeByID(vInKids) = (%+v, %v)", vAdmin, err)
	}
	_, _ = ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET preferred_asset_id = NULL WHERE id = $1`, ec.cat.vInKids)

	for _, tc := range []struct {
		name  string
		scope storage.CatalogueReadScope
		id    string
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, ec.cat.vInKids},
		{"multiRole fail closed", storage.CatalogueReadScope{Principal: ec.multiRole, IncludeTrashed: true}, ec.cat.vInKids},
		{"reader RESTRICT nsfw on vInKidsVolRestricted", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKidsVolRestricted},
		{"reader RESTRICT nsfw on alternate path vAltPathRestrictedPrimary", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vAltPathRestrictedPrimary},
		{"reader RESTRICT nsfw on alternate path vAltPathRestrictedSec", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vAltPathRestrictedSec},
		{"reader RESTRICT nsfw on vStandaloneNSFW", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vStandaloneNSFW},
		{"timmy ALLOW kids on vAllowedVolInClean (top-down I-4)", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vAllowedVolInClean},
		{"timmy ALLOW kids on vStandaloneUnlabeled (USER label ignored)", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vStandaloneUnlabeled},
		{"admin normal hides vTrashedInKids", storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.vTrashedInKids},
		{"adminPAT IncludeTrashed=true hides vInTrashedSeries", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, ec.cat.vInTrashedSeries},
	} {
		_, err := ec.repo.GetVolumeByID(ec.ctx, tc.scope, tc.id)
		assertNotFound(t, tc.name, err)
	}

	// Admin trash view sees trashed volumes and all 3 asset variants on vInKids,
	// whereas normal admin and PAT admin with IncludeTrashed=true hide aKidsTrashed.
	assertVolumeAssetIDs := func(name string, scope storage.CatalogueReadScope, want []string) {
		t.Helper()
		v, err := ec.repo.GetVolumeByID(ec.ctx, scope, ec.cat.vInKids)
		if err != nil {
			t.Fatalf("%s: GetVolumeByID(vInKids) err: %v", name, err)
		}
		got := make([]string, len(v.Assets))
		for i, a := range v.Assets {
			got[i] = a.ID
		}
		slices.Sort(got)
		wantSorted := slices.Clone(want)
		slices.Sort(wantSorted)
		if !slices.Equal(got, wantSorted) {
			t.Fatalf("%s: vInKids Assets = %v, want %v", name, got, wantSorted)
		}
	}
	assertVolumeAssetIDs("admin normal on vInKids hides trashed variant", storage.CatalogueReadScope{Principal: ec.admin}, []string{ec.cat.aKidsClean, ec.cat.aKidsNSFW})
	assertVolumeAssetIDs("adminPAT IncludeTrashed=true on vInKids hides trashed variant", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, []string{ec.cat.aKidsClean, ec.cat.aKidsNSFW})
	assertVolumeAssetIDs("admin IncludeTrashed=true on vInKids shows all 3 variants", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, []string{ec.cat.aKidsClean, ec.cat.aKidsNSFW, ec.cat.aKidsTrashed})

	trashed, err := ec.repo.GetVolumeByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.vTrashedInKids)
	if err != nil || trashed.ID != ec.cat.vTrashedInKids {
		t.Fatalf("admin trash GetVolumeByID(vTrashedInKids) = (%+v, %v)", trashed, err)
	}
}

func enforceListVolumes(t *testing.T, ec *catalogueEnforcementCtx) {
	assertVolIDs := func(name string, scope storage.CatalogueReadScope, filter storage.VolumeReadFilter, want []string) []domain.Volume {
		t.Helper()
		list, err := ec.repo.ListVolumes(ec.ctx, scope, filter)
		if err != nil {
			t.Fatalf("%s: ListVolumes err: %v", name, err)
		}
		got := make([]string, len(list))
		for i, v := range list {
			got[i] = v.ID
		}
		slices.Sort(got)
		wantSorted := slices.Clone(want)
		slices.Sort(wantSorted)
		if !slices.Equal(got, wantSorted) {
			t.Fatalf("%s: ListVolumes IDs = %v, want %v", name, got, wantSorted)
		}
		return list
	}

	assertVolIDs("nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, storage.VolumeReadFilter{}, nil)
	assertVolIDs("multiRole fail closed", storage.CatalogueReadScope{Principal: ec.multiRole}, storage.VolumeReadFilter{}, nil)
	timmyVols := assertVolIDs("timmy ALLOW kids + RESTRICT nsfw", storage.CatalogueReadScope{Principal: ec.timmy}, storage.VolumeReadFilter{}, []string{
		ec.cat.vInKids, ec.cat.vInKidsAndClean, ec.cat.vZeroAssetsInKids, ec.cat.vStandaloneKids,
	})
	for _, v := range timmyVols {
		if v.ID == ec.cat.vInKidsAndClean && (len(v.Memberships) != 1 || v.Memberships[0].SeriesID != ec.cat.sKids) {
			t.Fatalf("timmy ListVolumes leaked unauthorized membership on vInKidsAndClean: %+v", v.Memberships)
		}
		if v.ID == ec.cat.vInKids && (len(v.Assets) != 1 || v.Assets[0].ID != ec.cat.aKidsClean) {
			t.Fatalf("timmy ListVolumes leaked restricted/trashed asset on vInKids: %+v", v.Assets)
		}
	}

	// Verify ListVolumes redacts unauthorized PreferredAssetID on listed volumes.
	if _, err := ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, ec.cat.aKidsTrashed, ec.cat.vInKids); err != nil {
		t.Fatalf("set preferred_asset_id=aKidsTrashed: %v", err)
	}
	t.Cleanup(func() {
		_, _ = ec.cat.tdb.Exec(context.Background(), `UPDATE volumes SET preferred_asset_id = NULL WHERE id = $1`, ec.cat.vInKids)
	})
	adminNormalVols := assertVolIDs("admin normal SeriesID=sKids excludes trashed preferred_asset_id", storage.CatalogueReadScope{Principal: ec.admin}, storage.VolumeReadFilter{SeriesID: ec.cat.sKids}, []string{
		ec.cat.vInKids, ec.cat.vInKidsVolRestricted, ec.cat.vAltPathRestrictedPrimary, ec.cat.vAltPathRestrictedSec, ec.cat.vInKidsAndClean, ec.cat.vZeroAssetsInKids,
	})
	for _, v := range adminNormalVols {
		if v.ID == ec.cat.vInKids {
			if v.PreferredAssetID != nil {
				t.Fatalf("admin normal ListVolumes leaked trashed PreferredAssetID %q", *v.PreferredAssetID)
			}
			if len(v.Assets) != 2 {
				t.Fatalf("admin normal ListVolumes(vInKids) Assets = %+v, want 2 non-trashed assets", v.Assets)
			}
		}
	}
	_, _ = ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET preferred_asset_id = NULL WHERE id = $1`, ec.cat.vInKids)

	// Cross-series visibility check: vInKidsAndClean is in sKids + sClean, but sClean is hidden from timmy!
	assertVolIDs("timmy SeriesID=sClean hides vInKidsAndClean", storage.CatalogueReadScope{Principal: ec.timmy}, storage.VolumeReadFilter{SeriesID: ec.cat.sClean}, nil)
	assertVolIDs("timmy SeriesID=sKids shows vInKidsAndClean", storage.CatalogueReadScope{Principal: ec.timmy}, storage.VolumeReadFilter{SeriesID: ec.cat.sKids}, []string{
		ec.cat.vInKids, ec.cat.vInKidsAndClean, ec.cat.vZeroAssetsInKids,
	})
	assertVolIDs("reader SeriesID=sKids excludes restricted & trashed", storage.CatalogueReadScope{Principal: ec.reader}, storage.VolumeReadFilter{SeriesID: ec.cat.sKids}, []string{
		ec.cat.vInKids, ec.cat.vInKidsAndClean, ec.cat.vZeroAssetsInKids,
	})
	assertVolIDs("reader Search=Trashed returns empty", storage.CatalogueReadScope{Principal: ec.reader}, storage.VolumeReadFilter{Search: "Trashed"}, nil)
	assertVolIDs("admin IncludeTrashed=true Search=Trashed returns trashed volumes", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, storage.VolumeReadFilter{Search: "Trashed"}, []string{
		ec.cat.vInTrashedSeries, ec.cat.vTrashedInKids, ec.cat.vStandaloneTrashed,
	})

	paged, err := ec.repo.ListVolumes(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, storage.VolumeReadFilter{Limit: 2, Offset: 1})
	if err != nil || len(paged) != 2 {
		t.Fatalf("timmy ListVolumes(Limit=2, Offset=1) = (%d, %v), want 2", len(paged), err)
	}
}

func enforceListVolumesPaged(t *testing.T, ec *catalogueEnforcementCtx) {
	assertPage := func(name string, scope storage.CatalogueReadScope, filter storage.VolumeReadFilter, wantTotal int64, wantLimit int, wantIDs []string) []domain.Volume {
		t.Helper()
		res, err := ec.repo.ListVolumesPaged(ec.ctx, scope, filter)
		if err != nil {
			t.Fatalf("%s: ListVolumesPaged err: %v", name, err)
		}
		if res.TotalCount != wantTotal || res.Limit != wantLimit || res.Offset != filter.Offset {
			t.Fatalf("%s: page meta = (total=%d limit=%d offset=%d), want (%d %d %d)", name, res.TotalCount, res.Limit, res.Offset, wantTotal, wantLimit, filter.Offset)
		}
		got := make([]string, len(res.Items))
		for i, v := range res.Items {
			got[i] = v.ID
		}
		slices.Sort(got)
		wantSorted := slices.Clone(wantIDs)
		slices.Sort(wantSorted)
		if !slices.Equal(got, wantSorted) {
			t.Fatalf("%s: ListVolumesPaged IDs = %v, want %v", name, got, wantSorted)
		}
		return res.Items
	}

	assertPage("nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, storage.VolumeReadFilter{}, 0, storage.DefaultCataloguePageLimit, nil)
	assertPage("multiRole fail closed", storage.CatalogueReadScope{Principal: ec.multiRole}, storage.VolumeReadFilter{}, 0, storage.DefaultCataloguePageLimit, nil)
	timmyVols := assertPage("timmy ALLOW kids + RESTRICT nsfw", storage.CatalogueReadScope{Principal: ec.timmy}, storage.VolumeReadFilter{Limit: 999}, 4, storage.MaxCataloguePageLimit, []string{
		ec.cat.vInKids, ec.cat.vInKidsAndClean, ec.cat.vZeroAssetsInKids, ec.cat.vStandaloneKids,
	})
	for _, v := range timmyVols {
		if v.ID == ec.cat.vInKidsAndClean && (len(v.Memberships) != 1 || v.Memberships[0].SeriesID != ec.cat.sKids) {
			t.Fatalf("timmy ListVolumesPaged leaked unauthorized membership on vInKidsAndClean: %+v", v.Memberships)
		}
		if v.ID == ec.cat.vInKids && (len(v.Assets) != 1 || v.Assets[0].ID != ec.cat.aKidsClean) {
			t.Fatalf("timmy ListVolumesPaged leaked restricted/trashed asset on vInKids: %+v", v.Assets)
		}
	}

	nonTrashedVols := slices.DeleteFunc(slices.Clone(ec.cat.allVolumeIDs), func(id string) bool {
		return id == ec.cat.vInTrashedSeries || id == ec.cat.vTrashedInKids || id == ec.cat.vStandaloneTrashed
	})

	assertPage("timmy SeriesID=sClean hides vInKidsAndClean", storage.CatalogueReadScope{Principal: ec.timmy}, storage.VolumeReadFilter{SeriesID: ec.cat.sClean}, 0, storage.DefaultCataloguePageLimit, nil)
	assertPage("timmy SeriesID=sNSFW (restricted series)", storage.CatalogueReadScope{Principal: ec.timmy}, storage.VolumeReadFilter{SeriesID: ec.cat.sNSFW}, 0, storage.DefaultCataloguePageLimit, nil)
	assertPage("reader SeriesID=sNSFW", storage.CatalogueReadScope{Principal: ec.reader}, storage.VolumeReadFilter{SeriesID: ec.cat.sNSFW}, 0, storage.DefaultCataloguePageLimit, nil)
	assertPage("timmy SeriesID=sKids preserves total_count when offset past end", storage.CatalogueReadScope{Principal: ec.timmy}, storage.VolumeReadFilter{SeriesID: ec.cat.sKids, Limit: 2, Offset: 100}, 3, 2, nil)
	assertPage("adminPAT IncludeTrashed=true excludes 3 trashed volumes", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, storage.VolumeReadFilter{}, int64(len(ec.cat.allVolumeIDs)-3), storage.DefaultCataloguePageLimit, nonTrashedVols)
	assertPage("admin IncludeTrashed=true sees all volumes", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, storage.VolumeReadFilter{}, int64(len(ec.cat.allVolumeIDs)), storage.DefaultCataloguePageLimit, ec.cat.allVolumeIDs)
	assertPage("admin IncludeTrashed=true Search=Trashed", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, storage.VolumeReadFilter{Search: "Trashed"}, 3, storage.DefaultCataloguePageLimit, []string{
		ec.cat.vInTrashedSeries, ec.cat.vTrashedInKids, ec.cat.vStandaloneTrashed,
	})

	paged, err := ec.repo.ListVolumesPaged(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, storage.VolumeReadFilter{Limit: 2, Offset: 1})
	if err != nil || len(paged.Items) != 2 || paged.TotalCount != 4 {
		t.Fatalf("timmy ListVolumesPaged(Limit=2, Offset=1) = (len=%d total=%d err=%v), want (2, 4, nil)", len(paged.Items), paged.TotalCount, err)
	}
	if _, err := ec.repo.ListVolumesPaged(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin}, storage.VolumeReadFilter{Limit: -1}); err == nil {
		t.Fatal("expected error for negative Limit")
	}
	if _, err := ec.repo.ListVolumesPaged(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin}, storage.VolumeReadFilter{Offset: -1}); err == nil {
		t.Fatal("expected error for negative Offset")
	}
}

func enforceCountSeriesVolumes(t *testing.T, ec *catalogueEnforcementCtx) {
	allSeries := []string{ec.cat.sKids, ec.cat.sClean, ec.cat.sNSFW}

	// Seed valid current digests on trackable assets in sKids and sClean so CountSeriesVolumes
	// agrees with primary-filtered volume listings under format-aware locator eligibility.
	digestAssets := []string{ec.cat.aKidsClean, ec.cat.aInClean, ec.cat.aInKidsAndClean, ec.cat.aAllowedInHiddenVol}
	var seededDigestAssets []string
	for _, aid := range digestAssets {
		var exists bool
		if err := ec.cat.tdb.QueryRow(ec.ctx, `SELECT EXISTS (SELECT 1 FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE)`, aid).Scan(&exists); err != nil {
			t.Fatalf("check asset_digests %s: %v", aid, err)
		}
		if exists {
			continue
		}
		if _, err := ec.cat.tdb.Exec(ec.ctx, `
			INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at)
			VALUES ($1, 'XXH3_64_PARTIAL', '1234567890abcdef', true, 'SCAN', NOW())`, aid); err != nil {
			t.Fatalf("seed asset_digests %s: %v", aid, err)
		}
		seededDigestAssets = append(seededDigestAssets, aid)
	}
	t.Cleanup(func() {
		for _, aid := range seededDigestAssets {
			_, _ = ec.cat.tdb.Exec(context.Background(), `DELETE FROM asset_digests WHERE asset_id = $1 AND value = '1234567890abcdef'`, aid)
		}
	})

	// Nil principal and label-required role with zero policies fail closed (no rows returned).
	for _, tc := range []struct {
		name  string
		scope storage.CatalogueReadScope
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}},
		{"multiRole zero policies", storage.CatalogueReadScope{Principal: ec.multiRole}},
	} {
		got, err := ec.repo.CountSeriesVolumes(ec.ctx, tc.scope, allSeries)
		if err != nil {
			t.Fatalf("%s: CountSeriesVolumes err: %v", tc.name, err)
		}
		if len(got) != 0 {
			t.Fatalf("%s: CountSeriesVolumes = %+v, want empty map", tc.name, got)
		}
	}

	// Restricted/hidden series never appear in counts for reader or timmy.
	readerCounts, err := ec.repo.CountSeriesVolumes(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, allSeries)
	if err != nil {
		t.Fatalf("reader CountSeriesVolumes err: %v", err)
	}
	if _, leaked := readerCounts[ec.cat.sNSFW]; leaked {
		t.Fatalf("reader CountSeriesVolumes leaked restricted series %s: %+v", ec.cat.sNSFW, readerCounts)
	}

	timmyCounts, err := ec.repo.CountSeriesVolumes(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, allSeries)
	if err != nil {
		t.Fatalf("timmy CountSeriesVolumes err: %v", err)
	}
	if _, leaked := timmyCounts[ec.cat.sClean]; leaked {
		t.Fatalf("timmy CountSeriesVolumes leaked unallowed series %s: %+v", ec.cat.sClean, timmyCounts)
	}
	if _, leaked := timmyCounts[ec.cat.sNSFW]; leaked {
		t.Fatalf("timmy CountSeriesVolumes leaked restricted series %s: %+v", ec.cat.sNSFW, timmyCounts)
	}
	if c := timmyCounts[ec.cat.sKids]; c.Total <= 0 || c.Total != c.Read+c.Unread+c.InProgress {
		t.Fatalf("timmy CountSeriesVolumes(sKids) = %+v, want positive consistent counts", c)
	}

	// Verify CountSeriesVolumes counts primary memberships only and agrees with primary-filtered volume listings
	// even when vInKidsAndClean has sKids (primary) + sClean (secondary) (KOMGA-ADAPTER §4).
	for _, sid := range []string{ec.cat.sKids, ec.cat.sClean} {
		vols, err := ec.repo.ListVolumes(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, storage.VolumeReadFilter{
			SeriesID:       sid,
			ExcludeMissing: true,
		})
		if err != nil {
			t.Fatalf("reader ListVolumes(%s) err: %v", sid, err)
		}
		var primaryCount int64
		var sawSecondary bool
		for _, v := range vols {
			if pm, ok := v.PrimaryMembership(); ok && pm.SeriesID == sid {
				primaryCount++
			} else {
				sawSecondary = true
			}
		}
		if sid == ec.cat.sClean && !sawSecondary {
			t.Fatalf("expected seeded fixture to include secondary membership %s in %s", ec.cat.vInKidsAndClean, ec.cat.sClean)
		}
		if got := readerCounts[sid].Total; got != primaryCount {
			t.Fatalf("reader CountSeriesVolumes(%s).Total = %d, want primary-only count %d", sid, got, primaryCount)
		}
		primaryVols, err := ec.repo.ListVolumesPaged(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, storage.VolumeReadFilter{
			SeriesID:              sid,
			PrimaryMembershipOnly: true,
			ExcludeMissing:        true,
		})
		if err != nil {
			t.Fatalf("reader ListVolumesPaged(PrimaryMembershipOnly, %s) err: %v", sid, err)
		}
		if primaryVols.TotalCount != readerCounts[sid].Total {
			t.Fatalf("reader PrimaryMembershipOnly ListVolumesPaged(%s).TotalCount = %d, want CountSeriesVolumes %d", sid, primaryVols.TotalCount, readerCounts[sid].Total)
		}
		for _, v := range primaryVols.Items {
			pm, ok := v.PrimaryMembership()
			if !ok || pm.SeriesID != sid {
				t.Fatalf("PrimaryMembershipOnly leaked non-primary volume %s into series %s: %+v", v.ID, sid, v.Memberships)
			}
		}
	}
}

func enforceListSeriesTrackerBooks(t *testing.T, ec *catalogueEnforcementCtx) {
	// Nil principal and label-required role with zero policies fail closed (ErrNotFound).
	for _, tc := range []struct {
		name  string
		scope storage.CatalogueReadScope
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}},
		{"multiRole zero policies", storage.CatalogueReadScope{Principal: ec.multiRole}},
	} {
		if _, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, tc.scope, ec.cat.sKids); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("%s: ListSeriesTrackerBooks(sKids) = %v, want ErrNotFound", tc.name, err)
		}
	}

	// Hidden/restricted series return ErrNotFound for reader and timmy.
	if _, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.sNSFW); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("reader sNSFW err = %v, want ErrNotFound", err)
	}
	if _, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.sClean); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("timmy sClean err = %v, want ErrNotFound", err)
	}
	if _, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.sNSFW); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("timmy sNSFW err = %v, want ErrNotFound", err)
	}

	// Trashed series are excluded even when caller asks for IncludeTrashed=true.
	if _, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.sTrashed); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("admin IncludeTrashed sTrashed err = %v, want ErrNotFound", err)
	}

	// Seed current digests for assets tested in enforceListSeriesTrackerBooks so eligibility matches production rules.
	// Clean up inserted rows afterwards so shared fixture state is preserved for subsequent checks.
	digestAssets := []string{ec.cat.aKidsClean, ec.cat.aInClean, ec.cat.aInKidsAndClean}
	var seededDigestAssets []string
	for _, aid := range digestAssets {
		var exists bool
		if err := ec.cat.tdb.QueryRow(ec.ctx, `SELECT EXISTS (SELECT 1 FROM asset_digests WHERE asset_id = $1 AND is_current = TRUE)`, aid).Scan(&exists); err != nil {
			t.Fatalf("check asset_digests %s: %v", aid, err)
		}
		if exists {
			continue
		}
		if _, err := ec.cat.tdb.Exec(ec.ctx, `
			INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at)
			VALUES ($1, 'XXH3_64_PARTIAL', '1234567890abcdef', true, 'SCAN', NOW())`, aid); err != nil {
			t.Fatalf("seed asset_digests %s: %v", aid, err)
		}
		seededDigestAssets = append(seededDigestAssets, aid)
	}
	t.Cleanup(func() {
		for _, aid := range seededDigestAssets {
			_, _ = ec.cat.tdb.Exec(context.Background(), `DELETE FROM asset_digests WHERE asset_id = $1 AND value = '1234567890abcdef'`, aid)
		}
	})

	// Verify per-user progress isolation and exclusion of restricted/trashed volumes in sKids.
	adminSnap, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.sKids)
	if err != nil {
		t.Fatalf("admin ListSeriesTrackerBooks(sKids): %v", err)
	}
	var sawAdminKidsProg bool
	for _, b := range adminSnap.Books {
		if b.VolumeID == ec.cat.vTrashedInKids {
			t.Fatalf("ListSeriesTrackerBooks must exclude trashed volume %s even with IncludeTrashed", b.VolumeID)
		}
		if b.VolumeID == ec.cat.vInKids {
			if b.Progress == nil || b.Progress.UserID != ec.admin.User.ID || !b.Progress.Completed {
				t.Fatalf("expected admin completed progress on vInKids, got %+v", b.Progress)
			}
			sawAdminKidsProg = true
		}
	}
	if !sawAdminKidsProg {
		t.Fatalf("expected vInKids in admin sKids tracker books: %+v", adminSnap.Books)
	}

	// Verify secondary membership exclusion on sClean.
	cleanSnap, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.sClean)
	if err != nil {
		t.Fatalf("reader ListSeriesTrackerBooks(sClean): %v", err)
	}
	for _, b := range cleanSnap.Books {
		if b.VolumeID == ec.cat.vInKidsAndClean {
			t.Fatalf("ListSeriesTrackerBooks leaked secondary member %s into sClean", b.VolumeID)
		}
	}

	timmySnap, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.sKids)
	if err != nil {
		t.Fatalf("timmy ListSeriesTrackerBooks(sKids): %v", err)
	}
	var sawTimmyKids bool
	for _, b := range timmySnap.Books {
		if b.VolumeID == ec.cat.vInKidsVolRestricted || b.VolumeID == ec.cat.vTrashedInKids {
			t.Fatalf("timmy leaked restricted/trashed volume %s in sKids", b.VolumeID)
		}
		if b.VolumeID == ec.cat.vInKids {
			if b.Progress != nil {
				t.Fatalf("timmy saw another user's progress on vInKids: %+v", b.Progress)
			}
			sawTimmyKids = true
		}
	}
	if !sawTimmyKids {
		t.Fatalf("expected vInKids in timmy sKids tracker books: %+v", timmySnap.Books)
	}

	// Verify zero-page and digest-less-only volumes are excluded while a volume with an unusable preferred asset + usable alternate stays included.
	origSeriesIDs := slices.Clone(ec.cat.allSeriesIDs)
	origVolumeIDs := slices.Clone(ec.cat.allVolumeIDs)
	origAssetIDs := slices.Clone(ec.cat.allAssetIDs)
	t.Cleanup(func() {
		ec.cat.allSeriesIDs = origSeriesIDs
		ec.cat.allVolumeIDs = origVolumeIDs
		ec.cat.allAssetIDs = origAssetIDs
	})
	tmpSer := ec.cat.mustCreateSeries(ec.ctx, t, "Tracker Eligibility Series")
	vZero := ec.cat.mustCreateVolume(ec.ctx, t, "Zero Page Only", []string{tmpSer})
	vNoDig := ec.cat.mustCreateVolume(ec.ctx, t, "No Digest Only", []string{tmpSer})
	vAlt := ec.cat.mustCreateVolume(ec.ctx, t, "Zero Pref With Valid Alt", []string{tmpSer})
	aZero := ec.cat.mustCreateAsset(ec.ctx, t, vZero, "trk-zero.cbz")
	aNoDig := ec.cat.mustCreateAsset(ec.ctx, t, vNoDig, "trk-nodig.cbz")
	aAltBad := ec.cat.mustCreateAsset(ec.ctx, t, vAlt, "trk-alt-bad.cbz")
	aAltGood := ec.cat.mustCreateAsset(ec.ctx, t, vAlt, "trk-alt-good.cbz")
	t.Cleanup(func() {
		_, _ = ec.cat.tdb.Exec(context.Background(), `DELETE FROM media_assets WHERE id = ANY($1::text[])`, []string{aZero, aNoDig, aAltBad, aAltGood})
		_, _ = ec.cat.tdb.Exec(context.Background(), `DELETE FROM volumes WHERE id = ANY($1::text[])`, []string{vZero, vNoDig, vAlt})
		_, _ = ec.cat.tdb.Exec(context.Background(), `DELETE FROM series WHERE id = $1`, tmpSer)
	})
	for _, stmt := range []struct {
		sql  string
		args []any
	}{
		{`UPDATE media_assets SET page_count = 0 WHERE id = ANY($1::text[])`, []any{[]string{aZero, aAltBad}}},
		{`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ($1, 'XXH3_64_PARTIAL', 'aaaa1111bbbb2222', true, 'SCAN', NOW()), ($2, 'XXH3_64_PARTIAL', 'cccc3333dddd4444', true, 'SCAN', NOW()), ($3, 'XXH3_64_PARTIAL', 'eeee5555ffff6666', true, 'SCAN', NOW())`, []any{aZero, aAltBad, aAltGood}},
		{`UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, []any{aAltBad, vAlt}},
	} {
		if _, err := ec.cat.tdb.Exec(ec.ctx, stmt.sql, stmt.args...); err != nil {
			t.Fatalf("setup tracker eligibility fixture: %v", err)
		}
	}
	eligSnap, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, tmpSer)
	if err != nil {
		t.Fatalf("reader ListSeriesTrackerBooks(tmpSer): %v", err)
	}
	if len(eligSnap.Books) != 1 || eligSnap.Books[0].VolumeID != vAlt {
		t.Fatalf("tracker eligibility books = %+v, want only [%s] (excluding zero-page=%s and digest-less=%s)", eligSnap.Books, vAlt, vZero, vNoDig)
	}
	if _, err := ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET preferred_asset_id = NULL WHERE id = $1`, vAlt); err != nil {
		t.Fatalf("clear preferred_asset_id: %v", err)
	}

	// Verify ListVolumes shares one read-only SeriesNumberingContext pointer per series,
	// and ListSeriesTrackerBooks preserves Numbering even when zero books are trackable.
	mixSer := ec.cat.mustCreateSeries(ec.ctx, t, "Shared Numbering Context Series")
	mv1 := ec.cat.mustCreateVolume(ec.ctx, t, "Mix Unk 1", []string{mixSer})
	mv2 := ec.cat.mustCreateVolume(ec.ctx, t, "Mix Unk 2", []string{mixSer})
	mc10 := ec.cat.mustCreateVolume(ec.ctx, t, "Mix Ch 10", []string{mixSer})
	t.Cleanup(func() {
		_, _ = ec.cat.tdb.Exec(context.Background(), `DELETE FROM volumes WHERE id = ANY($1::text[])`, []string{mv1, mv2, mc10})
		_, _ = ec.cat.tdb.Exec(context.Background(), `DELETE FROM series WHERE id = $1`, mixSer)
	})
	if _, err := ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET kind = 'CHAPTER', number = 10 WHERE id = $1`, mc10); err != nil {
		t.Fatalf("mark mc10 chapter: %v", err)
	}
	mixVols, err := ec.repo.ListVolumes(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, storage.VolumeReadFilter{SeriesID: mixSer})
	if err != nil {
		t.Fatalf("ListVolumes(mixSer): %v", err)
	}
	if len(mixVols) != 3 || mixVols[0].SeriesNumbering == nil {
		t.Fatalf("expected 3 volumes with SeriesNumbering, got %d", len(mixVols))
	}
	if mixVols[0].SeriesNumbering != mixVols[1].SeriesNumbering || mixVols[1].SeriesNumbering != mixVols[2].SeriesNumbering {
		t.Fatalf("expected volumes in %s to share one SeriesNumbering pointer", mixSer)
	}
	emptySnap, err := ec.repo.ListSeriesTrackerBooks(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, mixSer)
	if err != nil {
		t.Fatalf("ListSeriesTrackerBooks(mixSer): %v", err)
	}
	if len(emptySnap.Books) != 0 {
		t.Fatalf("expected zero trackable books in mixSer, got %+v", emptySnap.Books)
	}
	if !emptySnap.Numbering.IsMixed || !emptySnap.Numbering.HasUnknownRangeVolumes || emptySnap.Numbering.UnknownRangeCount != 2 {
		t.Fatalf("expected mixed numbering preserved on empty tracker snapshot, got %+v", emptySnap.Numbering)
	}
}

func enforceGetAssetByID(t *testing.T, ec *catalogueEnforcementCtx) {
	got, err := ec.repo.GetAssetByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.aKidsClean)
	if err != nil || got.ID != ec.cat.aKidsClean {
		t.Fatalf("timmy GetAssetByID(aKidsClean) = (%+v, %v)", got, err)
	}

	for _, tc := range []struct {
		name  string
		scope storage.CatalogueReadScope
		id    string
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, ec.cat.aKidsClean},
		{"multiRole fail closed", storage.CatalogueReadScope{Principal: ec.multiRole}, ec.cat.aKidsClean},
		{"reader RESTRICT nsfw on aKidsNSFW", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.aKidsNSFW},
		{"reader RESTRICT nsfw on aCleanInRestrictedVol", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.aCleanInRestrictedVol},
		{"reader RESTRICT nsfw on aInAltRestricted", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.aInAltRestricted},
		{"timmy ALLOW kids on aAllowedInHiddenVol", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.aAllowedInHiddenVol},
		{"timmy ALLOW kids on aAllowedInUnallowedStandal", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.aAllowedInUnallowedStandal},
		{"admin normal hides aKidsTrashed", storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.aKidsTrashed},
		{"adminPAT IncludeTrashed=true hides aInTrashedVol", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, ec.cat.aInTrashedVol},
	} {
		_, err := ec.repo.GetAssetByID(ec.ctx, tc.scope, tc.id)
		assertNotFound(t, tc.name, err)
	}

	trashed, err := ec.repo.GetAssetByID(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.aKidsTrashed)
	if err != nil || trashed.ID != ec.cat.aKidsTrashed {
		t.Fatalf("admin trash GetAssetByID(aKidsTrashed) = (%+v, %v)", trashed, err)
	}
}

func enforceGetAuthorizedAssetFile(t *testing.T, ec *catalogueEnforcementCtx) {
	// Seed a current partial digest on aKidsClean to verify AuthorizedAssetFile exposes it.
	if _, err := ec.cat.tdb.Exec(ec.ctx, `
		INSERT INTO asset_digests (asset_id, kind, value, is_current, reason)
		VALUES ($1, 'XXH3_64_PARTIAL', '0123456789abcdef', true, 'SCAN')
		ON CONFLICT (asset_id, kind, value) DO UPDATE SET is_current = true`, ec.cat.aKidsClean); err != nil {
		t.Fatalf("seed asset_digests for aKidsClean: %v", err)
	}
	t.Cleanup(func() {
		_, _ = ec.cat.tdb.Exec(context.Background(), `DELETE FROM asset_digests WHERE asset_id = $1 AND value = '0123456789abcdef'`, ec.cat.aKidsClean)
	})
	file, err := ec.repo.GetAuthorizedAssetFile(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.aKidsClean)
	if err != nil {
		t.Fatalf("timmy GetAuthorizedAssetFile(aKidsClean) err: %v", err)
	}
	if file.AssetID != ec.cat.aKidsClean ||
		file.VolumeID != ec.cat.vInKids ||
		file.LibraryID != ec.cat.libraryID ||
		file.LibraryRootID != ec.cat.rootID ||
		!bytes.Equal(file.RootPathBytes, []byte("/manga")) ||
		!bytes.Equal(file.RelPathBytes, []byte("kids-clean.cbz")) ||
		file.Format != domain.MediaFormatCBZ ||
		file.DigestKind != domain.DigestKindXXH364Partial ||
		file.Digest != "0123456789abcdef" {
		t.Fatalf("unexpected AuthorizedAssetFile: %+v", file)
	}

	for _, tc := range []struct {
		name  string
		scope storage.CatalogueReadScope
		id    string
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, ec.cat.aKidsClean},
		{"multiRole fail closed", storage.CatalogueReadScope{Principal: ec.multiRole}, ec.cat.aKidsClean},
		{"reader RESTRICT nsfw on aKidsNSFW", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.aKidsNSFW},
		{"reader RESTRICT nsfw on aCleanInRestrictedVol", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.aCleanInRestrictedVol},
		{"reader RESTRICT nsfw on aInAltRestricted", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.aInAltRestricted},
		{"timmy ALLOW kids on aAllowedInHiddenVol", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.aAllowedInHiddenVol},
		{"admin normal hides trashed asset file", storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.aKidsTrashed},
		{"adminPAT IncludeTrashed=true hides trashed asset file", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, ec.cat.aKidsTrashed},
	} {
		_, err := ec.repo.GetAuthorizedAssetFile(ec.ctx, tc.scope, tc.id)
		assertNotFound(t, tc.name, err)
	}

	trashedFile, err := ec.repo.GetAuthorizedAssetFile(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.aKidsTrashed)
	if err != nil || trashedFile.AssetID != ec.cat.aKidsTrashed || !bytes.Equal(trashedFile.RelPathBytes, []byte("kids-trashed.cbz")) {
		t.Fatalf("admin trash GetAuthorizedAssetFile(aKidsTrashed) = (%+v, %v)", trashedFile, err)
	}
}

func enforceSelectPreferredAssetFileForVolume(t *testing.T, ec *catalogueEnforcementCtx) {
	// Set vInKids.preferred_asset_id = aKidsNSFW and point reader's progress locator to aKidsNSFW.
	// Restricted readers must NOT receive aKidsNSFW and must fall back cleanly to aKidsClean.
	if _, err := ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, ec.cat.aKidsNSFW, ec.cat.vInKids); err != nil {
		t.Fatalf("set preferred_asset_id: %v", err)
	}
	if _, err := ec.cat.tdb.Exec(ec.ctx, `
		UPDATE reading_progress
		SET locator = jsonb_build_object('type', 'page', 'page', 2, 'page_count', 20, 'asset_id', $1::text)
		WHERE user_id = $2 AND volume_id = $3`,
		ec.cat.aKidsNSFW, ec.cat.readerUser.ID, ec.cat.vInKids,
	); err != nil {
		t.Fatalf("set reader locator asset_id: %v", err)
	}
	t.Cleanup(func() {
		_, _ = ec.cat.tdb.Exec(context.Background(), `UPDATE volumes SET preferred_asset_id = NULL WHERE id = $1`, ec.cat.vInKids)
	})

	// Admin (unrestricted) gets preferred_asset_id aKidsNSFW.
	adminChosen, err := ec.repo.SelectPreferredAssetFileForVolume(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.vInKids)
	if err != nil || adminChosen.AssetID != ec.cat.aKidsNSFW {
		t.Fatalf("admin SelectPreferredAssetFileForVolume(vInKids) = (%+v, %v), want %s", adminChosen, err, ec.cat.aKidsNSFW)
	}

	// Reader (RESTRICT nsfw) falls back to aKidsClean even with preferred_asset_id and locator pointing at aKidsNSFW.
	readerChosen, err := ec.repo.SelectPreferredAssetFileForVolume(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKids)
	if err != nil || readerChosen.AssetID != ec.cat.aKidsClean {
		t.Fatalf("reader SelectPreferredAssetFileForVolume(vInKids) = (%+v, %v), want %s", readerChosen, err, ec.cat.aKidsClean)
	}

	// Admin with IncludeTrashed=true must still exclude trashed preferred_asset_id and trashed locator targets.
	if _, err := ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, ec.cat.aKidsTrashed, ec.cat.vInKids); err != nil {
		t.Fatalf("set preferred_asset_id=aKidsTrashed: %v", err)
	}
	if _, err := ec.cat.tdb.Exec(ec.ctx, `
		UPDATE reading_progress
		SET locator = jsonb_build_object('type', 'page', 'page', 5, 'page_count', 20, 'asset_id', $1::text)
		WHERE user_id = $2 AND volume_id = $3`,
		ec.cat.aKidsTrashed, ec.cat.adminUser.ID, ec.cat.vInKids,
	); err != nil {
		t.Fatalf("set admin locator asset_id: %v", err)
	}
	adminTrashPref, err := ec.repo.SelectPreferredAssetFileForVolume(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.vInKids)
	if err != nil || adminTrashPref.AssetID != ec.cat.aKidsClean {
		t.Fatalf("admin IncludeTrashed=true SelectPreferredAssetFileForVolume(vInKids) = (%+v, %v), want non-trashed fallback %s", adminTrashPref, err, ec.cat.aKidsClean)
	}
	_, _ = ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET preferred_asset_id = NULL WHERE id = $1`, ec.cat.vInKids)

	// Exact principal ID binding for locator lookup: padded user ID must not resolve real reader's locator.
	const cleanAltAssetID = "a-kids-clean-locator-check"
	if _, err := ec.cat.tdb.Exec(ec.ctx, `
		INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, format, page_count, created_at)
		VALUES ($1, $2, $3, $4, 'kids-clean-2.cbz', 'kids-clean-2.cbz', 1024, 'CBZ', 20, NOW() + INTERVAL '1 hour')`,
		cleanAltAssetID, ec.cat.vInKids, ec.cat.rootID, []byte("kids-clean-2.cbz"),
	); err != nil {
		t.Fatalf("insert secondary clean asset: %v", err)
	}
	t.Cleanup(func() {
		_, _ = ec.cat.tdb.Exec(context.Background(), `DELETE FROM media_assets WHERE id = $1`, cleanAltAssetID)
	})
	if _, err := ec.cat.tdb.Exec(ec.ctx, `
		UPDATE reading_progress
		SET locator = jsonb_build_object('type', 'page', 'page', 3, 'page_count', 20, 'asset_id', $1::text)
		WHERE user_id = $2 AND volume_id = $3`,
		cleanAltAssetID, ec.cat.readerUser.ID, ec.cat.vInKids,
	); err != nil {
		t.Fatalf("point reader locator to %s: %v", cleanAltAssetID, err)
	}
	readerByLocator, err := ec.repo.SelectPreferredAssetFileForVolume(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKids)
	if err != nil || readerByLocator.AssetID != cleanAltAssetID {
		t.Fatalf("reader locator selection = (%+v, %v), want %s", readerByLocator, err, cleanAltAssetID)
	}
	paddedReader := domain.NewPrincipal(domain.User{ID: " " + ec.cat.readerUser.ID + " ", Username: ec.cat.readerUser.Username}, ec.reader.Roles, domain.CredentialKindPassword, "c-pad", nil)
	paddedChosen, err := ec.repo.SelectPreferredAssetFileForVolume(ec.ctx, storage.CatalogueReadScope{Principal: paddedReader}, ec.cat.vInKids)
	if err != nil || paddedChosen.AssetID != ec.cat.aKidsClean {
		t.Fatalf("padded reader ID must not resolve reader locator; got (%+v, %v), want oldest %s", paddedChosen, err, ec.cat.aKidsClean)
	}
	if _, err := ec.cat.tdb.Exec(ec.ctx, `DELETE FROM media_assets WHERE id = $1`, cleanAltAssetID); err != nil {
		t.Fatalf("cleanup secondary clean asset: %v", err)
	}

	// Restricted/hidden/trashed/zero-asset volumes return ErrNotFound.
	for _, tc := range []struct {
		name  string
		scope storage.CatalogueReadScope
		volID string
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, ec.cat.vInKids},
		{"multiRole zero policies", storage.CatalogueReadScope{Principal: ec.multiRole}, ec.cat.vInKids},
		{"reader on restricted vInKidsVolRestricted", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKidsVolRestricted},
		{"reader on alt-restricted vAltPathRestrictedSec", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vAltPathRestrictedSec},
		{"timmy on vAllowedVolInClean", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vAllowedVolInClean},
		{"timmy on vZeroAssetsInKids", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vZeroAssetsInKids},
		{"admin normal on vTrashedInKids", storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.vTrashedInKids},
		{"admin IncludeTrashed=true excludes trashed volume vTrashedInKids", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.vTrashedInKids},
		{"admin IncludeTrashed=true excludes volume in trashed series", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.vInTrashedSeries},
		{"adminPAT IncludeTrashed=true on vTrashedInKids", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, ec.cat.vTrashedInKids},
	} {
		_, err := ec.repo.SelectPreferredAssetFileForVolume(ec.ctx, tc.scope, tc.volID)
		assertNotFound(t, tc.name, err)
	}

	// Missing asset is skipped by SelectPreferredAsset; when the only permitted asset is missing, ErrNotFound is returned.
	now := time.Now().UTC()
	if _, err := ec.cat.tdb.Exec(ec.ctx, `UPDATE media_assets SET missing_since = $1 WHERE id = $2`, now, ec.cat.aKidsClean); err != nil {
		t.Fatalf("mark aKidsClean missing: %v", err)
	}
	t.Cleanup(func() {
		_, _ = ec.cat.tdb.Exec(context.Background(), `UPDATE media_assets SET missing_since = NULL WHERE id = $1`, ec.cat.aKidsClean)
	})
	_, err = ec.repo.SelectPreferredAssetFileForVolume(ec.ctx, storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vInKids)
	assertNotFound(t, "timmy when only permitted variant is missing", err)
}

func enforceListAuthorizedVolumeAssetFiles(t *testing.T, ec *catalogueEnforcementCtx) {
	if _, err := ec.cat.tdb.Exec(ec.ctx, `UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, ec.cat.aKidsNSFW, ec.cat.vInKids); err != nil {
		t.Fatalf("set preferred_asset_id: %v", err)
	}
	t.Cleanup(func() {
		_, _ = ec.cat.tdb.Exec(context.Background(), `UPDATE volumes SET preferred_asset_id = NULL WHERE id = $1`, ec.cat.vInKids)
	})

	// Admin receives both non-trashed available variants ranked with preferred_asset_id first.
	adminFiles, err := ec.repo.ListAuthorizedVolumeAssetFiles(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.vInKids)
	if err != nil {
		t.Fatalf("admin ListAuthorizedVolumeAssetFiles(vInKids): %v", err)
	}
	if len(adminFiles) != 2 || adminFiles[0].AssetID != ec.cat.aKidsNSFW || adminFiles[1].AssetID != ec.cat.aKidsClean {
		t.Fatalf("admin ListAuthorizedVolumeAssetFiles = %+v, want [aKidsNSFW, aKidsClean]", adminFiles)
	}

	// Reader receives only the permitted clean variant.
	readerFiles, err := ec.repo.ListAuthorizedVolumeAssetFiles(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKids)
	if err != nil {
		t.Fatalf("reader ListAuthorizedVolumeAssetFiles(vInKids): %v", err)
	}
	if len(readerFiles) != 1 || readerFiles[0].AssetID != ec.cat.aKidsClean {
		t.Fatalf("reader ListAuthorizedVolumeAssetFiles = %+v, want [aKidsClean]", readerFiles)
	}

	for _, tc := range []struct {
		name  string
		scope storage.CatalogueReadScope
		volID string
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, ec.cat.vInKids},
		{"multiRole zero policies", storage.CatalogueReadScope{Principal: ec.multiRole}, ec.cat.vInKids},
		{"reader on restricted vInKidsVolRestricted", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKidsVolRestricted},
		{"reader on alt-restricted vAltPathRestrictedSec", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vAltPathRestrictedSec},
		{"timmy on vAllowedVolInClean", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vAllowedVolInClean},
		{"timmy on vZeroAssetsInKids", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vZeroAssetsInKids},
		{"admin IncludeTrashed=true excludes trashed volume", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.vTrashedInKids},
	} {
		_, err := ec.repo.ListAuthorizedVolumeAssetFiles(ec.ctx, tc.scope, tc.volID)
		assertNotFound(t, tc.name, err)
	}
}

func enforceListSeriesCoverCandidates(t *testing.T, ec *catalogueEnforcementCtx) {
	// Admin sees visible non-trashed volumes of sKids that have available non-trashed assets, bounded by limit/cursor.
	allAdmin, err := ec.repo.ListSeriesCoverCandidates(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.sKids, 20, nil)
	if err != nil {
		t.Fatalf("admin ListSeriesCoverCandidates(sKids): %v", err)
	}
	if len(allAdmin) < 2 {
		t.Fatalf("expected at least 2 candidates for admin on sKids, got %d", len(allAdmin))
	}
	for _, c := range allAdmin {
		if c.VolumeID == ec.cat.vZeroAssetsInKids || c.VolumeID == ec.cat.vTrashedInKids {
			t.Fatalf("ListSeriesCoverCandidates leaked empty or trashed volume %s", c.VolumeID)
		}
		if len(c.Files) == 0 {
			t.Fatalf("candidate %s had zero files", c.VolumeID)
		}
		if c.Cursor.VolumeID != c.VolumeID {
			t.Fatalf("candidate %s cursor VolumeID = %q", c.VolumeID, c.Cursor.VolumeID)
		}
	}

	// Limit=1 returns only the first candidate; advancing via Cursor iterates allAdmin in exact order.
	var gotIDs []string
	var after *storage.SeriesCoverCursor
	for range len(allAdmin) + 1 {
		page, err := ec.repo.ListSeriesCoverCandidates(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.sKids, 1, after)
		if err != nil {
			t.Fatalf("cursor page ListSeriesCoverCandidates(after=%+v): %v", after, err)
		}
		if len(page) == 0 {
			break
		}
		gotIDs = append(gotIDs, page[0].VolumeID)
		c := page[0].Cursor
		after = &c
	}
	if len(gotIDs) != len(allAdmin) {
		t.Fatalf("cursor walk len = %d (%v), want %d", len(gotIDs), gotIDs, len(allAdmin))
	}
	for i := range allAdmin {
		if gotIDs[i] != allAdmin[i].VolumeID {
			t.Fatalf("cursor walk[%d] = %s, want %s", i, gotIDs[i], allAdmin[i].VolumeID)
		}
	}

	// Reader excludes vInKidsVolRestricted and vAltPathRestrictedSec and aKidsNSFW.
	readerCands, err := ec.repo.ListSeriesCoverCandidates(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.sKids, 20, nil)
	if err != nil {
		t.Fatalf("reader ListSeriesCoverCandidates(sKids): %v", err)
	}
	for _, c := range readerCands {
		if c.VolumeID == ec.cat.vInKidsVolRestricted || c.VolumeID == ec.cat.vAltPathRestrictedSec {
			t.Fatalf("reader ListSeriesCoverCandidates leaked restricted volume %s", c.VolumeID)
		}
		for _, f := range c.Files {
			if f.AssetID == ec.cat.aKidsNSFW {
				t.Fatalf("reader ListSeriesCoverCandidates leaked restricted asset %s", f.AssetID)
			}
		}
	}

	// Invalid cursors fail closed rather than silently resetting to page 0.
	nanVal := math.NaN()
	for _, bad := range []*storage.SeriesCoverCursor{
		{},
		{VolumeID: allAdmin[0].VolumeID, Position: &nanVal},
	} {
		if _, err := ec.repo.ListSeriesCoverCandidates(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.sKids, 8, bad); err == nil {
			t.Fatalf("expected error for invalid cursor %+v", bad)
		}
	}

	// Restricted/trashed/unallowed/nil series return ErrNotFound even with IncludeTrashed=true.
	for _, tc := range []struct {
		name     string
		scope    storage.CatalogueReadScope
		seriesID string
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, ec.cat.sKids},
		{"multiRole zero policies", storage.CatalogueReadScope{Principal: ec.multiRole}, ec.cat.sKids},
		{"reader on sNSFW", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.sNSFW},
		{"timmy on sClean", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.sClean},
		{"admin IncludeTrashed=true on sTrashed", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.sTrashed},
	} {
		_, err := ec.repo.ListSeriesCoverCandidates(ec.ctx, tc.scope, tc.seriesID, 8, nil)
		assertNotFound(t, tc.name, err)
	}
}

func enforceGetReadingProgress(t *testing.T, ec *catalogueEnforcementCtx) {
	// Reader sees own progress on visible volume vInKids (page 2 or 1, NOT admin's page 5).
	rpReader, err := ec.repo.GetReadingProgress(ec.ctx, storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKids)
	if err != nil || rpReader.UserID != ec.cat.readerUser.ID || rpReader.VolumeID != ec.cat.vInKids || rpReader.Source != "REST" {
		t.Fatalf("reader GetReadingProgress(vInKids) = (%+v, %v)", rpReader, err)
	}

	// Admin sees own progress on vInKids (KOMGA, completed=true).
	rpAdmin, err := ec.repo.GetReadingProgress(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.vInKids)
	if err != nil || rpAdmin.UserID != ec.cat.adminUser.ID || rpAdmin.Source != "KOMGA" || !rpAdmin.Completed {
		t.Fatalf("admin GetReadingProgress(vInKids) = (%+v, %v)", rpAdmin, err)
	}

	paddedReader := domain.NewPrincipal(domain.User{ID: " " + ec.cat.readerUser.ID, Username: ec.cat.readerUser.Username}, ec.reader.Roles, domain.CredentialKindPassword, "c-pad-r", nil)
	paddedAdmin := domain.NewPrincipal(domain.User{ID: ec.cat.adminUser.ID + " ", Username: ec.cat.adminUser.Username}, ec.admin.Roles, domain.CredentialKindPassword, "c-pad-a", nil)

	// Restricted/other-user/padded-ID/trashed progress returns ErrNotFound.
	for _, tc := range []struct {
		name  string
		scope storage.CatalogueReadScope
		volID string
	}{
		{"nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, ec.cat.vInKids},
		{"whitespace-only user ID", storage.CatalogueReadScope{Principal: domain.NewPrincipal(domain.User{ID: "   "}, ec.admin.Roles, domain.CredentialKindPassword, "c-ws", nil), IncludeTrashed: true}, ec.cat.vInKids},
		{"padded reader ID must not match reader progress", storage.CatalogueReadScope{Principal: paddedReader}, ec.cat.vInKids},
		{"padded admin ID must not match admin progress", storage.CatalogueReadScope{Principal: paddedAdmin, IncludeTrashed: true}, ec.cat.vInKids},
		{"multiRole zero policies", storage.CatalogueReadScope{Principal: ec.multiRole}, ec.cat.vInKids},
		{"timmy cannot see reader or admin progress on vInKids", storage.CatalogueReadScope{Principal: ec.timmy}, ec.cat.vInKids},
		{"admin cannot see reader progress on vStandaloneKids", storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.vStandaloneKids},
		{"reader RESTRICT nsfw hides own progress on vInKidsVolRestricted", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vInKidsVolRestricted},
		{"reader RESTRICT nsfw hides own progress on vAltPathRestrictedSec", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vAltPathRestrictedSec},
		{"reader hides own progress on vTrashedInKids", storage.CatalogueReadScope{Principal: ec.reader}, ec.cat.vTrashedInKids},
		{"admin normal hides own progress on vInTrashedSeries", storage.CatalogueReadScope{Principal: ec.admin}, ec.cat.vInTrashedSeries},
		{"adminPAT IncludeTrashed=true hides own progress on vInTrashedSeries", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, ec.cat.vInTrashedSeries},
	} {
		_, err := ec.repo.GetReadingProgress(ec.ctx, tc.scope, tc.volID)
		assertNotFound(t, tc.name, err)
	}

	// Admin trash view sees own progress on vInTrashedSeries (not reader's vTrashedInKids!).
	rpAdminTrash, err := ec.repo.GetReadingProgress(ec.ctx, storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, ec.cat.vInTrashedSeries)
	if err != nil || rpAdminTrash.UserID != ec.cat.adminUser.ID {
		t.Fatalf("admin trash GetReadingProgress(vInTrashedSeries) = (%+v, %v)", rpAdminTrash, err)
	}
}

func enforceListReadingProgress(t *testing.T, ec *catalogueEnforcementCtx) {
	assertProgressVols := func(name string, scope storage.CatalogueReadScope, filter storage.ReadingProgressReadFilter, wantUserID string, wantVols []string) {
		t.Helper()
		list, err := ec.repo.ListReadingProgress(ec.ctx, scope, filter)
		if err != nil {
			t.Fatalf("%s: ListReadingProgress err: %v", name, err)
		}
		got := make([]string, len(list))
		for i, rp := range list {
			if wantUserID != "" && rp.UserID != wantUserID {
				t.Fatalf("%s: leaked foreign user_id %q (want %q)", name, rp.UserID, wantUserID)
			}
			got[i] = rp.VolumeID
		}
		slices.Sort(got)
		wantSorted := slices.Clone(wantVols)
		slices.Sort(wantSorted)
		if !slices.Equal(got, wantSorted) {
			t.Fatalf("%s: ListReadingProgress vols = %v, want %v", name, got, wantSorted)
		}
	}

	paddedAdmin := domain.NewPrincipal(domain.User{ID: " " + ec.cat.adminUser.ID + " ", Username: ec.cat.adminUser.Username}, ec.admin.Roles, domain.CredentialKindPassword, "c-pad-a", nil)
	assertProgressVols("nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, storage.ReadingProgressReadFilter{}, "", nil)
	assertProgressVols("padded admin ID sees nothing", storage.CatalogueReadScope{Principal: paddedAdmin, IncludeTrashed: true}, storage.ReadingProgressReadFilter{}, "", nil)
	assertProgressVols("timmy has no progress", storage.CatalogueReadScope{Principal: ec.timmy}, storage.ReadingProgressReadFilter{}, ec.cat.restrictedUser.ID, nil)
	assertProgressVols("reader RESTRICT nsfw", storage.CatalogueReadScope{Principal: ec.reader}, storage.ReadingProgressReadFilter{}, ec.cat.readerUser.ID, []string{
		ec.cat.vInKids, ec.cat.vAllowedVolInClean, ec.cat.vStandaloneKids,
	})
	assertProgressVols("admin normal sees only own non-trashed progress", storage.CatalogueReadScope{Principal: ec.admin}, storage.ReadingProgressReadFilter{}, ec.cat.adminUser.ID, []string{ec.cat.vInKids})
	assertProgressVols("adminPAT IncludeTrashed=true hides trashed", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, storage.ReadingProgressReadFilter{}, ec.cat.adminUser.ID, []string{ec.cat.vInKids})
	assertProgressVols("admin IncludeTrashed=true sees both own progress rows", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, storage.ReadingProgressReadFilter{}, ec.cat.adminUser.ID, []string{ec.cat.vInKids, ec.cat.vInTrashedSeries})

	completedTrue := true
	assertProgressVols("admin IncludeTrashed=true Completed=true", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, storage.ReadingProgressReadFilter{Completed: &completedTrue}, ec.cat.adminUser.ID, []string{ec.cat.vInKids})
}

func enforceCountReadingProgress(t *testing.T, ec *catalogueEnforcementCtx) {
	assertCount := func(name string, scope storage.CatalogueReadScope, filter storage.ReadingProgressReadFilter, want int64) {
		t.Helper()
		cnt, err := ec.repo.CountReadingProgress(ec.ctx, scope, filter)
		if err != nil {
			t.Fatalf("%s: CountReadingProgress err: %v", name, err)
		}
		if cnt != want {
			t.Fatalf("%s: CountReadingProgress = %d, want %d", name, cnt, want)
		}
	}

	paddedReader := domain.NewPrincipal(domain.User{ID: ec.cat.readerUser.ID + " ", Username: ec.cat.readerUser.Username}, ec.reader.Roles, domain.CredentialKindPassword, "c-pad-r", nil)
	assertCount("nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, storage.ReadingProgressReadFilter{}, 0)
	assertCount("padded reader ID counts 0", storage.CatalogueReadScope{Principal: paddedReader}, storage.ReadingProgressReadFilter{}, 0)
	assertCount("multiRole zero policies", storage.CatalogueReadScope{Principal: ec.multiRole}, storage.ReadingProgressReadFilter{}, 0)
	assertCount("timmy has 0 progress", storage.CatalogueReadScope{Principal: ec.timmy}, storage.ReadingProgressReadFilter{}, 0)
	assertCount("reader RESTRICT nsfw", storage.CatalogueReadScope{Principal: ec.reader}, storage.ReadingProgressReadFilter{}, 3)
	assertCount("admin normal", storage.CatalogueReadScope{Principal: ec.admin}, storage.ReadingProgressReadFilter{}, 1)
	assertCount("adminPAT IncludeTrashed=true", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, storage.ReadingProgressReadFilter{}, 1)
	assertCount("admin IncludeTrashed=true", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, storage.ReadingProgressReadFilter{}, 2)

	completedFalse := false
	assertCount("admin IncludeTrashed=true Completed=false", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, storage.ReadingProgressReadFilter{Completed: &completedFalse}, 1)
}

func enforceBrowseFolder(t *testing.T, ec *catalogueEnforcementCtx) {
	assertAssetIDs := func(name string, scope storage.CatalogueReadScope, filter storage.FolderBrowseFilter, want []string) {
		t.Helper()
		res, err := ec.repo.BrowseFolder(ec.ctx, scope, filter)
		if err != nil {
			t.Fatalf("%s: BrowseFolder err: %v", name, err)
		}
		got := make([]string, 0, len(res.Entries))
		for _, e := range res.Entries {
			if e.Kind != storage.FolderEntryKindFile {
				t.Fatalf("%s: expected only FILE entries, got %+v", name, e)
			}
			got = append(got, e.AssetID)
		}
		slices.Sort(got)
		wantSorted := slices.Clone(want)
		slices.Sort(wantSorted)
		if !slices.Equal(got, wantSorted) {
			t.Fatalf("%s: BrowseFolder files = %v, want %v", name, got, wantSorted)
		}
		if res.TotalCount != int64(len(wantSorted)) {
			t.Fatalf("%s: BrowseFolder TotalCount = %d, want %d", name, res.TotalCount, len(wantSorted))
		}
	}

	cat := ec.cat
	rootFilter := storage.FolderBrowseFilter{LibraryID: cat.libraryID}
	assertAssetIDs("nil principal", storage.CatalogueReadScope{IncludeTrashed: true}, rootFilter, nil)
	assertAssetIDs("empty user principal", storage.CatalogueReadScope{Principal: &domain.Principal{}}, rootFilter, nil)
	assertAssetIDs("multiRole fail closed", storage.CatalogueReadScope{Principal: ec.multiRole, IncludeTrashed: true}, rootFilter, nil)
	assertAssetIDs("timmy ALLOW kids + RESTRICT nsfw", storage.CatalogueReadScope{Principal: ec.timmy}, rootFilter, []string{
		cat.aKidsClean, cat.aStandaloneClean, cat.aInKidsAndClean,
	})
	assertAssetIDs("timmy + group ALLOW all-ages", storage.CatalogueReadScope{
		Principal:     ec.timmy,
		GroupPolicies: []domain.GroupLabelPolicy{{GroupClaim: "family", LabelID: cat.lblAllAges, Effect: domain.PolicyEffectAllow}},
	}, rootFilter, []string{
		cat.aKidsClean, cat.aStandaloneClean, cat.aInKidsAndClean, cat.aInAllAges,
	})
	assertAssetIDs("timmy + group RESTRICT kids", storage.CatalogueReadScope{
		Principal:     ec.timmy,
		GroupPolicies: []domain.GroupLabelPolicy{{GroupClaim: "strict", LabelID: cat.lblKids, Effect: domain.PolicyEffectRestrict}},
	}, rootFilter, nil)
	assertAssetIDs("reader RESTRICT nsfw", storage.CatalogueReadScope{Principal: ec.reader}, rootFilter, []string{
		cat.aKidsClean,
		cat.aAllowedInHiddenVol,
		cat.aAllowedInUnallowedStandal,
		cat.aStandaloneUnlabeledDefault,
		cat.aStandaloneClean,
		cat.aInClean,
		cat.aInKidsAndClean,
		cat.aInAllAges,
	})
	assertAssetIDs("admin normal excludes trashed", storage.CatalogueReadScope{Principal: ec.admin}, rootFilter, []string{
		cat.aKidsClean,
		cat.aKidsNSFW,
		cat.aAllowedInHiddenVol,
		cat.aCleanInRestrictedVol,
		cat.aKidsInRestrictedVol,
		cat.aInAltRestricted,
		cat.aAltPrimaryRestricted,
		cat.aAllowedInUnallowedStandal,
		cat.aStandaloneUnlabeledDefault,
		cat.aStandaloneClean,
		cat.aStandaloneNSFW,
		cat.aInClean,
		cat.aInKidsAndClean,
		cat.aInAllAges,
	})
	assertAssetIDs("adminPAT IncludeTrashed=true excludes trashed", storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, rootFilter, []string{
		cat.aKidsClean,
		cat.aKidsNSFW,
		cat.aAllowedInHiddenVol,
		cat.aCleanInRestrictedVol,
		cat.aKidsInRestrictedVol,
		cat.aInAltRestricted,
		cat.aAltPrimaryRestricted,
		cat.aAllowedInUnallowedStandal,
		cat.aStandaloneUnlabeledDefault,
		cat.aStandaloneClean,
		cat.aStandaloneNSFW,
		cat.aInClean,
		cat.aInKidsAndClean,
		cat.aInAllAges,
	})
	assertAssetIDs("admin IncludeTrashed=true sees all assets", storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, rootFilter, cat.allAssetIDs)

	// Folder-level omission check in a dedicated second library, cleaned up before sibling subtests run.
	lib2 := domain.MustNewID()
	root2 := domain.MustNewID()
	if _, err := cat.tdb.Exec(ec.ctx, `INSERT INTO libraries (id, name) VALUES ($1, $2)`, lib2, "Folder Enforcement Lib"); err != nil {
		t.Fatalf("insert lib2: %v", err)
	}
	if _, err := cat.tdb.Exec(ec.ctx, `INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match) VALUES ($1, $2, $3, $4, $4)`,
		root2, lib2, []byte("/folder-enf"), "/folder-enf"); err != nil {
		t.Fatalf("insert root2: %v", err)
	}

	var lib2ItemIDs []string
	var lib2LabelIDs []string
	t.Cleanup(func() {
		cleanCtx := context.Background()
		if len(lib2ItemIDs) > 0 {
			_, _ = cat.tdb.Exec(cleanCtx, `DELETE FROM item_labels WHERE item_id = ANY($1::text[])`, lib2ItemIDs)
		}
		if len(lib2LabelIDs) > 0 {
			_, _ = cat.tdb.Exec(cleanCtx, `DELETE FROM labels WHERE id = ANY($1::text[])`, lib2LabelIDs)
		}
		_, _ = cat.tdb.Exec(cleanCtx, `DELETE FROM media_assets WHERE library_root_id = $1`, root2)
		_, _ = cat.tdb.Exec(cleanCtx, `DELETE FROM library_roots WHERE id = $1`, root2)
		_, _ = cat.tdb.Exec(cleanCtx, `DELETE FROM volumes WHERE library_id = $1`, lib2)
		_, _ = cat.tdb.Exec(cleanCtx, `DELETE FROM series WHERE library_id = $1`, lib2)
		_, _ = cat.tdb.Exec(cleanCtx, `DELETE FROM libraries WHERE id = $1`, lib2)
	})

	makeSeries := func(title string, labels ...string) string {
		id := domain.MustNewID()
		if _, err := cat.tdb.Exec(ec.ctx, `INSERT INTO series (id, library_id, title, title_sort) VALUES ($1, $2, $3, $3)`, id, lib2, title); err != nil {
			t.Fatalf("insert series %s: %v", title, err)
		}
		lib2ItemIDs = append(lib2ItemIDs, id)
		for _, l := range labels {
			if err := cat.labelRepo.AssignItemLabel(ec.ctx, &domain.ItemLabel{LabelID: l, ItemType: domain.ItemTypeSeries, ItemID: id}); err != nil {
				t.Fatalf("assign series label: %v", err)
			}
		}
		return id
	}
	makeVol := func(title string, seriesIDs []string, labels ...string) string {
		id := domain.MustNewID()
		if _, err := cat.tdb.Exec(ec.ctx, `INSERT INTO volumes (id, library_id, title) VALUES ($1, $2, $3)`, id, lib2, title); err != nil {
			t.Fatalf("insert volume %s: %v", title, err)
		}
		lib2ItemIDs = append(lib2ItemIDs, id)
		for i, sid := range seriesIDs {
			if _, err := cat.tdb.Exec(ec.ctx, `INSERT INTO series_memberships (volume_id, series_id, is_primary, position) VALUES ($1, $2, $3, $4)`,
				id, sid, i == 0, float64(i+1)); err != nil {
				t.Fatalf("insert membership: %v", err)
			}
		}
		for _, l := range labels {
			if err := cat.labelRepo.AssignItemLabel(ec.ctx, &domain.ItemLabel{LabelID: l, ItemType: domain.ItemTypeVolume, ItemID: id}); err != nil {
				t.Fatalf("assign volume label: %v", err)
			}
		}
		return id
	}
	makeAsset := func(volID, relPath string, labels ...string) string {
		id := domain.MustNewID()
		if _, err := cat.tdb.Exec(ec.ctx, `
			INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, format, page_count)
			VALUES ($1, $2, $3, $4, $5, $5, 512, 'CBZ', 10)`,
			id, volID, root2, []byte(relPath), relPath,
		); err != nil {
			t.Fatalf("insert asset %s: %v", relPath, err)
		}
		lib2ItemIDs = append(lib2ItemIDs, id)
		for _, l := range labels {
			if err := cat.labelRepo.AssignItemLabel(ec.ctx, &domain.ItemLabel{LabelID: l, ItemType: domain.ItemTypeAsset, ItemID: id}); err != nil {
				t.Fatalf("assign asset label: %v", err)
			}
		}
		return id
	}

	s2Kids := makeSeries("Lib2 Kids", cat.lblKids)
	s2Clean := makeSeries("Lib2 Clean")
	s2NSFW := makeSeries("Lib2 NSFW", cat.lblNSFW)
	s2Trashed := makeSeries("Lib2 Trashed", cat.lblKids, cat.lblTrash)

	v2Kids := makeVol("Lib2 V Kids", []string{s2Kids})
	v2NSFWVol := makeVol("Lib2 V NSFW", []string{s2Kids}, cat.lblNSFW)
	v2NSFWSeries := makeVol("Lib2 V in NSFW Series", []string{s2NSFW})
	v2SecNSFW := makeVol("Lib2 V Kids+NSFW", []string{s2Kids, s2NSFW})
	v2TrashedVol := makeVol("Lib2 V Trashed", []string{s2Kids}, cat.lblTrash)
	v2TrashedSeries := makeVol("Lib2 V in Trashed Series", []string{s2Trashed})
	v2KidsVolInCleanSeries := makeVol("Lib2 Kids Vol in Clean Series", []string{s2Clean}, cat.lblKids)
	v2Clean := makeVol("Lib2 V Clean", []string{s2Clean})

	userNSFWLbl := domain.MustNewID()
	if err := cat.labelRepo.CreateLabel(ec.ctx, &domain.Label{
		ID: userNSFWLbl, Scope: domain.LabelScopeUser, OwnerID: &cat.readerUser.ID, Name: "folder-nsfw-user",
	}); err != nil {
		t.Fatalf("create reader user label: %v", err)
	}
	lib2LabelIDs = append(lib2LabelIDs, userNSFWLbl)
	userKidsLbl := domain.MustNewID()
	if err := cat.labelRepo.CreateLabel(ec.ctx, &domain.Label{
		ID: userKidsLbl, Scope: domain.LabelScopeUser, OwnerID: &cat.restrictedUser.ID, Name: "folder-kids-user",
	}); err != nil {
		t.Fatalf("create timmy user label: %v", err)
	}
	lib2LabelIDs = append(lib2LabelIDs, userKidsLbl)

	aMixClean := makeAsset(v2Kids, "visible-mixed/clean.cbz")
	aMixNSFW := makeAsset(v2Kids, "visible-mixed/nsfw.cbz", cat.lblNSFW)
	aMixTrash := makeAsset(v2Kids, "visible-mixed/trashed.cbz", cat.lblTrash)
	_ = makeAsset(v2Kids, "only-asset-restricted/secret.cbz", cat.lblNSFW)
	_ = makeAsset(v2NSFWVol, "only-vol-restricted/book.cbz")
	_ = makeAsset(v2NSFWSeries, "only-series-restricted/book.cbz")
	_ = makeAsset(v2SecNSFW, "only-secondary-series-restricted/book.cbz")
	_ = makeAsset(v2Kids, "only-trashed-asset/gone.cbz", cat.lblTrash)
	_ = makeAsset(v2TrashedVol, "only-trashed-vol/gone.cbz")
	_ = makeAsset(v2TrashedSeries, "only-trashed-series/gone.cbz")
	_ = makeAsset(v2KidsVolInCleanSeries, "only-unallowed-vol-in-clean/book.cbz")
	_ = makeAsset(v2Clean, "user-labeled-folder/book.cbz", userNSFWLbl, userKidsLbl)

	assertFolderNames := func(name string, scope storage.CatalogueReadScope, prefix []byte, wantFolders []string, wantFileIDs []string) {
		t.Helper()
		res, err := ec.repo.BrowseFolder(ec.ctx, scope, storage.FolderBrowseFilter{LibraryID: lib2, FolderPathBytes: prefix})
		if err != nil {
			t.Fatalf("%s: BrowseFolder err: %v", name, err)
		}
		var gotFolders, gotFiles []string
		for _, e := range res.Entries {
			switch e.Kind {
			case storage.FolderEntryKindFolder:
				gotFolders = append(gotFolders, e.Name.Display)
			case storage.FolderEntryKindFile:
				gotFiles = append(gotFiles, e.AssetID)
			default:
				t.Fatalf("%s: unexpected entry kind %q", name, e.Kind)
			}
		}
		slices.Sort(gotFolders)
		slices.Sort(gotFiles)
		wf := slices.Clone(wantFolders)
		slices.Sort(wf)
		wfIDs := slices.Clone(wantFileIDs)
		slices.Sort(wfIDs)
		if !slices.Equal(gotFolders, wf) {
			t.Fatalf("%s: folders = %v, want %v", name, gotFolders, wf)
		}
		if !slices.Equal(gotFiles, wfIDs) {
			t.Fatalf("%s: fileIDs = %v, want %v", name, gotFiles, wfIDs)
		}
		if res.TotalCount != int64(len(wf)+len(wfIDs)) {
			t.Fatalf("%s: TotalCount = %d, want %d", name, res.TotalCount, len(wf)+len(wfIDs))
		}
	}

	assertFolderNames("timmy root omits restricted, trashed, unallowed-series, user-labeled folders",
		storage.CatalogueReadScope{Principal: ec.timmy}, nil,
		[]string{"visible-mixed"}, nil)
	assertFolderNames("timmy inside visible-mixed sees only clean file",
		storage.CatalogueReadScope{Principal: ec.timmy}, []byte("visible-mixed"),
		nil, []string{aMixClean})
	assertFolderNames("timmy direct browse into only-asset-restricted is empty",
		storage.CatalogueReadScope{Principal: ec.timmy}, []byte("only-asset-restricted"),
		nil, nil)
	assertFolderNames("timmy direct browse into only-trashed-asset is empty",
		storage.CatalogueReadScope{Principal: ec.timmy}, []byte("only-trashed-asset"),
		nil, nil)

	assertFolderNames("reader root omits all restricted and trashed folders",
		storage.CatalogueReadScope{Principal: ec.reader}, nil,
		[]string{"only-unallowed-vol-in-clean", "user-labeled-folder", "visible-mixed"}, nil)
	assertFolderNames("reader inside visible-mixed sees only clean file",
		storage.CatalogueReadScope{Principal: ec.reader}, []byte("visible-mixed"),
		nil, []string{aMixClean})

	assertFolderNames("admin normal root omits all trashed folders",
		storage.CatalogueReadScope{Principal: ec.admin}, nil,
		[]string{
			"only-asset-restricted",
			"only-secondary-series-restricted",
			"only-series-restricted",
			"only-unallowed-vol-in-clean",
			"only-vol-restricted",
			"user-labeled-folder",
			"visible-mixed",
		}, nil)
	assertFolderNames("adminPAT IncludeTrashed=true still omits all trashed folders",
		storage.CatalogueReadScope{Principal: ec.adminPAT, IncludeTrashed: true}, nil,
		[]string{
			"only-asset-restricted",
			"only-secondary-series-restricted",
			"only-series-restricted",
			"only-unallowed-vol-in-clean",
			"only-vol-restricted",
			"user-labeled-folder",
			"visible-mixed",
		}, nil)
	assertFolderNames("admin IncludeTrashed=true sees all folders",
		storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, nil,
		[]string{
			"only-asset-restricted",
			"only-secondary-series-restricted",
			"only-series-restricted",
			"only-trashed-asset",
			"only-trashed-series",
			"only-trashed-vol",
			"only-unallowed-vol-in-clean",
			"only-vol-restricted",
			"user-labeled-folder",
			"visible-mixed",
		}, nil)
	assertFolderNames("admin IncludeTrashed=true inside visible-mixed sees all 3 files",
		storage.CatalogueReadScope{Principal: ec.admin, IncludeTrashed: true}, []byte("visible-mixed"),
		nil, []string{aMixClean, aMixNSFW, aMixTrash})
}

func TestCatalogueRepository_MissingAndRetiredAssetsExcludedFromAvailableReads(t *testing.T) {
	ctx := context.Background()
	cat := setupSeededCatalogue(t)
	repo := postgres.NewCatalogueRepository(cat.tdb.Pool)
	admin := domain.NewPrincipal(*cat.adminUser, []domain.Role{cat.adminRole}, domain.CredentialKindPassword, "c-admin", nil)
	reader := domain.NewPrincipal(*cat.readerUser, []domain.Role{cat.readerRole}, domain.CredentialKindPassword, "c-reader", nil)
	adminScope := storage.CatalogueReadScope{Principal: admin, IncludeTrashed: true}
	readerScope := storage.CatalogueReadScope{Principal: reader}

	if _, err := cat.tdb.Exec(ctx, `UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, cat.aStandaloneClean, cat.vStandaloneKids); err != nil {
		t.Fatalf("set preferred_asset_id: %v", err)
	}

	missingAt := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	retiredAt := missingAt.Add(8 * 24 * time.Hour)

	for _, phase := range []struct {
		name      string
		retiredAt *time.Time
	}{
		{name: "missing within grace", retiredAt: nil},
		{name: "retired after grace", retiredAt: &retiredAt},
	} {
		t.Run(phase.name, func(t *testing.T) {
			if _, err := cat.tdb.Exec(ctx,
				`UPDATE media_assets SET missing_since = $1, retired_at = $2 WHERE id = $3`,
				missingAt, phase.retiredAt, cat.aStandaloneClean,
			); err != nil {
				t.Fatalf("update aStandaloneClean missing/retired: %v", err)
			}
			// Also mark aStandaloneNSFW missing so vStandaloneKids has zero available assets.
			if _, err := cat.tdb.Exec(ctx,
				`UPDATE media_assets SET missing_since = $1, retired_at = $2 WHERE id = $3`,
				missingAt, phase.retiredAt, cat.aStandaloneNSFW,
			); err != nil {
				t.Fatalf("update aStandaloneNSFW missing/retired: %v", err)
			}

			for _, sc := range []storage.CatalogueReadScope{adminScope, readerScope} {
				if _, err := repo.GetAssetByID(ctx, sc, cat.aStandaloneClean); !errors.Is(err, storage.ErrNotFound) {
					t.Fatalf("GetAssetByID(missing/retired) = %v, want ErrNotFound", err)
				}
				if _, err := repo.GetAuthorizedAssetFile(ctx, sc, cat.aStandaloneClean); !errors.Is(err, storage.ErrNotFound) {
					t.Fatalf("GetAuthorizedAssetFile(missing/retired) = %v, want ErrNotFound", err)
				}
				if _, err := repo.SelectPreferredAssetFileForVolume(ctx, sc, cat.vStandaloneKids); !errors.Is(err, storage.ErrNotFound) {
					t.Fatalf("SelectPreferredAssetFileForVolume(all missing/retired) = %v, want ErrNotFound", err)
				}
				if _, err := repo.ListAuthorizedVolumeAssetFiles(ctx, sc, cat.vStandaloneKids); !errors.Is(err, storage.ErrNotFound) {
					t.Fatalf("ListAuthorizedVolumeAssetFiles(all missing/retired) = %v, want ErrNotFound", err)
				}
				vol, err := repo.GetVolumeByID(ctx, sc, cat.vStandaloneKids)
				if err != nil {
					t.Fatalf("GetVolumeByID(missing assets): %v", err)
				}
				if !vol.IsMissing() || len(vol.Assets) != 0 || vol.PreferredAssetID != nil {
					t.Fatalf("expected retained missing volume with 0 assets and redacted preferred_asset_id, got %+v", vol)
				}
				vols, err := repo.ListVolumes(ctx, sc, storage.VolumeReadFilter{LibraryID: cat.libraryID})
				if err != nil {
					t.Fatalf("ListVolumes: %v", err)
				}
				var found bool
				for _, v := range vols {
					if v.ID == cat.vStandaloneKids {
						found = true
						if !v.IsMissing() || len(v.Assets) != 0 || v.PreferredAssetID != nil {
							t.Fatalf("ListVolumes volume unexpected state: %+v", v)
						}
					}
				}
				if !found {
					t.Fatalf("retained volume %s missing from ListVolumes", cat.vStandaloneKids)
				}
			}

			// Reading progress on the retained volume remains intact.
			if rp, err := repo.GetReadingProgress(ctx, readerScope, cat.vStandaloneKids); err != nil || rp.VolumeID != cat.vStandaloneKids {
				t.Fatalf("GetReadingProgress after asset missing/retired = (%+v, %v)", rp, err)
			}
		})
	}
}

func TestCatalogueRepository_SeriesCoverKeysetContinuationWithNullsAndDeletes(t *testing.T) {
	ctx := context.Background()
	cat := setupSeededCatalogue(t)
	tx := postgres.NewTransactor(cat.tdb.Pool)
	repo := postgres.NewCatalogueRepository(cat.tdb.Pool)
	reader := domain.NewPrincipal(*cat.readerUser, []domain.Role{cat.readerRole}, domain.CredentialKindPassword, "c-reader", nil)
	scope := storage.CatalogueReadScope{Principal: reader}

	now := time.Now().UTC().Truncate(time.Microsecond)
	pos1 := 1.0
	num2 := 2.0
	num10 := 10.0

	// Exercise all four NULL/non-NULL FIRST cursor branches plus tie-breaking on v.id:
	//   1) v-cur-1: pos=1,   num=10
	//   2) v-cur-2: pos=1,   num=NULL
	//   3) v-cur-3: pos=NULL, num=2
	//   4) v-cur-4: pos=NULL, num=NULL (tie A)
	//   5) v-cur-5: pos=NULL, num=NULL (tie B)
	type seedSpec struct {
		volID string
		pos   *float64
		num   *float64
	}
	specs := []seedSpec{
		{volID: "v-cur-5", pos: nil, num: nil},
		{volID: "v-cur-2", pos: &pos1, num: nil},
		{volID: "v-cur-4", pos: nil, num: nil},
		{volID: "v-cur-1", pos: &pos1, num: &num10},
		{volID: "v-cur-3", pos: nil, num: &num2},
	}

	if err := tx.WithTx(ctx, func(st storage.Tx) error {
		ser := domain.Series{
			ID: "ser-keyset", LibraryID: cat.libraryID, Title: "Keyset", TitleSort: "keyset",
			Status: domain.SeriesStatusOngoing, Genres: []string{}, Tags: []string{}, CreatedAt: now, UpdatedAt: now,
		}
		if err := st.CatalogueWrites().CreateSeries(ctx, &ser); err != nil {
			return err
		}
		for _, sp := range specs {
			v := domain.Volume{
				ID: sp.volID, LibraryID: cat.libraryID, Kind: domain.VolumeKindVolume,
				Number: sp.num, PageCount: 1, CreatedAt: now, UpdatedAt: now,
			}
			if err := st.CatalogueWrites().CreateVolume(ctx, &v); err != nil {
				return err
			}
			if err := st.SeriesMemberships().SetVolumeMemberships(ctx, sp.volID, []domain.SeriesMembership{{
				VolumeID: sp.volID, SeriesID: ser.ID, IsPrimary: true, Kind: domain.MembershipKindSeries,
				Position: sp.pos, Source: domain.MembershipSourceManual,
			}}); err != nil {
				return err
			}
			rel := sp.volID + ".cbz"
			a := domain.MediaAsset{
				ID: "a-" + sp.volID, VolumeID: sp.volID, LibraryRootID: cat.rootID,
				RelPathBytes: []byte(rel), RelPathDisplay: rel, RelPathMatch: rel,
				FileSize: 128, Format: domain.MediaFormatCBZ, PageCount: 1, CreatedAt: now, UpdatedAt: now,
			}
			if err := st.CatalogueWrites().CreateAsset(ctx, &a); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed keyset series: %v", err)
	}

	batch1, err := repo.ListSeriesCoverCandidates(ctx, scope, "ser-keyset", 2, nil)
	if err != nil {
		t.Fatalf("batch1: %v", err)
	}
	if len(batch1) != 2 || batch1[0].VolumeID != "v-cur-1" || batch1[1].VolumeID != "v-cur-2" {
		t.Fatalf("batch1 = %+v, want [v-cur-1, v-cur-2]", batch1)
	}

	// Simulate an earlier candidate disappearing between batch snapshots.
	if _, err := cat.tdb.Exec(ctx, `UPDATE media_assets SET missing_since = NOW() WHERE id = 'a-v-cur-1'`); err != nil {
		t.Fatalf("mark a-v-cur-1 missing: %v", err)
	}

	after := batch1[1].Cursor
	var remaining []string
	for range 5 {
		page, err := repo.ListSeriesCoverCandidates(ctx, scope, "ser-keyset", 1, &after)
		if err != nil {
			t.Fatalf("next page after %+v: %v", after, err)
		}
		if len(page) == 0 {
			break
		}
		remaining = append(remaining, page[0].VolumeID)
		after = page[0].Cursor
	}
	wantRemaining := []string{"v-cur-3", "v-cur-4", "v-cur-5"}
	if !slices.Equal(remaining, wantRemaining) {
		t.Fatalf("remaining after snapshot delete = %v, want %v", remaining, wantRemaining)
	}
}

func TestCatalogueRepository_AssetPreferenceAndPageCountAgreement(t *testing.T) {
	ctx := context.Background()
	cat := setupSeededCatalogue(t)
	tx := postgres.NewTransactor(cat.tdb.Pool)
	repo := postgres.NewCatalogueRepository(cat.tdb.Pool)

	mustSetUserPolicies(ctx, t, cat, cat.readerUser.ID, []domain.UserLabelPolicy{
		{UserID: cat.readerUser.ID, LabelID: cat.lblNSFW, Effect: domain.PolicyEffectRestrict},
	})
	reader := domain.NewPrincipal(*cat.readerUser, []domain.Role{cat.readerRole}, domain.CredentialKindPassword, "c-reader", nil)
	admin := domain.NewPrincipal(*cat.adminUser, []domain.Role{cat.adminRole}, domain.CredentialKindPassword, "c-admin", nil)
	readerScope := storage.CatalogueReadScope{Principal: reader}
	adminScope := storage.CatalogueReadScope{Principal: admin}

	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	const (
		serID    = "ser-pref-agree"
		volID    = "vol-pref-agree"
		oldAsset = "a-pref-old"
		newAsset = "a-pref-new"
	)

	if err := tx.WithTx(ctx, func(st storage.Tx) error {
		ser := domain.Series{
			ID: serID, LibraryID: cat.libraryID, Title: "Pref Agree", TitleSort: "pref agree",
			Status: domain.SeriesStatusOngoing, Genres: []string{}, Tags: []string{}, CreatedAt: t0, UpdatedAt: t0,
		}
		if err := st.CatalogueWrites().CreateSeries(ctx, &ser); err != nil {
			return err
		}
		vol := domain.Volume{
			ID: volID, LibraryID: cat.libraryID, Kind: domain.VolumeKindVolume,
			PageCount: 18, CreatedAt: t0, UpdatedAt: t0,
		}
		if err := st.CatalogueWrites().CreateVolume(ctx, &vol); err != nil {
			return err
		}
		if err := st.SeriesMemberships().SetVolumeMemberships(ctx, volID, []domain.SeriesMembership{{
			VolumeID: volID, SeriesID: serID, IsPrimary: true, Kind: domain.MembershipKindSeries,
			Source: domain.MembershipSourceManual,
		}}); err != nil {
			return err
		}
		for _, a := range []domain.MediaAsset{
			{
				ID: oldAsset, VolumeID: volID, LibraryRootID: cat.rootID,
				RelPathBytes: []byte("pref-old.cbz"), RelPathDisplay: "pref-old.cbz", RelPathMatch: "pref-old.cbz",
				FileSize: 128, Format: domain.MediaFormatCBZ, PageCount: 18, CreatedAt: t0, UpdatedAt: t0,
			},
			{
				ID: newAsset, VolumeID: volID, LibraryRootID: cat.rootID,
				RelPathBytes: []byte("pref-new.cbz"), RelPathDisplay: "pref-new.cbz", RelPathMatch: "pref-new.cbz",
				FileSize: 256, Format: domain.MediaFormatCBZ, PageCount: 42, CreatedAt: t1, UpdatedAt: t1,
			},
		} {
			asset := a
			if err := st.CatalogueWrites().CreateAsset(ctx, &asset); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed preference agreement volume: %v", err)
	}

	if _, err := cat.tdb.Exec(ctx, `
		INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed)
		VALUES ($1, $2, jsonb_build_object('type', 'page', 'page', 3, 'page_count', 42, 'asset_id', $3::text), 0.1, 'REST', FALSE)`,
		cat.readerUser.ID, volID, newAsset,
	); err != nil {
		t.Fatalf("seed reading_progress on newer variant: %v", err)
	}

	assertAgreement := func(t *testing.T, label string, scope storage.CatalogueReadScope, wantAssetID string, wantPageCount int, wantRanked []string, wantLocatorID string) {
		t.Helper()

		gotVol, err := repo.GetVolumeByID(ctx, scope, volID)
		if err != nil {
			t.Fatalf("%s GetVolumeByID: %v", label, err)
		}
		if gotVol.LocatorAssetID != wantLocatorID {
			t.Fatalf("%s GetVolumeByID LocatorAssetID = %q, want %q", label, gotVol.LocatorAssetID, wantLocatorID)
		}
		if gotVol.PageCount != wantPageCount {
			t.Fatalf("%s GetVolumeByID domain PageCount = %d, want %d", label, gotVol.PageCount, wantPageCount)
		}
		if dto := app.VolumeFromDomain(*gotVol); dto.PageCount != wantPageCount {
			t.Fatalf("%s GetVolumeByID VolumeFromDomain PageCount = %d, want %d", label, dto.PageCount, wantPageCount)
		}

		paged, err := repo.ListVolumesPaged(ctx, scope, storage.VolumeReadFilter{SeriesID: serID})
		if err != nil {
			t.Fatalf("%s ListVolumesPaged: %v", label, err)
		}
		if len(paged.Items) != 1 || paged.Items[0].ID != volID {
			t.Fatalf("%s ListVolumesPaged items = %+v, want [%s]", label, paged.Items, volID)
		}
		if paged.Items[0].LocatorAssetID != wantLocatorID {
			t.Fatalf("%s ListVolumesPaged LocatorAssetID = %q, want %q", label, paged.Items[0].LocatorAssetID, wantLocatorID)
		}
		if paged.Items[0].PageCount != wantPageCount {
			t.Fatalf("%s ListVolumesPaged domain PageCount = %d, want %d", label, paged.Items[0].PageCount, wantPageCount)
		}
		if dto := app.VolumeFromDomain(paged.Items[0]); dto.PageCount != wantPageCount {
			t.Fatalf("%s ListVolumesPaged VolumeFromDomain PageCount = %d, want %d", label, dto.PageCount, wantPageCount)
		}

		listed, err := repo.ListVolumes(ctx, scope, storage.VolumeReadFilter{SeriesID: serID})
		if err != nil {
			t.Fatalf("%s ListVolumes: %v", label, err)
		}
		if len(listed) != 1 || listed[0].PageCount != wantPageCount || app.VolumeFromDomain(listed[0]).PageCount != wantPageCount {
			t.Fatalf("%s ListVolumes unexpected page counts: %+v", label, listed)
		}

		files, err := repo.ListAuthorizedVolumeAssetFiles(ctx, scope, volID)
		if err != nil {
			t.Fatalf("%s ListAuthorizedVolumeAssetFiles: %v", label, err)
		}
		gotRanked := make([]string, len(files))
		for i, f := range files {
			gotRanked[i] = f.AssetID
		}
		if !slices.Equal(gotRanked, wantRanked) {
			t.Fatalf("%s ListAuthorizedVolumeAssetFiles = %v, want %v", label, gotRanked, wantRanked)
		}

		pref, err := repo.SelectPreferredAssetFileForVolume(ctx, scope, volID)
		if err != nil {
			t.Fatalf("%s SelectPreferredAssetFileForVolume: %v", label, err)
		}
		if pref.AssetID != wantAssetID || pref.PageCount != wantPageCount {
			t.Fatalf("%s SelectPreferredAssetFileForVolume = (%s, %d), want (%s, %d)",
				label, pref.AssetID, pref.PageCount, wantAssetID, wantPageCount)
		}
	}

	// 1. Both variants permitted, locator on newer variant: everything agrees on newAsset (42 pages).
	assertAgreement(t, "locator on newer permitted variant", readerScope, newAsset, 42, []string{newAsset, oldAsset}, newAsset)

	// 2. Restrict the locator asset for reader: falls back to oldest permitted variant (oldAsset, 18 pages),
	//    while admin (without RESTRICT nsfw, with own locator on newAsset) still selects newAsset.
	cat.mustAssignRawLabel(ctx, t, cat.lblNSFW, domain.ItemTypeAsset, newAsset)
	if _, err := cat.tdb.Exec(ctx, `
		INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed)
		VALUES ($1, $2, jsonb_build_object('type', 'page', 'page', 7, 'page_count', 42, 'asset_id', $3::text), 0.2, 'REST', FALSE)`,
		cat.adminUser.ID, volID, newAsset,
	); err != nil {
		t.Fatalf("seed admin reading_progress on newer variant: %v", err)
	}

	assertAgreement(t, "restricted locator asset falls back to oldest permitted", readerScope, oldAsset, 18, []string{oldAsset}, "")
	assertAgreement(t, "admin still resolves unrestricted locator asset", adminScope, newAsset, 42, []string{newAsset, oldAsset}, newAsset)

	// 3. Explicit preferred_asset_id overrides admin's locator on newAsset; if preferred_asset_id is restricted
	//    for reader while locator is permitted, reader falls back to locator (and here both are oldAsset/newAsset).
	if _, err := cat.tdb.Exec(ctx, `UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, oldAsset, volID); err != nil {
		t.Fatalf("set preferred_asset_id = oldAsset: %v", err)
	}
	assertAgreement(t, "explicit preferred_asset_id overrides locator for admin", adminScope, oldAsset, 18, []string{oldAsset, newAsset}, newAsset)

	// 4. Admin trash scope (IncludeTrashed=true) with a clean 18-page variant (oldAsset) and a trashed 42-page variant (newAsset):
	//    preserve both assets in the admin trash view while resolving page_count from the readable variant (18)
	//    both under a trashed manual preference and under the admin's own trashed locator.
	if _, err := cat.tdb.Exec(ctx, `DELETE FROM item_labels WHERE label_id = $1 AND item_type = 'ASSET' AND item_id = $2`, cat.lblNSFW, newAsset); err != nil {
		t.Fatalf("clear nsfw label on newAsset: %v", err)
	}
	cat.mustAssignRawLabel(ctx, t, cat.lblTrash, domain.ItemTypeAsset, newAsset)
	adminTrashScope := storage.CatalogueReadScope{Principal: admin, IncludeTrashed: true}

	assertTrashAgreement := func(label string, wantPrefID *string) {
		t.Helper()
		for _, tc := range []struct {
			name       string
			scope      storage.CatalogueReadScope
			wantAssets int
			wantPref   *string
			wantLocID  string
		}{
			{
				name:       "admin trash scope",
				scope:      adminTrashScope,
				wantAssets: 2,
				wantPref:   wantPrefID,
				wantLocID:  newAsset,
			},
			{
				name:       "admin ordinary scope control",
				scope:      adminScope,
				wantAssets: 1,
				wantPref:   nil,
				wantLocID:  "",
			},
		} {
			gotVol, err := repo.GetVolumeByID(ctx, tc.scope, volID)
			if err != nil {
				t.Fatalf("%s (%s) GetVolumeByID: %v", label, tc.name, err)
			}
			if len(gotVol.Assets) != tc.wantAssets {
				t.Fatalf("%s (%s) GetVolumeByID len(Assets) = %d, want %d", label, tc.name, len(gotVol.Assets), tc.wantAssets)
			}
			if (gotVol.PreferredAssetID == nil) != (tc.wantPref == nil) ||
				(gotVol.PreferredAssetID != nil && *gotVol.PreferredAssetID != *tc.wantPref) {
				t.Fatalf("%s (%s) GetVolumeByID PreferredAssetID = %v, want %v", label, tc.name, gotVol.PreferredAssetID, tc.wantPref)
			}
			if gotVol.LocatorAssetID != tc.wantLocID {
				t.Fatalf("%s (%s) GetVolumeByID LocatorAssetID = %q, want %q", label, tc.name, gotVol.LocatorAssetID, tc.wantLocID)
			}
			if gotVol.PageCount != 18 || app.VolumeFromDomain(*gotVol).PageCount != 18 {
				t.Fatalf("%s (%s) GetVolumeByID page counts = (domain=%d, dto=%d), want (18, 18)",
					label, tc.name, gotVol.PageCount, app.VolumeFromDomain(*gotVol).PageCount)
			}

			paged, err := repo.ListVolumesPaged(ctx, tc.scope, storage.VolumeReadFilter{SeriesID: serID})
			if err != nil {
				t.Fatalf("%s (%s) ListVolumesPaged: %v", label, tc.name, err)
			}
			if len(paged.Items) != 1 || len(paged.Items[0].Assets) != tc.wantAssets ||
				paged.Items[0].PageCount != 18 || app.VolumeFromDomain(paged.Items[0]).PageCount != 18 {
				t.Fatalf("%s (%s) ListVolumesPaged = %+v, want 1 item with %d assets and page_count 18",
					label, tc.name, paged.Items, tc.wantAssets)
			}

			listed, err := repo.ListVolumes(ctx, tc.scope, storage.VolumeReadFilter{SeriesID: serID})
			if err != nil {
				t.Fatalf("%s (%s) ListVolumes: %v", label, tc.name, err)
			}
			if len(listed) != 1 || len(listed[0].Assets) != tc.wantAssets ||
				listed[0].PageCount != 18 || app.VolumeFromDomain(listed[0]).PageCount != 18 {
				t.Fatalf("%s (%s) ListVolumes = %+v, want 1 item with %d assets and page_count 18",
					label, tc.name, listed, tc.wantAssets)
			}

			files, err := repo.ListAuthorizedVolumeAssetFiles(ctx, tc.scope, volID)
			if err != nil {
				t.Fatalf("%s (%s) ListAuthorizedVolumeAssetFiles: %v", label, tc.name, err)
			}
			if len(files) != 1 || files[0].AssetID != oldAsset || files[0].PageCount != 18 {
				t.Fatalf("%s (%s) ListAuthorizedVolumeAssetFiles = %+v, want [%s (18)]", label, tc.name, files, oldAsset)
			}

			pref, err := repo.SelectPreferredAssetFileForVolume(ctx, tc.scope, volID)
			if err != nil {
				t.Fatalf("%s (%s) SelectPreferredAssetFileForVolume: %v", label, tc.name, err)
			}
			if pref.AssetID != oldAsset || pref.PageCount != 18 {
				t.Fatalf("%s (%s) SelectPreferredAssetFileForVolume = (%s, %d), want (%s, 18)",
					label, tc.name, pref.AssetID, pref.PageCount, oldAsset)
			}
		}
	}

	trashedPref := newAsset
	if _, err := cat.tdb.Exec(ctx, `UPDATE volumes SET preferred_asset_id = $1 WHERE id = $2`, trashedPref, volID); err != nil {
		t.Fatalf("set preferred_asset_id = trashed newAsset: %v", err)
	}
	assertTrashAgreement("trashed manual preference", &trashedPref)

	if _, err := cat.tdb.Exec(ctx, `UPDATE volumes SET preferred_asset_id = NULL WHERE id = $1`, volID); err != nil {
		t.Fatalf("clear preferred_asset_id: %v", err)
	}
	assertTrashAgreement("trashed admin locator", nil)
}

func TestCatalogueRepository_ListSeriesPagedIncludeStandalones(t *testing.T) {
	ctx := context.Background()
	cat := setupSeededCatalogue(t)
	repo := postgres.NewCatalogueRepository(cat.tdb.Pool)

	mustSetUserPolicies(ctx, t, cat, cat.readerUser.ID, []domain.UserLabelPolicy{
		{UserID: cat.readerUser.ID, LabelID: cat.lblNSFW, Effect: domain.PolicyEffectRestrict},
	})
	mustSetUserPolicies(ctx, t, cat, cat.restrictedUser.ID, []domain.UserLabelPolicy{
		{UserID: cat.restrictedUser.ID, LabelID: cat.lblKids, Effect: domain.PolicyEffectAllow},
		{UserID: cat.restrictedUser.ID, LabelID: cat.lblNSFW, Effect: domain.PolicyEffectRestrict},
	})
	mustSetUserPolicies(ctx, t, cat, cat.multiRoleUser.ID, nil)

	admin := domain.NewPrincipal(*cat.adminUser, []domain.Role{cat.adminRole}, domain.CredentialKindPassword, "c-admin", nil)
	reader := domain.NewPrincipal(*cat.readerUser, []domain.Role{cat.readerRole}, domain.CredentialKindPassword, "c-reader", nil)
	timmy := domain.NewPrincipal(*cat.restrictedUser, []domain.Role{cat.restrictedRole}, domain.CredentialKindPassword, "c-timmy", nil)
	multiRole := domain.NewPrincipal(*cat.multiRoleUser, []domain.Role{cat.readerRole, cat.restrictedRole}, domain.CredentialKindPassword, "c-multi", nil)

	now := time.Now().UTC().Truncate(time.Second)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := cat.tdb.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed SQL failed: %v\n%s", err, sql)
		}
	}

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-st-2', 'Lib2', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-st-2', 'lib-st-2', convert_to('/lib2', 'UTF8'), '/lib2', '/lib2', 'ONLINE')`)

	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-st-titled', $1, 'VOLUME', 1, 'Epsilon Solo', 40, $2, $3),
		('vol-st-file', $1, 'VOLUME', 1, NULL, 30, $4, $4),
		('vol-st-kids', $1, 'VOLUME', 1, 'Kids OneShot', 25, $5, $5),
		('vol-st-nsfw', $1, 'VOLUME', 1, 'NSFW OneShot', 25, $6, $6),
		('vol-st-trashed', $1, 'VOLUME', 1, 'Trashed OneShot', 25, $7, $7),
		('vol-st-missing', $1, 'VOLUME', 1, 'Missing OneShot', 0, $8, $8),
		('vol-st-ra-only', $1, 'VOLUME', 1, 'RestrictedAsset OneShot', 20, $9, $9),
		('vol-st-sec-only', $1, 'VOLUME', 1, 'SecondaryOnly Vol', 20, $10, $10),
		('vol-st-lib2', 'lib-st-2', 'VOLUME', 1, 'Alpha Lib2', 15, $11, $11)`,
		cat.libraryID,
		now.Add(1*time.Minute), now.Add(10*time.Minute),
		now.Add(2*time.Minute),
		now.Add(3*time.Minute),
		now.Add(4*time.Minute),
		now.Add(5*time.Minute),
		now.Add(6*time.Minute),
		now.Add(7*time.Minute),
		now.Add(8*time.Minute),
		now.Add(9*time.Minute),
	)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ($1, 'vol-st-sec-only', TRUE, 'VOLUME', 1, 'RESOLVER')`, cat.sClean)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-st-titled', 'vol-st-titled', $1, convert_to('epsilon.cbz', 'UTF8'), 'epsilon.cbz', 'epsilon.cbz', 1000, $2, 'CBZ', 40, $2, $2),
		('ast-st-file', 'vol-st-file', $1, convert_to('sub/Beta File.CBZ', 'UTF8'), 'sub/Beta File.CBZ', 'sub/beta file.cbz', 1000, $2, 'CBZ', 30, $2, $2),
		('ast-st-kids', 'vol-st-kids', $1, convert_to('kids_os.cbz', 'UTF8'), 'kids_os.cbz', 'kids_os.cbz', 1000, $2, 'CBZ', 25, $2, $2),
		('ast-st-nsfw', 'vol-st-nsfw', $1, convert_to('nsfw_os.cbz', 'UTF8'), 'nsfw_os.cbz', 'nsfw_os.cbz', 1000, $2, 'CBZ', 25, $2, $2),
		('ast-st-trashed', 'vol-st-trashed', $1, convert_to('trashed_os.cbz', 'UTF8'), 'trashed_os.cbz', 'trashed_os.cbz', 1000, $2, 'CBZ', 25, $2, $2),
		('ast-st-ra-only', 'vol-st-ra-only', $1, convert_to('ra_os.cbz', 'UTF8'), 'ra_os.cbz', 'ra_os.cbz', 1000, $2, 'CBZ', 20, $2, $2),
		('ast-st-sec-only', 'vol-st-sec-only', $1, convert_to('sec_only.cbz', 'UTF8'), 'sec_only.cbz', 'sec_only.cbz', 1000, $2, 'CBZ', 20, $2, $2),
		('ast-st-lib2', 'vol-st-lib2', 'root-st-2', convert_to('alpha_lib2.cbz', 'UTF8'), 'alpha_lib2.cbz', 'alpha_lib2.cbz', 1000, $2, 'CBZ', 15, $2, $2)`,
		cat.rootID, now,
	)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		($1, 'VOLUME', 'vol-st-kids'),
		($2, 'VOLUME', 'vol-st-nsfw'),
		($3, 'VOLUME', 'vol-st-trashed'),
		($2, 'ASSET', 'ast-st-ra-only')`,
		cat.lblKids, cat.lblNSFW, cat.lblTrash,
	)
	// Per-user progress: reader completed vol-st-titled; admin is in-progress on vol-st-titled.
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed, updated_at) VALUES
		($1, 'vol-st-titled', '{"type":"page","page":39,"page_count":40}'::jsonb, 1.0, 'KOMGA', TRUE, $3),
		($2, 'vol-st-titled', '{"type":"page","page":10,"page_count":40}'::jsonb, 0.25, 'KOMGA', FALSE, $3)`,
		cat.readerUser.ID, cat.adminUser.ID, now,
	)

	// 1. Native mode (IncludeStandalones: false) still excludes standalones.
	nativePage, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: reader}, storage.SeriesReadFilter{
		LibraryID: cat.libraryID,
		Limit:     50,
	})
	if err != nil {
		t.Fatalf("native ListSeriesPaged: %v", err)
	}
	for _, s := range nativePage.Items {
		if s.Oneshot || s.ID == "vol-st-titled" || s.ID == "vol-st-file" {
			t.Fatalf("native ListSeriesPaged leaked standalone: %+v", s)
		}
	}

	// 2. Reader with IncludeStandalones: true sees regular series + permitted available standalones,
	// excluding nsfw, trashed, missing, restricted-asset-only, and secondary-only volumes.
	unionPage, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: reader}, storage.SeriesReadFilter{
		IncludeStandalones: true,
		Sort:               []storage.SortField{{Field: "title_sort", Desc: false}},
		Limit:              50,
	})
	if err != nil {
		t.Fatalf("union ListSeriesPaged(reader): %v", err)
	}
	var gotIDs []string
	var titledItem, fileItem *domain.Series
	for i := range unionPage.Items {
		s := &unionPage.Items[i]
		gotIDs = append(gotIDs, s.ID)
		switch s.ID {
		case "vol-st-titled":
			titledItem = s
		case "vol-st-file":
			fileItem = s
		}
	}
	if unionPage.TotalCount != int64(len(gotIDs)) {
		t.Fatalf("TotalCount=%d != len(Items)=%d (ids=%v)", unionPage.TotalCount, len(gotIDs), gotIDs)
	}
	for _, forbidden := range []string{"vol-st-nsfw", "vol-st-trashed", "vol-st-missing", "vol-st-ra-only", "vol-st-sec-only", cat.sNSFW, cat.sTrashed} {
		if slices.Contains(gotIDs, forbidden) {
			t.Fatalf("reader union list leaked %q (got=%v)", forbidden, gotIDs)
		}
	}
	if titledItem == nil || !titledItem.Oneshot || !titledItem.OneshotRead || titledItem.OneshotInProgress {
		t.Fatalf("unexpected reader vol-st-titled projection: %+v", titledItem)
	}
	if fileItem == nil || !fileItem.Oneshot || fileItem.Title != "Beta File" || fileItem.TitleSort != "beta file" {
		t.Fatalf("unexpected filename fallback projection: %+v", fileItem)
	}
	// Verify case-insensitive ordering: vol-st-lib2 ("Alpha Lib2") precedes vol-st-file ("Beta File") precedes vol-st-titled ("Epsilon Solo")!
	idxLib2 := slices.Index(gotIDs, "vol-st-lib2")
	idxFile := slices.Index(gotIDs, "vol-st-file")
	idxTitled := slices.Index(gotIDs, "vol-st-titled")
	if idxLib2 < 0 || idxFile < 0 || idxTitled < 0 || idxLib2 >= idxFile || idxFile >= idxTitled {
		t.Fatalf("expected alpha_lib2 < beta file < epsilon solo, got ids=%v", gotIDs)
	}

	// 3. Cross-page boundary slicing preserves exact TotalCount and deterministic non-overlapping items.
	var pagedIDs []string
	for offset := 0; offset < int(unionPage.TotalCount); offset += 2 {
		p, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: reader}, storage.SeriesReadFilter{
			IncludeStandalones: true,
			Sort:               []storage.SortField{{Field: "title_sort", Desc: false}},
			Limit:              2,
			Offset:             offset,
		})
		if err != nil {
			t.Fatalf("paged union offset=%d: %v", offset, err)
		}
		if p.TotalCount != unionPage.TotalCount {
			t.Fatalf("offset=%d TotalCount=%d, want %d", offset, p.TotalCount, unionPage.TotalCount)
		}
		for _, item := range p.Items {
			pagedIDs = append(pagedIDs, item.ID)
		}
	}
	if !slices.Equal(pagedIDs, gotIDs) {
		t.Fatalf("paged union IDs %v != full list %v", pagedIDs, gotIDs)
	}

	// 4. Library filter and filename search work across regular series and standalones.
	lib2Page, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: reader}, storage.SeriesReadFilter{
		LibraryID:          "lib-st-2",
		IncludeStandalones: true,
		Limit:              10,
	})
	if err != nil || lib2Page.TotalCount != 1 || len(lib2Page.Items) != 1 || lib2Page.Items[0].ID != "vol-st-lib2" {
		t.Fatalf("lib-st-2 filter = (%+v, %v), want [vol-st-lib2]", lib2Page, err)
	}
	searchPage, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: reader}, storage.SeriesReadFilter{
		Search:             "Beta File",
		IncludeStandalones: true,
		Limit:              10,
	})
	if err != nil || searchPage.TotalCount != 1 || len(searchPage.Items) != 1 || searchPage.Items[0].ID != "vol-st-file" {
		t.Fatalf("search Beta File = (%+v, %v), want [vol-st-file]", searchPage, err)
	}

	// 5. Admin sees in-progress state independently on vol-st-titled (and still never sees missing standalone).
	adminPage, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: admin}, storage.SeriesReadFilter{
		IDs:                []string{"vol-st-titled", "vol-st-missing"},
		IncludeStandalones: true,
		Limit:              10,
	})
	if err != nil || adminPage.TotalCount != 1 || len(adminPage.Items) != 1 {
		t.Fatalf("admin standalone state = (%+v, %v), want 1 item", adminPage, err)
	}
	if !adminPage.Items[0].Oneshot || adminPage.Items[0].OneshotRead || !adminPage.Items[0].OneshotInProgress {
		t.Fatalf("expected admin in-progress standalone, got %+v", adminPage.Items[0])
	}

	// 6. ALLOW policy (timmy) returns only kids-labeled regular series + kids-labeled standalone (and seeded standalone if allowed).
	timmyPage, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: timmy}, storage.SeriesReadFilter{
		IncludeStandalones: true,
		Sort:               []storage.SortField{{Field: "title_sort", Desc: false}},
		Limit:              50,
	})
	if err != nil {
		t.Fatalf("timmy union ListSeriesPaged: %v", err)
	}
	timmyIDs := make([]string, len(timmyPage.Items))
	for i, s := range timmyPage.Items {
		timmyIDs[i] = s.ID
	}
	if !slices.Contains(timmyIDs, cat.sKids) || !slices.Contains(timmyIDs, "vol-st-kids") {
		t.Fatalf("timmy missing kids series/standalone: %v", timmyIDs)
	}
	for _, forbidden := range []string{"vol-st-titled", "vol-st-file", "vol-st-nsfw", "vol-st-trashed", "vol-st-lib2", cat.sClean, cat.sNSFW} {
		if slices.Contains(timmyIDs, forbidden) {
			t.Fatalf("timmy leaked %q: %v", forbidden, timmyIDs)
		}
	}

	// 7. Fail-closed restricted role with zero ALLOW policies sees nothing.
	multiPage, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: multiRole, IncludeTrashed: true}, storage.SeriesReadFilter{
		IncludeStandalones: true,
		Limit:              50,
	})
	if err != nil || multiPage.TotalCount != 0 || len(multiPage.Items) != 0 {
		t.Fatalf("multiRole union list = (%+v, %v), want empty", multiPage, err)
	}

	// 8. Served-asset parity: manual preferred_asset_id lacking pages/digest loses to usable variant
	//    on the opposite side of a page boundary; mixed-case .CbZ suffix, legal POSIX backslash,
	//    numbered fallback, and leading-tab sort-key trimming match Go mapping.
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-st-served', $1, 'VOLUME', 1, NULL, 20, $2, $2),
		('vol-st-mixed', $1, 'VOLUME', 1, NULL, 12, $3, $3),
		('vol-st-bs', $1, 'VOLUME', 2, NULL, 16, $4, $4),
		('vol-st-fb', $1, 'VOLUME', 2, NULL, 11, $5, $5),
		('vol-st-tab', $1, 'VOLUME', 1, NULL, 13, $6, $6)`,
		cat.libraryID,
		now.Add(12*time.Minute),
		now.Add(13*time.Minute),
		now.Add(14*time.Minute),
		now.Add(15*time.Minute),
		now.Add(16*time.Minute),
	)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-st-pref', 'vol-st-served', $1, convert_to('AAA Preferred.cbz', 'UTF8'), 'AAA Preferred.cbz', 'aaa preferred.cbz', 500, $2, 'CBZ', 0, $2, $2),
		('ast-st-read', 'vol-st-served', $1, convert_to('Readable.cbz', 'UTF8'), 'Readable.cbz', 'readable.cbz', 1500, $3, 'CBZ', 20, $3, $3),
		('ast-st-mixed', 'vol-st-mixed', $1, convert_to('Mixed Case.CbZ', 'UTF8'), 'Mixed Case.CbZ', 'mixed case.cbz', 900, $2, 'CBZ', 12, $2, $2),
		('ast-st-bs', 'vol-st-bs', $1, convert_to('Shelf/Story\.CbZ', 'UTF8'), 'Shelf/Story\.CbZ', 'shelf/story\.cbz', 900, $2, 'CBZ', 16, $2, $2),
		('ast-st-fb', 'vol-st-fb', $1, convert_to('Shelf/.CbZ', 'UTF8'), 'Shelf/.CbZ', 'shelf/.cbz', 900, $2, 'CBZ', 11, $2, $2),
		('ast-st-tab', 'vol-st-tab', $1, convert_to(E'Shelf/\tZulu.CbZ', 'UTF8'), E'Shelf/\tZulu.CbZ', E'shelf/\tzulu.cbz', 900, $2, 'CBZ', 13, $2, $2)`,
		cat.rootID, now, now.Add(time.Minute),
	)
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-st-pref' WHERE id = 'vol-st-served'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, recorded_at) VALUES
		('ast-st-read', 'XXH3_64_PARTIAL', 'aaaa1111bbbb2222', TRUE, $1),
		('ast-st-mixed', 'XXH3_64_PARTIAL', 'cccc3333dddd4444', TRUE, $1),
		('ast-st-bs', 'XXH3_64_PARTIAL', 'eeee5555ffff6666', TRUE, $1),
		('ast-st-fb', 'XXH3_64_PARTIAL', '1111222233334444', TRUE, $1),
		('ast-st-tab', 'XXH3_64_PARTIAL', '5555666677778888', TRUE, $1)`, now,
	)

	// Cross-page order (size=2) places Book 2 on page 0, Mixed Case & Readable on middle page, Story\ & \tZulu on last page.
	parityIDs := []string{"vol-st-served", "vol-st-mixed", "vol-st-bs", "vol-st-fb", "vol-st-tab"}
	var gotParityOrder []string
	parityPageByID := map[string]int{}
	for pageIdx, offset := 0, 0; offset < len(parityIDs); pageIdx, offset = pageIdx+1, offset+2 {
		p, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: reader}, storage.SeriesReadFilter{
			IDs:                parityIDs,
			IncludeStandalones: true,
			Sort:               []storage.SortField{{Field: "title_sort", Desc: false}},
			Limit:              2,
			Offset:             offset,
		})
		if err != nil {
			t.Fatalf("parity paged offset=%d: %v", offset, err)
		}
		if p.TotalCount != int64(len(parityIDs)) {
			t.Fatalf("parity TotalCount=%d, want %d", p.TotalCount, len(parityIDs))
		}
		for _, item := range p.Items {
			gotParityOrder = append(gotParityOrder, item.ID)
			parityPageByID[item.ID] = pageIdx
		}
	}
	wantParityOrder := []string{"vol-st-fb", "vol-st-mixed", "vol-st-served", "vol-st-bs", "vol-st-tab"}
	if !slices.Equal(gotParityOrder, wantParityOrder) {
		t.Fatalf("parity cross-page order = %v, want %v", gotParityOrder, wantParityOrder)
	}
	if parityPageByID["vol-st-served"] == 0 || parityPageByID["vol-st-tab"] != 2 {
		t.Fatalf("unexpected page positions: %v (served must not be page 0; tab must be page 2)", parityPageByID)
	}

	for _, tc := range []struct {
		query     string
		wantID    string
		wantTitle string
		wantSort  string
	}{
		{query: "AAA Preferred"},
		{query: "Readable", wantID: "vol-st-served", wantTitle: "Readable", wantSort: "readable"},
		{query: "Mixed Case", wantID: "vol-st-mixed", wantTitle: "Mixed Case", wantSort: "mixed case"},
		{query: "Mixed Case.CbZ"},
		{query: `Story\`, wantID: "vol-st-bs", wantTitle: `Story\`, wantSort: `story\`},
		{query: "Book 2", wantID: "vol-st-fb", wantTitle: "Book 2", wantSort: "book 2"},
		{query: "Zulu", wantID: "vol-st-tab", wantTitle: "\tZulu", wantSort: "zulu"},
	} {
		p, err := repo.ListSeriesPaged(ctx, storage.CatalogueReadScope{Principal: reader}, storage.SeriesReadFilter{
			Search:             tc.query,
			IncludeStandalones: true,
			Limit:              10,
		})
		if err != nil {
			t.Fatalf("search %q error: %v", tc.query, err)
		}
		if tc.wantID == "" {
			if p.TotalCount != 0 {
				t.Fatalf("search %q must return 0, got (%+v, %v)", tc.query, p, err)
			}
			continue
		}
		if p.TotalCount != 1 || p.Items[0].ID != tc.wantID || p.Items[0].Title != tc.wantTitle || p.Items[0].TitleSort != tc.wantSort {
			t.Fatalf("search %q = %+v, want [%s %q sort=%q]", tc.query, p.Items, tc.wantID, tc.wantTitle, tc.wantSort)
		}
	}
}

func TestCatalogueRepository_AssetDiagnosticsAuthorization(t *testing.T) {
	t.Parallel()
	db, transactor := setupCatalogueWriteTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	now := time.Now().UTC().Truncate(time.Microsecond)
	readerRole := domain.BuiltInRoles()[1]
	adminUser := domain.User{ID: "u-diag-admin", Username: "diag-admin"}
	readerUser := domain.User{ID: "u-diag-reader", Username: "diag-reader"}

	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		for _, u := range []domain.User{adminUser, readerUser} {
			usr := u
			if err := tx.Users().CreateUser(ctx, &usr); err != nil {
				return err
			}
		}
		lib, root := seedTestLibraryAndRoot(ctx, t, tx, "Diag Read", []byte("/srv/diag-read"))
		cw := tx.CatalogueWrites()
		prefID := "ast-diag-restricted"
		vol := domain.Volume{
			ID:               "vol-diag-auth",
			LibraryID:        lib.ID,
			Kind:             domain.VolumeKindVolume,
			PreferredAssetID: &prefID,
			CreatedAt:        now,
			UpdatedAt:        now,
		}
		volOnlyRestricted := domain.Volume{
			ID:        "vol-diag-hidden-only",
			LibraryID: lib.ID,
			Kind:      domain.VolumeKindVolume,
			CreatedAt: now.Add(time.Second),
			UpdatedAt: now.Add(time.Second),
		}
		if err := cw.CreateVolume(ctx, &vol); err != nil {
			return err
		}
		if err := cw.CreateVolume(ctx, &volOnlyRestricted); err != nil {
			return err
		}
		for _, a := range []struct {
			id      string
			volID   string
			rel     string
			format  domain.MediaFormat
			pages   int
			diag    domain.AssetDiagnostics
			created time.Time
		}{
			{
				id:      "ast-diag-cbz",
				volID:   vol.ID,
				rel:     "ordinary.cbz",
				format:  domain.MediaFormatCBZ,
				pages:   12,
				created: now,
			},
			{
				id:      "ast-diag-restricted",
				volID:   vol.ID,
				rel:     "restricted-solid.cb7",
				format:  domain.MediaFormatCB7,
				pages:   24,
				diag:    domain.AssetDiagnostics{SolidArchive: true, ImageCodecs: []string{"jxl", "avif"}},
				created: now.Add(time.Second),
			},
			{
				id:      "ast-diag-only-restricted",
				volID:   volOnlyRestricted.ID,
				rel:     "only-restricted.cbr",
				format:  domain.MediaFormatCBR,
				pages:   8,
				diag:    domain.AssetDiagnostics{SolidArchive: true, ImageCodecs: []string{"avif"}},
				created: now,
			},
		} {
			ident := mustRelPath(t, []byte(a.rel))
			asset := domain.MediaAsset{
				ID:             a.id,
				VolumeID:       a.volID,
				LibraryRootID:  root.ID,
				RelPathBytes:   ident.Bytes,
				RelPathDisplay: ident.Display,
				RelPathMatch:   ident.Match,
				FileSize:       100,
				Format:         a.format,
				PageCount:      a.pages,
				Diagnostics:    a.diag,
				CreatedAt:      a.created,
				UpdatedAt:      a.created,
			}
			if err := cw.CreateAsset(ctx, &asset); err != nil {
				return err
			}
		}

		labels := tx.Labels()
		if err := labels.EnsureBuiltInServerLabels(ctx); err != nil {
			return err
		}
		nsfw := domain.Label{ID: "lbl-diag-nsfw", Name: "DiagNSFW", Scope: domain.LabelScopeServer}
		if err := labels.CreateLabel(ctx, &nsfw); err != nil {
			return err
		}
		if err := labels.SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{
			UserID:  readerUser.ID,
			LabelID: nsfw.ID,
			Effect:  domain.PolicyEffectRestrict,
		}); err != nil {
			return err
		}
		for _, id := range []string{"ast-diag-restricted", "ast-diag-only-restricted"} {
			il := domain.ItemLabel{LabelID: nsfw.ID, ItemType: domain.ItemTypeAsset, ItemID: id}
			if err := labels.AssignItemLabel(ctx, &il); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed auth diagnostics: %v", err)
	}

	repo := postgres.NewCatalogueRepository(db.Pool)
	adminPrincipal := domain.NewPrincipal(adminUser, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "c-admin", nil)
	readerPrincipal := domain.NewPrincipal(readerUser, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-reader", nil)

	// Admin sees the preferred solid JXL/AVIF variant diagnostics.
	adminVol, err := repo.GetVolumeByID(ctx, storage.CatalogueReadScope{Principal: adminPrincipal}, "vol-diag-auth")
	if err != nil {
		t.Fatalf("admin GetVolumeByID: %v", err)
	}
	adminDTO := app.VolumeFromDomain(*adminVol)
	if adminDTO.Diagnostics == nil || adminDTO.Diagnostics.AssetID != "ast-diag-restricted" ||
		!adminDTO.Diagnostics.SolidArchive || !slices.Equal(adminDTO.Diagnostics.ImageCodecs, []string{"jxl", "avif"}) {
		t.Fatalf("admin diagnostics = %+v, want ast-diag-restricted solid [jxl avif]", adminDTO.Diagnostics)
	}

	// Reader with restriction on preferred asset must see only ordinary CBZ diagnostics across detail and paged list.
	readerVol, err := repo.GetVolumeByID(ctx, storage.CatalogueReadScope{Principal: readerPrincipal}, "vol-diag-auth")
	if err != nil {
		t.Fatalf("reader GetVolumeByID: %v", err)
	}
	if readerVol.PreferredAssetID != nil {
		t.Fatalf("expected restricted PreferredAssetID cleared for reader, got %v", *readerVol.PreferredAssetID)
	}
	readerDTO := app.VolumeFromDomain(*readerVol)
	if readerDTO.Diagnostics == nil || readerDTO.Diagnostics.AssetID != "ast-diag-cbz" ||
		readerDTO.Diagnostics.SolidArchive || readerDTO.Diagnostics.ImageCodecs == nil || len(readerDTO.Diagnostics.ImageCodecs) != 0 {
		t.Fatalf("reader detail diagnostics = %#v, want ordinary ast-diag-cbz", readerDTO.Diagnostics)
	}

	list, err := repo.ListVolumesPaged(ctx, storage.CatalogueReadScope{Principal: readerPrincipal}, storage.VolumeReadFilter{Limit: 10})
	if err != nil {
		t.Fatalf("reader ListVolumesPaged: %v", err)
	}
	if len(list.Items) != 2 {
		t.Fatalf("reader ListVolumesPaged count = %d, want 2 (auth + empty-visible)", len(list.Items))
	}
	byID := make(map[string]domain.Volume, len(list.Items))
	for _, item := range list.Items {
		byID[item.ID] = item
	}
	listDTO := app.VolumeFromDomain(byID["vol-diag-auth"])
	if listDTO.Diagnostics == nil || listDTO.Diagnostics.AssetID != "ast-diag-cbz" || listDTO.Diagnostics.SolidArchive {
		t.Fatalf("reader list diagnostics = %+v, want ast-diag-cbz", listDTO.Diagnostics)
	}
	hiddenOnlyDTO := app.VolumeFromDomain(byID["vol-diag-hidden-only"])
	if hiddenOnlyDTO.Diagnostics != nil || hiddenOnlyDTO.AssetCount != 0 || !hiddenOnlyDTO.IsMissing {
		t.Fatalf("reader hidden-only diagnostics = %+v (assets=%d missing=%v), want nil/0/true",
			hiddenOnlyDTO.Diagnostics, hiddenOnlyDTO.AssetCount, hiddenOnlyDTO.IsMissing)
	}

	// Verify restricted locator asset is also never surfaced when preferred_asset_id is nil.
	if _, err := db.Exec(ctx, `UPDATE volumes SET preferred_asset_id = NULL WHERE id = 'vol-diag-auth'`); err != nil {
		t.Fatal(err)
	}
	page1 := 1
	pc24 := 24
	locRaw, err := json.Marshal(domain.Locator{Type: domain.LocatorTypePage, Page: &page1, PageCount: &pc24, AssetID: "ast-diag-restricted"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `
		INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed)
		VALUES ($1, 'vol-diag-auth', $2, 0.1, 'NATIVE', FALSE)`,
		readerUser.ID, locRaw,
	); err != nil {
		t.Fatal(err)
	}
	readerLocVol, err := repo.GetVolumeByID(ctx, storage.CatalogueReadScope{Principal: readerPrincipal}, "vol-diag-auth")
	if err != nil {
		t.Fatalf("reader locator GetVolumeByID: %v", err)
	}
	if readerLocVol.LocatorAssetID != "" {
		t.Fatalf("expected restricted LocatorAssetID cleared for reader, got %q", readerLocVol.LocatorAssetID)
	}
	readerLocDTO := app.VolumeFromDomain(*readerLocVol)
	if readerLocDTO.Diagnostics == nil || readerLocDTO.Diagnostics.AssetID != "ast-diag-cbz" || readerLocDTO.Diagnostics.SolidArchive {
		t.Fatalf("reader locator diagnostics = %+v, want ast-diag-cbz", readerLocDTO.Diagnostics)
	}

	locList, err := repo.ListVolumesPaged(ctx, storage.CatalogueReadScope{Principal: readerPrincipal}, storage.VolumeReadFilter{Limit: 10})
	if err != nil {
		t.Fatalf("reader locator ListVolumesPaged: %v", err)
	}
	if len(locList.Items) != 2 {
		t.Fatalf("reader locator ListVolumesPaged count = %d, want 2 (auth + empty-visible)", len(locList.Items))
	}
	locByID := make(map[string]domain.Volume, len(locList.Items))
	for _, item := range locList.Items {
		locByID[item.ID] = item
	}
	locAuthVol := locByID["vol-diag-auth"]
	if locAuthVol.LocatorAssetID != "" {
		t.Fatalf("expected restricted LocatorAssetID cleared in ListVolumesPaged, got %q", locAuthVol.LocatorAssetID)
	}
	locListDTO := app.VolumeFromDomain(locAuthVol)
	if locListDTO.Diagnostics == nil || locListDTO.Diagnostics.AssetID != "ast-diag-cbz" ||
		locListDTO.Diagnostics.SolidArchive || locListDTO.Diagnostics.ImageCodecs == nil || len(locListDTO.Diagnostics.ImageCodecs) != 0 {
		t.Fatalf("reader locator list diagnostics = %#v, want ordinary ast-diag-cbz", locListDTO.Diagnostics)
	}
	locHiddenDTO := app.VolumeFromDomain(locByID["vol-diag-hidden-only"])
	if locHiddenDTO.Diagnostics != nil || locHiddenDTO.AssetCount != 0 || !locHiddenDTO.IsMissing {
		t.Fatalf("reader locator hidden-only diagnostics = %+v (assets=%d missing=%v), want nil/0/true",
			locHiddenDTO.Diagnostics, locHiddenDTO.AssetCount, locHiddenDTO.IsMissing)
	}
}

func TestCatalogueRepository_FormatAwareServedAssetAgreement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := testdb.NewMigrated(t)
	userRepo := postgres.NewUserRepository(db.Pool)
	labelRepo := postgres.NewLabelRepository(db.Pool)
	repo := postgres.NewCatalogueRepository(db.Pool)
	catUser := createSeededTestUser(ctx, t, userRepo, "fmt-elig-reader")
	readerRole := domain.BuiltInRoles()[2] // Reader
	reader := domain.NewPrincipal(*catUser, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-fmt-elig", nil)
	scope := storage.CatalogueReadScope{Principal: reader}

	t0 := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	mustExec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, query, args...); err != nil {
			t.Fatalf("exec %q: %v", query, err)
		}
	}
	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at)
		VALUES ('lib-fe', 'Mixed', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, t0)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state)
		VALUES ('root-fe', 'lib-fe', convert_to('/mixed', 'UTF8'), '/mixed', '/mixed', 'ONLINE')`)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at)
		VALUES ('ser-fe', 'lib-fe', 'Mixed Series', 'mixed series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, t0)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at)
		VALUES ('ser-fe-sec', 'lib-fe', 'Secondary Series', 'secondary series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, t0)

	if err := labelRepo.CreateLabel(ctx, &domain.Label{ID: "lbl-fe-restr", Scope: domain.LabelScopeServer, Name: "fe-restrict"}); err != nil {
		t.Fatal(err)
	}
	if err := labelRepo.SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{UserID: catUser.ID, LabelID: "lbl-fe-restr", Effect: domain.PolicyEffectRestrict}); err != nil {
		t.Fatal(err)
	}

	insertVol := func(id string, pos float64, primarySeries string) {
		mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, created_at, updated_at)
			VALUES ($1, 'lib-fe', 'VOLUME', $2, $1, $3, $3)`, id, pos, t0)
		if primarySeries != "" {
			mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source)
				VALUES ($1, $2, TRUE, 'VOLUME', $3, 'RESOLVER')`, primarySeries, id, pos)
		}
	}
	insertAsset := func(id, volID, format string, pages int, digest string, created time.Time) {
		rel := id
		mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at)
			VALUES ($1, $2, 'root-fe', convert_to($3, 'UTF8'), $3, lower($3), 1024, $4, $5, $6, $4, $4)`,
			id, volID, rel, created, format, pages)
		if digest != "" {
			mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at)
				VALUES ($1, 'XXH3_64_PARTIAL', $2, TRUE, 'SCAN', $3)`, id, digest, created)
		}
	}

	// 1. EPUB-only zero-page volume with valid digest -> eligible & counted.
	insertVol("vol-fe-epub", 1, "ser-fe")
	insertAsset("ast-fe-epub", "vol-fe-epub", "EPUB", 0, "00000000000000e1", t0)

	// 2. CBZ + zero-page EPUB sibling; EPUB is oldest -> EPUB wins both Go and SQL.
	insertVol("vol-fe-mix-old", 2, "ser-fe")
	insertAsset("ast-fe-mix-epub", "vol-fe-mix-old", "EPUB", 0, "00000000000000e2", t0)
	insertAsset("ast-fe-mix-cbz", "vol-fe-mix-old", "CBZ", 12, "00000000000000c2", t0.Add(time.Minute))

	// 3. Equal-timestamp tie-break uses ID ascending across EPUB/CBZ.
	insertVol("vol-fe-tie", 3, "ser-fe")
	insertAsset("ast-fe-tie-a", "vol-fe-tie", "EPUB", 0, "00000000000000e3", t0)
	insertAsset("ast-fe-tie-b", "vol-fe-tie", "CBZ", 8, "00000000000000c3", t0)

	// 4. Manual preference on zero-page EPUB beats older CBZ; restricting preferred falls back to CBZ.
	insertVol("vol-fe-pref", 4, "ser-fe")
	insertAsset("ast-fe-pref-cbz", "vol-fe-pref", "CBZ", 15, "00000000000000c4", t0)
	insertAsset("ast-fe-pref-epub", "vol-fe-pref", "EPUB", 0, "00000000000000e4", t0.Add(time.Minute))
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-fe-pref-epub' WHERE id = 'vol-fe-pref'`)

	// 5. Locator on zero-page EPUB beats older CBZ.
	insertVol("vol-fe-loc", 5, "ser-fe")
	insertAsset("ast-fe-loc-cbz", "vol-fe-loc", "CBZ", 20, "00000000000000c5", t0)
	insertAsset("ast-fe-loc-epub", "vol-fe-loc", "EPUB", 0, "00000000000000e5", t0.Add(time.Minute))
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed, updated_at)
		VALUES ($1, 'vol-fe-loc', $2, 0.25, 'REST', FALSE, $3)`,
		catUser.ID, `{"type":"text","href":"ch1.xhtml","progression":0,"asset_id":"ast-fe-loc-epub","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"00000000000000e5"}}`, t0)

	// 6. Negative controls: excluded from CountSeriesVolumes and ListSeriesTrackerBooks.
	insertVol("vol-fe-cbz-zero", 6, "ser-fe")
	insertAsset("ast-fe-cbz-zero", "vol-fe-cbz-zero", "CBZ", 0, "00000000000000c6", t0)

	insertVol("vol-fe-epub-nodig", 7, "ser-fe")
	insertAsset("ast-fe-epub-nodig", "vol-fe-epub-nodig", "EPUB", 0, "", t0)

	insertVol("vol-fe-epub-blankdig", 8, "ser-fe")
	insertAsset("ast-fe-epub-blankdig", "vol-fe-epub-blankdig", "EPUB", 0, "   ", t0)

	// Whitespace-only current digests (TAB, CRLF, NBSP, ideographic space) must be excluded identically to Go TrimSpace.
	insertVol("vol-fe-epub-tabdig", 11, "ser-fe")
	insertAsset("ast-fe-epub-tabdig", "vol-fe-epub-tabdig", "EPUB", 0, "\t", t0)
	insertVol("vol-fe-epub-crlfkind", 12, "ser-fe")
	insertAsset("ast-fe-epub-crlfkind", "vol-fe-epub-crlfkind", "EPUB", 0, "", t0)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at)
		VALUES ('ast-fe-epub-crlfkind', E'\r\n', '00000000000000ff', TRUE, 'SCAN', $1)`, t0)
	insertVol("vol-fe-epub-nbspdig", 13, "ser-fe")
	insertAsset("ast-fe-epub-nbspdig", "vol-fe-epub-nbspdig", "EPUB", 0, "\u00a0\u3000", t0)

	// Invalid preferred XXH3_64_PARTIAL (TAB value) must NOT mask a valid current XXH3_128_FULL digest.
	insertVol("vol-fe-fallback-full", 14, "ser-fe")
	insertAsset("ast-fe-fallback-full", "vol-fe-fallback-full", "EPUB", 0, "\t", t0)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at)
		VALUES ('ast-fe-fallback-full', 'XXH3_128_FULL', '000000000000000000000000000000f1', TRUE, 'DEDUPE', $1)`, t0)

	insertVol("vol-fe-restr-only", 9, "ser-fe")
	insertAsset("ast-fe-restr-only", "vol-fe-restr-only", "EPUB", 0, "00000000000000e9", t0)
	if err := labelRepo.AssignItemLabel(ctx, &domain.ItemLabel{LabelID: "lbl-fe-restr", ItemType: domain.ItemTypeAsset, ItemID: "ast-fe-restr-only"}); err != nil {
		t.Fatal(err)
	}

	insertVol("vol-fe-missing", 10, "ser-fe") // zero assets = truly missing

	// Secondary membership must NOT inflate ser-fe-sec counts.
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source)
		VALUES ('ser-fe-sec', 'vol-fe-epub', FALSE, 'SUB_SERIES', 1, 'METADATA')`)

	// Standalone volume with zero-page valid-digest EPUB (preferred) and older digest-less CBZ -> lateral sort selects EPUB display name.
	insertVol("vol-fe-st", 1, "")
	insertAsset("ast-fe-st-cbz-nodig", "vol-fe-st", "CBZ", 10, "", t0)
	insertAsset("ast-fe-st-epub", "vol-fe-st", "EPUB", 0, "00000000000000ea", t0.Add(time.Minute))
	mustExec(`UPDATE volumes SET title = NULL WHERE id = 'vol-fe-st'`)

	// Check CountSeriesVolumes == ListSeriesTrackerBooks count (6 eligible primary volumes).
	counts, err := repo.CountSeriesVolumes(ctx, scope, []string{"ser-fe", "ser-fe-sec"})
	if err != nil {
		t.Fatalf("CountSeriesVolumes: %v", err)
	}
	snap, err := repo.ListSeriesTrackerBooks(ctx, scope, "ser-fe")
	if err != nil {
		t.Fatalf("ListSeriesTrackerBooks: %v", err)
	}
	if counts["ser-fe"].Total != 6 || int64(len(snap.Books)) != 6 {
		t.Fatalf("counts[ser-fe]=%+v tracker=%d, want 6", counts["ser-fe"], len(snap.Books))
	}
	if counts["ser-fe-sec"].Total != 0 {
		t.Fatalf("secondary-only ser-fe-sec count = %d, want 0", counts["ser-fe-sec"].Total)
	}

	// Verify SelectServedAsset (Go) agrees with SelectPreferredAssetFileForVolume (repo) on every volume.
	wantSelected := map[string]string{
		"vol-fe-epub":          "ast-fe-epub",
		"vol-fe-mix-old":       "ast-fe-mix-epub",
		"vol-fe-tie":           "ast-fe-tie-a",
		"vol-fe-pref":          "ast-fe-pref-epub",
		"vol-fe-loc":           "ast-fe-loc-epub",
		"vol-fe-st":            "ast-fe-st-epub",
		"vol-fe-fallback-full": "ast-fe-fallback-full",
	}
	for vid, wantAsset := range wantSelected {
		vol, err := repo.GetVolumeByID(ctx, scope, vid)
		if err != nil {
			t.Fatalf("GetVolumeByID(%s): %v", vid, err)
		}
		goChosen, ok := vol.SelectServedAsset(vol.LocatorAssetID, func(a domain.MediaAsset) bool { return a.IsAvailable() && !a.Trashed })
		if !ok || goChosen.ID != wantAsset {
			t.Fatalf("%s: Go SelectServedAsset = (%+v, %v), want %s", vid, goChosen, ok, wantAsset)
		}
		repoChosen, err := repo.SelectPreferredAssetFileForVolume(ctx, scope, vid)
		if err != nil || repoChosen.AssetID != wantAsset {
			t.Fatalf("%s: repo SelectPreferredAssetFileForVolume = (%+v, %v), want %s", vid, repoChosen, err, wantAsset)
		}
		if vid == "vol-fe-fallback-full" {
			if repoChosen.DigestKind != domain.DigestKindXXH3128Full || repoChosen.Digest != "000000000000000000000000000000f1" ||
				goChosen.ResolvedDigest == nil || goChosen.ResolvedDigest.Kind != domain.DigestKindXXH3128Full {
				t.Fatalf("fallback-full digest mismatch: repo=(%s:%s) go=%+v", repoChosen.DigestKind, repoChosen.Digest, goChosen.ResolvedDigest)
			}
		}
	}

	// Standalone lateral sort must pick ast-fe-st-epub (title derived from rel_path_display).
	seriesPage, err := repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		LibraryID:          "lib-fe",
		IncludeStandalones: true,
		Limit:              20,
	})
	if err != nil {
		t.Fatalf("ListSeriesPaged(IncludeStandalones): %v", err)
	}
	var sawStandalone bool
	for _, s := range seriesPage.Items {
		if s.ID == "vol-fe-st" {
			sawStandalone = true
			if s.Title != "ast-fe-st-epub" {
				t.Fatalf("standalone lateral sort title = %q, want ast-fe-st-epub", s.Title)
			}
		}
	}
	if !sawStandalone {
		t.Fatalf("missing standalone vol-fe-st in %+v", seriesPage.Items)
	}

	// Restricted-only vs truly missing distinction with ExcludeRestrictedOnly=true.
	vis, err := repo.ListVolumes(ctx, scope, storage.VolumeReadFilter{
		IDs:                   []string{"vol-fe-restr-only", "vol-fe-missing"},
		ExcludeRestrictedOnly: true,
	})
	if err != nil {
		t.Fatalf("ListVolumes(ExcludeRestrictedOnly): %v", err)
	}
	if len(vis) != 1 || vis[0].ID != "vol-fe-missing" {
		t.Fatalf("ExcludeRestrictedOnly = %+v, want only [vol-fe-missing]", vis)
	}

	// Restricting preferred EPUB falls back to permitted CBZ sibling.
	if err := labelRepo.AssignItemLabel(ctx, &domain.ItemLabel{LabelID: "lbl-fe-restr", ItemType: domain.ItemTypeAsset, ItemID: "ast-fe-pref-epub"}); err != nil {
		t.Fatal(err)
	}
	fb, err := repo.SelectPreferredAssetFileForVolume(ctx, scope, "vol-fe-pref")
	if err != nil || fb.AssetID != "ast-fe-pref-cbz" {
		t.Fatalf("restricted preferred fallback = (%+v, %v), want ast-fe-pref-cbz", fb, err)
	}
}

func TestCatalogueRepository_NaturalSortOrderingAndPaging(t *testing.T) {
	t.Parallel()
	db, transactor := setupCatalogueWriteTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	var (
		lib   domain.Library
		root  domain.LibraryRoot
		admin *domain.Principal
	)
	strPtr := func(s string) *string { return &s }
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)

	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		lib, root = seedTestLibraryAndRoot(ctx, t, tx, "NatSort", []byte("/srv/natsort"))
		cw := tx.CatalogueWrites()
		seeds := []domain.Series{
			{ID: "ser-v10", LibraryID: lib.ID, Title: "Saga v10", Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-v2", LibraryID: lib.ID, Title: "Saga v2", Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-v10-05", LibraryID: lib.ID, Title: "Saga v10.05", Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-v10-5", LibraryID: lib.ID, Title: "Saga v10.5", Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-v10-50", LibraryID: lib.ID, Title: "Saga v10.50", Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-v11", LibraryID: lib.ID, Title: "Saga v11", Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-en-art", LibraryID: lib.ID, Title: "The Alpha", Language: strPtr("en"), Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-de-art", LibraryID: lib.ID, Title: "Die Beta", Language: strPtr("de"), Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-fr-art", LibraryID: lib.ID, Title: "L'Charlie", Language: strPtr("fr"), Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-ja-kana", LibraryID: lib.ID, Title: "Delta Display", Language: strPtr("ja"), ReadingKana: strPtr("あかさ"), RomajiTitle: strPtr("Zeta Romaji"), Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-tie-b", LibraryID: lib.ID, Title: "Cafe\u0301", Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
			{ID: "ser-tie-a", LibraryID: lib.ID, Title: "Café", Status: domain.SeriesStatusOngoing, CreatedAt: now, UpdatedAt: now},
		}
		for i := range seeds {
			if err := cw.CreateSeries(ctx, &seeds[i]); err != nil {
				return err
			}
		}

		// Standalone projection whose filename fallback contains v2 / v10.
		for _, st := range []struct {
			id, file string
			title    *string
		}{
			{"st-v10", "Zsolo v10.cbz", nil},
			{"st-v2", "Zsolo v2.cbz", nil},
		} {
			vol := domain.Volume{ID: st.id, LibraryID: lib.ID, Kind: domain.VolumeKindVolume, Title: st.title, CreatedAt: now, UpdatedAt: now}
			if err := cw.CreateVolume(ctx, &vol); err != nil {
				return err
			}
			asset := domain.MediaAsset{
				ID: "ast-" + st.id, VolumeID: vol.ID, LibraryRootID: root.ID,
				RelPathBytes: []byte(st.file), FileSize: 10, Format: domain.MediaFormatCBZ, PageCount: 5,
				CreatedAt: now, UpdatedAt: now,
			}
			if err := cw.CreateAsset(ctx, &asset); err != nil {
				return err
			}
		}

		// Volumes with raw title vs override and NULL title.
		for _, vs := range []struct {
			id        string
			title     *string
			titleSort *string
		}{
			{"vol-null", nil, nil},
			{"vol-10", strPtr("Ch 10"), nil},
			{"vol-2", strPtr("Ch 2"), strPtr("Zzz Override")},
			{"vol-10-05", strPtr("Ch 10.05"), nil},
			{"vol-10-5", strPtr("Ch 10.5"), nil},
			{"vol-10-50", strPtr("Ch 10.50"), nil},
			{"vol-11", strPtr("Ch 11"), nil},
		} {
			vol := domain.Volume{ID: vs.id, LibraryID: lib.ID, Kind: domain.VolumeKindVolume, Title: vs.title, TitleSort: vs.titleSort, CreatedAt: now, UpdatedAt: now}
			if err := cw.CreateVolume(ctx, &vol); err != nil {
				return err
			}
		}

		adminRole := domain.BuiltInRoles()[0]
		u := domain.User{ID: "u-natsort-admin", Username: "natsort-admin"}
		if err := tx.Users().CreateUser(ctx, &u); err != nil {
			return err
		}
		admin = domain.NewPrincipal(u, []domain.Role{adminRole}, domain.CredentialKindPassword, "c-ns", nil)
		return nil
	}); err != nil {
		t.Fatalf("seed failed: %v", err)
	}

	repo := postgres.NewCatalogueRepository(db.Pool)
	scope := storage.CatalogueReadScope{Principal: admin}

	// Both title and title_sort aliases plus default order must agree identically.
	wantSeriesAsc := []string{
		"ser-en-art", "ser-de-art", "ser-tie-a", "ser-tie-b", "ser-fr-art",
		"ser-v2", "ser-v10", "ser-v10-05", "ser-v10-5", "ser-v10-50", "ser-v11",
		"ser-ja-kana",
	}
	for _, sortSpec := range [][]storage.SortField{
		nil,
		{{Field: "title_sort", Desc: false}},
		{{Field: "title", Desc: false}},
	} {
		page, err := repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{LibraryID: lib.ID, Sort: sortSpec, Limit: 50})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, s := range page.Items {
			got = append(got, s.ID)
		}
		if !slices.Equal(got, wantSeriesAsc) {
			t.Fatalf("series sort %+v = %v, want %v", sortSpec, got, wantSeriesAsc)
		}
	}

	// Multi-page pagination with page size 3 preserves tie stability (ser-tie-a before ser-tie-b).
	var paged []string
	for offset := 0; offset < len(wantSeriesAsc); offset += 3 {
		p, err := repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
			LibraryID: lib.ID, Sort: []storage.SortField{{Field: "title_sort"}}, Limit: 3, Offset: offset,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range p.Items {
			paged = append(paged, s.ID)
		}
	}
	if !slices.Equal(paged, wantSeriesAsc) {
		t.Fatalf("paged series = %v, want %v", paged, wantSeriesAsc)
	}

	// DESC reverses keys while keeping tie-breaker id ASC.
	descPage, err := repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		LibraryID: lib.ID, Sort: []storage.SortField{{Field: "title_sort", Desc: true}}, Limit: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	var gotDesc []string
	for _, s := range descPage.Items {
		gotDesc = append(gotDesc, s.ID)
	}
	if idxA, idxB := slices.Index(gotDesc, "ser-tie-a"), slices.Index(gotDesc, "ser-tie-b"); idxA >= idxB {
		t.Fatalf("DESC tie order violated: %v", gotDesc)
	}
	if gotDesc[0] != "ser-ja-kana" || gotDesc[len(gotDesc)-1] != "ser-en-art" {
		t.Fatalf("DESC extremes unexpected: %v", gotDesc)
	}

	// Standalone projections sort naturally by filename fallback (st-v2 < st-v10).
	unionPage, err := repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		LibraryID: lib.ID, IncludeStandalones: true, Sort: []storage.SortField{{Field: "title_sort"}}, Limit: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	var unionIDs []string
	for _, s := range unionPage.Items {
		unionIDs = append(unionIDs, s.ID)
	}
	if i2, i10 := slices.Index(unionIDs, "st-v2"), slices.Index(unionIDs, "st-v10"); i2 < 0 || i10 < 0 || i2 >= i10 {
		t.Fatalf("standalone natural order wrong: %v", unionIDs)
	}

	// Volume title sort uses raw title_key (ignoring vol-2's override) and puts NULL first in ASC / last in DESC.
	volAsc, err := repo.ListVolumesPaged(ctx, scope, storage.VolumeReadFilter{
		IDs:  []string{"vol-null", "vol-10", "vol-2", "vol-10-05", "vol-10-5", "vol-10-50", "vol-11"},
		Sort: []storage.SortField{{Field: "title", Desc: false}}, Limit: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	var gotVolAsc []string
	for _, v := range volAsc.Items {
		gotVolAsc = append(gotVolAsc, v.ID)
	}
	wantVolAsc := []string{"vol-null", "vol-2", "vol-10", "vol-10-05", "vol-10-5", "vol-10-50", "vol-11"}
	if !slices.Equal(gotVolAsc, wantVolAsc) {
		t.Fatalf("volume title ASC = %v, want %v", gotVolAsc, wantVolAsc)
	}

	volDesc, err := repo.ListVolumes(ctx, scope, storage.VolumeReadFilter{
		IDs:  []string{"vol-null", "vol-10", "vol-2", "vol-10-05", "vol-10-5", "vol-10-50", "vol-11"},
		Sort: []storage.SortField{{Field: "title", Desc: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if volDesc[0].ID != "vol-11" || volDesc[len(volDesc)-1].ID != "vol-null" {
		t.Fatalf("volume title DESC extremes unexpected: first=%s last=%s", volDesc[0].ID, volDesc[len(volDesc)-1].ID)
	}
}
