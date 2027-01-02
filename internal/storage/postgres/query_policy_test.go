package postgres_test

import (
	"context"
	"slices"
	"testing"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
)

func TestQueryPolicy_MultiPrincipalIsolationAndHiddenRelations(t *testing.T) {
	f := seedQueryTestFixture(t)
	ctx := context.Background()

	readerScope := storage.CatalogueReadScope{Principal: f.reader}
	otherScope := storage.CatalogueReadScope{Principal: f.other}
	timmyScope := storage.CatalogueReadScope{Principal: f.timmy}
	zeroScope := storage.CatalogueReadScope{Principal: f.zero}
	adminScope := storage.CatalogueReadScope{Principal: f.admin}

	// 1. Zero-grant requires_allow_labels principal sees nothing even under negation.
	zeroPage, err := f.repo.ListSeriesPaged(ctx, zeroScope, storage.SeriesReadFilter{
		IncludeStandalones: true,
		Filter:             domain.NotExpr(domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("nonexistent"))),
	})
	if err != nil {
		t.Fatalf("zero principal query: %v", err)
	}
	if len(zeroPage.Items) != 0 || zeroPage.TotalCount != 0 {
		t.Fatalf("zero principal saw %v (total=%d)", seriesIDsOf(zeroPage.Items), zeroPage.TotalCount)
	}

	// 2. Hidden series membership: q-v-ad1 is restricted via q-s-adult.
	// Volume q-v-a1 has no restricted membership and stays visible under negative filter.
	// Also test hidden-membership restriction using q-v-b1 (secondary q-s-alpha visible) and admin view of q-v-ad1.
	posAdult, err := f.repo.ListVolumesPaged(ctx, readerScope, storage.VolumeReadFilter{
		Filter: domain.LeafExpr(domain.FieldSeriesID, domain.OpEq, domain.IDValue("q-s-adult")),
	})
	if err != nil {
		t.Fatalf("reader series_id restricted: %v", err)
	}
	if len(posAdult.Items) != 0 || posAdult.TotalCount != 0 {
		t.Fatalf("reader leaked volume via restricted series: %v", volumeIDsOf(posAdult.Items))
	}
	// Admin DOES see q-v-ad1 via q-s-adult.
	adminAdult, err := f.repo.ListVolumesPaged(ctx, adminScope, storage.VolumeReadFilter{
		Filter: domain.LeafExpr(domain.FieldSeriesID, domain.OpEq, domain.IDValue("q-s-adult")),
	})
	if err != nil {
		t.Fatalf("admin series_id restricted: %v", err)
	}
	if !slices.Contains(volumeIDsOf(adminAdult.Items), "q-v-ad1") {
		t.Fatalf("admin missing q-v-ad1 under q-s-adult: %v", volumeIDsOf(adminAdult.Items))
	}
	negAdult, err := f.repo.ListVolumesPaged(ctx, readerScope, storage.VolumeReadFilter{
		Filter: domain.AndExpr(
			domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("q-v-a1")),
			domain.LeafExpr(domain.FieldSeriesID, domain.OpNe, domain.IDValue("q-s-adult")),
		),
	})
	if err != nil {
		t.Fatalf("reader series_id ne restricted: %v", err)
	}
	if !slices.Equal(volumeIDsOf(negAdult.Items), []string{"q-v-a1"}) {
		t.Fatalf("restricted membership affected negative filter: got %v, want [q-v-a1]", volumeIDsOf(negAdult.Items))
	}

	// Visible secondary membership: q-v-b1 has secondary q-s-alpha and primary q-s-beta.
	anyAlpha, err := f.repo.ListVolumesPaged(ctx, readerScope, storage.VolumeReadFilter{
		Filter: domain.LeafExpr(domain.FieldSeriesID, domain.OpEq, domain.IDValue("q-s-alpha")),
	})
	if err != nil {
		t.Fatalf("series_id any alpha: %v", err)
	}
	if !slices.Contains(volumeIDsOf(anyAlpha.Items), "q-v-b1") {
		t.Fatalf("series_id any alpha missing secondary member q-v-b1: got %v", volumeIDsOf(anyAlpha.Items))
	}
	primAlpha, err := f.repo.ListVolumesPaged(ctx, readerScope, storage.VolumeReadFilter{
		Filter: domain.LeafExpr(domain.FieldPrimarySeriesID, domain.OpEq, domain.IDValue("q-s-alpha")),
	})
	if err != nil {
		t.Fatalf("primary_series_id alpha: %v", err)
	}
	if slices.Contains(volumeIDsOf(primAlpha.Items), "q-v-b1") {
		t.Fatalf("primary_series_id alpha leaked secondary member q-v-b1: got %v", volumeIDsOf(primAlpha.Items))
	}

	// 3. Hidden descendant entity: q-e-2 is ONLY on restricted q-v-a3 and q-v-ad1.
	entReader, err := f.repo.ListSeriesPaged(ctx, readerScope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldEntityID, domain.OpEq, domain.IDValue(f.e2)),
	})
	if err != nil {
		t.Fatalf("reader entity q-e-2: %v", err)
	}
	if len(entReader.Items) != 0 {
		t.Fatalf("reader leaked hidden descendant entity: %v", seriesIDsOf(entReader.Items))
	}
	entAdmin, err := f.repo.ListSeriesPaged(ctx, adminScope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldEntityID, domain.OpEq, domain.IDValue(f.e2)),
	})
	if err != nil {
		t.Fatalf("admin entity q-e-2: %v", err)
	}
	gotAdminEnt := seriesIDsOf(entAdmin.Items)
	slices.Sort(gotAdminEnt)
	if !slices.Equal(gotAdminEnt, []string{"q-s-adult", "q-s-alpha"}) {
		t.Fatalf("admin entity q-e-2 got %v, want [q-s-adult q-s-alpha]", gotAdminEnt)
	}

	// 4. Personal USER label isolation: reader's label uLblR matches q-s-alpha for reader ONLY, not other.
	lblR, err := f.repo.ListSeriesPaged(ctx, readerScope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldLabelID, domain.OpEq, domain.IDValue(f.uLblR)),
	})
	if err != nil {
		t.Fatalf("reader own label: %v", err)
	}
	if !slices.Equal(seriesIDsOf(lblR.Items), []string{"q-s-alpha"}) {
		t.Fatalf("reader own label got %v, want [q-s-alpha]", seriesIDsOf(lblR.Items))
	}
	lblO, err := f.repo.ListSeriesPaged(ctx, otherScope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldLabelID, domain.OpEq, domain.IDValue(f.uLblR)),
	})
	if err != nil {
		t.Fatalf("other with reader label: %v", err)
	}
	if len(lblO.Items) != 0 {
		t.Fatalf("other saw reader's personal label: %v", seriesIDsOf(lblO.Items))
	}

	// 5. Trash stays hidden even if explicitly named in label_id.
	trashPage, err := f.repo.ListSeriesPaged(ctx, readerScope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldLabelID, domain.OpEq, domain.IDValue(domain.LabelMarkedForDeletionID)),
	})
	if err != nil {
		t.Fatalf("reader trash label filter: %v", err)
	}
	if len(trashPage.Items) != 0 {
		t.Fatalf("reader saw trashed series via label_id: %v", seriesIDsOf(trashPage.Items))
	}

	// 6. Per-principal read_status on series, standalone union, and volumes (incl. EPUB 0-page!).
	rUnread, err := f.repo.ListSeriesPaged(ctx, readerScope, storage.SeriesReadFilter{
		IncludeStandalones: true,
		Filter:             domain.LeafExpr(domain.FieldReadStatus, domain.OpEq, domain.ReadStatusValue(domain.ReadStatusUnread)),
	})
	if err != nil {
		t.Fatalf("reader unread series+standalone: %v", err)
	}
	if !slices.Contains(seriesIDsOf(rUnread.Items), "q-v-stand1") || !slices.Contains(seriesIDsOf(rUnread.Items), "q-s-empty") || slices.Contains(seriesIDsOf(rUnread.Items), "q-s-alpha") {
		t.Fatalf("reader unread got %v", seriesIDsOf(rUnread.Items))
	}
	oRead, err := f.repo.ListSeriesPaged(ctx, otherScope, storage.SeriesReadFilter{
		IncludeStandalones: true,
		Filter:             domain.LeafExpr(domain.FieldReadStatus, domain.OpEq, domain.ReadStatusValue(domain.ReadStatusRead)),
	})
	if err != nil {
		t.Fatalf("other read series+standalone: %v", err)
	}
	gotOtherRead := seriesIDsOf(oRead.Items)
	slices.Sort(gotOtherRead)
	if !slices.Equal(gotOtherRead, []string{"q-s-beta", "q-v-stand1"}) {
		t.Fatalf("other read got %v, want [q-s-beta q-v-stand1]", gotOtherRead)
	}
	// q-s-alpha is IN_PROGRESS for both (a1 read for reader, a2 EPUB in_progress for other).
	for name, sc := range map[string]storage.CatalogueReadScope{"reader": readerScope, "other": otherScope} {
		ip, err := f.repo.ListSeriesPaged(ctx, sc, storage.SeriesReadFilter{
			Filter: domain.LeafExpr(domain.FieldReadStatus, domain.OpEq, domain.ReadStatusValue(domain.ReadStatusInProgress)),
		})
		if err != nil {
			t.Fatalf("%s in_progress: %v", name, err)
		}
		if !slices.Equal(seriesIDsOf(ip.Items), []string{"q-s-alpha"}) {
			t.Fatalf("%s in_progress got %v, want [q-s-alpha]", name, seriesIDsOf(ip.Items))
		}
	}

	// 7. Missing vs restricted-only: q-v-g1 is truly missing; q-v-a3 is restricted-only (hidden for reader).
	missReader, err := f.repo.ListVolumesPaged(ctx, readerScope, storage.VolumeReadFilter{
		Filter: domain.LeafExpr(domain.FieldMissing, domain.OpEq, domain.BoolValue(true)),
	})
	if err != nil {
		t.Fatalf("reader missing=true: %v", err)
	}
	if !slices.Equal(volumeIDsOf(missReader.Items), []string{"q-v-g1"}) {
		t.Fatalf("reader missing=true got %v, want [q-v-g1]", volumeIDsOf(missReader.Items))
	}

	// 8. Timmy (ALLOW kids) sees only q-s-alpha, q-s-empty, and standalone q-v-stand1.
	timmyPage, err := f.repo.ListSeriesPaged(ctx, timmyScope, storage.SeriesReadFilter{
		IncludeStandalones: true,
	})
	if err != nil {
		t.Fatalf("timmy series+standalone: %v", err)
	}
	gotTimmy := seriesIDsOf(timmyPage.Items)
	slices.Sort(gotTimmy)
	if !slices.Equal(gotTimmy, []string{"q-s-alpha", "q-s-empty", "q-v-stand1"}) || timmyPage.TotalCount != 3 {
		t.Fatalf("timmy got %v total=%d", gotTimmy, timmyPage.TotalCount)
	}

	// 9. ALLOW-only hidden primary series: q-v-b1 is visible to timmy via allowed secondary q-s-alpha,
	// while its primary series q-s-beta is NOT allowed for timmy.
	// q-s-beta must never leak via series_id, primary_series_id, or primary-series credit for timmy.
	roleColorist := domain.CreditRoleColorist
	for name, expr := range map[string]*domain.FilterExpr{
		"series_id eq hidden primary":         domain.AndExpr(domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("q-v-b1")), domain.LeafExpr(domain.FieldSeriesID, domain.OpEq, domain.IDValue("q-s-beta"))),
		"primary_series_id eq hidden primary": domain.AndExpr(domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("q-v-b1")), domain.LeafExpr(domain.FieldPrimarySeriesID, domain.OpEq, domain.IDValue("q-s-beta"))),
		"credit eq hidden primary colorist":   domain.AndExpr(domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("q-v-b1")), domain.LeafExpr(domain.FieldCredit, domain.OpEq, domain.CreditValue(domain.FilterCredit{PersonID: f.p2, Role: &roleColorist}))),
	} {
		tp, err := f.repo.ListVolumesPaged(ctx, timmyScope, storage.VolumeReadFilter{Filter: expr})
		if err != nil {
			t.Fatalf("timmy %s: %v", name, err)
		}
		if len(tp.Items) != 0 || tp.TotalCount != 0 {
			t.Fatalf("timmy leaked hidden primary series via %s: %v", name, volumeIDsOf(tp.Items))
		}
		rp, err := f.repo.ListVolumesPaged(ctx, readerScope, storage.VolumeReadFilter{Filter: expr})
		if err != nil {
			t.Fatalf("reader %s: %v", name, err)
		}
		if !slices.Equal(volumeIDsOf(rp.Items), []string{"q-v-b1"}) || rp.TotalCount != 1 {
			t.Fatalf("reader %s got %v total=%d, want [q-v-b1] total=1", name, volumeIDsOf(rp.Items), rp.TotalCount)
		}
	}
	// Under negation, timmy's hidden primary series q-s-beta must still allow q-v-b1 through.
	for name, expr := range map[string]*domain.FilterExpr{
		"series_id ne hidden primary":         domain.AndExpr(domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("q-v-b1")), domain.LeafExpr(domain.FieldSeriesID, domain.OpNe, domain.IDValue("q-s-beta"))),
		"primary_series_id ne hidden primary": domain.AndExpr(domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("q-v-b1")), domain.LeafExpr(domain.FieldPrimarySeriesID, domain.OpNe, domain.IDValue("q-s-beta"))),
		"credit ne hidden primary colorist":   domain.AndExpr(domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("q-v-b1")), domain.LeafExpr(domain.FieldCredit, domain.OpNe, domain.CreditValue(domain.FilterCredit{PersonID: f.p2, Role: &roleColorist}))),
	} {
		tp, err := f.repo.ListVolumesPaged(ctx, timmyScope, storage.VolumeReadFilter{Filter: expr})
		if err != nil {
			t.Fatalf("timmy %s: %v", name, err)
		}
		if !slices.Equal(volumeIDsOf(tp.Items), []string{"q-v-b1"}) || tp.TotalCount != 1 {
			t.Fatalf("timmy %s got %v total=%d, want [q-v-b1] total=1", name, volumeIDsOf(tp.Items), tp.TotalCount)
		}
	}

	// 10. Multi-page list/total equality at varied offsets for timmy.
	var pagedIDs []string
	for off := 0; off < 4; off++ {
		pg, err := f.repo.ListSeriesPaged(ctx, timmyScope, storage.SeriesReadFilter{
			IncludeStandalones: true,
			Limit:              1,
			Offset:             off,
		})
		if err != nil {
			t.Fatalf("timmy page offset=%d: %v", off, err)
		}
		if pg.TotalCount != 3 {
			t.Fatalf("timmy page offset=%d total=%d, want 3", off, pg.TotalCount)
		}
		if off < 3 && len(pg.Items) != 1 {
			t.Fatalf("timmy page offset=%d len=%d, want 1", off, len(pg.Items))
		}
		if off == 3 && len(pg.Items) != 0 {
			t.Fatalf("timmy page offset=3 len=%d, want 0", len(pg.Items))
		}
		pagedIDs = append(pagedIDs, seriesIDsOf(pg.Items)...)
	}
	slices.Sort(pagedIDs)
	if !slices.Equal(pagedIDs, []string{"q-s-alpha", "q-s-empty", "q-v-stand1"}) {
		t.Fatalf("timmy paged IDs = %v", pagedIDs)
	}
}
