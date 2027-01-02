package postgres_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/storage/postgres/migrations"
	"github.com/inexcession/tobiten/internal/testdb"
)

type queryTestFixture struct {
	tdb    *testdb.TestDB
	repo   *postgres.CatalogueRepository
	reader *domain.Principal
	other  *domain.Principal
	timmy  *domain.Principal
	zero   *domain.Principal
	admin  *domain.Principal
	lib1   string
	lib2   string
	lblA   string
	lblB   string
	uLblR  string
	uLblO  string
	p1     string
	p2     string
	e1     string
	e2     string
}

func seedQueryTestFixture(t *testing.T) *queryTestFixture {
	t.Helper()
	tdb := testdb.New(t)
	ctx := context.Background()
	if err := migrations.RunFS(ctx, tdb, migrations.CoreFS); err != nil {
		t.Fatalf("migrations.RunFS: %v", err)
	}

	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := tdb.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}

	f := &queryTestFixture{
		tdb:   tdb,
		repo:  postgres.NewCatalogueRepository(tdb.Pool),
		lib1:  "q-lib-1",
		lib2:  "q-lib-2",
		lblA:  "q-lbl-allow",
		lblB:  "q-lbl-restrict",
		uLblR: "q-ulbl-reader",
		uLblO: "q-ulbl-other",
		p1:    "q-p-1",
		p2:    "q-p-2",
		e1:    "q-e-1",
		e2:    "q-e-2",
	}

	// Users & roles
	mustExec(`INSERT INTO users (id, username) VALUES ('q-u-admin', 'qadmin'), ('q-u-reader', 'qreader'), ('q-u-other', 'qother'), ('q-u-timmy', 'qtimmy'), ('q-u-zero', 'qzero')`)
	mustExec(`INSERT INTO user_roles (user_id, role_id) VALUES
		('q-u-admin', $1),
		('q-u-reader', $2),
		('q-u-other', $2),
		('q-u-timmy', $3),
		('q-u-zero', $3)`,
		domain.RoleAdminID, domain.RoleReaderID, domain.RoleRestrictedReaderID)

	// Labels
	mustExec(`INSERT INTO labels (id, scope, owner_id, name) VALUES
		($1, 'SERVER', NULL, 'kids'),
		($2, 'SERVER', NULL, 'adult'),
		($3, 'USER', 'q-u-reader', 'fav'),
		($4, 'USER', 'q-u-other', 'fav')`,
		f.lblA, f.lblB, f.uLblR, f.uLblO)
	mustExec(`INSERT INTO labels (id, scope, owner_id, name, built_in) VALUES ($1, 'SERVER', NULL, $2, TRUE) ON CONFLICT (id) DO NOTHING`,
		domain.LabelMarkedForDeletionID, domain.LabelMarkedForDeletion)

	// Policies: timmy has ALLOW kids + RESTRICT adult; zero has requires_allow_labels with zero grants; reader has RESTRICT adult.
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES
		('q-u-reader', $2, 'RESTRICT'),
		('q-u-other', $2, 'RESTRICT'),
		('q-u-timmy', $1, 'ALLOW'),
		('q-u-timmy', $2, 'RESTRICT')`,
		f.lblA, f.lblB)

	// Libraries & roots
	mustExec(`INSERT INTO libraries (id, name, mode) VALUES ($1, 'Lib One', 'VIRTUAL'), ($2, 'Lib Two', 'VIRTUAL')`, f.lib1, f.lib2)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES
		('q-root-1', $1, E'\\x2f6c31', '/l1', '/l1', 'ONLINE'),
		('q-root-2', $2, E'\\x2f6c32', '/l2', '/l2', 'ONLINE')`,
		f.lib1, f.lib2)

	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, language, publisher, summary, status, genres, tags, release_year, total_volumes, created_at, updated_at) VALUES
		('q-s-alpha', $1, 'Alpha 2', 'alpha 2', 'en', 'PubA', '50%_off\now summary', 'ONGOING', ARRAY['Action','Sci-Fi'], ARRAY['mecha','space'], 2020, 5, $3, $3),
		('q-s-beta', $1, 'Beta 10', 'beta 10', 'ja', 'PubB', '', 'ENDED', ARRAY['Drama'], ARRAY['slice-of-life'], 2022, 1, $4, $4),
		('q-s-null', $2, 'Gamma', 'gamma', NULL, NULL, NULL, 'HIATUS', ARRAY['Action-Comedy'], ARRAY[]::text[], NULL, NULL, $5, $5),
		('q-s-adult', $1, 'Secret Adult', 'secret adult', 'en', 'PubA', 'hidden', 'ENDED', ARRAY['Horror'], ARRAY['adult'], 2019, 1, $3, $3),
		('q-s-trash', $1, 'Trashed Series', 'trashed series', 'en', 'PubA', 'trash', 'ABANDONED', ARRAY['Trash'], ARRAY[]::text[], 2018, 1, $3, $3),
		('q-s-empty', $1, 'Empty Series', 'empty series', 'en', 'PubC', 'no books', 'ONGOING', ARRAY['Mystery'], ARRAY[]::text[], 2023, 0, $6, $6)`,
		f.lib1, f.lib2, baseTime, baseTime.Add(time.Hour), baseTime.Add(2*time.Hour), baseTime.Add(3*time.Hour))

	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		($1, 'SERIES', 'q-s-alpha'),
		($1, 'SERIES', 'q-s-empty'),
		($2, 'SERIES', 'q-s-adult'),
		($3, 'SERIES', 'q-s-trash'),
		($4, 'SERIES', 'q-s-alpha'),
		($5, 'SERIES', 'q-s-beta')`,
		f.lblA, f.lblB, domain.LabelMarkedForDeletionID, f.uLblR, f.uLblO)

	// Volumes:
	// - q-v-a1: primary q-s-alpha (pos 1), CBZ ready, read by reader, unread by other, has title_sort override "Zebra Sort"
	// - q-v-a2: primary q-s-alpha (pos 2), EPUB 0-page ready (locator eligible!), unread by reader, in_progress by other
	// - q-v-a3: primary q-s-alpha (pos 3), restricted-only asset -> hidden for reader, NOT missing
	// - q-v-b1: primary q-s-beta (pos 1), CBZ ready, read by reader AND other, secondary q-s-alpha (visible)
	// - q-v-g1: primary q-s-null (pos 1), truly missing (0 assets), release_date 2025-05-10
	// - q-v-ad1: primary q-s-adult (pos 1), restricted series, CBZ ready
	// - q-v-stand1: standalone, CBZ ready, tagged with q-lbl-allow (visible to timmy), unread by reader, read by other
	// - q-v-stand2: standalone, CBZ ready, summary '', number 10.5
	// - q-v-tr1: primary q-s-trash (pos 1), CBZ ready
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, title_sort, summary, release_date, page_count, created_at, updated_at) VALUES
		('q-v-a1', $1, 'VOLUME', 1.0, 'Vol 1', 'Zebra Sort', 'first volume', '2020-01-10', 100, $3, $3),
		('q-v-a2', $1, 'VOLUME', 2.0, 'Vol 2 EPUB', NULL, NULL, '2020-02-20', 0, $4, $4),
		('q-v-a3', $1, 'VOLUME', 3.0, 'Vol 3 Restricted Asset', NULL, NULL, '2020-03-30', 50, $4, $4),
		('q-v-b1', $1, 'CHAPTER', 1.0, 'Beta Ch 1', '', 'beta summary', '2022-04-15', 30, $5, $5),
		('q-v-g1', $2, 'ISSUE', NULL, NULL, NULL, NULL, '2025-05-10', 0, $6, $6),
		('q-v-ad1', $1, 'VOLUME', 1.0, 'Adult Vol 1', NULL, 'hidden', '2019-01-01', 120, $3, $3),
		('q-v-stand1', $1, 'SPECIAL', 1.0, 'One-Shot Hero', 'Hero One-Shot', 'solo', '2024-08-01', 42, $5, $5),
		('q-v-stand2', $2, 'ANNUAL', 10.5, 'One-Shot Empty Sum', NULL, '', NULL, 20, $6, $6),
		('q-v-tr1', $1, 'VOLUME', 1.0, 'Trashed Vol', NULL, NULL, '2018-01-01', 10, $3, $3)`,
		f.lib1, f.lib2, baseTime, baseTime.Add(time.Hour), baseTime.Add(2*time.Hour), baseTime.Add(3*time.Hour))

	mustExec(`INSERT INTO series_memberships (volume_id, series_id, is_primary, kind, position, source) VALUES
		('q-v-a1', 'q-s-alpha', TRUE, 'SERIES', 1.0, 'RESOLVER'),
		('q-v-a2', 'q-s-alpha', TRUE, 'SERIES', 2.0, 'RESOLVER'),
		('q-v-a3', 'q-s-alpha', TRUE, 'SERIES', 3.0, 'RESOLVER'),
		('q-v-b1', 'q-s-beta', TRUE, 'SERIES', 1.0, 'RESOLVER'),
		('q-v-b1', 'q-s-alpha', FALSE, 'SUB_SERIES', 9.0, 'METADATA'),
		('q-v-g1', 'q-s-null', TRUE, 'SERIES', 1.0, 'RESOLVER'),
		('q-v-ad1', 'q-s-adult', TRUE, 'SERIES', 1.0, 'RESOLVER'),
		('q-v-tr1', 'q-s-trash', TRUE, 'SERIES', 1.0, 'RESOLVER')`)

	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES
		($1, 'VOLUME', 'q-v-stand1'),
		($2, 'VOLUME', 'q-v-a1'),
		($3, 'VOLUME', 'q-v-stand1')`,
		f.lblA, f.uLblR, f.uLblO)

	// Media assets and current digests
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, format, page_count) VALUES
		('q-a-a1', 'q-v-a1', 'q-root-1', E'\\x61312e63627a', 'a1.cbz', 'a1.cbz', 1000, 'CBZ', 100),
		('q-a-a2', 'q-v-a2', 'q-root-1', E'\\x61322e65707562', 'a2.epub', 'a2.epub', 1000, 'EPUB', 0),
		('q-a-a3', 'q-v-a3', 'q-root-1', E'\\x61332e63627a', 'a3.cbz', 'a3.cbz', 1000, 'CBZ', 50),
		('q-a-b1', 'q-v-b1', 'q-root-1', E'\\x62312e63627a', 'b1.cbz', 'b1.cbz', 1000, 'CBZ', 30),
		('q-a-ad1', 'q-v-ad1', 'q-root-1', E'\\x6164312e63627a', 'ad1.cbz', 'ad1.cbz', 1000, 'CBZ', 120),
		('q-a-st1', 'q-v-stand1', 'q-root-1', E'\\x7374312e63627a', 'st1.cbz', 'st1.cbz', 1000, 'CBZ', 42),
		('q-a-st2', 'q-v-stand2', 'q-root-2', E'\\x7374322e63627a', 'st2.cbz', 'st2.cbz', 1000, 'CBZ', 20),
		('q-a-tr1', 'q-v-tr1', 'q-root-1', E'\\x7472312e63627a', 'tr1.cbz', 'tr1.cbz', 1000, 'CBZ', 10)`)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ($1, 'ASSET', 'q-a-a3')`, f.lblB)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason) VALUES
		('q-a-a1', 'XXH3_64_PARTIAL', '1111', TRUE, 'SCAN'),
		('q-a-a2', 'XXH3_64_PARTIAL', '2222', TRUE, 'SCAN'),
		('q-a-a3', 'XXH3_64_PARTIAL', '3333', TRUE, 'SCAN'),
		('q-a-b1', 'XXH3_64_PARTIAL', '4444', TRUE, 'SCAN'),
		('q-a-ad1', 'XXH3_64_PARTIAL', '5555', TRUE, 'SCAN'),
		('q-a-st1', 'XXH3_64_PARTIAL', '6666', TRUE, 'SCAN'),
		('q-a-st2', 'XXH3_64_PARTIAL', '7777', TRUE, 'SCAN'),
		('q-a-tr1', 'XXH3_64_PARTIAL', '8888', TRUE, 'SCAN')`)

	// People, credits, entities:
	// - p1 WRITER on q-s-alpha (direct series credit) and ARTIST on q-v-ad1 (restricted)
	// - p2 ARTIST on q-s-alpha (so paired (p1, ARTIST) must NOT match q-s-alpha!)
	// - p2 WRITER on q-v-a2 (primary member of q-s-alpha -> series q-s-alpha matches (p2, WRITER))
	// - p1 EDITOR on q-v-stand1
	// - e1 on q-v-a1 (visible primary member of q-s-alpha) and q-v-stand1
	// - e2 ONLY on q-v-a3 (asset-restricted) and q-v-ad1 (series-restricted) -> hidden for reader!
	mustExec(`INSERT INTO people (id, name) VALUES ($1, 'Alice Writer'), ($2, 'Bob Artist')`, f.p1, f.p2)
	mustExec(`INSERT INTO credits (id, person_id, series_id, volume_id, role) VALUES
		('q-c-1', $1, 'q-s-alpha', NULL, 'WRITER'),
		('q-c-2', $2, 'q-s-alpha', NULL, 'ARTIST'),
		('q-c-3', $2, NULL, 'q-v-a2', 'WRITER'),
		('q-c-4', $1, NULL, 'q-v-ad1', 'ARTIST'),
		('q-c-5', $1, NULL, 'q-v-stand1', 'EDITOR'),
		('q-c-6', $2, 'q-s-beta', NULL, 'COLORIST')`,
		f.p1, f.p2)
	mustExec(`INSERT INTO entities (id, kind, name) VALUES ($1, 'CHARACTER', 'Hero'), ($2, 'LOCATION', 'Secret Base')`, f.e1, f.e2)
	mustExec(`INSERT INTO volume_entities (volume_id, entity_id) VALUES
		('q-v-a1', $1),
		('q-v-stand1', $1),
		('q-v-a3', $2),
		('q-v-ad1', $2)`,
		f.e1, f.e2)

	// Reading progress:
	// - reader: q-v-a1 completed (q-s-alpha has 2 eligible vols a1+a2 -> IN_PROGRESS), q-v-b1 completed (q-s-beta -> READ), q-v-stand1 unread
	// - other: q-v-a2 in_progress (q-s-alpha -> IN_PROGRESS), q-v-b1 completed (q-s-beta -> READ), q-v-stand1 completed (READ)
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed) VALUES
		('q-u-reader', 'q-v-a1', '{"type":"page","page":99,"asset_id":"q-a-a1","page_count":100}', 1.0, 'KOMGA', TRUE),
		('q-u-reader', 'q-v-b1', '{"type":"page","page":29,"asset_id":"q-a-b1","page_count":30}', 1.0, 'KOMGA', TRUE),
		('q-u-other', 'q-v-a2', '{"type":"text","href":"ch1.xhtml","asset_id":"q-a-a2"}', 0.5, 'REST', FALSE),
		('q-u-other', 'q-v-b1', '{"type":"page","page":29,"asset_id":"q-a-b1","page_count":30}', 1.0, 'KOMGA', TRUE),
		('q-u-other', 'q-v-stand1', '{"type":"page","page":41,"asset_id":"q-a-st1","page_count":42}', 1.0, 'KOMGA', TRUE)`)

	var adminRole, readerRole, restrRole domain.Role
	for _, r := range domain.BuiltInRoles() {
		switch r.ID {
		case domain.RoleAdminID:
			adminRole = r
		case domain.RoleReaderID:
			readerRole = r
		case domain.RoleRestrictedReaderID:
			restrRole = r
		}
	}
	f.admin = domain.NewPrincipal(domain.User{ID: "q-u-admin", Username: "qadmin"}, []domain.Role{adminRole}, domain.CredentialKindPassword, "c-adm", nil)
	f.reader = domain.NewPrincipal(domain.User{ID: "q-u-reader", Username: "qreader"}, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-rdr", nil)
	f.other = domain.NewPrincipal(domain.User{ID: "q-u-other", Username: "qother"}, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-oth", nil)
	f.timmy = domain.NewPrincipal(domain.User{ID: "q-u-timmy", Username: "qtimmy"}, []domain.Role{restrRole}, domain.CredentialKindPassword, "c-tmy", nil)
	f.zero = domain.NewPrincipal(domain.User{ID: "q-u-zero", Username: "qzero"}, []domain.Role{restrRole}, domain.CredentialKindPassword, "c-zro", nil)
	return f
}

func seriesIDsOf(items []domain.Series) []string {
	out := make([]string, len(items))
	for i := range items {
		out[i] = items[i].ID
	}
	return out
}

func volumeIDsOf(items []domain.Volume) []string {
	out := make([]string, len(items))
	for i := range items {
		out[i] = items[i].ID
	}
	return out
}

func TestQuery_SeriesFieldMatrixAndStandaloneUnion(t *testing.T) {
	f := seedQueryTestFixture(t)
	ctx := context.Background()
	scope := storage.CatalogueReadScope{Principal: f.reader}

	// Literal LIKE escaping (%, _, \)
	page, err := f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldSummary, domain.OpContains, domain.StringValue(`50%_off\now`)),
	})
	if err != nil {
		t.Fatalf("LIKE escape query: %v", err)
	}
	if !slices.Equal(seriesIDsOf(page.Items), []string{"q-s-alpha"}) || page.TotalCount != 1 {
		t.Fatalf("LIKE escape got ids=%v total=%d", seriesIDsOf(page.Items), page.TotalCount)
	}

	// Exact array element match: 'Action' must NOT match 'Action-Comedy'.
	page, err = f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldGenre, domain.OpEq, domain.StringValue("Action")),
	})
	if err != nil {
		t.Fatalf("genre eq query: %v", err)
	}
	if !slices.Equal(seriesIDsOf(page.Items), []string{"q-s-alpha"}) {
		t.Fatalf("genre eq Action got %v", seriesIDsOf(page.Items))
	}

	// NULL vs empty string on summary: q-s-beta has '', q-s-null has NULL.
	nullPage, err := f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldSummary, domain.OpIsNull, domain.NoValue()),
	})
	if err != nil {
		t.Fatalf("summary is_null: %v", err)
	}
	if !slices.Equal(seriesIDsOf(nullPage.Items), []string{"q-s-null"}) {
		t.Fatalf("summary is_null got %v", seriesIDsOf(nullPage.Items))
	}
	emptyPage, err := f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldSummary, domain.OpEq, domain.StringValue("")),
	})
	if err != nil {
		t.Fatalf("summary eq empty: %v", err)
	}
	if !slices.Equal(seriesIDsOf(emptyPage.Items), []string{"q-s-beta"}) {
		t.Fatalf("summary eq empty got %v", seriesIDsOf(emptyPage.Items))
	}

	// Two-valued NOT on nullable column: NOT (summary = '') includes NULL rows.
	notEmptyPage, err := f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldSummary, domain.OpNe, domain.StringValue("")),
	})
	if err != nil {
		t.Fatalf("summary ne empty: %v", err)
	}
	if !slices.Contains(seriesIDsOf(notEmptyPage.Items), "q-s-null") || slices.Contains(seriesIDsOf(notEmptyPage.Items), "q-s-beta") {
		t.Fatalf("summary ne empty got %v", seriesIDsOf(notEmptyPage.Items))
	}

	// Standalone union projection: series-only publisher IS NULL matches q-s-null and standalones.
	unionPage, err := f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		IncludeStandalones: true,
		Filter: domain.AndExpr(
			domain.LeafExpr(domain.FieldPublisher, domain.OpIsNull, domain.NoValue()),
			domain.LeafExpr(domain.FieldStatus, domain.OpEq, domain.SeriesStatusValue(domain.SeriesStatusEnded)),
		),
	})
	if err != nil {
		t.Fatalf("standalone union filter: %v", err)
	}
	// Natural sort order places "One-Shot Empty Sum" before "One-Shot Hero".
	if !slices.Equal(seriesIDsOf(unionPage.Items), []string{"q-v-stand2", "q-v-stand1"}) || unionPage.TotalCount != 2 {
		t.Fatalf("standalone union got ids=%v total=%d", seriesIDsOf(unionPage.Items), unionPage.TotalCount)
	}

	// Offset past end preserves exact TotalCount.
	pastPage, err := f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		IncludeStandalones: true,
		Limit:              1,
		Offset:             100,
		Filter: domain.AndExpr(
			domain.LeafExpr(domain.FieldPublisher, domain.OpIsNull, domain.NoValue()),
			domain.LeafExpr(domain.FieldStatus, domain.OpEq, domain.SeriesStatusValue(domain.SeriesStatusEnded)),
		),
	})
	if err != nil {
		t.Fatalf("past offset query: %v", err)
	}
	if len(pastPage.Items) != 0 || pastPage.TotalCount != 2 {
		t.Fatalf("past offset got len=%d total=%d, want 0, 2", len(pastPage.Items), pastPage.TotalCount)
	}

	// Invalid filter rejected before SQL.
	_, err = f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldSeriesID, domain.OpEq, domain.IDValue("q-s-alpha")),
	})
	if !errors.Is(err, domain.ErrInvalidQuery) {
		t.Fatalf("cross-target filter err = %v, want ErrInvalidQuery", err)
	}
}

func TestQuery_VolumeFieldsTitleSortOverrideAndCreditPairing(t *testing.T) {
	f := seedQueryTestFixture(t)
	ctx := context.Background()
	scope := storage.CatalogueReadScope{Principal: f.reader}

	// Volume title_sort uses override when non-blank (q-v-a1 -> "Zebra Sort"), else raw title (q-v-b1 -> "Beta Ch 1").
	page, err := f.repo.ListVolumesPaged(ctx, scope, storage.VolumeReadFilter{
		Filter: domain.LeafExpr(domain.FieldTitleSort, domain.OpEq, domain.StringValue("Zebra Sort")),
	})
	if err != nil {
		t.Fatalf("volume title_sort override: %v", err)
	}
	if !slices.Equal(volumeIDsOf(page.Items), []string{"q-v-a1"}) {
		t.Fatalf("got %v, want [q-v-a1]", volumeIDsOf(page.Items))
	}
	page, err = f.repo.ListVolumesPaged(ctx, scope, storage.VolumeReadFilter{
		Filter: domain.LeafExpr(domain.FieldTitleSort, domain.OpEq, domain.StringValue("Beta Ch 1")),
	})
	if err != nil {
		t.Fatalf("volume title_sort fallback: %v", err)
	}
	if !slices.Equal(volumeIDsOf(page.Items), []string{"q-v-b1"}) {
		t.Fatalf("got %v, want [q-v-b1]", volumeIDsOf(page.Items))
	}

	// release_date and float number checks.
	page, err = f.repo.ListVolumesPaged(ctx, scope, storage.VolumeReadFilter{
		Filter: domain.LeafExpr(domain.FieldReleaseDate, domain.OpGe, domain.DateValue("2025-01-01")),
	})
	if err != nil {
		t.Fatalf("volume release_date: %v", err)
	}
	if !slices.Equal(volumeIDsOf(page.Items), []string{"q-v-g1"}) {
		t.Fatalf("release_date got %v, want [q-v-g1]", volumeIDsOf(page.Items))
	}
	page, err = f.repo.ListVolumesPaged(ctx, scope, storage.VolumeReadFilter{
		Filter: domain.LeafExpr(domain.FieldNumber, domain.OpEq, domain.FloatValue(10.5)),
	})
	if err != nil {
		t.Fatalf("volume number: %v", err)
	}
	if !slices.Equal(volumeIDsOf(page.Items), []string{"q-v-stand2"}) {
		t.Fatalf("number got %v, want [q-v-stand2]", volumeIDsOf(page.Items))
	}

	// Credit pairing: (p1, ARTIST) must match ONLY on the same credit row.
	// q-s-alpha has (p1, WRITER) and (p2, ARTIST) on separate rows -> must NOT match!
	roleArtist := domain.CreditRoleArtist
	roleWriter := domain.CreditRoleWriter
	sPage, err := f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldCredit, domain.OpEq, domain.CreditValue(domain.FilterCredit{PersonID: f.p1, Role: &roleArtist})),
	})
	if err != nil {
		t.Fatalf("credit paired query: %v", err)
	}
	if len(sPage.Items) != 0 || sPage.TotalCount != 0 {
		t.Fatalf("credit (p1, ARTIST) matched %v for reader (should be empty)", seriesIDsOf(sPage.Items))
	}

	// Series matches (p2, WRITER) via authorized primary member volume q-v-a2!
	sPage, err = f.repo.ListSeriesPaged(ctx, scope, storage.SeriesReadFilter{
		Filter: domain.LeafExpr(domain.FieldCredit, domain.OpIn, domain.CreditListValue([]domain.FilterCredit{{PersonID: f.p2, Role: &roleWriter}})),
	})
	if err != nil {
		t.Fatalf("credit via primary member: %v", err)
	}
	if !slices.Equal(seriesIDsOf(sPage.Items), []string{"q-s-alpha"}) {
		t.Fatalf("credit (p2, WRITER) got %v, want [q-s-alpha]", seriesIDsOf(sPage.Items))
	}

	// Volume inherits primary series credit (p1, WRITER from q-s-alpha).
	vPage, err := f.repo.ListVolumesPaged(ctx, scope, storage.VolumeReadFilter{
		ExcludeMissing: true,
		Filter:         domain.LeafExpr(domain.FieldCredit, domain.OpEq, domain.CreditValue(domain.FilterCredit{PersonID: f.p1, Role: &roleWriter})),
	})
	if err != nil {
		t.Fatalf("volume inherited credit: %v", err)
	}
	gotVols := volumeIDsOf(vPage.Items)
	slices.Sort(gotVols)
	if !slices.Equal(gotVols, []string{"q-v-a1", "q-v-a2"}) {
		t.Fatalf("volume inherited (p1, WRITER) got %v, want [q-v-a1 q-v-a2]", gotVols)
	}
}
