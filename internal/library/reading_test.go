package library

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func f64Ptr(v float64) *float64 { return &v }

func TestComputeSeriesProgressSummary(t *testing.T) {
	t.Parallel()

	t.Run("empty series", func(t *testing.T) {
		got := computeSeriesProgressSummary(nil)
		if got != (app.SeriesProgressSummary{}) {
			t.Fatalf("got %+v, want zero summary", got)
		}
	})

	t.Run("continuous prefix stops at gap and handles duplicate numberSort", func(t *testing.T) {
		books := []storage.SeriesTrackerBook{
			{VolumeID: "v1", PrimaryPosition: f64Ptr(1), Progress: &domain.ReadingProgress{Completed: true}},
			{VolumeID: "v2a", PrimaryPosition: f64Ptr(2), Progress: &domain.ReadingProgress{Completed: true}},
			{VolumeID: "v2b", PrimaryPosition: f64Ptr(2), Progress: &domain.ReadingProgress{Completed: false}},
			{VolumeID: "v3", PrimaryPosition: f64Ptr(3), Progress: &domain.ReadingProgress{Completed: true}},
			{VolumeID: "v4", PrimaryPosition: f64Ptr(4), Progress: nil},
		}
		got := computeSeriesProgressSummary(books)
		want := app.SeriesProgressSummary{
			BooksCount:                   5,
			BooksReadCount:               3,
			BooksUnreadCount:             1,
			BooksInProgressCount:         1,
			LastReadContinuousNumberSort: 1,
			MaxNumberSort:                4,
		}
		if got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("all unread keeps watermark at zero with max from visible books", func(t *testing.T) {
		books := []storage.SeriesTrackerBook{
			{VolumeID: "v1", PrimaryPosition: f64Ptr(1)},
			{VolumeID: "v5", Number: f64Ptr(5)},
		}
		got := computeSeriesProgressSummary(books)
		want := app.SeriesProgressSummary{
			BooksCount:                   2,
			BooksUnreadCount:             2,
			LastReadContinuousNumberSort: 0,
			MaxNumberSort:                5,
		}
		if got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})

	t.Run("first book incomplete stops watermark at zero even when later books read", func(t *testing.T) {
		books := []storage.SeriesTrackerBook{
			{VolumeID: "v1", PrimaryPosition: f64Ptr(1), Progress: nil},
			{VolumeID: "v2", PrimaryPosition: f64Ptr(2), Progress: &domain.ReadingProgress{Completed: true}},
		}
		got := computeSeriesProgressSummary(books)
		want := app.SeriesProgressSummary{
			BooksCount:                   2,
			BooksReadCount:               1,
			BooksUnreadCount:             1,
			LastReadContinuousNumberSort: 0,
			MaxNumberSort:                2,
		}
		if got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})
}

func TestReadingService_ApplySeriesWatermark_RollbackConcurrencyAndLocatorFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db := testdb.NewMigrated(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("exec failed: %v\n%s", err, sql)
		}
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	user := &domain.User{ID: "u-rs-1", Username: "rsreader", CreatedAt: now, UpdatedAt: now}
	if err := userRepo.CreateUser(ctx, user); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	readerRole, _ := domain.BuiltInRoleByID(domain.RoleReaderID)
	principal := domain.NewPrincipal(*user, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-rs-1", nil)

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-rs', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-rs', 'lib-rs', convert_to('/comics', 'UTF8'), '/comics', '/comics', 'ONLINE')`)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-rs-r', 'restricted', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-rs-r', 'RESTRICT')`, user.ID)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('ser-ok', 'lib-rs', 'OK Series', 'OK Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-rb', 'lib-rs', 'Rollback Series', 'Rollback Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)

	// ser-ok: v1 has valid locator on restricted ast-v1-old and permitted ast-v1-new -> must fall back to ast-v1-new last page.
	//         v2 has valid locator on permitted ast-v2 -> must preserve exact page 7!
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-ok-1', 'lib-rs', 'VOLUME', 1, 'V1', 50, $1, $1),
		('vol-ok-2', 'lib-rs', 'VOLUME', 2, 'V2', 40, $1, $1),
		('vol-rb-1', 'lib-rs', 'VOLUME', 1, 'RB1', 20, $1, $1),
		('vol-rb-2', 'lib-rs', 'VOLUME', 2, 'RB2', 0, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-ok', 'vol-ok-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-ok', 'vol-ok-2', true, 'VOLUME', 2, 'RESOLVER'),
		('ser-rb', 'vol-rb-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-rb', 'vol-rb-2', true, 'VOLUME', 2, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-v1-old', 'vol-ok-1', 'root-rs', convert_to('v1-old.cbz', 'UTF8'), 'v1-old.cbz', 'v1-old.cbz', 100, $1, 'CBZ', 60, $2, $2),
		('ast-v1-new', 'vol-ok-1', 'root-rs', convert_to('v1-new.cbz', 'UTF8'), 'v1-new.cbz', 'v1-new.cbz', 100, $1, 'CBZ', 50, $1, $1),
		('ast-v2', 'vol-ok-2', 'root-rs', convert_to('v2.cbz', 'UTF8'), 'v2.cbz', 'v2.cbz', 100, $1, 'CBZ', 40, $1, $1),
		('ast-rb-1', 'vol-rb-1', 'root-rs', convert_to('rb1.cbz', 'UTF8'), 'rb1.cbz', 'rb1.cbz', 100, $1, 'CBZ', 20, $1, $1),
		('ast-rb-2', 'vol-rb-2', 'root-rs', convert_to('rb2.cbz', 'UTF8'), 'rb2.cbz', 'rb2.cbz', 100, $1, 'CBZ', 0, $1, $1)`, now, now.Add(-time.Hour))
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-v1-old', 'XXH3_64_PARTIAL', '1111111111111111', true, 'SCAN', $1),
		('ast-v1-new', 'XXH3_64_PARTIAL', '2222222222222222', true, 'SCAN', $1),
		('ast-v2', 'XXH3_64_PARTIAL', '3333333333333333', true, 'SCAN', $1),
		('ast-rb-1', 'XXH3_64_PARTIAL', '4444444444444444', true, 'SCAN', $1),
		('ast-rb-2', 'XXH3_64_PARTIAL', '5555555555555555', true, 'SCAN', $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-rs-r', 'ASSET', 'ast-v1-old')`)

	// Seed existing valid locators for v1 (pointing at restricted ast-v1-old, page 10) and v2 (pointing at ast-v2, page 7).
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed, updated_at) VALUES
		($1, 'vol-ok-1', '{"type":"page","page":10,"page_count":60,"asset_id":"ast-v1-old","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"1111111111111111"}}'::jsonb, 0.17, 'KOMGA', false, $2),
		($1, 'vol-ok-2', '{"type":"page","page":7,"page_count":40,"asset_id":"ast-v2","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"3333333333333333"}}'::jsonb, 0.18, 'KOMGA', false, $2)`, user.ID, now)

	transactor := postgres.NewTransactor(db.Pool)
	svc, err := NewReadingService(transactor, transactor, ReadingServiceOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewReadingService: %v", err)
	}

	// 1. Atomic rollback: vol-rb-2 has page_count=0 so watermark 2 must roll back vol-rb-1 and emit 0 events.
	if err := svc.ApplySeriesWatermark(ctx, principal, app.ApplySeriesWatermarkRequest{
		SeriesID:               "ser-rb",
		LastBookNumberSortRead: 2,
		Source:                 "KOMGA",
	}); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("expected ErrConflict for zero-page asset, got %v", err)
	}
	var rbProgCount, rbEvCount int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE volume_id IN ('vol-rb-1', 'vol-rb-2')`).Scan(&rbProgCount)
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id IN ('vol-rb-1', 'vol-rb-2')`).Scan(&rbEvCount)
	if rbProgCount != 0 || rbEvCount != 0 {
		t.Fatalf("expected rollback to leave 0 rows/events, got rows=%d events=%d", rbProgCount, rbEvCount)
	}

	// 2. Concurrent watermark updates serialize cleanly via advisory lock -> exactly 2 progress.updated events.
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range errs {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = svc.ApplySeriesWatermark(ctx, principal, app.ApplySeriesWatermarkRequest{
				SeriesID:               "ser-ok",
				LastBookNumberSortRead: 2,
				Source:                 "KOMGA",
			})
		}(i)
	}
	wg.Wait()
	for i, e := range errs {
		if e != nil {
			t.Fatalf("concurrent watermark[%d] failed: %v", i, e)
		}
	}

	var okEvCount int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id IN ('vol-ok-1', 'vol-ok-2')`).Scan(&okEvCount); err != nil {
		t.Fatalf("count domain_events: %v", err)
	}
	if okEvCount != 2 {
		t.Fatalf("expected exactly 2 progress.updated events across concurrent calls, got %d", okEvCount)
	}

	// 3. Verify v1 fell back to ast-v1-new (page 49, page_count 50) and v2 preserved exact page 7 on ast-v2.
	var v1Asset string
	var v1Page, v1PageCount int
	if err := db.QueryRow(ctx, `SELECT locator->>'asset_id', (locator->>'page')::int, (locator->>'page_count')::int FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-ok-1'`, user.ID).Scan(&v1Asset, &v1Page, &v1PageCount); err != nil {
		t.Fatalf("query vol-ok-1: %v", err)
	}
	if v1Asset != "ast-v1-new" || v1Page != 49 || v1PageCount != 50 {
		t.Fatalf("vol-ok-1 fallback locator = (asset=%s, page=%d, count=%d), want (ast-v1-new, 49, 50)", v1Asset, v1Page, v1PageCount)
	}
	var v2Asset string
	var v2Page, v2PageCount int
	if err := db.QueryRow(ctx, `SELECT locator->>'asset_id', (locator->>'page')::int, (locator->>'page_count')::int FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-ok-2'`, user.ID).Scan(&v2Asset, &v2Page, &v2PageCount); err != nil {
		t.Fatalf("query vol-ok-2: %v", err)
	}
	if v2Asset != "ast-v2" || v2Page != 7 || v2PageCount != 40 {
		t.Fatalf("vol-ok-2 preserved locator = (asset=%s, page=%d, count=%d), want (ast-v2, 7, 40)", v2Asset, v2Page, v2PageCount)
	}
}
