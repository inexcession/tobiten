package library

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func f64Ptr(v float64) *float64 { return &v }

type failingTransactor struct {
	base            storage.Transactor
	failUpsertOnHit int64
	failAppendOnHit int64
	upsertHits      atomic.Int64
	appendHits      atomic.Int64
	errToReturn     error
}

func (f *failingTransactor) WithTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	return f.base.WithTx(ctx, func(tx storage.Tx) error {
		return fn(&failingTx{Tx: tx, parent: f})
	})
}

func (f *failingTransactor) WithReadCommittedTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	return f.base.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		return fn(&failingTx{Tx: tx, parent: f})
	})
}

type failingTx struct {
	storage.Tx
	parent *failingTransactor
}

func (t *failingTx) ReadingProgress() storage.ReadingProgressRepository {
	return &failingProgressRepo{ReadingProgressRepository: t.Tx.ReadingProgress(), parent: t.parent}
}

func (t *failingTx) Events() storage.EventRepository {
	return &failingEventRepo{EventRepository: t.Tx.Events(), parent: t.parent}
}

type failingProgressRepo struct {
	storage.ReadingProgressRepository
	parent *failingTransactor
}

func (r *failingProgressRepo) UpsertReadingProgress(ctx context.Context, progress *domain.ReadingProgress) error {
	if r.parent.failUpsertOnHit > 0 && r.parent.upsertHits.Add(1) == r.parent.failUpsertOnHit {
		return r.parent.errToReturn
	}
	return r.ReadingProgressRepository.UpsertReadingProgress(ctx, progress)
}

type failingEventRepo struct {
	storage.EventRepository
	parent *failingTransactor
}

func (r *failingEventRepo) AppendEvent(ctx context.Context, event *domain.DomainEvent) error {
	if r.parent.failAppendOnHit > 0 && r.parent.appendHits.Add(1) == r.parent.failAppendOnHit {
		return r.parent.errToReturn
	}
	return r.EventRepository.AppendEvent(ctx, event)
}

func assertApproxFloat(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-4 {
		t.Fatalf("%s = %f, want %f", label, got, want)
	}
}

func assertPersistedAndEventMatch(
	ctx context.Context,
	t *testing.T,
	db *testdb.TestDB,
	userID, volumeID, wantAsset, wantDigest string,
	wantPage, wantPageCount int,
	wantProgression float64,
) {
	t.Helper()
	var gotAsset, gotDigestKind, gotDigestVal, gotSource string
	var gotPage, gotPageCount int
	var gotProg float64
	var gotDone bool
	if err := db.QueryRow(ctx, `
		SELECT locator->>'asset_id', locator->'asset_digest'->>'kind', locator->'asset_digest'->>'value',
		       (locator->>'page')::int, (locator->>'page_count')::int, total_progression, completed, source
		FROM reading_progress
		WHERE user_id = $1 AND volume_id = $2`, userID, volumeID,
	).Scan(&gotAsset, &gotDigestKind, &gotDigestVal, &gotPage, &gotPageCount, &gotProg, &gotDone, &gotSource); err != nil {
		t.Fatalf("query reading_progress %s: %v", volumeID, err)
	}
	if !gotDone || gotSource != "KOMGA" || gotAsset != wantAsset || gotDigestKind != string(domain.DigestKindXXH364Partial) || gotDigestVal != wantDigest || gotPage != wantPage || gotPageCount != wantPageCount {
		t.Fatalf("%s row = (asset=%s digest=%s:%s page=%d/%d done=%v src=%s), want (%s XXH3_64_PARTIAL:%s %d/%d true KOMGA)",
			volumeID, gotAsset, gotDigestKind, gotDigestVal, gotPage, gotPageCount, gotDone, gotSource, wantAsset, wantDigest, wantPage, wantPageCount)
	}
	assertApproxFloat(t, volumeID+" row total_progression", gotProg, wantProgression)

	var rawPayload []byte
	var evCount int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = $1`, volumeID).Scan(&evCount); err != nil {
		t.Fatalf("count events %s: %v", volumeID, err)
	}
	if evCount != 1 {
		t.Fatalf("%s progress.updated event count = %d, want 1", volumeID, evCount)
	}
	if err := db.QueryRow(ctx, `SELECT payload FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = $1`, volumeID).Scan(&rawPayload); err != nil {
		t.Fatalf("query event payload %s: %v", volumeID, err)
	}
	var payload domain.ProgressUpdatedPayloadV1
	if err := json.Unmarshal(rawPayload, &payload); err != nil {
		t.Fatalf("unmarshal payload %s: %v", volumeID, err)
	}
	if payload.UserID != userID || payload.VolumeID != volumeID || !payload.Completed || payload.Source != "KOMGA" {
		t.Fatalf("%s event payload mismatch: %+v", volumeID, payload)
	}
	if payload.Locator.AssetID != gotAsset || payload.Locator.AssetDigest == nil || payload.Locator.AssetDigest.Value != gotDigestVal || payload.Locator.Page == nil || *payload.Locator.Page != gotPage || payload.Locator.PageCount == nil || *payload.Locator.PageCount != gotPageCount {
		t.Fatalf("%s event locator %+v does not match persisted row (%s %s %d/%d)", volumeID, payload.Locator, gotAsset, gotDigestVal, gotPage, gotPageCount)
	}
	assertApproxFloat(t, volumeID+" event total_progression", payload.TotalProgression, gotProg)
}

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

func seedReadingServiceFixture(ctx context.Context, t *testing.T, db *testdb.TestDB, now time.Time) *domain.Principal {
	t.Helper()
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
		('ser-ok', 'lib-rs', 'Position Preservation', 'Position Preservation', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-elig', 'lib-rs', 'Asset Eligibility', 'Asset Eligibility', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-rb', 'lib-rs', 'Rollback Series', 'Rollback Series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)

	// ser-ok:
	//   v1: restricted variant ast-v1-old (60p) -> permitted replacement ast-v1-new (50p); saved fraction 0.17 -> page round(0.17*49)=8, fraction 0.17
	//   v2: matching served asset ast-v2 (40p) + matching digest -> retain exact page 7 & fraction 0.18
	//   v3: same asset ast-v3 (40p) but digest changed (old 6666... -> new 7777...) -> translate saved fraction 0.50 -> page round(0.50*39)=20, fraction 0.50
	//   v4: permitted variant ast-v4-old (80p) saved, but preferred_asset_id switched to ast-v4-pref (40p) -> translate fraction 0.25 -> page round(0.25*39)=10, fraction 0.25
	// ser-elig:
	//   e1: preferred zero-page asset + usable permitted alternate (30p) -> included, picks alternate (last page 29)
	//   e2: zero-page CBZ with NO usable alternate sitting between e1 and e3 -> excluded from summary & watermark
	//   e3: preferred digest-less asset + usable permitted alternate (20p) -> included, picks alternate (last page 19), continuous watermark reaches 3!
	// ser-rb:
	//   rb1, rb2: two healthy readable volumes for real Postgres write & outbox rollback checks.
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-ok-1', 'lib-rs', 'VOLUME', 1, 'V1', 50, $1, $1),
		('vol-ok-2', 'lib-rs', 'VOLUME', 2, 'V2', 40, $1, $1),
		('vol-ok-3', 'lib-rs', 'VOLUME', 3, 'V3', 40, $1, $1),
		('vol-ok-4', 'lib-rs', 'VOLUME', 4, 'V4', 40, $1, $1),
		('vol-elig-1', 'lib-rs', 'VOLUME', 1, 'E1', 30, $1, $1),
		('vol-elig-2', 'lib-rs', 'VOLUME', 2, 'E2 Zero Only', 0, $1, $1),
		('vol-elig-3', 'lib-rs', 'VOLUME', 3, 'E3', 20, $1, $1),
		('vol-rb-1', 'lib-rs', 'VOLUME', 1, 'RB1', 20, $1, $1),
		('vol-rb-2', 'lib-rs', 'VOLUME', 2, 'RB2', 20, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-ok', 'vol-ok-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-ok', 'vol-ok-2', true, 'VOLUME', 2, 'RESOLVER'),
		('ser-ok', 'vol-ok-3', true, 'VOLUME', 3, 'RESOLVER'),
		('ser-ok', 'vol-ok-4', true, 'VOLUME', 4, 'RESOLVER'),
		('ser-elig', 'vol-elig-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-elig', 'vol-elig-2', true, 'VOLUME', 2, 'RESOLVER'),
		('ser-elig', 'vol-elig-3', true, 'VOLUME', 3, 'RESOLVER'),
		('ser-rb', 'vol-rb-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-rb', 'vol-rb-2', true, 'VOLUME', 2, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-v1-old', 'vol-ok-1', 'root-rs', convert_to('v1-old.cbz', 'UTF8'), 'v1-old.cbz', 'v1-old.cbz', 100, $1, 'CBZ', 60, $2, $2),
		('ast-v1-new', 'vol-ok-1', 'root-rs', convert_to('v1-new.cbz', 'UTF8'), 'v1-new.cbz', 'v1-new.cbz', 100, $1, 'CBZ', 50, $1, $1),
		('ast-v2', 'vol-ok-2', 'root-rs', convert_to('v2.cbz', 'UTF8'), 'v2.cbz', 'v2.cbz', 100, $1, 'CBZ', 40, $1, $1),
		('ast-v3', 'vol-ok-3', 'root-rs', convert_to('v3.cbz', 'UTF8'), 'v3.cbz', 'v3.cbz', 100, $1, 'CBZ', 40, $1, $1),
		('ast-v4-old', 'vol-ok-4', 'root-rs', convert_to('v4-old.cbz', 'UTF8'), 'v4-old.cbz', 'v4-old.cbz', 100, $1, 'CBZ', 80, $2, $2),
		('ast-v4-pref', 'vol-ok-4', 'root-rs', convert_to('v4-pref.cbz', 'UTF8'), 'v4-pref.cbz', 'v4-pref.cbz', 100, $1, 'CBZ', 40, $1, $1),
		('ast-e1-zero', 'vol-elig-1', 'root-rs', convert_to('e1-zero.cbz', 'UTF8'), 'e1-zero.cbz', 'e1-zero.cbz', 100, $1, 'CBZ', 0, $2, $2),
		('ast-e1-ok', 'vol-elig-1', 'root-rs', convert_to('e1-ok.cbz', 'UTF8'), 'e1-ok.cbz', 'e1-ok.cbz', 100, $1, 'CBZ', 30, $1, $1),
		('ast-e2-zero', 'vol-elig-2', 'root-rs', convert_to('e2-zero.cbz', 'UTF8'), 'e2-zero.cbz', 'e2-zero.cbz', 100, $1, 'CBZ', 0, $1, $1),
		('ast-e3-nodig', 'vol-elig-3', 'root-rs', convert_to('e3-nodig.cbz', 'UTF8'), 'e3-nodig.cbz', 'e3-nodig.cbz', 100, $1, 'CBZ', 20, $2, $2),
		('ast-e3-ok', 'vol-elig-3', 'root-rs', convert_to('e3-ok.cbz', 'UTF8'), 'e3-ok.cbz', 'e3-ok.cbz', 100, $1, 'CBZ', 20, $1, $1),
		('ast-rb-1', 'vol-rb-1', 'root-rs', convert_to('rb1.cbz', 'UTF8'), 'rb1.cbz', 'rb1.cbz', 100, $1, 'CBZ', 20, $1, $1),
		('ast-rb-2', 'vol-rb-2', 'root-rs', convert_to('rb2.cbz', 'UTF8'), 'rb2.cbz', 'rb2.cbz', 100, $1, 'CBZ', 20, $1, $1)`, now, now.Add(-time.Hour))
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-v4-pref' WHERE id = 'vol-ok-4'`)
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-e1-zero' WHERE id = 'vol-elig-1'`)
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-e3-nodig' WHERE id = 'vol-elig-3'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-v1-old', 'XXH3_64_PARTIAL', '1111111111111111', true, 'SCAN', $1),
		('ast-v1-new', 'XXH3_64_PARTIAL', '2222222222222222', true, 'SCAN', $1),
		('ast-v2', 'XXH3_64_PARTIAL', '3333333333333333', true, 'SCAN', $1),
		('ast-v3', 'XXH3_64_PARTIAL', '7777777777777777', true, 'REPACK', $1),
		('ast-v4-old', 'XXH3_64_PARTIAL', '8888888888888888', true, 'SCAN', $1),
		('ast-v4-pref', 'XXH3_64_PARTIAL', '9999999999999999', true, 'SCAN', $1),
		('ast-e1-zero', 'XXH3_64_PARTIAL', 'aaaa000000000001', true, 'SCAN', $1),
		('ast-e1-ok', 'XXH3_64_PARTIAL', 'aaaa000000000002', true, 'SCAN', $1),
		('ast-e2-zero', 'XXH3_64_PARTIAL', 'bbbb000000000001', true, 'SCAN', $1),
		('ast-e3-ok', 'XXH3_64_PARTIAL', 'cccc000000000002', true, 'SCAN', $1),
		('ast-rb-1', 'XXH3_64_PARTIAL', '4444444444444444', true, 'SCAN', $1),
		('ast-rb-2', 'XXH3_64_PARTIAL', '5555555555555555', true, 'SCAN', $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-rs-r', 'ASSET', 'ast-v1-old')`)

	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed, updated_at) VALUES
		($1, 'vol-ok-1', '{"type":"page","page":10,"page_count":60,"asset_id":"ast-v1-old","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"1111111111111111"}}'::jsonb, 0.17, 'KOMGA', false, $2),
		($1, 'vol-ok-2', '{"type":"page","page":7,"page_count":40,"asset_id":"ast-v2","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"3333333333333333"}}'::jsonb, 0.18, 'KOMGA', false, $2),
		($1, 'vol-ok-3', '{"type":"page","page":20,"page_count":40,"asset_id":"ast-v3","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"6666666666666666"}}'::jsonb, 0.50, 'KOMGA', false, $2),
		($1, 'vol-ok-4', '{"type":"page","page":20,"page_count":80,"asset_id":"ast-v4-old","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"8888888888888888"}}'::jsonb, 0.25, 'KOMGA', false, $2)`, user.ID, now)

	return principal
}

func TestReadingService_ApplySeriesWatermark_PositionPreservationEligibilityAndRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db := testdb.NewMigrated(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	principal := seedReadingServiceFixture(ctx, t, db, now)
	transactor := postgres.NewTransactor(db.Pool)

	// 1. Atomic rollback on write failure (2nd upsert fails) and outbox failure (2nd event append fails).
	sentinel := errors.New("injected failure")
	for _, tc := range []struct {
		name string
		tx   *failingTransactor
	}{
		{"write failure", &failingTransactor{base: transactor, failUpsertOnHit: 2, errToReturn: sentinel}},
		{"outbox failure", &failingTransactor{base: transactor, failAppendOnHit: 2, errToReturn: sentinel}},
	} {
		var notified atomic.Int32
		failSvc, err := NewReadingService(tc.tx, transactor, ReadingServiceOptions{Now: func() time.Time { return now }})
		if err != nil {
			t.Fatalf("NewReadingService(%s): %v", tc.name, err)
		}
		failSvc.SetOnEventsAppended(func() { notified.Add(1) })
		if err := failSvc.ApplySeriesWatermark(ctx, principal, app.ApplySeriesWatermarkRequest{
			SeriesID:               "ser-rb",
			LastBookNumberSortRead: 2,
			Source:                 "KOMGA",
		}); !errors.Is(err, sentinel) {
			t.Fatalf("%s: expected injected error, got %v", tc.name, err)
		}
		var rbProgCount, rbEvCount int
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE volume_id IN ('vol-rb-1', 'vol-rb-2')`).Scan(&rbProgCount)
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id IN ('vol-rb-1', 'vol-rb-2')`).Scan(&rbEvCount)
		if rbProgCount != 0 || rbEvCount != 0 || notified.Load() != 0 {
			t.Fatalf("%s rollback leaked state: rows=%d events=%d notified=%d", tc.name, rbProgCount, rbEvCount, notified.Load())
		}
	}

	svc, err := NewReadingService(transactor, transactor, ReadingServiceOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewReadingService: %v", err)
	}

	// 2. Concurrent watermark updates serialize cleanly via advisory lock -> exactly 4 progress.updated events.
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range errs {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = svc.ApplySeriesWatermark(ctx, principal, app.ApplySeriesWatermarkRequest{
				SeriesID:               "ser-ok",
				LastBookNumberSortRead: 4,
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
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id IN ('vol-ok-1', 'vol-ok-2', 'vol-ok-3', 'vol-ok-4')`).Scan(&okEvCount); err != nil {
		t.Fatalf("count domain_events: %v", err)
	}
	if okEvCount != 4 {
		t.Fatalf("expected exactly 4 progress.updated events across concurrent calls, got %d", okEvCount)
	}

	// Assert saved locator, fractional position, completion flag, and matching progress.updated payload for all 4 cases:
	assertPersistedAndEventMatch(ctx, t, db, principal.User.ID, "vol-ok-1", "ast-v1-new", "2222222222222222", 8, 50, 0.17)
	assertPersistedAndEventMatch(ctx, t, db, principal.User.ID, "vol-ok-2", "ast-v2", "3333333333333333", 7, 40, 0.18)
	assertPersistedAndEventMatch(ctx, t, db, principal.User.ID, "vol-ok-3", "ast-v3", "7777777777777777", 20, 40, 0.50)
	assertPersistedAndEventMatch(ctx, t, db, principal.User.ID, "vol-ok-4", "ast-v4-pref", "9999999999999999", 10, 40, 0.25)

	// 3. Unusable CBZ eligibility: summary and watermark share rules, skipping vol-elig-2 and picking usable alternates for e1/e3.
	beforeSum, err := svc.GetSeriesProgressSummary(ctx, principal, "ser-elig")
	if err != nil {
		t.Fatalf("GetSeriesProgressSummary(ser-elig): %v", err)
	}
	wantBefore := app.SeriesProgressSummary{
		BooksCount:                   2,
		BooksUnreadCount:             2,
		LastReadContinuousNumberSort: 0,
		MaxNumberSort:                3,
	}
	if *beforeSum != wantBefore {
		t.Fatalf("ser-elig before summary = %+v, want %+v", *beforeSum, wantBefore)
	}
	if err := svc.ApplySeriesWatermark(ctx, principal, app.ApplySeriesWatermarkRequest{
		SeriesID:               "ser-elig",
		LastBookNumberSortRead: 3,
		Source:                 "KOMGA",
	}); err != nil {
		t.Fatalf("ApplySeriesWatermark(ser-elig): %v", err)
	}
	afterSum, err := svc.GetSeriesProgressSummary(ctx, principal, "ser-elig")
	if err != nil {
		t.Fatalf("GetSeriesProgressSummary(ser-elig after): %v", err)
	}
	wantAfter := app.SeriesProgressSummary{
		BooksCount:                   2,
		BooksReadCount:               2,
		LastReadContinuousNumberSort: 3,
		MaxNumberSort:                3,
	}
	if *afterSum != wantAfter {
		t.Fatalf("ser-elig after summary = %+v, want %+v (continuous watermark must not strand at 1)", *afterSum, wantAfter)
	}
	assertPersistedAndEventMatch(ctx, t, db, principal.User.ID, "vol-elig-1", "ast-e1-ok", "aaaa000000000002", 29, 30, 1.0)
	assertPersistedAndEventMatch(ctx, t, db, principal.User.ID, "vol-elig-3", "ast-e3-ok", "cccc000000000002", 19, 20, 1.0)
	var e2Rows, e2Events int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE volume_id = 'vol-elig-2'`).Scan(&e2Rows)
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = 'vol-elig-2'`).Scan(&e2Events)
	if e2Rows != 0 || e2Events != 0 {
		t.Fatalf("zero-page volume vol-elig-2 leaked progress rows=%d events=%d", e2Rows, e2Events)
	}
}
