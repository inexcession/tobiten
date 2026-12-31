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
	failDeleteOnHit int64
	failAppendOnHit int64
	upsertHits      atomic.Int64
	deleteHits      atomic.Int64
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

func (r *failingProgressRepo) DeleteReadingProgress(ctx context.Context, userID, volumeID string) (bool, error) {
	if r.parent.failDeleteOnHit > 0 && r.parent.deleteHits.Add(1) == r.parent.failDeleteOnHit {
		return false, r.parent.errToReturn
	}
	return r.ReadingProgressRepository.DeleteReadingProgress(ctx, userID, volumeID)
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
		got := computeSeriesProgressSummary(nil, domain.SeriesNumberingContext{})
		if got != (app.SeriesProgressSummary{}) {
			t.Fatalf("got %+v, want zero summary", got)
		}
	})

	t.Run("empty eligible books preserves mixed diagnostics", func(t *testing.T) {
		minCh := 0.0
		got := computeSeriesProgressSummary(nil, domain.SeriesNumberingContext{
			IsMixed:                     true,
			MinChapterPosition:          &minCh,
			HasUnknownRangeVolumes:      true,
			UnknownRangeCount:           1,
			UnknownRangeUnrepresentable: true,
		})
		if got.BooksCount != 0 || !got.HasUnknownRangeVolumes || !got.UnknownRangeUnrepresentable {
			t.Fatalf("got %+v, want zero books with mixed + unrepresentable diagnostics", got)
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
		got := computeSeriesProgressSummary(books, domain.SeriesNumberingContext{})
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
		got := computeSeriesProgressSummary(books, domain.SeriesNumberingContext{})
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
		got := computeSeriesProgressSummary(books, domain.SeriesNumberingContext{})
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

	t.Run("mixed series numbering, unknown-range band, and volume-only partial ranges", func(t *testing.T) {
		srcManual := domain.ChapterRangeSourceManual
		mixedBooks := []storage.SeriesTrackerBook{
			{VolumeID: "v1", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(1), Number: f64Ptr(1), ChapterStart: f64Ptr(1), ChapterEnd: f64Ptr(10), ChapterRangeSource: &srcManual},
			{VolumeID: "v-unk-a", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(2), Number: f64Ptr(2)},
			{VolumeID: "v-unk-b", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(3), Number: f64Ptr(3)},
			{VolumeID: "c11", Kind: domain.VolumeKindChapter, PrimaryPosition: f64Ptr(11), Number: f64Ptr(11)},
		}
		minCh11 := 11.0
		nctx := domain.SeriesNumberingContext{
			IsMixed:                true,
			MinChapterPosition:     &minCh11,
			HasUnknownRangeVolumes: true,
			UnknownRangeCount:      2,
			BandCapacity:           999,
			UnknownRangeRanks:      map[string]int{"v-unk-a": 1, "v-unk-b": 2},
			UnknownRangeVolumeIDs:  []string{"v-unk-a", "v-unk-b"},
		}
		gotMixed := computeSeriesProgressSummary(mixedBooks, nctx)
		if !gotMixed.HasUnknownRangeVolumes || gotMixed.UnknownRangeUnrepresentable || gotMixed.BooksCount != 4 || gotMixed.MaxNumberSort != 11 || gotMixed.LastReadContinuousNumberSort != 0 {
			t.Fatalf("mixed summary = %+v, want representable ambiguous mixed with max=11", gotMixed)
		}

		// Exact 3-decimal values prevent downward rounding and neighbor collisions.
		unkANum := trackerBookNumberSort(mixedBooks[1], nctx)
		unkBNum := trackerBookNumberSort(mixedBooks[2], nctx)
		if unkANum != 0.001 || unkBNum != 0.002 {
			t.Fatalf("unexpected exact 3-decimal values: unkA=%v unkB=%v, want (0.001, 0.002)", unkANum, unkBNum)
		}
		if !needsWatermarkCompletion(mixedBooks[1], nctx, 0.001) || needsWatermarkCompletion(mixedBooks[2], nctx, 0.001) {
			t.Fatalf("watermark 0.001 should complete only unk-a, not unk-b")
		}
		mixedBooks[1].Progress = &domain.ReadingProgress{Completed: true}
		gotAfterUnkA := computeSeriesProgressSummary(mixedBooks, nctx)
		if gotAfterUnkA.LastReadContinuousNumberSort != 0.001 || gotAfterUnkA.BooksReadCount != 1 || gotAfterUnkA.BooksUnreadCount != 3 {
			t.Fatalf("after completing v-unk-a = %+v, want continuous=0.001 read=1 unread=3", gotAfterUnkA)
		}

		// Precomputed repository context with a missing chapter not present in books keeps mixed semantics.
		minCh10 := 10.0
		precomputed := domain.SeriesNumberingContext{
			IsMixed:                true,
			MinChapterPosition:     &minCh10,
			HasUnknownRangeVolumes: true,
			UnknownRangeCount:      2,
			BandCapacity:           999,
			UnknownRangeRanks:      map[string]int{"mv1": 1, "mv2": 2},
			UnknownRangeVolumeIDs:  []string{"mv1", "mv2"},
		}
		missingChBooks := []storage.SeriesTrackerBook{
			{VolumeID: "mv1", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(1), Number: f64Ptr(1), UnknownRangeRank: 1},
			{VolumeID: "mv2", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(2), Number: f64Ptr(2), UnknownRangeRank: 2},
		}
		gotMissing := computeSeriesProgressSummary(missingChBooks, precomputed)
		if !gotMissing.HasUnknownRangeVolumes || gotMissing.MaxNumberSort != 0.002 {
			t.Fatalf("missing-chapter tracker summary = %+v, want mixed max=0.002", gotMissing)
		}
		if !needsWatermarkCompletion(missingChBooks[0], precomputed, 0.001) || needsWatermarkCompletion(missingChBooks[1], precomputed, 0.001) {
			t.Fatalf("missing-chapter watermark 0.001 should complete mv1 only")
		}

		// Chapter at 0 marks unknown-range band unrepresentable so initial PUT 0.0 skips BOTH volume and chapter 0.
		minCh0 := 0.0
		zCtx := domain.SeriesNumberingContext{
			IsMixed:                     true,
			MinChapterPosition:          &minCh0,
			HasUnknownRangeVolumes:      true,
			UnknownRangeCount:           1,
			BandCapacity:                domain.UnknownRangeBandCapacity(&minCh0),
			UnknownRangeUnrepresentable: true,
			UnknownRangeRanks:           map[string]int{"z-unk": 1},
			UnknownRangeVolumeIDs:       []string{"z-unk"},
		}
		zeroBooks := []storage.SeriesTrackerBook{
			{VolumeID: "z-unk", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(1), Number: f64Ptr(1), UnknownRangeRank: 1},
			{VolumeID: "z-c0", Kind: domain.VolumeKindChapter, PrimaryPosition: f64Ptr(0), Number: f64Ptr(0)},
		}
		if needsWatermarkCompletion(zeroBooks[0], zCtx, 0.0) || needsWatermarkCompletion(zeroBooks[1], zCtx, 0.0) || needsWatermarkCompletion(zeroBooks[0], zCtx, 0.5) {
			t.Fatalf("initial PUT 0.0 must skip both unrepresentable volume and chapter 0, and 0.5 must skip unrepresentable volume")
		}
		gotZeroSum := computeSeriesProgressSummary(zeroBooks, zCtx)
		if !gotZeroSum.UnknownRangeUnrepresentable {
			t.Fatalf("expected summary.UnknownRangeUnrepresentable=true, got %+v", gotZeroSum)
		}

		// Chapter at 0.0014 leaves zero slots below its client-converted 0.001, avoiding collision.
		minCh0014 := 0.0014
		fracCap := domain.UnknownRangeBandCapacity(&minCh0014)
		fCtx := domain.SeriesNumberingContext{
			IsMixed:                     true,
			MinChapterPosition:          &minCh0014,
			HasUnknownRangeVolumes:      true,
			UnknownRangeCount:           1,
			BandCapacity:                fracCap,
			UnknownRangeUnrepresentable: fracCap <= 0,
			UnknownRangeRanks:           map[string]int{"f-unk": 1},
			UnknownRangeVolumeIDs:       []string{"f-unk"},
		}
		fracBooks := []storage.SeriesTrackerBook{
			{VolumeID: "f-unk", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(1), Number: f64Ptr(1), UnknownRangeRank: 1},
			{VolumeID: "f-c", Kind: domain.VolumeKindChapter, PrimaryPosition: f64Ptr(0.0014), Number: f64Ptr(0.0014)},
		}
		if !fCtx.UnknownRangeUnrepresentable || needsWatermarkCompletion(fracBooks[0], fCtx, 0.001) {
			t.Fatalf("chapter 0.0014 must mark unknown volume unrepresentable and skip PUT 0.001, ctx=%+v", fCtx)
		}

		// Volume-only series with coverage on some volumes remains non-mixed with ordinary positions.
		volOnlyPartial := []storage.SeriesTrackerBook{
			{VolumeID: "v1", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(1), ChapterStart: f64Ptr(1), ChapterEnd: f64Ptr(10), ChapterRangeSource: &srcManual},
			{VolumeID: "v2", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(2)},
			{VolumeID: "v5", Kind: domain.VolumeKindVolume, PrimaryPosition: f64Ptr(5)},
		}
		gotVolOnly := computeSeriesProgressSummary(volOnlyPartial, domain.SeriesNumberingContext{})
		if gotVolOnly.HasUnknownRangeVolumes || gotVolOnly.MaxNumberSort != 5 {
			t.Fatalf("volume-only partial summary = %+v, want non-ambiguous with max=5", gotVolOnly)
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

func TestReadingService_PerBookLifecyclePreferenceRollbackAndOverlap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := testdb.NewMigrated(t)
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("exec failed: %v\n%s", err, sql)
		}
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	u1 := &domain.User{ID: "u-pb-1", Username: "pbreader1", CreatedAt: now, UpdatedAt: now}
	u2 := &domain.User{ID: "u-pb-2", Username: "pbreader2", CreatedAt: now, UpdatedAt: now}
	if err := userRepo.CreateUser(ctx, u1); err != nil {
		t.Fatalf("CreateUser u1: %v", err)
	}
	if err := userRepo.CreateUser(ctx, u2); err != nil {
		t.Fatalf("CreateUser u2: %v", err)
	}
	readerRole, _ := domain.BuiltInRoleByID(domain.RoleReaderID)
	p1 := domain.NewPrincipal(*u1, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-pb-1", nil)
	p2 := domain.NewPrincipal(*u2, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-pb-2", nil)

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-pb', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-pb', 'lib-pb', convert_to('/comics', 'UTF8'), '/comics', '/comics', 'ONLINE')`)
	mustExec(`INSERT INTO labels (id, name, scope) VALUES ('lbl-pb-r', 'restricted', 'SERVER')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-pb-r', 'RESTRICT')`, u1.ID)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-pb', 'lib-pb', 'Per Book', 'Per Book', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-pb-1', 'lib-pb', 'VOLUME', 1, 'PB1', 40, $1, $1),
		('vol-pb-2', 'lib-pb', 'VOLUME', 2, 'PB2', 20, $1, $1),
		('vol-pb-zero', 'lib-pb', 'VOLUME', 3, 'PB Zero', 0, $1, $1),
		('vol-pb-ar', 'lib-pb', 'VOLUME', 4, 'PB Restricted Only', 10, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-pb', 'vol-pb-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-pb', 'vol-pb-2', true, 'VOLUME', 2, 'RESOLVER'),
		('ser-pb', 'vol-pb-zero', true, 'VOLUME', 3, 'RESOLVER'),
		('ser-pb', 'vol-pb-ar', true, 'VOLUME', 4, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-pb-old', 'vol-pb-1', 'root-pb', convert_to('pb1-old.cbz', 'UTF8'), 'pb1-old.cbz', 'pb1-old.cbz', 100, $1, 'CBZ', 40, $2, $2),
		('ast-pb-new', 'vol-pb-1', 'root-pb', convert_to('pb1-new.cbz', 'UTF8'), 'pb1-new.cbz', 'pb1-new.cbz', 100, $1, 'CBZ', 80, $1, $1),
		('ast-pb-2', 'vol-pb-2', 'root-pb', convert_to('pb2.cbz', 'UTF8'), 'pb2.cbz', 'pb2.cbz', 100, $1, 'CBZ', 20, $1, $1),
		('ast-pb-zero', 'vol-pb-zero', 'root-pb', convert_to('pb-zero.cbz', 'UTF8'), 'pb-zero.cbz', 'pb-zero.cbz', 100, $1, 'CBZ', 0, $1, $1),
		('ast-pb-ar', 'vol-pb-ar', 'root-pb', convert_to('pb-ar.cbz', 'UTF8'), 'pb-ar.cbz', 'pb-ar.cbz', 100, $1, 'CBZ', 10, $1, $1)`, now, now.Add(-time.Hour))
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-pb-old', 'XXH3_64_PARTIAL', '1111000000000001', true, 'SCAN', $1),
		('ast-pb-new', 'XXH3_64_PARTIAL', '2222000000000002', true, 'SCAN', $1),
		('ast-pb-2', 'XXH3_64_PARTIAL', '3333000000000003', true, 'SCAN', $1),
		('ast-pb-zero', 'XXH3_64_PARTIAL', '4444000000000004', true, 'SCAN', $1),
		('ast-pb-ar', 'XXH3_64_PARTIAL', '5555000000000005', true, 'SCAN', $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-pb-r', 'ASSET', 'ast-pb-ar')`)

	transactor := postgres.NewTransactor(db.Pool)
	svc, err := NewReadingService(transactor, transactor, ReadingServiceOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewReadingService: %v", err)
	}

	countEvents := func(volID string) int {
		t.Helper()
		var n int
		if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = $1`, volID).Scan(&n); err != nil {
			t.Fatalf("count events %s: %v", volID, err)
		}
		return n
	}

	// 1. First, middle, last page exact round-trips on oldest asset (ast-pb-old, 40p).
	for _, tc := range []struct {
		page int
		done bool
		prog float64
	}{
		{0, false, 0.0},
		{10, false, 10.0 / 39.0},
		{39, true, 1.0},
	} {
		done := tc.done
		got, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
			VolumeID:  "vol-pb-1",
			Completed: &done,
			Locator:   app.Locator{Type: "page", Page: tc.page},
			Source:    "KOMGA",
		})
		if err != nil {
			t.Fatalf("UpdateProgress page=%d: %v", tc.page, err)
		}
		if got.Locator.AssetID != "ast-pb-old" || got.Locator.Page != tc.page || got.Locator.PageCount != 40 || got.Completed != tc.done {
			t.Fatalf("UpdateProgress page=%d got %+v", tc.page, got)
		}
		assertApproxFloat(t, "total_progression", got.TotalProgression, tc.prog)

		readBack, err := svc.GetProgress(ctx, p1, "vol-pb-1")
		if err != nil {
			t.Fatalf("GetProgress page=%d: %v", tc.page, err)
		}
		if readBack.Locator.AssetID != "ast-pb-old" || readBack.Locator.Page != tc.page || readBack.Completed != tc.done {
			t.Fatalf("GetProgress mismatch for page=%d: %+v", tc.page, readBack)
		}
	}
	if got := countEvents("vol-pb-1"); got != 3 {
		t.Fatalf("expected 3 events after 3 distinct page writes, got %d", got)
	}

	// Retry last page is a no-op (no duplicate event).
	tDone := true
	if _, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
		VolumeID:  "vol-pb-1",
		Completed: &tDone,
		Locator:   app.Locator{Type: "page", Page: 39},
		Source:    "KOMGA",
	}); err != nil {
		t.Fatalf("retry UpdateProgress: %v", err)
	}
	if got := countEvents("vol-pb-1"); got != 3 {
		t.Fatalf("expected retry to emit 0 events, got total %d", got)
	}

	// Out-of-range page rejected; restricted-only -> ErrNotFound; zero-page -> ErrConflict.
	if _, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
		VolumeID: "vol-pb-1",
		Locator:  app.Locator{Type: "page", Page: 40},
		Source:   "KOMGA",
	}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("out-of-range page = %v, want ErrInvalidInput", err)
	}
	if _, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
		VolumeID: "vol-pb-ar",
		Locator:  app.Locator{Type: "page", Page: 0},
		Source:   "KOMGA",
	}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("restricted-only volume = %v, want ErrNotFound", err)
	}
	if _, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
		VolumeID: "vol-pb-zero",
		Locator:  app.Locator{Type: "page", Page: 0},
		Source:   "KOMGA",
	}); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("zero-page volume = %v, want ErrConflict", err)
	}

	// 2. Set page 10 (10/39 ≈ 0.2564) with explicit completed=true, then verify page-only completion rules:
	//    - omitted completed on earlier page (10 < 39) clears completion to false
	//    - omitted completed on final page (39 == 39) sets completion to true
	tTrue := true
	if _, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
		VolumeID:  "vol-pb-1",
		Completed: &tTrue,
		Locator:   app.Locator{Type: "page", Page: 10},
		Source:    "KOMGA",
	}); err != nil {
		t.Fatalf("UpdateProgress explicit completed=true: %v", err)
	}
	pageOnlyEarly, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
		VolumeID: "vol-pb-1",
		Locator:  app.Locator{Type: "page", Page: 10},
		Source:   "KOMGA",
	})
	if err != nil {
		t.Fatalf("UpdateProgress page-only earlier page: %v", err)
	}
	if pageOnlyEarly.Completed {
		t.Fatalf("expected earlier page-only update to set completed=false, got %+v", pageOnlyEarly)
	}
	pageOnlyLast, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
		VolumeID: "vol-pb-1",
		Locator:  app.Locator{Type: "page", Page: 39},
		Source:   "KOMGA",
	})
	if err != nil {
		t.Fatalf("UpdateProgress page-only last page: %v", err)
	}
	if !pageOnlyLast.Completed {
		t.Fatalf("expected final page-only update to set completed=true, got %+v", pageOnlyLast)
	}
	// Restore page 10 with explicit completed=true for the variant-translation checks below.
	if _, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
		VolumeID:  "vol-pb-1",
		Completed: &tTrue,
		Locator:   app.Locator{Type: "page", Page: 10},
		Source:    "KOMGA",
	}); err != nil {
		t.Fatalf("UpdateProgress restore page 10 completed=true: %v", err)
	}
	evBeforeRead := countEvents("vol-pb-1")

	// Manual preference switches served variant to ast-pb-new (80p); GetProgress translates approximately
	// without mutating DB row or emitting events.
	mustExec(`UPDATE volumes SET preferred_asset_id = 'ast-pb-new' WHERE id = 'vol-pb-1'`)
	approx, err := svc.GetProgress(ctx, p1, "vol-pb-1")
	if err != nil {
		t.Fatalf("GetProgress after preferred switch: %v", err)
	}
	wantApprox := domain.PageForFraction(10.0/39.0, 80)
	if approx.Locator.AssetID != "ast-pb-new" || approx.Locator.PageCount != 80 || approx.Locator.Page != wantApprox || !approx.Completed {
		t.Fatalf("approx after preferred switch = %+v, want asset=ast-pb-new page=%d/80 completed=true", approx, wantApprox)
	}
	if countEvents("vol-pb-1") != evBeforeRead {
		t.Fatalf("GetProgress emitted event during readback")
	}
	var dbAsset string
	_ = db.QueryRow(ctx, `SELECT locator->>'asset_id' FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-pb-1'`, u1.ID).Scan(&dbAsset)
	if dbAsset != "ast-pb-old" {
		t.Fatalf("GetProgress mutated DB locator asset_id to %q, want ast-pb-old", dbAsset)
	}

	// Restricting ast-pb-old keeps preferred ast-pb-new; clearing preferred still selects ast-pb-new and never leaks ast-pb-old.
	mustExec(`UPDATE volumes SET preferred_asset_id = NULL WHERE id = 'vol-pb-1'`)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-pb-r', 'ASSET', 'ast-pb-old')`)
	afterRestrict, err := svc.GetProgress(ctx, p1, "vol-pb-1")
	if err != nil {
		t.Fatalf("GetProgress after restrict: %v", err)
	}
	if afterRestrict.Locator.AssetID != "ast-pb-new" || afterRestrict.Locator.Page != wantApprox || !afterRestrict.Completed {
		t.Fatalf("afterRestrict = %+v, want asset=ast-pb-new page=%d completed=true", afterRestrict, wantApprox)
	}
	// Replace digest on ast-pb-new after explicit write against ast-pb-new -> new digest triggers approximate readback.
	if _, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
		VolumeID:  "vol-pb-1",
		Completed: &tTrue,
		Locator:   app.Locator{Type: "page", Page: 20},
		Source:    "KOMGA",
	}); err != nil {
		t.Fatalf("UpdateProgress on ast-pb-new: %v", err)
	}
	mustExec(`UPDATE asset_digests SET is_current = FALSE WHERE asset_id = 'ast-pb-new'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ('ast-pb-new', 'XXH3_64_PARTIAL', '9999000000000009', true, 'REPACK', $1)`, now.Add(time.Minute))
	evBeforeDigestRead := countEvents("vol-pb-1")
	afterDigest, err := svc.GetProgress(ctx, p1, "vol-pb-1")
	if err != nil {
		t.Fatalf("GetProgress after digest change: %v", err)
	}
	if afterDigest.Locator.AssetID != "ast-pb-new" || afterDigest.Locator.AssetDigest != "XXH3_64_PARTIAL:9999000000000009" || !afterDigest.Completed {
		t.Fatalf("afterDigest = %+v", afterDigest)
	}
	if countEvents("vol-pb-1") != evBeforeDigestRead {
		t.Fatalf("GetProgress after digest change emitted event")
	}

	// 3. Rollback on UpdateProgress and MarkAsUnread failures.
	sentinel := errors.New("boom")
	for _, tc := range []struct {
		name string
		tx   *failingTransactor
		op   func(s *ReadingService) error
	}{
		{
			name: "UpdateProgress upsert failure",
			tx:   &failingTransactor{base: transactor, failUpsertOnHit: 1, errToReturn: sentinel},
			op: func(s *ReadingService) error {
				_, err := s.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
					VolumeID: "vol-pb-2",
					Locator:  app.Locator{Type: "page", Page: 5},
					Source:   "KOMGA",
				})
				return err
			},
		},
		{
			name: "UpdateProgress outbox failure",
			tx:   &failingTransactor{base: transactor, failAppendOnHit: 1, errToReturn: sentinel},
			op: func(s *ReadingService) error {
				_, err := s.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
					VolumeID: "vol-pb-2",
					Locator:  app.Locator{Type: "page", Page: 5},
					Source:   "KOMGA",
				})
				return err
			},
		},
	} {
		var notified atomic.Int32
		failSvc, err := NewReadingService(tc.tx, transactor, ReadingServiceOptions{Now: func() time.Time { return now }})
		if err != nil {
			t.Fatalf("NewReadingService(%s): %v", tc.name, err)
		}
		failSvc.SetOnEventsAppended(func() { notified.Add(1) })
		if err := tc.op(failSvc); !errors.Is(err, sentinel) {
			t.Fatalf("%s = %v, want sentinel", tc.name, err)
		}
		var rows int
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE volume_id = 'vol-pb-2'`).Scan(&rows)
		if rows != 0 || countEvents("vol-pb-2") != 0 || notified.Load() != 0 {
			t.Fatalf("%s leaked state: rows=%d events=%d notified=%d", tc.name, rows, countEvents("vol-pb-2"), notified.Load())
		}
	}

	// MarkAsRead + MarkAsUnread rollback tests on vol-pb-2.
	if _, err := svc.MarkAsRead(ctx, p1, "vol-pb-2"); err != nil {
		t.Fatalf("MarkAsRead vol-pb-2: %v", err)
	}
	// Other reader's row on vol-pb-2 stays untouched.
	if _, err := svc.UpdateProgress(ctx, p2, app.UpdateProgressRequest{
		VolumeID: "vol-pb-2",
		Locator:  app.Locator{Type: "page", Page: 3},
		Source:   "KOMGA",
	}); err != nil {
		t.Fatalf("u2 UpdateProgress vol-pb-2: %v", err)
	}
	for _, tc := range []struct {
		name string
		tx   *failingTransactor
	}{
		{"MarkAsUnread delete failure", &failingTransactor{base: transactor, failDeleteOnHit: 1, errToReturn: sentinel}},
		{"MarkAsUnread outbox failure", &failingTransactor{base: transactor, failAppendOnHit: 1, errToReturn: sentinel}},
	} {
		var notified atomic.Int32
		failSvc, err := NewReadingService(tc.tx, transactor, ReadingServiceOptions{Now: func() time.Time { return now }})
		if err != nil {
			t.Fatalf("NewReadingService(%s): %v", tc.name, err)
		}
		failSvc.SetOnEventsAppended(func() { notified.Add(1) })
		if err := failSvc.MarkAsUnread(ctx, p1, "vol-pb-2"); !errors.Is(err, sentinel) {
			t.Fatalf("%s = %v, want sentinel", tc.name, err)
		}
		var rows int
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-pb-2'`, u1.ID).Scan(&rows)
		if rows != 1 || countEvents("vol-pb-2") != 2 || notified.Load() != 0 {
			t.Fatalf("%s leaked state: rows=%d events=%d notified=%d", tc.name, rows, countEvents("vol-pb-2"), notified.Load())
		}
	}

	// Valid MarkAsUnreadWithSource removes only p1's row and emits 1 KOMGA event; retry emits 0.
	if err := svc.MarkAsUnreadWithSource(ctx, p1, "vol-pb-2", "KOMGA"); err != nil {
		t.Fatalf("MarkAsUnreadWithSource vol-pb-2: %v", err)
	}
	if err := svc.MarkAsUnreadWithSource(ctx, p1, "vol-pb-2", "KOMGA"); err != nil {
		t.Fatalf("retry MarkAsUnreadWithSource vol-pb-2: %v", err)
	}
	if countEvents("vol-pb-2") != 3 {
		t.Fatalf("expected 3 events on vol-pb-2 (p1 read, p2 page 3, p1 unread), got %d", countEvents("vol-pb-2"))
	}
	var unreadSrc string
	if err := db.QueryRow(ctx, `SELECT payload->>'source' FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-pb-2' ORDER BY id DESC LIMIT 1`).Scan(&unreadSrc); err != nil {
		t.Fatalf("query unread event source: %v", err)
	}
	if unreadSrc != "KOMGA" {
		t.Fatalf("unread event source = %q, want KOMGA", unreadSrc)
	}
	if p2Prog, err := svc.GetProgress(ctx, p2, "vol-pb-2"); err != nil || p2Prog.Locator.Page != 3 {
		t.Fatalf("p2 progress disturbed: (%+v, %v)", p2Prog, err)
	}

	// 4. Overlapping per-book UpdateProgress + series watermark serialize cleanly on (user, series).
	var wg sync.WaitGroup
	errCh := make(chan error, 6)
	for range 3 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, err := svc.UpdateProgress(ctx, p1, app.UpdateProgressRequest{
				VolumeID: "vol-pb-2",
				Locator:  app.Locator{Type: "page", Page: 4},
				Source:   "KOMGA",
			})
			errCh <- err
		}()
		go func() {
			defer wg.Done()
			errCh <- svc.ApplySeriesWatermark(ctx, p1, app.ApplySeriesWatermarkRequest{
				SeriesID:               "ser-pb",
				LastBookNumberSortRead: 2,
				Source:                 "KOMGA",
			})
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		if e != nil {
			t.Fatalf("concurrent overlap failed: %v", e)
		}
	}
	var finalPage int
	var finalDone bool
	var finalProg float64
	if err := db.QueryRow(ctx, `SELECT (locator->>'page')::int, completed, total_progression FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-pb-2'`, u1.ID).Scan(&finalPage, &finalDone, &finalProg); err != nil {
		t.Fatalf("query final vol-pb-2: %v", err)
	}
	// Under Komga page-only completion rules, every valid serial order of page=4 (completed=nil -> false)
	// and watermark=2 (completed=true) must end on page 4 with its matching fraction; only completed varies by order.
	if finalPage != 4 {
		t.Fatalf("final vol-pb-2 page = %d (completed=%v prog=%f), want page=4 in every valid serial order", finalPage, finalDone, finalProg)
	}
	assertApproxFloat(t, "final vol-pb-2 total_progression", finalProg, 4.0/19.0)
	var lastEvPage int
	var lastEvDone bool
	var lastEvProg float64
	if err := db.QueryRow(ctx, `
		SELECT (payload->'locator'->>'page')::int, (payload->>'completed')::bool, (payload->>'total_progression')::float8
		FROM domain_events
		WHERE kind = 'progress.updated' AND aggregate_id = 'vol-pb-2' AND payload->>'user_id' = $1
		ORDER BY id DESC LIMIT 1`, u1.ID,
	).Scan(&lastEvPage, &lastEvDone, &lastEvProg); err != nil {
		t.Fatalf("query last event vol-pb-2: %v", err)
	}
	if lastEvPage != finalPage || lastEvDone != finalDone {
		t.Fatalf("last event (%d, %v) disagrees with final row (%d, %v)", lastEvPage, lastEvDone, finalPage, finalDone)
	}
	assertApproxFloat(t, "last event total_progression", lastEvProg, finalProg)
}

type hookTransactor struct {
	base           storage.Transactor
	onVolumeLock   func(userID, volumeID string)
	onAfterVolLock func(userID, volumeID string)
	onAfterUpsert  func(volID string)
}

func (h *hookTransactor) WithTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	return h.base.WithTx(ctx, func(tx storage.Tx) error {
		return fn(&hookTx{Tx: tx, parent: h})
	})
}

func (h *hookTransactor) WithReadCommittedTx(ctx context.Context, fn func(tx storage.Tx) error) error {
	return h.base.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		return fn(&hookTx{Tx: tx, parent: h})
	})
}

type hookTx struct {
	storage.Tx
	parent *hookTransactor
}

func (t *hookTx) ReadingProgress() storage.ReadingProgressRepository {
	return &hookProgressRepo{ReadingProgressRepository: t.Tx.ReadingProgress(), parent: t.parent}
}

type hookProgressRepo struct {
	storage.ReadingProgressRepository
	parent *hookTransactor
}

func (r *hookProgressRepo) AcquireUserVolumeProgressLock(ctx context.Context, userID, volumeID string) error {
	if r.parent.onVolumeLock != nil {
		r.parent.onVolumeLock(userID, volumeID)
	}
	err := r.ReadingProgressRepository.AcquireUserVolumeProgressLock(ctx, userID, volumeID)
	if err == nil && r.parent.onAfterVolLock != nil {
		r.parent.onAfterVolLock(userID, volumeID)
	}
	return err
}

func (r *hookProgressRepo) UpsertReadingProgress(ctx context.Context, progress *domain.ReadingProgress) error {
	err := r.ReadingProgressRepository.UpsertReadingProgress(ctx, progress)
	if err == nil && r.parent.onAfterUpsert != nil {
		r.parent.onAfterUpsert(progress.VolumeID)
	}
	return err
}

func TestReadingService_OverlapAcrossPrimaryMembershipMove(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := testdb.NewMigrated(t)
	now := time.Date(2026, 12, 21, 13, 0, 0, 0, time.UTC)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("exec failed: %v\n%s", err, sql)
		}
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	u := &domain.User{ID: "u-mv", Username: "mvreader", CreatedAt: now, UpdatedAt: now}
	if err := userRepo.CreateUser(ctx, u); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	readerRole, _ := domain.BuiltInRoleByID(domain.RoleReaderID)
	p := domain.NewPrincipal(*u, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-mv", nil)

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-mv', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-mv', 'lib-mv', convert_to('/comics', 'UTF8'), '/comics', '/comics', 'ONLINE')`)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES
		('ser-mv-a', 'lib-mv', 'Series A', 'Series A', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1),
		('ser-mv-b', 'lib-mv', 'Series B', 'Series B', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES ('vol-mv', 'lib-mv', 'VOLUME', 1, 'MV1', 20, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-mv-a', 'vol-mv', true, 'VOLUME', 1, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES ('ast-mv', 'vol-mv', 'root-mv', convert_to('mv.cbz', 'UTF8'), 'mv.cbz', 'mv.cbz', 100, $1, 'CBZ', 20, $1, $1)`, now)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES ('ast-mv', 'XXH3_64_PARTIAL', '1234567890abcdef', true, 'SCAN', $1)`, now)

	baseTx := postgres.NewTransactor(db.Pool)

	// Scenario 1: UpdateProgress acquires (u, vol-mv) while vol-mv is in ser-mv-a.
	// Before UpdateProgress commits, rescan moves vol-mv to ser-mv-b and ApplySeriesWatermark(ser-mv-b) starts.
	// Because both serialize on (u, vol-mv), watermark waits for UpdateProgress and preserves page 3 while marking completed=true.
	pbLocked := make(chan struct{})
	releasePB := make(chan struct{})
	wmEntered := make(chan struct{})
	pbTx := &hookTransactor{
		base: baseTx,
		onAfterVolLock: func(_, volID string) {
			if volID == "vol-mv" {
				close(pbLocked)
				<-releasePB
			}
		},
	}
	wmTx := &hookTransactor{
		base: baseTx,
		onVolumeLock: func(_, volID string) {
			if volID == "vol-mv" {
				close(wmEntered)
			}
		},
	}
	pbSvc, err := NewReadingService(pbTx, baseTx, ReadingServiceOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewReadingService pb: %v", err)
	}
	wmSvc, err := NewReadingService(wmTx, baseTx, ReadingServiceOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewReadingService wm: %v", err)
	}

	pbErr := make(chan error, 1)
	go func() {
		_, err := pbSvc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
			VolumeID: "vol-mv",
			Locator:  app.Locator{Type: "page", Page: 3},
			Source:   "KOMGA",
		})
		pbErr <- err
	}()
	<-pbLocked

	// Simulate rescan changing primary membership from ser-mv-a to ser-mv-b.
	mustExec(`DELETE FROM series_memberships WHERE volume_id = 'vol-mv'`)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-mv-b', 'vol-mv', true, 'VOLUME', 1, 'RESOLVER')`)

	wmErr := make(chan error, 1)
	go func() {
		wmErr <- wmSvc.ApplySeriesWatermark(ctx, p, app.ApplySeriesWatermarkRequest{
			SeriesID:               "ser-mv-b",
			LastBookNumberSortRead: 1,
			Source:                 "KOMGA",
		})
	}()
	<-wmEntered
	// Give the watermark goroutine time to block on pg_advisory_xact_lock, then release per-book update.
	time.Sleep(50 * time.Millisecond)
	close(releasePB)

	if err := <-pbErr; err != nil {
		t.Fatalf("UpdateProgress during move: %v", err)
	}
	if err := <-wmErr; err != nil {
		t.Fatalf("ApplySeriesWatermark(ser-mv-b) during move: %v", err)
	}

	var gotPage int
	var gotDone bool
	var gotProg float64
	if err := db.QueryRow(ctx, `SELECT (locator->>'page')::int, completed, total_progression FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-mv'`, u.ID).Scan(&gotPage, &gotDone, &gotProg); err != nil {
		t.Fatalf("query final row: %v", err)
	}
	if !gotDone || gotPage != 3 {
		t.Fatalf("final row = (page=%d, completed=%v), want (page=3, completed=true) preserving per-book position", gotPage, gotDone)
	}
	assertApproxFloat(t, "final total_progression", gotProg, 3.0/19.0)

	// Verify exactly 2 progress.updated events in serial order: page 3 incomplete, then page 3 completed.
	rows, err := db.Query(ctx, `SELECT (payload->'locator'->>'page')::int, (payload->>'completed')::bool FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-mv' ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("query events: %v", err)
	}
	defer rows.Close()
	type evSummary struct {
		page int
		done bool
	}
	var evs []evSummary
	for rows.Next() {
		var s evSummary
		if err := rows.Scan(&s.page, &s.done); err != nil {
			t.Fatalf("scan event: %v", err)
		}
		evs = append(evs, s)
	}
	if len(evs) != 2 || evs[0] != (evSummary{3, false}) || evs[1] != (evSummary{3, true}) {
		t.Fatalf("events = %+v, want [{3 false} {3 true}]", evs)
	}

	// Scenario 2: ApplySeriesWatermark(ser-mv-b) reads vol-mv, pauses before volume lock while rescan moves vol-mv back to ser-mv-a.
	// Reset progress first so any stale write would be visible.
	mustExec(`DELETE FROM reading_progress WHERE volume_id = 'vol-mv'`)
	mustExec(`DELETE FROM domain_events WHERE aggregate_id = 'vol-mv'`)
	wmPaused := make(chan struct{})
	wmResume := make(chan struct{})
	staleTx := &hookTransactor{
		base: baseTx,
		onVolumeLock: func(_, volID string) {
			if volID == "vol-mv" {
				close(wmPaused)
				<-wmResume
			}
		},
	}
	staleSvc, err := NewReadingService(staleTx, baseTx, ReadingServiceOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewReadingService stale: %v", err)
	}
	staleErr := make(chan error, 1)
	go func() {
		staleErr <- staleSvc.ApplySeriesWatermark(ctx, p, app.ApplySeriesWatermarkRequest{
			SeriesID:               "ser-mv-b",
			LastBookNumberSortRead: 1,
			Source:                 "KOMGA",
		})
	}()
	<-wmPaused
	mustExec(`DELETE FROM series_memberships WHERE volume_id = 'vol-mv'`)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES ('ser-mv-a', 'vol-mv', true, 'VOLUME', 1, 'RESOLVER')`)
	close(wmResume)
	if err := <-staleErr; err != nil {
		t.Fatalf("stale watermark: %v", err)
	}
	var staleRows, staleEvs int
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE volume_id = 'vol-mv'`).Scan(&staleRows)
	_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = 'vol-mv'`).Scan(&staleEvs)
	if staleRows != 0 || staleEvs != 0 {
		t.Fatalf("watermark mutated moved-out volume: rows=%d events=%d", staleRows, staleEvs)
	}
}

func TestReadingService_MultiBookWatermarkSerializesReopenedVolume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := testdb.NewMigrated(t)
	now := time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC)
	mustExec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("exec failed: %v\n%s", err, sql)
		}
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	u := &domain.User{ID: "u-mb", Username: "mbreader", CreatedAt: now, UpdatedAt: now}
	if err := userRepo.CreateUser(ctx, u); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	readerRole, _ := domain.BuiltInRoleByID(domain.RoleReaderID)
	p := domain.NewPrincipal(*u, []domain.Role{readerRole}, domain.CredentialKindPassword, "c-mb", nil)

	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at) VALUES ('lib-mb', 'Manga', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state) VALUES ('root-mb', 'lib-mb', convert_to('/comics', 'UTF8'), '/comics', '/comics', 'ONLINE')`)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at) VALUES ('ser-mb', 'lib-mb', 'Multi-Book', 'Multi-Book', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at) VALUES
		('vol-mb-1', 'lib-mb', 'VOLUME', 1, 'MB1', 20, $1, $1),
		('vol-mb-2', 'lib-mb', 'VOLUME', 2, 'MB2', 20, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source) VALUES
		('ser-mb', 'vol-mb-1', true, 'VOLUME', 1, 'RESOLVER'),
		('ser-mb', 'vol-mb-2', true, 'VOLUME', 2, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at) VALUES
		('ast-mb-1', 'vol-mb-1', 'root-mb', convert_to('mb1.cbz', 'UTF8'), 'mb1.cbz', 'mb1.cbz', 100, $1, 'CBZ', 20, $1, $1),
		('ast-mb-2', 'vol-mb-2', 'root-mb', convert_to('mb2.cbz', 'UTF8'), 'mb2.cbz', 'mb2.cbz', 100, $1, 'CBZ', 20, $1, $1)`, now)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at) VALUES
		('ast-mb-1', 'XXH3_64_PARTIAL', 'aaaa000000000001', true, 'SCAN', $1),
		('ast-mb-2', 'XXH3_64_PARTIAL', 'bbbb000000000002', true, 'SCAN', $1)`, now)

	// Start with volume 1 complete (page 6) and volume 2 incomplete (page 2).
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed, updated_at) VALUES
		($1, 'vol-mb-1', '{"type":"page","page":6,"page_count":20,"asset_id":"ast-mb-1","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"aaaa000000000001"}}'::jsonb, $3, 'KOMGA', true, $2),
		($1, 'vol-mb-2', '{"type":"page","page":2,"page_count":20,"asset_id":"ast-mb-2","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"bbbb000000000002"}}'::jsonb, $4, 'KOMGA', false, $2)`,
		u.ID, now, 6.0/19.0, 2.0/19.0)

	baseTx := postgres.NewTransactor(db.Pool)
	svc, err := NewReadingService(baseTx, baseTx, ReadingServiceOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewReadingService: %v", err)
	}

	var (
		pauseOnce sync.Once
		lockedMu  sync.Mutex
		lockedIDs []string
	)
	paused := make(chan struct{})
	resume := make(chan struct{})
	wmTx := &hookTransactor{
		base: baseTx,
		onVolumeLock: func(_, volID string) {
			lockedMu.Lock()
			lockedIDs = append(lockedIDs, volID)
			lockedMu.Unlock()
			pauseOnce.Do(func() {
				close(paused)
				<-resume
			})
		},
	}
	wmSvc, err := NewReadingService(wmTx, baseTx, ReadingServiceOptions{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewReadingService wm: %v", err)
	}

	wmErr := make(chan error, 1)
	go func() {
		wmErr <- wmSvc.ApplySeriesWatermark(ctx, p, app.ApplySeriesWatermarkRequest{
			SeriesID:               "ser-mb",
			LastBookNumberSortRead: 2,
			Source:                 "KOMGA",
		})
	}()
	<-paused

	// While the watermark is paused before taking volume locks, reopen volume 1
	// and save an earlier page on volume 2.
	if _, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID: "vol-mb-1",
		Locator:  app.Locator{Type: "page", Page: 5},
		Source:   "KOMGA",
	}); err != nil {
		t.Fatalf("reopen vol-mb-1: %v", err)
	}
	if _, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID: "vol-mb-2",
		Locator:  app.Locator{Type: "page", Page: 7},
		Source:   "KOMGA",
	}); err != nil {
		t.Fatalf("update vol-mb-2 page 7: %v", err)
	}
	close(resume)

	if err := <-wmErr; err != nil {
		t.Fatalf("ApplySeriesWatermark: %v", err)
	}

	// Confirm deterministic ascending lock order including the initially-completed volume 1.
	lockedMu.Lock()
	gotLocks := append([]string(nil), lockedIDs...)
	lockedMu.Unlock()
	if len(gotLocks) != 2 || gotLocks[0] != "vol-mb-1" || gotLocks[1] != "vol-mb-2" {
		t.Fatalf("watermark lock order = %v, want [vol-mb-1 vol-mb-2]", gotLocks)
	}

	// Verify both volumes end completed with their newly saved pages preserved and matching events.
	type evSummary struct {
		page int
		done bool
		prog float64
	}
	for _, tc := range []struct {
		volID    string
		wantPage int
		wantProg float64
	}{
		{"vol-mb-1", 5, 5.0 / 19.0},
		{"vol-mb-2", 7, 7.0 / 19.0},
	} {
		var gotPage int
		var gotDone bool
		var gotProg float64
		if err := db.QueryRow(ctx, `SELECT (locator->>'page')::int, completed, total_progression FROM reading_progress WHERE user_id = $1 AND volume_id = $2`, u.ID, tc.volID).Scan(&gotPage, &gotDone, &gotProg); err != nil {
			t.Fatalf("query %s: %v", tc.volID, err)
		}
		if !gotDone || gotPage != tc.wantPage {
			t.Fatalf("%s final row = (page=%d, done=%v), want (page=%d, done=true)", tc.volID, gotPage, gotDone, tc.wantPage)
		}
		assertApproxFloat(t, tc.volID+" final prog", gotProg, tc.wantProg)

		rows, err := db.Query(ctx, `SELECT (payload->'locator'->>'page')::int, (payload->>'completed')::bool, (payload->>'total_progression')::float8 FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = $1 ORDER BY id ASC`, tc.volID)
		if err != nil {
			t.Fatalf("query events %s: %v", tc.volID, err)
		}
		var evs []evSummary
		for rows.Next() {
			var s evSummary
			if err := rows.Scan(&s.page, &s.done, &s.prog); err != nil {
				rows.Close()
				t.Fatalf("scan event %s: %v", tc.volID, err)
			}
			evs = append(evs, s)
		}
		rows.Close()
		if len(evs) != 2 || evs[0].page != tc.wantPage || evs[0].done || evs[1].page != tc.wantPage || !evs[1].done {
			t.Fatalf("%s events = %+v, want [{%d false} {%d true}]", tc.volID, evs, tc.wantPage, tc.wantPage)
		}
		assertApproxFloat(t, tc.volID+" ev[0] prog", evs[0].prog, tc.wantProg)
		assertApproxFloat(t, tc.volID+" ev[1] prog", evs[1].prog, tc.wantProg)
	}

	// Idempotent retry emits zero additional events.
	if err := svc.ApplySeriesWatermark(ctx, p, app.ApplySeriesWatermarkRequest{
		SeriesID:               "ser-mb",
		LastBookNumberSortRead: 2,
		Source:                 "KOMGA",
	}); err != nil {
		t.Fatalf("retry ApplySeriesWatermark: %v", err)
	}
	var totalEvs int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id IN ('vol-mb-1', 'vol-mb-2')`).Scan(&totalEvs); err != nil {
		t.Fatalf("count retry events: %v", err)
	}
	if totalEvs != 4 {
		t.Fatalf("retry emitted duplicate events: total=%d, want 4", totalEvs)
	}
}

type fakeEPUBSpineResolver struct {
	mu    sync.Mutex
	calls int
	meta  map[string]*EPUBSpineMetadata
	err   error
	errBy map[string]error
}

func (f *fakeEPUBSpineResolver) LoadVerifiedSpine(_ context.Context, file *storage.AuthorizedAssetFile) (*EPUBSpineMetadata, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.errBy != nil {
		if err, ok := f.errBy[file.AssetID]; ok {
			return nil, err
		}
	}
	if f.err != nil {
		return nil, f.err
	}
	if m, ok := f.meta[file.AssetID]; ok {
		return m, nil
	}
	return nil, app.ErrNotFound
}

func TestReadingService_EPUBFormatAwareEligibilityAndTextHelpers(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	epub := storage.AuthorizedAssetFile{
		AssetID: "asset-epub", VolumeID: "vol-1", Format: domain.MediaFormatEPUB,
		DigestKind: domain.DigestKindXXH364Partial, Digest: "00000000deadbeef",
		PageCount: 0,
	}
	cbz := storage.AuthorizedAssetFile{
		AssetID: "asset-cbz", VolumeID: "vol-1", Format: domain.MediaFormatCBZ,
		DigestKind: domain.DigestKindXXH364Partial, Digest: "00000000cafef00d",
		PageCount: 10,
	}
	spines := map[epubRevisionKey]*EPUBSpineMetadata{
		makeEPUBRevisionKey(epub): {
			AssetID: epub.AssetID, DigestKind: epub.DigestKind, Digest: epub.Digest,
			Items: []EPUBSpineAnchor{
				{Path: "OEBPS/cover.xhtml", Href: "cover.xhtml", Linear: false},
				{Path: "OEBPS/ch1.xhtml", Href: "ch1.xhtml", Linear: true},
				{Path: "OEBPS/ch2.xhtml", Href: "ch2.xhtml", Linear: true},
			},
		},
	}

	// Inverted L05-02: EPUB-only volume accepts completion-only write and watermark using linear spine.
	rp, edited, err := applyCompletionOnlyUpdate("user-1", "vol-1", nil, []storage.AuthorizedAssetFile{epub}, true, "KOMGA", "", now, spines)
	if err != nil || !edited {
		t.Fatalf("EPUB-only completion = (edited=%v, err=%v), want true, nil", edited, err)
	}
	if rp.Locator.Type != domain.LocatorTypeText || rp.Locator.AssetID != "asset-epub" || rp.Locator.Href != "OEBPS/ch2.xhtml" || rp.Locator.Progression == nil || *rp.Locator.Progression != 1.0 || rp.TotalProgression != 1.0 {
		t.Fatalf("EPUB-only completion locator mismatch: %+v (prog=%v)", rp.Locator, rp.TotalProgression)
	}

	// Page update on EPUB-only volume is rejected as ErrConflict.
	if _, _, err := applyPageUpdate("user-1", "vol-1", nil, []storage.AuthorizedAssetFile{epub}, 0, nil, "KOMGA", "", now); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("page update on EPUB = %v, want ErrConflict", err)
	}

	// Watermark state succeeds on EPUB-only volume.
	wmLoc, wmProg, ok := buildCompletedWatermarkState(nil, []storage.AuthorizedAssetFile{epub}, spines)
	if !ok || wmLoc.Type != domain.LocatorTypeText || wmLoc.Href != "OEBPS/ch2.xhtml" || wmProg != 1.0 {
		t.Fatalf("EPUB watermark state = (%+v, %v, %v)", wmLoc, wmProg, ok)
	}

	// Ranked-first EPUB stays selected over CBZ sibling for completion and text readback.
	ranked := []storage.AuthorizedAssetFile{epub, cbz}
	rpRanked, edited, err := applyCompletionOnlyUpdate("user-1", "vol-1", nil, ranked, true, "REST", "", now, spines)
	if err != nil || !edited || rpRanked.Locator.AssetID != "asset-epub" || rpRanked.Locator.Type != domain.LocatorTypeText {
		t.Fatalf("ranked EPUB completion = (%+v, %v, %v)", rpRanked, edited, err)
	}
	cfi := "epubcfi(/6/4!/2/1:0)"
	stored := domain.ReadingProgress{
		UserID: "user-1", VolumeID: "vol-1", Source: "REST", TotalProgression: 0.5, UpdatedAt: now,
		Locator: domain.NewTextLocator("OEBPS/ch1.xhtml", 0.25, &cfi, "asset-epub",
			&domain.LocatorDigest{Kind: domain.DigestKindXXH364Partial, Value: "00000000deadbeef"}),
	}
	out := projectProgressForFilesWithSpines(stored, ranked, spines)
	if out.Locator.Type != domain.LocatorTypeText || out.Locator.AssetID != "asset-epub" || out.Locator.Href != "OEBPS/ch1.xhtml" || out.Locator.CFI == nil || *out.Locator.CFI != cfi {
		t.Fatalf("stored text locator mutated on readback: %+v", out.Locator)
	}

	// Cross-format CBZ -> EPUB clears stale CFI and picks linear spine anchor via total_progression.
	pageStored := domain.ReadingProgress{
		UserID: "user-1", VolumeID: "vol-1", Source: "REST", TotalProgression: 0.5, UpdatedAt: now,
		Locator: domain.NewPageLocator(5, 10, "asset-cbz",
			&domain.LocatorDigest{Kind: domain.DigestKindXXH364Partial, Value: "00000000cafef00d"}),
	}
	translated := projectProgressForFilesWithSpines(pageStored, ranked, spines)
	if translated.Locator.Type != domain.LocatorTypeText || translated.Locator.AssetID != "asset-epub" || translated.Locator.Href != "OEBPS/ch2.xhtml" || translated.Locator.CFI != nil || translated.Locator.Progression == nil || *translated.Locator.Progression != 0.0 {
		t.Fatalf("CBZ->EPUB translation mismatch: %+v", translated.Locator)
	}

	// MarkAsUnread event payload emits text for EPUB (with valid anchor when available, error when unavailable)
	// and hides asset metadata when no usable asset exists.
	evEPUB, err := buildUnreadEventLocator(&stored, []storage.AuthorizedAssetFile{epub}, spines)
	if err != nil || evEPUB.Type != domain.LocatorTypeText || evEPUB.Href != "OEBPS/ch1.xhtml" || evEPUB.AssetID != "asset-epub" || evEPUB.Progression == nil || *evEPUB.Progression != 0.0 || evEPUB.Validate() != nil {
		t.Fatalf("unread EPUB event locator = (%+v, %v)", evEPUB, err)
	}
	if _, err := buildUnreadEventLocator(&stored, []storage.AuthorizedAssetFile{epub}, nil); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("unread EPUB without spine = %v, want ErrConflict", err)
	}
	evHidden, err := buildUnreadEventLocator(&stored, nil, nil)
	if err != nil || evHidden.Type != domain.LocatorTypeText || evHidden.AssetID != "" || evHidden.AssetDigest != nil || evHidden.Href != "" || evHidden.CFI != nil {
		t.Fatalf("unread hidden event locator leaked data: (%+v, %v)", evHidden, err)
	}
}

func TestReadingService_MixedEPUBAndCBZPostgresRoundTripAndWatermark(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := testdb.NewMigrated(t)
	userRepo := postgres.NewUserRepository(db.Pool)
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	u := &domain.User{ID: "u-mx-reader", Username: "mixed-epub-reader", CreatedAt: now, UpdatedAt: now}
	if err := userRepo.CreateUser(ctx, u); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	p := domain.NewPrincipal(*u, []domain.Role{domain.BuiltInRoles()[2]}, domain.CredentialKindPassword, "c-mix", nil)

	mustExec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, query, args...); err != nil {
			t.Fatalf("exec %q: %v", query, err)
		}
	}
	mustExec(`INSERT INTO libraries (id, name, mode, resolver_chain, metadata_precedence, default_cover_policy, created_at)
		VALUES ('lib-mx', 'Mixed', 'VIRTUAL', ARRAY['metadata','folder','filename'], 'EMBEDDED_OVER_ONLINE', 'FIRST', $1)`, now)
	mustExec(`INSERT INTO library_roots (id, library_id, path_bytes, path_display, path_match, state)
		VALUES ('root-mx', 'lib-mx', convert_to('/mixed', 'UTF8'), '/mixed', '/mixed', 'ONLINE')`)
	mustExec(`INSERT INTO series (id, library_id, title, title_sort, status, genres, tags, created_at, updated_at)
		VALUES ('ser-mx', 'lib-mx', 'Mixed Series', 'mixed series', 'ONGOING', ARRAY[]::text[], ARRAY[]::text[], $1, $1)`, now)
	mustExec(`INSERT INTO labels (id, scope, name) VALUES ('lbl-mx-r', 'SERVER', 'mx-restrict')`)
	mustExec(`INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, 'lbl-mx-r', 'RESTRICT')`, u.ID)

	// Volume 1: CBZ (10 pages)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at)
		VALUES ('vol-mx-cbz', 'lib-mx', 'VOLUME', 1, 'CBZ Vol', 10, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source)
		VALUES ('ser-mx', 'vol-mx-cbz', TRUE, 'VOLUME', 1, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at)
		VALUES ('ast-mx-cbz', 'vol-mx-cbz', 'root-mx', convert_to('v1.cbz', 'UTF8'), 'v1.cbz', 'v1.cbz', 1024, $1, 'CBZ', 10, $1, $1)`, now)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at)
		VALUES ('ast-mx-cbz', 'XXH3_64_PARTIAL', '00000000cafef00d', TRUE, 'SCAN', $1)`, now)

	// Volume 2: zero-page EPUB (valid digest)
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at)
		VALUES ('vol-mx-epub', 'lib-mx', 'VOLUME', 2, 'EPUB Vol', 0, $1, $1)`, now)
	mustExec(`INSERT INTO series_memberships (series_id, volume_id, is_primary, kind, position, source)
		VALUES ('ser-mx', 'vol-mx-epub', TRUE, 'VOLUME', 2, 'RESOLVER')`)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at)
		VALUES ('ast-mx-epub', 'vol-mx-epub', 'root-mx', convert_to('v2.epub', 'UTF8'), 'v2.epub', 'v2.epub', 2048, $1, 'EPUB', 0, $1, $1)`, now)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at)
		VALUES ('ast-mx-epub', 'XXH3_64_PARTIAL', '00000000deadbeef', TRUE, 'SCAN', $1)`, now)

	// Volume 3: restricted-only volume with an existing progress row (must stay hidden on GetProgress).
	mustExec(`INSERT INTO volumes (id, library_id, kind, number, title, page_count, created_at, updated_at)
		VALUES ('vol-mx-restr', 'lib-mx', 'VOLUME', 3, 'Restricted Vol', 10, $1, $1)`, now)
	mustExec(`INSERT INTO media_assets (id, volume_id, library_root_id, rel_path_bytes, rel_path_display, rel_path_match, file_size, file_mtime, format, page_count, created_at, updated_at)
		VALUES ('ast-mx-restr', 'vol-mx-restr', 'root-mx', convert_to('v3.cbz', 'UTF8'), 'v3.cbz', 'v3.cbz', 512, $1, 'CBZ', 10, $1, $1)`, now)
	mustExec(`INSERT INTO item_labels (label_id, item_type, item_id) VALUES ('lbl-mx-r', 'ASSET', 'ast-mx-restr')`)
	mustExec(`INSERT INTO reading_progress (user_id, volume_id, locator, total_progression, source, completed, updated_at)
		VALUES ($1, 'vol-mx-restr', '{"type":"page","page":2,"page_count":10,"asset_id":"ast-mx-restr","asset_digest":{"kind":"XXH3_64_PARTIAL","value":"00000000bbbbbbbb"}}', 0.2, 'REST', FALSE, $2)`, u.ID, now)

	resolver := &fakeEPUBSpineResolver{
		meta: map[string]*EPUBSpineMetadata{
			"ast-mx-epub": {
				AssetID: "ast-mx-epub", DigestKind: domain.DigestKindXXH364Partial, Digest: "00000000deadbeef",
				Items: []EPUBSpineAnchor{
					{Path: "OEBPS/nav.xhtml", Href: "nav.xhtml", Linear: false},
					{Path: "OEBPS/ch1.xhtml", Href: "ch1.xhtml", Linear: true},
					{Path: "OEBPS/ch2.xhtml", Href: "ch2.xhtml", Linear: true},
				},
			},
		},
	}
	tx := postgres.NewTransactor(db.Pool)
	svc, err := NewReadingService(tx, tx, ReadingServiceOptions{
		Now:       func() time.Time { return now },
		EPUBSpine: resolver,
	})
	if err != nil {
		t.Fatalf("NewReadingService: %v", err)
	}

	// Restricted-only volume returns ErrNotFound even though progress exists.
	if _, err := svc.GetProgress(ctx, p, "vol-mx-restr"); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("restricted-only GetProgress = %v, want ErrNotFound", err)
	}

	// Summary counts agree with CountSeriesVolumes (1 CBZ + 1 zero-page EPUB = 2).
	catRepo := postgres.NewCatalogueRepository(db.Pool)
	counts, err := catRepo.CountSeriesVolumes(ctx, storage.CatalogueReadScope{Principal: p}, []string{"ser-mx"})
	if err != nil {
		t.Fatalf("CountSeriesVolumes: %v", err)
	}
	summary, err := svc.GetSeriesProgressSummary(ctx, p, "ser-mx")
	if err != nil {
		t.Fatalf("GetSeriesProgressSummary: %v", err)
	}
	if counts["ser-mx"].Total != 2 || summary.BooksCount != 2 || summary.BooksUnreadCount != 2 {
		t.Fatalf("counts=%+v summary=%+v, want 2 total unread", counts["ser-mx"], summary)
	}

	// Save exact zero-progression text locator with CFI on EPUB; verify round-trip.
	cfi := "epubcfi(/6/4!/2/1:0)"
	tFalse := false
	gotZero, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID:            "vol-mx-epub",
		Completed:           &tFalse,
		TotalProgression:    0.0,
		TotalProgressionSet: true,
		Locator: app.Locator{
			Type:        "text",
			Href:        "OEBPS/ch1.xhtml",
			Progression: 0.0,
			CFI:         &cfi,
			AssetID:     "ast-mx-epub",
			AssetDigest: "XXH3_64_PARTIAL:00000000deadbeef",
		},
		Source: "REST",
	})
	if err != nil {
		t.Fatalf("UpdateProgress EPUB zero: %v", err)
	}
	if gotZero.Locator.Type != "text" || gotZero.Locator.Href != "OEBPS/ch1.xhtml" ||
		gotZero.Locator.Progression != 0.0 || gotZero.TotalProgression != 0.0 ||
		gotZero.Locator.CFI == nil || *gotZero.Locator.CFI != cfi || gotZero.Completed {
		t.Fatalf("unexpected EPUB zero progress: %+v", gotZero)
	}

	// Reject wrong asset_id, wrong digest, wrong kind, and unknown href.
	if _, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID: "vol-mx-epub",
		Locator:  app.Locator{Type: "text", Href: "OEBPS/ch1.xhtml", AssetID: "ast-mx-cbz"},
	}); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("wrong asset_id = %v, want ErrConflict", err)
	}
	if _, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID: "vol-mx-epub",
		Locator:  app.Locator{Type: "text", Href: "OEBPS/ch1.xhtml", AssetDigest: "XXH3_64_PARTIAL:0000000000000000"},
	}); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("stale asset_digest = %v, want ErrConflict", err)
	}
	if _, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID: "vol-mx-epub",
		Locator:  app.Locator{Type: "page", Page: 0},
	}); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("page locator on EPUB = %v, want ErrConflict", err)
	}
	if _, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID: "vol-mx-epub",
		Locator:  app.Locator{Type: "text", Href: "OEBPS/nonexistent.xhtml"},
	}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("unknown href = %v, want ErrInvalidInput", err)
	}

	// Exact same-revision GetProgress must NOT read the EPUB file again.
	callsBefore := resolver.calls
	if _, err := svc.GetProgress(ctx, p, "vol-mx-epub"); err != nil {
		t.Fatalf("GetProgress exact EPUB: %v", err)
	}
	if resolver.calls != callsBefore {
		t.Fatalf("exact GetProgress invoked spine resolver (%d -> %d)", callsBefore, resolver.calls)
	}

	// Record CBZ resume position at page 3 (out of 10).
	if _, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID: "vol-mx-cbz",
		Locator:  app.Locator{Type: "page", Page: 3},
		Source:   "REST",
	}); err != nil {
		t.Fatalf("UpdateProgress CBZ page 3: %v", err)
	}

	// High watermark completes BOTH CBZ and EPUB while preserving exact prior resume positions.
	if err := svc.ApplySeriesWatermark(ctx, p, app.ApplySeriesWatermarkRequest{
		SeriesID:               "ser-mx",
		LastBookNumberSortRead: 2,
		Source:                 "KOMGA",
	}); err != nil {
		t.Fatalf("ApplySeriesWatermark mixed: %v", err)
	}
	summaryAfter, err := svc.GetSeriesProgressSummary(ctx, p, "ser-mx")
	if err != nil {
		t.Fatalf("GetSeriesProgressSummary after watermark: %v", err)
	}
	if summaryAfter.BooksCount != 2 || summaryAfter.BooksReadCount != 2 || summaryAfter.LastReadContinuousNumberSort != 2 {
		t.Fatalf("summary after watermark = %+v, want 2/2 read, continuous=2", summaryAfter)
	}
	epubAfter, err := svc.GetProgress(ctx, p, "vol-mx-epub")
	if err != nil || !epubAfter.Completed || epubAfter.Locator.Href != "OEBPS/ch1.xhtml" || epubAfter.Locator.Progression != 0.0 || epubAfter.Locator.CFI == nil || *epubAfter.Locator.CFI != cfi {
		t.Fatalf("EPUB resume position not preserved after watermark: (%+v, %v)", epubAfter, err)
	}
	cbzAfter, err := svc.GetProgress(ctx, p, "vol-mx-cbz")
	if err != nil || !cbzAfter.Completed || cbzAfter.Locator.Page != 3 {
		t.Fatalf("CBZ resume position not preserved after watermark: (%+v, %v)", cbzAfter, err)
	}

	// Exact tiny text/total progression transitions (0.0 -> 0.0000005 -> 0.0) and identical repeat idempotence.
	var epubEvBeforeTiny int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-mx-epub'`).Scan(&epubEvBeforeTiny); err != nil {
		t.Fatal(err)
	}
	tTrue := true
	gotTinyItem, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID:            "vol-mx-epub",
		Completed:           &tTrue,
		TotalProgression:    0.0,
		TotalProgressionSet: true,
		Locator: app.Locator{
			Type:        "text",
			Href:        "OEBPS/ch1.xhtml",
			Progression: 0.0000005,
			CFI:         &cfi,
		},
		Source: "REST",
	})
	if err != nil || gotTinyItem.Locator.Progression != 0.0000005 || gotTinyItem.TotalProgression != 0.0 {
		t.Fatalf("tiny item delta failed: (%+v, %v)", gotTinyItem, err)
	}
	gotTinyTotal, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID:            "vol-mx-epub",
		Completed:           &tTrue,
		TotalProgression:    0.0000005,
		TotalProgressionSet: true,
		Locator: app.Locator{
			Type:        "text",
			Href:        "OEBPS/ch1.xhtml",
			Progression: 0.0000005,
			CFI:         &cfi,
		},
		Source: "REST",
	})
	wantTinyTotal := float64(float32(0.0000005)) // PostgreSQL reading_progress.total_progression is REAL (float32)
	if err != nil || gotTinyTotal.Locator.Progression != 0.0000005 || gotTinyTotal.TotalProgression != wantTinyTotal {
		t.Fatalf("tiny total delta failed: (%+v, %v), want prog=5e-7 total=%v", gotTinyTotal, err, wantTinyTotal)
	}
	// Identical repeat emits zero extra events.
	if _, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID:            "vol-mx-epub",
		Completed:           &tTrue,
		TotalProgression:    0.0000005,
		TotalProgressionSet: true,
		Locator: app.Locator{
			Type:        "text",
			Href:        "OEBPS/ch1.xhtml",
			Progression: 0.0000005,
			CFI:         &cfi,
		},
		Source: "REST",
	}); err != nil {
		t.Fatalf("identical repeat failed: %v", err)
	}
	// Explicit return to exact zero persists and emits.
	gotBackZero, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{
		VolumeID:            "vol-mx-epub",
		Completed:           &tTrue,
		TotalProgression:    0.0,
		TotalProgressionSet: true,
		Locator: app.Locator{
			Type:        "text",
			Href:        "OEBPS/ch1.xhtml",
			Progression: 0.0,
			CFI:         &cfi,
		},
		Source: "REST",
	})
	if err != nil || gotBackZero.Locator.Progression != 0.0 || gotBackZero.TotalProgression != 0.0 {
		t.Fatalf("tiny->0 failed: (%+v, %v)", gotBackZero, err)
	}
	var epubEvAfterTiny int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-mx-epub'`).Scan(&epubEvAfterTiny); err != nil {
		t.Fatal(err)
	}
	if epubEvAfterTiny != epubEvBeforeTiny+3 {
		t.Fatalf("tiny text event count = %d, want %d (+3: item, total, back-to-zero)", epubEvAfterTiny, epubEvBeforeTiny+3)
	}

	// Revision bump + spine resolver failure leaves old progress untouched on GET, no-op PUT, and MarkAsUnread.
	mustExec(`UPDATE asset_digests SET is_current = FALSE WHERE asset_id = 'ast-mx-epub'`)
	mustExec(`INSERT INTO asset_digests (asset_id, kind, value, is_current, reason, recorded_at)
		VALUES ('ast-mx-epub', 'XXH3_64_PARTIAL', '00000000eeeeeeee', TRUE, 'REPACK', $1)`, now.Add(time.Minute))
	resolver.meta["ast-mx-epub"].Digest = "00000000eeeeeeee"
	resolver.err = errors.New("spine read boom")
	if _, err := svc.GetProgress(ctx, p, "vol-mx-epub"); err == nil {
		t.Fatal("expected error when spine resolver fails on changed revision")
	}
	if _, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{VolumeID: "vol-mx-epub", Completed: &tTrue}); err == nil {
		t.Fatal("expected error when spine resolver fails on no-op completion PUT")
	}
	if err := svc.MarkAsUnreadWithSource(ctx, p, "vol-mx-epub", "REST"); err == nil {
		t.Fatal("expected error when spine resolver fails on MarkAsUnreadWithSource")
	}
	var evAfterFail int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-mx-epub'`).Scan(&evAfterFail); err != nil {
		t.Fatal(err)
	}
	var rowCountAfterFail int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM reading_progress WHERE user_id = $1 AND volume_id = 'vol-mx-epub'`, u.ID).Scan(&rowCountAfterFail); err != nil {
		t.Fatal(err)
	}
	if rowCountAfterFail != 1 || evAfterFail != epubEvAfterTiny {
		t.Fatalf("failed MarkAsUnread mutated DB: rows=%d events=%d want 1/%d", rowCountAfterFail, evAfterFail, epubEvAfterTiny)
	}

	// Clear resolver error: no-op completion PUT resolves current linear anchor with zero writes/events.
	resolver.err = nil
	noopDone, err := svc.UpdateProgress(ctx, p, app.UpdateProgressRequest{VolumeID: "vol-mx-epub", Completed: &tTrue})
	if err != nil {
		t.Fatalf("no-op completed=true PUT after revision bump: %v", err)
	}
	if noopDone.Locator.Type != "text" || noopDone.Locator.Href != "OEBPS/ch1.xhtml" || noopDone.Locator.AssetDigest != "XXH3_64_PARTIAL:00000000eeeeeeee" {
		t.Fatalf("no-op completed=true returned stale/incomplete locator: %+v", noopDone.Locator)
	}
	var evAfterNoop int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-mx-epub'`).Scan(&evAfterNoop); err != nil {
		t.Fatal(err)
	}
	if evAfterNoop != epubEvAfterTiny {
		t.Fatalf("no-op completed=true emitted event: %d -> %d", epubEvAfterTiny, evAfterNoop)
	}

	// MarkAsUnread succeeds when spine resolves: deletes row and emits valid linear anchor event.
	if err := svc.MarkAsUnreadWithSource(ctx, p, "vol-mx-epub", "REST"); err != nil {
		t.Fatalf("MarkAsUnreadWithSource EPUB: %v", err)
	}
	if _, err := svc.GetProgress(ctx, p, "vol-mx-epub"); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("GetProgress after unread = %v, want ErrNotFound", err)
	}
	var unreadPayload domain.ProgressUpdatedPayloadV1
	var rawUnread []byte
	if err := db.QueryRow(ctx, `SELECT payload FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-mx-epub' ORDER BY id DESC LIMIT 1`).Scan(&rawUnread); err != nil {
		t.Fatalf("query unread event: %v", err)
	}
	if err := json.Unmarshal(rawUnread, &unreadPayload); err != nil {
		t.Fatalf("unmarshal unread event: %v", err)
	}
	if unreadPayload.Completed || unreadPayload.TotalProgression != 0.0 ||
		unreadPayload.Locator.Type != domain.LocatorTypeText || unreadPayload.Locator.Href != "OEBPS/ch1.xhtml" ||
		unreadPayload.Locator.Validate() != nil {
		t.Fatalf("unexpected unread EPUB event payload: %+v (validate=%v)", unreadPayload, unreadPayload.Locator.Validate())
	}
	// Repeat MarkAsUnread on absent row does not call spine or emit event.
	callsBeforeDel2 := resolver.calls
	if err := svc.MarkAsUnreadWithSource(ctx, p, "vol-mx-epub", "REST"); err != nil {
		t.Fatalf("second MarkAsUnreadWithSource: %v", err)
	}
	var evAfterDel2 int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'progress.updated' AND aggregate_id = 'vol-mx-epub'`).Scan(&evAfterDel2); err != nil {
		t.Fatal(err)
	}
	if resolver.calls != callsBeforeDel2 || evAfterDel2 != evAfterNoop+1 {
		t.Fatalf("repeat unread mutated state or read spine: calls=%d->%d ev=%d->%d", callsBeforeDel2, resolver.calls, evAfterNoop+1, evAfterDel2)
	}

	// Untrackable fallback: when CBZ digest is removed, GetProgress returns unbound summary
	// while preserving the stored historical row; restoring a valid digest restores exact bound locator.
	mustExec(`UPDATE asset_digests SET is_current = FALSE WHERE asset_id = 'ast-mx-cbz'`)
	unboundCBZ, err := svc.GetProgress(ctx, p, "vol-mx-cbz")
	if err != nil {
		t.Fatalf("GetProgress untrackable CBZ: %v", err)
	}
	if !unboundCBZ.Completed || unboundCBZ.Locator.AssetID != "" || unboundCBZ.Locator.AssetDigest != "" || unboundCBZ.Locator.Page != 0 {
		t.Fatalf("untrackable CBZ leaked stale asset/page: %+v (loc=%+v)", unboundCBZ, unboundCBZ.Locator)
	}
	mustExec(`UPDATE asset_digests SET is_current = TRUE WHERE asset_id = 'ast-mx-cbz' AND value = '00000000cafef00d'`)
	restoredCBZ, err := svc.GetProgress(ctx, p, "vol-mx-cbz")
	if err != nil {
		t.Fatalf("GetProgress restored CBZ: %v", err)
	}
	if restoredCBZ.Locator.AssetID != "ast-mx-cbz" || restoredCBZ.Locator.Page != 3 {
		t.Fatalf("restored CBZ did not recover bound locator: %+v", restoredCBZ.Locator)
	}
}
