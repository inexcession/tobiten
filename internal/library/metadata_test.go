package library_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func buildMetaTestCBZ(t *testing.T, comicInfoXML string, imgData []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	if comicInfoXML != "" {
		w, err := zw.Create("ComicInfo.xml")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(comicInfoXML)); err != nil {
			t.Fatal(err)
		}
	}
	w, err := zw.Create("001.jpg")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(imgData); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func countMetadataEvents(ctx context.Context, t *testing.T, db *testdb.TestDB, kind domain.EventKind, aggID string) int {
	t.Helper()
	var n int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = $1 AND aggregate_id = $2`, string(kind), aggID).Scan(&n); err != nil {
		t.Fatalf("countMetadataEvents: %v", err)
	}
	return n
}

func TestMetadataService_SeriesAndVolumeLifecycleLocksEventsAndRescan(t *testing.T) {
	t.Parallel()
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tx := postgres.NewTransactor(db.Pool)
	clockTime := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	svc, err := library.NewMetadataService(tx, tx, library.MetadataServiceOptions{
		Now: func() time.Time {
			clockTime = clockTime.Add(time.Second)
			return clockTime
		},
	})
	if err != nil {
		t.Fatalf("NewMetadataService: %v", err)
	}

	rootDir := filepath.Join(t.TempDir(), "root")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bookPath := filepath.Join(rootDir, "alpha_01.cbz")
	if err := os.WriteFile(bookPath, buildMetaTestCBZ(t, `<?xml version="1.0" encoding="utf-8"?>
<ComicInfo>
  <Series>Alpha</Series>
  <Number>1</Number>
  <Title>Chapter One</Title>
  <Summary>Initial summary</Summary>
  <Publisher>Old Pub</Publisher>
  <Imprint>Old Imprint</Imprint>
  <LanguageISO>en</LanguageISO>
  <Writer>Alice Writer</Writer>
  <Colorist>Bob Colorist</Colorist>
  <Inker>Temp Inker</Inker>
</ComicInfo>`, []byte("page-v1")), 0o644); err != nil {
		t.Fatal(err)
	}

	var (
		lib    domain.Library
		sOther domain.Series
		lib2   domain.Library
		sLib2  domain.Series
	)
	if err := tx.WithTx(ctx, func(st storage.Tx) error {
		lib = domain.Library{
			Name:               "Main",
			Mode:               domain.LibraryModeVirtual,
			ResolverChain:      domain.DefaultResolverChain(),
			MetadataPrecedence: domain.MetadataPrecedenceEmbeddedOverOnline,
			DefaultCoverPolicy: domain.CoverPolicyFirst,
		}
		if err := st.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		root := domain.LibraryRoot{LibraryID: lib.ID, Path: domain.NewPathIdentity([]byte(rootDir)), State: domain.LibraryRootStateOnline}
		if err := st.Libraries().CreateLibraryRoot(ctx, &root); err != nil {
			return err
		}
		sOther = domain.Series{LibraryID: lib.ID, Title: "Secondary Series", TitleSort: "secondary series", Status: domain.SeriesStatusOngoing}
		if err := st.CatalogueWrites().CreateSeries(ctx, &sOther); err != nil {
			return err
		}
		lib2 = domain.Library{
			Name:               "OtherLib",
			Mode:               domain.LibraryModeVirtual,
			ResolverChain:      domain.DefaultResolverChain(),
			MetadataPrecedence: domain.MetadataPrecedenceEmbeddedOverOnline,
			DefaultCoverPolicy: domain.CoverPolicyFirst,
		}
		if err := st.Libraries().CreateLibrary(ctx, &lib2); err != nil {
			return err
		}
		sLib2 = domain.Series{LibraryID: lib2.ID, Title: "Foreign Series", TitleSort: "foreign series", Status: domain.SeriesStatusOngoing}
		return st.CatalogueWrites().CreateSeries(ctx, &sLib2)
	}); err != nil {
		t.Fatalf("seed libraries: %v", err)
	}

	sc, err := scanner.NewScanner(tx, scanner.Options{})
	if err != nil {
		t.Fatalf("scanner.New: %v", err)
	}
	res1, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{})
	if err != nil || res1.IndexedCount != 1 {
		t.Fatalf("initial scan: res=%+v err=%v", res1, err)
	}

	var seriesID, volID string
	if err := db.QueryRow(ctx, `SELECT id FROM series WHERE library_id = $1 AND title = 'Alpha'`, lib.ID).Scan(&seriesID); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT id FROM volumes WHERE library_id = $1`, lib.ID).Scan(&volID); err != nil {
		t.Fatal(err)
	}
	// Seed a chapter range (D9) to ensure metadata edits never mutate or clear it.
	if _, err := db.Exec(ctx, `UPDATE volumes SET chapter_start = 1, chapter_end = 8, chapter_range_source = 'ARCHIVE' WHERE id = $1`, volID); err != nil {
		t.Fatal(err)
	}

	curator := domain.NewPrincipal(
		domain.User{ID: "u-cur", Username: "curator"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-cur",
		nil,
	)

	// Passive reads emit zero events.
	serSnap, err := svc.GetSeriesMetadata(ctx, curator, seriesID)
	if err != nil {
		t.Fatalf("GetSeriesMetadata: %v", err)
	}
	if countMetadataEvents(ctx, t, db, domain.EventSeriesMetadataChanged, seriesID) != 0 {
		t.Fatal("passive series read emitted domain event")
	}

	// No-op PATCH emits zero events and preserves updated_at.
	noopSnap, err := svc.UpdateSeriesMetadata(ctx, curator, seriesID, app.UpdateSeriesMetadataRequest{
		Revision: serSnap.Revision,
	})
	if err != nil {
		t.Fatalf("no-op UpdateSeriesMetadata: %v", err)
	}
	if !noopSnap.UpdatedAt.Equal(serSnap.UpdatedAt) || countMetadataEvents(ctx, t, db, domain.EventSeriesMetadataChanged, seriesID) != 0 {
		t.Fatalf("no-op patch unexpectedly modified timestamp or emitted event")
	}

	// Edit series bibliographic fields including nullable clear and role-scoped credits.
	writerName := "Alice Writer"
	newAuthor := "Curated Author"
	serEdited, err := svc.UpdateSeriesMetadata(ctx, curator, seriesID, app.UpdateSeriesMetadataRequest{
		Revision:  serSnap.Revision,
		Title:     app.OptionalValue("Alpha Curated"),
		Publisher: app.OptionalValue("Curated Pub"),
		Imprint:   app.OptionalNull[string](),
		Genres:    app.OptionalValue([]string{"Fantasy", "Adventure"}),
		Tags:      app.OptionalValue([]string{"favorite"}),
		Status:    app.OptionalValue(string(domain.SeriesStatusEnded)),
		ExternalIDs: app.OptionalValue(map[string]any{
			"anilist": json.Number("30013"),
		}),
		Credits: app.OptionalValue([]app.CreditRolePatch{
			{
				Role:  string(domain.CreditRoleWriter),
				Items: []app.CreditInput{{Name: &writerName}},
			},
			{
				Role:  string(domain.CreditRoleAuthor),
				Items: []app.CreditInput{{Name: &newAuthor}},
			},
		}),
	})
	if err != nil {
		t.Fatalf("UpdateSeriesMetadata: %v", err)
	}
	if serEdited.Title != "Alpha Curated" || serEdited.TitleSort != "alpha curated" || serEdited.Imprint != nil {
		t.Fatalf("unexpected edited series snapshot: %+v", serEdited)
	}
	if !serEdited.LockedFields["title"] || !serEdited.LockedFields["imprint"] || !serEdited.LockedFields["credits.writer"] {
		t.Fatalf("expected locked fields on edited series, got %+v", serEdited.LockedFields)
	}
	if countMetadataEvents(ctx, t, db, domain.EventSeriesMetadataChanged, seriesID) != 1 {
		t.Fatalf("expected 1 series.metadata_changed event")
	}

	// Concurrent stale edits using the same revision: exactly one succeeds, one returns ErrConflict.
	var (
		wg            sync.WaitGroup
		successCount  int
		conflictCount int
		mu            sync.Mutex
	)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			val := "Race " + string(rune('A'+idx))
			_, rErr := svc.UpdateSeriesMetadata(ctx, curator, seriesID, app.UpdateSeriesMetadataRequest{
				Revision: serEdited.Revision,
				Summary:  app.OptionalValue(val),
			})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case rErr == nil:
				successCount++
			case errors.Is(rErr, app.ErrConflict):
				conflictCount++
			default:
				t.Errorf("concurrent edit %d unexpected err: %v", idx, rErr)
			}
		}(i)
	}
	wg.Wait()
	if successCount != 1 || conflictCount != 1 {
		t.Fatalf("concurrent stale edits: success=%d conflict=%d, want 1/1", successCount, conflictCount)
	}
	serAfterRace, err := svc.GetSeriesMetadata(ctx, curator, seriesID)
	if err != nil {
		t.Fatal(err)
	}
	if countMetadataEvents(ctx, t, db, domain.EventSeriesMetadataChanged, seriesID) != 2 {
		t.Fatalf("expected exactly 2 series.metadata_changed events after race")
	}

	// Reject empty/whitespace nullable string (use explicit null to clear).
	if _, err := svc.UpdateSeriesMetadata(ctx, curator, serAfterRace.SeriesID, app.UpdateSeriesMetadataRequest{
		Revision:  serAfterRace.Revision,
		Publisher: app.OptionalValue("   "),
	}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("whitespace publisher err = %v, want ErrInvalidInput", err)
	}

	// Reject contradictory parent/child credit lock states in either direction.
	if _, err := svc.UpdateSeriesMetadata(ctx, curator, serAfterRace.SeriesID, app.UpdateSeriesMetadataRequest{
		Revision:     serAfterRace.Revision,
		LockedFields: app.OptionalValue(map[string]bool{"credits": true, "credits.writer": false}),
	}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("contradictory credit locks err = %v, want ErrInvalidInput", err)
	}

	// Reject duplicate trimmed keys and empty string values in external_ids.
	if _, err := svc.UpdateSeriesMetadata(ctx, curator, serAfterRace.SeriesID, app.UpdateSeriesMetadataRequest{
		Revision:    serAfterRace.Revision,
		ExternalIDs: app.OptionalValue(map[string]any{"anilist": "   "}),
	}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("blank external_ids value err = %v, want ErrInvalidInput", err)
	}
	dupKey := " anilist "
	if _, err := svc.UpdateSeriesMetadata(ctx, curator, serAfterRace.SeriesID, app.UpdateSeriesMetadataRequest{
		Revision:    serAfterRace.Revision,
		ExternalIDs: app.OptionalValue(map[string]any{"anilist": "1", dupKey: "2"}),
	}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("duplicate trimmed external_ids key err = %v, want ErrInvalidInput", err)
	}

	// Explicit unlock/lock without changing value.
	serUnlocked, err := svc.UpdateSeriesMetadata(ctx, curator, seriesID, app.UpdateSeriesMetadataRequest{
		Revision:     serAfterRace.Revision,
		LockedFields: app.OptionalValue(map[string]bool{"publisher": false, "genres": true}),
	})
	if err != nil {
		t.Fatalf("unlock publisher: %v", err)
	}
	if serUnlocked.LockedFields["publisher"] || !serUnlocked.LockedFields["genres"] {
		t.Fatalf("unexpected lock toggle result: %+v", serUnlocked.LockedFields)
	}

	// Edit volume metadata: clear Inker role (leaving Colorist untouched!), preserve D9 range, move primary + add secondary.
	volSnap, err := svc.GetVolumeMetadata(ctx, curator, volID)
	if err != nil {
		t.Fatalf("GetVolumeMetadata: %v", err)
	}
	var coloristCreditID string
	for _, c := range volSnap.Credits {
		if c.Role == string(domain.CreditRoleColorist) {
			coloristCreditID = c.ID
		}
	}
	if coloristCreditID == "" {
		t.Fatalf("expected seeded Colorist credit in %+v", volSnap.Credits)
	}

	// Cross-library membership target must fail with ErrInvalidInput.
	if _, err := svc.UpdateVolumeMetadata(ctx, curator, volID, app.UpdateVolumeMetadataRequest{
		Revision: volSnap.Revision,
		Memberships: app.OptionalValue([]app.VolumeMembershipInput{
			{SeriesID: sLib2.ID, IsPrimary: true, Kind: string(domain.MembershipKindSeries)},
		}),
	}); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("cross-library membership err = %v, want ErrInvalidInput", err)
	}

	pos1 := 1.0
	pos7 := 7.5
	volEdited, err := svc.UpdateVolumeMetadata(ctx, curator, volID, app.UpdateVolumeMetadataRequest{
		Revision:    volSnap.Revision,
		Title:       app.OptionalValue("Curated Vol 1"),
		Summary:     app.OptionalNull[string](),
		ReleaseDate: app.OptionalValue("2025-06-15"),
		Credits: app.OptionalValue([]app.CreditRolePatch{
			{Role: string(domain.CreditRoleInker), Items: []app.CreditInput{}}, // explicit role clear
		}),
		Memberships: app.OptionalValue([]app.VolumeMembershipInput{
			{SeriesID: sOther.ID, IsPrimary: true, Kind: string(domain.MembershipKindSeries), Position: &pos7},
			{SeriesID: seriesID, IsPrimary: false, Kind: string(domain.MembershipKindSubSeries), Position: &pos1},
		}),
	})
	if err != nil {
		t.Fatalf("UpdateVolumeMetadata: %v", err)
	}
	if volEdited.Title == nil || *volEdited.Title != "Curated Vol 1" || volEdited.Summary != nil || volEdited.ReleaseDate == nil || *volEdited.ReleaseDate != "2025-06-15" {
		t.Fatalf("unexpected volume snapshot: %+v", volEdited)
	}
	// Verify untouched Colorist credit ID preserved and Inker cleared.
	var sawColorist, sawInker bool
	for _, c := range volEdited.Credits {
		if c.Role == string(domain.CreditRoleColorist) && c.ID == coloristCreditID {
			sawColorist = true
		}
		if c.Role == string(domain.CreditRoleInker) {
			sawInker = true
		}
	}
	if !sawColorist || sawInker {
		t.Fatalf("expected untouched colorist (%s) and cleared inker, got %+v", coloristCreditID, volEdited.Credits)
	}

	// Verify D9 chapter range columns untouched.
	var cs, ce float64
	var src string
	if err := db.QueryRow(ctx, `SELECT chapter_start, chapter_end, chapter_range_source FROM volumes WHERE id = $1`, volID).Scan(&cs, &ce, &src); err != nil {
		t.Fatal(err)
	}
	if cs != 1 || ce != 8 || src != "ARCHIVE" {
		t.Fatalf("D9 chapter range mutated: (%v, %v, %q)", cs, ce, src)
	}

	// Modify CBZ and run real scanner rescan: locked edits & cleared Inker & manual memberships survive;
	// unlocked Colorist and unlocked series.publisher DO update!
	time.Sleep(15 * time.Millisecond)
	if err := os.WriteFile(bookPath, buildMetaTestCBZ(t, `<?xml version="1.0" encoding="utf-8"?>
<ComicInfo>
  <Series>Alpha</Series>
  <Number>1</Number>
  <Title>Scanner Overwrite Attempt</Title>
  <Summary>Should Stay Null</Summary>
  <Publisher>Rescan Pub</Publisher>
  <Imprint>Should Stay Null</Imprint>
  <Writer>Other Writer</Writer>
  <Colorist>Rescan Colorist</Colorist>
  <Inker>Rescan Inker</Inker>
</ComicInfo>`, []byte("page-v2")), 0o644); err != nil {
		t.Fatal(err)
	}
	if res2, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res2.ModifiedCount != 1 {
		t.Fatalf("rescan: res=%+v err=%v", res2, err)
	}

	volAfterScan, err := svc.GetVolumeMetadata(ctx, curator, volID)
	if err != nil {
		t.Fatal(err)
	}
	if volAfterScan.Title == nil || *volAfterScan.Title != "Curated Vol 1" || volAfterScan.Summary != nil {
		t.Fatalf("locked volume fields did not survive rescan: %+v", volAfterScan)
	}
	var gotColoristNames []string
	for _, c := range volAfterScan.Credits {
		if c.Role == string(domain.CreditRoleInker) {
			t.Fatalf("locked cleared Inker credit reappeared after rescan: %+v", c)
		}
		if c.Role == string(domain.CreditRoleColorist) {
			gotColoristNames = append(gotColoristNames, c.Name)
		}
	}
	if !slices.Equal(gotColoristNames, []string{"Rescan Colorist"}) {
		t.Fatalf("unlocked Colorist should update on rescan, got %v", gotColoristNames)
	}
	if len(volAfterScan.Memberships) != 2 || volAfterScan.Memberships[0].SeriesID != sOther.ID || !volAfterScan.Memberships[0].IsPrimary || *volAfterScan.Memberships[0].Position != 7.5 {
		t.Fatalf("manual memberships did not survive rescan: %+v", volAfterScan.Memberships)
	}
	// Cover-volume protection: setting sOther.cover_volume_id = volID blocks removing sOther membership with ErrConflict.
	if _, err := db.Exec(ctx, `UPDATE series SET cover_volume_id = $1 WHERE id = $2`, volID, sOther.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UpdateVolumeMetadata(ctx, curator, volID, app.UpdateVolumeMetadataRequest{
		Revision:    volAfterScan.Revision,
		Memberships: app.OptionalValue([]app.VolumeMembershipInput{}),
	}); !errors.Is(err, app.ErrConflict) {
		t.Fatalf("removing cover_volume_id membership err = %v, want ErrConflict", err)
	}
}

type failingEventTx struct {
	storage.Tx
	failErr error
}

func (f failingEventTx) Events() storage.EventRepository {
	return failingEventRepo{EventRepository: f.Tx.Events(), failErr: f.failErr}
}

type failingEventRepo struct {
	storage.EventRepository
	failErr error
}

func (f failingEventRepo) AppendEvent(context.Context, *domain.DomainEvent) error {
	return f.failErr
}

type injectEventFailTransactor struct {
	inner   *postgres.Transactor
	failErr error
}

func (t injectEventFailTransactor) WithTx(ctx context.Context, fn func(storage.Tx) error) error {
	return t.inner.WithTx(ctx, func(tx storage.Tx) error {
		return fn(failingEventTx{Tx: tx, failErr: t.failErr})
	})
}

func (t injectEventFailTransactor) WithReadCommittedTx(ctx context.Context, fn func(storage.Tx) error) error {
	return t.inner.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		return fn(failingEventTx{Tx: tx, failErr: t.failErr})
	})
}

func TestMetadataService_RollbackLeavesNoPartialChangesOrEvents(t *testing.T) {
	t.Parallel()
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	innerTx := postgres.NewTransactor(db.Pool)
	injectedErr := errors.New("injected outbox failure")
	svc, err := library.NewMetadataService(injectEventFailTransactor{inner: innerTx, failErr: injectedErr}, innerTx, library.MetadataServiceOptions{})
	if err != nil {
		t.Fatal(err)
	}

	var lib domain.Library
	var ser domain.Series
	var vol domain.Volume
	if err := innerTx.WithTx(ctx, func(tx storage.Tx) error {
		lib = domain.Library{Name: "RB", Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain(), MetadataPrecedence: domain.MetadataPrecedenceEmbeddedOverOnline, DefaultCoverPolicy: domain.CoverPolicyFirst}
		if err := tx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		ser = domain.Series{LibraryID: lib.ID, Title: "Original", TitleSort: "original", Status: domain.SeriesStatusOngoing}
		if err := tx.CatalogueWrites().CreateSeries(ctx, &ser); err != nil {
			return err
		}
		vol = domain.Volume{LibraryID: lib.ID, Kind: domain.VolumeKindVolume}
		return tx.CatalogueWrites().CreateVolume(ctx, &vol)
	}); err != nil {
		t.Fatal(err)
	}

	curator := domain.NewPrincipal(domain.User{ID: "u-cur", Username: "cur"}, []domain.Role{domain.BuiltInRoles()[1]}, domain.CredentialKindPassword, "c1", nil)
	before, err := svc.GetSeriesMetadata(ctx, curator, ser.ID)
	if err != nil {
		t.Fatal(err)
	}
	writer := "Rollback Author"
	if _, err := svc.UpdateSeriesMetadata(ctx, curator, ser.ID, app.UpdateSeriesMetadataRequest{
		Revision: before.Revision,
		Title:    app.OptionalValue("Should Roll Back"),
		Credits: app.OptionalValue([]app.CreditRolePatch{
			{Role: string(domain.CreditRoleWriter), Items: []app.CreditInput{{Name: &writer}}},
		}),
	}); !errors.Is(err, injectedErr) {
		t.Fatalf("expected injected rollback error, got %v", err)
	}

	after, err := svc.GetSeriesMetadata(ctx, curator, ser.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Title != "Original" || len(after.LockedFields) != 0 || len(after.Credits) != 0 {
		t.Fatalf("rollback leaked series changes: %+v", after)
	}
	if countMetadataEvents(ctx, t, db, domain.EventSeriesMetadataChanged, ser.ID) != 0 {
		t.Fatal("rollback leaked series outbox event")
	}

	volBefore, err := svc.GetVolumeMetadata(ctx, curator, vol.ID)
	if err != nil {
		t.Fatal(err)
	}
	pos := 1.0
	if _, err := svc.UpdateVolumeMetadata(ctx, curator, vol.ID, app.UpdateVolumeMetadataRequest{
		Revision: volBefore.Revision,
		Title:    app.OptionalValue("Should Roll Back Vol"),
		Credits: app.OptionalValue([]app.CreditRolePatch{
			{Role: string(domain.CreditRoleWriter), Items: []app.CreditInput{{Name: &writer}}},
		}),
		Memberships: app.OptionalValue([]app.VolumeMembershipInput{
			{SeriesID: ser.ID, IsPrimary: true, Kind: string(domain.MembershipKindSeries), Position: &pos},
		}),
	}); !errors.Is(err, injectedErr) {
		t.Fatalf("expected injected volume rollback error, got %v", err)
	}
	volAfter, err := svc.GetVolumeMetadata(ctx, curator, vol.ID)
	if err != nil {
		t.Fatal(err)
	}
	if volAfter.Title != nil || len(volAfter.LockedFields) != 0 || len(volAfter.Credits) != 0 || len(volAfter.Memberships) != 0 {
		t.Fatalf("rollback leaked volume changes: %+v", volAfter)
	}
	if countMetadataEvents(ctx, t, db, domain.EventVolumeMetadataChanged, vol.ID) != 0 {
		t.Fatal("rollback leaked volume outbox event")
	}
}

type hiddenMembershipLockFixture struct {
	tx                *postgres.Transactor
	svc               *library.MetadataService
	volID             string
	primarySeriesID   string
	secondarySeriesID string
	thirdSeriesID     string
	restrictedCurator *domain.Principal
	admin             *domain.Principal
}

func seedHiddenMembershipLockFixture(ctx context.Context, t *testing.T, db *testdb.TestDB) hiddenMembershipLockFixture {
	t.Helper()
	tx := postgres.NewTransactor(db.Pool)
	clockTime := time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)
	svc, err := library.NewMetadataService(tx, tx, library.MetadataServiceOptions{
		Now: func() time.Time {
			clockTime = clockTime.Add(time.Second)
			return clockTime
		},
	})
	if err != nil {
		t.Fatalf("NewMetadataService: %v", err)
	}

	var (
		lib    domain.Library
		sPrim  domain.Series
		sSec   domain.Series
		sThird domain.Series
		vol    domain.Volume
		allow  domain.Label
		curID  = "u-rcur-lock"
		roleID = "role-rcur-lock"
	)
	pos1, pos2 := 1.0, 2.0
	if err := tx.WithTx(ctx, func(st storage.Tx) error {
		lib = domain.Library{
			Name:               "LockVis",
			Mode:               domain.LibraryModeVirtual,
			ResolverChain:      domain.DefaultResolverChain(),
			MetadataPrecedence: domain.MetadataPrecedenceEmbeddedOverOnline,
			DefaultCoverPolicy: domain.CoverPolicyFirst,
		}
		if err := st.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		sPrim = domain.Series{LibraryID: lib.ID, Title: "Visible Primary", TitleSort: "visible primary", Status: domain.SeriesStatusOngoing}
		sSec = domain.Series{LibraryID: lib.ID, Title: "Hidden Secondary", TitleSort: "hidden secondary", Status: domain.SeriesStatusOngoing}
		sThird = domain.Series{LibraryID: lib.ID, Title: "Resolver Target", TitleSort: "resolver target", Status: domain.SeriesStatusOngoing}
		for _, s := range []*domain.Series{&sPrim, &sSec, &sThird} {
			if err := st.CatalogueWrites().CreateSeries(ctx, s); err != nil {
				return err
			}
		}
		title := "Original Vol Title"
		vol = domain.Volume{
			LibraryID:    lib.ID,
			Kind:         domain.VolumeKindVolume,
			Title:        &title,
			LockedFields: domain.FieldLocks{app.LockKeyMemberships: true},
		}
		if err := st.CatalogueWrites().CreateVolume(ctx, &vol); err != nil {
			return err
		}
		if err := st.SeriesMemberships().SetVolumeMemberships(ctx, vol.ID, []domain.SeriesMembership{
			{
				VolumeID:     vol.ID,
				SeriesID:     sPrim.ID,
				IsPrimary:    true,
				Kind:         domain.MembershipKindSeries,
				Position:     &pos1,
				Source:       domain.MembershipSourceManual,
				LockedFields: domain.FieldLocks{"membership": true},
			},
			{
				VolumeID:     vol.ID,
				SeriesID:     sSec.ID,
				IsPrimary:    false,
				Kind:         domain.MembershipKindSubSeries,
				Position:     &pos2,
				Source:       domain.MembershipSourceMetadata,
				LockedFields: domain.FieldLocks{"membership": true},
			},
		}); err != nil {
			return err
		}
		allow = domain.Label{ID: domain.MustNewID(), Scope: domain.LabelScopeServer, Name: "allow-prim"}
		if err := st.Labels().CreateLabel(ctx, &allow); err != nil {
			return err
		}
		return st.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  allow.ID,
			ItemType: domain.ItemTypeSeries,
			ItemID:   sPrim.ID,
		})
	}); err != nil {
		t.Fatalf("seed fixture: %v", err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO users (id, username) VALUES ($1, 'rcur-lock')`, curID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO roles (id, name, built_in, requires_allow_labels) VALUES ($1, 'Restricted Curator Lock', false, true)`, roleID); err != nil {
		t.Fatal(err)
	}
	for _, perm := range []domain.Permission{domain.PermissionLibraryRead, domain.PermissionMetadataEdit} {
		if _, err := db.Exec(ctx, `INSERT INTO role_permissions (role_id, permission) VALUES ($1, $2)`, roleID, string(perm)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, `INSERT INTO user_roles (user_id, role_id) VALUES ($1, $2)`, curID, roleID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO user_label_policies (user_id, label_id, effect) VALUES ($1, $2, 'ALLOW')`, curID, allow.ID); err != nil {
		t.Fatal(err)
	}
	restrictedRole := domain.Role{
		ID:                  roleID,
		Name:                "Restricted Curator Lock",
		RequiresAllowLabels: true,
		Permissions:         []domain.Permission{domain.PermissionLibraryRead, domain.PermissionMetadataEdit},
	}
	return hiddenMembershipLockFixture{
		tx:                tx,
		svc:               svc,
		volID:             vol.ID,
		primarySeriesID:   sPrim.ID,
		secondarySeriesID: sSec.ID,
		thirdSeriesID:     sThird.ID,
		restrictedCurator: domain.NewPrincipal(domain.User{ID: curID, Username: "rcur-lock"}, []domain.Role{restrictedRole}, domain.CredentialKindPassword, "c-rcur", nil),
		admin:             domain.NewPrincipal(domain.User{ID: "u-admin-lock", Username: "admin-lock"}, []domain.Role{domain.BuiltInRoles()[0]}, domain.CredentialKindPassword, "c-adm", nil),
	}
}

func assertUnrestrictedMemberships(
	ctx context.Context,
	t *testing.T,
	tx *postgres.Transactor,
	volID, primID, secID string,
	wantLocked bool,
) {
	t.Helper()
	var rows []domain.SeriesMembership
	if err := tx.WithReadCommittedTx(ctx, func(st storage.Tx) error {
		var err error
		rows, err = st.SeriesMemberships().ListMembershipsByVolume(ctx, volID)
		return err
	}); err != nil {
		t.Fatalf("ListMembershipsByVolume: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("unrestricted memberships len = %d, want 2: %+v", len(rows), rows)
	}
	check := func(got domain.SeriesMembership, wantSeries string, wantPrim bool, wantKind domain.MembershipKind, wantPos float64, wantSrc domain.MembershipSource) {
		t.Helper()
		if got.SeriesID != wantSeries || got.IsPrimary != wantPrim || got.Kind != wantKind || got.Source != wantSrc {
			t.Fatalf("membership mismatch: got %+v", got)
		}
		if got.Position == nil || *got.Position != wantPos {
			t.Fatalf("membership %s position = %v, want %v", wantSeries, got.Position, wantPos)
		}
		if got.LockedFields.IsLocked("membership") != wantLocked || (wantLocked && len(got.LockedFields) != 1) || (!wantLocked && len(got.LockedFields) != 0) {
			t.Fatalf("membership %s locked_fields = %+v, want locked=%t", wantSeries, got.LockedFields, wantLocked)
		}
	}
	check(rows[0], primID, true, domain.MembershipKindSeries, 1.0, domain.MembershipSourceManual)
	check(rows[1], secID, false, domain.MembershipKindSubSeries, 2.0, domain.MembershipSourceMetadata)
}

func TestMetadataService_HiddenMembershipLockDeniedAndVisibleLockControl(t *testing.T) {
	t.Parallel()
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	fx := seedHiddenMembershipLockFixture(ctx, t, db)

	var beforeTitle string
	var beforeLocks []byte
	var beforeUpdated time.Time
	if err := db.QueryRow(ctx, `SELECT title, locked_fields, updated_at FROM volumes WHERE id = $1`, fx.volID).Scan(&beforeTitle, &beforeLocks, &beforeUpdated); err != nil {
		t.Fatal(err)
	}

	rcurSnap, err := fx.svc.GetVolumeMetadata(ctx, fx.restrictedCurator, fx.volID)
	if err != nil {
		t.Fatalf("restricted GET: %v", err)
	}
	if len(rcurSnap.Memberships) != 1 || rcurSnap.Memberships[0].SeriesID != fx.primarySeriesID {
		t.Fatalf("restricted snapshot leaked hidden membership: %+v", rcurSnap.Memberships)
	}

	for _, tc := range []struct {
		name string
		req  app.UpdateVolumeMetadataRequest
	}{
		{name: "unlock only", req: app.UpdateVolumeMetadataRequest{Revision: rcurSnap.Revision, LockedFields: app.OptionalValue(map[string]bool{app.LockKeyMemberships: false})}},
		{name: "lock only", req: app.UpdateVolumeMetadataRequest{Revision: rcurSnap.Revision, LockedFields: app.OptionalValue(map[string]bool{app.LockKeyMemberships: true})}},
		{name: "scalar plus unlock", req: app.UpdateVolumeMetadataRequest{Revision: rcurSnap.Revision, Title: app.OptionalValue("Should Not Persist"), LockedFields: app.OptionalValue(map[string]bool{app.LockKeyMemberships: false})}},
		{name: "scalar plus lock", req: app.UpdateVolumeMetadataRequest{Revision: rcurSnap.Revision, Title: app.OptionalValue("Should Not Persist"), LockedFields: app.OptionalValue(map[string]bool{app.LockKeyMemberships: true})}},
	} {
		t.Run("denied/"+tc.name, func(t *testing.T) {
			if _, err := fx.svc.UpdateVolumeMetadata(ctx, fx.restrictedCurator, fx.volID, tc.req); !errors.Is(err, app.ErrNotFound) {
				t.Fatalf("UpdateVolumeMetadata(%s) err = %v, want ErrNotFound", tc.name, err)
			}
		})
	}

	assertUnrestrictedMemberships(ctx, t, fx.tx, fx.volID, fx.primarySeriesID, fx.secondarySeriesID, true)
	var afterTitle string
	var afterLocks []byte
	var afterUpdated time.Time
	if err := db.QueryRow(ctx, `SELECT title, locked_fields, updated_at FROM volumes WHERE id = $1`, fx.volID).Scan(&afterTitle, &afterLocks, &afterUpdated); err != nil {
		t.Fatal(err)
	}
	if afterTitle != beforeTitle || !bytes.Equal(afterLocks, beforeLocks) || !afterUpdated.Equal(beforeUpdated) {
		t.Fatalf("denied lock edits mutated volume: title=%q locks=%s updated=%s", afterTitle, afterLocks, afterUpdated)
	}
	rcurAfter, err := fx.svc.GetVolumeMetadata(ctx, fx.restrictedCurator, fx.volID)
	if err != nil {
		t.Fatal(err)
	}
	if rcurAfter.Revision != rcurSnap.Revision {
		t.Fatalf("restricted revision changed after denied edits: got %s want %s", rcurAfter.Revision, rcurSnap.Revision)
	}
	if n := countMetadataEvents(ctx, t, db, domain.EventVolumeMetadataChanged, fx.volID); n != 0 {
		t.Fatalf("denied lock edits emitted %d events, want 0", n)
	}

	// Visible control: admin unlocks memberships; MANUAL source protection remains distinct from row/parent lock.
	admSnap, err := fx.svc.GetVolumeMetadata(ctx, fx.admin, fx.volID)
	if err != nil {
		t.Fatal(err)
	}
	unlockedSnap, err := fx.svc.UpdateVolumeMetadata(ctx, fx.admin, fx.volID, app.UpdateVolumeMetadataRequest{
		Revision:     admSnap.Revision,
		LockedFields: app.OptionalValue(map[string]bool{app.LockKeyMemberships: false}),
	})
	if err != nil {
		t.Fatalf("admin unlock memberships: %v", err)
	}
	assertUnrestrictedMemberships(ctx, t, fx.tx, fx.volID, fx.primarySeriesID, fx.secondarySeriesID, false)
	if unlockedSnap.LockedFields[app.LockKeyMemberships] {
		t.Fatalf("expected parent memberships lock cleared: %+v", unlockedSnap.LockedFields)
	}
	if len(unlockedSnap.Memberships) != 2 || !unlockedSnap.Memberships[0].Locked || unlockedSnap.Memberships[1].Locked {
		t.Fatalf("expected MANUAL primary locked=true and METADATA secondary locked=false, got %+v", unlockedSnap.Memberships)
	}

	// Re-lock control before testing auto-sync on unlocked state.
	relockedSnap, err := fx.svc.UpdateVolumeMetadata(ctx, fx.admin, fx.volID, app.UpdateVolumeMetadataRequest{
		Revision:     unlockedSnap.Revision,
		LockedFields: app.OptionalValue(map[string]bool{app.LockKeyMemberships: true}),
	})
	if err != nil {
		t.Fatalf("admin relock memberships: %v", err)
	}
	if !relockedSnap.LockedFields[app.LockKeyMemberships] || !relockedSnap.Memberships[1].Locked {
		t.Fatalf("expected parent relock to report locked=true on memberships: %+v", relockedSnap)
	}
	if n := countMetadataEvents(ctx, t, db, domain.EventVolumeMetadataChanged, fx.volID); n != 2 {
		t.Fatalf("expected 2 volume.metadata_changed events after unlock+relock, got %d", n)
	}

	// Unlock again and confirm SyncResolverMemberships preserves MANUAL primary while reconciling unlocked METADATA secondary.
	unlockedAgain, err := fx.svc.UpdateVolumeMetadata(ctx, fx.admin, fx.volID, app.UpdateVolumeMetadataRequest{
		Revision:     relockedSnap.Revision,
		LockedFields: app.OptionalValue(map[string]bool{app.LockKeyMemberships: false}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if unlockedAgain.LockedFields[app.LockKeyMemberships] {
		t.Fatal("expected memberships unlocked before SyncResolverMemberships")
	}
	pos3 := 3.0
	if err := fx.tx.WithTx(ctx, func(st storage.Tx) error {
		return st.SeriesMemberships().SyncResolverMemberships(ctx, fx.volID, []domain.SeriesMembership{
			{VolumeID: fx.volID, SeriesID: fx.thirdSeriesID, IsPrimary: true, Kind: domain.MembershipKindSeries, Position: &pos3, Source: domain.MembershipSourceResolver},
		})
	}); err != nil {
		t.Fatalf("SyncResolverMemberships: %v", err)
	}
	var synced []domain.SeriesMembership
	if err := fx.tx.WithReadCommittedTx(ctx, func(st storage.Tx) error {
		var sErr error
		synced, sErr = st.SeriesMemberships().ListMembershipsByVolume(ctx, fx.volID)
		return sErr
	}); err != nil {
		t.Fatal(err)
	}
	if len(synced) != 1 || synced[0].SeriesID != fx.primarySeriesID || !synced[0].IsPrimary || synced[0].Source != domain.MembershipSourceManual {
		t.Fatalf("expected MANUAL primary preserved and unlocked METADATA secondary reconciled, got %+v", synced)
	}
}

func TestMetadataService_SortKeyRefreshLocksAndNoOp(t *testing.T) {
	t.Parallel()
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	transactor := postgres.NewTransactor(db.Pool)
	baseNow := time.Date(2027, 1, 2, 1, 0, 0, 0, time.UTC)
	curNow := baseNow
	svc, err := library.NewMetadataService(transactor, transactor, library.MetadataServiceOptions{
		Now: func() time.Time { return curNow },
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		admin *domain.Principal
		serID string
		volID string
	)
	kana := "しんげきのきょじん"
	volSort := "Book 2, The"
	if err := transactor.WithTx(ctx, func(tx storage.Tx) error {
		lib := domain.Library{Name: "MetaSortSvc", Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain(), MetadataPrecedence: domain.MetadataPrecedenceEmbeddedOverOnline, DefaultCoverPolicy: domain.CoverPolicyFirst}
		if err := tx.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		adminRole := domain.BuiltInRoles()[0]
		u := domain.User{ID: "u-meta-sort-svc", Username: "meta-sort-svc"}
		if err := tx.Users().CreateUser(ctx, &u); err != nil {
			return err
		}
		admin = domain.NewPrincipal(u, []domain.Role{adminRole}, domain.CredentialKindPassword, "c-mss", nil)
		ser := domain.Series{
			LibraryID: lib.ID, Title: "The Attack", ReadingKana: &kana, Status: domain.SeriesStatusOngoing,
			CreatedAt: baseNow, UpdatedAt: baseNow,
		}
		if err := tx.CatalogueWrites().CreateSeries(ctx, &ser); err != nil {
			return err
		}
		serID = ser.ID
		vt := "The Book 2"
		vol := domain.Volume{LibraryID: lib.ID, Kind: domain.VolumeKindVolume, Title: &vt, TitleSort: &volSort, CreatedAt: baseNow, UpdatedAt: baseNow}
		if err := tx.CatalogueWrites().CreateVolume(ctx, &vol); err != nil {
			return err
		}
		volID = vol.ID
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Missing language with explicit reading_kana keeps kana.
	snap, err := svc.GetSeriesMetadata(ctx, admin, serID)
	if err != nil {
		t.Fatal(err)
	}
	if snap.TitleSort != kana {
		t.Fatalf("initial title_sort = %q, want kana %q", snap.TitleSort, kana)
	}

	// Switching language to "en" regenerates from Title with article stripping while preserving internal ReadingKana.
	curNow = baseNow.Add(time.Minute)
	snap, err = svc.UpdateSeriesMetadata(ctx, admin, serID, app.UpdateSeriesMetadataRequest{
		Revision: snap.Revision,
		Language: app.OptionalValue("en"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if snap.TitleSort != "attack" {
		t.Fatalf("en language switch title_sort = %q, want %q", snap.TitleSort, "attack")
	}
	if got := testdb.QueryVal[string](ctx, t, db, `SELECT reading_kana FROM series WHERE id = $1`, serID); got != kana {
		t.Fatalf("reading_kana lost during language edit: %q", got)
	}

	// Switching language to "ja" regenerates from preserved internal reading_kana.
	curNow = baseNow.Add(2 * time.Minute)
	snap, err = svc.UpdateSeriesMetadata(ctx, admin, serID, app.UpdateSeriesMetadataRequest{
		Revision: snap.Revision,
		Language: app.OptionalValue("ja"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if snap.TitleSort != kana {
		t.Fatalf("ja language switch title_sort = %q, want kana %q", snap.TitleSort, kana)
	}

	// Explicit manual title_sort locks it; subsequent title/language changes preserve it byte-exact.
	curNow = baseNow.Add(3 * time.Minute)
	snap, err = svc.UpdateSeriesMetadata(ctx, admin, serID, app.UpdateSeriesMetadataRequest{
		Revision:  snap.Revision,
		TitleSort: app.OptionalValue("Manual Exact"),
	})
	if err != nil {
		t.Fatal(err)
	}
	curNow = baseNow.Add(4 * time.Minute)
	snap, err = svc.UpdateSeriesMetadata(ctx, admin, serID, app.UpdateSeriesMetadataRequest{
		Revision: snap.Revision,
		Title:    app.OptionalValue("Der Turm"),
		Language: app.OptionalValue("de"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if snap.TitleSort != "Manual Exact" {
		t.Fatalf("locked title_sort overwritten: %q", snap.TitleSort)
	}

	// Unlocking title_sort regenerates from final metadata ("der turm" -> "turm").
	curNow = baseNow.Add(5 * time.Minute)
	snap, err = svc.UpdateSeriesMetadata(ctx, admin, serID, app.UpdateSeriesMetadataRequest{
		Revision:     snap.Revision,
		LockedFields: app.OptionalValue(map[string]bool{app.LockKeyTitleSort: false}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if snap.TitleSort != "turm" {
		t.Fatalf("unlock did not regenerate title_sort: got %q want turm", snap.TitleSort)
	}

	// No-op edit emits no event and does not bump UpdatedAt.
	eventsBefore := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, serID)
	prevUpd := snap.UpdatedAt
	curNow = baseNow.Add(6 * time.Minute)
	snap, err = svc.UpdateSeriesMetadata(ctx, admin, serID, app.UpdateSeriesMetadataRequest{
		Revision: snap.Revision,
		Language: app.OptionalValue("de"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !snap.UpdatedAt.Equal(prevUpd) {
		t.Fatalf("no-op bumped updated_at: %s -> %s", prevUpd, snap.UpdatedAt)
	}
	if after := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, serID); after != eventsBefore {
		t.Fatalf("no-op emitted event: before=%d after=%d", eventsBefore, after)
	}

	// Volume metadata edit preserves internal volumes.title_sort untouched.
	vSnap, err := svc.GetVolumeMetadata(ctx, admin, volID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.UpdateVolumeMetadata(ctx, admin, volID, app.UpdateVolumeMetadataRequest{
		Revision: vSnap.Revision,
		Summary:  app.OptionalValue("Updated summary"),
	}); err != nil {
		t.Fatal(err)
	}
	if got := testdb.QueryVal[string](ctx, t, db, `SELECT title_sort FROM volumes WHERE id = $1`, volID); got != volSort {
		t.Fatalf("volume title_sort clobbered by summary edit: got %q want %q", got, volSort)
	}
}
