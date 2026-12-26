package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
)

func buildAPIMetadataCBZ(t *testing.T, xmlBody string, imgData []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create("ComicInfo.xml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte(xmlBody)); err != nil {
		t.Fatal(err)
	}
	img, err := zw.Create("001.jpg")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := img.Write(imgData); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestDaemonMetadataAPI_AuthzCSRFVisibilityAndRescan(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_BASE_URL=http://localhost:8080/comics",
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	userRepo := postgres.NewUserRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, "http://localhost:8080/comics/api/v1/auth/setup")
	if err != nil {
		t.Fatalf("bootstrap.NewSetup: %v", err)
	}
	defer setup.Close()

	daemonSvcs, err := newDaemonServices(db.Pool, cfg, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices: %v", err)
	}
	if daemonSvcs.app == nil || daemonSvcs.app.Metadata == nil {
		t.Fatal("expected newDaemonServices to wire MetadataService")
	}

	reg := BuildRegistryWithServices(cfg, daemonSvcs.app)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	srv, err := api.NewServer(api.ServerOptions{
		Config:   cfg,
		Logger:   discardLogger,
		Listener: ln,
		Registry: reg,
	})
	if err != nil {
		_ = ln.Close()
		t.Fatalf("api.NewServer: %v", err)
	}
	defer func() { _ = srv.Close() }()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	admin := createTestUserWithPassword(ctx, t, userRepo, "meta-admin", "admin-pass-123", domain.RoleAdminID)
	curator := createTestUserWithPassword(ctx, t, userRepo, "meta-curator", "curator-pass-123", domain.RoleCuratorID)
	reader := createTestUserWithPassword(ctx, t, userRepo, "meta-reader", "reader-pass-123", domain.RoleReaderID)
	restrictedCurator := createTestUserWithPassword(ctx, t, userRepo, "meta-rcur", "rcur-pass-123", "")

	// Custom role: metadata:edit + library:read + requires_allow_labels.
	if _, err := db.Exec(ctx, `INSERT INTO roles (id, name, built_in, requires_allow_labels) VALUES ('role-rcur', 'Restricted Curator', false, true)`); err != nil {
		t.Fatal(err)
	}
	for _, perm := range []domain.Permission{domain.PermissionLibraryRead, domain.PermissionMetadataEdit} {
		if _, err := db.Exec(ctx, `INSERT INTO role_permissions (role_id, permission) VALUES ('role-rcur', $1)`, string(perm)); err != nil {
			t.Fatal(err)
		}
	}
	if err := userRepo.AssignUserRole(ctx, restrictedCurator.ID, "role-rcur"); err != nil {
		t.Fatal(err)
	}

	// Custom role: metadata:edit only (no library:read).
	metaOnly := createTestUserWithPassword(ctx, t, userRepo, "meta-only", "metaonly-pass-123", "")
	if _, err := db.Exec(ctx, `INSERT INTO roles (id, name, built_in, requires_allow_labels) VALUES ('role-meta-only', 'Meta Only', false, false)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO role_permissions (role_id, permission) VALUES ('role-meta-only', $1)`, string(domain.PermissionMetadataEdit)); err != nil {
		t.Fatal(err)
	}
	if err := userRepo.AssignUserRole(ctx, metaOnly.ID, "role-meta-only"); err != nil {
		t.Fatal(err)
	}

	adminReadPAT := createTestPAT(ctx, t, userRepo, admin.ID, []domain.PATScope{domain.ScopeRead})
	readerMetaPAT := createTestPAT(ctx, t, userRepo, reader.ID, []domain.PATScope{domain.ScopeMetadataWrite})
	curatorMetaPAT := createTestPAT(ctx, t, userRepo, curator.ID, []domain.PATScope{domain.ScopeMetadataWrite})

	// Seed a real library with CBZ archives and index via scanner.
	tx := postgres.NewTransactor(db.Pool)
	rootDir := filepath.Join(t.TempDir(), "root")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bookPath := filepath.Join(rootDir, "series_01.cbz")
	if err := os.WriteFile(bookPath, buildAPIMetadataCBZ(t, `<?xml version="1.0" encoding="utf-8"?>
<ComicInfo>
  <Series>Saga</Series>
  <Number>1</Number>
  <Title>Issue 1</Title>
  <Publisher>Original Pub</Publisher>
  <Writer>Original Writer</Writer>
  <Colorist>Original Colorist</Colorist>
</ComicInfo>`, []byte("api-v1")), 0o644); err != nil {
		t.Fatal(err)
	}

	var lib domain.Library
	var hiddenSec domain.Series
	var allowLbl, restrictLbl domain.Label
	if err := tx.WithTx(ctx, func(st storage.Tx) error {
		lib = domain.Library{Name: "API Meta Lib", Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain(), MetadataPrecedence: domain.MetadataPrecedenceEmbeddedOverOnline, DefaultCoverPolicy: domain.CoverPolicyFirst}
		if err := st.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		root := domain.LibraryRoot{LibraryID: lib.ID, Path: domain.NewPathIdentity([]byte(rootDir)), State: domain.LibraryRootStateOnline}
		if err := st.Libraries().CreateLibraryRoot(ctx, &root); err != nil {
			return err
		}
		hiddenSec = domain.Series{LibraryID: lib.ID, Title: "Hidden Secondary", TitleSort: "hidden secondary", Status: domain.SeriesStatusOngoing}
		if err := st.CatalogueWrites().CreateSeries(ctx, &hiddenSec); err != nil {
			return err
		}
		allowLbl = domain.Label{ID: domain.MustNewID(), Scope: domain.LabelScopeServer, Name: "allowed"}
		restrictLbl = domain.Label{ID: domain.MustNewID(), Scope: domain.LabelScopeServer, Name: "restricted"}
		if err := st.Labels().CreateLabel(ctx, &allowLbl); err != nil {
			return err
		}
		return st.Labels().CreateLabel(ctx, &restrictLbl)
	}); err != nil {
		t.Fatal(err)
	}

	sc, err := scanner.NewScanner(tx, scanner.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if res, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res.IndexedCount != 1 {
		t.Fatalf("scan: res=%+v err=%v", res, err)
	}

	var seriesID, volID string
	if err := db.QueryRow(ctx, `SELECT id FROM series WHERE library_id = $1 AND title = 'Saga'`, lib.ID).Scan(&seriesID); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT id FROM volumes WHERE library_id = $1`, lib.ID).Scan(&volID); err != nil {
		t.Fatal(err)
	}

	// Attach hidden secondary membership and grant restrictedCurator ALLOW only on primary seriesID.
	pos2 := 2.0
	if err := tx.WithTx(ctx, func(st storage.Tx) error {
		if err := st.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  allowLbl.ID,
			ItemType: domain.ItemTypeSeries,
			ItemID:   seriesID,
		}); err != nil {
			return err
		}
		if err := st.Labels().SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{
			UserID:  restrictedCurator.ID,
			LabelID: allowLbl.ID,
			Effect:  domain.PolicyEffectAllow,
		}); err != nil {
			return err
		}
		if err := st.Labels().AssignItemLabel(ctx, &domain.ItemLabel{
			LabelID:  restrictLbl.ID,
			ItemType: domain.ItemTypeSeries,
			ItemID:   hiddenSec.ID,
		}); err != nil {
			return err
		}
		if err := st.Labels().SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{
			UserID:  reader.ID,
			LabelID: restrictLbl.ID,
			Effect:  domain.PolicyEffectRestrict,
		}); err != nil {
			return err
		}
		existing, err := st.SeriesMemberships().ListMembershipsByVolume(ctx, volID)
		if err != nil {
			return err
		}
		next := make([]domain.SeriesMembership, len(existing)+1)
		copy(next, existing)
		next[len(existing)] = domain.SeriesMembership{
			VolumeID:  volID,
			SeriesID:  hiddenSec.ID,
			IsPrimary: false,
			Kind:      domain.MembershipKindSubSeries,
			Position:  &pos2,
			Source:    domain.MembershipSourceMetadata,
		}
		return st.SeriesMemberships().SetVolumeMemberships(ctx, volID, next)
	}); err != nil {
		t.Fatal(err)
	}

	// Seed a known chapter range (D9).
	if _, err := db.Exec(ctx, `UPDATE volumes SET chapter_start = 1, chapter_end = 6, chapter_range_source = 'ARCHIVE' WHERE id = $1`, volID); err != nil {
		t.Fatal(err)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	doReq := func(method, path, body, user, pass, pat string, cookie *http.Cookie, csrf string) (*http.Response, []byte) {
		t.Helper()
		var rd io.Reader
		if body != "" {
			rd = bytes.NewBufferString(body)
		}
		req, err := http.NewRequest(method, ts.URL+path, rd)
		if err != nil {
			t.Fatal(err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if user != "" {
			req.SetBasicAuth(user, pass)
		}
		if pat != "" {
			req.Header.Set("X-API-Key", pat)
		}
		if cookie != nil {
			req.AddCookie(cookie)
		}
		if csrf != "" {
			req.Header.Set("X-CSRF-Token", csrf)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, b
	}

	seriesPath := "/comics/api/v1/series/" + seriesID + "/metadata"
	volPath := "/comics/api/v1/volumes/" + volID + "/metadata"

	// 1. Anonymous denied 401 on GET, HEAD, PATCH.
	for _, m := range []string{http.MethodGet, http.MethodHead, http.MethodPatch} {
		resp, _ := doReq(m, seriesPath, "", "", "", "", nil, "")
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("anon %s %s = %d, want 401", m, seriesPath, resp.StatusCode)
		}
	}

	// 2. Role & PAT matrix.
	resp, body := doReq(http.MethodGet, seriesPath, "", "meta-reader", "reader-pass-123", "", nil, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("reader GET = %d (%s)", resp.StatusCode, string(body))
	}
	var serSnap app.SeriesMetadataSnapshot
	if err := json.Unmarshal(body, &serSnap); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, user, pass, pat string
		want                  int
	}{
		{"reader basic", "meta-reader", "reader-pass-123", "", http.StatusForbidden},
		{"meta-only no library:read", "meta-only", "metaonly-pass-123", "", http.StatusForbidden},
		{"admin read-only PAT", "", "", adminReadPAT, http.StatusForbidden},
		{"reader metadata:write PAT", "", "", readerMetaPAT, http.StatusForbidden},
		{"curator metadata:write PAT", "", "", curatorMetaPAT, http.StatusOK},
		{"admin basic", "meta-admin", "admin-pass-123", "", http.StatusOK},
	} {
		t.Run("authz/"+tc.name, func(t *testing.T) {
			r, b := doReq(http.MethodPatch, seriesPath, `{"revision":"`+serSnap.Revision+`"}`, tc.user, tc.pass, tc.pat, nil, "")
			if r.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d (%s)", r.StatusCode, tc.want, string(b))
			}
		})
	}

	// 3. Cookie session + CSRF check.
	loginResp, loginBody := doReq(http.MethodPost, "/comics/api/v1/auth/login", `{"username":"meta-curator","password":"curator-pass-123"}`, "", "", "", nil, "")
	if loginResp.StatusCode != http.StatusOK {
		t.Fatalf("login failed: %d (%s)", loginResp.StatusCode, string(loginBody))
	}
	var loginRes struct {
		CSRFToken string `json:"csrf_token"`
	}
	if err := json.Unmarshal(loginBody, &loginRes); err != nil || loginRes.CSRFToken == "" {
		t.Fatalf("missing csrf_token in login response: %s", string(loginBody))
	}
	var sessCookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		if c.Name == "tobiten_session" {
			sessCookie = c
		}
	}
	if sessCookie == nil {
		t.Fatal("missing tobiten_session cookie")
	}
	if r, _ := doReq(http.MethodPatch, seriesPath, `{"revision":"`+serSnap.Revision+`","publisher":"Blocked"}`, "", "", "", sessCookie, ""); r.StatusCode != http.StatusForbidden {
		t.Fatalf("cookie PATCH without CSRF = %d, want 403", r.StatusCode)
	}
	if r, _ := doReq(http.MethodPatch, seriesPath, `{"revision":"`+serSnap.Revision+`","publisher":"Blocked"}`, "", "", "", sessCookie, "wrong-csrf"); r.StatusCode != http.StatusForbidden {
		t.Fatalf("cookie PATCH with bad CSRF = %d, want 403", r.StatusCode)
	}
	okCSRFResp, okCSRFBody := doReq(http.MethodPatch, seriesPath, `{"revision":"`+serSnap.Revision+`","publisher":"Curated Pub"}`, "", "", "", sessCookie, loginRes.CSRFToken)
	if okCSRFResp.StatusCode != http.StatusOK {
		t.Fatalf("cookie PATCH with valid CSRF = %d (%s)", okCSRFResp.StatusCode, string(okCSRFBody))
	}

	// 4. Stale revision returns 409; D9 chapter range field returns 400.
	if r, _ := doReq(http.MethodPatch, seriesPath, `{"revision":"`+serSnap.Revision+`","publisher":"Stale"}`, "meta-curator", "curator-pass-123", "", nil, ""); r.StatusCode != http.StatusConflict {
		t.Fatalf("stale revision PATCH = %d, want 409", r.StatusCode)
	}

	// 5. Hidden secondary membership: restrictedCurator sees only primary and cannot modify memberships (404).
	rcurResp, rcurBody := doReq(http.MethodGet, volPath, "", "meta-rcur", "rcur-pass-123", "", nil, "")
	if rcurResp.StatusCode != http.StatusOK {
		t.Fatalf("rcur GET vol metadata = %d (%s)", rcurResp.StatusCode, string(rcurBody))
	}
	var rcurVolSnap app.VolumeMetadataSnapshot
	if err := json.Unmarshal(rcurBody, &rcurVolSnap); err != nil {
		t.Fatal(err)
	}
	if len(rcurVolSnap.Memberships) != 1 || rcurVolSnap.Memberships[0].SeriesID != seriesID {
		t.Fatalf("rcur leaked hidden membership: %+v", rcurVolSnap.Memberships)
	}
	if r, _ := doReq(http.MethodPatch, volPath, `{"revision":"`+rcurVolSnap.Revision+`","memberships":[]}`, "meta-rcur", "rcur-pass-123", "", nil, ""); r.StatusCode != http.StatusNotFound {
		t.Fatalf("rcur membership edit with hidden secondary = %d, want 404", r.StatusCode)
	}
	if r, _ := doReq(http.MethodPatch, volPath, `{"revision":"`+rcurVolSnap.Revision+`","chapter_start":2}`, "meta-curator", "curator-pass-123", "", nil, ""); r.StatusCode != http.StatusBadRequest {
		t.Fatalf("D9 chapter_start PATCH = %d, want 400", r.StatusCode)
	}

	// 6. Full admin edits volume title and clears Writer role, then rescan verifies survival.
	admVolResp, admVolBody := doReq(http.MethodGet, volPath, "", "meta-admin", "admin-pass-123", "", nil, "")
	if admVolResp.StatusCode != http.StatusOK {
		t.Fatalf("admin GET vol = %d (%s)", admVolResp.StatusCode, string(admVolBody))
	}
	var admVolSnap app.VolumeMetadataSnapshot
	if err := json.Unmarshal(admVolBody, &admVolSnap); err != nil {
		t.Fatal(err)
	}
	if r, b := doReq(http.MethodPatch, volPath, `{"revision":"`+admVolSnap.Revision+`","title":"Pinned Vol","credits":[{"role":"WRITER","items":[]}]}`, "meta-admin", "admin-pass-123", "", nil, ""); r.StatusCode != http.StatusOK {
		t.Fatalf("admin PATCH vol = %d (%s)", r.StatusCode, string(b))
	}

	time.Sleep(15 * time.Millisecond)
	if err := os.WriteFile(bookPath, buildAPIMetadataCBZ(t, `<?xml version="1.0" encoding="utf-8"?>
<ComicInfo>
  <Series>Saga</Series>
  <Number>1</Number>
  <Title>Rescan Title</Title>
  <Publisher>Rescan Pub</Publisher>
  <Writer>Rescan Writer</Writer>
  <Colorist>Rescan Colorist</Colorist>
</ComicInfo>`, []byte("api-v2")), 0o644); err != nil {
		t.Fatal(err)
	}
	if res2, err := sc.ScanLibrary(ctx, lib.ID, scanner.ScanOptions{}); err != nil || res2.ModifiedCount != 1 {
		t.Fatalf("rescan: res=%+v err=%v", res2, err)
	}

	afterSerResp, afterSerBody := doReq(http.MethodGet, "/comics/api/v1/series/"+seriesID, "", "meta-admin", "admin-pass-123", "", nil, "")
	if afterSerResp.StatusCode != http.StatusOK || !bytes.Contains(afterSerBody, []byte(`"Curated Pub"`)) {
		t.Fatalf("curated series publisher did not survive rescan: %d %s", afterSerResp.StatusCode, string(afterSerBody))
	}
	afterVolResp, afterVolBody := doReq(http.MethodGet, volPath, "", "meta-admin", "admin-pass-123", "", nil, "")
	if afterVolResp.StatusCode != http.StatusOK {
		t.Fatalf("GET vol after rescan: %d %s", afterVolResp.StatusCode, string(afterVolBody))
	}
	var afterVol app.VolumeMetadataSnapshot
	if err := json.Unmarshal(afterVolBody, &afterVol); err != nil {
		t.Fatal(err)
	}
	if afterVol.Title == nil || *afterVol.Title != "Pinned Vol" {
		t.Fatalf("volume title did not survive rescan: %+v", afterVol)
	}
	for _, c := range afterVol.Credits {
		if c.Role == string(domain.CreditRoleWriter) {
			t.Fatalf("locked cleared Writer reappeared after rescan: %+v", c)
		}
	}

	// Verify atomic outbox events were recorded.
	var serEvents, volEvents int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'series.metadata_changed' AND aggregate_id = $1`, seriesID).Scan(&serEvents); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE kind = 'volume.metadata_changed' AND aggregate_id = $1`, volID).Scan(&volEvents); err != nil {
		t.Fatal(err)
	}
	if serEvents != 1 || volEvents != 1 {
		t.Fatalf("outbox events = (series:%d, volume:%d), want (1, 1)", serEvents, volEvents)
	}
}

func startMetadataTestDaemon(ctx context.Context, t *testing.T, db *testdb.TestDB) (*httptest.Server, *postgres.UserRepository) {
	t.Helper()
	cfg, err := config.Load(nil, config.WithoutEnvFile(), config.WithEnviron([]string{
		"TOBITEN_STORAGE_MODE=postgres",
		"TOBITEN_DATABASE_URL=" + db.URL,
		"TOBITEN_BASE_URL=http://localhost:8080/comics",
		"TOBITEN_LOG_FORMAT=json",
	}))
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	userRepo := postgres.NewUserRepository(db.Pool)
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	setup, err := bootstrap.NewSetup(ctx, userRepo, discardLogger, "http://localhost:8080/comics/api/v1/auth/setup")
	if err != nil {
		t.Fatalf("bootstrap.NewSetup: %v", err)
	}
	t.Cleanup(setup.Close)
	daemonSvcs, err := newDaemonServices(db.Pool, cfg, setup, userRepo)
	if err != nil {
		t.Fatalf("newDaemonServices: %v", err)
	}
	reg := BuildRegistryWithServices(cfg, daemonSvcs.app)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	srv, err := api.NewServer(api.ServerOptions{Config: cfg, Logger: discardLogger, Listener: ln, Registry: reg})
	if err != nil {
		_ = ln.Close()
		t.Fatalf("api.NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, userRepo
}

func doMetaJSONReq(t *testing.T, ts *httptest.Server, method, path, body, user, pass string) (int, []byte) {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = bytes.NewBufferString(body)
	}
	req, err := http.NewRequest(method, ts.URL+path, rd)
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if user != "" {
		req.SetBasicAuth(user, pass)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, b
}

func verifyDaemonMemberships(ctx context.Context, t *testing.T, tx *postgres.Transactor, volID, primID, secID string, wantLocked bool) {
	t.Helper()
	var rows []domain.SeriesMembership
	if err := tx.WithReadCommittedTx(ctx, func(st storage.Tx) error {
		var err error
		rows, err = st.SeriesMemberships().ListMembershipsByVolume(ctx, volID)
		return err
	}); err != nil {
		t.Fatalf("ListMembershipsByVolume: %v", err)
	}
	if len(rows) != 2 || rows[0].SeriesID != primID || !rows[0].IsPrimary || rows[0].Source != domain.MembershipSourceManual ||
		rows[1].SeriesID != secID || rows[1].IsPrimary || rows[1].Source != domain.MembershipSourceMetadata {
		t.Fatalf("unexpected unrestricted memberships: %+v", rows)
	}
	if rows[0].Position == nil || *rows[0].Position != 1.0 || rows[1].Position == nil || *rows[1].Position != 2.0 {
		t.Fatalf("unexpected membership positions: %+v", rows)
	}
	for _, r := range rows {
		if r.LockedFields.IsLocked("membership") != wantLocked || (wantLocked && len(r.LockedFields) != 1) || (!wantLocked && len(r.LockedFields) != 0) {
			t.Fatalf("membership %s locks=%+v, want locked=%t", r.SeriesID, r.LockedFields, wantLocked)
		}
	}
}

func TestDaemonMetadataAPI_HiddenMembershipLocksAndAmbiguousKeys(t *testing.T) {
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ts, userRepo := startMetadataTestDaemon(ctx, t, db)
	createTestUserWithPassword(ctx, t, userRepo, "lk-admin", "admin-pass-123", domain.RoleAdminID)
	rcur := createTestUserWithPassword(ctx, t, userRepo, "lk-rcur", "rcur-pass-123", "")
	if _, err := db.Exec(ctx, `INSERT INTO roles (id, name, built_in, requires_allow_labels) VALUES ('role-lk-rcur', 'Lock Restricted', false, true)`); err != nil {
		t.Fatal(err)
	}
	for _, perm := range []domain.Permission{domain.PermissionLibraryRead, domain.PermissionMetadataEdit} {
		if _, err := db.Exec(ctx, `INSERT INTO role_permissions (role_id, permission) VALUES ('role-lk-rcur', $1)`, string(perm)); err != nil {
			t.Fatal(err)
		}
	}
	if err := userRepo.AssignUserRole(ctx, rcur.ID, "role-lk-rcur"); err != nil {
		t.Fatal(err)
	}

	tx := postgres.NewTransactor(db.Pool)
	var lib domain.Library
	var prim, sec domain.Series
	var vol domain.Volume
	pos1, pos2 := 1.0, 2.0
	if err := tx.WithTx(ctx, func(st storage.Tx) error {
		lib = domain.Library{Name: "LockAPI", Mode: domain.LibraryModeVirtual, ResolverChain: domain.DefaultResolverChain(), MetadataPrecedence: domain.MetadataPrecedenceEmbeddedOverOnline, DefaultCoverPolicy: domain.CoverPolicyFirst}
		if err := st.Libraries().CreateLibrary(ctx, &lib); err != nil {
			return err
		}
		prim = domain.Series{LibraryID: lib.ID, Title: "Visible Primary", TitleSort: "visible primary", Status: domain.SeriesStatusOngoing}
		sec = domain.Series{LibraryID: lib.ID, Title: "Hidden Secondary", TitleSort: "hidden secondary", Status: domain.SeriesStatusOngoing}
		if err := st.CatalogueWrites().CreateSeries(ctx, &prim); err != nil {
			return err
		}
		if err := st.CatalogueWrites().CreateSeries(ctx, &sec); err != nil {
			return err
		}
		title := "Pinned Title"
		vol = domain.Volume{LibraryID: lib.ID, Kind: domain.VolumeKindVolume, Title: &title, LockedFields: domain.FieldLocks{app.LockKeyMemberships: true}}
		if err := st.CatalogueWrites().CreateVolume(ctx, &vol); err != nil {
			return err
		}
		if err := st.SeriesMemberships().SetVolumeMemberships(ctx, vol.ID, []domain.SeriesMembership{
			{VolumeID: vol.ID, SeriesID: prim.ID, IsPrimary: true, Kind: domain.MembershipKindSeries, Position: &pos1, Source: domain.MembershipSourceManual, LockedFields: domain.FieldLocks{"membership": true}},
			{VolumeID: vol.ID, SeriesID: sec.ID, IsPrimary: false, Kind: domain.MembershipKindSubSeries, Position: &pos2, Source: domain.MembershipSourceMetadata, LockedFields: domain.FieldLocks{"membership": true}},
		}); err != nil {
			return err
		}
		lbl := domain.Label{ID: domain.MustNewID(), Scope: domain.LabelScopeServer, Name: "allow-lk"}
		if err := st.Labels().CreateLabel(ctx, &lbl); err != nil {
			return err
		}
		if err := st.Labels().AssignItemLabel(ctx, &domain.ItemLabel{LabelID: lbl.ID, ItemType: domain.ItemTypeSeries, ItemID: prim.ID}); err != nil {
			return err
		}
		return st.Labels().SetUserLabelPolicy(ctx, &domain.UserLabelPolicy{UserID: rcur.ID, LabelID: lbl.ID, Effect: domain.PolicyEffectAllow})
	}); err != nil {
		t.Fatal(err)
	}

	serPath := "/comics/api/v1/series/" + prim.ID + "/metadata"
	volPath := "/comics/api/v1/volumes/" + vol.ID + "/metadata"

	// Finding 1: restricted curator lock/unlock edits denied with 404 and zero side effects.
	code, body := doMetaJSONReq(t, ts, http.MethodGet, volPath, "", "lk-rcur", "rcur-pass-123")
	if code != http.StatusOK {
		t.Fatalf("rcur GET vol = %d (%s)", code, string(body))
	}
	var rcurSnap app.VolumeMetadataSnapshot
	if err := json.Unmarshal(body, &rcurSnap); err != nil {
		t.Fatal(err)
	}
	if len(rcurSnap.Memberships) != 1 || rcurSnap.Memberships[0].SeriesID != prim.ID {
		t.Fatalf("rcur leaked hidden membership: %+v", rcurSnap.Memberships)
	}
	for _, payload := range []string{
		`{"revision":"` + rcurSnap.Revision + `","locked_fields":{"memberships":false}}`,
		`{"revision":"` + rcurSnap.Revision + `","locked_fields":{"memberships":true}}`,
		`{"revision":"` + rcurSnap.Revision + `","title":"Blocked","locked_fields":{"memberships":false}}`,
		`{"revision":"` + rcurSnap.Revision + `","title":"Blocked","locked_fields":{"memberships":true}}`,
	} {
		if c, b := doMetaJSONReq(t, ts, http.MethodPatch, volPath, payload, "lk-rcur", "rcur-pass-123"); c != http.StatusNotFound {
			t.Fatalf("rcur PATCH %s = %d (%s), want 404", payload, c, string(b))
		}
	}
	verifyDaemonMemberships(ctx, t, tx, vol.ID, prim.ID, sec.ID, true)
	var volTitle string
	var volEv int
	if err := db.QueryRow(ctx, `SELECT title FROM volumes WHERE id = $1`, vol.ID).Scan(&volTitle); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1`, vol.ID).Scan(&volEv); err != nil {
		t.Fatal(err)
	}
	if volTitle != "Pinned Title" || volEv != 0 {
		t.Fatalf("denied lock edits mutated volume: title=%q events=%d", volTitle, volEv)
	}

	// Finding 2: ambiguous case-alias / escaped-alias PATCH requests return 400 with zero writes or events.
	code, admSerBody := doMetaJSONReq(t, ts, http.MethodGet, serPath, "", "lk-admin", "admin-pass-123")
	if code != http.StatusOK {
		t.Fatalf("admin GET ser = %d", code)
	}
	var admSerSnap app.SeriesMetadataSnapshot
	if err := json.Unmarshal(admSerBody, &admSerSnap); err != nil {
		t.Fatal(err)
	}
	code, admVolBody := doMetaJSONReq(t, ts, http.MethodGet, volPath, "", "lk-admin", "admin-pass-123")
	if code != http.StatusOK {
		t.Fatalf("admin GET vol = %d", code)
	}
	var admVolSnap app.VolumeMetadataSnapshot
	if err := json.Unmarshal(admVolBody, &admVolSnap); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ path, payload string }{
		{serPath, `{"revision":"` + admSerSnap.Revision + `","title":"a","Title":"b"}`},
		{serPath, `{"revision":"` + admSerSnap.Revision + `","Title":"b","title":"a"}`},
		{serPath, `{"revision":"` + admSerSnap.Revision + `","Revision":"v1:bad"}`},
		{serPath, `{"revision":"` + admSerSnap.Revision + `","\u0054itle":"x"}`},
		{volPath, `{"revision":"` + admVolSnap.Revision + `","credits":[{"role":"WRITER","items":[{"name":"A","Name":"B"}]}]}`},
		{volPath, `{"revision":"` + admVolSnap.Revision + `","memberships":[{"series_id":"` + prim.ID + `","Series_ID":"` + sec.ID + `","is_primary":true,"kind":"SERIES"}]}`},
		{volPath, `{"revision":"` + admVolSnap.Revision + `","title":"a","Title":"b"}`},
	} {
		if c, b := doMetaJSONReq(t, ts, http.MethodPatch, tc.path, tc.payload, "lk-admin", "admin-pass-123"); c != http.StatusBadRequest {
			t.Fatalf("ambiguous PATCH %s %s = %d (%s), want 400", tc.path, tc.payload, c, string(b))
		}
	}
	var totalEv int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id IN ($1, $2)`, prim.ID, vol.ID).Scan(&totalEv); err != nil {
		t.Fatal(err)
	}
	if totalEv != 0 {
		t.Fatalf("ambiguous requests emitted %d events, want 0", totalEv)
	}

	// Success controls: admin unlocks+relocks memberships cleanly, and case-sensitive external_ids persist verbatim.
	c, unlockBody := doMetaJSONReq(t, ts, http.MethodPatch, volPath, `{"revision":"`+admVolSnap.Revision+`","locked_fields":{"memberships":false}}`, "lk-admin", "admin-pass-123")
	if c != http.StatusOK {
		t.Fatalf("admin unlock = %d (%s)", c, string(unlockBody))
	}
	var unlocked app.VolumeMetadataSnapshot
	if err := json.Unmarshal(unlockBody, &unlocked); err != nil {
		t.Fatal(err)
	}
	verifyDaemonMemberships(ctx, t, tx, vol.ID, prim.ID, sec.ID, false)
	if !unlocked.Memberships[0].Locked || unlocked.Memberships[1].Locked {
		t.Fatalf("expected MANUAL primary locked=true and METADATA secondary locked=false, got %+v", unlocked.Memberships)
	}
	c, relockBody := doMetaJSONReq(t, ts, http.MethodPatch, volPath, `{"revision":"`+unlocked.Revision+`","locked_fields":{"memberships":true}}`, "lk-admin", "admin-pass-123")
	if c != http.StatusOK {
		t.Fatalf("admin relock = %d (%s)", c, string(relockBody))
	}
	var relocked app.VolumeMetadataSnapshot
	if err := json.Unmarshal(relockBody, &relocked); err != nil {
		t.Fatal(err)
	}
	if !relocked.LockedFields[app.LockKeyMemberships] {
		t.Fatalf("expected memberships lock restored: %+v", relocked.LockedFields)
	}
	c, extBody := doMetaJSONReq(t, ts, http.MethodPatch, serPath, `{"revision":"`+admSerSnap.Revision+`","external_ids":{"anilist":"1","AniList":"2"}}`, "lk-admin", "admin-pass-123")
	if c != http.StatusOK {
		t.Fatalf("case-sensitive external_ids PATCH = %d (%s)", c, string(extBody))
	}
	var extSnap app.SeriesMetadataSnapshot
	if err := json.Unmarshal(extBody, &extSnap); err != nil {
		t.Fatal(err)
	}
	if len(extSnap.ExternalIDs) != 2 || extSnap.ExternalIDs["anilist"] != "1" || extSnap.ExternalIDs["AniList"] != "2" {
		t.Fatalf("external_ids lost case distinction: %#v", extSnap.ExternalIDs)
	}
}
