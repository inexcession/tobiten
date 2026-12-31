package app

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
)

func TestDomainToAppMappings(t *testing.T) {
	now := time.Now().UTC()
	volTitle := "Volume 8"
	pos := 8.0

	ser := domain.Series{
		ID:        "ser-1",
		LibraryID: "lib-1",
		Title:     "Discworld",
		TitleSort: "Discworld",
		Status:    domain.SeriesStatusOngoing,
		CreatedAt: now,
		UpdatedAt: now,
	}
	serDTO := SeriesFromDomain(ser)
	if serDTO.ID != ser.ID || serDTO.LibraryID != ser.LibraryID || serDTO.Title != ser.Title {
		t.Fatalf("SeriesFromDomain mismatch: %+v", serDTO)
	}

	missingAt := now.Add(-time.Hour)
	subPos := 2.0
	vol := domain.Volume{
		ID:        "vol-1",
		LibraryID: "lib-1",
		Kind:      domain.VolumeKindVolume,
		Title:     &volTitle,
		PageCount: 144, // Stale volume-level count (e.g. from an inaccessible asset) must not override chosen asset.
		Memberships: []domain.SeriesMembership{
			{VolumeID: "vol-1", SeriesID: "ser-sub", IsPrimary: false, Kind: domain.MembershipKindSubSeries, Position: &subPos, Source: domain.MembershipSourceMetadata},
			{VolumeID: "vol-1", SeriesID: "ser-1", IsPrimary: true, Kind: domain.MembershipKindSeries, Position: &pos, Source: domain.MembershipSourceResolver},
		},
		Assets: []domain.MediaAsset{
			{ID: "asset-live", VolumeID: "vol-1", LibraryRootID: "r1", RelPathBytes: []byte("d8.cbz"), Format: domain.MediaFormatCBZ, PageCount: 24, CreatedAt: now.Add(-time.Minute)},
			{ID: "asset-missing", VolumeID: "vol-1", LibraryRootID: "r1", RelPathBytes: []byte("d8m.cbz"), Format: domain.MediaFormatCBZ, PageCount: 144, MissingSince: &missingAt, CreatedAt: now},
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	volDTO := VolumeFromDomain(vol)
	if volDTO.SeriesID == nil || *volDTO.SeriesID != "ser-1" {
		t.Fatalf("expected projected primary SeriesID ser-1, got %v", volDTO.SeriesID)
	}
	if volDTO.NumberSort != 8.0 || volDTO.AssetCount != 1 || volDTO.PageCount != 24 || volDTO.Title != "Volume 8" {
		t.Fatalf("VolumeFromDomain mismatch: %+v", volDTO)
	}
	if len(volDTO.SeriesMemberships) != 2 ||
		volDTO.SeriesMemberships[0].SeriesID != "ser-1" || !volDTO.SeriesMemberships[0].IsPrimary ||
		volDTO.SeriesMemberships[1].SeriesID != "ser-sub" || volDTO.SeriesMemberships[1].IsPrimary ||
		volDTO.SeriesMemberships[1].Position == nil || *volDTO.SeriesMemberships[1].Position != 2.0 {
		t.Fatalf("expected sorted visible memberships, got %+v", volDTO.SeriesMemberships)
	}

	// Hidden primary membership with visible secondary membership: series_id is null, secondary membership preserved.
	hiddenPrimary := domain.Volume{
		ID:        "vol-sec-only",
		LibraryID: "lib-1",
		Kind:      domain.VolumeKindVolume,
		PageCount: 99,
		Memberships: []domain.SeriesMembership{
			{VolumeID: "vol-sec-only", SeriesID: "ser-sub", IsPrimary: false, Kind: domain.MembershipKindSubSeries, Position: &subPos, Source: domain.MembershipSourceMetadata},
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	hiddenPrimaryDTO := VolumeFromDomain(hiddenPrimary)
	if hiddenPrimaryDTO.SeriesID != nil || hiddenPrimaryDTO.PageCount != 0 ||
		len(hiddenPrimaryDTO.SeriesMemberships) != 1 ||
		hiddenPrimaryDTO.SeriesMemberships[0].SeriesID != "ser-sub" || hiddenPrimaryDTO.SeriesMemberships[0].IsPrimary {
		t.Fatalf("unexpected hidden-primary VolumeFromDomain projection: %+v", hiddenPrimaryDTO)
	}

	standalone := domain.Volume{
		ID:        "vol-standalone",
		LibraryID: "lib-1",
		Kind:      domain.VolumeKindVolume,
		PageCount: 144,
		CreatedAt: now,
		UpdatedAt: now,
	}
	standaloneDTO := VolumeFromDomain(standalone)
	if standaloneDTO.SeriesID != nil || standaloneDTO.AssetCount != 0 || standaloneDTO.PageCount != 0 || !standaloneDTO.IsMissing {
		t.Fatalf("expected standalone nil SeriesID, 0 AssetCount, 0 PageCount, IsMissing=true, got %+v", standaloneDTO)
	}
	rawStandalone, err := json.Marshal(standaloneDTO)
	if err != nil {
		t.Fatalf("Marshal standaloneDTO: %v", err)
	}
	if !strings.Contains(string(rawStandalone), `"series_id":null`) || !strings.Contains(string(rawStandalone), `"series_memberships":[]`) {
		t.Fatalf("expected explicit null series_id and [] series_memberships in JSON, got %s", rawStandalone)
	}

	// Library mapping: ONLINE/OFFLINE aggregate state + admin vs reader path/error redaction.
	intake := domain.NewPathIdentity([]byte("/srv/intake"))
	rootErr := "stat root: permission denied"
	lib := domain.Library{
		ID:                    "lib-1",
		Name:                  "Manga",
		Mode:                  domain.LibraryModeManaged,
		IntakePath:            &intake,
		AutoMetadataWriteback: true,
		ResolverChain:         []domain.ResolverName{domain.ResolverFolder},
		MetadataPrecedence:    domain.MetadataPrecedenceEmbeddedOverOnline,
		DefaultCoverPolicy:    domain.CoverPolicyFirst,
		CreatedAt:             now,
	}
	roots := []domain.LibraryRoot{
		{
			ID:        "root-1",
			LibraryID: "lib-1",
			Path:      domain.NewPathIdentity([]byte("/mnt/r1")),
			State:     domain.LibraryRootStateOnline,
		},
		{
			ID:        "root-2",
			LibraryID: "lib-1",
			Path:      domain.NewPathIdentity([]byte("/mnt/r2")),
			State:     domain.LibraryRootStateOffline,
			LastError: &rootErr,
		},
	}

	adminRole := domain.Role{
		ID:          domain.RoleAdminID,
		Name:        "Admin",
		Permissions: []domain.Permission{domain.PermissionLibraryRead, domain.PermissionLibraryAdmin},
	}
	readerRole := domain.Role{
		ID:          domain.RoleReaderID,
		Name:        "Reader",
		Permissions: []domain.Permission{domain.PermissionLibraryRead},
	}
	adminPrincipal := domain.NewPrincipal(domain.User{ID: "u-admin", Username: "admin"}, []domain.Role{adminRole}, domain.CredentialKindPassword, "c1", nil)
	readerPrincipal := domain.NewPrincipal(domain.User{ID: "u-reader", Username: "reader"}, []domain.Role{readerRole}, domain.CredentialKindPassword, "c2", nil)

	adminLib := LibraryFromDomain(lib, roots, adminPrincipal)
	if adminLib.State != "OFFLINE" || adminLib.IntakePathDisplay == nil || *adminLib.IntakePathDisplay != "/srv/intake" {
		t.Fatalf("unexpected admin LibraryFromDomain projection: %+v", adminLib)
	}
	if len(adminLib.Roots) != 2 || adminLib.Roots[0].PathDisplay == nil || *adminLib.Roots[0].PathDisplay != "/mnt/r1" || adminLib.Roots[1].LastError == nil {
		t.Fatalf("expected admin root display paths and last_error preserved: %+v", adminLib.Roots)
	}

	readerLib := LibraryFromDomain(lib, roots, readerPrincipal)
	if readerLib.State != "OFFLINE" || readerLib.IntakePathDisplay != nil {
		t.Fatalf("expected reader intake_path_display redacted, got %+v", readerLib)
	}
	for _, r := range readerLib.Roots {
		if r.PathDisplay != nil || r.LastError != nil {
			t.Fatalf("expected reader root path_display and last_error redacted, got %+v", r)
		}
	}

	onlineLib := LibraryFromDomain(lib, roots[:1], readerPrincipal)
	if onlineLib.State != "ONLINE" {
		t.Fatalf("expected ONLINE state when all roots are ONLINE, got %q", onlineLib.State)
	}
}

func TestLocatorAppMappingRoundTrip(t *testing.T) {
	digest := &domain.LocatorDigest{Kind: domain.DigestKindXXH364Partial, Value: "deadbeef"}

	cases := []struct {
		name string
		dom  domain.Locator
	}{
		{
			name: "zero page locator",
			dom:  domain.NewPageLocator(0, 0, "asset-1", digest),
		},
		{
			name: "zero text progression locator",
			dom:  domain.NewTextLocator("OEBPS/ch01.xhtml", 0.0, nil, "asset-2", digest),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dto := LocatorFromDomain(tc.dom)
			got, err := LocatorToDomain(dto)
			if err != nil {
				t.Fatalf("LocatorToDomain error: %v", err)
			}
			if got.Type != tc.dom.Type || got.AssetID != tc.dom.AssetID {
				t.Fatalf("metadata mismatch: got %+v, want %+v", got, tc.dom)
			}
			if got.AssetDigest == nil || *got.AssetDigest != *tc.dom.AssetDigest {
				t.Fatalf("digest mismatch: got %+v, want %+v", got.AssetDigest, tc.dom.AssetDigest)
			}
			if tc.dom.Page != nil && (got.Page == nil || *got.Page != *tc.dom.Page) {
				t.Fatalf("page mismatch: got %v, want %v", got.Page, *tc.dom.Page)
			}
			if tc.dom.Progression != nil && (got.Progression == nil || *got.Progression != *tc.dom.Progression) {
				t.Fatalf("progression mismatch: got %v, want %v", got.Progression, *tc.dom.Progression)
			}
		})
	}

	t.Run("partial client DTO locator without source identity remains valid shape", func(t *testing.T) {
		got, err := LocatorToDomain(Locator{Type: "page", Page: 0})
		if err != nil {
			t.Fatalf("LocatorToDomain error: %v", err)
		}
		if got.Page == nil || *got.Page != 0 {
			t.Fatalf("expected page 0 preserved, got %v", got.Page)
		}
	})

	t.Run("MarshalJSON preserves zero page and zero progression", func(t *testing.T) {
		pageRaw, err := json.Marshal(Locator{Type: "page", Page: 0, PageCount: 10, AssetID: "a1"})
		if err != nil {
			t.Fatalf("marshal page locator: %v", err)
		}
		if !strings.Contains(string(pageRaw), `"page":0`) || strings.Contains(string(pageRaw), `"progression"`) || strings.Contains(string(pageRaw), `"href"`) {
			t.Fatalf("unexpected page JSON: %s", pageRaw)
		}

		textRaw, err := json.Marshal(Locator{Type: "text", Href: "OEBPS/ch1.xhtml", Progression: 0.0, AssetID: "a2"})
		if err != nil {
			t.Fatalf("marshal text locator: %v", err)
		}
		if !strings.Contains(string(textRaw), `"progression":0`) || strings.Contains(string(textRaw), `"page"`) || strings.Contains(string(textRaw), `"page_count"`) {
			t.Fatalf("unexpected text JSON: %s", textRaw)
		}
	})
}

func TestVolumeFromDomain_EPUBTextProgressProjection(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	d1 := &domain.LocatorDigest{Kind: domain.DigestKindXXH364Partial, Value: "1111111111111111"}
	d2 := &domain.LocatorDigest{Kind: domain.DigestKindXXH364Partial, Value: "2222222222222222"}
	cfi := "epubcfi(/6/4!/2/1:0)"

	epubAsset := domain.MediaAsset{
		ID: "ast-epub", VolumeID: "vol-epub", LibraryRootID: "r1",
		RelPathBytes: []byte("book.epub"), RelPathDisplay: "book.epub",
		Format: domain.MediaFormatEPUB, PageCount: 0, ResolvedDigest: d1, CreatedAt: t0,
	}
	cbzAsset := domain.MediaAsset{
		ID: "ast-cbz", VolumeID: "vol-epub", LibraryRootID: "r1",
		RelPathBytes: []byte("book.cbz"), RelPathDisplay: "book.cbz",
		Format: domain.MediaFormatCBZ, PageCount: 20, ResolvedDigest: d2, CreatedAt: t0.Add(time.Minute),
	}

	// Same-asset/same-revision text locator is preserved verbatim (including href, progression, CFI).
	vol := domain.Volume{
		ID: "vol-epub", LibraryID: "lib-1", Kind: domain.VolumeKindVolume,
		Assets: []domain.MediaAsset{epubAsset, cbzAsset},
		ReadingProgress: &domain.ReadingProgress{
			UserID: "u1", VolumeID: "vol-epub", Source: "REST", TotalProgression: 0.4, UpdatedAt: t0,
			Locator: domain.NewTextLocator("OEBPS/ch2.xhtml", 0.25, &cfi, "ast-epub", d1),
		},
	}
	dto := VolumeFromDomain(vol)
	if dto.SelectedAssetFormat != "EPUB" || dto.ReadProgress == nil {
		t.Fatalf("expected EPUB selected with progress, got fmt=%q rp=%+v", dto.SelectedAssetFormat, dto.ReadProgress)
	}
	if dto.ReadProgress.Locator.Type != "text" || dto.ReadProgress.Locator.AssetID != "ast-epub" ||
		dto.ReadProgress.Locator.Href != "OEBPS/ch2.xhtml" || dto.ReadProgress.Locator.Progression != 0.25 ||
		dto.ReadProgress.Locator.CFI == nil || *dto.ReadProgress.Locator.CFI != cfi {
		t.Fatalf("expected exact text locator preserved, got %+v", dto.ReadProgress.Locator)
	}

	// Stale digest on EPUB produces metadata-only text locator with cleared href and CFI.
	vol.ReadingProgress.Locator = domain.NewTextLocator("OEBPS/old.xhtml", 0.8, &cfi, "ast-epub", d2)
	dtoStale := VolumeFromDomain(vol)
	if dtoStale.ReadProgress.Locator.Type != "text" || dtoStale.ReadProgress.Locator.AssetID != "ast-epub" ||
		dtoStale.ReadProgress.Locator.Href != "" || dtoStale.ReadProgress.Locator.CFI != nil ||
		dtoStale.ReadProgress.Locator.Progression != 0.4 {
		t.Fatalf("expected metadata-only text projection without href/CFI, got %+v", dtoStale.ReadProgress.Locator)
	}

	// Page locator projected onto EPUB sibling becomes metadata-only text locator without href/CFI.
	vol.ReadingProgress.Locator = domain.NewPageLocator(8, 20, "ast-cbz", d2)
	dtoCross := VolumeFromDomain(vol)
	if dtoCross.ReadProgress.Locator.Type != "text" || dtoCross.ReadProgress.Locator.AssetID != "ast-epub" ||
		dtoCross.ReadProgress.Locator.Href != "" || dtoCross.ReadProgress.Locator.CFI != nil ||
		dtoCross.ReadProgress.Locator.Progression != 0.4 {
		t.Fatalf("expected cross-format text projection without href/CFI, got %+v", dtoCross.ReadProgress.Locator)
	}

	// No eligible selected asset hides stored asset_id/digest/href/cfi.
	volNoAsset := domain.Volume{
		ID: "vol-epub", LibraryID: "lib-1", Kind: domain.VolumeKindVolume,
		ReadingProgress: &domain.ReadingProgress{
			UserID: "u1", VolumeID: "vol-epub", Source: "REST", TotalProgression: 0.3, UpdatedAt: t0,
			Locator: domain.NewTextLocator("OEBPS/secret.xhtml", 0.5, &cfi, "ast-hidden", d1),
		},
	}
	dtoHidden := VolumeFromDomain(volNoAsset)
	if dtoHidden.ReadProgress.Locator.Type != "text" || dtoHidden.ReadProgress.Locator.AssetID != "" ||
		dtoHidden.ReadProgress.Locator.AssetDigest != "" || dtoHidden.ReadProgress.Locator.Href != "" ||
		dtoHidden.ReadProgress.Locator.CFI != nil || dtoHidden.ReadProgress.Locator.Progression != 0.3 {
		t.Fatalf("hidden asset leaked in projection: %+v", dtoHidden.ReadProgress.Locator)
	}

	// Digest-less CBZ fallback (displayable but not locator-eligible) returns unbound page/text locator.
	cbzNoDigest := domain.MediaAsset{
		ID: "ast-cbz-nodig", VolumeID: "vol-untrack", LibraryRootID: "r1",
		RelPathBytes: []byte("nodig.cbz"), RelPathDisplay: "nodig.cbz",
		Format: domain.MediaFormatCBZ, PageCount: 15, CreatedAt: t0,
	}
	volNoDigestPage := domain.Volume{
		ID: "vol-untrack", LibraryID: "lib-1", Kind: domain.VolumeKindVolume,
		Assets: []domain.MediaAsset{cbzNoDigest},
		ReadingProgress: &domain.ReadingProgress{
			UserID: "u1", VolumeID: "vol-untrack", Source: "REST", TotalProgression: 0.4, Completed: true, UpdatedAt: t0,
			Locator: domain.NewPageLocator(6, 15, "ast-cbz-nodig", d1),
		},
	}
	dtoNoDigPage := VolumeFromDomain(volNoDigestPage)
	if dtoNoDigPage.PageCount != 15 || !dtoNoDigPage.ReadProgress.Completed ||
		dtoNoDigPage.ReadProgress.Locator.AssetID != "" || dtoNoDigPage.ReadProgress.Locator.AssetDigest != "" ||
		dtoNoDigPage.ReadProgress.Locator.Page != 0 || dtoNoDigPage.ReadProgress.Locator.PageCount != 0 {
		t.Fatalf("digest-less CBZ leaked bound/old locator: %+v (rp=%+v)", dtoNoDigPage, dtoNoDigPage.ReadProgress.Locator)
	}
	volNoDigestText := volNoDigestPage
	volNoDigestText.ReadingProgress = &domain.ReadingProgress{
		UserID: "u1", VolumeID: "vol-untrack", Source: "REST", TotalProgression: 0.4, UpdatedAt: t0,
		Locator: domain.NewTextLocator("OEBPS/old.xhtml", 0.5, &cfi, "ast-epub", d1),
	}
	dtoNoDigText := VolumeFromDomain(volNoDigestText)
	if dtoNoDigText.ReadProgress.Locator.Type != "text" || dtoNoDigText.ReadProgress.Locator.AssetID != "" ||
		dtoNoDigText.ReadProgress.Locator.Href != "" || dtoNoDigText.ReadProgress.Locator.CFI != nil ||
		dtoNoDigText.ReadProgress.Locator.Progression != 0.4 {
		t.Fatalf("digest-less fallback leaked old EPUB text locator: %+v", dtoNoDigText.ReadProgress.Locator)
	}
}

func TestReadingProgressAndJobInfoMappings(t *testing.T) {
	now := time.Now().UTC()
	dev := "Pixel"
	digest := &domain.LocatorDigest{Kind: domain.DigestKindXXH364Partial, Value: "deadbeef"}
	prog := ReadingProgressFromDomain(domain.ReadingProgress{
		UserID:           "u1",
		VolumeID:         "v1",
		Locator:          domain.NewPageLocator(0, 50, "a1", digest),
		TotalProgression: 0.0,
		Device:           &dev,
		Source:           "KOMGA",
		Completed:        false,
		UpdatedAt:        now,
	})
	if prog.Device != "Pixel" || prog.Locator.Page != 0 || prog.Locator.PageCount != 50 || prog.Locator.AssetDigest != "XXH3_64_PARTIAL:deadbeef" {
		t.Fatalf("ReadingProgressFromDomain mismatch: %+v", prog)
	}

	creator := "u1"
	errMsg := "boom"
	jobInfo := JobInfoFromDomain(domain.Job{
		ID:              "j1",
		Kind:            domain.JobKindScan,
		State:           domain.JobStateSucceeded,
		Attempts:        1,
		MaxAttempts:     3,
		CancelRequested: true,
		CreatedBy:       &creator,
		LastError:       &errMsg,
		CreatedAt:       now,
		UpdatedAt:       now,
		FinishedAt:      &now,
	})
	if jobInfo.ProgressPct != 100 || jobInfo.State != "SUCCEEDED" ||
		!jobInfo.CancelRequested || jobInfo.Attempts != 1 || jobInfo.MaxAttempts != 3 ||
		jobInfo.CreatedBy == nil || *jobInfo.CreatedBy != creator ||
		jobInfo.Error == nil || *jobInfo.Error != errMsg ||
		string(jobInfo.Checkpoint) != "{}" {
		t.Fatalf("JobInfoFromDomain mismatch: %+v", jobInfo)
	}
}

func TestVolumeFromDomain_LocatorAssetPreferenceAndJSONShape(t *testing.T) {
	t0 := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t2 := t1.Add(time.Hour)

	oldest := domain.MediaAsset{ID: "asset-oldest", VolumeID: "vol-1", LibraryRootID: "r1", RelPathBytes: []byte("v1.cbz"), Format: domain.MediaFormatCBZ, PageCount: 18, CreatedAt: t0}
	locator := domain.MediaAsset{ID: "asset-locator", VolumeID: "vol-1", LibraryRootID: "r1", RelPathBytes: []byte("v2.cbz"), Format: domain.MediaFormatCBZ, PageCount: 42, CreatedAt: t1}
	manual := domain.MediaAsset{ID: "asset-manual", VolumeID: "vol-1", LibraryRootID: "r1", RelPathBytes: []byte("v3.cbz"), Format: domain.MediaFormatCBZ, PageCount: 55, CreatedAt: t2}

	vol := domain.Volume{
		ID:             "vol-1",
		LibraryID:      "lib-1",
		Kind:           domain.VolumeKindVolume,
		PageCount:      18,
		LocatorAssetID: locator.ID,
		Assets:         []domain.MediaAsset{oldest, locator, manual},
		CreatedAt:      t0,
		UpdatedAt:      t2,
	}

	dto := VolumeFromDomain(vol)
	if dto.PageCount != 42 {
		t.Fatalf("VolumeFromDomain locator PageCount = %d, want 42", dto.PageCount)
	}

	// Explicit PreferredAssetID still takes precedence over LocatorAssetID.
	vol.PreferredAssetID = &manual.ID
	dtoManual := VolumeFromDomain(vol)
	if dtoManual.PageCount != 55 {
		t.Fatalf("VolumeFromDomain manual PreferredAssetID PageCount = %d, want 55", dtoManual.PageCount)
	}

	// Fallback to oldest available when neither PreferredAssetID nor LocatorAssetID matches an available asset.
	vol.PreferredAssetID = nil
	vol.LocatorAssetID = "asset-unavailable"
	dtoFallback := VolumeFromDomain(vol)
	if dtoFallback.PageCount != 18 {
		t.Fatalf("VolumeFromDomain fallback PageCount = %d, want 18", dtoFallback.PageCount)
	}

	// Trashed manual preference and trashed locator are skipped in favor of the oldest readable variant.
	vol.Assets[2].Trashed = true
	vol.Assets[1].Trashed = true
	vol.PreferredAssetID = &manual.ID
	vol.LocatorAssetID = locator.ID
	dtoTrashedPrefAndLoc := VolumeFromDomain(vol)
	if dtoTrashedPrefAndLoc.PageCount != 18 {
		t.Fatalf("VolumeFromDomain trashed preference+locator PageCount = %d, want 18", dtoTrashedPrefAndLoc.PageCount)
	}

	raw, err := json.Marshal(dto)
	if err != nil {
		t.Fatalf("json.Marshal(Volume): %v", err)
	}
	if strings.Contains(string(raw), "locator_asset_id") || strings.Contains(string(raw), "LocatorAssetID") ||
		strings.Contains(string(raw), "trashed") || strings.Contains(string(raw), "Trashed") {
		t.Fatalf("Volume DTO JSON shape unexpectedly contains internal fields: %s", raw)
	}
}

func TestVolumeFromDomain_SelectedAssetNamePreservesPOSIXBasename(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		relPath string
		want    string
	}{
		{relPath: `Shelf/Story\.CbZ`, want: `Story\.CbZ`},
		{relPath: `Shelf/.CbZ`, want: `.CbZ`},
		{relPath: "Shelf/\tZulu.CbZ", want: "\tZulu.CbZ"},
	} {
		vol := domain.Volume{
			ID:        "vol-posix",
			LibraryID: "lib-1",
			Kind:      domain.VolumeKindVolume,
			Assets: []domain.MediaAsset{
				{
					ID:             "ast-1",
					VolumeID:       "vol-posix",
					LibraryRootID:  "r1",
					RelPathBytes:   []byte(tc.relPath),
					RelPathDisplay: tc.relPath,
					Format:         domain.MediaFormatCBZ,
					PageCount:      10,
					CreatedAt:      now,
				},
			},
			CreatedAt: now,
			UpdatedAt: now,
		}
		dto := VolumeFromDomain(vol)
		if dto.SelectedAssetName != tc.want {
			t.Fatalf("SelectedAssetName(%q) = %q, want %q", tc.relPath, dto.SelectedAssetName, tc.want)
		}
	}
}

func TestVolumeFromDomain_DiagnosticsSelectionAndIsolation(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)

	oldest := domain.MediaAsset{
		ID:            "ast-plain",
		VolumeID:      "vol-diag",
		LibraryRootID: "r1",
		RelPathBytes:  []byte("plain.cbz"),
		Format:        domain.MediaFormatCBZ,
		PageCount:     10,
		CreatedAt:     t0,
	}
	locator := domain.MediaAsset{
		ID:            "ast-rar4",
		VolumeID:      "vol-diag",
		LibraryRootID: "r1",
		RelPathBytes:  []byte("rar4.cbr"),
		Format:        domain.MediaFormatCBR,
		PageCount:     12,
		Diagnostics:   domain.AssetDiagnostics{ImageCodecs: []string{"jxl"}, SolidArchive: false},
		CreatedAt:     t1,
	}
	manual := domain.MediaAsset{
		ID:            "ast-solid",
		VolumeID:      "vol-diag",
		LibraryRootID: "r1",
		RelPathBytes:  []byte("solid.cb7"),
		Format:        domain.MediaFormatCB7,
		PageCount:     20,
		Diagnostics:   domain.AssetDiagnostics{ImageCodecs: []string{"jxl", "avif"}, SolidArchive: true},
		CreatedAt:     t2,
	}

	// 1. Selected preferred asset emits only its own diagnostics (no aggregation).
	vol := domain.Volume{
		ID:               "vol-diag",
		LibraryID:        "lib-1",
		Kind:             domain.VolumeKindVolume,
		PreferredAssetID: &manual.ID,
		LocatorAssetID:   locator.ID,
		Assets:           []domain.MediaAsset{oldest, locator, manual},
		CreatedAt:        t0,
		UpdatedAt:        t2,
	}
	dto := VolumeFromDomain(vol)
	if dto.Diagnostics == nil || dto.Diagnostics.AssetID != "ast-solid" ||
		!slices.Equal(dto.Diagnostics.ImageCodecs, []string{"jxl", "avif"}) || !dto.Diagnostics.SolidArchive {
		t.Fatalf("unexpected preferred diagnostics: %+v", dto.Diagnostics)
	}
	// Mutating DTO slice must not mutate the domain asset.
	dto.Diagnostics.ImageCodecs[0] = "tampered"
	if vol.Assets[2].Diagnostics.ImageCodecs[0] != "jxl" {
		t.Fatalf("mutating DTO diagnostics leaked into domain asset: %v", vol.Assets[2].Diagnostics.ImageCodecs)
	}

	// 2. When preferred asset is trashed, locator asset diagnostics win.
	vol.Assets[2].Trashed = true
	dtoLoc := VolumeFromDomain(vol)
	if dtoLoc.Diagnostics == nil || dtoLoc.Diagnostics.AssetID != "ast-rar4" ||
		!slices.Equal(dtoLoc.Diagnostics.ImageCodecs, []string{"jxl"}) || dtoLoc.Diagnostics.SolidArchive {
		t.Fatalf("unexpected locator diagnostics: %+v", dtoLoc.Diagnostics)
	}

	// 3. When both preferred and locator are trashed, ordinary CBZ emits empty [] and false.
	vol.Assets[1].Trashed = true
	dtoFallback := VolumeFromDomain(vol)
	if dtoFallback.Diagnostics == nil || dtoFallback.Diagnostics.AssetID != "ast-plain" ||
		dtoFallback.Diagnostics.ImageCodecs == nil || len(dtoFallback.Diagnostics.ImageCodecs) != 0 ||
		dtoFallback.Diagnostics.SolidArchive {
		t.Fatalf("unexpected fallback diagnostics: %#v", dtoFallback.Diagnostics)
	}
	rawFallback, err := json.Marshal(dtoFallback)
	if err != nil {
		t.Fatalf("marshal fallback: %v", err)
	}
	if !strings.Contains(string(rawFallback), `"diagnostics":{"asset_id":"ast-plain","image_codecs":[],"solid_archive":false}`) {
		t.Fatalf("unexpected fallback diagnostics JSON: %s", rawFallback)
	}

	// 4. With no available authorized asset, emit explicit JSON null.
	noAsset := domain.Volume{
		ID:        "vol-empty",
		LibraryID: "lib-1",
		Kind:      domain.VolumeKindVolume,
		CreatedAt: t0,
		UpdatedAt: t0,
	}
	dtoEmpty := VolumeFromDomain(noAsset)
	if dtoEmpty.Diagnostics != nil {
		t.Fatalf("expected nil Diagnostics with no asset, got %+v", dtoEmpty.Diagnostics)
	}
	rawEmpty, err := json.Marshal(dtoEmpty)
	if err != nil {
		t.Fatalf("marshal empty: %v", err)
	}
	if !strings.Contains(string(rawEmpty), `"diagnostics":null`) {
		t.Fatalf("expected explicit null diagnostics in JSON, got %s", rawEmpty)
	}
}
