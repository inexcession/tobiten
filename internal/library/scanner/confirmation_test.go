package scanner

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
)

func TestComputeRemovalConfirmationDigest_FramingAndSensitivity(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 12, 31, 10, 0, 0, 123000, time.UTC)
	mt := t0.Add(-time.Hour)
	missingAt := t0.Add(-24 * time.Hour)
	retiredAt := t0.Add(-time.Hour)

	baseAsset := func(id, rel string) domain.MediaAsset {
		return domain.MediaAsset{
			ID:            id,
			VolumeID:      "vol-" + id,
			LibraryRootID: "root-1",
			RelPathBytes:  []byte(rel),
			FileSize:      512,
			FileMtime:     &mt,
			Digests: []domain.AssetDigest{
				{AssetID: id, Kind: domain.DigestKindXXH364Partial, Value: "cur-hash-1", IsCurrent: true},
				{AssetID: id, Kind: domain.DigestKindXXH364Partial, Value: "hist-hash-0", IsCurrent: false},
			},
			UpdatedAt: t0,
		}
	}

	a1 := baseAsset("asset-1", "Series/01.cbz")
	a2 := baseAsset("asset-2", "Series/02.cbz")
	a2.MissingSince = &missingAt

	orderA := []removalConfirmationTransition{
		{action: RemovalConfirmationActionMarkMissing, asset: a1},
		{action: RemovalConfirmationActionRetireMissing, asset: a2},
	}
	orderB := []removalConfirmationTransition{
		{action: RemovalConfirmationActionRetireMissing, asset: a2},
		{action: RemovalConfirmationActionMarkMissing, asset: a1},
	}

	rootPath := domain.NewPathIdentity([]byte("/media/root1"))
	rootCheck := RootCheckResult{LibraryRootID: "root-1", RootPath: rootPath}
	c1 := buildRootRemovalConfirmation(rootCheck,
		[]plannedAssetTransition{{Existing: a1, RootID: "root-1"}},
		[]plannedAssetTransition{{Existing: a2, RootID: "root-1"}},
	)
	c2 := buildRootRemovalConfirmation(rootCheck,
		[]plannedAssetTransition{{Existing: a1, RootID: "root-1"}},
		[]plannedAssetTransition{{Existing: a2, RootID: "root-1"}},
	)
	if c1.Digest != c2.Digest || c1.Token != c2.Token {
		t.Fatalf("confirmation token not deterministic: %+v vs %+v", c1, c2)
	}
	if !strings.HasPrefix(c1.Token, RemovalConfirmationVersion+" root-1 "+c1.Digest) {
		t.Fatalf("unexpected token format: %q", c1.Token)
	}

	// Sorting independence via computeRemovalConfirmationDigest.
	if computeRemovalConfirmationDigest("root-1", rootPath.Bytes, orderA) == computeRemovalConfirmationDigest("root-1", rootPath.Bytes, orderB) {
		t.Fatal("expected buildRootRemovalConfirmation to normalize order; raw compute preserves input slice order")
	}

	// Unambiguous length-prefixed framing prevents boundary collision ("a"+"bc" vs "ab"+"c").
	dSplit1 := computeRemovalConfirmationDigest("root-a", []byte("bc"), nil)
	dSplit2 := computeRemovalConfirmationDigest("root-ab", []byte("c"), nil)
	if dSplit1 == dSplit2 {
		t.Fatalf("framing collision between (root-a, bc) and (root-ab, c): %s", dSplit1)
	}

	// Historical-only digest change does not alter current-revision digest; every snapshot field does.
	base := computeRemovalConfirmationDigest("root-1", rootPath.Bytes, orderA)
	withExtraHist := a1
	withExtraHist.Digests = append([]domain.AssetDigest(nil), a1.Digests...)
	withExtraHist.Digests = append(withExtraHist.Digests, domain.AssetDigest{AssetID: a1.ID, Kind: domain.DigestKindXXH364Partial, Value: "hist-extra", IsCurrent: false})
	if got := computeRemovalConfirmationDigest("root-1", rootPath.Bytes, []removalConfirmationTransition{
		{action: RemovalConfirmationActionMarkMissing, asset: withExtraHist},
		{action: RemovalConfirmationActionRetireMissing, asset: a2},
	}); got != base {
		t.Fatalf("historical-only digest should not alter current-revision snapshot digest: got %s want %s", got, base)
	}

	variants := []struct {
		name   string
		mutate func() (string, []byte, []removalConfirmationTransition)
	}{
		{name: "root id", mutate: func() (string, []byte, []removalConfirmationTransition) {
			return "root-2", rootPath.Bytes, orderA
		}},
		{name: "root path", mutate: func() (string, []byte, []removalConfirmationTransition) {
			return "root-1", []byte("/media/root1-moved"), orderA
		}},
		{name: "root path invalid utf8", mutate: func() (string, []byte, []removalConfirmationTransition) {
			return "root-1", []byte{'/', 0xff, 'r'}, orderA
		}},
		{name: "action", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			alt[0].action = RemovalConfirmationActionRetireMissing
			return "root-1", rootPath.Bytes, alt
		}},
		{name: "asset id", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			alt[0].asset.ID = "asset-1b"
			return "root-1", rootPath.Bytes, alt
		}},
		{name: "volume id", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			alt[0].asset.VolumeID = "vol-other"
			return "root-1", rootPath.Bytes, alt
		}},
		{name: "rel path raw bytes", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			alt[0].asset.RelPathBytes = []byte("Series/01\x00.cbz")
			return "root-1", rootPath.Bytes, alt
		}},
		{name: "file size", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			alt[0].asset.FileSize++
			return "root-1", rootPath.Bytes, alt
		}},
		{name: "file mtime", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			newMt := mt.Add(time.Second)
			alt[0].asset.FileMtime = &newMt
			return "root-1", rootPath.Bytes, alt
		}},
		{name: "current digest", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			alt[0].asset.Digests = []domain.AssetDigest{
				{AssetID: a1.ID, Kind: domain.DigestKindXXH364Partial, Value: "cur-hash-2", IsCurrent: true},
			}
			return "root-1", rootPath.Bytes, alt
		}},
		{name: "missing since", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			newMiss := missingAt.Add(time.Minute)
			alt[1].asset.MissingSince = &newMiss
			return "root-1", rootPath.Bytes, alt
		}},
		{name: "retired at", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			alt[1].asset.RetiredAt = &retiredAt
			return "root-1", rootPath.Bytes, alt
		}},
		{name: "updated at", mutate: func() (string, []byte, []removalConfirmationTransition) {
			alt := append([]removalConfirmationTransition(nil), orderA...)
			alt[0].asset.UpdatedAt = t0.Add(time.Microsecond)
			return "root-1", rootPath.Bytes, alt
		}},
	}
	for _, tc := range variants {
		rid, rpath, trs := tc.mutate()
		if got := computeRemovalConfirmationDigest(rid, rpath, trs); got == base {
			t.Errorf("mutation %q did not change confirmation digest", tc.name)
		}
	}
}

func TestParseRemovalConfirmationToken(t *testing.T) {
	t.Parallel()
	const rootID = "root-abc"
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	valid := formatRemovalConfirmationToken(rootID, digest)

	cases := []struct {
		name       string
		raw        []byte
		wantStatus string
		wantOK     bool
	}{
		{name: "exact token", raw: []byte(valid), wantStatus: MarkerStatusConfirmed, wantOK: true},
		{name: "exact token with trailing newline", raw: []byte(valid + "\n"), wantStatus: MarkerStatusConfirmed, wantOK: true},
		{name: "exact token with CRLF", raw: []byte(valid + "\r\n"), wantStatus: MarkerStatusConfirmed, wantOK: true},
		{name: "blank", raw: []byte{}, wantStatus: MarkerStatusBlank, wantOK: false},
		{name: "whitespace only", raw: []byte("  \n\t "), wantStatus: MarkerStatusBlank, wantOK: false},
		{name: "ordinary text", raw: []byte("intentional empty root"), wantStatus: MarkerStatusOrdinary, wantOK: false},
		{name: "wrong version", raw: []byte("tobiten-confirm-removals-v0 " + rootID + " " + digest), wantStatus: MarkerStatusOrdinary, wantOK: false},
		{name: "extra trailing token", raw: []byte(valid + " extra"), wantStatus: MarkerStatusOrdinary, wantOK: false},
		{name: "double space", raw: []byte(RemovalConfirmationVersion + "  " + rootID + " " + digest), wantStatus: MarkerStatusInvalid, wantOK: false},
		{name: "uppercase digest", raw: []byte(formatRemovalConfirmationToken(rootID, strings.ToUpper(digest))), wantStatus: MarkerStatusInvalid, wantOK: false},
		{name: "short digest", raw: []byte(formatRemovalConfirmationToken(rootID, digest[:63])), wantStatus: MarkerStatusInvalid, wantOK: false},
		{name: "embedded nul", raw: []byte(valid + "\x00"), wantStatus: MarkerStatusInvalid, wantOK: false},
		{name: "wrong root id", raw: []byte(formatRemovalConfirmationToken("root-other", digest)), wantStatus: MarkerStatusWrongRoot, wantOK: false},
		{name: "stale digest", raw: []byte(formatRemovalConfirmationToken(rootID, strings.Repeat("a", 64))), wantStatus: MarkerStatusStaleDigest, wantOK: false},
	}

	for _, tc := range cases {
		gotStatus, gotOK := parseRemovalConfirmationToken(tc.raw, rootID, digest)
		if gotStatus != tc.wantStatus || gotOK != tc.wantOK {
			t.Errorf("%s: got (%q, %v), want (%q, %v)", tc.name, gotStatus, gotOK, tc.wantStatus, tc.wantOK)
		}
	}
}

func TestVerifyRemovalConfirmationMarker(t *testing.T) {
	t.Parallel()
	const rootID = "root-1"
	const digest = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	valid := []byte(formatRemovalConfirmationToken(rootID, digest) + "\n")

	t.Run("missing marker", func(t *testing.T) {
		rootDir := t.TempDir()
		status, err := verifyRemovalConfirmationMarker([]byte(rootDir), rootID, digest)
		if status != MarkerStatusMissing || err != nil {
			t.Fatalf("got (%q, %v), want (%q, nil)", status, err, MarkerStatusMissing)
		}
	})

	t.Run("valid regular marker read-only", func(t *testing.T) {
		rootDir := t.TempDir()
		marker := filepath.Join(rootDir, RootMarkerFilename)
		if err := os.WriteFile(marker, valid, 0o600); err != nil {
			t.Fatal(err)
		}
		beforeInfo, err := os.Stat(marker)
		if err != nil {
			t.Fatal(err)
		}
		status, err := verifyRemovalConfirmationMarker([]byte(rootDir), rootID, digest)
		if status != MarkerStatusConfirmed || err != nil {
			t.Fatalf("got (%q, %v), want (%q, nil)", status, err, MarkerStatusConfirmed)
		}
		afterData, err := os.ReadFile(marker)
		if err != nil {
			t.Fatal(err)
		}
		afterInfo, err := os.Stat(marker)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(afterData, valid) || !afterInfo.ModTime().Equal(beforeInfo.ModTime()) || afterInfo.Mode() != beforeInfo.Mode() {
			t.Fatal("marker file was mutated during verification")
		}
	})

	t.Run("symlink marker rejected even when target contains exact token", func(t *testing.T) {
		base := t.TempDir()
		rootDir := filepath.Join(base, "root")
		if err := os.MkdirAll(rootDir, 0o755); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(base, "external-token")
		if err := os.WriteFile(target, valid, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(rootDir, RootMarkerFilename)); err != nil {
			t.Fatal(err)
		}
		status, err := verifyRemovalConfirmationMarker([]byte(rootDir), rootID, digest)
		if status != MarkerStatusSymlink || err == nil {
			t.Fatalf("got (%q, %v), want (%q, non-nil err)", status, err, MarkerStatusSymlink)
		}
	})

	t.Run("directory marker rejected", func(t *testing.T) {
		rootDir := t.TempDir()
		if err := os.Mkdir(filepath.Join(rootDir, RootMarkerFilename), 0o755); err != nil {
			t.Fatal(err)
		}
		status, err := verifyRemovalConfirmationMarker([]byte(rootDir), rootID, digest)
		if status != MarkerStatusNonRegular || err != nil {
			t.Fatalf("got (%q, %v), want (%q, nil)", status, err, MarkerStatusNonRegular)
		}
	})

	t.Run("FIFO marker rejected without blocking", func(t *testing.T) {
		rootDir := t.TempDir()
		fifo := filepath.Join(rootDir, RootMarkerFilename)
		if err := syscall.Mkfifo(fifo, 0o600); err != nil {
			t.Fatalf("mkfifo: %v", err)
		}
		status, err := verifyRemovalConfirmationMarker([]byte(rootDir), rootID, digest)
		if status != MarkerStatusNonRegular || err != nil {
			t.Fatalf("got (%q, %v), want (%q, nil)", status, err, MarkerStatusNonRegular)
		}
	})

	t.Run("oversized marker rejected", func(t *testing.T) {
		rootDir := t.TempDir()
		oversized := append([]byte(formatRemovalConfirmationToken(rootID, digest)+" "), bytes.Repeat([]byte("x"), maxRemovalConfirmationBytes)...)
		if err := os.WriteFile(filepath.Join(rootDir, RootMarkerFilename), oversized, 0o600); err != nil {
			t.Fatal(err)
		}
		status, err := verifyRemovalConfirmationMarker([]byte(rootDir), rootID, digest)
		if status != MarkerStatusOversized || err != nil {
			t.Fatalf("got (%q, %v), want (%q, nil)", status, err, MarkerStatusOversized)
		}
	})
}

type fakeConfirmationLockStore struct {
	storage.CatalogueWriteRepository
	rootAssets []domain.MediaAsset
	volumeErr  error
	assetErr   error
}

func (s fakeConfirmationLockStore) ListAssetsByRoot(context.Context, string) ([]domain.MediaAsset, error) {
	return s.rootAssets, nil
}

func (s fakeConfirmationLockStore) GetVolumeByIDForUpdate(context.Context, string) (*domain.Volume, error) {
	if s.volumeErr != nil {
		return nil, s.volumeErr
	}
	return &domain.Volume{ID: s.rootAssets[0].VolumeID}, nil
}

func (s fakeConfirmationLockStore) GetAssetByIDForUpdate(context.Context, string) (*domain.MediaAsset, error) {
	if s.assetErr != nil {
		return nil, s.assetErr
	}
	return &s.rootAssets[0], nil
}

func TestLockAndVerifyConfirmationSnapshot_ErrorClassification(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	a := domain.MediaAsset{
		ID:            "gone",
		VolumeID:      "vol-gone",
		LibraryRootID: "guarded",
		RelPathBytes:  []byte("gone.cbz"),
		FileSize:      100,
		Format:        domain.MediaFormatCBZ,
		PageCount:     1,
		Digests:       []domain.AssetDigest{{AssetID: "gone", Kind: domain.DigestKindXXH364Partial, Value: "digest", IsCurrent: true}},
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	conf := buildRootRemovalConfirmation(RootCheckResult{LibraryRootID: "guarded"}, []plannedAssetTransition{{Existing: a, RootID: "guarded"}}, nil)
	dbFailure := errors.New("simulated database connection loss")

	for _, tc := range []struct {
		name      string
		store     fakeConfirmationLockStore
		wantStale bool
		wantErr   error
	}{
		{name: "volume lock db failure propagates", store: fakeConfirmationLockStore{rootAssets: []domain.MediaAsset{a}, volumeErr: dbFailure}, wantErr: dbFailure},
		{name: "asset lock db failure propagates", store: fakeConfirmationLockStore{rootAssets: []domain.MediaAsset{a}, assetErr: dbFailure}, wantErr: dbFailure},
		{name: "volume lock cancel propagates", store: fakeConfirmationLockStore{rootAssets: []domain.MediaAsset{a}, volumeErr: context.Canceled}, wantErr: context.Canceled},
		{name: "asset lock missing row is stale_snapshot", store: fakeConfirmationLockStore{rootAssets: []domain.MediaAsset{a}, assetErr: storage.ErrNotFound}, wantStale: true, wantErr: storage.ErrNotFound},
		{name: "volume lock missing row is stale_snapshot", store: fakeConfirmationLockStore{rootAssets: []domain.MediaAsset{a}, volumeErr: storage.ErrNotFound}, wantStale: true, wantErr: storage.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := lockAndVerifyConfirmationSnapshot(context.Background(), tc.store, "guarded", conf, []domain.MediaAsset{a})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			var rejected confirmationRejectedError
			isRejected := errors.As(err, &rejected)
			if isRejected != tc.wantStale {
				t.Fatalf("confirmationRejectedError=%v want=%v (err=%v)", isRejected, tc.wantStale, err)
			}
			if tc.wantStale && rejected.status != MarkerStatusStaleSnapshot {
				t.Fatalf("status = %q, want %q", rejected.status, MarkerStatusStaleSnapshot)
			}
		})
	}
}
