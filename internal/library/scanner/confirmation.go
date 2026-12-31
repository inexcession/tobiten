package scanner

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/storage"
)

const (
	// RemovalConfirmationVersion identifies the marker token format authorizing
	// soft catalogue removals for one root's exact proposed removal snapshot.
	RemovalConfirmationVersion = "tobiten-confirm-removals-v1"

	// RemovalConfirmationActionMarkMissing tags an active asset proposed to be
	// marked missing in a removal confirmation snapshot.
	RemovalConfirmationActionMarkMissing = "mark_missing"

	// RemovalConfirmationActionRetireMissing tags a missing asset proposed to be
	// retired in a removal confirmation snapshot.
	RemovalConfirmationActionRetireMissing = "retire_missing"

	// maxRemovalConfirmationBytes bounds reads of .tobiten-root when checking
	// operator-supplied removal confirmation tokens.
	maxRemovalConfirmationBytes = 4096

	removalConfirmationDigestHexLen = sha256.Size * 2
)

// Removal marker classification constants recorded on RootGuardDiagnostic.
const (
	MarkerStatusMissing        = "missing"
	MarkerStatusBlank          = "blank"
	MarkerStatusOrdinary       = "ordinary"
	MarkerStatusSymlink        = "symlink"
	MarkerStatusNonRegular     = "non_regular"
	MarkerStatusOversized      = "oversized"
	MarkerStatusWrongRoot      = "wrong_root"
	MarkerStatusStaleDigest    = "stale_digest"
	MarkerStatusInvalid        = "invalid"
	MarkerStatusUnreadable     = "unreadable"
	MarkerStatusIncompleteRoot = "incomplete_root"
	MarkerStatusStaleSnapshot  = "stale_snapshot"
	MarkerStatusConfirmed      = "confirmed"
)

type removalConfirmationTransition struct {
	action string
	asset  domain.MediaAsset
}

// RootRemovalConfirmation captures the exact root and proposed catalogue
// removal snapshot bound by a confirmation marker token.
type RootRemovalConfirmation struct {
	RootID      string
	RootPath    domain.PathIdentity
	Digest      string
	Token       string
	transitions []removalConfirmationTransition
}

// RootGuardDiagnostic reports a root held back by the zero-confirmed-assets
// guard together with the exact confirmation token for its proposed snapshot.
type RootGuardDiagnostic struct {
	LibraryRootID        string
	RootPath             domain.PathIdentity
	ProposedRemovalCount int
	ConfirmationToken    string
	ConfirmationDigest   string
	MarkerStatus         string
	Err                  error
}

// RootRemovalConfirmationResult reports soft catalogue removals committed
// under an explicitly confirmed .tobiten-root marker token.
type RootRemovalConfirmationResult struct {
	LibraryRootID      string
	RootPath           domain.PathIdentity
	ConfirmationToken  string
	MarkedMissingCount int
	RetiredCount       int
}

type confirmationRejectedError struct {
	status string
	err    error
}

func (e confirmationRejectedError) Error() string {
	if e.err != nil {
		return fmt.Sprintf("scanner: removal confirmation rejected (%s): %v", e.status, e.err)
	}
	return fmt.Sprintf("scanner: removal confirmation rejected (%s)", e.status)
}

func (e confirmationRejectedError) Unwrap() error {
	return e.err
}

func buildRootRemovalConfirmation(
	root RootCheckResult,
	markMissing []plannedAssetTransition,
	retireMissing []plannedAssetTransition,
) RootRemovalConfirmation {
	transitions := make([]removalConfirmationTransition, 0, len(markMissing)+len(retireMissing))
	for _, item := range markMissing {
		if item.RootID != root.LibraryRootID {
			continue
		}
		transitions = append(transitions, removalConfirmationTransition{
			action: RemovalConfirmationActionMarkMissing,
			asset:  item.Existing,
		})
	}
	for _, item := range retireMissing {
		if item.RootID != root.LibraryRootID {
			continue
		}
		transitions = append(transitions, removalConfirmationTransition{
			action: RemovalConfirmationActionRetireMissing,
			asset:  item.Existing,
		})
	}
	slices.SortFunc(transitions, func(a, b removalConfirmationTransition) int {
		if c := cmp.Compare(a.asset.ID, b.asset.ID); c != 0 {
			return c
		}
		return cmp.Compare(a.action, b.action)
	})

	digest := computeRemovalConfirmationDigest(root.LibraryRootID, root.RootPath.Bytes, transitions)
	return RootRemovalConfirmation{
		RootID:      root.LibraryRootID,
		RootPath:    root.RootPath,
		Digest:      digest,
		Token:       formatRemovalConfirmationToken(root.LibraryRootID, digest),
		transitions: transitions,
	}
}

func formatRemovalConfirmationToken(rootID, digest string) string {
	return RemovalConfirmationVersion + " " + rootID + " " + digest
}

func computeRemovalConfirmationDigest(
	rootID string,
	rootPathBytes []byte,
	transitions []removalConfirmationTransition,
) string {
	h := sha256.New()
	writeFramedString(h, RemovalConfirmationVersion)
	writeFramedString(h, rootID)
	writeFramedBytes(h, rootPathBytes)
	writeUint64BE(h, uint64(len(transitions)))

	for _, tr := range transitions {
		asset := tr.asset
		writeFramedString(h, tr.action)
		writeFramedString(h, asset.ID)
		writeFramedString(h, asset.VolumeID)
		writeFramedString(h, asset.LibraryRootID)
		writeFramedBytes(h, asset.RelPathBytes)
		writeInt64BE(h, asset.FileSize)
		writeOptionalTime(h, asset.FileMtime)

		currentDigests := sortedCurrentDigests(asset.Digests)
		writeUint64BE(h, uint64(len(currentDigests)))
		for _, d := range currentDigests {
			writeFramedString(h, string(d.Kind))
			writeFramedString(h, d.Value)
		}

		writeOptionalTime(h, asset.MissingSince)
		writeOptionalTime(h, asset.RetiredAt)
		writeTime(h, asset.UpdatedAt)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func sortedCurrentDigests(digests []domain.AssetDigest) []domain.AssetDigest {
	var current []domain.AssetDigest
	for _, d := range digests {
		if !d.IsCurrent {
			continue
		}
		current = append(current, d)
	}
	slices.SortFunc(current, func(a, b domain.AssetDigest) int {
		if c := cmp.Compare(string(a.Kind), string(b.Kind)); c != 0 {
			return c
		}
		return cmp.Compare(a.Value, b.Value)
	})
	return current
}

func equalCurrentDigests(a, b domain.MediaAsset) bool {
	da := sortedCurrentDigests(a.Digests)
	db := sortedCurrentDigests(b.Digests)
	if len(da) != len(db) {
		return false
	}
	for i := range da {
		if da[i].Kind != db[i].Kind || da[i].Value != db[i].Value {
			return false
		}
	}
	return true
}

func writeUint64BE(w io.Writer, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	_, _ = w.Write(buf[:])
}

func writeInt64BE(w io.Writer, v int64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(v))
	_, _ = w.Write(buf[:])
}

func writeInt32BE(w io.Writer, v int32) {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], uint32(v))
	_, _ = w.Write(buf[:])
}

func writeFramedBytes(w io.Writer, b []byte) {
	writeUint64BE(w, uint64(len(b)))
	if len(b) > 0 {
		_, _ = w.Write(b)
	}
}

func writeFramedString(w io.Writer, s string) {
	writeUint64BE(w, uint64(len(s)))
	if len(s) > 0 {
		_, _ = io.WriteString(w, s)
	}
}

func writeTime(w io.Writer, t time.Time) {
	utc := t.UTC()
	writeInt64BE(w, utc.Unix())
	writeInt32BE(w, int32(utc.Nanosecond()))
}

func writeOptionalTime(w io.Writer, t *time.Time) {
	if t == nil {
		_, _ = w.Write([]byte{0})
		return
	}
	_, _ = w.Write([]byte{1})
	writeTime(w, *t)
}

func parseRemovalConfirmationToken(raw []byte, expectedRootID, expectedDigest string) (string, bool) {
	if bytes.IndexByte(raw, 0) >= 0 {
		return MarkerStatusInvalid, false
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return MarkerStatusBlank, false
	}
	parts := strings.Fields(trimmed)
	if len(parts) != 3 || parts[0] != RemovalConfirmationVersion {
		return MarkerStatusOrdinary, false
	}
	if trimmed != formatRemovalConfirmationToken(parts[1], parts[2]) {
		return MarkerStatusInvalid, false
	}
	if !isLowerHexSHA256(parts[2]) {
		return MarkerStatusInvalid, false
	}
	if expectedRootID == "" || parts[1] != expectedRootID {
		return MarkerStatusWrongRoot, false
	}
	if expectedDigest == "" || parts[2] != expectedDigest {
		return MarkerStatusStaleDigest, false
	}
	return MarkerStatusConfirmed, true
}

func isLowerHexSHA256(s string) bool {
	if len(s) != removalConfirmationDigestHexLen {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// verifyRemovalConfirmationMarker reads root/.tobiten-root strictly as a
// bounded regular file without following symlinks and verifies that its
// contents match the exact versioned token for rootID and expectedDigest.
func verifyRemovalConfirmationMarker(rootPathBytes []byte, rootID, expectedDigest string) (string, error) {
	if err := domain.ValidateRootPathBytes(rootPathBytes); err != nil {
		return MarkerStatusUnreadable, err
	}
	markerPath := paths.JoinDirEntry(trimTrailingSlashes(rootPathBytes), []byte(RootMarkerFilename))
	if len(markerPath) == 0 || bytes.IndexByte(markerPath, 0) >= 0 {
		return MarkerStatusUnreadable, paths.ErrInvalidRawPath
	}

	f, err := os.OpenFile(string(markerPath), os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return MarkerStatusSymlink, err
		}
		if errors.Is(err, os.ErrNotExist) {
			return MarkerStatusMissing, nil
		}
		return MarkerStatusUnreadable, err
	}
	defer func() {
		_ = f.Close()
	}()

	info, err := f.Stat()
	if err != nil {
		return MarkerStatusUnreadable, err
	}
	if !info.Mode().IsRegular() {
		return MarkerStatusNonRegular, nil
	}
	if info.Size() > maxRemovalConfirmationBytes {
		return MarkerStatusOversized, nil
	}

	data, err := io.ReadAll(io.LimitReader(f, maxRemovalConfirmationBytes+1))
	if err != nil {
		return MarkerStatusUnreadable, err
	}
	if len(data) > maxRemovalConfirmationBytes {
		return MarkerStatusOversized, nil
	}

	status, _ := parseRemovalConfirmationToken(data, rootID, expectedDigest)
	return status, nil
}

func verifyRootAssetsUnchanged(current, expected []domain.MediaAsset) error {
	if len(current) != len(expected) {
		return fmt.Errorf("%w: root asset count changed from %d to %d", ErrStaleAssetState, len(expected), len(current))
	}
	expectedByID := make(map[string]domain.MediaAsset, len(expected))
	for _, asset := range expected {
		expectedByID[asset.ID] = asset
	}
	for _, cur := range current {
		exp, ok := expectedByID[cur.ID]
		if !ok {
			return fmt.Errorf("%w: unexpected asset %q appeared in root", ErrStaleAssetState, cur.ID)
		}
		if err := verifyLockedAssetSnapshot(cur, exp, "confirm removal"); err != nil {
			return err
		}
		if !equalCurrentDigests(cur, exp) {
			return fmt.Errorf("%w: asset %q digest changed concurrently before confirm removal", ErrStaleAssetState, cur.ID)
		}
	}
	return nil
}

func (s *Scanner) applyConfirmedRootRemovals(
	ctx context.Context,
	libraryID string,
	checkedRoots []RootCheckResult,
	rootCheck RootCheckResult,
	confirmation RootRemovalConfirmation,
	preWalkRootAssets []domain.MediaAsset,
	grace time.Duration,
	reconcileNow time.Time,
	probeOpts PreCheckOptions,
	checkCancel func(context.Context) error,
) (int, int, error) {
	var (
		marked  int
		retired int
	)
	err := s.tx.WithReadCommittedTx(ctx, func(tx storage.Tx) error {
		// Global lock order:
		// libraries (FOR UPDATE) -> library_roots (id ASC, FOR NO KEY UPDATE) ->
		// volumes (id ASC, FOR UPDATE) -> media_assets (id ASC, FOR UPDATE).
		if err := lockAndVerifyRootSnapshot(ctx, tx, libraryID, checkedRoots); err != nil {
			return err
		}
		cw := tx.CatalogueWrites()
		appender := tx.Events()
		if cw == nil || appender == nil {
			return errors.New("scanner: catalogue write and event repositories are required")
		}
		lockedAssets, err := lockAndVerifyConfirmationSnapshot(ctx, cw, rootCheck.LibraryRootID, confirmation, preWalkRootAssets)
		if err != nil {
			return err
		}
		if err := s.recheckConfirmedRootMarker(ctx, rootCheck, confirmation.Digest, probeOpts, checkCancel); err != nil {
			return err
		}
		localMarked, localRetired, err := s.applyConfirmationTransitions(ctx, cw, appender, libraryID, confirmation, lockedAssets, grace, reconcileNow)
		if err != nil {
			return err
		}
		marked = localMarked
		retired = localRetired
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return marked, retired, nil
}

func lockAndVerifyConfirmationSnapshot(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	rootID string,
	confirmation RootRemovalConfirmation,
	preWalkRootAssets []domain.MediaAsset,
) ([]domain.MediaAsset, error) {
	currentRootAssets, err := cw.ListAssetsByRoot(ctx, rootID)
	if err != nil {
		return nil, err
	}
	if err := verifyRootAssetsUnchanged(currentRootAssets, preWalkRootAssets); err != nil {
		return nil, confirmationRejectedError{status: MarkerStatusStaleSnapshot, err: err}
	}

	if err := lockConfirmationVolumes(ctx, cw, confirmation.transitions); err != nil {
		return nil, err
	}

	lockedAssets := make([]domain.MediaAsset, len(confirmation.transitions))
	for i, tr := range confirmation.transitions {
		fresh, err := cw.GetAssetByIDForUpdate(ctx, tr.asset.ID)
		if errors.Is(err, storage.ErrNotFound) {
			return nil, confirmationRejectedError{status: MarkerStatusStaleSnapshot, err: err}
		}
		if err != nil {
			return nil, err
		}
		if err := verifyLockedAssetSnapshot(*fresh, tr.asset, "confirm removal"); err != nil {
			return nil, confirmationRejectedError{status: MarkerStatusStaleSnapshot, err: err}
		}
		if !equalCurrentDigests(*fresh, tr.asset) {
			return nil, confirmationRejectedError{
				status: MarkerStatusStaleSnapshot,
				err:    fmt.Errorf("%w: asset %q digest changed concurrently before confirm removal", ErrStaleAssetState, tr.asset.ID),
			}
		}
		lockedAssets[i] = *fresh
	}
	return lockedAssets, nil
}

func lockConfirmationVolumes(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	transitions []removalConfirmationTransition,
) error {
	seenVol := make(map[string]struct{}, len(transitions))
	volIDs := make([]string, 0, len(transitions))
	for _, tr := range transitions {
		if _, ok := seenVol[tr.asset.VolumeID]; ok {
			continue
		}
		seenVol[tr.asset.VolumeID] = struct{}{}
		volIDs = append(volIDs, tr.asset.VolumeID)
	}
	slices.Sort(volIDs)
	for _, volID := range volIDs {
		_, err := cw.GetVolumeByIDForUpdate(ctx, volID)
		if errors.Is(err, storage.ErrNotFound) {
			return confirmationRejectedError{status: MarkerStatusStaleSnapshot, err: err}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Scanner) recheckConfirmedRootMarker(
	ctx context.Context,
	rootCheck RootCheckResult,
	expectedDigest string,
	probeOpts PreCheckOptions,
	checkCancel func(context.Context) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := checkScanCancel(ctx, checkCancel); err != nil {
		return err
	}
	if err := s.verifyCheckedRootsAvailable(ctx, []RootCheckResult{rootCheck}, probeOpts); err != nil {
		return err
	}
	markerStatus, markerErr := verifyRemovalConfirmationMarker(rootCheck.RootPath.Bytes, rootCheck.LibraryRootID, expectedDigest)
	if markerStatus != MarkerStatusConfirmed {
		return confirmationRejectedError{status: markerStatus, err: markerErr}
	}
	return nil
}

func (s *Scanner) applyConfirmationTransitions(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	appender storage.EventRepository,
	libraryID string,
	confirmation RootRemovalConfirmation,
	lockedAssets []domain.MediaAsset,
	grace time.Duration,
	reconcileNow time.Time,
) (int, int, error) {
	ts := reconcileNow.UTC().Truncate(time.Microsecond)
	marked := 0
	retired := 0
	for i, tr := range confirmation.transitions {
		asset := lockedAssets[i]
		switch tr.action {
		case RemovalConfirmationActionMarkMissing:
			if err := s.applyConfirmedMarkMissing(ctx, cw, appender, libraryID, &asset, ts); err != nil {
				return 0, 0, err
			}
			marked++
		case RemovalConfirmationActionRetireMissing:
			if err := applyConfirmedRetireMissing(ctx, cw, &asset, grace, ts); err != nil {
				return 0, 0, err
			}
			retired++
		default:
			return 0, 0, fmt.Errorf("scanner: unknown confirmation action %q", tr.action)
		}
	}
	return marked, retired, nil
}

func (s *Scanner) applyConfirmedMarkMissing(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	appender storage.EventRepository,
	libraryID string,
	asset *domain.MediaAsset,
	ts time.Time,
) error {
	if asset.MissingSince != nil || asset.RetiredAt != nil {
		return confirmationRejectedError{
			status: MarkerStatusStaleSnapshot,
			err:    fmt.Errorf("%w: asset %q already missing before confirm removal", ErrStaleAssetState, asset.ID),
		}
	}
	missingAt := ts
	asset.MissingSince = &missingAt
	asset.UpdatedAt = ts
	if err := cw.UpdateAsset(ctx, asset); err != nil {
		return err
	}
	return s.appendAssetEvent(ctx, appender, domain.EventAssetMissing, libraryID, *asset)
}

func applyConfirmedRetireMissing(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	asset *domain.MediaAsset,
	grace time.Duration,
	ts time.Time,
) error {
	if asset.MissingSince == nil || asset.RetiredAt != nil {
		return confirmationRejectedError{
			status: MarkerStatusStaleSnapshot,
			err:    fmt.Errorf("%w: asset %q not eligible for retirement before confirm removal", ErrStaleAssetState, asset.ID),
		}
	}
	if ts.Before(asset.MissingSince.UTC().Add(grace)) {
		return confirmationRejectedError{
			status: MarkerStatusStaleSnapshot,
			err:    fmt.Errorf("%w: asset %q grace period no longer elapsed before confirm removal", ErrStaleAssetState, asset.ID),
		}
	}
	retiredAt := ts
	asset.RetiredAt = &retiredAt
	asset.UpdatedAt = ts
	return cw.UpdateAsset(ctx, asset)
}
