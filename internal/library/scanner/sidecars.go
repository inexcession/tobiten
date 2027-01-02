package scanner

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
	"github.com/inexcession/tobiten/internal/metadata/opf"
	"github.com/inexcession/tobiten/internal/metadata/sidecar"
)

// SidecarKind classifies a discovered read-only local sidecar file.
type SidecarKind string

const (
	SidecarKindComicInfoBase    SidecarKind = "comicinfo_base"    // <stem>.ComicInfo.xml
	SidecarKindComicInfoXML     SidecarKind = "comicinfo_xml"     // <stem>.xml (ComicInfo shape)
	SidecarKindComicInfoGeneric SidecarKind = "comicinfo_generic" // sole-book ComicInfo.xml
	SidecarKindOPFBase          SidecarKind = "opf_base"          // <stem>.opf
	SidecarKindOPFGeneric       SidecarKind = "opf_generic"       // sole-book metadata.opf
	SidecarKindMylar            SidecarKind = "mylar"             // series.json
	SidecarKindArtworkBook      SidecarKind = "artwork_book"      // <stem>.{jpg,jpeg,png,webp}
	SidecarKindArtworkFolder    SidecarKind = "artwork_folder"    // {cover,poster,folder}.{jpg,jpeg,png,webp}
)

// SidecarStatus distinguishes verified present metadata, confirmed absence, and
// indeterminate observations (which must preserve prior provenance).
type SidecarStatus string

const (
	SidecarStatusPresent       SidecarStatus = "present"
	SidecarStatusAbsent        SidecarStatus = "absent"
	SidecarStatusIndeterminate SidecarStatus = "indeterminate"
)

// ArtworkScope classifies artwork ownership without reading image bytes or rendering.
type ArtworkScope string

const (
	ArtworkScopeBook   ArtworkScope = "book"
	ArtworkScopeFolder ArtworkScope = "folder"
)

// IsArtwork reports whether k classifies image artwork rather than structured metadata.
func (k SidecarKind) IsArtwork() bool {
	return k == SidecarKindArtworkBook || k == SidecarKindArtworkFolder
}

// IsMetadata reports whether k classifies structured metadata.
func (k SidecarKind) IsMetadata() bool {
	return !k.IsArtwork() && k != ""
}

// SidecarObservation captures one verified, confirmed-absent, or indeterminate
// sidecar source for a single asset.
type SidecarObservation struct {
	Slot          string
	Kind          SidecarKind
	Status        SidecarStatus
	RelPath       domain.PathIdentity
	ContentSHA256 string
	Size          int64
	Mtime         *time.Time
	Metadata      *sidecar.Metadata
	ArtworkScope  ArtworkScope
	Reason        string
	Err           error
}

// AssetSidecarBundle carries all sidecar observations associated with one media
// file in its immediate containing directory.
type AssetSidecarBundle struct {
	DirComplete      bool
	SyntheticFS      bool
	DirRelPath       []byte
	AssetRelPath     []byte
	DirMediaCount    int
	DirFileInfo      os.FileInfo
	EligibleSuffixes [][]byte
	Metadata         []SidecarObservation
	Artwork          []SidecarObservation
}

// KnownSidecarSlot records the last persisted signature/status for one slot so
// unchanged media can skip unnecessary inspection and refresh work.
type KnownSidecarSlot struct {
	Kind          SidecarKind
	RelPathBytes  []byte
	ContentSHA256 string
	Status        SidecarStatus
	Size          int64
	Mtime         *time.Time
}

// KnownSidecarState summarizes an asset's persisted sidecar observation record
// for fast-path change detection during WalkRoot.
type KnownSidecarState struct {
	HasState                  bool
	HasEmbedded               bool
	NeedsBookTitleSortRefresh bool
	MediaSize                 int64
	MediaMtime                *time.Time
	Slots                     map[string]KnownSidecarSlot
	Artwork                   map[string]KnownSidecarSlot
}

// sidecarCandidateEntry represents a raw directory entry matching a sidecar pattern.
type sidecarCandidateEntry struct {
	nameBytes []byte
	relID     domain.PathIdentity
	absBytes  []byte
	entryType fs.FileMode
}

type dirSidecarIndex struct {
	absDir           []byte
	relDir           []byte
	dirFileInfo      os.FileInfo
	eligibleSuffixes [][]byte
	complete         bool
	syntheticFS      bool
	mediaCount       int
	mediaByStem      map[string][]domain.PathIdentity
	mylar            []sidecarCandidateEntry
	genericCI        []sidecarCandidateEntry
	genericOPF       []sidecarCandidateEntry
	folderArtwork    map[string][]sidecarCandidateEntry // keyed by lowercase stem ("cover"/"poster"/"folder")
	baseCI           map[string][]sidecarCandidateEntry // keyed by exact raw stem bytes
	baseXML          map[string][]sidecarCandidateEntry // keyed by exact raw stem bytes
	baseOPF          map[string][]sidecarCandidateEntry // keyed by exact raw stem bytes
	baseArtwork      map[string][]sidecarCandidateEntry // keyed by exact raw stem bytes
	// One bounded read per observed directory/source.
	cachedObs map[string]cachedSidecarResult
	// Tracks XML files inspected and confirmed NOT to have ComicInfo root shape.
	nonComicInfoXML map[string]bool
	statFn          func([]byte) (os.FileInfo, error)
}

type cachedSidecarResult struct {
	obs       SidecarObservation
	ignored   bool // true for <stem>.xml that is well-formed non-ComicInfo XML
	malformed bool // true for <stem>.xml whose shape probe failed with syntax/EOF error
}

var artworkExts = [][]byte{
	[]byte(".jpg"),
	[]byte(".jpeg"),
	[]byte(".png"),
	[]byte(".webp"),
}

var folderArtworkNames = [][]byte{
	[]byte("cover"),
	[]byte("poster"),
	[]byte("folder"),
}

// isMetadataSidecarFileName reports whether nameBytes matches any supported
// structured metadata sidecar filename (ASCII case-insensitive fixed names/extensions).
func isMetadataSidecarFileName(nameBytes []byte) bool {
	if isHiddenOrReservedName(nameBytes) || isTemporaryFileName(nameBytes) {
		return false
	}
	if bytes.EqualFold(nameBytes, []byte("series.json")) ||
		bytes.EqualFold(nameBytes, []byte("ComicInfo.xml")) ||
		bytes.EqualFold(nameBytes, []byte("metadata.opf")) {
		return true
	}
	if hasASCIISuffixFold(nameBytes, []byte(".ComicInfo.xml")) ||
		hasASCIISuffixFold(nameBytes, []byte(".xml")) ||
		hasASCIISuffixFold(nameBytes, []byte(".opf")) {
		return true
	}
	return false
}

// isArtworkSidecarFileName reports whether nameBytes has a supported artwork extension.
func isArtworkSidecarFileName(nameBytes []byte) bool {
	if isHiddenOrReservedName(nameBytes) || isTemporaryFileName(nameBytes) {
		return false
	}
	for _, ext := range artworkExts {
		if hasASCIISuffixFold(nameBytes, ext) && len(nameBytes) > len(ext) {
			return true
		}
	}
	return false
}

// isSidecarFileName reports whether nameBytes matches any metadata or artwork sidecar.
func isSidecarFileName(nameBytes []byte) bool {
	return isMetadataSidecarFileName(nameBytes) || isArtworkSidecarFileName(nameBytes)
}

// rawMediaStemBytes returns the exact raw bytes before the final '.' of a filename.
func rawMediaStemBytes(nameBytes []byte) []byte {
	dot := bytes.LastIndexByte(nameBytes, '.')
	if dot <= 0 || dot == len(nameBytes)-1 {
		return slices.Clone(nameBytes)
	}
	return slices.Clone(nameBytes[:dot])
}

func hasASCIISuffixFold(name, suffix []byte) bool {
	if len(name) < len(suffix) {
		return false
	}
	return bytes.EqualFold(name[len(name)-len(suffix):], suffix)
}

func cloneByteSlices(in [][]byte) [][]byte {
	if len(in) == 0 {
		return nil
	}
	out := make([][]byte, len(in))
	for i, b := range in {
		out[i] = slices.Clone(b)
	}
	return out
}

func readDirWithIdentity(absDir []byte) ([]os.DirEntry, os.FileInfo, error) {
	f, err := os.Open(string(absDir))
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !fi.IsDir() {
		return nil, nil, fmt.Errorf("scanner: %q is not a directory", string(absDir))
	}

	entries, err := f.ReadDir(-1)
	if err != nil {
		return nil, nil, err
	}

	afterFI, statErr := os.Stat(string(absDir))
	if statErr != nil || !afterFI.IsDir() || !os.SameFile(fi, afterFI) {
		// Return listing entries so walking can continue safely, while clearing
		// dirFI so callers treat completeness and absence as unverified.
		return entries, nil, nil
	}
	return entries, fi, nil
}

func buildDirSidecarIndex(
	relDir []byte,
	absDir []byte,
	entries []os.DirEntry,
	eligibleSuffixes [][]byte,
	statFn func([]byte) (os.FileInfo, error),
) *dirSidecarIndex {
	return buildDirSidecarIndexWithIdentity(relDir, absDir, entries, eligibleSuffixes, statFn, nil, false)
}

func buildDirSidecarIndexWithIdentity(
	relDir []byte,
	absDir []byte,
	entries []os.DirEntry,
	eligibleSuffixes [][]byte,
	statFn func([]byte) (os.FileInfo, error),
	dirFI os.FileInfo,
	hasExplicitDirFI bool,
) *dirSidecarIndex {
	complete := true
	if hasExplicitDirFI {
		if dirFI == nil || !dirFI.IsDir() {
			dirFI = nil
			complete = false
		}
	} else if len(absDir) > 0 {
		if fi, err := os.Stat(string(absDir)); err == nil && fi.IsDir() {
			dirFI = fi
		} else {
			// Failed or missing real-directory identity must never authorize
			// completeness, confirmed absence, or move slot pruning.
			complete = false
		}
	}
	idx := &dirSidecarIndex{
		absDir:           slices.Clone(absDir),
		relDir:           slices.Clone(relDir),
		dirFileInfo:      dirFI,
		eligibleSuffixes: cloneByteSlices(eligibleSuffixes),
		complete:         complete,
		mediaByStem:      make(map[string][]domain.PathIdentity),
		folderArtwork:    make(map[string][]sidecarCandidateEntry),
		baseCI:           make(map[string][]sidecarCandidateEntry),
		baseXML:          make(map[string][]sidecarCandidateEntry),
		baseOPF:          make(map[string][]sidecarCandidateEntry),
		baseArtwork:      make(map[string][]sidecarCandidateEntry),
		cachedObs:        make(map[string]cachedSidecarResult),
		nonComicInfoXML:  make(map[string]bool),
		statFn:           statFn,
	}

	for _, de := range entries {
		nameBytes := []byte(de.Name())
		if isHiddenOrReservedName(nameBytes) || isTemporaryFileName(nameBytes) {
			continue
		}
		entryType := de.Type()
		if entryType.IsDir() {
			continue
		}
		relBytes := joinRelativeBytes(relDir, nameBytes)
		relID, err := domain.NewRelativePathIdentity(relBytes)
		if err != nil {
			continue
		}
		absBytes := paths.JoinDirEntry(absDir, nameBytes)
		cand := sidecarCandidateEntry{
			nameBytes: slices.Clone(nameBytes),
			relID:     relID,
			absBytes:  absBytes,
			entryType: entryType,
		}

		if classifyGenericSidecar(idx, nameBytes, cand) {
			continue
		}
		if classifyBasenameSidecar(idx, nameBytes, cand) {
			continue
		}
		if isEligibleMediaCandidate(nameBytes, absBytes, entryType, eligibleSuffixes, statFn) {
			stem := string(rawMediaStemBytes(nameBytes))
			idx.mediaByStem[stem] = append(idx.mediaByStem[stem], relID)
			idx.mediaCount++
		}
	}
	return idx
}

func classifyGenericSidecar(idx *dirSidecarIndex, nameBytes []byte, cand sidecarCandidateEntry) bool {
	switch {
	case bytes.EqualFold(nameBytes, []byte("series.json")):
		idx.mylar = append(idx.mylar, cand)
		return true
	case bytes.EqualFold(nameBytes, []byte("ComicInfo.xml")):
		idx.genericCI = append(idx.genericCI, cand)
		return true
	case bytes.EqualFold(nameBytes, []byte("metadata.opf")):
		idx.genericOPF = append(idx.genericOPF, cand)
		return true
	default:
		for _, ext := range artworkExts {
			if !hasASCIISuffixFold(nameBytes, ext) {
				continue
			}
			stem := nameBytes[:len(nameBytes)-len(ext)]
			for _, fn := range folderArtworkNames {
				if bytes.EqualFold(stem, fn) {
					key := strings.ToLower(string(fn))
					idx.folderArtwork[key] = append(idx.folderArtwork[key], cand)
					// Also index under exact raw stem so a media file named e.g. cover.cbz
					// retains its basename book-artwork classification separately.
					idx.baseArtwork[string(stem)] = append(idx.baseArtwork[string(stem)], cand)
					return true
				}
			}
		}
		return false
	}
}

func classifyBasenameSidecar(idx *dirSidecarIndex, nameBytes []byte, cand sidecarCandidateEntry) bool {
	switch {
	case hasASCIISuffixFold(nameBytes, []byte(".ComicInfo.xml")):
		stem := string(nameBytes[:len(nameBytes)-len(".ComicInfo.xml")])
		if stem != "" {
			idx.baseCI[stem] = append(idx.baseCI[stem], cand)
			return true
		}
	case hasASCIISuffixFold(nameBytes, []byte(".xml")):
		stem := string(nameBytes[:len(nameBytes)-len(".xml")])
		if stem != "" {
			idx.baseXML[stem] = append(idx.baseXML[stem], cand)
			return true
		}
	case hasASCIISuffixFold(nameBytes, []byte(".opf")):
		stem := string(nameBytes[:len(nameBytes)-len(".opf")])
		if stem != "" {
			idx.baseOPF[stem] = append(idx.baseOPF[stem], cand)
			return true
		}
	default:
		for _, ext := range artworkExts {
			if hasASCIISuffixFold(nameBytes, ext) && len(nameBytes) > len(ext) {
				stem := string(nameBytes[:len(nameBytes)-len(ext)])
				if stem != "" {
					idx.baseArtwork[stem] = append(idx.baseArtwork[stem], cand)
					return true
				}
			}
		}
	}
	return false
}

func isEligibleMediaCandidate(
	nameBytes []byte,
	absBytes []byte,
	entryType fs.FileMode,
	eligibleSuffixes [][]byte,
	statFn func([]byte) (os.FileInfo, error),
) bool {
	if !hasEligibleArchiveSuffix(nameBytes, eligibleSuffixes) {
		return false
	}
	if entryType.IsRegular() {
		return true
	}
	if entryType&os.ModeSymlink != 0 || entryType == 0 {
		if statFn == nil {
			statFn = func(p []byte) (os.FileInfo, error) { return os.Stat(string(p)) }
		}
		info, err := statFn(absBytes)
		return err == nil && info.Mode().IsRegular()
	}
	return false
}

func (idx *dirSidecarIndex) hasAnyCandidates() bool {
	if idx == nil {
		return false
	}
	return len(idx.mylar) > 0 ||
		len(idx.genericCI) > 0 ||
		len(idx.genericOPF) > 0 ||
		len(idx.folderArtwork) > 0 ||
		len(idx.baseCI) > 0 ||
		len(idx.baseXML) > 0 ||
		len(idx.baseOPF) > 0 ||
		len(idx.baseArtwork) > 0
}

// collectForAsset discovers and safely reads all sidecar observations owning
// relID (exact raw stem match; sole-book generic rules; immediate-dir Mylar).
func (idx *dirSidecarIndex) collectForAsset(relID domain.PathIdentity, known KnownSidecarState) AssetSidecarBundle {
	bundle := AssetSidecarBundle{
		DirComplete:      idx != nil && idx.complete,
		SyntheticFS:      idx != nil && idx.syntheticFS,
		DirRelPath:       slices.Clone(idx.relDir),
		AssetRelPath:     slices.Clone(relID.Bytes),
		DirMediaCount:    idx.mediaCount,
		DirFileInfo:      idx.dirFileInfo,
		EligibleSuffixes: cloneByteSlices(idx.eligibleSuffixes),
	}
	if idx == nil {
		return bundle
	}
	checkDirIdentity := func() (bool, error) {
		if idx.syntheticFS || len(idx.absDir) == 0 || idx.dirFileInfo == nil {
			return true, nil
		}
		curFI, err := os.Stat(string(idx.absDir))
		if err != nil || !curFI.IsDir() || !os.SameFile(idx.dirFileInfo, curFI) {
			return false, err
		}
		return true, nil
	}
	if ok, err := checkDirIdentity(); !ok {
		bundle.DirComplete = false
		for _, slot := range sortedMapKeys(known.Slots) {
			prev := known.Slots[slot]
			bundle.Metadata = append(bundle.Metadata, indeterminateObservation(slot, prev.Kind, domain.NewPathIdentity(prev.RelPathBytes), "dir_identity_changed", err))
		}
		for _, slot := range sortedMapKeys(known.Artwork) {
			prev := known.Artwork[slot]
			scope := ArtworkScopeFolder
			if prev.Kind == SidecarKindArtworkBook {
				scope = ArtworkScopeBook
			}
			obs := indeterminateObservation(slot, prev.Kind, domain.NewPathIdentity(prev.RelPathBytes), "dir_identity_changed", err)
			obs.ArtworkScope = scope
			bundle.Artwork = append(bundle.Artwork, obs)
		}
		slices.SortFunc(bundle.Metadata, func(a, b SidecarObservation) int {
			return strings.Compare(a.Slot, b.Slot)
		})
		slices.SortFunc(bundle.Artwork, func(a, b SidecarObservation) int {
			return strings.Compare(a.Slot, b.Slot)
		})
		return bundle
	}

	nameBytes := baseNameBytesFromRel(relID.Bytes)
	stemBytes := rawMediaStemBytes(nameBytes)
	stemMultiOwner := len(idx.mediaByStem[string(stemBytes)]) > 1
	stem := string(stemBytes)
	soleBook := idx.mediaCount == 1

	seenMetaSlots := idx.collectMetadataSlots(&bundle, stem, stemMultiOwner, soleBook, known)
	seenArtSlots := idx.collectArtworkSlots(&bundle, stem, stemMultiOwner)
	if bundle.DirComplete {
		appendAbsentSidecarSlots(&bundle, known, seenMetaSlots, seenArtSlots)
	}

	slices.SortFunc(bundle.Metadata, func(a, b SidecarObservation) int {
		return strings.Compare(a.Slot, b.Slot)
	})
	slices.SortFunc(bundle.Artwork, func(a, b SidecarObservation) int {
		return strings.Compare(a.Slot, b.Slot)
	})
	if ok, err := checkDirIdentity(); !ok {
		return downgradeBundleIndeterminate(bundle, "dir_identity_changed", err)
	}
	return bundle
}

func (idx *dirSidecarIndex) collectMetadataSlots(bundle *AssetSidecarBundle, stem string, stemMultiOwner, soleBook bool, known KnownSidecarState) map[string]struct{} {
	seen := make(map[string]struct{})
	add := func(obs SidecarObservation) {
		seen[obs.Slot] = struct{}{}
		bundle.Metadata = append(bundle.Metadata, obs)
	}
	if cands := idx.baseCI[stem]; len(cands) > 0 {
		add(idx.resolveMetadataSlot(string(SidecarKindComicInfoBase), SidecarKindComicInfoBase, cands, stemMultiOwner, "ambiguous_owner"))
	}
	if cands := idx.baseXML[stem]; len(cands) > 0 {
		_, hadPrev := known.Slots[string(SidecarKindComicInfoXML)]
		if obs, ignored := idx.resolveXMLSlot(string(SidecarKindComicInfoXML), SidecarKindComicInfoXML, cands, stemMultiOwner, "ambiguous_owner", hadPrev); !ignored {
			add(obs)
		}
	}
	if cands := idx.baseOPF[stem]; len(cands) > 0 {
		add(idx.resolveMetadataSlot(string(SidecarKindOPFBase), SidecarKindOPFBase, cands, stemMultiOwner, "ambiguous_owner"))
	}
	idx.addGenericSlot(add, SidecarKindComicInfoGeneric, idx.genericCI, soleBook, known)
	idx.addGenericSlot(add, SidecarKindOPFGeneric, idx.genericOPF, soleBook, known)
	if len(idx.mylar) > 0 {
		add(idx.resolveMetadataSlot(string(SidecarKindMylar), SidecarKindMylar, idx.mylar, false, ""))
	}
	return seen
}

func (idx *dirSidecarIndex) addGenericSlot(add func(SidecarObservation), kind SidecarKind, cands []sidecarCandidateEntry, soleBook bool, known KnownSidecarState) {
	if len(cands) == 0 {
		return
	}
	slot := string(kind)
	if soleBook {
		add(idx.resolveMetadataSlot(slot, kind, cands, false, ""))
		return
	}
	if _, hadPrev := known.Slots[slot]; hadPrev {
		add(indeterminateObservation(slot, kind, cands[0].relID, "ambiguous_generic_owner", nil))
	}
}

func (idx *dirSidecarIndex) collectArtworkSlots(bundle *AssetSidecarBundle, stem string, stemMultiOwner bool) map[string]struct{} {
	seen := make(map[string]struct{})
	add := func(obs SidecarObservation) {
		seen[obs.Slot] = struct{}{}
		bundle.Artwork = append(bundle.Artwork, obs)
	}
	if cands := idx.baseArtwork[stem]; len(cands) > 0 {
		add(idx.resolveArtworkSlot(string(SidecarKindArtworkBook), SidecarKindArtworkBook, ArtworkScopeBook, cands, stemMultiOwner, "ambiguous_owner"))
	}
	for _, key := range []string{"cover", "poster", "folder"} {
		if cands := idx.folderArtwork[key]; len(cands) > 0 {
			slot := string(SidecarKindArtworkFolder) + ":" + key
			add(idx.resolveArtworkSlot(slot, SidecarKindArtworkFolder, ArtworkScopeFolder, cands, false, ""))
		}
	}
	return seen
}

func appendAbsentSidecarSlots(bundle *AssetSidecarBundle, known KnownSidecarState, seenMeta, seenArt map[string]struct{}) {
	for _, slot := range sortedMapKeys(known.Slots) {
		if _, ok := seenMeta[slot]; ok {
			continue
		}
		prev := known.Slots[slot]
		bundle.Metadata = append(bundle.Metadata, SidecarObservation{
			Slot:    slot,
			Kind:    prev.Kind,
			Status:  SidecarStatusAbsent,
			RelPath: domain.NewPathIdentity(prev.RelPathBytes),
		})
	}
	for _, slot := range sortedMapKeys(known.Artwork) {
		if _, ok := seenArt[slot]; ok {
			continue
		}
		prev := known.Artwork[slot]
		scope := ArtworkScopeFolder
		if prev.Kind == SidecarKindArtworkBook {
			scope = ArtworkScopeBook
		}
		bundle.Artwork = append(bundle.Artwork, SidecarObservation{
			Slot:         slot,
			Kind:         prev.Kind,
			Status:       SidecarStatusAbsent,
			RelPath:      domain.NewPathIdentity(prev.RelPathBytes),
			ArtworkScope: scope,
		})
	}
}

func (idx *dirSidecarIndex) resolveMetadataSlot(
	slot string,
	kind SidecarKind,
	cands []sidecarCandidateEntry,
	ambiguousOwner bool,
	ambigReason string,
) SidecarObservation {
	if ambiguousOwner {
		return indeterminateObservation(slot, kind, cands[0].relID, ambigReason, nil)
	}
	if len(cands) > 1 {
		return indeterminateObservation(slot, kind, cands[0].relID, "ambiguous_duplicate", nil)
	}
	c := cands[0]
	cacheKey := slot + "\x00" + string(c.relID.Bytes)
	if cached, ok := idx.cachedObs[cacheKey]; ok {
		return cached.obs
	}
	obs, _, _ := readAndParseMetadataSidecar(idx.absDir, slot, kind, c.relID, c.absBytes, false, false)
	idx.cachedObs[cacheKey] = cachedSidecarResult{obs: obs}
	return obs
}

func (idx *dirSidecarIndex) resolveXMLSlot(
	slot string,
	kind SidecarKind,
	cands []sidecarCandidateEntry,
	ambiguousOwner bool,
	ambigReason string,
	hadPrev bool,
) (SidecarObservation, bool) {
	if ambiguousOwner {
		return indeterminateObservation(slot, kind, cands[0].relID, ambigReason, nil), false
	}
	if len(cands) > 1 {
		return indeterminateObservation(slot, kind, cands[0].relID, "ambiguous_duplicate", nil), false
	}
	c := cands[0]
	cacheKey := slot + "\x00" + string(c.relID.Bytes)
	cached, ok := idx.cachedObs[cacheKey]
	if !ok {
		obs, ignored, malformed := readAndParseMetadataSidecar(idx.absDir, slot, kind, c.relID, c.absBytes, true, true)
		cached = cachedSidecarResult{obs: obs, ignored: ignored, malformed: malformed}
		idx.cachedObs[cacheKey] = cached
		if ignored {
			idx.nonComicInfoXML[string(c.relID.Bytes)] = true
		}
	}
	if cached.malformed {
		if hadPrev {
			return cached.obs, false
		}
		return SidecarObservation{}, true
	}
	return cached.obs, cached.ignored
}

func (idx *dirSidecarIndex) resolveArtworkSlot(
	slot string,
	kind SidecarKind,
	scope ArtworkScope,
	cands []sidecarCandidateEntry,
	ambiguousOwner bool,
	ambigReason string,
) SidecarObservation {
	if ambiguousOwner {
		obs := indeterminateObservation(slot, kind, cands[0].relID, ambigReason, nil)
		obs.ArtworkScope = scope
		return obs
	}
	if len(cands) > 1 {
		obs := indeterminateObservation(slot, kind, cands[0].relID, "ambiguous_duplicate", nil)
		obs.ArtworkScope = scope
		return obs
	}
	c := cands[0]
	obs := classifyArtworkSidecar(idx.absDir, slot, kind, scope, c.relID, c.absBytes)
	return obs
}

func indeterminateObservation(slot string, kind SidecarKind, relID domain.PathIdentity, reason string, err error) SidecarObservation {
	return SidecarObservation{
		Slot:    slot,
		Kind:    kind,
		Status:  SidecarStatusIndeterminate,
		RelPath: relID,
		Reason:  reason,
		Err:     err,
	}
}

func sidecarByteLimit(kind SidecarKind) int {
	switch kind {
	case SidecarKindMylar:
		return sidecar.MaxMylarBytes
	case SidecarKindOPFBase, SidecarKindOPFGeneric:
		return opf.MaxBytes
	default:
		return sidecar.MaxComicInfoBytes
	}
}

// readSafeRegularFileBytes verifies absPath stays within absDir (rejecting
// escaping symlinks, broken links, non-regular files, and oversized inputs)
// and reads the complete bounded bytes while checking path-to-descriptor identity
// and concurrent mutation.
func readSafeRegularFileBytes(absDir, absPath []byte, limit int) ([]byte, os.FileInfo, string, error) {
	linfo, targetInfo, openTarget, realTarget, isLink, reason, err := resolveSidecarOpenTarget(absDir, absPath)
	if err != nil {
		return nil, nil, reason, err
	}

	fd, err := syscall.Open(openTarget, syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, nil, "escaping_symlink", err
		}
		return nil, nil, "read_error", err
	}
	f := os.NewFile(uintptr(fd), openTarget)
	defer func() { _ = f.Close() }()

	before, err := f.Stat()
	if err != nil {
		return nil, nil, "read_error", err
	}
	if !before.Mode().IsRegular() {
		return nil, nil, "non_regular", fmt.Errorf("scanner: sidecar is not a regular file")
	}
	if !isLink && !os.SameFile(linfo, before) {
		return nil, nil, "source_changed", fmt.Errorf("scanner: sidecar path replaced before open")
	}
	if isLink && !os.SameFile(targetInfo, before) {
		return nil, nil, "source_changed", fmt.Errorf("scanner: sidecar symlink target replaced before open")
	}
	if before.Size() > int64(limit) {
		return nil, nil, "too_large", sidecar.ErrTooLarge
	}

	raw, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return nil, nil, "read_error", err
	}
	if len(raw) > limit {
		return nil, nil, "too_large", sidecar.ErrTooLarge
	}

	after, err := f.Stat()
	if err != nil {
		return nil, nil, "read_error", err
	}
	if !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return nil, nil, "source_changed", fmt.Errorf("scanner: sidecar changed during read")
	}
	if err := recheckPathIdentityAfterRead(absPath, after, realTarget, isLink); err != nil {
		return nil, nil, "source_changed", err
	}
	return raw, after, "", nil
}

func recheckPathIdentityAfterRead(absPath []byte, opened os.FileInfo, realTarget string, isLink bool) error {
	afterPath, err := os.Lstat(string(absPath))
	if err != nil {
		return fmt.Errorf("scanner: sidecar disappeared during read: %w", err)
	}
	if isLink {
		if afterPath.Mode()&os.ModeSymlink == 0 {
			return fmt.Errorf("scanner: sidecar symlink replaced during read")
		}
		if recheckTarget, err := filepath.EvalSymlinks(string(absPath)); err != nil || recheckTarget != realTarget {
			return fmt.Errorf("scanner: sidecar symlink target changed during read")
		}
		return nil
	}
	if afterPath.Mode()&os.ModeSymlink != 0 || !os.SameFile(opened, afterPath) {
		return fmt.Errorf("scanner: sidecar path replaced during read")
	}
	return nil
}

func resolveSidecarOpenTarget(absDir, absPath []byte) (linfo, targetInfo os.FileInfo, openTarget, realTarget string, isLink bool, reason string, err error) {
	linfo, err = os.Lstat(string(absPath))
	if err != nil {
		return nil, nil, "", "", false, classifySidecarStatReason(err), err
	}
	if linfo.Mode()&os.ModeSymlink == 0 {
		if !linfo.Mode().IsRegular() {
			return nil, nil, "", "", false, "non_regular", fmt.Errorf("scanner: sidecar is not a regular file")
		}
		return linfo, nil, string(absPath), "", false, "", nil
	}
	realDir, err := filepath.EvalSymlinks(string(absDir))
	if err != nil {
		return nil, nil, "", "", true, "read_error", err
	}
	realTarget, err = filepath.EvalSymlinks(string(absPath))
	if err != nil {
		return nil, nil, "", "", true, classifySidecarStatReason(err), err
	}
	if !isSubpathOf(realTarget, realDir) {
		return nil, nil, "", "", true, "escaping_symlink", fmt.Errorf("scanner: sidecar symlink escapes directory")
	}
	targetInfo, err = os.Stat(realTarget)
	if err != nil {
		return nil, nil, "", "", true, classifySidecarStatReason(err), err
	}
	if !targetInfo.Mode().IsRegular() {
		return nil, nil, "", "", true, "non_regular", fmt.Errorf("scanner: sidecar symlink target is not a regular file")
	}
	return linfo, targetInfo, realTarget, realTarget, true, "", nil
}

func classifySidecarStatReason(err error) string {
	if errors.Is(err, syscall.ELOOP) {
		return "symlink_cycle"
	}
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTDIR) {
		return "broken_symlink"
	}
	return "read_error"
}

type xmlShapeClass int

const (
	xmlShapeOther xmlShapeClass = iota
	xmlShapeComicInfo
	xmlShapeMalformed
)

func readAndParseMetadataSidecar(
	absDir []byte,
	slot string,
	kind SidecarKind,
	relID domain.PathIdentity,
	absBytes []byte,
	checkComicInfoShape bool,
	keepMalformedIndeterminate bool,
) (SidecarObservation, bool, bool) {
	limit := sidecarByteLimit(kind)
	raw, info, reason, err := readSafeRegularFileBytes(absDir, absBytes, limit)
	if err != nil {
		return indeterminateObservation(slot, kind, relID, reason, err), false, false
	}

	if checkComicInfoShape {
		switch classifyXMLShape(raw) {
		case xmlShapeOther:
			return SidecarObservation{}, true, false
		case xmlShapeMalformed:
			if keepMalformedIndeterminate {
				return indeterminateObservation(slot, kind, relID, "parse_error", fmt.Errorf("scanner: malformed XML sidecar")), false, true
			}
			return SidecarObservation{}, true, true
		}
	}

	meta, parseErr := parseSidecarBytes(kind, raw)
	if parseErr != nil {
		pReason := "parse_error"
		if errors.Is(parseErr, sidecar.ErrInvalidString) {
			pReason = "invalid_string"
		} else if errors.Is(parseErr, sidecar.ErrTooLarge) {
			pReason = "too_large"
		}
		return indeterminateObservation(slot, kind, relID, pReason, parseErr), false, false
	}
	if err := sidecar.ValidateMetadata(meta); err != nil {
		return indeterminateObservation(slot, kind, relID, "invalid_string", err), false, false
	}

	sum := sha256.Sum256(raw)
	mt := normalizeMtime(info.ModTime())
	return SidecarObservation{
		Slot:          slot,
		Kind:          kind,
		Status:        SidecarStatusPresent,
		RelPath:       relID,
		ContentSHA256: hex.EncodeToString(sum[:]),
		Size:          info.Size(),
		Mtime:         &mt,
		Metadata:      &meta,
	}, false, false
}

func parseSidecarBytes(kind SidecarKind, raw []byte) (sidecar.Metadata, error) {
	switch kind {
	case SidecarKindMylar:
		return sidecar.ParseMylar(bytes.NewReader(raw))
	case SidecarKindOPFBase, SidecarKindOPFGeneric:
		return sidecar.ParseOPF(bytes.NewReader(raw))
	case SidecarKindComicInfoBase, SidecarKindComicInfoXML, SidecarKindComicInfoGeneric:
		return sidecar.ParseComicInfo(bytes.NewReader(raw), comicinfo.Lenient)
	default:
		return sidecar.Metadata{}, fmt.Errorf("scanner: unsupported sidecar kind %q", kind)
	}
}

func classifyXMLShape(raw []byte) xmlShapeClass {
	if len(bytes.TrimSpace(raw)) == 0 {
		return xmlShapeMalformed
	}
	dec := xml.NewDecoder(bytes.NewReader(raw))
	dec.Strict = true
	dec.Entity = map[string]string{}
	const maxTokens = 64
	for range maxTokens {
		tok, err := dec.RawToken()
		if err != nil {
			return xmlShapeMalformed
		}
		if se, ok := tok.(xml.StartElement); ok {
			if strings.EqualFold(se.Name.Local, "ComicInfo") {
				return xmlShapeComicInfo
			}
			return xmlShapeOther
		}
	}
	return xmlShapeMalformed
}

func classifyArtworkSidecar(
	absDir []byte,
	slot string,
	kind SidecarKind,
	scope ArtworkScope,
	relID domain.PathIdentity,
	absBytes []byte,
) SidecarObservation {
	linfo, err := os.Lstat(string(absBytes))
	if err != nil {
		reason := "read_error"
		if errors.Is(err, syscall.ELOOP) {
			reason = "symlink_cycle"
		} else if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTDIR) {
			reason = "broken_symlink"
		}
		obs := indeterminateObservation(slot, kind, relID, reason, err)
		obs.ArtworkScope = scope
		return obs
	}

	var info os.FileInfo
	if linfo.Mode()&os.ModeSymlink != 0 {
		realDir, err := filepath.EvalSymlinks(string(absDir))
		if err != nil {
			obs := indeterminateObservation(slot, kind, relID, "read_error", err)
			obs.ArtworkScope = scope
			return obs
		}
		realTarget, err := filepath.EvalSymlinks(string(absBytes))
		if err != nil {
			reason := "read_error"
			if errors.Is(err, syscall.ELOOP) {
				reason = "symlink_cycle"
			} else if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTDIR) {
				reason = "broken_symlink"
			}
			obs := indeterminateObservation(slot, kind, relID, reason, err)
			obs.ArtworkScope = scope
			return obs
		}
		if !isSubpathOf(realTarget, realDir) {
			obs := indeterminateObservation(slot, kind, relID, "escaping_symlink", fmt.Errorf("scanner: artwork symlink escapes directory"))
			obs.ArtworkScope = scope
			return obs
		}
		info, err = os.Stat(realTarget)
		if err != nil {
			obs := indeterminateObservation(slot, kind, relID, "read_error", err)
			obs.ArtworkScope = scope
			return obs
		}
	} else {
		info = linfo
	}
	if !info.Mode().IsRegular() {
		obs := indeterminateObservation(slot, kind, relID, "non_regular", fmt.Errorf("scanner: artwork is not a regular file"))
		obs.ArtworkScope = scope
		return obs
	}

	mt := normalizeMtime(info.ModTime())
	return SidecarObservation{
		Slot:         slot,
		Kind:         kind,
		Status:       SidecarStatusPresent,
		RelPath:      relID,
		Size:         info.Size(),
		Mtime:        &mt,
		ArtworkScope: scope,
	}
}

// matchesKnown reports whether bundle represents no change compared to known
// (so an unchanged media file can keep the fast path without opening the archive
// or running a refresh transaction).
func (b AssetSidecarBundle) matchesKnown(known KnownSidecarState) bool {
	if known.NeedsBookTitleSortRefresh {
		return false
	}
	if !known.HasState {
		return len(b.Metadata) == 0 && len(b.Artwork) == 0
	}
	return metadataMatchesKnown(b.Metadata, known.Slots) && artworkMatchesKnown(b.Artwork, known.Artwork)
}

func metadataMatchesKnown(items []SidecarObservation, slots map[string]KnownSidecarSlot) bool {
	if len(items) != len(slots) {
		return false
	}
	for _, obs := range items {
		prev, ok := slots[obs.Slot]
		if !ok || obs.Status != prev.Status {
			return false
		}
		switch obs.Status {
		case SidecarStatusPresent:
			if obs.ContentSHA256 != prev.ContentSHA256 || !bytes.Equal(obs.RelPath.Bytes, prev.RelPathBytes) {
				return false
			}
		case SidecarStatusIndeterminate:
			if !bytes.Equal(obs.RelPath.Bytes, prev.RelPathBytes) {
				return false
			}
		}
	}
	return true
}

func artworkMatchesKnown(items []SidecarObservation, slots map[string]KnownSidecarSlot) bool {
	if len(items) != len(slots) {
		return false
	}
	for _, obs := range items {
		prev, ok := slots[obs.Slot]
		if !ok || obs.Status != prev.Status || !bytes.Equal(obs.RelPath.Bytes, prev.RelPathBytes) {
			return false
		}
		if obs.Status == SidecarStatusPresent && (obs.Size != prev.Size || !equalOptionalNormalizedMtimePtr(prev.Mtime, obs.Mtime)) {
			return false
		}
	}
	return true
}

// needsEmbeddedInspection reports whether inspecting the unchanged media file
// read-only is required to capture its embedded fallback metadata (e.g. first
// sidecar observation or a changed/removed sidecar without cached embedded state).
func (b AssetSidecarBundle) needsEmbeddedInspection(known KnownSidecarState) bool {
	if !known.HasEmbedded {
		// Only inspect when there is actual sidecar metadata to reconcile.
		for _, obs := range b.Metadata {
			if obs.Status == SidecarStatusPresent || obs.Status == SidecarStatusAbsent {
				return true
			}
		}
		return false
	}
	return false
}

// hasActionableChange reports whether any metadata or artwork observation in b
// is present, absent, or indeterminate.
func (b AssetSidecarBundle) hasActionableChange() bool {
	return len(b.Metadata) > 0 || len(b.Artwork) > 0
}

// needsPrecommitVerification reports whether b carries observations, a captured
// real-directory identity, or a non-synthetic completeness claim that must be
// re-verified before commit. Only bundles explicitly tagged SyntheticFS with no
// observations skip OS re-verification.
func (b AssetSidecarBundle) needsPrecommitVerification() bool {
	return b.hasActionableChange() || b.DirFileInfo != nil || (b.DirComplete && !b.SyntheticFS)
}

func defaultEligibleArchiveSuffixes() [][]byte {
	return [][]byte{
		[]byte(".cbz"),
		[]byte(".cbr"),
		[]byte(".rar"),
		[]byte(".cb7"),
		[]byte(".7z"),
		[]byte(".epub"),
		[]byte(".pdf"),
	}
}

// verifyBundleBeforeCommit re-checks the media file stat, the full containing
// directory ownership snapshot (so newly added neighbors, duplicates, or
// unreadable dirs invalidate sole-book/basename ownership), and every sidecar
// observation outside DB locks before committing.
func verifyBundleBeforeCommit(
	rootBytes []byte,
	relMediaBytes []byte,
	expectedSize int64,
	expectedMtime time.Time,
	bundle AssetSidecarBundle,
) (AssetSidecarBundle, bool) {
	suffixes := bundle.EligibleSuffixes
	if len(suffixes) == 0 {
		suffixes = defaultEligibleArchiveSuffixes()
	}
	return verifyBundleBeforeCommitWithSuffixes(rootBytes, relMediaBytes, expectedSize, expectedMtime, bundle, suffixes)
}

func verifyBundleBeforeCommitWithSuffixes(
	rootBytes []byte,
	relMediaBytes []byte,
	expectedSize int64,
	expectedMtime time.Time,
	bundle AssetSidecarBundle,
	eligibleSuffixes [][]byte,
) (AssetSidecarBundle, bool) {
	absMedia, err := paths.JoinRootRelative(rootBytes, relMediaBytes)
	if err != nil {
		return bundle, true
	}
	info, err := os.Stat(string(absMedia))
	if err != nil {
		return bundle, true
	}
	if !info.Mode().IsRegular() || info.Size() != expectedSize || !normalizeMtime(info.ModTime()).Equal(normalizeMtime(expectedMtime)) {
		return bundle, true
	}

	absDir := slices.Clone(rootBytes)
	if len(bundle.DirRelPath) > 0 {
		absDir, err = paths.JoinRootRelative(rootBytes, bundle.DirRelPath)
		if err != nil {
			return downgradeBundleIndeterminate(bundle, "dir_unreadable", err), false
		}
	}
	entries, dirInfo, err := readDirWithIdentity(absDir)
	if err != nil {
		return downgradeBundleIndeterminate(bundle, "dir_unreadable", err), false
	}
	if dirInfo == nil {
		return downgradeBundleIndeterminate(bundle, "dir_identity_changed", nil), false
	}
	if bundle.DirFileInfo == nil && !bundle.SyntheticFS {
		return downgradeBundleIndeterminate(bundle, "dir_identity_missing", nil), false
	}
	if bundle.DirFileInfo != nil && !os.SameFile(bundle.DirFileInfo, dirInfo) {
		return downgradeBundleIndeterminate(bundle, "dir_identity_changed", nil), false
	}
	if len(eligibleSuffixes) == 0 {
		eligibleSuffixes = defaultEligibleArchiveSuffixes()
	}
	freshIdx := buildDirSidecarIndexWithIdentity(bundle.DirRelPath, absDir, entries, eligibleSuffixes, func(p []byte) (os.FileInfo, error) {
		return os.Stat(string(p))
	}, dirInfo, true)
	mediaRelID := domain.NewPathIdentity(relMediaBytes)
	freshBundle := freshIdx.collectForAsset(mediaRelID, knownFromBundle(bundle))
	afterFI, statErr := os.Stat(string(absDir))
	if statErr != nil || !afterFI.IsDir() || !os.SameFile(dirInfo, afterFI) {
		return downgradeBundleIndeterminate(bundle, "dir_identity_changed", statErr), false
	}
	return reconcileVerifiedBundle(bundle, freshBundle, absDir, rootBytes), false
}

func knownFromBundle(bundle AssetSidecarBundle) KnownSidecarState {
	ks := KnownSidecarState{
		HasState: true,
		Slots:    make(map[string]KnownSidecarSlot, len(bundle.Metadata)),
		Artwork:  make(map[string]KnownSidecarSlot, len(bundle.Artwork)),
	}
	for _, obs := range bundle.Metadata {
		ks.Slots[obs.Slot] = KnownSidecarSlot{
			Kind:          obs.Kind,
			RelPathBytes:  slices.Clone(obs.RelPath.Bytes),
			ContentSHA256: obs.ContentSHA256,
			Status:        obs.Status,
		}
	}
	for _, art := range bundle.Artwork {
		ks.Artwork[art.Slot] = KnownSidecarSlot{
			Kind:         art.Kind,
			RelPathBytes: slices.Clone(art.RelPath.Bytes),
			Status:       art.Status,
			Size:         art.Size,
			Mtime:        art.Mtime,
		}
	}
	return ks
}

func downgradeBundleIndeterminate(bundle AssetSidecarBundle, reason string, err error) AssetSidecarBundle {
	out := bundle
	out.DirComplete = false
	out.Metadata = slices.Clone(bundle.Metadata)
	out.Artwork = slices.Clone(bundle.Artwork)
	for i, obs := range out.Metadata {
		if obs.Status != SidecarStatusIndeterminate {
			out.Metadata[i] = indeterminateObservation(obs.Slot, obs.Kind, obs.RelPath, reason, err)
		}
	}
	for i, art := range out.Artwork {
		if art.Status != SidecarStatusIndeterminate {
			res := indeterminateObservation(art.Slot, art.Kind, art.RelPath, reason, err)
			res.ArtworkScope = art.ArtworkScope
			out.Artwork[i] = res
		}
	}
	return out
}

func reconcileVerifiedBundle(prev, fresh AssetSidecarBundle, absDir, rootBytes []byte) AssetSidecarBundle {
	out := prev
	out.DirComplete = prev.DirComplete && fresh.DirComplete
	if prev.DirMediaCount != fresh.DirMediaCount {
		out.DirComplete = false
	}
	out.DirMediaCount = fresh.DirMediaCount
	out.AssetRelPath = slices.Clone(fresh.AssetRelPath)
	out.Metadata = slices.Clone(prev.Metadata)
	out.Artwork = slices.Clone(prev.Artwork)

	freshMeta := make(map[string]SidecarObservation, len(fresh.Metadata))
	for _, o := range fresh.Metadata {
		freshMeta[o.Slot] = o
	}
	freshArt := make(map[string]SidecarObservation, len(fresh.Artwork))
	for _, o := range fresh.Artwork {
		freshArt[o.Slot] = o
	}

	prevMetaSlots := make(map[string]struct{}, len(out.Metadata))
	for i, obs := range out.Metadata {
		prevMetaSlots[obs.Slot] = struct{}{}
		out.Metadata[i] = verifyOneMetadataAgainstFresh(obs, freshMeta[obs.Slot], out.DirRelPath, out.AssetRelPath, absDir, rootBytes)
	}
	for _, o := range fresh.Metadata {
		if _, exists := prevMetaSlots[o.Slot]; exists || o.Status == SidecarStatusAbsent {
			continue
		}
		out.DirComplete = false
		reason := "source_changed"
		if o.Status == SidecarStatusIndeterminate && o.Reason != "" {
			reason = o.Reason
		}
		out.Metadata = append(out.Metadata, indeterminateObservation(o.Slot, o.Kind, o.RelPath, reason, o.Err))
	}
	slices.SortFunc(out.Metadata, func(a, b SidecarObservation) int {
		return strings.Compare(a.Slot, b.Slot)
	})

	prevArtSlots := make(map[string]struct{}, len(out.Artwork))
	for i, obs := range out.Artwork {
		prevArtSlots[obs.Slot] = struct{}{}
		out.Artwork[i] = verifyOneArtworkAgainstFresh(obs, freshArt[obs.Slot])
	}
	for _, o := range fresh.Artwork {
		if _, exists := prevArtSlots[o.Slot]; exists || o.Status == SidecarStatusAbsent {
			continue
		}
		out.DirComplete = false
		reason := "source_changed"
		if o.Status == SidecarStatusIndeterminate && o.Reason != "" {
			reason = o.Reason
		}
		res := indeterminateObservation(o.Slot, o.Kind, o.RelPath, reason, o.Err)
		res.ArtworkScope = o.ArtworkScope
		out.Artwork = append(out.Artwork, res)
	}
	slices.SortFunc(out.Artwork, func(a, b SidecarObservation) int {
		return strings.Compare(a.Slot, b.Slot)
	})
	return out
}

func sidecarBelongsToCurrentLocation(obs SidecarObservation, curDirRel, curAssetRel []byte) bool {
	if !bytes.Equal(parentDirBytes(obs.RelPath.Bytes), curDirRel) {
		return false
	}
	if len(curAssetRel) > 0 && isBasenameSidecarKind(obs.Kind) {
		assetStem := rawMediaStemBytes(baseNameBytesFromRel(curAssetRel))
		scStem := sidecarStemBytes(baseNameBytesFromRel(obs.RelPath.Bytes), obs.Kind)
		if !bytes.Equal(assetStem, scStem) {
			return false
		}
	}
	return true
}

func verifyOneMetadataAgainstFresh(obs, freshObs SidecarObservation, curDirRel, curAssetRel, absDir, rootBytes []byte) SidecarObservation {
	if obs.Status == SidecarStatusIndeterminate {
		return obs
	}
	if obs.Status == SidecarStatusAbsent {
		if freshObs.Slot != "" && freshObs.Status != SidecarStatusAbsent {
			return indeterminateObservation(obs.Slot, obs.Kind, obs.RelPath, "source_changed", nil)
		}
		// If the asset moved/renamed away from obs's previous directory or basename stem,
		// the old sidecar file remaining on disk is confirmed non-applicable to this asset.
		if !sidecarBelongsToCurrentLocation(obs, curDirRel, curAssetRel) {
			return obs
		}
		return reverifyAbsentMetadataPath(absDir, rootBytes, obs)
	}
	if freshObs.Slot == "" {
		return indeterminateObservation(obs.Slot, obs.Kind, obs.RelPath, "source_changed", nil)
	}
	if freshObs.Status != SidecarStatusPresent {
		reason := freshObs.Reason
		if reason == "" {
			reason = "source_changed"
		}
		return indeterminateObservation(obs.Slot, obs.Kind, obs.RelPath, reason, freshObs.Err)
	}
	if freshObs.ContentSHA256 != obs.ContentSHA256 || !bytes.Equal(freshObs.RelPath.Bytes, obs.RelPath.Bytes) {
		return indeterminateObservation(obs.Slot, obs.Kind, obs.RelPath, "source_changed", nil)
	}
	return obs
}

func verifyOneArtworkAgainstFresh(obs, freshObs SidecarObservation) SidecarObservation {
	if obs.Status == SidecarStatusIndeterminate {
		return obs
	}
	if obs.Status == SidecarStatusAbsent {
		if freshObs.Slot != "" && freshObs.Status != SidecarStatusAbsent {
			res := indeterminateObservation(obs.Slot, obs.Kind, obs.RelPath, "source_changed", nil)
			res.ArtworkScope = obs.ArtworkScope
			return res
		}
		return obs
	}
	if freshObs.Slot == "" || freshObs.Status != SidecarStatusPresent ||
		freshObs.Size != obs.Size || !equalOptionalNormalizedMtimePtr(freshObs.Mtime, obs.Mtime) ||
		!bytes.Equal(freshObs.RelPath.Bytes, obs.RelPath.Bytes) {
		reason := freshObs.Reason
		if reason == "" {
			reason = "source_changed"
		}
		res := indeterminateObservation(obs.Slot, obs.Kind, obs.RelPath, reason, freshObs.Err)
		res.ArtworkScope = obs.ArtworkScope
		return res
	}
	return obs
}

func reverifyAbsentMetadataPath(absDir, rootBytes []byte, obs SidecarObservation) SidecarObservation {
	absSidecar, err := paths.JoinRootRelative(rootBytes, obs.RelPath.Bytes)
	if err != nil {
		return indeterminateObservation(obs.Slot, obs.Kind, obs.RelPath, "source_changed", err)
	}
	_, err = os.Lstat(string(absSidecar))
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTDIR) {
		return obs
	}
	if obs.Kind == SidecarKindComicInfoXML && err == nil {
		if raw, _, _, readErr := readSafeRegularFileBytes(absDir, absSidecar, sidecarByteLimit(obs.Kind)); readErr == nil && classifyXMLShape(raw) == xmlShapeOther {
			return obs
		}
	}
	return indeterminateObservation(obs.Slot, obs.Kind, obs.RelPath, "source_changed", err)
}

// hashMetadataSidecarForPoll computes a bounded SHA-256 content signature for
// recognized metadata sidecars during watcher polling so same-size/same-mtime
// replacements trigger a debounced durable SCAN job.
func hashMetadataSidecarForPoll(absDir, absPath []byte) (string, bool) {
	nameBytes := baseNameBytesFromRel(absPath)
	limit := sidecar.MaxComicInfoBytes
	switch {
	case bytes.EqualFold(nameBytes, []byte("series.json")):
		limit = sidecar.MaxMylarBytes
	case hasASCIISuffixFold(nameBytes, []byte(".opf")):
		limit = opf.MaxBytes
	}
	raw, _, _, err := readSafeRegularFileBytes(absDir, absPath, limit)
	if err != nil {
		return "", false
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), true
}

// isSidecarSymlinkEscaping reports whether a symlinked sidecar resolves outside its directory.
func isSidecarSymlinkEscaping(absDir, absPath string) bool {
	realDir, err := filepath.EvalSymlinks(absDir)
	if err != nil {
		return true
	}
	realTarget, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return true
	}
	return !isSubpathOf(realTarget, realDir)
}

func baseNameBytesFromRel(rel []byte) []byte {
	if idx := bytes.LastIndexByte(rel, '/'); idx >= 0 {
		return rel[idx+1:]
	}
	return rel
}

func equalOptionalNormalizedMtimePtr(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return normalizeMtime(*a).Equal(normalizeMtime(*b))
}

func sortedMapKeys[V any](m map[string]V) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
