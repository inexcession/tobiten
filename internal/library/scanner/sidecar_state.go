package scanner

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/events"
	"github.com/inexcession/tobiten/internal/library/resolver"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
	"github.com/inexcession/tobiten/internal/metadata/sidecar"
	"github.com/inexcession/tobiten/internal/metadata/sortkey"
	"github.com/inexcession/tobiten/internal/storage"
)

// SidecarStateVersion is the schema version for scanner-owned JSONB state records.
// Version 2 reflects durable book-level volumes.title_sort persistence (M2-T17.1).
const SidecarStateVersion = 2

// SourceKindEmbedded identifies embedded container metadata (ComicInfo.xml or EPUB OPF).
const SourceKindEmbedded = "embedded"

// SidecarSnapshot is a versioned JSON-serializable snapshot of normalized metadata
// from either embedded container metadata or a verified local sidecar file.
type SidecarSnapshot struct {
	Source      sidecar.Source         `json:"source"`
	Series      sidecar.SeriesMetadata `json:"series"`
	Volume      sidecar.VolumeMetadata `json:"volume"`
	Memberships []sidecar.Membership   `json:"memberships,omitempty"`
}

// PersistedSidecarSource records the last verified or indeterminate state of one
// sidecar slot on a media asset. Confirmed absence removes the slot from Sources.
type PersistedSidecarSource struct {
	Slot          string           `json:"slot"`
	Kind          SidecarKind      `json:"kind"`
	RelPathHex    string           `json:"rel_path_hex"`
	ContentSHA256 string           `json:"content_sha256,omitempty"`
	Status        SidecarStatus    `json:"status"`
	LastGood      *SidecarSnapshot `json:"last_good,omitempty"`
	LastGoodHash  string           `json:"last_good_sha256,omitempty"`
	LastGoodPath  string           `json:"last_good_rel_path_hex,omitempty"`
	Diagnostic    string           `json:"diagnostic,omitempty"`
}

// PersistedArtworkRef records artwork ownership classification without image bytes.
type PersistedArtworkRef struct {
	Slot       string        `json:"slot"`
	Kind       SidecarKind   `json:"kind"`
	Scope      ArtworkScope  `json:"scope"`
	RelPathHex string        `json:"rel_path_hex"`
	Status     SidecarStatus `json:"status"`
	Size       int64         `json:"size,omitempty"`
	Mtime      *time.Time    `json:"mtime,omitempty"`
	Diagnostic string        `json:"diagnostic,omitempty"`
}

// AssetSidecarState is the durable per-asset observation record stored in
// scanner_asset_sidecar_state (migration 0012).
type AssetSidecarState struct {
	Version          int                               `json:"version"`
	HasEmbedded      bool                              `json:"has_embedded"`
	MediaSize        int64                             `json:"media_size"`
	MediaMtime       *time.Time                        `json:"media_mtime,omitempty"`
	MediaDigest      string                            `json:"media_digest,omitempty"`
	Embedded         *SidecarSnapshot                  `json:"embedded,omitempty"`
	Sources          map[string]PersistedSidecarSource `json:"sources,omitempty"`
	Artwork          map[string]PersistedArtworkRef    `json:"artwork,omitempty"`
	PrimarySeriesKey string                            `json:"primary_series_key,omitempty"`
	PrimarySeriesID  string                            `json:"primary_series_id,omitempty"`
	TargetSeriesIDs  []string                          `json:"target_series_ids,omitempty"`
	VolumeID         string                            `json:"volume_id,omitempty"`
}

// FieldOwnership records which source last wrote a derived target field and the
// exact value applied (plus any pre-existing unrelated value to restore).
type FieldOwnership struct {
	SourceID      string          `json:"source_id"`
	SourceKind    string          `json:"source_kind"`
	AppliedValue  json.RawMessage `json:"applied_value"`
	HasPriorValue bool            `json:"has_prior_value,omitempty"`
	PriorValue    json.RawMessage `json:"prior_value,omitempty"`
}

// OwnedCreditRef identifies a volume credit row created/owned by scanner sidecar import.
type OwnedCreditRef struct {
	PersonID   string            `json:"person_id"`
	Role       domain.CreditRole `json:"role"`
	SourceID   string            `json:"source_id"`
	SourceKind string            `json:"source_kind"`
}

// OwnedEntityRef identifies a volume entity link owned by scanner sidecar import.
type OwnedEntityRef struct {
	EntityID   string `json:"entity_id"`
	SourceID   string `json:"source_id"`
	SourceKind string `json:"source_kind"`
}

// TargetOwnershipState stores per-field and per-key provenance for one series
// or volume row in migration 0012 tables.
type TargetOwnershipState struct {
	Version                 int                       `json:"version"`
	Fields                  map[string]FieldOwnership `json:"fields,omitempty"`
	ExternalIDs             map[string]FieldOwnership `json:"external_ids,omitempty"`
	OwnedCredits            []OwnedCreditRef          `json:"owned_credits,omitempty"`
	OwnedEntities           []OwnedEntityRef          `json:"owned_entities,omitempty"`
	OwnedSecondarySeriesIDs []string                  `json:"owned_secondary_series_ids,omitempty"`
}

type fieldCandidate struct {
	sourceID   string
	sourceKind string
	rank       int
	rootID     string
	relPath    []byte
	assetID    string
	valueJSON  json.RawMessage
}

func (c fieldCandidate) isBetterThan(other fieldCandidate) bool {
	if c.rank != other.rank {
		return c.rank < other.rank
	}
	if d := cmp.Compare(c.rootID, other.rootID); d != 0 {
		return d < 0
	}
	if d := bytes.Compare(c.relPath, other.relPath); d != 0 {
		return d < 0
	}
	return cmp.Compare(c.assetID, other.assetID) < 0
}

func newAssetSidecarState() AssetSidecarState {
	return AssetSidecarState{
		Version: SidecarStateVersion,
		Sources: make(map[string]PersistedSidecarSource),
		Artwork: make(map[string]PersistedArtworkRef),
	}
}

func newTargetOwnershipState() TargetOwnershipState {
	return TargetOwnershipState{
		Version:     SidecarStateVersion,
		Fields:      make(map[string]FieldOwnership),
		ExternalIDs: make(map[string]FieldOwnership),
	}
}

func decodeJSONState[T any](raw json.RawMessage, label string, init func() T, fixup func(*T)) (T, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return init(), nil
	}
	var st T
	if err := json.Unmarshal(raw, &st); err != nil {
		var zero T
		return zero, fmt.Errorf("scanner: decode %s: %w", label, err)
	}
	fixup(&st)
	return st, nil
}

func decodeAssetSidecarState(raw json.RawMessage) (AssetSidecarState, error) {
	return decodeJSONState(raw, "asset sidecar state", newAssetSidecarState, func(st *AssetSidecarState) {
		if st.Version <= 0 {
			// Legacy records created before explicit versioning belong to v1.
			st.Version = 1
		}
		if st.Sources == nil {
			st.Sources = make(map[string]PersistedSidecarSource)
		}
		if st.Artwork == nil {
			st.Artwork = make(map[string]PersistedArtworkRef)
		}
	})
}

func decodeTargetOwnershipState(raw json.RawMessage) (TargetOwnershipState, error) {
	return decodeJSONState(raw, "target ownership state", newTargetOwnershipState, func(st *TargetOwnershipState) {
		if st.Version <= 0 {
			st.Version = SidecarStateVersion
		}
		if st.Fields == nil {
			st.Fields = make(map[string]FieldOwnership)
		}
		if st.ExternalIDs == nil {
			st.ExternalIDs = make(map[string]FieldOwnership)
		}
	})
}

func encodeStateJSON(v any) (json.RawMessage, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}

func assetSidecarStateNeedsBookTitleSortRecovery(recordVersion int, st AssetSidecarState) bool {
	if recordVersion >= SidecarStateVersion && st.Version >= SidecarStateVersion {
		return false
	}
	if st.Embedded != nil && strings.TrimSpace(st.Embedded.Volume.TitleSort) != "" {
		return true
	}
	for _, src := range st.Sources {
		if src.Kind == SidecarKindMylar || src.LastGood == nil {
			continue
		}
		if strings.TrimSpace(src.LastGood.Volume.TitleSort) != "" {
			return true
		}
	}
	return false
}

func knownSidecarStateFromRecord(rec storage.AssetSidecarStateRecord) (KnownSidecarState, error) {
	st, err := decodeAssetSidecarState(rec.State)
	if err != nil {
		return KnownSidecarState{}, err
	}
	out := KnownSidecarState{
		HasState:                  true,
		HasEmbedded:               st.HasEmbedded,
		NeedsBookTitleSortRefresh: assetSidecarStateNeedsBookTitleSortRecovery(rec.Version, st),
		MediaSize:                 st.MediaSize,
		MediaMtime:                st.MediaMtime,
		Slots:                     make(map[string]KnownSidecarSlot, len(st.Sources)),
		Artwork:                   make(map[string]KnownSidecarSlot, len(st.Artwork)),
	}
	for slot, src := range st.Sources {
		relBytes, _ := hex.DecodeString(src.RelPathHex)
		out.Slots[slot] = KnownSidecarSlot{
			Kind:          src.Kind,
			RelPathBytes:  relBytes,
			ContentSHA256: src.ContentSHA256,
			Status:        src.Status,
		}
	}
	for slot, art := range st.Artwork {
		relBytes, _ := hex.DecodeString(art.RelPathHex)
		out.Artwork[slot] = KnownSidecarSlot{
			Kind:         art.Kind,
			RelPathBytes: relBytes,
			Status:       art.Status,
			Size:         art.Size,
			Mtime:        art.Mtime,
		}
	}
	return out, nil
}

func snapshotFromSidecarMetadata(meta *sidecar.Metadata) *SidecarSnapshot {
	if meta == nil {
		return nil
	}
	return &SidecarSnapshot{
		Source:      meta.Source,
		Series:      cloneSeriesMetadata(meta.Series),
		Volume:      cloneVolumeMetadata(meta.Volume),
		Memberships: slices.Clone(meta.Memberships),
	}
}

func snapshotFromComicInfo(ci *comicinfo.Metadata) *SidecarSnapshot {
	if ci == nil {
		return nil
	}
	meta := sidecar.Metadata{
		Source: sidecar.SourceComicInfo,
		Series: sidecar.SeriesMetadata{
			Title:     ci.Series,
			Language:  ci.LanguageISO,
			Publisher: ci.Publisher,
			Imprint:   ci.Imprint,
			AgeRating: ci.AgeRating,
			Genres:    slices.Clone(ci.Genre),
			Tags:      slices.Clone(ci.Tags),
		},
		Volume: sidecar.VolumeMetadata{
			Title:      ci.Title,
			Number:     ci.Number,
			Volume:     copyInt32Ptr(ci.Volume),
			Summary:    ci.Summary,
			Publisher:  ci.Publisher,
			Imprint:    ci.Imprint,
			Language:   ci.LanguageISO,
			AgeRating:  ci.AgeRating,
			Manga:      ci.Manga,
			Year:       copyInt32Ptr(ci.Year),
			Month:      copyInt32Ptr(ci.Month),
			Day:        copyInt32Ptr(ci.Day),
			Web:        ci.Web,
			CoverImage: ci.CoverImage,
			Genres:     slices.Clone(ci.Genre),
			Tags:       slices.Clone(ci.Tags),
		},
	}
	if ci.Count != nil && *ci.Count >= 0 {
		tv := int(*ci.Count)
		meta.Series.TotalVolumes = &tv
	}
	if ci.Year != nil && *ci.Year > 0 {
		ry := int(*ci.Year)
		meta.Series.ReleaseYear = &ry
	}
	if gtin := strings.TrimSpace(ci.GTIN); gtin != "" {
		if meta.Volume.ExternalIDs == nil {
			meta.Volume.ExternalIDs = make(map[string]string)
		}
		meta.Volume.ExternalIDs["gtin"] = gtin
	}
	if web := strings.TrimSpace(ci.Web); web != "" {
		if meta.Volume.ExternalIDs == nil {
			meta.Volume.ExternalIDs = make(map[string]string)
		}
		meta.Volume.ExternalIDs["web"] = web
	}
	if ci.Series != "" {
		meta.Memberships = []sidecar.Membership{{
			SeriesTitle: ci.Series,
			Kind:        domain.MembershipKindSeries,
			Source:      domain.MembershipSourceMetadata,
			RawPosition: ci.Number,
			IsPrimary:   true,
		}}
	}
	meta.Volume.Credits = appendComicInfoCreditsForState(*ci)
	meta.Volume.Entities = appendComicInfoEntitiesForState(*ci)
	return snapshotFromSidecarMetadata(&meta)
}

func appendComicInfoCreditsForState(ci comicinfo.Metadata) []sidecar.Credit {
	var out []sidecar.Credit
	add := func(role domain.CreditRole, items []string) {
		for _, item := range items {
			for part := range strings.SplitSeq(item, ",") {
				if name := strings.TrimSpace(part); name != "" {
					out = append(out, sidecar.Credit{Name: name, Role: role})
				}
			}
		}
	}
	add(domain.CreditRoleWriter, ci.Writer)
	add(domain.CreditRolePenciller, ci.Penciller)
	add(domain.CreditRoleInker, ci.Inker)
	add(domain.CreditRoleColorist, ci.Colorist)
	add(domain.CreditRoleLetterer, ci.Letterer)
	add(domain.CreditRoleCoverArtist, ci.CoverArtist)
	add(domain.CreditRoleEditor, ci.Editor)
	add(domain.CreditRoleTranslator, ci.Translator)
	return out
}

func appendComicInfoEntitiesForState(ci comicinfo.Metadata) []sidecar.Entity {
	var out []sidecar.Entity
	add := func(kind domain.EntityKind, items []string) {
		for _, item := range items {
			for part := range strings.SplitSeq(item, ",") {
				if name := strings.TrimSpace(part); name != "" {
					out = append(out, sidecar.Entity{Kind: kind, Name: name})
				}
			}
		}
	}
	add(domain.EntityKindCharacter, ci.Characters)
	add(domain.EntityKindTeam, ci.Teams)
	add(domain.EntityKindLocation, ci.Locations)
	return out
}

func snapshotFromInspectedEmbedded(inspected InspectedFile) *SidecarSnapshot {
	if inspected.OPFMetadata != nil {
		return snapshotFromSidecarMetadata(inspected.OPFMetadata)
	}
	if inspected.ComicInfo != nil {
		return snapshotFromComicInfo(inspected.ComicInfo)
	}
	return nil
}

func (s *SidecarSnapshot) toSidecarMetadata() *sidecar.Metadata {
	if s == nil {
		return nil
	}
	return &sidecar.Metadata{
		Source:      s.Source,
		Series:      cloneSeriesMetadata(s.Series),
		Volume:      cloneVolumeMetadata(s.Volume),
		Memberships: slices.Clone(s.Memberships),
	}
}

func cloneSeriesMetadata(src sidecar.SeriesMetadata) sidecar.SeriesMetadata {
	out := src
	out.ReleaseYear = copyIntPtr(src.ReleaseYear)
	out.TotalVolumes = copyIntPtr(src.TotalVolumes)
	out.Genres = slices.Clone(src.Genres)
	out.Tags = slices.Clone(src.Tags)
	out.ExternalIDs = maps.Clone(src.ExternalIDs)
	out.Credits = slices.Clone(src.Credits)
	return out
}

func cloneVolumeMetadata(src sidecar.VolumeMetadata) sidecar.VolumeMetadata {
	out := src
	out.Volume = copyInt32Ptr(src.Volume)
	out.Year = copyInt32Ptr(src.Year)
	out.Month = copyInt32Ptr(src.Month)
	out.Day = copyInt32Ptr(src.Day)
	out.Genres = slices.Clone(src.Genres)
	out.Tags = slices.Clone(src.Tags)
	out.ExternalIDs = maps.Clone(src.ExternalIDs)
	out.Credits = slices.Clone(src.Credits)
	out.Entities = slices.Clone(src.Entities)
	return out
}

func copyIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func copyInt32Ptr(p *int32) *int32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// applyBundleToState updates prev with newly verified, confirmed-absent, and
// indeterminate observations. Indeterminate entries preserve LastGood provenance.
func applyBundleToState(prev AssetSidecarState, bundle *AssetSidecarBundle) AssetSidecarState {
	out := prev
	out.Version = SidecarStateVersion
	out.Sources = maps.Clone(prev.Sources)
	if out.Sources == nil {
		out.Sources = make(map[string]PersistedSidecarSource)
	}
	out.Artwork = maps.Clone(prev.Artwork)
	if out.Artwork == nil {
		out.Artwork = make(map[string]PersistedArtworkRef)
	}
	if bundle == nil {
		return out
	}

	seenMeta := make(map[string]struct{}, len(bundle.Metadata))
	for _, obs := range bundle.Metadata {
		seenMeta[obs.Slot] = struct{}{}
		applyOneMetadataObs(out.Sources, bundle.DirComplete, obs)
	}
	seenArt := make(map[string]struct{}, len(bundle.Artwork))
	for _, art := range bundle.Artwork {
		seenArt[art.Slot] = struct{}{}
		applyOneArtworkObs(out.Artwork, bundle.DirComplete, art)
	}
	if bundle.DirComplete {
		pruneStaleMovedSlots(out.Sources, out.Artwork, bundle, seenMeta, seenArt)
	}
	return out
}

func applyOneMetadataObs(sources map[string]PersistedSidecarSource, dirComplete bool, obs SidecarObservation) {
	switch obs.Status {
	case SidecarStatusPresent:
		relHex := hex.EncodeToString(obs.RelPath.Bytes)
		sources[obs.Slot] = PersistedSidecarSource{
			Slot:          obs.Slot,
			Kind:          obs.Kind,
			RelPathHex:    relHex,
			ContentSHA256: obs.ContentSHA256,
			Status:        SidecarStatusPresent,
			LastGood:      snapshotFromSidecarMetadata(obs.Metadata),
			LastGoodHash:  obs.ContentSHA256,
			LastGoodPath:  relHex,
		}
	case SidecarStatusAbsent:
		if dirComplete {
			delete(sources, obs.Slot)
		}
	case SidecarStatusIndeterminate:
		existing := sources[obs.Slot]
		existing.Slot = obs.Slot
		existing.Kind = obs.Kind
		existing.RelPathHex = hex.EncodeToString(obs.RelPath.Bytes)
		existing.Status = SidecarStatusIndeterminate
		existing.Diagnostic = obs.Reason
		// Preserve LastGood, LastGoodHash, LastGoodPath verbatim so an
		// unreadable, corrupt, escaping, or ambiguous source never drops
		// its prior owned contribution.
		sources[obs.Slot] = existing
	}
}

func applyOneArtworkObs(artwork map[string]PersistedArtworkRef, dirComplete bool, art SidecarObservation) {
	switch art.Status {
	case SidecarStatusPresent:
		artwork[art.Slot] = PersistedArtworkRef{
			Slot:       art.Slot,
			Kind:       art.Kind,
			Scope:      art.ArtworkScope,
			RelPathHex: hex.EncodeToString(art.RelPath.Bytes),
			Status:     SidecarStatusPresent,
			Size:       art.Size,
			Mtime:      art.Mtime,
		}
	case SidecarStatusAbsent:
		if dirComplete {
			delete(artwork, art.Slot)
		}
	case SidecarStatusIndeterminate:
		existing := artwork[art.Slot]
		existing.Slot = art.Slot
		existing.Kind = art.Kind
		existing.Scope = art.ArtworkScope
		existing.RelPathHex = hex.EncodeToString(art.RelPath.Bytes)
		existing.Status = SidecarStatusIndeterminate
		existing.Diagnostic = art.Reason
		artwork[art.Slot] = existing
	}
}

func pruneStaleMovedSlots(
	sources map[string]PersistedSidecarSource,
	artwork map[string]PersistedArtworkRef,
	bundle *AssetSidecarBundle,
	seenMeta, seenArt map[string]struct{},
) {
	for slot, src := range sources {
		if _, seen := seenMeta[slot]; seen {
			continue
		}
		if slotNoLongerBelongsToBundle(src.RelPathHex, src.Kind, bundle) {
			delete(sources, slot)
		}
	}
	for slot, art := range artwork {
		if _, seen := seenArt[slot]; seen {
			continue
		}
		if slotNoLongerBelongsToBundle(art.RelPathHex, art.Kind, bundle) {
			delete(artwork, slot)
		}
	}
}

func slotNoLongerBelongsToBundle(relPathHex string, kind SidecarKind, bundle *AssetSidecarBundle) bool {
	prevRelBytes, err := hex.DecodeString(relPathHex)
	if err != nil {
		return false
	}
	// If the asset moved to a different complete directory, the old directory's
	// sidecar no longer applies.
	if !bytes.Equal(parentDirBytes(prevRelBytes), bundle.DirRelPath) {
		return true
	}
	// If the asset was renamed in the same complete directory, an old basename
	// sidecar with a different stem no longer owns it.
	if len(bundle.AssetRelPath) > 0 && isBasenameSidecarKind(kind) {
		oldStem := sidecarStemBytes(baseNameBytesFromRel(prevRelBytes), kind)
		newStem := rawMediaStemBytes(baseNameBytesFromRel(bundle.AssetRelPath))
		return len(oldStem) > 0 && !bytes.Equal(oldStem, newStem)
	}
	return false
}

func isBasenameSidecarKind(k SidecarKind) bool {
	return k == SidecarKindComicInfoBase || k == SidecarKindComicInfoXML || k == SidecarKindOPFBase || k == SidecarKindArtworkBook
}

func sidecarStemBytes(name []byte, kind SidecarKind) []byte {
	switch kind {
	case SidecarKindComicInfoBase:
		if hasASCIISuffixFold(name, []byte(".ComicInfo.xml")) {
			return name[:len(name)-len(".ComicInfo.xml")]
		}
	case SidecarKindComicInfoXML:
		if hasASCIISuffixFold(name, []byte(".xml")) {
			return name[:len(name)-len(".xml")]
		}
	case SidecarKindOPFBase:
		if hasASCIISuffixFold(name, []byte(".opf")) {
			return name[:len(name)-len(".opf")]
		}
	case SidecarKindArtworkBook:
		return rawMediaStemBytes(name)
	}
	return nil
}

func sourceRankForVolume(format domain.MediaFormat, sourceKind string) int {
	if sourceKind == SourceKindEmbedded {
		return 0
	}
	isComic := format == domain.MediaFormatCBZ || format == domain.MediaFormatCBR || format == domain.MediaFormatCB7
	if isComic {
		switch SidecarKind(sourceKind) {
		case SidecarKindComicInfoBase:
			return 1
		case SidecarKindComicInfoXML:
			return 2
		case SidecarKindComicInfoGeneric:
			return 3
		case SidecarKindOPFBase:
			return 4
		case SidecarKindOPFGeneric:
			return 5
		}
	} else {
		switch SidecarKind(sourceKind) {
		case SidecarKindOPFBase:
			return 1
		case SidecarKindOPFGeneric:
			return 2
		case SidecarKindComicInfoBase:
			return 3
		case SidecarKindComicInfoXML:
			return 4
		case SidecarKindComicInfoGeneric:
			return 5
		}
	}
	return 999
}

func sourceRankForSeries(format domain.MediaFormat, sourceKind string) int {
	if sourceKind == SourceKindEmbedded {
		return 0
	}
	if SidecarKind(sourceKind) == SidecarKindMylar {
		return 1
	}
	return sourceRankForVolume(format, sourceKind) + 1
}

func makeSourceID(sourceKind, rootID, relPathHex, assetID string) string {
	if sourceKind == SourceKindEmbedded {
		return "embedded:" + assetID
	}
	return "sidecar:" + rootID + ":" + relPathHex + ":" + assetID
}

// mylarAppliesToSeries enforces immediate-directory series matching rules:
// Mylar never enriches an unrelated embedded-series winner in a mixed-title folder.
func mylarAppliesToSeries(mylarSnap *SidecarSnapshot, assetMetaSeriesTitle string, targetSeries domain.Series, folderHasConflictingMetaTitle bool) bool {
	if mylarSnap == nil || mylarSnap.Source != sidecar.SourceMylar {
		return false
	}
	mylarNorm := resolver.NormalizeSeriesTitle(mylarSnap.Series.Title)
	metaNorm := resolver.NormalizeSeriesTitle(assetMetaSeriesTitle)
	targetNorm := resolver.NormalizeSeriesTitle(targetSeries.Title)

	if mylarNorm != "" {
		if metaNorm != "" {
			return mylarNorm == metaNorm && metaNorm == targetNorm
		}
		if folderHasConflictingMetaTitle {
			return false
		}
		// No conflicting per-book metadata series title: allow Mylar to enrich the
		// folder/filename-resolved series when it agrees or is the sole folder series.
		return true
	}
	return !folderHasConflictingMetaTitle
}

// assetMetaSeriesTitleFromState extracts the highest-ranked non-Mylar metadata
// series title (embedded first, then book sidecars) for Mylar agreement checks.
func assetMetaSeriesTitleFromState(format domain.MediaFormat, st AssetSidecarState) string {
	bestRank := 9999
	bestTitle := ""
	if st.Embedded != nil {
		if t := strings.TrimSpace(st.Embedded.Series.Title); t != "" {
			return t
		}
		if len(st.Embedded.Memberships) > 0 {
			if t := strings.TrimSpace(st.Embedded.Memberships[0].SeriesTitle); t != "" {
				return t
			}
		}
	}
	for _, slot := range sortedMapKeys(st.Sources) {
		src := st.Sources[slot]
		if src.Kind == SidecarKindMylar || src.LastGood == nil {
			continue
		}
		r := sourceRankForVolume(format, string(src.Kind))
		if r >= bestRank {
			continue
		}
		t := strings.TrimSpace(src.LastGood.Series.Title)
		if t == "" && len(src.LastGood.Memberships) > 0 {
			t = strings.TrimSpace(src.LastGood.Memberships[0].SeriesTitle)
		}
		if t != "" {
			bestRank = r
			bestTitle = t
		}
	}
	return bestTitle
}

//nolint:unparam // Retains merged metadata return for callers inspecting winning evidence.
func resolveWithMergedEvidence(
	format domain.MediaFormat,
	st AssetSidecarState,
	relPath domain.PathIdentity,
	chain []domain.ResolverName,
) (resolver.Result, *sidecar.Metadata, error) {
	cands := rankedResolverSnapshots(format, st)
	winner := pickSeriesWinner(cands)
	if winner == nil {
		num := pickCompatibleNumber(cands, "")
		if num == "" {
			res, err := resolver.Resolve(nil, relPath, chain)
			return res, nil, err
		}
		meta := &sidecar.Metadata{Source: sidecar.SourceComicInfo, Volume: sidecar.VolumeMetadata{Number: num}}
		res, err := resolver.Resolve(&comicinfo.Metadata{Number: num}, relPath, chain)
		return res, meta, err
	}

	mergedMeta := winner.toSidecarMetadata()
	winTitle := snapshotPrimarySeriesTitle(winner)
	winNorm := resolver.NormalizeSeriesTitle(winTitle)

	if mergedMeta.Source == sidecar.SourceComicInfo {
		if mergedMeta.Volume.Volume == nil {
			mergedMeta.Volume.Volume = pickCompatibleComicInfoRun(cands, winNorm)
		}
		if !isUsableNumber(mergedMeta.Volume.Number) {
			if num := pickCompatibleNumber(cands, winNorm); num != "" {
				mergedMeta.Volume.Number = num
			}
		}
		res, err := resolver.Resolve(&comicinfo.Metadata{
			Series: mergedMeta.Series.Title,
			Volume: mergedMeta.Volume.Volume,
			Number: mergedMeta.Volume.Number,
		}, relPath, chain)
		return res, mergedMeta, err
	}

	if !hasOPFPrimaryPosition(mergedMeta) && !isUsableNumber(mergedMeta.Volume.Number) {
		if num := pickCompatibleNumber(cands, winNorm); num != "" {
			mergedMeta.Volume.Number = num
		}
	}
	res, err := resolver.ResolveSidecar(mergedMeta, relPath, chain)
	return res, mergedMeta, err
}

func rankedResolverSnapshots(format domain.MediaFormat, st AssetSidecarState) []*SidecarSnapshot {
	type resSource struct {
		rank int
		snap *SidecarSnapshot
	}
	var cands []resSource
	if st.Embedded != nil {
		cands = append(cands, resSource{rank: 0, snap: st.Embedded})
	}
	for _, slot := range sortedMapKeys(st.Sources) {
		src := st.Sources[slot]
		if src.Kind == SidecarKindMylar || src.LastGood == nil {
			continue
		}
		cands = append(cands, resSource{
			rank: sourceRankForVolume(format, string(src.Kind)),
			snap: src.LastGood,
		})
	}
	slices.SortFunc(cands, func(a, b resSource) int {
		return cmp.Compare(a.rank, b.rank)
	})
	out := make([]*SidecarSnapshot, len(cands))
	for i, c := range cands {
		out[i] = c.snap
	}
	return out
}

func pickSeriesWinner(cands []*SidecarSnapshot) *SidecarSnapshot {
	for _, snap := range cands {
		if snapshotPrimarySeriesTitle(snap) != "" {
			return snap
		}
	}
	return nil
}

func snapshotPrimarySeriesTitle(snap *SidecarSnapshot) string {
	if snap == nil {
		return ""
	}
	if len(snap.Memberships) > 0 {
		if t := strings.TrimSpace(snap.Memberships[0].SeriesTitle); t != "" {
			return t
		}
	}
	return strings.TrimSpace(snap.Series.Title)
}

func pickCompatibleComicInfoRun(cands []*SidecarSnapshot, winNorm string) *int32 {
	for _, snap := range cands {
		if snap.Source != sidecar.SourceComicInfo || snap.Volume.Volume == nil || *snap.Volume.Volume < 0 {
			continue
		}
		tNorm := resolver.NormalizeSeriesTitle(snapshotPrimarySeriesTitle(snap))
		if tNorm != "" && tNorm == winNorm {
			v := *snap.Volume.Volume
			return &v
		}
	}
	return nil
}

func pickCompatibleNumber(cands []*SidecarSnapshot, winNorm string) string {
	for _, snap := range cands {
		if !isUsableNumber(snap.Volume.Number) {
			continue
		}
		tNorm := resolver.NormalizeSeriesTitle(snapshotPrimarySeriesTitle(snap))
		if winNorm != "" && tNorm != "" && tNorm != winNorm {
			continue
		}
		return strings.TrimSpace(snap.Volume.Number)
	}
	return ""
}

func isUsableNumber(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	res, err := resolver.Resolve(&comicinfo.Metadata{Number: s}, domain.NewPathIdentity([]byte("a.cbz")), domain.DefaultResolverChain())
	return err == nil && res.Number != nil
}

func hasOPFPrimaryPosition(meta *sidecar.Metadata) bool {
	if meta == nil || len(meta.Memberships) == 0 {
		return false
	}
	return meta.Memberships[0].Position != nil
}

type assetContributor struct {
	asset domain.MediaAsset
	state AssetSidecarState
}

func resolveSourceRelBytes(asset domain.MediaAsset, sourceKind, relPathHex string) []byte {
	if sourceKind != SourceKindEmbedded {
		if decoded, err := hex.DecodeString(relPathHex); err == nil && len(decoded) > 0 {
			return decoded
		}
	}
	return asset.RelPathBytes
}

func addCandidateField(fields map[string]fieldCandidate, name string, base fieldCandidate, val any) {
	raw, err := json.Marshal(val)
	if err != nil {
		return
	}
	base.valueJSON = raw
	if prev, ok := fields[name]; !ok || base.isBetterThan(prev) {
		fields[name] = base
	}
}

func addCandidateExtID(extIDs map[string]fieldCandidate, key string, base fieldCandidate, val string) {
	if strings.TrimSpace(key) == "" || strings.TrimSpace(val) == "" {
		return
	}
	addCandidateField(extIDs, key, base, val)
}

func addOptionalTrimmedField(fields map[string]fieldCandidate, name string, base fieldCandidate, val string) {
	if trimmed := strings.TrimSpace(val); trimmed != "" {
		addCandidateField(fields, name, base, trimmed)
	}
}

func forEachAssetSnapshot(asset domain.MediaAsset, st AssetSidecarState, fn func(sourceKind, relPathHex string, snap *SidecarSnapshot)) {
	if st.Embedded != nil {
		fn(SourceKindEmbedded, hex.EncodeToString(asset.RelPathBytes), st.Embedded)
	}
	for _, slot := range sortedMapKeys(st.Sources) {
		src := st.Sources[slot]
		if src.LastGood == nil {
			continue
		}
		relHex := src.LastGoodPath
		if relHex == "" {
			relHex = src.RelPathHex
		}
		fn(string(src.Kind), relHex, src.LastGood)
	}
}

type volumeCandidateAcc struct {
	fields          map[string]fieldCandidate
	extIDs          map[string]fieldCandidate
	bestCreditsCand *fieldCandidate
	bestCreditsSnap *SidecarSnapshot
	bestEntCand     *fieldCandidate
	bestEntSnap     *SidecarSnapshot
}

func (acc *volumeCandidateAcc) consider(asset domain.MediaAsset, sourceKind, relPathHex string, snap *SidecarSnapshot) {
	if snap == nil || snap.Source == sidecar.SourceMylar {
		return
	}
	base := fieldCandidate{
		sourceID:   makeSourceID(sourceKind, asset.LibraryRootID, relPathHex, asset.ID),
		sourceKind: sourceKind,
		rank:       sourceRankForVolume(asset.Format, sourceKind),
		rootID:     asset.LibraryRootID,
		relPath:    resolveSourceRelBytes(asset, sourceKind, relPathHex),
		assetID:    asset.ID,
	}
	v := snap.Volume
	addOptionalTrimmedField(acc.fields, "title", base, v.Title)
	addOptionalTrimmedField(acc.fields, "title_sort", base, v.TitleSort)
	addOptionalTrimmedField(acc.fields, "summary", base, v.Summary)
	if rd := snapshotReleaseDate(v); rd != nil {
		addCandidateField(acc.fields, "release_date", base, rd.UTC().Format(time.DateOnly))
	}
	for _, k := range sortedMapKeys(v.ExternalIDs) {
		addCandidateExtID(acc.extIDs, k, base, v.ExternalIDs[k])
	}
	if len(v.Credits) > 0 && (acc.bestCreditsCand == nil || base.isBetterThan(*acc.bestCreditsCand)) {
		c := base
		acc.bestCreditsCand = &c
		acc.bestCreditsSnap = snap
	}
	if len(v.Entities) > 0 && (acc.bestEntCand == nil || base.isBetterThan(*acc.bestEntCand)) {
		c := base
		acc.bestEntCand = &c
		acc.bestEntSnap = snap
	}
}

func collectVolumeFieldCandidates(contributors []assetContributor) (map[string]fieldCandidate, map[string]fieldCandidate, *fieldCandidate, *SidecarSnapshot, *fieldCandidate, *SidecarSnapshot) {
	acc := volumeCandidateAcc{
		fields: make(map[string]fieldCandidate),
		extIDs: make(map[string]fieldCandidate),
	}
	for _, contrib := range contributors {
		if contrib.asset.MissingSince != nil {
			continue
		}
		forEachAssetSnapshot(contrib.asset, contrib.state, func(sourceKind, relPathHex string, snap *SidecarSnapshot) {
			if sourceKind != string(SidecarKindMylar) {
				acc.consider(contrib.asset, sourceKind, relPathHex, snap)
			}
		})
	}
	return acc.fields, acc.extIDs, acc.bestCreditsCand, acc.bestCreditsSnap, acc.bestEntCand, acc.bestEntSnap
}

func considerMylarSeriesSnap(fields, extIDs map[string]fieldCandidate, base fieldCandidate, s sidecar.SeriesMetadata) {
	addOptionalTrimmedField(fields, "summary", base, s.Summary)
	addOptionalTrimmedField(fields, "publisher", base, s.Publisher)
	addOptionalTrimmedField(fields, "imprint", base, s.Imprint)
	addOptionalTrimmedField(fields, "age_rating", base, s.AgeRating)
	if s.Status != "" {
		addCandidateField(fields, "status", base, string(s.Status))
	}
	if s.ReleaseYear != nil && *s.ReleaseYear > 0 {
		addCandidateField(fields, "release_year", base, *s.ReleaseYear)
	}
	if s.TotalVolumes != nil && *s.TotalVolumes >= 0 {
		addCandidateField(fields, "total_volumes", base, *s.TotalVolumes)
	}
	for _, k := range sortedMapKeys(s.ExternalIDs) {
		addCandidateExtID(extIDs, k, base, s.ExternalIDs[k])
	}
}

func considerBookSeriesSnap(fields map[string]fieldCandidate, base fieldCandidate, snap *SidecarSnapshot) {
	s := snap.Series
	addOptionalTrimmedField(fields, "language", base, firstNonEmptyStr(s.Language, snap.Volume.Language))
	addOptionalTrimmedField(fields, "publisher", base, firstNonEmptyStr(s.Publisher, snap.Volume.Publisher))
	addOptionalTrimmedField(fields, "imprint", base, firstNonEmptyStr(s.Imprint, snap.Volume.Imprint))
	addOptionalTrimmedField(fields, "age_rating", base, firstNonEmptyStr(s.AgeRating, snap.Volume.AgeRating))
	if genres := firstNonEmptySlice(cleanStringSlice(s.Genres), cleanStringSlice(snap.Volume.Genres)); len(genres) > 0 {
		addCandidateField(fields, "genres", base, genres)
	}
	if tags := firstNonEmptySlice(cleanStringSlice(s.Tags), cleanStringSlice(snap.Volume.Tags)); len(tags) > 0 {
		addCandidateField(fields, "tags", base, tags)
	}
	if s.TotalVolumes != nil && *s.TotalVolumes >= 0 {
		addCandidateField(fields, "total_volumes", base, *s.TotalVolumes)
	}
	if s.ReleaseYear != nil && *s.ReleaseYear > 0 {
		addCandidateField(fields, "release_year", base, *s.ReleaseYear)
	}
}

func firstNonEmptySlice(a, b []string) []string {
	if len(a) > 0 {
		return a
	}
	return b
}

func collectSeriesFieldCandidates(target domain.Series, contributors []assetContributor, dirConflicting map[string]bool) (map[string]fieldCandidate, map[string]fieldCandidate) {
	fields := make(map[string]fieldCandidate)
	extIDs := make(map[string]fieldCandidate)

	for _, contrib := range contributors {
		if contrib.asset.MissingSince != nil {
			continue
		}
		if contrib.state.PrimarySeriesID != "" && contrib.state.PrimarySeriesID != target.ID {
			continue
		}
		metaTitle := assetMetaSeriesTitleFromState(contrib.asset.Format, contrib.state)
		dirKey := contrib.asset.LibraryRootID + "\x00" + string(parentDirBytes(contrib.asset.RelPathBytes))
		forEachAssetSnapshot(contrib.asset, contrib.state, func(sourceKind, relPathHex string, snap *SidecarSnapshot) {
			if sourceKind == string(SidecarKindMylar) && !mylarAppliesToSeries(snap, metaTitle, target, dirConflicting[dirKey]) {
				return
			}
			base := fieldCandidate{
				sourceID:   makeSourceID(sourceKind, contrib.asset.LibraryRootID, relPathHex, contrib.asset.ID),
				sourceKind: sourceKind,
				rank:       sourceRankForSeries(contrib.asset.Format, sourceKind),
				rootID:     contrib.asset.LibraryRootID,
				relPath:    resolveSourceRelBytes(contrib.asset, sourceKind, relPathHex),
				assetID:    contrib.asset.ID,
			}
			if sourceKind == string(SidecarKindMylar) {
				considerMylarSeriesSnap(fields, extIDs, base, snap.Series)
				return
			}
			considerBookSeriesSnap(fields, base, snap)
		})
	}
	return fields, extIDs
}

func parentDirBytes(rel []byte) []byte {
	if idx := bytes.LastIndexByte(rel, '/'); idx >= 0 {
		return rel[:idx]
	}
	return nil
}

func snapshotReleaseDate(v sidecar.VolumeMetadata) *time.Time {
	if v.Year == nil || *v.Year <= 0 {
		return nil
	}
	m := int32(1)
	d := int32(1)
	if v.Month != nil && *v.Month >= 1 && *v.Month <= 12 {
		m = *v.Month
	}
	if v.Day != nil && *v.Day >= 1 && *v.Day <= 31 {
		d = *v.Day
	}
	t := time.Date(int(*v.Year), time.Month(m), int(d), 0, 0, 0, 0, time.UTC)
	return &t
}

func jsonCanonicalEqual(a, b json.RawMessage) bool {
	if len(bytes.TrimSpace(a)) == 0 && len(bytes.TrimSpace(b)) == 0 {
		return true
	}
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		return bytes.Equal(bytes.TrimSpace(a), bytes.TrimSpace(b))
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		return false
	}
	ba, err := json.Marshal(va)
	if err != nil {
		return false
	}
	bb, err := json.Marshal(vb)
	if err != nil {
		return false
	}
	return bytes.Equal(ba, bb)
}

type fieldReconcileDecision struct {
	apply     bool
	clearVal  bool
	valueJSON json.RawMessage
}

func reconcileOwnedField(
	ownMap map[string]FieldOwnership,
	field string,
	locked bool,
	currentHasVal bool,
	currentJSON json.RawMessage,
	cand *fieldCandidate,
) (fieldReconcileDecision, bool) {
	if locked {
		return fieldReconcileDecision{}, false
	}
	prev, hasPrev := ownMap[field]
	if hasPrev {
		if !jsonCanonicalEqual(currentJSON, prev.AppliedValue) {
			delete(ownMap, field)
			return fieldReconcileDecision{}, true
		}
		if cand == nil {
			delete(ownMap, field)
			if prev.HasPriorValue {
				return fieldReconcileDecision{apply: true, valueJSON: prev.PriorValue}, true
			}
			return fieldReconcileDecision{apply: true, clearVal: true}, true
		}
		if cand.sourceID == prev.SourceID && cand.sourceKind == prev.SourceKind && jsonCanonicalEqual(cand.valueJSON, prev.AppliedValue) {
			return fieldReconcileDecision{}, false
		}
		prev.SourceID = cand.sourceID
		prev.SourceKind = cand.sourceKind
		prev.AppliedValue = slices.Clone(cand.valueJSON)
		ownMap[field] = prev
		return fieldReconcileDecision{apply: true, valueJSON: cand.valueJSON}, true
	}

	if cand == nil || currentHasVal {
		return fieldReconcileDecision{}, false
	}
	ownMap[field] = FieldOwnership{
		SourceID:      cand.sourceID,
		SourceKind:    cand.sourceKind,
		AppliedValue:  slices.Clone(cand.valueJSON),
		HasPriorValue: false,
	}
	return fieldReconcileDecision{apply: true, valueJSON: cand.valueJSON}, true
}

func reconcileOptStringField(ownMap map[string]FieldOwnership, cands map[string]fieldCandidate, field string, locked bool, ptr **string) bool {
	var curJSON json.RawMessage
	hasVal := *ptr != nil && strings.TrimSpace(**ptr) != ""
	if hasVal {
		curJSON, _ = json.Marshal(**ptr)
	}
	dec, changed := reconcileOwnedField(ownMap, field, locked, hasVal, curJSON, lookupCandPtr(cands, field))
	if dec.apply {
		if dec.clearVal {
			*ptr = nil
		} else {
			var s string
			if json.Unmarshal(dec.valueJSON, &s) == nil {
				*ptr = &s
			}
		}
	}
	return changed
}

func reconcileOptIntField(ownMap map[string]FieldOwnership, cands map[string]fieldCandidate, field string, locked bool, ptr **int) bool {
	var curJSON json.RawMessage
	hasVal := *ptr != nil
	if hasVal {
		curJSON, _ = json.Marshal(**ptr)
	}
	dec, changed := reconcileOwnedField(ownMap, field, locked, hasVal, curJSON, lookupCandPtr(cands, field))
	if dec.apply {
		if dec.clearVal {
			*ptr = nil
		} else {
			var v int
			if json.Unmarshal(dec.valueJSON, &v) == nil {
				*ptr = &v
			}
		}
	}
	return changed
}

func reconcileStrSliceField(ownMap map[string]FieldOwnership, cands map[string]fieldCandidate, field string, locked bool, slice *[]string) bool {
	var curJSON json.RawMessage
	hasVal := len(*slice) > 0
	if hasVal {
		curJSON, _ = json.Marshal(*slice)
	}
	dec, changed := reconcileOwnedField(ownMap, field, locked, hasVal, curJSON, lookupCandPtr(cands, field))
	if dec.apply {
		if dec.clearVal {
			*slice = []string{}
		} else {
			var v []string
			if json.Unmarshal(dec.valueJSON, &v) == nil {
				*slice = v
			}
		}
	}
	return changed
}

func reconcileExternalIDsMap(ownMap map[string]FieldOwnership, extCands map[string]fieldCandidate, locked bool, target map[string]any) bool {
	if locked {
		return false
	}
	allKeys := make(map[string]struct{}, len(ownMap)+len(extCands))
	for k := range ownMap {
		allKeys[k] = struct{}{}
	}
	for k := range extCands {
		allKeys[k] = struct{}{}
	}
	changed := false
	for _, k := range sortedMapKeys(allKeys) {
		curVal, hasCur := target[k]
		var curJSON json.RawMessage
		if hasCur {
			curJSON, _ = json.Marshal(curVal)
		}
		dec, mod := reconcileOwnedField(ownMap, k, false, hasCur, curJSON, lookupCandPtr(extCands, k))
		if mod {
			changed = true
		}
		if !dec.apply {
			continue
		}
		if dec.clearVal {
			delete(target, k)
			continue
		}
		var v any
		if json.Unmarshal(dec.valueJSON, &v) == nil {
			target[k] = v
		}
	}
	return changed
}

func lookupCandPtr(m map[string]fieldCandidate, key string) *fieldCandidate {
	if c, ok := m[key]; ok {
		return &c
	}
	return nil
}

func applySeriesOwnershipReconcile(
	existing domain.Series,
	own *TargetOwnershipState,
	cands map[string]fieldCandidate,
	extCands map[string]fieldCandidate,
	now time.Time,
) (domain.Series, bool, bool) {
	out := existing
	out.Genres = slices.Clone(existing.Genres)
	out.Tags = slices.Clone(existing.Tags)
	out.ExternalIDs = maps.Clone(existing.ExternalIDs)
	out.LockedFields = maps.Clone(existing.LockedFields)
	if out.ExternalIDs == nil {
		out.ExternalIDs = map[string]any{}
	}
	wholeLocked := existing.LockedFields.IsLocked("*")
	locked := func(f string) bool { return wholeLocked || existing.LockedFields.IsLocked(f) }

	ownChanged := false
	ownChanged = reconcileOptStringField(own.Fields, cands, "summary", locked("summary"), &out.Summary) || ownChanged
	ownChanged = reconcileOptStringField(own.Fields, cands, "publisher", locked("publisher"), &out.Publisher) || ownChanged
	ownChanged = reconcileOptStringField(own.Fields, cands, "imprint", locked("imprint"), &out.Imprint) || ownChanged
	ownChanged = reconcileOptStringField(own.Fields, cands, "language", locked("language"), &out.Language) || ownChanged
	ownChanged = reconcileOptStringField(own.Fields, cands, "age_rating", locked("age_rating"), &out.AgeRating) || ownChanged
	ownChanged = reconcileOptIntField(own.Fields, cands, "total_volumes", locked("total_volumes"), &out.TotalVolumes) || ownChanged
	ownChanged = reconcileOptIntField(own.Fields, cands, "release_year", locked("release_year"), &out.ReleaseYear) || ownChanged
	ownChanged = reconcileStrSliceField(own.Fields, cands, "genres", locked("genres"), &out.Genres) || ownChanged
	ownChanged = reconcileStrSliceField(own.Fields, cands, "tags", locked("tags"), &out.Tags) || ownChanged
	ownChanged = reconcileSeriesStatusField(own.Fields, cands, locked("status"), &out.Status) || ownChanged
	ownChanged = reconcileExternalIDsMap(own.ExternalIDs, extCands, locked("external_ids"), out.ExternalIDs) || ownChanged
	if !locked("title_sort") {
		if derived := sortkey.SeriesTitleSort(seriesSortInput(out)); derived != "" {
			out.TitleSort = derived
		}
	}

	seriesChanged := !seriesMetadataEqualForSidecar(existing, out)
	if seriesChanged {
		out.UpdatedAt = now
	}
	return out, seriesChanged, ownChanged
}

func reconcileSeriesStatusField(ownMap map[string]FieldOwnership, cands map[string]fieldCandidate, locked bool, status *domain.SeriesStatus) bool {
	var curJSON json.RawMessage
	hasVal := *status != "" && *status != domain.SeriesStatusOngoing
	if *status != "" {
		curJSON, _ = json.Marshal(string(*status))
	}
	dec, changed := reconcileOwnedField(ownMap, "status", locked, hasVal, curJSON, lookupCandPtr(cands, "status"))
	if dec.apply {
		if dec.clearVal {
			*status = domain.SeriesStatusOngoing
		} else {
			var st string
			if json.Unmarshal(dec.valueJSON, &st) == nil && isValidSeriesStatus(domain.SeriesStatus(st)) {
				*status = domain.SeriesStatus(st)
			}
		}
	}
	return changed
}

func applyVolumeOwnershipReconcile(
	existing domain.Volume,
	own *TargetOwnershipState,
	cands map[string]fieldCandidate,
	extCands map[string]fieldCandidate,
	now time.Time,
) (domain.Volume, bool, bool, error) {
	out := existing
	out.ExternalIDs = maps.Clone(existing.ExternalIDs)
	out.LockedFields = maps.Clone(existing.LockedFields)
	if out.ExternalIDs == nil {
		out.ExternalIDs = map[string]any{}
	}
	wholeLocked := existing.LockedFields.IsLocked("*")
	locked := func(f string) bool { return wholeLocked || existing.LockedFields.IsLocked(f) }

	ownChanged := false
	ownChanged = reconcileOptStringField(own.Fields, cands, "title", locked("title"), &out.Title) || ownChanged
	ownChanged = reconcileOptStringField(own.Fields, cands, "title_sort", locked("title_sort"), &out.TitleSort) || ownChanged
	ownChanged = reconcileOptStringField(own.Fields, cands, "summary", locked("summary"), &out.Summary) || ownChanged
	ownChanged = reconcileReleaseDateField(own.Fields, cands, locked("release_date"), &out.ReleaseDate) || ownChanged
	ownChanged = reconcileExternalIDsMap(own.ExternalIDs, extCands, locked("external_ids"), out.ExternalIDs) || ownChanged

	same, err := indexedVolumesEqual(existing, out)
	if err != nil {
		return domain.Volume{}, false, false, err
	}
	if !same {
		out.UpdatedAt = now
	}
	return out, !same, ownChanged, nil
}

func reconcileReleaseDateField(ownMap map[string]FieldOwnership, cands map[string]fieldCandidate, locked bool, rd **time.Time) bool {
	var curJSON json.RawMessage
	hasVal := *rd != nil
	if hasVal {
		curJSON, _ = json.Marshal((*rd).UTC().Format(time.DateOnly))
	}
	dec, changed := reconcileOwnedField(ownMap, "release_date", locked, hasVal, curJSON, lookupCandPtr(cands, "release_date"))
	if dec.apply {
		if dec.clearVal {
			*rd = nil
		} else {
			var ds string
			if json.Unmarshal(dec.valueJSON, &ds) == nil {
				if t, err := time.Parse(time.DateOnly, ds); err == nil {
					tu := t.UTC()
					*rd = &tu
				}
			}
		}
	}
	return changed
}

func seriesMetadataEqualForSidecar(a, b domain.Series) bool {
	if !indexedSeriesEqual(a, b) ||
		a.Status != b.Status ||
		!ptrEqual(a.Summary, b.Summary) {
		return false
	}
	sameExt, err := jsonMapsEqual(a.ExternalIDs, b.ExternalIDs)
	return err == nil && sameExt
}

// recordInitialSeriesOwnership writes initial field ownership records for fields
// that a brand-new series received from the winning embedded/sidecar candidates.
func recordInitialSeriesOwnership(series domain.Series, own *TargetOwnershipState, cands map[string]fieldCandidate, extCands map[string]fieldCandidate) bool {
	changed := false
	setIfPresent := func(field string, actual any) {
		c, ok := cands[field]
		if !ok {
			return
		}
		raw, err := json.Marshal(actual)
		if err != nil || !jsonCanonicalEqual(raw, c.valueJSON) {
			return
		}
		own.Fields[field] = FieldOwnership{
			SourceID:     c.sourceID,
			SourceKind:   c.sourceKind,
			AppliedValue: slices.Clone(raw),
		}
		changed = true
	}
	if series.Summary != nil {
		setIfPresent("summary", *series.Summary)
	}
	if series.Publisher != nil {
		setIfPresent("publisher", *series.Publisher)
	}
	if series.Imprint != nil {
		setIfPresent("imprint", *series.Imprint)
	}
	if series.Language != nil {
		setIfPresent("language", *series.Language)
	}
	if series.AgeRating != nil {
		setIfPresent("age_rating", *series.AgeRating)
	}
	if series.TotalVolumes != nil {
		setIfPresent("total_volumes", *series.TotalVolumes)
	}
	if series.ReleaseYear != nil {
		setIfPresent("release_year", *series.ReleaseYear)
	}
	if len(series.Genres) > 0 {
		setIfPresent("genres", series.Genres)
	}
	if len(series.Tags) > 0 {
		setIfPresent("tags", series.Tags)
	}
	if series.Status != "" {
		setIfPresent("status", string(series.Status))
	}
	for _, k := range sortedMapKeys(extCands) {
		actualVal, ok := series.ExternalIDs[k]
		if !ok {
			continue
		}
		raw, err := json.Marshal(actualVal)
		if err != nil || !jsonCanonicalEqual(raw, extCands[k].valueJSON) {
			continue
		}
		own.ExternalIDs[k] = FieldOwnership{
			SourceID:     extCands[k].sourceID,
			SourceKind:   extCands[k].sourceKind,
			AppliedValue: slices.Clone(raw),
		}
		changed = true
	}
	return changed
}

// recordInitialVolumeOwnership writes initial field ownership records for fields
// that a brand-new volume received from the winning embedded/sidecar candidates.
func recordInitialVolumeOwnership(vol domain.Volume, own *TargetOwnershipState, cands map[string]fieldCandidate, extCands map[string]fieldCandidate) bool {
	changed := false
	setIfPresent := func(field string, actual any) {
		c, ok := cands[field]
		if !ok {
			return
		}
		raw, err := json.Marshal(actual)
		if err != nil || !jsonCanonicalEqual(raw, c.valueJSON) {
			return
		}
		own.Fields[field] = FieldOwnership{
			SourceID:     c.sourceID,
			SourceKind:   c.sourceKind,
			AppliedValue: slices.Clone(raw),
		}
		changed = true
	}
	if vol.Title != nil {
		setIfPresent("title", *vol.Title)
	}
	if vol.TitleSort != nil {
		setIfPresent("title_sort", *vol.TitleSort)
	}
	if vol.Summary != nil {
		setIfPresent("summary", *vol.Summary)
	}
	if vol.ReleaseDate != nil {
		setIfPresent("release_date", vol.ReleaseDate.UTC().Format(time.DateOnly))
	}
	for _, k := range sortedMapKeys(extCands) {
		actualVal, ok := vol.ExternalIDs[k]
		if !ok {
			continue
		}
		raw, err := json.Marshal(actualVal)
		if err != nil || !jsonCanonicalEqual(raw, extCands[k].valueJSON) {
			continue
		}
		own.ExternalIDs[k] = FieldOwnership{
			SourceID:     extCands[k].sourceID,
			SourceKind:   extCands[k].sourceKind,
			AppliedValue: slices.Clone(raw),
		}
		changed = true
	}
	return changed
}

func loadTargetOwnershipForUpdate(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	targetType string,
	targetID string,
) (TargetOwnershipState, error) {
	if targetType == "series" {
		rec, err := cw.GetSeriesMetadataOwnershipForUpdate(ctx, targetID)
		if errors.Is(err, storage.ErrNotFound) {
			return newTargetOwnershipState(), nil
		}
		if err != nil {
			return TargetOwnershipState{}, err
		}
		return decodeTargetOwnershipState(rec.State)
	}
	rec, err := cw.GetVolumeMetadataOwnershipForUpdate(ctx, targetID)
	if errors.Is(err, storage.ErrNotFound) {
		return newTargetOwnershipState(), nil
	}
	if err != nil {
		return TargetOwnershipState{}, err
	}
	return decodeTargetOwnershipState(rec.State)
}

func persistSeriesOwnership(ctx context.Context, cw storage.CatalogueWriteRepository, seriesID string, own TargetOwnershipState, now time.Time) error {
	if len(own.Fields) == 0 && len(own.ExternalIDs) == 0 {
		return cw.DeleteSeriesMetadataOwnership(ctx, seriesID)
	}
	raw, err := encodeStateJSON(own)
	if err != nil {
		return err
	}
	rec := storage.SeriesMetadataOwnershipRecord{
		SeriesID:  seriesID,
		Version:   SidecarStateVersion,
		State:     raw,
		UpdatedAt: now,
	}
	return cw.UpsertSeriesMetadataOwnership(ctx, &rec)
}

func persistVolumeOwnership(ctx context.Context, cw storage.CatalogueWriteRepository, volumeID string, own TargetOwnershipState, now time.Time) error {
	if len(own.Fields) == 0 && len(own.ExternalIDs) == 0 && len(own.OwnedCredits) == 0 && len(own.OwnedEntities) == 0 && len(own.OwnedSecondarySeriesIDs) == 0 {
		return cw.DeleteVolumeMetadataOwnership(ctx, volumeID)
	}
	raw, err := encodeStateJSON(own)
	if err != nil {
		return err
	}
	rec := storage.VolumeMetadataOwnershipRecord{
		VolumeID:  volumeID,
		Version:   SidecarStateVersion,
		State:     raw,
		UpdatedAt: now,
	}
	return cw.UpsertVolumeMetadataOwnership(ctx, &rec)
}

func persistAssetSidecarState(ctx context.Context, cw storage.CatalogueWriteRepository, assetID string, st AssetSidecarState, now time.Time) error {
	raw, err := encodeStateJSON(st)
	if err != nil {
		return err
	}
	targets := slices.Clone(st.TargetSeriesIDs)
	slices.Sort(targets)
	targets = slices.Compact(targets)
	if targets == nil {
		targets = []string{}
	}
	rec := storage.AssetSidecarStateRecord{
		AssetID:         assetID,
		Version:         SidecarStateVersion,
		TargetSeriesIDs: targets,
		State:           raw,
		UpdatedAt:       now,
	}
	return cw.UpsertAssetSidecarState(ctx, &rec)
}

// buildDirectoryConflictMapForSeries computes complete immediate-directory
// Mylar conflict flags strictly scoped to the directories containing
// contributors to targetSeries (including embedded-only and filename/folder-resolved
// siblings that do not belong to targetSeries), without loading the full root.
func buildDirectoryConflictMapForSeries(ctx context.Context, cw storage.CatalogueWriteRepository, contributors []assetContributor) (map[string]bool, error) {
	type dirRef struct {
		rootID    string
		parentDir []byte
	}
	dirs := make(map[string]dirRef)
	for _, c := range contributors {
		if c.asset.MissingSince != nil {
			continue
		}
		pd := parentDirBytes(c.asset.RelPathBytes)
		key := c.asset.LibraryRootID + "\x00" + string(pd)
		if _, exists := dirs[key]; !exists {
			dirs[key] = dirRef{rootID: c.asset.LibraryRootID, parentDir: slices.Clone(pd)}
		}
	}
	if len(dirs) == 0 {
		return nil, nil
	}
	titlesByDir := make(map[string]map[string]struct{}, len(dirs))
	seriesIDsByDir := make(map[string]map[string]struct{}, len(dirs))
	for _, dirKey := range sortedMapKeys(dirs) {
		ref := dirs[dirKey]
		ctxRows, err := cw.ListAssetSeriesContextByLibraryRootDir(ctx, ref.rootID, ref.parentDir)
		if err != nil {
			return nil, err
		}
		for _, row := range ctxRows {
			recordDirSeriesContext(row, dirKey, titlesByDir, seriesIDsByDir)
		}
	}
	out := make(map[string]bool, len(dirs))
	for dirKey := range dirs {
		out[dirKey] = len(titlesByDir[dirKey]) > 1 || len(seriesIDsByDir[dirKey]) > 1
	}
	return out, nil
}

func entriesHaveSidecarEvidence(entries []storage.AssetSidecarStateEntry) (bool, error) {
	return entriesHaveEvidenceMatch(entries, func(st AssetSidecarState) bool {
		return st.hasPersistedEvidence()
	})
}

func entriesHaveVolumeOwnershipEvidence(entries []storage.AssetSidecarStateEntry) (bool, error) {
	return entriesHaveEvidenceMatch(entries, func(st AssetSidecarState) bool {
		return st.hasPersistedEvidence() || st.hasEmbeddedBookTitleSort()
	})
}

func entriesHaveEvidenceMatch(entries []storage.AssetSidecarStateEntry, match func(AssetSidecarState) bool) (bool, error) {
	for _, e := range entries {
		if len(e.Record.State) == 0 {
			continue
		}
		st, err := decodeAssetSidecarState(e.Record.State)
		if err != nil {
			return false, err
		}
		if match(st) {
			return true, nil
		}
	}
	return false, nil
}

// volumeParticipatesInSidecarOwnership reports whether volumeID already has
// durable sidecar-managed ownership or any contributor with persisted sidecar
// or embedded book title_sort evidence.
func volumeParticipatesInSidecarOwnership(ctx context.Context, cw storage.CatalogueWriteRepository, volumeID string) (bool, error) {
	if own, err := cw.GetVolumeMetadataOwnershipForUpdate(ctx, volumeID); err == nil && own != nil {
		return true, nil
	} else if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return false, err
	}
	entries, err := cw.ListAssetSidecarStatesByVolume(ctx, volumeID)
	if err != nil {
		return false, err
	}
	return entriesHaveVolumeOwnershipEvidence(entries)
}

// seriesParticipatesInSidecarOwnership reports whether seriesID already has
// durable sidecar-managed ownership or any contributor with persisted sidecar evidence.
func seriesParticipatesInSidecarOwnership(ctx context.Context, cw storage.CatalogueWriteRepository, seriesID string) (bool, error) {
	if own, err := cw.GetSeriesMetadataOwnershipForUpdate(ctx, seriesID); err == nil && own != nil {
		return true, nil
	} else if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return false, err
	}
	entries, err := cw.ListAssetSidecarStatesByTargetSeries(ctx, seriesID)
	if err != nil {
		return false, err
	}
	return entriesHaveSidecarEvidence(entries)
}

func dirHasMylarState(ctx context.Context, cw storage.CatalogueWriteRepository, rootID string, parentDir []byte) (bool, error) {
	rows, err := cw.ListAssetSeriesContextByLibraryRootDir(ctx, rootID, parentDir)
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if len(row.SidecarState) == 0 {
			continue
		}
		if st, err := decodeAssetSidecarState(row.SidecarState); err == nil {
			if src, ok := st.Sources[string(SidecarKindMylar)]; ok && (src.LastGood != nil || src.Status == SidecarStatusPresent || src.Status == SidecarStatusIndeterminate) {
				return true, nil
			}
		}
	}
	return false, nil
}

func lockSeriesIDsCanonical(ctx context.Context, cw storage.CatalogueWriteRepository, seriesIDs []string, alreadyLocked map[string]*domain.Series) (map[string]*domain.Series, error) {
	locked := make(map[string]*domain.Series, len(seriesIDs)+len(alreadyLocked))
	for id, s := range alreadyLocked {
		if s != nil {
			locked[id] = s
		}
	}
	for _, sid := range uniqueSortedStrings(seriesIDs) {
		if _, ok := locked[sid]; ok {
			continue
		}
		s, err := cw.GetSeriesByIDForUpdate(ctx, sid)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		locked[sid] = s
	}
	return locked, nil
}

// listDirMylarPeerSeriesIDs inspects live assets in the immediate directory
// (rootID, parentDir) and returns primary series IDs that need Mylar
// re-evaluation when a sibling enters, changes, moves out, or goes missing.
// When includeAllCandidates is false, it returns series only when the directory
// contains Mylar state (avoiding unnecessary locks on unrelated directories).
// It never acquires ownership locks before the caller locks series rows.
func listDirMylarPeerSeriesIDs(ctx context.Context, cw storage.CatalogueWriteRepository, rootID string, parentDir []byte, includeAllCandidates bool) ([]string, error) {
	rows, err := cw.ListAssetSeriesContextByLibraryRootDir(ctx, rootID, parentDir)
	if err != nil {
		return nil, err
	}
	dirHasMylar := includeAllCandidates
	candidateSeries := make(map[string]struct{})
	for _, row := range rows {
		if row.PrimarySeriesID != nil && *row.PrimarySeriesID != "" {
			candidateSeries[*row.PrimarySeriesID] = struct{}{}
		}
		if !dirHasMylar && len(row.SidecarState) > 0 {
			if st, err := decodeAssetSidecarState(row.SidecarState); err == nil {
				if src, ok := st.Sources[string(SidecarKindMylar)]; ok && (src.LastGood != nil || src.Status == SidecarStatusPresent || src.Status == SidecarStatusIndeterminate) {
					dirHasMylar = true
				}
			}
		}
	}
	if len(candidateSeries) == 0 || !dirHasMylar {
		return nil, nil
	}
	return sortedMapKeys(candidateSeries), nil
}

func recordDirSeriesContext(row storage.AssetSeriesContext, dirKey string, titlesByDir, seriesIDsByDir map[string]map[string]struct{}) {
	if row.PrimarySeriesID != nil && *row.PrimarySeriesID != "" {
		if seriesIDsByDir[dirKey] == nil {
			seriesIDsByDir[dirKey] = make(map[string]struct{})
		}
		seriesIDsByDir[dirKey][*row.PrimarySeriesID] = struct{}{}
	}
	if len(row.SidecarState) > 0 {
		if st, err := decodeAssetSidecarState(row.SidecarState); err == nil {
			if t := resolver.NormalizeSeriesTitle(assetMetaSeriesTitleFromState(row.Format, st)); t != "" {
				if titlesByDir[dirKey] == nil {
					titlesByDir[dirKey] = make(map[string]struct{})
				}
				titlesByDir[dirKey][t] = struct{}{}
				return
			}
		}
	}
	// Embedded-only/pre-0012 peer: if it has no sidecar state yet, its resolved primary
	// series ID already participates in seriesIDsByDir (preventing a mixed-series folder
	// from looking single-series).
}

// syncVolumeCreditsWithOwnership updates volume credits using the winning source
// while preserving pre-existing unowned credits and all locked/manual rows.
func syncVolumeCreditsWithOwnership(
	ctx context.Context,
	tx storage.Tx,
	vol domain.Volume,
	cand *fieldCandidate,
	snap *SidecarSnapshot,
	own *TargetOwnershipState,
) (bool, bool, error) {
	volumeID := vol.ID
	peopleRepo := tx.People()
	creditRepo := tx.Credits()
	if peopleRepo == nil || creditRepo == nil {
		return false, false, errors.New("scanner: people and credit repositories are required")
	}

	existingCredits, err := creditRepo.ListCreditsByVolume(ctx, volumeID)
	if err != nil {
		return false, false, err
	}

	type creditKey struct {
		personID string
		role     domain.CreditRole
	}
	ownedSet := make(map[creditKey]struct{}, len(own.OwnedCredits))
	for _, ref := range own.OwnedCredits {
		ownedSet[creditKey{personID: ref.PersonID, role: ref.Role}] = struct{}{}
	}

	var desired []domain.Credit
	unownedSet := make(map[creditKey]struct{})
	seen := make(map[creditKey]struct{})
	nextPos := make(map[domain.CreditRole]int)
	addDesired := func(pid string, role domain.CreditRole) {
		ck := creditKey{personID: pid, role: role}
		if _, dup := seen[ck]; dup {
			return
		}
		seen[ck] = struct{}{}
		pos := nextPos[role]
		nextPos[role] = pos + 1
		volID := volumeID
		desired = append(desired, domain.Credit{
			PersonID: pid,
			VolumeID: &volID,
			Role:     role,
			Position: pos,
		})
	}

	// Preserve all existing unowned credits (manual/locked rows are also preserved by repository).
	for _, ec := range existingCredits {
		ck := creditKey{personID: ec.PersonID, role: ec.Role}
		if _, isOwned := ownedSet[ck]; !isOwned {
			unownedSet[ck] = struct{}{}
			addDesired(ec.PersonID, ec.Role)
		}
	}

	var newOwned []OwnedCreditRef
	if cand != nil && snap != nil && len(snap.Volume.Credits) > 0 {
		var err error
		newOwned, err = appendIncomingCredits(ctx, peopleRepo, snap.Volume.Credits, cand, unownedSet, addDesired)
		if err != nil {
			return false, false, err
		}
	}

	// Deduplicate newOwned deterministically.
	slices.SortFunc(newOwned, func(a, b OwnedCreditRef) int {
		if c := cmp.Compare(a.Role, b.Role); c != 0 {
			return c
		}
		return cmp.Compare(a.PersonID, b.PersonID)
	})
	newOwned = slices.CompactFunc(newOwned, func(a, b OwnedCreditRef) bool {
		return a.Role == b.Role && a.PersonID == b.PersonID
	})

	ownChanged := !slices.Equal(own.OwnedCredits, newOwned)

	// Skip SyncVolumeCredits if there are neither previous owned credits nor new ones.
	if len(ownedSet) == 0 && len(newOwned) == 0 {
		own.OwnedCredits = newOwned
		return false, ownChanged, nil
	}
	if err := creditRepo.SyncVolumeCredits(ctx, volumeID, desired); err != nil {
		return false, false, err
	}
	afterCredits, err := creditRepo.ListCreditsByVolume(ctx, volumeID)
	if err != nil {
		return false, false, err
	}
	newOwned = filterActuallyPersistedUnlockedCredits(newOwned, afterCredits, vol.LockedFields)
	ownChanged = !slices.Equal(own.OwnedCredits, newOwned)
	own.OwnedCredits = newOwned
	return !creditSetsEqual(existingCredits, afterCredits), ownChanged, nil
}

func filterActuallyPersistedUnlockedCredits(desired []OwnedCreditRef, actual []domain.Credit, parentLocks domain.FieldLocks) []OwnedCreditRef {
	type ck struct {
		personID string
		role     domain.CreditRole
	}
	unlockedActual := make(map[ck]struct{}, len(actual))
	for _, ec := range actual {
		if ec.LockedFields.HasAnyLock() ||
			parentLocks.IsLocked("*") ||
			parentLocks.IsLocked("credits") ||
			parentLocks.IsLocked("credits."+strings.ToLower(string(ec.Role))) {
			continue
		}
		unlockedActual[ck{personID: ec.PersonID, role: ec.Role}] = struct{}{}
	}
	var out []OwnedCreditRef
	for _, ref := range desired {
		if _, ok := unlockedActual[ck{personID: ref.PersonID, role: ref.Role}]; ok {
			out = append(out, ref)
		}
	}
	return out
}

func creditSetsEqual(a, b []domain.Credit) bool {
	if len(a) != len(b) {
		return false
	}
	key := func(c domain.Credit) string { return fmt.Sprintf("%s\x00%s\x00%d", c.Role, c.PersonID, c.Position) }
	as := make([]string, len(a))
	bs := make([]string, len(b))
	for i := range a {
		as[i] = key(a[i])
		bs[i] = key(b[i])
	}
	slices.Sort(as)
	slices.Sort(bs)
	return slices.Equal(as, bs)
}

func appendIncomingCredits[K comparable](
	ctx context.Context,
	peopleRepo storage.PersonRepository,
	credits []sidecar.Credit,
	cand *fieldCandidate,
	unownedSet map[K]struct{},
	addDesired func(string, domain.CreditRole),
) ([]OwnedCreditRef, error) {
	firstDisplayName := make(map[string]string, len(credits))
	type pendingCredit struct {
		role      domain.CreditRole
		importKey string
	}
	var pending []pendingCredit
	for _, c := range credits {
		if c.Role == "" {
			continue
		}
		name := strings.TrimSpace(c.Name)
		key := domain.NormalizeImportName(name)
		if key == "" {
			continue
		}
		if _, ok := firstDisplayName[key]; !ok {
			firstDisplayName[key] = name
		}
		pending = append(pending, pendingCredit{role: c.Role, importKey: key})
	}
	personIDs := make(map[string]string, len(firstDisplayName))
	for _, k := range sortedMapKeys(firstDisplayName) {
		person, pErr := peopleRepo.FindOrCreatePersonByName(ctx, firstDisplayName[k])
		if pErr != nil {
			return nil, pErr
		}
		personIDs[k] = person.ID
	}
	var newOwned []OwnedCreditRef
	for _, p := range pending {
		pid := personIDs[p.importKey]
		addDesired(pid, p.role)
		ck := any(struct {
			personID string
			role     domain.CreditRole
		}{personID: pid, role: p.role})
		if k, ok := ck.(K); !ok {
			newOwned = append(newOwned, OwnedCreditRef{PersonID: pid, Role: p.role, SourceID: cand.sourceID, SourceKind: cand.sourceKind})
		} else if _, hadUnowned := unownedSet[k]; !hadUnowned {
			newOwned = append(newOwned, OwnedCreditRef{PersonID: pid, Role: p.role, SourceID: cand.sourceID, SourceKind: cand.sourceKind})
		}
	}
	return newOwned, nil
}

// syncVolumeEntitiesWithOwnership updates volume entities using the winning source
// while preserving pre-existing unowned entity links and all locked rows.
func syncVolumeEntitiesWithOwnership(
	ctx context.Context,
	tx storage.Tx,
	volumeID string,
	cand *fieldCandidate,
	snap *SidecarSnapshot,
	own *TargetOwnershipState,
) (bool, bool, error) {
	entityRepo := tx.Entities()
	if entityRepo == nil {
		return false, false, errors.New("scanner: entity repository is required")
	}

	existingLinks, err := entityRepo.ListVolumeEntities(ctx, volumeID)
	if err != nil {
		return false, false, err
	}
	ownedSet := make(map[string]struct{}, len(own.OwnedEntities))
	for _, ref := range own.OwnedEntities {
		ownedSet[ref.EntityID] = struct{}{}
	}
	unownedSet := make(map[string]struct{}, len(existingLinks))
	seen := make(map[string]struct{}, len(existingLinks))
	var desired []domain.VolumeEntity
	for _, link := range existingLinks {
		if _, isOwned := ownedSet[link.EntityID]; !isOwned {
			unownedSet[link.EntityID] = struct{}{}
			if _, dup := seen[link.EntityID]; !dup {
				seen[link.EntityID] = struct{}{}
				desired = append(desired, domain.VolumeEntity{VolumeID: volumeID, EntityID: link.EntityID})
			}
		}
	}

	var newOwned []OwnedEntityRef
	if cand != nil && snap != nil && len(snap.Volume.Entities) > 0 {
		var eErr error
		newOwned, eErr = appendIncomingEntities(ctx, entityRepo, volumeID, snap.Volume.Entities, cand, unownedSet, seen, &desired)
		if eErr != nil {
			return false, false, eErr
		}
	}

	slices.SortFunc(newOwned, func(a, b OwnedEntityRef) int {
		return cmp.Compare(a.EntityID, b.EntityID)
	})
	newOwned = slices.CompactFunc(newOwned, func(a, b OwnedEntityRef) bool {
		return a.EntityID == b.EntityID
	})

	ownChanged := !slices.Equal(own.OwnedEntities, newOwned)

	if len(ownedSet) == 0 && len(newOwned) == 0 {
		own.OwnedEntities = newOwned
		return false, ownChanged, nil
	}
	if err := entityRepo.SyncVolumeEntities(ctx, volumeID, desired); err != nil {
		return false, false, err
	}
	afterLinks, err := entityRepo.ListVolumeEntities(ctx, volumeID)
	if err != nil {
		return false, false, err
	}
	newOwned = filterActuallyPersistedUnlockedEntities(newOwned, afterLinks)
	ownChanged = !slices.Equal(own.OwnedEntities, newOwned)
	own.OwnedEntities = newOwned
	return !entitySetsEqual(existingLinks, afterLinks), ownChanged, nil
}

func filterActuallyPersistedUnlockedEntities(desired []OwnedEntityRef, actual []domain.VolumeEntity) []OwnedEntityRef {
	unlocked := make(map[string]struct{}, len(actual))
	for _, link := range actual {
		if link.LockedFields.HasAnyLock() {
			continue
		}
		unlocked[link.EntityID] = struct{}{}
	}
	var out []OwnedEntityRef
	for _, ref := range desired {
		if _, ok := unlocked[ref.EntityID]; ok {
			out = append(out, ref)
		}
	}
	return out
}

func entitySetsEqual(a, b []domain.VolumeEntity) bool {
	if len(a) != len(b) {
		return false
	}
	as := make([]string, len(a))
	bs := make([]string, len(b))
	for i := range a {
		as[i] = a[i].EntityID
		bs[i] = b[i].EntityID
	}
	slices.Sort(as)
	slices.Sort(bs)
	return slices.Equal(as, bs)
}

func appendIncomingEntities(
	ctx context.Context,
	entityRepo storage.EntityRepository,
	volumeID string,
	entities []sidecar.Entity,
	cand *fieldCandidate,
	unownedSet map[string]struct{},
	seen map[string]struct{},
	desired *[]domain.VolumeEntity,
) ([]OwnedEntityRef, error) {
	type entityKey struct {
		kind      domain.EntityKind
		importKey string
	}
	firstDisplay := make(map[entityKey]string, len(entities))
	for _, e := range entities {
		if !e.Kind.IsValid() {
			continue
		}
		name := strings.TrimSpace(e.Name)
		if ik := domain.NormalizeImportName(name); ik != "" {
			ek := entityKey{kind: e.Kind, importKey: ik}
			if _, ok := firstDisplay[ek]; !ok {
				firstDisplay[ek] = name
			}
		}
	}
	sortedKeys := make([]entityKey, 0, len(firstDisplay))
	for k := range firstDisplay {
		sortedKeys = append(sortedKeys, k)
	}
	slices.SortFunc(sortedKeys, func(a, b entityKey) int {
		if c := cmp.Compare(a.kind, b.kind); c != 0 {
			return c
		}
		return cmp.Compare(a.importKey, b.importKey)
	})
	var newOwned []OwnedEntityRef
	for _, k := range sortedKeys {
		ent, eErr := entityRepo.FindOrCreateEntityByName(ctx, k.kind, firstDisplay[k])
		if eErr != nil {
			return nil, eErr
		}
		if _, dup := seen[ent.ID]; !dup {
			seen[ent.ID] = struct{}{}
			*desired = append(*desired, domain.VolumeEntity{VolumeID: volumeID, EntityID: ent.ID})
		}
		if _, isUnowned := unownedSet[ent.ID]; !isUnowned {
			newOwned = append(newOwned, OwnedEntityRef{EntityID: ent.ID, SourceID: cand.sourceID, SourceKind: cand.sourceKind})
		}
	}
	return newOwned, nil
}

func buildAssetSidecarStateFromInspected(inspected InspectedFile, prev AssetSidecarState) AssetSidecarState {
	st := prev
	st.Version = SidecarStateVersion
	st.HasEmbedded = true
	st.MediaSize = inspected.Size
	st.MediaMtime = optionalNormalizedMtimePtr(inspected.Mtime)
	st.MediaDigest = inspected.Digest
	st.Embedded = snapshotFromInspectedEmbedded(inspected)
	if inspected.Sidecars != nil {
		st = applyBundleToState(st, inspected.Sidecars)
	}
	return st
}

func isValidSeriesStatus(s domain.SeriesStatus) bool {
	switch s {
	case domain.SeriesStatusOngoing, domain.SeriesStatusEnded, domain.SeriesStatusHiatus, domain.SeriesStatusAbandoned:
		return true
	default:
		return false
	}
}

func decodeAssetContributors(entries []storage.AssetSidecarStateEntry) ([]assetContributor, error) {
	out := make([]assetContributor, 0, len(entries))
	for _, entry := range entries {
		st, err := decodeAssetSidecarState(entry.Record.State)
		if err != nil {
			return nil, err
		}
		out = append(out, assetContributor{
			asset: entry.Asset,
			state: st,
		})
	}
	return out, nil
}

func (s AssetSidecarState) hasPersistedEvidence() bool {
	return len(s.Sources) > 0 || len(s.Artwork) > 0
}

func hasEmbeddedBookTitleSort(inspected InspectedFile) bool {
	return inspected.OPFMetadata != nil && strings.TrimSpace(inspected.OPFMetadata.Volume.TitleSort) != ""
}

func (s AssetSidecarState) hasEmbeddedBookTitleSort() bool {
	return s.Embedded != nil && strings.TrimSpace(s.Embedded.Volume.TitleSort) != ""
}

func uniqueSortedStrings(items ...[]string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, list := range items {
		for _, item := range list {
			if strings.TrimSpace(item) == "" {
				continue
			}
			if _, dup := seen[item]; dup {
				continue
			}
			seen[item] = struct{}{}
			out = append(out, item)
		}
	}
	slices.Sort(out)
	return out
}

func reconcileAssetSidecarStateAndTargets(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	outbox *events.Outbox,
	libraryID string,
	asset domain.MediaAsset,
	vol *domain.Volume,
	primarySeries *domain.Series,
	primarySeriesCreated bool,
	volCreated bool,
	nextState AssetSidecarState,
	prevTargetSeriesIDs []string,
	emitMetadataEvents bool,
	now time.Time,
) error {
	var primarySeriesID, primarySeriesKey string
	if primarySeries != nil {
		primarySeriesID = primarySeries.ID
		if primarySeries.ResolverKey != nil {
			primarySeriesKey = *primarySeries.ResolverKey
		}
	}
	nextState.VolumeID = vol.ID
	nextState.PrimarySeriesID = primarySeriesID
	nextState.PrimarySeriesKey = primarySeriesKey
	if primarySeriesID != "" && (nextState.hasPersistedEvidence() || nextState.Embedded != nil) {
		nextState.TargetSeriesIDs = []string{primarySeriesID}
	} else {
		nextState.TargetSeriesIDs = nil
	}
	if err := persistAssetSidecarState(ctx, cw, asset.ID, nextState, now); err != nil {
		return err
	}
	if err := reconcileVolumeSidecarMetadata(ctx, tx, cw, outbox, libraryID, vol, primarySeries, volCreated, emitMetadataEvents || !volCreated, true, now); err != nil {
		return err
	}
	dirPeerSeriesIDs, err := listDirMylarPeerSeriesIDs(ctx, cw, asset.LibraryRootID, parentDirBytes(asset.RelPathBytes), false)
	if err != nil {
		return err
	}
	allSeriesIDs := uniqueSortedStrings(prevTargetSeriesIDs, nextState.TargetSeriesIDs, dirPeerSeriesIDs)
	alreadyLocked := map[string]*domain.Series{}
	if primarySeries != nil {
		alreadyLocked[primarySeries.ID] = primarySeries
	}
	lockedMap, err := lockSeriesIDsCanonical(ctx, cw, allSeriesIDs, alreadyLocked)
	if err != nil {
		return err
	}
	for _, seriesID := range allSeriesIDs {
		isNewPrimary := primarySeriesCreated && primarySeries != nil && seriesID == primarySeries.ID
		emitSeriesEv := emitMetadataEvents || !isNewPrimary
		if err := reconcileOneSeriesSidecarMetadata(ctx, tx, cw, outbox, libraryID, seriesID, lockedMap[seriesID], primarySeries, primarySeriesCreated, emitSeriesEv, now); err != nil {
			return err
		}
	}
	return nil
}

func reconcileDirMylarPeers(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	outbox *events.Outbox,
	libraryID string,
	rootID string,
	parentDir []byte,
	primarySeries *domain.Series,
	includeAllCandidates bool,
	now time.Time,
) error {
	peerSeriesIDs, err := listDirMylarPeerSeriesIDs(ctx, cw, rootID, parentDir, includeAllCandidates)
	if err != nil {
		return err
	}
	if len(peerSeriesIDs) == 0 {
		return nil
	}
	alreadyLocked := map[string]*domain.Series{}
	if primarySeries != nil {
		alreadyLocked[primarySeries.ID] = primarySeries
	}
	lockedMap, err := lockSeriesIDsCanonical(ctx, cw, peerSeriesIDs, alreadyLocked)
	if err != nil {
		return err
	}
	for _, seriesID := range peerSeriesIDs {
		if err := reconcileOneSeriesSidecarMetadata(ctx, tx, cw, outbox, libraryID, seriesID, lockedMap[seriesID], primarySeries, false, true, now); err != nil {
			return err
		}
	}
	return nil
}

func reconcileVolumeSidecarMetadata(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	outbox *events.Outbox,
	libraryID string,
	vol *domain.Volume,
	primarySeries *domain.Series,
	volCreated bool,
	emitMetadataEvents bool,
	syncMemberships bool,
	now time.Time,
) error {
	var primarySeriesID string
	if primarySeries != nil {
		primarySeriesID = primarySeries.ID
	}
	volEntries, err := cw.ListAssetSidecarStatesByVolume(ctx, vol.ID)
	if err != nil {
		return err
	}
	volContribs, err := decodeAssetContributors(volEntries)
	if err != nil {
		return err
	}
	volCands, volExtCands, credCand, credSnap, entCand, entSnap := collectVolumeFieldCandidates(volContribs)
	volOwn, err := loadTargetOwnershipForUpdate(ctx, cw, "volume", vol.ID)
	if err != nil {
		return err
	}
	volOwnChanged := volCreated && recordInitialVolumeOwnership(*vol, &volOwn, volCands, volExtCands)
	mergedVol, volChanged, ownMod, err := applyVolumeOwnershipReconcile(*vol, &volOwn, volCands, volExtCands, now)
	if err != nil {
		return err
	}
	volOwnChanged = volOwnChanged || ownMod
	if volChanged {
		if err := cw.UpdateVolume(ctx, &mergedVol); err != nil {
			return err
		}
		*vol = mergedVol
	}
	cRowsChanged, cOwnChanged, err := syncVolumeCreditsWithOwnership(ctx, tx, mergedVol, credCand, credSnap, &volOwn)
	if err != nil {
		return err
	}
	eRowsChanged, eOwnChanged, err := syncVolumeEntitiesWithOwnership(ctx, tx, vol.ID, entCand, entSnap, &volOwn)
	if err != nil {
		return err
	}
	var mRowsChanged, mOwnChanged bool
	if syncMemberships {
		mRowsChanged, mOwnChanged, err = reconcileVolumeOPFSecondaryMemberships(ctx, tx, cw, libraryID, mergedVol, primarySeries, volContribs, &volOwn, now)
		if err != nil {
			return err
		}
	}
	if volChanged || cRowsChanged || eRowsChanged || mRowsChanged {
		if err := appendVolumeMetadataChanged(ctx, tx, outbox, libraryID, mergedVol.ID, primarySeriesID, emitMetadataEvents); err != nil {
			return err
		}
	}
	if volOwnChanged || cOwnChanged || eOwnChanged || mOwnChanged {
		return persistVolumeOwnership(ctx, cw, vol.ID, volOwn, now)
	}
	return nil
}

func selectWinningVolumeOPFMeta(contributors []assetContributor) *sidecar.Metadata {
	var bestCand fieldCandidate
	var bestSnap *SidecarSnapshot
	hasBest := false
	for _, contrib := range contributors {
		if contrib.asset.MissingSince != nil {
			continue
		}
		forEachAssetSnapshot(contrib.asset, contrib.state, func(sourceKind, relPathHex string, snap *SidecarSnapshot) {
			if snap == nil || snap.Source != sidecar.SourceOPF {
				return
			}
			cand := fieldCandidate{
				sourceID:   makeSourceID(sourceKind, contrib.asset.LibraryRootID, relPathHex, contrib.asset.ID),
				sourceKind: sourceKind,
				rank:       sourceRankForVolume(contrib.asset.Format, sourceKind),
				rootID:     contrib.asset.LibraryRootID,
				relPath:    resolveSourceRelBytes(contrib.asset, sourceKind, relPathHex),
				assetID:    contrib.asset.ID,
			}
			if !hasBest || cand.isBetterThan(bestCand) {
				bestCand = cand
				bestSnap = snap
				hasBest = true
			}
		})
	}
	return bestSnap.toSidecarMetadata()
}

func reconcileVolumeOPFSecondaryMemberships(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	libraryID string,
	vol domain.Volume,
	primarySeries *domain.Series,
	contributors []assetContributor,
	own *TargetOwnershipState,
	now time.Time,
) (bool, bool, error) {
	if vol.LockedFields.IsLocked("*") || vol.LockedFields.IsLocked("memberships") {
		return false, false, nil
	}
	membershipRepo := tx.SeriesMemberships()
	if membershipRepo == nil {
		return false, false, nil
	}
	existingMemberships, err := membershipRepo.ListMembershipsByVolume(ctx, vol.ID)
	if err != nil {
		return false, false, err
	}
	var existingPrimary *domain.SeriesMembership
	for i := range existingMemberships {
		if existingMemberships[i].IsPrimary {
			m := existingMemberships[i]
			existingPrimary = &m
			break
		}
	}
	opfMeta := selectWinningVolumeOPFMeta(contributors)
	if opfMeta == nil && len(own.OwnedSecondarySeriesIDs) == 0 {
		return false, false, nil
	}

	desired, newOwnedIDs, err := buildOwnershipAwareSecondaryMemberships(
		ctx, cw, libraryID, vol.ID, existingPrimary, primarySeries, existingMemberships, own.OwnedSecondarySeriesIDs, opfMeta, now,
	)
	if err != nil {
		return false, false, err
	}
	if err := membershipRepo.SyncResolverMemberships(ctx, vol.ID, desired); err != nil {
		return false, false, err
	}
	after, err := membershipRepo.ListMembershipsByVolume(ctx, vol.ID)
	if err != nil {
		return false, false, err
	}
	actualOwned := filterActuallyPersistedUnlockedSecondaries(newOwnedIDs, after)
	ownChanged := !slices.Equal(own.OwnedSecondarySeriesIDs, actualOwned)
	own.OwnedSecondarySeriesIDs = actualOwned
	return !membershipSetsEqual(existingMemberships, after), ownChanged, nil
}

func buildOwnershipAwareSecondaryMemberships(
	ctx context.Context,
	cw storage.CatalogueWriteRepository,
	libraryID, volumeID string,
	existingPrimary *domain.SeriesMembership,
	primarySeries *domain.Series,
	existing []domain.SeriesMembership,
	prevOwnedIDs []string,
	opfMeta *sidecar.Metadata,
	now time.Time,
) ([]domain.SeriesMembership, []string, error) {
	ownedSet := make(map[string]struct{}, len(prevOwnedIDs))
	for _, id := range prevOwnedIDs {
		ownedSet[id] = struct{}{}
	}
	unownedSet := make(map[string]struct{})
	seen := make(map[string]struct{})
	var desired []domain.SeriesMembership
	if existingPrimary != nil {
		seen[existingPrimary.SeriesID] = struct{}{}
		desired = append(desired, domain.SeriesMembership{
			VolumeID:  volumeID,
			SeriesID:  existingPrimary.SeriesID,
			IsPrimary: true,
			Kind:      existingPrimary.Kind,
			Position:  normalizeZeroFloatPtr(existingPrimary.Position),
			Source:    domain.MembershipSourceResolver,
		})
	}
	// Preserve any pre-existing unowned secondary memberships (e.g. unrelated embedded/manual rows).
	// Manual and locked rows are already retained by SyncResolverMemberships and must not be
	// re-submitted in desired (which rejects manual sources and locked_fields).
	for _, m := range existing {
		if m.IsPrimary {
			continue
		}
		if _, isOwned := ownedSet[m.SeriesID]; !isOwned {
			unownedSet[m.SeriesID] = struct{}{}
			if _, dup := seen[m.SeriesID]; !dup {
				seen[m.SeriesID] = struct{}{}
				if m.Source != domain.MembershipSourceManual && !m.LockedFields.HasAnyLock() {
					desired = append(desired, m)
				}
			}
		}
	}
	if opfMeta == nil || existingPrimary == nil {
		return desired, nil, nil
	}
	var excludeKey string
	if primarySeries != nil && primarySeries.ResolverKey != nil {
		excludeKey = *primarySeries.ResolverKey
	}
	secondaries, err := resolveSecondaryMemberships(ctx, cw, libraryID, excludeKey, opfMeta, now)
	if err != nil {
		return nil, nil, err
	}
	var newOwned []string
	for _, m := range secondaries {
		if _, dup := seen[m.SeriesID]; dup {
			continue
		}
		seen[m.SeriesID] = struct{}{}
		m.VolumeID = volumeID
		desired = append(desired, m)
		if _, hadUnowned := unownedSet[m.SeriesID]; !hadUnowned {
			newOwned = append(newOwned, m.SeriesID)
		}
	}
	slices.Sort(newOwned)
	return desired, newOwned, nil
}

func filterActuallyPersistedUnlockedSecondaries(desiredIDs []string, actual []domain.SeriesMembership) []string {
	unlocked := make(map[string]struct{}, len(actual))
	for _, m := range actual {
		if m.IsPrimary || m.Source == domain.MembershipSourceManual || m.LockedFields.HasAnyLock() {
			continue
		}
		unlocked[m.SeriesID] = struct{}{}
	}
	var out []string
	for _, id := range desiredIDs {
		if _, ok := unlocked[id]; ok {
			out = append(out, id)
		}
	}
	return out
}

func membershipSetsEqual(a, b []domain.SeriesMembership) bool {
	if len(a) != len(b) {
		return false
	}
	key := func(m domain.SeriesMembership) string {
		pos := "<nil>"
		if m.Position != nil {
			pos = fmt.Sprintf("%.10g", *m.Position)
		}
		return fmt.Sprintf("%s\x00%v\x00%s\x00%s", m.SeriesID, m.IsPrimary, m.Kind, pos)
	}
	as := make([]string, len(a))
	bs := make([]string, len(b))
	for i := range a {
		as[i] = key(a[i])
		bs[i] = key(b[i])
	}
	slices.Sort(as)
	slices.Sort(bs)
	return slices.Equal(as, bs)
}

func appendVolumeMetadataChanged(ctx context.Context, tx storage.Tx, outbox *events.Outbox, libraryID, volumeID, primarySeriesID string, emit bool) error {
	if !emit || outbox == nil || tx.Events() == nil {
		return nil
	}
	var sidPtr *string
	if primarySeriesID != "" {
		s := primarySeriesID
		sidPtr = &s
	}
	_, err := outbox.AppendPayload(ctx, tx.Events(), domain.EventVolumeMetadataChanged, domain.EventVersion1, domain.AggregateTypeVolume, volumeID, domain.VolumeEventPayloadV1{
		VolumeID: volumeID, LibraryID: libraryID, SeriesID: sidPtr,
	})
	return err
}

func reconcileOneSeriesSidecarMetadata(
	ctx context.Context,
	tx storage.Tx,
	cw storage.CatalogueWriteRepository,
	outbox *events.Outbox,
	libraryID string,
	seriesID string,
	lockedSeries *domain.Series,
	primarySeries *domain.Series,
	primarySeriesCreated bool,
	emitMetadataEvents bool,
	now time.Time,
) error {
	if lockedSeries == nil || lockedSeries.ID != seriesID {
		var err error
		lockedSeries, err = cw.GetSeriesByIDForUpdate(ctx, seriesID)
		if errors.Is(err, storage.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	serEntries, err := cw.ListAssetSidecarStatesByTargetSeries(ctx, seriesID)
	if err != nil {
		return err
	}
	serContribs, err := decodeAssetContributors(serEntries)
	if err != nil {
		return err
	}
	dirConflicts, err := buildDirectoryConflictMapForSeries(ctx, cw, serContribs)
	if err != nil {
		return err
	}
	serCands, serExtCands := collectSeriesFieldCandidates(*lockedSeries, serContribs, dirConflicts)
	serOwn, err := loadTargetOwnershipForUpdate(ctx, cw, "series", seriesID)
	if err != nil {
		return err
	}
	serOwnChanged := primarySeriesCreated && primarySeries != nil && seriesID == primarySeries.ID && recordInitialSeriesOwnership(*lockedSeries, &serOwn, serCands, serExtCands)
	mergedSer, serChanged, serOwnMod := applySeriesOwnershipReconcile(*lockedSeries, &serOwn, serCands, serExtCands, now)
	serOwnChanged = serOwnChanged || serOwnMod
	if serChanged {
		if err := cw.UpdateSeriesMetadata(ctx, &mergedSer); err != nil {
			return err
		}
		if primarySeries != nil && primarySeries.ID == seriesID {
			*primarySeries = mergedSer
		}
		if emitMetadataEvents && outbox != nil && tx.Events() != nil {
			if _, err := outbox.AppendPayload(ctx, tx.Events(), domain.EventSeriesMetadataChanged, domain.EventVersion1, domain.AggregateTypeSeries, mergedSer.ID, domain.SeriesEventPayloadV1{
				SeriesID: mergedSer.ID, LibraryID: libraryID,
			}); err != nil {
				return err
			}
		}
	}
	if serOwnChanged {
		return persistSeriesOwnership(ctx, cw, seriesID, serOwn, now)
	}
	return nil
}

// loadPrevAssetSidecarState returns the decoded previous AssetSidecarState for assetID,
// or an empty initialized state if none exists.
func loadPrevAssetSidecarState(ctx context.Context, cw storage.CatalogueWriteRepository, assetID string) (AssetSidecarState, []string, error) {
	rec, err := cw.GetAssetSidecarState(ctx, assetID)
	if errors.Is(err, storage.ErrNotFound) {
		return newAssetSidecarState(), nil, nil
	}
	if err != nil {
		return AssetSidecarState{}, nil, err
	}
	st, err := decodeAssetSidecarState(rec.State)
	if err != nil {
		return AssetSidecarState{}, nil, err
	}
	prevTargets := uniqueSortedStrings(rec.TargetSeriesIDs, st.TargetSeriesIDs)
	return st, prevTargets, nil
}
