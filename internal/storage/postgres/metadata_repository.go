package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
)

var _ storage.MetadataRepository = (*MetadataRepository)(nil)

const (
	// selectSeriesMetadataColumns includes s.resolver_key so subsequent
	// UpdateSeriesMetadata calls never overwrite resolver_key with NULL.
	selectSeriesMetadataColumns = `
		SELECT s.id, s.library_id, s.resolver_key, s.title, s.title_sort, s.reading_kana, s.language, s.original_title,
		       s.romaji_title, s.franchise, s.edition_name, s.publisher, s.imprint,
		       s.status, s.summary, s.age_rating, s.genres, s.tags, s.cover_policy,
		       s.cover_volume_id, s.cover_image_digest, s.locked_fields, s.external_ids,
		       s.total_volumes, s.release_year, s.created_at, s.updated_at
		FROM series s`

	selectSeriesCreditsWithPerson = `
		SELECT c.id, c.person_id, p.name, c.series_id, c.volume_id, c.role, c.position, c.locked_fields
		FROM credits c
		JOIN series s ON s.id = c.series_id
		JOIN people p ON p.id = c.person_id`

	selectVolumeCreditsWithPerson = `
		SELECT c.id, c.person_id, p.name, c.series_id, c.volume_id, c.role, c.position, c.locked_fields
		FROM credits c
		JOIN volumes v ON v.id = c.volume_id
		JOIN people p ON p.id = c.person_id`

	selectVisibleVolumeMemberships = `
		SELECT sm.volume_id, sm.series_id, sm.is_primary, sm.kind, sm.position, sm.source, sm.locked_fields
		FROM series_memberships sm
		JOIN volumes v ON v.id = sm.volume_id
		JOIN series s_m ON s_m.id = sm.series_id`

	selectMembershipStateDigestSQL = `md5(COALESCE((
		SELECT string_agg(
			sm_a.series_id || '|' || sm_a.is_primary::text || '|' || sm_a.kind || '|' ||
			COALESCE(sm_a.position::text, 'null') || '|' || sm_a.source || '|' || sm_a.locked_fields::text,
			E'\n' ORDER BY sm_a.is_primary DESC, sm_a.series_id ASC
		)
		FROM series_memberships sm_a
		WHERE sm_a.volume_id = v.id
	), ''))`
)

// MetadataRepository implements storage.MetadataRepository backed by PostgreSQL,
// enforcing LabelPredicate visibility on every read, lock, and target verification path (ADR-0006 §5).
type MetadataRepository struct {
	guard guardedCatalogueDB
}

// NewMetadataRepository creates a new MetadataRepository using the provided database handle.
func NewMetadataRepository(db DBTX) *MetadataRepository {
	return &MetadataRepository{guard: guardedCatalogueDB{db: db}}
}

func (r *MetadataRepository) loadPredicate(ctx context.Context, scope storage.CatalogueReadScope) (*LabelPredicate, error) {
	if r == nil {
		return nil, errors.New("metadata repository is not initialized")
	}
	return r.guard.loadPredicate(ctx, scope)
}

func (r *MetadataRepository) isTx() bool {
	if r == nil {
		return false
	}
	_, ok := r.guard.db.(pgx.Tx)
	return ok
}

// GetSeriesMetadata retrieves a visible series and its ordered credits with person display names.
func (r *MetadataRepository) GetSeriesMetadata(ctx context.Context, scope storage.CatalogueReadScope, seriesID string) (*storage.SeriesMetadataRecord, error) {
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	return r.getSeriesMetadataWithPredicate(ctx, pred, seriesID)
}

// GetSeriesMetadataForUpdate locks a visible series row FOR UPDATE within an active transaction,
// reloads the caller's label predicate against the fresh snapshot, and returns the series metadata record.
func (r *MetadataRepository) GetSeriesMetadataForUpdate(ctx context.Context, scope storage.CatalogueReadScope, seriesID string) (*storage.SeriesMetadataRecord, error) {
	if !r.isTx() {
		return nil, storage.ErrTransactionRequired
	}
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	if _, err := queryOne(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: "SELECT s.id FROM series s",
		whereParts: []string{"s.id = $1"},
		args:       []any{seriesID},
		predicates: []predicateClause{{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment}},
		orderBy:    " FOR UPDATE OF s",
	}, scanIDRow); err != nil {
		return nil, err
	}
	freshPred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	return r.getSeriesMetadataWithPredicate(ctx, freshPred, seriesID)
}

func (r *MetadataRepository) getSeriesMetadataWithPredicate(ctx context.Context, pred *LabelPredicate, seriesID string) (*storage.SeriesMetadataRecord, error) {
	ser, err := queryOne(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectSeriesMetadataColumns,
		whereParts: []string{"s.id = $1"},
		args:       []any{seriesID},
		predicates: []predicateClause{{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment}},
	}, scanSeriesMetadataRow)
	if err != nil {
		return nil, err
	}
	credits, err := queryList(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectSeriesCreditsWithPerson,
		whereParts: []string{"c.series_id = $1"},
		args:       []any{seriesID},
		predicates: []predicateClause{{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment}},
		orderBy:    " ORDER BY c.role ASC, c.position ASC, c.person_id ASC, c.id ASC",
	}, scanCreditWithPersonRow)
	if err != nil {
		return nil, err
	}
	return &storage.SeriesMetadataRecord{
		Series:  *ser,
		Credits: credits,
	}, nil
}

// GetVolumeMetadata retrieves a visible volume (including variant visibility), its credits,
// visible series memberships, hidden-membership flag, and opaque membership state digest.
func (r *MetadataRepository) GetVolumeMetadata(ctx context.Context, scope storage.CatalogueReadScope, volumeID string) (*storage.VolumeMetadataRecord, error) {
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	return r.getVolumeMetadataWithPredicate(ctx, pred, volumeID)
}

// GetVolumeMetadataForUpdate locks a visible volume row FOR UPDATE within an active transaction,
// reloads the caller's label predicate against the fresh snapshot, and re-verifies volume and
// variant visibility before returning the metadata record.
func (r *MetadataRepository) GetVolumeMetadataForUpdate(ctx context.Context, scope storage.CatalogueReadScope, volumeID string) (*storage.VolumeMetadataRecord, error) {
	if !r.isTx() {
		return nil, storage.ErrTransactionRequired
	}
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	whereParts, args, err := appendVolumeVariantVisibilityClause(pred, []string{"v.id = $1"}, []any{volumeID})
	if err != nil {
		return nil, err
	}
	if _, err := queryOne(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: "SELECT v.id FROM volumes v",
		whereParts: whereParts,
		args:       args,
		predicates: []predicateClause{{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment}},
		orderBy:    " FOR UPDATE OF v",
	}, scanIDRow); err != nil {
		return nil, err
	}
	freshPred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	return r.getVolumeMetadataWithPredicate(ctx, freshPred, volumeID)
}

func (r *MetadataRepository) getVolumeMetadataWithPredicate(ctx context.Context, pred *LabelPredicate, volumeID string) (*storage.VolumeMetadataRecord, error) {
	whereParts, args, err := appendVolumeVariantVisibilityClause(pred, []string{"v.id = $1"}, []any{volumeID})
	if err != nil {
		return nil, err
	}
	vol, err := queryOne(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectVolumeColumns,
		whereParts: whereParts,
		args:       args,
		predicates: []predicateClause{{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment}},
	}, scanVolumeRow)
	if err != nil {
		return nil, err
	}
	credits, err := queryList(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectVolumeCreditsWithPerson,
		whereParts: []string{"c.volume_id = $1"},
		args:       []any{volumeID},
		predicates: []predicateClause{{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment}},
		orderBy:    " ORDER BY c.role ASC, c.position ASC, c.person_id ASC, c.id ASC",
	}, scanCreditWithPersonRow)
	if err != nil {
		return nil, err
	}
	memberships, err := queryList(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectVisibleVolumeMemberships,
		whereParts: []string{"sm.volume_id = $1"},
		args:       []any{volumeID},
		predicates: []predicateClause{
			{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment},
			{alias: "s_m", fragmentFn: (*LabelPredicate).SeriesFragment},
		},
		orderBy: " ORDER BY sm.is_primary DESC, sm.series_id ASC",
	}, scanSeriesMembershipMetaRow)
	if err != nil {
		return nil, err
	}
	state, err := r.loadVolumeMembershipState(ctx, pred, volumeID)
	if err != nil {
		return nil, err
	}
	return &storage.VolumeMetadataRecord{
		Volume:                *vol,
		Credits:               credits,
		Memberships:           memberships,
		HasHiddenMemberships:  state.hasHidden,
		MembershipStateDigest: state.digest,
	}, nil
}

type volumeMembershipState struct {
	hasHidden bool
	digest    string
}

func (r *MetadataRepository) loadVolumeMembershipState(ctx context.Context, pred *LabelPredicate, volumeID string) (volumeMembershipState, error) {
	serFrag, err := pred.SeriesFragment("s_h", 2)
	if err != nil {
		return volumeMembershipState{}, fmt.Errorf("building series predicate for hidden membership check: %w", err)
	}
	args := append([]any{volumeID}, serFrag.Args...)
	selectSQL := fmt.Sprintf(`SELECT
		EXISTS (
			SELECT 1
			FROM series_memberships sm_h
			JOIN series s_h ON s_h.id = sm_h.series_id
			WHERE sm_h.volume_id = v.id
			  AND NOT (%s)
		) AS has_hidden,
		%s AS membership_digest
	FROM volumes v`, serFrag.SQL, selectMembershipStateDigestSQL)

	state, err := queryOne(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectSQL,
		whereParts: []string{"v.id = $1"},
		args:       args,
		predicates: []predicateClause{{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment}},
	}, func(row pgx.Row) (*volumeMembershipState, error) {
		var st volumeMembershipState
		if err := row.Scan(&st.hasHidden, &st.digest); err != nil {
			return nil, mapPgError(err)
		}
		return &st, nil
	})
	if err != nil {
		return volumeMembershipState{}, err
	}
	return *state, nil
}

// VerifyVisibleSeries returns library and cover-volume metadata for the subset of seriesIDs
// currently visible under scope. Inside a transaction, matched rows are locked FOR SHARE in
// canonical ID order and re-verified against a freshly loaded predicate.
func (r *MetadataRepository) VerifyVisibleSeries(ctx context.Context, scope storage.CatalogueReadScope, seriesIDs []string) (map[string]storage.VisibleSeriesInfo, error) {
	ids := dedupeSortedNonEmpty(seriesIDs)
	out := make(map[string]storage.VisibleSeriesInfo, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	if r.isTx() {
		if _, err := queryList(ctx, &r.guard, pred, guardedQuerySpec{
			selectFrom: "SELECT s.id FROM series s",
			whereParts: []string{"s.id = ANY($1::text[])"},
			args:       []any{ids},
			predicates: []predicateClause{{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment}},
			orderBy:    " ORDER BY s.id ASC FOR SHARE OF s",
		}, scanIDRow); err != nil {
			return nil, err
		}
		pred, err = r.loadPredicate(ctx, scope)
		if err != nil {
			return nil, err
		}
	}
	rows, err := queryList(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: "SELECT s.id, s.library_id, s.cover_volume_id FROM series s",
		whereParts: []string{"s.id = ANY($1::text[])"},
		args:       []any{ids},
		predicates: []predicateClause{{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment}},
		orderBy:    " ORDER BY s.id ASC",
	}, scanVisibleSeriesRow)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		out[row.id] = row.info
	}
	return out, nil
}

// appendVolumeVariantVisibilityClause hides volumes whose manifestations are all restricted
// or trashed: if available assets exist, at least one available asset must be visible;
// otherwise if missing/retired assets exist, at least one must be visible; truly missing
// volumes with zero asset rows remain visible subject to VolumeFragment.
func appendVolumeVariantVisibilityClause(pred *LabelPredicate, whereParts []string, args []any) ([]string, []any, error) {
	availFrag, err := pred.AssetFragment("a_vis", len(args)+1)
	if err != nil {
		return nil, nil, fmt.Errorf("building available asset visibility predicate: %w", err)
	}
	nextArgs := append(slices.Clone(args), availFrag.Args...)

	missFrag, err := pred.AssetFragment("a_mvis", len(nextArgs)+1)
	if err != nil {
		return nil, nil, fmt.Errorf("building missing asset visibility predicate: %w", err)
	}
	nextArgs = append(nextArgs, missFrag.Args...)

	clause := fmt.Sprintf(`(
		EXISTS (
			SELECT 1 FROM media_assets a_vis
			WHERE a_vis.volume_id = v.id
			  AND a_vis.missing_since IS NULL AND a_vis.retired_at IS NULL
			  AND (%s)
		)
		OR (
			NOT EXISTS (
				SELECT 1 FROM media_assets a_avail
				WHERE a_avail.volume_id = v.id
				  AND a_avail.missing_since IS NULL AND a_avail.retired_at IS NULL
			)
			AND (
				NOT EXISTS (SELECT 1 FROM media_assets a_any WHERE a_any.volume_id = v.id)
				OR EXISTS (SELECT 1 FROM media_assets a_mvis WHERE a_mvis.volume_id = v.id AND (%s))
			)
		)
	)`, availFrag.SQL, missFrag.SQL)

	return append(slices.Clone(whereParts), clause), nextArgs, nil
}

func dedupeSortedNonEmpty(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	slices.Sort(out)
	return out
}

func scanIDRow(row pgx.Row) (*string, error) {
	var id string
	if err := row.Scan(&id); err != nil {
		return nil, mapPgError(err)
	}
	return &id, nil
}

type visibleSeriesRow struct {
	id   string
	info storage.VisibleSeriesInfo
}

func scanVisibleSeriesRow(row pgx.Row) (*visibleSeriesRow, error) {
	var r visibleSeriesRow
	if err := row.Scan(&r.id, &r.info.LibraryID, &r.info.CoverVolumeID); err != nil {
		return nil, mapPgError(err)
	}
	return &r, nil
}

func scanSeriesMetadataRow(row pgx.Row) (*domain.Series, error) {
	var (
		s             domain.Series
		status        string
		coverPolicy   *string
		lockedBytes   []byte
		externalBytes []byte
		totalVolumes  pgtype.Int4
		releaseYear   pgtype.Int4
	)
	err := row.Scan(
		&s.ID,
		&s.LibraryID,
		&s.ResolverKey,
		&s.Title,
		&s.TitleSort,
		&s.ReadingKana,
		&s.Language,
		&s.OriginalTitle,
		&s.RomajiTitle,
		&s.Franchise,
		&s.EditionName,
		&s.Publisher,
		&s.Imprint,
		&status,
		&s.Summary,
		&s.AgeRating,
		&s.Genres,
		&s.Tags,
		&coverPolicy,
		&s.CoverVolumeID,
		&s.CoverImageDigest,
		&lockedBytes,
		&externalBytes,
		&totalVolumes,
		&releaseYear,
		&s.CreatedAt,
		&s.UpdatedAt,
	)
	if err != nil {
		return nil, mapPgError(err)
	}
	if err := buildDomainSeriesFromScanned(&s, status, coverPolicy, lockedBytes, externalBytes, totalVolumes, releaseYear); err != nil {
		return nil, err
	}
	s.CreatedAt = s.CreatedAt.UTC()
	s.UpdatedAt = s.UpdatedAt.UTC()
	return &s, nil
}

func scanCreditWithPersonRow(row pgx.Row) (*storage.CreditWithPerson, error) {
	var (
		c           domain.Credit
		personName  string
		role        string
		pos         int32
		lockedBytes []byte
	)
	if err := row.Scan(&c.ID, &c.PersonID, &personName, &c.SeriesID, &c.VolumeID, &role, &pos, &lockedBytes); err != nil {
		return nil, mapPgError(err)
	}
	locked, err := decodeFieldLocks(lockedBytes)
	if err != nil {
		return nil, fmt.Errorf("decoding credit locked_fields: %w", err)
	}
	c.Role = domain.CreditRole(role)
	c.Position = int(pos)
	c.LockedFields = locked
	return &storage.CreditWithPerson{
		Credit:     c,
		PersonName: personName,
	}, nil
}

func scanSeriesMembershipMetaRow(row pgx.Row) (*domain.SeriesMembership, error) {
	var (
		m           domain.SeriesMembership
		kind        string
		pos         pgtype.Float8
		source      string
		lockedBytes []byte
	)
	if err := row.Scan(&m.VolumeID, &m.SeriesID, &m.IsPrimary, &kind, &pos, &source, &lockedBytes); err != nil {
		return nil, mapPgError(err)
	}
	locked, err := decodeFieldLocks(lockedBytes)
	if err != nil {
		return nil, fmt.Errorf("decoding series_membership locked_fields: %w", err)
	}
	m.Kind = domain.MembershipKind(kind)
	m.Source = domain.MembershipSource(source)
	m.LockedFields = locked
	if pos.Valid {
		p := pos.Float64
		m.Position = &p
	}
	return &m, nil
}
