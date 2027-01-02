package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/query"
	"github.com/inexcession/tobiten/internal/storage"
)

var _ storage.CatalogueRepository = (*CatalogueRepository)(nil)

const (
	selectSeriesColumns = `
		SELECT s.id, s.library_id, s.title, s.title_sort, s.reading_kana, s.language, s.original_title,
		       s.romaji_title, s.franchise, s.edition_name, s.publisher, s.imprint,
		       s.status, s.summary, s.age_rating, s.genres, s.tags, s.cover_policy,
		       s.cover_volume_id, s.cover_image_digest, s.locked_fields, s.external_ids,
		       s.total_volumes, s.release_year, s.created_at, s.updated_at
		FROM series s`

	selectSeriesPagedColumns = `
		SELECT s.id, s.library_id, s.title, s.title_sort, s.reading_kana, s.language, s.original_title,
		       s.romaji_title, s.franchise, s.edition_name, s.publisher, s.imprint,
		       s.status, s.summary, s.age_rating, s.genres, s.tags, s.cover_policy,
		       s.cover_volume_id, s.cover_image_digest, s.locked_fields, s.external_ids,
		       s.total_volumes, s.release_year, s.created_at, s.updated_at,
		       s.title_sort_key
		FROM series s`

	selectSeriesUnionColumns = `
		SELECT s.id, s.library_id, s.title, s.title_sort, s.reading_kana, s.language, s.original_title,
		       s.romaji_title, s.franchise, s.edition_name, s.publisher, s.imprint,
		       s.status, s.summary, s.age_rating, s.genres, s.tags, s.cover_policy,
		       s.cover_volume_id, s.cover_image_digest, s.locked_fields, s.external_ids,
		       s.total_volumes, s.release_year, s.created_at, s.updated_at,
		       FALSE AS is_oneshot,
		       NULL::bigint AS oneshot_read_count,
		       NULL::bigint AS oneshot_in_progress_count,
		       s.title_sort_key
		FROM series s`

	selectVolumeColumns = `
		SELECT v.id, v.library_id, v.kind, v.number, v.chapter_start, v.chapter_end,
		       v.chapter_range_source, v.title, v.title_sort, v.summary, v.release_date, v.page_count,
		       v.preferred_asset_id, v.external_ids, v.locked_fields, v.created_at, v.updated_at
		FROM volumes v`

	authorizedPrimaryPosSQL = `CASE WHEN s_f.id IS NOT NULL THEN sm_f.position END`

	// unknownRangeBandCapacitySQL mirrors domain.UnknownRangeBandCapacity exactly,
	// including the float64 milli-unit decrement when floor(x*1000)/1000 >= x
	// (e.g. math.Nextafter(0.117, 0) yields 115 in both Go and SQL).
	unknownRangeBandCapacitySQL = `CASE
		WHEN agg.min_ch_pos IS NULL OR agg.min_ch_pos >= 1.0::double precision THEN 999
		WHEN agg.min_ch_pos <= 0.001::double precision THEN 0
		WHEN (round((agg.min_ch_pos * 1000.0::double precision)::numeric) / 1000.0::numeric)::double precision = agg.min_ch_pos
			THEN GREATEST(0, LEAST(999, round((agg.min_ch_pos * 1000.0::double precision)::numeric)::int - 1))
		WHEN floor(agg.min_ch_pos * 1000.0::double precision) / 1000.0::double precision >= agg.min_ch_pos
			THEN GREATEST(0, LEAST(999, floor(agg.min_ch_pos * 1000.0::double precision)::int - 2))
		ELSE GREATEST(0, LEAST(999, floor(agg.min_ch_pos * 1000.0::double precision)::int - 1))
	END`

	derivedNumberSortSQL = `CASE
		WHEN NOT COALESCE(sn_f.is_mixed, FALSE) OR v.kind = 'CHAPTER' THEN COALESCE(` + authorizedPrimaryPosSQL + `, v.number, 0)
		WHEN v.chapter_start IS NOT NULL AND v.chapter_end IS NOT NULL AND v.chapter_range_source IS NOT NULL THEN v.chapter_end
		WHEN sn_f.min_ch_pos <= 0.001::double precision THEN
			sn_f.min_ch_pos - 1.0::double precision / (CASE WHEN COALESCE(` + authorizedPrimaryPosSQL + `, v.number, 0) >= 0 THEN COALESCE(` + authorizedPrimaryPosSQL + `, v.number, 0) + 1.0::double precision ELSE 1.0::double precision / (1.0::double precision - COALESCE(` + authorizedPrimaryPosSQL + `, v.number, 0)) END)
		WHEN sn_f.unknown_count > sn_f.band_capacity THEN
			LEAST(1.0::double precision, sn_f.min_ch_pos) * (COALESCE(sn_rk.rk, 1)::double precision / (sn_f.unknown_count::double precision + 1.0::double precision))
		ELSE
			COALESCE(sn_rk.rk, 1)::double precision / 1000.0::double precision
	END`

	selectVolumePagedColumnsWithSeries = `
		SELECT v.id, v.library_id, v.kind, v.number, v.chapter_start, v.chapter_end,
		       v.chapter_range_source, v.title, v.title_sort, v.summary, v.release_date, v.page_count,
		       v.preferred_asset_id, v.external_ids, v.locked_fields, v.created_at, v.updated_at,
		       ` + authorizedPrimaryPosSQL + ` AS membership_position,
		       ` + derivedNumberSortSQL + ` AS derived_number_sort,
		       v.title_key
		FROM volumes v`

	selectVolumePagedColumnsNoSeries = `
		SELECT v.id, v.library_id, v.kind, v.number, v.chapter_start, v.chapter_end,
		       v.chapter_range_source, v.title, v.title_sort, v.summary, v.release_date, v.page_count,
		       v.preferred_asset_id, v.external_ids, v.locked_fields, v.created_at, v.updated_at,
		       NULL::double precision AS membership_position,
		       NULL::double precision AS derived_number_sort,
		       v.title_key
		FROM volumes v`

	selectAssetColumns = `
		SELECT a.id, a.volume_id, a.library_root_id, a.rel_path_bytes, a.rel_path_display,
		       a.rel_path_match, a.file_size, a.file_mtime, a.format, a.page_count,
		       a.cover_page_index, a.suppressed_pages, a.diagnostics, a.missing_since,
		       a.retired_at, a.created_at, a.updated_at
		FROM media_assets a`

	selectReadingProgressColumns = `
		SELECT rp.user_id, rp.volume_id, rp.locator, rp.total_progression,
		       rp.device, rp.source, rp.completed, rp.updated_at
		FROM reading_progress rp`

	selectSeriesMembershipColumns = `
		SELECT sm.volume_id, sm.series_id, sm.is_primary, sm.kind, sm.position,
		       sm.source, sm.locked_fields
		FROM series_memberships sm
		JOIN series s_m ON s_m.id = sm.series_id`

	selectFolderBrowseEntries = `
		SELECT
			entry.is_folder AS is_folder,
			entry.child_name_bytes AS child_name_bytes,
			entry.entry_rel_path_bytes AS entry_rel_path_bytes,
			entry.asset_id AS asset_id,
			MAX(CASE WHEN NOT entry.is_folder THEN a.volume_id END) AS volume_id,
			MAX(CASE WHEN NOT entry.is_folder THEN a.library_root_id END) AS library_root_id,
			MAX(CASE WHEN NOT entry.is_folder THEN a.file_size END) AS file_size,
			MAX(CASE WHEN NOT entry.is_folder THEN a.format END) AS format,
			MAX(CASE WHEN NOT entry.is_folder THEN a.page_count END) AS page_count
		FROM media_assets a
		JOIN library_roots r ON r.id = a.library_root_id
		CROSS JOIN LATERAL (
			SELECT
				(p.slash_pos > 0) AS is_folder,
				CASE
					WHEN p.slash_pos > 0 THEN substring(a.rel_path_bytes FROM $2::int FOR p.slash_pos - 1)
					ELSE substring(a.rel_path_bytes FROM $2::int)
				END AS child_name_bytes,
				CASE
					WHEN p.slash_pos > 0 THEN substring(a.rel_path_bytes FROM 1 FOR $3::int + p.slash_pos - 1)
					ELSE a.rel_path_bytes
				END AS entry_rel_path_bytes,
				CASE
					WHEN p.slash_pos = 0 THEN a.id
					ELSE NULL::text
				END AS asset_id
			FROM (SELECT position('/'::bytea IN substring(a.rel_path_bytes FROM $2::int)) AS slash_pos) p
		) entry`
)

var seriesPagedColumns = []string{
	"id",
	"library_id",
	"title",
	"title_sort",
	"reading_kana",
	"language",
	"original_title",
	"romaji_title",
	"franchise",
	"edition_name",
	"publisher",
	"imprint",
	"status",
	"summary",
	"age_rating",
	"genres",
	"tags",
	"cover_policy",
	"cover_volume_id",
	"cover_image_digest",
	"locked_fields",
	"external_ids",
	"total_volumes",
	"release_year",
	"created_at",
	"updated_at",
}

var seriesUnionPagedColumns = append(slices.Clone(seriesPagedColumns),
	"is_oneshot",
	"oneshot_read_count",
	"oneshot_in_progress_count",
)

var volumePagedColumns = []string{
	"id",
	"library_id",
	"kind",
	"number",
	"chapter_start",
	"chapter_end",
	"chapter_range_source",
	"title",
	"title_sort",
	"summary",
	"release_date",
	"page_count",
	"preferred_asset_id",
	"external_ids",
	"locked_fields",
	"created_at",
	"updated_at",
	"membership_position",
	"derived_number_sort",
}

var folderBrowseColumns = []string{
	"is_folder",
	"child_name_bytes",
	"entry_rel_path_bytes",
	"asset_id",
	"volume_id",
	"library_root_id",
	"file_size",
	"format",
	"page_count",
}

// predicateClause binds a table alias in the query to a LabelPredicate SQL fragment generator.
type predicateClause struct {
	alias      string
	fragmentFn func(*LabelPredicate, string, int) (SQLFragment, error)
}

// guardedPagedTotalSpec wraps a guarded grouped/filtered entry query into a single
// snapshot statement that returns total_count alongside the ordered, paginated page rows,
// preserving total_count even when zero entries exist or offset >= total_count.
type guardedPagedTotalSpec struct {
	columns []string
	orderBy string
}

// guardedQuerySpec describes a parameterized SQL query executed through guardedCatalogueDB.
type guardedQuerySpec struct {
	selectFrom    string
	whereParts    []string
	args          []any
	predicates    []predicateClause
	unionBranches []guardedQuerySpec
	groupBy       string
	orderBy       string
	limit         int
	offset        int
	pagedTotal    *guardedPagedTotalSpec
}

// guardedCatalogueDB is the shared query boundary for CatalogueRepository.
// Every catalogue SELECT/COUNT executes through query or queryRow, which unconditionally
// requires a non-nil LabelPredicate and applies every declared predicateClause fail-closed.
type guardedCatalogueDB struct {
	db DBTX
}

func (g *guardedCatalogueDB) loadPredicate(ctx context.Context, scope storage.CatalogueReadScope) (*LabelPredicate, error) {
	if g == nil || g.db == nil {
		return nil, errors.New("catalogue repository is not initialized")
	}
	pred, err := LoadLabelPredicate(ctx, g.db, scope.Principal, scope.GroupPolicies, LabelPredicateOptions{
		IncludeTrashed: scope.IncludeTrashed,
	})
	if err != nil {
		return nil, fmt.Errorf("loading label predicate: %w", err)
	}
	if pred == nil {
		return nil, errors.New("label predicate must not be nil")
	}
	return pred, nil
}

func (g *guardedCatalogueDB) prepare(pred *LabelPredicate, spec guardedQuerySpec) (string, []any, error) {
	if g == nil || g.db == nil {
		return "", nil, errors.New("catalogue repository is not initialized")
	}
	if pred == nil {
		return "", nil, errors.New("label predicate is required")
	}
	if len(spec.predicates) == 0 {
		return "", nil, errors.New("catalogue query requires at least one label predicate clause")
	}
	if spec.limit < 0 || spec.offset < 0 {
		return "", nil, fmt.Errorf("invalid pagination limit=%d offset=%d", spec.limit, spec.offset)
	}

	whereParts := slices.Clone(spec.whereParts)
	args := slices.Clone(spec.args)

	for _, p := range spec.predicates {
		if p.fragmentFn == nil {
			return "", nil, errors.New("catalogue query predicate fragment builder must not be nil")
		}
		frag, err := p.fragmentFn(pred, p.alias, len(args)+1)
		if err != nil {
			return "", nil, fmt.Errorf("building %s label predicate: %w", p.alias, err)
		}
		whereParts = append(whereParts, "("+frag.SQL+")")
		args = append(args, frag.Args...)
	}

	baseQuery := spec.selectFrom + " WHERE " + strings.Join(whereParts, " AND ") + spec.groupBy
	for _, branch := range spec.unionBranches {
		branchSQL, nextArgs, err := appendGuardedBranchSQL(pred, branch, args)
		if err != nil {
			return "", nil, err
		}
		baseQuery += " UNION ALL " + branchSQL
		args = nextArgs
	}

	if spec.pagedTotal != nil {
		if spec.limit <= 0 {
			return "", nil, fmt.Errorf("paged total query requires positive limit, got %d", spec.limit)
		}
		if len(spec.pagedTotal.columns) == 0 || strings.TrimSpace(spec.pagedTotal.orderBy) == "" {
			return "", nil, errors.New("paged total query requires columns and orderBy")
		}
		args = append(args, spec.limit)
		limitParam := len(args)
		offsetParam := 0
		if spec.offset > 0 {
			args = append(args, spec.offset)
			offsetParam = len(args)
		}
		return wrapPagedTotalQuery(baseQuery, spec.pagedTotal, limitParam, offsetParam), args, nil
	}

	query := baseQuery + spec.orderBy
	if spec.limit > 0 {
		args = append(args, spec.limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	if spec.offset > 0 {
		args = append(args, spec.offset)
		query += fmt.Sprintf(" OFFSET $%d", len(args))
	}
	return query, args, nil
}

func appendGuardedBranchSQL(pred *LabelPredicate, spec guardedQuerySpec, args []any) (string, []any, error) {
	if len(spec.predicates) == 0 {
		return "", nil, errors.New("catalogue query branch requires at least one label predicate clause")
	}
	whereParts := slices.Clone(spec.whereParts)
	for _, p := range spec.predicates {
		if p.fragmentFn == nil {
			return "", nil, errors.New("catalogue query predicate fragment builder must not be nil")
		}
		frag, err := p.fragmentFn(pred, p.alias, len(args)+1)
		if err != nil {
			return "", nil, fmt.Errorf("building %s label predicate: %w", p.alias, err)
		}
		whereParts = append(whereParts, "("+frag.SQL+")")
		args = append(args, frag.Args...)
	}
	return spec.selectFrom + " WHERE " + strings.Join(whereParts, " AND ") + spec.groupBy, args, nil
}

func wrapPagedTotalQuery(baseQuery string, paged *guardedPagedTotalSpec, limitParam, offsetParam int) string {
	eCols := make([]string, len(paged.columns))
	pCols := make([]string, len(paged.columns))
	for i, col := range paged.columns {
		eCols[i] = "e." + col
		pCols[i] = "p." + col
	}
	offsetClause := ""
	if offsetParam > 0 {
		offsetClause = fmt.Sprintf(" OFFSET $%d", offsetParam)
	}
	return fmt.Sprintf(`WITH entries AS (%s),
total AS (SELECT COUNT(*)::bigint AS total_count FROM entries),
paged AS (
	SELECT ROW_NUMBER() OVER (ORDER BY %s) AS _row_ord, %s
	FROM entries e
	ORDER BY %s
	LIMIT $%d%s
)
SELECT t.total_count, (p._row_ord IS NOT NULL) AS has_row, %s
FROM total t
LEFT JOIN paged p ON TRUE
ORDER BY p._row_ord ASC NULLS LAST`,
		baseQuery,
		paged.orderBy, strings.Join(eCols, ", "),
		paged.orderBy, limitParam, offsetClause,
		strings.Join(pCols, ", "),
	)
}

func (g *guardedCatalogueDB) query(ctx context.Context, pred *LabelPredicate, spec guardedQuerySpec) (pgx.Rows, error) {
	query, args, err := g.prepare(pred, spec)
	if err != nil {
		return nil, err
	}
	rows, err := g.db.Query(ctx, query, args...)
	if err != nil {
		return nil, mapPgError(err)
	}
	return rows, nil
}

func (g *guardedCatalogueDB) queryRow(ctx context.Context, pred *LabelPredicate, spec guardedQuerySpec) (pgx.Row, error) {
	query, args, err := g.prepare(pred, spec)
	if err != nil {
		return nil, err
	}
	return g.db.QueryRow(ctx, query, args...), nil
}

func queryOne[T any](
	ctx context.Context,
	g *guardedCatalogueDB,
	pred *LabelPredicate,
	spec guardedQuerySpec,
	scanFn func(pgx.Row) (*T, error),
) (*T, error) {
	row, err := g.queryRow(ctx, pred, spec)
	if err != nil {
		return nil, err
	}
	return scanFn(row)
}

func queryScopedOne[T any](
	ctx context.Context,
	r *CatalogueRepository,
	scope storage.CatalogueReadScope,
	spec guardedQuerySpec,
	scanFn func(pgx.Row) (*T, error),
) (*T, error) {
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	return queryOne(ctx, &r.guard, pred, spec, scanFn)
}

func queryList[T any](
	ctx context.Context,
	g *guardedCatalogueDB,
	pred *LabelPredicate,
	spec guardedQuerySpec,
	scanFn func(pgx.Row) (*T, error),
) ([]T, error) {
	rows, err := g.query(ctx, pred, spec)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []T{}
	for rows.Next() {
		item, err := scanFn(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *item)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPgError(err)
	}
	return out, nil
}

func queryCount(
	ctx context.Context,
	g *guardedCatalogueDB,
	pred *LabelPredicate,
	spec guardedQuerySpec,
) (int64, error) {
	row, err := g.queryRow(ctx, pred, spec)
	if err != nil {
		return 0, err
	}
	return scanCountRow(row)
}

func queryPagedTotal[T any](
	ctx context.Context,
	g *guardedCatalogueDB,
	pred *LabelPredicate,
	spec guardedQuerySpec,
	scanFn func(pgx.Row) (int64, bool, *T, error),
) ([]T, int64, error) {
	rows, err := g.query(ctx, pred, spec)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var total int64
	out := []T{}
	for rows.Next() {
		rowTotal, hasRow, item, err := scanFn(rows)
		if err != nil {
			return nil, 0, err
		}
		total = rowTotal
		if hasRow {
			out = append(out, *item)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, mapPgError(err)
	}
	return out, total, nil
}

// CatalogueRepository implements storage.CatalogueRepository backed by PostgreSQL,
// enforcing LabelPredicate visibility on every read and count path (ADR-0006 §5).
type CatalogueRepository struct {
	guard guardedCatalogueDB
}

// NewCatalogueRepository creates a new CatalogueRepository using the provided database handle.
func NewCatalogueRepository(db DBTX) *CatalogueRepository {
	return &CatalogueRepository{guard: guardedCatalogueDB{db: db}}
}

func (r *CatalogueRepository) loadPredicate(ctx context.Context, scope storage.CatalogueReadScope) (*LabelPredicate, error) {
	if r == nil {
		return nil, errors.New("catalogue repository is not initialized")
	}
	return r.guard.loadPredicate(ctx, scope)
}

// GetSeriesByID retrieves a single series if visible under the principal's label predicate.
func (r *CatalogueRepository) GetSeriesByID(ctx context.Context, scope storage.CatalogueReadScope, id string) (*domain.Series, error) {
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	ser, err := r.getSeriesWithPredicate(ctx, pred, id)
	if err != nil {
		return nil, err
	}
	series := []domain.Series{*ser}
	if err := r.populateSeriesNumberingWithPredicate(ctx, pred, scope, series); err != nil {
		return nil, err
	}
	return &series[0], nil
}

func (r *CatalogueRepository) getSeriesWithPredicate(ctx context.Context, pred *LabelPredicate, id string) (*domain.Series, error) {
	return queryOne(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectSeriesColumns,
		whereParts: []string{"s.id = $1"},
		args:       []any{id},
		predicates: []predicateClause{{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment}},
	}, scanSeriesRow)
}

// ListSeriesPaged returns one server-paginated slice of visible series together with
// total_count computed in one guarded snapshot statement, capping page size at MaxCataloguePageLimit.
func (r *CatalogueRepository) ListSeriesPaged(ctx context.Context, scope storage.CatalogueReadScope, filter storage.SeriesReadFilter) (*storage.SeriesPageResult, error) {
	if err := domain.ValidateFilterExpr(domain.QueryTargetSeries, filter.Filter); err != nil {
		return nil, err
	}
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	limit, err := normalizeCataloguePageFilter(filter.Limit, filter.Offset)
	if err != nil {
		return nil, err
	}
	readablePred := pred
	if filter.Filter != nil && pred.IncludesTrashed() {
		readableScope := scope
		readableScope.IncludeTrashed = false
		readablePred, err = r.loadPredicate(ctx, readableScope)
		if err != nil {
			return nil, err
		}
	}
	if filter.IncludeStandalones {
		spec, err := buildSeriesWithStandalonesQuerySpec(pred, readablePred, principalUserID(scope), filter)
		if err != nil {
			return nil, err
		}
		spec.limit = limit
		spec.offset = filter.Offset
		spec.pagedTotal = &guardedPagedTotalSpec{
			columns: seriesUnionPagedColumns,
			orderBy: buildSeriesUnionOrderBy(filter.Sort, "e"),
		}
		items, total, err := queryPagedTotal(ctx, &r.guard, pred, *spec, scanSeriesUnionPagedRow)
		if err != nil {
			return nil, err
		}
		if err := r.populateRegularSeriesNumbering(ctx, pred, scope, items); err != nil {
			return nil, err
		}
		return &storage.SeriesPageResult{
			Items:      items,
			TotalCount: total,
			Limit:      limit,
			Offset:     filter.Offset,
		}, nil
	}
	spec, err := buildSeriesQuerySpecWithPredicate(pred, readablePred, principalUserID(scope), filter)
	if err != nil {
		return nil, err
	}
	spec.limit = limit
	spec.offset = filter.Offset
	spec.pagedTotal = &guardedPagedTotalSpec{
		columns: seriesPagedColumns,
		orderBy: buildSeriesOrderBy(filter.Sort, "e"),
	}
	items, total, err := queryPagedTotal(ctx, &r.guard, pred, *spec, scanSeriesPagedRow)
	if err != nil {
		return nil, err
	}
	if len(items) > 0 {
		if err := r.populateSeriesNumberingWithPredicate(ctx, pred, scope, items); err != nil {
			return nil, err
		}
	}
	return &storage.SeriesPageResult{
		Items:      items,
		TotalCount: total,
		Limit:      limit,
		Offset:     filter.Offset,
	}, nil
}

// GetVolumeByID retrieves a single volume if visible under the principal's label predicate,
// populating its authorized Memberships, available Assets, authorized LocatorAssetID, and
// resolved PageCount while clearing PreferredAssetID when unauthorized.
func (r *CatalogueRepository) GetVolumeByID(ctx context.Context, scope storage.CatalogueReadScope, id string) (*domain.Volume, error) {
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	vol, err := r.getVolumeWithPredicate(ctx, pred, id)
	if err != nil {
		return nil, err
	}
	vols := []domain.Volume{*vol}
	if err := r.populateVolumeAssociationsWithPredicate(ctx, pred, scope, vols); err != nil {
		return nil, err
	}
	return &vols[0], nil
}

func (r *CatalogueRepository) getVolumeWithPredicate(ctx context.Context, pred *LabelPredicate, id string) (*domain.Volume, error) {
	return queryOne(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectVolumeColumns,
		whereParts: []string{"v.id = $1"},
		args:       []any{id},
		predicates: []predicateClause{{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment}},
	}, scanVolumeRow)
}

// ListVolumes returns volumes visible under the principal's label predicate matching filter,
// populating each volume's authorized Memberships, available Assets, authorized LocatorAssetID,
// and resolved PageCount while clearing PreferredAssetID when unauthorized.
func hasVolumeNumberSort(sort []storage.SortField) bool {
	return slices.ContainsFunc(sort, func(s storage.SortField) bool {
		return s.Field == "number" || s.Field == "number_sort"
	})
}

func (r *CatalogueRepository) ListVolumes(ctx context.Context, scope storage.CatalogueReadScope, filter storage.VolumeReadFilter) ([]domain.Volume, error) {
	if err := domain.ValidateFilterExpr(domain.QueryTargetVolume, filter.Filter); err != nil {
		return nil, err
	}
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	withNumbering := filter.SeriesID != "" || hasVolumeNumberSort(filter.Sort)
	numPred := pred
	if (withNumbering || filter.Filter != nil) && pred.IncludesTrashed() {
		readableScope := scope
		readableScope.IncludeTrashed = false
		numPred, err = r.loadPredicate(ctx, readableScope)
		if err != nil {
			return nil, err
		}
	}
	orderBy := " ORDER BY " + buildVolumeOrderBy(filter.Sort, "v", withNumbering)
	spec, err := buildVolumeQuerySpecWithPredicate(pred, numPred, principalUserID(scope), selectVolumeColumns, filter, orderBy, true, withNumbering)
	if err != nil {
		return nil, err
	}
	out, err := queryList(ctx, &r.guard, pred, *spec, scanVolumeRow)
	if err != nil {
		return nil, err
	}
	if len(out) > 0 {
		if err := r.populateVolumeAssociationsWithPredicate(ctx, pred, scope, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ListVolumesPaged returns one server-paginated slice of visible volumes together with
// total_count computed in one guarded snapshot statement, populating authorized Memberships,
// available Assets, authorized LocatorAssetID, and resolved PageCount while capping page size at MaxCataloguePageLimit.
func (r *CatalogueRepository) ListVolumesPaged(ctx context.Context, scope storage.CatalogueReadScope, filter storage.VolumeReadFilter) (*storage.VolumePageResult, error) {
	if err := domain.ValidateFilterExpr(domain.QueryTargetVolume, filter.Filter); err != nil {
		return nil, err
	}
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	limit, err := normalizeCataloguePageFilter(filter.Limit, filter.Offset)
	if err != nil {
		return nil, err
	}
	withNumbering := filter.SeriesID != "" || hasVolumeNumberSort(filter.Sort)
	numPred := pred
	if (withNumbering || filter.Filter != nil) && pred.IncludesTrashed() {
		readableScope := scope
		readableScope.IncludeTrashed = false
		numPred, err = r.loadPredicate(ctx, readableScope)
		if err != nil {
			return nil, err
		}
	}
	baseSelect := selectVolumePagedColumnsNoSeries
	if withNumbering {
		baseSelect = selectVolumePagedColumnsWithSeries
	}
	orderBy := buildVolumeOrderBy(filter.Sort, "e", withNumbering)
	spec, err := buildVolumeQuerySpecWithPredicate(pred, numPred, principalUserID(scope), baseSelect, filter, "", false, withNumbering)
	if err != nil {
		return nil, err
	}
	spec.limit = limit
	spec.offset = filter.Offset
	spec.pagedTotal = &guardedPagedTotalSpec{
		columns: volumePagedColumns,
		orderBy: orderBy,
	}
	out, total, err := queryPagedTotal(ctx, &r.guard, pred, *spec, scanVolumePagedRow)
	if err != nil {
		return nil, err
	}
	if len(out) > 0 {
		if err := r.populateVolumeAssociationsWithPredicate(ctx, pred, scope, out); err != nil {
			return nil, err
		}
	}
	return &storage.VolumePageResult{
		Items:      out,
		TotalCount: total,
		Limit:      limit,
		Offset:     filter.Offset,
	}, nil
}

func normalizeCataloguePageFilter(limit, offset int) (int, error) {
	if limit < 0 || offset < 0 || offset > math.MaxInt32 {
		return 0, fmt.Errorf("invalid pagination limit=%d offset=%d", limit, offset)
	}
	if limit == 0 {
		return storage.DefaultCataloguePageLimit, nil
	}
	if limit > storage.MaxCataloguePageLimit {
		return storage.MaxCataloguePageLimit, nil
	}
	return limit, nil
}

func (r *CatalogueRepository) populateVolumeAssociationsWithPredicate(ctx context.Context, pred *LabelPredicate, scope storage.CatalogueReadScope, volumes []domain.Volume) error {
	if len(volumes) == 0 {
		return nil
	}
	volumeIDs := make([]string, len(volumes))
	for i := range volumes {
		volumeIDs[i] = volumes[i].ID
	}

	membershipsByVol, err := r.listAuthorizedMembershipsByVolumeIDs(ctx, pred, volumeIDs)
	if err != nil {
		return err
	}
	assetsByVol, err := r.listAuthorizedAssetsByVolumeIDs(ctx, pred, volumeIDs)
	if err != nil {
		return err
	}
	readableAssetsByVol := assetsByVol
	if pred.IncludesTrashed() {
		readableAssetsByVol, err = r.listReadableAssetsByVolumeIDs(ctx, scope, volumeIDs)
		if err != nil {
			return err
		}
	}
	progressByVol, err := r.listReadingProgressByVolumeIDsWithPredicate(ctx, pred, principalUserID(scope), volumeIDs)
	if err != nil {
		return err
	}

	allAssetIDs := make([]string, 0, len(volumes))
	for _, list := range readableAssetsByVol {
		for i := range list {
			allAssetIDs = append(allAssetIDs, list[i].ID)
		}
	}
	var digestsByAssetID map[string]domain.LocatorDigest
	if len(allAssetIDs) > 0 {
		digestPred := pred
		if pred.IncludesTrashed() {
			readableScope := scope
			readableScope.IncludeTrashed = false
			digestPred, err = r.loadPredicate(ctx, readableScope)
			if err != nil {
				return err
			}
		}
		digestsByAssetID, err = r.listCurrentAssetDigestsByAssetIDsWithPredicate(ctx, digestPred, allAssetIDs)
		if err != nil {
			return err
		}
	}

	for i := range volumes {
		v := &volumes[i]
		rp := progressByVol[v.ID]
		var locAssetID string
		if rp != nil {
			locAssetID = rp.Locator.AssetID
		}
		populateSingleVolumeAssociations(
			v,
			membershipsByVol[v.ID],
			assetsByVol[v.ID],
			readableAssetsByVol[v.ID],
			digestsByAssetID,
			locAssetID,
			rp,
			pred.IncludesTrashed(),
		)
	}
	return r.populateVolumeSeriesNumbering(ctx, pred, scope, volumes)
}

func (r *CatalogueRepository) populateVolumeSeriesNumbering(
	ctx context.Context,
	pred *LabelPredicate,
	scope storage.CatalogueReadScope,
	volumes []domain.Volume,
) error {
	primarySeriesIDs := collectPrimarySeriesIDs(volumes)
	if len(primarySeriesIDs) == 0 {
		return nil
	}
	numPred := pred
	if pred.IncludesTrashed() {
		readableScope := scope
		readableScope.IncludeTrashed = false
		var err error
		numPred, err = r.loadPredicate(ctx, readableScope)
		if err != nil {
			return err
		}
	}
	numberingBySeries, err := r.loadSeriesNumberingBySeriesIDs(ctx, numPred, primarySeriesIDs)
	if err != nil {
		return err
	}
	for i := range volumes {
		sid, ok := volumes[i].PrimarySeriesID()
		if !ok {
			continue
		}
		if nctx, found := numberingBySeries[sid]; found {
			// Share one read-only context pointer per series (O(U) instead of O(N*U)).
			volumes[i].SeriesNumbering = nctx
		}
	}
	return nil
}

func collectPrimarySeriesIDs(volumes []domain.Volume) []string {
	ids := make([]string, 0, len(volumes))
	seen := make(map[string]struct{}, len(volumes))
	for i := range volumes {
		sid, ok := volumes[i].PrimarySeriesID()
		if !ok || sid == "" {
			continue
		}
		if _, dup := seen[sid]; !dup {
			seen[sid] = struct{}{}
			ids = append(ids, sid)
		}
	}
	return ids
}

func (r *CatalogueRepository) populateRegularSeriesNumbering(
	ctx context.Context,
	pred *LabelPredicate,
	scope storage.CatalogueReadScope,
	items []domain.Series,
) error {
	if len(items) == 0 {
		return nil
	}
	var regular []domain.Series
	var idxs []int
	for i := range items {
		if !items[i].Oneshot {
			regular = append(regular, items[i])
			idxs = append(idxs, i)
		}
	}
	if len(regular) == 0 {
		return nil
	}
	if err := r.populateSeriesNumberingWithPredicate(ctx, pred, scope, regular); err != nil {
		return err
	}
	for i, idx := range idxs {
		items[idx].Numbering = regular[i].Numbering
	}
	return nil
}

func (r *CatalogueRepository) populateSeriesNumberingWithPredicate(
	ctx context.Context,
	pred *LabelPredicate,
	scope storage.CatalogueReadScope,
	series []domain.Series,
) error {
	if len(series) == 0 {
		return nil
	}
	ids := make([]string, len(series))
	for i := range series {
		ids[i] = series[i].ID
	}
	numPred := pred
	if pred.IncludesTrashed() {
		readableScope := scope
		readableScope.IncludeTrashed = false
		var err error
		numPred, err = r.loadPredicate(ctx, readableScope)
		if err != nil {
			return err
		}
	}
	numberingBySeries, err := r.loadSeriesNumberingBySeriesIDs(ctx, numPred, ids)
	if err != nil {
		return err
	}
	for i := range series {
		if nctx, ok := numberingBySeries[series[i].ID]; ok {
			series[i].Numbering = nctx
		}
	}
	return nil
}

type numberingMemberRow struct {
	volumeID string
	kind     domain.VolumeKind
	pos      float64
	unknown  bool
}

func (r *CatalogueRepository) loadSeriesNumberingBySeriesIDs(
	ctx context.Context,
	pred *LabelPredicate,
	seriesIDs []string,
) (map[string]*domain.SeriesNumberingContext, error) {
	out := make(map[string]*domain.SeriesNumberingContext, len(seriesIDs))
	if len(seriesIDs) == 0 {
		return out, nil
	}
	args := []any{seriesIDs}
	assetFrag, err := pred.AssetFragment("a_vis", len(args)+1)
	if err != nil {
		return nil, fmt.Errorf("building asset label predicate for series numbering: %w", err)
	}
	args = append(args, assetFrag.Args...)
	rows, err := r.guard.query(ctx, pred, guardedQuerySpec{
		selectFrom: `SELECT sm.series_id,
			v.id,
			v.kind,
			COALESCE(sm.position, v.number, 0) AS effective_pos,
			(v.kind <> 'CHAPTER' AND (v.chapter_start IS NULL OR v.chapter_end IS NULL OR v.chapter_range_source IS NULL)) AS is_unknown_range
		FROM series_memberships sm
		JOIN series s ON s.id = sm.series_id
		JOIN volumes v ON v.id = sm.volume_id`,
		whereParts: []string{
			"sm.series_id = ANY($1::text[])",
			"sm.is_primary = TRUE",
			fmt.Sprintf("(EXISTS (SELECT 1 FROM media_assets a_vis WHERE a_vis.volume_id = v.id AND a_vis.missing_since IS NULL AND a_vis.retired_at IS NULL AND (%s)) OR NOT EXISTS (SELECT 1 FROM media_assets a_any WHERE a_any.volume_id = v.id AND a_any.missing_since IS NULL AND a_any.retired_at IS NULL))", assetFrag.SQL),
		},
		args: args,
		predicates: []predicateClause{
			{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment},
			{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment},
		},
		orderBy: " ORDER BY sm.series_id ASC, COALESCE(sm.position, v.number, 0) ASC, v.id ASC",
	})
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	bySeries := make(map[string][]numberingMemberRow, len(seriesIDs))
	for rows.Next() {
		var (
			seriesID string
			kind     string
			row      numberingMemberRow
		)
		if err := rows.Scan(&seriesID, &row.volumeID, &kind, &row.pos, &row.unknown); err != nil {
			return nil, mapPgError(err)
		}
		row.kind = domain.VolumeKind(kind)
		bySeries[seriesID] = append(bySeries[seriesID], row)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPgError(err)
	}
	for seriesID, members := range bySeries {
		nctx := buildSeriesNumberingContext(members)
		out[seriesID] = &nctx
	}
	return out, nil
}

func buildSeriesNumberingContext(members []numberingMemberRow) domain.SeriesNumberingContext {
	var (
		isMixed    bool
		minChPos   *float64
		unknownIDs []string
		ranks      map[string]int
	)
	for _, m := range members {
		if m.kind == domain.VolumeKindChapter {
			isMixed = true
			if minChPos == nil || m.pos < *minChPos {
				cp := m.pos
				minChPos = &cp
			}
			continue
		}
		if m.unknown {
			if ranks == nil {
				ranks = make(map[string]int)
			}
			ranks[m.volumeID] = len(ranks) + 1
			unknownIDs = append(unknownIDs, m.volumeID)
		}
	}
	if !isMixed {
		return domain.SeriesNumberingContext{}
	}
	slices.Sort(unknownIDs)
	capacity := domain.UnknownRangeBandCapacity(minChPos)
	unknownCount := len(unknownIDs)
	return domain.SeriesNumberingContext{
		IsMixed:                     true,
		MinChapterPosition:          minChPos,
		HasUnknownRangeVolumes:      unknownCount > 0,
		UnknownRangeCount:           unknownCount,
		BandCapacity:                capacity,
		UnknownRangeUnrepresentable: unknownCount > 0 && (capacity <= 0 || unknownCount > capacity),
		UnknownRangeRanks:           ranks,
		UnknownRangeVolumeIDs:       unknownIDs,
	}
}

func (r *CatalogueRepository) listReadableAssetsByVolumeIDs(
	ctx context.Context,
	scope storage.CatalogueReadScope,
	volumeIDs []string,
) (map[string][]domain.MediaAsset, error) {
	readableScope := scope
	readableScope.IncludeTrashed = false
	readablePred, err := r.loadPredicate(ctx, readableScope)
	if err != nil {
		return nil, err
	}
	return r.listAuthorizedAssetsByVolumeIDs(ctx, readablePred, volumeIDs)
}

func populateSingleVolumeAssociations(
	v *domain.Volume,
	memberships []domain.SeriesMembership,
	assets []domain.MediaAsset,
	readableAssets []domain.MediaAsset,
	digestsByAssetID map[string]domain.LocatorDigest,
	locatorAssetID string,
	progress *domain.ReadingProgress,
	markTrashed bool,
) {
	if memberships == nil {
		memberships = []domain.SeriesMembership{}
	}
	if assets == nil {
		assets = []domain.MediaAsset{}
	}
	for j := range assets {
		if markTrashed && !hasAuthorizedAssetID(readableAssets, assets[j].ID) {
			assets[j].Trashed = true
		}
		if d, ok := digestsByAssetID[assets[j].ID]; ok {
			cp := d
			assets[j].ResolvedDigest = &cp
		} else {
			assets[j].ResolvedDigest = nil
		}
	}
	v.Memberships = memberships
	v.Assets = assets
	if v.PreferredAssetID != nil && !hasAuthorizedAssetID(v.Assets, *v.PreferredAssetID) {
		v.PreferredAssetID = nil
	}
	if locatorAssetID != "" && hasAuthorizedAssetID(v.Assets, locatorAssetID) {
		v.LocatorAssetID = locatorAssetID
	} else {
		v.LocatorAssetID = ""
	}
	if progress != nil {
		cp := *progress
		cp.Locator = domain.CloneLocator(progress.Locator)
		if progress.Device != nil {
			d := *progress.Device
			cp.Device = &d
		}
		v.ReadingProgress = &cp
	} else {
		v.ReadingProgress = nil
	}
	v.SelectedAssetDigest = nil
	if chosen, ok := v.SelectServedAsset(v.LocatorAssetID, func(a domain.MediaAsset) bool {
		return a.IsAvailable() && !a.Trashed
	}); ok && chosen != nil {
		v.PageCount = chosen.PageCount
		if chosen.ResolvedDigest != nil {
			cp := *chosen.ResolvedDigest
			v.SelectedAssetDigest = &cp
		}
		return
	}
	v.PageCount = 0
}

func hasAuthorizedAssetID(assets []domain.MediaAsset, assetID string) bool {
	for i := range assets {
		if assets[i].ID == assetID {
			return true
		}
	}
	return false
}

func (r *CatalogueRepository) listAuthorizedMembershipsByVolumeIDs(
	ctx context.Context,
	pred *LabelPredicate,
	volumeIDs []string,
) (map[string][]domain.SeriesMembership, error) {
	rows, err := r.guard.query(ctx, pred, guardedQuerySpec{
		selectFrom: selectSeriesMembershipColumns,
		whereParts: []string{"sm.volume_id = ANY($1::text[])"},
		args:       []any{volumeIDs},
		predicates: []predicateClause{{alias: "s_m", fragmentFn: (*LabelPredicate).SeriesFragment}},
		orderBy:    " ORDER BY sm.volume_id ASC, sm.is_primary DESC, sm.series_id ASC",
	})
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byVol := make(map[string][]domain.SeriesMembership, len(volumeIDs))
	for rows.Next() {
		item, err := scanSeriesMembershipRow(rows)
		if err != nil {
			return nil, err
		}
		byVol[item.VolumeID] = append(byVol[item.VolumeID], item)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPgError(err)
	}
	return byVol, nil
}

func (r *CatalogueRepository) listAuthorizedAssetsByVolumeIDs(
	ctx context.Context,
	pred *LabelPredicate,
	volumeIDs []string,
) (map[string][]domain.MediaAsset, error) {
	return listAuthorizedAssetItemsByVolumeIDs(
		ctx, &r.guard, pred, selectAssetColumns, volumeIDs, scanAssetRow,
		func(a *domain.MediaAsset) string { return a.VolumeID },
	)
}

func listAuthorizedAssetItemsByVolumeIDs[T any](
	ctx context.Context,
	guard *guardedCatalogueDB,
	pred *LabelPredicate,
	selectFrom string,
	volumeIDs []string,
	scan func(pgx.Row) (*T, error),
	volumeIDOf func(*T) string,
) (map[string][]T, error) {
	rows, err := guard.query(ctx, pred, guardedQuerySpec{
		selectFrom: selectFrom,
		whereParts: []string{"a.volume_id = ANY($1::text[])", "a.missing_since IS NULL", "a.retired_at IS NULL"},
		args:       []any{volumeIDs},
		predicates: []predicateClause{{alias: "a", fragmentFn: (*LabelPredicate).AssetFragment}},
		orderBy:    " ORDER BY a.volume_id ASC, a.created_at ASC, a.id ASC",
	})
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byVol := make(map[string][]T, len(volumeIDs))
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, err
		}
		vid := volumeIDOf(item)
		byVol[vid] = append(byVol[vid], *item)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPgError(err)
	}
	return byVol, nil
}

// validDigestTrimCharsSQL enumerates all 25 Go unicode.IsSpace code points so
// PostgreSQL btrim matches domain.LocatorDigest.Validate (strings.TrimSpace)
// regardless of server/libc locale.
const validDigestTrimCharsSQL = `E' \t\n\v\f\r\u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000'`

func validDigestPredicateSQL(alias string) string {
	return fmt.Sprintf(
		"%s.is_current = TRUE AND btrim(%s.kind, %s) <> '' AND btrim(%s.value, %s) <> ''",
		alias, alias, validDigestTrimCharsSQL, alias, validDigestTrimCharsSQL,
	)
}

var selectAuthorizedAssetFileColumns = `
		SELECT a.id, a.volume_id, r.library_id, a.library_root_id,
		       r.path_bytes, r.path_display, r.state,
		       a.rel_path_bytes, a.rel_path_display,
		       a.file_size, a.format, COALESCE(d.kind, ''), COALESCE(d.value, ''),
		       a.page_count, a.cover_page_index, a.suppressed_pages,
		       a.missing_since, a.retired_at
		FROM media_assets a
		JOIN library_roots r ON r.id = a.library_root_id
		LEFT JOIN LATERAL (
			SELECT d.kind, d.value
			FROM asset_digests d
			WHERE d.asset_id = a.id
			  AND ` + validDigestPredicateSQL("d") + `
			ORDER BY (d.kind = 'XXH3_64_PARTIAL') DESC, d.recorded_at DESC, d.kind ASC
			LIMIT 1
		) d ON TRUE`

// locatorEligibleAssetSQL mirrors domain.IsLocatorEligibleAsset for guarded SQL
// queries across CountSeriesVolumes, ListSeriesTrackerBooks, and standalone
// lateral served-file selection.
func locatorEligibleAssetSQL(assetAlias, digestAlias string) string {
	return fmt.Sprintf(
		"(((%s.format IN ('CBZ', 'CBR', 'CB7', 'PDF') AND %s.page_count > 0) OR %s.format = 'EPUB') AND EXISTS (SELECT 1 FROM asset_digests %s WHERE %s.asset_id = %s.id AND %s))",
		assetAlias, assetAlias, assetAlias,
		digestAlias, digestAlias, assetAlias, validDigestPredicateSQL(digestAlias),
	)
}

// CountSeriesVolumes returns authorized, available (non-missing, non-restricted-out,
// non-trashed, locator-eligible) volume counts and per-user reading progress rollups
// for the given series IDs through primary memberships only (matching Komga's
// single-series book assignment rule, KOMGA-ADAPTER §4) in a single guarded snapshot query.
func (r *CatalogueRepository) CountSeriesVolumes(ctx context.Context, scope storage.CatalogueReadScope, seriesIDs []string) (map[string]storage.SeriesBookCounts, error) {
	out := make(map[string]storage.SeriesBookCounts)
	if len(seriesIDs) == 0 {
		return out, nil
	}
	readableScope := scope
	readableScope.IncludeTrashed = false
	pred, err := r.loadPredicate(ctx, readableScope)
	if err != nil {
		return nil, err
	}
	userID := principalUserID(readableScope)
	args := []any{seriesIDs, userID}
	assetFrag, err := pred.AssetFragment("a_cnt", len(args)+1)
	if err != nil {
		return nil, fmt.Errorf("building asset label predicate for series counts: %w", err)
	}
	args = append(args, assetFrag.Args...)
	spec := guardedQuerySpec{
		selectFrom: `SELECT sm.series_id,
			COUNT(DISTINCT v.id)::bigint AS total_count,
			COUNT(DISTINCT v.id) FILTER (WHERE rp.completed = TRUE)::bigint AS read_count,
			COUNT(DISTINCT v.id) FILTER (WHERE rp.volume_id IS NOT NULL AND rp.completed = FALSE)::bigint AS in_progress_count
		FROM series_memberships sm
		JOIN series s ON s.id = sm.series_id
		JOIN volumes v ON v.id = sm.volume_id
		LEFT JOIN reading_progress rp ON rp.volume_id = v.id AND rp.user_id = $2`,
		whereParts: []string{
			"sm.series_id = ANY($1::text[])",
			"sm.is_primary = TRUE",
			fmt.Sprintf("EXISTS (SELECT 1 FROM media_assets a_cnt WHERE a_cnt.volume_id = v.id AND a_cnt.missing_since IS NULL AND a_cnt.retired_at IS NULL AND %s AND (%s))", locatorEligibleAssetSQL("a_cnt", "d_cnt"), assetFrag.SQL),
		},
		args: args,
		predicates: []predicateClause{
			{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment},
			{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment},
		},
		groupBy: " GROUP BY sm.series_id",
	}
	rows, err := r.guard.query(ctx, pred, spec)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var seriesID string
		var total, read, inProgress int64
		if err := rows.Scan(&seriesID, &total, &read, &inProgress); err != nil {
			return nil, mapPgError(err)
		}
		unread := max(total-read-inProgress, 0)
		out[seriesID] = storage.SeriesBookCounts{
			Total:      total,
			Read:       read,
			Unread:     unread,
			InProgress: inProgress,
		}
	}
	if err := rows.Err(); err != nil {
		return nil, mapPgError(err)
	}
	return out, nil
}

// GetAssetByID retrieves a single available media asset if visible under the principal's label predicate.
func (r *CatalogueRepository) GetAssetByID(ctx context.Context, scope storage.CatalogueReadScope, id string) (*domain.MediaAsset, error) {
	return queryScopedOne(ctx, r, scope, guardedQuerySpec{
		selectFrom: selectAssetColumns,
		whereParts: []string{"a.id = $1", "a.missing_since IS NULL", "a.retired_at IS NULL"},
		args:       []any{id},
		predicates: []predicateClause{{alias: "a", fragmentFn: (*LabelPredicate).AssetFragment}},
	}, scanAssetRow)
}

// GetAuthorizedAssetFile retrieves the root and asset path projection for available assetID
// only when the asset, its parent volume, and its series satisfy the label predicate.
func (r *CatalogueRepository) GetAuthorizedAssetFile(ctx context.Context, scope storage.CatalogueReadScope, assetID string) (*storage.AuthorizedAssetFile, error) {
	return queryScopedOne(ctx, r, scope, guardedQuerySpec{
		selectFrom: selectAuthorizedAssetFileColumns,
		whereParts: []string{"a.id = $1", "a.missing_since IS NULL", "a.retired_at IS NULL"},
		args:       []any{assetID},
		predicates: []predicateClause{{alias: "a", fragmentFn: (*LabelPredicate).AssetFragment}},
	}, scanAuthorizedAssetFileRow)
}

// SelectPreferredAssetFileForVolume resolves the preferred readable asset file projection for volumeID
// per ADR-0018 S5 (explicit preference -> user's progress locator -> oldest eligible available asset),
// strictly constrained by the principal's label predicate. Trashed items (marked_for_deletion) are always
// excluded from preferred readable selection even when scope.IncludeTrashed is set on an admin trash view.
func (r *CatalogueRepository) SelectPreferredAssetFileForVolume(ctx context.Context, scope storage.CatalogueReadScope, volumeID string) (*storage.AuthorizedAssetFile, error) {
	files, err := r.ListAuthorizedVolumeAssetFiles(ctx, scope, volumeID)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, storage.ErrNotFound
	}
	for i := range files {
		if files[i].IsLocatorEligible() {
			chosen := files[i]
			return &chosen, nil
		}
	}
	chosen := files[0]
	return &chosen, nil
}

// ListAuthorizedVolumeAssetFiles resolves all visible, available, non-trashed asset file
// projections for volumeID ranked in preference order (preferred_asset_id -> user locator ->
// oldest created_at, id). Trashed items are always excluded even when scope.IncludeTrashed is true.
func (r *CatalogueRepository) ListAuthorizedVolumeAssetFiles(ctx context.Context, scope storage.CatalogueReadScope, volumeID string) ([]storage.AuthorizedAssetFile, error) {
	readableScope := scope
	readableScope.IncludeTrashed = false
	pred, err := r.loadPredicate(ctx, readableScope)
	if err != nil {
		return nil, err
	}
	vol, err := r.getVolumeWithPredicate(ctx, pred, volumeID)
	if err != nil {
		return nil, err
	}
	filesByVol, err := r.listAuthorizedAssetCandidatesByVolumeIDsWithPredicate(ctx, pred, []string{volumeID})
	if err != nil {
		return nil, err
	}
	orderedFiles := filesByVol[volumeID]
	if len(orderedFiles) == 0 {
		return nil, storage.ErrNotFound
	}
	locatorByVol, err := r.listLocatorAssetIDsByVolumeIDsWithPredicate(ctx, pred, principalUserID(scope), []string{volumeID})
	if err != nil {
		return nil, err
	}
	return rankAuthorizedVolumeAssetFiles(vol.PreferredAssetID, locatorByVol[volumeID], orderedFiles), nil
}

// ListSeriesCoverCandidates returns up to limit visible, non-trashed volumes of seriesID
// in FIRST order (sm.position ASC NULLS LAST, v.number ASC NULLS LAST, v.id ASC)
// strictly after after (when non-nil), paired with each volume's preference-ranked
// visible, available, non-trashed asset files. Returns storage.ErrNotFound when
// seriesID itself is missing, restricted, or trashed.
func (r *CatalogueRepository) ListSeriesCoverCandidates(
	ctx context.Context,
	scope storage.CatalogueReadScope,
	seriesID string,
	limit int,
	after *storage.SeriesCoverCursor,
) ([]storage.SeriesCoverCandidate, error) {
	readableScope := scope
	readableScope.IncludeTrashed = false
	pred, err := r.loadPredicate(ctx, readableScope)
	if err != nil {
		return nil, err
	}
	normLimit, err := normalizeCataloguePageFilter(limit, 0)
	if err != nil {
		return nil, err
	}
	if err := validateSeriesCoverCursor(after); err != nil {
		return nil, err
	}
	if _, err := r.getSeriesWithPredicate(ctx, pred, seriesID); err != nil {
		return nil, err
	}

	vols, err := r.listSeriesCoverVolumesPageWithPredicate(ctx, pred, seriesID, normLimit, after)
	if err != nil || len(vols) == 0 {
		return nil, err
	}

	volumeIDs := make([]string, len(vols))
	for i := range vols {
		volumeIDs[i] = vols[i].id
	}
	filesByVol, err := r.listAuthorizedAssetCandidatesByVolumeIDsWithPredicate(ctx, pred, volumeIDs)
	if err != nil {
		return nil, err
	}
	locatorByVol, err := r.listLocatorAssetIDsByVolumeIDsWithPredicate(ctx, pred, principalUserID(scope), volumeIDs)
	if err != nil {
		return nil, err
	}

	out := make([]storage.SeriesCoverCandidate, 0, len(vols))
	for _, v := range vols {
		ranked := rankAuthorizedVolumeAssetFiles(v.preferredAssetID, locatorByVol[v.id], filesByVol[v.id])
		if len(ranked) == 0 {
			continue
		}
		out = append(out, storage.SeriesCoverCandidate{
			VolumeID: v.id,
			Cursor: storage.SeriesCoverCursor{
				Position: float8Ptr(v.position),
				Number:   float8Ptr(v.number),
				VolumeID: v.id,
			},
			Files: ranked,
		})
	}
	return out, nil
}

type seriesCoverVolumeRow struct {
	id               string
	preferredAssetID *string
	position         pgtype.Float8
	number           pgtype.Float8
}

func validateSeriesCoverCursor(after *storage.SeriesCoverCursor) error {
	if after == nil {
		return nil
	}
	if strings.TrimSpace(after.VolumeID) == "" {
		return errors.New("invalid series cover cursor: blank volume id")
	}
	if after.Position != nil && (math.IsNaN(*after.Position) || math.IsInf(*after.Position, 0)) {
		return errors.New("invalid series cover cursor: invalid position")
	}
	if after.Number != nil && (math.IsNaN(*after.Number) || math.IsInf(*after.Number, 0)) {
		return errors.New("invalid series cover cursor: invalid number")
	}
	return nil
}

func appendSeriesCoverCursorFilter(
	whereParts []string,
	args []any,
	after *storage.SeriesCoverCursor,
) ([]string, []any) {
	if after == nil {
		return whereParts, args
	}
	nextParam := func(val any) string {
		args = append(args, val)
		return fmt.Sprintf("$%d", len(args))
	}
	switch {
	case after.Position != nil && after.Number != nil:
		posP := nextParam(*after.Position)
		numP := nextParam(*after.Number)
		volP := nextParam(after.VolumeID)
		whereParts = append(whereParts, fmt.Sprintf(
			`((sm_f.position > %s OR sm_f.position IS NULL)
			  OR (sm_f.position = %s AND (v.number > %s OR v.number IS NULL))
			  OR (sm_f.position = %s AND v.number = %s AND v.id > %s))`,
			posP, posP, numP, posP, numP, volP,
		))
	case after.Position != nil && after.Number == nil:
		posP := nextParam(*after.Position)
		volP := nextParam(after.VolumeID)
		whereParts = append(whereParts, fmt.Sprintf(
			`((sm_f.position > %s OR sm_f.position IS NULL)
			  OR (sm_f.position = %s AND v.number IS NULL AND v.id > %s))`,
			posP, posP, volP,
		))
	case after.Position == nil && after.Number != nil:
		numP := nextParam(*after.Number)
		volP := nextParam(after.VolumeID)
		whereParts = append(whereParts, fmt.Sprintf(
			`(sm_f.position IS NULL AND (
			  (v.number > %s OR v.number IS NULL)
			  OR (v.number = %s AND v.id > %s)
			))`,
			numP, numP, volP,
		))
	default:
		volP := nextParam(after.VolumeID)
		whereParts = append(whereParts, fmt.Sprintf(
			`(sm_f.position IS NULL AND v.number IS NULL AND v.id > %s)`,
			volP,
		))
	}
	return whereParts, args
}

func float8Ptr(v pgtype.Float8) *float64 {
	if !v.Valid {
		return nil
	}
	val := v.Float64
	return &val
}

func (r *CatalogueRepository) listSeriesCoverVolumesPageWithPredicate(
	ctx context.Context,
	pred *LabelPredicate,
	seriesID string,
	limit int,
	after *storage.SeriesCoverCursor,
) ([]seriesCoverVolumeRow, error) {
	whereParts := []string{"sm_f.series_id = $1", "a_c.missing_since IS NULL", "a_c.retired_at IS NULL"}
	args := []any{seriesID}
	whereParts, args = appendSeriesCoverCursorFilter(whereParts, args, after)

	rows, err := r.guard.query(ctx, pred, guardedQuerySpec{
		selectFrom: `
			SELECT v.id, v.preferred_asset_id, sm_f.position, v.number
			FROM volumes v
			JOIN series_memberships sm_f ON sm_f.volume_id = v.id
			JOIN series s_f ON s_f.id = sm_f.series_id
			JOIN media_assets a_c ON a_c.volume_id = v.id`,
		whereParts: whereParts,
		args:       args,
		predicates: []predicateClause{
			{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment},
			{alias: "s_f", fragmentFn: (*LabelPredicate).SeriesFragment},
			{alias: "a_c", fragmentFn: (*LabelPredicate).AssetFragment},
		},
		groupBy: " GROUP BY v.id, v.preferred_asset_id, sm_f.position, v.number",
		orderBy: " ORDER BY sm_f.position ASC NULLS LAST, v.number ASC NULLS LAST, v.id ASC",
		limit:   limit,
	})
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []seriesCoverVolumeRow
	for rows.Next() {
		var row seriesCoverVolumeRow
		if err := rows.Scan(&row.id, &row.preferredAssetID, &row.position, &row.number); err != nil {
			return nil, mapPgError(err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPgError(err)
	}
	return out, nil
}

func (r *CatalogueRepository) listAuthorizedAssetCandidatesByVolumeIDsWithPredicate(
	ctx context.Context,
	pred *LabelPredicate,
	volumeIDs []string,
) (map[string][]storage.AuthorizedAssetFile, error) {
	return listAuthorizedAssetItemsByVolumeIDs(
		ctx, &r.guard, pred, selectAuthorizedAssetFileColumns, volumeIDs, scanAuthorizedAssetFileRow,
		func(f *storage.AuthorizedAssetFile) string { return f.VolumeID },
	)
}

func (r *CatalogueRepository) listReadingProgressByVolumeIDsWithPredicate(
	ctx context.Context,
	pred *LabelPredicate,
	userID string,
	volumeIDs []string,
) (map[string]*domain.ReadingProgress, error) {
	if userID == "" || len(volumeIDs) == 0 {
		return nil, nil
	}
	rows, err := queryList(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectReadingProgressColumns,
		whereParts: []string{"rp.user_id = $1", "rp.volume_id = ANY($2::text[])"},
		args:       []any{userID, volumeIDs},
		predicates: []predicateClause{{alias: "rp", fragmentFn: (*LabelPredicate).ReadingProgressFragment}},
	}, scanReadingProgressRow)
	if err != nil {
		return nil, err
	}
	out := make(map[string]*domain.ReadingProgress, len(rows))
	for i := range rows {
		cp := rows[i]
		out[cp.VolumeID] = &cp
	}
	return out, nil
}

func (r *CatalogueRepository) listCurrentAssetDigestsByAssetIDsWithPredicate(
	ctx context.Context,
	pred *LabelPredicate,
	assetIDs []string,
) (map[string]domain.LocatorDigest, error) {
	if len(assetIDs) == 0 {
		return nil, nil
	}
	rows, err := r.guard.query(ctx, pred, guardedQuerySpec{
		selectFrom: `SELECT DISTINCT ON (a.id) a.id, d.kind, d.value
			FROM media_assets a
			JOIN asset_digests d ON d.asset_id = a.id`,
		whereParts: []string{
			"a.id = ANY($1::text[])",
			"a.missing_since IS NULL",
			"a.retired_at IS NULL",
			validDigestPredicateSQL("d"),
		},
		args:       []any{assetIDs},
		predicates: []predicateClause{{alias: "a", fragmentFn: (*LabelPredicate).AssetFragment}},
		orderBy:    " ORDER BY a.id ASC, (d.kind = 'XXH3_64_PARTIAL') DESC, d.recorded_at DESC, d.kind ASC",
	})
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]domain.LocatorDigest, len(assetIDs))
	for rows.Next() {
		var assetID, kind, val string
		if err := rows.Scan(&assetID, &kind, &val); err != nil {
			return nil, mapPgError(err)
		}
		out[assetID] = domain.LocatorDigest{
			Kind:  domain.DigestKind(kind),
			Value: val,
		}
	}
	if err := rows.Err(); err != nil {
		return nil, mapPgError(err)
	}
	return out, nil
}

func (r *CatalogueRepository) listLocatorAssetIDsByVolumeIDsWithPredicate(
	ctx context.Context,
	pred *LabelPredicate,
	userID string,
	volumeIDs []string,
) (map[string]string, error) {
	if userID == "" || len(volumeIDs) == 0 {
		return nil, nil
	}
	rows, err := r.guard.query(ctx, pred, guardedQuerySpec{
		selectFrom: "SELECT rp.volume_id, COALESCE(rp.locator->>'asset_id', '') FROM reading_progress rp",
		whereParts: []string{"rp.user_id = $1", "rp.volume_id = ANY($2::text[])"},
		args:       []any{userID, volumeIDs},
		predicates: []predicateClause{{alias: "rp", fragmentFn: (*LabelPredicate).ReadingProgressFragment}},
	})
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]string, len(volumeIDs))
	for rows.Next() {
		var volID, assetID string
		if err := rows.Scan(&volID, &assetID); err != nil {
			return nil, mapPgError(err)
		}
		if assetID != "" {
			out[volID] = assetID
		}
	}
	if err := rows.Err(); err != nil {
		return nil, mapPgError(err)
	}
	return out, nil
}

func rankAuthorizedVolumeAssetFiles(
	preferredAssetID *string,
	locatorAssetID string,
	orderedFiles []storage.AuthorizedAssetFile,
) []storage.AuthorizedAssetFile {
	if len(orderedFiles) == 0 {
		return nil
	}
	ranked := make([]storage.AuthorizedAssetFile, 0, len(orderedFiles))
	added := make(map[string]bool, len(orderedFiles))
	addByID := func(id string) {
		if id == "" || added[id] {
			return
		}
		for i := range orderedFiles {
			if orderedFiles[i].AssetID == id {
				ranked = append(ranked, orderedFiles[i])
				added[id] = true
				return
			}
		}
	}
	if preferredAssetID != nil {
		addByID(*preferredAssetID)
	}
	addByID(locatorAssetID)
	for i := range orderedFiles {
		if !added[orderedFiles[i].AssetID] {
			ranked = append(ranked, orderedFiles[i])
		}
	}
	return ranked
}

// GetReadingProgress retrieves the requesting user's reading progress for volumeID
// when the volume is visible under the principal's label predicate.
func (r *CatalogueRepository) GetReadingProgress(ctx context.Context, scope storage.CatalogueReadScope, volumeID string) (*domain.ReadingProgress, error) {
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	return r.getReadingProgressWithPredicate(ctx, pred, principalUserID(scope), volumeID)
}

func (r *CatalogueRepository) getReadingProgressWithPredicate(
	ctx context.Context,
	pred *LabelPredicate,
	userID string,
	volumeID string,
) (*domain.ReadingProgress, error) {
	return queryOne(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectReadingProgressColumns,
		whereParts: []string{"rp.user_id = $1", "rp.volume_id = $2"},
		args:       []any{userID, volumeID},
		predicates: []predicateClause{{alias: "rp", fragmentFn: (*LabelPredicate).ReadingProgressFragment}},
	}, scanReadingProgressRow)
}

// ListReadingProgress returns the requesting user's reading progress entries
// for volumes visible under the principal's label predicate.
func (r *CatalogueRepository) ListReadingProgress(ctx context.Context, scope storage.CatalogueReadScope, filter storage.ReadingProgressReadFilter) ([]domain.ReadingProgress, error) {
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	spec := buildProgressQuerySpec(selectReadingProgressColumns, principalUserID(scope), filter, " ORDER BY rp.updated_at DESC, rp.volume_id ASC", true)
	return queryList(ctx, &r.guard, pred, spec, scanReadingProgressRow)
}

// CountReadingProgress returns the count of the requesting user's reading progress entries
// for volumes visible under the principal's label predicate.
func (r *CatalogueRepository) CountReadingProgress(ctx context.Context, scope storage.CatalogueReadScope, filter storage.ReadingProgressReadFilter) (int64, error) {
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return 0, err
	}
	spec := buildProgressQuerySpec("SELECT COUNT(*) FROM reading_progress rp", principalUserID(scope), filter, "", false)
	return queryCount(ctx, &r.guard, pred, spec)
}

// ListSeriesTrackerBooks returns all visible, available, non-trashed primary-member books
// of seriesID paired with the requesting principal's reading progress row (when present),
// alongside the single authorized primary-member SeriesNumberingContext for seriesID
// (preserved even when zero books are currently trackable).
// Returns storage.ErrNotFound when seriesID is missing, restricted, trashed, or unallowed.
func (r *CatalogueRepository) ListSeriesTrackerBooks(ctx context.Context, scope storage.CatalogueReadScope, seriesID string) (storage.SeriesTrackerSnapshot, error) {
	readableScope := scope
	readableScope.IncludeTrashed = false
	pred, err := r.loadPredicate(ctx, readableScope)
	if err != nil {
		return storage.SeriesTrackerSnapshot{}, err
	}
	if _, err := r.getSeriesWithPredicate(ctx, pred, seriesID); err != nil {
		return storage.SeriesTrackerSnapshot{}, err
	}
	userID := principalUserID(readableScope)
	args := []any{seriesID, userID}
	assetFrag, err := pred.AssetFragment("a_trk", len(args)+1)
	if err != nil {
		return storage.SeriesTrackerSnapshot{}, fmt.Errorf("building asset label predicate for series tracker books: %w", err)
	}
	args = append(args, assetFrag.Args...)
	rows, err := r.guard.query(ctx, pred, guardedQuerySpec{
		selectFrom: `SELECT v.id, s.library_id, v.kind, sm.position, v.number,
			v.chapter_start, v.chapter_end, v.chapter_range_source,
			rp.user_id, rp.volume_id, rp.locator, rp.total_progression,
			rp.device, rp.source, rp.completed, rp.updated_at
		FROM series_memberships sm
		JOIN series s ON s.id = sm.series_id
		JOIN volumes v ON v.id = sm.volume_id
		LEFT JOIN reading_progress rp ON rp.volume_id = v.id AND rp.user_id = $2`,
		whereParts: []string{
			"sm.series_id = $1",
			"sm.is_primary = TRUE",
			fmt.Sprintf("EXISTS (SELECT 1 FROM media_assets a_trk WHERE a_trk.volume_id = v.id AND a_trk.missing_since IS NULL AND a_trk.retired_at IS NULL AND %s AND (%s))", locatorEligibleAssetSQL("a_trk", "d_trk"), assetFrag.SQL),
		},
		args: args,
		predicates: []predicateClause{
			{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment},
			{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment},
		},
		orderBy: " ORDER BY COALESCE(sm.position, v.number, 0) ASC, COALESCE(rp.completed, FALSE) ASC, v.id ASC",
	})
	if err != nil {
		return storage.SeriesTrackerSnapshot{}, err
	}
	defer rows.Close()

	out := []storage.SeriesTrackerBook{}
	for rows.Next() {
		item, err := scanSeriesTrackerBookRow(rows)
		if err != nil {
			rows.Close()
			return storage.SeriesTrackerSnapshot{}, err
		}
		out = append(out, item)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return storage.SeriesTrackerSnapshot{}, mapPgError(err)
	}

	numberingBySeries, err := r.loadSeriesNumberingBySeriesIDs(ctx, pred, []string{seriesID})
	if err != nil {
		return storage.SeriesTrackerSnapshot{}, err
	}
	var seriesNumbering domain.SeriesNumberingContext
	if nctx := numberingBySeries[seriesID]; nctx != nil {
		seriesNumbering = *nctx
	}
	for i := range out {
		if seriesNumbering.UnknownRangeRanks != nil {
			out[i].UnknownRangeRank = seriesNumbering.UnknownRangeRanks[out[i].VolumeID]
		}
	}
	return storage.SeriesTrackerSnapshot{
		Books:     out,
		Numbering: seriesNumbering,
	}, nil
}

func scanSeriesTrackerBookRow(row pgx.Row) (storage.SeriesTrackerBook, error) {
	var (
		item               storage.SeriesTrackerBook
		kind               string
		position           pgtype.Float8
		number             pgtype.Float8
		chapterStart       pgtype.Float8
		chapterEnd         pgtype.Float8
		chapterRangeSource *string
		rpUserID           *string
		rpVolumeID         *string
		locatorBytes       []byte
		totalProg          *float32
		rpDevice           *string
		rpSource           *string
		rpCompleted        *bool
		rpUpdatedAt        *time.Time
	)
	err := row.Scan(
		&item.VolumeID,
		&item.LibraryID,
		&kind,
		&position,
		&number,
		&chapterStart,
		&chapterEnd,
		&chapterRangeSource,
		&rpUserID,
		&rpVolumeID,
		&locatorBytes,
		&totalProg,
		&rpDevice,
		&rpSource,
		&rpCompleted,
		&rpUpdatedAt,
	)
	if err != nil {
		return storage.SeriesTrackerBook{}, mapPgError(err)
	}
	item.Kind = domain.VolumeKind(kind)
	item.PrimaryPosition = float8Ptr(position)
	item.Number = float8Ptr(number)
	item.ChapterStart = float8Ptr(chapterStart)
	item.ChapterEnd = float8Ptr(chapterEnd)
	if chapterRangeSource != nil {
		crs := domain.ChapterRangeSource(*chapterRangeSource)
		item.ChapterRangeSource = &crs
	}
	if rpUserID != nil && rpVolumeID != nil && rpSource != nil && rpCompleted != nil && rpUpdatedAt != nil && totalProg != nil {
		rp := &domain.ReadingProgress{
			UserID:           *rpUserID,
			VolumeID:         *rpVolumeID,
			TotalProgression: float64(*totalProg),
			Device:           rpDevice,
			Source:           *rpSource,
			Completed:        *rpCompleted,
			UpdatedAt:        *rpUpdatedAt,
		}
		if len(locatorBytes) > 0 && string(locatorBytes) != "null" {
			if err := json.Unmarshal(locatorBytes, &rp.Locator); err != nil {
				return storage.SeriesTrackerBook{}, fmt.Errorf("decoding reading_progress locator: %w", err)
			}
		}
		item.Progress = rp
	}
	return item, nil
}

// BrowseFolder returns a server-paginated slice of immediate child folders and available
// file manifestations under filter.FolderPathBytes across all roots of filter.LibraryID,
// enforcing LabelPredicate visibility and capping page size at storage.MaxFolderBrowseLimit.
// Both TotalCount and Entries are computed in one guarded snapshot statement.
func (r *CatalogueRepository) BrowseFolder(ctx context.Context, scope storage.CatalogueReadScope, filter storage.FolderBrowseFilter) (*storage.FolderBrowseResult, error) {
	pred, err := r.loadPredicate(ctx, scope)
	if err != nil {
		return nil, err
	}
	folderPath, limit, err := normalizeFolderBrowseFilter(filter)
	if err != nil {
		return nil, err
	}

	whereParts, args := buildFolderBrowseWhereAndArgs(filter.LibraryID, folderPath.Bytes)
	entries, total, err := queryPagedTotal(ctx, &r.guard, pred, guardedQuerySpec{
		selectFrom: selectFolderBrowseEntries,
		whereParts: whereParts,
		args:       args,
		predicates: []predicateClause{{alias: "a", fragmentFn: (*LabelPredicate).AssetFragment}},
		groupBy:    " GROUP BY entry.is_folder, entry.child_name_bytes, entry.entry_rel_path_bytes, entry.asset_id",
		limit:      limit,
		offset:     filter.Offset,
		pagedTotal: &guardedPagedTotalSpec{
			columns: folderBrowseColumns,
			orderBy: "e.is_folder DESC, e.child_name_bytes ASC, e.asset_id ASC NULLS FIRST",
		},
	}, scanFolderBrowseRow)
	if err != nil {
		return nil, err
	}

	return &storage.FolderBrowseResult{
		LibraryID:  filter.LibraryID,
		FolderPath: folderPath,
		Entries:    entries,
		TotalCount: total,
		Limit:      limit,
		Offset:     filter.Offset,
	}, nil
}

func normalizeFolderBrowseFilter(filter storage.FolderBrowseFilter) (domain.PathIdentity, int, error) {
	if strings.TrimSpace(filter.LibraryID) == "" {
		return domain.PathIdentity{}, 0, domain.ErrEmptyLibraryID
	}
	var folderPath domain.PathIdentity
	if len(filter.FolderPathBytes) > 0 {
		var err error
		folderPath, err = domain.NewRelativePathIdentity(filter.FolderPathBytes)
		if err != nil {
			return domain.PathIdentity{}, 0, err
		}
	}
	if filter.Limit < 0 || filter.Offset < 0 || filter.Offset > math.MaxInt32 {
		return domain.PathIdentity{}, 0, fmt.Errorf("invalid pagination limit=%d offset=%d", filter.Limit, filter.Offset)
	}
	limit := filter.Limit
	if limit == 0 {
		limit = storage.DefaultFolderBrowseLimit
	} else if limit > storage.MaxFolderBrowseLimit {
		limit = storage.MaxFolderBrowseLimit
	}
	return folderPath, limit, nil
}

func buildFolderBrowseWhereAndArgs(libraryID string, prefix []byte) ([]string, []any) {
	remStart := int32(1)
	needleLen := int32(0)
	args := []any{libraryID, remStart, needleLen}
	whereParts := []string{
		"r.library_id = $1",
		"a.missing_since IS NULL",
		"a.retired_at IS NULL",
		"octet_length(a.rel_path_bytes) > $3::int",
		"position('/'::bytea IN substring(a.rel_path_bytes FROM $2::int)) <> 1",
	}

	if len(prefix) > 0 {
		needle := make([]byte, len(prefix)+1)
		copy(needle, prefix)
		needle[len(prefix)] = '/'

		upper := make([]byte, len(prefix)+1)
		copy(upper, prefix)
		upper[len(prefix)] = '0'

		needleLen = int32(len(needle))
		remStart = needleLen + 1
		args[1] = remStart
		args[2] = needleLen
		args = append(args, needle, upper)
		whereParts = append(whereParts,
			"a.rel_path_bytes >= $4",
			"a.rel_path_bytes < $5",
		)
	}

	return whereParts, args
}

func scanCountRow(row pgx.Row) (int64, error) {
	var count int64
	if err := row.Scan(&count); err != nil {
		return 0, mapPgError(err)
	}
	return count, nil
}

func principalUserID(scope storage.CatalogueReadScope) string {
	if scope.Principal == nil {
		return ""
	}
	return scope.Principal.User.ID
}

func escapeILIKE(term string) string {
	replacer := strings.NewReplacer(
		`\`, `\\`,
		`%`, `\%`,
		`_`, `\_`,
	)
	return "%" + replacer.Replace(term) + "%"
}

func buildSeriesOrderBy(sort []storage.SortField, alias string) string {
	var parts []string
	for _, s := range sort {
		dir := "ASC"
		if s.Desc {
			dir = "DESC"
		}
		switch s.Field {
		case "title_sort", "title":
			parts = append(parts, fmt.Sprintf("%s.title_sort_key %s", alias, dir))
		case "created_at":
			parts = append(parts, fmt.Sprintf("%s.created_at %s", alias, dir))
		case "updated_at":
			parts = append(parts, fmt.Sprintf("%s.updated_at %s", alias, dir))
		case "random":
			parts = append(parts, fmt.Sprintf("%s.id %s", alias, dir))
		}
	}
	if len(parts) == 0 {
		return fmt.Sprintf("%s.title_sort_key ASC, %s.id ASC", alias, alias)
	}
	parts = append(parts, fmt.Sprintf("%s.id ASC", alias))
	return strings.Join(parts, ", ")
}

func buildVolumeOrderBy(sort []storage.SortField, alias string, withSeries bool) string {
	var parts []string
	for _, s := range sort {
		dir := "ASC"
		if s.Desc {
			dir = "DESC"
		}
		switch s.Field {
		case "title":
			parts = append(parts, fmt.Sprintf("%s.title_key %s", alias, dir))
		case "created_at":
			parts = append(parts, fmt.Sprintf("%s.created_at %s", alias, dir))
		case "updated_at":
			parts = append(parts, fmt.Sprintf("%s.updated_at %s", alias, dir))
		case "number", "number_sort":
			if withSeries {
				if alias == "e" {
					parts = append(parts, fmt.Sprintf("e.derived_number_sort %s, e.membership_position %s NULLS LAST, e.number %s NULLS LAST", dir, dir, dir))
				} else {
					parts = append(parts, fmt.Sprintf("(%s) %s, %s %s NULLS LAST, %s.number %s NULLS LAST", derivedNumberSortSQL, dir, authorizedPrimaryPosSQL, dir, alias, dir))
				}
			} else {
				parts = append(parts, fmt.Sprintf("%s.number %s NULLS LAST", alias, dir))
			}
		}
	}
	if len(parts) == 0 {
		if withSeries {
			if alias == "e" {
				return "e.derived_number_sort ASC, e.membership_position ASC NULLS LAST, e.number ASC NULLS LAST, e.id ASC"
			}
			return fmt.Sprintf("(%s) ASC, %s ASC NULLS LAST, %s.number ASC NULLS LAST, %s.id ASC", derivedNumberSortSQL, authorizedPrimaryPosSQL, alias, alias)
		}
		return fmt.Sprintf("%s.created_at ASC, %s.id ASC", alias, alias)
	}
	parts = append(parts, fmt.Sprintf("%s.id ASC", alias))
	return strings.Join(parts, ", ")
}

func buildSeriesUnionOrderBy(sort []storage.SortField, alias string) string {
	var parts []string
	for _, s := range sort {
		dir := "ASC"
		if s.Desc {
			dir = "DESC"
		}
		switch s.Field {
		case "title_sort", "title":
			parts = append(parts, fmt.Sprintf("%s.title_sort_key %s", alias, dir))
		case "created_at":
			parts = append(parts, fmt.Sprintf("%s.created_at %s", alias, dir))
		case "updated_at":
			parts = append(parts, fmt.Sprintf("%s.updated_at %s", alias, dir))
		case "random":
			parts = append(parts, fmt.Sprintf("%s.id %s", alias, dir))
		}
	}
	if len(parts) == 0 {
		return fmt.Sprintf("%s.title_sort_key ASC, %s.id ASC, %s.is_oneshot ASC", alias, alias, alias)
	}
	parts = append(parts, fmt.Sprintf("%s.id ASC, %s.is_oneshot ASC", alias, alias))
	return strings.Join(parts, ", ")
}

func buildSeriesWithStandalonesQuerySpec(pred *LabelPredicate, readablePred *LabelPredicate, userID string, filter storage.SeriesReadFilter) (*guardedQuerySpec, error) {
	args := []any{userID}
	var seriesWhere []string
	var volWhere = []string{
		"NOT EXISTS (SELECT 1 FROM series_memberships sm_st WHERE sm_st.volume_id = v.id)",
	}

	if len(filter.IDs) > 0 {
		args = append(args, filter.IDs)
		p := len(args)
		seriesWhere = append(seriesWhere, fmt.Sprintf("s.id = ANY($%d::text[])", p))
		volWhere = append(volWhere, fmt.Sprintf("v.id = ANY($%d::text[])", p))
	}
	if filter.LibraryID != "" {
		args = append(args, filter.LibraryID)
		p := len(args)
		seriesWhere = append(seriesWhere, fmt.Sprintf("s.library_id = $%d", p))
		volWhere = append(volWhere, fmt.Sprintf("v.library_id = $%d", p))
	}
	if len(filter.LibraryIDs) > 0 {
		args = append(args, filter.LibraryIDs)
		p := len(args)
		seriesWhere = append(seriesWhere, fmt.Sprintf("s.library_id = ANY($%d::text[])", p))
		volWhere = append(volWhere, fmt.Sprintf("v.library_id = ANY($%d::text[])", p))
	}
	if search := strings.TrimSpace(filter.Search); search != "" {
		args = append(args, escapeILIKE(search))
		p := len(args)
		seriesWhere = append(seriesWhere, fmt.Sprintf(
			"(s.title ILIKE $%d ESCAPE '\\' OR COALESCE(s.romaji_title, '') ILIKE $%d ESCAPE '\\' OR COALESCE(s.original_title, '') ILIKE $%d ESCAPE '\\')",
			p, p, p,
		))
		volWhere = append(volWhere, fmt.Sprintf("st_meta.proj_title ILIKE $%d ESCAPE '\\'", p))
	}

	assetFrag, err := pred.AssetFragment("a_sel", len(args)+1)
	if err != nil {
		return nil, fmt.Errorf("building asset label predicate for standalone series projection: %w", err)
	}
	args = append(args, assetFrag.Args...)

	if filter.Filter != nil {
		var err error
		seriesWhere, volWhere, args, err = appendSeriesUnionTypedFilters(pred, readablePred, userID, filter.Filter, seriesWhere, volWhere, args)
		if err != nil {
			return nil, err
		}
	}

	standaloneSelect := fmt.Sprintf(`
		SELECT v.id, v.library_id,
		       st_meta.proj_title AS title,
		       tobiten_normalize_sort_text(st_meta.proj_title) AS title_sort,
		       NULL::text AS reading_kana,
		       NULL::text AS language,
		       NULL::text AS original_title,
		       NULL::text AS romaji_title,
		       NULL::text AS franchise,
		       NULL::text AS edition_name,
		       NULL::text AS publisher,
		       NULL::text AS imprint,
		       'ENDED'::text AS status,
		       v.summary,
		       NULL::text AS age_rating,
		       ARRAY[]::text[] AS genres,
		       ARRAY[]::text[] AS tags,
		       NULL::text AS cover_policy,
		       NULL::text AS cover_volume_id,
		       NULL::text AS cover_image_digest,
		       '{}'::jsonb AS locked_fields,
		       '{}'::jsonb AS external_ids,
		       NULL::int AS total_volumes,
		       CASE WHEN v.release_date IS NOT NULL THEN EXTRACT(YEAR FROM v.release_date)::int ELSE NULL::int END AS release_year,
		       v.created_at, v.updated_at,
		       TRUE AS is_oneshot,
		       CASE WHEN rp_st.completed = TRUE THEN 1::bigint ELSE 0::bigint END AS oneshot_read_count,
		       CASE WHEN rp_st.volume_id IS NOT NULL AND rp_st.completed = FALSE THEN 1::bigint ELSE 0::bigint END AS oneshot_in_progress_count,
		       tobiten_natural_sort_key(st_meta.proj_title) AS title_sort_key
		FROM volumes v
		LEFT JOIN reading_progress rp_st ON rp_st.volume_id = v.id AND rp_st.user_id = $1
		JOIN LATERAL (
			SELECT a_sel.rel_path_display
			FROM media_assets a_sel
			WHERE a_sel.volume_id = v.id
			  AND a_sel.missing_since IS NULL
			  AND a_sel.retired_at IS NULL
			  AND (%s)
			ORDER BY
				%s DESC,
				COALESCE(a_sel.id = NULLIF(v.preferred_asset_id, ''), FALSE) DESC,
				COALESCE(a_sel.id = NULLIF(rp_st.locator->>'asset_id', ''), FALSE) DESC,
				a_sel.created_at ASC,
				a_sel.id ASC
			LIMIT 1
		) a_sel ON TRUE
		CROSS JOIN LATERAL (
			SELECT COALESCE(
				NULLIF(regexp_replace(v.title, '^\s+|\s+$', '', 'g'), ''),
				NULLIF(regexp_replace(regexp_replace(a_sel.rel_path_display, '^.*/', ''), '\.[Cc][Bb][Zz]$', ''), ''),
				'Book ' || COALESCE(v.number::text, '1')
			) AS proj_title
		) st_meta`, assetFrag.SQL, locatorEligibleAssetSQL("a_sel", "d_sel"))

	return &guardedQuerySpec{
		selectFrom: selectSeriesUnionColumns,
		whereParts: seriesWhere,
		args:       args,
		predicates: []predicateClause{{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment}},
		unionBranches: []guardedQuerySpec{
			{
				selectFrom: standaloneSelect,
				whereParts: volWhere,
				predicates: []predicateClause{{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment}},
			},
		},
	}, nil
}

func appendSeriesUnionTypedFilters(
	pred *LabelPredicate,
	readablePred *LabelPredicate,
	userID string,
	expr *domain.FilterExpr,
	seriesWhere []string,
	volWhere []string,
	args []any,
) ([]string, []string, []any, error) {
	serCompiled, err := compileTypedFilter(query.ProjectionSeries, pred, readablePred, userID, expr, len(args)+1)
	if err != nil {
		return nil, nil, nil, err
	}
	seriesWhere = append(seriesWhere, serCompiled.SQL)
	args = append(args, serCompiled.Args...)

	stCompiled, err := compileTypedFilter(query.ProjectionSeriesStandalone, pred, readablePred, userID, expr, len(args)+1)
	if err != nil {
		return nil, nil, nil, err
	}
	volWhere = append(volWhere, stCompiled.SQL)
	args = append(args, stCompiled.Args...)
	return seriesWhere, volWhere, args, nil
}

func buildSeriesQuerySpecWithPredicate(pred *LabelPredicate, readablePred *LabelPredicate, userID string, filter storage.SeriesReadFilter) (*guardedQuerySpec, error) {
	var whereParts []string
	var args []any

	if len(filter.IDs) > 0 {
		args = append(args, filter.IDs)
		whereParts = append(whereParts, fmt.Sprintf("s.id = ANY($%d::text[])", len(args)))
	}
	if filter.LibraryID != "" {
		args = append(args, filter.LibraryID)
		whereParts = append(whereParts, fmt.Sprintf("s.library_id = $%d", len(args)))
	}
	if len(filter.LibraryIDs) > 0 {
		args = append(args, filter.LibraryIDs)
		whereParts = append(whereParts, fmt.Sprintf("s.library_id = ANY($%d::text[])", len(args)))
	}
	if search := strings.TrimSpace(filter.Search); search != "" {
		args = append(args, escapeILIKE(search))
		p := len(args)
		whereParts = append(whereParts, fmt.Sprintf(
			"(s.title ILIKE $%d ESCAPE '\\' OR COALESCE(s.romaji_title, '') ILIKE $%d ESCAPE '\\' OR COALESCE(s.original_title, '') ILIKE $%d ESCAPE '\\')",
			p, p, p,
		))
	}
	if filter.Filter != nil {
		compiled, err := compileTypedFilter(query.ProjectionSeries, pred, readablePred, userID, filter.Filter, len(args)+1)
		if err != nil {
			return nil, err
		}
		whereParts = append(whereParts, compiled.SQL)
		args = append(args, compiled.Args...)
	}

	return &guardedQuerySpec{
		selectFrom: selectSeriesPagedColumns,
		whereParts: whereParts,
		args:       args,
		predicates: []predicateClause{{alias: "s", fragmentFn: (*LabelPredicate).SeriesFragment}},
	}, nil
}

func buildNonRestrictedAssetSQL(pred *LabelPredicate, alias, anyAlias, volAlias string, startIdx int) (string, []any, error) {
	assetFrag, err := pred.AssetFragment(alias, startIdx)
	if err != nil {
		return "", nil, err
	}
	clause := fmt.Sprintf("(EXISTS (SELECT 1 FROM media_assets %s WHERE %s.volume_id = %s.id AND %s.missing_since IS NULL AND %s.retired_at IS NULL AND (%s)) OR NOT EXISTS (SELECT 1 FROM media_assets %s WHERE %s.volume_id = %s.id AND %s.missing_since IS NULL AND %s.retired_at IS NULL))",
		alias, alias, volAlias, alias, alias, assetFrag.SQL,
		anyAlias, anyAlias, volAlias, anyAlias, anyAlias)
	return clause, assetFrag.Args, nil
}

func appendSeriesNumberingJoin(numPred *LabelPredicate, baseSelect string, args []any) (string, []any, error) {
	volChFrag, err := numPred.VolumeFragment("v_ch", len(args)+1)
	if err != nil {
		return "", nil, fmt.Errorf("building volume numbering predicate: %w", err)
	}
	args = append(args, volChFrag.Args...)
	assetChSQL, assetChArgs, err := buildNonRestrictedAssetSQL(numPred, "a_ch", "a_ch_any", "v_ch", len(args)+1)
	if err != nil {
		return "", nil, fmt.Errorf("building asset numbering predicate: %w", err)
	}
	args = append(args, assetChArgs...)
	volRkFrag, err := numPred.VolumeFragment("v_rk", len(args)+1)
	if err != nil {
		return "", nil, fmt.Errorf("building volume rank predicate: %w", err)
	}
	args = append(args, volRkFrag.Args...)
	assetRkSQL, assetRkArgs, err := buildNonRestrictedAssetSQL(numPred, "a_rk", "a_rk_any", "v_rk", len(args)+1)
	if err != nil {
		return "", nil, fmt.Errorf("building asset rank predicate: %w", err)
	}
	args = append(args, assetRkArgs...)
	joined := baseSelect + fmt.Sprintf(` LEFT JOIN LATERAL (
		SELECT agg.is_mixed,
		       agg.min_ch_pos,
		       agg.unknown_count,
		       `+unknownRangeBandCapacitySQL+` AS band_capacity
		FROM (
			SELECT COALESCE(BOOL_OR(v_ch.kind = 'CHAPTER'), FALSE) AS is_mixed,
			       MIN(COALESCE(sm_ch.position, v_ch.number, 0)) FILTER (WHERE v_ch.kind = 'CHAPTER') AS min_ch_pos,
			       COUNT(*) FILTER (WHERE v_ch.kind <> 'CHAPTER' AND (v_ch.chapter_start IS NULL OR v_ch.chapter_end IS NULL OR v_ch.chapter_range_source IS NULL))::int AS unknown_count
			FROM series_memberships sm_ch
			JOIN volumes v_ch ON v_ch.id = sm_ch.volume_id
			WHERE sm_ch.series_id = sm_f.series_id
			  AND sm_ch.is_primary = TRUE
			  AND (%s)
			  AND %s
		) agg
	) sn_f ON (sm_f.series_id IS NOT NULL AND s_f.id IS NOT NULL)
	LEFT JOIN LATERAL (
		SELECT (COUNT(*)::int + 1) AS rk
		FROM series_memberships sm_rk
		JOIN volumes v_rk ON v_rk.id = sm_rk.volume_id
		WHERE sm_rk.series_id = sm_f.series_id
		  AND sm_rk.is_primary = TRUE
		  AND v_rk.kind <> 'CHAPTER'
		  AND (v_rk.chapter_start IS NULL OR v_rk.chapter_end IS NULL OR v_rk.chapter_range_source IS NULL)
		  AND (%s)
		  AND %s
		  AND (
		      COALESCE(sm_rk.position, v_rk.number, 0) < COALESCE(sm_f.position, v.number, 0)
		      OR (COALESCE(sm_rk.position, v_rk.number, 0) = COALESCE(sm_f.position, v.number, 0) AND v_rk.id < v.id)
		  )
	) sn_rk ON (COALESCE(sn_f.is_mixed, FALSE) AND v.kind <> 'CHAPTER' AND (v.chapter_start IS NULL OR v.chapter_end IS NULL OR v.chapter_range_source IS NULL))`,
		volChFrag.SQL, assetChSQL, volRkFrag.SQL, assetRkSQL)
	return joined, args, nil
}

func appendVolumeSeriesFilterJoin(
	pred *LabelPredicate,
	numPred *LabelPredicate,
	baseSelect string,
	filter storage.VolumeReadFilter,
	args []any,
	whereParts []string,
	predicates []predicateClause,
	withSeriesNumbering bool,
) (string, []any, []string, []predicateClause, error) {
	if numPred == nil {
		numPred = pred
	}
	if filter.SeriesID != "" {
		baseSelect += " JOIN series_memberships sm_f ON sm_f.volume_id = v.id JOIN series s_f ON s_f.id = sm_f.series_id"
		if withSeriesNumbering {
			var err error
			baseSelect, args, err = appendSeriesNumberingJoin(numPred, baseSelect, args)
			if err != nil {
				return "", nil, nil, nil, err
			}
		}
		args = append(args, filter.SeriesID)
		whereParts = append(whereParts, fmt.Sprintf("sm_f.series_id = $%d", len(args)))
		if filter.PrimaryMembershipOnly {
			whereParts = append(whereParts, "sm_f.is_primary = TRUE")
		}
		// Guard the series membership join so hidden series cannot be enumerated via cross-series volumes.
		predicates = append(predicates, predicateClause{alias: "s_f", fragmentFn: (*LabelPredicate).SeriesFragment})
		return baseSelect, args, whereParts, predicates, nil
	}
	if !withSeriesNumbering {
		return baseSelect, args, whereParts, predicates, nil
	}
	serFrag, err := pred.SeriesFragment("s_f", len(args)+1)
	if err != nil {
		return "", nil, nil, nil, fmt.Errorf("building primary series sort predicate: %w", err)
	}
	args = append(args, serFrag.Args...)
	// Use LEFT JOIN so standalone books and books whose primary series is restricted stay visible
	// on /books and /books/list while sorting by authorized primary-series numberSort.
	baseSelect += fmt.Sprintf(" LEFT JOIN series_memberships sm_f ON sm_f.volume_id = v.id AND sm_f.is_primary = TRUE LEFT JOIN series s_f ON s_f.id = sm_f.series_id AND (%s)", serFrag.SQL)
	baseSelect, args, err = appendSeriesNumberingJoin(numPred, baseSelect, args)
	if err != nil {
		return "", nil, nil, nil, err
	}
	return baseSelect, args, whereParts, predicates, nil
}

func buildVolumeQuerySpecWithPredicate(pred *LabelPredicate, numPred *LabelPredicate, userID string, baseSelect string, filter storage.VolumeReadFilter, orderBy string, withPagination bool, withSeriesNumbering bool) (*guardedQuerySpec, error) {
	var whereParts []string
	var args []any
	predicates := []predicateClause{{alias: "v", fragmentFn: (*LabelPredicate).VolumeFragment}}

	var err error
	baseSelect, args, whereParts, predicates, err = appendVolumeSeriesFilterJoin(pred, numPred, baseSelect, filter, args, whereParts, predicates, withSeriesNumbering)
	if err != nil {
		return nil, err
	}
	if len(filter.IDs) > 0 {
		args = append(args, filter.IDs)
		whereParts = append(whereParts, fmt.Sprintf("v.id = ANY($%d::text[])", len(args)))
	}
	if filter.LibraryID != "" {
		args = append(args, filter.LibraryID)
		whereParts = append(whereParts, fmt.Sprintf("v.library_id = $%d", len(args)))
	}
	if len(filter.LibraryIDs) > 0 {
		args = append(args, filter.LibraryIDs)
		whereParts = append(whereParts, fmt.Sprintf("v.library_id = ANY($%d::text[])", len(args)))
	}
	if search := strings.TrimSpace(filter.Search); search != "" {
		args = append(args, escapeILIKE(search))
		p := len(args)
		if filter.IncludeSeriesTitleSearch {
			serFrag, err := pred.SeriesFragment("s_src", len(args)+1)
			if err != nil {
				return nil, fmt.Errorf("building series search predicate: %w", err)
			}
			args = append(args, serFrag.Args...)
			whereParts = append(whereParts, fmt.Sprintf(
				"(COALESCE(v.title, '') ILIKE $%d ESCAPE '\\' OR EXISTS (SELECT 1 FROM series_memberships sm_src JOIN series s_src ON s_src.id = sm_src.series_id WHERE sm_src.volume_id = v.id AND sm_src.is_primary = TRUE AND (%s) AND (s_src.title ILIKE $%d ESCAPE '\\' OR COALESCE(s_src.romaji_title, '') ILIKE $%d ESCAPE '\\' OR COALESCE(s_src.original_title, '') ILIKE $%d ESCAPE '\\')))",
				p, serFrag.SQL, p, p, p,
			))
		} else {
			whereParts = append(whereParts, fmt.Sprintf("COALESCE(v.title, '') ILIKE $%d ESCAPE '\\'", p))
		}
	}
	if filter.ExcludeMissing {
		assetFrag, err := pred.AssetFragment("a_ex", len(args)+1)
		if err != nil {
			return nil, fmt.Errorf("building asset visibility predicate: %w", err)
		}
		args = append(args, assetFrag.Args...)
		whereParts = append(whereParts, fmt.Sprintf(
			"EXISTS (SELECT 1 FROM media_assets a_ex WHERE a_ex.volume_id = v.id AND a_ex.missing_since IS NULL AND a_ex.retired_at IS NULL AND (%s))",
			assetFrag.SQL,
		))
	}
	if filter.OnlyMissing {
		// Truly missing volumes have zero available manifestations across all assets,
		// so volumes whose only files are restricted are never exposed as missing substitutes (KOMGA-ADAPTER §4).
		whereParts = append(whereParts,
			"NOT EXISTS (SELECT 1 FROM media_assets a_ms WHERE a_ms.volume_id = v.id AND a_ms.missing_since IS NULL AND a_ms.retired_at IS NULL)",
		)
	}
	if filter.ExcludeRestrictedOnly {
		// Match Komga's direct book-detail visibility rule: include volumes with at least one
		// authorized available asset, or truly missing volumes with zero available assets,
		// while hiding volumes whose only available manifestations are restricted/trashed (KOMGA-ADAPTER §4).
		assetFrag, err := pred.AssetFragment("a_vis", len(args)+1)
		if err != nil {
			return nil, fmt.Errorf("building asset visibility predicate: %w", err)
		}
		args = append(args, assetFrag.Args...)
		whereParts = append(whereParts, fmt.Sprintf(
			"(EXISTS (SELECT 1 FROM media_assets a_vis WHERE a_vis.volume_id = v.id AND a_vis.missing_since IS NULL AND a_vis.retired_at IS NULL AND (%s)) OR NOT EXISTS (SELECT 1 FROM media_assets a_any WHERE a_any.volume_id = v.id AND a_any.missing_since IS NULL AND a_any.retired_at IS NULL))",
			assetFrag.SQL,
		))
	}
	if filter.Filter != nil {
		compiled, err := compileTypedFilter(query.ProjectionVolume, pred, numPred, userID, filter.Filter, len(args)+1)
		if err != nil {
			return nil, err
		}
		whereParts = append(whereParts, compiled.SQL)
		args = append(args, compiled.Args...)
	}

	spec := &guardedQuerySpec{
		selectFrom: baseSelect,
		whereParts: whereParts,
		args:       args,
		predicates: predicates,
		orderBy:    orderBy,
	}
	if withPagination {
		spec.limit = filter.Limit
		spec.offset = filter.Offset
	}
	return spec, nil
}

func buildProgressQuerySpec(selectFrom, userID string, filter storage.ReadingProgressReadFilter, orderBy string, withPagination bool) guardedQuerySpec {
	args := []any{userID}
	whereParts := []string{"rp.user_id = $1"}

	if filter.Completed != nil {
		args = append(args, *filter.Completed)
		whereParts = append(whereParts, fmt.Sprintf("rp.completed = $%d", len(args)))
	}

	spec := guardedQuerySpec{
		selectFrom: selectFrom,
		whereParts: whereParts,
		args:       args,
		predicates: []predicateClause{{alias: "rp", fragmentFn: (*LabelPredicate).ReadingProgressFragment}},
		orderBy:    orderBy,
	}
	if withPagination {
		spec.limit = filter.Limit
		spec.offset = filter.Offset
	}
	return spec
}

func buildDomainSeriesFromScanned(
	s *domain.Series,
	status string,
	coverPolicy *string,
	lockedBytes []byte,
	externalBytes []byte,
	totalVolumes pgtype.Int4,
	releaseYear pgtype.Int4,
) error {
	s.Status = domain.SeriesStatus(status)
	if coverPolicy != nil {
		cp := domain.CoverPolicy(*coverPolicy)
		s.CoverPolicy = &cp
	}
	if totalVolumes.Valid {
		tv := int(totalVolumes.Int32)
		s.TotalVolumes = &tv
	}
	if releaseYear.Valid {
		ry := int(releaseYear.Int32)
		s.ReleaseYear = &ry
	}
	var err error
	s.LockedFields, err = decodeFieldLocks(lockedBytes)
	if err != nil {
		return fmt.Errorf("decoding series locked_fields: %w", err)
	}
	s.ExternalIDs, err = decodeJSONMap(externalBytes)
	if err != nil {
		return fmt.Errorf("decoding series external_ids: %w", err)
	}
	if s.Genres == nil {
		s.Genres = []string{}
	}
	if s.Tags == nil {
		s.Tags = []string{}
	}
	return nil
}

func scanSeriesRow(row pgx.Row) (*domain.Series, error) {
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
	return &s, nil
}

func scanSeriesPagedRow(row pgx.Row) (int64, bool, *domain.Series, error) {
	var (
		totalCount    int64
		hasRow        bool
		id            *string
		libraryID     *string
		title         *string
		titleSort     *string
		status        *string
		createdAt     *time.Time
		updatedAt     *time.Time
		s             domain.Series
		coverPolicy   *string
		lockedBytes   []byte
		externalBytes []byte
		totalVolumes  pgtype.Int4
		releaseYear   pgtype.Int4
	)
	err := row.Scan(
		&totalCount,
		&hasRow,
		&id,
		&libraryID,
		&title,
		&titleSort,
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
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		return 0, false, nil, mapPgError(err)
	}
	if !hasRow {
		return totalCount, false, nil, nil
	}
	if id == nil || libraryID == nil || title == nil || titleSort == nil || status == nil || createdAt == nil || updatedAt == nil {
		return 0, false, nil, errors.New("paged series row missing required series metadata")
	}
	s.ID = *id
	s.LibraryID = *libraryID
	s.Title = *title
	s.TitleSort = *titleSort
	s.CreatedAt = *createdAt
	s.UpdatedAt = *updatedAt
	if err := buildDomainSeriesFromScanned(&s, *status, coverPolicy, lockedBytes, externalBytes, totalVolumes, releaseYear); err != nil {
		return 0, false, nil, err
	}
	return totalCount, true, &s, nil
}

func scanSeriesUnionPagedRow(row pgx.Row) (int64, bool, *domain.Series, error) {
	var (
		totalCount       int64
		hasRow           bool
		id               *string
		libraryID        *string
		title            *string
		titleSort        *string
		status           *string
		createdAt        *time.Time
		updatedAt        *time.Time
		isOneshot        *bool
		oneshotReadCnt   *int64
		oneshotInProgCnt *int64
		s                domain.Series
		coverPolicy      *string
		lockedBytes      []byte
		externalBytes    []byte
		totalVolumes     pgtype.Int4
		releaseYear      pgtype.Int4
	)
	err := row.Scan(
		&totalCount,
		&hasRow,
		&id,
		&libraryID,
		&title,
		&titleSort,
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
		&createdAt,
		&updatedAt,
		&isOneshot,
		&oneshotReadCnt,
		&oneshotInProgCnt,
	)
	if err != nil {
		return 0, false, nil, mapPgError(err)
	}
	if !hasRow {
		return totalCount, false, nil, nil
	}
	if id == nil || libraryID == nil || title == nil || titleSort == nil || status == nil || createdAt == nil || updatedAt == nil {
		return 0, false, nil, errors.New("paged series row missing required series metadata")
	}
	s.ID = *id
	s.LibraryID = *libraryID
	s.Title = *title
	s.TitleSort = *titleSort
	s.CreatedAt = *createdAt
	s.UpdatedAt = *updatedAt
	if isOneshot != nil && *isOneshot {
		s.Oneshot = true
		s.OneshotRead = oneshotReadCnt != nil && *oneshotReadCnt > 0
		s.OneshotInProgress = !s.OneshotRead && oneshotInProgCnt != nil && *oneshotInProgCnt > 0
	}
	if err := buildDomainSeriesFromScanned(&s, *status, coverPolicy, lockedBytes, externalBytes, totalVolumes, releaseYear); err != nil {
		return 0, false, nil, err
	}
	return totalCount, true, &s, nil
}

func buildDomainVolumeFromScanned(
	v *domain.Volume,
	kind string,
	number pgtype.Float8,
	chapterStart pgtype.Float8,
	chapterEnd pgtype.Float8,
	chapterRangeSource *string,
	releaseDate pgtype.Date,
	pageCount int32,
	externalBytes []byte,
	lockedBytes []byte,
) error {
	v.Kind = domain.VolumeKind(kind)
	if number.Valid {
		n := number.Float64
		v.Number = &n
	}
	if chapterStart.Valid {
		cs := chapterStart.Float64
		v.ChapterStart = &cs
	}
	if chapterEnd.Valid {
		ce := chapterEnd.Float64
		v.ChapterEnd = &ce
	}
	if chapterRangeSource != nil {
		crs := domain.ChapterRangeSource(*chapterRangeSource)
		v.ChapterRangeSource = &crs
	}
	if releaseDate.Valid {
		rd := releaseDate.Time
		v.ReleaseDate = &rd
	}
	v.PageCount = int(pageCount)
	var err error
	v.ExternalIDs, err = decodeJSONMap(externalBytes)
	if err != nil {
		return fmt.Errorf("decoding volume external_ids: %w", err)
	}
	v.LockedFields, err = decodeFieldLocks(lockedBytes)
	if err != nil {
		return fmt.Errorf("decoding volume locked_fields: %w", err)
	}
	return nil
}

func scanVolumeRow(row pgx.Row) (*domain.Volume, error) {
	var (
		v                  domain.Volume
		kind               string
		number             pgtype.Float8
		chapterStart       pgtype.Float8
		chapterEnd         pgtype.Float8
		chapterRangeSource *string
		releaseDate        pgtype.Date
		pageCount          int32
		externalBytes      []byte
		lockedBytes        []byte
	)
	err := row.Scan(
		&v.ID,
		&v.LibraryID,
		&kind,
		&number,
		&chapterStart,
		&chapterEnd,
		&chapterRangeSource,
		&v.Title,
		&v.TitleSort,
		&v.Summary,
		&releaseDate,
		&pageCount,
		&v.PreferredAssetID,
		&externalBytes,
		&lockedBytes,
		&v.CreatedAt,
		&v.UpdatedAt,
	)
	if err != nil {
		return nil, mapPgError(err)
	}
	if err := buildDomainVolumeFromScanned(&v, kind, number, chapterStart, chapterEnd, chapterRangeSource, releaseDate, pageCount, externalBytes, lockedBytes); err != nil {
		return nil, err
	}
	return &v, nil
}

func scanVolumePagedRow(row pgx.Row) (int64, bool, *domain.Volume, error) {
	var (
		totalCount         int64
		hasRow             bool
		id                 *string
		libraryID          *string
		kind               *string
		number             pgtype.Float8
		chapterStart       pgtype.Float8
		chapterEnd         pgtype.Float8
		chapterRangeSource *string
		releaseDate        pgtype.Date
		pageCount          *int32
		externalBytes      []byte
		lockedBytes        []byte
		createdAt          *time.Time
		updatedAt          *time.Time
		membershipPos      pgtype.Float8
		derivedNumberSort  pgtype.Float8
		v                  domain.Volume
	)
	err := row.Scan(
		&totalCount,
		&hasRow,
		&id,
		&libraryID,
		&kind,
		&number,
		&chapterStart,
		&chapterEnd,
		&chapterRangeSource,
		&v.Title,
		&v.TitleSort,
		&v.Summary,
		&releaseDate,
		&pageCount,
		&v.PreferredAssetID,
		&externalBytes,
		&lockedBytes,
		&createdAt,
		&updatedAt,
		&membershipPos,
		&derivedNumberSort,
	)
	if err != nil {
		return 0, false, nil, mapPgError(err)
	}
	if !hasRow {
		return totalCount, false, nil, nil
	}
	if id == nil || libraryID == nil || kind == nil || pageCount == nil || createdAt == nil || updatedAt == nil {
		return 0, false, nil, errors.New("paged volume row missing required volume metadata")
	}
	v.ID = *id
	v.LibraryID = *libraryID
	v.CreatedAt = *createdAt
	v.UpdatedAt = *updatedAt
	if err := buildDomainVolumeFromScanned(&v, *kind, number, chapterStart, chapterEnd, chapterRangeSource, releaseDate, *pageCount, externalBytes, lockedBytes); err != nil {
		return 0, false, nil, err
	}
	return totalCount, true, &v, nil
}

func scanSeriesMembershipRow(row pgx.Row) (domain.SeriesMembership, error) {
	var (
		m           domain.SeriesMembership
		kind        string
		position    pgtype.Float8
		source      string
		lockedBytes []byte
	)
	err := row.Scan(
		&m.VolumeID,
		&m.SeriesID,
		&m.IsPrimary,
		&kind,
		&position,
		&source,
		&lockedBytes,
	)
	if err != nil {
		return domain.SeriesMembership{}, mapPgError(err)
	}
	m.Kind = domain.MembershipKind(kind)
	if position.Valid {
		p := position.Float64
		m.Position = &p
	}
	m.Source = domain.MembershipSource(source)
	m.LockedFields, err = decodeFieldLocks(lockedBytes)
	if err != nil {
		return domain.SeriesMembership{}, fmt.Errorf("decoding series_membership locked_fields: %w", err)
	}
	return m, nil
}

func scanAssetRow(row pgx.Row) (*domain.MediaAsset, error) {
	var (
		a                domain.MediaAsset
		format           string
		pageCount        int32
		coverPageIndex   int32
		suppressed       []int32
		diagnosticsBytes []byte
	)
	err := row.Scan(
		&a.ID,
		&a.VolumeID,
		&a.LibraryRootID,
		&a.RelPathBytes,
		&a.RelPathDisplay,
		&a.RelPathMatch,
		&a.FileSize,
		&a.FileMtime,
		&format,
		&pageCount,
		&coverPageIndex,
		&suppressed,
		&diagnosticsBytes,
		&a.MissingSince,
		&a.RetiredAt,
		&a.CreatedAt,
		&a.UpdatedAt,
	)
	if err != nil {
		return nil, mapPgError(err)
	}
	a.Format = domain.MediaFormat(format)
	a.PageCount = int(pageCount)
	a.CoverPageIndex = int(coverPageIndex)
	a.SuppressedPages = int32SliceToInt(suppressed)
	a.Diagnostics, err = decodeAssetDiagnostics(diagnosticsBytes)
	if err != nil {
		return nil, fmt.Errorf("decoding asset diagnostics: %w", err)
	}
	return &a, nil
}

func scanAuthorizedAssetFileRow(row pgx.Row) (*storage.AuthorizedAssetFile, error) {
	var (
		f              storage.AuthorizedAssetFile
		format         string
		digestKind     string
		digest         string
		pageCount      int32
		coverPageIndex int32
		suppressed     []int32
	)
	err := row.Scan(
		&f.AssetID,
		&f.VolumeID,
		&f.LibraryID,
		&f.LibraryRootID,
		&f.RootPathBytes,
		&f.RootPathDisplay,
		&f.RootState,
		&f.RelPathBytes,
		&f.RelPathDisplay,
		&f.FileSize,
		&format,
		&digestKind,
		&digest,
		&pageCount,
		&coverPageIndex,
		&suppressed,
		&f.MissingSince,
		&f.RetiredAt,
	)
	if err != nil {
		return nil, mapPgError(err)
	}
	f.Format = domain.MediaFormat(format)
	f.DigestKind = domain.DigestKind(digestKind)
	f.Digest = digest
	f.PageCount = int(pageCount)
	f.CoverPageIndex = int(coverPageIndex)
	f.SuppressedPages = int32SliceToInt(suppressed)
	return &f, nil
}

func scanReadingProgressRow(row pgx.Row) (*domain.ReadingProgress, error) {
	var (
		rp           domain.ReadingProgress
		locatorBytes []byte
		totalProg    float32
	)
	err := row.Scan(
		&rp.UserID,
		&rp.VolumeID,
		&locatorBytes,
		&totalProg,
		&rp.Device,
		&rp.Source,
		&rp.Completed,
		&rp.UpdatedAt,
	)
	if err != nil {
		return nil, mapPgError(err)
	}
	if len(locatorBytes) > 0 && string(locatorBytes) != "null" {
		if err := json.Unmarshal(locatorBytes, &rp.Locator); err != nil {
			return nil, fmt.Errorf("decoding reading_progress locator: %w", err)
		}
	}
	rp.TotalProgression = float64(totalProg)
	return &rp, nil
}

func decodeFieldLocks(raw []byte) (domain.FieldLocks, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return domain.FieldLocks{}, nil
	}
	var out domain.FieldLocks
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if out == nil {
		out = domain.FieldLocks{}
	}
	return out, nil
}

func decodeJSONMap(raw []byte) (map[string]any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return map[string]any{}, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected trailing data in JSON map")
	}
	if out == nil {
		out = map[string]any{}
	}
	return out, nil
}

func decodeAssetDiagnostics(raw []byte) (domain.AssetDiagnostics, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return domain.AssetDiagnostics{}, nil
	}
	var out domain.AssetDiagnostics
	if err := json.Unmarshal(raw, &out); err != nil {
		return domain.AssetDiagnostics{}, err
	}
	return out, nil
}

func int32SliceToInt(in []int32) []int {
	if len(in) == 0 {
		return []int{}
	}
	out := make([]int, len(in))
	for i, v := range in {
		out[i] = int(v)
	}
	return out
}

func scanFolderBrowseRow(row pgx.Row) (int64, bool, *storage.FolderEntry, error) {
	var (
		totalCount     int64
		hasRow         bool
		isFolder       *bool
		childNameBytes []byte
		relPathBytes   []byte
		assetID        *string
		volumeID       *string
		libraryRootID  *string
		fileSize       *int64
		format         *string
		pageCount      *int32
	)
	err := row.Scan(
		&totalCount,
		&hasRow,
		&isFolder,
		&childNameBytes,
		&relPathBytes,
		&assetID,
		&volumeID,
		&libraryRootID,
		&fileSize,
		&format,
		&pageCount,
	)
	if err != nil {
		return 0, false, nil, mapPgError(err)
	}
	if !hasRow {
		return totalCount, false, nil, nil
	}
	if isFolder == nil {
		return 0, false, nil, errors.New("folder entry row missing is_folder")
	}

	entry := &storage.FolderEntry{
		Name:    domain.NewPathIdentity(childNameBytes),
		RelPath: domain.NewPathIdentity(relPathBytes),
	}
	if *isFolder {
		entry.Kind = storage.FolderEntryKindFolder
		return totalCount, true, entry, nil
	}
	if assetID == nil || volumeID == nil || libraryRootID == nil || fileSize == nil || format == nil || pageCount == nil {
		return 0, false, nil, errors.New("folder file entry missing required asset metadata")
	}
	entry.Kind = storage.FolderEntryKindFile
	entry.AssetID = *assetID
	entry.VolumeID = *volumeID
	entry.LibraryRootID = *libraryRootID
	entry.FileSize = *fileSize
	entry.Format = domain.MediaFormat(*format)
	entry.PageCount = int(*pageCount)
	return totalCount, true, entry, nil
}
