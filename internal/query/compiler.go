// Package query compiles validated, bounded domain filter expressions into
// parameterized PostgreSQL WHERE clauses using closed static field mappings.
package query

import (
	"fmt"
	"slices"
	"strings"

	"github.com/inexcession/tobiten/internal/domain"
)

// ProjectionKind identifies the trusted static SQL row shape targeted by Compile.
type ProjectionKind uint8

const (
	// ProjectionSeries targets the concrete series table aliased as "s".
	ProjectionSeries ProjectionKind = iota + 1
	// ProjectionSeriesStandalone targets standalone volumes projected into the series union shape
	// (volumes aliased as "v", projected display title aliased as "st_meta.proj_title").
	ProjectionSeriesStandalone
	// ProjectionVolume targets the concrete volumes table aliased as "v".
	ProjectionVolume
)

// Target returns the domain.QueryTarget corresponding to p.
func (p ProjectionKind) Target() (domain.QueryTarget, error) {
	switch p {
	case ProjectionSeries, ProjectionSeriesStandalone:
		return domain.QueryTargetSeries, nil
	case ProjectionVolume:
		return domain.QueryTargetVolume, nil
	default:
		return "", fmt.Errorf("%w: unsupported projection kind %d", domain.ErrInvalidQuery, p)
	}
}

// ParamAllocator issues contiguous PostgreSQL positional placeholders starting
// from a caller-provided index so compiled filters compose cleanly with existing
// base and guard arguments.
type ParamAllocator struct {
	next int
	args []any
}

// NewParamAllocator initializes a ParamAllocator whose first placeholder is $start.
func NewParamAllocator(start int) (*ParamAllocator, error) {
	if start < 1 {
		return nil, fmt.Errorf("%w: startParam must be >= 1, got %d", domain.ErrInvalidQuery, start)
	}
	return &ParamAllocator{next: start}, nil
}

// Next records val and returns its positional placeholder (e.g. "$3").
func (a *ParamAllocator) Next(val any) string {
	idx := a.next
	a.next++
	a.args = append(a.args, val)
	return fmt.Sprintf("$%d", idx)
}

// NextIndex returns the next positional placeholder index that will be allocated.
func (a *ParamAllocator) NextIndex() int {
	return a.next
}

// AppendArgs appends pre-numbered arguments corresponding to placeholders issued externally
// (for example, by repository LabelPredicate fragments initialized at NextIndex()).
func (a *ParamAllocator) AppendArgs(args ...any) {
	a.next += len(args)
	a.args = append(a.args, args...)
}

// Args returns a defensive copy of all allocated positional arguments.
func (a *ParamAllocator) Args() []any {
	return slices.Clone(a.args)
}

// RelationResolver is implemented by the storage layer to emit authorized SQL
// predicates for relationship, membership, label, availability, and read-status leaves.
type RelationResolver interface {
	CompileRelationLeaf(proj ProjectionKind, leaf domain.FilterLeaf, alloc *ParamAllocator) (string, error)
}

// CompiledFilter holds a parameterized PostgreSQL boolean expression and its ordered args.
type CompiledFilter struct {
	SQL  string
	Args []any
}

// Compile validates expr against proj's target and iteratively compiles it into
// a fully parenthesized, parameterized PostgreSQL WHERE expression starting at $startParam.
// A nil expr returns an empty CompiledFilter with nil error.
func Compile(proj ProjectionKind, expr *domain.FilterExpr, startParam int, resolver RelationResolver) (CompiledFilter, error) {
	target, err := proj.Target()
	if err != nil {
		return CompiledFilter{}, err
	}
	if startParam < 1 {
		return CompiledFilter{}, fmt.Errorf("%w: startParam must be >= 1, got %d", domain.ErrInvalidQuery, startParam)
	}
	if expr == nil {
		return CompiledFilter{}, nil
	}
	if err := domain.ValidateFilterExpr(target, expr); err != nil {
		return CompiledFilter{}, err
	}

	alloc, err := NewParamAllocator(startParam)
	if err != nil {
		return CompiledFilter{}, err
	}

	sql, err := compileIterative(proj, target, expr, alloc, resolver)
	if err != nil {
		return CompiledFilter{}, err
	}
	return CompiledFilter{
		SQL:  sql,
		Args: alloc.Args(),
	}, nil
}

func compileIterative(
	proj ProjectionKind,
	target domain.QueryTarget,
	root *domain.FilterExpr,
	alloc *ParamAllocator,
	resolver RelationResolver,
) (string, error) {
	type frame struct {
		node     *domain.FilterExpr
		expanded bool
		count    int
	}

	stack := []frame{{node: root}}
	var results []string

	for len(stack) > 0 {
		idx := len(stack) - 1
		f := stack[idx]

		if f.expanded {
			stack = stack[:idx]
			switch f.node.Kind {
			case domain.FilterExprAnd:
				start := len(results) - f.count
				parts := results[start:]
				combined := "(" + strings.Join(parts, " AND ") + ")"
				results = append(results[:start], combined)
			case domain.FilterExprOr:
				start := len(results) - f.count
				parts := results[start:]
				combined := "(" + strings.Join(parts, " OR ") + ")"
				results = append(results[:start], combined)
			case domain.FilterExprNot:
				child := results[len(results)-1]
				results[len(results)-1] = "(NOT " + child + ")"
			default:
				return "", fmt.Errorf("%w: unexpected expanded node kind %q", domain.ErrInvalidQuery, f.node.Kind)
			}
			continue
		}

		switch f.node.Kind {
		case domain.FilterExprAnd, domain.FilterExprOr:
			stack[idx].expanded = true
			stack[idx].count = len(f.node.Children)
			// Push children in reverse order so positional placeholders allocate strictly left-to-right.
			for i := len(f.node.Children) - 1; i >= 0; i-- {
				stack = append(stack, frame{node: f.node.Children[i]})
			}
		case domain.FilterExprNot:
			stack[idx].expanded = true
			stack[idx].count = 1
			stack = append(stack, frame{node: f.node.Not})
		case domain.FilterExprLeaf:
			stack = stack[:idx]
			leafSQL, err := compileLeaf(proj, target, *f.node.Leaf, alloc, resolver)
			if err != nil {
				return "", err
			}
			results = append(results, "("+leafSQL+")")
		default:
			return "", fmt.Errorf("%w: unknown filter expression kind %q", domain.ErrInvalidQuery, f.node.Kind)
		}
	}

	if len(results) != 1 {
		return "", fmt.Errorf("%w: compiler produced %d root expressions", domain.ErrInvalidQuery, len(results))
	}
	return results[0], nil
}

func compileLeaf(
	proj ProjectionKind,
	target domain.QueryTarget,
	leaf domain.FilterLeaf,
	alloc *ParamAllocator,
	resolver RelationResolver,
) (string, error) {
	spec, ok := domain.LookupQueryFieldSpec(target, leaf.Field)
	if !ok {
		return "", fmt.Errorf("%w: field %q unsupported for target %q", domain.ErrInvalidQuery, leaf.Field, target)
	}

	switch spec.Category {
	case domain.FieldCategoryRelation:
		if resolver == nil {
			return "", fmt.Errorf("%w: relation resolver is required for field %q", domain.ErrInvalidQuery, leaf.Field)
		}
		frag, err := resolver.CompileRelationLeaf(proj, leaf, alloc)
		if err != nil {
			return "", err
		}
		if strings.TrimSpace(frag) == "" {
			return "", fmt.Errorf("%w: relation resolver returned empty SQL for field %q", domain.ErrInvalidQuery, leaf.Field)
		}
		return frag, nil
	case domain.FieldCategoryArray:
		col, err := lookupArrayColumn(proj, spec.Canonical)
		if err != nil {
			return "", err
		}
		return compileArrayLeaf(col, leaf, alloc)
	case domain.FieldCategoryScalar:
		col, err := lookupScalarColumn(proj, spec.Canonical)
		if err != nil {
			return "", err
		}
		return compileScalarLeaf(col, spec.ScalarKind, leaf, alloc)
	default:
		return "", fmt.Errorf("%w: unknown field category for %q", domain.ErrInvalidQuery, leaf.Field)
	}
}

var scalarColumnsByProjection = map[ProjectionKind]map[domain.QueryField]string{
	ProjectionSeries: {
		domain.FieldID:            "s.id",
		domain.FieldLibraryID:     "s.library_id",
		domain.FieldTitle:         "s.title",
		domain.FieldTitleSort:     "s.title_sort",
		domain.FieldSummary:       "s.summary",
		domain.FieldLanguage:      "s.language",
		domain.FieldOriginalTitle: "s.original_title",
		domain.FieldRomajiTitle:   "s.romaji_title",
		domain.FieldPublisher:     "s.publisher",
		domain.FieldImprint:       "s.imprint",
		domain.FieldFranchise:     "s.franchise",
		domain.FieldEditionName:   "s.edition_name",
		domain.FieldAgeRating:     "s.age_rating",
		domain.FieldStatus:        "s.status",
		domain.FieldCreatedAt:     "s.created_at",
		domain.FieldUpdatedAt:     "s.updated_at",
		domain.FieldReleaseYear:   "s.release_year",
		domain.FieldTotalVolumes:  "s.total_volumes",
	},
	ProjectionSeriesStandalone: {
		domain.FieldID:            "v.id",
		domain.FieldLibraryID:     "v.library_id",
		domain.FieldTitle:         "st_meta.proj_title",
		domain.FieldTitleSort:     "tobiten_normalize_sort_text(st_meta.proj_title)",
		domain.FieldSummary:       "v.summary",
		domain.FieldLanguage:      "NULL::text",
		domain.FieldOriginalTitle: "NULL::text",
		domain.FieldRomajiTitle:   "NULL::text",
		domain.FieldPublisher:     "NULL::text",
		domain.FieldImprint:       "NULL::text",
		domain.FieldFranchise:     "NULL::text",
		domain.FieldEditionName:   "NULL::text",
		domain.FieldAgeRating:     "NULL::text",
		domain.FieldStatus:        "'ENDED'::text",
		domain.FieldCreatedAt:     "v.created_at",
		domain.FieldUpdatedAt:     "v.updated_at",
		domain.FieldReleaseYear:   "CASE WHEN v.release_date IS NOT NULL THEN EXTRACT(YEAR FROM v.release_date)::int ELSE NULL::int END",
		domain.FieldTotalVolumes:  "NULL::int",
	},
	ProjectionVolume: {
		domain.FieldID:          "v.id",
		domain.FieldLibraryID:   "v.library_id",
		domain.FieldTitle:       "v.title",
		domain.FieldTitleSort:   "CASE WHEN v.title_sort IS NOT NULL AND tobiten_normalize_sort_text(v.title_sort) <> '' THEN v.title_sort ELSE v.title END",
		domain.FieldSummary:     "v.summary",
		domain.FieldKind:        "v.kind",
		domain.FieldCreatedAt:   "v.created_at",
		domain.FieldUpdatedAt:   "v.updated_at",
		domain.FieldReleaseDate: "v.release_date",
		domain.FieldNumber:      "v.number",
		domain.FieldPageCount:   "v.page_count",
	},
}

func lookupScalarColumn(proj ProjectionKind, field domain.QueryField) (string, error) {
	if cols, ok := scalarColumnsByProjection[proj]; ok {
		if col, found := cols[field]; found {
			return col, nil
		}
	}
	return "", fmt.Errorf("%w: no scalar column mapping for projection=%d field=%q", domain.ErrInvalidQuery, proj, field)
}

func lookupArrayColumn(proj ProjectionKind, field domain.QueryField) (string, error) {
	switch proj {
	case ProjectionSeries:
		switch field {
		case domain.FieldGenre:
			return "s.genres", nil
		case domain.FieldTag:
			return "s.tags", nil
		}
	case ProjectionSeriesStandalone:
		switch field {
		case domain.FieldGenre, domain.FieldTag:
			return "ARRAY[]::text[]", nil
		}
	}
	return "", fmt.Errorf("%w: no array column mapping for projection=%d field=%q", domain.ErrInvalidQuery, proj, field)
}

func compileArrayLeaf(col string, leaf domain.FilterLeaf, alloc *ParamAllocator) (string, error) {
	switch leaf.Op {
	case domain.OpEq:
		p := alloc.Next(leaf.Value.String)
		return fmt.Sprintf("COALESCE(%s::text = ANY(%s), FALSE)", p, col), nil
	case domain.OpNe:
		p := alloc.Next(leaf.Value.String)
		return fmt.Sprintf("(NOT COALESCE(%s::text = ANY(%s), FALSE))", p, col), nil
	case domain.OpIn:
		p := alloc.Next(slices.Clone(leaf.Value.Strings))
		return fmt.Sprintf("COALESCE((%s) && %s::text[], FALSE)", col, p), nil
	case domain.OpNotIn:
		p := alloc.Next(slices.Clone(leaf.Value.Strings))
		return fmt.Sprintf("(NOT COALESCE((%s) && %s::text[], FALSE))", col, p), nil
	default:
		return "", fmt.Errorf("%w: unsupported array operator %q", domain.ErrInvalidQuery, leaf.Op)
	}
}

func compileScalarLeaf(col string, scalarKind domain.FilterValueKind, leaf domain.FilterLeaf, alloc *ParamAllocator) (string, error) {
	switch leaf.Op {
	case domain.OpIsNull:
		return fmt.Sprintf("((%s) IS NULL)", col), nil
	case domain.OpIsNotNull:
		return fmt.Sprintf("((%s) IS NOT NULL)", col), nil
	case domain.OpContains:
		p := alloc.Next("%" + escapeLike(leaf.Value.String) + "%")
		return fmt.Sprintf("COALESCE((%s) ILIKE %s::text ESCAPE '\\', FALSE)", col, p), nil
	case domain.OpStartsWith:
		p := alloc.Next(escapeLike(leaf.Value.String) + "%")
		return fmt.Sprintf("COALESCE((%s) ILIKE %s::text ESCAPE '\\', FALSE)", col, p), nil
	case domain.OpIn:
		p, cast, err := bindListParam(leaf.Value, alloc)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("COALESCE((%s) = ANY(%s%s), FALSE)", col, p, cast), nil
	case domain.OpNotIn:
		p, cast, err := bindListParam(leaf.Value, alloc)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(NOT COALESCE((%s) = ANY(%s%s), FALSE))", col, p, cast), nil
	case domain.OpEq, domain.OpNe, domain.OpLt, domain.OpLe, domain.OpGt, domain.OpGe:
		p, cast, err := bindScalarParam(scalarKind, leaf.Value, alloc)
		if err != nil {
			return "", err
		}
		if leaf.Op == domain.OpNe {
			return fmt.Sprintf("(NOT COALESCE((%s) = %s%s, FALSE))", col, p, cast), nil
		}
		sqlOp, err := comparisonSQLOp(leaf.Op)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("COALESCE((%s) %s %s%s, FALSE)", col, sqlOp, p, cast), nil
	default:
		return "", fmt.Errorf("%w: unsupported scalar operator %q", domain.ErrInvalidQuery, leaf.Op)
	}
}

func comparisonSQLOp(op domain.QueryOp) (string, error) {
	switch op {
	case domain.OpEq:
		return "=", nil
	case domain.OpLt:
		return "<", nil
	case domain.OpLe:
		return "<=", nil
	case domain.OpGt:
		return ">", nil
	case domain.OpGe:
		return ">=", nil
	default:
		return "", fmt.Errorf("%w: unsupported comparison operator %q", domain.ErrInvalidQuery, op)
	}
}

func bindScalarParam(kind domain.FilterValueKind, v domain.FilterValue, alloc *ParamAllocator) (placeholder, cast string, err error) {
	switch kind {
	case domain.ValueID:
		return alloc.Next(v.ID), "::text", nil
	case domain.ValueString:
		return alloc.Next(v.String), "::text", nil
	case domain.ValueBool:
		return alloc.Next(v.Bool), "::boolean", nil
	case domain.ValueInt:
		return alloc.Next(int32(v.Int)), "::int", nil
	case domain.ValueFloat:
		return alloc.Next(v.Float), "::double precision", nil
	case domain.ValueTimestamp:
		t, err := domain.ParseQueryTimestamp(v.Timestamp)
		if err != nil {
			return "", "", err
		}
		return alloc.Next(t), "::timestamptz", nil
	case domain.ValueDate:
		t, err := domain.ParseQueryDate(v.Date)
		if err != nil {
			return "", "", err
		}
		return alloc.Next(t), "::date", nil
	case domain.ValueSeriesStatus:
		return alloc.Next(string(v.SeriesStatus)), "::text", nil
	case domain.ValueVolumeKind:
		return alloc.Next(string(v.VolumeKind)), "::text", nil
	case domain.ValueReadStatus:
		return alloc.Next(string(v.ReadStatus)), "::text", nil
	default:
		return "", "", fmt.Errorf("%w: unsupported scalar value kind %d", domain.ErrInvalidQuery, kind)
	}
}

func bindListParam(v domain.FilterValue, alloc *ParamAllocator) (placeholder, cast string, err error) {
	switch v.Kind {
	case domain.ValueIDList:
		return alloc.Next(slices.Clone(v.IDs)), "::text[]", nil
	case domain.ValueStringList:
		return alloc.Next(slices.Clone(v.Strings)), "::text[]", nil
	case domain.ValueSeriesStatusList:
		out := make([]string, len(v.SeriesStatuses))
		for i, st := range v.SeriesStatuses {
			out[i] = string(st)
		}
		return alloc.Next(out), "::text[]", nil
	case domain.ValueVolumeKindList:
		out := make([]string, len(v.VolumeKinds))
		for i, k := range v.VolumeKinds {
			out[i] = string(k)
		}
		return alloc.Next(out), "::text[]", nil
	case domain.ValueReadStatusList:
		out := make([]string, len(v.ReadStatuses))
		for i, st := range v.ReadStatuses {
			out[i] = string(st)
		}
		return alloc.Next(out), "::text[]", nil
	default:
		return "", "", fmt.Errorf("%w: unsupported list value kind %d", domain.ErrInvalidQuery, v.Kind)
	}
}

func escapeLike(term string) string {
	replacer := strings.NewReplacer(
		`\`, `\\`,
		`%`, `\%`,
		`_`, `\_`,
	)
	return replacer.Replace(term)
}
