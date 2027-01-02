package postgres

import (
	"fmt"
	"slices"
	"strings"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/query"
)

type postgresRelationResolver struct {
	pred         *LabelPredicate
	readablePred *LabelPredicate
	userID       string
}

func (r *postgresRelationResolver) CompileRelationLeaf(proj query.ProjectionKind, leaf domain.FilterLeaf, alloc *query.ParamAllocator) (string, error) {
	if r == nil || r.pred == nil {
		return "", fmt.Errorf("%w: relation predicate is not initialized", domain.ErrInvalidQuery)
	}
	readablePred := r.readablePred
	if readablePred == nil {
		readablePred = r.pred
	}

	switch leaf.Field {
	case domain.FieldSeriesID:
		return r.compileVolumeSeriesMembership(leaf, false, alloc)
	case domain.FieldPrimarySeriesID:
		return r.compileVolumeSeriesMembership(leaf, true, alloc)
	case domain.FieldStandalone:
		base := "NOT EXISTS (SELECT 1 FROM series_memberships _qr_sm WHERE _qr_sm.volume_id = v.id)"
		return wrapBoolComparison(base, leaf.Op, leaf.Value.Bool, alloc)
	case domain.FieldMissing:
		base := "NOT EXISTS (SELECT 1 FROM media_assets _qr_ma WHERE _qr_ma.volume_id = v.id AND _qr_ma.missing_since IS NULL AND _qr_ma.retired_at IS NULL)"
		return wrapBoolComparison(base, leaf.Op, leaf.Value.Bool, alloc)
	case domain.FieldPersonID, domain.FieldCredit:
		return r.compileCreditLeaf(proj, leaf, alloc)
	case domain.FieldEntityID:
		return r.compileEntityLeaf(proj, leaf, alloc)
	case domain.FieldLabelID:
		return r.compileLabelLeaf(proj, leaf, alloc)
	case domain.FieldReadStatus:
		return r.compileReadStatusLeaf(proj, readablePred, leaf, alloc)
	default:
		return "", fmt.Errorf("%w: unsupported relation field %q", domain.ErrInvalidQuery, leaf.Field)
	}
}

func wrapBoolComparison(expr string, op domain.QueryOp, want bool, alloc *query.ParamAllocator) (string, error) {
	p := alloc.Next(want)
	switch op {
	case domain.OpEq:
		return fmt.Sprintf("((%s) = %s::boolean)", expr, p), nil
	case domain.OpNe:
		return fmt.Sprintf("(NOT ((%s) = %s::boolean))", expr, p), nil
	default:
		return "", fmt.Errorf("%w: unsupported boolean operator %q", domain.ErrInvalidQuery, op)
	}
}

func wrapNegatedOp(existsSQL string, op domain.QueryOp) (string, error) {
	switch op {
	case domain.OpEq, domain.OpIn:
		return "(" + existsSQL + ")", nil
	case domain.OpNe, domain.OpNotIn:
		return "(NOT (" + existsSQL + "))", nil
	default:
		return "", fmt.Errorf("%w: unsupported relation operator %q", domain.ErrInvalidQuery, op)
	}
}

func bindIDMatch(column string, leaf domain.FilterLeaf, alloc *query.ParamAllocator) (string, error) {
	switch leaf.Op {
	case domain.OpEq, domain.OpNe:
		p := alloc.Next(leaf.Value.ID)
		return fmt.Sprintf("%s = %s::text", column, p), nil
	case domain.OpIn, domain.OpNotIn:
		p := alloc.Next(slices.Clone(leaf.Value.IDs))
		return fmt.Sprintf("%s = ANY(%s::text[])", column, p), nil
	default:
		return "", fmt.Errorf("%w: unsupported ID operator %q", domain.ErrInvalidQuery, leaf.Op)
	}
}

func (r *postgresRelationResolver) compileVolumeSeriesMembership(leaf domain.FilterLeaf, primaryOnly bool, alloc *query.ParamAllocator) (string, error) {
	matchSQL, err := bindIDMatch("_qr_sm.series_id", leaf, alloc)
	if err != nil {
		return "", err
	}
	serFrag, err := r.pred.SeriesFragment("_qr_s", alloc.NextIndex())
	if err != nil {
		return "", fmt.Errorf("building series relation label predicate: %w", err)
	}
	alloc.AppendArgs(serFrag.Args...)
	primaryClause := ""
	if primaryOnly {
		primaryClause = " AND _qr_sm.is_primary = TRUE"
	}
	existsSQL := fmt.Sprintf(
		"EXISTS (SELECT 1 FROM series_memberships _qr_sm JOIN series _qr_s ON _qr_s.id = _qr_sm.series_id WHERE _qr_sm.volume_id = v.id%s AND %s AND (%s))",
		primaryClause, matchSQL, serFrag.SQL,
	)
	return wrapNegatedOp(existsSQL, leaf.Op)
}

func bindCreditMatch(alias string, leaf domain.FilterLeaf, alloc *query.ParamAllocator) (string, error) {
	if leaf.Field == domain.FieldPersonID {
		return bindIDMatch(alias+".person_id", leaf, alloc)
	}

	switch leaf.Op {
	case domain.OpEq, domain.OpNe:
		c := leaf.Value.Credit
		pidParam := alloc.Next(c.PersonID)
		if c.Role == nil {
			return fmt.Sprintf("%s.person_id = %s::text", alias, pidParam), nil
		}
		roleParam := alloc.Next(string(*c.Role))
		return fmt.Sprintf("(%s.person_id = %s::text AND %s.role = %s::text)", alias, pidParam, alias, roleParam), nil
	case domain.OpIn, domain.OpNotIn:
		var noRoleIDs []string
		var rolePersonIDs []string
		var roleNames []string
		for _, c := range leaf.Value.Credits {
			if c.Role == nil {
				noRoleIDs = append(noRoleIDs, c.PersonID)
			} else {
				rolePersonIDs = append(rolePersonIDs, c.PersonID)
				roleNames = append(roleNames, string(*c.Role))
			}
		}
		var parts []string
		if len(noRoleIDs) > 0 {
			p := alloc.Next(noRoleIDs)
			parts = append(parts, fmt.Sprintf("%s.person_id = ANY(%s::text[])", alias, p))
		}
		if len(rolePersonIDs) > 0 {
			pidP := alloc.Next(rolePersonIDs)
			roleP := alloc.Next(roleNames)
			parts = append(parts, fmt.Sprintf(
				"(%s.person_id, %s.role) IN (SELECT _qr_u.pid, _qr_u.r FROM unnest(%s::text[], %s::text[]) AS _qr_u(pid, r))",
				alias, alias, pidP, roleP,
			))
		}
		if len(parts) == 1 {
			return parts[0], nil
		}
		return "(" + strings.Join(parts, " OR ") + ")", nil
	default:
		return "", fmt.Errorf("%w: unsupported credit operator %q", domain.ErrInvalidQuery, leaf.Op)
	}
}

func (r *postgresRelationResolver) compileCreditLeaf(proj query.ProjectionKind, leaf domain.FilterLeaf, alloc *query.ParamAllocator) (string, error) {
	switch proj {
	case query.ProjectionSeries:
		directMatch, err := bindCreditMatch("_qr_cs", leaf, alloc)
		if err != nil {
			return "", err
		}
		volMatch, err := bindCreditMatch("_qr_cv", leaf, alloc)
		if err != nil {
			return "", err
		}
		volFrag, err := r.pred.VolumeFragment("_qr_v", alloc.NextIndex())
		if err != nil {
			return "", fmt.Errorf("building volume credit label predicate: %w", err)
		}
		alloc.AppendArgs(volFrag.Args...)
		assetSQL, assetArgs, err := buildNonRestrictedAssetSQL(r.pred, "_qr_a", "_qr_a_any", "_qr_v", alloc.NextIndex())
		if err != nil {
			return "", fmt.Errorf("building asset credit label predicate: %w", err)
		}
		alloc.AppendArgs(assetArgs...)
		existsSQL := fmt.Sprintf(
			"(EXISTS (SELECT 1 FROM credits _qr_cs WHERE _qr_cs.series_id = s.id AND %s) OR EXISTS (SELECT 1 FROM series_memberships _qr_sm JOIN volumes _qr_v ON _qr_v.id = _qr_sm.volume_id JOIN credits _qr_cv ON _qr_cv.volume_id = _qr_v.id WHERE _qr_sm.series_id = s.id AND _qr_sm.is_primary = TRUE AND %s AND (%s) AND %s))",
			directMatch, volMatch, volFrag.SQL, assetSQL,
		)
		return wrapNegatedOp(existsSQL, leaf.Op)

	case query.ProjectionSeriesStandalone:
		match, err := bindCreditMatch("_qr_c", leaf, alloc)
		if err != nil {
			return "", err
		}
		existsSQL := fmt.Sprintf("EXISTS (SELECT 1 FROM credits _qr_c WHERE _qr_c.volume_id = v.id AND %s)", match)
		return wrapNegatedOp(existsSQL, leaf.Op)

	case query.ProjectionVolume:
		directMatch, err := bindCreditMatch("_qr_cv", leaf, alloc)
		if err != nil {
			return "", err
		}
		serMatch, err := bindCreditMatch("_qr_cs", leaf, alloc)
		if err != nil {
			return "", err
		}
		serFrag, err := r.pred.SeriesFragment("_qr_s", alloc.NextIndex())
		if err != nil {
			return "", fmt.Errorf("building primary series credit label predicate: %w", err)
		}
		alloc.AppendArgs(serFrag.Args...)
		existsSQL := fmt.Sprintf(
			"(EXISTS (SELECT 1 FROM credits _qr_cv WHERE _qr_cv.volume_id = v.id AND %s) OR EXISTS (SELECT 1 FROM series_memberships _qr_sm JOIN series _qr_s ON _qr_s.id = _qr_sm.series_id JOIN credits _qr_cs ON _qr_cs.series_id = _qr_s.id WHERE _qr_sm.volume_id = v.id AND _qr_sm.is_primary = TRUE AND %s AND (%s)))",
			directMatch, serMatch, serFrag.SQL,
		)
		return wrapNegatedOp(existsSQL, leaf.Op)

	default:
		return "", fmt.Errorf("%w: unsupported projection %d for credit filter", domain.ErrInvalidQuery, proj)
	}
}

func (r *postgresRelationResolver) compileEntityLeaf(proj query.ProjectionKind, leaf domain.FilterLeaf, alloc *query.ParamAllocator) (string, error) {
	match, err := bindIDMatch("_qr_ve.entity_id", leaf, alloc)
	if err != nil {
		return "", err
	}
	switch proj {
	case query.ProjectionVolume, query.ProjectionSeriesStandalone:
		existsSQL := fmt.Sprintf("EXISTS (SELECT 1 FROM volume_entities _qr_ve WHERE _qr_ve.volume_id = v.id AND %s)", match)
		return wrapNegatedOp(existsSQL, leaf.Op)

	case query.ProjectionSeries:
		volFrag, err := r.pred.VolumeFragment("_qr_v", alloc.NextIndex())
		if err != nil {
			return "", fmt.Errorf("building volume entity label predicate: %w", err)
		}
		alloc.AppendArgs(volFrag.Args...)
		assetSQL, assetArgs, err := buildNonRestrictedAssetSQL(r.pred, "_qr_a", "_qr_a_any", "_qr_v", alloc.NextIndex())
		if err != nil {
			return "", fmt.Errorf("building asset entity label predicate: %w", err)
		}
		alloc.AppendArgs(assetArgs...)
		existsSQL := fmt.Sprintf(
			"EXISTS (SELECT 1 FROM series_memberships _qr_sm JOIN volumes _qr_v ON _qr_v.id = _qr_sm.volume_id JOIN volume_entities _qr_ve ON _qr_ve.volume_id = _qr_v.id WHERE _qr_sm.series_id = s.id AND _qr_sm.is_primary = TRUE AND %s AND (%s) AND %s)",
			match, volFrag.SQL, assetSQL,
		)
		return wrapNegatedOp(existsSQL, leaf.Op)

	default:
		return "", fmt.Errorf("%w: unsupported projection %d for entity filter", domain.ErrInvalidQuery, proj)
	}
}

func (r *postgresRelationResolver) compileLabelLeaf(proj query.ProjectionKind, leaf domain.FilterLeaf, alloc *query.ParamAllocator) (string, error) {
	var itemType string
	var idExpr string
	switch proj {
	case query.ProjectionSeries:
		itemType = string(domain.ItemTypeSeries)
		idExpr = "s.id"
	case query.ProjectionVolume, query.ProjectionSeriesStandalone:
		itemType = string(domain.ItemTypeVolume)
		idExpr = "v.id"
	default:
		return "", fmt.Errorf("%w: unsupported projection %d for label filter", domain.ErrInvalidQuery, proj)
	}
	if r.userID == "" {
		return "FALSE", nil
	}
	match, err := bindIDMatch("_qr_il.label_id", leaf, alloc)
	if err != nil {
		return "", err
	}
	userParam := alloc.Next(r.userID)
	existsSQL := fmt.Sprintf(
		"EXISTS (SELECT 1 FROM item_labels _qr_il JOIN labels _qr_l ON _qr_l.id = _qr_il.label_id WHERE _qr_il.item_type = '%s' AND _qr_il.item_id = %s AND %s AND (_qr_l.scope = 'SERVER' OR (_qr_l.scope = 'USER' AND _qr_l.owner_id = %s::text)))",
		itemType, idExpr, match, userParam,
	)
	return wrapNegatedOp(existsSQL, leaf.Op)
}

func (r *postgresRelationResolver) compileReadStatusLeaf(
	proj query.ProjectionKind,
	readablePred *LabelPredicate,
	leaf domain.FilterLeaf,
	alloc *query.ParamAllocator,
) (string, error) {
	if r.userID == "" {
		return "FALSE", nil
	}
	var statusExpr string
	switch proj {
	case query.ProjectionVolume:
		userParam := alloc.Next(r.userID)
		statusExpr = fmt.Sprintf(
			"COALESCE((SELECT CASE WHEN _qr_rp.completed THEN 'READ' ELSE 'IN_PROGRESS' END FROM reading_progress _qr_rp WHERE _qr_rp.volume_id = v.id AND _qr_rp.user_id = %s::text), 'UNREAD')",
			userParam,
		)
	case query.ProjectionSeriesStandalone:
		// Reuses rp_st LEFT JOINed on $1 = userID in buildSeriesWithStandalonesQuerySpec.
		statusExpr = "(CASE WHEN rp_st.completed = TRUE THEN 'READ' WHEN rp_st.volume_id IS NOT NULL THEN 'IN_PROGRESS' ELSE 'UNREAD' END)"
	case query.ProjectionSeries:
		userParam := alloc.Next(r.userID)
		volFrag, err := readablePred.VolumeFragment("_qr_v", alloc.NextIndex())
		if err != nil {
			return "", fmt.Errorf("building read_status volume label predicate: %w", err)
		}
		alloc.AppendArgs(volFrag.Args...)
		assetFrag, err := readablePred.AssetFragment("_qr_a", alloc.NextIndex())
		if err != nil {
			return "", fmt.Errorf("building read_status asset label predicate: %w", err)
		}
		alloc.AppendArgs(assetFrag.Args...)
		statusExpr = fmt.Sprintf(
			`(SELECT CASE
				WHEN COUNT(DISTINCT _qr_v.id) > 0 AND COUNT(DISTINCT _qr_v.id) FILTER (WHERE _qr_rp.completed = TRUE) = COUNT(DISTINCT _qr_v.id) THEN 'READ'
				WHEN COUNT(DISTINCT _qr_v.id) FILTER (WHERE _qr_rp.volume_id IS NOT NULL) = 0 THEN 'UNREAD'
				ELSE 'IN_PROGRESS'
			END
			FROM series_memberships _qr_sm
			JOIN volumes _qr_v ON _qr_v.id = _qr_sm.volume_id
			LEFT JOIN reading_progress _qr_rp ON _qr_rp.volume_id = _qr_v.id AND _qr_rp.user_id = %s::text
			WHERE _qr_sm.series_id = s.id
			  AND _qr_sm.is_primary = TRUE
			  AND (%s)
			  AND EXISTS (
			      SELECT 1 FROM media_assets _qr_a
			      WHERE _qr_a.volume_id = _qr_v.id
			        AND _qr_a.missing_since IS NULL
			        AND _qr_a.retired_at IS NULL
			        AND %s
			        AND (%s)
			  ))`,
			userParam, volFrag.SQL, locatorEligibleAssetSQL("_qr_a", "_qr_d"), assetFrag.SQL,
		)
	default:
		return "", fmt.Errorf("%w: unsupported projection %d for read_status filter", domain.ErrInvalidQuery, proj)
	}

	switch leaf.Op {
	case domain.OpEq:
		p := alloc.Next(string(leaf.Value.ReadStatus))
		return fmt.Sprintf("((%s) = %s::text)", statusExpr, p), nil
	case domain.OpNe:
		p := alloc.Next(string(leaf.Value.ReadStatus))
		return fmt.Sprintf("(NOT ((%s) = %s::text))", statusExpr, p), nil
	case domain.OpIn:
		vals := make([]string, len(leaf.Value.ReadStatuses))
		for i, st := range leaf.Value.ReadStatuses {
			vals[i] = string(st)
		}
		p := alloc.Next(vals)
		return fmt.Sprintf("((%s) = ANY(%s::text[]))", statusExpr, p), nil
	case domain.OpNotIn:
		vals := make([]string, len(leaf.Value.ReadStatuses))
		for i, st := range leaf.Value.ReadStatuses {
			vals[i] = string(st)
		}
		p := alloc.Next(vals)
		return fmt.Sprintf("(NOT ((%s) = ANY(%s::text[])))", statusExpr, p), nil
	default:
		return "", fmt.Errorf("%w: unsupported read_status operator %q", domain.ErrInvalidQuery, leaf.Op)
	}
}

func compileTypedFilter(
	proj query.ProjectionKind,
	pred *LabelPredicate,
	readablePred *LabelPredicate,
	userID string,
	expr *domain.FilterExpr,
	startParam int,
) (query.CompiledFilter, error) {
	if expr == nil {
		return query.CompiledFilter{}, nil
	}
	resolver := &postgresRelationResolver{
		pred:         pred,
		readablePred: readablePred,
		userID:       userID,
	}
	return query.Compile(proj, expr, startParam, resolver)
}
