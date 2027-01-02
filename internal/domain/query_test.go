package domain_test

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/domain"
)

func TestQuerySpec_PaginationAndSortValidation(t *testing.T) {
	t.Run("effective limit defaults zero to 50", func(t *testing.T) {
		spec := domain.QuerySpec{Limit: 0, Offset: 0}
		if err := spec.Validate(domain.QueryTargetSeries); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got := spec.EffectiveLimit(); got != domain.DefaultQueryLimit {
			t.Fatalf("EffectiveLimit() = %d, want %d", got, domain.DefaultQueryLimit)
		}
	})

	cases := []struct {
		name    string
		spec    domain.QuerySpec
		target  domain.QueryTarget
		wantErr bool
	}{
		{"limit 1 valid", domain.QuerySpec{Limit: 1}, domain.QueryTargetSeries, false},
		{"limit 200 valid", domain.QuerySpec{Limit: 200}, domain.QueryTargetVolume, false},
		{"limit 201 rejected", domain.QuerySpec{Limit: 201}, domain.QueryTargetSeries, true},
		{"limit -1 rejected", domain.QuerySpec{Limit: -1}, domain.QueryTargetSeries, true},
		{"offset max int32 valid", domain.QuerySpec{Limit: 10, Offset: math.MaxInt32}, domain.QueryTargetSeries, false},
		{"offset max int32+1 rejected", domain.QuerySpec{Limit: 10, Offset: math.MaxInt32 + 1}, domain.QueryTargetSeries, true},
		{"offset negative rejected", domain.QuerySpec{Limit: 10, Offset: -1}, domain.QueryTargetSeries, true},
		{"invalid target rejected", domain.QuerySpec{Limit: 10}, domain.QueryTarget("asset"), true},
		{"valid sort order", domain.QuerySpec{Limit: 10, SortBy: []domain.SortOrder{{Field: "title", Dir: domain.SortAsc}}}, domain.QueryTargetSeries, false},
		{"blank sort field rejected", domain.QuerySpec{Limit: 10, SortBy: []domain.SortOrder{{Field: " ", Dir: domain.SortAsc}}}, domain.QueryTargetSeries, true},
		{"invalid sort dir rejected", domain.QuerySpec{Limit: 10, SortBy: []domain.SortOrder{{Field: "title", Dir: "SIDEWAYS"}}}, domain.QueryTargetSeries, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate(tc.target)
			if tc.wantErr && !errors.Is(err, domain.ErrInvalidQuery) {
				t.Fatalf("got err=%v, want ErrInvalidQuery", err)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected err=%v", err)
			}
		})
	}
}

func TestValidateFilterExpr_MatrixAndCrossTarget(t *testing.T) {
	roleWriter := domain.CreditRoleWriter
	validTS := "2026-12-31T12:34:56Z"
	validDate := "2026-12-31"

	// Nil root means no extra filter.
	if err := domain.ValidateFilterExpr(domain.QueryTargetSeries, nil); err != nil {
		t.Fatalf("nil series expr: %v", err)
	}
	if err := domain.ValidateFilterExpr(domain.QueryTargetVolume, nil); err != nil {
		t.Fatalf("nil volume expr: %v", err)
	}

	validCases := []struct {
		target domain.QueryTarget
		expr   *domain.FilterExpr
	}{
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("s-1"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldLibraryID, domain.OpIn, domain.IDListValue([]string{"l-1", "l-2"}))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldTitle, domain.OpContains, domain.StringValue("one"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldTitleSort, domain.OpStartsWith, domain.StringValue("a"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldSummary, domain.OpIsNull, domain.NoValue())},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldLanguage, domain.OpIsNotNull, domain.NoValue())},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldOriginalTitle, domain.OpEq, domain.StringValue(""))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldRomajiTitle, domain.OpNe, domain.StringValue("foo"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldPublisher, domain.OpIn, domain.StringListValue([]string{"pub"}))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldImprint, domain.OpNotIn, domain.StringListValue([]string{"imp"}))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldFranchise, domain.OpEq, domain.StringValue("db"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldEditionName, domain.OpIsNull, domain.NoValue())},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldAgeRating, domain.OpIsNotNull, domain.NoValue())},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldStatus, domain.OpEq, domain.SeriesStatusValue(domain.SeriesStatusEnded))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldStatus, domain.OpIn, domain.SeriesStatusListValue([]domain.SeriesStatus{domain.SeriesStatusOngoing, domain.SeriesStatusHiatus}))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldCreatedAt, domain.OpGe, domain.TimestampValue(validTS))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldDateAdded, domain.OpLt, domain.TimestampValue("2026-12-31T12:34:56.123456+00:00"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldUpdatedAt, domain.OpLe, domain.TimestampValue(validTS))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldReleaseYear, domain.OpEq, domain.IntValue(2025))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldReleaseYear, domain.OpIsNull, domain.NoValue())},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldTotalVolumes, domain.OpGt, domain.IntValue(10))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldGenre, domain.OpEq, domain.StringValue("Action"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldTag, domain.OpNotIn, domain.StringListValue([]string{"isekai"}))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldPersonID, domain.OpEq, domain.IDValue("p-1"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldCredit, domain.OpEq, domain.CreditValue(domain.FilterCredit{PersonID: "p-1", Role: &roleWriter}))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldCredit, domain.OpIn, domain.CreditListValue([]domain.FilterCredit{{PersonID: "p-1"}, {PersonID: "p-2", Role: &roleWriter}}))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldEntityID, domain.OpEq, domain.IDValue("e-1"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldLabelID, domain.OpEq, domain.IDValue("lbl-1"))},
		{domain.QueryTargetSeries, domain.LeafExpr(domain.FieldReadStatus, domain.OpIn, domain.ReadStatusListValue([]domain.ReadStatus{domain.ReadStatusRead, domain.ReadStatusInProgress}))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldTitle, domain.OpIsNull, domain.NoValue())},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldTitleSort, domain.OpIsNotNull, domain.NoValue())},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldKind, domain.OpEq, domain.VolumeKindValue(domain.VolumeKindChapter))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldKind, domain.OpNotIn, domain.VolumeKindListValue([]domain.VolumeKind{domain.VolumeKindAnnual, domain.VolumeKindOmnibus}))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldReleaseDate, domain.OpGe, domain.DateValue(validDate))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldReleaseDate, domain.OpIsNull, domain.NoValue())},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldNumber, domain.OpEq, domain.FloatValue(10.5))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldNumber, domain.OpIsNotNull, domain.NoValue())},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldPageCount, domain.OpGe, domain.IntValue(0))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldSeriesID, domain.OpEq, domain.IDValue("s-1"))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldPrimarySeriesID, domain.OpIn, domain.IDListValue([]string{"s-1"}))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldStandalone, domain.OpEq, domain.BoolValue(true))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldMissing, domain.OpNe, domain.BoolValue(false))},
		{domain.QueryTargetVolume, domain.LeafExpr(domain.FieldReadStatus, domain.OpEq, domain.ReadStatusValue(domain.ReadStatusUnread))},
	}

	for _, tc := range validCases {
		if err := domain.ValidateFilterExpr(tc.target, tc.expr); err != nil {
			t.Errorf("target=%s field=%s op=%s unexpected err=%v", tc.target, tc.expr.Leaf.Field, tc.expr.Leaf.Op, err)
		}
	}

	invalidRole := domain.CreditRole("BOSS")
	invalidCases := []struct {
		name   string
		target domain.QueryTarget
		expr   *domain.FilterExpr
	}{
		{"unknown field", domain.QueryTargetSeries, domain.LeafExpr("sql; DROP TABLE series", domain.OpEq, domain.StringValue("x"))},
		{"cross-target series_id on series", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldSeriesID, domain.OpEq, domain.IDValue("s-1"))},
		{"cross-target genre on volume", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldGenre, domain.OpEq, domain.StringValue("Action"))},
		{"cross-target release_date on series", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldReleaseDate, domain.OpEq, domain.DateValue(validDate))},
		{"cross-target status on volume", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldStatus, domain.OpEq, domain.SeriesStatusValue(domain.SeriesStatusEnded))},
		{"cross-target kind on series", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldKind, domain.OpEq, domain.VolumeKindValue(domain.VolumeKindVolume))},
		{"is_null on non-nullable series title", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldTitle, domain.OpIsNull, domain.NoValue())},
		{"is_null on non-nullable id", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldID, domain.OpIsNull, domain.NoValue())},
		{"is_null with non-empty value", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldSummary, domain.OpIsNull, domain.StringValue("x"))},
		{"contains on id", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldID, domain.OpContains, domain.StringValue("x"))},
		{"contains on genre array", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldGenre, domain.OpContains, domain.StringValue("Act"))},
		{"wrong value type string for int", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldPageCount, domain.OpEq, domain.StringValue("10"))},
		{"wrong value type float for int", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldReleaseYear, domain.OpEq, domain.FloatValue(2020))},
		{"int32 overflow", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldReleaseYear, domain.OpEq, domain.IntValue(math.MaxInt32+1))},
		{"int32 underflow", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldPageCount, domain.OpEq, domain.IntValue(math.MinInt32-1))},
		{"NaN float", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldNumber, domain.OpEq, domain.FloatValue(math.NaN()))},
		{"Inf float", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldNumber, domain.OpEq, domain.FloatValue(math.Inf(1)))},
		{"non-UTC timestamp", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldCreatedAt, domain.OpEq, domain.TimestampValue("2026-12-31T12:00:00+09:00"))},
		{"invalid date calendar", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldReleaseDate, domain.OpEq, domain.DateValue("2026-02-30"))},
		{"date with timestamp", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldReleaseDate, domain.OpEq, domain.DateValue("2026-02-01T00:00:00Z"))},
		{"empty in list", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldID, domain.OpIn, domain.IDListValue(nil))},
		{"blank id", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("   "))},
		{"NUL byte in string", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldTitle, domain.OpEq, domain.StringValue("a\x00b"))},
		{"invalid UTF-8 in string", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldTitle, domain.OpEq, domain.StringValue(string([]byte{0xff})))},
		{"invalid series status", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldStatus, domain.OpEq, domain.SeriesStatusValue("UNKNOWN"))},
		{"invalid volume kind", domain.QueryTargetVolume, domain.LeafExpr(domain.FieldKind, domain.OpEq, domain.VolumeKindValue("NOVEL"))},
		{"invalid read status", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldReadStatus, domain.OpEq, domain.ReadStatusValue("DONE"))},
		{"invalid credit role", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldCredit, domain.OpEq, domain.CreditValue(domain.FilterCredit{PersonID: "p-1", Role: &invalidRole}))},
		{"extra populated value field", domain.QueryTargetSeries, domain.LeafExpr(domain.FieldID, domain.OpEq, domain.FilterValue{Kind: domain.ValueID, ID: "s-1", String: "sneaky"})},
		{"empty AND", domain.QueryTargetSeries, domain.AndExpr()},
		{"empty OR", domain.QueryTargetSeries, domain.OrExpr()},
		{"nil child in AND", domain.QueryTargetSeries, domain.AndExpr(nil)},
		{"nil child in NOT", domain.QueryTargetSeries, domain.NotExpr(nil)},
		{"nil leaf", domain.QueryTargetSeries, &domain.FilterExpr{Kind: domain.FilterExprLeaf}},
		{"unknown expr kind", domain.QueryTargetSeries, &domain.FilterExpr{Kind: "xor"}},
		{"AND with Leaf set", domain.QueryTargetSeries, &domain.FilterExpr{Kind: domain.FilterExprAnd, Children: []*domain.FilterExpr{domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("s-1"))}, Leaf: &domain.FilterLeaf{}}},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			err := domain.ValidateFilterExpr(tc.target, tc.expr)
			if !errors.Is(err, domain.ErrInvalidQuery) {
				t.Fatalf("got err=%v, want ErrInvalidQuery", err)
			}
		})
	}
}

func TestValidateFilterExpr_ResourceBoundsAndCycles(t *testing.T) {
	buildDepth := func(depth int) *domain.FilterExpr {
		cur := domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("s-1"))
		for i := 1; i < depth; i++ {
			cur = domain.NotExpr(cur)
		}
		return cur
	}
	for _, d := range []int{63, 64, 65} {
		err := domain.ValidateFilterExpr(domain.QueryTargetSeries, buildDepth(d))
		if d > domain.MaxQueryDepth && !errors.Is(err, domain.ErrInvalidQuery) {
			t.Fatalf("depth %d: got err=%v, want ErrInvalidQuery", d, err)
		}
		if d <= domain.MaxQueryDepth && err != nil {
			t.Fatalf("depth %d: unexpected err=%v", d, err)
		}
	}

	buildNodes := func(n int) *domain.FilterExpr {
		children := make([]*domain.FilterExpr, n-1)
		for i := range children {
			children[i] = domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("s-1"))
		}
		return domain.AndExpr(children...)
	}
	for _, n := range []int{4095, 4096, 4097} {
		err := domain.ValidateFilterExpr(domain.QueryTargetSeries, buildNodes(n))
		if n > domain.MaxQueryNodes && !errors.Is(err, domain.ErrInvalidQuery) {
			t.Fatalf("nodes %d: got err=%v, want ErrInvalidQuery", n, err)
		}
		if n <= domain.MaxQueryNodes && err != nil {
			t.Fatalf("nodes %d: unexpected err=%v", n, err)
		}
	}

	buildElems := func(n int) *domain.FilterExpr {
		ids := make([]string, n)
		for i := range ids {
			ids[i] = "x"
		}
		return domain.LeafExpr(domain.FieldID, domain.OpIn, domain.IDListValue(ids))
	}
	for _, n := range []int{4095, 4096, 4097} {
		err := domain.ValidateFilterExpr(domain.QueryTargetSeries, buildElems(n))
		if n > domain.MaxQueryValueElements && !errors.Is(err, domain.ErrInvalidQuery) {
			t.Fatalf("elems %d: got err=%v, want ErrInvalidQuery", n, err)
		}
		if n <= domain.MaxQueryValueElements && err != nil {
			t.Fatalf("elems %d: unexpected err=%v", n, err)
		}
	}

	exactBytes := strings.Repeat("a", domain.MaxQueryValueBytes)
	if err := domain.ValidateFilterExpr(domain.QueryTargetSeries, domain.LeafExpr(domain.FieldTitle, domain.OpEq, domain.StringValue(exactBytes))); err != nil {
		t.Fatalf("exact 1 MiB string rejected: %v", err)
	}
	if err := domain.ValidateFilterExpr(domain.QueryTargetSeries, domain.LeafExpr(domain.FieldTitle, domain.OpEq, domain.StringValue(exactBytes+"a"))); !errors.Is(err, domain.ErrInvalidQuery) {
		t.Fatalf("1 MiB+1 string got err=%v, want ErrInvalidQuery", err)
	}

	// Cyclic pointer graph must terminate cleanly via depth/node budget.
	cyc := &domain.FilterExpr{Kind: domain.FilterExprNot}
	cyc.Not = cyc
	if err := domain.ValidateFilterExpr(domain.QueryTargetSeries, cyc); !errors.Is(err, domain.ErrInvalidQuery) {
		t.Fatalf("cycle got err=%v, want ErrInvalidQuery", err)
	}
}
