package query_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/query"
)

type stubRelationResolver struct {
	calls []string
	sql   string
	err   error
}

func (s *stubRelationResolver) CompileRelationLeaf(proj query.ProjectionKind, leaf domain.FilterLeaf, alloc *query.ParamAllocator) (string, error) {
	s.calls = append(s.calls, string(leaf.Field))
	if s.err != nil {
		return "", s.err
	}
	if s.sql != "" {
		return s.sql, nil
	}
	p := alloc.Next("rel-arg")
	return "rel_" + string(leaf.Field) + "=" + p, nil
}

type goldenCase struct {
	Name       string `json:"name"`
	Projection string `json:"projection"`
	StartParam int    `json:"start_param"`
	WantSQL    string `json:"want_sql"`
	WantArgs   int    `json:"want_args"`
}

func TestCompiler_GoldenCases(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("compiler_testdata", "cases.json"))
	if err != nil {
		t.Fatalf("read golden cases: %v", err)
	}
	var cases []goldenCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatalf("unmarshal golden cases: %v", err)
	}

	exprs := map[string]*domain.FilterExpr{
		"nested_boolean_and_null": domain.AndExpr(
			domain.OrExpr(
				domain.LeafExpr(domain.FieldSummary, domain.OpIsNull, domain.NoValue()),
				domain.LeafExpr(domain.FieldTitle, domain.OpContains, domain.StringValue(`50%_off\now`)),
			),
			domain.NotExpr(
				domain.LeafExpr(domain.FieldGenre, domain.OpEq, domain.StringValue("Horror")),
			),
		),
		"standalone_projection_fields": domain.AndExpr(
			domain.LeafExpr(domain.FieldTitle, domain.OpStartsWith, domain.StringValue("One")),
			domain.LeafExpr(domain.FieldPublisher, domain.OpNe, domain.StringValue("Shueisha")),
			domain.LeafExpr(domain.FieldStatus, domain.OpEq, domain.SeriesStatusValue(domain.SeriesStatusEnded)),
			domain.LeafExpr(domain.FieldGenre, domain.OpIn, domain.StringListValue([]string{"Action", "Drama"})),
		),
		"volume_title_sort_and_date": domain.AndExpr(
			domain.LeafExpr(domain.FieldTitleSort, domain.OpEq, domain.StringValue("Alpha")),
			domain.LeafExpr(domain.FieldReleaseDate, domain.OpGe, domain.DateValue("2026-01-15")),
			domain.LeafExpr(domain.FieldNumber, domain.OpNotIn, domain.FloatValue(0)),
		),
	}
	// Replace invalid volume number op with valid comparison.
	exprs["volume_title_sort_and_date"] = domain.AndExpr(
		domain.LeafExpr(domain.FieldTitleSort, domain.OpEq, domain.StringValue("Alpha")),
		domain.LeafExpr(domain.FieldReleaseDate, domain.OpGe, domain.DateValue("2026-01-15")),
		domain.LeafExpr(domain.FieldNumber, domain.OpLt, domain.FloatValue(10.5)),
	)

	projMap := map[string]query.ProjectionKind{
		"series":            query.ProjectionSeries,
		"series_standalone": query.ProjectionSeriesStandalone,
		"volume":            query.ProjectionVolume,
	}

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			expr := exprs[tc.Name]
			if expr == nil {
				t.Fatalf("missing expr fixture for %q", tc.Name)
			}
			got, err := query.Compile(projMap[tc.Projection], expr, tc.StartParam, nil)
			if err != nil {
				t.Fatalf("Compile error: %v", err)
			}
			if got.SQL != tc.WantSQL {
				t.Fatalf("SQL mismatch:\ngot:  %s\nwant: %s", got.SQL, tc.WantSQL)
			}
			if len(got.Args) != tc.WantArgs {
				t.Fatalf("len(Args) = %d, want %d (args=%#v)", len(got.Args), tc.WantArgs, got.Args)
			}
		})
	}
}

func TestCompiler_PlaceholderAllocationAndArrayReuse(t *testing.T) {
	expr := domain.AndExpr(
		domain.LeafExpr(domain.FieldID, domain.OpIn, domain.IDListValue([]string{"a", "b", "c"})),
		domain.LeafExpr(domain.FieldDateAdded, domain.OpGe, domain.TimestampValue("2026-06-01T00:00:00Z")),
		domain.LeafExpr(domain.FieldReleaseYear, domain.OpNe, domain.IntValue(2024)),
	)
	got, err := query.Compile(query.ProjectionSeries, expr, 5, nil)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	wantSQL := "((COALESCE((s.id) = ANY($5::text[]), FALSE)) AND (COALESCE((s.created_at) >= $6::timestamptz, FALSE)) AND ((NOT COALESCE((s.release_year) = $7::int, FALSE))))"
	if got.SQL != wantSQL {
		t.Fatalf("got SQL:\n%s\nwant:\n%s", got.SQL, wantSQL)
	}
	if len(got.Args) != 3 {
		t.Fatalf("len(Args) = %d, want 3", len(got.Args))
	}
	if !reflect.DeepEqual(got.Args[0], []string{"a", "b", "c"}) {
		t.Fatalf("arg[0] = %#v", got.Args[0])
	}
	wantTS := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	if ts, ok := got.Args[1].(time.Time); !ok || !ts.Equal(wantTS) {
		t.Fatalf("arg[1] = %#v, want %v", got.Args[1], wantTS)
	}
	if n, ok := got.Args[2].(int32); !ok || n != 2024 {
		t.Fatalf("arg[2] = %#v, want int32(2024)", got.Args[2])
	}
}

func TestCompiler_InjectionBoundAsParametersOnly(t *testing.T) {
	payload := `'; DROP TABLE series; --`
	expr := domain.AndExpr(
		domain.LeafExpr(domain.FieldTitle, domain.OpEq, domain.StringValue(payload)),
		domain.LeafExpr(domain.FieldTag, domain.OpNotIn, domain.StringListValue([]string{payload})),
		domain.LeafExpr(domain.FieldPublisher, domain.OpContains, domain.StringValue(payload)),
	)
	got, err := query.Compile(query.ProjectionSeries, expr, 1, nil)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if strings.Contains(got.SQL, "DROP TABLE") || strings.Contains(got.SQL, "--") {
		t.Fatalf("SQL contains unparameterized payload: %s", got.SQL)
	}
	if len(got.Args) != 3 || got.Args[0] != payload {
		t.Fatalf("unexpected args: %#v", got.Args)
	}
}

func TestCompiler_RelationDelegationAndFailClosed(t *testing.T) {
	expr := domain.AndExpr(
		domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("v-1")),
		domain.LeafExpr(domain.FieldPrimarySeriesID, domain.OpEq, domain.IDValue("s-1")),
	)

	// Missing resolver must fail closed.
	if _, err := query.Compile(query.ProjectionVolume, expr, 1, nil); !errors.Is(err, domain.ErrInvalidQuery) {
		t.Fatalf("missing resolver err = %v, want ErrInvalidQuery", err)
	}

	// Empty SQL from resolver must fail closed.
	emptyRes := &stubRelationResolver{sql: "   "}
	if _, err := query.Compile(query.ProjectionVolume, expr, 1, emptyRes); !errors.Is(err, domain.ErrInvalidQuery) {
		t.Fatalf("empty resolver SQL err = %v, want ErrInvalidQuery", err)
	}

	// Valid resolver receives allocated placeholder index.
	res := &stubRelationResolver{}
	got, err := query.Compile(query.ProjectionVolume, expr, 3, res)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	want := "((COALESCE((v.id) = $3::text, FALSE)) AND (rel_primary_series_id=$4))"
	if got.SQL != want {
		t.Fatalf("got %s, want %s", got.SQL, want)
	}
	if len(res.calls) != 1 || res.calls[0] != "primary_series_id" {
		t.Fatalf("unexpected resolver calls: %v", res.calls)
	}
	if len(got.Args) != 2 || got.Args[0] != "v-1" || got.Args[1] != "rel-arg" {
		t.Fatalf("unexpected args: %#v", got.Args)
	}

	// Invalid projection or startParam fails closed.
	if _, err := query.Compile(query.ProjectionKind(99), nil, 1, nil); !errors.Is(err, domain.ErrInvalidQuery) {
		t.Fatalf("invalid projection err = %v", err)
	}
	if _, err := query.Compile(query.ProjectionSeries, expr, 0, res); !errors.Is(err, domain.ErrInvalidQuery) {
		t.Fatalf("invalid startParam err = %v", err)
	}

	// Cross-target branch still rejected even under OR with valid branch.
	mixed := domain.OrExpr(
		domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("s-1")),
		domain.LeafExpr(domain.FieldSeriesID, domain.OpEq, domain.IDValue("s-1")),
	)
	if _, err := query.Compile(query.ProjectionSeries, mixed, 1, res); !errors.Is(err, domain.ErrInvalidQuery) {
		t.Fatalf("cross-target branch err = %v, want ErrInvalidQuery", err)
	}
}
