package komga

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

func conditionDepth(n int) string {
	node := `{"libraryId":{"operator":"is","value":"lib"}}`
	for i := 1; i < n; i++ {
		if i%2 == 0 {
			node = `{"type":"allOf","conditions":[` + node + `]}`
		} else {
			node = `{"anyOf":[` + node + `]}`
		}
	}
	return node
}

func TestConditionDepthBudget(t *testing.T) {
	for _, n := range []int{63, 64, 65} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			got, err := extractCondition(json.RawMessage(conditionDepth(n)))
			switch {
			case n > 64:
				if !errors.Is(err, app.ErrInvalidInput) || got.filter != nil || got.empty {
					t.Fatalf("got %+v, %v", got, err)
				}
			case err != nil || got.filter == nil || got.empty:
				t.Fatalf("got %+v, %v", got, err)
			case got.filter.Kind != domain.FilterExprLeaf || got.filter.Leaf.Field != domain.FieldLibraryID || got.filter.Leaf.Value.ID != "lib":
				t.Fatalf("unexpected folded filter: %+v", got.filter)
			}
		})
	}
}

func TestConditionNodeBudget(t *testing.T) {
	for _, n := range []int{4095, 4096, 4097} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			// Root plus two branches; count duplicate, null, empty and ignored nodes.
			children := make([]string, n-1)
			for i := range children {
				children[i] = []string{`{"libraryId":{"operator":"is","value":"lib"}}`, `null`, `{}`, `{"extension":true}`}[i%4]
			}
			split := len(children) / 2
			raw := `{"type":"allOf","conditions":[` + strings.Join(children[:split], ",") + `],"anyOf":[` + strings.Join(children[split:], ",") + `]}`
			got, err := extractCondition(json.RawMessage(raw))
			if n > 4096 {
				if !errors.Is(err, app.ErrInvalidInput) || got.filter != nil || got.empty {
					t.Fatalf("got %+v, %v", got, err)
				}
			} else if err != nil || got.filter == nil || got.empty {
				t.Fatalf("got %+v, %v", got, err)
			}
		})
	}
}

func TestConditionIgnoredAndEmpty(t *testing.T) {
	for _, raw := range []string{"", "null", "{}", `[]`, `{"unknown":{"allOf":[{}]}}`, `{"allOf":[{},1]}`} {
		got, err := extractCondition(json.RawMessage(raw))
		if err != nil || got.filter != nil || got.empty || got.hasAvailability {
			t.Errorf("%q: %+v, %v", raw, got, err)
		}
	}
	// Shorthand tagged libraryId + untagged libraryId + deleted=isTrue on series -> empty (series never deleted).
	got, err := extractCondition(json.RawMessage(`{"type":"allOf","conditions":[{"type":"libraryId","operator":"lib"}],"allOf":[{"libraryId":{"operator":"is","value":"lib"}},{"deleted":"isTrue"}]}`))
	if err != nil || !got.empty {
		t.Fatalf("got %+v, %v, want empty=true", got, err)
	}
	// Same on books sets hasAvailability and keeps both libraryId and missing=true.
	gotBooks, err := extractConditionForTarget(json.RawMessage(`{"type":"allOf","conditions":[{"type":"libraryId","operator":"lib"}],"allOf":[{"libraryId":{"operator":"is","value":"lib"}},{"deleted":"isTrue"}]}`), komgaTargetBooks)
	if err != nil || gotBooks.empty || !gotBooks.hasAvailability || gotBooks.filter == nil || gotBooks.filter.Kind != domain.FilterExprAnd {
		t.Fatalf("books got %+v, %v", gotBooks, err)
	}
}

func TestConditionAUD011_IsNotGroupingAndUnsupported(t *testing.T) {
	// Tagged libraryId isNot must negate (never invert to is!).
	taggedNot, err := extractConditionForTarget(json.RawMessage(`{"type":"libraryId","operator":{"operator":"isNot","value":"lib-1"}}`), komgaTargetSeries)
	if err != nil || taggedNot.empty || taggedNot.filter == nil || taggedNot.filter.Kind != domain.FilterExprLeaf || taggedNot.filter.Leaf.Field != domain.FieldLibraryID || taggedNot.filter.Leaf.Op != domain.OpNe || taggedNot.filter.Leaf.Value.ID != "lib-1" {
		t.Fatalf("tagged isNot got %+v, %v", taggedNot, err)
	}
	untaggedNot, err := extractConditionForTarget(json.RawMessage(`{"libraryId":{"operator":"isNot","value":"lib-1"}}`), komgaTargetSeries)
	if err != nil || untaggedNot.empty || untaggedNot.filter == nil || untaggedNot.filter.Kind != domain.FilterExprLeaf || untaggedNot.filter.Leaf.Field != domain.FieldLibraryID || untaggedNot.filter.Leaf.Op != domain.OpNe || untaggedNot.filter.Leaf.Value.ID != "lib-1" {
		t.Fatalf("untagged isNot got %+v, %v", untaggedNot, err)
	}

	// Books seriesId matches primary OR standalone self-ID; isNot wraps the full OR.
	serIs, err := extractConditionForTarget(json.RawMessage(`{"seriesId":{"operator":"is","value":"ser-1"}}`), komgaTargetBooks)
	if err != nil || serIs.empty || serIs.filter == nil || serIs.filter.Kind != domain.FilterExprOr {
		t.Fatalf("books seriesId is got %+v, %v", serIs, err)
	}
	serIsNot, err := extractConditionForTarget(json.RawMessage(`{"seriesId":{"operator":"isNot","value":"ser-1"}}`), komgaTargetBooks)
	if err != nil || serIsNot.empty || serIsNot.filter == nil || serIsNot.filter.Kind != domain.FilterExprNot || serIsNot.filter.Not.Kind != domain.FilterExprOr {
		t.Fatalf("books seriesId isNot got %+v, %v", serIsNot, err)
	}

	// Recognized unsupported field anywhere (even inside anyOf) yields empty for the whole request.
	for _, raw := range []string{
		`{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1"}},{"title":{"operator":"is","value":"foo"}}]}`,
		`{"readStatus":{"operator":"is","value":"BOGUS"}}`,
		`{"mediaStatus":{"operator":"is","value":"ERROR"}}`,
		`{"seriesStatus":{"operator":"is","value":"ONGOING"}}`, // cross-target on books
		`{"libraryId":{"operator":"contains","value":"lib-1"}}`,
	} {
		got, err := extractConditionForTarget(json.RawMessage(raw), komgaTargetBooks)
		if err != nil || !got.empty || got.filter != nil {
			t.Errorf("%s: got %+v, %v; want empty=true", raw, got, err)
		}
	}

	// GET read_status comma list -> OR (IN), invalid -> empty.
	expr, empty := readStatusFilterFromValues(url.Values{"read_status": {"READ,IN_PROGRESS"}})
	if empty || expr == nil || expr.Leaf.Op != domain.OpIn || len(expr.Leaf.Value.ReadStatuses) != 2 {
		t.Fatalf("read_status IN got expr=%+v empty=%v", expr, empty)
	}
	expr, empty = readStatusFilterFromValues(url.Values{"read_status": {"READ,NOPE"}})
	if !empty || expr != nil {
		t.Fatalf("invalid read_status got expr=%+v empty=%v, want empty=true", expr, empty)
	}

	// mediaStatus READY / UNKNOWN sets hasAvailability.
	ms, err := extractConditionForTarget(json.RawMessage(`{"anyOf":[{"mediaStatus":{"operator":"is","value":"READY"}},{"deleted":{"operator":"isTrue"}}]}`), komgaTargetBooks)
	if err != nil || ms.empty || !ms.hasAvailability || ms.filter == nil || ms.filter.Kind != domain.FilterExprOr {
		t.Fatalf("mixed availability got %+v, %v", ms, err)
	}

	// anyOf with an unknown extension must NOT broaden to unconstrained; it keeps the known branch.
	anyIgn, err := extractConditionForTarget(json.RawMessage(`{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1"}},{"unknownExt":true}]}`), komgaTargetSeries)
	if err != nil || anyIgn.empty || anyIgn.filter == nil || anyIgn.filter.Kind != domain.FilterExprLeaf || anyIgn.filter.Leaf.Field != domain.FieldLibraryID || anyIgn.filter.Leaf.Value.ID != "lib-1" {
		t.Fatalf("anyOf + unknownExt broadened: got %+v, %v", anyIgn, err)
	}

	// condFalse inside allOf must NOT mask a sibling condUnsupported when bubbled into anyOf.
	masked, err := extractConditionForTarget(json.RawMessage(`{"anyOf":[{"allOf":[{"deleted":{"operator":"isTrue"}},{"author":{"operator":"is","value":"Oda"}}]},{"libraryId":{"operator":"is","value":"lib-1"}}]}`), komgaTargetSeries)
	if err != nil || !masked.empty {
		t.Fatalf("condFalse masked condUnsupported: got %+v, %v, want empty=true", masked, err)
	}
}

func TestConditionMalformedGroupsPreserveNarrowing(t *testing.T) {
	// Malformed scalar sibling inside allOf/anyOf must NOT discard known narrowing.
	for _, tc := range []struct {
		name   string
		raw    string
		target komgaConditionTarget
	}{
		{"untagged allOf series", `{"allOf":[{"libraryId":{"operator":"is","value":"nonexistent"}},1]}`, komgaTargetSeries},
		{"tagged anyOf series", `{"type":"anyOf","conditions":[{"seriesId":{"operator":"is","value":"nonexistent"}},1]}`, komgaTargetSeries},
		{"untagged anyOf books", `{"anyOf":[{"seriesId":{"operator":"is","value":"nonexistent"}},"junk"]}`, komgaTargetBooks},
		{"tagged allOf books", `{"type":"allOf","conditions":[{"libraryId":{"operator":"is","value":"nonexistent"}},false,null]}`, komgaTargetBooks},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := extractConditionForTarget(json.RawMessage(tc.raw), tc.target)
			if err != nil || out.empty || out.filter == nil {
				t.Fatalf("got %+v, %v; want preserved filter", out, err)
			}
		})
	}

	// Non-array malformed group value must yield empty (never broaden).
	for _, raw := range []string{
		`{"allOf":"bad"}`,
		`{"type":"anyOf","conditions":123}`,
	} {
		out, err := extractConditionForTarget(json.RawMessage(raw), komgaTargetSeries)
		if err != nil || !out.empty || out.filter != nil {
			t.Fatalf("%s: got %+v, %v; want empty=true", raw, out, err)
		}
	}

	// Scalar elements still count toward T20.2 node budget.
	over := `{"allOf":[` + strings.Repeat(`1,`, 4095) + `1]}`
	if _, err := extractConditionForTarget(json.RawMessage(over), komgaTargetSeries); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("4097 raw nodes with scalars got err=%v, want ErrInvalidInput", err)
	}
	exact := `{"allOf":[` + strings.Repeat(`1,`, 4094) + `{"libraryId":{"operator":"is","value":"lib"}}]}`
	if out, err := extractConditionForTarget(json.RawMessage(exact), komgaTargetSeries); err != nil || out.filter == nil {
		t.Fatalf("4096 raw nodes with scalars got %+v, %v", out, err)
	}
}

func TestConditionDuplicateAndDistinctCompactionWithinWireBudget(t *testing.T) {
	repeatLeaf := func(leaf string, n int) string {
		return `{"allOf":[` + strings.TrimSuffix(strings.Repeat(leaf+",", n), ",") + `]}`
	}
	repeatOr := func(leaf string, n int) string {
		return `{"anyOf":[` + strings.TrimSuffix(strings.Repeat(leaf+",", n), ",") + `]}`
	}

	for _, tc := range []struct {
		name        string
		raw         string
		target      komgaConditionTarget
		typedTarget domain.QueryTarget
	}{
		{"dup libraryId isNot 2048", repeatLeaf(`{"libraryId":{"operator":"isNot","value":"lib"}}`, 2048), komgaTargetSeries, domain.QueryTargetSeries},
		{"dup libraryId isNot 4095", repeatLeaf(`{"libraryId":{"operator":"isNot","value":"lib"}}`, 4095), komgaTargetSeries, domain.QueryTargetSeries},
		{"dup books seriesId is 1024", repeatLeaf(`{"seriesId":{"operator":"is","value":"series"}}`, 1024), komgaTargetBooks, domain.QueryTargetVolume},
		{"dup books seriesId isNot 1024", repeatLeaf(`{"seriesId":{"operator":"isNot","value":"series"}}`, 1024), komgaTargetBooks, domain.QueryTargetVolume},
		{"dup anyOf books seriesId is 1024", repeatOr(`{"seriesId":{"operator":"is","value":"series"}}`, 1024), komgaTargetBooks, domain.QueryTargetVolume},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := extractConditionForTarget(json.RawMessage(tc.raw), tc.target)
			if err != nil || out.empty || out.filter == nil {
				t.Fatalf("got %+v, %v", out, err)
			}
			if err := domain.ValidateFilterExpr(tc.typedTarget, out.filter); err != nil {
				t.Fatalf("ValidateFilterExpr failed: %v", err)
			}
		})
	}

	// Distinct heavy merging: anyOf libraryId.is -> single OpIn; allOf libraryId.isNot -> single OpNotIn.
	buildDistinct := func(op, join string, n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf(`{"libraryId":{"operator":"%s","value":"lib-%d"}}`, op, i)
		}
		return `{"` + join + `":[` + strings.Join(parts, ",") + `]}`
	}
	orLibs, err := extractConditionForTarget(json.RawMessage(buildDistinct("is", "anyOf", 2048)), komgaTargetSeries)
	if err != nil || orLibs.filter == nil || orLibs.filter.Kind != domain.FilterExprLeaf || orLibs.filter.Leaf.Op != domain.OpIn || len(orLibs.filter.Leaf.Value.IDs) != 2048 {
		t.Fatalf("distinct anyOf libraryId.is did not compact to OpIn(2048): %+v, %v", orLibs, err)
	}
	if err := domain.ValidateFilterExpr(domain.QueryTargetSeries, orLibs.filter); err != nil {
		t.Fatalf("distinct anyOf ValidateFilterExpr: %v", err)
	}
	andNotLibs, err := extractConditionForTarget(json.RawMessage(buildDistinct("isNot", "allOf", 2048)), komgaTargetSeries)
	if err != nil || andNotLibs.filter == nil || andNotLibs.filter.Kind != domain.FilterExprLeaf || andNotLibs.filter.Leaf.Op != domain.OpNotIn || len(andNotLibs.filter.Leaf.Value.IDs) != 2048 {
		t.Fatalf("distinct allOf libraryId.isNot did not compact to OpNotIn(2048): %+v, %v", andNotLibs, err)
	}
	if err := domain.ValidateFilterExpr(domain.QueryTargetSeries, andNotLibs.filter); err != nil {
		t.Fatalf("distinct allOf ValidateFilterExpr: %v", err)
	}

	// Distinct books seriesId anyOf.is and allOf.isNot merge into single booksSeriesIDExpr with OpIn.
	buildDistinctSeries := func(op, join string, n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf(`{"seriesId":{"operator":"%s","value":"ser-%d"}}`, op, i)
		}
		return `{"` + join + `":[` + strings.Join(parts, ",") + `]}`
	}
	orSer, err := extractConditionForTarget(json.RawMessage(buildDistinctSeries("is", "anyOf", 1024)), komgaTargetBooks)
	if err != nil || orSer.filter == nil {
		t.Fatalf("distinct anyOf books seriesId.is: %+v, %v", orSer, err)
	}
	if ids, ok := extractBooksSeriesIDs(orSer.filter); !ok || len(ids) != 1024 {
		t.Fatalf("distinct anyOf books seriesId.is did not merge to 1024 IDs (ok=%v len=%d)", ok, len(ids))
	}
	if err := domain.ValidateFilterExpr(domain.QueryTargetVolume, orSer.filter); err != nil {
		t.Fatalf("distinct anyOf books seriesId.is ValidateFilterExpr: %v", err)
	}
	andNotSer, err := extractConditionForTarget(json.RawMessage(buildDistinctSeries("isNot", "allOf", 1024)), komgaTargetBooks)
	if err != nil || andNotSer.filter == nil || andNotSer.filter.Kind != domain.FilterExprNot {
		t.Fatalf("distinct allOf books seriesId.isNot: %+v, %v", andNotSer, err)
	}
	if ids, ok := extractBooksSeriesIDs(andNotSer.filter.Not); !ok || len(ids) != 1024 {
		t.Fatalf("distinct allOf books seriesId.isNot did not merge to 1024 IDs (ok=%v len=%d)", ok, len(ids))
	}
	if err := domain.ValidateFilterExpr(domain.QueryTargetVolume, andNotSer.filter); err != nil {
		t.Fatalf("distinct allOf books seriesId.isNot ValidateFilterExpr: %v", err)
	}

	// Wire budget still rejects 4097 raw nodes even when all identical.
	overWire := repeatLeaf(`{"libraryId":{"operator":"isNot","value":"lib"}}`, 4096)
	if _, err := extractConditionForTarget(json.RawMessage(overWire), komgaTargetSeries); !errors.Is(err, app.ErrInvalidInput) {
		t.Fatalf("4097 duplicate wire nodes got err=%v, want ErrInvalidInput", err)
	}
}

func TestConditionCompactionKeyUnambiguous(t *testing.T) {
	// Distinct ID lists with embedded U+001F must NOT collide in outer allOf.
	body := `{"allOf":[
		{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1"}},{"libraryId":{"operator":"is","value":"x\u001flib-2"}}]},
		{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1\u001fx"}},{"libraryId":{"operator":"is","value":"lib-2"}}]}
	]}`
	out, err := extractConditionForTarget(json.RawMessage(body), komgaTargetSeries)
	if err != nil || out.empty || out.filter == nil {
		t.Fatalf("unexpected parse result: %+v, %v", out, err)
	}
	if out.filter.Kind != domain.FilterExprAnd || len(out.filter.Children) != 2 {
		t.Fatalf("distinct U+001F libraryId IN lists collapsed: %+v", out.filter)
	}
	if err := domain.ValidateFilterExpr(domain.QueryTargetSeries, out.filter); err != nil {
		t.Fatalf("ValidateFilterExpr: %v", err)
	}

	// Analogous distinct genre and tag lists containing U+001F and structural delimiters.
	for _, field := range []string{"genre", "tag"} {
		t.Run(field, func(t *testing.T) {
			raw := fmt.Sprintf(`{"allOf":[
				{"anyOf":[{"%s":{"operator":"is","value":"a"}},{"%s":{"operator":"is","value":"b\u001fc,);:"}}]},
				{"anyOf":[{"%s":{"operator":"is","value":"a\u001fb"}},{"%s":{"operator":"is","value":"c,);:"}}]}
			]}`, field, field, field, field)
			got, err := extractConditionForTarget(json.RawMessage(raw), komgaTargetSeries)
			if err != nil || got.empty || got.filter == nil {
				t.Fatalf("unexpected parse result: %+v, %v", got, err)
			}
			if got.filter.Kind != domain.FilterExprAnd || len(got.filter.Children) != 2 {
				t.Fatalf("distinct %s lists collapsed: %+v", field, got.filter)
			}
		})
	}

	// Distinct nested expressions containing serialized key delimiters must produce distinct keys.
	k1 := filterExprKey(domain.AndExpr(
		domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("a;L:")),
		domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("b")),
	))
	k2 := filterExprKey(domain.AndExpr(
		domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("a")),
		domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("L:;b")),
	))
	if k1 == k2 {
		t.Fatalf("distinct nested delimiter expressions produced identical key: %q", k1)
	}

	// Truly identical U+001F lists MUST still deduplicate to a single leaf.
	dup := `{"allOf":[
		{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1"}},{"libraryId":{"operator":"is","value":"x\u001flib-2"}}]},
		{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1"}},{"libraryId":{"operator":"is","value":"x\u001flib-2"}}]}
	]}`
	gotDup, err := extractConditionForTarget(json.RawMessage(dup), komgaTargetSeries)
	if err != nil || gotDup.empty || gotDup.filter == nil {
		t.Fatalf("unexpected dup result: %+v, %v", gotDup, err)
	}
	if gotDup.filter.Kind != domain.FilterExprLeaf || gotDup.filter.Leaf.Op != domain.OpIn {
		t.Fatalf("identical U+001F lists did not deduplicate: %+v", gotDup.filter)
	}
}
