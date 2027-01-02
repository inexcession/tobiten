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
	if err != nil || taggedNot.empty || taggedNot.filter == nil || taggedNot.filter.Kind != domain.FilterExprNot {
		t.Fatalf("tagged isNot got %+v, %v", taggedNot, err)
	}
	untaggedNot, err := extractConditionForTarget(json.RawMessage(`{"libraryId":{"operator":"isNot","value":"lib-1"}}`), komgaTargetSeries)
	if err != nil || untaggedNot.empty || untaggedNot.filter == nil || untaggedNot.filter.Kind != domain.FilterExprNot {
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
