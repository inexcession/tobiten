package komga

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/app"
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
			if n > 64 {
				if !errors.Is(err, app.ErrInvalidInput) || len(got.libraryIDs) != 0 {
					t.Fatalf("got %+v, %v", got, err)
				}
			} else if err != nil || len(got.libraryIDs) != 1 || got.libraryIDs[0] != "lib" {
				t.Fatalf("got %+v, %v", got, err)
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
				if !errors.Is(err, app.ErrInvalidInput) || len(got.libraryIDs) != 0 {
					t.Fatalf("got %+v, %v", got, err)
				}
			} else if err != nil || len(got.libraryIDs) != 1 || got.libraryIDs[0] != "lib" {
				t.Fatalf("got %+v, %v", got, err)
			}
		})
	}
}

func TestConditionIgnoredAndEmpty(t *testing.T) {
	for _, raw := range []string{"", "null", "{}", `[]`, `{"unknown":{"allOf":[{}]}}`, `{"allOf":[{},1]}`} {
		got, err := extractCondition(json.RawMessage(raw))
		if err != nil || len(got.libraryIDs) != 0 || got.deleted != nil {
			t.Errorf("%q: %+v, %v", raw, got, err)
		}
	}
	got, err := extractCondition(json.RawMessage(`{"type":"allOf","conditions":[{"type":"libraryId","operator":"lib"}],"allOf":[{"libraryId":{"operator":"is","value":"lib"}},{"deleted":"isTrue"}]}`))
	if err != nil || len(got.libraryIDs) != 1 || got.libraryIDs[0] != "lib" || got.deleted == nil || !*got.deleted {
		t.Fatalf("got %+v, %v", got, err)
	}
}
