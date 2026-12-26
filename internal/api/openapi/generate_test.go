package openapi

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestMarshalOpenAPI_DeterministicTwice(t *testing.T) {
	first, err := NewModule(nil).MarshalOpenAPI()
	if err != nil {
		t.Fatalf("first MarshalOpenAPI: %v", err)
	}
	second, err := NewModule(nil).MarshalOpenAPI()
	if err != nil {
		t.Fatalf("second MarshalOpenAPI: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("OpenAPI 3.1 output is not deterministic across repeated generations")
	}
	if !json.Valid(first) {
		t.Fatal("generated OpenAPI 3.1 document is not valid JSON")
	}
}

func TestMarshalOpenAPI_DoesNotMutateAcrossCalls(t *testing.T) {
	mod := NewModule(nil)
	ops := mod.Operations()
	ops[0].ID = "corrupted"
	ops[0].Access.Public = false
	if len(ops[0].Responses) > 0 {
		ops[0].Responses[0].Description = "mutated"
	}

	doc, err := mod.GenerateOpenAPI()
	if err != nil {
		t.Fatalf("GenerateOpenAPI after caller mutation: %v", err)
	}
	login := doc.Paths["/api/v1/auth/login"]["post"]
	if login.OperationID != "authLogin" || !login.Access.Public {
		t.Fatalf("caller mutation leaked into module declarations: %+v", login)
	}
}

func TestMarshalOpenAPI_ExcludesCompatibilityMountsAndHealthz(t *testing.T) {
	doc, err := NewModule(nil).GenerateOpenAPI()
	if err != nil {
		t.Fatalf("GenerateOpenAPI: %v", err)
	}
	for p := range doc.Paths {
		if !strings.HasPrefix(p, "/api/v1/") {
			t.Errorf("unexpected non-native path %q in contract", p)
		}
		for _, forbidden := range []string{"/komga", "/opds", "/healthz", "/mcp", "/api/v1/openapi"} {
			if strings.HasPrefix(p, forbidden) {
				t.Errorf("forbidden path %q appeared in native contract", p)
			}
		}
	}
}
