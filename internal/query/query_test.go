package query_test

import (
	"testing"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/query"
)

func TestCompile_NilExpressionIsNoOp(t *testing.T) {
	got, err := query.Compile(query.ProjectionSeries, nil, 1, nil)
	if err != nil {
		t.Fatalf("Compile(nil): %v", err)
	}
	if got.SQL != "" || len(got.Args) != 0 {
		t.Fatalf("expected empty compiled filter, got %+v", got)
	}
}

func TestParamAllocator_DefensiveCopyAndAppendArgs(t *testing.T) {
	alloc, err := query.NewParamAllocator(2)
	if err != nil {
		t.Fatalf("NewParamAllocator: %v", err)
	}
	if p := alloc.Next("first"); p != "$2" {
		t.Fatalf("got %s, want $2", p)
	}
	alloc.AppendArgs("ext1", "ext2")
	if alloc.NextIndex() != 5 {
		t.Fatalf("NextIndex() = %d, want 5", alloc.NextIndex())
	}
	if p := alloc.Next("last"); p != "$5" {
		t.Fatalf("got %s, want $5", p)
	}
	args := alloc.Args()
	args[0] = "mutated"
	if alloc.Args()[0] != "first" {
		t.Fatal("Args() did not return a defensive copy")
	}
}

func TestCompile_MaxDepthAndNodesIterative(t *testing.T) {
	cur := domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("s-1"))
	for i := 1; i < domain.MaxQueryDepth; i++ {
		cur = domain.NotExpr(cur)
	}
	got, err := query.Compile(query.ProjectionSeries, cur, 1, nil)
	if err != nil {
		t.Fatalf("Compile at max depth: %v", err)
	}
	if len(got.Args) != 1 || got.Args[0] != "s-1" {
		t.Fatalf("unexpected args: %#v", got.Args)
	}

	children := make([]*domain.FilterExpr, domain.MaxQueryNodes-1)
	for i := range children {
		children[i] = domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue("s-1"))
	}
	wide := domain.OrExpr(children...)
	gotWide, err := query.Compile(query.ProjectionSeries, wide, 1, nil)
	if err != nil {
		t.Fatalf("Compile at max nodes: %v", err)
	}
	if len(gotWide.Args) != domain.MaxQueryNodes-1 {
		t.Fatalf("got %d args, want %d", len(gotWide.Args), domain.MaxQueryNodes-1)
	}
}
