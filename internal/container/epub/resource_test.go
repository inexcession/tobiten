package epub

import (
	"errors"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
)

func TestResolveReference_ValidCases(t *testing.T) {
	cases := []struct {
		name     string
		base     string
		ref      string
		wantPath string
		wantFrag string
	}{
		{"same dir", "OEBPS/content.opf", "ch1.xhtml", "OEBPS/ch1.xhtml", ""},
		{"nested dir", "OEBPS/content.opf", "text/ch1.xhtml", "OEBPS/text/ch1.xhtml", ""},
		{"dot segment", "OEBPS/content.opf", "./text/./ch1.xhtml", "OEBPS/text/ch1.xhtml", ""},
		{"parent inside dir", "OEBPS/text/ch1.xhtml", "../images/cover.jpg", "OEBPS/images/cover.jpg", ""},
		{"parent to archive root", "OEBPS/text/ch1.xhtml", "../../root.xhtml", "root.xhtml", ""},
		{"parent round trip", "OEBPS/content.opf", "sub/../text/ch1.xhtml", "OEBPS/text/ch1.xhtml", ""},
		{"root base", "content.opf", "text/ch1.xhtml", "text/ch1.xhtml", ""},
		{"fragment only", "OEBPS/text/ch1.xhtml", "#sec-2", "OEBPS/text/ch1.xhtml", "sec-2"},
		{"path with fragment", "OEBPS/text/ch1.xhtml", "../images/fig.svg#layer1", "OEBPS/images/fig.svg", "layer1"},
		{"percent space", "OEBPS/content.opf", "text/chapter%201.xhtml", "OEBPS/text/chapter 1.xhtml", ""},
		{"percent unicode", "OEBPS/content.opf", "text/%E7%AB%A02.xhtml#top", "OEBPS/text/章2.xhtml", "top"},
		{"literal unicode", "OPS/書籍/package.opf", "images/図 1.svg", "OPS/書籍/images/図 1.svg", ""},
		{"single decode percent", "OEBPS/content.opf", "a%25b.xhtml", "OEBPS/a%b.xhtml", ""},
		{"double encoded dot stays literal", "OEBPS/content.opf", "%252e%252e/ok.xhtml", "OEBPS/%2e%2e/ok.xhtml", ""},
		{"encoded hash stays literal", "OEBPS/content.opf", "c%23sharp.xhtml#frag", "OEBPS/c#sharp.xhtml", "frag"},
		{"dots in filename", "OEBPS/content.opf", "v1..2.xhtml", "OEBPS/v1..2.xhtml", ""},
		{"colon in later segment", "OEBPS/content.opf", "sub/a:b.xhtml", "OEBPS/sub/a:b.xhtml", ""},
		{"fragment with hash", "OEBPS/content.opf", "ch1.xhtml#a#b", "OEBPS/ch1.xhtml", "a#b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotPath, gotFrag, err := resolveReference(tc.base, tc.ref, DefaultMaxPathBytes, DefaultMaxArchivePathDepth)
			if err != nil {
				t.Fatalf("resolveReference(%q, %q) unexpected error: %v", tc.base, tc.ref, err)
			}
			if gotPath != tc.wantPath || gotFrag != tc.wantFrag {
				t.Fatalf("resolveReference(%q, %q) = (%q, %q), want (%q, %q)", tc.base, tc.ref, gotPath, gotFrag, tc.wantPath, tc.wantFrag)
			}
		})
	}
}

func TestResolveReference_RejectsUnsafeTargets(t *testing.T) {
	cases := []struct {
		name string
		base string
		ref  string
		want error
	}{
		{"empty ref", "OEBPS/content.opf", "", ErrInvalidResource},
		{"whitespace ref", "OEBPS/content.opf", "   ", ErrInvalidResource},
		{"invalid base leading slash", "/OEBPS/content.opf", "ch1.xhtml", ErrInvalidResource},
		{"invalid base parent", "OEBPS/../content.opf", "ch1.xhtml", ErrInvalidResource},
		{"invalid base fragment", "OEBPS/content.opf#x", "ch1.xhtml", ErrInvalidResource},
		{"http scheme", "OEBPS/content.opf", "http://example.com/a.xhtml", ErrInvalidResource},
		{"https scheme", "OEBPS/content.opf", "https://example.com/a.jpg", ErrInvalidResource},
		{"file scheme", "OEBPS/content.opf", "file:///etc/passwd", ErrInvalidResource},
		{"data scheme", "OEBPS/content.opf", "data:text/html,hi", ErrInvalidResource},
		{"windows drive", "OEBPS/content.opf", "C:/secret.txt", ErrInvalidResource},
		{"protocol relative", "OEBPS/content.opf", "//example.com/a.jpg", ErrInvalidResource},
		{"absolute path", "OEBPS/content.opf", "/OEBPS/ch1.xhtml", ErrInvalidResource},
		{"raw backslash", "OEBPS/content.opf", "text\\ch1.xhtml", ErrInvalidResource},
		{"encoded slash lower", "OEBPS/content.opf", "text%2fch1.xhtml", ErrInvalidResource},
		{"encoded slash upper", "OEBPS/content.opf", "text%2Fch1.xhtml", ErrInvalidResource},
		{"encoded backslash lower", "OEBPS/content.opf", "text%5cch1.xhtml", ErrInvalidResource},
		{"encoded backslash upper", "OEBPS/content.opf", "text%5Cch1.xhtml", ErrInvalidResource},
		{"escape from root base", "content.opf", "../secret.xhtml", ErrInvalidResource},
		{"escape from nested base", "OEBPS/text/ch1.xhtml", "../../../secret.xhtml", ErrInvalidResource},
		{"encoded parent traversal", "OEBPS/text/ch1.xhtml", "%2e%2e/secret.xhtml", ErrInvalidResource},
		{"mixed encoded parent", "OEBPS/text/ch1.xhtml", ".%2E/secret.xhtml", ErrInvalidResource},
		{"encoded dot segment", "OEBPS/text/ch1.xhtml", "%2e/ch1.xhtml", ErrInvalidResource},
		{"empty segment", "OEBPS/content.opf", "text//ch1.xhtml", ErrInvalidResource},
		{"trailing slash", "OEBPS/content.opf", "text/", ErrInvalidResource},
		{"trailing dot", "OEBPS/content.opf", "text/.", ErrInvalidResource},
		{"trailing parent", "OEBPS/content.opf", "text/..", ErrInvalidResource},
		{"query string", "OEBPS/content.opf", "ch1.xhtml?v=1", ErrInvalidResource},
		{"control char", "OEBPS/content.opf", "ch1\x00.xhtml", ErrInvalidResource},
		{"encoded nul", "OEBPS/content.opf", "ch1%00.xhtml", ErrInvalidResource},
		{"encoded newline", "OEBPS/content.opf", "ch1%0a.xhtml", ErrInvalidResource},
		{"encoded del", "OEBPS/content.opf", "ch1%7f.xhtml", ErrInvalidResource},
		{"truncated escape", "OEBPS/content.opf", "ch1%2.xhtml", ErrInvalidResource},
		{"invalid hex escape", "OEBPS/content.opf", "ch1%ZZ.xhtml", ErrInvalidResource},
		{"invalid decoded utf8", "OEBPS/content.opf", "%FF.xhtml", ErrInvalidResource},
		{"invalid raw utf8", "OEBPS/content.opf", string([]byte{0xff}) + ".xhtml", ErrInvalidResource},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := resolveReference(tc.base, tc.ref, DefaultMaxPathBytes, DefaultMaxArchivePathDepth); !errors.Is(err, tc.want) {
				t.Fatalf("resolveReference(%q, %q) error = %v, want %v", tc.base, tc.ref, err, tc.want)
			}
		})
	}
}

func TestResolveReference_BoundsExactAndOneOver(t *testing.T) {
	// Path bytes exact vs one-over.
	base := "a/b.opf"
	ref := "c.xhtml" // resolved: "a/c.xhtml" (9 bytes)
	if _, _, err := resolveReference(base, ref, 9, 10); err != nil {
		t.Fatalf("exact maxPathBytes failed: %v", err)
	}
	if _, _, err := resolveReference(base, ref, 8, 10); !errors.Is(err, ErrLimitExceeded) || !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("one-over maxPathBytes error = %v, want ErrLimitExceeded", err)
	}

	// Edge depth exact (3 edges) vs one-over (4 edges).
	deepRef := strings.Repeat("d/", 2) + "f.xhtml" // resolved: "a/d/d/f.xhtml" (3 edges)
	if _, _, err := resolveReference(base, deepRef, 100, 3); err != nil {
		t.Fatalf("exact maxDepth failed: %v", err)
	}
	if _, _, err := resolveReference(base, deepRef, 100, 2); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one-over maxDepth error = %v, want ErrLimitExceeded", err)
	}
}

func TestMemberIndex_DuplicatesAndCollisions(t *testing.T) {
	// Unambiguous directory entries are preserved, while unresolvable as files.
	valid := []container.Entry{
		{Index: 0, NameBytes: []byte("OEBPS/dir/"), Name: "OEBPS/dir/", IsDir: true},
		{Index: 1, NameBytes: []byte("OEBPS/ok.xhtml"), Name: "OEBPS/ok.xhtml", Size: 5},
		{Index: 2, NameBytes: []byte("OEBPS/content.opf"), Name: "OEBPS/content.opf", Size: 6},
		{Index: 3, NameBytes: []byte("OEBPS/c#sharp.xhtml"), Name: "OEBPS/c#sharp.xhtml", Size: 7},
		{Index: 4, NameBytes: []byte("OEBPS/c?sharp.xhtml"), Name: "OEBPS/c?sharp.xhtml", Size: 8},
		{Index: 5, NameBytes: []byte("OEBPS/other"), Name: "OEBPS/other", Size: 9},
	}
	idx, err := buildMemberIndex(valid, DefaultMaxPathBytes, DefaultMaxArchivePathDepth)
	if err != nil {
		t.Fatalf("unexpected error on valid index with dir: %v", err)
	}

	if res, err := idx.resolve("OEBPS/content.opf", "ok.xhtml"); err != nil || res.EntryIndex != 1 || res.Size != 5 {
		t.Fatalf("resolve(ok.xhtml) = (%+v, %v), want index 1", res, err)
	}
	if _, err := idx.resolve("OEBPS/content.opf", "dir"); !errors.Is(err, ErrResourceNotFound) {
		t.Fatalf("directory lookup error = %v, want ErrResourceNotFound", err)
	}
	if _, err := idx.resolve("OEBPS/content.opf", "missing.xhtml"); !errors.Is(err, ErrResourceNotFound) || !errors.Is(err, container.ErrEntryNotFound) {
		t.Fatalf("missing lookup error = %v, want ErrResourceNotFound", err)
	}

	// Known decoded members with literal '#' and '?' may serve as bases,
	// while incoming references still reject query strings and unknown bases with '#'.
	for _, base := range []string{"OEBPS/c#sharp.xhtml", "OEBPS/c?sharp.xhtml"} {
		res, err := idx.resolve(base, "other")
		if err != nil || res.Path != "OEBPS/other" || res.EntryIndex != 5 {
			t.Fatalf("resolve(%q, other) = (%+v, %v), want OEBPS/other", base, res, err)
		}
		if res, err := idx.resolve(base, "#sec1"); err != nil || res.Path != base || res.Fragment != "sec1" {
			t.Fatalf("resolve(%q, #sec1) = (%+v, %v)", base, res, err)
		}
		if _, err := idx.resolve(base, "other?v=1"); !errors.Is(err, ErrInvalidResource) {
			t.Fatalf("resolve(%q, other?v=1) error = %v, want ErrInvalidResource", base, err)
		}
	}
	if _, err := idx.resolve("OEBPS/unknown#frag.xhtml", "other"); !errors.Is(err, ErrInvalidResource) {
		t.Fatalf("unknown base with # should fail ErrInvalidResource, got %v", err)
	}

	// Duplicates and collisions in either order must fail during indexing.
	rejectCases := []struct {
		name    string
		entries []container.Entry
	}{
		{
			name: "duplicate file",
			entries: []container.Entry{
				{Index: 0, NameBytes: []byte("OEBPS/other"), Name: "OEBPS/other"},
				{Index: 1, NameBytes: []byte("OEBPS/other"), Name: "OEBPS/other"},
			},
		},
		{
			name: "duplicate directory",
			entries: []container.Entry{
				{Index: 0, NameBytes: []byte("OEBPS/dir/"), Name: "OEBPS/dir/", IsDir: true},
				{Index: 1, NameBytes: []byte("OEBPS/dir/"), Name: "OEBPS/dir/", IsDir: true},
			},
		},
		{
			name: "canonical then alias",
			entries: []container.Entry{
				{Index: 0, NameBytes: []byte("OEBPS/alias.xhtml"), Name: "OEBPS/alias.xhtml"},
				{Index: 1, NameBytes: []byte("OEBPS/sub/../alias.xhtml"), Name: "OEBPS/sub/../alias.xhtml"},
			},
		},
		{
			name: "alias then canonical",
			entries: []container.Entry{
				{Index: 0, NameBytes: []byte("OEBPS/sub/../alias.xhtml"), Name: "OEBPS/sub/../alias.xhtml"},
				{Index: 1, NameBytes: []byte("OEBPS/alias.xhtml"), Name: "OEBPS/alias.xhtml"},
			},
		},
		{
			name: "dot alias alone",
			entries: []container.Entry{
				{Index: 0, NameBytes: []byte("OEBPS/./alias.xhtml"), Name: "OEBPS/./alias.xhtml"},
			},
		},
		{
			name: "duplicate invalid utf8 raw name",
			entries: []container.Entry{
				{Index: 0, NameBytes: []byte("OEBPS/\xff"), Name: `OEBPS/\xff`},
				{Index: 1, NameBytes: []byte("OEBPS/\xff"), Name: `OEBPS/\xff`},
			},
		},
	}
	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := buildMemberIndex(tc.entries, DefaultMaxPathBytes, DefaultMaxArchivePathDepth); !errors.Is(err, ErrAmbiguousResource) {
				t.Fatalf("buildMemberIndex(%s) error = %v, want ErrAmbiguousResource", tc.name, err)
			}
		})
	}
}

func TestMemberIndex_PathAndDepthBounds(t *testing.T) {
	exact := []container.Entry{{Index: 0, NameBytes: []byte("a/b/c.xhtml"), Name: "a/b/c.xhtml"}}
	if _, err := buildMemberIndex(exact, len("a/b/c.xhtml"), 2); err != nil {
		t.Fatalf("exact member index bounds failed: %v", err)
	}
	if _, err := buildMemberIndex(exact, len("a/b/c.xhtml")-1, 2); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one-over path length error = %v, want ErrLimitExceeded", err)
	}
	if _, err := buildMemberIndex(exact, 100, 1); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one-over depth error = %v, want ErrLimitExceeded", err)
	}
}
