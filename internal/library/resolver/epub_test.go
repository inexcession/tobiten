package resolver_test

import (
	"testing"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/library/resolver"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
	"github.com/inexcession/tobiten/internal/metadata/sidecar"
)

func TestResolveSidecar_PrimarySecondaryAndComicInfoParity(t *testing.T) {
	pos1 := 1.0
	pos2 := 3.5
	meta := &sidecar.Metadata{
		Source: sidecar.SourceOPF,
		Memberships: []sidecar.Membership{
			{SeriesTitle: "Main Saga", Kind: domain.MembershipKindSeries, Position: &pos1, IsPrimary: true},
			{SeriesTitle: "Anthology Box", Kind: domain.MembershipKindOther, Position: &pos2},
			{SeriesTitle: "Main Saga", Kind: domain.MembershipKindOther}, // duplicate of primary -> excluded
			{SeriesTitle: "anthology box", Kind: domain.MembershipKindOther},
		},
	}

	rel := domain.NewPathIdentity([]byte("books/book.epub"))
	got, err := resolver.ResolveSidecar(meta, rel, domain.DefaultResolverChain())
	if err != nil {
		t.Fatalf("ResolveSidecar: %v", err)
	}
	if got.Standalone || got.Series == nil || got.Series.Title != "Main Saga" {
		t.Fatalf("unexpected primary resolution: %+v", got)
	}
	if got.Number == nil || *got.Number != 1.0 {
		t.Fatalf("Number = %v, want 1.0", got.Number)
	}

	// Verify resolver key parity with ComicInfo for the same series title.
	ciGot, err := resolver.Resolve(&comicinfo.Metadata{Series: "Main Saga", Number: "1"}, rel, domain.DefaultResolverChain())
	if err != nil {
		t.Fatalf("Resolve(ComicInfo): %v", err)
	}
	if ciGot.Series == nil || ciGot.Series.Key != got.Series.Key {
		t.Fatalf("key mismatch: EPUB=%q ComicInfo=%v", got.Series.Key, ciGot.Series)
	}

	secondary := resolver.SecondarySeriesResolutions(meta, got.Series.Key)
	if len(secondary) != 1 || secondary[0].Series.Title != "Anthology Box" || secondary[0].Position == nil || *secondary[0].Position != 3.5 {
		t.Fatalf("secondary = %+v, want single Anthology Box at 3.5", secondary)
	}

	// Standalone EPUB with no memberships falls back through folder/filename chain.
	emptyRes, err := resolver.ResolveSidecar(&sidecar.Metadata{Source: sidecar.SourceOPF}, domain.NewPathIdentity([]byte("standalone.epub")), domain.DefaultResolverChain())
	if err != nil {
		t.Fatalf("ResolveSidecar(standalone): %v", err)
	}
	if !emptyRes.Standalone || emptyRes.Series != nil {
		t.Fatalf("expected standalone fallback, got %+v", emptyRes)
	}
}
