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

func TestResolveSidecar_FolderFirstRetainsAllDistinctCollections(t *testing.T) {
	folderFirst := []domain.ResolverName{domain.ResolverFolder, domain.ResolverMetadata, domain.ResolverFilename}
	rel := domain.NewPathIdentity([]byte("Organized Folder/book.epub"))

	t.Run("multiple_collections_and_duplicates", func(t *testing.T) {
		pos1 := 2.0
		pos2 := 5.0
		meta := &sidecar.Metadata{
			Source: sidecar.SourceOPF,
			Memberships: []sidecar.Membership{
				{SeriesTitle: "Main Saga", Kind: domain.MembershipKindSeries, Position: &pos1, IsPrimary: true},
				{SeriesTitle: "Anthology Box", Kind: domain.MembershipKindOther, Position: &pos2},
				{SeriesTitle: "main saga", Kind: domain.MembershipKindOther},
			},
		}
		got, err := resolver.ResolveSidecar(meta, rel, folderFirst)
		if err != nil {
			t.Fatalf("ResolveSidecar: %v", err)
		}
		if got.Standalone || got.Series == nil || got.Series.Source != domain.ResolverFolder || got.Series.Title != "Organized Folder" {
			t.Fatalf("primary = %+v, want folder Organized Folder", got)
		}
		secondary := resolver.SecondarySeriesResolutions(meta, got.Series.Key)
		if len(secondary) != 2 {
			t.Fatalf("secondary len = %d (%+v), want 2", len(secondary), secondary)
		}
		if secondary[0].Series.Title != "Main Saga" || secondary[0].Kind != domain.MembershipKindSeries || secondary[0].Position == nil || *secondary[0].Position != 2.0 {
			t.Fatalf("secondary[0] = %+v", secondary[0])
		}
		if secondary[1].Series.Title != "Anthology Box" || secondary[1].Kind != domain.MembershipKindOther || secondary[1].Position == nil || *secondary[1].Position != 5.0 {
			t.Fatalf("secondary[1] = %+v", secondary[1])
		}
	})

	t.Run("single_collection", func(t *testing.T) {
		pos := 3.0
		meta := &sidecar.Metadata{
			Source: sidecar.SourceOPF,
			Memberships: []sidecar.Membership{
				{SeriesTitle: "Solo Collection", Kind: domain.MembershipKindSeries, Position: &pos, IsPrimary: true},
			},
		}
		got, err := resolver.ResolveSidecar(meta, rel, folderFirst)
		if err != nil {
			t.Fatalf("ResolveSidecar: %v", err)
		}
		if got.Standalone || got.Series == nil || got.Series.Source != domain.ResolverFolder {
			t.Fatalf("primary = %+v, want folder primary", got)
		}
		secondary := resolver.SecondarySeriesResolutions(meta, got.Series.Key)
		if len(secondary) != 1 || secondary[0].Series.Title != "Solo Collection" || secondary[0].Kind != domain.MembershipKindSeries || secondary[0].Position == nil || *secondary[0].Position != 3.0 {
			t.Fatalf("secondary = %+v, want single Solo Collection (series, 3.0)", secondary)
		}
	})

	t.Run("non_first_matching_primary_key_excluded", func(t *testing.T) {
		pos1 := 1.0
		pos2 := 4.0
		meta := &sidecar.Metadata{
			Source: sidecar.SourceOPF,
			Memberships: []sidecar.Membership{
				{SeriesTitle: "Main Saga", Kind: domain.MembershipKindSeries, Position: &pos1, IsPrimary: true},
				{SeriesTitle: "Anthology Box", Kind: domain.MembershipKindOther, Position: &pos2},
			},
		}
		primary := resolver.MetadataSeriesResolution("Anthology Box")
		if primary == nil {
			t.Fatal("expected metadata series resolution")
		}
		secondary := resolver.SecondarySeriesResolutions(meta, primary.Key)
		if len(secondary) != 1 || secondary[0].Series.Title != "Main Saga" || secondary[0].Position == nil || *secondary[0].Position != 1.0 {
			t.Fatalf("secondary = %+v, want only Main Saga (1.0)", secondary)
		}
	})
}
