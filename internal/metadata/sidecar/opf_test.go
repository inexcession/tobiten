package sidecar

import (
	"os"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
	"github.com/inexcession/tobiten/internal/metadata/opf"
)

func TestCommonMetadataProjectionWithOPFAndCalibre(t *testing.T) {
	epubFile, err := os.Open("../opf/testdata/epub3.opf")
	if err != nil {
		t.Fatalf("open epub3.opf: %v", err)
	}
	defer func() { _ = epubFile.Close() }()

	epubMeta, err := ParseOPF(epubFile)
	if err != nil {
		t.Fatalf("ParseOPF(epub3.opf) failed: %v", err)
	}
	if epubMeta.Source != SourceOPF {
		t.Fatalf("got source %q want %q", epubMeta.Source, SourceOPF)
	}
	if epubMeta.Series.Title != "星屑サーガ" || epubMeta.Series.Summary != "" || len(epubMeta.Series.ExternalIDs) != 0 {
		t.Fatalf("OPF series fields must stay separate from volume description/ids: %+v", epubMeta.Series)
	}
	if epubMeta.Volume.Title != "星屑の記録" || epubMeta.Volume.Summary != "Volume one summary with café & naïve details." {
		t.Fatalf("unexpected EPUB volume title/summary: %+v", epubMeta.Volume)
	}
	if epubMeta.Volume.ExternalIDs["isbn"] != "978-4-0000-0001-9" || epubMeta.Volume.ExternalIDs["uuid"] != "11111111-2222-3333-4444-555555555555" {
		t.Fatalf("unexpected EPUB volume identifiers: %+v", epubMeta.Volume.ExternalIDs)
	}
	if epubMeta.Volume.Year == nil || *epubMeta.Volume.Year != 2026 || epubMeta.Volume.Month == nil || *epubMeta.Volume.Month != 4 || epubMeta.Volume.Day == nil || *epubMeta.Volume.Day != 15 {
		t.Fatalf("unexpected EPUB publication date: %v-%v-%v", epubMeta.Volume.Year, epubMeta.Volume.Month, epubMeta.Volume.Day)
	}

	wantCredits := []Credit{
		{Name: "佐藤 花子", Role: domain.CreditRoleAuthor, RawRole: "aut", FileAs: "Sato, Hanako"},
		{Name: "佐藤 花子", Role: domain.CreditRoleArtist, RawRole: "ill", FileAs: "Sato, Hanako"},
		{Name: "José García", Role: domain.CreditRoleTranslator, RawRole: "trl"},
	}
	if len(epubMeta.Volume.Credits) != len(wantCredits) {
		t.Fatalf("got %d EPUB credits, want %d: %+v", len(epubMeta.Volume.Credits), len(wantCredits), epubMeta.Volume.Credits)
	}
	for i, want := range wantCredits {
		if epubMeta.Volume.Credits[i] != want {
			t.Fatalf("epub credit[%d] = %+v, want %+v", i, epubMeta.Volume.Credits[i], want)
		}
	}

	if len(epubMeta.Memberships) != 2 {
		t.Fatalf("got %d EPUB memberships, want 2", len(epubMeta.Memberships))
	}
	m0, m1 := epubMeta.Memberships[0], epubMeta.Memberships[1]
	if !m0.IsPrimary || m0.SeriesTitle != "星屑サーガ" || m0.Kind != domain.MembershipKindSeries || m0.Source != domain.MembershipSourceMetadata || m0.Position == nil || *m0.Position != 1.5 {
		t.Fatalf("unexpected primary membership: %+v", m0)
	}
	if m1.IsPrimary || m1.SeriesTitle != "銀河選集" || m1.Kind != domain.MembershipKindUniverse || m1.Source != domain.MembershipSourceMetadata || m1.Position == nil || *m1.Position != 4 {
		t.Fatalf("unexpected secondary membership: %+v", m1)
	}

	calFile, err := os.Open("../opf/testdata/calibre.opf")
	if err != nil {
		t.Fatalf("open calibre.opf: %v", err)
	}
	defer func() { _ = calFile.Close() }()

	calPkg, err := opf.Parse(calFile)
	if err != nil {
		t.Fatalf("opf.Parse(calibre.opf) failed: %v", err)
	}
	calMeta := FromOPF(calPkg)
	if calMeta.Series.Title != "Überwald" || calMeta.Series.TitleSort != "" || calMeta.Series.Summary != "" {
		t.Fatalf("unexpected Calibre series projection: %+v", calMeta.Series)
	}
	if calMeta.Volume.TitleSort != "Überwald Chronicles: Book Two" {
		t.Fatalf("expected Calibre title_sort on volume, got %+v", calMeta.Volume)
	}
	if calMeta.Volume.ExternalIDs["isbn"] != "9781234567897" || calMeta.Volume.ExternalIDs["calibre"] != "42" || calMeta.Volume.ExternalIDs["uuid"] != "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee" {
		t.Fatalf("unexpected Calibre volume IDs: %+v", calMeta.Volume.ExternalIDs)
	}
	if len(calMeta.Memberships) != 1 || !calMeta.Memberships[0].IsPrimary || calMeta.Memberships[0].Kind != domain.MembershipKindSeries || calMeta.Memberships[0].Position == nil || *calMeta.Memberships[0].Position != 2 {
		t.Fatalf("unexpected Calibre memberships: %+v", calMeta.Memberships)
	}

	ciFile, err := os.Open("testdata/comicinfo.xml")
	if err != nil {
		t.Fatalf("open comicinfo.xml: %v", err)
	}
	defer func() { _ = ciFile.Close() }()

	ciMeta, err := ParseComicInfo(ciFile, comicinfo.Strict)
	if err != nil {
		t.Fatalf("ParseComicInfo failed: %v", err)
	}

	mylarFile, err := os.Open("testdata/series.json")
	if err != nil {
		t.Fatalf("open series.json: %v", err)
	}
	defer func() { _ = mylarFile.Close() }()

	mylarMeta, err := ParseMylar(mylarFile)
	if err != nil {
		t.Fatalf("ParseMylar failed: %v", err)
	}

	// Verify all four sources keep series IDs/summaries distinct from volume IDs/summaries.
	for _, meta := range []Metadata{epubMeta, calMeta, ciMeta} {
		if meta.Series.Summary != "" || len(meta.Series.ExternalIDs) != 0 {
			t.Fatalf("source %s leaked volume fields into series: %+v", meta.Source, meta.Series)
		}
		if meta.Volume.Summary == "" || len(meta.Volume.ExternalIDs) == 0 || len(meta.Memberships) == 0 {
			t.Fatalf("source %s missing expected volume/membership fields: %+v", meta.Source, meta)
		}
	}
	if mylarMeta.Series.Summary == "" || len(mylarMeta.Series.ExternalIDs) == 0 || mylarMeta.Volume.Summary != "" || len(mylarMeta.Volume.ExternalIDs) != 0 {
		t.Fatalf("mylar projection blurred series and volume fields: %+v", mylarMeta)
	}
}

func TestStandaloneCalibreTitleSortStaysOnVolume(t *testing.T) {
	doc := `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="2.0">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>The Watchman's Notes</dc:title>
    <meta name="calibre:title_sort" content="Watchman's Notes, The"/>
  </metadata>
</package>`
	pkg, err := opf.Parse(strings.NewReader(doc))
	if err != nil {
		t.Fatalf("opf.Parse failed: %v", err)
	}
	got := FromOPF(pkg)
	if got.Series.Title != "" || got.Series.TitleSort != "" || len(got.Memberships) != 0 {
		t.Fatalf("standalone book must not populate series fields or memberships: %+v", got)
	}
	if got.Volume.Title != "The Watchman's Notes" || got.Volume.TitleSort != "Watchman's Notes, The" {
		t.Fatalf("unexpected volume title/sort: %+v", got.Volume)
	}
}

func TestMixedOPFAndCalibreMembershipOrderProjection(t *testing.T) {
	tests := []struct {
		name      string
		doc       string
		first     string
		firstPos  float64
		second    string
		secondPos float64
	}{
		{
			name: "calibre_then_opf",
			doc: `<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata>
    <meta name="calibre:series" content="First"/>
    <meta name="calibre:series_index" content="2"/>
    <meta id="c1" property="belongs-to-collection">Second</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">3</meta>
  </metadata>
</package>`,
			first:     "First",
			firstPos:  2,
			second:    "Second",
			secondPos: 3,
		},
		{
			name: "opf_then_calibre",
			doc: `<package xmlns="http://www.idpf.org/2007/opf" version="3.0">
  <metadata>
    <meta id="c1" property="belongs-to-collection">First</meta>
    <meta refines="#c1" property="collection-type">series</meta>
    <meta refines="#c1" property="group-position">1</meta>
    <meta name="calibre:series" content="Second"/>
    <meta name="calibre:series_index" content="2"/>
  </metadata>
</package>`,
			first:     "First",
			firstPos:  1,
			second:    "Second",
			secondPos: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			meta, err := ParseOPF(strings.NewReader(tc.doc))
			if err != nil {
				t.Fatalf("ParseOPF failed: %v", err)
			}
			if meta.Series.Title != tc.first {
				t.Fatalf("Series.Title = %q, want %q", meta.Series.Title, tc.first)
			}
			if len(meta.Memberships) != 2 {
				t.Fatalf("got %d memberships, want 2: %+v", len(meta.Memberships), meta.Memberships)
			}
			m0, m1 := meta.Memberships[0], meta.Memberships[1]
			if !m0.IsPrimary || m0.SeriesTitle != tc.first || m0.Position == nil || *m0.Position != tc.firstPos {
				t.Fatalf("unexpected primary membership: %+v", m0)
			}
			if m1.IsPrimary || m1.SeriesTitle != tc.second || m1.Position == nil || *m1.Position != tc.secondPos {
				t.Fatalf("unexpected secondary membership: %+v", m1)
			}
		})
	}
}
