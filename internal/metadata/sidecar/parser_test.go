package sidecar

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/metadata/comicinfo"
)

func TestParseComicInfoFixture(t *testing.T) {
	f, err := os.Open("testdata/comicinfo.xml")
	if err != nil {
		t.Fatalf("open fixture: %v", err)
	}
	defer func() { _ = f.Close() }()

	meta, err := ParseComicInfo(f, comicinfo.Strict)
	if err != nil {
		t.Fatalf("ParseComicInfo failed: %v", err)
	}
	if meta.Source != SourceComicInfo {
		t.Fatalf("got source %q want %q", meta.Source, SourceComicInfo)
	}
	if meta.Series.Title != "夜の図書室" || meta.Series.Summary != "" || len(meta.Series.ExternalIDs) != 0 {
		t.Fatalf("series fields must stay separate from volume summary/GTIN: %+v", meta.Series)
	}
	if meta.Series.TotalVolumes == nil || *meta.Series.TotalVolumes != 12 {
		t.Fatalf("unexpected series total volumes: %+v", meta.Series.TotalVolumes)
	}
	if meta.Volume.Title != "第1話：静かなページ" || meta.Volume.Summary != "Per-volume café summary distinct from series." {
		t.Fatalf("unexpected volume title/summary: %+v", meta.Volume)
	}
	if meta.Volume.ExternalIDs["gtin"] != "9784000000026" {
		t.Fatalf("unexpected volume external IDs: %+v", meta.Volume.ExternalIDs)
	}
	if len(meta.Volume.Credits) != 4 {
		t.Fatalf("got %d credits, want 4: %+v", len(meta.Volume.Credits), meta.Volume.Credits)
	}
	wantCredits := []Credit{
		{Name: "高橋 葵", Role: domain.CreditRoleWriter},
		{Name: "鈴木 健太", Role: domain.CreditRoleWriter},
		{Name: "山田 太郎", Role: domain.CreditRolePenciller},
		{Name: "José García", Role: domain.CreditRoleTranslator},
	}
	for i, want := range wantCredits {
		if meta.Volume.Credits[i] != want {
			t.Fatalf("credit[%d] = %+v, want %+v", i, meta.Volume.Credits[i], want)
		}
	}
	if len(meta.Volume.Entities) != 4 || meta.Volume.Entities[0].Kind != domain.EntityKindCharacter || meta.Volume.Entities[2].Kind != domain.EntityKindTeam || meta.Volume.Entities[3].Kind != domain.EntityKindLocation {
		t.Fatalf("unexpected entities: %+v", meta.Volume.Entities)
	}
	if len(meta.Memberships) != 1 || !meta.Memberships[0].IsPrimary || meta.Memberships[0].SeriesTitle != "夜の図書室" || meta.Memberships[0].Position == nil || *meta.Memberships[0].Position != 1.5 || meta.Memberships[0].Source != domain.MembershipSourceMetadata {
		t.Fatalf("unexpected memberships: %+v", meta.Memberships)
	}
}

func TestParseComicInfoLimitsAndSafety(t *testing.T) {
	base := `<ComicInfo><Series>X</Series></ComicInfo>`
	exact := append([]byte(base), bytes.Repeat([]byte(" "), MaxComicInfoBytes-len(base))...)
	if _, err := ParseComicInfo(bytes.NewReader(exact), comicinfo.Strict); err != nil {
		t.Fatalf("exact MaxComicInfoBytes rejected: %v", err)
	}
	over := append(append([]byte(nil), exact...), ' ')
	if _, err := ParseComicInfo(bytes.NewReader(over), comicinfo.Strict); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("MaxComicInfoBytes+1 got err=%v want ErrTooLarge", err)
	}
	if _, err := ParseComicInfo(nil, comicinfo.Strict); !errors.Is(err, ErrNilReader) {
		t.Fatalf("nil reader got err=%v want ErrNilReader", err)
	}
	dtd := `<!DOCTYPE ComicInfo [<!ENTITY ext SYSTEM "http://127.0.0.1:1/never">]><ComicInfo/>`
	if _, err := ParseComicInfo(strings.NewReader(dtd), comicinfo.Lenient); err == nil {
		t.Fatal("expected DTD rejection from ComicInfo")
	}
}

func TestParseMylarFixture(t *testing.T) {
	f, err := os.Open("testdata/series.json")
	if err != nil {
		t.Fatalf("open fixture: %v", err)
	}
	defer func() { _ = f.Close() }()

	meta, err := ParseMylar(f)
	if err != nil {
		t.Fatalf("ParseMylar failed: %v", err)
	}
	if meta.Source != SourceMylar {
		t.Fatalf("got source %q want %q", meta.Source, SourceMylar)
	}
	s := meta.Series
	if s.Title != "夜の図書室" || s.Publisher != "北風出版" || s.Imprint != "夜行文庫" || s.Status != domain.SeriesStatusOngoing {
		t.Fatalf("unexpected series fields: %+v", s)
	}
	if s.Summary != "Series-level description with naïve & café notes." {
		t.Fatalf("unexpected series summary: %q", s.Summary)
	}
	if s.ExternalIDs["comicvine"] != "98765" {
		t.Fatalf("unexpected series external IDs: %+v", s.ExternalIDs)
	}
	if s.ReleaseYear == nil || *s.ReleaseYear != 2025 || s.TotalVolumes == nil || *s.TotalVolumes != 12 {
		t.Fatalf("unexpected year/total: %+v %+v", s.ReleaseYear, s.TotalVolumes)
	}
	if meta.Volume.Summary != "" || len(meta.Volume.ExternalIDs) != 0 || len(meta.Volume.Credits) != 0 {
		t.Fatalf("mylar series.json must not synthesize volume fields: %+v", meta.Volume)
	}
}

func TestParseMylarLimitsExactAndOneOver(t *testing.T) {
	t.Run("bytes", func(t *testing.T) {
		base := `{"metadata":{"name":"ok"}}`
		exact := append([]byte(base), bytes.Repeat([]byte(" "), MaxMylarBytes-len(base))...)
		if _, err := ParseMylar(bytes.NewReader(exact)); err != nil {
			t.Fatalf("exact MaxMylarBytes rejected: %v", err)
		}
		over := append(append([]byte(nil), exact...), ' ')
		if _, err := ParseMylar(bytes.NewReader(over)); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("MaxMylarBytes+1 got err=%v want ErrTooLarge", err)
		}
	})

	t.Run("depth", func(t *testing.T) {
		makeDepth := func(depth int) string {
			// root { (1), metadata { (2), extra [ (3..depth)
			nested := depth - 2
			return `{"metadata":{"name":"ok","extra":` + strings.Repeat("[", nested) + strings.Repeat("]", nested) + `}}`
		}
		if _, err := ParseMylar(strings.NewReader(makeDepth(MaxJSONDepth))); err != nil {
			t.Fatalf("exact MaxJSONDepth rejected: %v", err)
		}
		if _, err := ParseMylar(strings.NewReader(makeDepth(MaxJSONDepth + 1))); !errors.Is(err, ErrMaxDepth) {
			t.Fatalf("MaxJSONDepth+1 got err=%v want ErrMaxDepth", err)
		}
	})

	t.Run("tokens", func(t *testing.T) {
		makeTokens := func(total int) string {
			// {"metadata":{"x":[...]}} -> 8 outer tokens + elems
			elems := total - 8
			var b strings.Builder
			b.WriteString(`{"metadata":{"x":[`)
			for i := range elems {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteByte('0')
			}
			b.WriteString(`]}}`)
			return b.String()
		}
		if _, err := ParseMylar(strings.NewReader(makeTokens(MaxJSONTokens))); err != nil {
			t.Fatalf("exact MaxJSONTokens rejected: %v", err)
		}
		if _, err := ParseMylar(strings.NewReader(makeTokens(MaxJSONTokens + 1))); !errors.Is(err, ErrMaxWork) {
			t.Fatalf("MaxJSONTokens+1 got err=%v want ErrMaxWork", err)
		}
	})
}

func TestParseMylarRejectsMalformed(t *testing.T) {
	tests := []struct {
		name string
		data []byte
		want error
	}{
		{name: "trailing_object", data: []byte(`{"metadata":{"name":"a"}}{"metadata":{"name":"b"}}`), want: ErrMalformedJSON},
		{name: "trailing_scalar", data: []byte(`{"metadata":{"name":"a"}} 42`), want: ErrMalformedJSON},
		{name: "root_array", data: []byte(`[{"metadata":{"name":"a"}}]`), want: ErrMalformedJSON},
		{name: "duplicate_key", data: []byte(`{"metadata":{"name":"a","name":"b"}}`), want: ErrMalformedJSON},
		{name: "invalid_utf8", data: []byte{'{', '"', 'a', '"', ':', '"', 0xff, '"', '}'}, want: ErrMalformedJSON},
		{name: "missing_metadata", data: []byte(`{"version":"1.0.2"}`), want: ErrInvalidMylar},
		{name: "unsupported_type", data: []byte(`{"metadata":{"type":"movie","name":"a"}}`), want: ErrInvalidMylar},
		{name: "nil_reader", data: nil, want: ErrNilReader},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			if tc.name == "nil_reader" {
				_, err = ParseMylar(nil)
			} else {
				_, err = ParseMylar(bytes.NewReader(tc.data))
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("got err=%v want %v", err, tc.want)
			}
		})
	}
}

func TestParseMylarStringScalarsAndStatusFallback(t *testing.T) {
	doc := `{"version":"1.0.2","metadata":{"comicid":"123","year":"2024","total_issues":"6","description_formatted":"Formatted","status":"Ended","name":"Test"}}`
	meta, err := ParseMylar(strings.NewReader(doc))
	if err != nil {
		t.Fatalf("ParseMylar failed: %v", err)
	}
	if meta.Series.ExternalIDs["comicvine"] != "123" || meta.Series.Status != domain.SeriesStatusEnded || meta.Series.Summary != "Formatted" {
		t.Fatalf("unexpected metadata: %+v", meta.Series)
	}
	if meta.Series.ReleaseYear == nil || *meta.Series.ReleaseYear != 2024 || meta.Series.TotalVolumes == nil || *meta.Series.TotalVolumes != 6 {
		t.Fatalf("unexpected numeric fields: %+v", meta.Series)
	}
}

func TestParseMylarCaseAliasesAndExtensions(t *testing.T) {
	rejects := []struct {
		name string
		doc  string
	}{
		{
			name: "root_alias_collision",
			doc:  `{"metadata":{"name":"First","comicid":123},"Metadata":{"name":"Other"}}`,
		},
		{
			name: "nested_metadata_alias_collision",
			doc:  `{"metadata":{"name":"First","Name":"Second"}}`,
		},
		{
			name: "root_only_alias",
			doc:  `{"Metadata":{"name":"Only"}}`,
		},
		{
			name: "metadata_only_alias",
			doc:  `{"metadata":{"name":"Ok","ComicID":123}}`,
		},
		{
			name: "version_alias",
			doc:  `{"Version":"1.0.2","metadata":{"name":"Ok"}}`,
		},
	}
	for _, tc := range rejects {
		t.Run(tc.name, func(t *testing.T) {
			meta, err := ParseMylar(strings.NewReader(tc.doc))
			if !errors.Is(err, ErrMalformedJSON) {
				t.Fatalf("got err=%v want ErrMalformedJSON", err)
			}
			if meta.Source != "" || meta.Series.Title != "" || len(meta.Series.ExternalIDs) != 0 {
				t.Fatalf("expected zero metadata on error, got %+v", meta)
			}
		})
	}

	// Ordinary canonical keys and unrelated extension keys (including differing cases) remain accepted.
	doc := `{"version":"1.0.2","ext":"a","Ext":"b","metadata":{"name":"Ordinary","comicid":456,"customExt":"1","CustomExt":"2","extra":{"name":"x","Name":"y"}}}`
	meta, err := ParseMylar(strings.NewReader(doc))
	if err != nil {
		t.Fatalf("expected valid mylar with distinct extensions, got: %v", err)
	}
	if meta.Series.Title != "Ordinary" || meta.Series.ExternalIDs["comicvine"] != "456" {
		t.Fatalf("unexpected series metadata: %+v", meta.Series)
	}
}

func TestParseMylarRejectsEscapedNULAndValidateMetadata(t *testing.T) {
	nulCases := []struct {
		name string
		doc  string
	}{
		{"name", `{"metadata":{"name":"Title\u0000"}}`},
		{"publisher", `{"metadata":{"name":"OK","publisher":"Pub\u0000"}}`},
		{"imprint", `{"metadata":{"name":"OK","imprint":"Imp\u0000"}}`},
		{"description_text", `{"metadata":{"name":"OK","description_text":"Desc\u0000"}}`},
		{"description_formatted", `{"metadata":{"name":"OK","description_text":"Safe","description_formatted":"Bad\u0000"}}`},
		{"age_rating", `{"metadata":{"name":"OK","age_rating":"16\u0000"}}`},
		{"status", `{"metadata":{"name":"OK","status":"Ended\u0000"}}`},
		{"comicid", `{"metadata":{"name":"OK","comicid":"123\u0000"}}`},
		{"year", `{"metadata":{"name":"OK","year":"2020\u0000"}}`},
		{"total_issues", `{"metadata":{"name":"OK","total_issues":"5\u0000"}}`},
		{"type", `{"metadata":{"type":"comicSeries\u0000","name":"OK"}}`},
	}
	for _, tc := range nulCases {
		t.Run("mylar_nul_"+tc.name, func(t *testing.T) {
			meta, err := ParseMylar(strings.NewReader(tc.doc))
			if !errors.Is(err, ErrMalformedJSON) || !errors.Is(err, ErrInvalidString) {
				t.Fatalf("expected ErrMalformedJSON+ErrInvalidString, got err=%v meta=%+v", err, meta)
			}
			if meta.Source != "" || meta.Series.Title != "" || len(meta.Series.ExternalIDs) != 0 {
				t.Fatalf("expected empty metadata on NUL failure, got %+v", meta)
			}
		})
	}

	okMeta, err := ParseMylar(strings.NewReader(`{"metadata":{"name":"夜の図書室 — Café","publisher":"北風出版"}}`))
	if err != nil {
		t.Fatalf("valid international Mylar text rejected: %v", err)
	}
	if okMeta.Series.Title != "夜の図書室 — Café" {
		t.Fatalf("unexpected title: %q", okMeta.Series.Title)
	}

	bad := []Metadata{
		{Series: SeriesMetadata{ExternalIDs: map[string]string{"bad\x00key": "v"}}},
		{Series: SeriesMetadata{ExternalIDs: map[string]string{"k": "bad\x00val"}}},
		{Volume: VolumeMetadata{ExternalIDs: map[string]string{"k\xff": "v"}}},
		{Volume: VolumeMetadata{Tags: []string{"ok", "bad\x00tag"}}},
		{Volume: VolumeMetadata{Credits: []Credit{{Name: "A\x00B"}}}},
		{Volume: VolumeMetadata{Entities: []Entity{{Name: "C\xffD"}}}},
		{Memberships: []Membership{{SeriesTitle: "M\x00S"}}},
	}
	for i, m := range bad {
		if err := ValidateMetadata(m); !errors.Is(err, ErrInvalidString) {
			t.Fatalf("case %d: expected ErrInvalidString, got %v", i, err)
		}
	}
}
