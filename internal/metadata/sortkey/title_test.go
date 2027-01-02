package sortkey_test

import (
	"testing"

	"github.com/inexcession/tobiten/internal/metadata/sortkey"
)

func TestNormalizeReadableSortText(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"whitespace only", " \t\n\u3000\u00a0 ", ""},
		{"ordinary", "Alpha Curated", "alpha curated"},
		{"leading tab", "\tZulu", "zulu"},
		{"trailing backslash", `Story\`, `story\`},
		{"collapsed spaces", "  One   \t\u3000  Piece  ", "one piece"},
		{"nfc nfd cafe", "Cafe\u0301", "café"},
		{"german sharp s", "Straße", "strasse"},
		{"japanese dakuten nfd", "か\u3099き", "がき"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := sortkey.NormalizeReadableSortText(tc.in); got != tc.want {
				t.Fatalf("NormalizeReadableSortText(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestPrimaryLanguageSubtag(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"en", "en"},
		{"EN-US", "en"},
		{"eng_GB", "en"},
		{"de", "de"},
		{"de-AT", "de"},
		{"deu", "de"},
		{"ger", "de"},
		{"fr", "fr"},
		{"fr-CA", "fr"},
		{"fra", "fr"},
		{"fre", "fr"},
		{"ja", "ja"},
		{"ja-JP", "ja"},
		{"jpn", "ja"},
		{"es", ""},
		{"ko-KR", ""},
		{"english", ""},
	}
	for _, tc := range cases {
		if got := sortkey.PrimaryLanguageSubtag(tc.in); got != tc.want {
			t.Errorf("PrimaryLanguageSubtag(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestSeriesTitleSort(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   sortkey.SeriesInput
		want string
	}{
		// English articles & boundaries
		{"en the", sortkey.SeriesInput{Title: "The Batman", Language: "en"}, "batman"},
		{"en a", sortkey.SeriesInput{Title: "A Silent Voice", Language: "en-US"}, "silent voice"},
		{"en an", sortkey.SeriesInput{Title: "An Example", Language: "eng"}, "example"},
		{"en only one strip", sortkey.SeriesInput{Title: "The The Band", Language: "en"}, "the band"},
		{"en theater untouched", sortkey.SeriesInput{Title: "Theater", Language: "en"}, "theater"},
		{"en another untouched", sortkey.SeriesInput{Title: "Another", Language: "en"}, "another"},
		{"en apple untouched", sortkey.SeriesInput{Title: "Apple", Language: "en"}, "apple"},
		{"en a-team untouched", sortkey.SeriesInput{Title: "A-Team", Language: "en"}, "a-team"},
		{"en bare the untouched", sortkey.SeriesInput{Title: "The", Language: "en"}, "the"},

		// German articles & boundaries
		{"de der", sortkey.SeriesInput{Title: "Der Turm", Language: "de"}, "turm"},
		{"de die", sortkey.SeriesInput{Title: "Die Verwandlung", Language: "de-DE"}, "verwandlung"},
		{"de das", sortkey.SeriesInput{Title: "Das Kapital", Language: "deu"}, "kapital"},
		{"de ein", sortkey.SeriesInput{Title: "Ein Held", Language: "ger"}, "held"},
		{"de eine", sortkey.SeriesInput{Title: "Eine Stadt", Language: "de"}, "stadt"},
		{"de deranged untouched", sortkey.SeriesInput{Title: "Deranged", Language: "de"}, "deranged"},
		{"de diesel untouched", sortkey.SeriesInput{Title: "Diesel", Language: "de"}, "diesel"},
		{"de dashed untouched", sortkey.SeriesInput{Title: "Dashed", Language: "de"}, "dashed"},
		{"de bare der untouched", sortkey.SeriesInput{Title: "Der", Language: "de"}, "der"},

		// French articles & boundaries
		{"fr le", sortkey.SeriesInput{Title: "Le Petit Prince", Language: "fr"}, "petit prince"},
		{"fr la", sortkey.SeriesInput{Title: "La Haine", Language: "fr-FR"}, "haine"},
		{"fr les", sortkey.SeriesInput{Title: "Les Misérables", Language: "fra"}, "misérables"},
		{"fr un", sortkey.SeriesInput{Title: "Un Monde", Language: "fre"}, "monde"},
		{"fr une", sortkey.SeriesInput{Title: "Une Histoire", Language: "fr"}, "histoire"},
		{"fr l ascii apostrophe", sortkey.SeriesInput{Title: "L'Incal", Language: "fr"}, "incal"},
		{"fr l curly apostrophe", sortkey.SeriesInput{Title: "L\u2019Étranger", Language: "fr"}, "étranger"},
		{"fr l space after apostrophe", sortkey.SeriesInput{Title: "L' Arabe du futur", Language: "fr"}, "arabe du futur"},
		{"fr labyrinthe untouched", sortkey.SeriesInput{Title: "Labyrinthe", Language: "fr"}, "labyrinthe"},
		{"fr lesotho untouched", sortkey.SeriesInput{Title: "Lesotho", Language: "fr"}, "lesotho"},
		{"fr legende untouched", sortkey.SeriesInput{Title: "Légende", Language: "fr"}, "légende"},
		{"fr bare les untouched", sortkey.SeriesInput{Title: "Les", Language: "fr"}, "les"},
		{"fr bare l' untouched", sortkey.SeriesInput{Title: "L'", Language: "fr"}, "l'"},

		// Japanese precedence: kana -> romaji -> original -> display title
		{
			"ja kana wins",
			sortkey.SeriesInput{
				Title:         "Attack on Titan",
				Language:      "ja",
				ReadingKana:   "しんげきのきょじん",
				RomajiTitle:   "Shingeki no Kyojin",
				OriginalTitle: "進撃の巨人",
			},
			"しんげきのきょじん",
		},
		{
			"ja romaji fallback",
			sortkey.SeriesInput{
				Title:         "Attack on Titan",
				Language:      "ja-JP",
				ReadingKana:   "   ",
				RomajiTitle:   "Shingeki no Kyojin",
				OriginalTitle: "進撃の巨人",
			},
			"shingeki no kyojin",
		},
		{
			"ja original fallback",
			sortkey.SeriesInput{
				Title:         "Attack on Titan",
				Language:      "jpn",
				OriginalTitle: "進撃の巨人",
			},
			"進撃の巨人",
		},
		{
			"ja display fallback",
			sortkey.SeriesInput{
				Title:    "The Display",
				Language: "ja",
			},
			"the display",
		},

		// Missing or unsupported language
		{
			"missing lang with kana uses kana",
			sortkey.SeriesInput{
				Title:       "進撃の巨人",
				ReadingKana: "しんげきのきょじん",
			},
			"しんげきのきょじん",
		},
		{
			"missing lang without kana keeps leading the",
			sortkey.SeriesInput{Title: "The Batman"},
			"the batman",
		},
		{
			"missing lang ignores romaji and original",
			sortkey.SeriesInput{
				Title:         "Display Title",
				RomajiTitle:   "Romaji",
				OriginalTitle: "Original",
			},
			"display title",
		},
		{
			"unsupported lang ignores kana and articles",
			sortkey.SeriesInput{
				Title:       "The Batman",
				Language:    "es",
				ReadingKana: "かな",
			},
			"the batman",
		},
		{"blank title", sortkey.SeriesInput{Title: "   "}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := sortkey.SeriesTitleSort(tc.in); got != tc.want {
				t.Fatalf("SeriesTitleSort(%+v) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
