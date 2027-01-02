package sortkey

import (
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// SeriesInput holds the metadata fields used to derive a series' readable title_sort.
type SeriesInput struct {
	Title         string
	Language      string
	ReadingKana   string
	RomajiTitle   string
	OriginalTitle string
}

// NormalizeReadableSortText returns the canonical readable sort text for s:
// NFC -> Unicode case folding -> NFC, with any run of Unicode whitespace
// collapsed to a single ASCII space and leading/trailing whitespace trimmed.
// Returns "" if s contains only whitespace.
func NormalizeReadableSortText(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return ""
	}
	folded := cases.Fold().String(norm.NFC.String(trimmed))
	normalized := norm.NFC.String(folded)
	return strings.Join(strings.Fields(normalized), " ")
}

// PrimaryLanguageSubtag normalizes a BCP 47 / ISO 639 language tag to the
// canonical primary language code supported for sort rules ("en", "de", "fr",
// "ja"), returning "" for missing or unsupported languages.
func PrimaryLanguageSubtag(lang string) string {
	trimmed := strings.TrimSpace(lang)
	if trimmed == "" {
		return ""
	}
	lower := strings.ToLower(trimmed)
	if idx := strings.IndexAny(lower, "-_"); idx >= 0 {
		lower = lower[:idx]
	}
	switch lower {
	case "en", "eng":
		return "en"
	case "de", "deu", "ger":
		return "de"
	case "fr", "fra", "fre":
		return "fr"
	case "ja", "jpn":
		return "ja"
	default:
		return ""
	}
}

// SeriesTitleSort computes the readable generated series title_sort according
// to ADR-0007 and T17.1 rules:
//   - For Japanese (ja/jpn and subtags): reading_kana -> romaji_title -> original_title -> title.
//   - For missing language with explicit reading_kana: reading_kana.
//   - Otherwise: title.
//
// After normalization, at most one leading article is stripped for supported
// languages (en, de, fr) strictly at token boundaries, only when non-empty
// text remains.
func SeriesTitleSort(in SeriesInput) string {
	langCode := PrimaryLanguageSubtag(in.Language)
	langEmpty := strings.TrimSpace(in.Language) == ""

	var selected string
	switch {
	case langCode == "ja":
		selected = firstNonEmptyNormalized(in.ReadingKana, in.RomajiTitle, in.OriginalTitle, in.Title)
	case langEmpty && NormalizeReadableSortText(in.ReadingKana) != "":
		selected = NormalizeReadableSortText(in.ReadingKana)
	default:
		selected = NormalizeReadableSortText(in.Title)
	}
	if selected == "" {
		return ""
	}
	return stripLeadingArticle(selected, langCode)
}

func firstNonEmptyNormalized(vals ...string) string {
	for _, v := range vals {
		if normVal := NormalizeReadableSortText(v); normVal != "" {
			return normVal
		}
	}
	return ""
}

var spaceArticlesByLang = map[string][]string{
	"en": {"the ", "a ", "an "},
	"de": {"der ", "die ", "das ", "ein ", "eine "},
	"fr": {"le ", "la ", "les ", "un ", "une "},
}

func stripLeadingArticle(normText, langCode string) string {
	if langCode == "fr" {
		for _, prefix := range []string{"l'", "l\u2019"} {
			if strings.HasPrefix(normText, prefix) {
				rest := strings.TrimLeft(normText[len(prefix):], " ")
				if rest != "" {
					return rest
				}
				return normText
			}
		}
	}
	articles := spaceArticlesByLang[langCode]
	for _, art := range articles {
		if strings.HasPrefix(normText, art) {
			rest := normText[len(art):]
			if rest != "" {
				return rest
			}
			return normText
		}
	}
	return normText
}
