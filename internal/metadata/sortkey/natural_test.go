package sortkey_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/metadata/sortkey"
)

func TestNaturalKey_Ordering(t *testing.T) {
	t.Parallel()
	ordered := []string{
		"",
		"book",
		"book 1",
		"book a",
		"v0",
		"v00",
		"v0.05",
		"v0.5",
		"v1",
		"v02",
		"v2",
		"v02 a",
		"v2 b",
		"v9.9",
		"v10",
		"v10.0",
		"v10.00",
		"v10.05",
		"v10.5",
		"v10.50",
		"v10.999",
		"v11",
		"v100",
	}
	for i := 1; i < len(ordered); i++ {
		prev := ordered[i-1]
		curr := ordered[i]
		pk := sortkey.NaturalKey(prev)
		ck := sortkey.NaturalKey(curr)
		if bytes.Compare(pk, ck) >= 0 {
			t.Errorf("expected NaturalKey(%q) < NaturalKey(%q), got %x >= %x", prev, curr, pk, ck)
		}
	}
}

func TestNaturalKey_DecimalWithTrailingText(t *testing.T) {
	t.Parallel()
	ordered := []string{
		"10 a",
		"10.05 a",
		"10.5 a",
		"10.51 a",
		"11 a",
	}
	for i := 1; i < len(ordered); i++ {
		pk := sortkey.NaturalKey(ordered[i-1])
		ck := sortkey.NaturalKey(ordered[i])
		if bytes.Compare(pk, ck) >= 0 {
			t.Errorf("expected NaturalKey(%q) < NaturalKey(%q), got %x >= %x", ordered[i-1], ordered[i], pk, ck)
		}
	}
}

func TestNaturalKey_LargeNumbersAndLengthBoundaries(t *testing.T) {
	t.Parallel()
	n30 := strings.Repeat("9", 30)
	n50 := "1" + strings.Repeat("0", 49)
	n200 := "1" + strings.Repeat("0", 199)
	n200b := "2" + strings.Repeat("0", 199)
	n201 := "1" + strings.Repeat("0", 200)
	n250 := "1" + strings.Repeat("0", 249)
	n500 := "1" + strings.Repeat("0", 499)

	ordered := []string{
		"id " + n30,
		"id " + n50,
		"id " + n200,
		"id " + n200b,
		"id " + n201,
		"id " + n250,
		"id " + n500,
	}
	for i := 1; i < len(ordered); i++ {
		pk := sortkey.NaturalKey(ordered[i-1])
		ck := sortkey.NaturalKey(ordered[i])
		if bytes.Compare(pk, ck) >= 0 {
			t.Errorf("expected len %d < len %d, got %x >= %x", len(ordered[i-1]), len(ordered[i]), pk, ck)
		}
	}
}

func TestNaturalKey_EquivalenceAndPunctuation(t *testing.T) {
	t.Parallel()
	equiv := [][2]string{
		{"Café", "Cafe\u0301"},
		{"がぎぐ", "か\u3099き\u3099く\u3099"},
		{"Vol  2", "vol\t\u30002"},
		{"   ", ""},
		{"Straße", "STRASSE"},
	}
	for _, pair := range equiv {
		a := sortkey.NaturalKey(pair[0])
		b := sortkey.NaturalKey(pair[1])
		if !bytes.Equal(a, b) {
			t.Errorf("expected NaturalKey(%q) == NaturalKey(%q), got %x != %x", pair[0], pair[1], a, b)
		}
	}

	if got := sortkey.NaturalKey("   "); got == nil || len(got) != 0 {
		t.Fatalf("expected non-nil empty key for whitespace, got %#v", got)
	}

	// Trailing dot and leading dot are punctuation, not malformed decimals.
	dotCases := []string{
		"1.2.3",
		"1.2.10",
	}
	if bytes.Compare(sortkey.NaturalKey(dotCases[0]), sortkey.NaturalKey(dotCases[1])) >= 0 {
		t.Errorf("expected %q < %q", dotCases[0], dotCases[1])
	}
	if bytes.Compare(sortkey.NaturalKey("10."), sortkey.NaturalKey("10..5")) >= 0 {
		t.Errorf("expected 10. < 10..5")
	}
	if bytes.Compare(sortkey.NaturalKey(".5"), sortkey.NaturalKey("10")) >= 0 {
		t.Errorf("expected .5 < 10")
	}
}
