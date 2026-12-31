package domain

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestPathIdentity_NFCAndNFD(t *testing.T) {
	cases := []struct {
		name      string
		nfc       []byte
		nfd       []byte
		wantMatch string
	}{
		{
			name:      "hiragana dakuten",
			nfc:       []byte("Series/\u304c/v01.cbz"),       // が (U+304C)
			nfd:       []byte("Series/\u304b\u3099/v01.cbz"), // か + U+3099
			wantMatch: "Series/\u304c/v01.cbz",
		},
		{
			name:      "latin acute accent",
			nfc:       []byte("Caf\u00e9/Tome 1.cbz"),  // é (U+00E9)
			nfd:       []byte("Cafe\u0301/Tome 1.cbz"), // e + U+0301
			wantMatch: "Caf\u00e9/Tome 1.cbz",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if bytes.Equal(tc.nfc, tc.nfd) {
				t.Fatal("test setup error: NFC and NFD byte slices must differ")
			}

			nfcID, err := NewRelativePathIdentity(tc.nfc)
			if err != nil {
				t.Fatalf("NewRelativePathIdentity(nfc) failed: %v", err)
			}
			nfdID, err := NewRelativePathIdentity(tc.nfd)
			if err != nil {
				t.Fatalf("NewRelativePathIdentity(nfd) failed: %v", err)
			}

			if bytes.Equal(nfcID.Bytes, nfdID.Bytes) {
				t.Fatalf("expected distinct raw bytes for NFC (%x) and NFD (%x)", nfcID.Bytes, nfdID.Bytes)
			}
			if !bytes.Equal(nfcID.Bytes, tc.nfc) {
				t.Fatalf("expected NFC raw bytes %x, got %x", tc.nfc, nfcID.Bytes)
			}
			if !bytes.Equal(nfdID.Bytes, tc.nfd) {
				t.Fatalf("expected NFD raw bytes %x, got %x", tc.nfd, nfdID.Bytes)
			}

			if nfcID.InvalidUTF8 || nfdID.InvalidUTF8 {
				t.Fatalf("expected InvalidUTF8=false for valid NFC/NFD paths, got nfc=%v nfd=%v", nfcID.InvalidUTF8, nfdID.InvalidUTF8)
			}
			if nfcID.Display != string(tc.nfc) {
				t.Fatalf("expected valid NFC name unchanged in Display %q, got %q", string(tc.nfc), nfcID.Display)
			}
			if nfdID.Display != string(tc.nfd) {
				t.Fatalf("expected valid NFD name unchanged in Display %q, got %q", string(tc.nfd), nfdID.Display)
			}
			if nfcID.Match != tc.wantMatch || nfdID.Match != tc.wantMatch {
				t.Fatalf("expected shared NFC match key %q, got nfc=%q nfd=%q", tc.wantMatch, nfcID.Match, nfdID.Match)
			}
		})
	}
}

func TestPathIdentity_InvalidUTF8DisplayAndValidPassThrough(t *testing.T) {
	cases := []struct {
		name        string
		raw         []byte
		wantDisplay string
		wantMatch   string
		wantInvalid bool
	}{
		{
			name:        "leading invalid bytes",
			raw:         []byte{0xff, 0xfe, '/', 'b', 'o', 'o', 'k', '.', 'c', 'b', 'z'},
			wantDisplay: `\xff\xfe/book.cbz`,
			wantMatch:   `\xff\xfe/book.cbz`,
			wantInvalid: true,
		},
		{
			name:        "truncated utf8 sequence before ascii",
			raw:         []byte{'s', 'u', 'b', '/', 0xc3, 'a', '.', 'c', 'b', 'z'},
			wantDisplay: `sub/\xc3a.cbz`,
			wantMatch:   `sub/\xc3a.cbz`,
			wantInvalid: true,
		},
		{
			name:        "invalid 3-byte prefix and NFD suffix",
			raw:         append([]byte{0xe3, 0x81, '/'}, []byte("\u304b\u3099.cbz")...),
			wantDisplay: `\xe3\x81/` + "\u304b\u3099.cbz",
			wantMatch:   `\xe3\x81/` + "\u304c.cbz",
			wantInvalid: true,
		},
		{
			name:        "valid literal backslash-xhh passes through unchanged",
			raw:         []byte(`\xff/book.cbz`),
			wantDisplay: `\xff/book.cbz`,
			wantMatch:   `\xff/book.cbz`,
			wantInvalid: false,
		},
		{
			name:        "valid POSIX punctuation preserved unchanged",
			raw:         []byte(`dir/a:..\sample.cbz`),
			wantDisplay: `dir/a:..\sample.cbz`,
			wantMatch:   `dir/a:..\sample.cbz`,
			wantInvalid: false,
		},
		{
			name:        "valid encoded U+FFFD replacement character",
			raw:         []byte("\ufffd/book.cbz"),
			wantDisplay: "\ufffd/book.cbz",
			wantMatch:   "\ufffd/book.cbz",
			wantInvalid: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := NewPathIdentity(tc.raw)
			if !bytes.Equal(id.Bytes, tc.raw) {
				t.Fatalf("expected raw bytes %x preserved, got %x", tc.raw, id.Bytes)
			}
			if !utf8.ValidString(id.Display) {
				t.Fatalf("expected valid UTF-8 display text, got %x", []byte(id.Display))
			}
			if !utf8.ValidString(id.Match) {
				t.Fatalf("expected valid UTF-8 match key, got %x", []byte(id.Match))
			}
			if id.Display != tc.wantDisplay {
				t.Fatalf("expected Display %q, got %q", tc.wantDisplay, id.Display)
			}
			if id.Match != tc.wantMatch {
				t.Fatalf("expected Match %q, got %q", tc.wantMatch, id.Match)
			}
			if id.InvalidUTF8 != tc.wantInvalid {
				t.Fatalf("expected InvalidUTF8=%v, got %v", tc.wantInvalid, id.InvalidUTF8)
			}
		})
	}
}

func TestPathIdentity_ClonesInputBytes(t *testing.T) {
	raw := []byte("Series/v01.cbz")
	id, err := NewRelativePathIdentity(raw)
	if err != nil {
		t.Fatalf("NewRelativePathIdentity failed: %v", err)
	}
	raw[0] = 'X'
	if string(id.Bytes) != "Series/v01.cbz" {
		t.Fatalf("expected cloned bytes unaffected by caller mutation, got %q", id.Bytes)
	}
}

func TestValidateRelativePathBytes_MatchesMediaAssetTable(t *testing.T) {
	goodPaths := [][]byte{
		[]byte("Series/v01.cbz"),
		[]byte("a:sample.cbz"),
		[]byte(`\sample.cbz`),
		[]byte(`..\sample.cbz`),
		[]byte(`dir/a:sample.cbz`),
		[]byte(`dir/\sample.cbz`),
		[]byte(".hidden.cbz"),
		[]byte("..dots.cbz"),
		{0xff, 0xfe, '/', 'b', 'o', 'o', 'k', '.', 'c', 'b', 'z'},
	}
	for _, p := range goodPaths {
		if err := ValidateRelativePathBytes(p); err != nil {
			t.Errorf("ValidateRelativePathBytes(%q) unexpected error: %v", p, err)
		}
		if _, err := NewRelativePathIdentity(p); err != nil {
			t.Errorf("NewRelativePathIdentity(%q) unexpected error: %v", p, err)
		}
	}

	badPaths := [][]byte{
		nil,
		{},
		[]byte("/abs/path.cbz"),
		[]byte("../escape.cbz"),
		[]byte("sub/../../escape.cbz"),
		[]byte("sub/.."),
		[]byte("."),
		[]byte("./book.cbz"),
		[]byte("sub//book.cbz"),
		[]byte("sub/"),
		[]byte("nul\x00byte.cbz"),
		[]byte(".."),
		[]byte("sub/./book.cbz"),
	}
	for _, p := range badPaths {
		if err := ValidateRelativePathBytes(p); !errors.Is(err, ErrInvalidAssetPath) {
			t.Errorf("ValidateRelativePathBytes(%q) expected ErrInvalidAssetPath, got %v", p, err)
		}
		if _, err := NewRelativePathIdentity(p); !errors.Is(err, ErrInvalidAssetPath) {
			t.Errorf("NewRelativePathIdentity(%q) expected ErrInvalidAssetPath, got %v", p, err)
		}
	}
}

func TestValidateRootPathBytes(t *testing.T) {
	goodRoots := [][]byte{
		[]byte("/"),
		[]byte("/var/media"),
		[]byte("/var/media/"),
		{'/', 'm', 'n', 't', '/', 0xff, 0xfe},
	}
	for _, r := range goodRoots {
		id, err := NewRootPathIdentity(r)
		if err != nil {
			t.Errorf("NewRootPathIdentity(%x) unexpected error: %v", r, err)
		}
		if !bytes.Equal(id.Bytes, r) {
			t.Errorf("expected root bytes %x preserved, got %x", r, id.Bytes)
		}
	}

	badRoots := [][]byte{
		nil,
		{},
		[]byte("relative/root"),
		[]byte("."),
		[]byte("/var/\x00media"),
	}
	for _, r := range badRoots {
		if err := ValidateRootPathBytes(r); !errors.Is(err, ErrInvalidRootPath) {
			t.Errorf("ValidateRootPathBytes(%q) expected ErrInvalidRootPath, got %v", r, err)
		}
		if _, err := NewRootPathIdentity(r); !errors.Is(err, ErrInvalidRootPath) {
			t.Errorf("NewRootPathIdentity(%q) expected ErrInvalidRootPath, got %v", r, err)
		}
	}
}

func TestFormatDiagnosticText(t *testing.T) {
	const suffix = "... [truncated]"
	const prefixLimit = MaxDiagnosticTextBytes - len(suffix)

	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: ""},
		{name: "plain ascii", in: "open failed: permission denied", want: "open failed: permission denied"},
		{name: "valid multibyte utf8 and replacement rune", in: "Café/\u304c/\u304b\u3099/\ufffd/😀", want: "Café/\u304c/\u304b\u3099/\ufffd/😀"},
		{name: "literal escape-looking text preserved", in: `literal \x00 \xe9 \xff \n`, want: `literal \x00 \xe9 \xff \n`},
		{name: "nul escaped", in: "a\x00b\x00", want: `a\x00b\x00`},
		{name: "invalid utf8 and nul match lowercase convention", in: "open /mnt/S\xe9rie\x00/\xff\xfe/x.cbz", want: `open /mnt/S\xe9rie\x00/\xff\xfe/x.cbz`},
		{name: "truncated utf8 prefix before ascii", in: "sub/\xc3a.cbz", want: `sub/\xc3a.cbz`},
		{name: "overlong nul and surrogate bytes", in: "\xc0\x80:\xed\xa0\x80", want: `\xc0\x80:\xed\xa0\x80`},
		{name: "exact cap valid ascii", in: strings.Repeat("a", MaxDiagnosticTextBytes), want: strings.Repeat("a", MaxDiagnosticTextBytes)},
		{name: "one over cap valid ascii", in: strings.Repeat("a", MaxDiagnosticTextBytes+1), want: strings.Repeat("a", prefixLimit) + suffix},
		{name: "escaped invalid byte fits exact cap", in: strings.Repeat("a", MaxDiagnosticTextBytes-4) + "\xe9", want: strings.Repeat("a", MaxDiagnosticTextBytes-4) + `\xe9`},
		{name: "escaped invalid byte overflows cap by one", in: strings.Repeat("a", MaxDiagnosticTextBytes-3) + "\xe9", want: strings.Repeat("a", prefixLimit) + suffix},
		{name: "escaped nul overflows cap", in: strings.Repeat("a", MaxDiagnosticTextBytes-1) + "\x00", want: strings.Repeat("a", prefixLimit) + suffix},
		{name: "multibyte rune straddling prefix boundary", in: strings.Repeat("a", prefixLimit-2) + "😀" + strings.Repeat("z", 32), want: strings.Repeat("a", prefixLimit-2) + suffix},
		{name: "nul escape straddling prefix boundary", in: strings.Repeat("a", prefixLimit-2) + "\x00" + strings.Repeat("z", 32), want: strings.Repeat("a", prefixLimit-2) + suffix},
		{name: "invalid byte escape straddling prefix boundary", in: strings.Repeat("a", prefixLimit-2) + "\xe9" + strings.Repeat("z", 32), want: strings.Repeat("a", prefixLimit-2) + suffix},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := FormatDiagnosticText(tc.in)
			if got != tc.want {
				t.Fatalf("FormatDiagnosticText() len=%d got=%q, want len=%d want=%q", len(got), got, len(tc.want), tc.want)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("result is not valid UTF-8: %x", []byte(got))
			}
			if strings.IndexByte(got, 0) >= 0 {
				t.Fatalf("result contains NUL byte: %q", got)
			}
			if len(got) > MaxDiagnosticTextBytes {
				t.Fatalf("result length %d exceeds cap %d", len(got), MaxDiagnosticTextBytes)
			}
			if second := FormatDiagnosticText(got); second != got {
				t.Fatalf("not idempotent: first=%q second=%q", got, second)
			}
		})
	}

	t.Run("large all-invalid and all-nul inputs are capped cleanly", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			in   string
			unit string
		}{
			{name: "invalid bytes", in: strings.Repeat("\xff", 256*1024), unit: `\xff`},
			{name: "nul bytes", in: strings.Repeat("\x00", 256*1024), unit: `\x00`},
		} {
			got := FormatDiagnosticText(tc.in)
			if !utf8.ValidString(got) || strings.IndexByte(got, 0) >= 0 {
				t.Fatalf("%s: invalid or NUL-bearing output", tc.name)
			}
			if len(got) > MaxDiagnosticTextBytes {
				t.Fatalf("%s: len=%d > %d", tc.name, len(got), MaxDiagnosticTextBytes)
			}
			if !strings.HasSuffix(got, suffix) {
				t.Fatalf("%s: expected truncation suffix", tc.name)
			}
			prefix := strings.TrimSuffix(got, suffix)
			if len(prefix)%len(tc.unit) != 0 {
				t.Fatalf("%s: split escape unit at boundary: prefix len=%d", tc.name, len(prefix))
			}
			wantPrefixCount := prefixLimit / len(tc.unit)
			if prefix != strings.Repeat(tc.unit, wantPrefixCount) {
				t.Fatalf("%s: unexpected prefix len=%d want=%d", tc.name, len(prefix), wantPrefixCount*len(tc.unit))
			}
		}
	})
}
