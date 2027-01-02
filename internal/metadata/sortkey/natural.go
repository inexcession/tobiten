package sortkey

// NaturalKey computes a deterministic, collation-independent, decimal-aware
// binary sort key for s. Comparing keys bytewise (BYTEA in PostgreSQL,
// bytes.Compare in Go) produces:
//   - Level 1: normalized text with ASCII numeric runs (including optional
//     decimal fractions) encoded by integer magnitude and fractional value,
//     avoiding float64 overflow or fixed-width zero padding.
//   - Separator: 0x00 byte.
//   - Level 2: exact UTF-8 bytes of NormalizeReadableSortText(s) for
//     deterministic tie-breaking between equal numeric values (e.g. "v02" vs "v2",
//     "10.5" vs "10.50").
//
// Empty or whitespace-only inputs yield an empty non-nil slice []byte{}.
func NaturalKey(s string) []byte {
	normText := NormalizeReadableSortText(s)
	if normText == "" {
		return []byte{}
	}

	out := make([]byte, 0, len(normText)*2+8)
	n := len(normText)
	for i := 0; i < n; {
		b := normText[i]
		if !isASCIIDigit(b) {
			if b == 0 {
				out = append(out, 1)
			} else {
				out = append(out, b)
			}
			i++
			continue
		}

		// Integer run: [i, intEnd)
		intEnd := i
		for intEnd < n && isASCIIDigit(normText[intEnd]) {
			intEnd++
		}
		intDigits := normText[i:intEnd]

		// Optional decimal fraction: '.' immediately followed by at least one ASCII digit.
		fracDigits := ""
		nextIdx := intEnd
		if intEnd+1 < n && normText[intEnd] == '.' && isASCIIDigit(normText[intEnd+1]) {
			fracEnd := intEnd + 1
			for fracEnd < n && isASCIIDigit(normText[fracEnd]) {
				fracEnd++
			}
			fracDigits = normText[intEnd+1 : fracEnd]
			nextIdx = fracEnd
		}

		intCanon := stripLeadingZeros(intDigits)
		fracCanon := stripTrailingZeros(fracDigits)

		out = append(out, 0x30)
		out = appendEncodedLength(out, len(intCanon))
		out = append(out, intCanon...)
		out = append(out, fracCanon...)
		out = append(out, 0x01)

		i = nextIdx
	}

	out = append(out, 0x00)
	out = append(out, normText...)
	return out
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func stripLeadingZeros(s string) string {
	i := 0
	for i < len(s) && s[i] == '0' {
		i++
	}
	return s[i:]
}

func stripTrailingZeros(s string) string {
	i := len(s)
	for i > 0 && s[i-1] == '0' {
		i--
	}
	return s[:i]
}

// appendEncodedLength appends an order-preserving, prefix-free, NUL-free
// encoding of length l >= 0:
//   - 0..200:      1 byte  (0x10 + l) in 0x10..0xD8
//   - 201..62700:  3 bytes 0xD9, 1+(rem/250), 1+(rem%250)
//   - >= 62701:    5 bytes 0xDA, 4 base-250 digits offset by +1
func appendEncodedLength(dst []byte, l int) []byte {
	if l <= 200 {
		return append(dst, byte(0x10+l))
	}
	if l <= 62700 {
		rem := l - 201
		return append(dst, 0xD9, byte(1+rem/250), byte(1+rem%250))
	}
	rem := uint64(l - 62701)
	b3 := byte(1 + rem%250)
	rem /= 250
	b2 := byte(1 + rem%250)
	rem /= 250
	b1 := byte(1 + rem%250)
	rem /= 250
	b0 := byte(1 + rem%250)
	return append(dst, 0xDA, b0, b1, b2, b3)
}
