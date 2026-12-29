package rardecode

import (
	"bytes"
	"errors"
	"testing"
)

func TestPPMModelSizeGuardBeforeAllocation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		size      int
		wantLimit bool
	}{{"exact_128", 128, false}, {"one_over_129", 129, true}, {"max_header_256", 256, true}} {
		t.Run(tc.name, func(t *testing.T) {
			d := newPPM29Decoder()
			before := cap(d.m.a.states)
			// Model reset, order=2. No range-coder bytes follow. Exact limit must
			// proceed to range decoding; above-limit must fail before those reads.
			br := newRarBitReader(bytes.NewReader([]byte{0xa1, byte(tc.size - 1)}))
			if _, err := br.readBits(1); err != nil {
				t.Fatal(err)
			}
			err := d.init(br)
			if errors.Is(err, ErrPPMModelTooLarge) != tc.wantLimit {
				t.Fatalf("%d MiB: %v", tc.size, err)
			}
			if err == nil {
				t.Fatal("truncated range header accepted")
			}
			if cap(d.m.a.states) != before {
				t.Fatalf("large model allocation %d -> %d", before, cap(d.m.a.states))
			}
		})
	}
}
func TestPPMModelSameSizeReuse(t *testing.T) {
	var a subAllocator
	a.init(1)
	first := &a.states[0]
	a.init(1)
	if first != &a.states[0] {
		t.Fatal("equal-sized model was reallocated")
	}
}
