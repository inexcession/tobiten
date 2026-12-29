package rardecode

import (
	"bytes"
	"errors"
	"testing"
)

func encodedFilter(length uint32) ([]byte, int) {
	var data []byte
	bits := 0
	put := func(v uint32, n int) {
		for i := n - 1; i >= 0; i-- {
			if bits%8 == 0 {
				data = append(data, 0)
			}
			data[bits/8] |= byte((v>>i)&1) << uint(7-bits%8)
			bits++
		}
	}
	put(0, 2)
	put(0, 8) // offset
	put(3, 2)
	for i := 0; i < 4; i++ {
		put(length>>uint(i*8), 8)
	}
	put(1, 3) // simple filter
	return data, len(data) * 8
}
func TestRAR5FilterBound(t *testing.T) {
	for _, tc := range []struct {
		name   string
		length uint32
		limit  bool
	}{{"exact_4MiB", 4 << 20, false}, {"over", (4 << 20) + 1, true}, {"max_field", 0xffffffff, true}} {
		t.Run(tc.name, func(t *testing.T) {
			data, n := encodedFilter(tc.length)
			d := new(decoder50)
			d.br.reset(bytes.NewReader(data))
			d.br.setLimit(n)
			dr := &decodeReader{size: 8 << 20}
			err := d.readFilter(dr)
			if errors.Is(err, ErrFilterBlockTooLarge) != tc.limit {
				t.Fatalf("length %d err=%v", tc.length, err)
			}
			if tc.limit {
				if len(dr.fl) != 0 || dr.buf != nil {
					t.Fatal("oversize filter queued/allocated")
				}
			} else {
				if err != nil || len(dr.fl) != 1 || dr.fl[0].length != int(tc.length) {
					t.Fatalf("exact length rejected: %v", err)
				}
			}
		})
	}
}
