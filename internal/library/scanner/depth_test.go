package scanner

import (
	"bytes"
	"testing"
)

func TestDirectoryDepth(t *testing.T) {
	for _, tc := range []struct {
		path []byte
		want int
	}{
		{nil, 0},
		{[]byte("one"), 1},
		{[]byte("one/two"), 2},
		{[]byte{'a', 0xff, '/', 'b'}, 2},
		{append(bytes.Repeat([]byte("a/"), maxDirectoryDepth-1), 'a'), maxDirectoryDepth},
	} {
		if got := directoryDepth(tc.path); got != tc.want {
			t.Errorf("directoryDepth(%q) = %d, want %d", tc.path, got, tc.want)
		}
	}
}
