package sevenzip

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	sz "github.com/bodgit/sevenzip"
	"github.com/inexcession/tobiten/internal/container"
)

func TestSniff(t *testing.T) {
	for i := 0; i < len(signature); i++ {
		if Sniff(signature[:i]) {
			t.Fatalf("recognized %d-byte prefix", i)
		}
	}
	if !Sniff(append(bytes.Clone(signature), 0)) || Sniff([]byte("not a 7z")) {
		t.Fatal("incorrect signature recognition")
	}
}

func TestClassifyErrors(t *testing.T) {
	source := errors.New("source read failed")
	for _, tc := range []struct {
		name        string
		input, want error
	}{
		{"source", &sourceError{source}, source},
		{"encrypted", &sz.ReadError{Encrypted: true, Err: errors.New("failed")}, container.ErrEncrypted},
		{"unsupported", errors.New("sevenzip: unsupported compression algorithm"), container.ErrUnsupported},
		{"corrupt", io.ErrUnexpectedEOF, container.ErrCorrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := classify(tc.input); !errors.Is(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

type failReader struct{ err error }

func (f failReader) ReadAt([]byte, int64) (int, error) { return 0, f.err }
func TestNewReaderSourceFailure(t *testing.T) {
	sentinel := errors.New("disk unavailable")
	_, err := NewReader(failReader{sentinel}, 1024)
	if !errors.Is(err, sentinel) {
		t.Fatalf("got %v", err)
	}
	if _, err = NewReader(strings.NewReader("7z\xbc\xaf\x27\x1c"), 6); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("truncated archive: %v", err)
	}
}

func TestOpenEmptyWithoutDecoder(t *testing.T) {
	// A nil archive makes any accidental decoder access fail immediately.
	r := &Reader{entries: []container.Entry{{Size: 0}, {Size: 0, IsDir: true}}}
	for _, index := range []int{-1, 1, 2} {
		if _, err := r.Open(index); !errors.Is(err, container.ErrEntryNotFound) {
			t.Fatalf("Open(%d): got %v, want entry not found", index, err)
		}
	}
	first, err := r.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	if n, err := second.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("empty read = %d, %v; want 0, EOF", n, err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}
