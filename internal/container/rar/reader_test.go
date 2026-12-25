package rar

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/nwaples/rardecode/v2"
)

func TestSniff(t *testing.T) {
	for _, tc := range []struct {
		name string
		sig  []byte
	}{
		{"rar4", sigRAR4},
		{"rar5", sigRAR5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := 0; i < len(tc.sig); i++ {
				if Sniff(tc.sig[:i]) {
					t.Fatalf("recognized %d-byte prefix", i)
				}
			}
			if !Sniff(tc.sig) {
				t.Fatal("failed to recognize exact signature")
			}
			if !Sniff(append(bytes.Clone(tc.sig), 0xff)) {
				t.Fatal("failed to recognize signature with trailing data")
			}
			sfx := append([]byte("MZ"), tc.sig...)
			if Sniff(sfx) {
				t.Fatal("recognized SFX/offset signature")
			}
		})
	}
	if Sniff([]byte("not a rar")) {
		t.Fatal("recognized non-RAR header")
	}
}

func TestClassifyErrors(t *testing.T) {
	source := errors.New("source read failed")
	for _, tc := range []struct {
		name  string
		input error
		want  error
	}{
		{"source", wrapSourceErr(source), source},
		{"archive-encrypted", rardecode.ErrArchiveEncrypted, container.ErrEncrypted},
		{"file-encrypted", rardecode.ErrArchivedFileEncrypted, container.ErrEncrypted},
		{"bad-password", rardecode.ErrBadPassword, container.ErrEncrypted},
		{"unknown-encrypt", rardecode.ErrUnknownEncryptMethod, container.ErrEncrypted},
		{"corrupt-encrypt", rardecode.ErrCorruptEncryptData, container.ErrEncrypted},
		{"dict-too-large", rardecode.ErrDictionaryTooLarge, container.ErrUnsupported},
		{"unsupported-decoder", rardecode.ErrUnsupportedDecoder, container.ErrUnsupported},
		{"unknown-decoder", rardecode.ErrUnknownDecoder, container.ErrUnsupported},
		{"multiple-decoders", rardecode.ErrMultipleDecoders, container.ErrUnsupported},
		{"multi-volume", rardecode.ErrMultiVolume, container.ErrUnsupported},
		{"synthetic-multi-volume", errMultiVolume, container.ErrUnsupported},
		{"bad-volume-number", rardecode.ErrBadVolumeNumber, container.ErrUnsupported},
		{"ver-mismatch", rardecode.ErrVerMismatch, container.ErrUnsupported},
		{"platform-int-size", rardecode.ErrPlatformIntSize, container.ErrUnsupported},
		{"solid-open", rardecode.ErrSolidOpen, container.ErrExtractionRequired},
		{"no-sig", rardecode.ErrNoSig, container.ErrCorrupt},
		{"short-file", rardecode.ErrShortFile, container.ErrCorrupt},
		{"bad-checksum", rardecode.ErrBadFileChecksum, container.ErrCorrupt},
		{"unexpected-end", rardecode.ErrUnexpectedArcEnd, container.ErrCorrupt},
		{"unexpected-eof", io.ErrUnexpectedEOF, container.ErrCorrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := classify(tc.input); !errors.Is(got, tc.want) {
				t.Fatalf("classify(%v) = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}

func TestSingleSourceFS(t *testing.T) {
	payload := []byte("0123456789")
	fsys := &singleSourceFS{ra: bytes.NewReader(payload), size: int64(len(payload))}

	for _, bad := range []string{"archive.r00", "archive.part2.rar", "/etc/passwd", "../secret", ""} {
		if _, err := fsys.Open(bad); !errors.Is(err, errMultiVolume) || errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Open(%q) = %v, want errMultiVolume (not fs.ErrNotExist)", bad, err)
		}
	}

	f1, err := fsys.Open(syntheticName)
	if err != nil {
		t.Fatal(err)
	}
	defer f1.Close()
	f2, err := fsys.Open(syntheticName)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()

	info, err := f1.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Name() != syntheticName || info.Size() != int64(len(payload)) || info.IsDir() {
		t.Fatalf("unexpected Stat: name=%q size=%d dir=%v", info.Name(), info.Size(), info.IsDir())
	}

	s1 := f1.(io.Seeker)
	if _, err := s1.Seek(-1, io.SeekStart); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("negative seek = %v, want ErrInvalid", err)
	}
	if _, err := s1.Seek(int64(len(payload))+1, io.SeekStart); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("past-end seek = %v, want ErrInvalid", err)
	}
	if _, err := s1.Seek(0, 99); !errors.Is(err, fs.ErrInvalid) {
		t.Fatalf("invalid whence = %v, want ErrInvalid", err)
	}
	pos, err := s1.Seek(5, io.SeekStart)
	if err != nil || pos != 5 {
		t.Fatalf("Seek(5) = %d, %v", pos, err)
	}
	pos, err = s1.Seek(-2, io.SeekEnd)
	if err != nil || pos != 8 {
		t.Fatalf("Seek(-2, End) = %d, %v", pos, err)
	}
	buf := make([]byte, 2)
	if n, err := f1.Read(buf); err != nil || n != 2 || string(buf) != "89" {
		t.Fatalf("f1 read = %d, %q, %v", n, buf, err)
	}
	// f2 must be independent from f1's cursor.
	all, err := io.ReadAll(f2)
	if err != nil || !bytes.Equal(all, payload) {
		t.Fatalf("f2 read = %q, %v; want %q", all, err, payload)
	}
}

type failReader struct{ err error }

func (f failReader) ReadAt([]byte, int64) (int, error) { return 0, f.err }

func TestNewReaderValidation(t *testing.T) {
	if _, err := NewReader(nil, 10); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("nil source: %v", err)
	}
	if _, err := NewReader(bytes.NewReader(sigRAR5), -1); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("negative size: %v", err)
	}
	sentinel := errors.New("disk unavailable")
	if _, err := NewReader(failReader{sentinel}, 1024); !errors.Is(err, sentinel) {
		t.Fatalf("source failure: %v, want %v", err, sentinel)
	}
	if _, err := NewReader(bytes.NewReader(sigRAR4), int64(len(sigRAR4))); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("truncated RAR4: %v", err)
	}
	if _, err := NewReader(bytes.NewReader(sigRAR5), int64(len(sigRAR5))); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("truncated RAR5: %v", err)
	}
	sfx := append([]byte("SFX"), sigRAR5...)
	if _, err := NewReader(bytes.NewReader(sfx), int64(len(sfx))); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("SFX signature: %v", err)
	}
}

func TestOpenEmptyWithoutDecoder(t *testing.T) {
	r := &Reader{
		files:   []*rardecode.File{{}, {}},
		entries: []container.Entry{{Index: 0, Size: 0}, {Index: 1, Size: 0, IsDir: true}},
	}
	for _, index := range []int{-1, 1, 2} {
		if _, err := r.Open(index); !errors.Is(err, container.ErrEntryNotFound) {
			t.Fatalf("Open(%d) = %v, want ErrEntryNotFound", index, err)
		}
	}
	rc, err := r.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	if n, err := rc.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("empty read = %d, %v; want 0, EOF", n, err)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBuildEntryInvalidUTF8(t *testing.T) {
	raw := string([]byte{'p', 'a', 'g', 'e', 0xff, '.', 'p', 'n', 'g'})
	e, invalid := buildEntry(3, &rardecode.FileHeader{Name: raw, UnPackedSize: 42})
	if !invalid {
		t.Fatal("expected invalidUTF8 = true")
	}
	if e.Index != 3 || e.Size != 42 || string(e.NameBytes) != raw {
		t.Fatalf("unexpected entry: %+v", e)
	}
	if e.Name != `page\xff.png` {
		t.Fatalf("display name = %q, want %q", e.Name, `page\xff.png`)
	}
}
