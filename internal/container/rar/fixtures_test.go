package rar_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/rar"
)

var nonSolidControlBytes = map[string]string{
	".hidden/1.png":        "hidden",
	"__MACOSX/3.png":       "macos",
	"empty":                "",
	"10.avif":              "page ten",
	"2.jxl":                "page two",
	"ComicInfo.xml":        "<comic>root</comic>",
	"nested/ComicInfo.xml": "nested",
	"é.png":                "unicode page",
}

var nonSolidCompressedBytes = map[string]string{
	"a.png": strings.Repeat("a", 64),
	"b.png": strings.Repeat("b", 64),
}

type ownedSource struct {
	*bytes.Reader
	closed bool
}

func (s *ownedSource) Close() error { s.closed = true; return nil }

type countingReader struct {
	*bytes.Reader
	mu    sync.Mutex
	calls int
	bytes int64
}

func (r *countingReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.Reader.ReadAt(p, off)
	r.mu.Lock()
	r.calls++
	r.bytes += int64(n)
	r.mu.Unlock()
	return n, err
}

func (r *countingReader) snapshot() (int, int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls, r.bytes
}

func openTestArchive(t *testing.T, name string) (container.ContainerReader, *ownedSource) {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	src := &ownedSource{Reader: bytes.NewReader(data)}
	r, err := rar.Open(src, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r, src
}

func readAllEntry(r container.ContainerReader, index int) ([]byte, error) {
	rc, err := r.Open(index)
	if err != nil {
		return nil, err
	}
	b, readErr := io.ReadAll(rc)
	closeErr := rc.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return b, nil
}

func TestNonSolidControlListingAndSelection(t *testing.T) {
	r, _ := openTestArchive(t, "non-solid-control.cbr")
	entries := r.Entries()
	wantNames := []string{
		".hidden/1.png", "__MACOSX/3.png", "empty", "10.avif", "2.jxl",
		"ComicInfo.xml", "nested/ComicInfo.xml", "é.png",
		".hidden", "__MACOSX", "empty-dir", "nested",
	}
	if len(entries) != len(wantNames) {
		t.Fatalf("entry count = %d, want %d", len(entries), len(wantNames))
	}
	for i, name := range wantNames {
		e := entries[i]
		isDir := i >= 8
		if e.Index != i || string(e.NameBytes) != name || e.Name != name || e.IsDir != isDir {
			t.Errorf("entry %d = %+v, want %q dir=%v", i, e, name, isDir)
		}
		if want := int64(len(nonSolidControlBytes[name])); e.Size != want {
			t.Errorf("entry %q size = %d, want %d", name, e.Size, want)
		}
	}
	pages := r.Pages()
	var gotPages []string
	for _, p := range pages {
		gotPages = append(gotPages, string(p.NameBytes))
	}
	if want := []string{"2.jxl", "10.avif", "é.png"}; !reflect.DeepEqual(gotPages, want) {
		t.Errorf("pages = %q, want %q", gotPages, want)
	}
	info, ok := r.ComicInfo()
	if !ok || string(info.NameBytes) != "ComicInfo.xml" {
		t.Fatalf("ComicInfo = %+v, %v", info, ok)
	}
	if got, want := r.Diagnostics().ImageCodecs, []string{"jxl", "avif"}; !reflect.DeepEqual(got, want) {
		t.Errorf("codecs = %v, want %v", got, want)
	}
	entries[0].NameBytes[0] = 'x'
	pages[0].NameBytes[0] = 'x'
	info.NameBytes[0] = 'x'
	diag := r.Diagnostics()
	diag.ImageCodecs[0] = "changed"
	if string(r.Entries()[0].NameBytes) != wantNames[0] || string(r.Pages()[0].NameBytes) != "2.jxl" {
		t.Error("entry or page names share backing arrays")
	}
	info, _ = r.ComicInfo()
	if string(info.NameBytes) != "ComicInfo.xml" || r.Diagnostics().ImageCodecs[0] != "jxl" {
		t.Error("metadata or diagnostics share backing arrays")
	}
}

func TestIndexedRepeatedConcurrentReadsAndOwnership(t *testing.T) {
	for _, tc := range []struct {
		file string
		want map[string]string
	}{
		{"non-solid-control.cbr", nonSolidControlBytes},
		{"non-solid-compressed.cbr", nonSolidCompressedBytes},
	} {
		t.Run(tc.file, func(t *testing.T) {
			r, src := openTestArchive(t, tc.file)
			entries := r.Entries()
			for i := len(entries) - 1; i >= 0; i-- {
				if entries[i].IsDir {
					continue
				}
				for range 2 {
					got, err := readAllEntry(r, entries[i].Index)
					if err != nil {
						t.Fatal(err)
					}
					if string(got) != tc.want[string(entries[i].NameBytes)] {
						t.Fatalf("%s = %q, want %q", entries[i].Name, got, tc.want[string(entries[i].NameBytes)])
					}
				}
			}
			var wg sync.WaitGroup
			errs := make(chan error, len(entries)*8)
			for range 8 {
				for _, e := range entries {
					if e.IsDir {
						continue
					}
					wg.Add(1)
					go func(e container.Entry) {
						defer wg.Done()
						got, err := readAllEntry(r, e.Index)
						if err != nil {
							errs <- err
							return
						}
						if string(got) != tc.want[string(e.NameBytes)] {
							errs <- fmt.Errorf("%s = %q", e.Name, got)
						}
					}(e)
				}
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error(err)
			}
			if _, err := r.Open(-1); !errors.Is(err, container.ErrEntryNotFound) {
				t.Errorf("Open(-1) = %v", err)
			}
			if _, err := r.Open(len(entries)); !errors.Is(err, container.ErrEntryNotFound) {
				t.Errorf("Open(len) = %v", err)
			}
			for _, e := range entries {
				if e.IsDir {
					if _, err := r.Open(e.Index); !errors.Is(err, container.ErrEntryNotFound) {
						t.Errorf("Open(dir %d) = %v", e.Index, err)
					}
					break
				}
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			if src.closed {
				t.Fatal("reader closed caller-owned source")
			}
			var sig [8]byte
			if _, err := src.ReadAt(sig[:], 0); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEmptyFileNeverReadsSource(t *testing.T) {
	data, err := os.ReadFile("testdata/non-solid-control.cbr")
	if err != nil {
		t.Fatal(err)
	}
	src := &countingReader{Reader: bytes.NewReader(data)}
	r, err := rar.Open(src, int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	emptyIdx := -1
	for _, e := range r.Entries() {
		if e.Name == "empty" {
			emptyIdx = e.Index
			break
		}
	}
	if emptyIdx < 0 {
		t.Fatal("empty entry not found")
	}
	beforeCalls, _ := src.snapshot()
	got, err := readAllEntry(r, emptyIdx)
	if err != nil || len(got) != 0 {
		t.Fatalf("empty read = %q, %v", got, err)
	}
	afterCalls, _ := src.snapshot()
	if afterCalls != beforeCalls {
		t.Fatalf("empty read made %d source calls", afterCalls-beforeCalls)
	}
}

func TestDuplicateNamesNonSolid(t *testing.T) {
	r, _ := openTestArchive(t, "duplicate-names.cbr")
	entries := r.Entries()
	if len(entries) != 2 {
		t.Fatalf("entry count = %d, want 2", len(entries))
	}
	if entries[0].Index != 0 || entries[1].Index != 1 || entries[0].Name != "a.png" || entries[1].Name != "a.png" {
		t.Fatalf("unexpected duplicate entries: %+v", entries)
	}
	first, err := readAllEntry(r, 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := readAllEntry(r, 1)
	if err != nil {
		t.Fatal(err)
	}
	wantFirst := "first-duplicate-payload-first-duplicate-payload-first-duplicate"
	wantSecond := "second-duplicate-payload-second-duplicate-payload-second-dup"
	if string(first) != wantFirst || string(second) != wantSecond {
		t.Fatalf("got %q and %q; want %q and %q", first, second, wantFirst, wantSecond)
	}
}

func TestEncryptedArchives(t *testing.T) {
	hdrData, err := os.ReadFile("testdata/encrypted-header.cbr")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rar.Open(bytes.NewReader(hdrData), int64(len(hdrData))); !errors.Is(err, container.ErrEncrypted) {
		t.Fatalf("encrypted header Open = %v, want ErrEncrypted", err)
	}

	r, _ := openTestArchive(t, "encrypted-entry.cbr")
	entries := r.Entries()
	if len(entries) != 1 || entries[0].Name != "1.png" {
		t.Fatalf("unexpected encrypted-entry listing: %+v", entries)
	}
	if _, err := r.Open(0); !errors.Is(err, container.ErrEncrypted) {
		t.Fatalf("encrypted entry Open(0) = %v, want ErrEncrypted", err)
	}
}

func TestSymlinkNeverFollowed(t *testing.T) {
	r, _ := openTestArchive(t, "symlink.cbr")
	entries := r.Entries()
	if len(entries) != 2 {
		t.Fatalf("entry count = %d, want 2", len(entries))
	}
	got, err := readAllEntry(r, 0)
	if err != nil || string(got) != "real-page" {
		t.Fatalf("regular entry = %q, %v", got, err)
	}
	if _, err := r.Open(1); !errors.Is(err, container.ErrUnsupported) {
		t.Fatalf("symlink entry Open(1) = %v, want ErrUnsupported", err)
	}
}

func TestTruncatedAndCorruptedArchives(t *testing.T) {
	data, err := os.ReadFile("testdata/non-solid-compressed.cbr")
	if err != nil {
		t.Fatal(err)
	}
	// Truncate inside the archive.
	trunc := data[:len(data)-10]
	if r, err := rar.Open(bytes.NewReader(trunc), int64(len(trunc))); err == nil {
		defer r.Close()
		if _, err := readAllEntry(r, 0); !errors.Is(err, container.ErrCorrupt) {
			if _, err2 := readAllEntry(r, 1); !errors.Is(err2, container.ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt reading truncated archive, got %v / %v", err, err2)
			}
		}
	} else if !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("truncated Open = %v, want ErrCorrupt", err)
	}

	// Corrupt a byte in the first entry's compressed payload.
	corrupt := bytes.Clone(data)
	off := findFirstFilePayloadOffset(t, corrupt)
	corrupt[off] ^= 0xff
	r, err := rar.Open(bytes.NewReader(corrupt), int64(len(corrupt)))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := readAllEntry(r, 0); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("corrupted payload read = %v, want ErrCorrupt", err)
	}
}

func TestMultiVolumeRejectedWithoutDiskLookup(t *testing.T) {
	data, err := os.ReadFile("testdata/non-solid-compressed.cbr")
	if err != nil {
		t.Fatal(err)
	}
	mv := patchRAR5MultiVolume(t, data)
	_, err = rar.Open(bytes.NewReader(mv), int64(len(mv)))
	if !errors.Is(err, container.ErrUnsupported) {
		t.Fatalf("multi-volume Open = %v, want ErrUnsupported", err)
	}
}

// Helpers for inspecting and minimally patching RAR5 block headers in tests.

func readUvarintAt(b []byte, pos int) (uint64, int) {
	v, n := binary.Uvarint(b[pos:])
	if n <= 0 {
		panic("invalid uvarint in fixture")
	}
	return v, pos + n
}

func findFirstFilePayloadOffset(t *testing.T, data []byte) int {
	t.Helper()
	pos := 8 // skip RAR5 signature
	for pos < len(data) {
		pos += 4 // skip header CRC
		hdrSize, p := readUvarintAt(data, pos)
		hdrEnd := p + int(hdrSize)
		htype, hp := readUvarintAt(data, p)
		hflags, hp := readUvarintAt(data, hp)
		if hflags&0x0001 != 0 {
			_, hp = readUvarintAt(data, hp)
		}
		var dataSize uint64
		if hflags&0x0002 != 0 {
			dataSize, _ = readUvarintAt(data, hp)
		}
		if htype == 2 && dataSize > 0 {
			return hdrEnd
		}
		pos = hdrEnd + int(dataSize)
	}
	t.Fatal("no file payload found")
	return 0
}

func rebuildRAR5BlockHeader(body []byte) []byte {
	var sizeBuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(sizeBuf[:], uint64(len(body)))
	out := make([]byte, 4+n+len(body))
	copy(out[4:], sizeBuf[:n])
	copy(out[4+n:], body)
	binary.LittleEndian.PutUint32(out[:4], crc32.ChecksumIEEE(out[4:]))
	return out
}

func patchRAR5MultiVolume(t *testing.T, data []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	out.Write(data[:8])
	pos := 8
	patchedArc, patchedEnd := false, false
	for pos < len(data) {
		pos += 4
		hdrSize, p := readUvarintAt(data, pos)
		hdrEnd := p + int(hdrSize)
		body := bytes.Clone(data[p:hdrEnd])
		htype, hp := readUvarintAt(body, 0)
		hflags, hp := readUvarintAt(body, hp)
		if hflags&0x0001 != 0 {
			_, hp = readUvarintAt(body, hp)
		}
		var dataSize uint64
		if hflags&0x0002 != 0 {
			dataSize, hp = readUvarintAt(body, hp)
		}
		switch htype {
		case 1: // main archive block: set arc5MultiVol (0x1)
			arcFlags, end := readUvarintAt(body, hp)
			var nb bytes.Buffer
			nb.Write(body[:hp])
			var vb [binary.MaxVarintLen64]byte
			vn := binary.PutUvarint(vb[:], arcFlags|0x0001)
			nb.Write(vb[:vn])
			nb.Write(body[end:])
			body = nb.Bytes()
			patchedArc = true
		case 5: // end archive block: set endArc5NotLast (0x1)
			endFlags, end := readUvarintAt(body, hp)
			var nb bytes.Buffer
			nb.Write(body[:hp])
			var vb [binary.MaxVarintLen64]byte
			vn := binary.PutUvarint(vb[:], endFlags|0x0001)
			nb.Write(vb[:vn])
			nb.Write(body[end:])
			body = nb.Bytes()
			patchedEnd = true
		}
		out.Write(rebuildRAR5BlockHeader(body))
		out.Write(data[hdrEnd : hdrEnd+int(dataSize)])
		pos = hdrEnd + int(dataSize)
	}
	if !patchedArc || !patchedEnd {
		t.Fatalf("failed to patch multi-volume flags (arc=%v end=%v)", patchedArc, patchedEnd)
	}
	return out.Bytes()
}

func patchRAR5DictSize(t *testing.T, data []byte, dictShift uint64) []byte {
	t.Helper()
	var out bytes.Buffer
	out.Write(data[:8])
	pos := 8
	patched := false
	for pos < len(data) {
		pos += 4
		hdrSize, p := readUvarintAt(data, pos)
		hdrEnd := p + int(hdrSize)
		body := bytes.Clone(data[p:hdrEnd])
		htype, hp := readUvarintAt(body, 0)
		hflags, hp := readUvarintAt(body, hp)
		if hflags&0x0001 != 0 {
			_, hp = readUvarintAt(body, hp)
		}
		var dataSize uint64
		if hflags&0x0002 != 0 {
			dataSize, hp = readUvarintAt(body, hp)
		}
		if htype == 2 && !patched {
			fileFlags, fp := readUvarintAt(body, hp)
			_, fp = readUvarintAt(body, fp) // unpacked size
			_, fp = readUvarintAt(body, fp) // attributes
			if fileFlags&0x0002 != 0 {
				fp += 4 // unix mtime
			}
			if fileFlags&0x0004 != 0 {
				fp += 4 // crc32
			}
			compFlags, end := readUvarintAt(body, fp)
			// Patch the first solid compressed file header so upstream does not
			// clamp winSize down to UnPackedSize.
			if (compFlags&0x00000380)>>7 != 0 && compFlags&0x00000040 != 0 {
				// Replace dict size bits (0x00007C00) and clear fractional bits (0x000F8000).
				compFlags = (compFlags &^ (0x00007C00 | 0x000F8000)) | (dictShift << 10)
				var nb bytes.Buffer
				nb.Write(body[:fp])
				var vb [binary.MaxVarintLen64]byte
				vn := binary.PutUvarint(vb[:], compFlags)
				nb.Write(vb[:vn])
				nb.Write(body[end:])
				body = nb.Bytes()
				patched = true
			}
		}
		out.Write(rebuildRAR5BlockHeader(body))
		out.Write(data[hdrEnd : hdrEnd+int(dataSize)])
		pos = hdrEnd + int(dataSize)
	}
	if !patched {
		t.Fatal("no compressed file header found to patch")
	}
	return out.Bytes()
}
