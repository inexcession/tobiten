package rar_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/rar"
)

var solidControlBytes = map[string]string{
	".hidden/skip.txt": strings.Repeat("hidden-", 6) + "hidden",
	"empty":            "",
	"1.png":            strings.Repeat("page1-", 7) + "page1",
	"notes.txt":        strings.Repeat("notes-", 7) + "notes",
	"2.png":            strings.Repeat("page2-", 7) + "page2",
}

const solidControlTotal int64 = 48 + 0 + 47 + 47 + 47 // 189

func TestVisitSolidControl(t *testing.T) {
	data, err := os.ReadFile("testdata/solid-control.cbr")
	if err != nil {
		t.Fatal(err)
	}
	src := &countingReader{Reader: bytes.NewReader(data)}
	type visitedMember struct {
		entry container.Entry
		body  string
	}
	var got []visitedMember
	err = rar.VisitSolid(context.Background(), src, int64(len(data)), solidControlTotal, func(e container.Entry, r io.Reader) error {
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		got = append(got, visitedMember{entry: e, body: string(b)})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	wantNames := []string{".hidden/skip.txt", "empty", "1.png", "notes.txt", "2.png", ".hidden", "empty-dir"}
	if len(got) != len(wantNames) {
		t.Fatalf("visited %d members, want %d", len(got), len(wantNames))
	}
	for i, name := range wantNames {
		isDir := i >= 5
		if got[i].entry.Index != i || got[i].entry.Name != name || got[i].entry.IsDir != isDir {
			t.Errorf("member %d = %+v, want %q dir=%v", i, got[i].entry, name, isDir)
		}
		if want := solidControlBytes[name]; got[i].body != want {
			t.Errorf("member %q body = %q, want %q", name, got[i].body, want)
		}
	}
	// Two passes total: one packed-header List preflight and one sequential NewReader pass.
	// Total bytes read must remain tightly bounded relative to the archive size.
	_, totalRead := src.snapshot()
	if totalRead > int64(len(data))*3 {
		t.Fatalf("read %d bytes for %d-byte archive; expected single sequential stream pass", totalRead, len(data))
	}
}

func TestVisitSolidDuplicateNames(t *testing.T) {
	data, err := os.ReadFile("testdata/solid-duplicates.cbr")
	if err != nil {
		t.Fatal(err)
	}
	var indices []int
	var names []string
	var bodies []string
	err = rar.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), 200, func(e container.Entry, r io.Reader) error {
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		indices = append(indices, e.Index)
		names = append(names, e.Name)
		bodies = append(bodies, string(b))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(indices) != 2 || indices[0] != 0 || indices[1] != 1 {
		t.Fatalf("indices = %v, want [0 1]", indices)
	}
	if names[0] != "a.png" || names[1] != "a.png" {
		t.Fatalf("names = %v, want [a.png a.png]", names)
	}
	want0 := "first-duplicate-payload-first-duplicate-payload-first-duplicate"
	want1 := "second-duplicate-payload-second-duplicate-payload-second-dup"
	if bodies[0] != want0 || bodies[1] != want1 {
		t.Fatalf("bodies = %q, %q", bodies[0], bodies[1])
	}
}

func TestVisitSolidBudgetLimits(t *testing.T) {
	data, err := os.ReadFile("testdata/solid-control.cbr")
	if err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int64{0, solidControlTotal - 1} {
		called := 0
		err := rar.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), limit, func(container.Entry, io.Reader) error {
			called++
			return nil
		})
		if !errors.Is(err, container.ErrExtractionLimit) {
			t.Fatalf("limit %d: got %v, want ErrExtractionLimit", limit, err)
		}
		if called != 0 {
			t.Fatalf("limit %d: visitor called %d times before preflight rejected", limit, called)
		}
	}

	// Verify maxBytes == 0 succeeds for an archive with only empty/directory entries.
	emptyData, err := os.ReadFile("testdata/empty-only.cbr")
	if err != nil {
		t.Fatal(err)
	}
	var emptyVisited []string
	err = rar.VisitSolid(context.Background(), bytes.NewReader(emptyData), int64(len(emptyData)), 0, func(e container.Entry, r io.Reader) error {
		b, err := io.ReadAll(r)
		if err != nil || len(b) != 0 {
			t.Fatalf("empty-only member %q = %q, %v", e.Name, b, err)
		}
		emptyVisited = append(emptyVisited, e.Name)
		return nil
	})
	if err != nil {
		t.Fatalf("zero budget on empty-only archive: %v", err)
	}
	if len(emptyVisited) != 2 {
		t.Fatalf("empty-only visited %v, want 2 members", emptyVisited)
	}

	// Verify maxBytes == 0 fails on a non-empty archive.
	nsData, err := os.ReadFile("testdata/non-solid-control.cbr")
	if err != nil {
		t.Fatal(err)
	}
	if err := rar.VisitSolid(context.Background(), bytes.NewReader(nsData), int64(len(nsData)), 0, func(container.Entry, io.Reader) error {
		return nil
	}); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("zero budget on non-empty control = %v, want ErrExtractionLimit", err)
	}
}

func TestVisitSolidReaderInvalidatedAfterCallback(t *testing.T) {
	data, err := os.ReadFile("testdata/solid-control.cbr")
	if err != nil {
		t.Fatal(err)
	}
	var retained io.Reader
	err = rar.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), solidControlTotal, func(e container.Entry, r io.Reader) error {
		if retained == nil && e.Size > 0 {
			retained = r
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if retained == nil {
		t.Fatal("no positive member captured")
	}
	var buf [1]byte
	if _, err := retained.Read(buf[:]); err == nil {
		t.Fatal("expected error reading invalidated callback reader")
	}
}

func TestVisitSolidPartialReadDrainsAndChecksTail(t *testing.T) {
	data, err := os.ReadFile("testdata/solid-control.cbr")
	if err != nil {
		t.Fatal(err)
	}
	// Reading only 1 byte of each member still succeeds on a valid archive.
	err = rar.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), solidControlTotal, func(e container.Entry, r io.Reader) error {
		if e.Size > 0 {
			var b [1]byte
			if _, err := io.ReadFull(r, b[:]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("partial read on valid solid archive: %v", err)
	}

	// Corrupt a byte in the first positive payload; draining must detect checksum/stream corruption.
	corrupt := bytes.Clone(data)
	off := findFirstFilePayloadOffset(t, corrupt)
	corrupt[off] ^= 0xff
	err = rar.VisitSolid(context.Background(), bytes.NewReader(corrupt), int64(len(corrupt)), solidControlTotal, func(container.Entry, io.Reader) error {
		return nil
	})
	if !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("corrupted solid tail = %v, want ErrCorrupt", err)
	}

	// Truncate the archive tail; draining must detect truncation.
	trunc := data[:len(data)-20]
	err = rar.VisitSolid(context.Background(), bytes.NewReader(trunc), int64(len(trunc)), solidControlTotal, func(container.Entry, io.Reader) error {
		return nil
	})
	if !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("truncated solid tail = %v, want ErrCorrupt", err)
	}
}

func TestVisitSolidCallbackErrorIdentity(t *testing.T) {
	data, err := os.ReadFile("testdata/solid-control.cbr")
	if err != nil {
		t.Fatal(err)
	}
	sentinel := errors.New("stop traversal")
	called := 0
	err = rar.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), solidControlTotal, func(e container.Entry, _ io.Reader) error {
		called++
		if e.Index == 2 {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("got %v, want %v", err, sentinel)
	}
	if called != 3 {
		t.Fatalf("visited %d members, want 3", called)
	}
}

func TestVisitSolidCancellationIdentity(t *testing.T) {
	data, err := os.ReadFile("testdata/solid-control.cbr")
	if err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	err = rar.VisitSolid(cancelled, bytes.NewReader(data), int64(len(data)), solidControlTotal, func(container.Entry, io.Reader) error {
		t.Fatal("visitor should not be called on pre-cancelled context")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled: got %v, want context.Canceled", err)
	}

	midCtx, midCancel := context.WithCancel(context.Background())
	defer midCancel()
	err = rar.VisitSolid(midCtx, bytes.NewReader(data), int64(len(data)), solidControlTotal, func(e container.Entry, r io.Reader) error {
		if e.Index == 2 {
			midCancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-traversal cancel: got %v, want context.Canceled", err)
	}
}

func TestVisitSolidRejectsUnsupportedAndEncrypted(t *testing.T) {
	for _, tc := range []struct {
		file string
		want error
	}{
		{"encrypted-entry.cbr", container.ErrEncrypted},
		{"encrypted-header.cbr", container.ErrEncrypted},
		{"symlink.cbr", container.ErrUnsupported},
	} {
		t.Run(tc.file, func(t *testing.T) {
			data, err := os.ReadFile("testdata/" + tc.file)
			if err != nil {
				t.Fatal(err)
			}
			err = rar.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), 1<<20, func(container.Entry, io.Reader) error {
				t.Fatal("visitor should not be called")
				return nil
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}

	t.Run("multi-volume", func(t *testing.T) {
		data, err := os.ReadFile("testdata/solid-control.cbr")
		if err != nil {
			t.Fatal(err)
		}
		mv := patchRAR5MultiVolume(t, data)
		err = rar.VisitSolid(context.Background(), bytes.NewReader(mv), int64(len(mv)), solidControlTotal, func(container.Entry, io.Reader) error {
			return nil
		})
		if !errors.Is(err, container.ErrUnsupported) {
			t.Fatalf("multi-volume VisitSolid = %v, want ErrUnsupported", err)
		}
	})

	t.Run("large-dictionary", func(t *testing.T) {
		data, err := os.ReadFile("testdata/solid-control.cbr")
		if err != nil {
			t.Fatal(err)
		}
		// 128 KiB << 12 = 512 MiB (> MaxDictionarySize of 256 MiB).
		bigDict := patchRAR5DictSize(t, data, 12)
		err = rar.VisitSolid(context.Background(), bytes.NewReader(bigDict), int64(len(bigDict)), solidControlTotal, func(container.Entry, io.Reader) error {
			return nil
		})
		if !errors.Is(err, container.ErrUnsupported) {
			t.Fatalf("512 MiB dict VisitSolid = %v, want ErrUnsupported", err)
		}
	})
}

func TestVisitSolidValidationArgs(t *testing.T) {
	noop := func(container.Entry, io.Reader) error { return nil }
	data := []byte("Rar!\x1a\x07\x01\x00")
	//nolint:staticcheck // deliberately passing nil context to verify guard
	if err := rar.VisitSolid(nil, bytes.NewReader(data), int64(len(data)), 10, noop); err == nil {
		t.Fatal("expected error for nil context")
	}
	if err := rar.VisitSolid(context.Background(), nil, 10, 10, noop); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("nil ra = %v", err)
	}
	if err := rar.VisitSolid(context.Background(), bytes.NewReader(data), -1, 10, noop); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("negative size = %v", err)
	}
	if err := rar.VisitSolid(context.Background(), bytes.NewReader(data), 8, -1, noop); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("negative maxBytes = %v", err)
	}
	if err := rar.VisitSolid(context.Background(), bytes.NewReader(data), 8, 10, nil); err == nil {
		t.Fatal("expected error for nil visit")
	}
	sfx := append([]byte("SFX"), data...)
	if err := rar.VisitSolid(context.Background(), bytes.NewReader(sfx), int64(len(sfx)), 10, noop); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("SFX signature = %v", err)
	}
}

func TestListSolidHeaderOnlyAndErrors(t *testing.T) {
	data, err := os.ReadFile("testdata/solid-control.cbr")
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt first positive payload bytes: header-only ListSolid must still succeed
	// without decoding ordinary packed payloads.
	corruptPayload := bytes.Clone(data)
	off := findFirstFilePayloadOffset(t, corruptPayload)
	corruptPayload[off] ^= 0xff
	src := &countingReader{Reader: bytes.NewReader(corruptPayload)}
	entries, err := rar.ListSolid(context.Background(), src, int64(len(corruptPayload)))
	if err != nil {
		t.Fatalf("ListSolid with corrupt payload = %v, want nil", err)
	}
	if len(entries) != 7 {
		t.Fatalf("entry count = %d, want 7", len(entries))
	}
	if entries[0].Name != ".hidden/skip.txt" || entries[2].Name != "1.png" || entries[6].Name != "empty-dir" || !entries[6].IsDir {
		t.Fatalf("unexpected entries: %+v", entries)
	}

	// Verify validation and error cases.
	//nolint:staticcheck // deliberately passing nil context to verify guard
	if _, err := rar.ListSolid(nil, bytes.NewReader(data), int64(len(data))); err == nil {
		t.Error("expected error for nil context")
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := rar.ListSolid(cancelled, bytes.NewReader(data), int64(len(data))); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled ListSolid = %v, want context.Canceled", err)
	}
	if _, err := rar.ListSolid(context.Background(), nil, 10); !errors.Is(err, container.ErrCorrupt) {
		t.Errorf("nil ra ListSolid = %v, want ErrCorrupt", err)
	}
	if _, err := rar.ListSolid(context.Background(), bytes.NewReader(data), -1); !errors.Is(err, container.ErrCorrupt) {
		t.Errorf("negative size ListSolid = %v, want ErrCorrupt", err)
	}
	mv := patchRAR5MultiVolume(t, data)
	if _, err := rar.ListSolid(context.Background(), bytes.NewReader(mv), int64(len(mv))); !errors.Is(err, container.ErrUnsupported) {
		t.Errorf("multi-volume ListSolid = %v, want ErrUnsupported", err)
	}
	encHdr, err := os.ReadFile("testdata/encrypted-header.cbr")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rar.ListSolid(context.Background(), bytes.NewReader(encHdr), int64(len(encHdr))); !errors.Is(err, container.ErrEncrypted) {
		t.Errorf("encrypted header ListSolid = %v, want ErrEncrypted", err)
	}
	trunc := data[:8]
	if _, err := rar.ListSolid(context.Background(), bytes.NewReader(trunc), int64(len(trunc))); !errors.Is(err, container.ErrCorrupt) {
		t.Errorf("truncated ListSolid = %v, want ErrCorrupt", err)
	}
}
