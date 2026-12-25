package sevenzip_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
)

var _ container.SequentialVisitor = sevenzip.VisitSolid

type visitedMember struct {
	entry container.Entry
	body  []byte
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func refreshHeaderCRCs(b []byte) {
	offset := binary.LittleEndian.Uint64(b[12:20])
	size := binary.LittleEndian.Uint64(b[20:28])
	nextCRC := crc32.ChecksumIEEE(b[32+offset : 32+offset+size])
	binary.LittleEndian.PutUint32(b[28:32], nextCRC)
	startCRC := crc32.ChecksumIEEE(b[12:32])
	binary.LittleEndian.PutUint32(b[8:12], startCRC)
}

func packedRegion(b []byte) (start, end int64) {
	offset := binary.LittleEndian.Uint64(b[12:20])
	return 32, 32 + int64(offset)
}

func collectAll(ctx context.Context, data []byte, maxBytes int64) ([]visitedMember, error) {
	var got []visitedMember
	err := sevenzip.VisitSolid(ctx, bytes.NewReader(data), int64(len(data)), maxBytes, func(e container.Entry, r io.Reader) error {
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		got = append(got, visitedMember{entry: e, body: b})
		return nil
	})
	return got, err
}

func assertMembers(t *testing.T, got []visitedMember, want []struct {
	name  string
	isDir bool
	body  string
},
) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("visited %d entries, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		m := got[i]
		if m.entry.Index != i {
			t.Errorf("entry %d index = %d, want %d", i, m.entry.Index, i)
		}
		if string(m.entry.NameBytes) != w.name || m.entry.Name != w.name {
			t.Errorf("entry %d name = %q (%q), want %q", i, m.entry.Name, m.entry.NameBytes, w.name)
		}
		if m.entry.IsDir != w.isDir {
			t.Errorf("entry %d (%q) isDir = %v, want %v", i, w.name, m.entry.IsDir, w.isDir)
		}
		if m.entry.Size != int64(len(w.body)) {
			t.Errorf("entry %d (%q) size = %d, want %d", i, w.name, m.entry.Size, len(w.body))
		}
		if string(m.body) != w.body {
			t.Errorf("entry %d (%q) body = %q, want %q", i, w.name, m.body, w.body)
		}
	}
}

func TestVisitSolidFixturesByteExact(t *testing.T) {
	type expected struct {
		name  string
		isDir bool
		body  string
	}
	cases := []struct {
		file string
		want []expected
	}{
		{
			file: "solid-deflate.cb7",
			want: []expected{
				{name: "1.png", body: "page"},
				{name: "notes.txt", body: "non-page"},
			},
		},
		{
			file: "empty-tail.cb7",
			want: []expected{
				{name: "1.png", body: "pagenon-page"},
				{name: "notes.txt", body: ""},
			},
		},
		{
			file: "solid-dups.cb7",
			want: []expected{
				{name: ".hidden/", isDir: true},
				{name: "empty-dir/", isDir: true},
				{name: "empty"},
				{name: ".hidden/skip.png", body: "hidden-data"},
				{name: "ComicInfo.xml", body: "<comic>solid</comic>"},
				{name: "dup.png", body: "first-dup-body"},
				{name: "dup.png", body: "second-dup-body!"},
				{name: "notes.txt", body: "solid-notes"},
			},
		},
		{
			file: "solid-zstd.cb7",
			want: []expected{
				{name: ".hidden/", isDir: true},
				{name: "empty-dir/", isDir: true},
				{name: "empty"},
				{name: ".hidden/meta.txt", body: "zstd-hidden-payload"},
				{name: "1.png", body: strings.Repeat("zstd-page-one-", 4)},
				{name: "2.png", body: strings.Repeat("zstd-page-two-", 4)},
				{name: "ComicInfo.xml", body: "<comic>zstd-solid</comic>"},
				{name: "notes.txt", body: strings.Repeat("zstd-metadata-", 3)},
			},
		},
		{
			file: "mixed-streams.cb7",
			want: []expected{
				{name: "1.png", body: "deflate-page-one"},
				{name: "2.png", body: "deflate-page-two"},
				{name: "ComicInfo.xml", body: "<comic>mixed</comic>"},
				{name: "notes.txt", body: "copy-notes"},
			},
		},
		{
			file: "non-solid-control.cb7",
			want: []expected{
				{name: ".hidden/", isDir: true},
				{name: "__MACOSX/", isDir: true},
				{name: "empty-dir/", isDir: true},
				{name: "nested/", isDir: true},
				{name: "empty"},
				{name: ".hidden/1.png", body: "hidden"},
				{name: "10.avif", body: "page ten"},
				{name: "2.jxl", body: "page two"},
				{name: "ComicInfo.xml", body: "<comic>root</comic>"},
				{name: "__MACOSX/3.png", body: "macos"},
				{name: "nested/ComicInfo.xml", body: "nested"},
				{name: "é.png", body: "unicode page"},
			},
		},
		{
			file: "selection.cb7",
			want: []expected{
				{name: "nested/ComicInfo.xml", body: "nested-decoy"},
				{name: "CoMiCiNfo.xml", body: "first-root"},
				{name: "comicinfo.XML", body: "second-root"},
				{name: "d.jxl", body: "first jxl"},
				{name: "e.jxl", body: "second jxl"},
				{name: "f.avif", body: "first avif"},
				{name: "g.avif", body: "second avif"},
			},
		},
		{
			file: "empty-only.cb7",
			want: []expected{
				{name: "empty-dir/", isDir: true},
				{name: "empty"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			data := readFixture(t, tc.file)
			var total int64
			for _, w := range tc.want {
				total += int64(len(w.body))
			}
			got, err := collectAll(context.Background(), data, total)
			if err != nil {
				t.Fatalf("VisitSolid(%s): %v", tc.file, err)
			}
			want := make([]struct {
				name  string
				isDir bool
				body  string
			}, len(tc.want))
			for i, w := range tc.want {
				want[i] = w
			}
			assertMembers(t, got, want)
		})
	}
}

type readEvent struct {
	off int64
	n   int
}

type recordingReaderAt struct {
	*bytes.Reader
	events []readEvent
	closed bool
}

func (r *recordingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.Reader.ReadAt(p, off)
	r.events = append(r.events, readEvent{off: off, n: n})
	return n, err
}

func (r *recordingReaderAt) Close() error {
	r.closed = true
	return nil
}

func (r *recordingReaderAt) packedReads(start, end int64) int {
	count := 0
	for _, ev := range r.events {
		evEnd := ev.off + int64(ev.n)
		if ev.n > 0 && ev.off < end && evEnd > start {
			count++
		}
	}
	return count
}

func (r *recordingReaderAt) readsStartingAt(start, end int64) int {
	count := 0
	for _, ev := range r.events {
		if ev.n > 0 && ev.off >= start && ev.off < end {
			count++
		}
	}
	return count
}

func TestVisitSolidReadsPackedStreamOnceAndLeavesSourceOpen(t *testing.T) {
	for _, tc := range []struct {
		file            string
		positiveMembers int
	}{
		{"solid-deflate.cb7", 2},
		{"solid-dups.cb7", 5},
		{"solid-zstd.cb7", 5},
	} {
		t.Run(tc.file, func(t *testing.T) {
			data := readFixture(t, tc.file)
			pStart, pEnd := packedRegion(data)
			src := &recordingReaderAt{Reader: bytes.NewReader(data)}
			var seen int
			err := sevenzip.VisitSolid(context.Background(), src, int64(len(data)), 1<<20, func(e container.Entry, r io.Reader) error {
				if !e.IsDir && e.Size > 0 {
					seen++
				}
				_, err := io.ReadAll(r)
				return err
			})
			if err != nil {
				t.Fatalf("VisitSolid: %v", err)
			}
			if seen != tc.positiveMembers {
				t.Fatalf("saw %d positive members, want %d", seen, tc.positiveMembers)
			}
			if src.closed {
				t.Fatal("VisitSolid closed caller-owned source")
			}
			// Decoder reads starting inside the packed region must happen once
			// for the entire solid stream, not once per positive member.
			if got := src.readsStartingAt(pStart, pEnd); got != 1 {
				t.Fatalf("reads starting in packed region [%d,%d) = %d, want 1 (events=%+v)", pStart, pEnd, got, src.events)
			}
			// Total overlapping reads = 1 initial findSignature scan + 1 stream decode.
			if got := src.packedReads(pStart, pEnd); got != 2 {
				t.Fatalf("reads overlapping packed region [%d,%d) = %d, want 2 (events=%+v)", pStart, pEnd, got, src.events)
			}
		})
	}
}

func TestVisitSolidPartialAndZeroCallbackReadsDrainAndVerifyCRC(t *testing.T) {
	data := readFixture(t, "solid-dups.cb7")
	modes := []struct {
		name string
		read func(io.Reader, container.Entry) error
	}{
		{"read-zero", func(io.Reader, container.Entry) error { return nil }},
		{"read-one-byte", func(r io.Reader, e container.Entry) error {
			if e.Size == 0 {
				return nil
			}
			var buf [1]byte
			n, err := r.Read(buf[:])
			if n != 1 || err != nil {
				return err
			}
			return nil
		}},
		{"read-exact-no-eof-probe", func(r io.Reader, e container.Entry) error {
			if e.Size == 0 {
				return nil
			}
			buf := make([]byte, e.Size)
			_, err := io.ReadFull(r, buf)
			return err
		}},
	}
	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			var names []string
			err := sevenzip.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), 1<<20, func(e container.Entry, r io.Reader) error {
				names = append(names, e.Name)
				return tc.read(r, e)
			})
			if err != nil {
				t.Fatalf("VisitSolid: %v", err)
			}
			want := []string{".hidden/", "empty-dir/", "empty", ".hidden/skip.png", "ComicInfo.xml", "dup.png", "dup.png", "notes.txt"}
			if !reflect.DeepEqual(names, want) {
				t.Fatalf("names = %v, want %v", names, want)
			}
		})
	}
}

func TestVisitSolidDamagedMemberCRC32(t *testing.T) {
	base := readFixture(t, "solid-dups.cb7")
	targetCRC := crc32.ChecksumIEEE([]byte("first-dup-body"))
	var crcBytes [4]byte
	binary.LittleEndian.PutUint32(crcBytes[:], targetCRC)
	idx := bytes.Index(base, crcBytes[:])
	if idx < 0 || bytes.Count(base, crcBytes[:]) != 1 {
		t.Fatalf("failed to locate unique CRC32 for first dup.png (idx=%d)", idx)
	}
	corrupt := bytes.Clone(base)
	corrupt[idx] ^= 0x01
	refreshHeaderCRCs(corrupt)

	for _, tc := range []struct {
		name string
		read func(container.Entry, io.Reader) error
	}{
		{"read-all", func(_ container.Entry, r io.Reader) error {
			_, err := io.ReadAll(r)
			return err
		}},
		{"skip-bytes", func(container.Entry, io.Reader) error { return nil }},
		{"read-exact-no-eof-probe", func(e container.Entry, r io.Reader) error {
			if e.Size == 0 {
				return nil
			}
			buf := make([]byte, e.Size)
			_, err := io.ReadFull(r, buf)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var visited []int
			err := sevenzip.VisitSolid(context.Background(), bytes.NewReader(corrupt), int64(len(corrupt)), 1<<20, func(e container.Entry, r io.Reader) error {
				visited = append(visited, e.Index)
				return tc.read(e, r)
			})
			if !errors.Is(err, container.ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
			// Must stop at index 5 (first dup.png) and never visit index 6 or 7.
			if want := []int{0, 1, 2, 3, 4, 5}; !reflect.DeepEqual(visited, want) {
				t.Fatalf("visited indices = %v, want %v", visited, want)
			}
		})
	}
}

func TestVisitSolidZeroCRC32SkipsChecksumButValidatesStream(t *testing.T) {
	base := readFixture(t, "solid-deflate.cb7")
	pageCRC := crc32.ChecksumIEEE([]byte("page"))
	if got := binary.LittleEndian.Uint32(base[76:80]); got != pageCRC {
		t.Fatalf("unexpected CRC32 offset in solid-deflate.cb7: got %08x, want %08x", got, pageCRC)
	}
	zeroCRC := bytes.Clone(base)
	binary.LittleEndian.PutUint32(zeroCRC[76:80], 0)
	refreshHeaderCRCs(zeroCRC)

	got, err := collectAll(context.Background(), zeroCRC, 12)
	if err != nil {
		t.Fatalf("zero CRC32 archive failed: %v", err)
	}
	if len(got) != 2 || string(got[0].body) != "page" || string(got[1].body) != "non-page" {
		t.Fatalf("unexpected members: %+v", got)
	}

	// Corrupt a byte in the Deflate stream of the zero-CRC32 copy: must still fail.
	badStream := bytes.Clone(zeroCRC)
	badStream[32] ^= 0xff
	if _, err := collectAll(context.Background(), badStream, 12); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("corrupt stream with zero CRC32 = %v, want ErrCorrupt", err)
	}
}

func TestVisitSolidTruncatedAndCorruptStreams(t *testing.T) {
	for _, tc := range []struct {
		name string
		file string
		trim int
		flip int
	}{
		{"deflate-truncated-tail", "solid-deflate.cb7", 5, -1},
		{"zstd-truncated-tail", "solid-zstd.cb7", 10, -1},
		{"deflate-corrupt-payload", "solid-deflate.cb7", 0, 32},
		{"zstd-corrupt-payload", "solid-zstd.cb7", 0, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Clone(readFixture(t, tc.file))
			if tc.trim > 0 {
				data = data[:len(data)-tc.trim]
			}
			if tc.flip >= 0 {
				data[tc.flip] ^= 0xff
			}
			var calls int
			err := sevenzip.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), 1<<20, func(e container.Entry, r io.Reader) error {
				calls++
				_, err := io.ReadAll(r)
				return err
			})
			if !errors.Is(err, container.ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
			if tc.trim > 0 && calls != 0 {
				t.Fatalf("truncated header called visitor %d times, want 0", calls)
			}
		})
	}
}

func TestVisitSolidBudgetPreflightAndZeroBudget(t *testing.T) {
	data := readFixture(t, "solid-dups.cb7")
	// 11 + 20 + 14 + 16 + 11 = 72 bytes.
	const total = 72
	pStart, pEnd := packedRegion(data)

	// One byte short: rejected before ANY packed-data decoding or visitor call.
	src := &recordingReaderAt{Reader: bytes.NewReader(data)}
	var calls int
	err := sevenzip.VisitSolid(context.Background(), src, int64(len(data)), total-1, func(container.Entry, io.Reader) error {
		calls++
		return nil
	})
	if !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("budget %d err = %v, want ErrExtractionLimit", total-1, err)
	}
	if calls != 0 {
		t.Fatalf("visitor called %d times on budget overflow", calls)
	}
	if got := src.readsStartingAt(pStart, pEnd); got != 0 {
		t.Fatalf("packed region decode reads = %d, want 0 on preflight rejection", got)
	}

	// Zero budget rejects positive archive before decoding.
	srcZero := &recordingReaderAt{Reader: bytes.NewReader(data)}
	err = sevenzip.VisitSolid(context.Background(), srcZero, int64(len(data)), 0, func(container.Entry, io.Reader) error {
		calls++
		return nil
	})
	if !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("zero budget on positive archive = %v, want ErrExtractionLimit", err)
	}
	if got := srcZero.readsStartingAt(pStart, pEnd); got != 0 {
		t.Fatalf("packed region decode reads on zero budget = %d, want 0", got)
	}

	// Zero budget accepts dir/empty-only archive.
	empty := readFixture(t, "empty-only.cb7")
	got, err := collectAll(context.Background(), empty, 0)
	if err != nil {
		t.Fatalf("zero budget on empty-only archive: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d entries, want 2", len(got))
	}
}

func TestVisitSolidInvalidArgs(t *testing.T) {
	data := readFixture(t, "solid-deflate.cb7")
	ra := bytes.NewReader(data)
	noop := func(container.Entry, io.Reader) error { return nil }

	//nolint:staticcheck // intentionally testing nil context rejection
	if err := sevenzip.VisitSolid(nil, ra, int64(len(data)), 100, noop); err == nil {
		t.Error("expected error for nil context")
	}
	if err := sevenzip.VisitSolid(context.Background(), nil, int64(len(data)), 100, noop); !errors.Is(err, container.ErrCorrupt) {
		t.Errorf("nil ra = %v, want ErrCorrupt", err)
	}
	if err := sevenzip.VisitSolid(context.Background(), ra, -1, 100, noop); !errors.Is(err, container.ErrCorrupt) {
		t.Errorf("negative size = %v, want ErrCorrupt", err)
	}
	if err := sevenzip.VisitSolid(context.Background(), ra, int64(len(data)), -1, noop); !errors.Is(err, container.ErrExtractionLimit) {
		t.Errorf("negative maxBytes = %v, want ErrExtractionLimit", err)
	}
	if err := sevenzip.VisitSolid(context.Background(), ra, int64(len(data)), 100, nil); err == nil {
		t.Error("expected error for nil visitor")
	}
}

type cancelOnPackedReaderAt struct {
	*bytes.Reader
	pStart, pEnd int64
	cancel       context.CancelFunc
	canceled     bool
}

func (r *cancelOnPackedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if !r.canceled && off >= r.pStart && off < r.pEnd {
		r.canceled = true
		r.cancel()
	}
	return r.Reader.ReadAt(p, off)
}

func TestVisitSolidContextCancellationAndErrorIdentity(t *testing.T) {
	data := readFixture(t, "solid-dups.cb7")

	t.Run("pre-canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := sevenzip.VisitSolid(ctx, bytes.NewReader(data), int64(len(data)), 1<<20, func(container.Entry, io.Reader) error {
			t.Fatal("visitor must not run")
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})

	t.Run("pre-expired", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		err := sevenzip.VisitSolid(ctx, bytes.NewReader(data), int64(len(data)), 1<<20, func(container.Entry, io.Reader) error {
			t.Fatal("visitor must not run")
			return nil
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("canceled-in-callback", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var visited []int
		err := sevenzip.VisitSolid(ctx, bytes.NewReader(data), int64(len(data)), 1<<20, func(e container.Entry, r io.Reader) error {
			visited = append(visited, e.Index)
			if e.Index == 3 {
				_, _ = io.ReadAll(r)
				cancel()
				return nil
			}
			_, err := io.ReadAll(r)
			return err
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if want := []int{0, 1, 2, 3}; !reflect.DeepEqual(visited, want) {
			t.Fatalf("visited = %v, want %v", visited, want)
		}
	})

	t.Run("canceled-mid-stream-source", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pStart, pEnd := packedRegion(data)
		src := &cancelOnPackedReaderAt{
			Reader: bytes.NewReader(data),
			pStart: pStart,
			pEnd:   pEnd,
			cancel: cancel,
		}
		err := sevenzip.VisitSolid(ctx, src, int64(len(data)), 1<<20, func(e container.Entry, r io.Reader) error {
			_, err := io.ReadAll(r)
			return err
		})
		if !src.canceled {
			t.Fatal("expected cancel to trigger on packed region read")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})

	t.Run("callback-error-identity", func(t *testing.T) {
		sentinel := errors.New("writer disk full")
		var visited []int
		err := sevenzip.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), 1<<20, func(e container.Entry, r io.Reader) error {
			visited = append(visited, e.Index)
			if e.Index == 4 {
				var b [1]byte
				_, _ = r.Read(b[:])
				return sentinel
			}
			_, err := io.ReadAll(r)
			return err
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("err = %v, want %v", err, sentinel)
		}
		if want := []int{0, 1, 2, 3, 4}; !reflect.DeepEqual(visited, want) {
			t.Fatalf("visited = %v, want %v", visited, want)
		}
	})

	t.Run("source-error-identity", func(t *testing.T) {
		sentinel := errors.New("storage i/o error")
		pStart, pEnd := packedRegion(data)
		src := &failOnPackedReaderAt{
			Reader: bytes.NewReader(data),
			pStart: pStart,
			pEnd:   pEnd,
			err:    sentinel,
		}
		err := sevenzip.VisitSolid(context.Background(), src, int64(len(data)), 1<<20, func(e container.Entry, r io.Reader) error {
			_, err := io.ReadAll(r)
			return err
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("err = %v, want %v", err, sentinel)
		}
	})
}

type failOnPackedReaderAt struct {
	*bytes.Reader
	pStart, pEnd int64
	err          error
}

func (r *failOnPackedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= r.pStart && off < r.pEnd {
		return 0, r.err
	}
	return r.Reader.ReadAt(p, off)
}

func TestVisitSolidRetainedReaderInvalidated(t *testing.T) {
	data := readFixture(t, "solid-deflate.cb7")
	var retained []io.Reader
	err := sevenzip.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), 1<<20, func(e container.Entry, r io.Reader) error {
		retained = append(retained, r)
		_, err := io.ReadAll(r)
		return err
	})
	if err != nil {
		t.Fatalf("VisitSolid: %v", err)
	}
	var buf [8]byte
	for i, r := range retained {
		if n, err := r.Read(buf[:]); n != 0 || err == nil || errors.Is(err, io.EOF) {
			t.Errorf("retained reader %d Read = (%d, %v), want non-EOF error", i, n, err)
		}
	}
}

func TestListSolidHeaderOnlyAndErrors(t *testing.T) {
	for _, file := range []string{"solid-deflate.cb7", "solid-dups.cb7", "solid-zstd.cb7"} {
		t.Run(file, func(t *testing.T) {
			base := readFixture(t, file)
			pStart, pEnd := packedRegion(base)
			corrupt := bytes.Clone(base)
			corrupt[pStart] ^= 0xff
			src := &recordingReaderAt{Reader: bytes.NewReader(corrupt)}
			entries, err := sevenzip.ListSolid(context.Background(), src, int64(len(corrupt)))
			if err != nil {
				t.Fatalf("ListSolid(%s) with corrupt payload = %v, want nil", file, err)
			}
			if len(entries) == 0 {
				t.Fatalf("ListSolid(%s) returned zero entries", file)
			}
			if got := src.readsStartingAt(pStart, pEnd); got != 0 {
				t.Fatalf("ListSolid(%s) decoded packed region (%d reads starting in [%d,%d))", file, got, pStart, pEnd)
			}
			if src.closed {
				t.Fatalf("ListSolid(%s) closed caller-owned source", file)
			}
		})
	}

	data := readFixture(t, "solid-deflate.cb7")
	//nolint:staticcheck // intentionally testing nil context rejection
	if _, err := sevenzip.ListSolid(nil, bytes.NewReader(data), int64(len(data))); err == nil {
		t.Error("expected error for nil context")
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sevenzip.ListSolid(cancelled, bytes.NewReader(data), int64(len(data))); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled ListSolid = %v, want context.Canceled", err)
	}
	if _, err := sevenzip.ListSolid(context.Background(), nil, int64(len(data))); !errors.Is(err, container.ErrCorrupt) {
		t.Errorf("nil ra ListSolid = %v, want ErrCorrupt", err)
	}
	if _, err := sevenzip.ListSolid(context.Background(), bytes.NewReader(data), -1); !errors.Is(err, container.ErrCorrupt) {
		t.Errorf("negative size ListSolid = %v, want ErrCorrupt", err)
	}
	trunc := data[:6]
	if _, err := sevenzip.ListSolid(context.Background(), bytes.NewReader(trunc), int64(len(trunc))); !errors.Is(err, container.ErrCorrupt) {
		t.Errorf("truncated ListSolid = %v, want ErrCorrupt", err)
	}
}
