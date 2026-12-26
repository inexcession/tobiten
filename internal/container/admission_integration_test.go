package container_test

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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
)

type countingFormat struct {
	format     container.Format
	openCalls  atomic.Int64
	listCalls  atomic.Int64
	visitCalls atomic.Int64
}

func wrapCountingFormat(f container.Format) *countingFormat {
	cf := &countingFormat{}
	cf.format = container.Format{
		Name:     f.Name,
		Priority: f.Priority,
		Sniff:    f.Sniff,
		Open: func(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
			cf.openCalls.Add(1)
			return f.Open(ra, size)
		},
		ListSolid: func(ctx context.Context, ra io.ReaderAt, size int64) ([]container.Entry, error) {
			cf.listCalls.Add(1)
			return f.ListSolid(ctx, ra, size)
		},
		VisitSolid: func(ctx context.Context, ra io.ReaderAt, size, maxBytes int64, visit container.MemberVisitor) error {
			cf.visitCalls.Add(1)
			return f.VisitSolid(ctx, ra, size, maxBytes, visit)
		},
	}
	return cf
}

type admissionOwnedSource struct {
	*bytes.Reader
	mu         sync.Mutex
	reads      int
	readBytes  int64
	events     [][2]int64
	closed     atomic.Bool
	failAtRead int // 1-based read index to fail; 0 disables
	failErr    error
}

func (s *admissionOwnedSource) ReadAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	s.reads++
	idx := s.reads
	failAt := s.failAtRead
	failErr := s.failErr
	s.mu.Unlock()

	if failAt > 0 && idx == failAt {
		return 0, failErr
	}
	n, err := s.Reader.ReadAt(p, off)
	s.mu.Lock()
	s.readBytes += int64(n)
	s.events = append(s.events, [2]int64{off, int64(n)})
	s.mu.Unlock()
	return n, err
}

func (s *admissionOwnedSource) Close() error {
	s.closed.Store(true)
	return nil
}

func (s *admissionOwnedSource) snapshot() (total int64, events [][2]int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([][2]int64, len(s.events))
	copy(cp, s.events)
	return s.readBytes, cp
}

func loadAdmissionFixture(t *testing.T, rel string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Clean(rel))
	if err != nil {
		t.Fatalf("read fixture %s: %v", rel, err)
	}
	return b
}

func refresh7zHeaderCRCs(b []byte) {
	offset := binary.LittleEndian.Uint64(b[12:20])
	size := binary.LittleEndian.Uint64(b[20:28])
	nextCRC := crc32.ChecksumIEEE(b[32+offset : 32+offset+size])
	binary.LittleEndian.PutUint32(b[28:32], nextCRC)
	startCRC := crc32.ChecksumIEEE(b[12:32])
	binary.LittleEndian.PutUint32(b[8:12], startCRC)
}

func packed7zRegion(b []byte) (start, end int64) {
	offset := binary.LittleEndian.Uint64(b[12:20])
	return 32, 32 + int64(offset)
}

func TestAdmissionMixedCBRAndCB7DirectAndSolidContention(t *testing.T) {
	cb7Direct := loadAdmissionFixture(t, "sevenzip/testdata/direct-lzma2-encoded.cb7")
	cb7DirectLZMA := loadAdmissionFixture(t, "sevenzip/testdata/direct-lzma-encoded.cb7")
	cb7SolidLZMA2 := loadAdmissionFixture(t, "sevenzip/testdata/solid-lzma2-encoded.cb7")
	cb7SolidZstd := loadAdmissionFixture(t, "sevenzip/testdata/solid-zstd.cb7")
	cbrDirectCtrl := loadAdmissionFixture(t, "rar/testdata/non-solid-control.cbr")
	cbrDirectComp := loadAdmissionFixture(t, "rar/testdata/non-solid-compressed.cbr")
	cbrSolidCtrl := loadAdmissionFixture(t, "rar/testdata/solid-control.cbr")

	t.Run("capacity-1-cb7-blocks-cbr-and-symmetry", func(t *testing.T) {
		lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: 1})
		if err != nil {
			t.Fatal(err)
		}
		cbrFmt := wrapCountingFormat(rar.Format())
		cb7Fmt := wrapCountingFormat(sevenzip.Format())

		// Hold real CB7 direct stream open after partial read.
		cb7Src := &admissionOwnedSource{Reader: bytes.NewReader(cb7Direct)}
		cb7Stream, err := lim.OpenMember(context.Background(), cb7Fmt.format, cb7Src, int64(len(cb7Direct)), 0)
		if err != nil {
			t.Fatalf("OpenMember cb7: %v", err)
		}
		var prefix [5]byte
		if _, err := io.ReadFull(cb7Stream, prefix[:]); err != nil {
			t.Fatalf("partial read cb7: %v", err)
		}
		if st := lim.Stats(); st.Active != 1 || st.Retained != 1 || st.PeakActive != 1 || st.PeakRetained != 1 {
			t.Fatalf("unexpected stats holding cb7: %+v", st)
		}

		// Contending CBR and CB7 operations must be refused without constructing decoders.
		beforeCB7Open := cb7Fmt.openCalls.Load()
		_, err = lim.InspectDirect(context.Background(), cbrFmt.format, bytes.NewReader(cbrDirectCtrl), int64(len(cbrDirectCtrl)))
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)
		_, err = lim.OpenMember(context.Background(), cbrFmt.format, bytes.NewReader(cbrDirectComp), int64(len(cbrDirectComp)), 0)
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)
		_, err = lim.ListSolid(context.Background(), cbrFmt.format, bytes.NewReader(cbrSolidCtrl), int64(len(cbrSolidCtrl)))
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)
		err = lim.VisitSolid(context.Background(), cbrFmt.format, bytes.NewReader(cbrSolidCtrl), int64(len(cbrSolidCtrl)), 1<<16, func(container.Entry, io.Reader) error { return nil })
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)
		_, err = lim.ListSolid(context.Background(), cb7Fmt.format, bytes.NewReader(cb7SolidLZMA2), int64(len(cb7SolidLZMA2)))
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)

		if cbrFmt.openCalls.Load() != 0 || cbrFmt.listCalls.Load() != 0 || cbrFmt.visitCalls.Load() != 0 ||
			cb7Fmt.openCalls.Load() != beforeCB7Open || cb7Fmt.listCalls.Load() != 0 {
			t.Fatalf("contending operations invoked constructors unexpectedly")
		}

		// Finish reading CB7 stream, double-close it, ensure source stays open.
		rest, err := io.ReadAll(cb7Stream)
		if err != nil {
			t.Fatalf("drain cb7: %v", err)
		}
		if got := string(prefix[:]) + string(rest); got != "page-01-payload-data\n" {
			t.Fatalf("cb7 payload = %q, want page-01-payload-data\\n", got)
		}
		if err := cb7Stream.Close(); err != nil {
			t.Fatal(err)
		}
		if err := cb7Stream.Close(); err != nil {
			t.Fatal(err)
		}
		if cb7Src.closed.Load() {
			t.Fatal("cb7 stream closed caller-owned source")
		}

		// Symmetrically hold real CBR direct stream open while CB7 contends.
		cbrSrc := &admissionOwnedSource{Reader: bytes.NewReader(cbrDirectComp)}
		cbrStream, err := lim.OpenMember(context.Background(), cbrFmt.format, cbrSrc, int64(len(cbrDirectComp)), 0)
		if err != nil {
			t.Fatalf("OpenMember cbr: %v", err)
		}
		beforeCB7List := cb7Fmt.listCalls.Load()
		_, err = lim.InspectDirect(context.Background(), cb7Fmt.format, bytes.NewReader(cb7DirectLZMA), int64(len(cb7DirectLZMA)))
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)
		_, err = lim.ListSolid(context.Background(), cb7Fmt.format, bytes.NewReader(cb7SolidZstd), int64(len(cb7SolidZstd)))
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)
		if cb7Fmt.openCalls.Load() != beforeCB7Open || cb7Fmt.listCalls.Load() != beforeCB7List {
			t.Fatalf("CB7 contention invoked constructors while CBR stream held permit")
		}

		cbrBody, err := io.ReadAll(cbrStream)
		if err != nil {
			t.Fatal(err)
		}
		if string(cbrBody) != strings.Repeat("a", 64) {
			t.Fatalf("cbr payload mismatch: len=%d", len(cbrBody))
		}
		if err := cbrStream.Close(); err != nil {
			t.Fatal(err)
		}
		if cbrSrc.closed.Load() {
			t.Fatal("cbr stream closed caller-owned source")
		}

		// Healthy follow-up succeeds across both formats.
		if _, err := lim.ListSolid(context.Background(), cb7Fmt.format, bytes.NewReader(cb7SolidLZMA2), int64(len(cb7SolidLZMA2))); err != nil {
			t.Fatalf("follow-up cb7 ListSolid: %v", err)
		}
		if _, err := lim.InspectDirect(context.Background(), cbrFmt.format, bytes.NewReader(cbrDirectCtrl), int64(len(cbrDirectCtrl))); err != nil {
			t.Fatalf("follow-up cbr InspectDirect: %v", err)
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 || st.PeakActive != 1 || st.PeakRetained != 1 {
			t.Fatalf("unexpected final stats = %+v", st)
		}
	})

	t.Run("capacity-2-mixed-bounded-wait-and-cancel", func(t *testing.T) {
		lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
			Capacity:    2,
			MaxWaiters:  2,
			WaitTimeout: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		cbrFmt := wrapCountingFormat(rar.Format())
		cb7Fmt := wrapCountingFormat(sevenzip.Format())

		cbrStream, err := lim.OpenMember(context.Background(), cbrFmt.format, bytes.NewReader(cbrDirectComp), int64(len(cbrDirectComp)), 1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cbrStream.Close() })
		cb7Stream, err := lim.OpenMember(context.Background(), cb7Fmt.format, bytes.NewReader(cb7DirectLZMA), int64(len(cb7DirectLZMA)), 1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cb7Stream.Close() })
		if st := lim.Stats(); st.Active != 2 || st.Retained != 2 || st.PeakActive != 2 || st.PeakRetained != 2 {
			t.Fatalf("expected active/retained/peaks=2, got %+v", st)
		}

		ctx1, cancel1 := context.WithCancel(context.Background())
		defer cancel1()
		w1Err := make(chan error, 1)
		go func() {
			_, err := lim.ListSolid(ctx1, cb7Fmt.format, bytes.NewReader(cb7SolidZstd), int64(len(cb7SolidZstd)))
			w1Err <- err
		}()
		waitConditionOrErr(t, func() bool { return lim.Stats().Waiting == 1 }, w1Err, "cb7 waiter queued")

		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		w2Err := make(chan error, 1)
		var visited atomic.Int64
		go func() {
			err := lim.VisitSolid(ctx2, cbrFmt.format, bytes.NewReader(cbrSolidCtrl), int64(len(cbrSolidCtrl)), 1<<16, func(_ container.Entry, r io.Reader) error {
				visited.Add(1)
				_, err := io.Copy(io.Discard, r)
				return err
			})
			w2Err <- err
		}()
		waitConditionOrErr(t, func() bool { return lim.Stats().Waiting == 2 }, w2Err, "cbr waiter queued")

		// Fifth concurrent call is refused immediately.
		_, err = lim.InspectDirect(context.Background(), cbrFmt.format, bytes.NewReader(cbrDirectCtrl), int64(len(cbrDirectCtrl)))
		assertBusyDistinct(t, err, container.ErrDecoderSaturated)

		// Cancel first waiter and verify constructor was not called.
		cancel1()
		if err := recvErr(t, w1Err, "canceled cb7 waiter"); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled cb7 waiter err = %v, want context.Canceled", err)
		}
		if cb7Fmt.listCalls.Load() != 0 {
			t.Fatalf("canceled waiter invoked cb7 ListSolid")
		}

		// Close CBR stream -> queued CBR VisitSolid runs cleanly.
		if b, err := io.ReadAll(cbrStream); err != nil || string(b) != strings.Repeat("b", 64) {
			t.Fatalf("cbr stream = (%q, %v)", b, err)
		}
		if err := cbrStream.Close(); err != nil {
			t.Fatal(err)
		}
		if err := recvErr(t, w2Err, "queued cbr VisitSolid"); err != nil {
			t.Fatalf("queued cbr VisitSolid err = %v", err)
		}
		if got := visited.Load(); got != 7 {
			t.Fatalf("visited %d solid-control.cbr entries, want 7", got)
		}

		// Close CB7 stream and confirm full release.
		if b, err := io.ReadAll(cb7Stream); err != nil || string(b) != "page-02-payload-data\n" {
			t.Fatalf("cb7 stream = (%q, %v)", b, err)
		}
		if err := cb7Stream.Close(); err != nil {
			t.Fatal(err)
		}
		if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 || st.PeakActive != 2 || st.PeakRetained != 2 {
			t.Fatalf("unexpected final stats = %+v", st)
		}
	})
}

func TestAdmissionPreservesOrdinalsEmptyBypassCRCAndSourceOwnership(t *testing.T) {
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	cbrFmt := rar.Format()
	cb7Fmt := sevenzip.Format()

	// 1. Duplicate-name ordinals (direct CBR and solid CBR/CB7).
	cbrDup := loadAdmissionFixture(t, "rar/testdata/duplicate-names.cbr")
	meta, err := lim.InspectDirect(context.Background(), cbrFmt, bytes.NewReader(cbrDup), int64(len(cbrDup)))
	if err != nil {
		t.Fatal(err)
	}
	if len(meta.Entries) != 2 || meta.Entries[0].Index != 0 || meta.Entries[1].Index != 1 {
		t.Fatalf("unexpected duplicate-names.cbr entries: %+v", meta.Entries)
	}
	for idx, wantSize := range []int64{63, 60} {
		rc, err := lim.OpenMember(context.Background(), cbrFmt, bytes.NewReader(cbrDup), int64(len(cbrDup)), idx)
		if err != nil {
			t.Fatalf("OpenMember dup[%d]: %v", idx, err)
		}
		b, err := io.ReadAll(rc)
		cerr := rc.Close()
		if err != nil || cerr != nil || int64(len(b)) != wantSize {
			t.Fatalf("dup[%d] = (len=%d, read=%v, close=%v), want len=%d", idx, len(b), err, cerr, wantSize)
		}
	}

	cbrSolidDup := loadAdmissionFixture(t, "rar/testdata/solid-duplicates.cbr")
	var cbrDupBodies []string
	if err := lim.VisitSolid(context.Background(), cbrFmt, bytes.NewReader(cbrSolidDup), int64(len(cbrSolidDup)), 1<<16, func(e container.Entry, r io.Reader) error {
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		if e.Index != len(cbrDupBodies) || string(e.NameBytes) != "a.png" {
			t.Fatalf("unexpected solid dup entry: %+v", e)
		}
		cbrDupBodies = append(cbrDupBodies, string(b))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(cbrDupBodies) != 2 || cbrDupBodies[0] == cbrDupBodies[1] {
		t.Fatalf("solid-duplicates.cbr did not preserve distinct bodies")
	}

	// 2. Empty bypass (zero-byte entries and zero-budget empty archives).
	cb7EmptyTail := loadAdmissionFixture(t, "sevenzip/testdata/empty-tail.cb7")
	emptySrc := &admissionOwnedSource{Reader: bytes.NewReader(cb7EmptyTail)}
	rc, err := lim.OpenMember(context.Background(), cb7Fmt, emptySrc, int64(len(cb7EmptyTail)), 1)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(rc); err != nil || len(b) != 0 {
		t.Fatalf("empty-tail[1] = (%q, %v), want empty", b, err)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
	if emptySrc.closed.Load() {
		t.Fatal("closed caller-owned source on empty bypass")
	}
	for _, tc := range []struct {
		name string
		f    container.Format
		path string
	}{
		{"cbr-empty-only", cbrFmt, "rar/testdata/empty-only.cbr"},
		{"cb7-empty-only", cb7Fmt, "sevenzip/testdata/empty-only.cb7"},
	} {
		data := loadAdmissionFixture(t, tc.path)
		if err := lim.VisitSolid(context.Background(), tc.f, bytes.NewReader(data), int64(len(data)), 0, func(_ container.Entry, r io.Reader) error {
			_, err := io.Copy(io.Discard, r)
			return err
		}); err != nil {
			t.Fatalf("%s zero-budget VisitSolid failed: %v", tc.name, err)
		}
	}

	// 3. CRC mismatch in CB7 solid archive returns ErrCorrupt (not ErrDecoderBusy).
	cb7Dups := loadAdmissionFixture(t, "sevenzip/testdata/solid-dups.cb7")
	targetCRC := crc32.ChecksumIEEE([]byte("first-dup-body"))
	var crcBytes [4]byte
	binary.LittleEndian.PutUint32(crcBytes[:], targetCRC)
	idx := bytes.Index(cb7Dups, crcBytes[:])
	if idx < 0 || bytes.Count(cb7Dups, crcBytes[:]) != 1 {
		t.Fatalf("failed to locate unique CRC32 in solid-dups.cb7 (idx=%d)", idx)
	}
	corruptCB7 := bytes.Clone(cb7Dups)
	corruptCB7[idx] ^= 0x01
	refresh7zHeaderCRCs(corruptCB7)
	err = lim.VisitSolid(context.Background(), cb7Fmt, bytes.NewReader(corruptCB7), int64(len(corruptCB7)), 1<<16, func(_ container.Entry, r io.Reader) error {
		_, err := io.Copy(io.Discard, r)
		return err
	})
	if !errors.Is(err, container.ErrCorrupt) || errors.Is(err, container.ErrDecoderBusy) {
		t.Fatalf("CRC mismatch err = %v, want ErrCorrupt only", err)
	}

	// 4. Solid fallback, encrypted, symlink, and underlying source error identity.
	cbrSolidCtrl := loadAdmissionFixture(t, "rar/testdata/solid-control.cbr")
	if _, err := lim.InspectDirect(context.Background(), cbrFmt, bytes.NewReader(cbrSolidCtrl), int64(len(cbrSolidCtrl))); !errors.Is(err, container.ErrExtractionRequired) || errors.Is(err, container.ErrDecoderBusy) {
		t.Fatalf("solid CBR InspectDirect err = %v, want ErrExtractionRequired", err)
	}
	cb7SolidDeflate := loadAdmissionFixture(t, "sevenzip/testdata/solid-deflate.cb7")
	if _, err := lim.InspectDirect(context.Background(), cb7Fmt, bytes.NewReader(cb7SolidDeflate), int64(len(cb7SolidDeflate))); !errors.Is(err, container.ErrExtractionRequired) || errors.Is(err, container.ErrDecoderBusy) {
		t.Fatalf("solid CB7 InspectDirect err = %v, want ErrExtractionRequired", err)
	}
	cbrEncEntry := loadAdmissionFixture(t, "rar/testdata/encrypted-entry.cbr")
	if _, err := lim.OpenMember(context.Background(), cbrFmt, bytes.NewReader(cbrEncEntry), int64(len(cbrEncEntry)), 0); !errors.Is(err, container.ErrEncrypted) {
		t.Fatalf("encrypted-entry.cbr err = %v, want ErrEncrypted", err)
	}
	cbrEncHeader := loadAdmissionFixture(t, "rar/testdata/encrypted-header.cbr")
	if _, err := lim.InspectDirect(context.Background(), cbrFmt, bytes.NewReader(cbrEncHeader), int64(len(cbrEncHeader))); !errors.Is(err, container.ErrEncrypted) {
		t.Fatalf("encrypted-header.cbr err = %v, want ErrEncrypted", err)
	}
	cbrSym := loadAdmissionFixture(t, "rar/testdata/symlink.cbr")
	if _, err := lim.OpenMember(context.Background(), cbrFmt, bytes.NewReader(cbrSym), int64(len(cbrSym)), 1); !errors.Is(err, container.ErrUnsupported) {
		t.Fatalf("symlink.cbr err = %v, want ErrUnsupported", err)
	}
	ioSentinel := errors.New("underlying io boom")
	failSrc := &admissionOwnedSource{Reader: bytes.NewReader(cb7Dups), failAtRead: 1, failErr: ioSentinel}
	if _, err := lim.ListSolid(context.Background(), cb7Fmt, failSrc, int64(len(cb7Dups))); !errors.Is(err, ioSentinel) || errors.Is(err, container.ErrDecoderBusy) {
		t.Fatalf("source error identity lost: %v", err)
	}
	if failSrc.closed.Load() {
		t.Fatal("closed caller-owned source on error")
	}

	// 5. One-pass solid reads with Capacity=1 prove no nested acquisition.
	for _, tc := range []struct {
		path               string
		wantStartsInPacked int
	}{
		{"sevenzip/testdata/solid-dups.cb7", 1},
		{"sevenzip/testdata/solid-zstd.cb7", 1},
		// solid-lzma2-encoded.cb7 stores an encoded header inside the packed region
		// (1 encoded-header read + 1 solid-stream read = 2, not once per member).
		{"sevenzip/testdata/solid-lzma2-encoded.cb7", 2},
	} {
		data := loadAdmissionFixture(t, tc.path)
		pStart, pEnd := packed7zRegion(data)
		src := &admissionOwnedSource{Reader: bytes.NewReader(data)}
		if err := lim.VisitSolid(context.Background(), cb7Fmt, src, int64(len(data)), 1<<16, func(_ container.Entry, r io.Reader) error {
			_, err := io.Copy(io.Discard, r)
			return err
		}); err != nil {
			t.Fatalf("one-pass %s failed: %v", tc.path, err)
		}
		if src.closed.Load() {
			t.Fatalf("closed caller-owned source for %s", tc.path)
		}
		_, events := src.snapshot()
		startsInPacked := 0
		for _, ev := range events {
			if ev[1] > 0 && ev[0] >= pStart && ev[0] < pEnd {
				startsInPacked++
			}
		}
		if startsInPacked != tc.wantStartsInPacked {
			t.Fatalf("%s reads starting in packed region = %d, want %d (events=%v)", tc.path, startsInPacked, tc.wantStartsInPacked, events)
		}
	}

	// CBR solid-control.cbr one-pass read bound (header preflight + single sequential pass).
	cbrSrc := &admissionOwnedSource{Reader: bytes.NewReader(cbrSolidCtrl)}
	if err := lim.VisitSolid(context.Background(), cbrFmt, cbrSrc, int64(len(cbrSolidCtrl)), 1<<16, func(_ container.Entry, r io.Reader) error {
		_, err := io.Copy(io.Discard, r)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if totalRead, _ := cbrSrc.snapshot(); totalRead > int64(len(cbrSolidCtrl))*3 {
		t.Fatalf("cbr solid-control read %d bytes for %d-byte archive", totalRead, len(cbrSolidCtrl))
	}
	if cbrSrc.closed.Load() {
		t.Fatal("closed caller-owned CBR source")
	}

	if st := lim.Stats(); st.Active != 0 || st.Retained != 0 || st.Waiting != 0 {
		t.Fatalf("leaked permits at end of test: %+v", st)
	}
}

func TestAdmissionLowLevelConcurrentReadsIntact(t *testing.T) {
	cb7Data := loadAdmissionFixture(t, "sevenzip/testdata/non-solid-control.cb7")
	cbrData := loadAdmissionFixture(t, "rar/testdata/non-solid-compressed.cbr")

	cb7Reader, err := sevenzip.Open(bytes.NewReader(cb7Data), int64(len(cb7Data)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cb7Reader.Close() }()

	cbrReader, err := rar.Open(bytes.NewReader(cbrData), int64(len(cbrData)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cbrReader.Close() }()

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 4 {
		for _, idx := range []int{6, 7} {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				rc, err := cb7Reader.Open(i)
				if err != nil {
					errs <- err
					return
				}
				_, rerr := io.ReadAll(rc)
				cerr := rc.Close()
				if rerr != nil || cerr != nil {
					errs <- errors.Join(rerr, cerr)
				}
			}(idx)
		}
		for _, idx := range []int{0, 1} {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				rc, err := cbrReader.Open(i)
				if err != nil {
					errs <- err
					return
				}
				b, rerr := io.ReadAll(rc)
				cerr := rc.Close()
				if rerr != nil || cerr != nil {
					errs <- errors.Join(rerr, cerr)
					return
				}
				want := strings.Repeat("a", 64)
				if i == 1 {
					want = strings.Repeat("b", 64)
				}
				if !reflect.DeepEqual(string(b), want) {
					errs <- errors.New("unexpected CBR payload")
				}
			}(idx)
		}
	}
	waitGroupBounded(t, &wg, "concurrent low-level reads finished")
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent low-level read failed: %v", err)
	}
}
