package sevenzip

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"testing"

	"github.com/bodgit/sevenzip/internal/lzma"
	"github.com/bodgit/sevenzip/internal/lzma2"
	"github.com/bodgit/sevenzip/internal/ppmd"
	"github.com/bodgit/sevenzip/internal/zstd"
)

func encodeUint64(v uint64) []byte {
	if v < 0x80 {
		return []byte{byte(v)}
	}
	var out [9]byte
	for n := 1; n <= 8; n++ {
		if n == 8 || v < uint64(1)<<(7*(n+1)) {
			if n == 8 {
				out[0] = 0xff
			} else {
				mask := byte(0xff << (8 - n))
				top := byte(v >> (8 * n))
				out[0] = mask | top
			}
			for i := range n {
				out[1+i] = byte(v >> (8 * i))
			}
			return out[:1+n]
		}
	}
	return nil
}

func buildTestArchive(packed []byte, nextHeader []byte) []byte {
	var buf bytes.Buffer
	buf.Write([]byte{'7', 'z', 0xbc, 0xaf, 0x27, 0x1c, 0x00, 0x04})
	buf.Write(make([]byte, 4)) // start CRC placeholder
	var start [20]byte
	binary.LittleEndian.PutUint64(start[0:8], uint64(len(packed)))
	binary.LittleEndian.PutUint64(start[8:16], uint64(len(nextHeader)))
	binary.LittleEndian.PutUint32(start[16:20], crc32.ChecksumIEEE(nextHeader))
	buf.Write(start[:])
	buf.Write(packed)
	buf.Write(nextHeader)
	out := buf.Bytes()
	binary.LittleEndian.PutUint32(out[8:12], crc32.ChecksumIEEE(out[12:32]))
	return out
}

func TestPreflightRejectsBeforeConstructorHook(t *testing.T) {
	// Stacked folder: LZMA (dict=8192, LC=3, LP=0 -> model=12288+4096=16384, total=24576) x2 = 49152.
	var hdr bytes.Buffer
	hdr.WriteByte(idHeader)
	hdr.WriteByte(idMainStreamsInfo)
	hdr.WriteByte(idPackInfo)
	hdr.Write(encodeUint64(0)) // position
	hdr.Write(encodeUint64(1)) // streams
	hdr.WriteByte(idSize)
	hdr.Write(encodeUint64(4)) // packed size
	hdr.WriteByte(idEnd)
	hdr.WriteByte(idUnpackInfo)
	hdr.WriteByte(idFolder)
	hdr.Write(encodeUint64(1)) // 1 folder
	hdr.WriteByte(0)           // external = 0
	hdr.Write(encodeUint64(2)) // 2 coders
	// Coder 0: LZMA, dict = 8192, prop = 0x5d (LC=3, LP=0, PB=2)
	props := make([]byte, 5)
	props[0] = 0x5d
	binary.LittleEndian.PutUint32(props[1:5], 8192)
	hdr.WriteByte(0x20 | byte(len(methodLZMA)))
	hdr.Write(methodLZMA)
	hdr.Write(encodeUint64(uint64(len(props))))
	hdr.Write(props)
	// Coder 1: LZMA, dict = 8192, prop = 0x5d (LC=3, LP=0, PB=2)
	hdr.WriteByte(0x20 | byte(len(methodLZMA)))
	hdr.Write(methodLZMA)
	hdr.Write(encodeUint64(uint64(len(props))))
	hdr.Write(props)
	// Bind pair: coder 1 input 1 <- coder 0 output 0
	hdr.Write(encodeUint64(1))
	hdr.Write(encodeUint64(0))
	hdr.WriteByte(idCodersUnpackSize)
	hdr.Write(encodeUint64(4))
	hdr.Write(encodeUint64(4))
	hdr.WriteByte(idEnd)
	hdr.WriteByte(idEnd)
	hdr.WriteByte(idEnd)

	archive := buildTestArchive([]byte{1, 2, 3, 4}, hdr.Bytes())

	const wantBudget = 2 * (8192 + (0x300<<3)*2 + lzma.FixedStateBytes)

	// One byte below combined budget: rejected before any constructor hook runs.
	limits := DefaultLimits()
	limits.MaxFolderDecoderBytes = wantBudget - 1
	zr, err := NewReaderWithLimits(bytes.NewReader(archive), int64(len(archive)), limits)
	if err != nil {
		t.Fatalf("NewReaderWithLimits failed: %v", err)
	}
	defer func() { _ = zr.Close() }()

	hookCalls := 0
	zr.decoderHook = func(_, _ []byte, _ uint64, _ []io.ReadCloser, _ uint64) (io.ReadCloser, error) {
		hookCalls++
		return io.NopCloser(bytes.NewReader(nil)), nil
	}

	if _, _, _, err := zr.folderReader(zr.si, 0); !errors.Is(err, ErrLimit) {
		t.Fatalf("folderReader err = %v, want ErrLimit", err)
	}
	if hookCalls != 0 {
		t.Fatalf("decoder constructor called %d times on preflight rejection", hookCalls)
	}
	if st := zr.Stats(); st.LiveDecoders != 0 {
		t.Fatalf("LiveDecoders = %d, want 0", st.LiveDecoders)
	}

	// Exact boundary: preflight accepts and invokes hook twice.
	zr.limits.MaxFolderDecoderBytes = wantBudget
	fr, _, _, err := zr.folderReader(zr.si, 0)
	if err != nil {
		t.Fatalf("folderReader at exact boundary failed: %v", err)
	}
	if hookCalls != 2 {
		t.Fatalf("hookCalls = %d, want 2", hookCalls)
	}
	if st := zr.Stats(); st.LiveDecoders != 1 || st.MaxFolderDecoderBytes != wantBudget {
		t.Fatalf("unexpected stats while open: %+v", st)
	}
	if err := fr.Close(); err != nil {
		t.Fatalf("fr.Close: %v", err)
	}
	if st := zr.Stats(); st.LiveDecoders != 0 || st.PeakLiveDecoders != 1 {
		t.Fatalf("unexpected stats after close: %+v", st)
	}
}

type trackingCloser struct {
	io.Reader
	closes int
}

func (c *trackingCloser) Close() error {
	c.closes++
	return nil
}

func TestFolderReaderClosesPartialChainOnFailure(t *testing.T) {
	f := &folder{
		in:            2,
		out:           2,
		packedStreams: 1,
		coder: []*coder{
			{id: methodCopy, in: 1, out: 1},
			{id: methodCopy, in: 1, out: 1},
		},
		bindPair:      []*bindPair{{in: 1, out: 0}},
		size:          []uint64{4, 4},
		packed:        []uint64{0},
		unpackOut:     1,
		unpackSizeVal: 4,
	}
	si := &streamsInfo{
		packInfo:   &packInfo{position: 0, streams: 1, size: []uint64{4}},
		unpackInfo: &unpackInfo{folder: []*folder{f}},
	}
	var first *trackingCloser
	calls := 0
	failErr := errors.New("second coder boom")
	hook := func(_, _ []byte, _ uint64, readers []io.ReadCloser, _ uint64) (io.ReadCloser, error) {
		calls++
		if calls == 1 {
			first = &trackingCloser{Reader: readers[0]}
			return first, nil
		}
		return nil, failErr
	}
	_, _, _, err := si.folderReader(bytes.NewReader([]byte{1, 2, 3, 4}), 0, "", 1<<20, hook, nil, nil)
	if !errors.Is(err, failErr) {
		t.Fatalf("err = %v, want %v", err, failErr)
	}
	if first == nil || first.closes != 1 {
		t.Fatalf("first coder reader closes = %v, want 1", first)
	}
}

func TestFileReaderCloseOnSeekErrorReleasesDecoder(t *testing.T) {
	closed := false
	rc := &seekFailRC{onClose: func() { closed = true }}
	fr := &fileReader{rc: rc, n: 4}
	err := fr.Close()
	if err == nil {
		t.Fatal("expected seek error")
	}
	if !closed {
		t.Fatal("fileReader.Close leaked underlying reader on seek error")
	}
}

type seekFailRC struct {
	onClose func()
}

func (s *seekFailRC) Read([]byte) (int, error)       { return 0, io.EOF }
func (s *seekFailRC) Seek(int64, int) (int64, error) { return 0, errors.New("seek failed") }
func (s *seekFailRC) Size() int64                    { return 4 }
func (s *seekFailRC) Close() error                   { s.onClose(); return nil }

func TestCodecPropertyBoundsAndOverflow(t *testing.T) {
	// LZMA2 p[0]=40 -> math.MaxUint32 (no 32-bit overflow).
	got, err := lzma2.ParseProperties([]byte{40})
	if err != nil || got != math.MaxUint32 {
		t.Fatalf("lzma2 p=40 => (%d, %v), want (%d, nil)", got, err, uint64(math.MaxUint32))
	}
	if _, err := lzma2.ParseProperties([]byte{41}); err == nil {
		t.Fatal("expected error for lzma2 p=41")
	}
	if _, err := lzma2.NewReaderWithLimit([]byte{40}, 4, []io.ReadCloser{io.NopCloser(bytes.NewReader(nil))}, DefaultMaxFolderDecoderBytes); !errors.Is(err, lzma2.ErrDictLimit) {
		t.Fatalf("lzma2 p=40 err = %v, want ErrDictLimit", err)
	}

	// LZMA: caller slice must not be mutated and oversized dict rejects before decode.
	lzmaProps := []byte{0x5d, 0x00, 0x00, 0x01, 0x00} // 64 KiB
	orig := bytes.Clone(lzmaProps)
	if _, err := lzma.NewReaderWithLimit(lzmaProps, 10, []io.ReadCloser{io.NopCloser(bytes.NewReader(nil))}, 65535); !errors.Is(err, lzma.ErrDictLimit) {
		t.Fatalf("lzma limit err = %v, want ErrDictLimit", err)
	}
	if !bytes.Equal(lzmaProps, orig) {
		t.Fatalf("lzma mutated caller properties slice: %x != %x", lzmaProps, orig)
	}

	// PPMD: excessive memory (including FixedStateBytes) rejects before allocation.
	ppmdProps := []byte{6, 0x00, 0x00, 0x10, 0x00} // 1 MiB
	if _, err := ppmd.NewReaderWithLimit(ppmdProps, 10, []io.ReadCloser{io.NopCloser(bytes.NewReader(nil))}, (1<<20)+ppmd.FixedStateBytes-1); !errors.Is(err, ppmd.ErrMemoryLimit) {
		t.Fatalf("ppmd limit err = %v, want ErrMemoryLimit", err)
	}
	if _, _, err := ppmd.ParseProperties([]byte{1, 0x00, 0x08, 0x00, 0x00}); err == nil {
		t.Fatal("expected error for ppmd order < 2")
	}

	// Zstd: budget below MinWindowSize + ring/block/table overhead rejects before creating decoder.
	minZstdBudget := zstd.TotalBudgetForWindow(zstd.MinWindowSize)
	if _, err := zstd.NewReaderWithLimit(nil, 0, []io.ReadCloser{io.NopCloser(bytes.NewReader(nil))}, minZstdBudget-1); !errors.Is(err, zstd.ErrWindowLimit) {
		t.Fatalf("zstd min window err = %v, want ErrWindowLimit", err)
	}
	if win, err := zstd.MaxWindowForBudget(zstd.TotalBudgetForWindow(2 << 20)); err != nil || win != 2<<20 {
		t.Fatalf("MaxWindowForBudget(2MiB) = (%d, %v), want (%d, nil)", win, err, 2<<20)
	}
	if win, err := zstd.MaxWindowForBudget(zstd.TotalBudgetForWindow(2<<20) - 1); err != nil || win != (2<<20)-1 {
		t.Fatalf("MaxWindowForBudget(2MiB-1) = (%d, %v), want (%d, nil)", win, err, (2<<20)-1)
	}
}

func TestTwoStageEncodedHeaderIntermediateLimitAndHookSpy(t *testing.T) {
	// Two-stage Copy encoded header where intermediate output = 200 bytes and final output = 20 bytes.
	build := func(intermediate, final uint64) []byte {
		var hdr bytes.Buffer
		hdr.WriteByte(idEncodedHeader)
		hdr.WriteByte(idPackInfo)
		hdr.Write(encodeUint64(0))
		hdr.Write(encodeUint64(1))
		hdr.WriteByte(idSize)
		hdr.Write(encodeUint64(final))
		hdr.WriteByte(idEnd)
		hdr.WriteByte(idUnpackInfo)
		hdr.WriteByte(idFolder)
		hdr.Write(encodeUint64(1))
		hdr.WriteByte(0)
		hdr.Write(encodeUint64(2))
		hdr.WriteByte(byte(len(methodCopy)))
		hdr.Write(methodCopy)
		hdr.WriteByte(byte(len(methodCopy)))
		hdr.Write(methodCopy)
		hdr.Write(encodeUint64(1))
		hdr.Write(encodeUint64(0))
		hdr.WriteByte(idCodersUnpackSize)
		hdr.Write(encodeUint64(intermediate))
		hdr.Write(encodeUint64(final))
		hdr.WriteByte(idEnd)
		hdr.WriteByte(idEnd)
		// Valid 20-byte inner empty header padded to final bytes (just idHeader + idEnd).
		inner := []byte{idHeader, idEnd}
		return buildTestArchive(inner, hdr.Bytes())
	}

	// Intermediate size 200 > MaxDecodedHeaderBytes 199: rejected with ZERO constructor hook calls.
	data := build(200, 2)
	hookCalls := 0
	zr := &Reader{
		limits: DefaultLimits(),
		decoderHook: func(_, _ []byte, _ uint64, readers []io.ReadCloser, _ uint64) (io.ReadCloser, error) {
			hookCalls++
			return readers[0], nil
		},
	}
	zr.limits.MaxDecodedHeaderBytes = 199
	if err := zr.init(bytes.NewReader(data), int64(len(data))); !errors.Is(err, ErrLimit) {
		t.Fatalf("intermediate 200 > 199 err = %v, want ErrLimit", err)
	}
	if hookCalls != 0 {
		t.Fatalf("decoder constructor called %d times on intermediate header rejection", hookCalls)
	}

	// Intermediate size 200 == MaxDecodedHeaderBytes 200: passes intermediate check and opens.
	zr2 := &Reader{
		limits: DefaultLimits(),
		decoderHook: func(_, _ []byte, _ uint64, readers []io.ReadCloser, _ uint64) (io.ReadCloser, error) {
			hookCalls++
			return readers[0], nil
		},
	}
	zr2.limits.MaxDecodedHeaderBytes = 200
	if err := zr2.init(bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatalf("intermediate 200 == 200 err = %v, want nil", err)
	}
	_ = zr2.Close()
	if hookCalls != 2 {
		t.Fatalf("hookCalls = %d, want 2", hookCalls)
	}
}

func TestLimitedHeaderReaderChargeFailureNotSwallowedByReadFull(t *testing.T) {
	budget := newMetaBudget(4)
	lr := newLimitedHeaderReader(bytes.NewReader([]byte("abcdef")), 16, budget)
	buf := make([]byte, 5)
	n, err := io.ReadFull(lr, buf)
	if !errors.Is(err, ErrLimit) {
		t.Fatalf("io.ReadFull err = (%d, %v), want ErrLimit", n, err)
	}
	// Subsequent reads stay latched on ErrLimit.
	if _, err := lr.ReadByte(); !errors.Is(err, ErrLimit) {
		t.Fatalf("follow-up ReadByte err = %v, want ErrLimit", err)
	}
}

func TestFixedCodecStateAllowances(t *testing.T) {
	// Bzip2 must reserve >= 900,000 * 4 bytes (stdlib tt []uint32).
	if bzip2StateBytes < 900_000*4 {
		t.Fatalf("bzip2StateBytes = %d < 3,600,000", bzip2StateBytes)
	}
	f := &folder{
		in:            1,
		out:           1,
		packedStreams: 1,
		coder:         []*coder{{id: methodBzip2, in: 1, out: 1}},
		size:          []uint64{4},
		packed:        []uint64{0},
	}
	if _, err := preflightFolderDecoders(f, bzip2StateBytes-1); !errors.Is(err, ErrLimit) {
		t.Fatalf("bzip2 -1 err = %v, want ErrLimit", err)
	}
	if plan, err := preflightFolderDecoders(f, bzip2StateBytes); err != nil || plan.totalBytes != bzip2StateBytes {
		t.Fatalf("bzip2 exact = (%+v, %v), want (%d, nil)", plan, err, bzip2StateBytes)
	}

	// LZMA with LC=8, LP=4 (props code = (0*5+4)*9+8 = 44) allocates 6 MiB literal probs.
	maxLitProps := []byte{(0*5+4)*9 + 8, 0x00, 0x10, 0x00, 0x00} // dict = 4096
	wantLZMA := uint64(4096) + (0x300<<12)*2 + lzma.FixedStateBytes
	fLZMA := &folder{
		in:            1,
		out:           1,
		packedStreams: 1,
		coder:         []*coder{{id: methodLZMA, in: 1, out: 1, properties: maxLitProps}},
		size:          []uint64{4},
		packed:        []uint64{0},
	}
	if _, err := preflightFolderDecoders(fLZMA, wantLZMA-1); !errors.Is(err, ErrLimit) {
		t.Fatalf("lzma LC=8,LP=4 -1 err = %v, want ErrLimit", err)
	}
	if plan, err := preflightFolderDecoders(fLZMA, wantLZMA); err != nil || plan.totalBytes != wantLZMA {
		t.Fatalf("lzma LC=8,LP=4 exact = (%+v, %v), want (%d, nil)", plan, err, wantLZMA)
	}

	// LZMA2 reserves worst-case literal model + fixed state alongside dict.
	wantLZMA2 := uint64(4096) + lzma2.MaxModelBytes
	fLZMA2 := &folder{
		in:            1,
		out:           1,
		packedStreams: 1,
		coder:         []*coder{{id: methodLZMA2, in: 1, out: 1, properties: []byte{0}}},
		size:          []uint64{4},
		packed:        []uint64{0},
	}
	if _, err := preflightFolderDecoders(fLZMA2, wantLZMA2-1); !errors.Is(err, ErrLimit) {
		t.Fatalf("lzma2 -1 err = %v, want ErrLimit", err)
	}
	if plan, err := preflightFolderDecoders(fLZMA2, wantLZMA2); err != nil || plan.totalBytes != wantLZMA2 {
		t.Fatalf("lzma2 exact = (%+v, %v), want (%d, nil)", plan, err, wantLZMA2)
	}
}

func TestNegativeLimitsRejected(t *testing.T) {
	l := DefaultLimits()
	l.MaxMetadataBytes = -1
	if _, err := NewReaderWithLimits(bytes.NewReader(nil), 0, l); !errors.Is(err, ErrLimit) {
		t.Fatalf("err = %v, want ErrLimit", err)
	}
}

func TestRejectDuplicateAndCyclicBindPairsAndPackedStreams(t *testing.T) {
	makeFolderHeader := func(build func(*bytes.Buffer)) []byte {
		var hdr bytes.Buffer
		hdr.WriteByte(idHeader)
		hdr.WriteByte(idMainStreamsInfo)
		hdr.WriteByte(idPackInfo)
		hdr.Write(encodeUint64(0))
		hdr.Write(encodeUint64(2))
		hdr.WriteByte(idSize)
		hdr.Write(encodeUint64(1))
		hdr.Write(encodeUint64(1))
		hdr.WriteByte(idEnd)
		hdr.WriteByte(idUnpackInfo)
		hdr.WriteByte(idFolder)
		hdr.Write(encodeUint64(1))
		hdr.WriteByte(0)
		build(&hdr)
		hdr.WriteByte(idCodersUnpackSize)
		hdr.Write(encodeUint64(1))
		hdr.Write(encodeUint64(1))
		hdr.WriteByte(idEnd)
		hdr.WriteByte(idEnd)
		hdr.WriteByte(idEnd)
		return buildTestArchive([]byte{1, 2}, hdr.Bytes())
	}

	cases := []struct {
		name  string
		build func(*bytes.Buffer)
	}{
		{
			name: "forward-reference-cycle",
			build: func(b *bytes.Buffer) {
				b.Write(encodeUint64(2))
				// Coder 0 (1 in, 1 out), Coder 1 (1 in, 1 out)
				b.WriteByte(byte(len(methodCopy)))
				b.Write(methodCopy)
				b.WriteByte(byte(len(methodCopy)))
				b.Write(methodCopy)
				// Invalid forward bind pair: coder 0 input 0 <- coder 1 output 1
				b.Write(encodeUint64(0))
				b.Write(encodeUint64(1))
			},
		},
		{
			name: "duplicate-packed-index",
			build: func(b *bytes.Buffer) {
				b.Write(encodeUint64(2))
				// Coder 0 (2 in, 1 out), Coder 1 (1 in, 1 out) -> 2 packed streams
				b.WriteByte(0x10 | byte(len(methodCopy)))
				b.Write(methodCopy)
				b.Write(encodeUint64(2))
				b.Write(encodeUint64(1))
				b.WriteByte(byte(len(methodCopy)))
				b.Write(methodCopy)
				// Bind pair: coder 1 input 2 <- coder 0 output 0
				b.Write(encodeUint64(2))
				b.Write(encodeUint64(0))
				// Duplicate packed stream index 0, 0
				b.Write(encodeUint64(0))
				b.Write(encodeUint64(0))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := makeFolderHeader(tc.build)
			if _, err := NewReader(bytes.NewReader(data), int64(len(data))); err == nil || errors.Is(err, ErrLimit) {
				t.Fatalf("got err = %v, want non-limit structural error", err)
			}
		})
	}
}
