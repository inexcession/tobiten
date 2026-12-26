package sevenzip_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"runtime"
	"sync"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
)

const (
	szIDEnd             = 0x00
	szIDHeader          = 0x01
	szIDMainStreamsInfo = 0x04
	szIDFilesInfo       = 0x05
	szIDPackInfo        = 0x06
	szIDUnpackInfo      = 0x07
	szIDSubStreamsInfo  = 0x08
	szIDSize            = 0x09
	szIDFolder          = 0x0b
	szIDCodersUnpackSz  = 0x0c
	szIDNumUnpackStream = 0x0d
	szIDName            = 0x11
	szIDEncodedHeader   = 0x17
	szIDDummy           = 0x19
)

func szEncodeUint64(v uint64) []byte {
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

func buildSyntheticCB7(packed, nextHeader []byte) []byte {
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

func buildSingleFolderHeader(coders []struct {
	id    []byte
	props []byte
}, packedLen, unpackLen uint64) []byte {
	var hdr bytes.Buffer
	hdr.WriteByte(szIDHeader)
	hdr.WriteByte(szIDMainStreamsInfo)
	hdr.WriteByte(szIDPackInfo)
	hdr.Write(szEncodeUint64(0))
	hdr.Write(szEncodeUint64(1))
	hdr.WriteByte(szIDSize)
	hdr.Write(szEncodeUint64(packedLen))
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDUnpackInfo)
	hdr.WriteByte(szIDFolder)
	hdr.Write(szEncodeUint64(1))
	hdr.WriteByte(0)
	hdr.Write(szEncodeUint64(uint64(len(coders))))
	for _, c := range coders {
		flags := byte(len(c.id))
		if len(c.props) > 0 {
			flags |= 0x20
		}
		hdr.WriteByte(flags)
		hdr.Write(c.id)
		if len(c.props) > 0 {
			hdr.Write(szEncodeUint64(uint64(len(c.props))))
			hdr.Write(c.props)
		}
	}
	for i := 1; i < len(coders); i++ {
		hdr.Write(szEncodeUint64(uint64(i)))
		hdr.Write(szEncodeUint64(uint64(i - 1)))
	}
	hdr.WriteByte(szIDCodersUnpackSz)
	for range coders {
		hdr.Write(szEncodeUint64(unpackLen))
	}
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDEnd)
	return hdr.Bytes()
}

func buildEncodedHeader(inner []byte, id, props []byte, declaredUnpack uint64) []byte {
	var hdr bytes.Buffer
	hdr.WriteByte(szIDEncodedHeader)
	hdr.WriteByte(szIDPackInfo)
	hdr.Write(szEncodeUint64(0))
	hdr.Write(szEncodeUint64(1))
	hdr.WriteByte(szIDSize)
	hdr.Write(szEncodeUint64(uint64(len(inner))))
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDUnpackInfo)
	hdr.WriteByte(szIDFolder)
	hdr.Write(szEncodeUint64(1))
	hdr.WriteByte(0)
	hdr.Write(szEncodeUint64(1))
	flags := byte(len(id))
	if len(props) > 0 {
		flags |= 0x20
	}
	hdr.WriteByte(flags)
	hdr.Write(id)
	if len(props) > 0 {
		hdr.Write(szEncodeUint64(uint64(len(props))))
		hdr.Write(props)
	}
	hdr.WriteByte(szIDCodersUnpackSz)
	hdr.Write(szEncodeUint64(declaredUnpack))
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDEnd)
	return hdr.Bytes()
}

func expectedSyntheticFiles() []struct {
	name string
	body string
} {
	out := make([]struct {
		name string
		body string
	}, 20)
	for i := range 20 {
		name := fmt.Sprintf("p%02d.txt", i+1)
		out[i] = struct {
			name string
			body string
		}{
			name: name,
			body: fmt.Sprintf("page-%02d-payload-data\n", i+1),
		}
	}
	return out
}

func TestEncodedHeaderLZMAAndLZMA2Controls(t *testing.T) {
	want := expectedSyntheticFiles()
	for _, tc := range []struct {
		file  string
		solid bool
	}{
		{"direct-lzma-encoded.cb7", false},
		{"solid-lzma-encoded.cb7", true},
		{"direct-lzma2-encoded.cb7", false},
		{"solid-lzma2-encoded.cb7", true},
	} {
		t.Run(tc.file, func(t *testing.T) {
			data := readFixture(t, tc.file)

			// Verify ListSolid order and metadata.
			listed, err := sevenzip.ListSolid(context.Background(), bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("ListSolid: %v", err)
			}
			if len(listed) != len(want) {
				t.Fatalf("listed %d entries, want %d", len(listed), len(want))
			}
			for i, w := range want {
				if listed[i].Index != i || listed[i].Name != w.name || listed[i].Size != int64(len(w.body)) {
					t.Errorf("listed[%d] = %+v, want %s (%d)", i, listed[i], w.name, len(w.body))
				}
			}

			// Verify VisitSolid bytes and ordinal order.
			var total int64
			for _, w := range want {
				total += int64(len(w.body))
			}
			got, err := collectAll(context.Background(), data, total)
			if err != nil {
				t.Fatalf("VisitSolid: %v", err)
			}
			if len(got) != len(want) {
				t.Fatalf("visited %d entries, want %d", len(got), len(want))
			}
			for i, w := range want {
				if got[i].entry.Index != i || got[i].entry.Name != w.name || string(got[i].body) != w.body {
					t.Errorf("visited[%d] = (%d,%q,%q), want (%d,%q,%q)", i, got[i].entry.Index, got[i].entry.Name, got[i].body, i, w.name, w.body)
				}
			}

			// Verify direct NewReader contract.
			r, err := sevenzip.NewReader(bytes.NewReader(data), int64(len(data)))
			if tc.solid {
				if !errors.Is(err, container.ErrExtractionRequired) {
					t.Fatalf("NewReader(%s) = %v, want ErrExtractionRequired", tc.file, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewReader(%s): %v", tc.file, err)
			}
			defer func() {
				if err := r.Close(); err != nil {
					t.Error(err)
				}
				if st := r.Stats(); st.LiveDecoders != 0 {
					t.Errorf("LiveDecoders after Close = %d, want 0", st.LiveDecoders)
				}
			}()
			st := r.Stats()
			if st.LiveDecoders != 0 {
				t.Fatalf("LiveDecoders right after NewReader = %d, want 0", st.LiveDecoders)
			}
			var wg sync.WaitGroup
			errs := make(chan error, len(want)*2)
			for repeat := range 2 {
				for i, w := range want {
					wg.Add(1)
					go func(rep, idx int, name, body string) {
						defer wg.Done()
						rc, err := r.Open(idx)
						if err != nil {
							errs <- fmt.Errorf("rep %d open %d: %w", rep, idx, err)
							return
						}
						b, rerr := io.ReadAll(rc)
						cerr := rc.Close()
						if rerr != nil || cerr != nil {
							errs <- fmt.Errorf("rep %d read %s: read=%v close=%v", rep, name, rerr, cerr)
							return
						}
						if string(b) != body {
							errs <- fmt.Errorf("rep %d %s = %q, want %q", rep, name, b, body)
						}
					}(repeat, i, w.name, w.body)
				}
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error(err)
			}
			after := r.Stats()
			t.Logf("%s: metaBytes=%d peakLiveDecoders=%d maxFolderDecoderBytes=%d liveAfter=%d",
				tc.file, after.MetadataBytes, after.PeakLiveDecoders, after.MaxFolderDecoderBytes, after.LiveDecoders)
			if after.LiveDecoders != 0 {
				t.Fatalf("LiveDecoders after concurrent reads = %d, want 0", after.LiveDecoders)
			}
		})
	}
}

func TestHeaderSizeAndCountLimitsAndHealthyFollowUp(t *testing.T) {
	// 1. Raw next header exact limit and one over (using solid-deflate.cb7).
	deflateData := readFixture(t, "solid-deflate.cb7")
	nextHdrSize := int64(binary.LittleEndian.Uint64(deflateData[20:28]))

	lim := sevenzip.DefaultLimits()
	lim.MaxNextHeaderBytes = nextHdrSize - 1
	if _, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(deflateData), int64(len(deflateData)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("nextHeader %d err = %v, want ErrExtractionLimit", lim.MaxNextHeaderBytes, err)
	}
	lim.MaxNextHeaderBytes = nextHdrSize
	if entries, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(deflateData), int64(len(deflateData)), lim); err != nil || len(entries) != 2 {
		t.Fatalf("nextHeader exact %d = (%d, %v), want (2, nil)", lim.MaxNextHeaderBytes, len(entries), err)
	}

	// 2. Decoded header limit on an encoded Copy header (exact vs one over).
	inner := buildSingleFolderHeader([]struct {
		id    []byte
		props []byte
	}{{id: []byte{0x00}}}, 4, 4)
	encHdr := buildEncodedHeader(inner, []byte{0x00}, nil, uint64(len(inner)))
	// Shift packInfo position of encoded header to offset 4 (after "abcd").
	encHdrAt4 := bytes.Clone(encHdr)
	encHdrAt4[2] = 4 // packInfo position byte (fits in 1-byte varint)
	encCB7 := buildSyntheticCB7(append([]byte("abcd"), inner...), encHdrAt4)

	lim = sevenzip.DefaultLimits()
	lim.MaxDecodedHeaderBytes = int64(len(inner)) - 1
	if _, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(encCB7), int64(len(encCB7)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("decodedHeader -1 err = %v, want ErrExtractionLimit", err)
	}
	lim.MaxDecodedHeaderBytes = int64(len(inner))
	if r, err := sevenzip.NewReaderWithLimits(bytes.NewReader(encCB7), int64(len(encCB7)), lim); err != nil {
		t.Fatalf("decodedHeader exact err = %v, want nil", err)
	} else {
		_ = r.Close()
	}

	// 3. Encoded header whose decoder memory exceeds MaxFolderDecoderBytes is rejected BEFORE reading packed data.
	lzmaProps := []byte{0x5d, 0x00, 0x00, 0x10, 0x00} // 1 MiB dict
	hugeEncHdr := buildEncodedHeader([]byte{1, 2, 3, 4}, []byte{0x03, 0x01, 0x01}, lzmaProps, 4)
	hugeEncCB7 := buildSyntheticCB7([]byte{1, 2, 3, 4}, hugeEncHdr)
	src := &recordingReaderAt{Reader: bytes.NewReader(hugeEncCB7)}
	lim = sevenzip.DefaultLimits()
	lim.MaxFolderDecoderBytes = (1 << 20) - 1
	if _, err := sevenzip.NewReaderWithLimits(src, int64(len(hugeEncCB7)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("encoded header decoder budget err = %v, want ErrExtractionLimit", err)
	}
	if got := src.readsStartingAt(32, 36); got != 0 {
		t.Fatalf("encoded header read packed stream %d times on preflight rejection", got)
	}

	// 4. Count limits (files, folders, packed streams, substreams, coders, properties).
	directLZMA := readFixture(t, "direct-lzma-encoded.cb7")
	lim = sevenzip.DefaultLimits()
	lim.MaxFiles = 19
	if _, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(directLZMA), int64(len(directLZMA)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("MaxFiles=19 err = %v, want ErrExtractionLimit", err)
	}
	lim.MaxFiles = 20
	if entries, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(directLZMA), int64(len(directLZMA)), lim); err != nil || len(entries) != 20 {
		t.Fatalf("MaxFiles=20 = (%d, %v), want (20, nil)", len(entries), err)
	}

	lim = sevenzip.DefaultLimits()
	lim.MaxFolders = 19
	if _, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(directLZMA), int64(len(directLZMA)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("MaxFolders=19 err = %v, want ErrExtractionLimit", err)
	}

	lim = sevenzip.DefaultLimits()
	lim.MaxPackedStreams = 19
	if _, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(directLZMA), int64(len(directLZMA)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("MaxPackedStreams=19 err = %v, want ErrExtractionLimit", err)
	}

	solidLZMA := readFixture(t, "solid-lzma-encoded.cb7")
	lim = sevenzip.DefaultLimits()
	lim.MaxSubStreams = 19
	if _, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(solidLZMA), int64(len(solidLZMA)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("MaxSubStreams=19 err = %v, want ErrExtractionLimit", err)
	}
	lim.MaxSubStreams = 20
	if entries, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(solidLZMA), int64(len(solidLZMA)), lim); err != nil || len(entries) != 20 {
		t.Fatalf("MaxSubStreams=20 = (%d, %v), want (20, nil)", len(entries), err)
	}

	lim = sevenzip.DefaultLimits()
	lim.MaxCoderPropertiesBytes = 4
	if _, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(directLZMA), int64(len(directLZMA)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("MaxCoderPropertiesBytes=4 err = %v, want ErrExtractionLimit", err)
	}
	lim.MaxCoderPropertiesBytes = 5
	if _, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(directLZMA), int64(len(directLZMA)), lim); err != nil {
		t.Fatalf("MaxCoderPropertiesBytes=5 err = %v, want nil", err)
	}

	// 5. Aggregate metadata budget across encoded + inner header stages.
	lim = sevenzip.DefaultLimits()
	lim.MaxMetadataBytes = 128
	if _, err := sevenzip.ListSolidWithLimits(context.Background(), bytes.NewReader(directLZMA), int64(len(directLZMA)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("MaxMetadataBytes=128 err = %v, want ErrExtractionLimit", err)
	}

	// 6. Healthy read immediately after rejections.
	got, err := collectAll(context.Background(), solidLZMA, 4096)
	if err != nil || len(got) != 20 {
		t.Fatalf("healthy follow-up VisitSolid = (%d, %v), want (20, nil)", len(got), err)
	}
}

func TestStackedDecoderBudgetsAndErrorDistinction(t *testing.T) {
	lzma8k := []byte{0x5d, 0x00, 0x20, 0x00, 0x00}
	ppmd1m := []byte{6, 0x00, 0x00, 0x10, 0x00}

	cases := []struct {
		name   string
		coders []struct {
			id    []byte
			props []byte
		}
		limit uint64
		want  error
	}{
		{
			name: "stacked-lzma-rejected-before-decode",
			coders: []struct {
				id    []byte
				props []byte
			}{
				{id: []byte{0x03, 0x01, 0x01}, props: lzma8k},
				{id: []byte{0x03, 0x01, 0x01}, props: lzma8k},
			},
			limit: 16383,
			want:  container.ErrExtractionLimit,
		},
		{
			name: "lzma2-max-prop-40-rejected-as-limit",
			coders: []struct {
				id    []byte
				props []byte
			}{{id: []byte{0x21}, props: []byte{40}}},
			limit: 256 << 20,
			want:  container.ErrExtractionLimit,
		},
		{
			name: "lzma2-invalid-prop-41-rejected-as-corrupt",
			coders: []struct {
				id    []byte
				props []byte
			}{{id: []byte{0x21}, props: []byte{41}}},
			limit: 256 << 20,
			want:  container.ErrCorrupt,
		},
		{
			name: "ppmd-excess-memory-rejected-as-limit",
			coders: []struct {
				id    []byte
				props []byte
			}{{id: []byte{0x03, 0x04, 0x01}, props: ppmd1m}},
			limit: (1 << 20) - 1,
			want:  container.ErrExtractionLimit,
		},
		{
			name: "ppmd-invalid-order-rejected-as-corrupt",
			coders: []struct {
				id    []byte
				props []byte
			}{{id: []byte{0x03, 0x04, 0x01}, props: []byte{1, 0x00, 0x08, 0x00, 0x00}}},
			limit: 256 << 20,
			want:  container.ErrCorrupt,
		},
		{
			name: "unknown-codec-stays-unsupported",
			coders: []struct {
				id    []byte
				props []byte
			}{{id: []byte{0x99, 0x99}}},
			limit: 256 << 20,
			want:  container.ErrUnsupported,
		},
		{
			name: "lzma-plus-zstd-exhausts-zstd-window",
			coders: []struct {
				id    []byte
				props []byte
			}{
				{id: []byte{0x03, 0x01, 0x01}, props: lzma8k},
				{id: []byte{0x04, 0xf7, 0x11, 0x01}},
			},
			limit: 8192 + 512,
			want:  container.ErrExtractionLimit,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hdr := buildSingleFolderHeader(tc.coders, 4, 4)
			var filesHdr bytes.Buffer
			filesHdr.Write(hdr[:len(hdr)-1])
			filesHdr.WriteByte(szIDFilesInfo)
			filesHdr.Write(szEncodeUint64(1))
			filesHdr.WriteByte(szIDName)
			name := []byte{'a', 0, 0, 0}
			filesHdr.Write(szEncodeUint64(uint64(1 + len(name))))
			filesHdr.WriteByte(0)
			filesHdr.Write(name)
			filesHdr.WriteByte(szIDEnd)
			filesHdr.WriteByte(szIDEnd)
			data := buildSyntheticCB7([]byte{1, 2, 3, 4}, filesHdr.Bytes())
			src := &recordingReaderAt{Reader: bytes.NewReader(data)}
			lim := sevenzip.DefaultLimits()
			lim.MaxFolderDecoderBytes = tc.limit
			err := sevenzip.VisitSolidWithLimits(context.Background(), src, int64(len(data)), 16, lim, func(_ container.Entry, rd io.Reader) error {
				_, rerr := io.ReadAll(rd)
				return rerr
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if got := src.readsStartingAt(32, 36); got != 0 {
				t.Fatalf("read packed stream %d times on preflight rejection", got)
			}
		})
	}
}

func TestZstdWindowBoundaryAndResourceSizing(t *testing.T) {
	// solid-zstd.cb7 declares a 2 MiB window descriptor (0x58).
	data := readFixture(t, "solid-zstd.cb7")

	lim := sevenzip.DefaultLimits()
	lim.MaxFolderDecoderBytes = (2 << 20) - 1
	err := sevenzip.VisitSolidWithLimits(context.Background(), bytes.NewReader(data), int64(len(data)), 1<<20, lim, func(_ container.Entry, r io.Reader) error {
		_, rerr := io.ReadAll(r)
		return rerr
	})
	if !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("zstd 2MiB-1 err = %v, want ErrExtractionLimit", err)
	}

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	lim.MaxFolderDecoderBytes = 2 << 20
	got, err := collectAll(context.Background(), data, 1<<20)
	if err != nil {
		t.Fatalf("zstd default visit failed: %v", err)
	}
	if len(got) != 8 {
		t.Fatalf("got %d entries, want 8", len(got))
	}
	err = sevenzip.VisitSolidWithLimits(context.Background(), bytes.NewReader(data), int64(len(data)), 1<<20, lim, func(_ container.Entry, r io.Reader) error {
		_, rerr := io.ReadAll(r)
		return rerr
	})
	if err != nil {
		t.Fatalf("zstd exact 2MiB failed: %v", err)
	}

	runtime.GC()
	runtime.ReadMemStats(&after)
	t.Logf("solid-zstd.cb7: HeapAlloc before=%d after=%d TotalAllocDelta=%d",
		before.HeapAlloc, after.HeapAlloc, after.TotalAlloc-before.TotalAlloc)
}

func TestOverflowAndDuplicatePropertyRejections(t *testing.T) {
	// Physical offset overflow in start header.
	var startOverflow [32]byte
	copy(startOverflow[0:6], []byte{'7', 'z', 0xbc, 0xaf, 0x27, 0x1c})
	startOverflow[6], startOverflow[7] = 0x00, 0x04
	binary.LittleEndian.PutUint64(startOverflow[12:20], math.MaxInt64+1)
	binary.LittleEndian.PutUint64(startOverflow[20:28], 1)
	binary.LittleEndian.PutUint32(startOverflow[8:12], crc32.ChecksumIEEE(startOverflow[12:32]))
	if _, err := sevenzip.NewReader(bytes.NewReader(startOverflow[:]), int64(len(startOverflow))); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("start offset overflow = %v, want ErrExtractionLimit", err)
	}

	// Duplicate idName property in idFilesInfo -> ErrCorrupt.
	var hdr bytes.Buffer
	hdr.WriteByte(szIDHeader)
	hdr.WriteByte(szIDFilesInfo)
	hdr.Write(szEncodeUint64(1))
	for range 2 {
		hdr.WriteByte(szIDName)
		hdr.Write(szEncodeUint64(5))
		hdr.Write([]byte{0, 'a', 0, 0, 0})
	}
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDEnd)
	dupProp := buildSyntheticCB7(nil, hdr.Bytes())
	if _, err := sevenzip.NewReader(bytes.NewReader(dupProp), int64(len(dupProp))); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("duplicate idName = %v, want ErrCorrupt", err)
	}

	// Odd/zero length idName -> ErrCorrupt.
	var oddHdr bytes.Buffer
	oddHdr.WriteByte(szIDHeader)
	oddHdr.WriteByte(szIDFilesInfo)
	oddHdr.Write(szEncodeUint64(1))
	oddHdr.WriteByte(szIDName)
	oddHdr.Write(szEncodeUint64(0))
	oddHdr.WriteByte(szIDEnd)
	oddHdr.WriteByte(szIDEnd)
	zeroName := buildSyntheticCB7(nil, oddHdr.Bytes())
	if _, err := sevenzip.NewReader(bytes.NewReader(zeroName), int64(len(zeroName))); !errors.Is(err, container.ErrCorrupt) {
		t.Fatalf("zero idName length = %v, want ErrCorrupt", err)
	}

	// Repeated idDummy properties hit MaxMetadataBytes cleanly.
	var dummyHdr bytes.Buffer
	dummyHdr.WriteByte(szIDHeader)
	dummyHdr.WriteByte(szIDFilesInfo)
	dummyHdr.Write(szEncodeUint64(1))
	for range 10 {
		dummyHdr.WriteByte(szIDDummy)
		dummyHdr.Write(szEncodeUint64(0))
	}
	dummyHdr.WriteByte(szIDEnd)
	dummyHdr.WriteByte(szIDEnd)
	dummyCB7 := buildSyntheticCB7(nil, dummyHdr.Bytes())
	lim := sevenzip.DefaultLimits()
	lim.MaxMetadataBytes = 256
	if _, err := sevenzip.NewReaderWithLimits(bytes.NewReader(dummyCB7), int64(len(dummyCB7)), lim); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("repeated dummy properties = %v, want ErrExtractionLimit", err)
	}
}

func TestCleanupOnPartialReadEarlyStopAndCancellation(t *testing.T) {
	solidLZMA := readFixture(t, "solid-lzma-encoded.cb7")
	solidLZMA2 := readFixture(t, "solid-lzma2-encoded.cb7")
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"solid-lzma-encoded.cb7", solidLZMA},
		{"solid-lzma2-encoded.cb7", solidLZMA2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stopErr := errors.New("early stop")
			var seen int
			err := sevenzip.VisitSolid(context.Background(), bytes.NewReader(tc.data), int64(len(tc.data)), 4096, func(e container.Entry, r io.Reader) error {
				seen++
				var b [1]byte
				_, _ = r.Read(b[:])
				if e.Index == 2 {
					return stopErr
				}
				return nil
			})
			if !errors.Is(err, stopErr) || seen != 3 {
				t.Fatalf("early stop = (%v, seen=%d), want (%v, 3)", err, seen, stopErr)
			}

			ctx, cancel := context.WithCancel(context.Background())
			err = sevenzip.VisitSolid(ctx, bytes.NewReader(tc.data), int64(len(tc.data)), 4096, func(e container.Entry, r io.Reader) error {
				if e.Index == 1 {
					cancel()
				}
				_, rerr := io.ReadAll(r)
				return rerr
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel = %v, want context.Canceled", err)
			}
		})
	}
}

func TestSubStreamCountOverflowRejected(t *testing.T) {
	var hdr bytes.Buffer
	hdr.WriteByte(szIDHeader)
	hdr.WriteByte(szIDMainStreamsInfo)
	hdr.WriteByte(szIDPackInfo)
	hdr.Write(szEncodeUint64(0))
	hdr.Write(szEncodeUint64(1))
	hdr.WriteByte(szIDSize)
	hdr.Write(szEncodeUint64(4))
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDUnpackInfo)
	hdr.WriteByte(szIDFolder)
	hdr.Write(szEncodeUint64(1))
	hdr.WriteByte(0)
	hdr.Write(szEncodeUint64(1))
	hdr.WriteByte(1)
	hdr.WriteByte(0x00)
	hdr.WriteByte(szIDCodersUnpackSz)
	hdr.Write(szEncodeUint64(4))
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDSubStreamsInfo)
	hdr.WriteByte(szIDNumUnpackStream)
	hdr.Write(szEncodeUint64(math.MaxUint64))
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDEnd)
	hdr.WriteByte(szIDEnd)
	data := buildSyntheticCB7([]byte{1, 2, 3, 4}, hdr.Bytes())
	if _, err := sevenzip.ListSolid(context.Background(), bytes.NewReader(data), int64(len(data))); !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("substream overflow err = %v, want ErrExtractionLimit", err)
	}
}
