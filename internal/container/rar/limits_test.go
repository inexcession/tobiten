package rar

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/nwaples/rardecode/v2"
)

func patchRAR4PPMHeader(t *testing.T, data []byte, mb int) []byte {
	t.Helper()
	b := bytes.Clone(data)
	for pos := 7; pos+7 <= len(b); {
		hdr := b[pos:]
		hs := int(binary.LittleEndian.Uint16(hdr[5:7]))
		if hs < 7 || pos+hs > len(b) {
			t.Fatal("invalid RAR4 header size")
		}
		if hdr[2] == 0x74 {
			if len(hdr) < hs+2 {
				t.Fatal("RAR4 file header has no payload bytes")
			}
			// RAR4 PPMd reset block: 0xa1 (PPM flag + model reset + order=2), followed by (maxMB-1).
			hdr[hs] = 0xa1
			hdr[hs+1] = byte(mb - 1)
			return b
		}
		pos += hs
	}
	t.Fatal("no RAR4 file header found")
	return nil
}

func rar4HeaderCRC16(buf []byte, crcOff, start, end int) {
	var crc uint32 = 0xffffffff
	for _, b := range buf[start:end] {
		crc ^= uint32(b)
		for range 8 {
			if crc&1 != 0 {
				crc = (crc >> 1) ^ 0xedb88320
			} else {
				crc >>= 1
			}
		}
	}
	crc = ^crc
	buf[crcOff] = byte(crc)
	buf[crcOff+1] = byte(crc >> 8)
}

func TestClassify_ResourceLimitSentinelsAndPreservedMappings(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		wantOuter error
		wantCause error
	}{
		{
			name:      "ppm_model_too_large",
			err:       fmt.Errorf("%w: 129 MiB > 128 MiB", rardecode.ErrPPMModelTooLarge),
			wantOuter: container.ErrExtractionLimit,
			wantCause: rardecode.ErrPPMModelTooLarge,
		},
		{
			name:      "filter_block_too_large",
			err:       rardecode.ErrFilterBlockTooLarge,
			wantOuter: container.ErrExtractionLimit,
			wantCause: rardecode.ErrFilterBlockTooLarge,
		},
		{
			name:      "dictionary_too_large_unchanged",
			err:       rardecode.ErrDictionaryTooLarge,
			wantOuter: container.ErrUnsupported,
		},
		{
			name:      "encrypted_unchanged",
			err:       rardecode.ErrArchivedFileEncrypted,
			wantOuter: container.ErrEncrypted,
		},
		{
			name:      "solid_open_unchanged",
			err:       rardecode.ErrSolidOpen,
			wantOuter: container.ErrExtractionRequired,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := classify(tc.err)
			if !errors.Is(got, tc.wantOuter) {
				t.Fatalf("classify(%v) = %v, want errors.Is(_, %v)", tc.err, got, tc.wantOuter)
			}
			if tc.wantCause != nil && !errors.Is(got, tc.wantCause) {
				t.Fatalf("classify(%v) = %v, want errors.Is(_, %v)", tc.err, got, tc.wantCause)
			}
		})
	}
}

func TestRAR4PPMModelLimit_DirectAndSolidReleasePermits(t *testing.T) {
	root := filepath.Join("..", "..", "library", "testdata", "archive-pages")
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity:    3,
		MaxWaiters:  32,
		WaitTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewDecoderLimiter: %v", err)
	}
	for _, name := range []string{"rar4-direct-images.cbr", "rar4-solid-images.cbr"} {
		data, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		for _, mb := range []int{129, 256} {
			t.Run(fmt.Sprintf("%s/%dMiB", name, mb), func(t *testing.T) {
				raw := patchRAR4PPMHeader(t, data, mb)
				if name == "rar4-direct-images.cbr" {
					rc, err := lim.OpenMember(context.Background(), Format(), bytes.NewReader(raw), int64(len(raw)), 0)
					if err != nil {
						t.Fatalf("OpenMember: %v", err)
					}
					_, readErr := io.Copy(io.Discard, rc)
					if cerr := rc.Close(); cerr != nil {
						t.Fatalf("Close: %v", cerr)
					}
					if !errors.Is(readErr, container.ErrExtractionLimit) || !errors.Is(readErr, rardecode.ErrPPMModelTooLarge) {
						t.Fatalf("direct %d MiB err=%v, want ErrExtractionLimit wrapping ErrPPMModelTooLarge", mb, readErr)
					}
				} else {
					err := lim.VisitSolid(context.Background(), Format(), bytes.NewReader(raw), int64(len(raw)), 4096, func(_ container.Entry, mr io.Reader) error {
						_, rerr := io.Copy(io.Discard, mr)
						return rerr
					})
					if !errors.Is(err, container.ErrExtractionLimit) || !errors.Is(err, rardecode.ErrPPMModelTooLarge) {
						t.Fatalf("solid %d MiB err=%v, want ErrExtractionLimit wrapping ErrPPMModelTooLarge", mb, err)
					}
				}
				if s := lim.Stats(); s.Active != 0 || s.Retained != 0 || s.Waiting != 0 {
					t.Fatalf("limiter not idle after over-limit rejection: %+v", s)
				}
			})
		}
	}
}

func TestRAR4PPMdValidControl_MatchesOracle(t *testing.T) {
	p := filepath.Join("testdata", "ppmd-valid-control.rar")
	f, err := os.Open(p)
	if err != nil {
		t.Fatalf("open %s: %v", p, err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	r, err := NewReader(f, fi.Size())
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer func() { _ = r.Close() }()
	rc, err := r.Open(0)
	if err != nil {
		t.Fatalf("Open(0): %v", err)
	}
	h := sha256.New()
	n, err := io.Copy(h, rc)
	if cerr := rc.Close(); cerr != nil {
		t.Fatalf("Close: %v", cerr)
	}
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}
	got := hex.EncodeToString(h.Sum(nil))
	const wantSHA = "ee16390e87152d7dec632ae2b37566da6135966e46b5166e6f40a1c827fa61ad"
	if n != 20111 || got != wantSHA {
		t.Fatalf("PPMd control decoded %d bytes sha256=%s, want 20111 %s", n, got, wantSHA)
	}
}

func TestRAR4CC0Fixtures_ByteExactAndSolidDependency(t *testing.T) {
	const (
		wantJPG = "e514232511df1a4f4221a75c27523518c3c62a2fe6470fa56e430364428eecd1"
		wantPNG = "fdda20984cc1591419ec4583e24e72e4dba39d0b96608253f853a2dfb238ad1a"
	)
	want := map[string]struct {
		size int
		sha  string
	}{
		"testfile.jpg": {size: 220, sha: wantJPG},
		"testfile.png": {size: 87, sha: wantPNG},
	}
	shaOf := func(b []byte) string {
		s := sha256.Sum256(b)
		return hex.EncodeToString(s[:])
	}

	root := filepath.Join("..", "..", "library", "testdata", "archive-pages")
	directData, err := os.ReadFile(filepath.Join(root, "rar4-direct-images.cbr"))
	if err != nil {
		t.Fatalf("read direct: %v", err)
	}
	dr, err := NewReader(bytes.NewReader(directData), int64(len(directData)))
	if err != nil {
		t.Fatalf("NewReader(direct): %v", err)
	}
	defer func() { _ = dr.Close() }()
	for _, e := range dr.Entries() {
		rc, err := dr.Open(e.Index)
		if err != nil {
			t.Fatalf("direct Open(%s): %v", e.Name, err)
		}
		got, rerr := io.ReadAll(rc)
		cerr := rc.Close()
		if rerr != nil || cerr != nil {
			t.Fatalf("direct Read/Close(%s): rerr=%v cerr=%v", e.Name, rerr, cerr)
		}
		w := want[e.Name]
		if len(got) != w.size || shaOf(got) != w.sha {
			t.Fatalf("direct %s: got %d bytes %s, want %d %s", e.Name, len(got), shaOf(got), w.size, w.sha)
		}
	}

	solidData, err := os.ReadFile(filepath.Join(root, "rar4-solid-images.cbr"))
	if err != nil {
		t.Fatalf("read solid: %v", err)
	}
	if _, err := NewReader(bytes.NewReader(solidData), int64(len(solidData))); !errors.Is(err, container.ErrExtractionRequired) {
		t.Fatalf("NewReader(solid) = %v, want ErrExtractionRequired", err)
	}
	seen := 0
	if err := VisitSolid(context.Background(), bytes.NewReader(solidData), int64(len(solidData)), 4096, func(e container.Entry, mr io.Reader) error {
		got, rerr := io.ReadAll(mr)
		if rerr != nil {
			return rerr
		}
		w := want[e.Name]
		if len(got) != w.size || shaOf(got) != w.sha {
			t.Fatalf("solid %s: got %d bytes %s, want %d %s", e.Name, len(got), shaOf(got), w.size, w.sha)
		}
		seen++
		return nil
	}); err != nil {
		t.Fatalf("VisitSolid(solid): %v", err)
	}
	if seen != 2 {
		t.Fatalf("VisitSolid saw %d entries, want 2", seen)
	}

	// Prove solid dependency: clearing MHD_SOLID and LHD_SOLID with refreshed
	// header CRC16 makes standalone decode of member 1 (testfile.jpg) fail.
	tampered := bytes.Clone(solidData)
	tampered[0x0a] &^= 0x08
	tampered[0x97] &^= 0x10
	rar4HeaderCRC16(tampered, 0x07, 0x09, 0x07+0x0d)
	rar4HeaderCRC16(tampered, 0x94, 0x96, 0x94+0x2c)
	tr, err := NewReader(bytes.NewReader(tampered), int64(len(tampered)))
	if err != nil {
		return
	}
	defer func() { _ = tr.Close() }()
	rc, err := tr.Open(1)
	if err != nil {
		return
	}
	_, rerr := io.ReadAll(rc)
	cerr := rc.Close()
	if rerr == nil && cerr == nil {
		t.Fatal("expected standalone decode of tampered solid member 1 to fail")
	}
}
