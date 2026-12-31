package rardecode

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
)

// buildRAR4Block encodes a minimal RAR 1.5/4.x block header with a valid CRC16
// over the header bytes following the CRC field. RAR 7.12 dropped RAR4 archive
// creation, so RAR4 block headers are constructed synthetically here (matching
// internal/container/rar/testdata/README.md provenance notes).
func buildRAR4Block(htype byte, flags uint16, extra []byte) []byte {
	size := 7 + len(extra)
	buf := make([]byte, size)
	buf[2] = htype
	binary.LittleEndian.PutUint16(buf[3:5], flags)
	binary.LittleEndian.PutUint16(buf[5:7], uint16(size))
	copy(buf[7:], extra)
	crc := uint16(crc32.ChecksumIEEE(buf[2:]))
	binary.LittleEndian.PutUint16(buf[0:2], crc)
	return buf
}

func TestRAR4OldServiceHeaderBounds(t *testing.T) {
	t.Run("checkCRC rejects truncated old-service header", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			data    []byte
			wantErr error
		}{
			{name: "empty", data: nil, wantErr: ErrCorruptBlockHeader},
			{name: "one_byte", data: []byte{0x01}, wantErr: ErrCorruptBlockHeader},
			{name: "unix_owner_subtype", data: []byte{0x01, 0x01}, wantErr: nil},
			{name: "other_subtype_bad_crc", data: []byte{0x02, 0x00}, wantErr: ErrBadHeaderCRC},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := &blockHeader15{
					htype: blockOldService,
					crc:   0xffff,
					hash:  crc32.NewIEEE(),
					data:  tc.data,
				}
				err := h.checkCRC()
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("checkCRC() = %v, want %v", err, tc.wantErr)
				}
			})
		}
	})

	t.Run("NewReader returns ErrCorruptBlockHeader for short old-service block", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			extra []byte
		}{
			{name: "zero_extra_bytes", extra: nil},
			{name: "one_extra_byte", extra: []byte{0x01}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var archive bytes.Buffer
				archive.WriteString(sigPrefix)
				archive.WriteByte(0x00) // RAR 1.5/4.x signature version byte
				archive.Write(buildRAR4Block(blockArc, 0, nil))
				archive.Write(buildRAR4Block(blockOldService, 0, tc.extra))

				r, err := NewReader(bytes.NewReader(archive.Bytes()))
				if err != nil {
					if !errors.Is(err, ErrCorruptBlockHeader) {
						t.Fatalf("NewReader() err = %v, want ErrCorruptBlockHeader", err)
					}
					return
				}
				_, err = r.Next()
				if !errors.Is(err, ErrCorruptBlockHeader) {
					t.Fatalf("Next() err = %v, want ErrCorruptBlockHeader", err)
				}
			})
		}
	})

	t.Run("NewReader accepts valid unix-owner old-service block", func(t *testing.T) {
		var archive bytes.Buffer
		archive.WriteString(sigPrefix)
		archive.WriteByte(0x00)
		archive.Write(buildRAR4Block(blockArc, 0, nil))
		oldSvc := buildRAR4Block(blockOldService, 0, []byte{0x01, 0x01})
		oldSvc[0] ^= 0xff // intentionally wrong CRC; unix-owner skips CRC check
		archive.Write(oldSvc)
		archive.Write(buildRAR4Block(blockEnd, 0, nil))

		r, err := NewReader(bytes.NewReader(archive.Bytes()))
		if err != nil {
			t.Fatalf("NewReader() unexpected err = %v", err)
		}
		if _, err := r.Next(); err == nil {
			t.Fatal("expected EOF after end block")
		}
	})
}
