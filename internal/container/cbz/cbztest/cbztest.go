// Package cbztest provides deterministic CBZ and ZIP64 test fixtures.
package cbztest

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"testing"
)

// Entry describes a single archive member written by Build.
type Entry struct {
	Name   string
	Data   []byte
	Method uint16 // zip.Store or zip.Deflate
}

// Store returns an Entry stored uncompressed (zip.Store).
func Store(name string, data []byte) Entry {
	return Entry{Name: name, Data: data, Method: zip.Store}
}

// Deflate returns an Entry compressed with deflate (zip.Deflate).
func Deflate(name string, data []byte) Entry {
	return Entry{Name: name, Data: data, Method: zip.Deflate}
}

// Build creates a deterministic ZIP/CBZ archive containing entries and an
// optional archive comment. Each entry is written with Name and Method only so
// output bytes remain deterministic across runs.
func Build(t testing.TB, comment string, entries ...Entry) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, e := range entries {
		w, err := zw.CreateHeader(&zip.FileHeader{
			Name:   e.Name,
			Method: e.Method,
		})
		if err != nil {
			t.Fatalf("cbztest.Build CreateHeader(%q): %v", e.Name, err)
		}
		if _, err := w.Write(e.Data); err != nil {
			t.Fatalf("cbztest.Build Write(%q): %v", e.Name, err)
		}
	}
	if comment != "" {
		if err := zw.SetComment(comment); err != nil {
			t.Fatalf("cbztest.Build SetComment: %v", err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("cbztest.Build Close: %v", err)
	}
	return buf.Bytes()
}

// ComicCBZ builds a CBZ archive containing a minimal ComicInfo.xml and a
// single 001.jpg page with pageBody.
func ComicCBZ(t testing.TB, series, title, number, pageBody string) []byte {
	t.Helper()
	comicInfo := fmt.Sprintf(
		`<?xml version="1.0" encoding="utf-8"?><ComicInfo><Series>%s</Series><Title>%s</Title><Number>%s</Number></ComicInfo>`,
		series, title, number,
	)
	return Build(t, "",
		Deflate("ComicInfo.xml", []byte(comicInfo)),
		Deflate("001.jpg", []byte(pageBody)),
	)
}

// ZIP64Fixture holds a minimal deterministic ZIP64 archive and key record offsets.
type ZIP64Fixture struct {
	Data          []byte
	EndOffset     int64
	LocatorOffset int64
}

// MinimalZIP64 builds a deterministic single-entry Store ZIP64 archive with
// explicit ZIP64 end-of-central-directory and locator records (no wall-clock fields).
func MinimalZIP64(t testing.TB, entryName string, payload []byte, comment string) ZIP64Fixture {
	t.Helper()
	if len(entryName) > math.MaxUint16 {
		t.Fatalf("cbztest.MinimalZIP64: entryName length %d exceeds uint16", len(entryName))
	}
	if len(payload) > math.MaxUint32 {
		t.Fatalf("cbztest.MinimalZIP64: payload length %d exceeds uint32", len(payload))
	}
	if len(comment) > math.MaxUint16 {
		t.Fatalf("cbztest.MinimalZIP64: comment length %d exceeds uint16", len(comment))
	}

	var buf bytes.Buffer

	// Local file header (30 bytes) + name + payload.
	lhOffset := uint64(buf.Len())
	var lh [30]byte
	binary.LittleEndian.PutUint32(lh[0:4], 0x04034b50)
	binary.LittleEndian.PutUint16(lh[4:6], 45) // version needed (ZIP64)
	binary.LittleEndian.PutUint32(lh[18:22], uint32(len(payload)))
	binary.LittleEndian.PutUint32(lh[22:26], uint32(len(payload)))
	binary.LittleEndian.PutUint16(lh[26:28], uint16(len(entryName)))
	buf.Write(lh[:])
	buf.WriteString(entryName)
	buf.Write(payload)

	// Central directory header (46 bytes) + name.
	cdOffset := uint64(buf.Len())
	var cd [46]byte
	binary.LittleEndian.PutUint32(cd[0:4], 0x02014b50)
	binary.LittleEndian.PutUint16(cd[4:6], 45)
	binary.LittleEndian.PutUint16(cd[6:8], 45)
	binary.LittleEndian.PutUint32(cd[20:24], uint32(len(payload)))
	binary.LittleEndian.PutUint32(cd[24:28], uint32(len(payload)))
	binary.LittleEndian.PutUint16(cd[28:30], uint16(len(entryName)))
	binary.LittleEndian.PutUint32(cd[42:46], uint32(lhOffset))
	buf.Write(cd[:])
	buf.WriteString(entryName)
	cdSize := uint64(buf.Len()) - cdOffset

	// ZIP64 end of central directory record (56 bytes).
	z64EndOffset := int64(buf.Len())
	var z64End [56]byte
	binary.LittleEndian.PutUint32(z64End[0:4], 0x06064b50)
	binary.LittleEndian.PutUint64(z64End[4:12], 44) // remaining bytes
	binary.LittleEndian.PutUint16(z64End[12:14], 45)
	binary.LittleEndian.PutUint16(z64End[14:16], 45)
	binary.LittleEndian.PutUint64(z64End[24:32], 1)
	binary.LittleEndian.PutUint64(z64End[32:40], 1)
	binary.LittleEndian.PutUint64(z64End[40:48], cdSize)
	binary.LittleEndian.PutUint64(z64End[48:56], cdOffset)
	buf.Write(z64End[:])

	// ZIP64 end of central directory locator (20 bytes).
	locOffset := int64(buf.Len())
	var z64Loc [20]byte
	binary.LittleEndian.PutUint32(z64Loc[0:4], 0x07064b50)
	binary.LittleEndian.PutUint64(z64Loc[8:16], uint64(z64EndOffset))
	binary.LittleEndian.PutUint32(z64Loc[16:20], 1)
	buf.Write(z64Loc[:])

	// Classic end of central directory record (22 bytes) with 0xffff / 0xffffffff sentinels.
	var eocd [22]byte
	binary.LittleEndian.PutUint32(eocd[0:4], 0x06054b50)
	binary.LittleEndian.PutUint16(eocd[8:10], 0xffff)
	binary.LittleEndian.PutUint16(eocd[10:12], 0xffff)
	binary.LittleEndian.PutUint32(eocd[12:16], 0xffffffff)
	binary.LittleEndian.PutUint32(eocd[16:20], 0xffffffff)
	binary.LittleEndian.PutUint16(eocd[20:22], uint16(len(comment)))
	buf.Write(eocd[:])
	buf.WriteString(comment)

	return ZIP64Fixture{
		Data:          buf.Bytes(),
		EndOffset:     z64EndOffset,
		LocatorOffset: locOffset,
	}
}

// FailOnZIP64EndReaderAt wraps an archive buffer and injects Err when ReadAt
// targets the 56-byte ZIP64 end-of-central-directory record at Z64EndOffset.
type FailOnZIP64EndReaderAt struct {
	Data         []byte
	Z64EndOffset int64
	Err          error
}

// ReadAt returns Err when reading the 56-byte ZIP64 end record, otherwise
// delegating to Data.
func (f *FailOnZIP64EndReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off == f.Z64EndOffset && len(p) == 56 {
		return 0, f.Err
	}
	return bytes.NewReader(f.Data).ReadAt(p, off)
}
