package extractcache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type identityVector struct {
	Name       string `json:"name"`
	Format     string `json:"format"`
	PayloadHex string `json:"payload_hex"`
	DigestHex  string `json:"digest_hex"`
	KeyHex     string `json:"key_hex"`
}

func TestIdentityVectors(t *testing.T) {
	// Generate canonical test vectors deterministically and verify against committed fixtures.
	data, err := os.ReadFile(filepath.Join("identity_testdata", "vectors.json"))
	if err != nil {
		t.Fatalf("read vectors.json: %v", err)
	}
	var vectors []identityVector
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatalf("unmarshal vectors.json: %v", err)
	}
	if len(vectors) < 3 {
		t.Fatalf("expected at least 3 vectors, got %d", len(vectors))
	}
	seenKeys := make(map[Key]string)
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			payload := mustDecodeHex(t, v.PayloadHex)
			rev, err := ComputeRevision(t.Context(), v.Format, bytes.NewReader(payload), int64(len(payload)))
			if err != nil {
				t.Fatalf("ComputeRevision: %v", err)
			}
			if got := rev.Digest.String(); got != v.DigestHex {
				t.Fatalf("digest = %s, want %s", got, v.DigestHex)
			}
			key, err := rev.Key()
			if err != nil {
				t.Fatalf("rev.Key: %v", err)
			}
			if string(key) != v.KeyHex {
				t.Fatalf("key = %s, want %s", key, v.KeyHex)
			}
			if prev, dup := seenKeys[key]; dup {
				t.Fatalf("key collision between %s and %s", prev, v.Name)
			}
			seenKeys[key] = v.Name
			if _, err := ParseKey(string(key)); err != nil {
				t.Fatalf("ParseKey: %v", err)
			}
		})
	}
}

func TestComputeRevision_StreamingAndErrors(t *testing.T) {
	// Larger than one hashChunkSize (128 KiB) to verify multi-chunk streaming.
	large := make([]byte, hashChunkSize*2+137)
	for i := range large {
		large[i] = byte((i*31 + 7) & 0xff)
	}
	rev1, err := ComputeRevision(t.Context(), "CBR", bytes.NewReader(large), int64(len(large)))
	if err != nil {
		t.Fatalf("ComputeRevision large: %v", err)
	}
	if rev1.Format != "cbr" || rev1.Version != RevisionKeyVersion || rev1.Size != int64(len(large)) {
		t.Fatalf("unexpected revision metadata: %+v", rev1)
	}
	rev2, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(large), int64(len(large)))
	if err != nil {
		t.Fatalf("ComputeRevision repeat: %v", err)
	}
	if rev1 != rev2 {
		t.Fatalf("non-deterministic revision: %+v vs %+v", rev1, rev2)
	}

	// Same bytes with different format produce distinct keys.
	revCB7, err := ComputeRevision(t.Context(), "cb7", bytes.NewReader(large), int64(len(large)))
	if err != nil {
		t.Fatalf("ComputeRevision cb7: %v", err)
	}
	kCBR, _ := rev1.Key()
	kCB7, _ := revCB7.Key()
	if kCBR == kCB7 {
		t.Fatalf("different formats produced identical key %s", kCBR)
	}

	// Changing a single byte past the first chunk changes digest and key.
	mutated := append([]byte(nil), large...)
	mutated[len(mutated)-1] ^= 0x01
	revMut, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(mutated), int64(len(mutated)))
	if err != nil {
		t.Fatalf("ComputeRevision mutated: %v", err)
	}
	kMut, _ := revMut.Key()
	if kMut == kCBR {
		t.Fatal("mutated payload produced identical key")
	}

	// Cancelled context fails promptly.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ComputeRevision(ctx, "cbr", bytes.NewReader(large), int64(len(large))); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled err = %v, want context.Canceled", err)
	}

	// Validation errors.
	if _, err := ComputeRevision(t.Context(), "", bytes.NewReader(nil), 0); !errors.Is(err, ErrInvalidRevision) {
		t.Fatalf("empty format err = %v, want ErrInvalidRevision", err)
	}
	if _, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader(nil), -1); !errors.Is(err, ErrInvalidRevision) {
		t.Fatalf("negative size err = %v, want ErrInvalidRevision", err)
	}
	if _, err := ComputeRevision(t.Context(), "cbr", nil, 0); !errors.Is(err, ErrInvalidRevision) {
		t.Fatalf("nil reader err = %v, want ErrInvalidRevision", err)
	}
	if _, err := ParseKey("NOT-A-VALID-KEY"); !errors.Is(err, ErrInvalidRevision) {
		t.Fatalf("bad key err = %v, want ErrInvalidRevision", err)
	}
}

func TestValidateSourceFile_DetectsChanges(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive.cbr")
	orig := []byte("original-archive-bytes")
	if err := os.WriteFile(path, orig, 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	rev, err := ComputeRevision(t.Context(), "cbr", f, info.Size())
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	if err := ValidateSourceFile(t.Context(), f, rev, info); err != nil {
		t.Fatalf("ValidateSourceFile clean: %v", err)
	}

	// Replace file at path -> different inode fails os.SameFile check.
	replaced := filepath.Join(dir, "replaced.cbr")
	if err := os.WriteFile(replaced, orig, 0o600); err != nil {
		t.Fatalf("write replaced: %v", err)
	}
	f2, err := os.Open(replaced)
	if err != nil {
		t.Fatalf("open replaced: %v", err)
	}
	defer func() { _ = f2.Close() }()
	if err := ValidateSourceFile(t.Context(), f2, rev, info); !errors.Is(err, ErrStaleSource) {
		t.Fatalf("replaced inode err = %v, want ErrStaleSource", err)
	}

	// Modified mtime fails stat check.
	future := info.ModTime().Add(2 * time.Second)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	if err := ValidateSourceFile(t.Context(), f, rev, info); !errors.Is(err, ErrStaleSource) {
		t.Fatalf("modtime err = %v, want ErrStaleSource", err)
	}

	// Same-length content mutation fails digest check even without expected info.
	if err := os.WriteFile(path, []byte("modified-archive-bytes"), 0o600); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	if err := ValidateSourceFile(t.Context(), f, rev, nil); !errors.Is(err, ErrStaleSource) {
		t.Fatalf("digest mismatch err = %v, want ErrStaleSource", err)
	}
}

func mustDecodeHex(t *testing.T, s string) []byte {
	t.Helper()
	if len(s)%2 != 0 {
		t.Fatalf("odd hex string %q", s)
	}
	out := make([]byte, len(s)/2)
	for i := range len(out) {
		b1 := fromHex(t, s[2*i])
		b2 := fromHex(t, s[2*i+1])
		out[i] = b1<<4 | b2
	}
	return out
}

func fromHex(t *testing.T, c byte) byte {
	t.Helper()
	switch {
	case c >= '0' && c <= '9':
		return c - '0'
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10
	default:
		t.Fatalf("invalid hex char %q", c)
		return 0
	}
}
