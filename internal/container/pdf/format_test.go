package pdf

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
)

func TestSniff(t *testing.T) {
	withinLimit := append(bytes.Repeat([]byte{0}, container.SniffLen-8), []byte("%PDF-1.7")...)
	pastLimit := append(bytes.Repeat([]byte{0}, container.SniffLen), []byte("%PDF-1.7")...)

	cases := []struct {
		name string
		data []byte
		want bool
	}{
		{name: "pdf 1.4 at offset 0", data: []byte("%PDF-1.4\n"), want: true},
		{name: "pdf 2.0 at offset 0", data: []byte("%PDF-2.0\n"), want: true},
		{name: "pdf 1.7 within 1024 bytes", data: withinLimit, want: true},
		{name: "false prefix before real header", data: []byte("%PDF-x.y %PDF-1.5"), want: true},
		{name: "pdf past 1024 bytes", data: pastLimit, want: false},
		{name: "invalid version", data: []byte("%PDF-3.0\n"), want: false},
		{name: "zip magic", data: []byte("PK\x03\x04"), want: false},
		{name: "empty", data: nil, want: false},
		{name: "short", data: []byte("%PDF-1."), want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			orig := bytes.Clone(tc.data)
			if got := Sniff(tc.data); got != tc.want {
				t.Fatalf("Sniff() = %v, want %v", got, tc.want)
			}
			if !bytes.Equal(tc.data, orig) {
				t.Fatalf("Sniff mutated header")
			}
		})
	}
}

func TestOptInFormatRegistry(t *testing.T) {
	svc, err := NewService(ServiceOptions{
		Pool: PoolOptions{
			WaitTimeout: 45 * time.Second,
			JobTimeout:  60 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = svc.Stop() }()

	reg := container.NewFormatRegistry()
	if err := reg.Register(cbz.Format()); err != nil {
		t.Fatalf("Register cbz: %v", err)
	}
	if err := reg.Register(Format(svc)); err != nil {
		t.Fatalf("Register pdf: %v", err)
	}

	data := loadFixture(t, "multipage.pdf")
	reader, err := reg.Open(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("reg.Open pdf: %v", err)
	}
	defer func() { _ = reader.Close() }()

	if reader.Format() != FormatName {
		t.Fatalf("Format = %q, want %q", reader.Format(), FormatName)
	}
	if len(reader.Pages()) != 3 {
		t.Fatalf("Pages len = %d, want 3", len(reader.Pages()))
	}
}
