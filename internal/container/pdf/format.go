package pdf

import (
	"bytes"
	"context"
	"io"

	"github.com/inexcession/tobiten/internal/container"
)

const (
	// FormatName is the registered name of the PDF container backend.
	FormatName = "pdf"
	// FormatPriority orders PDF sniffing alongside other container formats.
	FormatPriority = 0
)

var pdfMagicPrefix = []byte("%PDF-")

// Sniff reports whether header contains a PDF signature ("%PDF-1." or "%PDF-2.")
// within the first container.SniffLen (1024) bytes, matching ISO 32000-1 §7.5.2.
// It never mutates or retains header.
func Sniff(header []byte) bool {
	if len(header) > container.SniffLen {
		header = header[:container.SniffLen]
	}
	search := header
	for {
		idx := bytes.Index(search, pdfMagicPrefix)
		if idx < 0 {
			return false
		}
		rest := search[idx+len(pdfMagicPrefix):]
		if len(rest) >= 3 && (rest[0] == '1' || rest[0] == '2') && rest[1] == '.' && rest[2] >= '0' && rest[2] <= '9' {
			return true
		}
		search = search[idx+1:]
	}
}

// Format returns an opt-in container.Format backed by svc using a finite bounded
// context for Format.Open. Production FormatRegistry registration stays in T3.3.
func Format(svc *Service) container.Format {
	return container.Format{
		Name:     FormatName,
		Priority: FormatPriority,
		Sniff:    Sniff,
		Open: func(ra io.ReaderAt, size int64) (container.ContainerReader, error) {
			if svc == nil {
				return nil, ErrNotRunning
			}
			ctx, cancel := context.WithTimeout(context.Background(), svc.pool.JobTimeout())
			defer cancel()
			return NewReader(ctx, svc, ra, size)
		},
	}
}
