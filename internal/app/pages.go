package app

import (
	"context"
	"io"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
)

// PageEntry describes one readable image page inside a volume's selected asset (ADR-0009, ADR-0018 S5).
type PageEntry struct {
	Number    int    `json:"number"`
	FileName  string `json:"file_name"`
	MediaType string `json:"media_type"`
	Width     *int   `json:"width"`
	Height    *int   `json:"height"`
	SizeBytes int64  `json:"size_bytes"`
}

// PageReadOptions controls optional format conversion, conditional revalidation, and HEAD optimization for page reads.
type PageReadOptions struct {
	Convert     string
	IfNoneMatch string
	HeadOnly    bool
}

// PageStream holds an opened, authorized page stream and metadata for delivery.
// Callers must close Body when non-nil.
type PageStream struct {
	AssetID     string
	PageNumber  int
	FileName    string
	MediaType   string
	Width       *int
	Height      *int
	SizeBytes   int64
	ETag        string
	Converted   bool
	NotModified bool
	Body        io.ReadCloser
}

// FileStream holds an opened, authorized container file stream and metadata for delivery.
// Callers must close Content when non-nil.
type FileStream struct {
	AssetID   string
	FileName  string
	MediaType string
	SizeBytes int64
	ModTime   time.Time
	ETag      string
	Content   io.ReadSeekCloser
}

// PageService defines authorized, read-only page listing, page streaming, and full-file streaming use-cases.
// Page and file reads never mutate reading progress (KOMGA-ADAPTER §6, §7).
type PageService interface {
	ListVolumePages(ctx context.Context, principal *domain.Principal, volumeID string) ([]PageEntry, error)
	OpenVolumePage(ctx context.Context, principal *domain.Principal, volumeID string, pageNumber int, opts PageReadOptions) (*PageStream, error)
	OpenVolumeFile(ctx context.Context, principal *domain.Principal, volumeID string) (*FileStream, error)
}
