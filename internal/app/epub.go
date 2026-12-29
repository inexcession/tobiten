package app

import (
	"context"
	"io"

	"github.com/inexcession/tobiten/internal/domain"
)

// EPUBMetadata holds bibliographic metadata extracted from an EPUB OPF document.
type EPUBMetadata struct {
	Titles       []string          `json:"titles"`
	Identifiers  map[string]string `json:"identifiers"`
	Languages    []string          `json:"languages"`
	Descriptions []string          `json:"descriptions"`
	Publishers   []string          `json:"publishers"`
	Subjects     []string          `json:"subjects"`
}

// EPUBManifestItem describes one declared manifest resource in an EPUB publication.
type EPUBManifestItem struct {
	ID         string   `json:"id"`
	Href       string   `json:"href"`
	Path       string   `json:"path"`
	MediaType  string   `json:"media_type"`
	Properties []string `json:"properties"`
	URL        string   `json:"url"`
}

// EPUBSpineItem describes one ordered reading unit in an EPUB spine.
type EPUBSpineItem struct {
	Index      int      `json:"index"`
	ID         string   `json:"id"`
	IDRef      string   `json:"idref"`
	Linear     bool     `json:"linear"`
	Href       string   `json:"href"`
	Path       string   `json:"path"`
	MediaType  string   `json:"media_type"`
	Properties []string `json:"properties"`
	URL        string   `json:"url"`
}

// EPUBPublication describes the validated package metadata, manifest, and spine
// of an authorized EPUB volume.
type EPUBPublication struct {
	AssetID                  string             `json:"asset_id"`
	VolumeID                 string             `json:"volume_id"`
	OPFPath                  string             `json:"opf_path"`
	Version                  string             `json:"version"`
	Language                 string             `json:"language"`
	Dir                      string             `json:"dir"`
	PageProgressionDirection string             `json:"page_progression_direction"`
	Metadata                 EPUBMetadata       `json:"metadata"`
	Manifest                 []EPUBManifestItem `json:"manifest"`
	Spine                    []EPUBSpineItem    `json:"spine"`
}

// EPUBReadOptions controls conditional revalidation for EPUB spine and resource streams.
type EPUBReadOptions struct {
	IfNoneMatch string
}

// EPUBResourceStream holds an opened, authorized EPUB spine or manifest resource stream.
// Callers must close Body when non-nil.
type EPUBResourceStream struct {
	AssetID     string
	Path        string
	MediaType   string
	SizeBytes   int64
	ETag        string
	NotModified bool
	Body        io.ReadCloser
}

// EPUBService defines authorized, read-only EPUB publication, spine, and resource
// streaming use-cases. Reads never mutate reading progress (ADR-0009, ADR-0018 S5).
type EPUBService interface {
	GetPublication(ctx context.Context, principal *domain.Principal, volumeID string) (*EPUBPublication, error)
	OpenSpineItem(ctx context.Context, principal *domain.Principal, volumeID string, index int, opts EPUBReadOptions) (*EPUBResourceStream, error)
	OpenResource(ctx context.Context, principal *domain.Principal, volumeID string, basePath, ref string, opts EPUBReadOptions) (*EPUBResourceStream, error)
}
