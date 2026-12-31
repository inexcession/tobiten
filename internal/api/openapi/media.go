package openapi

import (
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/api/transfer"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

// VolumePageItem describes one 1-based readable image page in a volume's native manifest.
type VolumePageItem struct {
	Number    int    `json:"number"`
	FileName  string `json:"file_name"`
	MediaType string `json:"media_type"`
	Width     *int   `json:"width"`
	Height    *int   `json:"height"`
	SizeBytes int64  `json:"size_bytes"`
	URL       string `json:"url"`
}

// VolumePageManifest describes the ordered page manifest for a volume's selected asset.
type VolumePageManifest struct {
	VolumeID string           `json:"volume_id"`
	Pages    []VolumePageItem `json:"pages"`
}

func (m *Module) pageService() app.PageService {
	if m.services == nil {
		return nil
	}
	return m.services.Pages
}

func (m *Module) preparePageRequest(w http.ResponseWriter, r *http.Request) (*domain.Principal, app.PageService, bool) {
	p, ok := m.preparePrincipalPermission(w, r, domain.PermissionLibraryRead)
	if !ok {
		return nil, nil, false
	}
	svc := m.pageService()
	if svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service unavailable")
		return nil, nil, false
	}
	return p, svc, true
}

func (m *Module) handleListVolumePages(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.preparePageRequest(w, r)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	pages, err := svc.ListVolumePages(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	ub := m.urlBuilder
	items := make([]VolumePageItem, len(pages))
	for i, entry := range pages {
		items[i] = VolumePageItem{
			Number:    entry.Number,
			FileName:  entry.FileName,
			MediaType: entry.MediaType,
			Width:     entry.Width,
			Height:    entry.Height,
			SizeBytes: entry.SizeBytes,
			URL:       volumePageURL(ub, id, entry.Number),
		}
	}
	writeLibraryJSON(w, r, &VolumePageManifest{
		VolumeID: id,
		Pages:    items,
	})
}

func (m *Module) handleGetVolumePage(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.preparePageRequest(w, r)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	rawPage, err := requirePathParam(r, "page")
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	pageNum, err := parseStrictPositiveInt(rawPage)
	if err != nil {
		middleware.WriteAppError(w, r, fmt.Errorf("%w: invalid page number", app.ErrInvalidInput))
		return
	}
	vals, err := parseQueryValues(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	convert := strings.ToLower(strings.TrimSpace(vals.Get("convert")))
	if convert != "" && convert != "png" {
		middleware.WriteAppError(w, r, fmt.Errorf("%w: unsupported convert parameter", app.ErrInvalidInput))
		return
	}
	stream, err := svc.OpenVolumePage(r.Context(), p, id, pageNum, app.PageReadOptions{
		Convert:     convert,
		IfNoneMatch: r.Header.Get("If-None-Match"),
		HeadOnly:    r.Method == http.MethodHead,
	})
	if err != nil {
		if middleware.IsClientCancellation(r, err) {
			middleware.RecordClientCanceled(r)
			return
		}
		middleware.WriteAppError(w, r, err)
		return
	}
	if stream == nil {
		writeError(w, http.StatusInternalServerError, "invalid page stream")
		return
	}
	if stream.Body != nil {
		defer func() { _ = stream.Body.Close() }()
	}
	sess := transfer.Start(w, r, transfer.MediaOptions(r.Context()))
	sess.Header().Set("Cache-Control", "private, no-cache")
	sess.Header().Set("X-Content-Type-Options", "nosniff")
	if stream.ETag != "" {
		sess.Header().Set("ETag", stream.ETag)
	}
	if stream.NotModified {
		sess.WriteHeader(http.StatusNotModified)
		logMediaTransferResult(r, "page", id, sess.FinishForMethod(r.Method, nil))
		return
	}
	ct := strings.TrimSpace(stream.MediaType)
	if ct == "" {
		ct = "application/octet-stream"
	}
	sess.Header().Set("Content-Type", ct)
	if stream.Width != nil && *stream.Width > 0 {
		sess.Header().Set("X-Page-Width", strconv.Itoa(*stream.Width))
	}
	if stream.Height != nil && *stream.Height > 0 {
		sess.Header().Set("X-Page-Height", strconv.Itoa(*stream.Height))
	}
	if stream.Width != nil && stream.Height != nil && *stream.Width > 0 && *stream.Height > 0 {
		sess.Header().Set("X-Aspect-Ratio", fmt.Sprintf("%.4f", float64(*stream.Width)/float64(*stream.Height)))
	}
	if stream.SizeBytes >= 0 {
		sess.Header().Set("Content-Length", strconv.FormatInt(stream.SizeBytes, 10))
	}
	sess.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead || stream.Body == nil {
		logMediaTransferResult(r, "page", id, sess.FinishForMethod(r.Method, nil))
		return
	}
	logMediaTransferResult(r, "page", id, sess.Copy(stream.Body))
}

func (m *Module) handleGetVolumeFile(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.preparePageRequest(w, r)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	stream, err := svc.OpenVolumeFile(r.Context(), p, id)
	if err != nil {
		if middleware.IsClientCancellation(r, err) {
			middleware.RecordClientCanceled(r)
			return
		}
		middleware.WriteAppError(w, r, err)
		return
	}
	if stream == nil || stream.Content == nil {
		writeError(w, http.StatusInternalServerError, "invalid file stream")
		return
	}
	defer func() { _ = stream.Content.Close() }()
	sess := transfer.Start(w, r, transfer.OriginalOptions(r.Context()))
	ct := strings.TrimSpace(stream.MediaType)
	if ct == "" {
		ct = "application/octet-stream"
	}
	sess.Header().Set("Content-Type", ct)
	sess.Header().Set("Cache-Control", "private, no-cache")
	sess.Header().Set("X-Content-Type-Options", "nosniff")
	if stream.ETag != "" {
		sess.Header().Set("ETag", stream.ETag)
	}
	if disp := formatAttachmentDisposition(stream.FileName); disp != "" {
		sess.Header().Set("Content-Disposition", disp)
	}
	req := prepareOriginalFileRequest(r, stream.ETag)
	res := sess.ServeContent(req, "", stream.ModTime, stream.Content)
	logOriginalFileTransferResult(r, id, stream.AssetID, res)
}

func parseStrictPositiveInt(raw string) (int, error) {
	if raw == "" || strings.HasPrefix(raw, "+") || strings.HasPrefix(raw, "-") {
		return 0, fmt.Errorf("invalid integer %q", raw)
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("invalid positive integer %q", raw)
	}
	return n, nil
}

func isStrongETag(tag string) bool {
	return len(tag) >= 2 && tag[0] == '"' && tag[len(tag)-1] == '"' && !strings.ContainsRune(tag[1:len(tag)-1], '"')
}

// ifRangeHeaderAllowsRange enforces RFC 9110 §13.1.5 strictly: only an exact strong ETag
// match authorizes conditional byte-range resumption; weak ETags and HTTP-date validators
// fall back to a full 200 OK representation.
func ifRangeHeaderAllowsRange(r *http.Request, etag string) bool {
	vals := r.Header.Values("If-Range")
	if len(vals) == 0 {
		return true
	}
	if len(vals) > 1 {
		return false
	}
	ifRange := strings.TrimSpace(vals[0])
	if ifRange == "" {
		return true
	}
	return isStrongETag(etag) && isStrongETag(ifRange) && ifRange == etag
}

func prepareOriginalFileRequest(r *http.Request, etag string) *http.Request {
	ifMatch := r.Header.Values("If-Match")
	ifNoneMatch := r.Header.Values("If-None-Match")
	stripRange := r.Header.Get("Range") != "" && !ifRangeHeaderAllowsRange(r, etag)
	if len(ifMatch) <= 1 && len(ifNoneMatch) <= 1 && !stripRange {
		return r
	}
	cloned := r.Clone(r.Context())
	if len(ifMatch) > 1 {
		cloned.Header.Set("If-Match", strings.Join(ifMatch, ", "))
	}
	if len(ifNoneMatch) > 1 {
		cloned.Header.Set("If-None-Match", strings.Join(ifNoneMatch, ", "))
	}
	if stripRange {
		cloned.Header.Del("Range")
		cloned.Header.Del("If-Range")
	}
	return cloned
}

func sanitizeOriginalFileName(raw string) string {
	if idx := max(strings.LastIndexByte(raw, '/'), strings.LastIndexByte(raw, '\\')); idx >= 0 {
		raw = raw[idx+1:]
	}
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

func formatAttachmentDisposition(fileName string) string {
	name := sanitizeOriginalFileName(fileName)
	if name == "" {
		return ""
	}
	return mime.FormatMediaType("attachment", map[string]string{"filename": name})
}

func logMediaTransferResult(r *http.Request, kind, volumeID string, res transfer.Result) {
	switch res.Reason {
	case transfer.ReasonNone:
		return
	case transfer.ReasonWriteError, transfer.ReasonCanceled:
		slog.DebugContext(r.Context(), "native media stream stopped",
			slog.String("kind", kind),
			slog.String("volume_id", volumeID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
	case transfer.ReasonRetentionExceeded:
		slog.WarnContext(r.Context(), "native media stream retention deadline exceeded",
			slog.String("kind", kind),
			slog.String("volume_id", volumeID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	case transfer.ReasonFlushError:
		slog.DebugContext(r.Context(), "native media stream flush stopped",
			slog.String("kind", kind),
			slog.String("volume_id", volumeID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	default:
		slog.WarnContext(r.Context(), "native media stream failed",
			slog.String("kind", kind),
			slog.String("volume_id", volumeID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	}
}

func logOriginalFileTransferResult(r *http.Request, volumeID, assetID string, res transfer.Result) {
	switch res.Reason {
	case transfer.ReasonNone:
		return
	case transfer.ReasonWriteError, transfer.ReasonCanceled:
		slog.DebugContext(r.Context(), "native file stream stopped",
			slog.String("volume_id", volumeID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
			slog.Any("error", res.Err),
		)
	case transfer.ReasonRetentionExceeded:
		slog.WarnContext(r.Context(), "native file stream retention deadline exceeded",
			slog.String("volume_id", volumeID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	case transfer.ReasonFlushError:
		slog.DebugContext(r.Context(), "native file stream flush stopped",
			slog.String("volume_id", volumeID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	default:
		slog.ErrorContext(r.Context(), "native file stream failed",
			slog.String("volume_id", volumeID),
			slog.String("asset_id", assetID),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Int64("bytes_expected", res.ContentLength),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	}
}

func volumePageURL(ub URLBuilder, volumeID string, pageNumber int) string {
	ref := fmt.Sprintf("/api/v1/volumes/%s/pages/%d", url.PathEscape(volumeID), pageNumber)
	if ub == nil {
		return ref
	}
	return ub.URL(ref)
}
