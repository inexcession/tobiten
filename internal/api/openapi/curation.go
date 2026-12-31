package openapi

import (
	"bytes"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/api/transfer"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

func (m *Module) curationService() app.CurationService {
	if m.services == nil {
		return nil
	}
	return m.services.Curation
}

func (m *Module) handleGetVolumeThumbnail(w http.ResponseWriter, r *http.Request) {
	m.handleGetThumbnail(w, r, domain.ItemTypeVolume)
}

func (m *Module) handleGetSeriesThumbnail(w http.ResponseWriter, r *http.Request) {
	m.handleGetThumbnail(w, r, domain.ItemTypeSeries)
}

func (m *Module) handleGetThumbnail(w http.ResponseWriter, r *http.Request, kind domain.ItemType) {
	p, ok := m.preparePrincipalPermission(w, r, domain.PermissionLibraryRead)
	if !ok {
		return
	}
	svc := m.curationService()
	if svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service unavailable")
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	rendition, err := svc.GetCover(r.Context(), p, kind, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	if rendition == nil || len(rendition.Data) == 0 || strings.TrimSpace(rendition.ETag) == "" {
		writeError(w, http.StatusInternalServerError, "invalid cover rendition")
		return
	}

	contentType := strings.TrimSpace(rendition.ContentType)
	if contentType == "" {
		contentType = "image/jpeg"
	}

	sess := transfer.Start(w, r, transfer.MediaOptions(r.Context()))
	sess.Header().Set("Content-Type", contentType)
	sess.Header().Set("Cache-Control", "private, no-cache")
	sess.Header().Set("ETag", rendition.ETag)
	res := sess.ServeContent(r, "", time.Time{}, bytes.NewReader(rendition.Data))
	switch res.Reason {
	case transfer.ReasonNone:
		return
	case transfer.ReasonWriteError, transfer.ReasonCanceled:
		slog.DebugContext(r.Context(), "thumbnail stream stopped",
			slog.String("kind", string(kind)),
			slog.String("target_id", id),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
	case transfer.ReasonRetentionExceeded:
		slog.WarnContext(r.Context(), "thumbnail stream retention deadline exceeded",
			slog.String("kind", string(kind)),
			slog.String("target_id", id),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	case transfer.ReasonFlushError:
		slog.DebugContext(r.Context(), "thumbnail stream flush stopped",
			slog.String("kind", string(kind)),
			slog.String("target_id", id),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	default:
		slog.ErrorContext(r.Context(), "thumbnail stream failed",
			slog.String("kind", string(kind)),
			slog.String("target_id", id),
			slog.Int64("bytes_written", res.BytesWritten),
			slog.Any("error", res.Err),
		)
		panic(http.ErrAbortHandler)
	}
}
