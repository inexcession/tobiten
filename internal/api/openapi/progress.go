package openapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

type readingLocatorHTTPInput struct {
	Type        *string  `json:"type"`
	AssetID     *string  `json:"asset_id"`
	AssetDigest *string  `json:"asset_digest"`
	Page        *int     `json:"page"`
	PageCount   *int     `json:"page_count"`
	Href        *string  `json:"href"`
	Progression *float64 `json:"progression"`
	CFI         *string  `json:"cfi"`
}

type updateReadingProgressHTTPRequest struct {
	Completed        *bool                    `json:"completed"`
	TotalProgression *float64                 `json:"total_progression"`
	Locator          *readingLocatorHTTPInput `json:"locator"`
	Device           *string                  `json:"device"`
}

func (m *Module) readingService() app.ReadingService {
	if m.services == nil {
		return nil
	}
	return m.services.Reading
}

func (m *Module) prepareReadingRequest(w http.ResponseWriter, r *http.Request, write bool) (*domain.Principal, app.ReadingService, bool) {
	w.Header().Set("Cache-Control", "no-store")
	p, ok := domain.PrincipalFromContext(r.Context())
	if !ok || p == nil {
		middleware.WriteUnauthorized(w, r)
		return nil, nil, false
	}
	if write {
		if !p.HasAllPermissions(domain.PermissionLibraryRead, domain.PermissionProgressWrite) {
			middleware.WriteAppError(w, r, app.ErrForbidden)
			return nil, nil, false
		}
	} else if !p.HasPermission(domain.PermissionLibraryRead) {
		middleware.WriteAppError(w, r, app.ErrForbidden)
		return nil, nil, false
	}
	svc := m.readingService()
	if svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service unavailable")
		return nil, nil, false
	}
	return p, svc, true
}

func (m *Module) handleGetVolumeProgress(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareReadingRequest(w, r, false)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	prog, err := svc.GetProgress(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	writeLibraryJSON(w, r, prog)
}

func (m *Module) handlePutVolumeProgress(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareReadingRequest(w, r, true)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	var body updateReadingProgressHTTPRequest
	if err := decodeProgressJSONBody(w, r, &body); err != nil {
		writeLibraryDecodeError(w, r, err)
		return
	}
	req, err := buildUpdateProgressRequest(id, body)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	prog, err := svc.UpdateProgress(r.Context(), p, req)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	if prog == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, prog)
}

func (m *Module) handleDeleteVolumeProgress(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareReadingRequest(w, r, true)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	if err := svc.MarkAsUnreadWithSource(r.Context(), p, id, "REST"); err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func decodeProgressJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	if r.Body == nil || r.Body == http.NoBody {
		return fmt.Errorf("%w: empty request body", app.ErrInvalidInput)
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxLibraryJSONBodyBytes))
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("%w: request body must be a JSON object", app.ErrInvalidInput)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: unexpected trailing json data", app.ErrInvalidInput)
	}
	return nil
}

func buildUpdateProgressRequest(volumeID string, body updateReadingProgressHTTPRequest) (app.UpdateProgressRequest, error) {
	if body.Locator == nil && body.Completed == nil {
		return app.UpdateProgressRequest{}, fmt.Errorf("%w: locator or completed is required", app.ErrInvalidInput)
	}
	req := app.UpdateProgressRequest{
		VolumeID:  volumeID,
		Completed: body.Completed,
		Source:    "REST",
	}
	if body.Device != nil {
		req.Device = strings.TrimSpace(*body.Device)
	}
	if body.TotalProgression != nil {
		if body.Locator == nil {
			return app.UpdateProgressRequest{}, fmt.Errorf("%w: total_progression requires locator", app.ErrInvalidInput)
		}
		if !domain.IsValidProgression(*body.TotalProgression) {
			return app.UpdateProgressRequest{}, fmt.Errorf("%w: total_progression must be between 0 and 1", app.ErrInvalidInput)
		}
		req.TotalProgression = *body.TotalProgression
		req.TotalProgressionSet = true
	}
	if body.Locator == nil {
		return req, nil
	}
	loc, err := parseProgressLocatorInput(body.Locator)
	if err != nil {
		return app.UpdateProgressRequest{}, err
	}
	req.Locator = loc
	return req, nil
}

func parseProgressLocatorInput(in *readingLocatorHTTPInput) (app.Locator, error) {
	loc, err := parseLocatorCommon(in)
	if err != nil {
		return app.Locator{}, err
	}
	switch loc.Type {
	case string(domain.LocatorTypePage):
		return parsePageLocatorInput(loc, in)
	case string(domain.LocatorTypeText):
		return parseTextLocatorInput(loc, in)
	default:
		return app.Locator{}, fmt.Errorf("%w: unsupported locator type %q", app.ErrInvalidInput, loc.Type)
	}
}

func parseLocatorCommon(in *readingLocatorHTTPInput) (app.Locator, error) {
	if in.Type == nil || strings.TrimSpace(*in.Type) == "" {
		return app.Locator{}, fmt.Errorf("%w: locator type is required", app.ErrInvalidInput)
	}
	loc := app.Locator{Type: strings.TrimSpace(*in.Type)}
	if in.AssetID != nil {
		assetID := strings.TrimSpace(*in.AssetID)
		if assetID == "" {
			return app.Locator{}, fmt.Errorf("%w: asset_id cannot be blank", app.ErrInvalidInput)
		}
		loc.AssetID = assetID
	}
	if in.AssetDigest != nil {
		rawDigest := strings.TrimSpace(*in.AssetDigest)
		if rawDigest == "" {
			return app.Locator{}, fmt.Errorf("%w: asset_digest cannot be blank", app.ErrInvalidInput)
		}
		parsed, err := domain.ParseLocatorDigest(rawDigest)
		if err != nil || parsed == nil {
			return app.Locator{}, fmt.Errorf("%w: invalid asset_digest", app.ErrInvalidInput)
		}
		loc.AssetDigest = parsed.String()
	}
	return loc, nil
}

func parsePageLocatorInput(loc app.Locator, in *readingLocatorHTTPInput) (app.Locator, error) {
	if in.Href != nil || in.Progression != nil || in.CFI != nil {
		return app.Locator{}, fmt.Errorf("%w: unexpected text locator fields on page locator", app.ErrInvalidInput)
	}
	if in.Page == nil || *in.Page < 0 {
		return app.Locator{}, fmt.Errorf("%w: page locator requires non-negative page", app.ErrInvalidInput)
	}
	if in.PageCount != nil {
		if *in.PageCount <= 0 {
			return app.Locator{}, fmt.Errorf("%w: page_count must be positive", app.ErrInvalidInput)
		}
		loc.PageCount = *in.PageCount
	}
	loc.Page = *in.Page
	return loc, nil
}

func parseTextLocatorInput(loc app.Locator, in *readingLocatorHTTPInput) (app.Locator, error) {
	if in.Page != nil || in.PageCount != nil {
		return app.Locator{}, fmt.Errorf("%w: unexpected page locator fields on text locator", app.ErrInvalidInput)
	}
	if in.Href == nil || strings.TrimSpace(*in.Href) == "" {
		return app.Locator{}, fmt.Errorf("%w: text locator requires non-empty href", app.ErrInvalidInput)
	}
	if in.Progression == nil || !domain.IsValidProgression(*in.Progression) {
		return app.Locator{}, fmt.Errorf("%w: text locator requires finite progression between 0 and 1", app.ErrInvalidInput)
	}
	if in.CFI != nil {
		if strings.TrimSpace(*in.CFI) == "" {
			return app.Locator{}, fmt.Errorf("%w: cfi cannot be blank", app.ErrInvalidInput)
		}
		cfi := *in.CFI
		loc.CFI = &cfi
	}
	loc.Href = *in.Href
	loc.Progression = *in.Progression
	return loc, nil
}
