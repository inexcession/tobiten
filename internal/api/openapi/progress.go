package openapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

type locatorTypeHTTPProbe struct {
	Type *string `json:"type"`
}

type pageLocatorHTTPInput struct {
	Type        *string `json:"type"`
	AssetID     *string `json:"asset_id"`
	AssetDigest *string `json:"asset_digest"`
	Page        *int    `json:"page"`
	PageCount   *int    `json:"page_count"`
}

type textLocatorHTTPInput struct {
	Type        *string  `json:"type"`
	AssetID     *string  `json:"asset_id"`
	AssetDigest *string  `json:"asset_digest"`
	Href        *string  `json:"href"`
	Progression *float64 `json:"progression"`
	CFI         *string  `json:"cfi"`
}

type updateReadingProgressHTTPRequest struct {
	Completed        *bool           `json:"completed"`
	TotalProgression *float64        `json:"total_progression"`
	Locator          json.RawMessage `json:"locator"`
	Device           *string         `json:"device"`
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
	body := r.Body
	if body == nil {
		body = http.NoBody
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, body, maxLibraryJSONBodyBytes))
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return err
		}
		return fmt.Errorf("%w: reading request body: %v", app.ErrInvalidInput, err)
	}
	if !utf8.Valid(raw) {
		return fmt.Errorf("%w: request body must be valid UTF-8", app.ErrInvalidInput)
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

func decodeStrictJSONObject(raw []byte, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("%w: locator must be a JSON object", app.ErrInvalidInput)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: unexpected trailing json data in locator", app.ErrInvalidInput)
	}
	return nil
}

func buildUpdateProgressRequest(volumeID string, body updateReadingProgressHTTPRequest) (app.UpdateProgressRequest, error) {
	rawLocator := bytes.TrimSpace(body.Locator)
	hasLocator := len(rawLocator) > 0 && !bytes.Equal(rawLocator, []byte("null"))
	if !hasLocator && body.Completed == nil {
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
		if !hasLocator {
			return app.UpdateProgressRequest{}, fmt.Errorf("%w: total_progression requires locator", app.ErrInvalidInput)
		}
		if !domain.IsValidProgression(*body.TotalProgression) {
			return app.UpdateProgressRequest{}, fmt.Errorf("%w: total_progression must be between 0 and 1", app.ErrInvalidInput)
		}
		req.TotalProgression = *body.TotalProgression
		req.TotalProgressionSet = true
	}
	if !hasLocator {
		return req, nil
	}
	loc, err := parseProgressLocatorInput(rawLocator)
	if err != nil {
		return app.UpdateProgressRequest{}, err
	}
	req.Locator = loc
	return req, nil
}

func parseProgressLocatorInput(raw []byte) (app.Locator, error) {
	var probe locatorTypeHTTPProbe
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return app.Locator{}, fmt.Errorf("%w: locator must be a JSON object", app.ErrInvalidInput)
	}
	if err := json.Unmarshal(trimmed, &probe); err != nil {
		return app.Locator{}, fmt.Errorf("%w: %v", app.ErrInvalidInput, err)
	}
	if probe.Type == nil || strings.TrimSpace(*probe.Type) == "" {
		return app.Locator{}, fmt.Errorf("%w: locator type is required", app.ErrInvalidInput)
	}
	switch strings.TrimSpace(*probe.Type) {
	case string(domain.LocatorTypePage):
		var in pageLocatorHTTPInput
		if err := decodeStrictJSONObject(trimmed, &in); err != nil {
			return app.Locator{}, err
		}
		return parsePageLocatorInput(in)
	case string(domain.LocatorTypeText):
		var in textLocatorHTTPInput
		if err := decodeStrictJSONObject(trimmed, &in); err != nil {
			return app.Locator{}, err
		}
		return parseTextLocatorInput(in)
	default:
		return app.Locator{}, fmt.Errorf("%w: unsupported locator type %q", app.ErrInvalidInput, strings.TrimSpace(*probe.Type))
	}
}

func populateLocatorCommon(locType string, assetID, assetDigest *string) (app.Locator, error) {
	loc := app.Locator{Type: locType}
	if assetID != nil {
		trimmed := strings.TrimSpace(*assetID)
		if trimmed == "" {
			return app.Locator{}, fmt.Errorf("%w: asset_id cannot be blank", app.ErrInvalidInput)
		}
		loc.AssetID = trimmed
	}
	if assetDigest != nil {
		rawDigest := strings.TrimSpace(*assetDigest)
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

func parsePageLocatorInput(in pageLocatorHTTPInput) (app.Locator, error) {
	loc, err := populateLocatorCommon(string(domain.LocatorTypePage), in.AssetID, in.AssetDigest)
	if err != nil {
		return app.Locator{}, err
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

func parseTextLocatorInput(in textLocatorHTTPInput) (app.Locator, error) {
	loc, err := populateLocatorCommon(string(domain.LocatorTypeText), in.AssetID, in.AssetDigest)
	if err != nil {
		return app.Locator{}, err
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
