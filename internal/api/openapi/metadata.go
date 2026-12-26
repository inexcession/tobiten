package openapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

const maxMetadataJSONDepth = 16

func (m *Module) metadataService() app.MetadataService {
	if m.services == nil {
		return nil
	}
	return m.services.Metadata
}

func (m *Module) prepareMetadataReadRequest(w http.ResponseWriter, r *http.Request) (*domain.Principal, app.MetadataService, bool) {
	p, ok := m.preparePrincipalPermission(w, r, domain.PermissionLibraryRead)
	if !ok {
		return nil, nil, false
	}
	svc := m.metadataService()
	if svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service unavailable")
		return nil, nil, false
	}
	return p, svc, true
}

func (m *Module) prepareMetadataEditRequest(w http.ResponseWriter, r *http.Request) (*domain.Principal, app.MetadataService, bool) {
	w.Header().Set("Cache-Control", "no-store")
	p, ok := domain.PrincipalFromContext(r.Context())
	if !ok || p == nil {
		middleware.WriteUnauthorized(w, r)
		return nil, nil, false
	}
	if err := app.RequireAllPermissions(p, domain.PermissionLibraryRead, domain.PermissionMetadataEdit); err != nil {
		middleware.WriteAppError(w, r, err)
		return nil, nil, false
	}
	svc := m.metadataService()
	if svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service unavailable")
		return nil, nil, false
	}
	return p, svc, true
}

func (m *Module) handleGetSeriesMetadata(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareMetadataReadRequest(w, r)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	snap, err := svc.GetSeriesMetadata(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	writeLibraryJSON(w, r, snap)
}

func handleMetadataUpdate[BodyT any, ReqT any, RespT any](
	m *Module,
	w http.ResponseWriter,
	r *http.Request,
	spec *jsonObjectSpec,
	toReq func(BodyT) (ReqT, error),
	exec func(app.MetadataService, *http.Request, *domain.Principal, string, ReqT) (RespT, error),
) {
	p, svc, ok := m.prepareMetadataEditRequest(w, r)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	var body BodyT
	if err := decodeStrictMetadataJSON(w, r, &body, spec); err != nil {
		writeLibraryDecodeError(w, r, err)
		return
	}
	req, err := toReq(body)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	snap, err := exec(svc, r, p, id, req)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	writeLibraryJSON(w, r, snap)
}

func (m *Module) handleUpdateSeriesMetadata(w http.ResponseWriter, r *http.Request) {
	handleMetadataUpdate(m, w, r, seriesMetadataPatchJSONSpec,
		func(b updateSeriesMetadataHTTPRequest) (app.UpdateSeriesMetadataRequest, error) {
			return b.toAppRequest()
		},
		func(svc app.MetadataService, req *http.Request, p *domain.Principal, id string, in app.UpdateSeriesMetadataRequest) (*app.SeriesMetadataSnapshot, error) {
			return svc.UpdateSeriesMetadata(req.Context(), p, id, in)
		},
	)
}

func (m *Module) handleGetVolumeMetadata(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareMetadataReadRequest(w, r)
	if !ok {
		return
	}
	id, err := requireIDParam(r)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	snap, err := svc.GetVolumeMetadata(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	writeLibraryJSON(w, r, snap)
}

func (m *Module) handleUpdateVolumeMetadata(w http.ResponseWriter, r *http.Request) {
	handleMetadataUpdate(m, w, r, volumeMetadataPatchJSONSpec,
		func(b updateVolumeMetadataHTTPRequest) (app.UpdateVolumeMetadataRequest, error) {
			return b.toAppRequest()
		},
		func(svc app.MetadataService, req *http.Request, p *domain.Principal, id string, in app.UpdateVolumeMetadataRequest) (*app.VolumeMetadataSnapshot, error) {
			return svc.UpdateVolumeMetadata(req.Context(), p, id, in)
		},
	)
}

type updateSeriesMetadataHTTPRequest struct {
	Revision      *string                   `json:"revision"`
	Title         strictOptionalString      `json:"title"`
	TitleSort     strictOptionalString      `json:"title_sort"`
	Language      strictOptionalString      `json:"language"`
	OriginalTitle strictOptionalString      `json:"original_title"`
	RomajiTitle   strictOptionalString      `json:"romaji_title"`
	Franchise     strictOptionalString      `json:"franchise"`
	EditionName   strictOptionalString      `json:"edition_name"`
	Publisher     strictOptionalString      `json:"publisher"`
	Imprint       strictOptionalString      `json:"imprint"`
	Status        strictOptionalString      `json:"status"`
	Summary       strictOptionalString      `json:"summary"`
	AgeRating     strictOptionalString      `json:"age_rating"`
	Genres        strictOptionalStringSlice `json:"genres"`
	Tags          strictOptionalStringSlice `json:"tags"`
	TotalVolumes  strictOptionalInt         `json:"total_volumes"`
	ReleaseYear   strictOptionalInt         `json:"release_year"`
	ExternalIDs   strictOptionalExternalIDs `json:"external_ids"`
	Credits       strictOptionalCredits     `json:"credits"`
	LockedFields  strictOptionalLockMap     `json:"locked_fields"`
}

func (b updateSeriesMetadataHTTPRequest) toAppRequest() (app.UpdateSeriesMetadataRequest, error) {
	if b.Revision == nil || strings.TrimSpace(*b.Revision) == "" {
		return app.UpdateSeriesMetadataRequest{}, fmt.Errorf("%w: revision is required", app.ErrInvalidInput)
	}
	if b.Title.opt.Set && (b.Title.opt.Null || strings.TrimSpace(b.Title.opt.Value) == "") {
		return app.UpdateSeriesMetadataRequest{}, fmt.Errorf("%w: title cannot be null or empty", app.ErrInvalidInput)
	}
	if b.TitleSort.opt.Set && (b.TitleSort.opt.Null || strings.TrimSpace(b.TitleSort.opt.Value) == "") {
		return app.UpdateSeriesMetadataRequest{}, fmt.Errorf("%w: title_sort cannot be null or empty", app.ErrInvalidInput)
	}
	if b.Status.opt.Set && (b.Status.opt.Null || !app.IsValidSeriesStatus(domain.SeriesStatus(b.Status.opt.Value))) {
		return app.UpdateSeriesMetadataRequest{}, fmt.Errorf("%w: invalid status", app.ErrInvalidInput)
	}
	if b.TotalVolumes.opt.Set && !b.TotalVolumes.opt.Null && b.TotalVolumes.opt.Value < 0 {
		return app.UpdateSeriesMetadataRequest{}, fmt.Errorf("%w: total_volumes must be non-negative", app.ErrInvalidInput)
	}
	if b.ReleaseYear.opt.Set && !b.ReleaseYear.opt.Null && (b.ReleaseYear.opt.Value < 1 || b.ReleaseYear.opt.Value > 9999) {
		return app.UpdateSeriesMetadataRequest{}, fmt.Errorf("%w: release_year out of range", app.ErrInvalidInput)
	}
	if b.LockedFields.opt.Set {
		for k := range b.LockedFields.opt.Value {
			if !app.IsValidSeriesMetadataLockKey(k) {
				return app.UpdateSeriesMetadataRequest{}, fmt.Errorf("%w: invalid lock key %q", app.ErrInvalidInput, k)
			}
		}
	}
	return app.UpdateSeriesMetadataRequest{
		Revision:      *b.Revision,
		Title:         b.Title.opt,
		TitleSort:     b.TitleSort.opt,
		Language:      b.Language.opt,
		OriginalTitle: b.OriginalTitle.opt,
		RomajiTitle:   b.RomajiTitle.opt,
		Franchise:     b.Franchise.opt,
		EditionName:   b.EditionName.opt,
		Publisher:     b.Publisher.opt,
		Imprint:       b.Imprint.opt,
		Status:        b.Status.opt,
		Summary:       b.Summary.opt,
		AgeRating:     b.AgeRating.opt,
		Genres:        b.Genres.opt,
		Tags:          b.Tags.opt,
		TotalVolumes:  b.TotalVolumes.opt,
		ReleaseYear:   b.ReleaseYear.opt,
		ExternalIDs:   b.ExternalIDs.opt,
		Credits:       b.Credits.opt,
		LockedFields:  b.LockedFields.opt,
	}, nil
}

type updateVolumeMetadataHTTPRequest struct {
	Revision     *string                   `json:"revision"`
	Title        strictOptionalString      `json:"title"`
	Number       strictOptionalFloat       `json:"number"`
	Summary      strictOptionalString      `json:"summary"`
	ReleaseDate  strictOptionalString      `json:"release_date"`
	ExternalIDs  strictOptionalExternalIDs `json:"external_ids"`
	Credits      strictOptionalCredits     `json:"credits"`
	Memberships  strictOptionalMemberships `json:"memberships"`
	LockedFields strictOptionalLockMap     `json:"locked_fields"`
}

func (b updateVolumeMetadataHTTPRequest) toAppRequest() (app.UpdateVolumeMetadataRequest, error) {
	if b.Revision == nil || strings.TrimSpace(*b.Revision) == "" {
		return app.UpdateVolumeMetadataRequest{}, fmt.Errorf("%w: revision is required", app.ErrInvalidInput)
	}
	if b.ReleaseDate.opt.Set && !b.ReleaseDate.opt.Null {
		rawDate := b.ReleaseDate.opt.Value
		d, err := time.Parse(time.DateOnly, rawDate)
		if len(rawDate) != len(time.DateOnly) || err != nil || d.Format(time.DateOnly) != rawDate {
			return app.UpdateVolumeMetadataRequest{}, fmt.Errorf("%w: release_date must use YYYY-MM-DD", app.ErrInvalidInput)
		}
	}
	if b.LockedFields.opt.Set {
		for k := range b.LockedFields.opt.Value {
			if !app.IsValidVolumeMetadataLockKey(k) {
				return app.UpdateVolumeMetadataRequest{}, fmt.Errorf("%w: invalid lock key %q", app.ErrInvalidInput, k)
			}
		}
	}
	return app.UpdateVolumeMetadataRequest{
		Revision:     *b.Revision,
		Title:        b.Title.opt,
		Number:       b.Number.opt,
		Summary:      b.Summary.opt,
		ReleaseDate:  b.ReleaseDate.opt,
		ExternalIDs:  b.ExternalIDs.opt,
		Credits:      b.Credits.opt,
		Memberships:  b.Memberships.opt,
		LockedFields: b.LockedFields.opt,
	}, nil
}

type strictOptionalString struct{ opt app.Optional[string] }

func (s *strictOptionalString) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		s.opt = app.OptionalNull[string]()
		return nil
	}
	if len(trimmed) < 2 || trimmed[0] != '"' || trimmed[len(trimmed)-1] != '"' {
		return fmt.Errorf("%w: expected string or null", app.ErrInvalidInput)
	}
	if err := validateJSONStringEscapes(trimmed[1 : len(trimmed)-1]); err != nil {
		return err
	}
	var v string
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return fmt.Errorf("%w: invalid string", app.ErrInvalidInput)
	}
	s.opt = app.OptionalValue(v)
	return nil
}

type strictOptionalInt struct{ opt app.Optional[int] }

func (n *strictOptionalInt) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		n.opt = app.OptionalNull[int]()
		return nil
	}
	if len(trimmed) == 0 || trimmed[0] == '"' || bytes.ContainsAny(trimmed, ".eE") {
		return fmt.Errorf("%w: expected integer or null", app.ErrInvalidInput)
	}
	v, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil || v < math.MinInt32 || v > math.MaxInt32 {
		return fmt.Errorf("%w: invalid integer", app.ErrInvalidInput)
	}
	n.opt = app.OptionalValue(int(v))
	return nil
}

type strictOptionalFloat struct{ opt app.Optional[float64] }

func (f *strictOptionalFloat) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		f.opt = app.OptionalNull[float64]()
		return nil
	}
	if len(trimmed) == 0 || trimmed[0] == '"' {
		return fmt.Errorf("%w: expected number or null", app.ErrInvalidInput)
	}
	v, err := strconv.ParseFloat(string(trimmed), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return fmt.Errorf("%w: invalid number", app.ErrInvalidInput)
	}
	f.opt = app.OptionalValue(v)
	return nil
}

type strictOptionalStringSlice struct{ opt app.Optional[[]string] }

func (s *strictOptionalStringSlice) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("%w: array field cannot be null", app.ErrInvalidInput)
	}
	var raw []*string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return fmt.Errorf("%w: expected array of strings", app.ErrInvalidInput)
	}
	out := make([]string, len(raw))
	for i, item := range raw {
		if item == nil {
			return fmt.Errorf("%w: array element cannot be null", app.ErrInvalidInput)
		}
		out[i] = *item
	}
	s.opt = app.OptionalValue(out)
	return nil
}

type strictOptionalLockMap struct{ opt app.Optional[map[string]bool] }

func (m *strictOptionalLockMap) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("%w: locked_fields cannot be null", app.ErrInvalidInput)
	}
	var raw map[string]*bool
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return fmt.Errorf("%w: locked_fields must be a map of booleans", app.ErrInvalidInput)
	}
	out := make(map[string]bool, len(raw))
	for k, v := range raw {
		if v == nil {
			return fmt.Errorf("%w: locked_fields value cannot be null", app.ErrInvalidInput)
		}
		out[k] = *v
	}
	m.opt = app.OptionalValue(out)
	return nil
}

type strictOptionalExternalIDs struct{ opt app.Optional[map[string]any] }

func (m *strictOptionalExternalIDs) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("%w: external_ids cannot be null", app.ErrInvalidInput)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var raw map[string]any
	if err := dec.Decode(&raw); err != nil || raw == nil {
		return fmt.Errorf("%w: external_ids must be an object", app.ErrInvalidInput)
	}
	for k, v := range raw {
		if strings.TrimSpace(k) == "" {
			return fmt.Errorf("%w: external_ids key cannot be empty", app.ErrInvalidInput)
		}
		switch val := v.(type) {
		case string:
		case json.Number:
			f, err := val.Float64()
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return fmt.Errorf("%w: external_ids number must be finite", app.ErrInvalidInput)
			}
		default:
			return fmt.Errorf("%w: external_ids values must be strings or numbers", app.ErrInvalidInput)
		}
	}
	m.opt = app.OptionalValue(raw)
	return nil
}

type strictCreditItem struct {
	PersonID *string `json:"person_id"`
	Name     *string `json:"name"`
}

type strictCreditRolePatch struct {
	Role  *string            `json:"role"`
	Items []strictCreditItem `json:"items"`
}

type strictOptionalCredits struct {
	opt app.Optional[[]app.CreditRolePatch]
}

func (c *strictOptionalCredits) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("%w: credits cannot be null", app.ErrInvalidInput)
	}
	if len(trimmed) < 2 || trimmed[0] != '[' {
		return fmt.Errorf("%w: credits must be an array", app.ErrInvalidInput)
	}
	var raw []json.RawMessage
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return fmt.Errorf("%w: invalid credits array", app.ErrInvalidInput)
	}
	out := make([]app.CreditRolePatch, len(raw))
	for i, elem := range raw {
		dec := json.NewDecoder(bytes.NewReader(elem))
		dec.DisallowUnknownFields()
		var rp strictCreditRolePatch
		if err := dec.Decode(&rp); err != nil {
			return fmt.Errorf("%w: invalid credit role patch", app.ErrInvalidInput)
		}
		if rp.Role == nil || rp.Items == nil {
			return fmt.Errorf("%w: credit role patch requires role and non-null items", app.ErrInvalidInput)
		}
		if !domain.CreditRole(*rp.Role).IsValid() {
			return fmt.Errorf("%w: invalid credit role %q", app.ErrInvalidInput, *rp.Role)
		}
		items := make([]app.CreditInput, len(rp.Items))
		for j, it := range rp.Items {
			hasID := it.PersonID != nil
			hasName := it.Name != nil
			if hasID == hasName {
				return fmt.Errorf("%w: credit item must specify exactly one of person_id or name", app.ErrInvalidInput)
			}
			if hasID && strings.TrimSpace(*it.PersonID) == "" {
				return fmt.Errorf("%w: credit person_id cannot be empty", app.ErrInvalidInput)
			}
			if hasName && strings.TrimSpace(*it.Name) == "" {
				return fmt.Errorf("%w: credit name cannot be empty", app.ErrInvalidInput)
			}
			items[j] = app.CreditInput{PersonID: it.PersonID, Name: it.Name}
		}
		out[i] = app.CreditRolePatch{Role: *rp.Role, Items: items}
	}
	c.opt = app.OptionalValue(out)
	return nil
}

type strictVolumeMembership struct {
	SeriesID  *string             `json:"series_id"`
	IsPrimary *bool               `json:"is_primary"`
	Kind      *string             `json:"kind"`
	Position  strictOptionalFloat `json:"position"`
}

type strictOptionalMemberships struct {
	opt app.Optional[[]app.VolumeMembershipInput]
}

func (m *strictOptionalMemberships) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("%w: memberships cannot be null", app.ErrInvalidInput)
	}
	if len(trimmed) < 2 || trimmed[0] != '[' {
		return fmt.Errorf("%w: memberships must be an array", app.ErrInvalidInput)
	}
	var raw []json.RawMessage
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return fmt.Errorf("%w: invalid memberships array", app.ErrInvalidInput)
	}
	out := make([]app.VolumeMembershipInput, len(raw))
	for i, elem := range raw {
		dec := json.NewDecoder(bytes.NewReader(elem))
		dec.DisallowUnknownFields()
		var item strictVolumeMembership
		if err := dec.Decode(&item); err != nil {
			return fmt.Errorf("%w: invalid membership entry", app.ErrInvalidInput)
		}
		if item.SeriesID == nil || item.IsPrimary == nil || item.Kind == nil {
			return fmt.Errorf("%w: membership requires series_id, is_primary, and kind", app.ErrInvalidInput)
		}
		if strings.TrimSpace(*item.SeriesID) == "" {
			return fmt.Errorf("%w: membership series_id cannot be empty", app.ErrInvalidInput)
		}
		if !domain.MembershipKind(*item.Kind).IsValid() {
			return fmt.Errorf("%w: invalid membership kind %q", app.ErrInvalidInput, *item.Kind)
		}
		var pos *float64
		if item.Position.opt.Set && !item.Position.opt.Null {
			v := item.Position.opt.Value
			pos = &v
		}
		out[i] = app.VolumeMembershipInput{
			SeriesID:  *item.SeriesID,
			IsPrimary: *item.IsPrimary,
			Kind:      *item.Kind,
			Position:  pos,
		}
	}
	m.opt = app.OptionalValue(out)
	return nil
}

type jsonValueKind uint8

const (
	jsonValueAny jsonValueKind = iota
	jsonValueObject
	jsonValueArrayOfObjects
)

type jsonChildSpec struct {
	kind jsonValueKind
	obj  *jsonObjectSpec
}

type jsonObjectSpec struct {
	allowedKeys map[string]struct{}
	children    map[string]jsonChildSpec
}

func stringSet(keys ...string) map[string]struct{} {
	out := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		out[k] = struct{}{}
	}
	return out
}

var (
	externalIDsJSONSpec = &jsonObjectSpec{allowedKeys: nil}
	creditItemJSONSpec  = &jsonObjectSpec{
		allowedKeys: stringSet("person_id", "name"),
	}
	creditRolePatchJSONSpec = &jsonObjectSpec{
		allowedKeys: stringSet("role", "items"),
		children: map[string]jsonChildSpec{
			"items": {kind: jsonValueArrayOfObjects, obj: creditItemJSONSpec},
		},
	}
	volumeMembershipJSONSpec = &jsonObjectSpec{
		allowedKeys: stringSet("series_id", "is_primary", "kind", "position"),
	}
	seriesLocksJSONSpec = &jsonObjectSpec{
		allowedKeys: stringSet(seriesLockKeyEnums()...),
	}
	volumeLocksJSONSpec = &jsonObjectSpec{
		allowedKeys: stringSet(volumeLockKeyEnums()...),
	}
	seriesMetadataPatchJSONSpec = &jsonObjectSpec{
		allowedKeys: stringSet(
			"revision", "title", "title_sort", "language", "original_title", "romaji_title",
			"franchise", "edition_name", "publisher", "imprint", "status", "summary",
			"age_rating", "genres", "tags", "total_volumes", "release_year",
			"external_ids", "credits", "locked_fields",
		),
		children: map[string]jsonChildSpec{
			"external_ids":  {kind: jsonValueObject, obj: externalIDsJSONSpec},
			"credits":       {kind: jsonValueArrayOfObjects, obj: creditRolePatchJSONSpec},
			"locked_fields": {kind: jsonValueObject, obj: seriesLocksJSONSpec},
		},
	}
	volumeMetadataPatchJSONSpec = &jsonObjectSpec{
		allowedKeys: stringSet(
			"revision", "title", "number", "summary", "release_date",
			"external_ids", "credits", "memberships", "locked_fields",
		),
		children: map[string]jsonChildSpec{
			"external_ids":  {kind: jsonValueObject, obj: externalIDsJSONSpec},
			"credits":       {kind: jsonValueArrayOfObjects, obj: creditRolePatchJSONSpec},
			"memberships":   {kind: jsonValueArrayOfObjects, obj: volumeMembershipJSONSpec},
			"locked_fields": {kind: jsonValueObject, obj: volumeLocksJSONSpec},
		},
	}
)

func decodeStrictMetadataJSON(w http.ResponseWriter, r *http.Request, dst any, spec *jsonObjectSpec) error {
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
		return fmt.Errorf("%w: reading request body", app.ErrInvalidInput)
	}
	if !utf8.Valid(raw) {
		return fmt.Errorf("%w: request body must be valid UTF-8", app.ErrInvalidInput)
	}
	if err := validateStrictMetadataJSON(raw, maxMetadataJSONDepth, spec); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: invalid json body: %v", app.ErrInvalidInput, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("%w: trailing data after json body", app.ErrInvalidInput)
	}
	return nil
}

type jsonFrame struct {
	isObject    bool
	expectKey   bool
	keys        map[string]struct{}
	objSpec     *jsonObjectSpec
	elemObjSpec *jsonObjectSpec
	nextChild   jsonChildSpec
}

func pushJSONContainer(stack []jsonFrame, delim json.Delim, maxDepth int) ([]jsonFrame, error) {
	if len(stack) >= maxDepth {
		return nil, fmt.Errorf("%w: json nesting too deep", app.ErrInvalidInput)
	}
	var objSpec, elemObjSpec *jsonObjectSpec
	if len(stack) > 0 {
		top := &stack[len(stack)-1]
		if top.isObject {
			if top.expectKey {
				return nil, fmt.Errorf("%w: expected object key", app.ErrInvalidInput)
			}
			child := top.nextChild
			top.expectKey = true
			top.nextChild = jsonChildSpec{}
			if delim == '{' && child.kind == jsonValueObject {
				objSpec = child.obj
			} else if delim == '[' && child.kind == jsonValueArrayOfObjects {
				elemObjSpec = child.obj
			}
		} else if delim == '{' {
			objSpec = top.elemObjSpec
		}
	}
	if delim == '{' {
		return append(stack, jsonFrame{isObject: true, expectKey: true, keys: make(map[string]struct{}), objSpec: objSpec}), nil
	}
	return append(stack, jsonFrame{isObject: false, elemObjSpec: elemObjSpec}), nil
}

func stepJSONScalar(top *jsonFrame, tok json.Token) error {
	if !top.isObject {
		return nil
	}
	if !top.expectKey {
		top.expectKey = true
		top.nextChild = jsonChildSpec{}
		return nil
	}
	key, ok := tok.(string)
	if !ok {
		return fmt.Errorf("%w: expected string object key", app.ErrInvalidInput)
	}
	if _, dup := top.keys[key]; dup {
		return fmt.Errorf("%w: duplicate json key %q", app.ErrInvalidInput, key)
	}
	if top.objSpec != nil && top.objSpec.allowedKeys != nil {
		if _, allowed := top.objSpec.allowedKeys[key]; !allowed {
			return fmt.Errorf("%w: unknown json field %q", app.ErrInvalidInput, key)
		}
	}
	top.keys[key] = struct{}{}
	top.expectKey = false
	if top.objSpec != nil {
		top.nextChild = top.objSpec.children[key]
	} else {
		top.nextChild = jsonChildSpec{}
	}
	return nil
}

// validateStrictMetadataJSON iteratively walks JSON tokens with a bounded explicit
// stack to verify the root is a single object with no duplicate keys at any nesting
// level and only canonical exact-case keys at every typed object boundary.
func validateStrictMetadataJSON(raw []byte, maxDepth int, rootSpec *jsonObjectSpec) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var stack []jsonFrame
	sawRoot := false

	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("%w: malformed json", app.ErrInvalidInput)
		}
		if len(stack) == 0 {
			delim, ok := tok.(json.Delim)
			if sawRoot || !ok || delim != '{' {
				return fmt.Errorf("%w: expected single json object", app.ErrInvalidInput)
			}
			sawRoot = true
			stack = append(stack, jsonFrame{isObject: true, expectKey: true, keys: make(map[string]struct{}), objSpec: rootSpec})
			continue
		}
		if delim, ok := tok.(json.Delim); ok {
			if delim == '}' || delim == ']' {
				stack = stack[:len(stack)-1]
				continue
			}
			stack, err = pushJSONContainer(stack, delim, maxDepth)
			if err != nil {
				return err
			}
			continue
		}
		if err := stepJSONScalar(&stack[len(stack)-1], tok); err != nil {
			return err
		}
	}
	if !sawRoot || len(stack) != 0 {
		return fmt.Errorf("%w: incomplete json object", app.ErrInvalidInput)
	}
	return nil
}
