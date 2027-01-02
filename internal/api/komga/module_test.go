package komga_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/komga"
	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/api/transfer"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/module"
)

type fakeLibraryService struct {
	libraries          []app.Library
	series             []app.Series
	volumes            []app.Volume
	counts             map[string]app.SeriesBookCounts
	lastLibraryFilter  app.LibraryFilter
	lastSeriesFilter   app.SeriesFilter
	lastVolumeFilter   app.VolumeFilter
	lastSeriesIDsCall  []string
	listLibrariesCalls int
	listSeriesCalls    int
	listVolumesCalls   int
	listVolumesErr     error
	lastPrincipal      *domain.Principal
}

func (f *fakeLibraryService) ListLibraries(_ context.Context, _ *domain.Principal, filter app.LibraryFilter) (*app.LibraryPage, error) {
	f.listLibrariesCalls++
	f.lastLibraryFilter = filter
	total := int64(len(f.libraries))
	limit := filter.Limit
	if limit <= 0 {
		limit = app.MaxLibraryPageLimit
	}
	start := min(max(filter.Offset, 0), len(f.libraries))
	end := min(start+limit, len(f.libraries))
	return &app.LibraryPage{
		Items:      f.libraries[start:end],
		TotalCount: total,
		Limit:      limit,
		Offset:     start,
	}, nil
}

func (f *fakeLibraryService) GetLibrary(_ context.Context, _ *domain.Principal, id string) (*app.Library, error) {
	for i := range f.libraries {
		if f.libraries[i].ID == id {
			return &f.libraries[i], nil
		}
	}
	return nil, app.ErrNotFound
}

func (f *fakeLibraryService) BrowseFolder(_ context.Context, _ *domain.Principal, _ app.FolderBrowseFilter) (*app.FolderBrowseResult, error) {
	return &app.FolderBrowseResult{Entries: []app.FolderEntry{}}, nil
}

func (f *fakeLibraryService) ListSeries(_ context.Context, principal *domain.Principal, filter app.SeriesFilter) (*app.SeriesPage, error) {
	f.listSeriesCalls++
	f.lastPrincipal = principal
	f.lastSeriesFilter = filter
	var filtered []app.Series
	for _, s := range f.series {
		if len(filter.IDs) > 0 && !contains(filter.IDs, s.ID) {
			continue
		}
		if len(filter.LibraryIDs) > 0 && !contains(filter.LibraryIDs, s.LibraryID) {
			continue
		}
		if filter.Search != "" && !strings.Contains(strings.ToLower(s.Title), strings.ToLower(filter.Search)) {
			continue
		}
		if filter.Filter != nil && !f.evalFakeSeriesFilter(filter.Filter, s) {
			continue
		}
		filtered = append(filtered, s)
	}
	if filter.IncludeStandalones {
		for _, v := range f.volumes {
			if (v.SeriesID != nil && *v.SeriesID != "") || len(v.SeriesMemberships) > 0 || v.IsMissing {
				continue
			}
			if len(filter.IDs) > 0 && !contains(filter.IDs, v.ID) {
				continue
			}
			if len(filter.LibraryIDs) > 0 && !contains(filter.LibraryIDs, v.LibraryID) {
				continue
			}
			title := strings.TrimSpace(v.Title)
			if title == "" {
				name := v.SelectedAssetName
				if len(name) >= 4 && strings.EqualFold(name[len(name)-4:], ".cbz") {
					name = name[:len(name)-4]
				}
				switch {
				case name != "":
					title = name
				case v.Number != nil:
					title = fmt.Sprintf("Book %g", *v.Number)
				default:
					title = "Book 1"
				}
			}
			if filter.Search != "" && !strings.Contains(strings.ToLower(title), strings.ToLower(filter.Search)) {
				continue
			}
			var read, inProg bool
			if v.ReadProgress != nil {
				read = v.ReadProgress.Completed
				inProg = !v.ReadProgress.Completed
			}
			st := app.Series{
				ID:                v.ID,
				LibraryID:         v.LibraryID,
				Title:             title,
				TitleSort:         strings.ToLower(strings.Join(strings.Fields(title), " ")),
				Status:            "ENDED",
				Genres:            []string{},
				Tags:              []string{},
				CreatedAt:         v.CreatedAt,
				UpdatedAt:         v.UpdatedAt,
				Oneshot:           true,
				OneshotRead:       read,
				OneshotInProgress: inProg,
			}
			if filter.Filter != nil && !f.evalFakeSeriesFilter(filter.Filter, st) {
				continue
			}
			filtered = append(filtered, st)
		}
		sort.SliceStable(filtered, func(i, j int) bool {
			a, b := filtered[i], filtered[j]
			for _, sf := range filter.Sort {
				switch sf.Field {
				case "title_sort", "title":
					la, lb := strings.ToLower(a.TitleSort), strings.ToLower(b.TitleSort)
					if la != lb {
						if sf.Desc {
							return la > lb
						}
						return la < lb
					}
				case "created_at":
					if !a.CreatedAt.Equal(b.CreatedAt) {
						if sf.Desc {
							return a.CreatedAt.After(b.CreatedAt)
						}
						return a.CreatedAt.Before(b.CreatedAt)
					}
				case "updated_at":
					if !a.UpdatedAt.Equal(b.UpdatedAt) {
						if sf.Desc {
							return a.UpdatedAt.After(b.UpdatedAt)
						}
						return a.UpdatedAt.Before(b.UpdatedAt)
					}
				}
			}
			if len(filter.Sort) == 0 {
				la, lb := strings.ToLower(a.TitleSort), strings.ToLower(b.TitleSort)
				if la != lb {
					return la < lb
				}
			}
			return a.ID < b.ID
		})
	}
	total := int64(len(filtered))
	start := min(filter.Offset, len(filtered))
	end := min(start+filter.Limit, len(filtered))
	return &app.SeriesPage{
		Items:      filtered[start:end],
		TotalCount: total,
		Limit:      filter.Limit,
		Offset:     filter.Offset,
	}, nil
}

func (f *fakeLibraryService) GetSeries(_ context.Context, _ *domain.Principal, id string) (*app.Series, error) {
	for i := range f.series {
		if f.series[i].ID == id {
			return &f.series[i], nil
		}
	}
	return nil, app.ErrNotFound
}

func (f *fakeLibraryService) ListVolumes(_ context.Context, principal *domain.Principal, filter app.VolumeFilter) (*app.VolumePage, error) {
	f.listVolumesCalls++
	f.lastPrincipal = principal
	f.lastVolumeFilter = filter
	if f.listVolumesErr != nil {
		return nil, f.listVolumesErr
	}
	var filtered []app.Volume
	for _, v := range f.volumes {
		if len(filter.IDs) > 0 && !contains(filter.IDs, v.ID) {
			continue
		}
		if filter.SeriesID != "" {
			matched := false
			for _, m := range v.SeriesMemberships {
				if m.SeriesID == filter.SeriesID && (!filter.PrimaryMembershipOnly || m.IsPrimary) {
					matched = true
					break
				}
			}
			if !matched && len(v.SeriesMemberships) == 0 && v.SeriesID != nil && *v.SeriesID == filter.SeriesID {
				matched = true
			}
			if !matched {
				continue
			}
		}
		if filter.ExcludeMissing && v.IsMissing {
			continue
		}
		if filter.OnlyMissing && !v.IsMissing {
			continue
		}
		if len(filter.LibraryIDs) > 0 && !contains(filter.LibraryIDs, v.LibraryID) {
			continue
		}
		if filter.Search != "" && !strings.Contains(strings.ToLower(v.Title), strings.ToLower(filter.Search)) {
			continue
		}
		if filter.Filter != nil && !f.evalFakeVolumeFilter(filter.Filter, v) {
			continue
		}
		filtered = append(filtered, v)
	}
	total := int64(len(filtered))
	start := min(filter.Offset, len(filtered))
	end := min(start+filter.Limit, len(filtered))
	return &app.VolumePage{
		Items:      filtered[start:end],
		TotalCount: total,
		Limit:      filter.Limit,
		Offset:     filter.Offset,
	}, nil
}

func (f *fakeLibraryService) evalFakeSeriesFilter(expr *domain.FilterExpr, s app.Series) bool {
	if expr == nil {
		return true
	}
	switch expr.Kind {
	case domain.FilterExprAnd:
		for _, c := range expr.Children {
			if !f.evalFakeSeriesFilter(c, s) {
				return false
			}
		}
		return true
	case domain.FilterExprOr:
		for _, c := range expr.Children {
			if f.evalFakeSeriesFilter(c, s) {
				return true
			}
		}
		return false
	case domain.FilterExprNot:
		return !f.evalFakeSeriesFilter(expr.Not, s)
	case domain.FilterExprLeaf:
		l := expr.Leaf
		switch l.Field {
		case domain.FieldID:
			return evalFakeIDOp(l.Op, s.ID, l.Value)
		case domain.FieldLibraryID:
			return evalFakeIDOp(l.Op, s.LibraryID, l.Value)
		case domain.FieldStatus:
			return evalFakeEnumOp(l.Op, s.Status, string(l.Value.SeriesStatus), seriesStatusesToStrings(l.Value.SeriesStatuses))
		case domain.FieldGenre:
			return evalFakeArrayOp(l.Op, s.Genres, l.Value)
		case domain.FieldTag:
			return evalFakeArrayOp(l.Op, s.Tags, l.Value)
		case domain.FieldReadStatus:
			var st domain.ReadStatus
			if s.Oneshot {
				switch {
				case s.OneshotRead:
					st = domain.ReadStatusRead
				case s.OneshotInProgress:
					st = domain.ReadStatusInProgress
				default:
					st = domain.ReadStatusUnread
				}
			} else {
				c := f.counts[s.ID]
				switch {
				case c.Total > 0 && c.Read == c.Total:
					st = domain.ReadStatusRead
				case c.Read == 0 && c.InProgress == 0:
					st = domain.ReadStatusUnread
				default:
					st = domain.ReadStatusInProgress
				}
			}
			return evalFakeEnumOp(l.Op, string(st), string(l.Value.ReadStatus), readStatusesToStrings(l.Value.ReadStatuses))
		default:
			return false
		}
	default:
		return false
	}
}

func (f *fakeLibraryService) evalFakeVolumeFilter(expr *domain.FilterExpr, v app.Volume) bool {
	if expr == nil {
		return true
	}
	switch expr.Kind {
	case domain.FilterExprAnd:
		for _, c := range expr.Children {
			if !f.evalFakeVolumeFilter(c, v) {
				return false
			}
		}
		return true
	case domain.FilterExprOr:
		for _, c := range expr.Children {
			if f.evalFakeVolumeFilter(c, v) {
				return true
			}
		}
		return false
	case domain.FilterExprNot:
		return !f.evalFakeVolumeFilter(expr.Not, v)
	case domain.FilterExprLeaf:
		l := expr.Leaf
		switch l.Field {
		case domain.FieldID:
			return evalFakeIDOp(l.Op, v.ID, l.Value)
		case domain.FieldLibraryID:
			return evalFakeIDOp(l.Op, v.LibraryID, l.Value)
		case domain.FieldMissing:
			if l.Op == domain.OpNe {
				return v.IsMissing != l.Value.Bool
			}
			return v.IsMissing == l.Value.Bool
		case domain.FieldStandalone:
			st := (v.SeriesID == nil || *v.SeriesID == "") && len(v.SeriesMemberships) == 0
			if l.Op == domain.OpNe {
				return st != l.Value.Bool
			}
			return st == l.Value.Bool
		case domain.FieldPrimarySeriesID:
			var primaryID string
			for _, m := range v.SeriesMemberships {
				if m.IsPrimary {
					primaryID = m.SeriesID
					break
				}
			}
			if primaryID == "" && len(v.SeriesMemberships) == 0 && v.SeriesID != nil {
				primaryID = *v.SeriesID
			}
			if primaryID == "" {
				return l.Op == domain.OpNe || l.Op == domain.OpNotIn
			}
			return evalFakeIDOp(l.Op, primaryID, l.Value)
		case domain.FieldReadStatus:
			st := domain.ReadStatusUnread
			if v.ReadProgress != nil {
				if v.ReadProgress.Completed {
					st = domain.ReadStatusRead
				} else {
					st = domain.ReadStatusInProgress
				}
			}
			return evalFakeEnumOp(l.Op, string(st), string(l.Value.ReadStatus), readStatusesToStrings(l.Value.ReadStatuses))
		default:
			return false
		}
	default:
		return false
	}
}

func evalFakeIDOp(op domain.QueryOp, actual string, v domain.FilterValue) bool {
	switch op {
	case domain.OpEq:
		return actual == v.ID
	case domain.OpNe:
		return actual != v.ID
	case domain.OpIn:
		return slices.Contains(v.IDs, actual)
	case domain.OpNotIn:
		return !slices.Contains(v.IDs, actual)
	default:
		return false
	}
}

func evalFakeEnumOp(op domain.QueryOp, actual, scalar string, list []string) bool {
	switch op {
	case domain.OpEq:
		return actual == scalar
	case domain.OpNe:
		return actual != scalar
	case domain.OpIn:
		return slices.Contains(list, actual)
	case domain.OpNotIn:
		return !slices.Contains(list, actual)
	default:
		return false
	}
}

func evalFakeArrayOp(op domain.QueryOp, actual []string, v domain.FilterValue) bool {
	switch op {
	case domain.OpEq:
		return slices.Contains(actual, v.String)
	case domain.OpNe:
		return !slices.Contains(actual, v.String)
	case domain.OpIn:
		return slices.ContainsFunc(v.Strings, func(s string) bool { return slices.Contains(actual, s) })
	case domain.OpNotIn:
		return !slices.ContainsFunc(v.Strings, func(s string) bool { return slices.Contains(actual, s) })
	default:
		return false
	}
}

func seriesStatusesToStrings(in []domain.SeriesStatus) []string {
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = string(s)
	}
	return out
}

func readStatusesToStrings(in []domain.ReadStatus) []string {
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = string(s)
	}
	return out
}

func (f *fakeLibraryService) GetVolume(_ context.Context, _ *domain.Principal, id string) (*app.Volume, error) {
	for i := range f.volumes {
		if f.volumes[i].ID == id {
			return &f.volumes[i], nil
		}
	}
	return nil, app.ErrNotFound
}

func (f *fakeLibraryService) CountSeriesVolumes(_ context.Context, _ *domain.Principal, seriesIDs []string) (map[string]app.SeriesBookCounts, error) {
	f.lastSeriesIDsCall = seriesIDs
	out := make(map[string]app.SeriesBookCounts, len(seriesIDs))
	for _, id := range seriesIDs {
		out[id] = f.counts[id]
	}
	return out, nil
}

func (f *fakeLibraryService) ScanLibrary(_ context.Context, _ *domain.Principal, _ string) (string, error) {
	return "job-1", nil
}

type fakeCurationService struct {
	lastKind       domain.ItemType
	lastID         string
	data           []byte
	err            error
	seriesNotFound bool
}

func (f *fakeCurationService) GetCover(_ context.Context, _ *domain.Principal, kind domain.ItemType, targetID string) (*app.CoverRendition, error) {
	f.lastKind = kind
	f.lastID = targetID
	if f.seriesNotFound && kind == domain.ItemTypeSeries {
		return nil, app.ErrNotFound
	}
	if f.err != nil {
		return nil, f.err
	}
	return &app.CoverRendition{
		TargetID:    targetID,
		ContentType: "image/jpeg",
		Data:        f.data,
		ETag:        `"etag-` + targetID + `"`,
	}, nil
}
func (f *fakeCurationService) HidePage(context.Context, *domain.Principal, app.HidePageRequest) error {
	return nil
}
func (f *fakeCurationService) StageTrash(context.Context, *domain.Principal, app.StageTrashRequest) error {
	return nil
}
func (f *fakeCurationService) ListTrash(context.Context, *domain.Principal) ([]app.TrashItem, error) {
	return nil, nil
}
func (f *fakeCurationService) RestoreTrash(context.Context, *domain.Principal, string) error {
	return nil
}
func (f *fakeCurationService) PurgeTrash(context.Context, *domain.Principal, app.PurgeTrashRequest) (string, error) {
	return "", nil
}

type fakePageService struct {
	pages       map[string][]app.PageEntry
	pageBytes   map[string][]byte
	pageType    map[string]string
	pageDims    map[string][2]int
	files       map[string][]byte
	fileNames   map[string]string
	listErr     error
	openErr     error
	openFileErr error
	lastConvert string
	lastBookID  string
	lastPageNum int
	lastIFNM    string
}

type fakeReadSeekCloser struct {
	*bytes.Reader
}

func (fakeReadSeekCloser) Close() error { return nil }

func (f *fakePageService) OpenVolumeFile(_ context.Context, _ *domain.Principal, volumeID string) (*app.FileStream, error) {
	f.lastBookID = volumeID
	if f.openFileErr != nil {
		return nil, f.openFileErr
	}
	data, ok := f.files[volumeID]
	if !ok {
		return nil, app.ErrNotFound
	}
	name := f.fileNames[volumeID]
	if name == "" {
		name = volumeID + ".cbz"
	}
	return &app.FileStream{
		AssetID:   "ast-" + volumeID,
		FileName:  name,
		MediaType: "application/zip",
		SizeBytes: int64(len(data)),
		ModTime:   time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC),
		ETag:      `"` + volumeID + `-file"`,
		Content:   fakeReadSeekCloser{bytes.NewReader(data)},
	}, nil
}

func (f *fakePageService) ListVolumePages(_ context.Context, _ *domain.Principal, volumeID string) ([]app.PageEntry, error) {
	f.lastBookID = volumeID
	if f.listErr != nil {
		return nil, f.listErr
	}
	entries, ok := f.pages[volumeID]
	if !ok {
		return nil, app.ErrNotFound
	}
	return entries, nil
}

func (f *fakePageService) OpenVolumePage(_ context.Context, _ *domain.Principal, volumeID string, pageNumber int, opts app.PageReadOptions) (*app.PageStream, error) {
	f.lastBookID = volumeID
	f.lastPageNum = pageNumber
	f.lastConvert = opts.Convert
	f.lastIFNM = opts.IfNoneMatch
	if f.openErr != nil {
		return nil, f.openErr
	}
	entries, ok := f.pages[volumeID]
	if !ok || pageNumber < 1 || pageNumber > len(entries) {
		return nil, app.ErrNotFound
	}
	key := volumeID + ":" + strconv.Itoa(pageNumber)
	etag := `"` + volumeID + `-p` + strconv.Itoa(pageNumber) + `"`
	if opts.Convert != "" {
		etag = `"` + volumeID + `-p` + strconv.Itoa(pageNumber) + `-` + opts.Convert + `"`
	}
	if opts.IfNoneMatch == etag {
		return &app.PageStream{
			AssetID:     "ast-" + volumeID,
			PageNumber:  pageNumber,
			ETag:        etag,
			NotModified: true,
		}, nil
	}
	entry := entries[pageNumber-1]
	data := f.pageBytes[key]
	mt := entry.MediaType
	if override := f.pageType[key]; override != "" {
		mt = override
	}
	if opts.Convert == "png" && mt != "image/png" {
		mt = "image/png"
		data = []byte("converted-png-bytes")
	}
	w, h := entry.Width, entry.Height
	if dims, hasDims := f.pageDims[key]; hasDims {
		dw, dh := dims[0], dims[1]
		w, h = &dw, &dh
	}
	return &app.PageStream{
		AssetID:    "ast-" + volumeID,
		PageNumber: pageNumber,
		FileName:   entry.FileName,
		MediaType:  mt,
		Width:      w,
		Height:     h,
		SizeBytes:  int64(len(data)),
		ETag:       etag,
		Converted:  opts.Convert == "png" && entry.MediaType != "image/png",
		Body:       io.NopCloser(bytes.NewReader(data)),
	}, nil
}

type fakeKomgaSessionSvc struct {
	calls int
	token string
}

func (f *fakeKomgaSessionSvc) CreateKomgaSession(_ context.Context, _ *domain.Principal, _ bool) (*app.KomgaSessionResult, error) {
	f.calls++
	return &app.KomgaSessionResult{
		Token:     f.token,
		ExpiresAt: time.Now().UTC().Add(time.Hour),
	}, nil
}

func (f *fakeKomgaSessionSvc) EnsureKomgaSession(ctx context.Context, p *domain.Principal, _ string) (*app.KomgaSessionResult, error) {
	return f.CreateKomgaSession(ctx, p, false)
}

type staticBasicAuth struct {
	principal *domain.Principal
}

func (a *staticBasicAuth) Name() string                { return "test-basic" }
func (a *staticBasicAuth) Tier() module.CredentialTier { return module.CredentialTierExplicit }
func (a *staticBasicAuth) Authenticate(r *http.Request) (module.AuthResult, error) {
	hdr := r.Header.Get("Authorization")
	if !strings.HasPrefix(hdr, "Basic ") {
		return module.AuthPass(), nil
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(hdr, "Basic "))
	if err != nil || string(raw) != "reader:secret" {
		return module.AuthResult{Handled: true}, app.ErrUnauthorized
	}
	return module.AuthSuccess(a.principal), nil
}

func contains(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func readerPrincipal() *domain.Principal {
	var readerRole domain.Role
	for _, r := range domain.BuiltInRoles() {
		if r.Name == "Reader" {
			readerRole = r
			break
		}
	}
	p := domain.NewPrincipal(
		domain.User{ID: "u-reader", Username: "reader"},
		[]domain.Role{readerRole},
		domain.CredentialKindPassword,
		"cred-reader",
		nil,
	)
	p.CredentialHashDigest = "digest-reader"
	return p
}

func newTestServer(t *testing.T, baseURL string, lib *fakeLibraryService, cur *fakeCurationService, ks *fakeKomgaSessionSvc) *api.Server {
	t.Helper()
	reg := module.NewRegistry()
	_ = reg.Register(api.NewSystemModule())
	svcs := &app.Services{
		Library:      lib,
		Curation:     cur,
		KomgaSession: ks,
	}
	_ = reg.Register(komga.NewModule(svcs, komga.Options{
		Authenticators: []module.Authenticator{&staticBasicAuth{principal: readerPrincipal()}},
	}))
	cfg := &config.Config{
		Host:    "127.0.0.1",
		Port:    0,
		BaseURL: baseURL,
	}
	srv, err := api.NewServer(api.ServerOptions{
		Config:   cfg,
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return srv
}

func basicHeader() string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte("reader:secret"))
}

func seedFixture() (*fakeLibraryService, *fakeCurationService, *fakeKomgaSessionSvc) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	serID := "ser-1"
	num1 := 1.0
	lib := &fakeLibraryService{
		libraries: []app.Library{{ID: "lib-1", Name: "Manga", State: "ONLINE", CreatedAt: now}},
		series: []app.Series{
			{
				ID:        "ser-1",
				LibraryID: "lib-1",
				Title:     "One-Punch Man",
				TitleSort: "One-Punch Man",
				Status:    "ONGOING",
				Genres:    []string{"Action"},
				Tags:      []string{},
				CreatedAt: now,
				UpdatedAt: now,
			},
			{
				ID:        "ser-2",
				LibraryID: "lib-2",
				Title:     "Naruto",
				TitleSort: "Naruto",
				Status:    "ENDED",
				Genres:    []string{},
				Tags:      []string{},
				CreatedAt: now,
				UpdatedAt: now,
			},
		},
		volumes: []app.Volume{
			{
				ID:                    "vol-1",
				LibraryID:             "lib-1",
				SeriesID:              &serID,
				Number:                &num1,
				NumberSort:            1,
				Title:                 "",
				PageCount:             191,
				AssetCount:            1,
				IsMissing:             false,
				SelectedAssetFileSize: 231357694,
				SelectedAssetFormat:   "CBZ",
				SelectedAssetName:     "One-Punch Man v01.cbz",
				CreatedAt:             now,
				UpdatedAt:             now,
			},
			{
				ID:         "vol-standalone",
				LibraryID:  "lib-1",
				SeriesID:   nil,
				NumberSort: 1,
				Title:      "Oneshot Story",
				PageCount:  42,
				AssetCount: 1,
				IsMissing:  false,
				CreatedAt:  now,
				UpdatedAt:  now,
			},
			{
				ID:         "vol-missing",
				LibraryID:  "lib-1",
				SeriesID:   &serID,
				NumberSort: 99,
				Title:      "Missing Vol",
				PageCount:  0,
				AssetCount: 0,
				IsMissing:  true,
				CreatedAt:  now,
				UpdatedAt:  now,
			},
		},
		counts: map[string]app.SeriesBookCounts{
			"ser-1": {Total: 1, Read: 0, Unread: 1, InProgress: 0},
			"ser-2": {Total: 3, Read: 1, Unread: 2, InProgress: 0},
		},
	}
	cur := &fakeCurationService{data: []byte{0xFF, 0xD8, 0xFF, 0xE0}}
	ks := &fakeKomgaSessionSvc{token: "komga-tok-123"}
	return lib, cur, ks
}

func TestKomgaAuth_UnauthenticatedReturns401WithBasicChallenge(t *testing.T) {
	lib, cur, ks := seedFixture()
	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	cases := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/komga/api/v1/libraries"},
		{http.MethodPost, "/komga/api/v1/series/list"},
		{http.MethodGet, "/komga/api/v1/series/ser-1/books"},
		{http.MethodPost, "/komga/api/v1/books/list"},
		{http.MethodGet, "/komga/api/v1/series/ser-1/thumbnail"},
		{http.MethodGet, "/komga/api/v1/books/vol-1/pages"},
		{http.MethodGet, "/komga/api/v1/books/vol-1/pages/1"},
		{http.MethodGet, "/komga/api/v1/books/vol-1/thumbnail"},
		{http.MethodGet, "/komga/api/v2/series/ser-1/read-progress/tachiyomi"},
		{http.MethodPut, "/komga/api/v2/series/ser-1/read-progress/tachiyomi"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s status = %d, want 401", tc.method, tc.path, rec.Code)
		}
		if !strings.HasPrefix(rec.Header().Get("WWW-Authenticate"), "Basic") {
			t.Errorf("%s %s missing Basic challenge: %q", tc.method, tc.path, rec.Header().Get("WWW-Authenticate"))
		}
	}
}

func TestKomgaLibrariesCompanionAndUnknown404(t *testing.T) {
	lib, cur, ks := seedFixture()
	srv := newTestServer(t, "https://books.example.com/comics", lib, cur, ks)
	h := srv.Handler()

	req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /komga/api/v1/libraries = %d, body=%s", rec.Code, rec.Body.String())
	}
	var libs []komga.LibraryDto
	if err := json.Unmarshal(rec.Body.Bytes(), &libs); err != nil {
		t.Fatalf("unmarshal libraries: %v", err)
	}
	if len(libs) != 1 || libs[0].ID != "lib-1" || libs[0].Name != "Manga" {
		t.Fatalf("unexpected libraries payload: %+v", libs)
	}
	if ks.calls != 1 {
		t.Errorf("CreateKomgaSession calls = %d, want 1", ks.calls)
	}
	var sessCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == app.KomgaSessionCookieName {
			sessCookie = c
		}
	}
	if sessCookie == nil {
		t.Fatal("expected KOMGA-SESSION cookie on Basic auth")
	}
	if sessCookie.Path != "/comics/komga" || !sessCookie.HttpOnly || !sessCookie.Secure || sessCookie.SameSite != http.SameSiteLaxMode {
		t.Errorf("unexpected cookie attributes: %+v", sessCookie)
	}

	for _, emptyArrPath := range []string{"/komga/api/v1/genres", "/komga/api/v1/tags", "/komga/api/v1/publishers", "/komga/api/v1/authors"} {
		r := httptest.NewRequest(http.MethodGet, emptyArrPath, nil)
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != "[]" {
			t.Errorf("GET %s = (%d, %q), want (200, [])", emptyArrPath, w.Code, w.Body.String())
		}
	}

	for _, emptyPagePath := range []string{"/komga/api/v1/collections?unpaged=true", "/komga/api/v1/readlists?page=0"} {
		r := httptest.NewRequest(http.MethodGet, emptyPagePath, nil)
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200", emptyPagePath, w.Code)
		}
		var page komga.SpringPage[json.RawMessage]
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatalf("unmarshal %s: %v", emptyPagePath, err)
		}
		if !page.Empty || page.TotalElements != 0 || !page.Last {
			t.Errorf("GET %s unexpected page: %+v", emptyPagePath, page)
		}
	}

	// Unknown route under /komga returns JSON 404.
	r404 := httptest.NewRequest(http.MethodGet, "/komga/api/v1/does-not-exist", nil)
	r404.Header.Set("Authorization", basicHeader())
	w404 := httptest.NewRecorder()
	h.ServeHTTP(w404, r404)
	if w404.Code != http.StatusNotFound || !strings.Contains(w404.Header().Get("Content-Type"), "application/json") {
		t.Errorf("unknown /komga path = (%d, %q), want (404, application/json)", w404.Code, w404.Header().Get("Content-Type"))
	}
}

func TestKomgaSeriesAndBooksList_ContractAndRequiredFields(t *testing.T) {
	lib, cur, ks := seedFixture()
	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	// Untagged condition + Lucene-escaped search term.
	body := `{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}},{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1"}}]}]},"fullTextSearch":"One\\-Punch"}`
	req := httptest.NewRequest(http.MethodPost, "/komga/api/v1/series/list?page=0&size=20&sort=metadata.titleSort,asc", strings.NewReader(body))
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /komga/api/v1/series/list = %d, body=%s", rec.Code, rec.Body.String())
	}

	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("unmarshal series page: %v", err)
	}
	content := raw["content"].([]any)
	if len(content) != 1 {
		t.Fatalf("expected 1 series, got %d (filter=%+v)", len(content), lib.lastSeriesFilter)
	}
	s := content[0].(map[string]any)
	for _, key := range []string{"booksCount", "booksReadCount", "booksUnreadCount", "booksInProgressCount", "fileLastModified", "metadata", "booksMetadata"} {
		if _, ok := s[key]; !ok {
			t.Errorf("SeriesDto missing required field %q", key)
		}
	}
	meta := s["metadata"].(map[string]any)
	for _, key := range []string{"titleLock", "summaryLock", "readingDirectionLock", "publisherLock", "ageRatingLock", "languageLock", "genresLock", "tagsLock", "ageRating", "totalBookCount"} {
		if _, ok := meta[key]; !ok {
			t.Errorf("SeriesMetadataDto missing required field %q", key)
		}
	}
	if meta["summary"] != "" || meta["publisher"] != "" || meta["language"] != "" {
		t.Errorf("expected non-null empty strings in SeriesMetadataDto, got summary=%v publisher=%v language=%v", meta["summary"], meta["publisher"], meta["language"])
	}
	if meta["ageRating"] != nil {
		t.Errorf("expected explicit null ageRating, got %v", meta["ageRating"])
	}

	// size=0 count query (Komelia behavior).
	reqZero := httptest.NewRequest(http.MethodPost, "/komga/api/v1/series/list?size=0", strings.NewReader(`{}`))
	reqZero.Header.Set("Authorization", basicHeader())
	recZero := httptest.NewRecorder()
	h.ServeHTTP(recZero, reqZero)
	var zeroPage komga.SpringPage[komga.SeriesDto]
	if err := json.Unmarshal(recZero.Body.Bytes(), &zeroPage); err != nil {
		t.Fatalf("unmarshal zero page: %v", err)
	}
	if zeroPage.TotalElements != 3 || len(zeroPage.Content) != 0 || zeroPage.Size != 0 || !zeroPage.Last {
		t.Errorf("unexpected size=0 response: %+v", zeroPage)
	}

	// Tagged condition with deleted=isTrue on books/list returns only missing volume.
	delBody := `{"condition":{"type":"allOf","conditions":[{"type":"deleted","operator":{"operator":"isTrue"}}]}}`
	reqDel := httptest.NewRequest(http.MethodPost, "/komga/api/v1/books/list", strings.NewReader(delBody))
	reqDel.Header.Set("Authorization", basicHeader())
	recDel := httptest.NewRecorder()
	h.ServeHTTP(recDel, reqDel)
	var delPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recDel.Body.Bytes(), &delPage); err != nil {
		t.Fatalf("unmarshal deleted books: %v", err)
	}
	if len(delPage.Content) != 1 || !delPage.Content[0].Deleted || delPage.Content[0].Media.Status != "UNKNOWN" || delPage.Content[0].Media.PagesCount != 0 {
		t.Errorf("unexpected deleted books response: %+v", delPage.Content)
	}

	// Default books/list excludes missing volume and projects standalone oneshot + non-empty fallback title.
	reqBooks := httptest.NewRequest(http.MethodPost, "/komga/api/v1/books/list?unpaged=true", strings.NewReader(`{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}`))
	reqBooks.Header.Set("Authorization", basicHeader())
	recBooks := httptest.NewRecorder()
	h.ServeHTTP(recBooks, reqBooks)
	var booksPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recBooks.Body.Bytes(), &booksPage); err != nil {
		t.Fatalf("unmarshal books: %v", err)
	}
	if len(booksPage.Content) != 2 || !booksPage.Pageable.Unpaged {
		t.Fatalf("unexpected books page: len=%d unpaged=%v", len(booksPage.Content), booksPage.Pageable.Unpaged)
	}
	if booksPage.Content[0].Metadata.Title == "" || booksPage.Content[0].SizeBytes != 231357694 {
		t.Errorf("unexpected first book DTO: %+v", booksPage.Content[0])
	}
	if !booksPage.Content[1].Oneshot || booksPage.Content[1].SeriesID != "vol-standalone" {
		t.Errorf("expected standalone oneshot projection, got: %+v", booksPage.Content[1])
	}
}

func TestKomgaThumbnailsAndDisabledModule(t *testing.T) {
	lib, cur, ks := seedFixture()
	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/thumbnail", nil)
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "image/jpeg" || rec.Header().Get("Cache-Control") != "private, no-cache" || !bytes.Equal(rec.Body.Bytes(), cur.data) {
		t.Fatalf("series thumbnail mismatch: code=%d ct=%q cc=%q etag=%q", rec.Code, rec.Header().Get("Content-Type"), rec.Header().Get("Cache-Control"), rec.Header().Get("ETag"))
	}
	if cur.lastKind != domain.ItemTypeSeries || cur.lastID != "ser-1" {
		t.Errorf("unexpected cover lookup: kind=%s id=%s", cur.lastKind, cur.lastID)
	}

	reqBook := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/thumbnail", nil)
	reqBook.Header.Set("Authorization", basicHeader())
	recBook := httptest.NewRecorder()
	h.ServeHTTP(recBook, reqBook)
	if recBook.Code != http.StatusOK || cur.lastKind != domain.ItemTypeVolume || cur.lastID != "vol-1" {
		t.Errorf("book thumbnail mismatch: code=%d kind=%s id=%s", recBook.Code, cur.lastKind, cur.lastID)
	}

	// Disabled komga module removes its routes (404 when authenticated via core authenticator).
	regOff := module.NewRegistry()
	_ = regOff.Register(api.NewSystemModule())
	_ = regOff.Register(komga.NewModule(&app.Services{Library: lib, Curation: cur, KomgaSession: ks}, komga.Options{}))
	srvOff, err := api.NewServer(api.ServerOptions{
		Config: &config.Config{
			Host:            "127.0.0.1",
			Port:            0,
			BaseURL:         "http://localhost:8080",
			DisabledModules: []string{"komga"},
		},
		Registry:       regOff,
		Authenticators: []module.Authenticator{&staticBasicAuth{principal: readerPrincipal()}},
	})
	if err != nil {
		t.Fatalf("NewServer(disabled): %v", err)
	}
	reqOff := httptest.NewRequest(http.MethodGet, "/komga/api/v1/libraries", nil)
	reqOff.Header.Set("Authorization", basicHeader())
	recOff := httptest.NewRecorder()
	srvOff.Handler().ServeHTTP(recOff, reqOff)
	if recOff.Code != http.StatusNotFound {
		t.Errorf("disabled komga module status = %d, want 404", recOff.Code)
	}
}

func TestKomgaSeriesBooks_ContractFilteringAndCap(t *testing.T) {
	lib, cur, ks := seedFixture()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	ser1 := "ser-1"
	pos1, pos2, pos4 := 1.0, 2.0, 4.0
	num1, num2, num4 := 1.0, 2.0, 4.0
	lib.volumes = []app.Volume{
		{
			ID:                    "vol-1",
			LibraryID:             "lib-1",
			SeriesID:              &ser1,
			SeriesMemberships:     []app.SeriesMembership{{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos1}},
			Number:                &num1,
			NumberSort:            1,
			PageCount:             191,
			AssetCount:            1,
			SelectedAssetFileSize: 1000,
			SelectedAssetFormat:   "CBZ",
			SelectedAssetName:     "One-Punch Man v01.cbz",
			CreatedAt:             now,
			UpdatedAt:             now,
		},
		{
			ID:        "vol-2",
			LibraryID: "lib-1",
			SeriesID:  &ser1,
			SeriesMemberships: []app.SeriesMembership{
				{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos2},
				{SeriesID: "ser-2", IsPrimary: false, Kind: "SUB_SERIES", Position: &pos4},
			},
			Number:                &num2,
			NumberSort:            2,
			PageCount:             186,
			AssetCount:            1,
			SelectedAssetFileSize: 2000,
			SelectedAssetFormat:   "CBZ",
			SelectedAssetName:     "One-Punch Man v02.cbz",
			CreatedAt:             now,
			UpdatedAt:             now,
		},
		{
			ID:                    "vol-4",
			LibraryID:             "lib-1",
			SeriesID:              &ser1,
			SeriesMemberships:     []app.SeriesMembership{{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos4}},
			Number:                &num4,
			NumberSort:            4,
			PageCount:             199,
			AssetCount:            1,
			SelectedAssetFileSize: 4000,
			SelectedAssetFormat:   "CBZ",
			SelectedAssetName:     "One-Punch Man v04.cbz",
			CreatedAt:             now,
			UpdatedAt:             now,
		},
		{
			ID:                "vol-missing",
			LibraryID:         "lib-1",
			SeriesID:          &ser1,
			SeriesMemberships: []app.SeriesMembership{{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos4}},
			NumberSort:        99,
			Title:             "Missing Vol",
			IsMissing:         true,
			CreatedAt:         now,
			UpdatedAt:         now,
		},
	}

	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	// Mihon chapter-list request shape: unpaged=true&media_status=READY&deleted=false.
	req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/books?unpaged=true&media_status=READY&deleted=false", nil)
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET series books = %d, body=%s", rec.Code, rec.Body.String())
	}
	if !lib.lastVolumeFilter.PrimaryMembershipOnly || !lib.lastVolumeFilter.ExcludeMissing || lib.lastVolumeFilter.SeriesID != "ser-1" {
		t.Fatalf("unexpected volume filter passed to service: %+v", lib.lastVolumeFilter)
	}

	var page komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("unmarshal series books: %v", err)
	}
	if !page.Pageable.Unpaged || page.Pageable.Paged || !page.First || !page.Last || page.TotalElements != 3 || page.NumberOfElements != 3 || page.Size != 3 || page.TotalPages != 1 {
		t.Fatalf("unexpected unpaged envelope: %+v", page)
	}
	wantNums := []string{"1", "2", "4"}
	for i, want := range wantNums {
		b := page.Content[i]
		if b.SeriesID != "ser-1" || b.SeriesTitle != "One-Punch Man" || b.Metadata.Number != want || b.Deleted || b.Media.Status != "READY" || b.Oneshot {
			t.Errorf("book[%d] mismatch: %+v", i, b)
		}
	}

	// Verify required fields and explicit null readProgress.
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("unmarshal raw: %v", err)
	}
	firstBook := raw["content"].([]any)[0].(map[string]any)
	for _, key := range []string{"id", "seriesId", "seriesTitle", "number", "sizeBytes", "media", "metadata", "readProgress", "deleted", "oneshot"} {
		if _, ok := firstBook[key]; !ok {
			t.Errorf("BookDto missing required field %q", key)
		}
	}
	if firstBook["readProgress"] != nil {
		t.Errorf("expected explicit null readProgress, got %v", firstBook["readProgress"])
	}

	// Secondary membership series returns empty page.
	reqSec := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-2/books?unpaged=true&media_status=READY&deleted=false", nil)
	reqSec.Header.Set("Authorization", basicHeader())
	recSec := httptest.NewRecorder()
	h.ServeHTTP(recSec, reqSec)
	var secPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recSec.Body.Bytes(), &secPage); err != nil {
		t.Fatalf("unmarshal secondary series books: %v", err)
	}
	if recSec.Code != http.StatusOK || !secPage.Empty || secPage.TotalElements != 0 || !secPage.Last {
		t.Fatalf("expected empty page for secondary-only series, got code=%d page=%+v", recSec.Code, secPage)
	}

	// Missing series returns JSON 404.
	req404 := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/does-not-exist/books", nil)
	req404.Header.Set("Authorization", basicHeader())
	rec404 := httptest.NewRecorder()
	h.ServeHTTP(rec404, req404)
	if rec404.Code != http.StatusNotFound || !strings.Contains(rec404.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("missing series books = (%d, %q), want (404, application/json)", rec404.Code, rec404.Header().Get("Content-Type"))
	}

	// Filter combinations for media_status and deleted.
	cases := []struct {
		query         string
		wantTotal     int64
		wantOnlyMiss  bool
		wantExclMiss  bool
		wantExclRestr bool
		skipFilterChk bool
	}{
		{"deleted=true", 1, true, false, false, false},
		{"media_status=UNKNOWN", 1, true, false, false, false},
		{"media_status=UNKNOWN&deleted=true", 1, true, false, false, false},
		{"media_status=READY&deleted=true", 0, false, false, false, true},
		{"media_status=UNKNOWN&deleted=false", 0, false, false, false, true},
		{"media_status=ERROR", 0, false, false, false, true},
		{"media_status=READY,UNKNOWN", 4, false, false, true, false},
		{"media_status=READY", 3, false, true, false, false},
		{"", 3, false, true, false, false},
	}
	for _, tc := range cases {
		lib.lastVolumeFilter = app.VolumeFilter{}
		target := "/komga/api/v1/series/ser-1/books"
		if tc.query != "" {
			target += "?" + tc.query
		}
		r := httptest.NewRequest(http.MethodGet, target, nil)
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Errorf("GET %s = %d", target, w.Code)
			continue
		}
		var pg komga.SpringPage[komga.BookDto]
		if err := json.Unmarshal(w.Body.Bytes(), &pg); err != nil {
			t.Errorf("unmarshal %s: %v", target, err)
			continue
		}
		if pg.TotalElements != tc.wantTotal {
			t.Errorf("GET %s totalElements=%d, want %d", target, pg.TotalElements, tc.wantTotal)
		}
		if !tc.skipFilterChk {
			f := lib.lastVolumeFilter
			if f.OnlyMissing != tc.wantOnlyMiss || f.ExcludeMissing != tc.wantExclMiss || f.ExcludeRestrictedOnly != tc.wantExclRestr {
				t.Errorf("GET %s filter=%+v, want onlyMiss=%v exclMiss=%v exclRestr=%v", target, f, tc.wantOnlyMiss, tc.wantExclMiss, tc.wantExclRestr)
			}
		}
	}

	// size=0 count query.
	reqZero := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/books?size=0&media_status=READY&deleted=false", nil)
	reqZero.Header.Set("Authorization", basicHeader())
	recZero := httptest.NewRecorder()
	h.ServeHTTP(recZero, reqZero)
	var zeroPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recZero.Body.Bytes(), &zeroPage); err != nil {
		t.Fatalf("unmarshal zero page: %v", err)
	}
	if zeroPage.TotalElements != 3 || len(zeroPage.Content) != 0 || zeroPage.Size != 0 || !zeroPage.Last {
		t.Errorf("unexpected size=0 page: %+v", zeroPage)
	}

	// Listing cap: > MaxLibraryPageLimit with unpaged=true is bounded and sets last=false.
	const totalCapTest = app.MaxLibraryPageLimit + 5
	capped := make([]app.Volume, totalCapTest)
	for i := range capped {
		pos := float64(i + 1)
		capped[i] = app.Volume{
			ID:                fmt.Sprintf("vol-%03d", i+1),
			LibraryID:         "lib-1",
			SeriesID:          &ser1,
			SeriesMemberships: []app.SeriesMembership{{SeriesID: "ser-1", IsPrimary: true, Kind: "SERIES", Position: &pos}},
			Number:            &pos,
			NumberSort:        pos,
			PageCount:         10,
			AssetCount:        1,
			CreatedAt:         now,
			UpdatedAt:         now,
		}
	}
	lib.volumes = capped
	reqCap := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/books?unpaged=true&media_status=READY&deleted=false", nil)
	reqCap.Header.Set("Authorization", basicHeader())
	recCap := httptest.NewRecorder()
	h.ServeHTTP(recCap, reqCap)
	var capPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(recCap.Body.Bytes(), &capPage); err != nil {
		t.Fatalf("unmarshal cap page: %v", err)
	}
	if len(capPage.Content) != app.MaxLibraryPageLimit || capPage.Size != app.MaxLibraryPageLimit || capPage.NumberOfElements != app.MaxLibraryPageLimit || capPage.TotalElements != totalCapTest || !capPage.First || capPage.Last || !capPage.Pageable.Unpaged {
		t.Fatalf("unexpected capped unpaged envelope: len=%d size=%d noe=%d total=%d first=%v last=%v unpaged=%v",
			len(capPage.Content), capPage.Size, capPage.NumberOfElements, capPage.TotalElements, capPage.First, capPage.Last, capPage.Pageable.Unpaged)
	}
}

func TestKomgaPagesManifestAndDelivery(t *testing.T) {
	w1, h1 := 800, 1200
	w2, h2 := 640, 960
	pageSvc := &fakePageService{
		pages: map[string][]app.PageEntry{
			"vol-1": {
				{Number: 1, FileName: "001.jpg", MediaType: "image/jpeg", Width: &w1, Height: &h1, SizeBytes: 1536},
				{Number: 2, FileName: "002.png", MediaType: "image/png", Width: &w2, Height: &h2, SizeBytes: 2048},
				{Number: 3, FileName: "003.jxl", MediaType: "image/jxl", Width: nil, Height: nil, SizeBytes: 512},
			},
		},
		pageBytes: map[string][]byte{
			"vol-1:1": []byte("jpeg-page-1-bytes"),
			"vol-1:2": []byte("png-page-2-bytes"),
			"vol-1:3": []byte("jxl-page-3-bytes"),
		},
	}
	svcs := &app.Services{
		Library: &fakeLibraryService{},
		Pages:   pageSvc,
	}
	mod := komga.NewModule(svcs, komga.Options{})
	baseHandler := mod.RouteMounts()[0].Handler
	p := domain.NewPrincipal(
		domain.User{ID: "u-reader", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-1",
		nil,
	)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		baseHandler.ServeHTTP(w, r.WithContext(domain.ContextWithPrincipal(r.Context(), p)))
	})

	// Accept: image/* -> 406 Not Acceptable JSON.
	for _, badAccept := range []string{"image/*", "image/png", "text/html", "application/json;q=0"} {
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/pages", nil)
		req.Header.Set("Accept", badAccept)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotAcceptable || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
			t.Errorf("Accept=%q status=%d ct=%q, want 406 application/json", badAccept, rec.Code, rec.Header().Get("Content-Type"))
		}
	}

	// Valid Accept headers return JSON manifest with explicit null width/height on unknown codecs.
	for _, goodAccept := range []string{"", "*/*", "application/*", "application/json", "image/png;q=0.5, application/json;q=0.9"} {
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/pages", nil)
		if goodAccept != "" {
			req.Header.Set("Accept", goodAccept)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Accept=%q status=%d, want 200", goodAccept, rec.Code)
		}
		var raw []map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
			t.Fatalf("unmarshal raw manifest: %v", err)
		}
		if len(raw) != 3 {
			t.Fatalf("manifest len=%d, want 3", len(raw))
		}
		// Check required Komga PageDto keys including explicit nulls.
		if _, ok := raw[2]["width"]; !ok || raw[2]["width"] != nil {
			t.Errorf("expected explicit null width on page 3, got %v", raw[2]["width"])
		}
		if _, ok := raw[2]["height"]; !ok || raw[2]["height"] != nil {
			t.Errorf("expected explicit null height on page 3, got %v", raw[2]["height"])
		}
		if raw[0]["number"] != float64(1) || raw[0]["fileName"] != "001.jpg" || raw[0]["mediaType"] != "image/jpeg" || raw[0]["size"] != "1.5 KiB" || raw[0]["sizeBytes"] != float64(1536) {
			t.Errorf("unexpected page[0] DTO: %+v", raw[0])
		}
	}

	// Missing book manifest -> 404 JSON.
	reqMiss := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/missing/pages", nil)
	recMiss := httptest.NewRecorder()
	h.ServeHTTP(recMiss, reqMiss)
	if recMiss.Code != http.StatusNotFound {
		t.Fatalf("missing book manifest = %d, want 404", recMiss.Code)
	}

	// First page GET with metadata headers and ETag.
	reqP1 := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/pages/1", nil)
	recP1 := httptest.NewRecorder()
	h.ServeHTTP(recP1, reqP1)
	if recP1.Code != http.StatusOK || recP1.Header().Get("Content-Type") != "image/jpeg" ||
		recP1.Header().Get("Cache-Control") != "private, no-cache" ||
		recP1.Header().Get("X-Page-Width") != "800" || recP1.Header().Get("X-Page-Height") != "1200" ||
		recP1.Header().Get("X-Aspect-Ratio") != "0.6667" ||
		recP1.Body.String() != "jpeg-page-1-bytes" {
		t.Fatalf("unexpected page 1 response: code=%d hdr=%v body=%q", recP1.Code, recP1.Header(), recP1.Body.String())
	}

	// If-None-Match -> 304 Not Modified.
	etag := recP1.Header().Get("ETag")
	req304 := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/pages/1", nil)
	req304.Header.Set("If-None-Match", etag)
	rec304 := httptest.NewRecorder()
	h.ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified || rec304.Body.Len() != 0 {
		t.Fatalf("expected 304 Not Modified, got code=%d len=%d", rec304.Code, rec304.Body.Len())
	}

	// HEAD omits body.
	reqHead := httptest.NewRequest(http.MethodHead, "/komga/api/v1/books/vol-1/pages/1", nil)
	recHead := httptest.NewRecorder()
	h.ServeHTTP(recHead, reqHead)
	if recHead.Code != http.StatusOK || recHead.Body.Len() != 0 || recHead.Header().Get("Content-Type") != "image/jpeg" {
		t.Fatalf("unexpected HEAD response: code=%d len=%d ct=%q", recHead.Code, recHead.Body.Len(), recHead.Header().Get("Content-Type"))
	}

	// ?convert=png forwarded and returns image/png.
	reqConv := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/pages/1?convert=png", nil)
	recConv := httptest.NewRecorder()
	h.ServeHTTP(recConv, reqConv)
	if recConv.Code != http.StatusOK || recConv.Header().Get("Content-Type") != "image/png" || pageSvc.lastConvert != "png" || recConv.Body.String() != "converted-png-bytes" {
		t.Fatalf("unexpected convert=png response: code=%d ct=%q convert=%q body=%q", recConv.Code, recConv.Header().Get("Content-Type"), pageSvc.lastConvert, recConv.Body.String())
	}

	// Invalid convert parameter -> 400.
	reqBadConv := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/pages/1?convert=avif", nil)
	recBadConv := httptest.NewRecorder()
	h.ServeHTTP(recBadConv, reqBadConv)
	if recBadConv.Code != http.StatusBadRequest {
		t.Fatalf("convert=avif status=%d, want 400", recBadConv.Code)
	}

	// Non-numeric / signed positive page numbers -> 400; out-of-range -> 404.
	for _, tc := range []struct {
		raw  string
		want int
	}{
		{"abc", http.StatusBadRequest},
		{"+1", http.StatusBadRequest},
		{"0", http.StatusNotFound},
		{"-1", http.StatusNotFound},
		{"4", http.StatusNotFound},
	} {
		r := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/pages/"+tc.raw, nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Errorf("pageNumber=%q status=%d, want %d", tc.raw, w.Code, tc.want)
		}
	}

	// Unsupported conversion error -> 415.
	pageSvc.openErr = app.ErrUnsupportedMediaType
	req415 := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/pages/3?convert=png", nil)
	rec415 := httptest.NewRecorder()
	h.ServeHTTP(rec415, req415)
	if rec415.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("unsupported conversion status=%d, want 415", rec415.Code)
	}
	pageSvc.openErr = nil
}

type failingPageBody struct {
	prefix []byte
	sent   bool
	err    error
}

func (b *failingPageBody) Read(p []byte) (int, error) {
	if !b.sent {
		b.sent = true
		n := copy(p, b.prefix)
		return n, nil
	}
	return 0, b.err
}

func (b *failingPageBody) Close() error { return nil }

type streamErrPageService struct {
	body func() io.ReadCloser
}

func (s *streamErrPageService) ListVolumePages(context.Context, *domain.Principal, string) ([]app.PageEntry, error) {
	return nil, app.ErrNotFound
}

func (s *streamErrPageService) OpenVolumePage(context.Context, *domain.Principal, string, int, app.PageReadOptions) (*app.PageStream, error) {
	return &app.PageStream{
		AssetID:    "ast-1",
		PageNumber: 1,
		FileName:   "001.jpg",
		MediaType:  "image/jpeg",
		ETag:       `"etag-1"`,
		Body:       s.body(),
	}, nil
}

func (s *streamErrPageService) OpenVolumeFile(context.Context, *domain.Principal, string) (*app.FileStream, error) {
	return nil, app.ErrNotFound
}

type failingFileReadSeekCloser struct {
	data    []byte
	pos     int64
	failErr error
	failAt  int64
	eofAt   int64 // when >= 0, return io.EOF after emitting up to eofAt bytes of this call
}

func (f *failingFileReadSeekCloser) Read(p []byte) (int, error) {
	if f.eofAt >= 0 {
		if f.pos >= f.eofAt {
			return 0, io.EOF
		}
		avail := min(int64(len(p)), f.eofAt-f.pos)
		n := copy(p[:avail], f.data[f.pos:])
		f.pos += int64(n)
		if f.pos >= f.eofAt {
			return n, io.EOF
		}
		return n, nil
	}
	if f.failAt >= 0 && f.pos >= f.failAt {
		return 0, f.failErr
	}
	limit := int64(len(p))
	if f.failAt >= 0 && f.pos+limit > f.failAt {
		limit = f.failAt - f.pos
	}
	n := copy(p[:limit], f.data[f.pos:])
	f.pos += int64(n)
	if f.failAt >= 0 && f.pos >= f.failAt {
		return n, f.failErr
	}
	if f.pos >= int64(len(f.data)) {
		return n, io.EOF
	}
	return n, nil
}

func (f *failingFileReadSeekCloser) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = f.pos + offset
	case io.SeekEnd:
		next = int64(len(f.data)) + offset
	default:
		return 0, errors.New("invalid whence")
	}
	if next < 0 {
		return 0, errors.New("negative position")
	}
	f.pos = next
	return next, nil
}

func (f *failingFileReadSeekCloser) Close() error { return nil }

type customFilePageService struct {
	openFile func() (*app.FileStream, error)
}

func (s *customFilePageService) ListVolumePages(context.Context, *domain.Principal, string) ([]app.PageEntry, error) {
	return nil, app.ErrNotFound
}

func (s *customFilePageService) OpenVolumePage(context.Context, *domain.Principal, string, int, app.PageReadOptions) (*app.PageStream, error) {
	return nil, app.ErrNotFound
}

func (s *customFilePageService) OpenVolumeFile(context.Context, *domain.Principal, string) (*app.FileStream, error) {
	return s.openFile()
}

func TestKomgaFileStream_ErrorAbortShortReadAndCancelDistinction(t *testing.T) {
	p := domain.NewPrincipal(
		domain.User{ID: "u-reader", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-1",
		nil,
	)
	payload := []byte("PK\x03\x040123456789abcdef-full-cbz-data")

	runFailureCase := func(t *testing.T, rangeHeader string, makeReader func() io.ReadSeekCloser, wantLog string) {
		t.Helper()
		var logBuf syncLogBuf
		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		origLogger := slog.Default()
		slog.SetDefault(logger)
		defer slog.SetDefault(origLogger)

		mod := komga.NewModule(&app.Services{
			Library: &fakeLibraryService{},
			Pages: &customFilePageService{openFile: func() (*app.FileStream, error) {
				return &app.FileStream{
					AssetID:   "ast-fail",
					FileName:  "fail.cbz",
					MediaType: "application/zip",
					SizeBytes: int64(len(payload)),
					ModTime:   time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC),
					ETag:      `W/"fail-file"`,
					Content:   makeReader(),
				}, nil
			}},
		}, komga.Options{})
		base := mod.RouteMounts()[0].Handler
		logged := middleware.RequestLogger(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			base.ServeHTTP(w, r.WithContext(domain.ContextWithPrincipal(r.Context(), p)))
		}))

		handlerDone := make(chan struct{})
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(handlerDone)
			logged.ServeHTTP(w, r)
		}))
		defer ts.Close()

		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/komga/api/v1/books/vol-1/file", nil)
		if rangeHeader != "" {
			req.Header.Set("Range", rangeHeader)
		}
		resp, err := ts.Client().Do(req)
		if err == nil {
			_, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr == nil {
				t.Fatalf("expected truncated/aborted read error on client (range=%q), got nil", rangeHeader)
			}
		}
		<-handlerDone
		logs := logBuf.String()
		if !strings.Contains(logs, wantLog) {
			t.Errorf("expected log %q, got: %s", wantLog, logs)
		}
		if !strings.Contains(logs, "http request aborted") {
			t.Errorf("expected RequestLogger 'http request aborted', got: %s", logs)
		}
	}

	t.Run("full-file immediate read error", func(t *testing.T) {
		runFailureCase(t, "", func() io.ReadSeekCloser {
			return &failingFileReadSeekCloser{data: payload, failAt: 0, failErr: io.ErrUnexpectedEOF, eofAt: -1}
		}, "file stream read failed")
	})

	t.Run("full-file mid-stream read error", func(t *testing.T) {
		runFailureCase(t, "", func() io.ReadSeekCloser {
			return &failingFileReadSeekCloser{data: payload, failAt: 8, failErr: io.ErrClosedPipe, eofAt: -1}
		}, "file stream read failed")
	})

	t.Run("single-range immediate read error", func(t *testing.T) {
		runFailureCase(t, "bytes=4-19", func() io.ReadSeekCloser {
			return &failingFileReadSeekCloser{data: payload, failAt: 4, failErr: io.ErrUnexpectedEOF, eofAt: -1}
		}, "file stream read failed")
	})

	t.Run("single-range mid-stream read error", func(t *testing.T) {
		runFailureCase(t, "bytes=4-19", func() io.ReadSeekCloser {
			return &failingFileReadSeekCloser{data: payload, failAt: 10, failErr: io.ErrUnexpectedEOF, eofAt: -1}
		}, "file stream read failed")
	})

	t.Run("single-range unexpected early EOF", func(t *testing.T) {
		runFailureCase(t, "bytes=4-19", func() io.ReadSeekCloser {
			return &failingFileReadSeekCloser{data: payload, failAt: -1, eofAt: 12}
		}, "file stream unexpected eof")
	})

	t.Run("client cancellation is logged at debug without abort", func(t *testing.T) {
		var logBuf syncLogBuf
		origLogger := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		defer slog.SetDefault(origLogger)

		reqCtx, cancel := context.WithCancel(context.Background())
		cancel()
		mod := komga.NewModule(&app.Services{
			Library: &fakeLibraryService{},
			Pages: &customFilePageService{openFile: func() (*app.FileStream, error) {
				return &app.FileStream{
					AssetID:   "ast-cancel",
					FileName:  "cancel.cbz",
					MediaType: "application/zip",
					SizeBytes: int64(len(payload)),
					ModTime:   time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC),
					ETag:      `W/"cancel-file"`,
					Content:   &failingFileReadSeekCloser{data: payload, failAt: 4, failErr: context.Canceled, eofAt: -1},
				}, nil
			}},
		}, komga.Options{})
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil).WithContext(domain.ContextWithPrincipal(reqCtx, p))
		rec := httptest.NewRecorder()
		panicked := false
		func() {
			defer func() {
				if recover() != nil {
					panicked = true
				}
			}()
			mod.RouteMounts()[0].Handler.ServeHTTP(rec, req)
		}()
		if panicked {
			t.Fatal("expected client cancellation not to panic http.ErrAbortHandler")
		}
		logs := logBuf.String()
		if strings.Contains(logs, "file stream read failed") || strings.Contains(logs, "http request aborted") {
			t.Errorf("expected cancellation not to log source failure or abort: %s", logs)
		}
		if !strings.Contains(logs, "file stream canceled by client") {
			t.Errorf("expected DEBUG log 'file stream canceled by client', got: %s", logs)
		}
	})
}

type blockingMultipartReadSeeker struct {
	data             []byte
	pos              int64
	part2Offset      int64
	part2ReadStarted chan struct{}
	part2StartedOnce sync.Once
	releasePart2Err  chan struct{}
	part2ReadDone    chan struct{}
	part2DoneOnce    sync.Once
	part2Err         error
}

func (f *blockingMultipartReadSeeker) Read(p []byte) (int, error) {
	if f.pos == f.part2Offset {
		f.part2StartedOnce.Do(func() { close(f.part2ReadStarted) })
		defer f.part2DoneOnce.Do(func() { close(f.part2ReadDone) })
		<-f.releasePart2Err
		return 0, f.part2Err
	}
	if f.pos >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[f.pos:])
	f.pos += int64(n)
	if f.pos >= int64(len(f.data)) {
		return n, io.EOF
	}
	return n, nil
}

func (f *blockingMultipartReadSeeker) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = f.pos + offset
	case io.SeekEnd:
		next = int64(len(f.data)) + offset
	default:
		return 0, errors.New("invalid whence")
	}
	if next < 0 {
		return 0, errors.New("negative position")
	}
	f.pos = next
	return next, nil
}

func (f *blockingMultipartReadSeeker) Close() error { return nil }

type disconnectingResponseWriter struct {
	header           http.Header
	statusCode       int
	wroteHeader      bool
	part2Marker      []byte
	part2ReadStarted <-chan struct{}
	releasePart2Err  chan struct{}
	releaseOnPart2   bool
	releaseOnce      sync.Once
}

func (dw *disconnectingResponseWriter) Header() http.Header {
	return dw.header
}

func (dw *disconnectingResponseWriter) WriteHeader(code int) {
	if dw.wroteHeader {
		return
	}
	dw.wroteHeader = true
	dw.statusCode = code
}

func (dw *disconnectingResponseWriter) Write(p []byte) (int, error) {
	if !dw.wroteHeader {
		dw.WriteHeader(http.StatusOK)
	}
	if bytes.Contains(p, dw.part2Marker) {
		<-dw.part2ReadStarted
		if dw.releaseOnPart2 {
			dw.releaseOnce.Do(func() { close(dw.releasePart2Err) })
		}
		return 0, errors.New("client disconnected")
	}
	return len(p), nil
}

func TestKomgaFileStream_MultipartDeliveryAndDisconnectRace(t *testing.T) {
	p := domain.NewPrincipal(
		domain.User{ID: "u-reader", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-1",
		nil,
	)
	payload := []byte("PK\x03\x040123456789abcdef-multipart-cbz")
	part2Marker := []byte("bytes 8-11/")

	t.Run("successful multipart delivery", func(t *testing.T) {
		var logBuf syncLogBuf
		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		origLogger := slog.Default()
		slog.SetDefault(logger)
		defer slog.SetDefault(origLogger)

		mod := komga.NewModule(&app.Services{
			Library: &fakeLibraryService{},
			Pages: &customFilePageService{openFile: func() (*app.FileStream, error) {
				return &app.FileStream{
					AssetID:   "ast-mp-ok",
					FileName:  "multi.cbz",
					MediaType: "application/zip",
					SizeBytes: int64(len(payload)),
					ModTime:   time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC),
					ETag:      `W/"mp-ok"`,
					Content:   fakeReadSeekCloser{bytes.NewReader(payload)},
				}, nil
			}},
		}, komga.Options{})

		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil).
			WithContext(domain.ContextWithPrincipal(context.Background(), p))
		req.Header.Set("Range", "bytes=0-3, 8-11")
		rec := httptest.NewRecorder()
		middleware.RequestLogger(logger)(mod.RouteMounts()[0].Handler).ServeHTTP(rec, req)

		if rec.Code != http.StatusPartialContent {
			t.Fatalf("status = %d, want 206 (body=%q)", rec.Code, rec.Body.String())
		}
		mediaType, params, err := mime.ParseMediaType(rec.Header().Get("Content-Type"))
		if err != nil {
			t.Fatalf("ParseMediaType(%q): %v", rec.Header().Get("Content-Type"), err)
		}
		if mediaType != "multipart/byteranges" || params["boundary"] == "" {
			t.Fatalf("Content-Type = (%q, %v), want multipart/byteranges with boundary", mediaType, params)
		}

		mr := multipart.NewReader(bytes.NewReader(rec.Body.Bytes()), params["boundary"])
		wantParts := []struct {
			contentRange string
			data         []byte
		}{
			{fmt.Sprintf("bytes 0-3/%d", len(payload)), payload[0:4]},
			{fmt.Sprintf("bytes 8-11/%d", len(payload)), payload[8:12]},
		}
		for i, want := range wantParts {
			part, err := mr.NextPart()
			if err != nil {
				t.Fatalf("NextPart(%d): %v", i, err)
			}
			got, err := io.ReadAll(part)
			_ = part.Close()
			if err != nil {
				t.Fatalf("ReadAll part %d: %v", i, err)
			}
			if gotCR := part.Header.Get("Content-Range"); gotCR != want.contentRange {
				t.Errorf("part %d Content-Range = %q, want %q", i, gotCR, want.contentRange)
			}
			if !bytes.Equal(got, want.data) {
				t.Errorf("part %d body = %q, want %q", i, got, want.data)
			}
		}
		if _, err := mr.NextPart(); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF after 2 parts, got %v", err)
		}
		if logs := logBuf.String(); strings.Contains(logs, "ERROR") || strings.Contains(logs, "file stream read failed") {
			t.Errorf("unexpected error logs on successful multipart response: %s", logs)
		}
	})

	t.Run("disconnect overlapping source read error", func(t *testing.T) {
		for i := range 20 {
			var logBuf syncLogBuf
			logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			origLogger := slog.Default()
			slog.SetDefault(logger)

			src := &blockingMultipartReadSeeker{
				data:             payload,
				part2Offset:      8,
				part2ReadStarted: make(chan struct{}),
				releasePart2Err:  make(chan struct{}),
				part2ReadDone:    make(chan struct{}),
				part2Err:         io.ErrUnexpectedEOF,
			}
			mod := komga.NewModule(&app.Services{
				Library: &fakeLibraryService{},
				Pages: &customFilePageService{openFile: func() (*app.FileStream, error) {
					return &app.FileStream{
						AssetID:   "ast-mp-race",
						FileName:  "race.cbz",
						MediaType: "application/zip",
						SizeBytes: int64(len(payload)),
						ModTime:   time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC),
						ETag:      `W/"mp-race"`,
						Content:   src,
					}, nil
				}},
			}, komga.Options{})

			req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil).
				WithContext(domain.ContextWithPrincipal(context.Background(), p))
			req.Header.Set("Range", "bytes=0-3, 8-11")
			dw := &disconnectingResponseWriter{
				header:           make(http.Header),
				part2Marker:      part2Marker,
				part2ReadStarted: src.part2ReadStarted,
				releasePart2Err:  src.releasePart2Err,
				releaseOnPart2:   true,
			}

			panicked := false
			func() {
				defer func() {
					if recover() != nil {
						panicked = true
					}
				}()
				middleware.RequestLogger(logger)(mod.RouteMounts()[0].Handler).ServeHTTP(dw, req)
			}()
			<-src.part2ReadDone
			slog.SetDefault(origLogger)

			if panicked {
				t.Fatalf("iter %d: expected disconnect not to panic http.ErrAbortHandler", i)
			}
			logs := logBuf.String()
			if !strings.Contains(logs, "file stream write stopped") {
				t.Fatalf("iter %d: expected DEBUG 'file stream write stopped', got: %s", i, logs)
			}
			if strings.Contains(logs, "file stream read failed") || strings.Contains(logs, "http request aborted") {
				t.Fatalf("iter %d: disconnect should not log read failure or abort: %s", i, logs)
			}
		}
	})

	t.Run("disconnect returns promptly while producer read is pending", func(t *testing.T) {
		var logBuf syncLogBuf
		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		origLogger := slog.Default()
		slog.SetDefault(logger)
		defer slog.SetDefault(origLogger)

		src := &blockingMultipartReadSeeker{
			data:             payload,
			part2Offset:      8,
			part2ReadStarted: make(chan struct{}),
			releasePart2Err:  make(chan struct{}),
			part2ReadDone:    make(chan struct{}),
			part2Err:         io.ErrUnexpectedEOF,
		}
		defer func() {
			close(src.releasePart2Err)
			<-src.part2ReadDone
		}()

		mod := komga.NewModule(&app.Services{
			Library: &fakeLibraryService{},
			Pages: &customFilePageService{openFile: func() (*app.FileStream, error) {
				return &app.FileStream{
					AssetID:   "ast-mp-prompt",
					FileName:  "prompt.cbz",
					MediaType: "application/zip",
					SizeBytes: int64(len(payload)),
					ModTime:   time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC),
					ETag:      `W/"mp-prompt"`,
					Content:   src,
				}, nil
			}},
		}, komga.Options{})

		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil).
			WithContext(domain.ContextWithPrincipal(context.Background(), p))
		req.Header.Set("Range", "bytes=0-3, 8-11")
		dw := &disconnectingResponseWriter{
			header:           make(http.Header),
			part2Marker:      part2Marker,
			part2ReadStarted: src.part2ReadStarted,
			releasePart2Err:  src.releasePart2Err,
			releaseOnPart2:   false,
		}

		done := make(chan any, 1)
		go func() {
			defer func() { done <- recover() }()
			middleware.RequestLogger(logger)(mod.RouteMounts()[0].Handler).ServeHTTP(dw, req)
		}()

		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case recVal := <-done:
			if recVal != nil {
				t.Fatalf("expected disconnect not to panic, got %v", recVal)
			}
		case <-timer.C:
			t.Fatal("handler blocked waiting for pending multipart producer read")
		}

		logs := logBuf.String()
		if !strings.Contains(logs, "file stream write stopped") {
			t.Fatalf("expected DEBUG 'file stream write stopped', got: %s", logs)
		}
		if strings.Contains(logs, "file stream read failed") || strings.Contains(logs, "http request aborted") {
			t.Fatalf("disconnect should not log read failure or abort: %s", logs)
		}
	})
}

func TestKomgaBookFile_ConditionalValidatorsAndIfRange(t *testing.T) {
	payload := []byte("PK\x03\x040123456789abcdef-conditional-bytes")
	modTime := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	httpDate := modTime.Format(http.TimeFormat)

	makeHandler := func(etag string) http.Handler {
		mod := komga.NewModule(&app.Services{
			Library: &fakeLibraryService{},
			Pages: &customFilePageService{openFile: func() (*app.FileStream, error) {
				return &app.FileStream{
					AssetID:   "ast-cond",
					FileName:  "cond.cbz",
					MediaType: "application/zip",
					SizeBytes: int64(len(payload)),
					ModTime:   modTime,
					ETag:      etag,
					Content:   fakeReadSeekCloser{bytes.NewReader(payload)},
				}, nil
			}},
		}, komga.Options{
			Authenticators: []module.Authenticator{&staticBasicAuth{principal: readerPrincipal()}},
		})
		reg := module.NewRegistry()
		if err := reg.Register(mod); err != nil {
			t.Fatalf("register komga: %v", err)
		}
		srv, err := api.NewServer(api.ServerOptions{
			Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
			Registry: reg,
		})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		return srv.Handler()
	}

	weakHandler := makeHandler(`W/"weak-v1"`)
	for _, tc := range []struct {
		name     string
		ifRange  string
		wantCode int
		wantLen  int
	}{
		{"ordinary range without If-Range", "", http.StatusPartialContent, 8},
		{"weak ETag If-Range falls back to 200", `W/"weak-v1"`, http.StatusOK, len(payload)},
		{"strong form against weak server ETag falls back to 200", `"weak-v1"`, http.StatusOK, len(payload)},
		{"matching HTTP-date If-Range falls back to 200", httpDate, http.StatusOK, len(payload)},
	} {
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
		req.Header.Set("Authorization", basicHeader())
		req.Header.Set("Range", "bytes=0-7")
		if tc.ifRange != "" {
			req.Header.Set("If-Range", tc.ifRange)
		}
		rec := httptest.NewRecorder()
		weakHandler.ServeHTTP(rec, req)
		if rec.Code != tc.wantCode || rec.Body.Len() != tc.wantLen {
			t.Errorf("%s: got (%d, len=%d), want (%d, len=%d)", tc.name, rec.Code, rec.Body.Len(), tc.wantCode, tc.wantLen)
		}
	}

	// Strong ETag If-Range honors Range only on exact strong match; HTTP-date still falls back to 200.
	strongHandler := makeHandler(`"strong-v1"`)
	for _, tc := range []struct {
		name     string
		ifRange  string
		wantCode int
		wantLen  int
	}{
		{"exact strong ETag match honors Range", `"strong-v1"`, http.StatusPartialContent, 8},
		{"weak client form against strong ETag falls back to 200", `W/"strong-v1"`, http.StatusOK, len(payload)},
		{"mismatched strong ETag falls back to 200", `"strong-v0"`, http.StatusOK, len(payload)},
		{"HTTP-date If-Range falls back to 200 even with strong ETag", httpDate, http.StatusOK, len(payload)},
	} {
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
		req.Header.Set("Authorization", basicHeader())
		req.Header.Set("Range", "bytes=0-7")
		req.Header.Set("If-Range", tc.ifRange)
		rec := httptest.NewRecorder()
		strongHandler.ServeHTTP(rec, req)
		if rec.Code != tc.wantCode || rec.Body.Len() != tc.wantLen {
			t.Errorf("%s: got (%d, len=%d), want (%d, len=%d)", tc.name, rec.Code, rec.Body.Len(), tc.wantCode, tc.wantLen)
		}
	}

	// Weak If-None-Match returns 304 on match, 200 on mismatch.
	inmMatch := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
	inmMatch.Header.Set("Authorization", basicHeader())
	inmMatch.Header.Add("If-None-Match", `W/"other"`)
	inmMatch.Header.Add("If-None-Match", `W/"weak-v1"`)
	inmMatchW := httptest.NewRecorder()
	weakHandler.ServeHTTP(inmMatchW, inmMatch)
	if inmMatchW.Code != http.StatusNotModified {
		t.Errorf("multi-header weak If-None-Match = %d, want 304", inmMatchW.Code)
	}
	inmMiss := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
	inmMiss.Header.Set("Authorization", basicHeader())
	inmMiss.Header.Set("If-None-Match", `W/"weak-v0"`)
	inmMissW := httptest.NewRecorder()
	weakHandler.ServeHTTP(inmMissW, inmMiss)
	if inmMissW.Code != http.StatusOK || !bytes.Equal(inmMissW.Body.Bytes(), payload) {
		t.Errorf("mismatched If-None-Match = (%d, len=%d), want (200, len=%d)", inmMissW.Code, inmMissW.Body.Len(), len(payload))
	}

	// RFC 9110 §13.2.2 precondition precedence (full-file and Range requests).
	pastDate := modTime.Add(-time.Hour).Format(http.TimeFormat)
	futureDate := modTime.Add(time.Hour).Format(http.TimeFormat)
	for _, tc := range []struct {
		name     string
		handler  http.Handler
		headers  http.Header
		wantCode int
		wantLen  int
	}{
		{
			name:     "stale If-Match on full-file returns 412",
			handler:  weakHandler,
			headers:  http.Header{"If-Match": {`"stale"`}},
			wantCode: http.StatusPreconditionFailed,
			wantLen:  0,
		},
		{
			name:     "stale If-Match on Range returns 412 without bytes",
			handler:  weakHandler,
			headers:  http.Header{"If-Match": {`"stale"`}, "Range": {"bytes=0-7"}},
			wantCode: http.StatusPreconditionFailed,
			wantLen:  0,
		},
		{
			name:     "weak If-Match matching weak ETag fails strong comparison with 412",
			handler:  weakHandler,
			headers:  http.Header{"If-Match": {`W/"weak-v1"`}, "Range": {"bytes=0-7"}},
			wantCode: http.StatusPreconditionFailed,
			wantLen:  0,
		},
		{
			name:     "stale If-Match wins over matching If-None-Match with 412",
			handler:  weakHandler,
			headers:  http.Header{"If-Match": {`"stale"`}, "If-None-Match": {`W/"weak-v1"`}},
			wantCode: http.StatusPreconditionFailed,
			wantLen:  0,
		},
		{
			name:     "stale If-Match wins over future If-Unmodified-Since with 412",
			handler:  weakHandler,
			headers:  http.Header{"If-Match": {`"stale"`}, "If-Unmodified-Since": {futureDate}},
			wantCode: http.StatusPreconditionFailed,
			wantLen:  0,
		},
		{
			name:     "If-Match wildcard succeeds on weak ETag full-file",
			handler:  weakHandler,
			headers:  http.Header{"If-Match": {"*"}},
			wantCode: http.StatusOK,
			wantLen:  len(payload),
		},
		{
			name:     "If-Match wildcard succeeds on weak ETag Range and beats stale If-Unmodified-Since",
			handler:  weakHandler,
			headers:  http.Header{"If-Match": {"*"}, "If-Unmodified-Since": {pastDate}, "Range": {"bytes=0-7"}},
			wantCode: http.StatusPartialContent,
			wantLen:  8,
		},
		{
			name:     "matching strong If-Match beats stale If-Unmodified-Since",
			handler:  strongHandler,
			headers:  http.Header{"If-Match": {`"strong-v1"`}, "If-Unmodified-Since": {pastDate}, "Range": {"bytes=0-7"}},
			wantCode: http.StatusPartialContent,
			wantLen:  8,
		},
		{
			name:     "multi-header If-Match matches second tag",
			handler:  strongHandler,
			headers:  http.Header{"If-Match": {`"stale"`, `"strong-v1"`}},
			wantCode: http.StatusOK,
			wantLen:  len(payload),
		},
		{
			name:     "stale If-Unmodified-Since on full-file returns 412",
			handler:  weakHandler,
			headers:  http.Header{"If-Unmodified-Since": {pastDate}},
			wantCode: http.StatusPreconditionFailed,
			wantLen:  0,
		},
		{
			name:     "stale If-Unmodified-Since on Range returns 412 without bytes",
			handler:  weakHandler,
			headers:  http.Header{"If-Unmodified-Since": {pastDate}, "Range": {"bytes=0-7"}},
			wantCode: http.StatusPreconditionFailed,
			wantLen:  0,
		},
		{
			name:     "stale If-Unmodified-Since wins over matching If-None-Match with 412",
			handler:  weakHandler,
			headers:  http.Header{"If-Unmodified-Since": {pastDate}, "If-None-Match": {`W/"weak-v1"`}},
			wantCode: http.StatusPreconditionFailed,
			wantLen:  0,
		},
		{
			name:     "future If-Unmodified-Since with matching If-None-Match returns 304",
			handler:  weakHandler,
			headers:  http.Header{"If-Unmodified-Since": {futureDate}, "If-None-Match": {`W/"weak-v1"`}},
			wantCode: http.StatusNotModified,
			wantLen:  0,
		},
	} {
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
		req.Header.Set("Authorization", basicHeader())
		for k, vv := range tc.headers {
			for _, v := range vv {
				req.Header.Add(k, v)
			}
		}
		rec := httptest.NewRecorder()
		tc.handler.ServeHTTP(rec, req)
		if rec.Code != tc.wantCode || rec.Body.Len() != tc.wantLen {
			t.Errorf("%s: got (%d, len=%d), want (%d, len=%d)", tc.name, rec.Code, rec.Body.Len(), tc.wantCode, tc.wantLen)
		}
	}
}

type syncLogBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncLogBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncLogBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func (s *syncLogBuf) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf.Reset()
}

func TestKomgaPageStream_ErrorAbortAndCancelDistinction(t *testing.T) {
	p := domain.NewPrincipal(
		domain.User{ID: "u-reader", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-1",
		nil,
	)

	// 1. Source read error aborts response via http.ErrAbortHandler and logs ERROR.
	var logBuf syncLogBuf
	origLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(origLogger)

	modErr := komga.NewModule(&app.Services{
		Library: &fakeLibraryService{},
		Pages: &streamErrPageService{body: func() io.ReadCloser {
			return &failingPageBody{prefix: []byte("partial"), err: io.ErrUnexpectedEOF}
		}},
	}, komga.Options{})
	baseErr := modErr.RouteMounts()[0].Handler

	handlerDone := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		baseErr.ServeHTTP(w, r.WithContext(domain.ContextWithPrincipal(r.Context(), p)))
	}))
	defer ts.Close()

	resp, err := ts.Client().Get(ts.URL + "/komga/api/v1/books/vol-1/pages/1")
	if err == nil {
		_, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr == nil {
			t.Fatalf("expected truncated/aborted read error on client, got nil")
		}
	}
	<-handlerDone
	if !strings.Contains(logBuf.String(), "page stream read failed") {
		t.Errorf("expected ERROR log 'page stream read failed', got logs: %s", logBuf.String())
	}

	// 2. Client context cancellation logs DEBUG and does NOT log 'page stream read failed'.
	logBuf.Reset()
	reqCtx, cancel := context.WithCancel(context.Background())
	cancel()
	modCancel := komga.NewModule(&app.Services{
		Library: &fakeLibraryService{},
		Pages: &streamErrPageService{body: func() io.ReadCloser {
			return &failingPageBody{prefix: []byte("part"), err: context.Canceled}
		}},
	}, komga.Options{})
	req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/pages/1", nil).WithContext(domain.ContextWithPrincipal(reqCtx, p))
	rec := httptest.NewRecorder()
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		modCancel.RouteMounts()[0].Handler.ServeHTTP(rec, req)
	}()
	if panicked {
		t.Fatalf("expected client cancellation not to panic http.ErrAbortHandler")
	}
	if strings.Contains(logBuf.String(), "page stream read failed") {
		t.Errorf("expected cancellation not to log source read failure: %s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), "page stream canceled by client") {
		t.Errorf("expected DEBUG log 'page stream canceled by client', got: %s", logBuf.String())
	}
}

type fakeReadingService struct {
	mu               sync.Mutex
	summary          map[string]*app.SeriesProgressSummary
	volumes          map[string]bool
	getErr           error
	putErr           error
	updateErr        error
	deleteErr        error
	lastReq          app.ApplySeriesWatermarkRequest
	lastUpdateReq    app.UpdateProgressRequest
	lastDeleteVol    string
	lastDeleteSource string
	putHits          int
	updateHits       int
	deleteHits       int
}

func (f *fakeReadingService) GetProgress(context.Context, *domain.Principal, string) (*app.ReadingProgress, error) {
	return nil, app.ErrNotImplemented
}
func (f *fakeReadingService) UpdateProgress(_ context.Context, _ *domain.Principal, req app.UpdateProgressRequest) (*app.ReadingProgress, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateHits++
	f.lastUpdateReq = req
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	if f.volumes != nil && !f.volumes[req.VolumeID] {
		return nil, app.ErrNotFound
	}
	return &app.ReadingProgress{VolumeID: req.VolumeID}, nil
}
func (f *fakeReadingService) MarkAsRead(context.Context, *domain.Principal, string) (*app.ReadingProgress, error) {
	return nil, app.ErrNotImplemented
}
func (f *fakeReadingService) MarkAsUnread(ctx context.Context, p *domain.Principal, volumeID string) error {
	return f.MarkAsUnreadWithSource(ctx, p, volumeID, "REST")
}
func (f *fakeReadingService) MarkAsUnreadWithSource(_ context.Context, _ *domain.Principal, volumeID, source string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteHits++
	f.lastDeleteVol = volumeID
	f.lastDeleteSource = source
	if f.deleteErr != nil {
		return f.deleteErr
	}
	if f.volumes != nil && !f.volumes[volumeID] {
		return app.ErrNotFound
	}
	return nil
}
func (f *fakeReadingService) GetSeriesProgressSummary(_ context.Context, _ *domain.Principal, seriesID string) (*app.SeriesProgressSummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return nil, f.getErr
	}
	s, ok := f.summary[seriesID]
	if !ok {
		return nil, app.ErrNotFound
	}
	cp := *s
	return &cp, nil
}
func (f *fakeReadingService) ApplySeriesWatermark(_ context.Context, _ *domain.Principal, req app.ApplySeriesWatermarkRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.putHits++
	f.lastReq = req
	if f.putErr != nil {
		return f.putErr
	}
	if _, ok := f.summary[req.SeriesID]; !ok {
		return app.ErrNotFound
	}
	return nil
}

func TestKomgaSeriesTachiyomiProgress_Contract(t *testing.T) {
	lib, cur, ks := seedFixture()
	readSvc := &fakeReadingService{
		summary: map[string]*app.SeriesProgressSummary{
			"ser-1": {
				BooksCount:                   8,
				BooksReadCount:               5,
				BooksUnreadCount:             2,
				BooksInProgressCount:         1,
				LastReadContinuousNumberSort: 5,
				MaxNumberSort:                8,
			},
		},
	}

	makeServer := func(p *domain.Principal) *api.Server {
		reg := module.NewRegistry()
		_ = reg.Register(api.NewSystemModule())
		_ = reg.Register(komga.NewModule(&app.Services{
			Library:      lib,
			Curation:     cur,
			KomgaSession: ks,
			Reading:      readSvc,
		}, komga.Options{
			Authenticators: []module.Authenticator{&staticBasicAuth{principal: p}},
		}))
		srv, err := api.NewServer(api.ServerOptions{
			Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
			Registry: reg,
		})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		return srv
	}

	h := makeServer(readerPrincipal()).Handler()

	// 1. GET returns exact Komga v2 tracker JSON fields.
	getReq := httptest.NewRequest(http.MethodGet, "/komga/api/v2/series/ser-1/read-progress/tachiyomi", nil)
	getReq.Header.Set("Authorization", basicHeader())
	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET tachiyomi = %d, body=%s", getRec.Code, getRec.Body.String())
	}
	var raw map[string]any
	if err := json.Unmarshal(getRec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("unmarshal GET response: %v", err)
	}
	for _, key := range []string{"booksCount", "booksReadCount", "booksUnreadCount", "booksInProgressCount", "lastReadContinuousNumberSort", "maxNumberSort"} {
		if _, ok := raw[key]; !ok {
			t.Errorf("GET response missing field %q", key)
		}
	}

	// 2. PUT accepts unknown extra fields (ADR-0020 §4) and returns 204.
	putReq := httptest.NewRequest(http.MethodPut, "/komga/api/v2/series/ser-1/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5,"futureField":true}`))
	putReq.Header.Set("Authorization", basicHeader())
	putReq.Header.Set("Content-Type", "application/json")
	putRec := httptest.NewRecorder()
	h.ServeHTTP(putRec, putReq)
	if putRec.Code != http.StatusNoContent {
		t.Fatalf("PUT tachiyomi = %d, body=%s", putRec.Code, putRec.Body.String())
	}
	if readSvc.lastReq.SeriesID != "ser-1" || readSvc.lastReq.LastBookNumberSortRead != 5 || readSvc.lastReq.Source != "KOMGA" {
		t.Fatalf("unexpected ApplySeriesWatermark req: %+v", readSvc.lastReq)
	}

	// 3. Invalid bodies return 400.
	for _, badBody := range []string{``, `{}`, `{"lastBookNumberSortRead":null}`, `not-json`, `{"lastBookNumberSortRead":5} trailing`} {
		r := httptest.NewRequest(http.MethodPut, "/komga/api/v2/series/ser-1/read-progress/tachiyomi", strings.NewReader(badBody))
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Errorf("PUT body %q = %d, want 400", badBody, w.Code)
		}
	}

	// 4. Unknown series returns 404 on GET and PUT.
	r404Get := httptest.NewRequest(http.MethodGet, "/komga/api/v2/series/missing/read-progress/tachiyomi", nil)
	r404Get.Header.Set("Authorization", basicHeader())
	w404Get := httptest.NewRecorder()
	h.ServeHTTP(w404Get, r404Get)
	if w404Get.Code != http.StatusNotFound {
		t.Errorf("GET missing = %d, want 404", w404Get.Code)
	}
	r404Put := httptest.NewRequest(http.MethodPut, "/komga/api/v2/series/missing/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":1}`))
	r404Put.Header.Set("Authorization", basicHeader())
	w404Put := httptest.NewRecorder()
	h.ServeHTTP(w404Put, r404Put)
	if w404Put.Code != http.StatusNotFound {
		t.Errorf("PUT missing = %d, want 404", w404Put.Code)
	}

	// 5. Cross-site browser PUT rejected with 403.
	rCross := httptest.NewRequest(http.MethodPut, "/komga/api/v2/series/ser-1/read-progress/tachiyomi", strings.NewReader(`{"lastBookNumberSortRead":5}`))
	rCross.Header.Set("Authorization", basicHeader())
	rCross.Header.Set("Origin", "https://evil.example")
	rCross.Header.Set("Sec-Fetch-Site", "cross-site")
	wCross := httptest.NewRecorder()
	h.ServeHTTP(wCross, rCross)
	if wCross.Code != http.StatusForbidden {
		t.Errorf("cross-site PUT = %d, want 403", wCross.Code)
	}

	// 6. Reader without progress:write gets 403 on PUT before body decoding.
	readOnlyRole := domain.Role{ID: "r-ro", Name: "ReadOnly", Permissions: []domain.Permission{domain.PermissionLibraryRead}}
	roPrincipal := domain.NewPrincipal(domain.User{ID: "u-ro", Username: "reader"}, []domain.Role{readOnlyRole}, domain.CredentialKindPassword, "c-ro", nil)
	hRO := makeServer(roPrincipal).Handler()
	rRO := httptest.NewRequest(http.MethodPut, "/komga/api/v2/series/ser-1/read-progress/tachiyomi", strings.NewReader(`invalid-body`))
	rRO.Header.Set("Authorization", basicHeader())
	wRO := httptest.NewRecorder()
	hRO.ServeHTTP(wRO, rRO)
	if wRO.Code != http.StatusForbidden {
		t.Errorf("read-only PUT = %d, want 403", wRO.Code)
	}
}

func TestKomgaBookReadProgress_Contract(t *testing.T) {
	lib, cur, ks := seedFixture()
	ts := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	lib.volumes[0].ReadProgress = &app.ReadingProgress{
		UserID:           "u-reader",
		VolumeID:         lib.volumes[0].ID,
		Completed:        true,
		TotalProgression: 0.5,
		Locator: app.Locator{
			Type:      "page",
			Page:      9,
			PageCount: 20,
		},
		Device:    "mihon",
		Source:    "KOMGA",
		UpdatedAt: ts,
	}
	readSvc := &fakeReadingService{
		volumes: map[string]bool{"vol-1": true},
	}

	makeServer := func(p *domain.Principal) *api.Server {
		reg := module.NewRegistry()
		_ = reg.Register(api.NewSystemModule())
		_ = reg.Register(komga.NewModule(&app.Services{
			Library:      lib,
			Curation:     cur,
			KomgaSession: ks,
			Reading:      readSvc,
		}, komga.Options{
			Authenticators: []module.Authenticator{&staticBasicAuth{principal: p}},
		}))
		srv, err := api.NewServer(api.ServerOptions{
			Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
			Registry: reg,
		})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		return srv
	}

	h := makeServer(readerPrincipal()).Handler()

	// 1. GET book DTO includes 1-based readProgress when present and explicit null when absent.
	bookReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/"+lib.volumes[0].ID, nil)
	bookReq.Header.Set("Authorization", basicHeader())
	bookRec := httptest.NewRecorder()
	h.ServeHTTP(bookRec, bookReq)
	if bookRec.Code != http.StatusOK {
		t.Fatalf("GET book with progress = %d, body=%s", bookRec.Code, bookRec.Body.String())
	}
	var rawBook map[string]any
	if err := json.Unmarshal(bookRec.Body.Bytes(), &rawBook); err != nil {
		t.Fatalf("unmarshal book: %v", err)
	}
	rpMap, ok := rawBook["readProgress"].(map[string]any)
	if !ok {
		t.Fatalf("expected readProgress object, got %#v", rawBook["readProgress"])
	}
	if int(rpMap["page"].(float64)) != 10 || rpMap["completed"] != true || rpMap["deviceName"] != "mihon" {
		t.Fatalf("unexpected readProgress DTO: %+v", rpMap)
	}
	for _, key := range []string{"page", "completed", "readDate", "created", "lastModified", "deviceId", "deviceName"} {
		if _, exists := rpMap[key]; !exists {
			t.Errorf("readProgress DTO missing field %q", key)
		}
	}

	// Text locator on EPUB projects to protocol page 1 (completion/resume marker, not an image-page claim).
	lib.volumes[0].SelectedAssetFormat = "EPUB"
	lib.volumes[0].PageCount = 0
	lib.volumes[0].ReadProgress = &app.ReadingProgress{
		UserID:           "u-reader",
		VolumeID:         lib.volumes[0].ID,
		Completed:        false,
		TotalProgression: 0.45,
		Locator: app.Locator{
			Type:        "text",
			Href:        "OEBPS/ch2.xhtml",
			Progression: 0.5,
			AssetID:     "ast-epub",
		},
		Device:    "koreader",
		Source:    "REST",
		UpdatedAt: ts,
	}
	epubBookReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/"+lib.volumes[0].ID, nil)
	epubBookReq.Header.Set("Authorization", basicHeader())
	epubBookRec := httptest.NewRecorder()
	h.ServeHTTP(epubBookRec, epubBookReq)
	if epubBookRec.Code != http.StatusOK {
		t.Fatalf("GET epub book with text progress = %d, body=%s", epubBookRec.Code, epubBookRec.Body.String())
	}
	var epubBook map[string]any
	if err := json.Unmarshal(epubBookRec.Body.Bytes(), &epubBook); err != nil {
		t.Fatalf("unmarshal epub book: %v", err)
	}
	epubRP, ok := epubBook["readProgress"].(map[string]any)
	if !ok {
		t.Fatalf("expected epub readProgress object, got %#v", epubBook["readProgress"])
	}
	if int(epubRP["page"].(float64)) != 1 || epubRP["completed"] != false || epubRP["deviceName"] != "koreader" {
		t.Fatalf("unexpected epub readProgress DTO: %+v", epubRP)
	}

	bookNullReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/"+lib.volumes[1].ID, nil)
	bookNullReq.Header.Set("Authorization", basicHeader())
	bookNullRec := httptest.NewRecorder()
	h.ServeHTTP(bookNullRec, bookNullReq)
	if bookNullRec.Code != http.StatusOK {
		t.Fatalf("GET book without progress = %d, body=%s", bookNullRec.Code, bookNullRec.Body.String())
	}
	var rawNull map[string]any
	if err := json.Unmarshal(bookNullRec.Body.Bytes(), &rawNull); err != nil {
		t.Fatalf("unmarshal book without progress: %v", err)
	}
	val, exists := rawNull["readProgress"]
	if !exists || val != nil {
		t.Fatalf("expected explicit readProgress: null, got exists=%v val=%#v", exists, val)
	}

	// 2. PATCH converts 1-based page to 0-based locator, accepts unknown fields, returns 204.
	patchReq := httptest.NewRequest(http.MethodPatch, "/komga/api/v1/books/vol-1/read-progress", strings.NewReader(`{"page":5,"completed":false,"extra":1}`))
	patchReq.Header.Set("Authorization", basicHeader())
	patchRec := httptest.NewRecorder()
	h.ServeHTTP(patchRec, patchReq)
	if patchRec.Code != http.StatusNoContent {
		t.Fatalf("PATCH page = %d, body=%s", patchRec.Code, patchRec.Body.String())
	}
	if readSvc.lastUpdateReq.VolumeID != "vol-1" || readSvc.lastUpdateReq.Source != "KOMGA" || readSvc.lastUpdateReq.Locator.Type != "page" || readSvc.lastUpdateReq.Locator.Page != 4 || readSvc.lastUpdateReq.Completed == nil || *readSvc.lastUpdateReq.Completed {
		t.Fatalf("unexpected UpdateProgress req: %+v", readSvc.lastUpdateReq)
	}

	// 3. Completion-only PATCH leaves Locator.Type empty and passes Completed pointer.
	compReq := httptest.NewRequest(http.MethodPatch, "/komga/api/v1/books/vol-1/read-progress", strings.NewReader(`{"completed":true}`))
	compReq.Header.Set("Authorization", basicHeader())
	compRec := httptest.NewRecorder()
	h.ServeHTTP(compRec, compReq)
	if compRec.Code != http.StatusNoContent {
		t.Fatalf("PATCH completed-only = %d, body=%s", compRec.Code, compRec.Body.String())
	}
	if readSvc.lastUpdateReq.Locator.Type != "" || readSvc.lastUpdateReq.Completed == nil || !*readSvc.lastUpdateReq.Completed {
		t.Fatalf("unexpected completion-only req: %+v", readSvc.lastUpdateReq)
	}

	// 4. Invalid bodies return 400 (including completion-only completed:false).
	for _, bad := range []string{``, `{}`, `{"completed":false}`, `{"page":null,"completed":false}`, `{"page":0}`, `{"page":-3}`, `{"page":null}`, `{"page":null,"completed":null}`, `not-json`, `{"completed":true} trailing`} {
		r := httptest.NewRequest(http.MethodPatch, "/komga/api/v1/books/vol-1/read-progress", strings.NewReader(bad))
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Errorf("PATCH body %q = %d, want 400", bad, w.Code)
		}
	}

	// 5. Missing book returns 404 on PATCH and DELETE.
	mPatch := httptest.NewRequest(http.MethodPatch, "/komga/api/v1/books/missing/read-progress", strings.NewReader(`{"completed":true}`))
	mPatch.Header.Set("Authorization", basicHeader())
	mPatchW := httptest.NewRecorder()
	h.ServeHTTP(mPatchW, mPatch)
	if mPatchW.Code != http.StatusNotFound {
		t.Errorf("PATCH missing = %d, want 404", mPatchW.Code)
	}
	mDel := httptest.NewRequest(http.MethodDelete, "/komga/api/v1/books/missing/read-progress", nil)
	mDel.Header.Set("Authorization", basicHeader())
	mDelW := httptest.NewRecorder()
	h.ServeHTTP(mDelW, mDel)
	if mDelW.Code != http.StatusNotFound {
		t.Errorf("DELETE missing = %d, want 404", mDelW.Code)
	}

	// 6. DELETE calls MarkAsUnreadWithSource with source "KOMGA" and returns 204.
	delReq := httptest.NewRequest(http.MethodDelete, "/komga/api/v1/books/vol-1/read-progress", nil)
	delReq.Header.Set("Authorization", basicHeader())
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNoContent || readSvc.lastDeleteVol != "vol-1" || readSvc.lastDeleteSource != "KOMGA" {
		t.Fatalf("DELETE vol-1 = (%d, %q, %q), want (204, vol-1, KOMGA)", delRec.Code, readSvc.lastDeleteVol, readSvc.lastDeleteSource)
	}

	// 7. Cross-site browser PATCH/DELETE rejected with 403.
	for _, m := range []string{http.MethodPatch, http.MethodDelete} {
		r := httptest.NewRequest(m, "/komga/api/v1/books/vol-1/read-progress", strings.NewReader(`{"completed":true}`))
		r.Header.Set("Authorization", basicHeader())
		r.Header.Set("Origin", "https://evil.example")
		r.Header.Set("Sec-Fetch-Site", "cross-site")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusForbidden {
			t.Errorf("cross-site %s = %d, want 403", m, w.Code)
		}
	}

	// 8. Read-only role gets 403 on PATCH (before body decode) and DELETE.
	readOnlyRole := domain.Role{ID: "r-ro", Name: "ReadOnly", Permissions: []domain.Permission{domain.PermissionLibraryRead}}
	roPrincipal := domain.NewPrincipal(domain.User{ID: "u-ro", Username: "reader"}, []domain.Role{readOnlyRole}, domain.CredentialKindPassword, "c-ro", nil)
	hRO := makeServer(roPrincipal).Handler()
	for _, m := range []string{http.MethodPatch, http.MethodDelete} {
		r := httptest.NewRequest(m, "/komga/api/v1/books/vol-1/read-progress", strings.NewReader(`invalid-body`))
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		hRO.ServeHTTP(w, r)
		if w.Code != http.StatusForbidden {
			t.Errorf("read-only %s = %d, want 403", m, w.Code)
		}
	}
}

func TestKomgaBookFileDelivery(t *testing.T) {
	payload := []byte("PK\x03\x040123456789abcdef-cbz-bytes")
	pageSvc := &fakePageService{
		files:     map[string][]byte{"vol-1": payload},
		fileNames: map[string]string{"vol-1": "Sample Vol 01.cbz"},
	}
	makeServer := func(p *domain.Principal) *api.Server {
		t.Helper()
		mod := komga.NewModule(&app.Services{
			Library: &fakeLibraryService{},
			Pages:   pageSvc,
		}, komga.Options{
			Authenticators: []module.Authenticator{&staticBasicAuth{principal: p}},
		})
		reg := module.NewRegistry()
		if err := reg.Register(mod); err != nil {
			t.Fatalf("register komga: %v", err)
		}
		srv, err := api.NewServer(api.ServerOptions{
			Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080/comics"},
			Registry: reg,
		})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		return srv
	}

	h := makeServer(readerPrincipal()).Handler()

	// 1. Whole-file download returns original bytes and expected headers.
	req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /file = %d, body=%s", rec.Code, rec.Body.String())
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("GET /file body mismatch: got %q, want %q", rec.Body.Bytes(), payload)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/zip" {
		t.Errorf("Content-Type = %q, want application/zip", ct)
	}
	if ar := rec.Header().Get("Accept-Ranges"); ar != "bytes" {
		t.Errorf("Accept-Ranges = %q, want bytes", ar)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "private, no-cache" {
		t.Errorf("Cache-Control = %q, want private, no-cache", cc)
	}
	if nso := rec.Header().Get("X-Content-Type-Options"); nso != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q, want nosniff", nso)
	}
	if et := rec.Header().Get("ETag"); et != `"vol-1-file"` {
		t.Errorf("ETag = %q, want \"vol-1-file\"", et)
	}
	if disp := rec.Header().Get("Content-Disposition"); disp != `attachment; filename="Sample Vol 01.cbz"` {
		t.Errorf("Content-Disposition = %q", disp)
	}

	// 2. Satisfiable Range returns 206 with exact bytes and Content-Range.
	rReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
	rReq.Header.Set("Authorization", basicHeader())
	rReq.Header.Set("Range", "bytes=4-13")
	rRec := httptest.NewRecorder()
	h.ServeHTTP(rRec, rReq)
	if rRec.Code != http.StatusPartialContent {
		t.Fatalf("Range GET = %d, want 206", rRec.Code)
	}
	wantCR := fmt.Sprintf("bytes 4-13/%d", len(payload))
	if cr := rRec.Header().Get("Content-Range"); cr != wantCR {
		t.Errorf("Content-Range = %q, want %q", cr, wantCR)
	}
	if !bytes.Equal(rRec.Body.Bytes(), payload[4:14]) {
		t.Errorf("Range body = %q, want %q", rRec.Body.Bytes(), payload[4:14])
	}

	// 3. Unsatisfiable Range returns 416.
	badR := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
	badR.Header.Set("Authorization", basicHeader())
	badR.Header.Set("Range", fmt.Sprintf("bytes=%d-", len(payload)+10))
	badW := httptest.NewRecorder()
	h.ServeHTTP(badW, badR)
	if badW.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("unsatisfiable Range GET = %d, want 416", badW.Code)
	}
	want416 := fmt.Sprintf("bytes */%d", len(payload))
	if cr := badW.Header().Get("Content-Range"); cr != want416 {
		t.Errorf("416 Content-Range = %q, want %q", cr, want416)
	}

	// 4. Conditional If-None-Match returns 304 and HEAD returns headers without body.
	inmReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
	inmReq.Header.Set("Authorization", basicHeader())
	inmReq.Header.Set("If-None-Match", `"vol-1-file"`)
	inmRec := httptest.NewRecorder()
	h.ServeHTTP(inmRec, inmReq)
	if inmRec.Code != http.StatusNotModified {
		t.Errorf("If-None-Match = %d, want 304", inmRec.Code)
	}

	headReq := httptest.NewRequest(http.MethodHead, "/komga/api/v1/books/vol-1/file", nil)
	headReq.Header.Set("Authorization", basicHeader())
	headRec := httptest.NewRecorder()
	h.ServeHTTP(headRec, headReq)
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 || headRec.Header().Get("Content-Length") != strconv.Itoa(len(payload)) {
		t.Errorf("HEAD /file = (%d, body=%d, cl=%q)", headRec.Code, headRec.Body.Len(), headRec.Header().Get("Content-Length"))
	}

	// 5. Named /file/{name} under configured subpath uses name only for presentation and sanitizes it.
	for _, tc := range []struct {
		path     string
		wantDisp string
	}{
		{"/comics/komga/api/v1/books/vol-1/file/Display.cbz", `attachment; filename=Display.cbz`},
		{"/comics/komga/api/v1/books/vol-1/file/evil.html", `attachment; filename=evil.html`},
		{"/comics/komga/api/v1/books/vol-1/file/..%2F..%2Fother.cbz", `attachment; filename=other.cbz`},
		{"/comics/komga/api/v1/books/vol-1/file/%2E%2E", `attachment; filename="Sample Vol 01.cbz"`},
		{"/comics/komga/api/v1/books/vol-1/file/%E6%BC%AB%E7%94%BB%20v01.cbz", `attachment; filename*=utf-8''%E6%BC%AB%E7%94%BB%20v01.cbz`},
	} {
		nr := httptest.NewRequest(http.MethodGet, tc.path, nil)
		nr.Header.Set("Authorization", basicHeader())
		nw := httptest.NewRecorder()
		h.ServeHTTP(nw, nr)
		if nw.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, body=%s", tc.path, nw.Code, nw.Body.String())
		}
		if !bytes.Equal(nw.Body.Bytes(), payload) {
			t.Errorf("GET %s body mismatch", tc.path)
		}
		if ct := nw.Header().Get("Content-Type"); ct != "application/zip" {
			t.Errorf("GET %s Content-Type = %q, want application/zip", tc.path, ct)
		}
		if got := nw.Header().Get("Content-Disposition"); got != tc.wantDisp {
			t.Errorf("GET %s Content-Disposition = %q, want %q", tc.path, got, tc.wantDisp)
		}
	}

	// 6. Missing / restricted / malformed routes return adapter JSON 404.
	for _, path := range []string{
		"/komga/api/v1/books/missing/file",
		"/comics/komga/api/v1/books/missing/file/name.cbz",
		"/komga/api/v1/books/vol-1/file/",
		"/comics/komga/api/v1/books/vol-1/file/%2F",
		"/komga/api/v1/books/vol-1/file/a/b",
	} {
		mr := httptest.NewRequest(http.MethodGet, path, nil)
		mr.Header.Set("Authorization", basicHeader())
		mw := httptest.NewRecorder()
		h.ServeHTTP(mw, mr)
		if mw.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, mw.Code)
		}
		if !strings.Contains(mw.Header().Get("Content-Type"), "application/json") {
			t.Errorf("GET %s Content-Type = %q, want JSON", path, mw.Header().Get("Content-Type"))
		}
		var errBody map[string]string
		if err := json.Unmarshal(mw.Body.Bytes(), &errBody); err != nil || errBody["error"] != "not found" {
			t.Errorf("GET %s body = %q, want JSON not found", path, mw.Body.String())
		}
	}

	// 7. Unauthenticated returns 401 with Basic challenge; missing library:read returns 403.
	unauth := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
	unauthW := httptest.NewRecorder()
	h.ServeHTTP(unauthW, unauth)
	if unauthW.Code != http.StatusUnauthorized || !strings.HasPrefix(unauthW.Header().Get("WWW-Authenticate"), "Basic") {
		t.Errorf("unauthenticated GET /file = (%d, %q)", unauthW.Code, unauthW.Header().Get("WWW-Authenticate"))
	}

	noReadRole := domain.Role{ID: "r-none", Name: "None", Permissions: nil}
	noReadPrincipal := domain.NewPrincipal(domain.User{ID: "u-no-read", Username: "reader"}, []domain.Role{noReadRole}, domain.CredentialKindPassword, "c-nr", nil)
	hNR := makeServer(noReadPrincipal).Handler()
	nrReq := httptest.NewRequest(http.MethodGet, "/komga/api/v1/books/vol-1/file", nil)
	nrReq.Header.Set("Authorization", basicHeader())
	nrW := httptest.NewRecorder()
	hNR.ServeHTTP(nrW, nrReq)
	if nrW.Code != http.StatusForbidden {
		t.Errorf("no-read GET /file = %d, want 403", nrW.Code)
	}
}

// TestKomgaWorkerWaitBusyReturns503JSON verifies the Komga HTTP boundary contract
// when page conversion or thumbnail generation returns app.ErrServiceBusy (M1-AC20).
// Bounded wait timing and background worker continuation are covered by service tests
// in internal/library/pages_test.go and internal/library/curation/covers_test.go.
func TestKomgaWorkerWaitBusyReturns503JSON(t *testing.T) {
	lib, cur, ks := seedFixture()
	pageSvc := &fakePageService{}
	reg := module.NewRegistry()
	_ = reg.Register(api.NewSystemModule())
	_ = reg.Register(komga.NewModule(&app.Services{
		Library:      lib,
		Curation:     cur,
		KomgaSession: ks,
		Pages:        pageSvc,
	}, komga.Options{
		Authenticators: []module.Authenticator{&staticBasicAuth{principal: readerPrincipal()}},
	}))
	srv, err := api.NewServer(api.ServerOptions{
		Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	h := srv.Handler()

	assertBusy503 := func(t *testing.T, target string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("Authorization", basicHeader())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("GET %s = %d, want 503 (body=%s)", target, rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("GET %s Content-Type = %q, want application/json", target, ct)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("GET %s invalid JSON body %q: %v", target, rec.Body.String(), err)
		}
		if body["error"] != "service unavailable" {
			t.Fatalf("GET %s error = %q, want %q", target, body["error"], "service unavailable")
		}
	}

	t.Run("page_convert_busy", func(t *testing.T) {
		pageSvc.openErr = app.ErrServiceBusy
		cur.err = nil
		assertBusy503(t, "/komga/api/v1/books/vol-1/pages/1?convert=png")
		if pageSvc.lastConvert != "png" {
			t.Errorf("lastConvert = %q, want png", pageSvc.lastConvert)
		}
	})

	t.Run("page_stream_wrapped_busy", func(t *testing.T) {
		pageSvc.openErr = fmt.Errorf("worker wait timed out: %w", app.ErrServiceBusy)
		cur.err = nil
		assertBusy503(t, "/komga/api/v1/books/vol-1/pages/1")
	})

	t.Run("series_thumbnail_busy", func(t *testing.T) {
		pageSvc.openErr = nil
		cur.err = app.ErrServiceBusy
		assertBusy503(t, "/komga/api/v1/series/ser-1/thumbnail")
	})

	t.Run("book_thumbnail_wrapped_busy", func(t *testing.T) {
		pageSvc.openErr = nil
		cur.err = fmt.Errorf("cover pool busy: %w", app.ErrServiceBusy)
		assertBusy503(t, "/komga/api/v1/books/vol-1/thumbnail")
	})
}

func TestKomgaUnknownRangeDiagnosticsAndHumanNumberLabel(t *testing.T) {
	lib, cur, ks := seedFixture()
	band := domain.NumberSortBandUnknownRange
	pos31 := 31.0
	lib.series = append(lib.series, app.Series{
		ID:        "ser-amb",
		LibraryID: "lib-1",
		Title:     "Ambiguous Mixed",
		TitleSort: "Ambiguous Mixed",
		Status:    "ONGOING",
		Genres:    []string{},
		Tags:      []string{},
		Diagnostics: &app.SeriesDiagnostics{
			MixedUnknownChapterRange: true,
			Code:                     string(domain.EventSeriesRangeAmbiguous),
		},
	})
	serAmb := "ser-amb"
	lib.volumes = append(lib.volumes, app.Volume{
		ID:                    "vol-amb-unk",
		LibraryID:             "lib-1",
		SeriesID:              &serAmb,
		Kind:                  "VOLUME",
		Number:                nil,
		NumberSort:            0.76190476,
		NumberSortBand:        &band,
		PrimaryPosition:       &pos31,
		SeriesHasUnknownRange: true,
		Title:                 "Volume 31",
		PageCount:             10,
		AssetCount:            1,
		SelectedAssetFormat:   "CBZ",
		SelectedAssetName:     "v31.cbz",
	})
	readSvc := &fakeReadingService{
		summary: map[string]*app.SeriesProgressSummary{
			"ser-1":   {BooksCount: 3, BooksUnreadCount: 3, MaxNumberSort: 4},
			"ser-amb": {BooksCount: 1, BooksUnreadCount: 1, MaxNumberSort: 0.76190476, HasUnknownRangeVolumes: true},
		},
	}
	reg := module.NewRegistry()
	_ = reg.Register(api.NewSystemModule())
	_ = reg.Register(komga.NewModule(&app.Services{
		Library:      lib,
		Curation:     cur,
		KomgaSession: ks,
		Reading:      readSvc,
	}, komga.Options{
		Authenticators: []module.Authenticator{&staticBasicAuth{principal: readerPrincipal()}},
	}))
	srv, err := api.NewServer(api.ServerOptions{
		Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
		Registry: reg,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	h := srv.Handler()

	doGet := func(target string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("Authorization", basicHeader())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Clean series omits diagnostic header.
	for _, target := range []string{
		"/komga/api/v1/series/ser-1",
		"/komga/api/v1/series/ser-1/books",
		"/komga/api/v1/books/vol-1",
		"/komga/api/v2/series/ser-1/read-progress/tachiyomi",
	} {
		rec := doGet(target)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d", target, rec.Code)
		}
		if got := rec.Header().Get(komga.DiagnosticHeader); got != "" {
			t.Fatalf("GET %s unexpectedly returned %s=%q", target, komga.DiagnosticHeader, got)
		}
	}

	// Ambiguous mixed series surfaces diagnostic header across all four endpoints.
	for _, target := range []string{
		"/komga/api/v1/series/ser-amb",
		"/komga/api/v1/series/ser-amb/books",
		"/komga/api/v1/books/vol-amb-unk",
		"/komga/api/v2/series/ser-amb/read-progress/tachiyomi",
	} {
		rec := doGet(target)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d (body=%s)", target, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get(komga.DiagnosticHeader); got != komga.DiagnosticMixedUnknownChapterRange {
			t.Fatalf("GET %s diagnostic header = %q, want %q", target, got, komga.DiagnosticMixedUnknownChapterRange)
		}
	}

	// Human metadata.number preserves PrimaryPosition ("31") when intrinsic Number is nil and book is in unknown-range band.
	rec := doGet("/komga/api/v1/books/vol-amb-unk")
	var book komga.BookDto
	if err := json.Unmarshal(rec.Body.Bytes(), &book); err != nil {
		t.Fatalf("decode book: %v", err)
	}
	if book.Metadata.Number != "31" || book.Metadata.NumberSort != 0.76190476 {
		t.Fatalf("book numbering = (number=%q, numberSort=%v), want (31, 0.76190476)", book.Metadata.Number, book.Metadata.NumberSort)
	}

	// Unrepresentable unknown-range band surfaces the unrepresentable diagnostic header across all four endpoints.
	lib.series[len(lib.series)-1].Diagnostics.PrecisionExhausted = true
	unrepBand := domain.NumberSortBandUnknownRangeUnrepresentable
	lib.volumes[len(lib.volumes)-1].NumberSortBand = &unrepBand
	lib.volumes[len(lib.volumes)-1].SeriesUnknownUnrepresentable = true
	readSvc.summary["ser-amb"].UnknownRangeUnrepresentable = true
	for _, target := range []string{
		"/komga/api/v1/series/ser-amb",
		"/komga/api/v1/series/ser-amb/books",
		"/komga/api/v1/books/vol-amb-unk",
		"/komga/api/v2/series/ser-amb/read-progress/tachiyomi",
	} {
		rec := doGet(target)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s (unrepresentable) = %d", target, rec.Code)
		}
		if got := rec.Header().Get(komga.DiagnosticHeader); got != komga.DiagnosticMixedUnknownChapterRangeUnrepresentable {
			t.Fatalf("GET %s unrepresentable diagnostic header = %q, want %q", target, got, komga.DiagnosticMixedUnknownChapterRangeUnrepresentable)
		}
	}
}

type flushRecordingWriter struct {
	header      http.Header
	buf         bytes.Buffer
	statusCode  int
	wroteHeader bool
	writeCount  int
	flushCount  int
	diagAtWrite string
}

func newFlushRecordingWriter() *flushRecordingWriter {
	return &flushRecordingWriter{header: make(http.Header)}
}

func (w *flushRecordingWriter) Header() http.Header { return w.header }

func (w *flushRecordingWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.statusCode = code
}

func (w *flushRecordingWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if w.writeCount == 0 {
		w.diagAtWrite = w.header.Get(komga.DiagnosticHeader)
	}
	w.writeCount++
	return w.buf.Write(p)
}

func (w *flushRecordingWriter) Flush() {
	w.flushCount++
}

func TestKomgaPaginationBoundsOverflowAndStreaming(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	ser1 := "ser-1"
	const seriesCount = 5
	const bookCount = 4
	lib := &fakeLibraryService{
		libraries: []app.Library{{ID: "lib-1", Name: "Manga", State: "ONLINE", CreatedAt: now}},
		series:    make([]app.Series, seriesCount),
		volumes:   make([]app.Volume, bookCount),
		counts:    map[string]app.SeriesBookCounts{},
	}
	for i := range seriesCount {
		id := fmt.Sprintf("ser-%d", i+1)
		lib.series[i] = app.Series{
			ID:        id,
			LibraryID: "lib-1",
			Title:     fmt.Sprintf("Series %d", i+1),
			TitleSort: fmt.Sprintf("Series %02d", i+1),
			Status:    "ONGOING",
			CreatedAt: now,
			UpdatedAt: now,
		}
	}
	for i := range bookCount {
		pos := float64(i + 1)
		lib.volumes[i] = app.Volume{
			ID:                fmt.Sprintf("vol-%d", i+1),
			LibraryID:         "lib-1",
			SeriesID:          &ser1,
			SeriesMemberships: []app.SeriesMembership{{SeriesID: ser1, IsPrimary: true, Kind: "SERIES", Position: &pos}},
			Number:            &pos,
			NumberSort:        pos,
			PageCount:         10,
			AssetCount:        1,
			CreatedAt:         now,
			UpdatedAt:         now,
		}
	}

	srv := newTestServer(t, "http://localhost:8080/comics", lib, &fakeCurationService{}, &fakeKomgaSessionSvc{token: "tok"})
	h := srv.Handler()
	doReq := func(method, target, body string) *httptest.ResponseRecorder {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, target, rdr)
		req.Header.Set("Authorization", basicHeader())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. First, middle, exact-fit final, and first empty page past end on books (4 items, size=2).
	for _, tc := range []struct {
		page      int
		wantLen   int
		wantFirst bool
		wantLast  bool
		wantEmpty bool
		wantIDs   []string
	}{
		{page: 0, wantLen: 2, wantFirst: true, wantLast: false, wantEmpty: false, wantIDs: []string{"vol-1", "vol-2"}},
		{page: 1, wantLen: 2, wantFirst: false, wantLast: true, wantEmpty: false, wantIDs: []string{"vol-3", "vol-4"}},
		{page: 2, wantLen: 0, wantFirst: false, wantLast: true, wantEmpty: true, wantIDs: nil},
	} {
		rec := doReq(http.MethodGet, fmt.Sprintf("/comics/komga/api/v1/series/ser-1/books?page=%d&size=2", tc.page), "")
		if rec.Code != http.StatusOK {
			t.Fatalf("books page=%d status = %d, body=%s", tc.page, rec.Code, rec.Body.String())
		}
		var pg komga.SpringPage[komga.BookDto]
		if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
			t.Fatalf("decode books page=%d: %v", tc.page, err)
		}
		if len(pg.Content) != tc.wantLen || pg.NumberOfElements != tc.wantLen || pg.TotalElements != bookCount || pg.TotalPages != 2 ||
			pg.First != tc.wantFirst || pg.Last != tc.wantLast || pg.Empty != tc.wantEmpty || pg.Number != tc.page || pg.Size != 2 ||
			pg.Pageable.Offset != int64(tc.page*2) {
			t.Fatalf("books page=%d envelope mismatch: %+v", tc.page, pg)
		}
		for i, wantID := range tc.wantIDs {
			if pg.Content[i].ID != wantID {
				t.Fatalf("books page=%d content[%d] = %q, want %q", tc.page, i, pg.Content[i].ID, wantID)
			}
		}
	}

	// 2. First, later, final (partial), and first empty page past end on series (5 items, size=2).
	for _, tc := range []struct {
		page      int
		wantLen   int
		wantFirst bool
		wantLast  bool
		wantEmpty bool
		wantIDs   []string
	}{
		{page: 0, wantLen: 2, wantFirst: true, wantLast: false, wantEmpty: false, wantIDs: []string{"ser-1", "ser-2"}},
		{page: 1, wantLen: 2, wantFirst: false, wantLast: false, wantEmpty: false, wantIDs: []string{"ser-3", "ser-4"}},
		{page: 2, wantLen: 1, wantFirst: false, wantLast: true, wantEmpty: false, wantIDs: []string{"ser-5"}},
		{page: 3, wantLen: 0, wantFirst: false, wantLast: true, wantEmpty: true, wantIDs: nil},
	} {
		rec := doReq(http.MethodPost, fmt.Sprintf("/comics/komga/api/v1/series/list?page=%d&size=2", tc.page), `{}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("series page=%d status = %d, body=%s", tc.page, rec.Code, rec.Body.String())
		}
		var pg komga.SpringPage[komga.SeriesDto]
		if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
			t.Fatalf("decode series page=%d: %v", tc.page, err)
		}
		if len(pg.Content) != tc.wantLen || pg.TotalElements != seriesCount || pg.TotalPages != 3 ||
			pg.First != tc.wantFirst || pg.Last != tc.wantLast || pg.Empty != tc.wantEmpty || pg.Number != tc.page {
			t.Fatalf("series page=%d envelope mismatch: %+v", tc.page, pg)
		}
		for i, wantID := range tc.wantIDs {
			if pg.Content[i].ID != wantID {
				t.Fatalf("series page=%d content[%d] = %q, want %q", tc.page, i, pg.Content[i].ID, wantID)
			}
		}
	}

	// 3. Hard maximum cap clamping for both large and overflowing size values.
	for _, sizeVal := range []string{"9999", "999999999999999999999999"} {
		for _, route := range []struct {
			method string
			path   string
			body   string
			check  func() int
		}{
			{http.MethodGet, "/comics/komga/api/v1/series?size=" + sizeVal, "", func() int { return lib.lastSeriesFilter.Limit }},
			{http.MethodPost, "/comics/komga/api/v1/series/list?size=" + sizeVal, `{}`, func() int { return lib.lastSeriesFilter.Limit }},
			{http.MethodGet, "/comics/komga/api/v1/books?size=" + sizeVal, "", func() int { return lib.lastVolumeFilter.Limit }},
			{http.MethodPost, "/comics/komga/api/v1/books/list?size=" + sizeVal, `{}`, func() int { return lib.lastVolumeFilter.Limit }},
			{http.MethodGet, "/comics/komga/api/v1/series/ser-1/books?size=" + sizeVal, "", func() int { return lib.lastVolumeFilter.Limit }},
		} {
			rec := doReq(route.method, route.path, route.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("%s %s status = %d, body=%s", route.method, route.path, rec.Code, rec.Body.String())
			}
			if got := route.check(); got != app.MaxLibraryPageLimit {
				t.Fatalf("%s %s limit = %d, want %d", route.method, route.path, got, app.MaxLibraryPageLimit)
			}
		}
	}

	// 4. Last valid page passes exact offset; overflowing/wraparound pages return 400 without querying storage.
	const testSize = 4
	lastValidPage := math.MaxInt32 / testSize
	firstInvalidPage := lastValidPage + 1

	lib.listSeriesCalls = 0
	okRec := doReq(http.MethodGet, fmt.Sprintf("/comics/komga/api/v1/series?page=%d&size=%d", lastValidPage, testSize), "")
	if okRec.Code != http.StatusOK || lib.listSeriesCalls != 1 || lib.lastSeriesFilter.Offset != lastValidPage*testSize {
		t.Fatalf("last valid page = (%d, calls=%d, offset=%d), want (200, 1, %d)",
			okRec.Code, lib.listSeriesCalls, lib.lastSeriesFilter.Offset, lastValidPage*testSize)
	}

	lib.listSeriesCalls = 0
	lib.listVolumesCalls = 0
	for _, route := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/comics/komga/api/v1/series", ""},
		{http.MethodPost, "/comics/komga/api/v1/series/list", `{}`},
		{http.MethodGet, "/comics/komga/api/v1/books", ""},
		{http.MethodPost, "/comics/komga/api/v1/books/list", `{}`},
		{http.MethodGet, "/comics/komga/api/v1/series/ser-1/books", ""},
		{http.MethodGet, "/comics/komga/api/v1/collections", ""},
		{http.MethodGet, "/comics/komga/api/v1/readlists", ""},
	} {
		for _, query := range []string{
			fmt.Sprintf("?page=%d&size=%d", firstInvalidPage, testSize),
			"?page=4611686018427387904&size=4",
			"?page=999999999999999999999999&size=20",
			"?page=999999999999999999999999&size=0",
		} {
			rec := doReq(route.method, route.path+query, route.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s %s%s status = %d, want 400 (body=%s)", route.method, route.path, query, rec.Code, rec.Body.String())
			}
		}
	}
	if lib.listSeriesCalls != 0 || lib.listVolumesCalls != 0 {
		t.Fatalf("overflowing page queried storage: seriesCalls=%d volumeCalls=%d", lib.listSeriesCalls, lib.listVolumesCalls)
	}

	// 5. unpaged=true streams incrementally with flushes, preserves diagnostic header, honors HEAD, and enforces cap.
	const bigTotal = app.MaxLibraryPageLimit + 5
	lib.series[0].Diagnostics = &app.SeriesDiagnostics{MixedUnknownChapterRange: true}
	lib.volumes = make([]app.Volume, bigTotal)
	for i := range bigTotal {
		pos := float64(i + 1)
		lib.volumes[i] = app.Volume{
			ID:                fmt.Sprintf("vol-%03d", i+1),
			LibraryID:         "lib-1",
			SeriesID:          &ser1,
			SeriesMemberships: []app.SeriesMembership{{SeriesID: ser1, IsPrimary: true, Kind: "SERIES", Position: &pos}},
			Number:            &pos,
			NumberSort:        pos,
			PageCount:         10,
			AssetCount:        1,
			CreatedAt:         now,
			UpdatedAt:         now,
		}
	}

	fw := newFlushRecordingWriter()
	streamReq := httptest.NewRequest(http.MethodGet, "/comics/komga/api/v1/series/ser-1/books?unpaged=true&media_status=READY&deleted=false", nil)
	streamReq.Header.Set("Authorization", basicHeader())
	h.ServeHTTP(fw, streamReq)
	if fw.statusCode != http.StatusOK {
		t.Fatalf("stream unpaged status = %d, body=%s", fw.statusCode, fw.buf.String())
	}
	if fw.flushCount < 2 || fw.writeCount < app.MaxLibraryPageLimit {
		t.Fatalf("expected incremental streaming writes/flushes, got writeCount=%d flushCount=%d", fw.writeCount, fw.flushCount)
	}
	if fw.diagAtWrite != komga.DiagnosticMixedUnknownChapterRange {
		t.Fatalf("diagnostic header at first write = %q, want %q", fw.diagAtWrite, komga.DiagnosticMixedUnknownChapterRange)
	}
	var streamedPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(fw.buf.Bytes(), &streamedPage); err != nil {
		t.Fatalf("unmarshal streamed unpaged response: %v", err)
	}
	if len(streamedPage.Content) != app.MaxLibraryPageLimit || streamedPage.Size != app.MaxLibraryPageLimit ||
		streamedPage.NumberOfElements != app.MaxLibraryPageLimit || streamedPage.TotalElements != bigTotal ||
		!streamedPage.First || streamedPage.Last || !streamedPage.Pageable.Unpaged || streamedPage.Pageable.Paged ||
		streamedPage.Empty {
		t.Fatalf("unexpected streamed capped page: len=%d size=%d noe=%d total=%d first=%v last=%v unpaged=%v paged=%v empty=%v",
			len(streamedPage.Content), streamedPage.Size, streamedPage.NumberOfElements, streamedPage.TotalElements,
			streamedPage.First, streamedPage.Last, streamedPage.Pageable.Unpaged, streamedPage.Pageable.Paged, streamedPage.Empty)
	}

	headRec := doReq(http.MethodHead, "/comics/komga/api/v1/series/ser-1/books?unpaged=true&media_status=READY&deleted=false", "")
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
		t.Fatalf("HEAD unpaged = (%d, len=%d), want (200, 0)", headRec.Code, headRec.Body.Len())
	}
}

type failingFlushWriter struct {
	header            http.Header
	buf               bytes.Buffer
	statusCode        int
	wroteHeader       bool
	writeCount        int
	flushCount        int
	writesAfterFlush  int
	flushesAfterFlush int
	flushTriggered    bool
	flushErr          error
	onFlush           func()
}

func newFailingFlushWriter(flushErr error, onFlush func()) *failingFlushWriter {
	return &failingFlushWriter{
		header:   make(http.Header),
		flushErr: flushErr,
		onFlush:  onFlush,
	}
}

func (w *failingFlushWriter) Header() http.Header { return w.header }

func (w *failingFlushWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.statusCode = code
}

func (w *failingFlushWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	w.writeCount++
	if w.flushTriggered {
		w.writesAfterFlush++
	}
	return w.buf.Write(p)
}

func (w *failingFlushWriter) FlushError() error {
	w.flushCount++
	if !w.flushTriggered {
		w.flushTriggered = true
		if w.onFlush != nil {
			w.onFlush()
		}
		return w.flushErr
	}
	w.flushesAfterFlush++
	return w.flushErr
}

type nonFlushingWriter struct {
	header      http.Header
	buf         bytes.Buffer
	statusCode  int
	wroteHeader bool
}

func (w *nonFlushingWriter) Header() http.Header { return w.header }

func (w *nonFlushingWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.statusCode = code
}

func (w *nonFlushingWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.buf.Write(p)
}

func TestKomgaLibrariesContinuationAndBounds(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	const totalLibs = app.MaxLibraryPageLimit + 1 // 201
	libs := make([]app.Library, totalLibs)
	for i := range totalLibs {
		libs[i] = app.Library{
			ID:        fmt.Sprintf("lib-%03d", i+1),
			Name:      fmt.Sprintf("Library %03d", i+1),
			State:     "ONLINE",
			CreatedAt: now,
		}
	}
	libSvc := &fakeLibraryService{libraries: libs}
	srv := newTestServer(t, "http://localhost:8080/comics", libSvc, &fakeCurationService{}, &fakeKomgaSessionSvc{token: "tok"})
	h := srv.Handler()

	getLibs := func(target string) (*httptest.ResponseRecorder, []komga.LibraryDto) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("Authorization", basicHeader())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var out []komga.LibraryDto
		if rec.Code == http.StatusOK {
			if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
				t.Fatalf("unmarshal %s: %v (body=%s)", target, err, rec.Body.String())
			}
		}
		return rec, out
	}

	// Default no-argument request preserves existing plain array shape and returns lib-001..lib-200.
	rec0, page0 := getLibs("/comics/komga/api/v1/libraries")
	if rec0.Code != http.StatusOK || len(page0) != app.MaxLibraryPageLimit ||
		page0[0].ID != "lib-001" || page0[len(page0)-1].ID != "lib-200" ||
		libSvc.lastLibraryFilter.Limit != app.MaxLibraryPageLimit || libSvc.lastLibraryFilter.Offset != 0 {
		t.Fatalf("default libraries = (code=%d len=%d filter=%+v)", rec0.Code, len(page0), libSvc.lastLibraryFilter)
	}

	// Later page reaches the 201st library with both explicit size=200 and omitted size.
	for _, target := range []string{
		"/comics/komga/api/v1/libraries?page=1&size=200",
		"/comics/komga/api/v1/libraries?page=1",
	} {
		rec1, page1 := getLibs(target)
		if rec1.Code != http.StatusOK || len(page1) != 1 || page1[0].ID != "lib-201" ||
			libSvc.lastLibraryFilter.Limit != app.MaxLibraryPageLimit || libSvc.lastLibraryFilter.Offset != app.MaxLibraryPageLimit {
			t.Fatalf("%s = (code=%d items=%+v filter=%+v)", target, rec1.Code, page1, libSvc.lastLibraryFilter)
		}
	}

	// First empty page past the end returns an empty JSON array.
	rec2, page2 := getLibs("/comics/komga/api/v1/libraries?page=2&size=200")
	if rec2.Code != http.StatusOK || page2 == nil || len(page2) != 0 ||
		libSvc.lastLibraryFilter.Limit != app.MaxLibraryPageLimit || libSvc.lastLibraryFilter.Offset != 2*app.MaxLibraryPageLimit {
		t.Fatalf("empty libraries page = (code=%d items=%+v filter=%+v)", rec2.Code, page2, libSvc.lastLibraryFilter)
	}

	// size=0, oversized, and overflowing size preserve the 200 cap on /libraries.
	for _, sizeVal := range []string{"0", "999", "999999999999999999999999"} {
		rec, page := getLibs("/comics/komga/api/v1/libraries?size=" + sizeVal)
		if rec.Code != http.StatusOK || len(page) != app.MaxLibraryPageLimit || libSvc.lastLibraryFilter.Limit != app.MaxLibraryPageLimit {
			t.Fatalf("size=%s libraries = (code=%d len=%d limit=%d)", sizeVal, rec.Code, len(page), libSvc.lastLibraryFilter.Limit)
		}
	}

	// Last valid page passes exact offset; overflowing/wraparound pages return 400 without querying storage.
	const testSize = 4
	lastValidPage := math.MaxInt32 / testSize
	libSvc.listLibrariesCalls = 0
	recValid, _ := getLibs(fmt.Sprintf("/comics/komga/api/v1/libraries?page=%d&size=%d", lastValidPage, testSize))
	if recValid.Code != http.StatusOK || libSvc.listLibrariesCalls != 1 || libSvc.lastLibraryFilter.Offset != lastValidPage*testSize {
		t.Fatalf("last valid libraries page = (code=%d calls=%d offset=%d)", recValid.Code, libSvc.listLibrariesCalls, libSvc.lastLibraryFilter.Offset)
	}
	libSvc.listLibrariesCalls = 0
	for _, query := range []string{
		fmt.Sprintf("?page=%d&size=%d", lastValidPage+1, testSize),
		"?page=4611686018427387904&size=4",
		"?page=999999999999999999999999&size=20",
	} {
		rec, _ := getLibs("/comics/komga/api/v1/libraries" + query)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET /libraries%s = %d, want 400", query, rec.Code)
		}
	}
	if libSvc.listLibrariesCalls != 0 {
		t.Fatalf("overflowing /libraries request queried storage %d times", libSvc.listLibrariesCalls)
	}
}

func TestKomgaUnpagedStreamFlushErrorCancellationAndNoFlusher(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	ser1 := "ser-1"
	const itemCount = 35 // triggers flush at item 16, item 32, and trailer
	lib := &fakeLibraryService{
		series:  make([]app.Series, itemCount),
		volumes: make([]app.Volume, itemCount),
	}
	for i := range itemCount {
		pos := float64(i + 1)
		lib.series[i] = app.Series{
			ID:        fmt.Sprintf("ser-%d", i+1),
			LibraryID: "lib-1",
			Title:     fmt.Sprintf("Series %d", i+1),
			TitleSort: fmt.Sprintf("Series %02d", i+1),
			Status:    "ONGOING",
			CreatedAt: now,
			UpdatedAt: now,
		}
		lib.volumes[i] = app.Volume{
			ID:                fmt.Sprintf("vol-%02d", i+1),
			LibraryID:         "lib-1",
			SeriesID:          &ser1,
			SeriesMemberships: []app.SeriesMembership{{SeriesID: ser1, IsPrimary: true, Kind: "SERIES", Position: &pos}},
			Number:            &pos,
			NumberSort:        pos,
			PageCount:         10,
			AssetCount:        1,
			CreatedAt:         now,
			UpdatedAt:         now,
		}
	}

	srv := newTestServer(t, "http://localhost:8080/comics", lib, &fakeCurationService{}, &fakeKomgaSessionSvc{token: "tok"})
	h := srv.Handler()

	routes := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "series_books", method: http.MethodGet, path: "/comics/komga/api/v1/series/ser-1/books?unpaged=true&media_status=READY&deleted=false"},
		{name: "series_list", method: http.MethodPost, path: "/comics/komga/api/v1/series/list?unpaged=true", body: `{}`},
	}

	for _, route := range routes {
		for _, tc := range []struct {
			name     string
			flushErr error
			cancel   bool
		}{
			{name: "flush_err_and_cancel", flushErr: io.ErrClosedPipe, cancel: true},
			{name: "flush_err_only", flushErr: io.ErrClosedPipe, cancel: false},
			{name: "cancel_only_at_flush", flushErr: nil, cancel: true},
		} {
			t.Run(route.name+"/"+tc.name, func(t *testing.T) {
				reqCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var rdr io.Reader
				if route.body != "" {
					rdr = strings.NewReader(route.body)
				}
				req := httptest.NewRequest(route.method, route.path, rdr).WithContext(reqCtx)
				req.Header.Set("Authorization", basicHeader())
				fw := newFailingFlushWriter(tc.flushErr, func() {
					if tc.cancel {
						cancel()
					}
				})
				h.ServeHTTP(fw, req)
				if fw.flushCount != 1 || fw.writesAfterFlush != 0 || fw.flushesAfterFlush != 0 {
					t.Fatalf("stream continued after %s: flushCount=%d writesAfterFlush=%d flushesAfterFlush=%d",
						tc.name, fw.flushCount, fw.writesAfterFlush, fw.flushesAfterFlush)
				}
				if strings.Contains(fw.buf.String(), `"totalElements"`) {
					t.Fatalf("interrupted stream wrote trailer unexpectedly: %s", fw.buf.String())
				}
			})
		}
	}

	// Optional flush support (http.ErrNotSupported) still emits the full valid SpringPage envelope.
	nf := &nonFlushingWriter{header: make(http.Header)}
	req := httptest.NewRequest(http.MethodGet, "/comics/komga/api/v1/series/ser-1/books?unpaged=true&media_status=READY&deleted=false", nil)
	req.Header.Set("Authorization", basicHeader())
	h.ServeHTTP(nf, req)
	if nf.statusCode != http.StatusOK {
		t.Fatalf("non-flushing writer status = %d, want 200", nf.statusCode)
	}
	var pg komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(nf.buf.Bytes(), &pg); err != nil {
		t.Fatalf("decode non-flushing response: %v", err)
	}
	if len(pg.Content) != itemCount || pg.TotalElements != itemCount || !pg.Last || !pg.Pageable.Unpaged {
		t.Fatalf("non-flushing response mismatch: len=%d total=%d last=%v unpaged=%v",
			len(pg.Content), pg.TotalElements, pg.Last, pg.Pageable.Unpaged)
	}
}

func TestKomgaStandaloneSeriesDiscoveryAndDetail(t *testing.T) {
	lib, _, ks := seedFixture()
	// Add a secondary-only volume, a missing standalone, and a filename-only standalone.
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	lib.volumes = append(lib.volumes,
		app.Volume{
			ID:        "vol-sec-only",
			LibraryID: "lib-1",
			SeriesMemberships: []app.SeriesMembership{
				{SeriesID: "ser-2", IsPrimary: false, Kind: "SERIES"},
			},
			Title:      "Secondary Only",
			PageCount:  12,
			AssetCount: 1,
			CreatedAt:  now,
			UpdatedAt:  now,
		},
		app.Volume{
			ID:        "vol-missing-st",
			LibraryID: "lib-1",
			Title:     "Missing Standalone",
			IsMissing: true,
			CreatedAt: now,
			UpdatedAt: now,
		},
		app.Volume{
			ID:                    "vol-file-st",
			LibraryID:             "lib-1",
			Title:                 "",
			SelectedAssetName:     "Alpha File.cbz",
			SelectedAssetFormat:   "CBZ",
			SelectedAssetFileSize: 1234,
			PageCount:             22,
			AssetCount:            1,
			CreatedAt:             now,
			UpdatedAt:             now,
		},
	)
	for i := range lib.volumes {
		if lib.volumes[i].ID == "vol-standalone" {
			lib.volumes[i].ReadProgress = &app.ReadingProgress{
				VolumeID:  "vol-standalone",
				Completed: true,
				Locator:   app.Locator{Type: "page", Page: 41, PageCount: 42},
				UpdatedAt: now,
			}
		}
	}

	cur := &fakeCurationService{data: []byte{0xFF, 0xD8, 0xFF, 0xE0}, seriesNotFound: true}
	srv := newTestServer(t, "http://localhost:8080/comics", lib, cur, ks)
	h := srv.Handler()

	doReq := func(method, target, body string) *httptest.ResponseRecorder {
		t.Helper()
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, target, rdr)
		req.Header.Set("Authorization", basicHeader())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. POST /series/list orders regular series and standalones together and never sends oneshot IDs to CountSeriesVolumes.
	rec := doReq(http.MethodPost, "/comics/komga/api/v1/series/list?page=0&size=2&sort=metadata.titleSort,asc", `{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST series/list p0 = %d (%s)", rec.Code, rec.Body.String())
	}
	var p0 komga.SpringPage[komga.SeriesDto]
	if err := json.Unmarshal(rec.Body.Bytes(), &p0); err != nil {
		t.Fatalf("unmarshal p0: %v", err)
	}
	if p0.TotalElements != 4 || p0.TotalPages != 2 || !p0.First || p0.Last {
		t.Fatalf("unexpected p0 meta: %+v", p0)
	}
	if !lib.lastSeriesFilter.IncludeStandalones {
		t.Fatal("expected IncludeStandalones=true on Komga series list")
	}
	if slices.Contains(lib.lastSeriesIDsCall, "vol-file-st") || slices.Contains(lib.lastSeriesIDsCall, "vol-standalone") {
		t.Fatalf("CountSeriesVolumes must not receive oneshot IDs, got %v", lib.lastSeriesIDsCall)
	}

	rec1 := doReq(http.MethodGet, "/comics/komga/api/v1/series?page=1&size=2&sort=metadata.titleSort,asc", "")
	if rec1.Code != http.StatusOK {
		t.Fatalf("GET series p1 = %d (%s)", rec1.Code, rec1.Body.String())
	}
	var p1 komga.SpringPage[komga.SeriesDto]
	if err := json.Unmarshal(rec1.Body.Bytes(), &p1); err != nil {
		t.Fatalf("unmarshal p1: %v", err)
	}
	gotIDs := []string{p0.Content[0].ID, p0.Content[1].ID, p1.Content[0].ID, p1.Content[1].ID}
	wantIDs := []string{"vol-file-st", "ser-2", "ser-1", "vol-standalone"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("mixed series/oneshot order = %v, want %v", gotIDs, wantIDs)
	}
	if !p0.Content[0].Oneshot || p0.Content[0].Name != "Alpha File" || p0.Content[0].BooksCount != 1 || p0.Content[0].BooksUnreadCount != 1 {
		t.Fatalf("unexpected filename oneshot DTO: %+v", p0.Content[0])
	}
	if !p1.Content[1].Oneshot || p1.Content[1].BooksCount != 1 || p1.Content[1].BooksReadCount != 1 || p1.Content[1].BooksUnreadCount != 0 {
		t.Fatalf("unexpected read oneshot DTO: %+v", p1.Content[1])
	}

	// 2. GET /series/{id} works for standalone (with filename fallback) and rejects non-standalone / missing / secondary-only.
	detRec := doReq(http.MethodGet, "/comics/komga/api/v1/series/vol-file-st", "")
	if detRec.Code != http.StatusOK {
		t.Fatalf("GET standalone series detail = %d (%s)", detRec.Code, detRec.Body.String())
	}
	var det komga.SeriesDto
	if err := json.Unmarshal(detRec.Body.Bytes(), &det); err != nil {
		t.Fatalf("unmarshal detail: %v", err)
	}
	if det.ID != "vol-file-st" || !det.Oneshot || det.Name != "Alpha File" || det.BooksCount != 1 || det.Metadata.TotalBookCount != nil {
		t.Fatalf("unexpected standalone detail DTO: %+v", det)
	}
	for _, badID := range []string{"vol-1", "vol-sec-only", "vol-missing-st"} {
		if r := doReq(http.MethodGet, "/comics/komga/api/v1/series/"+badID, ""); r.Code != http.StatusNotFound {
			t.Fatalf("GET /series/%s = %d, want 404", badID, r.Code)
		}
		if r := doReq(http.MethodGet, "/comics/komga/api/v1/series/"+badID+"/books", ""); r.Code != http.StatusNotFound {
			t.Fatalf("GET /series/%s/books = %d, want 404", badID, r.Code)
		}
		if r := doReq(http.MethodGet, "/comics/komga/api/v1/series/"+badID+"/thumbnail", ""); r.Code != http.StatusNotFound {
			t.Fatalf("GET /series/%s/thumbnail = %d, want 404", badID, r.Code)
		}
	}

	// 3. GET /series/{id}/books returns a usable one-book chapter list, preserving filters and paging bounds.
	bkRec := doReq(http.MethodGet, "/comics/komga/api/v1/series/vol-file-st/books?unpaged=true&media_status=READY&deleted=false", "")
	if bkRec.Code != http.StatusOK {
		t.Fatalf("GET standalone books = %d (%s)", bkRec.Code, bkRec.Body.String())
	}
	var bkPage komga.SpringPage[komga.BookDto]
	if err := json.Unmarshal(bkRec.Body.Bytes(), &bkPage); err != nil {
		t.Fatalf("unmarshal books: %v", err)
	}
	if bkPage.TotalElements != 1 || !bkPage.Last || !bkPage.Pageable.Unpaged || len(bkPage.Content) != 1 {
		t.Fatalf("unexpected standalone books page: %+v", bkPage)
	}
	b := bkPage.Content[0]
	if b.ID != "vol-file-st" || b.SeriesID != "vol-file-st" || !b.Oneshot || b.SeriesTitle != "Alpha File" || b.Media.PagesCount != 22 {
		t.Fatalf("unexpected standalone book DTO: %+v", b)
	}

	if r := doReq(http.MethodGet, "/comics/komga/api/v1/series/vol-file-st/books?deleted=true", ""); r.Code != http.StatusOK {
		t.Fatalf("GET standalone deleted=true books = %d", r.Code)
	} else {
		var dp komga.SpringPage[komga.BookDto]
		_ = json.Unmarshal(r.Body.Bytes(), &dp)
		if dp.TotalElements != 0 || !dp.Empty || !dp.Last {
			t.Fatalf("expected empty deleted=true books page, got %+v", dp)
		}
	}
	if r := doReq(http.MethodGet, "/comics/komga/api/v1/series/vol-file-st/books?size=0", ""); r.Code != http.StatusOK {
		t.Fatalf("GET standalone size=0 books = %d", r.Code)
	} else {
		var zp komga.SpringPage[komga.BookDto]
		_ = json.Unmarshal(r.Body.Bytes(), &zp)
		if zp.TotalElements != 1 || len(zp.Content) != 0 || !zp.Last {
			t.Fatalf("expected size=0 total=1 empty content, got %+v", zp)
		}
	}
	if r := doReq(http.MethodGet, "/comics/komga/api/v1/series/vol-file-st/books?page=1&size=20", ""); r.Code != http.StatusOK {
		t.Fatalf("GET standalone page=1 books = %d", r.Code)
	} else {
		var ep komga.SpringPage[komga.BookDto]
		_ = json.Unmarshal(r.Body.Bytes(), &ep)
		if ep.TotalElements != 1 || len(ep.Content) != 0 || !ep.Last {
			t.Fatalf("expected page=1 total=1 empty content, got %+v", ep)
		}
	}
	if r := doReq(http.MethodGet, "/comics/komga/api/v1/series/vol-file-st/books?page=200000000&size=20", ""); r.Code != http.StatusBadRequest {
		t.Fatalf("GET standalone overflow books = %d, want 400", r.Code)
	}

	// 4. GET /series/{id}/thumbnail falls back to ItemTypeVolume cover for an authorized standalone.
	thumbRec := doReq(http.MethodGet, "/comics/komga/api/v1/series/vol-file-st/thumbnail", "")
	if thumbRec.Code != http.StatusOK || cur.lastKind != domain.ItemTypeVolume || cur.lastID != "vol-file-st" {
		t.Fatalf("standalone series thumbnail = (code=%d kind=%s id=%s), want (200, VOLUME, vol-file-st)", thumbRec.Code, cur.lastKind, cur.lastID)
	}

	// 5. Mixed-case .CbZ, double .CBZ.cbz, legal backslash, numbered fallback, and leading tab agree across list, detail, chapters, and book detail.
	num2 := 2.0
	for _, tc := range []struct {
		id        string
		number    *float64
		assetName string
		search    string
		wantTitle string
		wantSort  string
	}{
		{id: "vol-mixed-cbz", assetName: "Mixed Case.CbZ", search: "Mixed Case", wantTitle: "Mixed Case", wantSort: "mixed case"},
		{id: "vol-double-cbz", assetName: "Double.CBZ.cbz", search: "Double.CBZ", wantTitle: "Double.CBZ", wantSort: "double.cbz"},
		{id: "vol-backslash-cbz", number: &num2, assetName: `Story\.CbZ`, search: `Story\`, wantTitle: `Story\`, wantSort: `story\`},
		{id: "vol-fallback-cbz", number: &num2, assetName: ".CbZ", search: "Book 2", wantTitle: "Book 2", wantSort: "book 2"},
		{id: "vol-tab-zulu-cbz", assetName: "\tZulu.CbZ", search: "Zulu", wantTitle: "\tZulu", wantSort: "zulu"},
	} {
		lib.volumes = append(lib.volumes, app.Volume{
			ID:                tc.id,
			LibraryID:         "lib-1",
			Number:            tc.number,
			SelectedAssetName: tc.assetName,
			PageCount:         10,
			AssetCount:        1,
			CreatedAt:         now,
			UpdatedAt:         now,
		})
		searchBody, _ := json.Marshal(map[string]string{"fullTextSearch": tc.search})
		listRec := doReq(http.MethodPost, "/comics/komga/api/v1/series/list?page=0&size=20", string(searchBody))
		if listRec.Code != http.StatusOK {
			t.Fatalf("POST series/list %s = %d", tc.id, listRec.Code)
		}
		var lp komga.SpringPage[komga.SeriesDto]
		_ = json.Unmarshal(listRec.Body.Bytes(), &lp)
		if len(lp.Content) != 1 || lp.Content[0].ID != tc.id || lp.Content[0].Name != tc.wantTitle || lp.Content[0].Metadata.TitleSort != tc.wantSort {
			t.Fatalf("list %s = %+v, want [%s %q sort=%q]", tc.id, lp.Content, tc.id, tc.wantTitle, tc.wantSort)
		}
		detR := doReq(http.MethodGet, "/comics/komga/api/v1/series/"+tc.id, "")
		var d komga.SeriesDto
		_ = json.Unmarshal(detR.Body.Bytes(), &d)
		if d.Name != tc.wantTitle || d.Metadata.Title != tc.wantTitle || d.Metadata.TitleSort != tc.wantSort {
			t.Fatalf("detail %s = %+v, want title=%q sort=%q", tc.id, d, tc.wantTitle, tc.wantSort)
		}
		bkR := doReq(http.MethodGet, "/comics/komga/api/v1/series/"+tc.id+"/books?unpaged=true&media_status=READY&deleted=false", "")
		var bp komga.SpringPage[komga.BookDto]
		_ = json.Unmarshal(bkR.Body.Bytes(), &bp)
		if len(bp.Content) != 1 || bp.Content[0].Name != tc.wantTitle || bp.Content[0].Metadata.Title != tc.wantTitle || bp.Content[0].SeriesTitle != tc.wantTitle {
			t.Fatalf("books %s = %+v, want title %q", tc.id, bp.Content, tc.wantTitle)
		}
		bDetR := doReq(http.MethodGet, "/comics/komga/api/v1/books/"+tc.id, "")
		var bDet komga.BookDto
		_ = json.Unmarshal(bDetR.Body.Bytes(), &bDet)
		if bDet.Name != tc.wantTitle || bDet.Metadata.Title != tc.wantTitle || bDet.SeriesTitle != tc.wantTitle {
			t.Fatalf("book detail %s = %+v, want title %q", tc.id, bDet, tc.wantTitle)
		}
	}
}

func TestKomgaPreStreamClientCancellation(t *testing.T) {
	makeServer := func(t *testing.T, logBuf *bytes.Buffer) (*fakeLibraryService, *fakeCurationService, *fakePageService, http.Handler) {
		t.Helper()
		lib, cur, ks := seedFixture()
		cur.data = []byte("jpeg-bytes")
		pageSvc := &fakePageService{
			pages: map[string][]app.PageEntry{
				"vol-1": {{Number: 1, MediaType: "image/png", SizeBytes: 10}},
			},
			pageBytes: map[string][]byte{
				"vol-1:1": []byte("png-bytes!"),
			},
			files: map[string][]byte{
				"vol-1": []byte("cbz-bytes"),
			},
		}
		logger := slog.New(slog.NewJSONHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		reg := module.NewRegistry()
		_ = reg.Register(api.NewSystemModule())
		_ = reg.Register(komga.NewModule(&app.Services{
			Library:      lib,
			Curation:     cur,
			KomgaSession: ks,
			Pages:        pageSvc,
		}, komga.Options{
			Authenticators: []module.Authenticator{&staticBasicAuth{principal: readerPrincipal()}},
		}))
		srv, err := api.NewServer(api.ServerOptions{
			Config:   &config.Config{Host: "127.0.0.1", Port: 0, BaseURL: "http://localhost:8080"},
			Registry: reg,
			Logger:   logger,
		})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		return lib, cur, pageSvc, srv.Handler()
	}

	parseLastLog := func(t *testing.T, buf *bytes.Buffer) map[string]any {
		t.Helper()
		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) == 0 || lines[len(lines)-1] == "" {
			t.Fatalf("expected at least one JSON log line, got %q", buf.String())
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(lines[len(lines)-1]), &m); err != nil {
			t.Fatalf("invalid JSON log line %q: %v", lines[len(lines)-1], err)
		}
		return m
	}

	assertCanceled := func(t *testing.T, target string, setup func(*fakeLibraryService, *fakeCurationService, *fakePageService), reset func(*fakeLibraryService, *fakeCurationService, *fakePageService)) {
		t.Helper()
		var buf bytes.Buffer
		lib, cur, pageSvc, h := makeServer(t, &buf)
		setup(lib, cur, pageSvc)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req := httptest.NewRequest(http.MethodGet, target, nil).WithContext(ctx)
		req.Header.Set("Authorization", basicHeader())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Body.Len() != 0 {
			t.Fatalf("GET %s wrote fallback body on cancel: %q", target, rec.Body.String())
		}
		logMap := parseLastLog(t, &buf)
		if logMap["level"] != "DEBUG" {
			t.Errorf("GET %s log level = %v, want DEBUG (log=%v)", target, logMap["level"], logMap)
		}
		if logMap["msg"] != "http request canceled by client" {
			t.Errorf("GET %s log msg = %v, want %q", target, logMap["msg"], "http request canceled by client")
		}
		if int(logMap["status"].(float64)) != 0 || logMap["canceled"] != true {
			t.Errorf("GET %s log = %v, want status=0 canceled=true", target, logMap)
		}

		// Retry on live context must succeed cleanly with 200.
		reset(lib, cur, pageSvc)
		retryReq := httptest.NewRequest(http.MethodGet, target, nil)
		retryReq.Header.Set("Authorization", basicHeader())
		retryRec := httptest.NewRecorder()
		h.ServeHTTP(retryRec, retryReq)
		if retryRec.Code != http.StatusOK {
			t.Fatalf("retry GET %s = %d, want 200 (body=%s)", target, retryRec.Code, retryRec.Body.String())
		}
	}

	t.Run("series_thumbnail_canceled_and_retry", func(t *testing.T) {
		assertCanceled(t, "/komga/api/v1/series/ser-1/thumbnail",
			func(_ *fakeLibraryService, cur *fakeCurationService, _ *fakePageService) {
				cur.err = context.Canceled
			},
			func(_ *fakeLibraryService, cur *fakeCurationService, _ *fakePageService) {
				cur.err = nil
			},
		)
	})

	t.Run("book_thumbnail_canceled_and_retry", func(t *testing.T) {
		assertCanceled(t, "/komga/api/v1/books/vol-1/thumbnail",
			func(_ *fakeLibraryService, cur *fakeCurationService, _ *fakePageService) {
				cur.err = context.Canceled
			},
			func(_ *fakeLibraryService, cur *fakeCurationService, _ *fakePageService) {
				cur.err = nil
			},
		)
	})

	t.Run("standalone_cover_fallback_lookup_canceled_and_retry", func(t *testing.T) {
		assertCanceled(t, "/komga/api/v1/series/vol-sa/thumbnail",
			func(lib *fakeLibraryService, cur *fakeCurationService, _ *fakePageService) {
				lib.volumes = append(lib.volumes, app.Volume{ID: "vol-sa", LibraryID: "lib-1", AssetCount: 1, PageCount: 1})
				cur.seriesNotFound = true
				lib.listVolumesErr = fmt.Errorf("lookup aborted: %w", context.Canceled)
			},
			func(lib *fakeLibraryService, _ *fakeCurationService, _ *fakePageService) {
				lib.listVolumesErr = nil
			},
		)
	})

	t.Run("standalone_cover_fallback_getcover_canceled_and_retry", func(t *testing.T) {
		assertCanceled(t, "/komga/api/v1/series/vol-sa/thumbnail",
			func(lib *fakeLibraryService, cur *fakeCurationService, _ *fakePageService) {
				lib.volumes = append(lib.volumes, app.Volume{ID: "vol-sa", LibraryID: "lib-1", AssetCount: 1, PageCount: 1})
				cur.seriesNotFound = true
				cur.err = context.Canceled
			},
			func(_ *fakeLibraryService, cur *fakeCurationService, _ *fakePageService) {
				cur.err = nil
			},
		)
	})

	t.Run("page_open_canceled_and_retry", func(t *testing.T) {
		assertCanceled(t, "/komga/api/v1/books/vol-1/pages/1",
			func(_ *fakeLibraryService, _ *fakeCurationService, pageSvc *fakePageService) {
				pageSvc.openErr = context.Canceled
			},
			func(_ *fakeLibraryService, _ *fakeCurationService, pageSvc *fakePageService) {
				pageSvc.openErr = nil
			},
		)
	})

	t.Run("page_convert_canceled_and_retry", func(t *testing.T) {
		assertCanceled(t, "/komga/api/v1/books/vol-1/pages/1?convert=png",
			func(_ *fakeLibraryService, _ *fakeCurationService, pageSvc *fakePageService) {
				pageSvc.openErr = context.Canceled
			},
			func(_ *fakeLibraryService, _ *fakeCurationService, pageSvc *fakePageService) {
				pageSvc.openErr = nil
			},
		)
	})

	t.Run("pages_manifest_canceled_and_retry", func(t *testing.T) {
		assertCanceled(t, "/komga/api/v1/books/vol-1/pages",
			func(_ *fakeLibraryService, _ *fakeCurationService, pageSvc *fakePageService) {
				pageSvc.listErr = context.Canceled
			},
			func(_ *fakeLibraryService, _ *fakeCurationService, pageSvc *fakePageService) {
				pageSvc.listErr = nil
			},
		)
	})

	t.Run("book_file_canceled_and_retry", func(t *testing.T) {
		assertCanceled(t, "/komga/api/v1/books/vol-1/file",
			func(_ *fakeLibraryService, _ *fakeCurationService, pageSvc *fakePageService) {
				pageSvc.openFileErr = context.Canceled
			},
			func(_ *fakeLibraryService, _ *fakeCurationService, pageSvc *fakePageService) {
				pageSvc.openFileErr = nil
			},
		)
	})

	t.Run("worker_wait_busy_and_genuine_errors_keep_classification", func(t *testing.T) {
		var buf bytes.Buffer
		_, cur, _, h := makeServer(t, &buf)

		// Even if request context is canceled, app.ErrServiceBusy remains JSON 503 ERROR.
		cur.err = app.ErrServiceBusy
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/thumbnail", nil).WithContext(ctx)
		req.Header.Set("Authorization", basicHeader())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("busy status = %d, want 503", rec.Code)
		}
		if logMap := parseLastLog(t, &buf); logMap["level"] != "ERROR" || int(logMap["status"].(float64)) != http.StatusServiceUnavailable {
			t.Errorf("busy log = %v, want ERROR 503", logMap)
		}

		// Genuine server error remains JSON 500 ERROR.
		buf.Reset()
		cur.err = errors.New("corrupt cache entry")
		req2 := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/thumbnail", nil)
		req2.Header.Set("Authorization", basicHeader())
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusInternalServerError {
			t.Fatalf("genuine error status = %d, want 500", rec2.Code)
		}
		if logMap := parseLastLog(t, &buf); logMap["level"] != "ERROR" || int(logMap["status"].(float64)) != http.StatusInternalServerError {
			t.Errorf("genuine error log = %v, want ERROR 500", logMap)
		}

		// Internal context.Canceled while client context is live remains JSON 500 ERROR.
		buf.Reset()
		cur.err = context.Canceled
		req3 := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/ser-1/thumbnail", nil)
		req3.Header.Set("Authorization", basicHeader())
		rec3 := httptest.NewRecorder()
		h.ServeHTTP(rec3, req3)
		if rec3.Code != http.StatusInternalServerError {
			t.Fatalf("internal cancel status = %d, want 500", rec3.Code)
		}
		if logMap := parseLastLog(t, &buf); logMap["level"] != "ERROR" || int(logMap["status"].(float64)) != http.StatusInternalServerError {
			t.Errorf("internal cancel log = %v, want ERROR 500", logMap)
		}
	})
}

func TestKomgaPostListConditionBudgets(t *testing.T) {
	lib, _, _ := seedFixture()
	handler := komga.NewModule(&app.Services{Library: lib}, komga.Options{}).RouteMounts()[0].Handler
	restricted := domain.NewPrincipal(domain.User{ID: "restricted"}, []domain.Role{{ID: "reader", Permissions: []domain.Permission{domain.PermissionLibraryRead}, RequiresAllowLabels: true}}, domain.CredentialKindPassword, "", nil)
	denied := domain.NewPrincipal(domain.User{ID: "denied"}, nil, domain.CredentialKindPassword, "", nil)
	deep := `{}`
	for i := 1; i < 65; i++ {
		deep = `{"allOf":[` + deep + `]}`
	}
	wide := `{"allOf":[` + strings.Repeat(`{},`, 4095) + `{}` + `]}`
	for _, route := range []string{"series", "books"} {
		for name, condition := range map[string]string{"depth": deep, "nodes": wide} {
			t.Run(route+"/"+name, func(t *testing.T) {
				for _, tc := range []struct {
					principal *domain.Principal
					status    int
				}{{nil, http.StatusUnauthorized}, {denied, http.StatusForbidden}, {restricted, http.StatusBadRequest}} {
					req := httptest.NewRequest(http.MethodPost, "/komga/api/v1/"+route+"/list", strings.NewReader(`{"condition":`+condition+`}`))
					if tc.principal != nil {
						req = req.WithContext(domain.ContextWithPrincipal(req.Context(), tc.principal))
					}
					rec := httptest.NewRecorder()
					beforeSeries, beforeVolumes, beforeLibraries := lib.listSeriesCalls, lib.listVolumesCalls, lib.listLibrariesCalls
					handler.ServeHTTP(rec, req)
					if rec.Code != tc.status {
						t.Fatalf("status %d want %d: %s", rec.Code, tc.status, rec.Body.String())
					}
					if tc.status == http.StatusBadRequest && !strings.Contains(rec.Body.String(), `"invalid request"`) {
						t.Fatalf("response: %s", rec.Body.String())
					}
					if lib.listSeriesCalls != beforeSeries || lib.listVolumesCalls != beforeVolumes || lib.listLibrariesCalls != beforeLibraries {
						t.Fatal("catalogue called on rejected request")
					}
				}
			})
		}
		t.Run(route+"/valid", func(t *testing.T) {
			body := `{"condition":{"type":"allOf","conditions":[{"type":"libraryId","operator":"lib-1"}],"anyOf":[{"deleted":"isFalse"}]},"fullTextSearch":"One\\-Punch"}`
			req := httptest.NewRequest(http.MethodPost, "/komga/api/v1/"+route+"/list?page=1&size=1", strings.NewReader(body))
			req = req.WithContext(domain.ContextWithPrincipal(req.Context(), restricted))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || lib.lastPrincipal != restricted {
				t.Fatalf("status=%d principal=%p body=%s", rec.Code, lib.lastPrincipal, rec.Body.String())
			}
			if route == "series" {
				f := lib.lastSeriesFilter
				if f.Filter == nil || f.Filter.Kind != domain.FilterExprLeaf || f.Filter.Leaf.Field != domain.FieldLibraryID || f.Filter.Leaf.Value.ID != "lib-1" || f.Search != "One-Punch" || f.Limit != 1 || f.Offset != 1 {
					t.Fatalf("filter %+v", f)
				}
			} else {
				f := lib.lastVolumeFilter
				if f.Filter == nil || f.Filter.Kind != domain.FilterExprAnd || !f.ExcludeRestrictedOnly || f.Search != "One-Punch" || f.Limit != 1 || f.Offset != 1 {
					t.Fatalf("filter %+v", f)
				}
			}
		})
	}
}

func TestKomgaStandaloneDisplayTitle_StripsArchiveSuffixes(t *testing.T) {
	for _, tc := range []struct {
		name string
		file string
		want string
	}{
		{"cbz", "One-Shot.cbz", "One-Shot"},
		{"cbr", "One-Shot.CBR", "One-Shot"},
		{"rar", "One-Shot.rar", "One-Shot"},
		{"cb7", "One-Shot.cb7", "One-Shot"},
		{"7z", "One-Shot.7Z", "One-Shot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lib := &fakeLibraryService{
				libraries: []app.Library{{ID: "lib-1", Name: "Main"}},
				volumes: []app.Volume{
					{
						ID:                "vol-1",
						LibraryID:         "lib-1",
						SelectedAssetName: tc.file,
						PageCount:         5,
					},
				},
			}
			mod := komga.NewModule(&app.Services{Library: lib}, komga.Options{})
			handler := mod.RouteMounts()[0].Handler
			reader := domain.NewPrincipal(
				domain.User{ID: "u-1", Username: "reader"},
				[]domain.Role{domain.BuiltInRoles()[1]},
				domain.CredentialKindPassword,
				"c-1",
				nil,
			)
			req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series/vol-1", nil)
			req = req.WithContext(domain.ContextWithPrincipal(req.Context(), reader))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			var dto komga.SeriesDto
			if err := json.Unmarshal(rec.Body.Bytes(), &dto); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if dto.Name != tc.want {
				t.Fatalf("Name = %q, want %q", dto.Name, tc.want)
			}
		})
	}
}

func TestKomgaUnsupportedNarrowing_ZeroServiceCalls(t *testing.T) {
	lib, cur, ks := seedFixture()
	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	cases := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{"series post author", http.MethodPost, "/komga/api/v1/series/list", `{"condition":{"author":{"operator":"is","value":"Oda"}}}`},
		{"series post title", http.MethodPost, "/komga/api/v1/series/list", `{"condition":{"title":{"operator":"is","value":"One"}}}`},
		{"books post author", http.MethodPost, "/komga/api/v1/books/list", `{"condition":{"author":{"operator":"is","value":"Oda"}}}`},
		{"books post mediaStatus ERROR", http.MethodPost, "/komga/api/v1/books/list", `{"condition":{"mediaStatus":{"operator":"is","value":"ERROR"}}}`},
		{"series get invalid read_status", http.MethodGet, "/komga/api/v1/series?read_status=BOGUS", ""},
		{"books get invalid read_status", http.MethodGet, "/komga/api/v1/books?read_status=READ,BOGUS", ""},
		{"books get unsupported media_status", http.MethodGet, "/komga/api/v1/books?media_status=READY,ERROR", ""},
		{"books get media_status ERROR", http.MethodGet, "/komga/api/v1/books?media_status=ERROR", ""},
		{"series get media_status ERROR", http.MethodGet, "/komga/api/v1/series?media_status=ERROR", ""},
		{"series get media_status UNKNOWN", http.MethodGet, "/komga/api/v1/series?media_status=UNKNOWN", ""},
		{"series get media_status READY", http.MethodGet, "/komga/api/v1/series?media_status=READY", ""},
		{"series get media_status READY,UNKNOWN", http.MethodGet, "/komga/api/v1/series?media_status=READY,UNKNOWN", ""},
		{"series get media_status ERROR size=0", http.MethodGet, "/komga/api/v1/series?media_status=ERROR&size=0", ""},
		{"series get media_status mixed read_status and library", http.MethodGet, "/komga/api/v1/series?media_status=UNKNOWN&read_status=READ&library_id=lib-1", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			beforeSeries, beforeVols := lib.listSeriesCalls, lib.listVolumesCalls
			var body io.Reader
			if tc.body != "" {
				body = strings.NewReader(tc.body)
			}
			req := httptest.NewRequest(tc.method, tc.path, body)
			req.Header.Set("Authorization", basicHeader())
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			var pg komga.SpringPage[json.RawMessage]
			if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if !pg.Empty || pg.TotalElements != 0 || len(pg.Content) != 0 {
				t.Fatalf("expected empty page, got %+v", pg)
			}
			if lib.listSeriesCalls != beforeSeries || lib.listVolumesCalls != beforeVols {
				t.Fatalf("service was queried for unsupported narrowing: series=%d->%d vols=%d->%d", beforeSeries, lib.listSeriesCalls, beforeVols, lib.listVolumesCalls)
			}
		})
	}

	// Unknown query parameter on GET /series remains ignored (returns normal fixture).
	req := httptest.NewRequest(http.MethodGet, "/komga/api/v1/series?unknown_param=foo", nil)
	req.Header.Set("Authorization", basicHeader())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var pg komga.SpringPage[json.RawMessage]
	if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
		t.Fatalf("unmarshal unknown_param: %v", err)
	}
	if rec.Code != http.StatusOK || pg.TotalElements == 0 {
		t.Fatalf("unknown_param narrowed unexpectedly: code=%d total=%d", rec.Code, pg.TotalElements)
	}

	// Mixed malformed groups preserve known narrowing (empty for nonexistent ID, never full catalogue).
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/komga/api/v1/series/list", `{"condition":{"allOf":[{"libraryId":{"operator":"is","value":"nonexistent"}},1]}}`},
		{"/komga/api/v1/series/list", `{"condition":{"type":"anyOf","conditions":[{"seriesId":{"operator":"is","value":"nonexistent"}},1]}}`},
		{"/komga/api/v1/books/list", `{"condition":{"allOf":[{"libraryId":{"operator":"is","value":"nonexistent"}},1]}}`},
		{"/komga/api/v1/books/list", `{"condition":{"type":"anyOf","conditions":[{"seriesId":{"operator":"is","value":"nonexistent"}},1]}}`},
	} {
		r := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		r.Header.Set("Authorization", basicHeader())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var out komga.SpringPage[json.RawMessage]
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatalf("POST %s unmarshal: %v", tc.path, err)
		}
		if w.Code != http.StatusOK || out.TotalElements != 0 || len(out.Content) != 0 {
			t.Fatalf("POST %s malformed group broadened: code=%d total=%d items=%d", tc.path, w.Code, out.TotalElements, len(out.Content))
		}
	}
}

func TestKomgaCompaction_DistinctListsWithControlSeparator(t *testing.T) {
	lib, cur, ks := seedFixture()
	lib.series[0].Genres = []string{"action"}
	lib.series[0].Tags = []string{"alpha"}
	srv := newTestServer(t, "http://localhost:8080", lib, cur, ks)
	h := srv.Handler()

	cases := []struct {
		name string
		body string
	}{
		{
			name: "libraryId",
			body: `{"condition":{"allOf":[
				{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1"}},{"libraryId":{"operator":"is","value":"x\u001flib-2"}}]},
				{"anyOf":[{"libraryId":{"operator":"is","value":"lib-1\u001fx"}},{"libraryId":{"operator":"is","value":"lib-2"}}]}
			]}}`,
		},
		{
			name: "genre",
			body: `{"condition":{"allOf":[
				{"anyOf":[{"genre":{"operator":"is","value":"action"}},{"genre":{"operator":"is","value":"x\u001fdrama"}}]},
				{"anyOf":[{"genre":{"operator":"is","value":"action\u001fx"}},{"genre":{"operator":"is","value":"drama"}}]}
			]}}`,
		},
		{
			name: "tag",
			body: `{"condition":{"allOf":[
				{"anyOf":[{"tag":{"operator":"is","value":"alpha"}},{"tag":{"operator":"is","value":"x\u001fbeta"}}]},
				{"anyOf":[{"tag":{"operator":"is","value":"alpha\u001fx"}},{"tag":{"operator":"is","value":"beta"}}]}
			]}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/komga/api/v1/series/list", strings.NewReader(tc.body))
			req.Header.Set("Authorization", basicHeader())
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			if err := domain.ValidateFilterExpr(domain.QueryTargetSeries, lib.lastSeriesFilter.Filter); err != nil {
				t.Fatalf("invalid typed filter: %v", err)
			}
			var pg komga.SpringPage[json.RawMessage]
			if err := json.Unmarshal(rec.Body.Bytes(), &pg); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if pg.TotalElements != 0 || len(pg.Content) != 0 {
				t.Fatalf("disjoint %s groups collapsed: total=%d items=%d filter=%+v", tc.name, pg.TotalElements, len(pg.Content), lib.lastSeriesFilter.Filter)
			}
		})
	}
}

type zeroPageReader struct{}

func (zeroPageReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }

type trackingCloseReader struct {
	r      io.Reader
	closes atomic.Int64
	onDone func()
}

func (c *trackingCloseReader) Read(p []byte) (int, error) { return c.r.Read(p) }
func (c *trackingCloseReader) Close() error {
	if c.closes.Add(1) == 1 && c.onDone != nil {
		c.onDone()
	}
	return nil
}

type trackingCloseReadSeeker struct {
	rs     io.ReadSeeker
	closes atomic.Int64
	onDone func()
}

func (c *trackingCloseReadSeeker) Read(p []byte) (int, error) { return c.rs.Read(p) }
func (c *trackingCloseReadSeeker) Seek(off int64, whence int) (int64, error) {
	return c.rs.Seek(off, whence)
}
func (c *trackingCloseReadSeeker) Close() error {
	if c.closes.Add(1) == 1 && c.onDone != nil {
		c.onDone()
	}
	return nil
}

type policyWrapModule struct {
	name   string
	prefix string
	h      http.Handler
	policy transfer.Policy
}

func (m policyWrapModule) Name() string { return m.name }
func (m policyWrapModule) RouteMounts() []module.RouteMount {
	return []module.RouteMount{{
		ModuleName: m.name,
		Prefix:     m.prefix,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			m.h.ServeHTTP(w, r.WithContext(transfer.WithPolicy(r.Context(), m.policy)))
		}),
	}}
}

type staticReaderAuth struct{}

func (staticReaderAuth) Name() string { return "test-reader" }
func (staticReaderAuth) Authenticate(*http.Request) (module.AuthResult, error) {
	return module.AuthSuccess(domain.NewPrincipal(
		domain.User{ID: "u-reader", Username: "reader"},
		[]domain.Role{domain.BuiltInRoles()[1]},
		domain.CredentialKindPassword,
		"cred-1",
		nil,
	)), nil
}

type boundedTransferPageService struct {
	openPage func(ctx context.Context) (*app.PageStream, error)
	openFile func(ctx context.Context) (*app.FileStream, error)
}

func (s *boundedTransferPageService) ListVolumePages(context.Context, *domain.Principal, string) ([]app.PageEntry, error) {
	return nil, app.ErrNotFound
}
func (s *boundedTransferPageService) OpenVolumePage(ctx context.Context, _ *domain.Principal, _ string, _ int, _ app.PageReadOptions) (*app.PageStream, error) {
	return s.openPage(ctx)
}
func (s *boundedTransferPageService) OpenVolumeFile(ctx context.Context, _ *domain.Principal, _ string) (*app.FileStream, error) {
	return s.openFile(ctx)
}

type staticBigCurationService struct {
	data []byte
}

func (s *staticBigCurationService) GetCover(context.Context, *domain.Principal, domain.ItemType, string) (*app.CoverRendition, error) {
	return &app.CoverRendition{TargetID: "vol-1", ContentType: "image/jpeg", Data: s.data, ETag: `"thumb-big"`}, nil
}
func (s *staticBigCurationService) HidePage(context.Context, *domain.Principal, app.HidePageRequest) error {
	return app.ErrNotImplemented
}
func (s *staticBigCurationService) StageTrash(context.Context, *domain.Principal, app.StageTrashRequest) error {
	return app.ErrNotImplemented
}
func (s *staticBigCurationService) ListTrash(context.Context, *domain.Principal) ([]app.TrashItem, error) {
	return nil, app.ErrNotImplemented
}
func (s *staticBigCurationService) RestoreTrash(context.Context, *domain.Principal, string) error {
	return app.ErrNotImplemented
}
func (s *staticBigCurationService) PurgeTrash(context.Context, *domain.Principal, app.PurgeTrashRequest) (string, error) {
	return "", app.ErrNotImplemented
}

type dummyFakeArchive struct{ size int64 }

func (a dummyFakeArchive) Format() string { return "cbr" }
func (a dummyFakeArchive) Entries() []container.Entry {
	return []container.Entry{{Index: 0, Name: "001.jpg", NameBytes: []byte("001.jpg"), Size: a.size}}
}
func (a dummyFakeArchive) Pages() []container.Entry           { return a.Entries() }
func (a dummyFakeArchive) ComicInfo() (container.Entry, bool) { return container.Entry{}, false }
func (a dummyFakeArchive) Diagnostics() container.Diagnostics { return container.Diagnostics{} }
func (a dummyFakeArchive) Close() error                       { return nil }
func (a dummyFakeArchive) Open(int) (io.ReadCloser, error) {
	return io.NopCloser(io.LimitReader(zeroPageReader{}, a.size)), nil
}

type testPipeListener struct {
	mu     sync.Mutex
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newTestPipeListener() *testPipeListener {
	return &testPipeListener{
		conns:  make(chan net.Conn, 16),
		closed: make(chan struct{}),
	}
}

func (l *testPipeListener) Dial() net.Conn {
	srvConn, cliConn := net.Pipe()
	l.mu.Lock()
	select {
	case <-l.closed:
		l.mu.Unlock()
		_ = srvConn.Close()
		_ = cliConn.Close()
		return nil
	default:
		l.conns <- srvConn
	}
	l.mu.Unlock()
	return cliConn
}

func (l *testPipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *testPipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *testPipeListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0}
}

func startBoundedKomgaServerWithListener(t *testing.T, ln net.Listener, policy transfer.Policy, svcs *app.Services) {
	t.Helper()
	mod := komga.NewModule(svcs, komga.Options{})
	mount := mod.RouteMounts()[0]
	reg := module.NewRegistry()
	if err := reg.Register(policyWrapModule{name: mod.Name(), prefix: mount.Prefix, h: mount.Handler, policy: policy}); err != nil {
		t.Fatalf("register komga: %v", err)
	}
	srv, err := api.NewServer(api.ServerOptions{
		Config:         &config.Config{Host: "127.0.0.1", Port: 0},
		Listener:       ln,
		Registry:       reg,
		Authenticators: []module.Authenticator{staticReaderAuth{}},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = srv.Run(ctx) }()
}

func TestKomgaBoundedMediaTransfer_StalledAndTricklingReleasePermits(t *testing.T) {
	const pageSize = 16 << 20
	lim, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity:    3,
		MaxWaiters:  32,
		WaitTimeout: 120 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	format := container.Format{
		Name:  "cbr",
		Sniff: func([]byte) bool { return true },
		Open: func(io.ReaderAt, int64) (container.ContainerReader, error) {
			return dummyFakeArchive{size: pageSize}, nil
		},
	}

	var logBuf syncLogBuf
	origLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(origLogger)

	var closedBodies atomic.Int64
	var serveSmall atomic.Bool
	var gateActive atomic.Bool
	gateActive.Store(true)
	allThreeHeld := make(chan struct{})
	var heldCount atomic.Int32
	smallPage := []byte("healthy-4th-page")

	ln := newTestPipeListener()
	startBoundedKomgaServerWithListener(t, ln, transfer.Policy{
		IdleWriteTimeout: 150 * time.Millisecond,
		MediaMaxDuration: 280 * time.Millisecond,
	}, &app.Services{
		Library: &fakeLibraryService{},
		Pages: &boundedTransferPageService{
			openPage: func(ctx context.Context) (*app.PageStream, error) {
				rc, err := lim.OpenMember(ctx, format, bytes.NewReader([]byte("x")), 1, 0)
				if err != nil {
					return nil, app.ErrServiceBusy
				}
				if serveSmall.Load() {
					return &app.PageStream{
						AssetID: "a-ok", PageNumber: 1, FileName: "001.jpg", MediaType: "image/jpeg",
						SizeBytes: int64(len(smallPage)), Converted: true,
						Body: &trackingCloseReader{r: bytes.NewReader(smallPage), onDone: func() { _ = rc.Close(); closedBodies.Add(1) }},
					}, nil
				}
				if gateActive.Load() {
					if heldCount.Add(1) == 3 {
						close(allThreeHeld)
					}
					select {
					case <-allThreeHeld:
					case <-ctx.Done():
						_ = rc.Close()
						return nil, ctx.Err()
					}
				}
				return &app.PageStream{
					AssetID: "a-stall", PageNumber: 1, FileName: "001.jpg", MediaType: "image/jpeg",
					SizeBytes: pageSize,
					Body:      &trackingCloseReader{r: rc, onDone: func() { _ = rc.Close(); closedBodies.Add(1) }},
				}, nil
			},
			openFile: func(context.Context) (*app.FileStream, error) { return nil, app.ErrNotFound },
		},
	})

	// 1. Three stalled readers hold all 3 permits simultaneously before any write proceeds.
	var conns []net.Conn
	for range 3 {
		c := ln.Dial()
		if _, err := io.WriteString(c, "GET /komga/api/v1/books/vol-1/pages/1 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()

	select {
	case <-allThreeHeld:
	case <-time.After(2 * time.Second):
		t.Fatalf("did not reach 3 simultaneously held permits: stats=%+v", lim.Stats())
	}
	if st := lim.Stats(); st.Active != 3 || st.Retained != 3 {
		t.Fatalf("expected 3 active and 3 retained permits, got %+v", st)
	}
	// While all 3 are pinned, independent admission is refused.
	if _, busyErr := lim.OpenMember(t.Context(), format, bytes.NewReader([]byte("x")), 1, 0); busyErr == nil {
		t.Fatal("expected independent OpenMember to be refused while 3 permits are held")
	}

	// Bounded idle write deadline releases all 3 permits and closes each body exactly once.
	deadline := time.Now().Add(3 * time.Second)
	for (closedBodies.Load() != 3 || lim.Stats().Active != 0) && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if closedBodies.Load() != 3 || lim.Stats().Active != 0 || lim.Stats().Retained != 0 {
		t.Fatalf("expected all 3 stalled bodies closed and permits released, closed=%d stats=%+v", closedBodies.Load(), lim.Stats())
	}

	// Healthy 4th request succeeds and reuses the same connection past IdleWriteTimeout.
	gateActive.Store(false)
	serveSmall.Store(true)
	c4 := ln.Dial()
	defer c4.Close()
	_ = c4.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(c4, "GET /komga/api/v1/books/vol-1/pages/1 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	br4 := bufio.NewReader(c4)
	resp4, err := http.ReadResponse(br4, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	body4, _ := io.ReadAll(resp4.Body)
	_ = resp4.Body.Close()
	if resp4.StatusCode != http.StatusOK || !bytes.Equal(body4, smallPage) {
		t.Fatalf("healthy 4th request = (%d, %q), want (200, %q)", resp4.StatusCode, body4, smallPage)
	}
	// Wait for the healthy fourth response's deferred body cleanup before
	// sampling a baseline for the next request.
	deadline = time.Now().Add(2 * time.Second)
	for (closedBodies.Load() != 4 || lim.Stats().Active != 0 || lim.Stats().Retained != 0) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if closedBodies.Load() != 4 || lim.Stats().Active != 0 || lim.Stats().Retained != 0 {
		t.Fatalf("healthy fourth cleanup not complete: closed=%d stats=%+v", closedBodies.Load(), lim.Stats())
	}

	// 2. Trickling media reader on net.Pipe progresses steadily below 150ms idle and
	// stops specifically at the 280ms absolute MediaMaxDuration cap.
	serveSmall.Store(false)
	beforeClose := closedBodies.Load()
	logBuf.Reset()
	cT := ln.Dial()
	defer cT.Close()
	_ = cT.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(cT, "GET /komga/api/v1/books/vol-1/pages/1 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	brT := bufio.NewReader(cT)
	respT, err := http.ReadResponse(brT, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	startTrickle := time.Now()
	buf := make([]byte, 32*1024)
	var readErr error
	var chunksRead int
	for {
		n, err := respT.Body.Read(buf)
		if n > 0 {
			chunksRead++
		}
		if err != nil {
			readErr = err
			break
		}
		time.Sleep(35 * time.Millisecond) // strictly below 150ms idle timeout
	}
	trickleElapsed := time.Since(startTrickle)
	_ = respT.Body.Close()
	if errors.Is(readErr, io.EOF) {
		t.Fatal("expected trickling page reader to abort at MediaMaxDuration, got clean EOF")
	}
	if chunksRead < 3 || trickleElapsed < 240*time.Millisecond {
		t.Fatalf("trickling page stopped too early: chunks=%d elapsed=%s (want >=240ms near 280ms cap, not 150ms idle)", chunksRead, trickleElapsed)
	}
	deadline = time.Now().Add(2 * time.Second)
	for (closedBodies.Load() != beforeClose+1 || lim.Stats().Active != 0) && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if closedBodies.Load() != beforeClose+1 || lim.Stats().Active != 0 {
		t.Fatalf("trickling body not released cleanly: closed=%d stats=%+v", closedBodies.Load(), lim.Stats())
	}
}

func TestKomgaBoundedOriginalAndThumbnail_IdleOnlyVsAbsoluteCap(t *testing.T) {
	origPayload := bytes.Repeat([]byte("O"), 384*1024) // 12 * 32 KiB (~420ms at 35ms/32KiB > 240ms cap)
	thumbPayload := bytes.Repeat([]byte("T"), 16<<20)
	var origClosed atomic.Int64

	var logBuf syncLogBuf
	origLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(origLogger)

	ln := newTestPipeListener()
	startBoundedKomgaServerWithListener(t, ln, transfer.Policy{
		IdleWriteTimeout: 150 * time.Millisecond,
		MediaMaxDuration: 240 * time.Millisecond,
	}, &app.Services{
		Library:  &fakeLibraryService{},
		Curation: &staticBigCurationService{data: thumbPayload},
		Pages: &boundedTransferPageService{
			openPage: func(context.Context) (*app.PageStream, error) { return nil, app.ErrNotFound },
			openFile: func(context.Context) (*app.FileStream, error) {
				return &app.FileStream{
					AssetID: "ast-orig", FileName: "big.cbz", MediaType: "application/zip",
					SizeBytes: int64(len(origPayload)), ModTime: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC),
					ETag: `"orig-etag"`,
					Content: &trackingCloseReadSeeker{
						rs:     bytes.NewReader(origPayload),
						onDone: func() { origClosed.Add(1) },
					},
				}, nil
			},
		},
	})

	// 1. Slow-but-steady original download on net.Pipe (zero kernel buffering) runs
	// well past MediaMaxDuration (240ms) with identical pacing and finishes byte-exact.
	cOrig := ln.Dial()
	defer cOrig.Close()
	_ = cOrig.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(cOrig, "GET /komga/api/v1/books/vol-1/file HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	brOrig := bufio.NewReader(cOrig)
	resp, err := http.ReadResponse(brOrig, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	chunk := make([]byte, 32*1024)
	start := time.Now()
	for {
		n, rerr := io.ReadFull(resp.Body, chunk)
		if n > 0 {
			got.Write(chunk[:n])
		}
		if rerr != nil {
			if !errors.Is(rerr, io.EOF) && !errors.Is(rerr, io.ErrUnexpectedEOF) {
				_ = resp.Body.Close()
				t.Fatalf("slow original download failed: %v after %s", rerr, time.Since(start))
			}
			break
		}
		time.Sleep(35 * time.Millisecond)
	}
	_ = resp.Body.Close()
	if elapsed := time.Since(start); elapsed < 320*time.Millisecond {
		t.Fatalf("expected slow original download to actively stream past 240ms MediaMaxDuration, took %s", elapsed)
	}
	if !bytes.Equal(got.Bytes(), origPayload) {
		t.Fatalf("original download byte mismatch: got %d want %d", got.Len(), len(origPayload))
	}
	deadline := time.Now().Add(2 * time.Second)
	for origClosed.Load() != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if origClosed.Load() != 1 {
		t.Fatalf("original close count = %d, want 1", origClosed.Load())
	}

	// Same-socket keep-alive reuse after clean original download succeeds.
	if _, err := io.WriteString(cOrig, "HEAD /komga/api/v1/books/vol-1/file HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	respHead, err := http.ReadResponse(brOrig, &http.Request{Method: http.MethodHead})
	if err != nil {
		t.Fatalf("same-socket HEAD failed: %v", err)
	}
	_ = respHead.Body.Close()
	if respHead.StatusCode != http.StatusOK || respHead.Header.Get("ETag") != `"orig-etag"` {
		t.Fatalf("same-socket HEAD = (%d, %q)", respHead.StatusCode, respHead.Header.Get("ETag"))
	}
	// Wait for HEAD's deferred stream close before resetting the counter for multipart.
	deadline = time.Now().Add(2 * time.Second)
	for origClosed.Load() != 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if origClosed.Load() != 2 {
		t.Fatalf("HEAD close count = %d, want 2", origClosed.Load())
	}

	// 2. Stalled original download (multipart range) on net.Pipe genuinely times out at IdleWriteTimeout.
	origClosed.Store(0)
	logBuf.Reset()
	cMP := ln.Dial()
	defer cMP.Close()
	_ = cMP.SetDeadline(time.Now().Add(2 * time.Second))
	_, err = io.WriteString(cMP, "GET /komga/api/v1/books/vol-1/file HTTP/1.1\r\nHost: x\r\nRange: bytes=0-32767, 32768-65535\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for origClosed.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if origClosed.Load() != 1 {
		t.Fatalf("stalled multipart original did not close at idle deadline: closes=%d", origClosed.Load())
	}
	if logs := logBuf.String(); !strings.Contains(logs, "file stream write stopped") || !strings.Contains(logs, "timeout") {
		t.Fatalf("expected multipart write timeout log, got: %s", logs)
	}

	// 3. Trickling thumbnail on net.Pipe IS capped by MediaMaxDuration (240ms) and aborts.
	cThumb := ln.Dial()
	defer cThumb.Close()
	_ = cThumb.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(cThumb, "GET /komga/api/v1/books/vol-1/thumbnail HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	brThumb := bufio.NewReader(cThumb)
	respThumb, err := http.ReadResponse(brThumb, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 32*1024)
	thumbStart := time.Now()
	var thumbErr error
	for {
		_, thumbErr = respThumb.Body.Read(buf)
		if thumbErr != nil {
			break
		}
		time.Sleep(35 * time.Millisecond)
	}
	thumbElapsed := time.Since(thumbStart)
	_ = respThumb.Body.Close()
	if errors.Is(thumbErr, io.EOF) {
		t.Fatal("expected trickling thumbnail to abort at MediaMaxDuration, got clean EOF")
	}
	if thumbElapsed < 200*time.Millisecond {
		t.Fatalf("trickling thumbnail stopped too early at %s (want near 240ms cap)", thumbElapsed)
	}
}
