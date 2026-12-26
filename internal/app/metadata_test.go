package app

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/inexcession/tobiten/internal/domain"
)

func TestOptionalJSONSemantics(t *testing.T) {
	type payload struct {
		Title   Optional[string]   `json:"title"`
		Summary Optional[string]   `json:"summary"`
		Genres  Optional[[]string] `json:"genres"`
	}

	var p payload
	if err := json.Unmarshal([]byte(`{"summary":null,"genres":["Sci-Fi"]}`), &p); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if p.Title.Set {
		t.Fatalf("expected Title omitted, got %+v", p.Title)
	}
	if !p.Summary.Set || !p.Summary.Null {
		t.Fatalf("expected Summary set+null, got %+v", p.Summary)
	}
	if !p.Genres.Set || p.Genres.Null || len(p.Genres.Value) != 1 || p.Genres.Value[0] != "Sci-Fi" {
		t.Fatalf("unexpected Genres: %+v", p.Genres)
	}

	nullBytes, err := json.Marshal(OptionalNull[string]())
	if err != nil || string(nullBytes) != "null" {
		t.Fatalf("OptionalNull MarshalJSON = (%q, %v), want (\"null\", nil)", string(nullBytes), err)
	}
	valBytes, err := json.Marshal(OptionalValue("hello"))
	if err != nil || string(valBytes) != `"hello"` {
		t.Fatalf("OptionalValue MarshalJSON = (%q, %v), want (\"\\\"hello\\\"\", nil)", string(valBytes), err)
	}
}

func TestMetadataLockKeyValidators(t *testing.T) {
	for _, k := range []string{"title", "title_sort", "external_ids", "credits", "credits.writer", "credits.cover_artist", "credits.author"} {
		if !IsValidSeriesMetadataLockKey(k) {
			t.Errorf("expected series lock key %q to be valid", k)
		}
	}
	for _, k := range []string{"chapter_start", "chapter_end", "chapter_range_source", "chapter_range", "cover_policy", "cover_volume_id", "cover_image_digest", "*", "number", "release_date", "memberships", "unknown"} {
		if IsValidSeriesMetadataLockKey(k) {
			t.Errorf("expected series lock key %q to be invalid", k)
		}
	}

	for _, k := range []string{"title", "number", "summary", "release_date", "external_ids", "memberships", "credits", "credits.penciller", "credits.translator"} {
		if !IsValidVolumeMetadataLockKey(k) {
			t.Errorf("expected volume lock key %q to be valid", k)
		}
	}
	for _, k := range []string{"chapter_start", "chapter_end", "chapter_range_source", "chapter_range", "kind", "page_count", "preferred_asset_id", "cover_policy", "*", "genres", "tags", "status", "unknown"} {
		if IsValidVolumeMetadataLockKey(k) {
			t.Errorf("expected volume lock key %q to be invalid", k)
		}
	}
}

type recordingMetadataService struct {
	calls int
}

func (r *recordingMetadataService) GetSeriesMetadata(context.Context, *domain.Principal, string) (*SeriesMetadataSnapshot, error) {
	r.calls++
	return &SeriesMetadataSnapshot{SeriesID: "s-1"}, nil
}

func (r *recordingMetadataService) UpdateSeriesMetadata(context.Context, *domain.Principal, string, UpdateSeriesMetadataRequest) (*SeriesMetadataSnapshot, error) {
	r.calls++
	return &SeriesMetadataSnapshot{SeriesID: "s-1"}, nil
}

func (r *recordingMetadataService) GetVolumeMetadata(context.Context, *domain.Principal, string) (*VolumeMetadataSnapshot, error) {
	r.calls++
	return &VolumeMetadataSnapshot{VolumeID: "v-1"}, nil
}

func (r *recordingMetadataService) UpdateVolumeMetadata(context.Context, *domain.Principal, string, UpdateVolumeMetadataRequest) (*VolumeMetadataSnapshot, error) {
	r.calls++
	return &VolumeMetadataSnapshot{VolumeID: "v-1"}, nil
}

func TestAuthorizingMetadataService_PermissionMatrix(t *testing.T) {
	rec := &recordingMetadataService{}
	svc := NewAuthorizingMetadataService(rec)
	ctx := context.Background()

	role := func(name string, perms ...domain.Permission) domain.Role {
		return domain.Role{ID: "r-" + name, Name: name, Permissions: perms}
	}
	readerRole := role("Reader", domain.PermissionLibraryRead, domain.PermissionProgressWrite)
	curatorRole := role("Curator", domain.PermissionLibraryRead, domain.PermissionMetadataEdit)
	adminRole := role("Admin", domain.AllPermissions()...)
	metaOnlyRole := role("MetaOnly", domain.PermissionMetadataEdit)

	cases := []struct {
		name      string
		principal *domain.Principal
		wantRead  error
		wantWrite error
	}{
		{name: "anonymous", principal: nil, wantRead: ErrUnauthorized, wantWrite: ErrUnauthorized},
		{
			name:      "reader",
			principal: domain.NewPrincipal(domain.User{ID: "u-r"}, []domain.Role{readerRole}, domain.CredentialKindPassword, "c1", nil),
			wantRead:  nil,
			wantWrite: ErrForbidden,
		},
		{
			name:      "metadata-only without library:read",
			principal: domain.NewPrincipal(domain.User{ID: "u-m"}, []domain.Role{metaOnlyRole}, domain.CredentialKindPassword, "c2", nil),
			wantRead:  ErrForbidden,
			wantWrite: ErrForbidden,
		},
		{
			name:      "curator",
			principal: domain.NewPrincipal(domain.User{ID: "u-c"}, []domain.Role{curatorRole}, domain.CredentialKindPassword, "c3", nil),
			wantRead:  nil,
			wantWrite: nil,
		},
		{
			name:      "admin",
			principal: domain.NewPrincipal(domain.User{ID: "u-a"}, []domain.Role{adminRole}, domain.CredentialKindPassword, "c4", nil),
			wantRead:  nil,
			wantWrite: nil,
		},
		{
			name:      "admin with read PAT",
			principal: domain.NewPrincipal(domain.User{ID: "u-a"}, []domain.Role{adminRole}, domain.CredentialKindPAT, "p1", []domain.PATScope{domain.ScopeRead}),
			wantRead:  nil,
			wantWrite: ErrForbidden,
		},
		{
			name:      "reader with metadata:write PAT",
			principal: domain.NewPrincipal(domain.User{ID: "u-r"}, []domain.Role{readerRole}, domain.CredentialKindPAT, "p2", []domain.PATScope{domain.ScopeMetadataWrite}),
			wantRead:  nil,
			wantWrite: ErrForbidden,
		},
		{
			name:      "curator with metadata:write PAT",
			principal: domain.NewPrincipal(domain.User{ID: "u-c"}, []domain.Role{curatorRole}, domain.CredentialKindPAT, "p3", []domain.PATScope{domain.ScopeMetadataWrite}),
			wantRead:  nil,
			wantWrite: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := rec.calls
			if _, err := svc.GetSeriesMetadata(ctx, tc.principal, "s-1"); !errors.Is(err, tc.wantRead) {
				t.Errorf("GetSeriesMetadata err = %v, want %v", err, tc.wantRead)
			}
			if _, err := svc.GetVolumeMetadata(ctx, tc.principal, "v-1"); !errors.Is(err, tc.wantRead) {
				t.Errorf("GetVolumeMetadata err = %v, want %v", err, tc.wantRead)
			}
			if _, err := svc.UpdateSeriesMetadata(ctx, tc.principal, "s-1", UpdateSeriesMetadataRequest{}); !errors.Is(err, tc.wantWrite) {
				t.Errorf("UpdateSeriesMetadata err = %v, want %v", err, tc.wantWrite)
			}
			if _, err := svc.UpdateVolumeMetadata(ctx, tc.principal, "v-1", UpdateVolumeMetadataRequest{}); !errors.Is(err, tc.wantWrite) {
				t.Errorf("UpdateVolumeMetadata err = %v, want %v", err, tc.wantWrite)
			}
			wantDelta := 0
			if tc.wantRead == nil {
				wantDelta += 2
			}
			if tc.wantWrite == nil {
				wantDelta += 2
			}
			if got := rec.calls - before; got != wantDelta {
				t.Errorf("delegated call count = %d, want %d", got, wantDelta)
			}
		})
	}
}
