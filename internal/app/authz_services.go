package app

import (
	"context"

	"github.com/inexcession/tobiten/internal/domain"
)

// NewAuthorizingServices wraps non-nil application services in permission-enforcing
// decorators so adapters never bypass permission checks (ADR-0006 §4, ADR-0018 §1).
func NewAuthorizingServices(next *Services) *Services {
	if next == nil {
		return nil
	}
	out := &Services{
		Setup:        next.Setup,
		BasicAuth:    next.BasicAuth,
		PATAuth:      next.PATAuth,
		Session:      next.Session,
		SessionAuth:  next.SessionAuth,
		KomgaSession: next.KomgaSession,
	}
	if next.Jobs != nil {
		out.Jobs = NewAuthorizingJobService(next.Jobs)
	}
	if next.Events != nil {
		out.Events = NewAuthorizingEventService(next.Events)
	}
	if next.Library != nil {
		out.Library = NewAuthorizingLibraryService(next.Library)
	}
	if next.LibraryConfig != nil {
		out.LibraryConfig = NewAuthorizingLibraryConfigService(next.LibraryConfig)
	}
	if next.Metadata != nil {
		out.Metadata = NewAuthorizingMetadataService(next.Metadata)
	}
	if next.Pages != nil {
		out.Pages = NewAuthorizingPageService(next.Pages)
	}
	if next.EPUB != nil {
		out.EPUB = NewAuthorizingEPUBService(next.EPUB)
	}
	if next.Reading != nil {
		out.Reading = NewAuthorizingReadingService(next.Reading)
	}
	if next.Curation != nil {
		out.Curation = NewAuthorizingCurationService(next.Curation)
	}
	if next.Admin != nil {
		out.Admin = NewAuthorizingAdminService(next.Admin)
	}
	if next.SystemDiagnostics != nil {
		out.SystemDiagnostics = NewAuthorizingSystemDiagnosticsService(next.SystemDiagnostics)
	}
	return out
}

type authorizingLibraryService struct {
	next LibraryService
}

// NewAuthorizingLibraryService wraps next with permission checks on every LibraryService method.
func NewAuthorizingLibraryService(next LibraryService) LibraryService {
	return &authorizingLibraryService{next: next}
}

func (s *authorizingLibraryService) ListLibraries(ctx context.Context, principal *domain.Principal, filter LibraryFilter) (*LibraryPage, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*LibraryPage, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.ListLibraries(ctx, principal, filter)
	})
}

func (s *authorizingLibraryService) GetLibrary(ctx context.Context, principal *domain.Principal, id string) (*Library, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*Library, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.GetLibrary(ctx, principal, id)
	})
}

func (s *authorizingLibraryService) BrowseFolder(ctx context.Context, principal *domain.Principal, filter FolderBrowseFilter) (*FolderBrowseResult, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*FolderBrowseResult, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.BrowseFolder(ctx, principal, filter)
	})
}

func (s *authorizingLibraryService) ListSeries(ctx context.Context, principal *domain.Principal, filter SeriesFilter) (*SeriesPage, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*SeriesPage, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.ListSeries(ctx, principal, filter)
	})
}

func (s *authorizingLibraryService) GetSeries(ctx context.Context, principal *domain.Principal, id string) (*Series, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*Series, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.GetSeries(ctx, principal, id)
	})
}

func (s *authorizingLibraryService) ListVolumes(ctx context.Context, principal *domain.Principal, filter VolumeFilter) (*VolumePage, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*VolumePage, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.ListVolumes(ctx, principal, filter)
	})
}

func (s *authorizingLibraryService) GetVolume(ctx context.Context, principal *domain.Principal, id string) (*Volume, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*Volume, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.GetVolume(ctx, principal, id)
	})
}

func (s *authorizingLibraryService) CountSeriesVolumes(ctx context.Context, principal *domain.Principal, seriesIDs []string) (map[string]SeriesBookCounts, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (map[string]SeriesBookCounts, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.CountSeriesVolumes(ctx, principal, seriesIDs)
	})
}

func (s *authorizingLibraryService) ScanLibrary(ctx context.Context, principal *domain.Principal, libraryID string) (string, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryAdmin, func() (string, error) {
		if s.next == nil {
			return "", ErrNotImplemented
		}
		return s.next.ScanLibrary(ctx, principal, libraryID)
	})
}

type authorizingLibraryConfigService struct {
	next LibraryConfigService
}

// NewAuthorizingLibraryConfigService wraps next with library:admin permission checks on every method.
func NewAuthorizingLibraryConfigService(next LibraryConfigService) LibraryConfigService {
	return &authorizingLibraryConfigService{next: next}
}

func (s *authorizingLibraryConfigService) CreateLibrary(ctx context.Context, principal *domain.Principal, req CreateLibraryRequest) (*CreateLibraryResult, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryAdmin, func() (*CreateLibraryResult, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.CreateLibrary(ctx, principal, req)
	})
}

func (s *authorizingLibraryConfigService) AddRoot(ctx context.Context, principal *domain.Principal, req AddLibraryRootRequest) (*domain.LibraryRoot, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryAdmin, func() (*domain.LibraryRoot, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.AddRoot(ctx, principal, req)
	})
}

func (s *authorizingLibraryConfigService) RemoveRoot(ctx context.Context, principal *domain.Principal, req RemoveLibraryRootRequest) error {
	return Authorize(principal, domain.PermissionLibraryAdmin, func() error {
		if s.next == nil {
			return ErrNotImplemented
		}
		return s.next.RemoveRoot(ctx, principal, req)
	})
}

func (s *authorizingLibraryConfigService) SetManagedIntakePath(ctx context.Context, principal *domain.Principal, req SetManagedIntakePathRequest) (*domain.Library, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryAdmin, func() (*domain.Library, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.SetManagedIntakePath(ctx, principal, req)
	})
}

func (s *authorizingLibraryConfigService) RelocateRoot(ctx context.Context, principal *domain.Principal, req RelocateRootRequest) (string, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryAdmin, func() (string, error) {
		if s.next == nil {
			return "", ErrNotImplemented
		}
		return s.next.RelocateRoot(ctx, principal, req)
	})
}

type authorizingPageService struct {
	next PageService
}

// NewAuthorizingPageService wraps next with library:read permission checks on every PageService method.
func NewAuthorizingPageService(next PageService) PageService {
	return &authorizingPageService{next: next}
}

func (s *authorizingPageService) ListVolumePages(ctx context.Context, principal *domain.Principal, volumeID string) ([]PageEntry, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() ([]PageEntry, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.ListVolumePages(ctx, principal, volumeID)
	})
}

func (s *authorizingPageService) OpenVolumePage(ctx context.Context, principal *domain.Principal, volumeID string, pageNumber int, opts PageReadOptions) (*PageStream, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*PageStream, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.OpenVolumePage(ctx, principal, volumeID, pageNumber, opts)
	})
}

func (s *authorizingPageService) OpenVolumeFile(ctx context.Context, principal *domain.Principal, volumeID string) (*FileStream, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*FileStream, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.OpenVolumeFile(ctx, principal, volumeID)
	})
}

type authorizingReadingService struct {
	next ReadingService
}

// NewAuthorizingReadingService wraps next with permission checks on every ReadingService method.
func NewAuthorizingReadingService(next ReadingService) ReadingService {
	return &authorizingReadingService{next: next}
}

func (s *authorizingReadingService) GetProgress(ctx context.Context, principal *domain.Principal, volumeID string) (*ReadingProgress, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*ReadingProgress, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.GetProgress(ctx, principal, volumeID)
	})
}

func (s *authorizingReadingService) UpdateProgress(ctx context.Context, principal *domain.Principal, req UpdateProgressRequest) (*ReadingProgress, error) {
	if err := RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionProgressWrite); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.UpdateProgress(ctx, principal, req)
}

func (s *authorizingReadingService) MarkAsRead(ctx context.Context, principal *domain.Principal, volumeID string) (*ReadingProgress, error) {
	if err := RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionProgressWrite); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.MarkAsRead(ctx, principal, volumeID)
}

func (s *authorizingReadingService) MarkAsUnread(ctx context.Context, principal *domain.Principal, volumeID string) error {
	if err := RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionProgressWrite); err != nil {
		return err
	}
	if s.next == nil {
		return ErrNotImplemented
	}
	return s.next.MarkAsUnread(ctx, principal, volumeID)
}

func (s *authorizingReadingService) MarkAsUnreadWithSource(ctx context.Context, principal *domain.Principal, volumeID, source string) error {
	if err := RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionProgressWrite); err != nil {
		return err
	}
	if s.next == nil {
		return ErrNotImplemented
	}
	return s.next.MarkAsUnreadWithSource(ctx, principal, volumeID, source)
}

func (s *authorizingReadingService) GetSeriesProgressSummary(ctx context.Context, principal *domain.Principal, seriesID string) (*SeriesProgressSummary, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*SeriesProgressSummary, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.GetSeriesProgressSummary(ctx, principal, seriesID)
	})
}

func (s *authorizingReadingService) ApplySeriesWatermark(ctx context.Context, principal *domain.Principal, req ApplySeriesWatermarkRequest) error {
	if err := RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionProgressWrite); err != nil {
		return err
	}
	if s.next == nil {
		return ErrNotImplemented
	}
	return s.next.ApplySeriesWatermark(ctx, principal, req)
}

type authorizingCurationService struct {
	next CurationService
}

var (
	trashStageRestorePermissions = []domain.Permission{domain.PermissionMetadataEdit, domain.PermissionLibraryAdmin}
	trashListPermissions         = []domain.Permission{domain.PermissionMetadataEdit, domain.PermissionLibraryAdmin, domain.PermissionTrashPurge}
)

// NewAuthorizingCurationService wraps next with permission checks on every CurationService method.
func NewAuthorizingCurationService(next CurationService) CurationService {
	return &authorizingCurationService{next: next}
}

func (s *authorizingCurationService) GetCover(ctx context.Context, principal *domain.Principal, kind domain.ItemType, targetID string) (*CoverRendition, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*CoverRendition, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.GetCover(ctx, principal, kind, targetID)
	})
}

func (s *authorizingCurationService) HidePage(ctx context.Context, principal *domain.Principal, req HidePageRequest) error {
	return Authorize(principal, domain.PermissionMetadataEdit, func() error {
		if s.next == nil {
			return ErrNotImplemented
		}
		return s.next.HidePage(ctx, principal, req)
	})
}

func (s *authorizingCurationService) StageTrash(ctx context.Context, principal *domain.Principal, req StageTrashRequest) error {
	return AuthorizeAny(principal, trashStageRestorePermissions, func() error {
		if s.next == nil {
			return ErrNotImplemented
		}
		return s.next.StageTrash(ctx, principal, req)
	})
}

func (s *authorizingCurationService) ListTrash(ctx context.Context, principal *domain.Principal) ([]TrashItem, error) {
	return AuthorizeAnyValue(principal, trashListPermissions, func() ([]TrashItem, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.ListTrash(ctx, principal)
	})
}

func (s *authorizingCurationService) RestoreTrash(ctx context.Context, principal *domain.Principal, itemID string) error {
	return AuthorizeAny(principal, trashStageRestorePermissions, func() error {
		if s.next == nil {
			return ErrNotImplemented
		}
		return s.next.RestoreTrash(ctx, principal, itemID)
	})
}

func (s *authorizingCurationService) PurgeTrash(ctx context.Context, principal *domain.Principal, req PurgeTrashRequest) (string, error) {
	return AuthorizeValue(principal, domain.PermissionTrashPurge, func() (string, error) {
		if s.next == nil {
			return "", ErrNotImplemented
		}
		return s.next.PurgeTrash(ctx, principal, req)
	})
}

type authorizingAdminService struct {
	next AdminService
}

// NewAuthorizingAdminService wraps next with permission checks on AdminService operations.
func NewAuthorizingAdminService(next AdminService) AdminService {
	return &authorizingAdminService{next: next}
}

func (s *authorizingAdminService) IsSetupSealed(ctx context.Context) (bool, error) {
	if s.next == nil {
		return false, ErrNotImplemented
	}
	return s.next.IsSetupSealed(ctx)
}

func (s *authorizingAdminService) SetupInitialAdmin(ctx context.Context, req SetupAdminRequest) (*domain.User, error) {
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.SetupInitialAdmin(ctx, req)
}

func (s *authorizingAdminService) AuthenticateUser(ctx context.Context, username, password string) (*domain.Principal, error) {
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.AuthenticateUser(ctx, username, password)
}

func (s *authorizingAdminService) ListUsers(ctx context.Context, principal *domain.Principal) ([]domain.User, error) {
	return AuthorizeValue(principal, domain.PermissionUsersAdmin, func() ([]domain.User, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.ListUsers(ctx, principal)
	})
}

func (s *authorizingAdminService) GetUser(ctx context.Context, principal *domain.Principal, id string) (*domain.User, error) {
	return AuthorizeValue(principal, domain.PermissionUsersAdmin, func() (*domain.User, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.GetUser(ctx, principal, id)
	})
}

func (s *authorizingAdminService) CreateUser(ctx context.Context, principal *domain.Principal, req CreateUserRequest) (*domain.User, error) {
	return AuthorizeValue(principal, domain.PermissionUsersAdmin, func() (*domain.User, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.CreateUser(ctx, principal, req)
	})
}

func (s *authorizingAdminService) DeleteUser(ctx context.Context, principal *domain.Principal, id string) error {
	return Authorize(principal, domain.PermissionUsersAdmin, func() error {
		if s.next == nil {
			return ErrNotImplemented
		}
		return s.next.DeleteUser(ctx, principal, id)
	})
}

func (s *authorizingAdminService) CreatePAT(ctx context.Context, principal *domain.Principal, req CreatePATRequest) (*PATCreationResult, error) {
	if err := RequirePATScopes(principal, req.Scopes); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.CreatePAT(ctx, principal, req)
}

func (s *authorizingAdminService) RevokeCredential(ctx context.Context, principal *domain.Principal, credID string) error {
	if err := requirePrincipal(principal); err != nil {
		return err
	}
	if s.next == nil {
		return ErrNotImplemented
	}
	return s.next.RevokeCredential(ctx, principal, credID)
}

func (s *authorizingAdminService) ListJobs(ctx context.Context, principal *domain.Principal) ([]JobInfo, error) {
	if err := requirePrincipal(principal); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.ListJobs(ctx, principal)
}

func (s *authorizingAdminService) GetJob(ctx context.Context, principal *domain.Principal, jobID string) (*JobInfo, error) {
	if err := requirePrincipal(principal); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.GetJob(ctx, principal, jobID)
}

func (s *authorizingAdminService) CancelJob(ctx context.Context, principal *domain.Principal, jobID string) (*JobInfo, error) {
	if err := requirePrincipal(principal); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.CancelJob(ctx, principal, jobID)
}

type authorizingJobService struct {
	next JobService
}

// NewAuthorizingJobService wraps next with authentication enforcement on every JobService method.
// Object-level creator/admin visibility and cancellation authority are enforced by the concrete service.
func NewAuthorizingJobService(next JobService) JobService {
	return &authorizingJobService{next: next}
}

func (s *authorizingJobService) ListJobs(ctx context.Context, principal *domain.Principal) ([]JobInfo, error) {
	if err := requirePrincipal(principal); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.ListJobs(ctx, principal)
}

func (s *authorizingJobService) GetJob(ctx context.Context, principal *domain.Principal, jobID string) (*JobInfo, error) {
	if err := requirePrincipal(principal); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.GetJob(ctx, principal, jobID)
}

func (s *authorizingJobService) CancelJob(ctx context.Context, principal *domain.Principal, jobID string) (*JobInfo, error) {
	if err := requirePrincipal(principal); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.CancelJob(ctx, principal, jobID)
}

type authorizingEventService struct {
	next EventService
}

// NewAuthorizingEventService wraps next with authentication enforcement on EventService.Stream.
// Per-event creator/jobs:read_all visibility filtering is enforced by the concrete service.
func NewAuthorizingEventService(next EventService) EventService {
	return &authorizingEventService{next: next}
}

func (s *authorizingEventService) Stream(
	ctx context.Context,
	principal *domain.Principal,
	filter EventStreamFilter,
	onAttached func() error,
	emit func(StreamEvent) error,
) error {
	if err := requirePrincipal(principal); err != nil {
		return err
	}
	if s.next == nil {
		return ErrNotImplemented
	}
	return s.next.Stream(ctx, principal, filter, onAttached, emit)
}

type authorizingSystemDiagnosticsService struct {
	next SystemDiagnosticsService
}

// NewAuthorizingSystemDiagnosticsService wraps next so only principals holding
// every current permission may read system diagnostics (ADR-0006 §4).
func NewAuthorizingSystemDiagnosticsService(next SystemDiagnosticsService) SystemDiagnosticsService {
	return &authorizingSystemDiagnosticsService{next: next}
}

func (s *authorizingSystemDiagnosticsService) GetDiagnostics(ctx context.Context, principal *domain.Principal) (*SystemDiagnostics, error) {
	if err := RequireAllPermissions(principal, domain.AllPermissions()...); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.GetDiagnostics(ctx, principal)
}

type authorizingMetadataService struct {
	next MetadataService
}

// NewAuthorizingMetadataService wraps next with library:read checks on reads and
// library:read + metadata:edit checks on mutations (ADR-0006 §4, M2-T4.4).
func NewAuthorizingMetadataService(next MetadataService) MetadataService {
	return &authorizingMetadataService{next: next}
}

func (s *authorizingMetadataService) GetSeriesMetadata(ctx context.Context, principal *domain.Principal, seriesID string) (*SeriesMetadataSnapshot, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*SeriesMetadataSnapshot, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.GetSeriesMetadata(ctx, principal, seriesID)
	})
}

func (s *authorizingMetadataService) UpdateSeriesMetadata(ctx context.Context, principal *domain.Principal, seriesID string, req UpdateSeriesMetadataRequest) (*SeriesMetadataSnapshot, error) {
	if err := RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionMetadataEdit); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.UpdateSeriesMetadata(ctx, principal, seriesID, req)
}

func (s *authorizingMetadataService) GetVolumeMetadata(ctx context.Context, principal *domain.Principal, volumeID string) (*VolumeMetadataSnapshot, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*VolumeMetadataSnapshot, error) {
		if s.next == nil {
			return nil, ErrNotImplemented
		}
		return s.next.GetVolumeMetadata(ctx, principal, volumeID)
	})
}

func (s *authorizingMetadataService) UpdateVolumeMetadata(ctx context.Context, principal *domain.Principal, volumeID string, req UpdateVolumeMetadataRequest) (*VolumeMetadataSnapshot, error) {
	if err := RequireAllPermissions(principal, domain.PermissionLibraryRead, domain.PermissionMetadataEdit); err != nil {
		return nil, err
	}
	if s.next == nil {
		return nil, ErrNotImplemented
	}
	return s.next.UpdateVolumeMetadata(ctx, principal, volumeID, req)
}

type authorizingEPUBService struct {
	next EPUBService
}

// NewAuthorizingEPUBService wraps next with PermissionLibraryRead checks on every EPUBService method.
func NewAuthorizingEPUBService(next EPUBService) EPUBService {
	return &authorizingEPUBService{next: next}
}

func (s *authorizingEPUBService) GetPublication(ctx context.Context, principal *domain.Principal, volumeID string) (*EPUBPublication, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*EPUBPublication, error) {
		if s.next == nil {
			return nil, ErrServiceBusy
		}
		return s.next.GetPublication(ctx, principal, volumeID)
	})
}

func (s *authorizingEPUBService) OpenSpineItem(ctx context.Context, principal *domain.Principal, volumeID string, index int, opts EPUBReadOptions) (*EPUBResourceStream, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*EPUBResourceStream, error) {
		if s.next == nil {
			return nil, ErrServiceBusy
		}
		return s.next.OpenSpineItem(ctx, principal, volumeID, index, opts)
	})
}

func (s *authorizingEPUBService) OpenResource(ctx context.Context, principal *domain.Principal, volumeID, basePath, ref string, opts EPUBReadOptions) (*EPUBResourceStream, error) {
	return AuthorizeValue(principal, domain.PermissionLibraryRead, func() (*EPUBResourceStream, error) {
		if s.next == nil {
			return nil, ErrServiceBusy
		}
		return s.next.OpenResource(ctx, principal, volumeID, basePath, ref, opts)
	})
}
