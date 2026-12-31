package scanner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/epub"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/jobs"
	"github.com/inexcession/tobiten/internal/module"
)

// ModuleName is the canonical compiled-in module name for the library scanner (ADR-0018 §1).
const ModuleName = "scanner"

// ScanJobPayload is the JSON payload persisted on durable SCAN jobs (ADR-0003 §7, ADR-0017 §1).
type ScanJobPayload struct {
	LibraryID string `json:"library_id"`
}

// ScanDedupeKey returns the active-job deduplication key for scanning libraryID (ADR-0017 §1).
func ScanDedupeKey(libraryID string) (string, error) {
	return domain.ScanJobDedupeKey(libraryID)
}

// JobTrigger enqueues durable background jobs (implemented by *jobs.Service).
type JobTrigger interface {
	Trigger(ctx context.Context, req jobs.TriggerRequest) (string, error)
}

// DetailedJobTrigger is an optional JobTrigger extension that reports whether a new
// job was inserted and its state at admission.
type DetailedJobTrigger interface {
	JobTrigger
	TriggerOutcome(ctx context.Context, req jobs.TriggerRequest) (jobs.TriggerOutcome, error)
}

// DefaultScanMaxAttempts is the default attempt budget for durable SCAN jobs (ADR-0017 §1, §7).
// Interrupted attempts count toward max_attempts on startup recovery, so 3 attempts allows
// two restarts or crashes to recover cleanly before failing a third interrupted attempt.
const DefaultScanMaxAttempts = domain.DefaultJobMaxAttempts

// DefaultCancelCheckInterval is the default minimum interval between database
// cancellation probes inside a running job handler.
const DefaultCancelCheckInterval = 250 * time.Millisecond

// ErrInvalidCancelCheckInterval reports a negative cancellation probe interval.
var ErrInvalidCancelCheckInterval = errors.New("scanner: cancel check interval must be non-negative")

// NewThrottledCancelProbe wraps checkCancelled so database-backed cancellation
// probes run at most once per interval while still checking checkCtx on every call.
// A non-positive interval selects DefaultCancelCheckInterval.
func NewThrottledCancelProbe(
	interval time.Duration,
	checkCancelled func(context.Context) (bool, error),
) func(context.Context) error {
	return newThrottledCancelProbe(interval, time.Now, checkCancelled)
}

func newThrottledCancelProbe(
	interval time.Duration,
	nowFn func() time.Time,
	checkCancelled func(context.Context) (bool, error),
) func(context.Context) error {
	if interval <= 0 {
		interval = DefaultCancelCheckInterval
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	var (
		mu        sync.Mutex
		hasLast   bool
		lastProbe time.Time
		cancelled bool
	)
	return func(checkCtx context.Context) error {
		if checkCtx != nil {
			if err := checkCtx.Err(); err != nil {
				return err
			}
		}
		if checkCancelled == nil {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if checkCtx != nil {
			if err := checkCtx.Err(); err != nil {
				return err
			}
		}
		if cancelled {
			return jobs.ErrJobCancelled
		}
		now := nowFn()
		if hasLast && !now.Before(lastProbe) && now.Sub(lastProbe) < interval {
			return nil
		}
		isCancelled, err := checkCancelled(checkCtx)
		hasLast = true
		lastProbe = nowFn()
		if err != nil {
			return err
		}
		if isCancelled {
			cancelled = true
			return jobs.ErrJobCancelled
		}
		return nil
	}
}

// TriggerScanOptions configures an individual library scan job trigger.
type TriggerScanOptions struct {
	CreatedBy   *string
	MaxAttempts int
	RunAfter    time.Time
}

// TriggerScan enqueues a deduplicated durable SCAN job for libraryID via trigger (ADR-0017 §§1–2),
// rejecting with app.ErrConflict if a RELOCATE_ROOT job is active for libraryID (M1B-D7).
func TriggerScan(ctx context.Context, trigger JobTrigger, libraryID string, opts TriggerScanOptions) (string, error) {
	if trigger == nil {
		return "", fmt.Errorf("%w: job trigger is unavailable", app.ErrServiceBusy)
	}
	req, err := buildScanTriggerRequest(libraryID, opts)
	if err != nil {
		return "", err
	}
	return trigger.Trigger(ctx, req)
}

func buildScanTriggerRequest(libraryID string, opts TriggerScanOptions) (jobs.TriggerRequest, error) {
	dedupeKey, err := ScanDedupeKey(libraryID)
	if err != nil {
		return jobs.TriggerRequest{}, fmt.Errorf("%w: %w", app.ErrInvalidInput, err)
	}
	relocateKey, err := domain.RelocateRootJobDedupeKey(libraryID)
	if err != nil {
		return jobs.TriggerRequest{}, fmt.Errorf("%w: %w", app.ErrInvalidInput, err)
	}
	lockKey, err := domain.LibraryJobLockKey(libraryID)
	if err != nil {
		return jobs.TriggerRequest{}, fmt.Errorf("%w: %w", app.ErrInvalidInput, err)
	}
	payload, err := json.Marshal(ScanJobPayload{LibraryID: libraryID})
	if err != nil {
		return jobs.TriggerRequest{}, fmt.Errorf("marshaling scan job payload: %w", err)
	}
	maxAttempts := opts.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = DefaultScanMaxAttempts
	}
	return jobs.TriggerRequest{
		Kind:               domain.JobKindScan,
		Payload:            payload,
		DedupeKey:          &dedupeKey,
		LockKey:            lockKey,
		ConflictDedupeKeys: []string{relocateKey},
		MaxAttempts:        maxAttempts,
		CreatedBy:          opts.CreatedBy,
		RunAfter:           opts.RunAfter,
	}, nil
}

// ModuleOptions configures the compiled-in scanner job module.
type ModuleOptions struct {
	// Workers caps concurrent file inspections within a single scan (M1B-D2).
	// Zero selects DefaultInspectionWorkers.
	Workers int

	// Formats selects the container format registry used during scans.
	// When nil, a default registry with cbz, cbr, cb7, and epub formats is created.
	Formats *container.FormatRegistry

	// DecoderLimiter optionally bounds concurrent CBR and CB7 decoder use.
	DecoderLimiter *container.DecoderLimiter

	// PDFService optionally supplies the shared context-aware PDF inspection service.
	PDFService *pdf.Service

	// CancelCheckInterval sets the minimum interval between database cancellation
	// probes during a scan. Zero selects DefaultCancelCheckInterval.
	CancelCheckInterval time.Duration
}

// Module wires the library Scanner as a compiled-in module declaring the durable SCAN
// job kind, its container formats, and its worker execution handler (ADR-0017, ADR-0018).
type Module struct {
	scanner             *Scanner
	workers             int
	formats             *container.FormatRegistry
	limiter             *container.DecoderLimiter
	pdfService          *pdf.Service
	cancelCheckInterval time.Duration
}

var (
	_ module.Module                  = (*Module)(nil)
	_ module.JobKindProvider         = (*Module)(nil)
	_ module.ContainerFormatProvider = (*Module)(nil)
	_ jobs.KindRegistrar             = (*Module)(nil)
)

// NewModule constructs a scanner module backed by sc.
func NewModule(sc *Scanner, opts ModuleOptions) (*Module, error) {
	if sc == nil {
		return nil, errors.New("scanner: scanner is required")
	}
	if opts.Workers < 0 {
		return nil, ErrInvalidWorkerCount
	}
	if opts.CancelCheckInterval < 0 {
		return nil, ErrInvalidCancelCheckInterval
	}
	formats := opts.Formats
	if formats == nil {
		formats = container.NewFormatRegistry()
		for _, f := range []container.Format{cbz.Format(), rar.Format(), sevenzip.Format(), epub.Format()} {
			if err := formats.Register(f); err != nil {
				return nil, fmt.Errorf("scanner: register %s format: %w", f.Name, err)
			}
		}
	}
	return &Module{
		scanner:             sc,
		workers:             opts.Workers,
		formats:             formats,
		limiter:             opts.DecoderLimiter,
		pdfService:          opts.PDFService,
		cancelCheckInterval: opts.CancelCheckInterval,
	}, nil
}

// Name returns the canonical module name ("scanner").
func (m *Module) Name() string {
	return ModuleName
}

// JobKinds declares the durable SCAN job kind and its RESTART recovery policy (ADR-0017 §7).
// Move, modify, and missing reconciliation require a complete seen-set over all roots, so a
// restarted attempt re-walks all roots while skipping unchanged committed files by size+mtime.
func (m *Module) JobKinds() []module.JobKind {
	return []module.JobKind{
		module.JobKindSpec{
			Kind:   domain.JobKindScan,
			Policy: domain.JobResumeRestart,
		},
	}
}

// ContainerFormats returns the container formats handled by the scanner module (ADR-0018 S8).
func (m *Module) ContainerFormats() []container.Format {
	if m == nil || m.formats == nil {
		return nil
	}
	return m.formats.Formats()
}

// RegisterJobs attaches the SCAN execution handler to r.
func (m *Module) RegisterJobs(r *jobs.Runner) error {
	if r == nil {
		return errors.New("scanner: job runner is required")
	}
	if m == nil || m.scanner == nil {
		return errors.New("scanner: scanner is required")
	}
	return r.RegisterKind(jobs.KindConfig{
		Kind:         domain.JobKindScan,
		ResumePolicy: domain.JobResumeRestart,
		Handler:      jobs.HandlerFunc(m.handleScanJob),
	})
}

func decodeScanJobPayload(raw json.RawMessage) (ScanJobPayload, error) {
	var payload ScanJobPayload
	if len(bytes.TrimSpace(raw)) == 0 {
		return payload, fmt.Errorf("%w: scan job payload is required", jobs.ErrPermanentFailure)
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return payload, fmt.Errorf("%w: invalid scan job payload: %v", jobs.ErrPermanentFailure, err)
	}
	if strings.TrimSpace(payload.LibraryID) == "" {
		return payload, fmt.Errorf("%w: %w", jobs.ErrPermanentFailure, domain.ErrEmptyLibraryID)
	}
	return payload, nil
}

type scanGuardedRootCheckpoint struct {
	LibraryRootID        string `json:"library_root_id"`
	RootPath             string `json:"root_path"`
	ProposedRemovalCount int    `json:"proposed_removal_count"`
	MarkerFile           string `json:"marker_file"`
	MarkerStatus         string `json:"marker_status"`
	ConfirmationToken    string `json:"confirmation_token"`
	Reason               string `json:"reason"`
	Error                string `json:"error,omitempty"`
}

type scanJobCheckpoint struct {
	Status       string                      `json:"status"`
	GuardedRoots []scanGuardedRootCheckpoint `json:"guarded_roots"`
}

func buildGuardedRootsCheckpoint(guarded []RootGuardDiagnostic) scanJobCheckpoint {
	items := make([]scanGuardedRootCheckpoint, 0, len(guarded))
	for _, g := range guarded {
		items = append(items, scanGuardedRootCheckpoint{
			LibraryRootID:        g.LibraryRootID,
			RootPath:             g.RootPath.Display,
			ProposedRemovalCount: g.ProposedRemovalCount,
			MarkerFile:           RootMarkerFilename,
			MarkerStatus:         g.MarkerStatus,
			ConfirmationToken:    g.ConfirmationToken,
			Reason:               "zero_confirmed_known_assets",
			Error:                formatSafeDiagnosticError(g.Err),
		})
	}
	return scanJobCheckpoint{
		Status:       "guarded_roots_withheld",
		GuardedRoots: items,
	}
}

func (m *Module) handleScanJob(ctx context.Context, exec *jobs.Execution) error {
	payload, err := decodeScanJobPayload(exec.Job().Payload)
	if err != nil {
		return err
	}

	res, err := m.scanner.ScanLibrary(ctx, payload.LibraryID, ScanOptions{
		Workers:        m.workers,
		Formats:        m.formats,
		DecoderLimiter: m.limiter,
		PDFService:     m.pdfService,
		OnProgress: func(scannedCount int64, currentPath string) {
			exec.ReportProgress(ctx, scannedCount, currentPath)
		},
		CheckCancel: NewThrottledCancelProbe(m.cancelCheckInterval, exec.CheckCancelled),
	})
	if err != nil {
		if errors.Is(err, jobs.ErrJobCancelled) {
			return err
		}
		if errors.Is(err, ErrLibraryNotFound) ||
			errors.Is(err, domain.ErrEmptyLibraryID) ||
			errors.Is(err, ErrInvalidWorkerCount) {
			return fmt.Errorf("%w: %w", jobs.ErrPermanentFailure, err)
		}
		return err
	}
	if !res.Offline && !res.Complete && !res.ApplyRemovals && len(res.IncompletePrefixes) == 0 && len(res.GuardedRoots) == 0 {
		return fmt.Errorf("%w: library %q", ErrIncompleteWalk, payload.LibraryID)
	}
	cancelled, cancelErr := exec.CheckCancelled(ctx)
	if cancelErr != nil {
		return cancelErr
	}
	if cancelled {
		return jobs.ErrJobCancelled
	}
	if len(res.GuardedRoots) > 0 {
		if err := exec.SaveCheckpointValue(ctx, buildGuardedRootsCheckpoint(res.GuardedRoots)); err != nil {
			return err
		}
	}
	return nil
}
