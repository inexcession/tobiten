package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/auth"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/cbz"
	"github.com/inexcession/tobiten/internal/container/epub"
	"github.com/inexcession/tobiten/internal/container/extractcache"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/events"
	tobitenimage "github.com/inexcession/tobiten/internal/image"
	"github.com/inexcession/tobiten/internal/jobs"
	"github.com/inexcession/tobiten/internal/library"
	"github.com/inexcession/tobiten/internal/library/curation"
	"github.com/inexcession/tobiten/internal/library/paths"
	"github.com/inexcession/tobiten/internal/library/roots"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/logging"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/storage/postgres/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/tetratelabs/wazero"
)

// daemonLockID is separate from the migration lock ("tobitend" in ASCII hex).
const daemonLockID int64 = 0x746f626974656e64

type localPostgres interface {
	Start(context.Context) error
	Stop(context.Context) error
	Running() bool
	DatabaseURL() string
}

type localFilesystemDiagnosticsProvider interface {
	FilesystemType() string
	IsNetworkFS() bool
}

const maxDiagnosticFSTypeLen = 64

func sanitizeFilesystemType(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > maxDiagnosticFSTypeLen {
		return ""
	}
	for i := range len(s) {
		c := s[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		isAllowedPunct := c == '.' || c == '_' || c == '-' || c == '+'
		if !isAlpha && !isDigit && !isAllowedPunct {
			return ""
		}
	}
	return s
}

func buildSystemDiagnosticsSnapshot(storageMode string, local localPostgres) app.SystemDiagnostics {
	mode := strings.ToLower(strings.TrimSpace(storageMode))
	diag := app.SystemDiagnostics{
		StorageMode: mode,
	}
	if mode != "local" {
		return diag
	}
	diag.EmbeddedFilesystem.Applicable = true
	provider, ok := local.(localFilesystemDiagnosticsProvider)
	if !ok || provider == nil {
		return diag
	}
	fsType := sanitizeFilesystemType(provider.FilesystemType())
	isNetwork := provider.IsNetworkFS()
	if fsType == "" && !isNetwork {
		return diag
	}
	diag.EmbeddedFilesystem.Observed = true
	if fsType != "" {
		diag.EmbeddedFilesystem.FilesystemType = &fsType
	}
	diag.EmbeddedFilesystem.NetworkFilesystemWarning = &isNetwork
	return diag
}

func defaultSystemDiagnosticsService(cfg *config.Config) app.SystemDiagnosticsService {
	var storageMode string
	if cfg != nil {
		storageMode = cfg.StorageMode
	}
	return app.NewSystemDiagnosticsService(buildSystemDiagnosticsSnapshot(storageMode, nil))
}

func attachSystemDiagnostics(ds *daemonServices, cfg *config.Config, local localPostgres) {
	if ds == nil || ds.app == nil {
		return
	}
	var storageMode string
	if cfg != nil {
		storageMode = cfg.StorageMode
	}
	snapshot := buildSystemDiagnosticsSnapshot(storageMode, local)
	ds.app.SystemDiagnostics = app.NewAuthorizingSystemDiagnosticsService(
		app.NewSystemDiagnosticsService(snapshot),
	)
}

type daemonStorage struct {
	owner *pgx.Conn
	pool  *pgxpool.Pool
	local localPostgres
}

func (d *daemonStorage) close() error {
	if d.pool != nil {
		d.pool.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Keep the DB session until the supervised process has confirmed its exit.
	// A failed Stop retains the supervisor's data/socket locks and this owner.
	if d.local != nil && d.local.Running() {
		if err := d.local.Stop(ctx); err != nil {
			return err
		}
	}
	if d.owner != nil {
		return d.owner.Close(ctx)
	}
	return nil
}

// finishCleanup deliberately outlives cancellation: exiting while a child is
// unaccounted for would discard its ownership locks and permit an unsafe successor.
func (d *daemonStorage) finishCleanup(logger *slog.Logger) {
	failed := false
	for {
		err := d.close()
		if err == nil {
			if failed {
				logger.Info("PostgreSQL cleanup completed")
			}
			return
		}
		if !failed {
			logger.Error("PostgreSQL cleanup failed; retaining ownership and retrying", logging.Err(err))
		}
		failed = true
		time.Sleep(time.Second)
	}
}

// openDaemonStorage returns a non-nil cleanup handle on failure if a child still
// needs cleanup. Callers must retain it and retry close before relinquishing ownership.
func openDaemonStorage(ctx context.Context, cfg *config.Config) (*daemonStorage, error) {
	return defaultDaemonDependencies().openDaemonStorage(ctx, cfg)
}

func (d daemonDependencies) openDaemonStorage(ctx context.Context, cfg *config.Config) (*daemonStorage, error) {
	s := &daemonStorage{}
	if err := s.openWithDependencies(ctx, cfg, d); err != nil {
		if cleanupErr := s.close(); cleanupErr != nil {
			return s, errors.Join(err, cleanupErr)
		}
		return nil, err
	}
	return s, nil
}

func (d *daemonStorage) openWithDependencies(ctx context.Context, cfg *config.Config, deps daemonDependencies) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	frozen, err := identifyStorageContext(ctx, cfg)
	if err != nil {
		return err
	}
	cfg.SetResolvedDataDir(frozen.dataDir)
	connectionString := cfg.DatabaseURL
	if cfg.StorageMode == "local" {
		// The supervisor emits bootstrap diagnostics before persisted logging is available.
		d.local, err = deps.localPostgres(embedded.Options{DataDir: cfg.PostgresDir, BinDir: cfg.PgBin,
			Logger: bootstrapLogger()})
		if err != nil {
			return err
		}
		if err = d.local.Start(ctx); err != nil {
			return err
		}
		connectionString = d.local.DatabaseURL()
	}
	d.owner, err = pgx.Connect(ctx, connectionString)
	if err != nil {
		return errors.New("could not connect to PostgreSQL; check TOBITEN_DATABASE_URL or local PostgreSQL configuration")
	}
	var version int
	if err = d.owner.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
		return err
	}
	if version < 180000 {
		return errors.New("PostgreSQL 18 or later is required")
	}
	var owned bool
	if err = d.owner.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", daemonLockID).Scan(&owned); err != nil {
		return err
	}
	if !owned {
		return errors.New("another tobitend already owns this database; stop it before starting another daemon")
	}
	if err = migrations.RunFS(ctx, d.owner, migrations.CoreFS); err != nil {
		return err
	}
	d.pool, err = postgres.OpenPool(ctx, connectionString)
	if err != nil {
		return errors.New("could not open PostgreSQL application pool")
	}
	settings, err := postgres.NewSettingsRepository(d.pool).GetSettingsMap(ctx)
	if err != nil {
		return err
	}
	return applyStartupSettingsContext(ctx, cfg, settings, frozen)
}

func defaultDaemonRelocator(pool *pgxpool.Pool, cfg *config.Config, reservedPaths [][]byte, hasReserved bool) (*roots.Relocator, error) {
	if !hasReserved {
		reserved, err := resolveDaemonReservedPaths(cfg)
		if err != nil {
			return nil, err
		}
		reservedPaths = reserved.asSlice()
	}
	return roots.NewRelocator(postgres.NewTransactor(pool), roots.RelocatorOptions{
		ReservedPaths: reservedPaths,
	})
}

func defaultDaemonWatcher(pool *pgxpool.Pool, cfg *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
	if ds == nil || ds.jobs == nil {
		return nil, errors.New("daemon job service is required for mount watcher")
	}
	pollInterval, err := parseScannerPollInterval(cfg)
	if err != nil {
		return nil, err
	}
	return scanner.NewWatcher(scanner.WatcherOptions{
		Roots:        postgres.NewLibraryRepository(pool),
		Trigger:      ds.jobs,
		PollInterval: pollInterval,
		Logger:       slog.Default(),
	})
}

const maxPollIntervalSeconds = math.MaxInt64 / int64(time.Second)

// parseScannerPollInterval reads scanner.poll_interval from PostgreSQL system_settings.
// Supported values are positive Go duration strings (e.g. "30s", "1m") or positive whole
// seconds within time.Duration range; blank or unset selects scanner.DefaultPollInterval (1m).
func parseScannerPollInterval(cfg *config.Config) (time.Duration, error) {
	if cfg == nil {
		return 0, nil
	}
	sys := cfg.SystemSettings()
	keys := make([]string, 0, len(sys))
	for key := range sys {
		keys = append(keys, key)
	}
	slices.Sort(keys)

	var (
		seen    bool
		seenKey string
		val     time.Duration
	)
	for _, key := range keys {
		trimmedKey := strings.TrimSpace(key)
		if !strings.EqualFold(trimmedKey, scanner.PollIntervalSettingKey) {
			continue
		}
		trimmedVal := strings.TrimSpace(sys[key])
		if trimmedVal == "" {
			continue
		}
		d, err := parsePositiveDurationOrSeconds(trimmedVal)
		if err != nil {
			return 0, fmt.Errorf("%w: system_settings %q = %q (%v)", scanner.ErrInvalidPollInterval, key, sys[key], err)
		}
		if seen {
			return 0, fmt.Errorf("%w: conflicting poll interval settings %q (%s) and %q (%s)",
				scanner.ErrInvalidPollInterval, seenKey, val, key, d)
		}
		seen = true
		seenKey = key
		val = d
	}
	return val, nil
}

func parsePositiveDurationOrSeconds(raw string) (time.Duration, error) {
	secs, err := strconv.ParseInt(raw, 10, 64)
	if err == nil {
		if secs <= 0 {
			return 0, errors.New("must be positive")
		}
		if secs > maxPollIntervalSeconds {
			return 0, fmt.Errorf("seconds value %d exceeds maximum duration (%d seconds)", secs, maxPollIntervalSeconds)
		}
		return time.Duration(secs) * time.Second, nil
	}
	if errors.Is(err, strconv.ErrRange) {
		return 0, errors.New("duration out of range")
	}
	d, parseErr := time.ParseDuration(raw)
	if parseErr != nil {
		return 0, parseErr
	}
	if d <= 0 {
		return 0, errors.New("must be positive")
	}
	return d, nil
}

type daemonServices struct {
	app              *app.Services
	jobs             *jobs.Service
	events           *events.StreamService
	metadata         *library.MetadataService
	pages            *library.PageService
	reading          *library.ReadingService
	cover            *curation.CoverService
	coverCache       *tobitenimage.CoverCache
	archiveFormats   *container.FormatRegistry
	decoderLimiter   *container.DecoderLimiter
	pdfService       *pdf.Service
	pdfWarmTimeout   time.Duration
	warmPDF          func(context.Context, *pdf.Runtime) error
	extractCache     *extractcache.Service
	archiveOpener    *library.ArchiveOpener
	sessions         storage.SessionRepository
	reservedPaths    [][]byte
	triggerScan      func(ctx context.Context, libraryID string, opts scanner.TriggerScanOptions) (string, error)
	rootsChanged     atomic.Pointer[func()]
	reaperStop       context.CancelFunc
	reaperDone       chan struct{}
	shutdownGrace    time.Duration
	shutdownGraceSet bool
}

func (ds *daemonServices) setShutdownGrace(grace time.Duration) {
	if ds == nil {
		return
	}
	ds.shutdownGrace = grace
	ds.shutdownGraceSet = true
}

func (ds *daemonServices) grace() time.Duration {
	if ds == nil {
		return defaultDaemonShutdownGrace
	}
	return effectiveShutdownGrace(ds.shutdownGrace, ds.shutdownGraceSet)
}

func (ds *daemonServices) startExtractCache(ctx context.Context) error {
	if ds.extractCache == nil {
		return nil
	}
	res, err := ds.extractCache.Reconcile(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Reconcile marks inventoryIncomplete when store scanning or cleanup fails,
		// so cold extraction stays fail-closed while direct/CBZ serving continues.
		slog.Warn("extraction cache reconciliation incomplete; cold solid extraction disabled until reconciled",
			logging.Err(err),
		)
	} else if res.RemovedStages > 0 || res.RemovedInvalid > 0 {
		slog.Info("cleaned interrupted extraction cache entries",
			slog.Int("removed_stages", res.RemovedStages),
			slog.Int("removed_invalid", res.RemovedInvalid),
		)
	}
	if err := ds.extractCache.Start(ctx); err != nil {
		return fmt.Errorf("starting extraction cache service: %w", err)
	}
	return nil
}

func (ds *daemonServices) startBackground(ctx context.Context) (err error) {
	if ds == nil {
		return nil
	}
	defer func() {
		if err != nil {
			ds.stopBackground()
		}
	}()
	if ds.coverCache != nil {
		removed, err := ds.coverCache.CleanupTemp(ctx)
		if err != nil {
			return fmt.Errorf("cleaning interrupted cover cache temp files: %w", err)
		}
		if removed > 0 {
			slog.Info("cleaned interrupted cover cache temp files", slog.Int("removed", removed))
		}
	}
	if ds.sessions != nil {
		reapCtx, reapCancel := context.WithCancel(ctx)
		done := make(chan struct{})
		ds.reaperStop = reapCancel
		ds.reaperDone = done
		go runSessionReaper(reapCtx, done, ds.sessions, defaultSessionReapInterval, slog.Default())
	}
	if err := ds.startExtractCache(ctx); err != nil {
		return err
	}
	if err := ds.warmAndStartPDF(ctx); err != nil {
		return err
	}
	if ds.pages != nil {
		if err := ds.pages.Start(ctx); err != nil {
			return fmt.Errorf("starting page conversion service: %w", err)
		}
	}
	if ds.cover != nil {
		if err := ds.cover.Start(ctx); err != nil {
			return err
		}
	}
	return nil
}

const defaultSessionReapInterval = time.Hour

func runSessionReaper(ctx context.Context, done chan struct{}, repo storage.SessionRepository, interval time.Duration, logger *slog.Logger) {
	defer close(done)
	reap := func() {
		reapCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		removed, err := repo.DeleteExpiredSessions(reapCtx, time.Now().UTC())
		if err != nil {
			if ctx.Err() == nil && logger != nil {
				logger.Warn("failed to reap expired sessions", logging.Err(err))
			}
			return
		}
		if removed > 0 && logger != nil {
			logger.Info("reaped expired sessions", slog.Int64("removed", removed))
		}
	}
	reap()
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reap()
		}
	}
}

const defaultDaemonPDFWarmTimeout = 120 * time.Second

func (ds *daemonServices) warmAndStartPDF(ctx context.Context) error {
	if ds == nil || ds.pdfService == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	warmTimeout := ds.pdfWarmTimeout
	if warmTimeout <= 0 {
		warmTimeout = defaultDaemonPDFWarmTimeout
	}
	warmCtx, warmCancel := context.WithTimeout(ctx, warmTimeout)
	defer warmCancel()
	warmFn := ds.warmPDF
	if warmFn == nil {
		warmFn = func(c context.Context, rt *pdf.Runtime) error {
			return rt.Warm(c)
		}
	}
	if err := warmFn(warmCtx, ds.pdfService.Runtime()); err != nil {
		return fmt.Errorf("warming pdf runtime: %w", err)
	}
	if err := ds.pdfService.Start(ctx); err != nil {
		return fmt.Errorf("starting pdf service: %w", err)
	}
	return nil
}

const defaultDaemonShutdownGrace = 10 * time.Second

func stopWithGrace(component string, grace time.Duration, stop func()) {
	if stop == nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		stop()
	}()
	if grace <= 0 {
		<-done
		return
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		slog.Warn("daemon component did not stop within shutdown grace period; continuing cleanup",
			slog.String("component", component),
			slog.Duration("grace", grace),
		)
	}
}

func (ds *daemonServices) stopBackground() {
	if ds == nil {
		return
	}
	grace := ds.grace()
	if ds.reaperStop != nil {
		ds.reaperStop()
		if ds.reaperDone != nil {
			stopWithGrace("session reaper", grace, func() { <-ds.reaperDone })
		}
	}
	if ds.cover != nil {
		stopWithGrace("cover service", grace, ds.cover.Stop)
	}
	if ds.pages != nil {
		stopWithGrace("page conversion service", grace, ds.pages.Stop)
	}
	if ds.pdfService != nil {
		stopWithGrace("pdf service", grace, func() { _ = ds.pdfService.Stop() })
	}
	if ds.extractCache != nil {
		stopWithGrace("extraction cache", grace, func() { _ = ds.extractCache.Close() })
	}
}

func (ds *daemonServices) setOnRootsChanged(fn func()) {
	if ds == nil {
		return
	}
	if fn == nil {
		ds.rootsChanged.Store(nil)
		return
	}
	ds.rootsChanged.Store(&fn)
}

func (ds *daemonServices) notifyRootsChanged() {
	if ds == nil {
		return
	}
	if fnPtr := ds.rootsChanged.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)()
	}
}

type parsedPoolSetting struct {
	rawKey string
	suffix string
	size   int
}

type parsedPoolConfig struct {
	defaultPoolSize int
	byNorm          map[string][]parsedPoolSetting
}

func parsePoolSettings(cfg *config.Config) (parsedPoolConfig, error) {
	var out parsedPoolConfig
	if cfg == nil {
		return out, nil
	}

	sys := cfg.SystemSettings()
	keys := make([]string, 0, len(sys))
	for key := range sys {
		keys = append(keys, key)
	}
	slices.Sort(keys)

	var defaultKey string
	var defaultSeen bool
	out.byNorm = make(map[string][]parsedPoolSetting)

	for _, key := range keys {
		rawVal := sys[key]
		trimmedKey := strings.TrimSpace(key)
		trimmedVal := strings.TrimSpace(rawVal)
		if trimmedVal == "" {
			continue
		}
		if strings.EqualFold(trimmedKey, "jobs.default_pool_size") {
			n, err := strconv.Atoi(trimmedVal)
			if err != nil || n < 1 {
				return out, fmt.Errorf("%w: system_settings %q = %q (must be a positive integer)", jobs.ErrInvalidPoolSize, key, rawVal)
			}
			if defaultSeen {
				return out, fmt.Errorf("%w: conflicting default pool size settings %q (%d) and %q (%d)",
					jobs.ErrInvalidPoolSize, defaultKey, out.defaultPoolSize, key, n)
			}
			defaultSeen = true
			defaultKey = key
			out.defaultPoolSize = n
			continue
		}

		const poolPrefix = "jobs.pool."
		if len(trimmedKey) >= len(poolPrefix) && strings.EqualFold(trimmedKey[:len(poolPrefix)], poolPrefix) {
			suffix := strings.TrimSpace(trimmedKey[len(poolPrefix):])
			if suffix == "" {
				return out, fmt.Errorf("%w: system_settings %q has empty job kind", jobs.ErrInvalidPoolSize, key)
			}
			n, err := strconv.Atoi(trimmedVal)
			if err != nil || n < 1 {
				return out, fmt.Errorf("%w: system_settings %q = %q (must be a positive integer)", jobs.ErrInvalidPoolSize, key, rawVal)
			}
			entry := parsedPoolSetting{rawKey: key, suffix: suffix, size: n}
			norm := strings.ToLower(suffix)
			out.byNorm[norm] = append(out.byNorm[norm], entry)
		}
	}

	return out, nil
}

func resolvePoolSizesForKinds(parsed parsedPoolConfig, registeredKinds []domain.JobKind) (map[domain.JobKind]int, error) {
	exactRegistered := make(map[domain.JobKind]struct{}, len(registeredKinds))
	normRegistered := make(map[string][]domain.JobKind, len(registeredKinds))
	for _, kind := range registeredKinds {
		exactRegistered[kind] = struct{}{}
		norm := strings.ToLower(string(kind))
		normRegistered[norm] = append(normRegistered[norm], kind)
	}

	norms := make([]string, 0, len(parsed.byNorm))
	for norm := range parsed.byNorm {
		norms = append(norms, norm)
	}
	slices.Sort(norms)

	poolSizes := make(map[domain.JobKind]int)
	for _, norm := range norms {
		entries := parsed.byNorm[norm]
		if len(entries) > 1 {
			// Multiple setting keys normalize to the same name. Only allow if each setting
			// resolves cleanly to a distinct exact registered kind; otherwise reject the alias conflict.
			seenTargets := make(map[domain.JobKind]string, len(entries))
			for _, e := range entries {
				target := domain.JobKind(e.suffix)
				if _, isExact := exactRegistered[target]; !isExact {
					return nil, fmt.Errorf("%w: conflicting pool size settings %q (%d) and %q (%d)",
						jobs.ErrInvalidPoolSize, entries[0].rawKey, entries[0].size, e.rawKey, e.size)
				}
				if prevKey, dup := seenTargets[target]; dup {
					return nil, fmt.Errorf("%w: conflicting pool size settings %q and %q for job kind %q",
						jobs.ErrInvalidPoolSize, prevKey, e.rawKey, target)
				}
				seenTargets[target] = e.rawKey
				poolSizes[target] = e.size
			}
			continue
		}

		e := entries[0]
		exact := domain.JobKind(e.suffix)
		if _, ok := exactRegistered[exact]; ok {
			poolSizes[exact] = e.size
			continue
		}

		matches := normRegistered[norm]
		switch len(matches) {
		case 1:
			poolSizes[matches[0]] = e.size
		case 0:
			poolSizes[exact] = e.size
		default:
			return nil, fmt.Errorf("%w: setting %q is ambiguous across registered job kinds %v",
				jobs.ErrInvalidPoolSize, e.rawKey, matches)
		}
	}

	if len(poolSizes) == 0 {
		return nil, nil
	}
	return poolSizes, nil
}

type daemonWorkers struct {
	runner           *jobs.Runner
	delivery         *events.DeliveryCoordinator
	dispatcher       *events.Dispatcher
	progressHub      *events.ProgressHub
	relocator        *roots.Relocator
	shutdownGrace    time.Duration
	shutdownGraceSet bool
}

func (w *daemonWorkers) setShutdownGrace(grace time.Duration) {
	if w == nil {
		return
	}
	w.shutdownGrace = grace
	w.shutdownGraceSet = true
}

func (w *daemonWorkers) grace() time.Duration {
	if w == nil {
		return defaultDaemonShutdownGrace
	}
	return effectiveShutdownGrace(w.shutdownGrace, w.shutdownGraceSet)
}

type daemonWatchers struct {
	mount            *scanner.Watcher
	shutdownGrace    time.Duration
	shutdownGraceSet bool
}

func (w *daemonWatchers) setShutdownGrace(grace time.Duration) {
	if w == nil {
		return
	}
	w.shutdownGrace = grace
	w.shutdownGraceSet = true
}

func (w *daemonWatchers) grace() time.Duration {
	if w == nil {
		return defaultDaemonShutdownGrace
	}
	return effectiveShutdownGrace(w.shutdownGrace, w.shutdownGraceSet)
}

func (w *daemonWatchers) stopAndWait() {
	if w != nil && w.mount != nil {
		stopWithGrace("mount watcher", w.grace(), w.mount.Stop)
	}
}

func (d daemonDependencies) runDaemonWatchers(
	ctx context.Context,
	pool *pgxpool.Pool,
	cfg *config.Config,
	ds *daemonServices,
) (*daemonWatchers, error) {
	if cfg != nil && !cfg.IsModuleEnabled(scanner.ModuleName) {
		w := &daemonWatchers{}
		w.setShutdownGrace(d.grace())
		return w, nil
	}
	watcher, err := d.watcher(pool, cfg, ds)
	if err != nil {
		return nil, fmt.Errorf("initializing mount watcher: %w", err)
	}
	if watcher == nil {
		w := &daemonWatchers{}
		w.setShutdownGrace(d.grace())
		return w, nil
	}
	if err := watcher.Start(ctx); err != nil {
		return nil, fmt.Errorf("starting mount watcher: %w", err)
	}
	w := &daemonWatchers{mount: watcher}
	w.setShutdownGrace(d.grace())
	return w, nil
}

func (w *daemonWorkers) stopAndWait() {
	if w == nil {
		return
	}
	grace := w.grace()
	if w.dispatcher != nil {
		stopWithGrace("event dispatcher", grace, w.dispatcher.Stop)
	}
	if w.delivery != nil {
		stopWithGrace("event delivery", grace, w.delivery.Stop)
	}
	if w.runner != nil {
		stopWithGrace("job runner", grace, w.runner.Stop)
	}
}

func buildDaemonJobComponents(
	cancel context.CancelCauseFunc,
	pool *pgxpool.Pool,
	defaultPoolSize int,
) (*jobs.Runner, *events.DeliveryCoordinator, *events.Dispatcher, *events.ProgressHub, error) {
	onFatal := func(fatalErr error) {
		if cancel != nil {
			cancel(fatalErr)
		}
	}

	eventRepo := postgres.NewEventRepository(pool)
	jobRepo := postgres.NewJobRepository(pool)
	progressHub, err := events.NewProgressHub(events.ProgressHubOptions{})
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("initializing job progress hub: %w", err)
	}
	var dispatcher *events.Dispatcher
	runner := jobs.NewRunner(jobRepo, jobs.RunnerOptions{
		Logger:          slog.Default(),
		DefaultPoolSize: defaultPoolSize,
		OnFatal:         onFatal,
		ProgressHub:     progressHub,
		OnTransition: func(job domain.Job) {
			if dispatcher != nil && !job.Kind.IsInternal() {
				dispatcher.Notify()
			}
		},
	})
	delivery := events.NewDeliveryCoordinator(eventRepo, jobRepo, runner, events.DeliveryOptions{
		Logger:  slog.Default(),
		OnFatal: onFatal,
	})
	dispatcher = events.NewDispatcher(eventRepo,
		events.WithDispatcherLogger(slog.Default()),
		events.WithOnPublished(func(_ context.Context, _ []domain.DomainEvent) error {
			delivery.Wake()
			return nil
		}),
		events.WithOnFatal(onFatal),
	)
	return runner, delivery, dispatcher, progressHub, nil
}

func applyDaemonPoolSizes(parsed parsedPoolConfig, runner *jobs.Runner) error {
	sizes, err := resolvePoolSizesForKinds(parsed, runner.Kinds())
	if err != nil {
		return err
	}
	return runner.SetPoolSizes(sizes)
}

func (d daemonDependencies) runDaemonJobs(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	pool *pgxpool.Pool,
	cfg *config.Config,
	services *app.Services,
) (*daemonWorkers, error) {
	parsed, err := parsePoolSettings(cfg)
	if err != nil {
		return nil, err
	}
	var scannerWorkers int
	if cfg != nil {
		scannerWorkers = cfg.ScannerWorkers
	}
	if scannerWorkers < 0 {
		return nil, scanner.ErrInvalidWorkerCount
	}
	sc, err := d.scanner(pool, cfg)
	if err != nil {
		return nil, fmt.Errorf("initializing library scanner: %w", err)
	}
	var relocator *roots.Relocator
	reservedPaths, hasReserved := daemonReservedPathsFromContext(ctx)
	if d.newDaemonRelocator != nil {
		relocator, err = d.newDaemonRelocator(pool, cfg)
		if err != nil {
			return nil, fmt.Errorf("initializing root relocator: %w", err)
		}
		if hasReserved && relocator != nil {
			if err := relocator.SetReservedPaths(reservedPaths); err != nil {
				return nil, fmt.Errorf("configuring root relocator reserved paths: %w", err)
			}
		}
	} else {
		relocator, err = defaultDaemonRelocator(pool, cfg, reservedPaths, hasReserved)
		if err != nil {
			return nil, fmt.Errorf("initializing root relocator: %w", err)
		}
	}

	archiveRT := daemonArchiveRuntimeFromContext(ctx)
	reg := d.registry(cfg, services, RegistryDeps{
		Scanner:        sc,
		ScannerWorkers: scannerWorkers,
		ArchiveFormats: archiveRT.formats,
		DecoderLimiter: archiveRT.limiter,
		PDFService:     archiveRT.pdfService,
		Relocator:      relocator,
	})
	runner, delivery, dispatcher, progressHub, err := buildDaemonJobComponents(cancel, pool, parsed.defaultPoolSize)
	if err != nil {
		return nil, err
	}

	if err := runner.RegisterModuleKinds(reg); err != nil {
		return nil, fmt.Errorf("registering module job kinds: %w", err)
	}
	if err := runner.RegisterModuleHandlers(reg); err != nil {
		return nil, fmt.Errorf("registering module job handlers: %w", err)
	}
	if err := delivery.RegisterModuleSubscribers(reg); err != nil {
		return nil, fmt.Errorf("registering module event subscribers: %w", err)
	}
	if err := delivery.RegisterJobs(runner); err != nil {
		return nil, fmt.Errorf("registering internal EVENT_DELIVERY job kind: %w", err)
	}

	if err := applyDaemonPoolSizes(parsed, runner); err != nil {
		return nil, err
	}
	if err := d.configureJobRunner(runner, reg, cfg, services); err != nil {
		return nil, fmt.Errorf("configuring daemon job runner: %w", err)
	}
	if err := applyDaemonPoolSizes(parsed, runner); err != nil {
		return nil, err
	}

	if err := delivery.SyncSubscribers(ctx); err != nil {
		return nil, fmt.Errorf("syncing durable event subscribers: %w", err)
	}
	if _, err := runner.Recover(ctx); err != nil {
		return nil, fmt.Errorf("recovering interrupted jobs: %w", err)
	}
	if err := runner.Start(ctx); err != nil {
		return nil, fmt.Errorf("starting job worker pools: %w", err)
	}
	if err := delivery.Start(ctx); err != nil {
		runner.Stop()
		return nil, fmt.Errorf("starting event delivery coordinator: %w", err)
	}
	if err := dispatcher.Start(ctx); err != nil {
		delivery.Stop()
		runner.Stop()
		return nil, fmt.Errorf("starting domain event dispatcher: %w", err)
	}
	workers := &daemonWorkers{
		runner:      runner,
		delivery:    delivery,
		dispatcher:  dispatcher,
		progressHub: progressHub,
		relocator:   relocator,
	}
	workers.setShutdownGrace(d.grace())
	return workers, nil
}

func newDaemonServices(
	pool *pgxpool.Pool,
	cfg *config.Config,
	setup *bootstrap.Setup,
	userRepo *postgres.UserRepository,
) (*daemonServices, error) {
	return defaultDaemonDependencies().newDaemonServices(pool, cfg, setup, userRepo)
}

func closeDaemonArchiveRuntime(rt daemonArchiveRuntime) {
	if rt.pdfService != nil {
		_ = rt.pdfService.Stop()
	}
	if rt.extractCache != nil {
		_ = rt.extractCache.Close()
	}
}

func (ds *daemonServices) attachArchiveRuntime(rt daemonArchiveRuntime) {
	ds.archiveFormats = rt.formats
	ds.decoderLimiter = rt.limiter
	ds.pdfService = rt.pdfService
	ds.extractCache = rt.extractCache
	ds.archiveOpener = rt.opener
}

func (d daemonDependencies) newDaemonServices(
	pool *pgxpool.Pool,
	cfg *config.Config,
	setup *bootstrap.Setup,
	userRepo *postgres.UserRepository,
) (*daemonServices, error) {
	hashLimiter, err := auth.NewHashLimiter(auth.HashLimiterOptions{})
	if err != nil {
		return nil, err
	}
	patAuth, err := auth.NewPATAuthenticator(userRepo, auth.PATOptions{
		Logger:  slog.Default(),
		Limiter: hashLimiter,
	})
	if err != nil {
		return nil, err
	}
	basicAuth, err := auth.NewBasicAuthenticator(userRepo, auth.BasicOptions{
		Logger:  slog.Default(),
		Limiter: hashLimiter,
		PAT:     patAuth,
	})
	if err != nil {
		return nil, err
	}
	sessionRepo := postgres.NewSessionRepository(pool)
	sessionService, err := auth.NewSessionService(basicAuth, userRepo, sessionRepo, auth.SessionOptions{})
	if err != nil {
		return nil, err
	}
	sessionAuth, err := auth.NewSessionAuthenticator(userRepo, sessionRepo, auth.SessionOptions{})
	if err != nil {
		return nil, err
	}
	komgaSessionSvc, err := newDaemonKomgaSessionService(cfg, userRepo, sessionRepo, patAuth)
	if err != nil {
		return nil, err
	}
	reserved, err := resolveDaemonReservedPaths(cfg)
	if err != nil {
		return nil, err
	}
	archiveRT, err := newDaemonArchiveRuntimeWithCache(cfg, filepath.Join(reserved.cache, "extract"), d.pdfCompilationCache)
	if err != nil {
		return nil, err
	}
	closeArchiveOnErr := true
	defer func() {
		if closeArchiveOnErr {
			closeDaemonArchiveRuntime(archiveRT)
		}
	}()
	eventRepo := postgres.NewEventRepository(pool)
	jobRepo := postgres.NewJobRepository(pool)
	jobService := jobs.NewService(jobRepo, jobs.ServiceOptions{})
	transactor := postgres.NewTransactor(pool)
	libraryService, metadataService, pageService, epubService, readingService, err := newDaemonCatalogueServices(transactor, jobService, archiveRT)
	if err != nil {
		return nil, err
	}
	defaultLibraryMode, err := parseDefaultLibraryMode(cfg)
	if err != nil {
		return nil, err
	}
	eventService := events.NewStreamService(eventRepo, jobRepo, events.StreamOptions{
		Users:    userRepo,
		Sessions: sessionRepo,
	})
	ds := &daemonServices{
		jobs:     jobService,
		events:   eventService,
		metadata: metadataService,
		pages:    pageService,
		reading:  readingService,
		sessions: sessionRepo,
		warmPDF:  d.warmPDFRuntime,
		triggerScan: func(ctx context.Context, libraryID string, opts scanner.TriggerScanOptions) (string, error) {
			return scanner.TriggerScan(ctx, jobService, libraryID, opts)
		},
	}
	ds.attachArchiveRuntime(archiveRT)
	coverService, coverCache, err := d.newDaemonCoverService(transactor, cfg, reserved.covers, archiveRT)
	if err != nil {
		return nil, err
	}
	ds.cover = coverService
	ds.coverCache = coverCache
	ds.reservedPaths = reserved.asSlice()
	ds.setShutdownGrace(d.grace())
	libraryConfigService, err := roots.NewConfigService(transactor, roots.ConfigServiceOptions{
		DefaultMode:    defaultLibraryMode,
		Notifier:       jobService,
		OnRootsChanged: ds.notifyRootsChanged,
		ReservedPaths:  ds.reservedPaths,
	})
	if err != nil {
		return nil, err
	}
	services := app.NewAuthorizingServices(&app.Services{
		Setup:             setup,
		BasicAuth:         basicAuth,
		PATAuth:           patAuth,
		Session:           sessionService,
		SessionAuth:       sessionAuth,
		KomgaSession:      komgaSessionSvc,
		Jobs:              jobService,
		Events:            eventService,
		Library:           libraryService,
		LibraryConfig:     libraryConfigService,
		Metadata:          metadataService,
		Pages:             pageService,
		EPUB:              epubService,
		Reading:           readingService,
		Curation:          coverService,
		SystemDiagnostics: defaultSystemDiagnosticsService(cfg),
	})
	ds.app = services
	closeArchiveOnErr = false
	return ds, nil
}

type daemonReservedPathsContextKey struct{}

func withDaemonReservedPaths(ctx context.Context, reserved [][]byte) context.Context {
	if len(reserved) == 0 {
		return ctx
	}
	return context.WithValue(ctx, daemonReservedPathsContextKey{}, reserved)
}

func parseDefaultLibraryMode(cfg *config.Config) (domain.LibraryMode, error) {
	if cfg == nil || strings.TrimSpace(cfg.LibraryMode) == "" {
		return "", nil
	}
	parsedMode, err := domain.ParseLibraryMode(cfg.LibraryMode)
	if err != nil {
		return "", fmt.Errorf("parsing default library mode: %w", err)
	}
	return parsedMode, nil
}

func daemonReservedPathsFromContext(ctx context.Context) ([][]byte, bool) {
	if ctx == nil {
		return nil, false
	}
	reserved, ok := ctx.Value(daemonReservedPathsContextKey{}).([][]byte)
	return reserved, ok
}

// Fixed daemon-wide decoder admission bounds (M2-T1.8, 2026-12-29 decision).
// CB7 accounting allows 64 MiB metadata + 256 MiB declared folder state; with
// potential old/new dictionary doubling overlap (2*256 MiB + 64 MiB = 576 MiB
// per permit), Capacity=3 bounds the accounted CB7 envelope at 1,728 MiB
// before other process costs. RAR enforces the 256 MiB dictionary cap,
// 128 MiB RAR4 PPMd reset model cap, and 4 MiB RAR5/7 filter block cap.
// Capacity is strictly fixed and never scales with ExtractWorkers; effective
// extraction workers are clamped to min(configured, maxDaemonExtractWorkers)
// so default 2 extraction workers leave 1 permit outside extraction when only
// those workers are active (shared FIFO, no reserved priority lane).
const (
	defaultDaemonDecoderCapacity   = 3
	defaultDaemonDecoderMaxWaiters = 32
	maxDaemonExtractWorkers        = 2
)

func effectiveDaemonExtractWorkers(cfg *config.Config, logger *slog.Logger) int {
	workers := config.DefaultExtractWorkers
	if cfg != nil && cfg.ExtractWorkers > 0 {
		workers = cfg.ExtractWorkers
	}
	if workers > maxDaemonExtractWorkers {
		if logger != nil {
			logger.Warn("clamping configured extract workers to daemon maximum",
				slog.Int("configured_extract_workers", workers),
				slog.Int("effective_extract_workers", maxDaemonExtractWorkers),
			)
		}
		return maxDaemonExtractWorkers
	}
	return workers
}

type daemonArchiveRuntime struct {
	formats      *container.FormatRegistry
	limiter      *container.DecoderLimiter
	pdfService   *pdf.Service
	extractCache *extractcache.Service
	opener       *library.ArchiveOpener
}

type daemonArchiveRuntimeContextKey struct{}

func withDaemonArchiveRuntime(ctx context.Context, formats *container.FormatRegistry, limiter *container.DecoderLimiter, pdfService *pdf.Service) context.Context {
	if formats == nil && limiter == nil && pdfService == nil {
		return ctx
	}
	return context.WithValue(ctx, daemonArchiveRuntimeContextKey{}, daemonArchiveRuntime{
		formats:    formats,
		limiter:    limiter,
		pdfService: pdfService,
	})
}

func daemonArchiveRuntimeFromContext(ctx context.Context) daemonArchiveRuntime {
	if ctx == nil {
		return daemonArchiveRuntime{}
	}
	rt, _ := ctx.Value(daemonArchiveRuntimeContextKey{}).(daemonArchiveRuntime)
	return rt
}

func newDaemonArchiveFormats() (*container.FormatRegistry, error) {
	reg := container.NewFormatRegistry()
	for _, f := range []container.Format{cbz.Format(), rar.Format(), sevenzip.Format(), epub.Format()} {
		if err := reg.Register(f); err != nil {
			return nil, fmt.Errorf("registering %s container format: %w", f.Name, err)
		}
	}
	return reg, nil
}

func newDaemonArchiveRuntime(cfg *config.Config, extractDir string) (daemonArchiveRuntime, error) {
	return newDaemonArchiveRuntimeWithCache(cfg, extractDir, nil)
}

func newDaemonArchiveRuntimeWithCache(cfg *config.Config, extractDir string, pdfCache wazero.CompilationCache) (daemonArchiveRuntime, error) {
	formats, err := newDaemonArchiveFormats()
	if err != nil {
		return daemonArchiveRuntime{}, err
	}
	pdfWorkers := config.DefaultPDFWorkers
	pdfWaitTimeout := config.DefaultPDFWaitTimeout
	if cfg != nil {
		if cfg.PDFWorkers > 0 {
			pdfWorkers = cfg.PDFWorkers
		}
		if cfg.PDFWaitTimeout > 0 {
			pdfWaitTimeout = cfg.PDFWaitTimeout
		}
	}
	pdfSvc, err := pdf.NewService(pdf.ServiceOptions{
		Runtime: pdf.RuntimeOptions{
			CompilationCache: pdfCache,
		},
		Pool: pdf.PoolOptions{
			Workers:     pdfWorkers,
			WaitTimeout: pdfWaitTimeout,
		},
	})
	if err != nil {
		return daemonArchiveRuntime{}, fmt.Errorf("initializing pdf service: %w", err)
	}
	if err := formats.Register(pdf.Format(pdfSvc)); err != nil {
		_ = pdfSvc.Stop()
		return daemonArchiveRuntime{}, fmt.Errorf("registering pdf container format: %w", err)
	}
	waitTimeout := config.DefaultExtractWaitTimeout
	if cfg != nil && cfg.ExtractWaitTimeout > 0 {
		waitTimeout = cfg.ExtractWaitTimeout
	}
	limiter, err := container.NewDecoderLimiter(container.DecoderLimiterConfig{
		Capacity:    defaultDaemonDecoderCapacity,
		MaxWaiters:  defaultDaemonDecoderMaxWaiters,
		WaitTimeout: waitTimeout,
	})
	if err != nil {
		_ = pdfSvc.Stop()
		return daemonArchiveRuntime{}, fmt.Errorf("initializing decoder limiter: %w", err)
	}

	var maxBytes int64
	switch {
	case cfg == nil || (cfg.CacheDir == "" && cfg.ExtractCacheMaxMB == 0 && cfg.ExtractWorkers == 0 && cfg.ExtractWaitTimeout == 0):
		maxBytes, err = extractcache.MBToBytes(config.DefaultExtractCacheMaxMB)
	default:
		maxBytes, err = extractcache.MBToBytes(cfg.ExtractCacheMaxMB)
	}
	if err != nil {
		_ = pdfSvc.Stop()
		return daemonArchiveRuntime{}, fmt.Errorf("computing extraction cache budget: %w", err)
	}
	extractWorkers := effectiveDaemonExtractWorkers(cfg, slog.Default())
	queueSize, err := extractcache.DefaultQueueCapacity(extractWorkers)
	if err != nil {
		_ = pdfSvc.Stop()
		return daemonArchiveRuntime{}, fmt.Errorf("computing extraction queue capacity: %w", err)
	}
	extractCache, err := extractcache.NewService(extractcache.Options{
		RootDir:     extractDir,
		MaxBytes:    maxBytes,
		Workers:     extractWorkers,
		QueueSize:   queueSize,
		WaitTimeout: waitTimeout,
	})
	if err != nil {
		_ = pdfSvc.Stop()
		return daemonArchiveRuntime{}, fmt.Errorf("initializing extraction cache: %w", err)
	}
	opener, err := library.NewArchiveOpener(library.ArchiveOpenerOptions{
		Formats:      formats,
		Limiter:      limiter,
		ExtractCache: extractCache,
		PDF:          pdfSvc,
	})
	if err != nil {
		_ = pdfSvc.Stop()
		_ = extractCache.Close()
		return daemonArchiveRuntime{}, fmt.Errorf("initializing archive opener: %w", err)
	}
	return daemonArchiveRuntime{
		formats:      formats,
		limiter:      limiter,
		pdfService:   pdfSvc,
		extractCache: extractCache,
		opener:       opener,
	}, nil
}

type daemonReservedPaths struct {
	data   string
	covers string
	cache  string
}

func (p daemonReservedPaths) asSlice() [][]byte {
	return [][]byte{[]byte(p.data), []byte(p.covers), []byte(p.cache)}
}

func effectiveCoversDir(cfg *config.Config) (string, error) {
	coversDir := filepath.Join(config.DefaultDataDir, "covers")
	if cfg != nil && strings.TrimSpace(cfg.CoversDir) != "" {
		coversDir = cfg.CoversDir
	}
	cleaned := filepath.Clean(strings.TrimSpace(coversDir))
	canon, err := paths.CanonicalPath(cleaned)
	if err != nil {
		return "", fmt.Errorf("canonicalizing covers directory %q: %w", cleaned, err)
	}
	return canon, nil
}

func resolveDaemonReservedPaths(cfg *config.Config) (daemonReservedPaths, error) {
	dataDir := config.DefaultDataDir
	if cfg != nil && strings.TrimSpace(cfg.DataDir) != "" {
		dataDir = cfg.DataDir
	}
	coversDir, err := effectiveCoversDir(cfg)
	if err != nil {
		return daemonReservedPaths{}, err
	}
	cacheDir := filepath.Join(dataDir, "cache")
	if cfg != nil && strings.TrimSpace(cfg.CacheDir) != "" {
		cacheDir = cfg.CacheDir
	}

	canonData, err := paths.CanonicalPath(dataDir)
	if err != nil {
		return daemonReservedPaths{}, fmt.Errorf("canonicalizing data directory %q: %w", dataDir, err)
	}
	canonCache, err := paths.CanonicalPath(cacheDir)
	if err != nil {
		return daemonReservedPaths{}, fmt.Errorf("canonicalizing cache directory %q: %w", cacheDir, err)
	}
	return daemonReservedPaths{
		data:   canonData,
		covers: coversDir,
		cache:  canonCache,
	}, nil
}

func newDaemonKomgaSessionService(
	cfg *config.Config,
	userRepo *postgres.UserRepository,
	sessionRepo *postgres.SessionRepository,
	patAuth *auth.PATAuthenticator,
) (*auth.KomgaSessionService, error) {
	var subPath, subPathDecoded string
	if cfg != nil && strings.TrimSpace(cfg.BaseURL) != "" {
		if ub, ubErr := api.NewURLBuilder(cfg.BaseURL); ubErr == nil {
			subPath = ub.SubPath()
			subPathDecoded = ub.SubPathDecoded()
		}
	}
	return auth.NewKomgaSessionService(userRepo, sessionRepo, auth.KomgaSessionOptions{
		SubPath:        subPath,
		SubPathDecoded: subPathDecoded,
		PAT:            patAuth,
	})
}

func newDaemonCatalogueServices(
	transactor *postgres.Transactor,
	jobService *jobs.Service,
	archiveRT daemonArchiveRuntime,
) (*library.Service, *library.MetadataService, *library.PageService, *library.EPUBService, *library.ReadingService, error) {
	libraryService, err := library.NewService(transactor, library.ServiceOptions{
		ScanTrigger: jobService,
	})
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	metadataService, err := library.NewMetadataService(transactor, transactor, library.MetadataServiceOptions{})
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	pageService, err := newDaemonPageService(transactor, archiveRT)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	epubService, err := library.NewEPUBService(transactor, library.EPUBServiceOptions{})
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	readingService, err := library.NewReadingService(transactor, transactor, library.ReadingServiceOptions{
		EPUBSpine: epubService,
	})
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	return libraryService, metadataService, pageService, epubService, readingService, nil
}

func newDaemonPageService(tx storage.ReadTransactor, archiveRT daemonArchiveRuntime) (*library.PageService, error) {
	pageFormats := archiveRT.formats
	if pageFormats == nil {
		var err error
		pageFormats, err = newDaemonArchiveFormats()
		if err != nil {
			return nil, err
		}
	}
	return library.NewPageService(tx, library.PageServiceOptions{
		Formats:       pageFormats,
		ArchiveOpener: archiveRT.opener,
	})
}

func (d daemonDependencies) newDaemonCoverService(
	tx storage.ReadTransactor,
	cfg *config.Config,
	coversDir string,
	archiveRT daemonArchiveRuntime,
) (*curation.CoverService, *tobitenimage.CoverCache, error) {
	waitTimeout := config.DefaultThumbnailWaitTimeout
	if cfg != nil && cfg.ThumbnailWaitTimeout > 0 {
		waitTimeout = cfg.ThumbnailWaitTimeout
	}

	coverCache, err := tobitenimage.NewCoverCache(coversDir)
	if err != nil {
		return nil, nil, fmt.Errorf("initializing cover cache: %w", err)
	}

	imgReg := tobitenimage.NewRegistry()
	for _, p := range d.registry(cfg, nil, RegistryDeps{}).ImagePipelines() {
		if err := imgReg.Register(p); err != nil {
			return nil, nil, fmt.Errorf("registering image pipeline %q: %w", p.Name(), err)
		}
	}

	formats := archiveRT.formats
	if formats == nil {
		formats, err = newDaemonArchiveFormats()
		if err != nil {
			return nil, nil, err
		}
	}

	coverSvc, err := curation.NewCoverService(curation.CoverServiceOptions{
		ReadTx:        tx,
		Cache:         coverCache,
		Pipelines:     imgReg,
		Formats:       formats,
		ArchiveOpener: archiveRT.opener,
		WaitTimeout:   waitTimeout,
	})
	if err != nil {
		return nil, nil, err
	}
	return coverSvc, coverCache, nil
}

// runDaemon owns storage until HTTP serving has stopped. The dedicated lock
// connection is monitored independently; loss cancels application operations.
func (d daemonDependencies) runDaemon(ctx context.Context, cfg *config.Config, serve daemonServeFunc) (err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	grace := d.grace()
	store, err := d.openDaemonStorage(ctx, cfg)
	if store != nil {
		defer func() { store.finishCleanup(slog.Default()) }()
	}
	if err != nil {
		return err
	}
	stopped := make(chan struct{})
	defer func() { cancel(nil); <-stopped }()
	go func() {
		defer close(stopped)
		monitorOwnership(ctx, store.owner, cancel)
	}()
	if err := setupLogging(cfg); err != nil {
		return err
	}
	userRepo := postgres.NewUserRepository(store.pool)
	if err := bootstrap.ProvisionAdmin(ctx, userRepo, cfg.AdminUser, cfg.AdminPass); err != nil {
		return err
	}
	cfg.AdminPass = ""
	ub, err := api.NewURLBuilder(cfg.BaseURL)
	if err != nil {
		return err
	}
	setup, err := bootstrap.NewSetup(ctx, userRepo, slog.Default(), ub.URL("/api/v1/auth/setup"))
	if err != nil {
		return err
	}
	defer setup.Close()
	ds, err := d.buildServices(store.pool, cfg, setup, userRepo)
	if err != nil {
		return err
	}
	attachSystemDiagnostics(ds, cfg, store.local)
	ds.setShutdownGrace(grace)
	if err := ds.startBackground(ctx); err != nil {
		return err
	}
	defer ds.stopBackground()
	jobsCtx := withDaemonReservedPaths(ctx, ds.reservedPaths)
	jobsCtx = withDaemonArchiveRuntime(jobsCtx, ds.archiveFormats, ds.decoderLimiter, ds.pdfService)
	workers, err := d.startJobs(jobsCtx, cancel, store.pool, cfg, ds.app)
	if err != nil {
		return err
	}
	workers.setShutdownGrace(grace)
	ds.events.SetProgressHub(workers.progressHub)
	ds.events.SetWakeSource(workers.dispatcher)
	ds.jobs.SetNotifier(workers.runner)
	ds.jobs.SetOnTransition(func(job domain.Job) {
		if workers != nil && workers.dispatcher != nil && !job.Kind.IsInternal() {
			workers.dispatcher.Notify()
		}
	})
	if ds.reading != nil {
		ds.reading.SetOnEventsAppended(func() {
			if workers != nil && workers.dispatcher != nil {
				workers.dispatcher.Notify()
			}
		})
	}
	if ds.metadata != nil {
		ds.metadata.SetOnEventsAppended(func() {
			if workers != nil && workers.dispatcher != nil {
				workers.dispatcher.Notify()
			}
		})
	}
	defer func() {
		cancel(nil)
		workers.stopAndWait()
	}()
	watchers, err := d.startWatchers(ctx, store.pool, cfg, ds)
	if err != nil {
		return err
	}
	watchers.setShutdownGrace(grace)
	if watchers != nil && watchers.mount != nil {
		ds.setOnRootsChanged(watchers.mount.NotifySync)
		if workers != nil && workers.relocator != nil {
			workers.relocator.SetOnRootsChanged(watchers.mount.NotifySync)
		}
	}
	defer func() {
		d.stopWatchers(watchers)
	}()
	slog.Info("starting server daemon", slog.String("version", Version))
	err = serve(ctx, cfg, slog.Default(), ds.app)
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return errors.Join(err, cause)
	}
	return err
}

const checkDaemonOwnershipSQL = `SELECT EXISTS (
	SELECT 1
	FROM pg_locks
	WHERE pid = pg_backend_pid()
	  AND locktype = 'advisory'
	  AND granted
	  AND classid = $1::oid
	  AND objid = $2::oid
	  AND objsubid = 1
)`

func monitorOwnership(ctx context.Context, owner *pgx.Conn, cancel context.CancelCauseFunc) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	classID := int64(uint32(daemonLockID >> 32))
	objID := int64(uint32(daemonLockID & 0xffffffff))
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checkCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			var stillOwned bool
			err := owner.QueryRow(checkCtx, checkDaemonOwnershipSQL, classID, objID).Scan(&stillOwned)
			stop()
			if err != nil {
				if ctx.Err() == nil {
					cancel(fmt.Errorf("database ownership connection lost: %w", err))
				}
				return
			}
			if !stillOwned {
				if ctx.Err() == nil {
					cancel(errors.New("database ownership advisory lock lost"))
				}
				return
			}
		}
	}
}
