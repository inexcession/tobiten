package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/bootstrap"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/container/pdf"
	"github.com/inexcession/tobiten/internal/jobs"
	"github.com/inexcession/tobiten/internal/library/roots"
	"github.com/inexcession/tobiten/internal/library/scanner"
	"github.com/inexcession/tobiten/internal/module"
	"github.com/inexcession/tobiten/internal/storage/embedded"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/tetratelabs/wazero"
)

type daemonServeFunc = func(context.Context, *config.Config, *slog.Logger, *app.Services) error
type daemonStartFunc = func(context.Context, *config.Config, daemonServeFunc) error

// daemonDependencies holds per-run startup and shutdown hooks and grace settings.
// Nil function fields fall back to default methods on the current dependency value,
// so overriding one hook affects downstream default wiring without stale copies.
type daemonDependencies struct {
	startServer              daemonServeFunc
	startDaemon              daemonStartFunc
	newLocalPostgres         func(embedded.Options) (localPostgres, error)
	buildDaemonRegistry      func(*config.Config, *app.Services, RegistryDeps) module.Registry
	configureDaemonJobRunner func(*jobs.Runner, module.Registry, *config.Config, *app.Services) error
	newDaemonScanner         func(*pgxpool.Pool, *config.Config) (*scanner.Scanner, error)
	newDaemonRelocator       func(*pgxpool.Pool, *config.Config) (*roots.Relocator, error)
	newDaemonWatcher         func(*pgxpool.Pool, *config.Config, *daemonServices) (*scanner.Watcher, error)
	startDaemonJobs          func(context.Context, context.CancelCauseFunc, *pgxpool.Pool, *config.Config, *app.Services) (*daemonWorkers, error)
	startDaemonWatchers      func(context.Context, *pgxpool.Pool, *config.Config, *daemonServices) (*daemonWatchers, error)
	stopDaemonWatchers       func(*daemonWatchers)
	buildDaemonServices      func(*pgxpool.Pool, *config.Config, *bootstrap.Setup, *postgres.UserRepository) (*daemonServices, error)
	pdfCompilationCache      wazero.CompilationCache
	warmPDFRuntime           func(context.Context, *pdf.Runtime) error
	shutdownGrace            time.Duration
	shutdownGraceSet         bool
}

func defaultDaemonDependencies() daemonDependencies {
	return daemonDependencies{
		shutdownGrace:    defaultDaemonShutdownGrace,
		shutdownGraceSet: true,
	}
}

func effectiveShutdownGrace(grace time.Duration, set bool) time.Duration {
	if set {
		return grace
	}
	return defaultDaemonShutdownGrace
}

func (d daemonDependencies) grace() time.Duration {
	return effectiveShutdownGrace(d.shutdownGrace, d.shutdownGraceSet)
}

func (d daemonDependencies) defaultStartServer(ctx context.Context, cfg *config.Config, logger *slog.Logger, services *app.Services) error {
	reg := d.registry(cfg, services, RegistryDeps{})
	srv, err := api.NewServerContext(ctx, api.ServerOptions{
		Config:   cfg,
		Logger:   logger,
		Registry: reg,
	})
	if err != nil {
		return err
	}
	return srv.Run(ctx)
}

func (d daemonDependencies) serverFunc() daemonServeFunc {
	if d.startServer != nil {
		return d.startServer
	}
	return d.defaultStartServer
}

func (d daemonDependencies) runConfiguredDaemon(ctx context.Context, cfg *config.Config) error {
	serve := d.serverFunc()
	if d.startDaemon != nil {
		return d.startDaemon(ctx, cfg, serve)
	}
	return d.runDaemon(ctx, cfg, serve)
}

func (d daemonDependencies) localPostgres(opts embedded.Options) (localPostgres, error) {
	if d.newLocalPostgres != nil {
		return d.newLocalPostgres(opts)
	}
	return embedded.New(opts)
}

func (d daemonDependencies) registry(cfg *config.Config, services *app.Services, deps RegistryDeps) module.Registry {
	if d.buildDaemonRegistry != nil {
		return d.buildDaemonRegistry(cfg, services, deps)
	}
	return BuildRegistryWithDeps(cfg, services, deps)
}

func (d daemonDependencies) configureJobRunner(runner *jobs.Runner, reg module.Registry, cfg *config.Config, services *app.Services) error {
	if d.configureDaemonJobRunner != nil {
		return d.configureDaemonJobRunner(runner, reg, cfg, services)
	}
	return nil
}

func (d daemonDependencies) scanner(pool *pgxpool.Pool, cfg *config.Config) (*scanner.Scanner, error) {
	if d.newDaemonScanner != nil {
		return d.newDaemonScanner(pool, cfg)
	}
	return scanner.NewScanner(postgres.NewTransactor(pool), scanner.Options{})
}

func (d daemonDependencies) watcher(pool *pgxpool.Pool, cfg *config.Config, ds *daemonServices) (*scanner.Watcher, error) {
	if d.newDaemonWatcher != nil {
		return d.newDaemonWatcher(pool, cfg, ds)
	}
	return defaultDaemonWatcher(pool, cfg, ds)
}

func (d daemonDependencies) buildServices(pool *pgxpool.Pool, cfg *config.Config, setup *bootstrap.Setup, userRepo *postgres.UserRepository) (*daemonServices, error) {
	if d.buildDaemonServices != nil {
		return d.buildDaemonServices(pool, cfg, setup, userRepo)
	}
	return d.newDaemonServices(pool, cfg, setup, userRepo)
}

func (d daemonDependencies) startJobs(ctx context.Context, cancel context.CancelCauseFunc, pool *pgxpool.Pool, cfg *config.Config, services *app.Services) (*daemonWorkers, error) {
	if d.startDaemonJobs != nil {
		return d.startDaemonJobs(ctx, cancel, pool, cfg, services)
	}
	return d.runDaemonJobs(ctx, cancel, pool, cfg, services)
}

func (d daemonDependencies) startWatchers(ctx context.Context, pool *pgxpool.Pool, cfg *config.Config, ds *daemonServices) (*daemonWatchers, error) {
	if d.startDaemonWatchers != nil {
		return d.startDaemonWatchers(ctx, pool, cfg, ds)
	}
	return d.runDaemonWatchers(ctx, pool, cfg, ds)
}

func (d daemonDependencies) stopWatchers(w *daemonWatchers) {
	if d.stopDaemonWatchers != nil {
		d.stopDaemonWatchers(w)
		return
	}
	w.stopAndWait()
}
