package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/module"
)

func TestDaemonDependencyIsolation(t *testing.T) {
	t.Run("overlapping configured runs isolate hooks configs and shutdown grace", func(t *testing.T) {
		errStartupA := errors.New("run A startup failed")

		cfgA := &config.Config{Host: "127.0.0.1", Port: 18081, BaseURL: "http://run-a.invalid"}
		cfgB := &config.Config{Host: "127.0.0.1", Port: 18082, BaseURL: "http://run-b.invalid"}

		type ctxKey string
		ctxA := context.WithValue(t.Context(), ctxKey("run"), "A")
		ctxB := context.WithValue(t.Context(), ctxKey("run"), "B")

		aEntered := make(chan struct{})
		bEntered := make(chan struct{})
		aDone := make(chan struct{})
		bDone := make(chan error, 1)
		var aErr error
		bCleanupEntered := make(chan struct{})
		bCleanupExited := make(chan struct{})

		aRelease := make(chan struct{})
		bRelease := make(chan struct{})
		aReaperExited := make(chan struct{})
		bReaperExited := make(chan struct{})
		var aStartedReaper, bStartedReaper atomic.Bool
		var aReleaseOnce, bReleaseOnce sync.Once
		releaseA := func() { aReleaseOnce.Do(func() { close(aRelease) }) }
		releaseB := func() { bReleaseOnce.Do(func() { close(bRelease) }) }
		t.Cleanup(func() {
			releaseA()
			releaseB()
			if aStartedReaper.Load() {
				<-aReaperExited
			}
			if bStartedReaper.Load() {
				<-bReaperExited
			}
		})

		const graceA = 25 * time.Millisecond
		const graceB = 5 * time.Second

		var aServeCalls, bServeCalls atomic.Int32
		var aGotBaseURL, bGotBaseURL atomic.Value
		var aGotCtxRun, bGotCtxRun atomic.Value
		var aStopElapsed atomic.Int64
		var bExitedBeforeRelease atomic.Bool

		depsA := defaultDaemonDependencies()
		depsA.shutdownGrace = graceA
		depsA.startServer = func(ctx context.Context, cfg *config.Config, _ *slog.Logger, _ *app.Services) error {
			aServeCalls.Add(1)
			aGotBaseURL.Store(cfg.BaseURL)
			aGotCtxRun.Store(ctx.Value(ctxKey("run")))
			return errStartupA
		}
		depsA.startDaemon = func(ctx context.Context, cfg *config.Config, serve daemonServeFunc) error {
			close(aEntered)
			<-bEntered

			reaperDone := make(chan struct{})
			aStartedReaper.Store(true)
			go func() {
				defer close(reaperDone)
				defer close(aReaperExited)
				<-aRelease
			}()
			ds := &daemonServices{
				reaperStop: func() {},
				reaperDone: reaperDone,
			}
			ds.setShutdownGrace(graceA)

			stopStart := time.Now()
			ds.stopBackground()
			aStopElapsed.Store(int64(time.Since(stopStart)))

			select {
			case <-aReaperExited:
				return errors.New("run A reaper exited before release; grace was not applied")
			default:
			}
			return serve(ctx, cfg, slog.Default(), nil)
		}

		depsB := defaultDaemonDependencies()
		depsB.shutdownGrace = graceB
		depsB.startServer = func(ctx context.Context, cfg *config.Config, _ *slog.Logger, _ *app.Services) error {
			bServeCalls.Add(1)
			bGotBaseURL.Store(cfg.BaseURL)
			bGotCtxRun.Store(ctx.Value(ctxKey("run")))
			return nil
		}
		depsB.startDaemon = func(ctx context.Context, cfg *config.Config, serve daemonServeFunc) error {
			close(bEntered)
			<-aEntered

			// Wait until run A has already failed and returned; run B must keep running with its own hooks.
			<-aDone
			if !errors.Is(aErr, errStartupA) {
				return errors.New("run B did not observe run A's expected startup failure")
			}

			if err := serve(ctx, cfg, slog.Default(), nil); err != nil {
				return err
			}

			reaperDone := make(chan struct{})
			bStartedReaper.Store(true)
			go func() {
				defer close(reaperDone)
				defer close(bReaperExited)
				<-bRelease
			}()
			ds := &daemonServices{
				reaperStop: func() {},
				reaperDone: reaperDone,
			}
			ds.setShutdownGrace(graceB)

			close(bCleanupEntered)
			ds.stopBackground()
			select {
			case <-bRelease:
			default:
				bExitedBeforeRelease.Store(true)
			}
			close(bCleanupExited)
			return nil
		}

		go func(d daemonDependencies) {
			aErr = d.runConfiguredDaemon(ctxA, cfgA)
			close(aDone)
		}(depsA)
		go func(d daemonDependencies) {
			bDone <- d.runConfiguredDaemon(ctxB, cfgB)
		}(depsB)

		// Mutate caller-owned structs after dispatch to prove value isolation.
		depsA.shutdownGrace = 99 * time.Second
		depsA.startServer = func(context.Context, *config.Config, *slog.Logger, *app.Services) error {
			return errors.New("mutated depsA.startServer must not be called")
		}
		depsB.shutdownGrace = time.Millisecond
		depsB.startServer = func(context.Context, *config.Config, *slog.Logger, *app.Services) error {
			return errors.New("mutated depsB.startServer must not be called")
		}

		select {
		case <-bCleanupEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for run B cleanup barrier")
		}

		// Run B must NOT inherit run A's 25ms grace period while bRelease stays closed.
		select {
		case <-bCleanupExited:
			t.Fatal("run B cleanup returned before release; run A grace leaked into run B")
		case <-time.After(100 * time.Millisecond):
		}

		releaseB()
		releaseA()

		if err := <-bDone; err != nil {
			t.Fatalf("run B err = %v, want nil", err)
		}
		<-aDone
		if !errors.Is(aErr, errStartupA) {
			t.Fatalf("run A err = %v, want %v", aErr, errStartupA)
		}

		if aServeCalls.Load() != 1 || bServeCalls.Load() != 1 {
			t.Fatalf("serve call counts = (A:%d, B:%d), want (1, 1)", aServeCalls.Load(), bServeCalls.Load())
		}
		if got := aGotBaseURL.Load(); got != cfgA.BaseURL {
			t.Fatalf("run A BaseURL = %v, want %s", got, cfgA.BaseURL)
		}
		if got := bGotBaseURL.Load(); got != cfgB.BaseURL {
			t.Fatalf("run B BaseURL = %v, want %s", got, cfgB.BaseURL)
		}
		if got := aGotCtxRun.Load(); got != "A" {
			t.Fatalf("run A context value = %v, want A", got)
		}
		if got := bGotCtxRun.Load(); got != "B" {
			t.Fatalf("run B context value = %v, want B", got)
		}
		if time.Duration(aStopElapsed.Load()) >= 2*time.Second {
			t.Fatalf("run A stopBackground elapsed = %s, expected bounded wait", time.Duration(aStopElapsed.Load()))
		}
		if bExitedBeforeRelease.Load() {
			t.Fatal("run B stopBackground returned before barrier release")
		}
	})

	t.Run("fresh defaults preserve zero and negative wait semantics", func(t *testing.T) {
		base := defaultDaemonDependencies()
		if got := base.grace(); got != defaultDaemonShutdownGrace {
			t.Fatalf("default grace = %s, want %s", got, defaultDaemonShutdownGrace)
		}

		for _, tc := range []struct {
			name  string
			grace time.Duration
		}{
			{name: "zero waits for completion", grace: 0},
			{name: "negative waits for completion", grace: -time.Second},
		} {
			t.Run(tc.name, func(t *testing.T) {
				deps := defaultDaemonDependencies()
				deps.shutdownGrace = tc.grace
				if got := deps.grace(); got != tc.grace {
					t.Fatalf("deps.grace() = %s, want %s", got, tc.grace)
				}

				reaperDone := make(chan struct{})
				stopped := make(chan struct{})
				ds := &daemonServices{
					reaperStop: func() {},
					reaperDone: reaperDone,
				}
				ds.setShutdownGrace(deps.grace())

				go func() {
					ds.stopBackground()
					close(stopped)
				}()

				select {
				case <-stopped:
					t.Fatalf("stopBackground returned before reaper exited for grace=%s", tc.grace)
				case <-time.After(30 * time.Millisecond):
				}

				close(reaperDone)
				select {
				case <-stopped:
				case <-time.After(2 * time.Second):
					t.Fatalf("stopBackground did not return after reaper exited for grace=%s", tc.grace)
				}
			})
		}

		// Zero-value struct without defaultDaemonDependencies falls back to defaultDaemonShutdownGrace.
		var zero daemonDependencies
		if got := zero.grace(); got != defaultDaemonShutdownGrace {
			t.Fatalf("zero-value grace = %s, want %s", got, defaultDaemonShutdownGrace)
		}
	})

	t.Run("default startServer observes overridden registry on same value", func(t *testing.T) {
		deps := defaultDaemonDependencies()
		var called atomic.Bool
		deps.buildDaemonRegistry = func(cfg *config.Config, services *app.Services, depsArg RegistryDeps) module.Registry {
			called.Store(true)
			return BuildRegistryWithDeps(cfg, services, depsArg)
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		cfg := &config.Config{Host: "127.0.0.1", Port: 0}
		err := deps.defaultStartServer(ctx, cfg, slog.Default(), nil)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("defaultStartServer(canceled) err = %v, want context.Canceled", err)
		}
		if !called.Load() {
			t.Fatal("defaultStartServer did not invoke overridden buildDaemonRegistry")
		}
	})
}
