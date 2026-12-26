package main

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/events"
	"github.com/inexcession/tobiten/internal/jobs"
	"github.com/inexcession/tobiten/internal/module"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/inexcession/tobiten/internal/storage/postgres"
	"github.com/inexcession/tobiten/internal/testdb"
	"github.com/jackc/pgx/v5"
)

func waitEventSubscriberPosition(ctx context.Context, t *testing.T, repo storage.EventRepository, id string, want int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			t.Fatalf("context cancelled waiting for subscriber %q position %d: %v", id, want, ctx.Err())
		}
		sub, err := repo.GetEventSubscriber(ctx, id)
		if err == nil && sub.Position == want {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	sub, err := repo.GetEventSubscriber(ctx, id)
	t.Fatalf("subscriber %q = (%+v, %v), want position %d", id, sub, err, want)
}

func TestRunDaemonEventDeliveryPipelineAndLifecycleSuppression(t *testing.T) {
	db := testdb.NewMigrated(t)

	originalLogger := slog.Default()
	t.Cleanup(func() {
		slog.SetDefault(originalLogger)
	})
	deps := defaultDaemonDependencies()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	eventRepo := postgres.NewEventRepository(db.Pool)
	outbox := events.NewOutbox()
	appendBatch := func(ids ...string) {
		if err := eventRepo.WithTx(ctx, func(txRepo storage.EventRepository) error {
			for _, id := range ids {
				if _, err := outbox.AppendPayload(ctx, txRepo, domain.EventAssetAdded, 1, domain.AggregateTypeAsset, id, nil); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("append outbox events %v: %v", ids, err)
		}
	}

	// Seed two committed unpublished events before daemon startup.
	appendBatch("pre-1", "pre-2")

	var mu sync.Mutex
	var seenSeqs []int64
	var seenIDs []string

	deps.buildDaemonRegistry = func(cfg *config.Config, services *app.Services, _ RegistryDeps) module.Registry {
		reg := BuildRegistryWithServices(cfg, services)
		_ = reg.Register(&module.SimpleModule{
			ModuleName: "test-event-delivery",
			Subscribers: []module.EventSubscriber{
				module.EventSubscriberSpec{
					ID:      "sub:daemon-e2e",
					SubKind: "webhook",
					DeliverFunc: func(_ context.Context, ev domain.DomainEvent) (domain.EventDeliveryOutcome, error) {
						mu.Lock()
						seenSeqs = append(seenSeqs, *ev.PublishedSequence)
						seenIDs = append(seenIDs, ev.AggregateID)
						mu.Unlock()
						if ev.AggregateID == "live-skip-4" {
							return domain.DeliverySkipped, nil
						}
						return domain.DeliveryAcknowledged, nil
					},
				},
			},
		})
		return reg
	}

	err := deps.runDaemon(ctx, hostedConfig(t, db.URL), func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		// Wait for startup sequencing + startup drain of pre-1, pre-2.
		waitEventSubscriberPosition(serveCtx, t, eventRepo, "sub:daemon-e2e", 2)

		// Append live events (acknowledged + authorized filter-skip) while daemon is running.
		appendBatch("live-ack-3", "live-skip-4")
		waitEventSubscriberPosition(serveCtx, t, eventRepo, "sub:daemon-e2e", 4)
		return nil
	})
	if err != nil {
		t.Fatalf("runDaemon err = %v", err)
	}

	mu.Lock()
	gotSeqs := slices.Clone(seenSeqs)
	gotIDs := slices.Clone(seenIDs)
	mu.Unlock()

	if !slices.Equal(gotSeqs, []int64{1, 2, 3, 4}) {
		t.Fatalf("seen published sequences = %v, want [1 2 3 4]", gotSeqs)
	}
	if !slices.Equal(gotIDs, []string{"pre-1", "pre-2", "live-ack-3", "live-skip-4"}) {
		t.Fatalf("seen aggregate IDs = %v, want [pre-1 pre-2 live-ack-3 live-skip-4]", gotIDs)
	}

	if jobEventCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind LIKE 'job.%'`); jobEventCount != 0 {
		t.Fatalf("expected 0 job.* events from EVENT_DELIVERY execution, got %d", jobEventCount)
	}
}

func TestRunDaemonRegularJobPositiveControlAndEventDeliverySuppression(t *testing.T) {
	db := testdb.NewMigrated(t)

	originalLogger := slog.Default()
	t.Cleanup(func() {
		slog.SetDefault(originalLogger)
	})
	deps := defaultDaemonDependencies()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	eventRepo := postgres.NewEventRepository(db.Pool)
	jobRepo := postgres.NewJobRepository(db.Pool)

	var mu sync.Mutex
	var delivered []domain.EventKind

	deps.buildDaemonRegistry = func(cfg *config.Config, services *app.Services, _ RegistryDeps) module.Registry {
		reg := BuildRegistryWithServices(cfg, services)
		_ = reg.Register(&module.SimpleModule{
			ModuleName: "test-regular-job-pos-control",
			Jobs: []module.JobKind{
				module.JobKindSpec{Kind: domain.JobKindScan, Policy: domain.JobResumeCheckpoint},
			},
			Subscribers: []module.EventSubscriber{
				module.EventSubscriberSpec{
					ID:      "sub:job-lifecycle",
					SubKind: "webhook",
					DeliverFunc: func(_ context.Context, ev domain.DomainEvent) (domain.EventDeliveryOutcome, error) {
						mu.Lock()
						delivered = append(delivered, ev.Kind)
						mu.Unlock()
						return domain.DeliveryAcknowledged, nil
					},
				},
			},
		})
		return reg
	}

	deps.configureDaemonJobRunner = func(r *jobs.Runner, _ module.Registry, _ *config.Config, _ *app.Services) error {
		return r.RegisterKind(jobs.KindConfig{
			Kind:         domain.JobKindScan,
			ResumePolicy: domain.JobResumeCheckpoint,
			Handler: jobs.HandlerFunc(func(execCtx context.Context, exec *jobs.Execution) error {
				exec.ReportProgress(execCtx, 1, "/library/vol1.cbz")
				exec.ReportProgress(execCtx, 2, "/library/vol2.cbz")
				return nil
			}),
		})
	}

	var scanJobID string
	err := deps.runDaemon(ctx, hostedConfig(t, db.URL), func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		scanJob := &domain.Job{Kind: domain.JobKindScan}
		if _, err := jobRepo.Enqueue(serveCtx, scanJob); err != nil {
			t.Fatalf("Enqueue scanJob: %v", err)
		}
		scanJobID = scanJob.ID

		// Regular job emits job.started (seq=1) + job.finished (seq=2); EVENT_DELIVERY delivers both without emitting any job.* events.
		waitEventSubscriberPosition(serveCtx, t, eventRepo, "sub:job-lifecycle", 2)
		return nil
	})
	if err != nil {
		t.Fatalf("runDaemon err = %v", err)
	}

	mu.Lock()
	gotKinds := slices.Clone(delivered)
	mu.Unlock()
	if !slices.Equal(gotKinds, []domain.EventKind{domain.EventJobStarted, domain.EventJobFinished}) {
		t.Fatalf("delivered kinds = %v, want [job.started job.finished]", gotKinds)
	}

	totalEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events`)
	nonScanEvents := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE aggregate_id <> $1`, scanJobID)
	if totalEvents != 2 || nonScanEvents != 0 {
		t.Fatalf("totalEvents=%d nonScanEvents=%d, want total=2 nonScan=0", totalEvents, nonScanEvents)
	}
}

func TestRunDaemonEventDeliveryInvertedCommitContentionRetryAndRestart(t *testing.T) {
	db := testdb.NewMigrated(t)
	putSetting(t, db, "jobs.pool.EVENT_DELIVERY", "2")

	originalLogger := slog.Default()
	t.Cleanup(func() {
		slog.SetDefault(originalLogger)
	})
	deps := defaultDaemonDependencies()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	eventRepo := postgres.NewEventRepository(db.Pool)
	jobRepo := postgres.NewJobRepository(db.Pool)
	outbox := events.NewOutbox()

	// Invert producer commit order across separate PostgreSQL connections, with a rolled-back middle ID.
	connLow, err := pgx.Connect(ctx, db.URL)
	if err != nil {
		t.Fatalf("connect connLow: %v", err)
	}
	defer func() { _ = connLow.Close(context.Background()) }()

	connMid, err := pgx.Connect(ctx, db.URL)
	if err != nil {
		t.Fatalf("connect connMid: %v", err)
	}
	defer func() { _ = connMid.Close(context.Background()) }()

	connHigh, err := pgx.Connect(ctx, db.URL)
	if err != nil {
		t.Fatalf("connect connHigh: %v", err)
	}
	defer func() { _ = connHigh.Close(context.Background()) }()

	txLow, err := connLow.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin txLow: %v", err)
	}
	defer func() { _ = txLow.Rollback(context.Background()) }()

	evLow, err := outbox.AppendPayload(ctx, postgres.NewEventRepository(txLow),
		domain.EventAssetAdded, 1, domain.AggregateTypeAsset, "inv-low-raw", nil)
	if err != nil {
		t.Fatalf("append evLow: %v", err)
	}

	txMid, err := connMid.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin txMid: %v", err)
	}
	evMid, err := outbox.AppendPayload(ctx, postgres.NewEventRepository(txMid),
		domain.EventAssetAdded, 1, domain.AggregateTypeAsset, "inv-mid-rollback", nil)
	if err != nil {
		t.Fatalf("append evMid: %v", err)
	}
	if err := txMid.Rollback(ctx); err != nil {
		t.Fatalf("Rollback txMid: %v", err)
	}

	txHigh, err := connHigh.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin txHigh: %v", err)
	}
	defer func() { _ = txHigh.Rollback(context.Background()) }()

	evHigh, err := outbox.AppendPayload(ctx, postgres.NewEventRepository(txHigh),
		domain.EventAssetAdded, 1, domain.AggregateTypeAsset, "inv-high-raw", nil)
	if err != nil {
		t.Fatalf("append evHigh: %v", err)
	}
	if err := txHigh.Commit(ctx); err != nil {
		t.Fatalf("Commit txHigh: %v", err)
	}
	if evLow.ID >= evMid.ID || evMid.ID >= evHigh.ID {
		t.Fatalf("expected raw IDs low < mid < high, got %d, %d, %d", evLow.ID, evMid.ID, evHigh.ID)
	}

	seq1Entered := make(chan struct{})
	releaseSeq1 := make(chan struct{})
	var seq1Once sync.Once
	var blockedAttempts atomic.Int32
	var blockedInFlight atomic.Int32
	var blockedMaxInFlight atomic.Int32

	var mu sync.Mutex
	var blockedSeqs []int64
	var blockedIDs []string
	var fastSeqs []int64
	var fastIDs []string

	buildRegistry := func(cfg *config.Config, services *app.Services, _ RegistryDeps) module.Registry {
		reg := BuildRegistryWithServices(cfg, services)
		_ = reg.Register(&module.SimpleModule{
			ModuleName: "test-event-ordering-e2e",
			Subscribers: []module.EventSubscriber{
				module.EventSubscriberSpec{
					ID:      "sub:blocked",
					SubKind: "webhook",
					DeliverFunc: func(delCtx context.Context, ev domain.DomainEvent) (domain.EventDeliveryOutcome, error) {
						cur := blockedInFlight.Add(1)
						defer blockedInFlight.Add(-1)
						for {
							prev := blockedMaxInFlight.Load()
							if cur <= prev || blockedMaxInFlight.CompareAndSwap(prev, cur) {
								break
							}
						}
						if *ev.PublishedSequence == 1 && blockedAttempts.Add(1) == 1 {
							seq1Once.Do(func() { close(seq1Entered) })
							select {
							case <-releaseSeq1:
							case <-delCtx.Done():
								return 0, delCtx.Err()
							}
							mu.Lock()
							blockedSeqs = append(blockedSeqs, *ev.PublishedSequence)
							blockedIDs = append(blockedIDs, ev.AggregateID)
							mu.Unlock()
							return 0, errors.New("transient downstream error on held seq 1")
						}
						mu.Lock()
						blockedSeqs = append(blockedSeqs, *ev.PublishedSequence)
						blockedIDs = append(blockedIDs, ev.AggregateID)
						mu.Unlock()
						if ev.AggregateID == "inv-skip-3" {
							return domain.DeliverySkipped, nil
						}
						return domain.DeliveryAcknowledged, nil
					},
				},
				module.EventSubscriberSpec{
					ID:      "sub:fast",
					SubKind: "webhook",
					DeliverFunc: func(_ context.Context, ev domain.DomainEvent) (domain.EventDeliveryOutcome, error) {
						mu.Lock()
						fastSeqs = append(fastSeqs, *ev.PublishedSequence)
						fastIDs = append(fastIDs, ev.AggregateID)
						mu.Unlock()
						return domain.DeliveryAcknowledged, nil
					},
				},
			},
		})
		return reg
	}
	deps.buildDaemonRegistry = buildRegistry

	// Run #1: holds seq=1 on sub:blocked while two EVENT_DELIVERY workers contend,
	// commits inverted low raw ID (seq=2) and skip event (seq=3), lets sub:fast finish,
	// then fails seq=1 so retry is persisted and shuts down before retry runs.
	blockedDedupeKey, err := domain.EventDeliveryDedupeKey("sub:blocked")
	if err != nil {
		t.Fatalf("EventDeliveryDedupeKey: %v", err)
	}
	assertPendingHeldJob := func(checkCtx context.Context, stage, wantJobID string, wantState domain.JobState, wantAttempts int) string {
		t.Helper()
		deliveryKind := domain.JobKindEventDelivery
		jobsList, err := jobRepo.ListJobs(checkCtx, storage.JobFilter{Kind: &deliveryKind})
		if err != nil {
			t.Fatalf("%s: ListJobs: %v", stage, err)
		}
		var matched *domain.Job
		var activeCount int
		for i := range jobsList {
			j := &jobsList[i]
			if j.DedupeKey != nil && *j.DedupeKey == blockedDedupeKey &&
				(j.State == domain.JobStateQueued || j.State == domain.JobStateRunning) {
				activeCount++
				matched = j
			}
		}
		if activeCount != 1 || matched == nil {
			t.Fatalf("%s: active jobs for sub:blocked = %d, want 1", stage, activeCount)
		}
		if wantJobID != "" && matched.ID != wantJobID {
			t.Fatalf("%s: active job ID = %s, want %s", stage, matched.ID, wantJobID)
		}
		if wantState != "" && matched.State != wantState {
			t.Fatalf("%s: job %s state = %s, want %s (attempts=%d)", stage, matched.ID, matched.State, wantState, matched.Attempts)
		}
		if wantAttempts > 0 && matched.Attempts != wantAttempts {
			t.Fatalf("%s: job %s attempts = %d, want %d (state=%s)", stage, matched.ID, matched.Attempts, wantAttempts, matched.State)
		}
		payload, err := domain.DecodeEventDeliveryPayload(matched.Payload)
		if err != nil {
			t.Fatalf("%s: DecodeEventDeliveryPayload(%s): %v", stage, matched.ID, err)
		}
		if payload.SubscriberID != "sub:blocked" || payload.PublishedSequence != 1 || payload.EventID != evHigh.ID {
			t.Fatalf("%s: job %s payload = %+v, want subscriber=sub:blocked seq=1 eventID=%d",
				stage, matched.ID, payload, evHigh.ID)
		}
		return matched.ID
	}

	var heldJobID string
	err = deps.runDaemon(ctx, hostedConfig(t, db.URL), func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		select {
		case <-seq1Entered:
		case <-serveCtx.Done():
			return serveCtx.Err()
		}

		// Ensure inv-high-raw is published and delivered as seq=1 before committing txLow.
		waitEventSubscriberPosition(serveCtx, t, eventRepo, "sub:fast", 1)

		if err := txLow.Commit(serveCtx); err != nil {
			t.Fatalf("Commit txLow: %v", err)
		}
		waitEventSubscriberPosition(serveCtx, t, eventRepo, "sub:fast", 2)

		if err := eventRepo.WithTx(serveCtx, func(txRepo storage.EventRepository) error {
			_, err := outbox.AppendPayload(serveCtx, txRepo, domain.EventAssetAdded, 1, domain.AggregateTypeAsset, "inv-skip-3", nil)
			return err
		}); err != nil {
			t.Fatalf("append inv-skip-3: %v", err)
		}
		waitEventSubscriberPosition(serveCtx, t, eventRepo, "sub:fast", 3)

		// While lower delivery seq=1 is held, sub:blocked stays at 0 with 1 active RUNNING job.
		blockedSub, err := eventRepo.GetEventSubscriber(serveCtx, "sub:blocked")
		if err != nil || blockedSub.Position != 0 {
			t.Fatalf("sub:blocked while held = (%+v, %v), want position 0", blockedSub, err)
		}
		heldJobID = assertPendingHeldJob(serveCtx, "while held", "", domain.JobStateRunning, 1)
		if subRows := testdb.QueryVal[int](serveCtx, t, db, `SELECT COUNT(*) FROM event_subscribers`); subRows != 2 {
			t.Fatalf("event_subscribers row count = %d, want 2", subRows)
		}

		// Release seq=1 to fail transiently; require the same job to commit as QUEUED (attempts=1).
		close(releaseSeq1)
		deadline := time.Now().Add(10 * time.Second)
		var retryQueued bool
		var lastJob *domain.Job
		var lastJobErr error
		for time.Now().Before(deadline) {
			if serveCtx.Err() != nil {
				t.Fatalf("context cancelled waiting for job %s retry QUEUED (attempts=1): last=(%+v, %v), ctxErr=%v",
					heldJobID, lastJob, lastJobErr, serveCtx.Err())
			}
			lastJob, lastJobErr = jobRepo.GetJobByID(serveCtx, heldJobID)
			if lastJobErr == nil && lastJob.State == domain.JobStateQueued && lastJob.Attempts == 1 {
				retryQueued = true
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !retryQueued {
			t.Fatalf("timed out waiting for job %s retry QUEUED (attempts=1): last=(%+v, %v)",
				heldJobID, lastJob, lastJobErr)
		}
		blockedAfterFail, err := eventRepo.GetEventSubscriber(serveCtx, "sub:blocked")
		if err != nil || blockedAfterFail.Position != 0 {
			t.Fatalf("sub:blocked after transient failure = (%+v, %v), want position 0", blockedAfterFail, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("runDaemon #1 err = %v", err)
	}

	// Verify stopped durable state before starting daemon #2.
	assertPendingHeldJob(ctx, "after daemon #1 stop", heldJobID, domain.JobStateQueued, 1)
	blockedStopped, err := eventRepo.GetEventSubscriber(ctx, "sub:blocked")
	if err != nil || blockedStopped.Position != 0 {
		t.Fatalf("sub:blocked after daemon #1 stop = (%+v, %v), want position 0", blockedStopped, err)
	}
	fastStopped, err := eventRepo.GetEventSubscriber(ctx, "sub:fast")
	if err != nil || fastStopped.Position != 3 {
		t.Fatalf("sub:fast after daemon #1 stop = (%+v, %v), want position 3", fastStopped, err)
	}
	mu.Lock()
	run1BlockedSeqs := slices.Clone(blockedSeqs)
	run1FastSeqs := slices.Clone(fastSeqs)
	mu.Unlock()
	if !slices.Equal(run1BlockedSeqs, []int64{1}) {
		t.Fatalf("sub:blocked delivered in run #1 = %v, want [1]", run1BlockedSeqs)
	}
	if !slices.Equal(run1FastSeqs, []int64{1, 2, 3}) {
		t.Fatalf("sub:fast delivered in run #1 = %v, want [1 2 3]", run1FastSeqs)
	}

	// Run #2 (restart): resumes from durable positions (sub:blocked=0 with pending retry, sub:fast=3).
	err = deps.runDaemon(ctx, hostedConfig(t, db.URL), func(serveCtx context.Context, _ *config.Config, _ *slog.Logger, _ *app.Services) error {
		waitEventSubscriberPosition(serveCtx, t, eventRepo, "sub:blocked", 3)
		return nil
	})
	if err != nil {
		t.Fatalf("runDaemon #2 err = %v", err)
	}

	retriedJob, err := jobRepo.GetJobByID(ctx, heldJobID)
	if err != nil || retriedJob.State != domain.JobStateSucceeded || retriedJob.Attempts != 2 {
		t.Fatalf("held job %s after daemon #2 = (%+v, %v), want SUCCEEDED with attempts=2",
			heldJobID, retriedJob, err)
	}

	if blockedMaxInFlight.Load() != 1 {
		t.Fatalf("max concurrent callbacks for sub:blocked = %d, want 1", blockedMaxInFlight.Load())
	}

	mu.Lock()
	gotBlockedSeqs := slices.Clone(blockedSeqs)
	gotBlockedIDs := slices.Clone(blockedIDs)
	gotFastSeqs := slices.Clone(fastSeqs)
	gotFastIDs := slices.Clone(fastIDs)
	mu.Unlock()

	if !slices.Equal(gotFastSeqs, []int64{1, 2, 3}) || !slices.Equal(gotFastIDs, []string{"inv-high-raw", "inv-low-raw", "inv-skip-3"}) {
		t.Fatalf("sub:fast delivered = (%v, %v), want ([1 2 3], [inv-high-raw inv-low-raw inv-skip-3])", gotFastSeqs, gotFastIDs)
	}
	if !slices.Equal(gotBlockedSeqs, []int64{1, 1, 2, 3}) || !slices.Equal(gotBlockedIDs, []string{"inv-high-raw", "inv-high-raw", "inv-low-raw", "inv-skip-3"}) {
		t.Fatalf("sub:blocked delivered = (%v, %v), want ([1 1 2 3], [inv-high-raw inv-high-raw inv-low-raw inv-skip-3])", gotBlockedSeqs, gotBlockedIDs)
	}
	if jobEventCount := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM domain_events WHERE kind LIKE 'job.%'`); jobEventCount != 0 {
		t.Fatalf("expected 0 job.* events from EVENT_DELIVERY execution, got %d", jobEventCount)
	}
	if subRows := testdb.QueryVal[int](ctx, t, db, `SELECT COUNT(*) FROM event_subscribers`); subRows != 2 {
		t.Fatalf("final event_subscribers row count = %d, want 2", subRows)
	}
}
