package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

var _ storage.JobRepository = (*JobRepository)(nil)

const maxDedupeEnqueueAttempts = 5

// JobRepository implements storage.JobRepository backed by PostgreSQL and sqlc.
type JobRepository struct {
	q     *Queries
	tx    TxBeginner
	scope *txScope
	inTx  bool
}

// NewJobRepository creates a new JobRepository using the provided database handle.
func NewJobRepository(db DBTX) *JobRepository {
	var beginner TxBeginner
	if b, ok := db.(TxBeginner); ok {
		beginner = b
	}
	var scope *txScope
	extTx, inTx := db.(pgx.Tx)
	if inTx {
		scope = newCallerTxScope(extTx)
	}
	return &JobRepository{
		q:     New(db),
		tx:    beginner,
		scope: scope,
		inTx:  inTx,
	}
}

// InTx reports whether this repository handle is bound to an active PostgreSQL transaction.
func (r *JobRepository) InTx() bool {
	return r != nil && r.inTx
}

// WithTx executes fn inside a transaction (or nested savepoint when already inside one).
func (r *JobRepository) WithTx(ctx context.Context, fn func(repo storage.JobRepository) error) error {
	if r == nil {
		return errors.New("job repository is required")
	}
	if fn == nil {
		return errors.New("transaction callback cannot be nil")
	}
	return runTx(ctx, r.tx, r.scope, "job", func(child *txScope) error {
		return fn(&JobRepository{q: New(child.tx), tx: child.tx, scope: child, inTx: true})
	})
}

func runInJobTx[T any](ctx context.Context, r *JobRepository, fn func(tx pgx.Tx, q *Queries) (T, error)) (T, error) {
	var zero T
	if r == nil {
		return zero, errors.New("job repository is required")
	}
	var out T
	err := runTx(ctx, r.tx, r.scope, "job", func(child *txScope) error {
		var fnErr error
		out, fnErr = fn(child.tx, New(child.tx))
		return fnErr
	})
	if err != nil {
		return zero, err
	}
	return out, nil
}

func appendJobLifecycleEventInTx(ctx context.Context, q *Queries, job domain.Job, ts time.Time) error {
	if job.Kind.IsInternal() {
		return nil
	}
	evKind, ok := domain.JobLifecycleEventKind(job.State)
	if !ok {
		return nil
	}
	ev, err := domain.NewJobLifecycleEvent(evKind, job, ts)
	if err != nil {
		if errors.Is(err, domain.ErrInternalJobEventSuppressed) {
			return nil
		}
		return fmt.Errorf("building job lifecycle event %s for job %q: %w", evKind, job.ID, err)
	}
	if _, err := q.AppendDomainEvent(ctx, AppendDomainEventParams{
		Kind:          string(ev.Kind),
		Version:       int32(ev.Version),
		AggregateType: ev.AggregateType,
		AggregateID:   ev.AggregateID,
		Payload:       []byte(ev.Payload),
		CreatedAt:     ev.CreatedAt,
	}); err != nil {
		return fmt.Errorf("appending job lifecycle event %s for job %q: %w", ev.Kind, job.ID, err)
	}
	return nil
}

func finishJobTransitionInTx(ctx context.Context, q *Queries, row Job, ts time.Time) (domain.Job, error) {
	job := JobToDomain(row)
	if err := appendJobLifecycleEventInTx(ctx, q, job, ts); err != nil {
		return domain.Job{}, err
	}
	return job, nil
}

func normalizeJobTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Now().UTC()
	}
	return t.UTC()
}

func normalizeJobJSON(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return json.RawMessage("{}"), nil
	}
	if !json.Valid(raw) {
		return nil, domain.ErrInvalidJobJSON
	}
	return raw, nil
}

func prepareJobForEnqueue(job *domain.Job) (domain.Job, error) {
	if job == nil {
		return domain.Job{}, errors.New("job cannot be nil")
	}
	candidate := *job

	if candidate.ID == "" {
		id, err := domain.NewID()
		if err != nil {
			return domain.Job{}, fmt.Errorf("generating job ID: %w", err)
		}
		candidate.ID = id
	}
	if candidate.State == "" {
		candidate.State = domain.JobStateQueued
	} else if candidate.State != domain.JobStateQueued {
		return domain.Job{}, fmt.Errorf("%w: new job must start in QUEUED state, got %s", domain.ErrInvalidJobTransition, candidate.State)
	}
	if candidate.Attempts != 0 {
		return domain.Job{}, domain.ErrInvalidJobAttempts
	}
	if candidate.MaxAttempts == 0 {
		candidate.MaxAttempts = domain.DefaultJobMaxAttempts
	} else if candidate.MaxAttempts < 1 || candidate.MaxAttempts > math.MaxInt32 {
		return domain.Job{}, domain.ErrInvalidJobAttempts
	}

	payload, err := normalizeJobJSON(candidate.Payload)
	if err != nil {
		return domain.Job{}, err
	}
	checkpoint, err := normalizeJobJSON(candidate.Checkpoint)
	if err != nil {
		return domain.Job{}, err
	}
	candidate.Payload = payload
	candidate.Checkpoint = checkpoint

	if err := candidate.Validate(); err != nil {
		return domain.Job{}, err
	}
	if candidate.Kind == domain.JobKindEventDelivery {
		ep, err := domain.DecodeEventDeliveryPayload(candidate.Payload)
		if err != nil {
			return domain.Job{}, err
		}
		wantKey, err := domain.EventDeliveryDedupeKey(ep.SubscriberID)
		if err != nil {
			return domain.Job{}, err
		}
		if candidate.DedupeKey == nil || *candidate.DedupeKey != wantKey {
			return domain.Job{}, fmt.Errorf("%w: want %q", domain.ErrInvalidEventDeliveryDedupeKey, wantKey)
		}
	}

	createdAt := normalizeJobTime(candidate.CreatedAt)
	updatedAt := createdAt
	if !candidate.UpdatedAt.IsZero() {
		updatedAt = candidate.UpdatedAt.UTC()
	}
	runAfter := createdAt
	if !candidate.RunAfter.IsZero() {
		runAfter = candidate.RunAfter.UTC()
	}
	candidate.CreatedAt = createdAt
	candidate.UpdatedAt = updatedAt
	candidate.RunAfter = runAfter
	return candidate, nil
}

func mapJobWriteError(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if pgErr.Code == "23503" {
			return storage.ErrNotFound
		}
	}
	return mapPgError(err)
}

// Enqueue inserts a new QUEUED job or returns the existing active job if dedupe_key collides.
func (r *JobRepository) Enqueue(ctx context.Context, job *domain.Job) (bool, error) {
	candidate, err := prepareJobForEnqueue(job)
	if err != nil {
		return false, err
	}

	params := EnqueueJobParams{
		ID:          candidate.ID,
		Kind:        string(candidate.Kind),
		Payload:     []byte(candidate.Payload),
		Checkpoint:  []byte(candidate.Checkpoint),
		MaxAttempts: int32(candidate.MaxAttempts),
		CreatedBy:   candidate.CreatedBy,
		DedupeKey:   candidate.DedupeKey,
		RunAfter:    candidate.RunAfter,
		CreatedAt:   candidate.CreatedAt,
		UpdatedAt:   candidate.UpdatedAt,
	}

	if candidate.Kind == domain.JobKindEventDelivery {
		if r.InTx() {
			return false, storage.ErrRootRepositoryRequired
		}
		return r.enqueueEventDeliverySerialized(ctx, job, candidate, params)
	}

	for range maxDedupeEnqueueAttempts {
		row, err := r.q.EnqueueJob(ctx, params)
		if err == nil {
			*job = JobToDomain(row)
			return true, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return false, mapJobWriteError(err)
		}

		// ON CONFLICT DO NOTHING fired on idx_jobs_active_dedupe; look up the active job.
		existing, err := r.q.GetActiveJobByDedupeKey(ctx, candidate.DedupeKey)
		if err == nil {
			*job = JobToDomain(existing)
			return false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return false, fmt.Errorf("looking up active job for dedupe_key: %w", err)
		}
		// Active job completed between ON CONFLICT and SELECT; retry insert.
	}

	return false, errors.New("exhausted enqueue retries resolving active dedupe conflict")
}

// EnqueueExclusive atomically checks conflictDedupeKeys under an optional transaction-scoped
// advisory lock for lockKey inside a READ COMMITTED transaction, then enqueues job.
func (r *JobRepository) EnqueueExclusive(
	ctx context.Context,
	job *domain.Job,
	lockKey string,
	conflictDedupeKeys []string,
) (bool, error) {
	if r == nil {
		return false, errors.New("job repository is required")
	}
	candidate, err := prepareJobForEnqueue(job)
	if err != nil {
		return false, err
	}
	if candidate.Kind == domain.JobKindEventDelivery {
		return false, errors.New("EVENT_DELIVERY does not support EnqueueExclusive")
	}

	cleanConflicts, selfConflict, err := normalizeConflictDedupeKeys(conflictDedupeKeys, candidate.DedupeKey)
	if err != nil {
		return false, err
	}

	params := EnqueueJobParams{
		ID:          candidate.ID,
		Kind:        string(candidate.Kind),
		Payload:     []byte(candidate.Payload),
		Checkpoint:  []byte(candidate.Checkpoint),
		MaxAttempts: int32(candidate.MaxAttempts),
		CreatedBy:   candidate.CreatedBy,
		DedupeKey:   candidate.DedupeKey,
		RunAfter:    candidate.RunAfter,
		CreatedAt:   candidate.CreatedAt,
		UpdatedAt:   candidate.UpdatedAt,
	}

	var (
		persisted domain.Job
		created   bool
	)
	runFn := func(q *Queries) error {
		if lockKey != "" {
			if err := q.AcquireJobAdmissionLock(ctx, lockKey); err != nil {
				return mapPgError(err)
			}
		}
		var txErr error
		persisted, created, txErr = enqueueWithConflictsInTx(ctx, q, params, cleanConflicts, selfConflict)
		return txErr
	}

	if r.InTx() {
		err = r.WithTx(ctx, func(txRepo storage.JobRepository) error {
			pgRepo := txRepo.(*JobRepository)
			if isoErr := ensureReadCommittedIsolation(ctx, pgRepo.q); isoErr != nil {
				return isoErr
			}
			return runFn(pgRepo.q)
		})
	} else {
		err = runReadCommittedTx(ctx, r.tx, "job exclusive enqueue", func(_ pgx.Tx, q *Queries) error {
			return runFn(q)
		})
	}
	if err != nil {
		return false, err
	}
	*job = persisted
	return created, nil
}

func normalizeConflictDedupeKeys(keys []string, selfKey *string) ([]string, bool, error) {
	if len(keys) == 0 {
		return nil, false, nil
	}
	seen := make(map[string]struct{}, len(keys))
	clean := make([]string, 0, len(keys))
	selfConflict := false
	for _, k := range keys {
		if strings.TrimSpace(k) == "" {
			return nil, false, domain.ErrEmptyDedupeKey
		}
		if selfKey != nil && k == *selfKey {
			selfConflict = true
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		clean = append(clean, k)
	}
	return clean, selfConflict, nil
}

func enqueueWithConflictsInTx(
	ctx context.Context,
	q *Queries,
	params EnqueueJobParams,
	conflictDedupeKeys []string,
	selfConflict bool,
) (domain.Job, bool, error) {
	for range maxDedupeEnqueueAttempts {
		if len(conflictDedupeKeys) > 0 {
			conflictRow, err := q.FindActiveJobByDedupeKeys(ctx, conflictDedupeKeys)
			if err == nil {
				return domain.Job{}, false, fmt.Errorf("%w: active job %q (%s)",
					domain.ErrJobConflict, conflictRow.ID, conflictRow.Kind)
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return domain.Job{}, false, fmt.Errorf("checking conflicting active jobs: %w", err)
			}
		}

		row, err := q.EnqueueJob(ctx, params)
		if err == nil {
			return JobToDomain(row), true, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return domain.Job{}, false, mapJobWriteError(err)
		}

		if selfConflict {
			return domain.Job{}, false, fmt.Errorf("%w: active job with dedupe_key %q",
				domain.ErrJobConflict, *params.DedupeKey)
		}

		existing, err := q.GetActiveJobByDedupeKey(ctx, params.DedupeKey)
		if err == nil {
			return JobToDomain(existing), false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return domain.Job{}, false, fmt.Errorf("looking up active job for dedupe_key: %w", err)
		}
	}
	return domain.Job{}, false, errors.New("exhausted exclusive enqueue retries resolving active dedupe conflict")
}

func (r *JobRepository) enqueueEventDeliverySerialized(
	ctx context.Context,
	job *domain.Job,
	candidate domain.Job,
	params EnqueueJobParams,
) (bool, error) {
	ep, err := domain.DecodeEventDeliveryPayload(candidate.Payload)
	if err != nil {
		return false, err
	}

	type enqueueRes struct {
		persisted domain.Job
		created   bool
	}
	var res enqueueRes
	if err := runReadCommittedTx(ctx, r.tx, "event delivery enqueue", func(_ pgx.Tx, q *Queries) error {
		subRow, subErr := q.GetEventSubscriberByIDForUpdate(ctx, ep.SubscriberID)
		if subErr != nil && !errors.Is(subErr, pgx.ErrNoRows) {
			return fmt.Errorf("locking event subscriber %q: %w", ep.SubscriberID, subErr)
		}

		existing, activeErr := q.GetActiveJobByDedupeKey(ctx, candidate.DedupeKey)
		if activeErr == nil {
			res = enqueueRes{persisted: JobToDomain(existing), created: false}
			return nil
		}
		if !errors.Is(activeErr, pgx.ErrNoRows) {
			return fmt.Errorf("looking up active job for dedupe_key: %w", activeErr)
		}

		if subErr == nil {
			failed, failErr := q.HasFailedEventDeliveryJobSince(ctx, HasFailedEventDeliveryJobSinceParams{
				SubscriberID:      ep.SubscriberID,
				PublishedSequence: ep.PublishedSequence,
				Since:             subRow.UpdatedAt.UTC(),
			})
			if failErr != nil {
				return fmt.Errorf("checking failed event delivery for subscriber %q sequence %d: %w",
					ep.SubscriberID, ep.PublishedSequence, failErr)
			}
			if failed {
				return domain.ErrEventDeliveryBlocked
			}
		}

		row, insertErr := q.EnqueueJob(ctx, params)
		if insertErr == nil {
			res = enqueueRes{persisted: JobToDomain(row), created: true}
			return nil
		}
		if !errors.Is(insertErr, pgx.ErrNoRows) {
			return mapJobWriteError(insertErr)
		}

		existing, activeErr = q.GetActiveJobByDedupeKey(ctx, candidate.DedupeKey)
		if activeErr == nil {
			res = enqueueRes{persisted: JobToDomain(existing), created: false}
			return nil
		}
		if errors.Is(activeErr, pgx.ErrNoRows) {
			return errors.New("active EVENT_DELIVERY job disappeared during enqueue")
		}
		return fmt.Errorf("looking up active job for dedupe_key: %w", activeErr)
	}); err != nil {
		return false, err
	}
	*job = res.persisted
	return res.created, nil
}

// GetJobByID retrieves a job by its ID.
func (r *JobRepository) GetJobByID(ctx context.Context, id string) (*domain.Job, error) {
	if strings.TrimSpace(id) == "" {
		return nil, domain.ErrEmptyJobID
	}
	row, err := r.q.GetJobByID(ctx, id)
	if err != nil {
		return nil, mapPgError(err)
	}
	out := JobToDomain(row)
	return &out, nil
}

// GetJobByIDForUpdate locks (FOR UPDATE) and retrieves a job by its ID within an active WithTx transaction.
func (r *JobRepository) GetJobByIDForUpdate(ctx context.Context, id string) (*domain.Job, error) {
	if r == nil {
		return nil, errors.New("job repository is required")
	}
	if !r.InTx() {
		return nil, storage.ErrTransactionRequired
	}
	if strings.TrimSpace(id) == "" {
		return nil, domain.ErrEmptyJobID
	}
	row, err := lockJobForUpdate(ctx, r.q, id)
	if err != nil {
		return nil, err
	}
	out := JobToDomain(row)
	return &out, nil
}

// ListJobs returns jobs matching filter ordered newest-first.
func (r *JobRepository) ListJobs(ctx context.Context, filter storage.JobFilter) ([]domain.Job, error) {
	if filter.Limit < 0 || filter.Offset < 0 || filter.Limit > math.MaxInt32 || filter.Offset > math.MaxInt32 {
		return nil, fmt.Errorf("invalid pagination limit=%d offset=%d", filter.Limit, filter.Offset)
	}

	var kindStr *string
	if filter.Kind != nil {
		s := string(*filter.Kind)
		kindStr = &s
	}
	var stateStr *string
	if filter.State != nil {
		s := string(*filter.State)
		stateStr = &s
	}
	var limit pgtype.Int4
	if filter.Limit > 0 {
		limit = pgtype.Int4{Int32: int32(filter.Limit), Valid: true}
	}

	rows, err := r.q.ListJobs(ctx, ListJobsParams{
		Kind:      kindStr,
		State:     stateStr,
		CreatedBy: filter.CreatedBy,
		RowOffset: int32(filter.Offset),
		RowLimit:  limit,
	})
	if err != nil {
		return nil, fmt.Errorf("listing jobs: %w", err)
	}

	out := make([]domain.Job, len(rows))
	for i, row := range rows {
		out[i] = JobToDomain(row)
	}
	return out, nil
}

// ClaimNext claims the next runnable QUEUED job of kind in a short transaction using FOR UPDATE SKIP LOCKED.
func (r *JobRepository) ClaimNext(ctx context.Context, kind domain.JobKind, now time.Time) (*domain.Job, error) {
	if strings.TrimSpace(string(kind)) == "" {
		return nil, domain.ErrEmptyJobKind
	}
	ts := normalizeJobTime(now)

	claimed, err := runInJobTx(ctx, r, func(_ pgx.Tx, q *Queries) (domain.Job, error) {
		jobID, err := q.GetNextRunnableJobIDForUpdate(ctx, GetNextRunnableJobIDForUpdateParams{
			Kind:     string(kind),
			RunAfter: ts,
		})
		if err != nil {
			return domain.Job{}, mapPgError(err)
		}
		row, err := q.ClaimJobByID(ctx, ClaimJobByIDParams{
			ID:        jobID,
			UpdatedAt: ts,
		})
		if err != nil {
			return domain.Job{}, fmt.Errorf("claiming job %q: %w", jobID, err)
		}
		return finishJobTransitionInTx(ctx, q, row, ts)
	})
	if err != nil {
		return nil, err
	}
	return &claimed, nil
}

func validateRunningOutcomeArgs(id string, attempt int) error {
	if strings.TrimSpace(id) == "" {
		return domain.ErrEmptyJobID
	}
	if attempt < 1 || attempt > math.MaxInt32 {
		return domain.ErrInvalidJobAttempts
	}
	return nil
}

func requireRunningAttempt(current Job, attempt int) error {
	if int(current.Attempts) != attempt {
		return fmt.Errorf("%w: %w (expected attempt %d, current attempt %d in state %s)",
			domain.ErrStaleJobAttempt, domain.ErrInvalidJobTransition, attempt, current.Attempts, current.State)
	}
	if current.State != string(domain.JobStateRunning) {
		return fmt.Errorf("%w: job is in state %s", domain.ErrInvalidJobTransition, current.State)
	}
	return nil
}

// lockJobForUpdate acquires event_subscribers FOR UPDATE before jobs FOR UPDATE for
// EVENT_DELIVERY jobs so outcome transitions share the same lock order as scheduling.
func lockJobForUpdate(ctx context.Context, q *Queries, id string) (Job, error) {
	meta, err := q.GetJobByID(ctx, id)
	if err != nil {
		return Job{}, mapPgError(err)
	}
	if meta.Kind == string(domain.JobKindEventDelivery) {
		if payload, pErr := domain.DecodeEventDeliveryPayload(meta.Payload); pErr == nil {
			if _, subErr := q.GetEventSubscriberByIDForUpdate(ctx, payload.SubscriberID); subErr != nil && !errors.Is(subErr, pgx.ErrNoRows) {
				return Job{}, fmt.Errorf("locking event subscriber %q for job %q: %w", payload.SubscriberID, id, subErr)
			}
		}
	}
	current, err := q.GetJobByIDForUpdate(ctx, id)
	if err != nil {
		return Job{}, mapPgError(err)
	}
	return current, nil
}

// MarkSucceeded transitions a RUNNING job at the given attempt to SUCCEEDED.
func (r *JobRepository) MarkSucceeded(ctx context.Context, id string, attempt int, now time.Time) (*domain.Job, error) {
	if err := validateRunningOutcomeArgs(id, attempt); err != nil {
		return nil, err
	}
	ts := normalizeJobTime(now)

	updated, err := runInJobTx(ctx, r, func(_ pgx.Tx, q *Queries) (domain.Job, error) {
		current, err := lockJobForUpdate(ctx, q, id)
		if err != nil {
			return domain.Job{}, err
		}
		if err := requireRunningAttempt(current, attempt); err != nil {
			return domain.Job{}, err
		}
		row, err := q.MarkJobSucceeded(ctx, MarkJobSucceededParams{
			ID:        id,
			UpdatedAt: ts,
			Attempts:  int32(attempt),
		})
		if err != nil {
			return domain.Job{}, fmt.Errorf("marking job %q succeeded: %w", id, err)
		}
		return finishJobTransitionInTx(ctx, q, row, ts)
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

func sanitizeJobError(errMsg string) *string {
	if errMsg == "" {
		return nil
	}
	clean := domain.FormatDiagnosticText(errMsg)
	return &clean
}

func sanitizeJobErrorPtr(errMsg *string) *string {
	if errMsg == nil || *errMsg == "" {
		return nil
	}
	clean := domain.FormatDiagnosticText(*errMsg)
	return &clean
}

func sanitizeJobCancelErrorPtr(errMsg *string) *string {
	if errMsg == nil {
		return nil
	}
	clean := domain.FormatDiagnosticText(*errMsg)
	return &clean
}

// FailOrRetry records a failure for a RUNNING job at the given attempt, requeueing with backoff
// while attempts < max_attempts (unless cancellation was requested) or transitioning to FAILED once
// max_attempts is reached.
func (r *JobRepository) FailOrRetry(ctx context.Context, id string, attempt int, errMsg string, retryAt time.Time, now time.Time) (*domain.Job, error) {
	if err := validateRunningOutcomeArgs(id, attempt); err != nil {
		return nil, err
	}
	ts := normalizeJobTime(now)
	errPtr := sanitizeJobError(errMsg)

	updated, err := runInJobTx(ctx, r, func(_ pgx.Tx, q *Queries) (domain.Job, error) {
		current, err := lockJobForUpdate(ctx, q, id)
		if err != nil {
			return domain.Job{}, err
		}
		if err := requireRunningAttempt(current, attempt); err != nil {
			return domain.Job{}, err
		}

		if current.CancelRequested {
			row, err := q.MarkJobCancelled(ctx, MarkJobCancelledParams{
				ID:        id,
				UpdatedAt: ts,
				Attempts:  int32(attempt),
				LastError: errPtr,
			})
			if err != nil {
				return domain.Job{}, fmt.Errorf("cancelling failing job %q: %w", id, err)
			}
			return finishJobTransitionInTx(ctx, q, row, ts)
		}

		if int(current.Attempts) < int(current.MaxAttempts) {
			nextRun := retryAt
			if nextRun.IsZero() {
				nextRun = ts.Add(domain.JobRetryBackoff(int(current.Attempts)))
			} else {
				nextRun = nextRun.UTC()
			}
			row, err := q.RequeueJobForRetry(ctx, RequeueJobForRetryParams{
				ID:        id,
				LastError: errPtr,
				RunAfter:  nextRun,
				UpdatedAt: ts,
				Attempts:  int32(attempt),
			})
			if err != nil {
				return domain.Job{}, fmt.Errorf("requeueing job %q for retry: %w", id, err)
			}
			return JobToDomain(row), nil
		}

		row, err := q.MarkJobFailed(ctx, MarkJobFailedParams{
			ID:        id,
			LastError: errPtr,
			UpdatedAt: ts,
			Attempts:  int32(attempt),
		})
		if err != nil {
			return domain.Job{}, fmt.Errorf("marking job %q failed: %w", id, err)
		}
		return finishJobTransitionInTx(ctx, q, row, ts)
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

// RequestCancel cancels a QUEUED job immediately or sets cancel_requested=true on a RUNNING job.
func (r *JobRepository) RequestCancel(ctx context.Context, id string, now time.Time) (*domain.Job, error) {
	if strings.TrimSpace(id) == "" {
		return nil, domain.ErrEmptyJobID
	}
	ts := normalizeJobTime(now)

	updated, err := runInJobTx(ctx, r, func(_ pgx.Tx, q *Queries) (domain.Job, error) {
		current, err := lockJobForUpdate(ctx, q, id)
		if err != nil {
			return domain.Job{}, err
		}

		switch domain.JobState(current.State) {
		case domain.JobStateQueued:
			row, err := q.CancelQueuedJob(ctx, CancelQueuedJobParams{
				ID:        id,
				UpdatedAt: ts,
			})
			if err != nil {
				return domain.Job{}, fmt.Errorf("cancelling queued job %q: %w", id, err)
			}
			return finishJobTransitionInTx(ctx, q, row, ts)
		case domain.JobStateRunning:
			row, err := q.SetJobCancelRequested(ctx, SetJobCancelRequestedParams{
				ID:        id,
				UpdatedAt: ts,
			})
			if err != nil {
				return domain.Job{}, fmt.Errorf("requesting cancel on running job %q: %w", id, err)
			}
			return JobToDomain(row), nil
		default:
			return domain.Job{}, fmt.Errorf("%w: cannot cancel job in terminal state %s", domain.ErrInvalidJobTransition, current.State)
		}
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

// MarkCancelled transitions a RUNNING job at the given attempt to CANCELLED.
func (r *JobRepository) MarkCancelled(ctx context.Context, id string, attempt int, errMsg *string, now time.Time) (*domain.Job, error) {
	if err := validateRunningOutcomeArgs(id, attempt); err != nil {
		return nil, err
	}
	ts := normalizeJobTime(now)
	cleanErrPtr := sanitizeJobCancelErrorPtr(errMsg)

	updated, err := runInJobTx(ctx, r, func(_ pgx.Tx, q *Queries) (domain.Job, error) {
		current, err := lockJobForUpdate(ctx, q, id)
		if err != nil {
			return domain.Job{}, err
		}
		if err := requireRunningAttempt(current, attempt); err != nil {
			return domain.Job{}, err
		}
		row, err := q.MarkJobCancelled(ctx, MarkJobCancelledParams{
			ID:        id,
			UpdatedAt: ts,
			Attempts:  int32(attempt),
			LastError: cleanErrPtr,
		})
		if err != nil {
			return domain.Job{}, fmt.Errorf("marking job %q cancelled: %w", id, err)
		}
		return finishJobTransitionInTx(ctx, q, row, ts)
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

// IsCancelRequested reports whether cancel_requested is set on the job.
func (r *JobRepository) IsCancelRequested(ctx context.Context, id string) (bool, error) {
	if strings.TrimSpace(id) == "" {
		return false, domain.ErrEmptyJobID
	}
	requested, err := r.q.IsJobCancelRequested(ctx, id)
	if err != nil {
		return false, mapPgError(err)
	}
	return requested, nil
}

// SaveCheckpoint persists an updated checkpoint for a RUNNING job at the claimed attempt.
func (r *JobRepository) SaveCheckpoint(ctx context.Context, id string, attempt int, checkpoint json.RawMessage, now time.Time) (*domain.Job, error) {
	if err := validateRunningOutcomeArgs(id, attempt); err != nil {
		return nil, err
	}
	cp, err := normalizeJobJSON(checkpoint)
	if err != nil {
		return nil, err
	}
	ts := normalizeJobTime(now)

	updated, err := runInJobTx(ctx, r, func(_ pgx.Tx, q *Queries) (domain.Job, error) {
		current, err := lockJobForUpdate(ctx, q, id)
		if err != nil {
			return domain.Job{}, err
		}
		if err := requireRunningAttempt(current, attempt); err != nil {
			return domain.Job{}, err
		}
		row, err := q.SaveJobCheckpoint(ctx, SaveJobCheckpointParams{
			ID:         id,
			Checkpoint: []byte(cp),
			UpdatedAt:  ts,
			Attempts:   int32(attempt),
		})
		if err != nil {
			return domain.Job{}, fmt.Errorf("saving checkpoint for job %q: %w", id, err)
		}
		return JobToDomain(row), nil
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

// ListRunningJobs returns all jobs currently in the RUNNING state ordered oldest-first.
func (r *JobRepository) ListRunningJobs(ctx context.Context) ([]domain.Job, error) {
	rows, err := r.q.ListRunningJobs(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing running jobs: %w", err)
	}
	out := make([]domain.Job, len(rows))
	for i, row := range rows {
		out[i] = JobToDomain(row)
	}
	return out, nil
}

// RequeueInterrupted reconciles an interrupted RUNNING job at attempt for startup recovery.
// Cancellation and exhausted attempts are resolved directly to terminal states so they never
// remain as unclaimable QUEUED rows holding active dedupe keys.
func (r *JobRepository) RequeueInterrupted(ctx context.Context, id string, attempt int, checkpoint json.RawMessage, errMsg *string, runAfter time.Time, now time.Time) (*domain.Job, error) {
	if err := validateRunningOutcomeArgs(id, attempt); err != nil {
		return nil, err
	}
	cp, err := normalizeJobJSON(checkpoint)
	if err != nil {
		return nil, err
	}
	ts := normalizeJobTime(now)
	nextRun := ts
	if !runAfter.IsZero() {
		nextRun = runAfter.UTC()
	}

	cleanErrPtr := sanitizeJobErrorPtr(errMsg)

	updated, err := runInJobTx(ctx, r, func(_ pgx.Tx, q *Queries) (domain.Job, error) {
		current, err := lockJobForUpdate(ctx, q, id)
		if err != nil {
			return domain.Job{}, err
		}
		if err := requireRunningAttempt(current, attempt); err != nil {
			return domain.Job{}, err
		}

		if current.CancelRequested {
			row, err := q.RecoverJobCancelled(ctx, RecoverJobCancelledParams{
				ID:         id,
				Checkpoint: []byte(cp),
				UpdatedAt:  ts,
				Attempts:   int32(attempt),
				LastError:  cleanErrPtr,
			})
			if err != nil {
				return domain.Job{}, fmt.Errorf("cancelling interrupted job %q: %w", id, err)
			}
			return finishJobTransitionInTx(ctx, q, row, ts)
		}

		if int(current.Attempts) >= int(current.MaxAttempts) {
			failMsg := "interrupted by daemon restart after exhausting max_attempts"
			if cleanErrPtr != nil {
				failMsg = *cleanErrPtr
			}
			row, err := q.RecoverJobFailed(ctx, RecoverJobFailedParams{
				ID:         id,
				Checkpoint: []byte(cp),
				LastError:  &failMsg,
				UpdatedAt:  ts,
				Attempts:   int32(attempt),
			})
			if err != nil {
				return domain.Job{}, fmt.Errorf("failing exhausted interrupted job %q: %w", id, err)
			}
			return finishJobTransitionInTx(ctx, q, row, ts)
		}

		row, err := q.RequeueInterruptedJob(ctx, RequeueInterruptedJobParams{
			ID:         id,
			Checkpoint: []byte(cp),
			RunAfter:   nextRun,
			UpdatedAt:  ts,
			Attempts:   int32(attempt),
			LastError:  cleanErrPtr,
		})
		if err != nil {
			return domain.Job{}, fmt.Errorf("requeueing interrupted job %q: %w", id, err)
		}
		return JobToDomain(row), nil
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

// MarkFailed transitions a RUNNING job at the claimed attempt directly to FAILED
// (or CANCELLED if cancel_requested is true), regardless of remaining attempts.
func (r *JobRepository) MarkFailed(ctx context.Context, id string, attempt int, errMsg string, now time.Time) (*domain.Job, error) {
	if err := validateRunningOutcomeArgs(id, attempt); err != nil {
		return nil, err
	}
	ts := normalizeJobTime(now)
	errPtr := sanitizeJobError(errMsg)

	updated, err := runInJobTx(ctx, r, func(_ pgx.Tx, q *Queries) (domain.Job, error) {
		current, err := lockJobForUpdate(ctx, q, id)
		if err != nil {
			return domain.Job{}, err
		}
		if err := requireRunningAttempt(current, attempt); err != nil {
			return domain.Job{}, err
		}

		if current.CancelRequested {
			row, err := q.MarkJobCancelled(ctx, MarkJobCancelledParams{
				ID:        id,
				UpdatedAt: ts,
				Attempts:  int32(attempt),
				LastError: errPtr,
			})
			if err != nil {
				return domain.Job{}, fmt.Errorf("cancelling job %q: %w", id, err)
			}
			return finishJobTransitionInTx(ctx, q, row, ts)
		}

		row, err := q.MarkJobFailed(ctx, MarkJobFailedParams{
			ID:        id,
			LastError: errPtr,
			UpdatedAt: ts,
			Attempts:  int32(attempt),
		})
		if err != nil {
			return domain.Job{}, fmt.Errorf("marking job %q failed: %w", id, err)
		}
		return finishJobTransitionInTx(ctx, q, row, ts)
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

func validateOptionalCheckpoint(override json.RawMessage) ([]byte, bool, error) {
	if len(override) == 0 {
		return nil, false, nil
	}
	if !json.Valid(override) {
		return nil, false, domain.ErrInvalidJobJSON
	}
	return []byte(override), true, nil
}

func (r *JobRepository) runTerminalRecoveryTx(
	ctx context.Context,
	id string,
	attempt int,
	checkpoint json.RawMessage,
	now time.Time,
	apply func(q *Queries, current Job, resolvedCheckpoint []byte, ts time.Time) (Job, error),
) (*domain.Job, error) {
	if err := validateRunningOutcomeArgs(id, attempt); err != nil {
		return nil, err
	}
	overrideBytes, hasOverride, err := validateOptionalCheckpoint(checkpoint)
	if err != nil {
		return nil, err
	}
	ts := normalizeJobTime(now)

	updated, err := runInJobTx(ctx, r, func(_ pgx.Tx, q *Queries) (domain.Job, error) {
		current, err := lockJobForUpdate(ctx, q, id)
		if err != nil {
			return domain.Job{}, err
		}
		if err := requireRunningAttempt(current, attempt); err != nil {
			return domain.Job{}, err
		}
		resolved := current.Checkpoint
		if hasOverride {
			resolved = overrideBytes
		}
		row, err := apply(q, current, resolved, ts)
		if err != nil {
			return domain.Job{}, err
		}
		return finishJobTransitionInTx(ctx, q, row, ts)
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

// RecoverSucceeded atomically commits an optional reconciled checkpoint and transitions
// an interrupted RUNNING job at attempt to SUCCEEDED.
func (r *JobRepository) RecoverSucceeded(ctx context.Context, id string, attempt int, checkpoint json.RawMessage, now time.Time) (*domain.Job, error) {
	return r.runTerminalRecoveryTx(ctx, id, attempt, checkpoint, now, func(q *Queries, _ Job, resolvedCheckpoint []byte, ts time.Time) (Job, error) {
		row, err := q.RecoverJobSucceeded(ctx, RecoverJobSucceededParams{
			ID:         id,
			Checkpoint: resolvedCheckpoint,
			UpdatedAt:  ts,
			Attempts:   int32(attempt),
		})
		if err != nil {
			return Job{}, fmt.Errorf("recovering job %q as succeeded: %w", id, err)
		}
		return row, nil
	})
}

// RecoverCancelled atomically commits an optional reconciled checkpoint and transitions
// an interrupted RUNNING job at attempt to CANCELLED.
func (r *JobRepository) RecoverCancelled(ctx context.Context, id string, attempt int, checkpoint json.RawMessage, errMsg *string, now time.Time) (*domain.Job, error) {
	cleanErrPtr := sanitizeJobErrorPtr(errMsg)
	return r.runTerminalRecoveryTx(ctx, id, attempt, checkpoint, now, func(q *Queries, _ Job, resolvedCheckpoint []byte, ts time.Time) (Job, error) {
		row, err := q.RecoverJobCancelled(ctx, RecoverJobCancelledParams{
			ID:         id,
			Checkpoint: resolvedCheckpoint,
			UpdatedAt:  ts,
			Attempts:   int32(attempt),
			LastError:  cleanErrPtr,
		})
		if err != nil {
			return Job{}, fmt.Errorf("recovering job %q as cancelled: %w", id, err)
		}
		return row, nil
	})
}

// RecoverFailed atomically commits an optional reconciled checkpoint and transitions
// an interrupted RUNNING job at attempt to FAILED (or CANCELLED if cancel_requested is true).
func (r *JobRepository) RecoverFailed(ctx context.Context, id string, attempt int, checkpoint json.RawMessage, errMsg string, now time.Time) (*domain.Job, error) {
	errPtr := sanitizeJobError(errMsg)
	return r.runTerminalRecoveryTx(ctx, id, attempt, checkpoint, now, func(q *Queries, current Job, resolvedCheckpoint []byte, ts time.Time) (Job, error) {
		if current.CancelRequested {
			row, err := q.RecoverJobCancelled(ctx, RecoverJobCancelledParams{
				ID:         id,
				Checkpoint: resolvedCheckpoint,
				UpdatedAt:  ts,
				Attempts:   int32(attempt),
				LastError:  errPtr,
			})
			if err != nil {
				return Job{}, fmt.Errorf("recovering cancelled job %q: %w", id, err)
			}
			return row, nil
		}
		row, err := q.RecoverJobFailed(ctx, RecoverJobFailedParams{
			ID:         id,
			Checkpoint: resolvedCheckpoint,
			LastError:  errPtr,
			UpdatedAt:  ts,
			Attempts:   int32(attempt),
		})
		if err != nil {
			return Job{}, fmt.Errorf("recovering job %q as failed: %w", id, err)
		}
		return row, nil
	})
}

// HasFailedEventDeliverySince reports whether a terminal FAILED EVENT_DELIVERY job exists
// for (subscriberID, publishedSequence) updated at or after since.
func (r *JobRepository) HasFailedEventDeliverySince(ctx context.Context, subscriberID string, publishedSequence int64, since time.Time) (bool, error) {
	if strings.TrimSpace(subscriberID) == "" {
		return false, domain.ErrEmptySubscriberID
	}
	if publishedSequence <= 0 {
		return false, domain.ErrInvalidPublishedSeq
	}
	return r.q.HasFailedEventDeliveryJobSince(ctx, HasFailedEventDeliveryJobSinceParams{
		SubscriberID:      subscriberID,
		PublishedSequence: publishedSequence,
		Since:             since.UTC(),
	})
}
