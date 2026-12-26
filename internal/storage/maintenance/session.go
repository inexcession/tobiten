package maintenance

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/inexcession/tobiten/internal/config"
	"github.com/inexcession/tobiten/internal/storage/embedded"
)

// DaemonLockID is the exact session advisory lock key used by cmd/tobitend/startup.go
// ("tobitend" in ASCII hex) so offline maintenance and the daemon are mutually exclusive.
const DaemonLockID int64 = 0x746f626974656e64

const (
	defaultConnectTimeout       = 30 * time.Second
	defaultMonitorInterval      = 500 * time.Millisecond
	defaultCloseTimeout         = 15 * time.Second
	defaultCleanupRetryInterval = 250 * time.Millisecond
	maxCleanupRetryInterval     = time.Second
	minServerVersionNum         = 180000

	checkOwnershipSQL = `SELECT EXISTS (
		SELECT 1
		FROM pg_locks
		WHERE pid = pg_backend_pid()
		  AND locktype = 'advisory'
		  AND granted
		  AND classid = $1::oid
		  AND objid = $2::oid
		  AND objsubid = 1
	)`

	countOtherSessionsSQL = `SELECT COUNT(*)
		FROM pg_stat_activity
		WHERE datname = current_database()
		  AND pid <> pg_backend_pid()
		  AND backend_type = 'client backend'`

	// checkTargetNotEmptySQL rejects any user-created schema, extension beyond the
	// supported baseline (plpgsql, pg_trgm), relation, routine, type (including
	// range, multirange, domain, enum, composite, and base types), collation,
	// operator, operator class/family, text search object, conversion, large object,
	// event trigger, publication, or foreign server/wrapper.
	checkTargetNotEmptySQL = `SELECT EXISTS (
		SELECT 1 FROM pg_namespace n
		WHERE n.nspname NOT IN ('public', 'information_schema')
		  AND n.nspname NOT LIKE 'pg\_%' ESCAPE '\'
	)
	OR EXISTS (
		SELECT 1 FROM pg_extension e
		WHERE e.extname NOT IN ('plpgsql', 'pg_trgm')
	)
	OR EXISTS (
		SELECT 1 FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_class'::regclass
		        AND d.objid = c.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_proc p
		JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_proc'::regclass
		        AND d.objid = p.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_type t
		JOIN pg_namespace n ON n.oid = t.typnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_type'::regclass
		        AND d.objid = t.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_collation co
		JOIN pg_namespace n ON n.oid = co.collnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_collation'::regclass
		        AND d.objid = co.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_operator o
		JOIN pg_namespace n ON n.oid = o.oprnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_operator'::regclass
		        AND d.objid = o.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_opclass oc
		JOIN pg_namespace n ON n.oid = oc.opcnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_opclass'::regclass
		        AND d.objid = oc.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_opfamily ofm
		JOIN pg_namespace n ON n.oid = ofm.opfnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_opfamily'::regclass
		        AND d.objid = ofm.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_ts_config tc
		JOIN pg_namespace n ON n.oid = tc.cfgnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_ts_config'::regclass
		        AND d.objid = tc.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_ts_dict td
		JOIN pg_namespace n ON n.oid = td.dictnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_ts_dict'::regclass
		        AND d.objid = td.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_ts_parser tp
		JOIN pg_namespace n ON n.oid = tp.prsnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_ts_parser'::regclass
		        AND d.objid = tp.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_ts_template tt
		JOIN pg_namespace n ON n.oid = tt.tmplnamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_ts_template'::regclass
		        AND d.objid = tt.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_conversion cv
		JOIN pg_namespace n ON n.oid = cv.connamespace
		WHERE n.nspname = 'public'
		  AND NOT EXISTS (
		      SELECT 1 FROM pg_depend d
		      WHERE d.classid = 'pg_conversion'::regclass
		        AND d.objid = cv.oid
		        AND d.deptype = 'e'
		  )
	)
	OR EXISTS (
		SELECT 1 FROM pg_largeobject_metadata
	)
	OR EXISTS (
		SELECT 1 FROM pg_event_trigger
	)
	OR EXISTS (
		SELECT 1 FROM pg_publication
	)
	OR EXISTS (
		SELECT 1 FROM pg_foreign_server fs
		WHERE NOT EXISTS (
		    SELECT 1 FROM pg_depend d
		    WHERE d.classid = 'pg_foreign_server'::regclass
		      AND d.objid = fs.oid
		      AND d.deptype = 'e'
		)
	)
	OR EXISTS (
		SELECT 1 FROM pg_foreign_data_wrapper fdw
		WHERE NOT EXISTS (
		    SELECT 1 FROM pg_depend d
		    WHERE d.classid = 'pg_foreign_data_wrapper'::regclass
		      AND d.objid = fdw.oid
		      AND d.deptype = 'e'
		)
	)`
)

// Sentinel errors returned by offline maintenance operations.
var (
	ErrDatabaseLocked           = errors.New("another tobitend or maintenance process already owns this database; stop it before retrying")
	ErrActiveConnections        = errors.New("other active database connections exist; stop all writers and clients before running maintenance")
	ErrOwnershipLost            = errors.New("database ownership lost during maintenance operation")
	ErrCleanupFailed            = errors.New("failed to stop PostgreSQL cleanly; ownership retained")
	ErrUnsupportedServerVersion = errors.New("PostgreSQL 18 or later is required")
	ErrWrongTarget              = errors.New("invalid restore target database")
	ErrTargetNotEmpty           = errors.New("restore target database is not empty; restore requires a fresh target database")
	ErrBackupExists             = errors.New("backup output file already exists")
	ErrArchiveInvalid           = errors.New("backup archive is invalid or unreadable")
	ErrArchiveIntegrity         = fmt.Errorf("%w: integrity verification failed", ErrArchiveInvalid)
)

// LocalPostgres abstracts the embedded PostgreSQL supervisor for local maintenance sessions.
type LocalPostgres interface {
	Start(context.Context) error
	Stop(context.Context) error
	Running() bool
	DatabaseURL() string
	BinDir() string
}

// SessionOptions configures how an exclusive maintenance session is opened.
type SessionOptions struct {
	Logger                 *slog.Logger
	RequireExistingCluster bool
	MonitorInterval        time.Duration
	ConnectTimeout         time.Duration
	CleanupMaxAttempts     int
	CleanupRetryInterval   time.Duration
	CleanupAttemptTimeout  time.Duration
	// OverrideURL connects directly to the specified database URL instead of using
	// cfg.StorageMode / cfg.DatabaseURL (used by restore --target).
	OverrideURL          string
	LocalPostgresFactory func(embedded.Options) (LocalPostgres, error)
}

// Session holds exclusive maintenance ownership of a local or hosted PostgreSQL
// database without HTTP handlers, background workers, or implicit migrations.
type Session struct {
	cfg                   *config.Config
	connURL               string
	pinned                *PinnedEndpoint
	safeTarget            string
	dbName                string
	secrets               []string
	isLocal               bool
	binDir                string
	serverMajor           int
	monitorInterval       time.Duration
	cleanupMaxAttempts    int
	cleanupRetryInterval  time.Duration
	cleanupAttemptTimeout time.Duration
	logger                *slog.Logger

	ownerMu sync.Mutex
	owner   *pgx.Conn
	local   LocalPostgres
	closed  bool
}

func defaultLocalPostgresFactory(opts embedded.Options) (LocalPostgres, error) {
	return embedded.New(opts)
}

// OpenSession opens an exclusive offline maintenance session and acquires DaemonLockID.
func OpenSession(ctx context.Context, cfg *config.Config, opts SessionOptions) (*Session, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg == nil {
		return nil, errors.New("configuration is required")
	}

	resolved := *cfg
	if opts.OverrideURL == "" {
		if err := resolved.Validate(); err != nil {
			return nil, fmt.Errorf("invalid configuration: %s", RedactSecrets(err.Error(), resolved.DatabaseURL))
		}
	}

	timeout := opts.ConnectTimeout
	if timeout <= 0 {
		timeout = defaultConnectTimeout
	}
	opCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	interval := opts.MonitorInterval
	if interval <= 0 {
		interval = defaultMonitorInterval
	}
	retryInterval := opts.CleanupRetryInterval
	if retryInterval <= 0 {
		retryInterval = defaultCleanupRetryInterval
	}
	attemptTimeout := opts.CleanupAttemptTimeout
	if attemptTimeout <= 0 {
		attemptTimeout = defaultCloseTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	s := &Session{
		cfg:                   &resolved,
		monitorInterval:       interval,
		cleanupMaxAttempts:    opts.CleanupMaxAttempts,
		cleanupRetryInterval:  retryInterval,
		cleanupAttemptTimeout: attemptTimeout,
		logger:                logger,
	}

	if err := s.open(opCtx, opts); err != nil {
		if cleanupErr := s.FinishCleanup(); cleanupErr != nil {
			// Retain the active cleanup owner so the caller cannot drop a live child handle.
			return s, errors.Join(err, cleanupErr)
		}
		return nil, err
	}
	return s, nil
}

func (s *Session) open(ctx context.Context, opts SessionOptions) error {
	switch {
	case opts.OverrideURL != "":
		s.connURL = opts.OverrideURL
		s.isLocal = false
	case s.cfg.StorageMode == "local":
		canonicalDataDir, err := embedded.CanonicalPath(s.cfg.DataDir)
		if err != nil {
			return fmt.Errorf("resolving data directory: %w", err)
		}
		s.cfg.SetResolvedDataDir(canonicalDataDir)
		factory := opts.LocalPostgresFactory
		if factory == nil {
			factory = defaultLocalPostgresFactory
		}
		local, err := factory(embedded.Options{
			DataDir:                s.cfg.PostgresDir,
			BinDir:                 s.cfg.PgBin,
			Logger:                 s.logger,
			RequireExistingCluster: opts.RequireExistingCluster,
		})
		if err != nil {
			return fmt.Errorf("configuring local postgresql supervisor: %w", err)
		}
		s.local = local
		if err := s.local.Start(ctx); err != nil {
			return err
		}
		s.connURL = s.local.DatabaseURL()
		s.binDir = s.local.BinDir()
		s.isLocal = true
	default:
		s.connURL = s.cfg.DatabaseURL
		s.isLocal = false
	}

	s.secrets = extractSecrets(s.connURL)
	s.safeTarget = TargetDescription(s.connURL)

	_, explicitDB, err := validateSingleEndpointURL(s.connURL)
	if err != nil {
		return fmt.Errorf("invalid database connection configuration: %s", RedactSecrets(err.Error(), s.secrets...))
	}

	connCfg, err := pgx.ParseConfig(s.connURL)
	if err != nil {
		return fmt.Errorf("invalid database connection configuration: %s", RedactSecrets(err.Error(), s.secrets...))
	}
	connCfg.Database = explicitDB

	owner, err := pgx.ConnectConfig(ctx, connCfg)
	if err != nil {
		return fmt.Errorf("could not connect to PostgreSQL (%s): %s", s.safeTarget, RedactSecrets(err.Error(), s.secrets...))
	}
	s.owner = owner

	var actualDB string
	if err := s.owner.QueryRow(ctx, "SELECT current_database()").Scan(&actualDB); err != nil {
		return fmt.Errorf("failed to verify connected database: %s", RedactSecrets(err.Error(), s.secrets...))
	}
	if actualDB != explicitDB {
		return fmt.Errorf("connected database %q does not match requested database %q", actualDB, explicitDB)
	}
	s.dbName = actualDB
	connectedCfg := s.owner.Config()
	rawConn := s.owner.PgConn().Conn()
	peerIP, peerPort := peerTCPAddress(rawConn.RemoteAddr())
	_, negotiatedTLS := rawConn.(*tls.Conn)
	effectiveParams, secErr := captureEffectiveSecurityParams(s.connURL, peerIP != "", negotiatedTLS)
	if secErr != nil {
		return fmt.Errorf("invalid connection security policy: %s", RedactSecrets(secErr.Error(), s.secrets...))
	}
	pinnedPort := connectedCfg.Port
	if peerPort > 0 {
		pinnedPort = peerPort
	}
	s.pinned = &PinnedEndpoint{
		Host:            connectedCfg.Host,
		HostAddr:        peerIP,
		Port:            pinnedPort,
		Database:        actualDB,
		User:            connectedCfg.User,
		Password:        connectedCfg.Password,
		EffectiveParams: effectiveParams,
	}
	if connectedCfg.Password != "" {
		s.secrets = appendSecret(s.secrets, connectedCfg.Password)
	}

	var versionNum int
	if err := s.owner.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&versionNum); err != nil {
		return fmt.Errorf("failed to query PostgreSQL server version: %s", RedactSecrets(err.Error(), s.secrets...))
	}
	if versionNum < minServerVersionNum {
		return fmt.Errorf("%w (got server_version_num %d)", ErrUnsupportedServerVersion, versionNum)
	}
	s.serverMajor = versionNum / 10000

	var owned bool
	if err := s.owner.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", DaemonLockID).Scan(&owned); err != nil {
		return fmt.Errorf("failed to acquire maintenance advisory lock: %s", RedactSecrets(err.Error(), s.secrets...))
	}
	if !owned {
		return ErrDatabaseLocked
	}
	return nil
}

// CheckNoOtherConnections refuses maintenance if any other client backend is
// connected to the current database, without terminating other sessions.
func (s *Session) CheckNoOtherConnections(ctx context.Context) error {
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	if s.owner == nil || s.closed {
		return ErrOwnershipLost
	}
	var count int
	if err := s.owner.QueryRow(ctx, countOtherSessionsSQL).Scan(&count); err != nil {
		return fmt.Errorf("failed to inspect active database connections: %s", RedactSecrets(err.Error(), s.secrets...))
	}
	if count > 0 {
		return fmt.Errorf("%w (%d other session(s) connected to %s)", ErrActiveConnections, count, s.safeTarget)
	}
	return nil
}

// CheckFreshTarget verifies that the target database is safe and empty for a fresh restore.
func (s *Session) CheckFreshTarget(ctx context.Context) error {
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	if s.owner == nil || s.closed {
		return ErrOwnershipLost
	}
	var dbName string
	if err := s.owner.QueryRow(ctx, "SELECT current_database()").Scan(&dbName); err != nil {
		return fmt.Errorf("failed to query target database name: %s", RedactSecrets(err.Error(), s.secrets...))
	}
	if dbName == "template0" || dbName == "template1" {
		return fmt.Errorf("%w: refusing to restore into template database %q", ErrWrongTarget, dbName)
	}
	var notEmpty bool
	if err := s.owner.QueryRow(ctx, checkTargetNotEmptySQL).Scan(&notEmpty); err != nil {
		return fmt.Errorf("failed to verify target database emptiness: %s", RedactSecrets(err.Error(), s.secrets...))
	}
	if notEmpty {
		return fmt.Errorf("%w: %s", ErrTargetNotEmpty, s.safeTarget)
	}
	return nil
}

// VerifyOwnership synchronously verifies that the dedicated owner session is
// still open and holds DaemonLockID.
func (s *Session) VerifyOwnership(ctx context.Context) error {
	if s == nil {
		return ErrOwnershipLost
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.verifyOwnershipOnce(ctx); err != nil {
		return fmt.Errorf("%w: %s", ErrOwnershipLost, RedactSecrets(err.Error(), s.secrets...))
	}
	return nil
}

// RunWithOwnership runs fn while synchronously verifying ownership before work
// starts, continuously monitoring ownership during work (cancelling opCtx on
// loss), and synchronously verifying ownership before reporting success.
func (s *Session) RunWithOwnership(parentCtx context.Context, fn func(opCtx context.Context) error) error {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if err := s.VerifyOwnership(parentCtx); err != nil {
		return err
	}

	opCtx, cancelOp := context.WithCancelCause(parentCtx)
	defer cancelOp(nil)

	monCtx, stopMon := context.WithCancel(parentCtx)
	done := make(chan struct{})
	go s.monitorOwnership(monCtx, cancelOp, done)

	err := fn(opCtx)

	stopMon()
	<-done

	if cause := context.Cause(opCtx); errors.Is(cause, ErrOwnershipLost) {
		return cause
	}
	if err != nil {
		return err
	}
	if parentCtx.Err() != nil {
		if cause := context.Cause(parentCtx); cause != nil {
			return cause
		}
		return parentCtx.Err()
	}
	return s.VerifyOwnership(parentCtx)
}

func (s *Session) monitorOwnership(ctx context.Context, cancelOp context.CancelCauseFunc, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(s.monitorInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.verifyOwnershipOnce(ctx); err != nil {
				if ctx.Err() == nil {
					cancelOp(fmt.Errorf("%w: %s", ErrOwnershipLost, RedactSecrets(err.Error(), s.secrets...)))
				}
				return
			}
		}
	}
}

func (s *Session) verifyOwnershipOnce(ctx context.Context) error {
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	if s.owner == nil || s.closed {
		return errors.New("ownership session closed")
	}

	checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	classID := int64(uint32(DaemonLockID >> 32))
	objID := int64(uint32(DaemonLockID & 0xffffffff))
	var stillOwned bool
	if err := s.owner.QueryRow(checkCtx, checkOwnershipSQL, classID, objID).Scan(&stillOwned); err != nil {
		return fmt.Errorf("ownership connection lost: %w", err)
	}
	if !stillOwned {
		return errors.New("session advisory lock is no longer held")
	}
	return nil
}

// Close performs a single attempt to stop any supervised local PostgreSQL
// subprocess and close the owner connection. If Stop fails, ownership is retained.
func (s *Session) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	if s.closed {
		return nil
	}

	// Keep the owner connection alive if stopping the supervised local process fails,
	// mirroring cmd/tobitend/startup.go ownership cleanup discipline.
	if s.local != nil && s.local.Running() {
		if err := s.local.Stop(ctx); err != nil {
			return fmt.Errorf("%w: %s", ErrCleanupFailed, RedactSecrets(err.Error(), s.secrets...))
		}
	}

	var closeErr error
	if s.owner != nil {
		if err := s.owner.Close(ctx); err != nil {
			closeErr = fmt.Errorf("closing ownership connection: %s", RedactSecrets(err.Error(), s.secrets...))
		}
		s.owner = nil
	}
	s.closed = true
	s.secrets = nil
	return closeErr
}

// NeedsCleanup reports whether this session still owns a live local subprocess
// or unclosed owner connection requiring cleanup.
func (s *Session) NeedsCleanup() bool {
	if s == nil {
		return false
	}
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	if s.closed {
		return false
	}
	if s.local != nil && s.local.Running() {
		return true
	}
	return s.owner != nil
}

// FinishCleanup mirrors daemon finishCleanup discipline with bounded per-attempt
// Stop calls independent of caller cancellation. When CleanupMaxAttempts <= 0
// (the production default), it retries until shutdown is confirmed so the CLI
// cannot exit while a child is unaccounted for. When CleanupMaxAttempts > 0 is
// explicitly set and exhausted, ownership remains retained and ErrCleanupFailed
// is returned so the caller can continue retrying via FinishCleanup.
func (s *Session) FinishCleanup() error {
	if s == nil {
		return nil
	}
	maxAttempts := s.cleanupMaxAttempts
	attemptTimeout := s.cleanupAttemptTimeout
	if attemptTimeout <= 0 {
		attemptTimeout = defaultCloseTimeout
	}
	retryInterval := s.cleanupRetryInterval
	if retryInterval <= 0 {
		retryInterval = defaultCleanupRetryInterval
	}

	var lastErr error
	failed := false
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(context.Background(), attemptTimeout)
		err := s.Close(attemptCtx)
		cancel()
		if err == nil {
			if failed && s.logger != nil {
				s.logger.Info("PostgreSQL cleanup completed", slog.Int("attempt", attempt))
			}
			return nil
		}
		lastErr = err
		if !failed || maxAttempts > 0 {
			if s.logger != nil {
				s.logger.Error("PostgreSQL cleanup failed; retaining ownership and retrying",
					slog.Int("attempt", attempt),
					slog.Int("max_attempts", maxAttempts),
					slog.String("error", RedactSecrets(err.Error(), s.secrets...)),
				)
			}
		}
		failed = true
		if maxAttempts > 0 && attempt >= maxAttempts {
			return lastErr
		}
		delay := retryInterval * time.Duration(attempt)
		if delay > maxCleanupRetryInterval {
			delay = maxCleanupRetryInterval
		}
		time.Sleep(delay)
	}
}

// Pinned returns a copy of the verified owner endpoint for binding child tools.
func (s *Session) Pinned() *PinnedEndpoint {
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	if s.pinned == nil {
		return nil
	}
	cp := *s.pinned
	if s.pinned.EffectiveParams != nil {
		cp.EffectiveParams = make(map[string]string, len(s.pinned.EffectiveParams))
		for k, v := range s.pinned.EffectiveParams {
			cp.EffectiveParams[k] = v
		}
	}
	return &cp
}

// OwnerPID returns the PostgreSQL backend PID holding DaemonLockID, or 0 if unavailable.
func (s *Session) OwnerPID() uint32 {
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	if s.owner == nil {
		return 0
	}
	return s.owner.PgConn().PID()
}

// ConnURL returns the connection URL for the owned session.
func (s *Session) ConnURL() string { return s.connURL }

// SafeTarget returns the credential-free target description.
func (s *Session) SafeTarget() string { return s.safeTarget }

// DatabaseName returns the connected database name.
func (s *Session) DatabaseName() string { return s.dbName }

// BinDir returns the discovered PostgreSQL binary directory (for local mode).
func (s *Session) BinDir() string { return s.binDir }

// ServerMajor returns the connected PostgreSQL server major version.
func (s *Session) ServerMajor() int { return s.serverMajor }

// IsLocal reports whether the session owns an embedded local PostgreSQL subprocess.
func (s *Session) IsLocal() bool { return s.isLocal }
