# Database Maintenance (`tobiten-cli db`)

Tobiten provides offline database maintenance commands in `tobiten-cli` for
creating verified custom-format zstd backups and restoring them into a fresh
PostgreSQL 18+ target database.

Cross-major PostgreSQL cluster upgrades and rollback (`tobiten-cli db upgrade`)
are tracked separately.

## Requirements

- PostgreSQL 18 or later.
- Compatible `pg_dump` and `pg_restore` binaries with native `zstd` support,
  discovered via `TOBITEN_PG_BIN`, standard platform PostgreSQL 18 locations,
  or `PATH`.
- In `local` storage mode, run `tobiten-cli` as a non-root user.
- Stop `tobitend` and **all** database writers before running maintenance.

## Ownership and Safety Guarantees

- Offline maintenance acquires the same local data-directory lock (in local
  mode) and PostgreSQL session advisory lock (`0x746f626974656e64`) as
  `tobitend`, without starting HTTP handlers, background workers, or schema
  migrations.
- Maintenance refuses to proceed if another daemon, maintenance process, or
  active client connection is present, without terminating existing sessions.
- If ownership is lost mid-operation, the active child process is cancelled.
- `db dump` refuses to initialize a missing local cluster.
- `db dump` publishes completed archives atomically without overwriting any
  existing file or symlink. Default backup directories are created with mode
  `0700` and dump files with mode `0600`. Partial files are removed on error
  or cancellation.
- Credentials are never placed in child `pg_dump` or `pg_restore` arguments.
  Passwords are passed through a temporary `0600` `pgpass` file that is removed
  when the command finishes, and errors are redacted.
- `tobiten-cli` never edits `.env` or other operator-managed configuration.

## `tobiten-cli db dump`

Dump a quiesced database to `${TOBITEN_DATA_DIR}/backups/tobiten-<timestamp>.dump`
(or an explicit `--output` path):

```sh
tobiten-cli db dump
tobiten-cli db dump --data-dir /srv/tobiten --output /backups/tobiten-pre-cutover.dump
```

The command produces a PostgreSQL custom-format archive compressed with native
`zstd` and verifies it with `pg_restore --list` before publishing.

You can inspect an archive manually at any time:

```sh
pg_restore --list /backups/tobiten-pre-cutover.dump
```

## `tobiten-cli db restore`

Restore a trusted archive into a **fresh, empty** PostgreSQL 18+ target
database:

```sh
tobiten-cli db restore \
  --file /backups/tobiten-pre-cutover.dump \
  --target postgres://tobiten@db.example.com:5432/tobiten?sslmode=require
```

To avoid placing credentials in command-line arguments or shell history, set
`TOBITEN_RESTORE_TARGET_URL` instead of `--target` (or pair `--target` without
a password with a `~/.pgpass` file):

```sh
export TOBITEN_RESTORE_TARGET_URL='postgres://tobiten:<password>@db.example.com:5432/tobiten?sslmode=require'
tobiten-cli db restore --file /backups/tobiten-pre-cutover.dump
```

`db restore` runs with `--exit-on-error` and `--single-transaction`, so a
corrupt archive or interrupted restore rolls back cleanly and never reports
success. It rejects template databases, non-empty databases, the configured
source database, and targets with active client connections.

## Local-to-Hosted Cutover Runbook

Keep `tobitend` and all writers stopped from before the dump until after the
target starts and cutover is complete.

1. Stop `tobitend` and any other writers connected to the source database.
2. Create a verified dump of the quiesced source:
   ```sh
   tobiten-cli db dump
   ```
3. Confirm the archive contents:
   ```sh
   pg_restore --list ./data/backups/tobiten-<timestamp>.dump
   ```
4. Provision a fresh, empty PostgreSQL 18+ target database.
5. Restore into the fresh target (source remains untouched):
   ```sh
   tobiten-cli db restore --file ./data/backups/tobiten-<timestamp>.dump --target <hosted-database-url>
   ```
6. Manually update your configuration (for example `.env`, container environment,
   or service unit):
   - Set `TOBITEN_STORAGE_MODE=postgres`.
   - Set `TOBITEN_DATABASE_URL=<hosted-database-url>`.
7. Start `tobitend` and verify the catalogue, users, labels, digests, and event
   subscriptions before retiring the original source database.

## Failure Recovery

- **Locked or active connections:** Stop `tobitend` or other clients and retry.
  Tobiten does not terminate other sessions automatically.
- **Output file already exists:** Choose a new `--output` path or move the
  existing archive aside.
- **Non-empty restore target:** Provision a fresh empty database. Do not point
  `db restore` at the active source database.
- **Corrupt archive or interruption:** Restore rolls back its single
  transaction; verify the target is empty and retry with a verified archive.
  The original source database remains untouched throughout.
