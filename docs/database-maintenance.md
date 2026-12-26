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
- Ownership is verified synchronously before work starts, continuously during
  child execution (cancelling the child on loss), immediately before dump
  publication, and before reporting success.
- Cleanup of a supervised local PostgreSQL subprocess uses bounded per-attempt
  timeouts independent of caller cancellation and retries until shutdown is
  confirmed so the CLI does not exit while a child process is unaccounted for.
  Ownership is released only after confirmed shutdown.
- `db dump` refuses to initialize a missing local cluster.
- `db dump` publishes the archive and its companion `<archive>.sha256` checksum
  file using two separate no-overwrite hard links (it removes the archive if
  publishing the sidecar fails). Only a complete verified `.dump` +
  `.dump.sha256` pair is usable. Default backup directories are created with
  mode `0700` and output files with mode `0600`. Partial files are removed on
  error or cancellation.
- `db restore` requires the companion `<archive>.sha256` file, stages a
  private `0700`/`0600` verified snapshot of the exact bytes being restored,
  and rejects any checksum mismatch before touching the target database.
- Both commands require an explicit single-endpoint database name independent
  of ambient `PG*` environment variables and reject ambiguous routing options
  such as multi-host URLs, `target_session_attrs`, `load_balance_hosts`, or
  `service`/`servicefile`.
- Credentials are never placed in child `pg_dump` or `pg_restore` arguments.
  Passwords are passed through a temporary `0600` `pgpass` file that is removed
  when the command finishes, and errors are redacted.
- `tobiten-cli` never edits `.env` or other operator-managed configuration.

## `tobiten-cli db dump`

Dump a quiesced database to
`${TOBITEN_DATA_DIR}/backups/tobiten-<timestamp>.dump` (with a companion
`.dump.sha256` file), or specify an explicit `--output` path:

```sh
tobiten-cli db dump
tobiten-cli db dump --data-dir '/srv/tobiten' --output '/backups/tobiten-pre-cutover.dump'
```

The command produces a native PostgreSQL custom-format archive compressed with
`zstd`, verifies it with `pg_restore --list`, writes a `sha256sum`-compatible
companion digest file, and publishes both without overwrite.

Keep both the `.dump` file and its `.dump.sha256` file together whenever you
copy, move, or archive backups. You can inspect and verify them manually:

```sh
pg_restore --list '/backups/tobiten-pre-cutover.dump'
(cd '/backups' && sha256sum -c 'tobiten-pre-cutover.dump.sha256')
```

On macOS without `sha256sum`, use:

```sh
(cd '/backups' && shasum -a 256 -c 'tobiten-pre-cutover.dump.sha256')
```

## `tobiten-cli db restore`

Restore a trusted archive (with its companion `.sha256` sidecar in the same
directory) into a **fresh, empty** PostgreSQL 18+ target database:

```sh
tobiten-cli db restore \
  --file '/backups/tobiten-pre-cutover.dump' \
  --target 'postgres://tobiten@db.example.com:5432/tobiten?sslmode=require'
```

To avoid placing credentials in command-line arguments or shell history, set
`TOBITEN_RESTORE_TARGET_URL` instead of `--target` (or pair `--target` without
a password with a `~/.pgpass` file):

```sh
export TOBITEN_RESTORE_TARGET_URL='postgres://tobiten:<password>@db.example.com:5432/tobiten?sslmode=require'
tobiten-cli db restore --file '/backups/tobiten-pre-cutover.dump'
```

`db restore` runs with `--exit-on-error` and `--single-transaction`, so errors
detected by `pg_restore` (or interruptions) roll back the transaction and never
report success. Whole-file byte changes are detected before `pg_restore` runs
by verifying the companion `.sha256` checksum into a private staged snapshot.

The fresh-target check requires an empty target database with no user-created
schemas, relations, routines, types (including range, multirange, domain, enum,
composite, and base types), collations, operators, operator classes/families,
text search objects, conversions, large objects, event triggers, publications,
or foreign servers/wrappers. Only the built-in `plpgsql` extension and the
baseline `pg_trgm` extension required by Tobiten's initial migration are
accepted on an otherwise empty target database.

## Local-to-Hosted Cutover Runbook

Keep `tobitend` and all writers stopped from before the dump until after the
target starts and cutover is complete.

1. Stop `tobitend` and any other writers connected to the source database.
2. Create a verified dump and companion checksum of the quiesced source:
   ```sh
   tobiten-cli db dump
   ```
3. Confirm the archive contents and checksum (replace `<timestamp>` with the
   printed filename):
   ```sh
   pg_restore --list './data/backups/tobiten-<timestamp>.dump'
   (cd './data/backups' && sha256sum -c 'tobiten-<timestamp>.dump.sha256')
   ```
4. Provision a fresh, empty PostgreSQL 18+ target database.
5. Restore into the fresh target (source remains untouched):
   ```sh
   tobiten-cli db restore \
     --file './data/backups/tobiten-<timestamp>.dump' \
     --target '<hosted-database-url>'
   ```
6. Manually update your configuration (for example `.env`, container environment,
   or service unit):
   - Set `TOBITEN_STORAGE_MODE=postgres`.
   - Set `TOBITEN_DATABASE_URL='<hosted-database-url>'`.
7. Start `tobitend` and verify the catalogue, users, labels, digests, and event
   subscriptions before retiring the original source database.

## Failure Recovery

- **Checksum missing or mismatch:** Locate the unmodified `.dump` and its
  matching `.dump.sha256` file, or take a new dump from the stopped source.
- **Locked or active connections:** Stop `tobitend` or other clients and retry.
  Tobiten does not terminate other sessions automatically.
- **Output file or checksum already exists:** Choose a new `--output` path or
  move the existing archive and checksum aside.
- **Non-empty restore target:** Provision a fresh empty database. Do not point
  `db restore` at the active source database.
- **Corrupt archive or interruption:** Restore rolls back its single
  transaction; verify the target is empty and retry with a verified archive.
  The original source database remains untouched throughout.
- **Incomplete dump pair (missing `.sha256` after crash):** Treat a `.dump`
  without its matching `.dump.sha256` as unusable. Move it aside or take a fresh
  dump before attempting restore.
- **Local cleanup failure:** `tobiten-cli` retains ownership and retries bounded
  shutdown attempts until the local PostgreSQL subprocess confirms exit. If you
  force-kill the CLI during cleanup, confirm no leftover PostgreSQL process owns
  the data directory before retrying.
