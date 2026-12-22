# Local / Bare-Metal Quickstart

This guide walks a first-time operator from a clean `tobitend` binary to a
verified first-admin account, an indexed CBZ library, and a readable comic page
using Tobiten's supervised local PostgreSQL 18 mode.

For client compatibility details and known reader-app limits, see the
[Client Support Matrix](client-support-matrix.md).

## Prerequisites

- **Built `tobitend` binary** (for example `make build` or `go build -o bin/tobitend ./cmd/tobitend`).
- **PostgreSQL 18 server binaries** (`pg_ctl`, `initdb`, and `postgres`).
  Local storage mode (`TOBITEN_STORAGE_MODE=local`, the default) pins **major version 18** exactly.
  Auto-discovery checks, in order:
  1. `--pg-bin` flag or `TOBITEN_PG_BIN` environment variable
  2. MacPorts default: `/opt/local/lib/postgresql18/bin`
  3. Homebrew (Apple Silicon): `/opt/homebrew/opt/postgresql@18/bin`
  4. Homebrew (Intel): `/usr/local/opt/postgresql@18/bin`
  5. Debian/Ubuntu: `/usr/lib/postgresql/18/bin`
  6. `pg_ctl` on `PATH`
- **A disposable CBZ directory** at an absolute path that does not overlap
  `TOBITEN_DATA_DIR`, `TOBITEN_COVERS_DIR`, or `TOBITEN_CACHE_DIR`.
- **`curl` and `jq`** (or equivalent HTTP/JSON tools) for the examples below.

## 1. Prepare a clean configuration

Pick a clean local data directory, matching listen host/port and base URL, and
a disposable CBZ folder:

```sh
export TOBITEN_BIN="./bin/tobitend"
export TOBITEN_DATA_DIR="/absolute/path/to/tobiten-data"
export TOBITEN_LIBRARY_ROOT="/absolute/path/to/disposable-cbz-library"
export TOBITEN_PG_BIN="/opt/local/lib/postgresql18/bin"   # example (MacPorts); adjust for your install
export TOBITEN_HOST="127.0.0.1"
export TOBITEN_PORT="8080"
export TOBITEN_BASE_URL="http://127.0.0.1:8080"

mkdir -p "$TOBITEN_DATA_DIR"
```

> **Note:** Keep `TOBITEN_BASE_URL` aligned with the listen address and port so
> logged setup links and generated absolute URLs point to the running server.
> See [`.env.example`](../.env.example) for all supported settings.

## 2. Start `tobitend` and check `/healthz`

Start the daemon in the background and capture its structured JSON stdout log
so you can read the one-time setup token:

```sh
"$TOBITEN_BIN" \
  --host "$TOBITEN_HOST" \
  --port "$TOBITEN_PORT" \
  --base-url "$TOBITEN_BASE_URL" \
  --data-dir "$TOBITEN_DATA_DIR" \
  --pg-bin "$TOBITEN_PG_BIN" \
  --log-format json \
  --log-level info \
  > "$TOBITEN_DATA_DIR/tobitend.log" 2>&1 &
TOBITEN_PID=$!
echo "tobitend PID: $TOBITEN_PID"
```

Wait for the unauthenticated liveness endpoint to return `200 OK` with body `ok`:

```sh
curl -fsS -i "$TOBITEN_BASE_URL/healthz"
```

Before login, routes such as `GET /` and `GET /api/v1/openapi.json` return
`401 Unauthorized`. That is expected and enforces the authentication boundary.

## 3. Create the first administrator

Tobiten supports two first-run bootstrap paths when zero users exist in the
database. Once the first user is created, setup is **permanently sealed**.

### Option A — Interactive one-time setup token (default)

On first launch against an empty database, `tobitend` logs a JSON warning line
containing the one-time token and setup URL:

```sh
grep 'First-run setup token generated' "$TOBITEN_DATA_DIR/tobitend.log"
```

Example log entry (token redacted):

```json
{"level":"WARN","msg":"First-run setup token generated","setup_token":"tb_setup_<REDACTED>","setup_api":"http://127.0.0.1:8080/api/v1/auth/setup","setup_method":"POST"}
```

Export your chosen credentials and token (replace placeholders; avoid committing
or sharing real secrets), then call `POST /api/v1/auth/setup`:

```sh
SETUP_TOKEN='<SETUP_TOKEN>'
ADMIN_USER='<ADMIN_USER>'
ADMIN_PASS='<ADMIN_PASS>'

curl -fsS -X POST "$TOBITEN_BASE_URL/api/v1/auth/setup" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n \
    --arg setup_token "$SETUP_TOKEN" \
    --arg username "$ADMIN_USER" \
    --arg password "$ADMIN_PASS" \
    '{setup_token: $setup_token, username: $username, password: $password}')"
```

Expected response: `201 Created`:

```json
{"user":{"id":"...","username":"<ADMIN_USER>"},"message":"initial admin created"}
```

You can confirm setup is permanently sealed by repeating the request; Tobiten
returns `403 Forbidden` with `{"error":"first-run setup is permanently sealed"}`.

### Option B — Environment-based bootstrap (optional)

To provision the initial admin automatically at startup instead of using a
setup token, supply **both** `TOBITEN_ADMIN_USER` and `TOBITEN_ADMIN_PASS` via
environment variables or your `.env` file (passed with `--env-file`).

> **Note:** `tobitend` accepts `--admin-user` as a CLI flag, but
> `TOBITEN_ADMIN_PASS` is **environment / `.env` only** (there is no
> `--admin-pass` flag) so passwords are not exposed on the process command line.

```sh
TOBITEN_ADMIN_USER='<ADMIN_USER>' TOBITEN_ADMIN_PASS='<ADMIN_PASS>' \
  "$TOBITEN_BIN" --host "$TOBITEN_HOST" --port "$TOBITEN_PORT" \
  --base-url "$TOBITEN_BASE_URL" --data-dir "$TOBITEN_DATA_DIR" \
  --pg-bin "$TOBITEN_PG_BIN"
```

If users already exist in the database, changing these variables does not modify
existing accounts.

## 4. Log in to the native API (cookie + CSRF)

Authenticate with `POST /api/v1/auth/login`. Tobiten sets the HttpOnly
`tobiten_session` cookie and returns a CSRF token in both the `X-CSRF-Token`
response header and the JSON `csrf_token` field. Save the cookie jar and CSRF
token for subsequent native mutations:

```sh
COOKIE_JAR="$TOBITEN_DATA_DIR/native.cookies"

CSRF_TOKEN="$(curl -fsS -c "$COOKIE_JAR" \
  -X POST "$TOBITEN_BASE_URL/api/v1/auth/login" \
  -H 'Content-Type: application/json' \
  -d "$(jq -n --arg username "$ADMIN_USER" --arg password "$ADMIN_PASS" \
    '{username: $username, password: $password}')" \
  | jq -r '.csrf_token')"
```

Every state-changing native API request (`POST`, `DELETE`, etc.) authenticated
with `tobiten_session` must include `-H "X-CSRF-Token: $CSRF_TOKEN"`. Omitting
or sending an invalid CSRF token returns `403 Forbidden` (`{"error":"invalid csrf token"}`).

## 5. Create a virtual library

Create a `virtual` library pointing to your absolute CBZ root directory:

```sh
LIBRARY_ID="$(curl -fsS -b "$COOKIE_JAR" \
  -X POST "$TOBITEN_BASE_URL/api/v1/libraries" \
  -H 'Content-Type: application/json' \
  -H "X-CSRF-Token: $CSRF_TOKEN" \
  -d "$(jq -n \
    --arg name 'Sample Library' \
    --arg root_path "$TOBITEN_LIBRARY_ROOT" \
    '{name: $name, mode: "virtual", root_path: $root_path}')" \
  | tee /dev/stderr \
  | jq -r '.id')"
echo "LIBRARY_ID=$LIBRARY_ID"
```

Expected response: `201 Created` with `"mode": "VIRTUAL"`, `"state": "ONLINE"`,
and the generated `"id"`.

## 6. Trigger a scan and poll until `SUCCEEDED`

Start an asynchronous library scan (`202 Accepted` returning `{"job_id": "..."}`):

```sh
JOB_ID="$(curl -fsS -b "$COOKIE_JAR" \
  -X POST "$TOBITEN_BASE_URL/api/v1/libraries/$LIBRARY_ID/scan" \
  -H "X-CSRF-Token: $CSRF_TOKEN" \
  | tee /dev/stderr \
  | jq -r '.job_id')"
echo "JOB_ID=$JOB_ID"
```

Poll `GET /api/v1/jobs/{job_id}` and inspect the `"state"` field (not
`"status"`) until it reaches `"SUCCEEDED"`:

```sh
while true; do
  JOB_JSON="$(curl -fsS -b "$COOKIE_JAR" "$TOBITEN_BASE_URL/api/v1/jobs/$JOB_ID")"
  STATE="$(printf '%s' "$JOB_JSON" | jq -r '.state')"
  printf '%s\n' "$JOB_JSON"
  case "$STATE" in
    SUCCEEDED) break ;;
    FAILED|CANCELED) echo "Scan ended in state: $STATE" >&2; exit 1 ;;
  esac
  sleep 1
done
```

> **Note:** Job responses may format timestamps in the server's local timezone
> (e.g., `+09:00`), whereas library responses use UTC (`Z`).

## 7. Browse via Komga API and read the first CBZ page

Readable CBZ page manifests and page images are served under the **Komga
adapter** (`/komga/api/v1/books/{id}/pages` and `.../pages/{pageNumber}`).
The native `/api/v1` surface serves metadata and thumbnails only (it has no
page-image route).

Authenticate to `/komga/...` with HTTP Basic credentials (which also mints a
`KOMGA-SESSION` cookie scoped to `/komga` for clients such as Mihon). Do not
reuse `KOMGA-SESSION` against `/api/v1`, or vice versa.

### Find a series ID

```sh
SERIES_JSON="$(curl -fsS -u "$ADMIN_USER:$ADMIN_PASS" \
  -X POST "$TOBITEN_BASE_URL/komga/api/v1/series/list?page=0&size=20" \
  -H 'Content-Type: application/json' \
  -d '{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}')"

printf '%s' "$SERIES_JSON" | jq '{totalElements, first: (.content | map({id, name}))}'
SERIES_ID="$(printf '%s' "$SERIES_JSON" | jq -r '.content[0].id')"
```

> **Note:** Native `GET /api/v1/series` lists multi-volume series only (it
> excludes standalone volumes where `series_id` is `null`), whereas Komga
> `POST /komga/api/v1/series/list` also projects standalone CBZs as 1-book
> series.

### Find a book ID

```sh
BOOKS_JSON="$(curl -fsS -u "$ADMIN_USER:$ADMIN_PASS" \
  "$TOBITEN_BASE_URL/komga/api/v1/series/$SERIES_ID/books?unpaged=true&media_status=READY&deleted=false")"

printf '%s' "$BOOKS_JSON" | jq '.content | map({id, name, numberSort, pages: .media.pagesCount})'
BOOK_ID="$(printf '%s' "$BOOKS_JSON" | jq -r '.content[0].id')"
```

### Read the page manifest and page 1 (1-based)

Fetch the JSON manifest (requesting `Accept: image/*` returns `406 Not Acceptable`):

```sh
curl -fsS -u "$ADMIN_USER:$ADMIN_PASS" \
  -H 'Accept: application/json' \
  "$TOBITEN_BASE_URL/komga/api/v1/books/$BOOK_ID/pages" | jq '.[0:3]'
```

Fetch the first readable page using 1-based page numbering (`pages/1`):

```sh
curl -fsS -u "$ADMIN_USER:$ADMIN_PASS" \
  -D - -o "$TOBITEN_DATA_DIR/page1.img" \
  "$TOBITEN_BASE_URL/komga/api/v1/books/$BOOK_ID/pages/1"
```

Expected response: `200 OK` with the image bytes (`Content-Type: image/png`,
`image/jpeg`, etc.) and headers `X-Page-Width`, `X-Page-Height`,
`X-Aspect-Ratio`, `Cache-Control: private, no-cache`, and `ETag`. Page fetches
alone do **not** create reading-progress rows (`readProgress` remains `null`).

Optionally fetch the book thumbnail on either surface:

```sh
curl -fsS -u "$ADMIN_USER:$ADMIN_PASS" \
  -o "$TOBITEN_DATA_DIR/thumb.jpg" \
  "$TOBITEN_BASE_URL/komga/api/v1/books/$BOOK_ID/thumbnail"
```

### Optional: Connect Mihon on Android

In Mihon's Komga extension, add a source using:

- **Address:** `<BASE_URL>/komga` (for example `http://127.0.0.1:8080/komga` over `adb reverse`)
- **Username / Password:** your Tobiten user credentials

Mihon shares cookies per host, so give each Tobiten server its own hostname.
If using Keiyoushi Komga `1.6.77` and server libraries change, see the
**Address re-save + Settings → Default libraries** workaround in the
[Client Support Matrix](client-support-matrix.md).

## 8. Orderly shutdown, recovery, and cleanup

### Orderly shutdown

Stop `tobitend` cleanly with `SIGTERM` (or `Ctrl+C` in the foreground) so it
terminates its supervised PostgreSQL 18 child:

```sh
kill -TERM "$TOBITEN_PID"
wait "$TOBITEN_PID"
```

### Recovery if a supervisor force-kills `tobitend`

If a task runner or supervisor cancels/force-kills `tobitend` (for example with
`SIGKILL`), the supervised PostgreSQL 18 child may outlive the daemon and block
a restart on the same data directory.

Before stopping anything, **confirm the exact disposable PostgreSQL data
directory** so you do not affect an unrelated PostgreSQL instance:

```sh
PG_DATA="$TOBITEN_DATA_DIR/postgres"
cat "$PG_DATA/postmaster.pid"
"$TOBITEN_PG_BIN/pg_ctl" -D "$PG_DATA" status
"$TOBITEN_PG_BIN/pg_ctl" -D "$PG_DATA" stop -m fast
```

### Cleanup (disposable runs)

Remove temporary credential jars, downloaded sample images, logs, and the
disposable data directory after verifying the server is stopped:

```sh
rm -f "$COOKIE_JAR" "$TOBITEN_DATA_DIR/page1.img" "$TOBITEN_DATA_DIR/thumb.jpg"
# To discard the entire disposable instance (database, covers, cache, logs):
# rm -rf "$TOBITEN_DATA_DIR"
```
