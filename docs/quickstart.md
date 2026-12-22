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

## 1. Prepare a private configuration and data directory

Set `umask 077` before creating any directory or credential-bearing file so
everything created in this shell session defaults to owner-only permissions
(`0700` for directories, `0600` for files). On first launch, `tobitend` logs a
live one-time setup token that grants initial admin creation until setup seals,
so its log directory and file **must** be owner-only from creation.

```sh
umask 077

export TOBITEN_BIN="./bin/tobitend"
export TOBITEN_DATA_DIR="/absolute/path/to/tobiten-data"
export TOBITEN_LIBRARY_ROOT="/absolute/path/to/disposable-cbz-library"
export TOBITEN_PG_BIN="/opt/local/lib/postgresql18/bin"   # example (MacPorts); adjust for your install
export TOBITEN_HOST="127.0.0.1"
export TOBITEN_PORT="8080"
export TOBITEN_BASE_URL="http://127.0.0.1:8080"
export TOBITEN_LOG="$TOBITEN_DATA_DIR/tobitend.log"

mkdir -m 0700 -p "$TOBITEN_DATA_DIR"
```

If `$TOBITEN_DATA_DIR` or `$TOBITEN_LOG` **already exists** (for example from a
prior run), `mkdir -m` will not tighten existing permissions. Inspect and fix
them — or choose a fresh directory — **before** starting `tobitend` or writing
to the log:

```sh
chmod 0700 "$TOBITEN_DATA_DIR"
if [ -e "$TOBITEN_LOG" ]; then
  chmod 0600 "$TOBITEN_LOG"
else
  install -m 0600 /dev/null "$TOBITEN_LOG"
fi

# Verify owner-only modes: drwx------ (0700) for directory, -rw------- (0600) for log.
ls -ld "$TOBITEN_DATA_DIR"
ls -l "$TOBITEN_LOG"
```

> **Note:** Keep `TOBITEN_BASE_URL` aligned with the listen address and port so
> logged setup links and generated absolute URLs point to the running server.
> Do not start `tobitend` until `ls` confirms `drwx------` and `-rw-------`.
> See [`.env.example`](../.env.example) for all supported settings.

## 2. Start `tobitend` and check `/healthz`

Choose **one** startup path:

- **Option A (default):** Interactive one-time setup token logged to `$TOBITEN_LOG` (then complete Step 3).
- **Option B (optional):** Environment-file bootstrap that creates the initial admin automatically on startup (then skip Step 3 and go directly to Step 4).

### Option A — Default startup (one-time setup token)

Append stdout/stderr to the pre-created `0600` log file (preserving its
owner-only mode):

```sh
"$TOBITEN_BIN" \
  --host "$TOBITEN_HOST" \
  --port "$TOBITEN_PORT" \
  --base-url "$TOBITEN_BASE_URL" \
  --data-dir "$TOBITEN_DATA_DIR" \
  --pg-bin "$TOBITEN_PG_BIN" \
  --log-format json \
  --log-level info \
  >> "$TOBITEN_LOG" 2>&1 &
TOBITEN_PID=$!
echo "tobitend PID: $TOBITEN_PID"
```

### Option B — Alternative startup (environment-based bootstrap)

To provision the initial administrator automatically when zero users exist,
write **both** `TOBITEN_ADMIN_USER` and `TOBITEN_ADMIN_PASS` into a private
`0600` env file (passed via `--env-file`) so the password never appears in
process arguments.

> **Note:** `tobitend` accepts `--admin-user` as a CLI flag, but
> `TOBITEN_ADMIN_PASS` is **environment / `.env` only** (there is no
> `--admin-pass` flag). Changing these values later does not modify existing
> accounts.

```sh
ENV_FILE="$TOBITEN_DATA_DIR/tobiten.env"

printf 'Admin username: '
read -r ADMIN_USER
printf 'Admin password: '
stty -echo 2>/dev/null || true
read -r ADMIN_PASS
stty echo 2>/dev/null || true
printf '\n'
export ADMIN_USER ADMIN_PASS

# Write owner-only env file via jq reading env (secrets never appear in argv).
install -m 0600 /dev/null "$ENV_FILE"
jq -n -r '"TOBITEN_ADMIN_USER=" + (env.ADMIN_USER | @json) + "\nTOBITEN_ADMIN_PASS=" + (env.ADMIN_PASS | @json)' \
  > "$ENV_FILE"

"$TOBITEN_BIN" \
  --env-file "$ENV_FILE" \
  --host "$TOBITEN_HOST" \
  --port "$TOBITEN_PORT" \
  --base-url "$TOBITEN_BASE_URL" \
  --data-dir "$TOBITEN_DATA_DIR" \
  --pg-bin "$TOBITEN_PG_BIN" \
  --log-format json \
  --log-level info \
  >> "$TOBITEN_LOG" 2>&1 &
TOBITEN_PID=$!
echo "tobitend PID: $TOBITEN_PID"
```

### Verify liveness (`/healthz`)

For either startup option, wait for the unauthenticated liveness endpoint to
return `200 OK` (body `ok\n`):

```sh
curl -fsS -i "$TOBITEN_BASE_URL/healthz"
```

Before login, routes such as `GET /` and `GET /api/v1/openapi.json` return
`401 Unauthorized`. That is expected and enforces the authentication boundary.

- If you used **Option B**, the initial admin is already provisioned and setup
  is sealed — **skip Step 3 and continue at Step 4** (using the same
  `ADMIN_USER` / `ADMIN_PASS` you just entered, and shut down later with
  `kill -TERM "$TOBITEN_PID"` in Step 8).

## 3. Create the first administrator (Option A)

On first launch against an empty database, `tobitend` logs a JSON warning line
in your `0600` `$TOBITEN_LOG` containing the one-time setup token and setup URL:

```sh
grep 'First-run setup token generated' "$TOBITEN_LOG"
```

Example log entry (token redacted):

```json
{"level":"WARN","msg":"First-run setup token generated","setup_token":"tb_setup_<REDACTED>","setup_api":"http://127.0.0.1:8080/api/v1/auth/setup","setup_method":"POST"}
```

Read the token and chosen credentials into shell variables without printing
secrets or passing them as process arguments. `jq` reads from `env.*` and
`curl` sends the JSON body from a `0600` file via `--data-binary @...`:

```sh
SETUP_JSON="$TOBITEN_DATA_DIR/setup.json"
install -m 0600 /dev/null "$SETUP_JSON"

printf 'Setup token: '
stty -echo 2>/dev/null || true
read -r SETUP_TOKEN
stty echo 2>/dev/null || true
printf '\nAdmin username: '
read -r ADMIN_USER
printf 'Admin password: '
stty -echo 2>/dev/null || true
read -r ADMIN_PASS
stty echo 2>/dev/null || true
printf '\n'
export SETUP_TOKEN ADMIN_USER ADMIN_PASS

jq -n '{setup_token: env.SETUP_TOKEN, username: env.ADMIN_USER, password: env.ADMIN_PASS}' \
  > "$SETUP_JSON"
unset SETUP_TOKEN

curl -fsS -X POST "$TOBITEN_BASE_URL/api/v1/auth/setup" \
  -H 'Content-Type: application/json' \
  --data-binary @"$SETUP_JSON"
```

Expected response: `201 Created`:

```json
{"user":{"id":"...","username":"<ADMIN_USER>"},"message":"initial admin created"}
```

Confirm setup is permanently sealed by repeating the request; Tobiten returns
`403 Forbidden` with `{"error":"first-run setup is permanently sealed"}`. Then
remove the temporary setup payload:

```sh
rm -f "$SETUP_JSON"
```

> **Note:** The sealed token remains in `$TOBITEN_LOG` until you rotate or
> delete that log file; keep it owner-only (`0600`).

## 4. Log in to the native API (cookie + CSRF)

Authenticate with `POST /api/v1/auth/login`. Tobiten sets the HttpOnly
`tobiten_session` cookie and returns a CSRF token in both the `X-CSRF-Token`
response header and the JSON `csrf_token` field.

Keep the password, session cookie, and CSRF token out of process arguments by
sending the login body from a `0600` file and saving the CSRF header in a `0600`
file:

```sh
LOGIN_JSON="$TOBITEN_DATA_DIR/login.json"
COOKIE_JAR="$TOBITEN_DATA_DIR/native.cookies"
CSRF_HEADER="$TOBITEN_DATA_DIR/csrf.header"
install -m 0600 /dev/null "$LOGIN_JSON"
install -m 0600 /dev/null "$COOKIE_JAR"
install -m 0600 /dev/null "$CSRF_HEADER"

jq -n '{username: env.ADMIN_USER, password: env.ADMIN_PASS}' > "$LOGIN_JSON"

curl -fsS -c "$COOKIE_JAR" \
  -X POST "$TOBITEN_BASE_URL/api/v1/auth/login" \
  -H 'Content-Type: application/json' \
  --data-binary @"$LOGIN_JSON" \
  | jq -r '"X-CSRF-Token: " + .csrf_token' > "$CSRF_HEADER"

rm -f "$LOGIN_JSON"
```

Every state-changing native API request (`POST`, `DELETE`, etc.) authenticated
with `tobiten_session` must include `-H @"$CSRF_HEADER"`. Omitting or sending
an invalid CSRF token returns `403 Forbidden` (`{"error":"invalid csrf token"}`).

> **Note:** If you log or capture HTTP responses for troubleshooting, redact
> both auth headers **and** the `csrf_token` field inside the JSON login
> response body.

## 5. Create a virtual library

Create a `virtual` library pointing to your absolute CBZ root directory:

```sh
LIBRARY_ID="$(curl -fsS -b "$COOKIE_JAR" \
  -X POST "$TOBITEN_BASE_URL/api/v1/libraries" \
  -H 'Content-Type: application/json' \
  -H @"$CSRF_HEADER" \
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
  -H @"$CSRF_HEADER" \
  | tee /dev/stderr \
  | jq -r '.job_id')"
echo "JOB_ID=$JOB_ID"
```

Poll `GET /api/v1/jobs/{job_id}` and inspect the `"state"` field (not
`"status"`) until it reaches `"SUCCEEDED"` (terminal failure states are
`"FAILED"` and `"CANCELLED"`):

```sh
while true; do
  JOB_JSON="$(curl -fsS -b "$COOKIE_JAR" "$TOBITEN_BASE_URL/api/v1/jobs/$JOB_ID")"
  STATE="$(printf '%s' "$JOB_JSON" | jq -r '.state')"
  printf '%s\n' "$JOB_JSON"
  case "$STATE" in
    SUCCEEDED) break ;;
    FAILED|CANCELLED) echo "Scan ended in state: $STATE" >&2; exit 1 ;;
  esac
  sleep 1
done
```

> **Note:** Native job and series responses may format timestamps in the
> server's local timezone (e.g., `+09:00`), whereas library responses use UTC
> (`Z`).

## 7. Browse via Komga API and read the first CBZ page

Readable CBZ page manifests and page images are served under the **Komga
adapter** (`/komga/api/v1/books/{id}/pages` and `.../pages/{pageNumber}`).
The native `/api/v1` surface serves metadata and thumbnails only (it has no
page-image route).

Authenticate to `/komga/...` with HTTP Basic credentials via a private `0600`
`curl` config file (`-K`) so your password does not appear in process arguments.
(This also mints a `KOMGA-SESSION` cookie scoped to `/komga` for clients such
as Mihon; do not reuse `KOMGA-SESSION` against `/api/v1`, or vice versa.)

```sh
KOMGA_CURL_CFG="$TOBITEN_DATA_DIR/komga.curlrc"
install -m 0600 /dev/null "$KOMGA_CURL_CFG"
jq -n -r '"user = " + ((env.ADMIN_USER + ":" + env.ADMIN_PASS) | @json)' > "$KOMGA_CURL_CFG"
unset ADMIN_USER ADMIN_PASS
```

### Find a series ID

```sh
SERIES_JSON="$(curl -fsS -K "$KOMGA_CURL_CFG" \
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
BOOKS_JSON="$(curl -fsS -K "$KOMGA_CURL_CFG" \
  "$TOBITEN_BASE_URL/komga/api/v1/series/$SERIES_ID/books?unpaged=true&media_status=READY&deleted=false")"

printf '%s' "$BOOKS_JSON" | jq '.content | map({id, name, numberSort, pages: .media.pagesCount})'
BOOK_ID="$(printf '%s' "$BOOKS_JSON" | jq -r '.content[0].id')"
```

### Read the page manifest and page 1 (1-based)

Fetch the JSON manifest (requesting `Accept: image/*` returns `406 Not Acceptable`):

```sh
curl -fsS -K "$KOMGA_CURL_CFG" \
  -H 'Accept: application/json' \
  "$TOBITEN_BASE_URL/komga/api/v1/books/$BOOK_ID/pages" | jq '.[0:3]'
```

Fetch the first readable page using 1-based page numbering (`pages/1`):

```sh
PAGE1_HEADERS="$TOBITEN_DATA_DIR/page1.headers"
install -m 0600 /dev/null "$PAGE1_HEADERS"

curl -fsS -K "$KOMGA_CURL_CFG" \
  -D "$PAGE1_HEADERS" -o "$TOBITEN_DATA_DIR/page1.img" \
  "$TOBITEN_BASE_URL/komga/api/v1/books/$BOOK_ID/pages/1"

grep -viE '^(set-cookie|x-auth-token):' "$PAGE1_HEADERS"
```

Expected response: `200 OK` with the image bytes (`Content-Type: image/png`,
`image/jpeg`, etc.) and headers `X-Page-Width`, `X-Page-Height`,
`X-Aspect-Ratio`, `Cache-Control: private, no-cache`, and `ETag`. Page fetches
alone do **not** create reading-progress rows (`readProgress` remains `null`).

Optionally fetch the book thumbnail:

```sh
curl -fsS -K "$KOMGA_CURL_CFG" \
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
terminates its supervised PostgreSQL 18 child (applies to both Option A and
Option B):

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

Remove temporary credential files, cookie jars, sample images, and (when done
inspecting) the log containing the sealed setup token:

```sh
rm -f \
  "$TOBITEN_DATA_DIR/setup.json" \
  "$TOBITEN_DATA_DIR/login.json" \
  "$TOBITEN_DATA_DIR/tobiten.env" \
  "$TOBITEN_DATA_DIR/csrf.header" \
  "$TOBITEN_DATA_DIR/native.cookies" \
  "$TOBITEN_DATA_DIR/komga.curlrc" \
  "$TOBITEN_DATA_DIR/page1.headers" \
  "$TOBITEN_DATA_DIR/page1.img" \
  "$TOBITEN_DATA_DIR/thumb.jpg" \
  "$TOBITEN_LOG"
# To discard the entire disposable instance (database, covers, cache, logs):
# rm -rf "$TOBITEN_DATA_DIR"
```
