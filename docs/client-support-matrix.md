# Client Support Matrix

Status reflects the M1-T23 review baseline at `33490792098b9780c7c654ac81abe38ba42c493f`.
Live testing for M1 and public 1.0 sign-off targets **Mihon on Android**.
Live device verification for other clients follows the public 1.0 launch (`PR-T12`).

## Per-Client Status

| Client | Tier | Verification Status | Browse / Search | Read / Pages | Progress / Tracker | Known Limits & Next Checks |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Mihon** (Keiyoushi Komga) | 1 | **Live-verified** (Lenovo TB322FC, Android 16 / SDK 36, Mihon `0.21.3`, Keiyoushi Komga `1.6.77`) + **CI replay** | Verified (`POST /komga/api/v1/series/list` unfiltered `20/20/12` across 52 series; filtered API `20/20/11` across 51 series and `20x7+13` across 153 books; 51-volume ordered chapter list; gap preserved for vols 1, 2, 4; companion empty endpoints) | Verified (JSON manifest, `Accept: image/*` → `406`, 1-based pages 1 and 191, `private, no-cache` + `ETag`, scrub reached page `190 / 190` with zero progress writes on page fetches; same-device resume at page `31 / 186`) | Verified on Tobiten (cookie-only v2 tracker `GET`/`PUT` watermark `0 → 1`, v1 readback complete on vol 1 and `null` on vols 2 & 4) | See open checks below. Mihon shares cookies per host, so each Tobiten instance requires its own hostname. |
| **Panels** (iOS) | 1 | **Automated fixture coverage** (live device check deferred to `PR-T12`) | Minimal Komga-shaped OPDS v1.2 catalog, library/series/book feeds, named CBZ download links (`books/{id}/file/{name}`), `rel="next"`/`rel="previous"`, `TOBITEN_BASE_URL` sub-path preservation | Full-file CBZ download with HTTP `Range`, `If-Match`/`If-Unmodified-Since`/`If-None-Match`, and transfer-error handling covered by daemon and unit tests | Sibling API discovery (`/komga/opds/v1.2/catalog` → `/komga/api/v1`) and authorized per-book progress writes covered by `TestOPDSCatalogNavigationDiscoveryAndDownload` and `TestDaemonKomgaOPDS` | Live iOS reader verification (including close-reader write-back) remains pending post-launch (`PR-T12`). |
| **Aidoku** | 1 | Automated contract fixtures only (live device check deferred to `PR-T12`) | Tagged/untagged `condition` bodies on `POST …/list`, `totalPages`, non-ASCII/special-character search covered in adapter contract tests | 1-based page manifest and delivery covered | v2 watermark endpoint contract covered | Live verification of search, filtering, and tracker sync remains pending post-launch (`PR-T12`). |
| **Komelia** | 1 | Automated contract fixtures only (live device check deferred to `PR-T12`) | `POST …/list` and `size=0` count envelope covered | 1-based page delivery covered | Session/cookie auth contract covered | `remember-me` persistent login, user object (`ageRestriction`), and full UI live verification remain pending post-launch (`PR-T12`). |
| **Paperback** | 2 | Best-effort / automated fixtures (live check deferred to `PR-T12`) | JSON `404` on unknown routes | Not live-tested | `{completed: true}` per-book progress contract covered | Whether `{completed: true}` should also advance the watermark remains open for post-launch check. |
| **Chunky** | 2 | Best-effort (live check deferred to `PR-T12`) | Minimal Komga-shaped OPDS v1.2 covered by fixtures | Not live-tested | Not live-tested | Current compatibility with modern Komga servers remains unverified. |

## Verified Mihon Behavior (`3349079`)

Recorded against the disposable local Tobiten instance through a recording proxy (normalized into synthetic CI fixtures under `cmd/tobitend/testdata/mihon_replay/`):

- **Authentication & session reuse:** Unauthenticated/stale-cookie requests return `401` with `WWW-Authenticate: Basic realm="tobiten"` and JSON body `{"error":"unauthorized"}`. Basic login returns `200`, `Cache-Control: no-store`, `X-Auth-Token`, and `Set-Cookie: KOMGA-SESSION=...; Path=/komga; HttpOnly; SameSite=Lax`. Subsequent browse, chapter, page, and tracker calls reuse the cookie without resending Basic credentials. Invalid explicit `X-API-Key` or Basic credentials alongside a valid cookie return `401` without falling back to the cookie.
- **Series & book paging:** Mihon sent `POST /komga/api/v1/series/list?page=0..2&sort=metadata.titleSort%2Casc` (URL-encoded comma) with `{"condition":{"allOf":[{"deleted":{"operator":"isFalse"}}]}}`, receiving `20/20/12` across 52 series. Direct library-filtered API requests returned `20/20/11` across 51 series and `20/20/20/20/20/20/20/13` across 153 books.
- **Chapter lists:** `GET /komga/api/v1/series/{id}/books?unpaged=true&media_status=READY&deleted=false` returned ordered volumes `1, 2, 4` (gap preserved at 3) for the gap fixture and all 51 volumes `1..51` (`last: true`) for the long fixture.
- **Page manifest & delivery:** `GET /komga/api/v1/books/{id}/pages` returned JSON (and `406` JSON for `Accept: image/*`). Page requests used 1-based indexing (`1` through `191`) with `Cache-Control: private, no-cache`, `ETag`, `X-Page-Width`, `X-Page-Height`, and `X-Aspect-Ratio`. Rapid scrubbing reached page `190 / 190` (`1,114` HTTP `200` responses, `2` proxy-side pre-stream cancels, `2` daemon mid-stream write stops logged at `DEBUG`). Page fetches wrote zero reading progress rows.
- **Same-device resume:** Volume 2 reopened at page `31 / 186` after force-stop and relaunch while server watermark stayed `1` and volume 2's server `readProgress` remained `null`.
- **Tracker round trip:** Cookie-only `GET`/`PUT /komga/api/v2/series/{id}/read-progress/tachiyomi` progressed from watermark `0` → `PUT 0.0` (`204`) → `0` → `PUT 1.0` (`204`) → `1` (1 read, 2 unread) → repeated `PUT 1.0` (`204`) → `1`. v1 readback showed volume 1 complete at its last page and volumes 2 and 4 with explicit `readProgress: null`.
- **Companion filters:** `GET /komga/api/v1/collections` and `/readlists` return valid empty Spring `Page` envelopes; `/genres`, `/tags`, `/publishers`, and `/authors` return `[]`.

## Remaining Open Device & Follow-Up Checks

1. **Reference Komga tracker readback (owner):** Confirm one completed unread entry appears as read on the owner's existing reference Komga server under the same account.
2. **Mihon library chooser selection (device):** The chooser and default-library setting still showed only the original cached fixture library, with no new `/libraries` request captured after adding the second library. Verify device-side library selection after the chooser refreshes.
3. **Daemon-side pre-stream cancellation classification:** The batch observed two proxy-side pre-stream cancels (when closing a volume) with no daemon entry, plus two daemon mid-stream write stops logged at `DEBUG`. Daemon classification of a true pre-stream cancellation remains unverified.
4. **Disposable tablet cleanup:** Remove the disposable One-Punch Man entry left on the tablet's `Komga (tobiten)` slot after the screen locked.

## Known M1 Scope Boundaries

- **Collections & read lists:** Return valid empty Spring `Page` envelopes until M2 storage arrives.
- **Mixed-series coverage & ordering:** Handled in `M1-T24` (including the open chapter-coverage ownership question).
- **Broader pagination & `unpaged=true` cap:** Hardened in `M1-T25`.
- **API stability:** Enforced by `TestKomgaSchemaStability` and `TestSchemaStabilityCheckerDetectsRegressions` (`internal/api/komga/schema_stability_test.go`) against `internal/api/komga/testdata/schema_snapshot.json` (no removed/renamed fields, no changed types, no omitted explicit nulls).
