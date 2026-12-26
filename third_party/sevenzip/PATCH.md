# Vendored `github.com/bodgit/sevenzip` (M2-T1.10)

## Provenance

- Module: `github.com/bodgit/sevenzip`
- Upstream commit: `59e8c4dd627786c624ea780a02e35233c3bf7bf0`
- Go pseudo-version: `v1.6.6-0.20261225011256-59e8c4dd6277`
- Module zip checksum (`Sum`): `h1:t4q4bVr98wAnZwxq6PZptDsskt4l2CSHBiwknwh0rXo=`
- Module file checksum (`GoModSum`): `h1:V6zP3wyvMoe5rEIkZ2EW1SHB4lx2EgyzZ6zRYxzEYpI=`
- License: BSD 3-Clause (`LICENSE`)
- Root wiring: `replace github.com/bodgit/sevenzip => ./third_party/sevenzip` in `go.mod`

## Included Paths

Only runtime sources, license, module metadata, this note, and focused patch tests are included (upstream tooling, CI workflows, example archives, and unrelated test corpora are excluded):

- `LICENSE`, `go.mod`, `go.sum`, `PATCH.md`
- `limits.go`, `reader.go`, `register.go`, `struct.go`, `types.go`
- `limits_test.go` (focused patch tests)
- `internal/{aes7z,bcj2,bra,brotli,bzip2,deflate,delta,lz4,lzma,lzma2,pool,ppmd,util,zstd}/*.go`

## Summary of Local Patches

1. **`limits.go` (new)**: Adds `ErrLimit`, `Limits`, `DefaultLimits()`, `Stats`, overflow helpers, `metaBudget`, `limitedHeaderReader`, and `preflightFolderDecoders`.
   - Default limits: 16 MiB raw next header, 16 MiB decoded header, 32,768 files / folders / packed streams / substreams, 16 coders per folder, 64 KiB coder properties, 64 MiB aggregate metadata across both header stages, 256 MiB combined declared decoder state per active folder.
2. **`reader.go`**:
   - Adds `NewReaderWithLimits`, `NewReaderWithPasswordAndLimits`, `(*Reader).Stats()`, and `(*Reader).Close()` (closes pooled stream readers without closing caller's `io.ReaderAt`).
   - Enforces checked arithmetic on physical offsets and header sizes before seeking or reading, enforces `MaxNextHeaderBytes` and `MaxDecodedHeaderBytes` (including encoded-header folder preflight and actual decoded output cap), checks `packInfo` ranges against the packed region, and closes partial pools on init errors.
   - Fixes `fileReader.Close()` to close `rc` on seek errors.
   - Eliminates quadratic folder scans when assigning file folders/offsets.
3. **`types.go`**:
   - Enforces file, folder, packed stream, substream, coder, coder I/O, and property length limits and charges metadata slices/buffers/names/property overhead against the shared per-reader `metaBudget` before allocation.
   - Rejects duplicate `idFilesInfo` properties, `idName` length underflow / odd byte counts, duplicate/forward/cyclic bind pairs, and duplicate or bound packed stream indices.
   - Checks `unpackInfo` coder output sizes against `int64` and validates `subStreamsInfo` totals without overflow.
   - Replaces `FileFolderAndSize` scanning with a single linear pass in `readHeader`.
4. **`struct.go`**:
   - Adds `checkPackBounds` precomputing per-folder `packStreamStart` and `packByteStart` (O(1) folder offsets).
   - Calls `preflightFolderDecoders` before constructing any decoder in a folder.
   - Dispatches LZMA, LZMA2, PPMD, and Zstandard through bounded constructors with per-coder limits derived from the folder budget.
   - Tracks and closes unowned intermediate readers on partial chain construction failures and closes cryptor readers on password failures.
   - Tracks live and peak decoder counts via `folderReadCloser.Close()` (`sync.Once`).
5. **Codec readers (`internal/{lzma,lzma2,ppmd,zstd,brotli,deflate,lz4}/reader.go`)**:
   - `internal/lzma`: validates 5-byte properties without mutating caller slice, enforces `DictCap` limit before construction, maps `ErrDictSize` to `ErrDictLimit`.
   - `internal/lzma2`: validates 1-byte properties without integer overflow (`p[0] == 40` -> `math.MaxUint32`), enforces `DictCap` limit before construction.
   - `internal/ppmd`: validates 5-byte properties (`order` in `[2,64]`, `memory` in `[2048, MaxUint32-36]`), enforces memory and `int` size limits before allocation.
   - `internal/zstd`: removes global `sync.Pool` and finalizers; constructs a single-threaded streaming decoder (`WithDecoderConcurrency(1)`, `WithDecoderLowmem(true)`, `WithDecoderMaxWindow`, `WithDecoderMaxMemory`, `WithDecodeBuffersBelow(0)`), closes deterministically, and maps `ErrWindowSizeExceeded` / `ErrDecoderSizeExceeded` to `ErrWindowLimit`.
   - `internal/{brotli,deflate,lz4}`: removes global `sync.Pool` so decoder state is released deterministically on `Close()`.

## Updating Against Upstream

1. Fetch target revision via `go mod download -json github.com/bodgit/sevenzip@<commit>`.
2. Diff runtime files against commit `59e8c4dd627786c624ea780a02e35233c3bf7bf0`.
3. Reapply the bounded parser, preflight, codec, and lifetime changes above.
4. Update provenance checksums here and root `go.mod`/`go.sum`.
5. Run:
   - `CGO_ENABLED=0 go test -race -count=1 ./...` inside `third_party/sevenzip`
   - Root container tests and `make fmt-check tidy-check`
