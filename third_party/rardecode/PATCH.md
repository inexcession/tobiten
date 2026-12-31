# Vendored `github.com/nwaples/rardecode/v2` (M2-T1.8)

## Provenance

- Module: `github.com/nwaples/rardecode/v2`
- Version: `v2.4.6`
- Upstream commit: `f557bc97578a96c9196330d7ba642a8599a2ebd6`
- Module zip checksum (`Sum`): `h1:ddDMXtry2leooYMOXn0F8RzCvt+9tfq6SpleiRRvS1o=`
- Module file checksum (`GoModSum`): `h1:7uz379lSxPe6j9nvzxUZ+n7mnJNgjsRNb6IbvGVHRmw=`
- License: BSD 2-Clause (`LICENSE`)
- Root wiring: `replace github.com/nwaples/rardecode/v2 => ./third_party/rardecode` in `go.mod`

## Summary of Local Patches

1. **`decode29_ppm.go`**:
   - Adds `maxPPMModelMB = 128` and exported sentinel `ErrPPMModelTooLarge`.
   - Enforces the 128 MiB limit on the stream-declared RAR4 PPMd reset model size immediately after reading the memory byte and before range-coder/model initialization (`maxMB > maxPPMModelMB` returns `fmt.Errorf("%w: %d MiB > %d MiB", ErrPPMModelTooLarge, maxMB, maxPPMModelMB)`).
   - Never clamps or alters model semantics; continuations inherit only previously bounded models.
2. **`ppm_model.go`**:
   - Changes `cap(a.states) > n` to `cap(a.states) >= n` so equal-sized model resets reuse existing state storage instead of reallocating.
3. **`decode50.go`**:
   - Adds `maxRAR5FilterBlockSize = 4 << 20` (4 MiB, matching the reference UnRAR 7.3.3 `unpack.hpp:24` / `unpack50.cpp:200` per-block limit) and exported sentinel `ErrFilterBlockTooLarge`.
   - Rejects negative (32-bit overflow) or over-limit filter block lengths immediately after `readFilter5Data`, before queueing or scratch allocation.
4. **`archive15.go`** (M2-T21.7, AUD-007):
   - Checks `len(data) < 2` and returns `ErrCorruptBlockHeader` before reading `data.uint16()` in `blockHeader15.checkCRC()` for `blockOldService`, matching the existing `blockComment` length guard.
5. **Focused regression tests**:
   - `ppm_limit_test.go`: exact 128 MiB accepted by header gate (fails on truncated range data without model allocation), 129 MiB and 256 MiB rejected with `ErrPPMModelTooLarge` without allocation, and equal-size `subAllocator` reuse.
   - `filter_limit_test.go`: exact 4 MiB accepted, 4 MiB + 1 and `0xffffffff` rejected with `ErrFilterBlockTooLarge` with zero queued filters and nil buffer.
   - `archive15_test.go`: synthetic RAR4 `blockOldService` headers (0-byte and 1-byte) return `ErrCorruptBlockHeader` without panicking, matching the synthetic RAR4 provenance note in `internal/container/rar/testdata/README.md` (RAR 7.12 dropped RAR4 archive creation); valid 2-byte `subtypeUnixOwner` continues to skip CRC and non-matching subtype still verifies CRC.

## Updating Against Upstream

1. Fetch target revision via `go mod download -json github.com/nwaples/rardecode/v2@<tag>`.
2. Diff runtime files against `f557bc97578a96c9196330d7ba642a8599a2ebd6`.
3. Reapply the bounded PPMd, state-reuse, and RAR5 filter block checks above.
4. Update provenance checksums here and root `go.mod`/`go.sum`.
5. Run:
   - `(cd third_party/rardecode && go vet ./... && go test -v -race -count=1 ./...)`
   - `(cd third_party/rardecode && CGO_ENABLED=0 go test -mod=readonly -count=1 ./...)`
   - Root container tests and `make fmt-check tidy-check test-nested`
