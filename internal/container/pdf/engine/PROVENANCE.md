# PDF Engine Artifact Identity and Redistribution Notices

This directory records the pinned artifact identity, provenance, and conservative
full-text license/notice inventory for Tobiten's pure-Go PDF rendering engine
(`ADR-0004`). Keep these notices bundled when distributing Tobiten binaries or
container images containing the PDF renderer.

## Pinned Dependencies and Embedded Artifact

| Component | Version / Pin | Verified Checksum / Identity | License |
| --- | --- | --- | --- |
| `github.com/klippa-app/go-pdfium` | `v1.22.0` (commit `638ed0c244eaf209a32d385c6125b13d850022f0`) | module `h1:Nl2yJHv5oAVsWV7XVnvey3Tt+EEvHvq8YHIe0KfYb1Y=` / go.mod `h1:pXPFeprSWeyZq5eB8ruJA4EJmAvxlA5YZt4TibLetes=` | MIT |
| `github.com/tetratelabs/wazero` | `v1.12.0` (commit `2ab480b55fa408d6b35df97fe32a60d08bd6e201`) | module `h1:DuWcpNu/FzgEXgGBDp8J1Spc+CWOvvtvVyjKlaZopYU=` / go.mod `h1:LvKtzl2RqO4gyF27BiXU+nKAjcV8f38U+kP/q2vgxh0=` | Apache-2.0 (`NOTICE` retained) |
| `github.com/jolestar/go-commons-pool/v2` | `v2.1.2` (indirect via `go-pdfium`) | retained in `go.sum` | Apache-2.0 |
| Embedded `internal/pdfium_wasm/pdfium.wasm` | PDFium `chromium/8193` (updated in `go-pdfium` commit `a612e48ac17c3bf7fafb157d29952d50ba8daca4`) | 6,000,059 bytes, SHA-256 `f418f31e8d51cbc3619730ceb536ff45edcfd1548c57406c56af3b752d42dada` | BSD-3-Clause + Apache-2.0 + bundled third-party notices below |

Existing direct/indirect Go module pins already present in Tobiten
(`github.com/google/uuid v1.6.0`, `golang.org/x/sys v0.50.0`,
`golang.org/x/text v0.45.0`) are preserved unchanged.

## WASM Build Provenance and Inventory Reconciliation

- `internal/pdfium_wasm/pdfium.wasm` from `go-pdfium v1.22.0` contains **no**
  WebAssembly `producers` custom section and `go-pdfium v1.22.0` does not ship
  a separate WASM-specific notice pack or exact compiler invocation.
- Binary inspection of the embedded module confirms:
  - Exports include `pdfium_jpeg_encode`, `pdfium_jpeg_free`,
    `FPDF_InitLibrary`, `FPDF_LoadDocument`, and `FPDF_GetPageCount`.
  - Imports include `wasi_snapshot_preview1`.
  - This matches the standalone WASM recipe in
    `jerbob92/pdfium-binaries` (commit `990f07d6d61e11968807b1bfbaeff9e400b41165`):
    `pdf_is_standalone = true`, `pdf_enable_v8 = false`, `pdf_enable_xfa = false`,
    `pdf_use_libyuv = false`, `use_custom_libcxx = false`, `wasm_standalone = true`,
    `zlib_wasm_simd = true`, `jpeg_wasm_simd = true`, using the recipe's
    historical default Emscripten SDK `6.0.13`
    (`-sSTANDALONE_WASM=1 -sSUPPORT_LONGJMP=wasm -mbulk-memory -msimd128`).
    Because the embedded binary carries no `producers` section or build log,
    Emscripten `6.0.13` is documented as the recipe default rather than a
    proven exact producer version for this artifact.
  - `patches/wasm/jpeg_encode_shim.c` and `patches/wasm/jpeg_simd/*` are part of
    the MIT-licensed `jerbob92/pdfium-binaries` fork (derived from / wrapping
    `libjpeg-turbo`).
  - `patches/wasm/emscripten.patch` adapts `musl/src/stdio/freopen.c` using
    `wasi-libc` style `__wasilibc_unmodified_upstream` blocks; reference
    `wasi-libc` license texts are pinned to commit
    `bd443061336374f44a27e6330ebd07ef2cce2df1`.
- Because the upstream module lacks an exact build-time `build.ninja` license
  manifest for the WASM binary, this inventory takes the **conservative union** of:
  1. All 18 license files from the matching-build native non-V8 reference archive
     `bblanchon/pdfium-binaries` `chromium/8193` `pdfium-linux-x64.tgz`
     (verified release SHA-256 `36c4e0662cd8189e43a67632dc39ed895ff80d68d51213058f17cc2d186845d3`).
  2. The `jerbob92/pdfium-binaries` fork MIT license.
  3. The Emscripten `6.0.13` runtime notices (`LICENSE`, `musl/COPYRIGHT`,
     `libcxx/LICENSE.TXT`, `libcxxabi/LICENSE.TXT`, `libunwind/LICENSE.TXT`,
     `compiler-rt/LICENSE.TXT`, `llvm-libc/LICENSE.TXT`, and `dlmalloc` CC0 notice).
  4. The `wasi-libc` MIT and Apache-2.0-with-LLVM-Exceptions notices covering the
     standalone WASI libc patch.
  5. The Go wrapper and runtime notices (`go-pdfium`, `wazero` LICENSE/NOTICE,
     `go-commons-pool/v2`).
- Note on V8/libyuv: `pdf_enable_v8 = false`, `pdf_enable_xfa = false`, and
  `pdf_use_libyuv = false` in the standalone WASM recipe, so V8, fdlibm,
  strongtalk, inspector_protocol, and libyuv are excluded.

## Notice File Inventory (`licenses/`)

### Go Wrapper & Runtime
- `licenses/go-pdfium.txt` — `github.com/klippa-app/go-pdfium v1.22.0` (MIT)
- `licenses/wazero-LICENSE.txt` — `github.com/tetratelabs/wazero v1.12.0` (Apache-2.0)
- `licenses/wazero-NOTICE.txt` — Wazero author NOTICE
- `licenses/go-commons-pool.txt` — `github.com/jolestar/go-commons-pool/v2 v2.1.2` (Apache-2.0)

### PDFium `chromium/8193` Reference Non-V8 Set (18 files)
- `licenses/pdfium.txt` — PDFium (BSD-3-Clause + Apache-2.0)
- `licenses/abseil.txt` — Abseil C++
- `licenses/agg23.txt` — Anti-Grain Geometry 2.3
- `licenses/dragonbox-Apache2-LLVM.txt` — Dragonbox (Apache-2.0 with LLVM Exceptions)
- `licenses/dragonbox-Boost.txt` — Dragonbox (Boost Software License 1.0)
- `licenses/fast_float.txt` — fast_float (MIT)
- `licenses/freetype.txt` — FreeType (FTL)
- `licenses/harfbuzz.txt` — HarfBuzz (Old MIT)
- `licenses/highway.txt` — Highway (Apache-2.0)
- `licenses/icu.txt` — ICU (Unicode/ICU)
- `licenses/lcms.txt` — Little CMS 2 (MIT)
- `licenses/libjpeg_turbo.ijg` — libjpeg-turbo / IJG README
- `licenses/libjpeg_turbo.md` — libjpeg-turbo licenses
- `licenses/libopenjpeg.txt` — OpenJPEG (BSD-2-Clause)
- `licenses/libpng.txt` — libpng
- `licenses/llvm-libc.txt` — LLVM libc (Apache-2.0 with LLVM Exceptions)
- `licenses/simdutf.txt` — simdutf (MIT / Apache-2.0)
- `licenses/zlib.txt` — zlib

### WASM-Specific Additions
- `licenses/pdfium-binaries-fork.txt` — `jerbob92/pdfium-binaries` fork & JPEG/SIMD patches (MIT)
- `licenses/emscripten-LICENSE.txt` — Emscripten `6.0.13` recipe default (MIT / University of Illinois NCSA)
- `licenses/emscripten-musl-COPYRIGHT.txt` — Emscripten bundled musl libc (MIT)
- `licenses/emscripten-libcxx-LICENSE.txt` — Emscripten bundled libc++ (Apache-2.0 with LLVM Exceptions)
- `licenses/emscripten-libcxxabi-LICENSE.txt` — Emscripten bundled libc++abi (Apache-2.0 with LLVM Exceptions)
- `licenses/emscripten-libunwind-LICENSE.txt` — Emscripten bundled libunwind (Apache-2.0 with LLVM Exceptions)
- `licenses/emscripten-compiler-rt-LICENSE.txt` — Emscripten bundled compiler-rt (Apache-2.0 with LLVM Exceptions)
- `licenses/emscripten-llvm-libc-LICENSE.txt` — Emscripten bundled llvm-libc (Apache-2.0 with LLVM Exceptions)
- `licenses/emscripten-dlmalloc.txt` — dlmalloc 2.8.6 by Doug Lea (CC0 1.0 Universal / public domain)
- `licenses/wasi-libc-LICENSE-MIT.txt` — wasi-libc at `bd443061336374f44a27e6330ebd07ef2cce2df1` (MIT)
- `licenses/wasi-libc-LICENSE-APACHE-LLVM.txt` — wasi-libc at `bd443061336374f44a27e6330ebd07ef2cce2df1` (Apache-2.0 with LLVM Exceptions)

## Unresolved Provenance Disclosed to Steering

No exact compiler invocation or `build.ninja`-generated license pack is published
for the embedded `pdfium.wasm` binary inside `go-pdfium v1.22.0` (and the binary
contains no `producers` custom section). If a future `go-pdfium` release or build
publishes an exact WASM notice bundle or reproducible producer metadata, update
this directory and verify diffs against the embedded artifact SHA-256.
