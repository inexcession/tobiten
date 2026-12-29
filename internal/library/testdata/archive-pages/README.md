# Archive page-service test fixtures

These tiny archives contain original synthetic images generated solely for
`internal/library/archive_pages_test.go`. Tests read the committed archives
offline and never invoke an external archiver or generator at test runtime.

Contents of all four archives (same five files):

- `001.jpg`: synthetic 4x6 solid-color JPEG (`RGBA(180, 60, 40, 255)`, quality 85)
- `002.png`: synthetic 6x4 solid-color PNG (`RGBA(40, 160, 200, 255)`)
- `003.jxl`: synthetic 14-byte bare JXL codestream signature stub (`FF 0A ...`)
- `004.avif`: synthetic 24-byte AVIF `ftypavif` header stub
- `005.jpg`: synthetic 5x7 solid-color PNG (`RGBA(90, 180, 90, 255)`) misnamed `.jpg`
  to verify header-only manifest listing vs sniffed media type and dimensions on open

Archives and generator provenance (built on macOS arm64 with Go 1.27.3,
RAR 7.12, and 7-Zip 26.06):

- `direct-images.cbr` (1063 bytes): RAR5 non-solid (`rar a -idq -ma5 -m0 -s- -ts- -ep1`)
- `solid-images.cbr` (820 bytes): RAR5 solid (`rar a -idq -ma5 -m3 -s -ds -ts- -ep1`)
- `direct-images.cb7` (1102 bytes): 7z non-solid (`7z a -t7z -mx=0 -ms=off -mtc=off -mta=off -mtm=off -mhc=off`)
- `solid-images.cb7` (804 bytes): 7z solid Deflate (`7z a -t7z -m0=Deflate -ms=on -mtc=off -mta=off -mtm=off -mhc=off`)

## Compressed RAR4 fixtures (M2-T1.8 preflight)

These two minimal, redistributable compressed RAR4 (RAR 1.5 container,
method v29) fixtures contain real displayable images and are consumed offline
by Go tests without an external archiver at test runtime.

- Source repository: `https://github.com/ssokolow/rar-test-files`
- Exact commit: `16b785c2b1b504e99fc307676e5369a26d3ce060`
- Author / redistribution basis: Stephan Sokolow, dedicated to the public
  domain under CC0 1.0 Universal (`LICENSE.cc0` / `LICENSE.md`,
  `https://creativecommons.org/publicdomain/zero/1.0/`).
- Generator (from upstream `Makefile`): registered RAR 3.93 for DOS in DOSBox
  with `RAR32.EXE a -m5 -ep1 -t -ai -cl -tl` (plus `-s` for solid).
- Independent decoded-byte oracle: RAR 7.23 (also verified with RAR 7.12)
  on macOS arm64 (`rar t` passed and `rar x` produced identical bytes).

Committed files:

- `rar4-direct-images.cbr` (381 bytes, upstream `build/testfile.rar3.cbr`,
  SHA-256 `6598d1c5f7accfeefbda2bf03f934181486a42ea06a4d322d6016410d1a89cc1`):
  RAR4 magic `52 61 72 21 1a 07 00`, archive header flags `0x0000` (non-solid),
  compression `RAR 1.5(v29) -m5 -md=128k` (method byte `0x35`):
  - `testfile.jpg`: 220 bytes raw / 182 bytes packed (82%), CRC32 `DA70B16C`,
    SHA-256 `e514232511df1a4f4221a75c27523518c3c62a2fe6470fa56e430364428eecd1`,
    valid 2x2 grayscale JPEG.
  - `testfile.png`: 87 bytes raw / 84 bytes packed (96%), CRC32 `AFB0AC62`,
    SHA-256 `fdda20984cc1591419ec4583e24e72e4dba39d0b96608253f853a2dfb238ad1a`,
    valid 2x2 8-bit colormap PNG.
- `rar4-solid-images.cbr` (381 bytes, upstream `build/testfile.rar3.solid.cbr`,
  SHA-256 `610376cfa11ec11bf55cd117f5d5b83dd11dded6aad2f825b41dbe84d7f3098d`):
  RAR4 magic `52 61 72 21 1a 07 00`, archive header flags `0x0008` (`MHD_SOLID`),
  compression `RAR 1.5(v29) -m5 -md=1m` (method byte `0x35`):
  - `testfile.png`: 87 bytes raw / 84 bytes packed (96%), `HEAD_FLAGS=0x8080`,
    same decoded SHA-256/CRC32 as above.
  - `testfile.jpg`: 220 bytes raw / 182 bytes packed (82%), `HEAD_FLAGS=0x8090`
    (`LHD_SOLID` set; distinct compressed bitstream `c7 15 fe cf...` vs direct
    `e7 18 15 fe...`), same decoded SHA-256/CRC32 as above. Clearing `LHD_SOLID`
    and `MHD_SOLID` with refreshed header CRC16 fails decoding with
    `rardecode: bad file checksum`.

Note: RAR 7.12 and 7.23 cannot create compressed RAR4 archives (`-ma4` removed).
These pre-existing CC0 fixtures satisfy both direct and solid/dependent
compressed RAR4 offline coverage without requiring a RAR6 generator.
