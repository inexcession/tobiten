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

Note: RAR 7.12 cannot create compressed RAR4 archives. Compressed RAR4 proof
remains tracked separately in M2-T1.8.
