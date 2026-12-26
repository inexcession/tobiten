# CB7 fixtures

These archives contain original, short UTF-8 text as stand-ins for image bytes;
they are not real comics. Tests read the committed archives offline. They were
created with 7-Zip 26.06 on macOS; no archiver is needed to run tests. 7z names
are UTF-16, and the decoder exposes UTF-8 names with `/` appended to directories.

Reproduction (run from an empty temporary directory; `OUT` is an absolute path
to this directory):

```sh
mkdir -p non-solid/{nested,__MACOSX,.hidden,empty-dir} solid
printf 'page ten' > non-solid/10.avif
printf 'page two' > non-solid/2.jxl
printf 'unicode page' > non-solid/é.png
printf '<comic>root</comic>' > non-solid/ComicInfo.xml
printf 'nested' > non-solid/nested/ComicInfo.xml
printf 'hidden' > non-solid/.hidden/1.png
printf 'macos' > non-solid/__MACOSX/3.png
: > non-solid/empty
printf 'page' > solid/1.png
printf 'non-page' > solid/notes.txt
(cd non-solid && 7z a -t7z -mx=0 -ms=off -mtc=off -mta=off -mtm=off -mhc=off "$OUT/non-solid-control.cb7" .)
(cd solid && 7z a -t7z -m0=Deflate -ms=on -mtc=off -mta=off -mtm=off -mhc=off "$OUT/solid-deflate.cb7" .)
```

Create targets that do not yet exist; 7z otherwise updates them. Permissions,
7z versions and platform can affect archive bytes. `7z l -slt` reports seven
blocks and `Solid = -` for the first archive, and one block and `Solid = +`
for the second. The solid stream contains a page and a non-page payload.

Run `python3 generate-derived.py` in this directory to create the two
additional fixtures from the committed `solid-deflate.cb7` and 7z 26.06. The
script copies the solid control, retains its single Deflate block and two
substreams, changes the substream split from 4+8 bytes to 12+0, replaces their
CRCs with those of `pagenon-page` and the empty string, and refreshes the
next-header and start-header CRCs. The resulting `empty-tail.cb7` has a real
zero-byte substream after a 12-byte payload, while the original control stays
unchanged.

The script also creates `selection.cb7` with independent Copy streams. It
uses equal-length ASCII placeholder names, then replaces their UTF-16LE bytes
and refreshes both header CRCs. This preserves a nested decoy before two
differently cased root ComicInfo entries on case-insensitive filesystems, plus
two JXL and two AVIF pages. The tests consume committed fixtures and do not
invoke Python or 7z.

## Solid traversal fixtures (M2-T1.2)

Run `python3 generate-solid.py` in this directory (requires 7-Zip 26.06 at
`/opt/local/bin/7z` and `zstd` at `/opt/local/bin/zstd`) to recreate:

- `solid-dups.cb7` (360 bytes): one solid Deflate block with two directories
  (`.hidden/`, `empty-dir/`), one zero-byte file (`empty`), a hidden payload
  (`.hidden/skip.png`), `ComicInfo.xml`, two distinct `dup.png` entries patched
  from equal-length UTF-16LE placeholders (`aa1.png`, `aa2.png`), and
  `notes.txt`.
- `solid-zstd.cb7` (404 bytes): one solid Zstandard block using the
  7-Zip-zstd coder ID (`04 f7 11 01` with 5-byte property block
  `01 04 03 00 00`). Built from a 7z solid Deflate archive by decompressing
  its single stream, recompressing with `zstd -q -3 -c`, updating `PackInfo`
  and coder bytes, and refreshing both header CRCs. Contains `.hidden/`,
  `empty-dir/`, `empty`, `.hidden/meta.txt`, `1.png`, `2.png`, `ComicInfo.xml`,
  and `notes.txt`.
- `mixed-streams.cb7` (252 bytes): three blocks across two codecs — Block 0 is
  a solid Deflate stream (`1.png`, `2.png`), while Blocks 1 and 2 are Copy
  streams (`ComicInfo.xml`, `notes.txt`).
- `empty-only.cb7` (94 bytes): directory (`empty-dir/`) and zero-byte file (`empty`)
  with zero total payload bytes, for zero-budget acceptance testing.

## Encoded-header LZMA/LZMA2 control fixtures (M2-T1.10)

Created with 7-Zip 26.06 (`/opt/local/bin/7z`) on macOS from 20 synthetic text
files (`p01.txt`..`p20.txt`), each containing `page-XX-payload-data\n`. All
four archives use encoded headers (`idEncodedHeader` = `0x17`):

```sh
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/src"
for i in $(seq -w 1 20); do printf 'page-%s-payload-data\n' "$i" > "$TMP/src/p${i}.txt"; done
(cd "$TMP/src" && 7z a -t7z -m0=LZMA:d=64k -ms=off -mhc=on -mtc=off -mta=off -mtm=off "$OUT/direct-lzma-encoded.cb7" .)
(cd "$TMP/src" && 7z a -t7z -m0=LZMA:d=64k -ms=on  -mhc=on -mtc=off -mta=off -mtm=off "$OUT/solid-lzma-encoded.cb7" .)
(cd "$TMP/src" && 7z a -t7z -m0=LZMA2:d=64k -ms=off -mhc=on -mtc=off -mta=off -mtm=off "$OUT/direct-lzma2-encoded.cb7" .)
(cd "$TMP/src" && 7z a -t7z -m0=LZMA2:d=64k -ms=on  -mhc=on -mtc=off -mta=off -mtm=off "$OUT/solid-lzma2-encoded.cb7" .)
```

- `direct-lzma-encoded.cb7` (788 bytes): 20 blocks, `Solid = -`, `Method = LZMA:12`.
- `solid-lzma-encoded.cb7` (340 bytes): 1 block, `Solid = +`, `Method = LZMA:12`.
- `direct-lzma2-encoded.cb7` (762 bytes): 20 blocks, `Solid = -`, `Method = LZMA2:12`.
- `solid-lzma2-encoded.cb7` (343 bytes): 1 block, `Solid = +`, `Method = LZMA2:12`.
