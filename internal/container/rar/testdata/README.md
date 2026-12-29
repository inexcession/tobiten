# CBR (RAR) fixtures

These archives contain original, short UTF-8 text as stand-ins for image bytes;
they are not real comics. Tests read the committed archives offline. They were
created with RAR 7.12 on macOS; no archiver executable is needed to run tests.
RAR 7.12 dropped RAR4 archive creation, so RAR4 signatures are exercised
synthetically in unit tests.

Fixtures:

- `non-solid-control.cbr` (461 bytes): RAR5 non-solid archive with directories
  (`.hidden`, `__MACOSX`, `empty-dir`, `nested`), zero-byte `empty`, hidden
  `.hidden/1.png`, `__MACOSX/3.png`, `10.avif`, `2.jxl`, root `ComicInfo.xml`,
  nested `nested/ComicInfo.xml`, and UTF-8 `é.png`.
- `non-solid-compressed.cbr` (111 bytes): RAR5 non-solid `-m3` archive with two
  compressed 64-byte entries (`a.png`, `b.png`), exercising compressed direct
  reads and concurrent `File.Open` calls.
- `solid-control.cbr` (293 bytes): RAR5 solid `-m3 -s -ds` archive with
  `.hidden/skip.txt`, zero-byte `empty`, `1.png`, `notes.txt`, `2.png`, and
  directories `.hidden` and `empty-dir`. Multiple positive payloads share the
  solid stream.
- `duplicate-names.cbr` (166 bytes): RAR5 non-solid `-m3` archive containing two
  distinct entries both named `a.png` (63 bytes and 60 bytes).
- `solid-duplicates.cbr` (139 bytes): RAR5 solid `-m3 -s -ds` archive containing
  two distinct entries both named `a.png` (63 bytes and 60 bytes).
- `encrypted-entry.cbr` (141 bytes): RAR5 non-solid `-m0 -ptestpass` archive
  with readable headers and an encrypted `1.png` payload.
- `encrypted-header.cbr` (238 bytes): RAR5 `-m0 -hptestpass` archive with
  encrypted headers.
- `symlink.cbr` (114 bytes): RAR5 `-m0 -ol` archive with regular `1.png` and
  Unix symlink `link.png -> /etc/passwd`.
- `empty-only.cbr` (79 bytes): RAR5 `-m0 -s-` archive containing only a
  directory `dir` and zero-byte file `empty`.
- `ppmd-valid-control.rar` (12,186 bytes, SHA-256
  `7005b3c6e169ae559f0183c5f0640fdd201b329cf61838c1ca45725949fe0e06`):
  RAR4 (`RAR 1.5(v29) -m5 -md=128k`) positive control containing a real 25 MiB
  PPMd-compressed member `LibarchiveAddingTest.html` (20,111 bytes, CRC32
  `5E05A663`, SHA-256
  `ee16390e87152d7dec632ae2b37566da6135966e46b5166e6f40a1c827fa61ad`, matches
  RAR 7.23/7.12 oracle). Sourced from `https://github.com/libarchive/libarchive`
  commit `2d3a853910193791ca11e71784542603e17f4924`, file
  `libarchive/test/test_read_format_rar_compress_best.rar.uu`, redistributed
  under BSD 2-Clause (see `ppmd-valid-control.LICENSE`).

Reproduction (run from an empty temporary directory; `OUT` is an absolute path
to this directory):

```sh
TMP=$(mktemp -d)
mkdir -p "$TMP/ns/.hidden" "$TMP/ns/__MACOSX" "$TMP/ns/empty-dir" "$TMP/ns/nested"
printf 'hidden' > "$TMP/ns/.hidden/1.png"
printf 'macos' > "$TMP/ns/__MACOSX/3.png"
printf 'page ten' > "$TMP/ns/10.avif"
printf 'page two' > "$TMP/ns/2.jxl"
printf '<comic>root</comic>' > "$TMP/ns/ComicInfo.xml"
printf 'nested' > "$TMP/ns/nested/ComicInfo.xml"
printf 'unicode page' > "$TMP/ns/é.png"
: > "$TMP/ns/empty"
(cd "$TMP/ns" && rar a -idq -ma5 -m3 -s- -ts- -ep1 -r "$OUT/non-solid-control.cbr" .hidden __MACOSX empty-dir nested empty 10.avif 2.jxl ComicInfo.xml é.png)

mkdir -p "$TMP/comp"
printf 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' > "$TMP/comp/a.png"
printf 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' > "$TMP/comp/b.png"
(cd "$TMP/comp" && rar a -idq -ma5 -m3 -s- -ts- -ep1 "$OUT/non-solid-compressed.cbr" a.png b.png)

mkdir -p "$TMP/solid/.hidden" "$TMP/solid/empty-dir"
: > "$TMP/solid/empty"
printf 'hidden-hidden-hidden-hidden-hidden-hidden-hidden' > "$TMP/solid/.hidden/skip.txt"
printf 'page1-page1-page1-page1-page1-page1-page1-page1' > "$TMP/solid/1.png"
printf 'notes-notes-notes-notes-notes-notes-notes-notes' > "$TMP/solid/notes.txt"
printf 'page2-page2-page2-page2-page2-page2-page2-page2' > "$TMP/solid/2.png"
(cd "$TMP/solid" && rar a -idq -ma5 -m3 -s -ds -ts- -ep1 -r "$OUT/solid-control.cbr" .hidden empty-dir empty 1.png notes.txt 2.png)

mkdir -p "$TMP/enc"
printf 'secret page content' > "$TMP/enc/1.png"
(cd "$TMP/enc" && rar a -idq -ma5 -m0 -s- -ts- -ep1 -ptestpass "$OUT/encrypted-entry.cbr" 1.png)
(cd "$TMP/enc" && rar a -idq -ma5 -m0 -s- -ts- -ep1 -hptestpass "$OUT/encrypted-header.cbr" 1.png)

mkdir -p "$TMP/sym"
printf 'real-page' > "$TMP/sym/1.png"
ln -s /etc/passwd "$TMP/sym/link.png"
(cd "$TMP/sym" && rar a -idq -ma5 -m0 -s- -ts- -ep1 -ol "$OUT/symlink.cbr" 1.png link.png)

mkdir -p "$TMP/e/dir"
: > "$TMP/e/empty"
(cd "$TMP/e" && rar a -idq -ma5 -m0 -s- -ts- -ep1 "$OUT/empty-only.cbr" dir empty)
```

`duplicate-names.cbr` and `solid-duplicates.cbr` were created from equal-length
placeholder names `a.png` (`first-duplicate-payload-first-duplicate-payload-first-duplicate`)
and `b.png` (`second-duplicate-payload-second-duplicate-payload-second-dup`)
archived with `rar a -idq -ma5 -m3 -s- -ts- -ep1` (and `-s -ds` for the solid
variant), then replacing `b.png` with `a.png` inside the second file block
header and recomputing its RAR5 header CRC32.
