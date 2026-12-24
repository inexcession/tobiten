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
