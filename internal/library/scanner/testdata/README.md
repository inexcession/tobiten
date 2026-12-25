# Scanner archive fixtures (M2-T1.6)

Original, tiny synthetic comic archives used by `internal/library/scanner`
unit and PostgreSQL integration tests. Tests read committed bytes directly and
never invoke external archivers or Python.

Generated with `python3 generate.py` on macOS using:
- RAR 7.12 (`rar`)
- 7-Zip 26.06 (`/opt/local/bin/7z`)
- Python 3 (also generates the stored RAR4 control with valid header CRC16 and
  file data CRC32; RAR 7.12 dropped RAR4 archive creation)

Fixtures:

- `non-solid-comic.cbr` / `non-solid-comic.cb7`: non-solid archives with root
  `ComicInfo.xml` (`Series=Archive Atlas`, `Volume=1`, `Number=2`, page 0
  `Deleted`, page 1 `FrontCover`), nested decoy `nested/ComicInfo.xml`,
  hidden `.hidden/99.png`, `__MACOSX/98.png`, `empty-dir/`, zero-byte `empty`,
  `notes.txt`, and pages `1.png`, `2.jxl`, `10.avif`.
- `solid-comic.cbr` / `solid-comic.cb7`: solid archives where `ComicInfo.xml`
  (`Series=Solid Saga`, `Volume=2`, `Number=3`, page 0 `Advertisement`,
  page 2 `FrontCover`) depends on preceding solid stream payloads
  (`01-lead.png`, `10.avif`, `2.jxl`) and precedes duplicate `dup.png` entries,
  `notes.txt`, and trailing `z-after.png`. Duplicate names are patched from
  equal-length placeholders `du1.png`/`du2.png` with refreshed CRCs.
- `solid-no-meta.cbr` / `solid-no-meta.cb7`: solid archives containing only a
  nested decoy `nested/ComicInfo.xml` and no root `ComicInfo.xml`, verifying
  header-only inspection without decoding solid payloads.
- `rar4-stored-comic.cbr`: valid stored (`method=0x30`) RAR4 control with root
  `ComicInfo.xml` (`Series=Legacy Run`, `Volume=1`, `Number=1`), nested decoy,
  `.hidden/x.png`, `empty-dir`, zero-byte `empty`, `1.png`, and `2.jxl`.
  Compressed RAR4 fixture coverage remains an explicit pre-production check.
