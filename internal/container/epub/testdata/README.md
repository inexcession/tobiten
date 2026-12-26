# EPUB test fixtures

Original, deterministic offline fixtures for `internal/container/epub`:

- `nested.epub`: minimal EPUB 3.0 archive with stored `mimetype` as entry 0,
  an unsupported rootfile preceding the selected nested Unicode OPF
  (`OPS/書籍/package.opf`), a second OPF (`OPS/alt.opf`) that must not be
  selected, percent-escaped ASCII and Unicode manifest hrefs, a parent-step
  reference resolving inside the archive root (`../../root-extra.xhtml`), a
  non-linear spine item, and linked CSS/SVG/PNG assets.
- `incidental-opf.cbz`: ordinary CBZ comic archive containing `001.png`,
  `002.png`, `ComicInfo.xml`, and an incidental `OEBPS/content.opf` member to
  verify EPUB sniffing never steals CBZ archives.
