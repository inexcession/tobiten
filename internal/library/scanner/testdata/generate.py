#!/usr/bin/env python3
"""Generate tiny original archive fixtures for internal/library/scanner tests (M2-T1.6).

Requires:
  - RAR 7.12 (`rar`)
  - 7-Zip 26.06 (`/opt/local/bin/7z`)
  - Python 3

Tests read the committed archive bytes directly and never execute this script.
"""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import struct
import subprocess
import tempfile
import zlib

OUT = Path(__file__).resolve().parent
RAR = shutil.which("rar") or "rar"
SEVENZIP = "/opt/local/bin/7z" if Path("/opt/local/bin/7z").exists() else (shutil.which("7z") or "7z")

NON_SOLID_COMICINFO = (
    "<ComicInfo>"
    "<Series>Archive Atlas</Series>"
    "<Volume>1</Volume>"
    "<Number>2</Number>"
    "<Title>Non-Solid Control</Title>"
    "<Summary>Original scanner fixture.</Summary>"
    "<Publisher>Tobiten Fixtures</Publisher>"
    "<Genre>Sci-Fi</Genre>"
    "<Year>2026</Year>"
    "<Month>12</Month>"
    "<Day>25</Day>"
    "<Pages>"
    '<Page Image="0" Type="Deleted" />'
    '<Page Image="1" Type="FrontCover" />'
    "</Pages>"
    "</ComicInfo>"
).encode("utf-8")

SOLID_COMICINFO = (
    "<ComicInfo>"
    "<Series>Solid Saga</Series>"
    "<Volume>2</Volume>"
    "<Number>3</Number>"
    "<Title>Solid Control</Title>"
    "<Summary>Dependent solid metadata fixture.</Summary>"
    "<Publisher>Tobiten Fixtures</Publisher>"
    "<Genre>Adventure</Genre>"
    "<Year>2026</Year>"
    "<Month>12</Month>"
    "<Day>26</Day>"
    "<Pages>"
    '<Page Image="0" Type="Advertisement" />'
    '<Page Image="2" Type="FrontCover" />'
    "</Pages>"
    "</ComicInfo>"
).encode("utf-8")

RAR4_COMICINFO = (
    "<ComicInfo>"
    "<Series>Legacy Run</Series>"
    "<Volume>1</Volume>"
    "<Number>1</Number>"
    "<Title>RAR4 Stored Control</Title>"
    "</ComicInfo>"
).encode("utf-8")


def read_uvarint(b: bytes | bytearray, pos: int) -> tuple[int, int]:
    val = 0
    shift = 0
    while True:
        byte = b[pos]
        pos += 1
        val |= (byte & 0x7F) << shift
        if byte < 0x80:
            return val, pos
        shift += 7


def fix_rar5_header_crcs(data: bytes) -> bytes:
    """Recompute CRC32 for every RAR5 block header (used after equal-length renames)."""
    out = bytearray(data)
    pos = 8
    while pos < len(out):
        hdr_size, p = read_uvarint(out, pos + 4)
        hdr_end = p + hdr_size
        crc = zlib.crc32(out[pos + 4 : hdr_end]) & 0xFFFFFFFF
        struct.pack_into("<I", out, pos, crc)
        _, hp = read_uvarint(out, p)
        hflags, hp = read_uvarint(out, hp)
        if hflags & 0x0001:
            _, hp = read_uvarint(out, hp)
        data_size = 0
        if hflags & 0x0002:
            data_size, _ = read_uvarint(out, hp)
        pos = hdr_end + data_size
    return bytes(out)


def fix_7z_header_crcs(buf: bytearray) -> None:
    offset, size = struct.unpack_from("<QQ", buf, 12)
    struct.pack_into("<I", buf, 28, zlib.crc32(buf[32 + offset : 32 + offset + size]) & 0xFFFFFFFF)
    struct.pack_into("<I", buf, 8, zlib.crc32(buf[12:32]) & 0xFFFFFFFF)


def write_tree(root: Path, files: dict[str, bytes], dirs: list[str]) -> None:
    for d in dirs:
        (root / d).mkdir(parents=True, exist_ok=True)
    for rel, body in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(body)


def run(cmd: list[str], cwd: Path) -> None:
    subprocess.run(cmd, cwd=cwd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, check=True)


def build_rar_fixtures() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)

        # 1. non-solid-comic.cbr
        ns = base / "ns"
        ns.mkdir()
        write_tree(
            ns,
            {
                ".hidden/99.png": b"hidden-payload",
                "__MACOSX/98.png": b"macos-payload",
                "empty": b"",
                "nested/ComicInfo.xml": b"<ComicInfo><Series>Decoy</Series></ComicInfo>",
                "ComicInfo.xml": NON_SOLID_COMICINFO,
                "notes.txt": b"non-page-notes",
                "1.png": b"ns-page-one",
                "2.jxl": b"ns-page-two-jxl",
                "10.avif": b"ns-page-ten-avif",
            },
            [".hidden", "__MACOSX", "empty-dir", "nested"],
        )
        out_ns = OUT / "non-solid-comic.cbr"
        out_ns.unlink(missing_ok=True)
        run(
            [RAR, "a", "-idq", "-ma5", "-m3", "-s-", "-ts-", "-ep1", str(out_ns),
             ".hidden", "__MACOSX", "empty-dir", "nested", "empty", "notes.txt",
             "ComicInfo.xml", "1.png", "2.jxl", "10.avif"],
            ns,
        )

        # 2. solid-comic.cbr (order preserved with -ds so 01-lead.png precedes ComicInfo.xml,
        #    and dup.png/notes.txt/z-after.png follow ComicInfo.xml)
        so = base / "solid"
        so.mkdir()
        write_tree(
            so,
            {
                ".hidden/skip.png": b"solid-hidden-skip-payload-solid-hidden-skip-payload",
                "__MACOSX/skip.png": b"solid-macos-skip-payload-solid-macos-skip-payload",
                "empty": b"",
                "01-lead.png": b"solid-lead-page-payload-solid-lead-page-payload-01",
                "10.avif": b"solid-page-ten-avif-payload-solid-page-ten-avif-10",
                "2.jxl": b"solid-page-two-jxl-payload-solid-page-two-jxl-02",
                "nested/ComicInfo.xml": b"<ComicInfo><Series>Decoy</Series></ComicInfo>",
                "ComicInfo.xml": SOLID_COMICINFO,
                "du1.png": b"solid-dup-first-payload-solid-dup-first-payload-01",
                "du2.png": b"solid-dup-second-payload-solid-dup-second-payload!",
                "notes.txt": b"solid-notes-payload-solid-notes-payload-solid-note",
                "z-after.png": b"solid-after-comicinfo-payload-solid-after-payload!",
            },
            [".hidden", "__MACOSX", "empty-dir", "nested"],
        )
        out_solid = OUT / "solid-comic.cbr"
        out_solid.unlink(missing_ok=True)
        run(
            [RAR, "a", "-idq", "-ma5", "-m3", "-s", "-ds", "-ts-", "-ep1", str(out_solid),
             ".hidden", "__MACOSX", "empty-dir", "nested", "empty",
             "01-lead.png", "10.avif", "2.jxl", "ComicInfo.xml",
             "du1.png", "du2.png", "notes.txt", "z-after.png"],
            so,
        )
        # Patch equal-length placeholder names du1.png and du2.png -> dup.png.
        raw = out_solid.read_bytes()
        assert raw.count(b"du1.png") == 1 and raw.count(b"du2.png") == 1
        raw = raw.replace(b"du1.png", b"dup.png").replace(b"du2.png", b"dup.png")
        out_solid.write_bytes(fix_rar5_header_crcs(raw))

        # 3. solid-no-meta.cbr (no root ComicInfo.xml; nested decoy only)
        nm = base / "nometa"
        nm.mkdir()
        write_tree(
            nm,
            {
                ".hidden/skip.png": b"nometa-hidden-payload-nometa-hidden-payload-01",
                "empty": b"",
                "nested/ComicInfo.xml": b"<ComicInfo><Series>Decoy</Series></ComicInfo>",
                "notes.txt": b"nometa-notes-payload-nometa-notes-payload-01",
                "2.jxl": b"nometa-page-two-jxl-payload-nometa-page-two-02",
                "10.avif": b"nometa-page-ten-avif-payload-nometa-page-ten-10",
            },
            [".hidden", "empty-dir", "nested"],
        )
        out_nm = OUT / "solid-no-meta.cbr"
        out_nm.unlink(missing_ok=True)
        run(
            [RAR, "a", "-idq", "-ma5", "-m3", "-s", "-ds", "-ts-", "-ep1", str(out_nm),
             ".hidden", "empty-dir", "nested", "empty", "notes.txt", "2.jxl", "10.avif"],
            nm,
        )


def rar4_block(head_type: int, flags: int, body: bytes) -> bytes:
    header_without_crc = struct.pack("<BHH", head_type, flags, 7 + len(body)) + body
    crc16 = zlib.crc32(header_without_crc) & 0xFFFF
    return struct.pack("<H", crc16) + header_without_crc


def rar4_file_entry(name: str, data: bytes, is_dir: bool = False) -> bytes:
    name_bytes = name.encode("utf-8")
    flags = 0x8000  # LHD_LONG_BLOCK (has ADD_SIZE)
    if is_dir:
        flags |= 0x00E0  # LHD_DIRECTORY
        attr = 0x00000010
        data = b""
    else:
        attr = 0x00000020
    pack_size = len(data)
    unp_size = len(data)
    host_os = 2  # Windows
    file_crc = zlib.crc32(data) & 0xFFFFFFFF
    ftime = 0
    unp_ver = 20
    method = 0x30  # stored
    body = struct.pack(
        "<IIBI I B B H I",
        pack_size,
        unp_size,
        host_os,
        file_crc,
        ftime,
        unp_ver,
        method,
        len(name_bytes),
        attr,
    ) + name_bytes
    return rar4_block(0x74, flags, body) + data


def build_rar4_stored_fixture() -> None:
    sig = b"Rar!\x1a\x07\x00"
    main_hdr = rar4_block(0x73, 0x0000, b"\x00\x00\x00\x00\x00\x00")
    entries = [
        rar4_file_entry("ComicInfo.xml", RAR4_COMICINFO),
        rar4_file_entry("nested/ComicInfo.xml", b"<ComicInfo><Series>Decoy</Series></ComicInfo>"),
        rar4_file_entry(".hidden/x.png", b"hidden-rar4"),
        rar4_file_entry("empty-dir", b"", is_dir=True),
        rar4_file_entry("empty", b""),
        rar4_file_entry("1.png", b"rar4-page-one"),
        rar4_file_entry("2.jxl", b"rar4-page-two-jxl"),
    ]
    end_hdr = rar4_block(0x7B, 0x0000, b"")
    (OUT / "rar4-stored-comic.cbr").write_bytes(sig + main_hdr + b"".join(entries) + end_hdr)


def build_cb7_fixtures() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)

        # 1. non-solid-comic.cb7
        ns = base / "ns"
        ns.mkdir()
        write_tree(
            ns,
            {
                ".hidden/99.png": b"hidden-payload",
                "__MACOSX/98.png": b"macos-payload",
                "empty": b"",
                "nested/ComicInfo.xml": b"<ComicInfo><Series>Decoy</Series></ComicInfo>",
                "ComicInfo.xml": NON_SOLID_COMICINFO,
                "notes.txt": b"non-page-notes",
                "1.png": b"ns-page-one",
                "2.jxl": b"ns-page-two-jxl",
                "10.avif": b"ns-page-ten-avif",
            },
            [".hidden", "__MACOSX", "empty-dir", "nested"],
        )
        out_ns = OUT / "non-solid-comic.cb7"
        out_ns.unlink(missing_ok=True)
        run(
            [SEVENZIP, "a", "-t7z", "-mx=0", "-ms=off", "-mtc=off", "-mta=off", "-mtm=off", "-mhc=off",
             str(out_ns), "."],
            ns,
        )

        # 2. solid-comic.cb7 (ComicInfo.xml sits after 01-lead.png, 10.avif, 2.jxl
        #    and before dup.png, notes.txt, z-after.png)
        so = base / "solid"
        so.mkdir()
        write_tree(
            so,
            {
                ".hidden/skip.png": b"solid-hidden-skip-payload-solid-hidden-skip-payload",
                "__MACOSX/skip.png": b"solid-macos-skip-payload-solid-macos-skip-payload",
                "empty": b"",
                "01-lead.png": b"solid-lead-page-payload-solid-lead-page-payload-01",
                "10.avif": b"solid-page-ten-avif-payload-solid-page-ten-avif-10",
                "2.jxl": b"solid-page-two-jxl-payload-solid-page-two-jxl-02",
                "nested/ComicInfo.xml": b"<ComicInfo><Series>Decoy</Series></ComicInfo>",
                "ComicInfo.xml": SOLID_COMICINFO,
                "du1.png": b"solid-dup-first-payload-solid-dup-first-payload-01",
                "du2.png": b"solid-dup-second-payload-solid-dup-second-payload!",
                "notes.txt": b"solid-notes-payload-solid-notes-payload-solid-note",
                "z-after.png": b"solid-after-comicinfo-payload-solid-after-payload!",
            },
            [".hidden", "__MACOSX", "empty-dir", "nested"],
        )
        out_solid = OUT / "solid-comic.cb7"
        out_solid.unlink(missing_ok=True)
        run(
            [SEVENZIP, "a", "-t7z", "-m0=Deflate", "-ms=on", "-mtc=off", "-mta=off", "-mtm=off", "-mhc=off",
             str(out_solid), "."],
            so,
        )
        buf = bytearray(out_solid.read_bytes())
        for old in ("du1.png", "du2.png"):
            old_b = old.encode("utf-16le") + b"\x00\x00"
            new_b = "dup.png".encode("utf-16le") + b"\x00\x00"
            assert buf.count(old_b) == 1, f"expected 1 occurrence of {old}"
            buf = buf.replace(old_b, new_b)
        fix_7z_header_crcs(buf)
        out_solid.write_bytes(buf)

        # 3. solid-no-meta.cb7 (no root ComicInfo.xml; nested decoy only)
        nm = base / "nometa"
        nm.mkdir()
        write_tree(
            nm,
            {
                ".hidden/skip.png": b"nometa-hidden-payload-nometa-hidden-payload-01",
                "empty": b"",
                "nested/ComicInfo.xml": b"<ComicInfo><Series>Decoy</Series></ComicInfo>",
                "notes.txt": b"nometa-notes-payload-nometa-notes-payload-01",
                "2.jxl": b"nometa-page-two-jxl-payload-nometa-page-two-02",
                "10.avif": b"nometa-page-ten-avif-payload-nometa-page-ten-10",
            },
            [".hidden", "empty-dir", "nested"],
        )
        out_nm = OUT / "solid-no-meta.cb7"
        out_nm.unlink(missing_ok=True)
        run(
            [SEVENZIP, "a", "-t7z", "-m0=Deflate", "-ms=on", "-mtc=off", "-mta=off", "-mtm=off", "-mhc=off",
             str(out_nm), "."],
            nm,
        )


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    build_rar_fixtures()
    build_rar4_stored_fixture()
    build_cb7_fixtures()
    for name in sorted(os.listdir(OUT)):
        if name.endswith((".cbr", ".cb7")):
            print(f"{name}: {(OUT / name).stat().st_size} bytes")
