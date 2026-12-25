#!/usr/bin/env python3
"""Recreate solid CB7 fixtures for M2-T1.2 using 7z 26.06 and zstd."""
from pathlib import Path
import struct
import subprocess
import tempfile
import zlib

OUT = Path(__file__).resolve().parent
SEVENZIP = "/opt/local/bin/7z"
ZSTD = "/opt/local/bin/zstd"


def fix_header_crcs(buf: bytearray) -> None:
    offset, size = struct.unpack_from("<QQ", buf, 12)
    struct.pack_into("<I", buf, 28, zlib.crc32(buf[32 + offset : 32 + offset + size]) & 0xFFFFFFFF)
    struct.pack_into("<I", buf, 8, zlib.crc32(buf[12:32]) & 0xFFFFFFFF)


def encode_u64(n: int) -> bytes:
    """Encode an integer using 7z's variable-length uint64 format."""
    if n < 0x80:
        return bytes([n])
    mask = 0x80
    for i in range(1, 8):
        if n < (1 << (7 * (i + 1))):
            top = n >> (8 * i)
            rest = (n & ((1 << (8 * i)) - 1)).to_bytes(i, "little")
            return bytes([mask | top]) + rest
        mask = (mask >> 1) | 0x80
    return bytes([0xFF]) + n.to_bytes(8, "little")


def build_solid_dups() -> None:
    # Equal-length placeholder names patched in UTF-16LE after 7z writes the archive.
    files = [
        ("aa1.png", "dup.png", b"first-dup-body"),
        ("aa2.png", "dup.png", b"second-dup-body!"),
        ("ComicInfo.xml", "ComicInfo.xml", b"<comic>solid</comic>"),
        ("notes.txt", "notes.txt", b"solid-notes"),
        (".hidden/skip.png", ".hidden/skip.png", b"hidden-data"),
        ("empty", "empty", b""),
    ]
    dirs = [".hidden", "empty-dir"]
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for d in dirs:
            (root / d).mkdir(parents=True, exist_ok=True)
        for name, _, body in files:
            p = root / name
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(body)
        archive = root / "solid-dups.cb7"
        subprocess.run(
            [
                SEVENZIP,
                "a",
                "-t7z",
                "-m0=Deflate",
                "-ms=on",
                "-mtc=off",
                "-mta=off",
                "-mtm=off",
                "-mhc=off",
                str(archive),
                ".",
            ],
            cwd=root,
            stdout=subprocess.DEVNULL,
            check=True,
        )
        buf = bytearray(archive.read_bytes())
        for old, new, _ in files:
            if old == new:
                continue
            assert len(old) == len(new), (old, new)
            old_b = old.encode("utf-16le") + b"\x00\x00"
            new_b = new.encode("utf-16le") + b"\x00\x00"
            assert buf.count(old_b) == 1, f"expected 1 occurrence of {old}, got {buf.count(old_b)}"
            buf = buf.replace(old_b, new_b)
        fix_header_crcs(buf)
        (OUT / "solid-dups.cb7").write_bytes(buf)


def build_solid_zstd() -> None:
    # Build a solid Deflate archive with 7z, decompress its single solid stream,
    # recompress with zstd, and swap the coder ID from Deflate (04 01 08) to
    # 7-Zip-zstd Zstandard (04 f7 11 01) with standard 5-byte properties.
    files = [
        ("1.png", b"zstd-page-one-" * 4),
        ("ComicInfo.xml", b"<comic>zstd-solid</comic>"),
        ("notes.txt", b"zstd-metadata-" * 3),
        ("2.png", b"zstd-page-two-" * 4),
        (".hidden/meta.txt", b"zstd-hidden-payload"),
        ("empty", b""),
    ]
    dirs = [".hidden", "empty-dir"]
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for d in dirs:
            (root / d).mkdir(parents=True, exist_ok=True)
        for name, body in files:
            p = root / name
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(body)
        archive = root / "deflate.cb7"
        subprocess.run(
            [
                SEVENZIP,
                "a",
                "-t7z",
                "-m0=Deflate",
                "-ms=on",
                "-mtc=off",
                "-mta=off",
                "-mtm=off",
                "-mhc=off",
                str(archive),
                ".",
            ],
            cwd=root,
            stdout=subprocess.DEVNULL,
            check=True,
        )
        raw = archive.read_bytes()
        offset, hdr_size = struct.unpack_from("<QQ", raw, 12)
        packed = raw[32 : 32 + offset]
        hdr = bytearray(raw[32 + offset : 32 + offset + hdr_size])

        unpacked = zlib.decompress(packed, -zlib.MAX_WBITS)
        zstd_packed = subprocess.run(
            [ZSTD, "-q", "-3", "-c"],
            input=unpacked,
            stdout=subprocess.PIPE,
            check=True,
        ).stdout

        # Update PackInfo size (0x06 0x00 0x01 0x09 <old_len> 0x00).
        old_pack = b"\x06\x00\x01\x09" + encode_u64(len(packed)) + b"\x00"
        new_pack = b"\x06\x00\x01\x09" + encode_u64(len(zstd_packed)) + b"\x00"
        assert hdr.count(old_pack) == 1, f"PackInfo pattern not unique for len={len(packed)}"
        hdr = hdr.replace(old_pack, new_pack)

        # Replace Deflate coder (0x0b 0x01 0x00 0x01 0x03 0x04 0x01 0x08) with Zstandard coder.
        # Flags 0x24: id length 4, has properties (5 bytes: v1.4 level 3).
        old_coder = b"\x0b\x01\x00\x01\x03\x04\x01\x08"
        new_coder = b"\x0b\x01\x00\x01\x24\x04\xf7\x11\x01\x05\x01\x04\x03\x00\x00"
        assert hdr.count(old_coder) == 1, "Deflate coder pattern not unique"
        hdr = hdr.replace(old_coder, new_coder)

        out = bytearray(32)
        out[0:8] = raw[0:8]
        struct.pack_into("<QQ", out, 12, len(zstd_packed), len(hdr))
        out.extend(zstd_packed)
        out.extend(hdr)
        fix_header_crcs(out)
        (OUT / "solid-zstd.cb7").write_bytes(out)


def build_mixed_streams() -> None:
    # Block 0: solid Deflate; Block 1: solid Copy.
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "1.png").write_bytes(b"deflate-page-one")
        (root / "2.png").write_bytes(b"deflate-page-two")
        (root / "ComicInfo.xml").write_bytes(b"<comic>mixed</comic>")
        (root / "notes.txt").write_bytes(b"copy-notes")
        archive = root / "mixed-streams.cb7"
        subprocess.run(
            [
                SEVENZIP,
                "a",
                "-t7z",
                "-m0=Deflate",
                "-ms=on",
                "-mtc=off",
                "-mta=off",
                "-mtm=off",
                "-mhc=off",
                str(archive),
                "1.png",
                "2.png",
            ],
            cwd=root,
            stdout=subprocess.DEVNULL,
            check=True,
        )
        subprocess.run(
            [
                SEVENZIP,
                "a",
                "-t7z",
                "-m0=Copy",
                "-ms=on",
                "-mtc=off",
                "-mta=off",
                "-mtm=off",
                "-mhc=off",
                str(archive),
                "ComicInfo.xml",
                "notes.txt",
            ],
            cwd=root,
            stdout=subprocess.DEVNULL,
            check=True,
        )
        (OUT / "mixed-streams.cb7").write_bytes(archive.read_bytes())


def build_empty_only() -> None:
    # Directory + zero-byte file archive with zero payload bytes for maxBytes==0 tests.
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "empty-dir").mkdir()
        (root / "empty").write_bytes(b"")
        archive = root / "empty-only.cb7"
        subprocess.run(
            [
                SEVENZIP,
                "a",
                "-t7z",
                "-m0=Copy",
                "-ms=off",
                "-mtc=off",
                "-mta=off",
                "-mtm=off",
                "-mhc=off",
                str(archive),
                ".",
            ],
            cwd=root,
            stdout=subprocess.DEVNULL,
            check=True,
        )
        (OUT / "empty-only.cb7").write_bytes(archive.read_bytes())


if __name__ == "__main__":
    build_solid_dups()
    build_solid_zstd()
    build_mixed_streams()
    build_empty_only()
