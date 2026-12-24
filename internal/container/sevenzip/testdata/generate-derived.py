#!/usr/bin/env python3
"""Recreate derived CB7 fixtures using 7z and the committed solid control."""
from pathlib import Path
import zlib, struct, subprocess, tempfile
out=Path(__file__).resolve().parent
def fix(b):
    offset,size=struct.unpack_from('<QQ',b,12)
    struct.pack_into('<I', b,28,zlib.crc32(b[32+offset:32+offset+size]))
    struct.pack_into('<I', b,8,zlib.crc32(b[12:32]))
b=bytearray((out/'solid-deflate.cb7').read_bytes())
assert b[69:76]==bytes.fromhex('080d0209040a01')
b[73]=12
struct.pack_into('<II',b,76,zlib.crc32(b'pagenon-page'),0)
fix(b)
(out/'empty-tail.cb7').write_bytes(b)
items=[('a'*20,'nested/ComicInfo.xml',b'nested-decoy'),('b'*13,'CoMiCiNfo.xml',b'first-root'),('c'*13,'comicinfo.XML',b'second-root'),('d.jxl','d.jxl',b'first jxl'),('e.jxl','e.jxl',b'second jxl'),('f.avif','f.avif',b'first avif'),('g.avif','g.avif',b'second avif')]
with tempfile.TemporaryDirectory() as temp:
    root=Path(temp)
    for name,_,body in items: (root/name).write_bytes(body)
    archive=root/'archive.7z'
    subprocess.run(['7z','a','-t7z','-mx=0','-ms=off','-mtc=off','-mta=off','-mtm=off','-mhc=off',str(archive),*[x[0] for x in items]],cwd=root,stdout=subprocess.DEVNULL,check=True)
    b=bytearray(archive.read_bytes())
    for old,new,_ in items:
        assert len(old)==len(new), (old,new)
        oldb=old.encode('utf-16le')+b'\0\0'; newb=new.encode('utf-16le')+b'\0\0'
        assert b.count(oldb)==1, old
        b=b.replace(oldb,newb)
    fix(b)
    (out/'selection.cb7').write_bytes(b)
