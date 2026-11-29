#!/usr/bin/env python3
"""Verify the technical follow-up ZIP and every member without extracting it."""
import argparse
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile

ROOT=Path(__file__).resolve().parents[1]


def digest(source):
    h=hashlib.sha256()
    for block in iter(lambda:source.read(1024*1024),b''):h.update(block)
    return h.hexdigest()


def verify(packet,expected_sha256=None):
    if expected_sha256 is None:
        expected_sha256=json.loads((ROOT/'docs/evidence/CCT-technical-completion-20261129.json').read_text())['private_evidence_packet']['sha256']
    with Path(packet).open('rb') as source:actual=digest(source)
    if actual!=expected_sha256:raise ValueError('Packet differs from the published archive hash')
    with ZipFile(packet) as archive:
        names=archive.namelist()
        if len(names)!=len(set(names)) or any(name.startswith('/') or '..' in Path(name).parts for name in names):
            raise ValueError('Duplicate or unsafe archive member')
        manifest=json.loads(archive.read('manifest.json'))['files']
        rows=[line.split('  ',1) for line in archive.read('SHA256SUMS').decode().splitlines()]
        if len(rows)!=len({name for _,name in rows}):raise ValueError('Duplicate checksum member')
        sums={name:sha for sha,name in rows}
        if set(names)!=set(sums)|{'SHA256SUMS'} or set(names)!=set(manifest)|{'manifest.json','SHA256SUMS'}:
            raise ValueError('Archive inventory and manifest differ')
        for name,expected in sums.items():
            with archive.open(name) as source:found=digest(source)
            if found!=expected:raise ValueError('Member checksum mismatch: '+name)
            if name in manifest and manifest[name]!={'sha256':found,'bytes':archive.getinfo(name).file_size}:
                raise ValueError('Manifest size/content mismatch: '+name)
    return {'passed':True,'packet_sha256':actual,'checksum_entries_verified':len(sums),'files':len(names)}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('packet',type=Path)
    print(json.dumps(verify(p.parse_args().packet),indent=2))
