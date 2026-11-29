import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from zipfile import ZipFile
from scripts.verify_technical_packet import verify


class TechnicalPacketTests(unittest.TestCase):
    def make(self,root,wrong_member=False,unsafe=False):
        name='../outside' if unsafe else 'run/receipt.json';content=b'{"passed":true}'
        expected=hashlib.sha256(content).hexdigest()
        manifest=json.dumps({'files':{name:{'sha256':expected,'bytes':len(content)}}}).encode()
        sums=expected+'  '+name+'\n'+hashlib.sha256(manifest).hexdigest()+'  manifest.json\n'
        packet=root/'evidence.zip'
        with ZipFile(packet,'w') as archive:
            archive.writestr(name,b'changed' if wrong_member else content)
            archive.writestr('manifest.json',manifest);archive.writestr('SHA256SUMS',sums)
        return packet,hashlib.sha256(packet.read_bytes()).hexdigest()

    def test_all_members_and_published_archive_hash_are_checked(self):
        with tempfile.TemporaryDirectory() as temp:
            packet,sha=self.make(Path(temp));self.assertEqual(verify(packet,sha)['checksum_entries_verified'],2)
            with self.assertRaisesRegex(ValueError,'published archive hash'):verify(packet,'0'*64)

    def test_changed_member_is_rejected_even_with_matching_outer_hash(self):
        with tempfile.TemporaryDirectory() as temp:
            packet,sha=self.make(Path(temp),wrong_member=True)
            with self.assertRaisesRegex(ValueError,'Member checksum'):verify(packet,sha)

    def test_parent_traversal_is_rejected_without_extracting(self):
        with tempfile.TemporaryDirectory() as temp:
            packet,sha=self.make(Path(temp),unsafe=True)
            with self.assertRaisesRegex(ValueError,'unsafe archive'):verify(packet,sha)
