"""Run with python3 tests/test_native_build.py on Linux x86_64."""
from collections import Counter, defaultdict
from pathlib import Path
import random
import re
import struct
import subprocess
import sys
import tempfile
import unittest

EXE = Path(__file__).resolve().parents[1] / 'layers/isslCreation/ISSL/isslCreateIndex'
DIRECTORY = 65537 * 8


def invoke(*args, check=True):
    return subprocess.run([EXE, *args], check=check, capture_output=True)


def pack(sequence):
    return int(''.join(str('ACGT'.index(c)) for c in sequence), 4).to_bytes(5, 'big')


def reference(records):
    forward = r'(?=([ACG][ACGT]{19}[ACGT][AG]G))'
    reverse = r'(?=(C[CT][ACGT][ACGT]{19}[TGC]))'
    complement = str.maketrans('ACGT', 'TGCA')
    sites = []
    for record in records:
        sites.extend(m[:20] for m in re.findall(forward, record))
        sites.extend(m[:20].translate(complement)[::-1] for m in re.findall(reverse, record))
    return sorted(sites)


def leb(n):
    return bytes([n]) if n < 128 else bytes([128 | (n & 127)]) + leb(n >> 7)


def expected_slice(sites, mask):
    buckets = defaultdict(bytearray)
    previous = defaultdict(int)
    positions = [i for i in range(20) if mask & (1 << i)]
    for key, count in sorted(Counter(sites).items()):
        bucket = sum('ACGT'.index(key[i]) << (2 * j) for j, i in enumerate(positions))
        residual = int(''.join(str('ACGT'.index(c)) for i, c in enumerate(key)
                               if i not in positions), 4)
        buckets[bucket] += leb(2 * (residual - previous[bucket]) + (count != 1))
        if count != 1:
            buckets[bucket] += leb(count)
        previous[bucket] = residual
    payload = bytearray()
    offsets = [0]
    for i in range(65536):
        payload += buckets.get(i, b'')
        offsets.append(len(payload))
    return struct.pack('<65537Q', *offsets) + payload


@unittest.skipUnless(sys.platform.startswith('linux'), 'Linux Lambda executable')
class NativeBuild(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.keys = self.path / 'keys'

    def test_extract_and_full_index(self):
        rng = random.Random(50)
        records = [''.join(rng.choices('ACGT', k=6000)), 'G' * 200, 'C' * 200,
                   'A' * 21, 'GG', 'C' * 22 + 'N' + 'G' * 22]
        src = self.path / 'input'
        src.write_text(''.join(f'>r{i}\n{s[:11].lower()}\r\n{s[11:]}\n'
                               for i, s in enumerate(records)))
        sites = reference(records)
        invoke('extract', src, self.keys)
        self.assertEqual(self.keys.read_bytes(), b''.join(map(pack, sites)))
        masks = list(map(int, invoke('masks').stdout.split()))
        self.assertEqual(len(set(masks)), 20)
        self.assertTrue(all(bin(mask).count('1') == 8 for mask in masks))
        self.assertEqual(int(invoke('single', self.keys, '-', self.path).stdout), len(set(sites)))
        self.assertEqual((self.path / 'records.offtargets').read_text().splitlines(), sites)
        raw = (self.path / 'index.issl').read_bytes()
        self.assertEqual(struct.unpack_from('<23Q', raw), (len(set(sites)), 20, 20, *masks))
        offset = 23 * 8
        for mask in masks:
            data = expected_slice(sites, mask)
            data += bytes(-len(data) % 8)
            self.assertEqual(raw[offset:offset + len(data)], data)
            offset += len(data)
        self.assertEqual(offset, len(raw))

    def test_split_window_ownership(self):
        seq = 'C' * 100 + 'A' * 100 + 'G' * 100
        keys = []
        for pos in range(0, len(seq), 37):
            src = self.path / 'in'
            src.write_text(seq[max(pos-22, 0):pos+37])
            invoke('extract', src, self.keys)
            data = self.keys.read_bytes()
            keys.extend(data[i:i+5] for i in range(0, len(data), 5))
        self.assertEqual(sorted(keys), list(map(pack, reference([seq]))))

    def test_range_join_and_empty(self):
        config = self.path / 'masks'
        config.write_text('00000000000011111111\n11111111000000000000\n')
        parts = []
        sites = []
        for batch in [['A' * 20, 'A' * 19 + 'C'], [], ['A' * 19 + 'G'] * 300, ['A' * 8 + 'T' * 12]]:
            sites += batch
            self.keys.write_bytes(b''.join(map(pack, reversed(batch))))
            result = invoke('build', self.keys, config, self.path, '1', '2')
            self.assertEqual(int(result.stdout), len(set(batch)))
            self.assertFalse((self.path / '0.bin').exists())
            fragment = (self.path / '1.bin').read_bytes()
            self.assertEqual(fragment, expected_slice(batch, 255))
            parts.append(fragment[DIRECTORY:])
        src, dst = self.path / 'in', self.path / 'out'
        src.write_bytes(struct.pack('<I', len(parts)) +
                        b''.join(struct.pack('<I', len(p)) + p for p in parts) + bytes(4))
        self.assertEqual(int(invoke('join', src, dst).stdout), len(set(sites)))
        expected = expected_slice(sites, 255)[DIRECTORY:]
        self.assertEqual(dst.read_bytes(), struct.pack('<I', len(expected)) + expected + bytes(4))

    def test_reject_corrupt_files(self):
        self.keys.write_bytes(b'x')
        self.assertNotEqual(invoke('single', self.keys, '-', self.path, check=False).returncode, 0)
        for malformed in [b'x', b'\x80', b'\x00\x00', b'\x01\x00', b'\xff' * 6]:
            data = struct.pack('<II', 1, len(malformed)) + malformed if malformed != b'x' else malformed
            self.keys.write_bytes(data)
            self.assertNotEqual(invoke('join', self.keys, self.path / 'out', check=False).returncode, 0)


if __name__ == '__main__':
    unittest.main()
