import gzip
import io
import json
import random
import struct
import unittest
import zlib

from modules.isslCreation.chunking import prepare_chunk, read_chunk


def member(data):
    header = b'\x1f\x8b\x08\x1e' + bytes(6) + b'\x03\0xyzname\0comment\0'
    return header + struct.pack('<H', zlib.crc32(header) & 65535) + gzip.compress(data)[10:]


class ChunkTests(unittest.TestCase):
    def collect(self, raw, limit):
        state = None
        payload = bytearray()
        while True:
            chunk, state = read_chunk(lambda offset: io.BytesIO(raw[offset:]), state, limit)
            self.assertLessEqual(len(chunk), limit)
            payload.extend(chunk)
            if state is None:
                return payload
            state = json.loads(json.dumps(state))
            self.assertTrue(chunk)

    def test_plain_and_concatenated(self):
        data = random.Random(2).randbytes(120000)
        encoded = member(data) + gzip.compress(b'') + member(data)
        self.assertEqual(self.collect(data, 3333), data)
        self.assertEqual(self.collect(encoded, 3333), data + data)
        self.assertEqual(self.collect(encoded, len(data)), data + data)
        self.assertEqual(self.collect(b'', 1), b'')

    def test_dictionary_and_replay(self):
        rand = random.Random(18)
        data = b''.join(rand.randbytes(10000) * 2 for _ in range(100))
        encoded = gzip.compress(data)
        self.assertEqual(self.collect(encoded, 67000), data)
        self.assertEqual(self.collect(gzip.compress(b'x' * 500000), 50100), b'x' * 500000)
        _, state = read_chunk(lambda offset: io.BytesIO(encoded[offset:]), None, 67000)
        def retry():
            return read_chunk(lambda offset: io.BytesIO(encoded[offset:]), state, 67000)
        self.assertEqual(retry(), retry())

    def test_corruption(self):
        data = member(b'a' * 3000)
        for bad in (data[:-2], data[:-8]+b'12345678', data[:28]+b'xx'+data[30:]):
            with self.assertRaises(ValueError):
                self.collect(bad, 512)

    def test_short_reads_and_replay_crossing_block_boundary(self):
        class ShortBody(io.BytesIO):
            def read(self, n):
                return super().read(min(n, 181))

        data = random.Random(103).randbytes(16321) * 6
        encoded = gzip.compress(data)
        state, result = None, bytearray()
        for limit in (24997, 6858, 28517, len(data)):
            saved = json.dumps(state)
            chunk, state_out = read_chunk(lambda pos: ShortBody(encoded[pos:]), state, limit)
            self.assertEqual(saved, json.dumps(state))
            result.extend(chunk)
            state = state_out
        self.assertIsNone(state)
        self.assertEqual(result, data)

    def test_every_split(self):
        data = b'>one\r\nabcdefghijkl\nmnopqrstuvwx\n>long header\n123456789012345678901234567890'
        def windows(parts):
            found, carry = [], None
            for part in parts:
                normal, carry = prepare_chunk(part, carry)
                for line in normal.splitlines():
                    if not line.startswith(b'>'):
                        found.extend(line[i:i+23] for i in range(len(line)-22))
            return found
        expected = windows([data])
        self.assertEqual(len(expected), 10)
        for n in range(1, len(data)):
            self.assertEqual(windows([data[i:i+n] for i in range(0,len(data),n)]), expected)
