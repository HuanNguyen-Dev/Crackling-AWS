"""Exercise bounded range GETs and native rebasing with opaque synthetic keys."""
import json
import struct
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'modules/isslCreation'))
import artifacts
import assembly
sys.path.pop(0)

pytestmark = pytest.mark.skipif(sys.platform != 'linux', reason='Linux Lambda executable')


class Store:
    def __init__(self):
        self.data = {}
        self.reads = []
        self.s3 = self

    def put(self, key, data):
        self.data[key] = data
        return dict(key=key, size=len(data), etag=key)

    def get(self, obj, start, end):
        self.reads.append((obj['key'], start, end))
        return self.data[obj['key']][start:end]

    def upload(self, key, path):
        return self.put(key, path.read_bytes())

    def upload_part(self, Body, ContentLength, PartNumber, **kwargs):
        self.data[PartNumber] = Body.read()
        assert ContentLength == len(self.data[PartNumber])
        return {'ETag': 'part-etag'}


@pytest.fixture
def run(monkeypatch):
    monkeypatch.setattr(artifacts, 'BINARY', ROOT / 'layers/isslCreation/ISSL/isslCreateIndex')
    return Store(), SimpleNamespace(get_remaining_time_in_millis=lambda: 100_000)


def test_rebuilds_entire_slice_including_empty_buckets(run, tmp_path):
    store, context = run
    masks = tmp_path / 'masks'
    masks.write_text('00000000000011111111\n')
    keys = tmp_path / 'keys'
    runs = []
    full = bytearray()
    for i, values in enumerate([[0, 65535, 65536], [], [65536 * 80] * 135,
                                [65536 * 81, 65536 * 82, 2**40 - 1]]):
        keys.write_bytes(b''.join(v.to_bytes(5, 'big') for v in values))
        full.extend(keys.read_bytes())
        artifacts.native(context, 'build', keys, masks, tmp_path)
        runs.append(store.upload(str(i), tmp_path / '0.bin'))
    keys.write_bytes(full)
    expected_count = int(artifacts.native(context, 'single', keys, masks, tmp_path))
    expected = (tmp_path / 'index.issl').read_bytes()[32:]
    groups = json.loads(json.dumps(assembly.plan_slice(store, runs, target=3)))
    assert len(groups) >= 2
    lengths, payload, count = [], bytearray(), 0
    for i, group in enumerate(groups):
        store.reads.clear()
        result = assembly.join_group(store, context, tmp_path, f'task-{i}', group)
        count += result['count']
        lengths.extend(result['lengths'])
        payload.extend(store.data[result['obj']['key']])
        fetched = [k for k, start, end in store.reads if start >= artifacts.DIRECTORY]
        assert len(set(fetched)) == len(fetched)
    assert count == expected_count
    assert len(lengths) == 65536
    offsets = [0]
    for size in lengths:
        offsets.append(offsets[-1] + size)
    assert struct.pack('<65537Q', *offsets) + payload + bytes(-len(payload) % 8) == expected


def test_direct_upload_and_replay(run, tmp_path):
    store, context = run
    size = 5 * 1024**2
    data = bytes(1) + b'\x02' * (size - 1)
    obj = store.put('fragment', bytes(8) + struct.pack('<Q', size) * 65536 + data)
    group, = assembly.plan_slice(store, [obj])
    direct = dict(Bucket='test', Key='out', UploadId='upload', PartNumber=5)
    for _ in range(2):
        result = assembly.join_group(store, context, tmp_path, 'part', group, direct)
        assert result['etag'] == 'part-etag'
        assert 'obj' not in result
        assert store.data[5] == data
        assert result['count'] == result['size'] == size


def test_invalid_directories_and_empty_payload(run, tmp_path):
    store, context = run
    run = store.put('empty', bytes(artifacts.DIRECTORY))
    group, = assembly.plan_slice(store, [run])
    result = assembly.join_group(store, context, tmp_path, 'empty-group', group)
    assert result['count'] == result['size'] == result['obj']['size'] == 0
    invalid = store.put('bad', struct.pack('<QQ', 0, 5) + bytes(artifacts.DIRECTORY - 16))
    with pytest.raises(ValueError, match='Decreasing'):
        assembly.plan_slice(store, [invalid])
