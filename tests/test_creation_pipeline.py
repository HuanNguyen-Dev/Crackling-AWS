"""Linux integration tests for both native creation routes, using in-memory S3."""
import gzip
import importlib.util
import json
import os
from pathlib import Path
import random
import shutil
import struct
import subprocess
import sys
from types import SimpleNamespace

import pytest

moto = pytest.importorskip('moto')
boto3 = pytest.importorskip('boto3')
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'modules/isslCreation'))
import artifacts
import pipeline
sys.path.pop(0)

pytestmark = pytest.mark.skipif(sys.platform != 'linux', reason='Linux Lambda executable')
CONTEXT = SimpleNamespace(get_remaining_time_in_millis=lambda: 900_000)


@pytest.fixture
def store(monkeypatch):
    monkeypatch.setattr(artifacts, 'BINARY', ROOT / 'layers/isslCreation/ISSL/isslCreateIndex')
    monkeypatch.setenv('SINGLE_LIMIT_MIB', '650')
    with moto.mock_aws():
        client = boto3.client('s3', region_name='us-east-1')
        client.create_bucket(Bucket='test-reference-bucket')
        yield artifacts.Store(client, 'test-reference-bucket')


def run_stages(store, genome, fallback):
    step = ('start', [dict(fallback=fallback)], {})
    stages = []
    while step:
        stage, tasks, meta = json.loads(json.dumps(step))
        stages.append((stage, len(tasks)))
        assert len(stages) < 30
        results = [pipeline.work(store, CONTEXT, genome, f'{genome}/temp/{len(stages)}/{i}',
                                 stage, task)
                   for i, task in enumerate(tasks)]
        step = pipeline.advance(store, CONTEXT, genome, genome, stage, tasks,
                                json.loads(json.dumps(results)), meta)
    outputs = [store.s3.get_object(Bucket=store.bucket, Key=pipeline.output(genome, ext))['Body'].read()
               for ext in ('offtargets', 'issl')]
    return stages, outputs


@pytest.fixture
def equivalent_indexes(store, monkeypatch):
    rng = random.Random(45)
    data = ''.join(rng.choices('ACGT', k=1200)).encode()
    plain = b'>second\n' + data[:300] + b'\n>third\n' + b'C' * 80
    compressed = gzip.compress(b'>first\n' + data[:300]) + gzip.compress(data[300:] + b'\n')
    for genome in ['single', 'distributed']:
        store.put(f'{genome}/fasta/input.fna.gz', compressed)
        store.put(f'{genome}/fasta/input.fna', plain)
    stages, expected = run_stages(store, 'single', False)
    assert stages == [('start', 1)]
    assert len(expected[0].splitlines()) > len(set(expected[0].splitlines())) > 5
    monkeypatch.setattr(artifacts, 'CHUNK', 198)
    monkeypatch.setattr(artifacts, 'SAMPLE', 8)
    planner = artifacts.range_plans
    monkeypatch.setattr(artifacts, 'range_plans', lambda runs: planner(runs, target=128))
    stages, actual = run_stages(store, 'distributed', True)
    assert [s for s, _ in stages] == [
        'start', 'scan', 'extract', 'range', 'plan', 'join', 'seal', 'transfer']
    assert dict(stages)['range'] > 1
    assert dict(stages)['extract'] > 2
    assert expected == actual
    return expected[0].decode().splitlines()


def test_distributed_reproduces_single_unfragmented_reference(equivalent_indexes):
    assert equivalent_indexes == sorted(equivalent_indexes)


def handler(name):
    path = ROOT / 'modules' / name / 'lambda_function.py'
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_mapper_score_parity(store, equivalent_indexes, monkeypatch, tmp_path):
    cpu = Path('/proc/cpuinfo').read_text().split()
    if 'avx2' not in cpu or 'popcnt' not in cpu:
        pytest.skip('The packaged Mapper needs AVX2 and POPCNT')
    monkeypatch.setenv('AWS_DEFAULT_REGION', 'us-east-1')
    monkeypatch.setenv('BUCKET', store.bucket)
    monkeypatch.setenv('TARGET_SCAN_QUEUE', 'unused')
    monkeypatch.setenv('SCORE_THRESHOLD', '0')
    monkeypatch.setenv('SCORE_METHOD', 'and')
    monkeypatch.setenv('MAX_GUIDES_PER_MAPPER', '95')
    sqs = boto3.client('sqs', region_name='us-east-1')
    queue = sqs.create_queue(QueueName='fixture-mapper')['QueueUrl']
    monkeypatch.setenv('MAPPER_QUEUE', queue)
    coordinator, dispatcher, mapper = map(handler, ['isslCoordinator', 'isslDispatcher', 'isslMapper'])
    boost = tmp_path / 'boost'
    boost.mkdir()
    for lib in (ROOT / 'layers/lib/lib').glob('libboost*.so*'):
        (boost / lib.name).symlink_to(lib)
    monkeypatch.setenv('LD_LIBRARY_PATH', str(boost))
    monkeypatch.setenv('OMP_NUM_THREADS', '1')
    binary = tmp_path / 'mapper'
    shutil.copyfile(os.getenv('TEST_MAPPER_BINARY', ROOT / 'layers/isslMapper/mapper'), binary)
    binary.chmod(0o700)
    libraries = subprocess.run(['ldd', binary], text=True, capture_output=True)
    if 'not found' in libraries.stdout:
        pytest.skip('Mapper requires the Lambda runtime libraries or TEST_MAPPER_BINARY')
    mapper.MAPPER_BINARY = str(binary)
    # Include exact matches, near matches, and an absent key. Require
    # nontrivial output to avoid passing simply because both slices are empty.
    seq = equivalent_indexes[len(equivalent_indexes) // 2]
    near = ('A' if seq[0] != 'A' else 'C') + seq[1:]
    guides = [dict(TargetID=i, Sequence=value)
              for i, value in enumerate([seq, near, 'A' * 20, 'G' * 19 + 'C'])]
    outputs = []
    for genome in ('single', 'distributed'):
        key = pipeline.output(genome, 'issl')
        head = store.s3.head_object(Bucket=store.bucket, Key=key)
        layout, shards = coordinator._read_issl_layout(key, head['ContentLength'], head['ETag'])
        assert layout['offtargetsCount'] == len(set(equivalent_indexes))
        source = dict(bucket=store.bucket, key=key, etag=head['ETag'])
        dispatcher._dispatch('job', genome, guides, dict(layout=layout, shards=shards, issl=source))
        record, = sqs.receive_message(QueueUrl=queue)['Messages']
        task = mapper._parse_task({'body': record['Body']})
        index, requests = mapper._materialize_index(task, tmp_path)
        assert requests > 0
        query = mapper._write_query(task['guides'], tmp_path)
        scores = mapper._run_mapper(task, tmp_path, index, query, timeout=30)
        outputs.append(mapper._parse_scores(task, scores))
    assert outputs[0] == outputs[1]
    assert len({row['mit'] for row in outputs[0]}) > 1
    assert len({row['cfd'] for row in outputs[0]}) > 1


def test_empty_reference_seals_empty_text_and_index_directories(store):
    store.put('empty/fasta/test.fna.gz', gzip.compress(b'>test\nNNNN\n'))
    _, (lines, index) = run_stages(store, 'empty', True)
    assert lines == b''
    assert struct.unpack_from('<3Q', index) == (0, 20, 20)
    assert index[23 * 8:] == bytes(20 * artifacts.DIRECTORY)


def test_skewed_range_with_a_rare_key_and_unsplittable_run(store, monkeypatch):
    for genome in ['normal', 'skewed']:
        store.put(f'{genome}/fasta/input.fna.gz',
                  gzip.compress(b'>repeat\n' + b'G' * 500 + b'\n>one\n' + b'A' * 22 + b'G'))
    _, expected = run_stages(store, 'normal', False)
    monkeypatch.setattr(artifacts, 'LIMIT', 8)
    stages, actual = run_stages(store, 'skewed', True)
    assert sum(stage == 'range' for stage, _ in stages) == 2
    assert expected == actual


def test_direct_interior_and_staged_seams_preserve_part_order(store):
    genome = 'direct'
    target = pipeline.upload(store, genome, 'issl', 'build')
    meta = dict(index=target, legacy=[], text=pipeline.upload(store, genome, 'offtargets', 'build'))
    size = 5 * artifacts.MIB
    groups = [[dict(lower=size, upper=size)] * 3]
    tasks = pipeline.joins(store, groups, [dict(runs=[])], meta)
    assert tasks[0]['direct'] is tasks[-1]['direct'] is None
    direct = tasks[1]['direct']
    assert direct['PartNumber'] == 2
    middle = store.s3.upload_part(**direct, Body=b'b' * size)
    parts = [store.put('first', b'a' * size), dict(etag=middle['ETag'], size=size),
             store.put('last', b'c' * size)]
    tasks = pipeline.transfers(parts, meta)
    assert [task['number'] for task in tasks] == [1, 3]
    receipts = [pipeline.work(store, CONTEXT, genome, 'unused', 'transfer', task) for task in tasks]
    for _ in range(2):
        assert pipeline.advance(store, CONTEXT, genome, 'build', 'transfer',
                                tasks, receipts, meta) is None
    body = store.s3.get_object(Bucket=store.bucket, Key=target['key'])['Body'].read()
    assert body == b'a' * size + b'b' * size + b'c' * size
