"""Bounded I/O and native commands shared by both ISSL creation routes."""
import bisect
import json
import os
import shutil
import subprocess
from contextlib import closing
from pathlib import Path

from chunking import prepare_chunk, read_chunk

MIB = 1024 ** 2
CHUNK = 64 * MIB
SAMPLE = 8192
LIMIT = 40_000_000
SINGLE_MAX_RECORDS = 102_000_000
DIRECTORY = 8 * (65536 + 1)
BINARY = '/opt/ISSL/isslCreateIndex'


def native(context, *args):
    seconds = context.get_remaining_time_in_millis() / 1000 - 45
    if seconds < 1:
        raise TimeoutError('Insufficient invocation time for native command')
    return subprocess.check_output([BINARY, *args], timeout=seconds, text=True).strip()


class Store:
    def __init__(self, client, bucket):
        self.s3 = client
        self.bucket = bucket

    def put(self, key, data):
        size = len(data) if isinstance(data, bytes) else os.fstat(data.fileno()).st_size
        response = self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)
        return dict(key=key, size=size, etag=response['ETag'])

    def save(self, key, value):
        return self.put(key, json.dumps(value, separators=(',', ':')).encode())

    def upload(self, key, path):
        with path.open('rb') as body:
            return self.put(key, body)

    def open(self, obj, start=0, end=None):
        args = dict(Bucket=self.bucket, Key=obj['key'], IfMatch=obj['etag'])
        if start or end is not None:
            args['Range'] = f"bytes={start}-{'' if end is None else end - 1}"
        return self.s3.get_object(**args)['Body']

    def get(self, obj, start=0, end=None):
        if end is None:
            end = obj['size']
        if end == start:
            return b''
        with closing(self.open(obj, start, end)) as body:
            data = body.read()
        if len(data) != end - start:
            raise IOError('Incomplete source range')
        return data

    def load(self, obj):
        return json.loads(self.get(obj))

    def inputs(self, genome):
        objects = []
        for page in self.s3.get_paginator('list_objects_v2').paginate(
                Bucket=self.bucket, Prefix=f'{genome}/fasta/'):
            objects.extend(dict(key=o['Key'], size=o['Size'], etag=o['ETag'])
                           for o in page.get('Contents', []) if o['Size'])
        if not objects:
            raise ValueError('No genome files')
        return objects


def chunk(store, source, state, carry):
    data, next_state = read_chunk(lambda start: store.open(source, start), state, CHUNK)
    normalized, next_carry = prepare_chunk(data, carry)
    return normalized, next_state, next_carry


def extract_file(context, tmp, data):
    src = tmp / 'input.fa'
    src.write_bytes(data)
    out = tmp / 'packed'
    native(context, 'extract', src, out)
    src.unlink()
    return out


def single(store, context, tmp, genome, sources):
    """Return False before exceeding local capacity. No partial file signals success."""
    keys = tmp / 'all.keys'
    try:
        with keys.open('wb') as dest:
            for source in sources:
                state = carry = None
                while True:
                    if context.get_remaining_time_in_millis() < 180000:
                        return False
                    data, state, carry = chunk(store, source, state, carry)
                    packed = extract_file(context, tmp, data)
                    if dest.tell() + packed.stat().st_size > 5 * SINGLE_MAX_RECORDS:
                        return False
                    with packed.open('rb') as f:
                        shutil.copyfileobj(f, dest)
                    packed.unlink()
                    if state is None:
                        break
        native(context, 'single', keys, '-', tmp)
    except (subprocess.TimeoutExpired, TimeoutError):
        return False
    except subprocess.CalledProcessError as ex:
        if ex.returncode != -9:
            raise
        return False
    if context.get_remaining_time_in_millis() < 120000:
        return False
    output = f'{genome}/issl/{genome}'
    if (tmp / 'records.offtargets').stat().st_size != keys.stat().st_size // 5 * 21:
        raise ValueError('Incomplete single build')
    store.upload(output + '.offtargets', tmp / 'records.offtargets')
    store.upload(output + '.issl', tmp / 'index.issl')
    return True


def scan(store, context, prefix, sources, cursor):
    # Store restart points, not decompressed FASTA. Workers read their own pinned ranges.
    point = cursor.copy()
    jobs = []
    while point['file'] < len(sources) and len(jobs) < 64:
        source = sources[point['file']]
        _, state, carry = chunk(store, source, point.get('state'), point.get('carry'))
        jobs.append(store.save(f"{prefix}/checkpoint-{len(jobs)}", dict(source=source, **point)))
        point = (dict(file=point['file'] + 1) if state is None
                 else dict(file=point['file'], state=state, carry=carry))
        if context.get_remaining_time_in_millis() < 120000:
            break
    return dict(jobs=jobs, cursor=point if point['file'] < len(sources) else None)


def extract(store, context, tmp, prefix, checkpoint):
    task = store.load(checkpoint)
    data, _, _ = chunk(store, task['source'], task.get('state'), task.get('carry'))
    path = extract_file(context, tmp, data)
    obj = store.upload(prefix + '/keys', path)
    # Sparse fence keys bound each range GET to at most two extra sample blocks.
    with path.open('rb') as f:
        samples = []
        for offset in range(0, obj['size'], SAMPLE * 5):
            f.seek(offset)
            samples.append(int.from_bytes(f.read(5), 'big'))
    return dict(obj=obj, samples=samples)


def range_plans(runs, target=LIMIT):
    samples = sorted(value for run in runs for value in run['samples'])
    # Keep equal keys in one half-open interval, even at duplicate quantiles.
    stride = max(1, target // SAMPLE)
    cuts = sorted(set([0, *samples[stride::stride], 1 << 40]))
    for low, high in zip(cuts, cuts[1:]):
        spans = []
        for run in runs:
            obj, keys = run['obj'], run['samples']
            start = max(0, bisect.bisect_left(keys, low) - 1) * SAMPLE * 5
            end = min(obj['size'], bisect.bisect_left(keys, high) * SAMPLE * 5)
            if start < end:
                spans.append([obj, start, end])
        yield dict(low=low, high=high, spans=spans)


def lower_bound(data, value):
    left, right = 0, len(data) // 5
    while left < right:
        mid = (left + right) // 2
        if int.from_bytes(data[mid*5:mid*5+5], 'big') < value:
            left = mid + 1
        else:
            right = mid
    return left * 5


def build_range(store, context, tmp, prefix, task, masks):
    path = tmp / 'range.keys'
    count = 0
    sample = []
    with path.open('wb') as output:
        for obj, start, end in task['spans']:
            block = store.get(obj, start, end)
            lo, hi = lower_bound(block, task['low']), lower_bound(block, task['high'])
            if lo == hi:
                continue
            count += (hi-lo) // 5
            # Each input is sorted. Include its extrema so even one rare key
            # next to millions of equal keys can be separated without a spill.
            sample.extend(int.from_bytes(block[j:j+5], 'big') for j in range(lo, hi, SAMPLE*5))
            sample.append(int.from_bytes(block[hi-5:hi], 'big'))
            if count <= LIMIT * 2:
                output.write(memoryview(block)[lo:hi])
    if count > LIMIT * 2:
        sample.sort()
        if sample[0] != sample[-1]:
            split = max(sample[len(sample)//2], sample[bisect.bisect_right(sample, sample[0])])
            return dict(split=split)
        path.write_bytes(sample[0].to_bytes(5, 'big'))
        native(context, 'repeat', path, '-', tmp, str(count))
        slices = [store.upload(f'{prefix}/{i}.bin', tmp / f'{i}.bin') for i in range(len(masks))]
        row = (tmp / 'records.offtargets').read_bytes()
        batches, remainder = divmod(count, 1_000_000)
        text = []
        if batches:
            text = [store.put(prefix + '/repeated', row * 1_000_000)] * batches
        if remainder:
            text.append(store.put(prefix + '/tail', row * remainder))
        return dict(count=count, unique=1, legacy=text, slices=slices)
    # Worst case: 5 input + 21 text + up to 9 bytes per distinct key per mask.
    wave = min(len(masks), max(1, (shutil.disk_usage(tmp).free - 512*MIB - 21*count)
                               // (9*count + DIRECTORY)))
    slices = []
    for first in range(0, len(masks), wave):
        end = min(first + wave, len(masks))
        unique = int(native(context, 'build', path, '-', tmp, str(first), str(end)))
        for i in range(first, end):
            part = tmp / f'{i}.bin'
            slices.append(store.upload(f'{prefix}/{i}.bin', part))
            part.unlink()
    legacy = store.upload(prefix + '/records', tmp / 'records.offtargets')
    if legacy['size'] != 21 * count:
        raise ValueError('Truncated legacy output')
    return dict(count=count, unique=unique, legacy=[legacy], slices=slices)
