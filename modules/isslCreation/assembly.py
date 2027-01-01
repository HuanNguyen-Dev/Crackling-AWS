"""Assemble contiguous bucket groups from ordered, disjoint key ranges."""
import struct
from concurrent.futures import ThreadPoolExecutor
from itertools import islice

import artifacts

_BUCKETS = 65536
_SIZE = struct.Struct('<I')


def _ordered_reads(fetch, runs):
    """Limit pending responses while preserving the order used for delta joins."""
    pending = iter(runs)
    with ThreadPoolExecutor(max_workers=8) as pool:
        while batch := list(islice(pending, 8)):
            yield from pool.map(fetch, batch)


def _offsets(store, obj, first, end):
    if obj['size'] < artifacts.DIRECTORY:
        raise ValueError('Truncated slice')
    table = store.get(obj, first * 8, (end + 1) * 8)
    return struct.unpack(f'<{end - first + 1}Q', table)


def plan_slice(store, runs, target=192 * 1024**2):
    """Measure fragments and choose whole-bucket groups with safe upload bounds."""
    if not runs or target <= 0:
        raise ValueError('Expected ordered slice runs and a positive group target')
    upper = [0] * _BUCKETS
    lower = [0] * _BUCKETS

    def directory(obj):
        offsets = _offsets(store, obj, 0, _BUCKETS)
        if offsets[0] != 0 or offsets[-1] + artifacts.DIRECTORY != obj['size']:
            raise ValueError('Invalid slice boundaries')
        return offsets

    for offsets in _ordered_reads(directory, runs):
        previous = 0
        for bucket, stop in enumerate(offsets[1:]):
            length = stop - previous
            if length < 0:
                raise ValueError('Decreasing slice offsets')
            if length:
                # The first LEB128 in a subsequent fragment may shrink from
                # four bytes to one after subtracting the preceding residual.
                lower[bucket] += max(1, length - 3) if upper[bucket] else length
                upper[bucket] += length
            previous = stop

    groups = []
    start = total = minimum = 0
    for bucket, length in enumerate(upper):
        if total and length and total + length > target:
            groups.append(dict(first=start, end=bucket, upper=total, lower=minimum, runs=runs))
            start, total, minimum = bucket, 0, 0
        total += length
        minimum += lower[bucket]
    groups.append(dict(first=start, end=_BUCKETS, upper=total, lower=minimum, runs=runs))
    # A short tail on any slice would otherwise force staging of every slice.
    if len(groups) > 1 and minimum < 5 * artifacts.MIB and target >= 5 * artifacts.MIB:
        tail = groups.pop()
        groups[-1]['end'] = tail['end']
        groups[-1]['upper'] += tail['upper']
        groups[-1]['lower'] += tail['lower']
    return groups


def _write_fragments(store, group, source):
    first, end = group['first'], group['end']
    # Transpose only this group's bytes into the native joiner's bucket order.
    # The framing adds four bytes per nonempty fragment and a count per bucket.
    records = [bytearray() for _ in range(end - first)]
    counts = [0] * len(records)

    def fetch(obj):
        offsets = _offsets(store, obj, first, end)
        start = artifacts.DIRECTORY + offsets[0]
        stop = artifacts.DIRECTORY + offsets[-1]
        if not start <= stop <= obj['size']:
            raise ValueError('Invalid fragment boundaries')
        return offsets, memoryview(store.get(obj, start, stop)) if start < stop else None

    measured = 0
    for offsets, payload in _ordered_reads(fetch, group['runs']):
        if payload is None:
            continue
        measured += len(payload)
        pos = 0
        for i, offset in enumerate(offsets[1:]):
            stop = offset - offsets[0]
            if stop < pos or stop > len(payload):
                raise ValueError('Invalid fragment offset')
            if stop > pos:
                counts[i] += 1
                records[i].extend(_SIZE.pack(stop - pos))
                records[i].extend(payload[pos:stop])
            pos = stop
    if measured != group['upper']:
        raise ValueError('Group size differs from measurement')
    with source.open('wb') as out:
        for count, record in zip(counts, records):
            out.write(_SIZE.pack(count))
            out.write(record)


def _unframe(joined, path, buckets):
    lengths = []
    with joined.open('rb') as src, path.open('wb') as dest:
        for _ in range(buckets):
            length, = _SIZE.unpack(src.read(_SIZE.size))
            if length:
                block = src.read(length)
                if len(block) != length:
                    raise ValueError('Truncated native bucket')
                dest.write(block)
            lengths.append(length)
        if src.read(1):
            raise ValueError('Unexpected trailing native buckets')
    return lengths


def join_group(store, context, tmp, prefix, group, direct=None):
    """Return exact directory lengths and a staged object or direct part receipt."""
    source, joined, payload = tmp / 'fragments', tmp / 'joined', tmp / 'payload'
    _write_fragments(store, group, source)
    count = int(artifacts.native(context, 'join', source, joined))
    source.unlink()
    lengths = _unframe(joined, payload, group['end'] - group['first'])
    joined.unlink()
    size = sum(lengths)
    if not group['lower'] <= size <= group['upper']:
        raise ValueError('Joined payload outside planned bounds')
    result = dict(lengths=lengths, count=count, size=size)
    if direct is None:
        result['obj'] = store.upload(prefix + '/payload', payload)
    else:
        if not 5 * 1024**2 <= size <= 5 * 1024**3:
            raise ValueError('Direct part outside multipart limits')
        with payload.open('rb') as body:
            result['etag'] = store.s3.upload_part(
                **direct, Body=body, ContentLength=size)['ETag']
    return result
