"""Creation stage contracts. Only manifests and receipts cross the control plane."""
import os
import struct
import tempfile
from itertools import accumulate
from pathlib import Path

import artifacts
import assembly
import multipart


def output(genome, suffix):
    return f'{genome}/issl/{genome}.{suffix}'


def upload(store, genome, suffix, build):
    key = output(genome, suffix)
    return dict(key=key, upload=multipart.begin(store.s3, store.bucket, key, build))


def seal_slice(store, prefix, task):
    """The first and last groups wait for rebased byte lengths and alignment."""
    groups = task['groups']
    lengths = [n for group in groups for n in group['lengths']]
    if len(lengths) != 65536 or sum(group['count'] for group in groups) != task['unique']:
        raise ValueError('Incomplete slice')
    header = b''
    masks = task['masks']
    if task['first']:
        header = struct.pack(f'<{3 + len(masks)}Q', task['unique'], 20, len(masks), *masks)
    directory = struct.pack('<65537Q', 0, *accumulate(lengths))
    padding = bytes(-sum(lengths) % 8)
    parts = []
    for i, group in enumerate(groups):
        if 'etag' in group:
            parts.append(dict(etag=group['etag'], size=group['size']))
            continue
        obj = group['obj']
        if i == 0 or i == len(groups)-1:
            front = header + directory if i == 0 else b''
            back = padding if i == len(groups)-1 else b''
            obj = store.put(f'{prefix}/{i}', front + store.get(obj) + back)
        parts.append(obj)
    return parts


def work(store, context, genome, prefix, stage, task):
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        if stage == 'start':
            sources = store.inputs(genome)
            cutoff = int(os.getenv('SINGLE_LIMIT_MIB', '650')) * artifacts.MIB
            if (sum(o['size'] for o in sources) <= cutoff and not task.get('fallback')
                    and artifacts.single(store, context, tmp, genome, sources)):
                return dict(complete=True)
            return dict(sources=sources)
        if stage == 'scan':
            return artifacts.scan(store, context, prefix, task['sources'], task['cursor'])
        if stage == 'extract':
            return artifacts.extract(store, context, tmp, prefix, task)
        if stage == 'range':
            return artifacts.build_range(store, context, tmp, prefix, task, task['masks'])
        if stage == 'plan':
            groups = assembly.plan_slice(store, task['runs'])
            # Store the same ordered source list only once per slice.
            for group in groups:
                del group['runs']
            return groups
        if stage == 'join':
            return assembly.join_group(store, context, tmp, prefix, task['group'], task['direct'])
        if stage == 'seal':
            return seal_slice(store, prefix, task)
        if stage == 'transfer':
            return multipart.transfer(store.s3, store.bucket, task['key'], task['upload'],
                                      task['number'], task['spans'])
        raise ValueError(f'Unknown creation stage {stage}')


def joins(store, groups, plans, meta):
    count = sum(map(len, groups))
    # Small groups cannot be independent S3 parts. For small indexes or extreme
    # skew, fall back to packing staged objects across slice boundaries.
    direct = count <= 10000 and all(
        group['lower'] >= 5 * artifacts.MIB for row in groups for group in row)
    meta.update(direct=direct, sizes=list(map(len, groups)))
    tasks = []
    for row, plan in zip(groups, plans):
        for i, group in enumerate(row):
            args = None
            if direct and 0 < i < len(row) - 1:
                args = dict(Bucket=store.bucket, Key=meta['index']['key'],
                            UploadId=meta['index']['upload'], PartNumber=len(tasks)+1)
            tasks.append(dict(group=dict(group, runs=plan['runs']), direct=args))
    return tasks


def transfers(parts, meta):
    tasks = []
    for name, objects in [('index', parts), ('text', meta['legacy'])]:
        target = meta[name]
        target['size'] = sum(o['size'] for o in objects)
        if name == 'index' and meta['direct']:
            pieces = [None if 'key' not in obj else [dict(
                key=obj['key'], etag=obj['etag'], start=0, end=obj['size'])]
                      for obj in objects]
        else:
            pieces = multipart.plan(objects)
        target['receipts'] = []
        for number, spans in enumerate(pieces, 1):
            if spans is None:
                target['receipts'].append(objects[number-1]['etag'])
            else:
                target['receipts'].append(len(tasks))
                tasks.append(dict(key=target['key'], upload=target['upload'],
                                  spans=spans, number=number))
    return tasks


def advance(store, context, genome, build, stage, tasks, results, meta):
    """Return the next barrier and bounded work descriptions, or None when published."""
    if stage == 'start':
        if results[0].get('complete'):
            return None
        task = dict(sources=results[0]['sources'], cursor=dict(file=0))
        return 'scan', [task], dict(checkpoints=[])
    if stage == 'scan':
        meta['checkpoints'].extend(results[0]['jobs'])
        if results[0]['cursor']:
            return 'scan', [dict(tasks[0], cursor=results[0]['cursor'])], meta
        return 'extract', meta['checkpoints'], {}
    if stage == 'extract':
        masks = list(map(int, artifacts.native(context, 'masks').split()))
        if len(masks) != 20 or len(set(masks)) != 20 or any(m.bit_count() != 8 for m in masks):
            raise ValueError('Invalid native mask configuration')
        ranges = [dict(r, masks=masks) for r in artifacts.range_plans(results)]
        return 'range', ranges, dict(masks=masks, done=[], count=sum(
            run['obj']['size'] // 5 for run in results))
    if stage == 'range':
        retry = []
        for task, result in zip(tasks, results):
            if 'split' in result:
                retry.extend([dict(task, high=result['split']), dict(task, low=result['split'])])
            else:
                meta['done'].append(dict(result, low=task['low']))
        if retry:
            return 'range', retry, meta
        runs = sorted(meta.pop('done'), key=lambda r: r['low'])
        if sum(run['count'] for run in runs) != meta['count']:
            raise ValueError('Range plan lost or duplicated records')
        meta.update(unique=sum(run['unique'] for run in runs),
                    legacy=[obj for run in runs for obj in run['legacy']])
        return 'plan', [dict(runs=[r['slices'][i] for r in runs])
                        for i in range(len(meta['masks']))], meta
    if stage == 'plan':
        meta['index'] = upload(store, genome, 'issl', build)
        return 'join', joins(store, results, tasks, meta), meta
    if stage == 'join':
        plans = []
        pos = 0
        for size in meta.pop('sizes'):
            plans.append(dict(groups=results[pos:pos+size], first=pos == 0,
                              masks=meta['masks'], unique=meta['unique']))
            pos += size
        if pos != len(results):
            raise ValueError('Missing bucket groups')
        return 'seal', plans, meta
    if stage == 'seal':
        meta['text'] = upload(store, genome, 'offtargets', build)
        parts = [part for row in results for part in row]
        transfer_tasks = transfers(parts, meta)
        del meta['legacy']
        return 'transfer', transfer_tasks, meta
    if stage == 'transfer':
        for name in ('text', 'index'):
            target = meta[name]
            etags = [results[r] if isinstance(r, int) else r for r in target['receipts']]
            multipart.finish(store.s3, store.bucket, target['key'], target['upload'],
                             etags, target['size'], build)
        return None
    raise ValueError(f'Unknown creation stage {stage}')
