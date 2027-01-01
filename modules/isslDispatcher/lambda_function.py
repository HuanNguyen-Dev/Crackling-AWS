import hashlib
import json
import os
import struct
from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.config import Config

BUCKET = os.environ['BUCKET']
MAPPER_QUEUE = os.environ['MAPPER_QUEUE']
MAPPER_SAFE_BYTES = int(os.getenv('MAPPER_SAFE_BYTES', str(8 * 1024 ** 3)))
MAX_MAPPER_GUIDES = int(os.getenv('MAX_GUIDES_PER_MAPPER', '95'))
MAX_DISTANCE = int(os.getenv('MAX_DISTANCE', '4'))
SCORE_THRESHOLD = float(os.getenv('SCORE_THRESHOLD', '75'))
SCORE_METHOD = os.getenv('SCORE_METHOD', 'and')
OFFSET_READ_WORKERS = 16
MAX_OFFSET_READ_BYTES = 64 * 1024
MAX_OFFSET_GAP_BYTES = 4096
s3 = boto3.client('s3', config=Config(max_pool_connections=OFFSET_READ_WORKERS))
sqs = boto3.client('sqs')

if not 1 <= MAX_MAPPER_GUIDES <= 1000 or MAPPER_SAFE_BYTES < 1:
    raise ValueError('Invalid Mapper batch limits')


def _signature(sequence):
    value = 0
    sequence = sequence[:20].upper()
    if len(sequence) != 20 or any(base not in 'ACGT' for base in sequence):
        raise ValueError('Guide must begin with exactly 20 A/C/G/T bases')
    for index, base in enumerate(sequence):
        value |= 'ACGT'.index(base) << (index * 2)
    return value

def _masked_bucket(sequence, mask):
    signature = _signature(sequence)
    value = 0
    selected = 0
    for position in range(20):
        if int(mask) & (1 << position):
            value |= ((signature >> (2 * position)) & 3) << (2 * selected)
            selected += 1
    return value

def _send(queue, tasks):
    for batch_start in range(0, len(tasks), 10):
        batch = tasks[batch_start:batch_start + 10]
        response = sqs.send_message_batch(QueueUrl=queue, Entries=[
            {'Id': str(batch_start + index),
             'MessageBody': json.dumps(task, separators=(',', ':'))}
            for index, task in enumerate(batch)
        ])
        if response.get('Failed') or len(response.get('Successful', [])) != len(batch):
            raise RuntimeError('SQS did not accept every task')


def _offset_groups(bucket_ids):
    group = []
    for bucket_id in sorted(bucket_ids):
        if group and (8 * (bucket_id - group[-1] - 2) > MAX_OFFSET_GAP_BYTES
                      or 8 * (bucket_id - group[0] + 2) > MAX_OFFSET_READ_BYTES):
            yield group
            group = []
        group.append(bucket_id)
    if group:
        yield group


def _read_bucket_ranges(source, shard, bucket_ids):
    table = shard['offsetTableByte']
    start = table + 8 * bucket_ids[0]
    end = table + 8 * (bucket_ids[-1] + 2)
    response = s3.get_object(
        Bucket=source['bucket'], Key=source['key'], IfMatch=source['etag'],
        Range=f'bytes={start}-{end - 1}',
    )
    with response['Body'] as body:
        offsets = body.read()
    if len(offsets) != end - start:
        raise ValueError('Truncated ISSL bucket offsets')
    payload = shard['payloadByte']
    ranges = {}
    previous_end = 0
    for bucket_id in bucket_ids:
        first, last = struct.unpack_from('<2Q', offsets, 8 * (bucket_id - bucket_ids[0]))
        if not previous_end <= first <= last <= shard['payloadBytes']:
            raise ValueError(f'Invalid ISSL offsets for slice {shard["sliceId"]}, bucket {bucket_id}')
        ranges[shard['sliceId'], bucket_id] = {
            'sliceId': shard['sliceId'], 'bucketId': bucket_id,
            'startByte': payload + first, 'endByte': payload + last,
        }
        previous_end = last
    return ranges


def _select_buckets(guides, manifest):
    shards = manifest['shards']
    selections = [
        [(shard['sliceId'], _masked_bucket(guide['Sequence'], shard['mask'])) for shard in shards]
        for guide in guides
    ]
    required = {shard['sliceId']: set() for shard in shards}
    for selection in selections:
        for slice_id, bucket_id in selection:
            required[slice_id].add(bucket_id)

    source = manifest['issl']
    requests = [(shard, bucket_ids)
                for shard in shards
                for bucket_ids in _offset_groups(required[shard['sliceId']])]
    ranges = {}
    with ThreadPoolExecutor(max_workers=OFFSET_READ_WORKERS) as pool:
        for result in pool.map(lambda request: _read_bucket_ranges(source, *request), requests):
            ranges.update(result)
    return selections, ranges


def _partition_guides(guides, selections, ranges, header_bytes):
    batch, keys, size = [], set(), header_bytes
    for guide, selection in zip(guides, selections):
        # Each selected bucket has two uint64 directory fields in the local file.
        costs = {key: 16 + ranges[key]['endByte'] - ranges[key]['startByte'] for key in selection}
        if header_bytes + sum(costs.values()) > MAPPER_SAFE_BYTES:
            raise ValueError(f'Selected ISSL index for target {guide["TargetID"]} exceeds Mapper storage budget')
        new_bytes = sum(cost for key, cost in costs.items() if key not in keys)
        if batch and size + new_bytes > MAPPER_SAFE_BYTES:
            yield batch, keys, size, 'byte_limit'
            batch, keys, size = [], set(), header_bytes
            new_bytes = sum(costs.values())
        batch.append(guide)
        keys.update(costs)
        size += new_bytes
        if len(batch) == MAX_MAPPER_GUIDES:
            yield batch, keys, size, 'guide_limit'
            batch, keys, size = [], set(), header_bytes
    if batch:
        yield batch, keys, size, 'input_exhausted'


def _dispatch(job_id, genome, guides, manifest):
    shards = manifest['shards']
    header_bytes = 24 + 16 * len(shards)
    if header_bytes > MAPPER_SAFE_BYTES:
        raise ValueError('Selected ISSL header exceeds Mapper storage budget')
    selections, ranges = _select_buckets(guides, manifest)
    tasks = []
    for batch, keys, size, reason in _partition_guides(guides, selections, ranges, header_bytes):
        task = {
            'schemaVersion': 8, 'taskType': 'mapperBatch',
            'jobId': job_id, 'genome': genome,
            'guides': [{'targetId': int(g['TargetID']),
                        'guideSequence': g['Sequence'][:20].upper()} for g in batch],
            'issl': manifest['issl'], 'layout': manifest['layout'],
            'masks': [shard['mask'] for shard in shards],
            'buckets': [ranges[key] for key in sorted(keys)],
            'scoring': {
                'maxDistance': MAX_DISTANCE,
                'scoreThreshold': SCORE_THRESHOLD,
                'scoreMethod': SCORE_METHOD,
            },
            'output': {'bucket': BUCKET},
        }
        batch_id = hashlib.sha256(json.dumps(
            task, sort_keys=True, separators=(',', ':'), allow_nan=False,
        ).encode()).hexdigest()
        task['batchId'] = batch_id
        task['output']['metadataKey'] = (
            f'{genome}/mapper/{job_id}/batches/{batch_id}/mapper-result.json')
        tasks.append(task)
        print(json.dumps({
            'event': 'mapper_batch_planned', 'jobId': job_id, 'batchId': batch_id,
            'guideCount': len(batch), 'distinctBucketCount': len(keys),
            'plannedBytes': size, 'closeReason': reason,
        }))

    plan_id = hashlib.sha256(''.join(task['batchId'] for task in tasks).encode()).hexdigest()
    plan_key = f'{genome}/mapper/{job_id}/plans/{plan_id}.json'
    s3.put_object(Bucket=BUCKET, Key=plan_key, ContentType='application/json',
                  Tagging='crackling-cache=job-artifacts',
                  Body=json.dumps({'mapperTasks': tasks}, separators=(',', ':')).encode())
    _send(MAPPER_QUEUE, [
        {'schemaVersion': 1, 'taskType': 'mapperReference', 'bucket': BUCKET,
         'batchKey': plan_key, 'mapperTaskIndex': index}
        for index in range(len(tasks))
    ])
    return len(tasks)


def lambda_handler(event, context):
    grouped = {}
    for record in event.get('Records', []):
        body = json.loads(record['body'])
        guide = json.loads(body['default'])
        genome = str(json.loads(body['genome']))
        target_id = int(guide['TargetID'])
        unique = grouped.setdefault((str(guide['JobID']), genome), {})
        if target_id in unique and unique[target_id] != guide:
            raise ValueError(f'Conflicting duplicate target ID: {target_id}')
        unique[target_id] = guide
    batches = 0
    for (job_id, genome), guides_by_id in grouped.items():
        key = f'{genome}/coordinator/{job_id}/shards.json'
        response = s3.get_object(Bucket=BUCKET, Key=key)
        with response['Body'] as body:
            manifest = json.load(body)
        if manifest.get('schemaVersion') != 5:
            raise ValueError('Unsupported ISSL shard manifest')
        guides = sorted(guides_by_id.values(), key=lambda item: int(item['TargetID']))
        batches += _dispatch(job_id, genome, guides, manifest)
    return {'processedGuides': len(event.get('Records', [])), 'dispatchedBatches': batches}
