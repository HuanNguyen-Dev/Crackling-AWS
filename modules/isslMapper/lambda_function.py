"""Score a guide batch against selected buckets from a prebuilt ISSL index."""
import hashlib
import json
import math
import os
import shutil
import struct
import subprocess
import tempfile
import time
from itertools import groupby

import boto3
from botocore.exceptions import ClientError


MAPPER_BINARY_SOURCE = '/opt/mapper'
MAPPER_BINARY = '/tmp/mapper'
SELECTED_INDEX_MAGIC = b'ISSLSEL1'
COPY_CHUNK_BYTES = 8 * 1024 * 1024
MAPPER_SAFE_BYTES = int(os.getenv('MAPPER_SAFE_BYTES', str(8 * 1024 ** 3)))
s3_client = boto3.client('s3')


def _integer(value, name, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(f'{name} must be an integer >= {minimum}')
    return value


def _string(value, name):
    if not isinstance(value, str) or not value:
        raise ValueError(f'{name} must be a nonempty string')
    return value


def _read_json(bucket, key):
    response = s3_client.get_object(Bucket=bucket, Key=key)
    body = response['Body']
    try:
        return json.loads(body.read())
    finally:
        body.close()


def _validate_scoring(scoring):
    if not isinstance(scoring, dict):
        raise ValueError('Invalid scoring configuration')
    distance = _integer(scoring.get('maxDistance'), 'maxDistance')
    threshold = scoring.get('scoreThreshold')
    if (distance > 4 or type(threshold) not in (int, float)
            or not math.isfinite(threshold) or not 0 <= threshold <= 100
            or scoring.get('scoreMethod') not in ('mit', 'cfd', 'and', 'or', 'avg')):
        raise ValueError('Invalid scoring configuration')


def _parse_task(record):
    task = json.loads(record['body'])
    if task.get('taskType') == 'mapperReference':
        if task.get('schemaVersion') != 1:
            raise ValueError('Unsupported Mapper reference schemaVersion')
        batch = _read_json(task['bucket'], task['batchKey'])
        index = _integer(task.get('mapperTaskIndex'), 'mapperTaskIndex')
        if index >= len(batch['mapperTasks']):
            raise ValueError('Invalid mapper task index')
        task = batch['mapperTasks'][index]
    if task.get('schemaVersion') != 8 or task.get('taskType') != 'mapperBatch':
        raise ValueError('Unsupported or missing Mapper task schemaVersion/taskType')
    for name in ('jobId', 'batchId', 'genome'):
        _string(task.get(name), name)
    for name in ('bucket', 'key', 'etag'):
        _string(task.get('issl', {}).get(name), f'issl.{name}')
    _validate_scoring(task.get('scoring'))
    for name in ('bucket', 'metadataKey'):
        _string(task.get('output', {}).get(name), f'output.{name}')

    layout = task.get('layout', {})
    if layout.get('sequenceLength') != 20:
        raise ValueError('Mapper requires a 20-base ISSL index')
    _integer(layout.get('offtargetsCount'), 'offtargetsCount')
    masks = task.get('masks')
    if not isinstance(masks, list) or not masks:
        raise ValueError('Mapper requires at least one slice mask')
    for mask in masks:
        if _integer(mask, 'mask') >> 20 or mask.bit_count() < 8:
            raise ValueError('Invalid Mapper slice mask')

    buckets = task.get('buckets')
    if not isinstance(buckets, list) or not buckets:
        raise ValueError('Mapper task requires selected buckets')
    previous_identity = (-1, -1)
    previous_end = 0
    for bucket in buckets:
        slice_id = _integer(bucket.get('sliceId'), 'sliceId')
        bucket_id = _integer(bucket.get('bucketId'), 'bucketId')
        start = _integer(bucket.get('startByte'), 'startByte', 24)
        end = _integer(bucket.get('endByte'), 'endByte', start)
        identity = slice_id, bucket_id
        if (identity <= previous_identity or start < previous_end
                or slice_id >= len(masks) or bucket_id >= 1 << (2 * masks[slice_id].bit_count())):
            raise ValueError('Invalid order or dimensions for selected ISSL buckets')
        previous_identity, previous_end = identity, end
    guides = task.get('guides')
    if not isinstance(guides, list) or not guides:
        raise ValueError('Mapper task must contain at least one guide')
    target_ids = set()
    for guide in guides:
        target_id = _integer(guide.get('targetId'), 'targetId')
        sequence = guide.get('guideSequence')
        if (not isinstance(sequence, str) or len(sequence) != 20
                or any(base not in 'ACGT' for base in sequence)):
            raise ValueError('Each Mapper guide must contain exactly 20 A/C/G/T bases')
        if target_id in target_ids:
            raise ValueError('Duplicate target ID in Mapper batch')
        target_ids.add(target_id)
    if {bucket['sliceId'] for bucket in buckets} != set(range(len(masks))):
        raise ValueError('Mapper requires selected buckets in every slice')
    return task


def _task_fingerprint(task):
    return hashlib.sha256(json.dumps(
        task, sort_keys=True, separators=(',', ':'), allow_nan=False,
    ).encode()).hexdigest()


def _validate_scores(task, scores):
    if not isinstance(scores, list) or len(scores) != len(task['guides']):
        raise ValueError('Mapper score row count does not match guides')
    method = task['scoring']['scoreMethod']
    for guide, row in zip(task['guides'], scores):
        if type(row.get('targetId')) is not int or row['targetId'] != guide['targetId']:
            raise ValueError('Mapper score target order does not match guides')
        for name in ('mit', 'cfd'):
            value = row.get(name)
            enabled = method != ('cfd' if name == 'mit' else 'mit')
            if (type(value) not in (int, float) or not math.isfinite(value)
                    or (enabled and not 0 <= value <= 100)
                    or (not enabled and value != -1)):
                raise ValueError(f'Invalid Mapper {name} score for method {method}')


def _already_complete(task):
    try:
        marker = _read_json(task['output']['bucket'], task['output']['metadataKey'])
    except ClientError as error:
        if error.response.get('Error', {}).get('Code') in ('404', 'NoSuchKey', 'NotFound'):
            return False
        raise
    semantics = 'complete' if task['scoring']['scoreThreshold'] == 0 else 'thresholded'
    if (marker.get('schemaVersion') != 7 or marker.get('status') != 'complete'
            or any(marker.get(key) != task[key] for key in ('jobId', 'batchId', 'genome', 'scoring'))
            or marker.get('scoreSemantics') != semantics
            or marker.get('taskFingerprint') != _task_fingerprint(task)):
        raise ValueError('Existing Mapper marker does not match this task')
    _validate_scores(task, marker.get('scores'))
    return True


def _copy_range(source, start, end, output):
    response = s3_client.get_object(
        Bucket=source['bucket'], Key=source['key'], IfMatch=source['etag'],
        Range=f'bytes={start}-{end - 1}',
    )
    with response['Body'] as body:
        remaining = end - start
        while remaining:
            data = body.read(min(remaining, COPY_CHUNK_BYTES))
            if not data:
                raise ValueError(f'Truncated ISSL payload at byte {end - remaining}')
            output.write(data)
            remaining -= len(data)
        if body.read(1):
            raise ValueError(f'Unexpected trailing data in ISSL range {start}-{end}')


def _payload_ranges(buckets):
    start = end = None
    for bucket in buckets:
        first, last = bucket['startByte'], bucket['endByte']
        if first == last:
            continue
        if end is not None and first != end:
            yield start, end
            start = None
        if start is None:
            start = first
        end = last
    if end is not None:
        yield start, end


def _materialize_index(task, directory):
    slices = {slice_id: list(group) for slice_id, group in
              groupby(task['buckets'], key=lambda bucket: bucket['sliceId'])}
    masks = task['masks']
    size = 24 + 16 * len(masks) + sum(
        16 + bucket['endByte'] - bucket['startByte'] for bucket in task['buckets']
    )
    if size > MAPPER_SAFE_BYTES or shutil.disk_usage(directory).free < size + COPY_CHUNK_BYTES:
        raise ValueError(f'Selected ISSL index requires {size} bytes of local storage')

    path = os.path.join(directory, 'selected.issl')
    requests = 0
    with open(path, 'wb') as output:
        output.write(struct.pack('<8s2Q', SELECTED_INDEX_MAGIC, task['layout']['sequenceLength'], len(masks)))
        # Each slice stores its mask, bucket count, sorted (ID, cumulative end)
        # pairs and concatenated compressed payload. Ends are relative to the
        # slice's payload and repeat for empty buckets. There is no padding.
        for slice_id, mask in enumerate(masks):
            buckets = slices[slice_id]
            output.write(struct.pack('<2Q', mask, len(buckets)))
            offset = 0
            for bucket in buckets:
                offset += bucket['endByte'] - bucket['startByte']
                output.write(struct.pack('<2Q', bucket['bucketId'], offset))

            for start, end in _payload_ranges(buckets):
                _copy_range(task['issl'], start, end, output)
                requests += 1
        if output.tell() != size:
            raise RuntimeError('Selected ISSL index size did not match its plan')
    return path, requests


def _write_query(guides, directory):
    path = os.path.join(directory, 'query.txt')
    with open(path, 'w', newline='\n') as output:
        output.write(''.join(f'{guide["guideSequence"]}\n' for guide in guides))
    return path


def _run_mapper(task, directory, index_path, query_path, timeout=None):
    scoring = task['scoring']
    command = [MAPPER_BINARY, index_path, query_path, str(scoring['maxDistance']),
               str(scoring['scoreThreshold']), scoring['scoreMethod']]
    stdout_path = os.path.join(directory, 'scores.tsv')
    stderr_path = os.path.join(directory, 'native.stderr')
    with open(stdout_path, 'wb') as stdout, open(stderr_path, 'wb') as stderr:
        completed = subprocess.run(command, cwd=directory, check=False,
                                   stdout=stdout, stderr=stderr, timeout=timeout)
    if completed.returncode != 0:
        with open(stderr_path, 'rb') as stderr:
            stderr.seek(max(0, os.path.getsize(stderr_path) - 8192))
            message = stderr.read(8192).decode('utf-8', errors='replace')
        raise RuntimeError(f'Mapper exited with {completed.returncode}: {message}')
    return stdout_path


def _parse_scores(task, path):
    scores = []
    with open(path, 'r', encoding='utf-8') as output:
        for guide in task['guides']:
            line = output.readline(1024)
            fields = line.rstrip('\r\n').split('\t')
            if len(fields) != 3 or fields[0] != guide['guideSequence']:
                raise ValueError('Mapper score sequence/order or TSV row is invalid')
            try:
                scores.append({'targetId': guide['targetId'],
                               'mit': float(fields[1]), 'cfd': float(fields[2])})
            except ValueError as error:
                raise ValueError('Mapper produced a nonnumeric score') from error
        if output.read(1):
            raise ValueError('Mapper produced extra score rows')
    _validate_scores(task, scores)
    return scores


def _process(task, context=None):
    if _already_complete(task):
        print(json.dumps({'event': 'mapper_batch_already_complete', 'batchId': task['batchId']}))
        return
    if not os.path.exists(MAPPER_BINARY):
        shutil.copyfile(MAPPER_BINARY_SOURCE, MAPPER_BINARY)
        os.chmod(MAPPER_BINARY, 0o755)
    with tempfile.TemporaryDirectory() as directory:
        download_start = time.monotonic()
        path, fragment_count = _materialize_index(task, directory)
        download_seconds = time.monotonic() - download_start
        query = _write_query(task['guides'], directory)
        timeout = None
        if context is not None and hasattr(context, 'get_remaining_time_in_millis'):
            timeout = context.get_remaining_time_in_millis() / 1000 - 15
            if timeout <= 0:
                raise TimeoutError('Insufficient Lambda time remaining to start scoring')
        scoring_start = time.monotonic()
        scores = _parse_scores(task, _run_mapper(task, directory, path, query, timeout))
        scoring_seconds = time.monotonic() - scoring_start
        marker = {
            'schemaVersion': 7, 'status': 'complete',
            **{name: task[name] for name in ('jobId', 'batchId', 'genome', 'scoring')},
            'scoreSemantics': 'complete' if task['scoring']['scoreThreshold'] == 0 else 'thresholded',
            'taskFingerprint': _task_fingerprint(task), 'scores': scores,
            'materializedBytes': os.path.getsize(path), 'fragmentCount': fragment_count,
        }
        s3_client.put_object(Bucket=task['output']['bucket'], Key=task['output']['metadataKey'],
                             Tagging='crackling-cache=job-artifacts',
                             Body=json.dumps(marker, separators=(',', ':'), allow_nan=False).encode(),
                             ContentType='application/json')
    print(json.dumps({'event': 'mapper_batch_complete', 'batchId': task['batchId'],
                      'jobId': task['jobId'], 'guideCount': len(task['guides']),
                      'distinctBucketCount': len(task['buckets']),
                      'payloadGetCount': fragment_count,
                      'payloadBytes': sum(bucket['endByte'] - bucket['startByte']
                                          for bucket in task['buckets']),
                      'downloadSeconds': download_seconds, 'scoringSeconds': scoring_seconds,
                      'materializedBytes': marker['materializedBytes']}))


def lambda_handler(event, context):
    for record in event.get('Records', []):
        _process(_parse_task(record), context)
    return {'processed': len(event.get('Records', []))}
