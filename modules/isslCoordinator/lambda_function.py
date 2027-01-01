import json
import os
import struct

import boto3


BUCKET = os.environ['BUCKET']
TARGET_SCAN_QUEUE_URL = os.environ['TARGET_SCAN_QUEUE']
s3_client = boto3.client('s3')
sqs_client = boto3.client('sqs')


def _read_s3_range(key, etag, start, length):
    response = s3_client.get_object(
        Bucket=BUCKET, Key=key, IfMatch=etag,
        Range=f'bytes={start}-{start + length - 1}',
    )
    with response['Body'] as body:
        data = body.read()
    if len(data) != length:
        raise ValueError(f'Truncated ISSL metadata at byte {start}')
    return data


def _read_issl_layout(key, file_bytes, etag):
    if file_bytes < 24:
        raise ValueError('Truncated ISSL header')
    count, sequence_length, slice_count = struct.unpack(
        '<3Q', _read_s3_range(key, etag, 0, 24))
    # The reference binary takes 20-base guides and packs up to 12 residual bases.
    min_slice_bytes = 8 * (4 ** 8 + 2)
    if sequence_length != 20 or not 0 < slice_count <= (file_bytes - 24) // min_slice_bytes:
        raise ValueError('Invalid ISSL dimensions')

    masks = _read_s3_range(key, etag, 24, 8 * slice_count)
    offset = 24 + len(masks)
    shards = []
    for slice_id, (mask,) in enumerate(struct.iter_unpack('<Q', masks)):
        weight = mask.bit_count()
        if mask >> sequence_length or weight < sequence_length - 12:
            raise ValueError(f'Invalid ISSL mask in slice {slice_id}')
        terminal = offset + 8 * (1 << (2 * weight))
        payload = terminal + 8
        if payload > file_bytes:
            raise ValueError(f'Truncated ISSL offset table in slice {slice_id}')
        total, = struct.unpack('<Q', _read_s3_range(key, etag, terminal, 8))
        next_offset = payload + total + (-total % 8)
        if next_offset > file_bytes:
            raise ValueError(f'Truncated ISSL payload in slice {slice_id}')
        shards.append({
            'sliceId': slice_id, 'mask': mask, 'offsetTableByte': offset,
            'payloadByte': payload, 'payloadBytes': total,
        })
        offset = next_offset
    if offset != file_bytes:
        raise ValueError('Unexpected trailing bytes in ISSL index')
    return {'offtargetsCount': count, 'sequenceLength': sequence_length}, shards


def _parse_record(record):
    message = json.loads(record['body'])
    if message.get('schemaVersion') != 1:
        raise ValueError('Unsupported or missing Coordinator message schemaVersion')

    for field in ('JobID', 'Genome', 'Sequence'):
        if field not in message:
            raise ValueError(f'Coordinator message is missing {field}')
    return message


def _process_job(message):
    job_id = str(message['JobID'])
    genome = str(message['Genome'])
    issl_key = f'{genome}/issl/{genome}.issl'
    source = s3_client.head_object(Bucket=BUCKET, Key=issl_key)
    etag = source['ETag']
    layout, shards = _read_issl_layout(issl_key, source['ContentLength'], etag)
    audit_document = {
        'schemaVersion': 5,
        'jobId': job_id,
        'genome': genome,
        'issl': {'bucket': BUCKET, 'key': issl_key, 'etag': etag},
        'layout': layout,
        'shards': shards,
    }
    audit_key = f'{genome}/coordinator/{job_id}/shards.json'
    s3_client.put_object(
        Bucket=BUCKET,
        Key=audit_key,
        Body=json.dumps(audit_document, indent=2).encode('utf-8'),
        ContentType='application/json',
        Tagging='crackling-cache=job-artifacts',
    )

    print(json.dumps({
        'event': 'coordinator_shards_calculated',
        'jobId': job_id,
        'genome': genome,
        'isslKey': issl_key,
        'auditKey': audit_key,
        'shards': shards,
    }))

    # Target Scan is released only after the complete shard manifest exists.
    # Its algorithm and input contract remain unchanged.
    response = sqs_client.send_message(
        QueueUrl=TARGET_SCAN_QUEUE_URL,
        MessageBody=json.dumps({
            'Genome': genome,
            'Sequence': message['Sequence'],
            'JobID': job_id,
        }),
    )

    print(json.dumps({
        'event': 'target_scan_released',
        'jobId': job_id,
        'messageId': response.get('MessageId'),
        'queueUrl': TARGET_SCAN_QUEUE_URL,
    }))


def lambda_handler(event, context):
    for record in event.get('Records', []):
        _process_job(_parse_record(record))

    return {'processed': len(event.get('Records', []))}
