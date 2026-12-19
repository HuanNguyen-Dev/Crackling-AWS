"""Download bounded NCBI ranges. Exceptions deliberately propagate for SQS retries."""
import json
import tempfile

import acquisition as acq
import requests
from botocore.exceptions import ClientError


def upload(item, part):
    size = int(item['size'])
    width = int(item['partBytes'])
    start = width * (part - 1)
    end = min(start + width, size) - 1
    headers = {'Range': f'bytes={start}-{end}', 'Accept-Encoding': 'identity'}
    with requests.get(item['url'], headers=headers, stream=True, timeout=(15, 90)) as resp:
        if (resp.status_code != 206 or
                resp.headers.get('Content-Range') != f'bytes {start}-{end}/{size}'):
            raise ValueError('Unexpected NCBI byte range')
        with tempfile.SpooledTemporaryFile(max_size=64 * 1024**2) as body:
            for chunk in resp.raw.stream(1024**2, decode_content=False):
                body.write(chunk)
                if body.tell() > end - start + 1:
                    raise ValueError('Oversized NCBI response')
            if body.tell() != end - start + 1:
                raise ValueError('Truncated NCBI response')
            body.seek(0)
            acq.s3.upload_part(Bucket=acq.BUCKET, Key=item['key'], UploadId=item['upload'],
                               PartNumber=part, Body=body)


def complete(item):
    args = dict(Bucket=acq.BUCKET, Key=item['key'], UploadId=item['upload'])
    parts = []
    for page in acq.s3.get_paginator('list_parts').paginate(**args):
        for part in page.get('Parts', []):
            number = len(parts) + 1
            expected = min(item['partBytes'], item['size'] - (number - 1) * item['partBytes'])
            if part['PartNumber'] != number or part['Size'] != expected:
                raise ValueError('Invalid download part order or length')
            parts.append({'PartNumber': number, 'ETag': part['ETag']})
    if len(parts) != item['parts']:
        raise ValueError('Missing download parts')
    acq.s3.complete_multipart_upload(**args, MultipartUpload={'Parts': parts})


def process(task):
    genome = task['Genome']
    plan = acq.lookup(genome)['sources']
    item = plan[task['source']]
    if task['upload'] != item.get('upload'):
        return  # Expired acquisition attempt.
    part = task['part']
    if not 1 <= part <= item['parts']:
        raise ValueError('Invalid download part')
    if not acq.present(item):
        try:
            receipt = acq.lookup(task['upload']) or {}
            if part not in receipt.get('received', set()):
                upload(item, part)
                # Atomic set union makes duplicate delivery harmless.
                receipt = acq.files.update_item(
                    Key=acq.key(task['upload']), UpdateExpression='ADD received :part',
                    ExpressionAttributeValues={':part': {part}}, ReturnValues='ALL_NEW'
                )['Attributes']
            if len(receipt['received']) < item['parts']:
                return
            complete(item)
        except ClientError as exc:
            # Another delivery can win completion between HEAD and upload/list/complete.
            if exc.response['Error']['Code'] != 'NoSuchUpload' or not acq.present(item):
                raise
    if not acq.present(item):
        raise RuntimeError('Completed FASTA missing or wrong size')
    acq.release(genome, plan)


def lambda_handler(event, context):
    for record in event['Records']:
        process(json.loads(record['body']))
