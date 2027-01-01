"""Assemble ordered, ETag-pinned S3 objects into a single build output."""

import tempfile
from contextlib import closing

from botocore.exceptions import ClientError


_MIN = 5 * 1024**2
_MAX = 5 * 1024**3
_PARTS = 10_000


def plan(objects, target=128 * 1024**2):
    """Pack a byte stream into S3 parts. Each span has an exclusive end."""
    sizes = [int(source['size']) for source in objects]
    if any(n < 0 for n in sizes):
        raise ValueError('Negative source size')
    target = max(_MIN, target, (sum(sizes) + _PARTS - 1) // _PARTS)
    if target > _MAX:
        raise ValueError('Multipart upload exceeds S3 limits')
    parts, current = [], []
    left = target
    for source, size in zip(objects, sizes):
        start = 0
        while start < size:
            end = min(start + left, size)
            current.append(dict(key=source['key'], etag=source['etag'], start=start, end=end))
            left -= end - start
            start = end
            if not left:
                parts.append(current)
                current = []
                left = target
    if current:
        parts.append(current)
    return parts


def begin(s3, bucket, key, build_id):
    return s3.create_multipart_upload(
        Bucket=bucket, Key=key, Metadata={'build': str(build_id)}
    )['UploadId']


def _byte_range(span):
    return f"bytes={span['start']}-{int(span['end']) - 1}"


def transfer(s3, bucket, key, upload_id, number, spans):
    """Copy one contiguous range server-side or stream the seam via scratch."""
    size = sum(int(s['end']) - int(s['start']) for s in spans)
    if not 0 < size <= _MAX or not 1 <= number <= _PARTS:
        raise ValueError('Invalid multipart upload part')
    args = dict(Bucket=bucket, Key=key, UploadId=upload_id, PartNumber=number)
    # S3 only accepts ranged copies from source objects larger than 5 MB.
    if len(spans) == 1 and size > _MIN:
        span = spans[0]
        response = s3.upload_part_copy(
            **args, CopySource={'Bucket': bucket, 'Key': span['key']},
            CopySourceIfMatch=span['etag'], CopySourceRange=_byte_range(span))
        return response['CopyPartResult']['ETag']

    with tempfile.TemporaryFile() as scratch:
        for span in spans:
            expected = int(span['end']) - int(span['start'])
            response = s3.get_object(Bucket=bucket, Key=span['key'], IfMatch=span['etag'],
                                     Range=_byte_range(span))
            with closing(response['Body']) as body:
                while expected:
                    chunk = body.read(min(expected, 1024**2))
                    if not chunk:
                        raise ValueError('Truncated multipart source')
                    scratch.write(chunk)
                    expected -= len(chunk)
        scratch.seek(0)
        return s3.upload_part(**args, Body=scratch, ContentLength=size)['ETag']


def _complete(s3, bucket, key, build_id, size):
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response['Error']['Code'] in ('404', 'NoSuchKey', 'NotFound'):
            return False
        raise
    if head.get('Metadata', {}).get('build') != str(build_id):
        return False
    if head['ContentLength'] != size:
        raise ValueError('Completed object size differs from build plan')
    return True


def finish(s3, bucket, key, upload_id, etags, size, build_id):
    """Reconcile a lost response before retrying an already consumed upload."""
    if size < 0 or bool(size) != bool(etags) or len(etags) > _PARTS or not all(etags):
        raise ValueError('Incomplete multipart upload receipts')
    if _complete(s3, bucket, key, build_id, size):
        return
    if size:
        parts = [{'PartNumber': n, 'ETag': etag} for n, etag in enumerate(etags, 1)]
        try:
            s3.complete_multipart_upload(
                Bucket=bucket, Key=key, UploadId=upload_id, MultipartUpload={'Parts': parts})
        except ClientError as exc:
            if exc.response['Error']['Code'] != 'NoSuchUpload':
                raise
    else:
        if upload_id:
            try:
                s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
            except ClientError as exc:
                if exc.response['Error']['Code'] != 'NoSuchUpload':
                    raise
        s3.put_object(Bucket=bucket, Key=key, Body=b'', Metadata={'build': str(build_id)})
    if not _complete(s3, bucket, key, build_id, size):
        raise ValueError('Completed S3 object missing or belongs to another build')
