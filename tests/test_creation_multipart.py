import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from modules.isslCreation import multipart


MIB = 1024**2
BUCKET = 'assembly-fixtures'


def test_large_plan():
    source = dict(key='index', etag='a', size=2 * 1024**4)
    plan = multipart.plan([source])
    assert len(plan) == 10000
    end = 0
    for part in plan:
        assert len(part) == 1
        assert part[0]['start'] == end
        end = part[0]['end']
    assert end == source['size']
    with pytest.raises(ValueError):
        multipart.plan([dict(source, size=5 * 1024**3 * 10000 + 1)])


@mock_aws
@pytest.mark.parametrize('pieces', [[], [b'', b'a', b'b' * (12*MIB), b'c']])
def test_completion_and_retry(pieces):
    s3 = boto3.client('s3', region_name='us-east-1')
    s3.create_bucket(Bucket=BUCKET)
    sources = []
    for index, data in enumerate(pieces):
        key = f'pending/{index}'
        tag = s3.put_object(Bucket=BUCKET, Key=key, Body=data)['ETag']
        sources.append(dict(key=key, size=len(data), etag=tag))
    parts = multipart.plan(sources, target=6*MIB)
    upload = multipart.begin(s3, BUCKET, 'out', 'job')
    tags = [multipart.transfer(s3, BUCKET, 'out', upload, number, part)
            for number, part in enumerate(parts, 1)]
    expected = b''.join(pieces)
    for _ in range(2):
        multipart.finish(s3, BUCKET, 'out', upload, tags, len(expected), 'job')
    assert s3.get_object(Bucket=BUCKET, Key='out')['Body'].read() == expected
    assert 'Uploads' not in s3.list_multipart_uploads(Bucket=BUCKET)
    with pytest.raises(ValueError):
        multipart.finish(s3, BUCKET, 'out', upload, ['bad'], len(expected)+1, 'job')


@mock_aws
def test_replaced_source_rejected():
    s3 = boto3.client('s3', region_name='us-east-1')
    s3.create_bucket(Bucket=BUCKET)
    s3.put_object(Bucket=BUCKET, Key='src', Body=b'xyz')
    upload = multipart.begin(s3, BUCKET, 'out', 'job')
    with pytest.raises(ClientError):
        multipart.transfer(s3, BUCKET, 'out', upload, 1,
                           [dict(key='src', start=0, end=3, etag='"old"')])
