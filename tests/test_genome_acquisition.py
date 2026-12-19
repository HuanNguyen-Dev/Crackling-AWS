"""Local acquisition integration tests using moto, boto3 and requests."""
import importlib.util
import json
import sys
from pathlib import Path
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import pytest

boto3 = pytest.importorskip('boto3')
moto = pytest.importorskip('moto')
pytest.importorskip('requests')
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]
GENOME = 'GCA_123456789.1'
BUCKET = 'acquisition-test'


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / 'modules' / name / 'lambda_function.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def handlers(monkeypatch):
    with moto.mock_aws():
        monkeypatch.setenv('AWS_DEFAULT_REGION', 'us-east-1')
        monkeypatch.setenv('REGION_NAME', 'us-east-1')
        monkeypatch.setenv('BUCKET_NAME', BUCKET)
        monkeypatch.setenv('BUCKET', BUCKET)
        monkeypatch.setenv('FILES_TABLE', 'acquisition')
        monkeypatch.syspath_prepend(str(ROOT / 'layers/commonFuncs/python'))
        monkeypatch.delitem(sys.modules, 'acquisition', raising=False)
        boto3.client('s3').create_bucket(Bucket=BUCKET)
        for name in ['ISSL_QUEUE', 'FILE_PARTS_QUEUE']:
            url = boto3.client('sqs').create_queue(QueueName=name)['QueueUrl']
            monkeypatch.setenv(name, url)
        names = ['GenomePartFileName', 'FileNamePartNumber']
        boto3.client('dynamodb').create_table(
            TableName='acquisition', BillingMode='PAY_PER_REQUEST',
            AttributeDefinitions=[dict(AttributeName=k, AttributeType=t)
                                  for k, t in zip(names, ['S', 'N'])],
            KeySchema=[dict(AttributeName=k, KeyType=t)
                       for k, t in zip(names, ['HASH', 'RANGE'])])
        sched = load('genomeDownloadScheduler')
        yield sched, load('genomePartsDownloader')
        sys.modules.pop('acquisition', None)


def job(genome=GENOME):
    return dict(Genome=genome, JobID=str(uuid4()), Sequence='A')


def messages(sched, queue):
    results = sched.acq.sqs.receive_message(QueueUrl=queue, MaxNumberOfMessages=10)
    return [json.loads(m['Body']) for m in results.get('Messages', [])]


def test_shared_download_and_all_files_required(handlers, monkeypatch):
    sched, worker = handlers
    acq = sched.acq
    source = [dict(key=f'{GENOME}/fasta/{n}.gz', size=5, parts=1, partBytes=50, url='url')
              for n in range(2)]
    resolve = MagicMock(return_value=source)
    monkeypatch.setattr(sched, 'describe', resolve)
    acq.s3.put_object(Bucket=BUCKET, Key=source[0]['key'], Body=b'first')
    first, second = job(), job()
    sched.schedule(first)
    sched.schedule(second)
    resolve.assert_called_once()
    tasks = messages(sched, sched.PART_QUEUE)
    assert len(tasks) == 1 and tasks[0]['source'] == 1
    assert messages(sched, acq.QUEUE) == []
    resp = MagicMock(status_code=206, headers={'Content-Range': 'bytes 0-4/5'})
    resp.__enter__.return_value = resp
    resp.raw.stream.return_value = [b'bad']
    monkeypatch.setattr(worker.requests, 'get', MagicMock(return_value=resp))
    with pytest.raises(ValueError, match='Truncated'):
        worker.process(tasks[0])
    resp.raw.stream.return_value = [b'hello']
    worker.process(tasks[0])
    worker.process(tasks[0])
    assert sorted(x['JobID'] for x in messages(sched, acq.QUEUE)) == sorted(
        [first['JobID'], second['JobID']])
    third = job()
    sched.schedule(third)
    assert messages(sched, acq.QUEUE) == [third]
    resolve.assert_called_once()


def test_custom_immutable_signature_and_exact_name(handlers):
    sched, _ = handlers
    custom = load('customData')
    result = custom.lambda_handler({'httpMethod': 'GET', 'queryStringParameters': {
        'action': 'generate_presigned_url', 'file_name': 'sample.fna.gz',
        'file_type': 'application/gzip'}}, None)
    url = urlsplit(json.loads(result['body'])['url'])
    assert url.path.endswith('sample.fna/fasta/sample.fna.gz')
    assert 'if-none-match' in parse_qs(url.query)['X-Amz-SignedHeaders'][0].split(';')
    with pytest.raises(ClientError):
        sched.schedule(job('sample.fna'))
    with pytest.raises(ValueError):
        sched.schedule(job('GCA_123456789'))
    sched.acq.s3.put_object(Bucket=BUCKET, Key='sample.fna/fasta/sample.fna.gz', Body=b'abc')
    tasks = [job('sample.fna'), job('sample.fna')]
    sched.lambda_handler({'Records': [
        {'eventName': 'INSERT', 'dynamodb': {'NewImage': {k: {'S': v} for k, v in t.items()}}}
        for t in tasks]}, None)
    assert messages(sched, sched.acq.QUEUE) == tasks


def test_ftp_exact_revision(handlers, monkeypatch):
    sched, _ = handlers
    ftp = MagicMock()
    ftp.__enter__.return_value = ftp
    ftp.nlst.side_effect = [[GENOME+'0_wrong', GENOME+'_correct'],
                            ['ref_genomic.fna.gz', 'rna_from_genomic.fna.gz']]
    ftp.size.return_value = 29_569_330_706
    monkeypatch.setattr(sched, 'FTP', MagicMock(return_value=ftp))
    item, = sched.describe(GENOME)
    assert '_correct/' in item['url']
    assert item['parts'] == 592


def test_paged_part_completion(handlers, monkeypatch):
    _, worker = handlers
    client = MagicMock()
    client.get_paginator.return_value.paginate.return_value = [
        {'Parts': [dict(PartNumber=i+1, Size=5, ETag=str(i))]} for i in range(2)]
    monkeypatch.setattr(worker.acq, 's3', client)
    worker.complete(dict(key='f', upload='abc', partBytes=5, size=10, parts=2))
    assert len(client.complete_multipart_upload.call_args.kwargs['MultipartUpload']['Parts']) == 2
