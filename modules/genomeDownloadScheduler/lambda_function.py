"""Resolve each inserted job to an existing reference or a shared NCBI download."""
import json
import math
import os
import time
from ftplib import FTP
from urllib.parse import quote
from uuid import UUID

import acquisition as acq
from botocore.exceptions import ClientError


PART_QUEUE = os.environ['FILE_PARTS_QUEUE']
MIN_PART_BYTES = 50_000_000
DISPATCH_INTERVAL = 900


def describe(accession):
    path = '/genomes/all/{}/{}/{}/{}'.format(
        accession[:3], accession[4:7], accession[7:10], accession[10:13])
    with FTP('ftp.ncbi.nih.gov', timeout=30) as ftp:
        ftp.login()
        ftp.cwd(path)
        # Match the version boundary, e.g. .1 must never match .10.
        directory, = [d for d in ftp.nlst() if d.startswith(accession + '_')]
        ftp.cwd(directory)
        names = sorted(n for n in ftp.nlst()
                       if n.endswith('_genomic.fna.gz') and 'from_genomic' not in n)
        if not names:
            raise ValueError(f'No genomic FASTA for {accession}')
        ftp.voidcmd('TYPE I')
        result = []
        for name in names:
            size = ftp.size(name)
            if not size or size > 10_000 * 5 * 1024**3:
                raise ValueError('Invalid FASTA size for multipart transfer')
            part_bytes = max(MIN_PART_BYTES, math.ceil(size / 10_000))
            result.append({
                'url': f'https://ftp.ncbi.nlm.nih.gov{path}/{quote(directory)}/{quote(name)}',
                'key': f'{accession}/fasta/{name}', 'size': size, 'partBytes': part_bytes,
                'parts': math.ceil(size / part_bytes),
            })
        return result


def acquire(genome, job_id, previous):
    """One conditional winner publishes the plan. Losing uploads have no parts."""
    items = describe(genome)
    for item in items:
        if not acq.present(item):
            item['upload'] = acq.s3.create_multipart_upload(
                Bucket=acq.BUCKET, Key=item['key'])['UploadId']
    plan = dict(acq.key(genome), sources=items, owner=job_id, started=int(time.time()),
                dispatched=int(time.time()))
    options = {'ConditionExpression': 'attribute_not_exists(GenomePartFileName)'}
    if previous:
        options = {'ConditionExpression': '#started = :old',
                   'ExpressionAttributeNames': {'#started': 'started'},
                   'ExpressionAttributeValues': {':old': previous['started']}}
    try:
        acq.files.put_item(Item=plan, **options)
        return plan
    except ClientError as exc:
        if exc.response['Error']['Code'] != 'ConditionalCheckFailedException':
            raise
        winner = acq.lookup(genome)
        used = {f.get('upload') for f in winner['sources']}
        for item in items:
            if item.get('upload') and item['upload'] not in used:
                acq.s3.abort_multipart_upload(
                    Bucket=acq.BUCKET, Key=item['key'], UploadId=item['upload'])
        return winner


def dispatch(genome, plan):
    batch = []
    for index, item in enumerate(plan['sources']):
        if acq.present(item):
            continue
        receipt = acq.lookup(item['upload']) or {}
        done = receipt.get('received', set())
        for part in range(1, int(item['parts']) + 1):
            # Recheck completion if the previous worker died after the last upload.
            if part in done and len(done) != item['parts']:
                continue
            task = {'Genome': genome, 'source': index, 'part': part, 'upload': item['upload']}
            batch.append({'Id': str(len(batch)), 'MessageBody': json.dumps(task)})
            if len(batch) == 10:
                send(batch)
                batch = []
            if len(done) == item['parts']:
                break
    if batch:
        send(batch)


def send(entries):
    response = acq.sqs.send_message_batch(QueueUrl=PART_QUEUE, Entries=entries)
    if response.get('Failed'):
        raise RuntimeError(f"Download scheduling failed: {response['Failed']}")


def schedule(job):
    genome = job['Genome']
    if not acq.ACCESSION.fullmatch(genome):
        if not genome.endswith('.fna') or '/' in genome or '\\' in genome:
            raise ValueError('Expected a versioned accession or custom .fna name')
        obj = acq.s3.head_object(Bucket=acq.BUCKET, Key=f'{genome}/fasta/{genome}.gz')
        if not obj['ContentLength']:
            raise ValueError('Empty custom reference')
        acq.enqueue(job)
        return

    # Numeric sort key fits DynamoDB's 38 digits. Never replace another waiter.
    waiter = 1 + UUID(job['JobID']).int % (10**37)
    acq.files.put_item(Item=dict(acq.key(genome, waiter), job=job),
                       ConditionExpression='attribute_not_exists(#job) OR #job.JobID = :id',
                       ExpressionAttributeNames={'#job': 'job'},
                       ExpressionAttributeValues={':id': job['JobID']})
    plan = acq.lookup(genome)
    if plan and acq.release(genome, plan['sources']):
        return
    now = int(time.time())
    if not plan or now - int(plan['started']) >= 7 * 86400:
        plan = acquire(genome, job['JobID'], plan)
        if acq.release(genome, plan['sources']):
            return
    if plan['owner'] != job['JobID']:
        # A later job may repair a stalled dispatch. Only one job gets the lease.
        if now - int(plan['dispatched']) < DISPATCH_INTERVAL:
            return
        try:
            acq.files.update_item(
                Key=acq.key(genome),
                ConditionExpression='dispatched = :old',
                UpdateExpression='SET dispatched = :now, #owner = :job',
                ExpressionAttributeNames={'#owner': 'owner'},
                ExpressionAttributeValues={':old': plan['dispatched'], ':now': now,
                                           ':job': job['JobID']})
        except ClientError as exc:
            if exc.response['Error']['Code'] == 'ConditionalCheckFailedException':
                return
            raise
    dispatch(genome, plan)


def lambda_handler(event, context):
    for record in event['Records']:
        if record['eventName'] == 'INSERT':
            image = record['dynamodb']['NewImage']
            schedule({k: image[k]['S'] for k in ('Genome', 'Sequence', 'JobID')})
