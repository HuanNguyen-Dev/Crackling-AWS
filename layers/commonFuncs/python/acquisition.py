"""Durable, per-assembly acquisition plans and waiting jobs."""
import json
import os
import re

import boto3
from botocore.exceptions import ClientError


BUCKET = os.environ['BUCKET']
QUEUE = os.environ['ISSL_QUEUE']
files = boto3.resource('dynamodb').Table(os.environ['FILES_TABLE'])
s3 = boto3.client('s3')
sqs = boto3.client('sqs')
ACCESSION = re.compile(r'GC[AF]_[0-9]{9}\.[0-9]+')


def key(name, number=0):
    return {'GenomePartFileName': name, 'FileNamePartNumber': number}


def lookup(name):
    return files.get_item(Key=key(name), ConsistentRead=True).get('Item')


def present(item):
    try:
        obj = s3.head_object(Bucket=BUCKET, Key=item['key'])
    except ClientError as exc:
        if exc.response['Error']['Code'] in ('404', 'NoSuchKey', 'NotFound'):
            return False
        raise
    return obj['ContentLength'] == item['size'] and item['size'] > 0


def enqueue(job):
    sqs.send_message(QueueUrl=QUEUE, MessageBody=json.dumps(job))


def release(genome, plan):
    """Register waiters before checking readiness to avoid missing late subscribers."""
    if not plan or not all(present(item) for item in plan):
        return False
    query = dict(KeyConditionExpression='GenomePartFileName = :g AND FileNamePartNumber > :zero',
                 ExpressionAttributeValues={':g': genome, ':zero': 0}, ConsistentRead=True)
    while True:
        page = files.query(**query)
        for item in page['Items']:
            # A retry between send and delete is deduplicated downstream by JobID.
            enqueue(item['job'])
            files.delete_item(Key=key(genome, item['FileNamePartNumber']))
        if 'LastEvaluatedKey' not in page:
            return True
        query['ExclusiveStartKey'] = page['LastEvaluatedKey']
