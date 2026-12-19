"""Create compressed indexes for small references in one invocation."""
import json
import os
import tempfile
from pathlib import Path

import boto3

from artifacts import MIB, Store, single


def lambda_handler(event, context):
    store = Store(boto3.client('s3'), os.environ['BUCKET'])
    sqs = boto3.client('sqs')
    for record in event['Records']:
        job = json.loads(record['body'])
        genome = job['Genome']
        sources = store.inputs(genome)
        cutoff = int(os.getenv('SINGLE_LIMIT_MIB', '650')) * MIB
        with tempfile.TemporaryDirectory() as directory:
            if sum(o['size'] for o in sources) > cutoff or not single(
                    store, context, Path(directory), genome, sources):
                raise RuntimeError('Reference requires distributed creation')
        sqs.send_message(QueueUrl=os.environ['COORDINATOR_QUEUE'],
                         MessageBody=json.dumps(dict(job, schemaVersion=1)))
