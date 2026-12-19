"""Durable creation barriers. DynamoDB Streams drive SQS dispatch across invocations."""
import json
import os
import random
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import boto3
from boto3.dynamodb.conditions import Key
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
from botocore.config import Config
from botocore.exceptions import ClientError

from artifacts import Store
import pipeline

WEEK = 7 * 86400
STATE = 'state'
QUEUE = dict(scan='EXTRACT_QUEUE', extract='EXTRACT_QUEUE',
             range='BUILD_QUEUE', join='BUILD_QUEUE', seal='BUILD_QUEUE',
             plan='BUILD_QUEUE', transfer='BUILD_QUEUE', start='CONTROL_QUEUE')


def document(value):
    return json.dumps(value, separators=(',', ':'))


def encode(item):
    return {k: TypeSerializer().serialize(v) for k, v in item.items()}


def decode(item):
    return {k: TypeDeserializer().deserialize(v) for k, v in item.items()}


def task_key(state, index):
    return dict(genome=state['genome'],
                slot=f"task/{state['build']}/{state['step']}/{index:09d}")


def reference(state):
    return dict(genome=state['genome'], build=state['build'], step=int(state['step']))


def root(state):
    return f"creation-tmp/{state['build']}/"


def commit_receipt(client, token, changes):
    # All workers update one phase counter. Retry transaction conflicts locally
    # rather than downloading the range and running the native builder again.
    for attempt in range(8):
        try:
            client.transact_write_items(ClientRequestToken=token, TransactItems=changes)
            return
        except ClientError as exc:
            reasons = {r.get('Code') for r in exc.response.get('CancellationReasons', [])}
            if attempt == 7 or 'TransactionConflict' not in reasons:
                raise
            time.sleep(random.uniform(0, min(1, .025 * 2**attempt)))


class Workflow:
    def __init__(self):
        config = Config(retries={'mode': 'standard', 'max_attempts': 8},
                        max_pool_connections=24)
        self.table = boto3.resource('dynamodb', config=config).Table(os.environ['BUILDS_TABLE'])
        self.ddb = boto3.client('dynamodb', config=config)
        self.sqs = boto3.client('sqs', config=config)
        self.store = Store(boto3.client('s3', config=config), os.environ['BUCKET'])

    def get(self, genome, slot=STATE):
        return self.table.get_item(Key=dict(genome=genome, slot=slot),
                                   ConsistentRead=True).get('Item')

    def rows(self, genome, prefix):
        opts = dict(KeyConditionExpression=Key('genome').eq(genome) & Key('slot').begins_with(prefix),
                    ConsistentRead=True)
        while True:
            page = self.table.query(**opts)
            yield from page['Items']
            if 'LastEvaluatedKey' not in page:
                break
            opts['ExclusiveStartKey'] = page['LastEvaluatedKey']

    def send(self, queue, payload):
        self.sqs.send_message(QueueUrl=os.environ[queue], MessageBody=document(payload))

    def output_tags(self, genome):
        tags = {}
        for suffix in ('issl', 'offtargets'):
            head = self.store.s3.head_object(
                Bucket=self.store.bucket, Key=pipeline.output(genome, suffix))
            tags[suffix] = head['ETag']
        return tags

    def subscribe(self, job):
        genome = job['Genome']
        waiter = dict(genome=genome, slot='job/' + job['JobID'])
        self.table.update_item(Key=waiter, UpdateExpression='SET payload = :job, expires = :ttl',
                               ExpressionAttributeValues={':job': document(job),
                                                          ':ttl': int(time.time()) + 2*WEEK})
        state = self.get(genome)
        now = int(time.time())
        if state and state['stage'] == 'ready':
            try:
                unchanged = state['outputs'] == self.output_tags(genome)
            except ClientError as exc:
                if exc.response['Error']['Code'] not in ('404', 'NotFound', 'NoSuchKey'):
                    raise
                unchanged = False
            if unchanged:
                self.release(genome)
            else:
                self.transition(dict(genome=genome, build=uuid4().hex, step=0),
                                ('start', [{}], {}), previous=state)
            return
        if state and now - int(state['updated']) < WEEK:
            # Requeue a stalled phase. Completed task receipts survive retries.
            if now - int(state['updated']) >= 900:
                self.send('CONTROL_QUEUE', dict(reference(state), action=(
                    'advance' if state['done'] == state['total'] else 'dispatch')))
            return
        initial = dict(genome=genome, build=uuid4().hex, step=0)
        self.transition(initial, ('start', [{}], {}), previous=state)

    def transition(self, ref, plan, previous):
        state = dict(ref, slot=STATE, updated=int(time.time()), done=0, total=0, stage='ready')
        if plan is not None:
            stage, tasks, meta = plan
            if not tasks:
                raise ValueError('Cannot schedule an empty stage')
            key = root(state) + f"plans/{state['step']}/{uuid4().hex}"
            ptr = self.store.save(key, dict(tasks=tasks, meta=meta))
            state.update(stage=stage, total=len(tasks), pointer=document(ptr))
        else:
            state['outputs'] = self.output_tags(ref['genome'])
        opts = dict(ConditionExpression='attribute_not_exists(slot)')
        if previous:
            opts = dict(ConditionExpression='build = :b AND #s = :s AND updated = :t',
                        ExpressionAttributeNames={'#s': 'step'},
                        ExpressionAttributeValues={':b': previous['build'], ':s': previous['step'],
                                                   ':t': previous['updated']})
        try:
            self.table.put_item(Item=state, **opts)
        except self.table.meta.client.exceptions.ConditionalCheckFailedException:
            return  # A concurrent subscription or continuation already advanced.
        print(document(dict(event='creation_stage', **state)))

    def stream(self, record):
        image = decode(record['dynamodb'].get('NewImage', {}))
        if image.get('slot') != STATE:
            return
        if image['stage'] == 'ready':
            action = 'release'
        elif image['done'] == image['total']:
            action = 'advance'
        elif image['done'] == 0:
            action = 'dispatch'
        else:
            return
        self.send('CONTROL_QUEUE', dict(reference(image), action=action))

    def dispatch(self, state, tasks):
        # SQS carries bounded descriptors. Very large range plans stay in S3.
        batch = []
        prefix = root(state) + f"tasks/{state['step']}/"
        for i, task in enumerate(tasks):
            message = dict(reference(state), action='work', index=i, task=task)
            if len(document(message)) > 23000:
                del message['task']
                message['ptr'] = self.store.save(prefix + str(i), task)
            batch.append(dict(Id=str(i), MessageBody=document(message)))
            if len(batch) == 10 or i == len(tasks)-1:
                reply = self.sqs.send_message_batch(
                    QueueUrl=os.environ[QUEUE[state['stage']]], Entries=batch)
                if reply.get('Failed') or len(reply.get('Successful', [])) != len(batch):
                    raise RuntimeError('Incomplete task dispatch')
                batch = []

    def execute(self, state, message, context, attempts):
        index = message['index']
        if not 0 <= index < state['total']:
            raise ValueError('Out-of-range creation task')
        key = task_key(state, index)
        now = int(time.time())
        token = uuid4().hex
        try:
            self.table.put_item(
                Item=dict(key, token=token, lease=now+900, expires=now+2*WEEK),
                ConditionExpression='attribute_not_exists(slot) OR (attribute_not_exists(receipt) AND lease < :t)',
                ExpressionAttributeValues={':t': now})
        except self.table.meta.client.exceptions.ConditionalCheckFailedException:
            existing = self.get(**key)
            if existing and 'receipt' in existing:
                return
            raise RuntimeError('Task already leased')
        try:
            task = message['task'] if 'task' in message else self.store.load(message['ptr'])
            if state['stage'] == 'start' and attempts > 1:
                task['fallback'] = True
            prefix = root(state) + token
            output = pipeline.work(self.store, context, state['genome'], prefix, state['stage'], task)
            receipt = self.store.save(prefix + '/result', output)
            # Count completion and store its immutable pointer in one transaction.
            commit_receipt(self.ddb, token, [
                {'Update': dict(TableName=self.table.name, Key=encode(key),
                                UpdateExpression='SET receipt = :r',
                                ConditionExpression='#t = :token AND attribute_not_exists(receipt)',
                                ExpressionAttributeNames={'#t': 'token'},
                                ExpressionAttributeValues=encode({':r': document(receipt), ':token': token}))},
                {'Update': dict(TableName=self.table.name,
                                Key=encode(dict(genome=state['genome'], slot=STATE)),
                                UpdateExpression='SET updated = :now ADD done :one',
                                ConditionExpression='build = :b AND #s = :s AND done < #total',
                                ExpressionAttributeNames={'#s': 'step', '#total': 'total'},
                                ExpressionAttributeValues=encode({':now': int(time.time()), ':one': 1,
                                                                  ':b': state['build'], ':s': state['step']}))}
            ])
        except Exception:
            # Leave a committed receipt intact on an ambiguous transaction response.
            try:
                self.table.delete_item(Key=key, ConditionExpression=(
                    '#t = :t AND attribute_not_exists(receipt)'),
                    ExpressionAttributeNames={'#t': 'token'},
                    ExpressionAttributeValues={':t': token})
            except self.table.meta.client.exceptions.ConditionalCheckFailedException:
                pass
            raise

    def advance(self, state, plan, context):
        prefix = task_key(state, 0)['slot'].rsplit('/', 1)[0] + '/'
        rows = list(self.rows(state['genome'], prefix))
        if len(rows) != state['total'] or any('receipt' not in row for row in rows):
            raise ValueError('Incomplete task barrier')
        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(lambda row: self.store.load(json.loads(row['receipt'])), rows))
        next_plan = pipeline.advance(self.store, context, state['genome'], state['build'],
                                     state['stage'], plan['tasks'], results, plan['meta'])
        ref = reference(state)
        ref['step'] += 1
        self.transition(ref, next_plan, previous=state)

    def release(self, genome):
        for row in self.rows(genome, 'job/'):
            if 'sent' in row:
                continue
            key = dict(genome=genome, slot=row['slot'])
            now = int(time.time())
            try:
                self.table.update_item(
                    Key=key, UpdateExpression='SET deliveryUntil = :until',
                    ConditionExpression=('attribute_not_exists(sent) AND '
                                         '(attribute_not_exists(deliveryUntil) OR deliveryUntil < :now)'),
                    ExpressionAttributeValues={':now': now, ':until': now + 900})
            except self.table.meta.client.exceptions.ConditionalCheckFailedException:
                continue
            try:
                self.send('COORDINATOR_QUEUE', dict(json.loads(row['payload']), schemaVersion=1))
            except Exception:
                self.table.update_item(Key=key, UpdateExpression='REMOVE deliveryUntil')
                raise
            self.table.update_item(Key=key, UpdateExpression='SET sent = :t REMOVE deliveryUntil',
                                   ExpressionAttributeValues={':t': now})

    def handle(self, message, context, attempts=1):
        if 'action' not in message:
            self.subscribe(message)
            return
        state = self.get(message['genome'])
        if not state or any(state[k] != message[k] for k in ('build', 'step')):
            return
        action = message['action']
        if action == 'release':
            self.release(state['genome'])
            self.cleanup(state, context)
        elif action == 'work':
            self.execute(state, message, context, attempts)
        elif action == 'dispatch' and state['done'] < state['total']:
            self.dispatch(state, self.store.load(json.loads(state['pointer']))['tasks'])
        elif action == 'advance' and state['done'] == state['total']:
            self.advance(state, self.store.load(json.loads(state['pointer'])), context)

    def cleanup(self, state, context):
        # Lifecycle expiration also covers abandoned attempts and late deliveries.
        s3 = self.store.s3
        for page in s3.get_paginator('list_objects_v2').paginate(
                Bucket=self.store.bucket, Prefix=root(state)):
            objects = [dict(Key=o['Key']) for o in page.get('Contents', [])]
            if not objects or context.get_remaining_time_in_millis() < 60000:
                break
            response = s3.delete_objects(Bucket=self.store.bucket, Delete=dict(Objects=objects))
            if response.get('Errors'):
                raise RuntimeError('Incomplete staging cleanup')


def lambda_handler(event, context):
    flow = Workflow()
    for record in event['Records']:
        if 'dynamodb' in record:
            flow.stream(record)
        else:
            attempts = int(record.get('attributes', {}).get('ApproximateReceiveCount', 1))
            flow.handle(json.loads(record['body']), context, attempts)
