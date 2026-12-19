"""Workflow barrier and replay coverage against Moto S3, DynamoDB and SQS."""
import gzip
import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

moto = pytest.importorskip('moto')
boto3 = pytest.importorskip('boto3')
ROOT = Path(__file__).resolve().parents[1]
HANDLER = ROOT / 'modules/isslCreation/lambda_function.py'
sys.path.insert(0, str(HANDLER.parent))
spec = importlib.util.spec_from_file_location('creation_workflow', HANDLER)
workflow = importlib.util.module_from_spec(spec)
spec.loader.exec_module(workflow)
sys.path.pop(0)

pytestmark = pytest.mark.skipif(sys.platform != 'linux', reason='Linux Lambda executable')
CONTEXT = SimpleNamespace(get_remaining_time_in_millis=lambda: 900_000)
GENOME = 'fixture.1'


@pytest.fixture
def flow(monkeypatch):
    monkeypatch.setenv('AWS_DEFAULT_REGION', 'us-east-1')
    monkeypatch.setenv('SINGLE_LIMIT_MIB', '650')
    monkeypatch.setenv('BUILDS_TABLE', 'builds')
    monkeypatch.setenv('BUCKET', 'workflow-fixture')
    monkeypatch.setattr(workflow.pipeline.artifacts, 'BINARY', ROOT / 'layers/isslCreation/ISSL/isslCreateIndex')
    with moto.mock_aws():
        sqs = boto3.client('sqs')
        for name in ('CONTROL_QUEUE', 'BUILD_QUEUE', 'EXTRACT_QUEUE', 'COORDINATOR_QUEUE'):
            monkeypatch.setenv(name, sqs.create_queue(QueueName=name)['QueueUrl'])
        client = workflow.Workflow()
        client.ddb.create_table(
            TableName='builds', BillingMode='PAY_PER_REQUEST',
            AttributeDefinitions=[dict(AttributeName=k, AttributeType='S') for k in ('genome', 'slot')],
            KeySchema=[dict(AttributeName='genome', KeyType='HASH'), dict(AttributeName='slot', KeyType='RANGE')])
        client.store.s3.create_bucket(Bucket=client.store.bucket)
        client.store.put(f'{GENOME}/fasta/ref.fna.gz', gzip.compress(b'>fixture\n' + b'G' * 90))
        yield client


def job(name):
    return dict(Genome=GENOME, JobID=name, Sequence='ACGT')


def take(flow, queue='CONTROL_QUEUE', empty=False):
    url = workflow.os.environ[queue]
    messages = flow.sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1).get('Messages', [])
    if empty:
        assert not messages
        return
    record, = messages
    flow.sqs.delete_message(QueueUrl=url, ReceiptHandle=record['ReceiptHandle'])
    return json.loads(record['Body'])


def transition_message(flow, action):
    state = flow.get(GENOME)
    flow.stream(dict(dynamodb=dict(NewImage=workflow.encode(state))))
    message = take(flow)
    assert message == dict(workflow.reference(state), action=action)
    return message


def dispatched(flow):
    flow.handle(transition_message(flow, 'dispatch'), CONTEXT)
    return take(flow, workflow.QUEUE[flow.get(GENOME)['stage']])


def test_single_replay_release_and_cleanup(flow):
    flow.handle(job('a'), CONTEXT)
    first = flow.get(GENOME)
    flow.handle(job('b'), CONTEXT)
    flow.handle(job('a'), CONTEXT)
    assert flow.get(GENOME) == first
    task = dispatched(flow)
    flow.handle(task, CONTEXT)
    flow.handle(task, CONTEXT)
    assert flow.get(GENOME)['done'] == 1
    receipts = list(flow.rows(GENOME, 'task/'))
    assert len(receipts) == 1 and 'receipt' in receipts[0]
    advance = transition_message(flow, 'advance')
    flow.handle(advance, CONTEXT)
    assert flow.get(GENOME)['stage'] == 'ready'
    release = transition_message(flow, 'release')
    for message in (release, task, advance, release):
        flow.handle(message, CONTEXT)
    assert [take(flow, 'COORDINATOR_QUEUE') for _ in range(2)] == [
        dict(job(x), schemaVersion=1) for x in ('a', 'b')]
    take(flow, 'COORDINATOR_QUEUE', empty=True)
    objects = flow.store.s3.list_objects_v2(Bucket=flow.store.bucket)['Contents']
    assert {o['Key'] for o in objects} == {
        f'{GENOME}/fasta/ref.fna.gz', f'{GENOME}/issl/{GENOME}.issl',
        f'{GENOME}/issl/{GENOME}.offtargets'}
    flow.handle(job('c'), CONTEXT)
    assert take(flow, 'COORDINATOR_QUEUE') == dict(job('c'), schemaVersion=1)


def test_retry_falls_back_then_ignores_stale_work(flow, monkeypatch):
    flow.subscribe(job('a'))
    start = dispatched(flow)

    def fail(*args):
        raise TimeoutError('Simulated failure')

    monkeypatch.setattr(workflow.pipeline.artifacts, 'single', fail)
    with pytest.raises(TimeoutError):
        flow.handle(start, CONTEXT)
    assert flow.get(GENOME)['done'] == 0
    assert not list(flow.rows(GENOME, 'task/'))
    flow.handle(start, CONTEXT, attempts=2)
    flow.handle(transition_message(flow, 'advance'), CONTEXT)
    scan = dispatched(flow)
    state = flow.get(GENOME)
    assert state['stage'] == 'scan'
    flow.handle(start, CONTEXT)
    flow.handle(dict(scan, build='obsolete'), CONTEXT)
    assert flow.get(GENOME) == state
    flow.handle(scan, CONTEXT)
    assert flow.get(GENOME)['done'] == 1


def test_incomplete_barrier_never_publishes(flow):
    flow.subscribe(job('a'))
    state = flow.get(GENOME)
    plan = flow.store.load(json.loads(state['pointer']))
    with pytest.raises(ValueError, match='Incomplete task'):
        flow.advance(state, plan, CONTEXT)
    flow.table.put_item(Item=dict(workflow.task_key(state, 0), lease=0, token='abandoned'))
    with pytest.raises(ValueError, match='Incomplete task'):
        flow.advance(state, plan, CONTEXT)
    flow.handle(dispatched(flow), CONTEXT)
    assert flow.get(GENOME)['done'] == 1
    take(flow, 'COORDINATOR_QUEUE', empty=True)


def test_stalled_build_requeues_and_expired_build_restarts(flow):
    flow.subscribe(job('a'))
    state = flow.get(GENOME)
    flow.table.put_item(Item=dict(state, updated=state['updated'] - 901))
    flow.subscribe(job('b'))
    assert take(flow) == dict(workflow.reference(state), action='dispatch')
    flow.table.put_item(Item=dict(state, updated=state['updated'] - workflow.WEEK - 1))
    flow.subscribe(job('c'))
    assert flow.get(GENOME)['build'] != state['build']


def test_large_task_reference_and_active_lease(flow):
    flow.subscribe(job('a'))
    state = flow.get(GENOME)
    data = {'body': 'x' * 25_000}
    flow.dispatch(state, [data])
    message = take(flow)
    assert 'task' not in message and flow.store.load(message['ptr']) == data
    flow.table.put_item(Item=dict(workflow.task_key(state, 0), lease=2**40, token='active'))
    with pytest.raises(RuntimeError, match='leased'):
        flow.handle(message, CONTEXT)
    assert flow.get(GENOME)['done'] == 0
    flow.stream(dict(dynamodb=dict(NewImage=workflow.encode(job('b')))))
    flow.stream(dict(dynamodb={}))
    take(flow, empty=True)


def test_all_distributed_barriers_and_missing_cache(flow, monkeypatch):
    # Force the existing automatic fallback and run every barrier via SQS.
    monkeypatch.setattr(workflow.pipeline.artifacts, 'single', lambda *args: False)
    flow.subscribe(job('a'))
    stages = []
    for _ in range(15):
        state = flow.get(GENOME)
        if state['stage'] == 'ready':
            break
        stages.append(state['stage'])
        flow.handle(transition_message(flow, 'dispatch'), CONTEXT)
        queue = workflow.QUEUE[state['stage']]
        tasks = [take(flow, queue) for _ in range(int(state['total']))]
        for task in reversed(tasks):
            flow.handle(task, CONTEXT)
        flow.handle(transition_message(flow, 'advance'), CONTEXT)
    assert stages == ['start', 'scan', 'extract', 'range', 'plan', 'join', 'seal', 'transfer']
    flow.handle(transition_message(flow, 'release'), CONTEXT)
    assert take(flow, 'COORDINATOR_QUEUE')['JobID'] == 'a'
    flow.store.s3.delete_object(Bucket=flow.store.bucket,
                                Key=workflow.pipeline.output(GENOME, 'issl'))
    flow.subscribe(job('b'))
    assert flow.get(GENOME)['stage'] == 'start'
    take(flow, 'COORDINATOR_QUEUE', empty=True)


def test_failed_release_can_retry(flow, monkeypatch):
    flow.subscribe(job('a'))
    original = flow.send

    def fail(*args):
        raise RuntimeError('Coordinator unavailable')

    monkeypatch.setattr(flow, 'send', fail)
    with pytest.raises(RuntimeError, match='Coordinator unavailable'):
        flow.release(GENOME)
    monkeypatch.setattr(flow, 'send', original)
    flow.release(GENOME)
    flow.release(GENOME)
    assert take(flow, 'COORDINATOR_QUEUE')['JobID'] == 'a'
    take(flow, 'COORDINATOR_QUEUE', empty=True)


def test_conflict_retries_only_receipt(flow, monkeypatch):
    from botocore.exceptions import ClientError

    flow.subscribe(job('a'))
    task = dispatched(flow)
    real = flow.ddb.transact_write_items
    calls = []

    def conflict_once(**kwargs):
        calls.append(kwargs)
        if len(calls) == 1:
            raise ClientError({'Error': {'Code': 'TransactionCanceledException'},
                               'CancellationReasons': [{'Code': 'TransactionConflict'}]},
                              'TransactWriteItems')
        return real(**kwargs)

    monkeypatch.setattr(flow.ddb, 'transact_write_items', conflict_once)
    flow.handle(task, CONTEXT)
    assert len(calls) == 2 and calls[0] == calls[1]
    assert flow.get(GENOME)['done'] == 1
