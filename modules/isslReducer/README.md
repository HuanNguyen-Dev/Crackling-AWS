# ISSL batch result finalizer

The Reducer writes the Mapper's MIT and CFD scores to DynamoDB. S3 sends
result notifications through SQS. The Reducer reads one schema-7 result
object for the entire Mapper batch at the following key.

```text
<genome>/mapper/<job-id>/batches/<batch-id>/mapper-result.json
```

See the [Mapper README](../../layers/isslMapper/README.md) for the input and
output contracts.

## Validation and persistence

The Reducer validates the job, batch, genome, scoring settings, and all score
rows before writing anything. A result contains 1?1,000 guides with unique
nonnegative target IDs. Enabled scores must be finite values from 0 to 100.
Disabled scores are `-1`. A zero threshold produces `complete` score
semantics. Positive thresholds produce `thresholded` score semantics and can
stop scoring early.

The Reducer splits the rows into chunks of up to 95 guides and commits each
chunk sequentially. With the default Mapper ceiling, one transaction covers
the entire result. The target
writes, progress update, and completion record are atomic within each chunk.

- Writes `IsslScore`, `CfdScore`, and `ReducerTaskId` for the chunk's guides.
- Increments `TaskTracking.NumScoredOfftarget` by the chunk size and
  `Version` by one.
- Inserts a durable completion record for the chunk.

This uses at most 97 of DynamoDB's 100 actions per transaction. The first
chunk uses the Mapper batch ID as its completion key. Later chunks append
`#chunk#<index>` to that ID. Each record stores the source result's digest
and the number of guides committed. Each target's `ReducerTaskId` is
`<job-id>:<target-id>`.

## Completion and retries

If a later transaction fails, earlier chunks remain committed. A retry skips
chunks with matching completion records and continues with the unfinished
chunks. A changed digest or conflicting completion record fails validation.
Throughput throttling and transaction conflicts use up to 16 attempts with
exponential jitter, subject to the time remaining in the invocation.

After all chunks commit, the Reducer writes one final marker at the following key.

```text
<genome>/reducer/<job-id>/batches/<batch-id>/result.json
```

The marker includes the guide count, scoring settings, score semantics,
source key, and SHA-256 digest of the Mapper result. A matching final marker
lets a duplicate notification finish without more DynamoDB writes. If
publishing the marker fails, the durable chunk records prevent duplicate
score writes and progress increments on retry. SQS delivery reports failed
messages individually so successful messages can be acknowledged.
