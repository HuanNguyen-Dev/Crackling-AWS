# Modules
These modules implement the AWS Lambda functions in the stack.

## Genome acquisition

`genomeDownloadScheduler` resolves the exact versioned NCBI accession to
genomic FASTA files and records a shared download plan in DynamoDB. Concurrent
jobs for the same accession share that plan. `genomePartsDownloader` fetches
ranges over HTTPS and uploads them as S3 multipart parts. Each completed
source file is stored as one `.fna.gz` object under `<accession>/fasta/`.
Once all planned files are present, the waiting jobs are sent to ISSL creation.
Custom references use files already uploaded to S3. Replacing a custom
reference requires a new name. Different NCBI accession versions also have
separate cache entries.


## isslCreation

Creation reuses an existing index for the reference or shares an active
build among waiting scoring jobs. Both build paths use the bundled native
creator and the same ordered set of 20 masks of weight eight.

- **Single invocation.** Creation first tries this path when the combined
  FASTA object size is at or below `singleLimitMiB` (650 MiB by default).
  The worker falls back to the distributed path if extraction exceeds
  102 million site occurrences or the build cannot finish within its
  resource budget. The cap covers the 101,069,949 occurrences extracted on
  this branch for *Xiphophorus couchianus* (`GCF_001444195.1`), the largest
  assembly benchmarked in the [original Crackling Cloud paper](https://doi.org/10.1371/journal.pcbi.1013819.t001).
- **Distributed creation.** A sequential scan records decompression
  checkpoints in the source gzip files. Each checkpoint carries the
  compressed position and the recent data needed to resume decoding.
  Once the scan finishes, extraction workers read their assigned sections
  in parallel. The scan also carries sequence context across boundaries.
  The checkpoint method follows the technique illustrated by
  [zlib's `zran.c` example](https://github.com/madler/zlib/blob/develop/examples/zran.c).
- **Range sorting and assembly.** Extraction writes packed, sorted runs.
  Build workers use samples and measured volumes to partition complete
  off-target sequences into key ranges, group duplicates across runs and
  build fragments for the masks. Oversized ranges can be subdivided.
  Bucket fragments are joined in order and S3 multipart assembly publishes
  the finished artifacts.

The permanent outputs are `<genome>/issl/<genome>.issl` and
`<genome>/issl/<genome>.offtargets`. The latter is the uncompressed sorted
list with repeated occurrences retained. The Coordinator receives one
complete index and continues to read slices and buckets as S3 ranges.

SQS carries task references, DynamoDB tracks progress and task receipts, and
S3 holds intermediate data under `creation-tmp/`. See the
[deployment settings](../aws/README.md#genome-acquisition-and-issl-creation)
for concurrency and recovery. Full-scale creation on European mistletoe
and checkpoint throughput on AWS remain unverified.

## Off-target scoring

1. **Coordinator** reads the index header, masks, and slice boundaries using
   S3 range requests. It records the object ETag and writes
   `<genome>/coordinator/<job-id>/shards.json` before releasing Target Scan.
2. **Target Scan** finds candidate guides in the job's query sequence and sends
   each candidate to the off-target and consensus queues.
3. **Dispatcher** groups guides by job and genome. It applies the masks to each
   guide, deduplicates the required buckets, and reads the bucket offsets from
   S3. It combines nearby offset reads and sends SQS references to Mapper
   plans stored in S3. The Dispatcher receives up to 1,000 guides per SQS
   event. Each Mapper task is bounded by the guide ceiling (default 95)
   and the planned temporary file size (default 8 GiB).
4. **Mapper** streams the selected compressed bucket ranges into a temporary
   file and runs the AVX2 scorer. It writes one S3 result containing all
   scores for the batch. The file structure and build instructions are in the
   [Mapper README](../layers/isslMapper/README.md).
5. **Reducer** validates the result, then persists the scores and progress in
   sequential transactions of up to 95 guides. See the
   [Reducer README](isslReducer/README.md) for retry behavior.

The index uses one slice per mask. The bucket ID encodes the bases selected
by the mask. Its entries encode the remaining bases as compressed deltas, with
the occurrence count stored inline when it exceeds one. Each bucket can be
read independently because its delta sequence starts inside that bucket.
Masks and slice order come from the index header.

### Index layout in S3

The file starts with the unique off-target count, sequence length, and slice
count, followed by the masks in slice order. Each slice has an offset table,
compressed bucket data, and up to seven bytes of padding to align the next
slice. The offset table contains one start offset per bucket and a final
offset equal to the slice's total compressed byte length. These offsets are
relative to the start of that slice's compressed data. The header, masks, and
offsets are little-endian 64-bit values. The Dispatcher reads the start and end
for the buckets the guides select.

Within a bucket, each entry uses unsigned LEB128. It encodes the delta in the
unmasked bases with a low bit that indicates whether an occurrence count
follows. The first entry uses zero as its delta base. When no count follows,
the count is one.

## consensus
This is a scoring function for "on-target" in CRISPR-Cas9. The function uses three existing libraries like CHOPCHOPm sgRNAScorer2.0, mm10db to determine its appropriateness. The function consumes a batch from CONSENSUS_SQS (input) which contains the same information as issl function. The consensus function scales through SQS batches independently of the off-target pipeline.
The function is very quick to run ~2 seconds at most. Similarly, the scores are sent to DynamoDB for access by website query. The jobid is used to sort and structure differing jobs in a batch. 
