# Modules
These modules implement the AWS Lambda functions in the stack.

## Downloader

This module uses the [NCBI Datasets](https://github.com/ncbi/datasets) python module to download genomes from the NCBI and associated databases. The requested genome accession to download is downloaded as a zip file to `/tmp`, then each FASTA file is extracted and uploaded to an s3 bucket to be used by the isslCreation and Bowtie2 modules. This module will also check S3 to confirm if the files already exist before downloading
This module requires the "CommonFuncs", "Ncbi" and "Lib" layers to function as expected.


## Index creation and prebuilt indexes

The scheduler sends a job to the Coordinator when S3 has staged FASTA under
`<accession>/fasta/` and both `<accession>.issl` and `<accession>.offtargets`
under `<accession>/issl/`. The scoring functions read the `.issl` file. The
download and creation route still uses `extractOfftargets.py` and the bundled
`isslCreateIndex` binary, which writes the older format. Use a prebuilt index
in the new format with this scoring path.

## Off-target scoring

1. **Coordinator** reads the index header, masks, and slice boundaries using
   S3 range requests. It records the object ETag and writes
   `<genome>/coordinator/<job-id>/shards.json` before releasing Target Scan.
2. **Target Scan** finds candidate guides in the job's query sequence and sends
   each candidate to the off-target and consensus queues.
3. **Dispatcher** groups guides by job and genome. It applies the masks to each
   guide, deduplicates the required buckets, and reads the bucket offsets from
   S3. It combines nearby offset reads and sends SQS references to Mapper
   plans stored in S3. Batches are bounded by the shared CDK guide ceiling
   (default 1,000) and the planned temporary file size (default 8 GiB).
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
