# ISSL Mapper layer

The layer supplies the Linux x86_64 AVX2 scorer at `/opt/mapper`. The Mapper
Lambda copies the executable to `/tmp/mapper`, streams selected ISSL buckets
from S3 into a temporary file, and invokes the scorer with these arguments.

```text
mapper selected.issl query.txt maxDistance scoreThreshold scoreMethod
```

The query file has one 20-base A/C/G/T sequence per line, in batch order. Use
`and`, `or`, `avg`, `mit`, or `cfd` for the score method. A zero threshold
scores all selected ranges. A positive threshold enables early stopping.

The scorer writes one TSV row per guide to stdout, in query order.

```text
guideSequence<TAB>MIT<TAB>CFD
```

Enabled scores are finite values from 0 to 100. Disabled scores use `-1`.
The wrapper validates the rows and publishes one schema-7
`<genome>/mapper/<job-id>/batches/<batch-id>/mapper-result.json` containing all
scores. The [Reducer](../../modules/isslReducer/README.md) processes that
result as a series of DynamoDB transactions.

## Mapper temporary file

The file starts with the eight ASCII bytes `ISSLSEL1`. All integer fields
below are unsigned 64-bit little-endian values. There is no padding.

| Section | Fields in order |
| --- | --- |
| File header | Eight-byte marker, sequence length, slice count |
| Slice header | Mask, selected bucket count |
| Slice directory | For each selected bucket in ascending ID order, bucket ID followed by the cumulative end byte offset relative to the slice payload |
| Slice payload | Original compressed bucket bytes from S3, concatenated in directory order |

A bucket starts at the previous end offset, or at zero for the first bucket.
An empty bucket repeats the previous end offset. Each slice has its own
header, directory, and payload. Slices follow the source index mask order.

The scorer memory-maps the file, looks up the selected buckets for each guide,
and decodes their entries. It uses the bucket ID and the bases encoded in the
entry to recover the off-target sequence. Slice order also controls which
slice contributes when an off-target appears in more than one selected bucket.

## Capacity and logs

CDK sets `maxGuidesPerMapper` to 1,000 by default and uses it for both the
Dispatcher?s SQS batch size and Mapper guide ceiling. The Dispatcher splits
earlier if the next guide would push the planned file over `MAPPER_SAFE_BYTES`
(default 8 GiB). Each distinct bucket counts once per batch. The file needs
24 header bytes, 16 bytes per slice, and 16 bytes per selected bucket plus
the compressed bucket data.

The Mapper Lambda has 10,240 MiB memory, 10 GiB temporary storage, and a
15-minute timeout. Before staging, it checks that free disk space can hold the
file plus an 8 MiB buffer. It coalesces adjacent payload ranges and enforces
a scorer timeout based on the time remaining in the invocation, with a
15-second margin. Actual scoring time depends on the selected buckets and how
many guides scan each bucket.

- `mapper_batch_planned` records the guide count, distinct bucket count,
  planned file bytes, and why the Dispatcher closed the batch.
- `mapper_batch_complete` records the payload GET count, payload bytes,
  download and staging time, scoring time, and materialized file size.

## Build the Mapper

The scorer that reads the Mapper's temporary file is
`ISSLScoreOfftargetsMMF/ISSLScoreOfftargetsMMF_AVX2.cpp` in the pinned
CracklingPlusPlus commit. Its source matches the file used to compile the
bundled binary. The same checkout supplies the headers, scoring tables, and
CMake target. Use a Linux filesystem for the checkout because the commit
contains a `:Zone.Identifier` path that Windows Git cannot check out.
[CracklingPlusPlus source commit](https://github.com/Darragh-Nugent/CracklingPlusPlus/commit/bf0f31f6216776802d6c149172825347049bba82)

```bash
git clone --no-checkout https://github.com/Darragh-Nugent/CracklingPlusPlus.git
cd CracklingPlusPlus
git fetch --depth 1 origin bf0f31f6216776802d6c149172825347049bba82
git checkout --detach FETCH_HEAD
```

The pinned target uses `-O3 -mavx2 -mpopcnt`. Run this from the root of the
support checkout in a Linux shell with Docker access.

```bash
docker run --rm --platform linux/amd64 --entrypoint /bin/bash \
  -v "$PWD:/src" -w /src public.ecr.aws/lambda/python:3.10 -lc '
    set -e
    yum install -y gcc10 gcc10-c++ gcc10-binutils binutils make cmake3 boost-devel libgomp
    cmake3 -S . -B build-lambda -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_C_COMPILER=gcc10-gcc -DCMAKE_CXX_COMPILER=gcc10-g++ -DCMAKE_AR=/usr/bin/ar
    cmake3 --build build-lambda --target ISSLScoreOfftargetsMMF_AVX2 --parallel "$(nproc)"
    mkdir -p bin
    install -m 0755 build-lambda/ISSLScoreOfftargetsMMF/ISSLScoreOfftargetsMMF_AVX2 bin/mapper
  '
```

Copy the verified binary to `layers/isslMapper/mapper` before packaging.

## Check runtime dependencies

CDK attaches the shared-library layer at `/opt/lib`. Its committed libraries
include Boost Regex, Boost Iostreams, and OpenMP for Amazon Linux 2. Check the
binary in a fresh Lambda image using the packaged libraries. Run this from the
Crackling-AWS root after copying the candidate into the layer directory.

```bash
docker run --rm --platform linux/amd64 --entrypoint /bin/bash \
  -v "$PWD/layers/isslMapper/mapper:/mapper:ro" \
  -v "$PWD/layers/lib/lib:/opt/lib:ro" \
  public.ecr.aws/lambda/python:3.10 -lc '
    set -e
    export LD_LIBRARY_PATH=/lib64:/usr/lib64:/opt/lib
    ldd -v /mapper > /tmp/mapper-ldd.txt
    cat /tmp/mapper-ldd.txt
    ! grep -q "not found" /tmp/mapper-ldd.txt
  '
```

Use a small known-score fixture through the Mapper wrapper to check the
file layout and native scoring before testing a full AWS job.

## Refresh the packaged libraries if needed

Keep the existing Boost and OpenMP libraries when they pass the runtime check.
If a future build needs refreshed copies of these libraries, run the following
from the Crackling-AWS root in a Linux shell with Docker access. It copies the
Amazon Linux 2 libraries into the shared layer.

```bash
docker run --rm --platform linux/amd64 --entrypoint /bin/bash \
  -v "$PWD/layers/lib/lib:/out" public.ecr.aws/lambda/python:3.10 -lc '
    set -e
    yum install -y boost-regex boost-iostreams libgomp
    cp -Lv /usr/lib64/libboost_regex-mt.so.1.53.0 \
      /usr/lib64/libboost_iostreams-mt.so.1.53.0 \
      /usr/lib64/libgomp.so.1 /out/
  '
```

Repeat the runtime dependency check in a fresh container after refreshing
the layer.
