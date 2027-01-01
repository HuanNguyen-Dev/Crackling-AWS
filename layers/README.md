# Lambda layers

This directory contains layers that are included in the AWS Lambda run-time environment.

We cannot provide all layers, due to distribution restrictions in the licences of each open source component. You will need to obtain these yourself.

Genome acquisition uses Python's FTP client for discovery and HTTPS range
requests for downloads. It requires no NCBI Datasets Lambda layer.

## `lib`

CDK packages the shared objects committed under `layers/lib/lib/` and exposes
them at `/opt/lib`. Verify Mapper dependencies using the libraries in this
directory and the matching Lambda image. See the
[Mapper dependency check](isslMapper/README.md#check-runtime-dependencies).

## `commonFuncs`

This layer has been curated by the authors of this repository.

This layer is a custom python module with functions that are used across many lambda functions. This layer allows changes to functions to be consistent across functions, make it easier to interact with other Amazon web services such as SQS or S3 as well as run lambda modules on EC2 instances via recreating the event and context objects used for lambda_handler functions.

S3 write locking (pseudo-mutex) is also implemented to stop multiple files writing to the csv log files at the same time. These functions can be further expanded

## `isslCreation`

This layer supplies the static Linux x86_64 binary at
`/opt/ISSL/isslCreateIndex`. The creation workers use it for extraction,
sorting and compressed index construction. The Python extractor is
retained as a reference for the original extraction behavior.

To rebuild the executable from the repository root on Linux x86_64, use
a C++17 compiler with static runtime libraries installed.

```sh
g++ -std=c++17 -O3 -static -s -Wall -Wextra -Werror \
  native/issl/ISSLCreateIndex-newest.cpp -o layers/isslCreation/ISSL/isslCreateIndex
layers/isslCreation/ISSL/isslCreateIndex masks
```

The `masks` command prints the 20 mask values in index order. The
[creation workflow](../modules/README.md#isslcreation) describes how the
workers produce the single compressed index consumed by scoring.

## `isslMapper`

This layer supplies the Linux x86_64 AVX2 scorer at `/opt/mapper`. The [Mapper README](isslMapper/README.md) documents its input, build, and runtime checks.

## `rnaFold`

This layer has been curated by the authors of this repository.

This layer has the compiled binary of RNAfold from the ViennaRNA package.

```bash
$ layers/rnaFold/rnaFold/RNAfold --version
RNAfold 2.4.14
```

This has been made available in our repository as the licence does not specify conditions preventing redistribution, but importantly, we need to acknowledge the hugely valuable contributions of the Institute for Theoretical Chemistry of the University of Vienna.

See here: https://github.com/ViennaRNA/ViennaRNA/blob/master/COPYING

## `sgrnascorer2model`

This layer has been curated by the authors of this repository.

We have provided a pre-trained sgRNA Scorer 2.0 model. This model was published in ACS Synthetic Biology, 2017.

There is no attached licence, yet we acknowledge the important contributions that the authors have made to the CRISPR community by providing the data and source code to train the model.

> Chari, R., Yeo, N. C., Chavez, A., & Church, G. M. (2017). sgRNA Scorer 2.0: a species-independent model to predict CRISPR/Cas9 activity. ACS Synthetic Biology, 6(5), 902-904.

The source code to train the model can be downloaded here:
- https://frederick.cancer.gov/resources/repositories/sgrnascorer
- https://frederick.cancer.gov/downloads/sgRNAScorer.2.0.zip

