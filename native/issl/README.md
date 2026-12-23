# Native ISSL sources

The creation and scoring sources serve different parts of the pipeline.

| File | Role |
| --- | --- |
| `ISSLCreateIndex-newest.cpp` | Self-contained C++17 source for the packaged creator. It handles extraction and builds compressed indexes in both creation modes. |
| `ISSLScoreOfftargetsMMFAVX2-selected.cpp` | Source for the AVX2 scorer that reads the Mapper's `ISSLSEL1` files. Requires `ISSLScoreOfftargetsMMF.hpp`. |

See the [creation layer build instructions](../../layers/README.md#isslcreation)
to rebuild the packaged creator. The [Mapper build notes](../../layers/isslMapper/README.md#build-the-mapper)
identify the scorer's separate support checkout and dependencies. The
distributed creation change did not rebuild the packaged Mapper executable.
