#include "ISSLScoreOfftargetsMMF.hpp"
#include <immintrin.h>
#include <algorithm>   // std::lower_bound
#include <cassert>
#include <atomic>
#include <cstring>
#include <stdexcept>

using std::cout;
using std::endl;
using std::string;
using std::vector;
using std::pair;
using std::unordered_map;
using namespace boost::iostreams;

// Char to binary encoding
const vector<uint8_t> nucleotideIndex{ 0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,1,0,0,0,2,0,0,0,0,0,0,0,0,0,0,0,0,3 };
// Binary to char encoding
const vector<char> signatureIndex{ 'A', 'C', 'G', 'T' };

// Scoring methods
otScoreMethod scoreMethod;
bool calcCfd = false;
bool calcMit = false;
double maximum_sum;

uint64_t sequenceToSignature(const char* seq, uint64_t seqLen)
{
    uint64_t signature = 0;
    for (uint64_t j = 0; j < seqLen; j++) {
        signature |= static_cast<uint64_t>(nucleotideIndex[seq[j]]) << (j * 2);
    }
    return signature;
}

string signatureToSequence(uint64_t sig, uint64_t seqLen)
{
    string sequence = string(seqLen, ' ');
    for (uint64_t j = 0; j < seqLen; j++) {
        sequence[j] = signatureIndex[(sig >> (j * 2)) & 0x3];
    }
    return sequence;
}

void accumulate_scores(double& totScoreMit, double& totScoreCfd, bool& checkNextOfftargets, uint64_t mismatches, uint64_t dist, uint64_t occurrences, uint64_t searchSignature, uint64_t offTargetSignature) {
    if (dist >= 0 && dist <= 4) {
        // Begin calculating MIT score
        if (calcMit) {
            if (dist > 0) {
                totScoreMit += precalculatedMITScores.at(mismatches) * (double)occurrences;
            }
        }

        // Begin calculating CFD score
        if (calcCfd) {
            double cfdScore = 0;
            if (dist == 0) {
                cfdScore = 1;
            }
            else {
                cfdScore = cfdPamPenalties[0b1010]; // PAM: NGG, TODO: do not hard-code the PAM

                for (size_t pos = 0; pos < 20; pos++) {
                    size_t mask = pos << 4;

                    /** Create the mask to look up the position-identity score
                        *      In Python... c2b is char to bit
                        *       mask = pos << 4
                        *       mask |= c2b[sgRNA[pos]] << 2
                        *       mask |= c2b[revcom(offTaret[pos])]
                        *
                        *      Find identity at `pos` for search signature
                        *      example: find identity in pos=2
                        *       Recall ISSL is inverted, hence:
                        *                   3'-  T  G  C  C  G  A -5'
                        *       start           11 10 01 01 10 00
                        *       3UL << pos*2    00 00 00 11 00 00
                        *       and             00 00 00 01 00 00
                        *       shift           00 00 00 00 01 00
                        */
                    uint64_t searchSigIdentityPos = searchSignature;
                    searchSigIdentityPos &= (3ULL << (pos * 2));
                    searchSigIdentityPos = searchSigIdentityPos >> (pos * 2);
                    searchSigIdentityPos = searchSigIdentityPos << 2;

                    /** Find identity at `pos` for offtarget
                        *      Example: find identity in pos=2
                        *      Recall ISSL is inverted, hence:
                        *                  3'-  T  G  C  C  G  A -5'
                        *      start           11 10 01 01 10 00
                        *      3UL<<pos*2      00 00 00 11 00 00
                        *      and             00 00 00 01 00 00
                        *      shift           00 00 00 00 00 01
                        *      rev comp 3UL    00 00 00 00 00 10 (done below)
                        */
                    uint64_t offtargetIdentityPos = offTargetSignature;
                    offtargetIdentityPos &= (3ULL << (pos * 2));
                    offtargetIdentityPos = offtargetIdentityPos >> (pos * 2);

                    /** Complete the mask
                        *      reverse complement (^3UL) `offtargetIdentityPos` here
                        */
                    mask = (mask | searchSigIdentityPos | (offtargetIdentityPos ^ 3UL));

                    if (searchSigIdentityPos >> 2 != offtargetIdentityPos) {
                        cfdScore *= cfdPosPenalties[mask];
                    }
                }
            }
            totScoreCfd += cfdScore * (double)occurrences;
        }

        /** Stop calculating global score early if possible */
        if (scoreMethod == otScoreMethod::mitAndCfd) {
            if (totScoreMit > maximum_sum && totScoreCfd > maximum_sum) {
                checkNextOfftargets = false;
                return;
            }
        }
        if (scoreMethod == otScoreMethod::mitOrCfd) {
            if (totScoreMit > maximum_sum || totScoreCfd > maximum_sum) {
                checkNextOfftargets = false;
                return;
            }
        }
        if (scoreMethod == otScoreMethod::avgMitCfd) {
            if (((totScoreMit + totScoreCfd) / 2.0) > maximum_sum) {
                checkNextOfftargets = false;
                return;
            }
        }
        if (scoreMethod == otScoreMethod::mit) {
            if (totScoreMit > maximum_sum) {
                checkNextOfftargets = false;
                return;
            }
        }
        if (scoreMethod == otScoreMethod::cfd) {
            if (totScoreCfd > maximum_sum) {
                checkNextOfftargets = false;
                return;
            }
        }
    }
}

static bool readLeb128(const uint8_t*& cursor, const uint8_t* end, uint32_t& result)
{
    result = 0;
    for (unsigned shift = 0; shift <= 28 && cursor != end; shift += 7) {
        const uint8_t byte = *cursor++;
        if (shift == 28 && byte > 0x0F) return false;
        result |= static_cast<uint32_t>(byte & 0x7F) << shift;
        if (!(byte & 0x80)) return true;
    }
    return false;
}

struct SelectedBucket {
    uint64_t id;
    const uint8_t* begin;
    const uint8_t* end;
};

static uint64_t readWord(const uint8_t*& cursor, const uint8_t* end)
{
    if (end - cursor < 8) throw std::runtime_error("Truncated selected ISSL metadata");
    const uint8_t* word = cursor;
    cursor += 8;
    uint64_t value = 0;
    for (unsigned i = 0; i < 8; ++i) value |= uint64_t(word[i]) << (8 * i);
    return value;
}

static uint64_t maskedBucket(uint64_t signature, const vector<uint64_t>& mask)
{
    uint64_t bucket = 0;
    for (size_t j = 0; j < mask.size(); ++j) {
        bucket |= ((signature >> (mask[j] * 2)) & 3ULL) << (j * 2);
    }
    return bucket;
}

int main(int argc, char** argv) try
{
    auto startLoading = std::chrono::high_resolution_clock::now();

    if (argc != 6) {
        fprintf(stderr, "Usage: %s [issltable] [query file] [max distance] [score-threshold] [score-method]\n", argv[0]);
        exit(1);
    }

    /** The maximum number of mismatches */
    int maxDist = atoi(argv[3]);

    /** The threshold used to exit scoring early */
    double threshold = atof(argv[4]);
    maximum_sum = (10000.0 - threshold * 100) / threshold;

    /** Scoring methods. To exit early:
     *      - only CFD must drop below `threshold`
     *      - only MIT must drop below `threshold`
     *      - both CFD and MIT must drop below `threshold`
     *      - CFD or MIT must drop below `threshold`
     *      - the average of CFD and MIT must below `threshold`
     */
    string argScoreMethod = argv[5];
    if (!argScoreMethod.compare("and")) {
        scoreMethod = otScoreMethod::mitAndCfd;
        calcCfd = true;
        calcMit = true;
    }
    else if (!argScoreMethod.compare("or")) {
        scoreMethod = otScoreMethod::mitOrCfd;
        calcCfd = true;
        calcMit = true;
    }
    else if (!argScoreMethod.compare("avg")) {
        scoreMethod = otScoreMethod::avgMitCfd;
        calcCfd = true;
        calcMit = true;
    }
    else if (!argScoreMethod.compare("mit")) {
        scoreMethod = otScoreMethod::mit;
        calcMit = true;
    }
    else if (!argScoreMethod.compare("cfd")) {
        scoreMethod = otScoreMethod::cfd;
        calcCfd = true;
    }
    else
    {
        fprintf(stderr, "Invalid scoring method. Acceptable options are: 'and', 'or', 'avg', 'mit', 'cfd'");
        exit(1);
    }

    // Mapper writes ISSLSEL1, sequence length and slice count. Each slice
    // has its mask, the selected bucket count, sorted (ID, cumulative end)
    // pairs and the concatenated LEB128 bytes, with no padding.
    mapped_file_source isslFp;
    isslFp.open(argv[1]);
    if (!isslFp.is_open() || isslFp.size() < 24 ||
        std::memcmp(isslFp.data(), "ISSLSEL1", 8) != 0) {
        throw std::runtime_error("Expected a Mapper selected ISSL file (ISSLSEL1)");
    }
    const auto* fileBegin = reinterpret_cast<const uint8_t*>(isslFp.data());
    const auto* fileEnd = fileBegin + isslFp.size();
    const auto* cursor = fileBegin + 8;
    const uint64_t seqLength = readWord(cursor, fileEnd);
    const uint64_t sliceCount = readWord(cursor, fileEnd);
    if (seqLength != 20 || !sliceCount ||
        sliceCount > static_cast<uint64_t>(fileEnd - cursor) / 32) {
        throw std::runtime_error("Invalid selected ISSL dimensions");
    }

    vector<vector<uint64_t>> sliceMasks(sliceCount);
    vector<vector<uint8_t>> unmaskedPos(sliceCount);
    vector<uint64_t> maskedBits(sliceCount);
    vector<uint64_t> mismatchBits(sliceCount);
    vector<vector<SelectedBucket>> selectedBuckets(sliceCount);

    for (size_t i = 0; i < sliceCount; ++i) {
        const uint64_t mask = readWord(cursor, fileEnd);
        const uint64_t count = readWord(cursor, fileEnd);
        if (mask >> seqLength || !count || count > static_cast<uint64_t>(fileEnd - cursor) / 16) {
            throw std::runtime_error("Invalid selected ISSL slice");
        }
        for (uint64_t position = 0; position < seqLength; ++position) {
            if (mask & (1ULL << position)) {
                sliceMasks[i].push_back(position);
                maskedBits[i] |= 3ULL << (2 * position);
            } else {
                unmaskedPos[i].push_back(static_cast<uint8_t>(position));
            }
        }
        if (unmaskedPos[i].size() > 12) {
            throw std::runtime_error("Selected ISSL mask exceeds the residual width");
        }
        mismatchBits[i] = maskedBits[i] & 0x5555555555555555ULL;
        const uint64_t bucketLimit = 1ULL << (2 * sliceMasks[i].size());
        if (count > bucketLimit) throw std::runtime_error("Too many selected ISSL buckets");

        const auto* payload = cursor + 16 * count;
        const auto available = static_cast<uint64_t>(fileEnd - payload);
        uint64_t previousId = 0;
        uint64_t previousEnd = 0;
        auto& buckets = selectedBuckets[i];
        buckets.reserve(count);
        for (size_t j = 0; j < count; ++j) {
            const uint64_t id = readWord(cursor, fileEnd);
            const uint64_t end = readWord(cursor, fileEnd);
            if (id >= bucketLimit || (j && id <= previousId) ||
                end < previousEnd || end > available) {
                throw std::runtime_error("Invalid selected ISSL bucket directory");
            }
            buckets.push_back({id, payload + previousEnd, payload + end});
            previousId = id;
            previousEnd = end;
        }
        cursor = payload + previousEnd;
    }
    if (cursor != fileEnd) throw std::runtime_error("Unexpected bytes after selected ISSL slices");

    auto endLoading = std::chrono::high_resolution_clock::now();
    auto startProcessing = std::chrono::high_resolution_clock::now();

    size_t seqLineLength = seqLength + 1;
    std::filesystem::path queryFile(argv[2]);
    size_t fileSize = std::filesystem::file_size(queryFile);
    if (fileSize % seqLineLength != 0) {
        fprintf(stderr, "Error: query file is not a multiple of the expected line length (%zu)\n", seqLineLength);
        fprintf(stderr, "The sequence length may be incorrect; alternatively, the line endings\n");
        fprintf(stderr, "may be something other than LF, or there may be junk at the end of the file.\n");
        exit(1);
    }
    size_t queryCount = fileSize / seqLineLength;
    FILE* fp = fopen(argv[2], "rb");
    vector<char> queryDataSet(fileSize);
    vector<uint64_t> querySignatures(queryCount);
    vector<double> querySignatureMitScores(queryCount);
    vector<double> querySignatureCfdScores(queryCount);

    if (fread(queryDataSet.data(), fileSize, 1, fp) < 1) {
        fprintf(stderr, "Failed to read in query file.\n");
        exit(1);
    }
    fclose(fp);

    /** Binary encode query sequences */
    #pragma omp parallel
    {
    #pragma omp for
        for (int i = 0; i < queryCount; i++) {
            char* ptr = &queryDataSet[i * seqLineLength];
            uint64_t signature = sequenceToSignature(ptr, 20);
            querySignatures[i] = signature;
        }
    }

    // Resolve every guide's buckets before scoring so missing entries fail
    // even if an earlier slice would meet the score threshold.
    vector<vector<const SelectedBucket*>> queryBuckets(queryCount);
    for (size_t query = 0; query < queryCount; ++query) {
        auto& buckets = queryBuckets[query];
        buckets.reserve(sliceCount);
        for (size_t i = 0; i < sliceCount; ++i) {
            const uint64_t id = maskedBucket(querySignatures[query], sliceMasks[i]);
            const auto& available = selectedBuckets[i];
            const auto bucket = std::lower_bound(available.begin(), available.end(), id,
                [](const SelectedBucket& candidate, uint64_t target) { return candidate.id < target; });
            if (bucket == available.end() || bucket->id != id) {
                throw std::runtime_error("Guide bucket is missing from the selected ISSL file");
            }
            buckets.push_back(&*bucket);
        }
    }

    std::atomic<bool> invalidPayload{false};
    const __m256i evenMaskVec = _mm256_set1_epi32((int)0xAAAAAAAAu);
    const __m256i oddMaskVec = _mm256_set1_epi32(0x55555555);

    #pragma omp parallel
    {
        /** For each candidate guide */
        // TODO: update to openMP > v2 (Use clang compiler)
        #pragma omp for
        for (int searchIdx = 0; searchIdx < querySignatures.size(); searchIdx++) {

            auto searchSignature = querySignatures[searchIdx];

            /** Global scores */
            double totScoreMit = 0.0;
            double totScoreCfd = 0.0;

            bool checkNextOfftargets = true;

            /** For each ISSL slice */
            for (size_t i = 0; i < sliceCount; i++) {
                const auto& bucket = *queryBuckets[searchIdx][i];
                const uint8_t* entryOffset = bucket.begin;
                const uint8_t* entryEnd = bucket.end;
                if (entryOffset == entryEnd) continue;

                const uint64_t guideMaskedPart = searchSignature & maskedBits[i];

                const vector<uint8_t>& residualPos = unmaskedPos[i];
                uint32_t guideResidual = 0;
                for (size_t k = 0; k < residualPos.size(); k++) {
                    guideResidual = (guideResidual << 2) | (uint32_t)((searchSignature >> (residualPos[k] * 2)) & 3ULL);
                }

                const __m256i guideResidualVec = _mm256_set1_epi32((int)(uint32_t)guideResidual);

                const uint8_t* entryPtr = entryOffset;
                uint32_t residual = 0;
                const uint32_t maxResidual = (1u << (2 * residualPos.size())) - 1;

                while (entryPtr < entryEnd) {

                    alignas(64) uint32_t residualArr[8] = {0};
                    alignas(64) uint32_t occurrencesArr[8];

                    if (entryEnd - entryPtr > 256) {
                        _mm_prefetch(reinterpret_cast<const char*>(entryPtr + 256), _MM_HINT_T0);
                    }

                    uint32_t lanes = 0;
                    for (; lanes < 8 && entryPtr < entryEnd; lanes++) {
                        uint32_t combinedDelta = 0;
                        uint32_t occ = 1;
                        if (!readLeb128(entryPtr, entryEnd, combinedDelta)
                            || ((combinedDelta & 1u) && !readLeb128(entryPtr, entryEnd, occ))
                            || !occ || (combinedDelta >> 1) > maxResidual - residual) {
                            invalidPayload.store(true, std::memory_order_relaxed);
                            checkNextOfftargets = false;
                            break;
                        }
                        residual += combinedDelta >> 1;

                        residualArr[lanes] = residual;
                        occurrencesArr[lanes] = occ;
                    }

                    if (!checkNextOfftargets) break;

                    __m256i residualVec = _mm256_load_si256((const __m256i*)residualArr);
                    __m256i xoredVec = _mm256_xor_si256(guideResidualVec, residualVec);
                    __m256i evenBitsVec =_mm256_and_si256(xoredVec, evenMaskVec);
                    __m256i oddBitsVec = _mm256_and_si256(xoredVec, oddMaskVec);
                    __m256i mismatchesVec = _mm256_or_si256(_mm256_srli_epi32(evenBitsVec, 1), oddBitsVec);

                    alignas(32) uint32_t mismatchesArr[8];
                    alignas(32) uint32_t distArr[8];

                    _mm256_store_si256((__m256i *)mismatchesArr, mismatchesVec);
                    for (int lane = 0; lane < 8; lane++)
                    {
                        distArr[lane] = popcount64(mismatchesArr[lane]);
                    }
                    __m256i distVec = _mm256_load_si256((const __m256i*)distArr);
                    __m256i minVec = _mm256_min_epu32(distVec, _mm256_set1_epi32(4));
                    __m256i leVec = _mm256_cmpeq_epi32(minVec, distVec);
                    __m256 leVecSigned = _mm256_castsi256_ps(leVec);

                    uint32_t lanesMask = (1u << lanes) - 1u;
                    uint32_t hit = _mm256_movemask_ps(leVecSigned) & lanesMask;

                    while (hit) {
                        // find the least significant set bit position and then clear the bit
                        uint32_t lane = (uint32_t)__builtin_ctz((unsigned)hit);
                        hit &= hit - 1;

                        // rebuild full LSB-first signature from the MSB-first residual
                        uint64_t r = residualArr[lane];
                        uint64_t offTargetSignature = guideMaskedPart;
                        for (size_t k = residualPos.size(); k-- > 0; ) {
                            offTargetSignature |= (r & 3ULL) << (residualPos[k] * 2);
                            r >>= 2;
                        }

                        // mismatches in the full-signature layout, which is what the score tables expect
                        uint64_t x = searchSignature ^ offTargetSignature;
                        uint64_t mismatches = ((x & 0xAAAAAAAAAAAAAAAAULL) >> 1) | (x & 0x5555555555555555ULL);
                        uint64_t dist = (uint64_t)__builtin_popcountll(mismatches);

                        bool scoredEarlier = false;
                        for (size_t t = 0; t < i; t++) {
                            if ((mismatches & mismatchBits[t]) == 0) { scoredEarlier = true; break; }
                        }
                        if (scoredEarlier) continue;

                        accumulate_scores(totScoreMit, totScoreCfd, checkNextOfftargets, mismatches, dist,
                                        occurrencesArr[lane], searchSignature, offTargetSignature);
                        if (!checkNextOfftargets) break;
                    }
                    if (!checkNextOfftargets) break;
                }
                if (!checkNextOfftargets) break;
            }
            querySignatureMitScores[searchIdx] = 10000.0 / (100.0 + totScoreMit);
            querySignatureCfdScores[searchIdx] = 10000.0 / (100.0 + totScoreCfd);
        }
    }

    if (invalidPayload.load(std::memory_order_relaxed)) {
        throw std::runtime_error("Invalid residual or occurrence in selected ISSL bucket");
    }

    /** Print global scores to stdout */
    for (size_t searchIdx = 0; searchIdx < querySignatures.size(); searchIdx++) {
        auto querySequence = signatureToSequence(querySignatures[searchIdx], 20);
        printf("%s\t", querySequence.c_str());
        if (calcMit)
            printf("%f\t", querySignatureMitScores[searchIdx]);
        else
            printf("-1\t");

        if (calcCfd)
            printf("%f\n", querySignatureCfdScores[searchIdx]);
        else
            printf("-1\n");

    }
} catch (const std::exception& error) {
    fprintf(stderr, "%s\n", error.what());
    return 1;
}
