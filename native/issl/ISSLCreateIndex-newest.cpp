// Standalone C++17 builder for Lambda. Compile with g++ -std=c++17 -O3 -static -s.
#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace fs = std::filesystem;
using std::vector;
using Keys = vector<uint64_t>;
using Bytes = vector<uint8_t>;

namespace {
constexpr unsigned bucketCount = 65536;
static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "ISSL words are little endian");

std::ifstream input(const fs::path& path) {
    std::ifstream file(path, std::ios::binary);
    if (!file) throw std::runtime_error("Cannot read " + path.string());
    file.exceptions(std::ios::badbit);
    return file;
}

std::ofstream output(const fs::path& path) {
    std::ofstream file;
    file.exceptions(std::ios::badbit | std::ios::failbit);
    file.open(path, std::ios::binary);
    return file;
}

void word(std::ofstream& out, uint64_t value) {
    out.write(reinterpret_cast<const char*>(&value), sizeof(value));
}

// Rolling 23-character window, including wrapped FASTA lines. Preserve the
// original Python extractor's [0:20] slice before reverse complementation.
void extract(const fs::path& src, const fs::path& dst) {
    auto file = input(src);
    Keys keys;
    uint64_t window = 0;
    unsigned valid = 0;
    bool header = false;
    std::array<char, 65536> data;
    while (file.read(data.data(), data.size()) || file.gcount()) {
        for (std::streamsize i = 0; i < file.gcount(); ++i) {
            char c = data[i];
            if (c == '\n' || c == '\r') {
                header = false;
                continue;
            }
            if (header) continue;
            unsigned base;
            switch (c) {
            case '>': header = true; valid = 0; continue;
            case 'A': case 'a': base = 0; break;
            case 'C': case 'c': base = 1; break;
            case 'G': case 'g': base = 2; break;
            case 'T': case 't': base = 3; break;
            default: valid = 0; continue;
            }
            window = (window << 2) | base;
            if (valid < 22) {
                ++valid;
                continue;
            }
            const uint64_t key = (window >> 6) & ((1ULL << 40) - 1);
            if ((key >> 38) != 3 && (window & 7) == 2) keys.push_back(key);
            if ((key >> 38) == 1 && ((key >> 36) & 1) && base != 0) {
                uint64_t reverse = 0;
                for (unsigned j = 0; j < 20; ++j)
                    reverse = (reverse << 2) | (3 ^ ((key >> (2*j)) & 3));
                keys.push_back(reverse);
            }
        }
    }
    std::sort(keys.begin(), keys.end());
    auto out = output(dst);
    for (uint64_t key : keys) {
        char packed[5];
        for (unsigned j = 0; j < 5; ++j)
            packed[j] = static_cast<char>(key >> (32 - 8*j));
        out.write(packed, 5);
    }
    out.close();
}

Keys readKeys(const fs::path& src) {
    const auto size = fs::file_size(src);
    if (size % 5) throw std::runtime_error("Truncated packed key");
    Keys keys(size / 5);
    auto file = input(src);
    file.exceptions(std::ios::badbit | std::ios::failbit);
    unsigned char bytes[5];
    for (auto& key : keys) {
        file.read(reinterpret_cast<char*>(bytes), 5);
        for (auto b : bytes) key = (key << 8) | b;
    }
    return keys;
}

// Sort lexicographically, retain the legacy lines and collapse in place.
vector<uint32_t> collapse(Keys& keys, const fs::path& path) {
    std::sort(keys.begin(), keys.end());
    auto out = output(path);
    vector<uint32_t> counts;
    counts.reserve(keys.size());
    for (size_t i = 0; i < keys.size();) {
        const uint64_t key = keys[i];
        char line[21];
        for (unsigned p = 0; p < 20; ++p)
            line[p] = "ACGT"[(key >> (38 - 2*p)) & 3];
        line[20] = '\n';
        size_t end = i;
        do {
            out.write(line, sizeof(line));
            ++end;
        } while (end < keys.size() && keys[end] == key);
        if (end - i > UINT32_MAX) throw std::overflow_error("Occurrence count exceeds scorer format");
        keys[counts.size()] = key;
        counts.push_back(static_cast<uint32_t>(end - i));
        i = end;
    }
    out.close();
    keys.resize(counts.size());
    return counts;
}

// Original slice-8-20 configuration. Bit p corresponds to position p.
Keys masks(const std::string& source) {
    if (source == "-") return {
        0x1b360, 0x8ae42, 0x6a28c, 0x2a711, 0x918a6,
        0x4368c, 0x36622, 0xd0d28, 0x104f5, 0x8dc11,
        0xbc860, 0x6948c, 0x7253, 0x441ce, 0x71039,
        0xa0953, 0x2d542, 0xa7b00, 0x1c133, 0xc089d
    };
    Keys result;
    auto file = input(source);
    std::string line;
    while (std::getline(file, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (line.size() != 20 || line.find_first_not_of("01") != std::string::npos ||
            std::count(line.begin(), line.end(), '1') != 8)
            throw std::runtime_error("Expected binary mask of length 20 and weight 8");
        uint64_t mask = 0;
        for (unsigned p = 0; p < 20; ++p)
            if (line[p] == '1') mask |= 1ULL << p;
        result.push_back(mask);
    }
    if (result.empty()) throw std::runtime_error("Empty mask configuration");
    return result;
}

void LEB128Encode(uint32_t value, Bytes& buffer) {
    do {
        uint8_t byte = value & 0x7f;
        value >>= 7;
        buffer.push_back(value ? byte | 0x80 : byte);
    } while (value);
}

// Precompute each packed byte's contribution to the bucket and residual.
// Masked positions ascend from the low bits. Residuals retain text order.
class Projection {
    uint64_t table[5][256] = {};
public:
    explicit Projection(uint64_t mask) {
        unsigned masked = 0, remaining = 12;
        for (unsigned p = 0; p < 20; ++p) {
            const unsigned shift = (mask >> p) & 1 ? 24 + 2*masked++ : 2*--remaining;
            for (uint64_t b = 0; b < 256; ++b)
                table[p/4][b] |= ((b >> (6 - 2*(p%4))) & 3) << shift;
        }
    }
    uint64_t operator()(uint64_t key) const {
        uint64_t projected = 0;
        for (unsigned i = 0; i < 5; ++i)
            projected |= table[i][(key >> (32 - 8*i)) & 255];
        return projected;
    }
};

void writeSlice(std::ofstream& out, const Keys& keys, const vector<uint32_t>& counts,
                uint64_t mask, bool padded) {
    const Projection project(mask);
    vector<Bytes> buckets(bucketCount);
    vector<uint32_t> previous(bucketCount);
    for (size_t i = 0; i < keys.size(); ++i) {
        const uint64_t projected = project(keys[i]);
        const unsigned id = projected >> 24;
        const uint32_t residual = projected & 0xffffff;
        const uint32_t delta = residual - previous[id];
        previous[id] = residual;
        auto& buffer = buckets[id];
        LEB128Encode((delta << 1) | (counts[i] != 1), buffer);
        if (counts[i] != 1) LEB128Encode(counts[i], buffer);
    }
    uint64_t offset = 0;
    for (const auto& bucket : buckets) {
        word(out, offset);
        offset += bucket.size();
    }
    word(out, offset);
    for (const auto& bucket : buckets)
        if (!bucket.empty())
            out.write(reinterpret_cast<const char*>(bucket.data()), bucket.size());
    if (padded) out.write("\0\0\0\0\0\0\0", (8 - offset % 8) % 8);
}

void build(const fs::path& source, const Keys& slices, const fs::path& dir,
           bool single, size_t first, size_t end, uint64_t repeated = 0) {
    if (first >= end || end > slices.size())
        throw std::runtime_error("Invalid slice interval");
    auto keys = readKeys(source);
    auto counts = collapse(keys, dir / "records.offtargets");
    // An oversized run of one key is represented once. The caller repeats
    // its legacy text row in the multipart plan without spilling the full run.
    if (repeated) {
        if (counts.size() != 1 || counts.front() != 1 || repeated > UINT32_MAX)
            throw std::runtime_error("Invalid repeated-key range");
        counts.front() = static_cast<uint32_t>(repeated);
    }
    if (single) {
        auto out = output(dir / "index.issl");
        word(out, keys.size());
        word(out, 20);
        word(out, slices.size());
        for (auto mask : slices) word(out, mask);
        for (auto mask : slices) writeSlice(out, keys, counts, mask, true);
        out.close();
    } else {
        for (size_t i = first; i < end; ++i) {
            auto out = output(dir / (std::to_string(i) + ".bin"));
            writeSlice(out, keys, counts, slices[i], false);
            out.close();
        }
    }
    std::cout << keys.size() << '\n';
}

uint32_t decode(const Bytes& data, size_t& cursor) {
    uint32_t value = 0;
    for (unsigned shift = 0; shift <= 28; shift += 7) {
        if (cursor == data.size()) throw std::runtime_error("Truncated LEB128");
        const uint32_t byte = data[cursor++];
        if (shift == 28 && byte > 15) break;
        value |= (byte & 127) << shift;
        if (byte < 128) return value;
    }
    throw std::runtime_error("Overflow in LEB128");
}

uint32_t readSize(std::ifstream& file) {
    uint32_t size;
    file.read(reinterpret_cast<char*>(&size), sizeof(size));
    return size;
}

// Input per bucket: uint32 fragment count, then uint32 byte size and bytes
// for each fragment. Emit one uint32 byte size and payload per bucket.
void join(const fs::path& src, const fs::path& dst) {
    auto file = input(src);
    file.exceptions(std::ios::badbit | std::ios::failbit);
    auto out = output(dst);
    uint64_t entries = 0;
    Bytes fragment, merged;
    while (file.peek() != EOF) {
        const auto n = readSize(file);
        merged.clear();
        uint32_t last = 0;
        for (uint32_t i = 0; i < n; ++i) {
            const uint32_t size = readSize(file);
            if (!size) continue;
            if (size > 9u * (1u << 24)) throw std::runtime_error("Invalid fragment size");
            fragment.resize(size);
            file.read(reinterpret_cast<char*>(fragment.data()), size);
            size_t cursor = 0;
            const uint32_t head = decode(fragment, cursor);
            const uint32_t first = head >> 1;
            if (first > 0xffffff || (!merged.empty() && first <= last))
                throw std::runtime_error("Unordered bucket fragments");
            LEB128Encode(((first - last) << 1) | (head & 1), merged);
            last = first;
            // Scan remaining entries for validation and the next boundary.
            // Occurrences and internal deltas can be copied unchanged.
            const size_t tail = cursor;
            if ((head & 1) && !decode(fragment, cursor))
                throw std::runtime_error("Zero occurrence count");
            ++entries;
            while (cursor < size) {
                const uint32_t value = decode(fragment, cursor);
                const uint32_t delta = value >> 1;
                if (!delta || delta > 0xffffff - last)
                    throw std::runtime_error("Invalid residual delta");
                if ((value & 1) && !decode(fragment, cursor))
                    throw std::runtime_error("Zero occurrence count");
                last += delta;
                ++entries;
            }
            merged.insert(merged.end(), fragment.begin() + tail, fragment.end());
        }
        const uint32_t bytes = merged.size();
        out.write(reinterpret_cast<const char*>(&bytes), sizeof(bytes));
        if (bytes) out.write(reinterpret_cast<const char*>(merged.data()), bytes);
    }
    out.close();
    std::cout << entries << '\n';
}
} // namespace

int main(int argc, char** argv) {
    try {
        const std::string mode = argc > 1 ? argv[1] : "";
        if (argc == 2 && mode == "masks") {
            for (auto mask : masks("-")) std::cout << mask << '\n';
        } else if (argc == 4 && mode == "extract") extract(argv[2], argv[3]);
        else if (argc == 4 && mode == "join") join(argv[2], argv[3]);
        else if (argc == 6 && mode == "repeat") {
            const auto slices = masks(argv[3]);
            const auto count = std::stoull(argv[5]);
            if (!count) throw std::runtime_error("Expected nonzero repeated count");
            build(argv[2], slices, argv[4], false, 0, slices.size(), count);
        } else if ((argc == 5 && mode == "single") || ((argc == 5 || argc == 7) && mode == "build")) {
            const auto slices = masks(argv[3]);
            build(argv[2], slices, argv[4], mode == "single",
                  argc == 7 ? std::stoul(argv[5]) : 0,
                  argc == 7 ? std::stoul(argv[6]) : slices.size());
        } else throw std::runtime_error("Expected extract|join input output or build|single keys masks directory [first end]");
        return 0;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
