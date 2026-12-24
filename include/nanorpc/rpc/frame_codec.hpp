#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "nanorpc/net/buffer.hpp"
#include "rpc_meta.pb.h"

namespace nanorpc::rpc {

// 24-byte fixed binary RPC wire header:
// [0..1]   magic      (0x4E52 = "NR")
// [2]      version    (1)
// [3]      flags      (bit 0: CRC32 enabled)
// [4..11]  request_id (uint64 big-endian, multiplexing key)
// [12..15] meta_len   (uint32 big-endian, RpcMeta byte length)
// [16..19] body_len   (uint32 big-endian, Protobuf message byte length)
// [20..23] crc32      (uint32 big-endian, IEEE CRC32 over meta + body)
struct DecodedFrame {
    uint64_t request_id{0};
    RpcMeta meta;
    std::string body;
};

enum class DecodeStatus : uint8_t {
    kOk = 0,
    kNeedMoreData = 1,
    kBadMagic = 2,
    kUnsupportedVersion = 3,
    kFrameTooLarge = 4,
    kCrcMismatch = 5,
    kBadMeta = 6,
};

class FrameCodec {
public:
    static constexpr uint16_t kMagic = 0x4E52;  // 'N', 'R'
    static constexpr uint8_t kVersion = 1;
    static constexpr uint8_t kFlagChecksum = 1u << 0;
    static constexpr std::size_t kHeaderSize = 24;
    static constexpr uint32_t kMaxMetaSize = 64 * 1024;         // 64 KB
    static constexpr uint32_t kMaxBodySize = 16 * 1024 * 1024;  // 16 MB

    static uint32_t compute_crc32(const void* data, std::size_t len, uint32_t seed = 0) noexcept;

    // Single-allocation wire encoder producing [24B header][RpcMeta][Protobuf body].
    static std::string encode(uint64_t request_id,
                              const RpcMeta& meta,
                              std::string_view body,
                              bool enable_crc = true);

    // Streaming TCP sticky/partial packet decoder.
    // Advances buf only when a complete valid frame is extracted.
    static DecodeStatus try_decode(net::Buffer* buf, DecodedFrame* out);
};

}  // namespace nanorpc::rpc
