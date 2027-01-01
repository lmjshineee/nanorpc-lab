#include "nanorpc/rpc/frame_codec.hpp"

#include <array>
#include <cstring>
#include <stdexcept>

namespace nanorpc::rpc {

namespace {

constexpr std::array<uint32_t, 256> make_crc32_table() noexcept {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1u) ? (0xEDB88320u ^ (c >> 1u)) : (c >> 1u);
        }
        table[i] = c;
    }
    return table;
}

constexpr auto kCrc32Table = make_crc32_table();

}  // namespace

uint32_t FrameCodec::compute_crc32(const void* data, std::size_t len, uint32_t seed) noexcept {
    uint32_t crc = ~seed;
    const auto* bytes = static_cast<const uint8_t*>(data);
    for (std::size_t i = 0; i < len; ++i) {
        crc = kCrc32Table[(crc ^ bytes[i]) & 0xFFu] ^ (crc >> 8u);
    }
    return ~crc;
}

std::string FrameCodec::encode(uint64_t request_id,
                               const RpcMeta& meta,
                               std::string_view body,
                               bool enable_crc) {
    const std::size_t meta_size = meta.ByteSizeLong();
    const std::size_t body_size = body.size();
    if (meta_size > kMaxMetaSize) {
        throw std::length_error("FrameCodec::encode meta size exceeds kMaxMetaSize");
    }
    if (body_size > kMaxBodySize) {
        throw std::length_error("FrameCodec::encode body size exceeds kMaxBodySize");
    }
    const std::size_t total_size = kHeaderSize + meta_size + body_size;

    std::string wire;
    wire.resize(total_size);
    char* ptr = wire.data();

    if (meta_size > 0) {
        uint8_t* end = meta.SerializeWithCachedSizesToArray(
            reinterpret_cast<uint8_t*>(ptr + kHeaderSize));
        (void)end;
    }
    if (body_size > 0) {
        std::memcpy(ptr + kHeaderSize + meta_size, body.data(), body_size);
    }

    const uint8_t flags = enable_crc ? kFlagChecksum : 0u;
    const uint32_t crc = enable_crc
                             ? compute_crc32(ptr + kHeaderSize, meta_size + body_size)
                             : 0u;

    const uint16_t be_magic = net::Buffer::host_to_be16(kMagic);
    const uint64_t be_req_id = net::Buffer::host_to_be64(request_id);
    const uint32_t be_meta_len = net::Buffer::host_to_be32(static_cast<uint32_t>(meta_size));
    const uint32_t be_body_len = net::Buffer::host_to_be32(static_cast<uint32_t>(body_size));
    const uint32_t be_crc = net::Buffer::host_to_be32(crc);

    std::memcpy(ptr + 0, &be_magic, 2);
    ptr[2] = static_cast<char>(kVersion);
    ptr[3] = static_cast<char>(flags);
    std::memcpy(ptr + 4, &be_req_id, 8);
    std::memcpy(ptr + 12, &be_meta_len, 4);
    std::memcpy(ptr + 16, &be_body_len, 4);
    std::memcpy(ptr + 20, &be_crc, 4);

    return wire;
}

DecodeStatus FrameCodec::try_decode(net::Buffer* buf, DecodedFrame* out) {
    if (buf->readable_bytes() < kHeaderSize) {
        return DecodeStatus::kNeedMoreData;
    }

    const char* hdr = buf->peek();
    uint16_t be_magic = 0;
    uint64_t be_req_id = 0;
    uint32_t be_meta_len = 0;
    uint32_t be_body_len = 0;
    uint32_t be_crc = 0;

    std::memcpy(&be_magic, hdr + 0, 2);
    const uint16_t magic = net::Buffer::be16_to_host(be_magic);
    if (magic != kMagic) {
        return DecodeStatus::kBadMagic;
    }

    const uint8_t version = static_cast<uint8_t>(hdr[2]);
    if (version != kVersion) {
        return DecodeStatus::kUnsupportedVersion;
    }
    const uint8_t flags = static_cast<uint8_t>(hdr[3]);

    std::memcpy(&be_req_id, hdr + 4, 8);
    std::memcpy(&be_meta_len, hdr + 12, 4);
    std::memcpy(&be_body_len, hdr + 16, 4);
    std::memcpy(&be_crc, hdr + 20, 4);

    const uint32_t meta_len = net::Buffer::be32_to_host(be_meta_len);
    const uint32_t body_len = net::Buffer::be32_to_host(be_body_len);
    if (meta_len > kMaxMetaSize || body_len > kMaxBodySize) {
        return DecodeStatus::kFrameTooLarge;
    }

    const std::size_t total_frame_len =
        kHeaderSize + static_cast<std::size_t>(meta_len) + static_cast<std::size_t>(body_len);
    if (buf->readable_bytes() < total_frame_len) {
        return DecodeStatus::kNeedMoreData;
    }

    out->request_id = net::Buffer::be64_to_host(be_req_id);

    const char* payload_start = hdr + kHeaderSize;
    if ((flags & kFlagChecksum) != 0) {
        const uint32_t expected_crc = net::Buffer::be32_to_host(be_crc);
        const uint32_t actual_crc =
            compute_crc32(payload_start, static_cast<std::size_t>(meta_len) + body_len);
        if (expected_crc != actual_crc) {
            buf->retrieve(total_frame_len);
            return DecodeStatus::kCrcMismatch;
        }
    }

    out->meta.Clear();
    if (meta_len > 0 && !out->meta.ParseFromArray(payload_start, static_cast<int>(meta_len))) {
        buf->retrieve(total_frame_len);
        return DecodeStatus::kBadMeta;
    }

    out->body.assign(payload_start + meta_len, body_len);
    buf->retrieve(total_frame_len);
    return DecodeStatus::kOk;
}

}  // namespace nanorpc::rpc
