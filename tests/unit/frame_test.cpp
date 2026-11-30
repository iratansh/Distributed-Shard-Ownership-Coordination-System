#include "networking/protocol/frame.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <string>
#include <vector>

namespace dsoc::net {
namespace {

std::vector<std::byte> encode_frame(MessageType type, const std::vector<std::byte>& payload) {
    const auto header = encode_frame_header(type, static_cast<std::uint32_t>(payload.size()));
    std::vector<std::byte> frame(header.begin(), header.end());
    frame.insert(frame.end(), payload.begin(), payload.end());
    return frame;
}

std::vector<std::byte> random_bytes(std::mt19937_64& rng, std::size_t size) {
    std::uniform_int_distribution<int> byte(0, 255);
    std::vector<std::byte> out(size);
    for (auto& b : out) {
        b = static_cast<std::byte>(byte(rng));
    }
    return out;
}

std::vector<std::byte> payload_of(const Frame& frame) {
    return {frame.payload.begin(), frame.payload.end()};
}

TEST(FrameHeader, EncodesLittleEndianLayout) {
    const auto header = encode_frame_header(0x0102, 0x0A0B0C0D);
    const std::vector<int> expected = {
        0x43, 0x4F, 0x53, 0x44,  // magic "DSOC" (0x44534F43)
        0x01, 0x00,              // version 1
        0x02, 0x01,              // type
        0x0D, 0x0C, 0x0B, 0x0A,  // payload length
        0x00, 0x00, 0x00, 0x00,  // reserved
    };
    ASSERT_EQ(header.size(), expected.size());
    for (std::size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(std::to_integer<int>(header[i]), expected[i]) << "byte " << i;
    }
}

TEST(FrameDecoder, DecodesSingleFrame) {
    FrameDecoder decoder;
    const std::vector<std::byte> payload = {std::byte{1}, std::byte{2}, std::byte{3}};
    decoder.append(encode_frame(42, payload));

    Frame frame;
    ASSERT_EQ(decoder.next(frame), FrameDecoder::Status::frame);
    EXPECT_EQ(frame.type, 42);
    EXPECT_EQ(payload_of(frame), payload);
    EXPECT_EQ(decoder.next(frame), FrameDecoder::Status::need_more);
    EXPECT_EQ(decoder.buffered_bytes(), 0u);
}

TEST(FrameDecoder, DecodesEmptyPayload) {
    FrameDecoder decoder;
    decoder.append(encode_frame(7, {}));
    Frame frame;
    ASSERT_EQ(decoder.next(frame), FrameDecoder::Status::frame);
    EXPECT_EQ(frame.type, 7);
    EXPECT_TRUE(frame.payload.empty());
}

TEST(FrameDecoder, DecodesByteAtATime) {
    FrameDecoder decoder;
    const std::vector<std::byte> payload(100, std::byte{0xAB});
    const auto encoded = encode_frame(9, payload);
    Frame frame;
    for (std::size_t i = 0; i + 1 < encoded.size(); ++i) {
        decoder.append(std::span(&encoded[i], 1));
        ASSERT_EQ(decoder.next(frame), FrameDecoder::Status::need_more) << "after byte " << i;
    }
    decoder.append(std::span(&encoded.back(), 1));
    ASSERT_EQ(decoder.next(frame), FrameDecoder::Status::frame);
    EXPECT_EQ(payload_of(frame), payload);
}

TEST(FrameDecoder, DecodesMultipleFramesFromOneChunk) {
    FrameDecoder decoder;
    std::vector<std::byte> chunk;
    for (MessageType type = 1; type <= 3; ++type) {
        const auto frame = encode_frame(type, std::vector<std::byte>(type, std::byte{0}));
        chunk.insert(chunk.end(), frame.begin(), frame.end());
    }
    decoder.append(chunk);

    Frame frame;
    for (MessageType type = 1; type <= 3; ++type) {
        ASSERT_EQ(decoder.next(frame), FrameDecoder::Status::frame);
        EXPECT_EQ(frame.type, type);
        EXPECT_EQ(frame.payload.size(), type);
    }
    EXPECT_EQ(decoder.next(frame), FrameDecoder::Status::need_more);
}

TEST(FrameDecoder, ZeroCopyPrepareAndCommit) {
    FrameDecoder decoder;
    const auto encoded = encode_frame(5, {std::byte{9}});
    auto region = decoder.prepare(encoded.size());
    std::copy(encoded.begin(), encoded.end(), region.begin());
    decoder.commit(encoded.size());
    Frame frame;
    ASSERT_EQ(decoder.next(frame), FrameDecoder::Status::frame);
    EXPECT_EQ(frame.type, 5);
}

struct CorruptCase {
    std::size_t offset;
    std::byte value;
    FrameError expected;
};

TEST(FrameDecoder, RejectsMalformedHeaders) {
    const std::vector<CorruptCase> cases = {
        {0, std::byte{0x00}, FrameError::bad_magic},
        {4, std::byte{0x02}, FrameError::unsupported_version},
        {12, std::byte{0x01}, FrameError::nonzero_reserved},
        {15, std::byte{0x80}, FrameError::nonzero_reserved},
    };
    for (const auto& c : cases) {
        auto encoded = encode_frame(1, {std::byte{1}});
        encoded[c.offset] = c.value;
        FrameDecoder decoder;
        decoder.append(encoded);
        Frame frame;
        EXPECT_EQ(decoder.next(frame), FrameDecoder::Status::error) << "offset " << c.offset;
        EXPECT_EQ(decoder.error(), c.expected) << "offset " << c.offset;
    }
}

TEST(FrameDecoder, RejectsOversizedPayloadFromHeaderAlone) {
    FrameDecoder decoder(/*max_payload_size=*/1024);
    const auto header = encode_frame_header(1, 1025);
    decoder.append(header);  // No payload bytes sent.
    Frame frame;
    EXPECT_EQ(decoder.next(frame), FrameDecoder::Status::error);
    EXPECT_EQ(decoder.error(), FrameError::payload_too_large);
}

TEST(FrameDecoder, AcceptsPayloadAtLimit) {
    FrameDecoder decoder(/*max_payload_size=*/16);
    decoder.append(encode_frame(1, std::vector<std::byte>(16)));
    Frame frame;
    EXPECT_EQ(decoder.next(frame), FrameDecoder::Status::frame);
}

TEST(FrameDecoder, ErrorsAreSticky) {
    FrameDecoder decoder;
    auto bad = encode_frame(1, {});
    bad[0] = std::byte{0};
    decoder.append(bad);
    Frame frame;
    ASSERT_EQ(decoder.next(frame), FrameDecoder::Status::error);
    decoder.append(encode_frame(1, {}));
    EXPECT_EQ(decoder.next(frame), FrameDecoder::Status::error);
}

// Property: any sequence of frames, split into arbitrary chunks, decodes back
// to exactly the same sequence.
TEST(FrameDecoderProperty, ArbitraryChunkingRoundTrips) {
    std::mt19937_64 rng(12345);
    for (int iteration = 0; iteration < 500; ++iteration) {
        std::vector<std::pair<MessageType, std::vector<std::byte>>> frames;
        std::vector<std::byte> stream;
        const int count = std::uniform_int_distribution<int>(1, 20)(rng);
        for (int i = 0; i < count; ++i) {
            const auto type = static_cast<MessageType>(rng());
            const auto size = std::uniform_int_distribution<std::size_t>(0, 3000)(rng);
            frames.emplace_back(type, random_bytes(rng, size));
            const auto encoded = encode_frame(type, frames.back().second);
            stream.insert(stream.end(), encoded.begin(), encoded.end());
        }

        FrameDecoder decoder;
        std::size_t decoded = 0;
        std::size_t pos = 0;
        while (pos < stream.size()) {
            const auto chunk = std::min(stream.size() - pos,
                                        std::uniform_int_distribution<std::size_t>(1, 700)(rng));
            decoder.append(std::span(stream).subspan(pos, chunk));
            pos += chunk;

            Frame frame;
            FrameDecoder::Status status;
            while ((status = decoder.next(frame)) == FrameDecoder::Status::frame) {
                ASSERT_LT(decoded, frames.size());
                EXPECT_EQ(frame.type, frames[decoded].first);
                EXPECT_EQ(payload_of(frame), frames[decoded].second);
                ++decoded;
            }
            ASSERT_EQ(status, FrameDecoder::Status::need_more) << "iteration " << iteration;
        }
        EXPECT_EQ(decoded, frames.size()) << "iteration " << iteration;
        EXPECT_EQ(decoder.buffered_bytes(), 0u);
    }
}

// Robustness: random input must never crash or read out of bounds (checked
// under ASan/UBSan), and any frame it yields must respect the size limit.
TEST(FrameDecoderProperty, RandomInputIsHandledSafely) {
    std::mt19937_64 rng(777);
    constexpr std::uint32_t kLimit = 4096;
    for (int iteration = 0; iteration < 2000; ++iteration) {
        FrameDecoder decoder(kLimit);
        // Start some inputs with a valid header prefix so deeper paths are reached.
        std::vector<std::byte> input;
        if (iteration % 2 == 0) {
            const auto header = encode_frame_header(
                1, std::uniform_int_distribution<std::uint32_t>(0, 2 * kLimit)(rng));
            input.assign(header.begin(), header.end());
        }
        const auto noise =
            random_bytes(rng, std::uniform_int_distribution<std::size_t>(0, 200)(rng));
        input.insert(input.end(), noise.begin(), noise.end());
        decoder.append(input);

        Frame frame;
        for (int i = 0; i < 100; ++i) {
            const auto status = decoder.next(frame);
            if (status != FrameDecoder::Status::frame) {
                break;
            }
            ASSERT_LE(frame.payload.size(), kLimit);
        }
    }
}

}  // namespace
}  // namespace dsoc::net
