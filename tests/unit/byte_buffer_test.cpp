#include "networking/io/byte_buffer.h"

#include <gtest/gtest.h>

#include <cstring>
#include <string>
#include <string_view>

namespace dsoc::net {
namespace {

std::span<const std::byte> bytes(std::string_view text) { return std::as_bytes(std::span(text)); }

std::string contents(const ByteBuffer& buffer) {
    const auto data = buffer.readable();
    return {reinterpret_cast<const char*>(data.data()), data.size()};
}

TEST(ByteBuffer, StartsEmpty) {
    const ByteBuffer buffer;
    EXPECT_TRUE(buffer.empty());
    EXPECT_EQ(buffer.size(), 0u);
    EXPECT_EQ(buffer.capacity(), 0u);
}

TEST(ByteBuffer, AppendAndConsumeAreFifo) {
    ByteBuffer buffer;
    buffer.append(bytes("hello "));
    buffer.append(bytes("world"));
    EXPECT_EQ(contents(buffer), "hello world");
    buffer.consume(6);
    EXPECT_EQ(contents(buffer), "world");
    buffer.consume(5);
    EXPECT_TRUE(buffer.empty());
}

TEST(ByteBuffer, PrepareAndCommitWriteInPlace) {
    ByteBuffer buffer;
    auto region = buffer.prepare(3);
    ASSERT_GE(region.size(), 3u);
    std::memcpy(region.data(), "abc", 3);
    buffer.commit(2);
    EXPECT_EQ(contents(buffer), "ab");
}

TEST(ByteBuffer, CompactionPreservesUnreadData) {
    ByteBuffer buffer;
    const std::string first(3000, 'a');
    buffer.append(bytes(first));
    const std::size_t capacity = buffer.capacity();
    buffer.consume(2990);  // 10 bytes live at the end of the storage.

    const std::string second(capacity - 100, 'b');
    buffer.append(bytes(second));  // Fits after compaction without growing.
    EXPECT_EQ(buffer.capacity(), capacity);
    EXPECT_EQ(contents(buffer), std::string(10, 'a') + second);
}

TEST(ByteBuffer, GrowsWhenLiveDataIsLarge) {
    ByteBuffer buffer;
    const std::string data(10000, 'x');
    buffer.append(bytes(data));
    buffer.append(bytes(data));
    EXPECT_EQ(buffer.size(), 20000u);
    EXPECT_EQ(contents(buffer), data + data);
}

TEST(ByteBuffer, ReleasesLargeStorageWhenDrained) {
    ByteBuffer buffer;
    const std::string big(ByteBuffer::kRetainLimit + 1, 'x');
    buffer.append(bytes(big));
    EXPECT_GT(buffer.capacity(), ByteBuffer::kRetainLimit);
    buffer.consume(buffer.size());
    EXPECT_EQ(buffer.capacity(), 0u);
}

TEST(ByteBuffer, KeepsSmallStorageWhenDrained) {
    ByteBuffer buffer;
    buffer.append(bytes("abc"));
    const std::size_t capacity = buffer.capacity();
    buffer.consume(3);
    EXPECT_EQ(buffer.capacity(), capacity);
}

}  // namespace
}  // namespace dsoc::net
