// Connection behaviour over a socketpair: deterministic and fast, no TCP
// handshake involved. TCP-specific behaviour is covered by the integration
// tests.

#include "networking/connection/connection.h"

#include "networking/io/unique_fd.h"
#include "support/loop_thread.h"

#include <sys/socket.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <array>
#include <optional>
#include <string>
#include <vector>

namespace dsoc::net {
namespace {

using namespace std::chrono_literals;
using testing::eventually;
using testing::LoopThread;

std::vector<std::byte> encode(MessageType type, std::string_view payload) {
    const auto header = encode_frame_header(type, static_cast<std::uint32_t>(payload.size()));
    std::vector<std::byte> out(header.begin(), header.end());
    const auto body = std::as_bytes(std::span(payload));
    out.insert(out.end(), body.begin(), body.end());
    return out;
}

void write_all(int fd, std::span<const std::byte> data) {
    while (!data.empty()) {
        const ssize_t n = ::write(fd, data.data(), data.size());
        ASSERT_GT(n, 0);
        data = data.subspan(static_cast<std::size_t>(n));
    }
}

class ConnectionTest : public ::testing::Test {
protected:
    // Loop-thread state.
    struct State {
        std::vector<std::string> frames;
        int close_calls = 0;
        std::optional<CloseReason> close_reason;
        std::shared_ptr<Connection> connection;
    };

    ConnectionTest() {
        std::array<int, 2> fds{};
        EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, fds.data()),
                  0);
        local_ = UniqueFd(fds[0]);
        peer_ = UniqueFd(fds[1]);
    }

    ~ConnectionTest() override {
        loop_.call([&] { state_.connection.reset(); });
    }

    void create(ConnectionOptions options = {},
                std::function<void(Connection&, const Frame&)> on_frame = {}) {
        loop_.call([&] {
            Connection::Callbacks callbacks{
                .on_frame = on_frame ? std::move(on_frame)
                                     : [this](Connection&, const Frame& frame) {
                                           state_.frames.emplace_back(
                                               reinterpret_cast<const char*>(frame.payload.data()),
                                               frame.payload.size());
                                       },
                .on_close =
                    [this](Connection&, CloseReason reason, std::error_code) {
                        ++state_.close_calls;
                        state_.close_reason = reason;
                    },
            };
            state_.connection = Connection::create(loop_.loop(), std::move(local_), SocketAddress{},
                                                   options, std::move(callbacks),
                                                   Logger::disabled());
        });
    }

    LoopThread loop_;
    UniqueFd local_;
    UniqueFd peer_;  // The test writes to and reads from this end directly.
    State state_;
};

TEST_F(ConnectionTest, DeliversFramesWrittenByPeer) {
    create();
    write_all(peer_.get(), encode(1, "first"));
    write_all(peer_.get(), encode(1, "second"));
    ASSERT_TRUE(eventually(loop_, [&] { return state_.frames.size() == 2; }));
    EXPECT_EQ(loop_.call([&] { return state_.frames; }),
              (std::vector<std::string>{"first", "second"}));
}

TEST_F(ConnectionTest, SendWritesFramesToPeer) {
    create();
    const auto result = loop_.call([&] {
        return state_.connection->send(3, std::as_bytes(std::span(std::string_view("ping"))));
    });
    EXPECT_EQ(result, SendResult::queued);

    const auto expected = encode(3, "ping");
    std::vector<std::byte> received(expected.size());
    std::size_t got = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (got < received.size() && std::chrono::steady_clock::now() < deadline) {
        const ssize_t n = ::read(peer_.get(), received.data() + got, received.size() - got);
        if (n > 0) got += static_cast<std::size_t>(n);
    }
    EXPECT_EQ(received, expected);
}

TEST_F(ConnectionTest, LocalCloseNotifiesOnceAndAsynchronously) {
    create();
    const int calls_inside_close = loop_.call([&] {
        state_.connection->close();
        state_.connection->close();  // Idempotent.
        return state_.close_calls;
    });
    EXPECT_EQ(calls_inside_close, 0);
    ASSERT_TRUE(eventually(loop_, [&] { return state_.close_calls == 1; }));
    EXPECT_EQ(loop_.call([&] { return state_.close_reason; }), CloseReason::local);
    EXPECT_EQ(loop_.call([&] {
        return state_.connection->send(1, {});
    }), SendResult::closed);
}

TEST_F(ConnectionTest, DetectsPeerClose) {
    create();
    peer_.reset();
    ASSERT_TRUE(eventually(loop_, [&] { return state_.close_calls == 1; }));
    EXPECT_EQ(loop_.call([&] { return state_.close_reason; }), CloseReason::peer_closed);
}

TEST_F(ConnectionTest, ClosesOnMalformedFrame) {
    create();
    const std::array<std::byte, kFrameHeaderSize> garbage{};
    write_all(peer_.get(), garbage);
    ASSERT_TRUE(eventually(loop_, [&] { return state_.close_calls == 1; }));
    EXPECT_EQ(loop_.call([&] { return state_.close_reason; }), CloseReason::protocol_error);
}

TEST_F(ConnectionTest, ClosesOnOversizedFrame) {
    ConnectionOptions options;
    options.max_frame_payload = 8;
    create(options);
    write_all(peer_.get(), encode(1, "123456789"));
    ASSERT_TRUE(eventually(loop_, [&] { return state_.close_calls == 1; }));
    EXPECT_EQ(loop_.call([&] { return state_.close_reason; }), CloseReason::protocol_error);
}

TEST_F(ConnectionTest, SendRejectsOversizedPayload) {
    ConnectionOptions options;
    options.max_frame_payload = 8;
    create(options);
    const auto result = loop_.call([&] {
        return state_.connection->send(1, std::as_bytes(std::span(std::string_view("123456789"))));
    });
    EXPECT_EQ(result, SendResult::too_large);
}

TEST_F(ConnectionTest, CallbackMayDropLastReference) {
    // The frame callback releases the only owning reference. The connection
    // must survive until its handler returns (verified by ASan) and deliver
    // no further frames.
    int frames_seen = 0;  // Loop thread only.
    create({}, [&](Connection&, const Frame&) {
        ++frames_seen;
        state_.connection.reset();
    });
    std::vector<std::byte> two = encode(1, "a");
    const auto second = encode(1, "b");
    two.insert(two.end(), second.begin(), second.end());
    write_all(peer_.get(), two);

    ASSERT_TRUE(eventually(loop_, [&] { return frames_seen >= 1; }));
    std::this_thread::sleep_for(20ms);
    EXPECT_EQ(loop_.call([&] { return frames_seen; }), 1);
}

TEST_F(ConnectionTest, IdleTimeoutClosesQuietConnection) {
    ConnectionOptions options;
    options.idle_timeout = 50ms;
    create(options);
    ASSERT_TRUE(eventually(loop_, [&] { return state_.close_calls == 1; }));
    EXPECT_EQ(loop_.call([&] { return state_.close_reason; }), CloseReason::idle_timeout);
}

TEST_F(ConnectionTest, ForcedPartialReadsStillDecodeFrames) {
    ConnectionOptions options;
    options.io_chunk_limit = 3;
    create(options);
    std::vector<std::byte> stream;
    for (int i = 0; i < 50; ++i) {
        const auto frame = encode(1, std::string(static_cast<std::size_t>(i), 'z'));
        stream.insert(stream.end(), frame.begin(), frame.end());
    }
    write_all(peer_.get(), stream);
    ASSERT_TRUE(eventually(loop_, [&] { return state_.frames.size() == 50; }));
    const auto frames = loop_.call([&] { return state_.frames; });
    for (std::size_t i = 0; i < frames.size(); ++i) {
        EXPECT_EQ(frames[i], std::string(i, 'z'));
    }
}

}  // namespace
}  // namespace dsoc::net
