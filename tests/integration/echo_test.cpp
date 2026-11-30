// End-to-end tests of the networking layer over real TCP sockets on loopback.
// The echo server and the client each run on their own event-loop thread.

#include "echo/echo_server.h"
#include "networking/connection/connection.h"
#include "networking/io/unique_fd.h"
#include "networking/tcp/connector.h"
#include "networking/tcp/resolver.h"
#include "networking/tcp/socket.h"
#include "support/loop_thread.h"

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

namespace dsoc::net {
namespace {

using namespace std::chrono_literals;
using testing::eventually;
using testing::LoopThread;

constexpr MessageType kEcho = 7;

std::string make_payload(std::size_t index, std::size_t size) {
    std::string payload(size, '\0');
    for (std::size_t i = 0; i < size; ++i) {
        payload[i] = static_cast<char>('a' + (index * 7 + i) % 26);
    }
    return payload;
}

std::span<const std::byte> as_bytes(const std::string& text) {
    return std::as_bytes(std::span(text));
}

/// A blocking socket bound to an ephemeral loopback port, optionally
/// listening. Used to get an unused port or a peer that never reads.
UniqueFd bind_loopback(bool listen, int receive_buffer = 0) {
    UniqueFd fd(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    EXPECT_TRUE(fd.valid());
    if (receive_buffer > 0) {
        EXPECT_FALSE(set_socket_buffer_sizes(fd.get(), receive_buffer));
    }
    const auto address = *SocketAddress::from_numeric("127.0.0.1", 0);
    EXPECT_EQ(::bind(fd.get(), address.data(), address.size()), 0);
    if (listen) {
        EXPECT_EQ(::listen(fd.get(), 16), 0);
    }
    return fd;
}

class EchoTest : public ::testing::Test {
protected:
    // Client-side state, touched only on the client loop thread.
    struct Client {
        std::vector<std::string> received;
        std::vector<CloseReason> disconnect_reasons;
        int connects = 0;
        std::shared_ptr<Connection> connection;
    };

    ~EchoTest() override {
        client_loop_.call([&] {
            connector_.reset();
            client_.connection.reset();
            resolver_.reset();
        });
        server_loop_.call([&] { server_.reset(); });
    }

    static ConnectorOptions fast_reconnect() {
        ConnectorOptions options;
        options.backoff = {.initial = 10ms, .max = 100ms};
        options.connect_timeout = 2s;
        return options;
    }

    std::uint16_t start_server(ConnectionOptions options = {}, std::uint16_t port = 0) {
        return server_loop_.call([&] {
            server_ = std::make_unique<tools::EchoServer>(server_loop_.loop(), options,
                                                          Logger::disabled());
            const auto ec = server_->start(*SocketAddress::from_numeric("127.0.0.1", port));
            if (ec) {
                ADD_FAILURE() << "server start failed: " << ec.message();
                return std::uint16_t{0};
            }
            return server_->address()->port();
        });
    }

    void start_client(std::string host, std::uint16_t port,
                      ConnectorOptions options = fast_reconnect()) {
        client_loop_.call([&] {
            resolver_ = std::make_unique<Resolver>(client_loop_.loop());
            Connector::Callbacks callbacks{
                .on_connected =
                    [this](const std::shared_ptr<Connection>& connection) {
                        ++client_.connects;
                        client_.connection = connection;
                    },
                .on_frame =
                    [this](Connection&, const Frame& frame) {
                        client_.received.emplace_back(
                            reinterpret_cast<const char*>(frame.payload.data()),
                            frame.payload.size());
                    },
                .on_disconnected =
                    [this](CloseReason reason, std::error_code) {
                        client_.disconnect_reasons.push_back(reason);
                        client_.connection.reset();
                    },
            };
            connector_ = std::make_unique<Connector>(client_loop_.loop(), *resolver_,
                                                     HostPort{host, port}, options,
                                                     std::move(callbacks), Logger::disabled(),
                                                     /*seed=*/1);
            connector_->start();
        });
    }

    bool wait_for_connects(int count) {
        return eventually(client_loop_, [&] { return client_.connects >= count; });
    }

    /// Sends `payloads` on the current client connection and waits until all
    /// echoes arrive. Returns false if sending failed or echoes are missing.
    bool echo_round_trip(const std::vector<std::string>& payloads) {
        const std::size_t before = client_loop_.call([&] { return client_.received.size(); });
        const bool sent = client_loop_.call([&] {
            if (!client_.connection) {
                return false;
            }
            for (const auto& payload : payloads) {
                if (client_.connection->send(kEcho, as_bytes(payload)) != SendResult::queued) {
                    return false;
                }
            }
            return true;
        });
        if (!sent) {
            return false;
        }
        if (!eventually(client_loop_,
                        [&] { return client_.received.size() >= before + payloads.size(); })) {
            return false;
        }
        const auto received = client_loop_.call([&] { return client_.received; });
        return std::equal(payloads.begin(), payloads.end(),
                          received.begin() + static_cast<std::ptrdiff_t>(before));
    }

    LoopThread server_loop_;
    LoopThread client_loop_;
    std::unique_ptr<tools::EchoServer> server_;  // Server loop thread only.
    std::unique_ptr<Resolver> resolver_;         // Client loop thread only.
    std::unique_ptr<Connector> connector_;       // Client loop thread only.
    Client client_;
};

TEST_F(EchoTest, EchoesFramesInOrder) {
    const auto port = start_server();
    start_client("127.0.0.1", port);
    ASSERT_TRUE(wait_for_connects(1));

    std::vector<std::string> payloads;
    for (std::size_t i = 0; i < 200; ++i) {
        payloads.push_back(make_payload(i, (i * 37) % 4096));
    }
    EXPECT_TRUE(echo_round_trip(payloads));
}

TEST_F(EchoTest, ForcedPartialReadsAndWritesOnBothSides) {
    ConnectionOptions server_options;
    server_options.io_chunk_limit = 7;
    const auto port = start_server(server_options);

    auto client_options = fast_reconnect();
    client_options.connection.io_chunk_limit = 7;
    start_client("127.0.0.1", port, client_options);
    ASSERT_TRUE(wait_for_connects(1));

    std::vector<std::string> payloads;
    for (std::size_t i = 0; i < 100; ++i) {
        payloads.push_back(make_payload(i, (i * 53) % 2000));
    }
    EXPECT_TRUE(echo_round_trip(payloads));
}

TEST_F(EchoTest, LargeFramesThroughSmallSocketBuffers) {
    // Kernel buffers much smaller than a frame force EAGAIN and many partial
    // writes per frame. (Not smaller still: with ~4 KiB windows on both ends,
    // delayed ACKs throttle loopback to ~100 KB/s and the test only measures that.)
    ConnectionOptions server_options;
    server_options.socket_buffer_size = 32 * 1024;
    const auto port = start_server(server_options);

    auto client_options = fast_reconnect();
    client_options.connection.socket_buffer_size = 32 * 1024;
    start_client("127.0.0.1", port, client_options);
    ASSERT_TRUE(wait_for_connects(1));

    std::vector<std::string> payloads;
    for (std::size_t i = 0; i < 8; ++i) {
        payloads.push_back(make_payload(i, 1024 * 1024 + i));
    }
    EXPECT_TRUE(echo_round_trip(payloads));
}

TEST_F(EchoTest, ResolvesHostNamesThroughResolver) {
    // "localhost" may resolve to ::1 first; the server only listens on IPv4,
    // so this also checks that every resolved address is tried.
    const auto port = start_server();
    start_client("localhost", port);
    ASSERT_TRUE(wait_for_connects(1));
    EXPECT_TRUE(echo_round_trip({"hello"}));
}

TEST_F(EchoTest, ReconnectsAfterServerClosesConnection) {
    const auto port = start_server();
    start_client("127.0.0.1", port);
    ASSERT_TRUE(wait_for_connects(1));
    ASSERT_TRUE(echo_round_trip({"before"}));

    server_loop_.call([&] { server_->close_connections(); });

    ASSERT_TRUE(wait_for_connects(2));
    EXPECT_EQ(client_loop_.call([&] { return client_.disconnect_reasons; }),
              std::vector<CloseReason>{CloseReason::peer_closed});
    EXPECT_TRUE(echo_round_trip({"after"}));
}

TEST_F(EchoTest, ReconnectsAfterServerRestart) {
    const auto port = start_server();
    start_client("127.0.0.1", port);
    ASSERT_TRUE(wait_for_connects(1));

    server_loop_.call([&] { server_.reset(); });
    ASSERT_TRUE(eventually(client_loop_, [&] { return client_.disconnect_reasons.size() == 1; }));
    // With nothing listening, attempts fail and back off.
    ASSERT_TRUE(eventually(client_loop_, [&] { return connector_->failed_attempts() >= 2; }));

    ASSERT_EQ(start_server({}, port), port);
    ASSERT_TRUE(wait_for_connects(2));
    EXPECT_TRUE(echo_round_trip({"back again"}));
}

TEST_F(EchoTest, RetriesWithBackoffWhileNothingListens) {
    std::uint16_t port = 0;
    {
        // Reserve an ephemeral port, then release it so nothing listens there.
        const auto fd = bind_loopback(/*listen=*/false);
        port = local_address(fd.get())->port();
    }
    start_client("127.0.0.1", port);
    ASSERT_TRUE(eventually(client_loop_, [&] { return connector_->failed_attempts() >= 3; }));
    EXPECT_EQ(client_loop_.call([&] { return client_.connects; }), 0);
}

TEST_F(EchoTest, ServerClosesIdleConnections) {
    ConnectionOptions server_options;
    server_options.idle_timeout = 100ms;
    const auto port = start_server(server_options);
    start_client("127.0.0.1", port);
    ASSERT_TRUE(wait_for_connects(1));

    ASSERT_TRUE(eventually(client_loop_, [&] { return !client_.disconnect_reasons.empty(); }));
    EXPECT_EQ(client_loop_.call([&] { return client_.disconnect_reasons.front(); }),
              CloseReason::peer_closed);
}

TEST_F(EchoTest, TrafficKeepsConnectionAlivePastIdleTimeout) {
    ConnectionOptions server_options;
    server_options.idle_timeout = 300ms;
    const auto port = start_server(server_options);
    start_client("127.0.0.1", port);
    ASSERT_TRUE(wait_for_connects(1));

    // Send every 50 ms for 1 s, well past the idle timeout.
    for (int i = 0; i < 20; ++i) {
        ASSERT_TRUE(echo_round_trip({"keepalive"}));
        std::this_thread::sleep_for(50ms);
    }
    EXPECT_TRUE(client_loop_.call([&] { return client_.disconnect_reasons.empty(); }));
}

TEST_F(EchoTest, ServerDropsClientSendingGarbage) {
    const auto port = start_server();
    UniqueFd raw(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    const auto address = *SocketAddress::from_numeric("127.0.0.1", port);
    ASSERT_EQ(::connect(raw.get(), address.data(), address.size()), 0);

    const std::string garbage(64, 'G');
    ASSERT_EQ(::write(raw.get(), garbage.data(), garbage.size()),
              static_cast<ssize_t>(garbage.size()));

    const timeval timeout{.tv_sec = 10, .tv_usec = 0};
    ASSERT_EQ(::setsockopt(raw.get(), SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout), 0);
    char byte = 0;
    const ssize_t n = ::read(raw.get(), &byte, 1);
    // EOF, or a reset if the server closed with unread data in its buffer.
    EXPECT_TRUE(n == 0 || (n < 0 && errno == ECONNRESET)) << "read returned " << n;
}

TEST_F(EchoTest, SendReportsBackpressureWhenPeerStopsReading) {
    // A peer that completes the handshake (via the kernel backlog) but never
    // accepts or reads. Small buffers make the kernel absorb little data.
    const auto sink = bind_loopback(/*listen=*/true, /*receive_buffer=*/4096);
    const auto port = local_address(sink.get())->port();

    constexpr std::size_t kMaxOutbound = 256 * 1024;
    auto options = fast_reconnect();
    options.connection.max_outbound_bytes = kMaxOutbound;
    options.connection.max_frame_payload = 64 * 1024;
    options.connection.socket_buffer_size = 4096;
    start_client("127.0.0.1", port, options);
    ASSERT_TRUE(wait_for_connects(1));

    const auto [result, queued, outbound, too_large] = client_loop_.call([&] {
        const std::string chunk(16 * 1024, 'x');
        auto& connection = *client_.connection;
        int sent = 0;
        SendResult last = SendResult::queued;
        while (sent < 10000 && (last = connection.send(kEcho, as_bytes(chunk))) ==
                                   SendResult::queued) {
            ++sent;
        }
        const std::string oversized(64 * 1024 + 1, 'y');
        return std::tuple(last, sent, connection.outbound_bytes(),
                          connection.send(kEcho, as_bytes(oversized)));
    });
    EXPECT_EQ(result, SendResult::backpressure);
    EXPECT_GT(queued, 0);
    EXPECT_LE(outbound, kMaxOutbound);
    EXPECT_EQ(too_large, SendResult::too_large);
}

}  // namespace
}  // namespace dsoc::net
