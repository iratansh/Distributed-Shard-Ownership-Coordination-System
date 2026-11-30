#include "networking/tcp/backoff.h"
#include "networking/tcp/resolver.h"
#include "networking/tcp/socket_address.h"

#include <gtest/gtest.h>

#include <chrono>

namespace dsoc::net {
namespace {

using namespace std::chrono_literals;

// --- SocketAddress ----------------------------------------------------------------

TEST(SocketAddress, ParsesIpv4) {
    const auto address = SocketAddress::from_numeric("10.1.2.3", 7001);
    ASSERT_TRUE(address);
    EXPECT_EQ(address->family(), AF_INET);
    EXPECT_EQ(address->port(), 7001);
    EXPECT_EQ(address->to_string(), "10.1.2.3:7001");
}

TEST(SocketAddress, ParsesIpv6) {
    const auto address = SocketAddress::from_numeric("fd00::3", 80);
    ASSERT_TRUE(address);
    EXPECT_EQ(address->family(), AF_INET6);
    EXPECT_EQ(address->to_string(), "[fd00::3]:80");
}

TEST(SocketAddress, RejectsHostnamesAndGarbage) {
    EXPECT_FALSE(SocketAddress::from_numeric("localhost", 1));
    EXPECT_FALSE(SocketAddress::from_numeric("node1", 1));
    EXPECT_FALSE(SocketAddress::from_numeric("1.2.3", 1));
    EXPECT_FALSE(SocketAddress::from_numeric("", 1));
}

TEST(SocketAddress, EqualityComparesFamilyAddressAndPort) {
    const auto a = *SocketAddress::from_numeric("127.0.0.1", 1);
    EXPECT_EQ(a, *SocketAddress::from_numeric("127.0.0.1", 1));
    EXPECT_NE(a, *SocketAddress::from_numeric("127.0.0.1", 2));
    EXPECT_NE(a, *SocketAddress::from_numeric("127.0.0.2", 1));
    EXPECT_NE(a, *SocketAddress::from_numeric("::1", 1));
    EXPECT_EQ(SocketAddress{}, SocketAddress{});
    EXPECT_EQ(SocketAddress{}.to_string(), "<none>");
}

// --- resolve_blocking -------------------------------------------------------------

TEST(ResolveBlocking, ResolvesLocalhost) {
    std::error_code ec;
    const auto addresses = resolve_blocking(HostPort{"localhost", 7001}, ec);
    ASSERT_FALSE(ec) << ec.message();
    ASSERT_FALSE(addresses.empty());
    for (const auto& address : addresses) {
        EXPECT_EQ(address.port(), 7001);
    }
}

TEST(ResolveBlocking, ReportsUnknownHost) {
    std::error_code ec;
    // .invalid is reserved and never resolves (RFC 2606).
    const auto addresses = resolve_blocking(HostPort{"no-such-host.invalid", 1}, ec);
    EXPECT_TRUE(ec);
    EXPECT_TRUE(addresses.empty());
}

// --- Backoff ------------------------------------------------------------------------

TEST(Backoff, DelaysDoubleWithinJitterBoundsAndCap) {
    Backoff backoff({.initial = 100ms, .max = 1000ms}, /*seed=*/1);
    const std::chrono::milliseconds bases[] = {100ms, 200ms, 400ms, 800ms, 1000ms, 1000ms};
    for (const auto base : bases) {
        const auto delay = backoff.next();
        EXPECT_GE(delay, base / 2);
        EXPECT_LE(delay, base);
    }
}

TEST(Backoff, ResetReturnsToInitialDelay) {
    Backoff backoff({.initial = 100ms, .max = 10s}, /*seed=*/2);
    for (int i = 0; i < 5; ++i) {
        (void)backoff.next();
    }
    backoff.reset();
    EXPECT_LE(backoff.next(), 100ms);
}

TEST(Backoff, SameSeedGivesSameSequence) {
    Backoff a({.initial = 50ms, .max = 5s}, /*seed=*/42);
    Backoff b({.initial = 50ms, .max = 5s}, /*seed=*/42);
    for (int i = 0; i < 10; ++i) {
        EXPECT_EQ(a.next(), b.next());
    }
}

TEST(Backoff, ClampsNonPositiveInitialDelay) {
    Backoff backoff({.initial = 0ms, .max = 0ms}, /*seed=*/3);
    EXPECT_LE(backoff.next(), 1ms);
}

}  // namespace
}  // namespace dsoc::net
