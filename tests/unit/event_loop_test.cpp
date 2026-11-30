#include "networking/io/event_loop.h"

#include "networking/io/unique_fd.h"
#include "support/loop_thread.h"

#include <fcntl.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

namespace dsoc::net {
namespace {

using namespace std::chrono_literals;
using testing::eventually;
using testing::LoopThread;

struct Pipe {
    UniqueFd read_end;
    UniqueFd write_end;
};

Pipe make_pipe() {
    std::array<int, 2> fds{};
    EXPECT_EQ(::pipe2(fds.data(), O_NONBLOCK | O_CLOEXEC), 0);
    return {UniqueFd(fds[0]), UniqueFd(fds[1])};
}

void write_byte(const UniqueFd& fd) {
    const char c = 'x';
    ASSERT_EQ(::write(fd.get(), &c, 1), 1);
}

TEST(UniqueFd, ClosesOnDestructionAndTransfersOnMove) {
    auto pipe = make_pipe();
    const int raw = pipe.read_end.get();
    UniqueFd moved = std::move(pipe.read_end);
    EXPECT_FALSE(pipe.read_end.valid());
    EXPECT_EQ(moved.get(), raw);
    moved.reset();
    EXPECT_EQ(::fcntl(raw, F_GETFD), -1);  // Closed.
}

TEST(EventLoop, TimersFireInDeadlineOrder) {
    EventLoop loop(Logger::disabled());
    std::vector<int> order;
    loop.run_after(30ms, [&] { order.push_back(3); });
    loop.run_after(10ms, [&] { order.push_back(1); });
    loop.run_after(20ms, [&] { order.push_back(2); });
    loop.run_after(40ms, [&] { loop.stop(); });
    loop.run();
    EXPECT_EQ(order, (std::vector<int>{1, 2, 3}));
}

TEST(EventLoop, TimerDoesNotFireEarly) {
    EventLoop loop(Logger::disabled());
    const auto start = EventLoop::Clock::now();
    EventLoop::Clock::time_point fired{};
    loop.run_after(25ms, [&] {
        fired = EventLoop::Clock::now();
        loop.stop();
    });
    loop.run();
    EXPECT_GE(fired - start, 25ms);
}

TEST(EventLoop, CancelledTimerDoesNotFire) {
    EventLoop loop(Logger::disabled());
    bool fired = false;
    const auto id = loop.run_after(10ms, [&] { fired = true; });
    loop.cancel(id);
    loop.run_after(30ms, [&] { loop.stop(); });
    loop.run();
    EXPECT_FALSE(fired);
}

TEST(EventLoop, TimerCanCancelAnotherDueTimer) {
    EventLoop loop(Logger::disabled());
    bool second_fired = false;
    EventLoop::TimerId second = 0;
    loop.run_after(5ms, [&] { loop.cancel(second); });
    second = loop.run_after(5ms, [&] { second_fired = true; });
    loop.run_after(30ms, [&] { loop.stop(); });
    loop.run();
    EXPECT_FALSE(second_fired);
}

TEST(EventLoop, ZeroDelayTimerReschedulingItselfDoesNotStarveIo) {
    EventLoop loop(Logger::disabled());
    auto pipe = make_pipe();
    bool io_seen = false;
    std::error_code ec;
    const auto watch = loop.watch(pipe.read_end.get(), EPOLLIN, [&](std::uint32_t) {
        io_seen = true;
        loop.stop();
    }, ec);
    ASSERT_FALSE(ec);
    std::function<void()> spin = [&] { loop.run_after(0ms, spin); };
    loop.run_after(0ms, spin);
    write_byte(pipe.write_end);
    loop.run();
    EXPECT_TRUE(io_seen);
    loop.unwatch(watch);
}

TEST(EventLoop, PostFromAnotherThreadRunsOnLoopThread) {
    LoopThread loop;
    std::atomic<bool> ran_on_loop{false};
    std::thread poster([&] {
        loop.loop().post([&] { ran_on_loop = loop.loop().in_loop_thread(); });
    });
    poster.join();
    EXPECT_TRUE(eventually(loop, [&] { return ran_on_loop.load(); }));
}

TEST(EventLoop, PostedTasksRunInOrder) {
    LoopThread loop;
    std::vector<int> order;  // Loop thread only.
    for (int i = 0; i < 100; ++i) {
        loop.loop().post([&order, i] { order.push_back(i); });
    }
    const auto result = loop.call([&] { return order; });
    ASSERT_EQ(result.size(), 100u);
    for (int i = 0; i < 100; ++i) {
        EXPECT_EQ(result[static_cast<std::size_t>(i)], i);
    }
}

TEST(EventLoop, StopFromAnotherThreadReturnsFromRun) {
    EventLoop loop(Logger::disabled());
    std::thread stopper([&] {
        std::this_thread::sleep_for(20ms);
        loop.stop();
    });
    loop.run();  // Must return.
    stopper.join();
}

TEST(EventLoop, DispatchesReadableDescriptor) {
    EventLoop loop(Logger::disabled());
    auto pipe = make_pipe();
    int calls = 0;
    std::error_code ec;
    const auto watch = loop.watch(pipe.read_end.get(), EPOLLIN, [&](std::uint32_t events) {
        EXPECT_NE(events & EPOLLIN, 0u);
        ++calls;
        char c;
        EXPECT_EQ(::read(pipe.read_end.get(), &c, 1), 1);
        loop.stop();
    }, ec);
    ASSERT_FALSE(ec);
    write_byte(pipe.write_end);
    loop.run();
    EXPECT_EQ(calls, 1);
    loop.unwatch(watch);
}

TEST(EventLoop, CallbackMayUnwatchAnotherReadyDescriptor) {
    EventLoop loop(Logger::disabled());
    auto a = make_pipe();
    auto b = make_pipe();
    int calls = 0;
    EventLoop::WatchId watch_a = 0;
    EventLoop::WatchId watch_b = 0;
    std::error_code ec;
    // Whichever runs first unwatches the other; both are ready in the same batch.
    watch_a = loop.watch(a.read_end.get(), EPOLLIN, [&](std::uint32_t) {
        ++calls;
        loop.unwatch(watch_b);
        loop.unwatch(watch_a);
    }, ec);
    ASSERT_FALSE(ec);
    watch_b = loop.watch(b.read_end.get(), EPOLLIN, [&](std::uint32_t) {
        ++calls;
        loop.unwatch(watch_a);
        loop.unwatch(watch_b);
    }, ec);
    ASSERT_FALSE(ec);
    write_byte(a.write_end);
    write_byte(b.write_end);
    loop.run_after(30ms, [&] { loop.stop(); });
    loop.run();
    EXPECT_EQ(calls, 1);
}

TEST(EventLoop, WatchFailsForInvalidDescriptor) {
    EventLoop loop(Logger::disabled());
    std::error_code ec;
    const auto id = loop.watch(-1, EPOLLIN, [](std::uint32_t) {}, ec);
    EXPECT_EQ(id, 0u);
    EXPECT_TRUE(ec);
}

}  // namespace
}  // namespace dsoc::net
