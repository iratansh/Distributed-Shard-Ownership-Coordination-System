#pragma once

#include "core/logging/logging.h"
#include "networking/io/event_loop.h"

#include <chrono>
#include <exception>
#include <future>
#include <thread>
#include <type_traits>

namespace dsoc::testing {

/// Runs an EventLoop on a background thread for tests.
///
/// Everything that touches loop-owned objects (creating, using, destroying
/// them) should go through call(), which runs a function on the loop thread
/// and waits for its result.
class LoopThread {
public:
    LoopThread() : thread_([this] { loop_.run(); }) {}
    ~LoopThread() {
        loop_.stop();
        thread_.join();
    }

    LoopThread(const LoopThread&) = delete;
    LoopThread& operator=(const LoopThread&) = delete;

    [[nodiscard]] net::EventLoop& loop() noexcept { return loop_; }

    /// Runs `fn` on the loop thread and returns its result. Exceptions are
    /// rethrown on the calling thread.
    template <typename F>
    auto call(F&& fn) -> std::invoke_result_t<F&> {
        using Result = std::invoke_result_t<F&>;
        std::promise<Result> promise;
        auto future = promise.get_future();
        loop_.post([&fn, &promise] {
            try {
                if constexpr (std::is_void_v<Result>) {
                    fn();
                    promise.set_value();
                } else {
                    promise.set_value(fn());
                }
            } catch (...) {
                promise.set_exception(std::current_exception());
            }
        });
        return future.get();
    }

private:
    net::EventLoop loop_{Logger::disabled()};
    std::thread thread_;  // Declared after loop_ so the loop exists before run().
};

/// Polls `predicate` on the loop thread until it returns true or `timeout`
/// elapses. Returns the final result.
template <typename Predicate>
bool eventually(LoopThread& loop, Predicate&& predicate,
                std::chrono::milliseconds timeout = std::chrono::seconds{10}) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (loop.call(predicate)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds{2});
    }
    return loop.call(predicate);
}

}  // namespace dsoc::testing
