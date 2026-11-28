#include "core/logging/logging.h"

#include <gtest/gtest.h>

#include <chrono>
#include <format>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {

// Counts how many times it is formatted, to verify disabled levels skip formatting.
struct FormatCounter {
    int* count;
};

}  // namespace

template <>
struct std::formatter<FormatCounter> {
    constexpr auto parse(std::format_parse_context& ctx) { return ctx.begin(); }
    auto format(const FormatCounter& counter, std::format_context& ctx) const {
        ++*counter.count;
        return std::format_to(ctx.out(), "counted");
    }
};

namespace dsoc {
namespace {

class CaptureSink final : public LogSink {
public:
    struct Entry {
        LogLevel level;
        std::string component;
        std::string message;
    };

    void write(const LogRecord& record) override {
        const std::lock_guard lock(mutex_);
        entries_.push_back(
            {record.level, std::string(record.component), std::string(record.message)});
    }

    std::vector<Entry> entries() const {
        const std::lock_guard lock(mutex_);
        return entries_;
    }

private:
    mutable std::mutex mutex_;
    std::vector<Entry> entries_;
};

TEST(LogLevel, ParsesAndFormatsNames) {
    EXPECT_EQ(parse_log_level("trace"), LogLevel::trace);
    EXPECT_EQ(parse_log_level("debug"), LogLevel::debug);
    EXPECT_EQ(parse_log_level("info"), LogLevel::info);
    EXPECT_EQ(parse_log_level("warn"), LogLevel::warn);
    EXPECT_EQ(parse_log_level("error"), LogLevel::error);
    EXPECT_FALSE(parse_log_level("INFO"));
    EXPECT_FALSE(parse_log_level("verbose"));
    EXPECT_EQ(to_string(LogLevel::warn), "WARN");
}

TEST(Logger, FiltersMessagesBelowMinimumLevel) {
    const auto sink = std::make_shared<CaptureSink>();
    const Logger log(sink, LogLevel::info, "node1");

    log.debug("dropped");
    log.info("kept {}", 1);
    log.error("kept {}", 2);

    const auto entries = sink->entries();
    ASSERT_EQ(entries.size(), 2u);
    EXPECT_EQ(entries[0].level, LogLevel::info);
    EXPECT_EQ(entries[0].message, "kept 1");
    EXPECT_EQ(entries[1].level, LogLevel::error);
    EXPECT_EQ(entries[1].message, "kept 2");
}

TEST(Logger, DoesNotFormatArgumentsForDisabledLevels) {
    const auto sink = std::make_shared<CaptureSink>();
    const Logger log(sink, LogLevel::warn, "node1");
    int count = 0;

    log.info("{}", FormatCounter{&count});
    EXPECT_EQ(count, 0);

    log.warn("{}", FormatCounter{&count});
    EXPECT_EQ(count, 1);
}

TEST(Logger, ChildAppendsComponentName) {
    const auto sink = std::make_shared<CaptureSink>();
    const Logger root(sink, LogLevel::trace, "node1");
    const Logger raft = root.child("raft");
    const Logger raft_log = raft.child("log");

    EXPECT_EQ(raft.component(), "node1.raft");
    EXPECT_EQ(raft_log.component(), "node1.raft.log");

    raft_log.trace("x");
    const auto entries = sink->entries();
    ASSERT_EQ(entries.size(), 1u);
    EXPECT_EQ(entries[0].component, "node1.raft.log");
}

TEST(Logger, ChildOfUnnamedLoggerHasNoLeadingDot) {
    const Logger root(std::make_shared<CaptureSink>(), LogLevel::info, "");
    EXPECT_EQ(root.child("raft").component(), "raft");
}

TEST(Logger, DisabledLoggerEmitsNothing) {
    const Logger log = Logger::disabled();
    EXPECT_FALSE(log.enabled(LogLevel::error));
    log.error("nowhere");  // Must not crash.
}

TEST(Logger, ConcurrentLoggingDeliversEveryRecord) {
    const auto sink = std::make_shared<CaptureSink>();
    const Logger log(sink, LogLevel::info, "node1");
    constexpr int kThreads = 4;
    constexpr int kPerThread = 500;

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&log, t] {
            const Logger worker = log.child(std::format("worker{}", t));
            for (int i = 0; i < kPerThread; ++i) {
                worker.info("message {}", i);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(sink->entries().size(), static_cast<std::size_t>(kThreads * kPerThread));
}

TEST(FormatLogLine, UsesIsoTimestampLevelComponentAndMessage) {
    using namespace std::chrono;
    const auto time = sys_days{2026y / 11 / 28} + 10h + 15min + 30s + 123456us;
    const std::string line = format_log_line({
        .time = time,
        .level = LogLevel::info,
        .component = "node1.raft",
        .message = "became leader term=3",
    });
    EXPECT_EQ(line, "2026-11-28T10:15:30.123456Z INFO  node1.raft: became leader term=3");
}

TEST(FormatLogLine, EscapesLineBreaksInMessage) {
    const std::string line = format_log_line({
        .time = std::chrono::system_clock::time_point{},
        .level = LogLevel::error,
        .component = "c",
        .message = "a\nb\rc",
    });
    EXPECT_EQ(line.find('\n'), std::string::npos);
    EXPECT_EQ(line.find('\r'), std::string::npos);
    EXPECT_TRUE(line.ends_with("c: a\\nb\\rc")) << line;
}

}  // namespace
}  // namespace dsoc
