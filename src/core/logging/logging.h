#pragma once

#include <chrono>
#include <cstdint>
#include <format>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace dsoc {

enum class LogLevel : std::uint8_t { trace, debug, info, warn, error };

[[nodiscard]] std::string_view to_string(LogLevel level) noexcept;

/// Parses a lowercase level name ("trace", "debug", "info", "warn", "error").
[[nodiscard]] std::optional<LogLevel> parse_log_level(std::string_view text) noexcept;

struct LogRecord {
    // Wall-clock time, for humans correlating logs across nodes. Never use log
    // timestamps for protocol decisions.
    std::chrono::system_clock::time_point time;
    LogLevel level = LogLevel::info;
    std::string_view component;
    std::string_view message;
};

/// Formats a record as one line without a trailing newline:
///   2026-11-28T10:15:30.123456Z INFO  node1.raft: became leader term=3
/// Newlines and carriage returns in the message are escaped so that one record
/// is always exactly one line.
[[nodiscard]] std::string format_log_line(const LogRecord& record);

/// Destination for log records. Implementations must be safe to call
/// concurrently from multiple threads.
class LogSink {
public:
    LogSink() = default;
    virtual ~LogSink() = default;
    LogSink(const LogSink&) = delete;
    LogSink& operator=(const LogSink&) = delete;
    LogSink(LogSink&&) = delete;
    LogSink& operator=(LogSink&&) = delete;

    virtual void write(const LogRecord& record) = 0;
};

/// Writes each record to stderr as one line, using a single write(2) call
/// under a mutex so lines from different threads never interleave.
///
/// Limitation: this sink is synchronous. write(2) can block if stderr is a
/// full pipe, which would stall the calling thread (including an event loop).
/// If that shows up on latency-sensitive paths, replace it with an
/// asynchronous sink backed by a bounded queue.
class StderrSink final : public LogSink {
public:
    void write(const LogRecord& record) override;

private:
    std::mutex mutex_;
};

/// A cheap-to-copy handle that tags messages with a component name and filters
/// by level. Loggers are passed explicitly to the components that use them;
/// there is no global logger.
///
/// A Logger is immutable after construction and safe to use from multiple
/// threads as long as its sink is.
class Logger {
public:
    Logger(std::shared_ptr<LogSink> sink, LogLevel min_level, std::string component);

    /// A logger that discards everything.
    [[nodiscard]] static Logger disabled();

    /// Returns a logger for a sub-component: "node1" -> "node1.raft".
    [[nodiscard]] Logger child(std::string_view name) const;

    [[nodiscard]] bool enabled(LogLevel level) const noexcept {
        return sink_ != nullptr && level >= min_level_;
    }

    [[nodiscard]] const std::string& component() const noexcept { return component_; }

    /// Formats and emits a message. Arguments are not formatted when the level
    /// is disabled.
    template <typename... Args>
    void log(LogLevel level, std::format_string<Args...> fmt, Args&&... args) const {
        if (!enabled(level)) {
            return;
        }
        emit(level, std::format(fmt, std::forward<Args>(args)...));
    }

    template <typename... Args>
    void trace(std::format_string<Args...> fmt, Args&&... args) const {
        log(LogLevel::trace, fmt, std::forward<Args>(args)...);
    }
    template <typename... Args>
    void debug(std::format_string<Args...> fmt, Args&&... args) const {
        log(LogLevel::debug, fmt, std::forward<Args>(args)...);
    }
    template <typename... Args>
    void info(std::format_string<Args...> fmt, Args&&... args) const {
        log(LogLevel::info, fmt, std::forward<Args>(args)...);
    }
    template <typename... Args>
    void warn(std::format_string<Args...> fmt, Args&&... args) const {
        log(LogLevel::warn, fmt, std::forward<Args>(args)...);
    }
    template <typename... Args>
    void error(std::format_string<Args...> fmt, Args&&... args) const {
        log(LogLevel::error, fmt, std::forward<Args>(args)...);
    }

private:
    void emit(LogLevel level, std::string_view message) const;

    std::shared_ptr<LogSink> sink_;
    LogLevel min_level_;
    std::string component_;
};

}  // namespace dsoc
