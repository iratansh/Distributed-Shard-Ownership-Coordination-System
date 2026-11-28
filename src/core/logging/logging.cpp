#include "core/logging/logging.h"

#include <unistd.h>

#include <cerrno>
#include <cstddef>

namespace dsoc {

std::string_view to_string(LogLevel level) noexcept {
    switch (level) {
        case LogLevel::trace: return "TRACE";
        case LogLevel::debug: return "DEBUG";
        case LogLevel::info: return "INFO";
        case LogLevel::warn: return "WARN";
        case LogLevel::error: return "ERROR";
    }
    return "UNKNOWN";
}

std::optional<LogLevel> parse_log_level(std::string_view text) noexcept {
    if (text == "trace") return LogLevel::trace;
    if (text == "debug") return LogLevel::debug;
    if (text == "info") return LogLevel::info;
    if (text == "warn") return LogLevel::warn;
    if (text == "error") return LogLevel::error;
    return std::nullopt;
}

std::string format_log_line(const LogRecord& record) {
    const auto time = std::chrono::floor<std::chrono::microseconds>(record.time);
    std::string line = std::format("{:%FT%T}Z {:<5} {}: ", time, to_string(record.level),
                                   record.component);
    line.reserve(line.size() + record.message.size());
    for (const char c : record.message) {
        switch (c) {
            case '\n': line += "\\n"; break;
            case '\r': line += "\\r"; break;
            default: line += c; break;
        }
    }
    return line;
}

void StderrSink::write(const LogRecord& record) {
    std::string line = format_log_line(record);
    line += '\n';

    const std::lock_guard lock(mutex_);
    const char* data = line.data();
    std::size_t remaining = line.size();
    while (remaining > 0) {
        const ssize_t written = ::write(STDERR_FILENO, data, remaining);
        if (written < 0) {
            if (errno == EINTR) {
                continue;
            }
            return;  // Nowhere left to report a failure to write logs.
        }
        data += written;
        remaining -= static_cast<std::size_t>(written);
    }
}

Logger::Logger(std::shared_ptr<LogSink> sink, LogLevel min_level, std::string component)
    : sink_(std::move(sink)), min_level_(min_level), component_(std::move(component)) {}

Logger Logger::disabled() { return Logger(nullptr, LogLevel::error, ""); }

Logger Logger::child(std::string_view name) const {
    std::string component = component_.empty() ? std::string(name)
                                               : std::format("{}.{}", component_, name);
    return Logger(sink_, min_level_, std::move(component));
}

void Logger::emit(LogLevel level, std::string_view message) const {
    sink_->write(LogRecord{
        .time = std::chrono::system_clock::now(),
        .level = level,
        .component = component_,
        .message = message,
    });
}

}  // namespace dsoc
