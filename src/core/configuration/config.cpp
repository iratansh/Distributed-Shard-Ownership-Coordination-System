#include "core/configuration/config.h"

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <format>
#include <fstream>
#include <sstream>
#include <unordered_set>
#include <utility>

namespace dsoc {
namespace {

constexpr std::string_view kWhitespace = " \t\r";
constexpr std::size_t kMaxClusterIdLength = 64;

std::string_view trim(std::string_view text) {
    const auto begin = text.find_first_not_of(kWhitespace);
    if (begin == std::string_view::npos) {
        return {};
    }
    const auto end = text.find_last_not_of(kWhitespace);
    return text.substr(begin, end - begin + 1);
}

/// Parses a non-negative decimal integer, consuming the whole input.
template <typename T>
std::optional<T> parse_unsigned(std::string_view text) {
    T value{};
    const char* const last = text.data() + text.size();
    const auto [ptr, ec] = std::from_chars(text.data(), last, value);
    if (ec != std::errc{} || ptr != last) {
        return std::nullopt;
    }
    return value;
}

/// Parses "<id>@<host>:<port>".
std::optional<ClusterMember> parse_member(std::string_view text) {
    const auto at = text.find('@');
    if (at == std::string_view::npos) {
        return std::nullopt;
    }
    const auto id = parse_unsigned<NodeId>(text.substr(0, at));
    auto address = parse_host_port(text.substr(at + 1));
    if (!id || *id == 0 || !address) {
        return std::nullopt;
    }
    return ClusterMember{.id = *id, .peer_address = std::move(*address)};
}

bool is_valid_cluster_id(std::string_view id) {
    if (id.empty() || id.size() > kMaxClusterIdLength) {
        return false;
    }
    return std::ranges::all_of(id, [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
               c == '-' || c == '_' || c == '.';
    });
}

std::string join_lines(const std::vector<std::string>& lines) {
    std::string joined;
    for (const auto& line : lines) {
        if (!joined.empty()) {
            joined += '\n';
        }
        joined += line;
    }
    return joined;
}

}  // namespace

std::optional<HostPort> parse_host_port(std::string_view text) {
    std::string_view host;
    std::string_view port_text;

    if (text.starts_with('[')) {
        const auto close = text.find(']');
        if (close == std::string_view::npos || close + 1 >= text.size() ||
            text[close + 1] != ':') {
            return std::nullopt;
        }
        host = text.substr(1, close - 1);
        port_text = text.substr(close + 2);
        if (host.find(':') == std::string_view::npos) {
            return std::nullopt;  // Brackets are only for IPv6 literals.
        }
    } else {
        const auto colon = text.rfind(':');
        if (colon == std::string_view::npos) {
            return std::nullopt;
        }
        host = text.substr(0, colon);
        port_text = text.substr(colon + 1);
        if (host.find(':') != std::string_view::npos) {
            return std::nullopt;  // Unbracketed IPv6 literal is ambiguous.
        }
    }

    if (host.empty() || host.find_first_of(" \t[]@") != std::string_view::npos) {
        return std::nullopt;
    }
    const auto port = parse_unsigned<std::uint16_t>(port_text);
    if (!port || *port == 0) {
        return std::nullopt;
    }
    return HostPort{.host = std::string(host), .port = *port};
}

std::string to_string(const HostPort& endpoint) {
    if (endpoint.host.find(':') != std::string::npos) {
        return std::format("[{}]:{}", endpoint.host, endpoint.port);
    }
    return std::format("{}:{}", endpoint.host, endpoint.port);
}

ConfigError::ConfigError(std::vector<std::string> errors)
    : std::runtime_error(join_lines(errors)), errors_(std::move(errors)) {}

NodeConfig parse_config(std::string_view text, std::string_view source_name) {
    NodeConfig config;
    std::vector<std::string> errors;

    // Tracks which single-valued keys have appeared (even with invalid values),
    // to detect duplicates and missing required keys.
    struct Seen {
        bool node_id = false;
        bool cluster_id = false;
        bool peer_listen = false;
        bool client_listen = false;
        bool data_dir = false;
        bool log_level = false;
    } seen;

    std::size_t line_number = 0;
    const auto error_at = [&](std::string_view message) {
        errors.push_back(std::format("{}:{}: {}", source_name, line_number, message));
    };
    // Returns false (and records an error) if the key was already set.
    const auto first_occurrence = [&](bool& flag, std::string_view key) {
        if (flag) {
            error_at(std::format("duplicate key '{}'", key));
            return false;
        }
        flag = true;
        return true;
    };
    const auto set_host_port = [&](HostPort& target, std::string_view key,
                                   std::string_view value) {
        if (auto endpoint = parse_host_port(value)) {
            target = std::move(*endpoint);
        } else {
            error_at(std::format("invalid {} '{}' (expected host:port or [ipv6]:port)", key,
                                 value));
        }
    };

    std::size_t pos = 0;
    while (pos <= text.size()) {
        const auto newline = text.find('\n', pos);
        std::string_view raw = text.substr(
            pos, newline == std::string_view::npos ? std::string_view::npos : newline - pos);
        pos = newline == std::string_view::npos ? text.size() + 1 : newline + 1;
        ++line_number;

        if (const auto hash = raw.find('#'); hash != std::string_view::npos) {
            raw = raw.substr(0, hash);
        }
        const std::string_view line = trim(raw);
        if (line.empty()) {
            continue;
        }

        const auto equals = line.find('=');
        if (equals == std::string_view::npos) {
            error_at("expected 'key = value'");
            continue;
        }
        const std::string_view key = trim(line.substr(0, equals));
        const std::string_view value = trim(line.substr(equals + 1));
        if (key.empty()) {
            error_at("missing key before '='");
            continue;
        }
        if (value.empty()) {
            error_at(std::format("missing value for '{}'", key));
            continue;
        }

        if (key == "node_id") {
            if (!first_occurrence(seen.node_id, key)) continue;
            const auto id = parse_unsigned<NodeId>(value);
            if (!id || *id == 0) {
                error_at(std::format("node_id must be a positive integer, got '{}'", value));
            } else {
                config.node_id = *id;
            }
        } else if (key == "cluster_id") {
            if (!first_occurrence(seen.cluster_id, key)) continue;
            if (!is_valid_cluster_id(value)) {
                error_at(std::format(
                    "cluster_id must be 1-{} characters of [A-Za-z0-9._-], got '{}'",
                    kMaxClusterIdLength, value));
            } else {
                config.cluster_id = std::string(value);
            }
        } else if (key == "peer_listen") {
            if (!first_occurrence(seen.peer_listen, key)) continue;
            set_host_port(config.peer_listen, key, value);
        } else if (key == "client_listen") {
            if (!first_occurrence(seen.client_listen, key)) continue;
            set_host_port(config.client_listen, key, value);
        } else if (key == "data_dir") {
            if (!first_occurrence(seen.data_dir, key)) continue;
            config.data_dir = std::filesystem::path(value);
        } else if (key == "log_level") {
            if (!first_occurrence(seen.log_level, key)) continue;
            if (const auto level = parse_log_level(value)) {
                config.log_level = *level;
            } else {
                error_at(std::format(
                    "log_level must be one of trace, debug, info, warn, error; got '{}'", value));
            }
        } else if (key == "member") {
            if (auto member = parse_member(value)) {
                config.members.push_back(std::move(*member));
            } else {
                error_at(std::format(
                    "invalid member '{}' (expected <id>@<host>:<port> with id > 0)", value));
            }
        } else {
            error_at(std::format("unknown key '{}'", key));
        }
    }

    // --- Whole-file validation ---------------------------------------------
    const auto error = [&](std::string_view message) {
        errors.push_back(std::format("{}: {}", source_name, message));
    };

    const std::pair<bool, std::string_view> required[] = {
        {seen.node_id, "node_id"},         {seen.cluster_id, "cluster_id"},
        {seen.peer_listen, "peer_listen"}, {seen.client_listen, "client_listen"},
        {seen.data_dir, "data_dir"},
    };
    for (const auto& [present, key] : required) {
        if (!present) {
            error(std::format("missing required key '{}'", key));
        }
    }
    if (config.members.empty()) {
        error("at least one 'member' entry is required");
    }

    std::unordered_set<NodeId> member_ids;
    std::unordered_set<std::string> member_addresses;
    for (const auto& member : config.members) {
        if (!member_ids.insert(member.id).second) {
            error(std::format("duplicate member id {}", member.id));
        }
        const std::string address = to_string(member.peer_address);
        if (!member_addresses.insert(address).second) {
            error(std::format("duplicate member address {}", address));
        }
    }

    if (config.node_id != 0 && !config.members.empty() && !member_ids.contains(config.node_id)) {
        error(std::format("node_id {} is not listed in any 'member' entry", config.node_id));
    }
    if (seen.peer_listen && seen.client_listen && config.peer_listen.port != 0 &&
        config.peer_listen == config.client_listen) {
        error("peer_listen and client_listen must be different endpoints");
    }

    if (!errors.empty()) {
        throw ConfigError(std::move(errors));
    }
    return config;
}

NodeConfig load_config_file(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw ConfigError({std::format("{}: cannot open file", path.string())});
    }
    std::ostringstream contents;
    contents << in.rdbuf();
    if (in.bad()) {
        throw ConfigError({std::format("{}: read error", path.string())});
    }
    return parse_config(contents.view(), path.string());
}

}  // namespace dsoc
