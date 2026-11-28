#pragma once

#include "core/logging/logging.h"

#include <cstdint>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace dsoc {

/// Identifies a node within a cluster. 0 is reserved to mean "no node".
using NodeId = std::uint64_t;

/// A network endpoint. The host may be a hostname, an IPv4 literal, or an IPv6
/// literal (stored without brackets). Names are resolved by the networking
/// layer, not here, so configs never need hardcoded IP addresses.
struct HostPort {
    std::string host;
    std::uint16_t port = 0;

    friend bool operator==(const HostPort&, const HostPort&) = default;
};

/// Parses "host:port" or "[ipv6-literal]:port". Bare IPv6 literals must be
/// bracketed. Returns nullopt if the text is malformed or the port is outside
/// [1, 65535].
[[nodiscard]] std::optional<HostPort> parse_host_port(std::string_view text);

/// Formats as "host:port", or "[host]:port" when the host contains ':'.
[[nodiscard]] std::string to_string(const HostPort& endpoint);

struct ClusterMember {
    NodeId id = 0;
    HostPort peer_address;  // Address other members dial to reach this node.

    friend bool operator==(const ClusterMember&, const ClusterMember&) = default;
};

/// Static configuration for one node process. See docs/configuration.md.
struct NodeConfig {
    NodeId node_id = 0;
    std::string cluster_id;
    HostPort peer_listen;    // Local bind address for node-to-node traffic.
    HostPort client_listen;  // Local bind address for client traffic.
    std::filesystem::path data_dir;
    LogLevel log_level = LogLevel::info;
    std::vector<ClusterMember> members;  // Every member, including this node.
};

/// Thrown when a configuration cannot be loaded. Holds every problem found, so
/// an operator can fix them all at once. Exceptions are used here because
/// configuration is only loaded at startup, off every latency-sensitive path.
class ConfigError : public std::runtime_error {
public:
    explicit ConfigError(std::vector<std::string> errors);

    [[nodiscard]] const std::vector<std::string>& errors() const noexcept { return errors_; }

private:
    std::vector<std::string> errors_;
};

/// Parses and validates configuration text. `source_name` prefixes error
/// messages (normally the file path). Throws ConfigError.
[[nodiscard]] NodeConfig parse_config(std::string_view text,
                                      std::string_view source_name = "<config>");

/// Reads and parses a configuration file. Throws ConfigError.
[[nodiscard]] NodeConfig load_config_file(const std::filesystem::path& path);

}  // namespace dsoc
