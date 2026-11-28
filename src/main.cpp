#include "core/configuration/config.h"
#include "core/logging/logging.h"

#include <cstdio>
#include <filesystem>
#include <format>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

namespace {

void print_usage(std::FILE* out) {
    std::fputs(
        "Usage: dsoc-node --config <path>\n"
        "\n"
        "Options:\n"
        "  --config <path>  Node configuration file (see docs/configuration.md)\n"
        "  -h, --help       Show this help\n",
        out);
}

}  // namespace

int main(int argc, char** argv) {
    const std::span<char*> args(argv, static_cast<std::size_t>(argc));

    std::optional<std::filesystem::path> config_path;
    for (std::size_t i = 1; i < args.size(); ++i) {
        const std::string_view arg = args[i];
        if (arg == "-h" || arg == "--help") {
            print_usage(stdout);
            return 0;
        }
        if (arg == "--config" && i + 1 < args.size()) {
            config_path = args[++i];
            continue;
        }
        print_usage(stderr);
        return 2;
    }
    if (!config_path) {
        print_usage(stderr);
        return 2;
    }

    const auto sink = std::make_shared<dsoc::StderrSink>();
    const dsoc::Logger bootstrap_log(sink, dsoc::LogLevel::info, "dsoc-node");

    dsoc::NodeConfig config;
    try {
        config = dsoc::load_config_file(*config_path);
    } catch (const dsoc::ConfigError& e) {
        for (const auto& message : e.errors()) {
            bootstrap_log.error("{}", message);
        }
        return 1;
    }

    const dsoc::Logger log(sink, config.log_level, std::format("node{}", config.node_id));
    log.info("loaded configuration from {}", config_path->string());
    log.info("cluster_id={} peer_listen={} client_listen={} data_dir={}", config.cluster_id,
             dsoc::to_string(config.peer_listen), dsoc::to_string(config.client_listen),
             config.data_dir.string());
    for (const auto& member : config.members) {
        log.info("member id={} peer_address={}{}", member.id,
                 dsoc::to_string(member.peer_address),
                 member.id == config.node_id ? " (self)" : "");
    }

    // The node runtime (networking, membership, consensus) arrives in later
    // milestones. For now the binary validates configuration and exits.
    log.warn("node runtime not implemented yet; exiting");
    return 0;
}
