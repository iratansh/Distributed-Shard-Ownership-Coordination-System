#include "core/configuration/config.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <string>
#include <string_view>
#include <vector>

namespace dsoc {
namespace {

// A minimal valid config. Tests append lines to introduce specific errors.
constexpr std::string_view kMinimalConfig =
    "node_id = 1\n"
    "cluster_id = test\n"
    "peer_listen = 0.0.0.0:7001\n"
    "client_listen = 0.0.0.0:8001\n"
    "data_dir = /tmp/dsoc\n"
    "member = 1@node1:7001\n";

std::string minimal_with(std::string_view extra_line) {
    return std::string(kMinimalConfig) + std::string(extra_line) + "\n";
}

// Asserts that parsing fails and at least one error contains `expected`.
void expect_config_error(std::string_view text, std::string_view expected) {
    try {
        (void)parse_config(text, "test.conf");
    } catch (const ConfigError& e) {
        for (const auto& message : e.errors()) {
            if (message.find(expected) != std::string::npos) {
                return;
            }
        }
        ADD_FAILURE() << "no error contains '" << expected << "'; errors were:\n" << e.what();
        return;
    }
    ADD_FAILURE() << "expected ConfigError containing '" << expected << "'";
}

// --- parse_host_port ---------------------------------------------------------

TEST(ParseHostPort, ParsesHostnameAndPort) {
    const auto endpoint = parse_host_port("node1.internal:7001");
    ASSERT_TRUE(endpoint);
    EXPECT_EQ(endpoint->host, "node1.internal");
    EXPECT_EQ(endpoint->port, 7001);
}

TEST(ParseHostPort, ParsesIpv4Literal) {
    const auto endpoint = parse_host_port("10.0.1.12:65535");
    ASSERT_TRUE(endpoint);
    EXPECT_EQ(endpoint->host, "10.0.1.12");
    EXPECT_EQ(endpoint->port, 65535);
}

TEST(ParseHostPort, ParsesBracketedIpv6Literal) {
    const auto endpoint = parse_host_port("[fd00::3]:7001");
    ASSERT_TRUE(endpoint);
    EXPECT_EQ(endpoint->host, "fd00::3");
    EXPECT_EQ(endpoint->port, 7001);
}

TEST(ParseHostPort, RejectsMalformedInput) {
    const std::vector<std::string_view> inputs = {
        "",           "node1",         "node1:",        ":7001",        "node1:0",
        "node1:65536", "node1:70x",    "node1:-1",      "node1:+5",     "::1:7001",
        "[::1]7001",  "[::1]:",        "[node1]:7001",  "node 1:7001",  "[::1:7001",
    };
    for (const auto input : inputs) {
        EXPECT_FALSE(parse_host_port(input)) << "input: '" << input << "'";
    }
}

TEST(HostPortToString, RoundTrips) {
    for (const std::string_view text : {"node1:7001", "10.0.0.1:1", "[fd00::3]:7001"}) {
        const auto endpoint = parse_host_port(text);
        ASSERT_TRUE(endpoint) << text;
        EXPECT_EQ(to_string(*endpoint), text);
    }
}

// --- parse_config: valid input -------------------------------------------------

TEST(ParseConfig, ParsesCompleteConfig) {
    constexpr std::string_view text = R"(
# Three-node cluster.
node_id       = 2
cluster_id    = test-cluster
peer_listen   = 0.0.0.0:7001
client_listen = 0.0.0.0:8001
data_dir      = /var/lib/dsoc/node2
log_level     = debug

member = 1@node1.internal:7001
member = 2@node2.internal:7001   # this node
member = 3@[fd00::3]:7001
)";
    const NodeConfig config = parse_config(text);

    EXPECT_EQ(config.node_id, 2u);
    EXPECT_EQ(config.cluster_id, "test-cluster");
    EXPECT_EQ(config.peer_listen, (HostPort{"0.0.0.0", 7001}));
    EXPECT_EQ(config.client_listen, (HostPort{"0.0.0.0", 8001}));
    EXPECT_EQ(config.data_dir, std::filesystem::path("/var/lib/dsoc/node2"));
    EXPECT_EQ(config.log_level, LogLevel::debug);

    const std::vector<ClusterMember> expected_members = {
        {1, {"node1.internal", 7001}},
        {2, {"node2.internal", 7001}},
        {3, {"fd00::3", 7001}},
    };
    EXPECT_EQ(config.members, expected_members);
}

TEST(ParseConfig, LogLevelDefaultsToInfo) {
    EXPECT_EQ(parse_config(kMinimalConfig).log_level, LogLevel::info);
}

TEST(ParseConfig, AcceptsCrlfLineEndingsAndNoTrailingNewline) {
    const NodeConfig config = parse_config(
        "node_id = 1\r\ncluster_id = test\r\npeer_listen = a:1\r\nclient_listen = a:2\r\n"
        "data_dir = /d\r\nmember = 1@a:1");
    EXPECT_EQ(config.cluster_id, "test");
    ASSERT_EQ(config.members.size(), 1u);
    EXPECT_EQ(config.members[0].peer_address, (HostPort{"a", 1}));
}

// --- parse_config: errors ------------------------------------------------------

TEST(ParseConfig, ReportsEveryMissingRequiredKey) {
    for (const std::string_view key :
         {"node_id", "cluster_id", "peer_listen", "client_listen", "data_dir"}) {
        expect_config_error("", std::string("missing required key '") + std::string(key) + "'");
    }
    expect_config_error("", "at least one 'member' entry is required");
}

TEST(ParseConfig, ErrorsIncludeSourceNameAndLineNumber) {
    expect_config_error(minimal_with("nodeid = 1"), "test.conf:7: unknown key 'nodeid'");
}

TEST(ParseConfig, CollectsMultipleErrors) {
    try {
        (void)parse_config(minimal_with("bogus = 1\nlog_level = loud"));
        FAIL() << "expected ConfigError";
    } catch (const ConfigError& e) {
        EXPECT_EQ(e.errors().size(), 2u) << e.what();
    }
}

TEST(ParseConfig, RejectsLineWithoutEquals) {
    expect_config_error(minimal_with("node_id 1"), "expected 'key = value'");
}

TEST(ParseConfig, RejectsMissingKeyOrValue) {
    expect_config_error(minimal_with("= 1"), "missing key");
    expect_config_error(minimal_with("log_level ="), "missing value for 'log_level'");
}

TEST(ParseConfig, RejectsDuplicateSingleValuedKey) {
    expect_config_error(minimal_with("cluster_id = other"), "duplicate key 'cluster_id'");
}

TEST(ParseConfig, RejectsInvalidNodeId) {
    for (const std::string_view value : {"0", "-1", "abc", "1.5", "99999999999999999999"}) {
        std::string text(kMinimalConfig);
        text.replace(0, std::string_view("node_id = 1").size(),
                     std::string("node_id = ") + std::string(value));
        expect_config_error(text, "node_id must be a positive integer");
    }
}

TEST(ParseConfig, RejectsInvalidClusterId) {
    std::string text(kMinimalConfig);
    text.replace(text.find("cluster_id = test"), std::string_view("cluster_id = test").size(),
                 "cluster_id = has space");
    expect_config_error(text, "cluster_id must be");
}

TEST(ParseConfig, RejectsInvalidLogLevel) {
    expect_config_error(minimal_with("log_level = INFO"), "log_level must be one of");
}

TEST(ParseConfig, RejectsMalformedMember) {
    for (const std::string_view line :
         {"member = node2:7001", "member = 0@node2:7001", "member = 2@node2", "member = x@a:1"}) {
        expect_config_error(minimal_with(line), "invalid member");
    }
}

TEST(ParseConfig, RejectsDuplicateMemberId) {
    expect_config_error(minimal_with("member = 1@node2:7001"), "duplicate member id 1");
}

TEST(ParseConfig, RejectsDuplicateMemberAddress) {
    expect_config_error(minimal_with("member = 2@node1:7001"),
                        "duplicate member address node1:7001");
}

TEST(ParseConfig, RejectsNodeMissingFromMembers) {
    std::string text(kMinimalConfig);
    text.replace(0, std::string_view("node_id = 1").size(), "node_id = 9");
    expect_config_error(text, "node_id 9 is not listed");
}

TEST(ParseConfig, RejectsIdenticalPeerAndClientListen) {
    std::string text(kMinimalConfig);
    text.replace(text.find("0.0.0.0:8001"), std::string_view("0.0.0.0:8001").size(),
                 "0.0.0.0:7001");
    expect_config_error(text, "peer_listen and client_listen must be different");
}

// --- load_config_file ------------------------------------------------------------

TEST(LoadConfigFile, ReportsMissingFile) {
    try {
        (void)load_config_file("/nonexistent/dsoc.conf");
        FAIL() << "expected ConfigError";
    } catch (const ConfigError& e) {
        ASSERT_EQ(e.errors().size(), 1u);
        EXPECT_EQ(e.errors()[0], "/nonexistent/dsoc.conf: cannot open file");
    }
}

TEST(LoadConfigFile, ShippedLocalClusterConfigsAreValid) {
    const std::filesystem::path dir =
        std::filesystem::path(DSOC_SOURCE_DIR) / "deployment" / "configs" / "local-3node";
    for (const NodeId id : {1u, 2u, 3u}) {
        const auto path = dir / ("node" + std::to_string(id) + ".conf");
        const NodeConfig config = load_config_file(path);
        EXPECT_EQ(config.node_id, id) << path;
        EXPECT_EQ(config.members.size(), 3u) << path;
    }
}

}  // namespace
}  // namespace dsoc
