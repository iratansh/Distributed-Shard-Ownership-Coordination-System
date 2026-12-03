# Node configuration

Each node process reads one configuration file at startup:

```sh
dsoc-node --config /etc/dsoc/node.conf
```

(`./gradlew :node:installDist` produces the `dsoc-node` launcher under `node/build/install/dsoc-node/bin/`.)

If the file has problems, the node logs every one of them (with line numbers) and exits with status 1. Configuration is static: changes take effect only after a restart. Changing cluster membership at runtime will go through Ratis's `setConfiguration` (ROADMAP M9), not through this file.

## Format

One `key = value` per line. `#` starts a comment that runs to the end of the line. Blank lines are ignored, whitespace around keys and values is trimmed, and both LF and CRLF line endings are accepted. Unknown keys are errors, so typos are caught at startup instead of being silently ignored.

```ini
node_id       = 2
cluster_id    = dsoc-local
peer_listen   = 0.0.0.0:7001
client_listen = 0.0.0.0:8001
data_dir      = /var/lib/dsoc
log_level     = info

member = 1@node1:7001
member = 2@node2:7001
member = 3@node3:7001
```

## Keys

| Key | Required | Description |
|-----|----------|-------------|
| `node_id` | yes | This node's ID, a positive integer up to 2^63 − 1 (0 is reserved). It must match one `member` entry. |
| `cluster_id` | yes | Cluster name, 1–64 characters of `[A-Za-z0-9._-]`. The Ratis group ID is derived from it, so nodes with different cluster IDs cannot join each other's group (ROADMAP M3). Clients are checked against it in the client handshake (M6). |
| `peer_listen` | yes | Local address to bind for node-to-node (Ratis) traffic. |
| `client_listen` | yes | Local address to bind for client traffic. Must differ from `peer_listen`. |
| `data_dir` | yes | Directory for persistent state: the Ratis log and metadata (under `ratis/`) and state-machine snapshots. |
| `log_level` | no | `trace`, `debug`, `info` (default), `warn` or `error`. |
| `member` | at least one | A cluster member, written `<id>@<host>:<port>`. List **every** member, including this node. The address is what *other* nodes dial, so it can differ from `peer_listen` (for example `0.0.0.0` locally and a DNS name for peers). Repeat the key once per member. IDs and addresses must be unique. |

## Addresses

Addresses are written `host:port`, where the host is a DNS name, an IPv4 literal, or an IPv6 literal in brackets (`[fd00::3]:7001`). Ports must be between 1 and 65535.

Hostnames are kept as written and resolved by the networking layer, so the same config works with Docker network names, GCE internal DNS names, or IP addresses. Nothing in the code depends on hardcoded IPs.

## Examples

`deployment/configs/local-3node/` holds configs for a local three-node cluster on a Docker network. A unit test checks that they stay valid.
