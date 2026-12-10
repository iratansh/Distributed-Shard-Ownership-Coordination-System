# Node configuration

Each node process reads one configuration file at startup:

```sh
dsoc-node --config /etc/dsoc/node.conf            # normal start
dsoc-node --config /etc/dsoc/node.conf --format   # first start of a brand-new node only
```

`--format` creates the node's Raft storage. Without it, a node refuses to start on empty storage, so a wiped or mis-mounted data directory cannot rejoin the cluster unnoticed ([docs/consensus.md](consensus.md#storage-and---format)).

(`./gradlew :node:installDist` produces the `dsoc-node` launcher under `node/build/install/dsoc-node/bin/`.)

If the file has problems, the node logs every one of them (with line numbers) and exits with status 1. Configuration is static: changes take effect only after a restart. Cluster membership changes at runtime go through Ratis's `setConfiguration` (`dsoc-admin`, see [operations.md](operations.md)), not through this file.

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
| `cluster_id` | yes | Cluster name, 1–64 characters of `[A-Za-z0-9._-]`. The Ratis group ID is derived from it, so nodes with different cluster IDs cannot join each other's group. Clients must present it in the client handshake ([docs/client-api.md](client-api.md)). |
| `peer_listen` | yes | Local address to bind for node-to-node (Ratis) traffic. |
| `client_listen` | yes | Local address to bind for the client protocol ([docs/client-api.md](client-api.md)). Must differ from `peer_listen`. Clients need every node's client address, since followers redirect commands to the leader by node ID. |
| `data_dir` | yes | Directory for persistent state: the Ratis log and metadata under `ratis/<group-uuid>/`, and state-machine snapshots under `ratis/<group-uuid>/sm/`. Must survive restarts. |
| `log_level` | no | `trace`, `debug`, `info` (default), `warn` or `error`. |
| `snapshot_threshold` | no | Applied log entries between automatic state-machine snapshots, 1 to 10^9 (default 10000). Lower values shorten restart replay and let the Raft log be purged sooner, at the cost of more snapshot writes. |
| `log_segment_kib` | no | Maximum size of one Raft log segment file, in KiB, 64 to 1048576 (default 8192 = 8 MiB). The log is purged in whole segments after a snapshot, so smaller segments keep the log closer to the snapshot, at the cost of more files. See [operations.md](operations.md#log-retention). |
| `metrics_listen` | no | `<host>:<port>` for the Prometheus metrics endpoint (`GET /metrics`), served by the JDK's HTTP server on its own thread. Unset (the default): no endpoint, and metrics are not recorded. See [performance.md](performance.md). |
| `member` | at least one | A cluster member, written `<id>@<host>:<port>`. List **every** member, including this node. The list is used when the node's storage is formatted; after that, membership changes are made with `dsoc-admin` and stored by Ratis ([operations.md](operations.md#adding-and-removing-nodes)). The address is what *other* nodes dial, so it can differ from `peer_listen` (for example `0.0.0.0` locally and a DNS name for peers). Repeat the key once per member. IDs and addresses must be unique. |

## Addresses

Addresses are written `host:port`, where the host is a DNS name, an IPv4 literal, or an IPv6 literal in brackets (`[fd00::3]:7001`). Ports must be between 1 and 65535.

Hostnames are kept as written and resolved by the networking layer, so the same config works with Docker network names, GCE internal DNS names, or IP addresses. Nothing in the code depends on hardcoded IPs.

## Examples

- `deployment/configs/local-3node/`: a three-node cluster on a Docker network (hostnames `node1`–`node3`).
- `deployment/configs/localhost-3node/`: a three-node cluster on one machine (loopback, ports 7001–7003, data under `/tmp/dsoc`).

A unit test checks that both sets stay valid.

Election timeouts are not in the config file; they are fixed at 1–2 s for now ([docs/consensus.md](consensus.md#safety-relevant-settings)).

## Ratis overrides (experiments only)

A node applies JVM system properties of the form `-Ddsoc.ratis.<ratis key>=<value>` to Ratis's properties, after its own settings (for example `DSOC_NODE_OPTS=-Ddsoc.ratis.raft.server.log.appender.wait-time.min=10ms`). The safety check runs afterwards, so overrides that weaken the settings in [consensus.md](consensus.md#safety-relevant-settings) stop the node at startup. They exist for performance experiments ([performance.md](performance.md)); settings worth keeping should become configuration keys.

