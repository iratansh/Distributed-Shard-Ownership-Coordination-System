# Operations

Running a cluster over time: adding and removing nodes, log retention, and what a node's exit status means (ROADMAP M9). Decision record: [ADR-0012](decisions/0012-membership-and-log-retention.md).

## Adding and removing nodes

Membership changes go through Ratis's `setConfiguration`, which uses Raft's joint consensus: during the change, decisions need a majority of both the old and the new member set, so the cluster is never without a safe majority. Changes are compare-and-set: each is checked against the configuration it was computed from, so two operators cannot undo each other's changes.

`dsoc-admin` (in the `tools` distribution: `./gradlew :tools:installDist`, then `tools/build/install/dsoc-echo/bin/dsoc-admin`) reaches the cluster through any node's configuration file:

```sh
dsoc-admin --config node1.conf members
dsoc-admin --config node1.conf add 4@node4:7001
dsoc-admin --config node1.conf remove 4
```

### Adding a node

1. Write the new node's configuration with a new `node_id` and **all** members, including itself.
2. Start it **with `--format`**: it creates empty storage and waits. Ratis's pre-vote keeps it from disturbing the cluster while it is not a member.
3. Run `dsoc-admin add <id>@<host>:<port>`. The leader brings the node up to date first, from the log or, if the log it needs has been purged, by sending a snapshot. Then the configuration switches. The command returns when the change has committed.
4. Add the new member to the other nodes' configuration files and to clients' node lists. Nodes only use their file's member list when their storage is formatted, because Ratis stores the current configuration itself, so this step is for future replacements and for clients.

Under load, a fourth node joined in under a second, and caught up by installing a snapshot (`MembershipProcessIntegrationTest`).

### Removing a node

1. Run `dsoc-admin remove <id>`. The leader may be removed; it steps down once the new configuration commits.
2. **Stop the removed node and disable its supervisor.** Ratis shuts down a member that finds it is no longer in the configuration, and the node then exits with status 78 ("removed from the group"; see below). Restarting it would only repeat that. Delete its data directory before reusing the host.

Remove one node at a time, and keep at least three members: a group of *n* tolerates ⌊(n−1)/2⌋ failures.

### Replacing a failed node

Remove the failed node, then add a new one (with a new node ID, or the same ID with freshly formatted storage). Never restart a node on empty storage without `--format`; `dsoc-node` refuses to (it could vote twice in a term).

## Log retention

Ratis keeps the Raft log until a state-machine snapshot covers it, and then deletes whole closed segment files.

| Setting | Value | Effect |
|---|---|---|
| `snapshot_threshold` | config, default 10,000 | A snapshot every this many applied entries. |
| `log_segment_kib` | config, default 8192 (8 MiB) | Segment file size. Smaller segments let the log be trimmed closer to the snapshot. Ratis's own default, 32 MiB, holds about 200,000 small entries. |
| purge up to snapshot | always on | The log is purged up to the snapshot even while a follower lags or is down; that follower then installs a snapshot. Without this, one dead follower would pin the log forever. |
| preserved entries | `snapshot_threshold` | Entries kept behind the snapshot, so a briefly lagging follower catches up from the log instead of a snapshot. |

So a node's log holds at most about two snapshot thresholds of entries plus one segment, and its state-machine directory the two newest snapshots.

## Exit statuses

| Status | Meaning | Restart? |
|---|---|---|
| 0 | Clean exit (help) | — |
| 1 | Startup failed: bad configuration, storage mismatch (missing without `--format`, present with it), port in use | Fix the cause first |
| 2 | Bad command line | No |
| 78 | This node was removed from the group | **No**: stop it and clear its storage |
| 70 | The Raft member stopped on its own (for example, an error applying an entry) | Yes: Ratis recovers it from storage |
| 130, 143 | Stopped by SIGINT or SIGTERM | As intended |

A systemd unit should use `Restart=on-failure` with `RestartPreventExitStatus=1 2 78`.
