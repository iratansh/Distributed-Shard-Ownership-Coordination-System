# ADR-0002: Wire format: custom frame header + Protocol Buffers payload

- **Status:** Accepted; scope narrowed by [ADR-0005](0005-consensus-apache-ratis.md)
- **Date:** 2026-11-28

> **Amendment (2026-12-02):** Raft traffic between nodes is carried by Apache Ratis over its own gRPC/protobuf transport (ADR-0005). This frame format now applies to the **client protocol** and to any node-to-node messages we add outside Ratis. Mentions of Raft messages (AppendEntries, log entries) below describe the superseded custom-Raft plan; the WAL checksum note is covered by Ratis's segmented log.

## Context

Nodes talk to each other over persistent TCP connections, and clients talk to nodes the same way. TCP is a byte stream, so messages need explicit framing. AGENTS.md asks for "a well-defined binary protocol with explicit message types and versioning" and names Protocol Buffers for serialization. It also asks to avoid unnecessary copying on hot paths.

## Problem

How are messages framed on the wire, and how are their bodies encoded?

## Considered alternatives

1. **Hand-rolled binary encoding for every message.** Most control over layout and allocation, but every message needs hand-written encode and decode code. Schema evolution is manual and error-prone.
2. **Protobuf only, with varint length-delimited messages.** Simple, but message-type dispatch and version negotiation would live inside the protobuf schema (`oneof` wrappers). The decoder also has to parse a varint before it can even check the frame size.
3. **Zero-copy formats (FlatBuffers, Cap'n Proto).** Very cheap decoding, but they add a dependency outside the agreed stack. They only pay off once serialization shows up as a bottleneck.
4. **A fixed-size custom frame header + a protobuf payload.**

## Decision

Option 4. Every message is one frame:

```
offset  size  field
0       4     magic      0x44534F43 ("DSOC")
4       2     version    protocol version, currently 1
6       2     type       message type (enum, one value per protobuf message)
8       4     length     payload length in bytes (excludes header)
12      4     reserved   must be 0 in version 1 (future: flags / checksum)
16      ...   payload    protobuf-encoded message of `type`
```

- All header integers are **little-endian**. They are encoded and decoded explicitly at fixed offsets (in Java, little-endian `VarHandle` views over a byte array), never by relying on in-memory struct layout.
- The decoder rejects frames with a bad magic, an unsupported version or a non-zero reserved field, and closes the connection.
- A configurable **maximum frame size** (default 16 MiB) is checked before any payload is buffered. Large transfers (such as snapshots) are split into chunks at the protocol level.
- The connection handshake (ROADMAP M3) exchanges supported protocol versions. A node only sends versions its peer has announced.
- Replicated client commands are carried as opaque `bytes` inside Raft log entries. Leaders and followers move them through the log without decoding and re-encoding them.

## Tradeoffs

- There is no per-frame checksum in version 1. We rely on TCP's checksum and on protobuf parsing failing on garbage. TCP's 16-bit checksum is weak, so this is a known gap. The `reserved` field leaves room to add CRC32C later without changing the header size. Data written to disk (the WAL) **is** checksummed (ROADMAP M5).
- Protobuf decoding allocates objects, which in Java means GC work. If profiling shows this matters, a hand-rolled encoding for the hottest messages (AppendEntries) can be evaluated then, with benchmarks.
- A fixed 16-byte header costs 16 bytes per message, which is negligible next to Raft payloads.

## Consequences

- The framing code (header encode/decode, size limits, partial-read handling) is independent of protobuf and can be fuzz-tested on its own (ROADMAP M2).
- Adding a message type means adding a protobuf message and an enum value. Changing the header layout needs a new protocol version.
