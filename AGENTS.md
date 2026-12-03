
# AGENTS.md

# Distributed Shard Ownership & Coordination System

## 1. Project Overview

Build a high-performance, distributed coordination system in **Java (25 LTS)** that manages resource ownership, distributed leases, shard assignment, and cluster membership across multiple machines.

The system is designed to operate as a cluster of independent nodes that coordinate ownership of distributed resources while maintaining consistency and fault tolerance in the presence of node failures, network partitions, and membership changes.

The project should prioritize:

- Distributed systems correctness.
- Low-latency request processing.
- High-performance systems programming.
- Fault tolerance and recovery.
- Efficient memory management.
- Concurrent and asynchronous networking.
- Scalability across multiple nodes.

The project should be implemented from first principles wherever practical. The objective is to understand and engineer the underlying distributed systems mechanisms rather than integrate existing infrastructure products.

### Core design philosophy

This is not a conventional backend application.

Treat this project as production-oriented infrastructure software. Every architectural decision should consider correctness, performance, reliability, and operational complexity.

Prioritize correctness before optimization. Never introduce an optimization that compromises distributed safety.

---

## 2. Project Goals

The system should eventually provide the following capabilities:

1. Multi-node cluster membership and coordination.
2. Distributed consensus using the Raft algorithm.
3. Leader election and replicated state machines.
4. Distributed resource ownership.
5. Time-bound distributed leases.
6. Monotonically increasing fencing tokens.
7. Distributed shard assignment.
8. Automatic ownership redistribution.
9. Failure detection and recovery.
10. Low-latency client communication.
11. Persistent state and crash recovery.
12. Performance monitoring and benchmarking.

The initial deployment target is a three-node cluster hosted on AWS EC2.

The architecture should support adding more nodes without requiring fundamental architectural changes.

---

## 3. Technology Stack

Use the following technologies unless a documented architectural decision justifies an alternative.

| Technology       | Purpose                         |
| ---------------- | ------------------------------- |
| Java 25 (LTS)    | Primary implementation language |
| Gradle (Kotlin DSL) | Build system                 |
| Linux            | Primary deployment environment  |
| TCP              | Node-to-node communication      |
| Java NIO         | Nonblocking I/O (Selector; epoll on Linux) |
| Protocol Buffers | Message serialization           |
| Raft             | Distributed consensus           |
| JUnit (Jupiter)  | Unit and integration testing    |
| JMH              | Microbenchmarking               |
| JDK Flight Recorder | Profiling, allocation and GC analysis |
| Prometheus       | Metrics collection              |
| Grafana          | Performance visualization       |
| Docker           | Reproducible deployment         |
| AWS EC2          | Distributed cluster deployment  |

### Important implementation constraints

- Prefer the Java standard library (`java.nio`, `java.util.concurrent`) where practical.
- Avoid unnecessary external dependencies.
- Use `AutoCloseable` and try-with-resources for sockets, files and other resources, with explicit ownership.
- Prefer immutable value types (records, final fields); confine mutable state to a single owner or thread.
- Minimize allocation in latency-sensitive paths: allocation rate becomes GC work, and GC work becomes tail latency.
- Avoid blocking operations in networking event loops.
- Avoid global mutable state, including static singletons and static loggers.
- Make thread ownership and synchronization responsibilities explicit.
- Account for GC pauses and JIT warm-up in timing assumptions, timeouts and benchmarks.

Do not introduce Netty, gRPC, Vert.x, Akka/Pekko, or another networking framework without first evaluating whether it conflicts with the goal of implementing the networking layer yourself.

---

## 4. High-Level Architecture

The system should be composed of several independent logical components.

### 4.1 Cluster Node

Each node is an independently running JVM process.

Responsibilities:

- Initialize networking.
- Maintain cluster membership information.
- Exchange heartbeats.
- Participate in Raft consensus.
- Maintain replicated state.
- Handle client requests.
- Persist necessary state.
- Expose operational metrics.

A node should have a well-defined lifecycle:

`STARTING → JOINING → FOLLOWER → LEADER`

Additional states may include `CANDIDATE`, `RECOVERING`, and `STOPPING`.

Do not assume every node is always reachable.

### 4.2 Consensus Engine

Implement Raft to coordinate replicated cluster state.

The implementation should include:

- Leader election.
- Term management.
- Log replication.
- AppendEntries RPC.
- RequestVote RPC.
- Log consistency checks.
- Commit index management.
- State machine application.
- Persistent state recovery.
- Leader failure handling.

The implementation must follow Raft's safety requirements.

Important correctness considerations:

- A node must not vote for multiple candidates in the same term.
- Committed log entries must never be overwritten.
- A leader must satisfy Raft's log matching and commitment rules.
- Persistent state must be written safely before responding where Raft requires it.
- Followers must reject stale-term requests.
- Leadership changes must not compromise committed state.

Do not implement a simplified majority-voting mechanism and describe it as Raft.

Read the Raft paper before implementing the consensus engine.

### 4.3 Membership and Failure Detection

Responsible for identifying active cluster members and detecting suspected failures.

Implement:

- Heartbeat exchange.
- Node identity.
- Membership metadata.
- Heartbeat timeouts.
- Suspected failure states.
- Node recovery.
- Membership change propagation.

Failure detection is inherently imperfect in asynchronous distributed systems.

A delayed heartbeat does not prove that a node has crashed.

Treat failure detection as suspicion, and ensure that safety-critical membership changes are coordinated through the appropriate consensus mechanism.

### 4.4 Distributed Lease Manager

The lease manager provides time-limited ownership of resources.

Core operations:

```text
AcquireLease(resource_id, owner_id);
RenewLease(lease_id);
ReleaseLease(lease_id);
GetOwner(resource_id);
WatchOwnership(resource_id);
```

Requirements:

- A resource should have at most one valid owner under the system's defined consistency model.
- Leases should have configurable expiration periods.
- Lease renewal must validate the current ownership state.
- Expired leases must eventually become available for reassignment.
- Ownership changes must be coordinated safely.
- Lease state must survive the failures covered by the durability model.

Lease expiration must account for clock uncertainty and process pauses.

Do not rely solely on local wall-clock timestamps to establish globally safe ownership.

### 4.5 Fencing Token Manager

Fencing tokens prevent stale owners from continuing to perform operations after losing ownership.

Requirements:

- Every new ownership grant receives a monotonically increasing fencing token.
- Tokens must be associated with the relevant resource.
- A new owner must receive a token greater than every previously issued token for that resource.
- Stale tokens must be rejected by cooperating downstream resources.
- Token generation must remain safe across leader changes and restarts.

Fencing is essential.

Lease expiration alone does not stop an old process from continuing to operate after a network partition.

The system should make fencing tokens part of the client-facing API.

### 4.6 Distributed Shard Manager

Manage the assignment of logical shards to available nodes.

Requirements:

- Configurable shard count.
- Deterministic shard placement.
- Node membership awareness.
- Ownership assignment.
- Ownership redistribution.
- Minimal unnecessary shard movement.
- Recovery after node failures.

Explore consistent hashing and rendezvous hashing.

Do not assume that changing the cluster membership should immediately trigger unrestricted redistribution.

Implement controlled rebalancing with explicit ownership transitions.

### 4.7 Networking Layer

Implement a custom networking layer using TCP sockets and Java NIO: nonblocking channels driven by a `Selector` (epoll on Linux).

Responsibilities:

- Socket creation and configuration.
- Connection management.
- Persistent connections.
- Nonblocking I/O.
- Message framing.
- Partial reads and writes.
- Connection lifecycle management.
- Timeouts.
- Error handling.
- Inter-node communication.

The networking layer should be independent of the consensus and coordination logic.

Use a well-defined binary protocol with explicit message types and versioning.

Avoid unnecessary serialization and copying in performance-sensitive code paths.

---

## 5. Distributed Systems Design Principles

The following principles are mandatory.

### 5.1 Consistency before availability

The system must never grant conflicting ownership simply to remain available during a network partition.

Define the consistency guarantees of every public operation.

### 5.2 Explicit failure models

Document how the system behaves under:

- Process crashes.
- Machine crashes.
- Network delays.
- Packet loss.
- Temporary disconnections.
- Network partitions.
- Duplicate messages.
- Out-of-order messages.
- Node restarts.
- Disk failures.

Do not assume a reliable network.

### 5.3 Idempotency

Operations that may be retried must have clearly defined idempotency behavior.

Account for duplicate requests, especially during leader changes and client reconnections.

### 5.4 Durable state

Identify which state must survive process restarts.

Distinguish volatile state from persistent state.

Implement safe persistence and recovery before claiming crash tolerance.

### 5.5 No split-brain ownership

The system must prevent two conflicting owners from simultaneously being considered valid under the defined safety model.

Use consensus-backed state transitions and fencing tokens.

### 5.6 Time and clock assumptions

Document all assumptions around:

- Clock synchronization.
- Clock drift.
- Lease expiration.
- Network latency.
- Process suspension.
- Timeout configuration.

Prefer monotonic clocks (`System.nanoTime()`) for local elapsed-time measurements.

Treat JVM garbage-collection pauses as process suspension: a paused leader or lease holder must not be able to violate safety.

Do not treat wall-clock agreement as a substitute for consensus.

---

## 6. Performance Engineering

Low latency is a primary project objective.

Performance must be measured, not assumed.

### 6.1 Areas to optimize

- Memory allocation overhead.
- Cache locality.
- False sharing.
- Lock contention.
- Context switching.
- Network system-call overhead.
- Serialization overhead.
- Unnecessary data copying.
- Queue contention.
- Thread scheduling.
- Disk I/O latency.
- Garbage-collection pauses and allocation rate.
- JIT warm-up (benchmark steady state separately from startup).

### 6.2 Concurrency

Investigate:

- Lock-free data structures.
- Atomic operations.
- Memory ordering.
- Bounded queues.
- Thread pools.
- Producer-consumer architectures.
- Cache-line alignment.
- Work distribution.

Do not introduce lock-free algorithms merely because they sound faster.

Use them only when profiling identifies a meaningful bottleneck and their correctness can be established.

### 6.3 Performance metrics

Track at minimum:

| Metric             | Description                                     |
| ------------------ | ----------------------------------------------- |
| p50 latency        | Median request latency                          |
| p95 latency        | 95th percentile latency                         |
| p99 latency        | 99th percentile latency                         |
| p99.9 latency      | Extreme tail latency                            |
| Throughput         | Operations per second                           |
| CPU utilization    | CPU consumption per node                        |
| Memory usage       | Resident memory per node                        |
| Network throughput | Bytes transferred per second                    |
| Consensus latency  | Time required to commit replicated operations   |
| Recovery time      | Time required to restore service after failures |

Separate local request latency from consensus-backed operation latency.

Do not present single-node microbenchmark results as distributed cluster performance.

### 6.4 Benchmarking philosophy

Every optimization should have measurable evidence.

For significant changes:

1. Establish a baseline.
2. Identify the bottleneck.
3. Implement the optimization.
4. Run equivalent workloads.
5. Compare throughput and latency distributions.
6. Check correctness and resource utilization.
7. Document the results.

Never fabricate benchmark numbers.

---

## 7. AWS Deployment

The initial deployment should target a three-node cluster.

### Infrastructure

- Three small EC2 instances.
- Ubuntu or another supported Linux distribution.
- Private networking between nodes.
- Persistent local storage where required.
- Security groups restricting access.
- One node per instance.
- Configurable node addresses and ports.

### Deployment requirements

- Nodes must be independently deployable.
- Cluster configuration must not depend on hardcoded IP addresses.
- Node restarts must be recoverable.
- Logs must be accessible.
- Metrics must be exposed.
- Deployment instructions must be reproducible.

### Cost constraints

AWS Free Tier or applicable AWS credits should be prioritized.

Avoid expensive managed services.

Do not introduce EKS, MSK, ElastiCache, or other managed infrastructure as a core dependency.

The objective is to deploy the actual distributed system you built.

Use AWS Budget alerts and document estimated infrastructure costs before provisioning.

---

## 8. Testing Strategy

Testing is particularly important because distributed systems bugs may only appear under specific timing and failure conditions.

### 8.1 Unit Tests

Test:

- Log replication.
- Term management.
- Vote handling.
- Commit index advancement.
- Lease expiration.
- Fencing token generation.
- Shard assignment.
- Message serialization.
- Request validation.

### 8.2 Integration Tests

Test multiple real node processes.

Verify:

- Initial cluster formation.
- Leader election.
- Replicated writes.
- Follower recovery.
- Client reconnection.
- Ownership acquisition.
- Lease renewal.
- Ownership reassignment.

### 8.3 Failure Injection

Create a failure-testing framework.

Simulate:

- Killing the leader.
- Killing followers.
- Restarting nodes.
- Delaying network packets.
- Dropping connections.
- Introducing network partitions.
- Sending duplicate requests.
- Restarting nodes with persisted state.

Verify that committed state remains consistent.

### 8.4 Stress Testing

Generate concurrent workloads with multiple clients.

Measure:

- Throughput under increasing concurrency.
- Tail latency under contention.
- Consensus performance.
- Recovery overhead.
- Performance during membership changes.
- Memory consumption over sustained operation.

### 8.5 Runtime checks and concurrency testing

Java is memory-safe, so memory sanitizers are not needed, but there is no equivalent of ThreadSanitizer. Compensate with:

- `javac -Xlint:all -Werror`.
- Assertions enabled (`-ea`) in every test run.
- Runtime thread-confinement checks on loop-owned objects.
- Deterministic simulation testing for consensus (see ADR-0003).
- jcstress for any lock-free or otherwise subtle concurrent code.
- Static analysis (Error Prone or SpotBugs) once introduced.

Run these regularly during development.

---

## 9. Repository Structure

Prefer a modular repository structure.

A starting point:

```text
distributed-coordinator/
│
├── AGENTS.md
├── README.md
├── settings.gradle.kts      # module list
├── build.gradle.kts
├── buildSrc/                # shared Gradle conventions (Java version, lint, tests)
├── gradlew, gradle/         # Gradle wrapper
│
├── docs/
│   ├── architecture.md
│   ├── consensus.md
│   ├── networking.md
│   ├── lease-design.md
│   ├── failure-model.md
│   ├── performance.md
│   └── decisions/
│
├── core/                    # configuration, logging, node identity
├── networking/              # event loop, framing, TCP connections
├── consensus/               # Raft core, log, state machine
├── storage/                 # persistence and recovery
├── coordination/            # leases, ownership, fencing
├── sharding/                # assignment, rebalancing
├── observability/           # metrics
├── node/                    # the dsoc-node application
├── tools/                   # echo demo, load generator, failure injector
├── benchmarks/              # JMH benchmarks
│
├── deployment/
│   ├── docker/
│   ├── aws/
│   └── configs/
│
└── scripts/
```

Each module is a Gradle subproject with `src/main/java`, `src/test/java` (unit tests) and, where needed, `src/integrationTest/java` or `src/testFixtures/java`. Packages live under `dsoc.<module>`.

This structure is a starting point, not a requirement to create every directory immediately.

Keep modules cohesive and avoid unnecessary abstractions.

---

## 10. Agent Development Instructions

When working on this repository, follow these rules.

### 10.1 Understand before modifying

Before implementing a feature:

1. Inspect the existing codebase.
2. Understand the relevant architecture.
3. Identify existing interfaces and dependencies.
4. Review relevant design documentation.
5. Determine how the change affects correctness and performance.

Do not blindly generate code without understanding its integration points.

### 10.2 Implement incrementally

Avoid generating the entire system in one pass.

Work in small, independently testable increments.

Each implementation step should:

- Have a clear objective.
- Introduce a limited number of changes.
- Include appropriate tests.
- Preserve existing functionality.
- Update documentation when necessary.

### 10.3 Do not overengineer

Avoid:

- Premature abstractions.
- Excessive inheritance.
- Unnecessary design patterns.
- Introducing dependencies without justification.
- Building functionality that has no defined use case.
- Premature distributed complexity.

Prefer straightforward, maintainable systems code.

### 10.4 Do not fake functionality

Never:

- Claim Raft is implemented when only leader selection exists.
- Claim fault tolerance without failure testing.
- Claim consistency without defining its guarantees.
- Claim exactly-once semantics without demonstrating the actual guarantees.
- Claim high performance without reproducible benchmarks.
- Hide architectural limitations.

Explicitly distinguish implemented, partially implemented, and planned functionality.

### 10.5 Document important decisions

For substantial architectural changes, create an Architecture Decision Record (ADR).

Each ADR should include:

- Context.
- Problem.
- Considered alternatives.
- Decision.
- Tradeoffs.
- Consequences.

### 10.6 Preserve correctness

Never silently weaken correctness guarantees to improve performance.

When an optimization introduces a new synchronization or consistency concern, document and test it.

---

## 11. Initial Development Milestones

Do not implement everything immediately.

Follow this order.

### Milestone 1: Foundation

- Initialize Gradle project.
- Configure the Java 25 toolchain.
- Establish module structure.
- Configure JUnit.
- Implement configuration loading.
- Implement logging.
- Establish CI builds.

### Milestone 2: Networking

- Implement TCP server.
- Implement nonblocking sockets.
- Implement NIO Selector event loop.
- Define binary protocol.
- Implement persistent connections.
- Implement basic client-server communication.

### Milestone 3: Cluster Membership

- Implement node identities.
- Implement heartbeat exchange.
- Implement membership tracking.
- Introduce failure suspicion.
- Establish three-node communication.

### Milestone 4: Raft

- Implement election timeouts.
- Implement RequestVote.
- Implement AppendEntries.
- Implement log replication.
- Implement commitment.
- Implement persistent state.
- Test leader failures.

### Milestone 5: Coordination

- Implement replicated ownership state.
- Implement distributed leases.
- Implement fencing tokens.
- Implement ownership queries.
- Implement lease renewal and release.

### Milestone 6: Sharding

- Implement shard assignment.
- Implement consistent placement.
- Implement ownership transitions.
- Implement rebalancing.

### Milestone 7: Optimization

- Establish benchmarks.
- Profile CPU and memory.
- Optimize networking.
- Reduce allocations.
- Investigate synchronization bottlenecks.
- Measure tail latency.

### Milestone 8: Deployment

- Deploy three independent nodes on AWS.
- Validate cluster formation.
- Test node failures.
- Test recovery.
- Expose Prometheus metrics.
- Document deployment and operating procedures.

---

## 12. Definition of Done

The project should eventually satisfy the following conditions.

### Functional

- [ ] Three or more independent nodes form a cluster.
- [ ] Raft leader election works.
- [ ] Replicated state survives supported node failures.
- [ ] Distributed leases can be acquired, renewed and released.
- [ ] Fencing tokens prevent stale ownership.
- [ ] Resources can be assigned to shards.
- [ ] Shards can be reassigned after node failures.
- [ ] Clients can reconnect after node failures.

### Reliability

- [ ] Committed state survives supported crashes.
- [ ] Leader failures trigger recovery.
- [ ] Network partitions do not create conflicting committed ownership.
- [ ] Restarted nodes recover persisted state.
- [ ] Failure injection tests pass.

### Performance

- [ ] Reproducible throughput benchmarks exist.
- [ ] p50, p95, p99 and p99.9 latency are measured.
- [ ] CPU and memory utilization are tracked.
- [ ] Consensus and non-consensus latency are measured separately.
- [ ] Performance bottlenecks are documented.

### Deployment

- [ ] Cluster runs on AWS EC2.
- [ ] Nodes communicate over private networking.
- [ ] Deployment is reproducible.
- [ ] Metrics and logs are accessible.
- [ ] Infrastructure costs are documented.

---

## 13. Engineering Philosophy

The goal is not to produce the largest codebase possible.

The goal is to build a technically sophisticated distributed system and understand every important engineering decision behind it.

Prioritize:

1. Distributed systems correctness.
2. Understanding the underlying algorithms.
3. High-performance Java implementation.
4. Reproducible testing.
5. Fault tolerance.
6. Low-latency execution.
7. Clean architecture and documentation.

Use academic papers, protocol specifications, source code from established systems, and technical documentation as references.

Do not follow an end-to-end tutorial that implements the entire project.

The architecture, implementation decisions, tradeoffs, testing methodology, and performance characteristics should be independently understood and justified.

**The final objective:** Build a genuinely functional, low-latency distributed coordination system in Java that can manage resource ownership across a cluster, survive node failures, maintain consistency through consensus, and demonstrate its performance through rigorous benchmarking.
