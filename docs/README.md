# Documentation Hub

Welcome to the `mpmc-queue` (Rust) documentation. Follow the reading path that matches your role, or jump straight to a specific document in the complete index below.

## Reading Paths by Audience

### 1. Users

You want to embed `mpmc-queue` in a Rust application, run the sample programs, or explore queues interactively with `qctl`.

1. [Project Overview](../README.md) — core guarantees (`#![forbid(unsafe_code)]`), installation, configuration defaults, and quickstart snippets.
2. [Getting Started](GETTING_STARTED.md) — step-by-step tutorial from retained-log fundamentals to production readiness.
3. [Usage Guide](USAGE_GUIDE.md) — cookbook for blocking/non-blocking APIs, `CancelContext`, consumer groups, batching, filtering, checkpoints, custom `PayloadSize`, and migration from channels.
4. [API Reference](API.md) — public types, traits, methods, blocking/cancellation semantics, and `QueueError` taxonomy.
5. [Examples Catalog](../examples/README.md) — 6 runnable Rust examples with `--smoke` mode and automated smoke harness.
6. [`qctl` Interactive CLI](QCTL.md) — interactive stdin/stdout shell for creating, publishing, subscribing, and inspecting queues.
7. [Comparison Guide](COMPARISON.md) — trade-offs vs `std::sync::mpsc`, `crossbeam-channel`, `tokio::sync::broadcast`, `Mutex<VecDeque<T>>`, and external brokers.

### 2. System Administrators & Operators

You configure memory limits, monitor Prometheus metrics, benchmark workloads, and diagnose production incidents.

1. [Operations Guide](OPERATIONS.md) — configuration tuning, memory sizing formulas, Prometheus 0.0.4 metrics catalog, alerting rules, and shutdown runbooks.
2. [Performance Guide](PERFORMANCE.md) — fast paths, cache-line padding (`CachePadded`), allocation budgets, and contention avoidance.
3. [Benchmarking Guide](BENCHMARKING.md) — Criterion benchmark suite (`benches/hot_paths.rs`), regression checks, and reproducible measurement workflows.
4. [Troubleshooting Guide](TROUBLESHOOTING.md) — diagnosing `QueueFull`, `MemoryLimit`, `FilterNotSupported`, `InvalidPosition`, fail-fast blocking enqueue, and `lock-check` diagnostics.
5. [`qctl` Interactive CLI](QCTL.md) — scripted and interactive queue inspection.

### 3. Casual Contributors

You want to fix a bug, add a test or example, or improve documentation without breaking concurrency or memory invariants.

1. [Contributing Guide](../CONTRIBUTING.md) — workflow, coding standards, PR expectations, and required verification commands.
2. [Developer Guide](DEVELOPER_GUIDE.md) — workspace layout, testing strategy (unit, property, stress, fuzz), and `lock-check` feature verification.
3. [Architecture Overview](ARCHITECTURE.md) — module boundaries, acyclic `Arc`/`Weak` ownership graph, and component responsibilities.
4. [Agent & Engineering Guide](../AGENTS.md) — concise summary of non-negotiable lock-order, ownership, and blocking mandates.
5. [Examples Catalog](../examples/README.md) — adding or updating runnable examples.

### 4. Senior Maintainers

You are changing locking, expiration waves, readiness signaling, RCU consumer snapshots, or memory accounting.

1. [Internals Reference](INTERNALS.md) — 6-level lock hierarchy (`L0`–`L5` + `MetricsLeaf`), Dekker clear-then-recheck readiness, two-phase expiration, and lock-free `LatencyRing`.
2. Architecture Deep-Dive Diagrams & Guides:
   - [Memory Layout](architecture/memory_layout.md) — 1,000-slot chunked lists, tombstones, and byte accounting.
   - [Lock Hierarchy](architecture/lock_hierarchy.md) — top-down lock partial order, non-widening removal, and snapshot-before-read.
   - [Expiration Workflow](architecture/expiration_workflow.md) — two-phase reclamation, epoch fencing, and chain severing.
   - [Consumer Tracking](architecture/consumer_tracking.md) — RCU readiness target snapshots, group cursor sharing, and inactivity eviction.
3. Architecture Decision Records (ADRs):
   - [ADR 0001: Architecture Overview](adr/0001-architecture-overview.md)
   - [ADR 0002: Chunked List Data Structure & Tombstone Reclamation](adr/0002-chunked-list-data-structure.md)
   - [ADR 0003: Concurrency Model & 6-Level Lock Hierarchy](adr/0003-concurrency-and-lock-hierarchy.md)
   - [ADR 0004: `QueueData` Shallow Ownership Contract](adr/0004-queuedata-ownership-contract.md)
   - [ADR 0005: Bounded Memory Estimation & Staged Atomic Admission](adr/0005-memory-estimation-strategy.md)
   - [ADR 0006: RCU Consumer Registry Snapshots](adr/0006-consumer-registry-snapshots.md)
4. [Roadmap](ROADMAP.md) & [Changelog](../CHANGELOG.md) — planned work and release history.

---

## Complete Documentation Index

### Repository Root

| Document | Description |
| :--- | :--- |
| [README.md](../README.md) | Project overview, installation, quickstarts, defaults, architecture sketch, and verification commands. |
| [CONTRIBUTING.md](../CONTRIBUTING.md) | Contribution guidelines, style rules, and pull request checklist. |
| [CHANGELOG.md](../CHANGELOG.md) | Version history and notable changes. |
| [LICENSE](../LICENSE) | MIT license terms. |
| [AGENTS.md](../AGENTS.md) | Condensed architectural mandates and verification commands for engineers and coding agents. |

### User Guides & Examples

| Document | Description |
| :--- | :--- |
| [Getting Started](GETTING_STARTED.md) | Progressive tutorial covering retained-log MPMC semantics, error handling, patterns, and pitfalls. |
| [Usage Guide](USAGE_GUIDE.md) | Comprehensive cookbook for blocking/non-blocking I/O, cancellation, groups, batching, filtering, cursors, sizing, and migrations. |
| [API Reference](API.md) | Complete public Rust API contract (`mpmc_queue::*`). |
| [Comparison Guide](COMPARISON.md) | Detailed comparison against Rust channels, mutex-backed queues, and external brokers. |
| [Examples Catalog](../examples/README.md) | Index and run commands for all 6 runnable Rust examples. |
| [`qctl` Interactive CLI](QCTL.md) | Command reference and scripting guide for the interactive queue shell. |

### Operations, Performance & Diagnostics

| Document | Description |
| :--- | :--- |
| [Operations Guide](OPERATIONS.md) | Memory sizing, TTL tuning, Prometheus 0.0.4 catalog, and shutdown runbooks. |
| [Performance Guide](PERFORMANCE.md) | Hot-path design, cache-line padding, allocation behavior, and contention guidance. |
| [Benchmarking Guide](BENCHMARKING.md) | Criterion benchmark execution and performance validation (`./scripts/check_benchmarks.sh`). |
| [Troubleshooting Guide](TROUBLESHOOTING.md) | Common failure modes, fail-fast capacity behavior, and `lock-check` diagnostics. |

### Architecture, Internals & ADRs

| Document | Description |
| :--- | :--- |
| [Architecture Overview](ARCHITECTURE.md) | High-level components, module layout, and ownership graph. |
| [Internals Reference](INTERNALS.md) | Deep implementation guide for locks, tombstones, readiness, expiration, and metrics. |
| [Memory Layout](architecture/memory_layout.md) | Chunked list geometry, slot allocation, and byte reservation. |
| [Lock Hierarchy](architecture/lock_hierarchy.md) | Formal `L0`–`L5` and `MetricsLeaf` ordering rules and lock-free read paths. |
| [Expiration Workflow](architecture/expiration_workflow.md) | Two-phase TTL sweep, epoch fencing, and cursor healing. |
| [Consumer Tracking](architecture/consumer_tracking.md) | Consumer registry, `arc-swap` RCU snapshots, and inactivity eviction. |
| [ADR 0001](adr/0001-architecture-overview.md) | Architecture overview and system boundaries. |
| [ADR 0002](adr/0002-chunked-list-data-structure.md) | 1,000-slot chunked list data structure and tombstone reclamation. |
| [ADR 0003](adr/0003-concurrency-and-lock-hierarchy.md) | Concurrency model, 6-level lock hierarchy, and callback isolation. |
| [ADR 0004](adr/0004-queuedata-ownership-contract.md) | `QueueData<T>` shallow envelope ownership contract. |
| [ADR 0005](adr/0005-memory-estimation-strategy.md) | Bounded memory estimation and staged atomic batch admission. |
| [ADR 0006](adr/0006-consumer-registry-snapshots.md) | Lock-free RCU consumer registry snapshots via `arc-swap`. |

### Contributors & Planning

| Document | Description |
| :--- | :--- |
| [Developer Guide](DEVELOPER_GUIDE.md) | Local development workflow, test suites, property tests, fuzzing, and `lock-check`. |
| [Roadmap](ROADMAP.md) | Future milestones and planned enhancements. |
