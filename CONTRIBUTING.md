# Contributing to mpmc-queue (Rust)

Thank you for your interest in contributing to `mpmc-queue`! This guide explains how to set up your environment, follow the project's Rust safety and concurrency standards, verify your changes, and submit pull requests or issues.

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Prerequisites and Setup](#prerequisites-and-setup)
- [Development Workflow](#development-workflow)
- [Rust Coding and Concurrency Standards](#rust-coding-and-concurrency-standards)
- [Testing Requirements](#testing-requirements)
- [Submitting Changes](#submitting-changes)
- [Reporting Bugs](#reporting-bugs)
- [Suggesting Enhancements](#suggesting-enhancements)

---

## Code of Conduct

Contributors are expected to communicate respectfully, keep code reviews constructive and technically focused, and foster a welcoming environment for all participants.

---

## Prerequisites and Setup

### Prerequisites

- **Rust Toolchain (Edition 2024)** installed via [rustup](https://rustup.rs/)
- **`clippy` and `rustfmt`** components (`rustup component add clippy rustfmt`)
- **Optional:** `nightly` toolchain + `cargo-fuzz` for running libFuzzer targets under `fuzz/` (see [docs/DEVELOPER_GUIDE.md](docs/DEVELOPER_GUIDE.md))

### Setting Up Locally

1. Fork and clone the repository:
   ```bash
   git clone <repository-url> mpmc-queue-rust
   cd mpmc-queue-rust
   ```
2. Add upstream (if working from a fork):
   ```bash
   git remote add upstream <repository-url>
   ```
3. Verify your toolchain and baseline test suite:
   ```bash
   cargo test --all-targets
   cargo test --release --features lock-check
   cargo clippy --all-targets -- -D warnings
   cargo fmt --check
   ```

---

## Development Workflow

1. **Check existing issues and [docs/ROADMAP.md](docs/ROADMAP.md):** Confirm whether the bug or enhancement is already tracked. For major architectural changes, open an issue first to discuss trade-offs.
2. **Sync with `main` and create a focused branch:**
   ```bash
   git fetch upstream
   git checkout -b feat/your-feature-name upstream/main
   ```
3. **Implement and test iteratively:** Follow the [Rust Coding and Concurrency Standards](#rust-coding-and-concurrency-standards) and add unit, integration, or property tests covering both happy paths and failure/concurrency edge cases.
4. **Keep commit history clean:** Rebase onto the latest `main` before opening or updating a pull request so diffs stay small and easy to review:
   ```bash
   git fetch upstream
   git rebase upstream/main
   ```
5. **Run the full verification suite** before opening a PR (see [Testing Requirements](#testing-requirements)).

---

## Rust Coding and Concurrency Standards

**Read [AGENTS.md](AGENTS.md) and [docs/DEVELOPER_GUIDE.md](docs/DEVELOPER_GUIDE.md) before modifying core queue internals.**

### Non-Negotiable Safety Mandates

1. **`#![forbid(unsafe_code)]`:** Do not introduce `unsafe` blocks anywhere in `src/`, `tests/`, `examples/`, or `benches/`.
2. **Strict Lock Hierarchy ([ADR 0003](docs/adr/0003-concurrency-and-lock-hierarchy.md)):**
   - All queue locks must acquire strictly top-down:
     `L0` (`cleanup_publication_mutex`) -> `L1` (`spine_lock`) -> `L2` (`registry_lock`) -> `L3` (`ConsumerGroup::state_lock`) -> `L4` (`Consumer::state_lock`) -> `L5` (`ChunkNode::slots_lock`, leaf).
   - `MetricsLeaf` (`Metrics::reset_lock`) is standalone and orthogonal — never mix it with `L0`–`L5`, and never invoke `Queue::get_queue_stats()` while holding `MetricsLeaf`.
   - Removal and eviction paths (`remove_consumer`, `remove_consumer_group`, `close_group`, `clean_inactive_consumers`) must acquire `L0 -> L2` (and `L3`/`L4`) **without** acquiring `L1`.
   - Consumer and group read paths must use snapshot-before-read (`L4`/`L3` dropped before `L1 -> L5`).
3. **Zero Locks Across Blocking Waits or Caller Callbacks:** Drop every lock guard before waiting on `CancelContext`, `ReadySignal`, `CapacityState`, `DoneHandle`, or `Condvar`, and before invoking `PayloadSize::payload_size_bytes()`, `Sizeable::size()`, filter predicates, or `iterate_from` callbacks. Enforce boundaries with `assert_no_locks_held(...)`.
4. **Shallow Ownership ([ADR 0004](docs/adr/0004-queuedata-ownership-contract.md)):** Value-clone `QueueData<T>` envelopes on admission and read; shallow-clone `payload: T` via `T::clone`. Never rely on caller-supplied `QueueData::size()` values during checked admission.
5. **Pre-Lock Sizing & Atomic Rollback ([ADR 0005](docs/adr/0005-memory-estimation-strategy.md)):** Estimate payload dynamic bytes before acquiring `L1`, evaluate `max_items` before `max_memory`, and roll back reserved bytes and staged chunks on any pre-publication error.
6. **Acyclic Ownership:** Keep `Weak` back-links from consumers, groups, `ConsumerManager`, and `Metrics` to `QueueCore`/`QueueInner`. `ConsumerCursor` must never hold strong `Arc<ChunkNode<T>>` references.
7. **False-Sharing Mitigation:** Preserve `CachePadded<T>` (`#[repr(align(64))]`) on contended locks and hot atomics.

### Style and Documentation

- **Formatting:** Always format with `cargo fmt` (`cargo fmt --check` must exit `0`).
- **Linting:** `cargo clippy --all-targets -- -D warnings` must pass with zero warnings.
- **Public API Docs (`#![warn(missing_docs)]`):** Document every exported item, including error variants, blocking vs. fail-fast semantics, and thread-safety notes. `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` must succeed cleanly.
- **Typed Errors:** Return `QueueError` variants (`Result<T>`) rather than panicking on operational failures; use `QueueError` helper predicates (`is_closed()`, `is_capacity_error()`, `is_context_error()`, etc.).

---

## Testing Requirements

### Required Verification Commands

Every pull request must pass all of the following locally:

```bash
# 1. Formatting & static analysis
cargo fmt --check
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps

# 2. Unit, integration, property, stress, and doc tests
cargo test --all-targets
cargo test --doc

# 3. Release-mode ADR-0003 lock-hierarchy & callback-isolation soak
cargo test --release --features lock-check

# 4. Documentation audit & smoke harnesses
cargo test --test docs_audit
./scripts/run_examples_smoke.sh
./scripts/qctl_smoke.sh
./scripts/check_benchmarks.sh
```

If your changes touch payload sizing (`src/payload.rs`), memory tracking (`src/memory.rs`), or batch admission (`src/chunk.rs`, `src/queue.rs`), also run bounded fuzzing when `nightly` + `cargo-fuzz` are installed:

```bash
cargo +nightly fuzz run fuzz_payload_sizing --fuzz-dir fuzz -- -max_total_time=10
cargo +nightly fuzz run fuzz_batch_admission --fuzz-dir fuzz -- -max_total_time=10
```

### Writing Deterministic, Non-Flaky Tests

- Construct a fresh `Queue` per test and close it explicitly (`q.close()`) before returning.
- Prefer non-blocking `try_enqueue` / `try_read` or short `CancelContext::with_timeout(...)` so test bugs fail quickly instead of hanging CI.
- Synchronize threads with `std::sync::Barrier`, `std::thread::scope`, or atomics rather than `thread::sleep` timing assumptions.
- For complex state invariants, add a `proptest` case in `tests/property_invariants.rs` or a concurrency stress test in `tests/concurrency_stress.rs`.

### Test Template

```rust,no_run
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue, QueueConfig};

#[test]
fn my_new_behavior() {
    let q: Queue<u64> = Queue::with_config(
        "test-my-behavior",
        QueueConfig::new()
            .with_ttl(Duration::from_secs(60))
            .with_max_memory(2 * 1024 * 1024),
    );
    let consumer = q.try_add_consumer().expect("register consumer");

    q.try_enqueue(42).expect("enqueue");

    let ctx = CancelContext::with_timeout(Duration::from_secs(1));
    let item = consumer
        .read_with_context(&ctx)
        .expect("read ok")
        .expect("item present");
    assert_eq!(item.payload, 42);

    q.close();
}
```

---

## Submitting Changes

### Commit Messages

Use [Conventional Commits](https://www.conventionalcommits.org/):

```text
<type>(<scope>): <short summary>

<optional body explaining WHY and key concurrency/memory invariants>

<optional footer, e.g. Fixes #123>
```

Common types: `feat`, `fix`, `docs`, `perf`, `refactor`, `test`, `chore`.

Example:
```text
fix(consumer): preserve epoch fence across self-healing cursor recovery

Record reclamation_epoch before reading the healed chunk under L1 so
concurrent expiration waves with epoch <= last_applied_epoch are ignored
when committing cursor state under L4.

Fixes #42
```

### Pull Request Checklist

- [ ] Code compiles with `#![forbid(unsafe_code)]` and zero warnings (`cargo clippy --all-targets -- -D warnings`)
- [ ] Formatting passes (`cargo fmt --check`)
- [ ] Rustdoc builds cleanly (`RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`) and doctests pass (`cargo test --doc`)
- [ ] Full test suite passes (`cargo test --all-targets`)
- [ ] Release lock-check suite passes (`cargo test --release --features lock-check`)
- [ ] Documentation audit passes (`cargo test --test docs_audit`)
- [ ] Smoke & benchmark checks pass (`./scripts/run_examples_smoke.sh`, `./scripts/qctl_smoke.sh`, `./scripts/check_benchmarks.sh`)
- [ ] ADR-0003 lock hierarchy and callback/wait isolation respected
- [ ] Relevant docs updated and `CHANGELOG.md` entry added under `[Unreleased]`

### Review Process & Scope

- **Keep PRs focused:** Separate behavioral changes, performance refactors, and large documentation rewrites into distinct commits or pull requests so reviewers can verify concurrency invariants cleanly.
- **Include benchmark deltas for hot-path PRs:** When changing `src/queue.rs`, `src/chunk.rs`, `src/consumer.rs`, `src/readiness.rs`, or `src/metrics.rs`, attach Criterion `--baseline` output from `benches/hot_paths.rs` (see [docs/BENCHMARKING.md](docs/BENCHMARKING.md)).
- **Document architectural trade-offs:** Changes that alter lock ordering, ownership lifecycles, or memory accounting require an ADR update under `docs/adr/` and matching verification tests in `tests/lock_order_audit.rs` or `tests/property_invariants.rs`.

### Documentation Contributions

Documentation improvements are always welcome — whether fixing an example, clarifying an error variant, or expanding a runbook:

- Keep all cross-links relative and valid; verify with `cargo test --test docs_audit`.
- Ensure Rust code snippets use current public APIs and realistic error handling.
- Update [docs/OPERATIONS.md](docs/OPERATIONS.md) whenever Prometheus metric names, types, or `QueueConfig` defaults change.

### Dependency & Security Policy

- Do not add new runtime dependencies to `Cargo.toml` without prior discussion in an issue. The crate intentionally limits runtime dependencies to `arc-swap` and `uuid`.
- Any change that weakens `#![forbid(unsafe_code)]`, introduces unbounded recursion in payload sizing, or drops reservation rollback safety will not be accepted.

---

## Reporting Bugs

Before filing an issue, verify it reproduces on the latest commit and collect diagnostic output (see [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md#collecting-debug-information-for-bug-reports)).

### Bug Report Template

~~~markdown
**Describe the bug**
A clear, concise description of the unexpected behavior.

**To Reproduce**
Minimal Rust snippet or steps to reproduce:
1. Queue configuration (`QueueConfig` and payload type `T`)
2. Sequence of producer / consumer / expiration calls
3. Observed error or panic

**Expected behavior**
What you expected to happen.

**Actual behavior**
What actually happened.

**Environment**
- `rustc --version`: [e.g., rustc 1.85.0 ...]
- `cargo --version`: [e.g., cargo 1.85.0 ...]
- OS & architecture: [e.g., macOS arm64, Linux x86_64]
- `mpmc-queue` version / commit: [e.g., 0.1.0 or commit SHA]

**`--features lock-check` output** (if concurrency/panic related)
```text
Paste panic backtrace or `cargo test --release --features lock-check` output here
```

**Additional context**
Queue metrics snapshot, Prometheus exposition, or reproduction frequency.
~~~

---

## Suggesting Enhancements

Before opening an enhancement proposal, check [docs/ROADMAP.md](docs/ROADMAP.md) and existing issues.

### Enhancement Proposal Template

~~~markdown
**Problem Statement**
What problem or workflow limitation does this address?

**Proposed Solution**
Describe the desired behavior and any concurrency/memory trade-offs.

**Proposed Rust API** (if applicable)
```rust
// Example signature and error semantics
pub fn proposed_method(&self) -> mpmc_queue::Result<()>
```

**Alternatives Considered**
Other designs or workarounds evaluated.

**Compatibility & Performance Impact**
Does this break existing APIs, add dependencies, or affect hot-path allocations/locks?
~~~

---

## License

By contributing to `mpmc-queue`, you agree that your contributions will be licensed under the [MIT License](LICENSE).
