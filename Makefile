.PHONY: all build build-release test test-lock-check smoke test-all check \
        lint fmt fmt-check doc docs-audit bench bench-check qctl example \
        fuzz coverage clean help

CARGO ?= cargo
EXAMPLE ?= basic
EXAMPLE_ARGS ?=
FUZZ_TIME ?= 10

# Default target
all: lint build test

# Build library, qctl CLI, examples, tests, and benchmarks
build:
	$(CARGO) build --all-targets

# Build optimized release targets
build-release:
	$(CARGO) build --release --all-targets

# Run unit, integration, property, stress, CLI, and doc tests
test:
	$(CARGO) test --all-targets
	$(CARGO) test --doc

# Run release-mode ADR-0003 lock-hierarchy and callback-isolation soak tests
test-lock-check:
	$(CARGO) test --release --features lock-check

# Run deterministic smoke harnesses for all examples and qctl CLI
smoke:
	./scripts/run_examples_smoke.sh
	./scripts/qctl_smoke.sh

# Run all tests, lock-check soak, smoke harnesses, and benchmark self-test
test-all: test test-lock-check smoke bench-check

# Run the full pre-PR verification gate
check: fmt-check lint doc test-all

# Run strict Clippy linter across all targets
lint:
	$(CARGO) clippy --all-targets -- -D warnings

# Format code with rustfmt
fmt:
	$(CARGO) fmt

# Check formatting without modifying files
fmt-check:
	$(CARGO) fmt --check

# Build rustdoc documentation with warnings treated as errors
doc:
	RUSTDOCFLAGS="-D warnings" $(CARGO) doc --no-deps

# Run documentation link, API, qctl, and Prometheus catalog parity audit
docs-audit:
	$(CARGO) test --test docs_audit

# Run Criterion hot-path benchmarks
bench:
	$(CARGO) bench --bench hot_paths

# Compile and self-test Criterion benchmarks
bench-check:
	./scripts/check_benchmarks.sh

# Launch the interactive qctl CLI shell
qctl:
	$(CARGO) run --bin qctl

# Run an example (override with EXAMPLE=<name> EXAMPLE_ARGS="--smoke")
example:
	$(CARGO) run --example $(EXAMPLE) $(if $(EXAMPLE_ARGS),-- $(EXAMPLE_ARGS))

# Run bounded libFuzzer targets (requires rustup nightly + cargo-fuzz)
fuzz:
	@command -v rustup >/dev/null 2>&1 || { \
		echo "rustup is required for fuzzing. Install from https://rustup.rs/" >&2; \
		exit 1; \
	}
	@command -v cargo-fuzz >/dev/null 2>&1 || { \
		echo "cargo-fuzz is not installed. Install with: cargo install cargo-fuzz" >&2; \
		exit 1; \
	}
	rustup run nightly $(CARGO) fuzz run fuzz_payload_sizing --fuzz-dir fuzz -- -max_total_time=$(FUZZ_TIME)
	rustup run nightly $(CARGO) fuzz run fuzz_batch_admission --fuzz-dir fuzz -- -max_total_time=$(FUZZ_TIME)

# Generate code coverage summary and HTML report (requires cargo-llvm-cov)
coverage:
	@command -v cargo-llvm-cov >/dev/null 2>&1 || { \
		echo "cargo-llvm-cov is not installed. Install with: cargo install cargo-llvm-cov" >&2; \
		exit 1; \
	}
	$(CARGO) llvm-cov --all-targets --no-report
	$(CARGO) llvm-cov report
	$(CARGO) llvm-cov report --html
	@echo "HTML coverage report: target/llvm-cov/html/index.html"

# Remove build, coverage, and fuzz artifacts
clean:
	$(CARGO) clean
	rm -rf fuzz/target

# Show help
help:
	@echo "Available targets:"
	@echo "  all              - Run lint, build, and test (default)"
	@echo "  build            - Build lib, qctl, examples, tests, and benches"
	@echo "  build-release    - Build all targets in release mode"
	@echo "  test             - Run unit, integration, and doc tests"
	@echo "  test-lock-check  - Run release tests with ADR-0003 lock-check enabled"
	@echo "  smoke            - Run example and qctl CLI smoke harnesses"
	@echo "  test-all         - Run test, test-lock-check, smoke, and bench-check"
	@echo "  check            - Run full pre-PR gate (fmt-check, lint, doc, test-all)"
	@echo "  lint             - Run cargo clippy with -D warnings"
	@echo "  fmt              - Format Rust source files"
	@echo "  fmt-check        - Verify formatting without modifying files"
	@echo "  doc              - Build rustdoc with warnings as errors"
	@echo "  docs-audit       - Audit Markdown links, API docs, qctl, and Prometheus catalog"
	@echo "  bench            - Run Criterion hot-path benchmarks"
	@echo "  bench-check      - Compile and self-test Criterion benchmarks"
	@echo "  qctl             - Launch the interactive qctl CLI shell"
	@echo "  example          - Run an example (EXAMPLE=$(EXAMPLE) EXAMPLE_ARGS='')"
	@echo "  fuzz             - Run bounded libFuzzer targets (FUZZ_TIME=$(FUZZ_TIME)s)"
	@echo "  coverage         - Generate summary and HTML coverage report"
	@echo "  clean            - Remove build, coverage, and fuzz artifacts"
	@echo "  help             - Show this help message"
