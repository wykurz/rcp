# rcp development task runner
# See https://github.com/casey/just for more info

# Expose recipe arguments to the shell as "$@" rather than only as `{{...}}` interpolation, which
# is textual and so splits a value containing spaces into several arguments. No recipe here used
# shell positionals before this, so nothing else is affected.
set positional-arguments

# List available commands
default:
    @just --list

# Run the build-tool-backed lint steps without recursively running the full lint suite.
_lint-build:
    @echo "🔍 Checking formatting..."
    ./scripts/cargo-host.sh fmt --check
    @echo "🔍 Checking markdown formatting..."
    ./scripts/check-doc-format.sh
    @echo "🔍 Running clippy..."
    ./scripts/cargo-host.sh clippy --workspace --all-targets --all-features -- -D warnings

# Run non-realizing target checks when Nix is available, while retaining the documented non-Nix
# lint path.
_lint-targets:
    @set -e; if command -v "${NIX:-nix}" >/dev/null 2>&1; then \
        echo "🔍 Testing build target consistency checker..."; \
        ./scripts/test-check-build-targets.sh; \
        echo "🔍 Checking build target consistency..."; \
        ./scripts/check-build-targets.sh; \
        echo "🔍 Evaluating Nix target selection..."; \
        ./scripts/test-nix-targets.sh --evaluate-only; \
    else \
        echo "⚠️  Nix is unavailable; running all non-Nix target checks."; \
        RCP_BUILD_TARGET_TEST_SKIP_NIX_EVAL=1 ./scripts/test-check-build-targets.sh; \
        ./scripts/check-build-targets.sh --skip-nix-eval; \
        echo "⚠️  Skipped Nix evaluation and realization checks; CI runs them with Nix."; \
    fi

# Run all lints (formatting, clippy, policy checks, and helper behavior tests)
lint: workflow-lint-test lint-workflows shell-lint-test lint-shell _lint-build _lint-targets
    just aws-benchmark-test
    @echo "🔍 Testing the benchmark harness..."
    just benchmark-test
    just report-check
    @echo "🔍 Testing the Depot CI helper..."
    ./scripts/test-depot-ci.sh
    @echo "🔍 Testing the filesystem mount helper..."
    python3 scripts/test-with-fs.py
    @echo "🔍 Testing the frame-pointer musl helper..."
    python3 scripts/test-frame-pointer-musl.py
    @echo "🔍 Testing the kernel test helper..."
    python3 scripts/test-kernel-tests.py
    @echo "🔍 Testing the Docker helper..."
    ./scripts/test-docker-helpers.sh
    @echo "🔍 Testing the error logging linter..."
    ./scripts/test-check-error-logging.sh
    @echo "🔍 Checking error logging format..."
    ./scripts/check-error-logging.sh
    @echo "🔍 Checking anyhow::Error::msg usage..."
    @echo "🔍 Testing the anyhow::Error::msg linter..."
    ./scripts/test-check-anyhow-error-msg.sh
    ./scripts/check-anyhow-error-msg.sh
    @echo "🔍 Checking rust version consistency..."
    ./scripts/check-rust-version.sh
    just build-metadata-test
    @echo "🔍 Testing build entrypoint inventory..."
    ./scripts/test-check-build-entrypoints.sh
    @echo "🔍 Checking build entrypoint inventory..."
    ./scripts/check-build-entrypoints.sh
    @echo "🔍 Testing action pin consistency..."
    ./scripts/test-check-action-pins.sh
    @echo "🔍 Checking action pin consistency..."
    ./scripts/check-action-pins.py
    just release-ref-test
    just validation-scope-test
    @echo "🔍 Checking package metadata consistency..."
    ./scripts/check-package-metadata.sh
    @echo "🔍 Checking walk-driver usage..."
    ./scripts/check-walk-driver-usage.sh
    @echo "🔍 Checking source-read fidelity..."
    ./scripts/test-check-source-read-fidelity.sh
    ./scripts/check-source-read-fidelity.sh
    @echo "🔍 Checking TLS handshake timeouts..."
    ./scripts/check-tls-handshake-timeout.sh
    @echo "🔍 Testing the TCP socket configuration linter..."
    ./scripts/test-check-tcp-socket-config.sh
    @echo "🔍 Checking TCP socket configuration..."
    ./scripts/check-tcp-socket-config.sh
    @echo "🔍 Testing the update-deps MSRV report filter..."
    ./scripts/test-update-deps.sh
    @if [ "${CARGO_HOST_TEST_INTEGRATION:-}" != 1 ]; then \
        echo "🔍 Testing host Cargo selection..."; \
        ./scripts/test-cargo-host.sh; \
    fi
    @echo "🔍 Testing Docker target selection..."
    ./scripts/test-docker-target.sh
    @echo "✅ All lints passed!"

# Check GitHub workflow syntax, expressions, and action usage (all workflows by default)
lint-workflows *FILES:
    ./scripts/check-workflows.sh "$@"

# Test the workflow lint compatibility exception against the real actionlint binary
workflow-lint-test:
    python3 scripts/test-check-workflows.py

# Check active repository shell scripts with warning-level ShellCheck (all active scripts by default)
lint-shell *FILES:
    ./scripts/check-shell.sh "$@"

# Test the ShellCheck wrapper against the real shellcheck binary
shell-lint-test:
    ./scripts/test-check-shell.sh

# Format code and markdown docs
fmt:
    ./scripts/cargo-host.sh fmt
    dprint fmt

# Run tests (debug mode, using nextest by default)
test *ARGS:
    ./scripts/cargo-host.sh nextest run "$@"

# Run filesystem-semantics and targeted suites on a disposable mounted POSIX filesystem
test-fs PROFILE *ARGS:
    ./scripts/run-fs-tests.sh "$@"

# Run the full multi-filesystem POSIX matrix (btrfs, btrfs-noacl, btrfs-compress, xfs, ext4, tmpfs, overlayfs, fuse, nfs3, nfs42)
test-fs-all *ARGS:
    ./scripts/run-fs-tests.sh --all "$@"

# Run directory-sensitive and filesystem suites on a temporary Btrfs filesystem (passwordless sudo required)
test-btrfs *ARGS:
    ./scripts/run-fs-tests.sh btrfs "$@"

# Run programmable FUSE syscall fault-injection tests across all tools (unprivileged via fusermount3)
test-fuse-faults *ARGS:
    @set -eu; \
    ./scripts/cargo-host.sh build -p rcp-tools-common --example rcp_test_fuse; \
    target=$(./scripts/cargo-host.sh --print-target); \
    target_dir="${CARGO_TARGET_DIR:-$PWD/target}"; \
    case "$target_dir" in /*) ;; *) target_dir="$PWD/$target_dir" ;; esac; \
    RCP_TEST_FUSE_BIN="$target_dir/$target/debug/examples/rcp_test_fuse" \
        ./scripts/cargo-host.sh nextest run --no-tests=fail -p rcp-tools-rcp --test fuse_fault_injection --run-ignored only "$@"

# exercise release-tag identity and workflow propagation without publishing anything
release-ref-test:
    python3 scripts/test-release-refs.py
    python3 scripts/test-release-rpm-version.py
    python3 scripts/test-stage-release-assets.py
    python3 scripts/test-release-packages.py

# Exercise documentation and version-only CI routing without starting builds
validation-scope-test:
    python3 scripts/test-validation-scope.py

# Run tests in release mode
test-release *ARGS:
    ./scripts/cargo-host.sh nextest run --release "$@"

# Run doctests (debug mode)
doctest:
    ./scripts/cargo-host.sh test --doc

# Run doctests in release mode
doctest-release:
    ./scripts/cargo-host.sh test --doc --release

# Run all tests (both debug and release)
test-all: test doctest test-release doctest-release
    @echo "✅ All tests passed!"

# Model-check RCP's TLA+ protocol specifications exhaustively with TLC
tla-models *ARGS:
    python3 rcp/spec/check.py check-models "$@"

# Test TLA+ trace validator positive and negative regression cases
tla-unit-test:
    python3 -m unittest discover -v -s rcp/spec -p 'test_*.py'

# Run exhaustive model checks and trace-validator unit tests (no Rust build)
tla-check: tla-models tla-unit-test

# Replay the copy workloads' wire events, directory tracker snapshots and source file jobs with TLC
tla-traces:
    @set -eu; \
    trace_dir=$(mktemp -d); \
    trap 'rm -rf "$trace_dir"' EXIT; \
    RCP_TLA_TRACE_DIR="$trace_dir" ./scripts/cargo-host.sh nextest run -p rcp-tools-rcp --test turmoil_three_host; \
    RCP_TLA_TRACE_DIR="$trace_dir" ./scripts/cargo-host.sh nextest run -p rcp-tools-rcp --test turmoil_protocol -E 'test(simulated_tla_) or test(=simulated_short_data_teardown_closes_control_without_done_and_fails_both_endpoints)'; \
    RCP_TLA_TRACE_DIR="$trace_dir" ./scripts/cargo-host.sh nextest run -p rcp-tools-rcp --lib -E 'test(/^directory_tracker::tests::/) or test(/^source::discovery::tests::trace_teardown::remote_teardown_trace/) or test(/^source::discovery::tests::trace_source_jobs::/)'; \
    python3 rcp/spec/check.py validate-traces --require-workloads --min-traces 96 "$trace_dir"

# Run TLA+ model checks, trace-validator unit tests and Rust/Turmoil replay
tla: tla-check tla-traces
    @echo "✅ TLA+ models, validator tests and Rust/Turmoil replay passed!"

# Run the FUSE fault suite and check the master's file and byte counts against filesystem observations
tla-fuse-traces:
    @set -eu; \
    trace_dir=$(mktemp -d); \
    trap 'rm -rf "$trace_dir"' EXIT; \
    RCP_TLA_TRACE_DIR="$trace_dir" just test-fuse-faults; \
    python3 rcp/spec/check.py validate-traces --require-accounting-workloads "$trace_dir"

# Run TLA+ checks in `just ci` when TLC is available, matching `_ci-nix-targets`
_ci-tla:
    @set -e; if command -v tlc >/dev/null 2>&1 || [ -n "${RCP_TLC_BIN:-}" ] || [ -n "${RCP_TLC_JAR:-}" ]; then \
        just tla; \
    else \
        echo "⚠️  TLC is unavailable; skipped TLA+ model and trace checks. CI and nix develop run them."; \
    fi

# Quick compilation check (faster than full build)
check:
    ./scripts/cargo-host.sh check --workspace

# Test Git version metadata and unchanged-build caching with offline Cargo fixtures
build-metadata-test:
    python3 scripts/test-build-metadata.py -v

# Verify the workspace builds on the minimum supported Rust version (MSRV), for
# both shipped targets (gnu + musl). Separate from `just ci`: needs the nix
# devShell's `msrv-check` wrapper. GitHub CI enforces the same via the `msrv` job.
msrv:
    msrv-check

# Run the Nix sandbox test selection on other kernels, each booted in an emulated machine (needs Nix).
kernel-tests *ARGS:
    python3 scripts/kernel-tests.py "$@"

# Evaluate Nix target behavior and realize native package and development-shell smoke checks.
nix-targets:
    ./scripts/test-nix-targets.sh

# Run full Nix target checks in CI when Nix is available, matching lint's non-Nix fallback.
_ci-nix-targets:
    @set -e; if command -v "${NIX:-nix}" >/dev/null 2>&1; then \
        echo "🔍 Testing realized Nix target selection..."; \
        ./scripts/test-nix-targets.sh; \
    else \
        echo "⚠️  Nix is unavailable; skipped Nix realization checks. CI runs them with Nix."; \
    fi

# Upgrade dependencies, staying within the MSRV. Both halves read `rust-version`:
# `cargo upgrade` for the manifests, resolver 3 for the lockfile. Anything held
# back is reported rather than silently skipped. The monthly `cargo-update`
# workflow runs exactly this; pass `-n` to preview without touching the tree.
update-deps *ARGS:
    ./scripts/update-deps.sh "$@"

# Build all packages
build:
    ./scripts/cargo-host.sh build --workspace

# Build release binaries
build-release:
    ./scripts/cargo-host.sh build --workspace --release

# Build release tools, then run selected copy benchmarks (requires --output).
benchmark *ARGS: build-release
    python3 -m benchmarks.run "$@"

# Run benchmarks with already-built tools.
benchmark-run *ARGS:
    python3 -m benchmarks.run "$@"

# Measure selected file sets with already-built tools: independent cells, no verification (requires --output).
benchmark-matrix *ARGS:
    python3 -m benchmarks.matrix "$@"

# Calibrate process-scoped kernel profiles across fresh local copies on a prepared Linux host.
benchmark-profile-copy *ARGS:
    python3 -m benchmarks.profile_copy "$@"

# Test measurement, reporting, and history publishing behavior.
benchmark-test:
    python3 -m unittest discover -s benchmarks -p 'test_*.py'

# Explicit native loopback smoke; requires a separately approved trusted root context.
benchmark-loopback-smoke *ARGS:
    python3 -m benchmarks.literal_loopback_owner "$@"

# Validate AWS window, IAM, and worker failure paths without AWS calls.
aws-benchmark-test:
    python3 -m unittest discover -s infra/aws_benchmark -t . -p 'test_*.py'

# Request the weekly AWS suite for a reviewed PR or commit (owner only). Preview with --dry-run.
aws-compare PR_NUMBER_OR_FULL_SHA *ARGS:
    @python3 -m infra.aws_benchmark.compare "$@"

# Ingest bounded AWS evidence without credentials, extraction or network publication.
aws-benchmark-report *ARGS:
    python3 -m infra.aws_benchmark.results "$@"

# The run key is shown on the run's public page; region and bucket default to the repository variables.
# Download one run's retained AWS evidence into a new directory and verify it (operator credentials).
aws-benchmark-evidence RUN_KEY DIRECTORY:
    python3 -m infra.aws_benchmark.evidence "$1" "$2" \
        --region "${RCP_AWS_PRODUCTION_REGION:-$(gh variable get RCP_AWS_PRODUCTION_REGION)}" \
        --bucket "${RCP_AWS_PRODUCTION_BUCKET:-$(gh variable get RCP_AWS_PRODUCTION_BUCKET)}"

# Render a standalone dashboard from a result file or history directory.
benchmark-report *ARGS:
    python3 -m benchmarks.report "$@"

# Render the project landing page and reports beside optional ci-benchmarks history
report-site *ARGS:
    python3 scripts/report_site.py "$@"

# Check site links, SVG publishing, navigation, and dashboard coexistence
report-site-test:
    python3 -m unittest discover -s scripts -p 'test_report_site.py'

# Validate both publishing behavior and links in the maintained reports
report-check: report-site-test report-tables-check report-site

# Regenerate summary and complete result tables from the selected JSON analysis
report-tables:
    python3 analysis/2026-10-11/tables.py

# Detect stale generated tables and test measurement presentation
report-tables-check:
    python3 -m unittest discover -s analysis/2026-10-11 -p 'test_tables.py'
    python3 analysis/2026-10-11/tables.py --check

# Check preserved analysis and report figures (use nix develop .#reports)
analysis-test:
    python3 -m unittest discover -s analysis/2026-10-11 -p 'test_*.py'

# Build and check documentation, private items included: a module comment is where the
# implementation is explained, and the names it links are checked only where it is built
doc:
    RUSTDOCFLAGS="--cfg tokio_unstable -D warnings" ./scripts/cargo-host.sh doc --no-deps --workspace --document-private-items

# Run the standard CI checks locally before pushing (lint, TLA+, docs, tests + Docker).
# The MSRV check is intentionally separate — run `just msrv` (it needs the nix
# devShell's pinned toolchain); GitHub CI runs it as the dedicated `msrv` job.
ci: lint _ci-nix-targets _ci-tla doc test-all-with-docker
    @echo "✅ All CI checks passed! (run 'just msrv' for the separate MSRV check)"

# Depot CI
# ========

# Run selected CI jobs remotely on Depot.
_depot-ci-run *JOBS:
    ./scripts/depot-ci.sh "$@"

# Run selected debug tests on one x86 Depot runner (all ordinary x86 tests without arguments).
depot-test *ARGS:
    ./scripts/depot-ci.sh --test "$@"

# Run lints and Nix target checks remotely on Depot.
depot-lint: (_depot-ci-run "lint")

# Run release tests remotely on Depot.
depot-test-release: (_depot-ci-run "test-release")

# Run debug doctests remotely on Depot.
depot-doctest: (_depot-ci-run "doctest")

# Run release doctests remotely on Depot.
depot-doctest-release: (_depot-ci-run "doctest-release")

# Build and check documentation remotely on Depot.
depot-doc: (_depot-ci-run "doc")

# Run debug and release tests and doctests remotely on Depot.
depot-test-all: (_depot-ci-run "test" "doctest" "test-release" "doctest-release")

# Run Docker integration tests remotely on Depot.
depot-docker-test: (_depot-ci-run "docker-test")

# Run Docker chaos tests remotely on Depot.
depot-docker-chaos-test: (_depot-ci-run "docker-chaos-test")

# Run Docker chaos tests remotely on Depot.
depot-chaos: (_depot-ci-run "docker-chaos-test")

# Run all tests and Docker integration tests remotely on Depot.
depot-test-all-with-docker: (_depot-ci-run "test" "doctest" "test-release" "doctest-release" "docker-test")

# Run the standard CI jobs remotely on Depot.
depot-ci: (_depot-ci-run "lint" "doc" "test" "doctest" "test-release" "doctest-release" "docker-test")

# Clean build artifacts
clean:
    ./scripts/cargo-host.sh clean

# Docker multi-host integration tests
# =====================================

# Build binaries for Docker tests (musl target required)
docker-build:
    @echo "🔨 Building binaries for Docker tests (musl target)..."
    ./tests/docker/test-helpers.sh build

# Start Docker containers for multi-host tests
docker-up:
    @echo "🐳 Starting Docker test containers..."
    ./tests/docker/test-helpers.sh setup

# Stop Docker containers
docker-down:
    @echo "🐳 Stopping Docker test containers..."
    cd tests/docker && ./test-helpers.sh stop

# Clean test files from containers (keeps containers running)
docker-clean:
    @echo "🧹 Cleaning test files from containers..."
    cd tests/docker && ./test-helpers.sh cleanup

# View logs from all containers
docker-logs:
    @echo "📋 Container logs:"
    cd tests/docker && ./test-helpers.sh logs

# Show current container logs without following (for unattended diagnostics)
docker-logs-once:
    @echo "📋 Container logs:"
    cd tests/docker && ./test-helpers.sh logs-once

# Run Docker tests (requires containers already running)
docker-test-only *ARGS:
    @echo "🧪 Running Docker multi-host tests..."
    ./scripts/cargo-host.sh nextest run -p rcp-tools-rcp --features docker-tests --test 'docker_*' --profile docker --run-ignored only "$@"

# Run Docker tests with full lifecycle (setup -> test -> cleanup)
docker-test:
    ./tests/docker/test-helpers.sh lifecycle just docker-test-only
    @echo "✅ Docker tests completed!"

# Run Docker tests but keep containers running (useful for development)
docker-test-keep:
    ./tests/docker/test-helpers.sh lifecycle-keep just docker-test-only
    @echo "✅ Docker tests completed (containers still running)"
    @echo "💡 Run 'just docker-down' when finished"

# Run all tests including Docker integration tests
test-all-with-docker: test-all docker-test
    @echo "✅ All tests (including Docker) passed!"

# Chaos testing (network simulation, failure injection)
# =====================================================

# Verify container capabilities (mount, tc) are available
docker-verify-caps:
    @echo "🔍 Verifying container capabilities..."
    @bash -c 'for host in rcp-test-host-a rcp-test-host-b; do \
        echo "Checking SYS_ADMIN (mount) on $host..."; \
        docker exec $host mkdir -p /tmp/cap-test && \
        docker exec $host mount -t tmpfs -o size=1k tmpfs /tmp/cap-test && \
        docker exec $host umount /tmp/cap-test && \
        docker exec $host rmdir /tmp/cap-test && \
        echo "  ✅ SYS_ADMIN verified on $host"; \
    done'
    @echo "✅ All container capabilities verified!"

# Run chaos tests only (requires containers already running)
docker-chaos-test-only: docker-verify-caps
    @echo "🌪️  Running chaos tests..."
    ./scripts/cargo-host.sh nextest run -p rcp-tools-rcp --features docker-tests --test 'docker_*' --profile docker --run-ignored only -E 'test(~chaos)'

# Run chaos tests with full lifecycle
docker-chaos-test:
    ./tests/docker/test-helpers.sh lifecycle just docker-chaos-test-only
    @echo "✅ Chaos tests completed!"

# Run chaos tests but keep containers running (useful for development)
docker-chaos-test-keep:
    ./tests/docker/test-helpers.sh lifecycle-keep just docker-chaos-test-only
    @echo "✅ Chaos tests completed (containers still running)"
    @echo "💡 Run 'just docker-down' when finished"

# Shorthand for chaos tests (equivalent to GitHub Actions chaos-tests.yml workflow)
chaos: docker-chaos-test

# Release management
# ==================

# Interactive release helper - detects state and guides through release process
release:
    @./scripts/release.sh
