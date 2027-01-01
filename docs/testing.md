# Testing

This document covers testing approaches, infrastructure, and best practices for rcp.

## Overview

The rcp test suite includes:

- **Unit tests**: Core functionality in `common/`, `throttle/`, `remote/` crates
- **Integration tests**: Local and remote file operations
- **Docker multi-host tests**: True multi-host scenarios across separate containers

## Running Tests

On supported Linux hosts, Just and `scripts/cargo-host.sh` select the host's musl target, and the
default Nix shell supplies its matching toolchain. Raw `cargo` instead follows
`.cargo/config.toml`'s fixed `x86_64-unknown-linux-musl` distribution default. Set
`CARGO_BUILD_TARGET` explicitly when a different target is intentional; the wrapper preserves that
override.

### Quick Reference

```bash
# Using just (recommended)
just test              # Run all tests (debug mode, uses nextest)
just test-release      # Run tests in release mode
just doctest           # Run documentation tests
just test-all          # Run all tests (debug + release + doctests)
just nix-targets       # Evaluate and realize Nix target smoke checks
just ci                # Full CI checks (lint + Nix when available + doc + test-all + Docker)

# Using cargo through the host wrapper
./scripts/cargo-host.sh nextest run
./scripts/cargo-host.sh nextest run -p <package>
./scripts/cargo-host.sh nextest run --no-capture <test_name>
./scripts/cargo-host.sh test --doc
```

### Build metadata regression tests

`just build-metadata-test` exercises the real `remote/build.rs` in small, dependency-free Cargo
workspaces. It checks compiled Git identity and verifies that unchanged builds reuse both the shared
library and a dependent executable. Fixtures cover ordinary checkouts, linked worktrees, detached
HEAD, loose and packed refs, shallow history, missing Git, and source archives, including an archive
inside an unrelated repository. A linked reftable case also runs when the installed Git supports
that storage format. The fixtures build offline for the compiler's native host, outside the
repository's distribution-target configuration. This suite runs in local/Depot lint and full GitHub
validation of current sources; pinned older releases can predate its helper.

Protocol compatibility and Git build identity live in `remote::version`. Changes to Git identity
invalidate `remote` and `rcp`, leaving `common` and the other local tools' artifacts reusable.

Git diagnostics remain a best-effort snapshot when the build script runs: revision/tag changes and
changes to the build script refresh it. The `-dirty` suffix does not track every worktree edit; it
must not be used as proof that a binary was built from clean sources.

### Test Profiles

The project uses [cargo-nextest](https://nexte.st/) for faster test execution.

The `rcp/tests/cli/` modules share one `cli` integration-test executable, reducing repeated
compilation work, especially with release LTO. Run a module with:

```bash
just test -p rcp-tools-rcp --test cli -E 'test(/^cli_parsing_tests::/)'
```

Keep tests that require process isolation or binary-based selection in their dedicated targets,
including the SSH, Docker, directory-overlap, and process-global `common` fixtures. CLI tests use
the ordinary release profile and source-owned Nix sandbox exclusions.

Fixtures that mutate process-global admission, congestion, hooks, or file-descriptor state are
supported through nextest's per-test process isolation or through libtest with `--test-threads=1`.
Parallel in-process libtest is unsupported for these fixtures. The standard `just test` and
`just ci` paths use nextest; the Nix libtest check phase keeps `--test-threads=1` for the same
contract. Do not add broad serialization for unrelated tests.

Ordinary GitHub and Depot suites use nextest's default output capture, which preserves failure
diagnostics and allows the concurrency configured in `.config/nextest.toml`. With CI's pinned
nextest 0.9.85, `--no-capture` forces one test at a time even when `test-threads` is set. Reserve it
for debugging individual tests or deliberately serial invocations. GitHub's separate privileged test
invocations keep `--no-capture` and their existing serial execution.

```bash
# Default profile (debug tests)
./scripts/cargo-host.sh nextest run

# Release profile
./scripts/cargo-host.sh nextest run --release

# Docker profile (for multi-host tests)
./scripts/cargo-host.sh nextest run --profile docker --run-ignored only
```

### Focused Depot checks

Use focused checks while developing, and reserve full `just depot-ci` for the final inputs before
opening or updating a PR. Intermediate commits do not require another full run when the tested
inputs are unchanged.

`just depot-test` runs one 8-vCPU x86 debug job and forwards the same nextest arguments as
`just test`:

```bash
just depot-test -p rcp-tools-rcp --test cli -E 'test(/^cli_parsing_tests::/)'
just depot-test -p rcp-tools-common --lib
just depot-lint  # lints plus Nix target checks
```

Without arguments, `depot-test` runs all ordinary x86 debug tests, including localhost SSH tests. It
does not replace the architecture, release or Docker coverage in `depot-ci`. The focused command
requires Python and PyYAML locally when passing arguments; `nix develop` includes both. Arguments
are passed literally, including filters containing spaces, quotes or shell metacharacters.

Stage any ordinary untracked files needed by a remote check. Depot uploads the current worktree's
tracked changes, so its result covers the inputs present at launch. Full verification must cover the
final changes submitted for review.

### Full Depot test configurations

Depot runs the complete debug suite once on x86 and once on Arm, using one 8-vCPU runner per
architecture. This avoids compiling the same debug binaries on multiple shards. The native Arm
runner also performs the Nix package ABI smoke check. Regular Docker tests use one 8-vCPU runner per
architecture and compile only Docker integration targets.

Release tests retain two 16-vCPU x86 runners to keep full-suite turnaround short. Each executes one
nextest count partition; together they run the full suite of non-ignored release tests. Ignored
tests stay ignored in ordinary debug and release runs. The serial SSH test group remains serial
within each runner.

`just depot-test-all` runs the complete debug and release configurations plus doctests.
`just depot-test-all-with-docker` and `just depot-ci` also run regular Docker tests;
`just depot-test-release` runs the release shards. To reproduce one release partition locally, pass
nextest arguments through the test recipe:

```bash
just test-release --partition count:1/2
just test-release --partition count:2/2
```

CI builds test binaries in a separate named step with `just test --no-run` or
`just test-release --no-run`, then runs the tests using the same build artifacts. Count partitioning
alternates tests within each binary and gives a more even split of the measured serial SSH workload
than hash partitioning with Depot's pinned nextest 0.9.85. Count partition assignments can change
when tests are added or removed; hash assignments stay stable for a fixed partition count. Neither
method balances duration automatically. Compare the time spent in each shard when changing the suite
or partition count.

Upstream has [deprecated count partitioning](https://nexte.st/docs/ci-features/partitioning/) in
favor of `slice:`, which requires nextest 0.9.127 or newer. Revisit the partition mode and measured
balance when upgrading the pin.

### Nix sandbox test selection

Nix package builds keep test selection source-owned through two complementary mechanisms rather than
name-based skip lists in `flake.nix` or downstream package recipes:

1. **Unavailable sandbox prerequisites (`rcp_nix_sandbox`)**: Builds through this repository's flake
   set `rcp_nix_sandbox`; ordinary Cargo and nextest runs do not. Put an individual skip immediately
   before its existing test attribute, and name the exact unavailable prerequisite:

   ```rust
   #[cfg_attr(
       rcp_nix_sandbox,
       ignore = "Nix sandbox cannot write POSIX ACL xattrs"
   )]
   #[test]
   ```

   Use a whole-target `#![cfg(not(rcp_nix_sandbox))]` gate only when every test in that target
   shares the same unavailable prerequisite.

2. **Packaging build budget (Cargo `required-features`)**: Separate from sandbox capability skips,
   heavy or harness-only upstream suites are gated in `Cargo.toml` so Nix and downstream packaging
   builds can omit compiling and linking them without changing production binaries:
   - Default `extended-tests` feature: gates deterministic task scheduling (`shuttle_task_scope`,
     `shuttle_blocking_job`), network simulations (`turmoil_framing`, `turmoil_protocol`,
     `turmoil_three_host`), multi-filesystem and mount-backed edge harnesses
     (`filesystem_semantics`, `fuse_fault_injection`, `mount_edge_conditions`, `rcp_test_fuse`), and
     whole-target sandbox-excluded suites (`remote_tests`, `rlink/tests/acls`). Ordinary
     `cargo test`, `just test`, `just test-release`, and upstream CI run all of these by default.
     RCP's flake sets `buildNoDefaultFeatures = true` to omit these executables while still running
     core unit, library, and CLI tests. Cargo still compiles the Shuttle development dependencies
     for the workspace test build.
   - Opt-in `docker-tests` feature: gates the seven `docker_*` integration binaries so ordinary
     `cargo test`, `just test`, and downstream builds never compile or link them (enabled by
     `just docker-*`, `just lint`, and `just msrv`).

The flake passes the same matching `target.'cfg(all())'.rustflags` Cargo configuration to its build
and check phases. Cargo joins that entry with exact-target flags supplied by the Rust package hooks,
whereas a matching target entry would suppress `build.rustflags`. Keeping the rustflags identical
also prevents a rustflag-only mismatch from invalidating otherwise reusable release units during the
check. Do not use the `RUSTFLAGS` environment variable for this: it takes precedence over all target
entries and would replace the packaging flags instead of joining them.

Those flags also remap the build toolchain's store prefix to `/rustc`, preserving readable standard
library source locations without retaining the compiler as a runtime dependency. All package outputs
reject that dependency. The native ABI smoke test exercises generic standard library code through
the same flags and dependency guard while retaining its required musl runtime libraries.

Nix checks run serially (`--test-threads=1`) under the release profile with check-command-only
`profile.release.lto=false`, `profile.release.opt-level=1`, and `profile.release.debug=0` overrides.
The package build still uses the unchanged release profile and produces identical production
binaries; the Nix install hook saves its artifacts before checks run, so installed binaries retain
full `-O3`, debuginfo, and cross-crate thin LTO. Ordinary `just test-release` CI continues to
exercise that full LTO configuration along with the `extended-tests` suites.

This is a contract of the repository flake, not a claim that every downstream package recipe has
adopted it. Downstream packagers opt in by carrying the same cfg and build/check configuration.
Verify the sandbox contract with:

```bash
nix build --no-update-lock-file -L .#rcp-all
```

### Tests on other kernels

A test can pass on the kernel of every machine that runs it here and fail on another kernel, on a
user's machine or in a packaging build. `just kernel-tests` runs the Nix sandbox test selection on
other kernels, each booted in an emulated machine:

```bash
just kernel-tests                                      # the kernels that CI runs
just kernel-tests linuxPackages_6_12                   # one kernel, by its nixpkgs attribute
just kernel-tests --report-only linuxPackages_testing  # report what fails and fail nothing
```

Without arguments the kernels are the oldest long-term series that the pinned nixpkgs carries and
its latest stable kernel, which must both pass, and the release candidate of the next kernel, whose
failures are reported and fail nothing. While no release candidate is out, nixpkgs gives its latest
stable kernel under that name, and it is not run a second time. The command needs Nix: the kernels,
the emulator and the tools of the machine come from the nixpkgs that `flake.lock` pins, already
built. A new kernel therefore arrives with the update of the lock file, and a test that it breaks
fails in that pull request.

The test executables are built once and every kernel boots on them. With the processor's
virtualization a kernel then takes under half a minute, and without it, which is what most
development machines offer inside a virtual machine, a few minutes. `--cpus`, `--memory` and
`--limit` fit the machine and the time that one test executable may take to the host; `--help` lists
what they are otherwise. The validation workflow runs the same script in its `kernels` job;
`just ci` does not run it.

A failure names the kernel, the test and what the test printed, and the logs of each machine stay in
`target/kernel-tests/`. When a test fails on some kernels only, name the series between them
(`linuxPackages_6_12`, `linuxPackages_6_18`, ...) to find the one that changed the behaviour.

The Nix sandbox selection is what runs because its tests need nothing from their host but a kernel,
and the machine gives them what a build gives them: the user and the environment of a build, a shell
and the core utilities. It loads no kernel modules, so a test finds what its kernel has built in.
The tests that need a service or a privilege, such as the remote tests over SSH, run on the kernel
of the machine that tests them only. [`scripts/kernel-tests.py`](../scripts/kernel-tests.py) says
how the machine is built.

## Test Categories

### Unit Tests

Core functionality tests in each crate:

- `common/`: Path parsing, error handling, metadata operations
- `throttle/`: Rate limiting, resource management
- `remote/`: Protocol messages, serialization

### Integration Tests

Local file operation tests in each tool's `tests/` directory:

- **rcp**: Copy operations, metadata preservation, error handling
- **rrm**: File removal, permission handling
- **rlink**: Hard-linking operations
- **rcmp**: File comparison

**Multi-filesystem POSIX coverage** runs capability-matched suites
(`rcp/tests/filesystem_semantics.rs`, directory/cursor regressions, tool CLI tests, and multi-batch
remote copy tests) across disposable mounted POSIX filesystems: `btrfs` (including a second
subvolume), `btrfs-noacl` (mounted `-o noacl` to exercise local block-filesystem ACL fail-closed
behavior), `btrfs-compress` (mounted `-o compress-force=zstd:3` to exercise compressed Btrfs
extents, reflinks, and dense vs. sparse hole handling), `xfs` (with reflinks), `ext4`, `tmpfs`,
`overlayfs` (with a pre-populated lower layer), `fuse` (a zero-dependency `/dev/fuse` passthrough
server in `common/examples/rcp_test_fuse.rs` enforcing `FOPEN_NONSEEKABLE`, `DT_UNKNOWN`,
`EOPNOTSUPP` on `SEEK_DATA`, and no xattrs), `nfs3`, and `nfs42`. GitHub's musl debug job runs all
ten profiles after its ordinary tests, reusing compiled artifacts. To run one or all profiles
locally:

```bash
just test-fs btrfs      # same as `just test-btrfs`
just test-fs fuse       # runs unprivileged via fusermount3
just test-fs-all        # all ten profiles
```

Run as an ordinary non-root user so permission tests remain meaningful. The `fuse` profile uses
`fusermount3` unprivileged (or `RCP_TEST_FUSE_SUDO=1` with sudo); the kernel profiles require
passwordless sudo and their matching userspace tools (`btrfs-progs`, `xfsprogs`, `e2fsprogs`,
`nfs-kernel-server`, `util-linux`). `scripts/with-fs.sh` mounts below a short private `/tmp` path,
verifies the filesystem type and mount options, and exports `TMPDIR` and `RCP_TEST_FS_PROFILE` (plus
profile-specific paths such as `RCP_TEST_FS_SUBVOL_B`, `RCP_TEST_FS_LOWER_FIXTURE`, and
`RCP_TEST_FS_EXPORT_DIR`). It unmounts (and removes temporary NFS exports / overlayfs workdirs)
before deleting its fixture on success or failure; if unmount fails, it reports the retained path
and fails rather than deleting mounted contents. Setup failures never fall back to the host
filesystem.

Depot keeps its ordinary filesystem coverage: its current runner kernel mounts Btrfs with `noacl`
and rejects enabling ACLs, so it cannot run the full privileged filesystem matrix. Each profile
verifies its declared capabilities and fails closed rather than silently skipping unsupported tests.

**Directory listing tests** should also run with `TMPDIR` on Btrfs when changing held-directory
enumeration. Btrfs records a directory-entry cutoff when a descriptor is opened, and duplicating the
descriptor retains it. Full and capped listings must refresh that view before reading, including the
first listing after creating children through a held directory. Remote cursors refresh once, in the
first batch's blocking read job, and keep their position across later batches. The exhausted-offset
tests also catch a missing initial seek on filesystems such as ext4; the cursor test advances the
shared offset while the read waits for a blocking thread. Btrfs additionally exercises the cutoff
after creation and rename replacement between cursor opening and its first read. The recipe also
selects cursor lifecycle tests, including descriptor closure on EOF and ownership during cancelled
reads. These listing and cursor regressions need no Nix sandbox exemption:

```bash
TMPDIR=/path/on/btrfs just test -p rcp-tools-common --lib \
  -E 'test(read_entries_) | test(capped_entries_) |
      test(cursor_) | test(independent_cursors_) |
      test(make_dir_creates_and_returns_usable_dir) |
      test(hard_link_entry_swap_never_leaks_sentinel)'
TMPDIR=/path/on/btrfs just test -p rcp-tools-rcp --lib \
  -E 'test(discovery_sees_file_replaced_after_cursor_open)'
```

The hard-link race regression covers the walker above the directory-listing API. When running the
entire `rcp-tools-common` library test suite, keep the `TMPDIR` path shorter than roughly 75
characters so temporary Unix socket paths fit the kernel's path-length limit.

The seek does not provide a snapshot: a rename replacement after it can still move a name beyond
Btrfs's cutoff. On FUSE, a client seek need not refresh a server's separately held Btrfs
description, so it can retain an earlier cutoff even before the first read. This applies to both
full listings and streaming cursors. Verifying that backend window requires a FUSE server over
Btrfs; the tests above cover native Btrfs. Source-presence checks before `--delete` pruning remain
necessary.

Repeated listings of nonseekable FUSE directories need a fresh description when the seek returns
`ESPIPE`; an independent cursor already has an unread description and continues without seeking. The
shared reopen helper first opens `.` relative to the held fd. On `EACCES`, it retries through
`/proc/self/fd/<n>`, so a readable directory without search permission (including mode `0444`) can
still be listed. `just test-fs fuse` exercises this against the real kernel FUSE VFS using
`common/examples/rcp_test_fuse.rs` (`FOPEN_NONSEEKABLE`, `DT_UNKNOWN`, `EOPNOTSUPP` on `SEEK_DATA`,
and no xattrs), covering repeated full and capped listings, `0444` reopen, multi-batch cursors, and
`rcp --force-remote` (ordinary, `-L`, `--overwrite`, and `--dry-run`) over 300+ entries.

**Directory-record memory safety** has focused `raw_directory_entry_` tests in
`common/src/safedir.rs`. They call `directory_entry_from_raw` on records constructed in memory,
covering short records and names longer than the nominal `libc::dirent::d_name` array while
preserving non-UTF-8 bytes in owned names. Keep all production record field access in this helper:
these tests do not exercise `next_raw_entry` or `readdir`. Run them under Miri when changing field
access; native tests alone do not detect an oversized reference to a variable-sized libc record.

Run the command below outside `nix develop`, with Cargo supplied by rustup and a nightly toolchain
with its Miri component installed. The Nix shell supplies stable Cargo directly, which does not
recognize rustup's `+nightly` syntax. Use the GNU target explicitly to override the repository's
musl default:

```bash
cargo +nightly miri test --target x86_64-unknown-linux-gnu \
  -p rcp-tools-common --lib raw_directory_entry -- --test-threads=1
```

This focused Miri check is opt-in; CI runs the tests natively.

**Directory overlap tests** cover local copy/link destinations inside source and update roots,
including deletion, dry runs, held parents after rename, and descriptor ownership on cancellation.
Shared admission tests also cover missing or unreadable preview counterparts, failed reservations,
operation provenance, and metadata/ACL capture before traversal. Probe tests pin directory costs and
ancestry-cache reuse independently of per-entry accounting. Run them on Btrfs as well when changing
enumeration or destination setup:

```bash
TMPDIR=/path/on/btrfs just test -p rcp-tools-common \
  -E 'test(rejects_destination_inside) | test(rejects_overlapping_destination) |
      test(safedir::overlap) | test(copy::destination) |
      test(directory_acl_snapshot_precedes_child_traversal) | binary(directory_overlap)'
```

The committed bind-mount regressions use Linux user/mount namespaces and `unshare`. They are opt-in
locally and explicitly enabled in debug CI. Each starts its own private mount namespace before
creating mounts and fails if isolation is unavailable. They cover source/output aliases, parallel
cross-branch and multi-source feedback, and both update-only and type-mismatch delegated copies. The
bind cases distinguish a direct-child bind detected before creation from a general `X` onto `X`
self-bind discovered later during traversal, and retain a valid same-device nonrecursive bind:

```bash
just test -p rcp-tools-common -p rcp-tools-rcp --test directory_overlap --run-ignored only
just test -p rcp-tools-rcp --test mount_edge_conditions --run-ignored only
```

The `mount_edge_conditions` target (`rcp/tests/mount_edge_conditions.rs`, gated behind
`extended-tests`) reuses the same private mount-namespace helper to exercise real `ENOSPC` (block
and inode exhaustion on sized `tmpfs`), `EROFS` (read-only remounted `tmpfs` across mutating,
read-only, and `--dry-run` operations, plus local and remote `rcp`), cross-mount `EXDEV` (`rlink`
fresh/overwrite/update and `rcp` fallback), and unprivileged `EACCES`/`EPERM` (including `sudo_`-
prefixed sticky-bit and foreign-owner fixtures).

The mount-namespace and `sudo_` fixtures remain ignored in ordinary local test runs and the Nix
sandbox (the plain `EACCES` test runs in ordinary `just test` and is omitted in Nix via
`extended-tests`). The musl debug CI step for sudo-required tests also selects the ignored
`directory_overlap` and `mount_edge_conditions` fixtures with
`test(~sudo) or binary(=directory_overlap) or binary(=mount_edge_conditions)`. CI sets
`RCP_TEST_MOUNT_SUDO=1` to use its passwordless sudo for private mount namespaces; local runs
default to unprivileged user/mount namespaces.

**Programmable FUSE syscall fault injection** (`rcp/tests/fuse_fault_injection.rs`, gated behind
`extended-tests`) exercises deterministic per-syscall errors (`ENOSPC`/`EIO` on `close(2)` via
`FUSE_FLUSH`, mid-file `read`/`write` `EIO`/`ENOSPC`/`ESTALE`, `ShortIo` short reads and short
writes, and `readdir`/`readlink`/`lookup`/`mkdir`/`setattr`/`unlink`/`rmdir`/`link` failures) across
local and remote `rcp`, `rrm`, `rlink`, `rcmp`, `rchm`, and `filegen`. Each test mounts a disposable
unprivileged `rcp_test_fuse` instance via `common/tests/support/fuse_faults.rs` with `--direct-io`
(preventing page-cache coalescing from hiding offsets or short I/O), `--faults-file`, and
`--fault-log`, and asserts positively that the intended fault rule fired. These tests run on hosts
with FUSE. The GitHub musl debug job uses the second command below to replay the master's copy
summaries against filesystem observations for metadata errors, close errors, and simultaneous
failures.

The remote `--delete` workload fails the second of two stale-file unlinks in a reused child
directory. It checks that the master's error counts the first removal and that the parent's stale
file survives. A second copy against the same tree must remove the remaining stale files and report
only those removals. Both runs check the excluded file's contents. TLC replays the observed unlinks,
the surviving names on disk, and the master's file and byte counts together.

```bash
just test-fuse-faults
just tla-fuse-traces
```

**POSIX ACL tests** (`rcp/tests/cli/acls.rs`, `rlink/tests/acls.rs`, and unit tests in
`common/src/safedir.rs`) need a temp filesystem that can hold `system.posix_acl_*` extended
attributes. Per the repo's convention they **fail rather than skip** when it cannot, so a lost
feature cannot pass unnoticed — a failure there means `TMPDIR` is on a filesystem without ACL
support, not that the code is broken. Fixtures write the xattrs directly rather than shelling out to
`setfacl`, so they do not depend on that tool; `pkgs.acl` is in the dev shell so `getfacl` is on
hand for reading an ACL by eye while debugging, but nothing in the suite uses it. See
[POSIX ACLs](acls.md).

**Syscall-tracing tests** in `rcp/tests/cli/acls.rs`, `rcp/tests/cli/reflink.rs`,
`rcp/tests/cli/overlap_cost.rs`, and `rlink/tests/reflink.rs` require `strace(1)`, which is included
in the dev shell. The ACL tests check opt-in probe costs, and the reflink tests verify that the
selected policy controls `copy_file_range` use, including copies during `rlink --update`. They also
trace `preadv2` and `pwritev2` to check page cache hints and fallback on unsupported filesystems.
The remote tests trace both daemons to check the same policy. The overlap tests independently bound
ancestry opens, metadata reads, and mount-ID samples along known fixture directories for single and
concurrent copy/preview operands. They also verify output bytes or preview actions, and detect
repeated walks during child traversal. Native test runs fail when `strace` is unavailable. These
tests carry source-owned `rcp_nix_sandbox` exemptions because the Nix sandbox cannot provide
tracing; native CI runs the syscall assertions.

### Remote Integration Tests

Tests using localhost SSH (`rcp/tests/remote_tests.rs` and the real-session tests in
`remote/src/lib.rs`):

- Single file and directory copy
- Symlink handling
- Metadata preservation
- Error scenarios (unreadable files, permission errors)
- rcpd lifecycle management

**Requirements**: localhost SSH must be available and usable (running sshd, accessible via
`ssh localhost`).

Linux mutation tests also require `cc` and permission to trace child processes with
`PTRACE_GET_SYSCALL_INFO`. Their source-only tracer pauses a selected file or directory open and
replaces the name synchronously, so the tests work with static musl binaries and concurrent walks.
The tests require a mutation marker and fail if tracing is unavailable.

Keep rcp's localhost-SSH integration tests in the `remote_tests` target and remote-crate
real-session tests in `tests::localhost_ssh_tests`. Nextest selects those two structural locations
for its serial group; test names do not control membership. Launcher fakes and socket-only protocol
tests stay outside those locations and run in parallel.

`rcp/tests/cli/remote_non_ssh_tests.rs` instead covers localhost-as-local behavior and validation
failures that must occur before SSH setup, so it runs without that prerequisite.

### Sudo-Required Tests

Some tests require passwordless sudo (e.g., creating root-owned files):

- **Naming convention**: Test name must contain `sudo`
- **Marked with**: `#[ignore = "requires passwordless sudo"]`
- **CI runs separately**: `./scripts/cargo-host.sh nextest run --run-ignored only -E 'test(~sudo)'`

To run locally:

```bash
./scripts/cargo-host.sh nextest run --run-ignored only -E 'test(~sudo)'
```

Most of these use sudo only to plant root-owned inputs and still run `rcpd` as the normal user.
`test_remote_sudo_strict_reuse_restores_foreign_owned_dir` is the exception: it runs the whole
`rcp`+`rcpd` chain as root, so root itself must reach localhost over SSH passwordlessly. It skips
when that is unavailable, which keeps it runnable on a workstation — but CI provisions root SSH and
sets `RCP_REQUIRE_ROOT_SSH=1`, which turns the skip into a hard failure so the assertion cannot
silently stop running:

```bash
# run it with the preconditions enforced rather than skipped
RCP_REQUIRE_ROOT_SSH=1 ./scripts/cargo-host.sh nextest run --run-ignored only -E 'test(~sudo)'
```

## Docker Multi-Host Testing

Docker-based tests provide true multi-host scenarios that localhost tests cannot cover.

### Motivation

The Docker tests were created to:

- Test multi-host operations (e.g., `host-a:/src → host-b:/dst`)
- Catch connection ordering bugs (role assignment when connections arrive out of order)
- Provide deterministic testing of timing-sensitive scenarios

### Architecture

Three Alpine Linux containers simulate separate hosts:

```
┌─────────────────┐
│     master      │  Runs rcp commands (coordinator)
└────────┬────────┘
         │
    ┌────┴────┐
    │         │
┌───v───┐ ┌───v───┐
│host-a │ │host-b │  SSH servers with rcpd
└───────┘ └───────┘
```

**Container configuration**:

- Based on Alpine Linux 3.19
- OpenSSH server configured with pre-installed SSH keys
- rcp/rcpd binaries mounted from the Linux musl target matching the container architecture
- All containers run as `testuser`
- Containers can SSH to each other by hostname

`scripts/docker-target.sh` resolves `DOCKER_DEFAULT_PLATFORM` first and otherwise queries the Docker
daemon's architecture. The Docker build, binary check, and Compose mounts all use the corresponding
Linux musl target. The helper overwrites `RCP_DOCKER_TARGET` with that resolved value when invoking
Compose; it is internal plumbing, not a user override.

Setup and no-cache rebuild each resolve that target once and do not return until `testuser` can
reach both remote hosts from the master container within one readiness deadline. Rebuild also
rebuilds the selected musl payload before starting the project. Failure diagnostics use the held
target and finite logs without another daemon architecture query. Helper-owned local lifecycles and
workflow-owned CI paths each have exactly one teardown owner.

### Running Docker Tests

**Using just commands (recommended)**:

```bash
# Full lifecycle (build → start → test → stop)
just docker-test

# Development workflow
just docker-up           # Start containers (builds binaries first)
just docker-test-only    # Run tests (containers must be running)
just docker-down         # Stop when done

# Debugging
just docker-logs         # View container logs
just docker-clean        # Clean test files from containers
```

**Using Cargo through the host wrapper**:

```bash
just docker-up
./scripts/cargo-host.sh nextest run --profile docker --run-ignored only
just docker-down
```

The wrapper target is for the runnable host-side test binary. The container payload was built by
`just docker-up` for Docker's independently selected platform.

**Using helper script**:

```bash
# From the repository root
./tests/docker/test-helpers.sh setup      # Build payload and start containers
./tests/docker/test-helpers.sh test-copy  # Quick smoke test
./tests/docker/test-helpers.sh shell      # Open shell in master
./tests/docker/test-helpers.sh stop       # Stop containers
```

### Test Coverage

**Basic multi-host operations** (`docker_multi_host.rs`):

- Docker environment setup and container file helper round trips
- File copying between separate hosts
- Directory copying with cleanup
- Overwrite protection behavior
- Error handling for missing files

**Source-first startup and role assignment** (`docker_multi_host_role_ordering.rs`):

- Source readiness before destination daemon startup, including a deliberately delayed source role
- Repeated role assignment verification
- Rapid successive operations
- Bidirectional copies (A→B then B→A)

**Key technique - Delayed wrapper**:

The tests use a shell wrapper to delay source-role startup on one host:

```rust
env.exec_rcp_with_delayed_source_rcpd(
    "host-a", // source role is delayed
    "host-b", // destination role is not delayed
    2000,     // delay in ms
    &["host-a:/tmp/src.txt", "host-b:/tmp/dst.txt"],
)
```

The wrapper lets `--protocol-version` probes complete immediately so it preserves their two-second
deadline. The test asserts that source readiness is logged before destination spawn even though the
source role is delayed.

### Developer Setup (WSL2)

**Prerequisites**:

1. **Docker Desktop for Windows** with WSL2 integration:
   - Download from https://www.docker.com/products/docker-desktop/
   - Enable "Use WSL 2 instead of Hyper-V" during installation
   - In Settings → Resources → WSL Integration, enable your WSL distribution

2. **Verify installation**:
   ```bash
   docker --version          # Docker CLI
   docker compose version    # Preferred Compose v2 plugin
   docker info               # Docker daemon connection
   ```

3. **Install Compose if needed**: install the Docker Compose v2 plugin for `docker compose`. The
   helper prefers that interface and falls back to the legacy standalone `docker-compose` command
   when it is already installed.

### Manual Testing

```bash
# Start containers
just docker-up

# Get shell in master container
docker exec -it rcp-test-master /bin/bash

# Inside container, test multi-host copy
ssh host-a "echo 'test data' > /tmp/src.txt"
rcp -vv host-a:/tmp/src.txt host-b:/tmp/dst.txt
ssh host-b "cat /tmp/dst.txt"  # Should output: test data

exit

# Stop containers
just docker-down
```

### Troubleshooting

**Docker daemon not running**:

```bash
docker info  # Check connection
```

→ Start Docker Desktop application

**Permission errors on SSH keys**:

```bash
chmod 600 tests/docker/ssh_keys/id_ed25519
```

**Binaries not found**:

```bash
just docker-build
```

**Containers fail to start**:

```bash
just docker-logs  # Check for errors
just docker-down  # Clean up
just docker-up    # Restart
```

For more troubleshooting, see `tests/docker/README.md`.

## CI Integration

### GitHub Actions Workflow

The [Rust workflow](../.github/workflows/rust.yml) starts for pull requests and pushes to `main`
without path filters. Its reusable [validation workflow](../.github/workflows/validate.yml) selects
coverage after it starts:

| Trigger or change                                                      | Hosted validation                                                                                                       | Separate Chaos Tests                            |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- |
| PR with a qualifying docs-only diff or verified workspace version bump | Markdown, report, workflow lint, and lightweight policy/helper checks. No Rust builds/tests, Docker, or Nix validation. | No automatic PR run.                            |
| Other PR, including a mixed or empty diff                              | Full validation.                                                                                                        | No automatic PR run.                            |
| Push to `main`                                                         | Full validation.                                                                                                        | Runs automatically, even for docs-only changes. |
| Validation called with an explicit source ref, such as a release tag   | Full validation, with compatibility exceptions for pinned sources.                                                      | Not part of the reusable validation call.       |

The classifier examines the complete PR diff from the merge base, not PR labels or a workflow path
filter. Qualifying changes are regular non-executable prose files, supported assets under `docs/` or
`assets/`, or a verified workspace version-only change in `Cargo.toml` and `Cargo.lock` with
optional documentation. A scope-classification error fails the required lint/docs check rather than
silently skipping validation.

Full validation adds Rust formatting, Clippy and rustdoc, x86_64-musl debug/release tests and
doctests, sudo-gated tests, regular multi-host Docker tests, and MSRV, glibc release, and Nix
checks. It also builds the binaries of the AWS benchmark with the script that its workflow runs
(`scripts/build-benchmark-binaries.sh`), so a build that stopped working fails a pull request and
not a scheduled run, and it runs the Nix sandbox test selection on
[other kernels](#tests-on-other-kernels). The debug job also runs the multi-filesystem POSIX matrix
(`btrfs`, `btrfs-noacl`, `btrfs-compress`, `xfs`, `ext4`, `tmpfs`, `overlayfs`, `fuse`, `nfs3`, and
`nfs42`). Pinned source calls skip workflow lint, the Git build-metadata regression, the build of
the benchmark binaries, the tests on other kernels, and the multi-filesystem helper/matrix steps
because older sources may predate those helpers; Nix cache preparation is skipped, not Nix
validation. See the [workflow README](../.github/workflows/README.md#rustyml) for exact eligibility
and workflow details.

**Docker job details**:

- Sets up the x86_64-musl toolchain and lets `just docker-up` build the Docker-selected payload
- Starts the Compose project through the repository helper (Compose v2 with legacy fallback) and
  waits for both remote SSH hosts
- Runs `just docker-test-only` with chaos excluded
- Shows finite container logs on failure
- Always cleans up containers (even on failure)

Both Docker recipes compile only the `rcp-tools-rcp` package's `docker_*` integration targets. They
include every Docker target. Shared environment and file helper tests run once in
`docker_multi_host.rs`. Regular tests use `not test(~chaos)`; the separate chaos workflow uses
`test(~chaos)`, so these selections together cover all Docker cases. Docker tests are ignored in
ordinary nextest runs and explicitly enabled by the Docker recipes.

Regular Docker tests run before submission in `just depot-ci` and during full GitHub validation. The
[Chaos Tests workflow](../.github/workflows/chaos-tests.yml) also accepts manual dispatch. Chaos
failures fail that workflow; it is a post-merge check, not a PR merge gate. This separation keeps
timing-sensitive tests with privileged container requirements out of PR validation.

### Running CI Locally

```bash
just ci  # lint + Nix targets when available + doc + test-all (debug + release + doctests) + Docker
```

Prefer `just depot-ci` for the final pre-submit verification when Depot is available. `just ci` is
the local equivalent: it runs lint, docs, debug + release + doctest + Docker checks, plus full Nix
target checks when Nix is available. Use focused checks during development and run the full gate
before opening or updating a PR, even when GitHub will select lightweight validation. These commands
are close proxies for the full hosted matrix; a few CI steps live outside them:

- **Multi-filesystem POSIX matrix.** The debug job runs `just test-fs <profile>` across `btrfs`,
  `btrfs-noacl`, `btrfs-compress`, `xfs`, `ext4`, `tmpfs`, `overlayfs`, `fuse`, `nfs3`, and `nfs42`
  mounts. All ten profiles are opt-in locally (`just test-fs <profile>` or `just test-fs-all`, with
  `fuse` runnable unprivileged via `fusermount3`) and live outside `just ci` and `just depot-ci`.

- **Programmable FUSE fault injection.** The debug job runs `just tla-fuse-traces` right after the
  `fuse` profile. It runs unprivileged via `fusermount3` and lives outside `just ci` and
  `just depot-ci`.

- **Sudo-gated and isolated mount tests.** CI runs `test(~sudo)` in a separate step in both debug
  and release. The debug step also selects ignored `binary(=directory_overlap)` and
  `binary(=mount_edge_conditions)` fixtures and sets `RCP_TEST_MOUNT_SUDO=1` for private mount
  namespaces. To reproduce that combined step with passwordless sudo:

  ```bash
  RCP_TEST_MOUNT_SUDO=1 just test --run-ignored only -E 'test(~sudo) or binary(=directory_overlap) or binary(=mount_edge_conditions)'
  ```

- **glibc release build.** CI also builds the workspace for `x86_64-unknown-linux-gnu`. On supported
  x86_64 and AArch64 Linux hosts, `just ci` selects the host architecture's musl target. Raw Cargo's
  fixed x86_64-musl distribution default does not control these wrapped commands. Docker payloads
  independently use `DOCKER_DEFAULT_PLATFORM` first, then the daemon architecture.

- **Tests on other kernels.** The `kernels` job runs the script behind `just kernel-tests`, which
  lives outside `just ci` and `just depot-ci`. Run it yourself when a change touches what rcp asks
  of the kernel.

- **Chaos tests.** `just depot-ci` includes regular Docker tests on x86_64 and AArch64; chaos runs
  after merge in the workflow described above. `just ci`'s local Docker step runs the full `docker`
  profile, including chaos, in privileged Compose containers. Use `just depot-chaos` for an explicit
  remote chaos check when changing failure handling or the chaos tests themselves.

## Simulated Remote Networking (Turmoil)

Three Turmoil integration suites run in the normal Rust test suite (including inside the Nix
sandbox, with no SSH, Docker, or root required):

- **Framing & handshakes (`remote/tests/turmoil_framing.rs`)**: Run with
  `just test -p rcp-tools-remote --test turmoil_framing`. Exercises the real wire codecs,
  [`ControlStreamAcceptor::Auto`](../remote/src/tls.rs) first-byte dispatch, real mTLS 1.3 and
  simulated-loopback SSH HMAC-SHA256 handshakes, non-loopback SSH-auth rejection, held-link
  resumption, and virtual-time handshake timeouts.
- **Full `source` ↔ `destination` protocol (`rcp/tests/turmoil_protocol.rs`)**: Run with
  `just test -p rcp-tools-rcp --test turmoil_protocol`. Drives the real `run_source_with_transport`
  and `run_destination_with_transport` copy pipelines over a pluggable
  [`remote::transport::Transport`](../remote/src/transport.rs) seam (production keeps the
  `configure_tcp_socket` TCP funnel) with task-scoped per-endpoint `Progress` isolation. Covers mTLS
  1.3, SSH loopback HMAC, and `Auto` modes; symmetric partitions, asymmetric one-way blackholes,
  host crashes (`sim.crash`), stalled control/data handshakes in virtual time, transient holds,
  overwrite manifests under latency, best-effort vs `--fail-early`, dry-run, mid-body truncation
  teardown, and a 16-seed chaos sweep asserting no-hang and no-silent-corruption invariants.
- **Full 3-host `master` + `source` + `destination` orchestration
  (`rcp/tests/turmoil_three_host.rs`)**: Run with
  `just test -p rcp-tools-rcp --test turmoil_three_host`. Drives the real
  [`master_session::run_master_session`](../rcp/src/master_session.rs) over the
  [`RemoteBackend`](../rcp/src/master_session.rs) seam together with
  [`daemon_session::run_daemon_session`](../rcp/src/daemon_session.rs) and
  [`remote::read_rcpd_startup_record`](../remote/src/lib.rs) across three simulated Turmoil hosts
  (`"master"`, `"source"`, and `"destination"`) with independent per-daemon stdin/stdout/stderr
  channels and per-edge link health. Covers mTLS and dry-run summary merging, bootstrap readiness
  faults (`RCP_ERROR` refusal, garbage/oversized stderr, stalled readiness and held/blackholed
  destination bootstrap timeouts, `F`/`E` and TLS readiness mismatches, automatic concurrency
  negotiation, and startup-notice draining during unwinding), `SameEndpointNeedsPeerCheck` peer
  identity resolution, pre-`SourceMasterHello` source failures, master-proxied tunnels
  (`--remote-transport=ssh` upfront and `--remote-transport=auto` fallback) across a partitioned
  data plane, in-flight fallback cancellation on source timeout or destination crash, master crash
  and control-link partition watchdogs (EOF and `KeepaliveTimedOut`), pre-/post-connect failure
  settlement and teardown error precedence, stdout tracing backpressure, and a 16-seed 3-edge chaos
  sweep asserting zero orphan daemons, zero leaked tunnels, no hangs, and no silent corruption.

Keep the localhost SSH and Docker chaos tests for real Linux kernel TCP behavior, OpenSSH
mux/process mechanics (`ssh -M -N`, `ssh -G`, `known_hosts`, `ForwardAgent`, `PR_SET_PDEATHSIG`,
auto-deploy staging), and multi-container end-to-end paths.

## Cancellation under Shuttle

When the master disconnects, the daemon watchdog cancels the copy. Its task scope must wait until
every descendant has released its captures. `common/tests/shuttle_task_scope.rs` compiles the same
`scope_tasks` and `spawn_tracked` implementation with Shuttle's task scheduler, task locals, atomics
and notifications. It drops a task set inside the surviving scope and checks resource ownership as
soon as the scope returns. Some runs first join a completed child, so the scope has an idle
notification left over when later children start. The test requires a live child at shutdown in both
the fresh and previously idle scopes. Across the runs, it also checks that siblings and
grandchildren reach cancellation on either side of their first poll, including when the parent never
creates a grandchild. The native watchdog test `stdin_eof_waits_for_started_and_unpolled_captures`
also exercises the actual stdin EOF path.

`common/tests/shuttle_blocking_job.rs` runs the production blocking-job handoff with one OpenFile
slot. A second job must wait, then acquire the slot and see EOF on a nonblocking pipe. EOF proves
the first job's writer has closed. The test requires cancellation before the worker starts, while it
continues after its caller is gone, and after it has produced an unconsumed output. Shuttle
schedules the worker claim and caller cancellation. Native Tokio tests in `common/src/safedir.rs`
exercise the actual blocking thread pool.

Run `just test -p rcp-tools-common --test shuttle_task_scope --test shuttle_blocking_job`. The
normal debug and release lanes sample 128 schedules per workload from a fixed seed. Shuttle models
its atomics as sequentially consistent. Rerun the fixed-seed test to reproduce a missing case. To
replay an individual failure against the same code, select the failing test binary and paste
Shuttle's encoded schedule between the quotes, for example
`RCP_SHUTTLE_SCHEDULE='...' just test -p rcp-tools-common --test shuttle_blocking_job`.

## TLA+ Protocol Verification

Two formal TLA+ specifications cover `rcp`'s remote protocol:

- `rcp/spec/remote-session/RemoteSession.tla` — 3-host `master` + `source` + `destination`
  bootstrap, handshake ordering, SSH fallback tunnels, `peer_connected`-gated wait policy, post-copy
  exit status, and crash/partition watchdogs.
- `rcp/spec/remote-transfer/RemoteTransfer.tla` — `source` + `destination` split-credit directory
  lifetimes, depth-first reserve scans, secured parent creation, finalizer claims and commits, exact
  child accounting, and file settlement before `DestinationDone`. The model also covers rejected
  subtrees, error collection, dry-run preview, short-data teardown and source jobs still running
  when the destination finishes.

`just tla` runs exhaustive TLC model checking (`just tla-models`), positive/negative trace-checker
unit tests (`just tla-unit-test`), and replay of named Rust workloads (`just tla-traces`). Turmoil
and loopback capture the wire protocol. Destination failures include a fully drained file that hits
a write limit and a symlink that collides with an existing file. Gated `DirectoryTracker` tests
compare actual tracker state with the model during publication, concurrent finalization,
cancellation and metadata failure. Source-side Turmoil workloads hold the final sender flush after
the destination has received the payload. They release two jobs separately after the source receives
`DestinationDone`, fail a root file's flush, or fail one of two jobs while its sibling is still
blocked. They check the returned error, sibling cancellation, destination success and copied bytes.
Replay requires each workload's jobs to reach those outcomes after Done.

The two bounded-admission workloads copy three distinct files under `a/b/c` using one scanner and
one connected data stream. One delays the deepest directory's Ready until the only admitted worker
and the scanner are both blocked. The other admits two workers, then holds the first sender's flush
until the second worker waits for its stream. Both verify the bytes of every destination file and
both endpoint results. CI replays each history twice, checking the transfer protocol and the source
resource limits, including that the waits actually coincide in the reserve lane.

An overwrite workload compares files by size. The matching destination file contains different bytes
from its source, so reading it back detects an unwanted overwrite. The test holds the changed
sibling's only sender until the receiver sees `FileUnchanged`. It checks the payload identity, both
files' contents, and the copied and unchanged counts.

A content-comparison workload partitions the link when the destination reads a root file's hash
request. It holds the destination's file lookup so the reply stays pending. Both endpoints must
fail, the destination file must retain its original bytes, and the control stream must carry no
`DestinationDone`. CI replays the trace and checks that the request is still unanswered at shutdown.

The directory-credit workloads put two siblings behind one available reserve slot. They hold the
first sender's final flush or withhold the peer's `DirectoryReleased` until the next sibling is
blocked. Replay checks both orders of the last local descriptor closing and the peer release
arriving. A third copy uses `--dereference` and keeps the first file job running while the second
sibling acquires its credit. Each workload checks both destination files and uses the smaller source
budget negotiated with the peer.

A disconnect workload withholds a sibling's release and cuts the control link after the next sibling
blocks. Both endpoints must fail, the completed file must survive, and the waiting sibling's
directory must never appear.

Two three-host workloads interrupt SSH fallback setup. A source timeout must promptly close the
destination's input. Losing the destination must give the source its grace period before closing its
input. Each trace must show the failure that interrupted setup, cancellation, and the surviving
peer's input closing. The tests also rebind the simulated listener that the interrupted setup owned.

Two three-host copies use the same pair of files and a single data stream. The destination rejects
the first file before reading its payload. When the remaining bytes arrive, the sibling must copy
intact and the master's error must count exactly that sibling and its bytes. When the stream ends
partway through the discard, the receiver must abandon it after the first EOF and close control
without `DestinationDone`. Both daemons must fail, the sibling must be absent and the master must
report zero files and bytes. Both runs check the rejected file's original contents.

A paced-copy workload crashes the destination while a source sender waits for its next bandwidth
grant. It holds the peer link so the source learns of the crash when the master closes its input.
The test observes an open descriptor for the source file at the crash and checks that it closes
before the simulated runtime shuts down. Both daemons must stop and the master must fail before the
grant comes due in virtual time. Session replay checks that the same wait spans the crash and ends
after the master closes the source's input.

`nix develop` provides `tlc` on `PATH`. See [rcp/spec/DESIGN.md](../rcp/spec/DESIGN.md) for
invariants, design decisions, and non-Nix usage.

When adding or renaming a trace event, update its Rust recorder, its entry in
[`trace_events.json`](../rcp/spec/trace_events.json), and the matching `*Trace.tla` replay handler
together. The schema lists fields by operation and, for transfer events, the replays that consume
them. For example, `SourceSendFile` carries a file ID into both wire and bounded-admission replay.
The validator checks every original Rust or Python fixture event before selecting a replay. A
misspelled field fails even when the TLA+ action never reads its value. The validator tests also
compare the schema's operation names with the dispatch guards in each replay.

Register required scenarios in `rcp/spec/check.py`. Use `just tla-fuse-traces` for workloads that
observe real filesystem faults and `just tla-traces` for the other Rust workloads. CI requires each
named scenario in its suite to pass even when extra seeds bring the total trace count above the
minimum.

## Chaos Testing

Chaos tests verify rcp's behavior under adverse conditions. They run in Docker containers with
special capabilities and are designed to be reproducible in CI.

### Running Chaos Tests

```bash
# Full lifecycle
just docker-chaos-test

# Development workflow
just docker-up
just docker-chaos-test-only
just docker-down
```

Chaos tests run separately from regular Docker tests in CI (see
`.github/workflows/chaos-tests.yml`).

### Test Categories

**Network condition tests** (`docker_chaos_network.rs`):

- High latency (200ms) - verifies timeouts and protocol resilience
- Bandwidth limits (1 Mbit/s) - verifies throttled transfer completion
- Directory copy under latency - verifies multi-RTT protocol handling

**Process chaos tests** (`docker_chaos_process.rs`):

- Kill rcpd early (before connections established)
- Kill rcpd mid-transfer (tests TCP failure detection)
- Blackhole the source after startup - verifies transport liveness timeout behavior
- Master killed - verifies rcpd cleanup via stdin watchdog

**I/O chaos tests** (`docker_chaos_io.rs`):

- Disk full (ENOSPC) via small tmpfs mount
- Permission denied on destination directory
- Permission denied on source file
- Verifies error chain preservation (root cause visible in stderr)

**Filesystem chaos tests** (`docker_chaos_filesystem.rs`):

- These are **best-effort liveness smoke tests**, not rigorous assertions. A detached background
  process (`docker exec -d` — fire-and-forget, its launch and completion are not checked) *attempts*
  to mutate the source tree (delete files, add files, remove a directory, or mutate under an active
  `--include` filter) around the time a copy runs. Timing is best-effort (a short `sleep` on small
  fixtures), so a given run may not actually overlap traversal/transfer, and the mutation is not
  guaranteed to have happened — the tests do not prove a specific race was exercised.
- The assertion is a proxy for "rcp did not crash": it checks that the outer `docker exec` exit
  status is `0` or `1`. That catches a gross crash — the build sets `panic = "abort"`, so a panic
  raises SIGABRT, and both that and a segfault surface through `docker exec` as `128+n` (`134` /
  `139`), outside the accepted range. Its limits: `docker exec` status `1` is not distinguishable
  from a docker-level failure (the check observes docker's status, not rcp's directly), and a true
  **hang** is not detected at all (`docker exec` has no per-command timeout, so a hang stalls the CI
  job). Proving rcp actually ran and reading its true inner status would require an in-container
  completion marker.

**Protocol stress tests** (`docker_chaos_protocol.rs`):

- Backpressure with slow destination/source (64 kbit/s bandwidth limit)
- Many files (150 files to stress connection pool)
- Limited connections (`--max-connections=10`)
- Large file transfer (10MB to test chunking)
- Combined stress (files + bandwidth + limited connections)

Packet loss before startup is intentionally avoided because `tc netem loss` also affects SSH and can
stall bootstrap. The process chaos suite does apply 100% packet loss after startup to verify
transport liveness timeouts.

### Implementation Details

- **Network simulation**: Linux `tc` (traffic control) with `netem` and `tbf` qdiscs
- **Bandwidth limits**: the `tbf` queue holds at least 64,000 bytes, so that a low limit delays the
  packets of a host's other connections instead of refusing them. The queue `tc` derives from a
  latency of 400 ms is 7,200 bytes at 64 kbit/s: two packets of a transfer fill it, and every
  full-size packet of another connection is refused. Linux retries a packet its own queue refused
  every half second and aborts the connection after `tcp_retries2` (15) refusals in a row, within
  ten seconds, which no slow link does to a connection. That aborted the SSH session carrying the
  daemon. The protocol tests that set a limit assert that the queue refused no packet.
- **Process control**: `pkill` with SIGKILL, SIGSTOP, SIGCONT signals
- **I/O simulation**: tmpfs mounts for disk full, chmod for permission errors
- **Required capabilities**: `CAP_NET_ADMIN` (tc), `CAP_SYS_ADMIN` (mount)

---

## Design Decisions

**Why Docker over alternatives?**

- **vs. Network namespaces**: Keeps the required Linux network setup inside the test containers
- **vs. VMs**: Faster startup, easier to manage, better CI integration
- **vs. Mock transport**: More realistic, tests actual SSH/TCP stack

**Why Alpine Linux?**

- Small image size (~50MB vs ~150MB for Debian/Ubuntu)
- Fast container startup
- OpenSSH available in package manager

**Why mount binaries instead of COPY?**

- No container rebuild needed for code changes
- Faster iteration during development
- Ensures tests use exact same binary as local builds

**Why musl target?**

- Both supported musl configurations enable static CRT linking for their matching architecture
- Avoids glibc version incompatibilities
- Matches Alpine without making Docker payload selection depend on the developer's host target

## References

- **Docker setup details**: `tests/docker/README.md`
- **Test implementations**: `rcp/tests/` directory
- **Nextest configuration**: `.config/nextest.toml`
