[![RCP Tools — Fast file operations for Linux. Explore the tools and performance reports.](https://raw.githubusercontent.com/wykurz/rcp/main/assets/project-banner.svg)](https://www.wykurz.org/rcp/)

# RCP TOOLS

This repo contains tools to efficiently copy, remove and link large filesets, both locally and
across remote hosts.

[Website](https://www.wykurz.org/rcp/) · [Performance reports](https://www.wykurz.org/rcp/reports/)
· [Installation](#installation)

[![Build status](https://github.com/wykurz/rcp/actions/workflows/rust.yml/badge.svg)](https://github.com/wykurz/rcp/actions)
[![Chaos Tests](https://github.com/wykurz/rcp/actions/workflows/chaos-tests.yml/badge.svg)](https://github.com/wykurz/rcp/actions/workflows/chaos-tests.yml)
[![Crates.io](https://img.shields.io/crates/v/rcp-tools-rcp.svg)](https://crates.io/crates/rcp-tools-rcp)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
[![Documentation](https://docs.rs/rcp-tools-rcp/badge.svg)](https://docs.rs/rcp-tools-rcp)
[![Radicle](https://img.shields.io/badge/Radicle-Repository-7B4CDB?logo=data:image/svg+xml;base64,PHN2ZyB3aWR0aD0iMjQiIGhlaWdodD0iMjQiIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0ibm9uZSIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIj4KPGNpcmNsZSBjeD0iMTIiIGN5PSIxMiIgcj0iMTAiIHN0cm9rZT0id2hpdGUiIHN0cm9rZS13aWR0aD0iMiIvPgo8L3N2Zz4K)](https://app.radicle.xyz/nodes/seed.radicle.garden/rad:z2EHT1VHYdjQfftzpYrmrAVEwL3Lp)

![Demo](assets/demo.gif)

- `rcp` is for copying files; similar to `cp` but generally MUCH faster when dealing with large
  filesets.

  Supports both local and remote copying using `host:/path` syntax (similar to `scp`).

  Inspired by tools like `dsync`(1) and `pcp`(2).

- `rrm` is for removing large filesets.

- `rchm` is for recursively changing permissions and ownership of large filesets; a fast replacement
  for `dchmod`(3).

- `rlink` allows hard-linking filesets with optional update path; typically used for hard-linking
  datasets with a delta.

- `rcmp` tool is for comparing filesets.

- `filegen` tool generates sample filesets, useful for testing.

# Benchmarks

The [performance report](https://www.wykurz.org/rcp/reports/performance/) compares rcp with dcp, GNU
cp, and rsync across Lustre, Weka, NFS, XFS, and ZFS, remote transfers, and a Linux source tree. It
includes default settings, concurrency sweeps, SVG figures, and the complete measurement evidence.
See [RCP reports](https://www.wykurz.org/rcp/reports/) for the hosted report index, or browse the
[reports in this repository](docs/reports/README.md), including the
[performance report source](docs/reports/performance.md).

For contributors running measurements, see the [benchmarking guide](docs/benchmarking.md) for
datasets, measurement rules, CI history, and manual commands.

# Documentation

API documentation for the command-line tools is available on docs.rs:

- [rcp-tools-rcp](https://docs.rs/rcp-tools-rcp) - File copying tool (rcp & rcpd)
- [rcp-tools-rrm](https://docs.rs/rcp-tools-rrm) - File removal tool
- [rcp-tools-rchm](https://docs.rs/rcp-tools-rchm) - Recursive chmod/chgrp/chown tool
- [rcp-tools-rlink](https://docs.rs/rcp-tools-rlink) - Hard-linking tool
- [rcp-tools-rcmp](https://docs.rs/rcp-tools-rcmp) - File comparison tool
- [rcp-tools-filegen](https://docs.rs/rcp-tools-filegen) - Test file generation utility

**For contributors**: Internal library crates used by the tools above:

- [rcp-tools-common](https://docs.rs/rcp-tools-common) - Shared utilities and types
- [rcp-tools-remote](https://docs.rs/rcp-tools-remote) - Remote operation protocol
- [rcp-tools-throttle](https://docs.rs/rcp-tools-throttle) - Resource throttling

**Design and reference documents** (in the `docs/` directory):

- [Security](docs/security.md) - Threat model and security architecture
- [Remote Copy](docs/remote_copy.md) - rcpd deployment, version checking, troubleshooting
- [Remote Protocol](docs/remote_protocol.md) - Wire protocol specification
- [Congestion Control](docs/congestion_control.md) - Adaptive metadata throttling design and tuning
- [Testing](docs/testing.md) - Test infrastructure and Docker multi-host testing
- [Release source identity](docs/release-identity.md) - Pinned release sources, reruns and
  protection boundaries
- [Benchmarking](docs/benchmarking.md) - Copy performance measurements, CI and historical trends
- [Scoped Timings](docs/scoped_timings.md) - What each timing scope of `--timings` measures
- [Reports](https://www.wykurz.org/rcp/reports/) ([repository index](docs/reports/README.md)) -
  Performance results and supporting measurement evidence
- [TOCTTOU Vulnerabilities](docs/tocttou.md) - TOCTTOU threat model and fd-based hardening
- [POSIX ACLs](docs/acls.md) - what `acl` preserves, why it is opt-in, and the two ways a copy can
  widen

# Examples

Basic local copy with progress-bar and summary at the end:

```fish
> rcp <foo> <bar> --progress --summary
```

Local directory copies check for a destination equal to or inside the source, including paths
reached through a symlinked parent. `rlink` also checks its participating `--update` tree. Filters
and `--update-exclusive` do not exempt a participating root from this check. This prevents commands
such as `rcp src src/backup` or `rlink src --update old old/backup` from repeatedly copying their
own output. Real traversals and accessible dry-run counterparts also check existing directory
aliases, such as bind mounts; earlier output may remain when an alias is discovered later. Admitted
directories remain recorded across the invocation, including sequential source operands; errors
identify the conflicting operation. The
[overlap checks](docs/tocttou.md#local-inputoutput-directory-overlap) inspect held directory
identities and available ancestry, with limits at mount boundaries and unsearchable ancestors.

Copy while preserving metadata, overwrite/update destination if it already exists:

```fish
> rcp <foo> <bar> --preserve-settings=all --progress --summary --overwrite
```

`all` covers uid, gid, timestamps and the full mode, but **not POSIX ACLs** -- detecting an ACL
costs an extra syscall on every entry, so it is opt-in. Use `all+acl` where a source ACL is
security-relevant:

```fish
> rcp <foo> <bar> --preserve-settings=all+acl --progress --summary --overwrite
```

See [POSIX ACLs](docs/acls.md) for the model, the measured costs, and the two ways a copy can end up
more permissive than its source.

Remote copy from one host to another:

```fish
> rcp user@host1:/path/to/source user@host2:/path/to/dest --progress --summary
```

Copies files from `host1` to `host2`. The `rcpd` process is automatically started on both hosts via
SSH.

Keep remote source and destination trees disjoint: `rcp server:/data server:/data/sub/backup` can
copy its own output recursively because remote copies have no
[overlap check](docs/tocttou.md#remote-sourcedestination-overlap).

Copy from remote host to local machine:

```fish
> rcp host:/remote/path /local/path --progress --summary
```

Copy from local machine to remote host and preserve metadata:

```fish
> rcp /local/path host:/remote/path --progress --summary --preserve-settings=all
```

(`all+acl` works the same way for a remote copy; the ACL probe runs on the source host.)

Remote copy with automatic rcpd deployment:

```fish
> rcp /local/data remote-host:/backup --auto-deploy-rcpd --progress
```

Automatically deploys rcpd to the remote host if not already installed. Useful for dynamic
infrastructure, development environments, or when rcpd is not pre-installed on remote hosts.

Log tool output to a file while using progress bar:

```fish
> rcp <foo> <bar> --progress --summary > copy.log
```

Progress bar is sent to `stderr` while log messages go to `stdout`. This allows us to pipe `stdout`
to a file to preserve the tool output while still viewing the interactive progress bar. This works
for all RCP tools.

Remove a path recursively:

```fish
> rrm <bar> --progress --summary
```

Recursively change group and permissions:

```fish
# join group 'data'; add group rwx + setgid to dirs, group rw to files
> rchm --group data --mode "f:g+rw d:g+rwxs" <path> --progress --summary

# dchmod-style: one mode for everything (bare value, no type prefix)
> rchm --mode g+rwX <path> --progress
```

`--mode`, `--group` and `--owner` take a per-type DSL: a bare value applies to all applicable types,
`f:`/`d:`/`l:` prefixes target one. See
[Permissions and ownership (`rchm`)](#permissions-and-ownership-rchm) for the full rules and
[Security](#security) for privileged use (`sudo`, `--no-setid`).

Hard-link contents of one path to another:

```fish
> rlink <foo> <bar> --progress --summary
```

Roughly equivalent to: `cp -p --link <foo> <bar>`.

Hard-link contents of `<foo>` to `<baz>` if they are identical to `<bar>`:

```fish
> rlink <foo> --update <bar> <baz> --update-exclusive --progress --summary
```

Using `--update-exclusive` means that if a file is present in `<foo>` but not in `<bar>` it will be
ignored. Roughly equivalent to: `rsync -a --link-dest=<foo> <bar> <baz>`.

Control which metadata is preserved with `--preserve-settings`:

```fish
# preserve everything except POSIX ACLs (uid, gid, time, full mode)
> rlink <foo> <bar> --preserve-settings=all

# ...and POSIX ACLs too
> rlink <foo> <bar> --preserve-settings=all+acl

# preserve nothing (directories get default mode, no uid/gid/time)
> rlink <foo> <bar> --preserve-settings=none

# custom: preserve uid, gid, and time on files and dirs
> rlink <foo> <bar> --preserve-settings="f:uid,gid,time,0777 d:uid,gid,time,0777 l:uid,gid,time"

# custom, including ACLs on files and directories
> rlink <foo> <bar> --preserve-settings="f:uid,gid,time,acl,7777 d:uid,gid,time,acl,7777 l:uid,gid,time"
```

**`all` does not preserve POSIX ACLs.** Detecting an ACL costs an extra syscall on every entry --
there is no bit in `stat` for it -- so it is opt-in via the `+acl` preset modifier or the per-type
`acl` attribute. Two combinations are rejected at parse time rather than silently ignored: `l:acl`
(the kernel has no symlink ACL) and `acl` alongside a mode mask that narrows the rwx bits (an ACL
*is* the permission state, so the two contradict each other). See [POSIX ACLs](docs/acls.md) for the
model, the measured costs, and the two ways a copy can end up more permissive than its source.

Hard-linked files always share metadata with their source via the inode -- preserve settings affect
directories and symlinks in all modes, and additionally files that are copied (not linked) during
`--update` operations. By default `rlink` uses `--preserve-settings=all`.

When using `--update` with `--preserve-settings` that does not cover all compared attributes (e.g.
`--preserve-settings=none` while `--update-compare=size,mtime`), `rlink` will error to prevent
silent data integrity issues. Use `--allow-lossy-update` to override.

Compare `<foo>` vs. `<bar>`:

```fish
# differences are printed to stdout by default
> rcmp <foo> <bar> --progress --summary

# use --log to write differences to a file instead
> rcmp <foo> <bar> --progress --summary --log compare.log

# use --quiet to suppress stdout output (exit code only)
> rcmp <foo> <bar> --quiet

# --quiet with --log: silent stdout but differences still written to file
> rcmp <foo> <bar> --quiet --log compare.log

# compare file contents byte-for-byte and symlink targets
> rcmp --compare="f:content l:content" <foo> <bar> --progress --summary

# verify that <foo> is a subset of <bar> (ignore extra entries in <bar>)
> rcmp --is-subset <foo> <bar> --progress --summary
```

`rcmp` compares metadata by default (`size` and `mtime` for files, `mtime` for directories and
symlinks). Pass `--compare` to select attributes (`uid`, `gid`, `mode`, `size`, `mtime`, `ctime`,
`content`), where `f:content` compares regular-file bytes (implying a size pre-check) and
`l:content` compares raw symlink target strings without dereferencing (`--metadata-compare` remains
supported as a deprecated alias for `--compare`). `rcp --overwrite-compare` and
`rlink
--overwrite-compare` / `--update-compare` also accept `content` (streaming byte-for-byte
locally, and parallel on-demand BLAKE3 hashing for remote `rcp` transfers).

With `--is-subset`, `rcmp` performs a one-way check verifying that every entry in `src` exists and
matches in `dst` without scanning `dst` for extra entries (`src_missing`). Because extra entries in
`dst` change parent directory timestamps, `--is-subset` defaults `--compare` to
`"f:mtime,size
l:mtime"` (skipping directory metadata checks while still verifying directory file
types); pass `--compare` explicitly to override.

With `--exit-early`, a directory stops scheduling comparisons once it observes a difference.
Comparisons already in flight can still contribute differences to the log and summary.

# Installation

RCP supports Linux on x86_64 and AArch64. Building from source requires Rust 1.95.0 or newer. Musl
is the primary build, test, and distribution target. CI additionally checks an x86_64 GNU/glibc
release build. Native macOS, BSD, and Windows builds are unsupported.

<img src="https://raw.githubusercontent.com/NixOS/nixos-artwork/master/logo/nix-snowflake-colours.svg" height="64" alt="Nix">

## nixpkgs

All tools are available via nixpkgs under
[rcp](https://github.com/NixOS/nixpkgs/blob/nixos-unstable/pkgs/by-name/rc/rcp/package.nix) package
name.

The following command will install all the tools on your system:

```fish
> nix-env -iA nixpkgs.rcp
```

## crates.io

All tools are available on [crates.io](https://crates.io/search?q=rcp-tools). To install `rcp` and
`rcpd` from crates.io, pass the `tokio_unstable` compiler configuration explicitly because Cargo
does not load the repository's local configuration for a registry install (include
`-C force-frame-pointers=yes` if you plan to use `--dial9-trace` CPU stack sampling):

```bash
RUSTFLAGS='--cfg tokio_unstable -C force-frame-pointers=yes' cargo install --locked rcp-tools-rcp
```

## debian / rhel

Starting with release `v0.10.1`, .deb and .rpm packages are available as part of each release.

## Linux musl builds

For development on Linux, use Just or Nix. `just build` and the default `nix develop` shell select
the host architecture's musl target: `x86_64-unknown-linux-musl` on x86_64 and
`aarch64-unknown-linux-musl` on AArch64. The Nix shell supplies exactly the matching Rust target and
musl C toolchain; explicit `nix develop .#x86_64-musl` and `nix develop .#aarch64-musl` shells are
available for cross/distribution builds.

Raw Cargo has a deliberately different interface: `.cargo/config.toml` defaults it to the
`x86_64-unknown-linux-musl` distribution target on every host. Both supported musl target sections
select their `${target}-gcc` linker and enable static CRT linking. The resulting binaries live under
`target/<target>/debug/` or `target/<target>/release/`.

```bash
# Runnable host-musl development build on supported Linux hosts
./scripts/cargo-host.sh build --release

# Raw-Cargo x86_64-musl distribution build, regardless of host architecture
cargo build --release

# Explicit caller-selected target; the wrapper preserves CARGO_BUILD_TARGET
CARGO_BUILD_TARGET=aarch64-unknown-linux-musl ./scripts/cargo-host.sh build --release
CARGO_BUILD_TARGET=x86_64-unknown-linux-gnu ./scripts/cargo-host.sh build --release
```

Outside Nix, install the Rust target you select and provide the matching prefixed linker named in
`.cargo/config.toml`.

# General controls

## Copy semantics

The copy semantics for RCP tools differ slightly from how e.g. the `cp` tool works. This is because
of the ambiguity in the result of a `cp` operation that we wanted to avoid.

Specifically, the result of `cp foo/x bar/x` depends on `bar/x` being a directory. If so, the
resulting path will be `bar/x/x` (which is usually undesired), otherwise it will be `bar/x`.

To avoid this confusion, RCP tools:

- will NOT overwrite data by default (use `--overwrite` to change)
- do assume that a path WITHOUT a trailing slash is the final name of the destination and
- path ending in slash is a directory into which we want to copy the sources (without renaming)

The following examples illustrate this (*those rules apply to both `rcp` and `rlink`*):

- `rcp A/B C/D` - copy `A/B` into `C/` and name it `D`; if `C/D` exists fail immediately
- `rcp A/B C/D/` - copy `B` into `D` WITHOUT renaming i.e., the resulting path will be `C/D/B`; if
  `C/D/B` exists fail immediately

Using `rcp` it's also possible to copy multiple sources into a single destination, but the
destination MUST have a trailing slash (`/`):

- `rcp A B C D/` - copy `A`, `B` and `C` into `D` WITHOUT renaming i.e., the resulting paths will be
  `D/A`, `D/B` and `D/C`; if any of which exist fail immediately

**Keep both trees stable.** Modifying the source or destination tree while a copy runs is not
supported, for both local and remote copies. Directory enumeration is not a snapshot.

### Local copy acceleration (`--reflink`)

`--reflink=auto|never` controls the local regular-file data path in `rcp` and copies performed by
`rlink --update`, and defaults to `auto`. It does not affect which files `rlink` chooses to
hard-link. In `auto` mode, the copy first uses `copy_file_range`, allowing the kernel and filesystem
to accelerate it with a reflink, another in-kernel copy, or an NFS server-side copy. If that
operation is unsupported, it falls back automatically to the userspace read/write path.

`--reflink=never` bypasses `copy_file_range` and goes directly to that userspace path. This is
useful for benchmarks that must exclude all `copy_file_range` acceleration, including non-reflink
kernel copies and NFS offload. By default (`--sparse=auto`, for both `rcp` and `rlink --update`),
the fallback preserves sparse regions by walking `SEEK_DATA`/`SEEK_HOLE` when the filesystem
supports them, and otherwise performs a dense read/write copy. Thus `--reflink=never` still may
produce a sparse destination: `--reflink` controls the data path, not physical disk usage, and
reported bytes are logical file bytes rather than allocated disk bytes.

Copies between different filesystems usually take the userspace path as well: current kernels allow
`copy_file_range` across filesystems only where a filesystem implements that itself, as NFS does.
The path copies through a buffer of up to 1 MiB, which each copying thread keeps between files
rather than allocating one per file. A thread therefore holds at most 1 MiB for this, for as long as
it lives, and `--max-blocking-threads` bounds how many such threads there can be.

`--local-copy-buffer-retention-limit=SIZE` lowers what each thread may keep, without touching how
many files are copied at a time. The default is `1MiB`, the whole buffer. A buffer larger than the
limit is freed when its file is done, so `0` keeps nothing and every file allocates its own again.
That is what the kept buffer saves: with the system allocator of the static (musl) builds, a buffer
per file costs a memory mapping and its page faults each time. The limit bounds idle memory only; it
does not change how much is read or written at a time. It applies to `rcp` and to files copied by
`rlink --update`, and not to remote transfers, which have `--remote-copy-buffer-retention-limit`.

An `always` mode is intentionally deferred. There is no demonstrated use case for requiring a clone
to succeed, and adding it now would introduce clone-specific failure semantics without a user need.
It can be revisited when a concrete requirement exists.

Remote transfers already stream file bytes between `rcpd` processes, so `auto` and `never` have the
same effect for remote copies. The option does not change the remote wire protocol.

### Page cache (`--no-cache`)

`rcp` and `rlink --update` can ask Linux to discard file data brought into the page cache by the
copy. For example, `rcp --no-cache=both host:/archive /backup` can leave more memory available for
other workloads during a one-pass backup.

| `--no-cache`     | When to use it                                                                  |
| ---------------- | ------------------------------------------------------------------------------- |
| `none` (default) | You want normal caching on both sides, for example for repeated copies.         |
| `read`           | You expect to use the destination soon but read the source only once.           |
| `write`          | You plan to reread the source and can discard destination data after writeback. |
| `both`           | You expect to reuse neither side soon.                                          |

This applies to all file sizes in remote transfers and local userspace copies. Local copies still
try `copy_file_range` first with `--reflink=auto`. The hint applies only to bytes read or written in
userspace, including when the kernel copy falls back partway through a file.

The hint (`RWF_DONTCACHE`) needs Linux 6.14 or later and filesystem support on the selected side. It
allows reuse of data already cached. Writes can start writeback sooner. This option provides no
durability guarantee.

If a filesystem rejects a read hint, the rest of that source tree uses normal reads. Write hints
fall back independently on the destination. Concurrent requests may already be in flight. In a tree
that spans mounts, one unsupported mount can disable hints on that side even for files on other
mounts. Each explicit source operand starts fresh.

### Sparse files (`--sparse`)

`--sparse=auto|always|never` controls sparse hole detection and preservation in `rcp` (both remote
and local userspace copies) and in `rlink --update` (copied files), and defaults to `auto`:

- **`auto` (default)**: Preserves holes detected in sparse source files of at least
  `--sparse-min-size` (default `128KiB`) whose `st_blocks * 512 < size` (without sending hole bytes
  over the network), while transferring smaller or dense files normally without `SEEK_DATA`/
  `SEEK_HOLE` probing.
- **`always`**: Preserves kernel holes and also scans read chunks for all-zero blocks so runs of
  allocated zeros become holes on the destination (matching GNU `cp --sparse=always`), even on
  filesystems without `SEEK_DATA`/`SEEK_HOLE` support.
- **`never`**: Transfers and writes files densely without skipping holes.

`--sparse-min-size=SIZE` (default `128KiB`, matching ZFS's default `recordsize`) sets the minimum
logical file size eligible for `--sparse=auto` hole probing in `rcp` and `rlink --update`. Files
smaller than this threshold skip `SEEK_DATA`/`SEEK_HOLE` probing and copy densely, avoiding per-file
extent-tree syscalls on compressed or inline-data filesystems that report reduced `st_blocks` (e.g.
ZFS, F2FS compression, or inline-data filesystems). Set to `0` to disable the minimum-size floor.
Accepts byte sizes like `0`, `128KiB`, `1MiB`, or plain numbers in bytes.

`--sparse-zero-block-size=SIZE` (default `4KiB`) sets the zero-scan granularity used by
`--sparse=always`, independently of I/O chunk size, for local userspace (`rcp` and `rlink --update`)
and remote copies. Larger sizes reduce scan work, wire extent-header overhead, and destination write
fragmentation at the cost of coarser hole detection; smaller sizes detect smaller zero runs. Accepts
byte sizes like `4KiB`, `64KiB`, `1MiB`, or plain numbers in bytes (must be greater than zero).

For local copies with the default `--reflink=auto`, in-kernel `copy_file_range` (including reflinks)
still takes precedence when supported by the filesystem; pass `--reflink=never` alongside
`--sparse=always` or `--sparse=never` to force userspace sparse handling locally. Reported
`bytes_copied` counters always measure logical file size rather than allocated disk blocks.

### Local copy scheduling (`--local-copy-handoff`)

Local copies in `rcp` and files copied by `rlink --update` default to `fresh`. When the destination
name is vacant and the first attempt to create the file succeeds, the same worker copies its data.
This saves one blocking job submission per new file. Planned replacements and retries after a name
collision use separate jobs.

Use `--local-copy-handoff=never` to queue the data copy separately after creation. This gives
waiting metadata operations a chance to run before a worker starts a long copy. Both policies work
with either `--reflink` setting and the same concurrency controls.

```sh
rcp --local-copy-handoff=never SOURCE DESTINATION
```

## Path handling (tilde `~` support)

- Local paths: leading `~` or `~/...` expands to your local `$HOME`.
- Remote paths: leading `~/...` expands to the remote user’s `$HOME` (resolved over SSH). Other
  `~user` forms are not supported.
- Remote paths may be absolute, start with `~/`, or be relative. Relative remote paths are resolved
  against the local current working directory before being used remotely.
- Only a leading `~` expands, by itself or before `/`: `host:~//docs` is `HOME/docs`, and a later
  `~` is literal, so `host:~/~/file` is `HOME/~/file`. `.` and `..` are left as written.
- `localhost:/path` is the local path `/path`, and so is a path under `127.0.0.1:` or `[::1]:`,
  unless `--force-remote` is given. This is how to name a local path that contains a colon.

## Blocking worker queue

The tools use Tokio's sharded blocking queue by default to reduce contention when many workers
submit filesystem operations. To compare with the single queue, run
`TOKIO_UNSTABLE_SHARDED_BLOCKING_QUEUE=0 rcp SOURCE DESTINATION`. Each process reads its own
environment, so for remote copies set the variable on each host where you want `rcpd` to use the
single queue. Sharding leaves `--max-blocking-threads` and the file concurrency limit unchanged.

## Throttling

Two complementary mechanisms: **static caps** that you set once based on budget or policy, and
**adaptive metadata throttling** that watches filesystem latency and adjusts concurrency on the fly.

### Static caps

- set `--ops-throttle` to limit the maximum number of operations per second
  - useful if you want to avoid interfering with other work on the storage / host

- set `--iops-throttle` to limit the maximum number of I/O operations per second
  - MUST be used with `--chunk-size`, which is used to calculate I/O operations per file

- set `--remote-bandwidth-limit <RATE>` (`rcp` only) to cap aggregate source-to-destination
  throughput for remote copies without saturating shared network links
  - accepts byte rates with an optional `/s` suffix (e.g. `100MiB/s`, `50MB`, `500KiB/s`, or plain
    bytes/sec) and explicit bit-rate suffixes (`bps`, `bit`, `bit/s`, e.g. `1Gbps`, `500Mbps`,
    `100Mbit/s`); `B`/`b` units are always bytes per second for consistency with other size flags,
    and `0` disables
  - paces all pooled data connections together while leaving control messages, heartbeats, and
    skipped sparse holes unthrottled; accepted and ignored on local copies so wrapper scripts can
    pass it uniformly

- set `--max-files-in-flight=N|unlimited` to control applicable file-like copy, link, comparison,
  removal, chmod, and generation work
  - a positive `N` sets a finite ceiling; `unlimited` removes the user ceiling, while numeric `0` is
    rejected. When omitted, the default is `max(std::thread::available_parallelism(), 4)`. For a
    remote copy, the **source** `rcpd` computes that automatic default from the source host; an
    explicit value remains controlled by the initiating `rcp`
  - this is a ceiling on applicable work, not a literal count of process descriptors or a promise
    that the workload will achieve that much parallelism
  - startup attempts to raise soft `RLIMIT_NOFILE` to the inherited hard limit; file-work
    concurrency remains independently bounded. Local runtime setup intersects that ceiling with its
    effective soft-`RLIMIT_NOFILE` safety ceiling for each of two pools: OpenFile for fd-bearing
    leaf work and PendingMeta for spawned metadata work. The pools receive the same effective
    numerical ceiling, but are not a combined total; recursive directory, network socket, and
    process-support descriptors remain outside them
  - for normal remote copies, daemons jointly budget leaf work and directory lifetimes before
    startup readiness, then negotiate scan and pending-work bounds that retain room for directory
    progress. Dry runs use local metadata admission without reserving data streams or directory
    lifetimes. See the
    [remote resource model](docs/remote_protocol.md#78-backpressure-and-task-ownership)
  - if querying `RLIMIT_NOFILE` fails, a finite value explicitly supplied through either flag
    remains usable as a logical ceiling and produces a visible warning. Automatic and unlimited
    admission still fail because they have no independent descriptor-safety bound. An effective zero
    soft limit fails closed for every policy
  - during one compatibility release, the hidden `--max-open-files=N` spelling remains accepted and
    warns. It conflicts with the new name; positive values map to the new ceiling, while legacy `0`
    maps to `--max-files-in-flight=unlimited`, removing only the user ceiling and leaving descriptor
    safety in effect; it therefore cannot recover from an `RLIMIT_NOFILE` query failure

### Adaptive metadata throttling (`--auto-meta-throttle`)

Pass `--auto-meta-throttle` to enable a latency-ratio controller that watches per-op latency and
grows or shrinks the in-flight concurrency cap (`cwnd`) on the fly. The controller stays just below
the saturation point of whatever metadata path the tool is hitting — useful on shared distributed
filesystems (Weka, Lustre, NFS, etc.) where a fixed `--ops-throttle` is hard to pick: too low and
the job takes all day, too high and the filesystem suffers.

```fish
# Adaptive throttling alone — recommended default for distributed FS.
> rcp --auto-meta-throttle src/ dst/

# Compose with a hard rate ceiling: ops-throttle is the static
# upper bound, auto-meta backs off further under transient load.
# When both are set, --ops-throttle must be >= 10 (auto-meta uses a
# fixed 100ms internal cadence, so rates below 10 ops/sec round to
# zero tokens per interval).
> rcp --auto-meta-throttle --ops-throttle=5000 src/ dst/
```

The histogram switches differ between local and remote copies. Each row describes the flag used
alone; adding a panel flag to a logging run also requests the progress display.

| Flag                             | Local copy                                                           | Remote copy                                                                                          |
| -------------------------------- | -------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `--auto-meta-throttle`           | Enable adaptive metadata throttling.                                 | Enable independent throttling in both `rcpd` processes.                                              |
| `--auto-meta-histogram`          | Enable throttling and the live distribution panel; implies progress. | Request progress, but the histogram panel is empty. Does not enable remote throttling.               |
| `--auto-meta-histogram-log PATH` | Enable throttling and write a binary log; does not imply progress.   | Enable throttling in both `rcpd` processes and write one log per host/role; does not imply progress. |

For remote diagnostics, use the log flag. With `PATH=run.hdr`, the endpoint files are
`run.rcpd-source.hdr` and `run.rcpd-destination.hdr`. The parent directory must be usable on each
endpoint host; existing log files are truncated. No master log is created, and remote histograms are
not shown in the progress display. `--auto-meta-histogram-interval` sets the snapshot cadence
(default `1s`, range `100ms`–`60s`), but does not enable collection by itself. See the
[histogram reference](docs/congestion_control.md#per-side-op-latency-histograms) for the V2 format
and remote scoping details.

**Tuning knobs** (all listed under `--help-all` on each binary): the initial / minimum / maximum
`cwnd`, the grow/shrink ratio thresholds (`alpha`, `beta`), the baseline / current percentiles used
to summarize the long and short windows, the long / short window durations, per-tick step sizes, and
the control-loop tick cadence. The defaults ship a cross-percentile signal (baseline `p10`, current
`p50`) with `alpha = 1.3` and `beta = 1.8` bracketing the typical inter-quantile spread of metadata
syscalls, and are a good starting point.

For component ownership, see [congestion/DESIGN.md](congestion/DESIGN.md). For the design rationale
(why concurrency is the lever, what `cwnd` is, the exact control law including worked ratio→action
examples, and how the controller stays robust to load it generates itself), see
[docs/congestion_control.md](docs/congestion_control.md).

## Error handling

- `rcp` tools will log non-terminal errors and continue by default
- to stop on the first error use the `--fail-early` flag. In the shared hardened and rlink
  traversals, recursively spawned async work is cancelled and dropped before the operation returns,
  and blocking work that has not started is discarded. A blocking job that already won the
  start/cancel race cannot be interrupted and may contain later filesystem operations, so process
  shutdown gives blocking workers a bounded grace period instead of waiting forever on dead storage

If `rcp` or `rlink` fails partway through a run, check the last line of the error for retry advice.
Fix the cause, then rerun the same command with the suggested flags. **`--overwrite` can replace
files that were there before the failed run.** It skips matches and recopies differing files from
the start.

By default `rcp` suggests `--overwrite --overwrite-compare=content`, which checks size first. If you
preserve file timestamps, it suggests comparing size and modification time instead, plus the full
mode, owner and group when preserved. Files with matching size and timestamps can still have
different contents. Choose `content` to check the bytes. Skipped files keep their existing metadata,
including [ACLs](docs/acls.md). The hint respects explicit comparison and skip options.

For hard links, `rlink --overwrite` skips paths that already point to the source inode. With
`--update`, `rlink` also suggests how to compare copied files using the same rules as `rcp`. `rlink`
preserves file timestamps by default. The retry keeps your `--update-compare` setting, which decides
whether to link from the source or copy from the update tree.

## Remote copy configuration

When using remote paths (`host:/path` syntax), `rcp` automatically starts `rcpd` daemons on remote
hosts via SSH.

**Requirements:**

- SSH access to remote hosts (uses your SSH config and keys)
- `rcpd` binary available on remote hosts (see **Auto-deployment** below for automatic setup)

**Auto-deployment:** Starting with v0.22.0, `rcp` can automatically deploy `rcpd` to remote hosts
using the `--auto-deploy-rcpd` flag. This eliminates the need to manually install `rcpd` on each
remote host.

```fish
# automatic deployment - no manual setup required
> rcp --auto-deploy-rcpd host1:/source host2:/dest --progress
```

When auto-deployment is enabled:

- `rcp` finds the local `rcpd` binary (same directory or PATH)
- Local `rcpd --protocol-version` probes have a two-second deadline, while remote probes use the
  configurable remote connection timeout, so a hanging candidate can fall back to deployment; local
  timeout cleanup is retained and reaped by the invocation cleanup supervisor
- Deploys it to `~/.cache/rcp/bin/rcpd-{version}` on remote hosts via SSH
- Verifies integrity using SHA-256 checksums
- Keeps the last 3 versions and cleans up older ones
- Reuses deployed binaries for subsequent operations (cached until version changes)

Remote endpoints must run Linux. Auto-deployment additionally relies on GNU/BusyBox `mv -T`; macOS
and BSD are not supported as `rcpd` hosts, whether deployment is automatic or manual.

Manual deployment is still supported and may be preferred for:

- Air-gapped environments where auto-deployment is not feasible
- Production systems with strict change control
- Situations where you want to verify the binary before deployment

**Configuration options:**

- `--remote-transport` - source↔destination transport mode: `tcp` (default, fastest), `ssh` (tunnel
  traffic over SSH without opening extra firewall ports), or `auto` (try direct TCP first, fall back
  to SSH on failure)
- `--ssh-tunnels` - parallel SSH tunnels for SSH data transport (default: the smaller of the
  effective stream count and 16). An explicit count is still bounded by the effective stream count;
  if extra tunnels can't be opened, the transfer can use as few as one. Dry runs use one tunnel for
  control only.
- `--ssh-forward-agent` - forward the local SSH agent to the destination host for 3-host SSH copies
- `--remote-direct-probe-timeout-sec` - direct-TCP probe timeout in seconds before falling back to
  SSH in `--remote-transport=auto` (default: 3)
- `--port-ranges` - restrict TCP data ports to specific ranges (e.g., "8000-8999")
- `--remote-copy-conn-timeout-sec` - remote SSH setup, tilde-expansion HOME lookup, discovery,
  version-probe, deployment-readiness/write-idle, daemon-readiness, and TCP connection timeout in
  seconds (default: 15; 60 with `--auto-deploy-rcpd`; deployment verification gets at least 60)
- `--remote-keepalive-sec` - liveness budget for remote connections in seconds, 0 disables (default:
  120); OpenSSH `ServerAlive` and `stdin` heartbeats for master↔rcpd, TCP keepalive on all
  source↔destination connections, and `TCP_USER_TIMEOUT` on the source↔destination control
  connection only

**Architecture:** The remote copy uses a three-node architecture:

- Master (`rcp`) orchestrates the copy operation
- Source `rcpd` reads files from source host
- Destination `rcpd` writes files to destination host
- Data flows directly from source to destination (not through master)

For detailed network connectivity and troubleshooting information, see `docs/remote_copy.md`.

## Security

Remote copy uses SSH to authenticate and start the daemons and to carry orchestration and tracing.
Source-to-destination encryption depends on the transport:

- **Direct TCP (default)** uses mutual TLS 1.3 with certificate fingerprint pinning for control and
  data.
- **SSH transport** uses SSH for wire encryption. Normally, the daemons mutually authenticate the
  forwarded connections without a second layer of encryption. See the
  [remote copy guide](docs/remote_copy.md#port-configuration--ssh-data-transport) for details,
  including `auto` fallback.

**Performance Option:** For isolated, trusted networks where direct TCP encryption overhead is
undesirable, use `--no-encryption`:

```fish
> rcp --no-encryption source:/path dest:/path
```

Warning: This disables both encryption and authentication on Source↔Destination TCP connections
(control and data) — not just the file-data path. The source's TCP listeners then accept connections
from anyone who can reach their ports. Master↔rcpd control and tracing continue to run inside the
authenticated SSH exec channel (no master-facing TCP listener is opened). If the data path uses SSH,
the tunnel still encrypts traffic on the wire, but the daemon peer-authentication check is disabled.

**Best Practices:**

- Use SSH key-based authentication
- Keep encryption enabled (default) for sensitive data
- Only use `--no-encryption` on isolated, trusted networks

**TOCTOU-safe mutation (`rrm`, `rchm`, `rcp`, `rlink`):**

On Linux, for default non-`-L` invocations, the mutating tools harden their directory walk against
symlink/path-swap races (fd-relative `openat`/`O_NOFOLLOW`; see the
[TOCTOU documentation](docs/tocttou.md)). `--toctou-check` prints whether a given invocation is
hardened and exits (`0` = safe), while `--require-toctou-safe` rejects non-hardened invocations and
additionally enforces a strict operand contract: operands must be absolute and lexically normal
(`realpath` output), and every operand open resolves `RESOLVE_NO_SYMLINKS` (Linux 5.6+), so a
symlink spliced into any directory component of an operand path fails closed (a symlink operand
itself is never followed). Which paths are *acceptable* remains policy — lock that down in the
`sudo` rule or wrapper.

**Set-ID suppression for privileged `rchm` (`--no-setid`):** For a privileged policy wrapper (e.g. a
`sudo` rule), add `--no-setid`. For every selected non-symlink whose type has an applicable
`--mode`, `--owner`, or `--group` rule, it guarantees that the final mode has both set-user-ID
(`04000`) and set-group-ID (`02000`) cleared. This also removes pre-existing set-ID bits, including
set-group-ID on directories, even when the requested rule does not mention them; the sticky bit
(`01000`) is unaffected. Filters and per-type rules still determine which entries are selected, and
`--no-setid` by itself is not an operation. Without the flag, `rchm` retains its normal behavior,
including preserving existing set-ID bits across ownership changes.

This is a successful-final-state guarantee, not an atomic lock against a concurrent owner changing
the mode between `rchm`'s metadata syscalls — privileged wrappers must exclude adversarial
concurrent mode mutation during ownership changes. `--no-setid` is also necessary but not sufficient
for delegating privileged `rchm`: a wrapper must constrain target paths, allowed owners/groups and
modes, pin `--require-toctou-safe`, and prevent caller-controlled file arguments. See the
[privileged-use guidance](docs/tocttou.md#set-id-suppression-under-sudo-rchm).

For detailed security architecture and threat model, see `docs/security.md`.

## Terminal output

**Log messages**

- sent to `stdout`
- by default only errors are logged
- verbosity controlled using `-v`/`-vv`/`-vvv` for INFO/DEBUG/TRACE and `-q`/`--quiet` to disable

**Progress**

- sent to `stderr` (both `ProgressBar` and `TextUpdates`)
- by default disabled
- enabled using `-p`/`--progress` with optional `--progress-type=...` override

**Summary**

- sent to `stdout`
- by default disabled
- enabled using `--summary`
- a run that fails prints it too, after its error, for the work done until then. `--quiet` hides the
  error and not the summary
- as text it lists what was done, then the wall time and the statistics of the process: CPU time,
  peak memory, context switches and page faults. After a remote copy the statistics are listed for
  the master and for the source and destination `rcpd`
- `--output-format json` prints one JSON object on a single line instead, with the same counters as
  exact numbers and nothing rounded for reading. `rcmp` prints JSON by default; the other tools
  print text

```json
{
  "bytes_copied": 12288,
  "cpu_time_kernel_ms": 4,
  "cpu_time_user_ms": 21,
  "directories_created": 2,
  "files_copied": 3,
  "involuntary_context_switches": 0,
  "major_page_faults": 0,
  "minor_page_faults": 1610,
  "peak_rss_bytes": 22618112,
  "remote": {
    "destination": { "cpu_time_user_ms": 13, "host": "host2", "peak_rss_bytes": 25157632 },
    "source": { "cpu_time_user_ms": 16, "host": "host1", "peak_rss_bytes": 22573056 }
  },
  "rm_summary": { "files_removed": 0 },
  "voluntary_context_switches": 196,
  "walltime_ms": 500
}
```

The example is abridged and wrapped for reading; keys are in alphabetical order. The counters are
those of the tool that ran (`rcp` shown here). The top-level statistics are those of the process
that prints the summary; `remote` is present only after a remote copy, and each role in it carries
the same statistics as the top level. With verbose logging on, log lines share `stdout` with the
object, which is printed last. A run that fails reports in text, as without the option: its error,
then what was done until then and the statistics.

## Filtering

All tools support pattern-based filtering with `--include` and `--exclude` flags.

### Pattern Syntax

- `*` matches anything except `/`
- `**` matches anything including `/` (crosses directories)
- `?` matches a single character (except `/`)
- `[...]` character classes (e.g., `[abc]`, `[0-9]`)
- Leading `/` anchors the pattern to the source root
- Trailing `/` matches only directories

### Precedence

- **Only `--exclude`**: include everything except matches
- **Only `--include`**: include only matches (exclude everything else)
- **Both**: excludes are checked first, then includes

### Examples

```fish
# Copy only .rs files
> rcp --include '*.rs' src/ dst/

# Copy everything except log files and the target directory
> rcp --exclude '*.log' --exclude 'target/' src/ dst/

# Copy only files in the src directory at root level
> rcp --include '/src/**' project/ backup/

# Use a filter file for complex patterns
> rcp --filter-file=filters.txt src/ dst/
```

Filter file format (`filters.txt`):

```
# Comments start with #
--include *.rs
--include Cargo.toml
--exclude target/
--exclude *.log
```

### Pattern Semantics

**Simple patterns** (like `*.txt`, `*_dir/`) apply to all files at any level, including the source
root itself.

**Anchored patterns** (starting with `/`, like `/src/**` or `/bar/*.txt`) match paths *inside* the
source, not the source root itself. This allows you to copy a directory while filtering its
contents:

```fish
# Copy project/ but only include the src subdirectory and its contents
> rcp --include '/src/**' project/ backup/
# Results in: backup/src/...

# Exclude the build directory inside the source
> rcp --exclude '/build/' project/ backup/
```

Note: `/src` matches only the `src` directory entry itself, while `/src/**` matches the directory
and all files inside it.

**Path patterns** (containing `/` but not starting with `/`, like `bar/*.txt`) match relative paths
inside the source directory.

### Dry-Run Mode

Preview what would happen without making changes:

```fish
# Show only what would be copied
> rcp --dry-run=brief --exclude '*.log' src/ dst/

# Also show skipped files
> rcp --dry-run=all --exclude '*.log' src/ dst/

# Show skipped files with the pattern that caused the skip
> rcp --dry-run=explain --exclude '*.log' src/ dst/
```

**Note:** Dry-run mode is primarily useful for previewing `--include`/`--exclude` filtering. It
bypasses `--overwrite` checks. With `--ignore-existing`, it still probes destination leaf paths to
decide what to skip, and lookup errors are reported. Plain previews can target a tree that does not
exist yet and do not require reading destination directories. They check directory overlap where
identities can be inspected; missing or inaccessible parts leave that check incomplete. With
`--delete`, a preview also needs read access to existing destination directories to report
deletions. `--progress` and `--summary` are suppressed in dry-run mode (use `-v` to still see
summary output).

### Age-based filtering (`rrm`, `rchm`)

`rrm` and `rchm` additionally support time-based entry filters: `--modified-before <DURATION>` acts
only on entries whose mtime is at least that old, and `--created-before <DURATION>` does the same on
birth time (btime). Durations use humantime syntax — note that **`M` means months and lowercase `m`
means minutes**. The filter is per-entry: it applies to each file, directory, and symlink by that
entry's *own* timestamp (directories are always traversed regardless of their own). For `rrm`
specifically, a directory is then removed only when its own timestamp is old enough *and* it ends up
empty after its children are processed — a directory left non-empty by a spared child is kept and
logged, not an error. (`rchm` changes a matching directory's mode/owner based on its own timestamp
regardless of its children.) `--created-before` is **not available on musl static builds** (btime is
unreadable there) — use `--modified-before` or a glibc build.

```fish
# remove only files not modified in the last 30 days
> rrm --modified-before 30d old-cache/

# chmod only entries older than 6 months (M = months, not minutes)
> rchm --mode g-w --modified-before 6M archive/
```

## Overwrite

`rcp` tools will not-overwrite pre-existing data unless used with the `--overwrite` flag.

Local `rcp` and `rlink` refuse destination removals that reach a known source or participating
update input. For example, `rcp --delete src/a/b src` reports an overlap instead of removing
`src/a/b`. Explicit operand roots are checked before dispatch, so a later operand is protected
before its traversal starts. These checks do not scan input trees a second time. They may report an
error after safe sibling work has completed; there is no rollback. Do not rely on these checks to
make copying over yourself through bind mounts or changing mount/rename arrangements safe.

## Delete (mirror)

`rcp --delete` makes the destination a mirror of the source: any entry under the destination with no
counterpart in the source is removed. `--delete` implies `--overwrite`, requires a single source,
and cannot be combined with `--dereference` (`-L`). `rlink --delete` works the same way for
hard-linked trees.

**Known limitation:** delete matching compares source and destination names byte-for-byte. On a
destination that folds case, normalizes Unicode, or rewrites names (for example, by stripping
trailing dots), an entry copied into or retained under a different spelling can appear extraneous
and be deleted. This can happen even when the destination starts empty. For a directory, the whole
subtree this run just populated can be removed while the run still reports success. Avoid `--delete`
on such destinations until this matching limitation is fixed; it affects both `rcp` and `rlink`.

```fish
# make dst an exact mirror of src (removing anything in dst not present in src)
> rcp --delete src dst --progress --summary
```

Excluded files are protected from pruning by default; pass `--delete-excluded` to prune them too.
`--dry-run --delete` previews pruning of existing destination entries without removing them. Preview
lines go to stdout at default verbosity. The preview skips overwrite checks, so it does not show
removals caused by replacing a same-name entry of a different type.

Keep remote source and destination trees disjoint: remote copies do not check for overlap.

Exclude-protection applies to pruning *extraneous* entries — those with no source counterpart. When
`--overwrite` (implied by `--delete`) replaces a destination entry whose source counterpart changed
type — e.g. a directory that is now a file in the source — removing the old destination entry is
part of that overwrite, not an exclude-filtered deletion.

Pruning happens incrementally. A directory is considered for pruning only after its observed subtree
has been processed without error. Other subtrees can still be pruned if one fails.

- **Local copies and `rlink`:** Before pruning a name that was not seen on the source, the tool
  checks the source again. A matching entry selected by the filter, or an error checking for one,
  prevents that removal. Normal `rlink --update` checks both the source and update directories;
  `--update-exclusive` checks only the update directory when one is present.
- **Remote copies:** The destination uses the names collected during source traversal. It does not
  check the source again before pruning.

## Permissions and ownership (`rchm`)

The `--group` and `--owner` options take a per-type DSL: a bare value applies to all entries (files,
directories, and symlinks via `lchown`); `f:`/`d:`/`l:` prefixes target one type. `--mode` uses the
same DSL but covers only files and directories (a bare value sets both) — symlink mode bits aren't
settable on Linux, so `l:` is rejected for `--mode`.

**Compatibility with `chmod`/`chown`/`chgrp`:** mode expressions are a subset of `chmod`
(`[ugoa][+-=][rwxXst]`, octal, and conditional `X`), omitting who-copy references like `g=u`.
Omitted-who clauses ignore umask (deliberate for a bulk tool). For ordinary operands `rchm` does not
dereference symlinks (like `-h`): it applies group/owner to the symlink itself via `lchown` and
never changes symlink mode bits. `mtime` is preserved; `ctime` necessarily changes (the kernel
stamps it on any metadata change) and cannot be preserved.

Directories are changed **before** their contents by default (like `chmod -R`), so `--mode d:u+rwx`
can repair an unreadable directory. Pass `--defer-dir-changes` to change directories **after** their
contents — needed when recursively removing your own read/execute permission from directories, where
the default would lock itself out.

For the hardened walk, `sudo` policies, and set-ID suppression (`--no-setid`), see
[Security](#security).

# Performance Tuning

For maximum throughput, especially with remote copies over high-speed networks, consider these
optimizations.

## System-Level Tuning (Linux)

### TCP Socket Buffers

A TCP stream can have about one socket buffer's worth of data under way per round trip, so over a
link with latency its buffers bound its speed. A Linux socket buffer gets its size in one of two
ways, and each has its own limit:

- **A program asks for a size.** The kernel grants at most `net.core.rmem_max` / `net.core.wmem_max`
  (208 KiB on stock kernels before 6.18, 4 MiB since), does not report the cut, and never changes
  that buffer again.
- **A program asks for nothing.** The kernel starts the buffer small and grows it as the connection
  needs, up to the last value of `net.ipv4.tcp_rmem` / `net.ipv4.tcp_wmem` (usually 6 MiB and 4 MiB;
  receive buffers grow to 32 MiB on recent kernels).

Asking can therefore leave a connection with less than saying nothing. For its data connections
`rcp` wants buffers of the [network profile](#network-profile)'s size, and each `rcpd` asks its
kernel for that size only where the request yields more than the kernel would reach by itself: the
source for its send buffer, the destination for its receive buffer, each from the settings of its
own host. Elsewhere the kernel sizes the buffer. Control connections never ask.

**Recommended settings**, on both hosts of a remote copy: leave the kernel's own sizing switched on
and let it grow buffers to 32 MiB.

```bash
# /etc/sysctl.d/99-rcp-perf.conf (apply with: sudo sysctl --system)
net.ipv4.tcp_moderate_rcvbuf = 1
net.ipv4.tcp_rmem = 4096 131072 33554432
net.ipv4.tcp_wmem = 4096 16384 33554432
```

Buffers still start small and grow only as far as a connection needs, for every program on the host,
and `rcp` then asks for nothing. 32 MiB is what the `datacenter` profile wants, counted the kernel's
way; for the `internet` profile the stock limits are enough. Kernels from 6.18 on already ship the
receive line. The stock limits of older kernels are often insufficient for 10+ Gbps links or for
links with more than a few milliseconds of latency.

The other way is to raise what programs may ask for. `rcp` then asks wherever that gives it a larger
buffer than the kernel's own growth would:

```bash
# Check current limits
sysctl net.core.rmem_max net.core.wmem_max \
    net.ipv4.tcp_rmem net.ipv4.tcp_wmem net.ipv4.tcp_moderate_rcvbuf

# Let programs ask for up to 16 MiB (the kernel counts a granted request double: 32 MiB buffers)
sudo sysctl -w net.core.rmem_max=16777216
sudo sysctl -w net.core.wmem_max=16777216
```

Do not switch the kernel's receive buffer growth off (`net.ipv4.tcp_moderate_rcvbuf=0`) on a host
that receives copies, unless the middle value of `net.ipv4.tcp_rmem` is large as well: that is the
size every receive buffer then keeps. With the stock values of kernels before 6.18 the kernel holds
them at 128 KiB and `rcp`'s own request gets 416 KiB, which is slow over any link with latency. The
destination `rcpd` warns about this, and `rcp` shows the warning without `-v` (see
[Check TCP Buffer Sizes](#check-tcp-buffer-sizes)).

### Open File Limits

All tools, including the remote master and daemons, attempt to raise soft `RLIMIT_NOFILE` to the
inherited hard limit before runtime and admission setup. The hard limit is unchanged. If the raise
fails, startup warns with the operating-system cause and uses the original soft limit.

Check both limits in the affected host's session:

```bash
# Check soft limit and hard ceiling
ulimit -Sn
ulimit -Hn

# Example session policy (/etc/security/limits.conf, where applied)
* soft nofile 65536
* hard nofile 65536
```

Remote `rcpd` inherits its hard limit from the SSH session. Configure that host's SSH/session policy
if it is too low; changing only the initiating shell's limit does not change the remote limit.

Local operations derive a descriptor safety ceiling from 80% of the effective soft limit, five
modeled descriptor units, and a 4096-operation cap; that ceiling is independently intersected with
`--max-files-in-flight` for each file-work pool. Normal remote copies jointly budget leaf work,
directory lifetimes, data connections, and support descriptors before readiness; dry runs retain
local metadata admission. See the
[remote resource model](docs/remote_protocol.md#78-backpressure-and-task-ownership). A higher
descriptor limit does not change the CPU-based default file-work ceiling. Recursive removal retains
directory handles outside file-work admission, so low hard ceilings or extreme trees can still
exhaust descriptors. Neither setting is a literal count of every descriptor in the process.

### Network Backlog (10+ Gbps)

For very high-speed networks, increase the kernel's packet processing capacity:

```bash
sudo sysctl -w net.core.netdev_max_backlog=16384
sudo sysctl -w net.core.netdev_budget=600
```

## Application-Level Tuning

`rcp` uses the system allocator. Each `rcpd` uses mimalloc for heap allocation. In measured remote
small-file workloads mimalloc reduced allocation overhead and improved throughput, with higher peak
resident memory than the system allocator. Account for both daemons when sizing a machine. File
concurrency, connection counts and buffer-retention controls remain useful limits on the work held
in memory; none is a hard limit on total process RSS.

### Worker Threads

Control parallelism with `--max-workers`:

```bash
# Use all CPU cores (default)
rcp --max-workers=0 /source /dest

# Limit to 4 workers (reduce I/O contention)
rcp --max-workers=4 /source /dest
```

### Remote Copy Buffer Size

For remote copies, `--remote-copy-buffer-size` sets the maximum transfer buffer and file I/O request
size (default: the [network profile](#network-profile)'s buffer size, 16 MiB for datacenter and 2
MiB for internet). The configured value must fit `usize` on the master and each daemon; otherwise
argument validation or daemon startup fails. The source's read buffer and the destination's receive
buffer use the same per-file limit, capped to the file size and the host's `isize::MAX`, with a
one-byte minimum. The source reads into one buffer and sends from it. The destination writes in
whole chunks. In a directory it created, the worker that creates a file can also write its contents
when they are already buffered with the header and fit in one chunk. Empty payloads need no buffer.
Individual disk and network operations can be shorter; this does not set TCP packet or TLS record
sizes.

These integer bounds ensure representable sizes, not available memory. There is no practical
allocation budget check: excessively large settings can exhaust memory and abort a daemon. Each
active transfer holds one buffer of up to this size on each side, so choose the size with available
memory and concurrent transfers in mind. The configured size is not a process memory bound.

```bash
# Allow up to 32 MiB per transfer buffer/file I/O request
rcp --remote-copy-buffer-size=32MiB host1:/data host2:/data

# Smaller buffers for constrained memory
rcp --remote-copy-buffer-size=4MiB host1:/data host2:/data
```

Both daemons keep their buffer per data connection between files. By default they keep up to the
smaller of the copy chunk size and the network profile's buffer size, so a profile's own copy buffer
is kept whole: 16 MiB for datacenter, 2 MiB for internet. A file whose chunk fits that limit then
costs no allocation and no initialization on either side, at the cost of memory held until the
connection closes. A kept buffer can be larger than a later file's request. Use
`--remote-copy-buffer-retention-limit` with a smaller size to reduce idle memory (`2MiB` restores
the limit of earlier releases), with a larger one to keep a copy buffer raised above the profile's
size, or with `0` to disable reuse. Chunks above the limit still use the configured I/O size with
temporary storage for each file.

The buffers a daemon keeps are bounded by the limit times its number of data connections,
`min(--max-files-in-flight, --max-connections)`. With the default limits that is 512 MiB for the
datacenter profile and 64 MiB for the internet profile at 32 connections, and 1600 MiB and 200 MiB
at 100. The bound is reached only once every connection has carried a file that large, and limits on
open files do not lower it. It counts kept buffers only: buffers in use for larger files, framing
and the allocator come on top, so it is not a bound on the daemon's memory.
[Connection reuse](docs/remote_protocol.md#75-data-connection-pooling) describes the connections
themselves.

### Network Profile

Use `--network-profile` to optimize for your network type:

```bash
# For datacenter/local networks (aggressive settings)
rcp --network-profile=datacenter host1:/data host2:/data

# For internet transfers (conservative settings)
rcp --network-profile=internet host1:/data host2:/data
```

A profile selects one buffer size: 16 MiB for `datacenter` and 2 MiB for `internet`. It is the TCP
socket buffer size `rcp` wants on its data connections, which each `rcpd` requests from its kernel
only where that yields more than the kernel's own sizing (see
[TCP Socket Buffers](#tcp-socket-buffers)). It is also the default for the
[remote copy buffer](#remote-copy-buffer-size) and for how much of that buffer each daemon keeps per
connection between files; those keep the profile's size whatever the sockets end up with.

### Concurrent Connections

Remote data streams are `min(--max-files-in-flight, --max-connections)`. `--max-connections` is a
separately configurable ceiling with a default of 100. Configured pending capacity P is the
effective stream count times `--pending-writes-multiplier`; descriptor admission can reduce source
scans W and pending work to Q. The source reports its logical file limit and stream count before the
master starts the destination with matching values. Each endpoint installs a joint leaf/directory
resource plan, then the source intersects their directory lifetime limits. See
[resource admission](docs/remote_protocol.md#78-backpressure-and-task-ownership) for the bounds.

Explicit limits are validated before remote `~` expansion. For automatic limits, the master
validates the configured connection upper bound before remote side effects, then the source resolves
and validates its actual CPU-selected capacity before it announces readiness; effective-stream and
pending capacities above Tokio's semaphore maximum are rejected. A default-visible notice names the
requested and effective values when an explicit file ceiling is reduced by the connection ceiling,
an automatic file ceiling is reduced by an explicit connection ceiling, an explicit connection
ceiling is reduced by the source file ceiling, or an explicit file limit is reduced by descriptor
safety. The ordinary automatic/default intersection remains quiet. To raise remote parallelism above
the source's CPU-derived file-work default, raise both ceilings explicitly:

```bash
# Increase for many small files on high-bandwidth links
rcp --max-files-in-flight=200 --max-connections=200 host1:/many-small-files host2:/dest

# Decrease both ceilings to reduce file work and stream resource usage
rcp --max-files-in-flight=16 --max-connections=16 host1:/data host2:/dest
```

## Diagnosing Performance Issues

### Check TCP Buffer Sizes

With `-v`, each `rcpd` logs once what it decided for its end of the data connections and the figures
behind it: the source about its send buffers, the destination about its receive buffers. For
example, on a stock kernel 6.18:

```text
TCP send buffers of data connections: requested at 16.0 MiB, which the kernel grants as 8.0 MiB,
more than the 4.0 MiB it grows them to by itself

TCP receive buffers of data connections: left to the kernel, which grows them to 32.0 MiB; a
request for 16.0 MiB would be held at 8.0 MiB
```

The sizes are as the kernel accounts them, which is twice what it grants. What a line means and what
to do about it:

| The line says                                                           | Meaning                                                  | What to do                                                   |
| ----------------------------------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------------ |
| `left to the kernel, which grows them to 32.0 MiB`                      | The kernel reaches what the profile wants                | Nothing                                                      |
| `left to the kernel, which grows them to 6.0 MiB`                       | Both limits are small; the kernel's growth is the larger | Apply the [recommended settings](#tcp-socket-buffers)        |
| `requested at 16.0 MiB, which the kernel grants as 8.0 MiB`             | A request gets more than growth would, but not all of it | Apply the [recommended settings](#tcp-socket-buffers)        |
| `left to the kernel, which keeps them at ...` or `it keeps them at ...` | The kernel does not grow receive buffers on this host    | Check the size it keeps; see the warning below               |
| `whose limits could not be found out: ...`                              | The limits are unknown, so nothing is requested          | Fix what the reason names, such as an unreadable `/proc/sys` |

Where the kernel does not grow receive buffers (`net.ipv4.tcp_moderate_rcvbuf=0`) and a data
connection is left with less than the network profile's size, the destination `rcpd` also warns.
That warning needs no `-v`: `rcp` prints it at its default verbosity, and `--quiet` hides it:

```text
TCP receive buffers of data connections do not grow on this host (net.ipv4.tcp_moderate_rcvbuf is
0) and stay at 416.0 KiB, where this network profile asks for 16.0 MiB: copies over links with
latency will be slow. Raise net.core.rmem_max, raise the middle value of net.ipv4.tcp_rmem, or set
net.ipv4.tcp_moderate_rcvbuf to 1
```

### Check for Network Issues

```bash
# Network interface drops
ip -s link show eth0 | grep -A1 RX | grep dropped

# TCP retransmissions (high values indicate network congestion)
ss -ti | grep retrans
```

## Quick Checklist

For optimal performance on high-speed networks:

1. ☐ Apply the recommended kernel TCP buffer settings on both hosts (see
   [TCP Socket Buffers](#tcp-socket-buffers))
2. ☐ Check the hard descriptor limit on each host if copying many files
3. ☐ Use `--network-profile=datacenter` for local/datacenter networks
4. ☐ Use `--progress` to monitor throughput in real-time
5. ☐ Check `-v` output to verify buffer sizes and connection setup

## filegen Performance

The `filegen` tool generates random test data, which is CPU-intensive. Unlike other rcp tools that
are typically I/O-bound, filegen's bottleneck is often the CPU generating random bytes.

**Default behavior**: `filegen` shares the common `--max-files-in-flight` default:
`max(std::thread::available_parallelism(), 4)`. This respects the CPU parallelism available to the
process (including affinity/resource constraints) while retaining enough work to cover I/O latency.

**Tuning for your workload**:

```bash
# Use the common CPU-based default - optimal for fast storage
filegen /tmp 3,2 10 1M --progress

# Increase for slow storage where I/O latency dominates
filegen /tmp 3,2 10 1M --max-files-in-flight=64 --progress
```

# Profiling

`rcp` supports several profiling and debugging options.

## Scoped Timings

Collect elapsed durations for named stages without enabling verbose logging:

```bash
rcp --timings=/tmp/timing /source /dest
rcp --timings=/tmp/timing host1:/source host2:/dest
```

Each process writes `{prefix}-{identifier}-{hostname}-{pid}-{timestamp}.timings.json` on its own
host. The parent directory must exist. Explicit timing collection also works with `--quiet`. Version
1 summaries contain the process identifier, PID, and a `scopes` array. Each scope records `name`,
`count`, `finished`, `interrupted`, and `total_seconds`, `mean_seconds`, `p50_seconds`,
`p95_seconds`, `max_seconds`. Percentiles use bounded histograms with two significant figures at
microsecond resolution; totals and maxima retain the measured duration precision.

The default scopes cover the operation, local copy, and remote source traversal, scanning,
directory-credit waits, dispatch, and drain. Add `--timings-detail` to include per-file waits,
opening, sending, receiver completion, and shared metadata operations. Detailed collection costs
more and is intended for diagnosis; collection can affect scheduling and lock contention. The
benchmark harness collects coarse summaries by default and includes stage tables in its reports; see
[benchmarking](docs/benchmarking.md).

Shared metadata scopes use `source.metadata.<operation>.<phase>` or
`destination.metadata.<operation>.<phase>`. Operations are `stat`, `read-link`, `mkdir`, `rmdir`,
`unlink`, `hard-link`, `symlink`, `chmod`, and `open-create`. These are
[congestion buckets](docs/congestion_control.md#what-counts-as-a-metadata-op), not individual
syscalls: for example, `chmod` also covers ownership, timestamps, and ACL updates, while `stat` can
include opens.

| Phase            | Measured interval                                                                  |
| ---------------- | ---------------------------------------------------------------------------------- |
| `wait_rate`      | Waiting for a metadata rate token, when the caller requests one.                   |
| `wait_admission` | Waiting for metadata concurrency admission.                                        |
| `wait_worker`    | Blocking helper only: preparing and submitting work through its start on a worker. |
| `execute`        | Running the blocking closure or awaiting the async metadata future.                |

Both metadata helpers record rate and concurrency admission. Calls that already consumed a rate
token omit `wait_rate`. Async execution includes suspension and any worker scheduling inside the
awaited API; it has no separate `wait_worker` sample. Admission samples are recorded even when the
operation can proceed immediately, so their counts represent visits to that stage.

Regular-file ownership and timestamp preservation can share a worker submission when the timestamp
operation is immediately admitted. Both retain separate rate, admission, and execution samples; the
inline timestamp has no `wait_worker` sample. If admission waits, the timestamp returns to async
code and records its own worker wait when submitted. Enabling detailed timings keeps this same path.

Cancellation while waiting for a worker interrupts `wait_worker` and produces no `execute` sample.
Once work starts, `execute` follows the worker through completion even if its async waiter is
cancelled. Cancelling an async metadata future interrupts its execution scope. A returned error
finishes the execution scope; unwinding interrupts it. These scopes measure elapsed time, not
individual syscall latency. See [scoped timings](docs/scoped_timings.md) for source traversal and
receiver scope boundaries.

Detailed collection adds work at worker startup inside the congestion probe interval. Execution
completion is recorded after the probe ends and its concurrency permit is released. Collection can
still change the latency observed by `--auto-meta-throttle`; use detail reports for diagnosis, and
measure throughput separately with detail disabled.

Durations include time suspended at an async wait. Nested and concurrent scopes overlap: their
totals are cumulative elapsed time, **not CPU time or additive command wall time**. A finished scope
reached its explicit endpoint; it does not imply the copy succeeded. Early exits and cancellation
before that endpoint count as interrupted, and both kinds contribute to duration statistics. Reports
include scopes recorded before artifact finalization. A blocking worker still stuck after the
runtime's ten-second shutdown timeout has no recorded completion or interruption and is omitted.

To add a measurement in code, use a stable name and finish it at the intended boundary:

```rust,ignore
let scan = common::timing_scope!("source.directory.scan");
// scan this directory, including any async waits
scan.finish();

// measures through return (including Err); cancellation records an interruption
let permit = common::timing_scope!(trace, "source.file.wait_open")
    .measure(acquire_permit())
    .await?;
```

These are tracing spans on the dedicated `rcp::timing` target. Logical completion is independent of
span clones and child tasks. Do not hold an entered span guard across an `.await`. Keep names
independent of paths or identifiers; aggregation is capped at 256 names, including an overflow
bucket, and does not retain individual samples.

## Chrome Tracing

Produces JSON trace files viewable in [Perfetto UI](https://ui.perfetto.dev) or `chrome://tracing`.

```bash
# Profile a local copy
rcp --chrome-trace=/tmp/trace /source /dest

# Profile a remote copy (traces produced on all hosts)
rcp --chrome-trace=/tmp/trace host1:/path host2:/path
```

Output files are named: `{prefix}-{identifier}-{hostname}-{pid}-{timestamp}.json`

Example output:

- `/tmp/trace-rcp-master-myhost-12345-2025-01-15T10-30-45Z.json`
- `/tmp/trace-rcpd-source-host1-23456-2025-01-15T10-30-46Z.json`
- `/tmp/trace-rcpd-destination-host2-34567-2025-01-15T10-30-46Z.json`

Artifact timestamps use UTC with filename-safe separators so reports can be uploaded to CI storage.

Artifact paths, Tokio-console addresses, legacy-option warnings, and explicit concurrency-clamp
warnings are emitted through the normal notice logging target. In remote mode, daemon artifact
notices are forwarded to the master over the daemon's framed SSH `stdout` stream; they never precede
the daemon's readiness record on raw stderr.

View traces by opening https://ui.perfetto.dev and dragging the JSON file into the browser.

Chrome tracing also writes `{prefix}-{identifier}-{hostname}-{pid}-{timestamp}.scopes.json` with the
elapsed timing scopes above. The existing `.json` file records span enter/exit intervals, which can
split an async operation across polls; the `.scopes.json` file records its logical elapsed lifetime,
including waits. Concurrent elapsed scopes use separate lanes, reused after completion. Use
`--timings-detail` for file, metadata, and tracker elapsed scopes. `--profile-level` does not filter
elapsed scopes; they use their own coarse/detail selection. Chrome output is disabled by `--quiet`.
Summaries and both trace files can safely use the same prefix.

## Flamegraph

Produces folded stack files convertible to SVG flamegraphs using
[inferno](https://github.com/jonhoo/inferno).

```bash
# Install Inferno for this host when working from the repository checkout
./scripts/cargo-install-host.sh inferno

# Profile and generate flamegraph data
rcp --flamegraph=/tmp/flame /source /dest

# Convert to SVG
cat /tmp/flame-*.folded | inferno-flamegraph > flamegraph.svg

# Or preserve input order from one folded file (replace with an actual output path)
inferno-flamegraph --flamechart /tmp/flame-rcp-master-myhost-12345-2025-01-15T10-30-45Z.folded > flamechart.svg
```

Output files are named: `{prefix}-{identifier}-{hostname}-{pid}-{timestamp}.folded`

`--flamechart` preserves the order emitted into the selected file instead of sorting and merging
stacks. Render each process file separately: concatenating files does not create a synchronized
cross-process timeline.

## Dial9 Flight Recorder

Record low-overhead runtime telemetry with [dial9](https://github.com/dial9-rs/dial9) across any
tool (`rcp`, `rcpd`, `rcmp`, `rlink`, `rrm`, `rchm`, `filegen`). When `--dial9-trace` is omitted, no
recorder or runtime hooks are installed.

```bash
# Record default scopes (tokio,cpu) for a local copy
rcp --dial9-trace=/var/tmp/d9 /source /dest

# Record a remote copy (each host writes its own per-process directory)
rcp --dial9-trace=/var/tmp/d9 host1:/path host2:/path

# Cap disk usage (e.g. for CI or benchmark bundles) and include tracing spans + process rusage
rcp --dial9-trace=/var/tmp/d9 \
    --dial9-trace-scope=tokio,cpu,process,tracing \
    --dial9-max-size=32MiB \
    --dial9-segment-size=8MiB \
    --dial9-cpu-frequency=99 \
    /source /dest
```

Each process creates a directory named `{prefix}-{identifier}-{hostname}-{pid}-{timestamp}`
containing rotating binary trace segments (`trace.0.bin` or symbolized `trace.0.bin.gz`). Explicit
`--dial9-trace` collection also works with `--quiet`. In remote mode, each daemon writes to its own
host and its trace location notice is printed on the master unless `--quiet` is set.

Options:

- `--dial9-trace=PREFIX` — enable recording into a per-process trace directory
- `--dial9-trace-scope=SCOPES` — comma-separated list of scopes (default: `tokio,cpu`):
  - `tokio` — Tokio poll spans, task lifecycle, worker park/unpark, queue depths, and schedule
    latency
  - `cpu` — periodic frame-pointer CPU stack sampling (`perf_event_open`, falling back automatically
    to per-thread `ctimer` when restricted) with offline symbolization and gzip compression
  - `sched` — per-worker Linux context-switch stack sampling (`perf_event_open`; requires `tokio`)
  - `process` — periodic `getrusage` process resource snapshots
  - `tracing` — bridge `rcp` `tracing` spans onto the `dial9` timeline (filtered by
    `--profile-level` on `rcp`/`rcpd`)
  - `all` — enable all scopes above
- `--dial9-max-size=SIZE` — total on-disk retention budget per process (default: `100MiB`)
- `--dial9-segment-size=SIZE` — per-segment rotation threshold (default: `min(20MiB, max-size / 4)`)
- `--dial9-cpu-frequency=HZ` — CPU sampling frequency in Hz when `cpu` is enabled (1–10000, default:
  `99`)

View recorded traces with the `dial9` CLI viewer (`cargo install --locked dial9 --features cli`):

```bash
dial9 serve --local-dir /var/tmp/d9-rcp-master-myhost-12345-2026-12-02T14-30-00Z
```

## Profile Level

Control which spans are captured in the Chrome poll trace, folded flamegraph output, and `dial9`
`tracing` scope with `--profile-level` (default: `trace`):

```bash
# Capture only info-level and above spans
rcp --chrome-trace=/tmp/trace --profile-level=info /source /dest
```

Noisy tracing targets such as Tokio are excluded. This filter does not affect elapsed timing scopes,
which use their own coarse/detail selection.

## Tokio Console

Enable [tokio-console](https://github.com/tokio-rs/console) for real-time async task inspection:

```bash
# Start rcp with tokio-console enabled
rcp --tokio-console /source /dest

# Or specify a custom port
rcp --tokio-console --tokio-console-port=6670 /source /dest

# Connect with tokio-console CLI
tokio-console http://127.0.0.1:6669
```

Trace events are retained for 60s by default. This can be modified with
`RCP_TOKIO_TRACING_CONSOLE_RETENTION_SECONDS=120`.

## Combined profiling

All profiling options can be used together:

```bash
rcp --chrome-trace=/tmp/trace --flamegraph=/tmp/flame --tokio-console /source /dest
```

# References

1. https://mpifileutils.readthedocs.io/en/v0.11.1/dsync.1.html
2. https://github.com/wtsi-ssg/pcp
3. https://mpifileutils.readthedocs.io/en/v0.11/dchmod.1.html
