# TLA+ Protocol Specifications

This directory holds formal TLA+ specifications and trace validators for `rcp`'s remote copy
protocol, defined in [docs/remote_protocol.md](../../docs/remote_protocol.md).

## Reading TLA+ in This Directory

If you have not read TLA+ before, every file here follows four simple ideas:

- **State variables and primed next-state values (`x'`).** A TLA+ module declares state variables
  (`VARIABLES ...`), an initial-state predicate (`Init`), and a next-state relation (`Next`) made of
  disjunctive actions (`A \/ B \/ ...`). Inside an action, `x` is the value before the step and `x'`
  is the value after it; `UNCHANGED <<y, z>>` keeps the listed variables identical.
- **Safety invariants vs. liveness properties.** A **safety invariant** (`INVARIANT` in a `.cfg`
  file) must hold in every reachable state — "nothing bad ever happens" (for example, credit counts
  never exceed limits, and master never reports success after a daemon failure). A **liveness
  property** (`PROPERTY`, written with `<>`, meaning "eventually") asserts that something good
  happens in every fair infinite behavior — here `<>Terminated`, meaning neither endpoint hangs and
  no daemon or tunnel is left orphaned.
- **Exhaustive state exploration with TLC.** TLC is the explicit-state model checker. Given a
  specification (`Spec == Init /\ [][Next]_vars /\ WF_vars(ProgressNext)`) and a finite `.cfg`
  instantiation, TLC enumerates *every* reachable interleaving of messages, timeouts, and faults,
  checking every safety invariant on every state and every liveness property on every cycle.
- **Module roles.** Each protocol has a model, finite configurations and a wire trace validator:
  - `*.tla` — the protocol specification itself (states, actions, invariants, liveness).
  - `*MC.tla` and `*MC.cfg` (or `RemoteSession.cfg`) — finite model-checking instances that bind
    `CONSTANT` parameters (directory trees, credit limits, modes) for exhaustive TLC exploration.
  - `*Trace.tla` — a trace validator that imports the protocol spec, binds `Trace` to a recorded
    JSON execution trace from Rust tests, advances a cursor `pc` one event at a time, and runs TLC
    with `CHECK_DEADLOCK TRUE`. Because TLC treats any state with no enabled next action as a
    deadlock, any event that violates an action guard, any invariant violation, or any trace that
    ends before `Terminated` deadlocks TLC and fails the check.

## What Is Modeled

Two specifications split the protocol along its natural architectural seam:

1. **`remote-session/RemoteSession.tla`** — 3-host session orchestration
   (`Master <-> Source rcpd <-> Destination rcpd`, implemented in `rcp/src/master_session.rs` and
   `rcp/src/daemon_session.rs`):
   - Sequential daemon bootstrap (`RCP_READY`, `RCP_ERROR`, policy validation, and unwinding source
     when destination bootstrap fails).
   - Handshake ordering (`MasterHello::Source` -> `SourceMasterHello` -> optional startup SSH
     tunnels -> `MasterHello::Destination`).
   - Master-managed `--remote-transport=auto` SSH fallback (`DirectConnectFailed` -> `open_tunnels`
     -> `SshFallbackEndpoints`), including cancelling in-flight tunnel setup if either daemon ends.
   - Dual-daemon result settlement and the `peer_connected`-gated wait policy (full wait after
     `Success` or post-connect `Failure`; bounded grace cutoff only after pre-connect `Failure` or a
     lost control channel).
   - Post-copy daemon exit-status checks (a non-zero daemon exit fails an otherwise successful
     copy).
   - Master crashes, daemon crashes, and SSH control-link partitions unwinding active daemons and
     tunnels without orphans or leaks.
2. **`remote-transfer/RemoteTransfer.tla`** — `Source <-> Destination` transfer, directory-lifetime
   admission, completion, and fatal teardown (implemented in `rcp/src/source/discovery.rs`,
   `rcp/src/source/discovery/resources.rs`, `rcp/src/destination.rs`,
   `rcp/src/destination/resources.rs`, and `rcp/src/directory_tracker.rs`):
   - Negotiated `DirectoryLimits { normal, reserve }` and split-credit lifetime accounting across
     both endpoints. Source credit reuse requires `DirectoryEnd`, `DirectoryReleased` and closure of
     the last local directory descriptor. Wire-only histories can infer that closure after child
     dispatch or a skip. Source ownership histories observe it directly and require the permit to
     return before its capacity is reused. The destination retires a lifetime after both
     `DirectoryEnd` and flushed `DirectoryReleased`.
   - Depth-first scanning within the reserve lane. A reserved directory finishes scanning its
     children before its own `DirectoryEnd`. An ended sibling can still hold credit while the next
     sibling starts.
   - Directory creation, announcement and finalization. A child can be admitted while its parent
     prepares. Publishing the parent's held descriptor permits child creation and manifests even
     before the parent's `DirectoryReady`. A published directory cannot subsequently reject.
   - A finalizer claims an announced, sealed directory whose child count is exact. Its commit
     settles the parent slot. Metadata failure can be collected and committed. Fatal failure or
     cancellation of the claim leaves its slot outstanding. Other directories can progress during
     metadata work.
   - Leaf outcomes (`File`, `Symlink`, `FileSkipped`, `FileUnchanged`), on-demand content-hash
     exchanges (`ContentHashRequest` / `ContentHashResponse`, including root files), collect-errors
     vs. `--fail-early`, dry-run preview (`DryRunReady -> DiscoveryComplete -> DestinationDone`),
     and fatal short-data teardown closing control without `DestinationDone`.
   - The source can receive `DestinationDone` while admitted file jobs are still running. Normal
     shutdown waits for every job. A late sender failure survives teardown and the destination can
     still succeed.
   - For successful regular-file copies, a bounded scanner can fill its file-job slots while workers
     wait for their parent's Ready or a data stream. File jobs and unanswered directory Begins each
     have their own limit of Q. A worker holds its file slot until it returns and can give back its
     stream earlier. With one scanner and one connected stream, the source control reader and
     destination can keep making progress while discovery is blocked.

Low-level mechanics — TLS cryptography, OS socket options, filesystem TOCTOU hardening (see
[docs/tocttou.md](../../docs/tocttou.md)), and in-process semaphore lock ordering — are
intentionally excluded; those belong to Rust, Turmoil, FUSE, and Docker tests.

## Design Decisions

### Two Separate Specs Instead of One Monolith

Combining 3-host orchestration and per-directory transfer accounting into one TLA+ state machine
would multiply their state spaces together and force coarse abstractions that hide real bugs. Across
the `Master <-> rcpd` boundary, master only observes coarse lifecycle frames (`SourceMasterHello`,
`DirectConnectFailed`, `RcpdResult`) and process exits; inside `"connected"`, `Source` and
`Destination` run the transfer protocol independently. Splitting along that seam lets TLC
exhaustively explore every reachable state of both protocols quickly on standard CI runners.

### Fairness Only on `ProgressNext`, Never on `FaultNext`

Both specs partition transitions into `ProgressNext` (normal protocol steps, error handling, and
watchdog unwinding) and `FaultNext` (crashes, link partitions, short-data truncation, and fatal
aborts), and attach weak fairness strictly to `ProgressNext`:

```tla
Spec == Init /\ [][Next]_vars /\ WF_vars(ProgressNext)
```

Putting fairness on all of `Next` would allow TLC to satisfy liveness (`EventualTermination`) by
invoking a crash or link break whenever the protocol wedged. Fairness on `ProgressNext` alone forces
every reachable state — including states reached after arbitrary injected faults — to terminate
through legitimate protocol recovery without relying on another fault to rescue it.

### Focused Model-Checking Configurations for `RemoteTransfer`

Rather than running one large topology that overflows memory or requires random simulation,
`RemoteTransferMC.tla` is checked exhaustively under focused small configurations, each targeting a
specific protocol dimension:

- `DryRunMC.cfg` — dry-run preview protocol (`DryRunReady -> DiscoveryComplete -> DestinationDone`).
- `RootRejectMC.cfg` — root rejection, cascading subtree settlement and manifest publication in the
  same search.
- `ReserveDepthMC.cfg` — deep chain exceeding `ReserveLimit`, exercising `ReservedDepthExhausted`
  and parent settlement via `FileSkipped`.
- `ReserveLaneMC.cfg` — tight credits (`NormalLimit = 2`, `ReserveLimit = 2`) on a 4-level chain
  (`root -> d1 -> d1a -> d1b`) forcing multi-depth reserve-lane entry.
- `ReserveBranchMC.cfg` — reserved siblings scan in sequence while their credit lifetimes can
  overlap.
- `SiblingTeardownMC.cfg` — sibling directories with files and fatal short-data teardown.
- `SourceJobsMC.cfg` — two regular files in one directory, including a late failure while a sibling
  is still running.
- `BoundedReadyMC.cfg` and `BoundedStreamMC.cfg` — three regular files at the bottom of a four-level
  tree. One or two file-job slots share one stream. Both configurations enter the reserve lane and
  require both endpoints to succeed under weak fairness when Ready delivery and I/O can progress.
- `DirectoryCreditMC.cfg` and `DirectoryCreditPathMC.cfg` — two siblings share the last slot in a
  two-credit reserve lane. Both owners of the first credit can release in either order. A hardened
  file job pins its parent. With `--dereference`, the next sibling can use the returned credit while
  the earlier file job is still running.
- `TransferOutcomesMC.cfg` — files, symlinks, reused-directory manifests, on-demand content-hash
  checks (`ContentHashRequest` / `ContentHashResponse`), `FileUnchanged`, `FileSkipped`, and
  recoverable errors in collect-errors mode.
- `ContentHashRootMC.cfg` — single root file with `ContentHashRequest` / `ContentHashResponse`
  settling via root `FileUnchanged` or data transfer.
- `FileAccountingMC.cfg` — fully written regular files can finish in any order. A metadata or close
  failure makes the copy fail. Each successful close contributes one file and its logical size to
  the reported totals, including when metadata preservation failed.
- `FailEarlyMC.cfg` — `--fail-early` abort semantics across recoverable errors, silent skips
  (`--ignore-existing`), and transport faults.

### Focused Model-Checking Configurations for `RemoteDelete`

`RemoteDeleteMC.tla` exhaustively checks the destination `--delete` safety and liveness model
(`RemoteDelete.tla`) across three focused topologies:

- `RemoteDeleteMC.cfg` — mixed reused and newly-created directories (`keep_if_empty` true and
  false), `DirectoryExtraKeepNames`, late child `DirectoryBegin` after parent `DirectoryEnd`,
  pre-`Begin` `ChildDirSkipped`, late leaf outcomes, rejections (including wire-racing
  `delete_authorized = TRUE`), and collect-errors teardown.
- `RemoteDeleteFailEarlyMC.cfg` — `--fail-early` abort semantics across leaf, preparation, prune,
  and metadata failures while already-claimed sibling finalizers finish concurrently.
- `RemoteDeleteChainMC.cfg` — three-level chain (`root -> mid -> leaf`) with a fresh intermediate
  directory propagating grandchild errors up to a reused root.

### Replaying Rust Workloads

Formal specifications go stale quickly if they are checked only in isolation from the code. To keep
both specs coupled to `rcp` in CI, test-only stream taps (`rcp/tests/support/tla_trace.rs`) wrap the
simulated transport streams in the following tests.

- `rcp/tests/turmoil_three_host.rs` — emits `RemoteSession` JSON traces across 3-host scenarios
  (bootstrap faults, auto-fallback cancellations, watchdogs, and multi-edge chaos sweeps).
- `rcp/tests/turmoil_protocol.rs` — emits `RemoteTransfer` JSON traces across full-tree copy,
  depth-first reserve scans with overlapping lifetimes, overwrite manifests and `FileUnchanged`,
  on-demand `ContentHashRequest` / `ContentHashResponse` for both directories and single root files,
  rejected directory subtrees, reserve-depth exhaustion in collect-errors and `--fail-early` modes,
  dry-run preview, mid-transfer partition, a drained payload with a local write failure, and
  short-data teardown.
- `rcp/src/source/discovery/tests/trace_teardown.rs` — emits `RemoteTransfer` JSON traces for both
  the gated loopback and Turmoil short-data teardown conformance tests.

When `RCP_TLA_TRACE_DIR` is set, those tests decode the real `bitcode`-framed protocol messages on
the wire and write JSON traces, which `rcp/spec/check.py validate-traces` checks against
`RemoteSessionTrace.tla` or `RemoteTransferTrace.tla` with `CHECK_DEADLOCK TRUE` and every safety
invariant enabled. Any illegal wire ordering, credit overflow, premature release, leaked tunnel, or
incomplete termination deadlocks TLC and fails CI.

Tracker replay requires the destination's internal transitions to agree with the model independently
of its wire replies. Each required copy workload must produce a passing trace.

Bounded admission replay checks the same history against the wire protocol and the source's file and
stream ownership. The required histories must reach a state in a reserved directory where the
scanner is waiting for a file slot while workers are waiting for Ready or a held stream. These
checks assume a preconnected stream pool.

Directory ownership histories also record when the source acquires a normal or reserve slot, closes
its last local descriptor, receives the peer release and returns the permit. The source charges its
own negotiated limits from acquisition, which can precede the wire Begin. A waiting sibling may
reuse capacity only after the permit returns. Receiving `DestinationDone` can precede that return
when a file job still holds the directory open.

Some facts require observations at different boundaries:

- Asynchronous wire delay between source and destination means a destination-side wire observer
  cannot enforce simultaneous normal-slot saturation at the instant source enters the reserve lane;
  strict saturation is checked exhaustively in `RemoteTransfer`, while wire traces still enforce all
  credit bounds, reserve exclusivity, and reserve ancestor invariants.
- The master/daemon stdio tap does not observe `DestinationDone` on the peer link.
  `SourceSuccessRequiresDestDone` is checked exhaustively in `RemoteSession` and directly on the
  plaintext transfer wire in `RemoteTransferTrace`.
- A decoded regular-file header creates an obligation. Reading all its bytes is a separate event. A
  symlink frame likewise records receipt before its local outcome is known. Replay can infer
  settlement from the subsequent release or `DestinationDone`. A destination error can identify a
  particular file or report only the aggregate result. In the latter case, replay checks whether the
  observed operations permit a collected error. A path with an explicit successful outcome cannot
  explain that error.

### Negative Trace Regression Tests (`test_check.py`)

A trace validator that silently skips or repairs broken events offers false confidence.
`rcp/spec/test_check.py` runs TLC against valid traces and deliberately corrupted traces — covering
reversed handshakes, premature grace cutoff, false master success after a non-zero daemon exit,
normal credit overflow, a `Normal` directory inside a reserved subtree, file data before
`DirectoryReady`, manifest chunks after `DirectoryReady`, interleaved replies during a manifest
burst, release before `DirectoryEnd`, under-counted and over-counted `DirectoryEnd`, late children
after parent finalization, `DestinationDone` after short data or with an unsettled file header,
overlapping reserve scans, and parent counts advanced by a claim. Positive controls include file
settlement after discovery and child publication before the parent's Ready.

## Checked Safety Invariants and Liveness Properties

### `RemoteSession`

| Property                         | What it guarantees                                                                                                                                            |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TypeOK`                         | All state variables remain within their valid domains.                                                                                                        |
| `HandshakeOrder`                 | `MasterHello::Source` follows both daemons becoming ready; `MasterHello::Destination` follows `SourceMasterHello` (and startup tunnels in `master_ssh` mode). |
| `NoDestAfterSourceBootstrapFail` | Destination is never spawned if source fails bootstrap.                                                                                                       |
| `FallbackOnlyInAutoMaster`       | Master-managed SSH fallback happens only in `auto_master` mode.                                                                                               |
| `NoFalseSuccess`                 | Master reports success only if both daemons connected, `DestinationDone` ran, both reported `Success`, and both exited cleanly.                               |
| `SourceSuccessRequiresDestDone`  | Source reports `Success` only after peers connected and `DestinationDone` ran.                                                                                |
| `NoPrematureGraceCutoff`         | `Success` and post-connect `Failure` never abandon the peer on the pre-connect grace timer.                                                                   |
| `NoResourceLeaksOnMasterFinish`  | When master finishes (`done_ok` or `done_err`), tunnels and daemon stdin pipes are closed and every spawned daemon has exited.                                |
| `EventualTermination`            | Under weak fairness of `ProgressNext`, every execution reaches `Terminated` (no hangs or orphan daemons).                                                     |

### `RemoteTransfer`

| Property                  | What it guarantees                                                                                                                                                                               |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `TypeOK`                  | All state variables remain within their valid domains.                                                                                                                                           |
| `CreditBounds`            | Held and active directory lifetimes never exceed `NormalLimit` or `ReserveLimit` on either endpoint.                                                                                             |
| `ReserveLaneExclusivity`  | Active reserve scans form one ancestry chain. The reserved subtree contains every active reserved lifetime and excludes normal lifetimes.                                                        |
| `ManifestPrecedesReady`   | A secured child has a secured parent. Manifest chunks follow publication and stay contiguous until Ready.                                                                                        |
| `NoPrematureFinalization` | A claim requires Ready, End and exact counts. A claimed directory still owes its parent and retains its lifetime.                                                                                |
| `BoundedChildAccounting`  | An accepted parent's counter equals the number of distinct settled direct children, including completed leaves and committed or rejected directories.                                            |
| `ReleaseOrdering`         | `DirectoryReleased` is sent only after an accepted directory is finalized or a rejected directory has sent `DirectorySkipped`.                                                                   |
| `DoneSoundness`           | Done requires discovery, a terminal root, retired lifetimes, no pending `ContentHashRequest`, and a terminal receiver outcome for each observed regular-file header. Fatal faults preclude Done. |
| `SourceJobDrain`          | Normal source close requires Done and every job to return. A job failure is fatal. A terminal source has drained or cancelled all admitted jobs.                                                 |
| `NoFalseSourceSuccess`    | Source reports `ok` only after receiving `DestinationDone` with no fatal abort or collected errors.                                                                                              |
| `EventualTermination`     | Under weak fairness of `ProgressNext`, both endpoints always reach terminal outcomes.                                                                                                            |

## Diagnosing a TLC Failure

When TLC fails, it prints a numbered state trace (`State 1: <Initial predicate>`, `State 2: ...`)
ending at the failing state:

- **Model check (`just tla-models`) invariant violation:** the last state broke the named
  `INVARIANT`. Read the preceding action names to see the exact interleaving of messages or faults
  that reached it.
- **Model check liveness violation (`Temporal properties were violated`):** TLC prints a state trace
  followed by `Back to state N` or `Stuttering`, showing an execution loop or stuck state where
  `Terminated` was never reached despite `ProgressNext` staying enabled.
- **Trace validation (`just tla-traces`) deadlock (`Deadlock reached`):** check `pc` in the last
  printed state:
  - If `pc < Len(Trace)`, inspect `Trace[pc + 1]`. Its operation or a prerequisite could not run.
  - If `pc = Len(Trace)`, all events ran and the trace ended before the required terminal state.

## Running Locally and in CI

`nix develop` provides headless `tlc` (TLA+ Tools 1.8.0) on `PATH`.

```bash
# Exhaustive model checking across all configurations
just tla-models

# Positive and negative trace-validator unit tests
just tla-unit-test

# Model checks plus trace-validator unit tests (no Rust build)
just tla-check

# Run Rust/Turmoil tests emitting wire traces and validate every trace with TLC
just tla-traces

# Run the models, validator tests and Rust/Turmoil traces
just tla

# Replay remote-copy summaries against observed filesystem faults (requires FUSE)
just tla-fuse-traces
```

Without Nix, pass a local `tla2tools.jar` via `RCP_TLC_JAR=/path/to/tla2tools.jar` (or `--tlc-jar`)
or a `tlc` wrapper via `RCP_TLC_BIN` / `--tlc-bin`.

In CI, `.depot/actions/setup-tlc` installs the pinned TLA+ Tools 1.8.0 JAR (SHA-256 verified):

- `just tla-check` runs in `lint-and-docs` (`.github/workflows/validate.yml`) and `lint`
  (`.depot/workflows/ci.yml`).
- `just tla-traces` runs in `test-musl-debug` (`.github/workflows/validate.yml`) and `test`
  (`.depot/workflows/ci.yml`), reusing the compiled debug test binaries.
- `just tla-fuse-traces` runs in GitHub's `test-musl-debug` job, where the FUSE device is available.

## Keeping Specifications Current

When modifying the remote protocol:

1. Check [docs/remote_protocol.md](../../docs/remote_protocol.md) first — update it only if a
   design-level promise changes.
2. Update the matching `.tla` model (and `*Trace.tla` / `tla_trace.rs` if a new wire message or
   outcome is added) in the same PR.
3. Update the tracker workloads and their replay together when an internal transition changes.
4. Run `just tla` to verify exhaustive models, trace regressions and the Rust workloads.
