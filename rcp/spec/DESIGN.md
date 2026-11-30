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
- **Module roles.** Each protocol uses three complementary modules:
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
     both endpoints (`DirectoryReady`/`DirectorySkipped` do not free credits; source reuses credit
     only after `DirectoryEnd`, local file-job completion, and `DirectoryReleased`; destination
     retires a lifetime only after both `DirectoryEnd` and flushed `DirectoryReleased`).
   - Single pipelined reserve lane exclusivity (no `Normal` directory inside an active reserved
     subtree; reserved children require an unended reserved parent; reserved root persists until
     every reserved lifetime retires).
   - Directory completion gate (manifest chunks contiguous before `DirectoryReady`, with no
     interleaved destination replies; `DirectoryEnd` may precede `DirectoryReady` and file data;
     finalization requires `DirectoryReady`, `DirectoryEnd`, and `completed == expected`; rejected
     subtrees settle their accepted parent once and still require `DirectoryEnd`).
   - Leaf outcomes (`File`, `Symlink`, `FileSkipped`, `FileUnchanged`), collect-errors vs.
     `--fail-early`, dry-run preview (`DryRunReady -> DiscoveryComplete -> DestinationDone`), and
     fatal short-data teardown closing control without `DestinationDone`.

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
- `RootRejectMC.cfg` — root directory rejection and cascading subtree settlement.
- `ReserveDepthMC.cfg` — deep chain exceeding `ReserveLimit`, exercising `ReservedDepthExhausted`
  and parent settlement via `FileSkipped`.
- `ReserveLaneMC.cfg` — tight credits (`NormalLimit = 2`, `ReserveLimit = 2`) on a 4-level chain
  (`root -> d1 -> d1a -> d1b`) forcing multi-depth reserve-lane entry, FIFO child ordering, and
  exclusivity across siblings and nested children.
- `SiblingTeardownMC.cfg` — sibling directories with files and fatal short-data teardown.
- `TransferOutcomesMC.cfg` — files, symlinks, reused-directory manifests, `FileUnchanged`,
  `FileSkipped`, and recoverable errors in collect-errors mode.
- `FailEarlyMC.cfg` — `--fail-early` abort semantics across recoverable errors, silent skips
  (`--ignore-existing`), and transport faults.

### Wire-Boundary Trace Validation Without Production Code Changes

Formal specifications go stale quickly if they are checked only in isolation from the code. To keep
both specs coupled to `rcp` in CI without adding instrumentation to production binaries, test-only
stream taps (`rcp/tests/support/tla_trace.rs`) wrap the simulated transport streams inside:

- `rcp/tests/turmoil_three_host.rs` — emits `RemoteSession` JSON traces across 3-host scenarios
  (bootstrap faults, auto-fallback cancellations, watchdogs, and multi-edge chaos sweeps).
- `rcp/tests/turmoil_protocol.rs` — emits `RemoteTransfer` JSON traces across full-tree copy,
  tight-credit (`S=45, F=1, E=1 => N=2, R=2`) real reserve-lane admission, overwrite manifests and
  `FileUnchanged`, rejected directory subtrees, reserve-depth exhaustion in collect-errors and
  `--fail-early` modes, dry-run preview, mid-transfer partition, and short-data teardown.
- `rcp/src/source/discovery/tests/trace_teardown.rs` — emits `RemoteTransfer` JSON traces for both
  the gated loopback and Turmoil short-data teardown conformance tests.

When `RCP_TLA_TRACE_DIR` is set, those tests decode the real `bitcode`-framed protocol messages on
the wire and write JSON traces. `rcp/spec/check.py validate-traces` compiles each trace into a
concrete TLA+ constant and runs TLC on `RemoteSessionTrace.tla` or `RemoteTransferTrace.tla` with
`CHECK_DEADLOCK TRUE` and every safety invariant enabled. Any illegal wire ordering, credit
overflow, premature release, leaked tunnel, or incomplete termination deadlocks TLC and fails CI.

Trace validation observes frames at the destination wire boundary (for `RemoteTransfer`) and the
master/daemon stdio streams (for `RemoteSession`). Unobserved peer-internal transitions (such as
source acquiring credit before destination reads `DirectoryBegin`, or destination finalizing a
ready, complete descendant before flushing `DirectoryReleased`) are stepped deterministically only
when every precondition of the underlying spec action holds. This wire-boundary view has three
deliberate scope boundaries:

- In `RemoteTransferTrace`, `StrictReserveEntry` is set to `FALSE` (vs. `TRUE` during exhaustive
  model checking) because asynchronous wire delay allows source to enter the reserve lane right as
  destination releases a normal slot; all credit bounds, reserve exclusivity, and reserve ancestor
  invariants remain strictly enforced.
- In `RemoteSessionTrace`, `turmoil_three_host` encrypts the source-to-destination connection with
  mTLS, so the master/daemon stdio tap does not inspect `DestinationDone` directly on that wire;
  `RemoteSessionTrace` checks `SourceSuccessRequiresDestDone` via the exhaustive `RemoteSession`
  model, while `RemoteTransferTrace` checks `DestinationDone` directly on the plaintext transfer
  wire.
- In `RemoteTransferTrace`, destination-local recoverable write errors after a full file stream is
  read do not carry a separate wire error frame; `RemoteTransfer` models both collect-errors and
  `--fail-early` write errors exhaustively, while wire traces observe recoverable errors through
  `DirectorySkipped`, `FileSkipped`, and final endpoint outcomes.

### Negative Trace Regression Tests (`test_check.py`)

A trace validator that silently skips or repairs broken events offers false confidence.
`rcp/spec/test_check.py` runs TLC against valid traces and deliberately corrupted traces — covering
reversed handshakes, premature grace cutoff, false master success after a non-zero daemon exit,
normal credit overflow, a `Normal` directory inside a reserved subtree, file data before
`DirectoryReady`, manifest chunks after `DirectoryReady`, interleaved replies during a manifest
burst, release before `DirectoryEnd`, under-counted and over-counted `DirectoryEnd`, late children
after parent finalization, `DestinationDone` after short data, and source success without
`DestinationDone` — and asserts TLC rejects every corrupted trace.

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

| Property                  | What it guarantees                                                                                                                                             |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TypeOK`                  | All state variables remain within their valid domains.                                                                                                         |
| `CreditBounds`            | Held and active directory lifetimes never exceed `NormalLimit` or `ReserveLimit` on either endpoint.                                                           |
| `ReserveLaneExclusivity`  | While any reserved lifetime is active, `dstReservedRoot` is set, no `Normal` directory lives under it, and every active `Reserve` directory descends from it.  |
| `ManifestPrecedesReady`   | Manifest chunks never appear for a rejected or skipped directory, only before `DirectoryReady`, and stay contiguous until closed by `DirectoryReady`.          |
| `NoPrematureFinalization` | No directory finalizes until `DirectoryReady`, `DirectoryEnd`, and `completed == expected` all hold.                                                           |
| `BoundedChildAccounting`  | Completed children never exceed `DirectoryEnd`'s count, finalized parents accept no new children, and a child settles its parent only when accepted.           |
| `ReleaseOrdering`         | `DirectoryReleased` is sent only after an accepted directory is finalized or a rejected directory has sent `DirectorySkipped`.                                 |
| `DoneSoundness`           | `DestinationDone` is never sent after a fatal fault (including short data), before `DiscoveryComplete`, or while any lifetime or root item remains incomplete. |
| `NoFalseSourceSuccess`    | Source reports `ok` only after receiving `DestinationDone` with no fatal abort or collected errors.                                                            |
| `EventualTermination`     | Under weak fairness of `ProgressNext`, both endpoints always reach terminal outcomes.                                                                          |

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
  - If `pc <= Len(Trace)`, the event `Trace[pc]` did not satisfy any enabled spec action (either a
    real protocol regression in `rcp`, or a legitimate protocol change whose `.tla` model needs to
    be updated alongside the code).
  - If `pc = Len(Trace) + 1`, every recorded wire event was valid, but the run ended without
    satisfying `Terminated` (for example, a missing daemon exit, unclosed tunnel, or incomplete
    directory lifetime).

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

# Run all TLA+ suites
just tla
```

Without Nix, pass a local `tla2tools.jar` via `RCP_TLC_JAR=/path/to/tla2tools.jar` (or `--tlc-jar`)
or a `tlc` wrapper via `RCP_TLC_BIN` / `--tlc-bin`.

In CI, `.depot/actions/setup-tlc` installs the pinned TLA+ Tools 1.8.0 JAR (SHA-256 verified):

- `just tla-check` runs in `lint-and-docs` (`.github/workflows/validate.yml`) and `lint`
  (`.depot/workflows/ci.yml`).
- `just tla-traces` runs in `test-musl-debug` (`.github/workflows/validate.yml`) and `test`
  (`.depot/workflows/ci.yml`), reusing the compiled debug test binaries.

## Keeping Specifications Current

When modifying the remote protocol:

1. Check [docs/remote_protocol.md](../../docs/remote_protocol.md) first — update it only if a
   design-level promise changes.
2. Update the matching `.tla` model (and `*Trace.tla` / `tla_trace.rs` if a new wire message or
   outcome is added) in the same PR.
3. Run `just tla` to verify exhaustive models, negative trace tests, and real Rust wire traces.
