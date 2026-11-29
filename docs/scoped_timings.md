# Scoped Timings: What Each Scope Measures

This is the reference for reading the files that `--timings=PREFIX` writes: which interval each
named scope covers in `rcp` and in the two `rcpd` daemons of a remote copy. How to collect timings,
the format of the files and the phases of the shared metadata scopes are in the README's
[Scoped Timings](../README.md#scoped-timings) section.

Each process aggregates its timing spans locally and writes its own `.timings.json` file on its own
host at shutdown; none of it travels over the protocol. `--timings-detail` enables per-file,
metadata, and tracker scopes; ordinary copies collect neither summaries nor elapsed timelines unless
requested. `--chrome-trace` additionally produces a separate `.scopes.json` elapsed timeline.

The capacities A and P named below are those of the remote protocol's
[resource admission](remote_protocol.md#78-backpressure-and-task-ownership).

## Source Scopes

The source scopes have these boundaries in both the hardened and dereferencing walks:

| Scope                                                                       | Measured interval                                                                                          |
| --------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `source.discovery`                                                          | Root resolution through `DiscoveryComplete` submission.                                                    |
| `source.directory.scan`                                                     | Directory opening and metadata capture through Begin admission, enumeration, dispatch, and End submission. |
| `source.directory.wait_ready`                                               | Waiting for `DirectoryReady` or rejection.                                                                 |
| `source.directory.wait_release`                                             | Reserve admission waiting for ended siblings to release peer and local lifetime ownership.                 |
| `source.directory.wait_resources`                                           | Waiting for a normal directory group or the sequential reserve.                                            |
| `source.discovery.wait_credit`                                              | Waiting for unacknowledged Begin admission.                                                                |
| `source.files.drain`                                                        | File-task and destination completion after discovery.                                                      |
| `source.file.wait_stream`, `source.file.wait_open`, `source.file.wait_iops` | Detailed waits for stream, open-file, and IOPS admission.                                                  |
| `source.file.open`, `source.file.send`                                      | Detailed data-file opening and sending.                                                                    |

When branch admission is full, `source.directory.scan` also includes sequential descendant work.

## Destination File Scopes

The destination's detailed scopes use the `destination.file` prefix: `wait_open`, `wait_rate`,
`parent`, `plan`, `wait_iops`, `create`, `receive`, `metadata`, `drain`, and `complete`. These cover
file and rate admission, parent resolution, destination classification, IOPS admission, creation,
payload reads and writes, metadata, discarded payloads, and tracker completion respectively.
Completion includes waiting for the tracker and any resulting directory finalization. Under a
directory it created, the receiver reserves the file's IOPS budget and attempts exclusive creation
directly. When a complete nonempty payload is already buffered and fits one write,
`destination.file.create_and_write_buffered` covers the combined operation. Other files use separate
`create` and `receive` scopes. Root files and files in reused directories run `plan` first. An
occupied name can add a `plan` sample and one create retry.

## Destination Manifest Scopes

The destination's coarse per-directory manifest scopes separate build admission, inventory, and
publication. `destination.manifest.wait_build` measures acquiring the manifest-build semaphore.
`destination.manifest.inventory` covers the cap check, capped enumeration, and child metadata
lookups for a reused directory, including empty fallback results. `destination.manifest.flush`
covers chunking, send-lock acquisition, all manifest chunks, and the Ready flush, including
announcements with an empty manifest. It ends after releasing the send lock, before tracker
bookkeeping or resulting directory finalization. The build permit spans announcement and any
resulting inline finalization.

## Destination Directory Scopes

`destination.directory.prepare` covers trusted root-parent resolution and directory creation or
reuse, including lockdown and metadata admission. Nonroot parent dependencies and A admission occur
outside this scope. It ends before tracker registration and Ready publication; directories rejected
because an ancestor failed have no preparation sample. Independent preparations overlap, so their
cumulative duration is not serial control-reader wall time. `destination.directory.wait_parent`
measures secured-parent dependency waits (also for symlinks), `destination.directory.wait_prepare`
measures A preparation admission, and `destination.directory.wait_job` measures control-reader
backpressure at the P owned-job limit.

`destination.directory.finalize.control`, `.announce`, and `.data` measure claimed finalization
cascades triggered by control messages, Ready publication, and data-worker completion respectively.
Each sample starts after the initial claim and includes filesystem finalization and ancestor
bookkeeping. The control receiver sends release and Done messages outside these scopes. Calls
without an eligible claim produce no sample; counts represent cascades, not directories. Scope
creation and recording run outside the tracker mutex. Control-triggered finalization occupies the
serial control reader. Preparation and announcement-triggered finalization run in owned directory
jobs; rejection-triggered finalization uses the same `.announce` origin. Directory-job and
data-triggered finalization can overlap other work.

`destination.tracker.access` measures synchronous access to the shared directory-tracker state,
including mutex acquisition and short bookkeeping. Its sample is recorded after unlocking, so timing
aggregation never holds the tracker mutex. `destination.directory.finalize.metadata` measures
applying final directory metadata; `destination.directory.finalize.prune` measures each attempt to
remove an empty traversal-only directory. A failed removal, including a nonempty directory, finishes
its prune scope and proceeds to metadata application. Prune counts are attempts, not counts of
removed directories. Each finalization attempt has its own sample, including ancestors completed by
a child. Finalization runs outside the tracker mutex in the caller that claimed it.

## Shared Metadata Scopes

Shared `source.metadata.<operation>.<phase>` and `destination.metadata.<operation>.<phase>` scopes
separate rate admission, concurrency admission, and execution; the blocking helper also records
worker queueing. Their [phase definitions](../README.md#scoped-timings) also describe cancellation
boundaries. Filesystem execution includes closure work and can overlap the higher-level file or
directory scopes.

## Process Scopes and Reading Durations

`operation` covers each process's main operation; `local.copy` covers each local copy invocation.
Interrupted scopes report their interruption. Durations include async suspension and can overlap;
they are cumulative rather than additive wall time. Compare scan and wait scopes with the elapsed
timeline when assessing concurrency.
