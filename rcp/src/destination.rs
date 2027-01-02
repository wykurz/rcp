//! The destination side of a remote copy: it receives what the source sends and writes it.
//!
//! [`run_destination`] connects to the source, with one control connection and a pool of data
//! connections, directly or through SSH tunnels. It then runs two things side by side until both
//! have ended:
//!
//! - The control receiver reads the source's messages: directories, symlinks, files that were
//!   skipped or are unchanged, on-demand `ContentHashRequest` checks (run concurrently in
//!   `hash_jobs` under `OpenFile` admission and answered with `ContentHashResponse`), and the end
//!   of discovery. It creates the directories and symlinks, answers each directory with
//!   `DirectoryReady` (including `manifest_complete`) or `DirectorySkipped`, hands directory
//!   capacity back to the source, and sends `DestinationDone` only after all directory releases
//!   and `hash_jobs` have finished.
//! - The data workers each hold one connection of the pool and write the files that arrive on it.
//!
//! Both report to the directory tracker, which knows which directories still wait for entries and
//! so when the transfer is complete. One shutdown handle is shared by all of them: the part that
//! fails cancels it, and every wait in the other parts ends.
//!
//! How a transfer ends:
//!
//! - Neither of the two is dropped when the other ends, because a file half received would be lost
//!   and its error replaced by a symptom of the teardown. Whichever ends first cancels the shared
//!   handle and closes the control send stream, which tells the source to stop, and the other is
//!   driven to its end.
//! - The transfer has succeeded only if the tracker saw everything it expected and
//!   `DestinationDone` was sent. Otherwise a control message that could not be decoded or applied
//!   is reported first, then an error collected while copying, then the cause of the incomplete
//!   transfer. An error that only the teardown caused is not reported after a success.

use anyhow::Context;
use common::safedir::{Dir, RemovalSnapshot};
use futures::{FutureExt, StreamExt};
use std::ffi::OsStr;
use std::sync::Arc;
use tracing::{Instrument, instrument};

use super::directory_tracker;
use crate::receiver_shutdown::ReceiverShutdown;

#[cfg(test)]
mod file_tests;
mod resources;
#[cfg(test)]
mod testutils;

fn progress() -> common::ProgressRef {
    common::current_progress()
}

struct FileDestination<'a> {
    parent: Arc<Dir>,
    name: &'a OsStr,
    parent_was_created: bool,
}

impl<'a> FileDestination<'a> {
    fn in_existing_parent(parent: Arc<Dir>, name: &'a OsStr) -> Self {
        Self {
            parent,
            name,
            parent_was_created: false,
        }
    }
}

fn destination_child_name(dst: &std::path::Path) -> anyhow::Result<&OsStr> {
    dst.file_name()
        .with_context(|| format!("destination {dst:?} has no file name"))
}

fn destination_parent_and_name(
    dst: &std::path::Path,
) -> anyhow::Result<(&std::path::Path, &OsStr)> {
    let parent = dst
        .parent()
        .with_context(|| format!("destination {dst:?} has no parent directory"))?;
    Ok((parent, destination_child_name(dst)?))
}

/// Open the trusted parent of the user-specified root and retain it for root directory cleanup.
async fn resolve_root_destination<'a>(
    tracker: &directory_tracker::SharedDirectoryTracker,
    dst: &'a std::path::Path,
) -> anyhow::Result<(Arc<Dir>, &'a OsStr)> {
    let (parent_path, name) = destination_parent_and_name(dst)?;
    if let Some(parent) = tracker.with_state(|state| state.root_parent_dir()) {
        return Ok((parent, name));
    }
    // the trusted parent prefix may contain symlinks. Below it, each named entry is resolved
    // relative to a held directory with O_NOFOLLOW.
    let parent = Dir::open_parent_dir(parent_path, common::Side::Destination)
        .await
        .with_context(|| {
            format!("failed opening destination root parent directory {parent_path:?}")
        })?;
    let parent = Arc::new(parent.into_tree());
    tracker.with_state(|state| state.set_root_parent_dir(parent.clone()));
    Ok((parent, name))
}

/// Resolve a file through its registered parent. Only a root file opens its parent by path.
async fn resolve_file_destination<'a>(
    tracker: &directory_tracker::SharedDirectoryTracker,
    file: &'a remote::protocol::File,
) -> anyhow::Result<FileDestination<'a>> {
    let dst = &file.dst;
    if file.is_root {
        let (parent, name) = resolve_root_destination(tracker, dst).await?;
        return Ok(FileDestination::in_existing_parent(parent, name));
    }
    let (parent_path, name) = destination_parent_and_name(dst)?;
    let (parent, parent_was_created) = tracker
        .with_state(|state| state.get_dir_with_creation(parent_path))
        .with_context(|| {
            format!("parent directory {parent_path:?} of {dst:?} is not tracked (fd-map miss)")
        })?;
    Ok(FileDestination {
        parent,
        name,
        parent_was_created,
    })
}

/// Outcome of [`DataConnectionPool::connect`]. Distinguishing a teardown-induced close (`PoolClosed`)
/// from a genuine connection failure (`Failed`) AT THE ERROR SOURCE (not by later timing) is what lets
/// the worker record only genuine failures — a benign late reconnect during teardown is `PoolClosed`
/// and is never mistaken for a cause.
enum ConnectOutcome {
    Connected(
        remote::streams::BoxedRecvStream,
        tokio::sync::OwnedSemaphorePermit,
    ),
    /// The pool was closed / cancelled by teardown — a benign end, not a failure to report.
    PoolClosed,
    /// A genuine connect failure (refused, timed out, TLS fault) whose cause is worth surfacing if the
    /// transfer turns out incomplete.
    Failed(anyhow::Error),
}

/// Pool of outbound TCP connections to source's data port.
///
/// Destination opens connections to source's data port to receive file data.
/// A connection carries MULTIPLE files: each file is length-prefixed by its
/// `File` header (the `size` and `payload_mode` fields delimit its payload), and a worker keeps
/// reading files from the connection until the source closes the stream (EOF).
/// See `handle_file_stream` and the source-side reuse note in `rcp::source`.
struct DataConnectionPool {
    data_addrs: Vec<std::net::SocketAddr>,
    next_addr: std::sync::atomic::AtomicUsize,
    network_profile: remote::NetworkProfile,
    /// Liveness budget applied to each data connection (see `remote::configure_tcp_socket`).
    /// These are `ConnectionKind::Data`: keepalive only, no `TCP_USER_TIMEOUT` — this side stops
    /// reading for as long as its iops reservation makes it wait, and a user timeout cannot tell
    /// that from a dead peer.
    keepalive_sec: u64,
    copy_buffer_retention_limit: usize,
    /// Semaphore to limit concurrent connections
    semaphore: std::sync::Arc<tokio::sync::Semaphore>,
    /// Stream connector handling mutual TLS 1.3, SSH loopback HMAC-SHA256, or plaintext.
    stream_connector: remote::tls::StreamConnector,
    /// Upper bound on a single TCP-connect + stream-handshake, so a worker already past the semaphore
    /// but stuck mid-handshake cannot block the pool drain forever (it would otherwise leave the
    /// file-handler future — and thus `run_destination`'s teardown — waiting indefinitely).
    conn_timeout: std::time::Duration,
    shutdown: ReceiverShutdown,
    peer_connected: std::sync::Arc<std::sync::atomic::AtomicBool>,
    transport: Arc<dyn remote::transport::Transport>,
}

impl DataConnectionPool {
    fn new(
        data_addrs: Vec<std::net::SocketAddr>,
        max_connections: usize,
        tcp_config: &remote::TcpConfig,
        stream_connector: remote::tls::StreamConnector,
        shutdown: ReceiverShutdown,
    ) -> Self {
        Self {
            data_addrs,
            next_addr: std::sync::atomic::AtomicUsize::new(0),
            network_profile: tcp_config.network_profile,
            keepalive_sec: tcp_config.keepalive_sec,
            copy_buffer_retention_limit: tcp_config.effective_buffer_retention_limit(),
            semaphore: std::sync::Arc::new(tokio::sync::Semaphore::new(max_connections)),
            stream_connector,
            conn_timeout: std::time::Duration::from_secs(tcp_config.conn_timeout_sec),
            shutdown,
            peer_connected: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            transport: remote::transport::tcp(),
        }
    }
    fn with_transport(mut self, transport: Arc<dyn remote::transport::Transport>) -> Self {
        self.transport = transport;
        self
    }
    fn with_peer_connected(
        mut self,
        peer_connected: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        self.peer_connected = peer_connected;
        self
    }
    fn mark_peer_connected(&self) {
        self.peer_connected
            .store(true, std::sync::atomic::Ordering::Release);
    }
    /// Open a new connection to the source's data port.
    async fn connect(&self) -> ConnectOutcome {
        // every shutdown owner releases both admission and in-flight connection waits; the timeout
        // bounds TCP/TLS setup after admission, without charging time spent waiting for a permit
        tokio::select! {
            biased;
            () = self.shutdown.cancelled() => ConnectOutcome::PoolClosed,
            result = async {
                let permit = self.semaphore.clone().acquire_owned().await
                    .expect("connection admission semaphore is never closed");
                match tokio::time::timeout(self.conn_timeout, self.connect_and_handshake()).await {
                    Ok(Ok(recv_stream)) => ConnectOutcome::Connected(recv_stream, permit),
                    Ok(Err(e)) => ConnectOutcome::Failed(e),
                    Err(_elapsed) => ConnectOutcome::Failed(anyhow::anyhow!(
                        "data connection to source timed out after {}s",
                        self.conn_timeout.as_secs()
                    )),
                }
            } => result,
        }
    }
    /// The blocking-on-I/O part of [`Self::connect`], factored out so it can be bounded/cancelled.
    ///
    /// The handshake bound here is `conn_timeout`, the same deadline [`Self::connect`] applies to
    /// the whole TCP-connect + handshake; only the read half is kept (this side never sends on a
    /// data connection).
    async fn connect_and_handshake(&self) -> anyhow::Result<remote::streams::BoxedRecvStream> {
        anyhow::ensure!(
            !self.data_addrs.is_empty(),
            "no source data addresses configured for destination data pool"
        );
        let index = self
            .next_addr
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let data_addr = self.data_addrs[index % self.data_addrs.len()];
        let stream = self
            .transport
            .connect_data(data_addr, self.network_profile, self.keepalive_sec)
            .await?;
        let (_send_stream, recv_stream) = remote::tls::connect_bounded(
            &self.stream_connector,
            remote::tls::SERVER_NAME_SOURCE,
            stream,
            self.conn_timeout,
            remote::tls::StreamKind::Data,
            "data",
        )
        .await?;
        let recv_stream =
            recv_stream.with_copy_buffer_retention_limit(self.copy_buffer_retention_limit);
        tracing::debug!(
            copy_buffer_retention_limit = recv_stream.copy_buffer_retention_limit(),
            "configured receiver data stream"
        );
        Ok(recv_stream)
    }
}

/// Stream state after a file processing error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamState {
    /// No data was read yet - drain the file's payload (`size` bytes or sparse extents through
    /// `(0, 0)`) to recover.
    NeedsDrain,
    /// All data was consumed successfully (e.g., metadata error after full read).
    /// Stream is at a clean boundary and can continue with the next file.
    DataConsumed,
    /// Stream is corrupted (mid-read error) - position unknown, must close.
    Corrupted,
}

/// Drain a file's wire payload without writing it.
///
/// Used when a file is skipped (already exists, identical, dest-newer) or failed before reading so
/// the next file's header lands at a clean stream boundary. A failure here means the stream
/// position is now unknown.
async fn drain_file_data(
    stream: &mut remote::streams::BoxedRecvStream,
    size: u64,
    payload_mode: remote::protocol::FilePayloadMode,
) -> anyhow::Result<()> {
    common::timing_scope!(trace, "destination.file.drain")
        .measure(async {
            match payload_mode {
                remote::protocol::FilePayloadMode::Raw => {
                    let mut sink = tokio::io::sink();
                    stream.copy_exact_to_buffered(&mut sink, size, 8192).await?;
                }
                remote::protocol::FilePayloadMode::SparseExtents => {
                    stream.drain_sparse_extents(size).await?;
                }
            }
            anyhow::Ok(())
        })
        .await
}

/// Error from processing a single file, with stream recovery information.
struct ProcessFileError {
    /// The underlying error.
    source: anyhow::Error,
    /// Stream state after this error - determines how caller should proceed.
    stream_state: StreamState,
}

impl ProcessFileError {
    fn payload(source: anyhow::Error) -> Self {
        let stream_state = if source.is::<remote::streams::PayloadConsumedOnWriteError>() {
            StreamState::DataConsumed
        } else {
            StreamState::Corrupted
        };
        Self {
            source,
            stream_state,
        }
    }
}

async fn retry_create_after_conflict(
    settings: &common::copy::Settings,
    file_recv_stream: &mut remote::streams::BoxedRecvStream,
    file_header: &remote::protocol::File,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
) -> Result<Option<std::fs::File>, ProcessFileError> {
    let err_needs_drain = |e: anyhow::Error| ProcessFileError {
        source: e,
        stream_state: StreamState::NeedsDrain,
    };
    let err_corrupted = |e: anyhow::Error| ProcessFileError {
        source: e,
        stream_state: StreamState::Corrupted,
    };
    tracing::debug!("exclusive destination create found a conflict, re-planning");
    let plan = common::timing_scope!(trace, "destination.file.plan")
        .measure(plan_dst_file(settings, file_header, dst_parent, dst_name))
        .await
        .map_err(err_needs_drain)?;
    if matches!(plan, DstFilePlan::Skip) {
        drain_file_data(file_recv_stream, file_header.size, file_header.payload_mode)
            .await
            .map_err(err_corrupted)?;
        return Ok(None);
    }
    if let DstFilePlan::Replace(dst_snapshot) = &plan {
        remove_existing_dst(
            dst_parent,
            dst_name,
            &file_header.dst,
            *dst_snapshot,
            settings,
        )
        .await
        .map_err(err_needs_drain)?;
    }
    // retry exactly once. the slot was cleared just above, so a second EEXIST means yet
    // another writer refilled it — report that rather than looping, which against a live
    // competing writer would never terminate.
    let std_file = common::timing_scope!(trace, "destination.file.create")
        .measure(dst_parent.create_file(dst_name))
        .await
        .with_context(|| format!("failed creating {:?}", file_header.dst))
        .map_err(err_needs_drain)?;
    Ok(Some(std_file))
}

async fn receive_file_payload(
    file_recv_stream: &mut remote::streams::BoxedRecvStream,
    std_file: common::copy_data::PayloadFile,
    file_header: &remote::protocol::File,
    buffer_size: usize,
    admission: &throttle::OpenFileGuard,
) -> Result<std::fs::File, ProcessFileError> {
    // the payload goes from the connection's scratch straight into this descriptor, one blocking
    // write per chunk; the same descriptor then takes the metadata (no path re-open). The source
    // and the destination share the chunk bound.
    common::timing_scope!(trace, "destination.file.receive")
        .measure(
            async {
                match file_header.payload_mode {
                    remote::protocol::FilePayloadMode::Raw => {
                        file_recv_stream
                            .copy_exact_to_blocking_writer(
                                std_file,
                                file_header.size,
                                buffer_size,
                                admission,
                            )
                            .await
                    }
                    remote::protocol::FilePayloadMode::SparseExtents => {
                        file_recv_stream
                            .copy_sparse_extents_to_blocking_file(
                                std_file,
                                file_header.size,
                                buffer_size,
                                admission,
                            )
                            .await
                    }
                }
            }
            .instrument(tracing::trace_span!(
                "recv_data",
                size = file_header.size,
                buffer_size,
                payload_mode = ?file_header.payload_mode,
            )),
        )
        .await
        .map(common::copy_data::PayloadFile::into_inner)
        .map_err(ProcessFileError::payload)
}

enum DestinationCreateOutcome {
    PayloadWritten(std::fs::File),
    Created(std::fs::File),
    Skipped,
}

/// Create the destination file through the pinned parent fd, using the buffered single-shot fast
/// path when eligible and falling back to overwrite/ignore-existing conflict resolution on
/// `AlreadyExists`.
async fn create_destination_file(
    settings: &common::copy::Settings,
    file_recv_stream: &mut remote::streams::BoxedRecvStream,
    file_header: &remote::protocol::File,
    slot: &FileDestination<'_>,
    buffer_size: usize,
    admission: &throttle::OpenFileGuard,
) -> Result<DestinationCreateOutcome, ProcessFileError> {
    let dst_parent = &slot.parent;
    let dst_name = slot.name;
    let created = if slot.parent_was_created
        && file_header.payload_mode == remote::protocol::FilePayloadMode::Raw
        && let Some(payload) = file_recv_stream.buffered_file(file_header.size, buffer_size)
    {
        match common::timing_scope!(trace, "destination.file.create_and_write_buffered")
            .measure(payload.create_at(
                dst_parent,
                dst_name,
                settings.cache_hints.write.clone(),
                admission,
            ))
            .await
            .map_err(ProcessFileError::payload)?
        {
            Ok(file) => return Ok(DestinationCreateOutcome::PayloadWritten(file)),
            Err(error) => Err(error),
        }
    } else {
        common::timing_scope!(trace, "destination.file.create")
            .measure(dst_parent.create_file(dst_name))
            .await
    };
    match created {
        Ok(std_file) => Ok(DestinationCreateOutcome::Created(std_file)),
        // a name can be occupied even in a directory we created, or filled after classification
        // during an IOPS wait. Exclusive creation detects the collision. Honor --overwrite /
        // --ignore-existing rather than failing the file on EEXIST regardless of either, exactly as
        // the local copy does (common/src/copy.rs). Planning and executing are back-to-back on this
        // route, unlike the one above: the reservation is already held, so nothing is left to wait
        // for between the removal and the retry.
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            match Box::pin(retry_create_after_conflict(
                settings,
                file_recv_stream,
                file_header,
                dst_parent,
                dst_name,
            ))
            .await?
            {
                Some(std_file) => Ok(DestinationCreateOutcome::Created(std_file)),
                None => Ok(DestinationCreateOutcome::Skipped),
            }
        }
        Err(error) => Err(ProcessFileError {
            source: anyhow::Error::new(error)
                .context(format!("failed creating {:?}", file_header.dst)),
            stream_state: StreamState::NeedsDrain,
        }),
    }
}

/// Process a single file from the stream.
///
/// On success, the file's entire payload has been consumed.
/// On error, check `stream_state`:
/// - `NeedsDrain`: no data was read yet, drain the file's payload (`size` bytes or sparse extents)
///   to recover
/// - `DataConsumed`: all data consumed, stream at clean boundary, can continue
/// - `Corrupted`: mid-read error, stream position unknown, must close
#[instrument(skip(file_recv_stream, slot, admission), fields(dst_name = ?slot.name))]
async fn process_single_file(
    settings: &common::copy::Settings,
    preserve: &common::preserve::Settings,
    file_recv_stream: &mut remote::streams::BoxedRecvStream,
    file_header: &remote::protocol::File,
    slot: FileDestination<'_>,
    admission: &throttle::OpenFileGuard,
) -> Result<(), ProcessFileError> {
    let dst_parent = &slot.parent;
    let dst_name = slot.name;
    // errors before we start reading data - stream can be recovered by draining
    let err_needs_drain = |e: anyhow::Error| ProcessFileError {
        source: e,
        stream_state: StreamState::NeedsDrain,
    };
    // errors during data transfer - stream position unknown, corrupted
    let err_corrupted = |e: anyhow::Error| ProcessFileError {
        source: e,
        stream_state: StreamState::Corrupted,
    };
    // errors after all data consumed (e.g., metadata) - stream at clean boundary
    let err_data_consumed = |e: anyhow::Error| ProcessFileError {
        source: e,
        stream_state: StreamState::DataConsumed,
    };
    // PLAN, then acquire, then MUTATE — the same split as `plan_dst_file`/`execute_dst_plan` in
    // common/src/copy.rs. Here it buys less than it does locally: there is no source open to fail,
    // only the iops reservation to wait for, so what the ordering avoids is unlinking the destination
    // and then sitting on `--iops-throttle` for seconds before putting anything back. It is NOT
    // cancellation safety — `create_file` waits on the ops-throttle internally, so a cancelled
    // transfer can still land between the removal and the create — and it does not try to be; see
    // `common::copy::copy_file_fd` for why rcp accepts that instead of staging and renaming.
    // in a directory we created, let the exclusive create detect any occupied name
    let plan = if slot.parent_was_created {
        DstFilePlan::Vacant
    } else {
        common::timing_scope!(trace, "destination.file.plan")
            .measure(plan_dst_file(settings, file_header, dst_parent, dst_name))
            .await
            .map_err(err_needs_drain)?
    };
    // a skipped file's bytes are already on the wire and must come off it before the next header.
    if matches!(plan, DstFilePlan::Skip) {
        drain_file_data(file_recv_stream, file_header.size, file_header.payload_mode)
            .await
            .map_err(err_corrupted)?;
        return Ok(());
    }
    common::timing_scope!(trace, "destination.file.wait_iops")
        .measure(
            throttle::get_file_iops_tokens(settings.chunk_size, file_header.size).instrument(
                tracing::trace_span!("iops_throttle", size = file_header.size),
            ),
        )
        .await;
    // the reservation is held, so the occupied entry can go through the pinned parent.
    if let DstFilePlan::Replace(dst_snapshot) = &plan {
        tracing::debug!("destination differs, removing existing entry");
        remove_existing_dst(
            dst_parent,
            dst_name,
            &file_header.dst,
            *dst_snapshot,
            settings,
        )
        .await
        .map_err(err_needs_drain)?;
    }
    // create the destination file fresh through the parent's pinned fd (O_CREAT|O_EXCL|
    // O_NOFOLLOW): never follows a symlink, never escapes dst_parent. it is created owner-only
    // (`DST_FILE_CREATE_MODE`) and only widened to the source mode by `set_file_metadata_owned`
    // below, after the last byte, mirroring copy.rs.
    let buffer_size =
        remote::streams::file_buffer_size(file_header.size, settings.remote_copy_buffer_size);
    let file = match create_destination_file(
        settings,
        file_recv_stream,
        file_header,
        &slot,
        buffer_size,
        admission,
    )
    .await?
    {
        DestinationCreateOutcome::PayloadWritten(file) => file,
        DestinationCreateOutcome::Skipped => return Ok(()),
        DestinationCreateOutcome::Created(std_file) => {
            receive_file_payload(
                file_recv_stream,
                settings.cache_hints.write.clone().attach(std_file),
                file_header,
                buffer_size,
                admission,
            )
            .await?
        }
    };
    finalize_received_file(file, file_header, preserve)
        .await
        .map_err(err_data_consumed)
}

/// Record an already-written payload as copied and apply its metadata.
///
/// Every write of the payload has returned before this runs, so the kernel has all the data and
/// the timestamps set here are not overtaken by a late write.
async fn finalize_received_file(
    file: std::fs::File,
    file_header: &remote::protocol::File,
    preserve: &common::preserve::Settings,
) -> anyhow::Result<()> {
    let prog = progress();
    tracing::info!(
        "File {} -> {} created, size: {} bytes, setting metadata...",
        file_header.src.display(),
        file_header.dst.display(),
        file_header.size
    );
    // metadata errors happen after all bytes consumed - stream is at clean boundary.
    // apply through the file's OWN fd (fd-relative): no path re-resolution of dst.
    // The source's ACLs travel in the wire header. A `Captured` all-`None` value means the source
    // had none and the destination's must be CLEARED, not left alone (an inherited default ACL
    // would otherwise widen this file past its source); `Unknown` (capture off) hands the applier
    // `None`, which it ignores with `f:acl` off — and refuses, fail-closed, if `f:acl` were on,
    // which cannot happen: the master derives capture from the same `preserve` this applier uses.
    // (A source that cannot READ a file's ACL sends `FileSkipped`, never a `File` header, so an
    // `Unknown` here is never a degraded read.)
    let src_acls = file_header.metadata.captured_acls();
    let finalize_result = common::timing_scope!(trace, "destination.file.metadata")
        .measure(common::safedir::set_file_metadata_owned(
            preserve,
            &file_header.metadata,
            src_acls.as_ref(),
            file.into(),
            common::Side::Destination,
        ))
        .await;
    // count the file once `close(2)` has confirmed its bytes on disk — including when metadata
    // alone failed afterwards (`bytes_committed()`), so a `chown`/`chmod` error does not erase a
    // fully written file from the remote summary, while a `close(2)` writeback failure (`ENOSPC`,
    // `EDQUOT`, `EIO`) leaves the file uncounted.
    match finalize_result {
        Ok(()) => {
            prog.files_copied.inc();
            prog.bytes_copied.add(file_header.size);
            Ok(())
        }
        Err(err) => {
            if err.bytes_committed() {
                prog.files_copied.inc();
                prog.bytes_copied.add(file_header.size);
            }
            Err(err.into_context_error(&file_header.dst))
        }
    }
}

/// What to do about whatever occupies the destination's slot — the destination counterpart of
/// `common::copy::FilePlan`.
enum DstFilePlan {
    /// Attempt exclusive creation without first removing an entry.
    Vacant,
    /// An entry must be removed before the create (`--overwrite`).
    Replace(RemovalSnapshot),
    /// This file is not copied (`--ignore-existing`, or an identical / newer destination under
    /// `--overwrite`). Its bytes are still on the wire, so the caller must drain them.
    Skip,
}

/// Classify whatever occupies `dst_name` and decide what to do about it.
///
/// **Non-mutating.** It classifies and decides; the caller removes. Keep it that way — the separation
/// is what lets the caller finish acquiring the iops reservation before the destination stops
/// existing.
///
/// The mirror of `common::copy::plan_dst_file`, and it keeps that function's two rules: the lookup
/// goes through the parent's pinned fd (`O_NOFOLLOW`) rather than re-resolving `file_header.dst` by
/// path, and only `NotFound` is taken to mean the slot is empty.
///
/// [`process_single_file`] calls this when it needs an initial plan or when exclusive creation
/// reports `EEXIST`. A skip decision counts itself here; the caller owns the stream and drains
/// the skipped file's bytes.
async fn plan_dst_file(
    settings: &common::copy::Settings,
    file_header: &remote::protocol::File,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
) -> anyhow::Result<DstFilePlan> {
    let prog = progress();
    let dst_handle = match dst_parent.child(dst_name).await {
        Ok(dst_handle) => dst_handle,
        // `NotFound` is the ONE error that means the slot is empty. Every other failure (EACCES on
        // the parent, EMFILE, ESTALE, EIO) says we could not look, not that there is nothing there,
        // and must keep its own cause — mirroring `plan_dst_file`. Treating them as "vacant" made
        // the create's error stand in for the real one, and `--ignore-existing` fail rather than
        // skip.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            tracing::debug!("destination lookup found a vacant name");
            return Ok(DstFilePlan::Vacant);
        }
        Err(error) => {
            return Err(anyhow::Error::new(error).context(format!(
                "failed looking up destination {:?}",
                file_header.dst
            )));
        }
    };
    if settings.ignore_existing {
        tracing::debug!("destination exists, skipping (--ignore-existing)");
        prog.files_unchanged.inc();
        return Ok(DstFilePlan::Skip);
    }
    if !settings.overwrite {
        return Err(anyhow::anyhow!(
            "destination {:?} already exists, did you intend to specify --overwrite?",
            file_header.dst
        ));
    }
    tracing::debug!("file exists, check if it's identical");
    if dst_handle.kind() == common::walk::EntryKind::File {
        let src_file_metadata = remote::protocol::FileMetadata {
            metadata: &file_header.metadata,
            size: file_header.size,
        };
        match common::copy::classify_overwrite_skip(
            &settings.overwrite_compare,
            settings.overwrite_filter,
            false,
            &src_file_metadata,
            Some(common::copy::ExistingDst {
                meta: dst_handle.meta(),
                is_file: true,
            }),
        ) {
            common::copy::OverwriteSkipDecision::Skip => {
                tracing::debug!("file is identical or filtered as newer, skipping");
                prog.files_unchanged.inc();
                return Ok(DstFilePlan::Skip);
            }
            // when `content` comparison is enabled, source streams a file only after content
            // verification failed (or destination could not be verified), so `CheckContent`
            // here means replace with the incoming bytes.
            common::copy::OverwriteSkipDecision::CheckContent
            | common::copy::OverwriteSkipDecision::Transfer => {}
        }
    }
    Ok(DstFilePlan::Replace(dst_handle.into_removal_snapshot()))
}

/// Adapt the shared local/link overwrite removal to the remote destination's error type.
async fn remove_existing_dst(
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst_path: &std::path::Path,
    dst_snapshot: RemovalSnapshot,
    settings: &common::copy::Settings,
) -> anyhow::Result<()> {
    // box recursive overwrite removal so the cold replacement path does not bloat `handle_file_stream`
    Box::pin(common::copy::remove_existing(
        progress(),
        dst_parent,
        dst_name,
        dst_path,
        dst_snapshot,
        settings,
    ))
    .await
    .map(|_summary| ())
    .map_err(|err| err.source)
}

/// Whether a peer closure at a file-header boundary is benign.
///
/// THE single completion gate for end-of-stream on a data connection, consulted by EVERY shape the
/// stream can end in — a clean framed EOF (`Ok(None)`) and a transport-level peer closure alike.
/// Keeping one gate is the point: the two shapes are indistinguishable in meaning (the peer stopped
/// between two headers) and differ only in whether a `close_notify`/FIN arrived before the socket
/// died, which is timing, not semantics. Gating only one of them is what let the hang below survive.
///
/// A closure is benign ONLY if the transfer already completed (`is_done()`: the source closes data
/// connections only after consuming our `DestinationDone`) or teardown has begun. Otherwise it is a
/// mid-transfer truncation: tolerating it would make the worker reconnect and block on an idle
/// socket while the source waits for a `DestinationDone` that can never come — an indefinite hang,
/// with the completion gate unreachable because neither future completes.
///
/// Shared cancellation is observable before control cleanup can wait on the stream lock.
fn peer_close_is_benign(directory_tracker: &directory_tracker::SharedDirectoryTracker) -> bool {
    directory_tracker.shutdown().is_cancelled()
        || directory_tracker.with_state(|state| state.is_done())
}

/// Recognize transport closure independently of framing, decoding, and protocol failures.
fn is_peer_closure(error: &anyhow::Error) -> bool {
    error.downcast_ref::<std::io::Error>().is_some_and(|io| {
        use std::io::ErrorKind::{
            BrokenPipe, ConnectionAborted, ConnectionReset, NotConnected, UnexpectedEof,
        };
        matches!(
            io.kind(),
            UnexpectedEof | ConnectionReset | ConnectionAborted | BrokenPipe | NotConnected
        )
    })
}

/// The error for a data stream that ended before the transfer completed.
///
/// A FIXED message (never the transport error) so `ErrorCollector` dedups several concurrent
/// truncations to one cause and cannot mask a real error; the transport kind is logged at the call
/// site.
///
/// A type of its own because the collector it is recorded in also holds this side's own failures,
/// and this is not one of them: it is how the far end going away reads on a data stream. The same
/// event ends the control stream, in no guaranteed order, and whether a worker gets to record this
/// first must not change what the destination makes of the event.
#[derive(Debug, thiserror::Error)]
#[error("data stream closed before the transfer completed (truncated header or dropped link)")]
struct TruncatedDataStream;

/// Receive the next `File` header from a data stream, classifying EOF/peer closure against
/// transfer completion state so mid-transfer truncation stays fatal.
async fn recv_next_file_header(
    file_recv_stream: &mut remote::streams::BoxedRecvStream,
    directory_tracker: &directory_tracker::SharedDirectoryTracker,
    peer_connected: &std::sync::atomic::AtomicBool,
) -> anyhow::Result<Option<remote::protocol::File>> {
    match file_recv_stream
        .recv_object::<remote::protocol::File>()
        .await
    {
        Ok(Some(h)) => {
            peer_connected.store(true, std::sync::atomic::Ordering::Release);
            Ok(Some(h))
        }
        Ok(None) => {
            // A CLEAN framed EOF at a header boundary. This is NOT self-evidently benign: the
            // source closes a data stream gracefully while it keeps running (a send failure
            // discards the stream with `close()`, and the pool drain closes returning streams),
            // and on plain TCP a graceful FIN is the ordinary shape anyway. So it goes through
            // the SAME completion gate as a transport-level closure — see `peer_close_is_benign`.
            if !peer_close_is_benign(directory_tracker) {
                tracing::error!("Data stream closed cleanly before the transfer completed");
                return Err(TruncatedDataStream.into());
            }
            tracing::debug!("Stream closed, no more files");
            Ok(None)
        }
        Err(e) => {
            // Distinguish a benign end-of-transfer close from a mid-transfer TRUNCATION, and both
            // from a framing/decode fault.
            //
            // A peer closure reaches us as a TRANSPORT error whenever the socket died without a
            // clean `close_notify`/FIN — `UnexpectedEof` (TLS: rustls's missing `close_notify`)
            // or `ConnectionReset`, or any other "the peer closed" kind depending on timing. The
            // clean-EOF shape arrives as `Ok(None)` above; both mean the same thing and share one
            // gate.
            if is_peer_closure(&e) {
                // The kind alone is ambiguous — a truncated header ending in a reset looks
                // identical to a benign close — so COMPLETION STATE decides, via the same gate
                // the clean-EOF arm uses. A PRE-completion closure is FATAL: it propagates, the
                // worker aborts, the join loop signals teardown, and the copy fails with this
                // cause.
                if peer_close_is_benign(directory_tracker) {
                    tracing::debug!("Data stream ended at header boundary (peer closed): {e:#}");
                    return Ok(None);
                }
                tracing::error!(
                    "Data stream closed before the transfer completed (truncation): {e:#}"
                );
                return Err(TruncatedDataStream.into());
            }
            // A framing/decode fault — an oversized length prefix (`InvalidData`), a TLS protocol
            // fault, or a frame that does not decode to a `File` — is always fatal.
            Err(e).context("transport or decode fault reading file header")
        }
    }
}

/// Handle a single file's processing error on a data stream: abort immediately under
/// `--fail-early`, otherwise drain any unread wire payload if recoverable, record the error, and
/// return whether the stream is now corrupted.
async fn handle_file_stream_error(
    e: ProcessFileError,
    settings: &common::copy::Settings,
    file_recv_stream: &mut remote::streams::BoxedRecvStream,
    file_header: &remote::protocol::File,
    directory_tracker: &directory_tracker::SharedDirectoryTracker,
    error_collector: &common::error_collector::ErrorCollector,
) -> anyhow::Result<bool> {
    tracing::error!(
        "Failed to handle file {}: {:#}",
        file_header.dst.display(),
        e.source
    );
    if settings.fail_early {
        // fatal teardown cannot reuse this stream: do not wait for its payload or
        // advance terminal bookkeeping before returning the original file failure
        directory_tracker.begin_close();
        return Err(e.source);
    }
    let mut stream_corrupted = false;
    match e.stream_state {
        StreamState::NeedsDrain => {
            // no data was read yet, drain the file's data to stay in sync
            if let Err(drain_err) =
                drain_file_data(file_recv_stream, file_header.size, file_header.payload_mode).await
            {
                tracing::error!("Failed to drain file data: {:#}", drain_err);
                // drain failed, stream is now corrupted
                stream_corrupted = true;
            }
        }
        StreamState::DataConsumed => {
            // all data consumed successfully (e.g., metadata error after full read)
            // stream is at a clean boundary, can continue with next file
            tracing::debug!("Error after data consumed, stream still usable");
        }
        StreamState::Corrupted => {
            // mid-read error, stream position unknown, must close
            tracing::debug!("Stream corrupted, will close after tracking update");
            stream_corrupted = true;
        }
    }
    error_collector.push(e.source);
    Ok(stream_corrupted)
}

/// Handle a stream that may contain multiple files.
///
/// Loops until the stream is closed (EOF on header read).
#[instrument(skip(error_collector, file_recv_stream, directory_tracker, peer_connected))]
async fn handle_file_stream(
    settings: common::copy::Settings,
    preserve: common::preserve::Settings,
    mut file_recv_stream: remote::streams::BoxedRecvStream,
    directory_tracker: directory_tracker::SharedDirectoryTracker,
    error_collector: std::sync::Arc<common::error_collector::ErrorCollector>,
    peer_connected: &std::sync::atomic::AtomicBool,
) -> anyhow::Result<()> {
    let prog = progress();
    tracing::info!("Processing file stream (may contain multiple files)");
    // loop until stream closes (EOF on header read)
    loop {
        // try to receive next file header
        let Some(file_header) =
            recv_next_file_header(&mut file_recv_stream, &directory_tracker, peer_connected)
                .await?
        else {
            break;
        };
        if file_header.is_root {
            directory_tracker.with_state(directory_tracker::DirectoryTracker::observe_root)?;
        }
        tracing::info!(
            "Received file: {:?} -> {:?}",
            file_header.src,
            file_header.dst
        );
        // acquire throttle permits for this file
        let open_file_guard = common::timing_scope!(trace, "destination.file.wait_open")
            .measure(
                throttle::open_file_permit().instrument(tracing::trace_span!("open_file_permit")),
            )
            .await;
        common::timing_scope!(trace, "destination.file.wait_rate")
            .measure(throttle::get_ops_token())
            .await;
        let _ops_guard = prog.ops.guard();
        // resolve the destination parent directory's held fd from the tracker (for the
        // root file, open the trusted parent via open_parent_dir). all writes for this
        // file are then fd-relative on that pinned parent. a resolution failure is a
        // pre-data error: the stream can be recovered by draining this file's bytes.
        let file_result = common::safedir::with_fd_admission(open_file_guard.admission(), async {
            match common::timing_scope!(trace, "destination.file.parent")
                .measure(resolve_file_destination(&directory_tracker, &file_header))
                .await
            {
                Ok(slot) => {
                    process_single_file(
                        &settings,
                        &preserve,
                        &mut file_recv_stream,
                        &file_header,
                        slot,
                        &open_file_guard,
                    )
                    .await
                }
                Err(e) => Err(ProcessFileError {
                    source: e.context("failed resolving destination parent directory"),
                    stream_state: StreamState::NeedsDrain,
                }),
            }
        })
        .await;
        // track whether this file succeeded and whether we need to close the stream early
        let file_ok = file_result.is_ok();
        let stream_corrupted = match file_result {
            Ok(()) => false,
            Err(error) => {
                Box::pin(handle_file_stream_error(
                    error,
                    &settings,
                    &mut file_recv_stream,
                    &file_header,
                    &directory_tracker,
                    &error_collector,
                ))
                .await?
            }
        };
        // settle collected file errors so sibling work can still complete
        common::timing_scope!(trace, "destination.file.complete")
            .measure(async {
                if stream_corrupted {
                    directory_tracker.begin_close();
                }
                if file_header.is_root {
                    tracing::info!("Root file processed (success={})", !stream_corrupted);
                    directory_tracker
                        .with_state(directory_tracker::DirectoryTracker::set_root_complete);
                } else {
                    let (parent_dir, file_name) = destination_parent_and_name(&file_header.dst)?;
                    directory_tracker
                        .process_file_outcome(
                            parent_dir,
                            Some(file_name),
                            file_ok && !stream_corrupted,
                        )
                        .await
                        .context("Failed to update directory tracker after receiving file")?;
                }
                anyhow::Ok(())
            })
            .await?;
        // now handle stream corruption after tracking is updated
        if stream_corrupted {
            file_recv_stream.close();
            // always return error for corrupted stream - protocol is out of sync and
            // remaining files on this stream are lost without tracker updates.
            return Err(anyhow::anyhow!(
                "stream corrupted, remaining files on this stream lost"
            ));
        }
    }
    file_recv_stream.close();
    tracing::info!("File stream processing complete");
    Ok(())
}

/// Process incoming files over TCP data connections.
///
/// Opens connections to source's data port and reads file data.
/// Each connection handles multiple files until source closes it (EOF).
#[instrument(skip(error_collector, data_pool, directory_tracker))]
async fn process_incoming_file_streams_tcp(
    settings: common::copy::Settings,
    preserve: common::preserve::Settings,
    data_pool: std::sync::Arc<DataConnectionPool>,
    directory_tracker: directory_tracker::SharedDirectoryTracker,
    error_collector: std::sync::Arc<common::error_collector::ErrorCollector>,
) -> anyhow::Result<()> {
    common::task_scope::scope_tasks(async {
        let mut join_set = tokio::task::JoinSet::new();
        // spawn worker tasks that open connections and receive files.
        // we spawn exactly N workers for N permits - all workers can be active simultaneously,
        // each handling one file at a time. this is intentional: the semaphore limits concurrent
        // *connections* (and thus concurrent file transfers), not workers. each worker loops:
        // acquire permit -> connect -> receive files until EOF -> release permit.
        let settings = std::sync::Arc::new(settings);
        let preserve = std::sync::Arc::new(preserve);
        for _ in 0..data_pool.semaphore.available_permits() {
            let pool = data_pool.clone();
            let tracker = directory_tracker.clone();
            let collector = error_collector.clone();
            let settings = settings.clone();
            let preserve = preserve.clone();
            common::task_scope::spawn_tracked(&mut join_set, async move {
                loop {
                    // Connect to the source's data port. A `PoolClosed` outcome is teardown (benign) — stop
                    // silently. A `Failed` outcome is a GENUINE connect failure (refused / timed out / TLS
                    // fault): stash the first such cause so the completion gate can name it if the transfer
                    // turns out incomplete, then stop. Whether it actually mattered is decided centrally by
                    // whether the transfer completed — a benign late reconnect that fails during teardown is
                    // dropped because the gate never fires. The worker carries no signaling responsibility.
                    let (recv_stream, _permit) = match pool.connect().await {
                        ConnectOutcome::Connected(recv_stream, permit) => (recv_stream, permit),
                        ConnectOutcome::PoolClosed => break,
                        ConnectOutcome::Failed(e) => {
                            tracing::debug!("Data connection failed: {e:#}");
                            pool.shutdown.record_first_connect_error(e);
                            break;
                        }
                    };
                    // Receive files until the source closes this connection (EOF). A returned error is a
                    // genuine abort — a --fail-early file/metadata failure, or a corrupted stream whose
                    // lost files can never let the tracker reach is_done() — so propagate it OUT of the
                    // task (the join loop records it and signals the source ONCE). Individual
                    // non-fail-early errors never return here: handle_file_stream records them into the
                    // collector and keeps draining.
                    handle_file_stream(
                        (*settings).clone(),
                        *preserve,
                        recv_stream,
                        tracker.clone(),
                        collector.clone(),
                        &pool.peer_connected,
                    )
                    .await?;
                    // permit is released when _permit is dropped
                }
                Ok::<(), anyhow::Error>(())
            });
        }
        // Drain the workers. A worker returns Err (or panics) ONLY on a genuine abort — a --fail-early
        // file/metadata failure, a corrupted stream, or a panic — never on a limpable individual error
        // (handle_file_stream records those and keeps draining). Record every abort so
        // `run_destination`'s `take_error` reports the real cause, and on the FIRST abort signal the
        // source ONCE, EAGERLY: the abort must reach the source now, not after the pool finishes
        // draining, because the other workers stay parked reading their data streams until the source is
        // told to stop (and the source only closes the data connections once it has torn down). Deferring
        // the signal to after the loop would therefore deadlock. Stream cleanup is idempotent,
        // and `run_destination` calls it again unconditionally.
        let mut signaled = false;
        while let Some(result) = join_set.join_next().await {
            let aborted = match result {
                Ok(Ok(())) => false,
                Ok(Err(e)) => {
                    tracing::error!("File stream worker aborted: {e:#}");
                    error_collector.push(e);
                    true
                }
                Err(e) => {
                    tracing::error!("File stream worker panicked: {e:#}");
                    error_collector.push(e.into());
                    true
                }
            };
            if aborted && !signaled {
                signaled = true;
                directory_tracker.close_stream().await;
            }
        }
        join_set.shutdown().await;
        tracing::info!("All file streams completed");
        Ok(())
    })
    .await
}

/// Result of directory creation attempt.
///
/// The `Created`/`AlreadyExisted` variants carry the open `Dir` fd for the resolved
/// directory so the caller can store it in the tracker's fd-map (children's writes
/// then resolve relative to it).
enum DirectoryCreateResult {
    /// directory was created by us (new), with its open fd
    Created(Arc<Dir>),
    /// directory already existed (reused), with its open fd and, under strict operand resolution,
    /// what the lockdown must undo at completion — the original owner and the original ACLs
    /// (`None` in the default path — see [`common::safedir::lockdown_reused_dir`])
    AlreadyExisted(Arc<Dir>, Option<Box<common::safedir::ReusedDirLock>>),
    /// skipped due to --ignore-existing (destination is not a directory)
    Skipped,
    /// failed to create directory
    Failed,
}

enum ManifestLookup {
    Entry(remote::protocol::ExistingEntry),
    Missing,
    Error,
}

/// Enumerate a reused destination directory (fd-relative on its pinned `O_NOFOLLOW` handle) into
/// a manifest of pre-existing entries, so the source can skip transferring identical files.
///
/// Returns `(entries, manifest_complete)`. `manifest_complete` is false when `max_entries == 0`,
/// when the entry count exceeds `max_entries`, when directory enumeration fails, or when any entry
/// lookup fails for a reason other than `NotFound`. Entries that cannot be stat'd are omitted
/// (conservative: the source will transfer or hash-check them).
async fn build_existing_manifest(
    dir: &Arc<Dir>,
    max_entries: usize,
    lookup_concurrency: std::num::NonZeroUsize,
) -> (Vec<remote::protocol::ExistingEntry>, bool) {
    common::timing_scope!("destination.manifest.inventory")
        .measure(async {
            // a cap of 0 disables the optimization for every non-empty directory; short-circuit before
            // the readdir so the disable case pays nothing.
            if max_entries == 0 {
                return (Vec::new(), false);
            }
            // capped enumeration: an over-cap directory stops at cap+1 instead of being read in full
            // only to be discarded — the full read was unbounded, uncancellable work on the blocking pool
            let entries = match dir.read_entries_capped(max_entries).await {
                Ok(Some(entries)) => entries,
                Ok(None) => {
                    tracing::debug!(
                        "manifest: directory exceeds cap {}, skipping manifest (files will transfer)",
                        max_entries
                    );
                    return (Vec::new(), false);
                }
                Err(e) => {
                    tracing::debug!("manifest: cannot enumerate destination directory: {:#}", e);
                    return (Vec::new(), false);
                }
            };
            let mut manifest = Vec::with_capacity(entries.len());
            let mut complete = true;
            let mut lookups = futures::stream::iter(entries)
                .map(|(name, _hint)| lookup_manifest_entry(dir, name))
                .buffer_unordered(lookup_concurrency.get());
            while let Some(lookup) = lookups.next().await {
                match lookup {
                    ManifestLookup::Entry(entry) => manifest.push(entry),
                    ManifestLookup::Missing => {}
                    ManifestLookup::Error => complete = false,
                }
            }
            (manifest, complete)
        })
        .await
}

/// Classify one manifest entry while admission covers its transient handle and blocking owners.
async fn lookup_manifest_entry(dir: &Dir, name: std::ffi::OsString) -> ManifestLookup {
    use common::preserve::Metadata as _;
    let guard = throttle::pending_meta_permit().await;
    common::safedir::with_fd_admission(guard.admission(), async {
        match dir.child(&name).await {
            Ok(handle) => {
                let meta = handle.meta();
                let entry = remote::protocol::ExistingEntry {
                    name: std::path::PathBuf::from(name),
                    is_file: handle.kind() == common::walk::EntryKind::File,
                    metadata: remote::protocol::Metadata::from(meta),
                    size: meta.size(),
                };
                drop(handle);
                ManifestLookup::Entry(entry)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => ManifestLookup::Missing,
            Err(error) => {
                let error: anyhow::Error = error.into();
                tracing::debug!("manifest: cannot stat child {:?}: {error:#}", name);
                ManifestLookup::Error
            }
        }
    })
    .await
}

async fn make_admitted_directory(
    parent: &Dir,
    name: &OsStr,
    credit: Option<Arc<resources::DirectoryLease>>,
) -> std::io::Result<Dir> {
    match credit {
        Some(credit) => {
            parent
                .make_dir_admitted(name, common::safedir::DST_DIR_CREATE_MODE, credit)
                .await
        }
        None => {
            parent
                .make_dir(name, common::safedir::DST_DIR_CREATE_MODE)
                .await
        }
    }
}

/// Create a directory fd-relative on the PARENT's held `Dir`, handling overwrite logic.
///
/// All operations resolve relative to `dst_parent`'s pinned fd: classify an existing entry via
/// `dst_parent.child(dst_name)`; create via `dst_parent.make_dir(dst_name, mode)` (`mkdirat`);
/// reuse an existing directory via `dst_parent.open_dir(dst_name)` (`O_NOFOLLOW|O_DIRECTORY` — a
/// directory→symlink swap fails closed with ELOOP/ENOTDIR); replace a non-directory via
/// fd-relative [`remove_existing_dst`] then `make_dir`. A privileged destination therefore cannot
/// be redirected by a concurrent symlink swap of the parent into creating a directory outside the
/// destination tree. The new directory is created at
/// [`common::safedir::DST_DIR_CREATE_MODE`] (writable so children can be populated); its real
/// source mode is applied later by `DirectoryFinalization::execute`, mirroring the path-based /
/// local-copy behavior.
///
/// Returns the result; does NOT increment progress counters — the caller defers the increment
/// until completion (when it knows whether the directory is kept).
async fn create_directory_admitted(
    settings: &common::copy::Settings,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst: &std::path::Path,
    credit: Option<Arc<resources::DirectoryLease>>,
) -> anyhow::Result<DirectoryCreateResult> {
    #[cfg(test)]
    teardown_tests::gate_preparation(dst).await?;
    let prog = progress();
    match make_admitted_directory(dst_parent, dst_name, credit.clone()).await {
        Ok(dir) => {
            // don't increment counter here - will be done during directory finalization
            // when we know we're keeping this directory
            Ok(DirectoryCreateResult::Created(Arc::new(dir)))
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            // something exists at destination - classify it via the parent fd (O_NOFOLLOW).
            let dst_handle = dst_parent
                .child(dst_name)
                .await
                .with_context(|| format!("failed reading metadata from dst: {dst:?}"))?;
            if dst_handle.kind() == common::walk::EntryKind::Dir {
                // directory already exists - reuse it (no overwrite needed for directories).
                // open_dir is O_NOFOLLOW|O_DIRECTORY, so a swap to a symlink fails closed here.
                tracing::debug!("destination directory already exists, reusing it");
                let dir = match credit {
                    Some(credit) => dst_parent.open_dir_admitted(dst_name, credit).await,
                    None => dst_parent.open_dir(dst_name).await,
                }
                .with_context(|| format!("cannot open existing directory {dst:?}"))?;
                // strict-only lockdown: take over the reused directory, restrict it to 0o700 and
                // remove its default ACL for the copy's duration. The mode masks access ACLs;
                // finalization restores metadata (no-op / None in the default path). A recheck, EPERM or ACL
                // failure propagates as this directory's create error — the caller marks it Failed
                // (or aborts under --fail-early), so no child is written into an unsecured
                // directory, nor one whose default ACL children would still inherit.
                let reused_lock = common::safedir::lockdown_reused_dir(&dir, &dst_handle)
                    .await
                    .with_context(|| {
                        format!("cannot secure reused destination directory {dst:?}")
                    })?;
                prog.directories_unchanged.inc();
                Ok(DirectoryCreateResult::AlreadyExisted(
                    Arc::new(dir),
                    reused_lock.map(Box::new),
                ))
            } else if settings.ignore_existing {
                // not a directory but ignore_existing is set - skip the subtree
                tracing::debug!(
                    "destination exists but is not a directory, skipping subtree (--ignore-existing)"
                );
                prog.directories_unchanged.inc();
                Ok(DirectoryCreateResult::Skipped)
            } else if settings.overwrite {
                // not a directory but overwrite is enabled - remove fd-relatively and create.
                tracing::info!("destination is not a directory, removing and creating a new one");
                remove_existing_dst(
                    dst_parent,
                    dst_name,
                    dst,
                    dst_handle.into_removal_snapshot(),
                    settings,
                )
                .await?;
                let dir = make_admitted_directory(dst_parent, dst_name, credit)
                    .await
                    .with_context(|| format!("cannot create directory {dst:?}"))?;
                // don't increment counter here - will be done during directory finalization
                Ok(DirectoryCreateResult::Created(Arc::new(dir)))
            } else {
                // not a directory and overwrite disabled
                tracing::error!(
                    "Destination {dst:?} exists and is not a directory, use --overwrite to replace"
                );
                Ok(DirectoryCreateResult::Failed)
            }
        }
        Err(error) => {
            tracing::error!("Failed to create directory {dst:?}: {error:#}");
            Err(anyhow::Error::new(error).context(format!("cannot create directory {dst:?}")))
        }
    }
}

/// Create a symlink fd-relative on the PARENT's held `Dir`, handling overwrite logic, and apply
/// its metadata through the created link's own pinned handle.
///
/// Creation goes through `dst_parent.symlink_at(dst_name, target)` (`symlinkat` relative to the
/// pinned parent fd), which fails with `EEXIST` on any pre-existing entry (never following it);
/// the returned handle pins the link inode for race-free metadata application. Overwrite removal
/// is fd-relative via [`remove_existing_dst`]. A privileged destination therefore cannot be
/// redirected by a concurrent symlink swap of the parent into creating a link outside the
/// destination tree.
async fn create_symlink(
    settings: &common::copy::Settings,
    preserve: &common::preserve::Settings,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst: &std::path::Path,
    target: &std::path::Path,
    metadata: &remote::protocol::Metadata,
) -> anyhow::Result<()> {
    let prog = progress();
    // fast path: the destination slot is empty, create the link directly.
    match dst_parent.symlink_at(dst_name, target).await {
        Ok(link_handle) => {
            common::safedir::set_symlink_metadata_fd(
                preserve,
                metadata,
                &link_handle,
                common::Side::Destination,
            )
            .await
            .with_context(|| format!("failed setting symlink metadata on {dst:?}"))?;
            prog.symlinks_created.inc();
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            if settings.ignore_existing {
                tracing::debug!("destination exists, skipping symlink (--ignore-existing)");
                prog.symlinks_unchanged.inc();
                return Ok(());
            }
            if !settings.overwrite {
                return Err(
                    anyhow::Error::new(error).context(format!("failed creating symlink {dst:?}"))
                );
            }
            // classify the existing entry through the parent fd (O_NOFOLLOW).
            let dst_handle = dst_parent
                .child(dst_name)
                .await
                .with_context(|| format!("failed reading metadata from dst: {dst:?}"))?;
            if dst_handle.kind() == common::walk::EntryKind::Symlink {
                let dst_link = dst_parent
                    .read_link_at(dst_name)
                    .await
                    .with_context(|| format!("failed reading dst symlink: {dst:?}"))?;
                if *target == dst_link {
                    tracing::debug!(
                        "destination is a symlink and points to the same location as source"
                    );
                    if preserve.symlink.any()
                        && !common::filecmp::metadata_equal(
                            &settings.overwrite_compare,
                            metadata,
                            dst_handle.meta(),
                        )
                    {
                        tracing::debug!("destination metadata is different, updating");
                        common::safedir::set_symlink_metadata_fd(
                            preserve,
                            metadata,
                            &dst_handle,
                            common::Side::Destination,
                        )
                        .await
                        .with_context(|| format!("failed setting symlink metadata on {dst:?}"))?;
                        prog.symlinks_removed.inc();
                        prog.symlinks_created.inc();
                        return Ok(());
                    }
                    tracing::debug!("destination symlink is identical, skipping");
                    prog.symlinks_unchanged.inc();
                    return Ok(());
                }
                tracing::info!(
                    "destination is a symlink but points to a different location, removing"
                );
            } else {
                tracing::info!("destination is not a symlink, removing");
            }
            // remove the conflicting entry fd-relatively, then create the link.
            remove_existing_dst(
                dst_parent,
                dst_name,
                dst,
                dst_handle.into_removal_snapshot(),
                settings,
            )
            .await?;
            let link_handle = dst_parent
                .symlink_at(dst_name, target)
                .await
                .with_context(|| format!("failed creating symlink {dst:?}"))?;
            common::safedir::set_symlink_metadata_fd(
                preserve,
                metadata,
                &link_handle,
                common::Side::Destination,
            )
            .await
            .with_context(|| format!("failed setting symlink metadata on {dst:?}"))?;
            prog.symlinks_created.inc();
            Ok(())
        }
        Err(error) => {
            Err(anyhow::Error::new(error).context(format!("failed creating symlink {dst:?}")))
        }
    }
}

/// Flush a directory's manifest chunks and `DirectoryReady` contiguously under the control send lock.
async fn send_directory_ready(
    control_send: &remote::streams::BoxedSharedSendStream,
    data_pool: &DataConnectionPool,
    src: &std::path::Path,
    dst: &std::path::Path,
    existing: Vec<remote::protocol::ExistingEntry>,
    manifest_complete: bool,
) -> anyhow::Result<()> {
    let manifest_entries = existing.len();
    common::timing_scope!("destination.manifest.flush")
        .measure(async {
            let chunks = remote::protocol::chunk_manifest(
                existing,
                remote::protocol::MANIFEST_CHUNK_BYTE_BUDGET,
            );
            {
                let mut stream = control_send.lock().await;
                for entries in chunks {
                    let chunk_msg = remote::protocol::DestinationMessage::DirectoryManifestChunk {
                        dst: dst.to_path_buf(),
                        entries,
                    };
                    stream
                        .send_batch_message(&chunk_msg)
                        .await
                        .map_err(|error| classify_control_reply_error(error, data_pool))?;
                }
                let message = remote::protocol::DestinationMessage::DirectoryReady {
                    src: src.to_path_buf(),
                    dst: dst.to_path_buf(),
                    manifest_complete,
                };
                stream
                    .send_control_message(&message)
                    .await
                    .map_err(|error| classify_control_reply_error(error, data_pool))
                    .context("Failed to send DirectoryReady")?;
            }
            anyhow::Ok(())
        })
        .await?;
    tracing::info!(
        "Sent DirectoryReady: {:?} -> {:?} (manifest={}, complete={})",
        src,
        dst,
        manifest_entries,
        manifest_complete
    );
    Ok(())
}

/// Flush a directory's manifest and Ready contiguously, then evaluate finalization.
/// Release the send lock before recording Ready and awaiting any resulting finalization.
/// Finalization publishes logical completion for the control receiver's terminal send.
async fn announce_directory_ready(
    directory_tracker: &directory_tracker::SharedDirectoryTracker,
    control_send: &remote::streams::BoxedSharedSendStream,
    data_pool: &DataConnectionPool,
    src: &std::path::Path,
    dst: &std::path::Path,
    existing: Vec<remote::protocol::ExistingEntry>,
    manifest_complete: bool,
) -> anyhow::Result<()> {
    send_directory_ready(
        control_send,
        data_pool,
        src,
        dst,
        existing,
        manifest_complete,
    )
    .await?;
    directory_tracker
        .mark_announced(dst)
        .await
        .context("Failed to complete announced directory")?;
    Ok(())
}

async fn wait_for_directory_parent(
    tracker: &directory_tracker::SharedDirectoryTracker,
    pool: &DataConnectionPool,
    dst: &std::path::Path,
) -> anyhow::Result<Option<Arc<Dir>>> {
    let mut creation = tracker.with_state(|state| state.parent_creation(dst))?;
    common::timing_scope!("destination.directory.wait_parent")
        .measure(async {
            loop {
                let state = creation.borrow_and_update().clone();
                match state {
                    directory_tracker::DirectoryCreation::Created(dir) => return Ok(Some(dir)),
                    directory_tracker::DirectoryCreation::Rejected => return Ok(None),
                    directory_tracker::DirectoryCreation::Pending => {}
                }
                tokio::select! {
                    biased;
                    () = pool.shutdown.cancelled() => return Err(ControlReplyDuringTeardown.into()),
                    result = creation.changed() => {
                        // an abandoned creator owns the real cause; dependent cancellation must not
                        // race it into the error collector with a synthetic missing-parent error
                        if result.is_err() { return Err(ControlReplyDuringTeardown.into()); }
                    }
                }
            }
        })
        .await
}

struct DirectoryAnnouncement<'a> {
    src: &'a std::path::Path,
    dst: &'a std::path::Path,
    was_created: bool,
    build_slot: Arc<tokio::sync::Semaphore>,
    manifest_cap: usize,
    lookup_concurrency: std::num::NonZeroUsize,
}

async fn announce_registered_directory(
    settings: &common::copy::Settings,
    tracker: &directory_tracker::SharedDirectoryTracker,
    send: &remote::streams::BoxedSharedSendStream,
    pool: &DataConnectionPool,
    dir: &Arc<Dir>,
    info: DirectoryAnnouncement<'_>,
) -> anyhow::Result<()> {
    if !info.was_created && (settings.overwrite || settings.ignore_existing) {
        {
            // one manifest is built and flushed at a time so manifest chunks for different
            // directories never interleave before their DirectoryReady; release the slot
            // before mark_announced so recursive --delete pruning does not block other
            // manifests
            let _slot = common::timing_scope!("destination.manifest.wait_build")
                .measure(info.build_slot.acquire_owned())
                .await
                .context("manifest build admission closed")?;
            let (existing, manifest_complete) =
                build_existing_manifest(dir, info.manifest_cap, info.lookup_concurrency).await;
            send_directory_ready(send, pool, info.src, info.dst, existing, manifest_complete)
                .await?;
        }
        tracker
            .mark_announced(info.dst)
            .await
            .context("Failed to complete announced directory")?;
    } else {
        // a freshly created directory has an authoritatively empty manifest; a reused
        // directory without overwrite/ignore-existing skips manifest building altogether.
        announce_directory_ready(
            tracker,
            send,
            pool,
            info.src,
            info.dst,
            Vec::new(),
            info.was_created,
        )
        .await?;
    }
    Ok(())
}

async fn reject_and_skip_directory(
    tracker: &directory_tracker::SharedDirectoryTracker,
    pool: &DataConnectionPool,
    admission: &mut Option<directory_tracker::DirectoryAdmission>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    src: &std::path::Path,
    dst: &std::path::Path,
) -> anyhow::Result<()> {
    tracker
        .reject_directory(admission.take().expect("owned directory admission"), permit)
        .await?;
    tracker
        .send_directory_skipped(src, dst)
        .await
        .map_err(|error| classify_control_reply_error(error, pool))
}

#[expect(
    clippy::too_many_arguments,
    reason = "coordinates directory creation, manifest inventory, control replies, and admission permits"
)]
async fn prepare_and_announce_directory(
    settings: &common::copy::Settings,
    tracker: &directory_tracker::SharedDirectoryTracker,
    send: &remote::streams::BoxedSharedSendStream,
    pool: &DataConnectionPool,
    errors: &common::error_collector::ErrorCollector,
    admission: &mut Option<directory_tracker::DirectoryAdmission>,
    src: &std::path::Path,
    dst: &std::path::Path,
    metadata: remote::protocol::Metadata,
    is_root: bool,
    keep_if_empty: bool,
    slots: Arc<tokio::sync::Semaphore>,
    build_slot: Arc<tokio::sync::Semaphore>,
    manifest_cap: usize,
    lookup_concurrency: std::num::NonZeroUsize,
    credit: Option<Arc<resources::DirectoryLease>>,
) -> anyhow::Result<()> {
    let prog = progress();
    let _ops_guard = prog.ops.guard();
    let parent = if is_root {
        None
    } else {
        wait_for_directory_parent(tracker, pool, dst).await?
    };
    if !is_root && parent.is_none() {
        return reject_and_skip_directory(tracker, pool, admission, None, src, dst).await;
    }
    let permit = common::timing_scope!("destination.directory.wait_prepare")
        .measure(slots.acquire_owned())
        .await
        .context("directory preparation admission closed")?;
    let result = common::timing_scope!("destination.directory.prepare")
        .measure(async {
            let (parent, name) = match parent {
                Some(parent) => (parent, destination_child_name(dst)?),
                None => resolve_root_destination(tracker, dst)
                    .await
                    .context("failed resolving destination parent directory")?,
            };
            create_directory_admitted(settings, &parent, name, dst, credit.clone()).await
        })
        .await;
    let result = match result {
        Ok(DirectoryCreateResult::Failed) => Err(anyhow::anyhow!(
            "destination {dst:?} exists and is not a directory, use --overwrite to replace"
        )),
        result => result,
    };
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            tracing::error!("Failed to create directory {dst:?}: {error:#}");
            if settings.fail_early {
                return Err(error);
            }
            errors.push(error);
            DirectoryCreateResult::Failed
        }
    };
    let was_created = matches!(result, DirectoryCreateResult::Created(_));
    let resolved = match result {
        DirectoryCreateResult::Created(dir) => Some((dir, None)),
        DirectoryCreateResult::AlreadyExisted(dir, lockdown) => {
            Some((dir, lockdown.map(|lock| *lock)))
        }
        DirectoryCreateResult::Skipped | DirectoryCreateResult::Failed => None,
    };
    if let Some((dir, lockdown)) = resolved {
        tracker
            .register_directory(
                admission.take().expect("owned directory admission"),
                dir.clone(),
                metadata,
                was_created,
                keep_if_empty,
                lockdown,
            )
            .map_err(|error| {
                if error.is::<directory_tracker::DirectoryRegistrationDuringTeardown>() {
                    error.context(ControlReplyDuringTeardown)
                } else {
                    error
                }
            })?;
        drop(permit);
        announce_registered_directory(
            settings,
            tracker,
            send,
            pool,
            &dir,
            DirectoryAnnouncement {
                src,
                dst,
                was_created,
                build_slot,
                manifest_cap,
                lookup_concurrency,
            },
        )
        .await?;
    } else {
        reject_and_skip_directory(tracker, pool, admission, Some(permit), src, dst).await?;
    }
    Ok(())
}

/// Identifies a failure to decode or apply a control message, independent of stream teardown.
#[derive(Debug, thiserror::Error)]
#[error("source control message failed")]
struct ControlMessageFailure;

/// Identifies a reply transport failure observed after destination teardown began.
#[derive(Debug, thiserror::Error)]
#[error("control reply interrupted by destination teardown")]
struct ControlReplyDuringTeardown;

fn classify_control_reply_error(error: anyhow::Error, pool: &DataConnectionPool) -> anyhow::Error {
    // classify at the send site: a filesystem failure with the same errno must stay fatal.
    if pool.shutdown.is_cancelled() && is_peer_closure(&error) {
        error.context(ControlReplyDuringTeardown)
    } else {
        error
    }
}

const DIRECTORY_RELEASE_BATCH_SIZE: usize = 64;

async fn flush_directory_releases(
    lifetimes: &mut resources::DirectoryLifetimes,
    first_release: resources::Released,
    send: &remote::streams::BoxedSharedSendStream,
    pool: &DataConnectionPool,
) -> anyhow::Result<()> {
    // bound writer ownership while draining only notifications that are already available
    let mut batch = Vec::with_capacity(DIRECTORY_RELEASE_BATCH_SIZE);
    batch.push(first_release);
    while batch.len() < DIRECTORY_RELEASE_BATCH_SIZE {
        let Some(next) = lifetimes.try_next_release() else {
            break;
        };
        batch.push(next);
    }
    let messages: Vec<_> = batch
        .iter()
        .map(
            |entry| remote::protocol::DestinationMessage::DirectoryReleased {
                src: entry.pair.src.clone(),
                dst: entry.pair.dst.clone(),
            },
        )
        .collect();
    send.lock()
        .await
        .send_control_messages(&messages)
        .await
        .map_err(|error| classify_control_reply_error(error, pool))
        .context("failed to release destination directory capacity")
        .map_err(|error| {
            if is_peer_closure(&error) || error.is::<ControlReplyDuringTeardown>() {
                error
            } else {
                error.context(ControlMessageFailure)
            }
        })?;
    // no lifetime retires until the entire batch has been flushed successfully
    for entry in &batch {
        lifetimes
            .acknowledged(entry)
            .context(ControlMessageFailure)?;
    }
    Ok(())
}

fn destination_done_eligible(
    directory_tracker: &directory_tracker::SharedDirectoryTracker,
    directory_lifetimes: Option<&resources::DirectoryLifetimes>,
    hash_jobs_empty: bool,
) -> bool {
    directory_tracker.with_state(|state| state.is_done())
        && directory_lifetimes.is_none_or(resources::DirectoryLifetimes::is_empty)
        && hash_jobs_empty
}

/// Sets a shared blocking-hash cancellation flag on every exit path, including external task drop.
struct CancelOnDrop(Arc<std::sync::atomic::AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

async fn close_admitted_file(file: std::fs::File) {
    let _ = common::safedir::run_fd_admitted_blocking(move || {
        drop(file);
        Ok(())
    })
    .await;
}

async fn hash_admitted_file(
    dst_file: std::fs::File,
    chunk_size: u64,
    size: u64,
    pool: &DataConnectionPool,
    hash_cancel: &Arc<std::sync::atomic::AtomicBool>,
) -> anyhow::Result<remote::protocol::ContentHashOutcome> {
    let iops_ok = tokio::select! {
        biased;
        () = pool.shutdown.cancelled() => false,
        () = common::timing_scope!(trace, "destination.file.wait_iops")
            .measure(
                throttle::get_file_iops_tokens(chunk_size, size)
                    .instrument(tracing::trace_span!("iops_throttle", size)),
            ) => true,
    };
    if !iops_ok {
        close_admitted_file(dst_file).await;
        return Err(anyhow::Error::from(ControlReplyDuringTeardown));
    }
    let cancel_flag = hash_cancel.clone();
    let mut hash_fut = std::pin::pin!(common::safedir::run_fd_admitted_blocking(move || {
        let mut dst_file = dst_file;
        let res = common::filecmp::blake3_file_sync(&mut dst_file, size, Some(&cancel_flag));
        drop(dst_file);
        res
    }));
    let res = tokio::select! {
        biased;
        () = pool.shutdown.cancelled() => {
            hash_cancel.store(true, std::sync::atomic::Ordering::Relaxed);
            let _ = hash_fut.as_mut().await;
            return Err(anyhow::Error::from(ControlReplyDuringTeardown));
        }
        res = &mut hash_fut => res,
    };
    match res {
        Ok(Some(digest)) => Ok(remote::protocol::ContentHashOutcome::Digest(digest)),
        Ok(None) | Err(_) => Ok(remote::protocol::ContentHashOutcome::Mismatch),
    }
}

async fn send_content_hash_response(
    send: &remote::streams::BoxedSharedSendStream,
    pool: &DataConnectionPool,
    id: u64,
    outcome: remote::protocol::ContentHashOutcome,
) -> anyhow::Result<()> {
    let reply = remote::protocol::DestinationMessage::ContentHashResponse { id, outcome };
    let mut locked = tokio::select! {
        biased;
        () = pool.shutdown.cancelled() => return Err(ControlReplyDuringTeardown.into()),
        guard = send.lock() => guard,
    };
    if pool.shutdown.is_cancelled() {
        return Err(ControlReplyDuringTeardown.into());
    }
    tokio::select! {
        biased;
        () = pool.shutdown.cancelled() => return Err(ControlReplyDuringTeardown.into()),
        res = locked.send_control_message(&reply) => {
            res.map_err(|error| classify_control_reply_error(error, pool))
                .context("Failed to send ContentHashResponse")?;
        }
    }
    Ok(())
}

/// Evaluate one `ContentHashRequest` against the destination's pinned parent directory and reply
/// with `DestinationMessage::ContentHashResponse`.
///
/// Never mutates disk and never fails the transfer on local destination file-open/read errors:
/// missing, non-regular, unreadable, or size-drifting files reply `ContentHashOutcome::Mismatch`
/// so the source transfers the file and `process_single_file` remains the single authority for
/// replacement and error reporting.
#[expect(
    clippy::too_many_arguments,
    reason = "handles one content-hash request with settings, tracker, control stream, cancellation flag, and metadata"
)]
async fn handle_content_hash_request(
    settings: &common::copy::Settings,
    tracker: &directory_tracker::SharedDirectoryTracker,
    send: &remote::streams::BoxedSharedSendStream,
    pool: &DataConnectionPool,
    hash_cancel: Arc<std::sync::atomic::AtomicBool>,
    id: u64,
    dst: std::path::PathBuf,
    size: u64,
    metadata: remote::protocol::Metadata,
    parent_dir: Option<Arc<Dir>>,
) -> anyhow::Result<()> {
    let open_file_guard = tokio::select! {
        biased;
        () = pool.shutdown.cancelled() => return Err(ControlReplyDuringTeardown.into()),
        guard = common::timing_scope!(trace, "destination.file.wait_open")
            .measure(throttle::open_file_permit().instrument(tracing::trace_span!("open_file_permit"))) => guard,
    };
    let req_src_meta = remote::protocol::FileMetadata {
        metadata: &metadata,
        size,
    };
    let outcome: remote::protocol::ContentHashOutcome =
        common::safedir::with_fd_admission(open_file_guard.admission(), async {
            let (dst_parent, dst_name) = if let Some(dir) = parent_dir {
                match destination_child_name(&dst) {
                    Ok(name) => (dir, name),
                    Err(_) => return Ok(remote::protocol::ContentHashOutcome::Mismatch),
                }
            } else {
                let resolved = tokio::select! {
                    biased;
                    () = pool.shutdown.cancelled() => return Err(ControlReplyDuringTeardown.into()),
                    res = resolve_root_destination(tracker, &dst) => res,
                };
                match resolved {
                    Ok(resolved) => resolved,
                    Err(_) => return Ok(remote::protocol::ContentHashOutcome::Mismatch),
                }
            };
            let opened = tokio::select! {
                biased;
                () = pool.shutdown.cancelled() => return Err(ControlReplyDuringTeardown.into()),
                res = dst_parent.open_file_read(dst_name) => res,
            };
            match opened {
                Ok((dst_file, dst_meta)) => {
                    match common::copy::classify_overwrite_skip(
                        &settings.overwrite_compare,
                        settings.overwrite_filter,
                        false,
                        &req_src_meta,
                        Some(common::copy::ExistingDst {
                            meta: &dst_meta,
                            is_file: true,
                        }),
                    ) {
                        common::copy::OverwriteSkipDecision::Skip => {
                            close_admitted_file(dst_file).await;
                            Ok(remote::protocol::ContentHashOutcome::Skip)
                        }
                        common::copy::OverwriteSkipDecision::Transfer => {
                            close_admitted_file(dst_file).await;
                            Ok(remote::protocol::ContentHashOutcome::Mismatch)
                        }
                        common::copy::OverwriteSkipDecision::CheckContent => {
                            hash_admitted_file(dst_file, settings.chunk_size, size, pool, &hash_cancel)
                                .await
                        }
                    }
                }
                Err(err)
                    if err.kind() == std::io::ErrorKind::PermissionDenied
                        && settings.overwrite_filter
                            == Some(common::copy::OverwriteFilter::Newer) =>
                {
                    // preserve --overwrite-filter=newer even when dst is mode 0000
                    let child = tokio::select! {
                        biased;
                        () = pool.shutdown.cancelled() => return Err(ControlReplyDuringTeardown.into()),
                        res = dst_parent.child(dst_name) => res,
                    };
                    if let Ok(handle) = child
                        && handle.kind() == common::walk::EntryKind::File
                        && common::filecmp::dest_is_newer(&req_src_meta, handle.meta())
                    {
                        Ok(remote::protocol::ContentHashOutcome::Skip)
                    } else {
                        Ok(remote::protocol::ContentHashOutcome::Mismatch)
                    }
                }
                Err(_) => Ok(remote::protocol::ContentHashOutcome::Mismatch),
            }
        })
        .await?;
    drop(open_file_guard);
    send_content_hash_response(send, pool, id, outcome).await
}

struct DryRunDeleteFrame {
    dst: std::path::PathBuf,
    relative_dir: std::path::PathBuf,
    dir: Option<Arc<Dir>>,
    keep_names: std::collections::HashSet<std::ffi::OsString>,
    seen_children: std::collections::HashSet<std::ffi::OsString>,
    has_error: bool,
}

/// Depth-first state for `--dry-run --delete` preview on the destination.
///
/// Mirrors the source's `dry_run_traverse_fd` recursion stack: holds read-only `O_NOFOLLOW`
/// destination directory descriptors (pinned to the trusted root parent) without modifying disk,
/// collects source keep-names per directory, previews removals via
/// [`common::delete::prune_remote_directory`], and propagates subtree errors upward so ancestors
/// skip pruning.
#[derive(Default)]
struct DryRunDeleteState {
    root_seen: bool,
    stack: Vec<DryRunDeleteFrame>,
}

impl DryRunDeleteState {
    async fn begin_dir(
        &mut self,
        dst: &std::path::Path,
        is_root: bool,
        fail_early: bool,
        error_collector: &common::error_collector::ErrorCollector,
    ) -> anyhow::Result<()> {
        let (relative_dir, open_result) = if is_root {
            anyhow::ensure!(
                !self.root_seen && self.stack.is_empty(),
                "unexpected root DryRunDeleteDirBegin for {dst:?}"
            );
            self.root_seen = true;
            let (parent_path, name) = common::safedir::split_parent_and_name(dst)
                .ok_or_else(|| anyhow::anyhow!("dry-run delete root {dst:?} has no parent/name"))?;
            let open_result = match common::safedir::open_preview_operand_parent(
                parent_path,
                common::Side::Destination,
            )
            .await
            {
                Ok(parent) => common::safedir::open_preview_entry(&parent, name, true)
                    .await
                    .with_context(|| {
                        format!("cannot open destination {dst:?} for --dry-run --delete")
                    }),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    Ok(common::safedir::PreviewEntry::Missing)
                }
                Err(error) => Err(anyhow::Error::new(error).context(format!(
                    "cannot open destination parent {parent_path:?} for --dry-run --delete"
                ))),
            };
            (std::path::PathBuf::new(), open_result)
        } else {
            let parent = self.stack.last_mut().ok_or_else(|| {
                anyhow::anyhow!("non-root DryRunDeleteDirBegin for {dst:?} without open parent")
            })?;
            let (parent_path, name) = destination_parent_and_name(dst)?;
            anyhow::ensure!(
                parent_path == parent.dst.as_path(),
                "DryRunDeleteDirBegin {dst:?} does not match active parent {:?}",
                parent.dst
            );
            anyhow::ensure!(
                parent.seen_children.insert(name.to_os_string()),
                "duplicate DryRunDeleteDirBegin for {dst:?}"
            );
            let relative_dir = parent.relative_dir.join(name);
            let open_result = match &parent.dir {
                Some(parent_dir) => common::safedir::open_preview_entry(parent_dir, name, true)
                    .await
                    .with_context(|| {
                        format!("cannot open destination {dst:?} for --dry-run --delete")
                    }),
                None => Ok(common::safedir::PreviewEntry::Missing),
            };
            (relative_dir, open_result)
        };
        let (dir, has_error) = match open_result {
            Ok(common::safedir::PreviewEntry::Directory(preview)) => (preview.readable(), false),
            Ok(
                common::safedir::PreviewEntry::Missing
                | common::safedir::PreviewEntry::NonDirectory
                | common::safedir::PreviewEntry::Unavailable,
            ) => (None, false),
            Err(error) => {
                tracing::error!("{error:#}");
                if fail_early {
                    return Err(error);
                }
                error_collector.push(error);
                (None, true)
            }
        };
        self.stack.push(DryRunDeleteFrame {
            dst: dst.to_path_buf(),
            relative_dir,
            dir,
            keep_names: std::collections::HashSet::new(),
            seen_children: std::collections::HashSet::new(),
            has_error,
        });
        Ok(())
    }

    fn record_keep_names(
        &mut self,
        dst: &std::path::Path,
        names: &[std::path::PathBuf],
    ) -> anyhow::Result<()> {
        let frame = self.stack.last_mut().ok_or_else(|| {
            anyhow::anyhow!("DryRunDeleteKeepNames for {dst:?} without active directory")
        })?;
        anyhow::ensure!(
            frame.dst == dst,
            "DryRunDeleteKeepNames for {dst:?} does not match active directory {:?}",
            frame.dst
        );
        for name in names {
            frame
                .keep_names
                .insert(directory_tracker::validate_keep_name(name)?);
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "closes a dry-run delete frame with delete settings, mode, tracker, and error collector"
    )]
    async fn end_dir(
        &mut self,
        dst: &std::path::Path,
        delete_authorized: bool,
        delete_settings: common::copy::DeleteSettings,
        dry_run_mode: common::config::DryRunMode,
        settings: &common::copy::Settings,
        directory_tracker: &directory_tracker::SharedDirectoryTracker,
        error_collector: &common::error_collector::ErrorCollector,
    ) -> anyhow::Result<()> {
        let top = self.stack.last().ok_or_else(|| {
            anyhow::anyhow!("DryRunDeleteDirEnd for {dst:?} without active directory")
        })?;
        anyhow::ensure!(
            top.dst == dst,
            "DryRunDeleteDirEnd for {dst:?} does not match active directory {:?}",
            top.dst
        );
        let frame = self.stack.pop().expect("validated non-empty stack");
        let mut prune_errored = false;
        if delete_authorized && !frame.has_error {
            if let Some(dir) = frame.dir {
                // box the recursive rm/walk future so process_control_stream stays compact on
                // debug thread stacks
                let prune_result = Box::pin(common::task_scope::scope_dry_run_tracing(
                    common::task_scope::scope_tasks(common::delete::prune_remote_directory(
                        progress(),
                        &dir,
                        &frame.relative_dir,
                        &frame.keep_names,
                        delete_settings,
                        settings.filter.as_ref(),
                        settings.fail_early,
                        Some(dry_run_mode),
                    )),
                ))
                .await;
                match prune_result {
                    Ok(removed) => {
                        directory_tracker.with_state(|state| state.add_dry_run_rm_summary(removed));
                    }
                    Err(err) => {
                        directory_tracker
                            .with_state(|state| state.add_dry_run_rm_summary(err.summary));
                        let err = err.source.context(format!(
                            "failed previewing --delete pruning in {:?}",
                            frame.dst
                        ));
                        tracing::error!("{err:#}");
                        if settings.fail_early {
                            return Err(err);
                        }
                        error_collector.push(err);
                        prune_errored = true;
                    }
                }
            }
        } else if frame.dir.is_some() {
            tracing::warn!(
                "skipping --delete pruning of {:?} because entry processing failed or did not provide complete exact names",
                frame.dst
            );
        }
        if let Some(parent) = self.stack.last_mut()
            && (!delete_authorized || frame.has_error || prune_errored)
        {
            parent.has_error = true;
        }
        Ok(())
    }

    fn finish_discovery(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.stack.is_empty(),
            "DiscoveryComplete with {} unclosed dry-run delete directories",
            self.stack.len()
        );
        Ok(())
    }
}

/// The control receiver of the destination.
///
/// It handles the source's messages one at a time and is the only sender of `DestinationDone`
/// ([`directory_tracker::SharedDirectoryTracker::send_destination_done`]). Between messages it
/// passes directory releases on to the source, in batches of at most
/// [`DIRECTORY_RELEASE_BATCH_SIZE`]. A release can unblock the source's discovery without another
/// message from it, so the receiver also waits for releases, and for completion, while it waits
/// for the next message.
///
/// It returns when `DestinationDone` is sent, when the source's stream ends, on an error, or when
/// the shared shutdown is cancelled. Before it returns it always joins the directory jobs it
/// started: after `DestinationDone` it lets them finish, in every other case it cancels the shared
/// shutdown and aborts them first. A panic in the receiver is caught and reported as a control
/// failure, so the joining happens then as well.
struct ControlLoopState<'a> {
    directory_limits: Option<remote::protocol::DirectoryLimits>,
    settings: &'a common::copy::Settings,
    overwrite_manifest_max_entries: usize,
    manifest_lookup_concurrency: std::num::NonZeroUsize,
    max_directory_jobs: std::num::NonZeroUsize,
    preserve: &'a common::preserve::Settings,
    directory_tracker: directory_tracker::SharedDirectoryTracker,
    control_send_stream: remote::streams::BoxedSharedSendStream,
    data_pool: std::sync::Arc<DataConnectionPool>,
    error_collector: std::sync::Arc<common::error_collector::ErrorCollector>,
    directory_jobs: tokio::task::JoinSet<()>,
    hash_jobs: tokio::task::JoinSet<()>,
    hash_cancel: Arc<std::sync::atomic::AtomicBool>,
    directory_lifetimes: Option<resources::DirectoryLifetimes>,
    dry_run_delete: Option<DryRunDeleteState>,
    preparation_slots: Arc<tokio::sync::Semaphore>,
    manifest_build_slot: Arc<tokio::sync::Semaphore>,
}

impl ControlLoopState<'_> {
    async fn handle_directory_begin(
        &mut self,
        directory_class: remote::protocol::DirectoryClass,
        src: &std::path::Path,
        dst: &std::path::Path,
        metadata: &remote::protocol::Metadata,
        is_root: bool,
        keep_if_empty: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.settings.dry_run.is_none(),
            "unexpected DirectoryBegin during --dry-run"
        );
        while self.directory_jobs.len() >= self.max_directory_jobs.get() {
            let joined = tokio::select! {
                biased;
                () = self.data_pool.shutdown.cancelled() => return Ok(()),
                joined = common::timing_scope!("destination.directory.wait_job")
                    .measure(self.directory_jobs.join_next()) => joined,
            };
            if let Some(joined) = joined {
                reap_control_job(
                    "directory announcer",
                    joined,
                    &self.directory_tracker,
                    &self.error_collector,
                )
                .await;
            }
        }
        let directory_credit = self
            .directory_lifetimes
            .as_mut()
            .map(|lifetimes| lifetimes.admit(src, dst, directory_class))
            .transpose()?;
        let admission = self
            .directory_tracker
            .with_state(|state| state.admit_directory(dst, is_root))?;
        let tracker = self.directory_tracker.clone();
        let send = self.control_send_stream.clone();
        let pool = self.data_pool.clone();
        let errors = self.error_collector.clone();
        let settings = self.settings.clone();
        let slots = self.preparation_slots.clone();
        let build_slot = self.manifest_build_slot.clone();
        let manifest_cap = self.overwrite_manifest_max_entries;
        let lookup_concurrency = self.manifest_lookup_concurrency;
        let (src, dst, metadata) = (src.to_path_buf(), dst.to_path_buf(), metadata.clone());
        common::task_scope::spawn_tracked(&mut self.directory_jobs, async move {
            // retain the creation claim outside the fallible/unwind future so the
            // primary cause is recorded before an abandoned publication wakes children
            let mut admission = Some(admission);
            let announcement = async {
                tokio::select! {
                    biased;
                    () = pool.shutdown.cancelled() => Err(ControlReplyDuringTeardown.into()),
                    result = prepare_and_announce_directory(
                        &settings,
                        &tracker,
                        &send,
                        &pool,
                        &errors,
                        &mut admission,
                        &src,
                        &dst,
                        metadata,
                        is_root,
                        keep_if_empty,
                        slots,
                        build_slot,
                        manifest_cap,
                        lookup_concurrency,
                        directory_credit,
                    ) => result,
                }
            };
            publish_control_job_failure("directory announcer", &tracker, &errors, announcement)
                .await;
        });
        Ok(())
    }

    async fn handle_symlink(
        &self,
        src: &std::path::Path,
        dst: &std::path::Path,
        target: &std::path::Path,
        metadata: &remote::protocol::Metadata,
        is_root: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.settings.dry_run.is_none(),
            "unexpected Symlink during --dry-run"
        );
        self.directory_tracker.with_state(|state| {
            state.ensure_discovering()?;
            if is_root {
                state.observe_root()?;
            }
            anyhow::Ok(())
        })?;
        let prog = progress();
        let _ops_guard = prog.ops.guard();
        let parent = if is_root {
            None
        } else {
            wait_for_directory_parent(&self.directory_tracker, &self.data_pool, dst).await?
        };
        let has_failed_ancestor = !is_root && parent.is_none();
        if has_failed_ancestor {
            tracing::warn!("Skipping symlink {:?} - ancestor failed to create", dst);
            // still count as a processed child entry for the parent
            if !is_root {
                let (parent, name) = destination_parent_and_name(dst)?;
                self.directory_tracker
                    .process_child_outcome(parent, Some(name), false)
                    .await
                    .context("Failed to update parent tracker for skipped symlink")?;
            }
            return Ok(());
        }
        // resolve the destination parent's held fd (for the root, open the trusted
        // parent via open_parent_dir), then create the symlink fd-relative on it.
        let resolved = match parent {
            Some(parent) => destination_child_name(dst).map(|name| (parent, name)),
            None => resolve_root_destination(&self.directory_tracker, dst).await,
        };
        let result = match resolved {
            Ok((dst_parent, dst_name)) => {
                create_symlink(
                    self.settings,
                    self.preserve,
                    &dst_parent,
                    dst_name,
                    dst,
                    target,
                    metadata,
                )
                .await
            }
            Err(e) => Err(e.context("failed resolving destination parent directory")),
        };
        let symlink_ok = result.is_ok();
        if let Err(e) = result {
            tracing::error!("Failed to create symlink {:?} -> {:?}: {:#}", src, dst, e);
            if self.settings.fail_early {
                return Err(e);
            }
            self.error_collector.push(e);
        }
        // mark root symlink complete
        if is_root {
            self.directory_tracker
                .with_state(directory_tracker::DirectoryTracker::set_root_complete);
        }
        // count this symlink as a processed child entry for its parent
        if !is_root {
            let (parent, name) = destination_parent_and_name(dst)?;
            self.directory_tracker
                .process_child_outcome(parent, Some(name), symlink_ok)
                .await
                .context("Failed to update parent tracker for symlink")?;
        }
        Ok(())
    }

    fn handle_content_hash(
        &mut self,
        id: u64,
        dst: std::path::PathBuf,
        size: u64,
        metadata: remote::protocol::Metadata,
        is_root: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.settings.dry_run.is_none(),
            "unexpected ContentHashRequest during --dry-run"
        );
        anyhow::ensure!(
            self.settings.overwrite
                && !self.settings.ignore_existing
                && self.settings.overwrite_compare.content,
            "unexpected ContentHashRequest when content comparison is disabled"
        );
        let parent_dir = if is_root {
            anyhow::ensure!(
                !self
                    .directory_tracker
                    .with_state(|state| state.is_root_observed_or_complete()),
                "ContentHashRequest for root {dst:?} after root item was already observed"
            );
            None
        } else {
            let (parent_path, _) = destination_parent_and_name(&dst)?;
            let dir = self
                .directory_tracker
                .with_state(|state| state.get_dir(parent_path))
                .with_context(|| {
                    format!(
                        "ContentHashRequest for {dst:?} has unknown or unready parent {parent_path:?}"
                    )
                })?;
            Some(dir)
        };
        let settings = self.settings.clone();
        let tracker = self.directory_tracker.clone();
        let send = self.control_send_stream.clone();
        let pool = self.data_pool.clone();
        let errors = self.error_collector.clone();
        let cancel = self.hash_cancel.clone();
        common::task_scope::spawn_tracked(&mut self.hash_jobs, async move {
            let work = handle_content_hash_request(
                &settings, &tracker, &send, &pool, cancel, id, dst, size, metadata, parent_dir,
            );
            publish_control_job_failure("content hash worker", &tracker, &errors, work).await;
        });
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "protocol dispatch table mapping every SourceMessage variant to its handler"
    )]
    async fn dispatch_source_message(
        &mut self,
        source_message: remote::protocol::SourceMessage,
    ) -> anyhow::Result<()> {
        let prog = progress();
        match source_message {
            remote::protocol::SourceMessage::DirectoryBegin {
                admission: directory_class,
                ref src,
                ref dst,
                ref metadata,
                is_root,
                keep_if_empty,
            } => {
                self.handle_directory_begin(
                    directory_class,
                    src,
                    dst,
                    metadata,
                    is_root,
                    keep_if_empty,
                )
                .await?;
            }
            remote::protocol::SourceMessage::DirectoryEnd {
                src,
                dst,
                entry_count,
                delete_authorized,
            } => {
                anyhow::ensure!(
                    self.settings.dry_run.is_none(),
                    "unexpected DirectoryEnd during --dry-run"
                );
                self.directory_tracker
                    .seal_directory_with_delete(&dst, entry_count, delete_authorized)
                    .await?;
                if let Some(lifetimes) = self.directory_lifetimes.as_mut() {
                    lifetimes.ended(&src, &dst)?;
                }
            }
            remote::protocol::SourceMessage::DirectoryExtraKeepNames { ref dst, ref names } => {
                anyhow::ensure!(
                    self.settings.dry_run.is_none(),
                    "unexpected DirectoryExtraKeepNames during --dry-run"
                );
                self.directory_tracker
                    .with_state(|state| state.record_extra_keep_names(dst, names))?;
            }
            remote::protocol::SourceMessage::Symlink {
                ref src,
                ref dst,
                ref target,
                ref metadata,
                is_root,
            } => {
                self.handle_symlink(src, dst, target, metadata, is_root)
                    .await?;
            }
            remote::protocol::SourceMessage::DiscoveryComplete { has_root_item } => {
                tracing::info!(
                    "Received DiscoveryComplete (has_root_item={})",
                    has_root_item
                );
                if let Some(state) = self.dry_run_delete.as_ref() {
                    state.finish_discovery()?;
                }
                self.directory_tracker
                    .with_state(|state| state.finish_discovery(has_root_item))?;
            }
            remote::protocol::SourceMessage::FileSkipped { ref src, ref dst } => {
                anyhow::ensure!(
                    self.settings.dry_run.is_none(),
                    "unexpected FileSkipped during --dry-run"
                );
                tracing::info!("File was skipped by source: {:?} -> {:?}", src, dst);
                let (parent_dir, file_name) = destination_parent_and_name(dst)?;
                self.directory_tracker
                    .process_child_outcome(parent_dir, Some(file_name), false)
                    .await
                    .context("Failed to update tracker for skipped file")?;
            }
            remote::protocol::SourceMessage::FileUnchanged {
                ref src,
                ref dst,
                is_root,
            } => {
                anyhow::ensure!(
                    self.settings.dry_run.is_none(),
                    "unexpected FileUnchanged during --dry-run"
                );
                tracing::info!(
                    "File unchanged, source skipped transfer: {:?} -> {:?}",
                    src,
                    dst
                );
                // destination is authoritative for files_unchanged (matches the drain path
                // in process_single_file).
                if is_root {
                    self.directory_tracker.with_state(|state| {
                        state.observe_root()?;
                        state.set_root_complete();
                        anyhow::Ok(())
                    })?;
                    prog.files_unchanged.inc();
                } else {
                    prog.files_unchanged.inc();
                    let (parent_dir, file_name) = destination_parent_and_name(dst)?;
                    self.directory_tracker
                        .process_child_outcome(parent_dir, Some(file_name), true)
                        .await
                        .context("Failed to update tracker for unchanged file")?;
                }
            }
            remote::protocol::SourceMessage::ContentHashRequest {
                id,
                dst,
                size,
                metadata,
                is_root,
            } => {
                self.handle_content_hash(id, dst, size, metadata, is_root)?;
            }
            remote::protocol::SourceMessage::DryRunReady => {
                if self.directory_limits.is_some() {
                    anyhow::bail!("unexpected DryRunReady message on a non-dry-run transfer");
                }
                tracing::debug!("Received DryRunReady from source");
            }
            remote::protocol::SourceMessage::DryRunDeleteDirBegin { ref dst, is_root } => {
                self.directory_tracker
                    .with_state(|state| state.ensure_discovering())?;
                let Some(state) = self.dry_run_delete.as_mut() else {
                    anyhow::bail!("unexpected DryRunDeleteDirBegin outside --dry-run --delete");
                };
                state
                    .begin_dir(
                        dst,
                        is_root,
                        self.settings.fail_early,
                        &self.error_collector,
                    )
                    .await?;
            }
            remote::protocol::SourceMessage::DryRunDeleteKeepNames { ref dst, ref names } => {
                self.directory_tracker
                    .with_state(|state| state.ensure_discovering())?;
                let Some(state) = self.dry_run_delete.as_mut() else {
                    anyhow::bail!("unexpected DryRunDeleteKeepNames outside --dry-run --delete");
                };
                state.record_keep_names(dst, names)?;
            }
            remote::protocol::SourceMessage::DryRunDeleteDirEnd {
                ref dst,
                delete_authorized,
            } => {
                self.directory_tracker
                    .with_state(|state| state.ensure_discovering())?;
                let (Some(state), Some(delete_settings), Some(dry_run_mode)) = (
                    self.dry_run_delete.as_mut(),
                    self.settings.delete,
                    self.settings.dry_run,
                ) else {
                    anyhow::bail!("unexpected DryRunDeleteDirEnd outside --dry-run --delete");
                };
                Box::pin(state.end_dir(
                    dst,
                    delete_authorized,
                    delete_settings,
                    dry_run_mode,
                    self.settings,
                    &self.directory_tracker,
                    &self.error_collector,
                ))
                .await?;
            }
        }
        Ok(())
    }

    async fn reap_finished_jobs(&mut self) {
        // reap announce/hash tasks that already finished: without this the sets grow by one
        // JoinHandle per entry for the whole copy, and join failures would surface late
        while let Some(joined) = self.directory_jobs.try_join_next() {
            reap_control_job(
                "directory announcer",
                joined,
                &self.directory_tracker,
                &self.error_collector,
            )
            .await;
        }
        while let Some(joined) = self.hash_jobs.try_join_next() {
            reap_control_job(
                "content hash worker",
                joined,
                &self.directory_tracker,
                &self.error_collector,
            )
            .await;
        }
    }

    async fn maybe_send_destination_done(&self) -> anyhow::Result<bool> {
        if destination_done_eligible(
            &self.directory_tracker,
            self.directory_lifetimes.as_ref(),
            self.hash_jobs.is_empty(),
        ) {
            self.directory_tracker
                .send_destination_done()
                .await
                .context(ControlMessageFailure)?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn receive_loop(
        &mut self,
        control_recv_stream: &mut remote::streams::BoxedRecvStream,
    ) -> anyhow::Result<()> {
        loop {
            // release notifications can unblock discovery without another source frame. Keep the
            // same receive future across them: abandoning a partial frame would corrupt decoding.
            let source_message = {
                let receive = control_recv_stream.recv_object::<remote::protocol::SourceMessage>();
                tokio::pin!(receive);
                loop {
                    let releases_drained = self
                        .directory_lifetimes
                        .as_ref()
                        .is_none_or(resources::DirectoryLifetimes::is_empty);
                    let watch_completion = (releases_drained && self.hash_jobs.is_empty())
                        || !self.directory_tracker.with_state(|state| state.is_done());
                    tokio::select! {
                        biased;
                        message = &mut receive => break message,
                        () = self.data_pool.shutdown.cancelled() => {
                            self.hash_cancel.store(true, std::sync::atomic::Ordering::Relaxed);
                            return Ok(());
                        }
                        joined = self.hash_jobs.join_next(), if !self.hash_jobs.is_empty() => {
                            if let Some(joined) = joined {
                                reap_control_job(
                                    "content hash worker",
                                    joined,
                                    &self.directory_tracker,
                                    &self.error_collector,
                                )
                                .await;
                            }
                            if self.maybe_send_destination_done().await? {
                                return Ok(());
                            }
                        }
                        released = async { self.directory_lifetimes.as_mut().expect("enabled directory lifetimes").next_release().await },
                            if self.directory_lifetimes.is_some() => {
                            flush_directory_releases(
                                self.directory_lifetimes.as_mut().unwrap(),
                                released,
                                &self.control_send_stream,
                                &self.data_pool,
                            ).await?;
                            if self.maybe_send_destination_done().await? {
                                return Ok(());
                            }
                        },
                        () = self.directory_tracker.wait_for_completion(), if watch_completion => {
                            if self.maybe_send_destination_done().await? {
                                return Ok(());
                            }
                        },
                    }
                }
            };
            let source_message = source_message
                .map_err(|error| {
                    if is_peer_closure(&error) {
                        error
                    } else {
                        error.context(ControlMessageFailure)
                    }
                })
                .context("Failed to receive source message")?;
            let Some(source_message) = source_message else {
                break;
            };
            self.data_pool.mark_peer_connected();
            // preserve a ready framing error above, but never admit buffered work after teardown
            if self.data_pool.shutdown.is_cancelled() {
                break;
            }
            self.reap_finished_jobs().await;
            // protocol bookkeeping must not queue behind filesystem rate admission; filesystem
            // operations performed by the handlers consume their own tokens
            tracing::debug!("Received source message: {:?}", source_message);
            self.dispatch_source_message(source_message)
                .await
                .map_err(|error| {
                    if error.is::<ControlReplyDuringTeardown>() {
                        error
                    } else {
                        error.context(ControlMessageFailure)
                    }
                })?;
            // ready control traffic must not starve already queued lifetime releases. Flush a
            // bounded batch after a valid message, then let the receive-first select check
            // buffered framing/protocol errors before those releases can make Done eligible.
            if !self.data_pool.shutdown.is_cancelled()
                && let Some(lifetimes) = self.directory_lifetimes.as_mut()
                && let Some(released) = lifetimes.try_next_release()
            {
                flush_directory_releases(
                    lifetimes,
                    released,
                    &self.control_send_stream,
                    &self.data_pool,
                )
                .await?;
                continue;
            }
            // check if we're done after each message
            if self.maybe_send_destination_done().await? {
                break;
            }
        }
        Ok(())
    }
}

#[instrument(skip(
    error_collector,
    control_recv_stream,
    directory_tracker,
    control_send_stream,
    data_pool
))]
#[expect(
    clippy::too_many_arguments,
    reason = "drives the destination control loop across settings, limits, streams, tracker, data pool, and error collector"
)]
async fn process_control_stream(
    directory_limits: Option<remote::protocol::DirectoryLimits>,
    settings: &common::copy::Settings,
    overwrite_manifest_max_entries: usize,
    manifest_lookup_concurrency: std::num::NonZeroUsize,
    max_directory_jobs: std::num::NonZeroUsize,
    preserve: &common::preserve::Settings,
    mut control_recv_stream: remote::streams::BoxedRecvStream,
    directory_tracker: directory_tracker::SharedDirectoryTracker,
    control_send_stream: remote::streams::BoxedSharedSendStream,
    data_pool: std::sync::Arc<DataConnectionPool>,
    error_collector: std::sync::Arc<common::error_collector::ErrorCollector>,
) -> anyhow::Result<()> {
    let control = async {
        // membership covers parent waits, preparation, replies, and eligible finalization, including
        // finished tasks until reaped. Source credits alone do not bound post-Ready finalization.
        let hash_cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _cancel_hash_on_drop = CancelOnDrop(hash_cancel.clone());
        let mut state = ControlLoopState {
            directory_limits,
            settings,
            overwrite_manifest_max_entries,
            manifest_lookup_concurrency,
            max_directory_jobs,
            preserve,
            directory_tracker,
            control_send_stream,
            data_pool,
            error_collector,
            directory_jobs: tokio::task::JoinSet::new(),
            hash_jobs: tokio::task::JoinSet::new(),
            hash_cancel,
            directory_lifetimes: directory_limits.map(resources::DirectoryLifetimes::new),
            dry_run_delete: (directory_limits.is_none()
                && settings.dry_run.is_some()
                && settings.delete.is_some())
            .then(DryRunDeleteState::default),
            preparation_slots: Arc::new(tokio::sync::Semaphore::new(
                manifest_lookup_concurrency.get(),
            )),
            manifest_build_slot: Arc::new(tokio::sync::Semaphore::new(1)),
        };
        let result = std::panic::AssertUnwindSafe(state.receive_loop(&mut control_recv_stream))
            .catch_unwind()
            .await;
        let result = match result {
            Ok(result) => result,
            Err(payload) => {
                let message = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied())
                    .unwrap_or("non-string panic payload");
                Err(anyhow::anyhow!("control receiver panicked: {message}")
                    .context(ControlMessageFailure))
            }
        };
        // retain the initiating control failure before cancelling work and collecting teardown effects
        // local joining is unconditional, including when an enclosing rcpd task scope is already active
        if result.is_ok()
            && state
                .directory_tracker
                .with_state(|tracker| tracker.transfer_complete())
        {
            while let Some(joined) = state.directory_jobs.join_next().await {
                reap_control_job(
                    "directory announcer",
                    joined,
                    &state.directory_tracker,
                    &state.error_collector,
                )
                .await;
            }
            while let Some(joined) = state.hash_jobs.join_next().await {
                reap_control_job(
                    "content hash worker",
                    joined,
                    &state.directory_tracker,
                    &state.error_collector,
                )
                .await;
            }
        } else {
            state
                .hash_cancel
                .store(true, std::sync::atomic::Ordering::Relaxed);
            state.directory_tracker.begin_close();
            state.hash_jobs.shutdown().await;
            state.directory_jobs.shutdown().await;
        }
        // close recv stream
        control_recv_stream.close();
        tracing::info!("Control stream processing completed");
        result
    };
    // box the control loop once per transfer so callers and test harnesses stay well under 16 KiB
    common::task_scope::scope_tasks(Box::pin(control)).await
}

#[cfg(test)]
async fn publish_announce_failure(
    tracker: &directory_tracker::SharedDirectoryTracker,
    errors: &common::error_collector::ErrorCollector,
    announce: impl std::future::Future<Output = anyhow::Result<()>>,
) {
    publish_control_job_failure("directory announcer", tracker, errors, announce).await;
}

/// Publish a control-spawned worker's error or unwind panic before awaiting teardown.
async fn publish_control_job_failure(
    role: &'static str,
    tracker: &directory_tracker::SharedDirectoryTracker,
    errors: &common::error_collector::ErrorCollector,
    work: impl std::future::Future<Output = anyhow::Result<()>>,
) {
    // an abandoned finalizer can cancel shared work while this task is being polled. Publish its
    // cause before the next await: Tokio abort cannot interrupt this poll, and the receiver joins
    // every control job before reading the collector or returning to its caller.
    let result = std::panic::AssertUnwindSafe(work).catch_unwind().await;
    let error = match result {
        Ok(Ok(())) => return,
        Ok(Err(error)) => error,
        Err(payload) => {
            let message = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("non-string panic payload");
            anyhow::anyhow!("{role} panicked: {message}")
        }
    };
    if error.is::<ControlReplyDuringTeardown>() {
        tracing::debug!("{role} stopped during teardown: {error:#}");
        return;
    }
    tracing::error!("{role} failed: {error:#}");
    errors.push(error);
    tracker.close_stream().await;
}

/// Reap owned control workers and report unexpected task-join failures.
/// Returned errors and unwind panics are published eagerly by the worker itself.
async fn reap_control_job(
    role: &'static str,
    joined: Result<(), tokio::task::JoinError>,
    directory_tracker: &directory_tracker::SharedDirectoryTracker,
    error_collector: &std::sync::Arc<common::error_collector::ErrorCollector>,
) {
    if let Err(e) = joined {
        tracing::error!("{role} task failed to join: {e:#}");
        error_collector.push(e.into());
        directory_tracker.close_stream().await;
    }
}

/// Loopback tunnel endpoints supplied by the master after an `auto` direct-TCP probe fails.
#[derive(Clone, Debug)]
pub struct SshFallbackEndpoints {
    /// Loopback address for the forwarded source control listener.
    pub control_addr: std::net::SocketAddr,
    /// Loopback addresses for the forwarded source data listeners.
    pub data_addrs: Vec<std::net::SocketAddr>,
}

struct ConnectedDestinationTransport {
    control_stream: remote::transport::BoxedTransportStream,
    data_addrs: Vec<std::net::SocketAddr>,
    ssh_tunnels: Option<remote::ssh_tunnel::SshTunnelSet>,
    via_ssh_tunnel: bool,
}

async fn connect_auto_master_ssh(
    src_control_addr: &std::net::SocketAddr,
    src_data_addrs: &[std::net::SocketAddr],
    probe_timeout_sec: u64,
    tcp_config: &remote::TcpConfig,
    master_control: &remote::stdio::DaemonControlSender,
    fallback_rx: Option<tokio::sync::oneshot::Receiver<SshFallbackEndpoints>>,
    transport_layer: &dyn remote::transport::Transport,
) -> anyhow::Result<ConnectedDestinationTransport> {
    let probe_timeout = std::time::Duration::from_secs(probe_timeout_sec.max(1));
    tracing::info!(
        "Probing direct TCP connection to source control={} (timeout={}s)",
        src_control_addr,
        probe_timeout.as_secs()
    );
    match transport_layer
        .connect_control_with_timeout(*src_control_addr, tcp_config, probe_timeout)
        .await
    {
        Ok(control_stream) => Ok(ConnectedDestinationTransport {
            control_stream,
            data_addrs: src_data_addrs.to_vec(),
            ssh_tunnels: None,
            via_ssh_tunnel: false,
        }),
        Err(probe_err) => {
            let reason = format!("{probe_err:#}");
            tracing::info!(
                "Direct TCP probe to {src_control_addr} failed ({probe_err:#}); requesting SSH fallback from master"
            );
            master_control
                .send_direct_connect_failed(reason.clone())
                .await
                .context("failed to notify master of direct TCP failure")?;
            let endpoints = fallback_rx
                .context("destination missing SSH fallback receiver for AutoMasterSsh")?
                .await
                .with_context(|| {
                    format!(
                        "master closed fallback channel before supplying SSH tunnel endpoints \
                         (direct TCP probe failed: {reason})"
                    )
                })?;
            tracing::info!(
                "Connecting to source via master SSH fallback: control={}, data={:?}",
                endpoints.control_addr,
                endpoints.data_addrs
            );
            let control_stream = transport_layer
                .connect_control(endpoints.control_addr, tcp_config)
                .await?;
            Ok(ConnectedDestinationTransport {
                control_stream,
                data_addrs: endpoints.data_addrs,
                ssh_tunnels: None,
                via_ssh_tunnel: true,
            })
        }
    }
}

struct DirectSshParams<'a> {
    source_ssh: &'a remote::protocol::SshTarget,
    tunnel_target_ip: std::net::IpAddr,
    control_port: u16,
    src_data_addrs: &'a [std::net::SocketAddr],
    dry_run: bool,
    ssh_tunnels: usize,
    admitted_ssh_tunnels: Option<usize>,
    source_peer: &'a remote::protocol::PeerIdentity,
    source_node_endpoint: Option<std::net::SocketAddr>,
    dest_root: &'a std::path::Path,
}

async fn connect_auto_direct_ssh(
    src_control_addr: &std::net::SocketAddr,
    probe_timeout_sec: u64,
    params: DirectSshParams<'_>,
    tcp_config: &remote::TcpConfig,
    cleanup: &remote::RemoteCleanup,
    transport_layer: &dyn remote::transport::Transport,
) -> anyhow::Result<ConnectedDestinationTransport> {
    let probe_timeout = std::time::Duration::from_secs(probe_timeout_sec.max(1));
    tracing::info!(
        "Probing direct TCP connection to source control={} (timeout={}s)",
        src_control_addr,
        probe_timeout.as_secs()
    );
    match transport_layer
        .connect_control_with_timeout(*src_control_addr, tcp_config, probe_timeout)
        .await
    {
        Ok(control_stream) => Ok(ConnectedDestinationTransport {
            control_stream,
            data_addrs: params.src_data_addrs.to_vec(),
            ssh_tunnels: None,
            via_ssh_tunnel: false,
        }),
        Err(probe_err) => {
            let reason = format!("{probe_err:#}");
            tracing::info!(
                "Direct TCP probe to {src_control_addr} failed ({probe_err:#}); opening direct SSH tunnels to source '{}'",
                params.source_ssh.host
            );
            connect_direct_ssh_tunnels(params, tcp_config, cleanup, transport_layer, Some(&reason))
                .await
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "connects direct, tunneled, or fallback destination transport from session endpoints and control channels"
)]
async fn connect_destination_transport(
    src_control_addr: &std::net::SocketAddr,
    src_data_addrs: &[std::net::SocketAddr],
    dry_run: bool,
    admitted_ssh_tunnels: Option<usize>,
    transport: &remote::protocol::DestinationTransport,
    tcp_config: &remote::TcpConfig,
    master_control: &remote::stdio::DaemonControlSender,
    fallback_rx: Option<tokio::sync::oneshot::Receiver<SshFallbackEndpoints>>,
    cleanup: &remote::RemoteCleanup,
    transport_layer: &dyn remote::transport::Transport,
) -> anyhow::Result<ConnectedDestinationTransport> {
    match transport {
        remote::protocol::DestinationTransport::Direct
        | remote::protocol::DestinationTransport::MasterSshTunnel => {
            let via_ssh_tunnel = matches!(
                transport,
                remote::protocol::DestinationTransport::MasterSshTunnel
            );
            let target = if via_ssh_tunnel {
                "to source via master-managed SSH tunnel"
            } else {
                "directly to source"
            };
            tracing::info!(
                "Connecting {target}: control={}, data={:?}",
                src_control_addr,
                src_data_addrs
            );
            let control_stream = transport_layer
                .connect_control(*src_control_addr, tcp_config)
                .await?;
            Ok(ConnectedDestinationTransport {
                control_stream,
                data_addrs: src_data_addrs.to_vec(),
                ssh_tunnels: None,
                via_ssh_tunnel,
            })
        }
        remote::protocol::DestinationTransport::AutoMasterSsh { probe_timeout_sec } => {
            connect_auto_master_ssh(
                src_control_addr,
                src_data_addrs,
                *probe_timeout_sec,
                tcp_config,
                master_control,
                fallback_rx,
                transport_layer,
            )
            .await
        }
        remote::protocol::DestinationTransport::DirectSsh {
            source_ssh,
            tunnel_target_ip,
            ssh_tunnels,
            dest_root,
            source_peer,
            source_node_endpoint,
        } => {
            connect_direct_ssh_tunnels(
                DirectSshParams {
                    source_ssh,
                    tunnel_target_ip: *tunnel_target_ip,
                    control_port: src_control_addr.port(),
                    src_data_addrs,
                    dry_run,
                    ssh_tunnels: *ssh_tunnels,
                    admitted_ssh_tunnels,
                    source_peer,
                    source_node_endpoint: *source_node_endpoint,
                    dest_root,
                },
                tcp_config,
                cleanup,
                transport_layer,
                None,
            )
            .await
        }
        remote::protocol::DestinationTransport::AutoDirectSsh {
            probe_timeout_sec,
            source_ssh,
            tunnel_target_ip,
            ssh_tunnels,
            dest_root,
            source_peer,
            source_node_endpoint,
        } => {
            connect_auto_direct_ssh(
                src_control_addr,
                *probe_timeout_sec,
                DirectSshParams {
                    source_ssh,
                    tunnel_target_ip: *tunnel_target_ip,
                    control_port: src_control_addr.port(),
                    src_data_addrs,
                    dry_run,
                    ssh_tunnels: *ssh_tunnels,
                    admitted_ssh_tunnels,
                    source_peer,
                    source_node_endpoint: *source_node_endpoint,
                    dest_root,
                },
                tcp_config,
                cleanup,
                transport_layer,
            )
            .await
        }
    }
}

async fn connect_direct_ssh_tunnels(
    params: DirectSshParams<'_>,
    tcp_config: &remote::TcpConfig,
    cleanup: &remote::RemoteCleanup,
    transport_layer: &dyn remote::transport::Transport,
    fallback_reason: Option<&str>,
) -> anyhow::Result<ConnectedDestinationTransport> {
    let target_control = std::net::SocketAddr::new(params.tunnel_target_ip, params.control_port);
    let target_data = if params.dry_run {
        None
    } else {
        let data_port = params
            .src_data_addrs
            .first()
            .context("missing source data port for direct SSH transport")?
            .port();
        Some(std::net::SocketAddr::new(
            params.tunnel_target_ip,
            data_port,
        ))
    };
    let excluded_roots = [params.dest_root.to_path_buf()];
    let open_result = Box::pin(remote::ssh_tunnel::SshTunnelSet::open_direct_local_tunnels(
        params.source_ssh,
        target_control,
        target_data,
        params.ssh_tunnels,
        params.admitted_ssh_tunnels,
        Some(params.source_peer),
        params.source_node_endpoint,
        tcp_config.keepalive_sec,
        std::time::Duration::from_secs(tcp_config.conn_timeout_sec),
        cleanup,
        &excluded_roots,
    ))
    .await;
    let tunnels = match (open_result, fallback_reason) {
        (Ok(tunnels), _) => tunnels,
        (Err(error), Some(reason)) => {
            return Err(error.context(format!(
                "SSH fallback also failed after direct TCP probe failed ({reason})"
            )));
        }
        (Err(error), None) => return Err(error),
    };
    if let Some(reason) = fallback_reason {
        tracing::warn!(
            target: common::NOTICE_TARGET,
            "Direct TCP connection failed ({reason}); falling back to SSH ({}); throughput will be lower than direct TCP",
            tunnels.format_tunnel_summary()
        );
    } else {
        tracing::warn!(
            target: common::NOTICE_TARGET,
            "Transferring file data over SSH ({}); throughput will be lower than direct TCP",
            tunnels.format_tunnel_summary()
        );
    }
    let control_addr = tunnels.control_addr();
    let data_addrs = tunnels.data_addrs().to_vec();
    let control_stream = match transport_layer
        .connect_control(control_addr, tcp_config)
        .await
    {
        Ok(stream) => stream,
        Err(error) => {
            tunnels.close().await;
            return Err(error);
        }
    };
    Ok(ConnectedDestinationTransport {
        control_stream,
        data_addrs,
        ssh_tunnels: Some(tunnels),
        via_ssh_tunnel: true,
    })
}

/// Run the destination side of a remote copy session over direct TCP or SSH tunnels.
///
/// Connects to the source daemon's control and data listeners using the default TCP transport,
/// drives control and file-data streams to completion, and returns a status message alongside the
/// destination [`common::copy::Summary`].
///
/// # Errors
///
/// Returns an error if endpoint admission limits or peer-authentication settings are invalid,
/// connecting or handshaking with the source fails, a control or data stream encounters a fatal
/// error, or the transfer finishes incomplete or with collected copy errors (wrapped in
/// [`common::copy::Error`] with the partial summary).
#[expect(
    clippy::too_many_arguments,
    reason = "public destination entrypoint mirroring daemon session configuration fields"
)]
pub async fn run_destination(
    src_control_addr: &std::net::SocketAddr,
    src_data_addrs: &[std::net::SocketAddr],
    src_server_name: &str,
    settings: &common::copy::Settings,
    overwrite_manifest_max_entries: usize,
    preserve: &common::preserve::Settings,
    tcp_config: &remote::TcpConfig,
    concurrency: remote::ResolvedRemoteConcurrency,
    admission: common::EndpointAdmission,
    cert_key: Option<&remote::tls::CertifiedKey>,
    peer_auth: &remote::protocol::PeerAuth,
    transport: &remote::protocol::DestinationTransport,
    master_control: &remote::stdio::DaemonControlSender,
    fallback_rx: Option<tokio::sync::oneshot::Receiver<SshFallbackEndpoints>>,
    cleanup: &remote::RemoteCleanup,
    peer_connected: &std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> anyhow::Result<(String, common::copy::Summary)> {
    // box the forwarding call so debug callers do not pay two nested copies of the destination
    // state machine on the stack
    Box::pin(run_destination_with_transport(
        src_control_addr,
        src_data_addrs,
        src_server_name,
        settings,
        overwrite_manifest_max_entries,
        preserve,
        tcp_config,
        concurrency,
        admission,
        cert_key,
        peer_auth,
        transport,
        master_control,
        fallback_rx,
        cleanup,
        peer_connected,
        remote::transport::tcp(),
    ))
    .await
}

fn progress_count_to_usize(count: u64) -> usize {
    usize::try_from(count).unwrap_or(usize::MAX)
}

fn build_destination_summary(
    dry_run: bool,
    directory_tracker: &directory_tracker::SharedDirectoryTracker,
) -> common::copy::Summary {
    let prog = progress();
    common::copy::Summary {
        bytes_copied: prog.bytes_copied.get(),
        files_copied: progress_count_to_usize(prog.files_copied.get()),
        symlinks_created: progress_count_to_usize(prog.symlinks_created.get()),
        directories_created: progress_count_to_usize(prog.directories_created.get()),
        files_unchanged: progress_count_to_usize(prog.files_unchanged.get()),
        symlinks_unchanged: progress_count_to_usize(prog.symlinks_unchanged.get()),
        directories_unchanged: progress_count_to_usize(prog.directories_unchanged.get()),
        // filtering is applied on the source side, so destination skipped counts are always 0
        files_skipped: 0,
        symlinks_skipped: 0,
        directories_skipped: 0,
        specials_skipped: 0,
        rm_summary: if dry_run {
            directory_tracker.with_state(|state| state.dry_run_rm_summary())
        } else {
            common::rm::Summary {
                bytes_removed: prog.bytes_removed.get(),
                files_removed: progress_count_to_usize(prog.files_removed.get()),
                symlinks_removed: progress_count_to_usize(prog.symlinks_removed.get()),
                directories_removed: progress_count_to_usize(prog.directories_removed.get()),
                // destination-side filter skips come from exclude-protected --delete pruning
                files_skipped: progress_count_to_usize(prog.files_skipped.get()),
                symlinks_skipped: progress_count_to_usize(prog.symlinks_skipped.get()),
                directories_skipped: progress_count_to_usize(prog.directories_skipped.get()),
            }
        },
    }
}

fn attach_ssh_tunnel_early_close_hint(
    result: anyhow::Result<(String, common::copy::Summary)>,
    attach_hint: bool,
) -> anyhow::Result<(String, common::copy::Summary)> {
    match result {
        Err(err) if attach_hint => {
            let err = match err.downcast::<common::copy::Error>() {
                Ok(mut copy_err) => {
                    copy_err.source = copy_err.source.context(
                        "transfer over SSH tunnel closed before receiving data (if the remote SSH \
                         server disables TCP port forwarding, verify `AllowTcpForwarding` in sshd_config)",
                    );
                    copy_err.into()
                }
                Err(other) => other.context(
                    "transfer over SSH tunnel closed before receiving data (if the remote SSH \
                     server disables TCP port forwarding, verify `AllowTcpForwarding` in sshd_config)",
                ),
            };
            Err(err)
        }
        other => other,
    }
}

async fn drive_destination_streams(
    dry_run: bool,
    settings: &common::copy::Settings,
    preserve: &common::preserve::Settings,
    data_pool: &std::sync::Arc<DataConnectionPool>,
    directory_tracker: &directory_tracker::SharedDirectoryTracker,
    error_collector: &std::sync::Arc<common::error_collector::ErrorCollector>,
    mut control_future: std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<()>> + Send + '_>,
    >,
) -> (anyhow::Result<()>, anyhow::Result<()>) {
    // ordinary copies drive both receiver futures to completion before choosing an error; dropping
    // the loser could discard a file mid-record and replace its cause with a teardown symptom
    // cleanup runs beside that future because it may own the control send lock across I/O
    if dry_run {
        // the master explicitly disables data work; a slow preview has no data handshake deadline
        let control_result = control_future.await;
        directory_tracker.close_stream().await;
        return (Ok(()), control_result);
    }
    let file_handler_future = process_incoming_file_streams_tcp(
        settings.clone(),
        *preserve,
        data_pool.clone(),
        directory_tracker.clone(),
        error_collector.clone(),
    );
    tokio::pin!(file_handler_future);
    tokio::select! {
        file_result = &mut file_handler_future => {
            let ((), control_result) = tokio::join!(
                directory_tracker.close_stream(),
                &mut control_future,
            );
            (file_result, control_result)
        }
        control_result = &mut control_future => {
            let ((), file_result) = tokio::join!(
                directory_tracker.close_stream(),
                &mut file_handler_future,
            );
            (file_result, control_result)
        }
    }
}

/// Run the destination side of a remote copy session using a caller-supplied transport.
///
/// Executes the same state machine as [`run_destination`], parameterized by `transport_layer` so
/// tests and simulations can substitute a custom [`remote::transport::Transport`].
///
/// # Errors
///
/// Returns an error if endpoint admission limits or peer-authentication settings are invalid,
/// connecting or handshaking with the source fails, a control or data stream encounters a fatal
/// error, or the transfer finishes incomplete or with collected copy errors (wrapped in
/// [`common::copy::Error`] with the partial summary).
#[instrument(
    name = "run_destination",
    skip(cert_key, master_control, fallback_rx, cleanup, transport_layer)
)]
#[expect(
    clippy::too_many_arguments,
    reason = "transport-parameterized destination entrypoint mirroring daemon session configuration fields"
)]
#[expect(
    clippy::too_many_lines,
    reason = "linear destination session setup, handshake, stream orchestration, and tunnel cleanup"
)]
pub async fn run_destination_with_transport(
    src_control_addr: &std::net::SocketAddr,
    src_data_addrs: &[std::net::SocketAddr],
    src_server_name: &str,
    settings: &common::copy::Settings,
    overwrite_manifest_max_entries: usize,
    preserve: &common::preserve::Settings,
    tcp_config: &remote::TcpConfig,
    concurrency: remote::ResolvedRemoteConcurrency,
    admission: common::EndpointAdmission,
    cert_key: Option<&remote::tls::CertifiedKey>,
    peer_auth: &remote::protocol::PeerAuth,
    transport: &remote::protocol::DestinationTransport,
    master_control: &remote::stdio::DaemonControlSender,
    fallback_rx: Option<tokio::sync::oneshot::Receiver<SshFallbackEndpoints>>,
    cleanup: &remote::RemoteCleanup,
    peer_connected: &std::sync::Arc<std::sync::atomic::AtomicBool>,
    transport_layer: Arc<dyn remote::transport::Transport>,
) -> anyhow::Result<(String, common::copy::Summary)> {
    let dry_run = settings.dry_run.is_some();
    let admitted_ssh_tunnels = match admission {
        common::EndpointAdmission::Remote(resources) if resources.ssh_tunnels > 0 => {
            Some(resources.ssh_tunnels)
        }
        _ => None,
    };
    let directory_work = match admission {
        common::EndpointAdmission::Remote(resources) => resources.leaf_capacity,
        _ => concurrency.max_connections(),
    };
    let directory_limits = if dry_run {
        None
    } else {
        Some(remote::protocol::DirectoryLimits::for_endpoint(
            admission,
            concurrency.max_connections().get(),
            concurrency.max_pending_files().get(),
        )?)
    };
    // validate certificate alignment before opening TCP or SSH connections
    peer_auth.validate_cert_presence(cert_key.is_some())?;
    let ConnectedDestinationTransport {
        control_stream,
        data_addrs,
        ssh_tunnels,
        via_ssh_tunnel,
    } = connect_destination_transport(
        src_control_addr,
        src_data_addrs,
        dry_run,
        admitted_ssh_tunnels,
        transport,
        tcp_config,
        master_control,
        fallback_rx,
        cleanup,
        transport_layer.as_ref(),
    )
    .await?;
    let attach_ssh_control_hint = |error: anyhow::Error| {
        if via_ssh_tunnel {
            error.context(
                "control connection over SSH tunnel failed (if the remote SSH server \
                 disables TCP port forwarding, verify `AllowTcpForwarding` in sshd_config)",
            )
        } else {
            error
        }
    };
    let result = async {
        let stream_connector =
            remote::tls::StreamConnector::from_peer_auth(cert_key, peer_auth, via_ssh_tunnel)?;
        tracing::info!(
            "Destination stream security: {}",
            stream_connector.description()
        );
        tracing::info!("Connected to source control port");
        // authenticate control connection (mTLS, SSH loopback HMAC-SHA256, or plaintext);
        // the handshake is bounded because a peer that establishes TCP then stalls would otherwise
        // hang here indefinitely, BEFORE any teardown state exists (only the TCP connect above was
        // timed out)
        let (control_send_stream, control_recv_stream) = remote::tls::connect_bounded(
            &stream_connector,
            remote::tls::SERVER_NAME_SOURCE,
            control_stream,
            std::time::Duration::from_secs(tcp_config.conn_timeout_sec),
            remote::tls::StreamKind::Control,
            "control",
        )
        .await
        .map_err(attach_ssh_control_hint)?;
        // a completed mutual handshake (mTLS or SSH loopback HMAC-SHA256) proves end-to-end
        // reachability to source `rcpd`. With `--no-encryption`, `connect_bounded` only splits the
        // local TCP socket — on an SSH `-L` tunnel the local listener accepts TCP before `sshd`
        // permits the forward, so defer `peer_connected` until a framed protocol message arrives
        // from source.
        let authenticates_peer = stream_connector.authenticates_peer();
        if authenticates_peer {
            peer_connected.store(true, std::sync::atomic::Ordering::Release);
        }
        // wrap in Arc<Mutex<>> for shared access
        let control_send_stream = std::sync::Arc::new(tokio::sync::Mutex::new(control_send_stream));
        if let Some(limits) = directory_limits {
            control_send_stream
                .lock()
                .await
                .send_control_message(&limits)
                .await
                .context("failed to advertise destination directory capacity")
                .map_err(attach_ssh_control_hint)?;
        }
        tracing::info!("Created control streams");
        let error_collector =
            std::sync::Arc::new(common::error_collector::ErrorCollector::default());
        let directory_tracker = directory_tracker::SharedDirectoryTracker::new(
            control_send_stream.clone(),
            *preserve,
            settings.fail_early,
            error_collector.clone(),
        )
        .with_delete(
            (!dry_run).then_some(settings.delete).flatten(),
            (!dry_run).then(|| settings.filter.clone()).flatten(),
        );
        // create a pool of data connections to source
        let data_pool = std::sync::Arc::new(
            DataConnectionPool::new(
                data_addrs,
                concurrency.max_connections().get(),
                tcp_config,
                stream_connector,
                directory_tracker.shutdown().clone(),
            )
            .with_transport(transport_layer)
            .with_peer_connected(peer_connected.clone()),
        );
        // one operation-level indirection bounds the nested receiver layout in rcpd's watchdog
        // future; the same owner still drives control work through completion and teardown
        let control_future = Box::pin(process_control_stream(
            directory_limits,
            settings,
            overwrite_manifest_max_entries,
            directory_work,
            concurrency.max_pending_files(),
            preserve,
            control_recv_stream,
            directory_tracker.clone(),
            control_send_stream,
            data_pool.clone(),
            error_collector.clone(),
        ));
        let (file_result, control_result) = drive_destination_streams(
            dry_run,
            settings,
            preserve,
            &data_pool,
            &directory_tracker,
            &error_collector,
            control_future,
        )
        .await;
        // build summary from progress counters (used by every exit path below; the counters are
        // final now that both futures have been driven to completion).
        let summary = build_destination_summary(dry_run, &directory_tracker);
        // Choose the final result. Both futures have completed and the control stream + data pool were
        // already closed by shared cancellation and stream cleanup. Read completion ONCE — the tracker is quiescent
        // (both futures done). Logical completion and a successfully sent Done must both hold.
        let completed = directory_tracker.with_state(|state| state.transfer_complete());
        let recorded = error_collector.take_error();
        // a truncated data stream is the tunnel closing as seen by a worker, so it leaves the
        // forwarding hint below standing: only a failure of this side's own rules the hint out
        let had_own_error = recorded
            .as_ref()
            .is_some_and(|error| !error.is::<TruncatedDataStream>());
        let connect_cause = data_pool.shutdown.take_first_connect_error();
        let had_connect_cause = connect_cause.is_some();
        let attach_hint = via_ssh_tunnel
            && ((!authenticates_peer
                && !peer_connected.load(std::sync::atomic::Ordering::Acquire))
                || had_connect_cause)
            && !completed
            && !had_own_error
            && summary.files_copied == 0
            && summary.directories_created == 0
            && summary.symlinks_created == 0
            && summary.files_unchanged == 0
            && summary.directories_unchanged == 0
            && summary.symlinks_unchanged == 0;
        let result = choose_final_result(
            recorded,
            file_result,
            control_result,
            completed,
            connect_cause,
            summary,
        );
        attach_ssh_tunnel_early_close_hint(result, attach_hint)
    }
    .await;
    if let Some(tunnels) = ssh_tunnels {
        tunnels.close().await;
    }
    result
}

/// Preserve a fatal control cause ahead of collected operation errors and teardown effects.
/// Stream teardown and late connection failures are benign only after successful completion.
fn choose_final_result(
    recorded: Option<anyhow::Error>,
    file_result: anyhow::Result<()>,
    control_result: anyhow::Result<()>,
    completed: bool,
    connect_cause: Option<anyhow::Error>,
    summary: common::copy::Summary,
) -> anyhow::Result<(String, common::copy::Summary)> {
    let control_error = control_result
        .context("Failed to process control stream")
        .err();
    let file_error = file_result
        .context("Failed to process incoming file streams")
        .err();
    let (message_failure, stream_error) = match control_error {
        Some(error) if error.is::<ControlMessageFailure>() => (Some(error), file_error),
        control_error => (None, file_error.or(control_error)),
    };
    if let Some(err) = message_failure.or(recorded) {
        return Err(common::copy::Error {
            source: err,
            summary,
        }
        .into());
    }
    if !completed {
        let cause = connect_cause.or(stream_error).unwrap_or_else(|| {
            anyhow::anyhow!(
                "destination did not receive all expected entries (transfer incomplete)"
            )
        });
        return Err(common::copy::Error {
            source: cause.context("incomplete transfer"),
            summary,
        }
        .into());
    }
    if let Some(e) = stream_error {
        tracing::debug!("ignoring teardown symptom after successful completion: {e:#}");
    }
    tracing::info!("Destination is done");
    Ok(("destination OK".to_string(), summary))
}

#[cfg(test)]
mod teardown_tests {
    use std::os::fd::AsFd as _;
    mod resource_tests;

    use super::*;
    use tokio::io::AsyncWriteExt as _;

    #[tokio::test]
    async fn control_completion_progresses_while_manifest_lookups_wait_for_ops_tokens() {
        const TEST_NAME: &str = "destination::teardown_tests::control_completion_progresses_while_manifest_lookups_wait_for_ops_tokens";
        if crate::test_process::run_in_child(TEST_NAME) {
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        for index in 0..4 {
            std::fs::write(tmp.path().join(format!("file-{index}")), b"contents").unwrap();
        }
        let dir = Dir::open_root_dir(tmp.path(), false, common::Side::Destination)
            .await
            .unwrap();
        throttle::init_ops_tokens(1);
        throttle::get_ops_token().await;
        let mut lookups =
            Box::pin(futures::future::join_all((0..4).map(|index| {
                lookup_manifest_entry(&dir, format!("file-{index}").into())
            })));
        assert!(lookups.as_mut().now_or_never().is_none());
        let mut frame = Vec::new();
        remote::streams::SendStream::new(&mut frame)
            .send_control_message(&remote::protocol::SourceMessage::DiscoveryComplete {
                has_root_item: false,
            })
            .await
            .unwrap();
        let (writer, replies) = tokio::io::duplex(4096);
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(writer)),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        process_control_stream(
            None,
            &testutils::copy_settings(),
            10,
            std::num::NonZeroUsize::new(4).unwrap(),
            std::num::NonZeroUsize::new(8).unwrap(),
            &common::preserve::preserve_none(),
            remote::streams::BoxedRecvStream::new(Box::new(std::io::Cursor::new(frame))),
            tracker.clone(),
            send,
            test_pool(&tracker),
            errors.clone(),
        )
        .now_or_never()
        .expect("control completion waited for filesystem ops tokens")
        .unwrap();
        assert!(tracker.with_state(|state| state.transfer_complete()));
        assert!(errors.take_error().is_none());
        let mut replies = remote::streams::RecvStream::new(replies);
        assert!(matches!(
            replies
                .recv_object::<remote::protocol::DestinationMessage>()
                .await
                .unwrap(),
            Some(remote::protocol::DestinationMessage::DestinationDone)
        ));
        assert!(
            replies
                .recv_object::<remote::protocol::DestinationMessage>()
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            lookups.as_mut().now_or_never().is_none(),
            "control progress must not disable filesystem throttling"
        );
        throttle::init_ops_tokens(4);
        for entry in lookups.await {
            let ManifestLookup::Entry(entry) = entry else {
                panic!("admitted manifest lookup must classify its real file");
            };
            assert!(entry.is_file);
            assert_eq!(entry.size, 8);
        }
        crate::test_process::completed(TEST_NAME);
    }

    #[tokio::test]
    async fn directory_creation_progresses_while_parent_ready_is_blocked() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let child = root.join("child");
        let metadata = remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap());
        let (source, destination) = tokio::io::duplex(4096);
        let mut source = remote::streams::SendStream::new(source);
        for (dst, is_root) in [(&root, true), (&child, false)] {
            source
                .send_control_message(&remote::protocol::SourceMessage::DirectoryBegin {
                    admission: remote::protocol::DirectoryClass::Normal,
                    src: dst.clone(),
                    dst: dst.clone(),
                    metadata: metadata.clone(),
                    is_root,
                    keep_if_empty: true,
                })
                .await
                .unwrap();
        }
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let held = send.lock().await;
        let settings = testutils::copy_settings();
        let preserve = common::preserve::preserve_none();
        let mut control = Box::pin(process_control_stream(
            None,
            &settings,
            0,
            std::num::NonZeroUsize::new(2).unwrap(),
            std::num::NonZeroUsize::new(8).unwrap(),
            &preserve,
            remote::streams::BoxedRecvStream::new(Box::new(destination)),
            tracker.clone(),
            send.clone(),
            test_pool(&tracker),
            errors,
        ));
        tokio::select! {
            result = &mut control => panic!("control ended prematurely: {result:?}"),
            result = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while tracker.with_state(|state| state.get_dir(&child)).is_none() {
                    tokio::task::yield_now().await;
                }
            }) => assert!(result.is_ok(), "child creation must not await its parent's Ready"),
        }
        drop(control);
        drop(held);
    }

    #[tokio::test]
    async fn cancellation_stops_admission_even_with_buffered_control_frames() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let mut receiver = ReceiverFixture::new(tmp.path(), 1, 8, false);
        receiver.pool.shutdown.cancel();
        receiver.begin(&root, true).await;
        for index in 0..16 {
            receiver
                .begin(&root.join(format!("child-{index}")), false)
                .await;
        }
        receiver.stopped().await;
        assert!(
            receiver
                .tracker
                .with_state(directory_tracker::DirectoryTracker::observe_root)
                .is_ok(),
            "cancelled receiver must not reserve buffered Begins"
        );
        assert!(!root.exists());
    }
    struct PreparationGate {
        path: std::path::PathBuf,
        state: Arc<PreparationGateState>,
    }
    struct PreparationGateState {
        started: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
        active: std::sync::atomic::AtomicUsize,
        failure: u8,
    }
    struct PreparationActivity(Arc<PreparationGateState>);
    impl Drop for PreparationActivity {
        fn drop(&mut self) {
            self.0
                .active
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    static PREPARATION_GATES: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<std::path::PathBuf, Arc<PreparationGateState>>>,
    > = std::sync::LazyLock::new(Default::default);
    impl PreparationGate {
        fn new(path: &std::path::Path, failure: u8) -> Self {
            let state = Arc::new(PreparationGateState {
                started: tokio::sync::Semaphore::new(0),
                release: tokio::sync::Semaphore::new(0),
                active: std::sync::atomic::AtomicUsize::new(0),
                failure,
            });
            assert!(
                PREPARATION_GATES
                    .lock()
                    .unwrap()
                    .insert(path.to_owned(), state.clone())
                    .is_none()
            );
            Self {
                path: path.to_owned(),
                state,
            }
        }
        async fn started(&self) {
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                self.state.started.acquire(),
            )
            .await
            .unwrap()
            .unwrap()
            .forget();
        }
        fn release(&self) {
            self.state.release.add_permits(1);
        }
    }
    impl Drop for PreparationGate {
        fn drop(&mut self) {
            PREPARATION_GATES.lock().unwrap().remove(&self.path);
            self.state.release.close();
        }
    }
    pub(super) async fn gate_preparation(path: &std::path::Path) -> anyhow::Result<()> {
        let state = PREPARATION_GATES.lock().unwrap().get(path).cloned();
        if let Some(state) = state {
            state
                .active
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _activity = PreparationActivity(state.clone());
            state.started.add_permits(1);
            state.release.acquire().await?.forget();
            match state.failure {
                1 => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "original directory creation cause",
                    )
                    .into());
                }
                2 => panic!("original directory creation panic"),
                _ => {}
            }
        }
        Ok(())
    }
    struct ReceiverFixture {
        source: remote::streams::SendStream<tokio::io::DuplexStream>,
        replies: remote::streams::RecvStream<tokio::io::DuplexStream>,
        send: remote::streams::BoxedSharedSendStream,
        tracker: directory_tracker::SharedDirectoryTracker,
        pool: Arc<DataConnectionPool>,
        errors: Arc<common::error_collector::ErrorCollector>,
        task: tokio::task::JoinHandle<anyhow::Result<()>>,
        metadata: remote::protocol::Metadata,
    }
    impl ReceiverFixture {
        fn new(tmp: &std::path::Path, e: usize, p: usize, fail_early: bool) -> Self {
            let (source, receive) = tokio::io::duplex(65536);
            let (writer, replies) = tokio::io::duplex(65536);
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(writer)),
            ));
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                fail_early,
                errors.clone(),
            );
            let pool = test_pool(&tracker);
            let (job_tracker, job_send, job_pool, job_errors) =
                (tracker.clone(), send.clone(), pool.clone(), errors.clone());
            let task = tokio::spawn(async move {
                let mut settings = testutils::copy_settings();
                settings.fail_early = fail_early;
                process_control_stream(
                    None,
                    &settings,
                    0,
                    std::num::NonZeroUsize::new(e).unwrap(),
                    std::num::NonZeroUsize::new(p).unwrap(),
                    &common::preserve::preserve_none(),
                    remote::streams::BoxedRecvStream::new(Box::new(receive)),
                    job_tracker,
                    job_send,
                    job_pool,
                    job_errors,
                )
                .await
            });
            Self {
                source: remote::streams::SendStream::new(source),
                replies: remote::streams::RecvStream::new(replies),
                send,
                tracker,
                pool,
                errors,
                task,
                metadata: remote::protocol::Metadata::from(&std::fs::metadata(tmp).unwrap()),
            }
        }
        async fn begin(&mut self, path: &std::path::Path, is_root: bool) {
            self.source
                .send_control_message(&remote::protocol::SourceMessage::DirectoryBegin {
                    admission: remote::protocol::DirectoryClass::Normal,
                    src: path.to_owned(),
                    dst: path.to_owned(),
                    metadata: self.metadata.clone(),
                    is_root,
                    keep_if_empty: true,
                })
                .await
                .unwrap();
        }
        async fn end(&mut self, path: &std::path::Path, entry_count: usize) {
            self.source
                .send_control_message(&remote::protocol::SourceMessage::DirectoryEnd {
                    src: path.to_owned(),
                    dst: path.to_owned(),
                    entry_count,
                    delete_authorized: false,
                })
                .await
                .unwrap();
        }
        async fn discovery_complete(&mut self) {
            self.source
                .send_control_message(&remote::protocol::SourceMessage::DiscoveryComplete {
                    has_root_item: true,
                })
                .await
                .unwrap();
        }
        async fn reply(&mut self) -> remote::protocol::DestinationMessage {
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                self.replies.recv_object(),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        }
        async fn ready(&mut self, path: &std::path::Path) {
            assert!(
                matches!(self.reply().await, remote::protocol::DestinationMessage::DirectoryReady { dst, .. } if dst == path)
            );
        }
        async fn stopped(&mut self) {
            tokio::time::timeout(std::time::Duration::from_secs(2), &mut self.task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
    }
    impl Drop for ReceiverFixture {
        fn drop(&mut self) {
            self.pool.shutdown.cancel();
            self.task.abort();
        }
    }
    #[tokio::test]
    async fn capacity_one_directory_chain_finishes_without_future_end_dependencies() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let child = root.join("child");
        let leaf = child.join("leaf");
        let mut receiver = ReceiverFixture::new(tmp.path(), 1, 1, false);
        for (path, is_root) in [(&root, true), (&child, false), (&leaf, false)] {
            receiver.begin(path, is_root).await;
        }
        for path in [&root, &child, &leaf] {
            receiver.ready(path).await;
        }
        receiver.end(&root, 1).await;
        receiver.end(&child, 1).await;
        receiver.end(&leaf, 0).await;
        receiver.discovery_complete().await;
        assert!(matches!(
            receiver.reply().await,
            remote::protocol::DestinationMessage::DestinationDone
        ));
        receiver.stopped().await;
        assert!(leaf.is_dir());
    }
    #[tokio::test]
    async fn siblings_overlap_with_two_preparations_and_waiting_children_use_no_slot() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let first = root.join("first");
        let waiting = first.join("waiting");
        let second = root.join("second");
        let third = root.join("third");
        let first_gate = PreparationGate::new(&first, 0);
        let second_gate = PreparationGate::new(&second, 0);
        let third_gate = PreparationGate::new(&third, 0);
        let mut receiver = ReceiverFixture::new(tmp.path(), 2, 8, false);
        receiver.begin(&root, true).await;
        receiver.ready(&root).await;
        receiver.begin(&first, false).await;
        first_gate.started().await;
        receiver.begin(&waiting, false).await;
        receiver.begin(&second, false).await;
        second_gate.started().await;
        assert!(!waiting.exists());
        receiver.begin(&third, false).await;
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(40),
                third_gate.state.started.acquire()
            )
            .await
            .is_err(),
            "E=2 must bound physical preparation"
        );
        second_gate.release();
        receiver.ready(&second).await;
        third_gate.started().await;
        third_gate.release();
        receiver.ready(&third).await;
        first_gate.release();
        let mut ready = std::collections::HashSet::new();
        for _ in 0..2 {
            if let remote::protocol::DestinationMessage::DirectoryReady { dst, .. } =
                receiver.reply().await
            {
                ready.insert(dst);
            }
        }
        assert_eq!(
            ready,
            [first.clone(), waiting.clone()].into_iter().collect()
        );
        for (path, count) in [
            (&root, 3),
            (&first, 1),
            (&waiting, 0),
            (&second, 0),
            (&third, 0),
        ] {
            receiver.end(path, count).await;
        }
        receiver.discovery_complete().await;
        assert!(matches!(
            receiver.reply().await,
            remote::protocol::DestinationMessage::DestinationDone
        ));
        receiver.stopped().await;
    }
    #[tokio::test]
    async fn ready_jobs_retain_capacity_until_eligible_finalization_finishes() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let first = root.join("first");
        let second = root.join("second");
        let third = root.join("third");
        let mut receiver = ReceiverFixture::new(tmp.path(), 1, 2, false);
        receiver.begin(&root, true).await;
        receiver.ready(&root).await;
        let finalization = Arc::new(tokio::sync::Semaphore::new(0));
        receiver.tracker.gate_finalization(finalization.clone());
        let send = receiver.send.clone();
        let held = send.lock().await;
        for path in [&first, &second] {
            receiver.begin(path, false).await;
            receiver.end(path, 0).await;
        }
        // wait until both Begins have been read; their blocked replies keep End handling inline
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while receiver
                .tracker
                .with_state(|state| state.get_dir(&second))
                .is_none()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(held);
        let mut ready = std::collections::HashSet::new();
        for _ in 0..2 {
            if let remote::protocol::DestinationMessage::DirectoryReady { dst, .. } =
                receiver.reply().await
            {
                ready.insert(dst);
            }
        }
        assert_eq!(ready, [first.clone(), second.clone()].into_iter().collect());
        let third_gate = PreparationGate::new(&third, 0);
        receiver.begin(&third, false).await;
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(40),
                third_gate.state.started.acquire()
            )
            .await
            .is_err(),
            "P includes post-Ready finalization"
        );
        finalization.add_permits(2);
        third_gate.started().await;
        third_gate.release();
        receiver.ready(&third).await;
        finalization.add_permits(2);
        receiver.end(&third, 0).await;
        receiver.end(&root, 3).await;
        receiver.discovery_complete().await;
        assert!(matches!(
            receiver.reply().await,
            remote::protocol::DestinationMessage::DestinationDone
        ));
        receiver.stopped().await;
    }
    #[tokio::test]
    async fn inline_symlink_waits_for_secured_parent_without_blocking_publication() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let link = root.join("link");
        let gate = PreparationGate::new(&root, 0);
        let mut receiver = ReceiverFixture::new(tmp.path(), 1, 2, false);
        receiver.begin(&root, true).await;
        gate.started().await;
        receiver
            .source
            .send_control_message(&remote::protocol::SourceMessage::Symlink {
                src: link.clone(),
                dst: link.clone(),
                target: "target".into(),
                metadata: receiver.metadata.clone(),
                is_root: false,
            })
            .await
            .unwrap();
        receiver.end(&root, 1).await;
        receiver.discovery_complete().await;
        assert_eq!(
            link.symlink_metadata().unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        gate.release();
        receiver.ready(&root).await;
        assert!(matches!(
            receiver.reply().await,
            remote::protocol::DestinationMessage::DestinationDone
        ));
        receiver.stopped().await;
        assert_eq!(
            std::fs::read_link(link).unwrap(),
            std::path::Path::new("target")
        );
    }
    #[tokio::test]
    async fn creation_failure_and_panic_publish_original_cause_before_waiting_descendants() {
        for failure in [1, 2] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().join("root");
            let child = root.join("child");
            let gate = PreparationGate::new(&root, failure);
            let mut receiver = ReceiverFixture::new(tmp.path(), 1, 8, true);
            receiver.begin(&root, true).await;
            gate.started().await;
            receiver.begin(&child, false).await;
            receiver
                .source
                .send_control_message(&remote::protocol::SourceMessage::Symlink {
                    src: child.join("link"),
                    dst: child.join("link"),
                    target: "target".into(),
                    metadata: receiver.metadata.clone(),
                    is_root: false,
                })
                .await
                .unwrap();
            tokio::task::yield_now().await;
            gate.release();
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                receiver.pool.shutdown.cancelled(),
            )
            .await
            .unwrap();
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), &mut receiver.task)
                .await
                .unwrap()
                .unwrap();
            let error = receiver
                .errors
                .take_error()
                .expect("creator records its cause before cancellation");
            if failure == 1 {
                assert_eq!(
                    error.downcast_ref::<std::io::Error>().unwrap().kind(),
                    std::io::ErrorKind::PermissionDenied,
                    "derivative failures must not replace the original error chain"
                );
            }
            assert!(format!("{error:#}").contains(if failure == 1 {
                "original directory creation cause"
            } else {
                "original directory creation panic"
            }));
            assert!(!child.exists());
            assert!(
                !receiver
                    .tracker
                    .with_state(|state| state.transfer_complete())
            );
        }
    }
    #[tokio::test]
    async fn early_eof_cancels_pending_creation_without_done() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let child = root.join("child");
        let gate = PreparationGate::new(&root, 0);
        let mut receiver = ReceiverFixture::new(tmp.path(), 1, 8, false);
        receiver.begin(&root, true).await;
        gate.started().await;
        receiver.begin(&child, false).await;
        receiver.end(&root, 1).await;
        receiver.end(&child, 0).await;
        receiver.discovery_complete().await;
        receiver.source.close().await.unwrap();
        receiver.stopped().await;
        assert!(
            !receiver
                .tracker
                .with_state(|state| state.transfer_complete())
        );
        assert!(receiver.tracker.with_state(|state| state.is_closing()));
        assert!(!root.exists());
    }

    #[tokio::test]
    async fn rejection_after_discovery_settles_admitted_descendants_and_parent_once() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let child = root.join("child");
        let leaf = child.join("leaf");
        let gate = PreparationGate::new(&child, 1);
        let mut receiver = ReceiverFixture::new(tmp.path(), 1, 8, false);
        receiver.begin(&root, true).await;
        receiver.ready(&root).await;
        receiver.begin(&child, false).await;
        gate.started().await;
        receiver.begin(&leaf, false).await;
        receiver.end(&root, 1).await;
        receiver.end(&child, 1).await;
        receiver.end(&leaf, 0).await;
        receiver.discovery_complete().await;
        tokio::task::yield_now().await;
        gate.release();
        let mut skipped = std::collections::HashSet::new();
        for _ in 0..2 {
            if let remote::protocol::DestinationMessage::DirectorySkipped { dst, .. } =
                receiver.reply().await
            {
                skipped.insert(dst);
            }
        }
        assert_eq!(skipped, [child.clone(), leaf.clone()].into_iter().collect());
        assert!(matches!(
            receiver.reply().await,
            remote::protocol::DestinationMessage::DestinationDone
        ));
        receiver.stopped().await;
        assert!(!child.exists());
        let error = receiver.errors.take_error().unwrap();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }
    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn early_eof_restores_secured_reused_directory_acl_on_the_held_inode() {
        const TEST_NAME: &str = "destination::teardown_tests::early_eof_restores_secured_reused_directory_acl_on_the_held_inode";
        if !common::safedir::openat2_available() {
            return;
        }
        if crate::test_process::run_in_child(TEST_NAME) {
            return;
        }
        common::safedir::enable_strict_operand_resolution();
        let tmp = tempfile::tempdir().unwrap();
        let canonical_tmp = tmp.path().canonicalize().unwrap();
        let root = canonical_tmp.join("root");
        std::fs::create_dir(&root).unwrap();
        let mut acl = 2u32.to_le_bytes().to_vec();
        for (tag, permission) in [(1u16, 7u16), (4, 5), (32, 0)] {
            acl.extend_from_slice(&tag.to_le_bytes());
            acl.extend_from_slice(&permission.to_le_bytes());
            acl.extend_from_slice(&u32::MAX.to_le_bytes());
        }
        let fd = std::fs::File::open(&root).unwrap();
        common::safedir::apply_acls_fd(
            fd.as_fd(),
            common::Side::Destination,
            &common::safedir::Acls {
                access: None,
                default: Some(acl.clone()),
            },
            true,
        )
        .await
        .unwrap();
        let mut receiver = ReceiverFixture::new(tmp.path(), 1, 8, false);
        let send = receiver.send.clone();
        let held_send = send.lock().await;
        receiver.begin(&root, true).await;
        let dir = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Some(dir) = receiver.tracker.with_state(|state| state.get_dir(&root)) {
                    break dir;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(dir.read_acls().await.unwrap().default, None);
        std::fs::rename(&root, tmp.path().join("held-inode")).unwrap();
        std::fs::create_dir(&root).unwrap();
        receiver.end(&root, 0).await;
        receiver.discovery_complete().await;
        receiver.source.close().await.unwrap();
        receiver.stopped().await;
        assert!(
            !receiver
                .tracker
                .with_state(|state| state.transfer_complete())
        );
        drop(receiver);
        drop(held_send);
        assert_eq!(dir.read_acls().await.unwrap().default, Some(acl));
        let replacement = Dir::open_root_dir(&root, false, common::Side::Destination)
            .await
            .unwrap();
        assert_eq!(replacement.read_acls().await.unwrap().default, None);
        crate::test_process::completed(TEST_NAME);
    }

    #[tokio::test]
    async fn directory_completion_does_not_restart_a_fragmented_control_read() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let gate = PreparationGate::new(&root, 0);
        let (mut source, receive) = tokio::io::duplex(4096);
        let (writer, replies) = tokio::io::duplex(4096);
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(writer)),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let task = tokio::spawn(async move {
            process_control_stream(
                None,
                &testutils::copy_settings(),
                0,
                std::num::NonZeroUsize::MIN,
                std::num::NonZeroUsize::new(2).unwrap(),
                &common::preserve::preserve_none(),
                remote::streams::BoxedRecvStream::new(Box::new(receive)),
                tracker.clone(),
                send,
                test_pool(&tracker),
                errors,
            )
            .await
        });
        remote::streams::SendStream::new(&mut source)
            .send_control_message(&remote::protocol::SourceMessage::DirectoryBegin {
                admission: remote::protocol::DirectoryClass::Normal,
                src: root.clone(),
                dst: root.clone(),
                metadata: remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap()),
                is_root: true,
                keep_if_empty: true,
            })
            .await
            .unwrap();
        gate.started().await;
        let mut frame = Vec::new();
        remote::streams::SendStream::new(&mut frame)
            .send_control_message(&remote::protocol::SourceMessage::DirectoryEnd {
                src: root.clone(),
                dst: root.clone(),
                entry_count: 0,
                delete_authorized: false,
            })
            .await
            .unwrap();
        source.write_all(&frame[..5]).await.unwrap();
        gate.release();
        let mut replies = remote::streams::RecvStream::new(replies);
        assert!(matches!(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                replies.recv_object::<remote::protocol::DestinationMessage>()
            )
            .await
            .unwrap()
            .unwrap(),
            Some(remote::protocol::DestinationMessage::DirectoryReady { .. })
        ));
        source.write_all(&frame[5..]).await.unwrap();
        remote::streams::SendStream::new(&mut source)
            .send_control_message(&remote::protocol::SourceMessage::DiscoveryComplete {
                has_root_item: true,
            })
            .await
            .unwrap();
        assert!(matches!(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                replies.recv_object::<remote::protocol::DestinationMessage>()
            )
            .await
            .unwrap()
            .unwrap(),
            Some(remote::protocol::DestinationMessage::DestinationDone)
        ));
        tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn control_decode_failure_joins_directory_jobs_before_returning() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let gate = PreparationGate::new(&root, 0);
        let (mut source, destination) = tokio::io::duplex(4096);
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        common::task_scope::scope_tasks(async {
            let settings = testutils::copy_settings();
            let preserve = common::preserve::preserve_none();
            let control = process_control_stream(
                None,
                &settings,
                0,
                std::num::NonZeroUsize::MIN,
                std::num::NonZeroUsize::new(2).unwrap(),
                &preserve,
                remote::streams::BoxedRecvStream::new(Box::new(destination)),
                tracker.clone(),
                send,
                test_pool(&tracker),
                errors,
            );
            let corrupt_source = async {
                remote::streams::SendStream::new(&mut source)
                    .send_control_message(&remote::protocol::SourceMessage::DirectoryBegin {
                        admission: remote::protocol::DirectoryClass::Normal,
                        src: root.clone(),
                        dst: root.clone(),
                        metadata: remote::protocol::Metadata::from(
                            &std::fs::metadata(tmp.path()).unwrap(),
                        ),
                        is_root: true,
                        keep_if_empty: true,
                    })
                    .await
                    .unwrap();
                gate.started().await;
                source.write_all(&[0, 0, 0, 0]).await.unwrap();
            };
            let (result, ()) = tokio::join!(control, corrupt_source);
            assert!(result.unwrap_err().is::<ControlMessageFailure>());
            assert_eq!(
                gate.state.active.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "control error returned before its directory job dropped"
            );
            assert!(!tracker.with_state(|state| state.transfer_complete()));
        })
        .await;
        assert!(!root.exists());
    }

    #[tokio::test]
    async fn sibling_registration_during_finalizer_teardown_preserves_original_cause() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let failed = root.join("failed");
        let sibling = root.join("sibling");
        std::fs::create_dir_all(&failed).unwrap();
        std::fs::create_dir(&sibling).unwrap();
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let mut preserve = common::preserve::preserve_none();
        preserve.dir.user_and_time.time = true;
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            preserve,
            true,
            errors.clone(),
        );
        let metadata = remote::protocol::Metadata::from(&std::fs::metadata(&root).unwrap());
        for (path, is_root) in [(&root, true), (&failed, false)] {
            let admission = tracker
                .with_state(|state| state.admit_directory(path, is_root))
                .unwrap();
            let dir = Arc::new(
                Dir::open_root_dir(path, false, common::Side::Destination)
                    .await
                    .unwrap(),
            );
            let mut entry_metadata = metadata.clone();
            if !is_root {
                entry_metadata.mtime_nsec = 1_000_000_000;
            }
            tracker
                .register_directory(admission, dir, entry_metadata, false, true, None)
                .unwrap();
            tracker.mark_announced(path).await.unwrap();
        }
        tracker.seal_directory(&root, 2).await.unwrap();
        let mut admission = Some(
            tracker
                .with_state(|state| state.admit_directory(&sibling, false))
                .unwrap(),
        );
        // retain the actual finalizer failure before its worker publishes it; shared cancellation
        // must make a sibling's registration refusal benign without losing this original cause
        let original = tracker.seal_directory(&failed, 0).await.unwrap_err();
        assert_eq!(
            original
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .raw_os_error(),
            Some(libc::EINVAL)
        );
        assert!(tracker.with_state(|state| state.is_closing()));
        let pool = test_pool(&tracker);
        publish_announce_failure(
            &tracker,
            &errors,
            prepare_and_announce_directory(
                &testutils::copy_settings(),
                &tracker,
                &send,
                &pool,
                &errors,
                &mut admission,
                &sibling,
                &sibling,
                metadata,
                false,
                true,
                Arc::new(tokio::sync::Semaphore::new(1)),
                Arc::new(tokio::sync::Semaphore::new(1)),
                0,
                std::num::NonZeroUsize::MIN,
                None,
            ),
        )
        .await;
        assert!(
            !errors.has_errors(),
            "a derivative registration refusal must not publish a competing cause"
        );
        publish_announce_failure(&tracker, &errors, async { Err(original) }).await;
        assert!(pool.shutdown.is_cancelled());
        let reported = errors.take_error().unwrap();
        assert_eq!(
            reported
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .raw_os_error(),
            Some(libc::EINVAL)
        );
        assert!(format!("{reported:#}").contains("failed to set metadata on directory"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn finalizer_failure_is_published_before_its_cancelled_job_finishes() {
        let tmp = tempfile::tempdir().unwrap();
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let mut preserve = common::preserve::preserve_none();
        preserve.dir.user_and_time.time = true;
        let tracker =
            directory_tracker::SharedDirectoryTracker::new(send, preserve, true, errors.clone());
        let path = tmp.path().to_owned();
        let admission = tracker
            .with_state(|state| state.admit_directory(&path, true))
            .unwrap();
        let directory = Arc::new(
            Dir::open_root_dir(&path, false, common::Side::Destination)
                .await
                .unwrap(),
        );
        let mut metadata = remote::protocol::Metadata::from(&std::fs::metadata(&path).unwrap());
        metadata.mtime_nsec = 1_000_000_000;
        tracker
            .register_directory(admission, directory, metadata, false, true, None)
            .unwrap();
        tracker.seal_directory(&path, 0).await.unwrap();
        let (failed, failure) = tokio::sync::oneshot::channel();
        let (release, paused) = std::sync::mpsc::channel();
        common::task_scope::scope_tasks(async {
            let mut jobs = tokio::task::JoinSet::new();
            let (job_tracker, job_errors) = (tracker.clone(), errors.clone());
            common::task_scope::spawn_tracked(&mut jobs, async move {
                let finalizer = job_tracker.clone();
                publish_announce_failure(&job_tracker, &job_errors, async move {
                    let error = finalizer.mark_announced(&path).await.unwrap_err();
                    failed.send(()).unwrap();
                    // pause this poll after the claim cancels, before the wrapper publishes its
                    // error. A concurrent abort must wait for this poll to publish and finish.
                    paused
                        .recv_timeout(std::time::Duration::from_secs(5))
                        .unwrap();
                    Err(error)
                })
                .await;
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), failure)
                .await
                .unwrap()
                .unwrap();
            assert!(tracker.shutdown().is_cancelled());
            assert!(!errors.has_errors());
            let mut joining = Box::pin(jobs.shutdown());
            assert!(joining.as_mut().now_or_never().is_none());
            release.send(()).unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5), joining)
                .await
                .expect("shutdown must join the error publisher");
        })
        .await;
        let error = errors
            .take_error()
            .expect("cancelled job must retain its cause");
        assert_eq!(
            error
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .raw_os_error(),
            Some(libc::EINVAL)
        );
        assert!(format!("{error:#}").contains("failed to set metadata on directory"));
        assert!(!tracker.with_state(|state| state.transfer_complete()));
    }

    fn summary() -> common::copy::Summary {
        common::copy::Summary::default()
    }

    // ── choose_final_result: the completion-gate decision matrix ──

    async fn assert_control_failure_survives_completion(
        message: remote::protocol::SourceMessage,
        completes_before_rejection: bool,
        file_failed: bool,
    ) {
        let (source, destination) = tokio::io::duplex(4096);
        let mut source = remote::streams::SendStream::new(source);
        source.send_control_message(&message).await.unwrap();
        source.close().await.unwrap();
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        tracker
            .with_state(|state| state.finish_discovery(true))
            .unwrap();
        if completes_before_rejection {
            tracker.with_state(directory_tracker::DirectoryTracker::set_root_complete);
        }
        let control_result = process_control_stream(
            None,
            &testutils::copy_settings(),
            10,
            std::num::NonZeroUsize::MIN,
            std::num::NonZeroUsize::new(8).unwrap(),
            &common::preserve::preserve_none(),
            remote::streams::BoxedRecvStream::new(Box::new(destination)),
            tracker.clone(),
            send,
            test_pool(&tracker),
            errors.clone(),
        )
        .await;
        assert!(
            control_result.is_err(),
            "the receiver must reject the control message"
        );
        if !completes_before_rejection {
            tracker.with_state(directory_tracker::DirectoryTracker::set_root_complete);
        }
        assert!(
            tracker.with_state(|state| state.is_done()),
            "exercise final selection after logical completion"
        );
        let completed = tracker.with_state(|state| state.transfer_complete());
        assert!(!completed, "a rejected control message cannot send Done");
        let file_result = if file_failed {
            Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "file stream closed during teardown",
            )
            .into())
        } else {
            Ok(())
        };
        let error = choose_final_result(
            errors.take_error(),
            file_result,
            control_result,
            completed,
            None,
            summary(),
        )
        .expect_err("completion must not turn a rejected control message into success");
        assert!(format!("{error:#}").contains("structural message after DiscoveryComplete"));
    }
    struct FailingDoneWriter {
        fail_close: bool,
    }
    #[derive(Clone, Copy, Debug)]
    enum DoneFailure {
        Write,
        Flush,
        Close,
    }
    struct FailAfterReadyWriter {
        failure: DoneFailure,
        done_frame: Vec<u8>,
        done_started: bool,
        io_calls: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl tokio::io::AsyncWrite for FailAfterReadyWriter {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            bytes: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            self.io_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let is_done = bytes == self.done_frame.as_slice();
            if (is_done || self.done_started) && matches!(self.failure, DoneFailure::Write) {
                if self.done_started {
                    return std::task::Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "original partial Done write cause",
                    )));
                }
                self.done_started = true;
                return std::task::Poll::Ready(Ok(bytes.len().min(1)));
            }
            self.done_started |= is_done;
            std::task::Poll::Ready(Ok(bytes.len()))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            self.io_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.done_started && matches!(self.failure, DoneFailure::Flush) {
                return std::task::Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "original Done flush cause",
                )));
            }
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            self.io_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.done_started && matches!(self.failure, DoneFailure::Close) {
                std::task::Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "original Done close cause",
                )))
            } else {
                std::task::Poll::Ready(Ok(()))
            }
        }
    }
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end test covering Write/Flush/Close DestinationDone failure modes"
    )]
    #[tokio::test]
    async fn directory_completion_done_failure_preserves_one_original_cause() {
        for failure in [DoneFailure::Write, DoneFailure::Flush, DoneFailure::Close] {
            let tmp = tempfile::tempdir().unwrap();
            let mut done_frame = Vec::new();
            remote::streams::SendStream::new(&mut done_frame)
                .send_control_message(&remote::protocol::DestinationMessage::DestinationDone)
                .await
                .unwrap();
            let io_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(FailAfterReadyWriter {
                    failure,
                    done_frame,
                    done_started: false,
                    io_calls: io_calls.clone(),
                })),
            ));
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                false,
                errors.clone(),
            );
            let admission = tracker
                .with_state(|state| state.admit_directory(tmp.path(), true))
                .unwrap();
            tracker
                .register_directory(
                    admission,
                    Arc::new(
                        Dir::open_root_dir(tmp.path(), false, common::Side::Destination)
                            .await
                            .unwrap(),
                    ),
                    remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap()),
                    false,
                    true,
                    None,
                )
                .unwrap();
            tracker.seal_directory(tmp.path(), 0).await.unwrap();
            let (source, destination) = tokio::io::duplex(4096);
            let mut source = remote::streams::SendStream::new(source);
            source
                .send_control_message(&remote::protocol::SourceMessage::DiscoveryComplete {
                    has_root_item: true,
                })
                .await
                .unwrap();
            let pool = test_pool(&tracker);
            let settings = testutils::copy_settings();
            let preserve = common::preserve::preserve_none();
            let mut control = Box::pin(process_control_stream(
                None,
                &settings,
                0,
                std::num::NonZeroUsize::MIN,
                std::num::NonZeroUsize::new(2).unwrap(),
                &preserve,
                remote::streams::BoxedRecvStream::new(Box::new(destination)),
                tracker.clone(),
                send.clone(),
                pool.clone(),
                errors.clone(),
            ));
            assert!(control.as_mut().now_or_never().is_none());
            let announce = publish_announce_failure(
                &tracker,
                &errors,
                announce_directory_ready(
                    &tracker,
                    &send,
                    &pool,
                    tmp.path(),
                    tmp.path(),
                    Vec::new(),
                    true,
                ),
            );
            let (control_result, ()) = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                Box::pin(async { tokio::join!(control, announce) }),
            )
            .await
            .unwrap();
            let calls_after_failure = io_calls.load(std::sync::atomic::Ordering::SeqCst);
            tracker.close_stream().await;
            assert_eq!(
                io_calls.load(std::sync::atomic::Ordering::SeqCst),
                calls_after_failure,
                "cleanup retried I/O after the terminal write failed"
            );
            let error = choose_final_result(
                errors.take_error(),
                Ok(()),
                control_result,
                tracker.with_state(|state| state.transfer_complete()),
                None,
                summary(),
            )
            .unwrap_err();
            assert_eq!(
                error
                    .root_cause()
                    .downcast_ref::<std::io::Error>()
                    .map(std::io::Error::kind),
                Some(std::io::ErrorKind::PermissionDenied),
                "Done failure lost its original typed cause: {failure:?}: {error:#}"
            );
            assert!(!format!("{error:#}").contains("DestinationDone failed"));
        }
    }
    #[tokio::test]
    async fn control_framing_failure_precedes_earlier_recoverable_file_error() {
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        errors.push(
            std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "earlier recoverable file error",
            )
            .into(),
        );
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        ));
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let control_result = process_control_stream(
            None,
            &testutils::copy_settings(),
            0,
            std::num::NonZeroUsize::MIN,
            std::num::NonZeroUsize::new(2).unwrap(),
            &common::preserve::preserve_none(),
            remote::streams::BoxedRecvStream::new(Box::new(std::io::Cursor::new(vec![
                0u8, 0, 0, 0,
            ]))),
            tracker.clone(),
            send,
            test_pool(&tracker),
            errors.clone(),
        )
        .await;
        assert!(
            control_result
                .as_ref()
                .unwrap_err()
                .is::<ControlMessageFailure>()
        );
        let error = choose_final_result(
            errors.take_error(),
            Ok(()),
            control_result,
            tracker.with_state(|state| state.transfer_complete()),
            None,
            summary(),
        )
        .unwrap_err();
        assert!(
            format!("{error:#}").contains("Failed to receive source message"),
            "{error:#}"
        );
    }
    #[derive(Default)]
    struct ReleaseWriterState {
        bytes: Vec<u8>,
        flushes: usize,
        block_flush: bool,
        fail_flush: bool,
        waker: Option<std::task::Waker>,
    }
    struct ReleaseWriter(Arc<std::sync::Mutex<ReleaseWriterState>>);
    impl tokio::io::AsyncWrite for ReleaseWriter {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            bytes: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            self.0.lock().unwrap().bytes.extend_from_slice(bytes);
            std::task::Poll::Ready(Ok(bytes.len()))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            let mut state = self.0.lock().unwrap();
            if state.block_flush {
                state.waker = Some(cx.waker().clone());
                return std::task::Poll::Pending;
            }
            state.flushes += 1;
            if state.fail_flush {
                std::task::Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "original directory release flush cause",
                )))
            } else {
                std::task::Poll::Ready(Ok(()))
            }
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    fn queued_directory_releases(count: usize) -> resources::DirectoryLifetimes {
        let mut lifetimes = resources::DirectoryLifetimes::new(remote::protocol::DirectoryLimits {
            normal: std::num::NonZeroUsize::new(count).unwrap(),
            reserve: std::num::NonZeroUsize::MIN,
        });
        for index in 0..count {
            let path = std::path::PathBuf::from(format!("/directory-{index}"));
            let lease = lifetimes
                .admit(&path, &path, remote::protocol::DirectoryClass::Normal)
                .unwrap();
            lifetimes.ended(&path, &path).unwrap();
            drop(lease);
        }
        lifetimes
    }
    async fn released_paths(bytes: Vec<u8>) -> Vec<std::path::PathBuf> {
        let mut reader = remote::streams::RecvStream::new(std::io::Cursor::new(bytes));
        let mut paths = Vec::new();
        while let Some(message) = reader
            .recv_object::<remote::protocol::DestinationMessage>()
            .await
            .unwrap()
        {
            let remote::protocol::DestinationMessage::DirectoryReleased { src, dst } = message
            else {
                panic!("expected directory release, got {message:?}");
            };
            assert_eq!(src, dst);
            paths.push(dst);
        }
        paths
    }
    #[tokio::test]
    async fn queued_directory_releases_share_a_bounded_flush() {
        let output = Arc::new(std::sync::Mutex::new(ReleaseWriterState::default()));
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(ReleaseWriter(output.clone()))),
        ));
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            Arc::new(common::error_collector::ErrorCollector::default()),
        );
        let pool = test_pool(&tracker);
        let mut lifetimes = queued_directory_releases(65);
        let first = lifetimes.next_release().await;
        flush_directory_releases(&mut lifetimes, first, &send, &pool)
            .now_or_never()
            .expect("queued releases must not wait to fill a batch")
            .unwrap();
        let bytes = {
            let output = output.lock().unwrap();
            assert_eq!(output.flushes, 1);
            output.bytes.clone()
        };
        assert_eq!(
            released_paths(bytes).await,
            (0..64)
                .map(|index| std::path::PathBuf::from(format!("/directory-{index}")))
                .collect::<Vec<_>>()
        );
        assert!(!lifetimes.is_empty(), "the next batch must remain charged");
        let last = lifetimes.try_next_release().unwrap();
        assert_eq!(last.pair.dst, std::path::Path::new("/directory-64"));
        assert!(lifetimes.try_next_release().is_none());
        flush_directory_releases(&mut lifetimes, last, &send, &pool)
            .now_or_never()
            .expect("a partial batch must flush immediately")
            .unwrap();
        assert!(lifetimes.is_empty(), "every flushed release must retire");
        let bytes = {
            let output = output.lock().unwrap();
            assert_eq!(output.flushes, 2);
            output.bytes.clone()
        };
        assert_eq!(
            released_paths(bytes).await,
            (0..65)
                .map(|index| std::path::PathBuf::from(format!("/directory-{index}")))
                .collect::<Vec<_>>()
        );
    }
    #[tokio::test]
    async fn failed_directory_release_flush_keeps_every_lifetime_charged() {
        let output = Arc::new(std::sync::Mutex::new(ReleaseWriterState {
            block_flush: true,
            fail_flush: true,
            ..Default::default()
        }));
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(ReleaseWriter(output.clone()))),
        ));
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            Arc::new(common::error_collector::ErrorCollector::default()),
        );
        let pool = test_pool(&tracker);
        let mut lifetimes = queued_directory_releases(2);
        let first = lifetimes.next_release().await;
        let mut flush = Box::pin(flush_directory_releases(
            &mut lifetimes,
            first,
            &send,
            &pool,
        ));
        assert!(flush.as_mut().now_or_never().is_none());
        let bytes = {
            let mut output = output.lock().unwrap();
            output.block_flush = false;
            output.waker.take().unwrap().wake();
            output.bytes.clone()
        };
        let error = flush.await.unwrap_err();
        assert!(error.is::<ControlMessageFailure>());
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            released_paths(bytes).await,
            ["/directory-0", "/directory-1"].map(std::path::PathBuf::from)
        );
        for path in ["/directory-0", "/directory-1"] {
            let path = std::path::Path::new(path);
            assert!(
                lifetimes
                    .admit(path, path, remote::protocol::DirectoryClass::Normal)
                    .is_err(),
                "a failed flush retired {path:?} before acknowledgement"
            );
        }
        assert!(!lifetimes.is_empty());
    }
    #[tokio::test]
    async fn peer_release_send_closure_preserves_collected_destination_error() {
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        errors.push(
            std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "destination entry permission failure",
            )
            .into(),
        );
        let (writer, peer) = tokio::io::duplex(64);
        drop(peer);
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(writer)),
        ));
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let pool = test_pool(&tracker);
        let mut lifetimes = resources::DirectoryLifetimes::new(remote::protocol::DirectoryLimits {
            normal: std::num::NonZeroUsize::MIN,
            reserve: std::num::NonZeroUsize::MIN,
        });
        let path = std::path::Path::new("/directory");
        drop(
            lifetimes
                .admit(path, path, remote::protocol::DirectoryClass::Normal)
                .unwrap(),
        );
        let released = lifetimes.next_release().await;
        let result = flush_directory_releases(&mut lifetimes, released, &send, &pool).await;
        assert!(result.is_err(), "a lost release must fail the transfer");
        let error =
            choose_final_result(errors.take_error(), Ok(()), result, false, None, summary())
                .unwrap_err();
        assert_eq!(
            error
                .root_cause()
                .downcast_ref::<std::io::Error>()
                .map(std::io::Error::kind),
            Some(std::io::ErrorKind::PermissionDenied),
            "{error:#}"
        );
    }
    #[tokio::test]
    async fn peer_control_closure_preserves_collected_destination_error() {
        for kind in [
            std::io::ErrorKind::UnexpectedEof,
            std::io::ErrorKind::ConnectionReset,
        ] {
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            errors.push(
                std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "destination entry permission failure",
                )
                .into(),
            );
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
            ));
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                false,
                errors.clone(),
            );
            let result = process_control_stream(
                None,
                &testutils::copy_settings(),
                0,
                std::num::NonZeroUsize::MIN,
                std::num::NonZeroUsize::new(2).unwrap(),
                &common::preserve::preserve_none(),
                remote::streams::BoxedRecvStream::new(Box::new(FailingReader(kind))),
                tracker.clone(),
                send,
                test_pool(&tracker),
                errors.clone(),
            )
            .await;
            assert!(
                result.is_err(),
                "peer closure must fail an incomplete transfer"
            );
            let error =
                choose_final_result(errors.take_error(), Ok(()), result, false, None, summary())
                    .unwrap_err();
            assert_eq!(
                error
                    .root_cause()
                    .downcast_ref::<std::io::Error>()
                    .map(std::io::Error::kind),
                Some(std::io::ErrorKind::PermissionDenied),
                "{error:#}"
            );
        }
    }
    #[tokio::test]
    async fn control_tls_closure_is_benign_only_after_done_was_sent() {
        for sent in [false, true] {
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
            ));
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                false,
                errors.clone(),
            );
            if sent {
                receive_test_root_control(
                    tracker.clone(),
                    send,
                    errors.clone(),
                    vec![remote::protocol::SourceMessage::DiscoveryComplete {
                        has_root_item: false,
                    }],
                )
                .await
                .unwrap();
            } else {
                tracker
                    .with_state(|state| state.finish_discovery(false))
                    .unwrap();
            }
            let closure =
                remote::streams::RecvStream::new(FailingReader(std::io::ErrorKind::UnexpectedEof))
                    .recv_object::<remote::protocol::SourceMessage>()
                    .await
                    .unwrap_err();
            assert!(tracker.with_state(|state| state.is_done()));
            assert_eq!(tracker.with_state(|state| state.transfer_complete()), sent);
            let result = choose_final_result(
                errors.take_error(),
                Ok(()),
                Err(closure),
                tracker.with_state(|state| state.transfer_complete()),
                None,
                summary(),
            );
            assert_eq!(result.is_ok(), sent);
        }
    }
    impl tokio::io::AsyncWrite for FailingDoneWriter {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            bytes: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if self.fail_close {
                std::task::Poll::Ready(Ok(bytes.len()))
            } else {
                std::task::Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "original Done write cause",
                )))
            }
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "original Done close cause",
            )))
        }
    }
    #[tokio::test]
    async fn done_write_and_close_failures_return_the_original_cause() {
        for fail_close in [false, true] {
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(FailingDoneWriter { fail_close })),
            ));
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                false,
                errors.clone(),
            );
            let control_result = receive_test_root_control(
                tracker.clone(),
                send,
                errors.clone(),
                vec![remote::protocol::SourceMessage::DiscoveryComplete {
                    has_root_item: false,
                }],
            )
            .await;
            assert!(
                control_result.is_err(),
                "the failed Done owner must exit its receiver"
            );
            assert!(!tracker.send_destination_done().await.unwrap());
            assert!(!tracker.with_state(|state| state.transfer_complete()));
            assert!(tracker.with_state(|state| state.is_done()));
            assert!(
                !errors.has_errors(),
                "the control owner returns its error once"
            );
            assert_eq!(
                control_result
                    .as_ref()
                    .unwrap_err()
                    .downcast_ref::<std::io::Error>()
                    .unwrap()
                    .kind(),
                std::io::ErrorKind::PermissionDenied
            );
            let error = choose_final_result(
                None,
                Ok(()),
                control_result,
                tracker.with_state(|state| state.transfer_complete()),
                None,
                summary(),
            )
            .unwrap_err();

            assert!(format!("{error:#}").contains(if fail_close {
                "original Done close cause"
            } else {
                "original Done write cause"
            }));
        }
    }
    #[tokio::test]
    async fn cancelled_control_done_leaves_the_transfer_incomplete() {
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let mut frame = Vec::new();
        remote::streams::SendStream::new(&mut frame)
            .send_control_message(&remote::protocol::SourceMessage::DiscoveryComplete {
                has_root_item: false,
            })
            .await
            .unwrap();
        let held = send.lock().await;
        let settings = testutils::copy_settings();
        let preserve = common::preserve::preserve_none();
        let mut control = Box::pin(process_control_stream(
            None,
            &settings,
            10,
            std::num::NonZeroUsize::MIN,
            std::num::NonZeroUsize::new(8).unwrap(),
            &preserve,
            remote::streams::BoxedRecvStream::new(Box::new(std::io::Cursor::new(frame))),
            tracker.clone(),
            send.clone(),
            test_pool(&tracker),
            errors.clone(),
        ));
        assert!(
            control.as_mut().now_or_never().is_none(),
            "the control owner must wait for its writer"
        );
        drop(control);
        drop(held);
        assert!(tracker.with_state(|state| state.is_done()));
        assert!(!tracker.send_destination_done().await.unwrap());
        let error = choose_final_result(
            errors.take_error(),
            Ok(()),
            Ok(()),
            tracker.with_state(|state| state.transfer_complete()),
            None,
            summary(),
        )
        .unwrap_err();
        assert!(format!("{error:#}").contains("incomplete transfer"));
    }

    #[tokio::test]
    async fn duplicate_discovery_marker_remains_fatal_after_completion() {
        for (completes_before_rejection, file_failed) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            assert_control_failure_survives_completion(
                remote::protocol::SourceMessage::DiscoveryComplete {
                    has_root_item: true,
                },
                completes_before_rejection,
                file_failed,
            )
            .await;
        }
    }
    #[tokio::test]
    async fn late_structural_message_remains_fatal_after_completion() {
        for (completes_before_rejection, file_failed) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            assert_control_failure_survives_completion(
                remote::protocol::SourceMessage::DirectoryEnd {
                    src: "/src".into(),
                    dst: "/dst".into(),
                    entry_count: 0,
                    delete_authorized: false,
                },
                completes_before_rejection,
                file_failed,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn control_read_failure_remains_fatal_with_only_logical_completion() {
        for (malformed, tearing_down) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let reader: remote::streams::BoxedRead = if malformed {
                Box::new(std::io::Cursor::new(vec![0u8, 0, 0, 0]))
            } else {
                Box::new(FailingReader(std::io::ErrorKind::ConnectionReset))
            };
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
            ));
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                false,
                errors.clone(),
            );
            tracker
                .with_state(|state| state.finish_discovery(false))
                .unwrap();
            let pool = test_pool(&tracker);
            if tearing_down {
                pool.shutdown.cancel();
            }
            let control_result = process_control_stream(
                None,
                &testutils::copy_settings(),
                10,
                std::num::NonZeroUsize::MIN,
                std::num::NonZeroUsize::new(8).unwrap(),
                &common::preserve::preserve_none(),
                remote::streams::RecvStream::new(reader),
                tracker.clone(),
                send,
                pool,
                errors.clone(),
            )
            .await;
            assert!(control_result.is_err());
            let result = choose_final_result(
                errors.take_error(),
                Ok(()),
                control_result,
                tracker.with_state(|state| state.transfer_complete()),
                None,
                summary(),
            );
            assert!(
                result.is_err(),
                "logical completion without Sent cannot authorize success"
            );
        }
    }

    #[test]
    fn recorded_error_is_reported_even_when_completed() {
        let r = choose_final_result(
            Some(anyhow::anyhow!("permission denied writing file")),
            Ok(()),
            Ok(()),
            true,
            None,
            summary(),
        );
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("permission denied writing file"), "{e}");
    }

    #[test]
    fn incomplete_without_a_recorded_error_fails_synthetically() {
        // a premature closure records nothing and the streams close cleanly, but the tracker never
        // reached is_done() — must NOT report success.
        let r = choose_final_result(None, Ok(()), Ok(()), false, None, summary());
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.to_lowercase().contains("incomplete"), "{e}");
    }

    #[test]
    fn incomplete_prefers_the_specific_stream_cause() {
        let r = choose_final_result(
            None,
            Ok(()),
            Err(anyhow::anyhow!("Permission denied creating /dst/foo")),
            false,
            None,
            summary(),
        );
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("Permission denied creating /dst/foo"), "{e}");
        assert!(e.contains("incomplete transfer"), "{e}");
    }

    #[test]
    fn incomplete_prefers_the_connect_cause_over_stream_symptom() {
        // Finding #5: a premature connect failure stashes its cause; the gate names it (over a
        // generic message or a select_result teardown symptom).
        let r = choose_final_result(
            None,
            Ok(()),
            Err(anyhow::anyhow!("peer closed connection")), // teardown symptom
            false,
            Some(anyhow::anyhow!("connection refused")), // the real connect cause
            summary(),
        );
        let e = format!("{:#}", r.unwrap_err());
        assert!(e.contains("connection refused"), "{e}");
        assert!(e.contains("incomplete transfer"), "{e}");
    }

    #[tokio::test]
    async fn control_reply_failure_after_teardown_preserves_data_connect_cause() {
        for tearing_down in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let (source, destination) = tokio::io::duplex(4096);
            let mut source = remote::streams::SendStream::new(source);
            source
                .send_control_message(&remote::protocol::SourceMessage::DirectoryBegin {
                    admission: remote::protocol::DirectoryClass::Normal,
                    src: "/src".into(),
                    dst: tmp.path().to_owned(),
                    metadata: remote::protocol::Metadata::from(
                        &std::fs::metadata(tmp.path()).unwrap(),
                    ),
                    is_root: true,
                    keep_if_empty: true,
                })
                .await
                .unwrap();
            let (writer, closed_peer) = tokio::io::duplex(4096);
            drop(closed_peer);
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(writer)),
            ));
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                false,
                errors.clone(),
            );
            let pool = test_pool(&tracker);
            pool.shutdown.record_first_connect_error(
                std::io::Error::from_raw_os_error(libc::ECONNREFUSED).into(),
            );
            if tearing_down {
                tracker.close_stream().await;
            }
            let control = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                process_control_stream(
                    None,
                    &testutils::copy_settings(),
                    10,
                    std::num::NonZeroUsize::MIN,
                    std::num::NonZeroUsize::new(8).unwrap(),
                    &common::preserve::preserve_none(),
                    remote::streams::BoxedRecvStream::new(Box::new(destination)),
                    tracker.clone(),
                    send,
                    pool.clone(),
                    errors.clone(),
                ),
            )
            .await
            .expect("failed acknowledgement must not hang");
            let error = choose_final_result(
                errors.take_error(),
                Ok(()),
                control,
                tracker.with_state(|state| state.is_done()),
                pool.shutdown.take_first_connect_error(),
                summary(),
            )
            .unwrap_err();
            assert_eq!(
                error
                    .root_cause()
                    .downcast_ref::<std::io::Error>()
                    .unwrap()
                    .kind(),
                if tearing_down {
                    std::io::ErrorKind::ConnectionRefused
                } else {
                    std::io::ErrorKind::BrokenPipe
                },
                "tearing_down={tearing_down}: {error:#}"
            );
        }
    }

    #[tokio::test]
    async fn announcer_teardown_does_not_hide_independent_filesystem_failure() {
        for failed_reply in [false, true] {
            let (writer, closed_peer) = tokio::io::duplex(4096);
            drop(closed_peer);
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(writer)),
            ));
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                false,
                errors.clone(),
            );
            let pool = test_pool(&tracker);
            pool.shutdown.record_first_connect_error(
                std::io::Error::from_raw_os_error(libc::ECONNREFUSED).into(),
            );
            pool.shutdown.cancel();
            if failed_reply {
                publish_announce_failure(
                    &tracker,
                    &errors,
                    announce_directory_ready(
                        &tracker,
                        &send,
                        &pool,
                        std::path::Path::new("/src"),
                        std::path::Path::new("/dst"),
                        Vec::new(),
                        true,
                    ),
                )
                .await;
            } else {
                publish_announce_failure(&tracker, &errors, async {
                    Err(std::io::Error::from_raw_os_error(libc::EPIPE).into())
                })
                .await;
            }
            let error = choose_final_result(
                errors.take_error(),
                Ok(()),
                Ok(()),
                false,
                pool.shutdown.take_first_connect_error(),
                summary(),
            )
            .unwrap_err();
            assert_eq!(
                error
                    .root_cause()
                    .downcast_ref::<std::io::Error>()
                    .unwrap()
                    .kind(),
                if failed_reply {
                    std::io::ErrorKind::ConnectionRefused
                } else {
                    std::io::ErrorKind::BrokenPipe
                },
                "failed_reply={failed_reply}: {error:#}"
            );
        }
    }

    #[test]
    fn completed_ignores_a_stashed_connect_cause_from_a_benign_reconnect() {
        // Finding #5: a worker that looped to connect() as the source stopped accepting after
        // DestinationDone stashes "connection refused", but the transfer COMPLETED — must be success.
        let r = choose_final_result(
            None,
            Ok(()),
            Ok(()),
            true,
            Some(anyhow::anyhow!("connection refused")),
            summary(),
        );
        assert!(
            r.is_ok(),
            "a completed transfer must not fail on a benign late-reconnect connect error"
        );
    }

    #[test]
    fn completed_with_no_error_is_success() {
        assert!(choose_final_result(None, Ok(()), Ok(()), true, None, summary()).is_ok());
    }

    #[test]
    fn completed_swallows_a_late_teardown_symptom() {
        // once complete, a late control error is only a teardown symptom (e.g. a control send that
        // lost the race with the stream close) — success must not flip to failure.
        let r = choose_final_result(
            None,
            Ok(()),
            Err(anyhow::anyhow!("peer closed connection")),
            true,
            None,
            summary(),
        );
        assert!(
            r.is_ok(),
            "a completed transfer must not fail on a teardown symptom"
        );
    }

    // ── the deadlock-freedom property of the teardown combinator ──

    /// Reproduces the shape that deadlocked before the fix: a "signal" that needs a mutex (the
    /// control send lock) and a "loser" future that is SUSPENDED holding that mutex across an await.
    /// The old inline form (`signal.await; loser.await`) parks the signal on the mutex while the
    /// never-polled loser holds it → deadlock. `tokio::join!(signal, loser)` polls both, so the loser
    /// makes progress, releases the lock, and the signal completes. This pins the async-ordering
    /// property the real `run_destination` combinator relies on.
    #[tokio::test(start_paused = true)]
    async fn join_of_signal_and_loser_does_not_deadlock_when_loser_holds_the_lock() {
        let lock = std::sync::Arc::new(tokio::sync::Mutex::new(()));
        let release = std::sync::Arc::new(tokio::sync::Notify::new());

        // the loser acquires the lock and then suspends WHILE STILL HOLDING it (mirrors
        // process_control_stream suspended mid-`send_directory_skipped` holding the control send lock).
        let loser = {
            let lock = lock.clone();
            let release = release.clone();
            async move {
                let _guard = lock.lock().await;
                release.notified().await;
            }
        };
        // the signal parks on the same lock (mirrors tracker.close_stream).
        let signal = {
            let lock = lock.clone();
            async move {
                let _g = lock.lock().await;
            }
        };
        // release the loser shortly after both are being polled — reachable ONLY because `join!`
        // polls the loser concurrently with the parked signal.
        let trigger = {
            let release = release.clone();
            async move {
                tokio::task::yield_now().await;
                release.notify_one();
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(signal, loser, trigger);
        })
        .await
        .expect("join! must not deadlock when the loser holds the lock across an await");
    }

    // ── #1: a header-boundary peer-closure is fatal ONLY before completion ──

    /// A reader that immediately fails at the first `poll_read` with a given "peer closed" kind —
    /// reproducing a header-boundary transport drop (a truncated header looks identical to a benign
    /// close). This covers the TRANSPORT-error shape of an end-of-stream; the clean shape is covered
    /// separately with `tokio::io::empty()`, which yields `Ok(0)` on an empty decode buffer and so
    /// arrives as `Ok(None)`. (Only a PARTIAL frame produces `ErrorKind::Other` — "bytes remaining
    /// on stream" — which is the always-fatal decode arm.)
    struct FailingReader(std::io::ErrorKind);
    impl tokio::io::AsyncRead for FailingReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(std::io::Error::new(self.0, "simulated peer closure")))
        }
    }

    fn tracker_over_sink() -> directory_tracker::SharedDirectoryTracker {
        let send = remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink()));
        directory_tracker::SharedDirectoryTracker::new(
            std::sync::Arc::new(tokio::sync::Mutex::new(send)),
            common::preserve::Settings::default(),
            false,
            std::sync::Arc::new(common::error_collector::ErrorCollector::default()),
        )
    }

    /// A data pool sharing the tracker's shutdown transition.
    fn test_pool(
        tracker: &directory_tracker::SharedDirectoryTracker,
    ) -> std::sync::Arc<DataConnectionPool> {
        std::sync::Arc::new(DataConnectionPool::new(
            vec!["127.0.0.1:1".parse().unwrap()],
            1,
            &remote::TcpConfig {
                keepalive_sec: remote::DEFAULT_REMOTE_KEEPALIVE_SEC,
                conn_timeout_sec: 1,
                ..Default::default()
            },
            remote::tls::StreamConnector::Plaintext,
            tracker.shutdown().clone(),
        ))
    }

    #[tokio::test]
    async fn data_pool_applies_buffer_retention_to_connected_receiver() {
        for (chunk, limit, expected) in [
            (None, None, 16 * 1024 * 1024),
            (Some(4096), None, 4096),
            (Some(32 * 1024 * 1024), None, 16 * 1024 * 1024),
            (None, Some(0), 0),
            (None, Some(262_144), 262_144),
            (None, Some(64 * 1024 * 1024), 64 * 1024 * 1024),
        ] {
            let tcp = remote::TcpConfig {
                buffer_size: chunk,
                buffer_retention_limit: limit,
                ..Default::default()
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let tracker = tracker_over_sink();
            let pool = DataConnectionPool::new(
                vec![listener.local_addr().unwrap()],
                1,
                &tcp,
                remote::tls::StreamConnector::Plaintext,
                tracker.shutdown().clone(),
            );
            let (receiver, peer) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(
                    pool.connect_and_handshake(),
                    remote::accept_tcp_data(&listener, tcp.network_profile, tcp.keepalive_sec)
                )
            })
            .await
            .unwrap();
            let _peer = peer.unwrap();
            assert_eq!(receiver.unwrap().copy_buffer_retention_limit(), expected);
        }
    }

    #[tokio::test]
    async fn abandoned_directory_claim_releases_connection_admission_waiters() {
        let tracker = tracker_over_sink();
        let pool = test_pool(&tracker);
        let _held = pool.semaphore.acquire().await.unwrap();
        let admission = tracker
            .with_state(|state| state.admit_directory(std::path::Path::new("/dst"), true))
            .unwrap();
        let mut connecting = Box::pin(pool.connect());
        assert!(connecting.as_mut().now_or_never().is_none());
        drop(admission);
        assert!(matches!(
            connecting.now_or_never(),
            Some(ConnectOutcome::PoolClosed)
        ));
    }

    #[tokio::test]
    async fn abandoned_directory_claim_cancels_an_in_flight_tls_handshake() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let certificate = remote::tls::generate_self_signed_cert().unwrap();
        let config =
            remote::tls::create_client_config_with_cert(&certificate, certificate.fingerprint)
                .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker = tracker_over_sink();
        let pool = DataConnectionPool::new(
            vec![listener.local_addr().unwrap()],
            1,
            &remote::TcpConfig {
                keepalive_sec: 0,
                conn_timeout_sec: 60,
                ..Default::default()
            },
            remote::tls::StreamConnector::Tls(Arc::new(tokio_rustls::TlsConnector::from(config))),
            tracker.shutdown().clone(),
        );
        let admission = tracker
            .with_state(|state| state.admit_directory(std::path::Path::new("/dst"), true))
            .unwrap();
        let mut connecting = Box::pin(pool.connect());
        let (peer, _) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut connecting => panic!("handshake completed before the peer replied"),
                accepted = remote::accept_tcp_data(&listener, pool.network_profile, pool.keepalive_sec) => accepted.unwrap(),
            }
        })
        .await
        .unwrap();
        assert!(connecting.as_mut().now_or_never().is_none());
        drop(admission);
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(5), connecting)
                .await
                .expect("shared shutdown must release a stalled handshake"),
            ConnectOutcome::PoolClosed
        ));
        drop(peer);
    }

    async fn receive_test_root_control(
        tracker: directory_tracker::SharedDirectoryTracker,
        send: remote::streams::BoxedSharedSendStream,
        errors: Arc<common::error_collector::ErrorCollector>,
        messages: Vec<remote::protocol::SourceMessage>,
    ) -> anyhow::Result<()> {
        let (source, destination) = tokio::io::duplex(4096);
        let mut source = remote::streams::SendStream::new(source);
        for message in messages {
            source.send_control_message(&message).await?;
        }
        source.close().await?;
        process_control_stream(
            None,
            &testutils::copy_settings(),
            10,
            std::num::NonZeroUsize::MIN,
            std::num::NonZeroUsize::new(8).unwrap(),
            &common::preserve::preserve_none(),
            remote::streams::BoxedRecvStream::new(Box::new(destination)),
            tracker.clone(),
            send,
            test_pool(&tracker),
            errors,
        )
        .await
    }
    #[tokio::test]
    async fn admitted_directory_root_excludes_file_and_symlink_before_registration() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let file = tmp.path().join("file");
        let link = tmp.path().join("link");
        let metadata = remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap());
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let admission = tracker
            .with_state(|state| state.admit_directory(&root, true))
            .unwrap();
        let (source, destination) = tokio::io::duplex(4096);
        let mut source = remote::streams::SendStream::new(source);
        source
            .send_control_message(&remote::protocol::File {
                src: "/src".into(),
                dst: file.clone(),
                size: 0,
                metadata: metadata.clone(),
                is_root: true,
                payload_mode: remote::protocol::FilePayloadMode::Raw,
            })
            .await
            .unwrap();
        source.close().await.unwrap();
        let file_receive = run_over_reader(tracker.clone(), Box::new(destination));
        let link_receive = receive_test_root_control(
            tracker.clone(),
            send,
            errors,
            vec![remote::protocol::SourceMessage::Symlink {
                src: "/src".into(),
                dst: link.clone(),
                target: "target".into(),
                metadata: metadata.clone(),
                is_root: true,
            }],
        );
        let results: [_; 2] = tokio::join!(file_receive, link_receive).into();
        for result in results {
            assert!(format!("{:#}", result.unwrap_err()).contains("duplicate root item"));
        }
        for path in [&root, &file, &link] {
            assert!(path.symlink_metadata().is_err());
        }
        drop(admission);
        assert!(tracker.with_state(|state| state.is_closing()));
        assert!(tracker.with_state(|state| state.get_dir(&root)).is_none());
    }

    #[tokio::test]
    async fn duplicate_root_symlink_is_rejected_before_creating_another_link() {
        let tmp = tempfile::tempdir().unwrap();
        let first = tmp.path().join("first");
        let second = tmp.path().join("second");
        let metadata = remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap());
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let messages = [&first, &second]
            .into_iter()
            .map(|dst| remote::protocol::SourceMessage::Symlink {
                src: "/src".into(),
                dst: dst.clone(),
                target: "target".into(),
                metadata: metadata.clone(),
                is_root: true,
            })
            .collect();
        let result =
            receive_test_root_control(tracker.clone(), send, errors.clone(), messages).await;
        assert_eq!(
            std::fs::read_link(first).unwrap(),
            std::path::Path::new("target")
        );
        assert!(
            std::fs::symlink_metadata(&second).is_err(),
            "a duplicate root must be rejected before mutation"
        );
        tracker
            .with_state(|state| state.finish_discovery(true))
            .unwrap();
        let error = choose_final_result(
            errors.take_error(),
            Ok(()),
            result,
            tracker.with_state(|state| state.is_done()),
            None,
            summary(),
        )
        .unwrap_err();
        assert!(format!("{error:#}").contains("duplicate root item"));
    }
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end test verifying duplicate root rejection across symlink and file roots"
    )]
    #[tokio::test]
    async fn duplicate_root_file_is_recorded_even_after_root_completion() {
        for first_is_symlink in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let first = tmp.path().join("first");
            let second = tmp.path().join("second");
            let metadata =
                remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap());
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
            ));
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                false,
                errors.clone(),
            );
            if first_is_symlink {
                receive_test_root_control(
                    tracker.clone(),
                    send,
                    errors.clone(),
                    vec![
                        remote::protocol::SourceMessage::Symlink {
                            src: "/src".into(),
                            dst: first.clone(),
                            target: "target".into(),
                            metadata: metadata.clone(),
                            is_root: true,
                        },
                        remote::protocol::SourceMessage::DiscoveryComplete {
                            has_root_item: true,
                        },
                    ],
                )
                .await
                .unwrap();
            } else {
                // model discovery while the root file is still in flight; control EOF would
                // already cancel the shared receiver and prevent opening a new data stream
                tracker
                    .with_state(|state| state.finish_discovery(true))
                    .unwrap();
            }
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let pool = Arc::new(DataConnectionPool::new(
                vec![listener.local_addr().unwrap()],
                1,
                &remote::TcpConfig {
                    keepalive_sec: remote::DEFAULT_REMOTE_KEEPALIVE_SEC,
                    conn_timeout_sec: 1,
                    ..Default::default()
                },
                remote::tls::StreamConnector::Plaintext,
                tracker.shutdown().clone(),
            ));
            let source = async {
                let (stream, _) = remote::accept_tcp_data(
                    &listener,
                    remote::NetworkProfile::default(),
                    remote::DEFAULT_REMOTE_KEEPALIVE_SEC,
                )
                .await
                .unwrap();
                drop(listener);
                let mut source = remote::streams::SendStream::new(stream);
                let paths = if first_is_symlink {
                    vec![&second]
                } else {
                    vec![&first, &second]
                };
                for dst in paths {
                    source
                        .send_control_message(&remote::protocol::File {
                            src: "/src".into(),
                            dst: dst.clone(),
                            size: 0,
                            metadata: metadata.clone(),
                            is_root: true,
                            payload_mode: remote::protocol::FilePayloadMode::Raw,
                        })
                        .await
                        .unwrap();
                }
                source.close().await.unwrap();
            };
            let receiver = process_incoming_file_streams_tcp(
                testutils::copy_settings(),
                common::preserve::preserve_none(),
                pool,
                tracker.clone(),
                errors.clone(),
            );
            let (file_result, ()) =
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::join!(receiver, source)
                })
                .await
                .expect("duplicate root must terminate the data receiver");
            assert!(
                first.symlink_metadata().is_ok(),
                "the first root must be accepted"
            );
            assert!(
                second.symlink_metadata().is_err(),
                "a duplicate root must be rejected before mutation"
            );
            let completed = tracker.with_state(|state| state.is_done());
            assert!(
                completed,
                "verify the error collector defeats completed-result suppression"
            );
            let error = choose_final_result(
                errors.take_error(),
                file_result,
                Ok(()),
                completed,
                None,
                summary(),
            )
            .unwrap_err();
            assert!(format!("{error:#}").contains("duplicate root item"));
        }
    }

    #[tokio::test]
    async fn final_ready_flushes_before_destination_done_exactly_once() {
        let tmp = tempfile::tempdir().unwrap();
        let (writer, reader) = tokio::io::duplex(4096);
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(writer)),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        {
            let dir = Arc::new(
                Dir::open_root_dir(tmp.path(), false, common::Side::Destination)
                    .await
                    .unwrap(),
            );
            let admission = tracker
                .with_state(|state| state.admit_directory(tmp.path(), true))
                .unwrap();
            tracker
                .register_directory(
                    admission,
                    dir,
                    remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap()),
                    false,
                    true,
                    None,
                )
                .unwrap();
            tracker.seal_directory(tmp.path(), 0).await.unwrap();
        }
        let (source, destination) = tokio::io::duplex(4096);
        let mut source = remote::streams::SendStream::new(source);
        source
            .send_control_message(&remote::protocol::SourceMessage::DiscoveryComplete {
                has_root_item: true,
            })
            .await
            .unwrap();
        let pool = test_pool(&tracker);
        let settings = testutils::copy_settings();
        let preserve = common::preserve::preserve_none();
        let control = process_control_stream(
            None,
            &settings,
            0,
            std::num::NonZeroUsize::MIN,
            std::num::NonZeroUsize::new(2).unwrap(),
            &preserve,
            remote::streams::BoxedRecvStream::new(Box::new(destination)),
            tracker.clone(),
            send.clone(),
            pool.clone(),
            errors,
        );
        let announce = announce_directory_ready(
            &tracker,
            &send,
            &pool,
            std::path::Path::new("/src"),
            tmp.path(),
            Vec::new(),
            true,
        );
        let (control, announce) = tokio::join!(control, announce);
        control.unwrap();
        announce.unwrap();
        assert!(!tracker.send_destination_done().await.unwrap());
        let mut reader = remote::streams::RecvStream::new(reader);
        assert!(matches!(
            reader
                .recv_object::<remote::protocol::DestinationMessage>()
                .await
                .unwrap(),
            Some(remote::protocol::DestinationMessage::DirectoryReady { .. })
        ));
        assert!(matches!(
            reader
                .recv_object::<remote::protocol::DestinationMessage>()
                .await
                .unwrap(),
            Some(remote::protocol::DestinationMessage::DestinationDone)
        ));
        assert!(
            reader
                .recv_object::<remote::protocol::DestinationMessage>()
                .await
                .unwrap()
                .is_none()
        );
    }
    #[tokio::test]
    async fn rejected_root_and_submitted_descendant_each_receive_skipped() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("file");
        std::fs::write(&root, "existing").unwrap();
        let child = root.join("child");
        let metadata = remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap());
        let (source, destination) = tokio::io::duplex(4096);
        let mut source = remote::streams::SendStream::new(source);
        for message in [
            remote::protocol::SourceMessage::DirectoryBegin {
                admission: remote::protocol::DirectoryClass::Normal,
                src: "/src".into(),
                dst: root.clone(),
                metadata: metadata.clone(),
                is_root: true,
                keep_if_empty: true,
            },
            remote::protocol::SourceMessage::DirectoryEnd {
                src: "/src".into(),
                dst: root.clone(),
                entry_count: 1,
                delete_authorized: false,
            },
            remote::protocol::SourceMessage::DirectoryBegin {
                admission: remote::protocol::DirectoryClass::Normal,
                src: "/src/child".into(),
                dst: child.clone(),
                metadata,
                is_root: false,
                keep_if_empty: true,
            },
            remote::protocol::SourceMessage::DirectoryEnd {
                src: "/src/child".into(),
                dst: child.clone(),
                entry_count: 0,
                delete_authorized: false,
            },
            remote::protocol::SourceMessage::DiscoveryComplete {
                has_root_item: true,
            },
        ] {
            source.send_control_message(&message).await.unwrap();
        }
        let (writer, reader) = tokio::io::duplex(4096);
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(writer)),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let mut settings = testutils::copy_settings();
        settings.ignore_existing = true;
        process_control_stream(
            None,
            &settings,
            10,
            std::num::NonZeroUsize::MIN,
            std::num::NonZeroUsize::new(8).unwrap(),
            &common::preserve::preserve_none(),
            remote::streams::BoxedRecvStream::new(Box::new(destination)),
            tracker.clone(),
            send,
            test_pool(&tracker),
            errors.clone(),
        )
        .await
        .unwrap();
        let mut reader = remote::streams::RecvStream::new(reader);
        for expected in [root.clone(), child] {
            assert!(
                matches!(reader.recv_object::<remote::protocol::DestinationMessage>().await.unwrap(), Some(remote::protocol::DestinationMessage::DirectorySkipped { dst, .. }) if dst == expected)
            );
        }
        assert!(matches!(
            reader
                .recv_object::<remote::protocol::DestinationMessage>()
                .await
                .unwrap(),
            Some(remote::protocol::DestinationMessage::DestinationDone)
        ));
        assert!(
            reader
                .recv_object::<remote::protocol::DestinationMessage>()
                .await
                .unwrap()
                .is_none()
        );
        assert!(errors.take_error().is_none());
        assert_eq!(std::fs::read_to_string(root).unwrap(), "existing");
    }

    #[tokio::test]
    async fn discovery_marker_rejects_late_structural_messages_before_filesystem_work() {
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().join("late");
        let metadata = remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap());
        let messages = [
            remote::protocol::SourceMessage::DirectoryBegin {
                admission: remote::protocol::DirectoryClass::Normal,
                src: "/src".into(),
                dst: dst.clone(),
                metadata: metadata.clone(),
                is_root: true,
                keep_if_empty: true,
            },
            remote::protocol::SourceMessage::DirectoryEnd {
                src: "/src".into(),
                dst: dst.clone(),
                entry_count: 0,
                delete_authorized: false,
            },
            remote::protocol::SourceMessage::Symlink {
                src: "/src".into(),
                dst: dst.clone(),
                target: "target".into(),
                metadata,
                is_root: true,
            },
        ];
        for message in messages {
            let (source, destination) = tokio::io::duplex(4096);
            let mut source = remote::streams::SendStream::new(source);
            source
                .send_control_message(&remote::protocol::SourceMessage::DiscoveryComplete {
                    has_root_item: true,
                })
                .await
                .unwrap();
            source.send_control_message(&message).await.unwrap();
            source.close().await.unwrap();
            let send = Arc::new(tokio::sync::Mutex::new(
                remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink())),
            ));
            let errors = Arc::new(common::error_collector::ErrorCollector::default());
            let tracker = directory_tracker::SharedDirectoryTracker::new(
                send.clone(),
                common::preserve::preserve_none(),
                false,
                errors.clone(),
            );
            let result = process_control_stream(
                None,
                &testutils::copy_settings(),
                10,
                std::num::NonZeroUsize::MIN,
                std::num::NonZeroUsize::new(8).unwrap(),
                &common::preserve::preserve_none(),
                remote::streams::BoxedRecvStream::new(Box::new(destination)),
                tracker.clone(),
                send,
                test_pool(&tracker),
                errors,
            )
            .await;
            let error = result.expect_err("structural traffic must stop at DiscoveryComplete");
            assert!(format!("{error:#}").contains("structural message after DiscoveryComplete"));
            assert!(std::fs::symlink_metadata(&dst).is_err());
        }
    }

    #[cfg(panic = "unwind")]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end unwind test with custom AsyncWrite fixture"
    )]
    #[tokio::test]
    async fn announcer_panic_cancels_pool_while_source_waits_for_ready() {
        struct PanicOnce {
            panicked: bool,
            stream: tokio::io::DuplexStream,
        }
        impl tokio::io::AsyncWrite for PanicOnce {
            fn poll_write(
                mut self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                bytes: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                if !self.panicked {
                    self.panicked = true;
                    panic!("announcer test panic");
                }
                std::task::Poll::Ready(Ok(bytes.len()))
            }
            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::pin::Pin::new(&mut self.stream).poll_shutdown(cx)
            }
        }
        let tmp = tempfile::tempdir().unwrap();
        let (source_receive, destination_send) = tokio::io::duplex(4096);
        let mut source_receive = remote::streams::RecvStream::new(source_receive);
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(PanicOnce {
                panicked: false,
                stream: destination_send,
            })),
        ));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let pool = test_pool(&tracker);
        let (source, destination) = tokio::io::duplex(4096);
        let mut source = remote::streams::SendStream::new(source);
        source
            .send_control_message(&remote::protocol::SourceMessage::DirectoryBegin {
                admission: remote::protocol::DirectoryClass::Normal,
                src: "/src".into(),
                dst: tmp.path().to_owned(),
                metadata: remote::protocol::Metadata::from(&std::fs::metadata(tmp.path()).unwrap()),
                is_root: true,
                keep_if_empty: true,
            })
            .await
            .unwrap();
        let mut settings = testutils::copy_settings();
        settings.overwrite = true;
        let preserve = common::preserve::preserve_none();
        let receive = process_control_stream(
            None,
            &settings,
            10,
            std::num::NonZeroUsize::MIN,
            std::num::NonZeroUsize::new(8).unwrap(),
            &preserve,
            remote::streams::BoxedRecvStream::new(Box::new(destination)),
            tracker,
            send,
            pool.clone(),
            errors.clone(),
        );
        tokio::pin!(receive);
        let cancelled = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::select! {
                result = &mut receive => {
                    assert!(pool.shutdown.is_cancelled(), "receiver exited before publishing cancellation");
                    Some(result)
                },
                () = pool.shutdown.cancelled() => None,
            }
        }).await;
        assert!(
            cancelled.is_ok(),
            "an announcer panic must publish cancellation without another source message"
        );
        let error = errors
            .take_error()
            .expect("panic must be recorded before cancellation");
        assert!(format!("{error:#}").contains("announcer test panic"));
        let closed = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            source_receive.recv_object::<remote::protocol::DestinationMessage>(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            closed.is_none(),
            "source waiting for Ready must observe destination teardown"
        );
        source.close().await.unwrap();
        if let Some(result) = cancelled.unwrap() {
            result.unwrap();
        } else {
            receive.await.unwrap();
        }
    }

    async fn run_over_reader(
        tracker: directory_tracker::SharedDirectoryTracker,
        reader: remote::streams::BoxedRead,
    ) -> anyhow::Result<()> {
        let recv = remote::streams::RecvStream::new(reader);
        let peer_connected = std::sync::atomic::AtomicBool::new(false);
        handle_file_stream(
            testutils::copy_settings(),
            common::preserve::Settings::default(),
            recv,
            tracker,
            std::sync::Arc::new(common::error_collector::ErrorCollector::default()),
            &peer_connected,
        )
        .await
    }

    async fn run_handle_file_stream(
        tracker: directory_tracker::SharedDirectoryTracker,
        kind: std::io::ErrorKind,
    ) -> anyhow::Result<()> {
        run_over_reader(tracker, Box::new(FailingReader(kind))).await
    }

    #[tokio::test]
    async fn fail_early_rejects_file_without_waiting_for_payload() {
        let temp = tempfile::tempdir().unwrap();
        let existing = temp.path().join("existing");
        std::fs::write(&existing, b"original").unwrap();
        let missing_parent = temp.path().join("missing/child");
        for (destination, expected_error) in [
            (&existing, "already exists"),
            (
                &missing_parent,
                "failed resolving destination parent directory",
            ),
        ] {
            let tracker = tracker_over_sink();
            tracker
                .with_state(|state| state.finish_discovery(true))
                .unwrap();
            let (mut source, destination_stream) = tokio::io::duplex(4096);
            let header = remote::protocol::File {
                src: "/source".into(),
                dst: destination.to_owned(),
                size: 1,
                metadata: remote::protocol::Metadata::from(&std::fs::metadata(&existing).unwrap()),
                is_root: true,
                payload_mode: remote::protocol::FilePayloadMode::Raw,
            };
            remote::streams::SendStream::new(&mut source)
                .send_control_message(&header)
                .await
                .unwrap();
            let mut settings = testutils::copy_settings();
            settings.fail_early = true;
            // keep the source open without a payload: a fatal error must not wait to recover framing
            let peer_connected = std::sync::atomic::AtomicBool::new(false);
            let error = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                handle_file_stream(
                    settings,
                    common::preserve::preserve_none(),
                    remote::streams::BoxedRecvStream::new(Box::new(destination_stream)),
                    tracker.clone(),
                    Arc::new(common::error_collector::ErrorCollector::default()),
                    &peer_connected,
                ),
            )
            .await
            .expect("fail-early waited for the rejected file's payload")
            .unwrap_err();
            assert!(format!("{error:#}").contains(expected_error), "{error:#}");
            assert!(tracker.with_state(|state| state.is_closing()));
            assert!(!tracker.with_state(|state| state.transfer_complete()));
            assert!(!tracker.send_destination_done().await.unwrap());
            assert_eq!(std::fs::read(&existing).unwrap(), b"original");
            assert!(!missing_parent.exists());
        }
    }

    #[tokio::test]
    async fn collected_file_error_drains_payload_before_copying_next_file() {
        let temp = tempfile::tempdir().unwrap();
        let existing = temp.path().join("existing");
        let copied = temp.path().join("copied");
        std::fs::write(&existing, b"original").unwrap();
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let send = remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink()));
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            Arc::new(tokio::sync::Mutex::new(send)),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let admission = tracker
            .with_state(|state| state.admit_directory(temp.path(), true))
            .unwrap();
        let directory = Arc::new(
            Dir::open_root_dir(temp.path(), false, common::Side::Destination)
                .await
                .unwrap(),
        );
        tracker
            .register_directory(
                admission,
                directory,
                remote::protocol::Metadata::from(&std::fs::metadata(temp.path()).unwrap()),
                true, // let exclusive creation discover the occupied first name
                true,
                None,
            )
            .unwrap();
        tracker.mark_announced(temp.path()).await.unwrap();
        tracker.seal_directory(temp.path(), 2).await.unwrap();
        tracker
            .with_state(|state| state.finish_discovery(true))
            .unwrap();
        let (mut source, destination) = tokio::io::duplex(4096);
        for (path, payload) in [
            (&existing, b"discard".as_slice()),
            (&copied, b"copied bytes".as_slice()),
        ] {
            let header = remote::protocol::File {
                src: "/source".into(),
                dst: path.to_owned(),
                size: payload.len() as u64,
                metadata: remote::protocol::Metadata::from(&std::fs::metadata(&existing).unwrap()),
                is_root: false,
                payload_mode: remote::protocol::FilePayloadMode::Raw,
            };
            remote::streams::SendStream::new(&mut source)
                .send_control_message(&header)
                .await
                .unwrap();
            source.write_all(payload).await.unwrap();
        }
        source.shutdown().await.unwrap();
        let peer_connected = std::sync::atomic::AtomicBool::new(false);
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            handle_file_stream(
                testutils::copy_settings(),
                common::preserve::preserve_none(),
                remote::streams::BoxedRecvStream::new(Box::new(destination)),
                tracker.clone(),
                errors.clone(),
                &peer_connected,
            ),
        )
        .await
        .expect("recoverable file error prevented the next file from completing")
        .unwrap();
        let error = errors
            .take_error()
            .expect("destination collision must be reported");
        assert!(format!("{error:#}").contains("already exists"), "{error:#}");
        assert!(tracker.with_state(|state| state.is_done()));
        assert!(!tracker.with_state(|state| state.is_closing()));
        assert_eq!(std::fs::read(existing).unwrap(), b"original");
        assert_eq!(std::fs::read(copied).unwrap(), b"copied bytes");
    }

    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end test verifying sparse payload drain before subsequent file copy"
    )]
    #[tokio::test]
    async fn collected_file_error_drains_sparse_payload_before_copying_next_file() {
        use std::os::unix::fs::MetadataExt as _;
        let temp = tempfile::tempdir().unwrap();
        let existing = temp.path().join("existing_sparse");
        let copied = temp.path().join("copied_sparse");
        std::fs::write(&existing, b"original").unwrap();
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let send = remote::streams::BoxedSendStream::new(Box::new(tokio::io::sink()));
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            Arc::new(tokio::sync::Mutex::new(send)),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let admission = tracker
            .with_state(|state| state.admit_directory(temp.path(), true))
            .unwrap();
        let directory = Arc::new(
            Dir::open_root_dir(temp.path(), false, common::Side::Destination)
                .await
                .unwrap(),
        );
        tracker
            .register_directory(
                admission,
                directory,
                remote::protocol::Metadata::from(&std::fs::metadata(temp.path()).unwrap()),
                true,
                true,
                None,
            )
            .unwrap();
        tracker.mark_announced(temp.path()).await.unwrap();
        tracker.seal_directory(temp.path(), 2).await.unwrap();
        tracker
            .with_state(|state| state.finish_discovery(true))
            .unwrap();
        let logical: u64 = 8 * 1024 * 1024;
        let (mut source, destination) = tokio::io::duplex(64 * 1024);
        let meta = remote::protocol::Metadata::from(&std::fs::metadata(&existing).unwrap());
        for (path, offset, payload) in [
            (&existing, 4096u64, b"discard-sparse".as_slice()),
            (&copied, 4 * 1024 * 1024, b"kept-sparse!".as_slice()),
        ] {
            let header = remote::protocol::File {
                src: "/source".into(),
                dst: path.to_owned(),
                size: logical,
                metadata: meta.clone(),
                is_root: false,
                payload_mode: remote::protocol::FilePayloadMode::SparseExtents,
            };
            remote::streams::SendStream::new(&mut source)
                .send_control_message(&header)
                .await
                .unwrap();
            let mut ext_hdr = [0u8; remote::streams::SPARSE_EXTENT_HEADER_LEN];
            ext_hdr[..8].copy_from_slice(&offset.to_le_bytes());
            ext_hdr[8..].copy_from_slice(&(payload.len() as u64).to_le_bytes());
            source.write_all(&ext_hdr).await.unwrap();
            source.write_all(payload).await.unwrap();
            source
                .write_all(&[0u8; remote::streams::SPARSE_EXTENT_HEADER_LEN])
                .await
                .unwrap();
        }
        source.shutdown().await.unwrap();
        let peer_connected = std::sync::atomic::AtomicBool::new(false);
        common::task_scope::scope_progress(
            std::sync::Arc::new(common::progress::Progress::new()),
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                Box::pin(handle_file_stream(
                    testutils::copy_settings(),
                    common::preserve::preserve_none(),
                    remote::streams::BoxedRecvStream::new(Box::new(destination)),
                    tracker.clone(),
                    errors.clone(),
                    &peer_connected,
                )),
            ),
        )
        .await
        .expect("recoverable sparse file error prevented the next file from completing")
        .unwrap();
        let error = errors
            .take_error()
            .expect("destination collision must be reported");
        assert!(format!("{error:#}").contains("already exists"), "{error:#}");
        assert!(tracker.with_state(|state| state.is_done()));
        assert!(!tracker.with_state(|state| state.is_closing()));
        assert_eq!(std::fs::read(&existing).unwrap(), b"original");
        let copied_meta = std::fs::metadata(&copied).unwrap();
        assert_eq!(copied_meta.len(), logical);
        assert!(
            copied_meta.blocks() * 512 < 6 * 1024 * 1024,
            "second sparse file after drained collision must remain sparse"
        );
        let copied_bytes = std::fs::read(&copied).unwrap();
        assert_eq!(
            &copied_bytes[4 * 1024 * 1024..4 * 1024 * 1024 + b"kept-sparse!".len()],
            b"kept-sparse!"
        );
    }

    /// A CLEAN framed EOF (an empty reader) before completion must be fatal, exactly like a
    /// transport-level peer closure. This is the arm that previously broke out un-gated and left the
    /// worker reconnecting into an idle socket while the source waited for `DestinationDone`.
    #[tokio::test]
    async fn pre_completion_clean_eof_is_fatal() {
        let r = run_over_reader(tracker_over_sink(), Box::new(tokio::io::empty())).await;
        let e = format!(
            "{:#}",
            r.expect_err("a pre-completion clean EOF must be fatal")
        );
        assert!(e.contains("before the transfer completed"), "{e}");
    }

    #[tokio::test]
    async fn clean_eof_during_teardown_is_benign() {
        let tracker = tracker_over_sink();
        tracker.begin_close();
        run_over_reader(tracker, Box::new(tokio::io::empty()))
            .await
            .expect("a clean EOF during teardown is benign");
    }

    #[tokio::test]
    async fn pre_completion_peer_closure_is_fatal() {
        // incomplete tracker (is_done()==false, is_closing()==false) + a whitelisted peer-closure →
        // FATAL. Before the fix this returned Ok (treated as clean EOF) → the hang.
        let r =
            run_handle_file_stream(tracker_over_sink(), std::io::ErrorKind::ConnectionReset).await;
        let e = format!(
            "{:#}",
            r.expect_err("a pre-completion peer closure must be fatal")
        );
        assert!(e.contains("before the transfer completed"), "{e}");
    }

    #[tokio::test]
    async fn cancelled_receiver_drops_data_workers_before_its_scope_returns() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker = tracker_over_sink();
        let pool = Arc::new(DataConnectionPool::new(
            vec![listener.local_addr().unwrap()],
            1,
            &remote::TcpConfig {
                keepalive_sec: 0,
                conn_timeout_sec: 5,
                ..Default::default()
            },
            remote::tls::StreamConnector::Plaintext,
            tracker.shutdown().clone(),
        ));
        let worker_owner = Arc::downgrade(&pool);
        let peer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            common::task_scope::scope_tasks(async move {
                let receiver = process_incoming_file_streams_tcp(
                    testutils::copy_settings(),
                    common::preserve::preserve_none(),
                    pool,
                    tracker,
                    Arc::new(common::error_collector::ErrorCollector::default()),
                );
                tokio::pin!(receiver);
                tokio::select! {
                    result = &mut receiver => panic!("idle receiver ended early: {result:?}"),
                    accepted = remote::accept_tcp_data(&listener, remote::NetworkProfile::default(), 0) => accepted.unwrap().0,
                }
            }),
        )
        .await
        .expect("cancelled worker ownership must drain");
        // keep the peer open: only cancellation, not EOF, can release the worker's captures
        assert!(
            worker_owner.upgrade().is_none(),
            "the receiver scope returned before its data worker released ownership"
        );
        drop(peer);
    }

    #[tokio::test]
    async fn peer_closure_after_completion_is_benign() {
        let t = tracker_over_sink();
        // has_root_item=false sets structure_complete AND root_complete → is_done() == true.
        t.with_state(|state| state.finish_discovery(false)).unwrap();
        assert!(t.with_state(|state| state.is_done()));
        let r = run_handle_file_stream(t, std::io::ErrorKind::UnexpectedEof).await;
        assert!(
            r.is_ok(),
            "a peer closure after completion is a normal end-of-transfer"
        );
    }

    #[tokio::test]
    async fn peer_closure_during_our_teardown_is_benign() {
        let t = tracker_over_sink();
        t.close_stream().await; // sets is_closing()
        assert!(t.with_state(|state| state.is_closing()));
        let r = run_handle_file_stream(t, std::io::ErrorKind::ConnectionReset).await;
        assert!(
            r.is_ok(),
            "a peer closure during an abort we initiated is benign"
        );
    }
}

#[cfg(test)]
mod manifest_tests {
    use super::*;

    async fn open_dir(path: &std::path::Path) -> Arc<Dir> {
        Arc::new(
            common::safedir::Dir::open_root_dir(path, false, common::Side::Destination)
                .await
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn manifest_lists_files_dirs_symlinks() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "hello").unwrap(); // 5 bytes
        std::fs::create_dir(tmp.path().join("sub")).unwrap();
        std::os::unix::fs::symlink("a.txt", tmp.path().join("link")).unwrap();
        let dir = open_dir(tmp.path()).await;

        for width in [1, 2] {
            let (manifest, complete) = build_existing_manifest(
                &dir,
                usize::MAX,
                std::num::NonZeroUsize::new(width).unwrap(),
            )
            .await;
            assert!(complete);
            assert_eq!(manifest.len(), 3);
            let file = manifest
                .iter()
                .find(|e| e.name == std::path::Path::new("a.txt"))
                .unwrap();
            assert!(file.is_file);
            assert_eq!(file.size, 5);
            let sub = manifest
                .iter()
                .find(|e| e.name == std::path::Path::new("sub"))
                .unwrap();
            assert!(!sub.is_file);
            let link = manifest
                .iter()
                .find(|e| e.name == std::path::Path::new("link"))
                .unwrap();
            assert!(!link.is_file);
        }
    }

    #[tokio::test]
    async fn manifest_capped_returns_empty() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "x").unwrap();
        std::fs::write(tmp.path().join("b.txt"), "y").unwrap();
        let dir = open_dir(tmp.path()).await;

        // 2 entries, cap 1 => fall back to empty incomplete manifest (no stats)
        let (manifest, complete) =
            build_existing_manifest(&dir, 1, std::num::NonZeroUsize::MIN).await;
        assert!(manifest.is_empty());
        assert!(!complete);
    }

    #[tokio::test]
    async fn manifest_at_cap_keeps_every_entry() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "x").unwrap();
        std::fs::write(tmp.path().join("b.txt"), "yz").unwrap();
        let dir = open_dir(tmp.path()).await;
        let (manifest, complete) =
            build_existing_manifest(&dir, 2, std::num::NonZeroUsize::new(2).unwrap()).await;
        assert!(complete);
        assert_eq!(manifest.len(), 2);
        let sizes: std::collections::BTreeMap<_, _> = manifest
            .into_iter()
            .map(|entry| (entry.name, entry.size))
            .collect();
        assert_eq!(
            sizes,
            [
                (std::path::PathBuf::from("a.txt"), 1),
                (std::path::PathBuf::from("b.txt"), 2)
            ]
            .into_iter()
            .collect()
        );
    }

    #[tokio::test]
    async fn manifest_lookup_omits_missing_child_and_keeps_existing_sibling() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("present"), "data").unwrap();
        let dir = open_dir(tmp.path()).await;
        let (missing, present) = futures::join!(
            lookup_manifest_entry(&dir, std::ffi::OsString::from("missing")),
            lookup_manifest_entry(&dir, std::ffi::OsString::from("present")),
        );
        assert!(matches!(missing, ManifestLookup::Missing));
        let ManifestLookup::Entry(present) = present else {
            panic!("expected existing child entry");
        };
        assert_eq!(present.name, std::path::Path::new("present"));
        assert!(present.is_file);
        assert_eq!(present.size, 4);
    }

    #[tokio::test]
    async fn manifest_lookup_releases_admission_after_completion_or_cancellation() {
        const TEST_NAME: &str = "destination::manifest_tests::manifest_lookup_releases_admission_after_completion_or_cancellation";
        if crate::test_process::run_in_child(TEST_NAME) {
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("present"), "data").unwrap();
        let dir = open_dir(tmp.path()).await;
        let _reset = testutils::ResetAdmission;
        throttle::set_admission_limits(Some(std::num::NonZeroUsize::MIN));
        let held = throttle::pending_meta_permit().await;
        // an invalid component would finish synchronously inside Dir::child without admission.
        // now_or_never drops the waiting lookup, exercising cancellation before submission.
        assert!(
            lookup_manifest_entry(&dir, std::ffi::OsString::from("invalid/name"))
                .now_or_never()
                .is_none()
        );
        drop(held);
        let ManifestLookup::Entry(entry) =
            lookup_manifest_entry(&dir, std::ffi::OsString::from("present")).await
        else {
            panic!("expected existing entry");
        };
        let next = throttle::pending_meta_permit().now_or_never();
        assert!(
            next.is_some(),
            "owned metadata must not retain fd admission"
        );
        assert_eq!(entry.size, 4);
        crate::test_process::completed(TEST_NAME);
    }

    #[tokio::test]
    async fn manifest_zero_cap_returns_empty() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "x").unwrap();
        let dir = open_dir(tmp.path()).await;

        // cap 0 disables the optimization (short-circuits before the readdir)
        let (manifest, complete) =
            build_existing_manifest(&dir, 0, std::num::NonZeroUsize::MIN).await;
        assert!(manifest.is_empty());
        assert!(!complete);
    }
}

#[cfg(test)]
mod removal_tests {
    use super::*;

    #[tokio::test]
    async fn overwrite_removes_a_replacement_in_the_contained_destination_slot()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let victim_path = tmp.path().join("victim.txt");
        tokio::fs::write(&victim_path, "original").await?;
        let dst_parent =
            Arc::new(Dir::open_root_dir(tmp.path(), false, common::Side::Destination).await?);
        let victim = OsStr::new("victim.txt");
        let planned = dst_parent.child(victim).await?;

        // a competing writer changes the final component after destination classification.
        tokio::fs::remove_file(&victim_path).await?;
        tokio::fs::write(&victim_path, "replacement").await?;

        remove_existing_dst(
            &dst_parent,
            victim,
            &victim_path,
            planned.into_removal_snapshot(),
            &common::copy::Settings {
                overwrite: true,
                ..testutils::copy_settings()
            },
        )
        .await?;

        assert!(
            !victim_path.exists(),
            "overwrite removes the entry currently occupying the contained slot"
        );
        Ok(())
    }
}

#[cfg(test)]
mod ssh_transport_tests {
    use super::*;

    #[tokio::test]
    async fn data_pool_round_robins_across_multiple_tunnel_endpoints() {
        let tcp = remote::TcpConfig {
            keepalive_sec: 0,
            conn_timeout_sec: 5,
            ..Default::default()
        };
        let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let addr_b = listener_b.local_addr().unwrap();
        let pool = DataConnectionPool::new(
            vec![addr_a, addr_b],
            4,
            &tcp,
            remote::tls::StreamConnector::Plaintext,
            ReceiverShutdown::default(),
        );
        for _ in 0..2 {
            let (conn1, peer1) = tokio::join!(
                pool.connect_and_handshake(),
                remote::accept_tcp_data(&listener_a, tcp.network_profile, tcp.keepalive_sec)
            );
            conn1.unwrap();
            peer1.unwrap();
            let (conn2, peer2) = tokio::join!(
                pool.connect_and_handshake(),
                remote::accept_tcp_data(&listener_b, tcp.network_profile, tcp.keepalive_sec)
            );
            conn2.unwrap();
            peer2.unwrap();
        }
    }

    #[tokio::test]
    async fn auto_master_ssh_falls_back_when_direct_probe_fails() {
        // bind and drop a listener to guarantee an unreachable loopback port
        let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let unreachable_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);
        let fallback_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fallback_control_addr = fallback_listener.local_addr().unwrap();
        let fallback_data_addrs = vec![
            "127.0.0.1:41001".parse().unwrap(),
            "127.0.0.1:41002".parse().unwrap(),
        ];
        let (control_tx, control_rx) = remote::stdio::daemon_control_channel();
        let (_tracing_tx, tracing_rx) = tokio::sync::mpsc::unbounded_channel();
        let (daemon_write, master_read) = tokio::io::duplex(4096);
        let writer_shutdown = tokio_util::sync::CancellationToken::new();
        let writer = tokio::spawn(remote::stdio::run_daemon_stdout_writer(
            control_rx,
            tracing_rx,
            remote::streams::SendStream::new(daemon_write),
            writer_shutdown.clone(),
        ));
        let (mut master_rx, demux) = remote::stdio::spawn_master_stdout_demux(
            remote::streams::RecvStream::new(master_read),
            remote::tracelog::RcpdType::Destination,
        );
        let (fallback_tx, fallback_rx) = tokio::sync::oneshot::channel();
        let cleanup = remote::RemoteCleanup::new().unwrap();
        let tcp = remote::TcpConfig {
            keepalive_sec: 0,
            conn_timeout_sec: 5,
            ..Default::default()
        };
        let fallback_data_expected = fallback_data_addrs.clone();
        let master_task = tokio::spawn(async move {
            match master_rx.recv_destination_event().await.unwrap() {
                Some(remote::stdio::DestinationControlEvent::DirectConnectFailed { reason }) => {
                    assert!(!reason.is_empty());
                }
                other => panic!("expected DirectConnectFailed, got {other:?}"),
            }
            fallback_tx
                .send(SshFallbackEndpoints {
                    control_addr: fallback_control_addr,
                    data_addrs: fallback_data_addrs,
                })
                .unwrap();
            let (_peer, _) = remote::accept_tcp_control(&fallback_listener, &tcp)
                .await
                .unwrap();
        });
        let connected = connect_destination_transport(
            &unreachable_addr,
            &[unreachable_addr],
            false,
            None,
            &remote::protocol::DestinationTransport::AutoMasterSsh {
                probe_timeout_sec: 2,
            },
            &remote::TcpConfig {
                keepalive_sec: 0,
                conn_timeout_sec: 5,
                ..Default::default()
            },
            &control_tx,
            Some(fallback_rx),
            &cleanup,
            remote::transport::tcp().as_ref(),
        )
        .await
        .unwrap();
        assert!(connected.via_ssh_tunnel);
        assert!(connected.ssh_tunnels.is_none());
        assert_eq!(connected.data_addrs, fallback_data_expected);
        master_task.await.unwrap();
        drop(control_tx);
        writer_shutdown.cancel();
        writer.await.unwrap().unwrap();
        demux.join().await.unwrap();
        cleanup.finish();
    }

    fn spawn_dummy_master_stdout() -> (
        remote::stdio::DaemonControlSender,
        tokio_util::sync::CancellationToken,
        tokio::task::JoinHandle<anyhow::Result<()>>,
    ) {
        let (control_tx, control_rx) = remote::stdio::daemon_control_channel();
        let (_tracing_tx, tracing_rx) = tokio::sync::mpsc::unbounded_channel();
        let (daemon_write, _master_read) = tokio::io::duplex(4096);
        let writer_shutdown = tokio_util::sync::CancellationToken::new();
        let writer = tokio::spawn(remote::stdio::run_daemon_stdout_writer(
            control_rx,
            tracing_rx,
            remote::streams::SendStream::new(daemon_write),
            writer_shutdown.clone(),
        ));
        (control_tx, writer_shutdown, writer)
    }

    async fn run_plaintext_tunnel_destination(
        control_addr: &std::net::SocketAddr,
        data_addrs: &[std::net::SocketAddr],
        settings: &common::copy::Settings,
        tcp: &remote::TcpConfig,
        concurrency: remote::ResolvedRemoteConcurrency,
        cleanup: &remote::RemoteCleanup,
    ) -> (anyhow::Result<(String, common::copy::Summary)>, bool) {
        let (control_tx, writer_shutdown, writer) = spawn_dummy_master_stdout();
        let peer_connected = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run_destination(
                control_addr,
                data_addrs,
                "test-source",
                settings,
                0,
                &common::preserve::preserve_none(),
                tcp,
                concurrency,
                common::EndpointAdmission::Disabled,
                None,
                &remote::protocol::PeerAuth::None,
                &remote::protocol::DestinationTransport::MasterSshTunnel,
                &control_tx,
                None,
                cleanup,
                &peer_connected,
            ),
        )
        .await
        .expect("plaintext destination test timed out");
        drop(control_tx);
        writer_shutdown.cancel();
        let _ = writer.await;
        (
            result,
            peer_connected.load(std::sync::atomic::Ordering::Acquire),
        )
    }

    async fn verify_plaintext_denied_forward_leaves_peer_disconnected(
        tcp: &remote::TcpConfig,
        concurrency: remote::ResolvedRemoteConcurrency,
        cleanup: &remote::RemoteCleanup,
    ) {
        let control_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let data_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control_addr = control_listener.local_addr().unwrap();
        let data_addr = data_listener.local_addr().unwrap();
        let tcp_for_source = tcp.clone();
        let fake_denied_forward = tokio::spawn(async move {
            let accept_ctrl = async {
                if let Ok((stream, _)) =
                    remote::accept_tcp_control(&control_listener, &tcp_for_source).await
                {
                    drop(stream);
                }
            };
            let accept_data = async {
                if let Ok((stream, _)) = remote::accept_tcp_data(
                    &data_listener,
                    tcp_for_source.network_profile,
                    tcp_for_source.keepalive_sec,
                )
                .await
                {
                    drop(stream);
                }
            };
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                tokio::join!(accept_ctrl, accept_data)
            })
            .await;
        });
        let (result, connected) = run_plaintext_tunnel_destination(
            &control_addr,
            &[data_addr],
            &testutils::copy_settings(),
            tcp,
            concurrency,
            cleanup,
        )
        .await;
        assert!(result.is_err(), "denied forward must fail run_destination");
        assert!(
            !connected,
            "plaintext TCP accept + immediate EOF without protocol frame must leave peer_connected=false"
        );
        let _ = fake_denied_forward.await;
    }

    async fn verify_plaintext_control_frame_marks_peer_connected(
        tcp: &remote::TcpConfig,
        concurrency: remote::ResolvedRemoteConcurrency,
        cleanup: &remote::RemoteCleanup,
    ) {
        let control_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let data_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control_addr = control_listener.local_addr().unwrap();
        let data_addr = data_listener.local_addr().unwrap();
        let tcp_for_source = tcp.clone();
        let fake_source = tokio::spawn(async move {
            let (stream, _) = remote::accept_tcp_control(&control_listener, &tcp_for_source)
                .await
                .unwrap();
            let (read, write) = stream.into_split();
            let mut recv = remote::streams::RecvStream::new(read);
            let mut send = remote::streams::SendStream::new(write);
            let _limits = recv
                .recv_object::<remote::protocol::DirectoryLimits>()
                .await
                .unwrap();
            send.send_control_message(&remote::protocol::SourceMessage::DiscoveryComplete {
                has_root_item: false,
            })
            .await
            .unwrap();
            let _done = recv
                .recv_object::<remote::protocol::DestinationMessage>()
                .await;
            // close any accepted/queued data connections just like real source teardown
            drop(data_listener);
            let _ = send.close().await;
        });
        let (result, connected) = run_plaintext_tunnel_destination(
            &control_addr,
            &[data_addr],
            &testutils::copy_settings(),
            tcp,
            concurrency,
            cleanup,
        )
        .await;
        assert!(
            result.is_ok(),
            "empty discovery exchange must succeed: {result:?}"
        );
        assert!(
            connected,
            "receiving a framed SourceMessage must mark peer_connected=true"
        );
        fake_source.await.unwrap();
    }

    async fn verify_plaintext_data_header_marks_peer_connected(
        tcp: &remote::TcpConfig,
        concurrency: remote::ResolvedRemoteConcurrency,
        cleanup: &remote::RemoteCleanup,
    ) {
        let temp = tempfile::tempdir().unwrap();
        let existing = temp.path().join("existing");
        std::fs::write(&existing, b"original").unwrap();
        let control_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let data_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control_addr = control_listener.local_addr().unwrap();
        let data_addr = data_listener.local_addr().unwrap();
        let existing_for_source = existing.clone();
        let tcp_for_source = tcp.clone();
        let fake_source = tokio::spawn(async move {
            let (ctrl_stream, _) = remote::accept_tcp_control(&control_listener, &tcp_for_source)
                .await
                .unwrap();
            let (data_stream, _) = remote::accept_tcp_data(
                &data_listener,
                tcp_for_source.network_profile,
                tcp_for_source.keepalive_sec,
            )
            .await
            .unwrap();
            let (ctrl_read, _ctrl_write) = ctrl_stream.into_split();
            let mut ctrl_recv = remote::streams::RecvStream::new(ctrl_read);
            let _limits = ctrl_recv
                .recv_object::<remote::protocol::DirectoryLimits>()
                .await
                .unwrap();
            let mut data_send = remote::streams::SendStream::new(data_stream);
            let header = remote::protocol::File {
                src: "/source".into(),
                dst: existing_for_source.clone(),
                size: 4,
                metadata: remote::protocol::Metadata::from(
                    &std::fs::metadata(&existing_for_source).unwrap(),
                ),
                is_root: true,
                payload_mode: remote::protocol::FilePayloadMode::Raw,
            };
            data_send.send_control_message(&header).await.unwrap();
            // hold control open until destination aborts on fail_early collision
            let _ = ctrl_recv
                .recv_object::<remote::protocol::DestinationMessage>()
                .await;
        });
        let mut settings = testutils::copy_settings();
        settings.fail_early = true;
        let (result, connected) = run_plaintext_tunnel_destination(
            &control_addr,
            &[data_addr],
            &settings,
            tcp,
            concurrency,
            cleanup,
        )
        .await;
        assert!(
            result.is_err(),
            "fail_early file collision must fail run_destination"
        );
        assert!(
            connected,
            "receiving a framed File header on data must mark peer_connected=true"
        );
        fake_source.await.unwrap();
    }

    async fn verify_plaintext_dry_run_ready_marks_peer_connected(
        tcp: &remote::TcpConfig,
        concurrency: remote::ResolvedRemoteConcurrency,
        cleanup: &remote::RemoteCleanup,
    ) {
        for send_dry_run_ready in [false, true] {
            let control_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let control_addr = control_listener.local_addr().unwrap();
            let tcp_for_source = tcp.clone();
            let fake_source = tokio::spawn(async move {
                let (ctrl_stream, _) =
                    remote::accept_tcp_control(&control_listener, &tcp_for_source)
                        .await
                        .unwrap();
                if send_dry_run_ready {
                    let mut send = remote::streams::SendStream::new(ctrl_stream);
                    send.send_control_message(&remote::protocol::SourceMessage::DryRunReady)
                        .await
                        .unwrap();
                    let _ = send.close().await;
                } else {
                    drop(ctrl_stream);
                }
            });
            let mut dry_settings = testutils::copy_settings();
            dry_settings.dry_run = Some(common::config::DryRunMode::Brief);
            let (result, connected) = run_plaintext_tunnel_destination(
                &control_addr,
                &[],
                &dry_settings,
                tcp,
                concurrency,
                cleanup,
            )
            .await;
            assert!(
                result.is_err(),
                "incomplete dry-run control drop must fail run_destination"
            );
            assert_eq!(
                connected, send_dry_run_ready,
                "plaintext dry-run peer_connected must match whether DryRunReady arrived"
            );
            fake_source.await.unwrap();
        }
    }

    #[tokio::test]
    async fn plaintext_peer_connected_requires_end_to_end_protocol_frame() {
        let concurrency = remote::resolve_remote_concurrency(
            common::ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(1).unwrap()),
            std::num::NonZeroUsize::new(1).unwrap(),
            std::num::NonZeroUsize::new(1).unwrap(),
        )
        .unwrap();
        let tcp = remote::TcpConfig {
            keepalive_sec: 0,
            conn_timeout_sec: 5,
            ..Default::default()
        };
        let cleanup = remote::RemoteCleanup::new().unwrap();
        // 1) immediate EOF on control + data after local TCP accept (simulating a local `-L`
        //    listener whose remote `sshd` denied port forwarding) must keep peer_connected=false.
        verify_plaintext_denied_forward_leaves_peer_disconnected(&tcp, concurrency, &cleanup).await;
        // 2) receiving a framed SourceMessage on control marks peer_connected=true.
        verify_plaintext_control_frame_marks_peer_connected(&tcp, concurrency, &cleanup).await;
        // 3) receiving a framed File header on a plaintext data stream before any control message
        //    marks peer_connected=true (covers single-file copies failing before DiscoveryComplete).
        verify_plaintext_data_header_marks_peer_connected(&tcp, concurrency, &cleanup).await;
        // 4) plaintext dry-run: receiving DryRunReady before a mid-preview tunnel drop marks
        //    peer_connected=true, whereas an immediate EOF before DryRunReady leaves it false.
        verify_plaintext_dry_run_ready_marks_peer_connected(&tcp, concurrency, &cleanup).await;
        cleanup.finish();
    }

    /// How a tunnel whose far end is not the source looks from the destination.
    #[derive(Clone, Copy, Debug)]
    enum DeadTunnel {
        /// Both connections close without a byte, the control connection first.
        ClosesControlFirst,
        /// Both connections close without a byte, the data connection first.
        ClosesDataFirst,
        /// The data connection carries bytes that are no frame of this protocol.
        AnswersWithNoise,
    }

    /// Run a plaintext destination against a listener pair that accepts its connections and then
    /// does what `tunnel` says, which is all a destination sees of a local `-L` listener whose far
    /// end is not the source. Returns the destination's result and whether it took the peer for
    /// connected.
    async fn run_destination_against_dead_tunnel(
        tunnel: DeadTunnel,
    ) -> (anyhow::Result<(String, common::copy::Summary)>, bool) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let concurrency = remote::resolve_remote_concurrency(
            common::ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(1).unwrap()),
            std::num::NonZeroUsize::new(1).unwrap(),
            std::num::NonZeroUsize::new(1).unwrap(),
        )
        .unwrap();
        let tcp = remote::TcpConfig {
            keepalive_sec: 0,
            conn_timeout_sec: 5,
            ..Default::default()
        };
        let cleanup = remote::RemoteCleanup::new().unwrap();
        let control_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let data_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control_addr = control_listener.local_addr().unwrap();
        let data_addr = data_listener.local_addr().unwrap();
        let tcp_for_tunnel = tcp.clone();
        let fake_tunnel = tokio::spawn(async move {
            let (control, _) = remote::accept_tcp_control(&control_listener, &tcp_for_tunnel)
                .await
                .unwrap();
            let (mut data, _) = remote::accept_tcp_data(
                &data_listener,
                tcp_for_tunnel.network_profile,
                tcp_for_tunnel.keepalive_sec,
            )
            .await
            .unwrap();
            let (mut control_read, mut control_write) = control.into_split();
            // the destination closes its control send side only as it tears down, so the end of
            // that stream is how this side knows that the first closure has been acted on
            let mut sent_by_destination = Vec::new();
            match tunnel {
                DeadTunnel::ClosesControlFirst => {
                    control_write.shutdown().await.unwrap();
                    let _ = control_read.read_to_end(&mut sent_by_destination).await;
                    drop(data);
                }
                DeadTunnel::ClosesDataFirst => {
                    drop(data);
                    let _ = control_read.read_to_end(&mut sent_by_destination).await;
                }
                DeadTunnel::AnswersWithNoise => {
                    // a length prefix that no frame may have
                    data.write_all(&[0xff; 4]).await.unwrap();
                    let _ = control_read.read_to_end(&mut sent_by_destination).await;
                }
            }
        });
        let (control_tx, control_rx) = remote::stdio::daemon_control_channel();
        let (_tracing_tx, tracing_rx) = tokio::sync::mpsc::unbounded_channel();
        let (daemon_write, _master_read) = tokio::io::duplex(4096);
        let writer_shutdown = tokio_util::sync::CancellationToken::new();
        let writer = tokio::spawn(remote::stdio::run_daemon_stdout_writer(
            control_rx,
            tracing_rx,
            remote::streams::SendStream::new(daemon_write),
            writer_shutdown.clone(),
        ));
        let peer_connected = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let result = common::task_scope::scope_progress(
            std::sync::Arc::new(common::progress::Progress::new()),
            tokio::time::timeout(
                std::time::Duration::from_secs(20),
                run_destination(
                    &control_addr,
                    &[data_addr],
                    "test-source",
                    &testutils::copy_settings(),
                    0,
                    &common::preserve::preserve_none(),
                    &tcp,
                    concurrency,
                    common::EndpointAdmission::Disabled,
                    None,
                    &remote::protocol::PeerAuth::None,
                    &remote::protocol::DestinationTransport::MasterSshTunnel,
                    &control_tx,
                    None,
                    &cleanup,
                    &peer_connected,
                ),
            ),
        )
        .await
        .expect("the destination must end once the tunnel has closed");
        tokio::time::timeout(std::time::Duration::from_secs(20), fake_tunnel)
            .await
            .expect("the tunnel must see the destination close its control stream")
            .unwrap();
        drop(control_tx);
        writer_shutdown.cancel();
        let _ = writer.await;
        cleanup.finish();
        (
            result,
            peer_connected.load(std::sync::atomic::Ordering::Acquire),
        )
    }

    #[tokio::test]
    async fn dead_plaintext_tunnel_gets_the_forwarding_hint_whichever_stream_closes_first() {
        for tunnel in [DeadTunnel::ClosesControlFirst, DeadTunnel::ClosesDataFirst] {
            let (result, peer_connected) = run_destination_against_dead_tunnel(tunnel).await;
            let error = result.expect_err("a tunnel that carried nothing fails the copy");
            assert!(
                !peer_connected,
                "{tunnel:?}: no frame arrived from the source"
            );
            assert!(
                format!("{error:#}").contains("verify `AllowTcpForwarding` in sshd_config"),
                "{tunnel:?}: {error:#}"
            );
        }
    }

    #[tokio::test]
    async fn noise_on_a_plaintext_tunnel_is_not_blamed_on_forwarding() {
        let (result, peer_connected) =
            run_destination_against_dead_tunnel(DeadTunnel::AnswersWithNoise).await;
        let error = result.expect_err("a stream that is not the source's fails the copy");
        assert!(!peer_connected, "no frame arrived from the source");
        let report = format!("{error:#}");
        assert!(
            report.contains("transport or decode fault reading file header"),
            "{report}"
        );
        assert!(!report.contains("AllowTcpForwarding"), "{report}");
    }

    #[expect(
        clippy::too_many_lines,
        reason = "table-style protocol state machine rejection test for dry-run delete frames"
    )]
    #[tokio::test]
    async fn dry_run_delete_state_rejects_malformed_stack_names_and_duplicates() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("dst");
        std::fs::create_dir_all(root.join("sub")).unwrap();
        let errors = common::error_collector::ErrorCollector::default();
        let mut state = DryRunDeleteState::default();
        // non-root Begin, KeepNames, and End without active frame must fail
        assert!(
            state
                .begin_dir(&root.join("sub"), false, false, &errors)
                .await
                .is_err()
        );
        assert!(
            state
                .record_keep_names(&root, &[std::path::PathBuf::from("a")])
                .is_err()
        );
        let (send, _recv) = tokio::io::duplex(256);
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(send)),
        ));
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send,
            common::preserve::preserve_none(),
            false,
            Arc::new(common::error_collector::ErrorCollector::default()),
        );
        let del = common::copy::DeleteSettings {
            delete_excluded: false,
        };
        let mut settings = testutils::copy_settings();
        settings.dry_run = Some(common::config::DryRunMode::Brief);
        settings.delete = Some(del);
        assert!(
            state
                .end_dir(
                    &root,
                    true,
                    del,
                    common::config::DryRunMode::Brief,
                    &settings,
                    &tracker,
                    &errors,
                )
                .await
                .is_err()
        );
        // open root
        state.begin_dir(&root, true, false, &errors).await.unwrap();
        // duplicate root Begin and unclosed DiscoveryComplete must fail
        assert!(state.begin_dir(&root, true, false, &errors).await.is_err());
        assert!(state.finish_discovery().is_err());
        // mismatched parent Begin and mismatched KeepNames/End must fail
        assert!(
            state
                .begin_dir(&tmp.path().join("other/sub"), false, false, &errors)
                .await
                .is_err()
        );
        assert!(
            state
                .record_keep_names(&root.join("wrong"), &[std::path::PathBuf::from("a")])
                .is_err()
        );
        assert!(
            state
                .end_dir(
                    &root.join("wrong"),
                    true,
                    del,
                    common::config::DryRunMode::Brief,
                    &settings,
                    &tracker,
                    &errors,
                )
                .await
                .is_err()
        );
        // invalid keep names (including trailing slash / dot segments) must fail
        for invalid in ["..", ".", "a/b", "/abs", "", "foo/", "foo/."] {
            assert!(
                state
                    .record_keep_names(&root, &[std::path::PathBuf::from(invalid)])
                    .is_err(),
                "invalid keep name {invalid:?} must be rejected"
            );
        }
        // valid child Begin/End then duplicate child Begin in the same parent must fail
        state
            .begin_dir(&root.join("sub"), false, false, &errors)
            .await
            .unwrap();
        state
            .end_dir(
                &root.join("sub"),
                true,
                del,
                common::config::DryRunMode::Brief,
                &settings,
                &tracker,
                &errors,
            )
            .await
            .unwrap();
        assert!(
            state
                .begin_dir(&root.join("sub"), false, false, &errors)
                .await
                .is_err(),
            "duplicate child DryRunDeleteDirBegin must be rejected"
        );
        // close root -> finish_discovery succeeds, second root still rejected
        state
            .end_dir(
                &root,
                true,
                del,
                common::config::DryRunMode::Brief,
                &settings,
                &tracker,
                &errors,
            )
            .await
            .unwrap();
        state.finish_discovery().unwrap();
        assert!(
            state.begin_dir(&root, true, false, &errors).await.is_err(),
            "second root DryRunDeleteDirBegin after root closed must be rejected"
        );
    }

    async fn feed_control_messages(
        settings: &common::copy::Settings,
        directory_limits: Option<remote::protocol::DirectoryLimits>,
        messages: Vec<remote::protocol::SourceMessage>,
    ) -> anyhow::Result<()> {
        let (mut src_write, dst_read) = tokio::io::duplex(4096);
        let (dst_write, _src_read) = tokio::io::duplex(4096);
        let send = Arc::new(tokio::sync::Mutex::new(
            remote::streams::BoxedSendStream::new(Box::new(dst_write)),
        ));
        let recv = remote::streams::BoxedRecvStream::new(Box::new(dst_read));
        let errors = Arc::new(common::error_collector::ErrorCollector::default());
        let tracker = directory_tracker::SharedDirectoryTracker::new(
            send.clone(),
            common::preserve::preserve_none(),
            false,
            errors.clone(),
        );
        let pool = Arc::new(DataConnectionPool::new(
            vec![],
            1,
            &remote::TcpConfig::default(),
            remote::tls::StreamConnector::Plaintext,
            tracker.shutdown().clone(),
        ));
        let writer = tokio::spawn(async move {
            let mut s = remote::streams::SendStream::new(&mut src_write);
            for msg in messages {
                let _ = s.send_control_message(&msg).await;
            }
            let _ = s.close().await;
        });
        let res = common::task_scope::scope_progress(
            Arc::new(common::progress::Progress::new()),
            process_control_stream(
                directory_limits,
                settings,
                0,
                std::num::NonZeroUsize::new(1).unwrap(),
                std::num::NonZeroUsize::new(1).unwrap(),
                &common::preserve::preserve_none(),
                recv,
                tracker,
                send,
                pool,
                errors,
            ),
        )
        .await;
        let _ = writer.await;
        res
    }

    #[expect(
        clippy::too_many_lines,
        reason = "exhaustive rejection matrix for dry-run and content-hash control frames"
    )]
    #[tokio::test]
    async fn control_stream_rejects_dry_run_delete_outside_mode_and_mutations_during_dry_run() {
        use remote::protocol::{DirectoryClass, Metadata, SourceMessage, WireAcls};
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().join("dst");
        let dummy_meta = Metadata {
            mode: 0o755,
            uid: 0,
            gid: 0,
            atime: 0,
            mtime: 0,
            atime_nsec: 0,
            mtime_nsec: 0,
            acls: WireAcls::Unknown,
        };

        let limits = Some(remote::protocol::DirectoryLimits {
            normal: std::num::NonZeroUsize::new(2).unwrap(),
            reserve: std::num::NonZeroUsize::new(2).unwrap(),
        });
        // 1. DryRunDelete* frames rejected in normal copy and plain --dry-run (without --delete)
        let normal_settings = testutils::copy_settings();
        let mut plain_dry_run = testutils::copy_settings();
        plain_dry_run.dry_run = Some(common::config::DryRunMode::Brief);
        for (settings, dir_limits, label) in [
            (&normal_settings, limits, "normal mode"),
            (&plain_dry_run, None, "plain --dry-run"),
        ] {
            for msg in [
                SourceMessage::DryRunDeleteDirBegin {
                    dst: dst.clone(),
                    is_root: true,
                },
                SourceMessage::DryRunDeleteKeepNames {
                    dst: dst.clone(),
                    names: vec![std::path::PathBuf::from("a")],
                },
                SourceMessage::DryRunDeleteDirEnd {
                    dst: dst.clone(),
                    delete_authorized: true,
                },
            ] {
                let desc = format!("{msg:?}");
                assert!(
                    feed_control_messages(settings, dir_limits, vec![msg])
                        .await
                        .is_err(),
                    "{label} must reject {desc}"
                );
            }
        }
        // 2. DryRunDelete* frames rejected after DiscoveryComplete
        let mut dry_delete = testutils::copy_settings();
        dry_delete.dry_run = Some(common::config::DryRunMode::Brief);
        dry_delete.delete = Some(common::copy::DeleteSettings {
            delete_excluded: false,
        });
        assert!(
            feed_control_messages(
                &dry_delete,
                None,
                vec![
                    // has_root_item = true keeps the tracker open past DiscoveryComplete so the
                    // control loop reads and rejects the illegal post-discovery frame
                    SourceMessage::DiscoveryComplete {
                        has_root_item: true,
                    },
                    SourceMessage::DryRunDeleteDirBegin {
                        dst: dst.clone(),
                        is_root: true,
                    },
                ],
            )
            .await
            .is_err(),
            "DryRunDeleteDirBegin after DiscoveryComplete must be rejected"
        );
        // 3. Real-mode structural/mutating frames rejected during --dry-run
        for msg in [
            SourceMessage::DirectoryBegin {
                admission: DirectoryClass::Normal,
                src: dst.clone(),
                dst: dst.clone(),
                metadata: dummy_meta.clone(),
                is_root: true,
                keep_if_empty: true,
            },
            SourceMessage::DirectoryEnd {
                src: dst.clone(),
                dst: dst.clone(),
                entry_count: 0,
                delete_authorized: true,
            },
            SourceMessage::DirectoryExtraKeepNames {
                dst: dst.clone(),
                names: vec![std::path::PathBuf::from("a")],
            },
            SourceMessage::Symlink {
                src: dst.clone(),
                dst: dst.clone(),
                target: std::path::PathBuf::from("target"),
                metadata: dummy_meta.clone(),
                is_root: true,
            },
            SourceMessage::FileSkipped {
                src: dst.join("a"),
                dst: dst.join("a"),
            },
            SourceMessage::FileUnchanged {
                src: dst.join("a"),
                dst: dst.join("a"),
                is_root: false,
            },
            SourceMessage::ContentHashRequest {
                id: 1,
                dst: dst.join("a"),
                size: 4,
                metadata: dummy_meta.clone(),
                is_root: false,
            },
        ] {
            let desc = format!("{msg:?}");
            assert!(
                feed_control_messages(&dry_delete, None, vec![msg])
                    .await
                    .is_err(),
                "--dry-run must reject real-mode message {desc}"
            );
        }
        // 4. ContentHashRequest rejected when overwrite/content disabled, under --ignore-existing,
        //    or for an unknown parent directory
        let make_hash_req = || SourceMessage::ContentHashRequest {
            id: 1,
            dst: dst.join("a"),
            size: 4,
            metadata: dummy_meta.clone(),
            is_root: false,
        };
        let mut overwrite_no_content = testutils::copy_settings();
        overwrite_no_content.overwrite = true;
        assert!(
            feed_control_messages(&overwrite_no_content, limits, vec![make_hash_req()])
                .await
                .is_err(),
            "ContentHashRequest must be rejected when overwrite_compare.content is false"
        );
        let mut content_no_overwrite = testutils::copy_settings();
        content_no_overwrite.overwrite_compare.content = true;
        assert!(
            feed_control_messages(&content_no_overwrite, limits, vec![make_hash_req()])
                .await
                .is_err(),
            "ContentHashRequest must be rejected when overwrite is false"
        );
        let mut content_with_ignore_existing = testutils::copy_settings();
        content_with_ignore_existing.overwrite = true;
        content_with_ignore_existing.ignore_existing = true;
        content_with_ignore_existing.overwrite_compare.content = true;
        assert!(
            feed_control_messages(&content_with_ignore_existing, limits, vec![make_hash_req()])
                .await
                .is_err(),
            "ContentHashRequest must be rejected when ignore_existing is true"
        );
        let mut content_enabled = testutils::copy_settings();
        content_enabled.overwrite = true;
        content_enabled.overwrite_compare.content = true;
        assert!(
            feed_control_messages(&content_enabled, limits, vec![make_hash_req()])
                .await
                .is_err(),
            "ContentHashRequest must be rejected for an unknown parent directory"
        );
    }
}
