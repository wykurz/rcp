mod discovery;
#[cfg(test)]
mod tests;
use anyhow::Context;
use async_recursion::async_recursion;
use futures::{StreamExt as _, TryFutureExt as _};
// trait-only import: brings FileMeta::size()/uid()/... into scope without shadowing std::fs::Metadata
use common::preserve::Metadata as _;
use common::safedir::Dir;
use remote::protocol::ExtendedMetadataCapture;
use std::os::fd::AsFd as _;
use std::sync::Arc;
use tracing::{Instrument, instrument};

fn progress() -> common::ProgressRef {
    common::current_progress()
}

/// Open the trusted parent prefix of a root operand and return it as a hardened `Dir` plus the
/// operand's final component, so the root file/symlink can be read fd-relative (`O_NOFOLLOW`) — the
/// same trusted-parent + hardened-final-component model the local copy uses. `open_parent_dir`
/// follows symlinks in the prefix (the caller's trust responsibility, per docs/tocttou.md), then
/// the final component is opened/classified `O_NOFOLLOW` below it, so a swap of the root entry in a
/// writable parent is caught at open. This hardens the remote source root the same way nested
/// entries are already hardened by held parent descriptors.
async fn open_root_parent(src: &std::path::Path) -> anyhow::Result<(Arc<Dir>, std::ffi::OsString)> {
    let operand = common::walk::split_root_operand(src).await?;
    let parent = Dir::open_parent_dir(&operand.parent, common::Side::Source)
        .await
        .with_context(|| format!("cannot open parent directory of root operand {src:?}"))?
        .into_tree();
    Ok((Arc::new(parent), operand.name))
}

/// Selects the held parent or explicit dereferencing adapter for a file data open.
enum FileRead {
    /// Open fd-relative from the directory's held fd via `open_file_read_and_then(name, ...)`
    /// (TOCTOU-safe: `O_NOFOLLOW` + `S_ISREG`, no path re-resolution).
    Hardened(Arc<Dir>, std::ffi::OsString),
    /// Path-based `File::open(src)`: the `-L`/`--dereference` walk (follows symlinks by design).
    Path,
}

enum SourcePayloadPlan {
    Raw,
    Sparse {
        plan: remote::streams::SparseReadPlan,
        zero_scan: remote::streams::SparseZeroScan,
    },
}

/// Probe initial sparse extents from an already-open source fd on the same blocking thread that
/// opened it, before any `File` wire header is emitted.
///
/// Under `Auto`, files smaller than `min_size` or with `st_blocks * 512 >= size` return `Raw`
/// with zero extra syscalls; candidates on compressed filesystems that turn out dense rewind
/// their cursor to 0 and fall back to `Raw`. Under `Always`, `SEEK_DATA`/`SEEK_HOLE` skips any
/// existing holes while zero-block scanning runs across data chunks.
fn probe_source_payload_plan(
    file: &std::fs::File,
    size: u64,
    blocks: u64,
    sparse: common::copy_data::SparsePolicy,
) -> std::io::Result<SourcePayloadPlan> {
    if size == 0 {
        return Ok(SourcePayloadPlan::Raw);
    }
    match sparse {
        common::copy_data::SparsePolicy::Never => Ok(SourcePayloadPlan::Raw),
        common::copy_data::SparsePolicy::Auto(min_size) => {
            if !common::copy_data::is_likely_sparse(size, blocks, min_size) {
                return Ok(SourcePayloadPlan::Raw);
            }
            match common::copy_data::probe_initial_sparse_extent(file, size)? {
                common::copy_data::InitialSparseProbe::Dense => Ok(SourcePayloadPlan::Raw),
                common::copy_data::InitialSparseProbe::Sparse(None) => {
                    Ok(SourcePayloadPlan::Sparse {
                        plan: remote::streams::SparseReadPlan::HoleOnly,
                        zero_scan: remote::streams::SparseZeroScan::Disabled,
                    })
                }
                common::copy_data::InitialSparseProbe::Sparse(Some(current)) => {
                    Ok(SourcePayloadPlan::Sparse {
                        plan: remote::streams::SparseReadPlan::Extents { current },
                        zero_scan: remote::streams::SparseZeroScan::Disabled,
                    })
                }
            }
        }
        common::copy_data::SparsePolicy::Always(zero_block_size) => {
            let plan = match common::copy_data::next_sparse_extent(file, 0, size)? {
                common::copy_data::SparseExtent::End => remote::streams::SparseReadPlan::HoleOnly,
                common::copy_data::SparseExtent::Data(current) => {
                    remote::streams::SparseReadPlan::Extents { current }
                }
                common::copy_data::SparseExtent::DenseRemainder => {
                    remote::streams::SparseReadPlan::Dense
                }
            };
            Ok(SourcePayloadPlan::Sparse {
                plan,
                zero_scan: remote::streams::SparseZeroScan::Blocks(zero_block_size),
            })
        }
    }
}

/// Outcome of an on-demand remote content-hash check (`--overwrite-compare=...content...`).
enum RemoteContentOutcome {
    /// Destination matches (or was skipped by `--overwrite-filter=newer`); caller sends
    /// `FileUnchanged`.
    Unchanged,
    /// Source must transfer the file over a data stream via [`send_file_tcp`].
    Transfer,
    /// Reading the source failed in collect-errors mode and `FileSkipped` was already sent.
    SourceFailedAndSkipped,
}

/// Sets a blocking-hash cancellation flag on every exit path, including `JoinSet::abort_all()`.
struct CancelOnDrop(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

async fn report_source_file_read_error(
    settings: &common::copy::Settings,
    src: &std::path::Path,
    dst: &std::path::Path,
    is_root: bool,
    err: std::io::Error,
    error_collector: &std::sync::Arc<common::error_collector::ErrorCollector>,
    control_send_stream: &remote::streams::BoxedSharedSendStream,
) -> anyhow::Result<()> {
    tracing::error!("Failed to read file {src:?} for sending: {err:#}");
    // for root file copies, failing to open/read the file is a fatal error -
    // there's nothing else to transfer and the protocol would hang
    let error =
        anyhow::Error::from(err).context(format!("failed to read source file {src:?} for sending"));
    if is_root || settings.fail_early {
        return Err(error);
    }
    let skip_msg = remote::protocol::SourceMessage::FileSkipped {
        src: src.to_path_buf(),
        dst: dst.to_path_buf(),
    };
    if let Err(skip_error) = control_send_stream
        .lock()
        .await
        .send_control_message(&skip_msg)
        .await
    {
        return Err(error.context(format!(
            "failed to report skipped source file {src:?}: {skip_error:#}"
        )));
    }
    // destination completion drains this task before the collector is inspected, so its
    // owned filesystem cause survives a failed skip without borrowing an older error.
    error_collector.push(error);
    Ok(())
}

/// Verify whether a candidate file matches the destination by hashing both endpoints in parallel
/// with BLAKE3 over held descriptors, without borrowing a data stream.
///
/// Drops its open descriptor and `open_file_permit` before returning so any subsequent
/// [`send_file_tcp`] preserves the canonical `stream_pool.borrow()` -> `open_file_permit()`
/// acquisition order.
#[instrument(skip(
    settings,
    file_read,
    manifest_entry,
    control_send_stream,
    hash_requests,
    error_collector,
    fatal
))]
#[expect(
    clippy::too_many_arguments,
    reason = "coordinates source read handle, manifest entry, control stream, hash registry, and cancellation state"
)]
async fn check_remote_content(
    settings: &common::copy::Settings,
    src: &std::path::Path,
    dst: &std::path::Path,
    is_root: bool,
    file_read: &FileRead,
    manifest_entry: Option<&remote::protocol::ExistingEntry>,
    control_send_stream: &remote::streams::BoxedSharedSendStream,
    hash_requests: &discovery::ContentHashRegistry,
    error_collector: &std::sync::Arc<common::error_collector::ErrorCollector>,
    fatal: &discovery::Fatal,
) -> anyhow::Result<RemoteContentOutcome> {
    let open_file_guard = tokio::select! {
        biased;
        () = fatal.cancelled() => anyhow::bail!("content hash check cancelled"),
        guard = common::timing_scope!(trace, "source.file.wait_open")
            .measure(throttle::open_file_permit().instrument(tracing::trace_span!("open_file_permit"))) => guard,
    };
    let admission = open_file_guard.admission();
    let mut open_file_guard = Some(open_file_guard);
    common::safedir::with_fd_admission(admission, async {
        let open_result = match file_read {
            FileRead::Hardened(dir, name) => dir
                .open_file_read(name)
                .instrument(tracing::trace_span!("file_open"))
                .await
                .map(|(file, meta)| {
                    let size = meta.size();
                    (file, size, remote::protocol::Metadata::from(&meta))
                }),
            FileRead::Path => {
                let src = src.to_owned();
                common::safedir::run_metadata_probed_blocking(
                    common::Side::Source,
                    common::MetadataOp::Stat,
                    move || {
                        let file = std::fs::File::open(src)?; // rcp-toctou-allow: -L path (dereference, documented not hardened)
                        let metadata = file.metadata()?;
                        if !metadata.is_file() {
                            return Err(std::io::Error::other(
                                "source data descriptor is not a regular file",
                            ));
                        }
                        let size = metadata.len();
                        Ok((file, size, remote::protocol::Metadata::from(&metadata)))
                    },
                )
                .instrument(tracing::trace_span!("file_open"))
                .await
            }
        };
        let (file, actual_size, actual_metadata) = match open_result {
            Ok(opened) => opened,
            Err(err) => {
                drop(open_file_guard.take());
                report_source_file_read_error(
                    settings,
                    src,
                    dst,
                    is_root,
                    err,
                    error_collector,
                    control_send_stream,
                )
                .await?;
                return Ok(RemoteContentOutcome::SourceFailedAndSkipped);
            }
        };
        // re-check the opened descriptor's paired metadata against the manifest before spending
        // a control round-trip or hashing bytes in case the source changed since classification.
        if let Some(existing) = manifest_entry {
            let source_meta = remote::protocol::FileMetadata {
                metadata: &actual_metadata,
                size: actual_size,
            };
            let dst_meta = remote::protocol::FileMetadata {
                metadata: &existing.metadata,
                size: existing.size,
            };
            match common::copy::classify_overwrite_skip(
                &settings.overwrite_compare,
                settings.overwrite_filter,
                settings.ignore_existing,
                &source_meta,
                Some(common::copy::ExistingDst {
                    meta: &dst_meta,
                    is_file: existing.is_file,
                }),
            ) {
                common::copy::OverwriteSkipDecision::Skip => {
                    let _ = common::safedir::run_fd_admitted_blocking(move || {
                        drop(file);
                        Ok(())
                    })
                    .await;
                    drop(open_file_guard.take());
                    return Ok(RemoteContentOutcome::Unchanged);
                }
                common::copy::OverwriteSkipDecision::Transfer => {
                    let _ = common::safedir::run_fd_admitted_blocking(move || {
                        drop(file);
                        Ok(())
                    })
                    .await;
                    drop(open_file_guard.take());
                    return Ok(RemoteContentOutcome::Transfer);
                }
                common::copy::OverwriteSkipDecision::CheckContent => {}
            }
        }
        let (req_id, mut resp_rx, _hash_guard) = hash_requests.register();
        let req_msg = remote::protocol::SourceMessage::ContentHashRequest {
            id: req_id,
            dst: dst.to_path_buf(),
            size: actual_size,
            metadata: actual_metadata,
            is_root,
        };
        if let Err(err) = control_send_stream
            .lock()
            .await
            .send_control_message(&req_msg)
            .await
        {
            let _ = common::safedir::run_fd_admitted_blocking(move || {
                drop(file);
                Ok(())
            })
            .await;
            drop(open_file_guard.take());
            return Err(err.context(format!("failed sending ContentHashRequest for {dst:?}")));
        }
        let cancel_hash = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _cancel_on_drop = CancelOnDrop(cancel_hash.clone());
        let mut remote_outcome: Option<remote::protocol::ContentHashOutcome> = None;
        let mut local_result: Option<std::io::Result<Option<[u8; 32]>>>;
        let mut local_hash_fut = if actual_size == 0 {
            // empty files have a constant digest (and destination replies Skip or Mismatch);
            // close the descriptor and release OpenFile before awaiting the remote response.
            let _ = common::safedir::run_fd_admitted_blocking(move || {
                drop(file);
                Ok(())
            })
            .await;
            drop(open_file_guard.take());
            local_result = Some(Ok(Some(common::filecmp::blake3_empty_digest())));
            None
        } else {
            // reserve IOPS tokens before hashing locally while still watching for cancellation or
            // an early Skip/Mismatch reply from the destination so we never waste tokens or reads.
            let mut skip_local_hash = false;
            if settings.chunk_size > 0 {
                let mut iops_fut = std::pin::pin!(
                    common::timing_scope!(trace, "source.file.wait_iops").measure(
                        throttle::get_file_iops_tokens(settings.chunk_size, actual_size)
                            .instrument(tracing::trace_span!("iops_throttle", size = actual_size)),
                    )
                );
                loop {
                    tokio::select! {
                        biased;
                        () = fatal.cancelled() => {
                            let _ = common::safedir::run_fd_admitted_blocking(move || {
                                drop(file);
                                Ok(())
                            })
                            .await;
                            drop(open_file_guard.take());
                            anyhow::bail!("content hash check cancelled");
                        }
                        () = &mut iops_fut => break,
                        resp = &mut resp_rx, if remote_outcome.is_none() => {
                            let outcome = match resp {
                                Ok(outcome) => outcome,
                                Err(err) => {
                                    let _ = common::safedir::run_fd_admitted_blocking(move || {
                                        drop(file);
                                        Ok(())
                                    })
                                    .await;
                                    drop(open_file_guard.take());
                                    return Err(err).context("content hash response channel closed");
                                }
                            };
                            let needs_digest = matches!(
                                outcome,
                                remote::protocol::ContentHashOutcome::Digest(_)
                            );
                            remote_outcome = Some(outcome);
                            if !needs_digest {
                                skip_local_hash = true;
                                break;
                            }
                        }
                    }
                }
            }
            if skip_local_hash {
                let _ = common::safedir::run_fd_admitted_blocking(move || {
                    drop(file);
                    Ok(())
                })
                .await;
                drop(open_file_guard.take());
                local_result = Some(Ok(None));
                None
            } else {
                let cancel_clone = cancel_hash.clone();
                local_result = None;
                Some(Box::pin(common::safedir::run_fd_admitted_blocking(
                    move || {
                        let mut file = file;
                        let res = common::filecmp::blake3_file_sync(
                            &mut file,
                            actual_size,
                            Some(&cancel_clone),
                        );
                        drop(file);
                        res
                    },
                )))
            }
        };
        // always await BOTH the local blocking hash (so `file` closes before `open_file_guard`
        // drops) AND the remote response (so `req_id` stays registered until `ContentHashResponse`
        // arrives), unless fatal teardown cancels the session.
        while local_result.is_none() || remote_outcome.is_none() {
            tokio::select! {
                biased;
                () = fatal.cancelled() => {
                    cancel_hash.store(true, std::sync::atomic::Ordering::Relaxed);
                    if let Some(fut) = local_hash_fut.as_mut() {
                        let _ = fut.await;
                    }
                    drop(open_file_guard.take());
                    anyhow::bail!("content hash check cancelled");
                }
                res = async { local_hash_fut.as_mut().expect("local hash active").await },
                    if local_result.is_none() =>
                {
                    local_hash_fut = None;
                    // file is already closed on the blocking thread; release OpenFile immediately
                    // so waiting siblings are not stalled behind a slow destination hash.
                    drop(open_file_guard.take());
                    local_result = Some(res);
                }
                resp = &mut resp_rx, if remote_outcome.is_none() => {
                    let outcome = match resp {
                        Ok(outcome) => outcome,
                        Err(err) => {
                            cancel_hash.store(true, std::sync::atomic::Ordering::Relaxed);
                            if let Some(fut) = local_hash_fut.as_mut() {
                                let _ = fut.await;
                            }
                            drop(open_file_guard.take());
                            return Err(err).context("content hash response channel closed");
                        }
                    };
                    if !matches!(outcome, remote::protocol::ContentHashOutcome::Digest(_)) {
                        // destination already decided Skip or Mismatch — stop local hashing early
                        cancel_hash.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    remote_outcome = Some(outcome);
                }
            }
        }
        let local_result = local_result.expect("loop exits only when local hash finishes");
        let remote_outcome = remote_outcome.expect("loop exits only when remote response arrives");
        match remote_outcome {
            remote::protocol::ContentHashOutcome::Skip => Ok(RemoteContentOutcome::Unchanged),
            remote::protocol::ContentHashOutcome::Mismatch => match local_result {
                Err(err) => {
                    report_source_file_read_error(
                        settings,
                        src,
                        dst,
                        is_root,
                        err,
                        error_collector,
                        control_send_stream,
                    )
                    .await?;
                    Ok(RemoteContentOutcome::SourceFailedAndSkipped)
                }
                Ok(_) => Ok(RemoteContentOutcome::Transfer),
            },
            remote::protocol::ContentHashOutcome::Digest(dst_digest) => match local_result {
                Ok(Some(src_digest)) if src_digest == dst_digest => {
                    Ok(RemoteContentOutcome::Unchanged)
                }
                Ok(_) => Ok(RemoteContentOutcome::Transfer),
                Err(err) => {
                    report_source_file_read_error(
                        settings,
                        src,
                        dst,
                        is_root,
                        err,
                        error_collector,
                        control_send_stream,
                    )
                    .await?;
                    Ok(RemoteContentOutcome::SourceFailedAndSkipped)
                }
            },
        }
    })
    .await
}

#[instrument(skip(error_collector, control_send_stream, stream_pool, file_read, fatal))]
#[expect(
    clippy::too_many_arguments,
    reason = "takes per-file metadata, stream pool, control channel, open handle, and cancellation token"
)]
async fn send_file_tcp(
    settings: &common::copy::Settings,
    capture: ExtendedMetadataCapture,
    src: &std::path::Path,
    dst: &std::path::Path,
    size: u64,
    is_root: bool,
    stream_pool: std::sync::Arc<AcceptingSendStreamPool>,
    error_collector: &std::sync::Arc<common::error_collector::ErrorCollector>,
    control_send_stream: remote::streams::BoxedSharedSendStream,
    // how to open this file's data: fd-relative (hardened) or by path (`-L`).
    file_read: FileRead,
    fatal: &discovery::Fatal,
) -> anyhow::Result<()> {
    let prog = progress();
    let _ops_guard = prog.ops.guard();
    tracing::debug!("Sending file content for {:?}", src);
    // borrow a stream FIRST to provide backpressure. files are only opened after we have
    // a stream available, which limits memory usage when destination is slow.
    #[cfg(not(test))]
    let borrow = stream_pool.borrow();
    #[cfg(test)]
    let borrow = tests::observe_borrow(&stream_pool, dst);
    let mut pooled_stream = common::timing_scope!(trace, "source.file.wait_stream")
        .measure(borrow.instrument(tracing::trace_span!("borrow_stream")))
        .await?;
    // now that we have a stream, acquire file-related resources
    let open_file_guard = common::timing_scope!(trace, "source.file.wait_open")
        .measure(throttle::open_file_permit().instrument(tracing::trace_span!("open_file_permit")))
        .await;
    let admission = open_file_guard.admission();
    // keep the large file future in one pinned place. Async admission/supervision wrappers borrow
    // it instead of embedding it again and pushing each spawned file task over Tokio's boxing limit.
    let transfer = std::pin::pin!(async {
        let file_guard = open_file_guard;
        common::timing_scope!(trace, "source.file.wait_iops")
            .measure(
                throttle::get_file_iops_tokens(settings.chunk_size, size)
                    .instrument(tracing::trace_span!("iops_throttle", size)),
            )
            .await;
        // open the file AFTER borrowing a stream for backpressure. on the hardened path
        // open fd-relative (O_NOFOLLOW + S_ISREG, no path re-resolution) so a concurrent
        // symlink swap can't redirect the read; the path-based open is only for the
        // `-L`/`--dereference` walk (which follows symlinks by design).
        // initial sparse probing runs as an inline continuation on the SAME blocking thread
        // immediately after the `Stat` congestion probe finishes, eliminating an extra
        // blocking-pool handoff on compressed or sparse files while keeping `Stat` latency
        // statistics clean and keeping pre-header `SEEK_DATA`/`SEEK_HOLE` I/O errors on the
        // accounted `FileSkipped` path.
        let sparse = settings.sparse;
        let file_open = common::timing_scope!(trace, "source.file.open");
        let open_result = match &file_read {
            FileRead::Hardened(dir, name) => {
                dir.open_file_read_and_then(name, move |file, meta| {
                    let size = meta.size();
                    let blocks = meta.blocks();
                    let plan = probe_source_payload_plan(&file, size, blocks, sparse)?;
                    Ok((file, size, remote::protocol::Metadata::from(&meta), plan))
                })
                .instrument(tracing::trace_span!("file_open"))
                .await
            }
            FileRead::Path => {
                let src = src.to_owned();
                common::safedir::run_metadata_probed_blocking_and_then(
                    common::Side::Source,
                    common::MetadataOp::Stat,
                    move || {
                        let file = std::fs::File::open(src)?; // rcp-toctou-allow: -L path (dereference, documented not hardened)
                        let metadata = file.metadata()?;
                        if !metadata.is_file() {
                            return Err(std::io::Error::other(
                                "source data descriptor is not a regular file",
                            ));
                        }
                        Ok((file, metadata))
                    },
                    move |(file, meta)| {
                        let size = meta.len();
                        let blocks = std::os::unix::fs::MetadataExt::blocks(&meta);
                        let plan = probe_source_payload_plan(&file, size, blocks, sparse)?;
                        Ok((file, size, remote::protocol::Metadata::from(&meta), plan))
                    },
                )
                .instrument(tracing::trace_span!("file_open"))
                .await
            }
        };
        file_open.finish();
        // read the source ACL from the SAME fd whose bytes are about to be sent (read-side fidelity,
        // docs/tocttou.md): a probe by path could be answered by a different inode than the one being
        // transferred, pairing one file's permissions with another's contents. Files have no default
        // ACL, so only the access one is asked for. Only when the master asked at all — with `f:acl`
        // off this issues no xattr syscall, which is the whole reason the capture field is on the wire.
        // Folded into `open_result` so a failure takes the same accounted path as a failed open: the
        // header has not been sent, so the destination is still owed exactly one entry for this file.
        let open_result = match open_result {
            Ok((file, size, meta, payload_plan)) if capture.file_acl => {
                common::safedir::read_acls_fd(file.as_fd(), common::Side::Source, false)
                    .await
                    .map(|acls| (file, size, meta, Some(acls), payload_plan))
            }
            Ok((file, size, meta, payload_plan)) => Ok((file, size, meta, None, payload_plan)),
            Err(e) => Err(e),
        };
        let (file, size, metadata, src_acls, payload_plan) = match open_result {
            Ok(f) => f,
            Err(e) => {
                // stream is returned to pool via Drop when pooled_stream goes out of scope
                report_source_file_read_error(
                    settings,
                    src,
                    dst,
                    is_root,
                    e,
                    error_collector,
                    &control_send_stream,
                )
                .await?;
                return Ok(());
            }
        };
        // both adapters derive the header from the opened data descriptor, so a compatible
        // replacement contributes its own size, permissions, ownership, and timestamps
        // attach the ACLs read above (both branches: they came from the data fd either way).
        let metadata = match &src_acls {
            Some(acls) => metadata.with_acls(acls),
            None => metadata,
        };
        let payload_mode = match &payload_plan {
            SourcePayloadPlan::Raw => remote::protocol::FilePayloadMode::Raw,
            SourcePayloadPlan::Sparse { .. } => remote::protocol::FilePayloadMode::SparseExtents,
        };
        let buffer_size = remote::streams::file_buffer_size(size, settings.remote_copy_buffer_size);
        let file_header = remote::protocol::File {
            src: src.to_path_buf(),
            dst: dst.to_path_buf(),
            size,
            metadata,
            is_root,
            payload_mode,
        };
        let send = common::timing_scope!(trace, "source.file.send");
        let send_result = async {
            match payload_plan {
                SourcePayloadPlan::Raw => {
                    let bytes_sent = pooled_stream
                        .stream_mut()
                        .send_message_with_file(
                            &file_header,
                            file,
                            size,
                            settings.remote_copy_buffer_size,
                            &file_guard,
                        )
                        .await?;
                    if bytes_sent != size {
                        let error = std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            format!(
                                "source payload ended after {bytes_sent} bytes; header promised {size}"
                            ),
                        );
                        return Err(error.into());
                    }
                }
                SourcePayloadPlan::Sparse { plan, zero_scan } => {
                    pooled_stream
                        .stream_mut()
                        .send_message_with_sparse_file(
                            &file_header,
                            file,
                            size,
                            settings.remote_copy_buffer_size,
                            plan,
                            zero_scan,
                            &file_guard,
                        )
                        .await?;
                }
            }
            anyhow::Ok(())
        }
        .instrument(tracing::trace_span!(
            "send_data",
            size,
            buffer_size,
            payload_mode = ?payload_mode
        ))
        .map_err(|error| {
            let error = error.context(format!("failed to send source file {src:?} to {dst:?}"));
            tracing::error!("Failed to send file content for {src:?}: {error:#}");
            error
        })
        .await;
        send.finish();
        send_result?;
        pooled_stream.finish_message();
        // stream is returned to pool when pooled_stream is dropped
        prog.files_copied.inc();
        prog.bytes_copied.add(size);
        tracing::info!("Sent file: {:?} -> {:?}", src, dst);
        Ok(())
    });
    // the caught body borrows the stream guard. Publish every error or panic before dropping
    // a poisoned stream can make the peer close control and replace the original cause.
    let admitted = std::pin::pin!(common::safedir::with_fd_admission(admission, transfer));
    discovery::supervise(fatal, admitted).await
}

type PoolShutdownToken = tokio_util::sync::CancellationToken;

/// Accepts data connections and provides SendStreams for file transfer.
///
/// The source accepts incoming TCP connections from the destination on its data port,
/// wraps them as SendStreams, and provides them via a channel for file sending tasks.
/// Connections are reused for multiple files - the `size` and `payload_mode` fields in file
/// headers delimit file boundaries within a connection.
struct AcceptingSendStreamPool {
    recv: async_channel::Receiver<remote::streams::BoxedSendStream>,
    return_tx: async_channel::Sender<remote::streams::BoxedSendStream>,
}

impl AcceptingSendStreamPool {
    /// Create a new pool that accepts connections from the given listener.
    /// The caller owns its shutdown token, fatal state, and tracked accept task.
    ///
    /// The shutdown token should be cancelled to signal the pool to close. It can be
    /// cloned and shared between multiple tasks - any clone can trigger shutdown.
    ///
    /// Every accepted stream keeps its payload buffer between files, up to the configured
    /// retention limit.
    fn new(
        data_listener: Box<dyn remote::transport::TransportListener>,
        pool_size: usize,
        tcp_config: &remote::TcpConfig,
        stream_acceptor: remote::tls::StreamAcceptor,
        shutdown_token: PoolShutdownToken,
        fatal: Arc<discovery::Fatal>,
        tasks: &mut tokio::task::JoinSet<anyhow::Result<()>>,
    ) -> Self {
        // bound each data-connection accept handshake and run up to 16 handshakes concurrently so
        // high-RTT startups don't serialize E round-trips (and one stalled peer cannot block other
        // incoming connections or stream returns), while capping excess unauthenticated sockets
        // well inside SUPPORT_DESCRIPTORS headroom.
        const MAX_CONCURRENT_DATA_HANDSHAKES: usize = 16;
        let (send_tx, recv) = async_channel::bounded(pool_size);
        let (return_tx, return_rx) =
            async_channel::bounded::<remote::streams::BoxedSendStream>(pool_size);
        let shutdown_token_clone = shutdown_token;
        let max_handshakes = pool_size.clamp(1, MAX_CONCURRENT_DATA_HANDSHAKES);
        let (profile, keepalive_sec) = (tcp_config.network_profile, tcp_config.keepalive_sec);
        let accept_tls_timeout = std::time::Duration::from_secs(tcp_config.conn_timeout_sec);
        let payload_buffer_retention_limit = tcp_config.effective_buffer_retention_limit();
        let bandwidth_limiter = tcp_config.bandwidth_limit.map(|rate| {
            tracing::info!("Source data-stream bandwidth limit: {} B/s", rate);
            Arc::new(throttle::BandwidthLimiter::new(rate))
        });
        // spawn task to accept data connections and manage pool
        common::task_scope::spawn_tracked(tasks, async move {
            // retain channels outside the supervised body: panic publication must precede a
            // sender drop that wakes blocked borrowers with a generic pool-closed error
            discovery::supervise(&fatal, async {
            // wrap the main loop so we can handle shutdown
            tokio::select! {
                result = async {
                    // keep at most one async channel send in flight so backpressure on a full
                    // `send_tx` never parks the select loop and stalls other in-flight handshakes;
                    // `accept_fut` pauses while backed up, bounding `overflow_ready` to at most
                    // `max_handshakes` streams.
                    type PendingSendFuture = std::pin::Pin<
                        Box<
                            dyn std::future::Future<
                                    Output = Result<
                                        (),
                                        async_channel::SendError<remote::streams::BoxedSendStream>,
                                    >,
                                > + Send,
                        >,
                    >;
                    let stream_acceptor = &stream_acceptor;
                    let mut handshakes = futures::stream::FuturesUnordered::new();
                    let mut accept_fut = data_listener.accept_data(profile, keepalive_sec);
                    let mut pending_send: Option<PendingSendFuture> = None;
                    let mut overflow_ready = std::collections::VecDeque::new();
                    let enqueue_stream =
                        |stream: remote::streams::BoxedSendStream,
                         send_tx: &async_channel::Sender<remote::streams::BoxedSendStream>,
                         pending_send: &mut Option<PendingSendFuture>,
                         overflow_ready: &mut std::collections::VecDeque<
                            remote::streams::BoxedSendStream,
                        >|
                         -> bool {
                            if pending_send.is_some() {
                                overflow_ready.push_back(stream);
                                return true;
                            }
                            match send_tx.try_send(stream) {
                                Ok(()) => true,
                                Err(async_channel::TrySendError::Full(stream)) => {
                                    let tx = send_tx.clone();
                                    *pending_send = Some(Box::pin(async move { tx.send(stream).await }));
                                    true
                                }
                                Err(async_channel::TrySendError::Closed(_)) => false,
                            }
                        };
                    loop {
                        tokio::select! {
                            // accept new connections from destination while handshake capacity
                            // remains and the pool channel is not backed up (the transport applies
                            // Data socket options — no TCP_USER_TIMEOUT, see configure_tcp_socket)
                            result = &mut accept_fut, if pending_send.is_none() && handshakes.len() + overflow_ready.len() < max_handshakes => {
                                accept_fut = data_listener.accept_data(profile, keepalive_sec);
                                match result {
                                    Ok((stream, addr)) => {
                                        tracing::debug!("Accepted data connection from {}", addr);
                                        // authenticate the data connection under the resolved
                                        // stream acceptor (TLS or SSH loopback HMAC-SHA256, or
                                        // plaintext with `--no-encryption`) concurrently with
                                        // other incoming connections and stream returns. Only the
                                        // write half is kept (the destination never sends here),
                                        // and a failure drops just this connection.
                                        handshakes.push(async move {
                                            remote::tls::accept_bounded(
                                                stream_acceptor,
                                                stream,
                                                accept_tls_timeout,
                                                remote::tls::StreamKind::Data,
                                                "data",
                                            )
                                            .await
                                        });
                                    }
                                    Err(e) => {
                                        return Err(e.into());
                                    }
                                }
                            }
                            // drive in-flight authentication handshakes even while `send_tx` is
                            // full so they cannot spuriously hit `accept_tls_timeout`
                            Some(result) = handshakes.next(), if !handshakes.is_empty() => {
                                match result {
                                    Ok((send_stream, _recv_stream)) => {
                                        let send_stream = send_stream
                                            .with_payload_buffer_retention_limit(payload_buffer_retention_limit)
                                            .with_bandwidth_limiter(bandwidth_limiter.clone());
                                        if !enqueue_stream(send_stream, &send_tx, &mut pending_send, &mut overflow_ready) {
                                            tracing::debug!("Pool closed, stopping accept loop");
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        tracing::warn!("Dropping data connection: {:#}", &e);
                                    }
                                }
                            }
                            // complete a backed-up send to `send_tx` and flush any overflow
                            res = async {
                                pending_send
                                    .as_mut()
                                    .expect("guarded by pending_send.is_some()")
                                    .await
                            }, if pending_send.is_some() => {
                                pending_send = None;
                                if res.is_err() {
                                    tracing::debug!("Pool closed while sending stream");
                                    break;
                                }
                                let mut closed = false;
                                while let Some(stream) = overflow_ready.pop_front() {
                                    if !enqueue_stream(stream, &send_tx, &mut pending_send, &mut overflow_ready) {
                                        closed = true;
                                        break;
                                    }
                                    if pending_send.is_some() {
                                        break;
                                    }
                                }
                                if closed {
                                    tracing::debug!("Pool closed while flushing stream");
                                    break;
                                }
                            }
                            // re-queue returned streams for reuse once `send_tx` has capacity
                            result = return_rx.recv(), if pending_send.is_none() => {
                                match result {
                                    Ok(stream) => {
                                        // return stream to pool for reuse by another file transfer.
                                        // file boundaries are delimited by length-prefixed headers
                                        // and the size field, so streams can be safely reused.
                                        if !enqueue_stream(stream, &send_tx, &mut pending_send, &mut overflow_ready) {
                                            tracing::debug!("Pool closed while returning stream");
                                            break;
                                        }
                                    }
                                    Err(_) => break, // return channel closed
                                }
                            }
                        }
                    }
                    anyhow::Ok(())
                } => { result?; }
                // shutdown signal received - close all streams
                () = shutdown_token_clone.cancelled() => {
                    tracing::debug!("Pool shutdown signal received");
                }
            }
            // drain and close all streams in the pool so destination sees EOF
            // close the sender to stop any pending borrows
            send_tx.close();
            // drain streams from the return channel (streams being returned by workers)
            while let Ok(stream) = return_rx.try_recv() {
                drop(stream);
            }
            return_rx.close();
            tracing::debug!("Pool accept task completed, all streams closed");
            Ok(())
            }).await
        });
        Self { recv, return_tx }
    }

    /// Borrow a SendStream from the pool (waits for a connection from destination).
    async fn borrow(&self) -> anyhow::Result<PooledAcceptedSendStream> {
        let stream = self
            .recv
            .recv()
            .await
            .context("data connection pool closed")?;
        Ok(PooledAcceptedSendStream {
            stream: Some(stream),
            return_tx: self.return_tx.clone(),
            reusable: true,
            #[cfg(test)]
            observe_release: None,
        })
    }
}

/// RAII guard that returns the connection to the pool on drop.
/// Connections are reused for multiple files via length-prefixed framing.
struct PooledAcceptedSendStream {
    stream: Option<remote::streams::BoxedSendStream>,
    reusable: bool,
    return_tx: async_channel::Sender<remote::streams::BoxedSendStream>,
    #[cfg(test)]
    observe_release: Option<(std::path::PathBuf, crate::tla_trace::SourceObserver)>,
}

impl PooledAcceptedSendStream {
    fn stream_mut(&mut self) -> &mut remote::streams::BoxedSendStream {
        // any failure or cancellation must discard its partial frame; only successful completion
        // below makes the stream reusable again
        self.reusable = false;
        self.stream.as_mut().expect("stream already taken")
    }

    fn finish_message(&mut self) {
        self.reusable = true;
    }
}

impl Drop for PooledAcceptedSendStream {
    fn drop(&mut self) {
        #[cfg(test)]
        if let Some((dst, observer)) = self.observe_release.take() {
            observer(&dst, crate::tla_trace::SourceEvent::ReleaseStream);
        }
        if let Some(stream) = self.stream.take()
            && self.reusable
        {
            // best effort return for cleanup
            let _ = self.return_tx.try_send(stream);
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "wires accepted control/data transport, copy settings, concurrency, admission, and TLS acceptor"
)]
async fn handle_connection(
    control_stream: remote::transport::BoxedTransportStream,
    data_listener: Box<dyn remote::transport::TransportListener>,
    settings: &common::copy::Settings,
    capture: ExtendedMetadataCapture,
    src: &std::path::Path,
    dst: &std::path::Path,
    tcp_config: &remote::TcpConfig,
    concurrency: remote::ResolvedRemoteConcurrency,
    admission: common::EndpointAdmission,
    files_source: common::FilesInFlightSource,
    error_collector: std::sync::Arc<common::error_collector::ErrorCollector>,
    control_acceptor: &remote::tls::ControlStreamAcceptor,
    peer_connected: &std::sync::atomic::AtomicBool,
) -> anyhow::Result<()> {
    tracing::info!("Destination control connection established");
    let pool_size = concurrency.max_connections().get();
    let max_pending_files = concurrency.max_pending_files().get();
    // the control stream's socket options (no-delay, buffers, liveness) were applied by the caller
    // when it accepted the connection
    // authenticate control connection (mTLS, SSH loopback HMAC-SHA256, or auto-dispatched); the
    // handshake is bounded because a peer that establishes TCP then stalls would otherwise hang
    // the source here indefinitely, before any teardown state exists. Resolving `Auto` here locks
    // the concrete `data_acceptor` mode for every subsequent data connection.
    let (control_send_stream, mut control_recv_stream, data_acceptor) =
        remote::tls::accept_control_bounded(
            control_acceptor,
            control_stream,
            std::time::Duration::from_secs(tcp_config.conn_timeout_sec),
            "control",
        )
        .await?;
    tracing::info!(
        "Source control stream authenticated ({})",
        data_acceptor.description()
    );
    peer_connected.store(true, std::sync::atomic::Ordering::Release);
    let receiver_limits = tokio::time::timeout(
        std::time::Duration::from_secs(tcp_config.conn_timeout_sec),
        control_recv_stream.recv_object::<remote::protocol::DirectoryLimits>(),
    )
    .await
    .context("timed out receiving destination directory limits")??
    .context("destination closed before directory limits")?;
    // wrap in Arc<Mutex<>> for shared access
    let control_send_stream = std::sync::Arc::new(tokio::sync::Mutex::new(control_send_stream));
    tracing::info!("Created control streams for directory transfer");
    // create a pool that accepts data connections from destination and provides SendStreams
    let mut accept_tasks = tokio::task::JoinSet::new();
    let pool_shutdown = PoolShutdownToken::new();
    let fatal = Arc::new(discovery::Fatal::new(pool_shutdown.clone()));
    let stream_pool = AcceptingSendStreamPool::new(
        data_listener,
        pool_size,
        tcp_config,
        data_acceptor,
        pool_shutdown.clone(),
        fatal.clone(),
        &mut accept_tasks,
    );
    let _pool_guard = pool_shutdown.clone().drop_guard();
    let stream_pool = std::sync::Arc::new(stream_pool);
    tracing::info!(
        "Created accepting send stream pool with {} slots",
        pool_size
    );
    let mut result = discovery::run(
        settings.clone(),
        capture,
        remote::protocol::SrcDst {
            src: src.to_path_buf(),
            dst: dst.to_path_buf(),
        },
        control_send_stream,
        control_recv_stream,
        stream_pool,
        fatal.clone(),
        pool_size,
        max_pending_files,
        admission,
        files_source,
        receiver_limits,
        error_collector,
    )
    .await;
    pool_shutdown.cancel();
    accept_tasks.abort_all();
    while let Some(accepted) = accept_tasks.join_next().await {
        let error = match accepted {
            Ok(Err(error)) => Some(error),
            Err(error) if !error.is_cancelled() => Some(error.into()),
            Ok(Ok(())) | Err(_) => None,
        };
        if result.is_ok()
            && let Some(error) = error
        {
            result = Err(fatal.take().unwrap_or(error));
        }
    }
    result
}

/// Traverse filesystem and report dry-run entries via tracing — `-L`/`--dereference` ONLY.
/// This path-based reporter follows symlinks by request (documented not hardened); the
/// default path uses the fd-relative [`dry_run_traverse_fd`].
#[async_recursion]
#[expect(
    clippy::too_many_arguments,
    reason = "recursive dry-run traversal threads path context, settings, summary, and error collector"
)]
async fn dry_run_traverse(
    settings: &common::copy::Settings,
    src: &std::path::Path,
    dst: &std::path::Path,
    source_root: &std::path::Path,
    is_root: bool,
    dry_run_mode: common::config::DryRunMode,
    summary: &mut common::copy::Summary,
    errors: &common::error_collector::ErrorCollector,
) -> anyhow::Result<()> {
    let src_metadata = match common::walk::run_metadata_probed(
        common::Side::Source,
        common::MetadataOp::Stat,
        async {
            if settings.dereference {
                tokio::fs::metadata(src).await
            } else {
                tokio::fs::symlink_metadata(src).await
            }
        },
    )
    .await
    {
        Ok(m) => m,
        Err(e) => {
            tracing::error!("Failed reading metadata from src {src:?}: {e:#}");
            return Err(e.into());
        }
    };
    let is_dir = src_metadata.is_dir();
    // apply filter - use should_include_root_item for root items
    // (anchored patterns match paths inside the source, not the source itself)
    let filter_result = if let Some(ref filter) = settings.filter {
        if is_root {
            let file_name = src.file_name().map_or(src, std::path::Path::new);
            filter.should_include_root_item(file_name, is_dir)
        } else {
            let relative_path = src.strip_prefix(source_root).unwrap_or(src);
            filter.should_include(relative_path, is_dir)
        }
    } else {
        common::filter::FilterResult::Included
    };
    let should_process = matches!(filter_result, common::filter::FilterResult::Included);
    let skip_reason = common::dry_run::format_skip_reason(&filter_result);
    // determine if we should report this entry based on dry-run mode
    let should_report = match dry_run_mode {
        common::config::DryRunMode::Brief => should_process,
        common::config::DryRunMode::All | common::config::DryRunMode::Explain => true,
    };
    // helper to format status for output
    let format_status = |process: bool, reason: &Option<String>| -> String {
        if process {
            "would copy".to_string()
        } else if matches!(dry_run_mode, common::config::DryRunMode::Explain) {
            format!("skip ({})", reason.as_deref().unwrap_or("filtered"))
        } else {
            "skip".to_string()
        }
    };
    if src_metadata.is_file() {
        if should_report {
            let size = src_metadata.len();
            tracing::info!(
                target: common::DRY_RUN_TARGET,
                "{}: {:?} -> {:?} [file ({})]",
                format_status(should_process, &skip_reason),
                src,
                dst,
                bytesize::ByteSize(size)
            );
        }
        if should_process {
            summary.files_copied += 1;
            summary.bytes_copied += src_metadata.len();
        } else {
            summary.files_skipped += 1;
            progress().files_skipped.inc();
        }
        #[cfg(test)]
        maybe_run_dry_run_progress_hook().await;
        return Ok(());
    }
    if src_metadata.is_symlink() {
        let target = match common::walk::run_metadata_probed(
            common::Side::Source,
            common::MetadataOp::ReadLink,
            tokio::fs::read_link(src), // rcp-toctou-allow: -L path (dereference, documented not hardened)
        )
        .await
        {
            Ok(t) => t,
            Err(e) => {
                tracing::error!("Failed reading symlink {src:?}: {e:#}");
                return Err(e.into());
            }
        };
        if should_report {
            tracing::info!(
                target: common::DRY_RUN_TARGET,
                "{}: {:?} -> {:?} [symlink -> {:?}]",
                format_status(should_process, &skip_reason),
                src,
                dst,
                target
            );
        }
        if should_process {
            summary.symlinks_created += 1;
        } else {
            summary.symlinks_skipped += 1;
            progress().symlinks_skipped.inc();
        }
        return Ok(());
    }
    if !src_metadata.is_dir() {
        // special file (socket, FIFO, device)
        if !should_process {
            // filtered out by include/exclude - count as files_skipped (matching local copy)
            summary.files_skipped += 1;
            progress().files_skipped.inc();
        } else if settings.skip_specials {
            if should_report {
                tracing::info!(
                    target: common::DRY_RUN_TARGET,
                    "skip (special file): {:?} -> {:?} [type: {:?}]",
                    src,
                    dst,
                    src_metadata.file_type()
                );
            }
            summary.specials_skipped += 1;
            progress().specials_skipped.inc();
        } else {
            // without --skip-specials, real copy would error on this file type
            let err = anyhow::anyhow!(
                "dry-run: {:?} -> {:?} unsupported file type: {:?}",
                src,
                dst,
                src_metadata.file_type()
            );
            tracing::error!("{:#}", &err);
            return Err(err);
        }
        return Ok(());
    }
    // directory
    if should_report {
        tracing::info!(
            target: common::DRY_RUN_TARGET,
            "{}: {:?} -> {:?} [dir]",
            format_status(should_process, &skip_reason),
            src,
            dst
        );
    }
    // if filtered out, check whether to stop or still traverse
    if !should_process {
        match &filter_result {
            // explicitly excluded by pattern - never traverse (excludes are absolute)
            common::filter::FilterResult::ExcludedByPattern(_) => {
                summary.directories_skipped += 1;
                progress().directories_skipped.inc();
                return Ok(());
            }
            // no include pattern matched - traverse only if could contain matches
            common::filter::FilterResult::ExcludedByDefault => {
                if let Some(ref filter) = settings.filter {
                    let relative_path = if is_root {
                        src.file_name().map_or(src, std::path::Path::new)
                    } else {
                        src.strip_prefix(source_root).unwrap_or(src)
                    };
                    let mut should_traverse = false;
                    for pattern in &filter.includes {
                        if filter.could_contain_matches(relative_path, pattern) {
                            should_traverse = true;
                            break;
                        }
                    }
                    if !should_traverse {
                        summary.directories_skipped += 1;
                        progress().directories_skipped.inc();
                        return Ok(());
                    }
                    // will traverse looking for matches - defer created/skipped decision
                } else {
                    summary.directories_skipped += 1;
                    progress().directories_skipped.inc();
                    return Ok(());
                }
            }
            // included - will be processed, continue to recurse
            common::filter::FilterResult::Included => {}
        }
    }
    // save current counts before recursing to detect if anything was added
    let before_files = summary.files_copied;
    let before_symlinks = summary.symlinks_created;
    let before_dirs = summary.directories_created;
    if should_process {
        summary.directories_created += 1;
    }
    // recurse into children
    let mut entries = match tokio::fs::read_dir(src).await {
        Ok(e) => e,
        Err(e) => {
            tracing::error!("Cannot open directory {src:?} for reading: {e:#}");
            return Err(e.into());
        }
    };
    loop {
        match common::walk::next_entry_probed(&mut entries, common::Side::Source, || {
            format!("failed traversing src directory {:?}", &src)
        })
        .await
        {
            Ok(Some((entry, _file_type))) => {
                let entry_path = entry.path();
                let entry_name = entry_path.file_name().unwrap();
                let dst_path = dst.join(entry_name);
                if let Err(e) = dry_run_traverse(
                    settings,
                    &entry_path,
                    &dst_path,
                    source_root,
                    false,
                    dry_run_mode,
                    summary,
                    errors,
                )
                .await
                {
                    tracing::error!("Failed to traverse {entry_path:?}: {e:#}");
                    if settings.fail_early {
                        return Err(e);
                    }
                    errors.push(e);
                }
            }
            Ok(None) => break,
            Err(e) => {
                tracing::error!("Failed traversing src directory {src:?}: {e:#}");
                return Err(e);
            }
        }
    }
    // after recursing, check if anything was added inside this directory.
    // if nothing was added AND this directory doesn't directly match an include pattern,
    // we should not count it (it was only traversed to look for potential matches).
    // the root directory is never uncounted — it's the user-specified source.
    if !is_root {
        let child_content_added = summary.files_copied > before_files
            || summary.symlinks_created > before_symlinks
            || summary.directories_created > before_dirs + usize::from(should_process);
        if should_process {
            // directly matched directory: un-count if nothing was added and not
            // directly matched by an include pattern
            if !child_content_added && let Some(filter) = &settings.filter {
                let relative_path = src.strip_prefix(source_root).unwrap_or(src);
                if !filter.directly_matches_include(relative_path, true) {
                    summary.directories_created -= 1;
                }
            }
        } else {
            // traversed-only directory: promote to created if descendants matched,
            // otherwise count as skipped
            if child_content_added {
                summary.directories_created += 1;
            } else {
                summary.directories_skipped += 1;
                progress().directories_skipped.inc();
            }
        }
    }
    Ok(())
}

/// Where [`dry_run_traverse_fd`] classifies and opens the CURRENT entry from.
///
/// Nested entries and the strict-mode root are always `Opened` (fd-relative, the hardened
/// shape). The default-path root is `Lazy`: classified by path stat, its parent opened only
/// when traversal actually proceeds past the root filter — so an excluded root under an
/// execute-only (0111, searchable-not-readable) parent skips cleanly (the O_RDONLY parent
/// open would fail EACCES there), matching the local copy's root-filter behavior and the
/// historical path-based dry run. An INCLUDED root still requires the parent open, exactly
/// like the real remote copy this dry run previews.
enum DryRunDirSource {
    Opened(Arc<Dir>),
    /// The operand's parent path, opened on demand (default-path root only).
    Lazy(std::path::PathBuf),
}

/// Control-stream write failure during `--dry-run --delete` preview; always aborts traversal
/// immediately instead of being collected as a per-entry filesystem error.
#[derive(Debug, thiserror::Error)]
#[error("failed sending dry-run delete message to destination")]
struct DryRunControlSendError;

/// Traverse and report dry-run entries via tracing, fd-relative — the default (non-`-L`) path.
///
/// The hardened twin of [`dry_run_traverse`]: the entry is classified via its parent's held fd
/// (`child(name)`, `O_NOFOLLOW`), a symlink's target is read inode-exact off the classified
/// handle, and directories are enumerated through their own opened fd — the walk never
/// re-resolves a multi-component path, so a concurrent swap cannot make the dry run report
/// names, sizes, or targets from outside the source tree (the same shape as the real copy's
/// hardened walk; this one only *reports*). The sole exception is the default-path root
/// (see [`DryRunDirSource::Lazy`]). `src` is the display path for reporting/filters.
///
/// When `delete_stream` is `Some` (`--dry-run --delete`), streams depth-first
/// `DryRunDeleteDirBegin` / `DryRunDeleteKeepNames` / `DryRunDeleteDirEnd` frames to the
/// destination so it can preview deletions against its real filesystem. Returns `Ok(true)` if
/// any collected error occurred inside this subtree (used to propagate `delete_authorized = false`
/// to ancestor directories).
#[async_recursion]
#[expect(
    clippy::too_many_arguments,
    reason = "recursive fd-relative dry-run traversal threads parent handle, path context, delete stream, and accumulators"
)]
async fn dry_run_traverse_fd(
    settings: &common::copy::Settings,
    parent: &DryRunDirSource,
    name: &std::ffi::OsStr,
    src: &std::path::Path,
    dst: &std::path::Path,
    source_root: &std::path::Path,
    is_root: bool,
    dry_run_mode: common::config::DryRunMode,
    summary: &mut common::copy::Summary,
    errors: &common::error_collector::ErrorCollector,
    delete_stream: Option<&remote::streams::BoxedSharedSendStream>,
    mut parent_keep_names: Option<&mut Vec<std::path::PathBuf>>,
) -> anyhow::Result<bool> {
    // classify the entry: fd-relative via the held parent fd, or — for the default-path
    // root only (`Lazy`) — by path stat, so a root the filter excludes never requires
    // read permission on its parent
    let (kind, size, handle) = match parent {
        DryRunDirSource::Opened(dir) => match dir.child(name).await {
            Ok(handle) => (handle.kind(), handle.meta().size(), Some(handle)),
            Err(e) => {
                tracing::error!("Failed reading metadata from src {src:?}: {e:#}");
                return Err(e.into());
            }
        },
        DryRunDirSource::Lazy(_) => {
            match common::walk::run_metadata_probed(
                common::Side::Source,
                common::MetadataOp::Stat,
                tokio::fs::symlink_metadata(src),
            )
            .await
            {
                Ok(md) => (common::walk::EntryKind::from_metadata(&md), md.len(), None),
                Err(e) => {
                    tracing::error!("Failed reading metadata from src {src:?}: {e:#}");
                    return Err(e.into());
                }
            }
        }
    };
    let is_dir = kind == common::walk::EntryKind::Dir;
    // apply filter - use should_include_root_item for root items
    // (anchored patterns match paths inside the source, not the source itself)
    let filter_result = if let Some(ref filter) = settings.filter {
        if is_root {
            let file_name = src.file_name().map_or(src, std::path::Path::new);
            filter.should_include_root_item(file_name, is_dir)
        } else {
            let relative_path = src.strip_prefix(source_root).unwrap_or(src);
            filter.should_include(relative_path, is_dir)
        }
    } else {
        common::filter::FilterResult::Included
    };
    let should_process = matches!(filter_result, common::filter::FilterResult::Included);
    let skip_reason = common::dry_run::format_skip_reason(&filter_result);
    // determine if we should report this entry based on dry-run mode
    let should_report = match dry_run_mode {
        common::config::DryRunMode::Brief => should_process,
        common::config::DryRunMode::All | common::config::DryRunMode::Explain => true,
    };
    // helper to format status for output
    let format_status = |process: bool, reason: &Option<String>| -> String {
        if process {
            "would copy".to_string()
        } else if matches!(dry_run_mode, common::config::DryRunMode::Explain) {
            format!("skip ({})", reason.as_deref().unwrap_or("filtered"))
        } else {
            "skip".to_string()
        }
    };
    // A default-path Lazy ROOT that will be COPIED (INCLUDED) opens its parent HERE — for every
    // kind (file/symlink/special/dir) — matching the real remote copy, which opens the source
    // parent to read the root. So an execute-only (0111) parent, or a nonexistent one, fails the
    // dry run identically (exit 1) instead of succeeding where the real copy would not. An EXCLUDED
    // root was never materialized, preserving the skip-without-parent-read behavior; nested entries
    // and the strict-mode root are already Opened. Held for the Dir arm's enumeration below.
    let opened_parent: Option<Arc<Dir>> = match parent {
        DryRunDirSource::Opened(dir) => Some(dir.clone()),
        DryRunDirSource::Lazy(parent_path) if should_process => Some(Arc::new(
            Dir::open_parent_dir(parent_path, common::Side::Source)
                .await
                .with_context(|| {
                    format!("cannot open parent directory of dry-run root {parent_path:?}")
                })?
                .into_tree(),
        )),
        DryRunDirSource::Lazy(_) => None,
    };
    match kind {
        common::walk::EntryKind::File => {
            if should_report {
                tracing::info!(
                    target: common::DRY_RUN_TARGET,
                    "{}: {:?} -> {:?} [file ({})]",
                    format_status(should_process, &skip_reason),
                    src,
                    dst,
                    bytesize::ByteSize(size)
                );
            }
            if should_process {
                if let Some(keep) = parent_keep_names.as_mut() {
                    keep.push(std::path::PathBuf::from(name));
                }
                summary.files_copied += 1;
                summary.bytes_copied += size;
            } else {
                summary.files_skipped += 1;
                progress().files_skipped.inc();
            }
            #[cfg(test)]
            maybe_run_dry_run_progress_hook().await;
            Ok(false)
        }
        common::walk::EntryKind::Symlink => {
            // target read inode-exact off the classified handle (read-side fidelity); the
            // default-path ROOT (`Lazy`, no handle) reads by path like the historical dry
            // run — the operand itself sits at the trusted boundary, and every nested
            // entry is read via the fd walk
            let target = match &handle {
                Some(handle) => handle
                    .read_symlink(common::Side::Source)
                    .await
                    .map(|(target, _meta)| target),
                None => {
                    common::walk::run_metadata_probed(
                        common::Side::Source,
                        common::MetadataOp::ReadLink,
                        tokio::fs::read_link(src), // rcp-toctou-allow: default-path dry-run ROOT only (Lazy operand at the trusted boundary); nested entries read inode-exact via the fd walk
                    )
                    .await
                }
            };
            let target = match target {
                Ok(target) => target,
                Err(e) => {
                    tracing::error!("Failed reading symlink {src:?}: {e:#}");
                    return Err(e.into());
                }
            };
            if should_report {
                tracing::info!(
                    target: common::DRY_RUN_TARGET,
                    "{}: {:?} -> {:?} [symlink -> {:?}]",
                    format_status(should_process, &skip_reason),
                    src,
                    dst,
                    target
                );
            }
            if should_process {
                if let Some(keep) = parent_keep_names.as_mut() {
                    keep.push(std::path::PathBuf::from(name));
                }
                summary.symlinks_created += 1;
            } else {
                summary.symlinks_skipped += 1;
                progress().symlinks_skipped.inc();
            }
            Ok(false)
        }
        common::walk::EntryKind::Special => {
            if !should_process {
                // filtered out by include/exclude - count as files_skipped (matching local copy)
                summary.files_skipped += 1;
                progress().files_skipped.inc();
            } else if settings.skip_specials {
                if let Some(keep) = parent_keep_names.as_mut() {
                    keep.push(std::path::PathBuf::from(name));
                }
                if should_report {
                    tracing::info!(
                        target: common::DRY_RUN_TARGET,
                        "skip (special file): {:?} -> {:?}",
                        src,
                        dst
                    );
                }
                summary.specials_skipped += 1;
                progress().specials_skipped.inc();
            } else {
                // without --skip-specials, real copy would error on this file type — so the dry
                // run must too. The parent traversal decides whether to continue with siblings.
                let err =
                    anyhow::anyhow!("dry-run: {src:?} -> {dst:?} unsupported (special) file type");
                tracing::error!("{:#}", &err);
                return Err(err);
            }
            Ok(false)
        }
        common::walk::EntryKind::Dir => {
            // only symlink target reads need the classification handle after dispatch
            drop(handle);
            if should_report {
                tracing::info!(
                    target: common::DRY_RUN_TARGET,
                    "{}: {:?} -> {:?} [dir]",
                    format_status(should_process, &skip_reason),
                    src,
                    dst
                );
            }
            // if filtered out, check whether to stop or still traverse
            if !should_process {
                match &filter_result {
                    // explicitly excluded by pattern - never traverse (excludes are absolute)
                    common::filter::FilterResult::ExcludedByPattern(_) => {
                        summary.directories_skipped += 1;
                        progress().directories_skipped.inc();
                        return Ok(false);
                    }
                    // no include pattern matched - traverse only if could contain matches
                    common::filter::FilterResult::ExcludedByDefault => {
                        if let Some(ref filter) = settings.filter {
                            let relative_path = if is_root {
                                src.file_name().map_or(src, std::path::Path::new)
                            } else {
                                src.strip_prefix(source_root).unwrap_or(src)
                            };
                            let mut should_traverse = false;
                            for pattern in &filter.includes {
                                if filter.could_contain_matches(relative_path, pattern) {
                                    should_traverse = true;
                                    break;
                                }
                            }
                            if !should_traverse {
                                summary.directories_skipped += 1;
                                progress().directories_skipped.inc();
                                return Ok(false);
                            }
                            // will traverse looking for matches - defer created/skipped decision
                        } else {
                            summary.directories_skipped += 1;
                            progress().directories_skipped.inc();
                            return Ok(false);
                        }
                    }
                    // included - will be processed, continue to recurse
                    common::filter::FilterResult::Included => {}
                }
            }
            // traversed directories (included or searched for include matches) belong in the
            // parent's keep-set, matching normal mode and local copy.
            if !is_root && let Some(keep) = parent_keep_names.as_mut() {
                keep.push(std::path::PathBuf::from(name));
            }
            // save current counts before recursing to detect if anything was added
            let before_files = summary.files_copied;
            let before_symlinks = summary.symlinks_created;
            let before_dirs = summary.directories_created;
            if should_process {
                summary.directories_created += 1;
            }
            // open the directory through the held parent fd (O_NOFOLLOW) and enumerate it
            // via its own fd — a swapped-in symlink fails closed here, never redirects. An
            // INCLUDED root and every Opened source already hold the parent fd
            // (`opened_parent`); a traversed-but-excluded Lazy dir opens its parent here (it is
            // being traversed to look for matches, so parent read is needed, matching the real
            // copy).
            let dir = match &opened_parent {
                Some(parent_dir) => parent_dir.open_dir(name).await,
                None => match parent {
                    DryRunDirSource::Lazy(parent_path) => {
                        match Dir::open_parent_dir(parent_path, common::Side::Source).await {
                            Ok(trusted) => trusted.into_tree().open_dir(name).await,
                            Err(e) => Err(e),
                        }
                    }
                    // Opened always populates opened_parent above; unreachable
                    DryRunDirSource::Opened(_) => unreachable!("Opened sets opened_parent"),
                },
            };
            let dir = match dir {
                Ok(dir) => Arc::new(dir),
                Err(error) => {
                    let error: anyhow::Error = error.into();
                    tracing::error!("Cannot enumerate directory {src:?}: {error:#}");
                    return Err(error);
                }
            };
            let mut cursor = match dir.entries().await {
                Ok(cursor) => cursor,
                Err(error) => {
                    let error: anyhow::Error = error.into();
                    tracing::error!("Cannot enumerate directory {src:?}: {error:#}");
                    return Err(error);
                }
            };
            // emit Begin only once the directory and cursor are open, so an open failure simply
            // returns Err to the parent (marking the parent non-prunable) without leaving an
            // unmatched Begin on the destination stack.
            if let Some(stream) = delete_stream {
                stream
                    .lock()
                    .await
                    .send_control_message(&remote::protocol::SourceMessage::DryRunDeleteDirBegin {
                        dst: dst.to_path_buf(),
                        is_root,
                    })
                    .await
                    .context(DryRunControlSendError)?;
            }
            let dir_source = DryRunDirSource::Opened(dir);
            let mut dir_keep_names: Vec<std::path::PathBuf> = Vec::new();
            let mut dir_had_error = false;
            loop {
                let batch = match cursor
                    .next_batch(std::num::NonZeroUsize::new(64).unwrap())
                    .await
                {
                    Ok(batch) => batch,
                    Err(error) => {
                        let error: anyhow::Error = error.into();
                        tracing::error!("Cannot enumerate directory {src:?}: {error:#}");
                        dir_had_error = true;
                        if settings.fail_early {
                            return Err(error);
                        }
                        errors.push(error);
                        break;
                    }
                };
                if batch.is_empty() {
                    break;
                }
                for entry in batch {
                    let entry_src = src.join(&entry.name);
                    let entry_dst = dst.join(&entry.name);
                    match dry_run_traverse_fd(
                        settings,
                        &dir_source,
                        &entry.name,
                        &entry_src,
                        &entry_dst,
                        source_root,
                        false,
                        dry_run_mode,
                        summary,
                        errors,
                        delete_stream,
                        delete_stream.is_some().then_some(&mut dir_keep_names),
                    )
                    .await
                    {
                        Ok(child_had_error) => {
                            dir_had_error |= child_had_error;
                        }
                        Err(error) => {
                            if error
                                .chain()
                                .any(<dyn std::error::Error>::is::<DryRunControlSendError>)
                            {
                                return Err(error);
                            }
                            tracing::error!("Failed to traverse {entry_src:?}: {error:#}");
                            dir_had_error = true;
                            if settings.fail_early {
                                return Err(error);
                            }
                            errors.push(error);
                        }
                    }
                }
            }
            drop(cursor);
            drop(dir_source);
            if let Some(stream) = delete_stream {
                let mut guard = stream.lock().await;
                if !dir_had_error && !dir_keep_names.is_empty() {
                    for chunk in remote::protocol::chunk_keep_names(
                        dir_keep_names,
                        remote::protocol::MANIFEST_CHUNK_BYTE_BUDGET,
                    ) {
                        guard
                            .send_batch_message(
                                &remote::protocol::SourceMessage::DryRunDeleteKeepNames {
                                    dst: dst.to_path_buf(),
                                    names: chunk,
                                },
                            )
                            .await
                            .context(DryRunControlSendError)?;
                    }
                }
                guard
                    .send_control_message(&remote::protocol::SourceMessage::DryRunDeleteDirEnd {
                        dst: dst.to_path_buf(),
                        delete_authorized: !dir_had_error,
                    })
                    .await
                    .context(DryRunControlSendError)?;
            }
            // after recursing, check if anything was added inside this directory.
            // if nothing was added AND this directory doesn't directly match an include pattern,
            // we should not count it (it was only traversed to look for potential matches).
            // the root directory is never uncounted — it's the user-specified source.
            if !is_root {
                let child_content_added = summary.files_copied > before_files
                    || summary.symlinks_created > before_symlinks
                    || summary.directories_created > before_dirs + usize::from(should_process);
                if should_process {
                    // directly matched directory: un-count if nothing was added and not
                    // directly matched by an include pattern
                    if !child_content_added && let Some(filter) = &settings.filter {
                        let relative_path = src.strip_prefix(source_root).unwrap_or(src);
                        if !filter.directly_matches_include(relative_path, true) {
                            summary.directories_created -= 1;
                        }
                    }
                } else {
                    // traversed-only directory: promote to created if descendants matched,
                    // otherwise count as skipped
                    if child_content_added {
                        summary.directories_created += 1;
                    } else {
                        summary.directories_skipped += 1;
                        progress().directories_skipped.inc();
                    }
                }
            }
            Ok(dir_had_error)
        }
    }
}

#[cfg(test)]
type DryRunProgressHook =
    Box<dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync>;

#[cfg(test)]
tokio::task_local! {
    static DRY_RUN_PROGRESS_HOOK: DryRunProgressHook;
}

#[cfg(test)]
async fn maybe_run_dry_run_progress_hook() {
    let fut = DRY_RUN_PROGRESS_HOOK.try_with(|hook| hook()).ok();
    if let Some(fut) = fut {
        fut.await;
    }
}

/// Handle a dry-run connection: traverse, log entries, and complete without transferring data.
/// Destination completes after receiving the empty discovery marker.
#[expect(
    clippy::too_many_arguments,
    reason = "handles authenticated dry-run session with settings, paths, TLS acceptor, and peer-connection flag"
)]
async fn handle_dry_run_connection(
    stream: remote::transport::BoxedTransportStream,
    settings: &common::copy::Settings,
    src: &std::path::Path,
    dst: &std::path::Path,
    dry_run_mode: common::config::DryRunMode,
    control_acceptor: &remote::tls::ControlStreamAcceptor,
    conn_timeout_sec: u64,
    peer_connected: &std::sync::atomic::AtomicBool,
) -> anyhow::Result<(String, common::copy::Summary)> {
    enum DryRunTraversalOutcome {
        Completed(anyhow::Result<()>),
        PeerLost(anyhow::Error),
    }
    tracing::info!("Handling dry-run connection");
    // authenticate control stream; the handshake is bounded like every other (a peer that
    // establishes TCP then stalls would otherwise hang this connection indefinitely)
    let (control_send_stream, mut control_recv_stream, resolved) =
        remote::tls::accept_control_bounded(
            control_acceptor,
            stream,
            std::time::Duration::from_secs(conn_timeout_sec),
            "dry-run control",
        )
        .await?;
    tracing::info!(
        "Source dry-run control stream authenticated ({})",
        resolved.description()
    );
    peer_connected.store(true, std::sync::atomic::Ordering::Release);
    let control_send_stream: remote::streams::BoxedSharedSendStream =
        std::sync::Arc::new(tokio::sync::Mutex::new(control_send_stream));
    // announce active dry-run readiness before traversing so a plaintext (--no-encryption)
    // destination marks `peer_connected = true` immediately and distinguishes an active preview
    // from an SSH forward denied before reaching source.
    {
        let mut stream = control_send_stream.lock().await;
        stream
            .send_control_message(&remote::protocol::SourceMessage::DryRunReady)
            .await
            .context("failed to send dry-run readiness to destination")?;
    }
    // traverse and log dry-run entries (output goes via tracing). The default path uses the
    // fd-relative walker — the same hardened shape as the real copy, so a concurrent swap
    // cannot make the dry run report content from outside the source tree, and under strict
    // operand resolution a symlinked operand prefix fails closed at the parent open. `-L`
    // keeps the path-based reporter (follows symlinks by request; documented not hardened).
    // monitor `control_recv_stream` concurrently so a dropped tunnel or failed destination stops
    // a slow dry-run preview promptly instead of walking the entire tree first.
    let mut summary = common::copy::Summary::default();
    let errors = common::error_collector::ErrorCollector::default();
    let outcome = {
        let traversal = async {
            if settings.dereference {
                anyhow::ensure!(
                    settings.delete.is_none(),
                    "--delete cannot be combined with --dereference"
                );
                dry_run_traverse(
                    settings,
                    src,
                    dst,
                    src,
                    true,
                    dry_run_mode,
                    &mut summary,
                    &errors,
                )
                .await?;
            } else {
                let operand = common::walk::split_root_operand(src).await?;
                let display = operand.display.clone();
                // strict operand resolution: open the parent EAGERLY (openat2 RESOLVE_NO_SYMLINKS)
                // so a symlinked operand prefix fails closed before anything is reported. On the
                // default path the parent is opened lazily — only if the walk proceeds past the
                // root filter — so an excluded root under an execute-only (0111) parent skips
                // cleanly, matching the local copy's root-filter behavior (see DryRunDirSource).
                let parent = if common::safedir::strict_operand_resolution() {
                    let parent = Dir::open_parent_dir(&operand.parent, common::Side::Source)
                        .await
                        .with_context(|| {
                            format!("cannot open parent directory of dry-run source {src:?}")
                        })?
                        .into_tree();
                    DryRunDirSource::Opened(Arc::new(parent))
                } else {
                    DryRunDirSource::Lazy(operand.parent.clone())
                };
                let delete_stream = settings.delete.is_some().then_some(&control_send_stream);
                let _had_error = dry_run_traverse_fd(
                    settings,
                    &parent,
                    &operand.name,
                    &display,
                    dst,
                    &display,
                    true,
                    dry_run_mode,
                    &mut summary,
                    &errors,
                    delete_stream,
                    None,
                )
                .await?;
            }
            anyhow::Ok(())
        };
        let peer_watch = async {
            loop {
                match control_recv_stream
                    .recv_object::<remote::protocol::DestinationMessage>()
                    .await
                {
                    Ok(None) => {
                        return anyhow::anyhow!(
                            "destination closed control connection during dry run"
                        );
                    }
                    Err(error) => {
                        return error
                            .context("control connection to destination failed during dry run");
                    }
                    Ok(Some(remote::protocol::DestinationMessage::DestinationDone)) => {
                        return anyhow::anyhow!(
                            "destination ended dry run prematurely before DiscoveryComplete"
                        );
                    }
                    Ok(Some(other)) => {
                        tracing::debug!("Ignoring message during dry-run traversal: {:?}", other);
                    }
                }
            }
        };
        tokio::select! {
            biased;
            peer_err = peer_watch => DryRunTraversalOutcome::PeerLost(peer_err),
            result = traversal => DryRunTraversalOutcome::Completed(result),
        }
    };
    match outcome {
        DryRunTraversalOutcome::PeerLost(source) => {
            // drop the send stream without awaiting TLS shutdown on a dead peer
            return Err(common::copy::Error { source, summary }.into());
        }
        DryRunTraversalOutcome::Completed(Err(source)) => {
            if settings.fail_early
                || source
                    .chain()
                    .any(<dyn std::error::Error>::is::<DryRunControlSendError>)
            {
                return Err(common::copy::Error { source, summary }.into());
            }
            errors.push(source);
        }
        DryRunTraversalOutcome::Completed(Ok(())) => {}
    }
    // tell destination we're done with directory structure (nothing was sent in dry-run)
    {
        let mut stream = control_send_stream.lock().await;
        stream
            .send_control_message(&remote::protocol::SourceMessage::DiscoveryComplete {
                has_root_item: false,
            })
            .await?;
    }
    tracing::info!("Sent DiscoveryComplete, waiting for DestinationDone");
    // wait for destination to acknowledge it's done
    loop {
        match control_recv_stream
            .recv_object::<remote::protocol::DestinationMessage>()
            .await?
        {
            Some(remote::protocol::DestinationMessage::DestinationDone) => {
                tracing::info!("Received DestinationDone");
                break;
            }
            Some(other) => {
                tracing::debug!("Ignoring message during dry-run: {:?}", other);
            }
            None => {
                anyhow::bail!("destination closed control before DestinationDone during dry run");
            }
        }
    }
    // close streams
    let _ = control_send_stream.lock().await.close().await;
    tracing::info!("Dry-run complete");
    // log source-side dry-run summary (master prints the full merged summary when --summary is set)
    tracing::info!(
        "Summary: {} files ({} bytes), {} directories, {} symlinks would be copied",
        summary.files_copied,
        summary.bytes_copied,
        summary.directories_created,
        summary.symlinks_created
    );
    // complete the empty discovery handshake before reporting collected traversal failures so
    // the idle destination can finish normally rather than observing a truncated session
    match errors.into_error() {
        Some(source) => Err(common::copy::Error { source, summary }.into()),
        None => Ok(("dry-run complete".to_string(), summary)),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "public source entrypoint mirroring daemon session configuration fields"
)]
pub async fn run_source(
    master_control: &remote::stdio::DaemonControlSender,
    src: &std::path::Path,
    dst: &std::path::Path,
    settings: &common::copy::Settings,
    // what extended per-entry metadata (ACLs) the master wants read; all-false means this source
    // issues no xattr syscall at all.
    capture: ExtendedMetadataCapture,
    tcp_config: &remote::TcpConfig,
    concurrency: remote::ResolvedRemoteConcurrency,
    admission: common::EndpointAdmission,
    files_source: common::FilesInFlightSource,
    bind_ip: Option<&str>,
    accept_timeout: std::time::Duration,
    cert_key: Option<&remote::tls::CertifiedKey>,
    peer_auth: &remote::protocol::PeerAuth,
    peer_connected: &std::sync::atomic::AtomicBool,
) -> anyhow::Result<(String, common::copy::Summary)> {
    // box the forwarding call so debug callers do not pay two nested copies of the source
    // state machine on the stack
    Box::pin(run_source_with_transport(
        master_control,
        src,
        dst,
        settings,
        capture,
        tcp_config,
        concurrency,
        admission,
        files_source,
        bind_ip,
        accept_timeout,
        cert_key,
        peer_auth,
        peer_connected,
        remote::transport::tcp(),
    ))
    .await
}

#[instrument(name = "run_source", skip(master_control, cert_key, transport))]
#[expect(
    clippy::too_many_arguments,
    reason = "transport-parameterized source entrypoint mirroring daemon session configuration fields"
)]
pub async fn run_source_with_transport(
    master_control: &remote::stdio::DaemonControlSender,
    src: &std::path::Path,
    dst: &std::path::Path,
    settings: &common::copy::Settings,
    capture: ExtendedMetadataCapture,
    tcp_config: &remote::TcpConfig,
    concurrency: remote::ResolvedRemoteConcurrency,
    admission: common::EndpointAdmission,
    files_source: common::FilesInFlightSource,
    bind_ip: Option<&str>,
    accept_timeout: std::time::Duration,
    cert_key: Option<&remote::tls::CertifiedKey>,
    peer_auth: &remote::protocol::PeerAuth,
    peer_connected: &std::sync::atomic::AtomicBool,
    transport: Arc<dyn remote::transport::Transport>,
) -> anyhow::Result<(String, common::copy::Summary)> {
    anyhow::ensure!(
        !(settings.dereference && settings.delete.is_some()),
        "--delete cannot be combined with --dereference"
    );
    let control_acceptor = remote::tls::ControlStreamAcceptor::from_peer_auth(cert_key, peer_auth)?;
    tracing::info!("Source stream security: {}", control_acceptor.description());
    // create listeners for control and data connections
    let control_listener = transport.bind_control(tcp_config, bind_ip).await?;
    let data_listener = transport.bind_data(tcp_config, bind_ip).await?;
    let control_addr = control_listener.advertised_addr(bind_ip)?;
    let data_addr = data_listener.advertised_addr(bind_ip)?;
    let tunnel_target_ip = control_listener.tunnel_target_ip()?;
    tracing::info!(
        "Source TCP listeners: control={}, data={}, tunnel_target_ip={}",
        control_addr,
        data_addr,
        tunnel_target_ip
    );
    let (peer_identity, ssh_node_endpoint) = remote::protocol::PeerIdentity::current();
    let master_hello = remote::protocol::SourceMasterHello {
        control_addr,
        data_addr,
        tunnel_target_ip,
        server_name: remote::get_random_server_name(),
        peer_identity,
        ssh_node_endpoint,
    };
    tracing::info!("Sending master hello: {:?}", master_hello);
    master_control.send_source_hello(master_hello).await?;
    tracing::info!("Waiting for connection from destination");
    // wait for destination to connect with a timeout
    let error_collector = std::sync::Arc::new(common::error_collector::ErrorCollector::default());
    // the transport applies Control socket options before returning, so the dry-run path below
    // gets the same configuration as the normal one
    match tokio::time::timeout(accept_timeout, control_listener.accept_control(tcp_config)).await {
        Ok(Ok((stream, addr))) => {
            tracing::info!("Destination control connection from {}", addr);
            // in dry-run mode, do simplified flow: traverse, log, and tell destination we're done
            if let Some(dry_run_mode) = settings.dry_run {
                return handle_dry_run_connection(
                    stream,
                    settings,
                    src,
                    dst,
                    dry_run_mode,
                    &control_acceptor,
                    tcp_config.conn_timeout_sec,
                    peer_connected,
                )
                .await;
            }
            // normal flow
            handle_connection(
                stream,
                data_listener,
                settings,
                capture,
                src,
                dst,
                tcp_config,
                concurrency,
                admission,
                files_source,
                error_collector.clone(),
                &control_acceptor,
                peer_connected,
            )
            .await?;
        }
        Ok(Err(e)) => {
            tracing::error!("Failed to accept control connection: {:#}", e);
            return Err(e.into());
        }
        Err(_) => {
            tracing::error!(
                "Timed out waiting for destination to connect after {:?}. \
                This usually means the destination cannot reach the source. \
                Check network connectivity and firewall rules.",
                accept_timeout
            );
            return Err(anyhow::anyhow!(
                "Timed out waiting for destination to connect after {accept_timeout:?}"
            ));
        }
    }
    tracing::info!("Source is done");
    // destination is authoritative for copy/unchanged/removed counts, but
    // skip counts are source-side only (destination never encounters skipped items)
    let prog = progress();
    let summary = common::copy::Summary {
        files_skipped: prog.files_skipped.get() as usize,
        symlinks_skipped: prog.symlinks_skipped.get() as usize,
        directories_skipped: prog.directories_skipped.get() as usize,
        specials_skipped: prog.specials_skipped.get() as usize,
        ..Default::default()
    };
    match error_collector.take_error() {
        Some(err) => Err(common::copy::Error {
            source: err,
            summary,
        }
        .into()),
        None => Ok(("source OK".to_string(), summary)),
    }
}
