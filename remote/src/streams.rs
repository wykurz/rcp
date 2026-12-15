//! Framed streams between the two daemons, and the transfer of file payloads over them.
//!
//! A [`SendStream`] and a [`RecvStream`] carry length-delimited messages. A file travels as one
//! such message, its header, followed by its payload in the encoding named by
//! [`crate::protocol::FilePayloadMode`]: either [`crate::protocol::FilePayloadMode::Raw`] (exactly
//! `size` raw bytes) or [`crate::protocol::FilePayloadMode::SparseExtents`] (a self-delimited
//! sequence of 16-byte little-endian `(offset, len)` extent records followed by `len` raw bytes,
//! terminated by `(0, 0)`). A connection therefore carries many files one after another, and it
//! stays usable only while both sides agree where the next header begins.
//!
//! Each stream keeps one initialized buffer between files: the sender the buffer it reads a file
//! into ([`SendStream::send_message_with_file`] / [`SendStream::send_message_with_sparse_file`]),
//! the receiver the scratch in which it collects a chunk before writing it
//! ([`RecvStream::copy_exact_to_blocking_writer`] /
//! [`RecvStream::copy_sparse_extents_to_blocking_file`]). A buffer is as large as the chunk of the
//! file that needed it ([`file_buffer_size`]) and is kept only up to the stream's retention limit;
//! all-hole sparse files allocate no payload buffer. A larger chunk gets storage of its own for
//! that file. Keeping the buffer saves an allocation and its initialization per file. Under the
//! allocator that static builds had before mimalloc, that was most of a daemon's CPU time for
//! files of 1 MB.
//!
//! File I/O runs as blocking jobs that take the file and the buffer and hand both back, so there is
//! one copy of the payload on each side and no buffering in between.
//!
//! When a session configures `--remote-bandwidth-limit`, source data connections share one
//! [`throttle::BandwidthLimiter`] attached via [`SendStream::with_bandwidth_limiter`]. Enabled
//! streams slice large payload writes into smooth pacing chunks and account for serialized data
//! headers and transmitted sparse extents without charging skipped holes; when `None` (default and
//! all control streams), writes take the direct unthrottled path with no slicing or locking.

use anyhow::Context as _;
use bytes::Buf;
use futures::SinkExt;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tracing::instrument;

/// Fixed byte length of each `(offset: u64, len: u64)` little-endian sparse extent header and of
/// the `(0, 0)` end-of-payload terminator.
pub const SPARSE_EXTENT_HEADER_LEN: usize = 16;

/// Initial read plan for [`SendStream::send_message_with_sparse_file`], decided from the source
/// descriptor before emitting the [`crate::protocol::File`] header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SparseReadPlan {
    /// Entire `[0, size)` is a hole: emit no data extents, verify file length, and send `(0, 0)`.
    HoleOnly,
    /// Read `current` first and continue discovering subsequent extents via `SEEK_DATA`/`SEEK_HOLE`.
    Extents { current: std::ops::Range<u64> },
    /// `SEEK_DATA`/`SEEK_HOLE` is unavailable; read `[0, size)` sequentially.
    Dense,
}

/// Whether [`SendStream::send_message_with_sparse_file`] scans read chunks for all-zero blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SparseZeroScan {
    /// Forward extents discovered by `SEEK_DATA`/`SEEK_HOLE` without scanning data bytes.
    Disabled,
    /// Scan read data in blocks of this configured granularity and omit all-zero runs (implements
    /// `--sparse=always`).
    Blocks(common::copy_data::SparseZeroBlockSize),
}

enum SparseReadState {
    HoleOnly,
    Extents {
        current: std::ops::Range<u64>,
        pos: u64,
    },
    Dense {
        pos: u64,
    },
}

enum SparseReadStep {
    Chunk {
        offset: u64,
        len: usize,
        next: Option<(std::fs::File, SparseReadState)>,
    },
    Done,
}

enum WireSparseExtent {
    End,
    Data { offset: u64, len: u64 },
}

async fn drop_on_blocking<T: Send + 'static>(admission: &throttle::OpenFileGuard, value: T) {
    let _ = common::safedir::run_fd_admitted_blocking_with(admission, move || {
        drop(value);
        Ok(())
    })
    .await;
}

/// Write `first` followed immediately by `second`, coalescing into one vectored write when
/// supported by the underlying writer.
async fn write_all_pair<W: AsyncWrite + Unpin>(
    writer: &mut W,
    first: &[u8],
    second: &[u8],
) -> std::io::Result<()> {
    let mut first_off = 0;
    let mut second_off = 0;
    while first_off < first.len() || second_off < second.len() {
        let written = if first_off < first.len() && second_off < second.len() {
            let bufs = [
                std::io::IoSlice::new(&first[first_off..]),
                std::io::IoSlice::new(&second[second_off..]),
            ];
            writer.write_vectored(&bufs).await?
        } else if first_off < first.len() {
            writer.write(&first[first_off..]).await?
        } else {
            writer.write(&second[second_off..]).await?
        };
        if written == 0 {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        let first_rem = first.len() - first_off;
        if written <= first_rem {
            first_off += written;
        } else {
            first_off = first.len();
            second_off += written - first_rem;
        }
    }
    Ok(())
}

async fn write_sparse_extent<W: AsyncWrite + Unpin>(
    writer: &mut W,
    offset: u64,
    data: &[u8],
) -> anyhow::Result<()> {
    debug_assert!(!data.is_empty());
    let mut header = [0u8; SPARSE_EXTENT_HEADER_LEN];
    header[..8].copy_from_slice(&offset.to_le_bytes());
    header[8..].copy_from_slice(&(data.len() as u64).to_le_bytes());
    write_all_pair(writer, &header, data)
        .await
        .context("failed to write sparse extent")?;
    Ok(())
}

/// Bound a transfer chunk by configuration, snapshot length, and representable byte lengths.
pub fn file_buffer_size(size: u64, configured: usize) -> usize {
    // clamp before narrowing; this is a representability bound, not an available-memory limit
    configured.min(size.min(isize::MAX as u64) as usize).max(1)
}

/// An ordinary destination write failed after the entire declared payload was consumed.
///
/// This error context marks a reusable frame boundary, not a successful file copy. Read errors,
/// truncated payloads, and blocking worker failures never carry this marker.
#[derive(Clone, Copy, Debug)]
pub struct PayloadConsumedOnWriteError;

impl std::fmt::Display for PayloadConsumedOnWriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("failed to write destination payload")
    }
}

/// Framed send stream for length-delimited messages.
///
/// Generic over the underlying writer type - works with TCP, TLS, or any AsyncWrite.
pub struct SendStream<W = OwnedWriteHalf> {
    framed: tokio_util::codec::FramedWrite<W, tokio_util::codec::LengthDelimitedCodec>,
    // initialized payload storage kept between files; its whole capacity fits the retention limit
    payload_buffer: Vec<u8>,
    payload_buffer_retention_limit: usize,
    // optional shared data-stream bandwidth pacer (None on control streams and unthrottled runs)
    bandwidth_limiter: Option<std::sync::Arc<throttle::BandwidthLimiter>>,
}

impl<W> std::fmt::Debug for SendStream<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // neither the writer nor the framing and payload buffers may expose payload bytes
        f.debug_struct("SendStream")
            .field("payload_buffer_len", &self.payload_buffer.len())
            .field(
                "payload_buffer_retention_limit",
                &self.payload_buffer_retention_limit,
            )
            .field("bandwidth_limited", &self.bandwidth_limiter.is_some())
            .finish_non_exhaustive()
    }
}

impl<W: AsyncWrite + Unpin> SendStream<W> {
    pub fn new(stream: W) -> Self {
        let framed = tokio_util::codec::FramedWrite::new(
            stream,
            tokio_util::codec::LengthDelimitedCodec::new(),
        );
        Self {
            framed,
            payload_buffer: Vec::new(),
            payload_buffer_retention_limit: 0,
            bandwidth_limiter: None,
        }
    }

    /// Attach an optional shared bandwidth limiter to pace wire writes on this stream.
    ///
    /// Intended for source data connections only; control streams should leave this unset so
    /// directory messages and liveness heartbeats are never throttled.
    pub fn with_bandwidth_limiter(
        mut self,
        limiter: Option<std::sync::Arc<throttle::BandwidthLimiter>>,
    ) -> Self {
        self.bandwidth_limiter = limiter;
        self
    }

    async fn write_raw_paced(&mut self, data: &[u8]) -> std::io::Result<()> {
        let Some(limiter) = self.bandwidth_limiter.as_ref() else {
            return self.framed.get_mut().write_all(data).await;
        };
        let pacing_chunk = limiter.pacing_chunk();
        for chunk in data.chunks(pacing_chunk) {
            limiter.acquire(chunk.len() as u64).await;
            self.framed.get_mut().write_all(chunk).await?;
        }
        Ok(())
    }

    async fn write_sparse_extent_paced(&mut self, offset: u64, data: &[u8]) -> anyhow::Result<()> {
        debug_assert!(!data.is_empty());
        let Some(limiter) = self.bandwidth_limiter.as_ref() else {
            return write_sparse_extent(self.framed.get_mut(), offset, data).await;
        };
        let mut header = [0u8; SPARSE_EXTENT_HEADER_LEN];
        header[..8].copy_from_slice(&offset.to_le_bytes());
        header[8..].copy_from_slice(&(data.len() as u64).to_le_bytes());
        let pacing_chunk = limiter.pacing_chunk();
        let first_len = data.len().min(pacing_chunk);
        limiter
            .acquire((SPARSE_EXTENT_HEADER_LEN + first_len) as u64)
            .await;
        write_all_pair(self.framed.get_mut(), &header, &data[..first_len])
            .await
            .context("failed to write sparse extent")?;
        for chunk in data[first_len..].chunks(pacing_chunk) {
            limiter.acquire(chunk.len() as u64).await;
            self.framed
                .get_mut()
                .write_all(chunk)
                .await
                .context("failed to write sparse extent")?;
        }
        Ok(())
    }

    /// Configure the largest initialized payload buffer this connection keeps between files.
    ///
    /// Retention is disabled until configured. Zero disables it; a file whose chunk exceeds the
    /// limit uses temporary storage without shrinking its reads. No storage is allocated here.
    pub fn with_payload_buffer_retention_limit(mut self, limit: usize) -> Self {
        self.payload_buffer_retention_limit = limit;
        if self.payload_buffer.capacity() > limit {
            self.payload_buffer = Vec::new();
        }
        self
    }

    /// Return the retention limit configured on this send stream.
    pub fn payload_buffer_retention_limit(&self) -> usize {
        self.payload_buffer_retention_limit
    }

    /// Return the maximum frame payload length accepted by the framing codec.
    pub(crate) fn max_frame_length(&self) -> usize {
        self.framed.encoder().max_frame_length()
    }

    /// Write and flush an already-serialized frame payload.
    pub(crate) async fn send_serialized_frame(
        &mut self,
        bytes: bytes::Bytes,
    ) -> anyhow::Result<()> {
        if let Some(limiter) = self.bandwidth_limiter.as_ref() {
            // LengthDelimitedCodec prepends a 4-byte length prefix to each frame
            limiter.acquire(bytes.len().saturating_add(4) as u64).await;
        }
        self.framed.send(bytes).await?;
        Ok(())
    }

    pub async fn send_batch_message<T: serde::Serialize>(&mut self, obj: &T) -> anyhow::Result<()> {
        let bytes = bitcode::serialize(obj).map_err(anyhow::Error::from)?;
        self.send_serialized_frame(bytes::Bytes::from(bytes)).await
    }

    pub async fn send_control_message<T: serde::Serialize>(
        &mut self,
        obj: &T,
    ) -> anyhow::Result<()> {
        // send_batch_message uses SinkExt::send, which already flushes the frame
        self.send_batch_message(obj).await
    }

    /// Sends individual control frames with a shared final flush.
    pub async fn send_control_messages<'a, T: serde::Serialize + 'a>(
        &mut self,
        objects: impl IntoIterator<Item = &'a T>,
    ) -> anyhow::Result<()> {
        for object in objects {
            let bytes = bitcode::serialize(object).map_err(anyhow::Error::from)?;
            self.framed.feed(bytes::Bytes::from(bytes)).await?;
        }
        SinkExt::<bytes::Bytes>::flush(&mut self.framed).await?;
        Ok(())
    }

    /// Send a header and at most its snapshot byte count from an owned source descriptor.
    ///
    /// After the header flush, one initialized payload allocation moves through admitted blocking
    /// reads, then stays borrowed until each network write finishes. That allocation is the
    /// connection's kept storage when the file's chunk fits the retention limit, and is kept for
    /// the next file; a larger chunk gets storage of its own, which is released with the file.
    /// Borrowing the caller's guard retains admission through this future; each read also retains
    /// admission for detached work. The caller must discard the stream on failure or a returned
    /// count below `size`; a failed or cancelled send keeps no storage.
    #[instrument(level = "trace", skip(self, obj, file, admission))]
    pub async fn send_message_with_file<T: serde::Serialize, R: std::io::Read + Send + 'static>(
        &mut self,
        obj: &T,
        mut file: R,
        size: u64,
        configured: usize,
        admission: &throttle::OpenFileGuard,
    ) -> anyhow::Result<u64> {
        self.send_batch_message(obj)
            .await
            .context("failed to send source header")?;
        let buffer_size = file_buffer_size(size, configured);
        let retain = size != 0 && buffer_size <= self.payload_buffer_retention_limit;
        let mut buffer = if size == 0 {
            Vec::new()
        } else if retain && self.payload_buffer.len() >= buffer_size {
            std::mem::take(&mut self.payload_buffer)
        } else {
            if retain {
                // release smaller kept storage before replacing it, so the two never coexist
                self.payload_buffer = Vec::new();
            }
            vec![0; buffer_size]
        };
        let mut sent = 0;
        loop {
            let remaining = size - sent;
            let read_size = remaining.min(buffer_size as u64) as usize;
            let (read_result, returned_file, returned_buffer) =
                common::safedir::run_fd_admitted_blocking_with(admission, move || {
                    let result = if read_size == 0 {
                        Ok(0)
                    } else {
                        loop {
                            match file.read(&mut buffer[..read_size]) {
                                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                                result => break result,
                            }
                        }
                    };
                    let file = match &result {
                        Ok(count) if *count > 0 && (*count as u64) < remaining => Some(file),
                        _ => {
                            // close may block on the source filesystem. finish it here on the
                            // last read, without an extra hand-off for nonempty files.
                            drop(file);
                            None
                        }
                    };
                    Ok((result, file, buffer))
                })
                .await
                .context("failed to read source payload")?;
            buffer = returned_buffer;
            #[cfg(test)]
            if read_size != 0 {
                owned_source_tests::record_buffer(&buffer);
            }
            let count = read_result.context("failed to read source payload")?;
            if count != 0 {
                self.write_raw_paced(&buffer[..count])
                    .await
                    .context("failed to write source payload")?;
                sent += count as u64;
            }
            let Some(next_file) = returned_file else {
                break;
            };
            file = next_file;
        }
        // copy_buf flushed on completion, including premature EOF and empty payloads. preserve
        // that ordering so a flush error precedes the caller's snapshot-length check.
        self.framed
            .get_mut()
            .flush()
            .await
            .context("failed to flush source payload")?;
        if retain {
            self.payload_buffer = buffer;
        }
        Ok(sent)
    }

    /// Send a header followed by a [`crate::protocol::FilePayloadMode::SparseExtents`] payload from
    /// an owned source descriptor.
    ///
    /// Extents are read in chunks bounded by `configured` on admitted blocking threads, emitting
    /// `(offset, len)` records only for data chunks (and omitting all-zero blocks when `zero_scan`
    /// is [`SparseZeroScan::Blocks`]). Before writing the `(0, 0)` terminator, the sender confirms
    /// the source was not truncated below `size` (including across trailing holes). All-hole files
    /// allocate no payload buffer. On error, the source descriptor is dropped on an admitted
    /// blocking thread. The caller must discard the stream on failure or cancellation.
    #[instrument(level = "trace", skip(self, obj, file, admission))]
    #[expect(
        clippy::too_many_arguments,
        reason = "header, owned fd, size, chunk bound, sparse plan, zero-scan mode, and admission guard are distinct per-file inputs"
    )]
    pub async fn send_message_with_sparse_file<T: serde::Serialize>(
        &mut self,
        obj: &T,
        mut file: std::fs::File,
        size: u64,
        configured: usize,
        plan: SparseReadPlan,
        zero_scan: SparseZeroScan,
        admission: &throttle::OpenFileGuard,
    ) -> anyhow::Result<()> {
        if size != 0
            && let SparseReadPlan::Extents { current } = &plan
            && (current.start >= current.end || current.end > size)
        {
            drop_on_blocking(admission, file).await;
            anyhow::bail!("invalid initial sparse extent {current:?} for declared size {size}");
        }
        if let Err(err) = self
            .send_batch_message(obj)
            .await
            .context("failed to send source header")
        {
            drop_on_blocking(admission, file).await;
            return Err(err);
        }
        let max_chunk = file_buffer_size(size, configured);
        let mut buffer = Vec::new();
        let mut state = if size == 0 {
            SparseReadState::HoleOnly
        } else {
            match plan {
                SparseReadPlan::HoleOnly => SparseReadState::HoleOnly,
                SparseReadPlan::Extents { current } => {
                    let pos = current.start;
                    SparseReadState::Extents { current, pos }
                }
                SparseReadPlan::Dense => SparseReadState::Dense { pos: 0 },
            }
        };
        loop {
            let wanted = match &state {
                SparseReadState::HoleOnly => 0,
                SparseReadState::Extents { current, pos } => {
                    file_buffer_size(current.end - *pos, max_chunk)
                }
                SparseReadState::Dense { pos } => file_buffer_size(size - *pos, max_chunk),
            };
            if wanted > buffer.len() {
                if wanted <= self.payload_buffer_retention_limit
                    && self.payload_buffer.len() >= wanted
                {
                    buffer = std::mem::take(&mut self.payload_buffer);
                } else if wanted <= self.payload_buffer_retention_limit {
                    // release smaller buffers before replacing so two never coexist
                    drop(buffer);
                    self.payload_buffer = Vec::new();
                    buffer = vec![0; wanted];
                } else {
                    if !buffer.is_empty()
                        && buffer.capacity() <= self.payload_buffer_retention_limit
                        && buffer.len() > self.payload_buffer.len()
                    {
                        self.payload_buffer = buffer;
                    } else {
                        drop(buffer);
                    }
                    buffer = vec![0; wanted];
                }
            }
            let (step_result, returned_buffer) =
                common::safedir::run_fd_admitted_blocking_with(admission, move || {
                    let result = match state {
                        SparseReadState::HoleOnly => {
                            let end_result = common::copy_data::seek_end(&file);
                            drop(file);
                            match end_result {
                                Ok(end) if end < size => Err(std::io::Error::new(
                                    std::io::ErrorKind::UnexpectedEof,
                                    format!(
                                        "source payload truncated to {end} bytes; header promised {size}"
                                    ),
                                )),
                                Ok(_) => Ok(SparseReadStep::Done),
                                Err(err) => Err(err),
                            }
                        }
                        SparseReadState::Extents { current, pos } => {
                            match common::copy_data::read_at_retry(&file, &mut buffer[..wanted], pos)
                            {
                                Ok(0) => {
                                    drop(file);
                                    Err(std::io::Error::new(
                                        std::io::ErrorKind::UnexpectedEof,
                                        format!(
                                            "source payload ended at offset {pos}; header promised {size}"
                                        ),
                                    ))
                                }
                                Ok(n) => {
                                    let next_pos = pos + n as u64;
                                    if next_pos == size {
                                        drop(file);
                                        Ok(SparseReadStep::Chunk {
                                            offset: pos,
                                            len: n,
                                            next: None,
                                        })
                                    } else if next_pos < current.end {
                                        Ok(SparseReadStep::Chunk {
                                            offset: pos,
                                            len: n,
                                            next: Some((
                                                file,
                                                SparseReadState::Extents {
                                                    current,
                                                    pos: next_pos,
                                                },
                                            )),
                                        })
                                    } else {
                                        match common::copy_data::next_sparse_extent(
                                            &file, next_pos, size,
                                        ) {
                                            Ok(common::copy_data::SparseExtent::Data(next_range)) => {
                                                let next_start = next_range.start;
                                                Ok(SparseReadStep::Chunk {
                                                    offset: pos,
                                                    len: n,
                                                    next: Some((
                                                        file,
                                                        SparseReadState::Extents {
                                                            current: next_range,
                                                            pos: next_start,
                                                        },
                                                    )),
                                                })
                                            }
                                            Ok(common::copy_data::SparseExtent::DenseRemainder) => {
                                                Ok(SparseReadStep::Chunk {
                                                    offset: pos,
                                                    len: n,
                                                    next: Some((
                                                        file,
                                                        SparseReadState::Dense { pos: next_pos },
                                                    )),
                                                })
                                            }
                                            Ok(common::copy_data::SparseExtent::End) => {
                                                let end_result =
                                                    common::copy_data::seek_end(&file);
                                                drop(file);
                                                match end_result {
                                                    Ok(end) if end < size => Err(std::io::Error::new(
                                                        std::io::ErrorKind::UnexpectedEof,
                                                        format!(
                                                            "source payload truncated to {end} bytes; header promised {size}"
                                                        ),
                                                    )),
                                                    Ok(_) => Ok(SparseReadStep::Chunk {
                                                        offset: pos,
                                                        len: n,
                                                        next: None,
                                                    }),
                                                    Err(err) => Err(err),
                                                }
                                            }
                                            Err(err) => {
                                                drop(file);
                                                Err(err)
                                            }
                                        }
                                    }
                                }
                                Err(err) => {
                                    drop(file);
                                    Err(err)
                                }
                            }
                        }
                        SparseReadState::Dense { pos } => {
                            match common::copy_data::read_at_retry(&file, &mut buffer[..wanted], pos)
                            {
                                Ok(0) => {
                                    drop(file);
                                    Err(std::io::Error::new(
                                        std::io::ErrorKind::UnexpectedEof,
                                        format!(
                                            "source payload ended at offset {pos}; header promised {size}"
                                        ),
                                    ))
                                }
                                Ok(n) => {
                                    let next_pos = pos + n as u64;
                                    let next = if next_pos == size {
                                        drop(file);
                                        None
                                    } else {
                                        Some((file, SparseReadState::Dense { pos: next_pos }))
                                    };
                                    Ok(SparseReadStep::Chunk {
                                        offset: pos,
                                        len: n,
                                        next,
                                    })
                                }
                                Err(err) => {
                                    drop(file);
                                    Err(err)
                                }
                            }
                        }
                    };
                    Ok((result, buffer))
                })
                .await
                .context("failed to read sparse source payload")?;
            buffer = returned_buffer;
            match step_result.context("failed to read sparse source payload")? {
                SparseReadStep::Done => break,
                SparseReadStep::Chunk { offset, len, next } => {
                    let write_result = match zero_scan {
                        SparseZeroScan::Disabled => {
                            self.write_sparse_extent_paced(offset, &buffer[..len]).await
                        }
                        SparseZeroScan::Blocks(block_size) => {
                            let mut res = Ok(());
                            for (run_offset, run_bytes) in common::copy_data::split_nonzero_runs(
                                offset,
                                &buffer[..len],
                                block_size,
                            ) {
                                if let Err(err) =
                                    self.write_sparse_extent_paced(run_offset, run_bytes).await
                                {
                                    res = Err(err);
                                    break;
                                }
                            }
                            res
                        }
                    };
                    if let Err(err) = write_result {
                        if let Some((next_file, _)) = next {
                            drop_on_blocking(admission, next_file).await;
                        }
                        return Err(err);
                    }
                    let Some((next_file, next_state)) = next else {
                        break;
                    };
                    file = next_file;
                    state = next_state;
                }
            }
        }
        let terminator = [0u8; SPARSE_EXTENT_HEADER_LEN];
        self.write_raw_paced(&terminator)
            .await
            .context("failed to write sparse extent terminator")?;
        self.framed
            .get_mut()
            .flush()
            .await
            .context("failed to flush sparse source payload")?;
        if !buffer.is_empty()
            && buffer.capacity() <= self.payload_buffer_retention_limit
            && buffer.len() >= self.payload_buffer.len()
        {
            self.payload_buffer = buffer;
        }
        Ok(())
    }

    pub async fn close(&mut self) -> anyhow::Result<()> {
        SinkExt::<bytes::Bytes>::close(&mut self.framed).await?;
        Ok(())
    }
}

pub type SharedSendStream<W = OwnedWriteHalf> = std::sync::Arc<tokio::sync::Mutex<SendStream<W>>>;

/// Type alias for boxed write stream (supports both TLS and plain TCP)
pub type BoxedWrite = Box<dyn AsyncWrite + Unpin + Send>;
/// Type alias for boxed read stream (supports both TLS and plain TCP)
pub type BoxedRead = Box<dyn AsyncRead + Unpin + Send>;
/// Send stream over boxed writer
pub type BoxedSendStream = SendStream<BoxedWrite>;
/// Recv stream over boxed reader
pub type BoxedRecvStream = RecvStream<BoxedRead>;
/// Shared send stream over boxed writer
pub type BoxedSharedSendStream = SharedSendStream<BoxedWrite>;

/// A complete, single-chunk payload in this reader's framing buffer.
pub struct BufferedFile<'a> {
    buffer: &'a mut bytes::BytesMut,
    len: usize,
}

impl std::fmt::Debug for BufferedFile<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // framing buffer may hold file payload bytes; expose only lengths
        f.debug_struct("BufferedFile")
            .field("len", &self.len)
            .field("buffered_len", &self.buffer.len())
            .finish_non_exhaustive()
    }
}

impl BufferedFile<'_> {
    /// Create the file and write the buffered bytes on the same admitted worker.
    ///
    /// An inner creation error leaves the payload available for draining or retry. An outer
    /// transfer error either marks an ordinary final write failure with [`PayloadConsumedOnWriteError`]
    /// or reports a worker failure that requires discarding the stream. Cancellation abandons
    /// the transfer. Only the current file's bytes leave the decoder.
    pub async fn create_at(
        self,
        parent: &common::safedir::Dir,
        name: &std::ffi::OsStr,
        admission: &throttle::OpenFileGuard,
    ) -> anyhow::Result<std::io::Result<std::fs::File>> {
        use std::io::Write as _;

        let payload = self.buffer.split_to(self.len);
        let create = parent.create_file_and_then(name, move |created| match created {
            Ok(mut file) => Ok(file.write_all(&payload).map(|()| file)),
            Err(error) => Err((error, payload)),
        });
        match common::safedir::with_fd_admission(admission.admission(), create)
            .await
            .context("blocking worker failed creating or writing destination file")?
        {
            Ok(written) => Ok(Ok(written.context(PayloadConsumedOnWriteError)?)),
            Err((error, mut payload)) => {
                // these are still adjacent halves of the same allocation
                payload.unsplit(std::mem::take(self.buffer));
                *self.buffer = payload;
                Ok(Err(error))
            }
        }
    }
}

/// Framed receive stream for length-delimited messages.
///
/// Generic over the underlying reader type - works with TCP, TLS, or any AsyncRead.
pub struct RecvStream<R = OwnedReadHalf> {
    framed: tokio_util::codec::FramedRead<R, tokio_util::codec::LengthDelimitedCodec>,
    // a boxed slice has no spare capacity: the retention bound covers the whole allocation
    copy_buffer: Box<[u8]>,
    copy_buffer_retention_limit: usize,
}

impl<R> std::fmt::Debug for RecvStream<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // neither the reader nor the framing and copy buffers may expose payload bytes
        f.debug_struct("RecvStream")
            .field("copy_buffer_len", &self.copy_buffer.len())
            .field(
                "copy_buffer_retention_limit",
                &self.copy_buffer_retention_limit,
            )
            .finish_non_exhaustive()
    }
}

impl<R: AsyncRead + Unpin> RecvStream<R> {
    pub fn new(stream: R) -> Self {
        let framed = tokio_util::codec::FramedRead::new(
            stream,
            tokio_util::codec::LengthDelimitedCodec::new(),
        );
        Self {
            framed,
            copy_buffer: Box::default(),
            copy_buffer_retention_limit: 0,
        }
    }

    /// Configure the maximum initialized copy scratch retained by this connection.
    ///
    /// Retention is disabled until configured. Zero disables it; chunks exceeding the limit
    /// use temporary storage without shrinking I/O requests. No storage is allocated here.
    pub fn with_copy_buffer_retention_limit(mut self, limit: usize) -> Self {
        self.copy_buffer_retention_limit = limit;
        if self.copy_buffer.len() > limit {
            self.copy_buffer = Box::default();
        }
        self
    }

    /// Return the retention limit configured on this receive stream.
    pub fn copy_buffer_retention_limit(&self) -> usize {
        self.copy_buffer_retention_limit
    }

    /// Borrow a whole nonempty file already in the decoder if it fits a single write.
    pub fn buffered_file(&mut self, size: u64, chunk: usize) -> Option<BufferedFile<'_>> {
        let len = usize::try_from(size).ok()?;
        let buffer = self.framed.read_buffer_mut();
        (len != 0 && len <= chunk && len <= buffer.len()).then_some(BufferedFile { buffer, len })
    }

    pub async fn recv_object<T: serde::de::DeserializeOwned>(
        &mut self,
    ) -> anyhow::Result<Option<T>> {
        if let Some(frame) = futures::StreamExt::next(&mut self.framed).await {
            let bytes = frame?;
            let obj = bitcode::deserialize(&bytes).map_err(anyhow::Error::from)?;
            Ok(Some(obj))
        } else {
            Ok(None)
        }
    }

    /// Copies exactly `size` bytes to a writer using a custom buffer size.
    ///
    /// Reads exactly the specified number of bytes, leaving the stream open for
    /// reading subsequent messages. Initialized scratch storage up to the configured
    /// retention limit is allocated lazily and reused by this connection. Larger chunks
    /// use temporary storage without reducing the requested buffer size.
    #[instrument(level = "trace", skip(self, writer))]
    pub async fn copy_exact_to_buffered<W: tokio::io::AsyncWrite + Unpin>(
        &mut self,
        writer: &mut W,
        size: u64,
        buffer_size: usize,
    ) -> anyhow::Result<u64> {
        if size == 0 {
            return Ok(0);
        }
        // first drain any buffered data from the framed reader
        let read_buffer = self.framed.read_buffer_mut();
        let buffered = (read_buffer.len() as u64).min(size);
        if buffered > 0 {
            writer.write_all(&read_buffer[..buffered as usize]).await?;
            read_buffer.advance(buffered as usize);
        }
        let remaining = size - buffered;
        if remaining == 0 {
            return Ok(size);
        }
        // read exactly `remaining` bytes from the underlying stream
        let data_stream = self.framed.get_mut();
        let mut limited = data_stream.take(remaining);
        let buffer_size = buffer_size.min(remaining.min(usize::MAX as u64) as usize);
        let mut temporary;
        let buf = if buffer_size <= self.copy_buffer_retention_limit {
            if self.copy_buffer.len() < buffer_size {
                self.copy_buffer = vec![0; buffer_size].into_boxed_slice();
            }
            &mut self.copy_buffer[..buffer_size]
        } else {
            // chunks above the configured retention limit use temporary storage
            temporary = vec![0; buffer_size];
            temporary.as_mut_slice()
        };
        let mut total_copied = buffered;
        loop {
            let bytes_to_read = (buf.len() as u64).min(size - total_copied) as usize;
            if bytes_to_read == 0 {
                break;
            }
            let n = limited.read(&mut buf[..bytes_to_read]).await?;
            if n == 0 {
                break;
            }
            writer.write_all(&buf[..n]).await?;
            total_copied += n as u64;
        }
        if total_copied != size {
            anyhow::bail!(
                "unexpected EOF: expected {} bytes, got {}",
                size,
                total_copied
            );
        }
        Ok(size)
    }

    /// Receive exactly `size` bytes into an owned blocking writer, one write per filled chunk.
    ///
    /// Reads accumulate in the scratch until a whole chunk, or the rest of the payload, is there.
    /// One admitted blocking job then takes the writer and the scratch, writes the chunk and
    /// returns both. Unlike [`Self::copy_exact_to_buffered`], short reads are not forwarded one by
    /// one: every blocking write is a handoff to another thread. Scratch is chosen as there: the
    /// connection's retained storage when the chunk fits the retention limit, temporary storage
    /// otherwise. Borrowing the caller's guard retains admission through this future; each write
    /// also retains admission for detached work.
    ///
    /// The writer comes back only when all `size` bytes were written. A failed or cancelled copy
    /// drops it and keeps no scratch. Only an ordinary final-chunk write error carries
    /// [`PayloadConsumedOnWriteError`], allowing the next frame to be read; other errors require
    /// discarding the stream. A chunk that never filled is not written.
    #[instrument(level = "trace", skip(self, writer, admission))]
    pub async fn copy_exact_to_blocking_writer<W: std::io::Write + Send + 'static>(
        &mut self,
        mut writer: W,
        size: u64,
        buffer_size: usize,
        admission: &throttle::OpenFileGuard,
    ) -> anyhow::Result<W> {
        if size == 0 {
            return Ok(writer);
        }
        let chunk = file_buffer_size(size, buffer_size);
        let retain = chunk <= self.copy_buffer_retention_limit;
        let mut scratch = if retain && self.copy_buffer.len() >= chunk {
            std::mem::take(&mut self.copy_buffer)
        } else {
            if retain {
                // release smaller kept storage before replacing it, so the two never coexist
                self.copy_buffer = Box::default();
            }
            vec![0; chunk].into_boxed_slice()
        };
        let mut copied = 0;
        while copied < size {
            let wanted = (size - copied).min(chunk as u64) as usize;
            // bytes that arrived with the header are in the framed reader: they come first
            let read_buffer = self.framed.read_buffer_mut();
            let mut filled = read_buffer.len().min(wanted);
            scratch[..filled].copy_from_slice(&read_buffer[..filled]);
            read_buffer.advance(filled);
            while filled < wanted {
                let read_result = self
                    .framed
                    .get_mut()
                    .read(&mut scratch[filled..wanted])
                    .await;
                let count = match read_result {
                    Ok(0) => {
                        let _ =
                            common::safedir::run_fd_admitted_blocking_with(admission, move || {
                                drop(writer);
                                Ok(())
                            })
                            .await;
                        anyhow::bail!(
                            "unexpected EOF: expected {} bytes, got {}",
                            size,
                            copied + filled as u64
                        );
                    }
                    Ok(count) => count,
                    Err(err) => {
                        let _ =
                            common::safedir::run_fd_admitted_blocking_with(admission, move || {
                                drop(writer);
                                Ok(())
                            })
                            .await;
                        return Err(err.into());
                    }
                };
                filled += count;
            }
            let (write_result, returned_scratch) =
                common::safedir::run_fd_admitted_blocking_with(admission, move || {
                    let result = writer.write_all(&scratch[..filled]).map(|()| writer);
                    Ok((result, scratch))
                })
                .await
                .context("failed to write destination payload")?;
            scratch = returned_scratch;
            writer = if copied + filled as u64 == size {
                write_result.context(PayloadConsumedOnWriteError)?
            } else {
                write_result.context("failed to write destination payload")?
            };
            copied += filled as u64;
        }
        if retain {
            self.copy_buffer = scratch;
        }
        Ok(writer)
    }

    async fn read_exact_bytes(&mut self, dst: &mut [u8]) -> std::io::Result<()> {
        let read_buffer = self.framed.read_buffer_mut();
        let mut filled = read_buffer.len().min(dst.len());
        dst[..filled].copy_from_slice(&read_buffer[..filled]);
        read_buffer.advance(filled);
        while filled < dst.len() {
            let count = self.framed.get_mut().read(&mut dst[filled..]).await?;
            if count == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "unexpected EOF: expected {} bytes, got {}",
                        dst.len(),
                        filled
                    ),
                ));
            }
            filled += count;
        }
        Ok(())
    }

    async fn recv_sparse_extent_header(
        &mut self,
        prev_end: u64,
        logical_size: u64,
    ) -> anyhow::Result<WireSparseExtent> {
        let mut header = [0u8; SPARSE_EXTENT_HEADER_LEN];
        self.read_exact_bytes(&mut header)
            .await
            .context("failed to read sparse extent header")?;
        let offset = u64::from_le_bytes(header[..8].try_into().expect("8-byte offset"));
        let len = u64::from_le_bytes(header[8..].try_into().expect("8-byte length"));
        if offset == 0 && len == 0 {
            return Ok(WireSparseExtent::End);
        }
        if len == 0 {
            anyhow::bail!("malformed sparse extent: zero length at non-zero offset {offset}");
        }
        if offset < prev_end {
            anyhow::bail!(
                "malformed sparse extent: offset {offset} overlaps previous end {prev_end}"
            );
        }
        let end = offset.checked_add(len).ok_or_else(|| {
            anyhow::anyhow!("malformed sparse extent: offset {offset} + len {len} overflows u64")
        })?;
        if end > logical_size {
            anyhow::bail!(
                "malformed sparse extent: extent [{offset}, {end}) exceeds declared size {logical_size}"
            );
        }
        Ok(WireSparseExtent::Data { offset, len })
    }

    /// Receive a [`crate::protocol::FilePayloadMode::SparseExtents`] payload into an owned blocking
    /// destination file using positioned writes, finishing with `ftruncate` to `logical_size` when
    /// the file ends in a hole.
    ///
    /// Extents must be strictly non-empty, monotonically non-overlapping, and contained within
    /// `logical_size`. All-hole files allocate no scratch buffer. On any mid-stream read,
    /// validation, or write failure, the file descriptor is dropped on an admitted blocking thread
    /// and the error does not carry [`PayloadConsumedOnWriteError`] (stream must be discarded).
    /// Only an ordinary post-terminator `ftruncate` failure carries [`PayloadConsumedOnWriteError`],
    /// leaving the stream at a clean frame boundary for the next file.
    #[instrument(level = "trace", skip(self, file, admission))]
    pub async fn copy_sparse_extents_to_blocking_file(
        &mut self,
        mut file: std::fs::File,
        logical_size: u64,
        buffer_size: usize,
        admission: &throttle::OpenFileGuard,
    ) -> anyhow::Result<std::fs::File> {
        let max_chunk = file_buffer_size(logical_size, buffer_size);
        let mut scratch: Box<[u8]> = Box::default();
        let mut prev_end: u64 = 0;
        loop {
            let extent = match self.recv_sparse_extent_header(prev_end, logical_size).await {
                Ok(extent) => extent,
                Err(err) => {
                    drop_on_blocking(admission, file).await;
                    return Err(err);
                }
            };
            let WireSparseExtent::Data { offset, len } = extent else {
                break;
            };
            prev_end = offset + len;
            let mut remaining = len;
            let mut write_offset = offset;
            while remaining > 0 {
                let wanted = remaining.min(max_chunk as u64) as usize;
                if scratch.len() < wanted {
                    if wanted <= self.copy_buffer_retention_limit
                        && self.copy_buffer.len() >= wanted
                    {
                        scratch = std::mem::take(&mut self.copy_buffer);
                    } else if wanted <= self.copy_buffer_retention_limit {
                        // release smaller buffers before replacing so two never coexist
                        drop(scratch);
                        self.copy_buffer = Box::default();
                        scratch = vec![0; wanted].into_boxed_slice();
                    } else {
                        if !scratch.is_empty()
                            && scratch.len() <= self.copy_buffer_retention_limit
                            && scratch.len() > self.copy_buffer.len()
                        {
                            self.copy_buffer = scratch;
                        } else {
                            drop(scratch);
                        }
                        scratch = vec![0; wanted].into_boxed_slice();
                    }
                }
                if let Err(err) = self.read_exact_bytes(&mut scratch[..wanted]).await {
                    drop_on_blocking(admission, file).await;
                    return Err(err).context("failed to read sparse extent payload");
                }
                let (write_result, returned_scratch) =
                    common::safedir::run_fd_admitted_blocking_with(admission, move || {
                        let result = common::copy_data::write_all_at(
                            &file,
                            write_offset,
                            &scratch[..wanted],
                        )
                        .map(|()| file);
                        Ok((result, scratch))
                    })
                    .await
                    .context("failed to write sparse destination payload")?;
                scratch = returned_scratch;
                // the (0, 0) terminator has not been read yet, so any write error leaves
                // unconsumed bytes on the wire and corrupts stream framing
                file = write_result.context("failed to write sparse destination payload")?;
                write_offset += wanted as u64;
                remaining -= wanted as u64;
            }
        }
        if prev_end != logical_size {
            let truncate_result =
                common::safedir::run_fd_admitted_blocking_with(admission, move || {
                    let result = common::copy_data::set_len_fd(&file, logical_size).map(|()| file);
                    Ok(result)
                })
                .await
                .context("failed to set sparse destination file length")?;
            // the (0, 0) terminator was already consumed, so an ordinary ftruncate error leaves
            // the stream at a clean boundary for the next file header
            file = truncate_result.context(PayloadConsumedOnWriteError)?;
        }
        if !scratch.is_empty()
            && scratch.len() <= self.copy_buffer_retention_limit
            && scratch.len() >= self.copy_buffer.len()
        {
            self.copy_buffer = scratch;
        }
        Ok(file)
    }

    /// Consume and discard a [`crate::protocol::FilePayloadMode::SparseExtents`] payload up to its
    /// `(0, 0)` terminator, validating extent framing along the way.
    #[instrument(level = "trace", skip(self))]
    pub async fn drain_sparse_extents(&mut self, logical_size: u64) -> anyhow::Result<()> {
        let mut prev_end: u64 = 0;
        let mut sink = tokio::io::sink();
        loop {
            let WireSparseExtent::Data { offset, len } = self
                .recv_sparse_extent_header(prev_end, logical_size)
                .await?
            else {
                return Ok(());
            };
            prev_end = offset + len;
            self.copy_exact_to_buffered(&mut sink, len, 8192).await?;
        }
    }

    pub async fn close(&mut self) {
        // for TCP, we just let the stream drop - no special cleanup needed
    }
}

#[cfg(test)]
mod bandwidth_tests;

#[cfg(test)]
mod coalescing_tests;

#[cfg(test)]
mod copy_buffer_tests;

#[cfg(test)]
mod file_copy_tests;

#[cfg(test)]
mod owned_source_tests;

#[cfg(test)]
mod sparse_tests;
