//! Wire-level TLA+ execution trace recorders for Turmoil protocol and 3-host session tests.
//!
//! When `RCP_TLA_TRACE_DIR` is set, tests write structured JSON traces that `rcp/spec/check.py`
//! validates step-by-step against `RemoteSession.tla` or `RemoteTransfer.tla` via TLC. When the
//! environment variable is unset, recording is lightweight in-memory and writes nothing to disk.
//!
//! Scope note: wire-only data tapping sees raw `File` frames and payload bytes, so it cannot
//! distinguish a destination-local recoverable write failure that drains the remaining payload from
//! a clean write; recoverable error traces therefore exercise wire-visible outcomes such as
//! `DirectorySkipped` and `FileSkipped`.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::FutureExt as _;
use remote::protocol::{
    DestinationMessage, DirectoryClass, DirectoryLimits, File, FilePayloadMode, SourceMessage,
};
use remote::streams::{RecvStream, SPARSE_EXTENT_HEADER_LEN};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

static NEXT_TRACE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Return the output directory when `RCP_TLA_TRACE_DIR` is configured.
pub fn trace_output_dir() -> Option<PathBuf> {
    std::env::var_os("RCP_TLA_TRACE_DIR")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Write a serialized TLA+ trace JSON payload atomically into `RCP_TLA_TRACE_DIR` if enabled.
pub fn write_trace_if_enabled(prefix: &str, scenario: &str, payload: &Value) {
    let Some(dir) = trace_output_dir() else {
        return;
    };
    std::fs::create_dir_all(&dir).unwrap_or_else(|err| {
        panic!(
            "failed creating RCP_TLA_TRACE_DIR {}: {err:#}",
            dir.display()
        )
    });
    let pid = std::process::id();
    let seq = NEXT_TRACE_SEQ.fetch_add(1, Ordering::Relaxed);
    let sanitized: String = scenario
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let final_path = dir.join(format!("{prefix}-{sanitized}-{pid}-{seq}.json"));
    let tmp_path = dir.join(format!(".{prefix}-{sanitized}-{pid}-{seq}.tmp"));
    let encoded = serde_json::to_string_pretty(payload).expect("serialize TLA+ trace JSON");
    std::fs::write(&tmp_path, encoded)
        .unwrap_or_else(|err| panic!("failed writing {}: {err:#}", tmp_path.display()));
    std::fs::rename(&tmp_path, &final_path).unwrap_or_else(|err| {
        panic!(
            "failed renaming {} -> {}: {err:#}",
            tmp_path.display(),
            final_path.display()
        )
    });
}

/// Incremental decoder for `remote::streams`' 4-byte big-endian length-delimited `bitcode` frames.
#[derive(Default)]
pub struct FrameDecoder {
    buf: Vec<u8>,
}

impl FrameDecoder {
    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn next_object<T: DeserializeOwned>(&mut self) -> anyhow::Result<Option<T>> {
        if self.buf.len() < 4 {
            return Ok(None);
        }
        let len = u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]) as usize;
        let total = 4usize
            .checked_add(len)
            .ok_or_else(|| anyhow::anyhow!("length-delimited frame overflow: {len}"))?;
        if self.buf.len() < total {
            return Ok(None);
        }
        let frame: Vec<u8> = self.buf.drain(..total).collect();
        let mut stream = RecvStream::new(std::io::Cursor::new(frame));
        stream
            .recv_object::<T>()
            .now_or_never()
            .expect("in-memory Cursor frame decode must complete synchronously")
    }
}

/// Incremental decoder for pooled `File` data streams (framed `File` header followed by either
/// `size` raw payload bytes for [`FilePayloadMode::Raw`] or `(offset, len)` sparse extent records
/// terminated by `(0, 0)` for [`FilePayloadMode::SparseExtents`], repeating for each file on the
/// connection).
#[derive(Default)]
pub struct DataStreamDecoder {
    buf: Vec<u8>,
    state: DataDecoderState,
}

#[derive(Default)]
enum DataDecoderState {
    #[default]
    Header,
    RawBody {
        dst: PathBuf,
        is_root: bool,
        remaining: u64,
    },
    SparseExtentHeader {
        dst: PathBuf,
        is_root: bool,
        logical_size: u64,
        prev_end: u64,
    },
    SparseExtentBody {
        dst: PathBuf,
        is_root: bool,
        logical_size: u64,
        prev_end: u64,
        remaining: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataWireEvent {
    FileHeader {
        dst: PathBuf,
        is_root: bool,
        payload_mode: FilePayloadMode,
    },
    FileComplete {
        dst: PathBuf,
        is_root: bool,
    },
    ShortData {
        dst: PathBuf,
        is_root: bool,
    },
}

impl DataStreamDecoder {
    pub fn push(&mut self, bytes: &[u8]) -> Vec<DataWireEvent> {
        self.buf.extend_from_slice(bytes);
        let mut events = Vec::new();
        loop {
            match &mut self.state {
                DataDecoderState::Header => {
                    if self.buf.len() < 4 {
                        break;
                    }
                    let len =
                        u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]])
                            as usize;
                    let total = 4usize
                        .checked_add(len)
                        .expect("length-delimited File header overflow");
                    if self.buf.len() < total {
                        break;
                    }
                    let frame: Vec<u8> = self.buf.drain(..total).collect();
                    let mut stream = RecvStream::new(std::io::Cursor::new(frame));
                    let file = stream
                        .recv_object::<File>()
                        .now_or_never()
                        .expect("in-memory File header decode is synchronous")
                        .unwrap_or_else(|err| panic!("wire tap File header decode failed: {err:#}"))
                        .expect("complete length-delimited File header must yield Some");
                    events.push(DataWireEvent::FileHeader {
                        dst: file.dst.clone(),
                        is_root: file.is_root,
                        payload_mode: file.payload_mode,
                    });
                    match file.payload_mode {
                        FilePayloadMode::Raw => {
                            if file.size == 0 {
                                events.push(DataWireEvent::FileComplete {
                                    dst: file.dst,
                                    is_root: file.is_root,
                                });
                            } else {
                                self.state = DataDecoderState::RawBody {
                                    dst: file.dst,
                                    is_root: file.is_root,
                                    remaining: file.size,
                                };
                            }
                        }
                        FilePayloadMode::SparseExtents => {
                            self.state = DataDecoderState::SparseExtentHeader {
                                dst: file.dst,
                                is_root: file.is_root,
                                logical_size: file.size,
                                prev_end: 0,
                            };
                        }
                    }
                }
                DataDecoderState::RawBody {
                    dst,
                    is_root,
                    remaining,
                } => {
                    let take = (*remaining).min(self.buf.len() as u64);
                    if take == 0 {
                        break;
                    }
                    self.buf.drain(..take as usize);
                    *remaining -= take;
                    if *remaining == 0 {
                        let dst = std::mem::take(dst);
                        let is_root = *is_root;
                        self.state = DataDecoderState::Header;
                        events.push(DataWireEvent::FileComplete { dst, is_root });
                    }
                }
                DataDecoderState::SparseExtentHeader {
                    dst,
                    is_root,
                    logical_size,
                    prev_end,
                } => {
                    if self.buf.len() < SPARSE_EXTENT_HEADER_LEN {
                        break;
                    }
                    let header: Vec<u8> = self.buf.drain(..SPARSE_EXTENT_HEADER_LEN).collect();
                    let offset = u64::from_le_bytes(header[..8].try_into().expect("8-byte offset"));
                    let len = u64::from_le_bytes(header[8..].try_into().expect("8-byte length"));
                    let dst = std::mem::take(dst);
                    let is_root = *is_root;
                    let logical_size = *logical_size;
                    let prev_end = *prev_end;
                    if offset == 0 && len == 0 {
                        self.state = DataDecoderState::Header;
                        events.push(DataWireEvent::FileComplete { dst, is_root });
                    } else {
                        assert!(
                            len > 0,
                            "wire tap saw zero-length sparse extent at non-zero offset {offset}"
                        );
                        assert!(
                            offset >= prev_end,
                            "wire tap saw overlapping sparse extent offset {offset} < prev_end {prev_end}"
                        );
                        let end = offset
                            .checked_add(len)
                            .expect("wire tap sparse extent offset + len overflow");
                        assert!(
                            end <= logical_size,
                            "wire tap saw sparse extent [{offset}, {end}) exceeding declared size {logical_size}"
                        );
                        self.state = DataDecoderState::SparseExtentBody {
                            dst,
                            is_root,
                            logical_size,
                            prev_end: end,
                            remaining: len,
                        };
                    }
                }
                DataDecoderState::SparseExtentBody {
                    dst,
                    is_root,
                    logical_size,
                    prev_end,
                    remaining,
                } => {
                    let take = (*remaining).min(self.buf.len() as u64);
                    if take == 0 {
                        break;
                    }
                    self.buf.drain(..take as usize);
                    *remaining -= take;
                    if *remaining == 0 {
                        let dst = std::mem::take(dst);
                        let is_root = *is_root;
                        let logical_size = *logical_size;
                        let prev_end = *prev_end;
                        self.state = DataDecoderState::SparseExtentHeader {
                            dst,
                            is_root,
                            logical_size,
                            prev_end,
                        };
                    }
                }
            }
        }
        events
    }

    pub fn on_eof(&mut self) -> Option<DataWireEvent> {
        match std::mem::take(&mut self.state) {
            DataDecoderState::RawBody {
                dst,
                is_root,
                remaining,
            } if remaining > 0 => Some(DataWireEvent::ShortData { dst, is_root }),
            DataDecoderState::SparseExtentHeader { dst, is_root, .. }
            | DataDecoderState::SparseExtentBody { dst, is_root, .. } => {
                Some(DataWireEvent::ShortData { dst, is_root })
            }
            _ => None,
        }
    }
}

/// Controls whether [`TapStream`] triggers `on_write_shutdown` on `Drop` in addition to explicit
/// `poll_shutdown`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShutdownTrigger {
    PollShutdownOnly,
    PollShutdownOrDrop,
}

/// Byte-slice observer callback invoked on tapped stream reads or writes.
pub type ByteTapCallback = Box<dyn FnMut(&[u8]) + Send>;

/// Read-EOF observer callback invoked with `true` if the stream terminated with an I/O error.
pub type ReadEofCallback = Box<dyn FnMut(bool) + Send>;

/// Write-shutdown observer callback invoked once when the write half closes.
pub type WriteShutdownCallback = Box<dyn FnMut() + Send>;

/// Async stream wrapper that forwards every read/write/EOF/shutdown byte slice to closures
/// without altering stream semantics or adding synchronization overhead.
pub struct TapStream<S> {
    inner: S,
    on_read: Option<ByteTapCallback>,
    on_read_eof: Option<ReadEofCallback>,
    on_write: Option<ByteTapCallback>,
    on_write_shutdown: Option<WriteShutdownCallback>,
    shutdown_trigger: ShutdownTrigger,
    read_eof_fired: bool,
    write_shutdown_fired: bool,
}

impl<S> TapStream<S> {
    pub fn new(
        inner: S,
        on_read: Option<ByteTapCallback>,
        on_read_eof: Option<ReadEofCallback>,
        on_write: Option<ByteTapCallback>,
        on_write_shutdown: Option<WriteShutdownCallback>,
        shutdown_trigger: ShutdownTrigger,
    ) -> Self {
        Self {
            inner,
            on_read,
            on_read_eof,
            on_write,
            on_write_shutdown,
            shutdown_trigger,
            read_eof_fired: false,
            write_shutdown_fired: false,
        }
    }

    fn fire_write_shutdown(&mut self) {
        if !self.write_shutdown_fired {
            self.write_shutdown_fired = true;
            if let Some(cb) = &mut self.on_write_shutdown {
                cb();
            }
        }
    }
}

impl<S> Drop for TapStream<S> {
    fn drop(&mut self) {
        if self.shutdown_trigger == ShutdownTrigger::PollShutdownOrDrop {
            self.fire_write_shutdown();
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for TapStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let had_capacity = buf.remaining() > 0;
        let before = buf.filled().len();
        let res = Pin::new(&mut self.inner).poll_read(cx, buf);
        match &res {
            Poll::Ready(Ok(())) => {
                let after = buf.filled().len();
                if after > before {
                    if let Some(cb) = &mut self.on_read {
                        cb(&buf.filled()[before..after]);
                    }
                } else if had_capacity && !self.read_eof_fired {
                    self.read_eof_fired = true;
                    if let Some(cb) = &mut self.on_read_eof {
                        cb(false);
                    }
                }
            }
            Poll::Ready(Err(_)) if !self.read_eof_fired => {
                self.read_eof_fired = true;
                if let Some(cb) = &mut self.on_read_eof {
                    cb(true);
                }
            }
            _ => {}
        }
        res
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for TapStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let res = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = &res
            && *n > 0
            && let Some(cb) = &mut self.on_write
        {
            cb(&buf[..*n]);
        }
        res
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let res = Pin::new(&mut self.inner).poll_shutdown(cx);
        if let Poll::Ready(Ok(())) = &res {
            self.fire_write_shutdown();
        }
        res
    }
}

/// Recorder for `RemoteSession.tla` traces emitted by `rcp/tests/turmoil_three_host.rs`.
#[derive(Clone, Default)]
pub struct SessionTraceRecorder {
    events: Arc<Mutex<Vec<Value>>>,
}

impl SessionTraceRecorder {
    pub fn record(&self, op: &'static str) {
        self.events.lock().unwrap().push(json!({ "op": op }));
    }

    pub fn record_ok(&self, op: &'static str, ok: bool) {
        self.events
            .lock()
            .unwrap()
            .push(json!({ "op": op, "ok": ok }));
    }

    pub fn record_result(&self, op: &'static str, ok: bool, peer: bool) {
        self.events
            .lock()
            .unwrap()
            .push(json!({ "op": op, "ok": ok, "peer": peer }));
    }

    pub fn write_if_enabled(&self, scenario: &str, mode: &str) {
        if trace_output_dir().is_none() {
            return;
        }
        let events = self.events.lock().unwrap().clone();
        let payload = json!({
            "spec": "RemoteSession",
            "scenario": scenario,
            "config": { "mode": mode },
            "events": events,
        });
        write_trace_if_enabled("session", scenario, &payload);
    }
}

/// Recorder for `RemoteTransfer.tla` traces emitted at the Destination wire boundary.
#[derive(Clone)]
pub struct TransferTraceRecorder {
    inner: Arc<Mutex<TransferTraceState>>,
}

struct TransferTraceState {
    dst_root: PathBuf,
    dry_run: bool,
    fail_early: bool,
    allow_manifests: bool,
    normal_limit: usize,
    reserve_limit: usize,
    dirs: BTreeSet<String>,
    root_dir: String,
    parent: BTreeMap<String, String>,
    files: BTreeSet<String>,
    file_parent: BTreeMap<String, String>,
    file_kind: BTreeMap<String, String>,
    file_payload_modes: BTreeMap<String, FilePayloadMode>,
    completed_files: Vec<String>,
    data_streams_opened: usize,
    done_sent: bool,
    dst_fatal: bool,
    control_dst_eof_recorded: bool,
    control_src_eof_recorded: bool,
    events: Vec<Value>,
}

impl TransferTraceRecorder {
    pub fn new(dst_root: PathBuf, dry_run: bool, fail_early: bool, allow_manifests: bool) -> Self {
        Self {
            inner: Arc::new(Mutex::new(TransferTraceState {
                dst_root,
                dry_run,
                fail_early,
                allow_manifests,
                normal_limit: 2,
                reserve_limit: 1,
                dirs: BTreeSet::new(),
                root_dir: "NONE".to_owned(),
                parent: BTreeMap::new(),
                files: BTreeSet::new(),
                file_parent: BTreeMap::new(),
                file_kind: BTreeMap::new(),
                file_payload_modes: BTreeMap::new(),
                completed_files: Vec::new(),
                data_streams_opened: 0,
                done_sent: false,
                dst_fatal: false,
                control_dst_eof_recorded: false,
                control_src_eof_recorded: false,
                events: Vec::new(),
            })),
        }
    }

    fn rel_id(dst_root: &Path, dst: &Path) -> String {
        if dst == dst_root {
            return ".".to_owned();
        }
        match dst.strip_prefix(dst_root) {
            Ok(rel) if rel.as_os_str().is_empty() => ".".to_owned(),
            Ok(rel) => rel.to_string_lossy().replace('\\', "/"),
            Err(_) => dst.to_string_lossy().into_owned(),
        }
    }

    fn parent_id(dst_root: &Path, dst: &Path, is_root: bool) -> String {
        if is_root || dst == dst_root {
            return "NONE".to_owned();
        }
        match dst.parent() {
            Some(p) => Self::rel_id(dst_root, p),
            None => "NONE".to_owned(),
        }
    }

    pub fn record_limits(&self, limits: &DirectoryLimits) {
        let mut s = self.inner.lock().unwrap();
        if s.dst_fatal {
            return;
        }
        s.normal_limit = limits.normal.get();
        s.reserve_limit = limits.reserve.get();
        s.events.push(json!({ "op": "DestSendLimits" }));
    }

    pub fn record_source_message(&self, msg: &SourceMessage) {
        let mut s = self.inner.lock().unwrap();
        if s.dst_fatal {
            return;
        }
        let dst_root = s.dst_root.clone();
        match msg {
            SourceMessage::DirectoryBegin {
                dst,
                is_root,
                admission,
                ..
            } => {
                let id = Self::rel_id(&dst_root, dst);
                s.dirs.insert(id.clone());
                if *is_root {
                    s.root_dir = id.clone();
                } else {
                    let parent = Self::parent_id(&dst_root, dst, false);
                    s.parent.insert(id.clone(), parent);
                }
                let class = match admission {
                    DirectoryClass::Normal => "Normal",
                    DirectoryClass::Reserve => "Reserve",
                };
                s.events.push(json!({
                    "op": "DestRecvBegin",
                    "dir": id,
                    "class": class,
                }));
            }
            SourceMessage::DirectoryEnd {
                dst, entry_count, ..
            } => {
                let id = Self::rel_id(&dst_root, dst);
                s.events.push(json!({
                    "op": "DestRecvEnd",
                    "dir": id,
                    "count": *entry_count,
                }));
            }
            SourceMessage::Symlink { dst, is_root, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                let parent = Self::parent_id(&dst_root, dst, *is_root);
                s.files.insert(id.clone());
                s.file_parent.insert(id.clone(), parent);
                s.file_kind.insert(id.clone(), "symlink".to_owned());
                s.events.push(json!({
                    "op": "DestProcessLeaf",
                    "file": id,
                    "outcome": "symlink_ok",
                }));
            }
            SourceMessage::FileSkipped { dst, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                let parent = Self::parent_id(&dst_root, dst, false);
                s.files.insert(id.clone());
                s.file_parent.insert(id.clone(), parent);
                s.file_kind.insert(id.clone(), "file".to_owned());
                s.events.push(json!({
                    "op": "DestProcessLeaf",
                    "file": id,
                    "outcome": "skipped",
                }));
            }
            SourceMessage::FileUnchanged { dst, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                let parent = Self::parent_id(&dst_root, dst, false);
                s.files.insert(id.clone());
                s.file_parent.insert(id.clone(), parent);
                s.file_kind.insert(id.clone(), "file".to_owned());
                s.events.push(json!({
                    "op": "DestProcessLeaf",
                    "file": id,
                    "outcome": "unchanged",
                }));
            }
            SourceMessage::DiscoveryComplete { has_root_item } => {
                s.events.push(json!({
                    "op": "DestRecvDiscoveryComplete",
                    "has_root": *has_root_item,
                }));
            }
            SourceMessage::DryRunReady => {
                s.events.push(json!({ "op": "DestRecvDryRunReady" }));
            }
        }
    }

    pub fn record_destination_message(&self, msg: &DestinationMessage) {
        let mut s = self.inner.lock().unwrap();
        let dst_root = s.dst_root.clone();
        match msg {
            DestinationMessage::DestinationDone => {
                // never suppress DestinationDone even after dst_fatal so DoneSoundness is always checked
                s.done_sent = true;
                s.events.push(json!({ "op": "DestSendDone" }));
            }
            _ if s.dst_fatal => {}
            DestinationMessage::DirectoryManifestChunk { dst, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                s.events.push(json!({
                    "op": "DestSendManifestChunk",
                    "dir": id,
                }));
            }
            DestinationMessage::DirectoryReady { dst, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                s.events.push(json!({
                    "op": "DestSendReady",
                    "dir": id,
                }));
            }
            DestinationMessage::DirectorySkipped { dst, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                s.events.push(json!({
                    "op": "DestSendSkipped",
                    "dir": id,
                }));
            }
            DestinationMessage::DirectoryReleased { dst, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                s.events.push(json!({
                    "op": "DestSendRelease",
                    "dir": id,
                }));
            }
        }
    }

    pub fn record_data_stream_opened(&self) {
        let mut s = self.inner.lock().unwrap();
        s.data_streams_opened += 1;
    }

    pub fn data_streams_opened(&self) -> usize {
        self.inner.lock().unwrap().data_streams_opened
    }

    pub fn file_payload_mode(&self, file: &str) -> Option<FilePayloadMode> {
        self.inner
            .lock()
            .unwrap()
            .file_payload_modes
            .get(file)
            .copied()
    }

    pub fn completed_files(&self) -> Vec<String> {
        self.inner.lock().unwrap().completed_files.clone()
    }

    pub fn record_data_event(&self, event: DataWireEvent) {
        let mut s = self.inner.lock().unwrap();
        if s.dst_fatal {
            return;
        }
        let dst_root = s.dst_root.clone();
        match event {
            DataWireEvent::FileHeader {
                dst,
                is_root,
                payload_mode,
            } => {
                let id = Self::rel_id(&dst_root, &dst);
                let parent = Self::parent_id(&dst_root, &dst, is_root);
                s.files.insert(id.clone());
                s.file_parent.insert(id.clone(), parent);
                s.file_kind.insert(id.clone(), "file".to_owned());
                s.file_payload_modes.insert(id.clone(), payload_mode);
                s.events.push(json!({
                    "op": "SourceSendFile",
                    "file": id,
                }));
            }
            DataWireEvent::FileComplete { dst, is_root } => {
                let id = Self::rel_id(&dst_root, &dst);
                let parent = Self::parent_id(&dst_root, &dst, is_root);
                s.files.insert(id.clone());
                s.file_parent.insert(id.clone(), parent);
                s.file_kind.insert(id.clone(), "file".to_owned());
                s.completed_files.push(id.clone());
                s.events.push(json!({
                    "op": "DestProcessLeaf",
                    "file": id,
                    "outcome": "ok",
                }));
            }
            DataWireEvent::ShortData { dst, is_root } => {
                let id = Self::rel_id(&dst_root, &dst);
                let parent = Self::parent_id(&dst_root, &dst, is_root);
                s.files.insert(id.clone());
                s.file_parent.insert(id.clone(), parent);
                s.file_kind.insert(id.clone(), "file".to_owned());
                s.dst_fatal = true;
                s.events.push(json!({
                    "op": "DestShortData",
                    "file": id,
                }));
            }
        }
    }

    pub fn record_control_dst_eof(&self) {
        let mut s = self.inner.lock().unwrap();
        if !s.done_sent && !s.control_dst_eof_recorded {
            s.control_dst_eof_recorded = true;
            s.dst_fatal = true;
            s.events.push(json!({ "op": "ControlDestEOF" }));
        }
    }

    pub fn record_control_src_eof(&self) {
        let mut s = self.inner.lock().unwrap();
        if !s.control_src_eof_recorded {
            s.control_src_eof_recorded = true;
            s.events.push(json!({ "op": "ControlSrcEOF" }));
        }
    }

    pub fn limits(&self) -> (usize, usize) {
        let s = self.inner.lock().unwrap();
        (s.normal_limit, s.reserve_limit)
    }

    pub fn saw_op(&self, op: &str) -> bool {
        let s = self.inner.lock().unwrap();
        s.events
            .iter()
            .any(|ev| ev.get("op").and_then(Value::as_str) == Some(op))
    }

    pub fn saw_reserve_begin(&self) -> bool {
        let s = self.inner.lock().unwrap();
        s.events.iter().any(|ev| {
            ev.get("op").and_then(Value::as_str) == Some("DestRecvBegin")
                && ev.get("class").and_then(Value::as_str) == Some("Reserve")
        })
    }

    pub fn saw_leaf_outcome(&self, outcome: &str) -> bool {
        let s = self.inner.lock().unwrap();
        s.events.iter().any(|ev| {
            ev.get("op").and_then(Value::as_str) == Some("DestProcessLeaf")
                && ev.get("outcome").and_then(Value::as_str) == Some(outcome)
        })
    }

    pub fn record_source_outcome(&self, ok: bool) {
        let mut s = self.inner.lock().unwrap();
        s.events.push(json!({ "op": "SourceOutcome", "ok": ok }));
    }

    pub fn record_dest_outcome(&self, ok: bool) {
        let mut s = self.inner.lock().unwrap();
        s.events.push(json!({ "op": "DestOutcome", "ok": ok }));
    }

    pub fn write_if_enabled(&self, scenario: &str) {
        if trace_output_dir().is_none() {
            return;
        }
        let s = self.inner.lock().unwrap();
        let payload = json!({
            "spec": "RemoteTransfer",
            "scenario": scenario,
            "config": {
                "dirs": s.dirs.iter().cloned().collect::<Vec<_>>(),
                "root_dir": s.root_dir,
                "parent": s.parent,
                "files": s.files.iter().cloned().collect::<Vec<_>>(),
                "file_parent": s.file_parent,
                "file_kind": s.file_kind,
                "normal_limit": s.normal_limit,
                "reserve_limit": s.reserve_limit,
                "dry_run": s.dry_run,
                "fail_early": s.fail_early,
                "allow_manifests": s.allow_manifests,
            },
            "events": s.events,
        });
        write_trace_if_enabled("transfer", scenario, &payload);
    }
}
