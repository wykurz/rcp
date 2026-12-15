//! Wire-level TLA+ execution trace recorders for Turmoil protocol and 3-host session tests.
//!
//! When `RCP_TLA_TRACE_DIR` is set, tests write structured JSON traces that `rcp/spec/check.py`
//! validates step-by-step against `RemoteSession.tla` or `RemoteTransfer.tla` via TLC. When the
//! environment variable is unset, recording is lightweight in-memory and writes nothing to disk.
//!
//! Symlink messages, regular file headers, complete payloads and truncations are wire observations.
//! The destination result can additionally identify a final-chunk write failure on a single root file.
//! Selected source jobs have local admission, result and Done-receipt observations. Bounded
//! workloads also observe when a file actually waits, borrows a stream and returns it.
//! Directory lifetime workloads observe both the last local descriptor lease and the peer
//! release applied by the source, as well as the actual credit return.

#![allow(dead_code, reason = "shared across unit and Turmoil test targets")]

#[path = "tla_trace_output.rs"]
pub(crate) mod output;

use output::{trace_output_dir, write_trace_if_enabled};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::FutureExt as _;
use remote::protocol::{
    DestinationMessage, DirectoryClass, DirectoryLimits, File, FilePayloadMode, SourceMessage,
};
use remote::streams::{BoxedRead, BoxedWrite, RecvStream, SPARSE_EXTENT_HEADER_LEN};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Incremental decoder for `remote::streams`' 4-byte big-endian length-delimited `bitcode` frames.
#[derive(Default)]
pub(crate) struct FrameDecoder {
    buf: Vec<u8>,
}

impl FrameDecoder {
    pub(crate) fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub(crate) fn next_object<T: DeserializeOwned>(&mut self) -> anyhow::Result<Option<T>> {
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
pub(crate) struct DataStreamDecoder {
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
pub(crate) enum DataWireEvent {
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
    fn drain_body_bytes(buf: &mut Vec<u8>, remaining: &mut u64) -> Option<bool> {
        let take = usize::try_from(*remaining).map_or(buf.len(), |rem| rem.min(buf.len()));
        if take == 0 {
            return None;
        }
        buf.drain(..take);
        *remaining -= u64::try_from(take).expect("usize fits in u64");
        Some(*remaining == 0)
    }

    fn decode_header(&mut self, events: &mut Vec<DataWireEvent>) -> bool {
        if self.buf.len() < 4 {
            return false;
        }
        let len = u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]) as usize;
        let total = 4usize
            .checked_add(len)
            .expect("length-delimited File header overflow");
        if self.buf.len() < total {
            return false;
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
        true
    }

    fn decode_sparse_extent_header(
        buf: &mut Vec<u8>,
        dst: PathBuf,
        is_root: bool,
        logical_size: u64,
        prev_end: u64,
        events: &mut Vec<DataWireEvent>,
    ) -> DataDecoderState {
        let header: Vec<u8> = buf.drain(..SPARSE_EXTENT_HEADER_LEN).collect();
        let offset = u64::from_le_bytes(header[..8].try_into().expect("8-byte offset"));
        let len = u64::from_le_bytes(header[8..].try_into().expect("8-byte length"));
        if offset == 0 && len == 0 {
            events.push(DataWireEvent::FileComplete { dst, is_root });
            return DataDecoderState::Header;
        }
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
        DataDecoderState::SparseExtentBody {
            dst,
            is_root,
            logical_size,
            prev_end: end,
            remaining: len,
        }
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) -> Vec<DataWireEvent> {
        self.buf.extend_from_slice(bytes);
        let mut events = Vec::new();
        loop {
            match &mut self.state {
                DataDecoderState::Header => {
                    if !self.decode_header(&mut events) {
                        break;
                    }
                }
                DataDecoderState::RawBody {
                    dst,
                    is_root,
                    remaining,
                } => {
                    let Some(done) = Self::drain_body_bytes(&mut self.buf, remaining) else {
                        break;
                    };
                    if done {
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
                    let dst = std::mem::take(dst);
                    let is_root = *is_root;
                    let logical_size = *logical_size;
                    let prev_end = *prev_end;
                    self.state = Self::decode_sparse_extent_header(
                        &mut self.buf,
                        dst,
                        is_root,
                        logical_size,
                        prev_end,
                        &mut events,
                    );
                }
                DataDecoderState::SparseExtentBody {
                    dst,
                    is_root,
                    logical_size,
                    prev_end,
                    remaining,
                } => {
                    let Some(done) = Self::drain_body_bytes(&mut self.buf, remaining) else {
                        break;
                    };
                    if done {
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

    pub(crate) fn on_eof(&mut self) -> Option<DataWireEvent> {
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
pub(crate) enum ShutdownTrigger {
    PollShutdownOnly,
    PollShutdownOrDrop,
}

/// Byte-slice observer callback invoked on tapped stream reads or writes.
pub(crate) type ByteTapCallback = Box<dyn FnMut(&[u8]) + Send>;

/// Read-EOF observer callback invoked with `true` if the stream terminated with an I/O error.
pub(crate) type ReadEofCallback = Box<dyn FnMut(bool) + Send>;

/// Write-shutdown observer callback invoked once when the write half closes.
pub(crate) type WriteShutdownCallback = Box<dyn FnMut() + Send>;

/// Async stream wrapper that forwards every read/write/EOF/shutdown byte slice to closures
/// without altering stream semantics or adding synchronization overhead.
pub(crate) struct TapStream<S> {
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
    pub(crate) fn new(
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
        if matches!(&res, Poll::Ready(Ok(()))) {
            self.fire_write_shutdown();
        }
        res
    }
}

/// Recorder for `RemoteSession.tla` traces emitted by `rcp/tests/turmoil_three_host.rs`.
#[derive(Clone, Default)]
pub(crate) struct SessionTraceRecorder {
    events: Arc<Mutex<Vec<(tokio::time::Instant, Value)>>>,
}

impl SessionTraceRecorder {
    fn push(&self, event: Value) {
        self.events
            .lock()
            .unwrap()
            .push((tokio::time::Instant::now(), event));
    }

    pub(crate) fn record(&self, op: &'static str) {
        self.push(json!({ "op": op }));
    }

    pub(crate) fn record_ok(&self, op: &'static str, ok: bool) {
        self.push(json!({ "op": op, "ok": ok }));
    }

    pub(crate) fn record_result(&self, op: &'static str, ok: bool, peer: bool) {
        self.push(json!({ "op": op, "ok": ok, "peer": peer }));
    }

    /// Measures two observations on the same simulated host's clock.
    pub(crate) fn elapsed_between(&self, first: &str, last: &str) -> std::time::Duration {
        let events = self.events.lock().unwrap();
        let mut events = events.iter();
        let mut next_time = |op: &str| {
            events
                .find(|(_, ev)| ev["op"] == op)
                .unwrap_or_else(|| panic!("missing or out-of-order session event {op}"))
                .0
        };
        let start = next_time(first);
        next_time(last) - start
    }

    pub(crate) fn write_if_enabled(&self, scenario: &str, mode: &str) {
        if trace_output_dir().is_none() {
            return;
        }
        let events = self.events.lock().unwrap();
        let events: Vec<_> = events.iter().map(|(_, event)| event).collect();
        let payload = json!({
            "spec": "RemoteSession",
            "scenario": scenario,
            "config": { "mode": mode },
            "events": events,
        });
        write_trace_if_enabled("session", scenario, &payload);
    }
}

/// Local observations from the source admission gates and file workers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SourceEvent {
    Limits {
        pending: usize,
        scans: usize,
        streams: usize,
    },
    DirectoryLimits {
        normal: usize,
        reserve: usize,
        dereference: bool,
    },
    AcquireDirectory(DirectoryClass),
    WaitDirectory,
    DropDirectoryDescriptors,
    RecvRelease,
    ReturnDirectory,
    RegisterBegin,
    RecvReady,
    WaitPermit,
    Admit,
    WaitReady,
    WaitStream,
    AcquireStream,
    ReleaseStream,
    Result(bool),
}

pub(crate) type SourceObserver = Arc<dyn Fn(&Path, SourceEvent) + Send + Sync>;

/// Recorder for `RemoteTransfer.tla` traces emitted at the Destination wire boundary.
#[derive(Clone)]
pub(crate) struct TransferTraceRecorder {
    inner: Arc<Mutex<TransferTraceState>>,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "internal trace recorder state tracking independent protocol flags"
)]
struct TransferTraceState {
    dst_root: PathBuf,
    dry_run: bool,
    fail_early: bool,
    allow_manifests: bool,
    allow_content_hash: bool,
    delete_enabled: bool,
    normal_limit: usize,
    reserve_limit: usize,
    observed_source_jobs: BTreeSet<String>,
    source_limits: Option<(usize, usize, usize)>,
    source_directory_limits: Option<(usize, usize, bool)>,
    dirs: BTreeSet<String>,
    root_dir: String,
    parent: BTreeMap<String, String>,
    files: BTreeSet<String>,
    file_parent: BTreeMap<String, String>,
    file_kind: BTreeMap<String, String>,
    file_payload_modes: BTreeMap<String, FilePayloadMode>,
    hash_request_files: BTreeMap<u64, String>,
    on_hash_request: Option<Box<dyn FnOnce() + Send>>,
    received_payloads: Vec<String>,
    data_streams_opened: usize,
    observing_drain: bool,
    done_sent: bool,
    dst_fatal: bool,
    control_dst_eof_recorded: bool,
    control_src_eof_recorded: bool,
    events: Vec<Value>,
}

impl TransferTraceState {
    fn register_leaf(&mut self, id: &str, dst: &Path, is_root: bool, kind: &str) {
        let parent = TransferTraceRecorder::parent_id(&self.dst_root, dst, is_root);
        self.files.insert(id.to_owned());
        self.file_parent.insert(id.to_owned(), parent);
        self.file_kind.insert(id.to_owned(), kind.to_owned());
    }

    fn register_input_files(&mut self, files: &[&str]) {
        for &file in files {
            let dst = self.dst_root.join(file);
            self.register_leaf(file, &dst, file == ".", "file");
        }
    }
}

impl TransferTraceRecorder {
    pub(crate) fn new(
        dst_root: PathBuf,
        dry_run: bool,
        fail_early: bool,
        allow_manifests: bool,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(TransferTraceState {
                dst_root,
                dry_run,
                fail_early,
                allow_manifests,
                allow_content_hash: false,
                delete_enabled: false,
                normal_limit: 2,
                reserve_limit: 1,
                observed_source_jobs: BTreeSet::new(),
                source_limits: None,
                source_directory_limits: None,
                dirs: BTreeSet::new(),
                root_dir: "NONE".to_owned(),
                parent: BTreeMap::new(),
                files: BTreeSet::new(),
                file_parent: BTreeMap::new(),
                file_kind: BTreeMap::new(),
                file_payload_modes: BTreeMap::new(),
                hash_request_files: BTreeMap::new(),
                on_hash_request: None,
                received_payloads: Vec::new(),
                data_streams_opened: 0,
                observing_drain: false,
                done_sent: false,
                dst_fatal: false,
                control_dst_eof_recorded: false,
                control_src_eof_recorded: false,
                events: Vec::new(),
            })),
        }
    }

    pub(crate) fn with_delete(self, delete_enabled: bool) -> Self {
        self.inner.lock().unwrap().delete_enabled = delete_enabled;
        self
    }

    pub(crate) fn with_content_hash(self, allow_content_hash: bool) -> Self {
        self.inner.lock().unwrap().allow_content_hash = allow_content_hash;
        self
    }

    /// Runs a one-shot fault after the destination reads a complete content-hash request.
    pub(crate) fn on_next_hash_request(&self, fault: impl FnOnce() + Send + 'static) {
        self.inner.lock().unwrap().on_hash_request = Some(Box::new(fault));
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

    pub(crate) fn tap_destination_control(
        &self,
        read_half: BoxedRead,
        write_half: BoxedWrite,
        dry_run: bool,
    ) -> (BoxedRead, BoxedWrite) {
        let mut src_decoder = FrameDecoder::default();
        let read_rec = self.clone();
        let eof_rec = self.clone();
        let tapped_read = TapStream::new(
            read_half,
            Some(Box::new(move |bytes: &[u8]| {
                src_decoder.push(bytes);
                loop {
                    match src_decoder.next_object::<SourceMessage>() {
                        Ok(Some(msg)) => read_rec.record_source_message(&msg),
                        Ok(None) => break,
                        Err(err) => {
                            panic!("control source wire tap decode failed: {err:#}")
                        }
                    }
                }
            })),
            Some(Box::new(move |_is_err: bool| {
                eof_rec.record_control_src_eof();
            })),
            None,
            None,
            ShutdownTrigger::PollShutdownOnly,
        );
        let mut dst_decoder = FrameDecoder::default();
        let mut limits_seen = dry_run;
        let write_rec = self.clone();
        let close_rec = self.clone();
        let tapped_write = TapStream::new(
            write_half,
            None,
            None,
            Some(Box::new(move |bytes: &[u8]| {
                dst_decoder.push(bytes);
                loop {
                    if !limits_seen {
                        match dst_decoder.next_object::<DirectoryLimits>() {
                            Ok(Some(limits)) => {
                                limits_seen = true;
                                write_rec.record_limits(&limits);
                                continue;
                            }
                            Ok(None) => break,
                            Err(err) => {
                                panic!("control limits wire tap decode failed: {err:#}")
                            }
                        }
                    }
                    match dst_decoder.next_object::<DestinationMessage>() {
                        Ok(Some(msg)) => write_rec.record_destination_message(&msg),
                        Ok(None) => break,
                        Err(err) => {
                            panic!("control destination wire tap decode failed: {err:#}")
                        }
                    }
                }
            })),
            Some(Box::new(move || {
                close_rec.record_control_dst_eof();
            })),
            ShutdownTrigger::PollShutdownOrDrop,
        );
        (Box::new(tapped_read), Box::new(tapped_write))
    }

    pub(crate) fn tap_destination_data(&self, base_read: BoxedRead) -> BoxedRead {
        let decoder = Arc::new(Mutex::new(DataStreamDecoder::default()));
        let dec_read = Arc::clone(&decoder);
        let dec_eof = decoder;
        let read_rec = self.clone();
        let eof_rec = self.clone();
        let tapped_read = TapStream::new(
            base_read,
            Some(Box::new(move |bytes: &[u8]| {
                let events = dec_read.lock().unwrap().push(bytes);
                for ev in events {
                    read_rec.record_data_event(ev);
                }
            })),
            Some(Box::new(move |_is_err: bool| {
                let ev = dec_eof.lock().unwrap().on_eof();
                if let Some(ev) = ev {
                    eof_rec.record_data_event(ev);
                }
            })),
            None,
            None,
            ShutdownTrigger::PollShutdownOnly,
        );
        Box::new(tapped_read)
    }

    pub(crate) fn record_limits(&self, limits: &DirectoryLimits) {
        let mut s = self.inner.lock().unwrap();
        if s.dst_fatal {
            return;
        }
        s.normal_limit = limits.normal.get();
        s.reserve_limit = limits.reserve.get();
        s.events.push(json!({ "op": "DestSendLimits" }));
    }

    #[expect(
        clippy::too_many_lines,
        reason = "single exhaustive match mapping every SourceMessage variant to a TLA+ trace event"
    )]
    pub(crate) fn record_source_message(&self, msg: &SourceMessage) {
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
                    s.root_dir.clone_from(&id);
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
                dst,
                entry_count,
                delete_authorized,
                ..
            } => {
                let id = Self::rel_id(&dst_root, dst);
                let mut event = json!({
                    "op": "DestRecvEnd",
                    "dir": id,
                    "count": *entry_count,
                });
                if s.delete_enabled || *delete_authorized {
                    event["delete_authorized"] = json!(*delete_authorized);
                }
                s.events.push(event);
            }
            SourceMessage::Symlink { dst, is_root, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                s.register_leaf(&id, dst, *is_root, "symlink");
                s.events.push(json!({
                    "op": "DestRecvSymlink",
                    "file": id,
                }));
            }
            SourceMessage::FileSkipped { dst, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                s.register_leaf(&id, dst, false, "file");
                s.events.push(json!({
                    "op": "DestProcessLeaf",
                    "file": id,
                    "outcome": "skipped",
                }));
            }
            SourceMessage::FileUnchanged { dst, is_root, .. } => {
                let id = Self::rel_id(&dst_root, dst);
                s.register_leaf(&id, dst, *is_root, "file");
                s.events.push(json!({
                    "op": "DestProcessLeaf",
                    "file": id,
                    "outcome": "unchanged",
                }));
            }
            SourceMessage::ContentHashRequest {
                id: req_id,
                dst,
                is_root,
                ..
            } => {
                let id = Self::rel_id(&dst_root, dst);
                s.register_leaf(&id, dst, *is_root, "file");
                assert!(
                    s.hash_request_files.insert(*req_id, id.clone()).is_none(),
                    "duplicate ContentHashRequest id {req_id} for {id:?}"
                );
                s.events.push(json!({
                    "op": "DestRecvContentHashRequest",
                    "file": id,
                }));
                if let Some(fault) = s.on_hash_request.take() {
                    drop(s);
                    fault();
                }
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
            SourceMessage::DirectoryExtraKeepNames { dst, names } => {
                let id = Self::rel_id(&dst_root, dst);
                s.events.push(json!({
                    "op": "DestRecvExtraKeep",
                    "dir": id,
                    "count": names.len(),
                }));
            }
            SourceMessage::DryRunDeleteDirBegin { dst, is_root } => {
                let id = Self::rel_id(&dst_root, dst);
                s.events.push(json!({
                    "op": "DestRecvDryRunDeleteBegin",
                    "dir": id,
                    "is_root": *is_root,
                }));
            }
            SourceMessage::DryRunDeleteKeepNames { dst, names } => {
                let id = Self::rel_id(&dst_root, dst);
                s.events.push(json!({
                    "op": "DestRecvDryRunDeleteKeepNames",
                    "dir": id,
                    "count": names.len(),
                }));
            }
            SourceMessage::DryRunDeleteDirEnd {
                dst,
                delete_authorized,
            } => {
                let id = Self::rel_id(&dst_root, dst);
                s.events.push(json!({
                    "op": "DestRecvDryRunDeleteEnd",
                    "dir": id,
                    "delete_authorized": *delete_authorized,
                }));
            }
        }
    }

    pub(crate) fn record_destination_message(&self, msg: &DestinationMessage) {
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
            DestinationMessage::ContentHashResponse { id: req_id, .. } => {
                // keep `req_id` mapped so duplicate or unsolicited responses are still emitted to
                // the trace (and rejected by TLC) instead of being silently dropped.
                let file_id = s
                    .hash_request_files
                    .get(req_id)
                    .cloned()
                    .unwrap_or_else(|| format!("<unknown-hash-request-{req_id}>"));
                s.events.push(json!({
                    "op": "DestSendContentHashResponse",
                    "file": file_id,
                }));
            }
        }
    }

    pub(crate) fn record_data_stream_opened(&self) {
        let mut s = self.inner.lock().unwrap();
        s.data_streams_opened += 1;
    }

    pub(crate) fn data_streams_opened(&self) -> usize {
        self.inner.lock().unwrap().data_streams_opened
    }

    pub(crate) fn file_payload_mode(&self, file: &str) -> Option<FilePayloadMode> {
        self.inner
            .lock()
            .unwrap()
            .file_payload_modes
            .get(file)
            .copied()
    }

    pub(crate) fn received_payloads(&self) -> Vec<String> {
        self.inner.lock().unwrap().received_payloads.clone()
    }

    pub(crate) fn record_drain_progress(&self, dst: &Path, consumed: usize) {
        let mut s = self.inner.lock().unwrap();
        let file = Self::rel_id(&s.dst_root, dst);
        s.observing_drain = true;
        s.events
            .push(json!({ "op": "DestDrainProgress", "file": file, "consumed": consumed }));
    }

    pub(crate) fn record_data_event(&self, event: DataWireEvent) {
        let mut s = self.inner.lock().unwrap();
        // a later header after an interrupted drain would contradict the pooled-stream contract
        if s.dst_fatal && !s.observing_drain {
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
                s.register_leaf(&id, &dst, is_root, "file");
                s.file_payload_modes.insert(id.clone(), payload_mode);
                s.events.push(json!({
                    "op": "SourceSendFile",
                    "file": id,
                }));
            }
            DataWireEvent::FileComplete { dst, .. } => {
                let id = Self::rel_id(&dst_root, &dst);
                s.received_payloads.push(id.clone());
                s.events.push(json!({
                    "op": "DestRecvFilePayload",
                    "file": id,
                }));
            }
            DataWireEvent::ShortData { dst, .. } => {
                let id = Self::rel_id(&dst_root, &dst);
                s.dst_fatal = true;
                s.events.push(json!({
                    "op": "DestShortData",
                    "file": id,
                }));
            }
        }
    }

    pub(crate) fn record_control_dst_eof(&self) {
        let mut s = self.inner.lock().unwrap();
        if !s.done_sent && !s.control_dst_eof_recorded {
            s.control_dst_eof_recorded = true;
            s.dst_fatal = true;
            s.events.push(json!({ "op": "ControlDestEOF" }));
        }
    }

    pub(crate) fn record_control_src_eof(&self) {
        let mut s = self.inner.lock().unwrap();
        if !s.control_src_eof_recorded {
            s.control_src_eof_recorded = true;
            s.events.push(json!({ "op": "ControlSrcEOF" }));
        }
    }

    pub(crate) fn limits(&self) -> (usize, usize) {
        let s = self.inner.lock().unwrap();
        (s.normal_limit, s.reserve_limit)
    }

    pub(crate) fn saw_op(&self, op: &str) -> bool {
        let s = self.inner.lock().unwrap();
        s.events
            .iter()
            .any(|ev| ev.get("op").and_then(Value::as_str) == Some(op))
    }

    pub(crate) fn saw_event(&self, expected: &Value) -> bool {
        let s = self.inner.lock().unwrap();
        s.events.iter().any(|ev| ev == expected)
    }

    pub(crate) fn event_position(&self, expected: &Value) -> usize {
        let s = self.inner.lock().unwrap();
        s.events
            .iter()
            .position(|event| event == expected)
            .unwrap_or_else(|| panic!("missing {expected} in {:?}", s.events))
    }

    pub(crate) fn saw_reserve_begin(&self) -> bool {
        let s = self.inner.lock().unwrap();
        s.events.iter().any(|ev| {
            ev.get("op").and_then(Value::as_str) == Some("DestRecvBegin")
                && ev.get("class").and_then(Value::as_str) == Some("Reserve")
        })
    }

    pub(crate) fn saw_leaf_outcome(&self, outcome: &str) -> bool {
        let s = self.inner.lock().unwrap();
        s.events.iter().any(|ev| {
            ev.get("op").and_then(Value::as_str) == Some("DestProcessLeaf")
                && ev.get("outcome").and_then(Value::as_str) == Some(outcome)
        })
    }

    /// Include known input files in model scope even when their headers never reach the receiver.
    pub(crate) fn register_input_files(&self, files: &[&str]) {
        self.inner.lock().unwrap().register_input_files(files);
    }

    /// Select the source jobs whose local admission and result this fixture observes.
    pub(crate) fn observe_source_jobs(&self, files: &[&str]) {
        let mut s = self.inner.lock().unwrap();
        s.register_input_files(files);
        s.observed_source_jobs = files.iter().map(|file| (*file).to_owned()).collect();
    }

    pub(crate) fn record_source_event(&self, dst: &Path, event: SourceEvent) {
        let mut s = self.inner.lock().unwrap();
        let id = Self::rel_id(&s.dst_root, dst);
        let event = match event {
            SourceEvent::Limits {
                pending,
                scans,
                streams,
            } => {
                assert!(s.source_limits.replace((pending, scans, streams)).is_none());
                return;
            }
            SourceEvent::RegisterBegin => json!({ "op": "SourceRegisterBegin", "dir": id }),
            SourceEvent::RecvReady => json!({ "op": "SourceRecvReady", "dir": id }),
            SourceEvent::DirectoryLimits {
                normal,
                reserve,
                dereference,
            } => {
                assert!(
                    s.source_directory_limits
                        .replace((normal, reserve, dereference))
                        .is_none()
                );
                return;
            }
            SourceEvent::AcquireDirectory(class) => {
                json!({ "op": "SourceAcquireDirectory", "dir": id, "class": class })
            }
            SourceEvent::WaitDirectory => {
                let parent = Self::parent_id(&s.dst_root, dst, false);
                s.dirs.insert(id.clone());
                s.parent.insert(id.clone(), parent);
                json!({ "op": "SourceWaitDirectory", "dir": id })
            }
            SourceEvent::DropDirectoryDescriptors => {
                json!({ "op": "SourceDropDirectoryDescriptors", "dir": id })
            }
            SourceEvent::RecvRelease => json!({ "op": "SourceRecvRelease", "dir": id }),
            SourceEvent::ReturnDirectory => json!({ "op": "SourceReturnDirectory", "dir": id }),
            _ if !s.observed_source_jobs.contains(&id) => return,
            SourceEvent::Admit => json!({ "op": "SourceJobAdmit", "file": id }),
            SourceEvent::Result(ok) => json!({ "op": "SourceJobResult", "file": id, "ok": ok }),
            SourceEvent::WaitPermit => json!({ "op": "SourceWaitPermit", "file": id }),
            SourceEvent::WaitReady => json!({ "op": "SourceWaitReady", "file": id }),
            SourceEvent::WaitStream => json!({ "op": "SourceWaitStream", "file": id }),
            SourceEvent::AcquireStream => json!({ "op": "SourceAcquireStream", "file": id }),
            SourceEvent::ReleaseStream => json!({ "op": "SourceReleaseStream", "file": id }),
        };
        s.events.push(event);
    }

    pub(crate) fn record_source_recv_done(&self) {
        self.inner
            .lock()
            .unwrap()
            .events
            .push(json!({ "op": "SourceRecvDone" }));
    }

    pub(crate) fn record_source_outcome(&self, ok: bool) {
        let mut s = self.inner.lock().unwrap();
        s.events.push(json!({ "op": "SourceOutcome", "ok": ok }));
    }

    pub(crate) fn record_dest_outcome(&self, ok: bool) {
        let mut s = self.inner.lock().unwrap();
        s.events.push(json!({ "op": "DestOutcome", "ok": ok }));
    }

    pub(crate) fn record_dest_result(
        &self,
        result: &anyhow::Result<(String, common::copy::Summary)>,
    ) {
        if let Err(error) = result
            && let Some(error) = error.downcast_ref::<common::copy::Error>()
            && error
                .source
                .is::<remote::streams::PayloadConsumedOnWriteError>()
        {
            let mut s = self.inner.lock().unwrap();
            // the flushed Done confirms settlement. A single root file identifies the failed payload.
            if !s.fail_early
                && s.done_sent
                && s.dirs.is_empty()
                && s.files.len() == 1
                && s.received_payloads.as_slice() == ["."]
            {
                s.events.push(json!({
                    "op": "DestOutcome",
                    "ok": false,
                    "recoverable_files": ["."],
                }));
                return;
            }
        }
        self.record_dest_outcome(result.is_ok());
    }

    pub(crate) fn snapshot(&self, scenario: &str) -> Value {
        let s = self.inner.lock().unwrap();
        let mut snapshot = json!({
            "spec": "RemoteTransfer",
            "scenario": scenario,
            "config": {
                "dirs": s.dirs.iter().cloned().collect::<Vec<_>>(),
                "root_dir": s.root_dir,
                "parent": s.parent,
                "files": s.files.iter().cloned().collect::<Vec<_>>(),
                "file_parent": s.file_parent,
                "file_kind": s.file_kind,
                "observed_source_jobs": s.observed_source_jobs,
                "normal_limit": s.normal_limit,
                "reserve_limit": s.reserve_limit,
                "dry_run": s.dry_run,
                "fail_early": s.fail_early,
                "allow_manifests": s.allow_manifests,
                "allow_content_hash": s.allow_content_hash,
                "delete": s.delete_enabled,
            },
            "events": s.events,
        });
        if let Some((pending, scans, streams)) = s.source_limits {
            snapshot["config"]["scan_limit"] = json!(scans);
            snapshot["config"]["pending_limit"] = json!(pending);
            snapshot["config"]["stream_limit"] = json!(streams);
        }
        if let Some((normal, reserve, dereference)) = s.source_directory_limits {
            snapshot["config"]["observe_directory_lifetimes"] = json!(true);
            snapshot["config"]["source_normal_limit"] = json!(normal);
            snapshot["config"]["source_reserve_limit"] = json!(reserve);
            snapshot["config"]["dereference"] = json!(dereference);
        }
        snapshot
    }

    pub(crate) fn write_if_enabled(&self, scenario: &str) {
        if trace_output_dir().is_some() {
            write_trace_if_enabled("transfer", scenario, &self.snapshot(scenario));
        }
    }
}
