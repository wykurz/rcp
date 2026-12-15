//! Source file-job conformance under admission pressure and during the final drain.

mod bounded_admission;
mod directory_credit_reuse;
mod manifest_admission;
use super::trace_teardown::{TurmoilTraceListener, TurmoilTraceTransport};
use super::{Fatal, HOOKS, Hooks, SrcDst, run, settings};
use crate::tla_trace::{DataStreamDecoder, DataWireEvent, SourceEvent, TransferTraceRecorder};
use anyhow::Context as _;
use remote::protocol::{DestinationMessage, DestinationTransport, DirectoryLimits, PeerAuth};
use remote::streams::{BoxedRecvStream, BoxedSendStream, BoxedWrite, SendStream};
use serde_json::json;
use std::collections::BTreeMap;
use std::io;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::AsyncWrite;
use tokio::sync::{Notify, mpsc, oneshot};

const FLUSH_FAILURE: &str = "injected final source payload flush failure";

struct FinalFlush {
    writer: BoxedWrite,
    decoder: DataStreamDecoder,
    file: Option<PathBuf>,
    waiting: mpsc::UnboundedSender<(PathBuf, oneshot::Sender<io::Result<()>>)>,
    release: Option<oneshot::Receiver<io::Result<()>>>,
}

impl AsyncWrite for FinalFlush {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = ready!(Pin::new(&mut self.writer).poll_write(cx, bytes))?;
        for event in self.decoder.push(&bytes[..n]) {
            if let DataWireEvent::FileComplete { dst, .. } = event {
                self.file = Some(dst);
            }
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(Pin::new(&mut self.writer).poll_flush(cx))?;
        // the peer receives the complete payload; only the sender's local flush result is held
        if let Some(path) = self.file.take() {
            let (release, wait) = oneshot::channel();
            self.waiting
                .send((path, release))
                .expect("driver dropped the flush notification");
            self.release = Some(wait);
        }
        if let Some(release) = &mut self.release {
            let result = ready!(Pin::new(release).poll(cx)).expect("driver dropped the flush gate");
            self.release = None;
            return Poll::Ready(result);
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_shutdown(cx)
    }
}

#[test]
fn trace_identifies_watched_files_without_a_wire_record() {
    let root = PathBuf::from("/destination");
    let trace = TransferTraceRecorder::new(root.clone(), false, false, false);
    trace.observe_source_jobs(&["parent/file"]);
    let file = root.join("parent/file");
    trace.record_source_event(&file, SourceEvent::Admit);
    trace.record_source_event(&file, SourceEvent::Result(false));
    let snapshot = trace.snapshot("pre_header");
    let config = &snapshot["config"];
    assert_eq!(config["files"], json!(["parent/file"]));
    assert_eq!(config["file_parent"], json!({"parent/file": "parent"}));
    assert_eq!(config["file_kind"], json!({"parent/file": "file"}));
    assert_eq!(
        snapshot["events"],
        json!([
            {"op": "SourceJobAdmit", "file": "parent/file"},
            {"op": "SourceJobResult", "file": "parent/file", "ok": false},
        ])
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    DrainBoth,
    FailRoot,
    CancelSibling,
}

#[test]
fn source_job_drains_after_done() -> turmoil::Result {
    run_held_flush("source_job_drains_after_done", Case::DrainBoth)
}

#[test]
fn source_job_fails_after_done() -> turmoil::Result {
    run_held_flush("source_job_fails_after_done", Case::FailRoot)
}

#[test]
fn source_job_failure_cancels_sibling() -> turmoil::Result {
    run_held_flush("source_job_failure_cancels_sibling", Case::CancelSibling)
}

fn file_path(root: &Path, name: &str) -> PathBuf {
    if name == "." {
        root.to_owned()
    } else {
        root.join(name)
    }
}

type Flushes = mpsc::UnboundedReceiver<(PathBuf, oneshot::Sender<io::Result<()>>)>;
#[derive(Debug)]
enum ReplyAction {
    Forward,
    Disconnect,
}
type HeldReply = oneshot::Receiver<(PathBuf, oneshot::Sender<ReplyAction>)>;

struct SourceEndpoint {
    root: SrcDst,
    settings: common::copy::Settings,
    control: remote::streams::BoxedSharedSendStream,
    replies: remote::streams::BoxedRecvStream,
    pool: Arc<crate::source::AcceptingSendStreamPool>,
    limits: DirectoryLimits,
    admission: common::EndpointAdmission,
    concurrency: remote::ResolvedRemoteConcurrency,
    trace: TransferTraceRecorder,
}

impl SourceEndpoint {
    /// Relay real peer control frames in order, holding the first selected one until resumed.
    fn hold_first_reply(
        &mut self,
        select: impl Fn(&DestinationMessage) -> Option<&Path> + Send + 'static,
    ) -> (
        futures::future::BoxFuture<'static, anyhow::Result<()>>,
        HeldReply,
    ) {
        let (to_source, delayed) = tokio::io::duplex(4096);
        let mut from_peer =
            std::mem::replace(&mut self.replies, BoxedRecvStream::new(Box::new(delayed)));
        let (held, notification) = oneshot::channel();
        let trace = self.trace.clone();
        let forward = async move {
            let mut to_source = SendStream::new(to_source);
            let mut held = Some(held);
            while let Some(reply) = from_peer.recv_object::<DestinationMessage>().await? {
                if let Some(path) = select(&reply)
                    && let Some(held) = held.take()
                {
                    let (resume, wait) = oneshot::channel();
                    held.send((path.to_owned(), resume))
                        .expect("control driver is live");
                    if matches!(wait.await?, ReplyAction::Disconnect) {
                        // closing this relay half delivers EOF in place of the held reply
                        trace.record_control_dst_eof();
                        break;
                    }
                }
                to_source.send_control_message(&reply).await?;
                if matches!(reply, DestinationMessage::DestinationDone) {
                    break;
                }
            }
            to_source.close().await
        };
        (Box::pin(forward), notification)
    }

    async fn copy(self, hooks: Arc<Hooks>) -> anyhow::Result<()> {
        let result = HOOKS
            .scope(
                hooks,
                run(
                    self.settings,
                    remote::protocol::ExtendedMetadataCapture::default(),
                    self.root,
                    self.control,
                    self.replies,
                    self.pool,
                    Arc::new(Fatal::new(tokio_util::sync::CancellationToken::default())),
                    self.concurrency.max_connections().get(),
                    self.concurrency.max_pending_files().get(),
                    self.admission,
                    common::FilesInFlightSource::Automatic,
                    self.limits,
                    Arc::default(),
                ),
            )
            .await;
        self.trace.record_source_outcome(result.is_ok());
        result
    }
}

#[derive(Clone, Copy)]
enum ExpectedCopy {
    All,
    Unchanged {
        name: &'static str,
        existing: &'static [u8],
    },
    DisconnectAfterSibling,
}

#[expect(
    clippy::too_many_lines,
    reason = "turmoil simulation harness wiring source/destination endpoints and transfer trace checks"
)]
fn run_copy<F: Future<Output = anyhow::Result<()>>>(
    files: &[(&str, &[u8])],
    settings: common::copy::Settings,
    streams: NonZeroUsize,
    source_soft_limit: u64,
    destination_soft_limit: u64,
    expected: ExpectedCopy,
    drive: impl FnOnce(SourceEndpoint, Flushes) -> F + 'static,
) -> turmoil::Result<TransferTraceRecorder> {
    let temp = tempfile::tempdir()?;
    let src = temp.path().join("source");
    let dst = temp.path().join("destination");
    for &(name, bytes) in files {
        let file = file_path(&src, name);
        std::fs::create_dir_all(file.parent().expect("a fixture file has a parent"))?;
        std::fs::write(file, bytes)?;
    }
    let trace = TransferTraceRecorder::new(
        dst.clone(),
        settings.dry_run.is_some(),
        settings.fail_early,
        settings.overwrite || settings.ignore_existing,
    );
    trace.observe_source_jobs(&files.iter().map(|(name, _)| *name).collect::<Vec<_>>());
    let concurrency = remote::resolve_remote_concurrency(
        common::ConcurrencyLimit::Limited(streams),
        streams,
        NonZeroUsize::new(4).unwrap(),
    )?;
    let pending = concurrency.max_pending_files();
    let admission = |soft_limit| {
        common::RemoteResources::for_limits(
            NonZeroU64::new(soft_limit),
            streams,
            streams,
            pending,
            0,
        )
        .map(common::EndpointAdmission::Remote)
    };
    let source_admission = admission(source_soft_limit)?;
    let destination_admission = admission(destination_soft_limit)?;
    let (addresses, listening) = oneshot::channel();
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .min_message_latency(Duration::from_millis(2))
        .max_message_latency(Duration::from_millis(8))
        .rng_seed(42)
        .build();
    let source_trace = trace.clone();
    let dst_path = dst.clone();
    let source_settings = settings.clone();
    let source_host = async move {
        let (control, control_addr) = TurmoilTraceListener::bind_source().await?;
        let (data, data_addr) = TurmoilTraceListener::bind_source().await?;
        addresses
            .send((control_addr, data_addr))
            .expect("destination dropped the listening addresses");
        let control = control.accept_stream().await?;
        let (reader, writer) = control.into_split();
        let mut control_rx = BoxedRecvStream::new(Box::new(reader));
        let limits = control_rx
            .recv_object::<DirectoryLimits>()
            .await?
            .context("missing initial directory limits")?;
        let (waiting, flushes) = mpsc::unbounded_channel();
        let (return_tx, recv) = async_channel::bounded(streams.get());
        // every destination connection is already in the pool before a file can wait on it
        for _ in 0..streams.get() {
            let writer = FinalFlush {
                writer: Box::new(data.accept_stream().await?),
                decoder: DataStreamDecoder::default(),
                file: None,
                waiting: waiting.clone(),
                release: None,
            };
            return_tx
                .try_send(BoxedSendStream::new(Box::new(writer)))
                .expect("room for each configured stream");
        }
        drop(waiting);
        let endpoint = SourceEndpoint {
            root: SrcDst { src, dst: dst_path },
            settings: source_settings,
            control: Arc::new(tokio::sync::Mutex::new(BoxedSendStream::new(Box::new(
                writer,
            )))),
            replies: control_rx,
            pool: Arc::new(crate::source::AcceptingSendStreamPool { recv, return_tx }),
            limits,
            admission: source_admission,
            concurrency,
            trace: source_trace,
        };
        Box::pin(common::task_scope::scope_progress(
            Arc::new(common::progress::Progress::new()),
            common::task_scope::scope_tasks(drive(endpoint, flushes)),
        ))
        .await?;
        Ok(())
    };
    sim.client("source", source_host);
    let dest_trace = trace.clone();
    let transferred: BTreeMap<_, _> = files
        .iter()
        .copied()
        .filter(
            |(path, _)| !matches!(expected, ExpectedCopy::Unchanged { name, .. } if name == *path),
        )
        .collect();
    let file_count = transferred.len();
    let byte_count: u64 = transferred.values().map(|data| data.len() as u64).sum();
    let manifest_max_entries = files.len();
    let destination_root = dst.clone();
    sim.client("destination", async move {
        let (control, data) = listening.await?;
        let (master, _unused_master) = remote::stdio::daemon_control_channel();
        let cleanup = remote::RemoteCleanup::new()?;
        let result = Box::pin(common::task_scope::scope_progress(
            Arc::new(common::progress::Progress::new()),
            common::task_scope::scope_tasks(crate::destination::run_destination_with_transport(
                &control,
                &[data],
                "source",
                &settings,
                manifest_max_entries,
                &common::preserve::preserve_none(),
                &remote::TcpConfig::default(),
                concurrency,
                destination_admission,
                None,
                &PeerAuth::None,
                &DestinationTransport::Direct,
                &master,
                None,
                &cleanup,
                &Arc::default(),
                Arc::new(TurmoilTraceTransport(Some(dest_trace.clone()))),
            )),
        ))
        .await;
        cleanup.finish();
        dest_trace.record_dest_result(&result);
        if matches!(expected, ExpectedCopy::DisconnectAfterSibling) {
            let error = result.expect_err("destination succeeded after incomplete discovery");
            let copy = error.downcast::<common::copy::Error>()?;
            assert_eq!(copy.summary.files_copied, 1, "{:#}", copy.source);
            let [copied]: [String; 1] = dest_trace
                .received_payloads()
                .try_into()
                .expect("one sibling reached the destination before disconnect");
            assert_eq!(
                copy.summary.bytes_copied,
                std::fs::metadata(destination_root.join(copied))?.len()
            );
            return Ok(());
        }
        let (_, summary) = result?;
        assert_eq!(
            summary.files_unchanged,
            usize::from(matches!(expected, ExpectedCopy::Unchanged { .. }))
        );
        assert_eq!(summary.files_copied, file_count);
        assert_eq!(summary.bytes_copied, byte_count);
        Ok(())
    });
    sim.run()?;
    let mut delivered = trace.received_payloads();
    delivered.sort();
    if !matches!(expected, ExpectedCopy::DisconnectAfterSibling) {
        assert_eq!(
            delivered,
            transferred.keys().copied().collect::<Vec<_>>(),
            "payload identities at destination"
        );
    }
    for &(name, bytes) in files {
        let path = file_path(&dst, name);
        match expected {
            ExpectedCopy::Unchanged {
                name: unchanged,
                existing,
            } if name == unchanged => {
                assert_eq!(std::fs::read(path)?, existing, "{name}");
            }
            ExpectedCopy::DisconnectAfterSibling if !delivered.iter().any(|file| file == name) => {
                assert!(
                    !path.parent().unwrap().try_exists()?,
                    "blocked sibling directory exists"
                );
            }
            _ => assert_eq!(std::fs::read(path)?, bytes, "{name}"),
        }
    }
    Ok(trace)
}

#[expect(
    clippy::too_many_lines,
    reason = "turmoil trace scenario driving held-flush drain, failure, and sibling cancellation cases"
)]
fn run_held_flush(scenario: &str, case: Case) -> turmoil::Result {
    let files: &[(&str, &[u8])] = match case {
        Case::FailRoot => &[(".", b"root payload")],
        Case::DrainBoth | Case::CancelSibling => &[("a", b"first file"), ("b", b"second file")],
    };
    let streams = NonZeroUsize::new(files.len()).unwrap();
    let trace = run_copy(
        files,
        settings(false),
        streams,
        1024,
        1024,
        ExpectedCopy::All,
        async move |endpoint, mut flushes| {
            let source_trace = endpoint.trace.clone();
            let done = Arc::new(Notify::new());
            let observed_done = done.clone();
            let receipt_trace = source_trace.clone();
            let job_trace = source_trace.clone();
            let (result_tx, mut job_results) = mpsc::unbounded_channel();
            let hooks = Arc::new(Hooks {
                observe_directory_lifetimes: false,
                events: std::sync::Mutex::default(),
                callback: Box::new(move |event, _, _| {
                    if event == "destination_done" {
                        receipt_trace.record_source_recv_done();
                        observed_done.notify_one();
                    }
                    Box::pin(async { Ok(()) })
                }),
                observe: Some(Arc::new(move |path, event| match event {
                    SourceEvent::Admit => job_trace.record_source_event(path, event),
                    SourceEvent::Result(ok) => {
                        job_trace.record_source_event(path, event);
                        result_tx
                            .send((path.to_owned(), ok))
                            .expect("source driver dropped the results");
                    }
                    _ => {}
                })),
            });
            let mut source = Box::pin(endpoint.copy(hooks));
            let mut held = BTreeMap::new();
            tokio::select! {
                result = &mut source => panic!("source finished with its final flush held: {result:?}"),
                () = async {
                    for _ in 0..streams.get() {
                        let (path, release) = flushes.recv().await.expect("a file never reached its final flush");
                        assert!(held.insert(path, release).is_none());
                    }
                    done.notified().await;
                } => {}
            }
            assert!(
                futures::poll!(&mut source).is_pending(),
                "source finished before its file jobs"
            );
            assert!(
                !source_trace.saw_op("SourceJobResult"),
                "a file job finished while its flush was held"
            );
            let (first, release) = held.pop_first().expect("missing first flush");
            match case {
                Case::DrainBoth => {
                    release
                        .send(Ok(()))
                        .expect("source dropped the first flush");
                    tokio::select! {
                        result = &mut source => panic!("source finished after only one file job: {result:?}"),
                        job = job_results.recv() => assert_eq!(job, Some((first, true))),
                    }
                    assert!(
                        futures::poll!(&mut source).is_pending(),
                        "source lost its second file job"
                    );
                    let (_, last) = held.pop_first().expect("missing second flush");
                    last.send(Ok(())).expect("source dropped the second flush");
                }
                Case::FailRoot | Case::CancelSibling => {
                    release
                        .send(Err(io::Error::other(FLUSH_FAILURE)))
                        .expect("source dropped the failing flush");
                }
            }
            let result = source.await;
            if case == Case::CancelSibling {
                let (_, sibling) = held.pop_first().expect("missing sibling flush");
                assert!(
                    sibling.is_closed(),
                    "source returned with its sibling still live"
                );
            }
            if case == Case::DrainBoth {
                result?;
            } else {
                let error = result.expect_err("source lost its late file error");
                let io_error = error
                    .downcast_ref::<io::Error>()
                    .context("source lost its original I/O error")?;
                assert_eq!(io_error.to_string(), FLUSH_FAILURE);
            }
            Ok(())
        },
    )?;
    let snapshot = trace.snapshot(scenario);
    let source_ok = case == Case::DrainBoth;
    for &(file, _) in files {
        let mut events = vec![
            json!({"op": "SourceJobAdmit", "file": file}),
            json!({"op": "SourceSendFile", "file": file}),
            json!({"op": "DestRecvFilePayload", "file": file}),
            json!({"op": "DestSendDone"}),
            json!({"op": "SourceRecvDone"}),
        ];
        if case == Case::CancelSibling && file == "b" {
            assert!(
                snapshot["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|event| { event["op"] != "SourceJobResult" || event["file"] != file }),
                "cancelled sibling reported a file result"
            );
        } else {
            events.push(json!({"op": "SourceJobResult", "file": file, "ok": source_ok}));
        }
        events.push(json!({"op": "SourceOutcome", "ok": source_ok}));
        let positions: Vec<_> = events
            .iter()
            .map(|event| trace.event_position(event))
            .collect();
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "source drain order for {file}: {positions:?}"
        );
    }
    trace.write_if_enabled(scenario);
    Ok(())
}
