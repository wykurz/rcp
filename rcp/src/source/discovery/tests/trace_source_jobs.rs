//! Source file-job conformance while the receiver finishes ahead of the sender's last flush.
use super::trace_teardown::{TurmoilTraceListener, TurmoilTraceTransport};
use super::{Fatal, FileJobEvent, HOOKS, Hooks, SrcDst, run, settings};
use crate::tla_trace::{DataStreamDecoder, DataWireEvent, TransferTraceRecorder};
use anyhow::Context as _;
use remote::protocol::{DestinationTransport, DirectoryLimits, PeerAuth};
use remote::streams::{BoxedRead, BoxedWrite, RecvStream, SendStream};
use serde_json::json;
use std::collections::BTreeMap;
use std::future::Future as _;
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
fn admission_identifies_files_without_a_wire_record() {
    let root = PathBuf::from("/destination");
    let trace = TransferTraceRecorder::new(root.clone(), false, false, false);
    trace.observe_source_jobs(&["parent/file"]);
    let file = root.join("parent/file");
    trace.record_source_job_admit(&file);
    trace.record_source_job_result(&file, false);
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

fn run_held_flush(scenario: &str, case: Case) -> turmoil::Result {
    let temp = tempfile::tempdir()?;
    let src = temp.path().join("source");
    let dst = temp.path().join("destination");
    let files: &[(&str, &[u8])] = match case {
        Case::FailRoot => &[(".", b"root payload")],
        Case::DrainBoth | Case::CancelSibling => &[("a", b"first file"), ("b", b"second file")],
    };
    if files.len() > 1 {
        std::fs::create_dir(&src)?;
    }
    for &(name, bytes) in files {
        std::fs::write(file_path(&src, name), bytes)?;
    }
    let trace = TransferTraceRecorder::new(dst.clone(), false, false, false);
    trace.observe_source_jobs(&files.iter().map(|(name, _)| *name).collect::<Vec<_>>());
    let one = NonZeroUsize::MIN;
    let streams = NonZeroUsize::new(files.len()).unwrap();
    let concurrency = remote::resolve_remote_concurrency(
        common::ConcurrencyLimit::Limited(streams),
        streams,
        NonZeroUsize::new(4).unwrap(),
    )?;
    let pending = concurrency.max_pending_files();
    let admission = common::EndpointAdmission::Remote(common::RemoteResources::for_limits(
        NonZeroU64::new(1024),
        streams,
        streams,
        pending,
        0,
    )?);
    let (addresses, listening) = oneshot::channel();
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(60))
        .min_message_latency(Duration::from_millis(2))
        .max_message_latency(Duration::from_millis(8))
        .rng_seed(42)
        .build();
    let source_trace = trace.clone();
    let dst_path = dst.clone();
    let source_host = async move {
        let (control, control_addr) = TurmoilTraceListener::bind_source().await?;
        let (data, data_addr) = TurmoilTraceListener::bind_source().await?;
        addresses
            .send((control_addr, data_addr))
            .expect("destination dropped the listening addresses");
        let control = control.accept_stream().await?;
        let (reader, writer) = control.into_split();
        let mut control_rx = RecvStream::new(Box::new(reader) as BoxedRead);
        let limits = control_rx
            .recv_object::<DirectoryLimits>()
            .await?
            .context("missing initial directory limits")?;
        let (waiting, mut flushes) = mpsc::unbounded_channel();
        let (return_tx, recv) = async_channel::bounded(streams.get());
        let pool = Arc::new(crate::source::AcceptingSendStreamPool {
            recv,
            return_tx: return_tx.clone(),
        });
        let accept = async move {
            for _ in 0..streams.get() {
                let stream = data.accept_stream().await?;
                let writer = FinalFlush {
                    writer: Box::new(stream),
                    decoder: DataStreamDecoder::default(),
                    file: None,
                    waiting: waiting.clone(),
                    release: None,
                };
                return_tx
                    .send(SendStream::new(Box::new(writer) as BoxedWrite))
                    .await
                    .ok()
                    .context("source closed its data pool")?;
            }
            anyhow::Ok(())
        };
        let done = Arc::new(Notify::new());
        let observed_done = done.clone();
        let receipt_trace = source_trace.clone();
        let job_trace = source_trace.clone();
        let (result_tx, mut job_results) = mpsc::unbounded_channel();
        let hooks = Arc::new(Hooks {
            events: Default::default(),
            callback: Box::new(move |event, _, _| {
                if event == "destination_done" {
                    receipt_trace.record_source_recv_done();
                    observed_done.notify_one();
                }
                Box::pin(async { Ok(()) })
            }),
            file_job: Some(Box::new(move |path, event| match event {
                FileJobEvent::Admit => job_trace.record_source_job_admit(path),
                FileJobEvent::Result(ok) => {
                    job_trace.record_source_job_result(path, ok);
                    result_tx
                        .send((path.to_owned(), ok))
                        .expect("source driver dropped the results");
                }
            })),
        });
        let copy = run(
            settings(false),
            Default::default(),
            SrcDst { src, dst: dst_path },
            Arc::new(tokio::sync::Mutex::new(SendStream::new(
                Box::new(writer) as BoxedWrite
            ))),
            control_rx,
            pool,
            Arc::new(Fatal::new(Default::default())),
            one.get(),
            pending.get(),
            admission,
            common::FilesInFlightSource::Automatic,
            limits,
            Arc::default(),
        );
        let mut source = Box::pin(common::task_scope::scope_progress(
            Arc::new(common::progress::Progress::new()),
            common::task_scope::scope_tasks(HOOKS.scope(hooks, copy)),
        ));
        let drive = async {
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
            source_trace.record_source_outcome(result.is_ok());
            if case == Case::CancelSibling {
                let (_, sibling) = held.pop_first().expect("missing sibling flush");
                assert!(
                    sibling.is_closed(),
                    "source returned with its sibling still live"
                );
            }
            if case != Case::DrainBoth {
                let error = result.expect_err("source lost its late file error");
                let cause = error
                    .downcast_ref::<io::Error>()
                    .context("source lost its original I/O error")?;
                assert_eq!(cause.to_string(), FLUSH_FAILURE);
            } else {
                result?;
            }
            anyhow::Ok(())
        };
        tokio::try_join!(accept, drive)?;
        Ok(())
    };
    sim.client("source", source_host);
    let dest_trace = trace.clone();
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
                &settings(false),
                false,
                0,
                &common::preserve::preserve_none(),
                &remote::TcpConfig::default(),
                concurrency,
                admission,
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
        let (_, summary) = result?;
        assert_eq!(summary.files_copied, files.len());
        assert_eq!(
            summary.bytes_copied,
            files.iter().map(|(_, data)| data.len() as u64).sum::<u64>()
        );
        Ok(())
    });
    sim.run()?;
    let snapshot = trace.snapshot(scenario);
    let source_ok = case == Case::DrainBoth;
    for &(file, bytes) in files {
        assert_eq!(std::fs::read(file_path(&dst, file))?, bytes);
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
            .into_iter()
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
