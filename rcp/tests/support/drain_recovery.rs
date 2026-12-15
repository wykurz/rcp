//! A directory copy with two distinct files on one pooled data connection. Both runs use the
//! same source tree and stop the receiver partway through discarding its first file.

use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use super::{PlanBuilder, ThreeHostConfig, run_three_host_sim, tla_trace};
use bytes::Bytes;
use remote::protocol::{File, FilePayloadMode, RcpdResult, RcpdRole};
use remote::streams::{BoxedRead, BoxedWrite};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncReadExt as _, ReadBuf};
use tokio_util::io::StreamReader;
use tokio_util::sync::CancellationToken;

pub(super) const SPAN_NAME: &str = "destination.file.drain";
const FILES: [(&str, usize, u8); 2] = [("left.bin", 12_289, 31), ("right.bin", 18_433, 193)];
const ORIGINAL: &[u8] = b"existing destination must survive";
const PREFIX: usize = 257;

#[derive(Clone, Copy)]
pub(super) enum StreamKind {
    Control,
    Data,
}

pub(super) struct DrainProbe {
    trace: tla_trace::TransferTraceRecorder,
    dst: PathBuf,
    rejected: OnceLock<PathBuf>,
    pub(super) span: OnceLock<tracing::Id>,
    in_drain: AtomicBool,
    cut_eof_reads: AtomicUsize,
    release: CancellationToken,
    interrupt: bool,
}

/// Supplies EOF to the interrupted discard. A second nonempty read exposes an attempt to read
/// another header on the same corrupted stream, even if the transfer eventually fails.
struct CutEof(Arc<DrainProbe>);

impl AsyncRead for CutEof {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if buf.remaining() > 0 {
            self.0.cut_eof_reads.fetch_add(1, Ordering::Relaxed);
        }
        Poll::Ready(Ok(()))
    }
}

impl DrainProbe {
    pub(super) fn enter_or_exit(&self, span: &tracing::Id, entered: bool) {
        if self.span.get() == Some(span) {
            self.in_drain.store(entered, Ordering::Relaxed);
        }
    }

    pub(super) fn daemon_outcome(&self, role: RcpdRole, result: &RcpdResult) {
        let ok = matches!(result, RcpdResult::Success { .. });
        match role {
            RcpdRole::Source => self.trace.record_source_outcome(ok),
            RcpdRole::Destination => self.trace.record_dest_outcome(ok),
        }
    }

    pub(super) fn tap(
        self: Arc<Self>,
        kind: StreamKind,
        read: BoxedRead,
        write: BoxedWrite,
    ) -> (BoxedRead, BoxedWrite) {
        match kind {
            StreamKind::Control => self.trace.tap_destination_control(read, write, false),
            StreamKind::Data => {
                self.trace.record_data_stream_opened();
                let trace = self.trace.clone();
                (
                    trace.tap_destination_data(self.gate_first_file(read)),
                    write,
                )
            }
        }
    }

    async fn reject_first_header(&self, read: &mut BoxedRead) -> std::io::Result<Vec<u8>> {
        let len = read.read_u32().await?;
        assert!(len < 64 * 1024, "unexpected fixture header length {len}");
        let mut frame = len.to_be_bytes().to_vec();
        frame.resize(4 + len as usize, 0);
        read.read_exact(&mut frame[4..]).await?;
        let header = remote::streams::RecvStream::new(frame.as_slice())
            .recv_object::<File>()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(header.payload_mode, FilePayloadMode::Raw);
        assert!(header.size > PREFIX as u64);
        assert!(FILES.iter().any(|(name, size, _)| {
            header.dst == self.dst.join(name) && header.size == *size as u64
        }));
        // install the collision before the daemon receives this first header.
        // either fixture may arrive first, irrespective of readdir and scheduling.
        let mut original = std::fs::File::create_new(&header.dst)?;
        std::io::Write::write_all(&mut original, ORIGINAL)?;
        self.rejected.set(header.dst).expect("single data stream");
        Ok(frame)
    }

    fn gate_first_file(self: Arc<Self>, read: BoxedRead) -> BoxedRead {
        enum Stage {
            Header,
            Prefix,
            MidDrain,
            Remainder,
        }
        let cut = self.interrupt.then(|| CutEof(self.clone()));
        let chunks =
            futures::stream::try_unfold((read, Stage::Header), move |(mut read, stage)| {
                let probe = self.clone();
                async move {
                    let (bytes, next) = match stage {
                        Stage::Header => {
                            (probe.reject_first_header(&mut read).await?, Stage::Prefix)
                        }
                        Stage::Prefix => {
                            // stream chunks are delivered one at a time: FramedRead cannot read
                            // ahead into the body while decoding the header.
                            assert!(
                                probe.in_drain.load(Ordering::Relaxed),
                                "first payload read outside the receiver's discard"
                            );
                            let mut prefix = vec![0; PREFIX];
                            read.read_exact(&mut prefix).await?;
                            (prefix, Stage::MidDrain)
                        }
                        Stage::MidDrain | Stage::Remainder => {
                            if matches!(stage, Stage::MidDrain) {
                                // this read request is the receiver asking for more after consuming
                                // the entire prefix. Keep the control connection independently live.
                                assert!(
                                    probe.in_drain.load(Ordering::Relaxed),
                                    "left the discard before its cut point"
                                );
                                probe
                                    .trace
                                    .record_drain_progress(probe.rejected.get().unwrap(), PREFIX);
                                probe.release.cancelled().await;
                                if probe.interrupt {
                                    return Ok(None);
                                }
                            }
                            let mut bytes = vec![0; 8192];
                            let n = read.read(&mut bytes).await?;
                            if n == 0 {
                                return Ok(None);
                            }
                            bytes.truncate(n);
                            (bytes, Stage::Remainder)
                        }
                    };
                    Ok::<_, std::io::Error>(Some((Bytes::from(bytes), (read, next))))
                }
            });
        let reader = StreamReader::new(Box::pin(chunks));
        match cut {
            Some(eof) => Box::new(reader.chain(eof)),
            None => Box::new(reader),
        }
    }
}

fn run_drain_recovery_scenario(
    src: &std::path::Path,
    dst: PathBuf,
    interrupted: bool,
) -> (Arc<DrainProbe>, super::ThreeHostRun) {
    let mut plan = PlanBuilder::new(src.to_path_buf(), dst.clone());
    plan.max_connections = 1;
    plan.no_encryption = true;
    let mut cfg = ThreeHostConfig::new(plan.build());
    let probe = Arc::new(DrainProbe {
        trace: tla_trace::TransferTraceRecorder::new(dst.clone(), false, false, false),
        dst,
        rejected: OnceLock::new(),
        span: OnceLock::new(),
        in_drain: AtomicBool::new(false),
        cut_eof_reads: AtomicUsize::new(0),
        release: CancellationToken::new(),
        interrupt: interrupted,
    });
    cfg.source_faults.drain = Some(probe.clone());
    cfg.dest_faults.drain = Some(probe.clone());
    probe
        .trace
        .register_input_files(&FILES.map(|(name, _, _)| name));
    let run = run_three_host_sim(cfg, |_, _, _| {
        if probe.trace.saw_op("DestDrainProgress")
            && probe.trace.saw_op("DestRecvDiscoveryComplete")
        {
            probe.release.cancel();
        }
    });
    (probe, run)
}

fn assert_drain_trace_and_emit(
    scenario: &str,
    interrupted: bool,
    probe: &DrainProbe,
    drain_file: &str,
    sibling: &str,
    (drain_size, sibling_size): (u64, u64),
    (ok, summary, sibling_exists, sibling_matches, rejected_unchanged): (
        bool,
        &common::copy::Summary,
        bool,
        bool,
        bool,
    ),
) {
    let trace = &probe.trace;
    assert_eq!(trace.data_streams_opened(), 1);
    assert_eq!(trace.file_payload_mode(sibling).is_some(), !interrupted);
    assert_eq!(trace.saw_op("DestSendDone"), !interrupted);
    assert_eq!(trace.saw_op("ControlDestEOF"), interrupted);
    assert_eq!(trace.saw_op("DestShortData"), interrupted);
    if interrupted {
        assert!(trace.received_payloads().is_empty());
    } else {
        assert_eq!(trace.received_payloads(), [drain_file, sibling]);
    }
    let terminal = if interrupted {
        "DestShortData"
    } else {
        "DestRecvFilePayload"
    };
    let terminal = trace.event_position(&json!({"op":terminal, "file":drain_file}));
    if interrupted {
        assert_eq!(
            probe.cut_eof_reads.load(Ordering::Relaxed),
            1,
            "receiver must abandon this stream after the interrupted discard returns EOF"
        );
        let closed = trace.event_position(&json!({"op":"ControlDestEOF"}));
        let source_failed = trace.event_position(&json!({"op":"SourceOutcome", "ok":false}));
        assert!(
            terminal < closed && closed < source_failed,
            "short data must close destination control before the source reports failure"
        );
    }
    assert!(trace.event_position(&json!({"op":"DestRecvEnd", "dir":".", "count":2})) < terminal);
    assert!(
        trace.event_position(&json!({"op":"DestRecvDiscoveryComplete", "has_root":true}))
            < terminal
    );
    let mut snapshot = trace.snapshot(scenario);
    let config = &mut snapshot["config"];
    config["drain_file"] = json!(drain_file);
    config["sibling_file"] = json!(sibling);
    config["drain_size"] = json!(drain_size);
    config["sibling_size"] = json!(sibling_size);
    config["data_streams"] = json!(trace.data_streams_opened());
    snapshot["events"].as_array_mut().unwrap().push(json!({
        "op": "DrainCopyResult", "ok": ok,
        "files_copied": summary.files_copied, "bytes_copied": summary.bytes_copied,
        "sibling_exists": sibling_exists, "sibling_matches": sibling_matches,
        "rejected_unchanged": rejected_unchanged,
    }));
    tla_trace::output::write_trace_if_enabled("transfer", scenario, &snapshot);
}

fn verify_drain_recovery_scenario(
    src: &std::path::Path,
    dst: &std::path::Path,
    scenario: &str,
    interrupted: bool,
    probe: &DrainProbe,
    run: super::ThreeHostRun,
) {
    assert!(
        probe.release.is_cancelled(),
        "never reached the drain and discovery barrier"
    );
    assert_eq!(run.active_daemons, 0);
    assert_eq!(run.daemon_outcomes.len(), 2);
    for (role, result) in &run.daemon_outcomes {
        assert_eq!(
            matches!(result, RcpdResult::Success { .. }),
            *role == RcpdRole::Source && !interrupted,
            "{role:?}: {result:?}"
        );
    }
    let rejected = probe.rejected.get().unwrap();
    let (sibling, _, _) = FILES
        .iter()
        .find(|(name, _, _)| !rejected.ends_with(name))
        .unwrap();
    let sibling_path = dst.join(sibling);
    let sibling_payload = std::fs::read(src.join(sibling)).unwrap();
    let sibling_size = sibling_payload.len() as u64;
    let sibling_exists = match std::fs::symlink_metadata(&sibling_path) {
        Ok(metadata) => {
            assert!(metadata.is_file(), "sibling must be a regular file");
            true
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => panic!("checking sibling: {err:#}"),
    };
    let sibling_matches = sibling_exists && std::fs::read(sibling_path).unwrap() == sibling_payload;
    let rejected_unchanged = std::fs::read(rejected).unwrap() == ORIGINAL;
    let drain_file = rejected.strip_prefix(dst).unwrap().to_str().unwrap();
    let drain_size = std::fs::metadata(src.join(drain_file)).unwrap().len();
    let result = run.master_outcome.unwrap().result;
    let ok = result.is_ok();
    let error = result.expect_err(scenario);
    let summary = &error.downcast_ref::<common::copy::Error>().unwrap().summary;
    assert!(rejected_unchanged);
    assert_eq!(sibling_exists, !interrupted);
    assert_eq!(sibling_matches, !interrupted);
    assert_eq!(summary.files_copied, usize::from(!interrupted));
    assert_eq!(
        summary.bytes_copied,
        if interrupted { 0 } else { sibling_size }
    );
    if !interrupted {
        let message = format!("{error:#}");
        assert!(
            message.contains(drain_file) && message.contains("already exists"),
            "{message}"
        );
    }
    assert_drain_trace_and_emit(
        scenario,
        interrupted,
        probe,
        drain_file,
        sibling,
        (drain_size, sibling_size),
        (
            ok,
            summary,
            sibling_exists,
            sibling_matches,
            rejected_unchanged,
        ),
    );
}

#[test]
fn rejected_file_drain_recovers_the_sibling_only_if_the_stream_stays_aligned() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("src");
    std::fs::create_dir(&src).unwrap();
    for (name, len, seed) in FILES {
        let payload: Vec<_> = (0u8..=u8::MAX)
            .cycle()
            .take(len)
            .map(|i| seed.wrapping_add(i))
            .collect();
        std::fs::write(src.join(name), payload).unwrap();
    }
    for (scenario, interrupted) in [
        ("rejected_file_drain_completes", false),
        ("rejected_file_drain_interrupted", true),
    ] {
        let dst = temp.path().join(scenario);
        let (probe, run) = run_drain_recovery_scenario(&src, dst.clone(), interrupted);
        verify_drain_recovery_scenario(&src, &dst, scenario, interrupted, &probe, run);
    }
}
