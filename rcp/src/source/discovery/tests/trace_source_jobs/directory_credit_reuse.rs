//! Reserved sibling admission waits for both credit owners or ends on control disconnect.

use super::{ExpectedCopy, Hooks, ReplyAction, run_copy, settings};
use crate::tla_trace::SourceEvent;
use anyhow::Context as _;
use remote::protocol::{DestinationMessage, DirectoryClass};
use serde_json::json;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::mpsc;

const FILES: &[(&str, &[u8])] = &[
    ("normal/lane/left/payload", b"left sibling"),
    ("normal/lane/right/payload", b"right sibling"),
];

#[test]
fn directory_credit_reuse_waits_for_local_close() -> turmoil::Result {
    run_siblings(
        "directory_credit_reuse_waits_for_local_close",
        Case::LocalClose,
    )
}

#[test]
fn directory_credit_reuse_waits_for_peer_release() -> turmoil::Result {
    run_siblings(
        "directory_credit_reuse_waits_for_peer_release",
        Case::PeerRelease,
    )
}

#[test]
fn directory_credit_reuse_while_dereferenced_job_is_running() -> turmoil::Result {
    run_siblings(
        "directory_credit_reuse_while_dereferenced_job_is_running",
        Case::DereferencedJob,
    )
}

#[test]
fn directory_credit_disconnect_while_sibling_waits() -> turmoil::Result {
    run_siblings(
        "directory_credit_disconnect_while_sibling_waits",
        Case::Disconnect,
    )
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Case {
    LocalClose,
    PeerRelease,
    DereferencedJob,
    Disconnect,
}

async fn wait_for_sibling(
    events: &mut mpsc::UnboundedReceiver<(PathBuf, SourceEvent)>,
    owner: &Path,
    other: &Path,
    first_condition: SourceEvent,
) -> anyhow::Result<()> {
    let mut waiting = false;
    let mut first = false;
    while !waiting || !first {
        let (path, event) = events
            .recv()
            .await
            .context("source stopped before sibling reuse")?;
        if event == SourceEvent::WaitDirectory {
            assert_eq!(path, other, "unexpected reserved directory waiter");
            waiting = true;
        } else if event == first_condition && path == owner {
            first = true;
        }
    }
    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "turmoil trace scenario covering local-close, peer-release, dereferenced, and disconnect credit reuse"
)]
fn run_siblings(scenario: &str, case: Case) -> turmoil::Result {
    // the destination offers N=R=3; the source has N=R=2, W=Q=E=1
    let trace = run_copy(
        FILES,
        settings(case == Case::DereferencedJob),
        NonZeroUsize::MIN,
        45,
        49,
        if case == Case::Disconnect {
            ExpectedCopy::DisconnectAfterSibling
        } else {
            ExpectedCopy::All
        },
        async move |mut endpoint, mut flushes| {
            let lane = endpoint.root.dst.join("normal/lane");
            let [left, right] = ["left", "right"].map(|name| lane.join(name));
            let (forward, peer_release) = endpoint.hold_first_reply(move |reply| match reply {
                DestinationMessage::DirectoryReleased { dst, .. }
                    if case != Case::LocalClose && dst.parent() == Some(lane.as_path()) =>
                {
                    Some(dst)
                }
                _ => None,
            });
            let source_trace = endpoint.trace.clone();
            let done_trace = endpoint.trace.clone();
            let (observed, mut events) = mpsc::unbounded_channel();
            let hooks = Arc::new(Hooks {
                observe_directory_lifetimes: true,
                events: std::sync::Mutex::default(),
                callback: Box::new(move |event, _, _| {
                    if event == "destination_done" {
                        done_trace.record_source_recv_done();
                    }
                    Box::pin(async { Ok(()) })
                }),
                observe: Some(Arc::new(move |path, event| {
                    source_trace.record_source_event(path, event);
                    if matches!(
                        event,
                        SourceEvent::WaitDirectory
                            | SourceEvent::RecvRelease
                            | SourceEvent::DropDirectoryDescriptors
                            | SourceEvent::AcquireDirectory(DirectoryClass::Reserve)
                    ) {
                        let _ = observed.send((path.to_owned(), event));
                    }
                })),
            });
            let drive = async {
                let (file, flush) = flushes
                    .recv()
                    .await
                    .context("no sibling payload reached its final flush")?;
                let owner = file.parent().context("payload missing its directory")?;
                let other = if owner == left {
                    &right
                } else {
                    assert_eq!(owner, right);
                    &left
                };
                let finish_file = || {
                    flush
                        .send(Ok(()))
                        .expect("source dropped its payload flush");
                };
                match case {
                    Case::LocalClose => {
                        // the bytes reached the peer, but the file job still owns its parent
                        wait_for_sibling(&mut events, owner, other, SourceEvent::RecvRelease)
                            .await?;
                        finish_file();
                    }
                    Case::PeerRelease | Case::DereferencedJob | Case::Disconnect => {
                        let (path, resume) = peer_release
                            .await
                            .context("peer never released a sibling")?;
                        assert_eq!(path, owner);
                        let release_peer = async {
                            wait_for_sibling(
                                &mut events,
                                owner,
                                other,
                                SourceEvent::DropDirectoryDescriptors,
                            )
                            .await?;
                            let action = if case == Case::Disconnect {
                                ReplyAction::Disconnect
                            } else {
                                ReplyAction::Forward
                            };
                            resume.send(action).expect("source control relay is live");
                            anyhow::Ok(())
                        };
                        if case == Case::DereferencedJob {
                            // a path-only job keeps its file and stream, but no parent directory fd
                            release_peer.await?;
                            loop {
                                let (path, event) = events
                                    .recv()
                                    .await
                                    .context("source stopped before sibling acquisition")?;
                                if &path == other
                                    && event
                                        == SourceEvent::AcquireDirectory(DirectoryClass::Reserve)
                                {
                                    break;
                                }
                            }
                            finish_file();
                        } else {
                            finish_file();
                            release_peer.await?;
                        }
                    }
                }
                if case == Case::Disconnect {
                    return Ok(());
                }
                let (file, flush) = flushes
                    .recv()
                    .await
                    .context("sibling did not reuse the returned credit")?;
                assert_eq!(file.parent(), Some(other.as_path()));
                flush
                    .send(Ok(()))
                    .expect("sibling dropped its payload flush");
                anyhow::Ok(())
            };
            let source = async {
                let result = endpoint.copy(hooks).await;
                if case == Case::Disconnect {
                    let error = result.expect_err("source succeeded without the held release");
                    assert_eq!(
                        error.root_cause().to_string(),
                        "destination closed control before DestinationDone",
                        "{error:#}"
                    );
                    Ok(())
                } else {
                    result
                }
            };
            tokio::try_join!(source, forward, drive)?;
            Ok(())
        },
    )?;
    let snapshot = trace.snapshot(scenario);
    let config = &snapshot["config"];
    assert_eq!(config["observe_directory_lifetimes"], true);
    assert_eq!(config["dereference"], case == Case::DereferencedJob);
    for (name, expected) in [
        ("pending_limit", 1),
        ("stream_limit", 1),
        ("scan_limit", 1),
        ("source_normal_limit", 2),
        ("source_reserve_limit", 2),
        ("normal_limit", 3),
        ("reserve_limit", 3),
    ] {
        assert_eq!(config[name], expected, "{name}");
    }
    if case == Case::Disconnect {
        let eof = trace.event_position(&json!({"op": "ControlDestEOF"}));
        let events = snapshot["events"].as_array().expect("trace events");
        let waiting = events[..eof]
            .iter()
            .find(|e| e["op"] == "SourceWaitDirectory")
            .expect("scanner waited before EOF");
        let other = &waiting["dir"];
        assert!(
            !events
                .iter()
                .any(|e| e["dir"] == *other && e["op"] == "SourceAcquireDirectory")
        );
        assert!(
            !trace.saw_op("SourceRecvRelease")
                && !trace.saw_op("DestSendDone")
                && !trace.saw_op("SourceRecvDone")
        );
        for op in ["SourceOutcome", "DestOutcome"] {
            assert!(eof < trace.event_position(&json!({"op": op, "ok": false})));
        }
        trace.write_if_enabled(scenario);
        return Ok(());
    }
    let [first, second]: [String; 2] = trace
        .received_payloads()
        .try_into()
        .expect("two sibling payloads");
    let owner = first
        .strip_suffix("/payload")
        .expect("first payload directory");
    let other = second
        .strip_suffix("/payload")
        .expect("second payload directory");
    let close =
        trace.event_position(&json!({"op": "SourceDropDirectoryDescriptors", "dir": owner}));
    let release = trace.event_position(&json!({"op": "SourceRecvRelease", "dir": owner}));
    let wait = trace.event_position(&json!({"op": "SourceWaitDirectory", "dir": other}));
    let returned = trace.event_position(&json!({"op": "SourceReturnDirectory", "dir": owner}));
    let acquired = trace
        .event_position(&json!({"op": "SourceAcquireDirectory", "dir": other, "class": "Reserve"}));
    let (earlier, later) = match case {
        Case::LocalClose => (release, close),
        Case::PeerRelease | Case::DereferencedJob => (close, release),
        Case::Disconnect => unreachable!("disconnect does not reuse the credit"),
    };
    assert!(
        earlier < later && wait < later && later < returned && returned < acquired,
        "credit reuse order for {owner} and {other}: first={earlier}, last={later}, wait={wait}, return={returned}, acquire={acquired}"
    );
    if case == Case::DereferencedJob {
        let result =
            trace.event_position(&json!({"op": "SourceJobResult", "file": first, "ok": true}));
        assert!(
            acquired < result,
            "sibling acquired after the path-only file job finished"
        );
    }
    trace.write_if_enabled(scenario);
    Ok(())
}
