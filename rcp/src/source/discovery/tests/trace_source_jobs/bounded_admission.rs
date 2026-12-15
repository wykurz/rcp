//! Real source and destination work while a reserved directory's Ready and a data stream are held.

use super::{ExpectedCopy, Hooks, ReplyAction, run_copy, settings};
use crate::tla_trace::SourceEvent;
use anyhow::Context as _;
use remote::protocol::DestinationMessage;
use serde_json::json;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::mpsc;

const PARENT: &str = "a/b/c";
const FILES: &[(&str, &[u8])] = &[
    ("a/b/c/one", b"first payload"),
    ("a/b/c/two", b"second payload"),
    ("a/b/c/three", b"third payload"),
];

#[test]
fn bounded_admission_waits_for_ready() -> turmoil::Result {
    run_bounded("bounded_admission_waits_for_ready", 1, 45)
}

#[test]
fn bounded_admission_waits_for_stream() -> turmoil::Result {
    run_bounded("bounded_admission_waits_for_stream", 2, 49)
}

#[expect(
    clippy::too_many_lines,
    reason = "turmoil trace scenario driving bounded admission waits and verifying trace order"
)]
fn run_bounded(scenario: &str, pending: usize, soft_limit: u64) -> turmoil::Result {
    // both peers resolve P=4, W=1, E=1. The negotiated N=2 or 3 reduces Q to 1 or 2.
    let trace = run_copy(
        FILES,
        settings(false),
        NonZeroUsize::MIN,
        soft_limit,
        soft_limit,
        ExpectedCopy::All,
        async move |mut endpoint, mut flushes| {
            let parent = endpoint.root.dst.join(PARENT);
            let gated = parent.clone();
            let (forward, reply_held) = endpoint.hold_first_reply(move |reply| match reply {
                DestinationMessage::DirectoryReady { dst, .. } if dst == &gated => Some(dst),
                _ => None,
            });
            let (observed, mut events) = mpsc::unbounded_channel();
            let source_trace = endpoint.trace.clone();
            let done_trace = endpoint.trace.clone();
            let hooks = Arc::new(Hooks {
                observe_directory_lifetimes: false,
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
                        SourceEvent::WaitPermit | SourceEvent::WaitReady | SourceEvent::WaitStream
                    ) {
                        observed
                            .send((path.to_owned(), event))
                            .expect("pressure driver is live");
                    }
                })),
            });
            let drive = async {
                let mut waiting_ready = BTreeSet::new();
                let mut waiting_permit = None;
                while waiting_ready.len() < pending || waiting_permit.is_none() {
                    let (file, event) = events
                        .recv()
                        .await
                        .context("source stopped before reaching capacity")?;
                    assert_eq!(
                        file.parent(),
                        Some(parent.as_path()),
                        "wait outside gated directory"
                    );
                    match event {
                        SourceEvent::WaitPermit => assert!(waiting_permit.replace(file).is_none()),
                        SourceEvent::WaitReady => assert!(waiting_ready.insert(file)),
                        _ => anyhow::bail!("worker requested stream before parent Ready"),
                    }
                }
                assert!(
                    !waiting_ready.contains(&waiting_permit.unwrap()),
                    "unadmitted job waited for Ready"
                );
                let (_, resume) = reply_held
                    .await
                    .context("peer never sent the gated Ready")?;
                resume
                    .send(ReplyAction::Forward)
                    .expect("Ready relay is live");
                let (owner, flush) = flushes
                    .recv()
                    .await
                    .context("no file reached its payload flush")?;
                assert!(
                    waiting_ready.contains(&owner),
                    "unadmitted file obtained the first stream"
                );
                if pending > 1 {
                    let (waiting, event) =
                        events.recv().await.context("missing contending worker")?;
                    assert_eq!(event, SourceEvent::WaitStream);
                    assert!(
                        waiting_ready.contains(&waiting) && waiting != owner,
                        "stream owner {owner:?}, waiter {waiting:?}"
                    );
                }
                flush.send(Ok(())).expect("stream owner dropped its gate");
                while let Some((_, flush)) = flushes.recv().await {
                    flush
                        .send(Ok(()))
                        .expect("source dropped its payload flush");
                }
                anyhow::Ok(())
            };
            tokio::try_join!(endpoint.copy(hooks), forward, drive)?;
            Ok(())
        },
    )?;
    let snapshot = trace.snapshot(scenario);
    assert_eq!(snapshot["config"]["pending_limit"], pending);
    assert_eq!(snapshot["config"]["stream_limit"], 1);
    assert_eq!(snapshot["config"]["scan_limit"], 1);
    assert_eq!(snapshot["config"]["normal_limit"], pending + 1);
    assert_eq!(snapshot["config"]["reserve_limit"], pending + 1);
    let registered = trace.event_position(&json!({"op": "SourceRegisterBegin", "dir": PARENT}));
    let begun =
        trace.event_position(&json!({"op": "DestRecvBegin", "dir": PARENT, "class": "Reserve"}));
    let ready = trace.event_position(&json!({"op": "SourceRecvReady", "dir": PARENT}));
    assert!(
        registered < begun && begun < ready,
        "reserved parent must be registered before Ready"
    );
    for &(file, _) in FILES {
        let positions = [
            json!({"op": "SourceJobAdmit", "file": file}),
            json!({"op": "SourceAcquireStream", "file": file}),
            json!({"op": "SourceReleaseStream", "file": file}),
            json!({"op": "SourceJobResult", "file": file, "ok": true}),
            json!({"op": "SourceOutcome", "ok": true}),
        ]
        .map(|event| trace.event_position(&event));
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "ownership order for {file}: {positions:?}"
        );
        assert!(
            ready < positions[1],
            "stream borrowed before parent Ready for {file}"
        );
    }
    trace.event_position(&json!({"op": "SourceRecvDone"}));
    trace.event_position(&json!({"op": "DestOutcome", "ok": true}));
    trace.write_if_enabled(scenario);
    Ok(())
}
