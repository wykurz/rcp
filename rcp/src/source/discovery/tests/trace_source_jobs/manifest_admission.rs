use super::{ExpectedCopy, Hooks, run_copy, settings};
use anyhow::Context as _;
use remote::protocol::DestinationMessage;
use serde_json::json;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::Notify;

#[test]
fn ready_manifest_preserves_file_while_only_sender_is_blocked() -> turmoil::Result {
    const EXISTING: &[u8] = b"saved";
    let mut settings = settings(false);
    settings.overwrite = true;
    settings.overwrite_compare.size = true;
    let trace = run_copy(
        &[("changed", b"new content"), ("kept", b"local")],
        settings,
        NonZeroUsize::MIN,
        45,
        45,
        ExpectedCopy::Unchanged {
            name: "kept",
            existing: EXISTING,
        },
        async move |mut endpoint, mut flushes| {
            let dst = endpoint.root.dst.clone();
            std::fs::create_dir(&dst)?;
            std::fs::write(dst.join("kept"), EXISTING)?;
            std::fs::write(dst.join("changed"), b"old")?;
            let (forward, released) = endpoint.hold_first_reply(|reply| match reply {
                DestinationMessage::DirectoryReleased { dst, .. } => Some(dst),
                _ => None,
            });
            let kept = endpoint.root.src.join("kept");
            let classify = Arc::new(Notify::new());
            let gate = classify.clone();
            let control_trace = endpoint.trace.clone();
            let admission_trace = endpoint.trace.clone();
            let wire_trace = endpoint.trace.clone();
            let hooks = Arc::new(Hooks {
                observe_directory_lifetimes: false,
                events: std::sync::Mutex::default(),
                callback: Box::new(move |event, path, _| {
                    if event == "destination_done" {
                        control_trace.record_source_recv_done();
                    }
                    // the classifier has released its permit. Either readdir order can reach the sender.
                    let wait = event == "classified" && path == kept;
                    let gate = gate.clone();
                    Box::pin(async move {
                        if wait {
                            gate.notified().await;
                        }
                        Ok(())
                    })
                }),
                observe: Some(Arc::new(move |path, event| {
                    admission_trace.record_source_event(path, event);
                })),
            });
            let drive = async {
                let (file, flush) = flushes
                    .recv()
                    .await
                    .context("changed file never reached its final flush")?;
                assert_eq!(file, dst.join("changed"));
                wire_trace.event_position(&json!({"op": "DestSendManifestChunk", "dir": "."}));
                classify.notify_one();
                let (directory, resume) = released
                    .await
                    .context("destination never settled both files")?;
                assert_eq!(directory, dst);
                wire_trace.event_position(
                    &json!({"op": "DestProcessLeaf", "file": "kept", "outcome": "unchanged"}),
                );
                flush
                    .send(Ok(()))
                    .expect("changed sender still holds its flush");
                resume
                    .send(super::ReplyAction::Forward)
                    .expect("source still receives directory releases");
                anyhow::Ok(())
            };
            tokio::try_join!(endpoint.copy(hooks), forward, drive)?;
            Ok(())
        },
    )?;
    trace.write_if_enabled("ready_manifest_preserves_file_while_only_sender_is_blocked");
    Ok(())
}
