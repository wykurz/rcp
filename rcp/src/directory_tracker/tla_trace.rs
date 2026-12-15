//! Records the destination tracker's state at its actual transitions for TLA+ replay.
//!
//! Each observation reads [`DirectoryTracker`] under its mutex after the operation. It records the
//! affected directory's phase, its own and its parent's child counts, and the pending acknowledgement.
//! Discovery, root completion, close, collected errors and tracker completion are sampled together.
//!
//! Rejection and commit retire a child and can immediately claim its parent under the same lock.
//! Their snapshot is taken after the real child count advances, while the parent's pending record
//! still holds the count. The subsequent claim has its own snapshot.

use super::{DirectoryPhase, DirectoryRecord, DirectoryTracker, SharedDirectoryTracker};
use crate::tla_trace::output;
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Serialize)]
#[serde(tag = "op")]
pub(super) enum Operation {
    Admit,
    Secure,
    Ready,
    End { count: usize },
    Leaf,
    Claim,
    Collect,
    Commit,
    Reject,
    Skipped,
    Discover,
    Cancel,
    Fatal,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "fields mirror TLA+ boolean state variables in serialized trace events"
)]
#[derive(Serialize)]
struct Event {
    #[serde(flatten)]
    op: Operation,
    dir: String,
    phase: &'static str,
    processed: Option<usize>,
    parent_processed: Option<usize>,
    root_complete: bool,
    discovered: bool,
    closing: bool,
    collected: bool,
    ack_pending: bool,
    done: bool,
}

pub(super) struct Trace {
    root: PathBuf,
    parent: BTreeMap<String, String>,
    events: Vec<Event>,
    settling: Option<(Operation, PathBuf)>,
}
impl Trace {
    fn id(&self, path: &Path) -> String {
        let relative = path.strip_prefix(&self.root).expect("tracker fixture path");
        if relative.as_os_str().is_empty() {
            "root".to_owned()
        } else {
            format!("root/{}", relative.to_str().expect("UTF-8 fixture names"))
        }
    }
}

impl SharedDirectoryTracker {
    pub(super) fn start_trace(&self, root: &Path) {
        if output::trace_output_dir().is_some() {
            self.with_state(|state| {
                state.tla_trace = Some(Trace {
                    root: root.to_owned(),
                    parent: BTreeMap::new(),
                    events: Vec::new(),
                    settling: None,
                });
            });
        }
    }
    pub(super) fn write_trace(&self, scenario: &str) {
        let (trace, fail_early) =
            self.with_state(|state| (state.tla_trace.take(), state.fail_early));
        if let Some(trace) = trace {
            assert!(trace.settling.is_none(), "unobserved directory settlement");
            let payload = serde_json::json!({
                "spec": "DirectoryTracker",
                "scenario": scenario,
                "root": "root",
                "dirs": trace.parent.keys().collect::<Vec<_>>(),
                "parent": trace.parent,
                "fail_early": fail_early,
                "events": trace.events,
            });
            output::write_trace_if_enabled("directory-tracker", scenario, &payload);
        }
    }
}

impl DirectoryTracker {
    pub(super) fn record_trace(&mut self, op: Operation, dst: &Path) {
        if self.tla_trace.is_none() {
            return;
        }
        let done = self.is_done();
        let closing = self.is_closing();
        let trace = self.tla_trace.as_mut().expect("active tracker trace");
        let dir = trace.id(dst);
        let parent = dst.parent().filter(|_| dst != trace.root);
        if matches!(op, Operation::Admit) {
            trace.parent.insert(
                dir.clone(),
                parent.map_or_else(|| dir.clone(), |path| trace.id(path)),
            );
        }
        let (phase, processed) = match self.directories.get(dst) {
            Some(DirectoryRecord::Pending(state)) => {
                let phase = match state.phase {
                    DirectoryPhase::Preparing => "preparing",
                    DirectoryPhase::Secured(_) => "secured",
                    DirectoryPhase::Announced(_) => "announced",
                };
                (phase, Some(state.entries_processed))
            }
            Some(DirectoryRecord::Finalizing) => ("finalizing", None),
            None if self.rejected_directories.contains_key(dst) => ("rejected", None),
            None => ("absent", None),
        };
        let parent_processed = parent
            .and_then(|path| self.directories.get(path))
            .and_then(DirectoryRecord::pending)
            .map(|state| state.entries_processed);
        trace.events.push(Event {
            op,
            dir,
            phase,
            processed,
            parent_processed,
            root_complete: self.root_state.is_complete(),
            discovered: self.structure_complete,
            closing,
            collected: self.error_collector.has_errors(),
            ack_pending: self.pending_acknowledgements.contains(dst),
            done,
        });
    }
    pub(super) fn trace_settling(&mut self, op: Operation, dst: &Path) {
        if let Some(trace) = &mut self.tla_trace {
            assert!(trace.settling.replace((op, dst.to_owned())).is_none());
        }
    }
    pub(super) fn trace_settled(&mut self) -> bool {
        let Some((op, dst)) = self
            .tla_trace
            .as_mut()
            .and_then(|trace| trace.settling.take())
        else {
            return false;
        };
        self.record_trace(op, &dst);
        true
    }
}
