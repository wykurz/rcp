//! Records destination `--delete` tracker and finalization transitions for `RemoteDeleteTrace.tla`
//! replay.
//!
//! Each event records the operation and the real Rust post-state sampled immediately after it
//! (`phase`, `has_error`, `keep_set`/`parent_keep_set`, `was_created`, `expected`,
//! `parent_has_error` on `Reject`/`Commit`, `prune_state`, `metadata_state`, `closing`, `done`).
//! Tests declare the expected fixture topology up front via [`DeleteTraceFixture`] so omitted Rust
//! events cannot silently shrink the model constants.

use super::{
    DirectoryPhase, DirectoryRecord, DirectoryTracker, DiscoveryState, SharedDirectoryTracker,
};
use crate::receiver_shutdown::ReceiverShutdown;
use crate::tla_trace::output;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy)]
pub(super) struct DirShadow {
    pub(super) has_error: bool,
    pub(super) prune_state: &'static str,
    pub(super) metadata_state: &'static str,
}

impl Default for DirShadow {
    fn default() -> Self {
        Self {
            has_error: false,
            prune_state: "none",
            metadata_state: "none",
        }
    }
}

pub(super) enum SettlingOp {
    Reject { has_error: bool },
    Commit(DirShadow),
}

/// Up-front topology declared by a `RemoteDelete` test fixture.
pub(super) struct DeleteTraceFixture {
    pub(super) dirs: Vec<&'static str>,
    pub(super) reused_dirs: Vec<&'static str>,
    pub(super) keep_if_empty_dirs: Vec<&'static str>,
    pub(super) files: Vec<&'static str>,
    pub(super) extra_names: Vec<(&'static str, Vec<&'static str>)>,
}

/// Drops *after* `FinalizationClaim` so external cancellation observes real `shutdown.is_cancelled()`.
pub(super) struct FinalizerCancelHook {
    pub(super) trace: SharedDeleteTrace,
    pub(super) shutdown: ReceiverShutdown,
    pub(super) dst: PathBuf,
    pub(super) shadow: DirShadow,
    pub(super) had_error: bool,
    pub(super) was_created: bool,
    pub(super) armed: bool,
}

impl Drop for FinalizerCancelHook {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let closing = self.shutdown.is_cancelled();
        let mut trace = self.trace.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(&self.dst);
        let shadow = DirShadow {
            has_error: self.had_error,
            ..self.shadow
        };
        trace.shadows.insert(dir.clone(), shadow);
        trace.events.push(serde_json::json!({
            "op": "Cancel",
            "dir": dir,
            "phase": "finalizing",
            "has_error": shadow.has_error,
            "was_created": self.was_created,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": false,
        }));
    }
}

pub(super) struct DeleteTrace {
    root: PathBuf,
    dirs: BTreeSet<String>,
    parent: BTreeMap<String, String>,
    reused_dirs: BTreeSet<String>,
    keep_if_empty_dirs: BTreeSet<String>,
    files: BTreeSet<String>,
    file_parent: BTreeMap<String, String>,
    extra_names: BTreeMap<String, BTreeSet<String>>,
    shadows: BTreeMap<String, DirShadow>,
    settling: Option<(SettlingOp, PathBuf)>,
    events: Vec<serde_json::Value>,
    fail_early: bool,
}

pub(super) type SharedDeleteTrace = Arc<Mutex<DeleteTrace>>;

fn parent_of_id(id: &str) -> String {
    if id == "root" {
        "root".to_owned()
    } else {
        id.rsplit_once('/')
            .map(|(p, _)| p.to_owned())
            .expect("non-root id must contain '/'")
    }
}

fn new_handle(root: &Path, fixture: DeleteTraceFixture, fail_early: bool) -> SharedDeleteTrace {
    let dirs: BTreeSet<String> = fixture.dirs.into_iter().map(str::to_owned).collect();
    assert!(dirs.contains("root"), "fixture must include root");
    let parent: BTreeMap<String, String> =
        dirs.iter().map(|d| (d.clone(), parent_of_id(d))).collect();
    let reused_dirs: BTreeSet<String> =
        fixture.reused_dirs.into_iter().map(str::to_owned).collect();
    let keep_if_empty_dirs: BTreeSet<String> = fixture
        .keep_if_empty_dirs
        .into_iter()
        .map(str::to_owned)
        .collect();
    let files: BTreeSet<String> = fixture.files.into_iter().map(str::to_owned).collect();
    let file_parent: BTreeMap<String, String> =
        files.iter().map(|f| (f.clone(), parent_of_id(f))).collect();
    let mut extras = BTreeMap::new();
    for (dir, names) in fixture.extra_names {
        extras.insert(
            dir.to_owned(),
            names
                .into_iter()
                .map(|name| format!("{dir}/{name}"))
                .collect::<BTreeSet<_>>(),
        );
    }
    Arc::new(Mutex::new(DeleteTrace {
        root: root.to_owned(),
        dirs,
        parent,
        reused_dirs,
        keep_if_empty_dirs,
        files,
        file_parent,
        extra_names: extras,
        shadows: BTreeMap::new(),
        settling: None,
        events: Vec::new(),
        fail_early,
    }))
}

fn write(handle: Option<SharedDeleteTrace>, scenario: &str) {
    let Some(handle) = handle else {
        return;
    };
    let trace = handle.lock().expect("delete trace mutex poisoned");
    assert!(
        trace.settling.is_none(),
        "unobserved remote-delete settlement"
    );
    let extra_names: BTreeMap<&str, Vec<&str>> = trace
        .extra_names
        .iter()
        .map(|(dir, names)| {
            (
                dir.as_str(),
                names.iter().map(String::as_str).collect::<Vec<_>>(),
            )
        })
        .collect();
    let payload = serde_json::json!({
        "spec": "RemoteDelete",
        "scenario": scenario,
        "root": "root",
        "dirs": trace.dirs.iter().collect::<Vec<_>>(),
        "parent": trace.parent,
        "reused_dirs": trace.reused_dirs.iter().collect::<Vec<_>>(),
        "keep_if_empty_dirs": trace.keep_if_empty_dirs.iter().collect::<Vec<_>>(),
        "files": trace.files.iter().collect::<Vec<_>>(),
        "file_parent": trace.file_parent,
        "extra_names": extra_names,
        "fail_early": trace.fail_early,
        "events": trace.events,
    });
    output::write_trace_if_enabled("remote-delete", scenario, &payload);
}

fn format_keep_set(dir_id: &str, keep_names: Option<&HashSet<OsString>>) -> Vec<String> {
    let mut items: Vec<String> = keep_names
        .into_iter()
        .flat_map(|set| set.iter())
        .map(|name| {
            format!(
                "{dir_id}/{}",
                name.to_str().expect("UTF-8 fixture keep name")
            )
        })
        .collect();
    items.sort();
    items
}

impl DeleteTrace {
    pub(super) fn id(&self, path: &Path) -> String {
        let relative = path
            .strip_prefix(&self.root)
            .expect("delete trace fixture path");
        if relative.as_os_str().is_empty() {
            "root".to_owned()
        } else {
            format!("root/{}", relative.to_str().expect("UTF-8 fixture names"))
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "records a complete TLA+ finalizer step snapshot in one call"
    )]
    pub(super) fn record_finalizer_step(
        &mut self,
        op: &'static str,
        dst: &Path,
        ok: Option<bool>,
        shadow: DirShadow,
        had_error: bool,
        was_created: bool,
        keep_names: Option<&HashSet<OsString>>,
        closing: bool,
    ) {
        let dir = self.id(dst);
        let shadow = DirShadow {
            has_error: had_error,
            ..shadow
        };
        let keep_set = format_keep_set(&dir, keep_names);
        self.shadows.insert(dir.clone(), shadow);
        let mut event = serde_json::json!({
            "op": op,
            "dir": dir,
            "phase": "finalizing",
            "has_error": shadow.has_error,
            "was_created": was_created,
            "keep_set": keep_set,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": false,
        });
        if let Some(ok) = ok {
            event["ok"] = serde_json::json!(ok);
        }
        self.events.push(event);
    }
}

impl SharedDirectoryTracker {
    pub(super) fn start_delete_trace(&self, root: &Path, fixture: DeleteTraceFixture) {
        if output::trace_output_dir().is_some() {
            self.with_state(|state| {
                state.delete_trace = Some(new_handle(root, fixture, state.fail_early));
            });
        }
    }

    pub(super) fn write_delete_trace(&self, scenario: &str) {
        let handle = self.with_state(|state| state.delete_trace.take());
        write(handle, scenario);
    }
}

impl DirectoryTracker {
    fn observed_phase(&self, dst: &Path) -> &'static str {
        match self.directories.get(dst) {
            Some(DirectoryRecord::Pending(state)) => match state.phase {
                DirectoryPhase::Preparing => "preparing",
                DirectoryPhase::Secured(_) => "secured",
                DirectoryPhase::Announced(_) => "announced",
            },
            Some(DirectoryRecord::Finalizing) => "finalizing",
            None if self.rejected_directories.contains_key(dst) => "rejected",
            None => "absent",
        }
    }

    fn observed_keep_set(&self, dst: &Path, dir_id: &str) -> Option<Vec<String>> {
        self.directories
            .get(dst)
            .and_then(DirectoryRecord::pending)
            .map(|state| format_keep_set(dir_id, state.keep_names.as_ref()))
    }

    fn observed_was_created(&self, dst: &Path) -> Option<bool> {
        self.directories
            .get(dst)
            .and_then(DirectoryRecord::pending)
            .map(|state| match &state.phase {
                DirectoryPhase::Preparing => false,
                DirectoryPhase::Secured(reg) | DirectoryPhase::Announced(reg) => reg.was_created,
            })
    }

    pub(super) fn record_delete_admit(&self, dst: &Path) {
        let Some(handle) = self.delete_trace.clone() else {
            return;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(dst);
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(dst);
        let is_root = dst == trace.root;
        let parent_keep_set = if is_root {
            None
        } else {
            let parent_path = dst.parent().expect("non-root dir has parent");
            let parent_id = trace.id(parent_path);
            self.observed_keep_set(parent_path, &parent_id)
        };
        let shadow = DirShadow::default();
        trace.shadows.insert(dir.clone(), shadow);
        let mut event = serde_json::json!({
            "op": "Admit",
            "dir": dir,
            "phase": phase,
            "has_error": shadow.has_error,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": done,
        });
        if let Some(parent_keep) = parent_keep_set {
            event["parent_keep_set"] = serde_json::json!(parent_keep);
        }
        trace.events.push(event);
    }

    pub(super) fn record_delete_secure(&self, dst: &Path) {
        let Some(handle) = self.delete_trace.clone() else {
            return;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(dst);
        let was_created = self
            .observed_was_created(dst)
            .expect("secured directory must exist");
        let has_error = self
            .directories
            .get(dst)
            .and_then(DirectoryRecord::pending)
            .is_some_and(|s| s.has_error);
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(dst);
        let keep_set = self
            .observed_keep_set(dst, &dir)
            .expect("secured directory has keep_set");
        let shadow = trace.shadows.entry(dir.clone()).or_default();
        shadow.has_error = has_error;
        let shadow = *shadow;
        trace.events.push(serde_json::json!({
            "op": "Secure",
            "dir": dir,
            "phase": phase,
            "was_created": was_created,
            "keep_set": keep_set,
            "has_error": shadow.has_error,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": done,
        }));
    }

    pub(super) fn record_delete_ready(&self, dst: &Path) {
        let Some(handle) = self.delete_trace.clone() else {
            return;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(dst);
        let was_created = self
            .observed_was_created(dst)
            .expect("announced directory must exist");
        let has_error = self
            .directories
            .get(dst)
            .and_then(DirectoryRecord::pending)
            .is_some_and(|s| s.has_error);
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(dst);
        let keep_set = self
            .observed_keep_set(dst, &dir)
            .expect("announced directory has keep_set");
        let shadow = trace.shadows.entry(dir.clone()).or_default();
        shadow.has_error = has_error;
        let shadow = *shadow;
        trace.events.push(serde_json::json!({
            "op": "Ready",
            "dir": dir,
            "phase": phase,
            "was_created": was_created,
            "keep_set": keep_set,
            "has_error": shadow.has_error,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": done,
        }));
    }

    pub(super) fn record_delete_extra_keep(&self, dst: &Path, names: &[OsString]) {
        let Some(handle) = self.delete_trace.clone() else {
            return;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(dst);
        let has_error = self
            .directories
            .get(dst)
            .and_then(DirectoryRecord::pending)
            .map(|s| s.has_error);
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(dst);
        let keep_set = self.observed_keep_set(dst, &dir);
        let shadow = trace.shadows.entry(dir.clone()).or_default();
        if let Some(err) = has_error {
            shadow.has_error = err;
        }
        let shadow = *shadow;
        for name in names {
            let full_name = format!(
                "{dir}/{}",
                name.to_str().expect("UTF-8 fixture extra keep name")
            );
            let mut event = serde_json::json!({
                "op": "ExtraKeep",
                "dir": dir,
                "name": full_name,
                "phase": phase,
                "has_error": shadow.has_error,
                "prune_state": shadow.prune_state,
                "metadata_state": shadow.metadata_state,
                "closing": closing,
                "done": done,
            });
            if let Some(ref keep) = keep_set {
                event["keep_set"] = serde_json::json!(keep);
            }
            trace.events.push(event);
        }
    }

    pub(super) fn record_delete_end(
        &self,
        dst: &Path,
        expected_arg: usize,
        delete_authorized: bool,
    ) {
        let Some(handle) = self.delete_trace.clone() else {
            return;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(dst);
        let pending = self.directories.get(dst).and_then(DirectoryRecord::pending);
        let has_error = pending.map(|s| s.has_error);
        let expected = pending
            .and_then(|s| match s.discovery {
                DiscoveryState::Sealed { expected } => Some(expected),
                DiscoveryState::Discovering => None,
            })
            .unwrap_or(expected_arg);
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(dst);
        let keep_set = self.observed_keep_set(dst, &dir);
        let shadow = trace.shadows.entry(dir.clone()).or_default();
        if let Some(err) = has_error {
            shadow.has_error = err;
        }
        let shadow = *shadow;
        let mut event = serde_json::json!({
            "op": "End",
            "dir": dir,
            "delete_authorized": delete_authorized,
            "expected": expected,
            "phase": phase,
            "has_error": shadow.has_error,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": done,
        });
        if let Some(keep) = keep_set {
            event["keep_set"] = serde_json::json!(keep);
        }
        trace.events.push(event);
    }

    pub(super) fn record_delete_leaf(&self, parent: &Path, name: &OsStr, ok: bool) {
        let Some(handle) = self.delete_trace.clone() else {
            return;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(parent);
        let has_error = self
            .directories
            .get(parent)
            .and_then(DirectoryRecord::pending)
            .map(|s| s.has_error);
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(parent);
        let child_id = format!("{dir}/{}", name.to_str().expect("UTF-8 fixture child name"));
        let keep_set = self.observed_keep_set(parent, &dir);
        let shadow = trace.shadows.entry(dir).or_default();
        if let Some(err) = has_error {
            shadow.has_error = err;
        }
        let shadow = *shadow;
        let mut event = if trace.dirs.contains(&child_id) && !ok {
            serde_json::json!({
                "op": "ChildDirSkipped",
                "dir": child_id,
                "phase": phase,
                "has_error": shadow.has_error,
                "prune_state": shadow.prune_state,
                "metadata_state": shadow.metadata_state,
                "closing": closing,
                "done": done,
            })
        } else {
            serde_json::json!({
                "op": "Leaf",
                "file": child_id,
                "ok": ok,
                "phase": phase,
                "has_error": shadow.has_error,
                "prune_state": shadow.prune_state,
                "metadata_state": shadow.metadata_state,
                "closing": closing,
                "done": done,
            })
        };
        if let Some(keep) = keep_set {
            event["keep_set"] = serde_json::json!(keep);
        }
        trace.events.push(event);
    }

    pub(super) fn record_delete_claim(
        &self,
        dst: &Path,
        has_error: bool,
        was_created: bool,
        keep_names: Option<&HashSet<OsString>>,
    ) {
        let Some(handle) = self.delete_trace.clone() else {
            return;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(dst);
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(dst);
        let keep_set = format_keep_set(&dir, keep_names);
        let shadow = trace.shadows.entry(dir.clone()).or_default();
        shadow.has_error = has_error;
        let shadow = *shadow;
        trace.events.push(serde_json::json!({
            "op": "Claim",
            "dir": dir,
            "phase": phase,
            "was_created": was_created,
            "keep_set": keep_set,
            "has_error": shadow.has_error,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": done,
        }));
    }

    /// Record a fail-early finalizer failure AFTER `DirectoryFinalization` (and its
    /// `FinalizationClaim`) has dropped, sampling real `phase`, `closing`, and `done`.
    pub(super) fn record_delete_finalizer_failed(
        &self,
        op: &'static str,
        dst: &Path,
        shadow: DirShadow,
        had_error: bool,
        was_created: bool,
        keep_names: Option<&HashSet<OsString>>,
    ) {
        let Some(handle) = self.delete_trace.clone() else {
            return;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(dst);
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(dst);
        let shadow = DirShadow {
            has_error: had_error,
            ..shadow
        };
        let keep_set = format_keep_set(&dir, keep_names);
        trace.shadows.insert(dir.clone(), shadow);
        trace.events.push(serde_json::json!({
            "op": op,
            "dir": dir,
            "ok": false,
            "phase": phase,
            "was_created": was_created,
            "keep_set": keep_set,
            "has_error": shadow.has_error,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": done,
        }));
    }

    pub(super) fn record_delete_discover(&self, root: &Path) {
        let Some(handle) = self.delete_trace.clone() else {
            return;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(root);
        let live_has_error = self
            .directories
            .get(root)
            .and_then(DirectoryRecord::pending)
            .map(|s| s.has_error);
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(root);
        let shadow = trace.shadows.entry(dir.clone()).or_default();
        if let Some(err) = live_has_error {
            shadow.has_error = err;
        }
        let shadow = *shadow;
        trace.events.push(serde_json::json!({
            "op": "Discover",
            "dir": dir,
            "phase": phase,
            "has_error": shadow.has_error,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": done,
        }));
    }

    pub(super) fn delete_trace_settling(&self, op: SettlingOp, dst: &Path) {
        if let Some(handle) = &self.delete_trace {
            let mut trace = handle.lock().expect("delete trace mutex poisoned");
            assert!(trace.settling.replace((op, dst.to_owned())).is_none());
        }
    }

    pub(super) fn delete_trace_settled(&self) -> bool {
        let Some(handle) = self.delete_trace.clone() else {
            return false;
        };
        let settled = handle
            .lock()
            .expect("delete trace mutex poisoned")
            .settling
            .take();
        let Some((op, dst)) = settled else {
            return false;
        };
        let done = self.is_done();
        let closing = self.is_closing();
        let phase = self.observed_phase(&dst);
        let parent_has_error = dst.parent().and_then(|parent| {
            self.directories
                .get(parent)
                .and_then(DirectoryRecord::pending)
                .map(|s| s.has_error)
        });
        let mut trace = handle.lock().expect("delete trace mutex poisoned");
        let dir = trace.id(&dst);
        let is_root = dst == trace.root;
        let (op_name, shadow) = match op {
            SettlingOp::Reject { has_error } => (
                "Reject",
                DirShadow {
                    has_error,
                    ..Default::default()
                },
            ),
            SettlingOp::Commit(shadow) => ("Commit", shadow),
        };
        trace.shadows.insert(dir.clone(), shadow);
        let mut event = serde_json::json!({
            "op": op_name,
            "dir": dir,
            "phase": phase,
            "has_error": shadow.has_error,
            "prune_state": shadow.prune_state,
            "metadata_state": shadow.metadata_state,
            "closing": closing,
            "done": done,
        });
        if !is_root {
            let parent_id = trace.id(dst.parent().expect("non-root dir has parent"));
            let parent_err = parent_has_error
                .unwrap_or_else(|| trace.shadows.get(&parent_id).is_some_and(|s| s.has_error));
            trace.shadows.entry(parent_id).or_default().has_error = parent_err;
            event["parent_has_error"] = serde_json::json!(parent_err);
        }
        trace.events.push(event);
        true
    }
}
