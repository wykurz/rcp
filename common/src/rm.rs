use anyhow::{Context, anyhow};
use std::ffi::OsStr;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use tracing::instrument;

use crate::filter::TimeFilter;
use crate::progress;
use crate::safedir::{self, Dir, Handle};
use crate::walk::{AdmittedEntry, AdmittedLeaf, EntryAdmission, EntryKind, LeafPermit, PermitKind};
use crate::walk_driver::{
    DirAction, DirPostInput, DirPreResult, EntryCx, SkippedEntry, WalkVisitor,
    process_admitted_entry, process_entry,
};

/// Error type for remove operations. See [`crate::error::OperationError`] for
/// logging conventions and rationale.
pub type Error = crate::error::OperationError<Summary>;

/// Configuration for recursive remove operations.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Stop on the first error rather than continuing through remaining entries.
    pub fail_early: bool,
    /// Filter settings for include/exclude patterns.
    pub filter: Option<crate::filter::FilterSettings>,
    /// Time-based filter (`mtime`/`btime`) applied to each entry individually.
    ///
    /// This is an entry filter, not a subtree gate: directories are always traversed, and the
    /// filter only decides whether each entry — including the directory itself, after its children
    /// are processed — is eligible for removal. A directory whose own timestamps are too recent is
    /// left intact even when its children have been removed; a non-empty leftover directory is
    /// logged at info and not treated as an error.
    pub time_filter: Option<TimeFilter>,
    /// Dry-run mode for previewing operations.
    pub dry_run: Option<crate::config::DryRunMode>,
}

/// Returns true when `err`'s chain contains an `io::Error` with `ErrorKind::Unsupported`.
/// Used to downgrade time-filter eval failures on filesystems / entry types that don't
/// report btime (e.g. many symlinks) from `error!` to `warn!` so they don't flood logs
/// on otherwise-successful runs.
fn is_unsupported_io_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io_err| io_err.kind() == std::io::ErrorKind::Unsupported)
    })
}

/// Summary with the appropriate `*_skipped` counter set to 1 for the given entry kind.
/// Special files count as `files_skipped` to match the historical mapping used
/// when filters skip an entry.
fn skipped_summary_for(kind: EntryKind) -> Summary {
    match kind {
        EntryKind::Dir => Summary {
            directories_skipped: 1,
            ..Default::default()
        },
        EntryKind::Symlink => Summary {
            symlinks_skipped: 1,
            ..Default::default()
        },
        EntryKind::File | EntryKind::Special => Summary {
            files_skipped: 1,
            ..Default::default()
        },
    }
}

/// Cumulative counts of entries removed and skipped by a remove operation.
#[derive(Copy, Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Summary {
    /// Total file payload bytes removed.
    pub bytes_removed: u64,
    /// Number of regular files removed.
    pub files_removed: usize,
    /// Number of symbolic links removed.
    pub symlinks_removed: usize,
    /// Number of directories removed.
    pub directories_removed: usize,
    /// Number of regular (and special) files skipped by filters.
    pub files_skipped: usize,
    /// Number of symbolic links skipped by filters.
    pub symlinks_skipped: usize,
    /// Number of directories skipped by filters.
    pub directories_skipped: usize,
}

impl std::ops::Add for Summary {
    type Output = Self;
    fn add(self, other: Self) -> Self {
        Self {
            bytes_removed: self.bytes_removed + other.bytes_removed,
            files_removed: self.files_removed + other.files_removed,
            symlinks_removed: self.symlinks_removed + other.symlinks_removed,
            directories_removed: self.directories_removed + other.directories_removed,
            files_skipped: self.files_skipped + other.files_skipped,
            symlinks_skipped: self.symlinks_skipped + other.symlinks_skipped,
            directories_skipped: self.directories_skipped + other.directories_skipped,
        }
    }
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "bytes removed: {}\n\
            files removed: {}\n\
            symlinks removed: {}\n\
            directories removed: {}\n\
            files skipped: {}\n\
            symlinks skipped: {}\n\
            directories skipped: {}\n",
            bytesize::ByteSize(self.bytes_removed),
            self.files_removed,
            self.symlinks_removed,
            self.directories_removed,
            self.files_skipped,
            self.symlinks_skipped,
            self.directories_skipped
        )
    }
}

/// A temporary directory-mode change that can be undone when filters retain the directory.
///
/// This is passive state, not an RAII cleanup guard. Once removal starts, errors and cancellation
/// do not attempt to roll the directory back: its name or identity may already have changed, and
/// the operation cannot restore the rest of the partially removed tree. The only restoration sites
/// are branches where filtering deliberately leaves this directory in place.
struct RelaxedDir {
    handle: Handle,
    original_mode: u32,
}

impl RelaxedDir {
    /// Pins the exact inode before changing its mode.
    fn prepare(handle: &Handle, original_mode: u32) -> std::io::Result<Self> {
        Ok(Self {
            handle: handle.try_clone()?,
            original_mode,
        })
    }

    /// Restores a filter-retained directory through normal chmod admission.
    async fn restore(self) -> std::io::Result<()> {
        safedir::chmod_via_proc_fd(
            &self.handle,
            congestion::Side::Destination,
            self.original_mode,
        )
        .await
    }
}

async fn restore_retained_dir(
    relaxed: Option<RelaxedDir>,
    path: &std::path::Path,
) -> anyhow::Result<()> {
    if let Some(relaxed) = relaxed {
        relaxed
            .restore()
            .await
            .with_context(|| format!("failed to restore filter-retained directory {path:?}"))?;
    }
    Ok(())
}

/// Public entry point for remove operations.
///
/// The walk is fd-based (see [`crate::safedir`]): the root operand is opened relative to its
/// parent directory and every entry is classified and removed through file-descriptor-relative
/// syscalls. A privileged `rrm` therefore cannot be redirected by a concurrent symlink swap
/// into deleting a tree outside the intended target (the classic `rm -rf` symlink race) — the
/// `O_NOFOLLOW|O_DIRECTORY` opens in [`Dir::open_dir`] catch a directory→symlink swap mid-walk
/// and fail closed (ELOOP/ENOTDIR) rather than descending the link, and leaf removal uses
/// `unlinkat` (never follows a symlink). The recursive walk skeleton — enumeration, the
/// leaf-permit lifecycle, spawning, the single drop-before-recurse site, and the error fold —
/// lives in the generic `walk_driver`; this module supplies the remove visitor.
///
/// # Errors
///
/// Returns an [`Error`] (carrying partial [`Summary`] counts) if `path` cannot be decomposed
/// (for example `/`), its parent directory or root entry cannot be opened/classified, or any entry
/// removal fails.
#[instrument(skip(prog_track, settings))]
pub async fn rm(
    prog_track: &'static progress::Progress,
    path: &std::path::Path,
    settings: &Settings,
) -> Result<Summary, Error> {
    // command-line callers may run many root operands concurrently. admit each one before opening
    // its parent or performing the optional fd-based filter probe, then transfer that same permit
    // into the shared driver. an authoritative directory releases it before descent.
    let permit = crate::walk::ensure_leaf_permit(PermitKind::PendingMeta, None).await;
    enum RmRootSetup {
        Complete(Summary),
        Ready {
            operand: crate::walk::RootOperand,
            parent: Arc<Dir>,
            entry: AdmittedEntry,
        },
    }
    let setup = safedir::with_optional_fd_admission(
        permit.as_ref().map(LeafPermit::admission),
        async move {
            // decompose the operand into (parent dir, final component) so the root entry is opened and
            // classified relative to a directory fd — the same fd-relative shape every nested entry takes.
            // `.`/`..` operands (e.g. `rrm .`) are canonicalized so they still name a directory; `/` is
            // rejected. rm reads and removes "the" tree; we gate it on the Source side (matching the
            // existing rm code, which probes its stat/readdir on Source and only the destructive
            // unlink/rmdir on Destination).
            let operand = crate::walk::split_root_operand(path)
                .await
                .map_err(|err| Error::new(err, Summary::default()))?;
            let parent_path = operand.parent.as_path();
            let name = operand.name.as_os_str();
            let path = operand.display.as_path();
            // the operand's TRUSTED parent prefix is resolved following symlinks normally (the prefix is
            // trusted up to and including the operand's container — only entries strictly below the named
            // root are O_NOFOLLOW-hardened). a symlinked parent (e.g. `rrm symlinkdir/foo`) is followed; the
            // operand itself is still classified via `child(name)` with O_NOFOLLOW (a symlink root is
            // removed as the link itself).
            let parent = Dir::open_parent_dir(parent_path, congestion::Side::Source)
                .await
                .with_context(|| format!("cannot open parent directory {parent_path:?}"))
                .map_err(|err| Error::new(err, Summary::default()))?;
            // cross from the trusted parent prefix into the hardened tree (O_NOFOLLOW below here).
            let parent = Arc::new(parent.into_tree());
            // classify the root once under admission. A filter decides from this handle, and an
            // included entry transfers the same owner into the shared driver.
            let entry = crate::walk::classify_admitted_entry(&parent, name, permit)
                .await
                .with_context(|| format!("failed reading metadata from {path:?}"))
                .map_err(|err| Error::new(err, Summary::default()))?;
            if let Some(ref filter) = settings.filter {
                let name_path = std::path::Path::new(name);
                let result =
                    filter.should_include_root_item(name_path, entry.kind() == EntryKind::Dir);
                match result {
                    crate::filter::FilterResult::Included => {}
                    result => {
                        let kind = entry.kind();
                        if let Some(mode) = settings.dry_run {
                            crate::dry_run::report_skip(path, &result, mode, kind.label_long());
                        }
                        kind.inc_skipped(prog_track);
                        return Ok(RmRootSetup::Complete(skipped_summary_for(kind)));
                    }
                }
            }
            Ok(RmRootSetup::Ready {
                operand,
                parent,
                entry,
            })
        },
    )
    .await?;
    let (operand, parent, entry) = match setup {
        RmRootSetup::Complete(summary) => return Ok(summary),
        RmRootSetup::Ready {
            operand,
            parent,
            entry,
        } => (operand, parent, entry),
    };
    let name = operand.name.as_os_str();
    let path = operand.display.as_path();
    // the root context starts with an empty logical path and the operand as its display path
    // the root is processed like a nested child via `process_admitted_entry`, transferring
    // classification and admission acquired during setup
    let visitor = Arc::new(RmVisitor {
        use_leaf_snapshot: settings.dry_run.is_none()
            && settings.time_filter.is_none()
            && settings.filter.is_none()
            && !safedir::strict_operand_resolution(),
        protection: None,
        prog_track: prog_track.into(),
        settings: settings.clone(),
    });
    let root_cx = EntryCx::root(
        Arc::clone(&parent),
        name.to_owned(),
        path.to_path_buf(),
        prog_track,
    );
    process_admitted_entry(visitor, root_cx, (), entry).await // rm has no second tree → root context `()`
}

/// Remove a single child entry of an already-open directory, fd-relative.
///
/// This is the fd-based counterpart of path-based [`rm`]. It is used by two callers that
/// already hold the relevant directory as an open [`Dir`] and want to remove one of its children
/// through that pinned fd rather than re-resolving the entry by absolute path (the redirectable
/// window):
/// - `--delete` pruning removes each extraneous entry.
/// - the remote-copy destination (`rcpd`) replaces a non-matching destination subtree (a
///   directory/file/symlink in the way of the entry it must create) through the parent directory
///   fd held in its directory tracker.
///
/// The entry is classified via `parent.child(name)` (`O_PATH|O_NOFOLLOW`, so a symlink is
/// classified as a symlink, never followed) and then removed through the same fd-relative remove
/// machinery (driven by `walk_driver::process_entry`): leaves via `unlinkat`, directories
/// by recursing with `O_NOFOLLOW|O_DIRECTORY` descent and fd-pinned permission state. A privileged
/// caller therefore cannot be redirected by a concurrent symlink swap of `name` into deleting a
/// tree outside the directory it holds.
///
/// `rel_path` seeds both logical and display paths. Pruning supplies the entry's mirror-relative
/// path to preserve the include/exclude namespace. Overwrite removal supplies the full destination
/// display path and disables filtering. Neither form is opened by path. The caller owns the
/// top-level decision on `name` (keep-set membership, exclude protection, or overwrite policy);
/// this only removes the subtree.
///
/// # Errors
///
/// Returns an [`Error`] (carrying partial [`Summary`] counts) if classifying `name` or removing
/// any entry in its subtree fails.
pub async fn rm_child(
    prog_track: &'static progress::Progress,
    parent: &Arc<Dir>,
    name: &OsStr,
    rel_path: &std::path::Path,
    settings: &Settings,
) -> Result<Summary, Error> {
    rm_child_admitted(
        prog_track,
        parent,
        name,
        rel_path,
        settings,
        EntryAdmission::RootOrDelegated,
        None,
    )
    .await
}

/// Remove an already-located child while transferring its explicit admission state.
///
/// Unfiltered `--delete` uses this to preserve its scheduling hint. Other callers use
/// [`rm_child`], and the shared driver acquires before its own classification. A destructive filter
/// that already classified the entry uses [`rm_child_admitted_entry`] instead.
pub(crate) async fn rm_child_admitted(
    prog_track: impl Into<crate::ProgressRef>,
    parent: &Arc<Dir>,
    name: &OsStr,
    rel_path: &std::path::Path,
    settings: &Settings,
    admission: EntryAdmission,
    protection: Option<Arc<crate::input_protection::InputProtection>>,
) -> Result<Summary, Error> {
    rm_child_with_source(
        prog_track.into(),
        parent,
        name,
        rel_path,
        settings,
        RmChildSource::Unclassified(admission),
        protection,
    )
    .await
}

/// Remove a child using the authoritative entry that informed a destructive filter decision.
pub(crate) async fn rm_child_admitted_entry(
    prog_track: impl Into<crate::ProgressRef>,
    parent: &Arc<Dir>,
    name: &OsStr,
    rel_path: &std::path::Path,
    settings: &Settings,
    entry: AdmittedEntry,
    protection: Option<Arc<crate::input_protection::InputProtection>>,
) -> Result<Summary, Error> {
    rm_child_with_source(
        prog_track.into(),
        parent,
        name,
        rel_path,
        settings,
        RmChildSource::Admitted(entry),
        protection,
    )
    .await
}

enum RmChildSource {
    Unclassified(EntryAdmission),
    Admitted(AdmittedEntry),
}

async fn rm_child_with_source(
    prog_track: crate::ProgressRef,
    parent: &Arc<Dir>,
    name: &OsStr,
    rel_path: &std::path::Path,
    settings: &Settings,
    source: RmChildSource,
    protection: Option<Arc<crate::input_protection::InputProtection>>,
) -> Result<Summary, Error> {
    // pruning passes a mirror-relative seed; unfiltered overwrite passes a full display path
    // both coordinates start from this one seed and are never used to open a removal target
    let visitor = Arc::new(RmVisitor {
        use_leaf_snapshot: false,
        protection,
        prog_track: prog_track.clone(),
        settings: settings.clone(),
    });
    let root_cx = EntryCx::seeded(
        Arc::clone(parent),
        name.to_owned(),
        rel_path.to_path_buf(),
        prog_track,
    );
    match source {
        RmChildSource::Unclassified(admission) => {
            process_entry(visitor, root_cx, (), admission).await
        }
        RmChildSource::Admitted(entry) => process_admitted_entry(visitor, root_cx, (), entry).await,
    }
}
/// The remove walk's [`WalkVisitor`]. The driver owns enumeration, the leaf-permit lifecycle,
/// spawning, the single drop-before-recurse site, and the error fold; this visitor supplies rm's
/// per-entry bodies (leaf removal in [`WalkVisitor::visit_leaf`], permission relax + metadata
/// snapshot in [`WalkVisitor::dir_pre`], and the post-order `rmdir` decision in
/// [`WalkVisitor::dir_post`]). rm has no second tree, so [`Self::DirContext`] is `()`.
struct RmVisitor {
    // only standalone, unfiltered removal may use a snapshot to account for a by-name unlink
    use_leaf_snapshot: bool,
    protection: Option<Arc<crate::input_protection::InputProtection>>,
    prog_track: crate::ProgressRef,
    settings: Settings,
}

fn account_removed_leaf(
    prog_track: &progress::Progress,
    kind: EntryKind,
    file_size: u64,
) -> Summary {
    if kind == EntryKind::Symlink {
        prog_track.symlinks_removed.inc();
        return Summary {
            symlinks_removed: 1,
            ..Default::default()
        };
    }
    prog_track.files_removed.inc();
    prog_track.bytes_removed.add(file_size);
    Summary {
        bytes_removed: file_size,
        files_removed: 1,
        ..Default::default()
    }
}

/// Evaluate a directory's snapshotted time filter, reporting dry-run skips and non-fail-early
/// errors while returning `true` when the directory is eligible for removal.
fn evaluate_dir_time_filter(
    time_filter: Option<anyhow::Result<crate::filter::TimeFilterSnapshot>>,
    path: &std::path::Path,
    settings: &Settings,
) -> anyhow::Result<bool> {
    let Some(snapshot) = time_filter else {
        return Ok(true);
    };
    match snapshot {
        Ok(snapshot) => match snapshot.evaluate().as_skip_reason() {
            Some(reason) => {
                if let Some(mode) = settings.dry_run {
                    crate::dry_run::report_time_skip(path, reason, mode, "dir");
                }
                Ok(false)
            }
            None => Ok(true),
        },
        Err(err) => {
            if settings.fail_early {
                return Err(err);
            }
            // log and skip — never remove a directory whose age we cannot verify.
            // btime being unsupported on the filesystem is expected noise; downgrade
            // to warn. anything else is unexpected and stays at error.
            if is_unsupported_io_error(&err) {
                tracing::warn!(
                    "time filter evaluation unsupported for dir {:?}, leaving it intact: {:#}",
                    &path,
                    &err
                );
            } else {
                tracing::error!(
                    "time filter evaluation failed for dir {:?}, leaving it intact: {:#}",
                    &path,
                    &err
                );
            }
            Ok(false)
        }
    }
}

fn finish_dir_post_dry_run(
    prog_track: &progress::Progress,
    path: &std::path::Path,
    mut rm_summary: Summary,
    traversed_only: bool,
    dir_passes_time_filter: bool,
) -> Summary {
    let anything_removed = rm_summary.files_removed > 0
        || rm_summary.symlinks_removed > 0
        || rm_summary.directories_removed > 0;
    let anything_skipped = rm_summary.files_skipped > 0
        || rm_summary.symlinks_skipped > 0
        || rm_summary.directories_skipped > 0;
    if traversed_only || anything_skipped || !dir_passes_time_filter {
        tracing::debug!(
            "dry-run: directory {:?} would not be removed (removed={}, skipped={}, time_ok={})",
            &path,
            anything_removed,
            anything_skipped,
            dir_passes_time_filter
        );
        if !dir_passes_time_filter {
            prog_track.directories_skipped.inc();
            rm_summary.directories_skipped += 1;
        }
    } else {
        crate::dry_run::report_action("remove", path, None, "dir");
        rm_summary.directories_removed += 1;
    }
    rm_summary
}

/// State threaded from [`WalkVisitor::dir_pre`] to [`WalkVisitor::dir_post`] (same task) — what the
/// post-order `rmdir` decision needs.
struct RmDirState {
    /// Restores the relaxed mode only if filtering deliberately retains this directory. `None` in
    /// dry-run and when the directory already had owner rwx, because neither case changes the mode.
    relaxed: Option<RelaxedDir>,
    /// The directory's time filter with timestamps captured before relaxation and child removal.
    time_filter: Option<anyhow::Result<crate::filter::TimeFilterSnapshot>>,
    /// Whether the directory does NOT directly match an include pattern while includes are active —
    /// the path-only half of the "traversed only" decision. Combined in `dir_post` with
    /// "nothing was removed" (derived from the children's folded summary) to reproduce the old
    /// `traversed_only` exactly.
    matches_no_include: bool,
}

impl WalkVisitor for RmVisitor {
    type Summary = Summary;
    type DirContext = ();
    type DirState = RmDirState;

    fn root_dir_context(&self) {}

    fn uses_hinted_leaves(&self) -> bool {
        self.use_leaf_snapshot && !tracing::enabled!(tracing::Level::DEBUG)
    }

    async fn hinted_leaf<'a>(
        &'a self,
        parent: &'a Dir,
        name: &'a OsStr,
        parent_display: &'a std::path::Path,
    ) -> crate::walk_driver::HintedLeafResult<Summary> {
        // a changed worker tracing filter still gets the ordinary per-leaf visit and its debug event
        if tracing::enabled!(tracing::Level::DEBUG) {
            return Ok(None);
        }
        let display_path = || crate::walk::join_path(parent_display, std::path::Path::new(name));
        let removed = parent
            .unlink_if_nondirectory(name)
            .await
            .with_context(|| format!("failed reading metadata from {:?}", display_path()))
            .map_err(|err| Error::new(err, Summary::default()))?
            .transpose()
            .with_context(|| format!("failed removing {:?}", display_path()))
            .map_err(|err| Error::new(err, Summary::default()))?;
        Ok(removed.map(|entry| account_removed_leaf(&self.prog_track, entry.kind(), entry.size())))
    }

    fn permit_kind(&self) -> PermitKind {
        // use PendingMeta because copy/link overwrite leaf work can invoke rm while retaining
        // OpenFile admission. A distinct semaphore keeps that one-way composition from becoming a
        // hold-and-wait cycle while still bounding fd-backed entry handles
        PermitKind::PendingMeta
    }

    fn fail_early(&self) -> bool {
        self.settings.fail_early
    }

    fn filter(&self) -> Option<&crate::filter::FilterSettings> {
        self.settings.filter.as_ref()
    }

    fn filter_requires_admitted_entry(&self) -> bool {
        true
    }

    fn filter_allows_hint_only_skip(&self, _dir_ctx: &Self::DirContext) -> bool {
        // real removal needs no action after an exclusion, but preview counters and actions describe
        // the current entry type and therefore require the exact admitted filter decision.
        self.settings.dry_run.is_none()
    }

    fn on_skip(
        &self,
        cx: &SkippedEntry<'_>,
        kind: EntryKind,
        skip_result: &crate::filter::FilterResult,
    ) -> Summary {
        // mirror the old spawn loop's inline filter-skip: the dry-run "skip ..." line plus the
        // matching `*_skipped` counter. the driver already did the shared progress increment.
        cx.report_skip(self.settings.dry_run, skip_result, kind);
        skipped_summary_for(kind)
    }

    async fn visit_leaf(
        &self,
        cx: &EntryCx,
        _parent_ctx: &(),
        leaf: AdmittedLeaf,
    ) -> Result<Summary, Error> {
        let kind = leaf.kind();
        let prog_track = &self.prog_track;
        let settings = &self.settings;
        let parent = &cx.parent;
        let name = cx.name.as_os_str();
        let path = cx.real_path.as_path();
        tracing::debug!("not a directory, just remove");
        let is_symlink = kind == EntryKind::Symlink;
        let file_size = if is_symlink {
            0
        } else {
            crate::preserve::Metadata::size(leaf.handle().meta())
        };
        // apply time filter before removing (files/symlinks only)
        if let Some(ref time_filter) = settings.time_filter {
            let entry_type = kind.label();
            let skipped = match time_filter
                .snapshot_handle(leaf.handle(), congestion::Side::Source, path)
                .await
            {
                Ok(snapshot) => {
                    let result = snapshot.evaluate();
                    if let Some(skip_reason) = result.as_skip_reason() {
                        if let Some(mode) = settings.dry_run {
                            crate::dry_run::report_time_skip(path, skip_reason, mode, entry_type);
                        }
                        true
                    } else {
                        false
                    }
                }
                Err(err) => {
                    if settings.fail_early {
                        return Err(Error::new(err, Summary::default()));
                    }
                    // log and skip — never delete an entry whose age we cannot verify.
                    // btime being unsupported (common for symlinks) is expected noise, so
                    // downgrade to warn; anything else is unexpected and stays at error.
                    if is_unsupported_io_error(&err) {
                        tracing::warn!(
                            "time filter evaluation unsupported for {} {:?}, skipping: {:#}",
                            entry_type,
                            &path,
                            &err
                        );
                    } else {
                        tracing::error!(
                            "time filter evaluation failed for {} {:?}, skipping: {:#}",
                            entry_type,
                            &path,
                            &err
                        );
                    }
                    true
                }
            };
            if skipped {
                tracing::debug!("skipping {:?} due to time filter", &path);
                kind.inc_skipped(prog_track);
                return Ok(skipped_summary_for(kind));
            }
        }
        if let Some(protection) = &self.protection {
            protection
                .check_child(parent, name, path)
                .await
                .map_err(|error| Error::new(error.into(), Summary::default()))?;
        }
        // handle dry-run mode for files/symlinks
        if settings.dry_run.is_some() {
            let entry_type = if is_symlink { "symlink" } else { "file" };
            crate::dry_run::report_action("remove", path, None, entry_type);
            return Ok(Summary {
                bytes_removed: file_size,
                files_removed: usize::from(!is_symlink),
                symlinks_removed: usize::from(is_symlink),
                ..Default::default()
            });
        }
        // the filter decision depends only on path plus directory-vs-nondirectory. Every kind this
        // branch accepts has the same nondirectory decision, while unlinkat without AT_REMOVEDIR
        // cannot remove a directory swapped into the name. The classified handle gave the exact
        // metadata, time and accounting above; the removal is a single fd-relative unlink by name
        // and opens no second PendingMeta descriptor. A same-class final-component replacement
        // remains contained to the held parent, matching the documented best-effort residual.
        //
        // the handle is closed before the unlink and only the admission is kept. The unlink never
        // used it, and a file whose name goes while a descriptor is open on it is not removed by a
        // network filesystem client: NFS renames it to `.nfsXXXX` and removes it at the close, three
        // requests where one does, two of them under the directory's lock.
        let _admission = leaf.into_permit();
        // unlink_at never follows a symlink and is resolved relative to the parent dir fd, so it
        // cannot be redirected outside the tree.
        // gated on the Destination side to match the side the path-based rm used for remove_file.
        if let Err(err) = parent
            .unlink_at_on(name, congestion::Side::Destination)
            .await
            .with_context(|| format!("failed removing {:?}", &path))
        {
            return Err(Error::new(err, Summary::default()));
        }
        Ok(account_removed_leaf(prog_track, kind, file_size))
    }

    async fn dir_pre(&self, cx: &EntryCx, _parent_ctx: &(), handle: &Handle) -> DirPreResult<Self> {
        let settings = &self.settings;
        let path = cx.real_path.as_path();
        tracing::debug!("remove contents of the directory first");
        if let Some(protection) = &self.protection {
            protection
                .check_child(&cx.parent, &cx.name, path)
                .await
                .and_then(|()| protection.check_directory(handle.meta(), path))
                .map_err(|error| Error::new(error.into(), Summary::default()))?;
        }

        // removing children changes the directory's mtime. capture timestamps here and compare
        // them against the clock in dir_post, once the children have finished
        let time_filter = match &settings.time_filter {
            Some(filter) => Some(
                filter
                    .snapshot_handle(handle, congestion::Side::Source, path)
                    .await,
            ),
            None => None,
        };
        // the path-only half of the "traversed only" decision: a directory is "traversed only" when
        // include filters are active and the directory itself doesn't directly match an include
        // pattern (it was entered only to search for matching content). `dir_post` combines this
        // with "nothing was removed". exclude-only filters never produce traversed-only directories
        // because `directly_matches_include` returns true when no includes exist.
        let matches_no_include = settings
            .filter
            .as_ref()
            .is_some_and(|f| f.has_includes() && !f.directly_matches_include(&cx.rel_path, true));
        // when the directory lacks owner write/execute we relax it so its contents can be cleared.
        // the relax goes through the directory's own `O_PATH` handle (via /proc), which works even
        // on a 0000-mode dir a non-root owner cannot open O_RDONLY — so it must happen BEFORE
        // `open_dir`. the passive state carried in `RmDirState` restores the original mode only if
        // filtering deliberately retains the directory. errors, cancellation, and intended removal
        // simply drop it. dry-run skips the relax entirely.
        let mut relaxed: Option<RelaxedDir> = None;
        if settings.dry_run.is_none() {
            let original_mode =
                crate::preserve::Metadata::permissions(handle.meta()).mode() & 0o7777;
            // relax unless the owner already has full r/w/x. read is needed to enumerate the dir
            // (open_dir + getdents), and write+execute to unlink/rmdir its entries. 0o700 = u+rwx.
            // this is a superset of the old `readonly()` (no-write) trigger, and also covers dirs
            // missing owner read/execute that the old path-based read_dir would have failed on.
            if original_mode & 0o700 != 0o700 {
                tracing::debug!("directory is not writable/traversable - relax the permissions");
                // pin the inode before relaxing so a filter-retention branch can later restore that
                // exact directory even if its name has changed.
                let prepared = RelaxedDir::prepare(handle, original_mode)
                    .with_context(|| format!("failed to pin relaxed directory {path:?}"))
                    .map_err(|err| Error::new(err, Summary::default()))?;
                // gated as a Destination Chmod: the relax is a permission mutation that enables the
                // removal, so it shares the destructive side/bucket with the unlink/rmdir below.
                safedir::chmod_via_proc_fd(handle, congestion::Side::Destination, 0o700)
                    .await
                    .with_context(|| {
                        format!("failed to make {path:?} directory readable and writable")
                    })
                    .map_err(|err| Error::new(err, Summary::default()))?;
                relaxed = Some(prepared);
            }
        }
        // open the directory's real fd via the parent fd with O_NOFOLLOW|O_DIRECTORY: a directory
        // entry swapped to a symlink mid-walk fails closed here (ELOOP/ENOTDIR) — descent never
        // follows it outside the tree. this is the core rm -rf race closure.
        let (dir, _) = cx
            .parent
            .open_dir_with_meta(&cx.name)
            .await
            .with_context(|| format!("failed reading directory {path:?}"))
            .map_err(|err| Error::new(err, Summary::default()))?;
        dir.verify_same_inode(handle)
            .await
            .with_context(|| {
                format!("directory {path:?} changed identity before descent (possible TOCTOU swap)")
            })
            .map_err(|err| Error::new(err, Summary::default()))?;
        let dir = Arc::new(dir);
        Ok(DirAction::Descend {
            dir,
            child_ctx: (),
            state: RmDirState {
                relaxed,
                time_filter,
                matches_no_include,
            },
        })
    }

    async fn dir_post(
        &self,
        cx: &EntryCx,
        state: RmDirState,
        child_result: DirPostInput<Self>,
    ) -> Result<Summary, Error> {
        let prog_track = &self.prog_track;
        let settings = &self.settings;
        let path = cx.real_path.as_path();
        let RmDirState {
            relaxed,
            time_filter,
            matches_no_include,
        } = state;
        // a child failed (keep-going mode — fail-early aborts before `dir_post`). do not rmdir or
        // attempt metadata rollback; return the partial summary with the error.
        let mut rm_summary = match child_result {
            Ok((summary, _)) => summary,
            Err(err) => return Err(err),
        };
        tracing::debug!("finally remove the empty directory");
        let anything_removed = rm_summary.files_removed > 0
            || rm_summary.symlinks_removed > 0
            || rm_summary.directories_removed > 0;
        // directories that directly match an include pattern (e.g. --include target/) should be
        // removed even if empty; only those merely traversed for matches are left intact.
        let traversed_only = !anything_removed && matches_no_include;
        // evaluate the directory's own time filter to decide whether to remove it.
        // the time filter is an entry filter, not a subtree gate: children are already handled
        // by their own recursive calls, so this decision only controls the final rmdir.
        let dir_passes_time_filter = evaluate_dir_time_filter(time_filter, path, settings)
            .map_err(|err| Error::new(err, rm_summary))?;
        // handle dry-run mode for directories.
        // `traversed_only` catches dirs only entered to search for include pattern matches.
        // `anything_skipped` catches dirs that would still have content after partial removal.
        // `!dir_passes_time_filter` catches dirs whose own timestamps disqualify removal.
        // the real-mode path below only needs `traversed_only` and `!dir_passes_time_filter`
        // because the subsequent `rmdir_at` call handles the non-empty case via ENOTEMPTY.
        if settings.dry_run.is_some() {
            return Ok(finish_dir_post_dry_run(
                prog_track,
                path,
                rm_summary,
                traversed_only,
                dir_passes_time_filter,
            ));
        }
        // skip directories that were only traversed to look for include matches.
        // not needed for exclude-only filters or directly-matched directories.
        // non-empty directories are handled by the ENOTEMPTY check below.
        if traversed_only {
            tracing::debug!(
                "directory {:?} had nothing removed, leaving it intact",
                &path
            );
            restore_retained_dir(relaxed, path)
                .await
                .map_err(|err| Error::new(err, rm_summary))?;
            return Ok(rm_summary);
        }
        // skip directories whose own timestamps don't satisfy the time filter.
        // children have already been processed; this only gates the dir's own removal.
        if !dir_passes_time_filter {
            tracing::debug!(
                "directory {:?} skipped by time filter, leaving it intact",
                &path
            );
            prog_track.directories_skipped.inc();
            rm_summary.directories_skipped += 1;
            restore_retained_dir(relaxed, path)
                .await
                .map_err(|err| Error::new(err, rm_summary))?;
            return Ok(rm_summary);
        }
        // when filtering is active, directories may not be empty because we only removed matching
        // files (includes) or skipped excluded files; use rmdir (not a recursive remove) so
        // non-empty directories fail gracefully with ENOTEMPTY. fd-relative rmdir cannot escape
        // the held parent and can remove only the empty directory occupying this name when the
        // syscall runs. A separate identity observation could not bind this by-name mutation, so
        // finalization performs the one removal syscall directly.
        #[cfg(test)]
        let _final_rmdir_gate_visit = {
            // this gate tests mode-restoration ordering only; finalization intentionally retains
            // no entry fd or identity handle for the by-name rmdir
            crate::testutils::wait_on_blocking_path_gate(path, libc::AT_FDCWD)
        };
        let any_filter_active = settings.filter.is_some() || settings.time_filter.is_some();
        match cx
            .parent
            .rmdir_at_on(&cx.name, congestion::Side::Destination)
            .await
        {
            Ok(()) => {
                prog_track.directories_removed.inc();
                rm_summary.directories_removed += 1;
            }
            Err(err) if any_filter_active => {
                // with filtering, it's expected that directories may not be empty because we only
                // removed matching files; raw_os_error 39 is ENOTEMPTY on Linux. this is not an
                // error — surface it at info so users can see which directories survived.
                if err.kind() == std::io::ErrorKind::DirectoryNotEmpty
                    || err.raw_os_error() == Some(39)
                {
                    tracing::info!(
                        "directory {:?} not empty after filtering, leaving it intact",
                        &path
                    );
                    restore_retained_dir(relaxed, path)
                        .await
                        .map_err(|restore_err| Error::new(restore_err, rm_summary))?;
                } else {
                    return Err(Error::new(
                        anyhow!(err).context(format!("failed removing directory {:?}", &path)),
                        rm_summary,
                    ));
                }
            }
            Err(err) => {
                return Err(Error::new(
                    anyhow!(err).context(format!("failed removing directory {:?}", &path)),
                    rm_summary,
                ));
            }
        }
        Ok(rm_summary)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DryRunMode;
    use crate::testutils;
    use crate::walk_driver::ProcessedChildren;
    use tracing_test::traced_test;

    static PROGRESS: std::sync::LazyLock<progress::Progress> =
        std::sync::LazyLock::new(progress::Progress::new);

    #[tokio::test(flavor = "current_thread")]
    #[expect(
        clippy::too_many_lines,
        reason = "four-case matrix test verifying display path and partial counts on hinted failures"
    )]
    async fn hinted_failure_keeps_the_full_display_path_and_partial_counts() -> anyhow::Result<()> {
        use std::os::unix::ffi::OsStrExt as _;
        use std::path::{Path, PathBuf};
        static FIXTURE_PROGRESS: std::sync::LazyLock<progress::Progress> =
            std::sync::LazyLock::new(progress::Progress::new);
        let failed_name = OsStr::from_bytes(b"bad-\xfe");
        let directory_name = OsStr::from_bytes(b"nested-\xfd");
        let display = PathBuf::from(OsStr::from_bytes(b"display//./branch-\xff"));
        let _dispatch = tracing::dispatcher::set_default(&tracing::Dispatch::none());
        for (fail_unlink, alone) in [(false, true), (false, false), (true, true), (true, false)] {
            let root = tempfile::tempdir()?;
            let nested = root.path().join(directory_name);
            let mut entries = vec![(failed_name.to_owned(), Some(EntryKind::File))];
            if !alone {
                std::fs::create_dir(&nested)?;
                std::fs::write(nested.join("inside"), b"inside")?;
                std::fs::write(root.path().join("good"), b"abc")?;
                entries.extend([
                    ("good".into(), Some(EntryKind::File)),
                    (directory_name.to_owned(), Some(EntryKind::File)),
                ]);
            }
            let failed = root.path().join(failed_name);
            let _fail_unlink = if fail_unlink {
                std::fs::write(&failed, b"keep this one")?;
                Some(testutils::BlockingPathGate::fail_once(
                    failed.join(".rcp-unlink"),
                    libc::EACCES,
                ))
            } else {
                None
            };
            let parent =
                Arc::new(Dir::open_root_dir(root.path(), false, congestion::Side::Source).await?);
            let cx = EntryCx::root(
                Arc::clone(&parent),
                OsStr::new("tree").to_owned(),
                display.clone(),
                &FIXTURE_PROGRESS,
            )
            .with_relative_path(Path::new("logical-filter-coordinate").into());
            let visitor = Arc::new(RmVisitor {
                protection: None,
                prog_track: (&FIXTURE_PROGRESS).into(),
                use_leaf_snapshot: true,
                settings: Settings {
                    fail_early: false,
                    dry_run: None,
                    filter: None,
                    time_filter: None,
                },
            });
            let before = FIXTURE_PROGRESS.ops.get();
            let error = crate::walk_driver::walk_dir_entries(visitor, parent, &cx, &(), entries)
                .await
                .expect_err("the missing entry or failed unlink must be reported");
            let after = FIXTURE_PROGRESS.ops.get();
            let expected_ops = if alone { 1 } else { 4 };
            assert_eq!(after.started - before.started, expected_ops);
            assert_eq!(after.finished - before.finished, expected_ops);
            let (errno, phase) = if fail_unlink {
                (libc::EACCES, "failed removing")
            } else {
                (libc::ENOENT, "failed reading metadata from")
            };
            assert_eq!(
                error
                    .source
                    .downcast_ref::<std::io::Error>()
                    .and_then(std::io::Error::raw_os_error),
                Some(errno),
            );
            let expected_path = display.join(failed_name);
            assert_eq!(
                error.source.to_string(),
                format!("{phase} {expected_path:?}")
            );
            let counts = error.summary;
            assert_eq!(
                (
                    counts.files_removed,
                    counts.bytes_removed,
                    counts.directories_removed
                ),
                if alone { (0, 0, 0) } else { (2, 9, 1) }
            );
            assert_eq!(
                (
                    counts.symlinks_removed,
                    counts.files_skipped,
                    counts.symlinks_skipped,
                    counts.directories_skipped
                ),
                (0, 0, 0, 0)
            );
            if fail_unlink {
                assert_eq!(std::fs::read(&failed)?, b"keep this one");
            } else {
                assert!(!failed.try_exists()?);
            }
            assert!(!nested.try_exists()?);
            assert!(!root.path().join("good").try_exists()?);
        }
        Ok(())
    }

    /// The descriptors of this process that refer to `path`, as `/proc` names them.
    fn descriptors_on(path: &std::path::Path) -> std::io::Result<Vec<String>> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir("/proc/self/fd")? {
            let entry = entry?;
            // the descriptor that lists the directory is gone by the time it is looked at
            if std::fs::read_link(entry.path()).is_ok_and(|target| target == path) {
                found.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        Ok(found)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_classified_file_is_unlinked_after_its_handle_is_closed() -> anyhow::Result<()> {
        // a network filesystem client keeps a file whose name is removed while it is still open:
        // NFS renames it to .nfsXXXX and removes it at the close, three requests where one does
        static FIXTURE_PROGRESS: std::sync::LazyLock<progress::Progress> =
            std::sync::LazyLock::new(progress::Progress::new);
        let root = tempfile::tempdir()?;
        let directory = root.path().canonicalize()?;
        let victim = directory.join("victim");
        std::fs::write(&victim, b"abc")?;
        let mut gate = testutils::BlockingPathGate::install(victim.join(".rcp-unlink"));
        let parent =
            Arc::new(Dir::open_root_dir(&directory, false, congestion::Side::Source).await?);
        let cx = EntryCx::root(
            Arc::clone(&parent),
            OsStr::new("tree").to_owned(),
            directory.clone(),
            &FIXTURE_PROGRESS,
        );
        // without the snapshot path every entry is classified through a handle, as it is under a
        // filter, in a pruning copy, and for an entry whose listing names no type
        let visitor = Arc::new(RmVisitor {
            protection: None,
            prog_track: (&FIXTURE_PROGRESS).into(),
            use_leaf_snapshot: false,
            settings: Settings {
                fail_early: false,
                dry_run: None,
                filter: None,
                time_filter: None,
            },
        });
        let entries = vec![(std::ffi::OsString::from("victim"), None)];
        let removal = tokio::spawn(async move {
            crate::walk_driver::walk_dir_entries(visitor, parent, &cx, &(), entries).await
        });
        // the blocking job now waits immediately before its unlinkat
        gate.wait_started().await?;
        let open = descriptors_on(&victim)?;
        gate.release_all();
        let (summary, _) = removal.await?.map_err(|error| error.source)?;
        assert_eq!(
            open,
            Vec::<String>::new(),
            "descriptors still open on the file when it was unlinked"
        );
        assert_eq!((summary.files_removed, summary.bytes_removed), (1, 3));
        assert!(!victim.try_exists()?);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn no_write_permission() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let filepaths = vec![
            test_path.join("foo").join("0.txt"),
            test_path.join("foo").join("bar").join("2.txt"),
            test_path.join("foo").join("baz").join("4.txt"),
            test_path.join("foo").join("baz"),
        ];
        for fpath in &filepaths {
            // change file permissions to not readable and not writable
            tokio::fs::set_permissions(&fpath, std::fs::Permissions::from_mode(0o555)).await?;
        }
        let summary = rm(
            &PROGRESS,
            &test_path.join("foo"),
            &Settings {
                fail_early: false,
                filter: None,
                dry_run: None,
                time_filter: None,
            },
        )
        .await?;
        assert!(!test_path.join("foo").exists());
        assert_eq!(summary.files_removed, 5);
        assert_eq!(summary.symlinks_removed, 2);
        assert_eq!(summary.directories_removed, 3);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn removal_error_leaves_temporary_directory_mode() -> Result<(), anyhow::Error> {
        // once removal starts, rrm does not try to roll temporary directory metadata back on an
        // error. the directory could disappear or change identity immediately after any attempted
        // cleanup, so restoration is limited to branches that deliberately retain the directory.
        //
        // trigger the remove_dir error path by making the dst's parent non-writable: rm can
        // chmod-relax dst and successfully unlink its contents (write on dst is granted by the
        // relax), but the final remove_dir(dst) needs write permission on the parent, which it
        // doesn't have → EACCES. the error leaves dst at the temporary 0o700 mode.
        let tmp = tempfile::tempdir()?;
        let parent = tmp.path().join("parent");
        let dst = parent.join("dst");
        tokio::fs::create_dir(&parent).await?;
        tokio::fs::create_dir(&dst).await?;
        tokio::fs::write(dst.join("inside.txt"), b"x").await?;
        // dst is read-only → rm relaxes it.
        tokio::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o555)).await?;
        // parent is read-only (still traversable via the execute bit) → remove_dir(dst) fails.
        tokio::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o555)).await?;

        let result = rm(
            &PROGRESS,
            &dst,
            &Settings {
                fail_early: false,
                filter: None,
                dry_run: None,
                time_filter: None,
            },
        )
        .await;

        // restore parent writability so we can stat dst and clean up regardless of the assertion.
        tokio::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755)).await?;

        assert!(
            result.is_err(),
            "rm must fail when its dst can be emptied but the parent dir blocks remove_dir"
        );
        let mode = tokio::fs::metadata(&dst).await?.permissions().mode() & 0o7777;
        assert_eq!(
            mode, 0o700,
            "a removal error unexpectedly restored the temporary directory mode (got {mode:o}o)"
        );

        // cleanup
        tokio::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o755)).await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn parent_dir_no_write_permission() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        // make parent directory read-only (no write permission)
        tokio::fs::set_permissions(
            &test_path.join("foo").join("bar"),
            std::fs::Permissions::from_mode(0o555),
        )
        .await?;
        let result = rm(
            &PROGRESS,
            &test_path.join("foo").join("bar").join("2.txt"),
            &Settings {
                fail_early: true,
                filter: None,
                dry_run: None,
                time_filter: None,
            },
        )
        .await;
        // should fail with permission denied error
        assert!(result.is_err());
        let err = result.unwrap_err();
        let err_string = format!("{err:#}");
        // verify the error chain includes "Permission denied"
        assert!(
            err_string.contains("Permission denied") || err_string.contains("permission denied"),
            "Error should contain 'Permission denied' but got: {err_string}"
        );
        Ok(())
    }

    mod filter_tests {
        use super::*;
        use crate::filter::FilterSettings;
        /// Test that path-based patterns (with /) work correctly with nested paths.
        #[tokio::test]
        #[traced_test]
        async fn test_path_pattern_matches_nested_files() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            // create filter that should only remove files in bar/ directory
            let mut filter = FilterSettings::new();
            filter.add_include("bar/*.txt").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path.join("foo"),
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?;
            // should only remove files matching bar/*.txt pattern (bar/1.txt, bar/2.txt, bar/3.txt)
            assert_eq!(
                summary.files_removed, 3,
                "should remove 3 files matching bar/*.txt"
            );
            // each file is 1 byte ("1", "2", "3")
            assert_eq!(summary.bytes_removed, 3, "should report 3 bytes removed");
            // verify the right files were removed
            assert!(
                !test_path.join("foo/bar/1.txt").exists(),
                "bar/1.txt should be removed"
            );
            assert!(
                !test_path.join("foo/bar/2.txt").exists(),
                "bar/2.txt should be removed"
            );
            assert!(
                !test_path.join("foo/bar/3.txt").exists(),
                "bar/3.txt should be removed"
            );
            // verify files outside the pattern still exist
            assert!(
                test_path.join("foo/0.txt").exists(),
                "0.txt should still exist"
            );
            Ok(())
        }
        /// Test that filters are applied to top-level file arguments.
        #[tokio::test]
        #[traced_test]
        async fn test_filter_applies_to_single_file_source() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            // create filter that excludes .txt files
            let mut filter = FilterSettings::new();
            filter.add_exclude("*.txt").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path.join("foo/0.txt"), // single file source
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?;
            // the file should NOT be removed because it matches the exclude pattern
            assert_eq!(
                summary.files_removed, 0,
                "file matching exclude pattern should not be removed"
            );
            assert!(
                test_path.join("foo/0.txt").exists(),
                "excluded file should still exist"
            );
            Ok(())
        }
        /// Test that filters apply to root directories with simple exclude patterns.
        #[tokio::test]
        #[traced_test]
        async fn test_filter_applies_to_root_directory() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create a directory that should be excluded
            tokio::fs::create_dir_all(test_path.join("excluded_dir")).await?;
            tokio::fs::write(test_path.join("excluded_dir/file.txt"), "content").await?;
            // create filter that excludes *_dir/ directories
            let mut filter = FilterSettings::new();
            filter.add_exclude("*_dir/").unwrap();
            let result = rm(
                &PROGRESS,
                &test_path.join("excluded_dir"),
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?;
            // directory should NOT be removed because it matches exclude pattern
            assert_eq!(
                result.directories_removed, 0,
                "root directory matching exclude should not be removed"
            );
            assert!(
                test_path.join("excluded_dir").exists(),
                "excluded root directory should still exist"
            );
            Ok(())
        }
        /// Test that filters apply to root symlinks with simple exclude patterns.
        #[tokio::test]
        #[traced_test]
        async fn test_filter_applies_to_root_symlink() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create a target file and a symlink to it
            tokio::fs::write(test_path.join("target.txt"), "content").await?;
            tokio::fs::symlink(
                test_path.join("target.txt"),
                test_path.join("excluded_link"),
            )
            .await?;
            // create filter that excludes *_link
            let mut filter = FilterSettings::new();
            filter.add_exclude("*_link").unwrap();
            let result = rm(
                &PROGRESS,
                &test_path.join("excluded_link"),
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?;
            // symlink should NOT be removed because it matches exclude pattern
            assert_eq!(
                result.symlinks_removed, 0,
                "root symlink matching exclude should not be removed"
            );
            assert!(
                test_path.join("excluded_link").exists(),
                "excluded root symlink should still exist"
            );
            Ok(())
        }
        /// Test combined include and exclude patterns (exclude takes precedence).
        #[tokio::test]
        #[traced_test]
        async fn test_combined_include_exclude_patterns() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            // test structure from setup_test_dir:
            // foo/
            //   0.txt
            //   bar/ (1.txt, 2.txt, 3.txt)
            //   baz/ (4.txt, 5.txt symlink, 6.txt symlink)
            // include all .txt files in bar/, but exclude 2.txt specifically
            let mut filter = FilterSettings::new();
            filter.add_include("bar/*.txt").unwrap();
            filter.add_exclude("bar/2.txt").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path.join("foo"),
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?;
            // should remove: bar/1.txt, bar/3.txt = 2 files
            // should skip: bar/2.txt (excluded by pattern), 0.txt (excluded by default - no match) = 2 files
            assert_eq!(summary.files_removed, 2, "should remove 2 files");
            assert_eq!(
                summary.files_skipped, 2,
                "should skip 2 files (bar/2.txt excluded, 0.txt no match)"
            );
            // verify
            assert!(
                !test_path.join("foo/bar/1.txt").exists(),
                "bar/1.txt should be removed"
            );
            assert!(
                test_path.join("foo/bar/2.txt").exists(),
                "bar/2.txt should be excluded"
            );
            assert!(
                !test_path.join("foo/bar/3.txt").exists(),
                "bar/3.txt should be removed"
            );
            Ok(())
        }
        /// Test that skipped counts accurately reflect what was filtered.
        #[tokio::test]
        #[traced_test]
        async fn test_skipped_counts_comprehensive() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            // test structure from setup_test_dir:
            // foo/
            //   0.txt
            //   bar/ (1.txt, 2.txt, 3.txt)
            //   baz/ (4.txt, 5.txt symlink, 6.txt symlink)
            // exclude bar/ directory entirely
            let mut filter = FilterSettings::new();
            filter.add_exclude("bar/").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path.join("foo"),
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?;
            // removed: 0.txt, baz/4.txt = 2 files
            // removed: baz/5.txt symlink, baz/6.txt symlink = 2 symlinks
            // removed: baz = 1 directory (foo cannot be removed because bar still exists)
            // skipped: bar directory (1 dir) - contents not counted since whole dir skipped
            assert_eq!(summary.files_removed, 2, "should remove 2 files");
            assert_eq!(summary.symlinks_removed, 2, "should remove 2 symlinks");
            assert_eq!(
                summary.directories_removed, 1,
                "should remove 1 directory (baz only, foo not empty)"
            );
            assert_eq!(
                summary.directories_skipped, 1,
                "should skip 1 directory (bar)"
            );
            // bar should still exist
            assert!(
                test_path.join("foo/bar").exists(),
                "bar directory should still exist"
            );
            // foo should still exist (not empty because bar is still there)
            assert!(
                test_path.join("foo").exists(),
                "foo directory should still exist (contains bar)"
            );
            Ok(())
        }
        /// Test that empty directories are not removed when they were only traversed to look
        /// for matches (regression test for bug where --include='foo' would remove empty dir baz).
        #[tokio::test]
        #[traced_test]
        async fn test_empty_dir_not_removed_when_only_traversed() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // test/
            //   foo (file)
            //   bar (file)
            //   baz/ (empty directory)
            tokio::fs::write(test_path.join("foo"), "content").await?;
            tokio::fs::write(test_path.join("bar"), "content").await?;
            tokio::fs::create_dir(test_path.join("baz")).await?;
            // include only 'foo' file
            let mut filter = FilterSettings::new();
            filter.add_include("foo").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?;
            // only 'foo' should be removed
            assert_eq!(summary.files_removed, 1, "should remove only 'foo' file");
            assert_eq!(
                summary.directories_removed, 0,
                "should NOT remove empty 'baz' directory"
            );
            // verify foo was removed
            assert!(!test_path.join("foo").exists(), "foo should be removed");
            // verify bar still exists (not matching include pattern)
            assert!(test_path.join("bar").exists(), "bar should still exist");
            // verify empty baz directory still exists
            assert!(
                test_path.join("baz").exists(),
                "empty baz directory should NOT be removed"
            );
            Ok(())
        }
        /// Test that empty directories ARE removed with exclude-only filters.
        /// Unlike include filters (where empty dirs are only traversed for matches),
        /// exclude-only filters should not prevent removal of empty directories.
        #[tokio::test]
        #[traced_test]
        async fn test_exclude_only_removes_empty_directory() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // test/
            //   foo (file)
            //   bar.log (file)
            //   baz/ (empty directory)
            tokio::fs::write(test_path.join("foo"), "content").await?;
            tokio::fs::write(test_path.join("bar.log"), "content").await?;
            tokio::fs::create_dir(test_path.join("baz")).await?;
            // exclude only .log files
            let mut filter = FilterSettings::new();
            filter.add_exclude("*.log").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?;
            // foo should be removed, bar.log should be skipped, baz/ should be removed
            assert_eq!(summary.files_removed, 1, "should remove 'foo'");
            assert_eq!(summary.files_skipped, 1, "should skip 'bar.log'");
            assert_eq!(
                summary.directories_removed, 1,
                "should remove empty 'baz' directory"
            );
            assert!(!test_path.join("foo").exists(), "foo should be removed");
            assert!(
                test_path.join("bar.log").exists(),
                "bar.log should still exist"
            );
            assert!(
                !test_path.join("baz").exists(),
                "empty baz directory should be removed"
            );
            Ok(())
        }
        /// Test that empty directories are not removed in dry-run mode when only traversed.
        #[tokio::test]
        #[traced_test]
        async fn test_dry_run_empty_dir_not_reported_as_removed() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // test/
            //   foo (file)
            //   bar (file)
            //   baz/ (empty directory)
            tokio::fs::write(test_path.join("foo"), "content").await?;
            tokio::fs::write(test_path.join("bar"), "content").await?;
            tokio::fs::create_dir(test_path.join("baz")).await?;
            // include only 'foo' file
            let mut filter = FilterSettings::new();
            filter.add_include("foo").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: Some(DryRunMode::Explain),
                    time_filter: None,
                },
            )
            .await?;
            // only 'foo' should be reported as would-be-removed
            assert_eq!(
                summary.files_removed, 1,
                "should report only 'foo' would be removed"
            );
            assert_eq!(
                summary.directories_removed, 0,
                "should NOT report empty 'baz' would be removed"
            );
            // verify nothing was actually removed (dry-run mode)
            assert!(test_path.join("foo").exists(), "foo should still exist");
            assert!(test_path.join("bar").exists(), "bar should still exist");
            assert!(test_path.join("baz").exists(), "baz should still exist");
            Ok(())
        }
        /// Test that an empty directory directly matching an include pattern IS removed.
        /// Unlike traversed-only directories, directly matched ones are explicit targets.
        #[tokio::test]
        #[traced_test]
        async fn test_include_directly_matched_empty_dir_is_removed() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // test/
            //   foo (file)
            //   baz/ (empty directory)
            tokio::fs::write(test_path.join("foo"), "content").await?;
            tokio::fs::create_dir(test_path.join("baz")).await?;
            // include pattern that directly matches the directory
            let mut filter = FilterSettings::new();
            filter.add_include("baz/").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?;
            assert_eq!(
                summary.directories_removed, 1,
                "should remove directly matched empty 'baz' directory"
            );
            assert_eq!(summary.files_removed, 0, "should not remove 'foo'");
            assert!(test_path.join("foo").exists(), "foo should still exist");
            assert!(
                !test_path.join("baz").exists(),
                "directly matched empty baz directory should be removed"
            );
            Ok(())
        }
    }
    mod dry_run_tests {
        use super::*;
        use crate::filter::FilterSettings;

        #[tokio::test(flavor = "current_thread")]
        async fn dry_run_rechecks_a_directory_hint_before_previewing_an_included_file()
        -> Result<(), anyhow::Error> {
            let root = testutils::create_temp_dir().await?;
            let target = root.join("target");
            tokio::fs::create_dir(&target).await?;
            tokio::fs::write(target.join("node"), "CURRENT").await?;
            let mut filter = FilterSettings::new();
            filter.add_exclude("node/")?;
            assert!(!matches!(
                filter.should_include(std::path::Path::new("node"), true),
                crate::filter::FilterResult::Included
            ));
            assert!(matches!(
                filter.should_include(std::path::Path::new("node"), false),
                crate::filter::FilterResult::Included
            ));
            let settings = Settings {
                fail_early: false,
                filter: Some(filter),
                dry_run: Some(DryRunMode::Brief),
                time_filter: None,
            };
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let target_dir =
                Arc::new(Dir::open_root_dir(&target, false, congestion::Side::Source).await?);
            let visitor = Arc::new(RmVisitor {
                use_leaf_snapshot: false,
                protection: None,
                prog_track: (&PROGRESS).into(),
                settings,
            });
            let root_cx = EntryCx::root(
                Arc::clone(&target_dir),
                std::ffi::OsString::from("target"),
                target.clone(),
                &PROGRESS,
            );
            let result = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(20),
                    crate::task_scope::scope_tasks(crate::walk_driver::walk_dir_entries(
                        visitor,
                        target_dir,
                        &root_cx,
                        &(),
                        vec![(std::ffi::OsString::from("node"), Some(EntryKind::Dir))],
                    )),
                )
                .await
                .context("rm dry-run hint recheck did not finish at a cap of one")??;
            let returned = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(20),
                    throttle::pending_meta_permit(),
                )
                .await
                .context("rm dry-run hint recheck did not return pending-meta capacity")?;
            drop(returned);
            let (summary, processed) = result;
            assert!(processed.names().is_none());
            assert_eq!(summary.files_removed, 1);
            assert_eq!(summary.directories_skipped, 0);
            assert_eq!(
                tokio::fs::read_to_string(target.join("node")).await?,
                "CURRENT"
            );
            Ok(())
        }

        /// Test that dry-run mode doesn't modify permissions on read-only directories.
        #[tokio::test]
        #[traced_test]
        async fn test_dry_run_preserves_readonly_permissions() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            let readonly_dir = test_path.join("foo/bar");
            // make the directory read-only
            tokio::fs::set_permissions(&readonly_dir, std::fs::Permissions::from_mode(0o555))
                .await?;
            // verify it's read-only
            let before_mode = tokio::fs::metadata(&readonly_dir)
                .await?
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(
                before_mode, 0o555,
                "directory should be read-only before dry-run"
            );
            let summary = rm(
                &PROGRESS,
                &readonly_dir,
                &Settings {
                    fail_early: false,
                    filter: None,
                    dry_run: Some(DryRunMode::Brief),
                    time_filter: None,
                },
            )
            .await?;
            // verify the directory still exists (dry-run shouldn't remove it)
            assert!(
                readonly_dir.exists(),
                "directory should still exist after dry-run"
            );
            // verify permissions weren't changed
            let after_mode = tokio::fs::metadata(&readonly_dir)
                .await?
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(
                after_mode, 0o555,
                "dry-run should not modify directory permissions"
            );
            // verify summary shows what would be removed
            assert!(
                summary.directories_removed > 0 || summary.files_removed > 0,
                "dry-run should report what would be removed"
            );
            Ok(())
        }
        /// Test that dry-run mode with filtering correctly handles directories that
        /// wouldn't be empty after filtering.
        #[tokio::test]
        #[traced_test]
        async fn test_dry_run_with_filter_non_empty_directory() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            // test structure from setup_test_dir:
            // foo/
            //   0.txt
            //   bar/ (1.txt, 2.txt, 3.txt)
            //   baz/ (4.txt, 5.txt symlink, 6.txt symlink)
            // exclude bar/ - so foo would not be empty after removing (bar still there)
            let mut filter = crate::filter::FilterSettings::new();
            filter.add_exclude("bar/").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path.join("foo"),
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: Some(DryRunMode::Brief),
                    time_filter: None,
                },
            )
            .await?;
            // dry-run shouldn't actually remove anything
            assert!(
                test_path.join("foo").exists(),
                "foo should still exist after dry-run"
            );
            // verify summary reflects what WOULD happen:
            // - files: 0.txt, baz/4.txt would be removed = 2
            // - symlinks: baz/5.txt, baz/6.txt would be removed = 2
            // - directories: baz would be removed, but NOT foo (bar is skipped, so foo not empty)
            // - skipped: bar directory = 1
            assert_eq!(
                summary.files_removed, 2,
                "should report 2 files would be removed"
            );
            assert_eq!(
                summary.symlinks_removed, 2,
                "should report 2 symlinks would be removed"
            );
            assert_eq!(
                summary.directories_removed, 1,
                "should report only baz (not foo) would be removed"
            );
            assert_eq!(
                summary.directories_skipped, 1,
                "should report bar directory skipped"
            );
            Ok(())
        }
        /// Test that dry-run with exclude-only filter correctly reports empty directories
        /// as would-be-removed (unlike include filters where empty dirs are only traversed).
        #[tokio::test]
        #[traced_test]
        async fn test_dry_run_exclude_only_reports_empty_dir_removed() -> Result<(), anyhow::Error>
        {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // test/
            //   foo (file)
            //   bar.log (file)
            //   baz/ (empty directory)
            tokio::fs::write(test_path.join("foo"), "content").await?;
            tokio::fs::write(test_path.join("bar.log"), "content").await?;
            tokio::fs::create_dir(test_path.join("baz")).await?;
            // exclude only .log files
            let mut filter = FilterSettings::new();
            filter.add_exclude("*.log").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: Some(DryRunMode::Explain),
                    time_filter: None,
                },
            )
            .await?;
            // foo should be reported as would-be-removed, bar.log skipped, baz/ removed
            assert_eq!(
                summary.files_removed, 1,
                "should report 'foo' would be removed"
            );
            assert_eq!(
                summary.files_skipped, 1,
                "should report 'bar.log' would be skipped"
            );
            assert_eq!(
                summary.directories_removed, 1,
                "should report empty 'baz' directory would be removed"
            );
            // verify nothing was actually removed (dry-run mode)
            assert!(test_path.join("foo").exists(), "foo should still exist");
            assert!(
                test_path.join("bar.log").exists(),
                "bar.log should still exist"
            );
            assert!(test_path.join("baz").exists(), "baz should still exist");
            Ok(())
        }
        /// Test that dry-run correctly reports removal of an empty directory that directly
        /// matches an include pattern (not merely traversed).
        #[tokio::test]
        #[traced_test]
        async fn test_dry_run_include_directly_matched_empty_dir_reported()
        -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // test/
            //   foo (file)
            //   baz/ (empty directory)
            tokio::fs::write(test_path.join("foo"), "content").await?;
            tokio::fs::create_dir(test_path.join("baz")).await?;
            // include pattern that directly matches the directory
            let mut filter = FilterSettings::new();
            filter.add_include("baz/").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    dry_run: Some(DryRunMode::Explain),
                    time_filter: None,
                },
            )
            .await?;
            assert_eq!(
                summary.directories_removed, 1,
                "should report directly matched empty 'baz' would be removed"
            );
            assert_eq!(summary.files_removed, 0, "should not report 'foo'");
            // verify nothing was actually removed (dry-run mode)
            assert!(test_path.join("foo").exists(), "foo should still exist");
            assert!(test_path.join("baz").exists(), "baz should still exist");
            Ok(())
        }
    }
    mod time_filter_tests {
        use super::*;

        fn set_mtime_age(path: &std::path::Path, age: std::time::Duration) -> anyhow::Result<()> {
            let past = filetime::FileTime::from_system_time(std::time::SystemTime::now() - age);
            filetime::set_file_mtime(path, past)?;
            Ok(())
        }

        /// File with mtime older than threshold is removed.
        #[tokio::test]
        #[traced_test]
        async fn removes_files_older_than_modified_before() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let file = test_path.join("old.txt");
            tokio::fs::write(&file, "x").await?;
            set_mtime_age(&file, std::time::Duration::from_hours(2))?;
            // age test_path so the root dir passes its own time filter check
            set_mtime_age(&test_path, std::time::Duration::from_hours(2))?;
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: None,
                    time_filter: Some(TimeFilter {
                        modified_before: Some(std::time::Duration::from_hours(1)),
                        created_before: None,
                    }),
                    dry_run: None,
                },
            )
            .await?;
            assert_eq!(summary.files_removed, 1, "old file should be removed");
            assert_eq!(summary.files_skipped, 0);
            assert!(!file.exists(), "old.txt should be removed");
            Ok(())
        }

        /// File with mtime newer than threshold is skipped.
        #[tokio::test]
        #[traced_test]
        async fn keeps_files_newer_than_modified_before() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let file = test_path.join("new.txt");
            tokio::fs::write(&file, "x").await?;
            set_mtime_age(&file, std::time::Duration::from_mins(1))?;
            set_mtime_age(&test_path, std::time::Duration::from_hours(2))?;
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: None,
                    time_filter: Some(TimeFilter {
                        modified_before: Some(std::time::Duration::from_hours(1)),
                        created_before: None,
                    }),
                    dry_run: None,
                },
            )
            .await?;
            assert_eq!(summary.files_removed, 0, "new file should not be removed");
            assert_eq!(summary.files_skipped, 1, "new file should be skipped");
            assert!(file.exists(), "new.txt should still exist");
            Ok(())
        }

        /// A fresh subdirectory is descended into (children are handled individually),
        /// but the `fresh_dir` itself is not removed because its own mtime is too recent.
        #[tokio::test]
        #[traced_test]
        async fn fresh_subdirectory_is_descended_but_not_removed() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let old_file = test_path.join("old.txt");
            let fresh_dir = test_path.join("fresh_dir");
            let fresh_child = fresh_dir.join("fresh_child.txt");
            let old_child = fresh_dir.join("old_child.txt");
            tokio::fs::write(&old_file, "x").await?;
            tokio::fs::create_dir(&fresh_dir).await?;
            tokio::fs::write(&fresh_child, "x").await?;
            tokio::fs::write(&old_child, "x").await?;
            set_mtime_age(&old_file, std::time::Duration::from_hours(2))?;
            set_mtime_age(&old_child, std::time::Duration::from_hours(2))?;
            // fresh_child keeps its recent mtime; so does fresh_dir (we took the mtime
            // snapshot before remove_file mutates it)
            set_mtime_age(&test_path, std::time::Duration::from_hours(2))?;
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: None,
                    time_filter: Some(TimeFilter {
                        modified_before: Some(std::time::Duration::from_hours(1)),
                        created_before: None,
                    }),
                    dry_run: None,
                },
            )
            .await?;
            // we descend into fresh_dir: old_child removed, fresh_child skipped
            assert_eq!(summary.files_removed, 2, "old.txt and old_child removed");
            assert_eq!(
                summary.files_skipped, 1,
                "fresh_child skipped inside fresh_dir"
            );
            assert_eq!(
                summary.directories_skipped, 1,
                "fresh_dir itself is skipped at removal time"
            );
            assert_eq!(
                summary.directories_removed, 0,
                "root survives because fresh_dir is still inside it"
            );
            assert!(!old_file.exists());
            assert!(!old_child.exists(), "old_child inside fresh_dir removed");
            assert!(
                fresh_dir.exists(),
                "fresh_dir kept despite its old child being removed"
            );
            assert!(fresh_child.exists(), "fresh_child inside fresh_dir kept");
            Ok(())
        }

        /// An old directory that still holds a new (skipped) file survives as non-empty.
        /// The leftover-dir case is not treated as an error.
        #[tokio::test]
        #[traced_test]
        async fn old_dir_with_new_file_leaves_non_empty_dir_without_error()
        -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let old_dir = test_path.join("old_dir");
            tokio::fs::create_dir(&old_dir).await?;
            let new_file = old_dir.join("new.txt");
            tokio::fs::write(&new_file, "x").await?;
            set_mtime_age(&new_file, std::time::Duration::from_mins(1))?;
            set_mtime_age(&old_dir, std::time::Duration::from_hours(2))?;
            set_mtime_age(&test_path, std::time::Duration::from_hours(2))?;
            tokio::fs::set_permissions(&old_dir, std::fs::Permissions::from_mode(0o555)).await?;
            let result = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: None,
                    time_filter: Some(TimeFilter {
                        modified_before: Some(std::time::Duration::from_hours(1)),
                        created_before: None,
                    }),
                    dry_run: None,
                },
            )
            .await;
            let summary = result.expect("ENOTEMPTY should not surface as an error");
            assert_eq!(summary.files_skipped, 1, "new file should be skipped");
            assert_eq!(
                summary.directories_removed, 0,
                "old_dir cannot be removed while new.txt remains"
            );
            assert!(old_dir.exists(), "old_dir should still exist");
            assert!(new_file.exists(), "new.txt should still exist");
            assert_eq!(
                tokio::fs::metadata(&old_dir).await?.permissions().mode() & 0o7777,
                0o555,
                "ENOTEMPTY retention did not restore the original directory mode"
            );
            // the 'left intact' message is logged at info level
            assert!(
                logs_contain("not empty after filtering, leaving it intact"),
                "should log ENOTEMPTY case at info"
            );
            Ok(())
        }

        /// An old, already-empty directory is removed by the time filter run.
        #[tokio::test]
        #[traced_test]
        async fn old_empty_directory_is_removed() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let old_empty = test_path.join("old_empty");
            tokio::fs::create_dir(&old_empty).await?;
            set_mtime_age(&old_empty, std::time::Duration::from_hours(2))?;
            set_mtime_age(&test_path, std::time::Duration::from_hours(2))?;
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: None,
                    time_filter: Some(TimeFilter {
                        modified_before: Some(std::time::Duration::from_hours(1)),
                        created_before: None,
                    }),
                    dry_run: None,
                },
            )
            .await?;
            // both old_empty and test_path itself are removed
            assert_eq!(summary.directories_removed, 2);
            assert!(!old_empty.exists());
            assert!(!test_path.exists());
            Ok(())
        }

        /// Time filter combines with glob exclude — both must pass for removal.
        #[tokio::test]
        #[traced_test]
        async fn time_filter_combines_with_glob_exclude() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let old_keep = test_path.join("keep.log");
            let old_drop = test_path.join("drop.txt");
            let new_drop = test_path.join("recent.txt");
            tokio::fs::write(&old_keep, "x").await?;
            tokio::fs::write(&old_drop, "x").await?;
            tokio::fs::write(&new_drop, "x").await?;
            set_mtime_age(&old_keep, std::time::Duration::from_hours(2))?;
            set_mtime_age(&old_drop, std::time::Duration::from_hours(2))?;
            set_mtime_age(&new_drop, std::time::Duration::from_mins(1))?;
            set_mtime_age(&test_path, std::time::Duration::from_hours(2))?;
            let mut filter = crate::filter::FilterSettings::new();
            filter.add_exclude("*.log").unwrap();
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: Some(filter),
                    time_filter: Some(TimeFilter {
                        modified_before: Some(std::time::Duration::from_hours(1)),
                        created_before: None,
                    }),
                    dry_run: None,
                },
            )
            .await?;
            // only old_drop passes both filters
            assert_eq!(summary.files_removed, 1, "only old_drop should be removed");
            assert_eq!(
                summary.files_skipped, 2,
                "old_keep and recent_drop should be skipped"
            );
            assert!(
                old_keep.exists(),
                "keep.log excluded by glob, should remain"
            );
            assert!(!old_drop.exists(), "drop.txt should be removed");
            assert!(new_drop.exists(), "recent.txt should remain (too new)");
            Ok(())
        }

        /// Dry-run with time filter previews removal without modifying files.
        #[tokio::test]
        #[traced_test]
        async fn time_filter_with_dry_run() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let old_file = test_path.join("old.txt");
            let new_file = test_path.join("new.txt");
            tokio::fs::write(&old_file, "x").await?;
            tokio::fs::write(&new_file, "x").await?;
            set_mtime_age(&old_file, std::time::Duration::from_hours(2))?;
            set_mtime_age(&new_file, std::time::Duration::from_mins(1))?;
            set_mtime_age(&test_path, std::time::Duration::from_hours(2))?;
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: None,
                    time_filter: Some(TimeFilter {
                        modified_before: Some(std::time::Duration::from_hours(1)),
                        created_before: None,
                    }),
                    dry_run: Some(DryRunMode::Explain),
                },
            )
            .await?;
            assert_eq!(
                summary.files_removed, 1,
                "should report old file would be removed"
            );
            assert_eq!(
                summary.files_skipped, 1,
                "should report new file would be skipped"
            );
            assert!(old_file.exists(), "old.txt should still exist (dry-run)");
            assert!(new_file.exists(), "new.txt should still exist (dry-run)");
            Ok(())
        }

        /// A fresh top-level directory is traversed (its old children are removed),
        /// but the root itself is not removed because its own mtime is too recent.
        #[tokio::test]
        #[traced_test]
        async fn fresh_top_level_directory_is_traversed_but_not_removed()
        -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let old_inside = test_path.join("old.txt");
            tokio::fs::write(&old_inside, "x").await?;
            set_mtime_age(&old_inside, std::time::Duration::from_hours(2))?;
            // test_path itself is left fresh (recent mtime)
            tokio::fs::set_permissions(&test_path, std::fs::Permissions::from_mode(0o555)).await?;
            let summary = rm(
                &PROGRESS,
                &test_path,
                &Settings {
                    fail_early: false,
                    filter: None,
                    time_filter: Some(TimeFilter {
                        modified_before: Some(std::time::Duration::from_hours(1)),
                        created_before: None,
                    }),
                    dry_run: None,
                },
            )
            .await?;
            assert_eq!(
                summary.files_removed, 1,
                "old child should be removed despite fresh parent"
            );
            assert_eq!(
                summary.directories_skipped, 1,
                "fresh root itself is skipped at removal time"
            );
            assert_eq!(
                summary.directories_removed, 0,
                "fresh root must not be removed"
            );
            assert!(test_path.exists(), "fresh root should still exist");
            assert!(!old_inside.exists(), "old child should be gone");
            assert_eq!(
                tokio::fs::metadata(&test_path).await?.permissions().mode() & 0o7777,
                0o555,
                "time-filter retention did not restore the original directory mode"
            );
            Ok(())
        }

        /// Time filter on a single-file root argument increments skip when too new.
        #[tokio::test]
        #[traced_test]
        async fn time_filter_on_root_file_argument() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let new_file = test_path.join("new.txt");
            tokio::fs::write(&new_file, "x").await?;
            set_mtime_age(&new_file, std::time::Duration::from_mins(1))?;
            let summary = rm(
                &PROGRESS,
                &new_file,
                &Settings {
                    fail_early: false,
                    filter: None,
                    time_filter: Some(TimeFilter {
                        modified_before: Some(std::time::Duration::from_hours(1)),
                        created_before: None,
                    }),
                    dry_run: None,
                },
            )
            .await?;
            assert_eq!(summary.files_removed, 0);
            assert_eq!(
                summary.files_skipped, 1,
                "root file too new should be skipped"
            );
            assert!(new_file.exists(), "root file should still exist");
            Ok(())
        }
    }

    /// Stress tests exercising max-files-in-flight saturation during rm.
    mod max_files_in_flight_tests {
        use super::*;

        /// Public root setup must reserve metadata capacity before opening the operand parent or
        /// performing the fd-based root filter probe. Otherwise many CLI operands can bypass the
        /// shared driver's later admission point concurrently.
        #[tokio::test]
        async fn filtered_root_waits_for_admission_before_setup() -> Result<(), anyhow::Error> {
            let root = testutils::create_temp_dir().await?;
            let path = root.join("victim");
            tokio::fs::write(&path, b"x").await?;
            let mut filter = crate::filter::FilterSettings::new();
            filter.add_exclude("victim")?;
            let settings = Settings {
                fail_early: true,
                filter: Some(filter),
                dry_run: None,
                time_filter: None,
            };
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let stat_resource =
                throttle::Resource::meta(throttle::Side::Source, throttle::MetadataOp::Stat);
            admission.set_max_ops_in_flight(stat_resource, 1);
            let held_stat = throttle::ops_in_flight_permit(stat_resource).await;
            let operation = rm(&PROGRESS, &path, &settings);
            tokio::pin!(operation);
            let stopped_at_stat_gate = futures::poll!(operation.as_mut()).is_pending();
            let mut second_permit = Box::pin(throttle::pending_meta_permit());
            let setup_bypassed_admission = futures::poll!(second_permit.as_mut()).is_ready();
            drop(second_permit);
            drop(held_stat);
            let result = admission
                .run_with_timeout(std::time::Duration::from_secs(20), operation.as_mut())
                .await;
            assert!(
                stopped_at_stat_gate,
                "rm root did not reach the held stat gate"
            );
            let summary =
                result.context("rm root did not resume after stat capacity was released")??;
            assert!(
                !setup_bypassed_admission,
                "rm performed root setup before pending-metadata admission"
            );
            assert_eq!(summary.files_skipped, 1);
            Ok(())
        }

        /// Wide rm: many files with a very low files-in-flight limit.
        /// Verifies all files are removed correctly under permit saturation.
        #[tokio::test]
        #[traced_test]
        async fn wide_rm_under_files_in_flight_saturation() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let file_count = 200;
            for i in 0..file_count {
                tokio::fs::write(test_path.join(format!("{i}.txt")), format!("content-{i}"))
                    .await?;
            }
            // set a very low limit to force permit contention
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(4);
            let summary = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(30),
                    rm(
                        &PROGRESS,
                        &test_path,
                        &Settings {
                            fail_early: true,
                            filter: None,
                            dry_run: None,
                            time_filter: None,
                        },
                    ),
                )
                .await
                .context("rm timed out — possible deadlock")??;
            assert_eq!(summary.files_removed, file_count);
            assert_eq!(summary.directories_removed, 1);
            assert!(!test_path.exists());
            Ok(())
        }

        /// Deep + wide rm: a directory tree deeper than the files-in-flight limit, with files at every
        /// level. Verifies directories do not retain leaf admission across recursion.
        #[tokio::test]
        #[traced_test]
        async fn deep_tree_no_deadlock_under_files_in_flight_saturation()
        -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            let depth = 20;
            let files_per_level = 5;
            let limit = 1;
            // create a directory chain deeper than the permit limit, with files at each level
            let mut dir = test_path.to_path_buf();
            for level in 0..depth {
                tokio::fs::create_dir_all(&dir).await?;
                for f in 0..files_per_level {
                    tokio::fs::write(
                        dir.join(format!("f{level}_{f}.txt")),
                        format!("L{level}F{f}"),
                    )
                    .await?;
                }
                dir = dir.join(format!("d{level}"));
            }
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(limit);
            let summary = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(30),
                    rm(
                        &PROGRESS,
                        &test_path,
                        &Settings {
                            fail_early: true,
                            filter: None,
                            dry_run: None,
                            time_filter: None,
                        },
                    ),
                )
                .await
                .context("rm timed out — possible deadlock")?
                .context("rm failed")?;
            assert_eq!(summary.files_removed, depth * files_per_level);
            assert_eq!(summary.directories_removed, depth);
            assert!(!test_path.exists());
            Ok(())
        }

        #[tokio::test(flavor = "current_thread")]
        async fn descends_a_directory_under_a_file_hint_with_one_leaf_permit() -> anyhow::Result<()>
        {
            // exercise the snapshot path even when another test has installed a debug subscriber
            let _dispatch = tracing::dispatcher::set_default(&tracing::Dispatch::none());
            let tmp = tempfile::tempdir()?;
            let branch = tmp.path().join("branch");
            std::fs::create_dir(&branch)?;
            std::fs::write(branch.join("child"), b"123")?;
            let limits = testutils::AdmissionLimit::new().await;
            limits.set_files_in_flight(1);
            let parent =
                Arc::new(Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?);
            let cx = EntryCx::root(
                Arc::clone(&parent),
                "root".into(),
                tmp.path().to_owned(),
                &PROGRESS,
            );
            let visitor = Arc::new(RmVisitor {
                use_leaf_snapshot: true,
                protection: None,
                prog_track: (&PROGRESS).into(),
                settings: Settings {
                    fail_early: true,
                    filter: None,
                    time_filter: None,
                    dry_run: None,
                },
            });
            let walk = crate::walk_driver::walk_dir_entries(
                visitor,
                parent,
                &cx,
                &(),
                vec![("branch".into(), Some(EntryKind::File))],
            );
            let (summary, _) = limits
                .run_with_timeout(std::time::Duration::from_secs(5), walk)
                .await??;
            assert_eq!(
                (
                    summary.directories_removed,
                    summary.files_removed,
                    summary.bytes_removed
                ),
                (1, 1, 3)
            );
            assert!(!branch.try_exists()?);
            Ok(())
        }

        /// Regression for the hold-and-wait deadlock when a getdents leaf-hint entry is actually a
        /// directory (the `DT_UNKNOWN` edge, or a swap between `getdents` and the authoritative
        /// `child()`). The walk pre-acquires a `pending_meta` permit for every possible leaf; if such
        /// an entry turns out to be a directory, the spawned task must DROP that permit before
        /// recursing — otherwise it holds the permit AND its children block trying to acquire one,
        /// and with a saturated pool the whole walk hangs.
        ///
        /// This reproduces that exact shape deterministically by driving the `RmVisitor` through the
        /// driver's [`process_entry`] with the one-and-only permit pre-acquired by the caller
        /// (mirroring the spawn loop's hinted-leaf pre-acquire). With the bug, the directory branch
        /// would hold that permit while recursing into the directory, whose child file then blocks
        /// forever on `pending_meta` (pool size 1, already held by us) — the timeout fires. With the
        /// fix, the driver's single drop-before-recurse site releases the permit on the directory
        /// path before recursing, the child acquires it, and removal completes well within the
        /// timeout.
        #[tokio::test]
        #[traced_test]
        async fn hinted_leaf_that_is_dir_drops_permit_before_recursion() -> anyhow::Result<()> {
            let root = testutils::create_temp_dir().await?;
            // `d` is a directory (the authoritative type) holding one child file `c`.
            let dir_path = root.join("d");
            tokio::fs::create_dir(&dir_path).await?;
            tokio::fs::write(dir_path.join("c"), b"x").await?;
            // size the pending-meta pool to a single permit so a held-across-recursion permit
            // strands the child's pre-acquire — the saturation the fd-walk must tolerate.
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            // open the container of `d` and classify `d` itself: an authoritative directory.
            let parent = Dir::open_parent_dir(&root, congestion::Side::Source)
                .await
                .context("open parent dir")?;
            let parent = Arc::new(parent.into_tree());
            let name = std::ffi::OsStr::new("d");
            let handle = parent.child(name).await.context("classify d")?;
            assert_eq!(
                handle.kind(),
                EntryKind::Dir,
                "fixture `d` must be a directory"
            );
            drop(handle);
            let settings = Settings {
                fail_early: true,
                filter: None,
                dry_run: None,
                time_filter: None,
            };
            let visitor = Arc::new(RmVisitor {
                use_leaf_snapshot: false,
                protection: None,
                prog_track: (&PROGRESS).into(),
                settings: settings.clone(),
            });
            let cx = EntryCx::root(
                Arc::clone(&parent),
                name.to_owned(),
                dir_path.clone(),
                &PROGRESS,
            );
            // pre-acquire the single permit exactly as the spawn loop does for a hinted leaf, and
            // hand it to `process_entry`. The fix drops it before recursing into the directory.
            let permit =
                crate::walk::preacquire_leaf_permit(PermitKind::PendingMeta, Some(EntryKind::File))
                    .await;
            assert!(permit.is_some(), "the pre-acquire must take the one permit");
            let result = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(20),
                    process_entry(visitor, cx, (), permit),
                )
                .await;
            let summary = result
                .context(
                    "process_entry hung — leaf permit held across directory recursion (deadlock)",
                )?
                .map_err(|e| e.source)?;
            assert_eq!(summary.files_removed, 1, "child file should be removed");
            assert_eq!(
                summary.directories_removed, 1,
                "directory should be removed"
            );
            assert!(!dir_path.exists(), "directory `d` should be gone");
            Ok(())
        }
    }

    /// TOCTOU race tests for the fd-based recursive removal.
    mod race_tests {
        use super::*;

        static RACE_PROGRESS: std::sync::LazyLock<progress::Progress> =
            std::sync::LazyLock::new(progress::Progress::new);

        #[tokio::test]
        async fn non_directory_action_cannot_remove_directory_replacement() -> anyhow::Result<()> {
            let tmp = tempfile::tempdir()?;
            let entry = tmp.path().join("entry");
            let original = tmp.path().join("original");
            tokio::fs::write(&entry, b"original").await?;
            let parent = Arc::new(
                Dir::open_parent_dir(tmp.path(), congestion::Side::Source)
                    .await?
                    .into_tree(),
            );
            let handle = parent.child(OsStr::new("entry")).await?;
            let leaf = AdmittedLeaf::try_new(handle, None).map_err(|(dir_handle, _permit)| {
                anyhow::anyhow!(
                    "file fixture classified as {:?} instead of non-directory",
                    dir_handle.kind()
                )
            })?;
            tokio::fs::rename(&entry, &original).await?;
            tokio::fs::create_dir(&entry).await?;
            tokio::fs::write(entry.join("replacement-child"), b"replacement").await?;
            let visitor = RmVisitor {
                use_leaf_snapshot: false,
                protection: None,
                prog_track: (&RACE_PROGRESS).into(),
                settings: Settings {
                    fail_early: true,
                    filter: None,
                    time_filter: None,
                    dry_run: None,
                },
            };
            let cx = EntryCx::root(
                parent,
                OsStr::new("entry").to_owned(),
                entry.clone(),
                &RACE_PROGRESS,
            )
            .with_relative_path(std::path::PathBuf::from("entry"));
            let error = visitor
                .visit_leaf(&cx, &(), leaf)
                .await
                .expect_err("a nondirectory unlink must reject a replacement directory");
            assert!(format!("{:#}", error.source).contains("failed removing"));
            assert_eq!(tokio::fs::read(&original).await?, b"original");
            assert_eq!(
                tokio::fs::read(entry.join("replacement-child")).await?,
                b"replacement"
            );
            Ok(())
        }

        #[tokio::test]
        async fn directory_replacement_is_not_descended_after_classification() -> anyhow::Result<()>
        {
            let tmp = tempfile::tempdir()?;
            let entry = tmp.path().join("entry");
            let original = tmp.path().join("original");
            tokio::fs::create_dir(&entry).await?;
            let parent = Arc::new(
                Dir::open_parent_dir(tmp.path(), congestion::Side::Source)
                    .await?
                    .into_tree(),
            );
            let handle = parent.child(OsStr::new("entry")).await?;
            tokio::fs::rename(&entry, &original).await?;
            tokio::fs::create_dir(&entry).await?;
            tokio::fs::write(entry.join("replacement-child"), b"replacement").await?;
            let visitor = RmVisitor {
                use_leaf_snapshot: false,
                protection: None,
                prog_track: (&RACE_PROGRESS).into(),
                settings: Settings {
                    fail_early: true,
                    filter: None,
                    time_filter: None,
                    dry_run: None,
                },
            };
            let cx = EntryCx::root(
                parent,
                OsStr::new("entry").to_owned(),
                entry.clone(),
                &RACE_PROGRESS,
            )
            .with_relative_path(std::path::PathBuf::from("entry"));
            let Err(error) = visitor.dir_pre(&cx, &(), &handle).await else {
                anyhow::bail!("a replacement passed the directory identity check");
            };
            assert!(format!("{:#}", error.source).contains("changed identity before descent"));
            assert_eq!(
                tokio::fs::read(entry.join("replacement-child")).await?,
                b"replacement"
            );
            Ok(())
        }

        #[tokio::test]
        async fn final_rmdir_removes_an_empty_replacement_in_the_walked_slot() -> anyhow::Result<()>
        {
            let tmp = tempfile::tempdir()?;
            let entry = tmp.path().join("entry");
            let original = tmp.path().join("original");
            tokio::fs::create_dir(&entry).await?;
            let parent = Arc::new(
                Dir::open_parent_dir(tmp.path(), congestion::Side::Source)
                    .await?
                    .into_tree(),
            );
            let handle = parent.child(OsStr::new("entry")).await?;
            let visitor = RmVisitor {
                use_leaf_snapshot: false,
                protection: None,
                prog_track: (&RACE_PROGRESS).into(),
                settings: Settings {
                    fail_early: true,
                    filter: None,
                    time_filter: None,
                    dry_run: None,
                },
            };
            let cx = EntryCx::root(
                parent,
                OsStr::new("entry").to_owned(),
                entry.clone(),
                &RACE_PROGRESS,
            )
            .with_relative_path(std::path::PathBuf::from("entry"));
            let state = match visitor.dir_pre(&cx, &(), &handle).await? {
                DirAction::Descend { state, .. } => state,
                DirAction::Skip(_) => anyhow::bail!("unfiltered directory fixture was skipped"),
            };
            tokio::fs::rename(&entry, &original).await?;
            tokio::fs::create_dir(&entry).await?;
            let summary = visitor
                .dir_post(
                    &cx,
                    state,
                    Ok((Summary::default(), ProcessedChildren::default())),
                )
                .await?;
            assert_eq!(summary.directories_removed, 1);
            assert!(!entry.exists(), "the empty slot replacement survived rmdir");
            assert!(original.is_dir());
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn intended_removal_keeps_temporary_mode_until_rmdir() -> anyhow::Result<()> {
            let tmp = tempfile::tempdir()?;
            let entry = tmp.path().join("entry");
            tokio::fs::create_dir(&entry).await?;
            tokio::fs::set_permissions(&entry, std::fs::Permissions::from_mode(0o555)).await?;
            let parent = Arc::new(
                Dir::open_parent_dir(tmp.path(), congestion::Side::Source)
                    .await?
                    .into_tree(),
            );
            let handle = parent.child(OsStr::new("entry")).await?;
            let visitor = RmVisitor {
                use_leaf_snapshot: false,
                protection: None,
                prog_track: (&RACE_PROGRESS).into(),
                settings: Settings {
                    fail_early: true,
                    filter: None,
                    time_filter: None,
                    dry_run: None,
                },
            };
            let cx = EntryCx::root(
                parent,
                OsStr::new("entry").to_owned(),
                entry.clone(),
                &RACE_PROGRESS,
            )
            .with_relative_path(std::path::PathBuf::from("entry"));
            let state = match visitor.dir_pre(&cx, &(), &handle).await? {
                DirAction::Descend { state, .. } => state,
                DirAction::Skip(_) => anyhow::bail!("unfiltered directory fixture was skipped"),
            };
            assert_eq!(
                tokio::fs::metadata(&entry).await?.permissions().mode() & 0o7777,
                0o700,
                "dir_pre must relax the directory before final removal"
            );

            let mut gate = testutils::BlockingPathGate::install(entry.clone());
            let mut task = tokio::spawn(async move {
                visitor
                    .dir_post(
                        &cx,
                        state,
                        Ok((Summary::default(), ProcessedChildren::default())),
                    )
                    .await
            });
            let timeout = std::time::Duration::from_secs(20);
            let gate_start = tokio::time::timeout(timeout, gate.wait_started()).await;
            if !matches!(&gate_start, Ok(Ok(_))) {
                gate.release_all();
                task.abort();
                let _ = task.await;
                match gate_start {
                    Ok(Err(error)) => {
                        return Err(error.context("final rmdir did not reach its pre-syscall gate"));
                    }
                    Err(error) => {
                        return Err(anyhow::Error::new(error)
                            .context("final rmdir did not reach its pre-syscall gate"));
                    }
                    Ok(Ok(_)) => unreachable!(),
                }
            }
            let checked_mode = tokio::fs::metadata(&entry)
                .await
                .map(|metadata| metadata.permissions().mode() & 0o7777);
            gate.release_all();
            let owner_join = match tokio::time::timeout(timeout, &mut task).await {
                Ok(result) => result,
                Err(error) => {
                    task.abort();
                    let _ = task.await;
                    return Err(anyhow::Error::new(error)
                        .context("final rmdir did not quiesce after its gate released"));
                }
            };
            let result = owner_join.context("final rmdir task panicked")?;
            let summary = result.map_err(|error| error.source)?;
            assert_eq!(
                checked_mode?, 0o700,
                "the intended-removal path restored metadata before the rmdir boundary"
            );
            assert!(!entry.exists(), "the by-name rmdir left the directory name");
            assert_eq!(summary.directories_removed, 1);
            Ok(())
        }

        #[tokio::test]
        async fn filtered_retention_restores_mode_through_chmod_admission() -> anyhow::Result<()> {
            let tmp = tempfile::tempdir()?;
            let entry = tmp.path().join("entry");
            tokio::fs::create_dir(&entry).await?;
            tokio::fs::set_permissions(&entry, std::fs::Permissions::from_mode(0o555)).await?;
            let mut filter = crate::filter::FilterSettings::new();
            filter.add_include("other")?;
            let parent = Arc::new(
                Dir::open_parent_dir(tmp.path(), congestion::Side::Source)
                    .await?
                    .into_tree(),
            );
            let handle = parent.child(OsStr::new("entry")).await?;
            let visitor = RmVisitor {
                use_leaf_snapshot: false,
                protection: None,
                prog_track: (&RACE_PROGRESS).into(),
                settings: Settings {
                    fail_early: true,
                    filter: Some(filter),
                    time_filter: None,
                    dry_run: None,
                },
            };
            let cx = EntryCx::root(
                parent,
                OsStr::new("entry").to_owned(),
                entry.clone(),
                &RACE_PROGRESS,
            )
            .with_relative_path(std::path::PathBuf::from("entry"));
            let state = match visitor.dir_pre(&cx, &(), &handle).await? {
                DirAction::Descend { state, .. } => state,
                DirAction::Skip(_) => anyhow::bail!("include-filter ancestor was skipped"),
            };
            assert_eq!(
                tokio::fs::metadata(&entry).await?.permissions().mode() & 0o7777,
                0o700,
                "dir_pre did not relax the protected directory"
            );

            let admission = testutils::AdmissionLimit::new().await;
            let chmod_resource =
                throttle::Resource::meta(throttle::Side::Destination, throttle::MetadataOp::Chmod);
            admission.set_max_ops_in_flight(chmod_resource, 1);
            let held_chmod = throttle::ops_in_flight_permit(chmod_resource).await;
            let processed = ProcessedChildren::default();
            let restore = visitor.dir_post(&cx, state, Ok((Summary::default(), processed)));
            tokio::pin!(restore);
            assert!(
                futures::poll!(restore.as_mut()).is_pending(),
                "filtered retention bypassed Destination/Chmod admission"
            );
            assert_eq!(
                tokio::fs::metadata(&entry).await?.permissions().mode() & 0o7777,
                0o700,
                "filtered retention restored the mode while chmod admission was held"
            );
            drop(held_chmod);
            let summary = admission
                .run_with_timeout(std::time::Duration::from_secs(20), restore.as_mut())
                .await
                .context("filtered mode restore did not resume after chmod admission")?
                .map_err(|error| error.source)?;
            assert!(entry.is_dir(), "filtered retention removed the directory");
            assert_eq!(summary.directories_removed, 0);
            assert_eq!(
                tokio::fs::metadata(&entry).await?.permissions().mode() & 0o7777,
                0o555,
                "filtered retention did not restore the original directory mode"
            );
            Ok(())
        }

        /// Repeatedly swap `tree/sub` between a real directory (holding a real file) and a symlink
        /// to an OUT-OF-TREE sentinel directory, using rename so each individual state is atomic.
        /// Two staging names live alongside `sub` and are renamed over it in a tight loop until
        /// `stop` is set. Runs on a dedicated OS thread so it makes progress regardless of the
        /// tokio runtime's scheduling. Mirrors copy's `intermediate_dir_swap_never_follows_symlink`
        /// swapper.
        fn spawn_dir_symlink_swapper(
            tree: std::path::PathBuf,
            sentinel: std::path::PathBuf,
        ) -> crate::testutils::SwapperGuard {
            crate::testutils::SwapperGuard::spawn(move |stop| {
                let sub = tree.join("sub");
                let staged_dir = tree.join("__staged_sub_dir");
                let staged_link = tree.join("__staged_sub_link");
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    // stage a real directory (with a real file) then swap it in over `sub`.
                    let _ = std::fs::remove_dir_all(&staged_dir);
                    if std::fs::create_dir(&staged_dir).is_ok() {
                        let _ = std::fs::write(staged_dir.join("real.txt"), b"REAL");
                        // RENAME_EXCHANGE isn't portable here; remove-then-rename. The window where
                        // `sub` is briefly absent is fine — rm may error, an accepted failed-closed
                        // outcome. (rm must still never touch the out-of-tree sentinel.)
                        let _ = std::fs::remove_dir_all(&sub);
                        let _ = std::fs::remove_file(&sub);
                        let _ = std::fs::rename(&staged_dir, &sub);
                    }
                    // stage a symlink to the out-of-tree sentinel dir, then swap it in over `sub`.
                    let _ = std::fs::remove_file(&staged_link);
                    if std::os::unix::fs::symlink(&sentinel, &staged_link).is_ok() {
                        let _ = std::fs::remove_dir_all(&sub);
                        let _ = std::fs::remove_file(&sub);
                        let _ = std::fs::rename(&staged_link, &sub);
                    }
                }
            })
        }

        /// While `rm` removes a tree, a background thread rapidly flips an intermediate directory
        /// `tree/sub` between a real directory and a symlink to a SENTINEL directory tree that
        /// lives OUTSIDE the target, holding files that must never be deleted.
        ///
        /// [`RmVisitor::dir_pre`] descends a directory via [`Dir::open_dir`] (`O_NOFOLLOW|O_DIRECTORY`), so if
        /// `sub` is a symlink at the moment of descent the open fails closed (ELOOP/ENOTDIR) and
        /// the walk never follows it into the sentinel. If `sub` is a symlink at the moment of
        /// classification it is treated as a leaf and `unlink_at` removes the LINK, never its
        /// target. Either way the out-of-tree sentinel files survive — that is the safety
        /// assertion, checked on every iteration regardless of timing. Also confirms the run
        /// terminates (per-op timeout) rather than hanging or following the link.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn intermediate_dir_swap_never_deletes_out_of_tree_sentinel() -> anyhow::Result<()> {
            let tmp = testutils::create_temp_dir().await?;
            let root = tmp.as_path();
            // the sentinel tree lives OUTSIDE the rm target, reachable only via the swapped symlink.
            let sentinel = root.join("sentinel_tree");
            tokio::fs::create_dir(&sentinel).await?;
            tokio::fs::write(sentinel.join("secret1.txt"), b"SECRET-1").await?;
            tokio::fs::create_dir(sentinel.join("subdir")).await?;
            tokio::fs::write(sentinel.join("subdir").join("secret2.txt"), b"SECRET-2").await?;

            let tree = root.join("tree");
            let swapper = spawn_dir_symlink_swapper(tree.clone(), sentinel.clone());

            let settings = Settings {
                fail_early: false,
                filter: None,
                dry_run: None,
                time_filter: None,
            };
            let mut removed = 0usize;
            let mut errored = 0usize;
            for i in 0..400 {
                // (re)create the target tree. To MAXIMIZE the chance rm encounters `tree/sub` while
                // the background thread has it in the symlink state, give `tree` many sibling
                // subdirectories with files: rm spends real time enumerating/removing them
                // concurrently with the swapper's flips, widening the window in which `sub` is
                // classified/descended mid-swap. On even iterations we additionally seed `sub` as a
                // symlink-to-sentinel up front, deterministically exercising the "intermediate is a
                // symlink at classification time → unlink the link, never recurse the target" path.
                let _ = tokio::fs::create_dir(&tree).await;
                for d in 0..16 {
                    let sib = tree.join(format!("sib_{d}"));
                    let _ = tokio::fs::create_dir(&sib).await;
                    for f in 0..4 {
                        let _ = tokio::fs::write(sib.join(format!("f{f}.txt")), b"x").await;
                    }
                }
                let sub = tree.join("sub");
                if i % 2 == 0 {
                    // deterministically place a symlink-to-sentinel at `sub` (best-effort; the
                    // swapper may immediately flip it — that's fine, both states are safe).
                    let _ = tokio::fs::remove_dir_all(&sub).await;
                    let _ = tokio::fs::remove_file(&sub).await;
                    let _ = tokio::fs::symlink(&sentinel, &sub).await;
                } else if tokio::fs::symlink_metadata(&sub).await.is_err() {
                    let _ = tokio::fs::create_dir(&sub).await;
                    let _ = tokio::fs::write(sub.join("real.txt"), b"REAL").await;
                }
                let result = tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    super::rm(&RACE_PROGRESS, &tree, &settings),
                )
                .await
                .expect("rm must not hang under concurrent dir swapping");
                let summary = match result {
                    Ok(summary) => summary,
                    Err(error) => {
                        errored += 1;
                        error.summary
                    }
                };
                removed +=
                    summary.files_removed + summary.symlinks_removed + summary.directories_removed;
                // CORE SAFETY ASSERTION (holds on every iteration regardless of timing): the
                // out-of-tree sentinel tree and its files are NEVER deleted by rm — neither by
                // following a symlinked `sub` (unlink removes the link, not the target) nor by
                // descending it (open_dir's O_NOFOLLOW fails closed).
                assert!(
                    sentinel.exists(),
                    "iteration {i}: sentinel directory was deleted — rm followed the symlink"
                );
                let s1 = tokio::fs::read(sentinel.join("secret1.txt")).await;
                assert!(
                    matches!(&s1, Ok(b) if b == b"SECRET-1"),
                    "iteration {i}: sentinel/secret1.txt was deleted or altered — rm followed the symlink"
                );
                let s2 = tokio::fs::read(sentinel.join("subdir").join("secret2.txt")).await;
                assert!(
                    matches!(&s2, Ok(b) if b == b"SECRET-2"),
                    "iteration {i}: sentinel/subdir/secret2.txt was deleted — rm recursed through the symlink"
                );
                // clean up any leftover tree before the next iteration (best-effort).
                let _ = tokio::fs::remove_dir_all(&tree).await;
            }

            drop(swapper);
            // sanity (not the safety assertion): the run did observable work across the iterations.
            tracing::info!("intermediate dir swap: removed={removed}, errored={errored}");
            assert!(
                removed > 0,
                "expected actual removals across the concurrent iterations"
            );
            Ok(())
        }
    }
}
