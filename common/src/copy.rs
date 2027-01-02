//! Local filesystem copy implementation.
//!
//! Regular-file copies open the source payload once through its pinned parent (`CurrentRegular`)
//! so copied bytes, metadata, and POSIX ACLs come from the same file descriptor. Under
//! `--overwrite --overwrite-compare=...content...`, `check_local_overwrite_content` re-verifies
//! the opened source descriptor's metadata against the destination, streams both files in 64 KiB
//! chunks after reserving IOPS tokens, and rewinds that exact source descriptor to offset `0` on a
//! content mismatch so the subsequent copy preserves read-side fidelity.

pub(crate) mod destination;
pub(crate) use destination::{
    DestinationContext, PreparedDestination, PreviewParent, SourceSnapshot,
};

use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, anyhow};
use throttle::get_file_iops_tokens;
use tracing::instrument;

use crate::config::DryRunMode;
use crate::copy_data::copy_file_data;
use crate::filecmp;
use crate::preserve;
use crate::progress;
use crate::rm;
use crate::rm::{Settings as RmSettings, Summary as RmSummary};
use crate::safedir::{self, Dir, FileMeta, Handle, RemovalSnapshot};
use crate::walk::{AdmittedEntry, AdmittedLeaf, EntryAdmission, EntryKind, LeafPermit, PermitKind};
use crate::walk_driver::{
    DirAction, DirPostInput, DirPreResult, EntryCx, NameCollection, SkippedEntry, WalkVisitor,
    process_admitted_entry, process_entry,
};

/// Error type for copy operations. See [`crate::error::OperationError`] for
/// logging conventions and rationale.
pub type Error = crate::error::OperationError<Summary>;

/// Filter condition for overwrite operations.
///
/// Used with `--overwrite-filter` to skip overwriting files that match
/// a directional condition (e.g., destination is newer than source).
#[derive(Copy, Clone, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum OverwriteFilter {
    /// Skip overwriting if the destination file is strictly newer (by mtime).
    #[value(name = "newer")]
    Newer,
}

impl std::fmt::Display for OverwriteFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Newer => write!(f, "newer"),
        }
    }
}

/// A destination entry the source compares against, taken from the directory manifest.
#[derive(Debug)]
pub struct ExistingDst<'a, M: crate::preserve::Metadata> {
    /// The destination entry's metadata (with `size()` populated).
    pub meta: &'a M,
    /// Whether the destination entry is a regular file (only files are eligible for the
    /// metadata-equality compare; a non-file means the source must send so the destination
    /// can remove-and-replace it).
    pub is_file: bool,
}

/// Decision for whether an existing destination regular file can be skipped, needs content
/// comparison/hashing, or must be overwritten/transferred.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum OverwriteSkipDecision {
    /// Leave the destination untouched without reading or transferring bytes.
    Skip,
    /// Compared metadata and size match and `overwrite_compare.content` is enabled on a non-empty
    /// regular file; bytes must be verified before deciding whether to skip or transfer.
    CheckContent,
    /// Destination is missing, not a regular file, or differs on compared metadata/size.
    Transfer,
}

/// Classify an overwrite/ignore-existing candidate from source and destination metadata.
///
/// Mirrors local copy planning and remote source/destination pre-filtering so skip rules stay
/// identical across every path. `--overwrite-filter=newer` is evaluated before content comparison
/// so strictly newer destination files skip without reading or hashing bytes.
pub fn classify_overwrite_skip<S, D>(
    overwrite_compare: &filecmp::MetadataCmpSettings,
    overwrite_filter: Option<OverwriteFilter>,
    ignore_existing: bool,
    src: &S,
    dst: Option<ExistingDst<'_, D>>,
) -> OverwriteSkipDecision
where
    S: crate::preserve::Metadata + std::fmt::Debug,
    D: crate::preserve::Metadata + std::fmt::Debug,
{
    let Some(dst) = dst else {
        return OverwriteSkipDecision::Transfer; // nothing at the destination — must send
    };
    if ignore_existing {
        return OverwriteSkipDecision::Skip; // any pre-existing entry (file/dir/symlink) — skip
    }
    if !dst.is_file {
        return OverwriteSkipDecision::Transfer; // dest is a non-file under --overwrite — replace it
    }
    if overwrite_filter == Some(OverwriteFilter::Newer) && filecmp::dest_is_newer(src, dst.meta) {
        return OverwriteSkipDecision::Skip; // --overwrite-filter=newer and destination is strictly newer
    }
    if filecmp::regular_file_metadata_equal(overwrite_compare, src, dst.meta) {
        if overwrite_compare.content && src.size() > 0 {
            return OverwriteSkipDecision::CheckContent;
        }
        return OverwriteSkipDecision::Skip; // identical per --overwrite-compare
    }
    OverwriteSkipDecision::Transfer
}

pub use crate::delete::DeleteSettings;

/// Scheduling policy for the first vacant-slot creation of a local regular file.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum LocalCopyHandoff {
    /// Queue the data copy separately so waiting metadata work can run after creation.
    Never,
    /// Copy data on the same worker when the destination is vacant and the first create succeeds.
    #[default]
    Fresh,
}

impl std::fmt::Display for LocalCopyHandoff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Never => "never",
            Self::Fresh => "fresh",
        })
    }
}

/// Configuration for a local or remote copy operation.
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat copy settings struct matching CLI flags"
)]
#[derive(Debug, Clone)]
pub struct Settings {
    /// Reflink policy for local file data copies.
    pub reflink: crate::copy_data::ReflinkMode,
    /// Page cache hints shared across file reads and writes in this tree.
    pub cache_hints: crate::copy_data::CacheHints,
    /// Sparse hole detection and preservation policy for local userspace and remote file copies.
    pub sparse: crate::copy_data::SparsePolicy,
    /// Scheduling policy for local regular-file creation and data copying.
    pub local_copy_handoff: LocalCopyHandoff,
    /// The largest read/write buffer a copying thread keeps between local files; defaults to
    /// the whole 1 MiB chunk.
    pub local_copy_buffer_retention_limit: crate::copy_data::BufferRetentionLimit,
    /// Follow symbolic links in the source tree and copy their referents instead of recreating links.
    pub dereference: bool,
    /// Stop traversing and return immediately upon the first error.
    pub fail_early: bool,
    /// Allow overwriting existing destination entries when comparison/filter criteria permit.
    pub overwrite: bool,
    /// Metadata and optional content attributes used to decide whether an existing destination
    /// already matches the source when `overwrite` is enabled.
    pub overwrite_compare: filecmp::MetadataCmpSettings,
    /// Optional directional filter (such as skipping files when the destination is newer).
    pub overwrite_filter: Option<OverwriteFilter>,
    /// Skip existing destination files and symlinks without modifying them.
    pub ignore_existing: bool,
    /// Chunk size in bytes used for I/O throttling token calculation (`0` disables IOPS chunking).
    pub chunk_size: u64,
    /// Skip special files (sockets, FIFOs, devices) without error.
    pub skip_specials: bool,
    /// Maximum remote transfer buffer and file I/O request size in bytes.
    ///
    /// Source buffer size, destination Tokio file I/O limits, and receiver scratch requests are
    /// capped to the file size and `isize::MAX`, with a one-byte minimum. These bounds ensure
    /// representability, not allocation success or an available-memory budget.
    /// Individual operations can be shorter. Destination internal and outer buffers can coexist;
    /// previously retained receiver scratch follows its independent retention limit.
    pub remote_copy_buffer_size: usize,
    /// filter settings for include/exclude patterns
    pub filter: Option<crate::filter::FilterSettings>,
    /// dry-run mode for previewing operations
    pub dry_run: Option<crate::config::DryRunMode>,
    /// rsync-style `--delete` settings; `None` disables deletion entirely.
    pub delete: Option<DeleteSettings>,
}

/// Summary with the appropriate `*_skipped` counter set to 1 for the given entry kind.
/// Special files count as `files_skipped` to match the historical mapping used
/// when filters skip an entry (`specials_skipped` is reserved for `--skip-specials`).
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

/// Result of checking if an empty directory should be cleaned up.
/// Used when filtering is active and a directory we created ended up empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EmptyDirAction {
    /// keep the directory (directly matched or no filter active)
    Keep,
    /// directory was only traversed, remove it
    Remove,
    /// dry-run mode, don't count this directory in summary
    DryRunSkip,
}

/// Determine what to do with an empty directory when filtering is active.
///
/// This is called when we created a directory but nothing was copied into it
/// (no files, symlinks, or child directories). The decision depends on whether
/// the directory itself was directly matched by an include pattern, or if we
/// only entered it to look for potential matches inside.
///
/// # Arguments
/// * `filter` - the active filter settings (None means no filtering)
/// * `we_created_dir` - whether we created this directory (vs it already existed)
/// * `anything_copied` - whether any content was copied into this directory
/// * `relative_path` - logical filter path (empty only at the user-specified root)
/// * `is_dry_run` - whether we're in dry-run mode
pub(crate) fn check_empty_dir_cleanup(
    filter: Option<&crate::filter::FilterSettings>,
    we_created_dir: bool,
    anything_copied: bool,
    relative_path: &std::path::Path,
    is_dry_run: bool,
) -> EmptyDirAction {
    let Some(filter) = filter else {
        return EmptyDirAction::Keep;
    };
    // if something was copied, keep the directory
    if anything_copied {
        return EmptyDirAction::Keep;
    }
    // if we didn't create this directory, don't remove it
    if !we_created_dir {
        return EmptyDirAction::Keep;
    }
    // never remove the root directory — it's the user-specified source
    if relative_path.as_os_str().is_empty() {
        return EmptyDirAction::Keep;
    }
    // check if directory directly matches include pattern
    if filter.directly_matches_include(relative_path, true) {
        return EmptyDirAction::Keep;
    }
    // directory was only traversed for potential matches
    if is_dry_run {
        EmptyDirAction::DryRunSkip
    } else {
        EmptyDirAction::Remove
    }
}

/// Returns `true` when two metadata snapshots share the same broad file kind (directory,
/// regular file, symlink, or other).
#[must_use]
#[instrument]
pub fn is_file_type_same(md1: &std::fs::Metadata, md2: &std::fs::Metadata) -> bool {
    let ft1 = md1.file_type();
    let ft2 = md2.file_type();
    ft1.is_dir() == ft2.is_dir()
        && ft1.is_file() == ft2.is_file()
        && ft1.is_symlink() == ft2.is_symlink()
}

/// Aggregate counts of copied, unchanged, skipped, and deleted entries from a [`copy`] run.
#[derive(Copy, Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Summary {
    /// Total logical bytes copied across regular files.
    pub bytes_copied: u64,
    /// Regular files copied to the destination.
    pub files_copied: usize,
    /// Symbolic links created at the destination.
    pub symlinks_created: usize,
    /// Directories created at the destination.
    pub directories_created: usize,
    /// Regular files left untouched because the destination already matched or was ignored.
    pub files_unchanged: usize,
    /// Symbolic links left untouched because the destination already matched or was ignored.
    pub symlinks_unchanged: usize,
    /// Directories reused without recreation.
    pub directories_unchanged: usize,
    /// Regular files skipped by include/exclude filters.
    pub files_skipped: usize,
    /// Symbolic links skipped by include/exclude filters.
    pub symlinks_skipped: usize,
    /// Directories skipped by include/exclude filters.
    pub directories_skipped: usize,
    /// Special files (sockets, FIFOs, devices) skipped under `--skip-specials`.
    pub specials_skipped: usize,
    /// Removal counts produced by overwrites and `--delete` pruning.
    pub rm_summary: RmSummary,
}

impl std::ops::Add for Summary {
    type Output = Self;
    fn add(self, other: Self) -> Self {
        Self {
            bytes_copied: self.bytes_copied + other.bytes_copied,
            files_copied: self.files_copied + other.files_copied,
            symlinks_created: self.symlinks_created + other.symlinks_created,
            directories_created: self.directories_created + other.directories_created,
            files_unchanged: self.files_unchanged + other.files_unchanged,
            symlinks_unchanged: self.symlinks_unchanged + other.symlinks_unchanged,
            directories_unchanged: self.directories_unchanged + other.directories_unchanged,
            files_skipped: self.files_skipped + other.files_skipped,
            symlinks_skipped: self.symlinks_skipped + other.symlinks_skipped,
            directories_skipped: self.directories_skipped + other.directories_skipped,
            specials_skipped: self.specials_skipped + other.specials_skipped,
            rm_summary: self.rm_summary + other.rm_summary,
        }
    }
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "copy:\n\
            -----\n\
            bytes copied: {}\n\
            files copied: {}\n\
            symlinks created: {}\n\
            directories created: {}\n\
            files unchanged: {}\n\
            symlinks unchanged: {}\n\
            directories unchanged: {}\n\
            files skipped: {}\n\
            symlinks skipped: {}\n\
            directories skipped: {}\n\
            specials skipped: {}\n\
            \n\
            delete:\n\
            -------\n\
            {}",
            bytesize::ByteSize(self.bytes_copied),
            self.files_copied,
            self.symlinks_created,
            self.directories_created,
            self.files_unchanged,
            self.symlinks_unchanged,
            self.directories_unchanged,
            self.files_skipped,
            self.symlinks_skipped,
            self.directories_skipped,
            self.specials_skipped,
            &self.rm_summary,
        )
    }
}

/// Public entry point for copy operations.
///
/// The local copy walk is fd-based: the source and destination roots are opened relative to
/// their parent directories and payload operations use file-descriptor-relative syscalls
/// (see [`crate::safedir`]). Held parents prevent full-path redirection and contain each by-name
/// operation to its intended directory. `--dereference` still resolves symlinks by path
/// (`canonicalize`) and is not hardened. Read-only leaf `--dry-run --ignore-existing` destination
/// probes also re-resolve paths: default mode may observe a redirected preview, while strict mode
/// rejects intermediate symlinks via `openat2` and a no-follow final-component probe.
///
/// # Errors
///
/// Returns [`Error`] containing the partial [`Summary`] if preparing or resolving roots,
/// reading sources, creating destinations, copying data, removing overwritten/pruned entries,
/// or preserving metadata fails.
pub async fn copy(
    prog_track: &'static progress::Progress,
    src: &std::path::Path,
    dst: &std::path::Path,
    settings: &Settings,
    preserve: &preserve::Settings,
    is_fresh: bool,
) -> Result<Summary, Error> {
    CopySession::default()
        .copy(prog_track, src, dst, settings, preserve, is_fresh)
        .await
}

/// Shared input/output identities for all source operands of one local copy invocation.
/// Clones retain the same registry, including when strict-mode roots run sequentially.
#[derive(Clone, Debug)]
pub struct CopySession {
    overlap: Arc<safedir::overlap::DirectoryOverlap>,
    protection: Arc<crate::input_protection::InputProtection>,
}

impl Default for CopySession {
    fn default() -> Self {
        let overlap = Arc::new(safedir::overlap::DirectoryOverlap::default());
        Self {
            protection: Arc::new(crate::input_protection::InputProtection::new(Arc::clone(
                &overlap,
            ))),
            overlap,
        }
    }
}

/// One explicit operand prepared without retaining descriptors or scanning its descendants.
/// Keep every prepared operand alive until dispatch to protect inputs that have not started yet.
#[derive(Debug)]
pub struct PreparedCopy {
    src: PathBuf,
    dst: PathBuf,
    settings: Settings,
    destination: DestinationContext,
}

fn root_is_selected(settings: &Settings, name: &OsStr, kind: EntryKind) -> bool {
    settings.filter.as_ref().is_none_or(|filter| {
        matches!(
            filter.should_include_root_item(std::path::Path::new(name), kind == EntryKind::Dir),
            crate::filter::FilterResult::Included,
        )
    })
}

impl CopySession {
    /// Register an explicit input root before any operand can mutate the destination.
    ///
    /// This performs only root lookups, and is needed only for destructive local operations.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if `--dereference` is combined with strict operand resolution, or if
    /// resolving or registering the source root fails.
    pub async fn prepare(
        &self,
        src: &std::path::Path,
        dst: &std::path::Path,
        settings: &Settings,
    ) -> Result<PreparedCopy, Error> {
        if settings.dereference && safedir::strict_operand_resolution() {
            return Err(Error::new(
                anyhow!("--dereference cannot be combined with strict operand resolution"),
                Summary::default(),
            ));
        }
        let mut destination = DestinationContext::with_registry(
            src,
            dst,
            Arc::clone(&self.overlap),
            Arc::clone(&self.protection),
        );
        if settings.overwrite || settings.delete.is_some() {
            let permit = throttle::open_file_permit().await;
            safedir::with_fd_admission(permit.admission(), async {
                let operand = crate::walk::split_root_operand(src).await?;
                let parent =
                    safedir::open_preview_operand_parent(&operand.parent, congestion::Side::Source)
                        .await?;
                let entry = parent.child(&operand.name).await?;
                if !root_is_selected(settings, &operand.name, entry.kind()) {
                    return Ok::<_, anyhow::Error>(());
                }
                destination
                    .record_root(&parent, &operand.name, &entry, src)
                    .await?;
                if settings.dereference && entry.kind() == EntryKind::Symlink {
                    let target = crate::walk::run_metadata_probed(
                        congestion::Side::Source,
                        congestion::MetadataOp::Stat,
                        tokio::fs::canonicalize(src),
                    )
                    .await?;
                    let target = crate::walk::split_root_operand(&target).await?;
                    let parent = safedir::open_preview_operand_parent(
                        &target.parent,
                        congestion::Side::Source,
                    )
                    .await?;
                    let entry = parent.child(&target.name).await?;
                    // dereference re-enters root filtering under the referent's own basename
                    if !root_is_selected(settings, &target.name, entry.kind()) {
                        return Ok(());
                    }
                    destination
                        .record_root(&parent, &target.name, &entry, &target.display)
                        .await?;
                    if entry.kind() == EntryKind::Dir {
                        destination.reserve_roots(&[(
                            safedir::overlap::InputRole::Source,
                            entry.meta(),
                        )])?;
                    }
                } else if entry.kind() == EntryKind::Dir {
                    destination
                        .reserve_roots(&[(safedir::overlap::InputRole::Source, entry.meta())])?;
                }
                Ok(())
            })
            .await
            .with_context(|| format!("cannot prepare input {src:?}"))
            .map_err(|error| Error::new(error, Summary::default()))?;
        }
        Ok(PreparedCopy {
            src: src.to_owned(),
            dst: dst.to_owned(),
            settings: Settings {
                cache_hints: settings.cache_hints.for_new_tree(),
                ..settings.clone()
            },
            destination,
        })
    }

    /// Copy one operand while retaining the other operands' directory identities.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] containing any partial [`Summary`] if preparing or executing the copy
    /// fails.
    pub async fn copy(
        &self,
        prog_track: &'static progress::Progress,
        src: &std::path::Path,
        dst: &std::path::Path,
        settings: &Settings,
        preserve: &preserve::Settings,
        is_fresh: bool,
    ) -> Result<Summary, Error> {
        self.prepare(src, dst, settings)
            .await?
            .copy(prog_track, preserve, is_fresh)
            .await
    }
}

impl PreparedCopy {
    /// Execute a prepared operand, retaining its tentative root claim until admission or failure.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] containing any partial [`Summary`] if traversing, copying, overwriting,
    /// pruning, or preserving metadata fails.
    #[instrument(name = "copy", skip(self, prog_track, preserve), fields(src = ?self.src, dst = ?self.dst))]
    pub async fn copy(
        self,
        prog_track: &'static progress::Progress,
        preserve: &preserve::Settings,
        is_fresh: bool,
    ) -> Result<Summary, Error> {
        crate::timing_scope!("local.copy")
            .measure(copy_root_admitted(
                prog_track,
                &self.src,
                &self.dst,
                &self.settings,
                preserve,
                is_fresh,
                self.destination,
                None,
            ))
            .await
    }
}

/// Root setup with transferable leaf admission and an optional held destination parent.
///
/// Normal public calls arrive without a guard and acquire before opening either operand parent or
/// performing a strict fd-based root filter probe. `--dereference` transfers its spawn-loop guard
/// here, so a wide set of symlinks cannot fan out into unadmitted target walks. The shared driver
/// releases the guard if authoritative target classification proves it is a directory.
#[instrument(skip(prog_track, settings, preserve, open_file_guard))]
#[expect(
    clippy::too_many_arguments,
    reason = "root setup threads paths, settings, preservation, destination context, and transferable permit"
)]
#[expect(
    clippy::too_many_lines,
    reason = "TOCTOU root setup keeping strict pre-filter parent validation, root filtering, and fd-admission scope linear"
)]
async fn copy_root_admitted(
    prog_track: &'static progress::Progress,
    src: &std::path::Path,
    dst: &std::path::Path,
    settings: &Settings,
    preserve: &preserve::Settings,
    is_fresh: bool,
    destination: DestinationContext,
    open_file_guard: Option<throttle::OpenFileGuard>,
) -> Result<Summary, Error> {
    if settings.dereference && safedir::strict_operand_resolution() {
        return Err(Error::new(
            anyhow!("--dereference cannot be combined with strict operand resolution"),
            Summary::default(),
        ));
    }
    let open_file_guard = match open_file_guard {
        Some(guard) => guard,
        None => throttle::open_file_permit().await,
    };
    enum CopyRootSetup {
        Complete(Summary),
        Ready {
            src_operand: crate::walk::RootOperand,
            src_parent: Arc<Dir>,
            dst_parent: Option<Arc<Dir>>,
            preview_parent: Option<destination::PreviewParent>,
        },
    }
    let setup_admission = open_file_guard.admission();
    let setup = safedir::with_fd_admission(setup_admission, async {
        // Source: decompose via the shared helper so `.`/`..` operands (e.g. `rcp . dst`, `rcp src/..
        // dst`) are canonicalized to a real directory + basename instead of being rejected; `/` is still
        // rejected. (The helper also maps a single-component relative path's empty parent to ".".)
        let src_operand = crate::walk::split_root_operand(src)
            .await
            .map_err(|err| Error::new(err, Summary::default()))?;
        let src_parent_path = src_operand.parent.as_path();
        let src_name = src_operand.name.as_os_str();
        let src = src_operand.display.as_path();
        // The destination's parent path, split leniently for the up-front strict validation below (a
        // `.`/`..`/`/` destination has no distinct parent+name; the authoritative split — which rejects
        // such a destination — runs AFTER the filter, preserving default-mode ordering so a filtered-out
        // source still skips cleanly).
        let dst_parent_path_opt: Option<&std::path::Path> = match (dst.parent(), dst.file_name()) {
            (Some(parent), Some(_)) if parent.as_os_str().is_empty() => {
                Some(std::path::Path::new("."))
            }
            (Some(parent), Some(_)) => Some(parent),
            _ => None,
        };
        // Under strict operand resolution (--require-toctou-safe), resolve BOTH operand parents UP
        // FRONT — before the source root-filter early-return, unconditionally, in every mode (real and
        // dry-run) — with openat2 RESOLVE_NO_SYMLINKS (O_PATH for the preview destination parent).
        // this single open per operand is the strict validation: a symlink in any directory component of the source OR destination
        // path fails closed with ELOOP here, so no filter/dry-run/overwrite branch downstream can let a
        // symlinked prefix through. The held fds are reused below (source classify + walk; destination
        // walk). On the DEFAULT path this is skipped: the filter check runs first over a path stat, so
        // an excluded root under an execute-only (0111, searchable-not-readable) parent skips cleanly
        // without requiring parent read.
        let strict = crate::safedir::strict_operand_resolution();
        let strict_src_parent: Option<Arc<Dir>> = if strict {
            let parent = Dir::open_parent_dir(src_parent_path, congestion::Side::Source)
                .await
                .with_context(|| format!("cannot open source parent directory {src_parent_path:?}"))
                .map_err(|err| Error::new(err, Summary::default()))?;
            // cross from the trusted parent prefix into the hardened tree (O_NOFOLLOW below here).
            Some(Arc::new(parent.into_tree()))
        } else {
            None
        };
        let preview_parent = if strict && settings.dry_run.is_some() {
            match dst_parent_path_opt {
                Some(path) => Some(
                    destination::PreviewParent::open(path)
                        .await
                        .with_context(|| {
                            format!("cannot open destination parent directory {path:?}")
                        })
                        .map_err(|err| Error::new(err, Summary::default()))?,
                ),
                None => None,
            }
        } else {
            None
        };
        let strict_dst_parent: Option<Arc<Dir>> =
            match (strict && settings.dry_run.is_none(), dst_parent_path_opt) {
                (true, Some(dst_parent_path)) => {
                    match Dir::open_parent_dir(dst_parent_path, congestion::Side::Destination).await
                    {
                        Ok(parent) => Some(Arc::new(parent.into_tree())),
                        // a missing or invalid parent can still belong to a filtered-out root.
                        // defer its functional error until after filtering; reject symlinks here.
                        Err(err)
                            if err.kind() == std::io::ErrorKind::NotFound
                                || err.raw_os_error() == Some(libc::ENOTDIR) =>
                        {
                            None
                        }
                        Err(err) => {
                            return Err(Error::new(
                                anyhow::Error::new(err).context(format!(
                                    "cannot open destination parent directory {dst_parent_path:?}"
                                )),
                                Summary::default(),
                            ));
                        }
                    }
                }
                // default mode, or a degenerate destination (rejected by the authoritative split below)
                _ => None,
            };
        // check filter for top-level source (files, directories, and symlinks)
        if let Some(ref filter) = settings.filter {
            let (kind, is_dir) = if let Some(parent) = &strict_src_parent {
                // strict: classify via the held parent fd (O_NOFOLLOW), never by path
                let root_handle = parent
                    .child(src_name)
                    .await
                    .with_context(|| format!("failed reading metadata from src: {:?}", &src))
                    .map_err(|err| Error::new(err, Summary::default()))?;
                (root_handle.kind(), root_handle.kind() == EntryKind::Dir)
            } else {
                let src_metadata = crate::walk::run_metadata_probed(
                    congestion::Side::Source,
                    congestion::MetadataOp::Stat,
                    tokio::fs::symlink_metadata(src),
                )
                .await
                .with_context(|| format!("failed reading metadata from src: {:?}", &src))
                .map_err(|err| Error::new(err, Summary::default()))?;
                (
                    EntryKind::from_metadata(&src_metadata),
                    src_metadata.is_dir(),
                )
            };
            let result = filter.should_include_root_item(std::path::Path::new(src_name), is_dir);
            match result {
                crate::filter::FilterResult::Included => {}
                result => {
                    if let Some(mode) = settings.dry_run {
                        crate::dry_run::report_skip(src, &result, mode, kind.label_long());
                    }
                    kind.inc_skipped(prog_track);
                    return Ok(CopyRootSetup::Complete(skipped_summary_for(kind)));
                }
            }
        }
        // Source parent for the walk: reuse the strict-validated fd, or open it following symlinks
        // (default mode; the trusted prefix up to and including the operand's container).
        let src_parent = if let Some(parent) = strict_src_parent {
            parent
        } else {
            let parent = Dir::open_parent_dir(src_parent_path, congestion::Side::Source)
                .await
                .with_context(|| format!("cannot open source parent directory {src_parent_path:?}"))
                .map_err(|err| Error::new(err, Summary::default()))?;
            Arc::new(parent.into_tree())
        };
        // One `listxattr` on the source ROOT per run — a constant, not a per-entry probe — warning that
        // a source root carrying an ACL is about to be copied by settings that drop it. Skipped
        // entirely by a copy that asked for no preservation at all, once ACLs are preserved for both
        // kinds, and after the first root of the run.
        crate::safedir::warn_if_root_acl_unpreserved_at(
            &src_parent,
            src_name,
            src,
            crate::safedir::RootAclNotice::for_preserve(preserve),
        )
        .await;
        // Authoritative destination split (runs AFTER the filter, preserving default-mode ordering): a
        // `.`/`..`/`/` destination is not a meaningful copy target, and rejecting it avoids clobbering
        // the cwd. empty parent (a single-component relative path) means the current directory.
        let (Some(dst_parent_path), Some(_dst_name)) = (dst.parent(), dst.file_name()) else {
            return Err(Error::new(
                anyhow!("copy destination {dst:?} has no parent directory or file name"),
                Summary::default(),
            ));
        };
        let dst_parent_path = if dst_parent_path.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            dst_parent_path
        };
        // dry-run has no writable destination parent (the parent may not even exist). delete
        // previews open separate read-only directory handles before descent. `dst_parent == None`
        // suppresses mutation. a real copy reuses the strict-validated or inherited held parent.
        // only an unbound root opens the parent path, following symlinks in default mode.
        let dst_parent = if settings.dry_run.is_some() {
            None
        } else if let Some(parent) =
            strict_dst_parent.or_else(|| destination.real_parent().cloned())
        {
            Some(parent)
        } else {
            let dir = Dir::open_parent_dir(dst_parent_path, congestion::Side::Destination)
                .await
                .with_context(|| {
                    format!("cannot open destination parent directory {dst_parent_path:?}")
                })
                .map_err(|err| Error::new(err, Summary::default()))?;
            Some(Arc::new(dir.into_tree()))
        };
        Ok(CopyRootSetup::Ready {
            src_operand,
            src_parent,
            dst_parent,
            preview_parent,
        })
    })
    .await?;
    let (src_operand, src_parent, dst_parent, preview_parent) = match setup {
        CopyRootSetup::Complete(summary) => return Ok(summary),
        CopyRootSetup::Ready {
            src_operand,
            src_parent,
            dst_parent,
            preview_parent,
        } => (src_operand, src_parent, dst_parent, preview_parent),
    };
    run_copy_root(
        prog_track,
        &src_parent,
        dst_parent,
        &src_operand.name,
        &src_operand.display,
        dst,
        settings,
        preserve,
        is_fresh,
        destination.with_preview_parent(preview_parent),
        EntryAdmission::Held(LeafPermit::OpenFile(open_file_guard)).into(),
    )
    .await
}

/// Classification state accepted by copy's fd-relative root boundary.
///
/// Ordinary roots classify under admission; tests can also supply an exact admitted root whose
/// root filter decision is pending. A filtered entry is rlink's exact handle after filtering in
/// its logical namespace, so the shared driver must consume it directly rather than re-filter it
/// under a delegated physical basename. Regular-file and directory payload opens remain fd-relative
/// by parent and name, preserving their existing same-type replacement semantics; symlink payload
/// stays pinned to the admitted handle. Ordinary unclassified entries retain the existing
/// classify-under-admission path. Only the already-filtered variant carries a delegated logical
/// base: ordinary roots always have empty coordinates and use root-item filtering.
enum CopyEntryAdmission {
    Unclassified(EntryAdmission),
    #[cfg(test)]
    Admitted(AdmittedEntry),
    Filtered {
        entry: AdmittedEntry,
        filter_base: PathBuf,
    },
}

impl From<EntryAdmission> for CopyEntryAdmission {
    fn from(admission: EntryAdmission) -> Self {
        Self::Unclassified(admission)
    }
}

/// Copy a single entry `name` (within `src_parent`) into `dst_parent`, using held directory
/// handles for the payload handoff. This is the fd-based delegation entry point for
/// `rlink`: when an entry must be COPIED rather than hard-linked (a file that changed vs the
/// update tree, a symlink, a type-mismatch, or an update-only entry), `link` hands its already-open
/// parent `Dir`s plus the entry `name` here, so the copy inherits the same intermediate-component
/// TOCTOU safety the link walk has. The path-based dereference and read-only preview exceptions
/// documented on [`copy`] still apply.
///
/// `admission` must be the exact entry already filtered by rlink. `src_path` is its source display
/// path, also used by `--dereference`. `dst_root` is the original rlink destination root, and
/// `filter_base` is the entry's logical path relative to that root and the original filter root.
/// A nonempty base must end in `name`; an empty base uses `dst_root`'s basename for the destination.
/// This entry point always seeds that coordinate and bypasses root filtering. Its descendants use
/// the same coordinate for destination reconstruction, filtering, and deletion.
/// `destination` independently carries the held preview parent or its known absence, so
/// preview authority never comes from a display or filter path. `dst_parent` is absent only in dry-run.
#[instrument(skip(prog_track, src_parent, dst_parent, settings, preserve, admission))]
#[expect(
    clippy::too_many_arguments,
    reason = "delegated copy entry point receives held parents, filter coordinate, and pre-admitted entry"
)]
pub(crate) async fn copy_child(
    prog_track: &'static progress::Progress,
    src_parent: &Arc<Dir>,
    dst_parent: Option<&Arc<Dir>>,
    name: &OsStr,
    src_path: &std::path::Path,
    dst_root: &std::path::Path,
    filter_base: &std::path::Path,
    settings: &Settings,
    preserve: &preserve::Settings,
    is_fresh: bool,
    destination: DestinationContext,
    admission: AdmittedEntry,
) -> Result<Summary, Error> {
    // nonempty delegated paths name an entry within the original destination root
    debug_assert!(filter_base.as_os_str().is_empty() || filter_base.file_name() == Some(name));
    run_copy_root(
        prog_track,
        src_parent,
        dst_parent.map(Arc::clone),
        name,
        src_path,
        dst_root,
        settings,
        preserve,
        is_fresh,
        destination,
        CopyEntryAdmission::Filtered {
            entry: admission,
            filter_base: filter_base.to_path_buf(),
        },
    )
    .await
}

/// The copy walk's [`WalkVisitor`]: holds the run-constant state shared by every entry and maps
/// each per-entry decision onto the generic [`crate::walk_driver`] driver.
///
/// The driver owns enumeration, the leaf-permit lifecycle, spawning, the single
/// drop-before-recurse site, and the error fold; this visitor supplies copy's per-entry bodies
/// (`copy_file_fd`, `copy_symlink_fd`, `resolve_dst_dir`, `remove_existing`, the empty-dir cleanup,
/// `--delete` prune, and directory metadata). The destination tree is threaded as an *inherited
/// attribute* through [`Self::DirContext`] (each directory's children read their destination parent
/// from `parent_ctx`), so the single-tree driver carries copy's second tree without modeling it.
struct CopyVisitor {
    prog_track: &'static progress::Progress,
    /// The destination root operand. The root's destination basename comes from here (it may differ
    /// from the source basename, e.g. copying `foo` → `bar`); nested entries reuse the source name.
    /// The *source* root needs no field: an entry's source real path is the driver-maintained
    /// `EntryCx::real_path` (seeded with the source root in [`run_copy_root`]).
    dst_root: PathBuf,
    /// Destination authority: the original root operand, or an inherited held parent/preview state
    /// for a delegated copy. Independent of filter coordinates.
    destination: DestinationContext,
    settings: Settings,
    preserve: preserve::Settings,
    /// The opened top-level destination parent directory (`None` in dry-run). Seeds the
    /// [`Self::DirContext`] chain via [`WalkVisitor::root_dir_context`].
    dst_parent: Option<Arc<Dir>>,
    /// The initial freshness for the root entry's containing directory.
    root_is_fresh: bool,
}

/// Inherited per-directory context: the destination parent directory for one level plus its
/// freshness. `dst_dir == None` is the dry-run signal threaded throughout the walk (no destination
/// mutation). `destination` independently carries read-only preview authority. Each child
/// reads its destination parents from here rather than the driver knowing a second tree exists.
#[derive(Clone)]
struct CopyDirContext {
    dst_dir: Option<Arc<Dir>>,
    destination: DestinationContext,
    is_fresh: bool,
}

/// State threaded from [`WalkVisitor::dir_pre`] to [`WalkVisitor::dir_post`] in the same task:
/// everything `dir_post` needs to run empty-dir cleanup, `--delete` prune, and apply directory
/// metadata.
struct CopyDirState {
    /// The directory actually enumerated, retained for live source checks during deletion.
    src_dir: Arc<Dir>,
    /// Read-only destination held from pre-order in dry-run deletion previews.
    preview_dir: Option<Arc<Dir>>,
    /// The destination directory just created/reused (`None` in dry-run).
    dst_dir: Option<Arc<Dir>>,
    /// The destination parent directory and this directory's destination name within it — used to
    /// remove an empty directory fd-relative (`dst_parent.rmdir_at(dst_name)`). `None` in dry-run.
    dst_parent: Option<Arc<Dir>>,
    dst_name: OsString,
    /// Whether we created the destination directory (vs. reused an existing one).
    we_created: bool,
    /// What the strict-mode lockdown must put back at finalize (original owner + original ACLs),
    /// `Some` iff this reused directory was locked down. See [`DirSlot::reused_lock`].
    reused_lock: Option<safedir::ReusedDirLock>,
    /// Preservation state captured together before walking this held input.
    snapshot: SourceSnapshot,
    /// The `directories_created`/`directories_unchanged` contribution from resolving this
    /// directory's destination, folded into the final summary.
    base: Summary,
}

impl CopyVisitor {
    /// The destination real path for the entry described by `cx` (`dst_root.join(rel_path)`, or the
    /// root verbatim when `rel_path` is empty — joining an empty `rel_path` would append a trailing
    /// separator that `canonicalize`/ENOTDIR-sensitive paths reject).
    fn dst_path_for(&self, cx: &EntryCx) -> PathBuf {
        crate::walk::join_rel(&self.dst_root, &cx.rel_path)
    }

    /// The destination entry's name within its parent. For nested entries this equals the source
    /// `cx.name`, but for the root the source and destination basenames may differ (e.g. copying
    /// `foo` → `bar`), so the root's destination name comes from `dst_root`.
    // copy's `Error` carries a large `Summary`; Clippy's `result_large_err` measures only the
    // `Err` type, independently of the borrowed success value. the error arm is
    // unreachable in practice (`copy_root_admitted` pre-validates the root's file name and a
    // delegated `copy_child` root path always has one) — keep it as defense-in-depth.
    #[expect(
        clippy::result_large_err,
        reason = "returns copy::Error directly for defense-in-depth without boxing on the error path"
    )]
    fn dst_name_for<'a>(&'a self, cx: &'a EntryCx) -> Result<&'a OsStr, Error> {
        if cx.rel_path.as_os_str().is_empty() {
            self.dst_root.file_name().ok_or_else(|| {
                Error::new(
                    anyhow!("copy destination {:?} has no file name", &self.dst_root),
                    Summary::default(),
                )
            })
        } else {
            Ok(&cx.name)
        }
    }

    /// rsync-style `--delete` prune for one finished directory: remove destination entries with no
    /// source counterpart. Runs only when `--delete` was requested AND every observed child
    /// succeeded — skipping the prune on any error (deleting based on a run that did not fully
    /// succeed could remove data unexpectedly). Prune enumerates and removes through the
    /// destination's own pinned directory fd, so a concurrent symlink swap cannot redirect it outside
    /// the destination.
    ///
    /// Folds the successful or partial prune `RmSummary` into `copy_summary` and returns any scan
    /// or prune error. [`Self::dir_post`] decides whether to fail early or finalize the directory
    /// before surfacing that error. The typed keep-set arrives only from successful exact
    /// collection; failed traversal never enters here.
    async fn prune_finished_dir(
        &self,
        copy_summary: &mut Summary,
        keep_set: &crate::delete::DeleteKeepSet<&[OsString]>,
        src_dir: &Arc<Dir>,
        prune_dir: &Arc<Dir>,
        filter_path: &std::path::Path,
    ) -> Result<(), anyhow::Error> {
        let keep_set = keep_set.hashed();
        crate::delete::prune_and_fold(
            self.prog_track,
            prune_dir,
            crate::delete::DeleteSources::Single(src_dir),
            filter_path,
            &keep_set,
            self.settings.filter.as_ref(),
            self.settings.fail_early,
            self.settings.dry_run,
            &mut copy_summary.rm_summary,
            Some(self.destination.protection()),
        )
        .await
    }

    /// Remove an empty newly-created directory fd-relatively through its held parent, returning
    /// `Ok(true)` if removed or `Ok(false)` to fall through to metadata application.
    async fn try_remove_empty_dir(
        &self,
        dst_parent: Option<&Arc<Dir>>,
        dst_name: &OsStr,
        dst_path: &std::path::Path,
        copy_summary: Summary,
    ) -> Result<bool, Error> {
        if let Some(parent) = dst_parent {
            self.destination
                .protection()
                .check_child(parent, dst_name, dst_path)
                .await
                .map_err(|error| Error::new(error.into(), copy_summary))?;
        }
        let rmdir_result = match dst_parent {
            Some(dst_parent) => dst_parent.rmdir_at(dst_name).await,
            None => {
                crate::walk::run_metadata_probed(
                    congestion::Side::Destination,
                    congestion::MetadataOp::RmDir,
                    tokio::fs::remove_dir(dst_path),
                )
                .await
            }
        };
        match rmdir_result {
            Ok(()) => Ok(true),
            Err(err) => {
                tracing::debug!(
                    "failed to remove empty directory {:?}: {:#}, keeping",
                    dst_path,
                    &err
                );
                Ok(false)
            }
        }
    }

    fn handle_special_file(
        &self,
        src_path: &std::path::Path,
        dst_path: &std::path::Path,
    ) -> anyhow::Result<Summary> {
        if self.settings.skip_specials {
            tracing::debug!("skipping special file {:?}", src_path);
            if let Some(mode) = self.settings.dry_run {
                match mode {
                    DryRunMode::Brief => {}
                    DryRunMode::All => println!("skip special {src_path:?}"),
                    DryRunMode::Explain => {
                        println!("skip special {src_path:?} (unsupported file type)");
                    }
                }
            }
            self.prog_track.specials_skipped.inc();
            return Ok(Summary {
                specials_skipped: 1,
                ..Default::default()
            });
        }
        Err(anyhow!(
            "copy: {src_path:?} -> {dst_path:?} failed, unsupported src file type"
        ))
    }

    /// Finish a directory after its children and `--delete` prune have run: when filtering left it
    /// empty, clean it up (or, in dry-run, suppress its would-be-created count); otherwise apply the
    /// source directory's metadata to the destination through its own held fd. A collected
    /// `child_error` always takes precedence and is surfaced here (even when the empty directory was
    /// pruned), so a failed child copy can never be reported as overall success.
    async fn finalize_dir(&self, fin: FinalizeDir, cx: &EntryCx) -> Result<Summary, Error> {
        let FinalizeDir {
            mut copy_summary,
            child_error,
            dst_dir,
            dst_parent,
            dst_name,
            src_meta,
            src_acls,
            we_created,
            reused_lock,
        } = fin;
        let src_path = &cx.real_path;
        let dst_path = self.dst_path_for(cx);
        // when filtering is active and we created this directory, check whether anything was
        // actually copied into it. if not, we may need to clean up the empty directory.
        let this_dir_count = usize::from(we_created);
        let child_dirs_created = copy_summary
            .directories_created
            .saturating_sub(this_dir_count);
        let anything_copied = copy_summary.files_copied > 0
            || copy_summary.symlinks_created > 0
            || child_dirs_created > 0;

        match check_empty_dir_cleanup(
            self.settings.filter.as_ref(),
            we_created,
            anything_copied,
            &cx.rel_path,
            self.settings.dry_run.is_some(),
        ) {
            EmptyDirAction::Keep => { /* proceed with metadata application */ }
            EmptyDirAction::DryRunSkip => {
                tracing::debug!(
                    "dry-run: directory {:?} would not be created (nothing to copy inside)",
                    dst_path
                );
                copy_summary.directories_created = 0;
                // the directory itself is not created, but a child error collected during the walk
                // must still surface — otherwise a traversal-only directory whose only child FAILED
                // becomes "empty", gets skipped here, and the failed copy is reported as success.
                return match child_error {
                    Some(child_error) => Err(Error::new(child_error, copy_summary)),
                    None => Ok(copy_summary),
                };
            }
            EmptyDirAction::Remove => {
                tracing::debug!(
                    "directory {:?} has nothing to copy inside, removing empty directory",
                    dst_path
                );
                // remove the empty directory fd-relative, through its parent dir handle:
                // `rmdir_at` operates on `dst_name` within the held `dst_parent` fd (never by path)
                // and only succeeds on an empty directory, so it is contained to `dst_parent` and
                // cannot be redirected. our still-open fd to the directory itself simply detaches.
                // `dst_parent` is always Some here: it is None only in dry-run, where this arm is
                // unreachable (`check_empty_dir_cleanup` returns `DryRunSkip`, not `Remove`).
                if self
                    .try_remove_empty_dir(dst_parent.as_ref(), &dst_name, &dst_path, copy_summary)
                    .await?
                {
                    copy_summary.directories_created = 0;
                    // the empty directory is removed, but a child error collected during the
                    // walk must still surface — otherwise a traversal-only directory whose only
                    // child FAILED becomes "empty", is removed here, and the failed copy is
                    // reported as success.
                    return match child_error {
                        Some(child_error) => Err(Error::new(child_error, copy_summary)),
                        None => Ok(copy_summary),
                    };
                }
            }
        }
        // apply directory metadata regardless of whether all children copied successfully (the
        // directory itself was created/opened in dir_pre). skipped in dry-run (no directory
        // exists). a child error takes precedence over a metadata error (matching the old tail:
        // log the metadata error, return the child error).
        tracing::debug!("set 'dst' directory metadata");
        let metadata_result = match &dst_dir {
            // For a reused directory locked down under strict mode, `set_reused_dir_metadata_fd`
            // restores the original owner component-wise — so no transient window hands the directory
            // back to a hostile prior owner — then applies the source metadata (mode last, so
            // setgid/special bits survive) and puts back the ACLs the lockdown stripped.
            // `reused_lock` is None for fresh dirs / non-strict reuse.
            Some(dst_dir) => {
                safedir::set_reused_dir_metadata_fd(
                    &self.preserve,
                    &src_meta,
                    src_acls.as_ref(),
                    reused_lock,
                    dst_dir,
                )
                .await
            }
            None => Ok(()),
        };
        if let Some(child_error) = child_error {
            if let Err(metadata_err) = metadata_result {
                tracing::error!(
                    "copy: {:?} -> {:?} failed to set directory metadata: {:#}",
                    src_path,
                    dst_path,
                    &metadata_err
                );
            }
            return Err(Error::new(child_error, copy_summary));
        }
        // no child failures, so the metadata error is the primary error.
        metadata_result
            .with_context(|| format!("failed setting directory metadata on {dst_path:?}"))
            .map_err(|err| Error::new(err, copy_summary))?;
        Ok(copy_summary)
    }
}

/// The owned per-directory state [`CopyVisitor::dir_post`] hands to [`CopyVisitor::finalize_dir`]
/// after the child summaries are folded and `--delete` pruning has run: the accumulated summary, any
/// collected child error to surface, and this directory's destination handles / classification.
struct FinalizeDir {
    copy_summary: Summary,
    child_error: Option<anyhow::Error>,
    dst_dir: Option<Arc<Dir>>,
    dst_parent: Option<Arc<Dir>>,
    dst_name: OsString,
    src_meta: FileMeta,
    src_acls: Option<safedir::Acls>,
    we_created: bool,
    reused_lock: Option<safedir::ReusedDirLock>,
}

async fn filter_and_process_admitted_root(
    visitor: Arc<CopyVisitor>,
    root_cx: EntryCx,
    root_dir_ctx: CopyDirContext,
    entry: AdmittedEntry,
    filter: &crate::filter::FilterSettings,
) -> Result<Summary, Error> {
    let kind = entry.kind();
    let filter_result = filter.should_include_root_item(
        std::path::Path::new(root_cx.name.as_os_str()),
        kind == EntryKind::Dir,
    );
    if !matches!(filter_result, crate::filter::FilterResult::Included) {
        if let Some(mode) = visitor.settings.dry_run {
            crate::dry_run::report_skip(
                &root_cx.real_path,
                &filter_result,
                mode,
                kind.label_long(),
            );
        }
        kind.inc_skipped(visitor.prog_track);
        return Ok(skipped_summary_for(kind));
    }
    process_admitted_entry(visitor, root_cx, root_dir_ctx, entry).await
}

/// Build the [`CopyVisitor`] for one copy operation and process the root entry through the generic
/// driver. Shared by [`copy`] (which acquires root admission before parent setup)
/// and [`copy_child`] (rlink's already-filtered fd-based delegation entry point).
/// The root is processed exactly like a nested child via
/// [`process_entry`] or [`process_admitted_entry`], then dispatched to `visit_leaf`
/// (file/symlink/special) or `dir_pre`/recurse/`dir_post` (directory).
#[expect(
    clippy::too_many_arguments,
    reason = "internal root runner wires CopyVisitor from shared copy and copy_child entry points"
)]
async fn run_copy_root(
    prog_track: &'static progress::Progress,
    src_parent: &Arc<Dir>,
    dst_parent: Option<Arc<Dir>>,
    name: &OsStr,
    src_root: &std::path::Path,
    dst_root: &std::path::Path,
    settings: &Settings,
    preserve: &preserve::Settings,
    is_fresh: bool,
    destination: DestinationContext,
    admission: CopyEntryAdmission,
) -> Result<Summary, Error> {
    let visitor = Arc::new(CopyVisitor {
        prog_track,
        dst_root: dst_root.to_path_buf(),
        destination,
        settings: settings.clone(),
        preserve: *preserve,
        dst_parent,
        root_is_fresh: is_fresh,
    });
    // ordinary roots always use root-item filtering; only the already-filtered delegated
    // variant below seeds the shared filtering and destination coordinate
    let root_cx = EntryCx::root(
        Arc::clone(src_parent),
        name.to_owned(),
        src_root.to_path_buf(),
        prog_track,
    );
    let root_dir_ctx = visitor.root_dir_context();
    match admission {
        CopyEntryAdmission::Unclassified(admission) => {
            if let Some(filter) = visitor.filter().cloned() {
                let admission = crate::walk::ensure_entry_admission(
                    visitor.permit_kind(),
                    admission.require_admission(),
                )
                .await;
                let entry = crate::walk::classify_admitted_entry(
                    &root_cx.parent,
                    &root_cx.name,
                    admission.into_permit(),
                )
                .await
                .with_context(|| format!("failed reading metadata from {:?}", &root_cx.real_path))
                .map_err(|err| Error::new(err, Summary::default()))?;
                return filter_and_process_admitted_root(
                    visitor,
                    root_cx,
                    root_dir_ctx,
                    entry,
                    &filter,
                )
                .await;
            }
            process_entry(visitor, root_cx, root_dir_ctx, admission).await
        }
        #[cfg(test)]
        CopyEntryAdmission::Admitted(entry) => {
            if let Some(filter) = visitor.filter().cloned() {
                return filter_and_process_admitted_root(
                    visitor,
                    root_cx,
                    root_dir_ctx,
                    entry,
                    &filter,
                )
                .await;
            }
            process_admitted_entry(visitor, root_cx, root_dir_ctx, entry).await
        }
        CopyEntryAdmission::Filtered { entry, filter_base } => {
            process_admitted_entry(
                visitor,
                root_cx.with_relative_path(filter_base),
                root_dir_ctx,
                entry,
            )
            .await
        }
    }
}

impl WalkVisitor for CopyVisitor {
    type Summary = Summary;
    type DirContext = CopyDirContext;
    type DirState = CopyDirState;

    fn root_dir_context(&self) -> CopyDirContext {
        CopyDirContext {
            dst_dir: self.dst_parent.clone(),
            destination: self
                .destination
                .clone()
                .with_root_parent(self.dst_parent.as_ref()),
            is_fresh: self.root_is_fresh,
        }
    }

    fn permit_kind(&self) -> PermitKind {
        // copy retains fd-backed handles across each leaf-dispatch path, including nested
        // destination removal under overwrite
        PermitKind::OpenFile
    }

    fn fail_early(&self) -> bool {
        self.settings.fail_early
    }

    fn name_collection(&self) -> NameCollection {
        if self.settings.delete.is_some() {
            NameCollection::Delete
        } else {
            NameCollection::None
        }
    }

    fn filter(&self) -> Option<&crate::filter::FilterSettings> {
        self.settings.filter.as_ref()
    }

    fn filter_requires_admitted_entry(&self) -> bool {
        true
    }

    fn filter_allows_hint_only_skip(&self, _dir_ctx: &Self::DirContext) -> bool {
        // the driver enforces exact filtering for delete evidence. dry-run also exposes exact
        // action/counters, even without deletion, so it must not omit a replacement based on a hint
        self.settings.dry_run.is_none()
    }

    fn on_skip(
        &self,
        cx: &SkippedEntry<'_>,
        kind: EntryKind,
        skip_result: &crate::filter::FilterResult,
    ) -> Summary {
        // mirror `copy_dir_contents`'s inline filter-skip: the dry-run "skip ..." line plus the
        // matching `*_skipped` counter. the driver already did the shared progress increment.
        cx.report_skip(self.settings.dry_run, skip_result, kind);
        skipped_summary_for(kind)
    }

    async fn visit_leaf(
        &self,
        cx: &EntryCx,
        parent_ctx: &CopyDirContext,
        leaf: AdmittedLeaf,
    ) -> Result<Summary, Error> {
        // keep leaf-copy state out of every suspended directory dispatcher. allocate only when
        // the driver polls a leaf, inside its existing fd-admission scope.
        Box::pin(async move {
            let src_parent = &cx.parent;
            let dst_parent = parent_ctx.dst_dir.as_ref();
            let name = cx.name.as_os_str();
            let src_path = &cx.real_path;
            let dst_path = self.dst_path_for(cx);
            let dst_name = self.dst_name_for(cx)?;
            let is_fresh = parent_ctx.is_fresh;
            // --dereference: resolve a symlink to its target by path and copy that instead. this is the
            // path-based payload branch we intentionally keep (hardening -L is out of scope). transfer
            // provisional admission into the target's root walk; that walk releases it if authoritative
            // classification proves the target is a directory
            if self.settings.dereference && leaf.kind() == EntryKind::Symlink {
                let open_file_guard = match leaf.into_permit() {
                    Some(permit) => permit.into_open_file(),
                    None => throttle::open_file_permit().await,
                };
                // canonicalizing a payload target requires explicit dereferencing; read-only
                // destination preview probes elsewhere do not enter this payload branch
                debug_assert!(
                    self.settings.dereference,
                    "canonicalize reached with dereference == false; payload target resolution \
                     requires explicit dereferencing"
                );
                let link = crate::walk::run_metadata_probed(
                    congestion::Side::Source,
                    congestion::MetadataOp::Stat,
                    tokio::fs::canonicalize(src_path),
                )
                .await
                .with_context(|| format!("failed reading src symlink {src_path:?}"))
                .map_err(|err| Error::new(err, Summary::default()))?;
                return copy_root_admitted(
                    self.prog_track,
                    &link,
                    &dst_path,
                    &self.settings,
                    &self.preserve,
                    is_fresh,
                    parent_ctx.destination.clone(),
                    Some(open_file_guard),
                )
                .await;
            }
            match leaf.kind() {
                EntryKind::File => {
                    copy_file_fd(
                        self.prog_track,
                        src_parent,
                        dst_parent,
                        name,
                        dst_name,
                        &dst_path,
                        src_path,
                        leaf.handle(),
                        &self.settings,
                        &self.preserve,
                        is_fresh,
                        &parent_ctx.destination,
                    )
                    .await
                }
                EntryKind::Symlink => {
                    copy_symlink_fd(
                        self.prog_track,
                        src_parent,
                        dst_parent,
                        dst_name,
                        src_path,
                        &dst_path,
                        leaf.handle(),
                        &self.settings,
                        &self.preserve,
                        is_fresh,
                        &parent_ctx.destination,
                    )
                    .await
                }
                EntryKind::Special => self
                    .handle_special_file(src_path, &dst_path)
                    .map_err(|err| Error::new(err, Summary::default())),
                // a directory never reaches `visit_leaf`: the driver dispatches it to dir_pre/dir_post.
                EntryKind::Dir => unreachable!("directory entries are handled by dir_pre/dir_post"),
            }
        })
        .await
    }

    async fn dir_pre(
        &self,
        cx: &EntryCx,
        parent_ctx: &CopyDirContext,
        _handle: &Handle,
    ) -> DirPreResult<Self> {
        let src_parent = &cx.parent;
        let name = cx.name.as_os_str();
        let src_path = &cx.real_path;
        let dst_path = self.dst_path_for(cx);
        let dst_name = self.dst_name_for(cx)?.to_owned();
        let is_fresh = parent_ctx.is_fresh;
        // open the source directory's contents (O_NOFOLLOW) — this is the `dir` the driver walks.
        let (src_dir, src_meta) = src_parent
            .open_dir_with_meta(name)
            .await
            .with_context(|| format!("cannot open directory {src_path:?} for reading"))
            .map_err(|err| Error::new(err, Summary::default()))?;
        let src_dir = Arc::new(src_dir);
        let admission = parent_ctx
            .destination
            .enter(
                self.prog_track,
                &[(parent_ctx.destination.input_role, &src_meta)],
                destination::PreservationSource {
                    dir: &src_dir,
                    meta: &src_meta,
                    path: src_path,
                    acl: self.preserve.dir.acl,
                },
                &dst_name,
                &dst_path,
                &self.settings,
                self.settings.dry_run,
                is_fresh,
            )
            .await
            .map_err(|error| {
                Error::new(
                    error.source.context(format!(
                        "cannot copy directory {src_path:?} to {dst_path:?}"
                    )),
                    error.summary,
                )
            })?;
        let destination::Admission::Entered {
            destination,
            directory,
            snapshot,
        } = admission
        else {
            let destination::Admission::Skip(summary) = admission else {
                unreachable!()
            };
            return Ok(DirAction::Skip(summary));
        };
        let destination::EnteredDirectory {
            dir: dst_dir,
            parent: dst_parent,
            preview,
            summary: base,
            is_fresh: child_is_fresh,
            we_created,
            reused_lock,
        } = directory;
        if self.settings.dry_run.is_some() {
            crate::dry_run::report_action("copy", src_path, Some(&dst_path), "dir");
        }
        Ok(DirAction::Descend {
            dir: Arc::clone(&src_dir),
            child_ctx: CopyDirContext {
                dst_dir: dst_dir.clone(),
                destination: destination.child(),
                is_fresh: child_is_fresh,
            },
            state: CopyDirState {
                src_dir,
                preview_dir: preview,
                dst_dir,
                dst_parent,
                dst_name,
                we_created,
                reused_lock,
                snapshot,
                base,
            },
        })
    }

    async fn dir_post(
        &self,
        cx: &EntryCx,
        state: CopyDirState,
        child_result: DirPostInput<Self>,
    ) -> Result<Summary, Error> {
        let CopyDirState {
            src_dir,
            preview_dir,
            dst_dir,
            dst_parent,
            dst_name,
            we_created,
            reused_lock,
            snapshot,
            base,
        } = state;
        // whether any child failed (non-fail-early: the driver still calls dir_post on error so we
        // can apply post-order directory metadata, but we must skip the destructive `--delete`
        // prune and surface the child error). the partial child summary is folded either way,
        // seeded with `base` (this directory's own create/unchanged contribution) — exactly as
        // `copy_dir_contents` seeded `copy_summary = base` before joining the children.
        let (copy_summary, child_error) = {
            let (mut summary, mut child_error, processed) = match child_result {
                Ok((summary, processed)) => (base + summary, None, Some(processed)),
                Err(error) => (base + error.summary, Some(error.source), None),
            };
            if let Some(delete) = self.settings.delete {
                let dst_path = self.dst_path_for(cx);
                if let Some(keep_set) =
                    crate::delete::DeleteDecision::from_processed(delete, processed.as_ref())
                        .into_ready(&dst_path)
                    && let Some(prune_dir) = crate::delete::select_scan_dir(
                        dst_dir.as_ref(),
                        preview_dir.as_ref(),
                        &dst_path,
                    )
                {
                    // keep pruning state out of every suspended directory dispatcher; allocate
                    // it only when deletion has both complete child names and a scan directory.
                    match Box::pin(self.prune_finished_dir(
                        &mut summary,
                        &keep_set,
                        &src_dir,
                        prune_dir,
                        &cx.rel_path,
                    ))
                    .await
                    {
                        Ok(()) => {}
                        Err(error) if self.settings.fail_early => {
                            return Err(Error::new(error, summary));
                        }
                        Err(error) => {
                            child_error.get_or_insert(error);
                        }
                    }
                }
            }
            // child names authorize only the prune; this scope frees them before gated metadata work.
            (summary, child_error)
        };
        // empty-dir cleanup + post-order directory metadata; also surfaces any collected child error.
        self.finalize_dir(
            FinalizeDir {
                copy_summary,
                child_error,
                dst_dir,
                dst_parent,
                dst_name,
                src_meta: snapshot.meta,
                src_acls: snapshot.acls,
                we_created,
                reused_lock,
            },
            cx,
        )
        .await
    }
}

/// Probe a destination operand's existence/kind for a dry-run `--ignore-existing`
/// decision under strict operand resolution: fd-relative via the destination's
/// parent (`openat2(RESOLVE_NO_SYMLINKS)`), so a symlinked destination prefix
/// fails closed instead of being followed by the path-based fallback. Only called
/// while strict operand resolution is armed (the default path keeps its
/// path-based probe unchanged).
async fn strict_dry_run_dst_kind(dst_path: &std::path::Path) -> Result<Option<EntryKind>, Error> {
    crate::safedir::strict_probe_dst_kind(dst_path, congestion::Side::Destination)
        .await
        .map_err(|err| {
            Error::new(
                anyhow::Error::new(err).context(format!("cannot probe destination {dst_path:?}")),
                Summary::default(),
            )
        })
}

/// Does anything occupy the destination path, as seen from a **dry-run**?
///
/// This leaf existence check remains path-based; deletion previews separately hold directory fds
/// for their scans. A real copy never calls it: there the create itself reports the
/// conflict, which is both cheaper and not subject to a swap between probe and act.
///
/// Call ONLY when the answer is used (`--ignore-existing`). Under strict operand resolution the
/// probe can *fail*, and an unused one must never fail a valid `--dry-run --delete` onto a final
/// destination symlink.
async fn dry_run_dst_exists(dst_path: &std::path::Path) -> Result<bool, Error> {
    if crate::safedir::strict_operand_resolution() {
        return Ok(strict_dry_run_dst_kind(dst_path).await?.is_some());
    }
    match tokio::fs::symlink_metadata(dst_path).await {
        Ok(_) => Ok(true),
        // `NotFound` is the ONE error that means the slot is empty — the same rule
        // [`preflight_dst_file`] and the remote destination follow. Every other failure (EACCES on a
        // parent directory,
        // ELOOP, ENOTDIR, EIO) says we could not LOOK, not that there is nothing there. Reporting
        // those as vacant made `--dry-run --ignore-existing` print "would copy" and exit 0 through a
        // destination parent it cannot even traverse — predicting a copy the real run then fails, and
        // swallowing the one error that explains why.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(Error::new(
            anyhow::Error::new(error).context(format!("cannot probe destination {dst_path:?}")),
            Summary::default(),
        )),
    }
}

fn report_dry_run_ignore_existing_file(
    prog_track: &'static progress::Progress,
    dst_path: &std::path::Path,
    dry_run: Option<DryRunMode>,
) -> Summary {
    if let Some(mode) = dry_run {
        match mode {
            DryRunMode::Brief => {}
            DryRunMode::All => println!("skip file {dst_path:?}"),
            DryRunMode::Explain => {
                println!("skip file {dst_path:?} (destination exists)");
            }
        }
    }
    tracing::debug!("destination exists, skipping (--ignore-existing)");
    prog_track.files_unchanged.inc();
    Summary {
        files_unchanged: 1,
        ..Default::default()
    }
}

/// Copy a regular file fd-relative: create (or overwrite) the destination via `dst_parent`,
/// copy the bytes with `copy_file_data`, then apply metadata through the destination's own
/// fd — the open is held from creation through metadata, closing the path-based re-open TOCTOU
/// window.
#[expect(
    clippy::too_many_arguments,
    reason = "fd-relative regular file copy threads parent handles, paths, settings, and destination context"
)]
#[expect(
    clippy::too_many_lines,
    reason = "fd-relative regular file copy coordinates preflight, same-inode check, content verification, and TOCTOU handle lifetime"
)]
async fn copy_file_fd(
    prog_track: &'static progress::Progress,
    src_parent: &Arc<Dir>,
    dst_parent: Option<&Arc<Dir>>,
    name: &OsStr,
    dst_name: &OsStr,
    dst_path: &std::path::Path,
    src_path: &std::path::Path,
    src_handle: &Handle,
    settings: &Settings,
    preserve: &preserve::Settings,
    is_fresh: bool,
    destination: &DestinationContext,
) -> Result<Summary, Error> {
    // bring `FileMeta::size()` into scope locally; importing the trait at module level would
    // collide with `std::os::unix::fs::MetadataExt` on `std::fs::Metadata` elsewhere in this file.
    use crate::preserve::Metadata as _;
    debug_assert_eq!(src_handle.kind(), EntryKind::File);
    // --ignore-existing in dry-run: skip if the destination already exists (any type, including a
    // dangling symlink). a real copy does NOT probe here — [`preflight_dst_file`] below is the single
    // owner of every conflict decision, `--ignore-existing` included, and it reaches that decision
    // on both of its routes, so an fd-based probe here would be a redundant `child()` whose only
    // distinct effect was to mistake a lookup *failure* (EACCES, EMFILE, ESTALE) for a vacant slot.
    if dst_parent.is_none()
        && !is_fresh
        && settings.ignore_existing
        && dry_run_dst_exists(dst_path).await?
    {
        return Ok(report_dry_run_ignore_existing_file(
            prog_track,
            dst_path,
            settings.dry_run,
        ));
    }
    if settings.dry_run.is_none() {
        // dst_parent is guaranteed Some here: it is None only in dry-run.
        let dst_parent = dst_parent.expect("destination parent must be open for a real copy");
        let preflight = if is_fresh {
            DestinationPreflight::Vacant
        } else {
            preflight_dst_file(prog_track, dst_parent, dst_name, dst_path, settings).await?
        };
        // the admitted handle is the approved point-in-time metadata snapshot. Only a vacant slot
        // or a candidate that differs from that snapshot needs the current payload opened.
        let (current, plan) = match preflight {
            DestinationPreflight::Skip(summary) => return Ok(summary),
            DestinationPreflight::Vacant => (
                CurrentRegular::open(src_parent, name, src_path).await?,
                FilePlan::Vacant,
            ),
            DestinationPreflight::OverwriteCandidate(dst_handle) => {
                let mut decision =
                    plan_overwrite_candidate(prog_track, &dst_handle, src_handle.meta(), settings);
                if let OverwriteCandidateDecision::Skip(summary) = decision {
                    return Ok(summary);
                }
                // same-inode shortcut before opening `src`: avoids EACCES on mode-0000 self/hardlink
                // overwrites and saves two blocking-pool ops on matching hard links.
                if matches!(decision, OverwriteCandidateDecision::CheckContent)
                    && src_handle.dev() == dst_handle.dev()
                    && src_handle.ino() == dst_handle.ino()
                {
                    tracing::debug!("source and destination share the same inode, skipping");
                    prog_track.files_unchanged.inc();
                    return Ok(Summary {
                        files_unchanged: 1,
                        ..Default::default()
                    });
                }
                // if the actionable payload no longer has the admitted identity or size, re-plan
                // from the payload fd's paired metadata before touching the destination.
                let mut current = CurrentRegular::open(src_parent, name, src_path).await?;
                if !current.matches(src_handle) || current.meta.size() != src_handle.meta().size() {
                    decision =
                        plan_overwrite_candidate(prog_track, &dst_handle, &current.meta, settings);
                    if let OverwriteCandidateDecision::Skip(summary) = decision {
                        return Ok(summary);
                    }
                }
                let dst_dev = dst_handle.dev();
                let dst_ino = dst_handle.ino();
                // convert `dst_handle` to its RemovalSnapshot before streaming reads so its O_PATH
                // descriptor is closed before opening `dst_file`.
                let removal_snapshot = dst_handle.into_removal_snapshot();
                if matches!(decision, OverwriteCandidateDecision::CheckContent) {
                    match check_local_overwrite_content(
                        prog_track,
                        current.file,
                        &current.meta,
                        dst_parent,
                        dst_name,
                        dst_path,
                        src_path,
                        (dst_dev, dst_ino),
                        settings,
                    )
                    .await?
                    {
                        LocalContentCheckOutcome::Unchanged => {
                            return Ok(Summary {
                                files_unchanged: 1,
                                ..Default::default()
                            });
                        }
                        LocalContentCheckOutcome::Replace(src_file) => {
                            current.file = src_file;
                        }
                    }
                }
                (current, FilePlan::Replace(removal_snapshot))
            }
        };
        return copy_current_regular(
            prog_track,
            src_parent,
            dst_parent,
            dst_name,
            dst_path,
            src_path,
            current,
            plan,
            settings,
            preserve,
            destination,
        )
        .await;
    }
    // dry-run: report and return what would happen without touching the destination.
    crate::dry_run::report_action("copy", src_path, Some(dst_path), "file");
    Ok(Summary {
        files_copied: 1,
        bytes_copied: src_handle.meta().size(),
        ..Default::default()
    })
}

// the destination precedes the test visit token so abandoned output closes its fd before the
// token witnesses admission release, matching the canonical blocking-output ownership contract
struct FileDataOutput {
    result: std::io::Result<(u64, std::fs::File)>,
    #[cfg(test)]
    gate_visit: Option<crate::testutils::BlockingPathGateVisit>,
}

enum FileCopyStart {
    CreatedAndCopied(FileDataOutput),
    CreateResult {
        source: std::fs::File,
        destination: std::io::Result<std::fs::File>,
    },
}

struct CopyPayloadOptions {
    len: u64,
    src_blocks: u64,
    reflink: crate::copy_data::ReflinkMode,
    sparse: crate::copy_data::SparsePolicy,
    retention: crate::copy_data::BufferRetentionLimit,
    cache_hints: crate::copy_data::CacheHints,
}

fn copy_file_payload(
    source: &std::fs::File,
    destination: std::fs::File,
    options: CopyPayloadOptions,
    #[cfg(test)] data_gate_path: &std::path::Path,
) -> FileDataOutput {
    #[cfg(test)]
    let gate_visit = {
        use std::os::fd::{AsFd as _, AsRawFd as _};
        crate::testutils::wait_on_blocking_path_gate(
            data_gate_path,
            destination.as_fd().as_raw_fd(),
        )
    };
    let result = match copy_file_data(
        &options.cache_hints.read.attach(source),
        &options.cache_hints.write.attach(&destination),
        options.len,
        options.src_blocks,
        options.reflink,
        options.sparse,
        options.retention,
    ) {
        Ok(copied) => Ok((copied, destination)),
        Err(err) => {
            // close the failed destination on the blocking thread so NFS/FUSE close(2) cannot
            // stall an async runtime worker thread, keeping the payload error as primary
            if let Err(close_err) = crate::safedir::close_fd(destination.into()) {
                tracing::debug!("closing failed destination after copy error: {close_err:#}");
            }
            Err(err)
        }
    };
    FileDataOutput {
        result,
        #[cfg(test)]
        gate_visit,
    }
}

/// Copies one already-open current regular source after destination-only preflight has completed.
#[expect(
    clippy::too_many_arguments,
    reason = "internal helper executing copy from an already-open source after destination preflight"
)]
#[expect(
    clippy::too_many_lines,
    reason = "TOCTOU regular-file copy pipeline keeping source fd ownership, ACL capture, EEXIST recovery, payload copy, and metadata finalization linear"
)]
async fn copy_current_regular(
    prog_track: &'static progress::Progress,
    src_parent: &Arc<Dir>,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst_path: &std::path::Path,
    src_path: &std::path::Path,
    current: CurrentRegular,
    plan: FilePlan,
    settings: &Settings,
    preserve: &preserve::Settings,
    destination: &DestinationContext,
) -> Result<Summary, Error> {
    use crate::preserve::Metadata as _;
    let CurrentRegular {
        file: src_file,
        meta: src_meta,
    } = current;
    // `copy_summary` accumulates what has already happened to the destination, so every error
    // payload below reports the removals an overwrite performed.
    let mut copy_summary = Summary::default();
    // preflight, metadata planning, payload open, reserve, then mutate. the current source was
    // opened while the destination was still intact, and its metadata was re-planned if it differed
    // from the metadata-only snapshot. an overwrite that unlinked first would leave the user with
    // neither file whenever the source turned out to be unreadable or had changed kind: a copy that
    // could never have produced bytes must not destroy what it was going to replace.
    //
    // this is not cancellation safety and does not try to be. `create_file` waits on the ops-throttle
    // internally, so the removal below and the create after it are not one committed step:
    // cancellation (Ctrl-C, a `--fail-early` sibling abort) can land between them and leave the
    // destination absent, and `create_file` can itself fail with EMFILE/ENOSPC/EIO. rcp's copy
    // semantics are point-in-time and non-atomic (docs/remote_protocol.md) — an interrupted
    // `--overwrite` corrupting the files it was overwriting is accepted, and the data copy in the very
    // next step would leave a truncated destination anyway. Closing that gap means staging plus
    // rename, which costs performance rcp deliberately does not spend.
    //
    get_file_iops_tokens(settings.chunk_size, src_meta.size()).await;
    // read the source ACL from the SAME fd whose bytes are about to be copied (read-side fidelity,
    // docs/tocttou.md), and before the destination is touched — an unreadable source must not cost
    // the user the file being overwritten. Only when `acl` was requested: the probe is a syscall per
    // entry that `stat` cannot fold in, so an ordinary copy must not pay for it.
    let (src_file, src_acls) = if preserve.file.acl {
        let (src_file, acls) = safedir::read_acls_owned(src_file, src_parent.side(), false)
            .await
            .with_context(|| format!("failed reading ACLs from {src_path:?}"))
            .map_err(|err| Error::new(err, copy_summary))?;
        (src_file, Some(acls))
    } else {
        (src_file, None)
    };
    // the source fd is held and the throttle budget is reserved, so the destination can now be
    // replaced: the failure that would most often abandon this copy before any byte exists is behind
    // us. It is not the last one — `create_file` below has its own (EMFILE, ENOSPC, EIO) and waits on
    // the ops-throttle, so a cancellation can still land between the two; see the note above on why
    // rcp accepts that rather than staging and renaming. `execute_dst_plan` removes by name through
    // the pinned parent; a compatible replacement since planning may be removed, but the operation
    // cannot escape that directory.
    let combine_create_and_copy =
        settings.local_copy_handoff == LocalCopyHandoff::Fresh && matches!(&plan, FilePlan::Vacant);
    let payload_options = || CopyPayloadOptions {
        len: src_meta.size(),
        src_blocks: src_meta.blocks(),
        reflink: settings.reflink,
        sparse: settings.sparse,
        retention: settings.local_copy_buffer_retention_limit,
        cache_hints: settings.cache_hints.clone(),
    };
    #[cfg(test)]
    let data_gate_path = dst_path.to_path_buf();
    execute_dst_plan(
        prog_track,
        dst_parent,
        dst_name,
        dst_path,
        plan,
        settings,
        &mut copy_summary,
        destination,
    )
    .await?;
    // keep source opening, IOPS reservation, and ACL capture ahead of creation. Only the first
    // vacant-slot attempt combines creation and payload; conflict recovery keeps the source fd and
    // the existing single retry. The create probe/permit end before the cancellable payload claim.
    let started = if combine_create_and_copy {
        let payload_options = payload_options();
        #[cfg(test)]
        let data_gate_path = data_gate_path.clone();
        dst_parent
            .create_file_and_then(dst_name, move |destination| match destination {
                Ok(destination) => FileCopyStart::CreatedAndCopied(copy_file_payload(
                    &src_file,
                    destination,
                    payload_options,
                    #[cfg(test)]
                    &data_gate_path,
                )),
                Err(error) => FileCopyStart::CreateResult {
                    source: src_file,
                    destination: Err(error),
                },
            })
            .await
            .with_context(|| format!("failed creating or copying {dst_path:?}"))
            .map_err(|err| Error::new(err, copy_summary))?
    } else {
        FileCopyStart::CreateResult {
            source: src_file,
            destination: dst_parent.create_file(dst_name).await,
        }
    };
    let data_output = match started {
        FileCopyStart::CreatedAndCopied(output) => output,
        FileCopyStart::CreateResult {
            mut source,
            destination: created,
        } => {
            let dst_file = match created {
                Ok(dst_file) => dst_file,
                // the destination slot is occupied. `create_file`'s `O_EXCL` is the only way either route
                // finds out that a writer got here between our last look and now: on the known-fresh route
                // there was no earlier look at all (freshness is an optimization hint, not an enforceable
                // invariant — see `resolve_dst_dir` — so a concurrent writer can populate a directory we
                // just created), and on the other route the slot was planned but has been refilled since.
                // both cases are the same conflict, so resolve it here and honor --overwrite /
                // --ignore-existing rather than failing the copy on EEXIST. Planning and executing are
                // back-to-back here, unlike the route above: the source and the tokens are already held, so
                // there is nothing left that could abandon the copy after the removal.
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let preflight =
                        preflight_dst_file(prog_track, dst_parent, dst_name, dst_path, settings)
                            .await
                            // rebuild from `err.source`, never from a stringified error: the chain must survive.
                            .map_err(|err| Error::new(err.source, err.summary + copy_summary))?;
                    let plan = match preflight {
                        DestinationPreflight::Vacant => FilePlan::Vacant,
                        DestinationPreflight::Skip(summary) => {
                            return Ok(skip_summary(summary, &copy_summary));
                        }
                        DestinationPreflight::OverwriteCandidate(dst_handle) => {
                            match plan_overwrite_candidate(
                                prog_track,
                                &dst_handle,
                                &src_meta,
                                settings,
                            ) {
                                OverwriteCandidateDecision::Skip(summary) => {
                                    return Ok(skip_summary(summary, &copy_summary));
                                }
                                OverwriteCandidateDecision::CheckContent => {
                                    let dst_dev = dst_handle.dev();
                                    let dst_ino = dst_handle.ino();
                                    let removal_snapshot = dst_handle.into_removal_snapshot();
                                    match check_local_overwrite_content(
                                        prog_track,
                                        source,
                                        &src_meta,
                                        dst_parent,
                                        dst_name,
                                        dst_path,
                                        src_path,
                                        (dst_dev, dst_ino),
                                        settings,
                                    )
                                    .await
                                    .map_err(|err| {
                                        Error::new(err.source, err.summary + copy_summary)
                                    })? {
                                        LocalContentCheckOutcome::Unchanged => {
                                            return Ok(skip_summary(
                                                Summary {
                                                    files_unchanged: 1,
                                                    ..Default::default()
                                                },
                                                &copy_summary,
                                            ));
                                        }
                                        LocalContentCheckOutcome::Replace(rewound_source) => {
                                            source = rewound_source;
                                            FilePlan::Replace(removal_snapshot)
                                        }
                                    }
                                }
                                OverwriteCandidateDecision::Replace => {
                                    FilePlan::Replace(dst_handle.into_removal_snapshot())
                                }
                            }
                        }
                    };
                    execute_dst_plan(
                        prog_track,
                        dst_parent,
                        dst_name,
                        dst_path,
                        plan,
                        settings,
                        &mut copy_summary,
                        destination,
                    )
                    .await?;
                    // retry exactly once. the slot was cleared just above, so a second EEXIST means yet
                    // another writer refilled it — report that rather than looping, which against a live
                    // competing writer would never terminate.
                    dst_parent
                        .create_file(dst_name)
                        .await
                        .with_context(|| format!("failed creating {dst_path:?}"))
                        .map_err(|err| Error::new(err, copy_summary))?
                }
                Err(error) => {
                    return Err(Error::new(
                        anyhow::Error::new(error).context(format!("failed creating {dst_path:?}")),
                        copy_summary,
                    ));
                }
            };
            // payload latency is deliberately outside metadata congestion probes. The canonical
            // boundary retains descriptor admission through work and abandoned output destruction.
            let payload_options = payload_options();
            safedir::run_fd_admitted_blocking(move || {
                Ok(copy_file_payload(
                    &source,
                    dst_file,
                    payload_options,
                    #[cfg(test)]
                    &data_gate_path,
                ))
            })
            .await
            .with_context(|| format!("failed copying data to {dst_path:?}"))
            .map_err(|err| Error::new(err, copy_summary))?
        }
    };
    let FileDataOutput {
        result: copy_result,
        #[cfg(test)]
            gate_visit: _gate_visit,
    } = data_output;
    let (copied, dst_file) = copy_result
        .with_context(|| format!("failed copying data to {dst_path:?}"))
        .map_err(|err| Error::new(err, copy_summary))?;
    tracing::debug!("setting permissions");
    if let Err(err) = safedir::set_file_metadata_owned(
        preserve,
        &src_meta,
        src_acls.as_ref(),
        dst_file.into(),
        congestion::Side::Destination,
    )
    .await
    {
        if err.bytes_committed() {
            // bytes were written and closed cleanly; only metadata failed, so report the live
            // progress transfer while leaving copy_summary uncounted on error
            prog_track.files_copied.inc();
            prog_track.bytes_copied.add(copied);
        }
        return Err(Error::new(err.into_context_error(dst_path), copy_summary));
    }
    // account for the bytes ACTUALLY copied, not `len` (the size snapshotted at open): if the source
    // is concurrently truncated, `copy_file_data` returns the shorter real count, so using `len`
    // would over-report. `len` still drives the copy loop and the iops-token reservation above.
    prog_track.files_copied.inc();
    prog_track.bytes_copied.add(copied);
    // count the file as copied only after metadata and close(2) succeed (actual bytes, see above).
    copy_summary.bytes_copied += copied;
    copy_summary.files_copied += 1;
    Ok(copy_summary)
}

/// Create a symlink fd-relative and apply its metadata through the created link's own handle.
/// `--overwrite`/`--ignore-existing`/dry-run semantics mirror the path-based symlink handling.
#[expect(
    clippy::too_many_arguments,
    reason = "fd-relative symlink copy threads parent handles, paths, settings, and destination context"
)]
#[expect(
    clippy::too_many_lines,
    reason = "TOCTOU symlink copy and EEXIST overwrite recovery keeping pinned handle fidelity and metadata application linear"
)]
async fn copy_symlink_fd(
    prog_track: &'static progress::Progress,
    src_parent: &Arc<Dir>,
    dst_parent: Option<&Arc<Dir>>,
    dst_name: &OsStr,
    src_path: &std::path::Path,
    dst_path: &std::path::Path,
    src_handle: &Handle,
    settings: &Settings,
    preserve: &preserve::Settings,
    is_fresh: bool,
    destination: &DestinationContext,
) -> Result<Summary, Error> {
    // --ignore-existing in DRY-RUN: skip if the destination already exists (any type). A real copy
    // does NOT probe here, for the same reason [`copy_file_fd`] does not: `symlink_at` below fails
    // `EEXIST` on an occupied slot and its recovery branch already owns `--ignore-existing`, so an
    // fd-based probe here would be a redundant `child()` whose only distinct effect was to mistake
    // a lookup *failure* (EACCES, EMFILE, ESTALE) for a vacant slot.
    if dst_parent.is_none()
        && !is_fresh
        && settings.ignore_existing
        && dry_run_dst_exists(dst_path).await?
    {
        if let Some(mode) = settings.dry_run {
            match mode {
                DryRunMode::Brief => {}
                DryRunMode::All => println!("skip symlink {dst_path:?}"),
                DryRunMode::Explain => {
                    println!("skip symlink {dst_path:?} (destination exists)");
                }
            }
        }
        tracing::debug!("destination exists, skipping symlink (--ignore-existing)");
        prog_track.symlinks_unchanged.inc();
        return Ok(Summary {
            symlinks_unchanged: 1,
            ..Default::default()
        });
    }
    if settings.dry_run.is_some() {
        crate::dry_run::report_action("copy", src_path, Some(dst_path), "symlink");
        return Ok(Summary {
            symlinks_created: 1,
            ..Default::default()
        });
    }
    let dst_parent = dst_parent.expect("destination parent must be open for a real copy");
    // read the target AND metadata from the SAME pinned handle (one paired call), so a concurrent
    // same-name symlink swap can't pair one link's target with another link's owner/timestamps
    // (target/metadata fidelity, matching the regular-file path which takes both from one fd).
    let (target, src_meta) = src_handle
        .read_symlink(src_parent.side())
        .await
        .with_context(|| format!("failed reading symlink {src_path:?}"))
        .map_err(|err| Error::new(err, Summary::default()))?;
    // fast path: the destination slot is empty, create the link directly.
    match dst_parent.symlink_at(dst_name, &target).await {
        Ok(link_handle) => {
            safedir::set_symlink_metadata_fd(
                preserve,
                &src_meta,
                &link_handle,
                congestion::Side::Destination,
            )
            .await
            .with_context(|| format!("failed setting symlink metadata on {dst_path:?}"))
            .map_err(|err| Error::new(err, Summary::default()))?;
            prog_track.symlinks_created.inc();
            Ok(Summary {
                symlinks_created: 1,
                ..Default::default()
            })
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            if settings.ignore_existing {
                tracing::debug!("destination exists, skipping symlink (--ignore-existing)");
                prog_track.symlinks_unchanged.inc();
                return Ok(Summary {
                    symlinks_unchanged: 1,
                    ..Default::default()
                });
            }
            if !settings.overwrite {
                return Err(Error::new(
                    anyhow!("failed creating symlink {dst_path:?}"),
                    Summary::default(),
                ));
            }
            let dst_handle = dst_parent
                .child(dst_name)
                .await
                .with_context(|| format!("failed reading metadata from dst: {dst_path:?}"))
                .map_err(|err| Error::new(err, Summary::default()))?;
            if dst_handle.kind() == EntryKind::Symlink {
                let dst_link = dst_parent
                    .read_link_at(dst_name) // rcp-toctou-allow: destination symlink (overwrite compare), not a source payload
                    .await
                    .with_context(|| format!("failed reading dst symlink: {dst_path:?}"))
                    .map_err(|err| Error::new(err, Summary::default()))?;
                if dst_link == target {
                    tracing::debug!("'dst' is a symlink and points to the same location as 'src'");
                    if preserve.symlink.any()
                        && !filecmp::metadata_equal(
                            &settings.overwrite_compare,
                            &src_meta,
                            dst_handle.meta(),
                        )
                    {
                        tracing::debug!("'dst' metadata is different, updating");
                        safedir::set_symlink_metadata_fd(
                            preserve,
                            &src_meta,
                            &dst_handle,
                            congestion::Side::Destination,
                        )
                        .await
                        .with_context(|| format!("failed setting symlink metadata on {dst_path:?}"))
                        .map_err(|err| Error::new(err, Summary::default()))?;
                        prog_track.symlinks_removed.inc();
                        prog_track.symlinks_created.inc();
                        return Ok(Summary {
                            rm_summary: RmSummary {
                                symlinks_removed: 1,
                                ..Default::default()
                            },
                            symlinks_created: 1,
                            ..Default::default()
                        });
                    }
                    tracing::debug!("symlink already exists, skipping");
                    prog_track.symlinks_unchanged.inc();
                    return Ok(Summary {
                        symlinks_unchanged: 1,
                        ..Default::default()
                    });
                }
                tracing::debug!("'dst' is a symlink but points to a different path, updating");
            } else {
                tracing::info!("'dst' is not a symlink, updating");
            }
            // remove the conflicting destination entry, then create the link fresh.
            destination
                .check_leaf_replacement_parent(dst_parent, dst_path)
                .await
                .map_err(|error| Error::new(error.into(), Summary::default()))?;
            let rm_summary = remove_existing_guarded(
                prog_track,
                dst_parent,
                dst_name,
                dst_path,
                dst_handle.into_removal_snapshot(),
                settings,
                Some(destination.protection()),
            )
            .await?;
            let copy_summary = Summary {
                rm_summary,
                ..Default::default()
            };
            let link_handle = dst_parent
                .symlink_at(dst_name, &target)
                .await
                .with_context(|| format!("failed creating symlink {dst_path:?}"))
                .map_err(|err| Error::new(err, copy_summary))?;
            safedir::set_symlink_metadata_fd(
                preserve,
                &src_meta,
                &link_handle,
                congestion::Side::Destination,
            )
            .await
            .with_context(|| format!("failed setting symlink metadata on {dst_path:?}"))
            .map_err(|err| Error::new(err, copy_summary))?;
            prog_track.symlinks_created.inc();
            Ok(Summary {
                rm_summary,
                symlinks_created: 1,
                ..Default::default()
            })
        }
        Err(error) => Err(Error::new(
            anyhow::Error::new(error).context(format!("failed creating symlink {dst_path:?}")),
            Summary::default(),
        )),
    }
}

/// The current by-name regular source whose metadata and bytes come from one open descriptor.
struct CurrentRegular {
    file: std::fs::File,
    meta: FileMeta,
}

impl CurrentRegular {
    /// Opens the current final component and rejects a replacement of any non-regular type.
    async fn open(
        src_parent: &Dir,
        name: &OsStr,
        src_path: &std::path::Path,
    ) -> Result<Self, Error> {
        let (file, meta) = src_parent
            .open_file_read(name)
            .await
            .with_context(|| format!("failed opening src file {src_path:?} for reading"))
            .map_err(|err| Error::new(err, Summary::default()))?;
        Ok(Self { file, meta })
    }

    fn matches(&self, handle: &Handle) -> bool {
        self.meta.dev() == handle.dev() && self.meta.ino() == handle.ino()
    }
}

/// Source-independent decision made before reopening the current regular source.
#[derive(Debug)]
enum DestinationPreflight {
    /// Nothing occupies the destination slot.
    Vacant,
    /// Leave the destination alone without acquiring the current source.
    Skip(Summary),
    /// An existing entry may be compared with the current source and then replaced.
    OverwriteCandidate(Handle),
}

/// What to do about whatever occupies a destination file's slot — decided without touching it.
#[derive(Debug)]
enum FilePlan {
    /// Nothing is in the way. Create straight away.
    Vacant,
    /// An entry is in the way and `--overwrite` says to replace it. Once source-dependent planning
    /// completes, the lightweight snapshot keeps the planned kind and accounting size without
    /// holding the classification fd across the throttle wait. Removal is by name through the
    /// pinned parent, so retaining that fd could not bind the later mutation to the classified
    /// inode.
    Replace(RemovalSnapshot),
}

/// Metadata-dependent decision for an occupied overwrite candidate.
#[derive(Clone, Copy, Debug)]
enum OverwriteCandidateDecision {
    Skip(Summary),
    CheckContent,
    Replace,
}

/// Outcome of streaming byte-for-byte content verification for a local `--overwrite` candidate.
enum LocalContentCheckOutcome {
    /// Source and destination bytes match; destination stays untouched.
    Unchanged,
    /// Content differed (or destination could not be verified as matching); carries the open
    /// source descriptor rewound to offset 0 for the subsequent copy.
    Replace(std::fs::File),
}

/// Returns true when a failure opening an existing destination for content comparison means the
/// destination cannot be verified as an identical regular file and `--overwrite` should proceed
/// with replacing it (vanished, swapped to a non-regular entry, or mode `0000` unreadable).
fn dst_content_open_falls_back_to_replace(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::NotFound
        || err.kind() == std::io::ErrorKind::PermissionDenied
        || matches!(
            err.raw_os_error(),
            Some(libc::ELOOP | libc::EINVAL | libc::EISDIR | libc::ENXIO | libc::ENODEV)
        )
}

/// Compare an already-open source regular file against the current destination entry.
///
/// Close fd-bearing values on the admitted blocking pool so NFS/FUSE `close(2)` stays off async
/// worker threads.
async fn close_blocking<T: Send + 'static>(value: T) {
    let _ = safedir::run_fd_admitted_blocking(move || {
        drop(value);
        Ok(())
    })
    .await;
}

/// Short-circuits without reading bytes when both descriptors refer to the same `(dev, ino)` or
/// when the destination's opened metadata no longer matches `overwrite_compare`. On mismatch,
/// rewinds `src_file` to offset 0 on the blocking thread so the caller copies from the exact same
/// source descriptor (preserving read-side fidelity).
#[expect(
    clippy::too_many_arguments,
    reason = "local overwrite content check threads open source, destination parent, paths, and compare settings"
)]
async fn check_local_overwrite_content(
    prog_track: &'static progress::Progress,
    src_file: std::fs::File,
    src_meta: &FileMeta,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst_path: &std::path::Path,
    src_path: &std::path::Path,
    dst_identity: (u64, u64),
    settings: &Settings,
) -> Result<LocalContentCheckOutcome, Error> {
    use crate::preserve::Metadata as _;
    use std::io::{Seek, SeekFrom};
    // same-inode shortcut: point-in-time snapshot shows identical (dev, ino), so bytes are
    // trivially equal and leaving dst untouched avoids both reading and unlinking it.
    if (src_meta.dev(), src_meta.ino()) == dst_identity {
        close_blocking(src_file).await;
        tracing::debug!("source and destination share the same inode, skipping");
        prog_track.files_unchanged.inc();
        return Ok(LocalContentCheckOutcome::Unchanged);
    }
    let (mut dst_file, dst_open_meta) = match dst_parent.open_file_read(dst_name).await {
        Ok(pair) => pair,
        Err(err) if dst_content_open_falls_back_to_replace(&err) => {
            tracing::debug!(
                "destination {dst_path:?} unavailable for content compare ({err:#}), will replace"
            );
            return Ok(LocalContentCheckOutcome::Replace(src_file));
        }
        Err(err) => {
            close_blocking(src_file).await;
            return Err(Error::new(
                anyhow::Error::new(err).context(format!(
                    "failed opening destination {dst_path:?} for content comparison"
                )),
                Summary::default(),
            ));
        }
    };
    if (src_meta.dev(), src_meta.ino()) == (dst_open_meta.dev(), dst_open_meta.ino()) {
        close_blocking((dst_file, src_file)).await;
        tracing::debug!("source and destination share the same inode, skipping");
        prog_track.files_unchanged.inc();
        return Ok(LocalContentCheckOutcome::Unchanged);
    }
    match classify_overwrite_skip(
        &settings.overwrite_compare,
        settings.overwrite_filter,
        false,
        src_meta,
        Some(ExistingDst {
            meta: &dst_open_meta,
            is_file: true,
        }),
    ) {
        OverwriteSkipDecision::Skip => {
            close_blocking((dst_file, src_file)).await;
            tracing::debug!("destination matches after open, skipping");
            prog_track.files_unchanged.inc();
            return Ok(LocalContentCheckOutcome::Unchanged);
        }
        OverwriteSkipDecision::Transfer => {
            close_blocking(dst_file).await;
            // src_file has not been read, so its offset is still 0
            return Ok(LocalContentCheckOutcome::Replace(src_file));
        }
        OverwriteSkipDecision::CheckContent => {}
    }
    get_file_iops_tokens(settings.chunk_size, src_meta.size()).await;
    let result = safedir::run_fd_admitted_blocking(move || {
        let mut src_file = src_file;
        let equal = filecmp::files_content_equal_sync(&mut src_file, &mut dst_file);
        // close destination on the blocking thread before returning
        drop(dst_file);
        match equal {
            Ok(true) => {
                drop(src_file);
                Ok(None)
            }
            Ok(false) => {
                src_file.seek(SeekFrom::Start(0))?;
                Ok(Some(src_file))
            }
            Err(err) => {
                drop(src_file);
                Err(err)
            }
        }
    })
    .await
    .with_context(|| format!("failed comparing contents of {src_path:?} and {dst_path:?}"))
    .map_err(|err| Error::new(err, Summary::default()))?;
    match result {
        None => {
            tracing::debug!("file content is identical, skipping");
            prog_track.files_unchanged.inc();
            Ok(LocalContentCheckOutcome::Unchanged)
        }
        Some(src_file) => {
            tracing::info!("destination content differs, will replace existing entry");
            Ok(LocalContentCheckOutcome::Replace(src_file))
        }
    }
}

/// Merge a skipped plan's summary with removals the copy already performed, producing what the
/// caller returns.
///
/// Needed because a copy can plan the slot twice — once up front, then again after `create_file`
/// reports it refilled — and a removal performed before the first create must survive into the
/// totals rather than being dropped when the second plan decides to skip. Its progress counter has
/// already been incremented either way.
fn skip_summary(skip: Summary, copy_summary: &Summary) -> Summary {
    Summary {
        rm_summary: copy_summary.rm_summary + skip.rm_summary,
        ..skip
    }
}

/// Carry out the one mutating step a [`FilePlan`] can call for, folding its accounting into the
/// running copy summary so every later error payload reports the removal that already happened.
///
/// Split from [`preflight_dst_file`] and [`plan_overwrite_candidate`] deliberately: the caller
/// settles destination-only outcomes, opens the current source, and reserves throttle capacity
/// before actually unlinking. Separating these steps ensures a source-open failure leaves the
/// existing destination intact. The split buys nothing against *cancellation* — see
/// [`copy_file_fd`] for why rcp does not chase that.
#[expect(
    clippy::too_many_arguments,
    reason = "executes preflighted destination removal while accumulating partial summary counts"
)]
async fn execute_dst_plan(
    prog_track: &'static progress::Progress,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst_path: &std::path::Path,
    plan: FilePlan,
    settings: &Settings,
    copy_summary: &mut Summary,
    destination: &DestinationContext,
) -> Result<(), Error> {
    let dst_snapshot = match plan {
        FilePlan::Vacant => return Ok(()),
        FilePlan::Replace(dst_snapshot) => dst_snapshot,
    };
    destination
        .check_leaf_replacement_parent(dst_parent, dst_path)
        .await
        .map_err(|error| Error::new(error.into(), *copy_summary))?;
    match remove_existing_guarded(
        prog_track,
        dst_parent,
        dst_name,
        dst_path,
        dst_snapshot,
        settings,
        Some(destination.protection()),
    )
    .await
    {
        Ok(rm_summary) => {
            copy_summary.rm_summary = copy_summary.rm_summary + rm_summary;
            Ok(())
        }
        // rebuild from `err.source`, never from a stringified error: the chain must survive.
        Err(err) => Err(Error::new(err.source, err.summary + *copy_summary)),
    }
}

/// Resolve every destination-only outcome before reopening the current source.
///
/// An occupied slot either skips under `--ignore-existing`, fails without `--overwrite`, or becomes
/// an [`DestinationPreflight::OverwriteCandidate`] whose metadata-dependent comparison is deferred
/// to [`plan_overwrite_candidate`]. A vacant slot needs no source metadata either. This function
/// never mutates.
///
/// [`copy_file_fd`] calls this from both of its routes: up front when the destination is not
/// known-fresh, and again when the destination was believed fresh but `create_file` reported the
/// slot occupied anyway.
async fn preflight_dst_file(
    prog_track: &'static progress::Progress,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst_path: &std::path::Path,
    settings: &Settings,
) -> Result<DestinationPreflight, Error> {
    let dst_handle = match dst_parent.child(dst_name).await {
        Ok(dst_handle) => dst_handle,
        // `NotFound` is the ONE error that means "nothing occupies the slot". Every other failure
        // (EACCES on the parent, EMFILE, ESTALE, EIO) says we could not look — not that there is
        // nothing there — and must keep its context rather than be recast as a vacant slot. The
        // difference is user-visible in both directions: `--ignore-existing` would fail on a
        // create instead of skipping, and the `create_file` recovery route, which reaches this
        // function only because the slot is KNOWN occupied, would report a second bare `EEXIST`
        // naming neither the real errno nor the fact that the lookup itself failed.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(DestinationPreflight::Vacant);
        }
        Err(error) => {
            return Err(Error::new(
                anyhow::Error::new(error)
                    .context(format!("failed looking up destination {dst_path:?}")),
                Summary::default(),
            ));
        }
    };
    if settings.ignore_existing {
        tracing::debug!("destination exists, skipping (--ignore-existing)");
        prog_track.files_unchanged.inc();
        return Ok(DestinationPreflight::Skip(Summary {
            files_unchanged: 1,
            ..Default::default()
        }));
    }
    if !settings.overwrite {
        return Err(Error::new(
            anyhow!(
                "destination {dst_path:?} already exists, did you intend to specify --overwrite?"
            ),
            Summary::default(),
        ));
    }
    Ok(DestinationPreflight::OverwriteCandidate(dst_handle))
}

/// Inspect an overwrite candidate using a regular source's metadata without consuming the
/// destination handle. The caller can therefore repeat the decision if payload identity drifts.
fn plan_overwrite_candidate(
    prog_track: &'static progress::Progress,
    dst_handle: &Handle,
    src_meta: &FileMeta,
    settings: &Settings,
) -> OverwriteCandidateDecision {
    tracing::debug!("file exists, check if it's identical");
    match classify_overwrite_skip(
        &settings.overwrite_compare,
        settings.overwrite_filter,
        false,
        src_meta,
        Some(ExistingDst {
            meta: dst_handle.meta(),
            is_file: dst_handle.kind() == EntryKind::File,
        }),
    ) {
        OverwriteSkipDecision::Skip => {
            tracing::debug!("file is identical or filtered as newer, skipping");
            prog_track.files_unchanged.inc();
            OverwriteCandidateDecision::Skip(Summary {
                files_unchanged: 1,
                ..Default::default()
            })
        }
        OverwriteSkipDecision::CheckContent => OverwriteCandidateDecision::CheckContent,
        OverwriteSkipDecision::Transfer => {
            tracing::info!("destination differs, will replace existing entry");
            OverwriteCandidateDecision::Replace
        }
    }
}

/// An opened destination directory plus the bookkeeping the caller needs.
pub(crate) struct DirSlot {
    pub(crate) dir: Arc<Dir>,
    pub(crate) summary: Summary,
    pub(crate) is_fresh: bool,
    pub(crate) we_created: bool,
    /// What the lockdown must undo at finalize (the original owner and the original ACLs), `Some`
    /// iff this directory was LOCKED (strict operand resolution + a reused existing directory).
    /// `None` for a freshly created directory, which must never be restore-chowned and whose
    /// inherited ACLs were stripped outright by `make_dir` rather than snapshotted. Its presence is
    /// the "locked" marker.
    pub(crate) reused_lock: Option<safedir::ReusedDirLock>,
}

/// Outcome of resolving a destination directory.
pub(crate) enum DirResolution {
    /// Proceed into the directory.
    Proceed(DirSlot),
    /// Skip the whole subtree (e.g. `--ignore-existing` and a non-directory already exists).
    Skip(Summary),
}

/// Create the destination directory `name` under `dst_parent`, or reuse / replace an existing
/// entry per `--overwrite`/`--ignore-existing`. Returns an open [`Dir`] handle to it.
///
/// New directories are created at [`safedir::DST_DIR_CREATE_MODE`] (writable so children can be
/// populated) — the real source mode is applied later by [`CopyVisitor::dir_post`] after all
/// children are copied, matching the path-based behavior of creating a writable directory and
/// restricting it last.
#[expect(
    clippy::too_many_lines,
    reason = "TOCTOU destination directory creation, strict reuse lockdown, and overwrite replacement sharing overlap reservation commits"
)]
pub(crate) async fn resolve_dst_dir(
    prog_track: &'static progress::Progress,
    dst_parent: &Arc<Dir>,
    name: &OsStr,
    dst_path: &std::path::Path,
    settings: &Settings,
    reservation: &safedir::overlap::Reservation,
    protection: &Arc<crate::input_protection::InputProtection>,
) -> Result<DirResolution, Error> {
    let output = reservation.clone();
    let mutation = reservation.clone();
    match dst_parent
        .make_dir_checked(
            name,
            safedir::DST_DIR_CREATE_MODE,
            move |meta| output.output(meta),
            move || mutation.commit(),
        )
        .await
    {
        Ok(dir) => {
            // freshly created: children may assume the destination is empty (no conflict checks).
            prog_track.directories_created.inc();
            Ok(DirResolution::Proceed(DirSlot {
                dir: Arc::new(dir),
                summary: Summary {
                    directories_created: 1,
                    ..Default::default()
                },
                is_fresh: true,
                we_created: true,
                // fresh dirs are already created copier-owned at 0o700, and `make_dir` stripped any
                // ACL they inherited; nothing to restore.
                reused_lock: None,
            }))
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            // the destination slot is occupied — including when the caller believed the parent was
            // fresh: freshness is an optimization hint, not an enforceable invariant. a concurrent
            // writer (another source operand of this same invocation whose destination aliases ours,
            // a second process, or a destination filesystem that folds two source names onto one)
            // can populate a directory we just created. handle it exactly like any other pre-existing
            // entry.
            let dst_handle = dst_parent
                .child(name)
                .await
                .with_context(|| format!("failed reading metadata from dst: {dst_path:?}"))
                .map_err(|err| Error::new(err, Summary::default()))?;
            if dst_handle.kind() == EntryKind::Dir {
                // an existing directory: reuse it.
                //
                // In the default (non-strict) path we leave it exactly as-is and copy into it: its
                // permissions may stop us writing, but the alternative (opening it up while we copy)
                // isn't safe. Under strict operand resolution we instead LOCK IT DOWN — take it over
                // and restrict it to 0o700 for the copy's duration, restoring the original owner and
                // source mode at finalize (see `finalize_dir`) so the final state is unchanged.
                tracing::debug!("'dst' is a directory, reusing it");
                let (dir, meta) = dst_parent
                    .open_dir_with_meta(name)
                    .await
                    .with_context(|| format!("cannot open existing directory {dst_path:?}"))
                    .map_err(|err| Error::new(err, Summary::default()))?;
                reservation
                    .output(&meta)
                    .with_context(|| format!("cannot use destination directory {dst_path:?}"))
                    .map_err(|error| Error::new(error, Summary::default()))?;
                // strict-only lockdown: take over the reused directory and restrict it to 0o700 for
                // the copy's duration (no-op / None in the default path). A recheck or EPERM failure
                // surfaces as this directory's error, honoring --fail-early; `dir_pre` returning Err
                // skips descent, so no child is ever written into an unsecured directory.
                let mutation = reservation.clone();
                let reused_lock = safedir::lockdown_reused_dir_with(&dir, &dst_handle, move || {
                    mutation.commit();
                })
                .await
                .with_context(|| format!("cannot secure reused destination directory {dst_path:?}"))
                .map_err(|err| Error::new(err, Summary::default()))?;
                prog_track.directories_unchanged.inc();
                Ok(DirResolution::Proceed(DirSlot {
                    dir: Arc::new(dir),
                    summary: Summary {
                        directories_unchanged: 1,
                        ..Default::default()
                    },
                    // a directory we did NOT create is never fresh: its children must run their own
                    // existence checks.
                    is_fresh: false,
                    we_created: false,
                    reused_lock,
                }))
            } else if settings.ignore_existing {
                // a non-directory exists and --ignore-existing was set: skip the whole subtree.
                tracing::debug!(
                    "destination exists but is not a directory, skipping subtree (--ignore-existing)"
                );
                prog_track.directories_unchanged.inc();
                Ok(DirResolution::Skip(Summary {
                    directories_unchanged: 1,
                    ..Default::default()
                }))
            } else if settings.overwrite {
                // a non-directory exists and --overwrite was set: remove it and create the dir.
                tracing::info!("'dst' is not a directory, removing and creating a new one");
                // only a successful unlink commits history. its blocking job owns the reservation
                // until it finishes, including when the awaiting directory admission is cancelled
                let mutation = reservation.clone();
                let rm_summary = remove_existing_non_directory(
                    prog_track,
                    dst_parent,
                    name,
                    dst_path,
                    dst_handle.into_removal_snapshot(),
                    move || mutation.commit(),
                    Some(protection),
                )
                .await?;
                let output = reservation.clone();
                let mutation = reservation.clone();
                let dir = dst_parent
                    .make_dir_checked(
                        name,
                        safedir::DST_DIR_CREATE_MODE,
                        move |meta| output.output(meta),
                        move || mutation.commit(),
                    )
                    .await
                    .with_context(|| format!("cannot create directory {dst_path:?}"))
                    .map_err(|err| {
                        Error::new(
                            err,
                            Summary {
                                rm_summary,
                                ..Default::default()
                            },
                        )
                    })?;
                prog_track.directories_created.inc();
                Ok(DirResolution::Proceed(DirSlot {
                    dir: Arc::new(dir),
                    summary: Summary {
                        rm_summary,
                        directories_created: 1,
                        ..Default::default()
                    },
                    is_fresh: true,
                    we_created: true,
                    // freshly created after removing a non-dir: copier-owned at 0o700 with its
                    // inherited ACLs stripped by `make_dir`; nothing to restore.
                    reused_lock: None,
                }))
            } else {
                Err(Error::new(
                    anyhow!(
                        "destination {dst_path:?} already exists, did you intend to specify --overwrite?"
                    ),
                    Summary::default(),
                ))
            }
        }
        Err(error) => {
            let error =
                anyhow::Error::new(error).context(format!("cannot create directory {dst_path:?}"));
            tracing::error!("{:#}", &error);
            Err(Error::new(error, Summary::default()))
        }
    }
}

async fn remove_existing_non_directory(
    prog_track: &progress::Progress,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst_path: &std::path::Path,
    dst_snapshot: RemovalSnapshot,
    after_unlink: impl FnOnce() + Send + 'static,
    protection: Option<&Arc<crate::input_protection::InputProtection>>,
) -> Result<RmSummary, Error> {
    if let Some(protection) = protection {
        protection
            .check_child(dst_parent, dst_name, dst_path)
            .await
            .map_err(|error| Error::new(error.into(), Summary::default()))?;
    }
    let removed_size = dst_snapshot.size();
    // single-entry, fd-relative removal contained to dst_parent; never follows a symlink.
    dst_parent
        .unlink_at_with(dst_name, after_unlink)
        .await
        .with_context(|| format!("failed removing existing destination {dst_path:?}"))
        .map_err(|err| Error::new(err, Summary::default()))?;
    let is_symlink = dst_snapshot.kind() == EntryKind::Symlink;
    if is_symlink {
        prog_track.symlinks_removed.inc();
    } else {
        prog_track.files_removed.inc();
        prog_track.bytes_removed.add(removed_size);
    }
    Ok(RmSummary {
        // the summary must carry the same bytes the progress counter just took, or the
        // end-of-run totals and the error payloads disagree with the live display. a
        // symlink contributes none, matching `rm::rm_file`'s accounting.
        bytes_removed: if is_symlink { 0 } else { removed_size },
        files_removed: usize::from(!is_symlink),
        symlinks_removed: usize::from(is_symlink),
        ..Default::default()
    })
}

/// Remove an existing destination entry (file, symlink, directory, or special) so a fresh copy can
/// take its place. The returned summary is folded into the caller's copy summary.
///
/// # Removal contract
///
/// The caller retains the entry's planned kind and accounting size in `dst_snapshot`, then releases
/// its classification fd. Removal is by name through the held `dst_parent` fd:
///
/// - File / Symlink / Special → [`Dir::unlink_at`] (single entry, never follows a symlink).
/// - Empty directory → [`Dir::rmdir_at`].
/// - Non-empty directory → fd-relative recursive [`rm::rm_child`] on the held `dst_parent`
///   (`O_NOFOLLOW|O_DIRECTORY` descent), the same mechanism the remote destination uses.
///
/// Every removal is contained to `dst_parent`. A final-component replacement can make the
/// kind-directed syscall fail or make it remove a different entry currently occupying `dst_name`,
/// but it cannot redirect the operation outside the pinned parent. Re-opening and comparing the
/// planned inode would add an `openat` and `fstatat` without closing the remaining window between
/// comparison and mutation, and exact final-component identity is outside the overwrite guarantee.
/// Overwrite comparison/filter decisions and direct-leaf removal counters therefore describe the
/// planning snapshot; a compatible replacement is not re-evaluated before the by-name syscall.
///
/// # Errors
///
/// Returns [`Error`] containing any partial removal summary if unlinking `dst_name` or
/// recursively removing an existing destination directory fails.
pub async fn remove_existing(
    prog_track: impl Into<crate::ProgressRef>,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst_path: &std::path::Path,
    dst_snapshot: RemovalSnapshot,
    settings: &Settings,
) -> Result<RmSummary, Error> {
    remove_existing_guarded(
        prog_track.into(),
        dst_parent,
        dst_name,
        dst_path,
        dst_snapshot,
        settings,
        None,
    )
    .await
}

pub(crate) async fn remove_existing_guarded(
    prog_track: impl Into<crate::ProgressRef>,
    dst_parent: &Arc<Dir>,
    dst_name: &OsStr,
    dst_path: &std::path::Path,
    dst_snapshot: RemovalSnapshot,
    settings: &Settings,
    protection: Option<&Arc<crate::input_protection::InputProtection>>,
) -> Result<RmSummary, Error> {
    let prog_track = prog_track.into();
    if dst_snapshot.kind() == EntryKind::Dir
        && let Some(protection) = protection
    {
        // rmdir needs only parent permission; reuse planning's identity before this by-name action.
        // nonempty directories still receive a held classification check before chmod and descent
        protection
            .check_child(dst_parent, dst_name, dst_path)
            .await
            .and_then(|()| protection.check_directory_identity(dst_snapshot.identity(), dst_path))
            .map_err(|error| Error::new(error.into(), Summary::default()))?;
    }
    match dst_snapshot.kind() {
        EntryKind::File | EntryKind::Symlink | EntryKind::Special => {
            remove_existing_non_directory(
                &prog_track,
                dst_parent,
                dst_name,
                dst_path,
                dst_snapshot,
                || {},
                protection,
            )
            .await
        }
        EntryKind::Dir => {
            // try the fd-relative fast path first: an empty directory removes cleanly via rmdir_at.
            match dst_parent.rmdir_at(dst_name).await {
                Ok(()) => {
                    prog_track.directories_removed.inc();
                    Ok(RmSummary {
                        directories_removed: 1,
                        ..Default::default()
                    })
                }
                // POSIX permits either ENOTEMPTY or EEXIST for a non-empty directory.
                Err(error)
                    if matches!(error.raw_os_error(), Some(libc::ENOTEMPTY | libc::EEXIST)) =>
                {
                    // fd-relative recursive removal of the subtree on the held parent: descent uses
                    // O_NOFOLLOW, so a concurrent symlink swap cannot redirect it out of dst_parent.
                    // Mirrors the remote destination path.
                    rm::rm_child_admitted(
                        prog_track,
                        dst_parent,
                        dst_name,
                        dst_path,
                        &RmSettings {
                            fail_early: settings.fail_early,
                            filter: None,
                            dry_run: None,
                            time_filter: None,
                        },
                        EntryAdmission::RootOrDelegated,
                        protection.cloned(),
                    )
                    .await
                    .map_err(|err| {
                        Error::new(
                            err.source,
                            Summary {
                                rm_summary: err.summary,
                                ..Default::default()
                            },
                        )
                    })
                }
                Err(error) => Err(Error::new(
                    anyhow::Error::new(error)
                        .context(format!("failed removing existing directory {dst_path:?}")),
                    Summary::default(),
                )),
            }
        }
    }
}

#[cfg(test)]
mod copy_tests {
    use crate::copy_data;
    use crate::testutils;
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::fs::PermissionsExt;
    use tracing_test::traced_test;

    use super::*;

    static PROGRESS: std::sync::LazyLock<progress::Progress> =
        std::sync::LazyLock::new(progress::Progress::new);
    static NO_PRESERVE_SETTINGS: std::sync::LazyLock<preserve::Settings> =
        std::sync::LazyLock::new(preserve::preserve_none);
    static DO_PRESERVE_SETTINGS: std::sync::LazyLock<preserve::Settings> =
        std::sync::LazyLock::new(preserve::preserve_all);

    #[tokio::test]
    async fn admitted_copy_cleanup_uses_creation_parent() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let src = root.path().join("source");
        let dst = root.path().join("destination");
        let held = root.path().join("held-destination");
        std::fs::create_dir_all(src.join("child"))?;
        let mut config = crate::filegen::FileGenConfig::new(src.join("child"), vec![], 1, 8);
        config.leaf_files = true;
        crate::filegen::filegen(&PROGRESS, &config).await?;
        std::fs::create_dir(&dst)?;
        let src_parent = Arc::new(Dir::open_root_dir(&src, false, congestion::Side::Source).await?);
        let held_parent =
            Arc::new(Dir::open_root_dir(&dst, false, congestion::Side::Destination).await?);
        std::fs::rename(&dst, &held)?;
        std::fs::create_dir_all(dst.join("child"))?;
        let replacement_parent =
            Arc::new(Dir::open_root_dir(&dst, false, congestion::Side::Destination).await?);
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_include("*.selected")?;
        let mut settings = settings_with_delete(None);
        settings.filter = Some(filter);
        // the adapter's display-path parent may differ from its inherited admission authority
        let summary = copy_child(
            &PROGRESS,
            &src_parent,
            Some(&replacement_parent),
            OsStr::new("child"),
            &src.join("child"),
            &dst,
            std::path::Path::new("child"),
            &settings,
            &NO_PRESERVE_SETTINGS,
            false,
            DestinationContext::parent(Some(held_parent)),
            AdmittedEntry::new(src_parent.child(OsStr::new("child")).await?, None),
        )
        .await?;
        assert!(
            !held.join("child").exists(),
            "the created empty child must be removed"
        );
        assert!(
            dst.join("child").is_dir(),
            "the replacement parent must stay untouched"
        );
        assert_eq!(summary.directories_created, 0);
        assert_eq!(summary.files_skipped, 1);
        Ok(())
    }

    fn settings_with_delete(delete: Option<DeleteSettings>) -> Settings {
        Settings {
            reflink: copy_data::ReflinkMode::default(),
            sparse: copy_data::SparsePolicy::default(),
            local_copy_handoff: LocalCopyHandoff::default(),
            cache_hints: copy_data::CacheHints::default(),
            local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
            dereference: false,
            fail_early: false,
            overwrite: delete.is_some(), // --delete implies --overwrite
            overwrite_compare: filecmp::MetadataCmpSettings {
                size: true,
                mtime: true,
                ..Default::default()
            },
            overwrite_filter: None,
            ignore_existing: false,
            chunk_size: 0,
            skip_specials: false,
            remote_copy_buffer_size: 0,
            filter: None,
            dry_run: None,
            delete,
        }
    }

    #[tokio::test]
    async fn leaf_copy_state_does_not_inflate_directory_dispatch() -> anyhow::Result<()> {
        let root = testutils::create_temp_dir().await?;
        let name = OsStr::new("source-link");
        tokio::fs::symlink("target", root.join(name)).await?;
        let parent = Arc::new(Dir::open_root_dir(&root, false, congestion::Side::Source).await?);
        let leaf = AdmittedLeaf::try_new(parent.child(name).await?, None)
            .unwrap_or_else(|_| panic!("the fixture is a symlink"));
        let cx = EntryCx::root(parent, name.to_owned(), root.join(name), &PROGRESS);
        let dst = root.join("destination");
        let visitor = CopyVisitor {
            prog_track: &PROGRESS,
            destination: DestinationContext::new(&dst),
            dst_root: dst,
            settings: settings_with_delete(None),
            preserve: *NO_PRESERVE_SETTINGS,
            dst_parent: None,
            root_is_fresh: false,
        };
        let parent_ctx = visitor.root_dir_context();
        let visit = visitor.visit_leaf(&cx, &parent_ctx, leaf);
        let bytes = std::mem::size_of_val(&visit);
        drop(visit);
        tokio::fs::remove_dir_all(&root).await?;
        // the driver embeds this returned future, including when it dispatches a directory.
        // leave room for bookkeeping without reserving the whole leaf-copy state there.
        assert!(
            bytes < 1024,
            "leaf visitor embeds {bytes} bytes in the driver"
        );
        Ok(())
    }

    #[tokio::test]
    async fn pruning_state_does_not_inflate_directory_post_processing() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let name = OsStr::new("source");
        tokio::fs::create_dir(root.path().join(name)).await?;
        let parent =
            Arc::new(Dir::open_root_dir(root.path(), false, congestion::Side::Source).await?);
        let handle = parent.child(name).await?;
        let cx = EntryCx::root(parent, name.to_owned(), root.path().join(name), &PROGRESS);
        let dst = root.path().join("destination");
        let visitor = CopyVisitor {
            prog_track: &PROGRESS,
            destination: DestinationContext::new(&dst),
            dst_root: dst,
            settings: settings_with_delete(None),
            preserve: *NO_PRESERVE_SETTINGS,
            dst_parent: Some(Arc::new(
                Dir::open_root_dir(root.path(), false, congestion::Side::Destination).await?,
            )),
            root_is_fresh: false,
        };
        let parent_ctx = visitor.root_dir_context();
        let DirAction::Descend { state, .. } = visitor.dir_pre(&cx, &parent_ctx, &handle).await?
        else {
            panic!("the empty source directory must be traversed");
        };
        let post = visitor.dir_post(&cx, state, Ok(Default::default()));
        let bytes = std::mem::size_of_val(&post);
        let summary = post.await?;
        assert_eq!(summary.directories_created, 1);
        // every suspended directory dispatcher embeds this future, even without --delete.
        // leave bookkeeping headroom without reserving the whole pruning state there.
        assert!(
            bytes < 4096,
            "directory post-processing embeds {bytes} bytes"
        );
        Ok(())
    }

    #[tokio::test]
    async fn failed_overwrite_removal_releases_input_history() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let src = root.path().join("source");
        let next = root.path().join("next");
        let dst = root.path().join("occupied");
        for path in [&src, &next] {
            std::fs::create_dir(path)?;
            let mut config = crate::filegen::FileGenConfig::new(path.clone(), vec![], 1, 16);
            config.leaf_files = true;
            crate::filegen::filegen(&PROGRESS, &config).await?;
        }
        std::fs::write(&dst, b"keep")?;
        let mut settings = settings_with_delete(None);
        settings.overwrite = true;
        let session = CopySession::default();
        let task_session = session.clone();
        let task_src = src.clone();
        let task_dst = dst.clone();
        let task_settings = settings.clone();
        let mut gate = testutils::BlockingPathGate::install(dst.join(".rcp-unlink"));
        let task = tokio::spawn(async move {
            task_session
                .copy(
                    &PROGRESS,
                    &task_src,
                    &task_dst,
                    &task_settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                )
                .await
        });
        let timeout = std::time::Duration::from_secs(5);
        tokio::time::timeout(timeout, gate.wait_started()).await??;
        // a planned non-directory may become a directory; unlink must fail without recursing
        let retained = root.path().join("retained");
        std::fs::rename(&dst, &retained)?;
        std::fs::create_dir(&dst)?;
        std::fs::write(dst.join("sentinel"), b"retain directory")?;
        gate.release_all();
        let error = tokio::time::timeout(timeout, task).await??.unwrap_err();
        assert_eq!(gate.hit_count(), 1);
        assert_eq!(
            error
                .source
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .raw_os_error(),
            Some(libc::EISDIR)
        );
        assert_eq!(error.summary.rm_summary.files_removed, 0);
        assert_eq!(error.summary.rm_summary.symlinks_removed, 0);
        assert_eq!(error.summary.rm_summary.directories_removed, 0);
        assert_eq!(error.summary.rm_summary.bytes_removed, 0);
        assert_eq!(std::fs::read(&retained)?, b"keep");
        assert_eq!(std::fs::read(dst.join("sentinel"))?, b"retain directory");
        session
            .copy(
                &PROGRESS,
                &next,
                &src.join("out"),
                &settings,
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await
            .map_err(|error| error.source)?;
        assert_eq!(std::fs::metadata(src.join("out/file0"))?.len(), 16);
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_overwrite_removal_keeps_input_history_after_success() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let src = root.path().join("source");
        let dst = root.path().join("occupied");
        std::fs::create_dir(&src)?;
        std::fs::write(&dst, b"remove")?;
        let source_meta = std::fs::metadata(&src)?;
        let mut settings = settings_with_delete(None);
        settings.overwrite = true;
        let session = CopySession::default();
        let task_session = session.clone();
        let task_src = src.clone();
        let task_dst = dst.clone();
        let mut gate = testutils::BlockingPathGate::install(dst.join(".rcp-unlink"));
        let task = tokio::spawn(async move {
            task_session
                .copy(
                    &PROGRESS,
                    &task_src,
                    &task_dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                )
                .await
        });
        let timeout = std::time::Duration::from_secs(5);
        tokio::time::timeout(timeout, gate.wait_started()).await??;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let conflicts = || {
            session
                .overlap
                .reserve(
                    &[],
                    &safedir::overlap::Evidence::from([(source_meta.dev(), source_meta.ino())]),
                    Arc::new(safedir::overlap::Operand {
                        source: root.path().join("next"),
                        update: None,
                        destination: src.join("out"),
                        destination_ancestors: std::sync::OnceLock::new(),
                    }),
                )
                .is_err()
        };
        let retained_while_running = conflicts();
        gate.release_all();
        tokio::time::timeout(timeout, gate.wait_completed()).await??;
        assert!(
            retained_while_running,
            "started removal must retain its input"
        );
        assert!(
            !dst.exists(),
            "the started unlink must finish after cancellation"
        );
        assert!(
            conflicts(),
            "successful removal must commit its input history"
        );
        Ok(())
    }

    #[tokio::test]
    async fn ignored_non_directory_still_skips_when_source_acl_read_fails() -> anyhow::Result<()> {
        for use_link in [false, true] {
            let root = tempfile::tempdir()?;
            let src = root.path().join("source");
            let dst = root.path().join("destination");
            std::fs::create_dir(&src)?;
            std::fs::write(&dst, b"keep")?;
            let fault =
                testutils::BlockingPathGate::fail_once(src.join(".rcp-directory-acl"), libc::EIO);
            let mut settings = settings_with_delete(None);
            settings.ignore_existing = true;
            let preserve = preserve::preserve_all_with_acls();
            let summary = if use_link {
                crate::link::link(
                    &PROGRESS,
                    root.path(),
                    &src,
                    &dst,
                    &None,
                    &crate::link::Settings {
                        copy_settings: settings,
                        update_compare: filecmp::MetadataCmpSettings::default(),
                        update_exclusive: false,
                        filter: None,
                        dry_run: None,
                        preserve,
                    },
                    false,
                )
                .await
                .map_err(|error| error.source)?
                .copy_summary
            } else {
                copy(&PROGRESS, &src, &dst, &settings, &preserve, false)
                    .await
                    .map_err(|error| error.source)?
            };
            assert_eq!(
                fault.hit_count(),
                1,
                "fixture must reach the failing source ACL read"
            );
            assert_eq!(summary.directories_unchanged, 1);
            assert_eq!(std::fs::read(&dst)?, b"keep");
        }
        Ok(())
    }

    async fn root_acl_capture_after_ancestry(
        use_link: bool,
        with_update: bool,
    ) -> anyhow::Result<()> {
        use crate::testutils::acl::*;
        for (before, after) in [(0o2770, 0o750), (0o750, 0o700)] {
            let root = tempfile::tempdir()?;
            let root_path = root.path().canonicalize()?;
            let src = root_path.join("source");
            let update = root_path.join("update");
            let ancestor = root_path.join("ancestor");
            let dst = ancestor.join("parent/destination");
            for path in [&src, &update, &dst] {
                std::fs::create_dir_all(path)?;
            }
            std::fs::write(src.join("file"), b"source payload")?;
            std::fs::write(update.join("file"), b"update payload")?;
            let chosen = if with_update { &update } else { &src };
            let acl = encode_acl(&[
                (ACL_USER_OBJ, 7, ACL_UNDEFINED_ID),
                (ACL_USER, 0, nix::unistd::geteuid().as_raw()),
                (ACL_GROUP_OBJ, 0, ACL_UNDEFINED_ID),
                (ACL_MASK, 5, ACL_UNDEFINED_ID),
                (ACL_OTHER, 0, ACL_UNDEFINED_ID),
            ]);
            set_xattr_at(chosen, c"system.posix_acl_access", &acl);
            std::fs::set_permissions(chosen, std::fs::Permissions::from_mode(before))?;
            // ancestry opens this intermediate parent after sampling the input's initial metadata
            let mut gate = testutils::BlockingPathGate::install(&ancestor);
            let task_src = src.clone();
            let task_dst = dst.clone();
            let task_update = with_update.then_some(update.clone());
            let task = tokio::spawn(async move {
                let mut settings = settings_with_delete(None);
                settings.overwrite = true;
                let preserve = preserve::preserve_all_with_acls();
                if use_link {
                    crate::link::link(
                        &PROGRESS,
                        &root_path,
                        &task_src,
                        &task_dst,
                        &task_update,
                        &crate::link::Settings {
                            copy_settings: settings,
                            update_compare: filecmp::MetadataCmpSettings::default(),
                            update_exclusive: false,
                            filter: None,
                            dry_run: None,
                            preserve,
                        },
                        false,
                    )
                    .await
                    .map(|summary| summary.copy_summary)
                    .map_err(|error| error.source)
                } else {
                    copy(&PROGRESS, &task_src, &task_dst, &settings, &preserve, false)
                        .await
                        .map_err(|error| error.source)
                }
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.wait_started()).await??;
            std::fs::set_permissions(chosen, std::fs::Permissions::from_mode(after))?;
            let expected_acl = get_xattr_at(chosen, c"system.posix_acl_access");
            gate.release_all();
            task.await?.with_context(|| {
                format!(
                    "root mode {before:#o} -> {after:#o}, link={use_link}, update={with_update}"
                )
            })?;
            assert!(dst.join("file").is_file());
            assert_eq!(
                std::fs::metadata(&dst)?.permissions().mode() & 0o7777,
                after
            );
            assert_eq!(get_xattr_at(&dst, c"system.posix_acl_access"), expected_acl);
        }
        Ok(())
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn copy_root_acl_snapshot_refreshes_after_ancestry() -> anyhow::Result<()> {
        root_acl_capture_after_ancestry(false, false).await
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn link_root_acl_snapshot_refreshes_after_ancestry() -> anyhow::Result<()> {
        root_acl_capture_after_ancestry(true, false).await
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn link_update_root_acl_snapshot_refreshes_after_ancestry() -> anyhow::Result<()> {
        root_acl_capture_after_ancestry(true, true).await
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[test]
    fn strict_root_acl_snapshot_refreshes_after_ancestry() -> anyhow::Result<()> {
        const CHILD: &str = "RCP_TEST_STRICT_ROOT_ACL_SNAPSHOT";
        if std::env::var_os(CHILD).is_some() {
            // strict mode is process-global, so it must not leak into other libtest tests
            safedir::enable_strict_operand_resolution();
            return tokio::runtime::Runtime::new()?.block_on(async {
                for (use_link, with_update) in [(false, false), (true, false), (true, true)] {
                    root_acl_capture_after_ancestry(use_link, with_update).await?;
                }
                Ok(())
            });
        }
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "copy::copy_tests::strict_root_acl_snapshot_refreshes_after_ancestry",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed; 0 failed"),
            "strict root ACL test did not pass: {stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }

    fn delete_on() -> DeleteSettings {
        DeleteSettings {
            delete_excluded: false,
        }
    }

    /// Runs admission-sensitive work and proves its sole open-file permit is returned afterwards.
    fn run_with_open_file_cleanup<F>(
        admission: &testutils::AdmissionLimit,
        operation: F,
    ) -> impl std::future::Future<Output = Result<F::Output, anyhow::Error>>
    where
        F: std::future::Future,
    {
        let operation = Box::pin(operation);
        async move {
            let output = admission
                .run_with_timeout(std::time::Duration::from_secs(20), operation)
                .await
                .context("copy operation did not finish at an open-file limit of one")?;
            let returned = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(20),
                    throttle::open_file_permit(),
                )
                .await
                .context("copy operation did not return open-file capacity")?;
            drop(returned);
            Ok(output)
        }
    }

    // Regression: a source operand whose final component is `.`/`..` (e.g. `rcp tree/sub/.. dst`,
    // `rcp . dst`) must be copied, not rejected — `split_root_operand` canonicalizes it. Uses
    // `tree/sub/..` (== `tree`) rather than `.` to avoid touching the process-wide cwd.
    #[tokio::test]
    async fn copies_dot_dot_source_operand() -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let tree = tmp.join("tree");
        tokio::fs::create_dir(&tree).await?;
        tokio::fs::write(tree.join("a.txt"), "hello").await?;
        tokio::fs::create_dir(tree.join("sub")).await?;
        let src = tree.join("sub").join(".."); // == tree
        let dst = tmp.join("dst");
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(
            summary.files_copied, 1,
            "the dot-dot source's file must be copied"
        );
        assert_eq!(tokio::fs::read_to_string(dst.join("a.txt")).await?, "hello");
        assert!(
            dst.join("sub").is_dir(),
            "the dot-dot source's subdir must be copied"
        );
        Ok(())
    }

    #[tokio::test]
    async fn delegated_destination_paths_keep_original_root_and_logical_seed() -> anyhow::Result<()>
    {
        use std::os::unix::ffi::OsStrExt;
        let temp = testutils::create_temp_dir().await?;
        let parent = Arc::new(Dir::open_root_dir(&temp, false, congestion::Side::Source).await?);
        let visitor = CopyVisitor {
            prog_track: &PROGRESS,
            dst_root: PathBuf::from("destination//./renamed"),
            destination: DestinationContext::parent(None),
            settings: settings_with_delete(None),
            preserve: *NO_PRESERVE_SETTINGS,
            dst_parent: None,
            root_is_fresh: false,
        };
        for physical in ["source-root", "update-root"] {
            let cx = EntryCx::root(
                Arc::clone(&parent),
                OsStr::new(physical).to_owned(),
                PathBuf::from(physical),
                &PROGRESS,
            );
            assert_eq!(
                visitor.dst_path_for(&cx).as_os_str().as_bytes(),
                b"destination//./renamed"
            );
            assert_eq!(visitor.dst_name_for(&cx)?, OsStr::new("renamed"));
        }
        for (relative, name, expected) in [
            (
                b"cache\xfe".as_slice(),
                b"cache\xfe".as_slice(),
                b"destination//./renamed/cache\xfe".as_slice(),
            ),
            (
                b"cache\xfe/branch\xff",
                b"branch\xff",
                b"destination//./renamed/cache\xfe/branch\xff",
            ),
            (
                b"cache\xfe/branch\xff/leaf\xfd",
                b"leaf\xfd",
                b"destination//./renamed/cache\xfe/branch\xff/leaf\xfd",
            ),
        ] {
            let relative = std::path::Path::new(OsStr::from_bytes(relative));
            let name = OsStr::from_bytes(name);
            let cx = EntryCx::root(
                Arc::clone(&parent),
                name.to_owned(),
                PathBuf::from("update//./tree").join(relative),
                &PROGRESS,
            )
            .with_relative_path(relative.to_path_buf());
            assert_eq!(visitor.dst_path_for(&cx).as_os_str().as_bytes(), expected);
            assert_eq!(visitor.dst_name_for(&cx)?, name);
        }
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn delete_protects_skipped_special_name() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("src_dir");
        let dst = test_path.join("dst_dir");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::write(src.join("file.txt"), "hello").await?;
        // a special file in the source that --skip-specials will skip copying
        nix::unistd::mkfifo(
            &src.join("pipe"),
            nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
        )?;
        // pre-existing destination: a counterpart for the skipped special, plus a genuine extra
        tokio::fs::create_dir(&dst).await?;
        tokio::fs::write(dst.join("pipe"), "old").await?;
        tokio::fs::write(dst.join("stale.txt"), "junk").await?;

        let mut settings = settings_with_delete(Some(delete_on()));
        settings.skip_specials = true;
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings,
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;

        assert_eq!(summary.specials_skipped, 1);
        assert!(dst.join("file.txt").exists());
        assert!(
            dst.join("pipe").exists(),
            "a destination entry matching a skipped special must not be pruned (it has a source counterpart)"
        );
        assert!(!dst.join("stale.txt").exists()); // genuine extra removed
        Ok(())
    }

    // FIX A (PR #247 review): the operand's TRUSTED parent prefix must be resolved following
    // symlinks. `rcp file symlink_to_dir/out` copies into the REAL directory the symlinked parent
    // points at (the parent prefix is trusted up to and including the operand's container); it must
    // NOT fail closed with ELOOP/ENOTDIR. The hardening only applies strictly below the named root.
    #[tokio::test]
    #[traced_test]
    async fn copies_into_symlinked_destination_parent() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("src.txt");
        tokio::fs::write(&src, b"payload").await?;
        // a real destination directory and a symlink-to-dir parent prefix pointing at it.
        let real_dir = test_path.join("real_dst_dir");
        tokio::fs::create_dir(&real_dir).await?;
        let link_dir = test_path.join("link_dst_dir");
        tokio::fs::symlink(&real_dir, &link_dir).await?;
        // destination operand sits UNDER the symlinked (trusted) parent prefix.
        let dst = link_dir.join("out.txt");
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 1);
        // the file landed in the REAL directory (the symlinked parent was followed).
        let written = tokio::fs::read(real_dir.join("out.txt")).await?;
        assert_eq!(written, b"payload");
        Ok(())
    }

    // FIX A (PR #247 review): a symlinked SOURCE parent prefix is likewise followed —
    // `rcp symlinkdir/src dst` reads the file through the real directory.
    #[tokio::test]
    #[traced_test]
    async fn copies_from_symlinked_source_parent() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        // a real source directory containing the file, reached via a symlinked parent prefix.
        let real_src_dir = test_path.join("real_src_dir");
        tokio::fs::create_dir(&real_src_dir).await?;
        tokio::fs::write(real_src_dir.join("src.txt"), b"payload").await?;
        let link_src_dir = test_path.join("link_src_dir");
        tokio::fs::symlink(&real_src_dir, &link_src_dir).await?;
        let src = link_src_dir.join("src.txt");
        let dst = test_path.join("out.txt");
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 1);
        let written = tokio::fs::read(&dst).await?;
        assert_eq!(written, b"payload");
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn delete_removes_extraneous_destination_entries() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("foo");
        let dst = test_path.join("bar");
        // initial copy (no delete)
        copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        // introduce extraneous entries at the destination
        tokio::fs::write(dst.join("extraneous.txt"), b"junk").await?;
        tokio::fs::create_dir(dst.join("extra_dir")).await?;
        tokio::fs::write(dst.join("extra_dir").join("nested.txt"), b"junk").await?;
        // re-copy with --delete
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(Some(delete_on())),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.rm_summary.files_removed, 2); // extraneous.txt + extra_dir/nested.txt
        assert_eq!(summary.rm_summary.directories_removed, 1); // extra_dir
        assert!(!dst.join("extraneous.txt").exists());
        assert!(!dst.join("extra_dir").exists());
        testutils::check_dirs_identical(&src, &dst, testutils::FileEqualityCheck::Basic).await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn delete_prunes_extraneous_at_depth() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("foo");
        let dst = test_path.join("bar");
        copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        // foo/bar is a common subdirectory; place a stale file inside the dst copy of it
        let nested = dst.join("bar");
        assert!(
            nested.is_dir(),
            "expected common subdirectory bar/ to exist at destination"
        );
        tokio::fs::write(nested.join("stale_nested.txt"), b"junk").await?;
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(Some(delete_on())),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert!(
            !nested.join("stale_nested.txt").exists(),
            "stale entry inside a common subdirectory must be pruned"
        );
        assert!(summary.rm_summary.files_removed >= 1);
        testutils::check_dirs_identical(&src, &dst, testutils::FileEqualityCheck::Basic).await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn delete_removes_extraneous_symlink() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("foo");
        let dst = test_path.join("bar");
        copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        // an extraneous symlink at the destination root (no source counterpart)
        tokio::fs::symlink("/nonexistent/target", dst.join("stale_link")).await?;
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(Some(delete_on())),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert!(
            tokio::fs::symlink_metadata(dst.join("stale_link"))
                .await
                .is_err(),
            "extraneous symlink must be removed"
        );
        assert_eq!(summary.rm_summary.symlinks_removed, 1);
        Ok(())
    }

    #[tokio::test]
    async fn rejects_destination_inside_source_before_creating_it() -> anyhow::Result<()> {
        for preview in [false, true] {
            let root = tempfile::tempdir()?;
            let src = root.path().join("src");
            let dst = src.join("dst");
            tokio::fs::create_dir(&src).await?;
            let mut config = crate::filegen::FileGenConfig::new(&src, vec![], 1, 32);
            config.leaf_files = true;
            crate::filegen::filegen(&PROGRESS, &config).await?;
            let original = tokio::fs::read(src.join("file0")).await?;
            let mut filter = crate::filter::FilterSettings::new();
            // keep the old implementation finite without hiding the invalid destination
            filter.add_exclude("dst/")?;
            let mut settings = settings_with_delete(None);
            settings.filter = Some(filter);
            settings.dry_run = preview.then_some(crate::config::DryRunMode::Brief);
            let error = copy(
                &PROGRESS,
                &src,
                &dst,
                &settings,
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await
            .expect_err("a destination inside its source must be rejected");
            assert!(format!("{:#}", error.source).contains("overlap"));
            assert_eq!(error.summary.directories_created, 0);
            assert!(!dst.exists());
            assert_eq!(tokio::fs::read(src.join("file0")).await?, original);
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejects_overlapping_destination_without_changing_existing_contents()
    -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        for suffix in ["", "nested/dst"] {
            for preview in [false, true] {
                let root = tempfile::tempdir()?;
                let src = root.path().join("src");
                let physical_dst = src.join(suffix);
                tokio::fs::create_dir_all(&physical_dst).await?;
                let mut config = crate::filegen::FileGenConfig::new(&src, vec![], 1, 32);
                config.leaf_files = true;
                crate::filegen::filegen(&PROGRESS, &config).await?;
                let original = tokio::fs::read(src.join("file0")).await?;
                tokio::fs::write(physical_dst.join("sentinel"), b"keep").await?;
                tokio::fs::set_permissions(&physical_dst, std::fs::Permissions::from_mode(0o751))
                    .await?;
                // resolve the destination through a symlinked parent, not a lexical source prefix
                let alias = root.path().join("alias");
                tokio::fs::symlink(root.path(), &alias).await?;
                let dst = alias.join("src").join(suffix);
                let mut settings = settings_with_delete(Some(delete_on()));
                settings.dry_run = preview.then_some(crate::config::DryRunMode::Brief);
                let mut filter = crate::filter::FilterSettings::new();
                filter.add_exclude("nested/")?;
                settings.filter = Some(filter);
                let error = copy(
                    &PROGRESS,
                    &src,
                    &dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                )
                .await
                .expect_err("overlapping directories must be rejected");
                assert!(format!("{:#}", error.source).contains("overlap"));
                assert_eq!(error.summary.directories_created, 0);
                assert_eq!(tokio::fs::read(src.join("file0")).await?, original);
                assert_eq!(
                    tokio::fs::read(physical_dst.join("sentinel")).await?,
                    b"keep"
                );
                assert_eq!(
                    tokio::fs::metadata(&physical_dst)
                        .await?
                        .permissions()
                        .mode()
                        & 0o777,
                    0o751
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn delete_preserves_live_names_omitted_from_listing() -> anyhow::Result<()> {
        use std::os::unix::ffi::OsStrExt;
        for rename_source in [false, true] {
            let root = tempfile::tempdir()?;
            let src = root.path().join("src");
            let dst = root.path().join("dst");
            let held = root.path().join("held-source");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::create_dir(&dst).await?;
            let mut config = crate::filegen::FileGenConfig::new(&src, vec![], 1, 32);
            config.leaf_files = true;
            crate::filegen::filegen(&PROGRESS, &config).await?;
            let raw_name = std::ffi::OsStr::from_bytes(b"non-utf8-\xff");
            for name in [
                std::ffi::OsStr::new("file"),
                std::ffi::OsStr::new("dangling"),
                raw_name,
            ] {
                tokio::fs::write(dst.join(name), b"retained destination").await?;
            }
            tokio::fs::create_dir(dst.join("directory")).await?;
            tokio::fs::write(dst.join("directory/child"), b"retained child").await?;
            tokio::fs::write(dst.join("extra"), b"remove me").await?;
            let mut gate = testutils::BlockingPathGate::install(dst.join("file0"));
            let task_src = src.clone();
            let task_dst = dst.clone();
            let task = tokio::spawn(async move {
                copy(
                    &PROGRESS,
                    &task_src,
                    &task_dst,
                    &settings_with_delete(Some(delete_on())),
                    &NO_PRESERVE_SETTINGS,
                    false,
                )
                .await
            });
            let timeout = std::time::Duration::from_secs(20);
            let started = tokio::time::timeout(timeout, gate.wait_started()).await;
            // the real walker already collected its names before this payload worker started
            let mutation = async {
                let live_source = if rename_source {
                    tokio::fs::rename(&src, &held).await?;
                    tokio::fs::create_dir(&src).await?;
                    &held
                } else {
                    &src
                };
                tokio::fs::write(live_source.join("file"), b"new source").await?;
                tokio::fs::write(live_source.join(raw_name), b"new source").await?;
                tokio::fs::symlink("missing-target", live_source.join("dangling")).await?;
                tokio::fs::create_dir(live_source.join("directory")).await?;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            gate.release_all();
            let result = tokio::time::timeout(timeout, task).await;
            started??;
            mutation?;
            let summary = result???;
            for name in [
                std::ffi::OsStr::new("file"),
                std::ffi::OsStr::new("dangling"),
                raw_name,
            ] {
                assert!(
                    dst.join(name).exists(),
                    "pruned {name:?} despite its live source counterpart; renamed={rename_source}"
                );
                assert_eq!(
                    tokio::fs::read(dst.join(name)).await?,
                    b"retained destination",
                    "live source {name:?} was omitted from enumeration; renamed={rename_source}"
                );
            }
            assert_eq!(
                tokio::fs::read(dst.join("directory/child")).await?,
                b"retained child"
            );
            assert!(!dst.join("extra").exists());
            assert_eq!(summary.files_copied, 1);
            assert_eq!(summary.rm_summary.files_removed, 1);
            assert_eq!(summary.rm_summary.directories_removed, 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn delete_reports_source_lookup_errors_without_pruning() -> anyhow::Result<()> {
        if nix::unistd::geteuid().is_root() {
            eprintln!("skipping permission-denial case: root bypasses directory permissions");
            return Ok(());
        }
        for fail_early in [false, true] {
            let root = tempfile::tempdir()?;
            let src = root.path().join("src");
            let dst = root.path().join("dst");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::create_dir(&dst).await?;
            let mut config = crate::filegen::FileGenConfig::new(&src, vec![], 1, 32);
            config.leaf_files = true;
            crate::filegen::filegen(&PROGRESS, &config).await?;
            for name in ["first", "second"] {
                tokio::fs::write(dst.join(name), b"retain on lookup error").await?;
            }
            let mut gate = testutils::BlockingPathGate::install(dst.join("file0"));
            let task_src = src.clone();
            let task_dst = dst.clone();
            let task = tokio::spawn(async move {
                let mut settings = settings_with_delete(Some(delete_on()));
                settings.fail_early = fail_early;
                copy(
                    &PROGRESS,
                    &task_src,
                    &task_dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                )
                .await
            });
            let timeout = std::time::Duration::from_secs(20);
            let started = tokio::time::timeout(timeout, gate.wait_started()).await;
            let permissions =
                tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o600)).await;
            gate.release_all();
            let result = tokio::time::timeout(timeout, task).await;
            tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o700)).await?;
            started??;
            permissions?;
            let error =
                result??.expect_err("an unavailable source lookup cannot authorize pruning");
            assert_eq!(
                error
                    .source
                    .downcast_ref::<std::io::Error>()
                    .unwrap()
                    .raw_os_error(),
                Some(libc::EACCES)
            );
            assert_eq!(error.summary.rm_summary.files_removed, 0);
            for name in ["first", "second"] {
                assert_eq!(
                    tokio::fs::read(dst.join(name)).await?,
                    b"retain on lookup error"
                );
            }
        }
        Ok(())
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum PreviewOperation {
        Copy,
        Link,
        DelegatedCopy,
        Dereference,
    }

    async fn preview_retains_opened_destination_case(mode: PreviewOperation) -> anyhow::Result<()> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let update = root.join("update");
        let dst = root.join("destination");
        let held = root.join("held-destination");
        tokio::fs::create_dir(&src).await?;
        if mode == PreviewOperation::DelegatedCopy {
            tokio::fs::create_dir_all(update.join("a/b")).await?;
        } else if mode == PreviewOperation::Dereference {
            tokio::fs::create_dir_all(root.join("target/b")).await?;
            tokio::fs::symlink(root.join("target"), src.join("a")).await?;
        } else {
            tokio::fs::create_dir_all(src.join("a/b")).await?;
        }
        tokio::fs::create_dir_all(dst.join("a/b")).await?;
        tokio::fs::write(dst.join("a/b/original"), b"ORIGINAL").await?;
        tokio::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o751)).await?;
        let mut gate = testutils::BlockingPathGate::install(dst.clone());
        let mut settings = settings_with_delete(Some(delete_on()));
        settings.dry_run = Some(DryRunMode::Brief);
        settings.dereference = mode == PreviewOperation::Dereference;
        let task_root = root.to_path_buf();
        let task_dst = dst.clone();
        let task = tokio::spawn(async move {
            if mode == PreviewOperation::Link || mode == PreviewOperation::DelegatedCopy {
                crate::link::link(
                    &PROGRESS,
                    &task_root,
                    &src,
                    &task_dst,
                    &(mode == PreviewOperation::DelegatedCopy).then_some(update),
                    &crate::link::Settings {
                        copy_settings: settings.clone(),
                        update_compare: filecmp::MetadataCmpSettings::default(),
                        update_exclusive: false,
                        filter: None,
                        dry_run: settings.dry_run,
                        preserve: *NO_PRESERVE_SETTINGS,
                    },
                    false,
                )
                .await
                .map(|summary| summary.copy_summary)
                .map_err(|error| error.source)
            } else {
                copy(
                    &PROGRESS,
                    &src,
                    &task_dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                )
                .await
                .map_err(|error| error.source)
            }
        });
        let timeout = std::time::Duration::from_secs(20);
        let started = tokio::time::timeout(timeout, gate.wait_started()).await;
        let replacement = async {
            tokio::fs::rename(&dst, &held).await?;
            tokio::fs::create_dir_all(dst.join("a/b")).await?;
            tokio::fs::write(dst.join("a/b/replacement-1"), b"UNSELECTED").await?;
            tokio::fs::write(dst.join("a/b/replacement-2"), b"UNSELECTED").await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        gate.release_all();
        let result = tokio::time::timeout(timeout, task).await;
        started??;
        replacement?;
        let summary = result???;
        assert_eq!(
            summary.rm_summary.files_removed, 1,
            "preview must enumerate the original held tree"
        );
        assert_eq!(gate.hit_count(), 1, "the operand must only be opened once");
        assert_eq!(
            tokio::fs::read(held.join("a/b/original")).await?,
            b"ORIGINAL"
        );
        assert_eq!(tokio::fs::metadata(&held).await?.mode() & 0o777, 0o751);
        assert_eq!(
            tokio::fs::read(dst.join("a/b/replacement-1")).await?,
            b"UNSELECTED"
        );
        assert_eq!(
            tokio::fs::read(dst.join("a/b/replacement-2")).await?,
            b"UNSELECTED"
        );
        Ok(())
    }

    #[tokio::test]
    async fn copy_preview_retains_opened_destination_across_rename() -> anyhow::Result<()> {
        preview_retains_opened_destination_case(PreviewOperation::Copy).await
    }

    #[tokio::test]
    async fn link_preview_retains_opened_destination_across_rename() -> anyhow::Result<()> {
        preview_retains_opened_destination_case(PreviewOperation::Link).await
    }

    #[tokio::test]
    async fn delegated_preview_retains_opened_destination_across_rename() -> anyhow::Result<()> {
        preview_retains_opened_destination_case(PreviewOperation::DelegatedCopy).await
    }

    #[tokio::test]
    async fn dereferenced_preview_retains_opened_destination_across_rename() -> anyhow::Result<()> {
        preview_retains_opened_destination_case(PreviewOperation::Dereference).await
    }

    async fn dereferenced_copy_retains_destination_parent_case(
        prepared: bool,
    ) -> anyhow::Result<()> {
        for directory_target in [false, true] {
            let tmp = tempfile::tempdir()?;
            let root = tmp.path();
            let source = root.join("source");
            let target = source.join("target");
            let link = source.join("link");
            let destination_parent = root.join("destination-parent");
            let held = root.join("held-parent");
            let dst = destination_parent.join("output");
            tokio::fs::create_dir(&source).await?;
            tokio::fs::create_dir(&destination_parent).await?;
            if directory_target {
                tokio::fs::create_dir(&target).await?;
                tokio::fs::write(target.join("payload"), b"PAYLOAD").await?;
            } else {
                tokio::fs::write(&target, b"PAYLOAD").await?;
            }
            tokio::fs::symlink(&target, &link).await?;
            let src_parent =
                Arc::new(Dir::open_root_dir(&source, false, congestion::Side::Source).await?);
            let dst_parent = Arc::new(
                Dir::open_root_dir(&destination_parent, false, congestion::Side::Destination)
                    .await?,
            );
            let destination = if prepared {
                DestinationContext::parent(Some(Arc::clone(&dst_parent)))
            } else {
                DestinationContext::for_operand(&link, None, &dst)
            };
            let mut settings = settings_with_delete(None);
            settings.dereference = true;
            let visitor = CopyVisitor {
                prog_track: &PROGRESS,
                dst_root: dst.clone(),
                destination,
                settings,
                preserve: *NO_PRESERVE_SETTINGS,
                dst_parent: Some(dst_parent),
                root_is_fresh: false,
            };
            let parent_ctx = visitor.root_dir_context();
            let name = OsStr::new("link");
            let leaf = AdmittedLeaf::try_new(src_parent.child(name).await?, None)
                .unwrap_or_else(|_| panic!("the fixture is a symlink"));
            let cx = EntryCx::root(src_parent, name.to_owned(), link, &PROGRESS);
            // distinguish reuse of the held parent from reopening its display path.
            tokio::fs::rename(&destination_parent, &held).await?;
            tokio::fs::create_dir(&destination_parent).await?;
            tokio::fs::write(destination_parent.join("sentinel"), b"UNSELECTED").await?;
            let summary = visitor
                .visit_leaf(&cx, &parent_ctx, leaf)
                .await
                .map_err(|error| error.source)?;
            assert_eq!(summary.files_copied, 1);
            let copied = if directory_target {
                held.join("output/payload")
            } else {
                held.join("output")
            };
            assert!(
                copied.is_file(),
                "dereference must write through the retained parent"
            );
            assert_eq!(tokio::fs::read(copied).await?, b"PAYLOAD");
            assert!(
                !dst.exists(),
                "the replacement parent must remain untouched"
            );
            assert_eq!(
                tokio::fs::read(destination_parent.join("sentinel")).await?,
                b"UNSELECTED"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn dereferenced_copy_retains_bound_root_parent() -> anyhow::Result<()> {
        dereferenced_copy_retains_destination_parent_case(false).await
    }

    #[tokio::test]
    async fn dereferenced_copy_retains_prepared_parent() -> anyhow::Result<()> {
        dereferenced_copy_retains_destination_parent_case(true).await
    }

    async fn prune_error_preserves_partial_counts_and_finalization_case(
        use_link: bool,
    ) -> anyhow::Result<()> {
        if nix::unistd::geteuid().is_root() {
            eprintln!("skipping permission-denial case: root bypasses directory permissions");
            return Ok(());
        }
        for fail_early in [false, true] {
            let tmp = tempfile::tempdir()?;
            let root = tmp.path();
            let src = root.join("source");
            let dst = root.join("destination");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o751)).await?;
            for child in ["extra1", "extra2"] {
                tokio::fs::create_dir_all(dst.join(child)).await?;
                tokio::fs::write(dst.join(child).join("file"), b"abc").await?;
            }
            tokio::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o500)).await?;
            let mut settings = settings_with_delete(Some(delete_on()));
            settings.fail_early = fail_early;
            let mut preserve = *NO_PRESERVE_SETTINGS;
            preserve.dir.mode_mask = 0o777;
            let result = if use_link {
                crate::link::link(
                    &PROGRESS,
                    root,
                    &src,
                    &dst,
                    &None,
                    &crate::link::Settings {
                        copy_settings: settings.clone(),
                        update_compare: filecmp::MetadataCmpSettings::default(),
                        update_exclusive: false,
                        filter: None,
                        dry_run: None,
                        preserve,
                    },
                    false,
                )
                .await
                .map(|summary| summary.copy_summary)
                .map_err(|error| (error.source, error.summary.copy_summary))
            } else {
                copy(&PROGRESS, &src, &dst, &settings, &preserve, false)
                    .await
                    .map_err(|error| (error.source, error.summary))
            };
            let final_mode = tokio::fs::metadata(&dst).await?.permissions().mode() & 0o777;
            tokio::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o700)).await?;
            let (error, summary) =
                result.expect_err("parent permissions must prevent pruning directories");
            assert_eq!(
                error
                    .downcast_ref::<std::io::Error>()
                    .unwrap()
                    .raw_os_error(),
                Some(libc::EACCES)
            );
            let removed = if fail_early { 1 } else { 2 };
            assert_eq!(summary.rm_summary.files_removed, removed);
            assert_eq!(summary.rm_summary.bytes_removed, 3 * removed as u64);
            assert_eq!(summary.rm_summary.directories_removed, 0);
            assert_eq!(
                ["extra1", "extra2"]
                    .iter()
                    .filter(|child| dst.join(child).join("file").exists())
                    .count(),
                2 - removed,
            );
            assert_eq!(
                final_mode,
                if fail_early { 0o500 } else { 0o751 },
                "keep-going must finalize directory metadata after a prune failure"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn copy_prune_error_preserves_partial_counts_and_finalization() -> anyhow::Result<()> {
        prune_error_preserves_partial_counts_and_finalization_case(false).await
    }

    #[tokio::test]
    async fn link_prune_error_preserves_partial_counts_and_finalization() -> anyhow::Result<()> {
        prune_error_preserves_partial_counts_and_finalization_case(true).await
    }

    async fn preview_stops_at_unreadable_destination_case(use_link: bool) -> anyhow::Result<()> {
        for dry_run in [false, true] {
            let root = testutils::create_temp_dir().await?;
            let src = root.join("source");
            let dst = root.join("destination");
            for child in ["x", "y"] {
                tokio::fs::create_dir_all(src.join("blocked").join(child)).await?;
                tokio::fs::write(src.join("blocked").join(child).join("file"), b"BLOCKED").await?;
            }
            tokio::fs::write(src.join("sibling"), b"COPY").await?;
            tokio::fs::create_dir_all(dst.join("blocked")).await?;
            tokio::fs::write(dst.join("sentinel"), b"KEEP").await?;
            tokio::fs::set_permissions(dst.join("blocked"), std::fs::Permissions::from_mode(0o000))
                .await?;
            let mut settings = settings_with_delete(Some(delete_on()));
            settings.dry_run = dry_run.then_some(DryRunMode::Brief);
            let result = if use_link {
                crate::link::link(
                    &PROGRESS,
                    &root,
                    &src,
                    &dst,
                    &None,
                    &crate::link::Settings {
                        copy_settings: settings.clone(),
                        update_compare: filecmp::MetadataCmpSettings::default(),
                        update_exclusive: false,
                        filter: None,
                        dry_run: settings.dry_run,
                        preserve: *NO_PRESERVE_SETTINGS,
                    },
                    false,
                )
                .await
                .map(|summary| (summary.copy_summary, summary.hard_links_created))
                .map_err(|error| {
                    (
                        error.source,
                        error.summary.copy_summary,
                        error.summary.hard_links_created,
                    )
                })
            } else {
                copy(
                    &PROGRESS,
                    &src,
                    &dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                )
                .await
                .map(|summary| (summary, 0))
                .map_err(|error| (error.source, error.summary, 0))
            };
            tokio::fs::set_permissions(dst.join("blocked"), std::fs::Permissions::from_mode(0o700))
                .await?;
            let (error, summary, links) = result.expect_err("an unreadable destination must fail");
            assert_eq!(
                summary.files_copied + links,
                1,
                "only the accessible sibling may be reported"
            );
            assert_eq!(summary.directories_created, usize::from(dry_run));
            assert_eq!(
                summary.rm_summary.files_removed, 0,
                "a child error must prevent parent pruning"
            );
            assert_eq!(tokio::fs::read(dst.join("sentinel")).await?, b"KEEP");
            assert!(!dst.join("blocked/x").exists());
            assert!(!dst.join("blocked/y").exists());
            assert_eq!(dst.join("sibling").exists(), !dry_run);
            let message = format!("{error:#}");
            assert!(
                message.contains(&format!("{:?}", dst.join("blocked"))),
                "{message}"
            );
            assert!(
                !message.contains("blocked/x") && !message.contains("blocked/y"),
                "{message}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn copy_preview_stops_at_unreadable_destination_before_children() -> anyhow::Result<()> {
        preview_stops_at_unreadable_destination_case(false).await
    }

    #[tokio::test]
    async fn link_preview_stops_at_unreadable_destination_before_children() -> anyhow::Result<()> {
        preview_stops_at_unreadable_destination_case(true).await
    }

    #[tokio::test]
    async fn delete_scan_open_failure_prevents_dry_run_descent() -> anyhow::Result<()> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let sub = src.join("sub");
        let dst = root.join("destination");
        tokio::fs::create_dir_all(&sub).await?;
        tokio::fs::write(sub.join("a.txt"), b"excluded").await?;
        for fail_early in [false, true] {
            for through_parent in [false, true] {
                let mut settings = settings_with_delete(Some(delete_on()));
                settings.dry_run = Some(DryRunMode::Brief);
                settings.fail_early = fail_early;
                let mut filter = crate::filter::FilterSettings::new();
                filter.add_include("*.rs")?;
                settings.filter = Some(filter);
                // an invalid scan anchor fails with EINVAL regardless of process privileges
                let destination = DestinationContext::new(std::path::Path::new("/"));
                let visitor = Arc::new(CopyVisitor {
                    prog_track: &PROGRESS,
                    dst_root: dst.clone(),
                    destination,
                    settings,
                    preserve: *NO_PRESERVE_SETTINGS,
                    dst_parent: None,
                    root_is_fresh: false,
                });
                let entry = if through_parent { &src } else { &sub };
                let relative = entry.strip_prefix(&src)?;
                let cx = EntryCx::root(
                    Arc::new(
                        Dir::open_root_dir(
                            entry.parent().unwrap(),
                            false,
                            congestion::Side::Source,
                        )
                        .await?,
                    ),
                    entry.file_name().unwrap().to_owned(),
                    entry.clone(),
                    &PROGRESS,
                )
                .with_relative_path(relative.to_owned());
                let context = visitor.root_dir_context();
                let error = process_entry(visitor, cx, context, None).await.unwrap_err();
                assert_eq!(error.summary.directories_created, 0);
                assert_eq!(error.summary.files_skipped, 0);
                let message = format!("{:#}", error.source);
                assert!(message.contains("for preview"), "{message}");
                assert!(
                    message.contains(&format!(
                        "{:?}",
                        if through_parent {
                            dst.clone()
                        } else {
                            dst.join("sub")
                        }
                    )),
                    "{message}"
                );
                assert!(error.source.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.raw_os_error() == Some(libc::EINVAL))
                }));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn delete_prunes_with_a_collected_empty_keep_set() -> anyhow::Result<()> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let dst = root.join("destination");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&dst).await?;
        tokio::fs::write(dst.join("stale"), b"stale").await?;
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(Some(delete_on())),
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.rm_summary.files_removed, 1);
        assert!(
            tokio::fs::read_dir(&dst)
                .await?
                .next_entry()
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn delete_skips_pruning_when_copy_has_errors() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("foo");
        let dst = test_path.join("bar");
        // baseline copy establishes the destination
        copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        // an extraneous file that --delete would normally prune
        tokio::fs::write(dst.join("extraneous.txt"), b"junk").await?;
        // make a source sub-directory unreadable so traversal fails (fail_early is false).
        // a directory (not a file) is used because --overwrite with mtime-equal files skips
        // copying identical files; a directory's read_dir fails unconditionally when mode is 0o000.
        let unreadable = src.join("baz");
        let original = tokio::fs::metadata(&unreadable).await?.permissions();
        tokio::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).await?;

        let result = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(Some(delete_on())),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await;

        tokio::fs::set_permissions(&unreadable, original).await?;

        assert!(
            result.is_err(),
            "copy of the unreadable directory should fail"
        );
        assert!(
            dst.join("extraneous.txt").exists(),
            "pruning must be skipped when the copy reported errors"
        );
        assert!(logs_contain(
            "because entry processing failed or did not provide complete exact names"
        ));
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn check_basic_copy() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let summary = copy(
            &PROGRESS,
            &test_path.join("foo"),
            &test_path.join("bar"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 5);
        assert_eq!(summary.symlinks_created, 2);
        assert_eq!(summary.directories_created, 3);
        testutils::check_dirs_identical(
            &test_path.join("foo"),
            &test_path.join("bar"),
            testutils::FileEqualityCheck::Basic,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn no_read_permission() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let filepaths = vec![
            test_path.join("foo").join("0.txt"),
            test_path.join("foo").join("baz"),
        ];
        for fpath in &filepaths {
            // change file permissions to not readable
            tokio::fs::set_permissions(&fpath, std::fs::Permissions::from_mode(0o000)).await?;
        }
        match copy(
            &PROGRESS,
            &test_path.join("foo"),
            &test_path.join("bar"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await
        {
            Ok(_) => panic!("Expected the copy to error!"),
            Err(error) => {
                tracing::info!("{:#}", &error);
                // foo
                // |- 0.txt  // <- no read permission
                // |- bar
                //    |- 1.txt
                //    |- 2.txt
                //    |- 3.txt
                // |- baz   // <- no read permission
                //    |- 4.txt
                //    |- 5.txt -> ../bar/2.txt
                //    |- 6.txt -> (absolute path) .../foo/bar/3.txt
                assert_eq!(error.summary.files_copied, 3);
                assert_eq!(error.summary.symlinks_created, 0);
                assert_eq!(error.summary.directories_created, 2);
            }
        }
        // make source directory same as what we expect destination to be
        for fpath in &filepaths {
            tokio::fs::set_permissions(&fpath, std::fs::Permissions::from_mode(0o700)).await?;
            if tokio::fs::symlink_metadata(fpath).await?.is_file() {
                tokio::fs::remove_file(fpath).await?;
            } else {
                tokio::fs::remove_dir_all(fpath).await?;
            }
        }
        testutils::check_dirs_identical(
            &test_path.join("foo"),
            &test_path.join("bar"),
            testutils::FileEqualityCheck::Basic,
        )
        .await?;
        Ok(())
    }

    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot set special permission bits"
    )]
    #[tokio::test]
    #[traced_test]
    async fn check_default_mode() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        // set file to executable
        tokio::fs::set_permissions(
            tmp_dir.join("foo").join("0.txt"),
            std::fs::Permissions::from_mode(0o700),
        )
        .await?;
        // set file executable AND also set sticky bit, setuid and setgid
        let exec_sticky_file = tmp_dir.join("foo").join("bar").join("1.txt");
        tokio::fs::set_permissions(&exec_sticky_file, std::fs::Permissions::from_mode(0o3770))
            .await?;
        let test_path = tmp_dir.as_path();
        let summary = copy(
            &PROGRESS,
            &test_path.join("foo"),
            &test_path.join("bar"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 5);
        assert_eq!(summary.symlinks_created, 2);
        assert_eq!(summary.directories_created, 3);
        // clear the setuid, setgid and sticky bit for comparison
        tokio::fs::set_permissions(
            &exec_sticky_file,
            std::fs::Permissions::from_mode(
                std::fs::symlink_metadata(&exec_sticky_file)?
                    .permissions()
                    .mode()
                    & 0o0777,
            ),
        )
        .await?;
        testutils::check_dirs_identical(
            &test_path.join("foo"),
            &test_path.join("bar"),
            testutils::FileEqualityCheck::Basic,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn no_write_permission() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        // directory - readable and non-executable
        let non_exec_dir = test_path.join("foo").join("bogey");
        tokio::fs::create_dir(&non_exec_dir).await?;
        tokio::fs::set_permissions(&non_exec_dir, std::fs::Permissions::from_mode(0o400)).await?;
        // directory - readable and executable
        tokio::fs::set_permissions(
            &test_path.join("foo").join("baz"),
            std::fs::Permissions::from_mode(0o500),
        )
        .await?;
        // file
        tokio::fs::set_permissions(
            &test_path.join("foo").join("baz").join("4.txt"),
            std::fs::Permissions::from_mode(0o440),
        )
        .await?;
        let summary = copy(
            &PROGRESS,
            &test_path.join("foo"),
            &test_path.join("bar"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 5);
        assert_eq!(summary.symlinks_created, 2);
        assert_eq!(summary.directories_created, 4);
        testutils::check_dirs_identical(
            &test_path.join("foo"),
            &test_path.join("bar"),
            testutils::FileEqualityCheck::Basic,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn dereference() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        // make files pointed to by symlinks have different permissions than the symlink itself
        let src1 = &test_path.join("foo").join("bar").join("2.txt");
        let src2 = &test_path.join("foo").join("bar").join("3.txt");
        let test_mode = 0o440;
        for f in [src1, src2] {
            tokio::fs::set_permissions(f, std::fs::Permissions::from_mode(test_mode)).await?;
        }
        let summary = copy(
            &PROGRESS,
            &test_path.join("foo"),
            &test_path.join("bar"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: true, // <- important!
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 7);
        assert_eq!(summary.symlinks_created, 0);
        assert_eq!(summary.directories_created, 3);
        // ...
        // |- baz
        //    |- 4.txt
        //    |- 5.txt -> ../bar/2.txt
        //    |- 6.txt -> (absolute path) .../foo/bar/3.txt
        let dst1 = &test_path.join("bar").join("baz").join("5.txt");
        let dst2 = &test_path.join("bar").join("baz").join("6.txt");
        for f in [dst1, dst2] {
            let metadata = tokio::fs::symlink_metadata(f)
                .await
                .with_context(|| format!("failed reading metadata from {:?}", &f))?;
            assert!(metadata.is_file());
            // check that the permissions are the same as the source file modulo no sticky bit, setuid and setgid
            assert_eq!(metadata.permissions().mode() & 0o777, test_mode);
        }
        Ok(())
    }

    async fn cp_compare(
        cp_args: &[&str],
        rcp_settings: &Settings,
        preserve: bool,
    ) -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        // run a cp command to copy the files
        let cp_output = tokio::process::Command::new("cp")
            .args(cp_args)
            .arg(test_path.join("foo"))
            .arg(test_path.join("bar"))
            .output()
            .await?;
        assert!(cp_output.status.success());
        // now run rcp
        let summary = copy(
            &PROGRESS,
            &test_path.join("foo"),
            &test_path.join("baz"),
            rcp_settings,
            if preserve {
                &DO_PRESERVE_SETTINGS
            } else {
                &NO_PRESERVE_SETTINGS
            },
            false,
        )
        .await?;
        if rcp_settings.dereference {
            assert_eq!(summary.files_copied, 7);
            assert_eq!(summary.symlinks_created, 0);
        } else {
            assert_eq!(summary.files_copied, 5);
            assert_eq!(summary.symlinks_created, 2);
        }
        assert_eq!(summary.directories_created, 3);
        testutils::check_dirs_identical(
            &test_path.join("bar"),
            &test_path.join("baz"),
            if preserve {
                testutils::FileEqualityCheck::Timestamp
            } else {
                testutils::FileEqualityCheck::Basic
            },
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_compat() -> Result<(), anyhow::Error> {
        cp_compare(
            &["-r"],
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            false,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_compat_preserve() -> Result<(), anyhow::Error> {
        cp_compare(
            &["-r", "-p"],
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            true,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_compat_dereference() -> Result<(), anyhow::Error> {
        cp_compare(
            &["-r", "-L"],
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: true,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            false,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_compat_preserve_and_dereference() -> Result<(), anyhow::Error> {
        cp_compare(
            &["-r", "-p", "-L"],
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: true,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            true,
        )
        .await?;
        Ok(())
    }

    async fn setup_test_dir_and_copy() -> Result<testutils::TestDir, anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let summary = copy(
            &PROGRESS,
            &test_path.join("foo"),
            &test_path.join("bar"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 5);
        assert_eq!(summary.symlinks_created, 2);
        assert_eq!(summary.directories_created, 3);
        Ok(tmp_dir)
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_overwrite_basic() -> Result<(), anyhow::Error> {
        let tmp_dir = setup_test_dir_and_copy().await?;
        let output_path = &tmp_dir.join("bar");
        {
            // bar
            // |- 0.txt
            // |- bar  <---------------------------------------- REMOVE
            //    |- 1.txt  <----------------------------------- REMOVE
            //    |- 2.txt  <----------------------------------- REMOVE
            //    |- 3.txt  <----------------------------------- REMOVE
            // |- baz
            //    |- 4.txt
            //    |- 5.txt -> ../bar/2.txt <-------------------- REMOVE
            //    |- 6.txt -> (absolute path) .../foo/bar/3.txt
            let summary = rm::rm(
                &PROGRESS,
                &output_path.join("bar"),
                &RmSettings {
                    fail_early: false,
                    filter: None,
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?
                + rm::rm(
                    &PROGRESS,
                    &output_path.join("baz").join("5.txt"),
                    &RmSettings {
                        fail_early: false,
                        filter: None,
                        dry_run: None,
                        time_filter: None,
                    },
                )
                .await?;
            assert_eq!(summary.files_removed, 3);
            assert_eq!(summary.symlinks_removed, 1);
            assert_eq!(summary.directories_removed, 1);
        }
        let summary = copy(
            &PROGRESS,
            &tmp_dir.join("foo"),
            output_path,
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: true, // <- important!
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 3);
        assert_eq!(summary.symlinks_created, 1);
        assert_eq!(summary.directories_created, 1);
        testutils::check_dirs_identical(
            &tmp_dir.join("foo"),
            output_path,
            testutils::FileEqualityCheck::Timestamp,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_overwrite_dir_file() -> Result<(), anyhow::Error> {
        let tmp_dir = setup_test_dir_and_copy().await?;
        let output_path = &tmp_dir.join("bar");
        {
            // bar
            // |- 0.txt
            // |- bar
            //    |- 1.txt  <------------------------------------- REMOVE
            //    |- 2.txt
            //    |- 3.txt
            // |- baz  <------------------------------------------ REMOVE
            //    |- 4.txt  <------------------------------------- REMOVE
            //    |- 5.txt -> ../bar/2.txt <---------------------- REMOVE
            //    |- 6.txt -> (absolute path) .../foo/bar/3.txt <- REMOVE
            let summary = rm::rm(
                &PROGRESS,
                &output_path.join("bar").join("1.txt"),
                &RmSettings {
                    fail_early: false,
                    filter: None,
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?
                + rm::rm(
                    &PROGRESS,
                    &output_path.join("baz"),
                    &RmSettings {
                        fail_early: false,
                        filter: None,
                        dry_run: None,
                        time_filter: None,
                    },
                )
                .await?;
            assert_eq!(summary.files_removed, 2);
            assert_eq!(summary.symlinks_removed, 2);
            assert_eq!(summary.directories_removed, 1);
        }
        {
            // replace bar/1.txt file with a directory
            tokio::fs::create_dir(&output_path.join("bar").join("1.txt")).await?;
            // replace baz directory with a file
            tokio::fs::write(&output_path.join("baz"), "baz").await?;
        }
        let summary = copy(
            &PROGRESS,
            &tmp_dir.join("foo"),
            output_path,
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: true, // <- important!
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.rm_summary.files_removed, 1);
        assert_eq!(summary.rm_summary.symlinks_removed, 0);
        assert_eq!(summary.rm_summary.directories_removed, 1);
        assert_eq!(summary.files_copied, 2);
        assert_eq!(summary.symlinks_created, 2);
        assert_eq!(summary.directories_created, 1);
        testutils::check_dirs_identical(
            &tmp_dir.join("foo"),
            output_path,
            testutils::FileEqualityCheck::Timestamp,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_overwrite_symlink_file() -> Result<(), anyhow::Error> {
        let tmp_dir = setup_test_dir_and_copy().await?;
        let output_path = &tmp_dir.join("bar");
        {
            // bar
            // |- 0.txt
            // |- baz
            //    |- 4.txt  <------------------------------------- REMOVE
            //    |- 5.txt -> ../bar/2.txt <---------------------- REMOVE
            // ...
            let summary = rm::rm(
                &PROGRESS,
                &output_path.join("baz").join("4.txt"),
                &RmSettings {
                    fail_early: false,
                    filter: None,
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?
                + rm::rm(
                    &PROGRESS,
                    &output_path.join("baz").join("5.txt"),
                    &RmSettings {
                        fail_early: false,
                        filter: None,
                        dry_run: None,
                        time_filter: None,
                    },
                )
                .await?;
            assert_eq!(summary.files_removed, 1);
            assert_eq!(summary.symlinks_removed, 1);
            assert_eq!(summary.directories_removed, 0);
        }
        {
            // replace baz/4.txt file with a symlink
            tokio::fs::symlink("../0.txt", &output_path.join("baz").join("4.txt")).await?;
            // replace baz/5.txt symlink with a file
            tokio::fs::write(&output_path.join("baz").join("5.txt"), "baz").await?;
        }
        let summary = copy(
            &PROGRESS,
            &tmp_dir.join("foo"),
            output_path,
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: true, // <- important!
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.rm_summary.files_removed, 1);
        assert_eq!(summary.rm_summary.symlinks_removed, 1);
        assert_eq!(summary.rm_summary.directories_removed, 0);
        assert_eq!(summary.files_copied, 1);
        assert_eq!(summary.symlinks_created, 1);
        assert_eq!(summary.directories_created, 0);
        testutils::check_dirs_identical(
            &tmp_dir.join("foo"),
            output_path,
            testutils::FileEqualityCheck::Timestamp,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_overwrite_symlink_dir() -> Result<(), anyhow::Error> {
        let tmp_dir = setup_test_dir_and_copy().await?;
        let output_path = &tmp_dir.join("bar");
        {
            // bar
            // |- 0.txt
            // |- bar  <------------------------------------------ REMOVE
            //    |- 1.txt  <------------------------------------- REMOVE
            //    |- 2.txt  <------------------------------------- REMOVE
            //    |- 3.txt  <------------------------------------- REMOVE
            // |- baz
            //    |- 5.txt -> ../bar/2.txt <---------------------- REMOVE
            // ...
            let summary = rm::rm(
                &PROGRESS,
                &output_path.join("bar"),
                &RmSettings {
                    fail_early: false,
                    filter: None,
                    dry_run: None,
                    time_filter: None,
                },
            )
            .await?
                + rm::rm(
                    &PROGRESS,
                    &output_path.join("baz").join("5.txt"),
                    &RmSettings {
                        fail_early: false,
                        filter: None,
                        dry_run: None,
                        time_filter: None,
                    },
                )
                .await?;
            assert_eq!(summary.files_removed, 3);
            assert_eq!(summary.symlinks_removed, 1);
            assert_eq!(summary.directories_removed, 1);
        }
        {
            // replace bar directory with a symlink
            tokio::fs::symlink("0.txt", &output_path.join("bar")).await?;
            // replace baz/5.txt symlink with a directory
            tokio::fs::create_dir(&output_path.join("baz").join("5.txt")).await?;
        }
        let summary = copy(
            &PROGRESS,
            &tmp_dir.join("foo"),
            output_path,
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: true, // <- important!
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.rm_summary.files_removed, 0);
        assert_eq!(summary.rm_summary.symlinks_removed, 1);
        assert_eq!(summary.rm_summary.directories_removed, 1);
        assert_eq!(summary.files_copied, 3);
        assert_eq!(summary.symlinks_created, 1);
        assert_eq!(summary.directories_created, 1);
        assert_eq!(summary.files_unchanged, 2);
        assert_eq!(summary.symlinks_unchanged, 1);
        assert_eq!(summary.directories_unchanged, 2);
        testutils::check_dirs_identical(
            &tmp_dir.join("foo"),
            output_path,
            testutils::FileEqualityCheck::Timestamp,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_overwrite_error() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let summary = copy(
            &PROGRESS,
            &test_path.join("foo"),
            &test_path.join("bar"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &NO_PRESERVE_SETTINGS, // we want timestamps to differ!
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 5);
        assert_eq!(summary.symlinks_created, 2);
        assert_eq!(summary.directories_created, 3);
        let source_path = &test_path.join("foo");
        let output_path = &tmp_dir.join("bar");
        // unreadable
        tokio::fs::set_permissions(
            &source_path.join("bar"),
            std::fs::Permissions::from_mode(0o000),
        )
        .await?;
        tokio::fs::set_permissions(
            &source_path.join("baz").join("4.txt"),
            std::fs::Permissions::from_mode(0o000),
        )
        .await?;
        // bar
        // |- 0.txt
        // |- bar  <---------------------------------------- NON READABLE
        // |- baz
        //    |- 4.txt  <----------------------------------- NON READABLE
        //    |- 5.txt -> ../bar/2.txt
        //    |- 6.txt -> (absolute path) .../foo/bar/3.txt
        match copy(
            &PROGRESS,
            &tmp_dir.join("foo"),
            output_path,
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: true, // <- important!
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await
        {
            Ok(_) => panic!("Expected the copy to error!"),
            Err(error) => {
                tracing::info!("{:#}", &error);
                assert_eq!(error.summary.files_copied, 1);
                assert_eq!(error.summary.symlinks_created, 2);
                assert_eq!(error.summary.directories_created, 0);
                // one removal, not two: `foo/baz/4.txt` is unreadable, so its copy fails at the
                // source open before the destination is unlinked. `bar/baz/4.txt` survives a copy
                // that could never have replaced it, which is the failure-ordering invariant owned
                // by `plan_overwrite_candidate` and `execute_dst_plan`.
                assert_eq!(error.summary.rm_summary.files_removed, 1);
                assert!(
                    output_path.join("baz").join("4.txt").exists(),
                    "the destination of an unreadable source must not be removed"
                );
                assert_eq!(error.summary.rm_summary.symlinks_removed, 2);
                assert_eq!(error.summary.rm_summary.directories_removed, 0);
            }
        }
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_dereference_symlink_chain() -> Result<(), anyhow::Error> {
        // Create a fresh temporary directory to avoid conflicts
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        // Create a chain of symlinks: foo -> bar -> baz (actual file)
        let baz_file = test_path.join("baz_file.txt");
        tokio::fs::write(&baz_file, "final content").await?;
        let bar_link = test_path.join("bar_link");
        let foo_link = test_path.join("foo_link");
        // Create chain: foo_link -> bar_link -> baz_file.txt
        tokio::fs::symlink(&baz_file, &bar_link).await?;
        tokio::fs::symlink(&bar_link, &foo_link).await?;
        // Create source directory with the symlink chain
        let src_dir = test_path.join("src_chain");
        tokio::fs::create_dir(&src_dir).await?;
        // Copy the chain into the source directory
        tokio::fs::symlink("../foo_link", &src_dir.join("foo")).await?;
        tokio::fs::symlink("../bar_link", &src_dir.join("bar")).await?;
        tokio::fs::symlink("../baz_file.txt", &src_dir.join("baz")).await?;
        // Test with dereference - should copy 3 files with same content
        let summary = copy(
            &PROGRESS,
            &src_dir,
            &test_path.join("dst_with_deref"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: true, // <- important!
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 3); // foo, bar, baz all copied as files
        assert_eq!(summary.symlinks_created, 0); // dereference is set
        assert_eq!(summary.directories_created, 1);
        let dst_dir = test_path.join("dst_with_deref");
        // Verify all three are now regular files with the same content
        for name in ["foo", "bar", "baz"] {
            let content = tokio::fs::read_to_string(dst_dir.join(name)).await?;
            assert_eq!(content, "final content");
            assert!(dst_dir.join(name).is_file());
            assert!(!dst_dir.join(name).is_symlink());
        }
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_dereference_symlink_to_directory() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        // Create a directory with specific permissions and content
        let target_dir = test_path.join("target_dir");
        tokio::fs::create_dir(&target_dir).await?;
        tokio::fs::set_permissions(&target_dir, std::fs::Permissions::from_mode(0o755)).await?;
        // Add some files to the directory
        tokio::fs::write(target_dir.join("file1.txt"), "content1").await?;
        tokio::fs::write(target_dir.join("file2.txt"), "content2").await?;
        tokio::fs::set_permissions(
            &target_dir.join("file1.txt"),
            std::fs::Permissions::from_mode(0o644),
        )
        .await?;
        tokio::fs::set_permissions(
            &target_dir.join("file2.txt"),
            std::fs::Permissions::from_mode(0o600),
        )
        .await?;
        // Create a symlink pointing to the directory
        let dir_symlink = test_path.join("dir_symlink");
        tokio::fs::symlink(&target_dir, &dir_symlink).await?;
        // Test copying the symlink with dereference - should copy as a directory
        let summary = copy(
            &PROGRESS,
            &dir_symlink,
            &test_path.join("copied_dir"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: true, // <- important!
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 2); // file1.txt, file2.txt
        assert_eq!(summary.symlinks_created, 0); // dereference is set
        assert_eq!(summary.directories_created, 1); // copied_dir
        let copied_dir = test_path.join("copied_dir");
        // Verify the directory and its contents were copied
        assert!(copied_dir.is_dir());
        assert!(!copied_dir.is_symlink()); // Should be a real directory, not a symlink
        // Verify files were copied with correct content
        let file1_content = tokio::fs::read_to_string(copied_dir.join("file1.txt")).await?;
        let file2_content = tokio::fs::read_to_string(copied_dir.join("file2.txt")).await?;
        assert_eq!(file1_content, "content1");
        assert_eq!(file2_content, "content2");
        // Verify permissions were preserved
        let copied_dir_metadata = tokio::fs::metadata(&copied_dir).await?;
        let file1_metadata = tokio::fs::metadata(copied_dir.join("file1.txt")).await?;
        let file2_metadata = tokio::fs::metadata(copied_dir.join("file2.txt")).await?;
        assert_eq!(copied_dir_metadata.permissions().mode() & 0o777, 0o755);
        assert_eq!(file1_metadata.permissions().mode() & 0o777, 0o644);
        assert_eq!(file2_metadata.permissions().mode() & 0o777, 0o600);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_dereference_permissions_preserved() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        // Create files with specific permissions
        let file1 = test_path.join("file1.txt");
        let file2 = test_path.join("file2.txt");
        tokio::fs::write(&file1, "content1").await?;
        tokio::fs::write(&file2, "content2").await?;
        tokio::fs::set_permissions(&file1, std::fs::Permissions::from_mode(0o755)).await?;
        tokio::fs::set_permissions(&file2, std::fs::Permissions::from_mode(0o640)).await?;
        // Create symlinks pointing to these files
        let symlink1 = test_path.join("symlink1");
        let symlink2 = test_path.join("symlink2");
        tokio::fs::symlink(&file1, &symlink1).await?;
        tokio::fs::symlink(&file2, &symlink2).await?;
        // Test copying symlinks with dereference and preserve
        let summary1 = copy(
            &PROGRESS,
            &symlink1,
            &test_path.join("copied_file1.txt"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: true, // <- important!
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings::default(),
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS, // <- important!
            false,
        )
        .await?;
        let summary2 = copy(
            &PROGRESS,
            &symlink2,
            &test_path.join("copied_file2.txt"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: true,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings::default(),
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary1.files_copied, 1);
        assert_eq!(summary1.symlinks_created, 0);
        assert_eq!(summary2.files_copied, 1);
        assert_eq!(summary2.symlinks_created, 0);
        let copied1 = test_path.join("copied_file1.txt");
        let copied2 = test_path.join("copied_file2.txt");
        // Verify files are regular files, not symlinks
        assert!(copied1.is_file());
        assert!(!copied1.is_symlink());
        assert!(copied2.is_file());
        assert!(!copied2.is_symlink());
        // Verify content was copied correctly
        let content1 = tokio::fs::read_to_string(&copied1).await?;
        let content2 = tokio::fs::read_to_string(&copied2).await?;
        assert_eq!(content1, "content1");
        assert_eq!(content2, "content2");
        // Verify permissions from the target files were preserved (not symlink permissions)
        let copied1_metadata = tokio::fs::metadata(&copied1).await?;
        let copied2_metadata = tokio::fs::metadata(&copied2).await?;
        assert_eq!(copied1_metadata.permissions().mode() & 0o777, 0o755);
        assert_eq!(copied2_metadata.permissions().mode() & 0o777, 0o640);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn test_cp_dereference_dir() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        // symlink bar to bar-link
        tokio::fs::symlink("bar", &tmp_dir.join("foo").join("bar-link")).await?;
        // symlink bar-link to bar-link-link
        tokio::fs::symlink("bar-link", &tmp_dir.join("foo").join("bar-link-link")).await?;
        let summary = copy(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: true, // <- important!
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 13); // 0.txt, 3x bar/(1.txt, 2.txt, 3.txt), baz/(4.txt, 5.txt, 6.txt)
        assert_eq!(summary.symlinks_created, 0); // dereference is set
        assert_eq!(summary.directories_created, 5);
        // check_dirs_identical doesn't handle dereference so let's do it manually
        tokio::process::Command::new("cp")
            .args(["-r", "-L"])
            .arg(tmp_dir.join("foo"))
            .arg(tmp_dir.join("bar-cp"))
            .output()
            .await?;
        testutils::check_dirs_identical(
            &tmp_dir.join("bar"),
            &tmp_dir.join("bar-cp"),
            testutils::FileEqualityCheck::Basic,
        )
        .await?;
        Ok(())
    }

    /// Tests to verify error messages include root causes for debugging
    mod error_message_tests {
        use super::*;

        /// Helper to extract full error message with chain
        fn get_full_error_message(error: &Error) -> String {
            format!("{:#}", error.source)
        }

        #[tokio::test]
        #[traced_test]
        async fn test_nonexistent_source_includes_root_cause() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::create_temp_dir().await?;

            let result = copy(
                &PROGRESS,
                &tmp_dir.join("does_not_exist.txt"),
                &tmp_dir.join("dest.txt"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await;

            assert!(result.is_err());
            let err_msg = get_full_error_message(&result.unwrap_err());

            assert!(
                err_msg.to_lowercase().contains("no such file")
                    || err_msg.to_lowercase().contains("not found")
                    || err_msg.contains("ENOENT"),
                "Error message must include file not found text. Got: {err_msg}"
            );
            Ok(())
        }

        #[tokio::test]
        #[traced_test]
        async fn test_unreadable_directory_includes_root_cause() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::create_temp_dir().await?;
            let unreadable_dir = tmp_dir.join("unreadable_dir");
            tokio::fs::create_dir(&unreadable_dir).await?;
            tokio::fs::set_permissions(&unreadable_dir, std::fs::Permissions::from_mode(0o000))
                .await?;

            let result = copy(
                &PROGRESS,
                &unreadable_dir,
                &tmp_dir.join("dest"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: true,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await;

            assert!(result.is_err());
            let err_msg = get_full_error_message(&result.unwrap_err());

            assert!(
                err_msg.to_lowercase().contains("permission")
                    || err_msg.contains("EACCES")
                    || err_msg.contains("denied"),
                "Error message must include permission-related text. Got: {err_msg}"
            );

            // Clean up - restore permissions so cleanup can remove it
            tokio::fs::set_permissions(&unreadable_dir, std::fs::Permissions::from_mode(0o700))
                .await?;
            Ok(())
        }

        #[tokio::test]
        #[traced_test]
        async fn test_destination_permission_error_includes_root_cause() -> Result<(), anyhow::Error>
        {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            let readonly_parent = test_path.join("readonly_dest");
            tokio::fs::create_dir(&readonly_parent).await?;
            tokio::fs::set_permissions(&readonly_parent, std::fs::Permissions::from_mode(0o555))
                .await?;

            let result = copy(
                &PROGRESS,
                &test_path.join("foo"),
                &readonly_parent.join("copy"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: true,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await;

            // restore permissions so cleanup succeeds even when copy fails
            tokio::fs::set_permissions(&readonly_parent, std::fs::Permissions::from_mode(0o755))
                .await?;

            assert!(result.is_err(), "copy into read-only parent should fail");
            let err_msg = get_full_error_message(&result.unwrap_err());

            assert!(
                err_msg.to_lowercase().contains("permission denied") || err_msg.contains("EACCES"),
                "Error message must include permission denied text. Got: {err_msg}"
            );
            Ok(())
        }

        // Regression guard for the reused-directory lockdown: WITHOUT --require-toctou-safe the
        // reuse branch leaves a pre-existing destination directory exactly as-is, so copying into a
        // read-only reused directory still fails EACCES. The lockdown that makes such a directory
        // writable for the copy is strict-mode only (exercised in common/tests/strict_resolution.rs);
        // this pins that the default path is unchanged.
        #[tokio::test]
        #[traced_test]
        async fn default_reused_readonly_dir_still_fails_eacces() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            // reused destination directory: exists, owned by us, read-only
            let dst = test_path.join("dst");
            tokio::fs::create_dir(&dst).await?;
            tokio::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o500)).await?;
            let result = copy(
                &PROGRESS,
                &test_path.join("foo"),
                &dst,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: true,
                    overwrite: true,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await;
            // restore permissions so the tempdir cleanup can remove the directory
            tokio::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o700)).await?;
            assert!(
                result.is_err(),
                "copy into a read-only reused directory must fail without strict mode"
            );
            let err_msg = get_full_error_message(&result.unwrap_err());
            assert!(
                err_msg.to_lowercase().contains("permission denied") || err_msg.contains("EACCES"),
                "error must be a permission error. Got: {err_msg}"
            );
            Ok(())
        }
    }

    mod empty_dir_cleanup_tests {
        use super::*;
        use crate::filter::FilterSettings;
        use std::path::Path;
        #[test]
        fn test_check_empty_dir_cleanup_no_filter() {
            // when no filter, always keep
            assert_eq!(
                check_empty_dir_cleanup(None, true, false, Path::new("any"), false),
                EmptyDirAction::Keep
            );
        }
        #[test]
        fn test_check_empty_dir_cleanup_something_copied() {
            // when content was copied, keep
            let mut filter = crate::filter::FilterSettings::new();
            filter.add_include("*.txt").unwrap();
            assert_eq!(
                check_empty_dir_cleanup(Some(&filter), true, true, Path::new("any"), false),
                EmptyDirAction::Keep
            );
        }
        #[test]
        fn test_check_empty_dir_cleanup_not_created() {
            // when we didn't create the directory, keep
            let mut filter = FilterSettings::new();
            filter.add_include("*.txt").unwrap();
            assert_eq!(
                check_empty_dir_cleanup(Some(&filter), false, false, Path::new("any"), false),
                EmptyDirAction::Keep
            );
        }
        #[test]
        fn test_check_empty_dir_cleanup_directly_matched() {
            // when directory directly matches include pattern, keep
            let mut filter = FilterSettings::new();
            filter.add_include("target/").unwrap();
            assert_eq!(
                check_empty_dir_cleanup(Some(&filter), true, false, Path::new("target"), false),
                EmptyDirAction::Keep
            );
        }
        #[test]
        fn test_check_empty_dir_cleanup_traversed_only() {
            // when directory was only traversed, remove
            let mut filter = FilterSettings::new();
            filter.add_include("*.txt").unwrap();
            assert_eq!(
                check_empty_dir_cleanup(Some(&filter), true, false, Path::new("src"), false),
                EmptyDirAction::Remove
            );
        }
        #[test]
        fn test_check_empty_dir_cleanup_dry_run() {
            // in dry-run mode, skip instead of remove
            let mut filter = FilterSettings::new();
            filter.add_include("*.txt").unwrap();
            assert_eq!(
                check_empty_dir_cleanup(Some(&filter), true, false, Path::new("src"), true),
                EmptyDirAction::DryRunSkip
            );
        }
        #[test]
        fn test_check_empty_dir_cleanup_root_always_kept() {
            // root directory is never removed, even with filter and nothing copied
            let mut filter = FilterSettings::new();
            filter.add_include("*.txt").unwrap();
            assert_eq!(
                check_empty_dir_cleanup(Some(&filter), true, false, Path::new(""), false),
                EmptyDirAction::Keep
            );
        }
        #[test]
        fn test_check_empty_dir_cleanup_root_kept_in_dry_run() {
            // root directory is kept even in dry-run mode
            let mut filter = FilterSettings::new();
            filter.add_include("*.txt").unwrap();
            assert_eq!(
                check_empty_dir_cleanup(Some(&filter), true, false, Path::new(""), true),
                EmptyDirAction::Keep
            );
        }
    }

    /// Verify that directory metadata is applied even when child operations fail.
    ///
    /// This is a regression test for a bug where directory permissions were not preserved
    /// when copying with `fail_early=false` and some children failed to copy.
    #[tokio::test]
    #[traced_test]
    async fn test_directory_metadata_applied_on_child_error() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        // create source directory with specific permissions
        let src_dir = test_path.join("src");
        tokio::fs::create_dir(&src_dir).await?;
        tokio::fs::set_permissions(&src_dir, std::fs::Permissions::from_mode(0o750)).await?;
        // create a readable file and an unreadable file inside
        let readable_file = src_dir.join("readable.txt");
        tokio::fs::write(&readable_file, "content").await?;
        let unreadable_file = src_dir.join("unreadable.txt");
        tokio::fs::write(&unreadable_file, "secret").await?;
        tokio::fs::set_permissions(&unreadable_file, std::fs::Permissions::from_mode(0o000))
            .await?;
        let dst_dir = test_path.join("dst");
        // copy with fail_early=false and preserve=all
        let result = copy(
            &PROGRESS,
            &src_dir,
            &dst_dir,
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings::default(),
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await;
        // restore permissions so cleanup can succeed
        tokio::fs::set_permissions(&unreadable_file, std::fs::Permissions::from_mode(0o644))
            .await?;
        // verify the operation returned an error (unreadable file should fail)
        assert!(result.is_err(), "copy should fail due to unreadable file");
        let error = result.unwrap_err();
        // verify some files were copied (the readable one)
        assert_eq!(error.summary.files_copied, 1);
        assert_eq!(error.summary.directories_created, 1);
        // verify the destination directory exists and has the correct permissions
        let dst_metadata = tokio::fs::metadata(&dst_dir).await?;
        assert!(dst_metadata.is_dir());
        let actual_mode = dst_metadata.permissions().mode() & 0o7777;
        assert_eq!(
            actual_mode, 0o750,
            "directory should have preserved source permissions (0o750), got {actual_mode:o}"
        );
        Ok(())
    }

    /// A child copy failure inside a filter-traversal-only directory must surface as an overall
    /// error even though the now-empty directory is pruned (regression: the empty-dir cleanup path
    /// returned Ok and swallowed the collected child error, so a failed copy looked successful).
    #[tokio::test]
    #[traced_test]
    async fn pruned_empty_traversal_dir_still_surfaces_child_error() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        let src_dir = test_path.join("src");
        let sub = src_dir.join("sub");
        tokio::fs::create_dir_all(&sub).await?;
        // the only entry under `sub` is unreadable, so its copy fails and nothing lands in `sub`,
        // leaving it an empty traversal-only directory that the filter cleanup prunes.
        let unreadable = sub.join("file.txt");
        tokio::fs::write(&unreadable, "secret").await?;
        tokio::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).await?;
        let dst_dir = test_path.join("dst");
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_include("*.txt").unwrap();
        let result = copy(
            &PROGRESS,
            &src_dir,
            &dst_dir,
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings::default(),
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: Some(filter),
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await;
        // restore permissions so the temp dir can be cleaned up
        tokio::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o644)).await?;
        assert!(
            result.is_err(),
            "the failed child copy must surface even though the empty traversal dir was pruned"
        );
        // the empty traversal directory itself was still cleaned up (count adjustment preserved).
        assert!(
            !dst_dir.join("sub").exists(),
            "empty traversal directory should have been removed"
        );
        Ok(())
    }

    /// Verify that fail-early does not apply parent directory metadata after a child fails.
    #[tokio::test]
    #[traced_test]
    async fn test_fail_early_does_not_apply_parent_directory_metadata_after_child_error()
    -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        let src_dir = test_path.join("src");
        tokio::fs::create_dir(&src_dir).await?;
        tokio::fs::write(src_dir.join("readable.txt"), "content").await?;
        let unreadable_file = src_dir.join("unreadable.txt");
        tokio::fs::write(&unreadable_file, "secret").await?;
        tokio::fs::set_permissions(&unreadable_file, std::fs::Permissions::from_mode(0o000))
            .await?;
        let fixed_secs = 946_684_800;
        let fixed_nsec = 123_456_789;
        let fixed_time = nix::sys::time::TimeSpec::new(fixed_secs, fixed_nsec);
        nix::sys::stat::utimensat(
            nix::fcntl::AT_FDCWD,
            &src_dir,
            &fixed_time,
            &fixed_time,
            nix::sys::stat::UtimensatFlags::NoFollowSymlink,
        )?;
        let src_metadata = tokio::fs::metadata(&src_dir).await?;
        let dst_dir = test_path.join("dst");
        let result = copy(
            &PROGRESS,
            &src_dir,
            &dst_dir,
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: true,
                overwrite: false,
                overwrite_compare: filecmp::MetadataCmpSettings::default(),
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await;
        tokio::fs::set_permissions(&unreadable_file, std::fs::Permissions::from_mode(0o644))
            .await?;
        assert!(result.is_err(), "copy should fail due to unreadable file");
        let dst_metadata = tokio::fs::metadata(&dst_dir).await?;
        assert!(dst_metadata.is_dir());
        assert_ne!(
            (dst_metadata.mtime(), dst_metadata.mtime_nsec()),
            (src_metadata.mtime(), src_metadata.mtime_nsec()),
            "fail-early should return before applying preserved directory timestamps"
        );
        Ok(())
    }
    mod filter_tests {
        use super::*;
        use crate::filter::FilterSettings;
        /// Test that path-based patterns (with `/`) work correctly with nested paths.
        ///
        /// This test exposes the bug where only `entry_name` is passed to the filter
        /// instead of the relative path.
        #[tokio::test]
        #[traced_test]
        async fn test_path_pattern_matches_nested_files() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            // test directory structure from setup_test_dir:
            // foo/
            //   0.txt
            //   bar/
            //     1.txt
            //     2.txt
            //   baz/
            //     3.txt -> ../0.txt (symlink)
            //     4.txt
            //     5 -> ../bar (symlink)
            // create filter that should match bar/*.txt (files in bar directory)
            let mut filter = FilterSettings::new();
            filter.add_include("bar/*.txt").unwrap();
            let summary = copy(
                &PROGRESS,
                &test_path.join("foo"),
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // should only copy files matching bar/*.txt pattern
            // bar/1.txt, bar/2.txt, and bar/3.txt should be copied
            assert_eq!(
                summary.files_copied, 3,
                "should copy 3 files matching bar/*.txt"
            );
            // verify the right files exist
            assert!(
                test_path.join("dst/bar/1.txt").exists(),
                "bar/1.txt should be copied"
            );
            assert!(
                test_path.join("dst/bar/2.txt").exists(),
                "bar/2.txt should be copied"
            );
            assert!(
                test_path.join("dst/bar/3.txt").exists(),
                "bar/3.txt should be copied"
            );
            // verify files outside the pattern don't exist
            assert!(
                !test_path.join("dst/0.txt").exists(),
                "0.txt should not be copied"
            );
            Ok(())
        }
        #[tokio::test]
        async fn anchored_nested_include_preserves_selection_and_dry_run_counts()
        -> anyhow::Result<()> {
            let root = testutils::create_temp_dir().await?;
            let src = root.join("source");
            tokio::fs::create_dir_all(src.join("sub")).await?;
            tokio::fs::write(src.join("keep.txt"), b"root decoy").await?;
            tokio::fs::write(src.join("sub/keep.txt"), b"nested match").await?;
            tokio::fs::write(src.join("sub/drop.txt"), b"nested decoy").await?;
            let mut filter = FilterSettings::new();
            filter.add_include("/sub/keep.txt")?;
            for dry_run in [false, true] {
                let dst = root.join(if dry_run { "preview" } else { "destination" });
                let mut settings = settings_with_delete(None);
                settings.filter = Some(filter.clone());
                settings.dry_run = dry_run.then_some(DryRunMode::Brief);
                let summary = copy(
                    &PROGRESS,
                    &src,
                    &dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                )
                .await?;
                assert_eq!(summary.files_copied, 1);
                assert_eq!(summary.files_skipped, 2);
                assert_eq!(summary.directories_created, 2);
                if dry_run {
                    assert!(!dst.exists());
                } else {
                    assert_eq!(
                        tokio::fs::read(dst.join("sub/keep.txt")).await?,
                        b"nested match"
                    );
                    assert!(!dst.join("keep.txt").exists());
                    assert!(!dst.join("sub/drop.txt").exists());
                }
            }
            Ok(())
        }

        /// Test that anchored patterns (starting with /) match only at root.
        #[tokio::test]
        #[traced_test]
        async fn test_anchored_pattern_matches_only_at_root() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            // create filter that should match /bar/** (bar directory and all its contents)
            let mut filter = FilterSettings::new();
            filter.add_include("/bar/**").unwrap();
            let summary = copy(
                &PROGRESS,
                &test_path.join("foo"),
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // should only copy bar directory and its contents
            assert!(
                test_path.join("dst/bar").exists(),
                "bar directory should be copied"
            );
            assert!(
                !test_path.join("dst/baz").exists(),
                "baz directory should not be copied"
            );
            assert!(
                !test_path.join("dst/0.txt").exists(),
                "0.txt should not be copied"
            );
            // verify summary counts
            assert_eq!(
                summary.files_copied, 3,
                "should copy 3 files in bar (1.txt, 2.txt, 3.txt)"
            );
            assert_eq!(
                summary.directories_created, 2,
                "should create 2 directories (root dst + bar)"
            );
            // skipped: 0.txt (file) and baz (directory) - baz contents not counted since dir is skipped
            assert_eq!(summary.files_skipped, 1, "should skip 1 file (0.txt)");
            assert_eq!(
                summary.directories_skipped, 1,
                "should skip 1 directory (baz)"
            );
            Ok(())
        }
        /// Test that double-star patterns (**) match across directories.
        #[tokio::test]
        #[traced_test]
        async fn test_double_star_pattern_matches_nested() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            // create filter that should match all .txt files at any depth
            let mut filter = FilterSettings::new();
            filter.add_include("**/*.txt").unwrap();
            let summary = copy(
                &PROGRESS,
                &test_path.join("foo"),
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // should copy all .txt files: 0.txt, bar/1.txt, bar/2.txt, bar/3.txt, baz/4.txt
            assert_eq!(
                summary.files_copied, 5,
                "should copy all 5 .txt files with **/*.txt pattern"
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
            let result = copy(
                &PROGRESS,
                &test_path.join("foo/0.txt"), // single file source
                &test_path.join("dst.txt"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // the file should NOT be copied because it matches the exclude pattern
            assert_eq!(
                result.files_copied, 0,
                "file matching exclude pattern should not be copied"
            );
            assert!(
                !test_path.join("dst.txt").exists(),
                "excluded file should not exist at destination"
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
            let result = copy(
                &PROGRESS,
                &test_path.join("excluded_dir"),
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // directory should NOT be copied because it matches exclude pattern
            assert_eq!(
                result.directories_created, 0,
                "root directory matching exclude should not be created"
            );
            assert!(
                !test_path.join("dst").exists(),
                "excluded root directory should not exist at destination"
            );
            Ok(())
        }

        /// A root file admitted after the cheap filter cannot materialize an excluded replacement
        /// directory; the exact authoritative entry must make the final filter decision.
        #[tokio::test]
        #[traced_test]
        async fn root_file_swap_to_excluded_directory_is_rechecked_authoritatively()
        -> Result<(), anyhow::Error> {
            let root = testutils::create_temp_dir().await?;
            let src = root.join("source");
            let dst = root.join("destination");
            tokio::fs::write(&src, "INITIAL-FILE").await?;

            let mut filter = FilterSettings::new();
            filter.add_exclude("source/")?;
            assert!(matches!(
                filter.should_include_root_item(std::path::Path::new("source"), false),
                crate::filter::FilterResult::Included
            ));
            assert!(!matches!(
                filter.should_include_root_item(std::path::Path::new("source"), true),
                crate::filter::FilterResult::Included
            ));

            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let src_parent = Arc::new(
                Dir::open_parent_dir(&root, congestion::Side::Source)
                    .await?
                    .into_tree(),
            );
            let dst_parent = Arc::new(
                Dir::open_parent_dir(&root, congestion::Side::Destination)
                    .await?
                    .into_tree(),
            );

            // the cheap root check above saw a file. replace it before the admitted final check.
            tokio::fs::remove_file(&src).await?;
            tokio::fs::create_dir(&src).await?;
            tokio::fs::write(src.join("replacement.txt"), "EXCLUDED").await?;
            let permit = crate::walk::ensure_leaf_permit(PermitKind::OpenFile, None).await;
            let entry = crate::walk::classify_admitted_entry(
                &src_parent,
                std::ffi::OsStr::new("source"),
                permit,
            )
            .await?;
            assert_eq!(entry.kind(), EntryKind::Dir);

            let mut settings = settings_with_delete(None);
            settings.filter = Some(filter);
            let summary = run_with_open_file_cleanup(
                &admission,
                run_copy_root(
                    &PROGRESS,
                    &src_parent,
                    Some(dst_parent),
                    std::ffi::OsStr::new("source"),
                    &src,
                    &dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                    DestinationContext::new(&dst),
                    CopyEntryAdmission::Admitted(entry),
                ),
            )
            .await??;

            assert_eq!(summary.directories_skipped, 1);
            assert_eq!(summary.directories_created, 0);
            assert!(
                !dst.exists(),
                "an excluded replacement directory must not be materialized"
            );
            Ok(())
        }

        /// A nested reliable file hint may pass the cheap filter, but a replacement directory must
        /// be rechecked under admission and excluded before the exact entry reaches dispatch.
        #[tokio::test(flavor = "current_thread")]
        #[traced_test]
        async fn nested_file_swap_to_excluded_directory_is_rechecked_authoritatively()
        -> Result<(), anyhow::Error> {
            let root = testutils::create_temp_dir().await?;
            let src = root.join("source");
            let dst = root.join("destination");
            let node = src.join("node");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::write(&node, "INITIAL-FILE").await?;

            let mut filter = FilterSettings::new();
            filter.add_exclude("node/")?;
            assert!(matches!(
                filter.should_include(std::path::Path::new("node"), false),
                crate::filter::FilterResult::Included
            ));
            assert!(!matches!(
                filter.should_include(std::path::Path::new("node"), true),
                crate::filter::FilterResult::Included
            ));

            // inject the reliable file hint captured before this replacement, so the boundary is
            // deterministic without depending on a scheduler race or filesystem-specific d_type.
            tokio::fs::remove_file(&node).await?;
            tokio::fs::create_dir(&node).await?;
            tokio::fs::write(node.join("replacement.txt"), "EXCLUDED").await?;
            tokio::fs::create_dir(&dst).await?;
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let src_dir =
                Arc::new(Dir::open_root_dir(&src, false, congestion::Side::Source).await?);
            let dst_dir =
                Arc::new(Dir::open_root_dir(&dst, false, congestion::Side::Destination).await?);
            for delete in [None, Some(delete_on())] {
                let collect_names = delete.is_some();
                let visitor = Arc::new(CopyVisitor {
                    prog_track: &PROGRESS,
                    dst_root: dst.clone(),
                    destination: DestinationContext::new(&dst),
                    settings: {
                        let mut settings = settings_with_delete(delete);
                        settings.filter = Some(filter.clone());
                        settings
                    },
                    preserve: *NO_PRESERVE_SETTINGS,
                    dst_parent: None,
                    root_is_fresh: false,
                });
                let root_cx = EntryCx::root(
                    Arc::clone(&src_dir),
                    std::ffi::OsString::from("source"),
                    src.clone(),
                    &PROGRESS,
                );
                let child_ctx = CopyDirContext {
                    destination: DestinationContext::parent(None),
                    dst_dir: Some(Arc::clone(&dst_dir)),
                    is_fresh: true,
                };
                let (summary, processed) = run_with_open_file_cleanup(
                    &admission,
                    crate::task_scope::scope_tasks(crate::walk_driver::walk_dir_entries(
                        Arc::clone(&visitor),
                        Arc::clone(&src_dir),
                        &root_cx,
                        &child_ctx,
                        vec![(std::ffi::OsString::from("node"), Some(EntryKind::File))],
                    )),
                )
                .await?
                .map_err(|error| error.source)?;

                assert_eq!(summary.directories_skipped, 1);
                if collect_names {
                    assert!(processed.names().expect("delete collects names").is_empty());
                } else {
                    assert!(processed.names().is_none());
                }
                assert!(
                    !dst.join("node").exists(),
                    "an excluded nested replacement directory must not be materialized"
                );
            }
            Ok(())
        }

        /// A stale directory hint cannot hide an included source file from `--delete`'s keep-set.
        #[tokio::test(flavor = "current_thread")]
        #[traced_test]
        async fn delete_rechecks_a_directory_hint_before_pruning_an_included_file()
        -> Result<(), anyhow::Error> {
            let root = testutils::create_temp_dir().await?;
            let src = root.join("source");
            let dst = root.join("destination");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::create_dir(&dst).await?;
            tokio::fs::write(src.join("node"), "CURRENT-SOURCE-CONTENT").await?;
            tokio::fs::write(dst.join("node"), "OLD").await?;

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
            let mut settings = settings_with_delete(Some(delete_on()));
            settings.filter = Some(filter);

            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let src_dir =
                Arc::new(Dir::open_root_dir(&src, false, congestion::Side::Source).await?);
            let dst_dir =
                Arc::new(Dir::open_root_dir(&dst, false, congestion::Side::Destination).await?);
            let visitor = Arc::new(CopyVisitor {
                prog_track: &PROGRESS,
                dst_root: dst.clone(),
                destination: DestinationContext::new(&dst),
                settings,
                preserve: *NO_PRESERVE_SETTINGS,
                dst_parent: None,
                root_is_fresh: false,
            });
            let root_cx = EntryCx::root(
                Arc::clone(&src_dir),
                std::ffi::OsString::from("source"),
                src.clone(),
                &PROGRESS,
            );
            let child_ctx = CopyDirContext {
                destination: DestinationContext::parent(None),
                dst_dir: Some(Arc::clone(&dst_dir)),
                is_fresh: false,
            };

            // inject a stale directory hint for the real source file, then run the same post-order
            // prune that consumes the driver's processed-child keep-set.
            let (summary, processed) = run_with_open_file_cleanup(&admission, async {
                let (mut summary, processed) =
                    crate::task_scope::scope_tasks(crate::walk_driver::walk_dir_entries(
                        Arc::clone(&visitor),
                        Arc::clone(&src_dir),
                        &root_cx,
                        &child_ctx,
                        vec![(std::ffi::OsString::from("node"), Some(EntryKind::Dir))],
                    ))
                    .await
                    .map_err(|error| error.source)?;
                visitor
                    .prune_finished_dir(
                        &mut summary,
                        &crate::delete::DeleteDecision::from_processed(
                            visitor.settings.delete.unwrap(),
                            Some(&processed),
                        )
                        .into_ready(&dst)
                        .expect("delete traversal completed"),
                        &src_dir,
                        &dst_dir,
                        &root_cx.rel_path,
                    )
                    .await?;
                Ok::<_, anyhow::Error>((summary, processed))
            })
            .await??;

            assert_eq!(
                processed.names().expect("delete collects names"),
                &[std::ffi::OsString::from("node")]
            );
            assert_eq!(summary.files_copied, 1);
            assert_eq!(summary.rm_summary.files_removed, 1);
            assert_eq!(
                tokio::fs::read_to_string(dst.join("node")).await?,
                "CURRENT-SOURCE-CONTENT"
            );
            Ok(())
        }

        /// A dry-run preview is authoritative even without `--delete`: a stale directory hint must
        /// not suppress the included regular file that now occupies the name.
        #[tokio::test(flavor = "current_thread")]
        #[traced_test]
        async fn dry_run_rechecks_a_directory_hint_before_previewing_an_included_file()
        -> Result<(), anyhow::Error> {
            let root = testutils::create_temp_dir().await?;
            let src = root.join("source");
            let dst = root.join("destination");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::write(src.join("node"), "CURRENT-SOURCE-CONTENT").await?;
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
            let mut settings = settings_with_delete(None);
            settings.filter = Some(filter);
            settings.dry_run = Some(crate::config::DryRunMode::Brief);
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let src_dir =
                Arc::new(Dir::open_root_dir(&src, false, congestion::Side::Source).await?);
            let visitor = Arc::new(CopyVisitor {
                prog_track: &PROGRESS,
                dst_root: dst.clone(),
                destination: DestinationContext::new(&dst),
                settings,
                preserve: *NO_PRESERVE_SETTINGS,
                dst_parent: None,
                root_is_fresh: false,
            });
            let root_cx = EntryCx::root(
                Arc::clone(&src_dir),
                std::ffi::OsString::from("source"),
                src.clone(),
                &PROGRESS,
            );
            let (summary, processed) = run_with_open_file_cleanup(
                &admission,
                crate::task_scope::scope_tasks(crate::walk_driver::walk_dir_entries(
                    visitor,
                    src_dir,
                    &root_cx,
                    &CopyDirContext {
                        destination: DestinationContext::parent(None),
                        dst_dir: None,
                        is_fresh: false,
                    },
                    vec![(std::ffi::OsString::from("node"), Some(EntryKind::Dir))],
                )),
            )
            .await??;
            assert!(
                processed.names().is_none(),
                "copy without --delete does not retain names"
            );
            assert_eq!(summary.files_copied, 1);
            assert_eq!(summary.directories_skipped, 0);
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
            let result = copy(
                &PROGRESS,
                &test_path.join("excluded_link"),
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // symlink should NOT be copied because it matches exclude pattern
            assert_eq!(
                result.symlinks_created, 0,
                "root symlink matching exclude should not be created"
            );
            assert!(
                !test_path.join("dst").exists(),
                "excluded root symlink should not exist at destination"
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
            // include all .txt files, but exclude bar/2.txt specifically
            let mut filter = FilterSettings::new();
            filter.add_include("**/*.txt").unwrap();
            filter.add_exclude("bar/2.txt").unwrap();
            let summary = copy(
                &PROGRESS,
                &test_path.join("foo"),
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // should copy: 0.txt, bar/1.txt, bar/3.txt, baz/4.txt = 4 files
            // should skip: bar/2.txt (excluded by pattern) = 1 file
            // symlinks 5.txt and 6.txt don't match *.txt include pattern (symlinks, not files)
            assert_eq!(summary.files_copied, 4, "should copy 4 .txt files");
            assert_eq!(
                summary.files_skipped, 1,
                "should skip 1 file (bar/2.txt excluded)"
            );
            // verify specific files
            assert!(
                test_path.join("dst/bar/1.txt").exists(),
                "bar/1.txt should be copied"
            );
            assert!(
                !test_path.join("dst/bar/2.txt").exists(),
                "bar/2.txt should be excluded"
            );
            assert!(
                test_path.join("dst/bar/3.txt").exists(),
                "bar/3.txt should be copied"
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
            let summary = copy(
                &PROGRESS,
                &test_path.join("foo"),
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // copied: 0.txt (1 file), baz/4.txt (1 file), 5.txt symlink, 6.txt symlink
            // skipped: bar directory (1 dir) - contents not counted since whole dir skipped
            // directories: foo (root), baz = 2
            assert_eq!(summary.files_copied, 2, "should copy 2 files");
            assert_eq!(summary.symlinks_created, 2, "should copy 2 symlinks");
            assert_eq!(
                summary.directories_created, 2,
                "should create 2 directories"
            );
            assert_eq!(
                summary.directories_skipped, 1,
                "should skip 1 directory (bar)"
            );
            assert_eq!(
                summary.files_skipped, 0,
                "no files skipped (bar contents not counted)"
            );
            Ok(())
        }
        /// Test that empty directories are not created when they were only traversed to look
        /// for matches (regression test for bug where --include='foo' would create empty dir baz).
        #[tokio::test]
        #[traced_test]
        async fn test_empty_dir_not_created_when_only_traversed() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // src/
            //   foo (file)
            //   bar (file)
            //   baz/ (empty directory)
            let src_path = test_path.join("src");
            tokio::fs::create_dir(&src_path).await?;
            tokio::fs::write(src_path.join("foo"), "content").await?;
            tokio::fs::write(src_path.join("bar"), "content").await?;
            tokio::fs::create_dir(src_path.join("baz")).await?;
            // include only 'foo' file
            let mut filter = FilterSettings::new();
            filter.add_include("foo").unwrap();
            let summary = copy(
                &PROGRESS,
                &src_path,
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // only 'foo' should be copied
            assert_eq!(summary.files_copied, 1, "should copy only 'foo' file");
            assert_eq!(
                summary.directories_created, 1,
                "should create only root directory (not empty 'baz')"
            );
            // verify foo was copied
            assert!(
                test_path.join("dst").join("foo").exists(),
                "foo should be copied"
            );
            // verify bar was not copied (not matching include pattern)
            assert!(
                !test_path.join("dst").join("bar").exists(),
                "bar should not be copied"
            );
            // verify empty baz directory was NOT created
            assert!(
                !test_path.join("dst").join("baz").exists(),
                "empty baz directory should NOT be created"
            );
            Ok(())
        }
        /// Test that directories with only non-matching content are not created at destination.
        /// This is different from empty directories - the source dir has content but none matches.
        #[tokio::test]
        #[traced_test]
        async fn test_dir_with_nonmatching_content_not_created() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // src/
            //   foo (file)
            //   baz/
            //     qux (file - doesn't match 'foo')
            //     quux (file - doesn't match 'foo')
            let src_path = test_path.join("src");
            tokio::fs::create_dir(&src_path).await?;
            tokio::fs::write(src_path.join("foo"), "content").await?;
            tokio::fs::create_dir(src_path.join("baz")).await?;
            tokio::fs::write(src_path.join("baz").join("qux"), "content").await?;
            tokio::fs::write(src_path.join("baz").join("quux"), "content").await?;
            // include only 'foo' file
            let mut filter = FilterSettings::new();
            filter.add_include("foo").unwrap();
            let summary = copy(
                &PROGRESS,
                &src_path,
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // only 'foo' should be copied
            assert_eq!(summary.files_copied, 1, "should copy only 'foo' file");
            assert_eq!(
                summary.files_skipped, 2,
                "should skip 2 files (qux and quux)"
            );
            assert_eq!(
                summary.directories_created, 1,
                "should create only root directory (not 'baz' with non-matching content)"
            );
            // verify foo was copied
            assert!(
                test_path.join("dst").join("foo").exists(),
                "foo should be copied"
            );
            // verify baz directory was NOT created (even though source baz has content)
            assert!(
                !test_path.join("dst").join("baz").exists(),
                "baz directory should NOT be created (no matching content inside)"
            );
            Ok(())
        }
        /// Test that empty directories are not reported as created in dry-run mode
        /// when they were only traversed.
        #[tokio::test]
        #[traced_test]
        async fn test_dry_run_empty_dir_not_reported_as_created() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // src/
            //   foo (file)
            //   bar (file)
            //   baz/ (empty directory)
            let src_path = test_path.join("src");
            tokio::fs::create_dir(&src_path).await?;
            tokio::fs::write(src_path.join("foo"), "content").await?;
            tokio::fs::write(src_path.join("bar"), "content").await?;
            tokio::fs::create_dir(src_path.join("baz")).await?;
            // include only 'foo' file
            let mut filter = FilterSettings::new();
            filter.add_include("foo").unwrap();
            let summary = copy(
                &PROGRESS,
                &src_path,
                &test_path.join("dst"),
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: Some(crate::config::DryRunMode::Explain),
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // only 'foo' should be reported as would-be-copied
            assert_eq!(
                summary.files_copied, 1,
                "should report only 'foo' would be copied"
            );
            assert_eq!(
                summary.directories_created, 1,
                "should report only root directory would be created (not empty 'baz')"
            );
            // verify nothing was actually created (dry-run mode)
            assert!(
                !test_path.join("dst").exists(),
                "dst should not exist in dry-run"
            );
            Ok(())
        }
        /// Test that existing directories are NOT removed when using --overwrite,
        /// even if nothing is copied into them due to filters.
        #[tokio::test]
        #[traced_test]
        async fn test_existing_dir_not_removed_with_overwrite() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create source structure:
            // src/
            //   foo (file)
            //   bar (file)
            //   baz/ (empty directory)
            let src_path = test_path.join("src");
            tokio::fs::create_dir(&src_path).await?;
            tokio::fs::write(src_path.join("foo"), "content").await?;
            tokio::fs::write(src_path.join("bar"), "content").await?;
            tokio::fs::create_dir(src_path.join("baz")).await?;
            // create destination with baz directory already existing
            let dst_path = test_path.join("dst");
            tokio::fs::create_dir(&dst_path).await?;
            tokio::fs::create_dir(dst_path.join("baz")).await?;
            // add a marker file inside dst/baz to verify we don't touch it
            tokio::fs::write(dst_path.join("baz").join("marker.txt"), "existing").await?;
            // include only 'foo' file - baz should not match
            let mut filter = FilterSettings::new();
            filter.add_include("foo").unwrap();
            let summary = copy(
                &PROGRESS,
                &src_path,
                &dst_path,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: true, // enable overwrite mode
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // foo should be copied
            assert_eq!(summary.files_copied, 1, "should copy only 'foo' file");
            // dst and baz should be unchanged (both already existed)
            assert_eq!(
                summary.directories_unchanged, 2,
                "root dst and baz directories should be unchanged"
            );
            assert_eq!(
                summary.directories_created, 0,
                "should not create any directories"
            );
            // verify foo was copied
            assert!(dst_path.join("foo").exists(), "foo should be copied");
            // verify bar was NOT copied
            assert!(!dst_path.join("bar").exists(), "bar should not be copied");
            // verify existing baz directory still exists with its content
            assert!(
                dst_path.join("baz").exists(),
                "existing baz directory should still exist"
            );
            assert!(
                dst_path.join("baz").join("marker.txt").exists(),
                "existing content in baz should still exist"
            );
            Ok(())
        }
    }
    mod dry_run_tests {
        use super::*;
        use crate::filter::FilterSettings;
        /// Test that dry-run mode for directories doesn't create the destination
        /// and doesn't try to set metadata on non-existent directories.
        #[tokio::test]
        #[traced_test]
        async fn test_dry_run_directory_does_not_create_destination() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            let dst_path = test_path.join("nonexistent_dst");
            // verify destination doesn't exist
            assert!(
                !dst_path.exists(),
                "destination should not exist before dry-run"
            );
            let summary = copy(
                &PROGRESS,
                &test_path.join("foo"),
                &dst_path,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: Some(crate::config::DryRunMode::Brief),
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // verify destination still doesn't exist
            assert!(
                !dst_path.exists(),
                "dry-run should not create destination directory"
            );
            // verify summary reports what would be created
            assert!(
                summary.directories_created > 0,
                "dry-run should report directories that would be created"
            );
            assert!(
                summary.files_copied > 0,
                "dry-run should report files that would be copied"
            );
            Ok(())
        }
        /// Regression: in dry-run, `--ignore-existing` must report an existing destination file as
        /// skipped (`files_unchanged`), not as a would-be copy. The dry-run signal is `dst_parent ==
        /// None`, so the skip must probe existence by path rather than via a held dst fd.
        #[tokio::test]
        async fn dry_run_ignore_existing_reports_file_as_skipped() -> Result<(), anyhow::Error> {
            let tmp = testutils::create_temp_dir().await?;
            let src = tmp.join("src.txt");
            let dst = tmp.join("dst.txt");
            tokio::fs::write(&src, "new").await?;
            tokio::fs::write(&dst, "old").await?; // destination already exists and differs
            let summary = copy(
                &PROGRESS,
                &src,
                &dst,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: true,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: Some(crate::config::DryRunMode::Brief),
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            assert_eq!(
                summary.files_unchanged, 1,
                "existing file must be reported skipped in dry-run under --ignore-existing"
            );
            assert_eq!(
                summary.files_copied, 0,
                "must not report a would-be copy when --ignore-existing skips"
            );
            assert_eq!(
                tokio::fs::read_to_string(&dst).await?,
                "old",
                "dry-run must not mutate the destination"
            );
            Ok(())
        }
        /// Regression: the symlink counterpart of `dry_run_ignore_existing_reports_file_as_skipped`
        /// — an existing destination must be reported as `symlinks_unchanged`, not `symlinks_created`.
        #[tokio::test]
        async fn dry_run_ignore_existing_reports_symlink_as_skipped() -> Result<(), anyhow::Error> {
            let tmp = testutils::create_temp_dir().await?;
            let src = tmp.join("src_link");
            let dst = tmp.join("dst_link");
            tokio::fs::symlink("some/target", &src).await?;
            tokio::fs::write(&dst, "existing").await?; // destination already exists (any type)
            let summary = copy(
                &PROGRESS,
                &src,
                &dst,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: true,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: Some(crate::config::DryRunMode::Brief),
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            assert_eq!(
                summary.symlinks_unchanged, 1,
                "existing symlink dst must be reported skipped in dry-run under --ignore-existing"
            );
            assert_eq!(
                summary.symlinks_created, 0,
                "must not report a would-be symlink creation when --ignore-existing skips"
            );
            Ok(())
        }
        /// A destination SYMLINK is a non-directory to `--ignore-existing`, even when it points at a
        /// directory, so the whole subtree is skipped — and the dry run must predict that.
        ///
        /// Dry-run and real execution both classify the final component without following it. A
        /// path-based `Path::is_dir()` probe would follow the link and incorrectly predict that the
        /// subtree is copied instead of skipped.
        #[tokio::test]
        #[traced_test]
        async fn dry_run_ignore_existing_reports_dir_behind_a_symlink_as_skipped()
        -> Result<(), anyhow::Error> {
            let tmp = testutils::create_temp_dir().await?;
            let src = tmp.join("src_dir");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::write(src.join("child.txt"), "content").await?;
            // the destination is a SYMLINK pointing at a real directory
            let link_target = tmp.join("elsewhere");
            tokio::fs::create_dir(&link_target).await?;
            let dst = tmp.join("dst_dir");
            tokio::fs::symlink(&link_target, &dst).await?;
            let summary = copy(
                &PROGRESS,
                &src,
                &dst,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: true,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: Some(crate::config::DryRunMode::Brief),
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            assert_eq!(
                summary.directories_unchanged, 1,
                "a destination symlink is a non-directory, so --ignore-existing skips the subtree; \
                 dry-run must report that rather than following the link"
            );
            assert_eq!(
                summary.directories_created, 0,
                "must not report a would-be directory creation when --ignore-existing skips"
            );
            assert_eq!(
                summary.files_copied, 0,
                "the skipped subtree's children must not be reported as would-be-copied"
            );
            Ok(())
        }

        /// A destination lookup that FAILS is not a vacant destination: `--dry-run` must report the
        /// failure rather than predicting a copy the real run cannot perform.
        ///
        /// The unprobeable destination has to be a NESTED one for this to isolate the probe. Sealing
        /// the destination's own parent would exercise the root operand's `open_parent_dir` instead
        /// of the child probe. The destination ROOT is therefore a directory the copy can find but
        /// not traverse (`0o600` — readable, not searchable), which only the path-based child probe
        /// touches: a dry run creates and opens no destination directories, so nothing else in the
        /// copy needs to traverse it.
        ///
        /// Skipped for root, which ignores the permission bits this relies on.
        #[tokio::test]
        #[traced_test]
        async fn dry_run_ignore_existing_reports_an_unprobeable_destination_as_an_error()
        -> Result<(), anyhow::Error> {
            if nix::unistd::geteuid().is_root() {
                eprintln!("skipping: root bypasses the directory permissions this test relies on");
                return Ok(());
            }
            let tmp = testutils::create_temp_dir().await?;
            let src = tmp.join("src_dir");
            tokio::fs::create_dir(&src).await?;
            // EMPTY, deliberately: a file inside it would be caught by the FILE probe
            // ([`dry_run_dst_exists`]) instead, and the test would pass without the directory probe
            // ever mattering. With nothing under `sub`, the directory probe is the only thing that can
            // notice; it is therefore the only probe capable of observing the EACCES.
            tokio::fs::create_dir(src.join("sub")).await?;
            // the destination root exists but is NOT searchable, so probing `dst/sub` inside it gets
            // EACCES — "could not look", not "nothing is there"
            let sealed = tmp.join("dst_dir");
            tokio::fs::create_dir(&sealed).await?;
            tokio::fs::set_permissions(&sealed, std::fs::Permissions::from_mode(0o600)).await?;
            let result = copy(
                &PROGRESS,
                &src,
                &sealed,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: true,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: Some(crate::config::DryRunMode::Brief),
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await;
            // restore permissions so the temp dir can be cleaned up
            tokio::fs::set_permissions(&sealed, std::fs::Permissions::from_mode(0o700)).await?;
            let error = result.expect_err(
                "an unprobeable destination must be reported, not treated as vacant and predicted \
                 as a copy",
            );
            let rendered = format!("{:#}", error.source);
            assert!(
                rendered.contains("Permission denied"),
                "the error must keep the real cause; got: {rendered}"
            );
            Ok(())
        }

        /// Test that root directory is always created even when nothing matches
        /// the include pattern. The root is the user-specified source — it should
        /// never be removed/skipped due to empty-dir cleanup.
        #[tokio::test]
        #[traced_test]
        async fn test_root_dir_preserved_when_nothing_matches() -> Result<(), anyhow::Error> {
            let test_path = testutils::create_temp_dir().await?;
            // create structure:
            // src/
            //   bar.log (doesn't match *.txt)
            //   baz/ (empty directory)
            let src_path = test_path.join("src");
            tokio::fs::create_dir(&src_path).await?;
            tokio::fs::write(src_path.join("bar.log"), "content").await?;
            tokio::fs::create_dir(src_path.join("baz")).await?;
            // include only *.txt - nothing in source matches
            let mut filter = FilterSettings::new();
            filter.add_include("*.txt").unwrap();
            let dst_path = test_path.join("dst");
            let summary = copy(
                &PROGRESS,
                &src_path,
                &dst_path,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            // no files should be copied
            assert_eq!(summary.files_copied, 0, "no files match *.txt");
            // root directory should still be created
            assert_eq!(
                summary.directories_created, 1,
                "root directory should always be created"
            );
            assert!(dst_path.exists(), "root destination directory should exist");
            // non-matching subdirectories should not be created
            assert!(
                !dst_path.join("baz").exists(),
                "empty baz should not be created"
            );
            Ok(())
        }
        /// Test that root directory is counted in dry-run even when nothing matches.
        #[tokio::test]
        #[traced_test]
        async fn test_root_dir_counted_in_dry_run_when_nothing_matches() -> Result<(), anyhow::Error>
        {
            let test_path = testutils::create_temp_dir().await?;
            let src_path = test_path.join("src");
            tokio::fs::create_dir(&src_path).await?;
            tokio::fs::write(src_path.join("bar.log"), "content").await?;
            // include only *.txt - nothing matches
            let mut filter = FilterSettings::new();
            filter.add_include("*.txt").unwrap();
            let dst_path = test_path.join("dst");
            let summary = copy(
                &PROGRESS,
                &src_path,
                &dst_path,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: Some(filter),
                    dry_run: Some(crate::config::DryRunMode::Explain),
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            assert_eq!(summary.files_copied, 0, "no files match *.txt");
            assert_eq!(
                summary.directories_created, 1,
                "root directory should be counted in dry-run"
            );
            assert!(
                !dst_path.exists(),
                "nothing should be created in dry-run mode"
            );
            Ok(())
        }
    }

    /// Stress tests exercise max-files-in-flight saturation during copy.
    mod max_files_in_flight_tests {
        use super::*;

        /// Public root setup must reserve open-file capacity before opening operand parents or
        /// performing an fd-based filter probe.
        #[tokio::test]
        async fn filtered_public_root_waits_for_admission_before_setup() -> anyhow::Result<()> {
            let root = testutils::create_temp_dir().await?;
            let src = root.join("src");
            let dst = root.join("dst");
            tokio::fs::write(&src, b"x").await?;
            let mut filter = crate::filter::FilterSettings::new();
            filter.add_exclude("src")?;
            let mut settings = settings_with_delete(None);
            settings.filter = Some(filter);
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let stat_resource =
                throttle::Resource::meta(throttle::Side::Source, throttle::MetadataOp::Stat);
            admission.set_max_ops_in_flight(stat_resource, 1);
            let held_stat = throttle::ops_in_flight_permit(stat_resource).await;
            let operation = copy(
                &PROGRESS,
                &src,
                &dst,
                &settings,
                &NO_PRESERVE_SETTINGS,
                false,
            );
            tokio::pin!(operation);
            let stopped_at_stat_gate = futures::poll!(operation.as_mut()).is_pending();
            let mut second_permit = Box::pin(throttle::open_file_permit());
            let setup_bypassed_admission = futures::poll!(second_permit.as_mut()).is_ready();
            drop(second_permit);
            drop(held_stat);
            let result = admission
                .run_with_timeout(std::time::Duration::from_secs(20), operation.as_mut())
                .await;
            assert!(
                stopped_at_stat_gate,
                "copy root did not reach the held stat gate"
            );
            let summary =
                result.context("copy root did not resume after stat capacity was released")??;
            assert!(
                !setup_bypassed_admission,
                "copy performed root setup before open-file admission"
            );
            assert_eq!(summary.files_skipped, 1);
            Ok(())
        }

        /// An entry with no `d_type` hint reserves open-file capacity under the shared
        /// pre-spawn policy.
        #[tokio::test]
        async fn unknown_type_reserves_max_files_in_flight_capacity() {
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let held_permit = throttle::open_file_permit().await;
            let visitor = CopyVisitor {
                prog_track: &PROGRESS,
                dst_root: PathBuf::new(),
                destination: DestinationContext::new(std::path::Path::new("dst")),
                settings: settings_with_delete(None),
                preserve: *NO_PRESERVE_SETTINGS,
                dst_parent: None,
                root_is_fresh: false,
            };
            let acquire = crate::walk::preacquire_leaf_permit(visitor.permit_kind(), None);
            tokio::pin!(acquire);
            assert!(
                futures::poll!(acquire.as_mut()).is_pending(),
                "DT_UNKNOWN must not bypass pre-spawn open-file backpressure"
            );
            drop(held_permit);
            let permit = acquire.await;
            assert!(
                permit.is_some(),
                "DT_UNKNOWN must reserve capacity for authoritative classification"
            );
        }

        /// A non-dereferenced symlink must retain its admission permit through the
        /// fd-bearing readlink/create work, not release it immediately after classification.
        #[tokio::test]
        async fn symlink_holds_open_file_capacity_until_copy_finishes() -> anyhow::Result<()> {
            let root = testutils::create_temp_dir().await?;
            let src_name = std::ffi::OsStr::new("src-link");
            let dst_name = std::ffi::OsStr::new("dst-link");
            tokio::fs::symlink("target", root.join(src_name)).await?;
            let admission = testutils::AdmissionLimit::new().await;
            let src_parent = Arc::new(
                Dir::open_parent_dir(&root, congestion::Side::Source)
                    .await?
                    .into_tree(),
            );
            let dst_parent = Arc::new(
                Dir::open_parent_dir(&root, congestion::Side::Destination)
                    .await?
                    .into_tree(),
            );
            let handle = src_parent.child(src_name).await?;
            assert_eq!(handle.kind(), EntryKind::Symlink);
            let dst_root = root.join(dst_name);
            let visitor = CopyVisitor {
                prog_track: &PROGRESS,
                dst_root: dst_root.clone(),
                destination: DestinationContext::new(&dst_root),
                settings: settings_with_delete(None),
                preserve: *NO_PRESERVE_SETTINGS,
                dst_parent: Some(Arc::clone(&dst_parent)),
                root_is_fresh: true,
            };
            let cx = EntryCx::root(
                src_parent,
                src_name.to_owned(),
                root.join(src_name),
                &PROGRESS,
            );
            let parent_ctx = CopyDirContext {
                destination: DestinationContext::parent(None),
                dst_dir: Some(dst_parent),
                is_fresh: true,
            };
            admission.set_files_in_flight(1);
            let permit = Some(LeafPermit::OpenFile(throttle::open_file_permit().await));
            let readlink_resource =
                throttle::Resource::meta(throttle::Side::Source, throttle::MetadataOp::ReadLink);
            admission.set_max_ops_in_flight(readlink_resource, 1);
            let held_readlink = throttle::ops_in_flight_permit(readlink_resource).await;
            let leaf = AdmittedLeaf::try_new(handle, permit).map_err(|(dir_handle, _permit)| {
                anyhow::anyhow!(
                    "symlink classification returned {:?} instead of non-directory",
                    dir_handle.kind()
                )
            })?;
            let visit = visitor.visit_leaf(&cx, &parent_ctx, leaf);
            tokio::pin!(visit);
            let stopped_at_readlink_gate = futures::poll!(visit.as_mut()).is_pending();
            let mut second_permit = Box::pin(throttle::open_file_permit());
            let released_before_copy_finished = futures::poll!(second_permit.as_mut()).is_ready();
            drop(second_permit);
            drop(held_readlink);
            let result = admission
                .run_with_timeout(std::time::Duration::from_secs(20), visit.as_mut())
                .await;
            assert!(
                stopped_at_readlink_gate,
                "symlink copy did not reach the held readlink gate"
            );
            assert!(
                !released_before_copy_finished,
                "symlink released its open-file permit while fd-bearing work was still pending"
            );
            let summary = result
                .context("symlink copy did not resume after readlink capacity was released")?
                .map_err(|error| error.source)?;
            assert_eq!(summary.symlinks_created, 1);
            assert_eq!(
                tokio::fs::read_link(root.join(dst_name)).await?,
                std::path::Path::new("target")
            );
            Ok(())
        }

        /// A dereferenced symlink must transfer its admission guard into the target copy. Releasing
        /// it before `canonicalize` lets a wide directory of symlinks spawn unbounded target walks
        /// which open parent/entry fds before reacquiring capacity.
        #[tokio::test]
        #[expect(
            clippy::too_many_lines,
            reason = "multi-barrier test proving open-file permit transfer across dereferenced symlink canonicalization"
        )]
        async fn dereferenced_symlink_transfers_open_file_capacity_to_target_copy()
        -> anyhow::Result<()> {
            let root = testutils::create_temp_dir().await?;
            let src_name = std::ffi::OsStr::new("src-link");
            tokio::fs::write(root.join("target"), b"payload").await?;
            tokio::fs::symlink("target", root.join(src_name)).await?;
            let admission = testutils::AdmissionLimit::new().await;
            let src_parent = Arc::new(
                Dir::open_parent_dir(&root, congestion::Side::Source)
                    .await?
                    .into_tree(),
            );
            let handle = src_parent.child(src_name).await?;
            let mut settings = settings_with_delete(None);
            settings.dereference = true;
            settings.dry_run = Some(crate::config::DryRunMode::Brief);
            let dst_root = root.join("dst");
            let visitor = CopyVisitor {
                prog_track: &PROGRESS,
                dst_root: dst_root.clone(),
                destination: DestinationContext::new(&dst_root),
                settings,
                preserve: *NO_PRESERVE_SETTINGS,
                dst_parent: None,
                root_is_fresh: false,
            };
            let cx = EntryCx::root(
                src_parent,
                src_name.to_owned(),
                root.join(src_name),
                &PROGRESS,
            );
            let parent_ctx = CopyDirContext {
                destination: DestinationContext::parent(None),
                dst_dir: None,
                is_fresh: false,
            };
            admission.set_files_in_flight(1);
            let permit = Some(LeafPermit::OpenFile(throttle::open_file_permit().await));
            let stat_resource =
                throttle::Resource::meta(throttle::Side::Source, throttle::MetadataOp::Stat);
            admission.set_max_ops_in_flight(stat_resource, 1);
            let held_stat = throttle::ops_in_flight_permit(stat_resource).await;
            let leaf = AdmittedLeaf::try_new(handle, permit).map_err(|(dir_handle, _permit)| {
                anyhow::anyhow!(
                    "symlink classification returned {:?} instead of non-directory",
                    dir_handle.kind()
                )
            })?;
            let visit = visitor.visit_leaf(&cx, &parent_ctx, leaf);
            tokio::pin!(visit);
            let stopped_at_canonicalize_gate = futures::poll!(visit.as_mut()).is_pending();
            // Queue a test waiter immediately behind canonicalize. Once canonicalize releases its
            // Stat slot, FIFO semaphore ordering gives that slot to this waiter before the target
            // root setup can acquire its next Stat slot. Holding it therefore pins `visit` inside
            // target setup, on the far side of the guard-transfer boundary.
            let mut target_setup_gate = Box::pin(throttle::ops_in_flight_permit(stat_resource));
            let target_setup_waiter_queued =
                futures::poll!(target_setup_gate.as_mut()).is_pending();
            drop(held_stat);
            let gate_race = tokio::time::timeout(std::time::Duration::from_secs(20), async {
                tokio::select! {
                    permit = target_setup_gate.as_mut() => Ok(permit),
                    result = visit.as_mut() => Err(result),
                }
            })
            .await;
            let mut setup_guard = None;
            let mut early_visit_result = None;
            let gate_timed_out = match gate_race {
                Ok(Ok(guard)) => {
                    setup_guard = Some(guard);
                    false
                }
                Ok(Err(result)) => {
                    early_visit_result = Some(result);
                    false
                }
                Err(_) => true,
            };
            drop(target_setup_gate);
            let finished_before_target_setup = early_visit_result.is_some();
            let mut second_permit = Box::pin(throttle::open_file_permit());
            let released_inside_target_setup = futures::poll!(second_permit.as_mut()).is_ready();
            drop(second_permit);
            drop(setup_guard);
            let result = match early_visit_result {
                Some(result) => Ok(result),
                None => {
                    admission
                        .run_with_timeout(std::time::Duration::from_secs(20), visit.as_mut())
                        .await
                }
            };
            assert!(
                stopped_at_canonicalize_gate,
                "dereference did not reach the held canonicalize Stat gate"
            );
            assert!(
                target_setup_waiter_queued,
                "target-setup test waiter did not queue behind canonicalize"
            );
            assert!(
                !gate_timed_out,
                "canonicalize did not release its Stat slot"
            );
            assert!(
                !finished_before_target_setup,
                "dereferenced copy finished before reaching target setup"
            );
            assert!(
                !released_inside_target_setup,
                "dereference released admission instead of transferring it into target setup"
            );
            let summary = result
                .context("dereferenced copy did not resume after target setup was released")?
                .map_err(|error| error.source)?;
            assert_eq!(summary.files_copied, 1);
            Ok(())
        }

        /// A dereferenced symlink whose target is a directory must release the transferred guard
        /// after authoritative target classification. Any strong ambient admission retained by the
        /// outer symlink visitor would make the first descendant wait forever at a limit of one.
        #[tokio::test]
        async fn dereferenced_symlink_directory_releases_capacity_before_descent()
        -> anyhow::Result<()> {
            let root = testutils::create_temp_dir().await?;
            let target = root.join("target");
            let src = root.join("src-link");
            let dst = root.join("dst");
            tokio::fs::create_dir(&target).await?;
            tokio::fs::write(target.join("child"), b"payload").await?;
            tokio::fs::symlink("target", &src).await?;
            let mut settings = settings_with_delete(None);
            settings.dereference = true;
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let result = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(20),
                    copy(
                        &PROGRESS,
                        &src,
                        &dst,
                        &settings,
                        &NO_PRESERVE_SETTINGS,
                        false,
                    ),
                )
                .await;
            let summary = result.context(
                "dereferenced directory copy retained admission across recursive descent",
            )??;
            assert_eq!(summary.files_copied, 1);
            assert_eq!(tokio::fs::read(dst.join("child")).await?, b"payload");
            Ok(())
        }

        /// Cancelling the real local data-copy boundary must retain admission until its
        /// non-cancellable fd-owning job and abandoned output have both dropped.
        #[tokio::test]
        async fn cancelled_copy_file_fd_retains_capacity_until_its_fds_close() -> anyhow::Result<()>
        {
            use std::os::unix::fs::PermissionsExt as _;
            let root = testutils::create_temp_dir().await?;
            let src = root.join("source");
            let dst = root.join("destination");
            if let Err(error) = tokio::fs::write(&src, vec![b'x'; 4096]).await {
                let _ = tokio::fs::remove_dir_all(&root).await;
                return Err(error.into());
            }
            if let Err(error) =
                tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o755)).await
            {
                let _ = tokio::fs::remove_dir_all(&root).await;
                return Err(error.into());
            }
            let observed_dst = dst.clone();
            let gate = testutils::BlockingPathGate::install(dst.clone());
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let timeout = std::time::Duration::from_secs(20);
            let settings = settings_with_delete(None);
            let task = tokio::spawn(async move {
                copy(
                    &PROGRESS,
                    &src,
                    &dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                )
                .await
            });
            let observations =
                testutils::cancel_at_blocking_path(admission, gate, task, timeout, |_| {
                    std::fs::metadata(&observed_dst).map(|meta| meta.permissions().mode() & 0o7777)
                })
                .await;
            let final_mode =
                std::fs::metadata(&observed_dst).map(|meta| meta.permissions().mode() & 0o7777);
            let cleanup_result = tokio::fs::remove_dir_all(root).await;
            let (observations, mode_while_gated) = observations?;
            cleanup_result?;
            assert_eq!(mode_while_gated?, 0o600);
            assert_eq!(final_mode?, 0o600);

            assert!(observations.waiter_was_cancelled);
            assert!(
                observations.admission_was_retained_while_work_gated,
                "cancelling copy_file_fd released capacity while its fd-owning job was live"
            );
            assert!(
                observations.fd_was_open_while_work_gated,
                "copy_file_fd closed its fd while the job was gated"
            );
            assert_eq!(observations.hit_count_before_release, 1);
            assert!(
                observations.fd_was_closed_at_output_drop_start,
                "copy_file_fd reached its output-drop boundary before its destination fd closed"
            );
            assert!(
                observations.admission_was_retained_at_output_drop_start,
                "copy_file_fd released capacity before its abandoned output dropped"
            );
            assert_eq!(observations.final_hit_count, 1);
            Ok(())
        }

        /// Wide copy: many files with a very low files-in-flight limit.
        /// Verifies all files are copied correctly under permit saturation.
        #[tokio::test]
        #[traced_test]
        async fn wide_copy_under_files_in_flight_saturation() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::create_temp_dir().await?;
            let src = tmp_dir.join("src");
            let dst = tmp_dir.join("dst");
            tokio::fs::create_dir(&src).await?;
            let file_count = 200;
            for i in 0..file_count {
                tokio::fs::write(src.join(format!("{i}.txt")), format!("content-{i}")).await?;
            }
            // set a very low limit to force permit contention
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(4);
            let summary = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(30),
                    copy(
                        &PROGRESS,
                        &src,
                        &dst,
                        &Settings {
                            reflink: copy_data::ReflinkMode::default(),
                            sparse: copy_data::SparsePolicy::default(),
                            local_copy_handoff: LocalCopyHandoff::default(),
                            cache_hints: copy_data::CacheHints::default(),
                            local_copy_buffer_retention_limit:
                                copy_data::BufferRetentionLimit::default(),
                            dereference: false,
                            fail_early: true,
                            overwrite: false,
                            overwrite_compare: filecmp::MetadataCmpSettings::default(),
                            overwrite_filter: None,
                            ignore_existing: false,
                            chunk_size: 0,
                            skip_specials: false,
                            remote_copy_buffer_size: 0,
                            filter: None,
                            dry_run: None,
                            delete: None,
                        },
                        &NO_PRESERVE_SETTINGS,
                        false,
                    ),
                )
                .await
                .context("copy timed out — possible deadlock")??;
            assert_eq!(summary.files_copied, file_count);
            assert_eq!(summary.directories_created, 1);
            for i in 0..file_count {
                let content = tokio::fs::read_to_string(dst.join(format!("{i}.txt"))).await?;
                assert_eq!(content, format!("content-{i}"));
            }
            Ok(())
        }

        /// Deep + wide copy: a directory tree deeper than the files-in-flight limit, with files at
        /// every level. Verifies directories do not retain leaf admission across recursion.
        #[tokio::test]
        #[traced_test]
        async fn deep_tree_no_deadlock_under_files_in_flight_saturation()
        -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::create_temp_dir().await?;
            let src = tmp_dir.join("src");
            let dst = tmp_dir.join("dst");
            let depth = 20;
            let files_per_level = 5;
            let limit = 1;
            // create a directory chain deeper than the permit limit, with files at each level
            let mut dir = src.clone();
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
                    copy(
                        &PROGRESS,
                        &src,
                        &dst,
                        &Settings {
                            reflink: copy_data::ReflinkMode::default(),
                            sparse: copy_data::SparsePolicy::default(),
                            local_copy_handoff: LocalCopyHandoff::default(),
                            cache_hints: copy_data::CacheHints::default(),
                            local_copy_buffer_retention_limit:
                                copy_data::BufferRetentionLimit::default(),
                            dereference: false,
                            fail_early: true,
                            overwrite: false,
                            overwrite_compare: filecmp::MetadataCmpSettings::default(),
                            overwrite_filter: None,
                            ignore_existing: false,
                            chunk_size: 0,
                            skip_specials: false,
                            remote_copy_buffer_size: 0,
                            filter: None,
                            dry_run: None,
                            delete: None,
                        },
                        &NO_PRESERVE_SETTINGS,
                        false,
                    ),
                )
                .await
                .context("copy timed out — possible deadlock")?
                .context("copy failed")?;
            assert_eq!(summary.files_copied, depth * files_per_level);
            assert_eq!(summary.directories_created, depth);
            // spot-check content at a few levels
            let mut check_dir = dst.clone();
            for level in 0..depth {
                let content =
                    tokio::fs::read_to_string(check_dir.join(format!("f{level}_0.txt"))).await?;
                assert_eq!(content, format!("L{level}F0"));
                check_dir = check_dir.join(format!("d{level}"));
            }
            Ok(())
        }

        /// Regression: copy-file overwrite removal must use the separate rm pool.
        ///
        /// Scenario: many parallel copies overwrite destinations that are directories. Each
        /// `copy_child` / `copy_file_fd` path retains `OpenFile` admission while `remove_existing`
        /// invokes recursive `rm_child`. If rm also drew from `OpenFile`, a saturated pool would
        /// deadlock — every permit would be held by a copy task waiting for rm to release one. The
        /// separate `PendingMeta` pool avoids that cycle.
        #[tokio::test]
        #[traced_test]
        async fn parallel_overwrite_dir_with_file_no_deadlock() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::create_temp_dir().await?;
            let src = tmp_dir.join("src");
            let dst = tmp_dir.join("dst");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::create_dir(&dst).await?;
            // 8 sources are regular files; the 8 corresponding destinations
            // are directories with nested files — copy with --overwrite
            // forces rm of each dst directory tree from inside copy_file_fd.
            let n = 8;
            for i in 0..n {
                tokio::fs::write(src.join(format!("e{i}")), format!("file-{i}")).await?;
                let dst_subdir = dst.join(format!("e{i}"));
                tokio::fs::create_dir(&dst_subdir).await?;
                for j in 0..3 {
                    tokio::fs::write(
                        dst_subdir.join(format!("inner_{j}.txt")),
                        format!("inner-{i}-{j}"),
                    )
                    .await?;
                }
            }
            // saturate the OpenFile pool: if rm shared it, the outer copy tasks would hold every
            // permit and their inner rm recursions would block forever.
            let admission = testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(2);
            let summary = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(30),
                    copy(
                        &PROGRESS,
                        &src,
                        &dst,
                        &Settings {
                            reflink: copy_data::ReflinkMode::default(),
                            sparse: copy_data::SparsePolicy::default(),
                            local_copy_handoff: LocalCopyHandoff::default(),
                            cache_hints: copy_data::CacheHints::default(),
                            local_copy_buffer_retention_limit:
                                copy_data::BufferRetentionLimit::default(),
                            dereference: false,
                            fail_early: true,
                            overwrite: true,
                            overwrite_compare: filecmp::MetadataCmpSettings::default(),
                            overwrite_filter: None,
                            ignore_existing: false,
                            chunk_size: 0,
                            skip_specials: false,
                            remote_copy_buffer_size: 0,
                            filter: None,
                            dry_run: None,
                            delete: None,
                        },
                        &NO_PRESERVE_SETTINGS,
                        false,
                    ),
                )
                .await
                .context(
                    "copy timed out — deadlock between copy_file_fd's OpenFile permit and inner rm",
                )?
                .context("copy failed")?;
            assert_eq!(summary.files_copied, n);
            assert_eq!(summary.rm_summary.files_removed, n * 3);
            assert_eq!(summary.rm_summary.directories_removed, n);
            for i in 0..n {
                let path = dst.join(format!("e{i}"));
                let content = tokio::fs::read_to_string(&path).await?;
                assert_eq!(content, format!("file-{i}"));
            }
            Ok(())
        }
    }

    mod skip_specials_tests {
        use super::*;

        #[tokio::test]
        #[traced_test]
        async fn skip_specials_skips_socket_in_directory() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            let src = test_path.join("src_dir");
            let dst = test_path.join("dst_dir");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::write(src.join("file.txt"), "hello").await?;
            // create a unix socket inside the source directory
            let _listener = std::os::unix::net::UnixListener::bind(src.join("test.sock"))?;
            let summary = copy(
                &PROGRESS,
                &src,
                &dst,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: true,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            assert_eq!(summary.files_copied, 1);
            assert_eq!(summary.specials_skipped, 1);
            assert!(dst.join("file.txt").exists());
            assert!(!dst.join("test.sock").exists());
            Ok(())
        }

        #[tokio::test]
        #[traced_test]
        async fn skip_specials_skips_fifo_in_directory() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            let src = test_path.join("src_dir");
            let dst = test_path.join("dst_dir");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::write(src.join("file.txt"), "hello").await?;
            // create a FIFO inside the source directory
            nix::unistd::mkfifo(
                &src.join("test.fifo"),
                nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
            )?;
            let summary = copy(
                &PROGRESS,
                &src,
                &dst,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: true,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            assert_eq!(summary.files_copied, 1);
            assert_eq!(summary.specials_skipped, 1);
            assert!(dst.join("file.txt").exists());
            assert!(!dst.join("test.fifo").exists());
            Ok(())
        }

        #[tokio::test]
        #[traced_test]
        async fn special_file_errors_without_skip_specials() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            let src = test_path.join("src_dir");
            let dst = test_path.join("dst_dir");
            tokio::fs::create_dir(&src).await?;
            tokio::fs::write(src.join("file.txt"), "hello").await?;
            let _listener = std::os::unix::net::UnixListener::bind(src.join("test.sock"))?;
            let result = copy(
                &PROGRESS,
                &src,
                &dst,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: false,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await;
            assert!(result.is_err());
            let err = result.unwrap_err();
            assert!(
                format!("{err:#}").contains("unsupported src file type"),
                "error should mention unsupported file type, got: {err:#}"
            );
            Ok(())
        }

        #[tokio::test]
        #[traced_test]
        async fn skip_specials_top_level_socket() -> Result<(), anyhow::Error> {
            let tmp_dir = testutils::setup_test_dir().await?;
            let test_path = tmp_dir.as_path();
            let src_socket = test_path.join("test.sock");
            let dst = test_path.join("dst.sock");
            let _listener = std::os::unix::net::UnixListener::bind(&src_socket)?;
            let summary = copy(
                &PROGRESS,
                &src_socket,
                &dst,
                &Settings {
                    reflink: copy_data::ReflinkMode::default(),
                    sparse: copy_data::SparsePolicy::default(),
                    local_copy_handoff: LocalCopyHandoff::default(),
                    cache_hints: copy_data::CacheHints::default(),
                    local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                    dereference: false,
                    fail_early: false,
                    overwrite: false,
                    overwrite_compare: filecmp::MetadataCmpSettings::default(),
                    overwrite_filter: None,
                    ignore_existing: false,
                    chunk_size: 0,
                    skip_specials: true,
                    remote_copy_buffer_size: 0,
                    filter: None,
                    dry_run: None,
                    delete: None,
                },
                &NO_PRESERVE_SETTINGS,
                false,
            )
            .await?;
            assert_eq!(summary.specials_skipped, 1);
            assert_eq!(summary.files_copied, 0);
            assert!(!dst.exists());
            Ok(())
        }
    }

    #[tokio::test]
    #[traced_test]
    async fn delete_protects_excluded_then_removes_with_delete_excluded()
    -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("foo");
        let dst = test_path.join("bar");
        copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        // a destination-only file that matches an exclude pattern
        tokio::fs::write(dst.join("keep.log"), b"protected").await?;

        let mut filter = crate::filter::FilterSettings::new();
        filter.add_exclude("*.log")?;

        // default --delete: keep.log is protected
        let mut settings = settings_with_delete(Some(delete_on()));
        settings.filter = Some(filter.clone());
        copy(
            &PROGRESS,
            &src,
            &dst,
            &settings,
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert!(
            dst.join("keep.log").exists(),
            "*.log must be protected by default"
        );

        // --delete-excluded: keep.log is removed
        let mut settings = settings_with_delete(Some(DeleteSettings {
            delete_excluded: true,
        }));
        settings.filter = Some(filter);
        copy(
            &PROGRESS,
            &src,
            &dst,
            &settings,
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert!(!dst.join("keep.log").exists());
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn delete_dry_run_reports_without_removing() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("foo");
        let dst = test_path.join("bar");
        copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        tokio::fs::write(dst.join("stale.txt"), b"junk").await?;

        let mut settings = settings_with_delete(Some(delete_on()));
        settings.dry_run = Some(crate::config::DryRunMode::Brief);
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings,
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;

        // the key invariant: dry-run must NOT remove anything
        assert!(
            dst.join("stale.txt").exists(),
            "dry-run must not remove anything"
        );
        // rm's dry-run does count would-be removals in files_removed
        assert_eq!(summary.rm_summary.files_removed, 1);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn delete_dry_run_does_not_scan_through_named_destination_symlink()
    -> Result<(), anyhow::Error> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("src");
        let outside = root.join("outside");
        let dst = root.join("dst");
        tokio::fs::create_dir_all(src.join("sub")).await?;
        tokio::fs::create_dir_all(outside.join("sub")).await?;
        tokio::fs::write(outside.join("sub/stale"), "OUTSIDE").await?;
        tokio::fs::symlink(&outside, &dst).await?;
        let mut settings = settings_with_delete(Some(delete_on()));
        settings.dry_run = Some(crate::config::DryRunMode::Brief);
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings,
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.rm_summary.files_removed, 0);
        assert_eq!(
            tokio::fs::read_to_string(outside.join("sub/stale")).await?,
            "OUTSIDE"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn dereferenced_delete_dry_run_scans_its_destination_subtree() -> Result<(), anyhow::Error>
    {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("src");
        let target = root.join("target");
        let dst = root.join("dst");
        tokio::fs::create_dir_all(&src).await?;
        tokio::fs::create_dir_all(&target).await?;
        tokio::fs::write(target.join("kept"), "SOURCE").await?;
        tokio::fs::symlink(&target, src.join("node")).await?;
        tokio::fs::create_dir_all(dst.join("node")).await?;
        tokio::fs::write(dst.join("node/stale"), "STALE").await?;
        let mut settings = settings_with_delete(Some(delete_on()));
        settings.dry_run = Some(crate::config::DryRunMode::Brief);
        settings.dereference = true;

        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings,
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;

        assert_eq!(summary.rm_summary.files_removed, 1);
        assert_eq!(summary.rm_summary.directories_removed, 0);
        assert!(dst.join("node/stale").exists());
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn delete_does_not_prune_when_source_unreadable() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("foo");
        let dst = test_path.join("bar");
        copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        tokio::fs::write(dst.join("stale.txt"), b"junk").await?;
        // make the source directory unreadable so enumeration fails
        let original = tokio::fs::metadata(&src).await?.permissions();
        tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o000)).await?;

        let result = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(Some(delete_on())),
            &DO_PRESERVE_SETTINGS,
            false,
        )
        .await;

        // restore permissions before asserting (so the temp dir cleans up)
        tokio::fs::set_permissions(&src, original).await?;

        assert!(result.is_err(), "unreadable source must error");
        assert!(
            dst.join("stale.txt").exists(),
            "destination must not be pruned when source enumeration fails"
        );
        Ok(())
    }

    // overwriting an existing regular file goes through fd-relative removal: the destination file
    // is removed (counted as a single `files_removed`) and recreated with the source content. This
    // exercises `remove_existing`'s `unlink_at` branch through the fd-based copy walk.
    #[tokio::test]
    #[traced_test]
    async fn overwrite_regular_file_removes_and_recreates_via_fd() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        let src_file = test_path.join("src.txt");
        let dst_file = test_path.join("dst.txt");
        // distinct sizes so the metadata comparison treats them as different and overwrite proceeds.
        tokio::fs::write(&src_file, "fresh source content").await?;
        tokio::fs::write(&dst_file, "old").await?;
        let summary = copy(
            &PROGRESS,
            &src_file,
            &dst_file,
            &Settings {
                reflink: copy_data::ReflinkMode::default(),
                sparse: copy_data::SparsePolicy::default(),
                local_copy_handoff: LocalCopyHandoff::default(),
                cache_hints: copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
                dereference: false,
                fail_early: false,
                overwrite: true, // <- exercises the overwrite removal path
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                overwrite_filter: None,
                ignore_existing: false,
                chunk_size: 0,
                skip_specials: false,
                remote_copy_buffer_size: 0,
                filter: None,
                dry_run: None,
                delete: None,
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        // the existing regular file was removed (fd-relative unlink_at) and the source recreated.
        assert_eq!(summary.files_copied, 1);
        assert_eq!(summary.rm_summary.files_removed, 1);
        assert_eq!(summary.rm_summary.symlinks_removed, 0);
        assert_eq!(summary.rm_summary.directories_removed, 0);
        let content = tokio::fs::read_to_string(&dst_file).await?;
        assert_eq!(content, "fresh source content");
        Ok(())
    }

    /// The admitted handle is the approved point-in-time metadata snapshot. A later same-type
    /// replacement does not force work when that snapshot already matches the destination.
    #[tokio::test]
    #[traced_test]
    async fn admitted_file_replacement_matching_destination_does_not_force_work()
    -> Result<(), anyhow::Error> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let dst = root.join("destination");
        tokio::fs::write(&src, "SELECTED-A").await?;
        tokio::fs::hard_link(&src, &dst).await?;

        let admission = testutils::AdmissionLimit::new().await;
        admission.set_files_in_flight(1);
        let src_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Source)
                .await?
                .into_tree(),
        );
        let dst_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Destination)
                .await?
                .into_tree(),
        );
        let selected = src_parent.child(std::ffi::OsStr::new("source")).await?;
        assert_eq!(selected.kind(), EntryKind::File);
        let permit = crate::walk::ensure_leaf_permit(PermitKind::OpenFile, None).await;
        let entry = AdmittedEntry::new(selected, permit);

        tokio::fs::remove_file(&src).await?;
        tokio::fs::write(&src, "CURRENT-BY-NAME-REPLACEMENT").await?;
        let mut settings = settings_with_delete(None);
        settings.overwrite = true;
        settings.overwrite_compare = filecmp::MetadataCmpSettings {
            size: true,
            ..Default::default()
        };

        let summary = admission
            .run_with_timeout(
                std::time::Duration::from_secs(20),
                copy_child(
                    &PROGRESS,
                    &src_parent,
                    Some(&dst_parent),
                    std::ffi::OsStr::new("source"),
                    &src,
                    &dst,
                    std::path::Path::new(""),
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                    DestinationContext::new(&dst),
                    entry,
                ),
            )
            .await
            .context("admitted replacement copy did not finish at a limit of one")??;
        let returned = admission
            .run_with_timeout(
                std::time::Duration::from_secs(20),
                throttle::open_file_permit(),
            )
            .await
            .context("admitted replacement copy did not return open-file capacity")?;
        drop(returned);

        assert_eq!(summary.files_unchanged, 1);
        assert_eq!(summary.files_copied, 0);
        assert_eq!(summary.rm_summary.files_removed, 0);
        assert_eq!(tokio::fs::read_to_string(&dst).await?, "SELECTED-A");
        Ok(())
    }

    /// An action planned from the admitted snapshot must be reconsidered when the opened payload
    /// has another identity. The payload fd's paired metadata can turn that replace into a skip.
    #[tokio::test]
    #[traced_test]
    async fn actionable_admitted_file_replacement_replans_against_opened_payload()
    -> Result<(), anyhow::Error> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let dst = root.join("destination");
        tokio::fs::write(&src, "SELECTED-A").await?;
        tokio::fs::write(&dst, "KEEP-ME").await?;

        let admission = testutils::AdmissionLimit::new().await;
        admission.set_files_in_flight(1);
        let src_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Source)
                .await?
                .into_tree(),
        );
        let dst_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Destination)
                .await?
                .into_tree(),
        );
        let selected = src_parent.child(std::ffi::OsStr::new("source")).await?;
        assert_eq!(selected.kind(), EntryKind::File);
        let permit = crate::walk::ensure_leaf_permit(PermitKind::OpenFile, None).await;
        let entry = AdmittedEntry::new(selected, permit);

        tokio::fs::remove_file(&src).await?;
        tokio::fs::write(&src, "PAYLOAD").await?;
        let mut settings = settings_with_delete(None);
        settings.overwrite = true;
        settings.overwrite_compare = filecmp::MetadataCmpSettings {
            size: true,
            ..Default::default()
        };

        let summary = admission
            .run_with_timeout(
                std::time::Duration::from_secs(20),
                copy_child(
                    &PROGRESS,
                    &src_parent,
                    Some(&dst_parent),
                    std::ffi::OsStr::new("source"),
                    &src,
                    &dst,
                    std::path::Path::new(""),
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                    DestinationContext::new(&dst),
                    entry,
                ),
            )
            .await
            .context("actionable admitted replacement did not finish at a limit of one")??;
        let returned = admission
            .run_with_timeout(
                std::time::Duration::from_secs(20),
                throttle::open_file_permit(),
            )
            .await
            .context("actionable admitted replacement did not return open-file capacity")?;
        drop(returned);

        assert_eq!(summary.files_unchanged, 1);
        assert_eq!(summary.files_copied, 0);
        assert_eq!(summary.rm_summary.files_removed, 0);
        assert_eq!(tokio::fs::read_to_string(&dst).await?, "KEEP-ME");
        Ok(())
    }

    // ── TOCTOU hardening: -L separability, swap-loop races, fd-budget ────────────────

    /// An included dry-run regular file needs only metadata: even when its payload cannot be
    /// opened, the preview reports the copy and its snapshotted size without error.
    #[tokio::test]
    #[traced_test]
    async fn dry_run_previews_an_included_unreadable_regular_file() -> Result<(), anyhow::Error> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let dst = root.join("destination");
        let contents = b"metadata is enough";
        tokio::fs::write(&src, contents).await?;
        tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o000)).await?;
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_include("source")?;
        let result = copy(
            &PROGRESS,
            &src,
            &dst,
            &Settings {
                filter: Some(filter),
                dry_run: Some(DryRunMode::Brief),
                ..settings_with_delete(None)
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await;
        tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o600)).await?;
        let summary = result?;
        assert_eq!(summary.files_copied, 1);
        assert_eq!(summary.bytes_copied, contents.len() as u64);
        assert!(!dst.exists(), "dry-run must not create the destination");
        Ok(())
    }

    /// An identical overwrite is a metadata-only no-op: an unreadable payload must not turn the
    /// skip into an error or disturb the destination.
    #[tokio::test]
    #[traced_test]
    async fn identical_overwrite_skips_an_unreadable_regular_file() -> Result<(), anyhow::Error> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let dst = root.join("destination");
        tokio::fs::write(&src, "SRC-NEW").await?;
        tokio::fs::write(&dst, "KEEP-ME").await?;
        tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o000)).await?;
        let result = copy(
            &PROGRESS,
            &src,
            &dst,
            &Settings {
                overwrite: true,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    ..Default::default()
                },
                ..settings_with_delete(None)
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await;
        tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o600)).await?;
        let summary = result?;
        assert_eq!(summary.files_unchanged, 1);
        assert_eq!(summary.files_copied, 0);
        assert_eq!(summary.rm_summary.files_removed, 0);
        assert_eq!(tokio::fs::read_to_string(&dst).await?, "KEEP-ME");
        Ok(())
    }

    /// `--ignore-existing` is a destination-only no-op: an admitted source that disappears after
    /// selection must not turn the skip into a source-open error.
    #[tokio::test]
    #[traced_test]
    async fn ignore_existing_skips_before_reopening_an_admitted_missing_source()
    -> Result<(), anyhow::Error> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let dst = root.join("destination");
        tokio::fs::write(&src, "SOURCE").await?;
        tokio::fs::write(&dst, "PRECIOUS").await?;

        let admission = testutils::AdmissionLimit::new().await;
        admission.set_files_in_flight(1);
        let src_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Source)
                .await?
                .into_tree(),
        );
        let dst_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Destination)
                .await?
                .into_tree(),
        );
        let permit = crate::walk::ensure_leaf_permit(PermitKind::OpenFile, None).await;
        let entry = crate::walk::classify_admitted_entry(
            &src_parent,
            std::ffi::OsStr::new("source"),
            permit,
        )
        .await?;
        tokio::fs::remove_file(&src).await?;

        let summary = run_with_open_file_cleanup(
            &admission,
            copy_child(
                &PROGRESS,
                &src_parent,
                Some(&dst_parent),
                std::ffi::OsStr::new("source"),
                &src,
                &dst,
                std::path::Path::new(""),
                &Settings {
                    ignore_existing: true,
                    ..settings_with_delete(None)
                },
                &NO_PRESERVE_SETTINGS,
                false,
                DestinationContext::new(&dst),
                entry,
            ),
        )
        .await??;

        assert_eq!(summary.files_unchanged, 1);
        assert_eq!(summary.files_copied, 0);
        assert_eq!(tokio::fs::read_to_string(&dst).await?, "PRECIOUS");
        Ok(())
    }

    /// A destination conflict is diagnosed before reopening an admitted source that has vanished.
    #[tokio::test]
    #[traced_test]
    async fn no_overwrite_reports_destination_conflict_before_an_admitted_missing_source()
    -> Result<(), anyhow::Error> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let dst = root.join("destination");
        tokio::fs::write(&src, "SOURCE").await?;
        tokio::fs::write(&dst, "PRECIOUS").await?;

        let admission = testutils::AdmissionLimit::new().await;
        admission.set_files_in_flight(1);
        let src_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Source)
                .await?
                .into_tree(),
        );
        let dst_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Destination)
                .await?
                .into_tree(),
        );
        let permit = crate::walk::ensure_leaf_permit(PermitKind::OpenFile, None).await;
        let entry = crate::walk::classify_admitted_entry(
            &src_parent,
            std::ffi::OsStr::new("source"),
            permit,
        )
        .await?;
        tokio::fs::remove_file(&src).await?;

        let error = run_with_open_file_cleanup(
            &admission,
            copy_child(
                &PROGRESS,
                &src_parent,
                Some(&dst_parent),
                std::ffi::OsStr::new("source"),
                &src,
                &dst,
                std::path::Path::new(""),
                &settings_with_delete(None),
                &NO_PRESERVE_SETTINGS,
                false,
                DestinationContext::new(&dst),
                entry,
            ),
        )
        .await?
        .expect_err("an existing destination without --overwrite must fail");

        let message = format!("{:#}", &error.source);
        assert!(
            message.contains("did you intend to specify --overwrite?"),
            "destination conflict lost precedence: {message}"
        );
        assert!(
            !message.contains("failed opening src file"),
            "source acquisition masked the destination conflict: {message}"
        );
        assert_eq!(tokio::fs::read_to_string(&dst).await?, "PRECIOUS");
        Ok(())
    }

    /// Dry-run `--ignore-existing` also decides the no-op before reopening an admitted source.
    #[tokio::test]
    #[traced_test]
    async fn dry_run_ignore_existing_skips_before_reopening_an_admitted_missing_source()
    -> Result<(), anyhow::Error> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let dst = root.join("destination");
        tokio::fs::write(&src, "SOURCE").await?;
        tokio::fs::write(&dst, "PRECIOUS").await?;

        let admission = testutils::AdmissionLimit::new().await;
        admission.set_files_in_flight(1);
        let src_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Source)
                .await?
                .into_tree(),
        );
        let permit = crate::walk::ensure_leaf_permit(PermitKind::OpenFile, None).await;
        let entry = crate::walk::classify_admitted_entry(
            &src_parent,
            std::ffi::OsStr::new("source"),
            permit,
        )
        .await?;
        tokio::fs::remove_file(&src).await?;

        let summary = run_with_open_file_cleanup(
            &admission,
            copy_child(
                &PROGRESS,
                &src_parent,
                None,
                std::ffi::OsStr::new("source"),
                &src,
                &dst,
                std::path::Path::new(""),
                &Settings {
                    ignore_existing: true,
                    dry_run: Some(DryRunMode::Brief),
                    ..settings_with_delete(None)
                },
                &NO_PRESERVE_SETTINGS,
                false,
                DestinationContext::new(&dst),
                entry,
            ),
        )
        .await??;

        assert_eq!(summary.files_unchanged, 1);
        assert_eq!(summary.files_copied, 0);
        assert_eq!(tokio::fs::read_to_string(&dst).await?, "PRECIOUS");
        Ok(())
    }

    /// Default non-dereference copy settings used by the TOCTOU/fd-budget tests below.
    /// `overwrite` is on so a fresh destination per iteration is never required to be empty.
    fn toctou_settings() -> Settings {
        Settings {
            reflink: copy_data::ReflinkMode::default(),
            sparse: copy_data::SparsePolicy::default(),
            local_copy_handoff: LocalCopyHandoff::default(),
            cache_hints: copy_data::CacheHints::default(),
            local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
            dereference: false,
            fail_early: false,
            overwrite: true,
            overwrite_compare: filecmp::MetadataCmpSettings {
                size: true,
                mtime: true,
                ..Default::default()
            },
            overwrite_filter: None,
            ignore_existing: false,
            chunk_size: 0,
            skip_specials: false,
            remote_copy_buffer_size: 0,
            filter: None,
            dry_run: None,
            delete: None,
        }
    }

    // Task 1.4: with `dereference == false`, a symlink in the source is copied as a symlink — the
    // non-dereference (fd-based) path is taken and `canonicalize` is never invoked. The
    // `debug_assert!(settings.dereference, ...)` guarding the canonicalize call is the actual
    // invariant guard (it would fire in debug/tests if a refactor reached it); this test exercises
    // that non-dereference symlink path end-to-end and proves the link is preserved as a link.
    #[tokio::test]
    #[traced_test]
    async fn non_dereference_copy_never_canonicalizes() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("src");
        let dst = test_path.join("dst");
        tokio::fs::create_dir(&src).await?;
        // a real file plus a symlink to it living inside the source tree.
        tokio::fs::write(src.join("real.txt"), "REAL_CONTENT").await?;
        tokio::fs::symlink("real.txt", src.join("link")).await?;
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &toctou_settings(),
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_copied, 1);
        assert_eq!(
            summary.symlinks_created, 1,
            "symlink must be copied as a symlink"
        );
        // the destination entry must itself be a symlink (non-deref path), not a dereferenced file.
        let link_md = tokio::fs::symlink_metadata(dst.join("link")).await?;
        assert!(
            link_md.file_type().is_symlink(),
            "with dereference == false the source symlink must remain a symlink in the destination"
        );
        // and its target text is preserved verbatim (it was never resolved/canonicalized).
        let target = tokio::fs::read_link(dst.join("link")).await?;
        assert_eq!(target, std::path::Path::new("real.txt"));
        Ok(())
    }

    #[tokio::test]
    async fn non_dereference_copy_preserves_outside_sentinel_symlink() -> anyhow::Result<()> {
        let tmp = testutils::create_temp_dir().await?;
        let sentinel = tmp.join("sentinel_secret");
        tokio::fs::write(&sentinel, "SENTINEL_SECRET_CONTENT").await?;
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::symlink(&sentinel, src.join("entry")).await?;
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &toctou_settings(),
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        let entry = dst.join("entry");
        assert!(tokio::fs::symlink_metadata(&entry).await?.is_symlink());
        assert_eq!(tokio::fs::read_link(&entry).await?, sentinel);
        assert_eq!(summary.files_copied, 0);
        assert_eq!(summary.bytes_copied, 0);
        assert_eq!(summary.symlinks_created, 1);
        Ok(())
    }

    #[tokio::test]
    async fn admitted_regular_source_replaced_by_symlink_fails_before_copy() -> anyhow::Result<()> {
        let root = testutils::create_temp_dir().await?;
        let src = root.join("source");
        let dst = root.join("destination");
        let sentinel = root.join("sentinel");
        tokio::fs::write(&src, "REAL_CONTENT").await?;
        tokio::fs::write(&sentinel, "SENTINEL_SECRET_CONTENT").await?;
        let admission = testutils::AdmissionLimit::new().await;
        admission.set_files_in_flight(1);
        let src_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Source)
                .await?
                .into_tree(),
        );
        let dst_parent = Arc::new(
            Dir::open_parent_dir(&root, congestion::Side::Destination)
                .await?
                .into_tree(),
        );
        let entry = crate::walk::classify_admitted_entry(
            &src_parent,
            std::ffi::OsStr::new("source"),
            crate::walk::ensure_leaf_permit(PermitKind::OpenFile, None).await,
        )
        .await?;
        // force the classification/open race rather than relying on swapper scheduling
        tokio::fs::remove_file(&src).await?;
        tokio::fs::symlink(&sentinel, &src).await?;
        let error = run_with_open_file_cleanup(
            &admission,
            copy_child(
                &PROGRESS,
                &src_parent,
                Some(&dst_parent),
                std::ffi::OsStr::new("source"),
                &src,
                &dst,
                std::path::Path::new(""),
                &toctou_settings(),
                &NO_PRESERVE_SETTINGS,
                false,
                DestinationContext::new(&dst),
                entry,
            ),
        )
        .await?
        .expect_err("the admitted regular-file open must reject a symlink");
        assert_eq!(
            error
                .source
                .root_cause()
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::raw_os_error),
            Some(libc::ELOOP),
            "the failure must come from the nofollow source open"
        );
        assert!(!dst.exists(), "no destination payload may be created");
        assert_eq!(
            tokio::fs::read_to_string(&sentinel).await?,
            "SENTINEL_SECRET_CONTENT"
        );
        Ok(())
    }

    // Task 1.5 helper: repeatedly swap `path` between a real regular file (content `REAL_CONTENT`)
    // and a symlink pointing at `sentinel`, using rename so each individual state is atomic. Two
    // staging names (a prepared symlink and the real file) live alongside `path` and are renamed
    // over it in a tight loop until `stop` is set. Runs on a dedicated OS thread (std::thread), so
    // it makes progress regardless of the tokio runtime's scheduling.
    fn spawn_file_symlink_swapper(
        dir: std::path::PathBuf,
        entry_name: &'static str,
        sentinel: std::path::PathBuf,
    ) -> crate::testutils::SwapperGuard {
        crate::testutils::SwapperGuard::spawn(move |stop| {
            let entry = dir.join(entry_name);
            let staged_real = dir.join("__staged_real");
            let staged_link = dir.join("__staged_link");
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                // prepare the real file at a staging name, then rename it over `entry`.
                let _ = std::fs::remove_file(&staged_real);
                if std::fs::write(&staged_real, b"REAL_CONTENT").is_err() {
                    continue;
                }
                let _ = std::fs::rename(&staged_real, &entry);
                // prepare a symlink-to-sentinel at the other staging name, then rename it over.
                let _ = std::fs::remove_file(&staged_link);
                let _ = std::os::unix::fs::symlink(&sentinel, &staged_link);
                let _ = std::fs::rename(&staged_link, &entry);
            }
        })
    }

    // Task 1.5 (a): final-component file<->symlink swap. While the copy runs, `src/sub/entry` is
    // rapidly flipped between a real regular file and a symlink to a sentinel outside the tree. The
    // copy may grab the real file, preserve the symlink itself, or catch a swap (error or skip),
    // but the sentinel's secret content must NEVER end up in the destination as data.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn file_symlink_swap_never_leaks_sentinel() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        // sentinel lives OUTSIDE the source tree with distinctive content.
        let sentinel = test_path.join("sentinel_secret");
        tokio::fs::write(&sentinel, "SENTINEL_SECRET_CONTENT").await?;
        let src = test_path.join("src");
        let sub = src.join("sub");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&sub).await?;
        tokio::fs::write(sub.join("entry"), "REAL_CONTENT").await?;

        let mut swapper = None;

        let settings = toctou_settings();
        let mut caught_swaps = 0usize;
        let mut copied_real = 0usize;
        let mut copied_symlinks = 0usize;
        for i in 0..200 {
            // establish a real-file control before the 199 concurrent swap attempts
            // the deterministic admitted-source test exercises the exact unsafe boundary
            if i == 1 {
                swapper = Some(spawn_file_symlink_swapper(
                    sub.clone(),
                    "entry",
                    sentinel.clone(),
                ));
            }
            let dst = test_path.join(format!("dst_{i}"));
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                copy(
                    &PROGRESS,
                    &src,
                    &dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                ),
            )
            .await
            .expect("copy must not hang under concurrent swapping");
            if i == 0 {
                result
                    .as_ref()
                    .expect("the stable regular-file control must succeed");
                assert_eq!(
                    tokio::fs::read(dst.join("sub/entry")).await?,
                    b"REAL_CONTENT"
                );
            }
            match result {
                Ok(_) => {}
                Err(_) => caught_swaps += 1, // a swap was caught mid-copy (failed closed)
            }
            // CORE ASSERTION: if a regular file landed at the destination, it is the real content —
            // never the sentinel's secret. The entry may instead be absent or a symlink.
            let entry_dst = dst.join("sub").join("entry");
            if let Ok(md) = tokio::fs::symlink_metadata(&entry_dst).await {
                if md.file_type().is_file() {
                    let content = tokio::fs::read_to_string(&entry_dst).await?;
                    assert_ne!(
                        content, "SENTINEL_SECRET_CONTENT",
                        "iteration {i}: sentinel content leaked into the destination as a regular file"
                    );
                    assert_eq!(
                        content, "REAL_CONTENT",
                        "iteration {i}: a regular destination file must hold the real content"
                    );
                    copied_real += 1;
                } else if md.file_type().is_symlink() {
                    assert_eq!(
                        tokio::fs::read_link(&entry_dst).await?,
                        sentinel,
                        "iteration {i}: a destination symlink must preserve the literal target"
                    );
                    copied_symlinks += 1;
                }
            }
            let _ = tokio::fs::remove_dir_all(&dst).await;
        }

        drop(swapper);
        // concurrent outcomes are diagnostic; the separate admitted-source test proves the boundary
        tracing::info!(
            "file/symlink swap: caught_swaps={caught_swaps}, copied_real={copied_real}, \
             copied_symlinks={copied_symlinks}"
        );
        Ok(())
    }

    // Task 1.5 (b): intermediate-directory swap. While the copy runs, `src/sub` is flipped between a
    // real directory (containing a real file) and a symlink to a directory outside the tree holding
    // a sentinel. open_dir uses O_NOFOLLOW, so the walk either descends the real directory or fails
    // closed — it must never follow the symlink and copy the outside sentinel.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn intermediate_dir_swap_never_follows_symlink() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        // an "outside" directory tree holding a sentinel file, reachable only via a symlink.
        let outside = test_path.join("outside_dir");
        tokio::fs::create_dir(&outside).await?;
        tokio::fs::write(outside.join("sentinel.txt"), "SENTINEL_SECRET_CONTENT").await?;
        let src = test_path.join("src");
        tokio::fs::create_dir(&src).await?;
        // the real `sub` directory with a real file inside.
        let real_sub = src.join("sub");
        tokio::fs::create_dir(&real_sub).await?;
        tokio::fs::write(real_sub.join("real.txt"), "REAL_CONTENT").await?;

        let swapper = {
            let src = src.clone();
            let outside = outside.clone();
            crate::testutils::SwapperGuard::spawn(move |stop| {
                let sub = src.join("sub");
                let staged_dir = src.join("__staged_sub_dir");
                let staged_link = src.join("__staged_sub_link");
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    // stage a real directory (with the real file) then rename it over `sub`.
                    let _ = std::fs::remove_dir_all(&staged_dir);
                    if std::fs::create_dir(&staged_dir).is_ok() {
                        let _ = std::fs::write(staged_dir.join("real.txt"), b"REAL_CONTENT");
                        // RENAME_EXCHANGE isn't available portably here; remove-then-rename. The
                        // window where `sub` is briefly absent is fine — the copy may error, which
                        // is an accepted failed-closed outcome.
                        let _ = std::fs::remove_dir_all(&sub);
                        let _ = std::fs::remove_file(&sub);
                        let _ = std::fs::rename(&staged_dir, &sub);
                    }
                    // stage a symlink to the outside dir, then swap it in over `sub`.
                    let _ = std::fs::remove_file(&staged_link);
                    if std::os::unix::fs::symlink(&outside, &staged_link).is_ok() {
                        let _ = std::fs::remove_dir_all(&sub);
                        let _ = std::fs::remove_file(&sub);
                        let _ = std::fs::rename(&staged_link, &sub);
                    }
                }
            })
        };

        let settings = toctou_settings();
        for i in 0..200 {
            let dst = test_path.join(format!("dst_{i}"));
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                copy(
                    &PROGRESS,
                    &src,
                    &dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                ),
            )
            .await
            .expect("copy must not hang under concurrent dir swapping");
            // CORE ASSERTION: the walk must never DESCEND through the symlink and copy the outside
            // tree's contents as data. Classify `dst/sub` WITHOUT following symlinks: if it is a
            // symlink, the link was copied verbatim (safe — `outside` was never read); if it is a
            // real directory, the copy descended a real `sub`, and the sentinel — which only ever
            // lived in `outside`, reachable solely via the symlink — must NOT have been reproduced
            // inside it. (`Path::exists` follows symlinks, so it would falsely "see" the sentinel
            // through a verbatim-copied symlink; `symlink_metadata` is the correct probe here.)
            // when `dst/sub` is a symlink it was copied verbatim (accepted failed-closed outcome,
            // `outside` was never read); only a REAL destination directory means the walk descended,
            // and then it must have descended the real `sub` — never the symlink into `outside`.
            let sub_dst = dst.join("sub");
            if let Ok(sub_md) = tokio::fs::symlink_metadata(&sub_dst).await
                && sub_md.file_type().is_dir()
            {
                let leaked = sub_dst.join("sentinel.txt");
                let leaked_is_real_file = tokio::fs::symlink_metadata(&leaked)
                    .await
                    .is_ok_and(|m| m.file_type().is_file());
                assert!(
                    !leaked_is_real_file,
                    "iteration {i}: intermediate-dir symlink was followed; the outside \
                     sentinel was copied into a real destination directory"
                );
                // a real `sub` directory copied from the real source holds the real file.
                let real_dst = sub_dst.join("real.txt");
                if let Ok(content) = tokio::fs::read_to_string(&real_dst).await {
                    assert_eq!(
                        content, "REAL_CONTENT",
                        "iteration {i}: copied file must hold real content"
                    );
                }
            }
            let _ = tokio::fs::remove_dir_all(&dst).await;
        }

        drop(swapper);
        Ok(())
    }

    // Task 1.5 (d): destination NON-EMPTY-directory overwrite removal under an intermediate-component
    // swap — the racy mirror of `test_remote_dest_overwrite_replaces_intermediate_symlink_in_tree`,
    // targeting the removal path B1 hardened. The source has regular files at `src/mid/deeper/subK`,
    // while the destination has NON-EMPTY directories at `dst/mid/deeper/subK`. A `--overwrite` copy
    // must therefore REMOVE those non-empty directories (`remove_existing` → ENOTEMPTY →
    // `rm::rm_child`) before creating the files. Concurrently, a swapper flips the INTERMEDIATE
    // component `dst/mid` between a real directory (holding `deeper/subK`) and a symlink to an
    // out-of-tree directory mirroring `deeper/subK/`, whose `subK/` each hold a sentinel.
    //
    // This is a fail-closed STRESS test: under the fd code the copy either descends a real `dst/mid`
    // and removes through the pinned `deeper` fd, or fails closed at the intermediate `make_dir`
    // O_NOFOLLOW when it observes the symlink — never escaping. CORE ASSERTION: no out-of-tree
    // sentinel is ever deleted, and the copy never hangs. (Because the walk fails closed at the
    // intermediate `make_dir` whenever it sees the symlink, this racy form rarely even reaches the
    // removal branch and does NOT reliably reproduce the path-based escape; the deterministic
    // `nonempty_dir_overwrite_removal_uses_pinned_fd_not_path` below is the regression-catcher that
    // FAILS when the branch is reverted to `rm::rm`.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dest_nonempty_dir_overwrite_removal_contained_under_intermediate_swap()
    -> Result<(), anyhow::Error> {
        const N: usize = 8;
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        // an out-of-tree tree mirroring `deeper/`, holding several non-empty `subK/` each guarding a
        // sentinel. A path-based rm(dst/mid/deeper/subK) through a `mid`->out_of_tree symlink would
        // delete out_of_tree/deeper/subK. Several targets widen the window: once `mid` flips
        // to a symlink mid-copy (after `deeper` was opened), every remaining path-based rm escapes.
        let out_of_tree = test_path.join("out_of_tree");
        let oot_deeper = out_of_tree.join("deeper");
        for k in 0..N {
            let oot_sub = oot_deeper.join(format!("sub{k}"));
            tokio::fs::create_dir_all(&oot_sub).await?;
            tokio::fs::write(oot_sub.join("sentinel.txt"), "SENTINEL").await?;
        }

        // source: src/mid/deeper/subK are regular FILES (so the copy must replace the dst dirs).
        let src = test_path.join("src");
        let src_deeper = src.join("mid").join("deeper");
        tokio::fs::create_dir_all(&src_deeper).await?;
        for k in 0..N {
            tokio::fs::write(src_deeper.join(format!("sub{k}")), "REAL_FILE_CONTENT").await?;
        }

        // destination root persists; the swapper owns the intermediate `dst/mid`.
        let dst = test_path.join("dst");
        tokio::fs::create_dir(&dst).await?;

        let swapper = {
            let dst = dst.clone();
            let out_of_tree = out_of_tree.clone();
            crate::testutils::SwapperGuard::spawn(move |stop| {
                let mid = dst.join("mid");
                let staged_dir = dst.join("__staged_mid_dir");
                let staged_link = dst.join("__staged_mid_link");
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    // stage a real `mid` directory holding `deeper/subK` as NON-EMPTY directories,
                    // then rename it over `mid`. This is the state in which the overwrite-removal
                    // branch fires (src has FILES at mid/deeper/subK, dst has non-empty dirs).
                    let _ = std::fs::remove_dir_all(&staged_dir);
                    let staged_deeper = staged_dir.join("deeper");
                    if std::fs::create_dir_all(&staged_deeper).is_ok() {
                        for k in 0..N {
                            let s = staged_deeper.join(format!("sub{k}"));
                            if std::fs::create_dir(&s).is_ok() {
                                let _ = std::fs::write(s.join("inner.txt"), b"INNER_CONTENT");
                            }
                        }
                        let _ = std::fs::remove_dir_all(&mid);
                        let _ = std::fs::remove_file(&mid);
                        let _ = std::fs::rename(&staged_dir, &mid);
                    }
                    // stage a symlink to the out-of-tree directory, then swap it in over `mid`.
                    let _ = std::fs::remove_file(&staged_link);
                    if std::os::unix::fs::symlink(&out_of_tree, &staged_link).is_ok() {
                        let _ = std::fs::remove_dir_all(&mid);
                        let _ = std::fs::remove_file(&mid);
                        let _ = std::fs::rename(&staged_link, &mid);
                    }
                }
            })
        };

        let settings = toctou_settings();
        for i in 0..200 {
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                copy(
                    &PROGRESS,
                    &src,
                    &dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                ),
            )
            .await
            .expect("copy must not hang under concurrent intermediate-component swapping");
            // CORE ASSERTION (every iteration, regardless of timing): no out-of-tree sentinel is
            // ever deleted. The fd-relative removal is contained to the pinned `dst/mid/deeper` fd
            // and its O_NOFOLLOW descent fails closed on a swapped-in symlink — it can never
            // re-resolve `dst/mid/deeper/subK` through a `mid`->out_of_tree symlink and delete
            // `out_of_tree/deeper/subK`.
            for k in 0..N {
                assert!(
                    oot_deeper
                        .join(format!("sub{k}"))
                        .join("sentinel.txt")
                        .exists(),
                    "iteration {i}: out-of-tree sentinel sub{k} was deleted — the non-empty-\
                     directory overwrite removal escaped the destination tree through a swapped \
                     intermediate symlink (path-based rm regression)"
                );
            }
        }

        drop(swapper);
        // sanity: the out-of-tree subtree itself also survived intact.
        assert!(
            oot_deeper.join("sub0").is_dir(),
            "out-of-tree sub directory must survive"
        );
        Ok(())
    }

    // deterministic companion to the racy test above: non-empty-directory overwrite removal acts
    // through the pinned parent fd, never by re-resolving the display path. We open the real parent
    // directory as `dst_parent`, classify its non-empty child, but pass a `dst_path` whose
    // intermediate component is an out-of-tree symlink. The fd-relative `rm_child` removes the real
    // child through the held fd and leaves the out-of-tree tree untouched; a path-based
    // `rm::rm(dst_path)` would follow the display path and delete the out-of-tree subtree.
    #[tokio::test]
    #[traced_test]
    async fn nonempty_dir_overwrite_removal_uses_pinned_fd_not_path() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();

        // the REAL destination tree: base/realdeeper/victim is a NON-EMPTY directory.
        let real_deeper = test_path.join("base").join("realdeeper");
        let real_victim = real_deeper.join("victim");
        tokio::fs::create_dir_all(&real_victim).await?;
        tokio::fs::write(real_victim.join("inner.txt"), "INNER").await?;

        // an out-of-tree tree the stale display path would resolve into. Its `victim/` holds a
        // sentinel; a path-based rm of the redirected path would delete it.
        let out_of_tree = test_path.join("out_of_tree");
        let oot_victim = out_of_tree.join("realdeeper").join("victim");
        tokio::fs::create_dir_all(&oot_victim).await?;
        tokio::fs::write(oot_victim.join("sentinel.txt"), "SENTINEL").await?;

        // the redirected display path: base/mid -> out_of_tree, so `mid/realdeeper/victim`
        // resolves to out_of_tree/realdeeper/victim by PATH, but the pinned fd points at the real
        // base/realdeeper.
        let mid_link = test_path.join("base").join("mid");
        tokio::fs::symlink(&out_of_tree, &mid_link).await?;
        let stale_dst_path = mid_link.join("realdeeper").join("victim");

        // open the REAL parent fd and classify the real non-empty child through it.
        let dst_parent =
            Arc::new(Dir::open_root_dir(&real_deeper, false, congestion::Side::Destination).await?);
        let victim_name: &OsStr = OsStr::new("victim");
        let dst_handle = dst_parent.child(victim_name).await?;
        assert_eq!(dst_handle.kind(), EntryKind::Dir);

        let settings = toctou_settings();
        let summary = remove_existing(
            &PROGRESS,
            &dst_parent,
            victim_name,
            &stale_dst_path,
            dst_handle.into_removal_snapshot(),
            &settings,
        )
        .await?;
        assert_eq!(
            summary.directories_removed, 1,
            "the real non-empty victim directory should have been removed via the pinned fd"
        );

        // the real child was removed through the held fd...
        assert!(
            !real_victim.exists(),
            "the real non-empty victim should have been removed through the pinned parent fd"
        );
        // ...and the out-of-tree subtree (which the stale path resolves into) was NOT touched.
        assert!(
            oot_victim.join("sentinel.txt").exists(),
            "out-of-tree sentinel was deleted — removal re-resolved the display path through the \
             intermediate symlink instead of using the pinned fd (path-based rm regression)"
        );
        Ok(())
    }

    // regression: `is_fresh` is an optimization hint ("we just created the parent directory, so it
    // must be empty"), not an enforceable invariant. a concurrent writer can populate a directory we
    // believe we just created: another source operand of the SAME invocation whose destination
    // aliases ours (`rcp A/x B/x dst/` maps both operands to `dst/x` and dispatches them
    // concurrently), a second `rcp` process, or a destination filesystem that folds two source names
    // onto one. passing `is_fresh = true` below while `dst`/`dst/sub` already exist reproduces that
    // race deterministically, without needing actual concurrency.
    #[tokio::test]
    async fn copies_into_a_fresh_marked_destination_another_writer_populated()
    -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let src = tmp.join("src");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(src.join("sub")).await?;
        tokio::fs::write(src.join("sub").join("a.txt"), "a").await?;
        // dst and dst/sub already exist (someone got there first).
        let dst = tmp.join("dst");
        tokio::fs::create_dir(&dst).await?;
        tokio::fs::create_dir(dst.join("sub")).await?;
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(None),
            &NO_PRESERVE_SETTINGS,
            true, // caller believes it is fresh
        )
        .await?;
        assert_eq!(summary.directories_created, 0);
        assert_eq!(summary.directories_unchanged, 2);
        assert_eq!(summary.files_copied, 1);
        assert_eq!(
            tokio::fs::read_to_string(dst.join("sub").join("a.txt")).await?,
            "a"
        );
        Ok(())
    }

    // a reused directory's children must receive `is_fresh: false` rather than inheriting the
    // caller's stale belief. This becomes observable when a child leaf already conflicts with the
    // source: with `dst/sub/a.txt` pre-existing here, a leaked `is_fresh == true` would skip the
    // conflict-check/overwrite block in `copy_file_fd` and fail on `create_file`'s `O_EXCL` instead
    // of overwriting.
    #[tokio::test]
    async fn stale_fresh_hint_overwrites_preexisting_file() -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let src = tmp.join("src");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(src.join("sub")).await?;
        tokio::fs::write(src.join("sub").join("a.txt"), "new").await?;
        let dst = tmp.join("dst");
        tokio::fs::create_dir(&dst).await?;
        tokio::fs::create_dir(dst.join("sub")).await?;
        tokio::fs::write(dst.join("sub").join("a.txt"), "old-content-differs").await?;
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings_with_delete(Some(delete_on())), // --delete implies --overwrite
            &NO_PRESERVE_SETTINGS,
            true, // caller believes it is fresh, but another writer got here first
        )
        .await?;
        assert_eq!(summary.files_copied, 1);
        assert_eq!(
            tokio::fs::read_to_string(dst.join("sub").join("a.txt")).await?,
            "new"
        );
        Ok(())
    }

    // the tests below cover the FILE sibling of the stale-hint problem: the caller passes
    // `is_fresh = true` (the parent directory was just created, so it is presumed empty) while the
    // destination file already exists, because another writer got there first. a file operand is the
    // most direct way to reach `copy_file_fd` with `is_fresh == true` — it is also a real production
    // shape, since `rlink` delegates a single file to `copy_child` with the freshness of the
    // directory it just created. every conflict decision (`--overwrite`, `--ignore-existing`, an
    // identical file under `--overwrite-compare`, and the no-`--overwrite` error) must be reached
    // from here, not just from the `!is_fresh` route.

    #[tokio::test]
    async fn overwrites_a_pre_existing_file_in_a_fresh_marked_destination()
    -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let src_file = tmp.join("src.txt");
        let dst_file = tmp.join("dst.txt");
        // distinct sizes so the metadata comparison treats them as different and overwrite proceeds.
        tokio::fs::write(&src_file, "fresh source content").await?;
        tokio::fs::write(&dst_file, "old").await?;
        let summary = copy(
            &PROGRESS,
            &src_file,
            &dst_file,
            &Settings {
                overwrite: true,
                ..settings_with_delete(None)
            },
            &NO_PRESERVE_SETTINGS,
            true, // caller believes it is fresh, but another writer got here first
        )
        .await?;
        assert_eq!(summary.files_copied, 1);
        assert_eq!(summary.rm_summary.files_removed, 1);
        assert_eq!(
            tokio::fs::read_to_string(&dst_file).await?,
            "fresh source content"
        );
        Ok(())
    }

    #[tokio::test]
    async fn ignores_a_pre_existing_file_in_a_fresh_marked_destination() -> Result<(), anyhow::Error>
    {
        let tmp = testutils::create_temp_dir().await?;
        let src_file = tmp.join("src.txt");
        let dst_file = tmp.join("dst.txt");
        tokio::fs::write(&src_file, "fresh source content").await?;
        tokio::fs::write(&dst_file, "old").await?;
        let summary = copy(
            &PROGRESS,
            &src_file,
            &dst_file,
            &Settings {
                ignore_existing: true,
                ..settings_with_delete(None)
            },
            &NO_PRESERVE_SETTINGS,
            true,
        )
        .await?;
        assert_eq!(summary.files_unchanged, 1);
        assert_eq!(summary.files_copied, 0);
        assert_eq!(summary.rm_summary.files_removed, 0);
        assert_eq!(tokio::fs::read_to_string(&dst_file).await?, "old");
        Ok(())
    }

    // `--overwrite` with a destination the comparison deems identical must leave it alone rather
    // than remove and rewrite it. compares on size only so the fixture doesn't have to match mtimes.
    #[tokio::test]
    async fn skips_an_identical_pre_existing_file_in_a_fresh_marked_destination()
    -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let src_file = tmp.join("src.txt");
        let dst_file = tmp.join("dst.txt");
        tokio::fs::write(&src_file, "abc").await?;
        tokio::fs::write(&dst_file, "xyz").await?;
        let summary = copy(
            &PROGRESS,
            &src_file,
            &dst_file,
            &Settings {
                overwrite: true,
                overwrite_compare: filecmp::MetadataCmpSettings {
                    size: true,
                    ..Default::default()
                },
                ..settings_with_delete(None)
            },
            &NO_PRESERVE_SETTINGS,
            true,
        )
        .await?;
        assert_eq!(summary.files_unchanged, 1);
        assert_eq!(summary.files_copied, 0);
        assert_eq!(summary.rm_summary.files_removed, 0);
        // untouched: an identical destination is not removed and recreated.
        assert_eq!(tokio::fs::read_to_string(&dst_file).await?, "xyz");
        Ok(())
    }

    // without `--overwrite` the conflict is still an error — but it must be the actionable one that
    // names the flag, not the raw `EEXIST` from `create_file`'s `O_EXCL`.
    #[tokio::test]
    async fn reports_missing_overwrite_for_a_pre_existing_file_in_a_fresh_marked_destination()
    -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let src_file = tmp.join("src.txt");
        let dst_file = tmp.join("dst.txt");
        tokio::fs::write(&src_file, "fresh source content").await?;
        tokio::fs::write(&dst_file, "old").await?;
        let error = copy(
            &PROGRESS,
            &src_file,
            &dst_file,
            &settings_with_delete(None), // neither --overwrite nor --ignore-existing
            &NO_PRESERVE_SETTINGS,
            true,
        )
        .await
        .expect_err("a pre-existing destination without --overwrite must fail");
        let message = format!("{:#}", &error.source);
        assert!(
            message.contains("did you intend to specify --overwrite?"),
            "expected the actionable overwrite error, got: {message}"
        );
        // and the destination is left exactly as it was.
        assert_eq!(tokio::fs::read_to_string(&dst_file).await?, "old");
        Ok(())
    }

    // the `!is_fresh` counterpart of `ignores_a_pre_existing_file_in_a_fresh_marked_destination`:
    // `--ignore-existing` on a real (non-dry-run) local file copy had no coverage here, only in
    // dry-run and remote tests. pins that the route the helper is shared with keeps its behavior.
    #[tokio::test]
    async fn ignores_a_pre_existing_file_when_the_destination_is_not_fresh()
    -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let src_file = tmp.join("src.txt");
        let dst_file = tmp.join("dst.txt");
        tokio::fs::write(&src_file, "fresh source content").await?;
        tokio::fs::write(&dst_file, "old").await?;
        let summary = copy(
            &PROGRESS,
            &src_file,
            &dst_file,
            &Settings {
                ignore_existing: true,
                ..settings_with_delete(None)
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(summary.files_unchanged, 1);
        assert_eq!(summary.files_copied, 0);
        assert_eq!(tokio::fs::read_to_string(&dst_file).await?, "old");
        Ok(())
    }

    // the source must open successfully before the destination is unlinked. an unreadable source
    // deterministically exercises the interval after planning but before mutation, and must leave
    // the destination intact. The same ordering covers cancellation and a long `--iops-throttle`
    // wait, neither of which is injectable here.
    #[tokio::test]
    async fn overwrite_keeps_the_destination_when_the_source_cannot_be_opened()
    -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let src = tmp.join("src");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::write(src.join("a.txt"), "new content").await?;
        // unreadable source file; the parent directory stays traversable so the walk still
        // classifies it and the copy still plans to replace the destination.
        tokio::fs::set_permissions(src.join("a.txt"), std::fs::Permissions::from_mode(0o000))
            .await?;
        let dst = tmp.join("dst");
        tokio::fs::create_dir(&dst).await?;
        // different size, so `--overwrite-compare` says the destination differs and must go.
        tokio::fs::write(dst.join("a.txt"), "PRECIOUS").await?;
        let error = copy(
            &PROGRESS,
            &src,
            &dst,
            &Settings {
                overwrite: true,
                ..settings_with_delete(None)
            },
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await
        .expect_err("an unreadable source must fail the copy");
        let message = format!("{:#}", &error.source);
        assert!(
            message.contains("failed opening src file"),
            "expected the source open to be the failure; got: {message}"
        );
        assert_eq!(
            tokio::fs::read_to_string(dst.join("a.txt")).await?,
            "PRECIOUS",
            "the destination must survive a copy that never got far enough to replace it"
        );
        assert_eq!(
            error.summary.rm_summary.files_removed, 0,
            "nothing was removed, and the summary must say so"
        );
        Ok(())
    }

    #[test]
    fn fresh_copy_handoff_removes_one_submission_per_file() -> anyhow::Result<()> {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .max_blocking_threads(32)
            .enable_all()
            .build()?
            .block_on(async {
                let limits = testutils::AdmissionLimit::new().await;
                let tmp = tempfile::tempdir()?;
                let source = tmp.path().join("source");
                std::fs::create_dir(&source)?;
                let mut config = crate::filegen::FileGenConfig::new(&source, vec![4], 32, 1000);
                config.leaf_files = true;
                let generated = crate::filegen::filegen(&PROGRESS, &config).await?;
                assert_eq!(generated.files_created, 128);
                let settings = Settings {
                    reflink: crate::copy_data::ReflinkMode::Never,
                    ..settings_with_delete(None)
                };
                for concurrency in [8, 32] {
                    limits.set_files_in_flight(concurrency);
                    let policies = [LocalCopyHandoff::default(), LocalCopyHandoff::Never, LocalCopyHandoff::Fresh];
                    let mut counts = [0; 3];
                    // rotate the production policies; no timing or cache-state conclusion follows
                    for index in if concurrency == 8 { [0, 1, 2] } else { [2, 1, 0] } {
                        let settings = Settings { local_copy_handoff: policies[index], ..settings.clone() };
                        let destination = tmp.path().join(format!("copy-{concurrency}-{index}"));
                        let observer = testutils::BlockingSubmissions::start();
                        let summary = limits.run_with_timeout(std::time::Duration::from_secs(30), copy(
                            &PROGRESS, &source, &destination, &settings, &NO_PRESERVE_SETTINGS, false,
                        )).await??;
                        counts[index] = observer.count();
                        drop(observer);
                        assert_eq!(summary.files_copied, 128);
                        assert_eq!(summary.bytes_copied, 128_000);
                        assert_eq!(std::fs::read_dir(&destination)?.count(), 4);
                        for dir in 0..4 {
                            assert_eq!(std::fs::read_dir(destination.join(format!("dir{dir}")))?.count(), 32);
                            for file in 0..32 {
                                let relative = format!("dir{dir}/file{file}");
                                assert_eq!(std::fs::read(source.join(&relative))?, std::fs::read(destination.join(&relative))?);
                                assert_eq!(std::fs::metadata(source.join(&relative))?.permissions(), std::fs::metadata(destination.join(&relative))?.permissions());
                            }
                        }
                    }
                    let [default, never, fresh] = counts;
                    assert_eq!(default, fresh, "the default joins creation and copying");
                    assert_eq!(never - fresh, 128, "one saved submission per copied file");
                    println!("handoff submission fixture: files=128 bytes_per_file=1000 workers=4 blocking=32 concurrency={concurrency} default={default} never={never} fresh={fresh}");
                }
                anyhow::Ok(())
            })
    }

    // the option works only if the limit in the settings is the one the copying thread applies.
    // one blocking thread that never retires, so the thread asked afterwards is the one that copied
    #[test]
    fn the_buffer_retention_limit_of_the_settings_reaches_the_copying_thread() -> anyhow::Result<()>
    {
        use crate::copy_data::BufferRetentionLimit;
        const LEN: usize = 64 * 1024;
        for handoff in [LocalCopyHandoff::Never, LocalCopyHandoff::Fresh] {
            for (limit, kept) in [
                (BufferRetentionLimit::default(), LEN),
                (BufferRetentionLimit(LEN), LEN),
                (BufferRetentionLimit(LEN - 1), 0),
                (BufferRetentionLimit(0), 0),
            ] {
                tokio::runtime::Builder::new_current_thread()
                    .max_blocking_threads(1)
                    .thread_keep_alive(std::time::Duration::from_hours(1))
                    .enable_all()
                    .build()?
                    .block_on(async {
                        let tmp = tempfile::tempdir()?;
                        let source = tmp.path().join("source");
                        let destination = tmp.path().join("destination");
                        std::fs::write(&source, vec![7; LEN])?;
                        let settings = Settings {
                            reflink: crate::copy_data::ReflinkMode::Never,
                            local_copy_handoff: handoff,
                            local_copy_buffer_retention_limit: limit,
                            ..settings_with_delete(None)
                        };
                        let summary = copy(
                            &PROGRESS,
                            &source,
                            &destination,
                            &settings,
                            &NO_PRESERVE_SETTINGS,
                            false,
                        )
                        .await?;
                        assert_eq!(summary.files_copied, 1);
                        assert_eq!(std::fs::read(&destination)?, vec![7; LEN]);
                        let kept_by_the_thread =
                            tokio::task::spawn_blocking(|| crate::copy_data::kept_buffer().1)
                                .await?;
                        assert_eq!(kept_by_the_thread, kept, "{handoff:?} {limit:?}");
                        anyhow::Ok(())
                    })?;
            }
        }
        Ok(())
    }

    async fn assert_conflict_retry_keeps_the_original_source(acl: bool) -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;
        use testutils::acl::{get_xattr_at, permissive_acl, restrictive_access_acl, set_xattr_at};
        let acl_name = c"system.posix_acl_access";
        for handoff in [LocalCopyHandoff::Never, LocalCopyHandoff::Fresh] {
            let tmp = tempfile::tempdir()?;
            let source = tmp.path().join("source");
            let destination = tmp.path().join("destination");
            std::fs::write(&source, b"original payload")?;
            std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o751))?;
            let original_acl = acl.then(restrictive_access_acl);
            if let Some(blob) = &original_acl {
                set_xattr_at(&source, acl_name, blob);
            }
            let original_mode = std::fs::metadata(&source)?.permissions().mode() & 0o7777;
            std::fs::write(&destination, b"old")?;
            let source_parent =
                Arc::new(Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?);
            let destination_parent = Arc::new(
                Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?,
            );
            let current =
                CurrentRegular::open(&source_parent, OsStr::new("source"), &source).await?;
            std::fs::rename(&source, tmp.path().join("original"))?;
            std::fs::write(&source, b"replacement")?;
            std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o600))?;
            if acl {
                set_xattr_at(&source, acl_name, &permissive_acl());
                assert_ne!(get_xattr_at(&source, acl_name), original_acl);
            }
            let settings = Settings {
                local_copy_handoff: handoff,
                overwrite: true,
                reflink: crate::copy_data::ReflinkMode::Never,
                ..settings_with_delete(None)
            };
            let mut preservation = preserve::preserve_all();
            preservation.file.acl = acl;
            let summary = copy_current_regular(
                &PROGRESS,
                &source_parent,
                &destination_parent,
                OsStr::new("destination"),
                &destination,
                &source,
                current,
                FilePlan::Vacant,
                &settings,
                &preservation,
                &DestinationContext::parent(None),
            )
            .await?;
            assert_eq!(summary.files_copied, 1);
            assert_eq!(summary.bytes_copied, 16);
            assert_eq!(summary.rm_summary.files_removed, 1);
            assert_eq!(std::fs::read(&destination)?, b"original payload");
            assert_eq!(
                std::fs::metadata(&destination)?.permissions().mode() & 0o7777,
                original_mode
            );
            if let Some(blob) = original_acl {
                assert_eq!(get_xattr_at(&destination, acl_name), Some(blob));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn conflict_retry_keeps_the_original_source_descriptor_without_acl_preservation()
    -> anyhow::Result<()> {
        assert_conflict_retry_keeps_the_original_source(false).await
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn conflict_retry_keeps_the_original_source_descriptor_with_acl_preservation()
    -> anyhow::Result<()> {
        assert_conflict_retry_keeps_the_original_source(true).await
    }

    #[tokio::test]
    async fn failed_source_acl_read_keeps_the_existing_destination_intact() -> anyhow::Result<()> {
        use std::os::fd::AsRawFd as _;
        for handoff in [LocalCopyHandoff::Never, LocalCopyHandoff::Fresh] {
            let tmp = tempfile::tempdir()?;
            let source = tmp.path().join("source");
            let destination = tmp.path().join("destination");
            std::fs::write(&source, b"new payload")?;
            std::fs::write(&destination, b"old payload")?;
            let original_destination = std::fs::metadata(&destination)?;
            let source_parent =
                Arc::new(Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?);
            let destination_parent = Arc::new(
                Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?,
            );
            let current =
                CurrentRegular::open(&source_parent, OsStr::new("source"), &source).await?;
            let identity = testutils::FdIdentityProbe::capture(current.file.as_raw_fd())?;
            let failure = testutils::BlockingPathGate::fail_once(&source, libc::EIO);
            let plan = FilePlan::Replace(
                destination_parent
                    .child(OsStr::new("destination"))
                    .await?
                    .into_removal_snapshot(),
            );
            let settings = Settings {
                local_copy_handoff: handoff,
                overwrite: true,
                ..settings_with_delete(None)
            };
            let mut preservation = preserve::preserve_all();
            preservation.file.acl = true;
            let error = copy_current_regular(
                &PROGRESS,
                &source_parent,
                &destination_parent,
                OsStr::new("destination"),
                &destination,
                &source,
                current,
                plan,
                &settings,
                &preservation,
                &DestinationContext::parent(None),
            )
            .await
            .expect_err("ACL failure must precede destination removal");
            assert!(
                error.source.to_string().contains("failed reading ACLs"),
                "unexpected copy error: {error:?}"
            );
            assert_eq!(
                error
                    .source
                    .root_cause()
                    .downcast_ref::<std::io::Error>()
                    .and_then(std::io::Error::raw_os_error),
                Some(libc::EIO)
            );
            assert_eq!(error.summary.files_copied, 0);
            assert_eq!(error.summary.bytes_copied, 0);
            assert_eq!(error.summary.rm_summary.files_removed, 0);
            assert!(identity.original_is_closed()?);
            assert_eq!(std::fs::read(&destination)?, b"old payload");
            let remaining = std::fs::metadata(&destination)?;
            assert_eq!(
                std::os::unix::fs::MetadataExt::ino(&remaining),
                std::os::unix::fs::MetadataExt::ino(&original_destination)
            );
            assert_eq!(remaining.permissions(), original_destination.permissions());
            assert_eq!(remaining.modified()?, original_destination.modified()?);
            assert_eq!(failure.hit_count(), 1);
            // the same path succeeds after the one-shot error, while its gate remains installed
            let (file, _) = safedir::read_acls_owned(
                std::fs::File::open(&source)?,
                congestion::Side::Source,
                false,
            )
            .await?;
            drop(file);
            assert_eq!(failure.hit_count(), 2);
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_data_copy_keeps_the_created_file_owner_only() -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;
        let tmp = tempfile::tempdir()?;
        let source = tmp.path().join("source");
        let destination = tmp.path().join("destination");
        std::fs::write(&source, b"payload")?;
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o755))?;
        let source_parent =
            Arc::new(Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?);
        let destination_parent =
            Arc::new(Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?);
        let mut current =
            CurrentRegular::open(&source_parent, OsStr::new("source"), &source).await?;
        // retain valid regular-file metadata but force the data read to fail after creation
        current.file = std::fs::OpenOptions::new().write(true).open(&source)?;
        let settings = Settings {
            local_copy_handoff: LocalCopyHandoff::Fresh,
            reflink: crate::copy_data::ReflinkMode::Never,
            ..settings_with_delete(None)
        };
        let error = copy_current_regular(
            &PROGRESS,
            &source_parent,
            &destination_parent,
            OsStr::new("destination"),
            &destination,
            &source,
            current,
            FilePlan::Vacant,
            &settings,
            &preserve::preserve_all(),
            &DestinationContext::parent(None),
        )
        .await
        .expect_err("an unreadable payload descriptor must fail the data copy");
        assert_eq!(
            error
                .source
                .root_cause()
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::raw_os_error),
            Some(libc::EBADF),
        );
        assert_eq!(error.summary.files_copied, 0);
        assert_eq!(error.summary.bytes_copied, 0);
        let metadata = std::fs::metadata(&destination)?;
        assert_eq!(metadata.permissions().mode() & 0o7777, 0o600);
        assert_eq!(metadata.len(), 0);
        Ok(())
    }

    // `execute_dst_plan` is the ONLY mutating step, and it accumulates rather than overwrites: a
    // copy can plan the slot twice — once up front, then again after `create_file` reports it
    // refilled by a competing writer — and the first removal has to survive into the totals.
    #[tokio::test]
    async fn executing_a_second_replace_keeps_the_first_removal_in_the_totals()
    -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        tokio::fs::write(tmp.join("victim.txt"), "0123456").await?; // 7 bytes
        let dst_parent =
            Arc::new(Dir::open_root_dir(&tmp, false, congestion::Side::Destination).await?);
        let victim: &OsStr = OsStr::new("victim.txt");
        let plan = FilePlan::Replace(dst_parent.child(victim).await?.into_removal_snapshot());
        // as if an earlier removal had already happened in this same copy.
        let mut copy_summary = Summary {
            rm_summary: RmSummary {
                files_removed: 1,
                bytes_removed: 10,
                ..Default::default()
            },
            ..Default::default()
        };
        execute_dst_plan(
            &PROGRESS,
            &dst_parent,
            victim,
            &tmp.join("victim.txt"),
            plan,
            &settings_with_delete(None),
            &mut copy_summary,
            &DestinationContext::parent(Some(Arc::clone(&dst_parent))),
        )
        .await?;
        assert_eq!(copy_summary.rm_summary.files_removed, 2);
        assert_eq!(copy_summary.rm_summary.bytes_removed, 17);
        assert!(!tmp.join("victim.txt").exists(), "the entry was unlinked");
        // and `Vacant` must be a genuine no-op on the same summary.
        execute_dst_plan(
            &PROGRESS,
            &dst_parent,
            victim,
            &tmp.join("victim.txt"),
            FilePlan::Vacant,
            &settings_with_delete(None),
            &mut copy_summary,
            &DestinationContext::parent(Some(Arc::clone(&dst_parent))),
        )
        .await?;
        assert_eq!(copy_summary.rm_summary.files_removed, 2);
        Ok(())
    }

    // a competing writer may replace the planned entry before execution. overwrite removes the
    // current contained entry, while its accounting retains the metadata captured during planning.
    #[tokio::test]
    async fn executing_a_swapped_replace_removes_the_current_entry_and_keeps_earlier_totals()
    -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        tokio::fs::write(tmp.join("victim.txt"), "original").await?;
        let dst_parent =
            Arc::new(Dir::open_root_dir(&tmp, false, congestion::Side::Destination).await?);
        let victim: &OsStr = OsStr::new("victim.txt");
        let plan = FilePlan::Replace(dst_parent.child(victim).await?.into_removal_snapshot());
        // a competing writer swaps in a different inode under the same name after we planned.
        tokio::fs::remove_file(tmp.join("victim.txt")).await?;
        tokio::fs::write(tmp.join("victim.txt"), "someone else's file").await?;
        let mut copy_summary = Summary {
            rm_summary: RmSummary {
                files_removed: 1,
                bytes_removed: 10,
                ..Default::default()
            },
            ..Default::default()
        };
        execute_dst_plan(
            &PROGRESS,
            &dst_parent,
            victim,
            &tmp.join("victim.txt"),
            plan,
            &settings_with_delete(None),
            &mut copy_summary,
            &DestinationContext::parent(Some(Arc::clone(&dst_parent))),
        )
        .await?;
        assert_eq!(copy_summary.rm_summary.files_removed, 2);
        assert_eq!(copy_summary.rm_summary.bytes_removed, 18);
        assert!(
            !tmp.join("victim.txt").exists(),
            "overwrite removes the entry currently occupying the contained slot"
        );
        Ok(())
    }

    #[tokio::test]
    async fn file_plan_swapped_to_symlink_unlinks_the_slot_and_keeps_file_snapshot_accounting()
    -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let dst = tmp.join("dst");
        tokio::fs::create_dir(&dst).await?;
        let victim_path = dst.join("victim.txt");
        let sentinel_path = tmp.join("sentinel.txt");
        tokio::fs::write(&victim_path, "original").await?;
        tokio::fs::write(&sentinel_path, "keep me").await?;
        let dst_parent =
            Arc::new(Dir::open_root_dir(&dst, false, congestion::Side::Destination).await?);
        let victim: &OsStr = OsStr::new("victim.txt");
        let plan = FilePlan::Replace(dst_parent.child(victim).await?.into_removal_snapshot());

        // a competing writer replaces the planned file with a link to an external target.
        tokio::fs::remove_file(&victim_path).await?;
        tokio::fs::symlink(&sentinel_path, &victim_path).await?;

        let mut copy_summary = Summary::default();
        execute_dst_plan(
            &PROGRESS,
            &dst_parent,
            victim,
            &victim_path,
            plan,
            &settings_with_delete(None),
            &mut copy_summary,
            &DestinationContext::parent(Some(Arc::clone(&dst_parent))),
        )
        .await?;

        assert!(
            tokio::fs::symlink_metadata(&victim_path).await.is_err(),
            "overwrite must unlink the replacement symlink"
        );
        assert_eq!(tokio::fs::read_to_string(&sentinel_path).await?, "keep me");
        assert_eq!(copy_summary.rm_summary.files_removed, 1);
        assert_eq!(copy_summary.rm_summary.symlinks_removed, 0);
        assert_eq!(copy_summary.rm_summary.bytes_removed, 8);
        Ok(())
    }

    // the pure half of the same accounting rule: when the retry's plan says SKIP, a removal the
    // copy already performed still has to reach the summary the caller returns.
    #[test]
    fn a_skip_keeps_an_earlier_removal_in_the_totals() {
        let copy_summary = Summary {
            rm_summary: RmSummary {
                files_removed: 1,
                bytes_removed: 10,
                ..Default::default()
            },
            ..Default::default()
        };
        let skip = Summary {
            files_unchanged: 1,
            ..Default::default()
        };
        let summary = skip_summary(skip, &copy_summary);
        assert_eq!(summary.files_unchanged, 1);
        assert_eq!(summary.rm_summary.files_removed, 1);
        assert_eq!(summary.rm_summary.bytes_removed, 10);
    }

    // the two tests below are NOT regression tests for the file fix above — they PASS on the code
    // that preceded it, and that is the point. `copy_symlink_fd` never consults `is_fresh` in its
    // create path: it attempts `symlink_at` unconditionally and resolves any `AlreadyExists` through
    // the normal ignore-existing / overwrite logic, which is the shape `copy_file_fd` was changed to
    // adopt. these pin that the symlink sibling stays immune to a stale freshness hint, so a later
    // refactor that teaches its `AlreadyExists` branch to trust `is_fresh` fails here instead of
    // silently reintroducing the file bug on the symlink path.

    #[tokio::test]
    async fn stale_fresh_hint_overwrites_preexisting_symlink() -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let src_link = tmp.join("src.link");
        let dst_link = tmp.join("dst.link");
        tokio::fs::symlink("target-a", &src_link).await?;
        tokio::fs::symlink("target-b", &dst_link).await?;
        let summary = copy(
            &PROGRESS,
            &src_link,
            &dst_link,
            &Settings {
                overwrite: true,
                ..settings_with_delete(None)
            },
            &NO_PRESERVE_SETTINGS,
            true, // caller believes it is fresh, but another writer got here first
        )
        .await?;
        assert_eq!(summary.symlinks_created, 1);
        assert_eq!(summary.rm_summary.symlinks_removed, 1);
        assert_eq!(
            tokio::fs::read_link(&dst_link).await?.to_str(),
            Some("target-a")
        );
        Ok(())
    }

    #[tokio::test]
    async fn stale_fresh_hint_ignores_preexisting_symlink() -> Result<(), anyhow::Error> {
        let tmp = testutils::create_temp_dir().await?;
        let src_link = tmp.join("src.link");
        let dst_link = tmp.join("dst.link");
        tokio::fs::symlink("target-a", &src_link).await?;
        tokio::fs::symlink("target-b", &dst_link).await?;
        let summary = copy(
            &PROGRESS,
            &src_link,
            &dst_link,
            &Settings {
                ignore_existing: true,
                ..settings_with_delete(None)
            },
            &NO_PRESERVE_SETTINGS,
            true,
        )
        .await?;
        assert_eq!(summary.symlinks_unchanged, 1);
        assert_eq!(summary.symlinks_created, 0);
        assert_eq!(
            tokio::fs::read_link(&dst_link).await?.to_str(),
            Some("target-b")
        );
        Ok(())
    }

    // Task 1.5 (c): FIFO swap. While the copy runs, `src/sub/entry` is flipped between a real file
    // and a FIFO (named pipe). open_file_read uses O_NONBLOCK + an fstat S_ISREG check, so a FIFO is
    // rejected without blocking. The whole copy is wrapped in a generous timeout: the assertion is
    // that it never hangs, and a FIFO is never copied as file data.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fifo_swap_never_hangs_or_copies_pipe() -> Result<(), anyhow::Error> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("src");
        let sub = src.join("sub");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&sub).await?;
        tokio::fs::write(sub.join("entry"), "REAL_CONTENT").await?;

        let swapper = {
            let sub = sub.clone();
            crate::testutils::SwapperGuard::spawn(move |stop| {
                let entry = sub.join("entry");
                let staged_real = sub.join("__staged_real");
                let staged_fifo = sub.join("__staged_fifo");
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    // real file staged then renamed over `entry`.
                    let _ = std::fs::remove_file(&staged_real);
                    if std::fs::write(&staged_real, b"REAL_CONTENT").is_ok() {
                        let _ = std::fs::rename(&staged_real, &entry);
                    }
                    // FIFO staged then renamed over `entry`. mkfifo can't target an existing name,
                    // so create it at a staging path and rename it in.
                    let _ = std::fs::remove_file(&staged_fifo);
                    let made = nix::unistd::mkfifo(
                        &staged_fifo,
                        nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
                    )
                    .is_ok();
                    if made {
                        let _ = std::fs::rename(&staged_fifo, &entry);
                    }
                }
            })
        };

        let settings = toctou_settings();
        for i in 0..200 {
            let dst = test_path.join(format!("dst_{i}"));
            // the generous timeout is the anti-hang assertion: a FIFO opened without O_NONBLOCK
            // would block the copy forever waiting for a writer.
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                copy(
                    &PROGRESS,
                    &src,
                    &dst,
                    &settings,
                    &NO_PRESERVE_SETTINGS,
                    false,
                ),
            )
            .await
            .expect("copy must not hang when an entry is swapped to a FIFO");
            // CORE ASSERTION: whatever landed at the destination is either absent or a real regular
            // file with the real content — a FIFO is never copied as data, and never copied as a
            // special (no specials are expected in the destination).
            let entry_dst = dst.join("sub").join("entry");
            if let Ok(md) = tokio::fs::symlink_metadata(&entry_dst).await {
                use std::os::unix::fs::FileTypeExt as _;
                let ft = md.file_type();
                assert!(
                    !ft.is_fifo(),
                    "iteration {i}: a FIFO was reproduced at the destination"
                );
                if ft.is_file() {
                    let content = tokio::fs::read_to_string(&entry_dst).await?;
                    assert_eq!(
                        content, "REAL_CONTENT",
                        "iteration {i}: a regular destination file must hold the real content"
                    );
                }
            }
            let _ = tokio::fs::remove_dir_all(&dst).await;
        }

        drop(swapper);
        Ok(())
    }

    // a deep, narrow chain `a/a/a/.../file` copies fully without hanging or exhausting fds
    // the shared driver uses async recursion, so depth exercises the recursive chain; 800 is
    // deep enough to stress the fd budget / hold-and-wait avoidance without risking a stack blowup
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn copy_deep_narrow_tree_completes() -> Result<(), anyhow::Error> {
        const DEPTH: usize = 800;
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("src");
        // build src/a/a/.../a/leaf.txt by appending one "a" per level.
        let mut cur = src.clone();
        for _ in 0..DEPTH {
            cur = cur.join("a");
        }
        tokio::fs::create_dir_all(&cur).await?;
        tokio::fs::write(cur.join("leaf.txt"), "DEEP_LEAF").await?;

        let dst = test_path.join("dst");
        let summary = tokio::time::timeout(
            std::time::Duration::from_mins(2),
            copy(
                &PROGRESS,
                &src,
                &dst,
                &toctou_settings(),
                &NO_PRESERVE_SETTINGS,
                false,
            ),
        )
        .await
        .expect("deep-narrow copy must not hang (fd budget / hold-and-wait)")?;
        assert_eq!(
            summary.files_copied, 1,
            "the single leaf file must be copied"
        );
        // the destination root directory plus the DEPTH-level `a` chain copied into it.
        assert_eq!(summary.directories_created, DEPTH + 1);
        // verify the leaf actually landed at the bottom of the destination chain.
        let mut leaf = dst.clone();
        for _ in 0..DEPTH {
            leaf = leaf.join("a");
        }
        let content = tokio::fs::read_to_string(leaf.join("leaf.txt")).await?;
        assert_eq!(content, "DEEP_LEAF");
        Ok(())
    }

    // Task 1.6: a single very wide directory (many sibling files) copies fully within a timeout. The
    // per-entry file-in-flight permit bounds concurrency; this confirms the wide fan-out drains without
    // fd exhaustion or a hang.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn copy_wide_tree_completes() -> Result<(), anyhow::Error> {
        const WIDTH: usize = 2000;
        let tmp_dir = testutils::create_temp_dir().await?;
        let test_path = tmp_dir.as_path();
        let src = test_path.join("src");
        tokio::fs::create_dir(&src).await?;
        for i in 0..WIDTH {
            tokio::fs::write(src.join(format!("f{i}.txt")), format!("content {i}")).await?;
        }
        let dst = test_path.join("dst");
        let summary = tokio::time::timeout(
            std::time::Duration::from_mins(2),
            copy(
                &PROGRESS,
                &src,
                &dst,
                &toctou_settings(),
                &NO_PRESERVE_SETTINGS,
                false,
            ),
        )
        .await
        .expect("wide copy must not hang (fd exhaustion / permit deadlock)")?;
        assert_eq!(summary.files_copied, WIDTH, "every file must be copied");
        // spot-check a few files actually landed with the right content.
        for i in [0usize, WIDTH / 2, WIDTH - 1] {
            let content = tokio::fs::read_to_string(dst.join(format!("f{i}.txt"))).await?;
            assert_eq!(content, format!("content {i}"));
        }
        Ok(())
    }

    // fake metadata carrying the fields --overwrite-compare can use (size, mtime, uid, gid, mode).
    #[derive(Clone, Debug)]
    struct CmpMeta {
        uid: u32,
        gid: u32,
        mode: u32,
        size: u64,
        mtime: i64,
    }
    impl crate::preserve::Metadata for CmpMeta {
        fn uid(&self) -> u32 {
            self.uid
        }
        fn gid(&self) -> u32 {
            self.gid
        }
        fn atime(&self) -> i64 {
            0
        }
        fn atime_nsec(&self) -> i64 {
            0
        }
        fn mtime(&self) -> i64 {
            self.mtime
        }
        fn mtime_nsec(&self) -> i64 {
            0
        }
        fn permissions(&self) -> std::fs::Permissions {
            std::os::unix::fs::PermissionsExt::from_mode(self.mode)
        }
        fn size(&self) -> u64 {
            self.size
        }
    }

    fn size_mtime() -> filecmp::MetadataCmpSettings {
        filecmp::MetadataCmpSettings {
            size: true,
            mtime: true,
            ..Default::default()
        }
    }
    fn base() -> CmpMeta {
        CmpMeta {
            uid: 0,
            gid: 0,
            mode: 0o644,
            size: 10,
            mtime: 100,
        }
    }

    #[test]
    fn skip_send_no_existing_entry_sends() {
        let src = base();
        let r = classify_overwrite_skip(
            &size_mtime(),
            None,
            false,
            &src,
            None::<ExistingDst<'_, CmpMeta>>,
        );
        assert_eq!(r, OverwriteSkipDecision::Transfer);
    }

    #[test]
    fn skip_send_ignore_existing_skips_any_type() {
        let src = base();
        let dst = base();
        let r = classify_overwrite_skip(
            &size_mtime(),
            None,
            true,
            &src,
            Some(ExistingDst {
                meta: &dst,
                is_file: false,
            }),
        );
        assert_eq!(r, OverwriteSkipDecision::Skip);
    }

    #[test]
    fn skip_send_overwrite_identical_skips() {
        let src = base();
        let dst = base();
        let r = classify_overwrite_skip(
            &size_mtime(),
            None,
            false,
            &src,
            Some(ExistingDst {
                meta: &dst,
                is_file: true,
            }),
        );
        assert_eq!(r, OverwriteSkipDecision::Skip);
    }

    #[test]
    fn skip_send_overwrite_different_size_sends() {
        let src = base();
        let dst = CmpMeta { size: 11, ..base() };
        let r = classify_overwrite_skip(
            &size_mtime(),
            None,
            false,
            &src,
            Some(ExistingDst {
                meta: &dst,
                is_file: true,
            }),
        );
        assert_eq!(r, OverwriteSkipDecision::Transfer);
    }

    #[test]
    fn skip_send_overwrite_different_mtime_sends() {
        let src = base();
        let dst = CmpMeta {
            mtime: 200,
            ..base()
        };
        let r = classify_overwrite_skip(
            &size_mtime(),
            None,
            false,
            &src,
            Some(ExistingDst {
                meta: &dst,
                is_file: true,
            }),
        );
        assert_eq!(r, OverwriteSkipDecision::Transfer);
    }

    #[test]
    fn skip_send_overwrite_non_file_sends() {
        let src = base();
        let dst = base();
        let r = classify_overwrite_skip(
            &size_mtime(),
            None,
            false,
            &src,
            Some(ExistingDst {
                meta: &dst,
                is_file: false,
            }),
        );
        assert_eq!(r, OverwriteSkipDecision::Transfer);
    }

    #[test]
    fn skip_send_filter_newer_skips_when_dest_newer() {
        let src = CmpMeta {
            mtime: 100,
            size: 5,
            ..base()
        };
        let dst = CmpMeta {
            mtime: 200,
            size: 11,
            ..base()
        };
        let r = classify_overwrite_skip(
            &size_mtime(),
            Some(OverwriteFilter::Newer),
            false,
            &src,
            Some(ExistingDst {
                meta: &dst,
                is_file: true,
            }),
        );
        assert_eq!(r, OverwriteSkipDecision::Skip);
    }

    #[test]
    fn skip_send_filter_newer_sends_when_dest_older() {
        let src = CmpMeta {
            mtime: 200,
            size: 5,
            ..base()
        };
        let dst = CmpMeta {
            mtime: 100,
            size: 11,
            ..base()
        };
        let r = classify_overwrite_skip(
            &size_mtime(),
            Some(OverwriteFilter::Newer),
            false,
            &src,
            Some(ExistingDst {
                meta: &dst,
                is_file: true,
            }),
        );
        assert_eq!(r, OverwriteSkipDecision::Transfer);
    }

    #[test]
    fn classify_overwrite_skip_content_semantics() {
        let content_only = filecmp::MetadataCmpSettings {
            content: true,
            ..Default::default()
        };
        let src = base();
        // same size non-empty regular file needs content check
        assert_eq!(
            classify_overwrite_skip(
                &content_only,
                None,
                false,
                &src,
                Some(ExistingDst {
                    meta: &CmpMeta {
                        mtime: 999,
                        ..base()
                    },
                    is_file: true,
                }),
            ),
            OverwriteSkipDecision::CheckContent
        );
        // different size short-circuits to Transfer even without explicit `size`
        assert_eq!(
            classify_overwrite_skip(
                &content_only,
                None,
                false,
                &src,
                Some(ExistingDst {
                    meta: &CmpMeta { size: 11, ..base() },
                    is_file: true,
                }),
            ),
            OverwriteSkipDecision::Transfer
        );
        // both 0 bytes skip immediately without reading bytes
        let empty = CmpMeta { size: 0, ..base() };
        assert_eq!(
            classify_overwrite_skip(
                &content_only,
                None,
                false,
                &empty,
                Some(ExistingDst {
                    meta: &empty,
                    is_file: true,
                }),
            ),
            OverwriteSkipDecision::Skip
        );
        // --overwrite-filter=newer skips strictly newer dst BEFORE content check
        assert_eq!(
            classify_overwrite_skip(
                &content_only,
                Some(OverwriteFilter::Newer),
                false,
                &src,
                Some(ExistingDst {
                    meta: &CmpMeta {
                        mtime: 200,
                        ..base()
                    },
                    is_file: true,
                }),
            ),
            OverwriteSkipDecision::Skip
        );
        // combined mode,content short-circuits to Transfer when mode differs
        let mode_and_content = filecmp::MetadataCmpSettings {
            mode: true,
            content: true,
            ..Default::default()
        };
        assert_eq!(
            classify_overwrite_skip(
                &mode_and_content,
                None,
                false,
                &src,
                Some(ExistingDst {
                    meta: &CmpMeta {
                        mode: 0o755,
                        ..base()
                    },
                    is_file: true,
                }),
            ),
            OverwriteSkipDecision::Transfer
        );
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "seven-case integration matrix test covering local --overwrite-compare=content"
    )]
    async fn local_overwrite_compare_content_skips_identical_and_replaces_differing()
    -> anyhow::Result<()> {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let tmp = testutils::create_temp_dir().await?;
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&dst).await?;
        let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
        let mid = filetime::FileTime::from_unix_time(1_650_000_000, 0);
        let newer = filetime::FileTime::from_unix_time(1_750_000_000, 0);
        let payload: Vec<u8> = (0usize..(150 * 1024))
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect();
        let mut modified = payload.clone();
        modified[120 * 1024] ^= 0x55;
        // 1. same bytes (> 64 KiB) + different mtime -> skipped, dst inode & mtime preserved
        tokio::fs::write(src.join("same_bytes.bin"), &payload).await?;
        tokio::fs::write(dst.join("same_bytes.bin"), &payload).await?;
        filetime::set_file_mtime(src.join("same_bytes.bin"), newer)?;
        filetime::set_file_mtime(dst.join("same_bytes.bin"), old)?;
        let same_dst_ino = std::fs::metadata(dst.join("same_bytes.bin"))?.ino();
        let same_dst_mtime = std::fs::metadata(dst.join("same_bytes.bin"))?.mtime();
        // 2. same size + same mtime + differing bytes (> 64 KiB) -> overwritten with exact bytes
        tokio::fs::write(src.join("diff_bytes.bin"), &payload).await?;
        tokio::fs::write(dst.join("diff_bytes.bin"), &modified).await?;
        filetime::set_file_mtime(src.join("diff_bytes.bin"), mid)?;
        filetime::set_file_mtime(dst.join("diff_bytes.bin"), mid)?;
        // 3. different size -> overwritten
        tokio::fs::write(src.join("diff_size.bin"), b"longer payload").await?;
        tokio::fs::write(dst.join("diff_size.bin"), b"short").await?;
        // 4. 0-byte identical -> skipped
        tokio::fs::write(src.join("empty.bin"), b"").await?;
        tokio::fs::write(dst.join("empty.bin"), b"").await?;
        filetime::set_file_mtime(src.join("empty.bin"), newer)?;
        filetime::set_file_mtime(dst.join("empty.bin"), old)?;
        // 5. same-inode hard link -> skipped
        tokio::fs::write(src.join("hardlink.bin"), b"hardlink bytes").await?;
        std::fs::hard_link(src.join("hardlink.bin"), dst.join("hardlink.bin"))?;
        // 6. unreadable mode 0000 dst -> replaced (cannot read to prove identical)
        let unreadable_test = !nix::unistd::geteuid().is_root();
        if unreadable_test {
            tokio::fs::write(src.join("unreadable.bin"), b"secret").await?;
            tokio::fs::write(dst.join("unreadable.bin"), b"secret").await?;
            std::fs::set_permissions(
                dst.join("unreadable.bin"),
                std::fs::Permissions::from_mode(0o000),
            )?;
            // skip sub-case if CAP_DAC_OVERRIDE lets us read mode 0000
            if std::fs::File::open(dst.join("unreadable.bin")).is_ok() {
                std::fs::set_permissions(
                    dst.join("unreadable.bin"),
                    std::fs::Permissions::from_mode(0o644),
                )?;
                std::fs::remove_file(src.join("unreadable.bin"))?;
                std::fs::remove_file(dst.join("unreadable.bin"))?;
            }
        }
        // 7. mode 0000 hard-linked same-inode file -> skipped without opening either side
        let has_mode0_hardlink = !nix::unistd::geteuid().is_root();
        if has_mode0_hardlink {
            tokio::fs::write(src.join("mode0_hl.bin"), b"same inode unreadable").await?;
            std::fs::hard_link(src.join("mode0_hl.bin"), dst.join("mode0_hl.bin"))?;
            std::fs::set_permissions(
                src.join("mode0_hl.bin"),
                std::fs::Permissions::from_mode(0o000),
            )?;
        }
        let has_unreadable = src.join("unreadable.bin").exists();
        let mut settings = settings_with_delete(None);
        settings.overwrite = true;
        settings.overwrite_compare = filecmp::MetadataCmpSettings {
            content: true,
            ..Default::default()
        };
        let summary = copy(
            &PROGRESS,
            &src,
            &dst,
            &settings,
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await;
        if has_mode0_hardlink {
            std::fs::set_permissions(
                src.join("mode0_hl.bin"),
                std::fs::Permissions::from_mode(0o644),
            )?;
        }
        let summary = summary?;
        let expected_copied = 2 + usize::from(has_unreadable);
        let expected_bytes = payload.len() as u64
            + b"longer payload".len() as u64
            + if has_unreadable { 6 } else { 0 };
        assert_eq!(summary.files_unchanged, 3 + usize::from(has_mode0_hardlink));
        assert_eq!(summary.files_copied, expected_copied);
        assert_eq!(summary.bytes_copied, expected_bytes);
        assert_eq!(
            std::fs::metadata(dst.join("same_bytes.bin"))?.ino(),
            same_dst_ino,
            "unchanged file inode must remain untouched"
        );
        assert_eq!(
            std::fs::metadata(dst.join("same_bytes.bin"))?.mtime(),
            same_dst_mtime,
            "unchanged file mtime must remain untouched"
        );
        assert_eq!(tokio::fs::read(dst.join("diff_bytes.bin")).await?, payload);
        assert_eq!(
            tokio::fs::read(dst.join("diff_size.bin")).await?,
            b"longer payload"
        );
        if has_unreadable {
            assert_eq!(
                tokio::fs::read(dst.join("unreadable.bin")).await?,
                b"secret"
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "four-case integration matrix test covering content comparison with mode, newer, dereference, and sparse files"
    )]
    async fn local_overwrite_compare_content_with_mode_newer_deref_and_sparse() -> anyhow::Result<()>
    {
        use std::os::unix::fs::{FileExt, PermissionsExt};
        let tmp = testutils::create_temp_dir().await?;
        let src = tmp.join("src");
        let dst = tmp.join("dst");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&dst).await?;
        let older = filetime::FileTime::from_unix_time(1_600_000_000, 0);
        let newer = filetime::FileTime::from_unix_time(1_750_000_000, 0);
        // 1. mode,content: identical bytes + differing mode -> overwritten
        tokio::fs::write(src.join("mode.bin"), b"same bytes").await?;
        tokio::fs::write(dst.join("mode.bin"), b"same bytes").await?;
        std::fs::set_permissions(src.join("mode.bin"), std::fs::Permissions::from_mode(0o644))?;
        std::fs::set_permissions(dst.join("mode.bin"), std::fs::Permissions::from_mode(0o600))?;
        let mut mode_settings = settings_with_delete(None);
        mode_settings.overwrite = true;
        mode_settings.overwrite_compare = filecmp::MetadataCmpSettings {
            mode: true,
            content: true,
            ..Default::default()
        };
        let mode_summary = copy(
            &PROGRESS,
            &src.join("mode.bin"),
            &dst.join("mode.bin"),
            &mode_settings,
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(mode_summary.files_copied, 1);
        assert_eq!(mode_summary.files_unchanged, 0);
        // 2. --overwrite-filter=newer + content skips strictly newer dst with differing bytes
        //    (including mode 0000 dst) without reading bytes
        tokio::fs::write(src.join("newer.bin"), b"older src").await?;
        tokio::fs::write(dst.join("newer.bin"), b"newer dst").await?;
        filetime::set_file_mtime(src.join("newer.bin"), older)?;
        filetime::set_file_mtime(dst.join("newer.bin"), newer)?;
        if !nix::unistd::geteuid().is_root() {
            std::fs::set_permissions(
                dst.join("newer.bin"),
                std::fs::Permissions::from_mode(0o000),
            )?;
        }
        let mut newer_settings = settings_with_delete(None);
        newer_settings.overwrite = true;
        newer_settings.overwrite_filter = Some(OverwriteFilter::Newer);
        newer_settings.overwrite_compare = filecmp::MetadataCmpSettings {
            content: true,
            ..Default::default()
        };
        let newer_summary = copy(
            &PROGRESS,
            &src.join("newer.bin"),
            &dst.join("newer.bin"),
            &newer_settings,
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await;
        if !nix::unistd::geteuid().is_root() {
            std::fs::set_permissions(
                dst.join("newer.bin"),
                std::fs::Permissions::from_mode(0o644),
            )?;
        }
        let newer_summary = newer_summary?;
        assert_eq!(newer_summary.files_unchanged, 1);
        assert_eq!(newer_summary.files_copied, 0);
        assert_eq!(tokio::fs::read(dst.join("newer.bin")).await?, b"newer dst");
        // 3. dereference (-L): symlink to regular file compared by target content
        let target = tmp.join("real_target.bin");
        tokio::fs::write(&target, b"deref content").await?;
        std::os::unix::fs::symlink(&target, src.join("link.bin"))?;
        tokio::fs::write(dst.join("link.bin"), b"deref content").await?;
        filetime::set_file_mtime(&target, newer)?;
        filetime::set_file_mtime(dst.join("link.bin"), older)?;
        let mut deref_settings = settings_with_delete(None);
        deref_settings.overwrite = true;
        deref_settings.dereference = true;
        deref_settings.overwrite_compare = filecmp::MetadataCmpSettings {
            content: true,
            ..Default::default()
        };
        let deref_summary = copy(
            &PROGRESS,
            &src.join("link.bin"),
            &dst.join("link.bin"),
            &deref_settings,
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(deref_summary.files_unchanged, 1);
        assert_eq!(deref_summary.files_copied, 0);
        // 4. sparse source vs dense-zero destination of identical logical bytes -> skipped
        let sparse_src = src.join("sparse.bin");
        let dense_dst = dst.join("sparse.bin");
        let len = 256 * 1024usize;
        {
            let f = std::fs::File::create(&sparse_src)?;
            f.set_len(len as u64)?;
            f.write_all_at(b"HEAD", 0)?;
            f.write_all_at(b"TAIL", (len - 4) as u64)?;
        }
        let mut dense = vec![0u8; len];
        dense[..4].copy_from_slice(b"HEAD");
        dense[len - 4..].copy_from_slice(b"TAIL");
        tokio::fs::write(&dense_dst, &dense).await?;
        let mut sparse_settings = settings_with_delete(None);
        sparse_settings.overwrite = true;
        sparse_settings.overwrite_compare = filecmp::MetadataCmpSettings {
            content: true,
            ..Default::default()
        };
        let sparse_summary = copy(
            &PROGRESS,
            &sparse_src,
            &dense_dst,
            &sparse_settings,
            &NO_PRESERVE_SETTINGS,
            false,
        )
        .await?;
        assert_eq!(sparse_summary.files_unchanged, 1);
        assert_eq!(sparse_summary.files_copied, 0);
        Ok(())
    }
}
