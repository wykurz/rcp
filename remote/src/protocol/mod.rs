//! Remote copy protocol definitions for source-destination communication.
//!
//! The source listens on a bidirectional control port and a pooled file-data port. Each source
//! directory sends [`SourceMessage::DirectoryBegin`] before its children and
//! [`SourceMessage::DirectoryEnd`] with its admitted direct-child count after enumeration. The
//! destination responds with manifest chunks followed by [`DestinationMessage::DirectoryReady`],
//! or rejects the directory with [`DestinationMessage::DirectorySkipped`]. File jobs wait for
//! readiness while directory discovery proceeds independently.
//!
//! Directory finalization requires Ready to be flushed, End to be received, and every admitted
//! child to be terminal. A child directory completes its parent entry after its own finalization
//! or once upon rejection. [`SourceMessage::DiscoveryComplete`] closes structural discovery;
//! file data and file outcomes can still arrive afterward.
//!
//! Sources report counted pre-header failures with [`SourceMessage::FileSkipped`] and retain
//! their original errors. Destinations retain their own filesystem errors and use directory
//! rejection to stop source subtree work. Fatal failures cancel the session and admission waits.
//!
//! [`DestinationMessage::DestinationDone`] signals completion. The source drains owned file
//! results before closing its pool and control sender; fatal teardown cancels the pool before
//! joining blocked work. Data and control EOF are unordered transport effects.
//!
//! See `docs/remote_protocol.md` for ordering, validation, security, and lifecycle guarantees.

use serde::{Deserialize, Serialize};
use std::os::unix::fs::MetadataExt;
use std::os::unix::prelude::PermissionsExt;

mod directory_limits;
pub use directory_limits::{DirectoryClass, DirectoryLimits};

/// Default cap on pre-existing destination entries included in a directory's overwrite manifest.
///
/// Above this cap, the manifest is omitted and `DirectoryReady.manifest_complete` is `false`:
/// metadata-only overwrite falls back to transferring-and-draining files, while `content`
/// comparison falls back to on-demand `ContentHashRequest` checks (see
/// `docs/remote_protocol.md`). High by default — rcp typically runs on large hosts; the cap is
/// a backstop, not a normal limit.
pub const DEFAULT_OVERWRITE_MANIFEST_MAX_ENTRIES: usize = 5_000_000;

/// A source entry's ACL payload as captured for the wire — or the fact that it was never captured.
///
/// The distinction between the two non-carrying states is load-bearing (`docs/remote_protocol.md`
/// §2.5). `Captured` with `None` fields is an AUTHORITATIVE "the source has no such ACL", which
/// the destination reproduces by REMOVING the attribute — not by leaving whatever it inherited
/// (see [`common::safedir::apply_acls_fd`]). `Unknown` says the wire carries no ACL information at
/// all: either the master never asked ([`ExtendedMetadataCapture`]), or the source COULD NOT read
/// them (a committed directory that failed to open, whose copy is already recorded as an error) —
/// and the destination must leave the destination entry's ACLs alone. Treating unavailable ACLs as
/// an authoritative clear would strip a reused destination directory's access and default ACLs
/// during a source read failure.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum WireAcls {
    /// No ACL information: not captured, or unreadable at the source. The destination must not
    /// touch the destination entry's ACLs (for a strict-mode locked reused directory, its
    /// original default ACL is restored by the lockdown guard).
    Unknown,
    /// Read from the source entry's held descriptor:
    /// authoritative, including the "has none" case.
    Captured {
        /// `system.posix_acl_access`; `None` = the source has none (an instruction to REMOVE).
        access: Option<Vec<u8>>,
        /// `system.posix_acl_default`; directories only (files have no default ACL), same `None`
        /// semantics.
        default: Option<Vec<u8>>,
    },
}

/// File or directory POSIX metadata transmitted over the wire.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Metadata {
    /// POSIX file type and permission mode bits (`st_mode`).
    pub mode: u32,
    /// Owner numeric user ID (`st_uid`).
    pub uid: u32,
    /// Owner numeric group ID (`st_gid`).
    pub gid: u32,
    /// Last access time in whole seconds since the Unix epoch (`st_atime`).
    pub atime: i64,
    /// Last modification time in whole seconds since the Unix epoch (`st_mtime`).
    pub mtime: i64,
    /// Nanosecond component of last access time (`st_atime_nsec`).
    pub atime_nsec: i64,
    /// Nanosecond component of last modification time (`st_mtime_nsec`).
    pub mtime_nsec: i64,
    /// The source's POSIX ACLs — or [`WireAcls::Unknown`] when they were never read (capture off,
    /// or the source could not read them). Only ever `Captured` when the master asked via
    /// [`ExtendedMetadataCapture`].
    pub acls: WireAcls,
}

impl Metadata {
    /// Attach a source entry's POSIX ACLs, carrying the kernel's bytes VERBATIM.
    ///
    /// The bytes are never rebuilt or reordered. POSIX.1e requires canonical entry order
    /// (`USER_OBJ`, named users by ascending uid, `GROUP_OBJ`, named groups by ascending gid,
    /// `MASK`, `OTHER`) and the kernel rejects anything else with `EINVAL` — passing through what
    /// the source kernel already validated sidesteps that entirely. The format is defined
    /// little-endian (`__le16`/`__le32`), so it is portable across hosts as-is. Any future code
    /// that CONSTRUCTS an ACL (id remapping, a synthesized entry) must sort canonically itself.
    ///
    /// This is a builder rather than a field the [`From`] impls fill because neither of them has an
    /// fd to read from: every site that SHOULD carry ACLs is therefore a visible call, and a site
    /// that does not stays [`WireAcls::Unknown`] — which the destination reads as "leave the
    /// destination's ACLs alone", never as a clear.
    #[must_use]
    pub fn with_acls(mut self, acls: &common::safedir::Acls) -> Self {
        self.acls = WireAcls::Captured {
            access: acls.access.clone(),
            default: acls.default.clone(),
        };
        self
    }

    /// The ACLs this wire metadata carries, in the shape the destination applier takes — or
    /// `None` when they are [`WireAcls::Unknown`] and the destination must not touch the
    /// destination entry's ACLs.
    ///
    /// A `Some` holding all-`None` fields means "the source had no ACL", which is a request to
    /// CLEAR, not to leave the destination alone. That is safe to hand the applier because the
    /// source only reads ACLs when the master asked it to, and the master derives that request
    /// from the very same `preserve` settings it hands the destination — see
    /// [`ExtendedMetadataCapture::for_preserve`].
    #[must_use]
    pub fn captured_acls(&self) -> Option<common::safedir::Acls> {
        match &self.acls {
            WireAcls::Unknown => None,
            WireAcls::Captured { access, default } => Some(common::safedir::Acls {
                access: access.clone(),
                default: default.clone(),
            }),
        }
    }
}

impl common::preserve::Metadata for Metadata {
    fn uid(&self) -> u32 {
        self.uid
    }
    fn gid(&self) -> u32 {
        self.gid
    }
    fn atime(&self) -> i64 {
        self.atime
    }
    fn atime_nsec(&self) -> i64 {
        self.atime_nsec
    }
    fn mtime(&self) -> i64 {
        self.mtime
    }
    fn mtime_nsec(&self) -> i64 {
        self.mtime_nsec
    }
    fn permissions(&self) -> std::fs::Permissions {
        std::fs::Permissions::from_mode(self.mode)
    }
}

impl common::preserve::Metadata for &Metadata {
    fn uid(&self) -> u32 {
        (*self).uid()
    }
    fn gid(&self) -> u32 {
        (*self).gid()
    }
    fn atime(&self) -> i64 {
        (*self).atime()
    }
    fn atime_nsec(&self) -> i64 {
        (*self).atime_nsec()
    }
    fn mtime(&self) -> i64 {
        (*self).mtime()
    }
    fn mtime_nsec(&self) -> i64 {
        (*self).mtime_nsec()
    }
    fn permissions(&self) -> std::fs::Permissions {
        (*self).permissions()
    }
}

impl From<&std::fs::Metadata> for Metadata {
    /// ACLs stay [`WireAcls::Unknown`]: a `stat` snapshot carries no fd, and reading an ACL by
    /// path would answer from whatever inode the name resolves to now rather than the one this
    /// snapshot describes. Call sites that should carry ACLs add them with
    /// [`Metadata::with_acls`]; a site that cannot (the source failed to read them) correctly
    /// leaves them `Unknown`, which the destination reads as "do not touch", never as a clear.
    fn from(metadata: &std::fs::Metadata) -> Self {
        Self {
            mode: metadata.mode(),
            uid: metadata.uid(),
            gid: metadata.gid(),
            atime: metadata.atime(),
            mtime: metadata.mtime(),
            atime_nsec: metadata.atime_nsec(),
            mtime_nsec: metadata.mtime_nsec(),
            acls: WireAcls::Unknown,
        }
    }
}

impl From<&common::safedir::FileMeta> for Metadata {
    /// Build a wire `Metadata` from an fd-pinned [`common::safedir::FileMeta`]
    /// snapshot (obtained via `fstat`/`fstatat` during a TOCTOU-safe walk),
    /// reading every field through the shared `preserve::Metadata` trait so it
    /// stays in lock-step with the `&std::fs::Metadata` conversion above.
    ///
    /// ACLs stay [`WireAcls::Unknown`] here too: a `FileMeta` is a detached snapshot, not the fd
    /// it came from, so it cannot answer an ACL probe. See [`Metadata::with_acls`].
    fn from(meta: &common::safedir::FileMeta) -> Self {
        use common::preserve::Metadata as _;
        Self {
            mode: meta.permissions().mode(),
            uid: meta.uid(),
            gid: meta.gid(),
            atime: meta.atime(),
            mtime: meta.mtime(),
            atime_nsec: meta.atime_nsec(),
            mtime_nsec: meta.mtime_nsec(),
            acls: WireAcls::Unknown,
        }
    }
}

/// One pre-existing destination directory entry sent in a [`DestinationMessage::DirectoryManifestChunk`].
///
/// Allows the source to skip transferring identical files. `name` is the child name (serialized as
/// a `PathBuf`, matching the rest of the protocol's path handling). `metadata`/`size` are only
/// meaningful when `is_file` is `true`.
///
/// The `metadata`'s ACL fields are always `None` here and deliberately so: the manifest exists to
/// answer `--overwrite-compare` (default `size,mtime`), which has no `acl` term, so an ACL-only
/// difference does not make a file "changed" and a skipped file keeps its old ACL. That is the same
/// shape as `mode`, which the default comparison also ignores; closing it means an `acl` term in
/// the compare DSL as well as the bytes here, and is a follow-up rather than part of ACL transport.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ExistingEntry {
    /// Direct child entry name relative to the parent directory.
    pub name: std::path::PathBuf,
    /// Whether the existing destination entry is a regular file.
    pub is_file: bool,
    /// POSIX metadata snapshot of the existing destination entry (meaningful when `is_file` is `true`).
    pub metadata: Metadata,
    /// Byte length of the existing destination file (meaningful when `is_file` is `true`).
    pub size: u64,
}

/// Conservative byte budget for a single [`DestinationMessage::DirectoryManifestChunk`].
///
/// Well under the control stream's 8 MiB `LengthDelimitedCodec` frame limit, leaving ample margin
/// for the message envelope and the worst-case final entry (a single ~`PATH_MAX` name).
pub const MANIFEST_CHUNK_BYTE_BUDGET: usize = 4 * 1024 * 1024;

/// Conservative serialized-size estimate for one `ExistingEntry`: the variable-length name plus a
/// fixed allowance covering `is_file` + `Metadata` + `size` + per-entry framing overhead. Used
/// only to bound chunk sizes, so over-estimating (smaller, safer chunks) is fine.
fn estimate_entry_size(entry: &ExistingEntry) -> usize {
    entry.name.as_os_str().len() + 64
}

/// Split a directory manifest into chunks each estimated to stay within `byte_budget`.
///
/// Ensures every [`DestinationMessage::DirectoryManifestChunk`] frame fits under the control
/// stream's frame limit. A single entry larger than the budget still gets its own chunk (it cannot
/// be split further); with the 4 MiB budget versus a worst-case ~4 KiB path, a chunk never
/// approaches the 8 MiB frame limit. `chunk_manifest(v, b).concat() == v` for any `v` (no entries
/// lost or reordered).
#[must_use]
pub fn chunk_manifest(entries: Vec<ExistingEntry>, byte_budget: usize) -> Vec<Vec<ExistingEntry>> {
    let mut chunks: Vec<Vec<ExistingEntry>> = Vec::new();
    let mut current: Vec<ExistingEntry> = Vec::new();
    let mut current_bytes = 0usize;
    for entry in entries {
        let size = estimate_entry_size(&entry);
        if !current.is_empty() && current_bytes.saturating_add(size) > byte_budget {
            chunks.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current_bytes = current_bytes.saturating_add(size);
        current.push(entry);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

/// Split a directory keep-name list into chunks estimated to stay well under the 8 MiB control
/// frame limit, preserving every name without reordering.
#[must_use]
pub fn chunk_keep_names(
    names: Vec<std::path::PathBuf>,
    byte_budget: usize,
) -> Vec<Vec<std::path::PathBuf>> {
    let mut chunks: Vec<Vec<std::path::PathBuf>> = Vec::new();
    let mut current: Vec<std::path::PathBuf> = Vec::new();
    let mut current_bytes = 0usize;
    for name in names {
        let size = name.as_os_str().len().saturating_add(16);
        if !current.is_empty() && current_bytes.saturating_add(size) > byte_budget {
            chunks.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current_bytes = current_bytes.saturating_add(size);
        current.push(name);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

/// Wire encoding of the payload bytes immediately following a [`File`] header on a data stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub enum FilePayloadMode {
    /// Exactly `File::size` contiguous raw payload bytes follow the header.
    #[default]
    Raw,
    /// Self-delimited sequence of 16-byte little-endian `(offset: u64, len: u64)` extent headers
    /// each followed by `len` raw bytes, terminated by a 16-byte all-zero `(0, 0)` record.
    SparseExtents,
}

/// File header sent on unidirectional streams, followed by file payload bytes encoded per
/// [`File::payload_mode`].
#[derive(Debug, Deserialize, Serialize)]
pub struct File {
    /// Source path of the file being transferred.
    pub src: std::path::PathBuf,
    /// Destination path where the file will be created or updated.
    pub dst: std::path::PathBuf,
    /// Logical byte length of the file.
    pub size: u64,
    /// Source POSIX metadata (and optional ACLs) to apply at the destination.
    pub metadata: Metadata,
    /// Whether this file is the root copy operand rather than a directory child.
    pub is_root: bool,
    /// Wire encoding of the payload bytes immediately following this header.
    pub payload_mode: FilePayloadMode,
}

/// Wrapper that includes size for comparison purposes.
#[derive(Debug)]
pub struct FileMetadata<'a> {
    /// Underlying wire metadata for the file.
    pub metadata: &'a Metadata,
    /// File length in bytes.
    pub size: u64,
}

impl common::preserve::Metadata for FileMetadata<'_> {
    fn uid(&self) -> u32 {
        self.metadata.uid()
    }
    fn gid(&self) -> u32 {
        self.metadata.gid()
    }
    fn atime(&self) -> i64 {
        self.metadata.atime()
    }
    fn atime_nsec(&self) -> i64 {
        self.metadata.atime_nsec()
    }
    fn mtime(&self) -> i64 {
        self.metadata.mtime()
    }
    fn mtime_nsec(&self) -> i64 {
        self.metadata.mtime_nsec()
    }
    fn permissions(&self) -> std::fs::Permissions {
        self.metadata.permissions()
    }
    fn size(&self) -> u64 {
        self.size
    }
}

/// Messages sent from source to destination on the control stream.
#[derive(Debug, Deserialize, Serialize)]
pub enum SourceMessage {
    /// Begin a directory before submitting its children. Final metadata waits for End.
    DirectoryBegin {
        /// Source directory path.
        src: std::path::PathBuf,
        /// Destination directory path.
        dst: std::path::PathBuf,
        /// Source directory POSIX metadata (and optional ACLs) applied upon finalization.
        metadata: Metadata,
        /// Whether this directory is the root copy operand.
        is_root: bool,
        /// Whether to retain this directory if no children remain after filtering.
        keep_if_empty: bool,
        /// Lifetime admission charged before Begin, independently of Ready.
        admission: DirectoryClass,
    },
    /// Seal discovery with the number of admitted direct-child obligations.
    DirectoryEnd {
        /// Source directory path.
        src: std::path::PathBuf,
        /// Destination directory path.
        dst: std::path::PathBuf,
        /// Number of admitted direct-child obligations submitted for this directory.
        entry_count: usize,
        /// Whether `--delete` pruning of this directory is authorized by source discovery.
        /// True only when `--delete` is enabled and source listed and classified every direct
        /// child of this directory without error (always false on tombstones and non-delete runs).
        delete_authorized: bool,
    },
    /// Create symlink with metadata.
    Symlink {
        /// Source symlink path.
        src: std::path::PathBuf,
        /// Destination symlink path.
        dst: std::path::PathBuf,
        /// Raw symlink target path.
        target: std::path::PathBuf,
        /// Source symlink POSIX metadata.
        metadata: Metadata,
        /// Whether this symlink is the root copy operand.
        is_root: bool,
    },
    /// Signal that all directories and symlinks have been sent.
    /// Required before destination can send `DestinationDone`.
    /// `has_root_item` indicates whether a root file/directory/symlink will be sent.
    /// When false (dry-run or filtered root), destination can mark root as complete.
    DiscoveryComplete {
        /// Whether a root file, directory, or symlink is emitted for this copy.
        has_root_item: bool,
    },
    /// Notify destination that a file failed to send.
    /// Counts as a processed entry for the parent directory's completion tracking.
    FileSkipped {
        /// Source path of the skipped file.
        src: std::path::PathBuf,
        /// Destination path of the skipped file.
        dst: std::path::PathBuf,
    },
    /// Notify destination that the source skipped sending a file because the destination
    /// already holds a matching entry (per the directory manifest or a `ContentHashRequest`
    /// round-trip). Counts as a processed entry for the parent directory (or completes the root
    /// item when `is_root` is true) and increments `files_unchanged` (the destination is the
    /// authority for that count). The control-stream sibling of `FileSkipped`.
    FileUnchanged {
        /// Source path of the unchanged file.
        src: std::path::PathBuf,
        /// Destination path of the unchanged file.
        dst: std::path::PathBuf,
        /// Whether this file is the root copy operand.
        is_root: bool,
    },
    /// Signal that source accepted the dry-run control connection and is starting traversal.
    /// Allows plaintext (`--no-encryption`) destinations to distinguish an active preview from a
    /// forward denied before reaching source.
    DryRunReady,
    /// Carry additional source child names to keep during `--delete` that do not arrive as
    /// admitted child entries (specifically special files skipped via `--skip-specials`).
    /// Emitted in chunks well under the control frame limit before `DirectoryEnd`.
    DirectoryExtraKeepNames {
        /// Destination directory path that these keep-names protect.
        dst: std::path::PathBuf,
        /// Direct child names to protect from `--delete` pruning.
        names: Vec<std::path::PathBuf>,
    },
    /// Open one source directory for `--dry-run --delete` destination-side prune preview.
    DryRunDeleteDirBegin {
        /// Destination directory path to preview for `--delete` pruning.
        dst: std::path::PathBuf,
        /// Whether this directory is the root copy operand.
        is_root: bool,
    },
    /// Carry a chunk of source child names (included entries plus `--skip-specials` entries) to
    /// protect during `--dry-run --delete` preview of `dst`.
    DryRunDeleteKeepNames {
        /// Destination directory path that these keep-names protect.
        dst: std::path::PathBuf,
        /// Direct child names to protect during `--dry-run --delete` preview.
        names: Vec<std::path::PathBuf>,
    },
    /// Finish `--dry-run --delete` preview for `dst`, authorizing dry-run pruning only when
    /// source traversal of `dst` and its subtree succeeded without errors.
    DryRunDeleteDirEnd {
        /// Destination directory path whose dry-run delete preview is closing.
        dst: std::path::PathBuf,
        /// Whether source traversal succeeded without errors and authorizes dry-run pruning.
        delete_authorized: bool,
    },
    /// Ask destination to inspect an existing file for `--overwrite --overwrite-compare=...content...`
    /// and return either `Skip`, `Mismatch`, or its BLAKE3 digest.
    ///
    /// Sent only when `--overwrite` and `content` comparison are active; for non-root files, sent
    /// only after the parent's `DirectoryReady`. Source hashes its own held file in parallel and
    /// follows up with either `FileUnchanged` or a normal `File` transfer on a data stream.
    ContentHashRequest {
        /// Request correlation ID echoed back in [`DestinationMessage::ContentHashResponse`].
        id: u64,
        /// Destination file path to inspect and hash.
        dst: std::path::PathBuf,
        /// Source file byte length for fast-path comparison.
        size: u64,
        /// Source file metadata for overwrite-filter and metadata comparison.
        metadata: Metadata,
        /// Whether this file is the root copy operand.
        is_root: bool,
    },
}

/// Source and destination path pair identifying a single transferred entry.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SrcDst {
    /// Source path.
    pub src: std::path::PathBuf,
    /// Destination path.
    pub dst: std::path::PathBuf,
}

/// Destination's answer to [`SourceMessage::ContentHashRequest`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum ContentHashOutcome {
    /// Destination already matches without comparing bytes (e.g. `--overwrite-filter=newer` when
    /// destination is strictly newer, or both are 0-byte regular files with matching metadata).
    Skip,
    /// Destination is a regular file matching compared metadata and `size`; carries its BLAKE3
    /// digest.
    Digest([u8; 32]),
    /// Destination is missing, not a regular file, differs in size or compared metadata, changed
    /// size while reading, or could not be opened/read; source must transfer the file.
    Mismatch,
}

/// Messages sent from destination to source on the control stream.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum DestinationMessage {
    /// Carry a chunk of the (reused) destination directory's pre-existing-entry manifest, used
    /// by the source to skip transferring identical files. A directory's manifest is split into
    /// one or more chunks (each well under the control stream's frame limit) and ALL of them are
    /// sent BEFORE the directory's `DirectoryReady`; the control stream is FIFO, so the source
    /// has the complete manifest by the time it sees `DirectoryReady`. No chunks are sent for a
    /// freshly-created directory, when neither `--overwrite` nor `--ignore-existing` is active, or
    /// when the directory exceeds the manifest cap (see `RcpdConfig::overwrite_manifest_max_entries`).
    DirectoryManifestChunk {
        /// Destination directory path this manifest chunk describes.
        dst: std::path::PathBuf,
        /// Pre-existing direct child entries in this chunk.
        entries: Vec<ExistingEntry>,
    },
    /// Confirm readiness to receive files, after all manifest chunks for this directory.
    /// `manifest_complete` is true when the preceding manifest chunks completely describe all
    /// pre-existing entries in this directory (including freshly created or empty directories),
    /// and false when the manifest was omitted or truncated (e.g. exceeded
    /// `overwrite_manifest_max_entries` or enumeration failed).
    DirectoryReady {
        /// Source directory path.
        src: std::path::PathBuf,
        /// Destination directory path.
        dst: std::path::PathBuf,
        /// Whether preceding manifest chunks completely describe all pre-existing entries.
        manifest_complete: bool,
    },
    /// Reject a Begin, settling its parent slot and releasing source readiness credit.
    /// Every Begin receives exactly one Ready or Skipped unless the session aborts.
    DirectorySkipped {
        /// Source directory path.
        src: std::path::PathBuf,
        /// Destination directory path.
        dst: std::path::PathBuf,
    },
    /// Return directory lifetime admission after all held descriptors and rollback owners close.
    DirectoryReleased {
        /// Source directory path.
        src: std::path::PathBuf,
        /// Destination directory path.
        dst: std::path::PathBuf,
    },
    /// Signal destination has finished all operations.
    /// Initiates graceful shutdown via stream closure.
    DestinationDone,
    /// Answer to [`SourceMessage::ContentHashRequest`] with matching `id`.
    ContentHashResponse {
        /// Correlation ID matching the originating [`SourceMessage::ContentHashRequest`].
        id: u64,
        /// Destination comparison or digest outcome for the requested file.
        outcome: ContentHashOutcome,
    },
}

/// The file-work ceiling a daemon is started with, and where it comes from.
///
/// A daemon needs the origin as well as the value, because a notice about a reduced limit says what
/// the user asked for.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum RcpdFilesInFlight {
    /// The user gave no limit. For the source, which selects one from its own host.
    Automatic,
    /// The user gave no limit and the source selected this one. For the destination, which adopts
    /// the value and still treats it as automatic.
    ResolvedAutomatic(std::num::NonZeroUsize),
    /// `--max-files-in-flight` as the user gave it to the master.
    Explicit(common::ConcurrencyLimit),
    /// The deprecated `--max-open-files` as the user gave it to the master. It reaches the daemon
    /// in an argument of its own and not under the deprecated name: a notice can then still name
    /// the option the user wrote, and the deprecation warning is printed once, by the master.
    DeprecatedMaxOpenFiles(common::ConcurrencyLimit),
}

/// CLI configuration passed from master `rcp` when spawning a remote `rcpd` daemon.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat daemon spawn configuration struct mirroring independent CLI flags"
)]
pub struct RcpdConfig {
    /// Verbosity level (`0` = default, higher adds `-v` flags).
    pub verbose: u8,
    /// Abort the copy immediately on the first error (`--fail-early`).
    pub fail_early: bool,
    /// Preview mode must be known before startup descriptor admission and match the role hello.
    pub preview_only: bool,
    /// Maximum Tokio worker threads (`--max-workers`).
    pub max_workers: usize,
    /// Maximum Tokio blocking pool threads (`--max-blocking-threads`).
    pub max_blocking_threads: usize,
    /// File-like work policy for this daemon's version-sensitive spawn contract.
    pub files_in_flight: RcpdFilesInFlight,
    /// Operations-per-second rate limit (`0` = unlimited, `--ops-throttle`).
    pub ops_throttle: usize,
    /// I/O operations-per-second rate limit (`0` = unlimited, `--iops-throttle`).
    pub iops_throttle: usize,
    /// Chunk size in bytes for IOPS throttling accounting (`--chunk-size`).
    pub chunk_size: usize,
    /// Adaptive metadata-ops throttle settings, propagated from the
    /// master's `--auto-meta-*` flags. `None` means the feature is off on
    /// this rcpd instance.
    pub auto_meta: Option<common::AutoMetaThrottleConfig>,
    /// Mirror of master's `--auto-meta-histogram` flag.
    pub auto_meta_histogram: bool,
    /// Mirror of master's `--auto-meta-histogram-log` path. Each rcpd
    /// suffixes its own trace identifier so the master and rcpds don't
    /// collide on a localhost run.
    pub auto_meta_histogram_log: Option<String>,
    /// Mirror of master's `--auto-meta-histogram-interval`.
    pub auto_meta_histogram_interval: std::time::Duration,
    // common::copy::Settings
    /// File payload cache hints passed to both daemons.
    pub no_cache: common::copy_data::NoCache,
    /// Sparse file detection and transmission policy (`--sparse`).
    pub sparse: common::copy_data::SparsePolicy,
    /// Follow symlinks on the source instead of copying them as symlinks (`--dereference`).
    pub dereference: bool,
    /// Mirror of master's `--require-toctou-safe` flag: arms strict operand
    /// resolution (`openat2` `RESOLVE_NO_SYMLINKS` root opens) on the rcpd side.
    pub require_toctou_safe: bool,
    /// Allow overwriting existing destination entries (`--overwrite`).
    pub overwrite: bool,
    /// Overwrite comparison criteria expression (`--overwrite-compare`).
    pub overwrite_compare: String,
    /// Cap on pre-existing entries put into a directory's overwrite/ignore-existing manifest.
    pub overwrite_manifest_max_entries: usize,
    /// Optional overwrite filter expression such as `"newer"` (`--overwrite-filter`).
    pub overwrite_filter: Option<String>,
    /// Skip files that already exist at the destination (`--ignore-existing`).
    pub ignore_existing: bool,
    /// Delete extraneous entries from destination directories (`--delete`).
    pub delete: bool,
    /// Also delete destination entries matched by exclude filters (`--delete-excluded`).
    pub delete_excluded: bool,
    /// Skip special files such as FIFOs, sockets, and device nodes (`--skip-specials`).
    pub skip_specials: bool,
    /// Optional path prefix for daemon debug log files (`--debug-log-prefix`).
    pub debug_log_prefix: Option<String>,
    /// Port ranges for TCP connections (e.g., "8000-8999,9000-9999")
    pub port_ranges: Option<String>,
    /// Periodically send progress snapshots to the master (`--progress`).
    pub progress: bool,
    /// Optional delay before starting progress reporting (`--progress-delay`).
    pub progress_delay: Option<String>,
    /// Timeout in seconds for establishing remote copy connections (`--remote-copy-conn-timeout-sec`).
    pub remote_copy_conn_timeout_sec: u64,
    /// Mirror of master's `--remote-keepalive-sec`: the liveness budget for source↔destination TCP
    /// connections and master↔rcpd SSH stdin heartbeats. Without propagation the master would
    /// recover from a vanished host while both rcpds keep hanging.
    pub remote_keepalive_sec: u64,
    /// Network profile for buffer sizing
    pub network_profile: crate::NetworkProfile,
    /// Buffer size for file transfers (defaults to the profile's socket buffer size)
    pub buffer_size: Option<usize>,
    /// Maximum transfer buffer each side keeps per data connection between files; defaults to
    /// the smaller of the copy buffer and the profile's socket buffer size.
    /// Zero disables retention without changing I/O chunk sizes.
    pub buffer_retention_limit: Option<usize>,
    /// Optional aggregate source-to-destination data-stream throughput cap in bytes per second.
    pub bandwidth_limit: Option<std::num::NonZeroU64>,
    /// Connection ceiling passed to this daemon. The automatic source receives configured `M`;
    /// negotiated source/destination configurations receive effective `E`.
    pub max_connections: usize,
    /// Multiplier for pending file writes (max pending = `max_connections` × multiplier).
    pub pending_writes_multiplier: usize,
    /// Chrome trace output prefix for profiling
    pub chrome_trace_prefix: Option<String>,
    /// Aggregate scope timing output prefix, local to each daemon host.
    pub timings_prefix: Option<String>,
    /// Include detailed per-file timing scopes.
    pub timings_detail: bool,
    /// Flamegraph output prefix for profiling
    pub flamegraph_prefix: Option<String>,
    /// Log level for profiling (default: trace when profiling is enabled)
    pub profile_level: Option<String>,
    /// Enable tokio-console
    pub tokio_console: bool,
    /// Port for tokio-console server
    pub tokio_console_port: Option<u16>,
    /// Optional `dial9` telemetry configuration, local to each daemon host.
    pub dial9: Option<common::Dial9Config>,
    /// Enable TLS encryption for source↔destination connections (default: true)
    pub encryption: bool,
    /// Number of destination-owned direct SSH tunnel processes requested for 3-host SSH/auto
    /// transfers (0 when not applicable; only forwarded on destination daemons when > 0).
    pub ssh_tunnels: usize,
}

impl RcpdConfig {
    /// Render this configuration into CLI arguments passed when spawning `rcpd`.
    #[must_use]
    pub fn to_args(&self) -> Vec<String> {
        let mut args = vec![
            format!("--max-workers={}", self.max_workers),
            format!("--max-blocking-threads={}", self.max_blocking_threads),
            format!("--ops-throttle={}", self.ops_throttle),
            format!("--iops-throttle={}", self.iops_throttle),
            format!("--chunk-size={}", self.chunk_size),
            format!("--no-cache={}", self.no_cache),
            format!("--overwrite-compare={}", self.overwrite_compare),
            format!(
                "--overwrite-manifest-max-entries={}",
                self.overwrite_manifest_max_entries
            ),
        ];
        match self.sparse {
            common::copy_data::SparsePolicy::Auto(min_size) => {
                args.push("--sparse=auto".to_string());
                args.push(format!("--sparse-min-size={}", min_size.get()));
            }
            common::copy_data::SparsePolicy::Always(block_size) => {
                args.push("--sparse=always".to_string());
                args.push(format!("--sparse-zero-block-size={}", block_size.get()));
            }
            common::copy_data::SparsePolicy::Never => {
                args.push("--sparse=never".to_string());
            }
        }
        if self.verbose > 0 {
            args.push(format!("-{}", "v".repeat(self.verbose as usize)));
        }
        if self.fail_early {
            args.push("--fail-early".to_string());
        }
        if self.preview_only {
            args.push("--preview-only".to_string());
        }
        match self.files_in_flight {
            RcpdFilesInFlight::Automatic => {}
            RcpdFilesInFlight::ResolvedAutomatic(value) => {
                args.push(format!("--resolved-automatic-files-in-flight={value}"));
            }
            RcpdFilesInFlight::Explicit(value) => {
                args.push(format!("--max-files-in-flight={value}"));
            }
            RcpdFilesInFlight::DeprecatedMaxOpenFiles(value) => {
                let value = match value {
                    common::ConcurrencyLimit::Unlimited => 0,
                    common::ConcurrencyLimit::Limited(value) => value.get(),
                };
                args.push(format!("--forwarded-legacy-files-in-flight={value}"));
            }
        }
        if self.dereference {
            args.push("--dereference".to_string());
        }
        if self.require_toctou_safe {
            args.push("--require-toctou-safe".to_string());
        }
        if self.overwrite {
            args.push("--overwrite".to_string());
            if let Some(ref filter) = self.overwrite_filter {
                args.push(format!("--overwrite-filter={filter}"));
            }
        }
        if self.ignore_existing {
            args.push("--ignore-existing".to_string());
        }
        if self.delete {
            args.push("--delete".to_string());
            if self.delete_excluded {
                args.push("--delete-excluded".to_string());
            }
        }
        if self.skip_specials {
            args.push("--skip-specials".to_string());
        }
        if let Some(ref prefix) = self.debug_log_prefix {
            args.push(format!("--debug-log-prefix={prefix}"));
        }
        if let Some(ref ranges) = self.port_ranges {
            args.push(format!("--port-ranges={ranges}"));
        }
        if self.progress {
            args.push("--progress".to_string());
        }
        if let Some(ref delay) = self.progress_delay {
            args.push(format!("--progress-delay={delay}"));
        }
        self.push_network_args(&mut args);
        self.push_profiling_args(&mut args);
        if !self.encryption {
            args.push("--no-encryption".to_string());
        }
        if self.ssh_tunnels > 0 {
            args.push(format!("--ssh-tunnels={}", self.ssh_tunnels));
        }
        self.push_auto_meta_args(&mut args);
        args
    }

    fn push_network_args(&self, args: &mut Vec<String>) {
        args.push(format!(
            "--remote-copy-conn-timeout-sec={}",
            self.remote_copy_conn_timeout_sec
        ));
        args.push(format!(
            "--remote-keepalive-sec={}",
            self.remote_keepalive_sec
        ));
        // network profile
        args.push(format!("--network-profile={}", self.network_profile));
        // tcp tuning (only if set)
        if let Some(v) = self.buffer_size {
            args.push(format!("--buffer-size={v}"));
        }
        if let Some(v) = self.buffer_retention_limit {
            args.push(format!("--buffer-retention-limit={v}"));
        }
        if let Some(rate) = self.bandwidth_limit {
            args.push(format!("--remote-bandwidth-limit={rate}"));
        }
        args.push(format!("--max-connections={}", self.max_connections));
        args.push(format!(
            "--pending-writes-multiplier={}",
            self.pending_writes_multiplier
        ));
    }

    fn push_profiling_args(&self, args: &mut Vec<String>) {
        // profiling options (only add --profile-level when a tracing-based profile layer is enabled)
        let profiling_enabled = self.chrome_trace_prefix.is_some()
            || self.flamegraph_prefix.is_some()
            || self
                .dial9
                .as_ref()
                .is_some_and(|dial9| dial9.scopes.tracing);
        if let Some(ref prefix) = self.chrome_trace_prefix {
            args.push(format!("--chrome-trace={prefix}"));
        }
        if let Some(ref prefix) = self.timings_prefix {
            args.push(format!("--timings={prefix}"));
        }
        if self.timings_detail {
            args.push("--timings-detail".to_string());
        }
        if let Some(ref prefix) = self.flamegraph_prefix {
            args.push(format!("--flamegraph={prefix}"));
        }
        if let Some(ref dial9) = self.dial9 {
            args.push(format!("--dial9-trace={}", dial9.prefix));
            args.push(format!("--dial9-trace-scope={}", dial9.scopes));
            args.push(format!("--dial9-max-size={}", dial9.max_total_size));
            if let Some(segment_size) = dial9.segment_size {
                args.push(format!("--dial9-segment-size={segment_size}"));
            }
            args.push(format!("--dial9-cpu-frequency={}", dial9.cpu_frequency_hz));
        }
        if profiling_enabled && let Some(level) = &self.profile_level {
            args.push(format!("--profile-level={level}"));
        }
        if self.tokio_console {
            args.push("--tokio-console".to_string());
        }
        if let Some(port) = self.tokio_console_port {
            args.push(format!("--tokio-console-port={port}"));
        }
    }

    fn push_auto_meta_args(&self, args: &mut Vec<String>) {
        // propagate the adaptive metadata-ops throttle settings to rcpd so a
        // remote copy uses the same control law as the master-side tool.
        if let Some(auto) = &self.auto_meta {
            args.push("--auto-meta-throttle".to_string());
            args.push(format!("--auto-meta-initial-cwnd={}", auto.initial_cwnd));
            args.push(format!("--auto-meta-min-cwnd={}", auto.min_cwnd));
            args.push(format!("--auto-meta-max-cwnd={}", auto.max_cwnd));
            args.push(format!("--auto-meta-alpha={}", auto.alpha));
            args.push(format!("--auto-meta-beta={}", auto.beta));
            args.push(format!(
                "--auto-meta-baseline-percentile={}",
                auto.baseline_percentile,
            ));
            args.push(format!(
                "--auto-meta-current-percentile={}",
                auto.current_percentile,
            ));
            args.push(format!("--auto-meta-increase-step={}", auto.increase_step));
            args.push(format!("--auto-meta-decrease-step={}", auto.decrease_step));
            args.push(format!(
                "--auto-meta-long-window={}",
                humantime::format_duration(auto.long_window),
            ));
            args.push(format!(
                "--auto-meta-short-window={}",
                humantime::format_duration(auto.short_window),
            ));
            args.push(format!(
                "--auto-meta-tick-interval={}",
                humantime::format_duration(auto.tick_interval),
            ));
        }
        // Only forward histogram flags when there's a log path: the panel-
        // only flag (--auto-meta-histogram) makes rcpd pay the synchronous
        // accumulator lock cost on every probe, but rcpd's panel never
        // reaches the user (the master's remote-progress renderer doesn't
        // read the rcpd histogram registry). The log path is different —
        // it produces a concrete artifact on the rcpd's host that the user
        // can collect after the run.
        if let Some(path) = &self.auto_meta_histogram_log {
            args.push(format!("--auto-meta-histogram-log={path}"));
            args.push(format!(
                "--auto-meta-histogram-interval={}",
                humantime::format_duration(self.auto_meta_histogram_interval),
            ));
        }
    }
}

/// Role played by a spawned `rcpd` daemon in a remote copy session.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum RcpdRole {
    /// Reads source files and listens for destination connections.
    Source,
    /// Connects to the source daemon and writes destination files.
    Destination,
}

impl std::fmt::Display for RcpdRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Source => write!(f, "source"),
            Self::Destination => write!(f, "destination"),
        }
    }
}

impl std::str::FromStr for RcpdRole {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "source" => Ok(Self::Source),
            "destination" | "dest" => Ok(Self::Destination),
            _ => Err(anyhow::anyhow!("invalid role: {s}")),
        }
    }
}

/// TLS certificate fingerprint (SHA-256 of DER-encoded certificate).
pub type CertFingerprint = [u8; 32];

/// What EXTENDED metadata the SOURCE must read, beyond the `stat` it already does.
///
/// Two of the three fields are per-entry reads whose bytes are sent; the third buys one read on the
/// ROOT whose only product is a log line. All three answer the same question — what may the source
/// spend an xattr syscall on — so with every field false the source issues none, EXCEPT under
/// `--require-toctou-safe`: that flag arms the root notice from the source's own mirrored copy of
/// it rather than from here, so a strict run still pays the one root `listxattr` on an all-false
/// capture. Nothing per-entry is reachable that way — only `file_acl`/`dir_acl` open that door.
///
/// Carried in [`MasterHello::Source`] because the source otherwise has no way to know: only
/// [`MasterHello::Destination`] carries `preserve`, so without this the source would have to probe
/// unconditionally and every remote copy — including every one that does not want ACLs — would pay
/// a syscall per entry that `stat` cannot fold in. That cost is the whole reason `acl` is opt-in.
///
/// Deliberately NOT the whole `preserve` struct, and named for what it is. The source decides only
/// what to READ; the destination remains the sole authority on what is APPLIED. Handing the source
/// a `preserve` would invite a later reader to act on, say, `preserve.file.mode_mask` source-side,
/// which would be a bug. Every field [`MasterHello::Source`] already carries (`filter`, `dry_run`)
/// is of this same "what to read/send" kind. The name leaves room for an `-X`-style xattr option to
/// land here rather than growing another field.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct ExtendedMetadataCapture {
    /// Read each source FILE's `system.posix_acl_access`.
    pub file_acl: bool,
    /// Read each source DIRECTORY's access AND default ACLs.
    pub dir_acl: bool,
    /// Probe the source ROOT once for a POSIX ACL, so the source can say that this copy will not
    /// carry it across (see [`common::safedir::RootAclNotice`]).
    ///
    /// Independent of the two above: it is armed by the master's `preserve` asking for metadata
    /// fidelity AT ALL, and disarmed by a copy that asked for none — the reads above are armed by
    /// `preserve` asking for `acl` specifically, which is the case where there is nothing to warn
    /// about. A run at the shipped default sets all three to false and the source touches no xattr.
    pub root_acl_notice: bool,
}

impl ExtendedMetadataCapture {
    /// What a copy preserving `preserve` requires the source to read.
    ///
    /// The ONE derivation, called at the single master site that also sends `preserve` to the
    /// destination, so the two cannot disagree. That matters: the destination treats an all-`None`
    /// [`Metadata::acls`] as "the source had none, so CLEAR", so a capture that said `false` while
    /// the destination's `preserve` said `true` would silently strip every ACL instead of copying
    /// it. Symlinks are absent by construction — the kernel has no symlink ACL, and the settings
    /// parser rejects `l:acl`.
    #[must_use]
    pub fn for_preserve(preserve: &common::preserve::Settings) -> Self {
        Self {
            file_acl: preserve.file.acl,
            dir_acl: preserve.dir.acl,
            root_acl_notice: preserve.requests_preservation(),
        }
    }
}

impl From<ExtendedMetadataCapture> for common::safedir::RootAclNotice {
    /// The source's view of the notice, reassembled from what crossed the wire.
    ///
    /// `--require-toctou-safe` is absent here on purpose: it reaches the source `rcpd` as its own
    /// mirrored flag and is read from the process-global strict state, so it arms the notice on the
    /// host that actually runs the probe rather than travelling twice.
    fn from(capture: ExtendedMetadataCapture) -> Self {
        Self {
            wanted: capture.root_acl_notice,
            file_acl_preserved: capture.file_acl,
            dir_acl_preserved: capture.dir_acl,
        }
    }
}

/// Parse `<client_ip> <client_port> <server_ip> <server_port>` from OpenSSH's `SSH_CONNECTION`
/// environment variable into the concrete remote `sshd` socket address (`server_ip:server_port`).
#[must_use]
pub fn parse_ssh_connection_server_addr(value: &str) -> Option<std::net::SocketAddr> {
    let mut parts = value.split_whitespace();
    let _client_ip = parts.next()?;
    let _client_port = parts.next()?;
    let server_ip = match parts.next()?.parse::<std::net::IpAddr>().ok()? {
        std::net::IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map_or(std::net::IpAddr::V6(v6), std::net::IpAddr::V4),
        v4 @ std::net::IpAddr::V4(_) => v4,
    };
    let server_port = parts.next()?.parse::<u16>().ok()?;
    if server_ip.is_unspecified() || server_port == 0 {
        return None;
    }
    Some(std::net::SocketAddr::new(server_ip, server_port))
}

fn current_hostname() -> String {
    let mut buf = [0u8; 256];
    // safety: `buf` is valid for writes of `buf.len()` bytes.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    if rc != 0 {
        return String::new();
    }
    let len = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..len]).trim().to_owned()
}

/// Identity of the host and SSH server instance running an `rcpd` daemon or SSH mux session.
///
/// Used to verify that independent SSH tunnel connections (3-host primary/extra tunnels and
/// 2-host extra tunnels) land on the same peer rather than a different backend behind a
/// load-balanced SSH hostname.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct PeerIdentity {
    /// Hostname reported by the OS (`gethostname` / `uname -n`).
    pub hostname: String,
    /// Linux kernel boot UUID (`/proc/sys/kernel/random/boot_id`), when available.
    pub boot_id: Option<String>,
    /// Linux network namespace identifier (`readlink /proc/self/ns/net`), when available.
    /// Distinguishes distinct containers/namespaces sharing one host kernel.
    pub net_ns: Option<String>,
    /// Local `sshd` listening port parsed from `SSH_CONNECTION` (field 4), when available.
    /// Distinguishes distinct `sshd` instances on the same machine/namespace.
    pub ssh_server_port: Option<u16>,
}

impl PeerIdentity {
    /// Collect the current process's peer identity and optional concrete SSH server endpoint
    /// (`SSH_CONNECTION` fields 3 & 4) in-process.
    #[must_use]
    pub fn current() -> (Self, Option<std::net::SocketAddr>) {
        let hostname = current_hostname();
        let boot_id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let net_ns = std::fs::read_link("/proc/self/ns/net")
            .ok()
            .map(|p| p.to_string_lossy().into_owned())
            .filter(|s| !s.is_empty());
        let ssh_endpoint = std::env::var("SSH_CONNECTION")
            .ok()
            .and_then(|value| parse_ssh_connection_server_addr(&value));
        let identity = Self {
            hostname,
            boot_id,
            net_ns,
            ssh_server_port: ssh_endpoint.map(|addr| addr.port()),
        };
        (identity, ssh_endpoint)
    }

    /// Return true when `other` identifies the same peer host/network stack.
    ///
    /// When both `boot_id` and `net_ns` are established and match alongside `hostname`, both
    /// sessions share the same loopback network namespace even under SSH port translation, so a
    /// differing `ssh_server_port` alone does not reject the peer. When `boot_id` or `net_ns` is
    /// unavailable (e.g. non-Linux peers), `ssh_server_port` is still compared as a discriminator.
    #[must_use]
    pub fn matches(&self, other: &Self) -> bool {
        if self.hostname.is_empty() || other.hostname.is_empty() || self.hostname != other.hostname
        {
            return false;
        }
        let same_boot_id = match (&self.boot_id, &other.boot_id) {
            (Some(a), Some(b)) if a != b => return false,
            (Some(_), Some(_)) => true,
            _ => false,
        };
        let same_net_ns = match (&self.net_ns, &other.net_ns) {
            (Some(a), Some(b)) if a != b => return false,
            (Some(_), Some(_)) => true,
            _ => false,
        };
        if !(same_boot_id && same_net_ns)
            && let (Some(a), Some(b)) = (self.ssh_server_port, other.ssh_server_port)
            && a != b
        {
            return false;
        }
        true
    }

    /// Concise human-readable peer summary for error diagnostics.
    #[must_use]
    pub fn display_summary(&self) -> String {
        let mut parts = vec![if self.hostname.is_empty() {
            "<unknown-host>".to_owned()
        } else {
            self.hostname.clone()
        }];
        if let Some(port) = self.ssh_server_port {
            parts.push(format!("sshd_port={port}"));
        }
        if let Some(boot_id) = &self.boot_id {
            let prefix: String = boot_id.chars().take(8).collect();
            parts.push(format!("boot={prefix}"));
        }
        if let Some(net_ns) = &self.net_ns {
            parts.push(format!("netns={net_ns}"));
        }
        parts.join(", ")
    }
}

/// Serializable SSH connection target passed to a destination daemon for direct 3-host tunneling.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct SshTarget {
    /// Optional SSH username.
    pub user: Option<String>,
    /// Target hostname or IP address.
    pub host: String,
    /// Optional SSH TCP port override.
    pub port: Option<u16>,
}

impl From<&SshTarget> for crate::SshSession {
    fn from(target: &SshTarget) -> Self {
        Self {
            user: target.user.clone(),
            host: target.host.clone(),
            port: target.port,
        }
    }
}

/// How the destination daemon connects to the source daemon's control and data endpoints.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum DestinationTransport {
    /// Connect directly to `source_control_addr` and `source_data_addrs` (used for `tcp` and
    /// same-host copies).
    Direct,
    /// Connect to loopback endpoints backed by master-managed `-L`/`-R` SSH tunnels.
    MasterSshTunnel,
    /// Probe `source_control_addr` for `probe_timeout_sec`; if TCP connect fails, notify the
    /// master with [`RcpdToMaster::DirectConnectFailed`] and wait for
    /// [`MasterToRcpd::SshFallbackEndpoints`].
    AutoMasterSsh {
        /// Seconds to wait for the direct TCP probe before requesting SSH fallback.
        probe_timeout_sec: u64,
    },
    /// Open `ssh_tunnels` parallel `-L` tunnels directly from destination to `source_ssh`,
    /// forwarding to `tunnel_target_ip` on the source host (3-host explicit `ssh`).
    /// `dest_root` is excluded when choosing a local SSH control directory on the destination host.
    DirectSsh {
        /// SSH connection target for reaching the source host directly.
        source_ssh: SshTarget,
        /// IP address on the source host that `-L` port forwards connect to.
        tunnel_target_ip: std::net::IpAddr,
        /// Requested number of parallel destination-to-source SSH tunnels.
        ssh_tunnels: usize,
        /// Destination copy root excluded when selecting a local SSH control directory.
        dest_root: std::path::PathBuf,
        /// Expected peer identity of the source host for verifying direct SSH tunnels.
        source_peer: PeerIdentity,
        /// Concrete source `sshd` endpoint observed via `SSH_CONNECTION`, used for node pinning.
        source_node_endpoint: Option<std::net::SocketAddr>,
    },
    /// Probe `source_control_addr` for `probe_timeout_sec`; if TCP connect fails, emit a slow-path
    /// notice and open `ssh_tunnels` parallel `-L` tunnels directly from destination to
    /// `source_ssh` (3-host `auto`).
    /// `dest_root` is excluded when choosing a local SSH control directory on the destination host.
    AutoDirectSsh {
        /// Seconds to wait for the direct TCP probe before opening direct SSH tunnels.
        probe_timeout_sec: u64,
        /// SSH connection target for reaching the source host directly.
        source_ssh: SshTarget,
        /// IP address on the source host that `-L` port forwards connect to.
        tunnel_target_ip: std::net::IpAddr,
        /// Requested number of parallel destination-to-source SSH tunnels.
        ssh_tunnels: usize,
        /// Destination copy root excluded when selecting a local SSH control directory.
        dest_root: std::path::PathBuf,
        /// Expected peer identity of the source host for verifying direct SSH tunnels.
        source_peer: PeerIdentity,
        /// Concrete source `sshd` endpoint observed via `SSH_CONNECTION`, used for node pinning.
        source_node_endpoint: Option<std::net::SocketAddr>,
    },
}

/// Framed messages sent from master (`rcp`) to `rcpd` over SSH stdin.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum MasterToRcpd {
    /// Initial role configuration sent once after daemon readiness.
    Hello(Box<MasterHello>),
    /// Periodic liveness heartbeat when `--remote-keepalive-sec` is nonzero.
    Heartbeat,
    /// Loopback tunnel endpoints opened by the master after [`RcpdToMaster::DirectConnectFailed`].
    SshFallbackEndpoints {
        /// Forwarded loopback address for the source control listener.
        control_addr: std::net::SocketAddr,
        /// Forwarded loopback addresses for source data connections (empty on dry-run).
        data_addrs: Vec<std::net::SocketAddr>,
    },
}

/// Framed messages sent from `rcpd` to master (`rcp`) over SSH stdout.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum RcpdToMaster {
    /// Source daemon's TCP listener addresses for the destination to connect to.
    SourceHello(SourceMasterHello),
    /// Destination failed its `auto` direct-TCP probe and requests master-managed SSH tunnels.
    DirectConnectFailed {
        /// Diagnostic message explaining why the direct TCP probe failed.
        reason: String,
    },
    /// Final operation status, summary, and process runtime statistics.
    Result(RcpdResult),
    /// Forwarded tracing log event or progress snapshot.
    Tracing(common::remote_tracing::TracingMessage),
}

/// Per-session 256-bit shared secret for 1-RTT mutual HMAC-SHA256 authentication on SSH tunnels.
///
/// Authenticates SSH-forwarded loopback TCP streams to prevent unauthorized local connections
/// without adding a second bulk encryption layer inside SSH. Redacts its bytes in
/// [`std::fmt::Debug`] so logging [`MasterHello`] never exposes key material.
#[expect(
    missing_copy_implementations,
    reason = "32-byte session secret key material; require explicit clones rather than silent bitwise copies"
)]
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub struct SshAuthSecret([u8; 32]);

impl SshAuthSecret {
    /// Generate a fresh random 256-bit session secret.
    #[must_use]
    pub fn generate() -> Self {
        Self(rand::random())
    }

    /// Construct a secret from fixed bytes (primarily for deterministic wire/unit tests).
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Return the raw 32-byte key material.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl std::fmt::Debug for SshAuthSecret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SshAuthSecret([REDACTED])")
    }
}

/// Source↔Destination stream authentication and encryption policy carried inside [`MasterHello`].
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum PeerAuth {
    /// Direct TCP with mutual TLS 1.3 and SHA-256 certificate fingerprint pinning.
    Tls {
        /// Expected SHA-256 fingerprint of the peer's DER-encoded TLS certificate.
        peer_fingerprint: CertFingerprint,
    },
    /// Loopback-only 1-RTT mutual HMAC-SHA256 handshake over SSH-forwarded TCP (no bulk TLS).
    SshSharedSecret {
        /// Shared 256-bit secret for the loopback HMAC-SHA256 handshake.
        secret: SshAuthSecret,
    },
    /// Automatic transport: mutual TLS 1.3 on direct TCP, or loopback-only mutual HMAC-SHA256 on
    /// SSH fallback (never allowed from non-loopback peers).
    AutoTlsOrSshSecret {
        /// Expected SHA-256 certificate fingerprint when connecting over direct TLS.
        peer_fingerprint: CertFingerprint,
        /// Shared 256-bit secret when falling back to an SSH-forwarded loopback tunnel.
        secret: SshAuthSecret,
    },
    /// Explicit `--no-encryption` opt-out (plaintext TCP with no peer authentication).
    None,
}

impl PeerAuth {
    /// Validate that the daemon's local TLS certificate presence matches this policy.
    ///
    /// # Errors
    ///
    /// Returns an error if `has_cert` does not match whether this policy requires a local TLS
    /// certificate (`true` for [`Self::Tls`] and [`Self::AutoTlsOrSshSecret`], `false` otherwise).
    pub fn validate_cert_presence(&self, has_cert: bool) -> anyhow::Result<()> {
        let expects_cert = matches!(self, Self::Tls { .. } | Self::AutoTlsOrSshSecret { .. });
        if has_cert != expects_cert {
            anyhow::bail!(
                "stream security configuration mismatch: TLS certificate presence ({has_cert}) does not match peer authentication policy ({self:?})"
            );
        }
        Ok(())
    }
}

/// Role-specific session configuration sent from master `rcp` to each `rcpd` at startup.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum MasterHello {
    /// Configuration sent to the source daemon.
    Source {
        /// Root source path to read from.
        src: std::path::PathBuf,
        /// Root destination path used to compute destination-relative paths.
        dst: std::path::PathBuf,
        /// Source↔Destination authentication and encryption policy.
        peer_auth: PeerAuth,
        /// Filter settings for include/exclude patterns (source-side filtering)
        filter: Option<common::filter::FilterSettings>,
        /// Dry-run mode for previewing operations
        dry_run: Option<common::config::DryRunMode>,
        /// Extended metadata the source must read per entry (currently: POSIX ACLs). When every
        /// field is false the source issues no xattr syscall at all.
        capture: ExtendedMetadataCapture,
        /// Seconds to wait for the destination's control connection before timing out.
        /// Widened beyond `--remote-copy-conn-timeout-sec` when `auto` fallback or 3-host SSH
        /// tunnel setup runs before destination connects.
        accept_timeout_sec: u64,
    },
    /// Configuration sent to the destination daemon.
    Destination {
        /// TCP address for control connection to source
        source_control_addr: std::net::SocketAddr,
        /// TCP addresses for data connections to source.
        /// Empty on `--dry-run`; otherwise non-empty (1 address for direct TCP, or one forwarded
        /// address per tunnel for multi-tunnel SSH).
        source_data_addrs: Vec<std::net::SocketAddr>,
        /// Source server identifier forwarded from [`SourceMasterHello::server_name`].
        server_name: String,
        /// Metadata preservation settings applied to destination entries.
        preserve: common::preserve::Settings,
        /// Source↔Destination authentication and encryption policy.
        peer_auth: PeerAuth,
        /// Preview-only mode; when `Some`, the source does not accept data connections and, with
        /// `--delete`, streams directory keep-sets for read-only prune preview.
        dry_run: Option<common::config::DryRunMode>,
        /// Filter settings for destination-side exclude protection under `--delete` (present when
        /// `--delete` is active without `--delete-excluded` and filters were configured).
        filter: Option<common::filter::FilterSettings>,
        /// Transport and fallback strategy for reaching the source daemon.
        transport: Box<DestinationTransport>,
    },
}

/// Startup handshake returned by the source `rcpd` after binding its TCP listeners.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SourceMasterHello {
    /// Externally-routable TCP address for control connection (bidirectional messages)
    pub control_addr: std::net::SocketAddr,
    /// Externally-routable TCP address for data connections (file transfers)
    pub data_addr: std::net::SocketAddr,
    /// IP address on the source host that SSH port forwards should target (`127.0.0.1` when
    /// listeners bound `0.0.0.0`, `::1` when listeners bound `::`, or the explicit bound IP
    /// address otherwise).
    pub tunnel_target_ip: std::net::IpAddr,
    /// Random server identifier generated by the source daemon for this session.
    pub server_name: String,
    /// Identity of the host/SSH instance running this source daemon, used to detect load-balanced
    /// SSH tunnel mismatches.
    pub peer_identity: PeerIdentity,
    /// Concrete `sshd` server address (`server_ip:server_port`) observed via `SSH_CONNECTION` on
    /// the source daemon, when running over SSH.
    pub ssh_node_endpoint: Option<std::net::SocketAddr>,
}

// re-export RuntimeStats from common for convenience
pub use common::RuntimeStats;

/// Terminal outcome reported by an `rcpd` daemon to master `rcp` at session end.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum RcpdResult {
    /// Copy completed without fatal errors.
    Success {
        /// Human-readable completion message.
        message: String,
        /// Aggregated copy counts reported by this daemon.
        summary: common::copy::Summary,
        /// Process CPU and memory statistics collected by this daemon.
        runtime_stats: common::RuntimeStats,
    },
    /// Copy encountered one or more errors or failed to complete.
    Failure {
        /// Formatted error chain describing the failure.
        error: String,
        /// Partial copy counts accumulated before failure.
        summary: common::copy::Summary,
        /// Process CPU and memory statistics collected before exit.
        runtime_stats: common::RuntimeStats,
        /// True when the source↔destination control session had already been established
        /// (including mutual TLS or SSH loopback HMAC authentication when enabled) before this
        /// failure occurred. When true, the peer may hold partial copy/skip counts and the master
        /// waits for its terminal result rather than cancelling it after the pre-connection
        /// peer-failure grace timer.
        peer_connected: bool,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_entry(name: &str) -> ExistingEntry {
        ExistingEntry {
            name: std::path::PathBuf::from(name),
            is_file: true,
            metadata: Metadata {
                mode: 0o644,
                uid: 0,
                gid: 0,
                atime: 0,
                mtime: 0,
                atime_nsec: 0,
                mtime_nsec: 0,
                acls: WireAcls::Unknown,
            },
            size: 0,
        }
    }

    #[test]
    fn chunk_manifest_empty_yields_no_chunks() {
        assert!(chunk_manifest(vec![], MANIFEST_CHUNK_BYTE_BUDGET).is_empty());
    }

    #[test]
    fn chunk_manifest_small_is_single_chunk() {
        let entries: Vec<_> = (0..100).map(|i| mk_entry(&format!("f{i}.txt"))).collect();
        let chunks = chunk_manifest(entries, MANIFEST_CHUNK_BYTE_BUDGET);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].len(), 100);
    }

    #[test]
    fn chunk_manifest_splits_and_preserves_all_entries_in_order() {
        let entries: Vec<_> = (0..1000)
            .map(|i| mk_entry(&format!("file_{i:04}.dat")))
            .collect();
        // a tiny budget forces many chunks (each entry estimate is name.len() + 64 ≈ ~78 bytes)
        let chunks = chunk_manifest(entries.clone(), 256);
        assert!(
            chunks.len() > 1,
            "tiny budget should produce multiple chunks"
        );
        // frame-safety property: every multi-entry chunk stays within budget, so a chunk frame
        // never approaches the control stream's frame limit
        for chunk in &chunks {
            if chunk.len() > 1 {
                let total: usize = chunk.iter().map(estimate_entry_size).sum();
                assert!(total <= 256, "multi-entry chunk exceeds budget: {total}");
            }
        }
        // reassembly invariant: concat preserves every entry, in order, with nothing lost
        let flat: Vec<_> = chunks.into_iter().flatten().collect();
        assert_eq!(flat.len(), entries.len());
        for (got, want) in flat.iter().zip(entries.iter()) {
            assert_eq!(got.name, want.name);
        }
    }

    #[test]
    fn chunk_manifest_entry_larger_than_budget_gets_its_own_chunk() {
        // budget smaller than a single entry: each still lands in its own chunk (never dropped).
        let chunks = chunk_manifest(vec![mk_entry("a"), mk_entry("b")], 1);
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].len(), 1);
        assert_eq!(chunks[1].len(), 1);
    }

    #[test]
    fn chunk_manifest_splits_a_large_manifest_at_the_production_budget() {
        // a realistically large directory manifest (more than two budgets' worth) must split into
        // multiple frames with the PRODUCTION budget — not just an artificially tiny one — so a
        // change to the budget or to `estimate_entry_size` that breaks chunking at real scale is
        // caught. built in memory (no files), so it stays a fast unit test.
        let per_entry = estimate_entry_size(&mk_entry("file_0000000.dat"));
        let n = (MANIFEST_CHUNK_BYTE_BUDGET / per_entry) * 2 + 1000;
        let entries: Vec<_> = (0..n)
            .map(|i| mk_entry(&format!("file_{i:07}.dat")))
            .collect();
        let chunks = chunk_manifest(entries.clone(), MANIFEST_CHUNK_BYTE_BUDGET);
        assert!(
            chunks.len() > 1,
            "a manifest larger than the 4 MiB budget must span multiple chunks, got {}",
            chunks.len()
        );
        // every multi-entry chunk stays within the real budget (frame-safety)
        for chunk in &chunks {
            if chunk.len() > 1 {
                let total: usize = chunk.iter().map(estimate_entry_size).sum();
                assert!(
                    total <= MANIFEST_CHUNK_BYTE_BUDGET,
                    "a chunk exceeds the production budget: {total}"
                );
            }
        }
        // reassembly invariant at production scale: concat preserves every entry, in order
        let flat: Vec<_> = chunks.into_iter().flatten().collect();
        assert_eq!(
            flat.len(),
            entries.len(),
            "reassembly must preserve every entry"
        );
        assert!(
            flat.iter().zip(&entries).all(|(a, b)| a.name == b.name),
            "reassembly must preserve order"
        );
    }

    #[test]
    fn metadata_carries_acl_bytes_verbatim_through_a_wire_round_trip() {
        // the bytes must survive serialization UNCHANGED and in order: POSIX.1e requires canonical
        // entry order and the destination kernel rejects anything else with EINVAL, so any
        // re-encoding on the way through would fail at `fsetxattr` rather than silently.
        let access: Vec<u8> = (0u8..=200).collect();
        let default: Vec<u8> = (0u8..=100).rev().collect();
        let meta = mk_entry("f").metadata.with_acls(&common::safedir::Acls {
            access: Some(access.clone()),
            default: Some(default.clone()),
        });
        // through the same codec the streams use, so this pins the real wire behavior
        let bytes = bitcode::serialize(&meta).unwrap();
        let back: Metadata = bitcode::deserialize(&bytes).unwrap();
        // and the round trip reproduces the applier-side shape exactly
        assert_eq!(
            back.captured_acls(),
            Some(common::safedir::Acls {
                access: Some(access),
                default: Some(default),
            })
        );
    }

    #[test]
    fn metadata_built_from_a_stat_snapshot_carries_unknown_acls() {
        // neither `From` impl has an fd to probe, so both must leave the ACLs Unknown rather than
        // guess — a site that should carry ACLs makes a visible `with_acls` call instead. Unknown
        // tells the destination to leave the destination entry's ACLs alone; only a visible
        // capture may produce the all-`None` CLEAR request.
        let meta = Metadata::from(&std::fs::metadata(".").unwrap());
        assert_eq!(meta.captured_acls(), None);
    }

    #[test]
    fn with_acls_round_trips_the_absent_case_as_a_clear_request() {
        // Captured-with-both-None is distinct from Unknown: it is the authoritative "the source
        // has no ACL", which the destination applies by REMOVING the attributes.
        let meta = mk_entry("f")
            .metadata
            .with_acls(&common::safedir::Acls::default());
        assert_eq!(meta.captured_acls(), Some(common::safedir::Acls::default()));
    }

    #[test]
    fn capture_mirrors_the_preserve_settings_it_is_derived_from() {
        // the one derivation: a capture that said `false` while the destination's `preserve` said
        // `true` would make every entry arrive with all-`None` ACLs, which the destination reads as
        // "clear" — stripping ACLs instead of copying them. Pinned per type, since the two flags are
        // independent.
        assert_eq!(
            ExtendedMetadataCapture::for_preserve(&common::preserve::preserve_all_with_acls()),
            ExtendedMetadataCapture {
                file_acl: true,
                dir_acl: true,
                // armed by the run asking for preservation, but the per-kind flags above then turn
                // the probe away: there is nothing to warn about once both kinds are carried across
                root_acl_notice: true,
            }
        );
        assert_eq!(
            ExtendedMetadataCapture::for_preserve(&common::preserve::preserve_all()),
            ExtendedMetadataCapture {
                file_acl: false,
                dir_acl: false,
                root_acl_notice: true,
            },
            "`all` deliberately excludes ACLs, so it must not make the source pay the per-entry \
             read — but it DID ask for metadata fidelity, so the one root probe behind the notice \
             is exactly the case the notice exists for"
        );
        let mut file_only = common::preserve::preserve_none();
        file_only.file.acl = true;
        assert_eq!(
            ExtendedMetadataCapture::for_preserve(&file_only),
            ExtendedMetadataCapture {
                file_acl: true,
                dir_acl: false,
                root_acl_notice: true,
            }
        );
    }

    #[test]
    fn a_copy_asking_for_no_preservation_makes_the_source_read_nothing() {
        // the whole point of the notice gate: a remote copy left at the shipped default must not
        // make the source touch a single xattr, root probe included
        assert_eq!(
            ExtendedMetadataCapture::for_preserve(&common::preserve::preserve_none()),
            ExtendedMetadataCapture::default(),
        );
    }

    #[test]
    fn the_notice_the_source_reassembles_matches_the_capture_it_came_from() {
        // the source has no `preserve` of its own, so the notice it acts on is rebuilt from the
        // wire; a field crossed over here would silence or misdirect the probe on the far host
        let capture = ExtendedMetadataCapture {
            file_acl: true,
            dir_acl: false,
            root_acl_notice: true,
        };
        assert_eq!(
            common::safedir::RootAclNotice::from(capture),
            common::safedir::RootAclNotice {
                wanted: true,
                file_acl_preserved: true,
                dir_acl_preserved: false,
            }
        );
    }

    fn minimal_rcpd_config() -> RcpdConfig {
        RcpdConfig {
            verbose: 0,
            fail_early: false,
            preview_only: false,
            max_workers: 0,
            max_blocking_threads: 0,
            files_in_flight: RcpdFilesInFlight::Explicit(common::ConcurrencyLimit::Limited(
                std::num::NonZeroUsize::new(4).unwrap(),
            )),
            ops_throttle: 0,
            iops_throttle: 0,
            chunk_size: 0,
            auto_meta: None,
            auto_meta_histogram: false,
            auto_meta_histogram_log: None,
            auto_meta_histogram_interval: std::time::Duration::from_secs(1),
            no_cache: common::copy_data::NoCache::default(),
            sparse: common::copy_data::SparsePolicy::default(),
            dereference: false,
            require_toctou_safe: false,
            overwrite: false,
            overwrite_compare: "size,mtime".to_string(),
            overwrite_filter: None,
            ignore_existing: false,
            delete: false,
            delete_excluded: false,
            skip_specials: false,
            debug_log_prefix: None,
            port_ranges: None,
            progress: false,
            progress_delay: None,
            remote_copy_conn_timeout_sec: 30,
            remote_keepalive_sec: crate::DEFAULT_REMOTE_KEEPALIVE_SEC,
            network_profile: crate::NetworkProfile::default(),
            buffer_size: None,
            buffer_retention_limit: None,
            bandwidth_limit: None,
            max_connections: 1,
            pending_writes_multiplier: 1,
            chrome_trace_prefix: None,
            timings_prefix: None,
            timings_detail: false,
            flamegraph_prefix: None,
            profile_level: None,
            tokio_console: false,
            tokio_console_port: None,
            dial9: None,
            encryption: true,
            ssh_tunnels: 0,
            overwrite_manifest_max_entries: DEFAULT_OVERWRITE_MANIFEST_MAX_ENTRIES,
        }
    }

    #[test]
    fn to_args_propagates_preview_startup_policy() {
        let mut config = minimal_rcpd_config();
        assert!(!config.to_args().iter().any(|arg| arg == "--preview-only"));
        config.preview_only = true;
        assert!(config.to_args().iter().any(|arg| arg == "--preview-only"));
    }

    #[test]
    fn to_args_propagates_remote_bandwidth_limit_only_when_set() {
        let mut config = minimal_rcpd_config();
        assert!(
            !config
                .to_args()
                .iter()
                .any(|arg| arg.starts_with("--remote-bandwidth-limit"))
        );
        config.bandwidth_limit = std::num::NonZeroU64::new(12_500_000);
        assert!(
            config
                .to_args()
                .iter()
                .any(|arg| arg == "--remote-bandwidth-limit=12500000")
        );
    }

    #[test]
    fn to_args_propagates_delete_flags() {
        let mut config = minimal_rcpd_config();
        let args = config.to_args();
        assert!(!args.iter().any(|arg| arg == "--delete"));
        assert!(!args.iter().any(|arg| arg == "--delete-excluded"));
        config.delete = true;
        let args = config.to_args();
        assert!(args.iter().any(|arg| arg == "--delete"));
        assert!(!args.iter().any(|arg| arg == "--delete-excluded"));
        config.delete_excluded = true;
        let args = config.to_args();
        assert!(args.iter().any(|arg| arg == "--delete"));
        assert!(args.iter().any(|arg| arg == "--delete-excluded"));
    }

    #[test]
    fn chunk_keep_names_splits_and_preserves_order() {
        let names: Vec<std::path::PathBuf> = (0..10)
            .map(|i| std::path::PathBuf::from(format!("entry_{i:02}")))
            .collect();
        // each entry is 8 + 16 = 24 bytes; budget 50 holds 2 entries per chunk
        let chunks = chunk_keep_names(names.clone(), 50);
        assert_eq!(chunks.len(), 5);
        assert!(chunks.iter().all(|chunk| chunk.len() == 2));
        let reassembled: Vec<std::path::PathBuf> = chunks.into_iter().flatten().collect();
        assert_eq!(reassembled, names);
        assert!(chunk_keep_names(Vec::new(), 50).is_empty());
    }

    #[test]
    fn to_args_propagates_scoped_timing_options() {
        let mut config = minimal_rcpd_config();
        config.timings_prefix = Some("/tmp/profile with spaces".to_string());
        config.timings_detail = true;
        let args = config.to_args();
        assert!(
            args.iter()
                .any(|arg| arg == "--timings=/tmp/profile with spaces")
        );
        assert!(args.iter().any(|arg| arg == "--timings-detail"));
        assert!(!args.iter().any(|arg| arg.starts_with("--profile-level=")));
    }

    #[test]
    fn to_args_propagates_dial9_options_and_profile_level_only_for_tracing_scope() {
        let mut config = minimal_rcpd_config();
        config.profile_level = Some("info".to_string());
        config.dial9 = Some(common::Dial9Config::with_defaults("/tmp/dial9 with spaces"));
        let args = config.to_args();
        assert!(
            args.iter()
                .any(|arg| arg == "--dial9-trace=/tmp/dial9 with spaces")
        );
        assert!(
            args.iter()
                .any(|arg| arg == "--dial9-trace-scope=tokio,cpu")
        );
        assert!(args.iter().any(|arg| arg == "--dial9-max-size=104857600"));
        assert!(args.iter().any(|arg| arg == "--dial9-cpu-frequency=99"));
        assert!(
            !args
                .iter()
                .any(|arg| arg.starts_with("--dial9-segment-size="))
        );
        assert!(
            !args.iter().any(|arg| arg.starts_with("--profile-level=")),
            "tokio,cpu dial9 without tracing scope must not forward --profile-level"
        );
        let dial9 = config.dial9.as_mut().unwrap();
        dial9.scopes.tracing = true;
        dial9.scopes.process = true;
        dial9.segment_size = Some(4 * 1024 * 1024);
        dial9.cpu_frequency_hz = 199;
        let args_with_tracing = config.to_args();
        assert!(
            args_with_tracing
                .iter()
                .any(|arg| arg == "--dial9-trace-scope=tokio,cpu,process,tracing")
        );
        assert!(
            args_with_tracing
                .iter()
                .any(|arg| arg == "--dial9-segment-size=4194304")
        );
        assert!(
            args_with_tracing
                .iter()
                .any(|arg| arg == "--dial9-cpu-frequency=199")
        );
        assert!(
            args_with_tracing
                .iter()
                .any(|arg| arg == "--profile-level=info")
        );
    }

    #[test]
    fn to_args_includes_overwrite_manifest_max_entries() {
        let mut config = minimal_rcpd_config();
        config.overwrite_manifest_max_entries = 123_456;
        let args = config.to_args();
        assert!(
            args.iter()
                .any(|a| a == "--overwrite-manifest-max-entries=123456"),
            "expected manifest cap flag in {args:?}"
        );
    }

    #[test]
    fn to_args_propagates_sparse_mode() {
        for (policy, expected_sparse, expected_min_size, expected_block_size) in [
            (
                common::copy_data::SparsePolicy::default(),
                "--sparse=auto",
                Some("--sparse-min-size=131072"),
                None,
            ),
            (
                common::copy_data::SparsePolicy::Auto(common::copy_data::SparseMinSize::new(0)),
                "--sparse=auto",
                Some("--sparse-min-size=0"),
                None,
            ),
            (
                common::copy_data::SparsePolicy::Auto(common::copy_data::SparseMinSize::new(
                    1024 * 1024,
                )),
                "--sparse=auto",
                Some("--sparse-min-size=1048576"),
                None,
            ),
            (
                common::copy_data::SparsePolicy::Always(
                    common::copy_data::SparseZeroBlockSize::default(),
                ),
                "--sparse=always",
                None,
                Some("--sparse-zero-block-size=4096"),
            ),
            (
                common::copy_data::SparsePolicy::Always(
                    common::copy_data::SparseZeroBlockSize::new(64 * 1024).unwrap(),
                ),
                "--sparse=always",
                None,
                Some("--sparse-zero-block-size=65536"),
            ),
            (
                common::copy_data::SparsePolicy::Always(
                    common::copy_data::SparseZeroBlockSize::new(4097).unwrap(),
                ),
                "--sparse=always",
                None,
                Some("--sparse-zero-block-size=4097"),
            ),
            (
                common::copy_data::SparsePolicy::Never,
                "--sparse=never",
                None,
                None,
            ),
        ] {
            let mut config = minimal_rcpd_config();
            config.sparse = policy;
            let args = config.to_args();
            assert!(
                args.iter().any(|arg| arg == expected_sparse),
                "expected {expected_sparse} in {args:?}"
            );
            let min_size_args: Vec<_> = args
                .iter()
                .filter(|arg| arg.starts_with("--sparse-min-size="))
                .map(String::as_str)
                .collect();
            assert_eq!(
                min_size_args,
                expected_min_size.into_iter().collect::<Vec<_>>(),
                "unexpected min-size args for {policy:?}: {args:?}"
            );
            let block_args: Vec<_> = args
                .iter()
                .filter(|arg| arg.starts_with("--sparse-zero-block-size="))
                .map(String::as_str)
                .collect();
            assert_eq!(
                block_args,
                expected_block_size.into_iter().collect::<Vec<_>>(),
                "unexpected block-size args for {policy:?}: {args:?}"
            );
        }
    }

    #[test]
    fn to_args_propagates_finite_files_in_flight() {
        let mut config = minimal_rcpd_config();
        config.files_in_flight = RcpdFilesInFlight::Explicit(common::ConcurrencyLimit::Limited(
            std::num::NonZeroUsize::new(7).unwrap(),
        ));
        let args = config.to_args();
        assert!(args.iter().any(|arg| arg == "--max-files-in-flight=7"));
    }

    #[test]
    fn to_args_propagates_explicit_unlimited_files_in_flight() {
        let mut config = minimal_rcpd_config();
        config.files_in_flight = RcpdFilesInFlight::Explicit(common::ConcurrencyLimit::Unlimited);
        let args = config.to_args();
        assert!(
            args.iter()
                .any(|arg| arg == "--max-files-in-flight=unlimited")
        );
        assert!(
            !args
                .iter()
                .any(|arg| arg.starts_with("--forwarded-legacy-files-in-flight"))
        );
    }

    #[test]
    fn to_args_preserves_legacy_finite_files_in_flight() {
        let mut config = minimal_rcpd_config();
        config.files_in_flight = RcpdFilesInFlight::DeprecatedMaxOpenFiles(
            common::ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(7).unwrap()),
        );
        let args = config.to_args();
        assert!(
            args.iter()
                .any(|arg| arg == "--forwarded-legacy-files-in-flight=7")
        );
        assert!(!args.iter().any(|arg| arg.starts_with("--max-open-files")));
    }

    #[test]
    fn to_args_preserves_legacy_unlimited_files_in_flight() {
        let mut config = minimal_rcpd_config();
        config.files_in_flight =
            RcpdFilesInFlight::DeprecatedMaxOpenFiles(common::ConcurrencyLimit::Unlimited);
        let args = config.to_args();
        assert!(
            args.iter()
                .any(|arg| arg == "--forwarded-legacy-files-in-flight=0")
        );
        assert!(!args.iter().any(|arg| arg.starts_with("--max-open-files")));
    }

    #[test]
    fn to_args_propagates_effective_connection_count() {
        let mut config = minimal_rcpd_config();
        config.max_connections = 7;
        assert!(
            config
                .to_args()
                .iter()
                .any(|arg| arg == "--max-connections=7")
        );
    }

    #[test]
    fn rcpd_config_omits_an_automatic_file_limit_override() {
        let mut config = minimal_rcpd_config();
        config.files_in_flight = RcpdFilesInFlight::Automatic;
        let args = config.to_args();
        assert!(!args.iter().any(|arg| arg.contains("files-in-flight")));
        assert!(!args.iter().any(|arg| arg.starts_with("--max-open-files")));
    }

    #[test]
    fn rcpd_config_marks_a_resolved_automatic_file_limit() {
        let mut config = minimal_rcpd_config();
        config.files_in_flight =
            RcpdFilesInFlight::ResolvedAutomatic(std::num::NonZeroUsize::new(7).unwrap());
        let args = config.to_args();
        assert!(
            args.iter()
                .any(|arg| arg == "--resolved-automatic-files-in-flight=7")
        );
        assert!(
            !args
                .iter()
                .any(|arg| arg.starts_with("--max-files-in-flight"))
        );
    }

    #[test]
    fn rcpd_config_uses_the_public_argument_for_an_explicit_finite_limit() {
        let mut config = minimal_rcpd_config();
        config.files_in_flight = RcpdFilesInFlight::Explicit(common::ConcurrencyLimit::Limited(
            std::num::NonZeroUsize::new(7).unwrap(),
        ));
        let args = config.to_args();
        assert!(args.iter().any(|arg| arg == "--max-files-in-flight=7"));
    }

    #[test]
    fn to_args_mirrors_require_toctou_safe() {
        let mut config = minimal_rcpd_config();
        config.require_toctou_safe = true;
        let args = config.to_args();
        assert!(
            args.iter().any(|a| a == "--require-toctou-safe"),
            "expected --require-toctou-safe in {args:?}"
        );
        let config = minimal_rcpd_config();
        assert!(
            !config
                .to_args()
                .iter()
                .any(|a| a == "--require-toctou-safe"),
            "flag must be omitted when off"
        );
    }

    // an rcpd that does not get the budget keeps hanging on a vanished peer while the master
    // recovers — which looks fixed and is worse than today's symmetric hang
    #[test]
    fn to_args_propagates_remote_keepalive_sec() {
        let mut config = minimal_rcpd_config();
        config.remote_keepalive_sec = 45;
        assert!(
            config
                .to_args()
                .iter()
                .any(|a| a == "--remote-keepalive-sec=45"),
            "expected the keepalive budget in {:?}",
            config.to_args()
        );
        // 0 disables keepalive and must travel as faithfully as any other value
        config.remote_keepalive_sec = 0;
        assert!(
            config
                .to_args()
                .iter()
                .any(|a| a == "--remote-keepalive-sec=0"),
            "expected the disabling value to be passed through, not dropped"
        );
        let default_args = minimal_rcpd_config().to_args();
        assert!(
            default_args.iter().any(|a| a
                == &format!(
                    "--remote-keepalive-sec={}",
                    crate::DEFAULT_REMOTE_KEEPALIVE_SEC
                )),
            "the default must be passed explicitly so rcpd cannot drift from the master: {default_args:?}"
        );
    }

    #[test]
    fn to_args_omits_auto_meta_throttle_when_none() {
        let args = minimal_rcpd_config().to_args();
        // throttle-specific flags must be absent when auto_meta is None
        let throttle_flags = [
            "--auto-meta-throttle",
            "--auto-meta-initial-cwnd",
            "--auto-meta-min-cwnd",
            "--auto-meta-max-cwnd",
            "--auto-meta-alpha",
            "--auto-meta-beta",
            "--auto-meta-baseline-percentile",
            "--auto-meta-current-percentile",
            "--auto-meta-increase-step",
            "--auto-meta-decrease-step",
            "--auto-meta-long-window",
            "--auto-meta-short-window",
            "--auto-meta-tick-interval",
        ];
        for flag in throttle_flags {
            assert!(
                !args.iter().any(|a| a.starts_with(flag)),
                "throttle flag {flag} should not be emitted when auto_meta is None: {args:?}",
            );
        }
        // histogram flag, log, and interval must all be absent when histograms are off
        for arg in &args {
            assert!(
                !arg.starts_with("--auto-meta-histogram"),
                "must not emit any histogram flag when histograms are off, found: {arg}",
            );
        }
    }

    #[test]
    fn to_args_propagates_all_auto_meta_fields() {
        let mut config = minimal_rcpd_config();
        config.auto_meta = Some(common::AutoMetaThrottleConfig {
            initial_cwnd: 8,
            min_cwnd: 2,
            max_cwnd: 128,
            alpha: 1.2,
            beta: 1.6,
            increase_step: 2,
            decrease_step: 3,
            baseline_percentile: 0.4,
            current_percentile: 0.6,
            long_window: std::time::Duration::from_secs(20),
            short_window: std::time::Duration::from_secs(2),
            tick_interval: std::time::Duration::from_millis(75),
        });
        let args = config.to_args();
        let has = |needle: &str| args.iter().any(|a| a == needle);
        let has_prefix = |needle: &str| args.iter().any(|a| a.starts_with(needle));
        assert!(has("--auto-meta-throttle"));
        assert!(has("--auto-meta-initial-cwnd=8"));
        assert!(has("--auto-meta-min-cwnd=2"));
        assert!(has("--auto-meta-max-cwnd=128"));
        assert!(has_prefix("--auto-meta-alpha=1.2"));
        assert!(has_prefix("--auto-meta-beta=1.6"));
        assert!(has_prefix("--auto-meta-baseline-percentile=0.4"));
        assert!(has_prefix("--auto-meta-current-percentile=0.6"));
        assert!(has("--auto-meta-increase-step=2"));
        assert!(has("--auto-meta-decrease-step=3"));
        assert!(has_prefix("--auto-meta-long-window="));
        assert!(has_prefix("--auto-meta-short-window="));
        assert!(has_prefix("--auto-meta-tick-interval="));
    }

    #[test]
    fn to_args_omits_histogram_flags_when_disabled() {
        // Critical for backward compatibility: existing rcpd binaries
        // built without histogram support reject --auto-meta-histogram-*
        // flags, so we must not emit them on every remote copy.
        let mut config = minimal_rcpd_config();
        config.auto_meta_histogram = false;
        config.auto_meta_histogram_log = None;
        let args = config.to_args();
        for arg in &args {
            assert!(
                !arg.starts_with("--auto-meta-histogram"),
                "must not emit histogram flag when disabled, found: {arg}",
            );
        }
    }

    #[test]
    fn to_args_omits_panel_only_flag_when_no_log_path() {
        // Panel-only --auto-meta-histogram is intentionally NOT forwarded
        // to rcpd: the panel never reaches the user (no plumbing in remote
        // progress), and forwarding would just add per-probe lock cost.
        let mut config = minimal_rcpd_config();
        config.auto_meta_histogram = true;
        config.auto_meta_histogram_log = None;
        let args = config.to_args();
        for arg in &args {
            assert!(
                !arg.starts_with("--auto-meta-histogram"),
                "panel-only flag must not be forwarded to rcpd, found: {arg}",
            );
        }
    }

    #[test]
    fn to_args_forwards_histogram_log_and_interval_when_log_path_set() {
        let mut config = minimal_rcpd_config();
        config.auto_meta_histogram = false; // panel-only off
        config.auto_meta_histogram_log = Some("/tmp/foo.hdr".into());
        config.auto_meta_histogram_interval = std::time::Duration::from_millis(500);
        let args = config.to_args();
        assert!(
            args.iter()
                .any(|a| a == "--auto-meta-histogram-log=/tmp/foo.hdr")
        );
        assert!(
            args.iter()
                .any(|a| a.starts_with("--auto-meta-histogram-interval="))
        );
        // The bare panel flag is NOT pushed; the log flag at parse time on
        // rcpd already implies the accumulator pipeline.
        assert!(
            !args.iter().any(|a| a == "--auto-meta-histogram"),
            "panel-only flag must not be forwarded; the log flag implies the pipeline",
        );
    }

    #[test]
    fn to_args_propagates_ssh_tunnels_only_when_nonzero() {
        let mut config = minimal_rcpd_config();
        assert!(
            !config
                .to_args()
                .iter()
                .any(|a| a.starts_with("--ssh-tunnels"))
        );
        config.ssh_tunnels = 8;
        assert!(config.to_args().iter().any(|a| a == "--ssh-tunnels=8"));
    }

    #[test]
    fn parse_ssh_connection_server_addr_handles_v4_v6_and_invalid() {
        assert_eq!(
            parse_ssh_connection_server_addr("10.0.0.1 54321 10.0.0.2 2222"),
            Some("10.0.0.2:2222".parse().unwrap())
        );
        assert_eq!(
            parse_ssh_connection_server_addr("::1 54321 ::1 22"),
            Some("[::1]:22".parse().unwrap())
        );
        assert_eq!(
            parse_ssh_connection_server_addr("::ffff:10.0.0.1 54321 ::ffff:10.0.0.2 2222"),
            Some("10.0.0.2:2222".parse().unwrap())
        );
        assert_eq!(
            parse_ssh_connection_server_addr("10.0.0.1 54321 0.0.0.0 22"),
            None
        );
        assert_eq!(
            parse_ssh_connection_server_addr("10.0.0.1 54321 10.0.0.2 0"),
            None
        );
        assert_eq!(parse_ssh_connection_server_addr("bad"), None);
    }

    #[test]
    fn peer_identity_matches_distinguishes_host_boot_netns_and_port() {
        let base = PeerIdentity {
            hostname: "node01".to_owned(),
            boot_id: Some("11111111-1111-1111-1111-111111111111".to_owned()),
            net_ns: Some("net:[4026531992]".to_owned()),
            ssh_server_port: Some(22),
        };
        assert!(base.matches(&base));
        assert!(!base.matches(&PeerIdentity {
            hostname: "node02".to_owned(),
            ..base.clone()
        }));
        assert!(!base.matches(&PeerIdentity {
            boot_id: Some("22222222-2222-2222-2222-222222222222".to_owned()),
            ..base.clone()
        }));
        assert!(!base.matches(&PeerIdentity {
            net_ns: Some("net:[4026532000]".to_owned()),
            ..base.clone()
        }));
        // when both boot_id and net_ns match, a different SSH ingress port (port translation) still
        // identifies the same node and loopback stack
        assert!(base.matches(&PeerIdentity {
            ssh_server_port: Some(2202),
            ..base.clone()
        }));
        // when boot_id or net_ns is unavailable, ssh_server_port still distinguishes peers
        let non_linux_a = PeerIdentity {
            hostname: "node01".to_owned(),
            boot_id: None,
            net_ns: None,
            ssh_server_port: Some(22),
        };
        let non_linux_b = PeerIdentity {
            ssh_server_port: Some(2202),
            ..non_linux_a.clone()
        };
        assert!(!non_linux_a.matches(&non_linux_b));
        let empty = PeerIdentity {
            hostname: String::new(),
            boot_id: None,
            net_ns: None,
            ssh_server_port: None,
        };
        assert!(!empty.matches(&empty));
        assert!(!base.matches(&empty));
    }

    #[test]
    fn ssh_auth_secret_redacts_debug_output() {
        let secret = SshAuthSecret::from_bytes([0xab; 32]);
        assert_eq!(format!("{secret:?}"), "SshAuthSecret([REDACTED])");
        for auth in [
            PeerAuth::SshSharedSecret {
                secret: secret.clone(),
            },
            PeerAuth::AutoTlsOrSshSecret {
                peer_fingerprint: [0x11; 32],
                secret,
            },
        ] {
            let rendered = format!("{auth:?}");
            assert!(
                rendered.contains("REDACTED"),
                "expected redaction: {rendered}"
            );
            assert!(
                !rendered.contains("171") && !rendered.contains("ab"),
                "debug output must not leak secret bytes: {rendered}"
            );
        }
    }
}
