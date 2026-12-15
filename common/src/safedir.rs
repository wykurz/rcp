//! Safe, race-resistant directory traversal primitives.
//!
//! This module provides `O_NOFOLLOW`-based directory and file handle types that
//! prevent TOCTOU races by using file-descriptor-relative syscalls (`openat`,
//! `fstatat`) rather than path-based lookups. Every `open_dir`/`child` call
//! refuses to follow symlinks, so an attacker who races a directory walk cannot
//! redirect operations outside the intended tree.

use std::ffi::{CStr, OsStr};
use std::num::NonZeroUsize;
use std::os::fd::{AsFd, BorrowedFd, IntoRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::task;

use std::os::unix::io::{AsRawFd, RawFd};

use nix::fcntl::{AT_FDCWD, AtFlags, OFlag, openat, readlinkat};
use nix::sys::stat::{FileStat, Mode, fchmod, fstat, fstatat, futimens, mkdirat};
use nix::sys::time::TimeSpec;
use nix::unistd::{Gid, Uid, UnlinkatFlags, fchown, fchownat, linkat, symlinkat, unlinkat};

use crate::timing::metadata::{Phase as MetadataTimingPhase, scope as metadata_timing_scope};
use crate::walk::EntryKind;

mod blocking_job;
pub(crate) mod overlap;
mod proc_fd;

#[cfg(test)]
mod resource_tests;
#[cfg(test)]
mod timing_tests;

// ── Destination creation modes ───────────────────────────────────────────────

/// The mode a destination FILE is created with, before it has any contents.
///
/// Owner-only. The source mode is applied by [`set_file_metadata_owned`] once the last byte has been
/// written, so the file is never visible to anyone but the copier while it is being filled in —
/// the file counterpart of the directory split-chmod (see [`DST_DIR_CREATE_MODE`]).
///
/// Creating at the *final* mode instead would publish the destination before its contents exist,
/// giving a half-written file the audience its finished form was meant to have — at the default
/// `0o0777` mask, a world-readable source yields a world-readable destination from creation onward.
/// The sharper case needs the special bits preserved: a root copier holds `CAP_FSETID`, so writing
/// does not clear `S_ISUID`, and the destination carries `setuid` root while the source's owner is
/// still authoring its contents. That is not an exec window while the copy *runs* — our own write
/// descriptor is open, and `execve` refuses a file any process holds open for writing with
/// `ETXTBSY`. If the copier dies, closing that descriptor drops the protection; creation at the
/// final mode would leave a finished-looking setuid binary (see `docs/tocttou.md`). Withholding the
/// owner execute bit is deliberate too — a half-written executable should not be executable.
///
/// This is a constant rather than a [`Dir::create_file`] parameter so that no call site, present or
/// future, can create a destination file at a wide mode. Like any creation mode it is subject to
/// the umask, which can only narrow it further.
pub const DST_FILE_CREATE_MODE: u32 = 0o600;

/// The mode a destination DIRECTORY is created with, before it has any children.
///
/// Owner-only, plus the execute bit the copier needs to populate it. The source mode is applied
/// after every child has been written — by `CopyVisitor::dir_post` locally, and on directory
/// completion remotely.
pub const DST_DIR_CREATE_MODE: u32 = 0o700;

// ── Strict operand resolution (--require-toctou-safe) ────────────────────────
//
// A process-global, one-way switch armed by the TOCTOU linter (see
// `crate::toctou_check::run_linter`) when `--require-toctou-safe` proceeds. When
// armed, the two multi-component path resolutions in this module —
// `Dir::open_root_dir` and `Dir::open_parent_dir`, the only places an operand
// path is resolved — use `openat2(2)` with `RESOLVE_NO_SYMLINKS` instead of a
// plain `openat`, so a symlink in ANY component of an operand path fails closed
// with `ELOOP` at the open itself (not in a racy pre-check). This is a global
// rather than a threaded setting because it is per-process security policy that
// must cover every operand open in every engine (copy/link/rm/chmod, local and
// rcpd) without widening each Settings struct and the rcpd spawn contract; it is
// armed once before the async runtime starts and never unset.

static STRICT_OPERAND_RESOLUTION: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

tokio::task_local! {
    /// The weak admission reference inherited by fd-owning blocking metadata work in this task.
    static FD_ADMISSION: throttle::FdAdmission;
}

/// Run `future` with a weak admission reference available to safedir blocking work.
///
/// Tokio cannot cancel a `spawn_blocking` closure after it starts. Without this scope, cancelling
/// the async waiter drops its operation guard even though the detached closure may still own a
/// duplicated directory or entry fd. [`run_metadata_probed_blocking`] upgrades the reference for
/// each such closure, keeping the original admission slot occupied until that fd-owning owner
/// finishes. The ambient reference is deliberately weak: dropping the concrete guard before
/// directory recursion still releases capacity even while this scope remains on the stack.
/// Tokio task locals are not inherited by `tokio::spawn`; every spawned entry worker must install
/// its own scope after it receives admission.
pub fn with_fd_admission<F>(
    admission: throttle::FdAdmission,
    future: F,
) -> impl std::future::Future<Output = F::Output>
where
    F: std::future::Future,
{
    FD_ADMISSION.scope(admission, future)
}

/// Run `future` under `admission` when this traversal uses an fd-admission pool.
pub(crate) fn with_optional_fd_admission<F>(
    admission: Option<throttle::FdAdmission>,
    future: F,
) -> impl std::future::Future<Output = F::Output>
where
    F: std::future::Future,
{
    match admission {
        Some(admission) => futures::future::Either::Left(FD_ADMISSION.scope(admission, future)),
        None => futures::future::Either::Right(future),
    }
}

/// Arm strict operand resolution for the rest of this process (one-way).
///
/// Called by the TOCTOU linter when `--require-toctou-safe` proceeds; not
/// intended to be called from anywhere else.
pub fn enable_strict_operand_resolution() {
    STRICT_OPERAND_RESOLUTION.store(true, std::sync::atomic::Ordering::Release);
}

/// Whether strict operand resolution is armed for this process.
#[must_use]
pub fn strict_operand_resolution() -> bool {
    STRICT_OPERAND_RESOLUTION.load(std::sync::atomic::Ordering::Acquire)
}

/// Open `path` with `openat2(2)`, refusing to resolve ANY symlink component
/// (`RESOLVE_NO_SYMLINKS`, which also implies `RESOLVE_NO_MAGICLINKS`). A
/// symlink anywhere in the path fails with `ELOOP`.
#[cfg(target_os = "linux")]
fn openat2_no_symlinks(path: &Path, flags: OFlag) -> nix::Result<OwnedFd> {
    use nix::fcntl::{OpenHow, ResolveFlag, openat2};
    let how = OpenHow::new()
        .flags(flags)
        .resolve(ResolveFlag::RESOLVE_NO_SYMLINKS);
    // bounded retry: with resolve restrictions openat2 can return EAGAIN when the
    // kernel detects a rename race during resolution (see openat2(2)); retrying a
    // handful of times resolves transient races without risking an unbounded loop.
    let mut attempts = 0;
    loop {
        match openat2(AT_FDCWD, path, how) {
            Err(nix::errno::Errno::EAGAIN) if attempts < 4 => attempts += 1,
            other => return other,
        }
    }
}

/// Whether this kernel supports `openat2(2)` (Linux 5.6+), probed once.
///
/// Strict operand resolution is impossible without it, so
/// `--require-toctou-safe` refuses to run when this returns `false`.
#[cfg(target_os = "linux")]
#[must_use]
pub fn openat2_available() -> bool {
    static PROBE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *PROBE.get_or_init(|| {
        // "/" always exists and is a directory; ENOSYS is the only expected failure
        !matches!(
            openat2_no_symlinks(Path::new("/"), OFlag::O_PATH | OFlag::O_CLOEXEC),
            Err(nix::errno::Errno::ENOSYS)
        )
    })
}

/// Non-Linux builds have no `openat2`; `--require-toctou-safe` already refuses
/// to run there (the hardened walk is Linux-only), so this is only consulted to
/// render an accurate `--toctou-check` note.
#[cfg(not(target_os = "linux"))]
#[must_use]
pub fn openat2_available() -> bool {
    false
}

// ── FileMeta ──────────────────────────────────────────────────────────────────

/// A snapshot of filesystem metadata obtained via `fstat`/`fstatat`.
///
/// Implements [`crate::preserve::Metadata`] so callers can apply these fields
/// to another entry with the existing `set_*_metadata` helpers.
#[derive(Clone, Debug)]
#[expect(
    missing_copy_implementations,
    reason = "96-byte metadata snapshot is cloned explicitly rather than implicitly copied"
)]
pub struct FileMeta {
    uid: u32,
    gid: u32,
    atime: i64,
    atime_nsec: i64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
    mode: u32,
    size: u64,
    blocks: u64,
    dev: u64,
    ino: u64,
}

impl FileMeta {
    fn from_stat(st: &FileStat) -> Self {
        Self {
            uid: st.st_uid,
            gid: st.st_gid,
            atime: st.st_atime,
            atime_nsec: st.st_atime_nsec,
            mtime: st.st_mtime,
            mtime_nsec: st.st_mtime_nsec,
            ctime: st.st_ctime,
            ctime_nsec: st.st_ctime_nsec,
            mode: st.st_mode,
            size: u64::try_from(st.st_size).unwrap_or(0),
            blocks: u64::try_from(st.st_blocks).unwrap_or(0),
            dev: st.st_dev,
            ino: st.st_ino,
        }
    }

    /// Number of 512-byte blocks allocated for this entry (`st_blocks`).
    #[must_use]
    pub fn blocks(&self) -> u64 {
        self.blocks
    }

    /// The device number of the filesystem this entry lives on.
    #[must_use]
    pub fn dev(&self) -> u64 {
        self.dev
    }

    /// The entry's inode number.
    #[must_use]
    pub fn ino(&self) -> u64 {
        self.ino
    }

    /// Returns the modification time captured by the classification stat.
    pub(crate) fn modified(&self) -> std::io::Result<std::time::SystemTime> {
        use std::time::{Duration, UNIX_EPOCH};
        if !(0..1_000_000_000).contains(&self.mtime_nsec) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid timestamp",
            ));
        }
        // the fractional second is positive even when the whole-second field is negative
        let fractional = UNIX_EPOCH + Duration::from_nanos(self.mtime_nsec.cast_unsigned());
        let seconds = Duration::from_secs(self.mtime.unsigned_abs());
        if self.mtime < 0 {
            fractional.checked_sub(seconds)
        } else {
            fractional.checked_add(seconds)
        }
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid timestamp"))
    }
}

impl crate::preserve::Metadata for FileMeta {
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
        use std::os::unix::fs::PermissionsExt;
        std::fs::Permissions::from_mode(self.mode)
    }
    fn ctime(&self) -> i64 {
        self.ctime
    }
    fn ctime_nsec(&self) -> i64 {
        self.ctime_nsec
    }
    fn size(&self) -> u64 {
        self.size
    }
}

// ── EntryKind classification ───────────────────────────────────────────────────

fn kind_from_stat(st: &FileStat) -> EntryKind {
    let mode = st.st_mode;
    // use libc mode-classification macros via their bit patterns (POSIX S_IFMT)
    // S_IFREG = 0o0100000, S_IFDIR = 0o0040000, S_IFLNK = 0o0120000
    let ifmt = mode & libc::S_IFMT;
    match ifmt {
        libc::S_IFREG => EntryKind::File,
        libc::S_IFDIR => EntryKind::Dir,
        libc::S_IFLNK => EntryKind::Symlink,
        _ => EntryKind::Special,
    }
}

// ── Handle ────────────────────────────────────────────────────────────────────

/// An open, classified handle to a filesystem entry obtained via `O_PATH|O_NOFOLLOW`.
///
/// The fd is opened with `O_PATH`, so it cannot be used for reading; it exists
/// solely to identify the entry (for further `openat` calls relative to it) and
/// to carry the stat snapshot. A symlink entry is never followed: it yields a
/// `Handle` with `kind() == EntryKind::Symlink`.
#[derive(Debug)]
pub struct Handle {
    fd: OwnedFd,
    kind: EntryKind,
    dev: u64,
    ino: u64,
    meta: FileMeta,
}

/// The pinned inode and stable identity needed to create or recognize a hard link.
#[derive(Debug)]
pub(crate) struct HardLinkSource {
    fd: OwnedFd,
    identity: (u64, u64),
}

impl HardLinkSource {
    pub(crate) fn matches(&self, other: &Handle) -> bool {
        other.kind() == EntryKind::File && self.identity == (other.dev(), other.ino())
    }
}

/// A regular hard-link source, or the full classification needed to dispatch another entry.
pub(crate) enum LinkChild {
    File(HardLinkSource),
    Other(Handle),
}

impl LinkChild {
    const FIELDS: rustix::fs::StatxFlags =
        rustix::fs::StatxFlags::TYPE.union(rustix::fs::StatxFlags::INO);

    fn from_statx(
        fd: OwnedFd,
        result: &rustix::io::Result<rustix::fs::Statx>,
    ) -> std::io::Result<Self> {
        use rustix::fs::{FileType, StatxFlags};
        use rustix::io::Errno;
        match result {
            Ok(st)
                if StatxFlags::from_bits_retain(st.stx_mask).contains(Self::FIELDS)
                    && FileType::from_raw_mode(st.stx_mode.into()).is_file() =>
            {
                let dev = rustix::fs::makedev(st.stx_dev_major, st.stx_dev_minor);
                return Ok(Self::File(HardLinkSource {
                    fd,
                    identity: (dev, st.stx_ino),
                }));
            }
            Ok(_)
            | Err(Errno::NOSYS | Errno::OPNOTSUPP | Errno::INVAL | Errno::PERM | Errno::ACCESS) => {
            }
            Err(error) => return Err((*error).into()),
        }
        // a stale hint, partial mask or unavailable statx still dispatches from the same inode
        let handle = Handle::from_fd(fd)?;
        Ok(if handle.kind() == EntryKind::File {
            Self::File(handle.into_link_source())
        } else {
            Self::Other(handle)
        })
    }
}

/// The classification, identity, and size needed to remove an occupied destination slot.
///
/// Unlike [`Handle`], this snapshot does not keep an inode pinned. Overwrite removal operates by
/// name through a pinned parent directory, so retaining the entry fd cannot bind the later by-name
/// removal to that inode. Converting to this snapshot closes the classification fd while preserving
/// the input-overlap and accounting data the removal path needs.
#[derive(Clone, Copy, Debug)]
pub struct RemovalSnapshot {
    kind: EntryKind,
    identity: (u64, u64),
    size: u64,
}

impl RemovalSnapshot {
    /// The entry classification captured during overwrite planning.
    #[must_use]
    pub fn kind(self) -> EntryKind {
        self.kind
    }

    pub(crate) fn identity(self) -> (u64, u64) {
        self.identity
    }

    /// The entry size captured during overwrite planning.
    #[must_use]
    pub fn size(self) -> u64 {
        self.size
    }
}

impl Handle {
    fn from_fd(fd: OwnedFd) -> std::io::Result<Self> {
        let st = fstatat(&fd, "", AtFlags::AT_EMPTY_PATH).map_err(nix_to_io)?;
        Ok(Self {
            fd,
            kind: kind_from_stat(&st),
            dev: st.st_dev,
            ino: st.st_ino,
            meta: FileMeta::from_stat(&st),
        })
    }

    pub(crate) fn into_link_source(self) -> HardLinkSource {
        HardLinkSource {
            fd: self.fd,
            identity: (self.dev, self.ino),
        }
    }

    /// The entry's classification (File / Dir / Symlink / Special).
    #[must_use]
    pub fn kind(&self) -> EntryKind {
        self.kind
    }

    /// The device number of the entry.
    #[must_use]
    pub fn dev(&self) -> u64 {
        self.dev
    }

    /// The inode number of the entry.
    #[must_use]
    pub fn ino(&self) -> u64 {
        self.ino
    }

    /// A snapshot of the entry's metadata at the time the handle was opened.
    #[must_use]
    pub fn meta(&self) -> &FileMeta {
        &self.meta
    }

    /// Consume this handle and retain only the data needed for overwrite removal.
    #[must_use]
    pub fn into_removal_snapshot(self) -> RemovalSnapshot {
        RemovalSnapshot {
            kind: self.kind,
            identity: (self.dev, self.ino),
            size: self.meta.size,
        }
    }

    /// Borrow the underlying file descriptor.
    #[must_use]
    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }

    /// Duplicate this handle, sharing the same pinned inode via a `dup`'d
    /// (`F_DUPFD_CLOEXEC`) `O_PATH` file descriptor and copying the cached
    /// classification + stat snapshot.
    ///
    /// This is a pure fd dup — it opens nothing, follows nothing, and stats
    /// nothing on the filesystem, so it preserves every TOCTOU property of the
    /// original `O_PATH|O_NOFOLLOW` handle (the clone pins the exact same inode and
    /// cannot be redirected by a concurrent rename/symlink swap). It lets a walk
    /// that classifies an entry once hand an owned handle to a deferred (post-order)
    /// step without a second `openat`/`fstatat` on the entry.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if duplicating the underlying `O_PATH` file descriptor fails.
    pub fn try_clone(&self) -> std::io::Result<Self> {
        Ok(Self {
            fd: self.fd.try_clone()?,
            kind: self.kind,
            dev: self.dev,
            ino: self.ino,
            meta: self.meta.clone(),
        })
    }

    /// Read this symlink's target and metadata from the one pinned `O_PATH` fd: the target via the
    /// empty-path `readlinkat` ([`read_link_handle`]) and the metadata from this handle's `fstat`
    /// snapshot. Both describe the same pinned inode, so they are a faithful pair (the symlink
    /// analogue of [`Dir::open_file_read`]'s `(File, FileMeta)`). Errors if the handle is not a
    /// symlink (the empty-path read requires a symlink fd).
    ///
    /// # Errors
    ///
    /// Returns an I/O error if this handle does not refer to a symlink, duplicating the fd fails,
    /// or `readlinkat` fails.
    pub async fn read_symlink(
        &self,
        side: congestion::Side,
    ) -> std::io::Result<(std::path::PathBuf, FileMeta)> {
        let target = read_link_handle(self, side).await?;
        Ok((target, self.meta.clone()))
    }

    /// Reopen a pinned regular-file handle for reading via `/proc/self/fd`, staying bound to the
    /// exact inode this handle already pins.
    ///
    /// Rejects non-regular files with `EINVAL` (matching [`Dir::open_file_read`]). Requires
    /// `/proc` mounted, the same precondition as [`chmod_via_proc_fd`] and
    /// [`Dir::hard_link_handle_at`].
    pub(crate) async fn open_file_read(
        &self,
        side: congestion::Side,
    ) -> std::io::Result<std::fs::File> {
        if self.kind != EntryKind::File {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let owned = self.fd.try_clone()?;
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            let flags = OFlag::O_RDONLY | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
            let fd = proc_fd::ProcFd::new(owned.as_fd())
                .open(flags)
                .map_err(nix_to_io)?;
            let st = fstat(&fd).map_err(nix_to_io)?;
            if kind_from_stat(&st) != EntryKind::File {
                return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
            }
            Ok(std::fs::File::from(fd))
        })
        .await
    }
}

// ── Dir ───────────────────────────────────────────────────────────────────────

/// A directory file descriptor opened `O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC`.
///
/// All entry-level operations are relative to this fd, preventing TOCTOU races
/// that path-based lookups are vulnerable to.
///
/// The fd is held behind an `Arc` so per-entry operations can move an owned
/// reference into their `spawn_blocking` closure. Once a closure starts it is
/// not cancellable: if the surrounding future is then dropped (timeout,
/// `fail_early` abort, Ctrl-C) the closure keeps running detached. User work
/// still queued at `run_fd_admitted_blocking`'s handoff is instead reclaimed
/// synchronously with its captures; the Tokio wrapper does nothing if scheduled
/// later. Cloning the `Arc` (a refcount bump, no syscall) keeps the open file
/// description alive for a started closure's full duration even if the
/// originating `Dir` is dropped mid-flight, preserving the `openat` TOCTOU
/// guarantee. Later fd-relative methods (`open_file_read`, `create_file`,
/// `make_dir`, `entries`, `read_entries`, …) must follow this same clone-Arc-into-closure
/// shape.
#[derive(Debug)]
pub struct Dir {
    // immutable identity sampled from this exact held fd; mutable metadata is never cached
    captured_identity: Option<(u64, u64)>,
    fd: Arc<DirectoryDescriptor>,
    /// Which filesystem side this directory lives on, for congestion gating.
    side: congestion::Side,
    /// Whether a file created in THIS directory may inherit an access ACL that rcp has not
    /// sanitized — i.e. whether the directory may still carry a default ACL rcp took no
    /// responsibility for.
    ///
    /// `true` for every directory rcp merely OPENED: the ambient parent above a named operand
    /// (`open_parent_dir` / `open_root_dir`) and any reused directory before its lockdown. `false`
    /// only once rcp has made inheritance impossible: a `make_dir` (which strips both ACLs at
    /// creation under strict operand resolution) or a [`lockdown_reused_dir`] (which removes the
    /// default ACL for the copy's duration) — the ONLY two sites that clear it, via
    /// `Self::mark_children_cannot_inherit`.
    ///
    /// Consulted ONLY by the file-creation helpers, ONLY under `--require-toctou-safe`. The polarity is
    /// deliberately fail-safe: a stale `true` on an already-sanitized parent costs one wasted
    /// `fremovexattr` per created file; a wrong `false` would silently reopen the containment hole
    /// (docs/acls.md, "containment"), so nothing but the two sanitizing sites may clear it — and
    /// the ONE re-arming site may set it back: [`ReusedDirLock`]'s rollback restores the
    /// directory's original default ACL, so it stores `true` (before the restore syscall) or a
    /// file created after the rollback would inherit that ACL with the strip skipped. `Arc`d so
    /// `create_file`'s blocking closure can consult it AFTER its `openat` (a pre-closure snapshot
    /// races the rollback: the closure can run after the restore with a stale `false`).
    children_may_inherit: Arc<std::sync::atomic::AtomicBool>,
}

/// Owns the directory fd before the shared credit that accounts for its lifetime.
///
/// Field order makes the descriptor close before its last admission reference is released.
#[derive(Debug)]
struct DirectoryDescriptor {
    fd: OwnedFd,
    credit: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
}

impl DirectoryDescriptor {
    fn reopen(&self) -> std::io::Result<OwnedFd> {
        self.reopen_with_proc_open(|fd, flags| fd.open(flags))
    }

    fn reopen_with_proc_open(
        &self,
        open_proc: impl FnOnce(proc_fd::ProcFd<'_>, OFlag) -> nix::Result<OwnedFd>,
    ) -> std::io::Result<OwnedFd> {
        let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
        match openat(self.as_fd(), c".", flags, Mode::empty()) {
            Err(permission @ nix::errno::Errno::EACCES) => {
                // opening "." also needs search permission; the proc magic link opens the held
                // inode without that extra requirement, but still checks read permission.
                // self keeps the fd owned throughout the open, and following this trusted magic
                // link is intentional: O_NOFOLLOW would reject it
                open_proc(proc_fd::ProcFd::new(self.as_fd()), flags).map_err(|error| match error {
                    // an unavailable proc path must not make the held directory appear missing.
                    // retain resource and backend errors from an otherwise usable retry
                    nix::errno::Errno::ENOENT
                    | nix::errno::Errno::ENOTDIR
                    | nix::errno::Errno::ELOOP => permission,
                    error => error,
                })
            }
            result => result,
        }
        .map_err(nix_to_io)
    }

    fn listing_fd_with_seek(
        &self,
        seek: impl FnOnce(BorrowedFd<'_>) -> nix::Result<libc::off_t>,
    ) -> std::io::Result<OwnedFd> {
        match seek(self.as_fd()) {
            Ok(_) => self.fd.try_clone(),
            Err(nix::errno::Errno::ESPIPE) => {
                // nonseekable FUSE directories need a fresh description for each listing.
                // reopen stays on the held inode, including when "." lacks search permission.
                // each fallback adds an open/close pair
                self.reopen()
            }
            Err(error) => Err(nix_to_io(error)),
        }
    }
}

impl AsFd for DirectoryDescriptor {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl AsRawFd for DirectoryDescriptor {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

/// A directory entry read by a listing or streaming cursor.
///
/// The type hint comes from `d_type` and must be checked before acting on the entry.
#[derive(Debug)]
pub struct DirectoryEntry {
    /// Entry filename relative to the listed directory.
    pub name: std::ffi::OsString,
    /// Best-effort entry kind derived from `d_type`, or `None` for `DT_UNKNOWN`/unrecognized types.
    pub kind_hint: Option<EntryKind>,
}

#[cfg(test)]
type CursorReadHook = Box<dyn FnMut(usize, RawFd) -> std::io::Result<()> + Send>;

/// An independently opened directory stream whose offset survives batch boundaries.
pub struct DirectoryCursor {
    state: CursorState,
    #[cfg(test)]
    read_hook: Option<CursorReadHook>,
}

impl std::fmt::Debug for DirectoryCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &self.state {
            CursorState::Open { position, .. } => match position {
                CursorPosition::Unread => "Open(Unread)",
                CursorPosition::Reading => "Open(Reading)",
            },
            CursorState::Exhausted => "Exhausted",
            CursorState::Failed => "Failed",
        };
        f.debug_struct("DirectoryCursor")
            .field("state", &state)
            .finish_non_exhaustive()
    }
}

enum CursorState {
    Open {
        iterator: OwnedDirectoryStream,
        position: CursorPosition,
    },
    Exhausted,
    Failed,
}

enum CursorPosition {
    Unread,
    Reading,
}

impl DirectoryCursor {
    fn new(iterator: OwnedDirectoryStream) -> Self {
        Self {
            state: CursorState::Open {
                iterator,
                position: CursorPosition::Unread,
            },
            #[cfg(test)]
            read_hook: None,
        }
    }

    /// Read access and default ACLs from this cursor's open directory.
    ///
    /// The stream moves through the gated reads without opening or duplicating a descriptor.
    /// An error or cancellation ends this cursor; started work owns its stream and credit.
    /// Read ACLs before enumeration reaches EOF, which closes the stream.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the cursor is exhausted, previously failed or was interrupted, or
    /// reading the directory's ACL extended attributes fails.
    pub async fn read_acls(&mut self, side: congestion::Side) -> std::io::Result<Acls> {
        if matches!(self.state, CursorState::Exhausted) {
            return Err(std::io::Error::other("directory cursor is exhausted"));
        }
        let CursorState::Open { iterator, position } =
            std::mem::replace(&mut self.state, CursorState::Failed)
        else {
            return Err(std::io::Error::other(
                "directory cursor was interrupted or failed",
            ));
        };
        let (iterator, acls) = read_acls_owned(iterator, side, true).await?;
        self.state = CursorState::Open { iterator, position };
        Ok(acls)
    }

    /// Open a directory cursor by path, following symlinks for explicit dereferencing callers.
    ///
    /// # Errors
    ///
    /// Returns `InvalidInput` if strict operand resolution is enabled, or any I/O error from
    /// opening `path` or creating the directory stream.
    pub async fn open_following_symlinks(
        path: &Path,
        side: congestion::Side,
        credit: Arc<dyn std::fmt::Debug + Send + Sync>,
    ) -> std::io::Result<Self> {
        let path = path.to_owned();
        let iterator = run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            if strict_operand_resolution() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "following directory symlinks is incompatible with strict operand resolution",
                ));
            }
            let fd = openat(
                AT_FDCWD,
                &path,
                OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
                Mode::empty(),
            )
            .map_err(nix_to_io)?;
            let iterator = OwnedDirectoryStream::from_fd(fd, Some(credit))?;
            #[cfg(test)]
            let _visit = resource_tests::gate_opened_descriptor(iterator.as_raw_fd())?;
            Ok(iterator)
        })
        .await?;
        Ok(Self::new(iterator))
    }

    /// Read at most `limit` entries, excluding `.` and `..`; an empty batch means EOF.
    ///
    /// The first batch refreshes the description's position immediately before reading. Later
    /// batches preserve it; this is not a snapshot of a concurrently changing directory.
    ///
    /// Observed EOF closes the stream before returning the batch and makes later batches empty
    /// without admission or blocking work. A full batch alone does not establish EOF.
    ///
    /// An error or cancellation after admission ends this cursor. The blocking job then owns and
    /// closes its iterator, so a later call cannot rewind or duplicate already yielded entries.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the cursor previously failed or was interrupted, seeking the stream
    /// fails with an error other than `ESPIPE`, or `readdir` fails.
    pub async fn next_batch(
        &mut self,
        limit: NonZeroUsize,
    ) -> std::io::Result<Vec<DirectoryEntry>> {
        self.next_batch_with_seek(limit, |fd| {
            nix::unistd::lseek(fd, 0, nix::unistd::Whence::SeekSet)
        })
        .await
    }

    async fn next_batch_with_seek(
        &mut self,
        limit: NonZeroUsize,
        seek: impl FnOnce(BorrowedFd<'_>) -> nix::Result<libc::off_t> + Send + 'static,
    ) -> std::io::Result<Vec<DirectoryEntry>> {
        match self.state {
            CursorState::Exhausted => return Ok(Vec::new()),
            CursorState::Failed => {
                return Err(std::io::Error::other(
                    "directory cursor was interrupted or failed",
                ));
            }
            CursorState::Open { .. } => {}
        }
        // the stream is taken out of the cursor only after this wait: a caller that is cancelled
        // while it waits for its token leaves the cursor usable
        throttle::get_ops_token().await;
        let CursorState::Open {
            mut iterator,
            position,
        } = std::mem::replace(&mut self.state, CursorState::Failed)
        else {
            return Err(std::io::Error::other(
                "directory cursor was interrupted or failed",
            ));
        };
        #[cfg(test)]
        let mut read_hook = self.read_hook.take();
        let (state, entries) = run_fd_admitted_blocking(move || {
            if matches!(position, CursorPosition::Unread) {
                // refresh btrfs's open-time cutoff after all waits, before libc buffers entries.
                // a FUSE seek need not refresh the server's separately held backing description
                match seek(iterator.as_fd()) {
                    // this independent stream has never been read, so ESPIPE needs no reopen
                    Ok(_) | Err(nix::errno::Errno::ESPIPE) => {}
                    Err(error) => return Err(nix_to_io(error)),
                }
            }
            let mut entries = Vec::with_capacity(limit.get());
            while entries.len() < limit.get() {
                #[cfg(test)]
                if let Some(read_hook) = read_hook.as_mut() {
                    read_hook(entries.len(), iterator.as_raw_fd())?;
                }
                let Some(entry) = iterator.next_raw_entry()? else {
                    // close before callers process a short final batch or descend into children
                    drop(iterator);
                    return Ok((CursorState::Exhausted, entries));
                };
                if entry.name == "." || entry.name == ".." {
                    continue;
                }
                entries.push(entry);
            }
            Ok((
                CursorState::Open {
                    iterator,
                    position: CursorPosition::Reading,
                },
                entries,
            ))
        })
        .await?;
        self.state = state;
        Ok(entries)
    }
}

/// Owns one `DIR*` and its fd for a listing or a movable cursor.
#[derive(Debug)]
struct OwnedDirectoryStream {
    dir: std::ptr::NonNull<libc::DIR>,
    // closedir runs in Drop before fields release this shared descriptor credit
    _credit: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
}

// SAFETY: ownership is exclusive; the stream moves into one blocking job at a time, and no
// `readdir` call or entry reference can overlap a move to another thread.
unsafe impl Send for OwnedDirectoryStream {}

impl OwnedDirectoryStream {
    fn from_fd(
        fd: OwnedFd,
        credit: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
    ) -> std::io::Result<Self> {
        let owner = DirectoryDescriptor { fd, credit };
        // SAFETY: fd is valid and held exclusively. On failure fdopendir leaves it open, so
        // the owner closes it before releasing credit; on success closedir takes over the fd.
        let dir = std::ptr::NonNull::new(unsafe { libc::fdopendir(owner.as_raw_fd()) })
            .ok_or_else(std::io::Error::last_os_error)?;
        let _ = owner.fd.into_raw_fd();
        Ok(Self {
            dir,
            _credit: owner.credit,
        })
    }

    fn next_raw_entry(&mut self) -> std::io::Result<Option<DirectoryEntry>> {
        nix::errno::Errno::clear();
        // SAFETY: self exclusively owns the live stream, and the returned dirent is copied
        // before another readdir call or the stream's Drop can invalidate it.
        let raw = unsafe { libc::readdir(self.dir.as_ptr()) };
        if raw.is_null() {
            let errno = nix::errno::Errno::last_raw();
            return if errno == 0 {
                Ok(None)
            } else {
                Err(std::io::Error::from_raw_os_error(errno))
            };
        }
        // keep all record field access in the helper exercised by the focused Miri tests
        // SAFETY: readdir returns an aligned record in one live allocation, with initialized
        // d_type and a NUL-terminated d_name. Exclusive stream ownership keeps the record
        // unchanged until the helper has copied the fields
        Ok(Some(unsafe { directory_entry_from_raw(raw) }))
    }
}

/// Copy the name and advisory type from a directory record.
///
/// # Safety
///
/// `raw` must be non-null, aligned for `libc::dirent`, and point to the start of a directory record
/// with an initialized `d_type` and a NUL-terminated name at `d_name`'s offset. The entire byte range
/// from `raw` through the name's NUL must lie within one live allocation. The type and name bytes
/// must remain readable and unchanged until this returns.
unsafe fn directory_entry_from_raw(raw: *const libc::dirent) -> DirectoryEntry {
    // SAFETY: the caller guarantees `raw` is non-null, aligned, and covers `d_name` within one
    // live allocation. libc records can be smaller or larger than `libc::dirent`, so project
    // `d_name` without borrowing the nominal struct or fixed-size array.
    let name_ptr = unsafe { (&raw const (*raw).d_name).cast::<libc::c_char>() };
    // SAFETY: the caller guarantees `d_name` is a readable, NUL-terminated C string until return.
    let name = unsafe { CStr::from_ptr(name_ptr) };
    // SAFETY: the caller guarantees `raw` is non-null, aligned, and `d_type` is initialized.
    let dtype = unsafe { (*raw).d_type };
    DirectoryEntry {
        name: OsStr::from_bytes(name.to_bytes()).to_owned(),
        kind_hint: kind_hint_from_dtype(dtype),
    }
}

fn kind_hint_from_dtype(dtype: libc::c_uchar) -> Option<EntryKind> {
    match dtype {
        libc::DT_DIR => Some(EntryKind::Dir),
        libc::DT_LNK => Some(EntryKind::Symlink),
        libc::DT_REG => Some(EntryKind::File),
        libc::DT_FIFO | libc::DT_CHR | libc::DT_BLK | libc::DT_SOCK => Some(EntryKind::Special),
        _ => None,
    }
}

impl AsRawFd for OwnedDirectoryStream {
    fn as_raw_fd(&self) -> RawFd {
        // SAFETY: self owns the live DIR stream until Drop.
        unsafe { libc::dirfd(self.dir.as_ptr()) }
    }
}

impl AsFd for OwnedDirectoryStream {
    fn as_fd(&self) -> BorrowedFd<'_> {
        // SAFETY: this stream owns the descriptor until Drop, after the borrow ends
        unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
    }
}

impl Drop for OwnedDirectoryStream {
    fn drop(&mut self) {
        // SAFETY: fdopendir transferred this one stream to self on success.
        unsafe { libc::closedir(self.dir.as_ptr()) };
    }
}

/// Commit a completed blocking mutation unless its caller confirms that cleanup rolled it back.
/// Constructed only after the first mutation succeeds; queued work instead retains the callback.
struct MutationCommit<F: FnOnce()> {
    on_mutation: Option<F>,
}

impl<F: FnOnce()> MutationCommit<F> {
    fn new(on_mutation: F) -> Self {
        Self {
            on_mutation: Some(on_mutation),
        }
    }

    fn rollback(mut self) {
        self.on_mutation.take();
    }
}

impl<F: FnOnce()> Drop for MutationCommit<F> {
    fn drop(&mut self) {
        if let Some(on_mutation) = self.on_mutation.take() {
            on_mutation();
        }
    }
}

impl Dir {
    /// Wrap a directory fd rcp merely OPENED (as opposed to created): its inherited-ACL state is
    /// unknown, so files created in it must assume the worst — see `children_may_inherit`.
    fn opened(fd: OwnedFd, side: congestion::Side) -> Self {
        Self::opened_with_credit(fd, side, None)
    }

    fn opened_with_credit(
        fd: OwnedFd,
        side: congestion::Side,
        credit: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
    ) -> Self {
        Self {
            captured_identity: None,
            fd: Arc::new(DirectoryDescriptor { fd, credit }),
            side,
            children_may_inherit: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        }
    }

    /// Record that nothing created in this directory can inherit an ACL anymore — called by the
    /// two sanitizing sites (`make_dir`'s creation strip and [`lockdown_reused_dir`]'s default-ACL
    /// removal) and nothing else; see `children_may_inherit`.
    fn mark_children_cannot_inherit(&self) {
        self.children_may_inherit
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// Which filesystem side this directory lives on (for congestion gating).
    #[must_use]
    pub fn side(&self) -> congestion::Side {
        self.side
    }

    /// Open `path` as a directory fd.
    ///
    /// The final component is always opened with `O_NOFOLLOW`. If `dereference`
    /// is `false` and the final component is a symlink, the call fails with
    /// `ELOOP`. If `dereference` is `true` and the final component is a symlink,
    /// the call is retried without `O_NOFOLLOW` so the symlink is followed.
    ///
    /// The parent prefix is resolved normally (it is trusted) — unless strict
    /// operand resolution is armed (`--require-toctou-safe`), in which case the
    /// whole path is resolved `RESOLVE_NO_SYMLINKS` and a symlink in ANY
    /// component fails closed with `ELOOP`.
    ///
    /// # Errors
    ///
    /// Returns `InvalidInput` if `dereference` is combined with strict operand resolution, `ELOOP`
    /// if a disallowed symlink is encountered, `ENOTDIR` if `path` is not a directory, or any
    /// other I/O error from `openat`/`openat2`.
    pub async fn open_root_dir(
        path: &Path,
        dereference: bool,
        side: congestion::Side,
    ) -> std::io::Result<Self> {
        let path = path.to_owned();
        // run the blocking openat inside spawn_blocking, gated by the congestion
        // controller, matching the per-metadata-syscall pattern used across the crate.
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
            let mode = Mode::empty();
            #[cfg(target_os = "linux")]
            {
                if strict_operand_resolution() {
                    // --require-toctou-safe: `-L` is refused by the linter before strict
                    // mode can arm, so a dereference request here is an internal
                    // inconsistency; fail closed rather than follow a symlink.
                    if dereference {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "--dereference cannot be combined with strict operand resolution",
                        ));
                    }
                    return openat2_no_symlinks(&path, flags)
                        .map(|fd| Self::opened(fd, side))
                        .map_err(nix_to_io);
                }
            }
            match openat(AT_FDCWD, &path, flags, mode) {
                Ok(fd) => Ok(Self::opened(fd, side)),
                Err(nix::errno::Errno::ELOOP) if dereference => {
                    // final component is a symlink; follow it only when dereference=true
                    let follow_flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
                    openat(AT_FDCWD, &path, follow_flags, mode)
                        .map(|fd| Self::opened(fd, side))
                        .map_err(nix_to_io)
                }
                Err(e) => Err(nix_to_io(e)),
            }
        })
        .await
    }

    /// Open a TRUSTED command-line parent-prefix directory, resolving symlinks
    /// normally (the final component IS followed if it is a symlink).
    ///
    /// The trusted-boundary model (docs/tocttou.md, "Trusted boundary") trusts the directory named on
    /// the command line up to and including itself; only entries strictly BELOW
    /// it are hardened with `O_NOFOLLOW`. The parent prefix that CONTAINS the
    /// operand is therefore resolved like a normal path open — a symlinked parent
    /// (e.g. `rcp file symlink_to_dir/out`, where `symlink_to_dir` is a symlink to
    /// a real directory) must be followed into the real directory, not rejected
    /// with `ELOOP`/`ENOTDIR`.
    ///
    /// This differs from [`Self::open_root_dir`], which `O_NOFOLLOW`s the final
    /// component (the named operand itself) and only follows it when
    /// `dereference` is set. Use `open_parent_dir` for the operand's CONTAINER
    /// directory; use `open_root_dir` for the operand entry. Every descendant
    /// `openat` during the walk still uses `O_NOFOLLOW`, so the hardening below
    /// the named root is unaffected.
    ///
    /// Returns a [`TrustedDir`], the only retained/exposed symlink-following transition used by
    /// ordinary callers. The private dry-run preview parent opener follows the trusted prefix
    /// internally before beginning its nofollow descent. Crossing into the hardened tree below the
    /// named root is the explicit [`TrustedDir::into_tree`] step.
    ///
    /// Under strict operand resolution (`--require-toctou-safe`) the prefix must
    /// already be symlink-free: it is resolved `RESOLVE_NO_SYMLINKS`, and a
    /// symlink in any component fails closed with `ELOOP` instead of being
    /// followed. Pass fully-resolved operands (`realpath` output) in that mode.
    ///
    /// # Errors
    ///
    /// Returns `ELOOP` under strict operand resolution if any path component is a symlink,
    /// `ENOTDIR` if `path` is not a directory, or any other I/O error from `openat`/`openat2`.
    pub async fn open_parent_dir(
        path: &Path,
        side: congestion::Side,
    ) -> std::io::Result<TrustedDir> {
        let path = path.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
            #[cfg(target_os = "linux")]
            {
                if strict_operand_resolution() {
                    return openat2_no_symlinks(&path, flags)
                        .map(|fd| TrustedDir(Self::opened(fd, side)))
                        .map_err(nix_to_io);
                }
            }
            // a normal directory open: the kernel resolves the whole path following
            // symlinks, including the final (trusted parent) component. No O_NOFOLLOW.
            openat(AT_FDCWD, &path, flags, Mode::empty())
                .map(|fd| TrustedDir(Self::opened(fd, side)))
                .map_err(nix_to_io)
        })
        .await
    }

    /// Open a child directory entry by name, refusing to follow symlinks.
    ///
    /// The returned `Dir` carries the same congestion side as `self`.
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if `name` is not a single path component, `ELOOP` if `name` refers to a
    /// symlink, `ENOTDIR` if it refers to a non-directory entry, or any other `openat` I/O error.
    pub async fn open_dir(&self, name: &OsStr) -> std::io::Result<Self> {
        self.open_dir_with_credit(name, None, Ok).await
    }

    /// Open a child and read its held metadata in the same blocking job.
    ///
    /// The snapshot describes the returned directory even if its name is replaced. Later metadata
    /// changes remain observable through [`Self::meta`]. Ordinary opens do not pay for this stat.
    pub(crate) async fn open_dir_with_meta(
        &self,
        name: &OsStr,
    ) -> std::io::Result<(Self, FileMeta)> {
        self.open_dir_with_credit(name, None, Self::with_metadata_snapshot)
            .await
    }

    /// Open a child directory while retaining its caller's shared descriptor credit.
    ///
    /// The credit moves into blocking work before opening and remains owned by the returned
    /// directory, its independent cursors, and any fd-owning jobs that outlive cancellation.
    ///
    /// # Errors
    ///
    /// Returns the same I/O errors as [`Self::open_dir`].
    pub async fn open_dir_admitted(
        &self,
        name: &OsStr,
        credit: Arc<dyn std::fmt::Debug + Send + Sync>,
    ) -> std::io::Result<Self> {
        self.open_dir_with_credit(name, Some(credit), Ok).await
    }

    async fn open_dir_with_credit<T, F>(
        &self,
        name: &OsStr,
        credit: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
        finish: F,
    ) -> std::io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Self) -> std::io::Result<T> + Send + 'static,
    {
        // `O_NOFOLLOW`/`O_PATH` only guard the final path component, so a `name`
        // containing `/` could let openat traverse an intermediate symlink. Reject
        // multi-component names at runtime (debug_assert is compiled out in release).
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        // clone the Arc (refcount bump, no syscall) and move it into the blocking
        // closure so the open file description stays alive for the closure's full
        // duration even if this Dir is dropped after the closure starts (started
        // spawn_blocking work is not cancellable). see the Dir doc comment.
        let dir = self.fd.clone();
        let side = self.side;
        let name = name.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
            let fd =
                openat(dir.as_fd(), name.as_bytes(), flags, Mode::empty()).map_err(nix_to_io)?;
            let opened = Self::opened_with_credit(fd, side, credit);
            #[cfg(test)]
            let _visit = resource_tests::gate_opened_descriptor(opened.fd.as_raw_fd())?;
            finish(opened)
        })
        .await
    }

    fn with_metadata_snapshot(mut self) -> std::io::Result<(Self, FileMeta)> {
        let meta = snapshot_directory_meta(self.fd.as_fd())?;
        self.captured_identity = Some((meta.dev(), meta.ino()));
        Ok((self, meta))
    }

    /// Open a child regular file for reading, refusing to follow symlinks and never
    /// blocking on a FIFO. Returns the open file plus its metadata snapshot.
    ///
    /// `O_NONBLOCK` is included so that if an attacker races the directory entry to
    /// a FIFO between `getdents` and this `open`, the open returns immediately
    /// (`O_RDONLY|O_NONBLOCK` on a FIFO never blocks on Linux) rather than blocking
    /// forever waiting for a writer. `O_NOFOLLOW` prevents symlink following but
    /// does not catch FIFOs (they are not symlinks); the subsequent `fstat` +
    /// `S_ISREG` check rejects any non-regular file (FIFO, device, directory) with
    /// `EINVAL`. `O_NONBLOCK` persists on the returned `File`, which is harmless for
    /// regular-file I/O on a local fs.
    ///
    /// Fails with `EINVAL` if `name` is not a single path component, `ELOOP` if
    /// `name` is a symlink, or `EINVAL` (after open, via the `fstat`+`S_ISREG`
    /// check) if the entry is any non-regular type such as a FIFO, device, or
    /// directory.
    ///
    /// This is the canonical regular-file payload+metadata read: the returned `FileMeta` (not the
    /// classify [`Handle`]'s metadata) is what callers must apply/send, so bytes and metadata come
    /// from the same fd (read-side fidelity, see docs/tocttou.md).
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if `name` is not a single path component or is not a regular file, `ELOOP`
    /// if `name` is a symlink, or any other I/O error from `openat`/`fstat`.
    pub async fn open_file_read(&self, name: &OsStr) -> std::io::Result<(std::fs::File, FileMeta)> {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let dir = self.fd.clone();
        let side = self.side;
        let name = name.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            open_file_read_blocking(dir.as_fd(), &name)
        })
        .await
    }

    /// Open a regular file child for reading and, when opening succeeds, run `continuation` on
    /// the same blocking thread after the `Stat` congestion probe and operation permit complete.
    ///
    /// Shares the exact `O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC` + `fstat` + `S_ISREG`
    /// contract of [`Self::open_file_read`], while avoiding an extra blocking-pool hop for
    /// immediate fd-local follow-up work (such as sparse-extent probing) without folding that work
    /// into `MetadataOp::Stat` latency statistics. If opening fails, `continuation` is not invoked.
    ///
    /// # Errors
    ///
    /// Returns any open/stat error described in [`Self::open_file_read`], or any error returned by
    /// `continuation`.
    pub async fn open_file_read_and_then<C, T>(
        &self,
        name: &OsStr,
        continuation: C,
    ) -> std::io::Result<T>
    where
        C: FnOnce(std::fs::File, FileMeta) -> std::io::Result<T> + Send + 'static,
        T: Send + 'static,
    {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let dir = self.fd.clone();
        let side = self.side;
        let name = name.to_owned();
        run_metadata_probed_blocking_and_then(
            side,
            congestion::MetadataOp::Stat,
            move || open_file_read_blocking(dir.as_fd(), &name),
            move |(file, meta)| continuation(file, meta),
        )
        .await
    }

    /// `fstat` this directory's own held fd, returning its metadata snapshot.
    ///
    /// Lets a caller apply/send metadata from the held directory whose `read_entries` produced
    /// its contents (read-side fidelity, see docs/tocttou.md). A nonseekable listing reopens the
    /// held fd's directory inode. A separately opened classify [`Handle`] could instead refer to
    /// an inode swapped out before enumeration.
    /// Gated as `Stat`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `fstat` on the held directory descriptor fails.
    pub async fn meta(&self) -> std::io::Result<FileMeta> {
        let dir = self.fd.clone();
        let side = self.side;
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            let st = fstat(dir.as_fd()).map_err(nix_to_io)?;
            Ok(FileMeta::from_stat(&st))
        })
        .await
    }

    /// Read this directory's own access and default POSIX ACLs from its held fd.
    ///
    /// The directory counterpart of [`Self::meta`], and paired with it for the same reason: the
    /// ACLs a caller applies to the destination come from the held directory inode whose
    /// `read_entries` produced the contents being copied, including when a nonseekable listing
    /// reopens that fd's directory inode. Callers gate this on `d:acl` — see [`read_acls_fd`] for
    /// what the probe costs.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if listing or reading extended attributes on the held directory
    /// descriptor fails (other than `ENODATA` or `EOPNOTSUPP`, which yield `None`).
    pub async fn read_acls(&self) -> std::io::Result<Acls> {
        #[cfg(test)]
        let _visit = resource_tests::gate_directory_acl(self.fd.as_raw_fd())?;
        read_acls_owned(self.fd.clone(), self.side, true)
            .await
            .map(|(_, acls)| acls)
    }

    /// Read a child's current kind without opening it or following symlinks.
    ///
    /// This is a snapshot through the held parent, not a handle binding a later action to the
    /// entry. In particular, a missing name may appear immediately after this lookup.
    pub(crate) async fn child_kind(&self, name: &OsStr) -> std::io::Result<EntryKind> {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let dir = self.fd.clone();
        let side = self.side;
        let name = name.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            let st = fstatat(dir.as_fd(), name.as_bytes(), AtFlags::AT_SYMLINK_NOFOLLOW)
                .map_err(nix_to_io)?;
            Ok(kind_from_stat(&st))
        })
        .await
    }

    /// Open a child entry by name, classifying it without following symlinks.
    ///
    /// Uses `O_PATH|O_NOFOLLOW`, which yields a valid fd even for symlinks. The
    /// stat is then obtained via `fstatat` with `AT_EMPTY_PATH` on the resulting
    /// fd so the classification is always consistent with the opened entry.
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if `name` is not a single path component, or any I/O error from `openat`
    /// or `fstatat`.
    pub async fn child(&self, name: &OsStr) -> std::io::Result<Handle> {
        self.classify_child_with(name, Handle::from_fd).await
    }

    /// Pin a likely regular source and request only its immutable hard-link attributes.
    pub(crate) async fn child_for_link(&self, name: &OsStr) -> std::io::Result<LinkChild> {
        self.classify_child_with(name, |fd| {
            let stat =
                rustix::fs::statx(&fd, c"", rustix::fs::AtFlags::EMPTY_PATH, LinkChild::FIELDS);
            LinkChild::from_statx(fd, &stat)
        })
        .await
    }

    async fn classify_child_with<T: Send + 'static>(
        &self,
        name: &OsStr,
        classify: impl FnOnce(OwnedFd) -> std::io::Result<T> + Send + 'static,
    ) -> std::io::Result<T> {
        // see open_dir: `O_NOFOLLOW`/`O_PATH` only guard the final component, so a
        // `name` containing `/` could traverse an intermediate symlink. Reject
        // multi-component names at runtime (debug_assert is compiled out in release).
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        // clone the Arc (refcount bump, no syscall) and move it into the blocking
        // closure so the open file description stays alive for the closure's full
        // duration even if this Dir is dropped after the closure starts (started
        // spawn_blocking work is not cancellable). see the Dir doc comment.
        let dir = self.fd.clone();
        let side = self.side;
        let name = name.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            let flags = OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
            let fd =
                openat(dir.as_fd(), name.as_bytes(), flags, Mode::empty()).map_err(nix_to_io)?;
            #[cfg(test)]
            let raw = fd.as_raw_fd();
            let child = classify(fd)?;
            #[cfg(test)]
            let _gate = resource_tests::gate_classified_entry(raw)?;
            Ok(child)
        })
        .await
    }

    /// Confirm this directory's own held fd still refers to the same inode as
    /// `handle` (same `dev` + `ino`), returning `ESTALE` on mismatch.
    ///
    /// This compares the identity captured when this exact held directory was opened, or samples
    /// it through [`Self::meta`] when no identity was captured, against a classification [`Handle`].
    /// It closes the classify-to-`open_dir` window in the
    /// reused-destination-directory lockdown: `open_dir` re-resolves the name, so a concurrent
    /// rename could substitute a different directory between classification and the open.
    /// Comparing the opened fd's identity to the pinned classification handle catches that swap.
    /// The handle keeps the classified inode number from being recycled during the comparison.
    ///
    /// # Errors
    ///
    /// Returns `ESTALE` if this directory's `(dev, ino)` differs from `handle`, or an I/O error if
    /// reading this directory's metadata fails.
    pub async fn verify_same_inode(&self, handle: &Handle) -> std::io::Result<()> {
        let identity = self.identity().await?;
        if identity == (handle.dev(), handle.ino()) {
            Ok(())
        } else {
            Err(std::io::Error::from_raw_os_error(libc::ESTALE))
        }
    }

    /// Reuse immutable identity captured from this fd, or read it when none was captured.
    pub(crate) async fn identity(&self) -> std::io::Result<(u64, u64)> {
        Ok(if let Some(identity) = self.captured_identity {
            identity
        } else {
            let meta = self.meta().await?;
            (meta.dev(), meta.ino())
        })
    }

    /// Take uid ownership of this directory as the copier and restrict it to `mode`,
    /// atomically and verified. Used by the reused-destination-directory lockdown under
    /// [`strict_operand_resolution`]: taking ownership first means the directory's PRIOR
    /// owner can no longer `chmod` it back open while children are written.
    ///
    /// The sequence — inside ONE `spawn_blocking` closure (which runs to completion once it
    /// starts) — is ordered so that **every failure exit leaves the directory no wider than a
    /// successful copy would**:
    ///
    /// 1. `fchown` the owner to the effective uid (lock the prior owner out). Failing here
    ///    leaves the directory untouched — transparent, fail-safe.
    /// 2. `fchmod` to a plain `0o700` IMMEDIATELY. From here on any failure leaves the
    ///    directory owner-only, i.e. no wider than success. If this `fchmod` fails, roll the
    ///    ownership back to `orig_uid` and CHECK the rollback: a clean rollback fully restores
    ///    the pre-lockdown state (the failed `chmod` changed nothing); a rollback that ALSO
    ///    fails is a genuinely stuck state (a read-only/failing backend) reported with both
    ///    errnos — the caller fails closed, so no child is ever written there.
    /// 3. Reset the gid to `orig_gid` **only if it differs** (a prior owner raced a `chgrp`
    ///    between classification and step 1). This matters for a **setgid** directory:
    ///    children inherit the directory's gid, and finalization cannot repair children
    ///    already created. Writing only-when-different keeps the common case a no-op — never
    ///    an EPERM for a non-root copier that owns the directory but is not in its group — and
    ///    a difference implies a foreign-owned directory, so the copier took ownership in step
    ///    1 as root and can set any gid.
    /// 4. Re-add the setgid bit (`fchmod` to `mode`) when wanted, now that the gid is
    ///    `orig_gid`. Doing this AFTER the gid reset stops a non-privileged copier's `chmod`
    ///    from silently dropping `S_ISGID`.
    /// 5. Final `fstat` verifies the directory is owned by the effective uid, carries gid
    ///    `orig_gid`, and carries exactly `mode`. A filesystem that reports a successful
    ///    `chown`/`chmod` without honoring it (e.g. CIFS without unix extensions), or a
    ///    dropped `S_ISGID`, is caught here rather than descending into a still-exposed
    ///    directory. A verify failure still leaves the directory at the restrictive interim
    ///    mode from step 2/4.
    ///
    /// `orig_uid`/`orig_gid` are the owner/group captured at classification. Fails (typically
    /// `EPERM`) when the copier neither owns the directory nor is privileged — caller fails closed.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `fchown`, `fchmod`, or final `fstat` verification fails, or if
    /// ownership rollback fails to take effect.
    #[expect(clippy::similar_names, reason = "POSIX uid/gid pair")]
    pub async fn secure_as_copier(
        &self,
        mode: u32,
        orig_uid: u32,
        orig_gid: u32,
    ) -> std::io::Result<()> {
        self.secure_as_copier_with(mode, orig_uid, orig_gid, || {})
            .await
    }

    #[expect(clippy::similar_names, reason = "POSIX uid/gid pair")]
    async fn secure_as_copier_with(
        &self,
        mode: u32,
        orig_uid: u32,
        orig_gid: u32,
        on_mutation: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<()> {
        let fd = self.fd.clone();
        let euid = nix::unistd::geteuid().as_raw();
        run_metadata_probed_blocking(self.side, congestion::MetadataOp::Chmod, move || {
            let raw = fd.as_fd();
            #[cfg(test)]
            let _gate = resource_tests::gate_directory_lockdown(raw.as_raw_fd())?;
            // Take uid ownership — this locks the prior owner out of any further chown/chmod. If it
            // fails the directory is left untouched (transparent), which is fail-safe.
            fchown(raw, Some(Uid::from_raw(euid)), None).map_err(nix_to_io)?;
            // keep admission until this blocking job either rolls back or leaves a mutation,
            // including when the async waiter has been cancelled
            let mutation = MutationCommit::new(on_mutation);
            // Restrict to owner-only IMMEDIATELY, so EVERY later failure leaves the directory no wider
            // than a successful copy would. Drop to a plain 0o700 first — there is no special bit to
            // lose yet; the setgid bit (if wanted) is re-added below, once the gid is correct. If the
            // chmod fails, roll the ownership back AND CHECK the rollback, so we never silently leave
            // the directory copier-owned at its original (possibly permissive) mode.
            let restrict = || {
                #[cfg(test)]
                let _gate = resource_tests::gate_directory_lockdown_chmod(raw.as_raw_fd())?;
                fchmod(raw, Mode::from_bits_truncate(0o700)).map_err(nix_to_io)
            };
            if let Err(chmod_err) = restrict() {
                // roll the ownership back AND VERIFY it landed with an fstat: a non-honoring backend
                // can report a false chown success, so we must never claim a restore that did not
                // happen.
                let rollback = (|| {
                    #[cfg(test)]
                    let _gate =
                        resource_tests::gate_directory_lockdown_rollback(raw.as_raw_fd())?;
                    fchown(raw, Some(Uid::from_raw(orig_uid)), None).map_err(nix_to_io)?;
                    fstat(raw).map_err(nix_to_io)
                })();
                match rollback {
                    // rollback landed: back to the prior owner at its original mode (the failed chmod
                    // changed nothing). Report the chmod cause.
                    Ok(st) if st.st_uid == orig_uid => {
                        mutation.rollback();
                        return Err(chmod_err);
                    }
                    // rollback reported success but did not take effect (non-honoring backend).
                    Ok(st) => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            format!(
                                "reused-directory lockdown could not restrict the directory (chmod: \
                                 {chmod_err}); the ownership rollback did not take effect (directory \
                                 shows uid={}, expected {orig_uid}) — it is left copier-owned at its \
                                 original mode, refusing to descend (the filesystem may not honor \
                                 chown/chmod)",
                                st.st_uid,
                            ),
                        ));
                    }
                    Err(rb) => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            format!(
                                "reused-directory lockdown could not restrict the directory (chmod: \
                                 {chmod_err}) and could not roll ownership back (chown/stat: {rb}); \
                                 it is left owned by the copier at its original mode — refusing to \
                                 descend (the destination filesystem may be read-only or failing)"
                            ),
                        ));
                    }
                }
            }
            // VERIFY the takeover landed NOW — uid == copier and mode == exactly 0o700 — BEFORE the
            // fallible gid/setgid steps below run on a possibly-unverified directory. A backend that
            // reports a false chown/chmod success (e.g. CIFS without unix extensions) is thus caught
            // here rather than after more operations, and the directory is never descended into while
            // it might still be permissive.
            let st = fstat(raw).map_err(nix_to_io)?;
            if st.st_uid != euid || (st.st_mode & 0o7777) != 0o700 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!(
                        "reused-directory lockdown could not be verified: after chown+chmod the \
                         directory shows uid={} mode={:#o} (expected uid={} mode={:#o}); the \
                         filesystem may not honor chown/chmod (e.g. CIFS without unix extensions) — \
                         refusing to descend",
                        st.st_uid,
                        st.st_mode & 0o7777,
                        euid,
                        0o700,
                    ),
                ));
            }
            // The directory is now VERIFIED copier-owned at 0o700 (restrictive); every exit below
            // leaves it at least that restrictive. Reset the gid if a prior owner raced a `chgrp`
            // before the take — only when it differs, so the unchanged common case issues no gid write
            // (never an EPERM for a non-root copier that owns the directory but is not in its group).
            // A setgid directory's children must inherit the captured gid, not the raced one.
            if st.st_gid != orig_gid {
                fchown(raw, None, Some(Gid::from_raw(orig_gid))).map_err(nix_to_io)?;
            }
            // Re-add the setgid bit now that the gid is orig_gid (skipped when the interim mode is a
            // plain 0o700). Doing this AFTER the gid reset means a non-privileged copier's chmod
            // cannot silently drop S_ISGID — the kernel keeps it because the directory's gid is now
            // one the copier is in (or the copier is root, with CAP_FSETID).
            if mode != 0o700 {
                fchmod(raw, Mode::from_bits_truncate(mode)).map_err(nix_to_io)?;
            }
            // verify the whole takeover actually landed (uid, gid, mode); fail closed otherwise.
            let st = fstat(raw).map_err(nix_to_io)?;
            if st.st_uid != euid || st.st_gid != orig_gid || (st.st_mode & 0o7777) != mode {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!(
                        "reused-directory lockdown could not be verified: after takeover the \
                         directory shows uid={} gid={} mode={:#o} (expected uid={} gid={} \
                         mode={:#o}); the filesystem may not honor chown/chmod (e.g. CIFS without \
                         unix extensions), or the copier is not in the directory's group and lacks \
                         CAP_FSETID to keep setgid — refusing to descend",
                        st.st_uid,
                        st.st_gid,
                        st.st_mode & 0o7777,
                        euid,
                        orig_gid,
                        mode,
                    ),
                ));
            }
            Ok(())
        })
        .await
    }

    /// Create a child directory and return an open `Dir` handle to it (same side as self).
    ///
    /// Fails with `EINVAL` if `name` is not a single path component, or `EEXIST` if
    /// a directory (or any other entry) at `name` already exists.
    ///
    /// The `mkdirat`, the re-open, and (under strict operand resolution) the inherited-ACL strip
    /// all run inside ONE blocking closure, gated once as `MkDir`. That is a cancellation-safety
    /// requirement, not packaging: a queued job can be reclaimed before doing anything, while a
    /// closure that takes it runs every step to completion, so there is NO await point at which the
    /// directory exists but its sanitization has not happened. Splitting the steps across separate
    /// gated calls (as an earlier version did) leaves windows a `--fail-early` sibling abort can
    /// land in, abandoning an rcp-created directory that still carries the destination's inherited
    /// default ACL — inert at that moment (created owner-only, `ACL_MASK` empty), but poisoning the
    /// containment invariant for anything created under it later, including a rerun that cannot
    /// tell such an orphan from a user's own directory. For the same reason, a directory whose open
    /// or strip FAILS is removed (best-effort; it is empty and just created) inside the same closure
    /// rather than left behind unsanitized.
    ///
    /// # Inherited ACLs, and why the strip lives here
    ///
    /// A directory created under a parent that carries a DEFAULT ACL inherits both an access and a
    /// default ACL from it, and its own children then inherit in turn — so a destination tree's
    /// inheritance policy reaches straight through the directories rcp creates itself. Under
    /// [`strict_operand_resolution`] (`--require-toctou-safe`) that is contained by removing both
    /// ACLs from the new directory, which stops the chain for the directory's ENTIRE subtree:
    /// nothing created inside a stripped directory inherits anything. This is the containment half
    /// of the `--require-toctou-safe` invariant — *no destination entry that rcp CREATES carries an
    /// ACL entry that did not come from its source* — and stripping per DIRECTORY is what makes it
    /// 2 syscalls per directory and none per file created beneath one ([`Self::create_file`] pays
    /// its own single strip only in a parent rcp did NOT sanitize — the ambient parent of a direct
    /// file operand; see `children_may_inherit`).
    ///
    /// The strip belongs HERE rather than at each caller because this is the only `mkdirat` in the
    /// crate, and therefore the single creation site for both the local (`copy`/`link`) and remote
    /// (`rcpd`) destinations — a caller-side strip is one forgotten exit path away from leaving the
    /// hole open. The default path is untouched: it pays nothing, which is the whole point of making
    /// containment a strict-mode concern.
    ///
    /// `ENODATA` and `EOPNOTSUPP` are success for the strip (see `apply_one_acl`) — a directory
    /// with no inherited ACL, or on a filesystem that cannot hold one, already satisfies the
    /// post-condition. Any other errno fails the create (after the best-effort removal above), and
    /// the caller must fail closed rather than descend: an un-strippable default ACL is one every
    /// child written afterwards would inherit.
    ///
    /// **A consequence, deliberately taken.** Under `--require-toctou-safe` WITHOUT `d:acl` a fresh
    /// destination directory ends with NO ACL, even where the parent's default ACL would ordinarily
    /// have given it one. An administrator who set a default ACL on a destination tree expecting new
    /// subdirectories to inherit it does not get that under this flag. The flag's contract is that
    /// the destination reflects its source and nothing else, so containment beats inheritance;
    /// `d:acl` is the escape for a caller who wants the SOURCE's ACLs instead of none, and a caller
    /// who wants the destination tree's inheritance policy honored should not be using this flag on
    /// that tree.
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if `name` is not a single path component, `EEXIST` if an entry at `name`
    /// already exists, or any I/O error from `mkdirat`, re-opening the new directory, or stripping
    /// inherited ACLs under strict operand resolution.
    pub async fn make_dir(&self, name: &OsStr, mode: u32) -> std::io::Result<Self> {
        self.make_dir_with_credit(name, mode, None, |_| Ok(()), || {})
            .await
    }

    /// Create a child and check its held metadata in the same blocking job.
    ///
    /// The check runs before strict-mode ACL sanitation. A metadata or check failure triggers the
    /// same best-effort empty-directory cleanup as an open or ACL failure. The mutation callback
    /// runs inside the blocking job unless cleanup confirms that the opened directory was removed.
    /// It retains its captures through cleanup even when the waiter is cancelled. Verifying removal
    /// adds a held-descriptor stat only after failed setup and a successful cleanup unlink.
    pub(crate) async fn make_dir_checked(
        &self,
        name: &OsStr,
        mode: u32,
        check: impl FnOnce(&FileMeta) -> std::io::Result<()> + Send + 'static,
        on_mutation: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<Self> {
        self.make_dir_with_credit(
            name,
            mode,
            None,
            move |dir| {
                let meta = snapshot_directory_meta(dir.fd.as_fd())?;
                dir.captured_identity = Some((meta.dev(), meta.ino()));
                check(&meta)
            },
            on_mutation,
        )
        .await
    }

    /// Create a child while retaining its descriptor lifetime guard through blocking work.
    ///
    /// # Errors
    ///
    /// Returns the same I/O errors as [`Self::make_dir`].
    pub async fn make_dir_admitted(
        &self,
        name: &OsStr,
        mode: u32,
        credit: Arc<dyn std::fmt::Debug + Send + Sync>,
    ) -> std::io::Result<Self> {
        self.make_dir_with_credit(name, mode, Some(credit), |_| Ok(()), || {})
            .await
    }

    async fn make_dir_with_credit(
        &self,
        name: &OsStr,
        mode: u32,
        credit: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
        check: impl FnOnce(&mut Self) -> std::io::Result<()> + Send + 'static,
        on_mutation: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<Self> {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let dir = self.fd.clone();
        let side = self.side;
        let name_owned = name.to_owned();
        let strict = strict_operand_resolution();
        run_metadata_probed_blocking(side, congestion::MetadataOp::MkDir, move || {
            mkdirat(
                dir.as_fd(),
                name_owned.as_bytes(),
                Mode::from_bits_truncate(mode),
            )
            .map_err(nix_to_io)?;
            let mutation = MutationCommit::new(on_mutation);
            let mut created = None;
            let result = (|| {
                let open_flags =
                    OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
                let fd = openat(
                    dir.as_fd(),
                    name_owned.as_bytes(),
                    open_flags,
                    Mode::empty(),
                )
                .map_err(nix_to_io)?;
                // own the descriptor before any fallible ACL/stat action or task handoff can
                // outlive the awaiting caller; failure closes it before releasing its credit
                let created = created.insert(Self {
                    captured_identity: None,
                    fd: Arc::new(DirectoryDescriptor { fd, credit }),
                    side,
                    children_may_inherit: Arc::new(std::sync::atomic::AtomicBool::new(!strict)),
                });
                #[cfg(test)]
                let _visit = resource_tests::gate_opened_descriptor(created.fd.as_raw_fd())?;
                check(created)?;
                if strict {
                    #[cfg(test)]
                    let _gate =
                        resource_tests::gate_directory_creation_acls(created.fd.as_raw_fd())?;
                    // strip the inheritance-carrying default ACL before the access ACL
                    apply_one_acl(created.fd.as_raw_fd(), ACL_DEFAULT_XATTR, None)?;
                    apply_one_acl(created.fd.as_raw_fd(), ACL_ACCESS_XATTR, None)?;
                }
                Ok(())
            })();
            if result.is_err() {
                // open, sanitation, or metadata failure: remove the slot best-effort. rmdir
                // cannot follow a symlink or remove a populated replacement; an earlier identity
                // observation would not bind this by-name removal. only release history if the
                // held directory itself is gone, rather than an empty replacement at its old name
                if unlinkat(dir.as_fd(), name_owned.as_bytes(), UnlinkatFlags::RemoveDir).is_ok()
                    && created.as_ref().is_some_and(|created| {
                        fstat(created.fd.as_fd()).is_ok_and(|meta| meta.st_nlink == 0)
                    })
                {
                    mutation.rollback();
                }
            }
            result.map(|()| created.expect("successful setup owns its directory"))
        })
        .await
    }

    /// Open an independent stream over this held directory.
    ///
    /// Reopening `.` relative to the held fd creates a new open file description, so its offset is
    /// independent from both this `Dir` and every other cursor. On `EACCES`, reopening through
    /// `/proc/self/fd` avoids requiring search permission while still checking read permission.
    /// Both paths remain anchored to this already held directory.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if reopening the directory descriptor or creating the `DIR*` stream
    /// fails.
    pub async fn entries(&self) -> std::io::Result<DirectoryCursor> {
        let dir = Arc::clone(&self.fd);
        let iterator = run_fd_admitted_blocking(move || {
            OwnedDirectoryStream::from_fd(dir.reopen()?, dir.credit.clone())
        })
        .await?;
        Ok(DirectoryCursor::new(iterator))
    }

    /// Enumerate the directory's entries (excluding `.` and `..`).
    ///
    /// Returns each entry's name and its `getdents` `d_type` as a best-effort
    /// `EntryKind` hint (`None` for `DT_UNKNOWN` or unrecognized values). The
    /// hint is advisory only — callers MUST confirm type via `child`/`fstat`
    /// before acting (TOCTOU safety).
    ///
    /// This method acquires only the static ops rate gate (not the congestion
    /// probe). Directory enumeration is deliberately not probed because buffered
    /// `getdents` produces bimodal latency (cache hit vs. real kernel call) that
    /// would pollute the congestion controller's baseline — see
    /// `walk::next_entry_probed` for the full rationale.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if seeking/reopening the directory descriptor, opening the directory
    /// stream, or reading entries via `readdir` fails.
    ///
    /// # Panics
    ///
    /// Panics only if an unbounded listing reports exceeding `usize::MAX` entries (unreachable).
    pub async fn read_entries(
        &self,
    ) -> std::io::Result<Vec<(std::ffi::OsString, Option<EntryKind>)>> {
        Ok(self
            .read_entries_capped(usize::MAX)
            .await?
            .expect("an unbounded listing cannot exceed usize::MAX entries"))
    }

    /// Enumerate at most `cap` entries (excluding `.` and `..`), or report the directory as
    /// over-cap. Returns `Ok(None)` as soon as a `cap + 1`-th entry is seen, so callers that
    /// discard an over-cap listing do not pay for a full enumeration. Each call refreshes its
    /// position before reading, including after an earlier error or over-cap return.
    /// Calls on the same `Dir` or its clones must not overlap: seekable listings share an offset.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if seeking/duplicating/reopening the directory descriptor, creating
    /// the directory stream, or reading entries via `readdir` fails.
    pub async fn read_entries_capped(
        &self,
        cap: usize,
    ) -> std::io::Result<Option<Vec<(std::ffi::OsString, Option<EntryKind>)>>> {
        throttle::get_ops_token().await;
        let dir = self.fd.clone();
        run_fd_admitted_blocking(move || {
            // refresh the held description's offset and btrfs entry cutoff before duplicating.
            // this includes the first listing after creating children through the held directory.
            // a FUSE seek need not refresh the server's separately held backing description
            let fd = dir.listing_fd_with_seek(|fd| {
                nix::unistd::lseek(fd, 0, nix::unistd::Whence::SeekSet)
            })?;
            // this owner closes the descriptor even if fdopendir fails and never rewinds on drop
            let mut stream = OwnedDirectoryStream::from_fd(fd, dir.credit.clone())?;
            let mut entries = Vec::new();
            while let Some(entry) = stream.next_raw_entry()? {
                if entry.name == "." || entry.name == ".." {
                    continue;
                }
                if entries.len() >= cap {
                    return Ok(None);
                }
                entries.push((entry.name, entry.kind_hint));
            }
            Ok(Some(entries))
        })
        .await
    }

    /// Remove a nondirectory through this pinned parent, keeping its kind and size for accounting.
    ///
    /// A directory snapshot requests ordinary pinned classification and descent. A leaf snapshot
    /// does not bind the final inode: the by-name unlink never follows links or removes a directory.
    /// The outer error identifies a failed stat and the inner result reports the unlink.
    pub(crate) async fn unlink_if_nondirectory(
        &self,
        name: &OsStr,
    ) -> std::io::Result<Option<std::io::Result<RemovalSnapshot>>> {
        use futures::FutureExt as _;

        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let parent = Arc::clone(&self.fd);
        let child = name.to_owned();
        let stat = prepare_metadata_operation(self.side, congestion::MetadataOp::Stat, move || {
            let st = fstatat(
                parent.as_fd(),
                child.as_bytes(),
                AtFlags::AT_SYMLINK_NOFOLLOW,
            )
            .map_err(nix_to_io)?;
            let snapshot = RemovalSnapshot {
                kind: kind_from_stat(&st),
                identity: (st.st_dev, st.st_ino),
                size: u64::try_from(st.st_size).unwrap_or(0),
            };
            Ok((snapshot, parent, child))
        })
        .await
        .into_blocking();
        let timing = MetadataOperationTiming::capture(
            congestion::Side::Destination,
            congestion::MetadataOp::Unlink,
        );
        let waiter = Arc::new(());
        let live_waiter = Arc::downgrade(&waiter);
        let next = run_fd_admitted_blocking(move || {
            let (snapshot, parent, child) = stat()?;
            if snapshot.kind() == EntryKind::Dir {
                return Ok(MetadataHandoff::Complete(None));
            }
            if live_waiter.upgrade().is_none() {
                return Ok(MetadataHandoff::Cancelled);
            }
            #[cfg(test)]
            let fd = parent.as_raw_fd();
            let mut admission =
                Box::pin(prepare_metadata_operation_with_timing(timing, move || {
                    Self::unlink_nondirectory(&parent, &child)?;
                    Ok(snapshot)
                }));
            if let Some(operation) = admission.as_mut().now_or_never() {
                #[cfg(test)]
                let _gate = tests::gate_file_stage(fd, ".rcp-before-hinted-unlink");
                // cancellation during stat or admission can still withdraw this mutation
                if live_waiter.upgrade().is_none() {
                    return Ok(MetadataHandoff::Cancelled);
                }
                return Ok(MetadataHandoff::Complete(Some(operation.run())));
            }
            // preserve a charged token and the waiter's place in the queue, freeing this worker
            Ok(MetadataHandoff::AwaitAdmission(admission))
        })
        .await?;
        drop(waiter);
        match next {
            MetadataHandoff::Complete(removed) => Ok(removed),
            MetadataHandoff::AwaitAdmission(admission) => Ok(Some(
                run_fd_admitted_blocking(admission.await.into_blocking()).await,
            )),
            MetadataHandoff::Cancelled => {
                unreachable!("unlink cancelled while its waiter was alive")
            }
        }
    }

    /// Remove a child non-directory entry by name, gated on this directory's own congestion side.
    ///
    /// For a symlink, this unlinks the link itself — never its target.
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if `name` is not a single path component, `EISDIR` if `name` refers to a
    /// directory, or any other I/O error from `unlinkat`.
    pub async fn unlink_at(&self, name: &OsStr) -> std::io::Result<()> {
        self.unlink_at_on(name, self.side).await
    }

    /// Remove a non-directory child and record success in the same blocking job.
    ///
    /// The callback is not invoked on error. Once the job starts it retains the callback's owners
    /// through the syscall and callback, even when the awaiting future is cancelled.
    pub(crate) async fn unlink_at_with(
        &self,
        name: &OsStr,
        after_unlink: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<()> {
        self.unlink_at_on_with(name, self.side, after_unlink).await
    }

    /// Like [`Self::unlink_at`], but gates the `unlinkat` on an explicitly chosen congestion
    /// `side` rather than the directory's own side.
    ///
    /// `rm` reads its tree on the `Source` side because its `Dir` handles are source-sided, but the
    /// destructive `unlinkat` is bucketed on `Destination` so it competes for the same metadata cwnd
    /// as other destructive work. The fd-relative TOCTOU guarantee is unaffected: the syscall is
    /// still resolved against this directory's pinned fd.
    pub(crate) async fn unlink_at_on(
        &self,
        name: &OsStr,
        side: congestion::Side,
    ) -> std::io::Result<()> {
        self.unlink_at_on_with(name, side, || {}).await
    }

    async fn unlink_at_on_with(
        &self,
        name: &OsStr,
        side: congestion::Side,
        after_unlink: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<()> {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let dir = self.fd.clone();
        let name = name.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::Unlink, move || {
            Self::unlink_nondirectory(&dir, &name)?;
            after_unlink();
            Ok(())
        })
        .await
    }

    fn unlink_nondirectory(dir: &DirectoryDescriptor, name: &OsStr) -> std::io::Result<()> {
        #[cfg(test)]
        let _visit = tests::gate_unlink(dir.as_raw_fd(), name)?;
        unlinkat(dir.as_fd(), name.as_bytes(), UnlinkatFlags::NoRemoveDir).map_err(nix_to_io)
    }

    /// Remove a child empty directory by name, gated on this directory's own congestion side.
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if `name` is not a single path component, `ENOTEMPTY` if the directory is
    /// not empty, `ENOTDIR` if `name` is not a directory, or any other I/O error from `unlinkat`.
    pub async fn rmdir_at(&self, name: &OsStr) -> std::io::Result<()> {
        self.rmdir_at_on(name, self.side).await
    }

    /// Like [`Self::rmdir_at`], but gates the `rmdir` on an explicitly chosen congestion `side`
    /// rather than the directory's own side. See [`Self::unlink_at_on`] for why `rm` needs this
    /// (`Destination`-sided removal from a `Source`-sided read walk).
    pub(crate) async fn rmdir_at_on(
        &self,
        name: &OsStr,
        side: congestion::Side,
    ) -> std::io::Result<()> {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let dir = self.fd.clone();
        let name = name.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::RmDir, move || {
            unlinkat(dir.as_fd(), name.as_bytes(), UnlinkatFlags::RemoveDir).map_err(nix_to_io)
        })
        .await
    }

    /// Create a symlink `name` → `target` in this directory, returning a
    /// fd-pinned `Handle` to the just-created link.
    ///
    /// The returned handle has `kind() == EntryKind::Symlink` and can be used to
    /// apply metadata to the link race-free. `target` is the link contents — it
    /// is an arbitrary path and is not restricted to a single component.
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if `name` is not a single path component, `EEXIST` if an entry at `name`
    /// already exists, `ENOENT` if the entry changed type before reopening, or any other I/O error
    /// from `symlinkat` or opening the created link.
    pub async fn symlink_at(&self, name: &OsStr, target: &Path) -> std::io::Result<Handle> {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let dir = self.fd.clone();
        let side = self.side;
        let name = name.to_owned();
        let target = target.to_owned();
        // clone `name` so we can call self.child() after the closure consumes it
        let name_for_child = name.clone();
        run_metadata_probed_blocking(side, congestion::MetadataOp::Symlink, move || {
            // symlinkat(target, dirfd, name): creates `name` → `target`
            symlinkat(target.as_os_str().as_bytes(), dir.as_fd(), name.as_bytes())
                .map_err(nix_to_io)
        })
        .await?;
        // open the just-created link with O_PATH|O_NOFOLLOW so we get a Handle
        // that is pinned to the symlink inode itself (not its target).
        let handle = self.child(&name_for_child).await?;
        if handle.kind() != EntryKind::Symlink {
            // should never happen — we just created a symlink; if it somehow
            // changed underneath us, report ENOENT to signal the caller.
            return Err(std::io::Error::from_raw_os_error(libc::ENOENT));
        }
        Ok(handle)
    }

    /// Read the target of a child symlink.
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if `name` is not a single path component or is not a symlink, or any other
    /// I/O error from `readlinkat`.
    pub async fn read_link_at(&self, name: &OsStr) -> std::io::Result<std::path::PathBuf> {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let dir = self.fd.clone();
        let side = self.side;
        let name = name.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::ReadLink, move || {
            readlinkat(dir.as_fd(), name.as_bytes())
                .map(std::path::PathBuf::from)
                .map_err(nix_to_io)
        })
        .await
    }

    /// Create a hard link at `dst`/`dst_name` pointing to this directory's `name`.
    ///
    /// Uses `AtFlags::empty()` (flags=0, no `AT_SYMLINK_FOLLOW`), so if `name` is a
    /// symlink, the link target is the symlink inode itself — the target file
    /// gains no new hard link.
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if either `name` or `dst_name` is not a single path component, or any I/O
    /// error from `linkat`.
    pub async fn hard_link_at(
        &self,
        name: &OsStr,
        dst: &Self,
        dst_name: &OsStr,
    ) -> std::io::Result<()> {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        if !is_single_component(dst_name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let src_dir = self.fd.clone();
        let dst_dir = dst.fd.clone();
        let side = dst.side;
        let name = name.to_owned();
        let dst_name = dst_name.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::HardLink, move || {
            linkat(
                src_dir.as_fd(),
                name.as_bytes(),
                dst_dir.as_fd(),
                dst_name.as_bytes(),
                AtFlags::empty(),
            )
            .map_err(nix_to_io)
        })
        .await
    }

    /// Create a hard link at `self`/`dst_name` pointing to the EXACT inode that
    /// `src_handle` pins — never re-resolving the source by name.
    ///
    /// `self` is the DESTINATION directory. The source is identified solely by
    /// `src_handle`'s `O_PATH` file descriptor: the link is made via
    /// `linkat(AT_FDCWD, "/proc/self/fd/N", dst_fd, dst_name, AT_SYMLINK_FOLLOW)`,
    /// where `N` is the handle's fd. `AT_SYMLINK_FOLLOW` makes `linkat` follow the
    /// `/proc` magic symlink to the handle's pinned inode, so the new hard link
    /// targets that exact inode regardless of any concurrent rename / symlink swap
    /// of the original directory entry.
    ///
    /// # Why /proc and not the source-name `linkat` or `AT_EMPTY_PATH`
    ///
    /// `Dir::hard_link_at` re-resolves the source by `name`, which is a TOCTOU
    /// window: an attacker who controls the source tree can replace `name` with a
    /// different inode (symlink, FIFO, another file) between classification and the
    /// `linkat`, so the link would target the replacement. Linking the pinned fd
    /// closes that window. `linkat(fd, "", .., AT_EMPTY_PATH)` would also be
    /// inode-exact but requires `CAP_DAC_READ_SEARCH`; the `/proc/self/fd` form does
    /// not, mirroring `chmod_via_proc_fd`.
    ///
    /// # Behavior
    ///
    /// - Inode-exact happy path: a stable regular-file handle links exactly as the
    ///   by-name path did (same inode, same content).
    /// - Fail-closed under attack: if the pinned inode's last directory entry was
    ///   removed (link count 0, e.g. the attacker renamed `name` away), the kernel
    ///   refuses to resurrect it and `linkat` fails with `ENOENT`. It never links a
    ///   swapped-in replacement.
    /// - Directories: `linkat` refuses to hard-link a directory (`EPERM`), exactly
    ///   as the by-name path did. Callers must only pass a regular-file handle.
    ///
    /// # Errors
    ///
    /// `EINVAL` if `dst_name` is not a single path component; `ENOENT` if the pinned
    /// inode has no remaining links (fail-closed); `EEXIST` if an entry at
    /// `dst_name` already exists; `EPERM` if the handle refers to a directory.
    /// Requires `/proc` mounted (same precondition as `chmod_via_proc_fd`).
    pub(crate) async fn hard_link_handle_at(
        &self,
        src_handle: Arc<HardLinkSource>,
        dst_name: &OsStr,
    ) -> std::io::Result<()> {
        if !is_single_component(dst_name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        // the blocking operation owns the pin until linkat returns, including on cancellation
        let dst_dir = self.fd.clone();
        let side = self.side;
        let dst_name = dst_name.to_owned();
        run_metadata_probed_blocking(side, congestion::MetadataOp::HardLink, move || {
            proc_fd::ProcFd::new(src_handle.fd.as_fd()).hard_link_at(dst_dir.as_fd(), &dst_name)
        })
        .await
    }

    /// Verify `src_handle` and `self` share a hard-link-compatible mount and device so an
    /// `--overwrite` removal is not followed by a cross-filesystem, cross-subvolume, or
    /// cross-bind-mount `EXDEV`.
    ///
    /// Linux `linkat` reports `EEXIST` before `EXDEV` when the destination slot is occupied. An
    /// `--overwrite` caller that unlinks first would destroy an existing file or directory tree
    /// for a cross-mount link that can never succeed. Both descriptors are already open and pinned
    /// to their immutable superblock and mount. On non-samefs OverlayFS (with `xino=off` or
    /// overflow), regular files can report a layer `st_dev` that differs from the directory's
    /// `st_dev` within the same mount, so a same-mount `st_dev` mismatch is allowed on OverlayFS
    /// while Btrfs cross-subvolume links (same mount ID, distinct `st_dev`) still fail with
    /// `EXDEV`.
    pub(crate) async fn ensure_same_hard_link_mount(
        &self,
        src_handle: &Arc<HardLinkSource>,
    ) -> std::io::Result<()> {
        const OVERLAYFS_SUPER_MAGIC: u64 = 0x794c_7630;
        let captured_dev = self.captured_identity.map(|(dev, _)| dev);
        let dst_dir = self.fd.clone();
        let src = Arc::clone(src_handle);
        let side = self.side;
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            if let (Ok(dst_mnt), Ok(src_mnt)) = (
                overlap::mount_id(dst_dir.as_fd()),
                overlap::mount_id(src.fd.as_fd()),
            ) && dst_mnt != src_mnt
            {
                return Err(std::io::Error::from_raw_os_error(libc::EXDEV));
            }
            let dst_dev = match captured_dev {
                Some(dev) => dev,
                None => fstat(dst_dir.as_fd()).map_err(nix_to_io)?.st_dev,
            };
            if src.identity.0 != dst_dev {
                let dst_is_overlay = rustix::fs::fstatfs(dst_dir.as_fd())
                    .ok()
                    .and_then(|st| u64::try_from(st.f_type).ok())
                    .is_some_and(|magic| magic == OVERLAYFS_SUPER_MAGIC);
                if !dst_is_overlay {
                    return Err(std::io::Error::from_raw_os_error(libc::EXDEV));
                }
            }
            Ok(())
        })
        .await
    }

    /// Create a new child file, failing if it already exists and never following a symlink.
    ///
    /// The file is ALWAYS created at [`DST_FILE_CREATE_MODE`] — there is deliberately no mode
    /// parameter, so a caller cannot publish a destination file at its final (possibly setuid)
    /// mode before its contents exist. [`set_file_metadata_owned`] widens it to the source mode after
    /// the last byte. Returns the open writable `File` on success; the returned fd is writable
    /// whatever the mode says, having been opened `O_WRONLY` at creation.
    ///
    /// `O_EXCL` is the primary guard: combined with `O_CREAT`, it fails with
    /// `EEXIST` on any pre-existing entry — including a symlink — without
    /// following it. `O_NOFOLLOW` is the fallback that would still refuse to
    /// follow a symlink (with `ELOOP`) should `O_EXCL` ever be bypassed.
    ///
    /// # The ambient-parent ACL strip
    ///
    /// Under [`strict_operand_resolution`] a file created in a parent rcp did NOT sanitize — the
    /// ambient parent of a direct file operand, the one directory kind rcp neither creates nor
    /// locks down (`children_may_inherit`) — has its inherited access ACL removed in the SAME
    /// blocking closure as the create. Without it, a parent's default ACL hands the fresh file
    /// named `user:`/`group:` entries; they are inert at [`DST_FILE_CREATE_MODE`] (the create mode
    /// leaves `ACL_MASK` empty), but the final `fchmod` to the source mode re-derives the mask
    /// from the group bits and ACTIVATES them — a strict copy of a plain `0640` file granting a
    /// named user read access its source never did. Files created beneath a sanitized directory
    /// pay nothing: the parent-side strip already broke the inheritance chain, which is the flag's
    /// whole point. A strip failure fails the create (after a best-effort unlink of the empty
    /// file), because the caller's later chmod would otherwise publish the inherited entries.
    ///
    /// # Errors
    ///
    /// Returns `EINVAL` if `name` is not a single path component, `EEXIST` if a file or symlink at
    /// `name` already exists, or any other I/O error from `openat` or strict-mode ACL stripping.
    pub async fn create_file(&self, name: &OsStr) -> std::io::Result<std::fs::File> {
        let operation = self.file_create_operation(name, strict_operand_resolution())?;
        run_metadata_probed_blocking(self.side, congestion::MetadataOp::OpenCreate, operation).await
    }

    /// Create a file and claim an unprobed continuation on the same blocking worker.
    ///
    /// Creation errors are passed to `continuation`, which can return its inputs for conflict
    /// recovery. Invalid names invoke it inline without submitting blocking work.
    /// The outer error reports a blocking-worker failure. Cancelling before
    /// the continuation claim destroys its captures without running it; a claimed continuation
    /// retains the canonical blocking job's descriptor admission through completion and output drop.
    ///
    /// # Errors
    ///
    /// Returns an I/O error only if the blocking worker itself fails to join; file-creation errors
    /// are delivered to `continuation`.
    pub async fn create_file_and_then<C, T>(
        &self,
        name: &OsStr,
        continuation: C,
    ) -> std::io::Result<T>
    where
        C: FnOnce(std::io::Result<std::fs::File>) -> T + Send + 'static,
        T: Send + 'static,
    {
        let operation = match self.file_create_operation(name, strict_operand_resolution()) {
            Ok(operation) => operation,
            Err(error) => return Ok(continuation(Err(error))),
        };
        run_file_create_and_then(self.side, operation, continuation).await
    }

    fn file_create_operation(
        &self,
        name: &OsStr,
        strict: bool,
    ) -> std::io::Result<impl FnOnce() -> std::io::Result<std::fs::File> + Send + 'static + use<>>
    {
        if !is_single_component(name) {
            return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        }
        let dir = self.fd.clone();
        let name = name.to_owned();
        // the flag travels INTO the closure and is read AFTER the openat: a pre-submit snapshot
        // races the reused-dir rollback — a fail-early abort can restore the parent's default ACL
        // between this submit and the queued openat, and the file created then DOES inherit. The
        // rollback stores `true` before its restore syscall and this load runs after the openat;
        // syscalls order as full fences, so an openat that observed the restored ACL cannot then
        // load a stale `false`. A wasted strip on a not-yet-restored parent remains harmless.
        let may_inherit = Arc::clone(&self.children_may_inherit);
        Ok(move || {
            let flags = OFlag::O_CREAT
                | OFlag::O_EXCL
                | OFlag::O_WRONLY
                | OFlag::O_NOFOLLOW
                | OFlag::O_CLOEXEC;
            let file_mode = Mode::from_bits_truncate(DST_FILE_CREATE_MODE);
            let file = openat(dir.as_fd(), name.as_bytes(), flags, file_mode)
                .map(std::fs::File::from)
                .map_err(nix_to_io)?;
            #[cfg(test)]
            let _visit = tests::gate_file_stage(file.as_raw_fd(), "before-sanitation");
            if strict && may_inherit.load(std::sync::atomic::Ordering::SeqCst) {
                // same-closure for the same reason as `make_dir`: queued work creates nothing,
                // while work that starts runs to completion, so cancellation cannot abandon a
                // created-but-unsanitized file. cleanup is a single unlink relative to the ambient
                // operand parent; it never follows a symlink or removes a directory, and a prior
                // identity observation would not bind the by-name removal
                if let Err(err) = apply_one_acl(file.as_raw_fd(), ACL_ACCESS_XATTR, None) {
                    let _ = unlinkat(dir.as_fd(), name.as_bytes(), UnlinkatFlags::NoRemoveDir);
                    return Err(err);
                }
            }
            Ok(file)
        })
    }
}

// ── TrustedDir ──────────────────────────────────────────────────────────────────

/// A directory opened by FOLLOWING symlinks normally — the command-line-named
/// path's trusted parent prefix.
///
/// The trusted-boundary model (docs/tocttou.md, "Trusted boundary") trusts the path named on the
/// command line up to and including its container directory; only entries
/// strictly BELOW the named root are hardened with `O_NOFOLLOW`. A `TrustedDir`
/// is that trusted container, and it is the only retained/exposed follow-open transition used by
/// ordinary callers. The private dry-run preview parent opener follows the trusted prefix
/// internally before its nofollow descent. Every other ordinary directory open ([`Dir::open_dir`],
/// [`Dir::child`], [`Dir::open_file_read`], [`Dir::create_file`],
/// [`Dir::make_dir`], …) is `O_NOFOLLOW`.
///
/// Because the trusted/hardened distinction is a type rather than a convention,
/// the compiler enforces it: a parent-prefix slot typed `TrustedDir` can only be
/// filled by the follow-open, and a hardened `Dir` cannot be used where a trusted
/// parent is required. Crossing from the trusted prefix into the hardened tree is
/// the single explicit [`Self::into_tree`] step.
///
/// Under strict operand resolution (`--require-toctou-safe`) the "trusted"
/// prefix is additionally required to be symlink-free: the open resolves it
/// `RESOLVE_NO_SYMLINKS`, so a symlink component fails closed with `ELOOP`
/// rather than being followed (see [`enable_strict_operand_resolution`]).
#[derive(Debug)]
pub struct TrustedDir(Dir);

impl TrustedDir {
    /// Cross from the trusted parent prefix into the hardened tree, consuming the `TrustedDir` and
    /// handing back the owned hardened `Dir` (e.g. to wrap it in an `Arc` for the walk). Every open
    /// below the returned `Dir` is `O_NOFOLLOW`, so nothing below the named root can be redirected
    /// by a symlink swap. This is the one explicit trusted→hardened transition.
    #[must_use]
    pub fn into_tree(self) -> Dir {
        self.0
    }
}

// ── Operand probes and contained preview opens ───────────────────────────────
//
// dry-run preview scans resolve the trusted operand parent with the active default/strict policy,
// then open the named operand and every scan-relative component fd-relative without following
// symlinks. The strict existence/kind probes below similarly decompose an operand into parent +
// final component: strict mode resolves the parent through `openat2(RESOLVE_NO_SYMLINKS)` and
// touches only the final component fd-relative, while default-mode callers retain their existing
// path-based probes.

/// Split a lexically-normal operand into `(parent, final_component)` for an fd-relative probe.
///
/// Strict operands are already absolute + normal (the linter enforced it), so a plain
/// `parent()`/`file_name()` split is correct. Returns `None` when the path has no distinct
/// parent+name (e.g. `/`), where there is nothing to probe fd-relative.
#[must_use]
pub fn split_parent_and_name(path: &Path) -> Option<(&Path, &OsStr)> {
    let name = path.file_name()?;
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        // a single-component relative path means the current directory
        _ => Path::new("."),
    };
    Some((parent, name))
}

/// Open the trusted parent of a destination operand for a contained preview scan.
///
/// `O_PATH` is load-bearing in default mode: a searchable-but-unreadable parent may contain an
/// operand that is itself readable, and preview containment must not add a parent read-permission
/// requirement. Strict mode applies the same flag through `openat2(RESOLVE_NO_SYMLINKS)`.
///
/// # Errors
///
/// Returns `ELOOP` under strict operand resolution if any path component is a symlink, `ENOTDIR`
/// if `path` is not a directory, or any other I/O error from `openat`/`openat2`.
pub async fn open_preview_operand_parent(
    path: &Path,
    side: congestion::Side,
) -> std::io::Result<Dir> {
    let path = path.to_owned();
    run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
        let flags = OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
        #[cfg(target_os = "linux")]
        if strict_operand_resolution() {
            return openat2_no_symlinks(&path, flags)
                .map(|fd| Dir::opened(fd, side))
                .map_err(nix_to_io);
        }
        openat(AT_FDCWD, &path, flags, Mode::empty())
            .map(|fd| Dir::opened(fd, side))
            .map_err(nix_to_io)
    })
    .await
}

fn snapshot_directory_meta(fd: BorrowedFd<'_>) -> std::io::Result<FileMeta> {
    let result = (|| {
        #[cfg(test)]
        let _visit = resource_tests::gate_directory_stat(fd.as_raw_fd())?;
        let stat = fstat(fd).map_err(nix_to_io)?;
        Ok(FileMeta::from_stat(&stat))
    })();
    result.map_err(|error: std::io::Error| {
        std::io::Error::new(error.kind(), DirectoryStatError(error))
    })
}

#[derive(Debug)]
struct DirectoryStatError(std::io::Error);

impl std::fmt::Display for DirectoryStatError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("cannot fstat opened directory")
    }
}

impl std::error::Error for DirectoryStatError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// A preview's held identity, with optional enumeration authority acquired at the same open.
#[derive(Debug)]
pub struct PreviewDirectory {
    dir: Arc<Dir>,
    pub(crate) meta: FileMeta,
    readable: bool,
}

/// Outcome of probing a child entry during a contained dry-run preview scan.
#[derive(Clone, Debug)]
pub enum PreviewEntry {
    /// Entry is an existing directory, opened with its identity snapshot.
    Directory(Arc<PreviewDirectory>),
    /// Entry does not exist (`ENOENT`).
    Missing,
    /// Entry exists but is not a directory (`ENOTDIR` or symlink `ELOOP`).
    NonDirectory,
    /// Non-readable preview open failed with `EACCES`, so directory identity is unavailable.
    Unavailable,
}

impl PreviewDirectory {
    /// Returns the underlying readable [`Dir`] if this preview was opened with read authority.
    #[must_use]
    pub fn readable(&self) -> Option<Arc<Dir>> {
        self.readable.then(|| Arc::clone(&self.dir))
    }

    pub(crate) async fn child(
        &self,
        name: &OsStr,
        readable: bool,
    ) -> std::io::Result<PreviewEntry> {
        open_preview_entry(&self.dir, name, readable).await
    }
}

#[cfg(test)]
pub(crate) async fn preview_from_readable(dir: Arc<Dir>) -> std::io::Result<PreviewEntry> {
    let meta = dir.meta().await?;
    Ok(PreviewEntry::Directory(Arc::new(PreviewDirectory {
        dir,
        meta,
        readable: true,
    })))
}

/// Resolve identity without read access; delete previews open readably through the same parent.
///
/// Only opening can yield unavailable evidence. A failed `fstat` is always an error.
///
/// # Errors
///
/// Returns `EINVAL` if `name` is not a single path component, or any I/O error from `openat`
/// (other than `ENOENT`, `ENOTDIR`, `ELOOP`, and non-readable `EACCES`) or `fstat`.
pub async fn open_preview_entry(
    parent: &Dir,
    name: &OsStr,
    readable: bool,
) -> std::io::Result<PreviewEntry> {
    if !is_single_component(name) {
        return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
    }
    let parent_fd = Arc::clone(&parent.fd);
    let side = parent.side;
    let name = name.to_owned();
    run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
        let access = if readable {
            OFlag::O_RDONLY
        } else {
            OFlag::O_PATH
        };
        let flags = access | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
        let fd = match openat(parent_fd.as_fd(), name.as_bytes(), flags, Mode::empty()) {
            Ok(fd) => fd,
            Err(nix::errno::Errno::ENOENT) => return Ok(PreviewEntry::Missing),
            Err(nix::errno::Errno::ENOTDIR | nix::errno::Errno::ELOOP) => {
                return Ok(PreviewEntry::NonDirectory);
            }
            Err(nix::errno::Errno::EACCES) if !readable => return Ok(PreviewEntry::Unavailable),
            Err(error) => return Err(nix_to_io(error)),
        };
        let dir = Dir::opened_with_credit(fd, side, parent_fd.credit.clone());
        #[cfg(test)]
        let _visit = resource_tests::gate_opened_descriptor(dir.fd.as_raw_fd())?;
        let (dir, meta) = dir.with_metadata_snapshot()?;
        Ok(PreviewEntry::Directory(Arc::new(PreviewDirectory {
            dir: Arc::new(dir),
            meta,
            readable,
        })))
    })
    .await
}

/// Probe an operand's existence and kind fd-relative under strict operand resolution.
///
/// Opens the operand's parent with `open_parent_dir` (`RESOLVE_NO_SYMLINKS`
/// while armed) and classifies the final component via `child` (`O_NOFOLLOW`).
///
/// - `Ok(Some(kind))` — the entry exists (a final-component symlink counts as
///   existing, classified `Symlink`, and is never followed, matching
///   `symlink_metadata`).
/// - `Ok(None)` — the entry, or its parent, does not exist (`ENOENT`/`ENOTDIR`).
///
/// # Errors
///
/// Returns `ELOOP` if a directory component of the operand path is a symlink (callers must fail
/// closed), or any other I/O error from opening the parent or classifying the final component
/// other than `ENOENT`/`ENOTDIR`.
pub async fn strict_probe_dst_kind(
    path: &Path,
    side: congestion::Side,
) -> std::io::Result<Option<EntryKind>> {
    let Some((parent, name)) = split_parent_and_name(path) else {
        return Ok(None);
    };
    match Dir::open_parent_dir(parent, side).await {
        Ok(parent) => match parent.into_tree().child(name).await {
            Ok(handle) => Ok(Some(handle.kind())),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err),
        },
        Err(err)
            if err.kind() == std::io::ErrorKind::NotFound
                || err.raw_os_error() == Some(libc::ENOTDIR) =>
        {
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

/// The armed/disarmed state of a [`ReusedDirLock`]'s default-ACL rollback, shared (behind one
/// mutex) between the guard's `Drop` restore and every finalize write to the guarded attribute.
///
/// Two conflations this enum exists to prevent:
///
/// - **"Had no original ACL" is not "nothing to undo".** With `d:acl` on, finalize INSTALLS the
///   source's default ACL before later steps that can still fail; a directory that originally had
///   none must then get that installation REMOVED on rollback, or a failed copy leaves it carrying
///   an ACL the destination never had. A bare `Option<Vec<u8>>` cannot express that arm because its
///   `None` would have to mean both "no original ACL" and "disarmed".
/// - **A detached write must not undo the restore.** A finalize ACL write still queued when its
///   waiter is dropped is reclaimed before it starts, but one already taken by a blocking worker
///   cannot be cancelled and may land AFTER the guard's `Drop` has put the original back.
///   Serializing every guarded write and the restore through this one mutex, with a write that
///   observes [`Self::Disarmed`] SKIPPING, closes the race in both directions: a write mid-syscall
///   holds the mutex, so the restore waits and then lands over it (correct — the copy is
///   aborting); a write not yet started finds the guard disarmed and never lands.
#[derive(Debug)]
enum DefaultAclGuard {
    /// The lockdown is live. On abort, put the directory's default ACL back to `original`:
    /// `Some` bytes are restored; `None` means the directory had no default ACL, so whatever a
    /// partial finalize may have installed is REMOVED.
    Armed { original: Option<Vec<u8>> },
    /// Finalize resolved the default ACL deliberately (or the restore already ran). Nothing is
    /// left to undo, and any still-queued guarded write must NOT land.
    Disarmed,
}

/// What a strict-mode reused-directory lockdown changed and finalize must put back.
///
/// # This type is an RAII guard, and that is the point
///
/// The snapshotted default ACL is the ONLY copy of those bytes in existence — the lockdown removed
/// them from the filesystem. If this value were ever dropped without the restore running, the
/// destination directory would permanently lose an ACL it had before the copy: unrecoverable, and
/// invisible, since nothing else reports it.
///
/// There are many ways to drop it. A `--fail-early` copy returns `Err` from the walk driver without
/// ever reaching `dir_post`, and aborts its in-flight siblings by dropping their `JoinSet` — so one
/// failed leaf can end a dozen directories' lockdowns at once. A failed `read_entries` in
/// `link_dir_contents` also aborts under `--fail-early`; keep-going instead drains its workers and
/// reaches directory finalization. The remote destination can fail between locking a directory and
/// registering it, or shut down with directories still pending. Restoring at
/// each of those sites is the shape `CLAUDE.md` warns about — a missed exit path is the recurring
/// finding here, and there were six-plus of them.
///
/// So the restore lives in [`Drop`] instead, and holds on every exit path that drops the value: an
/// early return, a `?`, a `break`, and — the case the abort paths above actually need — a cancelled
/// task, since dropping a future drops its locals. [`set_reused_dir_metadata_fd`] disarms the guard
/// once the default ACL has been dealt with deliberately AND nothing after it can fail, which is
/// why the state is private: nothing outside this module can arm, disarm, or duplicate it. The
/// armed/disarmed distinction is an explicit enum (`DefaultAclGuard`) rather than the emptiness
/// of the snapshot, because a directory that HAD no default ACL still needs an armed rollback: a
/// partial finalize may have installed the source's, and only an armed guard removes it. `Clone`
/// is deliberately NOT derived — exactly one of these exists per lockdown, and a copy would
/// restore twice.
///
/// **The guard must exist before anything is destroyed, not after.** "Dropped on every exit path"
/// says nothing about the window in which the value does not exist. [`lockdown_reused_dir`] arms
/// the guard before removing the ACL synchronously, with no cancellation point in between.
///
/// # Exits it does NOT cover
///
/// A panic (the workspace builds `panic = "abort"`, so nothing unwinds and no destructor runs), a
/// signal, and `std::process::exit` — which, unlike the first two, is ordinary control flow in
/// shipped code. Every `process::exit` call site runs either before a copy starts (the TOCTOU
/// linter, config validation) or after `common::run` has dropped the tokio runtime, which drops every
/// task and therefore every guard; `rcpd`'s stdin watchdog follows the same lifetime rule. A call
/// that exits mid-copy would reintroduce the hole. Closing it for panic and signal would need the
/// snapshot on disk rather than in memory — out of proportion to the risk, but worth knowing rather
/// than assuming this is total.
///
/// # The `Drop` restore is best-effort recovery, not a guarantee
///
/// A destructor cannot await, so it issues a synchronous `fsetxattr` that bypasses the congestion
/// throttle every other metadata write here goes through, and it cannot return an error. A failure
/// is logged at `warn!` naming the directory — resolved from the held fd through `/proc/self/fd`,
/// one cheap syscall, because on a mass abort an operator otherwise gets N indistinguishable
/// warnings and no target — along with the ACL bytes to rebuild it from. A SUCCESSFUL restore is
/// logged at `debug!` so that "did the guard fire?" is observable rather than inferred. This is the
/// backstop for an aborted copy; the finalize path is where a successful one restores.
///
/// # What is deliberately NOT restored here
///
/// Only the default ACL. An aborted lockdown still leaves the directory owned by the copier at
/// `0o700` — that outcome is already documented in `docs/tocttou.md`, and unlike ACL loss it is
/// narrow, visible, and repairable: an operator sees the mode and fixes it. Nothing is destroyed.
#[derive(Debug)]
pub struct ReusedDirLock {
    /// The directory's original `(uid, gid)`, taken from the classify handle before the takeover.
    pub restore_owner: (u32, u32),
    /// The rollback state plus the original default ACL, shared (`Arc`) with in-flight guarded
    /// writes so the `Drop` restore serializes against them — see `DefaultAclGuard`.
    state: Arc<std::sync::Mutex<DefaultAclGuard>>,
    /// The locked directory's fd, shared with the `Dir` it came from. An `Arc` rather than a `dup`:
    /// it costs no descriptor and no syscall, and it keeps the fd open for exactly as long as the
    /// guard can still need it, so `Drop` writes to the pinned inode rather than re-resolving a path
    /// an attacker may have swapped.
    fd: Arc<DirectoryDescriptor>,
    /// The locked `Dir`'s inherit flag, shared so the rollback can RE-ARM it (`store(true)` before
    /// the restore syscall): restoring the original default ACL makes inheritance possible again,
    /// and a file created in the window after the rollback must strip what it inherited — see
    /// `Dir::children_may_inherit` and `Dir::create_file`.
    children_may_inherit: Arc<std::sync::atomic::AtomicBool>,
}

impl ReusedDirLock {
    /// The original default ACL the lockdown snapshotted (`None` when the directory had none).
    /// Peeks without disarming; a caller restores it via [`Self::write_default_acl_guarded`].
    fn original_default_acl(&self) -> Option<Vec<u8>> {
        match &*self.state.lock().unwrap() {
            DefaultAclGuard::Armed { original } => original.clone(),
            DefaultAclGuard::Disarmed => None,
        }
    }

    /// Declare the default ACL deliberately resolved: the `Drop` restore becomes a no-op and any
    /// still-queued guarded write is refused. Only called once every finalize step that could
    /// still fail has succeeded.
    fn disarm(&self) {
        *self.state.lock().unwrap() = DefaultAclGuard::Disarmed;
    }

    /// Install `blob` as the locked directory's DEFAULT ACL, serialized against the guard's
    /// rollback (see `DefaultAclGuard`): the state mutex is held across the syscall, and a write
    /// that finds the guard already disarmed is SKIPPED — landing it would silently undo a restore
    /// that already ran. Every finalize-path write to this attribute MUST go through here; an
    /// unguarded `set_or_remove_acl_fd` on the blocking pool is exactly the detached-write hazard
    /// the guard exists to close. Only ever needs to SET: after the lockdown the directory
    /// provably carries no default ACL, so "remove" cases have nothing to do.
    ///
    /// Gated as `MetadataOp::Chmod`, like every other single-inode permission write.
    async fn write_default_acl_guarded(
        &self,
        side: congestion::Side,
        blob: Vec<u8>,
    ) -> std::io::Result<()> {
        let state = Arc::clone(&self.state);
        let fd = Arc::clone(&self.fd);
        run_metadata_probed_blocking(side, congestion::MetadataOp::Chmod, move || {
            let guard = state.lock().unwrap();
            match &*guard {
                DefaultAclGuard::Armed { .. } => {
                    apply_one_acl(fd.as_raw_fd(), ACL_DEFAULT_XATTR, Some(&blob))
                }
                DefaultAclGuard::Disarmed => {
                    // this write's owner was cancelled and the dropped guard already restored;
                    // landing the write now would silently overwrite that restore
                    tracing::debug!(
                        "skipped a default-ACL write that lost its race against the lockdown \
                         guard's restore ({} bytes)",
                        blob.len(),
                    );
                    Ok(())
                }
            }
        })
        .await
    }
}

impl Drop for ReusedDirLock {
    fn drop(&mut self) {
        // re-arm the inherit flag BEFORE the restore syscall (which may run detached below): once
        // the original default ACL is back, a file created in this directory inherits it and must
        // strip — `create_file` loads the flag after its openat, so this ordering (store, then
        // restore; openat, then load) leaves no interleaving where the openat sees the restored
        // ACL but the load sees `false`
        self.children_may_inherit
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // Taking the mutex is what serializes this restore against an in-flight guarded write: a
        // write mid-syscall holds it, so the restore must wait and then deliberately land OVER
        // it. But WAITING here would block whatever thread runs this destructor — on the
        // cancellation paths that is an EXECUTOR thread (`--fail-early` dropping tracker state, a
        // watchdog dropping the operation), and the wait is bounded only by the write's
        // `fsetxattr`, which on dead network storage is unbounded. So: uncontended (the ordinary
        // case — no write in flight) restores inline; contended detaches the SAME serialized
        // wait-then-restore to its own thread. The `Arc`s keep the state and fd alive for it, and
        // process exit may abandon the thread exactly as it abandons the stalled write itself.
        let state = match self.state.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => {
                let state = Arc::clone(&self.state);
                let fd = Arc::clone(&self.fd);
                let flag_note = "detached (a guarded write held the rollback mutex)";
                std::thread::spawn(move || {
                    // a poisoned mutex is unreachable under panic = "abort"; fail toward doing
                    // the restore anyway rather than silently dropping it
                    let guard = state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    rollback_default_acl(guard, &fd, flag_note);
                });
                return;
            }
            // unreachable under panic = "abort"; restore anyway rather than skip
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        };
        rollback_default_acl(state, &self.fd, "inline");
    }
}

/// The rollback itself, run with the guard's mutex HELD (see `DefaultAclGuard`): flips the state
/// to `Disarmed` and puts the directory's original default ACL back (or removes what a partial
/// finalize installed, when there was none). Split from `ReusedDirLock::drop` so the contended
/// path can run it on a detached thread with the same serialization.
fn rollback_default_acl(
    mut state: std::sync::MutexGuard<'_, DefaultAclGuard>,
    fd: &DirectoryDescriptor,
    how: &str,
) {
    {
        let DefaultAclGuard::Armed { original } =
            std::mem::replace(&mut *state, DefaultAclGuard::Disarmed)
        else {
            return;
        };
        let raw = fd.as_raw_fd();
        let _ = how;
        // name the directory rather than the descriptor: a mass abort restores many at once, and
        // "fd 47" tells an operator nothing about which tree to repair. Best-effort — a fd whose
        // target is gone falls back to the raw number rather than failing the restore.
        let path = proc_fd::ProcFd::new(fd.as_fd())
            .diagnostic_path()
            .map_or_else(|_| format!("<fd {raw}>"), |p| p.display().to_string());
        let restore = apply_one_acl(raw, ACL_DEFAULT_XATTR, original.as_deref());
        match (restore, &original) {
            (Ok(()), Some(blob)) => tracing::debug!(
                "restored the default ACL of reused destination directory {} after an aborted \
                 copy ({} bytes)",
                path,
                blob.len(),
            ),
            (Ok(()), None) => tracing::debug!(
                "ensured reused destination directory {} carries no default ACL after an aborted \
                 copy (it had none before it)",
                path,
            ),
            (Err(error), Some(blob)) => tracing::warn!(
                "could not restore the default ACL of reused destination directory {} after an \
                 aborted copy: {:#}. It is left with NO default ACL; it had {} bytes ({:02x?}), \
                 which must be re-applied by hand to restore what entries created beneath it \
                 inherit.",
                path,
                &error,
                blob.len(),
                blob,
            ),
            (Err(error), None) => tracing::warn!(
                "could not remove a partially-applied default ACL from reused destination \
                 directory {} after an aborted copy: {:#}. The directory had NO default ACL \
                 before the copy; whatever the aborted finalize installed remains and must be \
                 removed by hand.",
                path,
                &error,
            ),
        }
    }
}

/// Lock down a REUSED destination directory under strict operand resolution, returning what finalize
/// must restore — `Some` when locked, `None` (a pure no-op) when strict mode is off.
///
/// `dir` is the freshly `open_dir`'d handle to the reused directory; `handle` is the `O_PATH`
/// classify [`Handle`] taken for the same entry BEFORE the open (still held, pinning the classified
/// inode). While strict operand resolution is armed the lockdown:
///
/// 1. captures `handle`'s original `(uid, gid)` as the restore owner;
/// 2. [`Dir::verify_same_inode`] — confirms `dir` is still that exact inode, failing closed
///    (`ESTALE`) on a classify→open swap;
/// 3. [`Dir::secure_as_copier`] — takes ownership as the copier then restricts to `0o700`, so no
///    child is written while the directory is world-readable/writable and the prior owner cannot
///    re-widen it mid-copy;
/// 4. [`read_acls_fd`] — snapshots the DEFAULT ACL, and
/// 5. removes it, so nothing created during the copy inherits it.
///
/// Steps 4 and 5 both run AFTER the takeover, and both for the same reason: only an owner (or a
/// `CAP_FOWNER` copier) may write these attributes, so a strip issued before step 3 would leave the
/// prior owner free to put the default ACL straight back, and a snapshot read before it could be
/// raced by that same owner. `chmod` does not touch a default ACL (verified), so nothing about the
/// recorded value depends on reading it first.
///
/// # Why only the DEFAULT ACL
///
/// The *access* ACL is deliberately left alone, and this is a narrowing of what an earlier version
/// did. It buys no containment: step 3's `chmod` rewrites `ACL_MASK` from the new group bits, so at
/// `0o700` the mask is `---` and every named `user:`/`group:` entry — and the owning group — grants
/// nothing, while `OTHER` is `---` too. Only the copier, who now owns the directory, has any access
/// at all (verified). And it needs no restoring, because finalize resolves it either way: with
/// `d:acl` the source's ACL is set or cleared over it, and without `d:acl` the finalize `chmod`
/// re-derives its mask from the source's mode — which is exactly what an unhardened copy's single
/// `chmod` does to a pre-existing ACL, so the end state is identical either way.
///
/// Leaving it alone therefore costs nothing and means an aborted copy can destroy at most the
/// default ACL rather than both. (A freshly CREATED directory is the opposite case and still strips
/// both — see [`Dir::make_dir`]: what it inherited is not its own, and with `d:acl` off nothing at
/// finalize would remove an inherited access ACL, so the finalize `chmod` would make it effective.)
///
/// Distinct destination paths can alias the same directory inode and create overlapping lockdowns:
/// one guard can restore the ACL while another copy is still active. `--require-toctou-safe`
/// refuses byte-equal duplicate destinations up front and serializes strict multi-source copies;
/// filesystem-level aliasing (casefold, bind mount) is not detected. The remote tracker rejects
/// duplicate directory paths but does not coordinate distinct paths by inode identity.
///
/// Everything the lockdown changed is put back at finalize by [`set_reused_dir_metadata_fd`] (the
/// owner component-wise, so no transient window hands the directory back to a hostile prior owner)
/// along with the source mode, so a successful copy leaves the directory byte-identical to a copy
/// without this hardening. A recheck mismatch, an `fchown`/`fchmod` `EPERM` (non-owner,
/// non-privileged copier), or an ACL snapshot/strip that fails propagates as `Err`; callers fail
/// closed and skip descent, so no child is written into an unsecured directory. Failing closed on
/// the snapshot is why it is read before the strip: removing an ACL we could not record would
/// permanently destroy the destination directory's own. This is the single lockdown used by BOTH the
/// local (`copy`/`link`) and remote (`rcpd`) reuse sites.
///
/// # Errors
///
/// Returns `ESTALE` if `dir` no longer matches `handle`'s inode, `EPERM` or another I/O error if
/// ownership/mode takeover or verification fails, or an I/O error if snapshotting or stripping the
/// default ACL fails.
pub async fn lockdown_reused_dir(
    dir: &Dir,
    handle: &Handle,
) -> std::io::Result<Option<ReusedDirLock>> {
    lockdown_reused_dir_with(dir, handle, || {}).await
}

/// Keep admission ownership tentative through verification and queued work, then notify if the
/// takeover leaves a mutation. A failed chmod whose ownership rollback succeeds does not notify.
/// The blocking closure owns the callback if its waiter is cancelled.
/// Outside strict mode no mutation occurs and the callback is dropped without being invoked.
pub(crate) async fn lockdown_reused_dir_with(
    dir: &Dir,
    handle: &Handle,
    on_mutation: impl FnOnce() + Send + 'static,
) -> std::io::Result<Option<ReusedDirLock>> {
    use crate::preserve::Metadata as _;
    use std::os::unix::fs::PermissionsExt as _;
    if !strict_operand_resolution() {
        return Ok(None);
    }
    let orig_meta = handle.meta();
    let restore_owner = (orig_meta.uid(), orig_meta.gid());
    dir.verify_same_inode(handle).await?;
    // Restrict to 0o700 (owner-only) for the copy's duration, PRESERVING the setgid bit if the reused
    // directory had it (0o700 already denies all group/other access, so keeping setgid costs nothing
    // security-wise). Unlike the source mode applied at finalize, this INTERIM setgid bit governs the
    // group that every child created during the copy inherits — and finalization cannot repair those
    // children's GIDs under `preserve_none`. So a setgid directory must be locked down with BOTH its
    // gid value and its S_ISGID bit intact: `secure_as_copier` (given the classified gid) resets the
    // gid if a prior owner raced a `chgrp`, and re-stats to fail closed if `chmod` cleared S_ISGID (a
    // non-privileged copier not in the directory's group, lacking `CAP_FSETID`) or if the filesystem
    // did not honor the takeover at all. Root has `CAP_FSETID`, keeps the bit, and never trips this.
    let want_setgid = orig_meta.permissions().mode() & 0o2000 != 0;
    let interim_mode = if want_setgid { 0o2700 } else { 0o700 };
    dir.secure_as_copier_with(interim_mode, orig_meta.uid(), orig_meta.gid(), on_mutation)
        .await?;
    // snapshot the default ACL, now that the directory is ours and the prior owner can no longer
    // race the read (step 4). Mode-neutral. `read_acls_fd` also reads the access ACL when one is
    // present, which is one wasted `fgetxattr` on a reused directory that has one — not worth a
    // second read path for. Nothing is destroyed yet, so a cancellation here loses nothing.
    let original = read_acls_fd(dir.fd.as_fd(), dir.side, true).await?.default;
    let needs_strip = original.is_some();
    // ARM THE GUARD BEFORE DESTROYING ANYTHING (step 5). The snapshot is the only copy of these
    // bytes once the removal lands, so it must already be inside a value whose `Drop` puts it back
    // before the removal is issued — otherwise a task cancelled between the two loses it as a bare
    // `Option<Vec<u8>>` with no destructor. Armed even when the directory has no default ACL: the
    // rollback then means "keep it that way" — removing whatever a partial finalize installs.
    let lock = ReusedDirLock {
        restore_owner,
        state: Arc::new(std::sync::Mutex::new(DefaultAclGuard::Armed { original })),
        fd: Arc::clone(&dir.fd),
        children_may_inherit: Arc::clone(&dir.children_may_inherit),
    };
    if needs_strip {
        let raw = dir.fd.as_raw_fd();
        // The removal is issued SYNCHRONOUSLY, inside the gate rather than on the blocking pool,
        // and this is load-bearing rather than an optimization. the shared blocking boundary can
        // reclaim user work before a worker takes it, but a closure cannot be stopped after that
        // handoff, so an `.await` on it is a cancellation point at which the `fremovexattr` may
        // still run — the exact hazard the arming above closes. Running it in-line means there is
        // no cancellation point between arming and destroying at all: polling this future runs the
        // syscall to completion.
        //
        // Arming first while KEEPING `spawn_blocking` would be strictly worse than either: a pool
        // thread's `fremovexattr` could land after this task's `Drop` restore and silently undo it.
        //
        // The cost is one `fremovexattr` (microseconds) on an async worker, the same call `Drop`
        // already makes, and only for a reused directory that actually has a default ACL. The gate
        // still applies — `run_metadata_probed` takes the ops token and cwnd permit and feeds the
        // latency probe exactly as `set_or_remove_acl_fd` would.
        crate::walk::run_metadata_probed(dir.side, congestion::MetadataOp::Chmod, async {
            apply_one_acl(raw, ACL_DEFAULT_XATTR, None)
        })
        .await?;
        // NB: on `Err` the guard is still armed and `Drop` re-writes the snapshot. `fremovexattr`
        // is atomic, so the ACL is either gone (the restore puts it back) or never left (the
        // restore is a no-op) — never a partial state.
    }
    // the directory now provably has no default ACL (either it never had one, or the strip above
    // succeeded), so files created in it during the copy cannot inherit — `create_file` need not
    // pay the ambient-parent strip here
    dir.mark_children_cannot_inherit();
    Ok(Some(lock))
}

// ── POSIX ACLs ──────────────────────────────────────────────────────────────────
//
// POSIX.1e ACLs live in two extended attributes and are read and written here as
// OPAQUE kernel blobs: `system.posix_acl_access` (on any inode) and
// `system.posix_acl_default` (directories only, governing what children inherit).
// Using the raw xattrs rather than libacl keeps this to plain fd syscalls with no
// new dependency, and the on-disk format is defined little-endian, so the bytes
// are portable verbatim. The blobs are never interpreted: rcp carries what the
// source kernel produced and lets the destination kernel validate it on
// `fsetxattr`.

/// The access ACL: the entry's own permissions. Present on any inode kind.
const ACL_ACCESS_XATTR: &CStr = c"system.posix_acl_access";

/// The default ACL: what a directory's freshly created CHILDREN inherit. Directories only, and
/// mode-neutral — setting or clearing it never moves the directory's own mode.
const ACL_DEFAULT_XATTR: &CStr = c"system.posix_acl_default";

/// A source entry's POSIX.1e ACLs, as opaque kernel bytes.
///
/// `None` means the source has no such ACL — which a destination applier reproduces by REMOVING
/// the attribute, not by leaving it alone. A destination directory's default ACL is inherited by
/// every child created beneath it, so "do nothing when the source has no ACL" hands the copy
/// permissions the source never granted. See [`apply_acls_fd`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Acls {
    /// `system.posix_acl_access`.
    pub access: Option<Vec<u8>>,
    /// `system.posix_acl_default`; only ever read or applied for a directory.
    pub default: Option<Vec<u8>>,
}

/// Read an entry's POSIX ACLs through an fd it is already open on.
///
/// `want_default` is `true` for directories only — files have no default ACL, so asking for one
/// would spend a syscall that can only miss.
///
/// `flistxattr` runs FIRST and an `fgetxattr` is issued only for a name actually present. There is
/// no bit in `stat` saying an entry has an ACL, so this probe is what ACL preservation costs per
/// entry, and the shape is chosen to make the common case cheap: measured on ext4, a `getxattr`
/// that misses costs ~1057ns against ~591ns for the whole `listxattr`, and missing is the
/// overwhelming majority. Each syscall is gated through the module's `run_metadata_probed_blocking`
/// as `MetadataOp::Stat`, like every other metadata read here — an ACL probe that bypassed the
/// throttle would be the one metadata operation in rcp that does.
///
/// A filesystem that cannot hold ACLs (`EOPNOTSUPP`) and an entry that simply has none (`ENODATA`)
/// both yield `None`: neither has an ACL to preserve.
///
/// # Errors
///
/// Returns an I/O error if duplicating `fd`, listing xattrs (`flistxattr`), or reading an ACL
/// blob (`fgetxattr`) fails with an error other than `ENODATA` or `EOPNOTSUPP`.
pub async fn read_acls_fd(
    fd: BorrowedFd<'_>,
    side: congestion::Side,
    want_default: bool,
) -> std::io::Result<Acls> {
    // dup once and move the owner through the (up to three) gated syscalls. Each blocking
    // closure owns its descriptor until its returned output is consumed or dropped.
    let owned = fd.try_clone_to_owned()?;
    read_acls_owned(owned, side, want_default)
        .await
        .map(|(_, acls)| acls)
}

/// Read ACLs without duplicating the descriptor, returning the same owner on success.
///
/// Errors and cancellation drop the owner through the existing blocking-job lifetime rules.
pub(crate) async fn read_acls_owned<F: AsRawFd + Send + 'static>(
    owned: F,
    side: congestion::Side,
    want_default: bool,
) -> std::io::Result<(F, Acls)> {
    let (owned, names) =
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            #[cfg(test)]
            let _visit = resource_tests::gate_opened_descriptor(owned.as_raw_fd())?;
            let names = flistxattr_names(owned.as_raw_fd())?;
            Ok((owned, names))
        })
        .await?;
    let (owned, access) = if names_contain(&names, ACL_ACCESS_XATTR) {
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            let access = fgetxattr_blob(owned.as_raw_fd(), ACL_ACCESS_XATTR)?;
            Ok((owned, access))
        })
        .await?
    } else {
        (owned, None)
    };
    let (owned, default) = if want_default && names_contain(&names, ACL_DEFAULT_XATTR) {
        run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
            let default = fgetxattr_blob(owned.as_raw_fd(), ACL_DEFAULT_XATTR)?;
            Ok((owned, default))
        })
        .await?
    } else {
        (owned, None)
    };
    Ok((owned, Acls { access, default }))
}

/// Apply `acls` to a destination entry through an fd it is already open on, SETTING each attribute
/// the source had and REMOVING each one it did not.
///
/// Clearing is not an optimization to skip: a destination directory's default ACL is inherited by
/// every child created beneath it, including children rcp itself creates, so a source with no ACL
/// needs an explicit removal or the copy silently ends up more permissive than what it copied.
///
/// The access ACL is applied LAST because it is the step that WIDENS the destination — see
/// [`set_file_metadata_owned`]. The default ACL is mode-neutral, so it goes first and constrains
/// nothing.
///
/// Gated as `MetadataOp::Chmod`, the bucket for single-inode permission writes.
///
/// # Errors
///
/// Returns an I/O error if duplicating `fd` or setting/removing an ACL xattr fails (other than
/// `ENODATA`/`EOPNOTSUPP` when removing an absent ACL).
pub async fn apply_acls_fd(
    fd: BorrowedFd<'_>,
    side: congestion::Side,
    acls: &Acls,
    want_default: bool,
) -> std::io::Result<()> {
    if want_default {
        set_or_remove_acl_fd(fd, side, ACL_DEFAULT_XATTR, acls.default.clone()).await?;
    }
    set_or_remove_acl_fd(fd, side, ACL_ACCESS_XATTR, acls.access.clone()).await
}

/// Install `blob` as `name` on `fd`, or REMOVE `name` when `blob` is `None`, through the module's
/// metadata gate.
///
/// The async half of `apply_one_acl`, at single-attribute granularity: [`apply_acls_fd`] (its
/// one caller) resolves the two ACLs one at a time through it. A LOCKED reused directory's
/// default ACL must NOT come through here — that write has to serialize against the lockdown
/// guard's rollback; `ReusedDirLock::write_default_acl_guarded` is the only correct writer.
///
/// Gated as `MetadataOp::Chmod`, the bucket for single-inode permission writes.
async fn set_or_remove_acl_fd(
    fd: BorrowedFd<'_>,
    side: congestion::Side,
    name: &'static CStr,
    blob: Option<Vec<u8>>,
) -> std::io::Result<()> {
    let owned = fd.try_clone_to_owned()?;
    run_metadata_probed_blocking(side, congestion::MetadataOp::Chmod, move || {
        apply_one_acl(owned.as_raw_fd(), name, blob.as_deref())
    })
    .await
}

async fn set_or_remove_acl_owned(
    owned: OwnedFd,
    side: congestion::Side,
    name: &'static CStr,
    blob: Option<Vec<u8>>,
) -> Result<OwnedFd, FileFinalizeError> {
    run_metadata_probed_blocking_result(
        side,
        congestion::MetadataOp::Chmod,
        FileFinalizeError::Close,
        move || match apply_one_acl(owned.as_raw_fd(), name, blob.as_deref()) {
            Ok(()) => Ok(owned),
            Err(err) => Err(close_on_metadata_error(owned, err)),
        },
    )
    .await
}

/// Resolve the ACL payload an applier should install: `None` when ACL preservation is off for this
/// entry kind, `Some(acls)` when it is on and the caller carried the source's ACLs.
///
/// The third combination — preservation on, but the call site did not read the source's ACLs — is
/// an ERROR rather than either silent alternative. Treating it as "leave the destination alone"
/// keeps whatever the destination inherited, and treating it as an empty [`Acls`] CLEARS what the
/// source had; both produce a destination whose ACLs did not come from its source, which is exactly
/// the quiet lie ACL preservation exists to remove. Consolidated here so a reader verifies it once
/// rather than at each applier.
///
/// No caller reaches that arm today: the local copy reads the source's ACLs from the fd it is about
/// to copy, and the remote destination gets them from the wire header. It is kept as a fail-closed
/// backstop for a future applier that forgets to — which would otherwise be silent.
fn acls_to_apply(want: bool, acls: Option<&Acls>) -> std::io::Result<Option<&Acls>> {
    match (want, acls) {
        (false, _) => Ok(None),
        (true, Some(acls)) => Ok(Some(acls)),
        (true, None) => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "ACL preservation was requested but this copy path does not carry the source's ACLs",
        )),
    }
}

/// The `listxattr` family's two-step protocol, shared by the fd and path forms: try a stack
/// buffer, and only on `ERANGE` ask the kernel for the current size and retry on the heap.
///
/// `call(buf, len)` issues one syscall; `call(null, 0)` asks for the size without writing.
///
/// An `EOPNOTSUPP` filesystem yields an empty list: it holds no xattrs, so it holds no ACL either.
fn listxattr_retry(
    mut call: impl FnMut(*mut libc::c_char, usize) -> isize,
) -> std::io::Result<Vec<u8>> {
    // a name list is well under 256 bytes even with `security.selinux` and a couple of user
    // attributes present; the ERANGE path below covers anything larger.
    let mut buf = [0u8; 256];
    let n = call(buf.as_mut_ptr().cast(), buf.len());
    if n >= 0 {
        return Ok(buf[..n.cast_unsigned()].to_vec());
    }
    let err = std::io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::EOPNOTSUPP) => Ok(Vec::new()),
        Some(libc::ERANGE) => {
            let size = call(std::ptr::null_mut(), 0);
            if size < 0 {
                return Err(std::io::Error::last_os_error());
            }
            let mut heap = vec![0u8; size.cast_unsigned()];
            if heap.is_empty() {
                return Ok(heap);
            }
            let n = call(heap.as_mut_ptr().cast(), heap.len());
            if n < 0 {
                // a concurrent writer grew the list between the two calls; report it rather than
                // looping against a live competing writer.
                return Err(std::io::Error::last_os_error());
            }
            heap.truncate(n.cast_unsigned());
            Ok(heap)
        }
        _ => Err(err),
    }
}

/// `flistxattr`, returning the raw NUL-separated name list the kernel produced.
fn flistxattr_names(fd: RawFd) -> std::io::Result<Vec<u8>> {
    // SAFETY: `fd` is a valid open descriptor for the duration of the call and the kernel writes
    // at most `len` bytes into `buf` (or nothing at all when `buf` is null and `len` is 0).
    listxattr_retry(|buf, len| unsafe { libc::flistxattr(fd, buf, len) })
}

/// Whether the NUL-separated `list` produced by [`flistxattr_names`] contains `name`.
fn names_contain(list: &[u8], name: &CStr) -> bool {
    list.split(|byte| *byte == 0).any(|n| n == name.to_bytes())
}

/// `fgetxattr` one attribute, retrying on a larger buffer if the stack one did not fit.
///
/// `Ok(None)` for both "the entry has no such attribute" (`ENODATA`) and "this filesystem cannot
/// hold one" (`EOPNOTSUPP`) — neither has an ACL to preserve.
fn fgetxattr_blob(fd: RawFd, name: &CStr) -> std::io::Result<Option<Vec<u8>>> {
    // a POSIX.1e ACL blob is `4 + 8n` bytes, so 512 holds 63 entries — every realistic ACL in a
    // single syscall.
    let mut buf = [0u8; 512];
    // SAFETY: `fd` is a valid open descriptor for the duration of the call, `name` is a
    // NUL-terminated C string, and the kernel writes at most `buf.len()` bytes into `buf`.
    let n = unsafe { libc::fgetxattr(fd, name.as_ptr(), buf.as_mut_ptr().cast(), buf.len()) };
    if n >= 0 {
        return Ok(Some(buf[..n.cast_unsigned()].to_vec()));
    }
    let err = std::io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::ENODATA | libc::EOPNOTSUPP) => Ok(None),
        Some(libc::ERANGE) => {
            // SAFETY: as above; a null buffer with size 0 asks the kernel for the current size
            // without writing anything.
            let size = unsafe { libc::fgetxattr(fd, name.as_ptr(), std::ptr::null_mut(), 0) };
            if size < 0 {
                return Err(std::io::Error::last_os_error());
            }
            let mut heap = vec![0u8; size.cast_unsigned()];
            if heap.is_empty() {
                return Ok(Some(heap));
            }
            // SAFETY: as above; `heap` has `len()` writable bytes.
            let n =
                unsafe { libc::fgetxattr(fd, name.as_ptr(), heap.as_mut_ptr().cast(), heap.len()) };
            if n < 0 {
                // a concurrent writer grew the attribute between the two calls; report it rather
                // than looping against a live competing writer.
                return Err(std::io::Error::last_os_error());
            }
            heap.truncate(n.cast_unsigned());
            Ok(Some(heap))
        }
        _ => Err(err),
    }
}

/// Install `blob` as `name`, or REMOVE `name` when `blob` is `None`.
///
/// The error handling is asymmetric, and the asymmetry is the point:
///
/// - A failing SET fails the entry, `EOPNOTSUPP` included. A destination that cannot hold the
///   source's ACL ends up MORE PERMISSIVE than its source — a named entry narrower than `other`
///   acts as a deny in effect, so dropping it grants exactly what the source withheld. Dropping it
///   quietly is the bug this feature exists to remove; a destination filesystem without ACL support
///   is a failure, not a shrug.
/// - A failing REMOVE with `ENODATA` or `EOPNOTSUPP` is SUCCESS. Both say there is no ACL on the
///   destination to clear, so nothing can have widened — the post-condition the caller asked for
///   already holds.
fn apply_one_acl(fd: RawFd, name: &CStr, blob: Option<&[u8]>) -> std::io::Result<()> {
    let Some(blob) = blob else {
        // SAFETY: `fd` is a valid open descriptor for the duration of the call and `name` is a
        // NUL-terminated C string.
        if unsafe { libc::fremovexattr(fd, name.as_ptr()) } == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        return match err.raw_os_error() {
            Some(libc::ENODATA | libc::EOPNOTSUPP) => Ok(()),
            _ => Err(err),
        };
    };
    // SAFETY: as above; `blob` points at `blob.len()` readable bytes. Flags 0 means "create or
    // replace", which is what preserving a source's ACL onto a fresh destination needs.
    let rc = unsafe {
        libc::fsetxattr(
            fd,
            name.as_ptr(),
            blob.as_ptr().cast(),
            blob.len(),
            0, // neither XATTR_CREATE nor XATTR_REPLACE: set it whatever the destination holds
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

// ── The source-root ACL warning ─────────────────────────────────────────────────
//
// `all` does not preserve ACLs, and a user who asked for it and does not know
// that gets a silently wider destination. Telling them costs one `listxattr` on
// the SOURCE ROOT per run — a constant, not a per-entry probe, so it is
// affordable on the very path whose whole point is that it pays nothing per
// entry.
//
// armed by ASKING (`RootAclNotice`), not by an ACL merely existing: a run left at
// the shipped default already drops uid, gid, timestamps and the special mode bits
// without a word, so it is not the place to be loud about one more attribute it
// also does not carry — and it pays nothing to find that out.
//
// It is a HEURISTIC and must be read as one: a root without an ACL says nothing
// about its children. The alternative — probing enough entries to be sure — IS
// the per-entry cost that made `acl` opt-in in the first place.

/// Guards the probe so it runs at most once per process, no matter how many source operands (or
/// `--dereference` recursions into `copy`) reach a call site.
static ROOT_ACL_PROBED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// What a run's settings say about the source-root ACL notice: whether it is wanted at all, and
/// which kinds are already covered.
///
/// The single home of the rule, so the two entry points below, the cheap pre-check a caller uses to
/// skip work, and the remote source all decide the same way.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RootAclNotice {
    /// Whether this run asked for the kind of fidelity a dropped ACL would undermine, normally
    /// [`crate::preserve::Settings::requests_preservation`].
    ///
    /// `false` silences the notice outright — probe included, so a run that did not ask pays
    /// nothing at all. A copy left at the shipped default already drops uid, gid, timestamps and
    /// the setuid/setgid/sticky bits without a word; singling ACLs out there would be advice about
    /// permission completeness nobody claimed. It is also independent of
    /// [`strict_operand_resolution`], which arms the notice on its own: `--require-toctou-safe` is
    /// a request about permissions whatever the preserve settings say, and it gets its own wording.
    pub wanted: bool,
    /// Whether a FILE root's ACL is already safe — normally the `acl` preserve setting for files,
    /// but `true` also covers a kind whose ACL cannot be lost by construction (`rlink` passes it
    /// for files without `--update`, which share the source inode through the hard link).
    pub file_acl_preserved: bool,
    /// Whether a DIRECTORY root's ACLs (access and default) are already safe.
    pub dir_acl_preserved: bool,
}

impl RootAclNotice {
    /// The notice a copy governed by `preserve` wants.
    #[must_use]
    pub fn for_preserve(preserve: &crate::preserve::Settings) -> Self {
        Self {
            wanted: preserve.requests_preservation(),
            file_acl_preserved: preserve.file.acl,
            dir_acl_preserved: preserve.dir.acl,
        }
    }

    /// Whether a root of `kind` could produce a notice: the run wants one and that kind's ACLs are
    /// not already being carried across.
    ///
    /// Symlinks and special files answer `false` without consulting anything — the kernel has no
    /// symlink ACL (the settings parser rejects `l:acl`), and a special file is not copied as an
    /// object whose permissions rcp reproduces.
    ///
    /// Reads the process-global strict flag, so it must not be called before
    /// [`enable_strict_operand_resolution`] has run — every call site is well past the linter that
    /// sets it.
    fn could_warn_for(self, kind: EntryKind) -> bool {
        self.could_warn_for_strict(kind, strict_operand_resolution())
    }

    /// [`could_warn_for`](Self::could_warn_for) with the strict flag passed in rather than read, so
    /// the rule itself can be pinned without a process-global to arrange.
    fn could_warn_for_strict(self, kind: EntryKind, strict: bool) -> bool {
        (self.wanted || strict)
            && match kind {
                EntryKind::File => !self.file_acl_preserved,
                EntryKind::Dir => !self.dir_acl_preserved,
                EntryKind::Symlink | EntryKind::Special => false,
            }
    }

    /// Whether ANY root could produce a notice — [`could_warn_for`](Self::could_warn_for) with the
    /// root's kind not yet known, which is the only thing a caller holding just a path can ask.
    fn could_warn(self) -> bool {
        self.could_warn_for(EntryKind::File) || self.could_warn_for(EntryKind::Dir)
    }
}

/// Whether the inode an `O_PATH` [`Handle`] pins carries either POSIX ACL, probed through its
/// `/proc/self/fd/N` magic symlink.
///
/// The `/proc` detour is not decoration: `flistxattr` on an `O_PATH` descriptor fails with `EBADF`,
/// so the classify handle — the one fd every engine already holds for its root, whatever the entry
/// kind — cannot answer the probe directly. Resolving the magic symlink reaches the pinned inode
/// while staying inode-exact, exactly as [`chmod_via_proc_fd`] and [`stat_meta_via_proc_fd`] do,
/// and it needs neither read permission on the entry nor a second `openat`. Requires `/proc`
/// mounted (same precondition as [`chmod_via_proc_fd`]); a caller treats failure as "don't know"
/// rather than as an error, since this only ever produces a warning.
///
/// Gated as `MetadataOp::Stat` like every other metadata read here.
async fn has_acl_via_proc_fd(handle: &Handle, side: congestion::Side) -> std::io::Result<bool> {
    // clone the O_PATH fd into an owned fd the blocking closure can hold, keeping the pinned inode
    // alive for the syscall's full duration even if the originating Handle is dropped.
    let owned = handle.as_fd().try_clone_to_owned()?;
    let names = run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
        proc_fd::ProcFd::new(owned.as_fd()).xattr_names()
    })
    .await?;
    Ok(names_contain(&names, ACL_ACCESS_XATTR) || names_contain(&names, ACL_DEFAULT_XATTR))
}

/// Whether it is worth *reaching* for the probe: something could still be warned about, and the
/// one per-process run has not been taken yet.
///
/// Advisory only — it claims nothing, so the probe itself still goes through
/// [`warn_if_root_acl_unpreserved`] / [`warn_if_root_acl_unpreserved_at`], which claim internally.
/// Its job is to let a caller skip work it would otherwise do just to reach the probe: the two
/// entry points below use it to skip an `openat`, and `rcp`'s remote `-L` source uses it to skip
/// resolving and opening the root's parent, which it does not otherwise need.
#[must_use]
pub fn root_acl_probe_worth_reaching(notice: RootAclNotice) -> bool {
    if !notice.could_warn() {
        return false;
    }
    !ROOT_ACL_PROBED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Claim the single per-process probe run, returning `false` if someone already has it.
///
/// Called as LATE as possible — after the root's kind is known and after the per-kind settings
/// check — so that a root which cannot produce a warning does not consume the budget and silence
/// a later operand that could have. Two operands racing here can both pass
/// [`root_acl_probe_worth_reaching`] and both open their root; only one wins the swap, and the
/// loser has wasted one `openat`. Which one wins is therefore unspecified for concurrent operands;
/// see the note on [`warn_if_root_acl_unpreserved`].
fn claim_root_acl_probe() -> bool {
    !ROOT_ACL_PROBED.swap(true, std::sync::atomic::Ordering::Relaxed)
}

/// Probe `handle` and warn if it carries an ACL this copy will not carry across. The shared body
/// of the two entry points below, so the message and the kind rule live in one place.
///
/// The root's kind is the LAST thing the rule needs, and the only one a caller cannot supply, so
/// this is where [`RootAclNotice::could_warn_for`] is asked authoritatively — a symlink or special
/// root, and a kind whose ACLs are already carried across, are turned away without a syscall.
/// Failure to probe is logged at `debug!` and nothing else: this produces advice, so a missing
/// `/proc` or an exotic filesystem must not turn into a copy error.
async fn warn_root_acl(handle: &Handle, src_root: &Path, notice: RootAclNotice) {
    if !notice.could_warn_for(handle.kind()) {
        return;
    }
    // claim LAST. A root that could not have warned returns above without spending the one
    // per-process run, so it cannot silence a later operand that had something to say.
    if !claim_root_acl_probe() {
        return;
    }
    // Both arms go to `crate::NOTICE_TARGET`, which the verbose filter renders at every verbosity
    // INCLUDING the default: a notice about `all` silently dropping ACLs is useless if only a user
    // who already passed `-v` — and therefore already suspects something — can see it.
    match has_acl_via_proc_fd(handle, congestion::Side::Source).await {
        Ok(false) => {}
        Ok(true) if strict_operand_resolution() => tracing::warn!(
            target: crate::NOTICE_TARGET,
            "Source root {src_root:?} carries a POSIX ACL that this copy will NOT preserve \
             (`--preserve-settings` does not request `acl`). --require-toctou-safe stops the \
             DESTINATION tree's ACLs from being inherited, but it does not carry the SOURCE's \
             across, so the copy can still end up more permissive than what it copied. Use \
             `--preserve-settings=all+acl`. Only the root was checked - entries beneath it may \
             carry ACLs this says nothing about."
        ),
        Ok(true) => tracing::warn!(
            target: crate::NOTICE_TARGET,
            "Source root {src_root:?} carries a POSIX ACL that this copy will NOT preserve \
             (`--preserve-settings` does not request `acl`), so the destination may end up more \
             permissive than its source. Use `--preserve-settings=all+acl`. Only the root was \
             checked - entries beneath it may carry ACLs this says nothing about."
        ),
        Err(err) => {
            tracing::debug!("cannot probe {src_root:?} for a POSIX ACL: {err:#}");
        }
    }
}

/// Warn once per run when the source ROOT carries a POSIX ACL that this copy will not carry across.
///
/// `handle` is the root's `O_PATH` classify handle and `src_root` its path, for the message;
/// `notice` is what the run's settings say (see [`RootAclNotice`]). The probe consults whichever of
/// its per-kind flags matches the root's own kind, so `f:acl` does not silence a directory root.
///
/// "Once" is per PROCESS, which is what makes this affordable: a `--dereference` walk recurses into
/// `copy` per resolved symlink, and a multi-operand run has several roots. The first root that can
/// carry an ACL spends the probe; the rest are silent even if they would have warned. That is the
/// heuristic being cheap on purpose — the alternative is the per-entry cost that made `acl` opt-in.
pub async fn warn_if_root_acl_unpreserved(handle: &Handle, src_root: &Path, notice: RootAclNotice) {
    if !root_acl_probe_worth_reaching(notice) {
        return;
    }
    warn_root_acl(handle, src_root, notice).await;
}

/// [`warn_if_root_acl_unpreserved`] for a caller that holds the root's PARENT rather than the root
/// itself — the shape of the local `rcp`/`rlink` entry points, which open the root only inside the
/// walk.
///
/// The `openat` is skipped when nothing could be warned about and when the per-process run is
/// already spent, so a copy that did not ask for the notice or already preserves ACLs — and every
/// call after the first — costs nothing at all. Two operands racing can both pass that check and
/// both open their root; the loser of the claim has then spent one `openat` and nothing more. A
/// root that cannot be opened is left to the walk to diagnose.
pub async fn warn_if_root_acl_unpreserved_at(
    parent: &Dir,
    name: &OsStr,
    src_root: &Path,
    notice: RootAclNotice,
) {
    if !root_acl_probe_worth_reaching(notice) {
        return;
    }
    match parent.child(name).await {
        Ok(handle) => warn_root_acl(&handle, src_root, notice).await,
        Err(err) => {
            tracing::debug!("cannot open source root {src_root:?} for a POSIX ACL probe: {err:#}");
        }
    }
}

// ── fd-based metadata application ───────────────────────────────────────────────
//
// These primitives apply ownership / mode / timestamps to an entry through a
// file descriptor we already hold, rather than re-resolving a path. That closes
// the TOCTOU window a path-based applier would have between opening/creating the
// entry and re-touching it by name (which is why the fd-based appliers replaced
// the path-based ones entirely).
//
// Every applier does chown BEFORE chmod: an unprivileged `fchown` clears
// setuid/setgid on a regular file, so the chmod has to come after to restore
// them. `set_file_metadata_owned` additionally puts the widening step LAST, after
// utimens — it is what takes a destination file from the owner-only mode it was
// created at (`DST_FILE_CREATE_MODE`) to the source mode, so it must not land
// until every other fallible step has succeeded. Ordering the two is free:
// `fchmod` touches ctime only, never atime/mtime, so the timestamps `futimens`
// installs are the same either way. All syscalls are gated through
// `run_metadata_probed_blocking` with `MetadataOp::Chmod`, bucketing
// chown/chmod/utimens/ACL together.

/// `fchown` on a real (readable/writable) file descriptor.
///
/// No-op is the caller's responsibility: this always issues the syscall. Pass
/// `None` for a component that must not change.
async fn fchown_fd(
    fd: BorrowedFd<'_>,
    side: congestion::Side,
    uid: Option<u32>,
    gid: Option<u32>,
) -> std::io::Result<()> {
    let owned = fd.try_clone_to_owned()?;
    run_metadata_probed_blocking(side, congestion::MetadataOp::Chmod, move || {
        #[cfg(test)]
        let _visit = resource_tests::gate_opened_descriptor(owned.as_raw_fd())?;
        fchown(
            owned.as_fd(),
            uid.map(Uid::from_raw),
            gid.map(Gid::from_raw),
        )
        .map_err(nix_to_io)
    })
    .await
}

async fn fchown_owned(
    owned: OwnedFd,
    side: congestion::Side,
    uid: Option<u32>,
    gid: Option<u32>,
) -> Result<OwnedFd, FileFinalizeError> {
    run_metadata_probed_blocking_result(
        side,
        congestion::MetadataOp::Chmod,
        FileFinalizeError::Close,
        move || fchown_owned_sync(owned, uid, gid),
    )
    .await
}

fn fchown_owned_sync(
    owned: OwnedFd,
    uid: Option<u32>,
    gid: Option<u32>,
) -> Result<OwnedFd, FileFinalizeError> {
    #[cfg(test)]
    let _visit = match resource_tests::gate_opened_descriptor(owned.as_raw_fd()) {
        Ok(visit) => visit,
        Err(err) => return Err(close_on_metadata_error(owned, err)),
    };
    match fchown(
        owned.as_fd(),
        uid.map(Uid::from_raw),
        gid.map(Gid::from_raw),
    ) {
        Ok(()) => Ok(owned),
        Err(err) => Err(close_on_metadata_error(owned, nix_to_io(err))),
    }
}

/// `fchmod` on a real file descriptor. `mode` is masked to the permission bits
/// (`0o7777`); file-type bits, if present, are dropped by `from_bits_truncate`.
///
/// `fd` must be a real (not `O_PATH`) descriptor — `fchmod` returns `EBADF` on an
/// `O_PATH` fd. This is used by the copy path, which holds the destination's own
/// writable file / directory fd. For an `O_PATH` [`Handle`] (e.g. rchm's classified
/// entry), use [`chmod_via_proc_fd`] instead.
async fn fchmod_fd(fd: BorrowedFd<'_>, side: congestion::Side, mode: u32) -> std::io::Result<()> {
    let owned = fd.try_clone_to_owned()?;
    run_metadata_probed_blocking(side, congestion::MetadataOp::Chmod, move || {
        fchmod(owned.as_fd(), Mode::from_bits_truncate(mode)).map_err(nix_to_io)
    })
    .await
}

async fn fchmod_owned(
    owned: OwnedFd,
    side: congestion::Side,
    mode: u32,
) -> Result<OwnedFd, FileFinalizeError> {
    run_metadata_probed_blocking_result(
        side,
        congestion::MetadataOp::Chmod,
        FileFinalizeError::Close,
        move || match fchmod(owned.as_fd(), Mode::from_bits_truncate(mode)) {
            Ok(()) => Ok(owned),
            Err(err) => Err(close_on_metadata_error(owned, nix_to_io(err))),
        },
    )
    .await
}

/// `futimens` on a real file descriptor.
async fn futimens_fd(
    fd: BorrowedFd<'_>,
    side: congestion::Side,
    atime: i64,
    atime_nsec: i64,
    mtime: i64,
    mtime_nsec: i64,
) -> std::io::Result<()> {
    let owned = fd.try_clone_to_owned()?;
    run_metadata_probed_blocking(side, congestion::MetadataOp::Chmod, move || {
        let times = [
            TimeSpec::new(atime, atime_nsec),
            TimeSpec::new(mtime, mtime_nsec),
        ];
        futimens(owned.as_fd(), &times[0], &times[1]).map_err(nix_to_io)
    })
    .await
}

async fn futimens_owned(
    owned: OwnedFd,
    side: congestion::Side,
    atime: i64,
    atime_nsec: i64,
    mtime: i64,
    mtime_nsec: i64,
) -> Result<OwnedFd, FileFinalizeError> {
    run_metadata_probed_blocking_result(
        side,
        congestion::MetadataOp::Chmod,
        FileFinalizeError::Close,
        move || {
            futimens_owned_sync(
                owned,
                [
                    TimeSpec::new(atime, atime_nsec),
                    TimeSpec::new(mtime, mtime_nsec),
                ],
            )
        },
    )
    .await
}

fn futimens_owned_sync(owned: OwnedFd, times: [TimeSpec; 2]) -> Result<OwnedFd, FileFinalizeError> {
    match futimens(owned.as_fd(), &times[0], &times[1]) {
        Ok(()) => Ok(owned),
        Err(err) => Err(close_on_metadata_error(owned, nix_to_io(err))),
    }
}

/// Set ownership and then timestamps, in one blocking job where that is possible.
///
/// The two stay separate operations for admission: each takes its own rate token and concurrency
/// permit and records its own latency sample. What they can share is the hand-off to a blocking
/// thread. After the chown the job polls the admission of the timestamp call once. If it is granted
/// at once, the call runs on the same thread. If not, the pending admission goes back to async code
/// as it is, and the call runs as a job of its own when it is admitted. A caller that is cancelled
/// in between leaves the timestamp call unstarted.
async fn fchown_and_futimens_owned(
    owned: OwnedFd,
    side: congestion::Side,
    uid: Option<u32>,
    gid: Option<u32>,
    times: [TimeSpec; 2],
) -> Result<OwnedFd, FileFinalizeError> {
    use futures::FutureExt as _;

    let operation =
        prepare_metadata_operation_result(side, congestion::MetadataOp::Chmod, move || {
            fchown_owned_sync(owned, uid, gid)
        })
        .await;
    let timing = operation.timing.clone();
    let operation = operation.into_blocking();
    // only the async waiter owns a strong reference. An upgrade is the timestamp syscall's
    // start/cancel claim; the first job still owns its descriptor and admission if cancelled.
    let waiter = Arc::new(());
    let live_waiter = Arc::downgrade(&waiter);
    let next = run_fd_admitted_blocking_result(FileFinalizeError::Close, move || {
        let owned = operation()?;
        if live_waiter.upgrade().is_none() {
            return Ok(MetadataHandoff::Cancelled);
        }
        #[cfg(test)]
        let fd = owned.as_raw_fd();
        // chown has released its probe and concurrency permit. Poll timestamp admission once;
        // never wait for a permit on the blocking worker that another admitted job may need.
        let mut admission = Box::pin(prepare_metadata_operation_with_timing(timing, move || {
            futimens_owned_sync(owned, times)
        }));
        if let Some(operation) = admission.as_mut().now_or_never() {
            #[cfg(test)]
            let _visit = tests::gate_file_stage(fd, "before-timestamp");
            if live_waiter.upgrade().is_none() {
                return Ok(MetadataHandoff::Cancelled);
            }
            operation.run().map(MetadataHandoff::Complete)
        } else {
            // return this exact future: it may already have paid a rate token and joined a
            // concurrency queue. Recreating admission would charge twice and lose queue order.
            #[cfg(test)]
            let _visit = tests::gate_file_stage(fd, "pending-timestamp");
            Ok(MetadataHandoff::AwaitAdmission(admission))
        }
    })
    .await?;
    drop(waiter);
    match next {
        MetadataHandoff::Complete(owned) => Ok(owned),
        MetadataHandoff::AwaitAdmission(admission) => {
            run_fd_admitted_blocking_result(
                FileFinalizeError::Close,
                admission.await.into_blocking(),
            )
            .await
        }
        MetadataHandoff::Cancelled => {
            unreachable!("timestamp continuation cancelled while its waiter was alive")
        }
    }
}

enum MetadataHandoff<T, A> {
    Complete(T),
    AwaitAdmission(A),
    Cancelled,
}

/// Inode-exact `fchownat` on any [`Handle`]'s `O_PATH` fd, operating on the entry
/// the fd points at — file, directory, or symlink — never following a symlink.
///
/// Uses `AT_EMPTY_PATH | AT_SYMLINK_NOFOLLOW` so the empty pathname resolves to
/// the fd's own pinned inode: no path re-resolution by `name` happens, so a
/// concurrent rename/symlink-swap of the directory entry cannot redirect the
/// chown to a different target. `AT_SYMLINK_NOFOLLOW` makes a symlink `Handle`
/// chown the link itself rather than its target. Pass `None` for a component
/// that must not change (the caller decides when to issue the syscall at all).
pub(crate) async fn fchown_handle(
    handle: &Handle,
    side: congestion::Side,
    uid: Option<u32>,
    gid: Option<u32>,
) -> std::io::Result<()> {
    let owned = handle.as_fd().try_clone_to_owned()?;
    run_metadata_probed_blocking(side, congestion::MetadataOp::Chmod, move || {
        fchownat(
            owned.as_fd(),
            "",
            uid.map(Uid::from_raw),
            gid.map(Gid::from_raw),
            AtFlags::AT_EMPTY_PATH | AtFlags::AT_SYMLINK_NOFOLLOW,
        )
        .map_err(nix_to_io)
    })
    .await
}

/// `chmod` any non-symlink entry (file, directory, or special) through an `O_PATH`
/// [`Handle`] by going via the `/proc/self/fd/N` magic symlink, changing the mode
/// of the EXACT inode the handle pins — never re-resolving the entry by name.
///
/// (Symlink mode bits are not settable on Linux, so callers never invoke this on a
/// symlink handle.)
///
/// # Why /proc and not `fchmod`/`fchmodat`
///
/// The `Handle` fd is `O_PATH`, which is the only way to pin an arbitrary entry's
/// inode without read/write/search rights on it. But `O_PATH` rules out the
/// obvious chmod paths:
///
/// - `fchmod(fd, mode)` returns `EBADF` on an `O_PATH` fd (it requires a real
///   open file description).
/// - `fchmodat(dirfd, name, mode, AT_SYMLINK_NOFOLLOW)` re-resolves `name`
///   relative to a directory fd — that re-resolution is exactly the TOCTOU window
///   we are closing, and the `AT_SYMLINK_NOFOLLOW` flag is only honored on Linux
///   6.6+ for `fchmodat` (older kernels reject it with `ENOTSUP`).
///
/// `chmod("/proc/self/fd/N", mode)` follows the kernel's per-fd magic symlink,
/// which resolves to the open file description's pinned inode regardless of what
/// the original `name` now refers to. Because the `O_PATH` handle keeps that
/// inode alive (the kernel cannot recycle an inode with an open reference), this
/// is inode-exact and immune to a concurrent rename/symlink swap. It also works
/// regardless of the file's own permission bits — e.g. a non-root owner's
/// `0000`-mode file — because the operation authorizes against the caller's
/// ownership, not the path's mode, and needs no traversal/read rights on the
/// target. (`fchmodat(.., FollowSymlink)` on the magic symlink is used because
/// the magic link must be dereferenced to reach the pinned inode.)
///
/// # Precondition
///
/// Requires `/proc` to be mounted (the standard Linux default). Without `/proc`
/// the call fails with `ENOENT`; this is a documented operational precondition of
/// the fd-based chmod path.
pub(crate) async fn chmod_via_proc_fd(
    handle: &Handle,
    side: congestion::Side,
    mode: u32,
) -> std::io::Result<()> {
    // clone the O_PATH fd into an owned fd the blocking closure can hold, keeping
    // the pinned inode alive for the syscall's full duration even if the
    // originating Handle is dropped after the closure starts. started spawn_blocking work is not
    // cancellable.
    let owned = handle.as_fd().try_clone_to_owned()?;
    run_metadata_probed_blocking(side, congestion::MetadataOp::Chmod, move || {
        proc_fd::ProcFd::new(owned.as_fd()).chmod(mode)
    })
    .await
}

/// Read full [`std::fs::Metadata`] for the exact inode an `O_PATH` [`Handle`] pins,
/// via the `/proc/self/fd/N` magic symlink.
///
/// The fd-pinned [`FileMeta`] snapshot ([`Handle::meta`]) covers uid/gid/mode and
/// the a/m/ctime timestamps, but NOT the birth time (`btime`) — `fstat` does not
/// return it. Callers that need `Metadata::created()` (the `--created-before`
/// time filter) get it here while staying inode-exact: the open `O_PATH` handle
/// keeps the inode alive, so resolving `/proc/self/fd/N` lands on that same inode
/// regardless of a concurrent rename/symlink swap of the original name. Gated as
/// `Stat`. Requires `/proc` mounted (same precondition as [`chmod_via_proc_fd`]).
pub(crate) async fn stat_meta_via_proc_fd(
    handle: &Handle,
    side: congestion::Side,
) -> std::io::Result<std::fs::Metadata> {
    let owned = handle.as_fd().try_clone_to_owned()?;
    run_metadata_probed_blocking(side, congestion::MetadataOp::Stat, move || {
        proc_fd::ProcFd::new(owned.as_fd()).metadata()
    })
    .await
}

/// Read the target of a symlink [`Handle`] inode-exact, via `readlinkat(fd, "")` on the pinned
/// `O_PATH | O_NOFOLLOW` fd.
///
/// The empty-pathname form of `readlinkat` (Linux 2.6.39+) operates on the symlink the fd itself
/// refers to, so the target comes from the *same* pinned inode as [`Handle::meta`] — there is no
/// path re-resolution by name that a concurrent same-name swap could redirect. This is the symlink
/// analogue of reading a regular file's bytes and metadata from one [`Dir::open_file_read`] fd: it
/// lets a caller send/apply a symlink's target and metadata as a faithful pair. Fails if the handle
/// does not refer to a symlink (the empty-path form requires a symlink fd); callers only invoke it
/// on a `Symlink`-classified handle. Gated as `ReadLink`.
///
/// Raw `libc::readlinkat` is required: nix's wrapper rejects the empty pathname that selects the
/// fd's own link (the same reason `symlink_utimes_fd` uses raw `utimensat`).
///
/// # Errors
///
/// Returns an I/O error if duplicating `handle`'s fd fails, `handle` does not refer to a symlink,
/// or `readlinkat` fails.
pub async fn read_link_handle(
    handle: &Handle,
    side: congestion::Side,
) -> std::io::Result<std::path::PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    let owned = handle.as_fd().try_clone_to_owned()?;
    run_metadata_probed_blocking(side, congestion::MetadataOp::ReadLink, move || {
        // a symlink target is bounded by PATH_MAX, so a single buffer of that size never truncates.
        let mut buf = vec![0u8; libc::PATH_MAX as usize];
        // SAFETY: `owned` is a valid open fd for the duration of this call; the empty C string
        // selects the fd's own symlink (it was opened O_PATH|O_NOFOLLOW); `buf` has `len()` bytes.
        let n = unsafe {
            libc::readlinkat(
                owned.as_raw_fd(),
                c"".as_ptr(),
                buf.as_mut_ptr().cast::<libc::c_char>(),
                buf.len(),
            )
        };
        if n < 0 {
            return Err(std::io::Error::last_os_error());
        }
        buf.truncate(n.cast_unsigned());
        Ok(std::path::PathBuf::from(std::ffi::OsString::from_vec(buf)))
    })
    .await
}

/// Set timestamps on a symlink `Handle`'s `O_PATH` fd, operating on the link
/// itself, via a raw `utimensat(fd, "", times, AT_EMPTY_PATH)`.
///
/// Raw libc is required here: nix's `utimensat` wrapper cannot pass
/// `AT_EMPTY_PATH`, and `futimens` on an `O_PATH` fd returns `EBADF`. The
/// `/proc/self/fd` form silently no-ops under `NOFOLLOW`, so it must not be used.
async fn symlink_utimes_fd(
    handle: &Handle,
    side: congestion::Side,
    atime: i64,
    atime_nsec: i64,
    mtime: i64,
    mtime_nsec: i64,
) -> std::io::Result<()> {
    let owned = handle.as_fd().try_clone_to_owned()?;
    run_metadata_probed_blocking(side, congestion::MetadataOp::Chmod, move || {
        let times: [libc::timespec; 2] = [
            libc::timespec {
                tv_sec: atime,
                tv_nsec: atime_nsec,
            },
            libc::timespec {
                tv_sec: mtime,
                tv_nsec: mtime_nsec,
            },
        ];
        // SAFETY: `owned` is a valid open fd for the duration of this call; the
        // pathname is the empty C string and `times` points to a 2-element array.
        let res = unsafe {
            libc::utimensat(
                owned.as_raw_fd(),
                c"".as_ptr(),
                times.as_ptr(),
                libc::AT_EMPTY_PATH,
            )
        };
        if res == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    })
    .await
}

/// Close a file descriptor explicitly and surface any kernel error.
///
/// Dropping an [`OwnedFd`] or [`std::fs::File`] silently ignores the return value of `close(2)`.
/// On NFS, Lustre, and FUSE filesystems, delayed writeback failures (`ENOSPC`, `EDQUOT`, `EIO`)
/// are frequently delivered only at `close(2)`.
///
/// On Linux, `close(2)` always releases the descriptor slot even when it returns an error
/// (including `EINTR`), so this function consumes `fd` and never retries.
pub(crate) fn close_fd(fd: OwnedFd) -> std::io::Result<()> {
    let raw = fd.into_raw_fd();
    // SAFETY: `raw` was uniquely owned by `fd`, which was consumed via `into_raw_fd`.
    // Linux `close(2)` always closes the descriptor even on error and must not be retried.
    if unsafe { libc::close(raw) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Failure returned by [`set_file_metadata_owned`].
///
/// Separates metadata failures (where the file's written bytes were still closed cleanly) from
/// `close(2)` failures (where delayed writeback may have lost data).
#[derive(Debug, thiserror::Error)]
pub enum FileFinalizeError {
    /// Applying owner, timestamps, ACL, or mode failed; closing the descriptor afterwards
    /// succeeded.
    #[error("failed setting file metadata")]
    Metadata(#[source] std::io::Error),
    /// Metadata succeeded, but closing the written descriptor failed (e.g. delayed writeback
    /// `ENOSPC`, `EDQUOT`, or `EIO` on NFS/FUSE), or the blocking worker failed to join before
    /// `close(2)` could be verified.
    #[error("failed closing file descriptor")]
    Close(#[source] std::io::Error),
    /// Both applying metadata and closing the written descriptor failed; the close error is
    /// primary because written data may not have been flushed to storage.
    #[error("failed closing file descriptor after metadata error ({metadata})")]
    MetadataAndClose {
        /// The metadata syscall error that preceded closing the descriptor.
        metadata: std::io::Error,
        /// The `close(2)` error returned while closing the descriptor.
        #[source]
        close: std::io::Error,
    },
}

impl FileFinalizeError {
    /// Whether the file descriptor closed cleanly so written bytes were committed to the
    /// filesystem (true only when metadata failed after a clean `close(2)`).
    #[must_use]
    pub fn bytes_committed(&self) -> bool {
        matches!(self, Self::Metadata(_))
    }

    #[cfg(test)]
    fn io_error(&self) -> &std::io::Error {
        match self {
            Self::Metadata(err) | Self::Close(err) => err,
            Self::MetadataAndClose { close, .. } => close,
        }
    }

    #[cfg(test)]
    fn kind(&self) -> std::io::ErrorKind {
        self.io_error().kind()
    }

    #[cfg(test)]
    fn raw_os_error(&self) -> Option<i32> {
        self.io_error().raw_os_error()
    }

    /// Convert into an [`anyhow::Error`] with path-specific context while keeping the primary
    /// [`std::io::Error`] as the error chain's root cause.
    #[must_use]
    pub fn into_context_error(self, dst_path: &Path) -> anyhow::Error {
        match self {
            Self::Metadata(err) => {
                anyhow::Error::new(err).context(format!("failed setting metadata on {dst_path:?}"))
            }
            Self::Close(err) => {
                anyhow::Error::new(err).context(format!("failed closing {dst_path:?}"))
            }
            Self::MetadataAndClose { metadata, close } => anyhow::Error::new(close).context(
                format!("failed closing {dst_path:?} after metadata error ({metadata})"),
            ),
        }
    }
}

fn close_on_metadata_error(owned: OwnedFd, metadata: std::io::Error) -> FileFinalizeError {
    match close_fd(owned) {
        Ok(()) => FileFinalizeError::Metadata(metadata),
        Err(close) => FileFinalizeError::MetadataAndClose { metadata, close },
    }
}

/// Apply file metadata (owner, timestamps, mode, ACL) while consuming and explicitly closing
/// the destination's writable descriptor via `close(2)`, in the chown → utimens → mode → close
/// order.
///
/// `fd` must be the destination file's own fd (typically the write fd returned by
/// [`Dir::create_file`]). The same descriptor moves through individually gated metadata
/// operations, without duplication or reopening, and is always closed explicitly via `close_fd` on
/// both success and error paths, returning [`FileFinalizeError`] to distinguish metadata-only
/// failures from `close(2)` failures. Each blocking output owns it until consumed or dropped,
/// including cancellation. Callers must finish pending writes and check their errors before
/// transferring the descriptor so later writes cannot overwrite the applied timestamps. Gating on
/// `settings.file`: chown only when uid or gid is requested, chmod always (the masked mode honors
/// `mode_mask`), timestamps only when requested, ACLs only when `settings.file.acl` is on — in
/// which case `acls` must carry what was read from the source, or the call fails rather than
/// guessing (see `acls_to_apply`).
///
/// # The widening invariant
///
/// > EXACTLY ONE step widens the destination from its owner-only create mode, and it is the LAST
/// > fallible metadata step here (followed only by the checked `close(2)`). Without a source
/// > access ACL that step is the `fchmod`; with one it is the `fsetxattr`, and the `fchmod` before
/// > it is narrowed to `(mode & 0o7000) | DST_FILE_CREATE_MODE` so that it cannot widen.
///
/// This is what makes [`DST_FILE_CREATE_MODE`] safe to use for every destination file: a failure
/// part-way through metadata application must not publish the final mode on a file the copy is
/// about to report as failed. The mode is also decided UNCONDITIONALLY here — this call is the
/// single place it happens, so no `--preserve` setting can leave a successfully copied file
/// owner-only.
///
/// An access ACL has to take that slot because applying one IS a mode-changing operation: the ACL's
/// `MASK` entry becomes the mode's group bits, so `fsetxattr` widens, and a `chmod` AFTER it would
/// re-derive `MASK` from the mode and destroy the ACL's fidelity. The two want the same slot, and
/// the resolution is verified kernel behavior: `fsetxattr` sets the rwx bits exactly (`USER_OBJ`,
/// `MASK`, `OTHER`) and PRESERVES setuid/setgid/sticky, so the preceding `fchmod` can carry the
/// special bits alone. Its result — special bits over an owner-only, non-executable mode — grants
/// nothing on its own, so a failing `fsetxattr` leaves a file no one else can reach.
///
/// Clearing an ACL, by contrast, is mode-neutral and can only narrow, so when the source has none
/// the removal is safe to run BEFORE the widening chmod (verified: a `0o600` file stays `0o600`
/// across `fremovexattr`).
///
/// A file whose copy fails anywhere before that widening step therefore stays owner-only —
/// deliberately. It is reported as an error, and its size/mtime then *normally* differ from the
/// source so a later run re-copies it. Two cases where they do not, leaving the file owner-only
/// until something else re-copies it: a failure at the widening step ITSELF, which comes after the
/// timestamps have been applied, so the destination matches its source on both size and mtime; and
/// the nanosecond concession in [`metadata_equal`], which skips that comparison when either side's
/// `mtime_nsec` is zero, so even a file that never reached `futimens` compares equal when its write
/// and the source's mtime land in the same whole second. See `docs/tocttou.md`.
///
/// [`metadata_equal`]: crate::filecmp::metadata_equal
///
/// # Errors
///
/// Returns [`FileFinalizeError::Metadata`] if applying owner, timestamps, ACL, or mode fails
/// (including `InvalidInput` when `settings.file.acl` is enabled without `acls`) and `close(2)`
/// succeeds; [`FileFinalizeError::Close`] if metadata succeeds but `close(2)` or the blocking
/// worker fails; or [`FileFinalizeError::MetadataAndClose`] if both fail.
pub async fn set_file_metadata_owned<Meta: crate::preserve::Metadata>(
    settings: &crate::preserve::Settings,
    meta: &Meta,
    acls: Option<&Acls>,
    fd: OwnedFd,
    side: congestion::Side,
) -> Result<(), FileFinalizeError> {
    let ut = &settings.file.user_and_time;
    let fd = if (ut.uid || ut.gid) && ut.time && !settings.file.acl {
        fchown_and_futimens_owned(
            fd,
            side,
            ut.uid.then(|| meta.uid()),
            ut.gid.then(|| meta.gid()),
            [
                TimeSpec::new(meta.atime(), meta.atime_nsec()),
                TimeSpec::new(meta.mtime(), meta.mtime_nsec()),
            ],
        )
        .await?
    } else {
        let fd = if ut.uid || ut.gid {
            let uid = ut.uid.then(|| meta.uid());
            let gid = ut.gid.then(|| meta.gid());
            fchown_owned(fd, side, uid, gid).await?
        } else {
            fd
        };
        if ut.time {
            futimens_owned(
                fd,
                side,
                meta.atime(),
                meta.atime_nsec(),
                meta.mtime(),
                meta.mtime_nsec(),
            )
            .await?
        } else {
            fd
        }
    };
    let acls = match acls_to_apply(settings.file.acl, acls) {
        Ok(acls) => acls,
        Err(meta_err) => {
            return run_fd_admitted_blocking_result(FileFinalizeError::Close, move || {
                Err(close_on_metadata_error(fd, meta_err))
            })
            .await;
        }
    };
    let mode = crate::preserve::masked_mode(settings.file.mode_mask, meta);
    if let Some(acls) = acls.filter(|acls| acls.access.is_some()) {
        // the ACL is the widening step; this chmod carries only the special bits
        let fd = fchmod_owned(fd, side, (mode & 0o7000) | DST_FILE_CREATE_MODE).await?;
        let access = acls.access.clone();
        finish_owned(fd, side, move |fd| {
            apply_one_acl(fd.as_raw_fd(), ACL_ACCESS_XATTR, access.as_deref())
        })
        .await
    } else {
        // clearing an inherited ACL can only narrow, so it is safe before the widening chmod
        let fd = if let Some(acls) = acls {
            set_or_remove_acl_owned(fd, side, ACL_ACCESS_XATTR, acls.access.clone()).await?
        } else {
            fd
        };
        finish_owned(fd, side, move |fd| {
            fchmod(fd, Mode::from_bits_truncate(mode)).map_err(nix_to_io)
        })
        .await
    }
}

/// Run the last metadata call on an owned descriptor and explicitly check `close(2)` in the same
/// blocking job.
///
/// A close can wait for the filesystem: NFSv4 sends CLOSE and waits for the reply unless the client
/// holds a delegation, and other network filesystems close through a metadata server too. Handed
/// back to async code and dropped there, the descriptor would spend that wait on a runtime worker
/// thread, and with more files in flight than workers the runtime stands still while ready tasks
/// wait for a thread. Here the wait occupies the blocking thread that already holds the descriptor,
/// with no further hand-off. The descriptor is always closed via [`close_fd`] whether or not `last`
/// succeeds, any `close(2)` error is surfaced instead of swallowed, and the latency probe covers
/// the close.
async fn finish_owned(
    owned: OwnedFd,
    side: congestion::Side,
    last: impl FnOnce(BorrowedFd<'_>) -> std::io::Result<()> + Send + 'static,
) -> Result<(), FileFinalizeError> {
    run_metadata_probed_blocking_result(
        side,
        congestion::MetadataOp::Chmod,
        FileFinalizeError::Close,
        move || match last(owned.as_fd()) {
            Ok(()) => close_fd(owned).map_err(FileFinalizeError::Close),
            Err(err) => Err(close_on_metadata_error(owned, err)),
        },
    )
    .await
}

/// Apply directory metadata (owner, mode, ACLs, timestamps) to an open [`Dir`] fd,
/// following the chown → mode → utimens ordering. Gates on `settings.dir` and
/// uses the directory's own congestion side.
///
/// The mode step is the same two-branch shape as [`set_file_metadata_owned`] — see the widening
/// invariant there — with [`DST_DIR_CREATE_MODE`] as the create mode. It stays in the directory
/// applier's existing chmod slot rather than moving to the end: `futimens` is last for a directory
/// because a directory's mtime is bumped by every child created in it, and unlike a file's mode a
/// directory's is applied post-order, once its children exist. The DEFAULT ACL rides along with the
/// access one; being mode-neutral, it constrains nothing.
///
/// # One asymmetry a directory has and a file does not
///
/// A destination file is always freshly created, so the ACL branch's narrowed `fchmod` only ever
/// holds it at the mode it already had. A destination DIRECTORY may be REUSED — an existing `dst/`
/// that rcp is copying into — and there that same `fchmod` actively NARROWS it, to `0o700` plus its
/// special bits, for the moment between the chmod and the `fsetxattr`. If the `fsetxattr` then
/// fails, the copy is reported failed and a long-lived directory is left at `0o700`, which is not
/// the mode it started at.
///
/// That is fail-closed, and deliberately so: the alternative is publishing the source's mode on a
/// directory whose ACL never landed, which is the wider outcome. But it means an operator whose
/// destination directory comes back owner-only after a failed `d:acl` copy is looking at this step,
/// not at a bug. Branch 2 has no such window — it only ever chmods once, to the final mode.
///
/// # Errors
///
/// Returns an I/O error if any `fchown`, `fchmod`, ACL xattr, or `futimens` step fails, or
/// `InvalidInput` if `settings.dir.acl` is enabled without `acls`.
pub async fn set_dir_metadata_fd<Meta: crate::preserve::Metadata>(
    settings: &crate::preserve::Settings,
    meta: &Meta,
    acls: Option<&Acls>,
    dir: &Dir,
) -> std::io::Result<()> {
    set_dir_metadata_fd_inner(settings, meta, acls, dir, true).await
}

/// The body of [`set_dir_metadata_fd`], parameterized over whether the DEFAULT ACL is applied
/// here. `apply_default` is `false` for exactly one caller — [`set_reused_dir_metadata_fd`]'s
/// locked path, which owns the default ACL through the lockdown guard: that write must serialize
/// against the guard's rollback, and an unguarded write from here is precisely the detached-write
/// hazard the guard closes (see `DefaultAclGuard`). Everything else — including the access ACL's
/// claim on the widening slot — is identical in both modes.
async fn set_dir_metadata_fd_inner<Meta: crate::preserve::Metadata>(
    settings: &crate::preserve::Settings,
    meta: &Meta,
    acls: Option<&Acls>,
    dir: &Dir,
    apply_default: bool,
) -> std::io::Result<()> {
    let side = dir.side();
    let fd = dir.fd.as_fd();
    let ut = &settings.dir.user_and_time;
    if ut.uid || ut.gid {
        let uid = ut.uid.then(|| meta.uid());
        let gid = ut.gid.then(|| meta.gid());
        fchown_fd(fd, side, uid, gid).await?;
    }
    let acls = acls_to_apply(settings.dir.acl, acls)?;
    let mode = crate::preserve::masked_mode(settings.dir.mode_mask, meta);
    if let Some(acls) = acls.filter(|acls| acls.access.is_some()) {
        // the ACL is the widening step; this chmod carries only the special bits
        fchmod_fd(fd, side, (mode & 0o7000) | DST_DIR_CREATE_MODE).await?;
        apply_acls_fd(fd, side, acls, apply_default).await?;
    } else {
        // no source access ACL, so the chmod is the widening step and stays last. Both applies that
        // can run here are safe before it: clearing an inherited ACL can only narrow, and SETTING a
        // default ACL is mode-neutral — it governs what children inherit, never this directory's
        // own mode (a source can have a default ACL and no access one).
        if let Some(acls) = acls {
            apply_acls_fd(fd, side, acls, apply_default).await?;
        }
        fchmod_fd(fd, side, mode).await?;
    }
    if ut.time {
        futimens_fd(
            fd,
            side,
            meta.atime(),
            meta.atime_nsec(),
            meta.mtime(),
            meta.mtime_nsec(),
        )
        .await?;
    }
    Ok(())
}

/// Apply directory metadata to a reused destination directory, unwinding any strict-mode lockdown.
///
/// Restores the original owner correctly and without a transient window in which a hostile prior
/// owner regains control under [`strict_operand_resolution`].
///
/// `lock` is what [`lockdown_reused_dir`] recorded, or `None` for a freshly created directory
/// (nothing to restore). When present, this restores ONLY the owner components that are NOT being
/// preserved to the source — leaving each preserved component as the copier for
/// [`set_dir_metadata_fd`] to set to the source owner. So the directory's transient owner is always
/// the copier (for a preserved uid) or the final owner (a non-preserved uid equals the original) —
/// NEVER a prior owner who will not own the final directory. This closes the brief re-grant window
/// that a plain "chown to the original, then chown the preserved components to source" sequence
/// would open for a preserving copy, and removes the "left owned by the original if the second chown
/// fails" case. The non-preserved gid write, when issued, targets the directory's unchanged gid — a
/// kernel-permitted set-to-current no-op, safe even for a non-root copier not in that group.
///
/// # Resolving the two ACLs
///
/// The ACCESS ACL keeps its usual applier semantics (set or cleared by the inner applier when
/// `d:acl` is on, untouched otherwise). The DEFAULT ACL of a LOCKED directory is different: it is
/// resolved HERE, first, through the lockdown guard, and the inner applier is told to leave it
/// alone (`set_dir_metadata_fd_inner(…, apply_default: false)`):
///
/// 1. `settings.dir.acl` on → the SOURCE's default ACL is installed. When the source has none
///    there is nothing to write: the lockdown already left the directory without one, which is the
///    correct end state. The copy is preserving ACLs, so what the destination carried before is
///    not what it should end with.
/// 2. otherwise → the directory's ORIGINAL default ACL is restored (nothing to do when there was
///    none). rcp was not asked to change this directory's ACLs; the lockdown removed it only so
///    children created during the copy could not inherit it, and failing to put it back would
///    permanently destroy an ACL the destination had before the copy. That makes a failure here an
///    ERROR, unlike the lockdown strip, where `EOPNOTSUPP` is tolerated (a filesystem that cannot
///    hold an ACL cannot have had one).
///
/// Both writes go through `ReusedDirLock::write_default_acl_guarded`, which serializes them
/// against the guard's `Drop` rollback: this future can be cancelled with the write already
/// detached on the blocking pool, and an unserialized write could land AFTER the rollback and
/// silently undo it (see `DefaultAclGuard`). The guard stays armed through every remaining
/// fallible step — INCLUDING the final re-stat verification and every cancellation point up to
/// the successful return — and is disarmed only immediately before `Ok(())`, so a failure or a
/// cancellation anywhere in between rolls the directory back to ITS OWN original default ACL —
/// including the case where that original is "none" and the rollback must REMOVE a source ACL
/// that was just installed.
///
/// The guarded write runs FIRST, unwinding the lockdown in the reverse of the order it was applied
/// (ACL removed last, so resolved first; then the owner; then the mode, via the chmod inside the
/// inner applier). Two things make that placement deliberate:
///
/// - **It runs while the copier still owns the directory**, before the owner is handed back. Only
///   an owner or a `CAP_FOWNER` copier may write these attributes.
/// - **It fails toward *unchanged*.** If a later step fails, the armed guard leaves the directory
///   holding (or rolled back to) the default ACL it had before the copy. Deferring it past the
///   chmod would instead fail toward *damaged* — a directory permanently stripped of an ACL it
///   owned before rcp touched it, which is the one outcome this function is required to treat as
///   an error rather than produce.
///
/// The guarded write is mode-neutral, so unlike the SOURCE-ACL applies in the inner applier it
/// does not compete with the finalize chmod for the widening slot: only a DEFAULT ACL ever goes
/// through it, and a default ACL never moves its own directory's mode. That is a consequence of
/// the lockdown narrowing to the default ACL alone (see [`lockdown_reused_dir`]) and is worth
/// stating, because it was not always true: while the lockdown also stripped the ACCESS ACL, the
/// restore had to precede the chmod or it would install the DESTINATION's original rwx bits over
/// the source's mode — the snapshot's `USER_OBJ`/`MASK`/`OTHER` agree with the directory's
/// original mode, not the source's — and the re-stat verify below would then reject the copy.
/// Anything that reintroduces an access-ACL restore here inherits that constraint.
///
/// # Errors
///
/// Returns an I/O error if restoring/applying the default ACL, ownership, mode, access ACL, or
/// timestamps fails, if `settings.dir.acl` is enabled without `acls`, or if the post-finalize
/// `fstat` verification detects that ownership or mode did not take effect.
#[expect(clippy::similar_names, reason = "POSIX uid/gid pairs")]
pub async fn set_reused_dir_metadata_fd<Meta: crate::preserve::Metadata>(
    settings: &crate::preserve::Settings,
    meta: &Meta,
    acls: Option<&Acls>,
    lock: Option<ReusedDirLock>,
    dir: &Dir,
) -> std::io::Result<()> {
    use crate::preserve::Metadata as _;
    use std::os::unix::fs::PermissionsExt as _;
    // A fresh / non-strict directory (lock == None) uses the shared best-effort applier UNVERIFIED —
    // verifying it would regress legitimate non-root `--preserve` copies (which the kernel silently
    // strips setgid from, best-effort). Only a strict-mode LOCKED reused directory (lock == Some)
    // gets the restore + final verify below.
    // NB: `ReusedDirLock` is an RAII guard, so it cannot be destructured by move — and must not be,
    // since dropping its parts separately is exactly the bug it exists to prevent. It stays whole
    // until it is deliberately disarmed below.
    let Some(lock) = lock else {
        return set_dir_metadata_fd(settings, meta, acls, dir).await;
    };
    let (orig_uid, orig_gid) = lock.restore_owner;
    // resolve the default ACL first, through the guard — see "Resolving the two ACLs" above for
    // the two cases, the serialization against the guard's rollback, and why a failure must leave
    // the guard armed (`Drop` then gets one synchronous rollback attempt rather than the bytes
    // dying with the error)
    let final_default = if settings.dir.acl {
        // fail closed exactly as the applier does when the call site carried no ACLs
        acls_to_apply(true, acls)?.and_then(|acls| acls.default.clone())
    } else {
        lock.original_default_acl()
    };
    if let Some(blob) = final_default {
        lock.write_default_acl_guarded(dir.side, blob).await?;
    }
    let ut = &settings.dir.user_and_time;
    {
        let uid = (!ut.uid).then_some(orig_uid);
        let gid = (!ut.gid).then_some(orig_gid);
        if uid.is_some() || gid.is_some() {
            fchown_fd(dir.fd.as_fd(), dir.side, uid, gid).await?;
        }
    }
    // the default ACL is excluded (`apply_default: false`): it was resolved through the guard
    // above, and only the guard's serialized writer may touch it while the lockdown is live
    set_dir_metadata_fd_inner(settings, meta, acls, dir, false).await?;
    // The guard stays ARMED through the verify below: a re-stat error, a verification failure, or
    // this future being cancelled at the `meta()` await all mean the copy of this directory FAILED,
    // and failure must leave the directory as it was — the armed guard's `Drop` rolls the default
    // ACL back to the destination's original (REMOVING a just-installed source ACL when the
    // original was "none") rather than leaving the directory half-converted to the source.
    // Disarming any earlier reopens exactly that window; see the disarm at the end.
    //
    // Re-stat and verify the finalize actually landed. A backend that reports chown/chmod success
    // without honoring it (e.g. CIFS without unix extensions) would otherwise leave a strict reused
    // directory silently owned by the copier or at the wrong mode. A lone dropped S_ISGID bit is a
    // WARNING, not a failure: it is narrower than the source, child safety was already ensured by the
    // INTERIM setgid held during the copy, and failing here would regress a legitimate non-root
    // `--preserve` of a setgid directory (the kernel strips setgid when the copier is not in the
    // group and lacks CAP_FSETID) — matching the best-effort behavior of a non-strict copy.
    //
    // `want_mode` stays `masked_mode` even when an access ACL was applied. The kernel derives the
    // source's rwx bits from its ACL, so these agree when source permissions stay stable during
    // capture. Metadata and ACL reads use the same held inode but are separately gated, not atomic;
    // concurrent changes during capture can still make this verification fail. The destination's
    // rwx bits come from the applied ACL (USER_OBJ/MASK/OTHER), and its special bits from chmod,
    // so both are checked against the captured mode without double-counting
    let want_uid = if ut.uid { meta.uid() } else { orig_uid };
    let want_gid = if ut.gid { meta.gid() } else { orig_gid };
    let want_mode = crate::preserve::masked_mode(settings.dir.mode_mask, meta);
    let got = dir.meta().await?;
    let got_mode = got.permissions().mode() & 0o7777;
    if got.uid() != want_uid || got.gid() != want_gid {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!(
                "reused-directory finalize could not be verified: the directory shows uid={} gid={} \
                 (expected uid={} gid={}); the filesystem may not honor chown/chmod",
                got.uid(),
                got.gid(),
                want_uid,
                want_gid,
            ),
        ));
    }
    if got_mode != want_mode {
        if want_mode & 0o2000 != 0 && want_mode & !0o2000 == got_mode {
            // the ONLY difference is a dropped setgid bit — warn, do not fail.
            tracing::warn!(
                "setgid not applied to reused directory (final mode {:#o} vs source {:#o}): the \
                 copier is not in the directory's group and lacks CAP_FSETID",
                got_mode,
                want_mode,
            );
        } else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "reused-directory finalize could not be verified: the directory shows \
                     mode={got_mode:#o} (expected {want_mode:#o}); the filesystem may not honor chmod",
                ),
            ));
        }
    }
    // Disarm only here, with the finalize verified and nothing fallible (or cancellable) left
    // before the successful return: every earlier exit — error or cancellation — leaves the guard
    // armed so its `Drop` restores the destination's original default ACL.
    lock.disarm();
    Ok(())
}

/// Apply symlink metadata (owner and timestamps only — never mode) to a symlink
/// [`Handle`], operating on the link itself via `AT_EMPTY_PATH`.
///
/// Symlinks have no meaningful permission bits, so there is no chmod step;
/// ordering is chown → utimens. Gates on `settings.symlink`.
///
/// # Errors
///
/// Returns an I/O error if `fchownat` or `utimensat` on the pinned symlink handle fails.
pub async fn set_symlink_metadata_fd<Meta: crate::preserve::Metadata>(
    settings: &crate::preserve::Settings,
    meta: &Meta,
    handle: &Handle,
    side: congestion::Side,
) -> std::io::Result<()> {
    let ut = &settings.symlink.user_and_time;
    if ut.uid || ut.gid {
        let uid = ut.uid.then(|| meta.uid());
        let gid = ut.gid.then(|| meta.gid());
        // chown the link itself: fchown_handle already operates inode-exact on the O_PATH handle
        // via AT_EMPTY_PATH | AT_SYMLINK_NOFOLLOW.
        fchown_handle(handle, side, uid, gid).await?;
    }
    if ut.time {
        symlink_utimes_fd(
            handle,
            side,
            meta.atime(),
            meta.atime_nsec(),
            meta.mtime(),
            meta.mtime_nsec(),
        )
        .await?;
    }
    Ok(())
}

// ── helpers ───────────────────────────────────────────────────────────────────

/// Internal entry point for work that inherits any live task-scoped admission.
///
/// # Errors
///
/// Propagates any I/O error returned by `f`, or returns an I/O error if the blocking worker fails
/// to join.
pub async fn run_fd_admitted_blocking<F, T>(f: F) -> std::io::Result<T>
where
    F: FnOnce() -> std::io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    run_fd_admitted_blocking_result(std::convert::identity, f).await
}

async fn run_fd_admitted_blocking_result<F, T, E>(
    map_join_err: impl FnOnce(std::io::Error) -> E,
    f: F,
) -> Result<T, E>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    // upgrade immediately before submission. if the ambient weak reference has expired (ordinary
    // directory recursion dropped its provisional guard), this remains an unadmitted directory
    // operation; an admitted outer leaf such as copy -> recursive rm stays represented.
    let blocking_admission = FD_ADMISSION
        .try_with(throttle::FdAdmission::blocking_lease)
        .ok();
    run_blocking_job_result(f, blocking_admission, map_join_err).await
}

/// Run fd-owning blocking work with an explicitly borrowed `OpenFile` admission guard.
///
/// The borrow ensures the guard is live when its blocking lease is acquired. No ambient admission
/// scope is needed. Unlimited admission remains a no-op, matching the guard's configured policy.
/// The strong lease lives in the blocking task's output, after `result`, so an abandoned returned
/// descriptor owner is dropped before the admission slot is released. This boundary adds no rate
/// or congestion gating.
///
/// Until the worker takes the shared job, dropping the waiter synchronously destroys its user work
/// before its lease. Once the worker takes it, the job is considered started and runs detached if
/// the waiter is cancelled.
///
/// # Errors
///
/// Propagates any I/O error returned by `f`, or returns an I/O error if the blocking worker fails
/// to join.
pub async fn run_fd_admitted_blocking_with<F, T>(
    admission: &throttle::OpenFileGuard,
    f: F,
) -> std::io::Result<T>
where
    F: FnOnce() -> std::io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    run_blocking_job_result(
        f,
        Some(admission.admission().blocking_lease()),
        std::convert::identity,
    )
    .await
}

async fn run_blocking_job_result<F, T, E>(
    work: F,
    admission: Option<throttle::BlockingFdAdmissionLease>,
    map_join_err: impl FnOnce(std::io::Error) -> E,
) -> Result<T, E>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    #[cfg(test)]
    crate::testutils::record_blocking_submission();
    blocking_job::run(work, admission)
        .await
        .map_err(|err| map_join_err(std::io::Error::other(err)))?
}

/// Owns one unclaimed continuation until the worker claims it or either owner cancels it.
struct PendingContinuation<C>(Option<Arc<std::sync::Mutex<Option<C>>>>);

impl<C> PendingContinuation<C> {
    fn claim(&mut self) -> Option<C> {
        let shared = self
            .0
            .take()
            .expect("continuation already claimed or cancelled");
        shared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    fn cancel(&mut self) {
        let Some(shared) = self.0.take() else {
            return;
        };
        let mut pending = shared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // keep the lock until captured descriptors close. A worker that observes cancellation
        // can then return without releasing its admission lease ahead of those descriptors.
        drop(pending.take());
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl<C> Drop for PendingContinuation<C> {
    fn drop(&mut self) {
        self.cancel();
    }
}

pin_project_lite::pin_project! {
    /// Cancels pending captures before the canonical waiter's queued-job lease can be released.
    struct ContinuationWaiter<F, C> {
        continuation: PendingContinuation<C>,
        #[pin]
        future: F,
    }

    impl<F, C> PinnedDrop for ContinuationWaiter<F, C> {
        fn drop(this: Pin<&mut Self>) {
            this.project().continuation.cancel();
        }
    }
}

impl<F, C> std::future::Future for ContinuationWaiter<F, C>
where
    F: std::future::Future,
{
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.project();
        let output = this.future.poll(cx);
        if output.is_ready() {
            // a completed worker has claimed or destroyed the continuation, including unwind
            this.continuation.disarm();
        }
        output
    }
}

async fn run_file_create_and_then<F, C, T>(
    side: congestion::Side,
    operation: F,
    continuation: C,
) -> std::io::Result<T>
where
    F: FnOnce() -> std::io::Result<std::fs::File> + Send + 'static,
    C: FnOnce(std::io::Result<std::fs::File>) -> T + Send + 'static,
    T: Send + 'static,
{
    let operation = prepare_metadata_operation(side, congestion::MetadataOp::OpenCreate, operation)
        .await
        .into_blocking();
    let pending = Arc::new(std::sync::Mutex::new(Some(continuation)));
    // the worker owns a second cancellation guard so a panic during creation destroys unclaimed
    // captures before the canonical job unwinds and releases its descriptor-admission lease.
    let mut worker_continuation = PendingContinuation(Some(Arc::clone(&pending)));
    let future = run_fd_admitted_blocking(move || {
        let created = operation();
        #[cfg(test)]
        let _visit = created
            .as_ref()
            .ok()
            .and_then(|file| tests::gate_file_stage(file.as_raw_fd(), "before-continuation"));
        // the operation's probe, permit, and execution timing have all finished before this claim
        Ok(worker_continuation
            .claim()
            .map(|continuation| continuation(created)))
    });
    ContinuationWaiter {
        continuation: PendingContinuation(Some(pending)),
        future,
    }
    .await
    .map(|output| output.expect("continuation disappeared while its waiter was alive"))
}

/// Blocking helper shared by [`Dir::open_file_read`] and [`Dir::open_file_read_and_then`].
fn open_file_read_blocking(
    dir: BorrowedFd<'_>,
    name: &OsStr,
) -> std::io::Result<(std::fs::File, FileMeta)> {
    let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let fd = openat(dir, name.as_bytes(), flags, Mode::empty()).map_err(nix_to_io)?;
    // fstat the open fd to confirm the entry is a regular file; this is the
    // safety check — O_NOFOLLOW does not catch FIFOs or other special files.
    let st = fstat(&fd).map_err(nix_to_io)?;
    if kind_from_stat(&st) != EntryKind::File {
        // fd is dropped here, closing it
        return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
    }
    let meta = FileMeta::from_stat(&st);
    let file = std::fs::File::from(fd);
    Ok((file, meta))
}

/// Run a metadata-probed blocking operation and, when it succeeds, immediately run `continuation`
/// on the same blocking thread after the metadata latency probe and operation permit complete.
///
/// Keeps metadata congestion statistics scoped strictly to `op` while avoiding a second
/// blocking-pool hop for immediate fd-local follow-up work (such as sparse-extent probing).
/// If the waiter is cancelled before `continuation` is claimed, `continuation` is dropped
/// immediately on cancellation and any value produced by `operation` is dropped on the blocking
/// thread while descriptor admission is still held.
///
/// # Errors
///
/// Propagates any I/O error returned by `operation` or `continuation`, or returns an I/O error if
/// the blocking worker fails to join.
///
/// # Panics
///
/// Panics only if the internal waiter/worker continuation-claim invariant is violated
/// (unreachable).
pub async fn run_metadata_probed_blocking_and_then<F, T, C, U>(
    side: congestion::Side,
    op: congestion::MetadataOp,
    operation: F,
    continuation: C,
) -> std::io::Result<U>
where
    F: FnOnce() -> std::io::Result<T> + Send + 'static,
    T: Send + 'static,
    C: FnOnce(T) -> std::io::Result<U> + Send + 'static,
    U: Send + 'static,
{
    let operation = prepare_metadata_operation(side, op, operation)
        .await
        .into_blocking();
    let pending = Arc::new(std::sync::Mutex::new(Some(continuation)));
    let mut worker_continuation = PendingContinuation(Some(Arc::clone(&pending)));
    let future = run_fd_admitted_blocking(move || {
        let value = operation()?;
        // the operation's probe, permit, and execution timing have all finished before this claim
        match worker_continuation.claim() {
            Some(continuation) => continuation(value).map(Some),
            None => Ok(None),
        }
    });
    ContinuationWaiter {
        continuation: PendingContinuation(Some(pending)),
        future,
    }
    .await
    .map(|output| output.expect("continuation disappeared while its waiter was alive"))
}

/// Run a blocking metadata syscall closure on the blocking pool, gated by the
/// congestion controller for the given side and operation kind.
///
/// Each per-entry `openat`/`fstatat` is rate-gated, counted against the cwnd permit, and feeds the
/// latency probe — the same per-metadata-syscall gating shape used throughout this crate. The cwnd
/// guard and probe move into the blocking closure because cancelling the async waiter cannot stop
/// a syscall that has started; releasing either in the waiter would undercount the actual in-flight
/// work and its latency.
///
/// # Errors
///
/// Propagates any I/O error returned by `f`, or returns an I/O error if the blocking worker fails
/// to join.
pub async fn run_metadata_probed_blocking<F, T>(
    side: congestion::Side,
    op: congestion::MetadataOp,
    f: F,
) -> std::io::Result<T>
where
    F: FnOnce() -> std::io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    run_metadata_probed_blocking_result(side, op, std::convert::identity, f).await
}

async fn run_metadata_probed_blocking_result<F, T, E>(
    side: congestion::Side,
    op: congestion::MetadataOp,
    map_join_err: impl FnOnce(std::io::Error) -> E,
    f: F,
) -> Result<T, E>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    let operation = prepare_metadata_operation_result(side, op, f).await;
    run_fd_admitted_blocking_result(map_join_err, operation.into_blocking()).await
}

/// Caller-owned attribution for metadata scopes, including work continued on another thread.
#[derive(Clone)]
struct MetadataOperationTiming {
    side: congestion::Side,
    op: congestion::MetadataOp,
    dispatch: Option<tracing::Dispatch>,
}

impl MetadataOperationTiming {
    fn capture(side: congestion::Side, op: congestion::MetadataOp) -> Self {
        Self {
            side,
            op,
            dispatch: tracing::enabled!(target: "rcp::timing", tracing::Level::TRACE)
                .then(|| tracing::dispatcher::get_default(Clone::clone)),
        }
    }

    fn scope(&self, phase: MetadataTimingPhase) -> Option<crate::timing::Scope> {
        self.dispatch.as_ref().map(|dispatch| {
            tracing::dispatcher::with_default(dispatch, || {
                metadata_timing_scope(self.side, self.op, phase)
            })
        })
    }
}

/// One admitted syscall whose owned descriptors precede its operation guards on destruction.
struct PreparedMetadataOperation<F> {
    work: F,
    probe: congestion::Probe,
    ops_permit: throttle::OpsInFlightGuard,
    timing: MetadataOperationTiming,
}

impl<F> PreparedMetadataOperation<F> {
    fn run<T, E>(self) -> Result<T, E>
    where
        F: FnOnce() -> Result<T, E>,
    {
        let Self {
            work,
            probe,
            ops_permit,
            timing,
        } = self;
        let execution = timing.scope(MetadataTimingPhase::Execute);
        let result = work();
        match &result {
            Ok(_) => probe.complete_ok(0),
            Err(_) => probe.discard(),
        }
        // the operation permit measures syscall concurrency, while the canonical blocking job
        // retains descriptor admission until any abandoned fd-bearing result has been destroyed.
        drop(ops_permit);
        if let Some(execution) = execution {
            execution.finish();
        }
        result
    }

    fn into_blocking<T, E>(self) -> impl FnOnce() -> Result<T, E> + Send + 'static
    where
        F: FnOnce() -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        // create this before submission. Inline continuations call run directly and have no
        // worker queue scope; cancellation of a queued job interrupts this scope on drop.
        let queue = self.timing.scope(MetadataTimingPhase::Queue);
        move || {
            if let Some(queue) = queue {
                queue.finish();
            }
            self.run()
        }
    }
}

async fn prepare_metadata_operation<F, T>(
    side: congestion::Side,
    op: congestion::MetadataOp,
    f: F,
) -> PreparedMetadataOperation<F>
where
    F: FnOnce() -> std::io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    prepare_metadata_operation_result(side, op, f).await
}

async fn prepare_metadata_operation_result<F, T, E>(
    side: congestion::Side,
    op: congestion::MetadataOp,
    f: F,
) -> PreparedMetadataOperation<F>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    prepare_metadata_operation_with_timing(MetadataOperationTiming::capture(side, op), f).await
}

async fn prepare_metadata_operation_with_timing<F, T, E>(
    timing: MetadataOperationTiming,
    f: F,
) -> PreparedMetadataOperation<F>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    let rate = timing.scope(MetadataTimingPhase::Rate);
    throttle::get_ops_token().await;
    if let Some(rate) = rate {
        rate.finish();
    }
    admit_metadata_operation(timing, f).await
}

/// Variant of [`run_metadata_probed_blocking`] for a caller that already consumed the static
/// operations-rate token before spawning its task.
///
/// # Errors
///
/// Propagates any I/O error returned by `f`, or returns an I/O error if the blocking worker fails
/// to join.
pub async fn run_metadata_probed_blocking_no_rate<F, T>(
    side: congestion::Side,
    op: congestion::MetadataOp,
    f: F,
) -> std::io::Result<T>
where
    F: FnOnce() -> std::io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    let operation = prepare_metadata_operation_no_rate(side, op, f).await;
    run_fd_admitted_blocking(operation.into_blocking()).await
}

async fn prepare_metadata_operation_no_rate<F, T>(
    side: congestion::Side,
    op: congestion::MetadataOp,
    f: F,
) -> PreparedMetadataOperation<F>
where
    F: FnOnce() -> std::io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    admit_metadata_operation(MetadataOperationTiming::capture(side, op), f).await
}

async fn admit_metadata_operation<F, T, E>(
    timing: MetadataOperationTiming,
    f: F,
) -> PreparedMetadataOperation<F>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    let admission = timing.scope(MetadataTimingPhase::Admission);
    let ops_permit =
        throttle::ops_in_flight_permit(crate::walk::meta_resource(timing.side, timing.op)).await;
    if let Some(admission) = admission {
        admission.finish();
    }
    let probe = congestion::Probe::start_metadata(timing.side, timing.op);
    PreparedMetadataOperation {
        work: f,
        probe,
        ops_permit,
        timing,
    }
}

/// Convert a `nix::errno::Errno` to `std::io::Error`.
fn nix_to_io(e: nix::errno::Errno) -> std::io::Error {
    std::io::Error::from_raw_os_error(e as i32)
}

/// Return `true` when `name` is a single non-empty path component (no `/`,
/// not `.` or `..`).
fn is_single_component(name: &OsStr) -> bool {
    if name.is_empty() || name == "." || name == ".." {
        return false;
    }
    !name.as_bytes().contains(&b'/')
}

// ── tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::resource_tests::cursor_stream;
    use super::*;
    use crate::preserve::Metadata;
    use crate::testutils;
    use std::io::Read;

    fn read_directory_record(name: &[u8], dtype: libc::c_uchar) -> (DirectoryEntry, usize) {
        let name_offset = std::mem::offset_of!(libc::dirent, d_name);
        let words = (name_offset + name.len() + 1).div_ceil(std::mem::size_of::<u64>());
        let mut storage = vec![0_u64; words].into_boxed_slice();
        let allocation_len = std::mem::size_of_val(storage.as_ref());
        const { assert!(std::mem::align_of::<u64>() >= std::mem::align_of::<libc::dirent>()) };
        let raw = storage.as_mut_ptr().cast::<libc::dirent>();
        // SAFETY: aligned, zeroed storage covers `d_type` without borrowing the nominal struct.
        unsafe { (*raw).d_type = dtype };
        // SAFETY: aligned, zeroed storage covers `d_name` through its trailing NUL without
        // borrowing the nominal struct or fixed-size name array.
        let dst_name = unsafe { (&raw mut (*raw).d_name).cast::<u8>() };
        // SAFETY: `storage` has space for `name.len() + 1` bytes at `d_name` and does not overlap `name`.
        unsafe { std::ptr::copy_nonoverlapping(name.as_ptr(), dst_name, name.len()) };
        // SAFETY: `raw` is non-null, aligned for `libc::dirent`, has initialized `d_type`, and has
        // a NUL-terminated `d_name` inside the live `storage` allocation.
        let entry = unsafe { directory_entry_from_raw(raw) };
        // storage drops before the caller inspects the owned name
        (entry, allocation_len)
    }

    #[test]
    fn raw_directory_entry_accepts_short_records() {
        let (entry, allocation_len) = read_directory_record(b"f\xff", libc::DT_REG);
        assert!(allocation_len < std::mem::size_of::<libc::dirent>());
        assert_eq!(entry.name.as_bytes(), b"f\xff");
        assert_eq!(entry.kind_hint, Some(EntryKind::File));
    }

    #[test]
    fn raw_directory_entry_accepts_names_beyond_declared_array() {
        let mut name = vec![b'x'; 300];
        name[7] = 0xff;
        let (entry, allocation_len) = read_directory_record(&name, libc::DT_DIR);
        assert!(allocation_len > std::mem::size_of::<libc::dirent>());
        assert_eq!(entry.name.as_bytes(), name);
        assert_eq!(entry.kind_hint, Some(EntryKind::Dir));
    }

    #[test]
    fn failed_stream_construction_closes_the_owned_fd() -> anyhow::Result<()> {
        let root_path = tempfile::tempdir()?;
        let file_path = root_path.path().join("regular-file");
        std::fs::write(&file_path, b"x")?;
        let fd: OwnedFd = std::fs::File::open(file_path)?.into();
        let raw_fd = fd.as_raw_fd();
        let error = OwnedDirectoryStream::from_fd(fd, None).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ENOTDIR));
        // SAFETY: probing whether `raw_fd` was closed; `fcntl(F_GETFD)` safely returns `-1`/`EBADF` for closed fds.
        let flags = unsafe { libc::fcntl(raw_fd, libc::F_GETFD) };
        assert_eq!(flags, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EBADF)
        );
        Ok(())
    }

    #[test]
    fn cursor_refreshes_after_waiting_for_the_blocking_pool() -> anyhow::Result<()> {
        static PROGRESS: std::sync::LazyLock<crate::progress::Progress> =
            std::sync::LazyLock::new(crate::progress::Progress::new);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?
            .block_on(async {
                let tmp = tempfile::tempdir()?;
                crate::filegen::write_file(&PROGRESS, tmp.path().join("entry"), 1, 1, 0)
                    .await
                    .map_err(|error| error.source)?;
                let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
                for dereference in [false, true] {
                    let mut cursor = if dereference {
                        DirectoryCursor::open_following_symlinks(
                            tmp.path(),
                            congestion::Side::Source,
                            Arc::new(()),
                        )
                        .await?
                    } else {
                        root.entries().await?
                    };
                    let stream = cursor_stream(&cursor);
                    let fd = stream.as_fd().try_clone_to_owned()?;
                    // a nonseekable stream cannot model an advanced position that must rewind
                    match nix::unistd::lseek(&fd, 0, nix::unistd::Whence::SeekCur) {
                        Err(nix::errno::Errno::ESPIPE) => continue,
                        result => {
                            result?;
                        }
                    }
                    let mut blocker = crate::testutils::BlockingWorker::spawn();
                    blocker.wait_started().await?;
                    let limit = NonZeroUsize::new(1).unwrap();
                    let mut read = Box::pin(cursor.next_batch(limit));
                    assert!(futures::poll!(read.as_mut()).is_pending());
                    // advance the shared kernel position while the read is queued, without
                    // filling this cursor's libc buffer or rewinding the duplicate on drop
                    assert_eq!(stream_names(fd.try_clone()?)?, ["entry"]);
                    assert_ne!(nix::unistd::lseek(&fd, 0, nix::unistd::Whence::SeekCur)?, 0);
                    blocker.finish().await?;
                    let batch = read.await?;
                    assert_eq!(batch.len(), 1, "dereference={dereference}");
                    assert_eq!(batch[0].name, "entry");
                    assert!(cursor.next_batch(limit).await?.is_empty());
                }
                anyhow::Ok(())
            })
    }

    #[tokio::test]
    async fn cursor_sees_replacement_before_first_batch() -> anyhow::Result<()> {
        static PROGRESS: std::sync::LazyLock<crate::progress::Progress> =
            std::sync::LazyLock::new(crate::progress::Progress::new);
        let tmp = tempfile::tempdir()?;
        let source = tmp.path().join("source");
        std::fs::create_dir(&source)?;
        let entry = source.join("entry");
        crate::filegen::write_file(&PROGRESS, entry.clone(), 1, 1, 0)
            .await
            .map_err(|error| error.source)?;
        let root = Dir::open_root_dir(&source, false, congestion::Side::Source).await?;
        for dereference in [false, true] {
            let mut cursor = if dereference {
                DirectoryCursor::open_following_symlinks(
                    &source,
                    congestion::Side::Source,
                    Arc::new(()),
                )
                .await?
            } else {
                root.entries().await?
            };
            cursor.read_acls(congestion::Side::Source).await?;
            let replacement = tmp.path().join("replacement");
            crate::filegen::write_file(&PROGRESS, replacement.clone(), 2, 2, 0)
                .await
                .map_err(|error| error.source)?;
            std::fs::rename(replacement, &entry)?;
            let batch = cursor.next_batch(NonZeroUsize::new(64).unwrap()).await?;
            assert_eq!(batch.len(), 1, "dereference={dereference}");
            assert_eq!(batch[0].name, "entry");
        }
        Ok(())
    }

    #[tokio::test]
    async fn cursor_reads_nonseekable_stream_without_reopening_or_restarting() -> anyhow::Result<()>
    {
        static PROGRESS: std::sync::LazyLock<crate::progress::Progress> =
            std::sync::LazyLock::new(crate::progress::Progress::new);
        let tmp = tempfile::tempdir()?;
        for name in ["first", "second"] {
            crate::filegen::write_file(&PROGRESS, tmp.path().join(name), 1, 1, 0)
                .await
                .map_err(|error| error.source)?;
        }
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        let mut cursor = root.entries().await?;
        let held_fd = cursor_stream(&cursor).as_raw_fd();
        let limit = NonZeroUsize::new(1).unwrap();
        let first = cursor
            .next_batch_with_seek(limit, move |fd| {
                assert_eq!(fd.as_raw_fd(), held_fd);
                Err(nix::errno::Errno::ESPIPE)
            })
            .await?;
        assert_eq!(cursor_stream(&cursor).as_raw_fd(), held_fd);
        let second = cursor
            .next_batch_with_seek(limit, |_| panic!("continuing a cursor must not seek again"))
            .await?;
        let mut names: Vec<_> = first
            .into_iter()
            .chain(second)
            .map(|entry| entry.name)
            .collect();
        names.sort();
        assert_eq!(names, ["first", "second"]);
        assert!(
            cursor
                .next_batch_with_seek(limit, |_| {
                    panic!("reaching EOF must not restart the cursor")
                })
                .await?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn cursor_seek_failure_releases_credit_and_prevents_restart() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let credit = Arc::new(());
        let remaining = Arc::downgrade(&credit);
        let mut cursor =
            DirectoryCursor::open_following_symlinks(tmp.path(), congestion::Side::Source, credit)
                .await?;
        let limit = NonZeroUsize::new(1).unwrap();
        assert_eq!(
            cursor
                .next_batch_with_seek(limit, |_| Err(nix::errno::Errno::EIO))
                .await
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EIO)
        );
        assert!(
            remaining.upgrade().is_none(),
            "failed seek retained descriptor credit"
        );
        assert!(
            cursor.next_batch(limit).await.is_err(),
            "failed cursor restarted"
        );
        Ok(())
    }

    #[tokio::test]
    async fn cursor_eof_never_reads_again_after_empty_short_or_full_batches() -> anyhow::Result<()>
    {
        for (count, limit, sizes) in [
            (0, 3, vec![0]),
            (1, 3, vec![1]),
            (3, 3, vec![3, 0]),
            (4, 3, vec![3, 1]),
            (6, 3, vec![3, 3, 0]),
            (7, 3, vec![3, 3, 1]),
            (150, 64, vec![64, 64, 22]),
        ] {
            let tmp = tempfile::tempdir()?;
            let expected: Vec<_> = (0..count)
                .map(|index| std::ffi::OsString::from(format!("file-{index:03}")))
                .collect();
            for name in &expected {
                crate::filegen::write_file(crate::get_progress(), tmp.path().join(name), 1, 1, 0)
                    .await
                    .map_err(|error| error.source)?;
            }
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
            let mut cursor = root.entries().await?;
            let limit = NonZeroUsize::new(limit).unwrap();
            let mut names = Vec::new();
            for size in sizes {
                let batch = cursor.next_batch(limit).await?;
                assert_eq!(batch.len(), size, "entry count={count}");
                names.extend(batch.into_iter().map(|entry| entry.name));
            }
            names.sort();
            assert_eq!(names, expected);
            cursor.read_hook = Some(Box::new(|_, _| {
                Err(std::io::Error::other(
                    "an EOF cursor issued another directory read",
                ))
            }));
            let submissions = testutils::BlockingSubmissions::start();
            for _ in 0..3 {
                assert!(cursor.next_batch(limit).await?.is_empty());
            }
            assert_eq!(submissions.count(), 0, "entry count={count}, limit={limit}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn cursor_eof_releases_its_descriptor_and_credit_before_returning_the_batch()
    -> anyhow::Result<()> {
        for (count, sizes) in [(0, vec![0]), (1, vec![1]), (3, vec![3, 0]), (4, vec![3, 1])] {
            let tmp = tempfile::tempdir()?;
            for index in 0..count {
                crate::filegen::write_file(
                    crate::get_progress(),
                    tmp.path().join(format!("file-{index}")),
                    1,
                    1,
                    0,
                )
                .await
                .map_err(|error| error.source)?;
            }
            let credit = Arc::new(());
            let remaining = Arc::downgrade(&credit);
            let mut cursor = DirectoryCursor::open_following_symlinks(
                tmp.path(),
                congestion::Side::Source,
                credit,
            )
            .await?;
            let identity = testutils::FdIdentityProbe::capture(cursor_stream(&cursor).as_raw_fd())?;
            let limit = NonZeroUsize::new(3).unwrap();
            for size in sizes {
                let batch = cursor.next_batch(limit).await?;
                assert_eq!(batch.len(), size, "entry count={count}");
                let eof = size < 3;
                assert_eq!(
                    identity.original_is_closed()?,
                    eof,
                    "entry count={count}, batch={size}"
                );
                assert_eq!(
                    remaining.upgrade().is_none(),
                    eof,
                    "entry count={count}, batch={size}"
                );
            }
            let submissions = testutils::BlockingSubmissions::start();
            assert!(cursor.read_acls(congestion::Side::Source).await.is_err());
            assert!(cursor.next_batch(limit).await?.is_empty());
            assert_eq!(
                submissions.count(),
                0,
                "an exhausted cursor reopened its directory"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn cursor_partial_read_does_not_hide_a_later_acl_failure() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        crate::filegen::write_file(crate::get_progress(), tmp.path().join("entry"), 1, 1, 0)
            .await
            .map_err(|error| error.source)?;
        let credit = Arc::new(());
        let remaining = Arc::downgrade(&credit);
        let mut cursor =
            DirectoryCursor::open_following_symlinks(tmp.path(), congestion::Side::Source, credit)
                .await?;
        let identity = testutils::FdIdentityProbe::capture(cursor_stream(&cursor).as_raw_fd())?;
        let limit = NonZeroUsize::new(1).unwrap();
        assert_eq!(cursor.next_batch(limit).await?.len(), 1);
        let _failure = testutils::BlockingPathGate::fail_once(tmp.path(), libc::EIO);
        assert_eq!(
            cursor
                .read_acls(congestion::Side::Source)
                .await
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EIO)
        );
        assert!(identity.original_is_closed()?);
        assert!(remaining.upgrade().is_none());
        assert!(
            cursor.next_batch(limit).await.is_err(),
            "failed cursor became successful EOF"
        );
        Ok(())
    }

    #[tokio::test]
    async fn cursor_partial_read_does_not_hide_a_cancelled_acl_read() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        crate::filegen::write_file(crate::get_progress(), tmp.path().join("entry"), 1, 1, 0)
            .await
            .map_err(|error| error.source)?;
        let credits = Arc::new(tokio::sync::Semaphore::new(1));
        let credit = Arc::new(credits.clone().acquire_owned().await?);
        let mut cursor =
            DirectoryCursor::open_following_symlinks(tmp.path(), congestion::Side::Source, credit)
                .await?;
        let identity = testutils::FdIdentityProbe::capture(cursor_stream(&cursor).as_raw_fd())?;
        let limit = NonZeroUsize::new(1).unwrap();
        assert_eq!(cursor.next_batch(limit).await?.len(), 1);
        let mut gate = testutils::BlockingPathGate::install(tmp.path());
        let mut read = Box::pin(cursor.read_acls(congestion::Side::Source));
        assert!(futures::poll!(read.as_mut()).is_pending());
        tokio::time::timeout(std::time::Duration::from_secs(20), gate.wait_started()).await??;
        drop(read);
        let descriptor_retained = !identity.original_is_closed()?;
        let credit_retained = credits.available_permits() == 0;
        let result = cursor.next_batch(limit).await;
        gate.release_all();
        let returned =
            tokio::time::timeout(std::time::Duration::from_secs(20), credits.acquire()).await??;
        assert!(descriptor_retained, "started ACL read lost its descriptor");
        assert!(credit_retained, "started ACL read lost its credit");
        assert!(result.is_err(), "cancelled cursor became successful EOF");
        assert!(identity.original_is_closed()?);
        drop(returned);
        Ok(())
    }

    #[tokio::test]
    async fn cursor_handles_empty_and_non_utf8_names() -> anyhow::Result<()> {
        use std::os::unix::ffi::OsStringExt;

        let root_path = testutils::create_temp_dir().await?;
        let root = Dir::open_root_dir(&root_path, false, congestion::Side::Source).await?;
        let mut empty = root.entries().await?;
        assert!(
            empty
                .next_batch(NonZeroUsize::new(1).unwrap())
                .await?
                .is_empty()
        );

        let name = std::ffi::OsString::from_vec(vec![b'n', 0xff]);
        tokio::fs::write(root_path.join(&name), b"x").await?;
        let mut cursor = root.entries().await?;
        let batch = cursor.next_batch(NonZeroUsize::new(1).unwrap()).await?;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].name, name);
        assert_eq!(batch[0].kind_hint, Some(EntryKind::File));
        assert!(
            cursor
                .next_batch(NonZeroUsize::new(1).unwrap())
                .await?
                .is_empty()
        );
        Ok(())
    }

    struct RestoreDirectoryAccess<'a>(&'a Dir);

    impl Drop for RestoreDirectoryAccess<'_> {
        fn drop(&mut self) {
            // allow fixture cleanup even after an assertion fails or its path was renamed
            let _ = fchmod(self.0.fd.as_fd(), Mode::from_bits_truncate(0o700));
        }
    }

    fn directory_search_permission_is_enforced(dir: &Dir) -> anyhow::Result<bool> {
        match openat(
            dir.fd.as_fd(),
            c".",
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        ) {
            Err(nix::errno::Errno::EACCES) => Ok(true),
            Err(error) => Err(error.into()),
            Ok(_) => {
                eprintln!("skipping: capability overrides bypass directory search permission");
                Ok(false)
            }
        }
    }

    #[tokio::test]
    async fn reopen_fails_when_read_permission_is_revoked() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        let _restore = RestoreDirectoryAccess(&root);
        fchmod(root.fd.as_fd(), Mode::empty())?;
        if !directory_search_permission_is_enforced(&root)? {
            return Ok(());
        }
        let error = root
            .entries()
            .await
            .expect_err("unreadable directory reopened");
        assert_eq!(error.raw_os_error(), Some(libc::EACCES));
        let error = root
            .fd
            .listing_fd_with_seek(|_| Err(nix::errno::Errno::ESPIPE))
            .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EACCES));
        Ok(())
    }

    #[tokio::test]
    async fn reopen_distinguishes_unusable_proc_from_operational_failures() -> anyhow::Result<()> {
        use nix::errno::Errno;

        let tmp = tempfile::tempdir()?;
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        let _restore = RestoreDirectoryAccess(&root);
        fchmod(root.fd.as_fd(), Mode::from_bits_truncate(0o444))?;
        if !directory_search_permission_is_enforced(&root)? {
            return Ok(());
        }
        // inject the proc open failure without requiring a private mount namespace;
        // the initial dot open still exercises the real directory permission check
        for (proc_error, expected) in [
            (Errno::ENOENT, Errno::EACCES),
            (Errno::ENOTDIR, Errno::EACCES),
            (Errno::ELOOP, Errno::EACCES),
            (Errno::EACCES, Errno::EACCES),
            (Errno::EMFILE, Errno::EMFILE),
            (Errno::ENFILE, Errno::ENFILE),
            (Errno::ENOMEM, Errno::ENOMEM),
            (Errno::EIO, Errno::EIO),
        ] {
            let error = root
                .fd
                .reopen_with_proc_open(|_, _| Err(proc_error))
                .unwrap_err();
            assert_eq!(error.raw_os_error(), Some(expected as i32), "{proc_error}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn independent_cursors_do_not_share_directory_offsets() -> anyhow::Result<()> {
        let expected: Vec<_> = (0..80)
            .map(|index| std::ffi::OsString::from(format!("file-{index:02}")))
            .collect();
        for mode in [None, Some(0o444)] {
            let tmp = tempfile::tempdir()?;
            for name in &expected {
                std::fs::write(tmp.path().join(name), b"content")?;
            }
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
            let _restore = RestoreDirectoryAccess(&root);
            exhaust_shared_directory_offset(&root)?;
            let end = nix::unistd::lseek(root.fd.as_fd(), 0, nix::unistd::Whence::SeekCur);
            if let Some(mode) = mode {
                fchmod(root.fd.as_fd(), Mode::from_bits_truncate(mode))?;
                if !directory_search_permission_is_enforced(&root)? {
                    continue;
                }
            }
            let mut first = root.entries().await?;
            let mut second = root.entries().await?;
            // inspect kernel positions before first-read seeks and buffering can hide sharing
            let position = |cursor: &DirectoryCursor| {
                nix::unistd::lseek(
                    cursor_stream(cursor).as_fd(),
                    0,
                    nix::unistd::Whence::SeekCur,
                )
            };
            let first_start = position(&first);
            let second_start = position(&second);
            for (name, start) in [("first", first_start), ("second", second_start)] {
                if start != Err(nix::errno::Errno::ESPIPE) {
                    assert_eq!(
                        start,
                        Ok(0),
                        "{name} cursor inherited an offset, mode={mode:?}"
                    );
                }
            }
            let limit = NonZeroUsize::new(64).unwrap();
            let first_batch = first.next_batch(limit).await?;
            assert_eq!(
                position(&second),
                second_start,
                "reading the first cursor moved the second, mode={mode:?}"
            );
            let second_batch = second.next_batch(limit).await?;
            for (mut cursor, batch) in [(first, first_batch), (second, second_batch)] {
                let rest = cursor.next_batch(limit).await?;
                let mut names: Vec<_> = batch
                    .into_iter()
                    .chain(rest)
                    .map(|entry| entry.name)
                    .collect();
                names.sort();
                assert_eq!(names, expected, "mode={mode:?}");
                assert!(cursor.next_batch(limit).await?.is_empty());
            }
            assert_eq!(
                nix::unistd::lseek(root.fd.as_fd(), 0, nix::unistd::Whence::SeekCur),
                end
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn cursor_failure_after_a_partial_read_does_not_restart() -> anyhow::Result<()> {
        let root_path = testutils::create_temp_dir().await?;
        for index in 0..3 {
            tokio::fs::write(root_path.join(format!("file-{index}")), b"x").await?;
        }
        let root = Dir::open_root_dir(&root_path, false, congestion::Side::Source).await?;
        let mut cursor = root.entries().await?;
        let fd = cursor_stream(&cursor).as_raw_fd();
        cursor.read_hook = Some(Box::new(|accepted, _| {
            if accepted == 1 {
                Err(std::io::Error::from_raw_os_error(libc::EIO))
            } else {
                Ok(())
            }
        }));
        let limit = NonZeroUsize::new(64).unwrap();
        assert_eq!(
            cursor.next_batch(limit).await.unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );
        assert!(
            cursor.next_batch(limit).await.is_err(),
            "a failed cursor restarted"
        );
        // SAFETY: probing whether the failed cursor closed `fd`; `fcntl(F_GETFD)` safely returns `-1`/`EBADF`.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        assert_eq!(flags, -1, "failed cursor leaked its fd");

        let mut independent = root.entries().await?;
        assert_eq!(independent.next_batch(limit).await?.len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_admitted_batch_retains_its_fd_and_admission_until_exit() -> anyhow::Result<()>
    {
        use anyhow::Context;
        use std::time::Duration;

        let root_path = testutils::create_temp_dir().await?;
        let root = Dir::open_root_dir(&root_path, false, congestion::Side::Source).await?;
        let mut inspect = root.entries().await?;
        let CursorState::Open {
            iterator: inspect, ..
        } = &mut inspect.state
        else {
            panic!("fresh cursor has no stream");
        };
        let mut raw_names = [
            inspect.next_raw_entry()?.unwrap().name,
            inspect.next_raw_entry()?.unwrap().name,
        ];
        raw_names.sort();
        assert_eq!(
            raw_names,
            [
                std::ffi::OsString::from("."),
                std::ffi::OsString::from("..")
            ]
        );
        assert!(inspect.next_raw_entry()?.is_none());
        let mut cursor = root.entries().await?;
        let admission = testutils::AdmissionLimit::new().await;
        admission.set_files_in_flight(1);
        let guard = throttle::open_file_permit().await;
        let fd_admission = guard.admission();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut started_tx = Some(started_tx);
        let raw_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed_raw_reads = Arc::clone(&raw_reads);
        cursor.read_hook = Some(Box::new(move |_, fd| {
            observed_raw_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(started_tx) = started_tx.take() {
                let _ = started_tx.send(fd);
                release_rx.recv().map_err(std::io::Error::other)?;
            }
            Ok(())
        }));
        let task = tokio::spawn(async move {
            with_fd_admission(fd_admission, async move {
                let _guard = guard;
                cursor.next_batch(NonZeroUsize::new(1).unwrap()).await
            })
            .await
        });
        let fd = started_rx.await.context("blocking batch did not start")?;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        // SAFETY: probing whether the detached blocking batch still owns `fd`; `fcntl(F_GETFD)` does not mutate `fd`.
        let flags_before_release = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        assert_ne!(
            flags_before_release, -1,
            "cancelled batch lost its owned fd"
        );
        let mut second = Box::pin(throttle::open_file_permit());
        assert!(
            futures::poll!(second.as_mut()).is_pending(),
            "admission released before read exited"
        );
        release_tx
            .send(())
            .context("blocking batch ended before release")?;
        let permit = admission
            .run_with_timeout(Duration::from_secs(20), second)
            .await
            .context("admission was not released after blocking batch exited")?;
        drop(permit);
        // SAFETY: probing whether `fd` was closed after release; `fcntl(F_GETFD)` safely returns `-1`/`EBADF`.
        let flags_after_release = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        assert_eq!(flags_after_release, -1, "cancelled batch leaked its fd");
        assert!(
            raw_reads.load(std::sync::atomic::Ordering::SeqCst) >= 3,
            "the blocking job stopped before reading past dot entries; raw reads: {}",
            raw_reads.load(std::sync::atomic::Ordering::SeqCst)
        );
        Ok(())
    }

    const EVERY_KIND: [EntryKind; 4] = [
        EntryKind::File,
        EntryKind::Dir,
        EntryKind::Symlink,
        EntryKind::Special,
    ];

    pub(super) fn gate_file_stage(
        fd: RawFd,
        stage: &str,
    ) -> Option<testutils::BlockingPathGateVisit> {
        let path = std::fs::read_link(format!("/proc/self/fd/{fd}")).ok()?;
        testutils::wait_on_blocking_path_gate(&path.join(stage), fd)
    }

    pub(super) fn gate_unlink(
        fd: RawFd,
        name: &OsStr,
    ) -> std::io::Result<Option<testutils::BlockingPathGateVisit>> {
        let path = std::fs::read_link(format!("/proc/self/fd/{fd}"))?;
        testutils::wait_on_blocking_path_gate(&path.join(name).join(".rcp-unlink"), fd)
            .map(testutils::BlockingPathGateVisit::into_result)
            .transpose()
    }

    mod max_files_in_flight_tests {
        use super::*;
        use anyhow::Context as _;
        use futures::FutureExt as _;

        struct BlockingDropFd {
            file: std::fs::File,
            drop_started: Option<tokio::sync::oneshot::Sender<()>>,
            release_drop: std::sync::mpsc::Receiver<()>,
            _completion: crate::testutils::CompletionSignal,
        }

        impl AsRawFd for BlockingDropFd {
            fn as_raw_fd(&self) -> RawFd {
                self.file.as_raw_fd()
            }
        }

        impl Drop for BlockingDropFd {
            fn drop(&mut self) {
                if let Some(drop_started) = self.drop_started.take() {
                    let _ = drop_started.send(());
                }
                self.release_drop
                    .recv()
                    .expect("drop release sender must stay alive");
            }
        }

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        struct QueuedFdDropObservation {
            fd_was_closed: bool,
            admission_was_retained: bool,
        }

        struct QueuedFdCapture {
            file: Option<std::fs::File>,
            probe: crate::testutils::FdIdentityProbe,
            observation: Arc<std::sync::Mutex<Option<std::io::Result<QueuedFdDropObservation>>>>,
        }

        impl AsRawFd for QueuedFdCapture {
            fn as_raw_fd(&self) -> RawFd {
                self.file
                    .as_ref()
                    .expect("captured file must be present")
                    .as_raw_fd()
            }
        }

        impl Drop for QueuedFdCapture {
            fn drop(&mut self) {
                drop(self.file.take());
                let admission_was_retained = throttle::open_file_permit().now_or_never().is_none();
                *self
                    .observation
                    .lock()
                    .expect("queued fd drop observation lock poisoned") =
                    Some(self.probe.original_is_closed().map(|fd_was_closed| {
                        QueuedFdDropObservation {
                            fd_was_closed,
                            admission_was_retained,
                        }
                    }));
            }
        }

        async fn assert_queued_owner_closes_before_admission<Fut>(
            operation: impl FnOnce(QueuedFdCapture) -> Fut,
        ) -> anyhow::Result<()>
        where
            Fut: std::future::Future,
        {
            let source = tempfile::tempfile()?;
            let probe = testutils::FdIdentityProbe::capture(source.as_raw_fd())?;
            let observation = Arc::new(std::sync::Mutex::new(None));
            let capture = QueuedFdCapture {
                file: Some(source),
                probe,
                observation: Arc::clone(&observation),
            };
            let limits = testutils::AdmissionLimit::new().await;
            limits.set_files_in_flight(1);
            let guard = throttle::open_file_permit().await;
            let mut blocker = testutils::BlockingWorker::spawn();
            blocker.wait_started().await?;
            let mut work = Box::pin(with_fd_admission(guard.admission(), operation(capture)));
            let queued = futures::poll!(work.as_mut()).is_pending();
            // leave the queued job as the only strong admission owner before dropping it
            drop(guard);
            drop(work);
            let closed_before_release = probe.original_is_closed();
            let drop_observation = observation.lock().unwrap().take().transpose();
            let mut next_file = Box::pin(throttle::open_file_permit());
            let returned = next_file.as_mut().now_or_never();
            let capacity_returned_before_release = returned.is_some();
            // collect failures only after releasing and joining the occupied worker
            blocker.finish().await?;
            tokio::task::spawn_blocking(|| ()).await?;
            let permit = match returned {
                Some(permit) => permit,
                None => tokio::time::timeout(std::time::Duration::from_secs(5), next_file).await?,
            };
            drop(permit);
            assert!(
                queued,
                "the operation must queue behind the occupied worker"
            );
            assert!(
                closed_before_release?,
                "queued cancellation retained its fd"
            );
            assert!(capacity_returned_before_release);
            assert_eq!(
                drop_observation?,
                Some(QueuedFdDropObservation {
                    fd_was_closed: true,
                    admission_was_retained: true,
                }),
                "queued cancellation must close its fd before returning admission"
            );
            Ok(())
        }

        #[test]
        fn cancelled_queued_owned_acl_read_closes_source_before_returning_admission()
        -> anyhow::Result<()> {
            tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(1)
                .enable_all()
                .build()?
                .block_on(assert_queued_owner_closes_before_admission(|owner| {
                    read_acls_owned(owner, congestion::Side::Source, false)
                }))
        }

        async fn assert_abandoned_output_closes_before_admission<Fut, T>(
            operation: impl FnOnce(BlockingDropFd) -> Fut + Send + 'static,
        ) -> anyhow::Result<()>
        where
            Fut: std::future::Future<Output = T> + Send + 'static,
            T: Send + 'static,
        {
            let tmp = tempfile::tempdir()?;
            let path = tmp.path().join("returned-owner");
            std::fs::write(&path, b"payload")?;
            let file = std::fs::File::open(&path)?;
            let probe = testutils::FdIdentityProbe::capture(file.as_raw_fd())?;
            let mut gate = testutils::BlockingPathGate::install(&path);
            let limits = testutils::AdmissionLimit::new().await;
            limits.set_files_in_flight(1);
            let guard = throttle::open_file_permit().await;
            let (drop_started_tx, drop_started_rx) = tokio::sync::oneshot::channel();
            let (release_drop_tx, release_drop_rx) = std::sync::mpsc::channel();
            let (completion, completion_rx) = testutils::CompletionSignal::new();
            let owner = BlockingDropFd {
                file,
                drop_started: Some(drop_started_tx),
                release_drop: release_drop_rx,
                _completion: completion,
            };
            let task = tokio::spawn(with_fd_admission(guard.admission(), async move {
                let _guard = guard;
                operation(owner).await
            }));
            let started = gate.wait_started().await;
            task.abort();
            let cancelled = matches!(task.await, Err(error) if error.is_cancelled());
            gate.release_all();
            let dropping = drop_started_rx.await;
            let admission_retained = throttle::open_file_permit().now_or_never().is_none();
            let fd_retained = probe.original_is_closed().map(|closed| !closed);
            let released = release_drop_tx.send(());
            let (completed, permit) = testutils::await_completion_and_capacity(
                completion_rx,
                throttle::open_file_permit(),
            )
            .await;
            drop(permit);
            started?;
            dropping?;
            released?;
            completed?;
            assert!(cancelled, "the async waiter must observe cancellation");
            assert!(
                admission_retained,
                "admission was released before the abandoned returned fd was dropped"
            );
            assert!(fd_retained?);
            assert!(probe.original_is_closed()?);
            Ok(())
        }

        #[tokio::test]
        async fn abandoned_owned_acl_output_closes_source_before_returning_admission()
        -> anyhow::Result<()> {
            assert_abandoned_output_closes_before_admission(|owner| {
                read_acls_owned(owner, congestion::Side::Source, false)
            })
            .await
        }

        #[test]
        fn cancelled_queued_file_creation_drops_payload_before_admission_without_creating()
        -> anyhow::Result<()> {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(1)
                .enable_all()
                .build()?;
            runtime.block_on(async {
                let tmp = tempfile::tempdir()?;
                let root =
                    Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
                let destination = tmp.path().join("destination");
                let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let continuation_called = Arc::clone(&called);
                assert_queued_owner_closes_before_admission(async move |owner| {
                    root.create_file_and_then(OsStr::new("destination"), move |created| {
                        let _owner = owner;
                        continuation_called.store(true, std::sync::atomic::Ordering::SeqCst);
                        created
                    })
                    .await
                })
                .await?;
                assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
                assert!(
                    !destination.exists(),
                    "cancelled queued work created a destination"
                );
                Ok(())
            })
        }

        #[expect(
            clippy::too_many_lines,
            reason = "multi-barrier cancellation test keeping gate timing and drop ordering visible"
        )]
        async fn cancelled_unclaimed_file_continuation_case(
            stage: &str,
            strict: bool,
        ) -> anyhow::Result<()> {
            use std::os::unix::fs::PermissionsExt as _;
            let tmp = tempfile::tempdir()?;
            if strict {
                set_xattr_at(tmp.path(), ACL_DEFAULT_XATTR, &permissive_acl());
            }
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
            let destination = tmp.path().join("destination");
            let source = tempfile::tempfile()?;
            let source_probe = testutils::FdIdentityProbe::capture(source.as_raw_fd())?;
            let observation = Arc::new(std::sync::Mutex::new(None));
            let capture = QueuedFdCapture {
                file: Some(source),
                probe: source_probe,
                observation: Arc::clone(&observation),
            };
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let continuation_called = Arc::clone(&called);
            let gate = testutils::BlockingPathGate::install(destination.join(stage));
            let limits = testutils::AdmissionLimit::new().await;
            limits.set_files_in_flight(1);
            let resource = throttle::Resource::meta(
                throttle::Side::Destination,
                throttle::MetadataOp::OpenCreate,
            );
            limits.set_max_ops_in_flight(resource, 1);
            let samples = Arc::new(congestion::testing::CollectingSink::new());
            congestion::install_sample_sink(samples.clone());
            let guard = throttle::open_file_permit().await;
            let admission = guard.admission();
            let task = tokio::spawn(with_fd_admission(admission, async move {
                let _guard = guard;
                let continuation = move |created| {
                    let _capture = capture;
                    continuation_called.store(true, std::sync::atomic::Ordering::SeqCst);
                    created
                };
                if strict {
                    let operation = root.file_create_operation(OsStr::new("destination"), true)?;
                    run_file_create_and_then(congestion::Side::Destination, operation, continuation)
                        .await
                } else {
                    root.create_file_and_then(OsStr::new("destination"), continuation)
                        .await
                }
            }));
            let mut next_operation = Box::pin(throttle::ops_in_flight_permit(resource));
            let (
                cancelled,
                (
                    created_probe,
                    source_closed,
                    mode,
                    acquired_operation,
                    sample_count,
                    inherited_acl,
                ),
            ) = testutils::cancel_at_blocking_path(
                limits,
                gate,
                task,
                std::time::Duration::from_secs(20),
                |fd| {
                    (
                        testutils::FdIdentityProbe::capture(fd),
                        source_probe.original_is_closed(),
                        std::fs::metadata(&destination)
                            .map(|meta| meta.permissions().mode() & 0o7777),
                        next_operation.as_mut().now_or_never(),
                        samples.metadata_count(),
                        strict.then(|| get_xattr_at(&destination, ACL_ACCESS_XATTR).is_some()),
                    )
                },
            )
            .await?;
            let operation_was_finished = acquired_operation.is_some();
            let permit = match acquired_operation {
                Some(permit) => permit,
                None => {
                    tokio::time::timeout(std::time::Duration::from_secs(5), next_operation).await?
                }
            };
            drop(permit);
            assert!(cancelled.waiter_was_cancelled);
            assert!(cancelled.admission_was_retained_while_work_gated);
            assert!(cancelled.fd_was_open_while_work_gated);
            assert!(
                source_closed?,
                "unclaimed payload retained its captured source after cancellation"
            );
            assert_eq!(mode?, DST_FILE_CREATE_MODE);
            assert_eq!(operation_was_finished, stage == "before-continuation");
            assert_eq!(sample_count, usize::from(stage == "before-continuation"));
            assert_eq!(samples.metadata_count(), 1);
            assert!(created_probe?.original_is_closed()?);
            assert_eq!(
                observation.lock().unwrap().take().transpose()?,
                Some(QueuedFdDropObservation {
                    fd_was_closed: true,
                    admission_was_retained: true,
                })
            );
            assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(cancelled.final_hit_count, 1);
            assert_eq!(
                std::fs::metadata(&destination)?.permissions().mode() & 0o7777,
                DST_FILE_CREATE_MODE
            );
            assert_eq!(std::fs::metadata(&destination)?.len(), 0);
            if strict {
                assert_eq!(inherited_acl, Some(stage == "before-sanitation"));
                assert_eq!(get_xattr_at(&destination, ACL_ACCESS_XATTR), None);
            }
            Ok(())
        }

        #[tokio::test]
        async fn cancelled_created_file_never_starts_an_unclaimed_payload() -> anyhow::Result<()> {
            for stage in ["before-sanitation", "before-continuation"] {
                cancelled_unclaimed_file_continuation_case(stage, false).await?;
            }
            Ok(())
        }

        #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
        #[tokio::test]
        async fn cancelled_file_creation_finishes_acl_sanitation_without_starting_payload()
        -> anyhow::Result<()> {
            for stage in ["before-sanitation", "before-continuation"] {
                cancelled_unclaimed_file_continuation_case(stage, true).await?;
            }
            Ok(())
        }

        async fn cancelled_claimed_file_continuation_case(
            fail_payload: bool,
        ) -> anyhow::Result<()> {
            use std::io::{Seek as _, Write as _};
            use std::os::unix::fs::PermissionsExt as _;
            let tmp = tempfile::tempdir()?;
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
            let destination = tmp.path().join("destination");
            let mut source = tempfile::tempfile()?;
            source.write_all(b"complete payload")?;
            source.rewind()?;
            let source_probe = testutils::FdIdentityProbe::capture(source.as_raw_fd())?;
            let gate = testutils::BlockingPathGate::install(&destination);
            let limits = testutils::AdmissionLimit::new().await;
            limits.set_files_in_flight(1);
            let resource = throttle::Resource::meta(
                throttle::Side::Destination,
                throttle::MetadataOp::OpenCreate,
            );
            limits.set_max_ops_in_flight(resource, 1);
            let samples = Arc::new(congestion::testing::CollectingSink::new());
            congestion::install_sample_sink(samples.clone());
            let guard = throttle::open_file_permit().await;
            let admission = guard.admission();
            let data_path = destination.clone();
            let task = tokio::spawn(with_fd_admission(admission, async move {
                let _guard = guard;
                root.create_file_and_then(OsStr::new("destination"), move |created| {
                    let mut file = created?;
                    let visit = testutils::wait_on_blocking_path_gate(&data_path, file.as_raw_fd());
                    let copied = if fail_payload {
                        file.write_all(b"partial")
                            .and_then(|()| Err(std::io::Error::from_raw_os_error(libc::EIO)))
                    } else {
                        std::io::copy(&mut source, &mut file).map(|_| ())
                    };
                    std::io::Result::Ok((copied, source, file, visit))
                })
                .await
            }));
            let (cancelled, (source_open, mode, operation_available, sample_count)) =
                testutils::cancel_at_blocking_path(
                    limits,
                    gate,
                    task,
                    std::time::Duration::from_secs(20),
                    |_| {
                        (
                            source_probe.original_is_closed().map(|closed| !closed),
                            std::fs::metadata(&destination)
                                .map(|meta| meta.permissions().mode() & 0o7777),
                            throttle::ops_in_flight_permit(resource)
                                .now_or_never()
                                .is_some(),
                            samples.metadata_count(),
                        )
                    },
                )
                .await?;
            assert!(cancelled.waiter_was_cancelled);
            assert!(cancelled.admission_was_retained_while_work_gated);
            assert!(cancelled.fd_was_open_while_work_gated && source_open?);
            assert!(cancelled.fd_was_closed_at_output_drop_start);
            assert!(cancelled.admission_was_retained_at_output_drop_start);
            assert!(source_probe.original_is_closed()?);
            assert!(
                operation_available,
                "payload retained the OpenCreate operation permit"
            );
            assert_eq!(
                sample_count, 1,
                "payload started before its metadata probe finished"
            );
            assert_eq!(samples.metadata_count(), 1);
            assert_eq!(cancelled.final_hit_count, 1);
            assert_eq!(mode?, DST_FILE_CREATE_MODE);
            assert_eq!(
                std::fs::metadata(&destination)?.permissions().mode() & 0o7777,
                DST_FILE_CREATE_MODE
            );
            assert_eq!(
                std::fs::read(destination)?,
                if fail_payload {
                    b"partial".as_slice()
                } else {
                    b"complete payload".as_slice()
                }
            );
            Ok(())
        }

        #[tokio::test]
        async fn cancelled_started_file_continuation_keeps_fds_until_abandoned_output_drops()
        -> anyhow::Result<()> {
            cancelled_claimed_file_continuation_case(false).await
        }

        #[tokio::test]
        async fn cancelled_failed_file_continuation_keeps_fds_until_abandoned_output_drops()
        -> anyhow::Result<()> {
            cancelled_claimed_file_continuation_case(true).await
        }

        #[tokio::test]
        async fn panicking_file_create_closes_unclaimed_payload_before_its_admission_lease()
        -> anyhow::Result<()> {
            let source = tempfile::tempfile()?;
            let probe = testutils::FdIdentityProbe::capture(source.as_raw_fd())?;
            let observation = Arc::new(std::sync::Mutex::new(None));
            let capture = QueuedFdCapture {
                file: Some(source),
                probe,
                observation: Arc::clone(&observation),
            };
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let continuation_called = Arc::clone(&called);
            let limits = testutils::AdmissionLimit::new().await;
            limits.set_files_in_flight(1);
            let guard = throttle::open_file_permit().await;
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let mut work = Box::pin(with_fd_admission(guard.admission(), async move {
                run_file_create_and_then(
                    congestion::Side::Destination,
                    move || -> std::io::Result<std::fs::File> {
                        let _ = started_tx.send(());
                        let _ = release_rx.recv();
                        panic!("injected file-create panic");
                    },
                    move |_created| {
                        let _capture = capture;
                        continuation_called.store(true, std::sync::atomic::Ordering::SeqCst);
                    },
                )
                .await
            }));
            let pending = futures::poll!(work.as_mut()).is_pending();
            drop(guard);
            let started = tokio::time::timeout(std::time::Duration::from_secs(5), started_rx).await;
            drop(release_tx);
            let result = work.await;
            assert!(pending);
            started??;
            assert!(result.is_err(), "worker panic must fail the create waiter");
            assert!(probe.original_is_closed()?);
            assert_eq!(
                observation.lock().unwrap().take().transpose()?,
                Some(QueuedFdDropObservation {
                    fd_was_closed: true,
                    admission_was_retained: true,
                })
            );
            assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
            let permit = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                throttle::open_file_permit(),
            )
            .await?;
            drop(permit);
            Ok(())
        }

        #[tokio::test]
        async fn cancelled_file_creation_waiting_for_opencreate_never_submits_or_runs_payload()
        -> anyhow::Result<()> {
            let tmp = tempfile::tempdir()?;
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
            let destination = tmp.path().join("destination");
            let source = tempfile::tempfile()?;
            let probe = testutils::FdIdentityProbe::capture(source.as_raw_fd())?;
            let observation = Arc::new(std::sync::Mutex::new(None));
            let capture = QueuedFdCapture {
                file: Some(source),
                probe,
                observation: Arc::clone(&observation),
            };
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let continuation_called = Arc::clone(&called);
            let limits = testutils::AdmissionLimit::new().await;
            limits.set_files_in_flight(1);
            let resource = throttle::Resource::meta(
                throttle::Side::Destination,
                throttle::MetadataOp::OpenCreate,
            );
            limits.set_max_ops_in_flight(resource, 1);
            let occupied = throttle::ops_in_flight_permit(resource).await;
            let guard = throttle::open_file_permit().await;
            let submissions = testutils::BlockingSubmissions::start();
            let samples = Arc::new(congestion::testing::CollectingSink::new());
            congestion::install_sample_sink(samples.clone());
            let mut work = Box::pin(with_fd_admission(guard.admission(), async move {
                root.create_file_and_then(OsStr::new("destination"), move |created| {
                    let _capture = capture;
                    continuation_called.store(true, std::sync::atomic::Ordering::SeqCst);
                    created
                })
                .await
            }));
            let waiting = futures::poll!(work.as_mut()).is_pending();
            let source_was_open = probe.original_is_closed().map(|closed| !closed);
            drop(work);
            let source_closed_while_outer_admitted = probe.original_is_closed();
            let outer_admission_retained = throttle::open_file_permit().now_or_never().is_none();
            let drop_observation = observation.lock().unwrap().take().transpose();
            drop(occupied);
            drop(guard);
            let permit = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                throttle::open_file_permit(),
            )
            .await?;
            drop(permit);
            assert!(waiting && source_was_open?);
            assert!(source_closed_while_outer_admitted?);
            assert!(outer_admission_retained);
            assert_eq!(
                drop_observation?,
                Some(QueuedFdDropObservation {
                    fd_was_closed: true,
                    admission_was_retained: true,
                })
            );
            assert_eq!(submissions.count(), 0);
            assert_eq!(samples.metadata_count(), 0);
            assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
            assert!(!destination.exists());
            Ok(())
        }

        #[tokio::test]
        async fn panicking_claimed_file_continuation_closes_both_fds_before_admission()
        -> anyhow::Result<()> {
            use std::os::unix::fs::PermissionsExt as _;
            let tmp = tempfile::tempdir()?;
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
            let destination = tmp.path().join("destination");
            let source = tempfile::tempfile()?;
            let source_probe = testutils::FdIdentityProbe::capture(source.as_raw_fd())?;
            let source_observation = Arc::new(std::sync::Mutex::new(None));
            let destination_observation = Arc::new(std::sync::Mutex::new(None));
            let payload_destination_observation = Arc::clone(&destination_observation);
            let source_capture = QueuedFdCapture {
                file: Some(source),
                probe: source_probe,
                observation: Arc::clone(&source_observation),
            };
            let limits = testutils::AdmissionLimit::new().await;
            limits.set_files_in_flight(1);
            let guard = throttle::open_file_permit().await;
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let mut work = Box::pin(with_fd_admission(guard.admission(), async move {
                root.create_file_and_then(
                    OsStr::new("destination"),
                    move |created| -> std::io::Result<()> {
                        let _source = source_capture;
                        let file = created?;
                        let probe = testutils::FdIdentityProbe::capture(file.as_raw_fd())?;
                        let _destination = QueuedFdCapture {
                            file: Some(file),
                            probe,
                            observation: payload_destination_observation,
                        };
                        let _ = started_tx.send(probe);
                        let _ = release_rx.recv();
                        panic!("injected claimed file-continuation panic");
                    },
                )
                .await
            }));
            let pending = futures::poll!(work.as_mut()).is_pending();
            drop(guard);
            let started = tokio::time::timeout(std::time::Duration::from_secs(5), started_rx).await;
            let source_was_open = source_probe.original_is_closed().map(|closed| !closed);
            let destination_was_open = match &started {
                Ok(Ok(probe)) => Some(probe.original_is_closed().map(|closed| !closed)),
                _ => None,
            };
            let admission_was_retained = throttle::open_file_permit().now_or_never().is_none();
            drop(release_tx);
            let result = work.await;
            let destination_probe = started??;
            assert!(pending);
            assert!(source_was_open? && destination_was_open.transpose()?.unwrap());
            assert!(admission_was_retained);
            assert!(
                result.is_err(),
                "claimed continuation panic must fail the waiter"
            );
            assert!(source_probe.original_is_closed()? && destination_probe.original_is_closed()?);
            for observation in [source_observation, destination_observation] {
                assert_eq!(
                    observation.lock().unwrap().take().transpose()?,
                    Some(QueuedFdDropObservation {
                        fd_was_closed: true,
                        admission_was_retained: true,
                    })
                );
            }
            assert_eq!(
                std::fs::metadata(destination)?.permissions().mode() & 0o7777,
                DST_FILE_CREATE_MODE
            );
            let permit = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                throttle::open_file_permit(),
            )
            .await?;
            drop(permit);
            Ok(())
        }

        #[tokio::test]
        async fn open_file_read_and_then_runs_continuation_in_one_job_after_stat_probe()
        -> anyhow::Result<()> {
            let tmp = tempfile::tempdir()?;
            std::fs::write(tmp.path().join("payload.bin"), b"hello-sparse")?;
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
            let limits = testutils::AdmissionLimit::new().await;
            let resource =
                throttle::Resource::meta(throttle::Side::Source, throttle::MetadataOp::Stat);
            limits.set_max_ops_in_flight(resource, 1);
            let samples = Arc::new(congestion::testing::CollectingSink::new());
            congestion::install_sample_sink(samples.clone());
            let submissions = testutils::BlockingSubmissions::start();
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let samples_in_cont = Arc::clone(&samples);
            let mut work = Box::pin(root.open_file_read_and_then(
                OsStr::new("payload.bin"),
                move |file, meta| {
                    let stat_samples_before_release = samples_in_cont.metadata_count();
                    let _ = entered_tx.send(stat_samples_before_release);
                    let _ = release_rx.recv();
                    Ok((file, meta))
                },
            ));
            let pending = futures::poll!(work.as_mut()).is_pending();
            let entered = tokio::time::timeout(std::time::Duration::from_secs(5), entered_rx).await;
            let permit_released_before_continuation = throttle::ops_in_flight_permit(resource)
                .now_or_never()
                .is_some();
            // always release and await the worker before asserting so the blocking thread is
            // quiesced prior to dropping AdmissionLimit
            drop(release_tx);
            let (_file, meta) = work.await?;
            assert!(pending);
            // the Stat latency probe and ops-in-flight permit must both have finished before
            // the continuation began executing on the same blocking thread
            assert_eq!(entered??, 1);
            assert!(
                permit_released_before_continuation,
                "Stat ops-in-flight permit must be released before continuation runs"
            );
            assert_eq!(meta.size(), 12);
            assert_eq!(
                submissions.count(),
                1,
                "open_file_read_and_then must use a single blocking submission"
            );
            // open failure skips the continuation, discards the Stat probe, and propagates the error
            let samples_before_missing = samples.metadata_count();
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let called_clone = Arc::clone(&called);
            let err = root
                .open_file_read_and_then(OsStr::new("missing.bin"), move |_, _| {
                    called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                })
                .await
                .unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
            assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(samples.metadata_count(), samples_before_missing);
            // continuation failure propagates its own error after recording the successful open Stat
            let cont_err = root
                .open_file_read_and_then(OsStr::new("payload.bin"), |_, _| -> std::io::Result<()> {
                    Err(std::io::Error::from_raw_os_error(libc::EIO))
                })
                .await
                .unwrap_err();
            assert_eq!(cont_err.raw_os_error(), Some(libc::EIO));
            assert_eq!(samples.metadata_count(), samples_before_missing + 1);
            Ok(())
        }

        #[tokio::test]
        async fn cancelled_metadata_probed_and_then_closes_opened_file_before_admission()
        -> anyhow::Result<()> {
            let tmp = tempfile::tempdir()?;
            let path = tmp.path().join("payload.bin");
            std::fs::write(&path, b"cancel-me")?;
            let limits = testutils::AdmissionLimit::new().await;
            limits.set_files_in_flight(1);
            let guard = throttle::open_file_permit().await;
            let (opened_tx, opened_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let called_in_cont = Arc::clone(&called);
            let op_path = path.clone();
            let mut work = Box::pin(with_fd_admission(guard.admission(), async move {
                run_metadata_probed_blocking_and_then(
                    congestion::Side::Source,
                    congestion::MetadataOp::Stat,
                    move || {
                        let file = std::fs::File::open(&op_path)?;
                        let probe = testutils::FdIdentityProbe::capture(file.as_raw_fd())?;
                        let _ = opened_tx.send(probe);
                        let _ = release_rx.recv();
                        Ok(file)
                    },
                    move |file| {
                        called_in_cont.store(true, std::sync::atomic::Ordering::SeqCst);
                        Ok(file)
                    },
                )
                .await
            }));
            let pending = futures::poll!(work.as_mut()).is_pending();
            drop(guard);
            let probe =
                tokio::time::timeout(std::time::Duration::from_secs(5), opened_rx).await??;
            let open_before_cancel = !probe.original_is_closed()?;
            // cancel waiter while operation is blocked: continuation must never run and admission
            // must remain held until the blocking thread closes the opened File
            drop(work);
            let admission_retained_while_blocked =
                throttle::open_file_permit().now_or_never().is_none();
            drop(release_tx);
            let permit = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                throttle::open_file_permit(),
            )
            .await?;
            let closed_after_admission_returned = probe.original_is_closed()?;
            drop(permit);
            assert!(pending);
            assert!(open_before_cancel);
            assert!(admission_retained_while_blocked);
            assert!(closed_after_admission_returned);
            assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
            Ok(())
        }

        /// Dropping a queued blocking waiter must synchronously close its captured fd and return
        /// admission before the occupied worker is released, without ever running user work.
        #[test]
        fn dropping_queued_blocking_work_closes_fd_before_returning_admission() -> anyhow::Result<()>
        {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .max_blocking_threads(1)
                .enable_all()
                .build()?;
            runtime.block_on(async {
                let (started_tx, started_rx) = tokio::sync::oneshot::channel();
                assert_queued_owner_closes_before_admission(async move |owner| {
                    run_fd_admitted_blocking(move || {
                        let _owner = owner;
                        let _ = started_tx.send(());
                        Ok(())
                    })
                    .await
                })
                .await?;
                assert!(
                    matches!(
                        tokio::time::timeout(std::time::Duration::from_secs(5), started_rx).await,
                        Ok(Err(_))
                    ),
                    "the dropped queued blocking work started"
                );
                Ok(())
            })
        }

        /// Cancelling an unprobed blocking waiter must retain any ambient fd admission until its
        /// detached closure releases the descriptor it owns. Directory enumeration uses this
        /// lower-level boundary because `getdents` is deliberately excluded from congestion
        /// probing.
        #[tokio::test]
        async fn cancelled_unprobed_waiter_keeps_admission_until_fd_owner_finishes()
        -> anyhow::Result<()> {
            let root = crate::testutils::create_temp_dir().await?;
            let file_path = root.join("held-unprobed");
            tokio::fs::write(&file_path, b"x").await?;
            let admission = crate::testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let open_file_guard = throttle::open_file_permit().await;
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let (completion, completion_rx) = crate::testutils::CompletionSignal::new();
            let task = tokio::spawn(async move {
                let admission = open_file_guard.admission();
                with_fd_admission(admission, async move {
                    let _open_file_guard = open_file_guard;
                    run_fd_admitted_blocking(move || {
                        let _completion = completion;
                        let _file = std::fs::File::open(file_path)?;
                        let _ = started_tx.send(());
                        release_rx.recv().map_err(std::io::Error::other)?;
                        Ok(())
                    })
                    .await
                })
                .await
            });
            let started_result = started_rx.await;
            task.abort();
            let waiter_was_cancelled = matches!(task.await, Err(error) if error.is_cancelled());

            let mut second_permit = Box::pin(throttle::open_file_permit());
            let admission_was_retained =
                started_result.is_ok() && futures::poll!(second_permit.as_mut()).is_pending();
            let release_result = release_tx.send(());
            let (completion_result, permit) = crate::testutils::await_completion_and_capacity(
                completion_rx,
                second_permit.as_mut(),
            )
            .await;
            started_result.context("detached unprobed work did not start")?;
            release_result.context("detached unprobed work ended before its release")?;
            completion_result.context("detached unprobed work did not report completion")?;
            drop(permit);
            assert!(waiter_was_cancelled);
            assert!(
                admission_was_retained,
                "cancelling the waiter released admission while detached work held an fd"
            );
            Ok(())
        }

        /// Cancelling a metadata waiter must not release admission while its detached blocking
        /// closure still owns a file descriptor.
        #[tokio::test]
        async fn cancelled_metadata_waiter_keeps_admission_until_fd_owner_finishes()
        -> anyhow::Result<()> {
            let root = crate::testutils::create_temp_dir().await?;
            let file_path = root.join("held");
            tokio::fs::write(&file_path, b"x").await?;
            let admission = crate::testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(1);
            let stat_resource =
                throttle::Resource::meta(throttle::Side::Source, throttle::MetadataOp::Stat);
            admission.set_max_ops_in_flight(stat_resource, 1);
            let open_file_guard = throttle::open_file_permit().await;
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let (completion, completion_rx) = crate::testutils::CompletionSignal::new();
            let task = tokio::spawn(async move {
                let admission = open_file_guard.admission();
                with_fd_admission(admission, async move {
                    let _open_file_guard = open_file_guard;
                    run_metadata_probed_blocking(
                        congestion::Side::Source,
                        congestion::MetadataOp::Stat,
                        move || {
                            let _completion = completion;
                            let _file = std::fs::File::open(file_path)?;
                            let _ = started_tx.send(());
                            release_rx.recv().map_err(std::io::Error::other)?;
                            Ok(())
                        },
                    )
                    .await
                })
                .await
            });
            let started_result = started_rx.await;
            task.abort();
            let waiter_was_cancelled = matches!(task.await, Err(error) if error.is_cancelled());

            let second_permit = throttle::open_file_permit();
            tokio::pin!(second_permit);
            let admission_was_retained =
                started_result.is_ok() && futures::poll!(second_permit.as_mut()).is_pending();
            let second_stat_permit = throttle::ops_in_flight_permit(stat_resource);
            tokio::pin!(second_stat_permit);
            let metadata_was_retained =
                started_result.is_ok() && futures::poll!(second_stat_permit.as_mut()).is_pending();
            let release_result = release_tx.send(());
            let (completion_result, (permit, stat_permit)) =
                crate::testutils::await_completion_and_capacity(
                    completion_rx,
                    futures::future::join(second_permit.as_mut(), second_stat_permit.as_mut()),
                )
                .await;
            started_result.context("detached metadata work did not start")?;
            release_result.context("detached metadata work ended before its release")?;
            completion_result.context("detached metadata work did not report completion")?;
            drop(permit);
            drop(stat_permit);
            assert!(waiter_was_cancelled);
            assert!(
                admission_was_retained,
                "cancelling the waiter released admission while detached work held an fd"
            );
            assert!(
                metadata_was_retained,
                "cancelling the waiter released metadata capacity while its syscall was live"
            );
            Ok(())
        }

        /// A detached blocking task's returned fd must be dropped before its admission lease. The
        /// fd lives in the abandoned task output rather than inside the syscall closure itself.
        #[tokio::test]
        async fn abandoned_metadata_output_keeps_admission_until_returned_fd_drops()
        -> anyhow::Result<()> {
            assert_abandoned_output_closes_before_admission(async |owner| {
                run_metadata_probed_blocking(
                    congestion::Side::Source,
                    congestion::MetadataOp::Stat,
                    move || {
                        let _visit = resource_tests::gate_opened_descriptor(owner.as_raw_fd())?;
                        Ok(owner)
                    },
                )
                .await
            })
            .await
        }

        /// An abandoned unprobed blocking result must drop its fd owner before returning the
        /// strong admission lease. The data-copy path uses this lower-level runner directly.
        #[tokio::test]
        async fn abandoned_unprobed_output_keeps_admission_until_returned_fd_drops()
        -> anyhow::Result<()> {
            assert_abandoned_output_closes_before_admission(async |owner| {
                run_fd_admitted_blocking(move || {
                    let _visit = resource_tests::gate_opened_descriptor(owner.as_raw_fd())?;
                    Ok(owner)
                })
                .await
            })
            .await
        }
    }

    #[test]
    fn a_run_that_asked_for_nothing_wants_no_root_acl_notice() {
        // the gate this whole type exists for: a copy at the shipped default already drops uid,
        // gid, timestamps and the special mode bits silently, so an ACL notice there is advice
        // about a completeness nobody claimed — and it must cost nothing, kind unknown included.
        let notice = RootAclNotice::for_preserve(&crate::preserve::preserve_none());
        assert!(!notice.wanted);
        for kind in EVERY_KIND {
            assert!(
                !notice.could_warn_for_strict(kind, false),
                "a {kind:?} root warned under settings that asked for no preservation"
            );
        }
    }

    #[test]
    fn strict_resolution_arms_the_notice_on_its_own() {
        // `--require-toctou-safe` is a request ABOUT permissions whatever `--preserve-settings`
        // says, and the two flags deliberately do not imply each other, so it must arm the notice
        // by itself — with its own wording, which `warn_root_acl` picks the same way.
        let notice = RootAclNotice::for_preserve(&crate::preserve::preserve_none());
        assert!(notice.could_warn_for_strict(EntryKind::Dir, true));
        assert!(notice.could_warn_for_strict(EntryKind::File, true));
    }

    #[test]
    fn the_notice_consults_the_setting_for_the_roots_own_kind() {
        // `f:acl` and `d:acl` are independent. Getting this wrong is silent in both directions:
        // one way it warns about an ACL the copy is carrying across, the other it stays quiet
        // about one being dropped.
        let file_only = RootAclNotice {
            wanted: true,
            file_acl_preserved: true,
            dir_acl_preserved: false,
        };
        assert!(!file_only.could_warn_for_strict(EntryKind::File, false));
        assert!(file_only.could_warn_for_strict(EntryKind::Dir, false));
        assert!(
            file_only.could_warn(),
            "a directory root can still warn, so the kind-unknown pre-check must not skip the probe"
        );
    }

    #[test]
    fn a_root_that_cannot_carry_an_acl_never_warns() {
        // the kernel has no symlink ACL, and a special file is not copied as an object whose
        // permissions rcp reproduces — so neither reaches the probe, armed or not
        let armed = RootAclNotice {
            wanted: true,
            file_acl_preserved: false,
            dir_acl_preserved: false,
        };
        for kind in [EntryKind::Symlink, EntryKind::Special] {
            assert!(!armed.could_warn_for_strict(kind, true));
        }
    }

    #[test]
    fn preserving_both_kinds_acls_leaves_nothing_to_warn_about() {
        let notice = RootAclNotice::for_preserve(&crate::preserve::preserve_all_with_acls());
        assert!(notice.wanted, "`all+acl` did ask for preservation");
        assert!(
            !notice.could_warn(),
            "both kinds' ACLs are carried across, so even an armed run has nothing to say — and \
             must not pay the probe to find that out"
        );
    }

    #[tokio::test]
    async fn child_classifies_file_dir_symlink_and_rejects_nofollow() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        // setup_test_dir() returns the temp dir; the fixture lives at tmp/foo/
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        assert_eq!(
            root.child(OsStr::new("0.txt")).await?.kind(),
            EntryKind::File
        );
        assert_eq!(root.child(OsStr::new("bar")).await?.kind(), EntryKind::Dir);
        tokio::fs::symlink("0.txt", tmp.join("foo/lnk")).await?;
        assert_eq!(
            root.child(OsStr::new("lnk")).await?.kind(),
            EntryKind::Symlink
        );
        // open_dir on a symlinked "dir" must fail closed (ELOOP/ENOTDIR), never follow
        tokio::fs::symlink("/etc", tmp.join("foo/evil")).await?;
        assert!(root.open_dir(OsStr::new("evil")).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn open_dir_succeeds_on_real_directory() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        // bar is a real directory; open_dir must succeed and yield a usable Dir
        let bar = root.open_dir(OsStr::new("bar")).await?;
        // and the resulting Dir is functional: it can classify its own children
        assert_eq!(
            bar.child(OsStr::new("1.txt")).await?.kind(),
            EntryKind::File
        );
        Ok(())
    }

    #[tokio::test]
    async fn directory_metadata_snapshot_uses_the_opened_inode_after_a_name_swap()
    -> anyhow::Result<()> {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        for create in [false, true] {
            let tmp = tempfile::tempdir()?;
            let path = tmp.path().join("child");
            let moved = tmp.path().join("moved");
            if !create {
                std::fs::create_dir(&path)?;
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))?;
            }
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
            let mut gate = testutils::BlockingPathGate::install(&path);
            let task = tokio::spawn(async move {
                if create {
                    let (sender, snapshot) = tokio::sync::oneshot::channel();
                    let dir = root
                        .make_dir_checked(
                            OsStr::new("child"),
                            0o700,
                            move |meta| {
                                let _ = sender.send(meta.clone());
                                Ok(())
                            },
                            || {},
                        )
                        .await?;
                    Ok((dir, snapshot.await.map_err(std::io::Error::other)?))
                } else {
                    root.open_dir_with_meta(OsStr::new("child")).await
                }
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.wait_started()).await??;
            let before = std::fs::metadata(&path)?;
            std::fs::rename(&path, &moved)?;
            std::fs::create_dir(&path)?;
            let replacement = std::fs::metadata(&path)?;
            gate.release_all();
            let (dir, snapshot) = task.await??;
            assert_eq!(
                (snapshot.dev(), snapshot.ino()),
                (before.dev(), before.ino())
            );
            assert_ne!(
                (snapshot.dev(), snapshot.ino()),
                (replacement.dev(), replacement.ino())
            );
            assert_eq!(snapshot.permissions().mode() & 0o7777, 0o700);
            std::fs::set_permissions(&moved, std::fs::Permissions::from_mode(0o500))?;
            let live = dir.meta().await?;
            assert_eq!((live.dev(), live.ino()), (snapshot.dev(), snapshot.ino()));
            assert_eq!(live.permissions().mode() & 0o7777, 0o500);
            assert_eq!(snapshot.permissions().mode() & 0o7777, 0o700);
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejected_created_directory_removes_the_empty_slot() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
        let error = root
            .make_dir_checked(
                OsStr::new("child"),
                0o700,
                |_meta| Err(std::io::Error::from_raw_os_error(libc::EIO)),
                || {},
            )
            .await
            .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
        assert!(!tmp.path().join("child").exists());
        Ok(())
    }

    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot change ownership or set-id modes"
    )]
    #[tokio::test]
    async fn secure_as_copier_takes_ownership_restricts_mode_and_preserves_gid()
    -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;

        // a plain reused subdir locked down to 0o700: ownership becomes the copier, the mode is
        // exactly 0o700, and the gid is unchanged (no race means no gid write at all).
        let plain = root.make_dir(OsStr::new("reused_plain"), 0o755).await?;
        let before = plain.meta().await?;
        plain
            .secure_as_copier(0o700, before.uid(), before.gid())
            .await?;
        let after = plain.meta().await?;
        assert_eq!(
            after.permissions().mode() & 0o7777,
            0o700,
            "mode restricted"
        );
        assert_eq!(
            after.uid(),
            nix::unistd::geteuid().as_raw(),
            "owned by copier"
        );
        assert_eq!(after.gid(), before.gid(), "gid unchanged when it matches");

        // a setgid reused subdir: BOTH the S_ISGID bit and the gid value must survive the
        // lockdown, since children created during the copy inherit the directory's group.
        let sg = root.make_dir(OsStr::new("reused_setgid"), 0o755).await?;
        std::fs::set_permissions(
            tmp.join("foo/reused_setgid"),
            std::fs::Permissions::from_mode(0o2755),
        )?;
        let sg_before = sg.meta().await?;
        assert_eq!(
            sg_before.permissions().mode() & 0o2000,
            0o2000,
            "test setup: S_ISGID is set before lockdown"
        );
        sg.secure_as_copier(0o2700, sg_before.uid(), sg_before.gid())
            .await?;
        let sg_after = sg.meta().await?;
        assert_eq!(
            sg_after.permissions().mode() & 0o7777,
            0o2700,
            "S_ISGID + 0o700 both preserved"
        );
        assert_eq!(
            sg_after.gid(),
            sg_before.gid(),
            "gid preserved under setgid"
        );
        Ok(())
    }

    // FIX A (PR #247 review): `open_parent_dir` resolves a TRUSTED command-line parent prefix
    // following symlinks (the final component IS followed), while `open_root_dir` keeps the operand
    // entry `O_NOFOLLOW` and descendants stay hardened. This pins the parent-prefix-vs-operand
    // distinction and proves the hardening below the followed prefix is unchanged.
    #[tokio::test]
    async fn open_parent_dir_follows_symlinked_prefix_but_descendants_stay_hardened()
    -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        // a symlink-to-dir standing in for a trusted parent prefix component.
        tokio::fs::symlink("foo", tmp.join("foo_link")).await?;
        // open_parent_dir FOLLOWS the symlinked final component into the real `foo` directory,
        // yielding a TrustedDir; into_tree() crosses into the hardened tree below it.
        let parent = Dir::open_parent_dir(&tmp.join("foo_link"), congestion::Side::Source).await?;
        let tree = parent.into_tree();
        // the followed dir is functional: it sees `foo`'s real children.
        assert_eq!(
            tree.child(OsStr::new("0.txt")).await?.kind(),
            EntryKind::File
        );
        // open_root_dir on the SAME symlinked path (dereference=false) must instead fail closed —
        // it `O_NOFOLLOW`s the final component (the operand-entry contract), proving the two entry
        // points differ exactly at the final-component follow decision.
        assert!(
            Dir::open_root_dir(&tmp.join("foo_link"), false, congestion::Side::Source)
                .await
                .is_err()
        );
        // hardening below the followed prefix is UNCHANGED: a symlinked child reached via the
        // followed parent still fails closed (O_NOFOLLOW) rather than being followed.
        tokio::fs::symlink("/etc", tmp.join("foo/evil_below")).await?;
        assert!(tree.open_dir(OsStr::new("evil_below")).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn rejects_multi_component_names() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        // names with a path separator could traverse an intermediate symlink, so
        // they are rejected with EINVAL before any syscall (release-safe check)
        for bad in ["bar/1.txt", "..", ".", ""] {
            let child_err = root.child(OsStr::new(bad)).await.unwrap_err();
            assert_eq!(child_err.raw_os_error(), Some(libc::EINVAL));
            let dir_err = root.open_dir(OsStr::new(bad)).await.unwrap_err();
            assert_eq!(dir_err.raw_os_error(), Some(libc::EINVAL));
            let file_err = root.open_file_read(OsStr::new(bad)).await.unwrap_err();
            assert_eq!(file_err.raw_os_error(), Some(libc::EINVAL));
            let create_err = root.create_file(OsStr::new(bad)).await.unwrap_err();
            assert_eq!(create_err.raw_os_error(), Some(libc::EINVAL));
        }
        Ok(())
    }

    // Regression for the spawn_blocking cancellation soundness bug: the Dir's fd
    // lives behind an Arc that each operation clones into its closure, so an op
    // stays sound even after the originating Dir is dropped. We model the
    // detached-closure case by cloning a Dir, dropping the original, and
    // confirming the clone still opens children correctly.
    #[tokio::test]
    async fn operations_remain_valid_after_original_dir_dropped() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        // clone the underlying Arc-held fd into a second Dir, then drop the original
        let shared = Dir {
            captured_identity: root.captured_identity,
            fd: root.fd.clone(),
            side: root.side,
            children_may_inherit: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        };
        drop(root);
        // the shared handle's open file description is still alive; ops succeed
        assert_eq!(
            shared.child(OsStr::new("0.txt")).await?.kind(),
            EntryKind::File
        );
        let bar = shared.open_dir(OsStr::new("bar")).await?;
        assert_eq!(
            bar.child(OsStr::new("2.txt")).await?.kind(),
            EntryKind::File
        );
        Ok(())
    }

    // open_file_read: verify that a regular file can be opened, metadata size is
    // correct, and the returned File is readable.
    #[tokio::test]
    async fn open_file_read_reads_regular_file() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        let (mut file, meta) = root.open_file_read(OsStr::new("0.txt")).await?;
        // "0.txt" contains the single byte "0"
        assert_eq!(meta.size(), 1);
        let mut buf = String::new();
        #[expect(
            clippy::verbose_file_reads,
            reason = "test reads from the already-opened File returned by open_file_read"
        )]
        file.read_to_string(&mut buf)?;
        assert_eq!(buf, "0");
        Ok(())
    }

    // open_file_read: a FIFO must not cause open to block (O_NONBLOCK) AND the
    // S_ISREG check must reject it, so the call returns Err without hanging.
    #[tokio::test]
    async fn open_file_read_rejects_fifo_without_blocking() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        let fifo_path = tmp.join("foo/test.fifo");
        nix::unistd::mkfifo(
            &fifo_path,
            nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
        )?;
        // the call must return (not block) within the timeout, and must be an Err
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            root.open_file_read(OsStr::new("test.fifo")),
        )
        .await;
        assert!(result.is_ok(), "open_file_read blocked on FIFO (timed out)");
        assert!(
            result.unwrap().is_err(),
            "open_file_read must reject a FIFO"
        );
        Ok(())
    }

    // open_file_read: a symlink must be rejected (ELOOP from O_NOFOLLOW).
    #[tokio::test]
    async fn open_file_read_rejects_symlink() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        // create a symlink pointing to a real file
        tokio::fs::symlink("0.txt", tmp.join("foo/link_to_0")).await?;
        let result = root.open_file_read(OsStr::new("link_to_0")).await;
        assert!(result.is_err(), "open_file_read must reject a symlink");
        Ok(())
    }

    // create_file: successfully creates a new writable file.
    #[tokio::test]
    async fn create_file_creates_new_writable_file() -> anyhow::Result<()> {
        use std::io::Write;
        let tmp = testutils::setup_test_dir().await?;
        // use a dest-side dir for the write target
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let mut file = root.create_file(OsStr::new("new.txt")).await?;
        file.write_all(b"hello safedir")?;
        drop(file);
        // re-open via std and verify the content
        let content = std::fs::read(tmp.join("foo/new.txt"))?;
        assert_eq!(content, b"hello safedir");
        Ok(())
    }

    // create_file: fails with EEXIST when the file already exists.
    #[tokio::test]
    async fn create_file_fails_if_exists() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        // "0.txt" already exists in the fixture
        let err = root.create_file(OsStr::new("0.txt")).await.unwrap_err();
        assert_eq!(
            err.raw_os_error(),
            Some(libc::EEXIST),
            "expected EEXIST, got {err:#}"
        );
        Ok(())
    }

    // make_dir: creates the directory and returns a usable Dir handle.
    #[tokio::test]
    async fn make_dir_creates_and_returns_usable_dir() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let sub = root.make_dir(OsStr::new("sub"), 0o755).await?;
        // the returned Dir must be usable: create a file inside it
        sub.create_file(OsStr::new("child.txt")).await?;
        // and read_entries on the sub dir must show that file
        let entries = sub.read_entries().await?;
        let names: Vec<_> = entries
            .iter()
            .map(|(n, _)| n.to_string_lossy().into_owned())
            .collect();
        assert!(
            names.contains(&"child.txt".to_string()),
            "child.txt not found in {names:?}"
        );
        Ok(())
    }

    // make_dir: multi-component names must be rejected with EINVAL.
    #[tokio::test]
    async fn make_dir_rejects_multi_component_names() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        for bad in ["a/b", "..", ".", ""] {
            let err = root.make_dir(OsStr::new(bad), 0o755).await.unwrap_err();
            assert_eq!(
                err.raw_os_error(),
                Some(libc::EINVAL),
                "expected EINVAL for {bad:?}, got {err:#}"
            );
        }
        Ok(())
    }

    #[test]
    fn dtype_hints_only_classify_named_types() {
        let named = [
            (libc::DT_DIR, EntryKind::Dir),
            (libc::DT_LNK, EntryKind::Symlink),
            (libc::DT_REG, EntryKind::File),
            (libc::DT_FIFO, EntryKind::Special),
            (libc::DT_CHR, EntryKind::Special),
            (libc::DT_BLK, EntryKind::Special),
            (libc::DT_SOCK, EntryKind::Special),
        ];
        for dtype in libc::c_uchar::MIN..=libc::c_uchar::MAX {
            let expected = named
                .iter()
                .find(|(value, _)| *value == dtype)
                .map(|(_, kind)| *kind);
            assert_eq!(kind_hint_from_dtype(dtype), expected, "d_type={dtype}");
        }
    }

    // read_entries: returns all entries with correct d_type hints
    #[tokio::test]
    async fn read_entries_lists_children_with_dtype_hints() -> anyhow::Result<()> {
        use std::collections::HashMap;
        let tmp = testutils::setup_test_dir().await?;
        // baz contains: 4.txt (file), 5.txt (symlink), 6.txt (symlink)
        // use bar which has only files; instead build a custom fixture in foo
        let fixture = tmp.join("foo/fixture_dir");
        tokio::fs::create_dir(&fixture).await?;
        tokio::fs::write(fixture.join("afile.txt"), "x").await?;
        tokio::fs::create_dir(fixture.join("asubdir")).await?;
        tokio::fs::symlink("afile.txt", fixture.join("alink")).await?;

        let root = Dir::open_root_dir(&fixture, false, congestion::Side::Source).await?;
        let entries = root.read_entries().await?;
        let map: HashMap<String, Option<EntryKind>> = entries
            .into_iter()
            .map(|(n, k)| (n.to_string_lossy().into_owned(), k))
            .collect();

        assert_eq!(map.len(), 3, "expected 3 entries, got {map:?}");
        assert_eq!(
            map.get("afile.txt"),
            Some(&Some(EntryKind::File)),
            "afile.txt wrong"
        );
        assert_eq!(
            map.get("asubdir"),
            Some(&Some(EntryKind::Dir)),
            "asubdir wrong"
        );
        assert_eq!(
            map.get("alink"),
            Some(&Some(EntryKind::Symlink)),
            "alink wrong"
        );
        Ok(())
    }

    #[tokio::test]
    async fn read_entries_sees_children_created_after_open_and_between_reads() -> anyhow::Result<()>
    {
        let tmp = tempfile::tempdir()?;
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        for name in ["first", "second"] {
            std::fs::write(tmp.path().join(name), b"content")?;
            let names = sorted_names(root.read_entries().await?);
            let expected = if name == "first" {
                vec!["first"]
            } else {
                vec!["first", "second"]
            };
            assert_eq!(names, expected);
        }
        Ok(())
    }

    fn exhaust_shared_directory_offset(root: &Dir) -> anyhow::Result<()> {
        let mut stream = OwnedDirectoryStream::from_fd(root.fd.fd.try_clone()?, None)?;
        while stream.next_raw_entry()?.is_some() {}
        // independently check that closing the stream leaves a seekable description at EOF.
        // nonseekable FUSE descriptions reject SEEK_CUR too
        let end = nix::unistd::lseek(root.fd.as_fd(), 0, nix::unistd::Whence::SeekCur);
        if let Ok(offset) = end {
            assert_ne!(
                offset, 0,
                "exhausting the stream did not advance its offset"
            );
        } else {
            assert_eq!(end, Err(nix::errno::Errno::ESPIPE));
        }
        drop(stream);
        assert_eq!(
            nix::unistd::lseek(root.fd.as_fd(), 0, nix::unistd::Whence::SeekCur),
            end,
            "closing the stream changed the shared offset"
        );
        Ok(())
    }

    fn sorted_names(
        entries: Vec<(std::ffi::OsString, Option<EntryKind>)>,
    ) -> Vec<std::ffi::OsString> {
        let mut names: Vec<_> = entries.into_iter().map(|(name, _)| name).collect();
        names.sort();
        names
    }

    fn stream_names(fd: OwnedFd) -> anyhow::Result<Vec<std::ffi::OsString>> {
        let mut stream = OwnedDirectoryStream::from_fd(fd, None)?;
        let mut names = Vec::new();
        while let Some(entry) = stream.next_raw_entry()? {
            if entry.name != "." && entry.name != ".." {
                names.push(entry.name);
            }
        }
        names.sort();
        Ok(names)
    }

    #[tokio::test]
    async fn listing_fd_shares_the_refreshed_description_on_seek_success() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        std::fs::write(tmp.path().join("entry"), b"content")?;
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        exhaust_shared_directory_offset(&root)?;
        let fd = root.fd.listing_fd_with_seek(|fd| {
            assert_eq!(fd.as_raw_fd(), root.fd.as_raw_fd());
            nix::unistd::lseek(fd, 0, nix::unistd::Whence::SeekSet)
        })?;
        assert_eq!(
            nix::unistd::lseek(root.fd.as_fd(), 0, nix::unistd::Whence::SeekCur)?,
            0
        );
        assert_eq!(stream_names(fd)?, ["entry"]);
        assert_ne!(
            nix::unistd::lseek(root.fd.as_fd(), 0, nix::unistd::Whence::SeekCur)?,
            0
        );
        Ok(())
    }

    #[tokio::test]
    async fn listing_fd_reopens_the_held_directory_on_espipe() -> anyhow::Result<()> {
        for mode in [None, Some(0o444)] {
            let tmp = tempfile::tempdir()?;
            let parent = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
            let _restore_parent = RestoreDirectoryAccess(&parent);
            let source = tmp.path().join("source");
            std::fs::create_dir(&source)?;
            std::fs::write(source.join("entry"), b"content")?;
            let root = Dir::open_root_dir(&source, false, congestion::Side::Source).await?;
            let _restore = RestoreDirectoryAccess(&root);
            exhaust_shared_directory_offset(&root)?;
            let end = nix::unistd::lseek(root.fd.as_fd(), 0, nix::unistd::Whence::SeekCur);
            if let Some(mode) = mode {
                fchmod(root.fd.as_fd(), Mode::from_bits_truncate(mode))?;
                if !directory_search_permission_is_enforced(&root)? {
                    continue;
                }
            }
            // a replacement at the old path must not redirect the reopened listing
            std::fs::rename(&source, tmp.path().join("moved"))?;
            let replacement = tmp.path().join("replacement");
            std::fs::create_dir(&replacement)?;
            std::fs::write(replacement.join("sentinel"), b"other")?;
            std::os::unix::fs::symlink(&replacement, &source)?;
            if mode.is_some() {
                // following the proc magic link works even when reopening its readlink text
                // cannot traverse the directory's parent
                fchmod(parent.fd.as_fd(), Mode::empty())?;
                let path = std::fs::read_link(format!("/proc/self/fd/{}", root.fd.as_raw_fd()))?;
                assert_eq!(
                    std::fs::File::open(path).unwrap_err().raw_os_error(),
                    Some(libc::EACCES)
                );
            }
            for _ in 0..2 {
                let fd = root.fd.listing_fd_with_seek(|fd| {
                    assert_eq!(fd.as_raw_fd(), root.fd.as_raw_fd());
                    Err(nix::errno::Errno::ESPIPE)
                })?;
                assert_eq!(stream_names(fd)?, ["entry"], "mode={mode:?}");
                assert_eq!(
                    nix::unistd::lseek(root.fd.as_fd(), 0, nix::unistd::Whence::SeekCur),
                    end
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn listing_fd_propagates_other_seek_errors() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        for error in [
            nix::errno::Errno::EIO,
            nix::errno::Errno::EACCES,
            nix::errno::Errno::EINVAL,
        ] {
            let result = root.fd.listing_fd_with_seek(|_| Err(error));
            assert_eq!(result.unwrap_err().raw_os_error(), Some(error as i32));
        }
        assert!(root.read_entries().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn read_entries_refreshes_an_exhausted_shared_offset() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        for name in ["first", "second"] {
            std::fs::write(tmp.path().join(name), b"content")?;
        }
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        exhaust_shared_directory_offset(&root)?;
        let names = sorted_names(root.read_entries().await?);
        assert_eq!(names, ["first", "second"]);
        Ok(())
    }

    #[tokio::test]
    async fn capped_entries_refreshes_an_exhausted_shared_offset() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        for name in ["first", "second", "third"] {
            std::fs::write(tmp.path().join(name), b"content")?;
        }
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        exhaust_shared_directory_offset(&root)?;
        assert!(root.read_entries_capped(2).await?.is_none());
        let names = sorted_names(
            root.read_entries_capped(3)
                .await?
                .expect("three entries fit the cap"),
        );
        assert_eq!(names, ["first", "second", "third"]);
        Ok(())
    }

    #[tokio::test]
    async fn capped_entries_refresh_after_creation_and_over_cap_reads() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        assert_eq!(root.read_entries_capped(0).await?, Some(Vec::new()));
        std::fs::write(tmp.path().join("first"), b"content")?;
        let first = root
            .read_entries_capped(1)
            .await?
            .expect("one entry fits the cap");
        assert_eq!(
            first.into_iter().map(|(name, _)| name).collect::<Vec<_>>(),
            ["first"]
        );
        std::fs::write(tmp.path().join("second"), b"content")?;
        assert!(root.read_entries_capped(1).await?.is_none());
        std::fs::write(tmp.path().join("third"), b"content")?;
        let names = sorted_names(
            root.read_entries_capped(3)
                .await?
                .expect("three entries fit the cap"),
        );
        assert_eq!(names, ["first", "second", "third"]);
        assert!(root.read_entries_capped(0).await?.is_none());
        Ok(())
    }

    // read_entries: calling it twice on the same Dir must succeed (fd not consumed)
    #[tokio::test]
    async fn read_entries_does_not_close_self_fd() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        // first call
        let first = root.read_entries().await?;
        assert!(!first.is_empty(), "first read_entries returned empty");
        // the first stream leaves the shared description at EOF without rewinding.
        // the second call must refresh it and return the same complete entry set
        let second = root.read_entries().await?;
        let mut first_names: Vec<_> = first.iter().map(|(name, _)| name.clone()).collect();
        let mut second_names: Vec<_> = second.iter().map(|(name, _)| name.clone()).collect();
        first_names.sort();
        second_names.sort();
        assert_eq!(
            first_names, second_names,
            "second read_entries differs from first"
        );
        // also prove child() still works on the same Dir
        root.child(OsStr::new("0.txt")).await?;
        Ok(())
    }

    // create_file: refuses to follow or clobber an existing symlink.
    #[tokio::test]
    async fn create_file_refuses_existing_symlink() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        // plant a symlink pointing at a non-existent target
        let link_path = tmp.join("foo/evil_link");
        let target_path = tmp.join("foo/should_not_be_created");
        tokio::fs::symlink(&target_path, &link_path).await?;
        // create_file must fail, not follow the symlink and create the target
        let err = root.create_file(OsStr::new("evil_link")).await.unwrap_err();
        // O_CREAT|O_EXCL returns EEXIST on an existing symlink without following it
        assert_eq!(
            err.raw_os_error(),
            Some(libc::EEXIST),
            "expected EEXIST, got {err:#}"
        );
        // the symlink target must NOT have been created
        assert!(
            !target_path.exists(),
            "symlink target was unexpectedly created"
        );
        Ok(())
    }

    // unlink_at: removes a regular file and confirms it is gone.
    #[tokio::test]
    async fn unlink_at_removes_file() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        // "0.txt" exists in the fixture
        root.unlink_at(OsStr::new("0.txt")).await?;
        // afterwards child() must fail with ENOENT
        let err = root.child(OsStr::new("0.txt")).await.unwrap_err();
        assert_eq!(
            err.raw_os_error(),
            Some(libc::ENOENT),
            "expected ENOENT after unlink, got {err:#}"
        );
        Ok(())
    }

    // unlink_at: removes the symlink itself, not its target.
    #[tokio::test]
    async fn unlink_at_on_symlink_removes_link_not_target() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        // create a sentinel file with content, then symlink to it
        tokio::fs::write(tmp.join("foo/sentinel.txt"), b"alive").await?;
        tokio::fs::symlink("sentinel.txt", tmp.join("foo/lnk")).await?;
        // unlink the link
        root.unlink_at(OsStr::new("lnk")).await?;
        // link is gone
        let err = root.child(OsStr::new("lnk")).await.unwrap_err();
        assert_eq!(
            err.raw_os_error(),
            Some(libc::ENOENT),
            "expected ENOENT for removed link, got {err:#}"
        );
        // sentinel target still exists with content
        let content = tokio::fs::read(tmp.join("foo/sentinel.txt")).await?;
        assert_eq!(content, b"alive", "sentinel.txt was unexpectedly removed");
        Ok(())
    }

    // rmdir_at: removes an empty directory; rejects non-empty (ENOTEMPTY) and a
    // regular file (ENOTDIR).
    #[tokio::test]
    async fn rmdir_at_removes_empty_dir_and_rejects_nonempty() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        // create an empty subdirectory and remove it
        tokio::fs::create_dir(tmp.join("foo/empty_sub")).await?;
        root.rmdir_at(OsStr::new("empty_sub")).await?;
        let err = root.child(OsStr::new("empty_sub")).await.unwrap_err();
        assert_eq!(
            err.raw_os_error(),
            Some(libc::ENOENT),
            "expected ENOENT after rmdir, got {err:#}"
        );
        // "bar" is non-empty in the fixture → ENOTEMPTY
        let err = root.rmdir_at(OsStr::new("bar")).await.unwrap_err();
        assert_eq!(
            err.raw_os_error(),
            Some(libc::ENOTEMPTY),
            "expected ENOTEMPTY for non-empty dir, got {err:#}"
        );
        // "0.txt" is a regular file → ENOTDIR
        let err = root.rmdir_at(OsStr::new("0.txt")).await.unwrap_err();
        assert_eq!(
            err.raw_os_error(),
            Some(libc::ENOTDIR),
            "expected ENOTDIR for regular file, got {err:#}"
        );
        Ok(())
    }

    // symlink_at: creates a symlink and returns a Handle with kind Symlink;
    // read_link_at then returns the original target path.
    #[tokio::test]
    async fn symlink_at_creates_link_and_returns_pinned_handle() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let target = std::path::Path::new("some/arbitrary/target");
        let handle = root.symlink_at(OsStr::new("mylink"), target).await?;
        assert_eq!(
            handle.kind(),
            EntryKind::Symlink,
            "symlink_at must return a Symlink handle"
        );
        // read_link_at must return the same target
        let read_back = root.read_link_at(OsStr::new("mylink")).await?;
        assert_eq!(
            read_back, target,
            "read_link_at returned wrong target: {read_back:?}"
        );
        Ok(())
    }

    // read_link_handle reads the target inode-exact from the pinned O_PATH symlink handle (the
    // empty-path readlinkat form), so the target pairs with `handle.meta()` from the SAME fd. A
    // non-symlink handle is rejected (EINVAL).
    #[tokio::test]
    async fn read_link_handle_reads_target_from_pinned_handle() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        let target = std::path::Path::new("some/arbitrary/target");
        tokio::fs::symlink(target, tmp.join("foo/mylink")).await?;
        // classify the link, then read its target through that same pinned handle.
        let handle = root.child(OsStr::new("mylink")).await?;
        assert_eq!(handle.kind(), EntryKind::Symlink);
        let read_back = read_link_handle(&handle, congestion::Side::Source).await?;
        assert_eq!(read_back, target, "wrong target: {read_back:?}");
        // a non-symlink handle (a regular file) is rejected (the empty-path readlinkat form requires
        // a symlink fd; the kernel returns an error rather than a target). Callers only ever invoke
        // this on a Symlink-classified handle, so this is the defensive path.
        let file_handle = root.child(OsStr::new("0.txt")).await?;
        assert!(
            read_link_handle(&file_handle, congestion::Side::Source)
                .await
                .is_err(),
            "read_link_handle on a non-symlink must fail"
        );
        Ok(())
    }

    // Handle::read_symlink returns target AND metadata from the one pinned O_PATH fd, so they are a
    // faithful pair (the symlink analogue of open_file_read).
    #[tokio::test]
    async fn read_symlink_returns_target_and_meta_from_one_handle() -> anyhow::Result<()> {
        use crate::preserve::Metadata as _;
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        let target = std::path::Path::new("some/target");
        tokio::fs::symlink(target, tmp.join("foo/lnk")).await?;
        let handle = root.child(OsStr::new("lnk")).await?;
        let (read_target, meta) = handle.read_symlink(congestion::Side::Source).await?;
        assert_eq!(read_target, target);
        // metadata is the symlink's own, from the same handle.
        assert_eq!(meta.uid(), handle.meta().uid());
        assert_eq!(meta.mtime(), handle.meta().mtime());
        Ok(())
    }

    // Dir::meta fstats the directory's own held fd (the fd whose contents we enumerate).
    #[tokio::test]
    async fn dir_meta_returns_opened_dir_fstat() -> anyhow::Result<()> {
        use crate::preserve::Metadata as _;
        let tmp = testutils::setup_test_dir().await?;
        let bar = Dir::open_root_dir(&tmp.join("foo/bar"), false, congestion::Side::Source).await?;
        let meta = bar.meta().await?;
        let std_meta = std::fs::metadata(tmp.join("foo/bar"))?;
        // `meta.uid()` resolves via preserve::Metadata (the only trait FileMeta implements);
        // fully-qualify the std::fs::Metadata side, which implements both that trait and MetadataExt.
        assert_eq!(meta.uid(), std::os::unix::fs::MetadataExt::uid(&std_meta));
        assert_eq!(meta.gid(), std::os::unix::fs::MetadataExt::gid(&std_meta));
        Ok(())
    }

    #[test]
    fn classification_mtime_preserves_fractional_seconds_across_the_epoch() -> anyhow::Result<()> {
        use std::time::{Duration, UNIX_EPOCH};
        let mut meta = FileMeta::from_stat(&fstat(tempfile::tempfile()?)?);
        for (seconds, nanos, expected) in [
            (-1, 999_999_999, UNIX_EPOCH - Duration::from_nanos(1)),
            (0, 1, UNIX_EPOCH + Duration::from_nanos(1)),
            (1, 250_000_000, UNIX_EPOCH + Duration::from_millis(1250)),
        ] {
            meta.mtime = seconds;
            meta.mtime_nsec = nanos;
            assert_eq!(meta.modified()?, expected);
        }
        meta.mtime_nsec = 1_000_000_000;
        assert_eq!(
            meta.modified().unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        Ok(())
    }

    // hard_link_at: creates a hard link sharing the same inode.
    #[tokio::test]
    async fn hard_link_at_creates_hardlink() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        // use two subdirs as src and dst Dir handles
        tokio::fs::create_dir(tmp.join("foo/src_sub")).await?;
        tokio::fs::create_dir(tmp.join("foo/dst_sub")).await?;
        tokio::fs::write(tmp.join("foo/src_sub/orig.txt"), b"hardlink test").await?;

        let src =
            Dir::open_root_dir(&tmp.join("foo/src_sub"), false, congestion::Side::Source).await?;
        let dst = Dir::open_root_dir(
            &tmp.join("foo/dst_sub"),
            false,
            congestion::Side::Destination,
        )
        .await?;

        src.hard_link_at(OsStr::new("orig.txt"), &dst, OsStr::new("link.txt"))
            .await?;

        // both handles must exist and share the same inode
        let orig_handle = src.child(OsStr::new("orig.txt")).await?;
        let link_handle = dst.child(OsStr::new("link.txt")).await?;
        assert_eq!(orig_handle.kind(), EntryKind::File, "orig must be a file");
        assert_eq!(link_handle.kind(), EntryKind::File, "link must be a file");
        assert_eq!(
            orig_handle.ino(),
            link_handle.ino(),
            "hard link must share the inode"
        );
        Ok(())
    }

    // hard_link_at: when the source name is a symlink, linkat with flags=0 does
    // NOT follow it — it links the symlink inode itself, so the new entry is also
    // a symlink.
    #[tokio::test]
    async fn hard_link_at_does_not_follow_source_symlink() -> anyhow::Result<()> {
        use std::os::unix::fs::MetadataExt;
        let tmp = testutils::setup_test_dir().await?;
        tokio::fs::create_dir(tmp.join("foo/src_hl")).await?;
        tokio::fs::create_dir(tmp.join("foo/dst_hl")).await?;
        // create a real file and a symlink to it in src_hl
        tokio::fs::write(tmp.join("foo/src_hl/real.txt"), b"target").await?;
        tokio::fs::symlink("real.txt", tmp.join("foo/src_hl/sym.txt")).await?;

        let src =
            Dir::open_root_dir(&tmp.join("foo/src_hl"), false, congestion::Side::Source).await?;
        let dst = Dir::open_root_dir(
            &tmp.join("foo/dst_hl"),
            false,
            congestion::Side::Destination,
        )
        .await?;

        // Linux does not allow hard-linking a symlink without AT_EMPTY_PATH or
        // special capabilities; linkat with flags=0 on a symlink yields EPERM.
        // Verify that the call does NOT silently follow the symlink into real.txt.
        let result = src
            .hard_link_at(OsStr::new("sym.txt"), &dst, OsStr::new("new_link.txt"))
            .await;
        match result {
            Ok(()) => {
                // If it succeeded (some kernels/configs allow it), the new entry
                // must be a symlink — NOT a hard link to the underlying file.
                let new_handle = dst.child(OsStr::new("new_link.txt")).await?;
                assert_eq!(
                    new_handle.kind(),
                    EntryKind::Symlink,
                    "hard_link_at must link the symlink itself, not its target"
                );
                // and real.txt must still have link-count 1 (no new hard link)
                let real_meta = std::fs::metadata(tmp.join("foo/src_hl/real.txt"))?;
                assert_eq!(
                    real_meta.nlink(),
                    1,
                    "real.txt must not gain a new hard link"
                );
            }
            Err(ref e) if e.raw_os_error() == Some(libc::EPERM) => {
                // expected on most Linux configurations; the important thing is
                // that it did NOT follow the symlink and link real.txt.
                // real.txt must still have exactly 1 hard link.
                let real_meta = std::fs::metadata(tmp.join("foo/src_hl/real.txt"))?;
                assert_eq!(
                    real_meta.nlink(),
                    1,
                    "real.txt must not gain a new hard link"
                );
            }
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "unexpected error from hard_link_at on symlink: {e:#}"
                ));
            }
        }
        Ok(())
    }

    // hard_link_handle_at links the exact inode the classified Handle pins, immune to a concurrent
    // source-name swap. The deterministic swap occurs after classification but before the link.
    //
    // the decoy is a different regular file with different content placed at the same name. A
    // by-name link would re-resolve `name` and link the decoy; `hard_link_handle_at` links the pinned
    // original inode regardless.
    #[tokio::test]
    async fn hard_link_handle_at_links_pinned_inode_after_name_swap() -> anyhow::Result<()> {
        use std::os::unix::fs::MetadataExt;
        let tmp = testutils::create_temp_dir().await?;
        tokio::fs::create_dir(tmp.join("src")).await?;
        tokio::fs::create_dir(tmp.join("dst")).await?;
        tokio::fs::write(tmp.join("src/entry"), b"ORIGINAL").await?;
        let orig_ino = tokio::fs::metadata(tmp.join("src/entry")).await?.ino();

        let src = Dir::open_root_dir(&tmp.join("src"), false, congestion::Side::Source).await?;
        let dst =
            Dir::open_root_dir(&tmp.join("dst"), false, congestion::Side::Destination).await?;
        // classify `entry` — pins the ORIGINAL regular-file inode via O_PATH.
        let handle = src.child(OsStr::new("entry")).await?;
        assert_eq!(handle.kind(), EntryKind::File);

        // SWAP `entry` to a DIFFERENT regular file (the decoy) before linking. We keep
        // the original inode alive only through `handle` (its directory entry is gone),
        // mimicking an attacker renaming a decoy over the source name.
        tokio::fs::write(tmp.join("src/decoy"), b"DECOY_SECRET").await?;
        tokio::fs::rename(tmp.join("src/decoy"), tmp.join("src/entry")).await?;
        let decoy_ino = tokio::fs::metadata(tmp.join("src/entry")).await?.ino();
        assert_ne!(orig_ino, decoy_ino, "decoy must be a different inode");

        // inode-exact link: either links the ORIGINAL pinned inode, or fails closed.
        match dst
            .hard_link_handle_at(Arc::new(handle.into_link_source()), OsStr::new("linked"))
            .await
        {
            Ok(()) => {
                let lm = tokio::fs::symlink_metadata(tmp.join("dst/linked")).await?;
                assert!(
                    lm.file_type().is_file(),
                    "linked entry must be a regular file"
                );
                assert_eq!(
                    lm.ino(),
                    orig_ino,
                    "hard_link_handle_at must link the PINNED original inode, never the \
                     swapped-in decoy (the by-name link would have linked the decoy here)"
                );
                let content = tokio::fs::read_to_string(tmp.join("dst/linked")).await?;
                assert_eq!(
                    content, "ORIGINAL",
                    "must reflect the original inode's content"
                );
                assert_ne!(content, "DECOY_SECRET");
            }
            Err(e) => {
                // fail-closed is acceptable (e.g. the pinned inode's last link was
                // already gone). It must NEVER have linked the decoy.
                assert!(
                    !tmp.join("dst/linked").exists(),
                    "no destination entry may exist when the link failed closed (got {e:#})"
                );
            }
        }
        Ok(())
    }

    // hard_link_handle_at must refuse to hard-link a DIRECTORY (linkat returns EPERM),
    // matching the by-name path — a hard link to a directory is never created.
    #[tokio::test]
    async fn hard_link_handle_at_refuses_directory() -> anyhow::Result<()> {
        let tmp = testutils::create_temp_dir().await?;
        tokio::fs::create_dir(tmp.join("src")).await?;
        tokio::fs::create_dir(tmp.join("dst")).await?;
        tokio::fs::create_dir(tmp.join("src/adir")).await?;
        let src = Dir::open_root_dir(&tmp.join("src"), false, congestion::Side::Source).await?;
        let dst =
            Dir::open_root_dir(&tmp.join("dst"), false, congestion::Side::Destination).await?;
        let dir_handle = src.child(OsStr::new("adir")).await?;
        assert_eq!(dir_handle.kind(), EntryKind::Dir);
        let result = dst
            .hard_link_handle_at(
                Arc::new(dir_handle.into_link_source()),
                OsStr::new("linked_dir"),
            )
            .await;
        assert!(
            result.is_err(),
            "hard_link_handle_at must refuse to hard-link a directory"
        );
        assert!(
            !tmp.join("dst/linked_dir").exists(),
            "no destination entry may be created for a directory hard link"
        );
        Ok(())
    }

    // classify a regular file, then swap the source name to a FIFO before linking. A by-name
    // `linkat(flags=0)` would re-resolve the name and hard-link the FIFO, surfacing a special at the
    // destination that rlink reports as a hard-linked file. The inode-exact link must instead link
    // the pinned regular file or fail closed, so the destination is never special.
    #[tokio::test]
    async fn hard_link_handle_at_never_links_swapped_in_fifo() -> anyhow::Result<()> {
        use std::os::unix::fs::FileTypeExt;
        let tmp = testutils::create_temp_dir().await?;
        tokio::fs::create_dir(tmp.join("src")).await?;
        tokio::fs::create_dir(tmp.join("dst")).await?;
        tokio::fs::write(tmp.join("src/entry"), b"REALFILE").await?;
        let src = Dir::open_root_dir(&tmp.join("src"), false, congestion::Side::Source).await?;
        let dst =
            Dir::open_root_dir(&tmp.join("dst"), false, congestion::Side::Destination).await?;
        // classify `entry` — pins the regular-file inode.
        let handle = src.child(OsStr::new("entry")).await?;
        assert_eq!(handle.kind(), EntryKind::File);
        // swap `entry` to a FIFO (keep the regular inode alive only via the handle).
        tokio::fs::remove_file(tmp.join("src/entry")).await?;
        nix::unistd::mkfifo(
            &tmp.join("src/entry"),
            nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
        )?;
        match dst
            .hard_link_handle_at(Arc::new(handle.into_link_source()), OsStr::new("linked"))
            .await
        {
            Ok(()) => {
                let lm = tokio::fs::symlink_metadata(tmp.join("dst/linked")).await?;
                assert!(
                    lm.file_type().is_file(),
                    "linked entry must be the pinned regular file, never the swapped-in FIFO"
                );
                assert!(
                    !lm.file_type().is_fifo(),
                    "the destination must never be a special (the by-name link would link the FIFO)"
                );
                let content = tokio::fs::read_to_string(tmp.join("dst/linked")).await?;
                assert_eq!(content, "REALFILE");
            }
            Err(_) => {
                // fail-closed is acceptable; nothing may be left at the destination.
                assert!(
                    !tmp.join("dst/linked").exists(),
                    "no destination entry may exist when the link failed closed"
                );
            }
        }
        Ok(())
    }

    // hard_link_handle_at on a STABLE regular file links exactly like the by-name path
    // did (same inode, same content) — the happy path is unchanged.
    #[tokio::test]
    async fn hard_link_handle_at_stable_file_happy_path() -> anyhow::Result<()> {
        let tmp = testutils::create_temp_dir().await?;
        tokio::fs::create_dir(tmp.join("src")).await?;
        tokio::fs::create_dir(tmp.join("dst")).await?;
        tokio::fs::write(tmp.join("src/f"), b"STABLE").await?;
        let src = Dir::open_root_dir(&tmp.join("src"), false, congestion::Side::Source).await?;
        let dst =
            Dir::open_root_dir(&tmp.join("dst"), false, congestion::Side::Destination).await?;
        let LinkChild::File(file) = src.child_for_link(OsStr::new("f")).await? else {
            anyhow::bail!("expected a regular link source");
        };
        dst.hard_link_handle_at(Arc::new(file), OsStr::new("f_link"))
            .await?;
        let orig = src.child(OsStr::new("f")).await?;
        let linked = dst.child(OsStr::new("f_link")).await?;
        assert_eq!(linked.kind(), EntryKind::File);
        assert_eq!(orig.ino(), linked.ino(), "hard link must share the inode");
        let content = tokio::fs::read_to_string(tmp.join("dst/f_link")).await?;
        assert_eq!(content, "STABLE");
        Ok(())
    }

    #[tokio::test]
    async fn link_classification_preserves_symlink_metadata() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let dir = Dir::open_root_dir(root.path(), false, congestion::Side::Source).await?;
        std::os::unix::fs::symlink("target", root.path().join("entry"))?;
        let LinkChild::Other(handle) = dir.child_for_link(OsStr::new("entry")).await? else {
            anyhow::bail!("classified a symlink as a regular hard-link source");
        };
        let (target, meta) = handle.read_symlink(congestion::Side::Source).await?;
        assert_eq!(target, Path::new("target"));
        assert_eq!(meta.size(), 6);
        Ok(())
    }

    #[test]
    fn link_classification_recovers_identity_when_statx_is_unavailable() -> anyhow::Result<()> {
        use std::os::unix::fs::MetadataExt;
        let file = tempfile::tempfile()?;
        let meta = file.metadata()?;
        let identity = (meta.dev(), meta.ino());
        let LinkChild::File(source) =
            LinkChild::from_statx(file.into(), &Err(rustix::io::Errno::NOSYS))?
        else {
            anyhow::bail!("expected a regular link source");
        };
        assert_eq!(source.identity, identity);
        Ok(())
    }

    #[test]
    fn link_classification_uses_full_stat_when_inode_is_missing() -> anyhow::Result<()> {
        use rustix::fs::{AtFlags, StatxFlags, statx};
        use std::os::unix::fs::MetadataExt;
        let file = tempfile::tempfile()?;
        let meta = file.metadata()?;
        let partial = statx(&file, c"", AtFlags::EMPTY_PATH, LinkChild::FIELDS).map(|mut st| {
            st.stx_mask &= !StatxFlags::INO.bits();
            st.stx_ino = 0;
            st
        });
        let LinkChild::File(source) = LinkChild::from_statx(file.into(), &partial)? else {
            anyhow::bail!("expected a regular link source");
        };
        assert_eq!(source.identity, (meta.dev(), meta.ino()));
        Ok(())
    }

    // ── fd-based metadata application ───────────────────────────────────────

    #[test]
    fn a_copied_file_is_closed_by_the_blocking_job_that_sets_its_metadata() -> anyhow::Result<()> {
        // a close can wait for the filesystem: NFSv4 sends CLOSE and waits for the reply. It must
        // not run on the thread that polls the copy. With one blocking thread the jobs run in the
        // order they were queued, which lets this test see the descriptor after the metadata job
        // and before its future is polled again
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?;
        runtime.block_on(async {
            let tmp = tempfile::tempdir()?;
            let source = tmp.path().join("source");
            std::fs::write(&source, b"payload")?;
            let source_meta = std::fs::metadata(&source)?;
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
            let file = root.create_file(OsStr::new("destination")).await?;
            let identity = testutils::FdIdentityProbe::capture(file.as_raw_fd())?;
            // hold the only blocking thread, so that the metadata job waits in the queue
            let (release, held) = std::sync::mpsc::channel::<()>();
            let holder = tokio::task::spawn_blocking(move || held.recv());
            let preserve = crate::preserve::preserve_none();
            let mut applying = Box::pin(set_file_metadata_owned(
                &preserve,
                &source_meta,
                None,
                file.into(),
                congestion::Side::Destination,
            ));
            for _ in 0..64 {
                assert!(
                    futures::poll!(applying.as_mut()).is_pending(),
                    "the metadata call finished without its blocking job"
                );
                tokio::task::yield_now().await;
            }
            assert!(
                !identity.original_is_closed()?,
                "closed before the metadata job ran"
            );
            // queued behind the metadata job: when this one has run, that one is done
            let after = tokio::task::spawn_blocking(|| ());
            release.send(())?;
            holder.await??;
            after.await?;
            assert!(
                identity.original_is_closed()?,
                "the metadata job left the descriptor open for the thread that polls its future"
            );
            applying.await?;
            Ok(())
        })
    }

    #[tokio::test]
    async fn owned_file_metadata_follows_the_created_inode_after_name_replacement()
    -> anyhow::Result<()> {
        use std::io::Write as _;
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        let tmp = tempfile::tempdir()?;
        let source = tmp.path().join("source");
        std::fs::write(&source, b"source")?;
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o751))?;
        filetime::set_file_times(
            &source,
            filetime::FileTime::from_unix_time(1_000_000_000, 123_456_789),
            filetime::FileTime::from_unix_time(1_000_000_500, 987_654_321),
        )?;
        let source_meta = std::fs::metadata(&source)?;
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
        let path = tmp.path().join("destination");
        let saved = tmp.path().join("saved-destination");
        let mut file = root.create_file(OsStr::new("destination")).await?;
        file.write_all(b"copied payload")?;
        let created = file.metadata()?;
        let identity = testutils::FdIdentityProbe::capture(file.as_raw_fd())?;
        std::fs::rename(&path, &saved)?;
        std::fs::write(&path, b"replacement")?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640))?;
        let replacement_before = std::fs::metadata(&path)?;
        set_file_metadata_owned(
            &crate::preserve::preserve_all(),
            &source_meta,
            None,
            file.into(),
            congestion::Side::Destination,
        )
        .await?;
        assert!(
            identity.original_is_closed()?,
            "metadata retained its consumed descriptor"
        );
        let applied = std::fs::metadata(&saved)?;
        assert_eq!(
            (applied.dev(), applied.ino()),
            (created.dev(), created.ino())
        );
        assert_eq!(applied.permissions().mode() & 0o7777, 0o751);
        assert_eq!(
            std::os::unix::fs::MetadataExt::uid(&applied),
            std::os::unix::fs::MetadataExt::uid(&source_meta)
        );
        assert_eq!(
            std::os::unix::fs::MetadataExt::gid(&applied),
            std::os::unix::fs::MetadataExt::gid(&source_meta)
        );
        assert_eq!(
            std::os::unix::fs::MetadataExt::atime(&applied),
            1_000_000_000
        );
        assert_eq!(
            std::os::unix::fs::MetadataExt::atime_nsec(&applied),
            123_456_789
        );
        assert_eq!(
            std::os::unix::fs::MetadataExt::mtime(&applied),
            1_000_000_500
        );
        assert_eq!(
            std::os::unix::fs::MetadataExt::mtime_nsec(&applied),
            987_654_321
        );
        let replacement_after = std::fs::metadata(&path)?;
        assert_eq!(
            (replacement_after.dev(), replacement_after.ino()),
            (replacement_before.dev(), replacement_before.ino())
        );
        assert_eq!(
            replacement_after.permissions().mode(),
            replacement_before.permissions().mode()
        );
        assert_eq!(
            std::os::unix::fs::MetadataExt::mtime(&replacement_after),
            std::os::unix::fs::MetadataExt::mtime(&replacement_before)
        );
        assert_eq!(
            std::os::unix::fs::MetadataExt::mtime_nsec(&replacement_after),
            std::os::unix::fs::MetadataExt::mtime_nsec(&replacement_before)
        );
        assert_eq!(std::fs::read(&saved)?, b"copied payload");
        assert_eq!(std::fs::read(&path)?, b"replacement");
        Ok(())
    }

    async fn assert_cancelled_owned_operation_keeps_resources<Fut, T, O>(
        file: std::fs::File,
        path: &Path,
        resource: throttle::Resource,
        operation: impl FnOnce(std::fs::File) -> Fut + Send + 'static,
        observe_while_gated: impl FnOnce() -> O,
    ) -> anyhow::Result<O>
    where
        Fut: std::future::Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        use futures::FutureExt as _;
        let identity = testutils::FdIdentityProbe::capture(file.as_raw_fd())?;
        let gate = testutils::BlockingPathGate::install(path);
        let limits = testutils::AdmissionLimit::new().await;
        limits.set_files_in_flight(1);
        limits.set_max_ops_in_flight(resource, 1);
        let guard = throttle::open_file_permit().await;
        let task = tokio::spawn(with_fd_admission(guard.admission(), async move {
            let _guard = guard;
            operation(file).await
        }));
        let mut next_operation = Box::pin(throttle::ops_in_flight_permit(resource));
        let (observations, (acquired_operation, observed)) = testutils::cancel_at_blocking_path(
            limits,
            gate,
            task,
            std::time::Duration::from_secs(20),
            |_| {
                (
                    next_operation.as_mut().now_or_never(),
                    observe_while_gated(),
                )
            },
        )
        .await?;
        let operation_retained = acquired_operation.is_none();
        let permit = match acquired_operation {
            Some(permit) => permit,
            None => tokio::time::timeout(std::time::Duration::from_secs(5), next_operation).await?,
        };
        drop(permit);
        assert!(observations.waiter_was_cancelled);
        assert!(observations.admission_was_retained_while_work_gated);
        assert!(observations.fd_was_open_while_work_gated);
        assert!(
            operation_retained,
            "started work released its operation permit after cancellation"
        );
        assert_eq!(observations.final_hit_count, 1);
        assert!(
            identity.original_is_closed()?,
            "started work returned capacity before closing its owned descriptor"
        );
        Ok(observed)
    }

    #[tokio::test]
    async fn cancelled_owned_acl_read_retains_source_and_permits_until_started_work_finishes()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("source");
        std::fs::write(&path, b"payload")?;
        let file = std::fs::File::open(&path)?;
        assert_cancelled_owned_operation_keeps_resources(
            file,
            &path,
            throttle::Resource::meta(throttle::Side::Source, throttle::MetadataOp::Stat),
            |file| read_acls_owned(file, congestion::Side::Source, false),
            || (),
        )
        .await
    }

    #[tokio::test]
    async fn cancelled_owned_metadata_waiting_for_admission_closes_the_file_without_widening()
    -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;
        let tmp = tempfile::tempdir()?;
        let source = tmp.path().join("source");
        std::fs::write(&source, b"source")?;
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o755))?;
        let source_meta = std::fs::metadata(&source)?;
        let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
        let path = tmp.path().join("destination");
        let file = root.create_file(OsStr::new("destination")).await?;
        let identity = testutils::FdIdentityProbe::capture(file.as_raw_fd())?;
        let limits = testutils::AdmissionLimit::new().await;
        limits.set_files_in_flight(1);
        let resource =
            throttle::Resource::meta(throttle::Side::Destination, throttle::MetadataOp::Chmod);
        limits.set_max_ops_in_flight(resource, 1);
        let occupied = throttle::ops_in_flight_permit(resource).await;
        let guard = throttle::open_file_permit().await;
        let admission = guard.admission();
        let mut work = Box::pin(with_fd_admission(admission, async move {
            let _guard = guard;
            set_file_metadata_owned(
                &crate::preserve::preserve_all(),
                &source_meta,
                None,
                file.into(),
                congestion::Side::Destination,
            )
            .await
        }));
        let waiting = futures::poll!(work.as_mut()).is_pending();
        let fd_retained = !identity.original_is_closed()?;
        let mut next_file = Box::pin(throttle::open_file_permit());
        assert!(
            futures::poll!(next_file.as_mut()).is_pending(),
            "waiting metadata released file admission"
        );
        drop(work);
        let closed = identity.original_is_closed()?;
        let file_permit =
            tokio::time::timeout(std::time::Duration::from_secs(5), next_file).await?;
        drop(file_permit);
        drop(occupied);
        assert!(
            waiting,
            "metadata did not wait for its occupied operation permit"
        );
        assert!(fd_retained);
        assert!(
            closed,
            "cancelled metadata admission retained its owned descriptor"
        );
        assert_eq!(
            std::fs::metadata(path)?.permissions().mode() & 0o7777,
            DST_FILE_CREATE_MODE
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_owned_metadata_retains_the_file_and_permits_until_started_work_finishes()
    -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;
        for stage in [None, Some("before-timestamp")] {
            let tmp = tempfile::tempdir()?;
            let source = tmp.path().join("source");
            std::fs::write(&source, b"source")?;
            std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o755))?;
            filetime::set_file_mtime(
                &source,
                filetime::FileTime::from_unix_time(1_000_000_000, 123),
            )?;
            let source_meta = std::fs::metadata(&source)?;
            let root = Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
            let path = tmp.path().join("destination");
            let file = root.create_file(OsStr::new("destination")).await?;
            let before = filetime::FileTime::from_last_modification_time(&file.metadata()?);
            assert_ne!(
                before,
                filetime::FileTime::from_last_modification_time(&source_meta)
            );
            let gate_path = stage.map_or_else(|| path.clone(), |stage| path.join(stage));
            let mode_while_gated = assert_cancelled_owned_operation_keeps_resources(
                file,
                &gate_path,
                throttle::Resource::meta(throttle::Side::Destination, throttle::MetadataOp::Chmod),
                async move |file| {
                    set_file_metadata_owned(
                        &crate::preserve::preserve_all(),
                        &source_meta,
                        None,
                        file.into(),
                        congestion::Side::Destination,
                    )
                    .await
                },
                || std::fs::metadata(&path).map(|meta| meta.permissions().mode() & 0o7777),
            )
            .await?;
            assert_eq!(mode_while_gated?, DST_FILE_CREATE_MODE);
            let after = std::fs::metadata(&path)?;
            assert_eq!(after.permissions().mode() & 0o7777, DST_FILE_CREATE_MODE);
            assert_eq!(
                filetime::FileTime::from_last_modification_time(&after),
                before
            );
        }
        Ok(())
    }

    #[test]
    fn preserved_metadata_yields_to_admitted_work_without_charging_rate_twice() -> anyhow::Result<()>
    {
        use futures::FutureExt as _;
        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?
            .block_on(async {
                let tmp = tempfile::tempdir()?;
                let root =
                    Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination).await?;
                let file = root.create_file(OsStr::new("destination")).await?;
                let meta = file.metadata()?;
                let mut gate = testutils::BlockingPathGate::install(tmp.path().join("destination"));
                let limits = testutils::AdmissionLimit::new().await;
                limits.set_max_ops_in_flight(
                    throttle::Resource::meta(
                        throttle::Side::Destination,
                        throttle::MetadataOp::Chmod,
                    ),
                    1,
                );
                // exactly four tokens: three preserved metadata syscalls and one competing job.
                throttle::init_ops_tokens(4);
                let samples = Arc::new(congestion::testing::CollectingSink::new());
                congestion::install_sample_sink(samples.clone());
                let submissions = testutils::BlockingSubmissions::start();
                let task = tokio::spawn(async move {
                    set_file_metadata_owned(
                        &crate::preserve::preserve_all(),
                        &meta,
                        None,
                        file.into(),
                        congestion::Side::Destination,
                    )
                    .await
                });
                tokio::time::timeout(std::time::Duration::from_secs(5), gate.wait_started())
                    .await??;
                let mut competitor = Box::pin(run_metadata_probed_blocking(
                    congestion::Side::Destination,
                    congestion::MetadataOp::Chmod,
                    || Ok(()),
                ));
                let waiting = futures::poll!(competitor.as_mut()).is_pending();
                gate.release_all();
                let joined = async { tokio::join!(task, competitor) };
                tokio::pin!(joined);
                let outcome =
                    tokio::time::timeout(std::time::Duration::from_secs(5), joined.as_mut()).await;
                if outcome.is_err() {
                    // disabling the rate flag alone does not wake an already parked consumer.
                    // replace its epoch before quiescing, so a double-charge fails instead of hangs.
                    throttle::init_ops_tokens(0);
                    limits.quiesce(joined).await;
                }
                let (copy, other) = outcome?;
                copy??;
                other?;
                assert!(
                    waiting,
                    "competing operation must join the concurrency queue first"
                );
                assert_eq!(samples.metadata_count(), 4);
                assert_eq!(
                    submissions.count(),
                    4,
                    "a pending timestamp must yield the only worker"
                );
                assert!(
                    throttle::get_ops_token().now_or_never().is_none(),
                    "each operation must consume exactly one token"
                );
                Ok(())
            })
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "multi-barrier cancellation test keeping fd-close and admission-release ordering visible"
    )]
    fn cancelled_pending_timestamp_closes_its_file_before_releasing_admission() -> anyhow::Result<()>
    {
        use std::os::unix::fs::PermissionsExt as _;
        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?
            .block_on(async {
                for rate_limited in [true, false] {
                    for cancel_on_worker in [true, false] {
                        let tmp = tempfile::tempdir()?;
                        let source = tmp.path().join("source");
                        std::fs::write(&source, b"source")?;
                        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o751))?;
                        filetime::set_file_mtime(
                            &source,
                            filetime::FileTime::from_unix_time(1_000_000_000, 123),
                        )?;
                        let source_meta = std::fs::metadata(&source)?;
                        let root =
                            Dir::open_root_dir(tmp.path(), false, congestion::Side::Destination)
                                .await?;
                        let path = tmp.path().join("destination");
                        let file = root.create_file(OsStr::new("destination")).await?;
                        let before =
                            filetime::FileTime::from_last_modification_time(&file.metadata()?);
                        let identity = testutils::FdIdentityProbe::capture(file.as_raw_fd())?;
                        let mut chown = testutils::BlockingPathGate::install(&path);
                        let mut timestamp =
                            testutils::BlockingPathGate::install(path.join("pending-timestamp"));
                        let limits = testutils::AdmissionLimit::new().await;
                        limits.set_files_in_flight(1);
                        let resource = throttle::Resource::meta(
                            throttle::Side::Destination,
                            throttle::MetadataOp::Chmod,
                        );
                        limits.set_max_ops_in_flight(resource, 1);
                        if rate_limited {
                            throttle::init_ops_tokens(1);
                        }
                        let guard = throttle::open_file_permit().await;
                        let mut task = Box::pin(with_fd_admission(guard.admission(), async move {
                            let _guard = guard;
                            set_file_metadata_owned(
                                &crate::preserve::preserve_all(),
                                &source_meta,
                                None,
                                file.into(),
                                congestion::Side::Destination,
                            )
                            .await
                        }));
                        assert!(futures::poll!(task.as_mut()).is_pending());
                        tokio::time::timeout(
                            std::time::Duration::from_secs(5),
                            chown.wait_started(),
                        )
                        .await??;
                        let mut competitor = Box::pin(throttle::ops_in_flight_permit(resource));
                        if !rate_limited {
                            assert!(futures::poll!(competitor.as_mut()).is_pending());
                        }
                        chown.release_all();
                        let occupied = if rate_limited {
                            None
                        } else {
                            Some(competitor.await)
                        };
                        tokio::time::timeout(
                            std::time::Duration::from_secs(5),
                            timestamp.wait_started(),
                        )
                        .await??;
                        if !cancel_on_worker {
                            timestamp.release_all();
                            tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                timestamp.wait_completed(),
                            )
                            .await??;
                            // the sole worker's barrier proves the pending admission was returned;
                            // poll the caller again so cancellation now drops its async gate wait.
                            tokio::task::spawn_blocking(|| ()).await?;
                            assert!(futures::poll!(task.as_mut()).is_pending());
                        }
                        let mut next_file = Box::pin(throttle::open_file_permit());
                        assert!(futures::poll!(next_file.as_mut()).is_pending());
                        assert!(!identity.original_is_closed()?);
                        drop(task);
                        if cancel_on_worker {
                            assert!(!identity.original_is_closed()?);
                            assert!(futures::poll!(next_file.as_mut()).is_pending());
                        }
                        timestamp.release_all();
                        let next =
                            tokio::time::timeout(std::time::Duration::from_secs(5), next_file)
                                .await?;
                        assert!(
                            identity.original_is_closed()?,
                            "capacity returned before the pending fd closed"
                        );
                        drop(next);
                        drop(occupied);
                        let after = std::fs::metadata(&path)?;
                        assert_eq!(after.permissions().mode() & 0o7777, DST_FILE_CREATE_MODE);
                        assert_eq!(
                            filetime::FileTime::from_last_modification_time(&after),
                            before
                        );
                    }
                }
                anyhow::Ok(())
            })
    }

    // set_file_metadata_owned: applying owner/mode/time from a source FileMeta to an
    // already-open destination fd must reflect on the destination file: masked
    // mode, mtime, and (where testable) uid/gid all match the source.
    #[tokio::test]
    async fn set_file_metadata_owned_applies_owner_mode_time() -> anyhow::Result<()> {
        use std::io::Write;
        // disambiguate below: both preserve::Metadata and std MetadataExt are in scope
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let tmp = testutils::setup_test_dir().await?;
        // source file with a distinctive mode and a known, old mtime
        let src_path = tmp.join("foo/src_meta.txt");
        tokio::fs::write(&src_path, b"source").await?;
        std::fs::set_permissions(&src_path, std::fs::Permissions::from_mode(0o741))?;
        let src_mtime = filetime::FileTime::from_unix_time(1_000_000_000, 123_456_789);
        filetime::set_file_mtime(&src_path, src_mtime)?;
        filetime::set_file_atime(
            &src_path,
            filetime::FileTime::from_unix_time(1_000_000_500, 0),
        )?;

        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        // snapshot the source metadata via a Handle (the realistic source flow)
        let src_handle = root.child(OsStr::new("src_meta.txt")).await?;
        let src_meta = src_handle.meta().clone();

        // create the destination file and write some content into it
        let mut dst_file = root.create_file(OsStr::new("dst_meta.txt")).await?;
        dst_file.write_all(b"destination")?;
        dst_file.flush()?;

        // apply source metadata to the already-open dst fd; preserve everything
        let settings = crate::preserve::preserve_all();
        let limits = testutils::AdmissionLimit::new().await;
        limits.set_max_ops_in_flight(
            throttle::Resource::meta(throttle::Side::Destination, throttle::MetadataOp::Chmod),
            1,
        );
        let submissions = testutils::BlockingSubmissions::start();
        let samples = Arc::new(congestion::testing::CollectingSink::new());
        congestion::install_sample_sink(samples.clone());
        set_file_metadata_owned(
            &settings,
            &src_meta,
            None,
            dst_file.into(),
            congestion::Side::Destination,
        )
        .await?;

        // re-stat the destination and assert mode (masked to 0o7777), mtime
        let dst_md = std::fs::metadata(tmp.join("foo/dst_meta.txt"))?;
        assert_eq!(
            dst_md.permissions().mode() & 0o7777,
            0o741,
            "destination mode mismatch"
        );
        // disambiguate: both preserve::Metadata and std MetadataExt are in scope
        assert_eq!(
            MetadataExt::mtime(&dst_md),
            1_000_000_000,
            "mtime seconds mismatch"
        );
        assert_eq!(
            MetadataExt::mtime_nsec(&dst_md),
            123_456_789,
            "mtime nanos mismatch"
        );
        // uid/gid: chown to source's uid/gid (same as current user here) must hold
        assert_eq!(MetadataExt::uid(&dst_md), src_meta.uid(), "uid mismatch");
        assert_eq!(MetadataExt::gid(&dst_md), src_meta.gid(), "gid mismatch");
        assert_eq!(
            samples.metadata_count(),
            3,
            "each syscall needs its own probe"
        );
        assert_eq!(
            submissions.count(),
            2,
            "ownership and timestamps can share a worker"
        );
        Ok(())
    }

    // set_file_metadata_owned: chown before chmod must preserve a setuid bit.
    // An unprivileged fchown (even to the current uid) clears setuid/setgid; doing
    // chown FIRST and chmod AFTER restores it. This test proves that ordering.
    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot change ownership or set-id modes"
    )]
    #[tokio::test]
    async fn set_file_metadata_owned_ordering_preserves_setuid() -> anyhow::Result<()> {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        let tmp = testutils::setup_test_dir().await?;
        // source file with the setuid bit set (0o4755)
        let src_path = tmp.join("foo/setuid_src");
        tokio::fs::write(&src_path, b"x").await?;
        std::fs::set_permissions(&src_path, std::fs::Permissions::from_mode(0o4755))?;

        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let src_handle = root.child(OsStr::new("setuid_src")).await?;
        let src_meta = src_handle.meta().clone();
        assert_eq!(
            src_meta.permissions().mode() & 0o7777,
            0o4755,
            "source setuid bit was not set up correctly"
        );

        // destination starts without the setuid bit
        let mut dst_file = root.create_file(OsStr::new("setuid_dst")).await?;
        dst_file.write_all(b"x")?;
        dst_file.flush()?;

        // preserve_all keeps the full mode (mask 0o7777) AND preserves uid/gid, so
        // the chown runs before the chmod; the setuid bit must survive.
        let settings = crate::preserve::preserve_all();
        set_file_metadata_owned(
            &settings,
            &src_meta,
            None,
            dst_file.into(),
            congestion::Side::Destination,
        )
        .await?;

        let dst_md = std::fs::metadata(tmp.join("foo/setuid_dst"))?;
        assert_eq!(
            dst_md.permissions().mode() & 0o7777,
            0o4755,
            "setuid bit was lost — chown must run before chmod"
        );
        Ok(())
    }

    // set_file_metadata_owned: the widening chmod must be the LAST step. A destination file is created
    // owner-only and this call is the only thing that widens it to the source mode, so a fallible
    // step running AFTER the chmod would publish that final mode — here a setuid one — on a file the
    // copy is about to report as failed. `futimens` is that step. An out-of-range nanosecond field
    // makes it fail deterministically, with no privileged uid or hostile filesystem needed.
    #[tokio::test]
    async fn set_file_metadata_owned_keeps_the_file_owner_only_when_utimens_fails()
    -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        struct RejectedTimestamps;
        impl crate::preserve::Metadata for RejectedTimestamps {
            fn uid(&self) -> u32 {
                // SAFETY: `getuid` has no preconditions and cannot fail.
                unsafe { libc::getuid() }
            }
            fn gid(&self) -> u32 {
                // SAFETY: `getgid` has no preconditions and cannot fail.
                unsafe { libc::getgid() }
            }
            fn atime(&self) -> i64 {
                0
            }
            fn atime_nsec(&self) -> i64 {
                0
            }
            fn mtime(&self) -> i64 {
                0
            }
            // utimensat rejects a nanosecond field outside [0, 999999999] that is neither UTIME_NOW
            // nor UTIME_OMIT with EINVAL.
            fn mtime_nsec(&self) -> i64 {
                2_000_000_000
            }
            fn permissions(&self) -> std::fs::Permissions {
                std::fs::Permissions::from_mode(0o4755)
            }
        }

        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let dst_file = root.create_file(OsStr::new("late_chmod")).await?;
        let dst_path = tmp.join("foo/late_chmod");
        assert_eq!(
            std::fs::metadata(&dst_path)?.permissions().mode() & 0o7777,
            DST_FILE_CREATE_MODE,
            "every destination file starts owner-only"
        );

        // preserve_all: uid/gid so the chown runs first, time so the futimens is reached, and
        // mode_mask 0o7777 so the chmod that must NOT run would have set the setuid bit.
        let error = set_file_metadata_owned(
            &crate::preserve::preserve_all(),
            &RejectedTimestamps,
            None,
            dst_file.into(),
            congestion::Side::Destination,
        )
        .await
        .expect_err("an out-of-range nanosecond field must fail futimens");
        assert_eq!(error.raw_os_error(), Some(libc::EINVAL));

        assert_eq!(
            std::fs::metadata(&dst_path)?.permissions().mode() & 0o7777,
            DST_FILE_CREATE_MODE,
            "a failure during metadata application must not leave the final mode behind"
        );
        Ok(())
    }

    // set_dir_metadata_fd: applying mode/time to a freshly made directory via its
    // Dir fd must reflect on the directory.
    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot change ownership or set-id modes"
    )]
    #[tokio::test]
    async fn set_dir_metadata_fd_applies() -> anyhow::Result<()> {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let tmp = testutils::setup_test_dir().await?;
        // source directory with a distinctive mode and known mtime
        let src_dir_path = tmp.join("foo/src_dir");
        tokio::fs::create_dir(&src_dir_path).await?;
        std::fs::set_permissions(&src_dir_path, std::fs::Permissions::from_mode(0o2750))?;
        filetime::set_file_mtime(
            &src_dir_path,
            filetime::FileTime::from_unix_time(1_111_111_111, 222_000_000),
        )?;

        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let src_handle = root.child(OsStr::new("src_dir")).await?;
        let src_meta = src_handle.meta().clone();

        // create the destination directory and apply metadata via its Dir fd
        let dst_dir = root.make_dir(OsStr::new("dst_dir"), 0o700).await?;
        let settings = crate::preserve::preserve_all();
        set_dir_metadata_fd(&settings, &src_meta, None, &dst_dir).await?;

        let dst_md = std::fs::metadata(tmp.join("foo/dst_dir"))?;
        assert_eq!(
            dst_md.permissions().mode() & 0o7777,
            0o2750,
            "destination dir mode mismatch"
        );
        assert_eq!(
            MetadataExt::mtime(&dst_md),
            1_111_111_111,
            "dir mtime seconds mismatch"
        );
        assert_eq!(
            MetadataExt::mtime_nsec(&dst_md),
            222_000_000,
            "dir mtime nanos mismatch"
        );
        Ok(())
    }

    // set_symlink_metadata_fd: applying time (and owner) to a symlink via its
    // O_PATH Handle must change the LINK's own atime/mtime — NOT the target's
    // mtime. This is the key proof that utimensat(AT_EMPTY_PATH) hit the link.
    #[tokio::test]
    async fn set_symlink_metadata_fd_changes_link_not_target() -> anyhow::Result<()> {
        use std::os::unix::fs::MetadataExt;
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;

        // sentinel target file with a known mtime we must NOT disturb
        let target_path = tmp.join("foo/sentinel_target.txt");
        tokio::fs::write(&target_path, b"keep my mtime").await?;
        let target_mtime = filetime::FileTime::from_unix_time(1_500_000_000, 0);
        filetime::set_file_mtime(&target_path, target_mtime)?;
        let target_before = std::fs::metadata(&target_path)?;

        // the link to apply metadata to
        let link = root
            .symlink_at(
                OsStr::new("the_link"),
                std::path::Path::new("sentinel_target.txt"),
            )
            .await?;

        // desired link timestamps come from a source FileMeta; build one by
        // stating a second symlink we set up with a distinctive mtime.
        let src_link_path = tmp.join("foo/src_link");
        tokio::fs::symlink("sentinel_target.txt", &src_link_path).await?;
        let src_link_mtime = filetime::FileTime::from_unix_time(1_234_567_890, 0);
        // set the LINK's own mtime (symlink=true) — not the target's
        filetime::set_symlink_file_times(
            &src_link_path,
            filetime::FileTime::from_unix_time(1_234_500_000, 0),
            src_link_mtime,
        )?;
        let src_meta = root.child(OsStr::new("src_link")).await?.meta().clone();

        let settings = crate::preserve::preserve_all();
        set_symlink_metadata_fd(&settings, &src_meta, &link, congestion::Side::Destination).await?;

        // the LINK's own mtime must now equal the source link's mtime
        let link_md = std::fs::symlink_metadata(tmp.join("foo/the_link"))?;
        assert_eq!(
            MetadataExt::mtime(&link_md),
            1_234_567_890,
            "link's own mtime was not applied"
        );
        // the TARGET file's mtime must be UNCHANGED
        let target_after = std::fs::metadata(&target_path)?;
        assert_eq!(
            MetadataExt::mtime(&target_after),
            MetadataExt::mtime(&target_before),
            "target mtime changed — utimensat followed the symlink!"
        );
        assert_eq!(
            MetadataExt::mtime_nsec(&target_after),
            MetadataExt::mtime_nsec(&target_before),
            "target mtime_nsec changed — utimensat followed the symlink!"
        );
        Ok(())
    }

    // rejects_multi_component_names: cover every by-name helper added with fd-relative mutation.
    #[tokio::test]
    async fn new_methods_reject_multi_component_names() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        // a second Dir for hard_link_at's dst parameter
        let dst =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        for bad in ["a/b", "..", ".", ""] {
            let bad_os = OsStr::new(bad);

            let err = root.unlink_at(bad_os).await.unwrap_err();
            assert_eq!(
                err.raw_os_error(),
                Some(libc::EINVAL),
                "unlink_at: expected EINVAL for {bad:?}, got {err:#}"
            );

            let err = root.rmdir_at(bad_os).await.unwrap_err();
            assert_eq!(
                err.raw_os_error(),
                Some(libc::EINVAL),
                "rmdir_at: expected EINVAL for {bad:?}, got {err:#}"
            );

            // symlink_at: only `name` is guarded; target is arbitrary
            let err = root
                .symlink_at(bad_os, std::path::Path::new("irrelevant"))
                .await
                .unwrap_err();
            assert_eq!(
                err.raw_os_error(),
                Some(libc::EINVAL),
                "symlink_at(name): expected EINVAL for {bad:?}, got {err:#}"
            );

            let err = root.read_link_at(bad_os).await.unwrap_err();
            assert_eq!(
                err.raw_os_error(),
                Some(libc::EINVAL),
                "read_link_at: expected EINVAL for {bad:?}, got {err:#}"
            );

            // hard_link_at: both `name` and `dst_name` are guarded
            let err = root
                .hard_link_at(bad_os, &dst, OsStr::new("good"))
                .await
                .unwrap_err();
            assert_eq!(
                err.raw_os_error(),
                Some(libc::EINVAL),
                "hard_link_at(name): expected EINVAL for {bad:?}, got {err:#}"
            );

            let err = root
                .hard_link_at(OsStr::new("good"), &dst, bad_os)
                .await
                .unwrap_err();
            assert_eq!(
                err.raw_os_error(),
                Some(libc::EINVAL),
                "hard_link_at(dst_name): expected EINVAL for {bad:?}, got {err:#}"
            );
        }
        Ok(())
    }

    // chmod_via_proc_fd: changing the mode of a 0000-mode file through its O_PATH
    // handle must succeed (the /proc magic-symlink path does not need any rights on
    // the target itself) and the new mode must be observable on disk. This is the
    // case `fchmod` (EBADF on O_PATH) and a bare path chmod under restrictive modes
    // would struggle with; the pinned inode makes it inode-exact and permission-free.
    #[tokio::test]
    async fn chmod_via_proc_fd_changes_mode_of_zero_mode_file() -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        // a file with no permission bits at all (0000).
        let path = tmp.join("foo/locked.txt");
        tokio::fs::write(&path, b"locked").await?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000))?;
        // O_PATH handle pins the inode even though the file is 0000.
        let handle = root.child(OsStr::new("locked.txt")).await?;
        assert_eq!(handle.kind(), EntryKind::File, "fixture must be a file");
        // chmod it to 0o640 via the /proc magic symlink.
        chmod_via_proc_fd(&handle, congestion::Side::Destination, 0o640).await?;
        // the mode change must be visible on disk.
        let md = std::fs::symlink_metadata(&path)?;
        assert_eq!(
            md.permissions().mode() & 0o7777,
            0o640,
            "chmod_via_proc_fd must change the mode of a 0000-mode file"
        );
        Ok(())
    }

    // stat_meta_via_proc_fd: on a symlink Handle (opened O_PATH|O_NOFOLLOW), resolving
    // /proc/self/fd/N must land on the LINK's own inode — never the target's. This is
    // load-bearing for symlink time-filtering (rm/rrm reads a symlink's own mtime/btime to
    // decide removal). We give the link and its target DISTINCT mtimes and assert the metadata
    // returned is the link's (is_symlink + the link's mtime), proving the magic-symlink resolve
    // is pinned to the O_PATH inode and does not follow the link to the target.
    #[tokio::test]
    async fn stat_meta_via_proc_fd_on_symlink_resolves_link_not_target() -> anyhow::Result<()> {
        use std::os::unix::fs::MetadataExt;
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;

        // target file with one mtime ...
        let target_path = tmp.join("foo/stat_target.txt");
        tokio::fs::write(&target_path, b"target body").await?;
        filetime::set_file_mtime(
            &target_path,
            filetime::FileTime::from_unix_time(1_700_000_000, 0),
        )?;

        // ... and a symlink to it with a DISTINCT mtime set on the LINK itself (not the target).
        let link_path = tmp.join("foo/stat_link");
        tokio::fs::symlink("stat_target.txt", &link_path).await?;
        filetime::set_symlink_file_times(
            &link_path,
            filetime::FileTime::from_unix_time(1_600_000_000, 0),
            filetime::FileTime::from_unix_time(1_600_000_123, 0),
        )?;

        // open the symlink via child() — an O_PATH|O_NOFOLLOW handle pinned to the link inode.
        let handle = root.child(OsStr::new("stat_link")).await?;
        assert_eq!(
            handle.kind(),
            EntryKind::Symlink,
            "fixture must classify as a symlink"
        );

        let md = stat_meta_via_proc_fd(&handle, congestion::Side::Source).await?;
        // the returned metadata must be the LINK's, not the dereferenced target's.
        assert!(
            md.file_type().is_symlink(),
            "stat_meta_via_proc_fd followed the symlink to its target (got a non-symlink)"
        );
        assert_eq!(
            MetadataExt::mtime(&md),
            1_600_000_123,
            "expected the LINK's own mtime; a target-following stat would return 1_700_000_000"
        );
        Ok(())
    }

    // NOTE: the test that ARMS strict operand resolution and exercises the strict
    // (openat2) open path lives in tests/strict_resolution.rs — its own integration
    // binary and therefore its own process. The switch is one-way, and under the
    // plain `cargo test` harness (used by the nix checkPhase) a lib's unit tests
    // share one process, so arming here would leak into the symlink-following
    // default-behavior tests above.

    #[test]
    fn openat2_probe_is_stable() {
        // the probe is memoized; both calls must agree. On kernels without openat2 a
        // `false` result is the correct answer (the linter then refuses strict mode),
        // so no hard assertion on availability itself.
        let first = openat2_available();
        assert_eq!(first, openat2_available(), "probe must be stable");
        if !first {
            eprintln!("this kernel lacks openat2(2); strict-mode tests skip themselves");
        }
    }

    // ── POSIX ACLs ──────────────────────────────────────────────────────────

    use crate::testutils::acl::*;

    fn mode_of(path: &std::path::Path) -> u32 {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o7777
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn read_acls_owned_returns_the_same_source_descriptor_after_name_replacement()
    -> anyhow::Result<()> {
        use std::io::Read as _;
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("source");
        std::fs::write(&path, b"original")?;
        let blob = restrictive_access_acl();
        set_xattr_at(&path, ACL_ACCESS_XATTR, &blob);
        let file = std::fs::File::open(&path)?;
        let raw_fd = file.as_raw_fd();
        std::fs::rename(&path, tmp.path().join("original"))?;
        std::fs::write(&path, b"replacement")?;
        set_xattr_at(&path, ACL_ACCESS_XATTR, &permissive_acl());
        let (mut file, acls) = read_acls_owned(file, congestion::Side::Source, false).await?;
        assert_eq!(file.as_raw_fd(), raw_fd);
        assert_eq!(acls.access.as_deref(), Some(blob.as_slice()));
        assert_eq!(acls.default, None);
        let mut bytes = Vec::new();
        #[expect(
            clippy::verbose_file_reads,
            reason = "test reads from the pinned File handle after the path was replaced"
        )]
        file.read_to_end(&mut bytes)?;
        assert_eq!(bytes, b"original");
        Ok(())
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn read_acls_fd_round_trips_an_access_acl() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let src_path = tmp.join("foo/acl_src");
        tokio::fs::write(&src_path, b"x").await?;
        let blob = restrictive_access_acl();
        set_xattr_at(&src_path, ACL_ACCESS_XATTR, &blob);
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        let (file, _) = root.open_file_read(OsStr::new("acl_src")).await?;
        let acls = read_acls_fd(file.as_fd(), congestion::Side::Source, false).await?;
        // byte-identical: the blob is carried opaquely, never re-encoded
        assert_eq!(acls.access.as_deref(), Some(blob.as_slice()));
        assert_eq!(acls.default, None, "a file has no default ACL to read");
        Ok(())
    }

    // An ACL far larger than the stack buffers, so BOTH `ERANGE` fallbacks run: the name list is
    // padded past 256 bytes with `user.*` attributes, and the blob past 512 by entry count (a blob
    // is `4 + 8n` bytes, so 64 entries fill the buffer exactly and 80 overflow it). Without the
    // retry paths this fails rather than silently truncating — `fgetxattr` refuses a short buffer.
    // tmpfs gained user.* xattr support in Linux 6.6, so older sandbox kernels cannot construct the
    // padded name list even apart from the POSIX ACL restriction
    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot provide both POSIX ACL and user xattrs this test requires"
    )]
    #[tokio::test]
    async fn read_acls_fd_reads_an_acl_larger_than_the_stack_buffers() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let src_path = tmp.join("foo/big_acl");
        tokio::fs::write(&src_path, b"x").await?;
        // canonical POSIX.1e order — USER_OBJ, named users by ascending uid, GROUP_OBJ, MASK,
        // OTHER. The kernel validates it and rejects anything else with EINVAL.
        let mut entries = vec![(ACL_USER_OBJ, 7, ACL_UNDEFINED_ID)];
        entries.extend((0..80).map(|i| (ACL_USER, 5, 100_000 + i)));
        entries.extend([
            (ACL_GROUP_OBJ, 0, ACL_UNDEFINED_ID),
            (ACL_MASK, 5, ACL_UNDEFINED_ID),
            (ACL_OTHER, 0, ACL_UNDEFINED_ID),
        ]);
        let blob = encode_acl(&entries);
        assert!(blob.len() > 512, "fixture must overflow the read buffer");
        set_xattr_at(&src_path, ACL_ACCESS_XATTR, &blob);
        // push the NAME list past its own 256-byte buffer too
        for i in 0..30 {
            let name = std::ffi::CString::new(format!("user.padding_attribute_number_{i:03}"))?;
            set_xattr_at(&src_path, &name, b"v");
        }
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        let (file, _) = root.open_file_read(OsStr::new("big_acl")).await?;
        let acls = read_acls_fd(file.as_fd(), congestion::Side::Source, false).await?;
        assert_eq!(acls.access.as_deref(), Some(blob.as_slice()));
        Ok(())
    }

    #[tokio::test]
    async fn read_acls_fd_reports_no_acl_when_there_is_none() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root = Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Source).await?;
        let (file, _) = root.open_file_read(OsStr::new("0.txt")).await?;
        let acls = read_acls_fd(file.as_fd(), congestion::Side::Source, false).await?;
        assert_eq!(acls, Acls::default(), "an entry with no xattrs has no ACL");
        Ok(())
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn read_acls_fd_reads_a_directorys_default_acl_only_when_asked() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let dir_path = tmp.join("foo/acl_dir");
        tokio::fs::create_dir(&dir_path).await?;
        let access = restrictive_access_acl();
        let default = permissive_acl();
        set_xattr_at(&dir_path, ACL_ACCESS_XATTR, &access);
        set_xattr_at(&dir_path, ACL_DEFAULT_XATTR, &default);
        let dir = Dir::open_root_dir(&dir_path, false, congestion::Side::Source).await?;
        let both = dir.read_acls().await?;
        assert_eq!(both.access.as_deref(), Some(access.as_slice()));
        assert_eq!(both.default.as_deref(), Some(default.as_slice()));
        // `want_default: false` is what the file path passes; it must not spend the extra syscall
        let access_only = read_acls_fd(dir.fd.as_fd(), congestion::Side::Source, false).await?;
        assert_eq!(access_only.access.as_deref(), Some(access.as_slice()));
        assert_eq!(access_only.default, None);
        Ok(())
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn apply_acls_fd_installs_the_source_acl_and_clears_what_the_source_lacked()
    -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let dst_path = tmp.join("foo/applied");
        tokio::fs::write(&dst_path, b"x").await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let (file, _) = root.open_file_read(OsStr::new("applied")).await?;
        let blob = restrictive_access_acl();
        apply_acls_fd(
            file.as_fd(),
            congestion::Side::Destination,
            &Acls {
                access: Some(blob.clone()),
                default: None,
            },
            false,
        )
        .await?;
        assert_eq!(
            get_xattr_at(&dst_path, ACL_ACCESS_XATTR).as_deref(),
            Some(blob.as_slice())
        );
        // an all-`None` payload is a request to CLEAR, not to do nothing
        apply_acls_fd(
            file.as_fd(),
            congestion::Side::Destination,
            &Acls::default(),
            false,
        )
        .await?;
        assert_eq!(get_xattr_at(&dst_path, ACL_ACCESS_XATTR), None);
        // and clearing again, with nothing there, still succeeds (ENODATA is not a failure)
        apply_acls_fd(
            file.as_fd(),
            congestion::Side::Destination,
            &Acls::default(),
            false,
        )
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn apply_acls_fd_fails_a_set_the_filesystem_cannot_hold_but_not_a_remove()
    -> anyhow::Result<()> {
        // `/proc` holds no xattrs at all, so both operations get EOPNOTSUPP — the asymmetry under
        // test is entirely in how each is interpreted.
        let probe = std::fs::File::open("/proc/self/environ")?;
        let error = apply_acls_fd(
            probe.as_fd(),
            congestion::Side::Destination,
            &Acls {
                access: Some(restrictive_access_acl()),
                default: None,
            },
            false,
        )
        .await
        .expect_err("a destination that cannot hold the source's ACL must fail the entry");
        assert_eq!(error.raw_os_error(), Some(libc::EOPNOTSUPP));
        // the same errno on a REMOVE says there is nothing to clear and nothing can have widened
        apply_acls_fd(
            probe.as_fd(),
            congestion::Side::Destination,
            &Acls::default(),
            false,
        )
        .await
        .expect("clearing an ACL a filesystem cannot hold is already satisfied");
        Ok(())
    }

    // ORDERING, branch 1 (the source HAS an access ACL): the narrowed chmod carries the special
    // bits, the `fsetxattr` lands the rwx bits, and both survive together.
    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot write POSIX ACL xattrs or set-id modes"
    )]
    #[tokio::test]
    async fn set_file_metadata_owned_applies_a_setuid_source_mode_and_its_acl() -> anyhow::Result<()>
    {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        let tmp = testutils::setup_test_dir().await?;
        let src_path = tmp.join("foo/acl_setuid_src");
        tokio::fs::write(&src_path, b"x").await?;
        std::fs::set_permissions(&src_path, std::fs::Permissions::from_mode(0o4700))?;
        let blob = restrictive_access_acl();
        set_xattr_at(&src_path, ACL_ACCESS_XATTR, &blob);
        // writing the ACL moved the source's own rwx bits to match it (USER_OBJ / MASK / OTHER);
        // that equality is exactly what the destination has to reproduce.
        assert_eq!(mode_of(&src_path), 0o4755, "fixture source mode");
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let src_handle = root.child(OsStr::new("acl_setuid_src")).await?;
        let src_meta = src_handle.meta().clone();
        let mut dst_file = root.create_file(OsStr::new("acl_setuid_dst")).await?;
        dst_file.write_all(b"x")?;
        dst_file.flush()?;
        set_file_metadata_owned(
            &crate::preserve::preserve_all_with_acls(),
            &src_meta,
            Some(&Acls {
                access: Some(blob.clone()),
                default: None,
            }),
            dst_file.into(),
            congestion::Side::Destination,
        )
        .await?;
        let dst_path = tmp.join("foo/acl_setuid_dst");
        assert_eq!(
            mode_of(&dst_path),
            mode_of(&src_path),
            "the special bits come from the chmod and the rwx bits from the ACL; both must land"
        );
        assert_eq!(mode_of(&dst_path), 0o4755);
        assert_eq!(
            get_xattr_at(&dst_path, ACL_ACCESS_XATTR).as_deref(),
            Some(blob.as_slice()),
            "the destination must not be more permissive than its source"
        );
        Ok(())
    }

    // ORDERING, branch 1 under failure: the `fsetxattr` IS the widening step, so when it fails the
    // file must be left unreachable by anyone but the copier. This is what pins the preceding chmod
    // to `(mode & 0o7000) | DST_FILE_CREATE_MODE`: widening there and failing here would publish a
    // setuid-root file whose copy is about to be reported as failed (PR #287's regression).
    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot write POSIX ACL xattrs or set-id modes"
    )]
    #[tokio::test]
    async fn set_file_metadata_owned_keeps_the_file_owner_only_when_the_acl_fails()
    -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let tmp = testutils::setup_test_dir().await?;
        let src_path = tmp.join("foo/acl_fail_src");
        tokio::fs::write(&src_path, b"x").await?;
        std::fs::set_permissions(&src_path, std::fs::Permissions::from_mode(0o4755))?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let src_meta = root.child(OsStr::new("acl_fail_src")).await?.meta().clone();
        let dst_file = root.create_file(OsStr::new("acl_fail_dst")).await?;
        let dst_path = tmp.join("foo/acl_fail_dst");
        let error = set_file_metadata_owned(
            &crate::preserve::preserve_all_with_acls(),
            &src_meta,
            Some(&Acls {
                access: Some(rejected_access_acl()),
                default: None,
            }),
            dst_file.into(),
            congestion::Side::Destination,
        )
        .await
        .expect_err("an ACL the kernel rejects must fail the entry");
        assert_eq!(error.raw_os_error(), Some(libc::EINVAL));
        assert_eq!(
            mode_of(&dst_path),
            0o4000 | DST_FILE_CREATE_MODE,
            "the chmod preceding a source ACL must carry the special bits ALONE — a failed ACL \
             application left the file at a mode it had not earned"
        );
        Ok(())
    }

    // ORDERING, branch 2 (the source has NO access ACL): the chmod is the widening step and stays
    // last, and the clear that precedes it is mode-neutral. Inverting the branch condition sends
    // this case down the narrowed-chmod path and leaves the file at 0o4600.
    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot write POSIX ACL xattrs or set-id modes"
    )]
    #[tokio::test]
    async fn set_file_metadata_owned_clears_an_inherited_acl_and_still_applies_the_full_mode()
    -> anyhow::Result<()> {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        let tmp = testutils::setup_test_dir().await?;
        let src_path = tmp.join("foo/plain_setuid_src");
        tokio::fs::write(&src_path, b"x").await?;
        std::fs::set_permissions(&src_path, std::fs::Permissions::from_mode(0o4755))?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let src_meta = root
            .child(OsStr::new("plain_setuid_src"))
            .await?
            .meta()
            .clone();
        let mut dst_file = root.create_file(OsStr::new("plain_setuid_dst")).await?;
        dst_file.write_all(b"x")?;
        dst_file.flush()?;
        let dst_path = tmp.join("foo/plain_setuid_dst");
        // stand in for what a permissive destination directory's default ACL would have left here
        set_xattr_at(&dst_path, ACL_ACCESS_XATTR, &permissive_acl());
        set_file_metadata_owned(
            &crate::preserve::preserve_all_with_acls(),
            &src_meta,
            Some(&Acls::default()),
            dst_file.into(),
            congestion::Side::Destination,
        )
        .await?;
        assert_eq!(
            get_xattr_at(&dst_path, ACL_ACCESS_XATTR),
            None,
            "a source with no ACL must leave the destination with no ACL"
        );
        assert_eq!(
            mode_of(&dst_path),
            0o4755,
            "without a source ACL the chmod is the widening step and applies the FULL mode"
        );
        Ok(())
    }

    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot write POSIX ACL xattrs or set-id modes"
    )]
    #[tokio::test]
    async fn set_dir_metadata_fd_installs_access_and_default_acls() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let src_dir_path = tmp.join("foo/acl_src_dir");
        tokio::fs::create_dir(&src_dir_path).await?;
        let access = restrictive_access_acl();
        let default = permissive_acl();
        set_xattr_at(&src_dir_path, ACL_ACCESS_XATTR, &access);
        set_xattr_at(&src_dir_path, ACL_DEFAULT_XATTR, &default);
        let src_meta = root.child(OsStr::new("acl_src_dir")).await?.meta().clone();
        let dst_dir = root.make_dir(OsStr::new("acl_dst_dir"), 0o700).await?;
        let dst_path = tmp.join("foo/acl_dst_dir");
        set_dir_metadata_fd(
            &crate::preserve::preserve_all_with_acls(),
            &src_meta,
            Some(&Acls {
                access: Some(access.clone()),
                default: Some(default.clone()),
            }),
            &dst_dir,
        )
        .await?;
        assert_eq!(
            get_xattr_at(&dst_path, ACL_ACCESS_XATTR).as_deref(),
            Some(access.as_slice())
        );
        assert_eq!(
            get_xattr_at(&dst_path, ACL_DEFAULT_XATTR).as_deref(),
            Some(default.as_slice()),
            "the default ACL decides what CHILDREN inherit; dropping it changes the destination \
             tree's inheritance policy"
        );
        assert_eq!(mode_of(&dst_path), mode_of(&src_dir_path));
        assert_eq!(mode_of(&dst_path), 0o755);
        Ok(())
    }

    // The access ACL is applied LAST inside `apply_acls_fd` for the same reason it is applied last
    // in the file applier: it is the step that WIDENS. A default ACL the kernel rejects must
    // therefore fail while the directory is still at its owner-only create mode.
    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot write POSIX ACL xattrs or set-id modes"
    )]
    #[tokio::test]
    async fn set_dir_metadata_fd_keeps_the_dir_owner_only_when_the_default_acl_fails()
    -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let src_dir_path = tmp.join("foo/acl_dfail_src");
        tokio::fs::create_dir(&src_dir_path).await?;
        std::fs::set_permissions(&src_dir_path, std::fs::Permissions::from_mode(0o755))?;
        let src_meta = root
            .child(OsStr::new("acl_dfail_src"))
            .await?
            .meta()
            .clone();
        let dst_dir = root.make_dir(OsStr::new("acl_dfail_dst"), 0o700).await?;
        let error = set_dir_metadata_fd(
            &crate::preserve::preserve_all_with_acls(),
            &src_meta,
            Some(&Acls {
                access: Some(permissive_acl()),
                default: Some(rejected_access_acl()),
            }),
            &dst_dir,
        )
        .await
        .expect_err("a default ACL the kernel rejects must fail the entry");
        assert_eq!(error.raw_os_error(), Some(libc::EINVAL));
        assert_eq!(
            mode_of(&tmp.join("foo/acl_dfail_dst")),
            DST_DIR_CREATE_MODE,
            "the access ACL must be applied LAST: a failing default apply left the directory wider"
        );
        Ok(())
    }

    // The reused-directory finalize re-stats and verifies the mode it applied. Its `want_mode` is
    // still `masked_mode`, which stays correct with an ACL in play only because the source's own
    // rwx bits and its ACL are the same fact — worth a test rather than a comment, and worth doing
    // it on a SETGID directory, where the special bit comes from the chmod and the rwx bits from
    // the ACL.
    #[cfg_attr(
        rcp_nix_sandbox,
        ignore = "Nix sandbox cannot write POSIX ACL xattrs or set-id modes"
    )]
    #[tokio::test]
    async fn set_reused_dir_metadata_fd_verifies_a_setgid_source_with_an_acl() -> anyhow::Result<()>
    {
        use std::os::unix::fs::PermissionsExt;
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let src_dir_path = tmp.join("foo/setgid_acl_src");
        tokio::fs::create_dir(&src_dir_path).await?;
        std::fs::set_permissions(&src_dir_path, std::fs::Permissions::from_mode(0o2700))?;
        let access = restrictive_access_acl();
        set_xattr_at(&src_dir_path, ACL_ACCESS_XATTR, &access);
        let src_meta = root
            .child(OsStr::new("setgid_acl_src"))
            .await?
            .meta()
            .clone();
        assert_eq!(
            mode_of(&src_dir_path),
            0o2755,
            "fixture must keep setgid alongside the ACL (whose MASK set the group bits)"
        );
        let dst_dir = root.make_dir(OsStr::new("setgid_acl_dst"), 0o700).await?;
        let (uid, gid) = {
            use crate::preserve::Metadata as _;
            let meta = dst_dir.meta().await?;
            (meta.uid(), meta.gid())
        };
        // `Some(lock)` is the strict-mode locked path — the one that verifies. The snapshot is
        // empty and irrelevant here: `d:acl` is on, so the SOURCE's ACL wins and the snapshot is
        // discarded.
        set_reused_dir_metadata_fd(
            &crate::preserve::preserve_all_with_acls(),
            &src_meta,
            Some(&Acls {
                access: Some(access.clone()),
                default: None,
            }),
            Some(ReusedDirLock {
                restore_owner: (uid, gid),
                state: Arc::new(std::sync::Mutex::new(DefaultAclGuard::Armed {
                    original: None,
                })),
                fd: Arc::clone(&dst_dir.fd),
                children_may_inherit: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }),
            &dst_dir,
        )
        .await?;
        let dst_path = tmp.join("foo/setgid_acl_dst");
        assert_eq!(
            mode_of(&dst_path),
            0o2755,
            "setgid from the chmod, rwx from the ACL"
        );
        assert_eq!(
            get_xattr_at(&dst_path, ACL_ACCESS_XATTR).as_deref(),
            Some(access.as_slice())
        );
        Ok(())
    }

    #[tokio::test]
    async fn appliers_refuse_a_call_site_that_did_not_carry_acls() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let src_meta = root.child(OsStr::new("0.txt")).await?.meta().clone();
        let dst_file = root.create_file(OsStr::new("no_acls_carried")).await?;
        // `acl` on but no payload: neither "leave it alone" nor "clear it" reproduces the source,
        // so the applier must refuse rather than silently pick one.
        let error = set_file_metadata_owned(
            &crate::preserve::preserve_all_with_acls(),
            &src_meta,
            None,
            dst_file.into(),
            congestion::Side::Destination,
        )
        .await
        .expect_err("requesting ACL preservation on a path that carries no ACLs must fail");
        assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
        // with `acl` off the same call site is correct and must stay silent
        let dst_file = root.create_file(OsStr::new("acls_not_requested")).await?;
        set_file_metadata_owned(
            &crate::preserve::preserve_all(),
            &src_meta,
            None,
            dst_file.into(),
            congestion::Side::Destination,
        )
        .await?;
        Ok(())
    }

    #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot write POSIX ACL xattrs")]
    #[tokio::test]
    async fn guarded_default_acl_write_is_skipped_once_disarmed() -> anyhow::Result<()> {
        let tmp = testutils::setup_test_dir().await?;
        let root =
            Dir::open_root_dir(&tmp.join("foo"), false, congestion::Side::Destination).await?;
        let dir = root.make_dir(OsStr::new("locked"), 0o700).await?;
        // a guard whose restore has already run (the owning future was cancelled and the guard
        // dropped): a finalize write that already started on the blocking pool must observe that
        // and SKIP — landing it would silently overwrite the restore
        let lock = ReusedDirLock {
            restore_owner: (0, 0),
            state: Arc::new(std::sync::Mutex::new(DefaultAclGuard::Disarmed)),
            fd: Arc::clone(&dir.fd),
            children_may_inherit: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        lock.write_default_acl_guarded(congestion::Side::Destination, restrictive_access_acl())
            .await?;
        assert_eq!(
            get_xattr_at(&tmp.join("foo/locked"), ACL_DEFAULT_XATTR),
            None,
            "a disarmed guard must refuse the write — landing it would undo the restore"
        );
        Ok(())
    }

    #[test]
    fn close_fd_closes_owned_descriptor() -> anyhow::Result<()> {
        use std::io::Read as _;
        let (read_end, write_end) = nix::unistd::pipe()?;
        close_fd(write_end)?;
        // closing the sole write end delivers EOF on the read end deterministically
        let mut reader = std::fs::File::from(read_end);
        let mut buf = [0u8; 1];
        assert_eq!(reader.read(&mut buf)?, 0);
        Ok(())
    }

    #[test]
    fn file_finalize_error_distinguishes_metadata_and_close_semantics() {
        let dst = std::path::Path::new("/tmp/target.bin");
        let meta_err = FileFinalizeError::Metadata(std::io::Error::from_raw_os_error(libc::EPERM));
        assert!(meta_err.bytes_committed());
        assert_eq!(meta_err.raw_os_error(), Some(libc::EPERM));
        assert_eq!(meta_err.kind(), std::io::ErrorKind::PermissionDenied);
        let meta_ctx = meta_err.into_context_error(dst);
        assert!(format!("{meta_ctx:#}").contains("failed setting metadata on"));
        let close_err = FileFinalizeError::Close(std::io::Error::from_raw_os_error(libc::ENOSPC));
        assert!(!close_err.bytes_committed());
        assert_eq!(close_err.raw_os_error(), Some(libc::ENOSPC));
        let close_ctx = close_err.into_context_error(dst);
        assert!(format!("{close_ctx:#}").contains("failed closing"));
        let both_err = FileFinalizeError::MetadataAndClose {
            metadata: std::io::Error::from_raw_os_error(libc::EIO),
            close: std::io::Error::from_raw_os_error(libc::ENOSPC),
        };
        assert!(!both_err.bytes_committed());
        assert_eq!(both_err.raw_os_error(), Some(libc::ENOSPC));
        let both_ctx = both_err.into_context_error(dst);
        let rendered = format!("{both_ctx:#}");
        assert!(rendered.contains("failed closing") && rendered.contains("after metadata error"));
        assert!(both_ctx.chain().any(|cause| {
            cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.raw_os_error() == Some(libc::ENOSPC))
        }));
    }

    #[tokio::test]
    async fn handle_open_file_read_pins_inode_across_unlink_and_rejects_non_regular()
    -> anyhow::Result<()> {
        use std::io::Read as _;
        let tmp = tempfile::tempdir()?;
        let dir = Dir::open_root_dir(tmp.path(), false, congestion::Side::Source).await?;
        let file_path = tmp.path().join("pinned.bin");
        std::fs::write(&file_path, b"original-inode-bytes")?;
        std::fs::create_dir(tmp.path().join("subdir"))?;
        std::os::unix::fs::symlink("pinned.bin", tmp.path().join("link"))?;
        let file_handle = dir.child(OsStr::new("pinned.bin")).await?;
        // replace the directory entry after pinning: reopening via /proc/self/fd must read the
        // originally pinned inode, not the replacement file.
        std::fs::remove_file(&file_path)?;
        std::fs::write(&file_path, b"replaced-inode-bytes")?;
        let mut reopened = file_handle.open_file_read(congestion::Side::Source).await?;
        let mut buf = Vec::new();
        #[expect(
            clippy::verbose_file_reads,
            reason = "test reads from the reopened File handle after the path was replaced"
        )]
        reopened.read_to_end(&mut buf)?;
        assert_eq!(buf, b"original-inode-bytes");
        // non-regular handles (directory and symlink) must be rejected with EINVAL
        for non_regular in ["subdir", "link"] {
            let handle = dir.child(OsStr::new(non_regular)).await?;
            let err = handle
                .open_file_read(congestion::Side::Source)
                .await
                .expect_err("non-regular handle must fail open_file_read");
            assert_eq!(err.raw_os_error(), Some(libc::EINVAL));
        }
        Ok(())
    }
}
