//! Minimal pure-Rust `/dev/fuse` passthrough filesystem for POSIX semantics testing.
//!
//! Speaks the Linux FUSE 7.x kernel ABI directly without `libfuse` or external crates so it builds
//! identically under static musl, glibc, MSRV, and Nix sandboxes. Configurable flags inject real
//! kernel-enforced FUSE quirks that `rcp`, `rrm`, `rlink`, `rcmp`, and `rchm` must handle:
//!
//! - `--nonseekable`: returns `FOPEN_NONSEEKABLE` from `FUSE_OPENDIR` so kernel `lseek(2)` on open
//!   directories returns `ESPIPE`, exercising `common::safedir`'s reopen path (including `0444`
//!   non-searchable directories via `/proc/self/fd`).
//! - `--dt-unknown`: returns `DT_UNKNOWN` (`0`) in every `FUSE_READDIR` record and disables
//!   `FUSE_DO_READDIRPLUS`, exercising authoritative classification on unknown `d_type`.
//! - `--no-seek-data`: returns `EOPNOTSUPP` from `FUSE_LSEEK` and `FUSE_COPY_FILE_RANGE*`, forcing
//!   `common::copy_data` through its tier-3 dense read/write fallback.
//! - `--no-xattr`: returns `EOPNOTSUPP` from all extended-attribute opcodes and omits
//!   `FUSE_POSIX_ACL`, modelling FUSE filesystems without xattr/ACL support.

use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::io::Write as _;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const FUSE_KERNEL_VERSION: u32 = 7;
const FUSE_MAX_MINOR_VERSION: u32 = 31;
const FUSE_ROOT_ID: u64 = 1;
const FUSE_MAX_WRITE: u32 = 128 * 1024;
const FUSE_READ_BUF_LEN: usize = 256 * 1024;
const WORKER_THREADS: usize = 8;

// FUSE opcodes from <linux/fuse.h>
const FUSE_LOOKUP: u32 = 1;
const FUSE_FORGET: u32 = 2;
const FUSE_GETATTR: u32 = 3;
const FUSE_SETATTR: u32 = 4;
const FUSE_READLINK: u32 = 5;
const FUSE_SYMLINK: u32 = 6;
const FUSE_MKNOD: u32 = 8;
const FUSE_MKDIR: u32 = 9;
const FUSE_UNLINK: u32 = 10;
const FUSE_RMDIR: u32 = 11;
const FUSE_RENAME: u32 = 12;
const FUSE_LINK: u32 = 13;
const FUSE_OPEN: u32 = 14;
const FUSE_READ: u32 = 15;
const FUSE_WRITE: u32 = 16;
const FUSE_STATFS: u32 = 17;
const FUSE_RELEASE: u32 = 18;
const FUSE_FSYNC: u32 = 20;
const FUSE_SETXATTR: u32 = 21;
const FUSE_GETXATTR: u32 = 22;
const FUSE_LISTXATTR: u32 = 23;
const FUSE_REMOVEXATTR: u32 = 24;
const FUSE_FLUSH: u32 = 25;
const FUSE_INIT: u32 = 26;
const FUSE_OPENDIR: u32 = 27;
const FUSE_READDIR: u32 = 28;
const FUSE_RELEASEDIR: u32 = 29;
const FUSE_FSYNCDIR: u32 = 30;
const FUSE_ACCESS: u32 = 34;
const FUSE_CREATE: u32 = 35;
const FUSE_INTERRUPT: u32 = 36;
const FUSE_DESTROY: u32 = 38;
const FUSE_BATCH_FORGET: u32 = 42;
const FUSE_FALLOCATE: u32 = 43;
const FUSE_RENAME2: u32 = 45;
const FUSE_LSEEK: u32 = 46;
const FUSE_COPY_FILE_RANGE: u32 = 47;
const FUSE_STATX: u32 = 52;
const FUSE_COPY_FILE_RANGE_64: u32 = 53;

// FUSE INIT capability flags
const FUSE_ASYNC_READ: u32 = 1 << 0;
const FUSE_ATOMIC_O_TRUNC: u32 = 1 << 3;
const FUSE_BIG_WRITES: u32 = 1 << 5;
const FUSE_DONT_MASK: u32 = 1 << 6;
const FUSE_PARALLEL_DIROPS: u32 = 1 << 18;
const FUSE_HANDLE_KILLPRIV: u32 = 1 << 19;
const FUSE_ABORT_ERROR: u32 = 1 << 21;
const FUSE_MAX_PAGES: u32 = 1 << 22;

// FUSE open_flags / getattr_flags / setattr valid masks
const FOPEN_NONSEEKABLE: u32 = 1 << 2;
const FUSE_GETATTR_FH: u32 = 1 << 0;
const FATTR_MODE: u32 = 1 << 0;
const FATTR_UID: u32 = 1 << 1;
const FATTR_GID: u32 = 1 << 2;
const FATTR_SIZE: u32 = 1 << 3;
const FATTR_ATIME: u32 = 1 << 4;
const FATTR_MTIME: u32 = 1 << 5;
const FATTR_FH: u32 = 1 << 6;
const FATTR_ATIME_NOW: u32 = 1 << 7;
const FATTR_MTIME_NOW: u32 = 1 << 8;
const FATTR_KILL_SUIDGID: u32 = 1 << 11;
const FUSE_FSYNC_FDATASYNC: u32 = 1 << 0;

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseInHeader {
    len: u32,
    opcode: u32,
    unique: u64,
    nodeid: u64,
    uid: u32,
    gid: u32,
    pid: u32,
    total_extlen: u16,
    padding: u16,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseOutHeader {
    len: u32,
    error: i32,
    unique: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseAttr {
    ino: u64,
    size: u64,
    blocks: u64,
    atime: u64,
    mtime: u64,
    ctime: u64,
    atimensec: u32,
    mtimensec: u32,
    ctimensec: u32,
    mode: u32,
    nlink: u32,
    uid: u32,
    gid: u32,
    rdev: u32,
    blksize: u32,
    flags: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseEntryOut {
    nodeid: u64,
    generation: u64,
    entry_valid: u64,
    attr_valid: u64,
    entry_valid_nsec: u32,
    attr_valid_nsec: u32,
    attr: FuseAttr,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseAttrOut {
    attr_valid: u64,
    attr_valid_nsec: u32,
    dummy: u32,
    attr: FuseAttr,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseInitIn {
    major: u32,
    minor: u32,
    max_readahead: u32,
    flags: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseInitOut {
    major: u32,
    minor: u32,
    max_readahead: u32,
    flags: u32,
    max_background: u16,
    congestion_threshold: u16,
    max_write: u32,
    time_gran: u32,
    max_pages: u16,
    map_alignment: u16,
    flags2: u32,
    max_stack_depth: u32,
    request_timeout: u16,
    unused: [u16; 11],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseForgetIn {
    nlookup: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseBatchForgetIn {
    count: u32,
    dummy: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseForgetOne {
    nodeid: u64,
    nlookup: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseGetattrIn {
    getattr_flags: u32,
    dummy: u32,
    fh: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseSetattrIn {
    valid: u32,
    padding: u32,
    fh: u64,
    size: u64,
    lock_owner: u64,
    atime: u64,
    mtime: u64,
    ctime: u64,
    atimensec: u32,
    mtimensec: u32,
    ctimensec: u32,
    mode: u32,
    unused4: u32,
    uid: u32,
    gid: u32,
    unused5: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseMknodIn {
    mode: u32,
    rdev: u32,
    umask: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseMkdirIn {
    mode: u32,
    umask: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseRenameIn {
    newdir: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseRename2In {
    newdir: u64,
    flags: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseLinkIn {
    oldnodeid: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseOpenIn {
    flags: u32,
    open_flags: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseCreateIn {
    flags: u32,
    mode: u32,
    umask: u32,
    open_flags: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseOpenOut {
    fh: u64,
    open_flags: u32,
    backing_id: i32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseReleaseIn {
    fh: u64,
    flags: u32,
    release_flags: u32,
    lock_owner: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseReadIn {
    fh: u64,
    offset: u64,
    size: u32,
    read_flags: u32,
    lock_owner: u64,
    flags: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseWriteIn {
    fh: u64,
    offset: u64,
    size: u32,
    write_flags: u32,
    lock_owner: u64,
    flags: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseWriteOut {
    size: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseKstatfs {
    blocks: u64,
    bfree: u64,
    bavail: u64,
    files: u64,
    ffree: u64,
    bsize: u32,
    namelen: u32,
    frsize: u32,
    padding: u32,
    spare: [u32; 6],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseFsyncIn {
    fh: u64,
    fsync_flags: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseDirent {
    ino: u64,
    off: u64,
    namelen: u32,
    r#type: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseLseekIn {
    fh: u64,
    offset: u64,
    whence: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseLseekOut {
    offset: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseGetxattrIn {
    size: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseGetxattrOut {
    size: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct FuseSetxattrIn {
    size: u32,
    flags: u32,
}

const _: () = {
    assert!(std::mem::size_of::<FuseInHeader>() == 40);
    assert!(std::mem::size_of::<FuseOutHeader>() == 16);
    assert!(std::mem::size_of::<FuseAttr>() == 88);
    assert!(std::mem::size_of::<FuseEntryOut>() == 128);
    assert!(std::mem::size_of::<FuseAttrOut>() == 104);
    assert!(std::mem::size_of::<FuseInitOut>() == 64);
    assert!(std::mem::size_of::<FuseSetattrIn>() == 88);
    assert!(std::mem::size_of::<FuseReadIn>() == 40);
    assert!(std::mem::size_of::<FuseWriteIn>() == 40);
    assert!(std::mem::size_of::<FuseKstatfs>() == 80);
    assert!(std::mem::size_of::<FuseDirent>() == 24);
};

#[derive(Clone, Debug)]
struct Config {
    backing: PathBuf,
    mount: PathBuf,
    ready_file: Option<PathBuf>,
    uid: Option<u32>,
    gid: Option<u32>,
    nonseekable: bool,
    dt_unknown: bool,
    no_seek_data: bool,
    no_xattr: bool,
}

impl Config {
    fn parse() -> Result<Self, String> {
        let mut backing = None;
        let mut mount = None;
        let mut ready_file = None;
        let mut uid = None;
        let mut gid = None;
        let mut nonseekable = false;
        let mut dt_unknown = false;
        let mut no_seek_data = false;
        let mut no_xattr = false;
        let mut args = std::env::args_os().skip(1);
        while let Some(arg) = args.next() {
            match arg.to_str() {
                Some("--backing") => {
                    backing = Some(PathBuf::from(args.next().ok_or("missing --backing value")?));
                }
                Some("--mount") => {
                    mount = Some(PathBuf::from(args.next().ok_or("missing --mount value")?));
                }
                Some("--ready-file") => {
                    ready_file = Some(PathBuf::from(
                        args.next().ok_or("missing --ready-file value")?,
                    ));
                }
                Some("--uid") => {
                    let raw = args.next().ok_or("missing --uid value")?;
                    uid = Some(
                        raw.to_string_lossy()
                            .parse::<u32>()
                            .map_err(|e| format!("invalid --uid: {e}"))?,
                    );
                }
                Some("--gid") => {
                    let raw = args.next().ok_or("missing --gid value")?;
                    gid = Some(
                        raw.to_string_lossy()
                            .parse::<u32>()
                            .map_err(|e| format!("invalid --gid: {e}"))?,
                    );
                }
                Some("--nonseekable") => nonseekable = true,
                Some("--dt-unknown") => dt_unknown = true,
                Some("--no-seek-data") => no_seek_data = true,
                Some("--no-xattr") => no_xattr = true,
                _ => return Err(format!("unknown argument: {}", arg.to_string_lossy())),
            }
        }
        Ok(Self {
            backing: backing.ok_or("missing required --backing <dir>")?,
            mount: mount.ok_or("missing required --mount <dir>")?,
            ready_file,
            uid,
            gid,
            nonseekable,
            dt_unknown,
            no_seek_data,
            no_xattr,
        })
    }
}

struct InodeEntry {
    fd: Arc<OwnedFd>,
    key: (u64, u64),
    lookup_count: u64,
}

struct InodeTable {
    by_id: HashMap<u64, InodeEntry>,
    by_key: HashMap<(u64, u64), u64>,
    next_id: u64,
}

impl InodeTable {
    fn new(root_fd: OwnedFd, key: (u64, u64)) -> Self {
        let mut by_id = HashMap::new();
        let mut by_key = HashMap::new();
        by_id.insert(
            FUSE_ROOT_ID,
            InodeEntry {
                fd: Arc::new(root_fd),
                key,
                lookup_count: 1,
            },
        );
        by_key.insert(key, FUSE_ROOT_ID);
        Self {
            by_id,
            by_key,
            next_id: FUSE_ROOT_ID + 1,
        }
    }
    fn get_fd(&self, nodeid: u64) -> Option<Arc<OwnedFd>> {
        self.by_id.get(&nodeid).map(|e| Arc::clone(&e.fd))
    }
    fn insert_or_ref(&mut self, fd: OwnedFd, key: (u64, u64)) -> u64 {
        if let Some(&existing) = self.by_key.get(&key)
            && let Some(entry) = self.by_id.get_mut(&existing)
        {
            entry.lookup_count = entry.lookup_count.saturating_add(1);
            return existing;
        }
        let id = self.next_id;
        self.next_id += 1;
        self.by_id.insert(
            id,
            InodeEntry {
                fd: Arc::new(fd),
                key,
                lookup_count: 1,
            },
        );
        self.by_key.insert(key, id);
        id
    }
    fn forget(&mut self, nodeid: u64, nlookup: u64) {
        if nodeid == FUSE_ROOT_ID {
            return;
        }
        let remove = if let Some(entry) = self.by_id.get_mut(&nodeid) {
            entry.lookup_count = entry.lookup_count.saturating_sub(nlookup);
            entry.lookup_count == 0
        } else {
            false
        };
        if remove
            && let Some(entry) = self.by_id.remove(&nodeid)
            && self.by_key.get(&entry.key) == Some(&nodeid)
        {
            self.by_key.remove(&entry.key);
        }
    }
}

struct DirRecord {
    ino: u64,
    name: Vec<u8>,
    d_type: u32,
}

struct DirHandle {
    fd: OwnedFd,
    entries: Option<Vec<DirRecord>>,
}

struct Server {
    config: Config,
    dev_fd: OwnedFd,
    inodes: Mutex<InodeTable>,
    files: Mutex<HashMap<u64, Arc<OwnedFd>>>,
    dirs: Mutex<HashMap<u64, Arc<Mutex<DirHandle>>>>,
    next_fh: AtomicU64,
}

/// Marker trait for verified `#[repr(C)]` FUSE ABI structs whose bit patterns are all valid and
/// contain no uninitialized padding bytes.
///
/// # Safety
/// Every implementing type must be `#[repr(C)]`, composed strictly of fixed-size integers or
/// nested `Pod` structs with explicit padding fields covering every byte of `size_of::<Self>()`.
unsafe trait Pod: Copy {}

macro_rules! impl_pod {
    ($($ty:ty),+ $(,)?) => {
        $(
            // SAFETY: each struct below is `#[repr(C)]` with explicit padding fields verified by
            // the compile-time size assertions above and contains only integer primitives.
            unsafe impl Pod for $ty {}
        )+
    };
}

impl_pod!(
    FuseInHeader,
    FuseOutHeader,
    FuseAttr,
    FuseEntryOut,
    FuseAttrOut,
    FuseInitIn,
    FuseInitOut,
    FuseForgetIn,
    FuseBatchForgetIn,
    FuseForgetOne,
    FuseGetattrIn,
    FuseSetattrIn,
    FuseMknodIn,
    FuseMkdirIn,
    FuseRenameIn,
    FuseRename2In,
    FuseLinkIn,
    FuseOpenIn,
    FuseCreateIn,
    FuseOpenOut,
    FuseReleaseIn,
    FuseReadIn,
    FuseWriteIn,
    FuseWriteOut,
    FuseKstatfs,
    FuseFsyncIn,
    FuseDirent,
    FuseLseekIn,
    FuseLseekOut,
    FuseGetxattrIn,
    FuseGetxattrOut,
    FuseSetxattrIn,
);

fn as_bytes<T: Pod>(value: &T) -> &[u8] {
    // SAFETY: `T: Pod` guarantees `value` has no uninitialized padding bytes.
    unsafe {
        std::slice::from_raw_parts((value as *const T).cast::<u8>(), std::mem::size_of::<T>())
    }
}

fn read_struct<T: Pod + Default>(bytes: &[u8]) -> Result<T, i32> {
    if bytes.len() < std::mem::size_of::<T>() {
        return Err(libc::EINVAL);
    }
    let mut out = T::default();
    // SAFETY: `T: Pod` permits any bit pattern; `bytes` has at least `size_of::<T>()` bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(
            bytes.as_ptr(),
            (&raw mut out).cast::<u8>(),
            std::mem::size_of::<T>(),
        );
    }
    Ok(out)
}

fn split_cstr(bytes: &[u8]) -> Result<(&CStr, &[u8]), i32> {
    let pos = bytes.iter().position(|&b| b == 0).ok_or(libc::EINVAL)?;
    let cstr = CStr::from_bytes_with_nul(&bytes[..=pos]).map_err(|_| libc::EINVAL)?;
    Ok((cstr, &bytes[pos + 1..]))
}

fn errno_from_last() -> i32 {
    std::io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO)
}

fn proc_fd_path(fd: RawFd) -> CString {
    CString::new(format!("/proc/self/fd/{fd}")).expect("proc fd path has no interior NUL")
}

fn fstat_empty_path(fd: RawFd) -> Result<libc::stat, i32> {
    // SAFETY: `libc::stat` is a plain C struct for which all-zero is a valid bit pattern.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `st` is valid writable memory and `""` is a valid NUL-terminated string.
    let rc = unsafe { libc::fstatat(fd, c"".as_ptr(), &raw mut st, libc::AT_EMPTY_PATH) };
    if rc != 0 {
        return Err(errno_from_last());
    }
    Ok(st)
}

fn stat_to_fuse_attr(st: &libc::stat) -> FuseAttr {
    #[allow(clippy::unnecessary_cast)] // nlink_t is u64 on x86_64 and u32 on aarch64
    let nlink = st.st_nlink as u32;
    FuseAttr {
        ino: st.st_ino,
        size: st.st_size as u64,
        blocks: st.st_blocks as u64,
        atime: st.st_atime as u64,
        mtime: st.st_mtime as u64,
        ctime: st.st_ctime as u64,
        atimensec: st.st_atime_nsec as u32,
        mtimensec: st.st_mtime_nsec as u32,
        ctimensec: st.st_ctime_nsec as u32,
        mode: st.st_mode,
        nlink,
        uid: st.st_uid,
        gid: st.st_gid,
        rdev: st.st_rdev as u32,
        blksize: st.st_blksize as u32,
        flags: 0,
    }
}

fn open_o_path(dir_fd: RawFd, name: &CStr) -> Result<OwnedFd, i32> {
    // SAFETY: `name` is a valid NUL-terminated C string.
    let raw = unsafe {
        libc::openat(
            dir_fd,
            name.as_ptr(),
            libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        return Err(errno_from_last());
    }
    // SAFETY: `raw` is a newly opened valid file descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn open_dir_for_read(dir_o_path: RawFd) -> Result<OwnedFd, i32> {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC;
    // SAFETY: `"."` is a valid NUL-terminated string.
    let raw = unsafe { libc::openat(dir_o_path, c".".as_ptr(), flags) };
    if raw >= 0 {
        // SAFETY: `raw` is a newly opened valid file descriptor.
        return Ok(unsafe { OwnedFd::from_raw_fd(raw) });
    }
    let err = errno_from_last();
    if err != libc::EACCES {
        return Err(err);
    }
    // readable non-searchable directories (e.g. 0444) reject openat(".") with EACCES; reopen via
    // /proc/self/fd so the kernel checks only read permission on the directory itself.
    let path = proc_fd_path(dir_o_path);
    // SAFETY: `path` is a valid NUL-terminated C string.
    let raw = unsafe { libc::open(path.as_ptr(), flags) };
    if raw < 0 {
        return Err(errno_from_last());
    }
    // SAFETY: `raw` is a newly opened valid file descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn read_all_dir_records(dir_fd: RawFd, force_dt_unknown: bool) -> Result<Vec<DirRecord>, i32> {
    // SAFETY: `dir_fd` is a valid open directory fd; we rewind and duplicate before handing to fdopendir.
    let dup_fd = unsafe { libc::fcntl(dir_fd, libc::F_DUPFD_CLOEXEC, 0) };
    if dup_fd < 0 {
        return Err(errno_from_last());
    }
    // SAFETY: `dup_fd` is a fresh valid directory fd.
    if unsafe { libc::lseek(dup_fd, 0, libc::SEEK_SET) } < 0 {
        let err = errno_from_last();
        // SAFETY: closing our fresh duplicate on error.
        unsafe { libc::close(dup_fd) };
        return Err(err);
    }
    // SAFETY: `fdopendir` takes ownership of `dup_fd`.
    let dirp = unsafe { libc::fdopendir(dup_fd) };
    if dirp.is_null() {
        let err = errno_from_last();
        // SAFETY: `fdopendir` failed, so we still own `dup_fd`.
        unsafe { libc::close(dup_fd) };
        return Err(err);
    }
    let mut records = Vec::new();
    let result = loop {
        // clear errno before readdir per POSIX contract
        set_errno(0);
        // SAFETY: `dirp` is a valid open DIR*.
        let entry = unsafe { libc::readdir(dirp) };
        if entry.is_null() {
            let err = get_errno();
            if err != 0 {
                break Err(err);
            }
            break Ok(());
        }
        // SAFETY: `entry` is non-null and valid until the next `readdir` / `closedir`.
        let (ino, d_type, name) = unsafe {
            let name_ptr = (&raw const (*entry).d_name).cast::<libc::c_char>();
            let name = CStr::from_ptr(name_ptr).to_bytes().to_vec();
            let d_type = if force_dt_unknown {
                libc::DT_UNKNOWN as u32
            } else {
                (*entry).d_type as u32
            };
            ((*entry).d_ino, d_type, name)
        };
        records.push(DirRecord { ino, name, d_type });
    };
    // SAFETY: `dirp` is non-null and owned here.
    unsafe { libc::closedir(dirp) };
    result?;
    Ok(records)
}

fn set_errno(val: i32) {
    // SAFETY: `libc::__errno_location()` returns a valid writable thread-local pointer.
    unsafe { *libc::__errno_location() = val };
}

fn get_errno() -> i32 {
    // SAFETY: `libc::__errno_location()` returns a valid readable thread-local pointer.
    unsafe { *libc::__errno_location() }
}

impl Server {
    fn inode_fd(&self, nodeid: u64) -> Result<Arc<OwnedFd>, i32> {
        self.inodes
            .lock()
            .expect("inode table lock poisoned")
            .get_fd(nodeid)
            .ok_or(libc::ENOENT)
    }
    fn file_fd(&self, fh: u64) -> Result<Arc<OwnedFd>, i32> {
        self.files
            .lock()
            .expect("file table lock poisoned")
            .get(&fh)
            .cloned()
            .ok_or(libc::EBADF)
    }
    fn dir_handle(&self, fh: u64) -> Result<Arc<Mutex<DirHandle>>, i32> {
        self.dirs
            .lock()
            .expect("dir table lock poisoned")
            .get(&fh)
            .cloned()
            .ok_or(libc::EBADF)
    }
    fn register_child(&self, parent_fd: RawFd, name: &CStr) -> Result<FuseEntryOut, i32> {
        let fd = open_o_path(parent_fd, name)?;
        let st = fstat_empty_path(fd.as_raw_fd())?;
        let key = (st.st_dev, st.st_ino);
        let nodeid = self
            .inodes
            .lock()
            .expect("inode table lock poisoned")
            .insert_or_ref(fd, key);
        Ok(FuseEntryOut {
            nodeid,
            generation: 0,
            entry_valid: 0,
            attr_valid: 0,
            entry_valid_nsec: 0,
            attr_valid_nsec: 0,
            attr: stat_to_fuse_attr(&st),
        })
    }
    fn send_reply(&self, unique: u64, error: i32, payload: &[u8]) {
        let header = FuseOutHeader {
            len: (std::mem::size_of::<FuseOutHeader>() + payload.len()) as u32,
            error,
            unique,
        };
        let iovs = [
            libc::iovec {
                iov_base: (&raw const header).cast::<libc::c_void>().cast_mut(),
                iov_len: std::mem::size_of::<FuseOutHeader>(),
            },
            libc::iovec {
                iov_base: payload.as_ptr().cast::<libc::c_void>().cast_mut(),
                iov_len: payload.len(),
            },
        ];
        let count = if payload.is_empty() { 1 } else { 2 };
        // SAFETY: `iovs` points to valid memory for the duration of `writev`.
        let _ = unsafe { libc::writev(self.dev_fd.as_raw_fd(), iovs.as_ptr(), count) };
    }
    fn handle_request(&self, hdr: &FuseInHeader, body: &[u8]) {
        match hdr.opcode {
            FUSE_INIT => self.handle_init(hdr.unique, body),
            FUSE_DESTROY => self.send_reply(hdr.unique, 0, &[]),
            FUSE_INTERRUPT => {}
            FUSE_FORGET => {
                if let Ok(req) = read_struct::<FuseForgetIn>(body) {
                    self.inodes
                        .lock()
                        .expect("inode table lock poisoned")
                        .forget(hdr.nodeid, req.nlookup);
                }
            }
            FUSE_BATCH_FORGET => {
                if let Ok(req) = read_struct::<FuseBatchForgetIn>(body) {
                    let mut rest = &body[std::mem::size_of::<FuseBatchForgetIn>()..];
                    let mut table = self.inodes.lock().expect("inode table lock poisoned");
                    for _ in 0..req.count {
                        let Ok(item) = read_struct::<FuseForgetOne>(rest) else {
                            break;
                        };
                        table.forget(item.nodeid, item.nlookup);
                        rest = &rest[std::mem::size_of::<FuseForgetOne>()..];
                    }
                }
            }
            FUSE_LOOKUP => self.reply_result(hdr.unique, self.op_lookup(hdr.nodeid, body)),
            FUSE_GETATTR => self.reply_result(hdr.unique, self.op_getattr(hdr.nodeid, body)),
            FUSE_SETATTR => self.reply_result(hdr.unique, self.op_setattr(hdr.nodeid, body)),
            FUSE_READLINK => self.reply_bytes(hdr.unique, self.op_readlink(hdr.nodeid)),
            FUSE_SYMLINK => self.reply_result(hdr.unique, self.op_symlink(hdr.nodeid, body)),
            FUSE_MKNOD => self.reply_result(hdr.unique, self.op_mknod(hdr.nodeid, body)),
            FUSE_MKDIR => self.reply_result(hdr.unique, self.op_mkdir(hdr.nodeid, body)),
            FUSE_UNLINK => self.reply_unit(hdr.unique, self.op_unlink(hdr.nodeid, body, 0)),
            FUSE_RMDIR => self.reply_unit(
                hdr.unique,
                self.op_unlink(hdr.nodeid, body, libc::AT_REMOVEDIR),
            ),
            FUSE_RENAME => self.reply_unit(hdr.unique, self.op_rename(hdr.nodeid, body, false)),
            FUSE_RENAME2 => self.reply_unit(hdr.unique, self.op_rename(hdr.nodeid, body, true)),
            FUSE_LINK => self.reply_result(hdr.unique, self.op_link(hdr.nodeid, body)),
            FUSE_OPEN => self.reply_result(hdr.unique, self.op_open(hdr.nodeid, body)),
            FUSE_CREATE => self.reply_bytes(hdr.unique, self.op_create(hdr.nodeid, body)),
            FUSE_READ => self.reply_bytes(hdr.unique, self.op_read(body)),
            FUSE_WRITE => self.reply_result(hdr.unique, self.op_write(body)),
            FUSE_FLUSH => self.send_reply(hdr.unique, 0, &[]),
            FUSE_RELEASE => self.reply_unit(hdr.unique, self.op_release(body)),
            FUSE_FSYNC => self.reply_unit(hdr.unique, self.op_fsync(body, false)),
            FUSE_OPENDIR => self.reply_result(hdr.unique, self.op_opendir(hdr.nodeid)),
            FUSE_READDIR => self.reply_bytes(hdr.unique, self.op_readdir(body)),
            FUSE_RELEASEDIR => self.reply_unit(hdr.unique, self.op_releasedir(body)),
            FUSE_FSYNCDIR => self.reply_unit(hdr.unique, self.op_fsync(body, true)),
            FUSE_STATFS => self.reply_result(hdr.unique, self.op_statfs()),
            FUSE_LSEEK => self.reply_result(hdr.unique, self.op_lseek(body)),
            FUSE_GETXATTR => self.reply_bytes(hdr.unique, self.op_getxattr(hdr.nodeid, body)),
            FUSE_LISTXATTR => self.reply_bytes(hdr.unique, self.op_listxattr(hdr.nodeid, body)),
            FUSE_SETXATTR => self.reply_unit(hdr.unique, self.op_setxattr(hdr.nodeid, body)),
            FUSE_REMOVEXATTR => self.reply_unit(hdr.unique, self.op_removexattr(hdr.nodeid, body)),
            FUSE_COPY_FILE_RANGE | FUSE_COPY_FILE_RANGE_64 => {
                let err = if self.config.no_seek_data {
                    libc::EOPNOTSUPP
                } else {
                    libc::ENOSYS
                };
                self.send_reply(hdr.unique, -err, &[]);
            }
            FUSE_FALLOCATE => self.send_reply(hdr.unique, -libc::EOPNOTSUPP, &[]),
            FUSE_ACCESS | FUSE_STATX => self.send_reply(hdr.unique, -libc::ENOSYS, &[]),
            _ => self.send_reply(hdr.unique, -libc::ENOSYS, &[]),
        }
    }
    fn reply_result<T: Pod>(&self, unique: u64, result: Result<T, i32>) {
        match result {
            Ok(val) => self.send_reply(unique, 0, as_bytes(&val)),
            Err(errno) => self.send_reply(unique, -errno, &[]),
        }
    }
    fn reply_bytes(&self, unique: u64, result: Result<Vec<u8>, i32>) {
        match result {
            Ok(bytes) => self.send_reply(unique, 0, &bytes),
            Err(errno) => self.send_reply(unique, -errno, &[]),
        }
    }
    fn reply_unit(&self, unique: u64, result: Result<(), i32>) {
        match result {
            Ok(()) => self.send_reply(unique, 0, &[]),
            Err(errno) => self.send_reply(unique, -errno, &[]),
        }
    }
    fn handle_init(&self, unique: u64, body: &[u8]) {
        let Ok(req) = read_struct::<FuseInitIn>(body) else {
            self.send_reply(unique, -libc::EINVAL, &[]);
            return;
        };
        let minor = req.minor.min(FUSE_MAX_MINOR_VERSION);
        let desired = FUSE_ASYNC_READ
            | FUSE_ATOMIC_O_TRUNC
            | FUSE_BIG_WRITES
            | FUSE_DONT_MASK
            | FUSE_PARALLEL_DIROPS
            | FUSE_HANDLE_KILLPRIV
            | FUSE_ABORT_ERROR
            | FUSE_MAX_PAGES;
        let out = FuseInitOut {
            major: FUSE_KERNEL_VERSION,
            minor,
            max_readahead: req.max_readahead.min(128 * 1024),
            flags: req.flags & desired,
            max_background: 16,
            congestion_threshold: 12,
            max_write: FUSE_MAX_WRITE,
            time_gran: 1,
            max_pages: (FUSE_MAX_WRITE / 4096) as u16,
            ..Default::default()
        };
        self.send_reply(unique, 0, as_bytes(&out));
    }
    fn op_lookup(&self, parent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let (name, _) = split_cstr(body)?;
        let parent_fd = self.inode_fd(parent)?;
        self.register_child(parent_fd.as_raw_fd(), name)
    }
    fn op_getattr(&self, nodeid: u64, body: &[u8]) -> Result<FuseAttrOut, i32> {
        let req = read_struct::<FuseGetattrIn>(body)?;
        let st = if (req.getattr_flags & FUSE_GETATTR_FH) != 0 {
            let fd = self.file_fd(req.fh)?;
            fstat_empty_path(fd.as_raw_fd())?
        } else {
            let fd = self.inode_fd(nodeid)?;
            fstat_empty_path(fd.as_raw_fd())?
        };
        Ok(FuseAttrOut {
            attr_valid: 0,
            attr_valid_nsec: 0,
            dummy: 0,
            attr: stat_to_fuse_attr(&st),
        })
    }
    fn op_setattr(&self, nodeid: u64, body: &[u8]) -> Result<FuseAttrOut, i32> {
        let req = read_struct::<FuseSetattrIn>(body)?;
        let inode_fd = self.inode_fd(nodeid)?;
        let fh_fd = if (req.valid & FATTR_FH) != 0 {
            Some(self.file_fd(req.fh)?)
        } else {
            None
        };
        if (req.valid & (FATTR_UID | FATTR_GID)) != 0 {
            let uid = if (req.valid & FATTR_UID) != 0 {
                req.uid
            } else {
                u32::MAX
            };
            let gid = if (req.valid & FATTR_GID) != 0 {
                req.gid
            } else {
                u32::MAX
            };
            // SAFETY: `""` is NUL-terminated and `inode_fd` is valid.
            let rc = unsafe {
                libc::fchownat(
                    inode_fd.as_raw_fd(),
                    c"".as_ptr(),
                    uid,
                    gid,
                    libc::AT_EMPTY_PATH,
                )
            };
            if rc != 0 {
                return Err(errno_from_last());
            }
        }
        if (req.valid & FATTR_SIZE) != 0 {
            if let Some(fd) = &fh_fd {
                // SAFETY: `fd` is a valid open file descriptor.
                if unsafe { libc::ftruncate(fd.as_raw_fd(), req.size as libc::off_t) } != 0 {
                    return Err(errno_from_last());
                }
            } else {
                let path = proc_fd_path(inode_fd.as_raw_fd());
                // SAFETY: `path` is NUL-terminated.
                if unsafe { libc::truncate(path.as_ptr(), req.size as libc::off_t) } != 0 {
                    return Err(errno_from_last());
                }
            }
        }
        if (req.valid & FATTR_MODE) != 0 {
            if let Some(fd) = &fh_fd {
                // SAFETY: `fd` is a valid open file descriptor.
                if unsafe { libc::fchmod(fd.as_raw_fd(), req.mode) } != 0 {
                    return Err(errno_from_last());
                }
            } else {
                let path = proc_fd_path(inode_fd.as_raw_fd());
                // SAFETY: `path` is NUL-terminated.
                if unsafe { libc::chmod(path.as_ptr(), req.mode) } != 0 {
                    return Err(errno_from_last());
                }
            }
        } else if (req.valid & FATTR_KILL_SUIDGID) != 0 {
            let st = fstat_empty_path(inode_fd.as_raw_fd())?;
            let mut mode = st.st_mode & 0o7777;
            mode &= !libc::S_ISUID;
            if (mode & libc::S_IXGRP) != 0 {
                mode &= !libc::S_ISGID;
            }
            if mode != (st.st_mode & 0o7777) {
                let path = proc_fd_path(inode_fd.as_raw_fd());
                // SAFETY: `path` is NUL-terminated.
                let _ = unsafe { libc::chmod(path.as_ptr(), mode) };
            }
        }
        if (req.valid & (FATTR_ATIME | FATTR_MTIME | FATTR_ATIME_NOW | FATTR_MTIME_NOW)) != 0 {
            let atime = if (req.valid & FATTR_ATIME_NOW) != 0 {
                libc::timespec {
                    tv_sec: 0,
                    tv_nsec: libc::UTIME_NOW,
                }
            } else if (req.valid & FATTR_ATIME) != 0 {
                libc::timespec {
                    tv_sec: req.atime as i64,
                    tv_nsec: req.atimensec as libc::c_long,
                }
            } else {
                libc::timespec {
                    tv_sec: 0,
                    tv_nsec: libc::UTIME_OMIT,
                }
            };
            let mtime = if (req.valid & FATTR_MTIME_NOW) != 0 {
                libc::timespec {
                    tv_sec: 0,
                    tv_nsec: libc::UTIME_NOW,
                }
            } else if (req.valid & FATTR_MTIME) != 0 {
                libc::timespec {
                    tv_sec: req.mtime as i64,
                    tv_nsec: req.mtimensec as libc::c_long,
                }
            } else {
                libc::timespec {
                    tv_sec: 0,
                    tv_nsec: libc::UTIME_OMIT,
                }
            };
            let times = [atime, mtime];
            // SAFETY: `times` has 2 elements; Linux supports `utimensat(AT_EMPTY_PATH)` on O_PATH fds
            // (including symlinks).
            let rc = unsafe {
                libc::utimensat(
                    inode_fd.as_raw_fd(),
                    c"".as_ptr(),
                    times.as_ptr(),
                    libc::AT_EMPTY_PATH,
                )
            };
            if rc != 0 {
                return Err(errno_from_last());
            }
        }
        let st = fstat_empty_path(inode_fd.as_raw_fd())?;
        Ok(FuseAttrOut {
            attr_valid: 0,
            attr_valid_nsec: 0,
            dummy: 0,
            attr: stat_to_fuse_attr(&st),
        })
    }
    fn op_readlink(&self, nodeid: u64) -> Result<Vec<u8>, i32> {
        let fd = self.inode_fd(nodeid)?;
        let mut buf = vec![0u8; 4096];
        // SAFETY: `buf` is writable for `buf.len()` bytes and `""` is NUL-terminated.
        let n = unsafe {
            libc::readlinkat(
                fd.as_raw_fd(),
                c"".as_ptr(),
                buf.as_mut_ptr().cast::<libc::c_char>(),
                buf.len(),
            )
        };
        if n < 0 {
            return Err(errno_from_last());
        }
        buf.truncate(n as usize);
        Ok(buf)
    }
    fn op_symlink(&self, parent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let (name, rest) = split_cstr(body)?;
        let (target, _) = split_cstr(rest)?;
        let parent_fd = self.inode_fd(parent)?;
        // SAFETY: `target` and `name` are valid NUL-terminated strings.
        if unsafe { libc::symlinkat(target.as_ptr(), parent_fd.as_raw_fd(), name.as_ptr()) } != 0 {
            return Err(errno_from_last());
        }
        self.register_child(parent_fd.as_raw_fd(), name)
    }
    fn op_mknod(&self, parent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let req = read_struct::<FuseMknodIn>(body)?;
        let (name, _) = split_cstr(&body[std::mem::size_of::<FuseMknodIn>()..])?;
        let parent_fd = self.inode_fd(parent)?;
        let mode = (req.mode & !0o7777) | (req.mode & 0o7777 & !req.umask);
        // SAFETY: `name` is NUL-terminated.
        if unsafe {
            libc::mknodat(
                parent_fd.as_raw_fd(),
                name.as_ptr(),
                mode,
                req.rdev as libc::dev_t,
            )
        } != 0
        {
            return Err(errno_from_last());
        }
        self.register_child(parent_fd.as_raw_fd(), name)
    }
    fn op_mkdir(&self, parent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let req = read_struct::<FuseMkdirIn>(body)?;
        let (name, _) = split_cstr(&body[std::mem::size_of::<FuseMkdirIn>()..])?;
        let parent_fd = self.inode_fd(parent)?;
        let mode = req.mode & !req.umask;
        // SAFETY: `name` is NUL-terminated.
        if unsafe { libc::mkdirat(parent_fd.as_raw_fd(), name.as_ptr(), mode) } != 0 {
            return Err(errno_from_last());
        }
        self.register_child(parent_fd.as_raw_fd(), name)
    }
    fn op_unlink(&self, parent: u64, body: &[u8], flags: i32) -> Result<(), i32> {
        let (name, _) = split_cstr(body)?;
        let parent_fd = self.inode_fd(parent)?;
        // SAFETY: `name` is NUL-terminated.
        if unsafe { libc::unlinkat(parent_fd.as_raw_fd(), name.as_ptr(), flags) } != 0 {
            return Err(errno_from_last());
        }
        Ok(())
    }
    fn op_rename(&self, parent: u64, body: &[u8], with_flags: bool) -> Result<(), i32> {
        let (newdir, flags, rest) = if with_flags {
            let req = read_struct::<FuseRename2In>(body)?;
            (
                req.newdir,
                req.flags,
                &body[std::mem::size_of::<FuseRename2In>()..],
            )
        } else {
            let req = read_struct::<FuseRenameIn>(body)?;
            (req.newdir, 0, &body[std::mem::size_of::<FuseRenameIn>()..])
        };
        let (oldname, rest) = split_cstr(rest)?;
        let (newname, _) = split_cstr(rest)?;
        let old_fd = self.inode_fd(parent)?;
        let new_fd = self.inode_fd(newdir)?;
        // SAFETY: `oldname` and `newname` are valid NUL-terminated strings.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                old_fd.as_raw_fd(),
                oldname.as_ptr(),
                new_fd.as_raw_fd(),
                newname.as_ptr(),
                flags,
            )
        };
        if rc != 0 {
            return Err(errno_from_last());
        }
        Ok(())
    }
    fn op_link(&self, newparent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let req = read_struct::<FuseLinkIn>(body)?;
        let (newname, _) = split_cstr(&body[std::mem::size_of::<FuseLinkIn>()..])?;
        let old_fd = self.inode_fd(req.oldnodeid)?;
        let new_parent_fd = self.inode_fd(newparent)?;
        // link via /proc/self/fd with AT_SYMLINK_FOLLOW works without CAP_DAC_READ_SEARCH
        let proc_path = proc_fd_path(old_fd.as_raw_fd());
        // SAFETY: both paths are valid NUL-terminated strings.
        let rc = unsafe {
            libc::linkat(
                libc::AT_FDCWD,
                proc_path.as_ptr(),
                new_parent_fd.as_raw_fd(),
                newname.as_ptr(),
                libc::AT_SYMLINK_FOLLOW,
            )
        };
        if rc != 0 {
            return Err(errno_from_last());
        }
        self.register_child(new_parent_fd.as_raw_fd(), newname)
    }
    fn op_open(&self, nodeid: u64, body: &[u8]) -> Result<FuseOpenOut, i32> {
        let req = read_struct::<FuseOpenIn>(body)?;
        let inode_fd = self.inode_fd(nodeid)?;
        // FUSE VFS already enforced O_NOFOLLOW during lookup and resolves append offsets into
        // `fuse_write_in.offset`; keeping O_NOFOLLOW on `/proc/self/fd/<n>` yields ELOOP, and
        // O_DIRECT would reject unaligned packet buffers in op_read/op_write
        let flags = (req.flags as i32)
            & !(libc::O_CREAT
                | libc::O_EXCL
                | libc::O_NOCTTY
                | libc::O_APPEND
                | libc::O_NOFOLLOW
                | libc::O_DIRECT);
        let path = proc_fd_path(inode_fd.as_raw_fd());
        // SAFETY: `path` is NUL-terminated.
        let raw = unsafe { libc::open(path.as_ptr(), flags | libc::O_CLOEXEC) };
        if raw < 0 {
            return Err(errno_from_last());
        }
        // SAFETY: `raw` is a newly opened valid file descriptor.
        let fd = Arc::new(unsafe { OwnedFd::from_raw_fd(raw) });
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.files
            .lock()
            .expect("file table lock poisoned")
            .insert(fh, fd);
        Ok(FuseOpenOut {
            fh,
            open_flags: 0,
            backing_id: 0,
        })
    }
    fn op_create(&self, parent: u64, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req = read_struct::<FuseCreateIn>(body)?;
        let (name, _) = split_cstr(&body[std::mem::size_of::<FuseCreateIn>()..])?;
        let parent_fd = self.inode_fd(parent)?;
        let flags = ((req.flags as i32) & !(libc::O_NOCTTY | libc::O_APPEND | libc::O_DIRECT))
            | libc::O_CREAT
            | libc::O_NOFOLLOW;
        let mode = req.mode & !req.umask;
        // SAFETY: `name` is NUL-terminated.
        let raw = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                name.as_ptr(),
                flags | libc::O_CLOEXEC,
                mode,
            )
        };
        if raw < 0 {
            return Err(errno_from_last());
        }
        // SAFETY: `raw` is a newly opened valid file descriptor.
        let file_fd = Arc::new(unsafe { OwnedFd::from_raw_fd(raw) });
        let entry = self.register_child(parent_fd.as_raw_fd(), name)?;
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.files
            .lock()
            .expect("file table lock poisoned")
            .insert(fh, file_fd);
        let open_out = FuseOpenOut {
            fh,
            open_flags: 0,
            backing_id: 0,
        };
        let mut out = Vec::with_capacity(
            std::mem::size_of::<FuseEntryOut>() + std::mem::size_of::<FuseOpenOut>(),
        );
        out.extend_from_slice(as_bytes(&entry));
        out.extend_from_slice(as_bytes(&open_out));
        Ok(out)
    }
    fn op_read(&self, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req = read_struct::<FuseReadIn>(body)?;
        let fd = self.file_fd(req.fh)?;
        let mut buf = vec![0u8; req.size as usize];
        // SAFETY: `buf` is writable for `buf.len()` bytes.
        let n = unsafe {
            libc::pread(
                fd.as_raw_fd(),
                buf.as_mut_ptr().cast::<libc::c_void>(),
                buf.len(),
                req.offset as libc::off_t,
            )
        };
        if n < 0 {
            return Err(errno_from_last());
        }
        buf.truncate(n as usize);
        Ok(buf)
    }
    fn op_write(&self, body: &[u8]) -> Result<FuseWriteOut, i32> {
        let req = read_struct::<FuseWriteIn>(body)?;
        let data = &body[std::mem::size_of::<FuseWriteIn>()..];
        let to_write = data.get(..req.size as usize).ok_or(libc::EINVAL)?;
        let fd = self.file_fd(req.fh)?;
        // SAFETY: `to_write` points to readable bytes for `to_write.len()`.
        let n = unsafe {
            libc::pwrite(
                fd.as_raw_fd(),
                to_write.as_ptr().cast::<libc::c_void>(),
                to_write.len(),
                req.offset as libc::off_t,
            )
        };
        if n < 0 {
            return Err(errno_from_last());
        }
        Ok(FuseWriteOut {
            size: n as u32,
            padding: 0,
        })
    }
    fn op_release(&self, body: &[u8]) -> Result<(), i32> {
        let req = read_struct::<FuseReleaseIn>(body)?;
        self.files
            .lock()
            .expect("file table lock poisoned")
            .remove(&req.fh);
        Ok(())
    }
    fn op_fsync(&self, body: &[u8], is_dir: bool) -> Result<(), i32> {
        let req = read_struct::<FuseFsyncIn>(body)?;
        let sync_fd = |raw_fd: RawFd| {
            // SAFETY: caller holds the owning `Arc<OwnedFd>` or `DirHandle` guard across the call.
            let rc = unsafe {
                if (req.fsync_flags & FUSE_FSYNC_FDATASYNC) != 0 {
                    libc::fdatasync(raw_fd)
                } else {
                    libc::fsync(raw_fd)
                }
            };
            if rc != 0 {
                Err(errno_from_last())
            } else {
                Ok(())
            }
        };
        if is_dir {
            let handle = self.dir_handle(req.fh)?;
            let guard = handle.lock().expect("dir handle lock poisoned");
            sync_fd(guard.fd.as_raw_fd())
        } else {
            let fd = self.file_fd(req.fh)?;
            sync_fd(fd.as_raw_fd())
        }
    }
    fn op_opendir(&self, nodeid: u64) -> Result<FuseOpenOut, i32> {
        let inode_fd = self.inode_fd(nodeid)?;
        let fd = open_dir_for_read(inode_fd.as_raw_fd())?;
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.dirs
            .lock()
            .expect("dir table lock poisoned")
            .insert(fh, Arc::new(Mutex::new(DirHandle { fd, entries: None })));
        let open_flags = if self.config.nonseekable {
            FOPEN_NONSEEKABLE
        } else {
            0
        };
        Ok(FuseOpenOut {
            fh,
            open_flags,
            backing_id: 0,
        })
    }
    fn op_readdir(&self, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req = read_struct::<FuseReadIn>(body)?;
        let handle = self.dir_handle(req.fh)?;
        let mut guard = handle.lock().expect("dir handle lock poisoned");
        if req.offset == 0 || guard.entries.is_none() {
            let entries = read_all_dir_records(guard.fd.as_raw_fd(), self.config.dt_unknown)?;
            guard.entries = Some(entries);
        }
        let entries = guard.entries.as_ref().expect("entries populated above");
        let cap = req.size as usize;
        let mut out = Vec::with_capacity(cap.min(64 * 1024));
        let start = req.offset as usize;
        for (idx, rec) in entries.iter().enumerate().skip(start) {
            let unaligned = std::mem::size_of::<FuseDirent>() + rec.name.len();
            let aligned = (unaligned + 7) & !7;
            if out.len() + aligned > cap {
                break;
            }
            let dirent = FuseDirent {
                ino: rec.ino,
                off: (idx + 1) as u64,
                namelen: rec.name.len() as u32,
                r#type: rec.d_type,
            };
            out.extend_from_slice(as_bytes(&dirent));
            out.extend_from_slice(&rec.name);
            out.resize(out.len() + (aligned - unaligned), 0);
        }
        Ok(out)
    }
    fn op_releasedir(&self, body: &[u8]) -> Result<(), i32> {
        let req = read_struct::<FuseReleaseIn>(body)?;
        self.dirs
            .lock()
            .expect("dir table lock poisoned")
            .remove(&req.fh);
        Ok(())
    }
    fn op_statfs(&self) -> Result<FuseKstatfs, i32> {
        let root_fd = self.inode_fd(FUSE_ROOT_ID)?;
        // SAFETY: `libc::statvfs` is a plain C struct for which all-zero is valid.
        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: `st` is valid writable memory.
        if unsafe { libc::fstatvfs(root_fd.as_raw_fd(), &raw mut st) } != 0 {
            return Err(errno_from_last());
        }
        Ok(FuseKstatfs {
            blocks: st.f_blocks,
            bfree: st.f_bfree,
            bavail: st.f_bavail,
            files: st.f_files,
            ffree: st.f_ffree,
            bsize: st.f_bsize as u32,
            namelen: st.f_namemax as u32,
            frsize: st.f_frsize as u32,
            padding: 0,
            spare: [0; 6],
        })
    }
    fn op_lseek(&self, body: &[u8]) -> Result<FuseLseekOut, i32> {
        if self.config.no_seek_data {
            return Err(libc::EOPNOTSUPP);
        }
        let req = read_struct::<FuseLseekIn>(body)?;
        let fd = self.file_fd(req.fh)?;
        // SAFETY: `fd` is a valid open file descriptor.
        let off =
            unsafe { libc::lseek(fd.as_raw_fd(), req.offset as libc::off_t, req.whence as i32) };
        if off < 0 {
            return Err(errno_from_last());
        }
        Ok(FuseLseekOut { offset: off as u64 })
    }
    fn xattr_proc_path(&self, nodeid: u64) -> Result<(Arc<OwnedFd>, CString), i32> {
        if self.config.no_xattr {
            return Err(libc::EOPNOTSUPP);
        }
        let fd = self.inode_fd(nodeid)?;
        let st = fstat_empty_path(fd.as_raw_fd())?;
        // `/proc/self/fd/<symlink_o_path>` would dereference to the symlink target
        if (st.st_mode & libc::S_IFMT) == libc::S_IFLNK {
            return Err(libc::EOPNOTSUPP);
        }
        let path = proc_fd_path(fd.as_raw_fd());
        Ok((fd, path))
    }
    fn op_getxattr(&self, nodeid: u64, body: &[u8]) -> Result<Vec<u8>, i32> {
        let (_fd, path) = self.xattr_proc_path(nodeid)?;
        let req = read_struct::<FuseGetxattrIn>(body)?;
        let (name, _) = split_cstr(&body[std::mem::size_of::<FuseGetxattrIn>()..])?;
        if req.size == 0 {
            // SAFETY: both pointers are NUL-terminated C strings.
            let n =
                unsafe { libc::getxattr(path.as_ptr(), name.as_ptr(), std::ptr::null_mut(), 0) };
            if n < 0 {
                return Err(errno_from_last());
            }
            let out = FuseGetxattrOut {
                size: n as u32,
                padding: 0,
            };
            return Ok(as_bytes(&out).to_vec());
        }
        let mut buf = vec![0u8; req.size as usize];
        // SAFETY: `buf` is writable for `buf.len()` bytes.
        let n = unsafe {
            libc::getxattr(
                path.as_ptr(),
                name.as_ptr(),
                buf.as_mut_ptr().cast::<libc::c_void>(),
                buf.len(),
            )
        };
        if n < 0 {
            return Err(errno_from_last());
        }
        buf.truncate(n as usize);
        Ok(buf)
    }
    fn op_listxattr(&self, nodeid: u64, body: &[u8]) -> Result<Vec<u8>, i32> {
        let (_fd, path) = self.xattr_proc_path(nodeid)?;
        let req = read_struct::<FuseGetxattrIn>(body)?;
        if req.size == 0 {
            // SAFETY: `path` is NUL-terminated.
            let n = unsafe { libc::listxattr(path.as_ptr(), std::ptr::null_mut(), 0) };
            if n < 0 {
                return Err(errno_from_last());
            }
            let out = FuseGetxattrOut {
                size: n as u32,
                padding: 0,
            };
            return Ok(as_bytes(&out).to_vec());
        }
        let mut buf = vec![0u8; req.size as usize];
        // SAFETY: `buf` is writable for `buf.len()` bytes.
        let n = unsafe {
            libc::listxattr(
                path.as_ptr(),
                buf.as_mut_ptr().cast::<libc::c_char>(),
                buf.len(),
            )
        };
        if n < 0 {
            return Err(errno_from_last());
        }
        buf.truncate(n as usize);
        Ok(buf)
    }
    fn op_setxattr(&self, nodeid: u64, body: &[u8]) -> Result<(), i32> {
        let (_fd, path) = self.xattr_proc_path(nodeid)?;
        let req = read_struct::<FuseSetxattrIn>(body)?;
        let (name, rest) = split_cstr(&body[std::mem::size_of::<FuseSetxattrIn>()..])?;
        let val = rest.get(..req.size as usize).ok_or(libc::EINVAL)?;
        // SAFETY: `path` and `name` are NUL-terminated and `val` has `val.len()` readable bytes.
        let rc = unsafe {
            libc::setxattr(
                path.as_ptr(),
                name.as_ptr(),
                val.as_ptr().cast::<libc::c_void>(),
                val.len(),
                req.flags as i32,
            )
        };
        if rc != 0 {
            return Err(errno_from_last());
        }
        Ok(())
    }
    fn op_removexattr(&self, nodeid: u64, body: &[u8]) -> Result<(), i32> {
        let (_fd, path) = self.xattr_proc_path(nodeid)?;
        let (name, _) = split_cstr(body)?;
        // SAFETY: `path` and `name` are NUL-terminated.
        if unsafe { libc::removexattr(path.as_ptr(), name.as_ptr()) } != 0 {
            return Err(errno_from_last());
        }
        Ok(())
    }
    fn worker_loop(self: Arc<Self>) {
        let mut buf = vec![0u8; FUSE_READ_BUF_LEN];
        loop {
            // SAFETY: `buf` is writable for `buf.len()` bytes.
            let n = unsafe {
                libc::read(
                    self.dev_fd.as_raw_fd(),
                    buf.as_mut_ptr().cast::<libc::c_void>(),
                    buf.len(),
                )
            };
            if n < 0 {
                let err = errno_from_last();
                if err == libc::EINTR || err == libc::ENOENT || err == libc::EAGAIN {
                    continue;
                }
                // ENODEV / ECONNABORTED / EBADF mean the FUSE mount was unmounted or aborted
                break;
            }
            if n == 0 {
                break;
            }
            let packet = &buf[..n as usize];
            let Ok(hdr) = read_struct::<FuseInHeader>(packet) else {
                continue;
            };
            let hdr_len = std::mem::size_of::<FuseInHeader>();
            let end = (hdr.len as usize).min(packet.len());
            if end < hdr_len {
                continue;
            }
            let body = &packet[hdr_len..end];
            self.handle_request(&hdr, body);
        }
    }
}

fn mount_fuse_privileged(mount: &Path, uid: u32, gid: u32) -> Result<OwnedFd, String> {
    // SAFETY: `"/dev/fuse"` is NUL-terminated.
    let raw = unsafe { libc::open(c"/dev/fuse".as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
    if raw < 0 {
        return Err(format!(
            "open /dev/fuse failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: `raw` is a newly opened valid file descriptor.
    let dev_fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let mount_c = CString::new(mount.as_os_str().as_bytes()).map_err(|e| e.to_string())?;
    let opts = CString::new(format!(
        "fd={raw},rootmode=40000,user_id={uid},group_id={gid},default_permissions"
    ))
    .map_err(|e| e.to_string())?;
    // SAFETY: all pointers are valid NUL-terminated C strings.
    let rc = unsafe {
        libc::mount(
            c"rcp-test-fuse".as_ptr(),
            mount_c.as_ptr(),
            c"fuse.rcp-test-fuse".as_ptr(),
            0,
            opts.as_ptr().cast::<libc::c_void>(),
        )
    };
    if rc != 0 {
        return Err(format!(
            "mount fuse on {} failed: {}",
            mount.display(),
            std::io::Error::last_os_error()
        ));
    }
    // drop root privileges immediately after mount so backing operations run as the caller user
    // SAFETY: standard privilege-drop sequence (supplementary groups, gid, then uid).
    unsafe {
        if libc::setgroups(0, std::ptr::null()) != 0 {
            return Err(format!(
                "setgroups failed: {}",
                std::io::Error::last_os_error()
            ));
        }
        if libc::setgid(gid) != 0 {
            return Err(format!(
                "setgid({gid}) failed: {}",
                std::io::Error::last_os_error()
            ));
        }
        if libc::setuid(uid) != 0 {
            return Err(format!(
                "setuid({uid}) failed: {}",
                std::io::Error::last_os_error()
            ));
        }
    }
    Ok(dev_fd)
}

fn mount_fuse_via_fusermount(mount: &Path) -> Result<OwnedFd, String> {
    let mut sv = [0i32; 2];
    // SAFETY: `sv` is a valid 2-int array.
    if unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, sv.as_mut_ptr()) } != 0 {
        return Err(format!(
            "socketpair failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: both socket fds were just created.
    let parent_sock = unsafe { OwnedFd::from_raw_fd(sv[0]) };
    let child_sock = unsafe { OwnedFd::from_raw_fd(sv[1]) };
    // clear FD_CLOEXEC on child_sock so fusermount3 inherits `_FUSE_COMMFD`
    // SAFETY: `child_sock` is a valid fd.
    let flags = unsafe { libc::fcntl(child_sock.as_raw_fd(), libc::F_GETFD) };
    if flags < 0
        || unsafe {
            libc::fcntl(
                child_sock.as_raw_fd(),
                libc::F_SETFD,
                flags & !libc::FD_CLOEXEC,
            )
        } < 0
    {
        return Err(format!(
            "clearing CLOEXEC on commfd failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    let helper = if std::process::Command::new("fusermount3")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok()
    {
        "fusermount3"
    } else {
        "fusermount"
    };
    let mut child = std::process::Command::new(helper)
        .args(["-o", "fsname=rcp-test-fuse,default_permissions", "--"])
        .arg(mount)
        .env("_FUSE_COMMFD", child_sock.as_raw_fd().to_string())
        .spawn()
        .map_err(|e| format!("spawning {helper} failed: {e}"))?;
    drop(child_sock);
    let mut data = [0u8; 1];
    let mut iov = libc::iovec {
        iov_base: data.as_mut_ptr().cast::<libc::c_void>(),
        iov_len: data.len(),
    };
    // allocate aligned control message buffer for SCM_RIGHTS carrying one RawFd
    #[repr(C)]
    struct CmsgSpace {
        _align: [libc::cmsghdr; 0],
        buf: [u8; 64],
    }
    let mut cmsg_space = CmsgSpace {
        _align: [],
        buf: [0u8; 64],
    };
    // SAFETY: `libc::msghdr` is a plain C struct for which all-zero is valid.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_space.buf.as_mut_ptr().cast::<libc::c_void>();
    #[allow(clippy::unnecessary_cast)] // msg_controllen is usize on glibc and u32 on musl
    {
        msg.msg_controllen = std::mem::size_of::<CmsgSpace>() as _;
    }
    // SAFETY: `msg` and its pointed buffers are valid for the duration of `recvmsg`.
    let n = unsafe {
        libc::recvmsg(
            parent_sock.as_raw_fd(),
            &raw mut msg,
            libc::MSG_CMSG_CLOEXEC,
        )
    };
    let recv_err = (n < 0).then(std::io::Error::last_os_error);
    let status = child
        .wait()
        .map_err(|e| format!("waiting for {helper} failed: {e}"))?;
    if !status.success() {
        return Err(format!("{helper} exited with {status}"));
    }
    if let Some(err) = recv_err {
        return Err(format!("recvmsg from {helper} failed: {err}"));
    }
    if (msg.msg_flags & libc::MSG_CTRUNC) != 0 {
        return Err(format!("{helper} control message was truncated"));
    }
    // SAFETY: `CMSG_LEN` computes the required length for one `RawFd` payload.
    let min_cmsg_len = unsafe { libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) as usize };
    // SAFETY: iterating valid control messages populated by the kernel in `msg`.
    let received_fd = unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&raw const msg);
        let mut found = None;
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET
                && (*cmsg).cmsg_type == libc::SCM_RIGHTS
                && ((*cmsg).cmsg_len as usize) >= min_cmsg_len
            {
                let mut fd: RawFd = -1;
                std::ptr::copy_nonoverlapping(
                    libc::CMSG_DATA(cmsg),
                    (&raw mut fd).cast::<u8>(),
                    std::mem::size_of::<RawFd>(),
                );
                found = Some(fd);
                break;
            }
            cmsg = libc::CMSG_NXTHDR(&raw const msg, cmsg);
        }
        found
    }
    .ok_or_else(|| format!("{helper} did not pass a /dev/fuse fd"))?;
    if received_fd < 0 {
        return Err(format!("{helper} passed invalid fd {received_fd}"));
    }
    // SAFETY: `received_fd` was just delivered via SCM_RIGHTS with MSG_CMSG_CLOEXEC.
    Ok(unsafe { OwnedFd::from_raw_fd(received_fd) })
}

fn write_ready_marker(path: &Path) -> Result<(), String> {
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::File::create(&tmp)
        .map_err(|e| format!("creating ready marker {}: {e}", tmp.display()))?;
    file.write_all(b"ready\n")
        .map_err(|e| format!("writing ready marker: {e}"))?;
    file.sync_all()
        .map_err(|e| format!("syncing ready marker: {e}"))?;
    std::fs::rename(&tmp, path)
        .map_err(|e| format!("renaming ready marker to {}: {e}", path.display()))
}

fn open_backing_root(path: &Path) -> Result<(OwnedFd, (u64, u64)), String> {
    let cpath = CString::new(path.as_os_str().as_bytes()).map_err(|e| e.to_string())?;
    // SAFETY: `cpath` is NUL-terminated.
    let raw = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        return Err(format!(
            "opening backing dir {}: {}",
            path.display(),
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: `raw` is a newly opened valid file descriptor.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let st = fstat_empty_path(fd.as_raw_fd())
        .map_err(|e| format!("stat backing dir {}: errno {e}", path.display()))?;
    Ok((fd, (st.st_dev, st.st_ino)))
}

fn run() -> Result<(), String> {
    let config = Config::parse()?;
    // let the FUSE caller's umask (via FUSE_DONT_MASK) control file creation modes
    // SAFETY: `umask` is always safe to call.
    unsafe {
        libc::umask(0);
    }
    // SAFETY: `geteuid` is always safe to call.
    let euid = unsafe { libc::geteuid() };
    let dev_fd = if euid == 0 {
        let uid = config
            .uid
            .ok_or("running as root requires --uid <uid> so privileges can be dropped")?;
        let gid = config
            .gid
            .ok_or("running as root requires --gid <gid> so privileges can be dropped")?;
        mount_fuse_privileged(&config.mount, uid, gid)?
    } else {
        mount_fuse_via_fusermount(&config.mount)?
    };
    let (root_fd, root_key) = open_backing_root(&config.backing)?;
    let ready_file = config.ready_file.clone();
    let server = Arc::new(Server {
        config,
        dev_fd,
        inodes: Mutex::new(InodeTable::new(root_fd, root_key)),
        files: Mutex::new(HashMap::new()),
        dirs: Mutex::new(HashMap::new()),
        next_fh: AtomicU64::new(1),
    });
    let mut handles = Vec::with_capacity(WORKER_THREADS);
    for _ in 0..WORKER_THREADS {
        let srv = Arc::clone(&server);
        handles.push(std::thread::spawn(move || srv.worker_loop()));
    }
    if let Some(marker) = &ready_file {
        write_ready_marker(marker)?;
    }
    for handle in handles {
        let _ = handle.join();
    }
    Ok(())
}

fn main() -> std::process::ExitCode {
    if let Err(err) = run() {
        eprintln!("rcp_test_fuse: {err}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}
