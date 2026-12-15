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
//! - `--direct-io`: returns `FOPEN_DIRECT_IO` on file opens/creates so every `read(2)` and
//!   `write(2)` hits the FUSE server directly without page-cache coalescing or hiding short I/O.
//! - `--faults-file <json>`: loads a JSON array of programmable fault-injection rules matching
//!   FUSE opcodes, relative paths, offsets, open write mode, and `setattr` kinds (including
//!   `FUSE_FLUSH` for `close(2)` writeback errors, `Errno`, and `ShortIo`).
//! - `--fault-log <jsonl>`: appends a JSON line whenever a fault rule fires so tests can assert
//!   positively that the expected fault was exercised.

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
const FUSE_CREATE: u32 = 35;
const FUSE_INTERRUPT: u32 = 36;
const FUSE_DESTROY: u32 = 38;
const FUSE_BATCH_FORGET: u32 = 42;
const FUSE_FALLOCATE: u32 = 43;
const FUSE_RENAME2: u32 = 45;
const FUSE_LSEEK: u32 = 46;
const FUSE_COPY_FILE_RANGE: u32 = 47;
const FUSE_COPY_FILE_RANGE_64: u32 = 53;

// FUSE INIT capability flags
const FUSE_ASYNC_READ: u32 = 1 << 0;
const FUSE_ATOMIC_O_TRUNC: u32 = 1 << 3;
const FUSE_BIG_WRITES: u32 = 1 << 5;
const FUSE_DONT_MASK: u32 = 1 << 6;
const FUSE_PARALLEL_DIROPS: u32 = 1 << 18;
const FUSE_HANDLE_KILLPRIV: u32 = 1 << 19;
const FUSE_POSIX_ACL: u32 = 1 << 20;
const FUSE_ABORT_ERROR: u32 = 1 << 21;
const FUSE_MAX_PAGES: u32 = 1 << 22;

// FUSE open_flags / getattr_flags / setattr valid masks
const FOPEN_DIRECT_IO: u32 = 1 << 0;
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
struct FuseFlushIn {
    fh: u64,
    unused: u32,
    padding: u32,
    lock_owner: u64,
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
    assert!(std::mem::size_of::<FuseFlushIn>() == 24);
    assert!(std::mem::size_of::<FuseReadIn>() == 40);
    assert!(std::mem::size_of::<FuseWriteIn>() == 40);
    assert!(std::mem::size_of::<FuseKstatfs>() == 80);
    assert!(std::mem::size_of::<FuseDirent>() == 24);
};

#[derive(Clone, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "test FUSE server CLI feature flags"
)]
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
    direct_io: bool,
    compressed_blocks: bool,
    faults_file: Option<PathBuf>,
    fault_log: Option<PathBuf>,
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
        let mut direct_io = false;
        let mut compressed_blocks = false;
        let mut faults_file = None;
        let mut fault_log = None;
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
                Some("--direct-io") => direct_io = true,
                Some("--compressed-blocks") => compressed_blocks = true,
                Some("--faults-file") => {
                    faults_file = Some(PathBuf::from(
                        args.next().ok_or("missing --faults-file value")?,
                    ));
                }
                Some("--fault-log") => {
                    fault_log = Some(PathBuf::from(
                        args.next().ok_or("missing --fault-log value")?,
                    ));
                }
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
            direct_io,
            compressed_blocks,
            faults_file,
            fault_log,
        })
    }
}

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum FaultAction {
    Errno { errno: i32 },
    ShortIo { max_bytes: u32 },
    Observe,
}

#[derive(Clone, Debug, serde::Deserialize)]
struct FaultRule {
    op: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    path_suffix: Option<String>,
    #[serde(default)]
    path_prefix: Option<String>,
    #[serde(default)]
    writable_only: bool,
    #[serde(default)]
    min_offset: Option<u64>,
    #[serde(default)]
    setattr_kind: Option<String>,
    #[serde(default)]
    skip: u64,
    #[serde(default)]
    count: Option<u64>,
    action: FaultAction,
}

const KNOWN_FAULT_OPS: &[&str] = &[
    "lookup",
    "getattr",
    "setattr",
    "readlink",
    "symlink",
    "mknod",
    "mkdir",
    "unlink",
    "rmdir",
    "rename",
    "link",
    "open",
    "create",
    "read",
    "write",
    "flush",
    "fsync",
    "fsyncdir",
    "opendir",
    "readdir",
    "lseek",
    "getxattr",
    "listxattr",
    "setxattr",
    "removexattr",
];

struct FaultRuleState {
    rule: FaultRule,
    seen: u64,
    fired: u64,
}

struct FaultContext<'a> {
    op: &'a str,
    path: &'a str,
    writable: bool,
    offset: u64,
    setattr_valid: u32,
    io_len: Option<u32>,
}

struct FaultEngineState {
    rules: Vec<FaultRuleState>,
    log_file: Option<std::fs::File>,
}

struct FaultEngine {
    state: Mutex<FaultEngineState>,
}

impl FaultEngine {
    fn validate_rule(idx: usize, rule: &FaultRule) -> Result<(), String> {
        if !KNOWN_FAULT_OPS.contains(&rule.op.as_str()) {
            return Err(format!("fault rule #{idx}: unknown op {:?}", rule.op));
        }
        match &rule.action {
            FaultAction::Errno { errno } if *errno <= 0 => {
                return Err(format!(
                    "fault rule #{idx}: errno must be positive, got {errno}"
                ));
            }
            FaultAction::ShortIo { .. } if rule.op != "read" && rule.op != "write" => {
                return Err(format!(
                    "fault rule #{idx}: short_io is only valid for \"read\" or \"write\", got {:?}",
                    rule.op
                ));
            }
            _ => {}
        }
        if let Some(kind) = &rule.setattr_kind {
            if rule.op != "setattr" {
                return Err(format!(
                    "fault rule #{idx}: setattr_kind is only valid for op \"setattr\", got {:?}",
                    rule.op
                ));
            }
            if !matches!(kind.as_str(), "owner" | "mode" | "time" | "size") {
                return Err(format!("fault rule #{idx}: unknown setattr_kind {kind:?}"));
            }
        }
        Ok(())
    }
    fn load(faults_file: &Path, fault_log: Option<&Path>) -> Result<Self, String> {
        let raw = std::fs::read_to_string(faults_file)
            .map_err(|e| format!("reading faults file {}: {e}", faults_file.display()))?;
        let parsed: Vec<FaultRule> = serde_json::from_str(&raw)
            .map_err(|e| format!("parsing faults file {}: {e}", faults_file.display()))?;
        for (idx, rule) in parsed.iter().enumerate() {
            Self::validate_rule(idx, rule)?;
        }
        let rules = parsed
            .into_iter()
            .map(|rule| FaultRuleState {
                rule,
                seen: 0,
                fired: 0,
            })
            .collect();
        let log_file = match fault_log {
            Some(path) => Some(
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .map_err(|e| format!("opening fault log {}: {e}", path.display()))?,
            ),
            None => None,
        };
        Ok(Self {
            state: Mutex::new(FaultEngineState { rules, log_file }),
        })
    }
    fn matches_rule(rule: &FaultRule, ctx: &FaultContext<'_>) -> bool {
        if rule.op != ctx.op {
            return false;
        }
        if let Some(expected) = &rule.path
            && ctx.path != expected
        {
            return false;
        }
        if let Some(suffix) = &rule.path_suffix
            && !ctx.path.ends_with(suffix)
        {
            return false;
        }
        if let Some(prefix) = &rule.path_prefix
            && !ctx.path.starts_with(prefix)
        {
            return false;
        }
        if rule.writable_only && !ctx.writable {
            return false;
        }
        if let Some(min_offset) = rule.min_offset
            && ctx.offset < min_offset
        {
            return false;
        }
        if let Some(kind) = &rule.setattr_kind {
            let mask = match kind.as_str() {
                "owner" => FATTR_UID | FATTR_GID,
                "mode" => FATTR_MODE,
                "time" => FATTR_ATIME | FATTR_MTIME | FATTR_ATIME_NOW | FATTR_MTIME_NOW,
                "size" => FATTR_SIZE,
                _ => return false,
            };
            if (ctx.setattr_valid & mask) == 0 {
                return false;
            }
        }
        if let FaultAction::ShortIo { max_bytes } = rule.action
            && ctx.io_len.is_none_or(|len| max_bytes >= len)
        {
            return false;
        }
        true
    }
    fn check(&self, ctx: &FaultContext<'_>) -> Option<FaultAction> {
        let mut state = self.state.lock().expect("fault engine lock poisoned");
        let mut matched: Option<(usize, FaultAction)> = None;
        for (idx, entry) in state.rules.iter_mut().enumerate() {
            if let Some(limit) = entry.rule.count
                && entry.fired >= limit
            {
                continue;
            }
            if !Self::matches_rule(&entry.rule, ctx) {
                continue;
            }
            entry.seen += 1;
            if entry.seen <= entry.rule.skip {
                continue;
            }
            entry.fired += 1;
            matched = Some((idx, entry.rule.action.clone()));
            break;
        }
        if let Some((rule_index, action)) = matched {
            if let Some(log) = state.log_file.as_mut() {
                let record = match &action {
                    FaultAction::Errno { errno } => serde_json::json!({
                        "rule_index": rule_index,
                        "op": ctx.op,
                        "path": ctx.path,
                        "offset": ctx.offset,
                        "errno": errno,
                    }),
                    FaultAction::ShortIo { max_bytes } => serde_json::json!({
                        "rule_index": rule_index,
                        "op": ctx.op,
                        "path": ctx.path,
                        "offset": ctx.offset,
                        "short_io": max_bytes,
                    }),
                    FaultAction::Observe => serde_json::json!({
                        "rule_index": rule_index,
                        "op": ctx.op,
                        "path": ctx.path,
                        "offset": ctx.offset,
                    }),
                };
                // serialize the complete JSON line first so a single O_APPEND write(2) is atomic
                let mut line = record.to_string();
                line.push('\n');
                let _ = log.write_all(line.as_bytes());
            }
            return Some(action);
        }
        None
    }
}

fn join_rel_path(parent: &str, name: &CStr) -> String {
    let component = String::from_utf8_lossy(name.to_bytes());
    if parent.is_empty() {
        component.into_owned()
    } else {
        format!("{parent}/{component}")
    }
}

struct InodeEntry {
    fd: Arc<OwnedFd>,
    key: (u64, u64),
    rel_path: String,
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
                rel_path: String::new(),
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
    fn get_fd_and_path(&self, nodeid: u64) -> Option<(Arc<OwnedFd>, String)> {
        self.by_id
            .get(&nodeid)
            .map(|e| (Arc::clone(&e.fd), e.rel_path.clone()))
    }
    fn insert_or_ref(&mut self, fd: OwnedFd, key: (u64, u64), rel_path: String) -> u64 {
        if let Some(&existing) = self.by_key.get(&key)
            && let Some(entry) = self.by_id.get_mut(&existing)
        {
            entry.lookup_count = entry.lookup_count.saturating_add(1);
            if !rel_path.is_empty() {
                entry.rel_path = rel_path;
            }
            return existing;
        }
        let id = self.next_id;
        self.next_id += 1;
        self.by_id.insert(
            id,
            InodeEntry {
                fd: Arc::new(fd),
                key,
                rel_path,
                lookup_count: 1,
            },
        );
        self.by_key.insert(key, id);
        id
    }
    fn update_path_by_key(&mut self, key: (u64, u64), old_path: &str, new_path: &str) {
        if let Some(&id) = self.by_key.get(&key)
            && let Some(entry) = self.by_id.get_mut(&id)
        {
            new_path.clone_into(&mut entry.rel_path);
        }
        if !old_path.is_empty() && old_path != new_path {
            let old_prefix = format!("{old_path}/");
            for entry in self.by_id.values_mut() {
                if let Some(suffix) = entry.rel_path.strip_prefix(&old_prefix) {
                    entry.rel_path = format!("{new_path}/{suffix}");
                }
            }
        }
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

struct FileHandle {
    fd: Arc<OwnedFd>,
    rel_path: String,
    writable: bool,
}

struct DirHandle {
    fd: OwnedFd,
    rel_path: String,
    entries: Option<Vec<DirRecord>>,
}

struct Server {
    config: Config,
    dev_fd: OwnedFd,
    inodes: Mutex<InodeTable>,
    files: Mutex<HashMap<u64, Arc<FileHandle>>>,
    dirs: Mutex<HashMap<u64, Arc<Mutex<DirHandle>>>>,
    faults: Option<FaultEngine>,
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
    FuseFlushIn,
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
        std::slice::from_raw_parts(
            std::ptr::from_ref(value).cast::<u8>(),
            std::mem::size_of::<T>(),
        )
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
    let cstr = CStr::from_bytes_with_nul(&bytes[..=pos]).map_err(|_invalid_cstr| libc::EINVAL)?;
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

fn stat_to_fuse_attr(st: &libc::stat, compressed_blocks: bool) -> FuseAttr {
    #[expect(
        clippy::allow_attributes,
        reason = "target-dependent cast triggers different lints on x86_64 (u64) vs aarch64 (u32)"
    )]
    #[allow(
        trivial_numeric_casts,
        clippy::unnecessary_cast,
        clippy::cast_possible_truncation,
        reason = "nlink_t is u64 on x86_64 and u32 on aarch64; FUSE wire attr.nlink is u32"
    )]
    let nlink = st.st_nlink as u32;
    let size = u64::try_from(st.st_size).unwrap_or(0);
    let mut blocks = u64::try_from(st.st_blocks).unwrap_or(0);
    if compressed_blocks
        && (st.st_mode & libc::S_IFMT) == libc::S_IFREG
        && st.st_size >= 1024
        && blocks > 0
    {
        // simulate a transparently compressed filesystem (e.g. ZFS / F2FS) whose st_blocks * 512
        // reports compressed on-disk blocks (< logical size) even for dense regular files
        let logical_blocks = size / 512;
        blocks = (blocks / 4).min(logical_blocks.saturating_sub(1)).max(1);
    }
    #[expect(
        clippy::cast_possible_truncation,
        reason = "FUSE wire protocol attr.rdev is u32"
    )]
    let rdev = st.st_rdev as u32;
    FuseAttr {
        ino: st.st_ino,
        size,
        blocks,
        atime: st.st_atime.cast_unsigned(),
        mtime: st.st_mtime.cast_unsigned(),
        ctime: st.st_ctime.cast_unsigned(),
        atimensec: u32::try_from(st.st_atime_nsec).unwrap_or(0),
        mtimensec: u32::try_from(st.st_mtime_nsec).unwrap_or(0),
        ctimensec: u32::try_from(st.st_ctime_nsec).unwrap_or(0),
        mode: st.st_mode,
        nlink,
        uid: st.st_uid,
        gid: st.st_gid,
        rdev,
        blksize: u32::try_from(st.st_blksize).unwrap_or(u32::MAX),
        flags: 0,
    }
}

fn apply_setattr_times(inode_fd: RawFd, req: &FuseSetattrIn) -> Result<(), i32> {
    let atime = if (req.valid & FATTR_ATIME_NOW) != 0 {
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_NOW,
        }
    } else if (req.valid & FATTR_ATIME) != 0 {
        libc::timespec {
            tv_sec: req.atime.cast_signed(),
            tv_nsec: libc::c_long::from(req.atimensec),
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
            tv_sec: req.mtime.cast_signed(),
            tv_nsec: libc::c_long::from(req.mtimensec),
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
    let rc =
        unsafe { libc::utimensat(inode_fd, c"".as_ptr(), times.as_ptr(), libc::AT_EMPTY_PATH) };
    if rc != 0 {
        return Err(errno_from_last());
    }
    Ok(())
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
        // SAFETY: `entry` is non-null and points to a valid `libc::dirent` until the next `readdir` / `closedir`.
        let name_ptr = unsafe { (&raw const (*entry).d_name).cast::<libc::c_char>() };
        // SAFETY: `d_name` is a NUL-terminated C string populated by `readdir`.
        let name = unsafe { CStr::from_ptr(name_ptr) }.to_bytes().to_vec();
        let d_type = if force_dt_unknown {
            u32::from(libc::DT_UNKNOWN)
        } else {
            // SAFETY: `entry` is non-null and `d_type` is initialized by `readdir`.
            unsafe { u32::from((*entry).d_type) }
        };
        // SAFETY: `entry` is non-null and `d_ino` is initialized by `readdir`.
        let ino = unsafe { (*entry).d_ino };
        records.push(DirRecord { ino, name, d_type });
    };
    // SAFETY: `dirp` is non-null and owned here.
    unsafe { libc::closedir(dirp) };
    result?;
    Ok(records)
}

fn set_errno(val: i32) {
    // SAFETY: `libc::__errno_location()` returns a valid thread-local errno pointer.
    let ptr = unsafe { libc::__errno_location() };
    // SAFETY: `ptr` points to the current thread's writable errno slot.
    unsafe { *ptr = val };
}

fn get_errno() -> i32 {
    // SAFETY: `libc::__errno_location()` returns a valid thread-local errno pointer.
    let ptr = unsafe { libc::__errno_location() };
    // SAFETY: `ptr` points to the current thread's readable errno slot.
    unsafe { *ptr }
}

impl Server {
    fn inode_fd_and_path(&self, nodeid: u64) -> Result<(Arc<OwnedFd>, String), i32> {
        self.inodes
            .lock()
            .expect("inode table lock poisoned")
            .get_fd_and_path(nodeid)
            .ok_or(libc::ENOENT)
    }
    fn inode_fd(&self, nodeid: u64) -> Result<Arc<OwnedFd>, i32> {
        self.inodes
            .lock()
            .expect("inode table lock poisoned")
            .get_fd(nodeid)
            .ok_or(libc::ENOENT)
    }
    fn file_handle(&self, fh: u64) -> Result<Arc<FileHandle>, i32> {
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
    fn check_fault(&self, ctx: &FaultContext<'_>) -> Option<FaultAction> {
        self.faults.as_ref().and_then(|engine| engine.check(ctx))
    }
    fn check_errno_fault(&self, op: &str, path: &str) -> Result<(), i32> {
        if let Some(FaultAction::Errno { errno }) = self.check_fault(&FaultContext {
            op,
            path,
            writable: false,
            offset: 0,
            setattr_valid: 0,
            io_len: None,
        }) {
            return Err(errno);
        }
        Ok(())
    }
    fn register_child(
        &self,
        parent_fd: RawFd,
        parent_path: &str,
        name: &CStr,
    ) -> Result<FuseEntryOut, i32> {
        let fd = open_o_path(parent_fd, name)?;
        let st = fstat_empty_path(fd.as_raw_fd())?;
        let key = (st.st_dev, st.st_ino);
        let rel_path = join_rel_path(parent_path, name);
        let nodeid = self
            .inodes
            .lock()
            .expect("inode table lock poisoned")
            .insert_or_ref(fd, key, rel_path);
        Ok(FuseEntryOut {
            nodeid,
            generation: 0,
            entry_valid: 0,
            attr_valid: 0,
            entry_valid_nsec: 0,
            attr_valid_nsec: 0,
            attr: stat_to_fuse_attr(&st, self.config.compressed_blocks),
        })
    }
    fn send_reply(&self, unique: u64, error: i32, payload: &[u8]) {
        let header = FuseOutHeader {
            len: u32::try_from(std::mem::size_of::<FuseOutHeader>() + payload.len())
                .expect("FUSE reply length fits in u32"),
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
            FUSE_FLUSH => self.reply_unit(hdr.unique, self.op_flush(body)),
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
            // FUSE_ACCESS, FUSE_STATX, and any other unhandled opcodes return ENOSYS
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
        let mut desired = FUSE_ASYNC_READ
            | FUSE_ATOMIC_O_TRUNC
            | FUSE_BIG_WRITES
            | FUSE_DONT_MASK
            | FUSE_PARALLEL_DIROPS
            | FUSE_HANDLE_KILLPRIV
            | FUSE_ABORT_ERROR
            | FUSE_MAX_PAGES;
        if !self.config.no_xattr {
            desired |= FUSE_POSIX_ACL;
        }
        // SAFETY: `sysconf(_SC_PAGESIZE)` has no preconditions.
        let page_size = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
            .ok()
            .filter(|&n| n > 0)
            .unwrap_or(4096);
        let max_pages =
            u16::try_from((FUSE_MAX_WRITE as usize / page_size).max(1)).unwrap_or(u16::MAX);
        let out = FuseInitOut {
            major: FUSE_KERNEL_VERSION,
            minor,
            max_readahead: req.max_readahead.min(128 * 1024),
            flags: req.flags & desired,
            max_background: 16,
            congestion_threshold: 12,
            max_write: FUSE_MAX_WRITE,
            time_gran: 1,
            max_pages,
            ..Default::default()
        };
        self.send_reply(unique, 0, as_bytes(&out));
    }
    fn op_lookup(&self, parent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let (name, _) = split_cstr(body)?;
        let (parent_fd, parent_path) = self.inode_fd_and_path(parent)?;
        let child_path = join_rel_path(&parent_path, name);
        self.check_errno_fault("lookup", &child_path)?;
        self.register_child(parent_fd.as_raw_fd(), &parent_path, name)
    }
    fn op_getattr(&self, nodeid: u64, body: &[u8]) -> Result<FuseAttrOut, i32> {
        let req = read_struct::<FuseGetattrIn>(body)?;
        let st = if (req.getattr_flags & FUSE_GETATTR_FH) != 0 {
            let handle = self.file_handle(req.fh)?;
            self.check_errno_fault("getattr", &handle.rel_path)?;
            fstat_empty_path(handle.fd.as_raw_fd())?
        } else {
            let (fd, rel_path) = self.inode_fd_and_path(nodeid)?;
            self.check_errno_fault("getattr", &rel_path)?;
            fstat_empty_path(fd.as_raw_fd())?
        };
        Ok(FuseAttrOut {
            attr_valid: 0,
            attr_valid_nsec: 0,
            dummy: 0,
            attr: stat_to_fuse_attr(&st, self.config.compressed_blocks),
        })
    }
    fn op_setattr(&self, nodeid: u64, body: &[u8]) -> Result<FuseAttrOut, i32> {
        let req = read_struct::<FuseSetattrIn>(body)?;
        let (inode_fd, inode_path) = self.inode_fd_and_path(nodeid)?;
        let fh_handle = if (req.valid & FATTR_FH) != 0 {
            Some(self.file_handle(req.fh)?)
        } else {
            None
        };
        let target_path = fh_handle
            .as_ref()
            .map_or(inode_path.as_str(), |h| h.rel_path.as_str());
        if let Some(FaultAction::Errno { errno }) = self.check_fault(&FaultContext {
            op: "setattr",
            path: target_path,
            writable: fh_handle.as_ref().is_some_and(|h| h.writable),
            offset: 0,
            setattr_valid: req.valid,
            io_len: None,
        }) {
            return Err(errno);
        }
        let fh_fd = fh_handle.map(|h| Arc::clone(&h.fd));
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
                if unsafe { libc::ftruncate(fd.as_raw_fd(), req.size.cast_signed()) } != 0 {
                    return Err(errno_from_last());
                }
            } else {
                let path = proc_fd_path(inode_fd.as_raw_fd());
                // SAFETY: `path` is NUL-terminated.
                if unsafe { libc::truncate(path.as_ptr(), req.size.cast_signed()) } != 0 {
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
            apply_setattr_times(inode_fd.as_raw_fd(), &req)?;
        }
        let st = fstat_empty_path(inode_fd.as_raw_fd())?;
        Ok(FuseAttrOut {
            attr_valid: 0,
            attr_valid_nsec: 0,
            dummy: 0,
            attr: stat_to_fuse_attr(&st, self.config.compressed_blocks),
        })
    }
    fn op_readlink(&self, nodeid: u64) -> Result<Vec<u8>, i32> {
        let (fd, rel_path) = self.inode_fd_and_path(nodeid)?;
        self.check_errno_fault("readlink", &rel_path)?;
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
        buf.truncate(n.cast_unsigned());
        Ok(buf)
    }
    fn op_symlink(&self, parent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let (name, rest) = split_cstr(body)?;
        let (target, _) = split_cstr(rest)?;
        let (parent_fd, parent_path) = self.inode_fd_and_path(parent)?;
        let child_path = join_rel_path(&parent_path, name);
        self.check_errno_fault("symlink", &child_path)?;
        // SAFETY: `target` and `name` are valid NUL-terminated strings.
        if unsafe { libc::symlinkat(target.as_ptr(), parent_fd.as_raw_fd(), name.as_ptr()) } != 0 {
            return Err(errno_from_last());
        }
        self.register_child(parent_fd.as_raw_fd(), &parent_path, name)
    }
    fn op_mknod(&self, parent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let req = read_struct::<FuseMknodIn>(body)?;
        let (name, _) = split_cstr(&body[std::mem::size_of::<FuseMknodIn>()..])?;
        let (parent_fd, parent_path) = self.inode_fd_and_path(parent)?;
        let child_path = join_rel_path(&parent_path, name);
        self.check_errno_fault("mknod", &child_path)?;
        let mode = (req.mode & !0o7777) | (req.mode & 0o7777 & !req.umask);
        // SAFETY: `name` is NUL-terminated.
        if unsafe {
            libc::mknodat(
                parent_fd.as_raw_fd(),
                name.as_ptr(),
                mode,
                libc::dev_t::from(req.rdev),
            )
        } != 0
        {
            return Err(errno_from_last());
        }
        self.register_child(parent_fd.as_raw_fd(), &parent_path, name)
    }
    fn op_mkdir(&self, parent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let req = read_struct::<FuseMkdirIn>(body)?;
        let (name, _) = split_cstr(&body[std::mem::size_of::<FuseMkdirIn>()..])?;
        let (parent_fd, parent_path) = self.inode_fd_and_path(parent)?;
        let child_path = join_rel_path(&parent_path, name);
        self.check_errno_fault("mkdir", &child_path)?;
        let mode = req.mode & !req.umask;
        // SAFETY: `name` is NUL-terminated.
        if unsafe { libc::mkdirat(parent_fd.as_raw_fd(), name.as_ptr(), mode) } != 0 {
            return Err(errno_from_last());
        }
        self.register_child(parent_fd.as_raw_fd(), &parent_path, name)
    }
    fn op_unlink(&self, parent: u64, body: &[u8], flags: i32) -> Result<(), i32> {
        let (name, _) = split_cstr(body)?;
        let (parent_fd, parent_path) = self.inode_fd_and_path(parent)?;
        let child_path = join_rel_path(&parent_path, name);
        let op = if (flags & libc::AT_REMOVEDIR) != 0 {
            "rmdir"
        } else {
            "unlink"
        };
        self.check_errno_fault(op, &child_path)?;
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
        let (old_fd, old_parent_path) = self.inode_fd_and_path(parent)?;
        let (new_fd, new_parent_path) = self.inode_fd_and_path(newdir)?;
        let old_path = join_rel_path(&old_parent_path, oldname);
        self.check_errno_fault("rename", &old_path)?;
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
        let new_path = join_rel_path(&new_parent_path, newname);
        let moved_key = open_o_path(new_fd.as_raw_fd(), newname)
            .and_then(|fd| fstat_empty_path(fd.as_raw_fd()))
            .ok()
            .map(|st| (st.st_dev, st.st_ino));
        let exchanged_key = if (flags & libc::RENAME_EXCHANGE) != 0 {
            open_o_path(old_fd.as_raw_fd(), oldname)
                .and_then(|fd| fstat_empty_path(fd.as_raw_fd()))
                .ok()
                .map(|st| (st.st_dev, st.st_ino))
        } else {
            None
        };
        if moved_key.is_some() || exchanged_key.is_some() {
            let mut table = self.inodes.lock().expect("inode table lock poisoned");
            if let Some(key) = moved_key {
                table.update_path_by_key(key, &old_path, &new_path);
            }
            if let Some(key) = exchanged_key {
                table.update_path_by_key(key, &new_path, &old_path);
            }
        }
        Ok(())
    }
    fn op_link(&self, newparent: u64, body: &[u8]) -> Result<FuseEntryOut, i32> {
        let req = read_struct::<FuseLinkIn>(body)?;
        let (newname, _) = split_cstr(&body[std::mem::size_of::<FuseLinkIn>()..])?;
        let old_fd = self.inode_fd(req.oldnodeid)?;
        let (new_parent_fd, new_parent_path) = self.inode_fd_and_path(newparent)?;
        let dst_path = join_rel_path(&new_parent_path, newname);
        self.check_errno_fault("link", &dst_path)?;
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
        self.register_child(new_parent_fd.as_raw_fd(), &new_parent_path, newname)
    }
    fn file_open_flags(&self) -> u32 {
        if self.config.direct_io {
            FOPEN_DIRECT_IO
        } else {
            0
        }
    }
    fn op_open(&self, nodeid: u64, body: &[u8]) -> Result<FuseOpenOut, i32> {
        let req = read_struct::<FuseOpenIn>(body)?;
        let (inode_fd, rel_path) = self.inode_fd_and_path(nodeid)?;
        let writable = (req.flags.cast_signed() & libc::O_ACCMODE) != libc::O_RDONLY;
        if let Some(FaultAction::Errno { errno }) = self.check_fault(&FaultContext {
            op: "open",
            path: &rel_path,
            writable,
            offset: 0,
            setattr_valid: 0,
            io_len: None,
        }) {
            return Err(errno);
        }
        // FUSE VFS already enforced O_NOFOLLOW during lookup and resolves append offsets into
        // `fuse_write_in.offset`; keeping O_NOFOLLOW on `/proc/self/fd/<n>` yields ELOOP, and
        // O_DIRECT would reject unaligned packet buffers in op_read/op_write
        let flags = req.flags.cast_signed()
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
        self.files.lock().expect("file table lock poisoned").insert(
            fh,
            Arc::new(FileHandle {
                fd,
                rel_path,
                writable,
            }),
        );
        Ok(FuseOpenOut {
            fh,
            open_flags: self.file_open_flags(),
            backing_id: 0,
        })
    }
    fn op_create(&self, parent: u64, body: &[u8]) -> Result<Vec<u8>, i32> {
        let req = read_struct::<FuseCreateIn>(body)?;
        let (name, _) = split_cstr(&body[std::mem::size_of::<FuseCreateIn>()..])?;
        let (parent_fd, parent_path) = self.inode_fd_and_path(parent)?;
        let rel_path = join_rel_path(&parent_path, name);
        let writable = (req.flags.cast_signed() & libc::O_ACCMODE) != libc::O_RDONLY;
        if let Some(FaultAction::Errno { errno }) = self.check_fault(&FaultContext {
            op: "create",
            path: &rel_path,
            writable,
            offset: 0,
            setattr_valid: 0,
            io_len: None,
        }) {
            return Err(errno);
        }
        let flags = (req.flags.cast_signed() & !(libc::O_NOCTTY | libc::O_APPEND | libc::O_DIRECT))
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
        let entry = self.register_child(parent_fd.as_raw_fd(), &parent_path, name)?;
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.files.lock().expect("file table lock poisoned").insert(
            fh,
            Arc::new(FileHandle {
                fd: file_fd,
                rel_path,
                writable,
            }),
        );
        let open_out = FuseOpenOut {
            fh,
            open_flags: self.file_open_flags(),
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
        let handle = self.file_handle(req.fh)?;
        let mut read_len = req.size as usize;
        if let Some(action) = self.check_fault(&FaultContext {
            op: "read",
            path: &handle.rel_path,
            writable: handle.writable,
            offset: req.offset,
            setattr_valid: 0,
            io_len: Some(req.size),
        }) {
            match action {
                FaultAction::Errno { errno } => return Err(errno),
                FaultAction::ShortIo { max_bytes } => {
                    read_len = read_len.min(max_bytes as usize);
                }
                FaultAction::Observe => {}
            }
        }
        if read_len == 0 {
            return Ok(Vec::new());
        }
        let mut buf = vec![0u8; read_len];
        // SAFETY: `buf` is writable for `buf.len()` bytes.
        let n = unsafe {
            libc::pread(
                handle.fd.as_raw_fd(),
                buf.as_mut_ptr().cast::<libc::c_void>(),
                buf.len(),
                req.offset.cast_signed(),
            )
        };
        if n < 0 {
            return Err(errno_from_last());
        }
        buf.truncate(n.cast_unsigned());
        Ok(buf)
    }
    fn op_write(&self, body: &[u8]) -> Result<FuseWriteOut, i32> {
        let req = read_struct::<FuseWriteIn>(body)?;
        let data = &body[std::mem::size_of::<FuseWriteIn>()..];
        let mut to_write = data.get(..req.size as usize).ok_or(libc::EINVAL)?;
        let handle = self.file_handle(req.fh)?;
        if let Some(action) = self.check_fault(&FaultContext {
            op: "write",
            path: &handle.rel_path,
            writable: handle.writable,
            offset: req.offset,
            setattr_valid: 0,
            io_len: Some(req.size),
        }) {
            match action {
                FaultAction::Errno { errno } => return Err(errno),
                FaultAction::ShortIo { max_bytes } => {
                    let cap = to_write.len().min(max_bytes as usize);
                    to_write = &to_write[..cap];
                }
                FaultAction::Observe => {}
            }
        }
        if to_write.is_empty() {
            return Ok(FuseWriteOut {
                size: 0,
                padding: 0,
            });
        }
        // SAFETY: `to_write` points to readable bytes for `to_write.len()`.
        let n = unsafe {
            libc::pwrite(
                handle.fd.as_raw_fd(),
                to_write.as_ptr().cast::<libc::c_void>(),
                to_write.len(),
                req.offset.cast_signed(),
            )
        };
        if n < 0 {
            return Err(errno_from_last());
        }
        Ok(FuseWriteOut {
            size: u32::try_from(n).map_err(|_overflow| libc::EOVERFLOW)?,
            padding: 0,
        })
    }
    fn op_flush(&self, body: &[u8]) -> Result<(), i32> {
        let req = read_struct::<FuseFlushIn>(body)?;
        let handle = self.file_handle(req.fh)?;
        if let Some(FaultAction::Errno { errno }) = self.check_fault(&FaultContext {
            op: "flush",
            path: &handle.rel_path,
            writable: handle.writable,
            offset: 0,
            setattr_valid: 0,
            io_len: None,
        }) {
            return Err(errno);
        }
        Ok(())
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
            let rc = if (req.fsync_flags & FUSE_FSYNC_FDATASYNC) != 0 {
                // SAFETY: caller holds the owning `Arc<OwnedFd>` or `DirHandle` guard across the call.
                unsafe { libc::fdatasync(raw_fd) }
            } else {
                // SAFETY: caller holds the owning `Arc<OwnedFd>` or `DirHandle` guard across the call.
                unsafe { libc::fsync(raw_fd) }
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
            self.check_errno_fault("fsyncdir", &guard.rel_path)?;
            sync_fd(guard.fd.as_raw_fd())
        } else {
            let handle = self.file_handle(req.fh)?;
            if let Some(FaultAction::Errno { errno }) = self.check_fault(&FaultContext {
                op: "fsync",
                path: &handle.rel_path,
                writable: handle.writable,
                offset: 0,
                setattr_valid: 0,
                io_len: None,
            }) {
                return Err(errno);
            }
            sync_fd(handle.fd.as_raw_fd())
        }
    }
    fn op_opendir(&self, nodeid: u64) -> Result<FuseOpenOut, i32> {
        let (inode_fd, rel_path) = self.inode_fd_and_path(nodeid)?;
        self.check_errno_fault("opendir", &rel_path)?;
        let fd = open_dir_for_read(inode_fd.as_raw_fd())?;
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.dirs.lock().expect("dir table lock poisoned").insert(
            fh,
            Arc::new(Mutex::new(DirHandle {
                fd,
                rel_path,
                entries: None,
            })),
        );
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
        if let Some(FaultAction::Errno { errno }) = self.check_fault(&FaultContext {
            op: "readdir",
            path: &guard.rel_path,
            writable: false,
            offset: req.offset,
            setattr_valid: 0,
            io_len: None,
        }) {
            return Err(errno);
        }
        if req.offset == 0 || guard.entries.is_none() {
            let entries = read_all_dir_records(guard.fd.as_raw_fd(), self.config.dt_unknown)?;
            guard.entries = Some(entries);
        }
        let entries = guard.entries.as_ref().expect("entries populated above");
        let cap = req.size as usize;
        let mut out = Vec::with_capacity(cap.min(64 * 1024));
        let start = usize::try_from(req.offset).unwrap_or(usize::MAX);
        for (idx, rec) in entries.iter().enumerate().skip(start) {
            let unaligned = std::mem::size_of::<FuseDirent>() + rec.name.len();
            let aligned = (unaligned + 7) & !7;
            if out.len() + aligned > cap {
                break;
            }
            let dirent = FuseDirent {
                ino: rec.ino,
                off: (idx + 1) as u64,
                namelen: u32::try_from(rec.name.len()).map_err(|_overflow| libc::ENAMETOOLONG)?,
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
            bsize: u32::try_from(st.f_bsize).unwrap_or(u32::MAX),
            namelen: u32::try_from(st.f_namemax).unwrap_or(u32::MAX),
            frsize: u32::try_from(st.f_frsize).unwrap_or(u32::MAX),
            padding: 0,
            spare: [0; 6],
        })
    }
    fn op_lseek(&self, body: &[u8]) -> Result<FuseLseekOut, i32> {
        if self.config.no_seek_data {
            return Err(libc::EOPNOTSUPP);
        }
        let req = read_struct::<FuseLseekIn>(body)?;
        let handle = self.file_handle(req.fh)?;
        if let Some(FaultAction::Errno { errno }) = self.check_fault(&FaultContext {
            op: "lseek",
            path: &handle.rel_path,
            writable: handle.writable,
            offset: req.offset,
            setattr_valid: 0,
            io_len: None,
        }) {
            return Err(errno);
        }
        // SAFETY: `handle.fd` is a valid open file descriptor.
        let off = unsafe {
            libc::lseek(
                handle.fd.as_raw_fd(),
                req.offset.cast_signed(),
                req.whence.cast_signed(),
            )
        };
        if off < 0 {
            return Err(errno_from_last());
        }
        Ok(FuseLseekOut {
            offset: off.cast_unsigned(),
        })
    }
    fn xattr_proc_path(&self, op: &str, nodeid: u64) -> Result<(Arc<OwnedFd>, CString), i32> {
        if self.config.no_xattr {
            return Err(libc::EOPNOTSUPP);
        }
        let (fd, rel_path) = self.inode_fd_and_path(nodeid)?;
        self.check_errno_fault(op, &rel_path)?;
        let st = fstat_empty_path(fd.as_raw_fd())?;
        // `/proc/self/fd/<symlink_o_path>` would dereference to the symlink target
        if (st.st_mode & libc::S_IFMT) == libc::S_IFLNK {
            return Err(libc::EOPNOTSUPP);
        }
        let path = proc_fd_path(fd.as_raw_fd());
        Ok((fd, path))
    }
    fn op_getxattr(&self, nodeid: u64, body: &[u8]) -> Result<Vec<u8>, i32> {
        let (_fd, path) = self.xattr_proc_path("getxattr", nodeid)?;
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
                size: u32::try_from(n).map_err(|_overflow| libc::EOVERFLOW)?,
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
        buf.truncate(n.cast_unsigned());
        Ok(buf)
    }
    fn op_listxattr(&self, nodeid: u64, body: &[u8]) -> Result<Vec<u8>, i32> {
        let (_fd, path) = self.xattr_proc_path("listxattr", nodeid)?;
        let req = read_struct::<FuseGetxattrIn>(body)?;
        if req.size == 0 {
            // SAFETY: `path` is NUL-terminated.
            let n = unsafe { libc::listxattr(path.as_ptr(), std::ptr::null_mut(), 0) };
            if n < 0 {
                return Err(errno_from_last());
            }
            let out = FuseGetxattrOut {
                size: u32::try_from(n).map_err(|_overflow| libc::EOVERFLOW)?,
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
        buf.truncate(n.cast_unsigned());
        Ok(buf)
    }
    fn op_setxattr(&self, nodeid: u64, body: &[u8]) -> Result<(), i32> {
        let (_fd, path) = self.xattr_proc_path("setxattr", nodeid)?;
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
                req.flags.cast_signed(),
            )
        };
        if rc != 0 {
            return Err(errno_from_last());
        }
        Ok(())
    }
    fn op_removexattr(&self, nodeid: u64, body: &[u8]) -> Result<(), i32> {
        let (_fd, path) = self.xattr_proc_path("removexattr", nodeid)?;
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
            let packet = &buf[..n.cast_unsigned()];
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
    // SAFETY: clearing supplementary groups with count 0 and null pointer is valid per setgroups(2).
    if unsafe { libc::setgroups(0, std::ptr::null()) } != 0 {
        return Err(format!(
            "setgroups failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: dropping process gid to caller's gid before dropping uid.
    if unsafe { libc::setgid(gid) } != 0 {
        return Err(format!(
            "setgid failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: dropping process uid to caller's uid after groups and gid are dropped.
    if unsafe { libc::setuid(uid) } != 0 {
        return Err(format!(
            "setuid failed: {}",
            std::io::Error::last_os_error()
        ));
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
    // SAFETY: `sv[0]` was just created by `socketpair` and is exclusively owned here.
    let parent_sock = unsafe { OwnedFd::from_raw_fd(sv[0]) };
    // SAFETY: `sv[1]` was just created by `socketpair` and is exclusively owned here.
    let child_sock = unsafe { OwnedFd::from_raw_fd(sv[1]) };
    // clear FD_CLOEXEC on child_sock so fusermount3 inherits `_FUSE_COMMFD`
    // SAFETY: `child_sock` is a valid open fd.
    let flags = unsafe { libc::fcntl(child_sock.as_raw_fd(), libc::F_GETFD) };
    let clear_cloexec_failed = if flags < 0 {
        true
    } else {
        // SAFETY: `child_sock` is a valid open fd and `flags & !FD_CLOEXEC` is a valid flag mask.
        let rc = unsafe {
            libc::fcntl(
                child_sock.as_raw_fd(),
                libc::F_SETFD,
                flags & !libc::FD_CLOEXEC,
            )
        };
        rc < 0
    };
    if clear_cloexec_failed {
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
    let child = std::process::Command::new(helper)
        .args(["-o", "fsname=rcp-test-fuse,default_permissions", "--"])
        .arg(mount)
        .env("_FUSE_COMMFD", child_sock.as_raw_fd().to_string())
        .spawn()
        .map_err(|e| format!("spawning {helper} failed: {e}"))?;
    drop(child_sock);
    recv_fuse_fd(&parent_sock, child, helper)
}

fn recv_fuse_fd(
    parent_sock: &OwnedFd,
    mut child: std::process::Child,
    helper: &str,
) -> Result<OwnedFd, String> {
    // aligned control message buffer for SCM_RIGHTS carrying one RawFd
    #[repr(C)]
    struct CmsgSpace {
        _align: [libc::cmsghdr; 0],
        buf: [u8; 64],
    }
    let mut data = [0u8; 1];
    let mut iov = libc::iovec {
        iov_base: data.as_mut_ptr().cast::<libc::c_void>(),
        iov_len: data.len(),
    };
    let mut cmsg_space = CmsgSpace {
        _align: [],
        buf: [0u8; 64],
    };
    // SAFETY: `libc::msghdr` is a plain C struct for which all-zero is valid.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_space.buf.as_mut_ptr().cast::<libc::c_void>();
    #[expect(
        clippy::allow_attributes,
        reason = "target-dependent cast triggers different lints on glibc (usize) vs musl (u32)"
    )]
    #[allow(
        trivial_numeric_casts,
        clippy::unnecessary_cast,
        clippy::cast_possible_truncation,
        reason = "msg_controllen is usize on glibc and u32 on musl; CmsgSpace is 64 bytes"
    )]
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
    let fd_len = u32::try_from(std::mem::size_of::<RawFd>()).expect("RawFd size fits in u32");
    // SAFETY: `CMSG_LEN` computes the required length for one `RawFd` payload.
    let min_cmsg_len = unsafe { libc::CMSG_LEN(fd_len) } as usize;
    // SAFETY: `msg` was populated by a successful `recvmsg` with valid control buffer `cmsg_space`.
    let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(&raw const msg) };
    let mut received_fd = None;
    while !cmsg.is_null() {
        // SAFETY: `cmsg` is non-null, aligned to `cmsghdr` via `CmsgSpace`, and lies within `msg.msg_control`.
        let hdr = unsafe { *cmsg };
        #[expect(
            clippy::allow_attributes,
            reason = "target-dependent cast only triggers on glibc where cmsg_len is usize"
        )]
        #[allow(
            trivial_numeric_casts,
            clippy::unnecessary_cast,
            reason = "cmsg_len is usize on glibc and u32 on musl"
        )]
        let cmsg_len = hdr.cmsg_len as usize;
        if hdr.cmsg_level == libc::SOL_SOCKET
            && hdr.cmsg_type == libc::SCM_RIGHTS
            && cmsg_len >= min_cmsg_len
        {
            // SAFETY: `cmsg` is a valid `SCM_RIGHTS` control message within `msg.msg_control`.
            let data_ptr = unsafe { libc::CMSG_DATA(cmsg) };
            let mut fd: RawFd = -1;
            // SAFETY: `hdr.cmsg_len >= min_cmsg_len` ensures at least `size_of::<RawFd>()` bytes
            // follow the header; `data_ptr` and `fd` do not overlap.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    data_ptr,
                    (&raw mut fd).cast::<u8>(),
                    std::mem::size_of::<RawFd>(),
                );
            }
            received_fd = Some(fd);
            break;
        }
        // SAFETY: `cmsg` is a valid control message header returned by `CMSG_FIRSTHDR` / `CMSG_NXTHDR` for `msg`.
        cmsg = unsafe { libc::CMSG_NXTHDR(&raw const msg, cmsg) };
    }
    let received_fd = received_fd.ok_or_else(|| format!("{helper} did not pass a /dev/fuse fd"))?;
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
    let faults = match &config.faults_file {
        Some(path) => Some(FaultEngine::load(path, config.fault_log.as_deref())?),
        None => None,
    };
    let ready_file = config.ready_file.clone();
    let server = Arc::new(Server {
        config,
        dev_fd,
        inodes: Mutex::new(InodeTable::new(root_fd, root_key)),
        files: Mutex::new(HashMap::new()),
        dirs: Mutex::new(HashMap::new()),
        faults,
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
